package io.raftkv.storage;

import io.raftkv.core.LogEntry;
import io.raftkv.core.Snapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class WalStorageTest {
    @TempDir Path directory;

    @Test
    void termVoteAndLogSurviveRestart() throws Exception {
        try (WalStorage first = new WalStorage(directory)) {
            first.persistTermAndVote(7, "N2");
            first.replaceLog(List.of(
                new LogEntry(5, "PUT|a|1"),
                new LogEntry(7, "NOOP")));
        }

        try (WalStorage recovered = new WalStorage(directory)) {
            assertEquals(7, recovered.term());
            assertEquals("N2", recovered.votedFor());
            assertEquals(List.of(
                new LogEntry(5, "PUT|a|1"),
                new LogEntry(7, "NOOP")), recovered.log());
        }
    }

    @Test
    void truncationAtEveryByteOffsetRecoversTheLongestValidRecordPrefix() throws Exception {
        Path wal = directory.resolve("raft.wal");
        LogEntry first = new LogEntry(3, "PUT|first|value");
        LogEntry second = new LogEntry(4, "PUT|second|value");
        LogEntry third = new LogEntry(4, "DELETE|third");
        byte[] completeFile = writeRecoveryFixture(wal, first, second, third);
        List<Integer> recordEnds = recordEnds(completeFile);
        assertEquals(4, recordEnds.size(), "fixture must contain four WAL records");
        List<ExpectedState> prefixStates = List.of(
            new ExpectedState(0, null, List.of()),
            new ExpectedState(3, "N1", List.of()),
            new ExpectedState(3, "N1", List.of(first)),
            new ExpectedState(4, "N2", List.of(first)),
            new ExpectedState(4, "N2", List.of(first, second, third)));

        for (int offset = 0; offset <= completeFile.length; offset++) {
            Files.write(wal, Arrays.copyOf(completeFile, offset));
            int validRecords = 0;
            while (validRecords < recordEnds.size()
                && recordEnds.get(validRecords) <= offset) {
                validRecords++;
            }
            ExpectedState expected = prefixStates.get(validRecords);
            try (WalStorage recovered = new WalStorage(directory)) {
                assertEquals(expected.term(), recovered.term(), "offset=" + offset);
                assertEquals(expected.votedFor(), recovered.votedFor(), "offset=" + offset);
                assertEquals(expected.log(), recovered.log(), "offset=" + offset);
            }
            long expectedLength = validRecords == 0 ? 0 : recordEnds.get(validRecords - 1);
            assertEquals(expectedLength, Files.size(wal), "truncated WAL offset=" + offset);
        }
    }

    @Test
    void crcCorruptionTruncatesAtCorruptRecordAndKeepsEarlierRecords() throws Exception {
        Path wal = directory.resolve("raft.wal");
        LogEntry first = new LogEntry(3, "PUT|first|value");
        LogEntry second = new LogEntry(4, "PUT|second|value");
        LogEntry third = new LogEntry(4, "DELETE|third");
        byte[] completeFile = writeRecoveryFixture(wal, first, second, third);
        List<Integer> recordEnds = recordEnds(completeFile);
        int corruptRecordStart = recordEnds.get(1);
        int corruptCrcOffset = recordEnds.get(2) - Integer.BYTES;
        completeFile[corruptCrcOffset] ^= 0x01;
        Files.write(wal, completeFile);

        try (WalStorage recovered = new WalStorage(directory)) {
            assertEquals(3, recovered.term());
            assertEquals("N1", recovered.votedFor());
            assertEquals(List.of(first), recovered.log());
        }
        assertEquals(corruptRecordStart, Files.size(wal));
    }

    @Test
    void appendOnlyWalCompactsAndRecoversSnapshotWithDedupeBytesAndSuffix() throws Exception {
        Path wal = directory.resolve("raft.wal");
        long previousSize;
        try (WalStorage storage = new WalStorage(directory)) {
            previousSize = Files.size(wal);
            storage.appendLog(List.of(new LogEntry(1, "PUT|a|1")));
            long firstAppendSize = Files.size(wal);
            storage.appendLog(List.of(new LogEntry(2, "PUT|b|2")));
            assertTrue(firstAppendSize > previousSize);
            assertTrue(Files.size(wal) > firstAppendSize,
                "each append must add an incremental record");
            storage.appendLog(List.of(new LogEntry(2, "PUT|c|3")));
            storage.compact(new Snapshot(2, 2, "dedupe:client-1:seq-4".getBytes()));
            storage.appendLog(List.of(new LogEntry(3, "PUT|d|4")));
        }

        try (WalStorage recovered = new WalStorage(directory)) {
            assertEquals(2, recovered.snapshot().lastIncludedIndex());
            assertEquals("dedupe:client-1:seq-4",
                new String(recovered.snapshot().data()));
            assertEquals(List.of(
                new LogEntry(2, "PUT|c|3"),
                new LogEntry(3, "PUT|d|4")), recovered.log());
            assertEquals(4, recovered.lastLogIndex());
            assertEquals(3, recovered.termAt(4));
        }
    }

    @Test
    void crashAtEverySnapshotDurabilityStepRecoversAnIntactBoundary() throws Exception {
        List<LogEntry> initial = List.of(
            new LogEntry(1, "PUT|a|1"),
            new LogEntry(2, "PUT|b|2"),
            new LogEntry(2, "PUT|c|3"));
        byte[] dedupeSnapshot = "key=value\ndedupe=client:7:OK".getBytes();

        for (WalStorage.SnapshotStep crashStep : WalStorage.SnapshotStep.values()) {
            Path crashDirectory = directory.resolve(crashStep.name());
            try (WalStorage storage = new WalStorage(crashDirectory, observed -> {
                if (observed == crashStep) {
                    throw new SimulatedCrash("crash at " + observed);
                }
            })) {
                storage.persistTermAndVote(2, "N1");
                storage.appendLog(initial);
                org.junit.jupiter.api.Assertions.assertThrows(SimulatedCrash.class,
                    () -> storage.compact(new Snapshot(2, 2, dedupeSnapshot)));
            }

            try (WalStorage recovered = new WalStorage(crashDirectory)) {
                boolean snapshotRenamed = crashStep.ordinal()
                    >= WalStorage.SnapshotStep.SNAPSHOT_RENAMED.ordinal();
                if (snapshotRenamed) {
                    assertEquals(2, recovered.snapshot().lastIncludedIndex(), crashStep.name());
                    assertEquals(new String(dedupeSnapshot),
                        new String(recovered.snapshot().data()), crashStep.name());
                    assertEquals(List.of(initial.get(2)), recovered.log(), crashStep.name());
                    assertEquals(3, recovered.lastLogIndex(), crashStep.name());
                    assertEquals(2, recovered.termAt(2), crashStep.name());
                } else {
                    assertEquals(0, recovered.snapshot().lastIncludedIndex(), crashStep.name());
                    assertEquals(initial, recovered.log(), crashStep.name());
                    assertEquals(3, recovered.lastLogIndex(), crashStep.name());
                }
                assertEquals(2, recovered.term());
                assertEquals("N1", recovered.votedFor());
            }
        }
    }

    private byte[] writeRecoveryFixture(
        Path wal, LogEntry first, LogEntry second, LogEntry third) throws Exception {
        try (WalStorage storage = new WalStorage(directory)) {
            storage.persistTermAndVote(3, "N1");
            storage.appendLog(List.of(first));
            storage.persistTermAndVote(4, "N2");
            storage.appendLog(List.of(second, third));
        }
        return Files.readAllBytes(wal);
    }

    private static List<Integer> recordEnds(byte[] wal) {
        List<Integer> ends = new ArrayList<>();
        int position = 0;
        while (position + Integer.BYTES <= wal.length) {
            int payloadLength = ByteBuffer.wrap(wal, position, Integer.BYTES)
                .order(ByteOrder.BIG_ENDIAN).getInt();
            int end = position + Integer.BYTES + payloadLength + Integer.BYTES;
            if (payloadLength <= 0 || end > wal.length) break;
            ends.add(end);
            position = end;
        }
        return ends;
    }

    private record ExpectedState(long term, String votedFor, List<LogEntry> log) {
    }

    private static final class SimulatedCrash extends RuntimeException {
        private SimulatedCrash(String message) {
            super(message);
        }
    }
}

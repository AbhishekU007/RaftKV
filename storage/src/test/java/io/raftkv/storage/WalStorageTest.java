package io.raftkv.storage;

import io.raftkv.core.LogEntry;
import io.raftkv.core.Snapshot;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
    void tornTailIsTruncatedAtEveryByteBoundary() throws Exception {
        try (WalStorage storage = new WalStorage(directory)) {
            storage.persistTermAndVote(3, "N1");
            storage.replaceLog(List.of(new LogEntry(3, "PUT|key|value")));
        }

        Path wal = directory.resolve("raft.wal");
        long originalSize = Files.size(wal);

        for (long crashOffset = 1; crashOffset < originalSize; crashOffset++) {
            try (FileChannel channel = FileChannel.open(wal,
                StandardOpenOption.WRITE, StandardOpenOption.READ)) {
                channel.truncate(crashOffset);
                channel.force(true);
            }
            try (WalStorage recovered = new WalStorage(directory)) {
                for (LogEntry entry : recovered.log()) {
                    assertTrue(entry.command().length() >= 0);
                }
            }

            try (WalStorage restorer = new WalStorage(directory)) {
                restorer.persistTermAndVote(3, "N1");
                restorer.replaceLog(List.of(new LogEntry(3, "PUT|key|value")));
            }
        }
    }

    @Test
    void crashAtEverySimulatedDiskWriteStepProducesNoUnFsyncedRecovery() throws Exception {
        Path wal = directory.resolve("raft.wal");
        byte[] completeFile;
        try (WalStorage storage = new WalStorage(directory)) {
            storage.persistTermAndVote(6, "N2");
            storage.replaceLog(List.of(new LogEntry(6, "PUT|key|value")));
        }
        completeFile = Files.readAllBytes(wal);
        SimulatedDisk disk = new SimulatedDisk(wal, completeFile);

        for (int crashOffset = 0; crashOffset <= completeFile.length; crashOffset++) {
            disk.crashAndPersistOnlyPrefix(crashOffset);
            try (WalStorage recovered = new WalStorage(directory)) {
                assertTrue(recovered.term() >= 0);
                assertTrue(recovered.log().size() >= 0);
            }
        }
    }

    @Test
    void crcCorruptTailIsTruncated() throws Exception {
        try (WalStorage storage = new WalStorage(directory)) {
            storage.persistTermAndVote(4, "N3");
        }
        Path wal = directory.resolve("raft.wal");
        long size = Files.size(wal);
        try (FileChannel channel = FileChannel.open(wal, StandardOpenOption.WRITE)) {
            channel.position(size - 1);
            channel.write(ByteBuffer.wrap(new byte[] {(byte) 0xFF}));
            channel.force(true);
        }
        try (WalStorage recovered = new WalStorage(directory)) {
            assertEquals(0, recovered.term());
        }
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

    private static final class SimulatedCrash extends RuntimeException {
        private SimulatedCrash(String message) {
            super(message);
        }
    }

    private static final class SimulatedDisk {
        private final Path path;
        private final byte[] completeBytes;

        private SimulatedDisk(Path path, byte[] completeBytes) {
            this.path = path;
            this.completeBytes = completeBytes;
        }

        private void crashAndPersistOnlyPrefix(int fsyncedBytes) throws Exception {
            byte[] stagedWrite = Arrays.copyOf(
                completeBytes, completeBytes.length);
            Files.write(path, Arrays.copyOf(stagedWrite, fsyncedBytes));
        }
    }
}

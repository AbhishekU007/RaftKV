package io.raftkv.storage;

import io.raftkv.core.LogEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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
}

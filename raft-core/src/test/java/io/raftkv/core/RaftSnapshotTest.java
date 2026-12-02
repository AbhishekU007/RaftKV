package io.raftkv.core;

import io.raftkv.core.MessageTypes.AppendEntries;
import io.raftkv.core.MessageTypes.AppendEntriesReply;
import io.raftkv.core.MessageTypes.InstallSnapshot;
import io.raftkv.core.MessageTypes.RequestVoteReply;
import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RaftSnapshotTest {
    @Test
    void appendBatchesAndInFlightRequestsStayBoundedAndRetryAfterTimeout() {
        List<LogEntry> initial = new ArrayList<>();
        for (int i = 0; i < 400; i++) initial.add(new LogEntry(1, "entry-" + i));
        TestStorage storage = new TestStorage(new Snapshot(0, 0, new byte[0]), initial);
        RecordingClock clock = new RecordingClock();
        CapturingTransport transport = new CapturingTransport();
        RaftNode leader = new RaftNode("N1", Set.of("N2"), clock, transport,
            storage, bound -> 0);

        leader.startElection();
        leader.onMessage("N2", new RequestVoteReply(1, "N2", true));
        AppendEntries initialProbe = transport.lastAppend();
        leader.onMessage("N2", new AppendEntriesReply(1, "N2", false,
            0, 1, 0, initialProbe.requestId()));
        AppendEntries batch = transport.lastAppend();
        assertEquals(256, batch.entries().size());

        int sentCount = transport.appendCount();
        clock.advance(50);
        leader.onTick();
        assertEquals(sentCount, transport.appendCount(),
            "a follower has at most one outstanding replication request");

        clock.advance(201);
        leader.onTick();
        AppendEntries retry = transport.lastAppend();
        assertEquals(sentCount + 1, transport.appendCount());
        assertEquals(batch.entries(), retry.entries());
        assertTrue(retry.entries().size() <= 256);
        assertTrue(retry.requestId() != batch.requestId());
    }

    @Test
    void laggingFollowerReceivesSnapshotInBoundedOrderedChunks() {
        byte[] image = new byte[150_000];
        for (int i = 0; i < image.length; i++) image[i] = (byte) (i % 251);
        TestStorage leaderStorage = new TestStorage(
            new Snapshot(1, 1, image), List.of());
        TestStorage followerStorage = new TestStorage(
            new Snapshot(0, 0, new byte[0]), List.of());
        RecordingClock clock = new RecordingClock();
        QueuedTransport transport = new QueuedTransport();
        RaftNode leader = new RaftNode("N1", Set.of("N2"), clock, transport,
            leaderStorage, bound -> 0);
        TestSnapshotMachine followerMachine = new TestSnapshotMachine();
        RaftNode follower = new RaftNode("N2", Set.of("N1"), clock, transport,
            followerStorage, bound -> 0).attachStateMachine(followerMachine);
        transport.nodes.put("N1", leader);
        transport.nodes.put("N2", follower);

        leader.startElection();
        transport.deliverAll();

        List<InstallSnapshot> chunks = transport.sent.stream()
            .filter(InstallSnapshot.class::isInstance)
            .map(InstallSnapshot.class::cast)
            .toList();
        assertTrue(chunks.size() >= 3, "150KB snapshot requires multiple chunks");
        long offset = 0;
        for (InstallSnapshot chunk : chunks) {
            assertEquals(offset, chunk.offset());
            assertTrue(chunk.data().length <= 64 * 1024);
            offset += chunk.data().length;
        }
        assertTrue(chunks.get(chunks.size() - 1).done());
        assertEquals(image.length, offset);
        assertArrayEquals(image, followerStorage.snapshot().data());
        assertArrayEquals(image, followerMachine.restored);
        assertEquals(1, followerStorage.snapshot().lastIncludedIndex());
        assertTrue(transport.sent.stream().filter(AppendEntries.class::isInstance)
            .map(AppendEntries.class::cast)
            .anyMatch(entries -> entries.prevLogIndex() == 1
                && entries.entries().stream().anyMatch(entry -> "NOOP".equals(entry.command()))),
            "normal log replication resumes after the snapshot boundary");
    }

    @Test
    void followerRejectsOutOfOrderSnapshotChunksAndInstallsOnlyTheCompleteImage() {
        TestStorage storage = new TestStorage(
            new Snapshot(0, 0, new byte[0]), List.of());
        QueuedTransport transport = new QueuedTransport();
        TestSnapshotMachine machine = new TestSnapshotMachine();
        RaftNode follower = new RaftNode("N2", Set.of("N1"), new RecordingClock(),
            transport, storage, bound -> 0).attachStateMachine(machine);

        follower.onMessage("N1", new InstallSnapshot(
            1, "N1", 2, 1, 1, new byte[] {2}, false, 1));
        assertFalse(transport.lastSnapshotReply().success());
        assertEquals(0, transport.lastSnapshotReply().nextOffset());

        follower.onMessage("N1", new InstallSnapshot(
            1, "N1", 2, 1, 0, new byte[] {1, 2}, false, 2));
        assertTrue(transport.lastSnapshotReply().success());
        assertEquals(2, transport.lastSnapshotReply().nextOffset());

        follower.onMessage("N1", new InstallSnapshot(
            1, "N1", 2, 1, 3, new byte[] {4}, false, 3));
        assertFalse(transport.lastSnapshotReply().success());
        assertEquals(2, transport.lastSnapshotReply().nextOffset());
        assertEquals(0, storage.snapshot().lastIncludedIndex());

        follower.onMessage("N1", new InstallSnapshot(
            1, "N1", 2, 1, 2, new byte[] {3}, true, 4));
        assertTrue(transport.lastSnapshotReply().success());
        assertArrayEquals(new byte[] {1, 2, 3}, storage.snapshot().data());
        assertArrayEquals(new byte[] {1, 2, 3}, machine.restored);
        assertEquals(2, follower.commitIndex());
        assertEquals(2, follower.lastApplied());

        follower.onMessage("N1", new InstallSnapshot(
            1, "N1", 2, 1, 0, new byte[] {9}, true, 5));
        assertTrue(transport.lastSnapshotReply().success());
        assertArrayEquals(new byte[] {1, 2, 3}, storage.snapshot().data());
    }

    @Test
    void compactedStorageRequiresASnapshotCapableStateMachine() {
        TestStorage storage = new TestStorage(
            new Snapshot(2, 1, new byte[] {1}), List.of());
        RaftNode node = new RaftNode("N2", Set.of("N1"), new RecordingClock(),
            new QueuedTransport(), storage, bound -> 0);

        assertThrows(IllegalArgumentException.class,
            () -> node.attachStateMachine(entry -> { }));
    }

    @Test
    void attachingSnapshotCapableStateMachineRestoresDurableSnapshot() {
        byte[] image = new byte[] {4, 5, 6};
        TestStorage storage = new TestStorage(new Snapshot(2, 1, image), List.of());
        TestSnapshotMachine machine = new TestSnapshotMachine();
        RaftNode node = new RaftNode("N2", Set.of("N1"), new RecordingClock(),
            new QueuedTransport(), storage, bound -> 0);

        node.attachStateMachine(machine);

        assertArrayEquals(image, machine.restored);
        assertEquals(2, node.commitIndex());
        assertEquals(2, node.lastApplied());
    }

    private static final class TestStorage implements Storage {
        private long term;
        private String votedFor;
        private Snapshot snapshot;
        private long logStartIndex;
        private List<LogEntry> log;

        private TestStorage(Snapshot snapshot, List<LogEntry> log) {
            this.snapshot = snapshot;
            this.logStartIndex = snapshot.lastIncludedIndex() + 1;
            this.log = new ArrayList<>(log);
        }

        @Override public long term() { return term; }
        @Override public String votedFor() { return votedFor; }
        @Override public void persistTermAndVote(long term, String votedFor) {
            this.term = term;
            this.votedFor = votedFor;
        }
        @Override public List<LogEntry> log() { return List.copyOf(log); }
        @Override public Snapshot snapshot() { return snapshot; }
        @Override public long lastLogIndex() { return logStartIndex + log.size() - 1; }
        @Override public long termAt(long index) {
            if (index == snapshot.lastIncludedIndex()) return snapshot.lastIncludedTerm();
            long offset = index - logStartIndex;
            return offset < 0 || offset >= log.size() ? -1 : log.get((int) offset).term();
        }
        @Override public void replaceLog(List<LogEntry> entries) {
            log = new ArrayList<>(entries);
        }
        @Override public void installSnapshot(Snapshot replacement) {
            boolean retain = replacement.lastIncludedIndex() <= lastLogIndex()
                && termAt(replacement.lastIncludedIndex()) == replacement.lastIncludedTerm();
            if (retain) {
                int remove = (int) (replacement.lastIncludedIndex() - logStartIndex + 1);
                log.subList(0, remove).clear();
            } else {
                log.clear();
            }
            snapshot = replacement;
            logStartIndex = replacement.lastIncludedIndex() + 1;
        }
    }

    private static final class TestSnapshotMachine implements SnapshotStateMachine {
        private byte[] restored = new byte[0];
        @Override public void apply(LogEntry entry) { }
        @Override public byte[] snapshotBytes() { return restored.clone(); }
        @Override public void restoreSnapshot(byte[] snapshot) { restored = snapshot.clone(); }
    }

    private static final class RecordingClock implements Clock {
        private long now;
        @Override public long millis() { return now; }
        @Override public void schedule(java.time.Duration delay, Runnable action) { }
        private void advance(long amount) { now += amount; }
    }

    private static final class CapturingTransport implements Transport {
        private final List<Object> sent = new ArrayList<>();
        @Override public void send(String from, String to, Object message) {
            sent.add(message);
        }
        private AppendEntries lastAppend() {
            return sent.stream().filter(AppendEntries.class::isInstance)
                .map(AppendEntries.class::cast).reduce((first, second) -> second)
                .orElseThrow();
        }
        private int appendCount() {
            return (int) sent.stream().filter(AppendEntries.class::isInstance).count();
        }
    }

    private static final class QueuedTransport implements Transport {
        private final ArrayDeque<Sent> queue = new ArrayDeque<>();
        private final Map<String, RaftNode> nodes = new HashMap<>();
        private final List<Object> sent = new ArrayList<>();

        @Override public void send(String from, String to, Object message) {
            sent.add(message);
            queue.addLast(new Sent(from, to, message));
        }

        private void deliverAll() {
            int delivered = 0;
            while (!queue.isEmpty()) {
                if (++delivered > 100) throw new AssertionError("message loop did not quiesce");
                Sent next = queue.removeFirst();
                nodes.get(next.to).onMessage(next.from, next.message);
            }
        }

        private MessageTypes.InstallSnapshotReply lastSnapshotReply() {
            return sent.stream().filter(MessageTypes.InstallSnapshotReply.class::isInstance)
                .map(MessageTypes.InstallSnapshotReply.class::cast)
                .reduce((first, second) -> second).orElseThrow();
        }
    }

    private record Sent(String from, String to, Object message) {}
}

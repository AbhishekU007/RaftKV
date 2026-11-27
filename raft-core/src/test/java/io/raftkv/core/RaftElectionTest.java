package io.raftkv.core;

import io.raftkv.core.MessageTypes.RequestVote;
import io.raftkv.core.MessageTypes.RequestVoteReply;
import io.raftkv.core.MessageTypes.AppendEntriesReply;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNull;

final class RaftElectionTest {
    @Test
    void voteIsGrantedOnlyOncePerTerm() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new RequestVote(1, "N2", 0, 0));
        node.onMessage("N3", new RequestVote(1, "N3", 0, 0));

        assertEquals(1, transport.replies.stream()
            .filter(reply -> reply instanceof RequestVoteReply
                && ((RequestVoteReply) reply).voteGranted())
            .count());
    }

    @Test
    void candidateLogRestrictionUsesTermThenIndex() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        storage.replaceLog(List.of(new LogEntry(3, "x")));
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new RequestVote(4, "N2", 0, 2));
        assertEquals(false, ((RequestVoteReply) transport.replies.get(0)).voteGranted());

        node.onMessage("N3", new RequestVote(5, "N3", 1, 3));
        assertEquals(true, ((RequestVoteReply) transport.replies.get(1)).voteGranted());
    }

    @Test
    void higherTermStepsDown() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new RequestVote(7, "N2", 0, 0));

        assertEquals(RaftNode.Role.FOLLOWER, node.role());
        assertEquals(7, node.currentTerm());
        assertEquals("N2", node.votedFor());
    }

    @Test
    void preVoteDoesNotBumpPersistentTerm() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new MessageTypes.PreVote(1, "N2", 0, 0));

        assertEquals(0, storage.term());
        assertNull(storage.votedFor());
    }

    @Test
    void randomizedElectionTimeoutIsWithin150And300Milliseconds() {
        for (int randomValue : List.of(0, 150)) {
            TestClock clock = new TestClock();
            RecordingStorage storage = new RecordingStorage();
            RecordingTransport transport = new RecordingTransport();
            RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
                bound -> {
                    assertEquals(151, bound);
                    return randomValue;
                });

            long timeout = node.electionDeadlineMillis();
            assertTrue(timeout >= 150 && timeout <= 300,
                "unexpected timeout: " + timeout);
        }
    }

    @Test
    void voteDeniedWhenCandidateLogIsLessUpToDate() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        storage.replaceLog(List.of(
            new LogEntry(3, "first"),
            new LogEntry(4, "second")));
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new RequestVote(5, "N2", 2, 3));

        assertFalse(((RequestVoteReply) transport.replies.get(0)).voteGranted());
    }

    @Test
    void walFailureStopsNodeAndDoesNotSendRequestVoteReply() {
        TestClock clock = new TestClock();
        ThrowingStorage storage = new ThrowingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new RequestVote(1, "N2", 0, 0));

        assertEquals(RaftNode.Role.STOPPED, node.role());
        assertTrue(transport.replies.isEmpty(),
            "a dependent RPC reply must not be sent after persistence failure");
    }

    @Test
    void appendWalFailureStopsNodeAndDoesNotSendAppendReply() {
        TestClock clock = new TestClock();
        ThrowingLogStorage storage = new ThrowingLogStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new MessageTypes.AppendEntries(
            1, "N2", 0, 0, List.of(new LogEntry(1, "PUT|k|v")), 0));

        assertEquals(RaftNode.Role.STOPPED, node.role());
        assertTrue(transport.replies.isEmpty(),
            "AppendEntries success must not be sent after log persistence failure");
    }

    @Test
    void figureEightOldTermEntryOnMajorityIsNotCommitted() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        storage.persistTermAndVote(1, null);
        storage.replaceLog(List.of(new LogEntry(1, "old-term-entry")));
        RaftNode node = new RaftNode("N1", Set.of("N2", "N3"), clock,
            transport, storage, bound -> 0);

        node.startElection();
        node.onMessage("N2", new RequestVoteReply(2, "N2", true));
        node.onMessage("N3", new RequestVoteReply(2, "N3", true));
        assertEquals(RaftNode.Role.LEADER, node.role());

        node.onMessage("N2", new AppendEntriesReply(2, "N2", true, 0, 1));
        node.onMessage("N3", new AppendEntriesReply(2, "N3", true, 0, 1));

        assertEquals(0, node.commitIndex(),
            "old-term entry must not be committed by majority alone");

        assertTrue(node.propose("current-term-entry"));
        node.onMessage("N2", new AppendEntriesReply(2, "N2", true, 0, 3));
        node.onMessage("N3", new AppendEntriesReply(2, "N3", true, 0, 3));

        assertEquals(3, node.commitIndex(),
            "committing a current-term entry may indirectly commit prior entries");
    }

    private static final class TestClock implements Clock {
        private long millis;
        @Override public long millis() { return millis; }
        @Override public void schedule(java.time.Duration delay, Runnable action) { }
        void advance(long by) { millis += by; }
    }

    private static final class RecordingStorage implements Storage {
        private long term;
        private String votedFor;
        private List<LogEntry> log = new ArrayList<>();
        @Override public long term() { return term; }
        @Override public String votedFor() { return votedFor; }
        @Override public void persistTermAndVote(long term, String votedFor) {
            this.term = term;
            this.votedFor = votedFor;
        }
        @Override public List<LogEntry> log() { return List.copyOf(log); }
        @Override public void replaceLog(List<LogEntry> entries) { log = new ArrayList<>(entries); }
    }

    private static final class RecordingTransport implements Transport {
        final List<Object> replies = new ArrayList<>();
        @Override public void send(String from, String to, Object message) { replies.add(message); }
    }

    private static final class ThrowingStorage implements Storage {
        @Override public long term() { return 0; }
        @Override public String votedFor() { return null; }
        @Override public void persistTermAndVote(long term, String votedFor) {
            throw new IllegalStateException("simulated WAL append failure");
        }
        @Override public List<LogEntry> log() { return List.of(); }
        @Override public void replaceLog(List<LogEntry> entries) {
            throw new IllegalStateException("simulated WAL append failure");
        }
    }

    private static final class ThrowingLogStorage implements Storage {
        private long term;
        @Override public long term() { return term; }
        @Override public String votedFor() { return null; }
        @Override public void persistTermAndVote(long term, String votedFor) { this.term = term; }
        @Override public List<LogEntry> log() { return List.of(); }
        @Override public void replaceLog(List<LogEntry> entries) {
            throw new IllegalStateException("simulated WAL log append failure");
        }
    }
}

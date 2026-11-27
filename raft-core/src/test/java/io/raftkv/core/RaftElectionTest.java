package io.raftkv.core;

import io.raftkv.core.MessageTypes.RequestVote;
import io.raftkv.core.MessageTypes.RequestVoteReply;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
}

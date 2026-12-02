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
    void preVoteIsDeniedWhileARecentLeaderHeartbeatIsKnown() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new MessageTypes.AppendEntries(0, "N2", 0, 0,
            List.of(), 0));
        node.onMessage("N2", new MessageTypes.PreVote(1, "N2", 0, 0));
        assertFalse(((MessageTypes.PreVoteReply) transport.replies.get(1)).voteGranted());

        clock.advance(150);
        node.onMessage("N2", new MessageTypes.PreVote(1, "N2", 0, 0));
        assertTrue(((MessageTypes.PreVoteReply) transport.replies.get(2)).voteGranted());
    }

    @Test
    void preVoteAllowsCandidateSeveralTermsAheadAfterLeaderContactExpires() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new MessageTypes.AppendEntries(2, "N2", 0, 0,
            List.of(), 0));
        clock.advance(150);
        node.onMessage("N3", new MessageTypes.PreVote(4, "N3", 0, 0));

        assertTrue(((MessageTypes.PreVoteReply) transport.replies.get(1)).voteGranted());
        assertEquals(2, storage.term(), "pre-vote must not persistently bump the term");
    }

    @Test
    void preVoteStartsAfterSeed2531HeartbeatQuietInterval() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N0", Set.of("N1"), clock, transport, storage,
            bound -> 12);

        clock.advance(4815);
        node.onMessage("N1", new MessageTypes.AppendEntries(0, "N1", 0, 0,
            List.of(), 0));
        assertEquals(4977, node.electionDeadlineMillis());

        clock.advance(161);
        node.onTick();
        assertTrue(transport.replies.stream()
            .noneMatch(MessageTypes.PreVote.class::isInstance));
        clock.advance(1);
        node.onTick();

        MessageTypes.PreVote request = transport.replies.stream()
            .filter(MessageTypes.PreVote.class::isInstance)
            .map(MessageTypes.PreVote.class::cast)
            .findFirst().orElseThrow();
        assertEquals(1, request.term());
        assertEquals(4815, node.lastLeaderContactMillis());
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
    void higherLastLogTermWinsEvenWhenCandidateLogIsShorter() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        storage.replaceLog(List.of(
            new LogEntry(3, "first"),
            new LogEntry(4, "last")));
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new RequestVote(5, "N2", 1, 5));

        assertTrue(((RequestVoteReply) transport.replies.get(0)).voteGranted(),
            "last-log term takes precedence over log length");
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
    void successfulAppendEntriesReplyReportsMatchedIndexForLeaderProgress() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new MessageTypes.AppendEntries(
            1, "N2", 0, 0, List.of(new LogEntry(1, "entry")), 0));

        AppendEntriesReply reply = transport.replies.stream()
            .filter(AppendEntriesReply.class::isInstance)
            .map(AppendEntriesReply.class::cast)
            .findFirst().orElseThrow();
        assertTrue(reply.success());
        assertEquals(0, reply.conflictTerm());
        assertEquals(1, reply.conflictIndex(),
            "leader progress depends on the matched index in conflictIndex");
    }

    @Test
    void staleAndConflictingAppendEntriesCannotReplaceTheFollowerSuffix() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        storage.persistTermAndVote(2, null);
        storage.replaceLog(List.of(
            new LogEntry(1, "old-prefix"),
            new LogEntry(1, "old-suffix")));
        RaftNode node = new RaftNode("N1", Set.of("N2"), clock, transport, storage,
            bound -> 0);

        node.onMessage("N2", new MessageTypes.AppendEntries(
            1, "N2", 0, 0, List.of(new LogEntry(1, "stale")), 2));
        AppendEntriesReply stale = transport.replies.stream()
            .filter(AppendEntriesReply.class::isInstance)
            .map(AppendEntriesReply.class::cast).reduce((first, second) -> second)
            .orElseThrow();
        assertFalse(stale.success());
        assertEquals(2, stale.term());
        assertEquals(2, storage.lastLogIndex());
        assertEquals("old-suffix", storage.log().get(1).command());

        node.onMessage("N2", new MessageTypes.AppendEntries(
            2, "N2", 2, 9, List.of(), 2));
        AppendEntriesReply conflict = transport.replies.stream()
            .filter(AppendEntriesReply.class::isInstance)
            .map(AppendEntriesReply.class::cast).reduce((first, second) -> second)
            .orElseThrow();
        assertFalse(conflict.success());
        assertEquals(1, conflict.conflictTerm());
        assertEquals(1, conflict.conflictIndex());
        assertEquals(2, storage.lastLogIndex());

        node.onMessage("N2", new MessageTypes.AppendEntries(
            2, "N2", 0, 0, List.of(new LogEntry(2, "replacement")), 1));
        AppendEntriesReply accepted = transport.replies.stream()
            .filter(AppendEntriesReply.class::isInstance)
            .map(AppendEntriesReply.class::cast).reduce((first, second) -> second)
            .orElseThrow();
        assertTrue(accepted.success());
        assertEquals(List.of(new LogEntry(2, "replacement")), storage.log());
        assertEquals(1, node.commitIndex());
    }

    @Test
    void leaderCountsItsOwnNewEntriesAndIgnoresStaleFollowerProgress() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2", "N3"), clock, transport, storage,
            bound -> 0);

        node.startElection();
        node.onMessage("N2", new RequestVoteReply(1, "N2", true));
        MessageTypes.AppendEntries noOp = lastAppend(transport, "N2");
        acknowledge(node, "N2", noOp, 1);
        assertEquals(1, node.commitIndex(), "the leader no-op should commit with one follower");

        assertTrue(node.propose("first"));
        MessageTypes.AppendEntries firstWrite = lastAppend(transport, "N2");
        acknowledge(node, "N2", firstWrite, 2);
        assertEquals(2, node.commitIndex(),
            "leader plus one follower is a majority in a three-node cluster");

        acknowledge(node, "N2", noOp, 1);
        assertTrue(node.propose("second"));
        assertTrue(transport.replies.stream()
            .filter(MessageTypes.AppendEntries.class::isInstance)
            .map(MessageTypes.AppendEntries.class::cast)
            .anyMatch(request -> request.prevLogIndex() == 2),
            "a delayed success must not regress the follower's next index");
    }

    @Test
    void attachedStateMachineAppliesOnlyCommittedEntriesInOrder() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        List<String> applied = new ArrayList<>();
        RaftNode node = new RaftNode("N1", Set.of("N2", "N3"), clock,
            transport, storage, bound -> 0).attachStateMachine(
                entry -> applied.add(entry.command()));

        node.startElection();
        node.onMessage("N2", new RequestVoteReply(1, "N2", true));
        MessageTypes.AppendEntries noOp = lastAppend(transport, "N2");
        acknowledge(node, "N2", noOp, 1);
        assertEquals(List.of("NOOP"), applied);

        assertTrue(node.propose("PUT|key|value"));
        assertEquals(List.of("NOOP"), applied,
            "an uncommitted proposal must not reach the state machine");
        MessageTypes.AppendEntries write = lastAppend(transport, "N2");
        acknowledge(node, "N2", write, 2);

        assertEquals(List.of("NOOP", "PUT|key|value"), applied);
        assertEquals(node.commitIndex(), node.lastApplied());
    }

    @Test
    void figureEightOldTermEntryCommitsOnlyWithCurrentTermEntry() {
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

        assertEquals(0, node.commitIndex(),
            "an old-term entry is not committable before a current-term entry reaches quorum");

        MessageTypes.AppendEntries noOp = lastAppend(transport, "N2");
        acknowledge(node, "N2", noOp, 2);
        assertEquals(2, node.commitIndex(),
            "the current-term no-op commits the preceding old-term entry indirectly");
        assertTrue(node.propose("current-term-entry"));
        MessageTypes.AppendEntries currentEntry = lastAppend(transport, "N2");
        acknowledge(node, "N2", currentEntry, 3);

        assertEquals(3, node.commitIndex(),
            "committing a current-term entry may indirectly commit prior entries");
    }

    @Test
    void readIndexWaitsForLeaderNoOpCommitAndHeartbeatQuorum() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2", "N3"), clock,
            transport, storage, bound -> 0);

        node.startElection();
        node.onMessage("N2", new RequestVoteReply(1, "N2", true));
        node.onMessage("N3", new RequestVoteReply(1, "N3", true));
        long readId = node.beginReadIndex();
        assertTrue(transport.replies.stream()
            .filter(MessageTypes.AppendEntries.class::isInstance)
            .map(MessageTypes.AppendEntries.class::cast)
            .noneMatch(request -> request.readContextId() == readId),
            "ReadIndex heartbeats must wait for the leader no-op to commit");

        MessageTypes.AppendEntries initialNoOp = lastAppend(transport, "N2");
        acknowledge(node, "N2", initialNoOp, 1);
        MessageTypes.AppendEntries readHeartbeat = transport.replies.stream()
            .filter(MessageTypes.AppendEntries.class::isInstance)
            .map(MessageTypes.AppendEntries.class::cast)
            .filter(request -> request.readContextId() == readId)
            .findFirst().orElseThrow(() ->
                new AssertionError("a read round must start after the no-op commits"));
        assertTrue(node.pollReadIndex(readId).isEmpty(),
            "self acknowledgement is not a quorum");
        acknowledge(node, "N2", readHeartbeat,
            readHeartbeat.prevLogIndex() + readHeartbeat.entries().size());
        assertEquals(1, node.pollReadIndex(readId).orElseThrow());
    }

    @Test
    void cancelledAndTermInvalidatedReadIndexesNeverComplete() {
        TestClock clock = new TestClock();
        RecordingStorage storage = new RecordingStorage();
        RecordingTransport transport = new RecordingTransport();
        RaftNode node = new RaftNode("N1", Set.of("N2", "N3"), clock,
            transport, storage, bound -> 0);

        node.startElection();
        node.onMessage("N2", new RequestVoteReply(1, "N2", true));
        MessageTypes.AppendEntries noOp = lastAppend(transport, "N2");
        acknowledge(node, "N2", noOp, 1);

        long cancelledRead = node.beginReadIndex();
        node.cancelReadIndex(cancelledRead);
        assertTrue(node.pollReadIndex(cancelledRead).isEmpty());

        long pendingRead = node.beginReadIndex();
        node.onMessage("N3", new RequestVote(2, "N3", node.log().size(), 1));

        assertEquals(RaftNode.Role.FOLLOWER, node.role());
        assertTrue(node.pollReadIndex(pendingRead).isEmpty());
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
        final List<Sent> sent = new ArrayList<>();
        @Override public void send(String from, String to, Object message) {
            replies.add(message);
            sent.add(new Sent(to, message));
        }
    }

    private static MessageTypes.AppendEntries lastAppend(
        RecordingTransport transport, String peer) {
        return transport.sent.stream()
            .filter(sent -> sent.to.equals(peer)
                && sent.message instanceof MessageTypes.AppendEntries)
            .map(sent -> (MessageTypes.AppendEntries) sent.message)
            .reduce((first, second) -> second)
            .orElseThrow();
    }

    private static void acknowledge(RaftNode node, String peer,
                                    MessageTypes.AppendEntries request, long matchedIndex) {
        node.onMessage(peer, new AppendEntriesReply(request.term(), peer, true,
            0, matchedIndex, request.readContextId(), request.requestId()));
    }

    private record Sent(String to, Object message) {}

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

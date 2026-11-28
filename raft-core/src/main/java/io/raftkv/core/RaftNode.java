package io.raftkv.core;

import io.raftkv.core.MessageTypes.*;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Single-threaded Raft state machine. It contains no I/O or threads and is driven by
 * onMessage/onTick; public state is exposed only for testing and status reporting.
 * Election rules follow Raft Figure 2.
 */
public final class RaftNode {
    public enum Role { FOLLOWER, CANDIDATE, LEADER, STOPPED }

    private final String nodeId;
    private final Set<String> peers;
    private final Clock clock;
    private final Transport transport;
    private final Storage storage;
    private final RandomSource random;

    private Role role = Role.FOLLOWER;
    private long currentTerm;
    private String votedFor;
    private String leaderId;
    private long electionDeadline;
    private long lastLeaderContactMillis = Long.MIN_VALUE;
    private long heartbeatDeadline;
    private long prevoteProposedTerm;
    private final Set<String> prevoteVoters = new HashSet<>();
    private final Set<String> voteVoters = new HashSet<>();
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private final Map<Long, PendingRead> pendingReads = new HashMap<>();
    private long nextReadContextId;
    private long leaderNoopIndex;
    private StateMachine stateMachine;
    private long commitIndex;
    private long lastApplied;

    /** Creates an event-driven node that owns the supplied interfaces. */
    public RaftNode(String nodeId, Set<String> peers, Clock clock, Transport transport,
                    Storage storage, RandomSource random) {
        this.nodeId = nodeId;
        this.peers = Set.copyOf(peers);
        this.clock = clock;
        this.transport = transport;
        this.storage = storage;
        this.random = random;
        this.currentTerm = storage.term();
        this.votedFor = storage.votedFor();
        resetElectionTimer();
    }

    /** Attaches a replicated state machine; applying it never changes raft-core I/O ownership. */
    public RaftNode attachStateMachine(StateMachine stateMachine) {
        this.stateMachine = stateMachine;
        applyCommittedEntries();
        return this;
    }

    public String nodeId() { return nodeId; }
    public Role role() { return role; }
    public long currentTerm() { return currentTerm; }
    public String leaderId() { return leaderId; }
    public String votedFor() { return votedFor; }
    /** Returns the logical election deadline for status and deterministic test checks. */
    public long electionDeadlineMillis() { return electionDeadline; }
    /** Returns the last valid AppendEntries receive time for election diagnostics. */
    public long lastLeaderContactMillis() { return lastLeaderContactMillis; }
    public List<LogEntry> log() { return storage.log(); }
    public long commitIndex() { return commitIndex; }
    public long lastApplied() { return lastApplied; }

    /** Starts a quorum-confirmed ReadIndex round; results are polled on the node's owner thread. */
    public long beginReadIndex() {
        if (role != Role.LEADER) throw new IllegalStateException("ReadIndex requires leadership");
        long id = ++nextReadContextId;
        pendingReads.put(id, new PendingRead(currentTerm));
        startPendingReadRounds();
        return id;
    }

    /** Returns and consumes a completed read index, or empty while it is still pending. */
    public OptionalLong pollReadIndex(long id) {
        PendingRead pending = pendingReads.get(id);
        if (pending == null || !pending.roundStarted) {
            return OptionalLong.empty();
        }
        if (pending.acknowledgements.size() < quorum()
            || commitIndex < leaderNoopIndex || pending.term != currentTerm
            || role != Role.LEADER) {
            return OptionalLong.empty();
        }
        pendingReads.remove(id);
        return OptionalLong.of(pending.readIndex);
    }

    public void cancelReadIndex(long id) {
        pendingReads.remove(id);
    }

    /** Appends a client command locally and replicates it after the node becomes leader. */
    public boolean propose(String command) {
        if (role != Role.LEADER) return false;
        List<LogEntry> entries = new java.util.ArrayList<>(storage.log());
        entries.add(new LogEntry(currentTerm, command));
        if (!replaceLog(entries)) return false;
        matchIndex.put(nodeId, lastLogIndex());
        broadcastAppendEntries();
        return true;
    }

    /** Processes one timer tick or an externally injected election deadline. */
    public void onTick() {
        if (role == Role.STOPPED) return;
        long now = clock.millis();
        if (role == Role.LEADER) {
            if (now >= heartbeatDeadline) {
                broadcastAppendEntries();
                heartbeatDeadline = now + 50;
            }
            return;
        }
        if (now >= electionDeadline) {
            startPreVote();
        }
    }

    /** Handles exactly one Raft message and returns only transport actions. */
    public void onMessage(String from, Object message) {
        if (role == Role.STOPPED) return;
        if (message instanceof PreVote request) handlePreVote(from, request);
        else if (message instanceof PreVoteReply reply) handlePreVoteReply(reply);
        else if (message instanceof RequestVote request) handleRequestVote(from, request);
        else if (message instanceof RequestVoteReply reply) handleRequestVoteReply(reply);
        else if (message instanceof AppendEntries request) handleAppendEntries(from, request);
        else if (message instanceof AppendEntriesReply reply) handleAppendEntriesReply(reply);
        else if (message instanceof InstallSnapshot request) handleInstallSnapshot(from, request);
    }

    private void handlePreVote(String from, PreVote request) {
        boolean granted = request.term() == currentTerm + 1
            && role != Role.LEADER
            && !hasRecentLeaderContact()
            && isUpToDate(request.lastLogIndex(), request.lastLogTerm());
        transport.send(nodeId, from, new PreVoteReply(request.term(), nodeId, granted));
    }

    private void handlePreVoteReply(PreVoteReply reply) {
        if (role != Role.CANDIDATE || reply.term() != prevoteProposedTerm) return;
        if (reply.voteGranted()) prevoteVoters.add(reply.voterId());
        if (prevoteVoters.size() >= quorum()) startElection();
    }

    private void startPreVote() {
        role = Role.CANDIDATE;
        leaderId = null;
        prevoteProposedTerm = currentTerm + 1;
        prevoteVoters.clear();
        prevoteVoters.add(nodeId);
        for (String peer : peers) {
            transport.send(nodeId, peer, new PreVote(
                prevoteProposedTerm, nodeId, lastLogIndex(), lastLogTerm()));
        }
        resetElectionTimer();
    }

    /** Starts a real election and is public for event-loop and test integration. */
    public void startElection() {
        role = Role.CANDIDATE;
        currentTerm++;
        votedFor = nodeId;
        if (!persistTermAndVote(currentTerm, votedFor)) return;
        voteVoters.clear();
        voteVoters.add(nodeId);
        leaderId = null;
        prevoteVoters.clear();
        for (String peer : peers) {
            transport.send(nodeId, peer, new RequestVote(
                currentTerm, nodeId, lastLogIndex(), lastLogTerm()));
        }
        resetElectionTimer();
    }

    private void handleRequestVote(String from, RequestVote request) {
        if (request.term() > currentTerm) stepDown(request.term(), null);
        boolean granted = request.term() == currentTerm
            && (votedFor == null || votedFor.equals(from) || votedFor.isBlank())
            && isUpToDate(request.lastLogIndex(), request.lastLogTerm());
        if (granted) {
            votedFor = from;
            if (!persistTermAndVote(currentTerm, votedFor)) return;
            resetElectionTimer();
        }
        transport.send(nodeId, from, new RequestVoteReply(currentTerm, nodeId, granted));
    }

    private void handleRequestVoteReply(RequestVoteReply reply) {
        if (reply.term() > currentTerm) {
            stepDown(reply.term(), null);
            return;
        }
        if (role != Role.CANDIDATE || reply.term() != currentTerm || !reply.voteGranted()) return;
        voteVoters.add(reply.voterId());
        if (voteVoters.size() >= quorum()) becomeLeader();
    }

    private void becomeLeader() {
        if (role != Role.CANDIDATE) return;
        role = Role.LEADER;
        leaderId = nodeId;
        voteVoters.clear();
        for (String peer : peers) {
            nextIndex.put(peer, lastLogIndex() + 1);
            matchIndex.put(peer, 0L);
        }
        List<LogEntry> entries = new java.util.ArrayList<>(storage.log());
        entries.add(new LogEntry(currentTerm, "NOOP"));
        if (!replaceLog(entries)) return;
        leaderNoopIndex = lastLogIndex();
        matchIndex.put(nodeId, lastLogIndex());
        heartbeatDeadline = 0;
        broadcastAppendEntries();
        advanceCommitIndex();
    }

    private void handleAppendEntries(String from, AppendEntries request) {
        if (request.term() > currentTerm) stepDown(request.term(), from);
        if (request.term() < currentTerm) {
            transport.send(nodeId, from,
                new AppendEntriesReply(currentTerm, nodeId, false, 0, 0));
            return;
        }
        leaderId = from;
        if (role != Role.FOLLOWER) role = Role.FOLLOWER;
        lastLeaderContactMillis = clock.millis();
        resetElectionTimer();

        if (!matchesPrev(request.prevLogIndex(), request.prevLogTerm())) {
            transport.send(nodeId, from, conflictReply(request.prevLogIndex()));
            return;
        }

        List<LogEntry> local = new java.util.ArrayList<>(storage.log());
        boolean changed = false;
        for (int i = 0; i < request.entries().size(); i++) {
            long index = request.prevLogIndex() + i + 1;
            LogEntry incoming = request.entries().get(i);
            if (index <= local.size()) {
                LogEntry existing = local.get((int) index - 1);
                if (existing.term() != incoming.term() || !existing.command().equals(incoming.command())) {
                    while (local.size() >= index) local.remove(local.size() - 1);
                    changed = true;
                } else {
                    continue;
                }
            }
            local.add(incoming);
            changed = true;
        }
        if (changed && !replaceLog(local)) return;
        if (request.leaderCommit() > commitIndex) {
            commitIndex = Math.min(request.leaderCommit(), storage.log().size());
            applyCommittedEntries();
        }
        transport.send(nodeId, from,
            new AppendEntriesReply(currentTerm, nodeId, true, 0,
                request.prevLogIndex() + request.entries().size(), request.readContextId()));
    }

    private void handleAppendEntriesReply(AppendEntriesReply reply) {
        if (reply.term() > currentTerm) {
            stepDown(reply.term(), null);
            return;
        }
        if (role != Role.LEADER || reply.term() != currentTerm) return;
        String follower = reply.followerId();
        if (reply.success()) {
            long matched = Math.max(matchIndex.getOrDefault(follower, 0L),
                reply.conflictIndex());
            matchIndex.put(follower, matched);
            nextIndex.put(follower, matched + 1);
            if (reply.readContextId() != 0) {
                PendingRead read = pendingReads.get(reply.readContextId());
                if (read != null && read.roundStarted && read.term == currentTerm) {
                    read.acknowledgements.add(follower);
                }
            }
            advanceCommitIndex();
        } else {
            long next = nextIndex.getOrDefault(follower, 1L);
            if (reply.conflictTerm() > 0) {
                long first = firstIndexOfTerm(reply.conflictTerm());
                next = first > 0 ? first : reply.conflictIndex();
            } else {
                next = Math.max(1, reply.conflictIndex());
            }
            next = Math.max(next, matchIndex.getOrDefault(follower, 0L) + 1);
            nextIndex.put(follower, next);
            broadcastAppendEntries();
        }
    }

    private void handleInstallSnapshot(String from, InstallSnapshot request) {
        if (request.term() > currentTerm) stepDown(request.term(), from);
        transport.send(nodeId, from,
            new InstallSnapshotReply(currentTerm, nodeId, request.term() == currentTerm));
    }

    private void stepDown(long term, String newLeaderId) {
        pendingReads.clear();
        currentTerm = term;
        votedFor = null;
        if (!persistTermAndVote(currentTerm, votedFor)) return;
        role = Role.FOLLOWER;
        leaderId = newLeaderId;
        resetElectionTimer();
    }

    private boolean persistTermAndVote(long term, String vote) {
        try {
            storage.persistTermAndVote(term, vote);
            return true;
        } catch (RuntimeException e) {
            stopAfterPersistenceFailure(e);
            return false;
        }
    }

    private boolean replaceLog(List<LogEntry> entries) {
        try {
            storage.replaceLog(entries);
            return true;
        } catch (RuntimeException e) {
            stopAfterPersistenceFailure(e);
            return false;
        }
    }

    private void stopAfterPersistenceFailure(RuntimeException failure) {
        pendingReads.clear();
        role = Role.STOPPED;
        leaderId = null;
        electionDeadline = Long.MAX_VALUE;
    }

    private void broadcast(Object message) {
        for (String peer : peers) transport.send(nodeId, peer, message);
    }

    /** Sends the follower's next expected suffix; this is bounded by one AppendEntries batch. */
    private void broadcastAppendEntries() {
        if (role != Role.LEADER) return;
        for (String peer : peers) {
            long next = nextIndex.getOrDefault(peer, lastLogIndex() + 1);
            long prev = Math.max(0, next - 1);
            long prevTerm = prev == 0 ? 0 : storage.log().get((int) prev - 1).term();
            long from = Math.min(next, lastLogIndex() + 1);
            int fromOffset = (int) (from - 1);
            int endOffset = Math.min(storage.log().size(), fromOffset + 256);
            List<LogEntry> entries = storage.log().subList(
                Math.max(0, fromOffset), Math.max(0, endOffset));
            transport.send(nodeId, peer, new AppendEntries(
                currentTerm, nodeId, prev, prevTerm, entries, commitIndex));
        }
    }

    private boolean matchesPrev(long prevIndex, long prevTerm) {
        if (prevIndex == 0) return true;
        if (prevIndex > storage.log().size()) return false;
        return storage.log().get((int) prevIndex - 1).term() == prevTerm;
    }

    private AppendEntriesReply conflictReply(long prevIndex) {
        if (prevIndex > storage.log().size()) {
            return new AppendEntriesReply(
                currentTerm, nodeId, false, 0, storage.log().size() + 1);
        }
        long conflictingTerm = storage.log().get((int) prevIndex - 1).term();
        long first = firstIndexOfTerm(conflictingTerm);
        return new AppendEntriesReply(
            currentTerm, nodeId, false, conflictingTerm, first);
    }

    private long firstIndexOfTerm(long term) {
        List<LogEntry> entries = storage.log();
        for (int i = 0; i < entries.size(); i++) {
            if (entries.get(i).term() == term) return i + 1;
        }
        return 0;
    }

    private void advanceCommitIndex() {
        int size = storage.log().size();
        for (int index = size; index > commitIndex; index--) {
            if (storage.log().get(index - 1).term() != currentTerm) continue;
            int replicated = 0;
            for (long match : matchIndex.values()) {
                if (match >= index) replicated++;
            }
            if (replicated >= quorum()) {
                commitIndex = index;
                applyCommittedEntries();
                startPendingReadRounds();
                return;
            }
        }
    }

    private void applyCommittedEntries() {
        if (stateMachine == null) return;
        List<LogEntry> entries = storage.log();
        while (lastApplied < commitIndex) {
            lastApplied++;
            stateMachine.apply(entries.get((int) lastApplied - 1));
        }
    }

    private boolean isUpToDate(long candidateIndex, long candidateTerm) {
        long localIndex = lastLogIndex();
        long localTerm = lastLogTerm();
        return candidateTerm > localTerm || (candidateTerm == localTerm && candidateIndex >= localIndex);
    }

    private boolean hasRecentLeaderContact() {
        return lastLeaderContactMillis != Long.MIN_VALUE
            && clock.millis() - lastLeaderContactMillis < 150;
    }

    private long lastLogIndex() {
        return storage.log().size();
    }

    private long lastLogTerm() {
        List<LogEntry> log = storage.log();
        return log.isEmpty() ? 0 : log.get(log.size() - 1).term();
    }

    private long lastAppliedIndex() {
        return 0;
    }

    private int quorum() {
        return (peers.size() + 1) / 2 + 1;
    }

    private void startPendingReadRounds() {
        if (role != Role.LEADER || commitIndex < leaderNoopIndex) return;
        for (Map.Entry<Long, PendingRead> entry : pendingReads.entrySet()) {
            PendingRead read = entry.getValue();
            if (read.roundStarted || read.term != currentTerm) continue;
            read.roundStarted = true;
            read.readIndex = commitIndex;
            read.acknowledgements.add(nodeId);
            sendAppendEntries(entry.getKey());
        }
    }

    private void sendAppendEntries(long readContextId) {
        if (role != Role.LEADER) return;
        for (String peer : peers) {
            long next = nextIndex.getOrDefault(peer, lastLogIndex() + 1);
            long prev = Math.max(0, next - 1);
            long prevTerm = prev == 0 ? 0 : storage.log().get((int) prev - 1).term();
            long from = Math.min(next, lastLogIndex() + 1);
            int fromOffset = (int) (from - 1);
            int endOffset = Math.min(storage.log().size(), fromOffset + 256);
            List<LogEntry> entries = storage.log().subList(
                Math.max(0, fromOffset), Math.max(0, endOffset));
            transport.send(nodeId, peer, new AppendEntries(
                currentTerm, nodeId, prev, prevTerm, entries, commitIndex, readContextId));
        }
    }

    private void resetElectionTimer() {
        electionDeadline = clock.millis() + random.nextInt(151) + 150;
    }

    private static final class PendingRead {
        private final long term;
        private final Set<String> acknowledgements = new HashSet<>();
        private boolean roundStarted;
        private long readIndex;

        private PendingRead(long term) {
            this.term = term;
        }
    }
}

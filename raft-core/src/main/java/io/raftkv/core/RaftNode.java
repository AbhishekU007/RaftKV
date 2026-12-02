package io.raftkv.core;

import io.raftkv.core.MessageTypes.*;

import java.io.ByteArrayOutputStream;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;

/**
 * Single-threaded Raft state machine. It contains no I/O or threads and is driven by
 * onMessage/onTick; public state is exposed only for testing and status reporting.
 * Election rules follow Raft Figure 2.
 */
public final class RaftNode {
    public enum Role { FOLLOWER, CANDIDATE, LEADER, STOPPED }
    private static final int MAX_APPEND_ENTRIES = 256;
    private static final int SNAPSHOT_CHUNK_BYTES = 64 * 1024;
    private static final int MAX_SNAPSHOT_BYTES = 64 * 1024 * 1024;
    private static final long REQUEST_TIMEOUT_MILLIS = 250;
    private static final long SNAPSHOT_THRESHOLD_ENTRIES = 64;

    private final String nodeId;
    private final Set<String> peers;
    private final Clock clock;
    private final Transport transport;
    private final Storage storage;
    private final RandomSource random;
    private final LogFreshnessPolicy logFreshnessPolicy;
    private final VoteGrantPolicy voteGrantPolicy;
    private final CurrentTermCommitPolicy currentTermCommitPolicy;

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
    private final Map<String, InFlight> inFlight = new HashMap<>();
    private final Map<String, SnapshotTransfer> snapshotTransfers = new HashMap<>();
    private final Map<String, SnapshotReceiver> snapshotReceivers = new HashMap<>();
    private final Map<Long, PendingRead> pendingReads = new HashMap<>();
    private long nextReadContextId;
    private long nextRequestId;
    private long leaderNoopIndex;
    private StateMachine stateMachine;
    private long commitIndex;
    private long lastApplied;

    /** Creates an event-driven node that owns the supplied interfaces. */
    public RaftNode(String nodeId, Set<String> peers, Clock clock, Transport transport,
                    Storage storage, RandomSource random) {
        this(nodeId, peers, clock, transport, storage, random,
            RaftNode::candidateIsAtLeastAsUpToDate,
            VoteGrantPolicy.oneVotePerTerm(),
            CurrentTermCommitPolicy.currentTermOnly());
    }

    /** Allows deterministic tests to inject vote-freshness faults without global state. */
    public RaftNode(String nodeId, Set<String> peers, Clock clock, Transport transport,
                    Storage storage, RandomSource random,
                    LogFreshnessPolicy logFreshnessPolicy) {
        this(nodeId, peers, clock, transport, storage, random, logFreshnessPolicy,
            VoteGrantPolicy.oneVotePerTerm(),
            CurrentTermCommitPolicy.currentTermOnly());
    }

    public RaftNode(String nodeId, Set<String> peers, Clock clock, Transport transport,
                    Storage storage, RandomSource random,
                    LogFreshnessPolicy logFreshnessPolicy,
                    VoteGrantPolicy voteGrantPolicy,
                    CurrentTermCommitPolicy currentTermCommitPolicy) {
        this.nodeId = nodeId;
        this.peers = Collections.unmodifiableSet(new TreeSet<>(peers));
        this.clock = clock;
        this.transport = transport;
        this.storage = storage;
        this.random = random;
        this.logFreshnessPolicy = Objects.requireNonNull(
            logFreshnessPolicy, "logFreshnessPolicy");
        this.voteGrantPolicy = Objects.requireNonNull(voteGrantPolicy, "voteGrantPolicy");
        this.currentTermCommitPolicy = Objects.requireNonNull(
            currentTermCommitPolicy, "currentTermCommitPolicy");
        this.currentTerm = storage.term();
        this.votedFor = storage.votedFor();
        this.commitIndex = storage.snapshot().lastIncludedIndex();
        this.lastApplied = this.commitIndex;
        resetElectionTimer();
    }

    /** Attaches a replicated state machine; applying it never changes raft-core I/O ownership. */
    public RaftNode attachStateMachine(StateMachine stateMachine) {
        this.stateMachine = stateMachine;
        Snapshot snapshot = storage.snapshot();
        if (snapshot.lastIncludedIndex() > 0) {
            if (!(stateMachine instanceof SnapshotStateMachine snapshotStateMachine)) {
                throw new IllegalArgumentException(
                    "A compacted log requires a snapshot-capable state machine");
            }
            snapshotStateMachine.restoreSnapshot(snapshot.data());
        }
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
    public Map<String, Long> replicationLagEntries() {
        long lastIndex = storage.lastLogIndex();
        Map<String, Long> lag = new HashMap<>();
        for (String peer : peers) {
            if (!peer.equals(nodeId)) {
                lag.put(peer, Math.max(0, lastIndex - matchIndex.getOrDefault(peer, 0L)));
            }
        }
        return Map.copyOf(lag);
    }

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
        else if (message instanceof InstallSnapshotReply reply) handleInstallSnapshotReply(reply);
    }

    private void handlePreVote(String from, PreVote request) {
        boolean granted = request.term() > currentTerm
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
        if (role == Role.STOPPED) return;
        boolean granted = request.term() == currentTerm
            && voteGrantPolicy.mayGrant(votedFor, from)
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
        if (role == Role.STOPPED) return;
        if (request.term() < currentTerm) {
            transport.send(nodeId, from,
                new AppendEntriesReply(currentTerm, nodeId, false, 0, 0,
                    request.readContextId(), request.requestId()));
            return;
        }
        leaderId = from;
        if (role != Role.FOLLOWER) role = Role.FOLLOWER;
        lastLeaderContactMillis = clock.millis();
        resetElectionTimer();

        if (!matchesPrev(request.prevLogIndex(), request.prevLogTerm())) {
            AppendEntriesReply conflict = conflictReply(request.prevLogIndex());
            transport.send(nodeId, from, new AppendEntriesReply(currentTerm, nodeId, false,
                conflict.conflictTerm(), conflict.conflictIndex(),
                request.readContextId(), request.requestId()));
            return;
        }

        List<LogEntry> local = new java.util.ArrayList<>(storage.log());
        boolean changed = false;
        long snapshotIndex = storage.snapshot().lastIncludedIndex();
        for (int i = 0; i < request.entries().size(); i++) {
            long index = request.prevLogIndex() + i + 1;
            LogEntry incoming = request.entries().get(i);
            if (index <= snapshotIndex) continue;
            long lastIndex = snapshotIndex + local.size();
            if (index <= lastIndex) {
                LogEntry existing = local.get((int) (index - snapshotIndex - 1));
                if (existing.term() != incoming.term() || !existing.command().equals(incoming.command())) {
                    int keep = (int) (index - snapshotIndex - 1);
                    local.subList(keep, local.size()).clear();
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
            commitIndex = Math.max(commitIndex,
                Math.min(request.leaderCommit(), lastLogIndex()));
            applyCommittedEntries();
        }
        transport.send(nodeId, from,
            new AppendEntriesReply(currentTerm, nodeId, true, 0,
                request.prevLogIndex() + request.entries().size(), request.readContextId(),
                request.requestId()));
    }

    private void handleAppendEntriesReply(AppendEntriesReply reply) {
        if (reply.term() > currentTerm) {
            stepDown(reply.term(), null);
            return;
        }
        if (role != Role.LEADER || reply.term() != currentTerm) return;
        String follower = reply.followerId();
        InFlight request = inFlight.get(follower);
        if (request == null || request.requestId != reply.requestId()
            || request.snapshotChunk) return;
        inFlight.remove(follower);
        if (reply.success()) {
            long matched = Math.max(matchIndex.getOrDefault(follower, 0L),
                reply.conflictIndex());
            matchIndex.put(follower, matched);
            nextIndex.put(follower, matched + 1);
            if (reply.readContextId() != 0) {
                for (Map.Entry<Long, PendingRead> entry : pendingReads.entrySet()) {
                    PendingRead read = entry.getValue();
                    if (entry.getKey() <= reply.readContextId()
                        && read.roundStarted && read.term == currentTerm) {
                        read.acknowledgements.add(follower);
                    }
                }
            }
            advanceCommitIndex();
            if (matched < lastLogIndex()) {
                sendReplication(follower, 0);
            }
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
            sendReplication(follower, 0);
        }
        startPendingReadRounds();
    }

    private void handleInstallSnapshotReply(InstallSnapshotReply reply) {
        if (reply.term() > currentTerm) {
            stepDown(reply.term(), null);
            return;
        }
        if (role != Role.LEADER || reply.term() != currentTerm) return;
        String follower = reply.followerId();
        InFlight request = inFlight.get(follower);
        if (request == null || request.requestId != reply.requestId()
            || !request.snapshotChunk) return;
        inFlight.remove(follower);
        SnapshotTransfer transfer = snapshotTransfers.get(follower);
        if (transfer == null || transfer.snapshot.lastIncludedIndex() != request.snapshotIndex) {
            return;
        }
        transfer.offset = reply.nextOffset();
        if (reply.success() && request.snapshotDone) {
            matchIndex.put(follower, Math.max(matchIndex.getOrDefault(follower, 0L),
                request.snapshotIndex));
            nextIndex.put(follower, request.snapshotIndex + 1);
            snapshotTransfers.remove(follower);
            sendReplication(follower, 0);
            advanceCommitIndex();
        } else {
            sendReplication(follower, 0);
        }
        startPendingReadRounds();
    }

    private void handleInstallSnapshot(String from, InstallSnapshot request) {
        if (request.term() > currentTerm) stepDown(request.term(), from);
        if (role == Role.STOPPED) return;
        if (request.term() < currentTerm) {
            transport.send(nodeId, from,
                new InstallSnapshotReply(currentTerm, nodeId, false, 0, request.requestId()));
            return;
        }
        leaderId = from;
        role = Role.FOLLOWER;
        lastLeaderContactMillis = clock.millis();
        resetElectionTimer();

        Snapshot existing = storage.snapshot();
        long endOffset = request.offset() + request.data().length;
        if (request.snapshotIndex() <= existing.lastIncludedIndex()) {
            transport.send(nodeId, from, new InstallSnapshotReply(
                currentTerm, nodeId, true, endOffset, request.requestId()));
            return;
        }
        if (request.data().length > SNAPSHOT_CHUNK_BYTES
            || request.offset() < 0 || endOffset > MAX_SNAPSHOT_BYTES) {
            transport.send(nodeId, from, new InstallSnapshotReply(
                currentTerm, nodeId, false, 0, request.requestId()));
            return;
        }
        SnapshotReceiver receiver = snapshotReceivers.get(from);
        if (receiver == null || receiver.index != request.snapshotIndex()
            || receiver.term != request.snapshotTerm()) {
            if (request.offset() != 0) {
                transport.send(nodeId, from, new InstallSnapshotReply(
                    currentTerm, nodeId, false, 0, request.requestId()));
                return;
            }
            receiver = new SnapshotReceiver(request.snapshotIndex(), request.snapshotTerm());
            snapshotReceivers.put(from, receiver);
        }
        if (request.offset() != receiver.data.size()) {
            transport.send(nodeId, from, new InstallSnapshotReply(
                currentTerm, nodeId, false, receiver.data.size(), request.requestId()));
            return;
        }
        receiver.data.writeBytes(request.data());
        if (request.done()) {
            try {
                Snapshot installed = new Snapshot(receiver.index, receiver.term,
                    receiver.data.toByteArray());
                storage.installSnapshot(installed);
                if (stateMachine instanceof SnapshotStateMachine snapshotStateMachine) {
                    snapshotStateMachine.restoreSnapshot(installed.data());
                } else if (stateMachine != null) {
                    throw new IllegalStateException(
                        "A snapshot requires a snapshot-capable state machine");
                }
                commitIndex = installed.lastIncludedIndex();
                lastApplied = installed.lastIncludedIndex();
                snapshotReceivers.remove(from);
            } catch (RuntimeException failure) {
                stopAfterPersistenceFailure(failure);
                return;
            }
        }
        transport.send(nodeId, from, new InstallSnapshotReply(
            currentTerm, nodeId, true, endOffset, request.requestId()));
    }

    private void stepDown(long term, String newLeaderId) {
        pendingReads.clear();
        inFlight.clear();
        snapshotTransfers.clear();
        snapshotReceivers.clear();
        if (!persistTermAndVote(term, null)) return;
        currentTerm = term;
        votedFor = null;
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
        for (String peer : peers) sendReplication(peer, 0);
    }

    private void sendReplication(String peer, long readContextId) {
        if (role != Role.LEADER) return;
        long now = clock.millis();
        InFlight current = inFlight.get(peer);
        if (current != null) {
            if (now - current.sentAt < REQUEST_TIMEOUT_MILLIS) return;
            inFlight.remove(peer);
        }

        Snapshot snapshot = storage.snapshot();
        long next = nextIndex.getOrDefault(peer, lastLogIndex() + 1);
        long requestId = ++nextRequestId;
        if (next <= snapshot.lastIncludedIndex()) {
            SnapshotTransfer transfer = snapshotTransfers.compute(peer, (ignored, existing) ->
                existing == null || existing.snapshot.lastIncludedIndex()
                    != snapshot.lastIncludedIndex()
                    ? new SnapshotTransfer(snapshot) : existing);
            byte[] data = snapshot.data();
            int offset = (int) transfer.offset;
            int length = Math.min(SNAPSHOT_CHUNK_BYTES, data.length - offset);
            byte[] chunk = java.util.Arrays.copyOfRange(data, offset, offset + length);
            boolean done = offset + length == data.length;
            inFlight.put(peer, new InFlight(requestId, now, true,
                snapshot.lastIncludedIndex(), done));
            transport.send(nodeId, peer, new InstallSnapshot(currentTerm, nodeId,
                snapshot.lastIncludedIndex(), snapshot.lastIncludedTerm(), offset,
                chunk, done, requestId));
            return;
        }

        long prev = next - 1;
        long prevTerm = storage.termAt(prev);
        long from = Math.max(next, snapshot.lastIncludedIndex() + 1);
        int fromOffset = (int) (from - snapshot.lastIncludedIndex() - 1);
        List<LogEntry> retained = storage.log();
        int endOffset = Math.min(retained.size(), fromOffset + MAX_APPEND_ENTRIES);
        List<LogEntry> entries = fromOffset >= retained.size()
            ? List.of() : retained.subList(Math.max(0, fromOffset), Math.max(0, endOffset));
        inFlight.put(peer, new InFlight(requestId, now, false, 0, false));
        transport.send(nodeId, peer, new AppendEntries(
            currentTerm, nodeId, prev, prevTerm, entries, commitIndex,
            readContextId, requestId));
    }

    private boolean matchesPrev(long prevIndex, long prevTerm) {
        if (prevIndex < storage.snapshot().lastIncludedIndex()) return false;
        if (prevIndex == 0) return prevTerm == 0;
        if (prevIndex > lastLogIndex()) return false;
        return storage.termAt(prevIndex) == prevTerm;
    }

    private AppendEntriesReply conflictReply(long prevIndex) {
        long snapshotIndex = storage.snapshot().lastIncludedIndex();
        if (prevIndex < snapshotIndex) {
            return new AppendEntriesReply(currentTerm, nodeId, false, 0, snapshotIndex + 1);
        }
        if (prevIndex > lastLogIndex()) {
            return new AppendEntriesReply(
                currentTerm, nodeId, false, 0, lastLogIndex() + 1);
        }
        long conflictingTerm = storage.termAt(prevIndex);
        long first = firstIndexOfTerm(conflictingTerm);
        return new AppendEntriesReply(
            currentTerm, nodeId, false, conflictingTerm, first);
    }

    private long firstIndexOfTerm(long term) {
        Snapshot snapshot = storage.snapshot();
        if (snapshot.lastIncludedIndex() > 0
            && snapshot.lastIncludedTerm() == term) return snapshot.lastIncludedIndex();
        List<LogEntry> entries = storage.log();
        for (int i = 0; i < entries.size(); i++) {
            if (entries.get(i).term() == term) {
                return snapshot.lastIncludedIndex() + i + 1;
            }
        }
        return 0;
    }

    private void advanceCommitIndex() {
        for (long index = lastLogIndex(); index > commitIndex; index--) {
            if (!currentTermCommitPolicy.mayCommit(storage.termAt(index), currentTerm)) continue;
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
        while (lastApplied < commitIndex) {
            long applying = lastApplied + 1;
            long offset = applying - storage.snapshot().lastIncludedIndex() - 1;
            List<LogEntry> entries = storage.log();
            if (offset < 0 || offset >= entries.size()) {
                throw new IllegalStateException("Committed index is absent from retained log: "
                    + applying);
            }
            stateMachine.apply(entries.get((int) offset));
            lastApplied = applying;
        }
        takeSnapshotIfNeeded();
    }

    private boolean isUpToDate(long candidateIndex, long candidateTerm) {
        long localIndex = lastLogIndex();
        long localTerm = lastLogTerm();
        return logFreshnessPolicy.candidateIsUpToDate(
            candidateTerm, candidateIndex, localTerm, localIndex);
    }

    private static boolean candidateIsAtLeastAsUpToDate(
        long candidateTerm, long candidateIndex, long localTerm, long localIndex) {
        return candidateTerm > localTerm
            || (candidateTerm == localTerm && candidateIndex >= localIndex);
    }

    private boolean hasRecentLeaderContact() {
        return lastLeaderContactMillis != Long.MIN_VALUE
            && clock.millis() - lastLeaderContactMillis < 150;
    }

    private long lastLogIndex() {
        return storage.lastLogIndex();
    }

    private long lastLogTerm() {
        return lastLogIndex() == 0 ? 0 : storage.termAt(lastLogIndex());
    }

    private int quorum() {
        return (peers.size() + 1) / 2 + 1;
    }

    private void startPendingReadRounds() {
        if (role != Role.LEADER || commitIndex < leaderNoopIndex) return;
        for (PendingRead read : pendingReads.values()) {
            if (!read.roundStarted && read.term == currentTerm) {
                read.roundStarted = true;
                read.readIndex = commitIndex;
                read.acknowledgements.add(nodeId);
            }
        }
        for (String peer : peers) {
            long contextId = pendingReads.entrySet().stream()
                .filter(entry -> entry.getValue().roundStarted
                    && entry.getValue().term == currentTerm
                    && !entry.getValue().acknowledgements.contains(peer))
                .mapToLong(Map.Entry::getKey).max().orElse(0);
            if (contextId != 0) sendReplication(peer, contextId);
        }
    }

    private void takeSnapshotIfNeeded() {
        if (!(stateMachine instanceof SnapshotStateMachine snapshotStateMachine)
            || lastApplied - storage.snapshot().lastIncludedIndex() < SNAPSHOT_THRESHOLD_ENTRIES) {
            return;
        }
        Snapshot replacement = new Snapshot(lastApplied, storage.termAt(lastApplied),
            snapshotStateMachine.snapshotBytes());
        try {
            storage.compact(replacement);
        } catch (RuntimeException failure) {
            stopAfterPersistenceFailure(failure);
        }
    }

    private static final class InFlight {
        private final long requestId;
        private final long sentAt;
        private final boolean snapshotChunk;
        private final long snapshotIndex;
        private final boolean snapshotDone;

        private InFlight(long requestId, long sentAt, boolean snapshotChunk,
                         long snapshotIndex, boolean snapshotDone) {
            this.requestId = requestId;
            this.sentAt = sentAt;
            this.snapshotChunk = snapshotChunk;
            this.snapshotIndex = snapshotIndex;
            this.snapshotDone = snapshotDone;
        }
    }

    private static final class SnapshotTransfer {
        private final Snapshot snapshot;
        private long offset;

        private SnapshotTransfer(Snapshot snapshot) {
            this.snapshot = snapshot;
        }
    }

    private static final class SnapshotReceiver {
        private final long index;
        private final long term;
        private final ByteArrayOutputStream data = new ByteArrayOutputStream();

        private SnapshotReceiver(long index, long term) {
            this.index = index;
            this.term = term;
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

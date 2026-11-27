package io.raftkv.core;

import io.raftkv.core.MessageTypes.*;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Single-threaded Raft state machine. It contains no I/O or threads and is driven by
 * onMessage/onTick; public state is exposed only for testing and status reporting.
 * Election rules follow Raft Figure 2.
 */
public final class RaftNode {
    public enum Role { FOLLOWER, CANDIDATE, LEADER }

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
    private long heartbeatDeadline;
    private long prevoteProposedTerm;
    private final Set<String> prevoteVoters = new HashSet<>();
    private final Set<String> voteVoters = new HashSet<>();
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();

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

    public String nodeId() { return nodeId; }
    public Role role() { return role; }
    public long currentTerm() { return currentTerm; }
    public String leaderId() { return leaderId; }
    public String votedFor() { return votedFor; }
    /** Returns the logical election deadline for status and deterministic test checks. */
    public long electionDeadlineMillis() { return electionDeadline; }

    /** Processes one timer tick or an externally injected election deadline. */
    public void onTick() {
        long now = clock.millis();
        if (role == Role.LEADER) {
            if (now >= heartbeatDeadline) {
                broadcast(new AppendEntries(currentTerm, nodeId, lastLogIndex(), lastLogTerm(), List.of(), lastAppliedIndex()));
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

    private void startElection() {
        role = Role.CANDIDATE;
        currentTerm++;
        votedFor = nodeId;
        storage.persistTermAndVote(currentTerm, votedFor);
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
            storage.persistTermAndVote(currentTerm, votedFor);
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
        heartbeatDeadline = 0;
        onTick();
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
        resetElectionTimer();
        transport.send(nodeId, from,
            new AppendEntriesReply(currentTerm, nodeId, true, 0, 0));
    }

    private void handleAppendEntriesReply(AppendEntriesReply reply) {
        if (reply.term() > currentTerm) {
            stepDown(reply.term(), null);
        }
    }

    private void handleInstallSnapshot(String from, InstallSnapshot request) {
        if (request.term() > currentTerm) stepDown(request.term(), from);
        transport.send(nodeId, from,
            new InstallSnapshotReply(currentTerm, nodeId, request.term() == currentTerm));
    }

    private void stepDown(long term, String newLeaderId) {
        currentTerm = term;
        votedFor = null;
        storage.persistTermAndVote(currentTerm, votedFor);
        role = Role.FOLLOWER;
        leaderId = newLeaderId;
        resetElectionTimer();
    }

    private void broadcast(Object message) {
        for (String peer : peers) transport.send(nodeId, peer, message);
    }

    private boolean isUpToDate(long candidateIndex, long candidateTerm) {
        long localIndex = lastLogIndex();
        long localTerm = lastLogTerm();
        return candidateTerm > localTerm || (candidateTerm == localTerm && candidateIndex >= localIndex);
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

    private void resetElectionTimer() {
        electionDeadline = clock.millis() + random.nextInt(151) + 150;
    }
}

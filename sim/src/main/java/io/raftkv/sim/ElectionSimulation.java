package io.raftkv.sim;

import io.raftkv.core.RaftNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Runs a deterministic N-node election simulation and checks election safety. */
public final class ElectionSimulation {
    private final Map<String, RaftNode> nodes = new HashMap<>();
    private final Map<String, InMemoryStorage> storages = new HashMap<>();
    private final Map<String, List<io.raftkv.core.LogEntry>> appliedEntries = new HashMap<>();
    private final SimulatedClock clock;
    private final SimulatedTransport transport;
    private final long seed;
    private final List<String> eventLog = new ArrayList<>();
    private final Map<String, Map<Long, List<io.raftkv.core.LogEntry>>> leaderLogHistory =
        new HashMap<>();
    private final Map<Long, io.raftkv.core.LogEntry> committedEntries = new HashMap<>();

    public ElectionSimulation(int size, long seed) {
        this.seed = seed;
        this.clock = new SimulatedClock();
        this.transport = new SimulatedTransport(clock, seed);
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < size; i++) ids.add("N" + i);
        for (String id : ids) {
            Set<String> peers = new HashSet<>(ids);
            peers.remove(id);
            InMemoryStorage storage = new InMemoryStorage();
            storages.put(id, storage);
            List<io.raftkv.core.LogEntry> applied = new ArrayList<>();
            appliedEntries.put(id, applied);
            RaftNode node = new RaftNode(
                id, peers, clock, transport, storage, new SeededRandom(seed + id.hashCode()))
                .attachStateMachine(applied::add);
            nodes.put(id, node);
        }
    }

    public void run(long milliseconds) {
        for (long until = clock.millis() + milliseconds; clock.millis() < until;) {
            clock.advance(1);
            for (RaftNode node : nodes.values()) {
                if (!transport.isDown(node.nodeId())) {
                    RaftNode.Role beforeRole = node.role();
                    long beforeTerm = node.currentTerm();
                    if (node.role() != RaftNode.Role.LEADER
                        && clock.millis() >= node.electionDeadlineMillis()) {
                        long lastContact = node.lastLeaderContactMillis();
                        eventLog.add(clock.millis() + ":timeout:" + node.nodeId()
                            + ":deadline=" + node.electionDeadlineMillis()
                            + ":lastLeaderContact=" + lastContact
                            + ":quietMs=" + (lastContact == Long.MIN_VALUE
                                ? "unknown" : clock.millis() - lastContact));
                    }
                    node.onTick();
                    recordTransition(node, beforeRole, beforeTerm);
                }
            }
            drainTransportTrace();
            checkAllInvariants();
            SimulatedTransport.Envelope envelope;
            while ((envelope = transport.poll(clock.millis())) != null) {
                RaftNode target = nodes.get(envelope.to());
                if (!transport.isDown(envelope.to())) {
                    RaftNode.Role beforeRole = target.role();
                    long beforeTerm = target.currentTerm();
                    target.onMessage(envelope.from(), envelope.message());
                    recordTransition(target, beforeRole, beforeTerm);
                    eventLog.add(envelope.deliverAt() + ":" + envelope.from() + "->" + envelope.to()
                        + ":" + describe(envelope.message()));
                }
                drainTransportTrace();
            }
            checkAllInvariants();
        }
    }

    public void checkElectionSafety() {
        List<Leader> leaders = new ArrayList<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId()) || node.role() != RaftNode.Role.LEADER) continue;
            leaders.add(new Leader(node.nodeId(), node.currentTerm()));
        }
        checkElectionSafety(leaders);
    }

    public record Leader(String nodeId, long term) {}

    /** Fails when injected or observed state contains two leaders in the same term. */
    public static void checkElectionSafety(List<Leader> leaders) {
        Map<Long, String> leaderByTerm = new HashMap<>();
        for (Leader leader : leaders) {
            String existing = leaderByTerm.putIfAbsent(leader.term(), leader.nodeId());
            if (existing != null && !existing.equals(leader.nodeId())) {
                throw new ElectionSafetyViolation(leader.term(), existing, leader.nodeId());
            }
        }
    }

    /** Injectable Log Matching check for a pair of deliberately corrupted logs. */
    public static void checkLogMatching(List<List<io.raftkv.core.LogEntry>> logs) {
        for (int i = 0; i < logs.size(); i++) {
            for (int j = i + 1; j < logs.size(); j++) {
                List<io.raftkv.core.LogEntry> left = logs.get(i);
                List<io.raftkv.core.LogEntry> right = logs.get(j);
                int limit = Math.min(left.size(), right.size());
                for (int index = 0; index < limit; index++) {
                    if (left.get(index).term() == right.get(index).term()) {
                        for (int prefix = 0; prefix <= index; prefix++) {
                            if (!left.get(prefix).equals(right.get(prefix))) {
                                throw new InvariantViolation("Log Matching",
                                    "same index and term have different prefixes");
                            }
                        }
                    }
                }
            }
        }
    }

    public record LeaderSnapshot(String nodeId, long term, long commitIndex,
                                 List<io.raftkv.core.LogEntry> log, boolean isLeader) {}

    /** Injectable Leader Completeness check for a later leader missing a committed entry. */
    public static void checkLeaderCompleteness(List<LeaderSnapshot> snapshots) {
        Map<Long, io.raftkv.core.LogEntry> committed = new HashMap<>();
        for (LeaderSnapshot snapshot : snapshots) {
            for (int index = 1; index <= snapshot.commitIndex(); index++) {
                if (index <= snapshot.log().size()) {
                    committed.putIfAbsent((long) index, snapshot.log().get(index - 1));
                }
            }
        }
        for (LeaderSnapshot snapshot : snapshots) {
            for (var entry : committed.entrySet()) {
                long index = entry.getKey();
                if (!snapshot.isLeader()) continue;
                if (index > snapshot.log().size()
                    || !entry.getValue().equals(snapshot.log().get((int) index - 1))) {
                    throw new InvariantViolation("Leader Completeness",
                        "leader " + snapshot.nodeId() + " lacks committed index " + index);
                }
            }
        }
    }

    /** Checks every Raft invariant after every simulated tick or delivered message. */
    public void checkAllInvariants() {
        checkElectionSafety();
        checkLeaderAppendOnly();
        checkLogMatching();
        checkLeaderCompleteness();
        checkStateMachineSafety();
    }

    private void recordTransition(RaftNode node, RaftNode.Role beforeRole, long beforeTerm) {
        if (beforeRole != node.role() || beforeTerm != node.currentTerm()) {
            eventLog.add(clock.millis() + ":transition:" + node.nodeId() + ":"
                + beforeRole + "->" + node.role() + ":term " + beforeTerm + "->"
                + node.currentTerm());
        }
    }

    private void drainTransportTrace() {
        eventLog.addAll(transport.drainTraceEvents());
    }

    private static String describe(Object message) {
        if (message instanceof io.raftkv.core.MessageTypes.AppendEntries append) {
            return (append.entries().isEmpty() ? "Heartbeat" : "AppendEntries")
                + "(term=" + append.term() + ",prev=" + append.prevLogIndex()
                + ",entries=" + append.entries().size() + ",commit="
                + append.leaderCommit() + ")";
        }
        if (message instanceof io.raftkv.core.MessageTypes.AppendEntriesReply reply) {
            return "AppendEntriesReply(term=" + reply.term() + ",success="
                + reply.success() + ",index=" + reply.conflictIndex() + ")";
        }
        return message.getClass().getSimpleName();
    }

    public long electionMessageCount() {
        return eventLog.stream()
            .filter(line -> line.endsWith(":RequestVote") || line.endsWith(":PreVote")
                || line.contains(":RequestVoteReply") || line.contains(":PreVoteReply"))
            .count();
    }

    public long leaderElectionCount() {
        return eventLog.stream()
            .filter(line -> line.contains(":transition:")
                && line.contains("->LEADER"))
            .count();
    }

    private void checkLeaderAppendOnly() {
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId()) || node.role() != RaftNode.Role.LEADER) continue;
            Map<Long, List<io.raftkv.core.LogEntry>> terms =
                leaderLogHistory.computeIfAbsent(node.nodeId(), ignored -> new HashMap<>());
            List<io.raftkv.core.LogEntry> before =
                terms.putIfAbsent(node.currentTerm(), List.copyOf(node.log()));
            if (before != null && before.size() > node.log().size()) {
                throw new InvariantViolation("Leader Append-Only",
                    "leader " + node.nodeId() + " shortened its log in term "
                        + node.currentTerm());
            }
            if (before != null) {
                for (int i = 0; i < before.size(); i++) {
                    if (!before.get(i).equals(node.log().get(i))) {
                        throw new InvariantViolation("Leader Append-Only",
                            "leader " + node.nodeId() + " overwrote index " + (i + 1));
                    }
                }
            }
        }
    }

    private void checkLogMatching() {
        List<RaftNode> active = nodes.values().stream()
            .filter(node -> !transport.isDown(node.nodeId()))
            .toList();
        checkLogMatching(active.stream().map(RaftNode::log).toList());
    }

    private void checkLeaderCompleteness() {
        List<LeaderSnapshot> snapshots = new ArrayList<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId())) continue;
            snapshots.add(new LeaderSnapshot(
                node.nodeId(), node.currentTerm(), node.commitIndex(), node.log(),
                node.role() == RaftNode.Role.LEADER));
        }
        checkLeaderCompleteness(snapshots);
    }

    private void checkStateMachineSafety() {
        Map<Long, io.raftkv.core.LogEntry> appliedByIndex = new HashMap<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId())) continue;
            for (int index = 1; index <= node.lastApplied(); index++) {
                io.raftkv.core.LogEntry entry = node.log().get(index - 1);
                io.raftkv.core.LogEntry existing =
                    appliedByIndex.putIfAbsent((long) index, entry);
                if (existing != null && !existing.equals(entry)) {
                    throw new InvariantViolation("State Machine Safety",
                        "nodes applied different entries at index " + index);
                }
            }
        }
    }

    public long seed() { return seed; }
    public long leaderCount() {
        return nodes.values().stream()
            .filter(n -> n.role() == RaftNode.Role.LEADER && !transport.isDown(n.nodeId()))
            .count();
    }
    public Map<String, RaftNode> nodes() { return Map.copyOf(nodes); }
    public List<String> eventLog() { return List.copyOf(eventLog); }
    public long maximumCommitIndex() {
        return nodes.values().stream().mapToLong(RaftNode::commitIndex).max().orElse(0);
    }
    public long maximumAppliedIndex() {
        return nodes.values().stream().mapToLong(RaftNode::lastApplied).max().orElse(0);
    }
    public int maximumAppliedEntryCount() {
        return appliedEntries.values().stream().mapToInt(List::size).max().orElse(0);
    }
    public int appliedEntryCount(String nodeId) {
        return appliedEntries.get(nodeId).size();
    }
    public SimulatedTransport transport() { return transport; }
    public SimulatedClock clock() { return clock; }
}

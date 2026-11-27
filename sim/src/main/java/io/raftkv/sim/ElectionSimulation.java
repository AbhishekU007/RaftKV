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
            RaftNode node = new RaftNode(
                id, peers, clock, transport, storage, new SeededRandom(seed + id.hashCode()));
            nodes.put(id, node);
        }
    }

    public void run(long milliseconds) {
        for (long until = clock.millis() + milliseconds; clock.millis() < until;) {
            clock.advance(1);
            for (RaftNode node : nodes.values()) {
                if (!transport.isDown(node.nodeId())) node.onTick();
            }
            checkAllInvariants();
            SimulatedTransport.Envelope envelope;
            while ((envelope = transport.poll(clock.millis())) != null) {
                RaftNode target = nodes.get(envelope.to());
                if (!transport.isDown(envelope.to())) {
                    target.onMessage(envelope.from(), envelope.message());
                    eventLog.add(envelope.deliverAt() + ":" + envelope.from() + "->" + envelope.to()
                        + ":" + envelope.message().getClass().getSimpleName());
                }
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

    /** Checks every Raft invariant after every simulated tick or delivered message. */
    public void checkAllInvariants() {
        checkElectionSafety();
        checkLeaderAppendOnly();
        checkLogMatching();
        checkLeaderCompleteness();
        checkStateMachineSafety();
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
        for (int i = 0; i < active.size(); i++) {
            for (int j = i + 1; j < active.size(); j++) {
                List<io.raftkv.core.LogEntry> left = active.get(i).log();
                List<io.raftkv.core.LogEntry> right = active.get(j).log();
                int limit = Math.min(left.size(), right.size());
                for (int index = 0; index < limit; index++) {
                    io.raftkv.core.LogEntry a = left.get(index);
                    io.raftkv.core.LogEntry b = right.get(index);
                    if (a.term() != b.term()) continue;
                    for (int prefix = 0; prefix <= index; prefix++) {
                        if (!left.get(prefix).equals(right.get(prefix))) {
                            throw new InvariantViolation("Log Matching",
                                "same index and term has different prefixes at index "
                                    + (index + 1));
                        }
                    }
                }
            }
        }
    }

    private void checkLeaderCompleteness() {
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId()) || node.commitIndex() == 0) continue;
            for (int index = 1; index <= node.commitIndex(); index++) {
                committedEntries.putIfAbsent((long) index,
                    node.log().get(index - 1));
            }
        }
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId()) || node.role() != RaftNode.Role.LEADER) continue;
            for (var committed : committedEntries.entrySet()) {
                long index = committed.getKey();
                if (index > node.log().size()
                    || !committed.getValue().equals(node.log().get((int) index - 1))) {
                    throw new InvariantViolation("Leader Completeness",
                        "later leader " + node.nodeId() + " lacks committed index " + index);
                }
            }
        }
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
    public SimulatedTransport transport() { return transport; }
    public SimulatedClock clock() { return clock; }
}

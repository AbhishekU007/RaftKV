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
            SimulatedTransport.Envelope envelope;
            while ((envelope = transport.poll(clock.millis())) != null) {
                RaftNode target = nodes.get(envelope.to());
                if (!transport.isDown(envelope.to())) {
                    target.onMessage(envelope.from(), envelope.message());
                    eventLog.add(envelope.deliverAt() + ":" + envelope.from() + "->" + envelope.to());
                }
            }
            checkElectionSafety();
        }
    }

    public void checkElectionSafety() {
        Map<Long, String> leaderByTerm = new HashMap<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId()) || node.role() != RaftNode.Role.LEADER) continue;
            String existing = leaderByTerm.putIfAbsent(node.currentTerm(), node.nodeId());
            if (existing != null && !existing.equals(node.nodeId())) {
                throw new ElectionSafetyViolation(node.currentTerm(), existing, node.nodeId());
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

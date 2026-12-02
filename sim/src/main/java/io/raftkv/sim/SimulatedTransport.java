package io.raftkv.sim;

import io.raftkv.core.Transport;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Seeded in-memory transport with drop, duplication, and link-partition faults. */
public final class SimulatedTransport implements Transport {
    public record Envelope(long deliverAt, String from, String to, Object message) {}

    private final Queue<Envelope> queue = new ArrayDeque<>();
    private final Random random;
    private final Set<String> downNodes = new HashSet<>();
    private final Set<String> droppedLinks = new HashSet<>();
    private final SimulatedClock clock;
    private final java.util.List<String> traceEvents = new ArrayList<>();
    private final Map<String, InMemoryStorage> storageByNode = new HashMap<>();
    private final java.util.List<String> persistenceViolations = new ArrayList<>();
    private final Map<VoteGrant, String> voteGrants = new HashMap<>();
    private String voteSafetyViolation;
    private long seededDropCount;
    private boolean faultsEnabled = true;

    public SimulatedTransport(SimulatedClock clock, long seed) {
        this.clock = clock;
        this.random = new Random(seed);
    }

    public void registerStorage(String nodeId, InMemoryStorage storage) {
        storageByNode.put(nodeId, storage);
    }

    @Override
    public void send(String from, String to, Object message) {
        auditReplyPersistence(from, to, message);
        String type = message instanceof io.raftkv.core.MessageTypes.AppendEntries append
            && append.entries().isEmpty() ? "Heartbeat" : message.getClass().getSimpleName();
        if (downNodes.contains(from) || downNodes.contains(to)
            || droppedLinks.contains(link(from, to))) {
            traceEvents.add(clock.millis() + ":drop:" + from + "->" + to + ":" + type
                + ":node-or-partition");
            return;
        }
        if (faultsEnabled && random.nextInt(100) < 5) {
            seededDropCount++;
            traceEvents.add(clock.millis() + ":drop:" + from + "->" + to + ":" + type
                + ":seeded-loss");
            return;
        }
        long deliverAt = clock.millis() + (faultsEnabled ? random.nextInt(12) : 0);
        queue.offer(new Envelope(deliverAt, from, to, message));
        if (faultsEnabled && random.nextInt(100) < 2) {
            queue.offer(new Envelope(deliverAt + 1, from, to, message));
        }
    }

    public Envelope poll(long now) {
        Iterator<Envelope> messages = queue.iterator();
        while (messages.hasNext()) {
            Envelope envelope = messages.next();
            if (envelope.deliverAt() <= now) {
                messages.remove();
                return envelope;
            }
        }
        return null;
    }

    public void crash(String node) {
        downNodes.add(node);
        queue.removeIf(envelope -> envelope.from().equals(node) || envelope.to().equals(node));
    }
    public void restart(String node) { downNodes.remove(node); }
    public boolean isDown(String node) { return downNodes.contains(node); }
    public void cut(String a, String b) { droppedLinks.add(link(a, b)); droppedLinks.add(link(b, a)); }
    public void heal() { droppedLinks.clear(); }
    public void setFaultsEnabled(boolean enabled) { faultsEnabled = enabled; }
    public boolean faultsEnabled() { return faultsEnabled; }
    public long seededDropCount() { return seededDropCount; }
    public String firstPersistenceViolation() {
        return persistenceViolations.isEmpty() ? null : persistenceViolations.get(0);
    }
    public String firstVoteSafetyViolation() { return voteSafetyViolation; }
    public java.util.List<String> drainTraceEvents() {
        java.util.List<String> drained = java.util.List.copyOf(traceEvents);
        traceEvents.clear();
        return drained;
    }
    public int queuedMessages() { return queue.size(); }

    private void auditReplyPersistence(String from, String to, Object message) {
        InMemoryStorage storage = storageByNode.get(from);
        if (storage == null) return;
        InMemoryStorage.DurableState durable = storage.durableState();
        if (message instanceof io.raftkv.core.MessageTypes.RequestVoteReply reply) {
            if (reply.voteGranted()) {
                VoteGrant key = new VoteGrant(reply.term(), from);
                String previousCandidate = voteGrants.putIfAbsent(key, to);
                if (previousCandidate != null && !previousCandidate.equals(to)
                    && voteSafetyViolation == null) {
                    voteSafetyViolation = from + " granted votes to both "
                        + previousCandidate + " and " + to + " in term " + reply.term();
                }
            }
            if (durable.term() < reply.term()
                || (reply.voteGranted() && !Objects.equals(durable.votedFor(), to))) {
                persistenceViolations.add("RequestVoteReply from " + from
                    + " preceded durable term/vote for " + to);
            }
        } else if (message instanceof io.raftkv.core.MessageTypes.AppendEntriesReply reply) {
            long durableLastIndex = Math.max(durable.snapshot().lastIncludedIndex(),
                durable.logStartIndex() + durable.log().size() - 1);
            if (durable.term() < reply.term()
                || (reply.success() && durableLastIndex < reply.conflictIndex())) {
                persistenceViolations.add("AppendEntriesReply from " + from
                    + " preceded durable term/log state");
            }
        }
    }

    private static String link(String a, String b) {
        return a.compareTo(b) <= 0 ? a + "|" + b : b + "|" + a;
    }

    private record VoteGrant(long term, String voterId) {}
}

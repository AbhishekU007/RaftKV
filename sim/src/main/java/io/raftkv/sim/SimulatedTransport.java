package io.raftkv.sim;

import io.raftkv.core.Transport;

import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.ArrayList;

/** Seeded in-memory transport with drop, duplication, and link-partition faults. */
public final class SimulatedTransport implements Transport {
    public record Envelope(long deliverAt, String from, String to, Object message) {}

    private final Queue<Envelope> queue = new ArrayDeque<>();
    private final Random random;
    private final Set<String> downNodes = new HashSet<>();
    private final Set<String> droppedLinks = new HashSet<>();
    private final SimulatedClock clock;
    private final java.util.List<String> traceEvents = new ArrayList<>();
    private boolean faultsEnabled = true;

    public SimulatedTransport(SimulatedClock clock, long seed) {
        this.clock = clock;
        this.random = new Random(seed);
    }

    @Override
    public void send(String from, String to, Object message) {
        String type = message instanceof io.raftkv.core.MessageTypes.AppendEntries append
            && append.entries().isEmpty() ? "Heartbeat" : message.getClass().getSimpleName();
        if (downNodes.contains(from) || downNodes.contains(to)
            || droppedLinks.contains(link(from, to))) {
            traceEvents.add(clock.millis() + ":drop:" + from + "->" + to + ":" + type
                + ":node-or-partition");
            return;
        }
        if (faultsEnabled && random.nextInt(100) < 5) {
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
        Envelope envelope = queue.peek();
        if (envelope == null || envelope.deliverAt() > now) return null;
        return queue.poll();
    }

    public void crash(String node) { downNodes.add(node); }
    public void restart(String node) { downNodes.remove(node); }
    public boolean isDown(String node) { return downNodes.contains(node); }
    public void cut(String a, String b) { droppedLinks.add(link(a, b)); droppedLinks.add(link(b, a)); }
    public void heal() { droppedLinks.clear(); }
    public void setFaultsEnabled(boolean enabled) { faultsEnabled = enabled; }
    public boolean faultsEnabled() { return faultsEnabled; }
    public java.util.List<String> drainTraceEvents() {
        java.util.List<String> drained = java.util.List.copyOf(traceEvents);
        traceEvents.clear();
        return drained;
    }
    public int queuedMessages() { return queue.size(); }

    private static String link(String a, String b) {
        return a.compareTo(b) <= 0 ? a + "|" + b : b + "|" + a;
    }
}

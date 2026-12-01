package io.raftkv.server;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;

final class RaftNodeManager implements AutoCloseable {
    private final String nodeId;
    private final Map<String, String> peers;
    private final Path dataDirectory;
    private final int raftPort;
    private final boolean adminEnabled;
    private final RaftMetrics metrics;
    private RaftNodeHost host;
    private NodeSnapshot lastSnapshot;

    RaftNodeManager(String nodeId, Map<String, String> peers, Path dataDirectory,
                    int raftPort, boolean adminEnabled, RaftMetrics metrics)
        throws IOException {
        this.nodeId = Objects.requireNonNull(nodeId);
        this.peers = Map.copyOf(peers);
        this.dataDirectory = Objects.requireNonNull(dataDirectory);
        this.raftPort = raftPort;
        this.adminEnabled = adminEnabled;
        this.metrics = Objects.requireNonNull(metrics);
        startNode();
    }

    synchronized NodeSnapshot snapshot() {
        if (host != null) return host.snapshot();
        if (lastSnapshot == null) {
            return new NodeSnapshot(nodeId, "DOWN", 0, null, 0, 0, 0, 0,
                false, java.util.List.of(), Map.of(), Map.of(), java.util.Set.of());
        }
        return new NodeSnapshot(nodeId, "DOWN", lastSnapshot.term(), lastSnapshot.leaderId(),
            lastSnapshot.commitIndex(), lastSnapshot.lastApplied(), lastSnapshot.logSize(),
            lastSnapshot.snapshotIndex(), false, lastSnapshot.log(), lastSnapshot.values(),
            lastSnapshot.replicationLag(), lastSnapshot.blockedPeers());
    }

    synchronized boolean adminEnabled() {
        return adminEnabled;
    }

    synchronized void stopNode() {
        if (host == null) return;
        lastSnapshot = host.snapshot();
        host.close();
        host = null;
        metrics.gauge("raft_role", Map.of("node_id", nodeId), 3);
        StructuredLog.emit(nodeId, lastSnapshot.term(), "DOWN", "node_stopped", Map.of());
    }

    synchronized void startNode() throws IOException {
        if (host != null) return;
        host = new RaftNodeHost(nodeId, peers, dataDirectory, Duration.ofSeconds(5), metrics);
        host.start(raftPort);
        lastSnapshot = host.snapshot();
        StructuredLog.emit(nodeId, lastSnapshot.term(), lastSnapshot.role(),
            "node_started", Map.of("raft_port", raftPort));
    }

    synchronized void pauseNode(boolean paused) {
        requireHost().setPaused(paused);
    }

    synchronized void blockPeer(String peer, boolean blocked) {
        requireHost().setPeerBlocked(peer, blocked);
    }

    synchronized void setTransportFaults(long latencyMillis, double packetLossPercent) {
        requireHost().setTransportFaults(latencyMillis, packetLossPercent);
    }

    private RaftNodeHost requireHost() {
        if (host == null) throw new IllegalStateException("Raft node is stopped");
        return host;
    }

    @Override
    public synchronized void close() {
        stopNode();
    }
}

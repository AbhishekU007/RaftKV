package io.raftkv.server;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

final class InProcessRaftCluster implements AutoCloseable {
    private final Path dataDirectory;
    private final Duration requestTimeout;
    private final Map<String, Integer> ports = new LinkedHashMap<>();
    private final Map<String, String> targets = new LinkedHashMap<>();
    private final Map<String, RaftNodeHost> hosts = new LinkedHashMap<>();

    InProcessRaftCluster(Path dataDirectory, int size, Duration requestTimeout)
        throws IOException {
        this.dataDirectory = dataDirectory;
        this.requestTimeout = requestTimeout;
        Set<Integer> allocated = new LinkedHashSet<>();
        for (int i = 1; i <= size; i++) {
            int port = freePort();
            while (!allocated.add(port)) port = freePort();
            String id = "n" + i;
            ports.put(id, port);
            targets.put(id, "127.0.0.1:" + port);
        }
    }

    void startAll() throws IOException {
        try {
            for (String id : targets.keySet()) createHost(id);
            for (String id : targets.keySet()) hosts.get(id).start(ports.get(id));
        } catch (IOException | RuntimeException error) {
            stopAll();
            throw error;
        }
    }

    void stopNode(String id) {
        RaftNodeHost host = hosts.remove(id);
        if (host != null) host.close();
    }

    void restartNode(String id) throws IOException {
        stopNode(id);
        createHost(id);
        hosts.get(id).start(ports.get(id));
    }

    void restartAll() throws IOException {
        stopAll();
        startAll();
    }

    String awaitLeader(Duration timeout) throws InterruptedException {
        return awaitLeader(timeout, Set.of());
    }

    String awaitLeader(Duration timeout, Set<String> excluded) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Map<String, RaftKvClient> clients = new LinkedHashMap<>();
        for (String id : targets.keySet()) {
            if (!excluded.contains(id)) clients.put(id, clientFor(id));
        }
        try {
            while (System.nanoTime() < deadline) {
                for (Map.Entry<String, RaftKvClient> entry : clients.entrySet()) {
                    try {
                        if ("LEADER".equals(entry.getValue().status().role())) return entry.getKey();
                    } catch (IllegalStateException unavailable) {
                        // Nodes may be starting or restarting during this bounded wait.
                    }
                }
                TimeUnit.MILLISECONDS.sleep(20);
            }
        } finally {
            clients.values().forEach(RaftKvClient::close);
        }
        throw new AssertionError("No leader elected within " + timeout);
    }

    void awaitApplied(String id, long index, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        try (RaftKvClient client = clientFor(id)) {
            while (System.nanoTime() < deadline) {
                try {
                    ClientResponse status = client.status();
                    if (status.commitIndex() >= index && status.lastApplied() >= index) return;
                } catch (IllegalStateException unavailable) {
                    // Node may not have opened its gRPC listener yet.
                }
                TimeUnit.MILLISECONDS.sleep(20);
            }
        }
        throw new AssertionError("Node " + id + " did not apply index " + index);
    }

    void blockPeerLinks(String nodeId, boolean blocked) {
        RaftNodeHost host = hosts.get(nodeId);
        if (host == null) throw new IllegalStateException("Node is not running: " + nodeId);
        for (String peer : targets.keySet()) {
            if (!peer.equals(nodeId)) host.blockPeerForTesting(peer, blocked);
        }
    }

    RaftNodeHost host(String id) {
        RaftNodeHost host = hosts.get(id);
        if (host == null) throw new IllegalStateException("Node is not running: " + id);
        return host;
    }

    String target(String id) { return targets.get(id); }
    List<String> nodeIds() { return new ArrayList<>(targets.keySet()); }
    RaftKvClient client() { return new RaftKvClient(targets); }
    RaftKvClient clientFor(String id) {
        return new RaftKvClient(Map.of(id, targets.get(id)));
    }

    private void createHost(String id) throws IOException {
        Map<String, String> peers = new LinkedHashMap<>(targets);
        peers.remove(id);
        hosts.put(id, new RaftNodeHost(
            id, peers, dataDirectory.resolve(id), requestTimeout));
    }

    private void stopAll() {
        for (RaftNodeHost host : hosts.values()) host.close();
        hosts.clear();
    }

    @Override public void close() {
        stopAll();
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}

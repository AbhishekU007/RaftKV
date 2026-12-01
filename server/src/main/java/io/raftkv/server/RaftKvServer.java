package io.raftkv.server;

import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

public final class RaftKvServer {
    private RaftKvServer() {}

    public static void main(String[] args) throws Exception {
        String nodeId = requiredEnvironment("RAFT_NODE_ID");
        int port = Integer.parseInt(requiredEnvironment("RAFT_PORT"));
        int httpPort = Integer.parseInt(System.getenv().getOrDefault(
            "RAFT_HTTP_PORT", Integer.toString(port + 1000)));
        int eventsPort = Integer.parseInt(System.getenv().getOrDefault(
            "RAFT_EVENTS_PORT", Integer.toString(httpPort + 1000)));
        Path dataDirectory = Path.of(System.getenv().getOrDefault("RAFT_DATA_DIR", "data"));
        Map<String, String> peers = parsePeers(requiredEnvironment("RAFT_PEERS"), nodeId);
        boolean enableAdmin = Arrays.asList(args).contains("--enable-admin");
        if (args.length != (enableAdmin ? 1 : 0)) {
            throw new IllegalArgumentException("Supported option: --enable-admin");
        }

        RaftMetrics metrics = new RaftMetrics();
        RaftNodeManager manager = new RaftNodeManager(
            nodeId, peers, dataDirectory, port, enableAdmin, metrics);
        DashboardApiServer dashboardApi = new DashboardApiServer(
            nodeId, peers, manager, metrics, port, httpPort, eventsPort);
        dashboardApi.start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            dashboardApi.close();
            manager.close();
        }, "raft-shutdown"));
        StructuredLog.emit(nodeId, manager.snapshot().term(), manager.snapshot().role(),
            "server_started", Map.of("raft_port", port, "http_port", httpPort,
                "events_port", eventsPort, "admin_enabled", enableAdmin));
        new CountDownLatch(1).await();
    }

    private static String requiredEnvironment(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Required environment variable is missing: " + name);
        }
        return value;
    }

    static Map<String, String> parsePeers(String value, String self) {
        Map<String, String> peers = new LinkedHashMap<>();
        for (String item : value.split(",")) {
            String[] fields = item.trim().split("=", 2);
            if (fields.length != 2 || fields[0].isBlank() || fields[1].isBlank()) {
                throw new IllegalArgumentException("Invalid peer entry: " + item);
            }
            if (!fields[0].equals(self) && peers.put(fields[0], fields[1]) != null) {
                throw new IllegalArgumentException("Duplicate peer id: " + fields[0]);
            }
        }
        if (peers.isEmpty()) throw new IllegalArgumentException("RAFT_PEERS must name other nodes");
        return Map.copyOf(peers);
    }
}

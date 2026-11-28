package io.raftkv.server;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

public final class RaftKvServer {
    private RaftKvServer() {}

    public static void main(String[] args) throws Exception {
        String nodeId = requiredEnvironment("RAFT_NODE_ID");
        int port = Integer.parseInt(requiredEnvironment("RAFT_PORT"));
        Path dataDirectory = Path.of(System.getenv().getOrDefault("RAFT_DATA_DIR", "data"));
        Map<String, String> peers = parsePeers(requiredEnvironment("RAFT_PEERS"), nodeId);

        RaftNodeHost host = new RaftNodeHost(nodeId, peers, dataDirectory);
        Runtime.getRuntime().addShutdownHook(new Thread(host::close, "raft-shutdown"));
        host.start(port);
        host.awaitTermination();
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

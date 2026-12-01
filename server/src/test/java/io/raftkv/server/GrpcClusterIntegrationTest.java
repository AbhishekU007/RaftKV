package io.raftkv.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class GrpcClusterIntegrationTest {
    @Test
    void emitsStageTimestampsForOnePutAndOneReadIndexGet(@TempDir Path tempDir)
        throws Exception {
        String oldTraceKey = System.getProperty("raftkv.traceClientKey");
        System.setProperty("raftkv.traceClientKey", "phase7b-trace-key");
        List<Integer> ports = List.of(freePort(), freePort(), freePort());
        List<String> ids = List.of("trace-n1", "trace-n2", "trace-n3");
        Map<String, String> targets = new LinkedHashMap<>();
        for (int i = 0; i < ids.size(); i++) {
            targets.put(ids.get(i), "127.0.0.1:" + ports.get(i));
        }

        List<RaftNodeHost> hosts = new ArrayList<>();
        try {
            for (String id : ids) {
                Map<String, String> peers = new LinkedHashMap<>(targets);
                peers.remove(id);
                hosts.add(new RaftNodeHost(id, peers, tempDir.resolve(id)));
            }
            for (int i = 0; i < hosts.size(); i++) hosts.get(i).start(ports.get(i));

            String leaderId = null;
            long leaderDeadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
            while (leaderId == null && System.nanoTime() < leaderDeadline) {
                for (String id : ids) {
                    try (RaftKvClient probe =
                             new RaftKvClient(Map.of(id, targets.get(id)))) {
                        ClientResponse status = probe.status();
                        if ("LEADER".equals(status.role())) {
                            leaderId = status.nodeId();
                            break;
                        }
                    }
                }
                if (leaderId == null) Thread.sleep(25);
            }
            assertTrue(leaderId != null, "cluster must elect a leader before tracing");
            try (RaftKvClient client =
                     new RaftKvClient(Map.of(leaderId, targets.get(leaderId)))) {
                assertEquals(ClientResponse.Status.OK, client.put(
                    "phase7b-trace-client", 1, "phase7b-trace-key", "value").status());
                assertEquals("value", client.get("phase7b-trace-key").value());
            }
        } finally {
            for (RaftNodeHost host : hosts) host.close();
            if (oldTraceKey == null) System.clearProperty("raftkv.traceClientKey");
            else System.setProperty("raftkv.traceClientKey", oldTraceKey);
        }
    }

    @Test
    void realGrpcClusterCommitsDeduplicatesAndServesReadIndexReads(@TempDir Path tempDir)
        throws Exception {
        List<Integer> ports = List.of(freePort(), freePort(), freePort());
        List<String> ids = List.of("n1", "n2", "n3");
        Map<String, String> targets = new LinkedHashMap<>();
        for (int i = 0; i < ids.size(); i++) {
            targets.put(ids.get(i), "127.0.0.1:" + ports.get(i));
        }

        List<RaftNodeHost> hosts = new ArrayList<>();
        try {
            for (String id : ids) {
                Map<String, String> peers = new LinkedHashMap<>(targets);
                peers.remove(id);
                hosts.add(new RaftNodeHost(id, peers, tempDir.resolve(id)));
            }
            for (int i = 0; i < hosts.size(); i++) hosts.get(i).start(ports.get(i));
            for (RaftNodeHost host : hosts) {
                assertTrue(host.ownerThreadNameForTesting().startsWith("raft-owner-"));
            }

            try (RaftKvClient client = new RaftKvClient(targets)) {
                assertEquals(ClientResponse.Status.OK,
                    client.put("client-1", 1, "key", "first").status());
                assertEquals(ClientResponse.Status.OK, client.get("key").status());
                assertEquals("first", client.get("key").value(),
                    "the read must observe the preceding committed write");

                assertEquals(ClientResponse.Status.OK,
                    client.put("client-1", 1, "key", "duplicate").status());
                assertEquals("first", client.get("key").value(),
                    "retrying a committed client sequence must not reapply the write");

                ClientResponse cas = client.cas("client-1", 2, "key", "first", "second");
                assertTrue(cas.casSuccess());
                assertEquals("second", client.get("key").value());
                assertEquals(ClientResponse.Status.INVALID_ARGUMENT,
                    client.put("client-1", 1, "key", "stale-sequence").status());
                assertEquals("second", client.get("key").value());
                assertEquals(ClientResponse.Status.OK,
                    client.delete("client-1", 3, "key").status());
                assertNull(client.get("key").value());

                ClientResponse status = client.status();
                assertEquals(ClientResponse.Status.OK, status.status());
                assertTrue(status.role() != null);
            }
        } finally {
            for (RaftNodeHost host : hosts) host.close();
        }
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}

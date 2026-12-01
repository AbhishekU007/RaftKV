package io.raftkv.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class DashboardApiServerTest {
    @Test
    void exposesMetricsAndKeepsAdminRoutesDisabledByDefault(@TempDir Path tempDir)
        throws Exception {
        int raftPort = freePort();
        int httpPort = freePort();
        int eventsPort = freePort();
        Map<String, String> peers = Map.of("n2", "127.0.0.1:" + freePort());
        RaftMetrics metrics = new RaftMetrics();

        try (RaftNodeManager manager = new RaftNodeManager(
                 "n1", peers, tempDir, raftPort, false, metrics);
             DashboardApiServer api = new DashboardApiServer(
                 "n1", peers, manager, metrics, raftPort, httpPort, eventsPort)) {
            api.start();
            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> status = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort
                    + "/api/status")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            HttpResponse<String> exposition = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort
                    + "/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
            HttpResponse<String> admin = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + httpPort
                    + "/api/admin/pause")).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());

            assertEquals(200, status.statusCode());
            assertTrue(status.body().contains("\"adminEnabled\":false"));
            assertEquals(200, exposition.statusCode());
            assertTrue(exposition.body().contains("raft_commit_index"));
            assertTrue(exposition.body().contains("wal_fsync_latency_seconds"));
            for (String metric : new String[] {
                "raft_term", "raft_role", "raft_commit_index", "raft_last_applied",
                "raft_log_entries", "raft_snapshot_index", "raft_elections_total",
                "raft_leader_changes_total", "raft_append_entries_latency_seconds",
                "client_request_latency_seconds", "client_requests_total"
            }) {
                assertTrue(exposition.body().contains(metric), "missing metric " + metric);
            }
            assertEquals(403, admin.statusCode());
            assertTrue(admin.body().contains("--enable-admin"));
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}

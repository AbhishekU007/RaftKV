package io.raftkv.server;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RaftMetricsTest {
    @Test
    void rendersGaugesCountersAndCumulativeLatencyBuckets() {
        RaftMetrics metrics = new RaftMetrics();
        Map<String, String> labels = Map.of("node_id", "n1");
        metrics.gauge("raft_term", labels, 7);
        metrics.increment("raft_elections_total", labels);
        metrics.observeNanos("wal_fsync_latency_seconds", labels, 2_000_000);

        String exposition = metrics.render();

        assertTrue(exposition.contains("raft_term{node_id=\"n1\"} 7.0"));
        assertTrue(exposition.contains("raft_elections_total{node_id=\"n1\"} 1.0"));
        assertTrue(exposition.contains(
            "wal_fsync_latency_seconds_bucket{le=\"0.005\",node_id=\"n1\"} 1.0"));
        assertTrue(exposition.contains("wal_fsync_latency_seconds_count{node_id=\"n1\"} 1.0"));
    }

    @Test
    void structuredLogsIncludeRequiredFieldsAndEscapeValues() throws Exception {
        String encoded = StructuredLog.json("n1", 3, "LEADER", "commit",
            Map.of("detail", "quoted \"value\""));
        var parsed = new ObjectMapper().readTree(encoded);

        assertEquals("n1", parsed.get("node").asText());
        assertEquals(3, parsed.get("term").asLong());
        assertEquals("LEADER", parsed.get("role").asText());
        assertEquals("commit", parsed.get("event").asText());
        assertEquals("quoted \"value\"", parsed.get("detail").asText());
    }
}

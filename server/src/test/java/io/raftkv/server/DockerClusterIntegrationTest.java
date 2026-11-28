package io.raftkv.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

@EnabledIfEnvironmentVariable(named = "RAFTKV_DOCKER_TEST", matches = "true")
final class DockerClusterIntegrationTest {
    @Test
    void dockerClusterCommitsWriteAndServesLinearizableRead() {
        try (RaftKvClient client = new RaftKvClient(Map.of(
            "n1", "127.0.0.1:7001",
            "n2", "127.0.0.1:7002",
            "n3", "127.0.0.1:7003"))) {
            String clientId = "docker-" + UUID.randomUUID();
            String key = clientId;
            assertEquals(ClientResponse.Status.OK,
                client.put(clientId, 1, key, "persisted").status());
            assertEquals("persisted", client.get(key).value());
        }
    }
}

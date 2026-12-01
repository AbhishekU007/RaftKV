package io.raftkv.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RaftKvClientOutcomeTest {
    @Test
    void repeatedNotLeaderResponsesAreDefiniteFailures() throws Exception {
        Server server = ServerBuilder.forPort(0)
            .addService(new ClientGrpcService(ignored -> CompletableFuture.completedFuture(
                response(ClientResponse.Status.NOT_LEADER))).bindable())
            .build().start();
        try (RaftKvClient client = new RaftKvClient(
            Map.of("n1", "127.0.0.1:" + server.getPort()), Duration.ofSeconds(1), 2)) {
            ClientCallFailure failure = assertThrows(ClientCallFailure.class,
                () -> client.put("client", 1, "key", "value"));

            assertEquals(ClientCallFailure.Category.NOT_LEADER, failure.category());
            assertFalse(failure.outcomeUnknown());
        } finally {
            server.shutdownNow();
        }
    }

    @Test
    void serverRequestTimeoutIsOutcomeUnknown() throws Exception {
        Server server = ServerBuilder.forPort(0)
            .addService(new ClientGrpcService(ignored -> new CompletableFuture<>()).bindable())
            .build().start();
        try (RaftKvClient client = new RaftKvClient(
            Map.of("n1", "127.0.0.1:" + server.getPort()), Duration.ofMillis(75), 2)) {
            ClientCallFailure failure = assertThrows(ClientCallFailure.class,
                () -> client.put("client", 1, "key", "value"));

            assertEquals(ClientCallFailure.Category.TIMEOUT, failure.category());
            assertTrue(failure.outcomeUnknown());
        } finally {
            server.shutdownNow();
        }
    }

    @Test
    void refusedConnectionIsADefiniteFailure() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        try (RaftKvClient client = new RaftKvClient(
            Map.of("n1", "127.0.0.1:" + port), Duration.ofSeconds(1), 1)) {
            ClientCallFailure failure = assertThrows(ClientCallFailure.class,
                () -> client.put("client", 1, "key", "value"));

            assertEquals(ClientCallFailure.Category.CONNECTION_REFUSED, failure.category());
            assertFalse(failure.outcomeUnknown());
        }
    }

    private static ClientResponse response(ClientResponse.Status status) {
        return new ClientResponse(status, "n1", "FOLLOWER", null, null, false,
            1, 0, 0, 0);
    }
}

package io.raftkv.server;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

final class LocalReadMutationTest {
    @Test
    void localReadMutationIsOffByDefaultAndReturnsFollowerLocalStateWhenEnabled(
        @TempDir Path tempDir) throws Exception {
        String original = System.getProperty("raftkv.mutation");
        try {
            System.clearProperty("raftkv.mutation");
            int defaultPort = freePort();
            try (RaftNodeHost host = new RaftNodeHost("n1",
                    Map.of("n2", "127.0.0.1:1"), tempDir.resolve("default"));
                 RaftKvClient client = clientFor(defaultPort)) {
                host.start(defaultPort);
                ClientCallFailure failure = assertThrows(ClientCallFailure.class,
                    () -> client.get("key"));
                assertEquals(ClientCallFailure.Category.NOT_LEADER, failure.category());
                assertFalse(failure.outcomeUnknown());
            }

            System.setProperty("raftkv.mutation", "local-read");
            int mutatedPort = freePort();
            try (RaftNodeHost host = new RaftNodeHost("n1",
                    Map.of("n2", "127.0.0.1:1"), tempDir.resolve("mutated"));
                 RaftKvClient client = clientFor(mutatedPort)) {
                host.start(mutatedPort);
                assertEquals(ClientResponse.Status.OK, client.get("key").status());
            }
        } finally {
            if (original == null) System.clearProperty("raftkv.mutation");
            else System.setProperty("raftkv.mutation", original);
        }
    }

    private static RaftKvClient clientFor(int port) {
        return new RaftKvClient(Map.of("n1", "127.0.0.1:" + port),
            Duration.ofMillis(500), 1);
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}

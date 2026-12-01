package io.raftkv.server;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.ClientCalls;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class Phase3FailureRecoveryIntegrationTest {
    @Test
    void killingLeaderDuringConcurrentWritesDoesNotLoseAcknowledgedWrites(
        @TempDir Path tempDir) throws Exception {
        try (InProcessRaftCluster cluster =
                 new InProcessRaftCluster(tempDir, 3, Duration.ofSeconds(3));
             RaftKvClient client = cluster.client()) {
            cluster.startAll();
            assertEquals(ClientResponse.Status.OK,
                client.put("baseline", 1, "baseline-key", "durable").status());
            String leaderId = cluster.awaitLeader(Duration.ofSeconds(8));

            int operationCount = 24;
            CountDownLatch ready = new CountDownLatch(8);
            CountDownLatch start = new CountDownLatch(1);
            ExecutorService workers = Executors.newFixedThreadPool(8);
            List<Future<ClientResponse>> writes = new ArrayList<>();
            for (int i = 0; i < operationCount; i++) {
                final int operation = i;
                writes.add(workers.submit(() -> {
                    ready.countDown();
                    if (!start.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("write workload start timed out");
                    }
                    return client.put("kill-client-" + operation, 1,
                        "kill-key-" + operation, "value-" + operation);
                }));
            }
            List<Integer> acknowledged = new ArrayList<>();
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
                cluster.blockPeerLinks(leaderId, true);
                start.countDown();
                TimeUnit.MILLISECONDS.sleep(30);
                cluster.stopNode(leaderId);

                for (int i = 0; i < writes.size(); i++) {
                    try {
                        ClientResponse response = writes.get(i).get(30, TimeUnit.SECONDS);
                        if (response.status() == ClientResponse.Status.OK) acknowledged.add(i);
                    } catch (ExecutionException unavailableAfterRetries) {
                        assertTrue(unavailableAfterRetries.getCause()
                            instanceof IllegalStateException);
                    }
                }
            } finally {
                workers.shutdownNow();
            }
            assertFalse(acknowledged.isEmpty(),
                "at least one concurrent write must be acknowledged after failover");
            assertEquals("durable", client.get("baseline-key").value());
            for (int operation : acknowledged) {
                assertEquals("value-" + operation,
                    client.get("kill-key-" + operation).value(),
                    "acknowledged write was lost after leader termination");
            }
        }
    }

    @Test
    void restartedFollowerCatchesUpAndAppliesCommittedEntries(@TempDir Path tempDir)
        throws Exception {
        try (InProcessRaftCluster cluster =
                 new InProcessRaftCluster(tempDir, 3, Duration.ofSeconds(3));
             RaftKvClient client = cluster.client()) {
            cluster.startAll();
            assertEquals(ClientResponse.Status.OK,
                client.put("catchup", 1, "catchup-0", "value-0").status());
            String leader = cluster.awaitLeader(Duration.ofSeconds(8));
            String follower = cluster.nodeIds().stream()
                .filter(id -> !id.equals(leader)).findFirst().orElseThrow();
            cluster.stopNode(follower);

            long committedIndex = 0;
            for (int i = 1; i <= 8; i++) {
                assertEquals(ClientResponse.Status.OK,
                    client.put("catchup", i + 1, "catchup-" + i, "value-" + i).status());
            }
            try (RaftKvClient leaderStatus = cluster.clientFor(leader)) {
                committedIndex = leaderStatus.status().commitIndex();
            }

            cluster.restartNode(follower);
            cluster.awaitApplied(follower, committedIndex, Duration.ofSeconds(10));
            assertEquals("value-8", client.get("catchup-8").value());
        }
    }

    @Test
    void writeAfterSnapshotUsesTheAbsoluteLogIndex(@TempDir Path tempDir) throws Exception {
        try (InProcessRaftCluster cluster =
                 new InProcessRaftCluster(tempDir, 3, Duration.ofSeconds(3));
             RaftKvClient client = cluster.client()) {
            cluster.startAll();
            String clientId = "snapshot-index";
            for (int sequence = 1; sequence <= 127; sequence++) {
                assertEquals(ClientResponse.Status.OK,
                    client.put(clientId, sequence, "snapshot-key", "value-" + sequence).status());
            }

            String leaderId = cluster.awaitLeader(Duration.ofSeconds(8));
            try (RaftKvClient statusClient = cluster.clientFor(leaderId)) {
                ClientResponse status = statusClient.status();
                assertTrue(status.commitIndex() > status.logSize(),
                    "the leader must have compacted its committed log prefix");
            }

            try (RaftKvClient singleAttemptClient = new RaftKvClient(
                java.util.Map.of(leaderId, cluster.target(leaderId)),
                Duration.ofSeconds(2), 1)) {
                assertEquals(ClientResponse.Status.OK,
                    singleAttemptClient.put(clientId, 128,
                        "after-snapshot", "visible").status());
            }
            assertEquals("visible", client.get("after-snapshot").value());
        }
    }

    @Test
    void restartingEveryNodeRecoversCommittedStateFromWal(@TempDir Path tempDir)
        throws Exception {
        try (InProcessRaftCluster cluster =
                 new InProcessRaftCluster(tempDir, 3, Duration.ofSeconds(3))) {
            cluster.startAll();
            try (RaftKvClient client = cluster.client()) {
                for (int i = 1; i <= 5; i++) {
                    assertEquals(ClientResponse.Status.OK,
                        client.put("recover", i, "recover-" + i, "value-" + i).status());
                }
            }
            String leader = cluster.awaitLeader(Duration.ofSeconds(8));
            long committedIndex;
            try (RaftKvClient leaderStatus = cluster.clientFor(leader)) {
                committedIndex = leaderStatus.status().commitIndex();
            }
            for (String id : cluster.nodeIds()) {
                cluster.awaitApplied(id, committedIndex, Duration.ofSeconds(5));
            }

            cluster.restartAll();
            String recoveredLeader = cluster.awaitLeader(Duration.ofSeconds(10));
            try (RaftKvClient recoveredClient = cluster.client()) {
                for (int i = 1; i <= 5; i++) {
                    assertEquals("value-" + i,
                        recoveredClient.get("recover-" + i).value());
                }
            }
            long recoveredCommit;
            try (RaftKvClient recoveredStatus = cluster.clientFor(recoveredLeader)) {
                recoveredCommit = recoveredStatus.status().commitIndex();
            }
            for (String id : cluster.nodeIds()) {
                cluster.awaitApplied(id, recoveredCommit, Duration.ofSeconds(10));
            }
        }
    }

    @Test
    void isolatedFormerLeaderTimesOutInsteadOfServingAStaleRead(@TempDir Path tempDir)
        throws Exception {
        try (InProcessRaftCluster cluster =
                 new InProcessRaftCluster(tempDir, 3, Duration.ofMillis(750));
             RaftKvClient client = cluster.client()) {
            cluster.startAll();
            assertEquals(ClientResponse.Status.OK,
                client.put("stale-read", 1, "shared-key", "before-partition").status());
            String oldLeader = cluster.awaitLeader(Duration.ofSeconds(8));
            cluster.blockPeerLinks(oldLeader, true);

            String newLeader = cluster.awaitLeader(
                Duration.ofSeconds(8), java.util.Set.of(oldLeader));
            assertEquals(ClientResponse.Status.OK,
                client.put("stale-read", 2, "shared-key", "after-election").status());
            assertFalse(oldLeader.equals(newLeader));

            ClientResponse read = directRequest(cluster.target(oldLeader),
                new ClientRequest(ClientRequest.Operation.GET,
                    "shared-key", null, null, null, 0), Duration.ofSeconds(3));
            assertEquals(ClientResponse.Status.TIMEOUT, read.status());
            assertNull(read.value(), "an isolated former leader must not return its stale value");
            assertEquals("after-election", client.get("shared-key").value());
        }
    }

    @Test
    void clientRetryAfterDeadlineAppliesCasOnce(@TempDir Path tempDir) throws Exception {
        try (InProcessRaftCluster cluster =
                 new InProcessRaftCluster(tempDir, 3, Duration.ofSeconds(5))) {
            cluster.startAll();
            String leaderId = cluster.awaitLeader(Duration.ofSeconds(8));
            long initialLogSize;
            try (RaftKvClient status = cluster.clientFor(leaderId)) {
                initialLogSize = status.status().logSize();
            }
            cluster.blockPeerLinks(leaderId, true);

            ExecutorService worker = Executors.newSingleThreadExecutor();
            try (RaftKvClient shortDeadlineClient = new RaftKvClient(
                java.util.Map.of(leaderId, cluster.target(leaderId)),
                Duration.ofMillis(150), 1)) {
                Future<ClientResponse> timedOutCall = worker.submit(() ->
                    shortDeadlineClient.cas("timeout-retry", 1,
                        "timeout-key", null, "applied-once"));
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                boolean proposalPersisted = false;
                try (RaftKvClient status = cluster.clientFor(leaderId)) {
                    while (System.nanoTime() < deadline) {
                        if (status.status().logSize() > initialLogSize) {
                            proposalPersisted = true;
                            break;
                        }
                        TimeUnit.MILLISECONDS.sleep(5);
                    }
                }
                assertTrue(proposalPersisted,
                    "timed-out request must reach the leader's durable log");
                try {
                    timedOutCall.get(3, TimeUnit.SECONDS);
                    throw new AssertionError("isolated request should hit its client deadline");
                } catch (ExecutionException expectedTimeout) {
                    assertTrue(expectedTimeout.getCause() instanceof IllegalStateException);
                }
            } finally {
                worker.shutdownNow();
            }

            cluster.blockPeerLinks(leaderId, false);
            try (RaftKvClient client = cluster.client()) {
                ClientResponse retry = client.cas("timeout-retry", 1,
                    "timeout-key", null, "applied-once");
                assertEquals(ClientResponse.Status.OK, retry.status());
                assertTrue(retry.casSuccess());
                ClientResponse duplicate = client.cas("timeout-retry", 1,
                    "timeout-key", null, "different-value");
                assertTrue(duplicate.casSuccess());
                assertEquals("applied-once", duplicate.value());
                assertEquals("applied-once", client.get("timeout-key").value());
            }
        }
    }

    private static ClientResponse directRequest(String target, ClientRequest request,
                                                Duration timeout) throws Exception {
        ManagedChannel channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
        try {
            byte[] response = ClientCalls.blockingUnaryCall(channel,
                ClientGrpcService.EXECUTE,
                io.grpc.CallOptions.DEFAULT.withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS),
                ClientGrpcService.encodeRequest(request));
            return ClientGrpcService.decodeResponse(response);
        } finally {
            channel.shutdownNow();
            channel.awaitTermination(2, TimeUnit.SECONDS);
        }
    }
}

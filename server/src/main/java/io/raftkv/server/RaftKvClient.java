package io.raftkv.server;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.ClientCalls;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Bounded gRPC client that follows leader hints and retries writes with unchanged IDs. */
public final class RaftKvClient implements AutoCloseable {
    private static final int MAX_ATTEMPTS = 8;
    private final Map<String, String> targets;
    private final Map<String, ManagedChannel> channels = new LinkedHashMap<>();
    private final Duration callTimeout;
    private final int maxAttempts;

    public RaftKvClient(Map<String, String> nodeTargets) {
        this(nodeTargets, Duration.ofSeconds(2), MAX_ATTEMPTS);
    }

    public RaftKvClient(Map<String, String> nodeTargets, Duration callTimeout, int maxAttempts) {
        this.targets = Map.copyOf(nodeTargets);
        if (targets.isEmpty()) throw new IllegalArgumentException("At least one node target is required");
        this.callTimeout = callTimeout;
        this.maxAttempts = maxAttempts;
        if (callTimeout == null || callTimeout.isZero() || callTimeout.isNegative()) {
            throw new IllegalArgumentException("Call timeout must be positive");
        }
        if (maxAttempts < 1) throw new IllegalArgumentException("maxAttempts must be positive");
        targets.forEach((id, target) -> channels.put(id,
            ManagedChannelBuilder.forTarget(target).usePlaintext().build()));
    }

    public ClientResponse put(String clientId, long seq, String key, String value) {
        return execute(new ClientRequest(ClientRequest.Operation.PUT,
            key, value, null, clientId, seq));
    }

    public ClientResponse delete(String clientId, long seq, String key) {
        return execute(new ClientRequest(ClientRequest.Operation.DELETE,
            key, null, null, clientId, seq));
    }

    public ClientResponse cas(String clientId, long seq, String key,
                              String expected, String value) {
        return execute(new ClientRequest(ClientRequest.Operation.CAS,
            key, value, expected, clientId, seq));
    }

    public ClientResponse get(String key) {
        return execute(new ClientRequest(ClientRequest.Operation.GET,
            key, null, null, null, 0));
    }

    public ClientResponse status() {
        return execute(new ClientRequest(ClientRequest.Operation.STATUS,
            null, null, null, null, 0));
    }

    public ClientResponse execute(ClientRequest request) {
        List<String> order = new ArrayList<>(targets.keySet());
        String preferred = order.get(0);
        RuntimeException lastFailure = null;
        String lastResponse = "none";
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            if (!targets.containsKey(preferred)) preferred = order.get(attempt % order.size());
            try {
                byte[] response = ClientCalls.blockingUnaryCall(
                    channels.get(preferred), ClientGrpcService.EXECUTE,
                    io.grpc.CallOptions.DEFAULT.withDeadlineAfter(
                        callTimeout.toNanos(), TimeUnit.NANOSECONDS),
                    ClientGrpcService.encodeRequest(request));
                ClientResponse decoded = ClientGrpcService.decodeResponse(response);
                lastResponse = decoded.status() + "/leader=" + decoded.leaderId();
                if (decoded.status() == ClientResponse.Status.OK
                    || decoded.status() == ClientResponse.Status.INVALID_ARGUMENT) {
                    return decoded;
                }
                if (decoded.status() == ClientResponse.Status.NOT_LEADER
                    && decoded.leaderId() != null && targets.containsKey(decoded.leaderId())) {
                    preferred = decoded.leaderId();
                } else {
                    preferred = order.get((attempt + 1) % order.size());
                }
            } catch (IOException | io.grpc.StatusRuntimeException error) {
                lastFailure = new IllegalStateException("gRPC request failed at " + preferred, error);
                preferred = order.get((attempt + 1) % order.size());
            }
            if (attempt + 1 < maxAttempts) {
                try {
                    TimeUnit.MILLISECONDS.sleep(Math.min(25L << Math.min(attempt, 4), 400));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while retrying Raft request", interrupted);
                }
            }
        }
        throw new IllegalStateException("Raft cluster remained unavailable after "
            + maxAttempts + " attempts; lastResponse=" + lastResponse, lastFailure);
    }

    @Override
    public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.values().forEach(channel -> {
            try {
                channel.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while closing gRPC client", interrupted);
            }
        });
    }
}

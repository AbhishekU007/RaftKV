package io.raftkv.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.raftkv.core.Clock;
import io.raftkv.core.RandomSource;
import io.raftkv.core.RaftNode;
import io.raftkv.statemachine.KvCommand;
import io.raftkv.statemachine.KvStateMachine;
import io.raftkv.storage.WalStorage;
import io.raftkv.transport.GrpcRaftTransport;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;

/** Owns one Raft node and serializes every core event on a single event-loop thread. */
public final class RaftNodeHost implements AutoCloseable {
    private final String nodeId;
    private final WalStorage storage;
    private final GrpcRaftTransport transport;
    private final ScheduledThreadPoolExecutor owner;
    private final long requestTimeoutMillis;
    private final List<PendingWrite> writes = new ArrayList<>();
    private final List<PendingRead> reads = new ArrayList<>();
    private volatile RaftNode node;
    private volatile KvStateMachine stateMachine;
    private volatile String ownerThreadName;
    private volatile Thread ownerThread;
    private Server server;

    public RaftNodeHost(String nodeId, Map<String, String> peerTargets, Path dataDirectory)
        throws IOException {
        this(nodeId, peerTargets, dataDirectory, Duration.ofSeconds(5));
    }

    public RaftNodeHost(String nodeId, Map<String, String> peerTargets, Path dataDirectory,
                        Duration requestTimeout) throws IOException {
        this.nodeId = Objects.requireNonNull(nodeId);
        this.requestTimeoutMillis = Objects.requireNonNull(requestTimeout).toMillis();
        if (requestTimeoutMillis <= 0) {
            throw new IllegalArgumentException("Request timeout must be at least one millisecond");
        }
        this.storage = new WalStorage(dataDirectory);
        this.owner = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "raft-owner-" + nodeId);
            thread.setDaemon(false);
            return thread;
        });
        this.owner.setRemoveOnCancelPolicy(true);
        this.transport = new GrpcRaftTransport(peerTargets, error ->
            System.err.println("node=" + nodeId + " event=raft-transport-error error=" + error));

        CompletableFuture<Void> initialized = new CompletableFuture<>();
        owner.execute(() -> {
            try {
                ownerThread = Thread.currentThread();
                ownerThreadName = Thread.currentThread().getName();
                stateMachine = new KvStateMachine();
                Clock clock = new RuntimeClock(owner);
                RandomSource random = bound -> ThreadLocalRandom.current().nextInt(bound);
                node = new RaftNode(nodeId, peerTargets.keySet(), clock, transport, storage, random)
                    .attachStateMachine(stateMachine);
                transport.setReceiver(received ->
                    owner.execute(() -> {
                        assertOwnerThread();
                        node.onMessage(received.from(), received.message());
                    }));
                owner.scheduleAtFixedRate(this::tick, 0, 10, TimeUnit.MILLISECONDS);
                owner.scheduleAtFixedRate(this::completePending, 0, 5, TimeUnit.MILLISECONDS);
                initialized.complete(null);
            } catch (RuntimeException error) {
                initialized.completeExceptionally(error);
            }
        });
        try {
            initialized.get(10, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            close();
            throw new IllegalStateException("Interrupted while initializing Raft node", interrupted);
        } catch (ExecutionException | java.util.concurrent.TimeoutException error) {
            close();
            throw new IllegalStateException("Could not initialize Raft node " + nodeId, error);
        }
    }

    public synchronized void start(int port) throws IOException {
        if (server != null) throw new IllegalStateException("Raft node host already started");
        ClientGrpcService clientService = new ClientGrpcService(this::handle);
        server = ServerBuilder.forPort(port)
            .addService(transport.raftService())
            .addService(clientService.bindable())
            .build()
            .start();
    }

    public CompletableFuture<ClientResponse> handle(ClientRequest request) {
        CompletableFuture<ClientResponse> response = new CompletableFuture<>();
        try {
            owner.execute(() -> dispatch(request, response));
        } catch (java.util.concurrent.RejectedExecutionException closed) {
            response.complete(new ClientResponse(ClientResponse.Status.UNAVAILABLE,
                nodeId, null, null, null, false, 0, 0, 0, 0));
        }
        return response;
    }

    public String ownerThreadNameForTesting() {
        return ownerThreadName;
    }

    void blockPeerForTesting(String peer, boolean blocked) {
        transport.setPeerBlocked(peer, blocked);
    }

    public void awaitTermination() throws InterruptedException {
        Server current = server;
        if (current == null) throw new IllegalStateException("Raft node host is not started");
        current.awaitTermination();
    }

    private void dispatch(ClientRequest request, CompletableFuture<ClientResponse> response) {
        assertOwnerThread();
        if (request.operation() == ClientRequest.Operation.STATUS) {
            response.complete(response(ClientResponse.Status.OK, null, null, false));
            return;
        }
        if (request.operation() == ClientRequest.Operation.GET) {
            beginRead(request, response);
            return;
        }
        if (!validWrite(request)) {
            response.complete(response(ClientResponse.Status.INVALID_ARGUMENT, null, null, false));
            return;
        }
        if (node.role() != RaftNode.Role.LEADER) {
            response.complete(response(node.role() == RaftNode.Role.STOPPED
                ? ClientResponse.Status.UNAVAILABLE : ClientResponse.Status.NOT_LEADER,
                null, null, false));
            return;
        }
        KvStateMachine.DedupeEntry previous = stateMachine.dedupe().get(request.clientId());
        if (previous != null && request.seq() < previous.seq()) {
            response.complete(response(
                ClientResponse.Status.INVALID_ARGUMENT, null, null, false));
            return;
        }
        String oldResult = stateMachine.dedupeResult(request.clientId(), request.seq());
        if (oldResult != null) {
            response.complete(writeResponse(request, oldResult));
            return;
        }
        KvCommand command = switch (request.operation()) {
            case PUT -> KvCommand.put(request.clientId(), request.seq(),
                request.key(), request.value());
            case DELETE -> KvCommand.delete(request.clientId(), request.seq(), request.key());
            case CAS -> KvCommand.cas(request.clientId(), request.seq(),
                request.key(), request.expected(), request.value());
            default -> throw new IllegalArgumentException("Unsupported write operation");
        };
        long index = storage.lastLogIndex() + 1L;
        if (!node.propose(command.encode())) {
            response.complete(response(ClientResponse.Status.UNAVAILABLE, null, null, false));
            return;
        }
        writes.add(new PendingWrite(request, index, response));
        scheduleTimeout(response);
    }

    private void beginRead(ClientRequest request, CompletableFuture<ClientResponse> response) {
        if (request.key() == null) {
            response.complete(response(ClientResponse.Status.INVALID_ARGUMENT, null, null, false));
            return;
        }
        if (node.role() != RaftNode.Role.LEADER) {
            response.complete(response(node.role() == RaftNode.Role.STOPPED
                ? ClientResponse.Status.UNAVAILABLE : ClientResponse.Status.NOT_LEADER,
                null, null, false));
            return;
        }
        long readId = node.beginReadIndex();
        reads.add(new PendingRead(readId, request.key(), response));
        scheduleTimeout(response);
    }

    private void completePending() {
        assertOwnerThread();
        if (node == null) return;
        writes.removeIf(write -> {
            if (write.response().isDone()) return true;
            if (node.role() != RaftNode.Role.LEADER) {
                write.response().complete(response(node.role() == RaftNode.Role.STOPPED
                    ? ClientResponse.Status.UNAVAILABLE : ClientResponse.Status.NOT_LEADER,
                    null, null, false));
                return true;
            }
            if (node.commitIndex() < write.index()) return false;
            String result = stateMachine.dedupeResult(
                write.request().clientId(), write.request().seq());
            if (result == null) {
                write.response().complete(response(
                    ClientResponse.Status.UNAVAILABLE, null, null, false));
            } else {
                write.response().complete(writeResponse(write.request(), result));
            }
            return true;
        });
        reads.removeIf(read -> {
            if (read.response().isDone()) {
                node.cancelReadIndex(read.readId());
                return true;
            }
            if (node.role() != RaftNode.Role.LEADER) {
                read.response().complete(response(node.role() == RaftNode.Role.STOPPED
                    ? ClientResponse.Status.UNAVAILABLE : ClientResponse.Status.NOT_LEADER,
                    null, null, false));
                return true;
            }
            if (read.index() < 0) {
                OptionalLong index = node.pollReadIndex(read.readId());
                if (index.isPresent()) read.setIndex(index.getAsLong());
            }
            if (read.index() < 0 || node.lastApplied() < read.index()) return false;
            read.response().complete(response(ClientResponse.Status.OK,
                stateMachine.get(read.key()), null, false));
            return true;
        });
    }

    private void scheduleTimeout(CompletableFuture<ClientResponse> response) {
        owner.schedule(() -> response.complete(response(
            ClientResponse.Status.TIMEOUT, null, null, false)),
            requestTimeoutMillis, TimeUnit.MILLISECONDS);
    }

    private boolean validWrite(ClientRequest request) {
        return request.key() != null && request.clientId() != null
            && !request.clientId().isBlank() && request.seq() > 0
            && switch (request.operation()) {
                case PUT -> request.value() != null;
                case DELETE -> true;
                case CAS -> request.value() != null;
                default -> false;
            };
    }

    private ClientResponse writeResponse(ClientRequest request, String result) {
        boolean cas = request.operation() == ClientRequest.Operation.CAS;
        boolean success = cas && result.startsWith("OK:");
        String value = cas ? (success ? result.substring(3) : result.substring(5))
            : result;
        return response(ClientResponse.Status.OK, value, null, success);
    }

    private ClientResponse response(ClientResponse.Status status, String value,
                                    String leaderId, boolean casSuccess) {
        RaftNode current = node;
        if (current == null) {
            return new ClientResponse(status, nodeId, null, leaderId, value, casSuccess,
                0, 0, 0, 0);
        }
        return new ClientResponse(status, nodeId, current.role().name(),
            leaderId == null ? current.leaderId() : leaderId, value, casSuccess,
            current.currentTerm(), current.commitIndex(), current.lastApplied(),
            current.log().size());
    }

    private void tick() {
        assertOwnerThread();
        if (node != null) node.onTick();
    }

    private void assertOwnerThread() {
        if (Thread.currentThread() != ownerThread) {
            throw new IllegalStateException("Raft core accessed outside its owner event loop");
        }
    }

    @Override
    public synchronized void close() {
        if (server != null) {
            server.shutdown();
            try {
                if (!server.awaitTermination(2, TimeUnit.SECONDS)) server.shutdownNow();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                server.shutdownNow();
            }
            server = null;
        }
        owner.shutdownNow();
        try {
            owner.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        transport.close();
        storage.close();
    }

    private record PendingWrite(ClientRequest request, long index,
                                CompletableFuture<ClientResponse> response) {}

    private static final class PendingRead {
        private final long readId;
        private final String key;
        private final CompletableFuture<ClientResponse> response;
        private long index = -1;

        private PendingRead(long readId, String key, CompletableFuture<ClientResponse> response) {
            this.readId = readId;
            this.key = key;
            this.response = response;
        }
        private long readId() { return readId; }
        private String key() { return key; }
        private CompletableFuture<ClientResponse> response() { return response; }
        private long index() { return index; }
        private void setIndex(long index) { this.index = index; }
    }

    private static final class RuntimeClock implements Clock {
        private final ScheduledThreadPoolExecutor owner;
        private RuntimeClock(ScheduledThreadPoolExecutor owner) { this.owner = owner; }
        @Override public long millis() { return System.currentTimeMillis(); }
        @Override public void schedule(Duration delay, Runnable action) {
            owner.schedule(action, delay.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}

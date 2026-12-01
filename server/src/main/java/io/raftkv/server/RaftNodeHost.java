package io.raftkv.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.raftkv.core.Clock;
import io.raftkv.core.MessageTypes;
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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ConcurrentHashMap;

/** Owns one Raft node and serializes every core event on a single event-loop thread. */
public final class RaftNodeHost implements AutoCloseable {
    private static final int MAX_DASHBOARD_LOG_ITEMS = 200;
    private final String nodeId;
    private final WalStorage storage;
    private final GrpcRaftTransport transport;
    private final ScheduledThreadPoolExecutor owner;
    private final long requestTimeoutMillis;
    private final boolean localReadMutation;
    private final Set<String> peerIds;
    private final RaftMetrics metrics;
    private final List<PendingWrite> writes = new ArrayList<>();
    private final List<PendingRead> reads = new ArrayList<>();
    private final Map<Long, ClientRequestTrace> writeTraces = new ConcurrentHashMap<>();
    private final Map<Long, ClientRequestTrace> readTraces = new ConcurrentHashMap<>();
    private final ThreadLocal<ClientRequestTrace> activeTrace = new ThreadLocal<>();
    private volatile RaftNode node;
    private volatile KvStateMachine stateMachine;
    private volatile NodeSnapshot snapshot;
    private volatile boolean paused;
    private volatile String ownerThreadName;
    private volatile Thread ownerThread;
    private Server server;

    public RaftNodeHost(String nodeId, Map<String, String> peerTargets, Path dataDirectory)
        throws IOException {
        this(nodeId, peerTargets, dataDirectory, Duration.ofSeconds(5));
    }

    public RaftNodeHost(String nodeId, Map<String, String> peerTargets, Path dataDirectory,
                        Duration requestTimeout) throws IOException {
        this(nodeId, peerTargets, dataDirectory, requestTimeout, new RaftMetrics());
    }

    public RaftNodeHost(String nodeId, Map<String, String> peerTargets, Path dataDirectory,
                        Duration requestTimeout, RaftMetrics metrics) throws IOException {
        this.nodeId = Objects.requireNonNull(nodeId);
        this.peerIds = Set.copyOf(peerTargets.keySet());
        this.metrics = Objects.requireNonNull(metrics);
        Map<String, String> nodeLabels = Map.of("node_id", nodeId);
        metrics.initializeCounter("raft_elections_total", nodeLabels);
        metrics.initializeCounter("raft_leader_changes_total", nodeLabels);
        metrics.initializeHistogram("raft_append_entries_latency_seconds", nodeLabels);
        metrics.initializeHistogram("wal_fsync_latency_seconds", nodeLabels);
        for (ClientRequest.Operation operation : ClientRequest.Operation.values()) {
            Map<String, String> operationLabels = Map.of(
                "node_id", nodeId, "op", operation.name());
            metrics.initializeHistogram("client_request_latency_seconds", operationLabels);
            for (ClientResponse.Status status : ClientResponse.Status.values()) {
                metrics.initializeCounter("client_requests_total",
                    Map.of("node_id", nodeId, "op", operation.name(),
                        "status", status.name()));
            }
        }
        String mutation = System.getProperty("raftkv.mutation", "none");
        if (!mutation.equals("none") && !mutation.equals("local-read")) {
            throw new IllegalArgumentException("Unsupported raftkv.mutation value: " + mutation);
        }
        this.localReadMutation = mutation.equals("local-read");
        this.requestTimeoutMillis = Objects.requireNonNull(requestTimeout).toMillis();
        if (requestTimeoutMillis <= 0) {
            throw new IllegalArgumentException("Request timeout must be at least one millisecond");
        }
        this.storage = new WalStorage(dataDirectory, ignored -> { },
            elapsedNanos -> metrics.observeNanos("wal_fsync_latency_seconds",
                Map.of("node_id", nodeId), elapsedNanos));
        this.owner = new ScheduledThreadPoolExecutor(1, runnable -> {
            Thread thread = new Thread(runnable, "raft-owner-" + nodeId);
            thread.setDaemon(false);
            return thread;
        });
        this.owner.setRemoveOnCancelPolicy(true);
        this.transport = new GrpcRaftTransport(peerTargets, error -> {
            NodeSnapshot current = snapshot;
            StructuredLog.emit(nodeId, current == null ? 0 : current.term(),
                current == null ? "STARTING" : current.role(), "transport_error",
                Map.of("error", error.toString()));
        }, elapsedNanos -> metrics.observeNanos("raft_append_entries_latency_seconds",
            Map.of("node_id", nodeId), elapsedNanos), this::appendEntriesSent);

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
                transport.setReceiver(received -> owner.execute(() -> {
                    assertOwnerThread();
                    if (!paused) {
                        node.onMessage(received.from(), received.message());
                        traceAppendEntriesReply(received.message());
                        traceCommittedWrites();
                    }
                }));
                owner.scheduleAtFixedRate(this::tick, 0, 10, TimeUnit.MILLISECONDS);
                owner.scheduleAtFixedRate(this::completePending, 0, 5, TimeUnit.MILLISECONDS);
                publishTelemetry();
                owner.scheduleAtFixedRate(this::publishTelemetry, 0, 100, TimeUnit.MILLISECONDS);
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
        ClientGrpcService clientService =
            new ClientGrpcService(nodeId, this::handleWithTrace);
        server = ServerBuilder.forPort(port)
            .addService(transport.raftService())
            .addService(clientService.bindable())
            .build()
            .start();
    }

    public CompletableFuture<ClientResponse> handle(ClientRequest request) {
        return handleWithTrace(request, null);
    }

    private CompletableFuture<ClientResponse> handleWithTrace(
        ClientRequest request, ClientRequestTrace trace) {
        CompletableFuture<ClientResponse> response = new CompletableFuture<>();
        long started = System.nanoTime();
        response.whenComplete((result, error) -> {
            String status = error == null && result != null
                ? result.status().name() : "ERROR";
            Map<String, String> labels = Map.of(
                "node_id", nodeId, "op", request.operation().name(), "status", status);
            metrics.increment("client_requests_total", labels);
            metrics.observeNanos("client_request_latency_seconds",
                Map.of("node_id", nodeId, "op", request.operation().name()),
                System.nanoTime() - started);
        });
        if (paused) {
            response.complete(response(ClientResponse.Status.UNAVAILABLE, null, null, false));
            return response;
        }
        try {
            owner.execute(() -> dispatch(request, response, trace));
        } catch (java.util.concurrent.RejectedExecutionException closed) {
            response.complete(new ClientResponse(ClientResponse.Status.UNAVAILABLE,
                nodeId, null, null, null, false, 0, 0, 0, 0));
        }
        return response;
    }

    public NodeSnapshot snapshot() {
        return snapshot;
    }

    public RaftMetrics metrics() {
        return metrics;
    }

    public void setPaused(boolean value) {
        paused = value;
        NodeSnapshot current = snapshot;
        StructuredLog.emit(nodeId, current.term(), current.role(),
            value ? "node_paused" : "node_resumed", Map.of());
    }

    public void setPeerBlocked(String peer, boolean blocked) {
        if (!peerIds.contains(peer)) throw new IllegalArgumentException("Unknown peer " + peer);
        transport.setPeerBlocked(peer, blocked);
    }

    public void setTransportFaults(long latencyMillis, double packetLossPercent) {
        transport.setFaultProfile(latencyMillis, packetLossPercent);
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

    private void dispatch(ClientRequest request, CompletableFuture<ClientResponse> response,
                          ClientRequestTrace trace) {
        assertOwnerThread();
        if (paused) {
            response.complete(response(ClientResponse.Status.UNAVAILABLE, null, null, false));
            return;
        }
        if (request.operation() == ClientRequest.Operation.STATUS) {
            response.complete(response(ClientResponse.Status.OK, null, null, false));
            return;
        }
        if (request.operation() == ClientRequest.Operation.GET) {
            beginRead(request, response, trace);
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
        if (trace != null) {
            writeTraces.put(index, trace);
            trace.mark(nodeId, "proposed", Map.of("index", index));
        }
        if (trace != null) activeTrace.set(trace);
        boolean accepted;
        try {
            accepted = node.propose(command.encode());
        } finally {
            activeTrace.remove();
        }
        if (!accepted) {
            writeTraces.remove(index);
            response.complete(response(ClientResponse.Status.UNAVAILABLE, null, null, false));
            return;
        }
        if (trace != null) trace.mark(nodeId, "proposal_persisted", Map.of("index", index));
        traceCommittedWrites();
        writes.add(new PendingWrite(request, index, response));
        scheduleTimeout(response);
    }

    private void beginRead(ClientRequest request, CompletableFuture<ClientResponse> response,
                           ClientRequestTrace trace) {
        if (request.key() == null) {
            response.complete(response(ClientResponse.Status.INVALID_ARGUMENT, null, null, false));
            return;
        }
        if (localReadMutation) {
            response.complete(response(ClientResponse.Status.OK,
                stateMachine.get(request.key()), null, false));
            return;
        }
        if (node.role() != RaftNode.Role.LEADER) {
            response.complete(response(node.role() == RaftNode.Role.STOPPED
                ? ClientResponse.Status.UNAVAILABLE : ClientResponse.Status.NOT_LEADER,
                null, null, false));
            return;
        }
        if (trace != null) activeTrace.set(trace);
        long readId;
        try {
            readId = node.beginReadIndex();
        } finally {
            activeTrace.remove();
        }
        if (trace != null) trace.mark(nodeId, "read_index_started", Map.of("read_id", readId));
        if (trace != null) readTraces.put(readId, trace);
        reads.add(new PendingRead(readId, request.key(), response, trace));
        scheduleTimeout(response);
    }

    private void completePending() {
        assertOwnerThread();
        if (node == null || paused) return;
        writes.removeIf(write -> {
            if (write.response().isDone()) {
                writeTraces.remove(write.index());
                return true;
            }
            if (node.role() != RaftNode.Role.LEADER) {
                write.response().complete(response(node.role() == RaftNode.Role.STOPPED
                    ? ClientResponse.Status.UNAVAILABLE : ClientResponse.Status.NOT_LEADER,
                    null, null, false));
                writeTraces.remove(write.index());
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
            writeTraces.remove(write.index());
            return true;
        });
        reads.removeIf(read -> {
            if (read.response().isDone()) {
                node.cancelReadIndex(read.readId());
                readTraces.remove(read.readId());
                return true;
            }
            if (node.role() != RaftNode.Role.LEADER) {
                read.response().complete(response(node.role() == RaftNode.Role.STOPPED
                    ? ClientResponse.Status.UNAVAILABLE : ClientResponse.Status.NOT_LEADER,
                    null, null, false));
                readTraces.remove(read.readId());
                return true;
            }
            if (read.index() < 0) {
                OptionalLong index = node.pollReadIndex(read.readId());
                if (index.isPresent()) {
                    read.setIndex(index.getAsLong());
                    if (read.trace() != null) {
                        read.trace().mark(nodeId, "read_index_confirmed",
                            Map.of("read_index", index.getAsLong()));
                    }
                }
            }
            if (read.index() < 0 || node.lastApplied() < read.index()) return false;
            if (read.trace() != null) {
                read.trace().markOnce(nodeId, "applied", Long.toString(read.index()),
                    Map.of("last_applied", node.lastApplied()));
            }
            read.response().complete(response(ClientResponse.Status.OK,
                stateMachine.get(read.key()), null, false));
            readTraces.remove(read.readId());
            return true;
        });
    }

    private void appendEntriesSent(String peer, MessageTypes.AppendEntries message) {
        ClientRequestTrace trace = null;
        if (message.readContextId() != 0) {
            trace = activeTrace.get();
            if (trace == null) trace = readTraces.get(message.readContextId());
        } else if (!message.entries().isEmpty()) {
            long firstIndex = message.prevLogIndex() + 1;
            long lastIndex = message.prevLogIndex() + message.entries().size();
            for (Map.Entry<Long, ClientRequestTrace> entry : writeTraces.entrySet()) {
                if (entry.getKey() >= firstIndex && entry.getKey() <= lastIndex) {
                    trace = entry.getValue();
                    break;
                }
            }
        }
        if (trace != null) {
            trace.mark(nodeId, "append_entries_sent", Map.of(
                "peer", peer,
                "prev_index", message.prevLogIndex(),
                "last_index", message.prevLogIndex() + message.entries().size(),
                "read_context_id", message.readContextId()));
        }
    }

    private void traceAppendEntriesReply(Object message) {
        if (!(message instanceof MessageTypes.AppendEntriesReply reply) || !reply.success()) {
            return;
        }
        for (Map.Entry<Long, ClientRequestTrace> entry : writeTraces.entrySet()) {
            if (reply.conflictIndex() >= entry.getKey()) {
                entry.getValue().markOnce(nodeId, "follower_ack", reply.followerId(),
                    Map.of("follower", reply.followerId(), "match_index", reply.conflictIndex()));
            }
        }
        if (reply.readContextId() != 0) {
            for (Map.Entry<Long, ClientRequestTrace> entry : readTraces.entrySet()) {
                if (entry.getKey() <= reply.readContextId()) {
                    entry.getValue().markOnce(nodeId, "follower_ack",
                        reply.followerId(), Map.of(
                            "follower", reply.followerId(),
                            "read_context_id", reply.readContextId()));
                }
            }
        }
    }

    private void traceCommittedWrites() {
        for (Map.Entry<Long, ClientRequestTrace> entry : writeTraces.entrySet()) {
            long index = entry.getKey();
            ClientRequestTrace trace = entry.getValue();
            if (node.commitIndex() >= index) {
                trace.markOnce(nodeId, "committed", Long.toString(index),
                    Map.of("commit_index", node.commitIndex()));
            }
            if (node.lastApplied() >= index) {
                trace.markOnce(nodeId, "applied", Long.toString(index),
                    Map.of("last_applied", node.lastApplied()));
            }
        }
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
        if (node != null && !paused) node.onTick();
    }

    private void publishTelemetry() {
        assertOwnerThread();
        if (node == null) return;
        List<io.raftkv.core.LogEntry> entries = node.log();
        long snapshotIndex = storage.snapshot().lastIncludedIndex();
        int firstEntry = Math.max(0, entries.size() - MAX_DASHBOARD_LOG_ITEMS);
        List<NodeSnapshot.LogItem> log = new ArrayList<>(entries.size() - firstEntry);
        for (int i = firstEntry; i < entries.size(); i++) {
            long index = snapshotIndex + i + 1;
            io.raftkv.core.LogEntry entry = entries.get(i);
            log.add(new NodeSnapshot.LogItem(index, entry.term(), entry.command(),
                index <= node.commitIndex(), index <= node.lastApplied()));
        }
        Map<String, Long> replicationLag = node.role() == RaftNode.Role.LEADER
            ? node.replicationLagEntries() : Map.of();
        NodeSnapshot current = new NodeSnapshot(nodeId, node.role().name(),
            node.currentTerm(), node.leaderId(), node.commitIndex(), node.lastApplied(),
            entries.size(), snapshotIndex, paused, log, stateMachine.data(),
            replicationLag, transport.blockedPeers());

        Map<String, String> labels = Map.of("node_id", nodeId);
        metrics.gauge("raft_term", labels, current.term());
        metrics.gauge("raft_role", labels, roleValue(current.role()));
        metrics.gauge("raft_commit_index", labels, current.commitIndex());
        metrics.gauge("raft_last_applied", labels, current.lastApplied());
        metrics.gauge("raft_log_entries", labels, current.logSize());
        metrics.gauge("raft_snapshot_index", labels, current.snapshotIndex());
        peerIds.forEach(follower -> metrics.gauge("raft_replication_lag_entries",
            Map.of("node_id", nodeId, "follower", follower),
            current.replicationLag().getOrDefault(follower, 0L)));

        NodeSnapshot previous = snapshot;
        if (previous != null) {
            if (current.role().equals("LEADER")
                && !previous.role().equals("LEADER")) {
                metrics.increment("raft_elections_total", labels);
                metrics.increment("raft_leader_changes_total", labels);
            }
            if (!previous.role().equals(current.role()) || previous.term() != current.term()) {
                StructuredLog.emit(nodeId, current.term(), current.role(), "role_or_term_change",
                    Map.of("previous_role", previous.role(),
                        "previous_term", previous.term()));
            }
            if (previous.commitIndex() != current.commitIndex()) {
                StructuredLog.emit(nodeId, current.term(), current.role(), "commit_advanced",
                    Map.of("commit_index", current.commitIndex()));
            }
            if (previous.snapshotIndex() != current.snapshotIndex()) {
                StructuredLog.emit(nodeId, current.term(), current.role(), "snapshot_advanced",
                    Map.of("snapshot_index", current.snapshotIndex()));
            }
        }
        snapshot = current;
    }

    private static int roleValue(String role) {
        return switch (role) {
            case "FOLLOWER" -> 0;
            case "CANDIDATE" -> 1;
            case "LEADER" -> 2;
            default -> 3;
        };
    }

    private void assertOwnerThread() {
        if (Thread.currentThread() != ownerThread) {
            throw new IllegalStateException("Raft core accessed outside its owner event loop");
        }
    }

    @Override
    public synchronized void close() {
        NodeSnapshot currentSnapshot = snapshot;
        if (currentSnapshot != null) {
            StructuredLog.emit(nodeId, currentSnapshot.term(), currentSnapshot.role(),
                "raft_host_stopping", Map.of());
        }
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
        private final ClientRequestTrace trace;
        private long index = -1;

        private PendingRead(long readId, String key, CompletableFuture<ClientResponse> response,
                            ClientRequestTrace trace) {
            this.readId = readId;
            this.key = key;
            this.response = response;
            this.trace = trace;
        }
        private long readId() { return readId; }
        private String key() { return key; }
        private CompletableFuture<ClientResponse> response() { return response; }
        private ClientRequestTrace trace() { return trace; }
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

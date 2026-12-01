package io.raftkv.transport;

import io.grpc.BindableService;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import io.raftkv.core.LogEntry;
import io.raftkv.core.MessageTypes;
import io.raftkv.core.Transport;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/** gRPC transport for Raft messages. All received messages are handed to the node owner. */
public final class GrpcRaftTransport implements Transport, AutoCloseable {
    private static final int MAX_FIELD_BYTES = 16 * 1024 * 1024;
    private static final MethodDescriptor<byte[], byte[]> DELIVER =
        MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(
                "raftkv.RaftService", "Deliver"))
            .setRequestMarshaller(new ByteArrayMarshaller())
            .setResponseMarshaller(new ByteArrayMarshaller())
            .build();

    private final Map<String, ManagedChannel> channels = new HashMap<>();
    private final Set<String> blockedPeers = ConcurrentHashMap.newKeySet();
    private final Consumer<Throwable> errorHandler;
    private final LongConsumer appendEntriesLatencyObserver;
    private final BiConsumer<String, MessageTypes.AppendEntries> appendEntriesSentObserver;
    private volatile Consumer<Received> receiver = message -> {
        throw new IllegalStateException("Raft transport receiver is not installed");
    };
    private volatile long latencyMillis;
    private volatile double packetLossPercent;

    public GrpcRaftTransport(Map<String, String> peerTargets,
                             Consumer<Throwable> errorHandler) {
        this(peerTargets, errorHandler, ignored -> { });
    }

    public GrpcRaftTransport(Map<String, String> peerTargets,
                             Consumer<Throwable> errorHandler,
                             LongConsumer appendEntriesLatencyObserver) {
        this(peerTargets, errorHandler, appendEntriesLatencyObserver, (peer, message) -> {});
    }

    public GrpcRaftTransport(Map<String, String> peerTargets,
                             Consumer<Throwable> errorHandler,
                             LongConsumer appendEntriesLatencyObserver,
                             BiConsumer<String, MessageTypes.AppendEntries>
                                 appendEntriesSentObserver) {
        this.errorHandler = Objects.requireNonNull(errorHandler);
        this.appendEntriesLatencyObserver = Objects.requireNonNull(appendEntriesLatencyObserver);
        this.appendEntriesSentObserver = Objects.requireNonNull(appendEntriesSentObserver);
        peerTargets.forEach((peer, target) -> channels.put(peer,
            ManagedChannelBuilder.forTarget(target).usePlaintext().build()));
    }

    public void setReceiver(Consumer<Received> receiver) {
        this.receiver = Objects.requireNonNull(receiver);
    }

    public void setPeerBlocked(String peer, boolean blocked) {
        if (blocked) blockedPeers.add(peer);
        else blockedPeers.remove(peer);
    }

    public Set<String> blockedPeers() {
        return Set.copyOf(blockedPeers);
    }

    public void setFaultProfile(long latencyMillis, double packetLossPercent) {
        if (latencyMillis < 0 || !Double.isFinite(packetLossPercent)
            || packetLossPercent < 0 || packetLossPercent > 100) {
            throw new IllegalArgumentException("Invalid transport fault profile");
        }
        this.latencyMillis = latencyMillis;
        this.packetLossPercent = packetLossPercent;
    }

    public BindableService raftService() {
        return () -> ServerServiceDefinition.builder("raftkv.RaftService")
            .addMethod(DELIVER, ServerCalls.asyncUnaryCall((request, observer) -> {
                try {
                    Received received = decode(request);
                    if (blockedPeers.contains(received.from())) {
                        observer.onNext(new byte[0]);
                        observer.onCompleted();
                        return;
                    }
                    receiver.accept(received);
                    observer.onNext(new byte[0]);
                    observer.onCompleted();
                } catch (IOException | RuntimeException error) {
                    observer.onError(io.grpc.Status.INVALID_ARGUMENT
                        .withDescription("Invalid Raft RPC payload")
                        .withCause(error)
                        .asRuntimeException());
                }
            }))
            .build();
    }

    @Override
    public void send(String from, String to, Object message) {
        if (ThreadLocalRandom.current().nextDouble(100) < packetLossPercent) return;
        long started = System.nanoTime();
        long delay = latencyMillis;
        Runnable send = () -> sendNow(from, to, message, started,
            message instanceof MessageTypes.AppendEntries);
        if (delay == 0) send.run();
        else CompletableFuture.delayedExecutor(delay, TimeUnit.MILLISECONDS).execute(send);
    }

    private void sendNow(String from, String to, Object message, long started,
                         boolean appendEntries) {
        if (blockedPeers.contains(to)) return;
        ManagedChannel channel = channels.get(to);
        if (channel == null) {
            errorHandler.accept(new IllegalArgumentException("No gRPC target configured for " + to));
            return;
        }
        if (message instanceof MessageTypes.AppendEntries appendEntriesMessage) {
            appendEntriesSentObserver.accept(to, appendEntriesMessage);
        }
        try {
            ClientCalls.asyncUnaryCall(channel.newCall(DELIVER,
                io.grpc.CallOptions.DEFAULT.withDeadlineAfter(1, TimeUnit.SECONDS)),
                encode(from, message), new StreamObserver<>() {
                    private final AtomicBoolean recorded = new AtomicBoolean();

                    @Override public void onNext(byte[] ignored) { }
                    @Override public void onError(Throwable error) {
                        recordLatency();
                        errorHandler.accept(error);
                    }
                    @Override public void onCompleted() { recordLatency(); }

                    private void recordLatency() {
                        if (appendEntries && recorded.compareAndSet(false, true)) {
                            appendEntriesLatencyObserver.accept(System.nanoTime() - started);
                        }
                    }
                });
        } catch (IOException | RuntimeException error) {
            if (appendEntries) {
                appendEntriesLatencyObserver.accept(System.nanoTime() - started);
            }
            errorHandler.accept(error);
        }
    }

    @Override
    public void close() {
        channels.values().forEach(ManagedChannel::shutdownNow);
        channels.values().forEach(channel -> {
            try {
                channel.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                errorHandler.accept(interrupted);
            }
        });
    }

    private static byte[] encode(String from, Object message) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            writeString(output, from);
            if (message instanceof MessageTypes.PreVote value) {
                output.writeByte(1);
                output.writeLong(value.term());
                writeString(output, value.candidateId());
                output.writeLong(value.lastLogIndex());
                output.writeLong(value.lastLogTerm());
            } else if (message instanceof MessageTypes.PreVoteReply value) {
                output.writeByte(2);
                output.writeLong(value.term());
                writeString(output, value.voterId());
                output.writeBoolean(value.voteGranted());
            } else if (message instanceof MessageTypes.RequestVote value) {
                output.writeByte(3);
                output.writeLong(value.term());
                writeString(output, value.candidateId());
                output.writeLong(value.lastLogIndex());
                output.writeLong(value.lastLogTerm());
            } else if (message instanceof MessageTypes.RequestVoteReply value) {
                output.writeByte(4);
                output.writeLong(value.term());
                writeString(output, value.voterId());
                output.writeBoolean(value.voteGranted());
            } else if (message instanceof MessageTypes.AppendEntries value) {
                output.writeByte(5);
                output.writeLong(value.term());
                writeString(output, value.leaderId());
                output.writeLong(value.prevLogIndex());
                output.writeLong(value.prevLogTerm());
                output.writeLong(value.leaderCommit());
                output.writeLong(value.readContextId());
                output.writeLong(value.requestId());
                output.writeInt(value.entries().size());
                for (LogEntry entry : value.entries()) {
                    output.writeLong(entry.term());
                    writeString(output, entry.command());
                }
            } else if (message instanceof MessageTypes.AppendEntriesReply value) {
                output.writeByte(6);
                output.writeLong(value.term());
                writeString(output, value.followerId());
                output.writeBoolean(value.success());
                output.writeLong(value.conflictTerm());
                output.writeLong(value.conflictIndex());
                output.writeLong(value.readContextId());
                output.writeLong(value.requestId());
            } else if (message instanceof MessageTypes.InstallSnapshot value) {
                output.writeByte(7);
                output.writeLong(value.term());
                writeString(output, value.leaderId());
                output.writeLong(value.snapshotIndex());
                output.writeLong(value.snapshotTerm());
                output.writeLong(value.offset());
                writeBytes(output, value.data());
                output.writeBoolean(value.done());
                output.writeLong(value.requestId());
            } else if (message instanceof MessageTypes.InstallSnapshotReply value) {
                output.writeByte(8);
                output.writeLong(value.term());
                writeString(output, value.followerId());
                output.writeBoolean(value.success());
                output.writeLong(value.nextOffset());
                output.writeLong(value.requestId());
            } else {
                throw new IllegalArgumentException("Unsupported Raft message: " + message.getClass());
            }
        }
        return bytes.toByteArray();
    }

    private static Received decode(byte[] payload) throws IOException {
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(payload))) {
            String from = readString(input);
            int type = input.readUnsignedByte();
            Object message = switch (type) {
                case 1 -> new MessageTypes.PreVote(input.readLong(), readString(input),
                    input.readLong(), input.readLong());
                case 2 -> new MessageTypes.PreVoteReply(input.readLong(), readString(input),
                    input.readBoolean());
                case 3 -> new MessageTypes.RequestVote(input.readLong(), readString(input),
                    input.readLong(), input.readLong());
                case 4 -> new MessageTypes.RequestVoteReply(input.readLong(), readString(input),
                    input.readBoolean());
                case 5 -> decodeAppendEntries(input);
                case 6 -> new MessageTypes.AppendEntriesReply(input.readLong(), readString(input),
                    input.readBoolean(), input.readLong(), input.readLong(), input.readLong(),
                    input.readLong());
                case 7 -> new MessageTypes.InstallSnapshot(input.readLong(), readString(input),
                    input.readLong(), input.readLong(), input.readLong(), readBytes(input),
                    input.readBoolean(), input.readLong());
                case 8 -> new MessageTypes.InstallSnapshotReply(input.readLong(), readString(input),
                    input.readBoolean(), input.readLong(), input.readLong());
                default -> throw new IOException("Unknown Raft message type " + type);
            };
            if (input.available() != 0) throw new IOException("Trailing Raft RPC payload bytes");
            return new Received(from, message);
        }
    }

    private static MessageTypes.AppendEntries decodeAppendEntries(DataInputStream input)
        throws IOException {
        long term = input.readLong();
        String leader = readString(input);
        long prevIndex = input.readLong();
        long prevTerm = input.readLong();
        long commit = input.readLong();
        long readContext = input.readLong();
        long requestId = input.readLong();
        int count = input.readInt();
        if (count < 0 || count > 10_000) throw new IOException("Invalid entry count " + count);
        List<LogEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            entries.add(new LogEntry(input.readLong(), readString(input)));
        }
        return new MessageTypes.AppendEntries(
            term, leader, prevIndex, prevTerm, entries, commit, readContext, requestId);
    }

    private static void writeString(DataOutputStream output, String value) throws IOException {
        writeBytes(output, value.getBytes(StandardCharsets.UTF_8));
    }

    private static String readString(DataInputStream input) throws IOException {
        return new String(readBytes(input), StandardCharsets.UTF_8);
    }

    private static void writeBytes(DataOutputStream output, byte[] value) throws IOException {
        if (value.length > MAX_FIELD_BYTES) throw new IOException("RPC field exceeds size limit");
        output.writeInt(value.length);
        output.write(value);
    }

    private static byte[] readBytes(DataInputStream input) throws IOException {
        int length = input.readInt();
        if (length < 0 || length > MAX_FIELD_BYTES) throw new IOException("Invalid RPC field length");
        byte[] value = input.readNBytes(length);
        if (value.length != length) throw new IOException("Truncated RPC field");
        return value;
    }

    public record Received(String from, Object message) {}

    private static final class ByteArrayMarshaller
        implements MethodDescriptor.Marshaller<byte[]> {
        @Override public InputStream stream(byte[] value) {
            return new ByteArrayInputStream(value);
        }

        @Override public byte[] parse(InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException error) {
                throw new IllegalStateException("Could not read gRPC message", error);
            }
        }
    }
}

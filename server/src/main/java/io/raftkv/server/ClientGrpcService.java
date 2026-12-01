package io.raftkv.server;

import io.grpc.BindableService;
import io.grpc.MethodDescriptor;
import io.grpc.ServerServiceDefinition;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;
import java.util.function.Function;

final class ClientGrpcService {
    private static final int MAX_STRING_BYTES = 16 * 1024 * 1024;
    static final MethodDescriptor<byte[], byte[]> EXECUTE =
        MethodDescriptor.<byte[], byte[]>newBuilder()
            .setType(MethodDescriptor.MethodType.UNARY)
            .setFullMethodName(MethodDescriptor.generateFullMethodName(
                "raftkv.ClientService", "Execute"))
            .setRequestMarshaller(new ByteArrayMarshaller())
            .setResponseMarshaller(new ByteArrayMarshaller())
            .build();

    private final String nodeId;
    private final BiFunction<ClientRequest, ClientRequestTrace,
        CompletableFuture<ClientResponse>> handler;

    ClientGrpcService(Function<ClientRequest, CompletableFuture<ClientResponse>> handler) {
        this("unknown", (request, trace) -> Objects.requireNonNull(handler).apply(request));
    }

    ClientGrpcService(String nodeId, BiFunction<ClientRequest, ClientRequestTrace,
        CompletableFuture<ClientResponse>> handler) {
        this.nodeId = Objects.requireNonNull(nodeId);
        this.handler = Objects.requireNonNull(handler);
    }

    BindableService bindable() {
        return () -> ServerServiceDefinition.builder("raftkv.ClientService")
            .addMethod(EXECUTE, ServerCalls.asyncUnaryCall((payload, observer) -> {
                final ClientRequest request;
                try {
                    request = decodeRequest(payload);
                } catch (IOException | RuntimeException error) {
                    observer.onError(io.grpc.Status.INVALID_ARGUMENT
                        .withDescription("Invalid client request")
                        .withCause(error)
                        .asRuntimeException());
                    return;
                }
                ClientRequestTrace trace = ClientRequestTrace.begin(nodeId, request);
                if (trace != null) trace.mark(nodeId, "client_request_received", java.util.Map.of());
                handler.apply(request, trace).whenComplete((response, error) -> {
                    if (error != null) {
                        observer.onError(io.grpc.Status.INTERNAL
                            .withDescription("Client request failed")
                            .withCause(error)
                            .asRuntimeException());
                        markReply(trace, "INTERNAL");
                        return;
                    }
                    try {
                        observer.onNext(encodeResponse(response));
                        observer.onCompleted();
                        markReply(trace, response.status().name());
                    } catch (IOException encodeError) {
                        observer.onError(io.grpc.Status.INTERNAL
                            .withDescription("Could not encode client response")
                            .withCause(encodeError)
                            .asRuntimeException());
                        markReply(trace, "INTERNAL");
                    }
                });
            }))
            .build();
    }

    private void markReply(ClientRequestTrace trace, String status) {
        if (trace != null) {
            trace.mark(nodeId, "reply_sent", java.util.Map.of("status", status));
        }
    }

    static byte[] encodeRequest(ClientRequest request) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeByte(request.operation().ordinal());
            writeNullable(output, request.key());
            writeNullable(output, request.value());
            writeNullable(output, request.expected());
            writeNullable(output, request.clientId());
            output.writeLong(request.seq());
        }
        return bytes.toByteArray();
    }

    static ClientRequest decodeRequest(byte[] payload) throws IOException {
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(payload))) {
            int operation = input.readUnsignedByte();
            if (operation >= ClientRequest.Operation.values().length) {
                throw new IOException("Unknown client operation " + operation);
            }
            ClientRequest request = new ClientRequest(ClientRequest.Operation.values()[operation],
                readNullable(input), readNullable(input), readNullable(input),
                readNullable(input), input.readLong());
            if (input.available() != 0) throw new IOException("Trailing request bytes");
            return request;
        }
    }

    static byte[] encodeResponse(ClientResponse response) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeByte(response.status().ordinal());
            writeNullable(output, response.nodeId());
            writeNullable(output, response.role());
            writeNullable(output, response.leaderId());
            writeNullable(output, response.value());
            output.writeBoolean(response.casSuccess());
            output.writeLong(response.term());
            output.writeLong(response.commitIndex());
            output.writeLong(response.lastApplied());
            output.writeLong(response.logSize());
        }
        return bytes.toByteArray();
    }

    static ClientResponse decodeResponse(byte[] payload) throws IOException {
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(payload))) {
            int status = input.readUnsignedByte();
            if (status >= ClientResponse.Status.values().length) {
                throw new IOException("Unknown client status " + status);
            }
            ClientResponse response = new ClientResponse(
                ClientResponse.Status.values()[status], readNullable(input),
                readNullable(input), readNullable(input), readNullable(input), input.readBoolean(),
                input.readLong(), input.readLong(), input.readLong(), input.readLong());
            if (input.available() != 0) throw new IOException("Trailing response bytes");
            return response;
        }
    }

    private static void writeNullable(DataOutputStream output, String value) throws IOException {
        output.writeBoolean(value != null);
        if (value != null) {
            byte[] data = value.getBytes(StandardCharsets.UTF_8);
            if (data.length > MAX_STRING_BYTES) throw new IOException("Client field too large");
            output.writeInt(data.length);
            output.write(data);
        }
    }

    private static String readNullable(DataInputStream input) throws IOException {
        if (!input.readBoolean()) return null;
        int length = input.readInt();
        if (length < 0 || length > MAX_STRING_BYTES) throw new IOException("Invalid field length");
        byte[] data = input.readNBytes(length);
        if (data.length != length) throw new IOException("Truncated client field");
        return new String(data, StandardCharsets.UTF_8);
    }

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

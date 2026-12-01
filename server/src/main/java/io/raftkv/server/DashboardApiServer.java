package io.raftkv.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.raftkv.server.ClientRequest.Operation;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import io.raftkv.server.ClientCallFailure;

final class DashboardApiServer implements AutoCloseable {
    private static final String JSON_CONTENT_TYPE = "application/json; charset=utf-8";
    private final String nodeId;
    private final RaftNodeManager manager;
    private final RaftMetrics metrics;
    private final ObjectMapper json = new ObjectMapper();
    private final RaftKvClient client;
    private final AtomicLong dashboardSequence = new AtomicLong();
    private final ScheduledExecutorService publisher =
        Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "raft-dashboard-events");
            thread.setDaemon(true);
            return thread;
        });
    private final HttpServer http;
    private final WebSocketServer events;
    private final java.util.concurrent.ExecutorService httpExecutor =
        Executors.newFixedThreadPool(4, runnable -> {
            Thread thread = new Thread(runnable, "raft-dashboard-http");
            thread.setDaemon(true);
            return thread;
        });

    DashboardApiServer(String nodeId, Map<String, String> peers, RaftNodeManager manager,
                       RaftMetrics metrics, int raftPort, int httpPort, int eventsPort)
        throws IOException {
        this.nodeId = nodeId;
        this.manager = manager;
        this.metrics = metrics;
        Map<String, String> targets = new LinkedHashMap<>(peers);
        targets.put(nodeId, "127.0.0.1:" + raftPort);
        client = new RaftKvClient(targets, Duration.ofSeconds(2), 5);
        http = HttpServer.create(new InetSocketAddress(httpPort), 0);
        http.setExecutor(httpExecutor);
        http.createContext("/metrics", guarded(this::handleMetrics));
        http.createContext("/api/status", guarded(this::handleStatus));
        http.createContext("/api/kv", guarded(this::handleKeyValue));
        http.createContext("/api/admin/", guarded(this::handleAdmin));
        events = new WebSocketServer(new InetSocketAddress(eventsPort)) {
            @Override
            public void onOpen(WebSocket connection, ClientHandshake handshake) {
                if (!"/events".equals(connection.getResourceDescriptor())) {
                    connection.close(1008, "Use /events");
                    return;
                }
                DashboardApiServer.this.publish(connection);
            }

            @Override public void onClose(WebSocket connection, int code, String reason,
                                          boolean remote) { }
            @Override public void onMessage(WebSocket connection, String message) { }

            @Override
            public void onError(WebSocket connection, Exception error) {
                StructuredLog.emit(nodeId, currentTerm(), currentRole(), "events_socket_error",
                    Map.of("error", error.toString()));
            }

            @Override
            public void onStart() {
                StructuredLog.emit(nodeId, currentTerm(), currentRole(), "events_socket_started",
                    Map.of("port", eventsPort));
            }
        };
    }

    void start() {
        http.start();
        events.start();
        publisher.scheduleAtFixedRate(this::publish, 0, 250, TimeUnit.MILLISECONDS);
    }

    private void handleMetrics(HttpExchange exchange) throws IOException {
        if (preflight(exchange)) return;
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "GET required"));
            return;
        }
        byte[] body = metrics.render().getBytes(StandardCharsets.UTF_8);
        cors(exchange);
        exchange.getResponseHeaders().set("Content-Type",
            "text/plain; version=0.0.4; charset=utf-8");
        exchange.sendResponseHeaders(200, body.length);
        try (var output = exchange.getResponseBody()) {
            output.write(body);
        }
    }

    private void handleStatus(HttpExchange exchange) throws IOException {
        if (preflight(exchange)) return;
        if (!"GET".equals(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "GET required"));
            return;
        }
        ObjectNode response = json.valueToTree(manager.snapshot());
        response.put("status", "DOWN".equals(manager.snapshot().role()) ? "DOWN" : "UP");
        response.put("adminEnabled", manager.adminEnabled());
        response.put("timestamp", Instant.now().toString());
        sendJson(exchange, 200, response);
    }

    private void handleKeyValue(HttpExchange exchange) throws IOException {
        if (preflight(exchange)) return;
        if ("GET".equals(exchange.getRequestMethod())) {
            try {
                String key = queryParameter(exchange, "key");
                if (key == null) {
                    sendJson(exchange, 200, Map.of("values", manager.snapshot().values()));
                    return;
                }
                long started = System.nanoTime();
                ClientResponse response = client.get(key);
                sendClientResponse(exchange, response, started);
            } catch (ClientCallFailure error) {
                sendClientFailure(exchange, error);
            }
            return;
        }
        if (!"POST".equals(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "GET or POST required"));
            return;
        }
        JsonNode body = readJson(exchange);
        Operation operation = Operation.valueOf(requiredText(body, "op").toUpperCase());
        if (operation == Operation.STATUS) {
            throw new IllegalArgumentException("STATUS is not a KV operation");
        }
        String clientId = body.path("clientId").asText("dashboard-" + nodeId);
        long sequence = body.hasNonNull("seq")
            ? body.get("seq").asLong() : dashboardSequence.incrementAndGet();
        ClientRequest request = new ClientRequest(operation,
            requiredText(body, "key"), optionalText(body, "value"),
            optionalText(body, "expected"), clientId, sequence);
        long started = System.nanoTime();
        try {
            ClientResponse response = client.execute(request);
            sendClientResponse(exchange, response, started);
        } catch (ClientCallFailure error) {
            sendClientFailure(exchange, error);
        }
    }

    private void handleAdmin(HttpExchange exchange) throws IOException {
        if (preflight(exchange)) return;
        if (!manager.adminEnabled()) {
            sendJson(exchange, 403, Map.of("error", "Admin controls require --enable-admin"));
            return;
        }
        if (!"POST".equals(exchange.getRequestMethod())) {
            sendJson(exchange, 405, Map.of("error", "POST required"));
            return;
        }
        String action = exchange.getRequestURI().getPath()
            .substring("/api/admin/".length());
        byte[] requestBody = exchange.getRequestBody().readAllBytes();
        JsonNode body = requestBody.length == 0
            ? json.createObjectNode() : json.readTree(requestBody);
        switch (action) {
            case "kill" -> manager.stopNode();
            case "restart" -> manager.startNode();
            case "pause" -> manager.pauseNode(true);
            case "resume" -> manager.pauseNode(false);
            case "partition" -> manager.blockPeer(requiredText(body, "peer"), true);
            case "heal" -> manager.blockPeer(requiredText(body, "peer"), false);
            case "faults" -> manager.setTransportFaults(
                body.path("latencyMillis").asLong(0),
                body.path("packetLossPercent").asDouble(0));
            case "clear-faults" -> manager.setTransportFaults(0, 0);
            default -> throw new IllegalArgumentException("Unknown admin action: " + action);
        }
        sendJson(exchange, 200, Map.of("status", "OK", "action", action));
    }

    private JsonNode readJson(HttpExchange exchange) throws IOException {
        return json.readTree(exchange.getRequestBody());
    }

    private static String requiredText(JsonNode body, String name) {
        JsonNode value = body.get(name);
        if (value == null || !value.isTextual() || value.asText().isBlank()) {
            throw new IllegalArgumentException("Missing non-empty field: " + name);
        }
        return value.asText();
    }

    private static String optionalText(JsonNode body, String name) {
        JsonNode value = body.get(name);
        return value == null || value.isNull() ? null : value.asText();
    }

    private void sendClientResponse(HttpExchange exchange, ClientResponse response,
                                    long started) throws IOException {
        Map<String, Object> output = new LinkedHashMap<>();
        output.put("status", response.status().name());
        output.put("nodeId", response.nodeId());
        output.put("role", response.role());
        output.put("leaderId", response.leaderId());
        output.put("value", response.value());
        output.put("casSuccess", response.casSuccess());
        output.put("term", response.term());
        output.put("commitIndex", response.commitIndex());
        output.put("lastApplied", response.lastApplied());
        output.put("latencyMillis", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
        int status = response.status() == ClientResponse.Status.OK ? 200 : 503;
        sendJson(exchange, status, output);
    }

    private void sendClientFailure(HttpExchange exchange, ClientCallFailure error)
        throws IOException {
        sendJson(exchange, 503, Map.of(
            "status", error.category().name(),
            "outcomeUnknown", error.outcomeUnknown(),
            "error", error.getMessage()));
    }

    private HttpHandler guarded(HttpHandler handler) {
        return exchange -> {
            try {
                handler.handle(exchange);
            } catch (IllegalArgumentException error) {
                sendJson(exchange, 400, Map.of("error", error.getMessage()));
            } catch (IllegalStateException error) {
                sendJson(exchange, 503, Map.of("error", error.getMessage()));
            } catch (IOException error) {
                StructuredLog.emit(nodeId, currentTerm(), currentRole(), "http_io_error",
                    Map.of("error", error.toString()));
                throw error;
            }
        };
    }

    private boolean preflight(HttpExchange exchange) throws IOException {
        cors(exchange);
        if (!"OPTIONS".equals(exchange.getRequestMethod())) return false;
        exchange.getResponseHeaders().set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
        exchange.getResponseHeaders().set("Access-Control-Allow-Headers", "Content-Type");
        exchange.sendResponseHeaders(204, -1);
        exchange.close();
        return true;
    }

    private void sendJson(HttpExchange exchange, int status, Object value) throws IOException {
        cors(exchange);
        byte[] body = json.writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", JSON_CONTENT_TYPE);
        exchange.sendResponseHeaders(status, body.length);
        try (var output = exchange.getResponseBody()) {
            output.write(body);
        }
    }

    private static void cors(HttpExchange exchange) {
        exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
        exchange.getResponseHeaders().set("Vary", "Origin");
    }

    private static String queryParameter(HttpExchange exchange, String name) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query == null) return null;
        for (String part : query.split("&")) {
            String[] fields = part.split("=", 2);
            if (fields[0].equals(name)) {
                return URLDecoder.decode(fields.length == 1 ? "" : fields[1],
                    StandardCharsets.UTF_8);
            }
        }
        return null;
    }

    private void publish() {
        if (events.getConnections().isEmpty()) return;
        try {
            events.broadcast(json.writeValueAsString(eventPayload()));
        } catch (IOException error) {
            StructuredLog.emit(nodeId, currentTerm(), currentRole(), "events_publish_error",
                Map.of("error", error.toString()));
        }
    }

    private void publish(WebSocket connection) {
        try {
            connection.send(json.writeValueAsString(eventPayload()));
        } catch (IOException error) {
            StructuredLog.emit(nodeId, currentTerm(), currentRole(), "events_publish_error",
                Map.of("error", error.toString()));
        }
    }

    private Object eventPayload() {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("event", "status_snapshot");
        event.put("timestamp", Instant.now().toString());
        event.put("adminEnabled", manager.adminEnabled());
        NodeSnapshot snapshot = manager.snapshot();
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("nodeId", snapshot.nodeId());
        node.put("role", snapshot.role());
        node.put("term", snapshot.term());
        node.put("leaderId", snapshot.leaderId());
        node.put("commitIndex", snapshot.commitIndex());
        node.put("lastApplied", snapshot.lastApplied());
        node.put("logSize", snapshot.logSize());
        node.put("snapshotIndex", snapshot.snapshotIndex());
        node.put("paused", snapshot.paused());
        node.put("replicationLag", snapshot.replicationLag());
        node.put("blockedPeers", snapshot.blockedPeers());
        event.put("node", node);
        return event;
    }

    private long currentTerm() {
        return manager.snapshot().term();
    }

    private String currentRole() {
        return manager.snapshot().role();
    }

    @Override
    public void close() {
        publisher.shutdownNow();
        http.stop(0);
        httpExecutor.shutdownNow();
        try {
            events.stop(1000);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        client.close();
    }
}

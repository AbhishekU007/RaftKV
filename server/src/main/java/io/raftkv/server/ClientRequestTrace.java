package io.raftkv.server;

import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

final class ClientRequestTrace {
    private static final String TRACE_KEY_PROPERTY = "raftkv.traceClientKey";
    private static final AtomicLong NEXT_ID = new AtomicLong();

    private final String id;
    private final long startedNanos;
    private final Set<String> once = ConcurrentHashMap.newKeySet();

    private ClientRequestTrace(String id) {
        this.id = id;
        this.startedNanos = System.nanoTime();
    }

    static ClientRequestTrace begin(String nodeId, ClientRequest request) {
        String traceKey = System.getProperty(TRACE_KEY_PROPERTY, "");
        if (traceKey.isEmpty() || !traceKey.equals(request.key())) return null;
        return new ClientRequestTrace(nodeId + "-" + request.operation() + "-"
            + NEXT_ID.incrementAndGet());
    }

    void mark(String nodeId, String stage, Map<String, ?> details) {
        Map<String, Object> fields = new TreeMap<>();
        fields.put("trace_id", id);
        fields.put("stage", stage);
        fields.put("elapsed_nanos", System.nanoTime() - startedNanos);
        fields.putAll(details);
        StructuredLog.emit(nodeId, 0, "TRACE", "client_request_stage", fields);
    }

    void markOnce(String nodeId, String stage, String key, Map<String, ?> details) {
        if (once.add(stage + ":" + key)) mark(nodeId, stage, details);
    }
}

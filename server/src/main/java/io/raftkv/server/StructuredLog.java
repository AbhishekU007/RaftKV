package io.raftkv.server;

import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;

final class StructuredLog {
    private StructuredLog() {}

    static String json(String node, long term, String role, String event,
                       Map<String, ?> fields) {
        StringBuilder json = new StringBuilder(160).append('{');
        append(json, "timestamp", Instant.now().toString());
        append(json, "node", node);
        append(json, "term", term);
        append(json, "role", role);
        append(json, "event", event);
        new TreeMap<>(fields).forEach((key, value) -> append(json, key, value));
        if (json.charAt(json.length() - 1) == ',') json.setLength(json.length() - 1);
        return json.append('}').toString();
    }

    static void emit(String node, long term, String role, String event,
                     Map<String, ?> fields) {
        System.out.println(json(node, term, role, event, fields));
    }

    private static void append(StringBuilder json, String key, Object value) {
        json.append('"').append(escape(key)).append("\":");
        if (value == null) {
            json.append("null");
        } else if (value instanceof Number || value instanceof Boolean) {
            json.append(value);
        } else {
            json.append('"').append(escape(value.toString())).append('"');
        }
        json.append(',');
    }

    private static String escape(String value) {
        StringBuilder escaped = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char character = value.charAt(i);
            switch (character) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> {
                    if (character < 0x20) {
                        escaped.append(String.format("\\u%04x", (int) character));
                    } else {
                        escaped.append(character);
                    }
                }
            }
        }
        return escaped.toString();
    }
}

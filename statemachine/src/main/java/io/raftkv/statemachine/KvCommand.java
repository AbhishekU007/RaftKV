package io.raftkv.statemachine;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** An immutable KV command encoded once and replicated through a Raft log entry. */
public record KvCommand(
    Op op, String key, String expected, String value, String clientId, long seq) {
    public enum Op { PUT, GET, DELETE, CAS }

    public static KvCommand put(String clientId, long seq, String key, String value) {
        return new KvCommand(Op.PUT, key, null, value, clientId, seq);
    }

    public static KvCommand get(String key) {
        return new KvCommand(Op.GET, key, null, null, "", 0);
    }

    public static KvCommand delete(String clientId, long seq, String key) {
        return new KvCommand(Op.DELETE, key, null, null, clientId, seq);
    }

    public static KvCommand cas(String clientId, long seq, String key,
                                 String expected, String value) {
        return new KvCommand(Op.CAS, key, expected, value, clientId, seq);
    }

    public String encode() {
        return op.name() + "|" + enc(clientId) + "|" + seq + "|" + enc(key) + "|"
            + enc(expected) + "|" + enc(value);
    }

    public static KvCommand decode(String text) {
        String[] fields = text.split("\\|", -1);
        if (fields.length != 6) throw new IllegalArgumentException("Invalid KV command");
        return new KvCommand(
            Op.valueOf(fields[0]),
            dec(fields[3]),
            dec(fields[4]),
            dec(fields[5]),
            dec(fields[1]),
            Long.parseLong(fields[2]));
    }

    private static String enc(String value) {
        return value == null ? "" : Base64.getUrlEncoder().encodeToString(
            value.getBytes(StandardCharsets.UTF_8));
    }

    private static String dec(String value) {
        return value.isEmpty() ? null : new String(
            Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }
}

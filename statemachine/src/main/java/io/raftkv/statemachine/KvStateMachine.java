package io.raftkv.statemachine;

import io.raftkv.core.LogEntry;
import io.raftkv.core.SnapshotStateMachine;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Base64;

/** Replicated KV state machine with a dedupe table included in snapshot state. */
public final class KvStateMachine implements SnapshotStateMachine {
    public record DedupeEntry(long seq, String result) {}
    public record CasResult(boolean success, String value) {}

    private final Map<String, String> data = new LinkedHashMap<>();
    private final Map<String, DedupeEntry> dedupe = new LinkedHashMap<>();
    private final boolean dedupeEnabled;

    public KvStateMachine() {
        this(true);
    }

    public KvStateMachine(boolean dedupeEnabled) {
        this.dedupeEnabled = dedupeEnabled;
    }

    @Override
    public void apply(LogEntry entry) {
        applyAndReturn(entry);
    }

    public String applyAndReturn(LogEntry entry) {
        if ("NOOP".equals(entry.command())) return null;
        KvCommand command = KvCommand.decode(entry.command());
        if (dedupeEnabled && command.clientId() != null && !command.clientId().isEmpty()) {
            DedupeEntry previous = dedupe.get(command.clientId());
            if (previous != null && previous.seq() >= command.seq()) return previous.result();
        }

        String result = "";
        switch (command.op()) {
            case PUT -> {
                data.put(command.key(), command.value());
                result = "OK";
            }
            case DELETE -> {
                data.remove(command.key());
                result = "OK";
            }
            case CAS -> {
                String current = data.get(command.key());
                boolean success = Objects.equals(current, command.expected());
                if (success) data.put(command.key(), command.value());
                result = success ? "OK:" + command.value() : "FAIL:" + current;
            }
            case GET -> result = data.getOrDefault(command.key(), "");
        }
        if (dedupeEnabled && command.clientId() != null && !command.clientId().isEmpty()) {
            dedupe.put(command.clientId(), new DedupeEntry(command.seq(), result));
        }
        return result;
    }

    public String get(String key) { return data.get(key); }
    public String dedupeResult(String clientId, long seq) {
        if (!dedupeEnabled) return null;
        DedupeEntry entry = dedupe.get(clientId);
        return entry != null && entry.seq() == seq ? entry.result() : null;
    }
    public Map<String, String> data() { return Map.copyOf(data); }
    public Map<String, DedupeEntry> dedupe() { return Map.copyOf(dedupe); }

    public void restore(String snapshot) {
        data.clear();
        dedupe.clear();
        if (snapshot == null || snapshot.isBlank()) return;
        for (String line : snapshot.split("\n")) {
            if (line.startsWith("D|")) {
                String[] fields = line.split("\\|", 4);
                dedupe.put(decode(fields[1]), new DedupeEntry(
                    Long.parseLong(fields[2]), decode(fields[3])));
            } else if (line.startsWith("K|")) {
                String[] fields = line.split("\\|", 3);
                data.put(decode(fields[1]), decode(fields[2]));
            }
        }
    }

    public String snapshot() {
        StringBuilder output = new StringBuilder();
        for (var entry : data.entrySet()) {
            output.append("K|").append(encode(entry.getKey())).append('|')
                .append(encode(entry.getValue())).append('\n');
        }
        for (var entry : dedupe.entrySet()) {
            output.append("D|").append(encode(entry.getKey())).append('|')
                .append(entry.getValue().seq()).append('|')
                .append(encode(entry.getValue().result())).append('\n');
        }
        return output.toString();
    }

    @Override
    public byte[] snapshotBytes() {
        return snapshot().getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
        restore(new String(snapshot, StandardCharsets.UTF_8));
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding()
            .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decode(String value) {
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }
}

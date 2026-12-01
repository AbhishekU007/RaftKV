package io.raftkv.server;

import java.util.List;
import java.util.Map;
import java.util.Set;

public record NodeSnapshot(
    String nodeId,
    String role,
    long term,
    String leaderId,
    long commitIndex,
    long lastApplied,
    long logSize,
    long snapshotIndex,
    boolean paused,
    List<LogItem> log,
    Map<String, String> values,
    Map<String, Long> replicationLag,
    Set<String> blockedPeers) {

    public NodeSnapshot {
        log = List.copyOf(log);
        values = Map.copyOf(values);
        replicationLag = Map.copyOf(replicationLag);
        blockedPeers = Set.copyOf(blockedPeers);
    }

    public record LogItem(long index, long term, String command,
                          boolean committed, boolean applied) {}
}

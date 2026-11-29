package io.raftkv.core;

import java.util.List;

/** The persistence boundary for durable Raft metadata and log entries. */
public interface Storage {
    long term();
    String votedFor();
    void persistTermAndVote(long term, String votedFor);
    List<LogEntry> log();

    default Snapshot snapshot() {
        return new Snapshot(0, 0, new byte[0]);
    }

    default long lastLogIndex() {
        return snapshot().lastIncludedIndex() + log().size();
    }

    default long termAt(long index) {
        Snapshot boundary = snapshot();
        if (index == boundary.lastIncludedIndex()) return boundary.lastIncludedTerm();
        long offset = index - boundary.lastIncludedIndex() - 1;
        if (offset < 0 || offset >= log().size()) return -1;
        return log().get((int) offset).term();
    }

    default void appendLog(List<LogEntry> entries) {
        if (entries.isEmpty()) return;
        List<LogEntry> updated = new java.util.ArrayList<>(log());
        updated.addAll(entries);
        replaceLog(updated);
    }

    default void truncateSuffix(long firstRemovedIndex) {
        long first = snapshot().lastIncludedIndex() + 1;
        int keep = (int) (firstRemovedIndex - first);
        List<LogEntry> updated = new java.util.ArrayList<>(log());
        if (keep >= 0 && keep < updated.size()) {
            updated.subList(keep, updated.size()).clear();
            replaceLog(updated);
        }
    }

    void replaceLog(List<LogEntry> entries);

    default void compact(Snapshot snapshot) {
        throw new UnsupportedOperationException("Storage does not support snapshots");
    }

    default void installSnapshot(Snapshot snapshot) {
        throw new UnsupportedOperationException("Storage does not support snapshot installation");
    }
}

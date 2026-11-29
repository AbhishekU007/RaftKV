package io.raftkv.sim;

import io.raftkv.core.LogEntry;
import io.raftkv.core.Snapshot;
import io.raftkv.core.Storage;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Durable in-memory WAL model retained when a simulated node is reconstructed. */
public final class InMemoryStorage implements Storage {
    public record DurableState(long term, String votedFor, Snapshot snapshot,
                               long logStartIndex, List<LogEntry> log) {}

    private long term;
    private String votedFor;
    private final List<LogEntry> log = new ArrayList<>();
    private Snapshot snapshot = new Snapshot(0, 0, new byte[0]);
    private long logStartIndex = 1;
    private long logTruncations;
    private long version;
    private int unsyncedTailEntries;
    private boolean crashAfterSnapshotDurable;
    private boolean snapshotCrashInjected;
    private long snapshotsTaken;
    private long snapshotsInstalled;

    @Override public long term() { return term; }
    @Override public String votedFor() { return votedFor; }
    @Override public Snapshot snapshot() { return snapshot; }
    @Override public long lastLogIndex() { return logStartIndex + log.size() - 1; }
    @Override public long termAt(long index) {
        if (index == snapshot.lastIncludedIndex()) return snapshot.lastIncludedTerm();
        long offset = index - logStartIndex;
        if (offset < 0 || offset >= log.size()) return -1;
        return log.get((int) offset).term();
    }
    @Override public void persistTermAndVote(long term, String votedFor) {
        if (this.term != term || !Objects.equals(this.votedFor, votedFor)) version++;
        this.term = term;
        this.votedFor = votedFor;
    }
    @Override public List<LogEntry> log() { return List.copyOf(log); }
    @Override public void replaceLog(List<LogEntry> entries) {
        int firstDifference = 0;
        while (firstDifference < log.size() && firstDifference < entries.size()
            && Objects.equals(log.get(firstDifference), entries.get(firstDifference))) {
            firstDifference++;
        }
        if (firstDifference < log.size()) truncateSuffix(snapshot.lastIncludedIndex()
            + firstDifference + 1);
        if (firstDifference < entries.size()) {
            appendLog(entries.subList(firstDifference, entries.size()));
        }
    }

    @Override public void appendLog(List<LogEntry> entries) {
        if (entries.isEmpty()) return;
        log.addAll(entries);
        version++;
    }

    @Override public void truncateSuffix(long firstRemovedIndex) {
        int keep = (int) (firstRemovedIndex - snapshot.lastIncludedIndex() - 1);
        if (keep < 0) throw new IllegalArgumentException("Cannot truncate snapshot entries");
        if (keep < log.size()) {
            log.subList(keep, log.size()).clear();
            logTruncations++;
            version++;
        }
    }

    @Override public void compact(Snapshot replacement) {
        if (replacement.lastIncludedIndex() < snapshot.lastIncludedIndex()
            || replacement.lastIncludedIndex() > lastLogIndex()
            || termAt(replacement.lastIncludedIndex()) != replacement.lastIncludedTerm()) {
            throw new IllegalArgumentException("Snapshot boundary is not present in the log");
        }
        installSnapshot(replacement, false);
    }

    @Override public void installSnapshot(Snapshot replacement) {
        installSnapshot(replacement, true);
    }

    private void installSnapshot(Snapshot replacement, boolean transferred) {
        if (replacement.lastIncludedIndex() <= snapshot.lastIncludedIndex()) return;
        boolean keepSuffix = replacement.lastIncludedIndex() <= lastLogIndex()
            && rawTermAt(replacement.lastIncludedIndex()) == replacement.lastIncludedTerm();
        snapshot = replacement;
        version++;
        if (transferred) snapshotsInstalled++;
        else snapshotsTaken++;
        if (!transferred && crashAfterSnapshotDurable) {
            crashAfterSnapshotDurable = false;
            snapshotCrashInjected = true;
            throw new IllegalStateException("simulated crash after snapshot durability");
        }
        discardCompactedPrefix(replacement, keepSuffix);
    }

    public void recover() {
        if (unsyncedTailEntries > 0) {
            log.subList(log.size() - unsyncedTailEntries, log.size()).clear();
            unsyncedTailEntries = 0;
            version++;
        }
        long boundary = snapshot.lastIncludedIndex();
        if (boundary == 0 || logStartIndex == boundary + 1) return;
        boolean keepSuffix = boundary <= lastLogIndex()
            && rawTermAt(boundary) == snapshot.lastIncludedTerm();
        discardCompactedPrefix(snapshot, keepSuffix);
    }

    private long rawTermAt(long index) {
        long offset = index - logStartIndex;
        if (offset < 0 || offset >= log.size()) return -1;
        return log.get((int) offset).term();
    }

    private void discardCompactedPrefix(Snapshot replacement, boolean keepSuffix) {
        int prefix = (int) (replacement.lastIncludedIndex() - logStartIndex + 1);
        if (!keepSuffix) {
            log.clear();
        } else if (prefix >= 0 && prefix <= log.size()) {
            log.subList(0, prefix).clear();
        } else {
            throw new IllegalStateException("Snapshot index is inconsistent with retained log");
        }
        logStartIndex = replacement.lastIncludedIndex() + 1;
        snapshot = replacement;
        version++;
    }

    public void armCrashAfterSnapshotDurable() {
        crashAfterSnapshotDurable = true;
    }

    public boolean consumeSnapshotCrashInjected() {
        boolean injected = snapshotCrashInjected;
        snapshotCrashInjected = false;
        return injected;
    }

    public void disarmSnapshotCrash() {
        crashAfterSnapshotDurable = false;
    }

    public DurableState durableState() {
        int durableSize = log.size() - unsyncedTailEntries;
        return new DurableState(term, votedFor, snapshot, logStartIndex,
            List.copyOf(log.subList(0, durableSize)));
    }

    void appendLogWithoutFsyncForMutationTest(LogEntry entry) {
        log.add(entry);
        unsyncedTailEntries++;
        version++;
    }

    public long logTruncations() {
        return logTruncations;
    }

    public long snapshotsTaken() {
        return snapshotsTaken;
    }

    public long snapshotsInstalled() {
        return snapshotsInstalled;
    }

    public long compactedThroughIndex() {
        return logStartIndex - 1;
    }

    void truncatePrefixBeforeSnapshotForMutationTest(long throughIndex) {
        if (throughIndex < logStartIndex - 1 || throughIndex > lastLogIndex()) {
            throw new IllegalArgumentException("Invalid mutation boundary");
        }
        int remove = (int) (throughIndex - logStartIndex + 1);
        log.subList(0, remove).clear();
        logStartIndex = throughIndex + 1;
        version++;
    }

    public long version() {
        return version;
    }
}

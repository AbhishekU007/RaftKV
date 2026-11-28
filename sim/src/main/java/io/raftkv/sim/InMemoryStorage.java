package io.raftkv.sim;

import io.raftkv.core.LogEntry;
import io.raftkv.core.Storage;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Durable in-memory WAL model retained when a simulated node is reconstructed. */
public final class InMemoryStorage implements Storage {
    public record DurableState(long term, String votedFor, List<LogEntry> log) {}

    private long term;
    private String votedFor;
    private final List<LogEntry> log = new ArrayList<>();
    private long logTruncations;
    private long version;

    @Override public long term() { return term; }
    @Override public String votedFor() { return votedFor; }
    @Override public void persistTermAndVote(long term, String votedFor) {
        if (this.term != term || !Objects.equals(this.votedFor, votedFor)) version++;
        this.term = term;
        this.votedFor = votedFor;
    }
    @Override public List<LogEntry> log() { return List.copyOf(log); }
    @Override public void replaceLog(List<LogEntry> entries) {
        int sharedLength = Math.min(log.size(), entries.size());
        int firstDifference = 0;
        while (firstDifference < sharedLength
            && Objects.equals(log.get(firstDifference), entries.get(firstDifference))) {
            firstDifference++;
        }
        if (firstDifference < log.size()) logTruncations++;
        if (firstDifference < log.size() || entries.size() != log.size()) version++;
        log.clear();
        log.addAll(entries);
    }

    public DurableState durableState() {
        return new DurableState(term, votedFor, log());
    }

    public long logTruncations() {
        return logTruncations;
    }

    public long version() {
        return version;
    }
}

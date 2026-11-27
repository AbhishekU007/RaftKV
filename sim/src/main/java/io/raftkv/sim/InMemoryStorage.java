package io.raftkv.sim;

import io.raftkv.core.LogEntry;
import io.raftkv.core.Storage;

import java.util.ArrayList;
import java.util.List;

/** Volatile modeled disk used before crash/restart behavior is supplied. */
public final class InMemoryStorage implements Storage {
    private long term;
    private String votedFor;
    private final List<LogEntry> log = new ArrayList<>();

    @Override public long term() { return term; }
    @Override public String votedFor() { return votedFor; }
    @Override public void persistTermAndVote(long term, String votedFor) {
        this.term = term;
        this.votedFor = votedFor;
    }
    @Override public List<LogEntry> log() { return List.copyOf(log); }
    @Override public void replaceLog(List<LogEntry> entries) {
        log.clear();
        log.addAll(entries);
    }
}

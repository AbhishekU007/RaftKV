package io.raftkv.core;

import java.util.List;

/** The persistence boundary for durable Raft metadata and log entries. */
public interface Storage {
    long term();
    String votedFor();
    void persistTermAndVote(long term, String votedFor);
    List<LogEntry> log();
    void replaceLog(List<LogEntry> entries);
}

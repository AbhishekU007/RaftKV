package io.raftkv.core;

import java.util.List;

public final class MessageTypes {
    private MessageTypes() {}

    public record RequestVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) {}
    public record RequestVoteReply(long term, String voterId, boolean voteGranted) {}
    public record PreVote(long term, String candidateId, long lastLogIndex, long lastLogTerm) {}
    public record PreVoteReply(long term, String voterId, boolean voteGranted) {}
    public record AppendEntries(
        long term, String leaderId, long prevLogIndex, long prevLogTerm,
        List<LogEntry> entries, long leaderCommit, long readContextId) {
        public AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm,
                             List<LogEntry> entries, long leaderCommit) {
            this(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit, 0);
        }
    }
    public record AppendEntriesReply(
        long term, String followerId, boolean success,
        long conflictTerm, long conflictIndex, long readContextId) {
        public AppendEntriesReply(long term, String followerId, boolean success,
                                  long conflictTerm, long conflictIndex) {
            this(term, followerId, success, conflictTerm, conflictIndex, 0);
        }
    }
    public record InstallSnapshot(
        long term, String leaderId, long snapshotIndex, long snapshotTerm, byte[] data, boolean done) {}
    public record InstallSnapshotReply(long term, String followerId, boolean success) {}
}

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
        List<LogEntry> entries, long leaderCommit, long readContextId, long requestId) {
        public AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm,
                             List<LogEntry> entries, long leaderCommit, long readContextId) {
            this(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit,
                readContextId, 0);
        }

        public AppendEntries(long term, String leaderId, long prevLogIndex, long prevLogTerm,
                             List<LogEntry> entries, long leaderCommit) {
            this(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit, 0, 0);
        }
    }
    public record AppendEntriesReply(
        long term, String followerId, boolean success,
        long conflictTerm, long conflictIndex, long readContextId, long requestId) {
        public AppendEntriesReply(long term, String followerId, boolean success,
                                  long conflictTerm, long conflictIndex, long readContextId) {
            this(term, followerId, success, conflictTerm, conflictIndex, readContextId, 0);
        }

        public AppendEntriesReply(long term, String followerId, boolean success,
                                  long conflictTerm, long conflictIndex) {
            this(term, followerId, success, conflictTerm, conflictIndex, 0, 0);
        }
    }
    public record InstallSnapshot(
        long term, String leaderId, long snapshotIndex, long snapshotTerm,
        long offset, byte[] data, boolean done, long requestId) {
        public InstallSnapshot {
            data = data.clone();
        }

        @Override public byte[] data() { return data.clone(); }

        public InstallSnapshot(long term, String leaderId, long snapshotIndex,
                               long snapshotTerm, byte[] data, boolean done) {
            this(term, leaderId, snapshotIndex, snapshotTerm, 0, data, done, 0);
        }
    }
    public record InstallSnapshotReply(
        long term, String followerId, boolean success, long nextOffset, long requestId) {
        public InstallSnapshotReply(long term, String followerId, boolean success) {
            this(term, followerId, success, 0, 0);
        }
    }
}

package io.raftkv.core;

@FunctionalInterface
public interface VoteGrantPolicy {
    boolean mayGrant(String previouslyVotedFor, String candidateId);

    static VoteGrantPolicy oneVotePerTerm() {
        return (previouslyVotedFor, candidateId) ->
            previouslyVotedFor == null || previouslyVotedFor.isBlank()
                || previouslyVotedFor.equals(candidateId);
    }
}

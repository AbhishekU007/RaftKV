package io.raftkv.core;

@FunctionalInterface
public interface LogFreshnessPolicy {
    boolean candidateIsUpToDate(long candidateLastLogTerm, long candidateLastLogIndex,
                                long localLastLogTerm, long localLastLogIndex);
}

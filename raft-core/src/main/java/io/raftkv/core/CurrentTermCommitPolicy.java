package io.raftkv.core;

@FunctionalInterface
public interface CurrentTermCommitPolicy {
    boolean mayCommit(long entryTerm, long currentTerm);

    static CurrentTermCommitPolicy currentTermOnly() {
        return (entryTerm, currentTerm) -> entryTerm == currentTerm;
    }
}

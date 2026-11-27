package io.raftkv.core;

/** Applies committed, replicated commands. */
public interface StateMachine {
    void apply(LogEntry entry);
}

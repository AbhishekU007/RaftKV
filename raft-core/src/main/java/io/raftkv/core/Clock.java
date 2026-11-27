package io.raftkv.core;

import java.time.Duration;

/** Provides time without making the Raft state machine depend on wall-clock I/O. */
public interface Clock {
    /** Returns the current logical time. */
    long millis();

    /** Runs an action once after the requested logical delay. */
    void schedule(Duration delay, Runnable action);
}

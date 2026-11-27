package io.raftkv.core;

import java.time.Duration;

/** An injected timer used for elections and leader heartbeats. */
public interface TimerService {
    void schedule(Duration delay, Runnable action);
    void cancel();
}

package io.raftkv.sim;

import io.raftkv.core.Clock;

import java.time.Duration;

/** A clock advanced only by the simulation harness. */
public final class SimulatedClock implements Clock {
    private long millis;

    @Override
    public long millis() {
        return millis;
    }

    @Override
    public void schedule(Duration delay, Runnable action) {
    }

    public void advance(long amount) {
        millis += amount;
    }
}

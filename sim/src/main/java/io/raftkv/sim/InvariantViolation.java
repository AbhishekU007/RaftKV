package io.raftkv.sim;

/** Raised when a Raft invariant fails at a delivered event or tick. */
public final class InvariantViolation extends IllegalStateException {
    public InvariantViolation(String invariant, String detail) {
        super(invariant + " violation: " + detail);
    }
}

package io.raftkv.sim;

/** Raised when a Raft invariant fails at a delivered event or tick. */
public final class InvariantViolation extends IllegalStateException {
    private final String invariant;

    public InvariantViolation(String invariant, String detail) {
        super(invariant + " violation: " + detail);
        this.invariant = invariant;
    }

    public String invariant() { return invariant; }
}

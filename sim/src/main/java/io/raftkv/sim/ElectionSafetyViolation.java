package io.raftkv.sim;

/** Signals that two leaders occupied the same term. */
public final class ElectionSafetyViolation extends InvariantViolation {
    public ElectionSafetyViolation(long term, String first, String second) {
        super("Election Safety",
            "two leaders occupied term " + term + ": " + first + " and " + second);
    }
}

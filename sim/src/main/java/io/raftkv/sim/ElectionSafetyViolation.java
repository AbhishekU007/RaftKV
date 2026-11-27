package io.raftkv.sim;

/** Signals that two leaders occupied the same term. */
public final class ElectionSafetyViolation extends IllegalStateException {
    public ElectionSafetyViolation(long term, String first, String second) {
        super("Election safety violated in term " + term + ": " + first + " and " + second);
    }
}

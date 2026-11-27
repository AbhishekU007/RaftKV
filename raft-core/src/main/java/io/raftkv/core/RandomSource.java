package io.raftkv.core;

/** Supplies repeatable randomness to election logic. */
public interface RandomSource {
    int nextInt(int bound);
}

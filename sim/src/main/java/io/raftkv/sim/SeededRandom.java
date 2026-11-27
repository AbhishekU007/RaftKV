package io.raftkv.sim;

import io.raftkv.core.RandomSource;

import java.util.Random;

/** Deterministic random source with one seed. */
public final class SeededRandom implements RandomSource {
    private final Random random;

    public SeededRandom(long seed) {
        random = new Random(seed);
    }

    @Override
    public int nextInt(int bound) {
        return random.nextInt(bound);
    }
}

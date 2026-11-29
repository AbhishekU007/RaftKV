package io.raftkv.core;

/** Immutable state-machine image and the log position it includes. */
public record Snapshot(long lastIncludedIndex, long lastIncludedTerm, byte[] data) {
    public Snapshot {
        if (lastIncludedIndex < 0 || lastIncludedTerm < 0 || data == null) {
            throw new IllegalArgumentException("Invalid snapshot metadata or data");
        }
        data = data.clone();
    }

    @Override
    public byte[] data() {
        return data.clone();
    }
}

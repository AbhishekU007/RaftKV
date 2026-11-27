package io.raftkv.core;

/** A replicated log entry. */
public record LogEntry(long term, String command) {
}

package io.raftkv.server;

public record ClientResponse(
    Status status, String nodeId, String role, String leaderId, String value, boolean casSuccess,
    long term, long commitIndex, long lastApplied, long logSize) {
    public enum Status { OK, NOT_LEADER, TIMEOUT, UNAVAILABLE, INVALID_ARGUMENT }
}

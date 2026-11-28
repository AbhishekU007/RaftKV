package io.raftkv.server;

public record ClientRequest(
    Operation operation, String key, String value, String expected,
    String clientId, long seq) {
    public enum Operation { PUT, GET, DELETE, CAS, STATUS }
}

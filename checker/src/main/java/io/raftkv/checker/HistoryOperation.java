package io.raftkv.checker;

import java.util.Objects;

/** One client call and its observed completion, or an unresolved outcome after timeout. */
public record HistoryOperation(
    String id,
    String clientId,
    long sequence,
    Type type,
    String key,
    String expected,
    String value,
    long invokeTime,
    Long returnTime,
    Long timeoutObservedAt,
    Result result) {

    public enum Type { PUT, GET, DELETE, CAS }

    public record Result(String value, Boolean casSuccess) {
        public static Result read(String value) {
            return new Result(value, null);
        }

        public static Result writeOk() {
            return new Result("OK", null);
        }

        public static Result cas(boolean success, String value) {
            return new Result(value, success);
        }
    }

    public HistoryOperation {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(clientId, "clientId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(key, "key");
        if (id.isBlank()) throw new IllegalArgumentException("id must not be blank");
        if (sequence < 0 || (type != Type.GET && sequence == 0)) {
            throw new IllegalArgumentException("write sequence must be positive");
        }
        if (invokeTime < 0) throw new IllegalArgumentException("invokeTime must be nonnegative");

        if (returnTime == null) {
            if (result != null) {
                throw new IllegalArgumentException("an unknown outcome cannot include a result");
            }
            if (timeoutObservedAt != null && timeoutObservedAt < invokeTime) {
                throw new IllegalArgumentException("timeout precedes invocation");
            }
        } else {
            if (returnTime < invokeTime) {
                throw new IllegalArgumentException("returnTime precedes invocation");
            }
            if (timeoutObservedAt != null) {
                throw new IllegalArgumentException("a completed operation cannot time out");
            }
            Objects.requireNonNull(result, "completed operation result");
        }

        if (type == Type.PUT && value == null) {
            throw new IllegalArgumentException("PUT requires a value");
        }
        if (type == Type.CAS && value == null) {
            throw new IllegalArgumentException("CAS requires a replacement value");
        }
        if (type != Type.CAS && expected != null) {
            throw new IllegalArgumentException("only CAS accepts an expected value");
        }
        if (type != Type.PUT && type != Type.CAS && value != null) {
            throw new IllegalArgumentException(type + " does not accept a value argument");
        }
        if (returnTime != null) validateResult(type, result);
    }

    public boolean outcomeUnknown() {
        return returnTime == null;
    }

    public static HistoryOperation completed(
        String id, String clientId, long sequence, Type type, String key,
        String expected, String value, long invokeTime, long returnTime, Result result) {
        return new HistoryOperation(id, clientId, sequence, type, key, expected, value,
            invokeTime, returnTime, null, result);
    }

    public static HistoryOperation outcomeUnknown(
        String id, String clientId, long sequence, Type type, String key,
        String expected, String value, long invokeTime, long timeoutObservedAt) {
        return new HistoryOperation(id, clientId, sequence, type, key, expected, value,
            invokeTime, null, timeoutObservedAt, null);
    }

    private static void validateResult(Type type, Result result) {
        if (type == Type.CAS) {
            if (result.casSuccess() == null) {
                throw new IllegalArgumentException("CAS result must include success status");
            }
        } else if (result.casSuccess() != null) {
            throw new IllegalArgumentException(type + " result cannot include CAS status");
        }
        if ((type == Type.PUT || type == Type.DELETE) && !"OK".equals(result.value())) {
            throw new IllegalArgumentException(type + " result must be OK");
        }
    }
}

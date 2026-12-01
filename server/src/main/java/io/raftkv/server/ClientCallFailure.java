package io.raftkv.server;

import io.grpc.StatusRuntimeException;

public final class ClientCallFailure extends IllegalStateException {
    public enum Category { TIMEOUT, CONNECTION_REFUSED, NOT_LEADER, OTHER }

    public record Diagnostic(String exceptionClass, String grpcStatusCode,
                              String rootCauseClass) {
        public Diagnostic {
            exceptionClass = valueOrNone(exceptionClass);
            grpcStatusCode = valueOrNone(grpcStatusCode);
            rootCauseClass = valueOrNone(rootCauseClass);
        }

        public static Diagnostic from(Throwable error) {
            return from(error, null);
        }

        public static Diagnostic from(Throwable error, String grpcStatusCode) {
            if (error == null) return new Diagnostic("none", grpcStatusCode, "none");
            Throwable root = error;
            while (root.getCause() != null && root.getCause() != root) {
                root = root.getCause();
            }
            String code = grpcStatusCode;
            if (code == null && error instanceof StatusRuntimeException statusError) {
                code = statusError.getStatus().getCode().name();
            }
            return new Diagnostic(error.getClass().getName(), code,
                root.getClass().getName());
        }

        private static String valueOrNone(String value) {
            return value == null || value.isBlank() ? "none" : value;
        }
    }

    private final Category category;
    private final boolean outcomeUnknown;
    private final Diagnostic diagnostic;

    public ClientCallFailure(String message, Category category, boolean outcomeUnknown,
                             Throwable cause) {
        this(message, category, outcomeUnknown, cause, Diagnostic.from(cause));
    }

    public ClientCallFailure(String message, Category category, boolean outcomeUnknown,
                             Throwable cause, Diagnostic diagnostic) {
        super(message, cause);
        this.category = category;
        this.outcomeUnknown = outcomeUnknown;
        this.diagnostic = diagnostic;
    }

    public Category category() {
        return category;
    }

    public boolean outcomeUnknown() {
        return outcomeUnknown;
    }

    public Diagnostic diagnostic() {
        return diagnostic;
    }
}

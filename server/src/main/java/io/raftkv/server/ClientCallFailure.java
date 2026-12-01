package io.raftkv.server;

public final class ClientCallFailure extends IllegalStateException {
    public enum Category { TIMEOUT, CONNECTION_REFUSED, NOT_LEADER, OTHER }

    private final Category category;
    private final boolean outcomeUnknown;

    public ClientCallFailure(String message, Category category, boolean outcomeUnknown,
                             Throwable cause) {
        super(message, cause);
        this.category = category;
        this.outcomeUnknown = outcomeUnknown;
    }

    public Category category() {
        return category;
    }

    public boolean outcomeUnknown() {
        return outcomeUnknown;
    }
}

package io.raftkv.sim;

/** Explicit faults applied to the simulator's client and state-machine execution paths. */
public enum SimulationMutation {
    NONE,
    LOCAL_READ_WITHOUT_READ_INDEX,
    DISABLE_DEDUPE,
    SKIP_COMMITTED_APPLY,
    ACK_DELETE_WITHOUT_APPLY,
    READ_BEFORE_APPLY,
    VOTE_FRESHNESS_INDEX_ONLY,
    DOUBLE_VOTE_IN_TERM,
    COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM;

    public static SimulationMutation fromProperty() {
        String configured = System.getProperty("raftkv.simulationMutation", "none");
        return switch (configured.toLowerCase(java.util.Locale.ROOT)) {
            case "none" -> NONE;
            case "local-read" -> LOCAL_READ_WITHOUT_READ_INDEX;
            case "no-dedupe" -> DISABLE_DEDUPE;
            case "skip-apply" -> SKIP_COMMITTED_APPLY;
            case "delete-no-apply" -> ACK_DELETE_WITHOUT_APPLY;
            case "read-before-apply" -> READ_BEFORE_APPLY;
            case "vote-freshness-index-only" -> VOTE_FRESHNESS_INDEX_ONLY;
            case "double-vote-in-term" -> DOUBLE_VOTE_IN_TERM;
            case "commit-prior-term-without-current-term" ->
                COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM;
            default -> throw new IllegalArgumentException(
                "Unknown raftkv.simulationMutation: " + configured);
        };
    }

    public String reportName() {
        return switch (this) {
            case NONE -> "none";
            case LOCAL_READ_WITHOUT_READ_INDEX -> "local-read";
            case DISABLE_DEDUPE -> "no-dedupe";
            case SKIP_COMMITTED_APPLY -> "skip-apply";
            case ACK_DELETE_WITHOUT_APPLY -> "delete-no-apply";
            case READ_BEFORE_APPLY -> "read-before-apply";
            case VOTE_FRESHNESS_INDEX_ONLY -> "vote-freshness-index-only";
            case DOUBLE_VOTE_IN_TERM -> "double-vote-in-term";
            case COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM ->
                "commit-prior-term-without-current-term";
        };
    }
}

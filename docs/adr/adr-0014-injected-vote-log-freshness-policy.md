# ADR-0014: Injected Vote Log-Freshness Policy

- **Context:** The simulator must demonstrate that comparing candidate log freshness by index alone can violate Raft safety, without changing production defaults or reading mutation flags from global state inside `raft-core`.
- **Choice:** Inject a small `LogFreshnessPolicy` at `RaftNode` construction. The normal constructor supplies the required last-term-then-index comparison; simulator mutation mode injects index-only comparison for PreVote and RequestVote.
- **Consequences:** The core remains event-driven and deterministic. Across 500 mutated seeds, Leader Completeness fired in 13 seeds (first 103) and another invariant fired in 12; the correct default and seed-621/731 regressions pass. See [mutation evidence](../results/phase5b-vote-freshness-index-only-500.md).

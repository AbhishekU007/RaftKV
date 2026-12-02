# Phase 5b Vote-Freshness Mutation (500 seeds)

- Deliberate bug: grant votes by candidate log index only, ignoring last-log term
- Seeds with Leader Completeness violation: 13
- Seeds with any invariant violation: 13
- First seed detected by Leader Completeness: 103
- Linearizability violations: 1
- Per-seed evidence: [phase5b-vote-freshness-index-only-500.csv](./phase5b-vote-freshness-index-only-500.csv)

The mutation is injected into the `RaftNode` vote-freshness policy used by the
simulator for both pre-vote and RequestVote. The normal constructor still uses
the correct term-then-index comparison. Results cover the seeded 3/5/7-node
faulted client workload and all five invariant checks.

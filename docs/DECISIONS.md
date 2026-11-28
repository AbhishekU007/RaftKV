# Architecture Decisions

## ADR-0001: Pure Raft Core

- **Context:** Deterministic testing requires the consensus algorithm to have no hidden I/O or time.
- **Choice:** `raft-core` uses injected `Clock`, `TimerService`, `Transport`, `Storage`, `RandomSource`, and `StateMachine` interfaces.
- **Consequences:** The simulator can replay all behavior from a seed; real I/O lives in outer modules.

## ADR-0002: Election Safety Mutation Hook

- **Context:** The Phase 1 audit requires evidence that the Election Safety checker can detect an injected split-leader state.
- **Choice:** The simulator exposes a static checker that accepts a list of `(nodeId, term)` leaders. Production simulation calls the same checker on real node state.
- **Consequences:** The test can deliberately inject two leaders in one term without adding mutable production state or weakening normal invariant checks.

## ADR-0003: WAL Record Format

- **Context:** Crash recovery needs exact term, vote, and log recovery with torn-tail detection.
- **Choice:** Use length-prefixed records, CRC32 payload checksums, and fsync after every append. A record stores either metadata or the complete logical log.
- **Consequences:** Writes are simple and recoverable, but replacing the complete log is not optimized for high-throughput workloads.

## ADR-0004: Dedupe in Replicated State

- **Context:** Retries must be applied exactly once even after leadership changes.
- **Choice:** Store `(clientId, seq, result)` in the KV state machine and snapshot it with key data.
- **Consequences:** Dedupe is node-state data, not leader-local cache state.

## ADR-0005: Whole-Log-Rewrite WAL

- **Context:** Phase 2 needs crash recovery and torn-tail safety without introducing a competing storage dependency.
- **Choice:** `replaceLog(List<LogEntry>)` appends one complete logical log snapshot as a record rather than appending only incremental entries.
- **Consequences:** Recovery is simple and tests exact log replacement, but disk writes become O(log size), and this is a known Phase 2 limitation to replace with incremental bounded WAL batches before performance work.

## ADR-0006: Per-Node Event-Loop Ownership

- **Context:** The gRPC runtime receives concurrent RPC callbacks, while `raft-core` must remain a single-threaded state machine.
- **Choice:** Each server node creates and drives its `RaftNode` on one scheduled executor. RPC receivers and client operations enqueue work on that executor; timers and completion checks run there too.
- **Consequences:** No locks are added to `raft-core`. Client callbacks complete asynchronously after the owning loop observes commit/apply or a defined error/timeout.

## ADR-0007: ReadIndex Round Context

- **Context:** A linearizable read must distinguish acknowledgements to its own heartbeat round from delayed AppendEntries replies, and a new leader must commit its no-op first.
- **Choice:** Each read round gets a monotonically increasing context id carried by AppendEntries and its reply. The core captures commit index and sends the round only after the current leader no-op is committed.
- **Consequences:** A read waits for a quorum including the leader and for local apply to reach the captured index. Pending rounds are discarded on leadership loss or request timeout.

## ADR-0008: gRPC Envelope for Initial Runtime

- **Context:** Phase 3 needs real gRPC transport and client endpoints while keeping the implementation buildable without generated-code tooling.
- **Choice:** Use unary gRPC methods carrying bounded project-internal binary envelopes for Raft and client messages.
- **Consequences:** This is real gRPC but not a generated Protocol Buffers compatibility contract. The wire format is internal and has no authentication/TLS; replace it with a versioned public schema before external use.

## ADR-0009: Pre-Vote Across Divergent Terms

- **Context:** After a partition, nodes can have different persistent terms. Requiring a pre-vote request to be exactly one term above each receiver can prevent a higher-term candidate from ever regaining quorum.
- **Choice:** Grant a pre-vote only when its proposed term is greater than the receiver's current term, the receiver is not leader, recent leader contact has expired, and the candidate log is up to date.
- **Consequences:** A pre-vote still does not persistently change term or vote, but term divergence no longer blocks liveness after faults heal.

## Mutation Test Results

| # | Deliberate mutation | Regression test | Mutated run | Fixed run |
|---|---|---|---|---|
| M1 | Do not advance the leader's own `matchIndex` when it appends a client entry | `leaderCountsItsOwnNewEntriesAndIgnoresStaleFollowerProgress` | **CAUGHT**: commit index stayed at 1 instead of reaching 2 with the leader and one follower; 1 test failed, exit code 1 | **PASS**: focused core and in-process recovery tests passed after restoring the update |
| M2 | Put successful AppendEntries matched index in `conflictTerm` and zero in `conflictIndex` | `successfulAppendEntriesReplyReportsMatchedIndexForLeaderProgress` | **CAUGHT**: 1 test failed, Gradle exit code 1 | **PASS**: 1 test passed, Gradle exit code 0 |
| M3 | Skip follower conflict-suffix truncation | `faultedWorkloadExercisesConflictRepairDuringLeaderChange` | **CAUGHT**: simulator raised `InvariantViolation`; 1 test failed, Gradle exit code 1 | **PASS**: focused simulator test passed after restoring truncation |
| M4 | Remove the current-term restriction from `advanceCommitIndex` | `figureEightOldTermEntryOnMajorityIsNotCommitted` (with the simulator gate `simulatorRejectsPriorTermCommitAdvance`) | **CAUGHT**: Figure 8 assertion failed when the old-term entry committed; 1 test failed, Gradle exit code 1 | **PASS**: focused core and simulator commit-rule checks passed after restoring the restriction |
| M5 | Send a granted RequestVote reply before persisting `votedFor` | `simulatedRequestVoteHandlerPersistsBeforeReply` | **CAUGHT**: simulator persistence audit raised `InvariantViolation`; 1 test failed, Gradle exit code 1 | **PASS**: focused simulator persistence test passed after restoring persist-before-reply |

Mutation evidence: [phase3-self-match-mutation.txt](./results/phase3-self-match-mutation.txt) (M1) and [phase3-match-index-mutation.txt](./results/phase3-match-index-mutation.txt) (M2). M3–M5 were run by temporarily mutating the named production logic and restoring it after the expected test failure. These five entries do not claim the full eight-mutation target is complete.

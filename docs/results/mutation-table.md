# RaftKV Mutation Results

This table consolidates the recorded Phase 1–5 mutation evidence. “Invariant checker”
includes Raft/persistence/state-machine checks; “linearizability checker” refers to the
per-key history checker. Where neither checker is the detecting oracle, that is stated
explicitly rather than attributing a unit-test failure to a checker.

| # | Deliberate mutation | Invariant checker | Linearizability checker | Other detector / evidence | Mutated run | Fixed run |
|---|---|---|---|---|---|---|
| M1 | Do not advance the leader's own `matchIndex` for a new client entry | No | No | Commit-progress regression `leaderCountsItsOwnNewEntriesAndIgnoresStaleFollowerProgress` | **CAUGHT**: commit index stayed at 1 instead of reaching 2 with one follower; 1 test failed, exit 1 | **PASS**: focused core and in-process recovery tests after restoring self-progress |
| M2 | Put the successful AppendEntries matched index in `conflictTerm` and zero in `conflictIndex` | No | No | Reply-contract regression `successfulAppendEntriesReplyReportsMatchedIndexForLeaderProgress` | **CAUGHT**: 1 test failed, Gradle exit 1 | **PASS**: 1 focused test passed, exit 0 |
| M3 | Skip follower conflict-suffix truncation | Yes — Log Matching / Leader Completeness | No | `faultedWorkloadExercisesConflictRepairDuringLeaderChange` | **CAUGHT**: simulator raised `InvariantViolation`; 1 test failed, exit 1 | **PASS**: focused simulator test passed after restoring truncation |
| M4 | Remove the current-term restriction from `advanceCommitIndex` | Yes — Current-Term Commit Rule | No | Figure 8 core test and simulator gate `simulatorRejectsPriorTermCommitAdvance` | **CAUGHT**: Figure 8 assertion failed after the old-term entry committed; 1 test failed, exit 1 | **PASS**: focused core and simulator checks passed after restoring the rule |
| M5 | Send a granted RequestVote reply before persisting `votedFor` | Yes — Persistence Before Reply | No | `simulatedRequestVoteHandlerPersistsBeforeReply` / persistence audit | **CAUGHT**: simulator raised `InvariantViolation`; 1 test failed, exit 1 | **PASS**: focused persistence test passed after restoring persist-before-reply |
| M6 | Truncate through index 1 while the durable snapshot boundary is still 0 | Yes — Snapshot Durability | No | `simulatorDetectsLogTruncationBeforeSnapshotDurabilityMutation`; storage crash-point tests | **CAUGHT**: unsafe compacted-through boundary rejected by the invariant | **PASS**: snapshot crash-point recovery preserves a valid pre- or post-boundary state |
| M7 | Let a deposed leader return a stale GET after a newer PUT completed | No | Yes | `linearizabilityCheckerRejectsStaleReadFromDeposedLeaderMutation` | **CAUGHT**: stale history returned non-linearizable | **PASS**: full checker/simulator focused suite, 0 violations |
| M8 | Apply the same `(clientId, seq)` retried write twice, bypassing dedupe | Yes — Client Deduplication | No | `invariantCheckerDetectsDuplicateApplyOfRetriedWriteMutation` | **CAUGHT**: injected second state effect rejected by `checkAllInvariants` | **PASS**: ordinary retry path keeps one state effect; focused simulation suite passed |
| M9 | Forget the current leader's no-op ReadIndex barrier | No | No | `readIndexWaitsForLeaderNoOpCommitAndHeartbeatQuorum` | **CAUGHT**: temporarily set `leaderNoopIndex=0`; focused test failed, 1 test, exit 1 | **PASS**: restored implementation; focused core suite passed |
| M10 | Compare candidate log freshness by index only, ignoring last-log term | No | No | `higherLastLogTermWinsEvenWhenCandidateLogIsShorter` | **CAUGHT**: temporarily used `candidateIndex >= localIndex`; focused test failed, 1 test, exit 1 | **PASS**: restored lexicographic term-then-index comparison; core suite passed |
| M11 | Acknowledge a WAL entry that was appended but not fsynced | Yes — Persistence Before Reply | No | `invariantCheckerDetectsAppendReplyForUnsyncedWalEntryMutation` injects a volatile-only suffix and success reply | **CAUGHT**: reply audit rejected success index 1 while durable log ended at 0 | **PASS**: ordinary storage records are forced before reply; focused simulation suite passed |

M1–M6 evidence predates this table and is retained in [DECISIONS.md](../DECISIONS.md)
and the linked Phase 3 mutation output files. M7–M11 were exercised in the Phase 5
checker/core/simulator test runs. Source-level mutations M9 and M10 were applied only for
their focused failing runs, then restored before the passing suite. M11 models the
observable result of skipping fsync with a volatile-only append; it does not claim that
the host filesystem itself lost a write during the test.

The complete `.\gradlew.bat test -PsimulationSeeds=500` run exited 0. Its mutation and
checker suites included 4 checker tests, 18 raft-core tests, and 17 simulator tests, all
passing. The same run checked 500 simulated histories containing 89,591 operations, of
which 541 had open-ended unknown outcomes; it found 0 violations. The checked operation
records are in [the 500-seed history CSV](./phase5-linearizability-histories-500.csv).

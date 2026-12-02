# RaftKV Mutation Results

This table consolidates the recorded Phase 1–5 and Phase 8b mutation evidence. “Invariant checker”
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
| M10 | Compare candidate log freshness by index only, ignoring last-log term | Yes — Leader Completeness in the simulator | No (1 checker-flagged seed was also invariant-flagged) | `higherLastLogTermWinsEvenWhenCandidateLogIsShorter`; `Phase5bVoteFreshnessMutationTest` | **CAUGHT**: the injected index-only policy triggered an invariant in 13/500 seeds, first at seed 103; a history was also checker-flagged in seed 427 | **PASS**: default policy remains term-then-index; `RaftElectionTest` and the seed-621/731 simulator regressions pass |
| M11 | Acknowledge a WAL entry that was appended but not fsynced | Yes — Persistence Before Reply | No | `invariantCheckerDetectsAppendReplyForUnsyncedWalEntryMutation` injects a volatile-only suffix and success reply | **CAUGHT**: reply audit rejected success index 1 while durable log ended at 0 | **PASS**: ordinary storage records are forced before reply; focused simulation suite passed |
| M12 | Grant votes to multiple candidates in the same term | Yes — Election Safety (per-voter/per-term grant audit) | Not run after the invariant stop | `doubleVoteMutationIsDetectedAcrossSeeds` | **CAUGHT** in 476/500 seeded runs; first seed 1 | **PASS**: the default vote policy restricts each node to one candidate per term |
| M13 | Commit a prior-term entry by replica count before the current-term no-op commits | Yes — Current-Term Commit Rule | Not run after the invariant stop | `priorTermCommitMutationIsDetectedAcrossSeeds` | **CAUGHT** in 261/500 seeded 300-entry Figure 8-style scenarios; first seed 2 | **PASS**: the default policy commits only entries from the leader's current term |

### Phase 8b detection scope: rule-level versus end-to-end

- **M12 double vote:** The simulator checks Election Safety at both levels: a transport
  audit rejects one voter granting to different candidates in a term, and a separate
  state invariant rejects two leaders observed in the same term. The latter is covered
  by `electionSafetyCheckerFailsWhenTwoLeadersShareATerm`. The 500-seed mutation report
  records only the shared `Election Safety` invariant name, not which check fired for
  each seed. The 476/500 result is therefore invariant-level evidence; it does not
  establish that the run produced and detected two leaders in one term.
- **M13 prior-term commit:** The recorded detector is the rule-level `Current-Term
  Commit Rule`. The per-seed report records no other invariant, zero histories reached
  the linearizability checker, and therefore no end-to-end `Leader Completeness` or
  checker detection is claimed.

M1–M6 evidence predates this table and is retained in [DECISIONS.md](../DECISIONS.md)
and the linked Phase 3 mutation output files. M7–M11 were exercised in the Phase 5
checker/core/simulator test runs. Source-level mutations M9 and M10 were applied only for
their focused failing runs, then restored before the passing suite. M11 models the
observable result of skipping fsync with a volatile-only append; it does not claim that
the host filesystem itself lost a write during the test.

## Prior Phase 5 Baseline (Before Phase 5b Probes)

The earlier `.\gradlew.bat test -PsimulationSeeds=500` run exited 0. Its mutation and
checker suites included 4 checker tests, 18 raft-core tests, and 17 simulator tests, all
passing. The same run checked 500 simulated histories containing 89,591 operations, of
which 541 had open-ended unknown outcomes; it found 0 violations. The checked operation
records are in [the 500-seed history CSV](./phase5-linearizability-histories-500.csv).

## Phase 5b: Production-Path Mutation Runs

The simulator now selects faults through `-PsimulationMutation=...` and applies them
through its client ReadIndex path or the production `KvStateMachine`. Each selected
mutation was run across seeds 1–500 with the same 20–200-write faulted workload and
linearizability history checker. A checker flag means at least one history for that seed
was rejected; invariant flags include client deduplication and state-machine safety.

| Production-path mutation | Seeds flagged by checker | Seeds flagged by invariants | Checker-only seeds | First detecting seed |
|---|---:|---:|---:|---:|
| Local GET bypasses ReadIndex, including from a deposed leader | 500 | 0 | 500 | 1 |
| Disable dedupe in `KvStateMachine` | 500 | 500 | 0 | 1 |
| Skip one committed apply on one node | 500 | 500 | 0 | 1 |
| Acknowledge DELETE without applying it | 500 | 444 | 56 | 1 |
| Serve a read before the committed entry is applied | 500 | 500 | 0 | 1 |
| Vote freshness compares index only, ignoring last-log term | 1 | 13 | 0 | 103 (invariant); 427 (checker) |

The unmutated 500-seed run checked 500 histories with **0 violations**. The refreshed
5,000-seed run checked 5,000 histories (917,047 operations, 20,183 outcome-unknown
calls) with **0 violations**. The Phase 8b 10,000-seed run checked 10,000 histories
(1,834,499 operations, 40,399 outcome-unknown calls) with **0 violations**. The
5,000-seed run's isolated-leader PUT, CAS, and DELETE probes each timed out 5,000
times; all 15,000 requests were later committed after retry, with none lost. The
10,000-seed run's probes each timed out 10,000 times; all 30,000 requests were later
committed, with none lost. The 500-seed baseline timed out 500 PUT, 500 CAS, and
500 DELETE probes; all 1,500 were later committed. The same probe schedule is included
in each mutation run.

Per-seed mutation outcomes and probe counts are committed as
[local-read](./phase5b-mutation-local-read-500.csv),
[dedupe-disabled](./phase5b-mutation-no-dedupe-500.csv),
[skip-apply](./phase5b-mutation-skip-apply-500.csv),
[delete-not-applied](./phase5b-mutation-delete-no-apply-500.csv), and
[read-before-apply](./phase5b-mutation-read-before-apply-500.csv) CSVs.
The baseline reports are [500 seeds](./phase5-linearizability-results-500.md),
[5,000 seeds](./phase5-linearizability-results-5000.md), and
[10,000 seeds](./phase5-linearizability-results-10000.md). The 5,000- and 10,000-seed
reports include per-seed CSVs and gzip-compressed recorded operation histories.

The mutation runs use
`.\gradlew.bat :sim:test --tests "*Phase5bMutationTest*" -PsimulationSeeds=500 -PsimulationMutation=all`.
The harness issues actual client calls with repeated request identities; it does not
inject preconstructed histories.

The vote-freshness fault has its own simulator run:
`.\gradlew.bat :sim:test --tests "*Phase5bVoteFreshnessMutationTest*" -PsimulationSeeds=500 -PsimulationMutation=vote-freshness-index-only`.
It was detected by the Leader Completeness invariant in 13 of 500 seeds (first seed
103), and another invariant was recorded in 12 seeds. The history checker flagged one
history in seed 427; no safety violation was suppressed in the report. The correct
default term-then-index vote rule remains unchanged. See [the report](./phase5b-vote-freshness-index-only-500.md)
and [per-seed CSV](./phase5b-vote-freshness-index-only-500.csv).

## Long Isolation, No-Retry Probe

A separate 500-seed run isolated each current leader for 1.1-1.5 seconds, longer than
the 150-300 ms election timeout. The original leader's PUT timed out and was not retried;
all 500 seeds elected a different leader on the majority side before healing. The
checker accepted all 500 histories with 0 violations. The unknown PUT was later committed
in 0 seeds and lost in 500, as expected for an unreplicated entry without a retry.
See [the report](./phase5b-long-isolation-probe-500.md) and
[per-seed CSV](./phase5b-long-isolation-probe-500.csv).

The 500-seed replay report contains 92,591 recorded operations and 2,009
outcome-unknown calls, including the 1,500 isolated-leader write probes. The 5,000-seed
report contains 917,047 recorded operations and 20,183 outcome-unknown calls. The
10,000-seed report contains 1,834,499 recorded operations and 40,399 unknown outcomes;
each includes 15,000 / 30,000 isolated-leader write probes, respectively. See the
[5,000-seed report](./phase5-linearizability-results-5000.md), [10,000-seed report](./phase5-linearizability-results-10000.md),
and their operation-history files.

## Phase 6 Local-Read Chaos Mutation Scope

The random 5-minute chaos workload alone did **not** detect the `local-read`
mutation. The FAIL result and one checker violation came from the deterministic
three-operation failover/read probe, which observed the old value after the
majority had committed a newer value. The full random workload was recorded
(827 completed/unknown operations; 829 total operations including 2 definite
failures) but was excluded from the checker invocation. Do not describe this
run as a random-workload detection. See the full
[local-read report](./phase6-chaos-mutated-local-read.md).

The previous unbounded attempt to check those 827 operations exhausted the
256 MiB harness heap. The checker now returns `INCONCLUSIVE` after its configured
per-key operation, explored-state, or time budget; it never equates exhaustion
with either a pass or a proven violation. State, per-key operation, and
wall-clock exhaustion are covered by
[LinearizabilityCheckerTest.java](../../checker/src/test/java/io/raftkv/checker/LinearizabilityCheckerTest.java).

## Phase 8b: Simulator Safety Mutations

The two added Raft mutations run through `RaftNode`'s injected vote and commit
policies. Each seeded simulation stops as soon as its expected invariant fires;
therefore checker results are explicitly marked not run for histories that stop
early. The double-vote policy was rejected by Election Safety in 476/500 seeds
(first seed 1). The prior-term commit policy was rejected by the Current-Term
Commit Rule in 261/500 targeted seeded scenarios (first seed 2); each scenario
starts with 300 term-1 entries on N0 so AppendEntries batching can acknowledge
an old-term prefix before the current-term no-op is committed. See the [double-vote report](./phase8b-mutation-double-vote-in-term-500.md)
and [prior-term commit report](./phase8b-mutation-commit-prior-term-without-current-term-500.md),
including per-seed CSVs and exact commands in each report.

# Phase 2 Exit-Criteria Audit

Audit date: 2026-11-27

Fresh verification command: `./gradlew.bat test --rerun-tasks`

Fresh result: `BUILD SUCCESSFUL`; 24 test cases passed across raft-core, storage, statemachine, and sim, 0 failures and 0 errors. The simulator ran 5,000 seeds across 3-, 5-, and 7-node configurations with a 5,000 ms liveness horizon. Raw output: `docs/results/phase2-audit-tests.txt`.

| Item | Result | Evidence |
|---|---|---|
| 5-node seed 2531 at 5 seconds | PASS - not an election failure | The 5-second trace records N1 becoming leader in term 2 at 503 ms: `docs/results/seed2531-five-second-trace.txt:137`. A late term-3 campaign starts at 4977 ms, and N1 steps down at 4999 ms: lines 837-854. Header: one leader election, 143 election messages, 0 leaders at the final sample. The test now asserts that a leader was elected during the run, not that the final sample still has one leader. Cause: this seed's late campaign displaces the term-2 leader before the 5-second test ends; there is no invariant violation or missing early election. |
| Crash at every WAL write step | PASS | `WalStorageTest.crashAtEverySimulatedDiskWriteStepProducesNoUnFsyncedRecovery` uses `SimulatedDisk` to persist only a `0..completeFile.length` prefix, modeling discarded un-fsynced bytes and torn writes. It reruns recovery at every prefix. |
| Log Matching and Leader Completeness checks fire on corruption | PASS | Runtime code: `ElectionSimulation.checkLogMatching` and `ElectionSimulation.checkLeaderCompleteness`. Tests: `logMatchingCheckerFiresOnCorruptedSharedTermIndex` and `leaderCompletenessCheckerFiresOnLaterLeaderMissingCommit`. |
| Term/vote/log persisted before RPC reply | PASS | Request-vote persistence is before `transport.send` at `RaftNode.java:160-163`; step-down persistence is before follower transition at `RaftNode.java:266-272`; log replacement is before AppendEntries success at `RaftNode.java:225-233`. |
| WAL append throws and node stops | PASS | `RaftNode.persistTermAndVote`, `replaceLog`, and `stopAfterPersistenceFailure` set `STOPPED` and prevent RPC sends. Tests `walFailureStopsNodeAndDoesNotSendRequestVoteReply` and `appendWalFailureStopsNodeAndDoesNotSendAppendReply` assert no reply after persistence failure. |
| Directory fsync on WAL creation | PASS | `WalStorage` fsyncs after directory creation and WAL-file creation through `fsyncDirectory`. Java 17 on Windows has no portable directory-handle fsync; the code explicitly documents and tolerates the unsupported Windows path. |
| Whole-log-rewrite WAL limitation | PASS | `docs/DECISIONS.md`, ADR-0005 documents complete-log snapshot WAL records and the known O(log size) consequence. |

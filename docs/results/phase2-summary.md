# Phase 2 Test Summary

Measured command:

```text
./gradlew.bat test --rerun-tasks
```

Real result:

- Exit: success
- Duration: 4 minutes 8 seconds
- Test suites: raft-core 7 tests, storage 3 tests, statemachine 4 tests, simulator 4 tests
- Failures: 0
- Errors: 0
- Seed run: 5,000 seeds distributed across 3-, 5-, and 7-node clusters
- Election liveness horizon: 10 seconds per seed
- Raw Gradle output: `docs/results/phase2-tests.txt`

Implementation evidence:

- Explicit Figure 8 test: `RaftElectionTest.figureEightOldTermEntryOnMajorityIsNotCommitted`
- WAL restart and torn-tail tests: `WalStorageTest`
- KV dedupe and snapshot tests: `KvStateMachineTest`
- Five invariant checks execute from `ElectionSimulation.checkAllInvariants` after every tick and delivered message

# Phase 8b Mutation: double-vote-in-term (500 seeds)

- Deliberate production-path mutation: double-vote-in-term
- Scenario: the seeded faulted client workload
- Command: `.\gradlew.bat :sim:test --tests "io.raftkv.sim.Phase8bMutationTest.doubleVoteMutationIsDetectedAcrossSeeds" -PsimulationSeeds=500 -PsimulationMutation=double-vote-in-term --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xmx512m -XX:MaxMetaspaceSize=256m" --console=plain`
- Seeds detected by Election Safety: 476
- Seeds with any invariant violation: 476
- Histories checked by linearizability checker: 24
- Seeds flagged by the linearizability checker: 0
- First detection seed: 1
- Per-seed evidence: [phase8b-mutation-double-vote-in-term-500.csv](./phase8b-mutation-double-vote-in-term-500.csv)

Each simulation stops on the first expected invariant violation. Histories
not reached before that stop are recorded as `not-run`; no assertion failure
is counted as a checker detection.

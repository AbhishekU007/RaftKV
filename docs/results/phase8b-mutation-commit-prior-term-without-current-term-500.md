# Phase 8b Mutation: commit-prior-term-without-current-term (500 seeds)

- Deliberate production-path mutation: commit-prior-term-without-current-term
- Scenario: a three-node election with 300 term-1 entries on N0; the new leader's term-2 no-op is not yet committed
- Command: `.\gradlew.bat :sim:test --tests "io.raftkv.sim.Phase8bMutationTest.priorTermCommitMutationIsDetectedAcrossSeeds" -PsimulationSeeds=500 -PsimulationMutation=commit-prior-term-without-current-term --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xmx512m -XX:MaxMetaspaceSize=256m" --console=plain`
- Seeds detected by Current-Term Commit Rule: 261
- Seeds with any invariant violation: 261
- Histories checked by linearizability checker: 0
- Seeds flagged by the linearizability checker: 0
- First detection seed: 2
- Per-seed evidence: [phase8b-mutation-commit-prior-term-without-current-term-500.csv](./phase8b-mutation-commit-prior-term-without-current-term-500.csv)

Each simulation stops on the first expected invariant violation. Histories
not reached before that stop are recorded as `not-run`; no assertion failure
is counted as a checker detection.

# Phase 5 Linearizability Simulation Results (10000 seeds)

- Command: `.\gradlew.bat :sim:test --tests "io.raftkv.sim.ElectionSimulationTest.continuousFaultedClientWorkloadCommitsAcrossConfiguredSeeds" -PsimulationSeeds=10000 -PsimulationMutation=none --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xmx512m -XX:MaxMetaspaceSize=256m" --console=plain`
- Runtime: 43m 11s (`BUILD SUCCESSFUL`)
- Histories checked: 10000
- Linearizability violations: 0
- Client operations recorded: 1834499
- Compressed history: 26,959,746 bytes; SHA-256 `5da3971faf20e1c15fe1eb53ef521ddbd666bdc2a1f0a0c381053c74c794bf4d`
- Outcome-unknown operations with open-ended return times: 40399
- Timed-out isolated-leader writes: PUT 10000 (10000 later committed, 0 lost); CAS 10000 (10000 later committed, 0 lost); DELETE 10000 (10000 later committed, 0 lost)
- Per-seed checker counts and outcomes: [phase5-linearizability-results-10000.csv](./phase5-linearizability-results-10000.csv)
- Recorded operation histories, including invoke/return times, arguments and results: [phase5-linearizability-histories-10000.csv.gz](./phase5-linearizability-histories-10000.csv.gz)

Each seed ran one continuous client history during partitions, message loss,
leader changes, a node crash/recovery, and post-fault healing. The checker models
PUT, GET, DELETE, and CAS operations; times out calls without inventing a response.

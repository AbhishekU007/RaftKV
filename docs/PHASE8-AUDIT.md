# Phase 8 Audit: SPEC Section 13

This audit reports evidence present in the checkout, not aspirational targets.
The referenced `docs/COPILOT_MASTER_PROMPT.md` was not present; this work follows
`SPEC.md` section 13 and the Phase 8 requirements supplied in the conversation.

| # | Section 13 criterion | Status | Evidence / gap |
|---:|---|---|---|
| 1 | All five Raft invariants checked after every simulated step | **PASS** | `ElectionSimulation` invokes `checkAllInvariants` while dispatching messages and ticks; see [ElectionSimulation.java](../sim/src/main/java/io/raftkv/sim/ElectionSimulation.java) and the phase record in [PROGRESS.md](PROGRESS.md). |
| 2 | At least 10,000 simulated seeds with zero violations | **FAIL** | The latest measured evidence is 5,000 histories and 0 violations in [phase5-linearizability-results-5000.md](results/phase5-linearizability-results-5000.md). The nightly 10,000-seed job is configured in [ci.yml](../.github/workflows/ci.yml), but it has not run. |
| 3 | At least eight injected algorithm bugs caught by the simulator | **FAIL** | [mutation-table.md](results/mutation-table.md) records 11 mutation rows, but only six production-path simulator mutations were run over 500 seeds (five client-path mutations plus vote-freshness). Other entries were focused tests or checker/invariant injections, not evidence of eight distinct full simulator mutation runs. |
| 4 | Zero correct-build checker violations; all of at least six injected bugs detected; no false positives in at least 50 good histories | **PASS** | The 5,000-seed baseline has 0 violations; the five production client mutations and vote-freshness mutation were detected; the hand-written corpus accepts 55 known-good and rejects 20 non-linearizable histories. See [baseline results](results/phase5-linearizability-results-5000.md) and [mutation table](results/mutation-table.md). |
| 5 | At least two hours of chaos with zero lost acknowledged writes | **PASS** | Four unmutated Phase 6 runs total 7,200,131 ms, 19,142 operations, 6,364 acknowledged writes, and 0 lost acknowledged writes. Reports: [1m](results/phase6-chaos-1m.md), [15m](results/phase6-chaos-15m.md), [1h](results/phase6-chaos-1h.md), [44m](results/phase6-chaos-44m.md). |
| 6 | Crash recovery at every WAL and snapshot write step | **FAIL** | Snapshot-step recovery is exercised by `crashAtEverySnapshotDurabilityStepRecoversAnIntactBoundary`. WAL-prefix tests exist, but `crashAtEverySimulatedDiskWriteStepProducesNoUnFsyncedRecovery` only checks nonnegative term/log values after truncation; it does not assert the exact valid recovered state at every prefix or model host power loss. See [WalStorageTest.java](../storage/src/test/java/io/raftkv/storage/WalStorageTest.java). |
| 7 | `raft-core` has no I/O, threads, or real clock | **PASS** | The core is event-driven and receives `Clock`, `Transport`, `Storage`, and `RandomSource` as interfaces; it does not create threads or consult a system clock. `ByteArrayOutputStream` use is in-memory serialization. See [RaftNode.java](../raft-core/src/main/java/io/raftkv/core/RaftNode.java). |
| 8 | At least 150 tests and at least 85% core line coverage | **FAIL** | The full clean-clone suite contained 102 tests (100 passed, 2 skipped, 0 failed). Core line coverage was not measured; no coverage percentage is claimed. See [clean-clone verification](results/phase8-clean-clone.md). |
| 9 | Green CI badge and nightly long runs | **NOT RUN** | Push/PR build and 500-seed tests plus a scheduled 10,000-seed test are configured in [ci.yml](../.github/workflows/ci.yml). No workflow run for these changes was observed because nothing was pushed; the nightly run is also pending. |
| 10 | ADRs for major decisions and protocol documentation for subtle rules | **PASS** | 25 individual records are indexed in [DECISIONS.md](DECISIONS.md) and stored in [docs/adr/](adr/); [PROTOCOL.md](PROTOCOL.md) documents RPC, ReadIndex, WAL, snapshots, retries, and outcome semantics. |
| 11 | Clean Compose startup in under two minutes | **PASS** | The final clean clone's `up --build -d` completed in 1m 11.49s; its 1.15 MB context produced three ready nodes and exactly one leader. See [clean-clone verification](results/phase8-clean-clone.md). |
| 12 | Headline results, hardware, and reproducible methodology | **PASS** | The README reports measured simulation, chaos, one-client and failover results with hardware context and command links; [BENCHMARKS.md](BENCHMARKS.md) gives procedure and raw result links. |
| 13 | Honest limitations section | **PASS** | [README.md](../README.md) states the single-host/WSL2 fsync caveat, stress-profile inconclusive histories, standard-gate re-evaluation, mutation-probe scope, unexplained PUT gap, unproven benchmark cause, unmeasured workloads, and no-system comparisons. |
| 14 | Demo GIF at the top of README | **FAIL** | No GIF exists in the checkout. Before/after PNG screenshots exist for the dashboard test: [before](img/dashboard-before-leader-kill.png) and [after](img/dashboard-after-leader-election.png). |
| 15 | Dashboard kill/partition controls and scenario presets | **PASS** | The UI contains six screens, admin-gated controls, and presets; the live Playwright test killed the leader and observed the election. See [App.tsx](../dashboard/src/App.tsx) and [E2E evidence](results/phase7-dashboard-election-e2e.md). |
| 16 | Grafana dashboard committed | **PASS** | [raftkv-dashboard.json](../deploy/grafana/raftkv-dashboard.json) is committed. |
| 17 | Three-minute screen recording | **NOT RUN** | No screen recording was found or created. There is no `.mp4`, `.webm`, or equivalent recording in the checkout. |

## Repository hygiene

| Check | Result |
|---|---|
| `.gitignore` and Docker build context | Updated in [`.gitignore`](../.gitignore) and [`.dockerignore`](../.dockerignore); the final clean-clone Docker context was 1.15 MB. |
| Tracked file inventory | 309 tracked files, 35.75 MiB total; largest tracked file is the compressed 5,000-seed history at 12.14 MiB. No tracked file exceeds 50 MB. |
| Generated files tracked | 0 tracked `build/`, `dist/`, or `node_modules/` paths. |
| Full local folder size | 0.81 GiB across 8,532 files at audit time, including local caches and `.git`. The `.git` directory was 247.58 MiB; its largest pack was 196.97 MiB. Two pre-existing ignored Gradle cache JARs exceeded 50 MB. These user-local files were preserved, not deleted. |
| License | **Missing.** No license was selected or added; redistribution terms remain unspecified. |
| npm install | `npm ci` succeeded, but npm reported three high-severity vulnerabilities. No audit or dependency change was performed in this scope. |
| Prompt file | `docs/COPILOT_MASTER_PROMPT.md` was absent from the checkout; the supplied SPEC and user requirements were used. |

The final outcomes are mixed by design: completed Phase 8 documentation and
verification do not convert the remaining `FAIL` or `NOT RUN` criteria into passes.

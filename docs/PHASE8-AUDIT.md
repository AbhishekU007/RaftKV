# Phase 8 Audit: SPEC Section 13

This audit reports evidence present in the checkout, not aspirational targets.
The referenced `docs/COPILOT_MASTER_PROMPT.md` was not present; this work follows
`SPEC.md` section 13 and the Phase 8 requirements supplied in the conversation.

| # | Section 13 criterion | Status | Evidence / gap |
|---:|---|---|---|
| 1 | All five Raft invariants checked after every simulated step | **PASS** | `ElectionSimulation` invokes `checkAllInvariants` while dispatching messages and ticks; see [ElectionSimulation.java](../sim/src/main/java/io/raftkv/sim/ElectionSimulation.java) and the phase record in [PROGRESS.md](PROGRESS.md). |
| 2 | At least 10,000 simulated seeds with zero violations | **PASS** | The measured 10,000-seed run checked 10,000 histories / 1,834,499 client operations, recorded 40,399 unknown outcomes, and found 0 violations. Compressed operation history has 1,834,499 data rows for seeds 1–10,000. See [10,000-seed results](results/phase5-linearizability-results-10000.md) and [compressed histories](results/phase5-linearizability-histories-10000.csv.gz). |
| 3 | At least eight injected algorithm bugs caught by the simulator | **PASS** | Eight production-path simulator mutations have 500-seed evidence: five client-path mutations, vote-freshness, double-vote-in-term, and prior-term-commit. The new faults were caught by Election Safety in 476/500 seeds (first seed 1) and Current-Term Commit Rule in 261/500 seeds (first seed 2), respectively. See [mutation-table.md](results/mutation-table.md) and the [Phase 8b reports](results/phase8b-mutation-double-vote-in-term-500.md). |
| 4 | Zero correct-build checker violations; all of at least six injected bugs detected; no false positives in at least 50 good histories | **PASS** | The 10,000-seed baseline has 0 violations; all eight production-path mutations were detected by an invariant or checker; the hand-written corpus accepts 55 known-good and rejects 20 non-linearizable histories. See [10,000-seed results](results/phase5-linearizability-results-10000.md) and [mutation table](results/mutation-table.md). |
| 5 | At least two hours of chaos with zero lost acknowledged writes | **FAIL** | Re-pointing to the HEAD-era standard-profile runs at code revision `0d3c243`, the 15m and 1h runs total 4,500,028 ms (1h 15m), 12,382 operations, and 6,663 acknowledged writes, with 0 lost acknowledged writes and both histories LINEARIZABLE. Both runs pass their profile-specific gates, but together they do not meet the two-hour duration. See [15m](results/phase7d-chaos-standard-15m.md), [1h](results/phase7d-chaos-standard-1h.md), and the [revision/timing context](results/phase7d-investigation.md). |
| 6 | Crash recovery at every WAL and snapshot write step | **PASS** | Snapshot-step recovery is exercised by `crashAtEverySnapshotDurabilityStepRecoversAnIntactBoundary`. `truncationAtEveryByteOffsetRecoversTheLongestValidRecordPrefix` asserts exact term, vote, and log recovery at every byte offset; `crcCorruptionTruncatesAtCorruptRecordAndKeepsEarlierRecords` verifies the valid prefix before a corrupted CRC. These are application-level recovery tests, not host power-loss evidence. See [WalStorageTest.java](../storage/src/test/java/io/raftkv/storage/WalStorageTest.java). |
| 7 | `raft-core` has no I/O, threads, or real clock | **PASS** | The core is event-driven and receives `Clock`, `Transport`, `Storage`, and `RandomSource` as interfaces; it does not create threads or consult a system clock. `ByteArrayOutputStream` use is in-memory serialization. See [RaftNode.java](../raft-core/src/main/java/io/raftkv/core/RaftNode.java). |
| 8 | At least 150 tests and at least 85% core line coverage | **FAIL** | The final full suite contained 111 tests (107 passed, 4 skipped, 0 failed). JaCoCo measured `raft-core` at 86.00% line / 68.15% branch, `storage` at 84.62% / 58.78%, and `checker` at 92.95% / 84.53%. The core line threshold is met, but 111 is below the separate 150-test requirement. See [coverage evidence](results/phase8b-coverage.md). |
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
| Tracked file inventory | 309 tracked files, 35.77 MiB total; largest tracked file is the compressed 5,000-seed history at 12.14 MiB. No tracked file exceeds 50 MB. |
| Generated files tracked | 0 tracked `build/`, `dist/`, or `node_modules/` paths. |
| Full local folder size | 0.90 GiB across 8,806 files at this Phase 8b audit, including local caches and `.git`. The `.git` directory was 310.08 MiB; its largest pack was 196.97 MiB. Two pre-existing ignored Gradle cache JARs exceeded 50 MB. These user-local files were preserved, not deleted. |
| License | **Missing.** No license was selected or added; redistribution terms remain unspecified. |
| npm install / audit | `npm audit --omit=dev` reported zero production vulnerabilities. `npm audit fix` without `--force` exited 1 with three high-severity development-tool advisories (Playwright and Vite); fixes are outside exact-pinned dependency ranges. No manifest changes or force upgrade. Dashboard build passed; Playwright passed 2 tests and skipped the opt-in live-cluster test using the existing D: browser cache. See [dashboard audit](results/phase8b-dashboard-audit.md). |
| Prompt file | `docs/COPILOT_MASTER_PROMPT.md` was absent from the checkout; the supplied SPEC and user requirements were used. |

The final outcomes are mixed by design: completed Phase 8 documentation and
verification do not convert the remaining `FAIL` or `NOT RUN` criteria into passes.

# Architecture Decisions

Each decision has an individual record in [`docs/adr/`](adr/). The evidence and investigation notes remain below.

| ID | Decision | Record |
|---|---|---|
| ADR-0001 | Pure Raft Core | [record](adr/adr-0001-pure-raft-core.md) |
| ADR-0002 | Election Safety Mutation Hook | [record](adr/adr-0002-election-safety-mutation-hook.md) |
| ADR-0003 | WAL Record Format | [record](adr/adr-0003-wal-record-format.md) |
| ADR-0004 | Dedupe in Replicated State | [record](adr/adr-0004-dedupe-in-replicated-state.md) |
| ADR-0005 | Whole-Log-Rewrite WAL | [record](adr/adr-0005-whole-log-rewrite-wal.md) |
| ADR-0006 | Per-Node Event-Loop Ownership | [record](adr/adr-0006-per-node-event-loop-ownership.md) |
| ADR-0007 | ReadIndex Round Context | [record](adr/adr-0007-readindex-round-context.md) |
| ADR-0008 | gRPC Envelope for Initial Runtime | [record](adr/adr-0008-grpc-envelope-for-initial-runtime.md) |
| ADR-0009 | Pre-Vote Across Divergent Terms | [record](adr/adr-0009-pre-vote-across-divergent-terms.md) |
| ADR-0010 | Append-Only WAL and Snapshot Compaction | [record](adr/adr-0010-append-only-wal-and-snapshot-compaction.md) |
| ADR-0011 | Per-Key Linearizability Search | [record](adr/adr-0011-per-key-linearizability-search.md) |
| ADR-0012 | Log Indexing During Snapshot Compaction | [record](adr/adr-0012-log-indexing-during-snapshot-compaction.md) |
| ADR-0013 | Long-Isolation Unknown-Outcome Probe | [record](adr/adr-0013-long-isolation-unknown-outcome-probe.md) |
| ADR-0014 | Injected Vote Log-Freshness Policy | [record](adr/adr-0014-injected-vote-log-freshness-policy.md) |
| ADR-0015 | Preserve Static Peer Addresses During Partition Healing | [record](adr/adr-0015-preserve-static-peer-addresses-during-partition-healing.md) |
| ADR-0016 | Gate Chaos Results on Completed Fault Coverage | [record](adr/adr-0016-gate-chaos-results-on-completed-fault-coverage.md) |
| ADR-0017 | Keep the Former Leader Stopped During the Local-Read Probe | [record](adr/adr-0017-keep-the-former-leader-stopped-during-the-local-read-probe.md) |
| ADR-0018 | Bound Linearizability Searches and Check the Decisive Mutation Witness | [record](adr/adr-0018-bound-linearizability-searches-and-check-the-decisive-mutation-witness.md) |
| ADR-0019 | Keep Dashboard Telemetry Outside the Raft Core | [record](adr/adr-0019-keep-dashboard-telemetry-outside-the-raft-core.md) |
| ADR-0020 | Isolate Benchmark Client Identity and Restore Failover Targets | [record](adr/adr-0020-isolate-benchmark-client-identity-and-restore-failover-targets.md) |
| ADR-0021 | Use a Sound Tiered Chaos-History Check | [record](adr/adr-0021-use-a-sound-tiered-chaos-history-check.md) |
| ADR-0022 | Profile-Specific Chaos Event Gates | [record](adr/adr-0022-profile-specific-chaos-event-gates.md) |
| ADR-0023 | Explicit Large Budget for Simulator Histories | [record](adr/adr-0023-explicit-large-budget-for-simulator-histories.md) |
| ADR-0024 | Configurable Compose Network and Host Ports | [record](adr/adr-0024-configurable-compose-network-and-host-ports.md) |
| ADR-0025 | Exclude Generated Artifacts from Docker Context | [record](adr/adr-0025-exclude-generated-artifacts-from-docker-context.md) |

## Mutation Test Results

The consolidated mutation matrix, including Phase 5 checker classifications and observed
mutated/fixed runs, is maintained in [docs/results/mutation-table.md](./results/mutation-table.md).

## Phase 7b Latency and Outcome Classification

- **Evidence:** The single-request local gRPC trace showed PUT AppendEntries dispatched at 16.394 ms after receipt, follower acknowledgement at 35.242 ms, and reply at 36.018 ms. The GET ReadIndex AppendEntries were dispatched immediately as the round began; its follower acknowledgement was at 14.448 ms and reply at 15.176 ms.
- **Decision:** Do not change Raft-core replication or ReadIndex timing based on the 50 ms heartbeat hypothesis. Both paths dispatch their request rounds directly; periodic heartbeat ticks are not gating these paths. Keep ambiguous generic gRPC transport failures (including `UNAVAILABLE`) as outcome-unknown; only failures with evidence of non-delivery and explicit application rejection responses are definite failures.
- **Chaos checker budget:** Align the chaos run's bounded search with the simulator at 4,096 operations/key, 25,000 explored states, and 10 seconds. Keep `INCONCLUSIVE` a run failure; do not treat budget exhaustion as a pass.
- **Repeat-run isolation:** Start each `chaos/run.sh` execution by removing only the named volumes for its selected Compose project. Reusing the prior project volumes let election state accumulate between runs and caused the retry to fail during initialization; clean state is required for comparable stage runs.
- **Limits and outcomes:** The trace values are single in-process samples, not distributions. The clean 1m diagnostic run passed at 88/179 unknown (49.16%). The clean 15m run failed acceptance: 1,301/2,361 unknown (55.10%), only 305/450 minimum acknowledged writes, and the checker returned `INCONCLUSIVE` at its 25,000-state/10-second budget. See [Phase 7b evidence](./results/phase7b-investigation.md); no successful linearizability claim is made for the 15m history.

## Phase 7c Investigation (Acceptance Failed)

- **Outcome classification:** Keep a generic gRPC transport failure ambiguous unless there is evidence the call could not have been delivered. A local call refused before handler receipt was definitely not delivered; shutdown after handler receipt produced `CANCELLED` and remains outcome-unknown; an injected post-receipt `UNAVAILABLE` also remains unknown. See the focused `RaftKvClientOutcomeTest`.
- **Unknown reads:** Exclude outcome-unknown GETs from linearizability search; they have no result and impose no sequential-state constraint. Do not preserve a rejection verdict when the only witness is a read changed to unknown. Keep the write-only contradictory-CAS regression as a rejected history.
- **Latency:** Do not change replication or ReadIndex timing; the instrumented sample showed a 36.018 ms PUT and 15.176 ms GET server-receipt-to-reply path with no 50 ms heartbeat-tick gate. Five-run host-mapped versus Docker-network measurements showed similar GET latency and modestly lower Docker-network PUT latency, but an initial host PUT sample was not reproducible. Client channels are reused, leader hints are followed, and no custom TCP settings are configured; no code-level cause was isolated, so no optimization was made.
- **Chaos result:** The two completed HEAD 5-minute trials failed acceptance with 121 and 142 acknowledged writes and checker exhaustion at 25,000 states. A third trial failed its post-workload stable-leader check (n1/n3 at term 77, commit/applied index 280; n2 unavailable). Because logs and volumes were removed before preservation, that failure's cause is unknown. Do not treat any of these results as passing evidence; do not infer a Raft bug without a preserved trace. Details are in [Phase 7c evidence](./results/phase7c-investigation.md).
- **Partition reconnect fix:** On Windows, process argument parsing removed quotes around a Compose network name inside a Docker Go-template expression, causing the name to be interpreted as a template function. Use a raw-string literal for the network key and keep a regression test for the exact template. The focused test and 12-test chaos suite passed; the reconnect-fixed 15-minute run completed all 85 partition/heal events and post-run `tc` checks showed `noqueue`. Its acceptance still failed (372/450 acknowledged-write minimum and checker INCONCLUSIVE at 25,000 states), so the fix is not evidence that the broader chaos stage passes. See [the run report](./results/phase7c-chaos-15m-reconnect-fix.md).
- **Chaos outcome:** The reconnect-fixed 1-hour run completed all 2,028 events with no incomplete event and post-run qdiscs at `noqueue`; nodes converged at term 885/index 3297. It failed unchanged acceptance gates: 1,122/1,800 acknowledged writes and checker INCONCLUSIVE at 25,000 states. The 15-minute run likewise failed its write minimum and checker budget. Neither run establishes zero lost acknowledged writes. See both duration reports and [the Phase 7c evidence](./results/phase7c-investigation.md).
- **Scope:** Phase 7c evidence is recorded, but its chaos stages did not pass acceptance; later Phase 7d, 7e, and 7f work superseded the phase-level stop.

## Phase 8 Clean-Clone Verification

- **Evidence:** The fresh D: clone at `a8cb112` built and passed its 500-seed Gradle test suite (102 tests: 100 passed, 2 skipped, 0 failed). Compose built a 1.15 MB context and reached three ready nodes with one leader in 1m 11.49s. Dashboard install/build/dev and a five-run benchmark smoke also completed; see the [clean-clone report](./results/phase8-clean-clone.md).
- **Decision:** Preserve missing evidence as a gap rather than turning a configured CI job into a CI pass. The 10,000-seed nightly job is configured but was not run; no changes were pushed. A follow-up audit found zero production dependency vulnerabilities but three high-severity development-tool advisories; the non-forced fix cannot move the exact-pinned versions to the available patched versions.
- **Limitations at clean-clone stage:** The initial [SPEC section 13 audit](./PHASE8-AUDIT.md) marked the WAL byte-prefix evidence incomplete; Phase 8b below supersedes that finding with exact recovery assertions. At that stage, no license had been selected, and no demo GIF or screen recording was present; a later follow-up adopted MIT (see [LICENSE](../LICENSE)).

## Phase 8b Verification

- **Simulation:** The capped 10,000-seed run completed successfully in 43m 11s, checking 10,000 histories and 1,834,499 client operations with 40,399 outcome-unknown calls and 0 violations. The 26,959,746-byte gzip history covers seeds 1–10,000 and contains 1,834,499 data rows. See the [run report](./results/phase5-linearizability-results-10000.md).
- **Mutations:** Add the double-vote and prior-term-commit faults through injected `RaftNode` policies, not fabricated histories. Each 500-seed run stops on the expected safety invariant; seeds not reached by the checker are marked `not-run`. Election Safety detected double voting in 476/500 seeds (first 1); the Current-Term Commit Rule detected prior-term commit in 261/500 scenarios (first 2). The prior-term scenario starts with 300 term-1 entries so batching can acknowledge the old-term prefix before the current-term no-op commits. Full per-seed evidence is in the [mutation table](./results/mutation-table.md).
- **WAL recovery:** For every byte offset through a four-record fixture, recovery must exactly match the longest complete valid prefix and truncate to that prefix. A separate corrupted-CRC case keeps the earlier valid records. These tests establish application recovery behavior only; they do not prove survival of host power loss or WSL2/Docker storage failure.
- **Coverage:** The full capped Gradle suite passed 111 tests (107 passed, 4 skipped, 0 failed). JaCoCo measured line/branch coverage at 86.00%/68.15% for `raft-core`, 84.62%/58.78% for `storage`, and 92.95%/84.53% for `checker`. Core line coverage clears 85%, but the section-13 criterion remains failed because 111 tests are fewer than 150. See [coverage evidence](./results/phase8b-coverage.md).
- **Dashboard:** Production audit found 0 vulnerabilities; the full audit and non-force fix attempt leave three high-severity Playwright/Vite development advisories because fixes are outside exact-pinned ranges. The build passed; the default Playwright run passed 2 tests and skipped the opt-in live-cluster case using the existing D: browser cache. See the [dashboard report](./results/phase8b-dashboard-audit.md).
- **License:** Selected MIT for the repository; the standard text and copyright are in [LICENSE](../LICENSE). This administrative distribution decision does not change runtime behavior.

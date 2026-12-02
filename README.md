# RaftKV

RaftKV is a Java 17, three-node Raft key-value store with a deterministic simulator, a
linearizability checker, a Docker chaos harness, and a React operations dashboard.


[![CI](https://github.com/AbhishekU007/RaftKV/actions/workflows/ci.yml/badge.svg)](https://github.com/AbhishekU007/RaftKV/actions/workflows/ci.yml)
![Measured simulation evidence](https://img.shields.io/badge/measured%20simulation-10%2C000%20seeds%20%7C%200%20violations-blue)

![App Demo](./docs/Animation.gif)

> The CI badge shows the live remote workflow status; CI for this local revision is
> **PENDING** because no Actions run for it has been observed.

## Project Architecture

```mermaid
flowchart LR
    C["Clients / Dashboard"]
    C -->|gRPC| N1
    C -->|HTTP / gRPC| N2
    C -->|gRPC| N3

    subgraph Cluster["3-node Raft cluster"]
        N1["n1<br/>Raft core + KV state machine<br/>WAL + snapshots"]
        N2["n2<br/>Raft core + KV state machine<br/>WAL + snapshots"]
        N3["n3<br/>Raft core + KV state machine<br/>WAL + snapshots"]
    end

    N1 <-->|AppendEntries / votes / snapshots| N2
    N2 <-->|AppendEntries / votes / snapshots| N3
    N1 <-->|AppendEntries / votes / snapshots| N3

    N1 --> M["Prometheus metrics / JSON events"]
    N2 --> M
    N3 --> M
    M --> G["Grafana"]
    M --> D["React dashboard"]
```



## Measured results

Measurements below are from the committed reports; they are not performance targets.
The host was a Windows laptop (AMD Ryzen 7 5800H, 16.47 GB host RAM) running Docker
Desktop/WSL2 with 2 Docker CPUs and 4,108,050,432 bytes (about 3.83 GiB) available
to Docker. Docker data was on a D: NTFS SSD/NVMe volume. All cluster measurements were
single-host.

| Measure | Result | Evidence |
|---|---:|---|
| Unmutated deterministic simulation | 10,000 histories, 1,834,499 operations, 40,399 unknown outcomes, 0 linearizability violations | [10,000-seed report](docs/results/phase5-linearizability-results-10000.md) |
| Phase 6 unmutated chaos | 2 h + 131 ms across four runs; 19,142 operations; 6,364 acknowledged writes; 0 lost acknowledged writes | [Phase 6 reports](docs/PROGRESS.md) |
| One-client GET | 197.603 ops/s median; p50 4.987 ms; p99 7.756 ms | [Benchmark methodology and results](docs/BENCHMARKS.md) |
| One-client PUT | 27.787 ops/s median; p50 35.005 ms; p99 48.125 ms | [Benchmark methodology and results](docs/BENCHMARKS.md) |
| 100 leader kills | Time to first successful write: p50 634.473 ms; p99 1,451.466 ms | [Benchmark methodology and results](docs/BENCHMARKS.md) |

These are measured results on this setup, not comparisons with other systems.

## Quick start (Windows PowerShell)

Prerequisites: Java 17, Docker Desktop, Node.js/npm for the dashboard, and a free
Docker subnet and host ports. This example uses a separate subnet and high host ports
so it can coexist with another local RaftKV project. Run from the repository root.

```powershell
$env:RAFTKV_SUBNET = "172.31.0.0/24"
$env:RAFTKV_N1_IP = "172.31.0.11"
$env:RAFTKV_N2_IP = "172.31.0.12"
$env:RAFTKV_N3_IP = "172.31.0.13"
$env:RAFTKV_N1_GRPC_HOST_PORT = "27001"
$env:RAFTKV_N2_GRPC_HOST_PORT = "27002"
$env:RAFTKV_N3_GRPC_HOST_PORT = "27003"
$env:RAFTKV_N1_HTTP_HOST_PORT = "28001"
$env:RAFTKV_N2_HTTP_HOST_PORT = "28002"
$env:RAFTKV_N3_HTTP_HOST_PORT = "28003"
$env:RAFTKV_N1_EVENTS_HOST_PORT = "29001"
$env:RAFTKV_N2_EVENTS_HOST_PORT = "29002"
$env:RAFTKV_N3_EVENTS_HOST_PORT = "29003"

.\gradlew.bat build --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2"
.\gradlew.bat test -PsimulationSeeds=500 --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2"
docker compose -p raftkv-demo -f deploy/docker-compose.yml up --build -d
docker compose -p raftkv-demo -f deploy/docker-compose.yml ps
```

To enable dashboard fault controls, set `$env:RAFTKV_ENABLE_ADMIN = "true"` before
`docker compose up`. Admin controls are off by default. To stop only this project:

```powershell
docker compose -p raftkv-demo -f deploy/docker-compose.yml down
```

The named data volumes are retained by `down`; add `-v` only when intentionally
discarding this project's persisted data.

### Dashboard

In another PowerShell terminal from the repository root, use the same `VITE_RAFT_NODES`
value and run:

```powershell
$env:VITE_RAFT_NODES = "http://localhost:28001,http://localhost:28002,http://localhost:28003"
Push-Location dashboard
npm ci
npm run build
npm run dev
```

Open `http://127.0.0.1:3000`. Six dashboard screens and admin-gated fault controls are
implemented. The live Playwright test killed n1 from the UI and observed n2 elected at
a higher term; see [the E2E evidence and screenshots](docs/results/phase7-dashboard-election-e2e.md).

### Small benchmark smoke run

With the cluster running, execute this from the repository root. This short
five-run smoke check is not a published performance result:

```powershell
.\gradlew.bat :bench:installDist --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2"
.\bench\build\install\bench\bin\bench.bat load --scenario read-only --endpoints 127.0.0.1:27001,127.0.0.1:27002,127.0.0.1:27003 --clients 1 --duration 1 --warmup 1 --runs 5
```

The runner writes raw JSON and a Markdown summary under `docs/results/bench/`. Published
benchmark methodology, five-run summaries, and caveats are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Design

The consensus core is event-driven and uses injected clock, timer, transport, storage,
random-source, and state-machine interfaces. The server owns I/O and drives each core
instance from a single-threaded event loop. Replicated writes are persisted before
dependent replies; linearizable reads use ReadIndex and wait for local apply.

See [the architecture overview](docs/ARCHITECTURE.md), [protocol and durability notes](docs/PROTOCOL.md),
and the [ADR index](docs/DECISIONS.md).

## Testing and evidence

The checked-in default test setting is 500 deterministic faulted histories. A local
10,000-seed run checked 10,000 histories and found 0 violations; the nightly GitHub
Actions workflow is configured for the same count, but has not yet been observed
running. Do not treat the configuration as evidence that the nightly job passed.

The latest full Gradle suite ran 111 tests: 107 passed, 4 skipped, and 0 failed.
JaCoCo measured `raft-core` line coverage at 86.00%; the suite remains below the
SPEC's separate 150-test target. The latest recorded Docker integration test passed
1/1. The measured 10,000-seed simulation, coverage breakdown, and focused
production-path mutation outcomes are recorded in the
[simulation results](docs/results/phase5-linearizability-results-10000.md),
[coverage report](docs/results/phase8b-coverage.md), and
[mutation table](docs/results/mutation-table.md).

The historical Phase 6 evidence includes 2 h + 131 ms of passing runs, but it predates
the current standard-profile code. The HEAD-era standard runs at `ba4ea6d` total
1 h 15 m, so they do not satisfy the section-13 two-hour duration requirement, even
though both individual standard runs pass their profile-specific gate. Stress runs on
this host sometimes returned checker `INCONCLUSIVE` at the configured search budget;
`INCONCLUSIVE` is a failure, not a pass. Saved standard-profile results were
re-evaluated against the schedule-derived gate introduced after the first standard run
(ADR-0022). See [progress and phase evidence](docs/PROGRESS.md).

## Bugs found by test tooling

| Bug | How it was found | Regression evidence |
|---|---|---|
| Leader did not count its own new entry in `matchIndex` | Focused commit-progress test | `leaderCountsItsOwnNewEntriesAndIgnoresStaleFollowerProgress` |
| Successful AppendEntries reply exposed the wrong matched index | Reply-contract test | `successfulAppendEntriesReplyReportsMatchedIndexForLeaderProgress` |
| Pre-Vote blocked a candidate several terms ahead after leader contact expired | Deterministic liveness regression | `preVoteAllowsCandidateSeveralTermsAheadAfterLeaderContactExpires` |
| Snapshot-relative list offset was used as an absolute Raft index | Post-snapshot write regression | `writeAfterSnapshotUsesTheAbsoluteLogIndex` |
| WAL start index was wrong while snapshot compaction was pending | Leader Completeness invariant regression | `leaderCompletenessUsesWalStartWhileSnapshotCompactionIsPending` |
| Chaos partition healing could reconnect a node at a Docker-assigned address rather than its configured peer address | Reproduced leader-discovery failure | `partitionReconnectPreservesTheContainerAddressAndAlias` |
| Windows argument quoting broke Docker network-address inspection | Windows-specific test | `inspectNetworkAddressUsesRawStringLiteralForWindowsProcessArguments` |
| A partition could remain applied after a nemesis action threw | Cleanup-path regression | `healsPartitionWhenDisconnectAppliesThenThrows` |
| An interrupted nemesis action could be counted as completed | Event-gate unit test | `interruptedNemesisActionsAreNotCountedAsCompleted` |
| An acknowledged write could be missing from the recovered post-heal state | Deliberate dropped-write harness check | `rejectsAcknowledgedWriteMissingFromPostHealState` |
| Distinct workload writes could reuse a value and hide a stale read | Workload validation test | `requiresUniqueValuesForDistinctWorkloadWrites` |
| Post-run node configuration was not always checked | Harness postcondition test | `postRunAddressAssertionRequiresAllConfiguredNodeIps` |
| Bounded checker exhaustion could be mistaken for a verdict | Checker-budget regression after a 827-operation history exhausted a 256 MiB heap | `failsAcceptanceForInconclusiveHistoryChecks` and checker budget tests |
| A 5-second election test required a leader at the final sample even though seed 2531 elected one earlier | Trace review showed the term-2 leader was displaced by a late term-3 campaign | `seed2531ElectsBeforeFiveSeconds` and `seed2531FiveSecondTraceIsRecorded` |

The random five-minute chaos workload alone did not detect the local-read mutation;
the mutation was detected by a deterministic failover/read probe. See the explicit
[mutation scope report](docs/results/phase6-chaos-mutated-local-read.md).

## Benchmarks

Five-run median and spread, warm-up, machine configuration, and raw-result links are in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md). The 64-client closed-loop p99 is saturated-load
latency. Measurements were taken on one host. The benchmark improvement after the
WAL-index fix is measured, but its cause is unproven because no matching run was made at
the commit before `703d1e2`.

## Chaos

The Docker harness runs concurrent clients against three nodes and injects kill/restart,
pause/resume, partition/heal, latency, packet-loss, and restart-all faults. It checks
acknowledged writes, final state, and recorded histories. The standard-profile 15-minute
and one-hour reports pass the per-profile event gate on re-evaluation; the aggressive
stress profile has produced checker-inconclusive histories on this hardware.

## Limitations and non-goals

- Tests and benchmarks ran on a single host; they do not model independent machines or
  network paths.
- Docker Desktop/WSL2 fsync is not a native power-loss guarantee. No power-loss test was run.
- The stress-profile workload can produce checker-inconclusive histories within the
  available memory and search budget.
- Standard-profile evidence was re-evaluated against a per-profile gate defined after
  its first run; see ADR-0022.
- The local-read chaos mutation was detected by a deterministic probe, not the random workload.
- The unexplained client/server PUT latency gap has not been attributed to a cause.
- The benchmark improvement's cause is unproven.
- **TBD (not measured):** recovery with one million keys; snapshot catch-up from 100,000
  entries behind; real-cluster scaling beyond three nodes; WAL with fsync disabled; and
  post-WAL-index-fix JMH results. These cases have no corresponding recorded run.
- **TBD (not measured):** a demo GIF and a three-minute screen recording. No media was
  created or found in the repository.
- No comparison with etcd or any other system is made.
- `npm audit --omit=dev` reports no production dependency vulnerabilities. The full
  audit reports three high-severity development-tool advisories (Playwright and Vite);
  `npm audit fix` without `--force` could not update the exact-pinned versions because
  the available fixes are outside their declared ranges. No force upgrade was applied.
  The dashboard build passed and Playwright's default suite passed 2 tests with the
  opt-in live-cluster test skipped; see the [dependency audit](docs/results/phase8b-dashboard-audit.md).
- This is a correctness-first reference project, not a production database. It has no
  Byzantine fault tolerance, TLS, peer authentication, dynamic membership, or
  cross-datacenter optimization.

The item-by-item evidence and remaining gaps are in the [Phase 8 audit](docs/PHASE8-AUDIT.md).

## License

Licensed under the [MIT License](LICENSE).

# Phase 7c Investigation (Acceptance Failed)

This records measured Phase 7c work and its failed acceptance gates. No Phase 8
work was started.

## Git and cluster recovery

The prior Phase 7b check recorded 5 remote-only commits. The current checked
refs still contain the same five remote-only commits listed below. No push,
pull, merge, rebase, or fetch was performed in this continuation; the local
branch was not integrated with the remote branch.

The five remote-only commits (author: Abhishek Upadhyay) are:

| Hash | Date | Subject | Changed files |
|---|---|---|---|
| `fca03f1843db5789fcf176ee2d76bc147e0285c2` | 2026-11-30T17:04:09+05:30 | `test(sim): add long-isolation write probe` | `docs/DECISIONS.md`, `docs/PROGRESS.md`, `docs/results/mutation-table.md`, `docs/results/phase5b-long-isolation-probe-500.csv`, `docs/results/phase5b-long-isolation-probe-500.md`, `sim/src/main/java/io/raftkv/sim/ElectionSimulation.java`, `sim/src/test/java/io/raftkv/sim/Phase5bLongIsolationProbeTest.java` |
| `190d389e0ca3ce84894a77eeb4fbcefb1a83e99f` | 2026-11-30T17:09:46+05:30 | `test(sim): inject vote freshness mutation` | `docs/DECISIONS.md`, `docs/PROGRESS.md`, `docs/results/mutation-table.md`, `docs/results/phase5b-vote-freshness-index-only-500.csv`, `docs/results/phase5b-vote-freshness-index-only-500.md`, `raft-core/src/main/java/io/raftkv/core/LogFreshnessPolicy.java`, `raft-core/src/main/java/io/raftkv/core/RaftNode.java`, `sim/src/main/java/io/raftkv/sim/ElectionSimulation.java`, `sim/src/main/java/io/raftkv/sim/SimulationMutation.java`, `sim/src/test/java/io/raftkv/sim/Phase5bMutationTest.java`, `sim/src/test/java/io/raftkv/sim/Phase5bVoteFreshnessMutationTest.java` |
| `84c40ae6fb71d27c945ee97e1f265fcbfb249adb` | 2026-12-01T01:32:58+05:30 | `fix(server): use absolute log index after compaction` | `server/src/main/java/io/raftkv/server/RaftNodeHost.java`, `server/src/test/java/io/raftkv/server/Phase3FailureRecoveryIntegrationTest.java` |
| `c9496f6c0c44f932decfe48879e7099a88c1b183` | 2026-12-01T01:33:39+05:30 | `test(chaos): add end-to-end Docker fault harness` | `.gitattributes`, `Dockerfile`, `chaos/build.gradle.kts`, `chaos/docker-compose.override.yml`, `chaos/run.sh`, `chaos/src/main/java/io/raftkv/chaos/ChaosHarness.java`, `chaos/src/test/java/io/raftkv/chaos/ChaosHarnessTest.java`, `deploy/docker-compose.yml` |
| `bbe4756a86146b0870873ea22563aa11db0b169c` | 2026-12-01T01:33:56+05:30 | `docs(chaos): record Phase 6 run results` | `docs/DECISIONS.md`, `docs/PROGRESS.md`, `docs/results/phase6-chaos-15m-events.csv`, `docs/results/phase6-chaos-15m-history.csv`, `docs/results/phase6-chaos-15m.md`, `docs/results/phase6-chaos-1h-events.csv`, `docs/results/phase6-chaos-1h-history.csv`, `docs/results/phase6-chaos-1h.md`, `docs/results/phase6-chaos-1m-events.csv`, `docs/results/phase6-chaos-1m-history.csv`, `docs/results/phase6-chaos-1m.md`, `docs/results/phase6-chaos-44m-events.csv`, `docs/results/phase6-chaos-44m-history.csv`, `docs/results/phase6-chaos-44m.md` |

Recommendation: keep both commit lines separate and review the remote-only
changes against local equivalents before a deliberate integration decision.
No integration or push was performed.

The preserved `raftkv-chaos` diagnostic cluster had previously been observed
with no `tc` qdisc rules, all three configured peer IPs, and a converged
term-204 leader/follower set at commit/applied index 820. That did not recreate
the earlier reported term-3545 condition. During the third HEAD 5-minute
comparison, the final stable-leader check instead observed n1 as leader and n3
as follower at term 77 and commit/applied index 280, while n2 returned an RPC
error. The harness threw before writing a run report. The trial wrapper then
removed that isolated comparison project's containers and volumes before
collecting container logs; therefore this run does not establish whether the
cause was a server liveness defect or an outstanding fault, and its operation
and nemesis counts are unavailable. Do not treat it as a pass or as a complete
comparison sample.

The main worktree contains the fault-cleanup fix: fault state is registered
before Docker mutations, restoration is idempotent, and a regression test
covers a partition that takes effect before the action throws. A later
Windows-specific defect in the Docker network-inspection template caused the
15-minute rerun's partition heal to fail: Windows argument processing removed
the quotes around the Compose network name, so Docker's Go template parsed the
name as a function (`function "p7c15mfix_default" not defined`). The template
now uses a Go raw-string literal. The focused
template regression test and full `:chaos:test` suite passed (12 tests), and a
real 15-minute workload completed 85 partition/heal events without an
incomplete nemesis event. This does not diagnose the separate term-77 failure
above.

An initial current-code 15-minute startup attempt was invalid, not a chaos
trial. I set Compose's gRPC host mappings to 17111-17113, while
`ChaosHarness` connects to the hard-coded host ports 7001-7003. Its initial
leader check consequently reported RPC errors for all three nodes before the
workload began. The saved Docker logs show the nodes themselves elected n1 at
term 2 and committed index 1; all three HTTP status endpoints returned 200,
the container IPs matched 172.30.0.11/.12/.13, and `tc qdisc show` reported
`noqueue` on each node. The corrected rerun leaves the gRPC host mappings at
the harness defaults. This was a command/configuration mismatch, not evidence
of a Raft liveness failure.

## Clean-volume comparison

All completed trials used seed `90440306281302` and a three-node cluster. The
baseline is `bbe4756`; HEAD is `4a5a31b`. Unknown percentage is unknown
operations divided by all recorded client operations.

| Revision | Duration / trial | Acknowledged writes | Unknown | Checker / result |
|---|---|---:|---:|---|
| `bbe4756` | 1m r1 | 54 | 78/181 (43.09%) | 0 recorded violations |
| `bbe4756` | 1m r2 | 58 | 70/179 (39.11%) | 0 recorded violations |
| `bbe4756` | 1m r3 | 63 | 63/179 (35.20%) | 0 recorded violations |
| `4a5a31b` | 1m r1 | 59 | 75/178 (42.13%) | PASS; 177 states |
| `4a5a31b` | 1m r2 | 53 | 77/179 (43.02%) | FAIL; checker INCONCLUSIVE at 25,000 states |
| `4a5a31b` | 1m r3 | 48 | 73/178 (41.01%) | PASS; 166 states |
| `bbe4756` | 5m r1 | 287 | 321/815 (39.39%) | 0 recorded violations |
| `bbe4756` | 5m r2 | 291 | 295/808 (36.51%) | 0 recorded violations |
| `bbe4756` | 5m r3 | 297 | 303/810 (37.41%) | 0 recorded violations |
| `4a5a31b` | 5m r1 | 121 | 435/811 (53.64%) | FAIL; INCONCLUSIVE at 25,000 states; write/event minima missed |
| `4a5a31b` | 5m r2 | 142 | 429/811 (52.90%) | FAIL; INCONCLUSIVE at 25,000 states; write/event minima missed |
| `4a5a31b` | 5m r3 | unavailable | unavailable | FAIL; post-workload stable-leader check failed; no report was produced |
| current code | 15m reconnect-fix | 372 | 1,130/2,395 (47.18%) | FAIL; checker INCONCLUSIVE at 25,000 states; write minimum missed (372/450) |
| current code | 1h reconnect-fix | 1,122 | 5,151/9,493 (54.26%) | FAIL; checker INCONCLUSIVE at 25,000 states; write minimum missed (1,122/1,800) |

The two completed HEAD 5-minute reports are [r1](./phase7c-head-5m-r1.md)
and [r2](./phase7c-head-5m-r2.md). Individual 1-minute reports and CSVs are
stored as `phase7c-bbe-*` and `phase7c-head-1m-*` in this directory.
The baseline 5-minute reports and raw CSVs are also preserved as
`phase7c-bbe-5m-r1` through `r3`. The HEAD 5-minute r3 trial has no report or
CSV because the harness failed its final leader check before report generation.

These observations show a substantial increase in unknown rate and fewer
acknowledged writes in the two completed HEAD 5-minute trials, but do not
identify the cause. The checker budget was exhausted in both trials, and the
third trial did not produce its history. No server-side regression is
concluded from these incomplete results.

## Unknown outcomes and checker behavior

The updated client diagnostics retain the gRPC status description and cause
chain. The focused server tests establish:

- A connection refused before handler receipt is classified as definitely not
  delivered.
- Shutting the server down after the handler has received a call yields
  `CANCELLED` in this local test and remains outcome-unknown.
- An injected `UNAVAILABLE` after handler receipt, with a description, remains
  outcome-unknown.
- An application-level `NOT_LEADER` or `UNAVAILABLE` response is a definite
  rejection.

The updated checker drops outcome-unknown GETs before search because an open
read with no result constrains no sequential execution. The failed 15-minute
history remained `INCONCLUSIVE` at 25,000 explored states both before and after
this filter; dropping unknown GETs did not resolve the write-search explosion.

The requested requirement that the verdict remain rejected for all 20
hand-written bad histories after randomly turning completed GETs into unknown
cannot hold soundly: at least one bad history's only violation witness is a
completed stale GET, and making that read open-ended removes that constraint.
Tests continue to accept all 55 known-good histories after unknown-GET
conversion, check this witness-removal behavior, and ensure a write-only
contradictory-CAS history remains rejected.

## Earlier server-stage trace

The earlier single in-process sample measured 36.018 ms from server receipt to
PUT reply and 15.176 ms for GET. It showed direct AppendEntries and ReadIndex
dispatch rather than a wait for the 50 ms heartbeat tick; see the detailed
[Phase 7b trace](./phase7b-investigation.md). These are single samples, not a
latency distribution.

## Test and acceptance evidence

Under low JVM caps, `:chaos:test` passed 12 tests, `:checker:test` passed 10,
and the focused `RaftKvClientOutcomeTest` passed 7. A full multi-module test
attempt could not complete the server test process because the Windows paging
file was too small for JVM native memory allocation; the focused outcome suite
subsequently passed with stricter memory caps. A final combined rerun of the
three changed modules failed before assertions ran: Gradle test executors could
not reserve even the configured 128 MiB heap (`Could not reserve enough space
for object heap`). It is recorded as a host resource failure, not as a passing
rerun or a test assertion failure; the individually completed counts above are
the successful test evidence.

The reconnect-fixed [15-minute](./phase7c-chaos-15m-reconnect-fix.md) and
[1-hour](./phase7c-chaos-1h-reconnect-fix.md) reports and raw CSVs are
preserved. The 15-minute run completed all 506 events (85 partition/heal),
passed final reads 8/8, and recovered to term 208/index 913 with no qdisc
rules. The 1-hour run completed all 2,028 events (338 of each type), passed
final reads 8/8, and recovered to term 885/index 3297 with no qdisc rules.
Both failed acceptance: each missed its acknowledged-write minimum and the
complete-history checker returned INCONCLUSIVE at 25,000 states. Neither run
establishes zero lost acknowledged writes; no invariant violation was reported,
but the checker did not finish.

## Client-path latency comparison

The same three-node cluster was used at stable term 885 (leader n2); all qdiscs
were `noqueue`. Each closed-loop sample used one client, five 10-second
measurements, and 30 seconds of discarded warm-up per run. The report files
contain per-run results:

| Path | Operation | p50 median (min–max), ms | p99 median (min–max), ms | Errors / unknown |
|---|---|---:|---:|---:|
| Host-mapped ports, repeat set | GET | 30.169 (30.069–34.936) | 35.683 (35.488–39.945) | 0 / 0 |
| Docker network (`n1:7001`, etc.) | GET | 29.991 (29.984–29.997) | 34.225 (31.314–35.286) | 0 / 0 |
| Host-mapped ports, repeat set | PUT | 202.542 (202.002–203.097) | 205.855 (205.373–213.079) | 0 / 0 |
| Docker network (`n1:7001`, etc.) | PUT | 182.551 (182.116–184.878) | 187.679 (185.094–192.234) | 0 / 0 |

The host-mapped GET and PUT runs are
[GET](./bench/load-read-only-3nodes-1clients-1796148251956.md) and
[PUT repeat](./bench/load-write-only-3nodes-1clients-1796149148409.md); the
Docker-network runs are [GET](./bench/load-read-only-3nodes-1clients-1796148681914.md)
and [PUT](./bench/load-write-only-3nodes-1clients-1796148883751.md). An initial
host-mapped PUT set measured p50/p99 medians 93.074/95.439 ms, but a second
five-run set did not reproduce it; its report is retained
[here](./bench/load-write-only-3nodes-1clients-1796148453810.md). Thus the
network-path difference is small for GET and modest for the repeat PUT
comparison, while that first PUT set is an unexplained outlier. The runs were
sequential, not interleaved, so they do not justify attributing the outlier to
the network path or changing transport settings.

`RaftKvClient` constructs one `ManagedChannel` per node and reuses them across
operations within each benchmark run; explicit `NOT_LEADER` leader hints are
followed. The client uses gRPC plaintext with no custom TCP socket options.
No latency optimization was made because the path results do not isolate a
stable code-level cause.

No Phase 8 work was started.

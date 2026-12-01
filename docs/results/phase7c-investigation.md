# Phase 7c Investigation (Incomplete)

This records measured Phase 7c work. It is not a Phase 7c acceptance report:
the final HEAD 5-minute comparison failed its post-run leader check, and the
requested Docker-network latency comparison and 1-hour run remain incomplete.

## Git and cluster recovery

The local `master` and `origin/master` divergence remains 9 commits ahead and
5 behind. The prior Git check fetched and reported the remote-only commit
details and recommendation in [Phase 7b investigation](./phase7b-investigation.md).
During this continuation, no additional fetch, push, pull, merge, or rebase
was performed.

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
name as a function. The template now uses a Go raw-string literal. The focused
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

The two completed HEAD 5-minute reports are [r1](./phase7c-head-5m-r1.md)
and [r2](./phase7c-head-5m-r2.md). Individual 1-minute reports and CSVs are
stored as `phase7c-bbe-*` and `phase7c-head-1m-*` in this directory.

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

## Latency

The existing host-mapped, one-client, five-run measurements remain the only
end-to-end path measurements: GET p50/p99 44.909/50.478 ms and PUT p50/p99
202.423/217.953 ms. The single in-process stage trace remains one sample, not
a distribution:

| Path / stage | GET | PUT |
|---|---:|---:|
| Host-mapped benchmark p50 | 44.909 ms | 202.423 ms |
| Server receive to reply, in-process trace | 15.176 ms | 36.018 ms |
| Docker-network client benchmark | Not measured | Not measured |

The trace showed direct AppendEntries and ReadIndex dispatch rather than a wait
for the 50 ms heartbeat tick, so that hypothesis was not confirmed. Client
channels are reused; the client follows explicit `NOT_LEADER` hints and rotates
to another node for generic transport failures. No custom TCP socket settings
were found. With no host-versus-Docker-network measurement, the remaining
end-to-end latency was not attributed to a specific network or client-path
cause, and no latency optimization was made.

## Validation and incomplete work

Under low JVM caps, `:chaos:test` passed 11 tests, `:checker:test` passed 10,
and the focused `RaftKvClientOutcomeTest` passed 7. A full multi-module test
attempt could not complete the server test process because the Windows paging
file was too small for JVM native memory allocation; the focused outcome suite
subsequently passed with stricter memory caps.

The reconnect-fixed 15-minute report is [here](./phase7c-chaos-15m-reconnect-fix.md);
its event and history CSVs are preserved alongside it. All 506 recorded
nemesis events completed, final post-heal reads passed 8/8, and post-run
diagnostics showed `noqueue` on all nodes and a converged term-208 cluster at
commit/applied index 913. The run nevertheless failed acceptance: 372 writes
were acknowledged against a 450 minimum, and the checker explored 25,000
states both before and after unknown-GET filtering and returned INCONCLUSIVE.
This is not a checker pass or an observed violation.

The Docker-network latency benchmark remains unmeasured. The 1-hour run is
currently in progress. No Phase 8 work was started. No Phase 7c commits were
made because the requested comparisons and acceptance evidence are incomplete.

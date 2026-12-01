# Phase 7b Investigation

## Git divergence

`git fetch` completed. `master` and `origin/master` share
`1c0ec47 feat(sim): add Phase 5b mutation verification`, then have separate
six- and five-commit lines. The remote-only line is:

| Commit | Subject |
|---|---|
| `fca03f1` | `test(sim): add long-isolation write probe` |
| `190d389` | `test(sim): inject vote freshness mutation` |
| `84c40ae` | `fix(server): use absolute log index after compaction` |
| `c9496f6` | `test(chaos): add end-to-end Docker fault harness` |
| `bbe4756` | `docs(chaos): record Phase 6 run results` |

The local-only line is `2cae6f2`, `27e6ca4`, `461b3aa`, `c63a286`,
`5fb0be1`, and `2d9684c` (Phase 6 hardening and Phase 7). The immediately
preceding Git recovery aborted the in-progress rebase because its todo did not
contain the requested squash; the checked-out branch was restored to
`1c0ec47`. The remote ref was not changed. The six local commits were then
created on that restored branch, so the two lines were not integrated.

No push, pull, merge, or rebase was performed for this investigation.
Recommendation: preserve both lines and review the remote-only fixes against
their local equivalents before choosing a deliberate merge/rebase plan. Do not
push the current `master` while it is 6 ahead and 5 behind.

## Unknown-outcome diagnostics

The previous 1m and 15m reruns only saved the coarse `OTHER` category in their
history CSVs. They contain no exception-class or gRPC-status fields, so those
old histories cannot support a more specific breakdown. The existing client
logic treats a TCP connection-refused cause as definitely not applied,
application `NOT_LEADER`/`UNAVAILABLE` responses as definite failures, and
generic transport statuses such as gRPC `UNAVAILABLE` as ambiguous. A generic
transport error may occur after the server received the RPC; it is retained as
an outcome-unknown operation. No `OTHER` outcomes were reclassified.

The client now records exception class, gRPC status, and root-cause class per
unknown history row and summarizes `OTHER` by those fields in new chaos
reports. The classification tests passed, including a gRPC `UNAVAILABLE`
response emitted after the server received the request: it remains ambiguous.
The test for an application-level `UNAVAILABLE` response confirms it is
recorded as a definite failure.

The Docker daemon recovered and the `iproute2` image rebuild completed. The
rebuilt image was verified with `tc -V` inside n1 (`iproute2-6.19.0`). Docker
reported 2 CPUs and 4,108,050,432 bytes of memory. Runs used the fixed default
seed `90440306281302`; a clean project-volume reset was performed before each
measured run.

| Run | Unknown outcomes | Cause breakdown | Acknowledged writes | Checker | Result |
|---|---:|---|---:|---|---|
| 1m clean ([report](./phase7b-chaos-1m-diagnostics-clean.md)) | 88/179 (49.16%) | timeout 0; refused 0; not-leader 0; OTHER 88, all `StatusRuntimeException / UNAVAILABLE` | 48/30 minimum | LINEARIZABLE; 0 violations; 1,052 states; 8/8 final reads | PASS |
| 15m clean ([report](./phase7b-chaos-15m-diagnostics.md)) | 1,301/2,361 (55.10%) | timeout 25; refused 0; not-leader 0; OTHER 1,276, all `StatusRuntimeException / UNAVAILABLE` | 305/450 minimum | INCONCLUSIVE at 25,000 states/10 seconds; 0 violations reported, not a pass; 8/8 final reads | FAIL |

The clean 1m rate is 10.40 percentage points above its earlier 38.76%
(69/178, all `OTHER`) run. The clean 15m rate is 17.35 points above its
earlier 37.75% (915/2,424; 16 timeout, 899 `OTHER`) run. The earlier CSVs
did not contain exception/status details, so the old `OTHER` rows cannot be
split further. All new `OTHER` unknowns were generic transport
`UNAVAILABLE`; they remain unknown because delivery may have happened before
the transport error. Refused connections and explicit `NOT_LEADER` responses
remain definite failures, not unknowns.

There were two unsuccessful attempts before the final clean 1m run. The [first
1m run report](./phase7b-chaos-1m-diagnostics.md) recorded 44.89% (79/176)
unknown; it failed its 30-write minimum (26 writes) and the then-default
5,000-state checker budget. A retry against the same
persistent volumes failed during initialization (`NOT_LEADER/leader=n1`); the
nodes' accumulated election term was 3,545. The run script now removes only
the selected Compose project's named volumes before a run, and the measured
runs used clean volumes. This also ensures repeated chaos stages do not
silently reuse prior test state. The clean 15m run still failed its stated
acceptance criteria: it had fewer acknowledged writes than required and its
complete-history checker returned `INCONCLUSIVE` at the bounded 25,000-state
budget. The checker result is not described as zero violations or a pass.

## PUT and GET stage trace

Added opt-in server tracing selected by the `raftkv.traceClientKey` system
property. The passing `GrpcClusterIntegrationTest.emitsStageTimestampsForOnePutAndOneReadIndexGet`
test runs three local gRPC nodes, finds the current leader, and issues one PUT
and one GET directly to it. The raw structured events are in the test result
XML produced by that run. Values below are elapsed milliseconds from server
receipt, rounded to 3 decimals; both peers were sent AppendEntries, but the
table shows the first follower acknowledgement.

| PUT stage | Elapsed ms |
|---|---:|
| Client request received | 0.023 |
| Proposed | 7.396 |
| AppendEntries sent (first peer) | 16.394 |
| Proposal call returned after persistence/replication dispatch | 21.717 |
| Follower acknowledgement | 35.242 |
| Commit | 35.509 |
| Apply | 35.659 |
| Reply sent | 36.018 |

| GET stage | Elapsed ms |
|---|---:|
| Client request received | 0.004 |
| AppendEntries sent (first peer) | 10.817 |
| ReadIndex round start returned | 11.930 |
| Follower acknowledgement | 14.448 |
| ReadIndex confirmed | 14.729 |
| `lastApplied` reached ReadIndex | 14.905 |
| Reply sent | 15.176 |

These are one instrumented, in-process three-node sample, not a latency
distribution and not directly comparable to the prior Docker benchmark. The
trace confirms the suspected 50 ms heartbeat-tick gate is not on either path:
`RaftNode.propose` directly broadcasts AppendEntries, and
`beginReadIndex` immediately starts its quorum-confirmation round after the
leader no-op barrier is committed. `onTick`'s 50 ms deadline is for periodic
heartbeats. In this sample, the longest observed intervals were before the
first AppendEntries (PUT proposal/persistence path) and between AppendEntries
dispatch and a follower acknowledgement. The trace does not isolate WAL fsync
from local scheduling, nor follower persistence from gRPC/network time.

The heartbeat-wait hypothesis was not confirmed. No Raft-core timing behavior
was changed, and the conditional latency optimization/ADR and benchmark
reruns were therefore not performed. The tracing and outcome diagnostics do
not add threads, I/O, or real time to `raft-core`.

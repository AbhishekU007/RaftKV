# Phase 7d Investigation (Acceptance Not Complete)

This report preserves the Phase 7d measurements and failed gates. No Phase 8
work was started, and no remote Git integration or push was performed.

## Git divergence

`master` is 17 commits ahead and 5 behind `origin/master`. The
`git diff --stat origin/master master` check reports 164 changed paths, about
41,585 insertions and 25,727 deletions; it is not limited to Phase 7 changes.
The local branch does not contain all five remote-only commits and files, so
the requested merge precondition was not met. No merge was made.

## Baseline and prior-HEAD trials

Writes/minute is acknowledged writes divided by each run's measured duration.
Unknown percentage uses all recorded client operations as the denominator.
Baseline results predate the current acceptance checker; "0 violations
reported" is not upgraded to a current-gate PASS.

| Revision | Trial | Actual duration (ms) | Acknowledged writes | Writes/min | Unknown | Result |
|---|---|---:|---:|---:|---:|---|
| `bbe4756` | 1m r1 | 60,093 | 54 | 53.92 | 78/181 (43.09%) | 0 violations reported |
| `bbe4756` | 1m r2 | 60,023 | 58 | 57.98 | 70/179 (39.11%) | 0 violations reported |
| `bbe4756` | 1m r3 | 60,008 | 63 | 62.99 | 63/179 (35.20%) | 0 violations reported |
| `4a5a31b` | 1m r1 | 60,092 | 59 | 58.91 | 75/178 (42.13%) | PASS; 177 states |
| `4a5a31b` | 1m r2 | 60,014 | 53 | 52.99 | 77/179 (43.02%) | FAIL; checker INCONCLUSIVE at 25,000 states |
| `4a5a31b` | 1m r3 | 60,014 | 48 | 47.99 | 73/178 (41.01%) | PASS; 166 states |
| `bbe4756` | 5m r1 | 300,093 | 287 | 57.98 | 321/815 (39.39%) | 0 violations reported |
| `bbe4756` | 5m r2 | 300,071 | 291 | 58.19 | 295/808 (36.51%) | 0 violations reported |
| `bbe4756` | 5m r3 | 300,004 | 297 | 59.999 | 303/810 (37.41%) | 0 violations reported |
| `4a5a31b` | 5m r1 | 300,065 | 121 | 24.19 | 435/811 (53.64%) | FAIL; checker INCONCLUSIVE and write/event minima missed |
| `4a5a31b` | 5m r2 | 300,077 | 142 | 28.39 | 429/811 (52.90%) | FAIL; checker INCONCLUSIVE and write/event minima missed |
| `4a5a31b` | 5m r3 | unavailable | unavailable | unavailable | unavailable | FAIL; stable-leader check failed before report creation |
| reconnect-fix code | 15m | 900,049 | 372 | 24.80 | 1,130/2,395 (47.18%) | FAIL; checker INCONCLUSIVE; write minimum missed |
| reconnect-fix code | 1h | 3,600,037 | 1,122 | 18.70 | 5,151/9,493 (54.26%) | FAIL; checker INCONCLUSIVE; write minimum missed |
| Phase 7d standard | 15m | 900,016 | 1,406 | 93.73 | 28/2,532 (1.11%) | PASS under retroactive profile gate; history linearizable |
| Phase 7d standard | 1h | 3,600,012 | 5,257 | 87.62 | 133/9,850 (1.35%) | PASS under retroactive profile gate; history linearizable |
| Phase 7d stress | 15m | unavailable | unavailable | unavailable | unavailable | INCOMPLETE; execution was interrupted before a report was saved |

The missing `4a5a31b` 5m r3 report is not reconstructed or estimated. Its
preserved limitation is described in the [Phase 7c investigation](./phase7c-investigation.md).
The new standard-profile run is documented in
[its run report](./phase7d-chaos-standard-15m.md).

## Tiered checker and standard profile

The standard-profile runs used code revision `0d3c243`. The first result-recording
commit, `d1dc661`, changed documentation/results only; no source files changed
between that code revision and the saved run evidence.

Tier 1 removes outcome-unknown PUT/CAS calls only when their values are not
observed by completed GET/CAS results. A linearizable reduced history is a
valid proof because an outcome-unknown operation may be omitted. If tier 1
does not prove linearizability, the checker searches the full history subject
to the existing operation/state/time limits. The checker corpus tests all 55
accepted and 20 rejected hand-written histories, including histories where
completed GETs become unknown, and a non-linearizable history remains
rejected.

The standard 15m run recorded 2,532 operations, 1,406 acknowledged writes,
28 unknown outcomes, 31 definite failures, and 30 completed nemesis events
(one event was interrupted at the duration boundary). Each of the six event
types completed five times; 20 nodes were restarted. Final reads passed 8/8.
Tier 1 decided the complete history LINEARIZABLE after 2,480 explored states;
there were zero checker violations. Under the revised standard-profile gate,
the run has schedule=30, per-type minimum=5, and 80%-completion minimum=24;
all six types completed five times and 30 events completed, so the saved
run passes the event gate retroactively.

The standard 1h run recorded 9,850 operations: 5,257 acknowledged writes,
133 unknown outcomes (24 TIMEOUT and 109 ambiguous `UNAVAILABLE`), and 108
definite failures (91 CONNECTION_REFUSED and 17 NOT_LEADER). It completed
122 of 123 recorded events, restarted 80 nodes, and fired every event type:
20 KILL_RESTART, 20 PAUSE_RESUME, 21 PARTITION_HEAL, 21 LATENCY, 20
PACKET_LOSS, and 20 RESTART_ALL. One final KILL_RESTART was interrupted at
the duration boundary. Final reads passed 8/8. Tier 1 removed 60 unobserved
unknown writes and established the full history as LINEARIZABLE after 9,628
states, with zero violations. Under the revised standard-profile gate, the
run has schedule=120, per-type minimum=20, and 80%-completion minimum=96;
all six types completed at least 20 times and 122 events completed, so the
saved run passes the event gate retroactively.
The [1h run report](./phase7d-chaos-standard-1h.md) and its CSVs preserve the
full evidence.

The standard cadence produced 30 completed events in 15m and 122 in 1h.
Both exceeded the revised standard gates; they fell below the inherited
stress 200-event minimum. The revised gate is based on the standard
30-second nominal schedule, not on observed counts.

The stress 15m command built the three images, started the Compose project,
and printed `CHAOS_START` with seed `90440306281302`. The execution tool then
reported that its read was interrupted before returning a result. There is
no stress run report or history CSV, so its actual duration, operations,
event counts, and checker verdict are unavailable and it is not counted as a
trial. Afterward, `docker info` failed because the Docker Desktop Linux engine
named pipe was absent (`//./pipe/dockerDesktopLinuxEngine`). The stage was
not restarted or represented as a pass. Resume only after the Docker engine
is available; rerun the full 15m stress command from the project root.

The first attempt did not start a workload because Windows reserved host port
9003. The rerun retained gRPC host ports 7001-7003, remapped only auxiliary
HTTP/event ports, and completed the measured run. This invalid startup attempt
is not counted as a chaos trial.

## Latency and resource measurements

All current samples used the same three-node, term-2 cluster with n1 as leader.
Each closed-loop sample used one client, five 10-second measured runs, and a
discarded 5-second warm-up per run. Values below are run-level p50 latency
min/median/max in milliseconds; the raw reports retain p95, p99, throughput,
and per-run values.

| Client path | Workload | p50 min / median / max (ms) | p99 min / median / max (ms) | Errors / unknown |
|---|---|---:|---:|---:|
| Host to mapped ports | GET | 4.961 / 4.986 / 5.604 | 9.910 / 10.602 / 17.383 | 0 / 0 |
| Host to mapped ports | PUT | 34.995 / 35.042 / 39.938 | 47.859 / 50.120 / 52.736 | 0 / 0 |
| Docker network, uncapped client | GET | 4.973 / 4.976 / 4.985 | 5.469 / 6.032 / 8.005 | 0 / 0 |
| Docker network, uncapped client | PUT | 5.124 / 9.673 / 9.990 | 16.832 / 19.691 / 20.476 | 0 / 0 |
| Docker network, client limited to 1 CPU (control) | GET | 29.989 / 29.995 / 30.004 | 32.622 / 34.785 / 36.364 | 0 / 0 |
| Docker network, client limited to 1 CPU (control) | PUT | 34.973 / 34.983 / 35.013 | 44.859 / 45.118 / 51.323 | 0 / 0 |

The 1-CPU Docker-client control is not included in the uncapped path
comparison. Host and uncapped Docker-network GET medians were effectively
similar. The measured PUT difference was about 25 ms between paths, but runs
were sequential and do not isolate host port forwarding from client routing
or changing WAL state; no transport or Raft timing optimization was made.

The client creates and reuses one gRPC channel per node during a benchmark
run. It follows NOT_LEADER hints within an operation, but each new operation
starts from the first target again. After the run, n1 was leader at term 2;
cumulative metrics included 2,453 GET NOT_LEADER responses at n2 and 2,012
PUT NOT_LEADER responses at n2 plus 2,080 at n3. These counters span the
diagnostic sequence and are not attributable to an individual path/run.
The available samples do not establish that redirects explain the measured
path difference. No custom TCP socket options are configured.

Docker reported 2 CPUs and 4,108,054,528 bytes of memory. The configured
election timeout is randomized 150-300 ms and the heartbeat interval is 50 ms
(see [benchmark environment](../BENCHMARKS.md#environment)). Compose specifies
no per-container CPU quota (`CpuQuota=0`, `NanoCpus=0`); the three server
containers each reported `nr_throttled=0` after load. The inspected host D:
volume is an NVMe SSD (MTFDKBA512TFH-1BC1AABHA) formatted as NTFS. The Docker
named volume appeared inside the container as ext4 at `/data`; the backing
Docker Desktop VHDX's host path was not independently rechecked in this
diagnostic. A forked, single-thread JMH run of `walAppendAndFsync` on that
volume used two 1-second warm-ups and five 1-second measurements and measured
612.773 ops/s average (582.228-635.977 across measurements). The reciprocal
is approximately 1.63 ms per operation, not a standalone fsync latency
distribution; this is one short benchmark without a native-Linux baseline.

The earlier direct in-process stage trace measured 36.018 ms for one PUT and
15.176 ms for one GET from server receipt to reply; it showed immediate
AppendEntries/ReadIndex dispatch, not a wait for the next 50 ms heartbeat.
These single samples are distinct from the current host/container benchmark
distributions. The older five-run results and detailed limitations remain in
[the Phase 7c report](./phase7c-investigation.md).

## Remaining work and limitations

- The stress 15m stage has not produced a report. The standard 15m stage passed
  the retroactive standard-profile event gate. The
  1h-standard and 15m-stress stages remain to be run and reported.
- The prior 15m/1h reconnect-fix stress runs failed write-count and checker
  budget gates; they remain failures.
- The host-vs-Docker path data is sequential, not interleaved, and does not
  attribute the PUT difference to a specific network or redirect component.
- The Docker-volume fsync result is a short single run; WSL2/NTFS/virtual-disk
  behavior is not a power-loss durability guarantee or a native-Linux
  comparison.
- Phase 8 has not been started.

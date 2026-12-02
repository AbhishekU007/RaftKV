# RaftKV Benchmark Methodology and Results

Only measurements produced by the commands below belong in the results tables.
Targets in `docs/SPEC.md` are planning goals, not measured results.

## Environment

| Item | Recorded value |
|---|---|
| Host OS | Windows; Docker Desktop Linux VM |
| Docker CPUs | 2 |
| Docker memory | 4,108,050,432 bytes (about 3.83 GiB) |
| CPU | AMD Ryzen 7 5800H |
| Host RAM | 16.47 GB reported by the host |
| Host disk used for Docker data | D: NTFS, SSD/NVMe; `MTFDKBA512TFH-1BC1AABHA` |
| Java | Temurin 17.0.21 |
| Node.js / npm | 22.14.0 / 10.9.2 |
| Container JVM cap | `-Xmx256m`, `MaxMetaspaceSize=128m` |
| Gradle JVM cap | `-Xmx512m`, `MaxMetaspaceSize=256m`, one worker |
| Raft election timeout | Randomized 150–300 ms |
| Raft heartbeat interval | 50 ms |

The host RAM figure is not the memory available to Docker/WSL. Do not compare
results as if the Docker nodes had access to all host RAM. Docker's data resides
on the D: host disk, but Docker Desktop runs the Linux nodes through its WSL2
virtualized storage layer. These numbers are not native Linux NVMe results and
do not establish power-loss durability of host-backed fsync.

## Procedure

Run a 3-node Compose cluster with a unique project name. The load and failover
runners use **gRPC** endpoints, not the HTTP status ports. On this Windows host,
host ports 7001-7003 were excluded, so the measured cluster mapped gRPC to
17001-17003 and HTTP to 18001-18003:

```bash
export RAFTKV_N1_GRPC_HOST_PORT=17001 RAFTKV_N2_GRPC_HOST_PORT=17002 RAFTKV_N3_GRPC_HOST_PORT=17003
export RAFTKV_N1_HTTP_HOST_PORT=18001 RAFTKV_N2_HTTP_HOST_PORT=18002 RAFTKV_N3_HTTP_HOST_PORT=18003
docker compose -p raftkv-bench -f deploy/docker-compose.yml up --build -d
./bench/run.sh load --scenario read-heavy --endpoints 127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003 \
  --clients 64 --duration 10 --warmup 30 --runs 5
./bench/run.sh load --scenario write-heavy --endpoints 127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003 \
  --clients 64 --duration 10 --warmup 30 --runs 5
./bench/run.sh load --scenario mixed --endpoints 127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003 \
  --clients 64 --duration 10 --warmup 30 --runs 5
./bench/run.sh load --scenario read-only --endpoints 127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003 \
  --clients 1 --duration 10 --warmup 30 --runs 5
./bench/run.sh load --scenario write-only --endpoints 127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003 \
  --clients 1 --duration 10 --warmup 30 --runs 5
./bench/run.sh jmh
./bench/run.sh failover --project raftkv-bench \
  --endpoints 127.0.0.1:17001,127.0.0.1:17002,127.0.0.1:17003 --iterations 100
docker compose -p raftkv-bench -f deploy/docker-compose.yml down
```

The load runner discards the configured warm-up interval independently for
each run, reports per-run throughput and p50/p95/p99 client latency, and writes
JSON and Markdown under `docs/results/bench/`. The `read-only` and `write-only`
profiles issue only GETs or PUTs, respectively. Each load invocation uses a
unique client-ID namespace so persisted deduplication state from an earlier
invocation cannot invalidate new requests. Run at least five measured
repetitions per scenario and report the median and min/max spread. The built-in
scenarios also include read-heavy (80% reads), write-heavy (95% writes), and
mixed (50/50).

JMH uses six 5-second warm-up iterations and five 5-second measurement
iterations per benchmark method, with one fork. It writes raw JSON under
`docs/results/bench/`. The state-machine benchmark is reset for each iteration.
Record the benchmark method and raw output alongside any reported summary.

The failover runner requires exactly 100 iterations. It kills the currently
reported leader's container and measures from the kill request to the first
successful write. It follows leader redirects, restarts a killed node even if
the write attempt fails, and writes all samples and p50/p99 to
`docs/results/bench/`.

These are single-host measurements; they do not represent a three-VM cluster.
The 64-client closed-loop p99 is saturated-load latency, not unloaded response
time. It includes the client's retry overhead and is not directly comparable
with the one-client unloaded read/write profiles. Do not treat the dashboard's
Prometheus histogram quantiles as exact per-request latency samples: they are
bucket estimates.

## Historical baseline results

The original load and failover measurements below are the preserved
**pre-WAL-index-fix** baseline. The Phase 7d path diagnostic is a separate
measurement set and is not used as a like-for-like baseline. The post-fix
remeasurement and direct comparison follow below.

The pre-WAL-index-fix load profiles below were run on the same local 3-node Docker cluster with
64 closed-loop clients, a discarded 30-second warm-up before each of five
10-second measured repetitions, and 100-byte PUT values. The reported latency
is client-observed and includes request/retry overhead. The load runs reported
zero request errors and zero unknown outcomes.

| Workload | Successful operations (5 runs) | Throughput ops/s (min / median / max) | p50 ms (min / median / max) | p95 ms (min / median / max) | p99 ms (min / median / max) |
|---|---:|---:|---:|---:|---:|
| Read-heavy (80% GET) | 51,604 | 1011.772 / 1036.705 / 1039.215 | 61.697 / 62.320 / 63.502 | 79.818 / 81.153 / 85.669 | 86.118 / 89.856 / 94.547 |
| Write-heavy (95% PUT) | 19,863 | 387.553 / 390.984 / 404.572 | 157.964 / 164.831 / 165.184 | 180.444 / 190.326 / 193.910 | 187.310 / 212.243 / 297.427 |
| Mixed (50/50 GET/PUT) | 33,283 | 640.727 / 666.095 / 676.696 | 95.756 / 97.777 / 99.733 | 117.458 / 120.042 / 129.313 | 124.158 / 131.091 / 145.235 |

Per-run reports and raw JSON:

- Mixed: [Markdown](./results/bench/load-mixed-3nodes-64clients-1796113196688.md), [JSON](./results/bench/load-mixed-3nodes-64clients-1796113196688.json)
- Read-heavy: [Markdown](./results/bench/load-read-heavy-3nodes-64clients-1796113398398.md), [JSON](./results/bench/load-read-heavy-3nodes-64clients-1796113398398.json)
- Write-heavy: [Markdown](./results/bench/load-write-heavy-3nodes-64clients-1796113600667.md), [JSON](./results/bench/load-write-heavy-3nodes-64clients-1796113600667.json)

### One-client unloaded GET/PUT profiles (pre-WAL-index-fix)

Each profile used one client against the same three-node cluster. Each of five
runs discarded a 30-second warm-up and measured for 10 seconds. These
single-client profiles had no concurrent load-generator clients; values are
client-observed and the write path includes Raft replication and fsync. Both
profiles recorded zero errors and zero unknown outcomes.

| Workload | Successful operations | Throughput ops/s (min / median / max) | p50 ms (min / median / max) | p95 ms (min / median / max) | p99 ms (min / median / max) |
|---|---:|---:|---:|---:|---:|
| Read-only GET | 1,159 | 22.267 / 23.178 / 24.340 | 44.765 / 44.909 / 44.977 | 49.713 / 50.138 / 50.193 | 50.246 / 50.478 / 50.784 |
| Write-only PUT | 257 | 4.899 / 5.075 / 5.314 | 202.418 / 202.423 / 202.926 | 214.012 / 214.935 / 215.978 | 216.093 / 217.953 / 233.235 |

Raw per-run outputs: [read-only Markdown](./results/bench/load-read-only-3nodes-1clients-1796119801333.md),
[read-only JSON](./results/bench/load-read-only-3nodes-1clients-1796119801333.json),
[write-only Markdown](./results/bench/load-write-only-3nodes-1clients-1796120003430.md),
[write-only JSON](./results/bench/load-write-only-3nodes-1clients-1796120003430.json).

### Phase 7d one-client path diagnostic

This follow-up used five 10-second measurements per path with a discarded
5-second warm-up per run on the same three-node cluster. It is a separate
diagnostic set from the earlier 30-second-warm-up unloaded profile above.
All runs recorded zero errors and zero unknown outcomes. Client-observed p50
medians (min-max across runs) were:

| Path | Operation | p50 median (min-max), ms | p99 median (min-max), ms |
|---|---|---:|---:|
| Host-mapped ports | GET | 4.986 (4.961-5.604) | 10.602 (9.910-17.383) |
| Host-mapped ports | PUT | 35.042 (34.995-39.938) | 50.120 (47.859-52.736) |
| Docker network, uncapped client | GET | 4.976 (4.973-4.985) | 6.032 (5.469-8.005) |
| Docker network, uncapped client | PUT | 9.673 (5.124-9.990) | 19.691 (16.832-20.476) |
| Docker network, client capped at 1 CPU (control) | GET | 29.995 (29.989-30.004) | 34.785 (32.622-36.364) |
| Docker network, client capped at 1 CPU (control) | PUT | 34.983 (34.973-35.013) | 45.118 (44.859-51.323) |

The CPU-capped client is a separate control and is not included in the
uncapped path comparison. The sequential runs do not isolate port forwarding
or leader-hint redirects as the cause of the PUT difference; no transport
change was made. Full results and interpretation are in the
[Phase 7d investigation](./results/phase7d-investigation.md). Raw samples:
[host GET](./results/bench/load-read-only-3nodes-1clients-1796161464728.md),
[host PUT](./results/bench/load-write-only-3nodes-1clients-1796161544763.md),
[capped Docker GET](./results/bench/load-read-only-3nodes-1clients-1796161633578.md),
[capped Docker PUT](./results/bench/load-write-only-3nodes-1clients-1796161718636.md),
[uncapped Docker GET](./results/bench/load-read-only-3nodes-1clients-1796161816205.md),
and [uncapped Docker PUT](./results/bench/load-write-only-3nodes-1clients-1796161896564.md).

The pre-WAL-index-fix 100-kill failover test completed all 100 iterations. Time from the kill
request to the first successful identified PUT was **632.493 ms p50** and
**1796.449 ms p99**. See the [summary](./results/bench/failover-100-1796114339205.md)
and [raw samples](./results/bench/failover-100-1796114339205.json).

JMH 1.37 ran one fork, six 5-second warm-up iterations and five 5-second
measurement iterations per method. Scores are the JMH mean with its reported
99.9% confidence half-width:

| Method | Throughput ops/s (mean ± JMH error) |
|---|---:|
| `commandEncodeDecode` | 860,432.236 ± 40,936.700 |
| `stateMachineApply` | 125,379.612 ± 6,416.475 |
| `walAppendAndFsync` | 1,517.332 ± 25.865 |

The raw JMH JSON is [available here](./results/bench/jmh-20261201.json).

## Phase 7f remeasurement (post-WAL-index-fix)

The remeasurement used the same three-node Docker cluster, five repetitions per
profile, 30 seconds of discarded warm-up per repetition, and 10 seconds measured
per repetition. It used the final code on `phase7e-integration-temp`; host gRPC
ports were 27001-27003, with the failover runner's corresponding status ports
28001-28003. All five load profiles recorded 0 errors and 0 unknown outcomes.
The 64-client workloads are closed-loop saturated-load measurements.

| Workload | Clients | Successful operations | Throughput ops/s (min / median / max) | p50 ms (min / median / max) | p95 ms (min / median / max) | p99 ms (min / median / max) |
|---|---:|---:|---:|---:|---:|---:|
| Read-only GET | 1 | 9,780 | 186.556 / 197.603 / 198.111 | 4.976 / 4.987 / 4.991 | 5.303 / 5.326 / 9.583 | 6.059 / 7.756 / 13.103 |
| Write-only PUT | 1 | 1,392 | 27.440 / 27.787 / 28.073 | 34.992 / 35.005 / 35.025 | 39.972 / 40.352 / 41.948 | 43.967 / 48.125 / 49.538 |
| Read-heavy (80% GET) | 64 | 94,749 | 1,875.266 / 1,888.359 / 1,922.942 | 33.225 / 33.708 / 34.103 | 49.981 / 50.654 / 51.904 | 59.119 / 60.333 / 64.640 |
| Write-heavy (95% PUT) | 64 | 24,775 | 445.495 / 499.761 / 510.635 | 124.686 / 127.422 / 142.271 | 155.920 / 170.950 / 180.308 | 202.932 / 216.257 / 252.239 |
| Mixed (50/50 GET/PUT) | 64 | 43,244 | 821.157 / 862.866 / 895.725 | 70.635 / 73.507 / 77.660 | 101.431 / 108.220 / 110.359 | 112.842 / 121.145 / 135.835 |

Five-run reports and raw JSON:

- GET, one client: [Markdown](./results/bench/load-read-only-3nodes-1clients-1796198202843.md), [JSON](./results/bench/load-read-only-3nodes-1clients-1796198202843.json)
- PUT, one client: [Markdown](./results/bench/load-write-only-3nodes-1clients-1796198410254.md), [JSON](./results/bench/load-write-only-3nodes-1clients-1796198410254.json)
- Read-heavy, 64 clients: [Markdown](./results/bench/load-read-heavy-3nodes-64clients-1796198616784.md), [JSON](./results/bench/load-read-heavy-3nodes-64clients-1796198616784.json)
- Write-heavy, 64 clients: [Markdown](./results/bench/load-write-heavy-3nodes-64clients-1796198822744.md), [JSON](./results/bench/load-write-heavy-3nodes-64clients-1796198822744.json)
- Mixed, 64 clients: [Markdown](./results/bench/load-mixed-3nodes-64clients-1796199026922.md), [JSON](./results/bench/load-mixed-3nodes-64clients-1796199026922.json)

The 100-kill failover remeasurement completed 100/100 iterations: p50 time to
the first successful write was **634.473 ms**, and p99 was **1,451.466 ms**.
See the [summary](./results/bench/failover-100-1796199362672.md) and
[raw samples](./results/bench/failover-100-1796199362672.json).

Compared with the preserved pre-WAL-index-fix baseline, median throughput and
p50 changed as follows:

| Workload | Throughput ops/s, old -> new median | p50 ms, old -> new median |
|---|---:|---:|
| One-client GET | 23.178 -> 197.603 | 44.909 -> 4.987 |
| One-client PUT | 5.075 -> 27.787 | 202.423 -> 35.005 |
| 64-client read-heavy | 1,036.705 -> 1,888.359 | 62.320 -> 33.708 |
| 64-client write-heavy | 390.984 -> 499.761 | 164.831 -> 127.422 |
| 64-client mixed | 666.095 -> 862.866 | 97.777 -> 73.507 |

Failover p50/p99 changed from 632.493/1,796.449 ms to
634.473/1,451.466 ms. These are measured differences, not a causal finding:
the same benchmark was not run at the commit before `703d1e2`, so the cause of
the changes is unproven. The JMH measurements above were not rerun.

These are single-host measurements; they do not represent a three-VM cluster.
Docker resources, host disk model, election timeout, and heartbeat interval are
recorded above. Recovery of a 1M-key dataset, 100k-entry snapshot catch-up,
3-vs-5 or 3-vs-7-node scaling, a separate-VM comparison, and a WAL fsync-off comparison
remain unmeasured. The first exploratory failover attempt failed because the
runner's one-attempt client repeatedly returned to its first follower instead
of following the leader hint; that result is excluded. The runner was corrected
and the 100-iteration rerun above completed.

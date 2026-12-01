# Closed-loop load benchmark

- Generated: 2026-12-01T10:13:23.426256Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 4.899 / 5.075 / 5.314
- p50 latency ms (min / median / max): 202.418 / 202.423 / 202.926
- p95 latency ms (min / median / max): 214.012 / 214.935 / 215.978
- p99 latency ms (min / median / max): 216.093 / 217.953 / 233.235

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.201|50|0|0|{}|4.90|202.418|215.343|233.235|
|2|10.012|53|0|0|{}|5.29|202.821|214.883|224.432|
|3|10.002|49|0|0|{}|4.90|202.926|215.978|217.953|
|4|10.049|51|0|0|{}|5.08|202.423|214.012|216.093|
|5|10.161|54|0|0|{}|5.31|202.418|214.935|216.174|

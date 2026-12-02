# Closed-loop load benchmark

- Generated: 2026-12-01T21:50:16.202269185Z
- Scenario: read-only
- Runs: 5; warm-up discarded per run: 5 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 197.280 / 199.008 / 199.506
- p50 latency ms (min / median / max): 4.973 / 4.976 / 4.985
- p95 latency ms (min / median / max): 5.260 / 5.271 / 5.447
- p99 latency ms (min / median / max): 5.469 / 6.032 / 8.005

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.001|1973|0|0|{}|197.28|4.973|5.447|8.005|
|2|10.005|1989|0|0|{}|198.80|4.978|5.272|6.032|
|3|10.005|1993|0|0|{}|199.20|4.985|5.267|5.624|
|4|10.005|1996|0|0|{}|199.51|4.976|5.271|5.469|
|5|10.005|1991|0|0|{}|199.01|4.973|5.260|6.050|

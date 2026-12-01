# Closed-loop load benchmark

- Generated: 2026-12-01T18:07:33.806445500Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 10.926 / 11.117 / 11.295
- p50 latency ms (min / median / max): 93.047 / 93.074 / 93.210
- p95 latency ms (min / median / max): 94.669 / 94.922 / 95.544
- p99 latency ms (min / median / max): 95.112 / 95.439 / 98.593

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.068|110|0|0|{}|10.93|93.074|94.669|95.112|
|2|10.074|112|0|0|{}|11.12|93.178|94.922|95.346|
|3|10.073|113|0|0|{}|11.22|93.047|94.833|95.439|
|4|10.093|114|0|0|{}|11.30|93.210|95.544|96.713|
|5|10.082|112|0|0|{}|11.11|93.070|95.270|98.593|

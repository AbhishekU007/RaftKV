# Closed-loop load benchmark

- Generated: 2026-12-01T18:11:21.910949350Z
- Scenario: read-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 33.136 / 33.251 / 33.285
- p50 latency ms (min / median / max): 29.984 / 29.991 / 29.997
- p95 latency ms (min / median / max): 30.164 / 30.281 / 30.343
- p99 latency ms (min / median / max): 31.314 / 34.225 / 35.286

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.015|333|0|0|{}|33.25|29.984|30.276|34.225|
|2|10.005|333|0|0|{}|33.28|29.995|30.281|31.314|
|3|10.019|332|0|0|{}|33.14|29.997|30.343|35.286|
|4|10.005|333|0|0|{}|33.28|29.991|30.164|31.854|
|5|10.030|333|0|0|{}|33.20|29.991|30.285|35.007|

# Closed-loop load benchmark

- Generated: 2026-12-01T21:47:13.575844192Z
- Scenario: read-only
- Runs: 5; warm-up discarded per run: 5 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 32.548 / 33.268 / 33.269
- p50 latency ms (min / median / max): 29.989 / 29.995 / 30.004
- p95 latency ms (min / median / max): 30.244 / 30.274 / 35.213
- p99 latency ms (min / median / max): 32.622 / 34.785 / 36.364

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.016|326|0|0|{}|32.55|30.004|35.213|36.364|
|2|10.020|332|0|0|{}|33.13|29.989|30.515|35.115|
|3|10.009|333|0|0|{}|33.27|30.000|30.274|34.785|
|4|10.009|333|0|0|{}|33.27|29.995|30.244|32.778|
|5|10.010|333|0|0|{}|33.27|29.995|30.271|32.622|

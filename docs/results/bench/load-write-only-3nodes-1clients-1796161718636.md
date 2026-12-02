# Closed-loop load benchmark

- Generated: 2026-12-01T21:48:38.633131693Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 5 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 27.556 / 28.146 / 28.242
- p50 latency ms (min / median / max): 34.973 / 34.983 / 35.013
- p95 latency ms (min / median / max): 36.020 / 39.918 / 40.992
- p99 latency ms (min / median / max): 44.859 / 45.118 / 51.323

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.016|276|0|0|{}|27.56|35.013|40.992|51.323|
|2|10.010|280|0|0|{}|27.97|35.010|40.141|45.118|
|3|10.021|283|0|0|{}|28.24|34.983|39.475|46.663|
|4|10.019|282|0|0|{}|28.15|34.973|39.918|45.027|
|5|10.005|282|0|0|{}|28.19|34.979|36.020|44.859|

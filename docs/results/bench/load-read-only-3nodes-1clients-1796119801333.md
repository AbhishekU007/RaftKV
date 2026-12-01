# Closed-loop load benchmark

- Generated: 2026-12-01T10:10:01.331139600Z
- Scenario: read-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 22.267 / 23.178 / 24.340
- p50 latency ms (min / median / max): 44.765 / 44.909 / 44.977
- p95 latency ms (min / median / max): 49.713 / 50.138 / 50.193
- p99 latency ms (min / median / max): 50.246 / 50.478 / 50.784

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.017|225|0|0|{}|22.46|44.977|50.179|50.784|
|2|10.015|223|0|0|{}|22.27|44.971|50.193|50.444|
|3|10.009|232|0|0|{}|23.18|44.882|50.138|50.478|
|4|10.019|235|0|0|{}|23.45|44.909|50.042|50.246|
|5|10.025|244|0|0|{}|24.34|44.765|49.713|50.654|

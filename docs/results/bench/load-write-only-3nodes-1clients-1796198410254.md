# Closed-loop load benchmark

- Generated: 2026-12-02T08:00:10.251099800Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 27.440 / 27.787 / 28.073
- p50 latency ms (min / median / max): 34.992 / 35.005 / 35.025
- p95 latency ms (min / median / max): 39.972 / 40.352 / 41.948
- p99 latency ms (min / median / max): 43.967 / 48.125 / 49.538

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.022|275|0|0|{}|27.44|35.025|41.948|49.538|
|2|10.005|278|0|0|{}|27.79|35.017|41.900|48.125|
|3|10.030|278|0|0|{}|27.72|35.001|40.352|48.171|
|4|10.010|281|0|0|{}|28.07|34.992|39.972|46.218|
|5|10.030|280|0|0|{}|27.92|35.005|40.317|43.967|

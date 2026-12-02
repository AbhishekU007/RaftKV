# Closed-loop load benchmark

- Generated: 2026-12-02T08:10:26.918621900Z
- Scenario: mixed
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 64
- Throughput ops/s (min / median / max): 821.157 / 862.866 / 895.725
- p50 latency ms (min / median / max): 70.635 / 73.507 / 77.660
- p95 latency ms (min / median / max): 101.431 / 108.220 / 110.359
- p99 latency ms (min / median / max): 112.842 / 121.145 / 135.835

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.004|8632|0|0|{}|862.87|73.507|102.907|119.867|
|2|10.018|8973|0|0|{}|895.73|70.635|101.431|112.842|
|3|10.026|8829|0|0|{}|880.60|70.779|109.265|127.325|
|4|10.057|8258|0|0|{}|821.16|77.660|110.359|135.835|
|5|10.047|8552|0|0|{}|851.17|75.889|108.220|121.145|

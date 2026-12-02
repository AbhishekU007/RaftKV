# Closed-loop load benchmark

- Generated: 2026-12-01T21:45:44.760472200Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 5 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 25.283 / 27.531 / 27.945
- p50 latency ms (min / median / max): 34.995 / 35.042 / 39.938
- p95 latency ms (min / median / max): 39.977 / 42.318 / 44.841
- p99 latency ms (min / median / max): 47.859 / 50.120 / 52.736

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.007|253|0|0|{}|25.28|39.938|44.841|52.532|
|2|10.037|272|0|0|{}|27.10|35.069|42.318|52.736|
|3|10.025|277|0|0|{}|27.63|35.042|40.255|49.756|
|4|10.025|276|0|0|{}|27.53|35.008|42.492|50.120|
|5|10.020|280|0|0|{}|27.94|34.995|39.977|47.859|

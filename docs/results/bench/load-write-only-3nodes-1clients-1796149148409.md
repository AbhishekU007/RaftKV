# Closed-loop load benchmark

- Generated: 2026-12-01T18:19:08.406401800Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 4.932 / 5.102 / 5.349
- p50 latency ms (min / median / max): 202.002 / 202.542 / 203.097
- p95 latency ms (min / median / max): 204.611 / 205.018 / 205.737
- p99 latency ms (min / median / max): 205.373 / 205.855 / 213.079

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.191|52|0|0|{}|5.10|202.002|205.018|208.235|
|2|10.056|53|0|0|{}|5.27|202.501|204.611|205.844|
|3|10.137|50|0|0|{}|4.93|202.542|204.733|205.373|
|4|10.014|51|0|0|{}|5.09|203.097|205.737|205.855|
|5|10.096|54|0|0|{}|5.35|202.581|205.508|213.079|

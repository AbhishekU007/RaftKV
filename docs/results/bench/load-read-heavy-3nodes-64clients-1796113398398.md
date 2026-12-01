# Closed-loop load benchmark

- Generated: 2026-12-01T08:23:18.395664100Z
- Scenario: read-heavy
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 64
- Throughput ops/s (min / median / max): 1011.772 / 1036.705 / 1039.215
- p50 latency ms (min / median / max): 61.697 / 62.320 / 63.502
- p95 latency ms (min / median / max): 79.818 / 81.153 / 85.669
- p99 latency ms (min / median / max): 86.118 / 89.856 / 94.547

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.036|10430|0|0|{}|1039.22|61.813|81.153|89.856|
|2|10.012|10379|0|0|{}|1036.70|62.980|79.818|86.118|
|3|10.024|10245|0|0|{}|1022.01|63.502|80.309|87.923|
|4|10.031|10149|0|0|{}|1011.77|62.320|85.669|94.547|
|5|10.030|10401|0|0|{}|1037.01|61.697|82.034|90.039|

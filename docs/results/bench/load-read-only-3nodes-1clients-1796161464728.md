# Closed-loop load benchmark

- Generated: 2026-12-01T21:44:24.726813Z
- Scenario: read-only
- Runs: 5; warm-up discarded per run: 5 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 131.785 / 189.508 / 196.401
- p50 latency ms (min / median / max): 4.961 / 4.986 / 5.604
- p95 latency ms (min / median / max): 5.445 / 7.388 / 13.628
- p99 latency ms (min / median / max): 9.910 / 10.602 / 17.383

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.001|1318|0|0|{}|131.78|5.604|13.628|17.383|
|2|10.001|1876|0|0|{}|187.58|4.986|8.307|11.126|
|3|10.005|1896|0|0|{}|189.51|4.993|7.388|10.602|
|4|10.005|1950|0|0|{}|194.90|4.973|5.511|10.107|
|5|10.005|1965|0|0|{}|196.40|4.961|5.445|9.910|

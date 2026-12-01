# Closed-loop load benchmark

- Generated: 2026-12-01T08:19:56.684874200Z
- Scenario: mixed
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 64
- Throughput ops/s (min / median / max): 640.727 / 666.095 / 676.696
- p50 latency ms (min / median / max): 95.756 / 97.777 / 99.733
- p95 latency ms (min / median / max): 117.458 / 120.042 / 129.313
- p99 latency ms (min / median / max): 124.158 / 131.091 / 145.235

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.103|6750|0|0|{}|668.09|97.777|117.458|125.599|
|2|10.046|6798|0|0|{}|676.70|95.756|118.294|124.158|
|3|10.061|6595|0|0|{}|655.50|99.446|120.670|131.091|
|4|10.033|6683|0|0|{}|666.10|96.904|120.042|136.283|
|5|10.078|6457|0|0|{}|640.73|99.733|129.313|145.235|

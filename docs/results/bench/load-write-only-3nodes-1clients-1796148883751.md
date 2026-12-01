# Closed-loop load benchmark

- Generated: 2026-12-01T18:14:43.747814068Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 5.476 / 5.888 / 5.945
- p50 latency ms (min / median / max): 182.116 / 182.551 / 184.878
- p95 latency ms (min / median / max): 184.087 / 185.007 / 190.201
- p99 latency ms (min / median / max): 185.094 / 187.679 / 192.234

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.044|55|0|0|{}|5.48|184.878|190.201|192.234|
|2|10.092|60|0|0|{}|5.95|182.783|185.007|188.771|
|3|10.044|59|0|0|{}|5.87|182.551|186.532|187.679|
|4|10.019|59|0|0|{}|5.89|182.240|184.087|186.594|
|5|10.021|59|0|0|{}|5.89|182.116|184.968|185.094|

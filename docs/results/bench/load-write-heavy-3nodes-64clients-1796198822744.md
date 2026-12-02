# Closed-loop load benchmark

- Generated: 2026-12-02T08:07:02.741132700Z
- Scenario: write-heavy
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 64
- Throughput ops/s (min / median / max): 445.495 / 499.761 / 510.635
- p50 latency ms (min / median / max): 124.686 / 127.422 / 142.271
- p95 latency ms (min / median / max): 155.920 / 170.950 / 180.308
- p99 latency ms (min / median / max): 202.932 / 216.257 / 252.239

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.141|5076|0|0|{}|500.53|127.814|170.950|228.512|
|2|10.109|5162|0|0|{}|510.64|125.481|155.920|202.932|
|3|10.091|5034|0|0|{}|498.85|127.422|168.498|216.257|
|4|10.065|4484|0|0|{}|445.50|142.271|180.181|252.239|
|5|10.043|5019|0|0|{}|499.76|124.686|180.308|212.733|

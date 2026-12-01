# Closed-loop load benchmark

- Generated: 2026-12-01T08:26:40.664277500Z
- Scenario: write-heavy
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 64
- Throughput ops/s (min / median / max): 387.553 / 390.984 / 404.572
- p50 latency ms (min / median / max): 157.964 / 164.831 / 165.184
- p95 latency ms (min / median / max): 180.444 / 190.326 / 193.910
- p99 latency ms (min / median / max): 187.310 / 212.243 / 297.427

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.128|3960|0|0|{}|390.98|165.184|190.326|196.208|
|2|10.165|4031|0|0|{}|396.55|164.831|181.335|187.310|
|3|10.030|3887|0|0|{}|387.55|163.457|193.910|297.427|
|4|10.085|4080|0|0|{}|404.57|157.964|180.444|214.056|
|5|10.026|3905|0|0|{}|389.49|165.071|190.877|212.243|

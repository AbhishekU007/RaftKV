# Closed-loop load benchmark

- Generated: 2026-12-01T18:04:11.952700Z
- Scenario: read-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 28.980 / 30.999 / 31.407
- p50 latency ms (min / median / max): 30.069 / 30.169 / 34.936
- p95 latency ms (min / median / max): 35.237 / 35.284 / 35.612
- p99 latency ms (min / median / max): 35.488 / 35.683 / 39.945

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.007|290|0|0|{}|28.98|34.936|35.612|39.945|
|2|10.030|307|0|0|{}|30.61|34.571|35.284|37.683|
|3|10.000|310|0|0|{}|31.00|30.169|35.288|35.683|
|4|10.030|315|0|0|{}|31.41|30.069|35.237|35.628|
|5|10.015|314|0|0|{}|31.35|30.095|35.277|35.488|

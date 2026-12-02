# Closed-loop load benchmark

- Generated: 2026-12-02T07:56:42.841322300Z
- Scenario: read-only
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 186.556 / 197.603 / 198.111
- p50 latency ms (min / median / max): 4.976 / 4.987 / 4.991
- p95 latency ms (min / median / max): 5.303 / 5.326 / 9.583
- p99 latency ms (min / median / max): 6.059 / 7.756 / 13.103

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.002|1866|0|0|{}|186.56|4.991|9.583|13.103|
|2|10.005|1977|0|0|{}|197.60|4.990|5.338|7.756|
|3|10.005|1975|0|0|{}|197.41|4.987|5.303|9.415|
|4|10.005|1980|0|0|{}|197.90|4.987|5.307|6.851|
|5|10.004|1982|0|0|{}|198.11|4.976|5.326|6.059|

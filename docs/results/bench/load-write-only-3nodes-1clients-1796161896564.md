# Closed-loop load benchmark

- Generated: 2026-12-01T21:51:36.561070442Z
- Scenario: write-only
- Runs: 5; warm-up discarded per run: 5 s
- Measured duration per run: 10 s; clients: 1
- Throughput ops/s (min / median / max): 98.760 / 125.748 / 135.435
- p50 latency ms (min / median / max): 5.124 / 9.673 / 9.990
- p95 latency ms (min / median / max): 10.361 / 10.731 / 14.595
- p99 latency ms (min / median / max): 16.832 / 19.691 / 20.476

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.004|988|0|0|{}|98.76|9.990|14.595|20.476|
|2|10.004|1258|0|0|{}|125.75|9.673|10.731|17.650|
|3|10.005|1231|0|0|{}|123.04|9.762|12.257|20.436|
|4|10.005|1355|0|0|{}|135.43|5.124|10.361|16.832|
|5|10.009|1273|0|0|{}|127.19|9.634|10.370|19.691|

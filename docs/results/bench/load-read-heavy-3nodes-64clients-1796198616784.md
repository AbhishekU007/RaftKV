# Closed-loop load benchmark

- Generated: 2026-12-02T08:03:36.781359600Z
- Scenario: read-heavy
- Runs: 5; warm-up discarded per run: 30 s
- Measured duration per run: 10 s; clients: 64
- Throughput ops/s (min / median / max): 1875.266 / 1888.359 / 1922.942
- p50 latency ms (min / median / max): 33.225 / 33.708 / 34.103
- p95 latency ms (min / median / max): 49.981 / 50.654 / 51.904
- p99 latency ms (min / median / max): 59.119 / 60.333 / 64.640

## Per-run results

| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
|1|10.006|18763|0|0|{}|1875.27|33.436|51.060|64.640|
|2|10.021|18924|0|0|{}|1888.36|33.708|49.981|60.070|
|3|10.014|19257|0|0|{}|1922.94|33.225|50.654|63.741|
|4|10.014|18953|0|0|{}|1892.71|33.938|51.904|60.333|
|5|10.010|18852|0|0|{}|1883.24|34.103|50.117|59.119|

# Phase 2 Simulation Progress Results (500 seeds)

- Seeds: 500 (IDs 1-500)
- Cluster sizes: 3, 5, and 7 nodes, rotated by seed
- Workload: 20-200 writes per seed (seeded count), submitted continuously over 6,000 simulated ms at 10 ms ticks
- Faults: seeded message loss, delay, duplication, leader isolation/partition, and one node crash followed by modeled WAL recovery
- Recovery: partition healed, crashed node restarted, random faults disabled, then 1,500 simulated ms of quiescence
- Progress gate: every seed submits its complete workload and must commit and apply at least one client write
- Committed index per seed: min=20, median=106.0, max=196
- Seeds with follower log truncation: 499
- Seeds with a leader change during outstanding replication: 500
- Seeds with crash and modeled WAL recovery: 500
- Seeds with seeded message loss: 500
- The CSV records each run's workload, committed index/writes, truncations, leadership overlap, recovery, loss, and partition coverage.

Raw per-seed records: [phase2-simulation-results-500.csv](./phase2-simulation-results-500.csv)

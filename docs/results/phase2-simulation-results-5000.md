# Phase 2 Simulation Progress Results (5,000 seeds)

- Seeds: 5000 (IDs 1–5000)
- Cluster sizes: 3, 5, and 7 nodes, rotated by seed
- Workload: 20–200 writes per seed (seeded count), submitted continuously over 6,000 simulated ms at 10 ms ticks
- Faults: seeded message loss, delay, duplication, leader isolation/partition, and one node crash followed by modeled WAL recovery
- Recovery: partition healed, crashed node restarted, random faults disabled, then 1,500 simulated ms of quiescence
- Progress gate: every seed submits its complete workload and must commit and apply at least one client write
- Committed index per seed: min=15, median=106.0, max=201
- Seeds with follower log truncation: 4978
- Seeds with a leader change during outstanding replication: 4998
- Seeds with crash and modeled WAL recovery: 5000
- Seeds with seeded message loss: 5000
- The CSV records each run's workload, committed index/writes, truncations, leadership overlap, recovery, loss, and partition coverage.

Raw per-seed records: [phase2-simulation-results-5000.csv](./phase2-simulation-results-5000.csv)

# Phase 2 Simulation Progress Results

- Seeds: 5000 (IDs 1–5000)
- Cluster sizes: 3, 5, and 7 nodes, rotated by seed
- Per seed: 5,000 ms with seeded faults, one replicated write proposed, then 1,000 ms more with faults enabled
- Progress gate: every seed must commit and apply the proposed write; any zero-commit or non-applied write fails the test
- Metric: maximum committed log index observed across the cluster at the end of that seed, including Raft no-op entries
- Committed entries per seed: min=2, median=2.0, max=2
- Applied index per seed is recorded separately in the CSV; every seed reached the proposed write index

Raw per-seed records: [phase2-simulation-results.csv](./phase2-simulation-results.csv)

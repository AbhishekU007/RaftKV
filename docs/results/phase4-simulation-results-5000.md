# Phase 4 Snapshot Simulation Results (5000 seeds)

- Workload: continuous seeded client writes with partitions, crashes, recovery, loss, and duplication
- Committed index per seed: min=32, median=171.0, max=496
- Seeds with a local snapshot taken: 4413
- Seeds installing a snapshot on a lagging follower: 3855
- Seeds recovering after a crash during snapshot creation: 4413
- Per-seed counts and outcomes: [phase4-simulation-results-5000.csv](./phase4-simulation-results-5000.csv)

The simulator checks all five Raft invariants and snapshot durability after each tick and delivered message.
Snapshot payloads in the simulator include applied log history, and production KV snapshots include the dedupe table.

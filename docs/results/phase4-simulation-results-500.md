# Phase 4 Snapshot Simulation Results (500 seeds)

- Workload: continuous seeded client writes with partitions, crashes, recovery, loss, and duplication
- Committed index per seed: min=30, median=172.0, max=531
- Seeds with a local snapshot taken: 440
- Seeds installing a snapshot on a lagging follower: 395
- Seeds recovering after a crash during snapshot creation: 440
- Per-seed counts and outcomes: [phase4-simulation-results-500.csv](./phase4-simulation-results-500.csv)

The simulator checks all five Raft invariants and snapshot durability after each tick and delivered message.
Snapshot payloads in the simulator include applied log history, and production KV snapshots include the dedupe table.

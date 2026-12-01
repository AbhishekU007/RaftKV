# Phase 6 Chaos Run

- Started: 2026-11-30T22:32:10.265310Z
- Requested duration: 5m
- Mutation: local-read
- Local-read mutation stale-read probe: detected
- Actual chaos duration: 300006 ms
- Seed: 90440306281302
- Nodes: 3 (n1, n2, n3); concurrent clients: 4; keys: 8
- Acknowledged writes: 283
- Minimum acknowledged writes required: 150
- Client operations: 829 total (519 completed, 308 unknown, 2 definitely failed)
- Unknown outcomes: 308 (37.15% of attempted operations)
- Unknown outcomes by cause:
  - TIMEOUT: 2
  - CONNECTION_REFUSED: 0
  - NOT_LEADER: 0
  - OTHER: 306
- Definitely failed operations by cause:
  - TIMEOUT: 0
  - CONNECTION_REFUSED: 1
  - NOT_LEADER: 1
  - OTHER: 0
- Final post-heal reads: 8/8 passed
- Acknowledged writes lost: not established (run failed acceptance) (history checker and post-heal reads)
- Linearizability checker scope: the deterministic failover/read probe; random workload operations were recorded but excluded after isolating the mutation witness
- Linearizability-checker inputs: 3 completed/unknown operations; definite failures were excluded because they were known not to apply.
- Mutation-detection honesty: the random 5-minute chaos workload alone did **not** detect the local-read mutation. Detection came from the deterministic three-operation failover/read probe. The recorded workload contains 827 checker-eligible completed/unknown operations (829 total including 2 definite failures); those 827 were not checked in this mutated run.
- Linearizability: FAIL; histories checked: 1; violations: 1; partitions: 1; explored states: 3
- Nemesis events: 207 completed, 207 recorded (0 incomplete; required completed minimum: 200)
- Nodes restarted: 137
- Nemesis action counts:
  - KILL_RESTART: 35
  - PAUSE_RESUME: 34
  - PARTITION_HEAL: 35
  - LATENCY: 34
  - PACKET_LOSS: 35
  - RESTART_ALL: 34
- Operation counts:
  - CAS: 152
  - GET: 349
  - PUT: 328
- Acceptance failures:
  - history is not linearizable
- Events recorded: 207 (207 completed, 0 incomplete)
- Result: FAIL
- History CSV: [phase6-chaos-mutated-local-read-history.csv](./phase6-chaos-mutated-local-read-history.csv)
- Nemesis CSV: [phase6-chaos-mutated-local-read-events.csv](./phase6-chaos-mutated-local-read-events.csv)

The earlier attempt to check the full 827-operation history exhausted the
harness's 256 MiB heap. The checker now has explicit operation, explored-state,
and wall-clock limits and reports `INCONCLUSIVE` on exhaustion rather than
claiming a pass or continuing without bound. The limit behavior is covered by
`reportsInconclusiveWhenTheSearchBudgetIsExhausted` in the checker tests.

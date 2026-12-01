# Phase 6 Chaos Run

- Started: 2026-12-01T16:43:22.954032100Z
- Requested duration: 15m
- Mutation: none
- Local-read mutation stale-read probe: not run
- Actual chaos duration: 900049 ms
- Seed: 90440306281302
- Nodes: 3 (n1, n2, n3); concurrent clients: 4; keys: 8
- Acknowledged writes: 372
- Minimum acknowledged writes required: 450
- Client operations: 2395 total (945 completed, 1130 unknown, 320 definitely failed)
- Unknown outcomes: 1130 (47.18% of attempted operations)
- Unknown outcomes by cause:
  - TIMEOUT: 23
  - CONNECTION_REFUSED: 0
  - NOT_LEADER: 0
  - OTHER: 1107
- OTHER unknowns by exception class / gRPC status description / cause chain:
  - io.grpc.StatusRuntimeException | UNAVAILABLE | description=Network closed for unknown reason | root=io.grpc.StatusRuntimeException | causes=io.grpc.StatusRuntimeException: UNAVAILABLE: Network closed for unknown reason: 1107 (ambiguous; could have applied)
- Definitely failed operations by cause:
  - TIMEOUT: 0
  - CONNECTION_REFUSED: 99
  - NOT_LEADER: 185
  - OTHER: 36
- Final post-heal reads: 8/8 passed
- Acknowledged writes lost: not established (run failed acceptance) (history checker and post-heal reads)
- Linearizability checker scope: the complete recorded history
- Linearizability-checker inputs: 2075 completed/unknown operations; definite failures were excluded because they were known not to apply.
- Linearizability: INCONCLUSIVE; histories submitted: 1; violations: 0; inconclusive: 1; partitions: 8; explored states: 25000; limits: 4096 operations/key, 25000 states, 10 seconds
- Nemesis events: 506 completed, 506 recorded (0 incomplete; required completed minimum: 200)
- Nodes restarted: 339
- Nemesis action counts:
  - KILL_RESTART: 84
  - PAUSE_RESUME: 84
  - PARTITION_HEAL: 85
  - LATENCY: 84
  - PACKET_LOSS: 84
  - RESTART_ALL: 85
- Operation counts:
  - CAS: 458
  - GET: 1039
  - PUT: 898
- Acceptance failures:
  - history check was inconclusive within its time/state budget
  - acknowledged writes 372 below minimum 450
- Events recorded: 506 (506 completed, 0 incomplete)
- Result: FAIL
- History CSV: [phase7c-chaos-15m-reconnect-fix-history.csv](./phase7c-chaos-15m-reconnect-fix-history.csv)
- Nemesis CSV: [phase7c-chaos-15m-reconnect-fix-events.csv](./phase7c-chaos-15m-reconnect-fix-events.csv)

## Post-run recovery diagnostics

The acceptance failure was the 25,000-state checker budget and the 450-write
minimum (372 acknowledged); the checker reported no violation but did not
complete, so this is not a linearizability pass. All 506 nemesis events
completed, including 85 partition/heal events, with no incomplete event. After
the run, all three containers were running with their configured IP addresses,
all `tc qdisc show` outputs were `noqueue`, and the cluster had a stable n3
leader at term 208 with commit/applied index 913. The saved final status
responses showed matching commit/applied indices on n1, n2, and n3. This
confirms that the Windows-safe Docker network-address template fix allowed
partition recovery throughout this run; it does not resolve the run's workload
minimum or checker-budget failures.

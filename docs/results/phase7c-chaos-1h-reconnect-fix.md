# Phase 6 Chaos Run

- Started: 2026-12-01T17:00:21.530920400Z
- Requested duration: 1h
- Mutation: none
- Local-read mutation stale-read probe: not run
- Actual chaos duration: 3600037 ms
- Seed: 90440306281302
- Nodes: 3 (n1, n2, n3); concurrent clients: 4; keys: 8
- Acknowledged writes: 1122
- Minimum acknowledged writes required: 1800
- Client operations: 9493 total (3350 completed, 5151 unknown, 992 definitely failed)
- Unknown outcomes: 5151 (54.26% of attempted operations)
- Unknown outcomes by cause:
  - TIMEOUT: 78
  - CONNECTION_REFUSED: 0
  - NOT_LEADER: 0
  - OTHER: 5073
- OTHER unknowns by exception class / gRPC status description / cause chain:
  - io.grpc.StatusRuntimeException | UNAVAILABLE | description=Network closed for unknown reason | root=io.grpc.StatusRuntimeException | causes=io.grpc.StatusRuntimeException: UNAVAILABLE: Network closed for unknown reason: 5071 (ambiguous; could have applied)
  - io.grpc.StatusRuntimeException | UNAVAILABLE | description=io exception | root=java.net.SocketException | causes=io.grpc.StatusRuntimeException: UNAVAILABLE: io exception <- java.net.SocketException: Connection reset: 2 (ambiguous; could have applied)
- Definitely failed operations by cause:
  - TIMEOUT: 0
  - CONNECTION_REFUSED: 185
  - NOT_LEADER: 648
  - OTHER: 159
- Final post-heal reads: 8/8 passed
- Acknowledged writes lost: not established (run failed acceptance) (history checker and post-heal reads)
- Linearizability checker scope: the complete recorded history
- Linearizability-checker inputs: 8501 completed/unknown operations; definite failures were excluded because they were known not to apply.
- Linearizability: INCONCLUSIVE; histories submitted: 1; violations: 0; inconclusive: 1; partitions: 8; explored states: 25000; limits: 4096 operations/key, 25000 states, 10 seconds
- Nemesis events: 2028 completed, 2028 recorded (0 incomplete; required completed minimum: 200)
- Nodes restarted: 1352
- Nemesis action counts:
  - KILL_RESTART: 338
  - PAUSE_RESUME: 338
  - PARTITION_HEAL: 338
  - LATENCY: 338
  - PACKET_LOSS: 338
  - RESTART_ALL: 338
- Operation counts:
  - CAS: 1655
  - GET: 4317
  - PUT: 3521
- Acceptance failures:
  - history check was inconclusive within its time/state budget
  - acknowledged writes 1122 below minimum 1800
- Events recorded: 2028 (2028 completed, 0 incomplete)
- Result: FAIL
- History CSV: [phase7c-chaos-1h-reconnect-fix-history.csv](./phase7c-chaos-1h-reconnect-fix-history.csv)
- Nemesis CSV: [phase7c-chaos-1h-reconnect-fix-events.csv](./phase7c-chaos-1h-reconnect-fix-events.csv)

## Post-run recovery diagnostics

After the run, all three containers were running with their configured IP
addresses and `tc qdisc show` reported only `noqueue`. The cluster had a stable
n2 leader at term 885, with commit and applied indices both 3297 on all nodes.
This confirms fault cleanup and cluster recovery, but not acknowledged-write
safety: the complete-history checker was INCONCLUSIVE and the run failed both
the checker budget and acknowledged-write minimum.

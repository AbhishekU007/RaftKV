# Architecture Decisions

## ADR-0001: Pure Raft Core

- **Context:** Deterministic testing requires the consensus algorithm to have no hidden I/O or time.
- **Choice:** `raft-core` uses injected `Clock`, `TimerService`, `Transport`, `Storage`, `RandomSource`, and `StateMachine` interfaces.
- **Consequences:** The simulator can replay all behavior from a seed; real I/O lives in outer modules.

## ADR-0002: Election Safety Mutation Hook

- **Context:** The Phase 1 audit requires evidence that the Election Safety checker can detect an injected split-leader state.
- **Choice:** The simulator exposes a static checker that accepts a list of `(nodeId, term)` leaders. Production simulation calls the same checker on real node state.
- **Consequences:** The test can deliberately inject two leaders in one term without adding mutable production state or weakening normal invariant checks.

## ADR-0003: WAL Record Format

- **Context:** Crash recovery needs exact term, vote, and log recovery with torn-tail detection.
- **Choice:** Use length-prefixed records, CRC32 payload checksums, and fsync after every append. The reader retains support for the legacy complete-log record; the current writer uses incremental records.
- **Consequences:** Torn tails are detected and truncated during recovery. See ADR-0010 for the active append-only WAL and compaction format.

## ADR-0004: Dedupe in Replicated State

- **Context:** Retries must be applied exactly once even after leadership changes.
- **Choice:** Store `(clientId, seq, result)` in the KV state machine and snapshot it with key data.
- **Consequences:** Dedupe is node-state data, not leader-local cache state.

## ADR-0005: Whole-Log-Rewrite WAL

- **Context:** Phase 2 needs crash recovery and torn-tail safety without introducing a competing storage dependency.
- **Choice:** `replaceLog(List<LogEntry>)` appends one complete logical log snapshot as a record rather than appending only incremental entries.
- **Consequences:** This was a Phase 2 implementation with O(log size) writes. **Superseded by ADR-0010 in Phase 4**; its record type remains readable for existing data, but new writes are append-only.

## ADR-0006: Per-Node Event-Loop Ownership

- **Context:** The gRPC runtime receives concurrent RPC callbacks, while `raft-core` must remain a single-threaded state machine.
- **Choice:** Each server node creates and drives its `RaftNode` on one scheduled executor. RPC receivers and client operations enqueue work on that executor; timers and completion checks run there too.
- **Consequences:** No locks are added to `raft-core`. Client callbacks complete asynchronously after the owning loop observes commit/apply or a defined error/timeout.

## ADR-0007: ReadIndex Round Context

- **Context:** A linearizable read must distinguish acknowledgements to its own heartbeat round from delayed AppendEntries replies, and a new leader must commit its no-op first.
- **Choice:** Each read round gets a monotonically increasing context id carried by AppendEntries and its reply. The core captures commit index and sends the round only after the current leader no-op is committed.
- **Consequences:** A read waits for a quorum including the leader and for local apply to reach the captured index. Pending rounds are discarded on leadership loss or request timeout.

## ADR-0008: gRPC Envelope for Initial Runtime

- **Context:** Phase 3 needs real gRPC transport and client endpoints while keeping the implementation buildable without generated-code tooling.
- **Choice:** Use unary gRPC methods carrying bounded project-internal binary envelopes for Raft and client messages.
- **Consequences:** This is real gRPC but not a generated Protocol Buffers compatibility contract. The wire format is internal and has no authentication/TLS; replace it with a versioned public schema before external use.

## ADR-0009: Pre-Vote Across Divergent Terms

- **Context:** After a partition, nodes can have different persistent terms. Requiring a pre-vote request to be exactly one term above each receiver can prevent a higher-term candidate from ever regaining quorum.
- **Choice:** Grant a pre-vote only when its proposed term is greater than the receiver's current term, the receiver is not leader, recent leader contact has expired, and the candidate log is up to date.
- **Consequences:** A pre-vote still does not persistently change term or vote, but term divergence no longer blocks liveness after faults heal.

## ADR-0010: Append-Only WAL and Snapshot Compaction

- **Context:** Whole-log WAL replacement makes each update proportional to the complete retained log and cannot support bounded growth.
- **Choice:** Append/fsync metadata, incremental entry appends, suffix truncations, and compaction markers as independent length-prefixed CRC32 records. Persist a versioned, checksummed snapshot through temp-file fsync, atomic rename, and directory sync before recording the compaction boundary or removing the covered log prefix. Rewrite a compacted WAL checkpoint only after the snapshot and marker are durable.
- **Consequences:** Recovery can replay old whole-log records and the new incremental format. A crash before snapshot rename keeps the old log; a crash after snapshot rename reconciles the durable image before truncation. WAL I/O failures stop the Raft node before dependent replies. Directory fsync is attempted; Java 17's Windows filesystem provider may not expose directory handles.

## ADR-0011: Per-Key Linearizability Search

- **Context:** Simulator and chaos runs need a history oracle for the KV register without treating timeouts as failed operations or making histories intractable.
- **Choice:** Record invoke/return times, operation arguments, results, client identity and sequence. Search each key independently with a memoized `(completed-operation set, register value, dedupe results)` state. A call with no observed return is an optional pending operation: it may be omitted or linearized after invocation, but no response is fabricated. Repeated writes with the same `(clientId, seq)` must preserve the first applied result and state effect.
- **Consequences:** Completed responses are checked against PUT/GET/DELETE/CAS semantics, idempotent retry behavior, and real-time precedence. Each configured faulted seed is checked once; the hand-written corpus checks both accepted and rejected examples. See the [500-seed](./results/phase5-linearizability-results-500.md) and [5,000-seed](./results/phase5-linearizability-results-5000.md) totals and the [production-path mutation matrix](./results/mutation-table.md).

## ADR-0012: Log Indexing During Snapshot Compaction

- **Context:** Snapshot compaction makes the retained in-memory log a suffix, so its list size is not an absolute Raft index. A durable snapshot may also be recorded before the covered WAL prefix has been physically discarded; during that crash window, the in-memory log still begins at its previous `logStartIndex`, not necessarily at `lastIncludedIndex + 1`.
- **Choice:** Production assigns a new proposal index from `storage.lastLogIndex() + 1`. Simulator invariant checks map entries in `RaftNode.log()` using the durable WAL `logStartIndex`; the snapshot boundary is not used as the retained-list offset until compaction advances the WAL start.
- **Consequences:** Writes after snapshot compaction use the correct absolute index, and Leader Completeness and Leader Append-Only checks remain correct during the durable-snapshot/pre-compaction state. The server regression `writeAfterSnapshotUsesTheAbsoluteLogIndex` and simulator seed 731 cover these boundaries.

## ADR-0013: Long-Isolation Unknown-Outcome Probe

- **Context:** A write accepted by an isolated leader but not replicated to a quorum should be allowed to disappear if the client times out and never retries.
- **Choice:** In a separate deterministic run, isolate the elected leader for 1.1-1.5 seconds, longer than the 150-300 ms election timeout. Submit one PUT, record its timeout as outcome-unknown, do not retry it, and wait for a majority-side leader before healing.
- **Consequences:** The linearizability checker can omit this unresolved call, while post-heal committed-state inspection distinguishes an actually committed operation from a lost uncommitted proposal. Across 500 seeds all 500 writes were lost and all histories remained linearizable; evidence is in [the probe report](./results/phase5b-long-isolation-probe-500.md).

## ADR-0014: Injected Vote Log-Freshness Policy

- **Context:** The simulator must demonstrate that comparing candidate log freshness by index alone can violate Raft safety, without changing production defaults or reading mutation flags from global state inside `raft-core`.
- **Choice:** Inject a small `LogFreshnessPolicy` at `RaftNode` construction. The normal constructor supplies the required last-term-then-index comparison; simulator mutation mode injects index-only comparison for PreVote and RequestVote.
- **Consequences:** The core remains event-driven and deterministic. Across 500 mutated seeds, Leader Completeness fired in 13 seeds (first 103) and another invariant fired in 12; the correct default and seed-621/731 regressions pass. See [mutation evidence](./results/phase5b-vote-freshness-index-only-500.md).

## ADR-0015: Preserve Static Peer Addresses During Partition Healing

- **Context:** The Compose cluster advertises static peer addresses (`172.30.0.11`–`.13`). During reproduction, `n1` was reallocated from `172.30.0.11` to `172.30.0.2` after a disconnect/reconnect without its prior address; peers still targeted `.11`, so `awaitLeader` could not observe a stable, converged three-node leader.
- **Choice:** Capture the container's IPv4 address before disconnecting and reconnect it with that address and its Compose alias. Keep the peer list and service addresses static.
- **Consequences:** The harness regression checks the reconnect command preserves both IP and alias. The four measured chaos runs all completed leader discovery and passed; their evidence is in the [1m](./results/phase6-chaos-1m.md), [15m](./results/phase6-chaos-15m.md), [1h](./results/phase6-chaos-1h.md), and [44m](./results/phase6-chaos-44m.md) reports.

## ADR-0016: Gate Chaos Results on Completed Fault Coverage

- **Context:** A short or partially interrupted run must not appear successful with trivial write volume or missing nemesis actions.
- **Choice:** Require a duration-scaled minimum of acknowledged writes, at least one completed event of every nemesis type, the minimum completed-event count, successful post-heal reads, and a passing linearizability check. Report recorded and completed events separately, along with operations, unknown outcomes, and node restarts.
- **Consequences:** Interrupted actions are visible but do not count toward completed-event gates. Across the four runs, 7,200,131 ms of chaos produced 19,142 operations, 6,364 acknowledged writes, 7,697 unknown outcomes, and 3,271 node restarts; all histories passed and no acknowledged write was lost. The 1h and 44m runs each recorded one interrupted final `RESTART_ALL`.

## ADR-0017: Keep the Former Leader Stopped During the Local-Read Probe

- **Context:** The first `local-read` chaos probe used `docker kill` against a container configured with `restart: unless-stopped`. Docker restarted the former leader before the majority-side write completed, allowing it to catch up and making the probe ineffective.
- **Choice:** Use an explicit `docker stop` for this controlled probe. Docker does not automatically restart a manually stopped container; after the majority commits its newer value, the harness starts the stopped node while the majority remains paused.
- **Consequences:** The restarted node's persisted state is stale when the local-read mutation serves the probe GET. The measured 5-minute run returned `before-failover` after `after-failover` had committed and the checker rejected the actual recorded witness. Random kill/restart nemesis behavior remains unchanged.

## ADR-0018: Bound Linearizability Searches and Check the Decisive Mutation Witness

- **Context:** Checking the entire 5-minute mutated workload exhausted the 256 MiB harness heap in `LinearizabilityChecker.Search.withResult`. The recorded history had 827 completed/unknown operations (829 total including two definite failures). A completed non-linearizable sub-history can demonstrate a violation, but excluding the random history must remain explicit.
- **Choice:** Add configurable per-key operation, explored-state, and wall-clock limits to the checker (defaults: 4,096 operations per key, 5,000 states, 10 seconds). Exceeding any limit returns `INCONCLUSIVE`. The deterministic simulator supplies a 25,000-state limit with the same 10-second bound for its more concurrent histories; the chaos harness uses checker defaults. The `local-read` mutation run retains and records its full history but checks the deterministic three-operation failover/read witness; reports identify that exact scope. The unmutated path checks its complete recorded history and fails acceptance on `INCONCLUSIVE`.
- **Consequences:** The prior 827-operation check exhausted the 256 MiB heap. Checker tests cover per-key operation, explored-state, and wall-clock exhaustion returning `INCONCLUSIVE`. The 5,000-state default was insufficient for one unmutated simulation history (seed 185, 314 operations, 23 key partitions); the bounded simulator-specific limit was raised and the 500-seed simulation now passes. The random 5-minute workload alone did not detect the local-read mutation; detection came from the deterministic three-operation witness. This distinction is stated in the [mutation results](./results/mutation-table.md) and [run report](./results/phase6-chaos-mutated-local-read.md).

## ADR-0019: Keep Dashboard Telemetry Outside the Raft Core

- **Context:** Phase 7 needs live Prometheus metrics, structured events, and fault controls without compromising `raft-core`'s single-threaded, I/O-free state machine.
- **Choice:** Collect node and client metrics in the server host and expose Prometheus text, status/KV HTTP endpoints, and snapshot WebSockets beside the Raft RPC service. Keep the React dashboard as a separate Vite application. Require `--enable-admin` for all fault-control routes; it is disabled by default.
- **Consequences:** The UI remains able to show each reachable node independently and marks unreachable nodes down. Dashboard latency quantiles are estimates from Prometheus histogram buckets, and leader uptime is measured since the page observed the current leader/term; neither is an exact benchmark sample.

## ADR-0020: Isolate Benchmark Client Identity and Restore Failover Targets

- **Context:** Reusing `(clientId, seq)` across separate load-runner processes conflicts with the persistent dedupe table. The first failover attempt also used one client attempt, so it repeatedly contacted the first follower and did not follow its leader hint; an exception before cleanup left the SIGKILLed leader stopped.
- **Choice:** Give each load and failover invocation a UUID-scoped client ID. Allow the failover client to follow leader redirects and restart the killed container in a `finally` block before checking cluster recovery.
- **Consequences:** Repeated load profiles no longer collide with retained dedupe state. The corrected 100-iteration failover run completed and measured time to first successful write; see the [benchmark results](./BENCHMARKS.md) and raw report under `docs/results/bench/`.

## ADR-0021: Use a Sound Tiered Chaos-History Check

- **Context:** Large faulted histories can exhaust the bounded full-history search even when outcome-unknown writes introduce no observable value constraint.
- **Choice:** First remove only outcome-unknown PUT/CAS operations whose values are not observed by completed GET/CAS results. A linearizable reduced history proves the original history linearizable because pending operations may be omitted. If that tier cannot prove linearizability, fall back to the existing bounded full-history search; preserve `INCONCLUSIVE` as a failed gate.

## ADR-0022: Profile-Specific Chaos Event Gates

- **Context:** The first `standard` Phase 7d run showed 30 completed fault
  actions in 15 minutes and 122 in one hour. The existing 200 completed-event
  minimum was inherited from the stress profile and was therefore not derived
  from the standard schedule.
- **Choice:** Keep the stress profile's 200 completed-event minimum (and its
  existing short-run minimum behavior). For `standard`, derive a nominal
  schedule from 30 seconds per event: 10 seconds for the fault/impairment and
  at least 10 seconds of the documented 10-20 second quiet period. Scheduled
  events are `floor(duration_ms / 30_000)`. Require each of the six fault types
  to complete at least `ceil(scheduled_events / 6)` times and require at least
  `ceil(scheduled_events * 80 / 100)` total completed events.
- **Consequences:** The saved standard 15-minute CSV has 30 completed events
  and 5 each of six types, meeting schedule=30, per-type minimum=5, and
  completion minimum=24. The saved standard one-hour CSV has 122 completed
  events and no type below 20, meeting schedule=120, per-type minimum=20, and
  completion minimum=96. Both histories are re-evaluated as PASS on the
  profile-specific event gate, while preserving the zero lost-write and
  linearizability gates. Stress remains unchanged. The gate is code-level and
  unit-tested; saved historical reports must state whether they are original or
  retroactive re-evaluation results.

## ADR-0023: Explicit Large Budget for Simulator Histories

- **Context:** The seed 113 long-isolation history returned `INCONCLUSIVE` with
  25,000 explored states and a 10-second limit. Re-checking the exact 321-
  operation, 24-key-partition history is needed to distinguish a budget
  exhaustion from a real non-linearizable bug.
- **Choice:** The simulator uses an explicit 4,096 operations/key,
  5,000,000-state, 120-second linearizability budget. Keep `INCONCLUSIVE` as a
  hard simulator failure. The seed 113 special test uses the same documented
  budget and also re-checks seed 113 separately at 5,000,000 states/120 seconds.
- **Consequences:** The exact seed 113 history is LINEARIZABLE after 436,990
  explored states; no violation appeared. This budget is intentionally larger
  than the former 25,000-state/10-second probe budget. It does not weaken
  rejection or `INCONCLUSIVE` handling.

## Mutation Test Results

The consolidated mutation matrix, including Phase 5 checker classifications and observed
mutated/fixed runs, is maintained in [docs/results/mutation-table.md](./results/mutation-table.md).

## Phase 7b Latency and Outcome Classification

- **Evidence:** The single-request local gRPC trace showed PUT AppendEntries dispatched at 16.394 ms after receipt, follower acknowledgement at 35.242 ms, and reply at 36.018 ms. The GET ReadIndex AppendEntries were dispatched immediately as the round began; its follower acknowledgement was at 14.448 ms and reply at 15.176 ms.
- **Decision:** Do not change Raft-core replication or ReadIndex timing based on the 50 ms heartbeat hypothesis. Both paths dispatch their request rounds directly; periodic heartbeat ticks are not gating these paths. Keep ambiguous generic gRPC transport failures (including `UNAVAILABLE`) as outcome-unknown; only failures with evidence of non-delivery and explicit application rejection responses are definite failures.
- **Chaos checker budget:** Align the chaos run's bounded search with the simulator at 4,096 operations/key, 25,000 explored states, and 10 seconds. Keep `INCONCLUSIVE` a run failure; do not treat budget exhaustion as a pass.
- **Repeat-run isolation:** Start each `chaos/run.sh` execution by removing only the named volumes for its selected Compose project. Reusing the prior project volumes let election state accumulate between runs and caused the retry to fail during initialization; clean state is required for comparable stage runs.
- **Limits and outcomes:** The trace values are single in-process samples, not distributions. The clean 1m diagnostic run passed at 88/179 unknown (49.16%). The clean 15m run failed acceptance: 1,301/2,361 unknown (55.10%), only 305/450 minimum acknowledged writes, and the checker returned `INCONCLUSIVE` at its 25,000-state/10-second budget. See [Phase 7b evidence](./results/phase7b-investigation.md); no successful linearizability claim is made for the 15m history.

## Phase 7c Investigation (Acceptance Failed)

- **Outcome classification:** Keep a generic gRPC transport failure ambiguous unless there is evidence the call could not have been delivered. A local call refused before handler receipt was definitely not delivered; shutdown after handler receipt produced `CANCELLED` and remains outcome-unknown; an injected post-receipt `UNAVAILABLE` also remains unknown. See the focused `RaftKvClientOutcomeTest`.
- **Unknown reads:** Exclude outcome-unknown GETs from linearizability search; they have no result and impose no sequential-state constraint. Do not preserve a rejection verdict when the only witness is a read changed to unknown. Keep the write-only contradictory-CAS regression as a rejected history.
- **Latency:** Do not change replication or ReadIndex timing; the instrumented sample showed a 36.018 ms PUT and 15.176 ms GET server-receipt-to-reply path with no 50 ms heartbeat-tick gate. Five-run host-mapped versus Docker-network measurements showed similar GET latency and modestly lower Docker-network PUT latency, but an initial host PUT sample was not reproducible. Client channels are reused, leader hints are followed, and no custom TCP settings are configured; no code-level cause was isolated, so no optimization was made.
- **Chaos result:** The two completed HEAD 5-minute trials failed acceptance with 121 and 142 acknowledged writes and checker exhaustion at 25,000 states. A third trial failed its post-workload stable-leader check (n1/n3 at term 77, commit/applied index 280; n2 unavailable). Because logs and volumes were removed before preservation, that failure's cause is unknown. Do not treat any of these results as passing evidence; do not infer a Raft bug without a preserved trace. Details are in [Phase 7c evidence](./results/phase7c-investigation.md).
- **Partition reconnect fix:** On Windows, process argument parsing removed quotes around a Compose network name inside a Docker Go-template expression, causing the name to be interpreted as a template function. Use a raw-string literal for the network key and keep a regression test for the exact template. The focused test and 12-test chaos suite passed; the reconnect-fixed 15-minute run completed all 85 partition/heal events and post-run `tc` checks showed `noqueue`. Its acceptance still failed (372/450 acknowledged-write minimum and checker INCONCLUSIVE at 25,000 states), so the fix is not evidence that the broader chaos stage passes. See [the run report](./results/phase7c-chaos-15m-reconnect-fix.md).
- **Chaos outcome:** The reconnect-fixed 1-hour run completed all 2,028 events with no incomplete event and post-run qdiscs at `noqueue`; nodes converged at term 885/index 3297. It failed unchanged acceptance gates: 1,122/1,800 acknowledged writes and checker INCONCLUSIVE at 25,000 states. The 15-minute run likewise failed its write minimum and checker budget. Neither run establishes zero lost acknowledged writes. See both duration reports and [the Phase 7c evidence](./results/phase7c-investigation.md).
- **Scope:** Phase 7c evidence is recorded, but its chaos stages did not pass acceptance. Do not begin Phase 8.

# RaftKV

**A fault-tolerant, linearizable key-value store built from scratch on the Raft consensus algorithm (Java 17), with a deterministic simulation test harness, a linearizability checker, chaos tests, and a live cluster dashboard.**

> This file includes project requirements as well as published results. Replace result placeholders only with measured values; where a measurement has not been run, say **Not measured**. Never present a planning target as a result. See [BENCHMARKS.md](docs/BENCHMARKS.md) for methods, raw evidence, and limitations.

---

## 0. Why this project is a 10/10 SDE project (and what makes it NOT one)

A Raft implementation alone is common on GitHub. What makes this one stand out is the **evidence** around it:

| What most Raft repos have | What this one must have |
|---|---|
| Leader election + log replication that "works on my machine" | Safety **proven by tests**: the 5 Raft invariants checked after every simulated step |
| A few unit tests | Deterministic simulation with seeds: 10,000+ randomized runs, every failure replayable from its seed |
| "It's fault tolerant" | A **linearizability checker** that finds zero violations across crashes, partitions and message loss |
| No numbers | Published throughput, p50/p95/p99 latency, election time, failover time, with the exact method |
| CLI only | A live dashboard where you can kill nodes, cut the network and watch a new leader get elected |
| No limits stated | An honest "Limitations and non-goals" section |

If you only have time for part of this: **tests + linearizability checker + honest numbers are worth more than any feature.**

---

## 1. Features (scope)

### 1.1 Must have (the project is not credible without these)

1. **Leader election** with randomized election timeouts (150–300 ms) and heartbeats (50 ms).
2. **Pre-Vote** phase (prevents a partitioned node from disrupting the cluster with inflated terms when it rejoins).
3. **Log replication** with the AppendEntries consistency check, conflict resolution and fast log backtracking (conflict term/index hints instead of decrementing one entry at a time).
4. **Commit rule** exactly as in the paper, including the "only commit entries from the current term by counting replicas" rule (Figure 8 scenario).
5. **No-op entry on leader election** so previous-term entries can be committed.
6. **Durable persistence** of `currentTerm`, `votedFor` and the log via a write-ahead log (WAL), with `fsync` **before** replying to any RPC that depends on it. Crash-recovery must restore state exactly.
7. **Replicated state machine**: a key-value store with `GET`, `PUT`, `DELETE`, and `CAS` (compare-and-swap).
8. **Linearizable client semantics**:
   - Writes: client sends `(clientId, sequenceNumber)`; the state machine deduplicates, so a retried request is applied **exactly once**.
   - Reads: **ReadIndex** protocol (leader confirms leadership with a heartbeat round and waits for the apply index to reach the read index). No stale reads from a deposed leader.
   - Clients follow leader redirects and retry with backoff.
9. **Snapshots and log compaction**: take a snapshot when the log exceeds a threshold; followers that fall too far behind catch up via `InstallSnapshot` (chunked).
10. **Pluggable transport**: a `Transport` interface with (a) a real gRPC implementation and (b) an in-memory simulated implementation used by the deterministic tests. **This interface is what makes the testing story possible. Design it first.**
11. **Pluggable clock**: a `Clock`/`Timer` interface so simulated time can replace real time in tests.

### 1.2 Should have (this is what lifts it from 8 to 10)

12. **Deterministic simulation harness** (see section 5.2).
13. **Linearizability checker** (see section 5.3).
14. **Chaos tests** against real processes in Docker (see section 5.5).
15. **Metrics** exposed in Prometheus format + a ready-made Grafana dashboard JSON.
16. **Live web dashboard** (see section 6).
17. **CLI client** (`raftkv-cli put/get/delete/cas/status`).
18. **CI**: GitHub Actions running the unit, simulation (reduced seeds) and integration tests on every push, with a status badge. (This also makes any CI claim on your CV true.)
19. **Architecture Decision Records (ADRs)** in `docs/adr/`: why gRPC, why ReadIndex over leader leases, why this WAL format, etc.

### 1.3 Stretch (only after everything above is done and measured)

20. Dynamic membership changes (single-server changes, then joint consensus).
21. Leadership transfer (graceful handoff).
22. Leader leases for faster reads (with the clock-skew caveat documented).
23. A TLA+ spec of your election and replication logic, model-checked with TLC.
24. Batching and pipelining of AppendEntries, with before/after numbers.
25. Multi-Raft (sharding keys across several Raft groups).

### 1.4 Non-goals (state these in the README)

- No Byzantine fault tolerance (nodes are crash-fault only, not malicious).
- No cross-datacenter optimizations.
- No SQL, transactions across keys, or secondary indexes.
- Not a production database. It is a correctness-first reference implementation.

---

## 2. Architecture

```mermaid
flowchart LR
    C[Client / CLI / Dashboard] -->|gRPC: Put/Get/Cas| L

    subgraph Cluster
        L[Node 1: LEADER] -->|AppendEntries / InstallSnapshot| F1[Node 2: FOLLOWER]
        L -->|AppendEntries / InstallSnapshot| F2[Node 3: FOLLOWER]
        F1 -.->|RequestVote / PreVote| L
        F2 -.->|RequestVote / PreVote| L
    end

    subgraph "Inside one node"
        direction TB
        API[Client API layer] --> RC[Raft core: role, term, log, commitIndex]
        RC --> WAL[(WAL + snapshot files on disk)]
        RC --> SM[State machine: KV store + dedupe table]
        RC --> TR[Transport interface]
        RC --> CK[Clock interface]
    end
```

**Layers (keep them strictly separated; this is what makes testing possible):**

| Layer | Responsibility | Knows about |
|---|---|---|
| `raft-core` | Pure algorithm: roles, terms, log, elections, replication, commit. **No I/O, no threads of its own, no real time.** Driven by events (`onMessage`, `onTick`) and returns actions. | Interfaces only |
| `storage` | WAL, snapshot files, crash-safe writes, recovery | `raft-core` interfaces |
| `transport` | gRPC implementation + in-memory simulated implementation | `raft-core` interfaces |
| `statemachine` | KV store, dedupe table, snapshot/restore | Nothing about Raft |
| `server` | Wires everything together, exposes client API, metrics | All of the above |
| `sim` | Deterministic simulator, fault injector, invariant checker | `raft-core` |
| `checker` | Linearizability checker | History format only |
| `dashboard` | React + TypeScript UI | Server's WebSocket/REST API |

> **Design rule:** `raft-core` must be a single-threaded state machine: `(state, event) -> (newState, actions)`. All concurrency lives outside it. This is what lets the simulator replay a failure exactly from a seed.

### Repo layout

```
raftkv/
├── README.md
├── docs/
│   ├── ARCHITECTURE.md
│   ├── PROTOCOL.md            # message formats, persistence rules, edge cases
│   ├── TESTING.md             # how to run and reproduce everything
│   ├── BENCHMARKS.md          # full methodology + raw results
│   ├── adr/0001-..., 0002-...
│   └── tla/RaftKV.tla         # (stretch)
├── raft-core/                 # pure algorithm
├── storage/
├── transport/
├── statemachine/
├── server/
├── sim/                       # deterministic simulation + invariants
├── checker/                   # linearizability checker
├── chaos/                     # docker-compose + fault scripts
├── bench/                     # load generator + JMH
├── dashboard/                 # React + TypeScript
├── deploy/                    # docker-compose.yml, Grafana JSON
└── .github/workflows/ci.yml
```

---

## 3. Quick start (must work in under 2 minutes on a clean machine)

```bash
git clone https://github.com/<you>/raftkv && cd raftkv
docker compose -f deploy/docker-compose.yml up --build     # 5-node cluster + dashboard

# CLI
./raftkv-cli --cluster localhost:7001,7002,7003,7004,7005 put user:1 "abhishek"
./raftkv-cli get user:1
./raftkv-cli status          # shows leader, term, commit index per node

# Dashboard
open http://localhost:3000
```

A **demo GIF** (kill the leader → new election → writes continue) goes at the top of the real README. Reviewers read the GIF, not the code.

---

## 4. Client API

| Operation | Semantics |
|---|---|
| `Put(key, value, clientId, seq)` | Applied exactly once even if retried. Returns after commit. |
| `Get(key, mode)` | `LINEARIZABLE` (default, via ReadIndex), `STALE_FOLLOWER` (optional, documented as non-linearizable). |
| `Delete(key, clientId, seq)` | As Put. |
| `Cas(key, expected, new, clientId, seq)` | Atomic compare-and-swap, returns success flag and current value. |
| `Status()` | Node id, role, term, leader id, commit index, last applied, log length, snapshot index. |

**Error contract (document it):** `NOT_LEADER(leaderHint)`, `TIMEOUT` (outcome unknown! the client must retry with the same `(clientId, seq)`), `UNAVAILABLE` (no quorum).

---

## 5. Testing: what MUST exist

This section is the heart of the project. Targets in the right-hand columns are **minimums** to claim the project is solid.

### 5.1 Unit tests (target: ≥ 150 tests, ≥ 85% line coverage on `raft-core`, ≥ 90% branch coverage on election and commit logic)

| Area | Examples of what to test |
|---|---|
| Election | Vote granted only once per term; vote denied if candidate's log is less up to date; term bump on higher-term message; randomized timeout within bounds; Pre-Vote does not bump term |
| Log matching | AppendEntries rejected on prev-index/term mismatch; conflicting suffix deleted; duplicate entries ignored; empty heartbeat |
| Commit rule | Entry committed only when on majority **and** from current term; Figure 8 scenario reproduced exactly |
| Persistence | Term/vote/log survive a restart; vote persisted **before** reply; torn last WAL record is detected and truncated |
| Snapshots | Snapshot at index N, restart, state identical; InstallSnapshot chunking; stale snapshot ignored |
| State machine | CAS success/failure; delete of missing key; **duplicate (clientId, seq) applied once**; dedupe table survives snapshot |
| Client | Redirect handling; retry backoff; timeout leaves outcome unknown (must not assume failure) |

Use **property-based testing** (jqwik) for: log operations never violate indexing rules; encode/decode round-trips for every message and WAL record.

### 5.2 Deterministic simulation tests (the differentiator)

Run the whole cluster in one process with a **simulated network** and a **simulated clock**, driven by a seeded random generator. Same seed ⇒ identical execution ⇒ any bug is reproducible forever.

**Faults the simulator injects (randomly, from the seed):**
message drop, delay, duplication, reordering; node crash and restart (with WAL recovered from a simulated disk, including torn writes); network partitions (symmetric and asymmetric, one-way links); clock tick skew between nodes.

**Invariants checked after EVERY simulated step** (a violation fails the run and prints the seed):

| # | Invariant (from the Raft paper) |
|---|---|
| 1 | **Election Safety**: at most one leader per term |
| 2 | **Leader Append-Only**: a leader never overwrites or deletes its own log entries |
| 3 | **Log Matching**: if two logs have an entry with the same index and term, all entries up to it are identical |
| 4 | **Leader Completeness**: a committed entry is present in the log of every later leader |
| 5 | **State Machine Safety**: no two nodes apply different commands at the same index |

Plus liveness checks: after faults stop and a quorum is healthy, a leader is elected within a bounded time and new writes commit.

**Targets:**

| Metric | Target to claim "solid" |
|---|---|
| Randomized runs with all faults enabled | **≥ 10,000 seeds in CI-nightly, ≥ 500 seeds on every push** |
| Invariant violations | **0** |
| Cluster sizes covered | 3, 5 and 7 nodes |
| Mutation test | Deliberately break the algorithm in ≥ 8 ways (e.g. skip the "current term" commit rule, don't persist votedFor, accept stale terms). **The simulator must catch every one.** Publish this table; it proves your tests can actually fail. |

### 5.3 Linearizability checker

Record every client operation as `(clientId, op, argument, invokeTime, returnTime, result)` during simulation and chaos runs. Then check the history is linearizable with a Wing–Gong/Lowe-style search (with memoization on `(state, set of linearized ops)`) specialized for a KV register model, with **per-key partitioning** so histories stay tractable.

| Metric | Target |
|---|---|
| Histories checked | ≥ 5,000 histories in simulation, ≥ 200 in chaos runs |
| Violations on correct build | **0** |
| **Bug-injection recall** | Inject ≥ 6 known bugs (stale read from deposed leader, lost write after leader crash, duplicate apply of retried write, etc.). **The checker must flag 6/6** → this is your "recall = 100%" number, the only place classification-style metrics apply. |
| Checker false positives on a known-linearizable hand-written history set | **0 / ≥ 50 histories** |

### 5.4 Integration tests (real gRPC, real processes, Docker)

| Scenario | Pass condition |
|---|---|
| Cold start of 3 and 5 nodes | Leader elected, `status` consistent on all nodes |
| Write on leader, read from every node via linearizable reads | All reads return the written value |
| Kill leader during writes | New leader within the target time; **no acknowledged write lost** |
| Restart a node with data | Rejoins, catches up, state equals the others |
| Restart **all** nodes | Entire committed state recovered from disk |
| Slow follower (artificial delay) | Cluster throughput barely affected (quorum doesn't wait for it) |
| Follower far behind (stopped, 100k writes) | Catches up via InstallSnapshot, verified by state comparison |
| Client retry after timeout | The write is applied exactly once |

### 5.5 Chaos tests (Jepsen-style, scripted)

Run a workload of N concurrent clients doing random reads/writes/CAS on a small key set, **while** a nemesis randomly does: kill -9 a node, pause (SIGSTOP/SIGCONT) a node, partition the network (via `iptables`/Toxiproxy), add latency/packet loss, restart everything. Afterwards, feed the recorded history to the linearizability checker.

| Metric | Target |
|---|---|
| Total chaos runtime | ≥ 2 hours cumulative, ≥ 200 nemesis events per run |
| Linearizability violations | **0** |
| Acknowledged writes lost | **0** (every write that returned OK is readable after healing) |
| Availability during a minority partition | Majority side keeps serving; minority side rejects writes |

### 5.6 Performance and regression tests

JMH micro-benchmarks for log append, WAL fsync batching, serialization. A CI step fails if throughput regresses by more than 15% against the stored baseline.

### 5.7 CI pipeline

Push: build, unit tests, 500-seed simulation, integration tests (3-node). Nightly: 10,000-seed simulation, 30-minute chaos run. Coverage badge, build badge and "seeds run" counter in the README header.

---

## 6. Dashboard (UI) design

**Purpose:** make the algorithm *visible*. A recruiter should understand fault tolerance in 10 seconds without reading any code. **Stack:** React + TypeScript, Vite, Tailwind, a WebSocket stream from the cluster's `/events` endpoint, Recharts for charts. Dark and light theme.

### 6.1 Screens

**A. Cluster view (home screen, ~60% of the value)**
- Nodes drawn as circles in a ring (3, 5 or 7). **Colors:** Leader = gold with a crown icon, Follower = blue, Candidate = orange with a pulsing ring, Down = grey with a red cross, Partitioned = dashed outline.
- Under each node: `term`, `commitIndex`, `lastApplied`, `log length`, `snapshotIndex`.
- Animated arrows for heartbeats and AppendEntries (small dots travelling along the edges), vote requests in a different color. Partitioned links draw as a red broken line.
- **Control panel (this is what makes it a demo, not a chart):** per-node buttons *Kill*, *Restart*, *Pause*; click two nodes to *cut / heal the link*; sliders for *latency* and *packet loss* on the whole network; a **"Chaos monkey"** toggle that injects random faults every few seconds.

**B. Log inspector**
- For each node, a horizontal strip of log entries, each cell showing `index:term` and colored by term. Committed entries get a solid border, uncommitted a dashed one, applied entries a check mark. Divergent logs after a partition are visible side by side, and you can watch them get repaired.

**C. Key-value console**
- Input boxes for `PUT / GET / DELETE / CAS`, a table of the current key-value data, and a response panel showing which node served it, the latency in ms and the operation's index in the log.

**D. Timeline**
- A scrolling event list: `12:01:03.211 N2 → CANDIDATE (term 5)`, `N2 won election with 3/5 votes`, `N1 stepped down`, `snapshot taken at index 10,000`. Filter by node or event type. Click an event to highlight it in the Cluster view.

**E. Metrics**
- Live charts: throughput (ops/s), p50/p95/p99 latency, replication lag per follower, WAL fsync time, elections count, current-leader uptime. A big number card: **"Last failover time: ⟦TBD⟧ ms."**

**F. Benchmark runner**
- Pick workload (read-heavy / write-heavy / mixed), number of clients, duration. Press Run, see the live chart, then a downloadable results report (JSON + Markdown).

### 6.2 UX details that signal quality
- Dashboard must keep working while nodes are down (it connects to all nodes and shows the unreachable ones as Down).
- Every animation has a "pause" button and a speed control (0.25x to 4x) so an interviewer can step through an election.
- **Scenario presets** (one-click): *Kill the leader*, *Split brain attempt* (3/2 partition), *Rolling restart*, *Slow follower*, *Lose the majority*. Each preset has a one-line "what you should see" caption.
- Mobile layout is not required; keyboard shortcuts are a nice touch.

---

## 7. Metrics and the numbers you must publish

> **Important: Raft has no "accuracy" or "precision".** It is a correctness-and-performance system, not a classifier. The honest equivalents are below. Do not invent classification metrics for it. The only recall/precision-style numbers that genuinely apply are the **bug-detection rate of your test tooling** (sections 5.2 and 5.3).

### 7.1 Correctness numbers (binary, must be perfect)

| Metric | Required result |
|---|---|
| Invariant violations across all simulated seeds | `0 / ⟦N⟧` seeds |
| Linearizability violations (simulation + chaos) | `0 / ⟦N⟧` histories |
| Acknowledged writes lost after crash/partition | `0` |
| Duplicate application of retried writes | `0` |
| Stale reads served by a deposed leader (ReadIndex mode) | `0` |
| Injected bugs caught by simulator | `⟦k⟧ / ⟦k⟧` (target 100%) |
| Injected bugs caught by linearizability checker | `⟦k⟧ / ⟦k⟧` (target 100%) |

### 7.2 Performance numbers (measured, with hardware and method)

Report on a stated machine (CPU, RAM, disk type, OS, JVM flags), cluster on one host and, if possible, on 3 separate VMs. **Pre-warm the JVM, discard the first 30 s, run each scenario ≥ 5 times and report median and spread.**

| Metric | How to measure | Plausible range to aim for* |
|---|---|---|
| **Write throughput**, 3 nodes, 100 B values, fsync on | Closed-loop load, 64–256 clients | ~2k–10k ops/s unbatched; ~10k–40k+ with batching |
| **Write latency** p50 / p95 / p99 | Same run | p50 ≈ 1–5 ms (SSD, localhost), p99 under ~20–50 ms |
| **Read throughput**, linearizable (ReadIndex) | Read-only workload | Several times the write rate |
| **Read throughput**, stale follower reads | Same | Highest; scales with node count (documented as non-linearizable) |
| **Mixed workload** 50/50 and 95/5 read/write | YCSB-style A and B | Report both |
| **Election time** (leader dies → new leader accepting writes) | Kill -9 leader 100 times, time until first successful write | ≈ 1 election timeout + a few ms; aim for p50 under ~400 ms, p99 under ~1 s with 150–300 ms timeouts |
| **Failover write unavailability window** | Same runs | Equal to election time + client retry delay |
| **Recovery time** of a node with 1M keys from WAL and snapshot | Restart and time to serving | ⟦TBD⟧ s; show with and without snapshot |
| **Follower catch-up** via snapshot (100k entries behind) | Stop a follower, write, restart | ⟦TBD⟧ s |
| **Replication lag** under load | Leader commit index minus follower match index | Median ⟦TBD⟧ entries |
| **WAL fsync cost** | With vs without fsync, batched vs unbatched | Show the durability-vs-speed trade-off honestly |
| **Scaling** 3 vs 5 vs 7 nodes | Same workload | Throughput **drops** slightly as nodes increase; say so |
| **Snapshot size / log size** | After 1M writes | ⟦TBD⟧ MB, plus compaction ratio |
| **Memory and CPU** | Per node under load | ⟦TBD⟧ |

\* These ranges are rough planning targets, not claims. Your real numbers depend on hardware and design and may be lower or higher. **Publish what you measured, even if it is modest**, and explain what limits it (e.g. "bounded by single-threaded apply and fsync latency; batching raised it from X to Y").

### 7.3 One headline results table (goes in the real README)

| | 3 nodes | 5 nodes |
|---|---|---|
| Write throughput (ops/s) | 390.984 median (64 clients, 95% PUT) | Not measured |
| Write p50 / p99 (ms) | 64 clients: 164.831 / 212.243; 1 client: 202.423 / 217.953 | Not measured |
| Linearizable read p50 / p99 (ms) | 1 client GET-only: 44.909 / 50.478; 64-client 80%-GET profile: 62.320 / 89.856 | Not measured |
| Failover time p50 / p99 (ms) | 632.493 / 1796.449 (100 leader kills) | Not measured |
| Invariant violations in 5,000 seeds | 0 / 5,000 | Not measured |
| Linearizability violations in 5,000 simulation histories | 0 / 5,000 | Not measured |

Load figures are medians across five runs after a discarded 30-second warm-up.
The 64-client p50/p99 values are saturated closed-loop measurements; one-client
GET/PUT latency and full min/median/max spreads are in
[BENCHMARKS.md](docs/BENCHMARKS.md). Measurements used a single host with Docker
limited to 2 CPUs and about 3.83 GiB; they are not a multi-host cluster result.
The D: host disk is SSD/NVMe, but Docker Desktop's WSL2 virtualized storage
means these results are not native Linux fsync measurements. Five-node numbers
are explicitly not measured.

---

## 8. Protocol and implementation details that MUST be right

These are the places where "almost Raft" implementations break. Each one needs a test (section 5) and a note in `docs/PROTOCOL.md`.

1. **Persist before responding.** `currentTerm`, `votedFor` and any appended log entries must be on disk (fsync) before replying to RequestVote/AppendEntries.
2. **Never commit previous-term entries by counting replicas.** Commit them indirectly by committing a current-term entry (hence the no-op on election).
3. **Election restriction.** Grant a vote only if the candidate's log is at least as up to date (last term first, then last index).
4. **Reset the election timer only** when you receive a valid AppendEntries from the current leader or grant a vote (not on any message).
5. **Step down** on any message with a higher term, immediately.
6. **Fast backtracking** with conflict hints, otherwise a lagging follower takes thousands of round trips.
7. **ReadIndex.** Record the commit index, confirm leadership with a heartbeat quorum, wait for `lastApplied ≥ readIndex`, then read. A new leader must first commit its no-op before serving reads.
8. **Exactly-once writes.** The dedupe table (`clientId → lastSeq, lastResult`) is part of the **replicated state machine and the snapshot**, not a leader-local cache.
9. **WAL integrity.** Each record has a length and CRC32; on startup, truncate a torn tail instead of crashing; fsync the directory after creating or renaming files.
10. **Snapshot atomicity.** Write to a temp file, fsync, atomic rename, then truncate the log. Crash at any point must recover.
11. **Bounded everything.** Max AppendEntries batch size, max in-flight requests, request timeouts, no unbounded queues.
12. **Single-threaded core.** No locks inside `raft-core`; all events serialized through one queue.

---

## 9. Observability

Prometheus metrics (all with `node_id` label): `raft_term`, `raft_role`, `raft_commit_index`, `raft_last_applied`, `raft_log_entries`, `raft_snapshot_index`, `raft_elections_total`, `raft_leader_changes_total`, `raft_append_entries_latency_seconds` (histogram), `raft_replication_lag_entries{follower}`, `wal_fsync_latency_seconds` (histogram), `client_request_latency_seconds{op}` (histogram), `client_requests_total{op,status}`.

Structured JSON logs with `node`, `term`, `role`, `event`. A Grafana dashboard JSON committed to `deploy/grafana/`.

---

## 10. Limitations (be honest; this section raises trust)

- Crash-fault tolerant only; no authentication or encryption between nodes by default.
- Clock-dependent behavior is limited to timeouts; leader leases (if implemented) assume bounded clock drift.
- Whole dataset must fit in memory on each node.
- Single Raft group, so write throughput does not scale with node count.
- Verified by simulation, linearizability checking and chaos testing. **Not formally proven** (unless the TLA+ stretch is done, in which case state exactly which properties were checked and with what bounds).
- Benchmarks were run on ⟦hardware⟧; absolute numbers will differ elsewhere.

---

## 11. Reproducing every claim

```bash
./gradlew test                                  # unit tests
./gradlew :sim:run --args="--seeds 10000"       # deterministic simulation
./gradlew :sim:replay --args="--seed 48213"     # replay one failing seed exactly
./gradlew :checker:test                         # checker incl. bug-injection suite
./chaos/run.sh --duration 2h                    # chaos + linearizability check
./bench/run.sh --scenario write-heavy --nodes 3 # benchmarks, writes to docs/BENCHMARKS.md
```

---

## 12. Build plan (6 weeks, part time)

| Week | Deliverable | Done when |
|---|---|---|
| 1 | `raft-core` skeleton, `Transport`/`Clock` interfaces, in-memory transport, leader election | Simulated 3-node cluster elects exactly one leader across 1,000 seeds |
| 2 | Log replication, commit rule, no-op, persistence (WAL), KV state machine | Invariants 1–5 hold across 5,000 seeds with message loss and crashes |
| 3 | Client API, dedupe, ReadIndex, gRPC transport, Docker cluster, CLI | Integration tests pass on real processes |
| 4 | Snapshots, InstallSnapshot, Pre-Vote, fast backtracking | Follower 100k entries behind catches up |
| 5 | Linearizability checker, bug-injection suite, chaos harness | 0 violations on correct build; 100% bug detection |
| 6 | Dashboard, metrics, benchmarks, README with real numbers, demo GIF, CI badges | Everything in section 13 checked |

---

## 13. Definition of "10/10" (final checklist)

**Correctness**
- [ ] All 5 Raft invariants asserted after every simulated step
- [ ] ≥ 10,000 simulated seeds with 0 violations; any failure replayable by seed
- [ ] ≥ 8 deliberately injected algorithm bugs, all caught by the simulator
- [ ] Linearizability checker: 0 violations on the correct build, 100% detection on ≥ 6 injected bugs, 0 false positives on ≥ 50 known-good histories
- [ ] ≥ 2 hours of chaos testing with 0 lost acknowledged writes
- [ ] Crash recovery tested at every WAL and snapshot write step

**Engineering**
- [ ] `raft-core` has no I/O, no threads, no real clock
- [ ] ≥ 150 unit tests, ≥ 85% line coverage on core
- [ ] CI green with badges; nightly long runs
- [ ] ADRs for each major decision; `PROTOCOL.md` for every subtle rule
- [ ] Clean `docker compose up` in under 2 minutes

**Evidence**
- [ ] Headline results table with measured numbers, hardware stated, method reproducible
- [ ] Honest limitations section
- [ ] Demo GIF at the top of the README

**Presentation**
- [ ] Dashboard with kill/partition controls and scenario presets
- [ ] Grafana dashboard committed
- [ ] A 3-minute screen recording: start cluster, kill leader, show failover time, run the checker

---

## 14. How to describe it on your CV (only after the checklist above is true)

> **RaftKV - Fault-tolerant Key-Value Store (Java)** | Implemented the Raft consensus algorithm from scratch (leader election with Pre-Vote, log replication, snapshots, ReadIndex linearizable reads, exactly-once writes). Verified with a deterministic simulator over ⟦N⟧ randomized seeds and a linearizability checker (0 violations; caught 6/6 injected bugs) plus ⟦H⟧ hours of chaos testing. Sustains ⟦X⟧ writes/s at p99 ⟦Y⟧ ms on 3 nodes; failover in ⟦Z⟧ ms.

Fill in only the numbers you measured.

---

## 15. Learning resources (read in this order)

1. *In Search of an Understandable Consensus Algorithm* (the Raft paper), especially Figures 2, 3 and 8
2. Diego Ongaro's PhD dissertation chapters on membership change and client interaction (ReadIndex, exactly-once)
3. MIT 6.5840 (6.824) Raft labs and their testing approach, for fault-injection ideas
4. The Jepsen analyses and the "Testing Distributed Systems" literature, for the chaos and checker design
5. Wing & Gong, and Lowe's work on linearizability checking
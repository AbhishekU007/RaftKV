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

## Mutation Test Results

The consolidated mutation matrix, including Phase 5 checker classifications and observed
mutated/fixed runs, is maintained in [docs/results/mutation-table.md](./results/mutation-table.md).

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
- **Choice:** Use length-prefixed records, CRC32 payload checksums, and fsync after every append. A record stores either metadata or the complete logical log.
- **Consequences:** Writes are simple and recoverable, but replacing the complete log is not optimized for high-throughput workloads.

## ADR-0004: Dedupe in Replicated State

- **Context:** Retries must be applied exactly once even after leadership changes.
- **Choice:** Store `(clientId, seq, result)` in the KV state machine and snapshot it with key data.
- **Consequences:** Dedupe is node-state data, not leader-local cache state.

## ADR-0005: Whole-Log-Rewrite WAL

- **Context:** Phase 2 needs crash recovery and torn-tail safety without introducing a competing storage dependency.
- **Choice:** `replaceLog(List<LogEntry>)` appends one complete logical log snapshot as a record rather than appending only incremental entries.
- **Consequences:** Recovery is simple and tests exact log replacement, but disk writes become O(log size), and this is a known Phase 2 limitation to replace with incremental bounded WAL batches before performance work.

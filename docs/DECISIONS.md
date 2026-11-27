# Architecture Decisions

## ADR-0001: Pure Raft Core

- **Context:** Deterministic testing requires the consensus algorithm to have no hidden I/O or time.
- **Choice:** `raft-core` uses injected `Clock`, `TimerService`, `Transport`, `Storage`, `RandomSource`, and `StateMachine` interfaces.
- **Consequences:** The simulator can replay all behavior from a seed; real I/O lives in outer modules.

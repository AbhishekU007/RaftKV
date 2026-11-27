# Architecture Decisions

## ADR-0001: Pure Raft Core

- **Context:** Deterministic testing requires the consensus algorithm to have no hidden I/O or time.
- **Choice:** `raft-core` uses injected `Clock`, `TimerService`, `Transport`, `Storage`, `RandomSource`, and `StateMachine` interfaces.
- **Consequences:** The simulator can replay all behavior from a seed; real I/O lives in outer modules.

## ADR-0002: Election Safety Mutation Hook

- **Context:** The Phase 1 audit requires evidence that the Election Safety checker can detect an injected split-leader state.
- **Choice:** The simulator exposes a static checker that accepts a list of `(nodeId, term)` leaders. Production simulation calls the same checker on real node state.
- **Consequences:** The test can deliberately inject two leaders in one term without adding mutable production state or weakening normal invariant checks.

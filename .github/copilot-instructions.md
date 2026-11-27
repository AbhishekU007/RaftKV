# Project: RaftKV

A Raft-based, linearizable key-value store in Java 17. The full specification is in `docs/SPEC.md`.
Read the relevant part of `docs/SPEC.md` and `docs/PROGRESS.md` before doing any work.

## Non-negotiable rules

1. **Honesty over polish.** Never invent benchmark numbers, test results, coverage figures, or "verified" claims.
2. **Tests before claims.** A feature is not done until its tests exist and pass.
3. **raft-core is pure.** It has no I/O, threads, real clock, or randomness except through injected interfaces.
4. **Safety before performance.** Persist before replying to RPCs that depend on it.
5. **Small, reviewable commits.** Use Conventional Commits.
6. **Keep docs in sync.** Update `docs/PROGRESS.md` and `docs/DECISIONS.md`.

## Code style

- Java 17, Gradle multi-module Kotlin DSL, package root `io.raftkv`.
- Immutable records and explicit state transitions.
- `raft-core` must remain single-threaded and event-driven.

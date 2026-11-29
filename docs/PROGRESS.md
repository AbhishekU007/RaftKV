# RaftKV Progress

- [x] Phase 0: Gradle skeleton and CI
- [x] Phase 1: Core interfaces and leader election (phase-audit gates 1-5 passed)
- [x] Phase 2: Log replication, persistence, and KV state machine (all five invariants are guarded after every tick/message; CI runs 500 deterministic workloads by default, configurable with `-PsimulationSeeds=N`; the 5,000-seed evidence is preserved in [5,000-seed results](./results/phase2-simulation-results-5000.md); the latest 500-seed run submitted 20–200 writes per seed and committed/applied client writes, with committed-index min/median/max 20/108.5/199. See [500-seed results](./results/phase2-simulation-results-500.md).)
- [x] Phase 3: Client semantics and real cluster implementation complete; gRPC and five in-process failure/recovery tests pass, including the self-matchIndex regression. Docker multi-process validation remains pending because Docker is unavailable in this environment.
- [ ] Phase 4: Snapshots and resilience (not implemented; chunked InstallSnapshot, compaction, bounded replication, and append-only WAL remain pending)
- [ ] Phase 5: Linearizability checker and mutation suite
- [ ] Phase 6: Chaos testing
- [ ] Phase 7: Observability and dashboard
- [ ] Phase 8: Polish and final audit

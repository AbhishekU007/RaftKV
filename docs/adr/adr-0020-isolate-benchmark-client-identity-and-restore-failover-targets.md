# ADR-0020: Isolate Benchmark Client Identity and Restore Failover Targets

- **Context:** Reusing `(clientId, seq)` across separate load-runner processes conflicts with the persistent dedupe table. The first failover attempt also used one client attempt, so it repeatedly contacted the first follower and did not follow its leader hint; an exception before cleanup left the SIGKILLed leader stopped.
- **Choice:** Give each load and failover invocation a UUID-scoped client ID. Allow the failover client to follow leader redirects and restart the killed container in a `finally` block before checking cluster recovery.
- **Consequences:** Repeated load profiles no longer collide with retained dedupe state. The corrected 100-iteration failover run completed and measured time to first successful write; see the [benchmark results](../BENCHMARKS.md) and raw report under `docs/results/bench/`.

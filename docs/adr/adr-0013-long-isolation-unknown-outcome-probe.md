# ADR-0013: Long-Isolation Unknown-Outcome Probe

- **Context:** A write accepted by an isolated leader but not replicated to a quorum should be allowed to disappear if the client times out and never retries.
- **Choice:** In a separate deterministic run, isolate the elected leader for 1.1-1.5 seconds, longer than the 150-300 ms election timeout. Submit one PUT, record its timeout as outcome-unknown, do not retry it, and wait for a majority-side leader before healing.
- **Consequences:** The linearizability checker can omit this unresolved call, while post-heal committed-state inspection distinguishes an actually committed operation from a lost uncommitted proposal. Across 500 seeds all 500 writes were lost and all histories remained linearizable; evidence is in [the probe report](../results/phase5b-long-isolation-probe-500.md).

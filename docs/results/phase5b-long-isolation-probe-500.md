# Phase 5b Long-Isolation Probe (500 seeds)

- Isolated-leader PUT probes with a majority leader elected before healing: 500
- Unknown probe writes later committed: 0
- Unknown probe writes lost: 500
- Histories checked: 500
- Linearizability violations: 0
- Per-seed evidence: [phase5b-long-isolation-probe-500.csv](./phase5b-long-isolation-probe-500.csv)

Each seed first elected a leader, isolated it from both peers for 1.1-1.5 seconds
(longer than the 150-300 ms election timeout), issued one PUT without retrying it,
and confirmed a different majority-side leader was elected before healing. The
timed-out write remained outcome-unknown to the checker; it was counted committed
only if its original request identity appeared in committed state after recovery.

## Seed 113 large-budget re-check

- Simulator budget used by this 500-seed probe: 4,096 operations/key, 5,000,000
  explored states, 120 seconds.
- The exact seed 113 history contains 321 operations across 24 key partitions.
- At the former 25,000-state/10-second budget, seed 113 returned INCONCLUSIVE.
- At the documented 5,000,000-state/120-second budget, the exact history
  returned LINEARIZABLE after 436,990 explored states.
- No violation appeared. INCONCLUSIVE remains a hard failure in the simulator;
  it is no longer a 25,000-state/10-second false-negative budget for this probe.

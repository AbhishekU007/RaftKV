# Phase 5b Long-Isolation Probe (500 seeds)

- Isolated-leader PUT probes with a majority leader elected before healing: 500
- Unknown probe writes later committed: 0
- Unknown probe writes lost: 500
- Histories checked: 500
- Linearizability violations: 0
- Per-seed evidence: [phase5b-long-isolation-probe-500.csv](./phase5b-long-isolation-probe-500.csv)

Each seed first elected a leader, isolated it from both peers for 1.1â€“1.5 seconds
(longer than the 150â€“300 ms election timeout), issued one PUT without retrying it,
and confirmed a different majority-side leader was elected before healing. The
timed-out write remained outcome-unknown to the checker; it was counted committed
only if its original request identity appeared in committed state after recovery.

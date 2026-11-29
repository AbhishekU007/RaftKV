# Phase 5 Linearizability Simulation Results (500 seeds)

- Histories checked: 500
- Linearizability violations: 0
- Client operations recorded: 89591
- Outcome-unknown operations with open-ended return times: 541
- Per-seed checker counts and outcomes: [phase5-linearizability-results-500.csv](./phase5-linearizability-results-500.csv)
- Recorded operation histories, including invoke/return times, arguments and results: [phase5-linearizability-histories-500.csv](./phase5-linearizability-histories-500.csv)

Each seed ran one continuous client history during partitions, message loss,
leader changes, a node crash/recovery, and post-fault healing. The checker models
PUT, GET, DELETE, and CAS operations; times out calls without inventing a response.

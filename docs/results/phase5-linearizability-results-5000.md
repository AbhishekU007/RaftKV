# Phase 5 Linearizability Simulation Results (5000 seeds)

- Histories checked: 5000
- Linearizability violations: 0
- Client operations recorded: 917047
- Outcome-unknown operations with open-ended return times: 20183
- Timed-out isolated-leader writes: PUT 5000 (5000 later committed, 0 lost); CAS 5000 (5000 later committed, 0 lost); DELETE 5000 (5000 later committed, 0 lost)
- Per-seed checker counts and outcomes: [phase5-linearizability-results-5000.csv](./phase5-linearizability-results-5000.csv)
- Recorded operation histories, including invoke/return times, arguments and results: [phase5-linearizability-histories-5000.csv.gz](./phase5-linearizability-histories-5000.csv.gz) (gzip-compressed; SHA-256 `0e2bddc7335723f5f676118d8c8a22c12cc0ec76bb7cf4ffa96302b8b981b6e9`)

Each seed ran one continuous client history during partitions, message loss,
leader changes, a node crash/recovery, and post-fault healing. The checker models
PUT, GET, DELETE, and CAS operations; times out calls without inventing a response.

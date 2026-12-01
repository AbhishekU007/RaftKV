# Phase 6 Unknown-Outcome Cause Comparison

The percentages below use **all attempted client operations** as the denominator.
They are not percentages of unknown outcomes. A timeout is classified as unknown
only when the client cannot determine whether the operation was applied.
`CONNECTION_REFUSED` and `NOT_LEADER` responses in these runs were definite
failures and are reported separately; they are not counted as unknown.

| Duration / run | Attempted operations | Timeout unknown | Refused unknown | Not-leader unknown | Other unknown | Total unknown |
|---|---:|---:|---:|---:|---:|---:|
| 1m earlier | 179 | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 65 (36.31%) | 65 (36.31%) |
| 1m rerun | 178 | 0 (0.00%) | 0 (0.00%) | 0 (0.00%) | 69 (38.76%) | 69 (38.76%) |
| 15m earlier | 2,425 | 13 (0.54%) | 0 (0.00%) | 0 (0.00%) | 872 (35.96%) | 885 (36.49%) |
| 15m rerun | 2,424 | 16 (0.66%) | 0 (0.00%) | 0 (0.00%) | 899 (37.09%) | 915 (37.75%) |

For comparison, definite refused/not-leader failures were 0/0 in the earlier
1m run and 4/0 in its rerun; for 15m they were 0/0 earlier and 11/14 in the
rerun. Those responses establish that these requests did not apply.

The 1m rerun completed 60,008 ms, recorded 55 acknowledged writes, and had 0
lost acknowledged writes and 0 linearizability violations. The 15m rerun
completed 900,011 ms, recorded 858 acknowledged writes, and likewise had 0
lost acknowledged writes and 0 violations. Full reports and CSV evidence:

- [1m earlier](./phase6-chaos-1m-outcome-breakdown.md)
- [1m rerun](./phase6-chaos-1m-outcome-breakdown-rerun.md)
- [15m earlier](./phase6-chaos-15m-outcome-breakdown.md)
- [15m rerun](./phase6-chaos-15m-outcome-breakdown-rerun.md)

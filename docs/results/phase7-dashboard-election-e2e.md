# Phase 7 Dashboard Leader-Election E2E

- Cluster: three Docker Compose nodes with `RAFTKV_ENABLE_ADMIN=true`
- Host HTTP endpoints: `18011`, `18012`, `18013`
- Initial state: n1 was the sole leader at term 2; all three nodes were reachable
- Dashboard action: selected **Kill the leader**
- Observed state: n1 went down and n2 became the sole leader at term 3
- Playwright: 1 passed, 0 failed (`npx playwright test --grep 'kills the current leader from the dashboard'`)
- Compose build/start: exit code 0

The test is opt-in via `RAFTKV_LIVE_CLUSTER_E2E=true`, asserts a new leader
and higher term through the live status API, and verifies the elected leader
in the rendered UI. The default browser suite skips this live-cluster case
unless the three-node cluster is explicitly enabled.

- Before action: [dashboard-before-leader-kill.png](../img/dashboard-before-leader-kill.png)
- After election: [dashboard-after-leader-election.png](../img/dashboard-after-leader-election.png)

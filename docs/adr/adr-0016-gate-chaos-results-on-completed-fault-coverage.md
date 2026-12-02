# ADR-0016: Gate Chaos Results on Completed Fault Coverage

- **Context:** A short or partially interrupted run must not appear successful with trivial write volume or missing nemesis actions.
- **Choice:** Require a duration-scaled minimum of acknowledged writes, at least one completed event of every nemesis type, the minimum completed-event count, successful post-heal reads, and a passing linearizability check. Report recorded and completed events separately, along with operations, unknown outcomes, and node restarts.
- **Consequences:** Interrupted actions are visible but do not count toward completed-event gates. Across the four runs, 7,200,131 ms of chaos produced 19,142 operations, 6,364 acknowledged writes, 7,697 unknown outcomes, and 3,271 node restarts; all histories passed and no acknowledged write was lost. The 1h and 44m runs each recorded one interrupted final `RESTART_ALL`.

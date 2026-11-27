# Phase 1 Test Summary

Measured command:

```text
./gradlew.bat test --rerun-tasks
```

Real result:

- Exit: success
- Duration: 15 seconds
- Core tests: 4 tests, 0 failures
- Election simulation tests: 2 tests, 0 failures
- Cluster sizes: 3, 5, and 7 nodes
- Seeds: 1 through 1000 for each cluster size
- Election Safety violations: 0
- Seed replay test: passed; identical event logs for seed 48213

Raw Gradle output: `docs/results/phase1-tests.txt`

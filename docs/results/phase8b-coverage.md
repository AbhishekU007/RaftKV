# Phase 8b JaCoCo Coverage

- Command: `.\gradlew.bat test -PsimulationSeeds=500 -PsimulationMutation=none --rerun-tasks --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xmx512m -XX:MaxMetaspaceSize=256m" --console=plain`
- Result: `BUILD SUCCESSFUL` in 4m 50s
- Test XML totals: 111 tests, 107 passed, 4 skipped, 0 failures

| Module | Line coverage | Branch coverage |
|---|---:|---:|
| `raft-core` | 86.00% (467/543) | 68.15% (229/336) |
| `storage` | 84.62% (275/325) | 58.78% (87/148) |
| `checker` | 92.95% (211/227) | 84.53% (153/181) |

JaCoCo XML, HTML, and CSV reports are generated under each module's
`build/reports/jacoco/test/`. The `raft-core` line-coverage target of 85% is met.
The combined SPEC section-13 test-count/coverage criterion remains **FAIL** because
the suite has 111 tests, below its separate 150-test requirement.

Focused tests were added for safety-relevant uncovered paths: stale and conflicting
AppendEntries, committed-entry application order, cancelled and term-invalidated
ReadIndex requests, interrupted snapshot chunk offsets, and restoring a durable
snapshot into a snapshot-capable state machine. Existing storage tests now check
recovery at every byte truncation and CRC corruption. No test was added solely to
increase the count or exercise an irrelevant branch.

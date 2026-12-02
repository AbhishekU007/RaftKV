# Phase 8 Clean-Clone Verification

- Clone path: `D:\RaftKV-phase8-final-clone-20261202`
- Source revision: `54fce30`
- Clone drive: D:
- Gradle user home: `D:\gradle-home`
- npm cache: `D:\npm-cache`
- Runtime: Windows, Docker Desktop/WSL2

The clone was created with `git clone --no-hardlinks --branch master D:\RaftKV ...`.
The README commands below were run from the clone. The final documentation-only
changes made afterward did not change these commands.

## Results

| Quick-start step | Result |
|---|---|
| `.\gradlew.bat build --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2"` | Exit 0; `BUILD SUCCESSFUL` in 4m 34.99s. This executed the test suite. XML reports: 102 tests, 100 passed, 2 skipped, 0 failed. |
| `.\gradlew.bat test -PsimulationSeeds=500 --no-daemon --max-workers=1 "-Dorg.gradle.jvmargs=-Xms32m -Xmx512m -XX:MaxMetaspaceSize=256m -XX:ActiveProcessorCount=2"` | Exit 0; `BUILD SUCCESSFUL` in 9.50s. Gradle reported test tasks up-to-date because the preceding build had just run them. |
| `docker compose -p raftkv-demo -f deploy/docker-compose.yml up --build -d` | Exit 0 in 1m 11.49s, below the two-minute target. Docker transferred a 1.15 MB context. All three containers and `/api/status` endpoints became ready; n3 was the sole leader at term 2. |
| `docker compose -p raftkv-demo -f deploy/docker-compose.yml ps` | Exit 0; n1, n2, and n3 were running. |
| `npm ci` in `dashboard/` | Exit 0; 111 packages installed. npm reported 3 high-severity vulnerabilities; they were not audited or remediated in this documentation task. |
| `npm run build` in `dashboard/` | Exit 0; TypeScript and Vite production build completed. |
| `npm run dev` in `dashboard/` | Vite became ready on port 3000; `GET http://127.0.0.1:3000` returned HTTP 200. The cluster status endpoint also returned node n1's status. |
| `.\gradlew.bat :bench:installDist ...` and the README five-run, one-second read-only command | Exit 0; five runs, 0 errors, 0 unknown outcomes. Smoke-only throughput was 25.161 / 26.882 / 27.847 ops/s (min/median/max); p50 median 35.167 ms and p99 median 45.666 ms. These short runs are not the published benchmark results. Raw files were written in the temporary clone under `docs/results/bench/`. |
| `docker compose -p raftkv-demo -f deploy/docker-compose.yml down` | Exit 0; only the clean-clone containers and network were removed. The pre-existing `raftkv-p7d-stress15m` containers remained running. The clean-clone named volumes and images were retained. |

The initial exploratory invocation `npm run dev -- --host 127.0.0.1` was parsed by
Vite as a positional root argument and served on 5173. The README was corrected to
use `npm run dev`; the final clean clone verified the corrected command on port 3000.

No README quick-start command failed in the final clone. The `npm ci` vulnerability
warning is the one unresolved install finding.

# Phase 8b Dashboard Dependency Audit

- `npm audit --omit=dev`: **0 vulnerabilities**.
- `npm audit fix` (without `--force`): exit code 1; reported 3 high-severity
  development-tool advisories. The available fixes require `@playwright/test@1.65.2`
  and `vite@6.4.6`, both outside the exact-pinned dependency ranges. No manifest or
  lockfile changes were made, and no force upgrade was attempted.
- `npm run build`: **PASS**; TypeScript build and Vite 6.3.5 production build completed.
- `PLAYWRIGHT_BROWSERS_PATH=D:\playwright-browsers npm run test:e2e`: **2 passed,
  1 skipped**, in 6 seconds. The skipped case is the opt-in live-cluster election
  test; its prior live-run evidence remains in
  [phase7-dashboard-election-e2e.md](./phase7-dashboard-election-e2e.md).

The first Playwright invocation used its default C: browser path and failed because
Chromium was not installed there. The existing matching Playwright browser cache on
D: was selected for the successful rerun; no browser files were installed on C:.
The development advisories remain unresolved pending dependency-range changes.

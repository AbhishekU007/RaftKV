# ADR-0023: Explicit Large Budget for Simulator Histories

- **Context:** The seed 113 long-isolation history returned `INCONCLUSIVE` with
  25,000 explored states and a 10-second limit. Re-checking the exact 321-
  operation, 24-key-partition history is needed to distinguish a budget
  exhaustion from a real non-linearizable bug.
- **Choice:** The simulator uses an explicit 4,096 operations/key,
  5,000,000-state, 120-second linearizability budget. Keep `INCONCLUSIVE` as a
  hard simulator failure. The seed 113 special test uses the same documented
  budget and also re-checks seed 113 separately at 5,000,000 states/120 seconds.
- **Consequences:** The exact seed 113 history is LINEARIZABLE after 436,990
  explored states; no violation appeared. This budget is intentionally larger
  than the former 25,000-state/10-second probe budget. It does not weaken
  rejection or `INCONCLUSIVE` handling.

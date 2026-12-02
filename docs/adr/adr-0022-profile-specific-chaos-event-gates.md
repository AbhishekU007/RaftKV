# ADR-0022: Profile-Specific Chaos Event Gates

- **Context:** The first `standard` Phase 7d run showed 30 completed fault
  actions in 15 minutes and 122 in one hour. The existing 200 completed-event
  minimum was inherited from the stress profile and was therefore not derived
  from the standard schedule.
- **Choice:** Keep the stress profile's 200 completed-event minimum (and its
  existing short-run minimum behavior). For `standard`, derive a nominal
  schedule from 30 seconds per event: 10 seconds for the fault/impairment and
  at least 10 seconds of the documented 10-20 second quiet period. Scheduled
  events are `floor(duration_ms / 30_000)`. Require each of the six fault types
  to complete at least `ceil(scheduled_events / 6)` times and require at least
  `ceil(scheduled_events * 80 / 100)` total completed events.
- **Consequences:** The saved standard 15-minute CSV has 30 completed events
  and 5 each of six types, meeting schedule=30, per-type minimum=5, and
  completion minimum=24. The saved standard one-hour CSV has 122 completed
  events and no type below 20, meeting schedule=120, per-type minimum=20, and
  completion minimum=96. Both histories are re-evaluated as PASS on the
  profile-specific event gate, while preserving the zero lost-write and
  linearizability gates. Stress remains unchanged. The gate is code-level and
  unit-tested; saved historical reports must state whether they are original or
  retroactive re-evaluation results.

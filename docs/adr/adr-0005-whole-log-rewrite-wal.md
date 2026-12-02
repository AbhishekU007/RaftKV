# ADR-0005: Whole-Log-Rewrite WAL

- **Context:** Phase 2 needs crash recovery and torn-tail safety without introducing a competing storage dependency.
- **Choice:** `replaceLog(List<LogEntry>)` appends one complete logical log snapshot as a record rather than appending only incremental entries.
- **Consequences:** This was a Phase 2 implementation with O(log size) writes. **Superseded by ADR-0010 in Phase 4**; its record type remains readable for existing data, but new writes are append-only.

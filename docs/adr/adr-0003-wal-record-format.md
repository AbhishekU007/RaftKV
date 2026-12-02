# ADR-0003: WAL Record Format

- **Context:** Crash recovery needs exact term, vote, and log recovery with torn-tail detection.
- **Choice:** Use length-prefixed records, CRC32 payload checksums, and fsync after every append. The reader retains support for the legacy complete-log record; the current writer uses incremental records.
- **Consequences:** Torn tails are detected and truncated during recovery. See ADR-0010 for the active append-only WAL and compaction format.

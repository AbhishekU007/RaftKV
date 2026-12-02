# ADR-0010: Append-Only WAL and Snapshot Compaction

- **Context:** Whole-log WAL replacement makes each update proportional to the complete retained log and cannot support bounded growth.
- **Choice:** Append/fsync metadata, incremental entry appends, suffix truncations, and compaction markers as independent length-prefixed CRC32 records. Persist a versioned, checksummed snapshot through temp-file fsync, atomic rename, and directory sync before recording the compaction boundary or removing the covered log prefix. Rewrite a compacted WAL checkpoint only after the snapshot and marker are durable.
- **Consequences:** Recovery can replay old whole-log records and the new incremental format. A crash before snapshot rename keeps the old log; a crash after snapshot rename reconciles the durable image before truncation. WAL I/O failures stop the Raft node before dependent replies. Directory fsync is attempted; Java 17's Windows filesystem provider may not expose directory handles.

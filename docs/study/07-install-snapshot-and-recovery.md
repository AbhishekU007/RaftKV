# 07 - InstallSnapshot and Recovery

> Design notes, implementation pending. This note describes the target behavior; source and test references will be added when Phase 4 is implemented.

## What it does and why it exists
InstallSnapshot transfers a committed state image to a follower whose next required log index has already been compacted by the leader. Chunking keeps each message bounded.

## Raft paper
Raft Section 7 defines `InstallSnapshot` with the leader term, last included index/term, offset, data, and final-chunk marker. A follower discards only the log prefix covered by a complete, validated snapshot.

## Walkthrough
When Phase 4 is implemented, trace the leader's `nextIndex` decision, bounded chunk sender, follower offset/term validation, durable installation, state-machine restore, and the reply that resumes AppendEntries.

## Worked example
The leader snapshot ends at index 80; the follower is missing entries 1–80. It receives ordered chunks, persists them to staging, and installs the complete snapshot at `(80, term=6)`. Replication resumes at index 81, retaining any matching suffix.

## Common mistakes
- Treating one chunk as a complete snapshot.
- Accepting gaps or chunks from another snapshot transfer.
- Acknowledging completion before the snapshot and state are durable.
- Dropping a valid suffix after the included index.
- Advancing the follower's commit/apply indexes before restoring snapshot state.

## Self-check

1. When does a leader need InstallSnapshot? When the follower's next index is at/before the leader's compacted boundary.
2. Why include offset and done? To assemble bounded chunks and identify completion.
3. What can be removed after installation? Only entries covered by the installed snapshot.
4. When is success acknowledged? After final snapshot data and metadata are durable and restored.
5. Where does replication continue? At the first log index after the snapshot boundary.

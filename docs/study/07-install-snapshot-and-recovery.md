# 07 - InstallSnapshot and Recovery

## What it does and why it exists
InstallSnapshot transfers a committed state image to a follower whose next required index is at or before the leader's compacted boundary. Chunks are limited to 64 KiB, carry ordered offsets and request IDs, and are acknowledged with the receiver's next expected offset.

## Raft paper
Raft Section 7 defines `InstallSnapshot` with the leader term, last included index/term, offset, data, and final-chunk marker. A follower discards only the log prefix covered by a complete, validated snapshot.

## Walkthrough
`RaftNode.sendReplication` chooses snapshot transfer when `nextIndex` is no later than the snapshot index. It sends one chunk per follower request and advances only after the matching response. The follower checks term, snapshot identity, offset, and the 64 MiB image bound; it installs only after the final chunk. Storage makes the snapshot durable before the node restores its snapshot-capable state machine or sends final success. The leader then resumes AppendEntries at the included index plus one. Partial chunks are in-memory staging only, so a restart starts the transfer again from offset zero.

## Worked example
The leader snapshot ends at index 80; the follower is missing entries 1–80. It receives ordered chunks and installs the complete snapshot at `(80, term=6)`. Replication resumes at index 81, retaining a suffix only when the local boundary term matches.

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

Implementation: [RaftNode.java](../../raft-core/src/main/java/io/raftkv/core/RaftNode.java), [MessageTypes.java](../../raft-core/src/main/java/io/raftkv/core/MessageTypes.java), and [WalStorage.java](../../storage/src/main/java/io/raftkv/storage/WalStorage.java). Tests: [RaftSnapshotTest.java](../../raft-core/src/test/java/io/raftkv/core/RaftSnapshotTest.java) and [WalStorageTest.java](../../storage/src/test/java/io/raftkv/storage/WalStorageTest.java).

# 06 - Snapshots and Compaction

## What it does and why it exists
A snapshot captures the state machine at an applied, committed index. RaftNode snapshots after 64 additional applied entries. Once the image is durable, storage can discard the covered prefix while retaining absolute indexes for later entries. The KV snapshot includes the dedupe table so client retries remain idempotent after restart.

## Raft paper
Raft Section 7 describes snapshotting and log compaction. A snapshot carries its last included index and term so later log entries retain a valid matching boundary.

## Walkthrough
`RaftNode.applyCommittedEntries` advances `lastApplied`, then calls `takeSnapshotIfNeeded`. It records the last-applied index and term together with `SnapshotStateMachine.snapshotBytes()`. `WalStorage.compact` validates the boundary and installs the image before discarding the prefix. `termAt`, `lastLogIndex`, and `logStartIndex` preserve absolute Raft indexes when `log()` contains only the retained suffix. On restart, the node restores the image and resumes application after its included index.

## Worked example
When entries through index 50 have been applied and committed, persist the state snapshot with `(index=50, term=t)`. Then compact entries 1–50 while retaining later entries. The logical next log entry remains index 51.

## Common mistakes
- Snapshotting beyond `lastApplied` or `commitIndex`.
- Removing log entries before the snapshot is durable.
- Resetting indexes to zero after compaction or treating the retained list offset as a Raft index.
- Omitting the dedupe table from state-machine bytes.

## Self-check

1. Which entries are eligible for a local snapshot? Only entries already applied and committed.
2. What metadata identifies a snapshot boundary? Its included index and term.
3. What must happen before the covered log prefix is removed? The snapshot must be durably installed.
4. What remains in the retained log? Entries strictly after the snapshot index.
5. What client state must be in the snapshot? KV data and dedupe sequences/results.

Implementation: [RaftNode.java](../../raft-core/src/main/java/io/raftkv/core/RaftNode.java), [WalStorage.java](../../storage/src/main/java/io/raftkv/storage/WalStorage.java), and [KvStateMachine.java](../../statemachine/src/main/java/io/raftkv/statemachine/KvStateMachine.java). Tests: [WalStorageTest.java](../../storage/src/test/java/io/raftkv/storage/WalStorageTest.java) and [KvStateMachineTest.java](../../statemachine/src/test/java/io/raftkv/statemachine/KvStateMachineTest.java).

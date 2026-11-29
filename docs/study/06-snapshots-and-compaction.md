# 06 - Snapshots and Compaction

> Design notes, implementation pending. This note describes the target behavior; source and test references will be added when Phase 4 is implemented.

## What it does and why it exists
A snapshot captures the state machine at a committed index. Once that snapshot is durable, the covered log prefix can be compacted without losing restart state.

## Raft paper
Raft Section 7 describes snapshotting and log compaction. A snapshot carries its last included index and term so later log entries retain a valid matching boundary.

## Walkthrough
When Phase 4 is implemented, trace state-machine snapshot/restore, durable snapshot replacement, and the Raft node's threshold and compacted-log index calculations.

## Worked example
When entries through index 50 have been applied and committed, persist the state snapshot with `(index=50, term=t)`. Then compact entries 1–50 while retaining later entries. The logical next log entry remains index 51.

## Common mistakes
- Snapshotting beyond `lastApplied` or `commitIndex`.
- Removing log entries before the snapshot is durable.
- Resetting indexes to zero after compaction.
- Omitting the dedupe table from state-machine bytes.

## Self-check

1. Which entries are eligible for a local snapshot? Only entries already applied and committed.
2. What metadata identifies a snapshot boundary? Its included index and term.
3. What must happen before the covered log prefix is removed? The snapshot must be durably installed.
4. What remains in the retained log? Entries strictly after the snapshot index.
5. What client state must be in the snapshot? KV data and dedupe sequences/results.

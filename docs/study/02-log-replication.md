# 02 - Log Replication

## What it does and why it exists
Followers receive AppendEntries, verify the previous index and term, truncate conflicting suffixes, and append new entries. It makes each node's log converge while keeping one leader's log append-only.

## Raft paper
Section 5.3 and Figure 2 define consistency checks and leader/follower log matching. Fast conflict hints use the implementation guidance in Section 5.3.

## Walkthrough
Read `RaftNode.handleAppendEntries`, `broadcastAppendEntries`, `matchesPrev`, and `conflictReply`. Leader state is advanced through `handleAppendEntriesReply`.

## Worked example
In a 3-node cluster, leader index 2 has term 4 and follower index 2 has term 3. The follower rejects the heartbeat, returns the conflicting term and first index, and the leader backs nextIndex to that point before resending.

## Common mistakes
- Deleting matching prefixes; the log-matching invariant catches it.
- Replacing only the last entry; the suffix-truncation test catches it.
- Backtracking one index at a time; conflict hints prevent it.

<details><summary>1. What two fields identify a position?</summary>Index and term.</details>
<details><summary>2. Why check prevLogTerm?</summary>A term mismatch indicates a divergent log prefix.</details>
<details><summary>3. Why use conflict hints?</summary>To skip repeated single-entry backtracking.</details>
<details><summary>4. What is nextIndex?</summary>The next log index the leader expects to send to a follower.</details>
<details><summary>5. What is matchIndex?</summary>The highest known replicated log index for a follower.</details>

## Self-check

1. What must match before a follower accepts AppendEntries? Its previous index and term.
2. Which log entries are removed after a conflicting entry? The conflicting entry and its entire suffix.
3. What do conflict hints help the leader skip? Index-by-index backtracking.
4. When may a follower acknowledge appended entries? After durable storage completes.
5. What does matchIndex represent? The highest index confirmed replicated on a follower.

# 03 - Commit Rule and Figure 8

## What it does and why
The leader advances commitIndex only through a majority and only for an entry from the current term. This prevents a prior-term entry from being committed solely by later replicas.

## Raft paper
Section 5.4.2 and Figure 8 specify the restriction. Committing a current-term entry indirectly commits earlier entries.

## Walkthrough
Read `RaftNode.advanceCommitIndex`, `RaftNode.propose`, and `RaftElectionTest.figureEightOldTermEntryOnMajorityIsNotCommitted`.

## Worked example
An old term-1 entry exists on all 3 nodes, but a new leader in term 2 has a term-2 no-op. Replication of the old entry alone leaves commitIndex at 0. After a term-2 entry reaches a majority, commitIndex advances and indirectly commits the old entry.

## Common mistakes
- Committing old-term entries on majority alone; Figure 8 test catches it.
- Counting followers without the leader; advanceCommitIndex includes leader match state.
- Never appending a no-op; the election test catches missing advance behavior.

<details><summary>1. What two conditions commit an entry?</summary>Majority replication and current-term origin.</details>
<details><summary>2. Why is the no-op needed?</summary>It provides a current-term entry that can indirectly commit prior entries.</details>
<details><summary>3. Does the Figure 8 old entry commit immediately on election?</summary>No.</details>
<details><summary>4. What does a follower AppendEntries reply success carry?</summary>The known matched log index.</details>
<details><summary>5. What test catches the mutation?</summary>The explicit Figure 8 test.</details>

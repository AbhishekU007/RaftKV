# 01 - Leader Election

## What it does and why it exists

Leader election ensures that one node in a term coordinates log replication. A Pre-Vote phase first checks whether a node could obtain votes without increasing its persistent term, preventing a rejoining partitioned node from disrupting a stable cluster.

## Raft paper

This component implements Sections 5.2 and 5.4 plus Figure 2: randomized election timeouts, candidate term increment, majority voting, the election restriction, and step-down on higher terms.

## Walkthrough

Read `RaftNode.onTick`, `startPreVote`, `startElection`, `handlePreVote`, `handleRequestVote`, and `handleRequestVoteReply` in that order. Persistent metadata is written through `Storage`.

## Worked example

In a 3-node cluster, N1's follower timer expires first. It Pre-Votes term 2 and receives grants from N1 and N2. It starts term 2, persists vote=N1, and receives a second vote. It becomes leader and sends an empty AppendEntries heartbeat.

## Common mistakes

- Granting two votes in one term: `RequestVote` test catches this.
- Treating Pre-Vote as a real term: the Pre-Vote test verifies no term bump.
- Granting stale candidates: the election-restriction test verifies last term then last index.

## Self-check

<details><summary>1. Why is Pre-Vote needed?</summary>
It prevents a node outside the majority from advancing terms and disrupting the current leader merely by reconnecting.
</details>

<details><summary>2. Which log property is checked before voting?</summary>
Candidate last term, then candidate last index.
</details>

<details><summary>3. Why persist a vote before replying?</summary>
Crash recovery must not allow the node to vote twice in the same term.
</details>

<details><summary>4. What makes a follower step down?</summary>
Receiving a message whose term is higher than its current term.
</details>

<details><summary>5. What is a quorum?</summary>
For N nodes, a strict majority: floor(N/2)+1.
</details>

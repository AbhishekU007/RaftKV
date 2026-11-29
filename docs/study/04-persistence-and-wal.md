# 04 - Persistence and WAL

## What it does and why it exists
The WAL durably restores term, vote, and log after a crash. Each record has a length and CRC32, and writes are fsynced before their dependent RPC reply.

## Raft paper
Section 5.2 requires persistent `currentTerm`, `votedFor`, and the log; crash recovery must preserve safety.

## Walkthrough
Read `WalStorage.persistTermAndVote`, `replaceLog`, `appendRecord`, `recover`, and `WalStorageTest`.

## Worked example
A node persists term 7 and vote N2, then writes a log containing PUT and NOOP. If it crashes with a partial final record, startup detects the torn tail and truncates it before constructing the node.

## Common mistakes
- Replying before fsync; WAL tests and production append ordering catch it.
- Ignoring CRC corruption; CRC test catches it.
- Keeping a partial tail; startup truncates by byte position.

<details><summary>1. What is persisted before a vote reply?</summary>Term and votedFor.</details>
<details><summary>2. Why CRC32?</summary>It detects torn or corrupted complete-size records.</details>
<details><summary>3. Why length-prefix records?</summary>It makes tail boundaries detectable.</details>
<details><summary>4. What happens to a torn tail?</summary>It is truncated.</details>
<details><summary>5. What test restores the state exactly?</summary>WalStorageTest.termVoteAndLogSurviveRestart.</details>

## Self-check

1. Which Raft state is persisted? Term, vote, snapshot metadata/data, and retained log entries.
2. When is a granted vote reply sent? After the term and vote are durable.
3. How are records checked during recovery? Length framing and CRC.
4. What happens to an incomplete tail? Recovery truncates it to the last complete valid record.
5. What must be durable before the covered log prefix is removed? The replacement snapshot.

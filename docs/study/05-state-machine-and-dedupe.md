# 05 - State Machine and Dedupe

## What it does and why it exists
The KV state machine applies committed commands exactly once and remembers `(clientId, seq, result)` so retries do not repeat PUT, DELETE, or CAS.

## Raft paper
The dedupe state is part of client interaction handling. It is included in replicated state and survives snapshots.

## Walkthrough
Read `KvCommand`, `KvStateMachine.apply`, `dedupe`, `snapshot`, and `restore`.

## Worked example
Client C sends PUT seq 9 twice. Both Raft entries may be retried, but the state machine records seq 9 and ignores the second application, leaving one key write.

## Common mistakes
- Keeping dedupe in a leader-only cache; it belongs in applied state.
- Applying a retry twice; duplicate-sequence test catches it.
- Omitting dedupe from snapshot state; snapshot restore test catches it.

<details><summary>1. What key identifies a write?</summary>clientId and sequence number.</details>
<details><summary>2. Is dedupe replicated?</summary>Yes, by applying it as replicated state.</details>
<details><summary>3. What is CAS atomic in this model?</summary>Compare and mutation are one applied command.</details>
<details><summary>4. Why snapshot dedupe?</summary>Compaction must not lose exactly-once recovery state.</details>
<details><summary>5. What test catches duplicate apply?</summary>retryWithSameClientAndSequenceIsAppliedOnce.</details>

## Self-check

1. Which state makes a retry idempotent? The replicated client sequence and result table.
2. Where is dedupe state kept? In the replicated state machine and its snapshot.
3. What does restore do before applying the retained log? Rebuilds the KV and dedupe maps from snapshot bytes.
4. What happens when a sequence is repeated or older? It is ignored rather than applied a second time.
5. Why keep the result with the sequence? A retry can return the original result without replaying its operation.

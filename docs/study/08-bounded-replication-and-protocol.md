# 08 - Bounded Replication and Protocol

## What it does and why it exists
AppendEntries batches contain at most 256 entries and each follower has at most one outstanding replication request. A 250 ms timeout permits retries after loss; request IDs reject late responses. Snapshot chunks use the same one-request-at-a-time flow control.

## Raft paper
Raft Section 5.3 defines AppendEntries replication and conflict backtracking. The batch-size and in-flight limits are implementation controls; they must not alter commit safety or log order.

## Walkthrough
`RaftNode.sendReplication` serializes AppendEntries and InstallSnapshot requests per peer. It limits each log batch to 256 entries, records a unique request ID and send time, and suppresses further replication until a reply or timeout. On timeout it retries using the follower's current `nextIndex`. The transport envelope preserves request IDs, offsets, and snapshot completion flags. Persist-before-reply and compaction ordering are specified in [PROTOCOL.md](../PROTOCOL.md).

## Worked example
A leader has 10,000 entries and a lagging follower. It sends at most one AppendEntries batch of up to 256 entries at a time. If the follower's next index predates the compacted prefix, it sends 64 KiB snapshot chunks instead; acknowledgements advance progress before the next batch.

## Common mistakes
- Sending an unbounded suffix in a single RPC.
- Enqueuing a fresh request on every heartbeat while one is already outstanding.
- Permanently stalling after a dropped request instead of retrying after a deadline.
- Letting a delayed reply move progress backward.
- Treating limits as permission to reply before durable storage.

## Self-check

1. What bounds each AppendEntries message? The configured maximum entries per batch.
2. How many replication requests may be outstanding per follower? No more than the configured in-flight limit.
3. What happens after a request timeout? Clear/retry the bounded request, without losing progress safety.
4. What happens when the follower is behind the snapshot boundary? Transfer a snapshot, then resume log replication.
5. Where are message sizes, ordering, durability, and retry rules specified? `docs/PROTOCOL.md`.

Implementation: [RaftNode.java](../../raft-core/src/main/java/io/raftkv/core/RaftNode.java), [MessageTypes.java](../../raft-core/src/main/java/io/raftkv/core/MessageTypes.java), and [GrpcRaftTransport.java](../../transport/src/main/java/io/raftkv/transport/GrpcRaftTransport.java). Tests: [RaftSnapshotTest.java](../../raft-core/src/test/java/io/raftkv/core/RaftSnapshotTest.java).

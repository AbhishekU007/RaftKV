# 08 - Bounded Replication and Protocol

> Design notes, implementation pending. This note describes the target behavior; source and test references will be added when Phase 4 is implemented.

## What it does and why it exists
Bounded AppendEntries batches and per-follower in-flight limits cap memory, queue growth, and duplicate work when a follower is slow or disconnected.

## Raft paper
Raft Section 5.3 defines AppendEntries replication and conflict backtracking. The batch-size and in-flight limits are implementation controls; they must not alter commit safety or log order.

## Walkthrough
When Phase 4 is implemented, inspect the shared batch limit, each follower's in-flight request state and timeout/retry behavior, snapshot chunk bounds, and the persistence and message contracts in `docs/PROTOCOL.md`.

## Worked example
A leader has 10,000 entries and a lagging follower. It sends at most one bounded AppendEntries batch at a time. If the follower's next index predates the compacted prefix, it sends bounded snapshot chunks instead; acknowledgements advance progress before the next batch.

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

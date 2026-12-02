# ADR-0006: Per-Node Event-Loop Ownership

- **Context:** The gRPC runtime receives concurrent RPC callbacks, while `raft-core` must remain a single-threaded state machine.
- **Choice:** Each server node creates and drives its `RaftNode` on one scheduled executor. RPC receivers and client operations enqueue work on that executor; timers and completion checks run there too.
- **Consequences:** No locks are added to `raft-core`. Client callbacks complete asynchronously after the owning loop observes commit/apply or a defined error/timeout.

# ADR-0007: ReadIndex Round Context

- **Context:** A linearizable read must distinguish acknowledgements to its own heartbeat round from delayed AppendEntries replies, and a new leader must commit its no-op first.
- **Choice:** Each read round gets a monotonically increasing context id carried by AppendEntries and its reply. The core captures commit index and sends the round only after the current leader no-op is committed.
- **Consequences:** A read waits for a quorum including the leader and for local apply to reach the captured index. Pending rounds are discarded on leadership loss or request timeout.

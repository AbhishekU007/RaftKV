# ADR-0004: Dedupe in Replicated State

- **Context:** Retries must be applied exactly once even after leadership changes.
- **Choice:** Store `(clientId, seq, result)` in the KV state machine and snapshot it with key data.
- **Consequences:** Dedupe is node-state data, not leader-local cache state.

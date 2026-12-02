# ADR-0019: Keep Dashboard Telemetry Outside the Raft Core

- **Context:** Phase 7 needs live Prometheus metrics, structured events, and fault controls without compromising `raft-core`'s single-threaded, I/O-free state machine.
- **Choice:** Collect node and client metrics in the server host and expose Prometheus text, status/KV HTTP endpoints, and snapshot WebSockets beside the Raft RPC service. Keep the React dashboard as a separate Vite application. Require `--enable-admin` for all fault-control routes; it is disabled by default.
- **Consequences:** The UI remains able to show each reachable node independently and marks unreachable nodes down. Dashboard latency quantiles are estimates from Prometheus histogram buckets, and leader uptime is measured since the page observed the current leader/term; neither is an exact benchmark sample.

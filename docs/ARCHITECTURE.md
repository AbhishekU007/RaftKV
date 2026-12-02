# RaftKV Architecture

## Components

```mermaid
flowchart LR
    Client[Java client / CLI] -->|gRPC client request| Server
    UI[React dashboard] -->|HTTP / WebSocket| Server
    Server[Server host and per-node event loops] --> Core[raft-core: event-driven Raft]
    Core --> Store[Storage interface]
    Store --> WAL[(Append-only WAL)]
    Store --> Snapshot[(Snapshot and compaction)]
    Core --> SM[Replicated KV state machine]
    Server --> Transport[gRPC transport]
    Transport <-->|Raft RPC| Peers[Other Raft nodes]
    Server --> Metrics[Prometheus metrics / structured JSON logs]
    Metrics --> Grafana[Grafana dashboard JSON]
    Simulator[Deterministic simulator] --> Core
    Simulator --> Invariants[Raft invariant checks]
    Simulator --> Checker[Per-key linearizability checker]
    Chaos[Docker chaos harness] --> Peers
    Chaos --> Checker
    Bench[Closed-loop load / failover runner] --> Peers
```

## Module ownership

| Module | Responsibility | Boundary |
|---|---|---|
| `raft-core` | Elections, term/role transitions, log replication, commit progress, snapshots, and ReadIndex actions | Single-threaded and event-driven; dependencies are injected interfaces |
| `storage` | Durable term/vote, incremental WAL, snapshot installation, compaction, and recovery | Implements the core storage contract; persistence happens before dependent replies |
| `transport` | gRPC Raft and client RPCs plus in-memory simulation transport | RPC callbacks enqueue events; they do not invoke core transitions on callback threads |
| `statemachine` | KV operations, CAS, replicated `(clientId, sequence)` deduplication, snapshot/restore | Applies committed commands; it has no consensus role |
| `server` | Composition, event-loop ownership, client API, metrics, JSON logs, and admin endpoints | Owns real clocks, threads, network and filesystem resources |
| `sim` | Seeded deterministic event delivery, fault injection, invariant checking, and recorded client histories | Uses simulated time, transport, storage, and randomness |
| `checker` | Bounded, memoized per-key linearizability search | Consumes histories; `INCONCLUSIVE` is distinct from pass and violation |
| `chaos` | Multi-process Docker fault schedule, concurrent clients, post-heal verification, and reporting | Calls the real server endpoints and Docker; it is not part of the Raft core |
| `bench` | Closed-loop load generator, failover timing, and JMH microbenchmarks | Records raw results and reports; one-host measurements are not multi-host results |
| `dashboard` | Six-screen React/Vite operator UI with opt-in admin controls | Uses server HTTP/WebSocket endpoints; admin is disabled unless explicitly enabled |

## Request and durability flow

1. A client submits a command through the server's gRPC client service.
2. The owning node event loop invokes the Raft core. The core returns explicit
   transport, timer, storage, and state-machine actions.
3. The server persists term/vote/log changes through the storage interface before
   sending an RPC reply that depends on that persistent state.
4. A leader acknowledges a write only after the log entry commits and the state
   machine applies it. The state machine persists deduplication results as replicated
   state and includes them in snapshots.
5. A GET uses ReadIndex: the leader confirms authority with a quorum and waits for
   local apply through the captured commit index before returning the value.

WAL and snapshot ordering, message fields, RPC bounds, unknown outcomes, and recovery
details are specified in [PROTOCOL.md](PROTOCOL.md).

## Verification surfaces

- Unit and integration tests exercise core transitions, gRPC wiring, storage, and
  state-machine behavior.
- The deterministic simulator drives the same Raft core under injected time,
  transport, persistence, and randomness. It checks safety invariants during
  execution and records client histories for the linearizability checker.
- The chaos harness exercises real Docker processes and fails on lost acknowledged
  writes, missing fault coverage, invalid final state, checker violations, or
  checker-inconclusive histories.
- Benchmarks measure client-observed latency/throughput and failover on the local
  Docker cluster; see [BENCHMARKS.md](BENCHMARKS.md) for method and caveats.

## Deliberate limits

The server uses a project-internal binary gRPC envelope rather than a generated,
versioned Protobuf API. The current deployment does not enable TLS or peer
authentication. The dashboard admin interface is intended for local demonstrations,
not exposure to an untrusted network. The measured cluster is three nodes on one host.

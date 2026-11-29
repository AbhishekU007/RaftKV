# RaftKV protocol notes

## Raft RPC transport

Each node exposes a unary gRPC `raftkv.RaftService/Deliver` method. The method carries a
message-type-tagged binary envelope containing the sender and one Raft message. All
inbound RPCs are enqueued onto that node's single event-loop executor; gRPC callback threads
never call `RaftNode` directly. Peer RPC calls have a one-second deadline. Transport failures
are reported to the node's error handler and the Raft heartbeat/election protocol retries.

`AppendEntries` and its reply include a read-context id. Ordinary replication uses id `0`.
For a linearizable read, a leader first waits until its current-term no-op is committed, captures
the commit index, then sends a context-tagged AppendEntries round. The read can proceed only
after a quorum including the leader confirms that round and local apply has reached the captured
index. A term change discards pending read rounds.

## Snapshots, compaction, and replication bounds

The retained log is indexed absolutely: if a snapshot includes index `N`, retained entries start
at `N + 1`. A node snapshots only its applied, committed state, after 64 additional entries.
The snapshot contains its last included index and term plus state-machine bytes; the KV state
machine serializes both key/value data and `(clientId, sequence) -> result` deduplication state.

Snapshot installation writes `raft.snapshot.tmp`, fsyncs it, atomically renames it to
`raft.snapshot`, and fsyncs the containing directory before appending/fsyncing the WAL compaction
marker. Only then may the retained log prefix be discarded. The WAL is then checkpointed to a
temporary file, fsynced, atomically renamed, and followed by a directory fsync. Recovery supports
crashes before or after each transition; a snapshot that was renamed before its marker is
reconciled against the still-retained log. Snapshot files use a versioned header and CRC32.

WAL appends are incremental. New log records append only the supplied entries; suffix conflicts
are separate records, and snapshot compaction writes a metadata/boundary checkpoint plus the
retained suffix. The reader still accepts legacy whole-log records, but the writer no longer
emits them. Each record is length-prefixed, CRC32-protected, and fsynced before a dependent RPC
reply is sent. Torn WAL tails are truncated during recovery. Java 17 cannot portably fsync a
directory handle on Windows; the implementation attempts directory sync and tolerates the
Windows-specific unsupported-handle error.

`InstallSnapshot` is sent when a follower's next log index is at or before the leader's snapshot
boundary. Each request carries the snapshot index/term, request id, byte offset, at most 64 KiB of
data, and a final-chunk flag. The receiver accepts only ordered chunks for one snapshot and caps
the assembled image at 64 MiB. Intermediate acknowledgements report the next expected offset;
they are transfer flow control, not a claim that partial bytes are durable. The final success is
sent only after the complete snapshot is installed durably and the state machine is restored.
AppendEntries resumes at the index after the snapshot.

Replication sends at most 256 entries in an AppendEntries request and allows one in-flight
replication request per follower. A 250 ms request timeout permits retry after loss; request ids
make late replies harmless. Heartbeats and ReadIndex rounds use the same per-follower bound.

## Client RPC

The same listener exposes unary gRPC `raftkv.ClientService/Execute`. The client operation is
one of `PUT`, `GET`, `DELETE`, `CAS`, or `STATUS`. `GET` always uses ReadIndex. Successful
writes are answered only after their log index commits and applies. Client identity and sequence
are encoded in the replicated KV command; retrying the same `(clientId, seq)` returns the
recorded result without applying the operation twice.

Responses distinguish `NOT_LEADER` (with a leader hint when known), `TIMEOUT` (outcome unknown,
retry the same client sequence), `UNAVAILABLE`, and `INVALID_ARGUMENT`. The Java client uses
bounded retries with backoff and preserves the original client sequence on every retry.

The simulator records each client call with client id/sequence, operation arguments,
invocation time, observed return time, and result. A timeout is stored with no return time
and no fabricated result; it remains an open, outcome-unknown operation. The linearizability
checker may omit such an operation or place it after invocation if its effect is needed to
explain a later response. Completed calls must respect real-time order. KV histories are
searched with memoization independently per key, including CAS success/failure results.

The present RPC envelope is a project-internal binary format carried by gRPC, not a generated
Protocol Buffers API. It is not intended as a stable external wire contract. The cluster also
does not enable peer authentication or TLS.

## Local gRPC integration test

Run the real three-node in-process gRPC cluster test with:

```powershell
.\gradlew.bat :server:test --tests "*GrpcClusterIntegrationTest*"
```

## Phase 3 failure and recovery coverage

The in-process gRPC integration tests cover leader termination during writes (no acknowledged
write is lost), follower restart and catch-up, full-cluster WAL recovery, stale-read refusal by
an isolated former leader, and retrying a timed-out client operation exactly once. These tests
exercise real gRPC listeners but stop and restart node hosts inside one JVM.

The following Spec 5.4 coverage still requires the Docker/multi-process setup or is not
implemented yet: five-node cold start and status agreement; reading linearly from every node;
OS-process kill/restart variants of the covered recovery cases; slow-follower delay testing; and
the 100k-write lagging-follower snapshot catch-up scenario. The existing Compose test only checks
a write and linearizable read against its three-node cluster; it does not establish those
additional scenarios. Snapshot catch-up also depends on the later snapshot phase.

For the Docker Compose cluster test on Windows, first verify Docker Desktop is running, then run:

```powershell
docker info
if ($LASTEXITCODE -ne 0) { throw "Docker daemon is not available" }
docker compose -f deploy/docker-compose.yml up --build -d
if ($LASTEXITCODE -ne 0) { throw "Docker Compose startup failed" }
$env:RAFTKV_DOCKER_TEST = "true"
try {
    .\gradlew.bat :server:test --tests "*DockerClusterIntegrationTest*"
    $testExit = $LASTEXITCODE
}
finally {
    Remove-Item Env:RAFTKV_DOCKER_TEST
    docker compose -f deploy/docker-compose.yml down
}
if ($testExit -ne 0) { exit $testExit }
```

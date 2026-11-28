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

## Client RPC

The same listener exposes unary gRPC `raftkv.ClientService/Execute`. The client operation is
one of `PUT`, `GET`, `DELETE`, `CAS`, or `STATUS`. `GET` always uses ReadIndex. Successful
writes are answered only after their log index commits and applies. Client identity and sequence
are encoded in the replicated KV command; retrying the same `(clientId, seq)` returns the
recorded result without applying the operation twice.

Responses distinguish `NOT_LEADER` (with a leader hint when known), `TIMEOUT` (outcome unknown,
retry the same client sequence), `UNAVAILABLE`, and `INVALID_ARGUMENT`. The Java client uses
bounded retries with backoff and preserves the original client sequence on every retry.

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

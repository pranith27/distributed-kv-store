# Distributed Key-Value Store

A fault-tolerant, strongly consistent key-value store written in Go. Cluster
state is replicated with the [Raft consensus protocol](https://raft.github.io/)
(via [HashiCorp Raft](https://github.com/hashicorp/raft)), persisted in
BoltDB, and exposed over both HTTP/JSON and gRPC APIs with per-key TTL
support. A three-node cluster keeps serving reads and writes with any single
node down, and acknowledged writes are never lost.

## Features

- **Raft replication** — leader election, log replication, and dynamic
  membership (add/remove voters at runtime) across 3+ nodes.
- **Strong consistency** — writes are acknowledged only after a quorum
  commits them; reads are linearizable leader reads (leadership verified
  against a quorum heartbeat, then a Raft barrier catches the state machine
  up to the commit index before reading).
- **Any-node clients** — requests sent to a follower are transparently
  forwarded to the leader over both HTTP and gRPC.
- **Per-key TTL** — expiry is decided by an absolute timestamp replicated in
  the Raft log, enforced on read, and physically cleaned up by a background
  sweeper.
- **Durable, compact state** — BoltDB-backed Raft log/stable stores and
  state machine; FSM snapshots with log compaction once the log passes a
  configurable threshold.
- **Concurrent request handling** — HTTP/gRPC servers handle requests
  concurrently; Raft serializes applies while BoltDB serves concurrent reads.
- **Docker** — multi-stage image and a Compose file that brings up a
  three-node cluster.

## Architecture

```
            ┌──────────────────── node ────────────────────┐
 clients ──▶│  HTTP API ──┐                                │
            │             ├─▶ kvservice ─▶ Raft ─▶ FSM ─▶ BoltDB (fsm.db)
 clients ──▶│  gRPC API ──┘      │          │  ▲              ▲
            │                    │          │  │              │
            │              forwards to      │  │         TTL sweeper
            │              leader if follower  │              │
            └────────────────────┼──────────┼──┼──────────────┘
                                 │   TCP transport (AppendEntries / votes /
                                 │   snapshots) between nodes
                          Raft log + stable store (raft.db, BoltDB)
                          Snapshots (snapshots/ directory)
```

### How Raft is used

- **Election.** Nodes run HashiCorp Raft over a TCP transport with 1s
  heartbeat/election timeouts by default. If the leader stops sending
  heartbeats, followers elect a new leader from the most up-to-date log.
- **Replication.** Every mutation (set, delete, peer registration) is encoded
  as a command, appended to the leader's log, replicated to followers, and
  applied to each node's FSM only after a quorum commits it. A write is
  acknowledged to the client only after commit + apply, which is what makes
  "zero data loss" hold across a leader crash.
- **Reads.** Reads are served by the leader only. Before reading, the leader
  calls `VerifyLeader` (a quorum heartbeat round) and then `Barrier` (waits
  until the FSM has applied everything committed so far). Together these
  give linearizable reads without appending read entries to the log.
- **Snapshots & log compaction.** When the log grows past the snapshot
  threshold (1024 entries by default), Raft asks the FSM for a snapshot —
  a serialized image of all live keys and the peer directory — persists it,
  and truncates the covered log entries, keeping 256 trailing entries.
  Lagging or brand-new replicas are caught up by installing a snapshot
  instead of replaying the whole log.
- **Peer directory.** Membership alone doesn't tell a follower where the
  leader's HTTP/gRPC APIs live, so each node's client addresses are
  registered through the Raft log into a small directory in the FSM. That
  makes forwarding work identically on every replica and survive restarts.
- **TTL.** The leader converts a requested TTL into an absolute expiry
  timestamp before proposing the write, so every replica agrees on the exact
  moment a key stops being visible. Reads treat expired keys as absent; a
  per-node sweeper goroutine (1s interval) physically removes them. Sweeping
  is local cleanup only — it can never change a read result, because expiry
  is decided by the replicated timestamp.

### Persistence layout (per node, in `-data-dir`)

| Path         | Contents                                            |
|--------------|-----------------------------------------------------|
| `raft.db`    | Raft log + stable store (BoltDB)                    |
| `fsm.db`     | Replicated state: keys, TTLs, peer directory        |
| `snapshots/` | FSM snapshots used for compaction and catch-up      |

## API reference

### HTTP/JSON

| Method & path      | Body / result |
|--------------------|---------------|
| `PUT /kv/{key}`    | `{"value": "...", "ttl_seconds": 60}` → `200 {"key": "...", "found": true}` |
| `GET /kv/{key}`    | `200 {"key": "...", "value": "...", "found": true}` or `404` |
| `DELETE /kv/{key}` | `200 {"key": "...", "deleted": true}` |
| `GET /health`      | `{"status": "ok", "node_id": "...", "state": "Leader", "leader_id": "..."}` |
| `GET /cluster`     | Leader plus every peer with its Raft/HTTP/gRPC addresses |
| `POST /join`       | `{"id": "...", "raft_addr": "...", "http_addr": "...", "grpc_addr": "..."}` adds a voter |
| `DELETE /peers/{id}` | Removes a server from the cluster |

`ttl_seconds` is optional; omit it (or send 0) for a key that never expires.
Values are strings in the HTTP API; use gRPC for arbitrary bytes.

```bash
curl -X PUT localhost:8080/kv/greeting -d '{"value":"hello"}'
curl -X PUT localhost:8080/kv/session  -d '{"value":"tok-123","ttl_seconds":3600}'
curl localhost:8080/kv/greeting
curl -X DELETE localhost:8080/kv/greeting
curl localhost:8080/cluster
```

### gRPC

Defined in [`proto/kvstore.proto`](proto/kvstore.proto); generated stubs are
committed under `api/kvpb`, so the repo builds with plain `go build`.

| RPC             | Request → Response |
|-----------------|--------------------|
| `Put`           | `{key, value (bytes), ttl_seconds}` → `{stored}` |
| `Get`           | `{key}` → `{found, value}` |
| `Delete`        | `{key}` → `{deleted}` |
| `ClusterStatus` | `{}` → `{state, leader_id, peers[]}` |

A small CLI is included:

```bash
go run ./cmd/kvclient -addr 127.0.0.1:9090 put greeting hello
go run ./cmd/kvclient -addr 127.0.0.1:9090 put session tok-123 -ttl 3600
go run ./cmd/kvclient -addr 127.0.0.1:9090 get greeting
go run ./cmd/kvclient -addr 127.0.0.1:9090 delete greeting
go run ./cmd/kvclient -addr 127.0.0.1:9090 status
```

## Running

### Three nodes locally

```bash
go build -o bin/kvnode ./cmd/kvnode

# Node 1 bootstraps a new cluster.
./bin/kvnode -id node1 -bootstrap -data-dir ./data/node1

# Nodes 2 and 3 join through node 1 (retries until node 1 is leader).
./bin/kvnode -id node2 -join http://127.0.0.1:8080 -data-dir ./data/node2 \
  -raft-bind 127.0.0.1:7001 -http-bind 127.0.0.1:8081 -grpc-bind 127.0.0.1:9091
./bin/kvnode -id node3 -join http://127.0.0.1:8080 -data-dir ./data/node3 \
  -raft-bind 127.0.0.1:7002 -http-bind 127.0.0.1:8082 -grpc-bind 127.0.0.1:9092
```

Restarting a node with the same `-data-dir` rejoins the cluster with its
state intact; `-bootstrap` is ignored when Raft state already exists.

### Docker Compose

```bash
docker compose up --build
```

This starts `node1` (bootstrap), `node2`, and `node3` on a shared network
with named volumes for state. HTTP is published on host ports 8080/8081/8082
and gRPC on 9090/9091/9092. `docker compose down -v` removes the volumes.

### Configuration

Every flag has a `KV_*` environment-variable equivalent.

| Flag          | Env            | Default          | Meaning |
|---------------|----------------|------------------|---------|
| `-id`         | `KV_NODE_ID`   | *(required)*     | Unique node ID |
| `-raft-bind`  | `KV_RAFT_BIND` | `127.0.0.1:7000` | Raft transport listen address |
| `-raft-addr`  | `KV_RAFT_ADDR` | raft-bind        | Raft address advertised to peers |
| `-http-bind`  | `KV_HTTP_BIND` | `127.0.0.1:8080` | HTTP API listen address |
| `-http-addr`  | `KV_HTTP_ADDR` | http-bind        | HTTP address advertised to peers |
| `-grpc-bind`  | `KV_GRPC_BIND` | `127.0.0.1:9090` | gRPC API listen address |
| `-grpc-addr`  | `KV_GRPC_ADDR` | grpc-bind        | gRPC address advertised to peers |
| `-data-dir`   | `KV_DATA_DIR`  | `./data/<id>`    | State directory |
| `-bootstrap`  | `KV_BOOTSTRAP` | `false`          | Start a new cluster |
| `-join`       | `KV_JOIN`      | *(empty)*        | HTTP base URL of a node to join through |

## Failover behavior

If the leader process dies, followers notice the missing heartbeats within
one election timeout, elect the replica with the most up-to-date log, and
resume serving. Because writes are acknowledged only after quorum commit,
every acknowledged write is present on the new leader. A restarted node
rejoins as a follower and catches up from the log or a snapshot.

**Measured results** (integration test `TestThreeNodeFailoverZeroDataLoss`,
production timings: 1s heartbeat/election timeouts, in-process 3-node
cluster on localhost): across repeated runs, a new leader was elected
**2.0–2.6 seconds** after the old leader was stopped, and all 100 previously
written keys (plus a TTL key) were verified readable on the new leader —
zero data loss — with new writes succeeding immediately after. The same
scenario was also verified manually with three separate processes: the
leader was hard-killed (`SIGKILL`), a survivor took over, all data remained
readable, and the killed node later rejoined and caught up on writes made
while it was down.

## Tests

```bash
go test ./... -count=1
```

- `internal/store` — FSM unit tests: set/get/delete, TTL expiry on read,
  sweeper removal, snapshot/restore round-trip, peer-directory commands.
- `internal/app` — integration tests:
  - `TestThreeNodeFailoverZeroDataLoss` — 3-node cluster, 100 keys, leader
    killed, failover timed, zero data loss asserted, post-failover writes
    verified over HTTP and gRPC.
  - `TestConcurrentWrites` — 8 writers × 25 keys through different nodes;
    all 200 writes verified.
  - `TestGRPCRoundTrip` — Put/Get/Delete/ClusterStatus over gRPC, including
    TTL expiry.
  - `TestSnapshotCompactionAndRestart` — snapshot taken past the threshold
    (log compaction), then a full restart with all keys intact.

The suite also passes under the race detector (`go test ./... -race`).

## Project layout

```
cmd/kvnode/          node binary (flags/env, join loop, signal handling)
cmd/kvclient/        gRPC command-line client
internal/app/        wires a Raft node to its HTTP + gRPC front ends
internal/raftnode/   Raft lifecycle: transport, stores, membership, propose
internal/kvservice/  consistency rules shared by both APIs (leader reads,
                     forwarding decisions)
internal/store/      BoltDB state, Raft FSM, commands, snapshots, TTL sweeper
internal/httpapi/    HTTP/JSON API with leader forwarding
internal/grpcapi/    gRPC API with leader forwarding
proto/               kvstore.proto
api/kvpb/            generated protobuf/gRPC stubs (committed)
```

## Limitations & future work

- No authentication or TLS on either API; intended for trusted networks.
- Single-key operations only — no multi-key transactions, range scans, or
  watches.
- Commands and snapshots are JSON-encoded; a binary encoding (and streaming
  snapshots) would reduce overhead for large values/datasets.
- Reads go to the leader for linearizability; follower (stale) reads are not
  offered.

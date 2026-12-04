# QuorumDB
A local, fixed-membership Raft-style replicated persistent key-value store in Go. Educational prototype, not a production database.

## Quick start
`docker compose up --build` runs three nodes on localhost ports 8080–8082. Open each dashboard and submit writes at the leader. Alternatively `go run .` runs a single-node cluster from this directory. For multiple native processes set distinct NODE_ID, ADDR, STATE_PATH and comma-separated PEERS. Never share data paths.

## Architecture and pipeline
```mermaid
flowchart LR
 UI --> HTTP --> Leader
 Leader --> DurableLog
 Leader -->|AppendEntries| Follower1
 Leader -->|AppendEntries| Follower2
 Follower1 -->|ACK| Leader
 Follower2 -->|ACK| Leader
 Leader -->|Majority and current term| Commit --> Snapshot
```
`main.go`: Node owns a mutex-protected persistent state and election deadline; proposal mutex serializes client writes. Election RPC compares last log term/index; replication maintains per-peer next/match indices. State replacement uses temporary file, fsync, rename and directory fsync. A leader appends a no-op in its own term. Reads materialize the local committed log and may be stale. `web/`: live node dashboard and write form. `main_test.go`: persistence, conflicting entries, majority loss and API method checks.

## API
GET `/api/status`; POST `/api/write` with `{"key":"hello","value":"world"}`; internal POST `/raft/vote` and `/raft/append`. Write timeout has unknown outcome; retrying creates another log entry. No read-index or linearizable reads.

## Validation
`go test -race ./...`; `go vet ./...`. With compose, stop one follower, write to leader, restart follower and inspect committed snapshots. Stop two peers to verify writes time out. Stop leader and watch a remaining majority elect a replacement. See docs for benchmark protocol.

## Boundaries
Whole state JSON is rewritten on mutation/heartbeat; inefficient and bounded by RPC size. No WAL segments, LSM tree, SQL, sharding, MVCC, snapshots, membership changes, authentication, transport security or formal proof. Only use trusted private networks; RPCs are not authenticated. Fixed membership and local committed reads are intentional. Disk write failure is fail-fast. No claim of full Raft conformance. Roadmap: segmented log + compaction, model-based history tests, ReadIndex, storage-engine abstraction, authenticated peer transport.

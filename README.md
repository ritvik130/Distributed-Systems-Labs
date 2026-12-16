# Raft Consensus Algorithm

An implementation of the Raft distributed consensus algorithm in Go, developed as part of the Distributed Systems course at Chalmers University of Technology using the MIT 6.5840 lab framework.

## Implemented Features

### 2A – Leader Election

- Follower, Candidate, and Leader state transitions.
- Randomized election timeouts and periodic heartbeats.
- Concurrent RPCs and majority-based voting.
- Automatic leader re-election and log freshness checks.

### 2B – Log Replication

- Batched AppendEntries RPCs.
- Per-follower replication tracking.
- Log consistency checks and conflicting suffix replacement.
- Fast backup using conflict terms and indices.
- Protection against delayed and out-of-order RPC replies.
- Majority-based commitment and ordered command delivery.

### 2C – Persistence

- Persistence of election terms, voting decisions, and log entries.
- Binary serialization using labgob.
- State recovery after server crashes and restarts.

### 2D – Snapshots

- Snapshot-based log compaction.
- Global log indexing.
- Snapshot persistence and recovery.
- InstallSnapshot RPC for lagging followers.
- Ordered delivery of snapshots and committed commands.

## Source Code Organization

| File | Responsibility |
|---|---|
| `raft.go` | Core state, initialization, and lifecycle |
| `election.go` | Leader election and voting |
| `replication.go` | Heartbeats and log replication |
| `commit.go` | Commitment and application |
| `persistence.go` | Persistent state management |
| `snapshot.go` | Snapshot creation and installation |
| `log.go` | Global log indexing helpers |

## Running Tests

Navigate to the Raft package:

`cd lab4/src/raft`

| Command | Description |
|---|---|
| `go test -run 2A -v` | Leader election |
| `go test -run 2B -v` | Log replication |
| `go test -run 2C -v` | Persistence |
| `go test -run 2D -v` | Snapshots |
| `go test -count=1 -timeout=10m -v` | Complete test suite |
| `go test -race -count=1 -timeout=20m -v` | Complete suite with race detection |

## Technologies and Concepts

Go, RPC, goroutines, channels, mutexes, condition variables, atomic operations, distributed consensus, replicated state machines, fault tolerance, persistence, and log compaction.

## References

- [Raft Consensus Algorithm](https://raft.github.io/)
- [MIT 6.5840 Distributed Systems](https://pdos.csail.mit.edu/6.5840/)

[Back to the main repository](https://github.com/ritvik130/Distributed-Systems-Labs/tree/main)
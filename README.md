# Distributed Systems Labs

A collection of distributed systems implementations developed in Go as part of the Distributed Systems course at Chalmers University of Technology.

The projects explore distributed communication, concurrency, coordination, decentralized routing, consensus, and fault tolerance.

## Projects

| Project | Description | Implementation |
|---|---|---|
| HTTP Server & Pub-Sub | Concurrent HTTP server and publish-subscribe messaging | [Source](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab1/http-server) |
| Basic MapReduce | Coordinator-worker distributed computation | [Source](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab2/basic) |
| Advanced MapReduce | Fault-tolerant distributed computation with AWS deployment | [Source](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab2/advanced) |
| Chord DHT | Decentralized routing, distributed storage, and replication | [Source](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/chord) |
| Chord–Kademlia Hybrid | XOR-based parallel routing integrated with Chord | [Source](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/kademlia) |
| Raft Consensus | Leader election, log replication, persistence, and snapshots | [Source](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab4/raft) |

## Testing and Performance Evaluation

- [Chord Testing & Benchmarks](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/chord-testing)
- [Chord–Kademlia Testing & Benchmarks](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/kademlia-testing)
- Routing benchmarks across networks of up to 1024 nodes.
- 16,000 measured lookups across both DHT implementations.
- Concurrency, fault tolerance, persistence, and recovery testing.

## Technologies

- **Languages:** Go, Python
- **Networking:** TCP, HTTP, RPC
- **Concurrency:** Goroutines, Channels, Mutexes, Condition Variables, Atomic Operations
- **Serialization:** JSON, Gob
- **Infrastructure:** Docker, Docker Compose, AWS EC2
- **Testing:** Go Testing, Race Detector, Performance Benchmarks
- **Tools:** Git, GitHub, Linux

## Repository Organization

The `main` branch contains the integrated implementations. Each dedicated project branch contains an isolated implementation with its own documentation, execution instructions, and available tests.
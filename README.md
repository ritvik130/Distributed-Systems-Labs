# Distributed Systems Labs

This repository contains implementations developed as part of the Distributed Systems course at Chalmers University of Technology. The labs explore distributed communication, concurrency, coordination, fault tolerance, and decentralized systems using Go.

## Lab 1 – HTTP Server & Publish-Subscribe

Implemented a concurrent HTTP server and a Publish-Subscribe messaging system in Go.

**Implemented features:**
- Concurrent HTTP server using Go goroutines.
- HTTP endpoints for serving files and handling file uploads.
- Request validation, upload size limits, and supported content types.
- Publish-Subscribe broker with topic creation and management.
- Client subscription and unsubscription to topics.
- Message publishing and delivery to subscribers using channels.
- Thread-safe broker and topic management using mutexes.
- Docker-based deployment with persistent storage using Docker Compose.
- Multi-stage Docker build.

**Concepts:** TCP networking, HTTP, concurrency, goroutines, channels, synchronization, and Publish-Subscribe architecture.

**Implementation:** [lab1/http-server](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab1/http-server/lab1)

## Lab 2 – Distributed MapReduce

Implemented a distributed MapReduce framework in Go using a coordinator-worker architecture.

**Implemented features:**
- Coordinator-worker communication using RPC.
- Worker registration and identification.
- Dynamic assignment of Map and Reduce tasks.
- Map workers process input files and generate intermediate key-value data.
- Intermediate data transfer between workers.
- Reduce workers retrieve intermediate data and generate final output.
- Worker heartbeats and task progress reporting.
- Task reassignment when workers fail or become unresponsive.
- Attempt tracking to prevent outdated workers from overwriting successful results.
- Coordinator state persistence.
- Distributed deployment with the coordinator and workers running on separate AWS EC2 instances.

**Concepts:** Distributed computation, RPC, task scheduling, fault tolerance, concurrency, failure detection, and distributed coordination.

**Implementations:**
- [lab2/basic](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab2/basic/lab2) – Basic MapReduce implementation.
- [lab2/advanced](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab2/advanced/lab2) – Advanced fault-tolerant MapReduce implementation.

## Lab 3 – Chord & Kademlia Distributed Hash Table

Implemented a decentralized distributed hash table (DHT) based on the Chord protocol, extended with fault-tolerant distributed storage and an alternative Kademlia-style routing mechanism.

### Chord Implementation

- Node identification and consistent hashing using SHA-1.
- Logical identifier ring and decentralized node membership.
- Custom TCP-based RPC communication using JSON serialization.
- Node creation and joining an existing Chord network.
- Successor and predecessor management.
- Successor lists for improved resilience.
- Finger tables for efficient node routing.
- Iterative lookup to locate the node responsible for a given identifier.
- Periodic stabilization, finger table maintenance, and predecessor checks.

### Fault-Tolerant Distributed Storage

- Distributed file storage and retrieval.
- Automatic file migration following changes in node ownership.
- Data replication across successor nodes.
- Replica repair and recovery following node failures.
- Persistent local storage using Docker volumes.
- Version tracking to prevent outdated data from overwriting newer files.
- Atomic disk writes to improve storage reliability.

### Chord–Kademlia Hybrid

- Replacement of Chord finger tables with Kademlia-style k-buckets.
- XOR-based distance metric for node discovery.
- Parallel iterative lookup using concurrent RPC requests.
- Contact management and periodic bucket refresh.
- Preservation of Chord ring structure and file ownership semantics.
- Final ring traversal to determine the responsible node.
- Reuse of distributed storage, replication, and failure recovery mechanisms.

### Performance Evaluation & Deployment

- Experimental comparison of original Chord and hybrid routing.
- Network sizes ranging from 8 to 1024 nodes.
- 1000 lookups per network size for each implementation.
- Measurement of lookup latency, RPC count, ring traversal overhead, and lookup correctness.
- 16,000 successful measured lookups across both implementations.
- Unit, integration, concurrency, persistence, and failure recovery testing.
- Docker-based deployment across multiple AWS EC2 instances.

**Concepts:** Distributed hash tables, consistent hashing, decentralized routing, XOR distance, parallel lookups, replication, fault tolerance, data migration, and distributed storage.

**Implementations:**
- [lab3/chord](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/chord/lab3) – Original Chord implementation.
- [lab3/kademlia](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/kademlia/lab3) – Chord–Kademlia hybrid implementation.

**Testing branches:**
- [lab3/chord-testing](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/chord-testing/lab3) – Chord implementation with the complete test suite.
- [lab3/kademlia-testing](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/kademlia-testing/lab3) – Hybrid implementation with the complete test suite.

## Repository Structure

The `main` branch contains the latest integrated implementations of all completed labs. Dedicated branches preserve individual implementations and their corresponding test suites.

| Branch | Description |
|---|---|
| `main` | Latest integrated implementations |
| `lab1/http-server` | HTTP Server and Publish-Subscribe |
| `lab2/basic` | Basic MapReduce |
| `lab2/advanced` | Advanced MapReduce |
| `lab3/chord` | Original Chord DHT |
| `lab3/chord-testing` | Chord with complete test suite |
| `lab3/kademlia` | Chord–Kademlia hybrid DHT |
| `lab3/kademlia-testing` | Hybrid with complete test suite |

Each lab directory contains its own README with build, deployment, and execution instructions.

## Technologies

- **Languages:** Go, Python
- **Networking:** TCP, HTTP, RPC
- **Serialization:** JSON
- **Concurrency:** Goroutines, Channels, Mutexes, WaitGroups
- **Containerization:** Docker, Docker Compose
- **Cloud Infrastructure:** AWS EC2
- **Testing:** Go Testing, Race Detector, Performance Benchmarks
- **Tools:** Git, GitHub, Linux

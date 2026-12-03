# Distributed Systems Labs

This repository contains implementations developed as part of the Distributed Systems course. The labs explore distributed communication, concurrency, coordination, fault tolerance, and decentralized systems using Go.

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

## Lab 3 – Chord Distributed Hash Table (In Progress)

Implementing the Chord protocol in Go to build a decentralized distributed hash table (DHT).

**Core implementation:**
- Node identification and consistent hashing using SHA-1.
- Logical identifier ring and node membership.
- TCP-based communication using a custom RPC client-server implementation.
- Node creation and joining an existing Chord network.
- Successor and predecessor management.
- Successor lists for improved resilience.
- Finger tables for efficient node routing.
- Iterative lookup to locate the node responsible for a given identifier.
- Periodic stabilization and maintenance operations to handle changes in network membership.

**Planned advanced extensions:**
- Fault-tolerant distributed storage with data replication across multiple nodes.
- Kademlia-style routing implementation.
- Performance evaluation comparing Chord and Kademlia routing approaches.
- Docker-based deployment and experimentation with distributed nodes on AWS.

**Concepts:** Distributed hash tables, consistent hashing, decentralized routing, node discovery, fault tolerance, replication, and distributed storage.

## Technologies

- **Languages:** Go, Python
- **Networking:** TCP, HTTP, RPC
- **Concurrency:** Goroutines, Channels, Mutexes
- **Containerization:** Docker, Docker Compose
- **Cloud Infrastructure:** AWS EC2
- **Tools:** Git, GitHub, Linux

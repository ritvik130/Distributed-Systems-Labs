# Lab 3 — Chord Distributed Hash Table — Testing

A decentralized Chord DHT using consistent hashing, successor lists, finger tables, file migration, replication and recovery.

## Build and run

From the repository root, on Linux with Docker (the node scripts use host networking):

```bash
cd lab3
docker build -t chord-node .
bash scripts/start-node-cli.sh node1 -a 127.0.0.1 -p 8001 --ts 1000 --tff 300 --tcp 1000 -r 4
docker attach node1
```

In another terminal in `lab3/`, join the ring:

```bash
bash scripts/start-node-cli.sh node2 -a 127.0.0.1 -p 8002 --ja 127.0.0.1 --jp 8001 --ts 1000 --tff 300 --tcp 1000 -r 4
docker attach node2
```

Detach without stopping a node using Ctrl+P, then Ctrl+Q. For AWS EC2, use the participating instances' private IP addresses.

## Tests

From `lab3/`, with Go 1.27.3 or compatible installed. Stop demo nodes first if they use the same test ports:

```bash
go test -list .
```

This lists the available tests. To run the ordinary suite with the race detector (excluding the long routing benchmark):

```bash
go test -race -v -count=1 -timeout=20m -skip '^TestRoutingPerformance$'
```

Use `go test -run '<test-name>' -v -count=1` to execute an individual test.

## Routing performance

```bash
go test -v -count=1 -timeout 0 -run '^TestRoutingPerformance$'
```

The routing benchmark measures lookup behavior across network sizes up to 1024 nodes. It may take substantially longer than the ordinary tests.

See the [full lab guide](lab3/README.md) for additional routing, deployment and cleanup instructions.

[All distributed systems labs](https://github.com/ritvik130/Distributed-Systems-Labs/tree/main)

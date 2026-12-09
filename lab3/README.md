# Lab 3 — Chord–Kademlia Hybrid

## Overview

This project implements a distributed hash table based on the Chord protocol, including:

- Kademlia-style routing using XOR-based k-buckets and parallel queries, with Chord ring ownership.
- Periodic stabilization and predecessor checks.
- Persistent file storage and file migration.
- File replication and failure recovery.
- TCP-based RPC communication between nodes.

## Build

From the project directory:

```bash
docker build -t chord-node .
```

## Create a Ring

```bash
bash scripts/start-node-cli.sh node1 \
    -a 127.0.0.1 -p 8001 \
    --ts 1000 --tff 300 --tcp 1000 -r 4

docker attach node1
```

## Join an Existing Ring

```bash
bash scripts/start-node-cli.sh node2 \
    -a 127.0.0.1 -p 8002 \
    --ja 127.0.0.1 --jp 8001 \
    --ts 1000 --tff 300 --tcp 1000 -r 4

docker attach node2
```

For deployment across AWS instances, replace the localhost addresses with the corresponding private IP addresses.

Any reachable node already belonging to the ring can be used as a bootstrap node.

## CLI Parameters

| Flag | Description | Values |
|---|---|---|
| `-a` | Local IP address | IPv4/IPv6 |
| `-p` | Local port | 1–65535 |
| `--ja` | Bootstrap IP address | Optional |
| `--jp` | Bootstrap port | Optional |
| `--ts` | Stabilization interval | 1–60000 ms |
| `--tff` | Bucket refresh interval | 1–60000 ms |
| `--tcp` | Check predecessor interval | 1–60000 ms |
| `-r` | Successor count | 1–32 |
| `-i` | Node ID override | Optional hexadecimal ID |

## Performance Benchmark

```bash
go test -v -count=1 -timeout 0 \
    -run '^TestRoutingPerformance$'
```

The benchmark evaluates networks of 8, 16, 32, 64, 128, 256, 512 and 1024 nodes, with 1000 lookups per network size.

Measured metrics include lookup latency, RPC count and lookup correctness.

## Useful Docker Commands

```bash
docker ps
docker attach node1
docker logs node1
docker stop node1
docker start node1
docker rm -f node1
```

Use `Ctrl+P`, followed by `Ctrl+Q`, to detach without stopping the node.

## Cleanup

Remove all containers on dedicated lab instances:

```bash
docker ps -aq | xargs -r docker rm -f
```

Optionally, remove existing node storage volumes for a fresh deployment:

```bash
docker volume ls -q | grep -E '^node[0-9]+-data$' | xargs -r docker volume rm
```

Removing volumes permanently deletes stored files and replicas.

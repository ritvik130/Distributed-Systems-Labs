# Lab 3 — Chord–Kademlia Hybrid

## Overview

This implementation combines Kademlia-style routing with Chord ring ownership, file storage, migration, replication and failure recovery.

The hybrid replaces the Chord finger table with XOR-based k-buckets (`k = 20`) and parallel lookup queries (`alpha = 3`). A final predecessor/successor search identifies the actual Chord owner.

## Build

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

The original Chord CLI commands remain available. In the hybrid implementation, `--tff` controls bucket refresh, and `PrintState` displays k-buckets.

## Performance Benchmark

```bash
go test -v -count=1 -timeout 0 \
    -run '^TestRoutingPerformance$'
```

The benchmark evaluates networks of 8, 16, 32, 64, 128, 256, 512 and 1024 nodes, with 1000 lookups per network size.

Measured metrics include lookup latency, total RPC count, final ring RPC count and lookup correctness.

## Cleanup

On dedicated lab instances:

```bash
docker ps -aq | xargs -r docker rm -f
```
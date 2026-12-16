# Lab 3 — Chord–Kademlia Hybrid

A hybrid DHT using XOR-based k-buckets and parallel routing while preserving Chord ring ownership, file storage and replication.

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

## Testing

The full test suite is maintained on the [lab3/kademlia-testing](https://github.com/ritvik130/Distributed-Systems-Labs/tree/lab3/kademlia-testing) branch.

See the [full lab guide](lab3/README.md) for additional routing, deployment and cleanup instructions.

[All distributed systems labs](https://github.com/ritvik130/Distributed-Systems-Labs/tree/main)

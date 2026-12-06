# Local Chord Docker demo

Run from `lab3/`. No Compose file is needed. Use the existing minimal Dockerfile.

```bash
chmod +x scripts/*.sh
./scripts/start-local.sh
```

The default bridge mode creates a local network automatically. Its subnet is
configurable, e.g. `CHORD_SUBNET_PREFIX=172.31.77 CHORD_LOCAL_NETWORK=chord-local-alt ./scripts/start-local.sh`.
On native Linux Docker Engine, `./scripts/start-local.sh host` uses loopback
and different ports instead. Docker Desktop requires opt-in host networking
for host mode; bridge mode avoids that requirement.

The demo uses node names `chord-demo1` through `chord-demo8`, ports 8001–8008,
IDs 0x0…, 0x2…, 0x4…, 0x6…, 0x8…, 0xa…, 0xc…, 0xe…, and `-r 4`.
Each node has a separate named volume and a read-only `/input` directory.
The script waits for RPC startup, not full topology convergence.

Attach to a node with `docker attach chord-demo1`; type `PrintState` and check
its immediate successor is chord-demo2. Detach with Ctrl-P followed by Ctrl-Q.
Wait for the ring to stabilize and check other successors before storing.

From any attached node, type `StoreFile /input/hello.txt`, then `Lookup hello.txt`.
The SHA-1 of `hello.txt` is `3857b672471862eab426eba0622e44bd2cedbd5d`, so its owner
is chord-demo3. After replica repair the three successors should hold backups.
Inspect their persistent folders without a shell in the scratch image:

```bash
docker cp chord-demo3:/data/primary/hello.txt /tmp/chord-demo-primary.txt
for i in 4 5 6; do
    docker cp "chord-demo$i:/data/replicas/hello.txt" "/tmp/chord-demo-replica$i.txt"
done
```

Run `docker kill chord-demo3 chord-demo4` from a separate terminal, wait for
stabilization and repair, then attach to chord-demo1 and retry `Lookup hello.txt`.
Expected owner: chord-demo5. The file should still be accessible. Restart the
failed nodes with `docker start chord-demo3 chord-demo4` (both join via demo1).
Check the ring and lookup again. Do not restart the seed with its original
create command while the rest of the ring is active; recreate it with a live
bootstrap and the same address, ID and volume instead.

```bash
./scripts/cleanup-local.sh
```

Cleanup preserves all volumes and the network. To deliberately start with empty
storage, remove the demo volumes after cleanup (this permanently deletes demo data):

```bash
for i in {1..8}; do docker volume rm "chord-demo$i-data"; done
```

## Reuse on EC2

On each Linux EC2 instance build `docker build -t chord-node .` and use the
same start-node script with the actual private IPv4 address and unique ports.
Default networking is `host`. Example addresses only:

```bash
./scripts/start-node.sh chord1 10.0.1.10 8001
./scripts/start-node.sh chord5 10.0.1.20 8001 10.0.1.10 8001
```

The first command creates a ring on EC2 A; the second joins it from EC2 B.
Use ports 8001–8004 on each machine, with security group access between the
instances. No bridge network or Compose is needed on EC2.

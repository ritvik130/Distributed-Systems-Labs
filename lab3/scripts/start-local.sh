#!/usr/bin/env bash
set -euo pipefail

# Usage: start-local.sh [bridge|host]
# Bridge works on Docker Desktop without enabling host networking.
mode=${1:-bridge}
if [[ $# -gt 1 || ( $mode != bridge && $mode != host ) ]]; then
    echo "Usage: $0 [bridge|host]" >&2
    exit 1
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
export CHORD_IMAGE=${CHORD_IMAGE:-chord-node}
export CHORD_R=4
prefix=${CHORD_SUBNET_PREFIX:-172.30.77}
network=${CHORD_LOCAL_NETWORK:-chord-local-net}

# Use unique, predictable container names and reject accidental reuse.
for i in {1..8}; do
    if docker container inspect "chord-demo$i" >/dev/null 2>&1; then
        echo "chord-demo$i already exists. Run scripts/cleanup-local.sh first." >&2
        exit 1
    fi
done

mkdir -p "$root/test-data"
if [[ ! -e $root/test-data/hello.txt ]]; then
    printf 'Hello from the Chord ring!\n' > "$root/test-data/hello.txt"
fi

docker build -t "$CHORD_IMAGE" "$root"

if [[ $mode == bridge ]]; then
    if ! docker network inspect "$network" >/dev/null 2>&1; then
        docker network create --driver bridge --subnet "$prefix.0/24" "$network" >/dev/null
    fi
    actual=$(docker network inspect -f '{{(index .IPAM.Config 0).Subnet}}' "$network")
    if [[ $actual != "$prefix.0/24" ]]; then
        echo "Network $network has subnet $actual, expected $prefix.0/24." >&2
        exit 1
    fi
    export CHORD_NETWORK=$network
    seed_ip=$prefix.11
else
    export CHORD_NETWORK=host
    seed_ip=127.0.0.1
fi
seed_port=8001

# Evenly spaced demo IDs make ownership and failure tests predictable.
for i in {1..8}; do
    ip=$seed_ip
    if [[ $mode == bridge ]]; then
        ip=$prefix.$((10+i))
    fi
    port=$((8000+i))
    export CHORD_ID
    CHORD_ID=$(printf '%x%039d' "$((2*(i-1)))" 0)
    if [[ $i == 1 ]]; then
        "$root/scripts/start-node.sh" "chord-demo$i" "$ip" "$port"
    else
        "$root/scripts/start-node.sh" "chord-demo$i" "$ip" "$port" "$seed_ip" "$seed_port"
    fi
done

docker ps --filter 'name=chord-demo' --format 'table {{.Names}}\t{{.Status}}'
echo 'All eight processes started. Check PrintState before storing files.'
echo 'Attach: docker attach chord-demo1 (detach: Ctrl-P then Ctrl-Q)'

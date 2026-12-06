#!/usr/bin/env bash
set -euo pipefail

# Usage: start-node.sh NAME IP PORT [BOOTSTRAP_IP BOOTSTRAP_PORT]
if [[ $# != 3 && $# != 5 ]]; then
    echo "Usage: $0 NAME IP PORT [BOOTSTRAP_IP BOOTSTRAP_PORT]" >&2
    exit 1
fi

name=$1
ip=$2
port=$3
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
network=${CHORD_NETWORK:-host}
image=${CHORD_IMAGE:-chord-node}
input=${CHORD_INPUT_DIR:-$root/test-data}
volume=${CHORD_VOLUME:-$name-data}
mkdir -p -- "$input"
input=$(cd -- "$input" && pwd)

network_args=(--network "$network")
if [[ $network != host ]]; then
    network_args+=(--ip "$ip")
fi

args=(-a "$ip" -p "$port" -data /data
      -ts "${CHORD_TS:-500}" -tff "${CHORD_TFF:-500}"
      -tcp "${CHORD_TCP:-500}" -r "${CHORD_R:-4}")

if [[ $# == 5 ]]; then
    args+=(-ja "$4" -jp "$5")
fi
if [[ -n ${CHORD_ID:-} ]]; then
    args+=(-i "$CHORD_ID")
fi

docker run -dit --name "$name" "${network_args[@]}" \
    --mount "type=volume,source=$volume,target=/data" \
    --mount "type=bind,source=$input,target=/input,readonly" \
    "$image" "${args[@]}" >/dev/null

# Do not start the next node until this node has joined and is serving RPCs.
for ((i=0; i<100; i++)); do
    if [[ $(docker inspect -f '{{.State.Running}}' "$name") != true ]]; then
        docker logs "$name" >&2
        exit 1
    fi
    if docker logs "$name" 2>&1 | grep -F 'RPC server listening on' >/dev/null; then
        echo "$name ready at $ip:$port"
        exit 0
    fi
    sleep 0.1
done

echo "$name did not become ready; inspect docker logs $name" >&2
exit 1

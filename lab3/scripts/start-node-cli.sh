#!/usr/bin/env bash
set -euo pipefail

name=$1
shift

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)

docker run -dit \
    --name "$name" \
    --network host \
    -v "$name-data:/data" \
    -v "$root/test-data:/input:ro" \
    chord-node -data /data "$@"

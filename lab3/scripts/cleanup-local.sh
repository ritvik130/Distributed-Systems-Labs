#!/usr/bin/env bash
set -euo pipefail

# Remove only the eight demo containers. Named volumes are preserved.
for i in {1..8}; do
    name=chord-demo$i
    if docker container inspect "$name" >/dev/null 2>&1; then
        docker rm -f "$name"
    fi
done

echo 'Demo containers removed. Persistent volumes and the network are preserved.'

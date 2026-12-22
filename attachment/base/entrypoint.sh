#!/bin/bash

set -euo pipefail

echo "[ESIT-Island] Starting Docker daemon..."

exec dockerd \
    --iptables=false \
    --ip6tables=false \
    --storage-driver=overlay2 \
    --bridge=none \
    --registry-mirror="http://${DOCKER_MIRROR_ADDR}" \
    --insecure-registry="${DOCKER_MIRROR_ADDR}" \
    --insecure-registry="${DOCKER_MIRROR_ADDR%:*}:5001" \
    --host=unix:///var/run/docker.sock
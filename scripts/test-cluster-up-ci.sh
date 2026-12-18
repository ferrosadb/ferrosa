#!/usr/bin/env bash
# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# test-cluster-up-ci.sh — Bring up the 3-node Ferrosa test cluster for CI via Docker.
#
# Uses the default port range (9042-9044) since CI runners are isolated.
# Designed to be run in GitHub Actions or other CI environments.
#
# Usage:
#   scripts/test-cluster-up-ci.sh
#   FERROSA_TEST_CLUSTER_NODES=$(scripts/test-cluster-up-ci.sh | grep '^FERROSA_TEST_CLUSTER_NODES=' | cut -d= -f2-)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
PROJECT_NAME="ferrosa-test-ci"
PROFILE="trio"

# ── Verify Docker Compose is available ───────────────────────────────────────
if ! docker compose version >/dev/null 2>&1; then
    echo "ERROR: 'docker compose' is not available." >&2
    echo "Install Docker Engine with the Compose plugin: https://docs.docker.com/compose/install/" >&2
    exit 1
fi

# ── Compose file ──────────────────────────────────────────────────────────────
COMPOSE_BASE="${REPO_ROOT}/tests/docker-compose.cluster.yml"

# ── Pre-build the node image ONCE (avoids BuildKit per-target context race) ──
# Building inside `compose up --build` parallelizes per-service builds. When
# all 5 nodeN services share the same `build: { context: .., dockerfile:
# Dockerfile }`, BuildKit's per-target context-snapshot reads race and one
# target (typically node2) reports `failed to compute cache key:
# "/Cargo.lock": not found`. Pre-building the image with a single
# `docker build` invocation is the canonical way around this — see p1-32 spec.
# Reuse a pre-built image when one is already loaded (CI loads the
# `ferrosa-node-image` artifact built once by the `build-node-image` job),
# otherwise build it locally. Build/release/run: don't recompile if the
# immutable artifact already exists.
if docker image inspect ferrosa-test-node:latest >/dev/null 2>&1; then
    echo "Using preloaded ferrosa-test-node:latest image (skipping build)." >&2
else
    echo "Building ferrosa-test-node:latest (single docker build, avoids BuildKit race)..." >&2
    docker build \
        -t ferrosa-test-node:latest \
        -f "${REPO_ROOT}/Dockerfile" \
        "${REPO_ROOT}" >&2
fi

# ── Bring up cluster (no --build; uses the pre-built image via image: tag) ──
echo "Starting Ferrosa CI test cluster (profile: ${PROFILE}, project: ${PROJECT_NAME})..." >&2
echo "Ports: CQL 9042/9043/9044 on host (RustFS is internal-only on the compose network)" >&2

# Compose pulls the infrastructure images lazily and in parallel. A transient
# registry failure then aborts the entire cluster before a single node starts;
# the failure is particularly opaque when the registry returns an auth-shaped
# error such as `Unknown service key`. Reuse cached images, and otherwise pull
# each one with a bounded retry so a temporary registry response does not turn
# into a false storage/cluster failure. Exhausting the retries still fails
# loudly and leaves the test unable to proceed.
pull_image() {
    local image="$1"
    local attempt
    if docker image inspect "$image" >/dev/null 2>&1; then
        echo "Using cached ${image}." >&2
        return 0
    fi
    for attempt in 1 2 3 4; do
        if docker pull "$image" >&2; then
            return 0
        fi
        if [ "$attempt" -lt 4 ]; then
            echo "Pull failed for ${image} (attempt ${attempt}/4); retrying in $((attempt * 5))s..." >&2
            sleep $((attempt * 5))
        fi
    done
    echo "ERROR: could not pull ${image} after 4 attempts." >&2
    return 1
}

pull_image downloads.ferrosa.ai/alpine@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc
# Ours, pinned by digest: mirrored or built by ferrosa-installer and served from
# downloads.ferrosa.ai (see https://downloads.ferrosa.ai/images/services/index.json).
pull_image downloads.ferrosa.ai/rustfs@sha256:58c589bedfab28d001fc6176735872ac84323dddc6c5313cc95260600ed1ae8d
pull_image downloads.ferrosa.ai/aws-cli@sha256:e38214027df83cb6631adcf980a092a98d1d29788789bff2a0f424e87e3da8ed

docker compose \
    -f "${COMPOSE_BASE}" \
    --project-name "${PROJECT_NAME}" \
    --profile "${PROFILE}" \
    up -d >&2

# ── Wait for health ───────────────────────────────────────────────────────────
echo "Waiting for all 3 nodes to become healthy (timeout: 180s)..." >&2

TIMEOUT=180
ELAPSED=0
INTERVAL=5
NODES=("${PROJECT_NAME}-node1-1" "${PROJECT_NAME}-node2-1" "${PROJECT_NAME}-node3-1")

while true; do
    ALL_HEALTHY=1
    for node in "${NODES[@]}"; do
        status=$(docker inspect --format='{{.State.Health.Status}}' "${node}" 2>/dev/null || echo "missing")
        if [[ "${status}" != "healthy" ]]; then
            ALL_HEALTHY=0
        fi
    done

    if [[ $ALL_HEALTHY -eq 1 ]]; then
        echo "All 3 nodes are healthy." >&2
        break
    fi

    if [[ $ELAPSED -ge $TIMEOUT ]]; then
        echo "ERROR: Nodes did not become healthy within ${TIMEOUT}s." >&2
        for node in "${NODES[@]}"; do
            echo "  ${node}: $(docker inspect --format='{{.State.Health.Status}}' "${node}" 2>/dev/null || echo 'missing')" >&2
        done
        exit 1
    fi

    sleep $INTERVAL
    ELAPSED=$((ELAPSED + INTERVAL))
done

# ── Emit env vars (stdout only — caller can capture) ─────────────────────────
CLUSTER_NODES="127.0.0.1:9042,127.0.0.1:9043,127.0.0.1:9044"
echo "FERROSA_TEST_CLUSTER_NODES=${CLUSTER_NODES}"

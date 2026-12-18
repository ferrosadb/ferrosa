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

# Run `USING DEADLINE` against a real three-node cluster through the Rust driver.
#
#   scripts/lwt-deadline-cluster.sh <ferrosa binary> <lwt_deadline_probe binary>
#
# Build both first:
#   cargo build --release -p ferrosa
#   cargo build -p ferrosa-jepsen --example lwt_deadline_probe
#
# OLD_IMAGE, when set, is an image of a build without deadline support; node3
# then restarts on it to check that a mixed cluster refuses a deadline.
#
# TMPFS=1 keeps the nodes' data in memory, for a host whose disk is too busy for
# a three-node Raft group to form.
#
# Everything it starts is named after PROJECT and removed at the end. Nothing is
# published on the host: the probe runs inside the cluster's network.
set -euo pipefail

[ $# -eq 2 ] || { sed -n '16,32p' "$0"; exit 2; }
FERROSA="$(realpath "$1")"
PROBE="$(realpath "$2")"
PROJECT="${PROJECT:-ferrosa-smoke-deadline}"
SUBNET="${SUBNET:-10.89.66}"
# Must have a glibc at least as new as the one the binaries were built with.
BASE_IMAGE="${BASE_IMAGE:-docker.io/library/ubuntu:24.04}"
NODES=("$SUBNET.11:9042" "$SUBNET.12:9042" "$SUBNET.13:9042")
DEADLINE_MS=3000

cleanup() {
    local code=$?
    if [ "$code" -ne 0 ]; then
        for i in 1 2 3; do
            echo "--- node$i (last lines)"
            podman logs --tail 25 "$PROJECT-node$i" 2>&1 | cut -c1-300 || true
        done
    fi
    podman rm -f -t 2 -v "$PROJECT"-{node1,node2,node3} >/dev/null 2>&1 || true
    podman volume rm -f "$PROJECT"-{data1,data2,data3} >/dev/null 2>&1 || true
    podman network rm -f "$PROJECT" >/dev/null 2>&1 || true
    [ -z "${scratch:-}" ] || rm -rf "$scratch"
    exit "$code"
}
trap cleanup EXIT

start_node() { # <n> [image]
    local n=$1 image=${2:-$BASE_IMAGE} others=() mount=()
    local data=(-v "$PROJECT-data$1:/var/lib/ferrosa")
    [ "${TMPFS:-0}" != 1 ] || data=(--tmpfs /var/lib/ferrosa)
    for o in 1 2 3; do [ "$o" = "$n" ] || others+=("$SUBNET.1$o:7000"); done
    [ $# -eq 2 ] || mount=(-v "$FERROSA:/usr/local/bin/ferrosa:ro")
    podman run -d --name "$PROJECT-node$n" --network "$PROJECT" --ip "$SUBNET.1$n" \
        "${data[@]}" "${mount[@]}" \
        -e FERROSA_DATA_DIR=/var/lib/ferrosa \
        -e FERROSA_AUTH_DISABLED=true \
        -e FERROSA_CQL_BIND=0.0.0.0:9042 \
        -e FERROSA_WEB_BIND=0.0.0.0:9090 \
        -e FERROSA_INTERNODE_BIND=0.0.0.0:7000 \
        -e FERROSA_INTERNODE_BROADCAST="$SUBNET.1$n:7000" \
        -e FERROSA_HOST_ID="$n$n$n$n$n$n$n$n-$n$n$n$n-$n$n$n$n-$n$n$n$n-$n$n$n$n$n$n$n$n$n$n$n$n" \
        -e FERROSA_SEED="$(IFS=,; echo "${others[*]}")" \
        -e FERROSA_CLUSTER_NAME="$PROJECT" \
        -e FERROSA_FLIGHT_ENABLED=false \
        "$image" ferrosa >/dev/null
}

probe() {
    podman run --rm --network "$PROJECT" -v "$PROBE:/probe:ro" "$BASE_IMAGE" /probe "$@"
}

ready() { # <n>: the node's own readiness endpoint answers 200
    podman exec "$PROJECT-node$1" bash -c \
        'exec 3<>/dev/tcp/127.0.0.1/9090 && printf "GET /readyz HTTP/1.0\r\n\r\n" >&3 &&
         head -1 <&3 | grep -q " 200"' 2>/dev/null
}

wait_ready() {
    local n
    for n in 1 2 3; do
        for attempt in $(seq 1 120); do
            ready "$n" && break
            [ "$attempt" -lt 120 ] || { echo "node$n not ready"; return 1; }
            sleep 1
        done
    done
}

wait_line() { # <pattern>: the stalled probe has printed it
    for _ in $(seq 1 120); do
        grep -q "$1" "$log" && return
        sleep 0.5
    done
    cat "$log"
    echo "the probe never printed $1"
    return 1
}

podman network create --subnet "$SUBNET.0/24" "$PROJECT" >/dev/null
for n in 1 2 3; do start_node "$n"; done
wait_ready

echo "== statements, batches and racing writers"
probe check "${NODES[@]}"

echo "== a write stalled past its deadline by two paused replicas"
scratch="$(mktemp -d)"
log="$scratch/stall.log"
mkfifo "$scratch/go"
exec 3<>"$scratch/go"
podman run -i --rm --network "$PROJECT" -v "$PROBE:/probe:ro" "$BASE_IMAGE" \
    /probe stall "$DEADLINE_MS" "${NODES[0]}" <"$scratch/go" >"$log" 2>&1 &
stall=$!
wait_line '^ready'
podman pause "$PROJECT-node2" "$PROJECT-node3" >/dev/null
echo go >&3
wait_line '^deadline '
deadline="$(sed -n 's/^deadline //p' "$log")"
while [ "$(date +%s%3N)" -le $((deadline + 1000)) ]; do sleep 0.2; done
podman unpause "$PROJECT-node2" "$PROJECT-node3" >/dev/null
echo "replicas resumed $(($(date +%s%3N) - deadline)) ms after the deadline"
wait "$stall"
cat "$log"
if grep -q '^reply: Applied' "$log"; then
    echo "a write delivered after its deadline was reported as applied"
    exit 1
fi
wait_ready
probe settle "${NODES[@]}"

if [ -n "${OLD_IMAGE:-}" ]; then
    echo "== node3 on an older build"
    podman rm -f -t 10 "$PROJECT-node3" >/dev/null
    podman volume rm -f "$PROJECT-data3" >/dev/null
    start_node 3 "$OLD_IMAGE"
    wait_ready
    probe refused "${NODES[0]}" "${NODES[1]}"
fi
echo "ok"

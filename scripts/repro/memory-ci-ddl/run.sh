#!/usr/bin/env bash
# Reproduce ferrosa-memory-private #287's CREATE TABLE failure on a shared
# Linux host (gpu-pc, 192.168.202.88): memory's CI cluster topology
# (compose.yml) plus concurrent DDL load (load.py), under one flock so two runs
# never share the box, inside a systemd-run scope with CPU and memory caps.
#
#   FERROSA_IMAGE=ghcr.io/ferrosadb/ferrosa-test-node:<sha> \
#     scripts/repro/memory-ci-ddl/run.sh <out-dir> [workers] [rounds]
#
# Leaves <out-dir>/load.json and node{1,2,3}.log, then tears the cluster down.
set -euo pipefail

out="${1:?usage: run.sh <out-dir> [workers] [rounds]}"
workers="${2:-24}"
rounds="${3:-6}"
here="$(cd "$(dirname "$0")" && pwd)"
project="ddlrepro"
: "${FERROSA_IMAGE:?set FERROSA_IMAGE}"
mkdir -p "$out"

exec 9>"$HOME/repro/.memory-ci-ddl.lock"
flock -n 9 || { echo "another memory-ci-ddl repro holds the lock" >&2; exit 1; }

export FERROSA_IMAGE
compose=(docker compose -p "$project" -f "$here/compose.yml")
# SAMPLE=1: once SAMPLE_AFTER seconds of load have built up the schema, take
# SAMPLE_COUNT gdb stack dumps of node1 into <out-dir>/stacks-N.txt. Every node
# applies every DDL, so node1's apply worker shows where a DDL's time goes.
if [ "${SAMPLE:-0}" = 1 ]; then
  compose+=(-f "$here/compose.profile.yml")
fi

teardown() {
  for n in node1 node2 node3; do
    "${compose[@]}" logs --no-color "$n" > "$out/$n.log" 2>&1 \
      || echo "could not capture $n logs" >&2
  done
  "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 \
    || echo "compose down failed; containers of project $project may remain" >&2
}
trap teardown EXIT

"${compose[@]}" up -d

ips=()
for n in node1 node2 node3; do
  id="$("${compose[@]}" ps -q "$n")"
  ips+=("$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$id")")
done
for ip in "${ips[@]}"; do
  for i in $(seq 1 90); do
    if curl -fsS "http://${ip}:9090/api/cluster/status" 2>/dev/null \
        | grep -Eq '"mode"[[:space:]]*:[[:space:]]*"cluster"'; then
      echo "${ip}: cluster mode after ${i}x2s"
      break
    fi
    [ "$i" -eq 90 ] && { echo "${ip} never reached cluster mode" >&2; exit 1; }
    sleep 2
  done
done
hosts="$(IFS=,; echo "${ips[*]}")"
echo "nodes: $hosts"

systemd-run --user --scope --quiet -p CPUQuota=200% -p MemoryMax=2G \
  python3 "$here/load.py" --hosts "$hosts" --workers "$workers" --rounds "$rounds" \
    --inserts "${INSERTS:-20}" --out "$out/load.json" &
load_pid=$!

if [ "${SAMPLE:-0}" = 1 ]; then
  sleep "${SAMPLE_AFTER:-60}"
  node1="$("${compose[@]}" ps -q node1)"
  for i in $(seq 1 "${SAMPLE_COUNT:-12}"); do
    docker exec "$node1" sh -c \
      'gdb -p "$(pgrep -x ferrosa)" -batch -ex "set pagination off" -ex "thread apply all bt 40"' \
      > "$out/stacks-$i.txt" 2>&1 \
      || echo "stack sample $i failed; see $out/stacks-$i.txt" >&2
    sleep 1
  done
fi

wait "$load_pid"

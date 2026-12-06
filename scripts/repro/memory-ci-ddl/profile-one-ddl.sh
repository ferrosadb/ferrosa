#!/usr/bin/env bash
# Profile single, uncontended DDL on memory's CI cluster topology (compose.yml)
# on a shared Linux host (gpu-pc), under the same flock as run.sh.
#
#   FERROSA_IMAGE=<image> scripts/repro/memory-ci-ddl/profile-one-ddl.sh <out-dir> [tables]
#
# 1. Builds <image> plus strace, starts the cluster with compose.trace.yml (raft
#    at debug, SYS_PTRACE).
# 2. Creates a keyspace, then <tables> CREATE TABLEs one at a time WITHOUT
#    strace: untraced.jsonl holds their wall times.
# 3. Attaches strace to every node's ferrosa (all threads) for <tables> more
#    CREATE TABLEs: traced.jsonl, strace-nodeN.txt (fsync family, pwrite, mkdir,
#    rename, with -tt -T and fd paths).
# 4. Leaves node{1,2,3}.log and tears the cluster down (volumes included).
set -euo pipefail

out="${1:?usage: profile-one-ddl.sh <out-dir> [tables]}"
tables="${2:-5}"
here="$(cd "$(dirname "$0")" && pwd)"
project="ddlprofile"
: "${FERROSA_IMAGE:?set FERROSA_IMAGE}"
mkdir -p "$out"

exec 9>"$HOME/repro/.memory-ci-ddl.lock"
flock -n 9 || { echo "another memory-ci-ddl repro holds the lock" >&2; exit 1; }

base_image="$FERROSA_IMAGE"
FERROSA_IMAGE="ferrosa-test-node-strace:$(printf '%s' "$base_image" | sha1sum | cut -c1-12)"
docker build -q -t "$FERROSA_IMAGE" - >/dev/null <<EOF
FROM $base_image
RUN apt-get update && apt-get install -y --no-install-recommends strace && rm -rf /var/lib/apt/lists/*
EOF
export FERROSA_IMAGE

compose=(docker compose -p "$project" -f "$here/compose.yml" -f "$here/compose.trace.yml")
nodes=(node1 node2 node3)

teardown() {
  for n in "${nodes[@]}"; do
    "${compose[@]}" logs --no-color "$n" > "$out/$n.log" 2>&1 \
      || echo "could not capture $n logs" >&2
  done
  "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 \
    || echo "compose down failed; containers of project $project may remain" >&2
}
trap teardown EXIT

"${compose[@]}" up -d

ips=()
for n in "${nodes[@]}"; do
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
host="${ips[0]}"
sleep 5

ddl() { python3 "$here/one_ddl.py" "$host" "$@"; }
ddl "CREATE KEYSPACE IF NOT EXISTS prof WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}" \
  > "$out/keyspace.jsonl"
sleep 2

table_stmt() { echo "CREATE TABLE IF NOT EXISTS prof.$1 (id uuid PRIMARY KEY, v text, n int)"; }
untraced=(); traced=()
for i in $(seq 1 "$tables"); do untraced+=("$(table_stmt "u$i")"); traced+=("$(table_stmt "t$i")"); done

for stmt in "${untraced[@]}"; do ddl "$stmt" >> "$out/untraced.jsonl"; sleep 1; done

for n in "${nodes[@]}"; do
  docker exec -d "$("${compose[@]}" ps -q "$n")" sh -c \
    'strace -f -tt -T -y -e trace=fsync,fdatasync,sync_file_range,syncfs,msync,pwrite64,pwritev,pwritev2,mkdir,mkdirat,rename,renameat,renameat2 -o /var/lib/ferrosa/strace.txt -p "$(pgrep -x ferrosa)"'
done
sleep 3

for stmt in "${traced[@]}"; do ddl "$stmt" >> "$out/traced.jsonl"; sleep 1; done
sleep 2

for n in "${nodes[@]}"; do
  id="$("${compose[@]}" ps -q "$n")"
  pid="$(docker exec "$id" pgrep -x strace)"
  docker exec "$id" kill -INT "$pid"
done
sleep 2
for n in "${nodes[@]}"; do
  docker cp "$("${compose[@]}" ps -q "$n"):/var/lib/ferrosa/strace.txt" "$out/strace-$n.txt"
done
echo "done: $out"

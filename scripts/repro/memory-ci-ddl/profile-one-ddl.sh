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
#
# DISK_LOAD_MB=N: while the DDLs run, a capped background `dd` writes N MB of
# buffered data to <out-dir>/disk-load.bin on the same disk (removed after),
# standing in for a sibling CI runner's build. memory's CI notes a coverage
# build on a sibling runner stretched DDL fsyncs to seconds.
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
FERROSA_IMAGE="ferrosa-test-node-strace-gdb:$(printf '%s' "$base_image" | sha1sum | cut -c1-12)"
docker build -q -t "$FERROSA_IMAGE" - >/dev/null <<EOF
FROM $base_image
RUN apt-get update && apt-get install -y --no-install-recommends strace gdb && rm -rf /var/lib/apt/lists/*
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

load_pid=""
if [ -n "${DISK_LOAD_MB:-}" ]; then
  systemd-run --user --scope --quiet -p CPUQuota=100% -p MemoryMax=4G \
    dd if=/dev/zero of="$out/disk-load.bin" bs=1M count="$DISK_LOAD_MB" status=none &
  load_pid=$!
  sleep 3
fi

if [ "${STACKS:-0}" = 1 ]; then
  # STACKS=1: a stack dump of every node while each untraced DDL is in flight,
  # STACKS_AFTER seconds after it starts. Shows which thread the DDL waits on.
  # gdb pauses each process while it dumps.
  i=0
  for stmt in "${untraced[@]}"; do
    i=$((i + 1))
    ddl "$stmt" >> "$out/untraced.jsonl" &
    pids=($!)
    sleep "${STACKS_AFTER:-0.3}"
    for n in "${nodes[@]}"; do
      docker exec "$("${compose[@]}" ps -q "$n")" sh -c \
        'gdb -p "$(pgrep -x ferrosa)" -batch -ex "set pagination off" -ex "thread apply all bt 30"' \
        > "$out/stacks-$i-$n.txt" 2>&1 &
      pids+=($!)
    done
    for p in "${pids[@]}"; do wait "$p" || echo "stack/DDL job $p failed (see $out)" >&2; done
    sleep 1
  done
else
  for stmt in "${untraced[@]}"; do ddl "$stmt" >> "$out/untraced.jsonl"; sleep 1; done
fi

for n in "${nodes[@]}"; do
  docker exec -d "$("${compose[@]}" ps -q "$n")" sh -c \
    'strace -f -tt -T -y -e trace=fsync,fdatasync,sync_file_range,syncfs,msync,pwrite64,pwritev,pwritev2,mkdir,mkdirat,rename,renameat,renameat2 -o /var/lib/ferrosa/strace.txt -p "$(pgrep -x ferrosa)"'
done
sleep 3

for stmt in "${traced[@]}"; do ddl "$stmt" >> "$out/traced.jsonl"; sleep 1; done
sleep 2

if [ -n "$load_pid" ]; then
  if kill -0 "$load_pid" 2>/dev/null; then
    kill "$load_pid"
  else
    echo "disk load finished before the DDLs did; raise DISK_LOAD_MB" >&2
  fi
  status=0; wait "$load_pid" || status=$?
  # 143 = our SIGTERM; 0 = it finished on its own. Anything else is a failed writer.
  [ "$status" -eq 0 ] || [ "$status" -eq 143 ] || echo "disk load writer exited $status" >&2
  rm -f "$out/disk-load.bin"
fi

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

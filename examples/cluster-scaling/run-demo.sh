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

# run-demo.sh — Orchestrate the cluster scaling demo: standalone → pair → Raft
# Runs CQL scripts at each phase, asserts row counts, and verifies background
# writes survive topology transitions.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

HOST="${FERROSA_HOST:-127.0.0.1}"
PORT="${FERROSA_PORT:-9042}"

# ── Compose file shortcuts ──────────────────────────────────────────────────
BASE="-f docker-compose.yml"
PAIR="$BASE -f docker-compose.pair.yml"
CLUSTER="$PAIR -f docker-compose.cluster.yml"

# ── Counters ────────────────────────────────────────────────────────────────
pass=0
fail=0
bg_writer_pid=""

# ── Cleanup ─────────────────────────────────────────────────────────────────
cleanup() {
  echo ""
  echo "Cleaning up..."
  if [ -n "$bg_writer_pid" ] && kill -0 "$bg_writer_pid" 2>/dev/null; then
    kill "$bg_writer_pid" 2>/dev/null || true
    wait "$bg_writer_pid" 2>/dev/null || true
  fi
  docker compose $CLUSTER down -v 2>/dev/null || docker compose down -v 2>/dev/null || true
}
trap cleanup EXIT

# ── Helpers ─────────────────────────────────────────────────────────────────

wait_cql() {
  local port=$1
  local elapsed=0
  local timeout=120
  echo "  Waiting for CQL on $HOST:$port (up to ${timeout}s)..."
  while ! cqlsh "$HOST" "$port" -e "SELECT cluster_name FROM system.local;" >/dev/null 2>&1; do
    sleep 2
    elapsed=$((elapsed + 2))
    if [ "$elapsed" -ge "$timeout" ]; then
      echo "  TIMEOUT: CQL not available on port $port after ${timeout}s"
      docker compose $CLUSTER logs --tail=20 2>/dev/null || true
      exit 1
    fi
  done
  echo "  CQL ready on port $port (${elapsed}s)"
}

wait_writes_ready() {
  local port=${1:-$PORT}
  local elapsed=0
  local timeout=60
  echo "  Waiting for write path to stabilize on port $port..."
  while ! cqlsh "$HOST" "$port" -e "INSERT INTO app.events (tenant_id, event_date, event_id, event_type, payload) VALUES ('_probe', '1970-01-01', 0, 'probe', 'test');" >/dev/null 2>&1; do
    sleep 2
    elapsed=$((elapsed + 2))
    if [ "$elapsed" -ge "$timeout" ]; then
      echo "  TIMEOUT: write path not ready after ${timeout}s"
      exit 1
    fi
  done
  # Clean up probe row
  cqlsh "$HOST" "$port" -e "DELETE FROM app.events WHERE tenant_id = '_probe' AND event_date = '1970-01-01';" >/dev/null 2>&1 || true
  echo "  Write path ready (${elapsed}s)"
}

# A listening CQL port does not imply that a seed handshake succeeded.
wait_topology() {
  local port=$1 expected=$2 status="" deadline=$((SECONDS + 120))
  while (( SECONDS < deadline )); do
    if status=$(curl -fsS --max-time 3 "http://$HOST:$port/api/cluster/status" 2>&1); then
      case "$expected" in
        cluster)
          if grep -Fq '"mode":"cluster"' <<< "$status" &&
             grep -Fq '"ddl_path":"cluster"' <<< "$status"; then return 0; fi ;;
        primary|secondary)
          if grep -Fq "\"role\":\"$expected\"" <<< "$status"; then return 0; fi ;;
      esac
    fi
    sleep 1
  done
  echo "FAIL: expected $expected on $port. Last status: $status" >&2
  return 1
}

wait_pre_transition_events() {
  local port=$1 result
  for _ in {1..60}; do
    if result=$(cqlsh "$HOST" "$port" -e "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'acme' AND event_date = '2026-03-18';" 2>&1) &&
       grep -Eq '^[[:space:]]*8[[:space:]]*$' <<< "$result"; then
      return 0
    fi
    sleep 1
  done
  echo "FAIL: node on $port never served the eight pre-transition events. Last response: $result" >&2
  return 1
}

run_cql() {
  local file=$1
  local port=${2:-$PORT}
  echo "  Running $file on port $port..."
  if cqlsh "$HOST" "$port" -f "$file" 2>&1; then
    echo "  PASS: $file"
    pass=$((pass + 1))
  else
    echo "  FAIL: $file"
    fail=$((fail + 1))
  fi
}

assert_count() {
  local label=$1 query=$2 expected=$3 port=${4:-$PORT}
  local result
  result=$(cqlsh "$HOST" "$port" -e "$query" 2>/dev/null | awk '/^[[:space:]]+[0-9]+/{print $1; exit}')
  if [ "${result:-}" = "$expected" ]; then
    echo "  ASSERT PASS: $label = $expected"
    pass=$((pass + 1))
  else
    echo "  ASSERT FAIL: $label expected=$expected actual=${result:-null}"
    fail=$((fail + 1))
  fi
}

start_bg_writes() {
  (
    local i=0
    while true; do
      cqlsh "$HOST" "$PORT" -e \
        "INSERT INTO app.events (tenant_id, event_date, event_id, event_type, payload) VALUES ('bg_writer', '2026-03-18', $((10000 + i)), 'heartbeat', '{\"seq\":$i}');" \
        >/dev/null 2>&1 || true
      i=$((i + 1))
      sleep 1
    done
  ) &
  bg_writer_pid=$!
  echo "  Background writer started (pid=$bg_writer_pid)"
}

stop_bg_writes() {
  if [ -n "$bg_writer_pid" ] && kill -0 "$bg_writer_pid" 2>/dev/null; then
    kill "$bg_writer_pid" 2>/dev/null || true
    wait "$bg_writer_pid" 2>/dev/null || true
    echo "  Background writer stopped (pid=$bg_writer_pid)"
    bg_writer_pid=""
  fi
}

# ════════════════════════════════════════════════════════════════════════════
echo "╔══════════════════════════════════════════╗"
echo "║  Ferrosa Cluster Scaling Demo            ║"
echo "╚══════════════════════════════════════════╝"
echo ""

# ── Act 1: Standalone / Development ─────────────────────────────────────────
echo "╔══════════════════════════════════════════╗"
echo "║  Act 1: Standalone / Development         ║"
echo "╚══════════════════════════════════════════╝"
echo ""

# CI already built the exact revision under test.
if [[ -n "${FERROSA_EXAMPLE_IMAGE:-}" ]]; then
  : "${COMPOSE_PROJECT_NAME:?set a unique Compose project for prebuilt nodes}"
  for node in node1 node2 node3; do
    docker tag "$FERROSA_EXAMPLE_IMAGE" "$COMPOSE_PROJECT_NAME-$node:latest"
  done
else
  docker compose build node1
fi

echo "Starting standalone node1..."
docker compose up -d

wait_cql 9042

run_cql 01-standalone-schema.cql
run_cql 02-standalone-writes.cql

assert_count "acme (standalone)" \
  "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'acme' AND event_date = '2026-03-18';" \
  5
assert_count "globex (standalone)" \
  "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'globex' AND event_date = '2026-03-18';" \
  5

echo ""
echo "Starting background writes before adding node2..."
start_bg_writes
echo ""

# ── Act 2: Pair Mode / Low-Volume Production ────────────────────────────────
echo "╔══════════════════════════════════════════╗"
echo "║  Act 2: Pair Mode / Low-Volume Production║"
echo "╚══════════════════════════════════════════╝"
echo ""

echo "Adding node2 in pair mode..."
docker compose $PAIR up -d

wait_topology 9090 primary
wait_topology 9091 secondary
wait_cql 9043
wait_writes_ready

run_cql 03-pair-writes.cql
run_cql 04-pair-ddl.cql

assert_count "acme (pair)" \
  "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'acme' AND event_date = '2026-03-18';" \
  8
assert_count "globex (pair)" \
  "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'globex' AND event_date = '2026-03-18';" \
  7

echo ""

# ── Act 3: Raft Cluster / Full Production ────────────────────────────────────
echo "╔══════════════════════════════════════════╗"
echo "║  Act 3: Raft Cluster / Full Production   ║"
echo "╚══════════════════════════════════════════╝"
echo ""

# Wait for the standby to receive the pair writes before changing the ring.
wait_pre_transition_events 9043
echo "Adding node3 in Raft cluster mode..."
docker compose $CLUSTER up -d

for port in 9090 9091 9092; do
  wait_topology "$port" cluster
done
wait_cql 9044
wait_writes_ready

# Verify the original partition through each coordinator after the transition.
for port in 9042 9043 9044; do
  wait_pre_transition_events "$port"
done

run_cql 05-cluster-writes.cql
run_cql 06-cluster-ddl.cql

for port in 9042 9043 9044; do
  assert_count "acme (cluster $port)" \
    "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'acme' AND event_date = '2026-03-18';" 10 "$port"
  assert_count "initech (cluster $port)" \
    "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'initech' AND event_date = '2026-03-18';" 3 "$port"
done

echo ""

# ── Stop background writes ──────────────────────────────────────────────────
stop_bg_writes
echo ""

# ── Final Verification ──────────────────────────────────────────────────────
echo "╔══════════════════════════════════════════╗"
echo "║  Final Verification                      ║"
echo "╚══════════════════════════════════════════╝"
echo ""

run_cql 07-verify.cql
if [[ -n "${FERROSA_EXAMPLE_IMAGE:-}" ]]; then
  run_cql ../cluster-setup/setup.cql
fi

# Confirm background writes survived topology transitions
bg_count=$(cqlsh "$HOST" "$PORT" -e \
  "SELECT COUNT(*) FROM app.events WHERE tenant_id = 'bg_writer' AND event_date = '2026-03-18';" \
  2>/dev/null | awk '/^[[:space:]]+[0-9]+[[:space:]]*$/ {print $1}')

if [ "${bg_count:-0}" -gt 0 ]; then
  echo "  ASSERT PASS: bg_writer count = ${bg_count} (>0, writes survived transitions)"
  pass=$((pass + 1))
else
  echo "  ASSERT FAIL: bg_writer count = ${bg_count:-0} (expected >0)"
  fail=$((fail + 1))
fi

echo ""

# ── Summary ─────────────────────────────────────────────────────────────────
echo "╔══════════════════════════════════════════╗"
echo "║  Summary                                 ║"
echo "╚══════════════════════════════════════════╝"
echo ""
echo "  Passed: $pass"
echo "  Failed: $fail"
echo ""

if [ "$fail" -gt 0 ]; then
  echo "  RESULT: FAIL"
  exit 1
else
  echo "  RESULT: PASS"
  exit 0
fi

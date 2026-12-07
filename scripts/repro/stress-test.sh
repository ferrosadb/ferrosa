#!/usr/bin/env bash
# Run one test from a prebuilt test binary many times under CPU contention, to
# find the race behind an intermittent failure (never to make it pass). Each run
# is its own process; failures keep their full output.
#
#   scripts/repro/stress-test.sh <test-binary> <exact-test-name> <out-dir> [runs] [parallel] [cpu-quota]
#
# Defaults: 200 runs, 4 at a time, inside one systemd-run scope capped at 200%
# CPU (a 2-vCPU CI runner), under a flock so two stress runs never share a box.
# Leaves <out-dir>/summary.txt (pass/fail per run, seconds) and
# <out-dir>/fail-<n>.log for every failed run.
set -euo pipefail

bin="${1:?usage: stress-test.sh <test-binary> <exact-test-name> <out-dir> [runs] [parallel] [cpu-quota]}"
name="${2:?exact test name}"
out="${3:?out dir}"
runs="${4:-200}"
parallel="${5:-4}"
quota="${6:-200%}"
mkdir -p "$out"
[ -x "$bin" ] || { echo "not an executable test binary: $bin" >&2; exit 1; }

exec 9>"$HOME/repro/.stress-test.lock"
flock -n 9 || { echo "another stress run holds the lock" >&2; exit 1; }

one() {
  local n="$1" started status=0
  started=$(date +%s.%N)
  timeout 300 "$bin" --exact "$name" --test-threads 1 > "$out/run-$n.log" 2>&1 || status=$?
  local secs; secs=$(echo "$(date +%s.%N) - $started" | bc)
  if [ "$status" -eq 0 ]; then
    echo "$n pass $secs" >> "$out/summary.txt"
    rm -f "$out/run-$n.log"
  else
    echo "$n FAIL($status) $secs" >> "$out/summary.txt"
    mv "$out/run-$n.log" "$out/fail-$n.log"
  fi
}
export -f one
export bin name out

: > "$out/summary.txt"
seq 1 "$runs" | systemd-run --user --scope --quiet -p CPUQuota="$quota" -p MemoryMax=8G \
  xargs -P "$parallel" -I{} bash -c 'one {}'

# grep -c prints 0 and exits 1 when nothing matches; the count is what matters.
passed=$(grep -c ' pass ' "$out/summary.txt" || true)
failed=$(grep -c ' FAIL' "$out/summary.txt" || true)
echo "runs=$runs passed=$passed failed=$failed" | tee -a "$out/summary.txt"

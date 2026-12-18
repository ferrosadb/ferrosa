#!/bin/bash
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

# Tests for scripts/ci/guard-serde-json-features.sh and scripts/ci/guard-arrow-free.sh
# (T-025: ci_serde_json_feature_guard, ci_arrow_free_guard). Each case builds a
# throwaway one-crate workspace and runs the real guard against real `cargo tree`,
# so a guard that silently reads nothing fails here. Needs the crates in the local
# cargo registry and git checkouts (offline); CI has them after `cargo fetch`.
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SJ="$ROOT/scripts/ci/guard-serde-json-features.sh"
AF="$ROOT/scripts/ci/guard-arrow-free.sh"
export CARGO_NET_OFFLINE=true
fail=0
# The version the workspace lockfile pins: offline resolution can only pick what
# `cargo fetch` downloaded, so a hardcoded version breaks on every serde_json bump.
SJV=$(awk '/^name = "serde_json"$/{getline; gsub(/"/,"",$3); print $3; exit}' "$ROOT/Cargo.lock")
if [ -z "$SJV" ]; then echo "FAIL could not read the serde_json version from Cargo.lock"; exit 1; fi

# ws <deps-toml> -> prints a temp workspace dir with crate `victim`
ws() {
  local d; d=$(mktemp -d)
  mkdir -p "$d/src"
  : > "$d/src/lib.rs"
  printf '[package]\nname = "victim"\nversion = "0.0.0"\nedition = "2021"\n[dependencies]\n%s\n' "$1" > "$d/Cargo.toml"
  # Reuse the real lockfile so offline resolution picks already-downloaded versions.
  cp "$ROOT/Cargo.lock" "$d/Cargo.lock"
  echo "$d"
}
expect() { # name want-exit guard-and-args... (GUARD_MANIFEST_PATH from $MP)
  local name=$1 want=$2; shift 2
  local out rc
  out=$(GUARD_MANIFEST_PATH="$MP" "$@" 2>&1); rc=$?
  if [ "$rc" = "$want" ]; then echo "ok   $name"; else echo "FAIL $name: exit $rc, want $want"; echo "$out" | tail -4 | sed 's/^/     /'; fail=1; fi
}

D=$(ws "serde_json = \"=$SJV\""); MP="$D/Cargo.toml"
expect "serde_json default features pass" 0 bash "$SJ"
rm -rf "$D"
D=$(ws "serde_json = { version = \"=$SJV\", features = [\"arbitrary_precision\"] }"); MP="$D/Cargo.toml"
expect "arbitrary_precision is refused" 1 bash "$SJ"
rm -rf "$D"
D=$(ws "serde_json = { version = \"=$SJV\", features = [\"preserve_order\"] }"); MP="$D/Cargo.toml"
expect "preserve_order is refused" 1 bash "$SJ"
rm -rf "$D"
D=$(ws "serde_json = { version = \"=$SJV\", features = [\"unbounded_depth\"] }"); MP="$D/Cargo.toml"
expect "unbounded_depth is refused" 1 bash "$SJ"
rm -rf "$D"
D=$(ws ''); MP="$D/Cargo.toml"
expect "no serde_json in the graph is an input error, not a pass" 2 bash "$SJ"
expect "arrow guard: no args is a usage error" 2 bash "$AF"
expect "arrow guard: unknown crate is an input error" 2 bash "$AF" nonexistent
expect "arrow guard: arrow-free crate passes" 0 bash "$AF" victim
rm -rf "$D"
# The workspace takes arrow from the chrono-free fork ([patch.crates-io] in the
# root manifest), so that git checkout, not a registry copy, is what an offline
# runner holds. Seed the same source the workspace pins.
ARROW_SEED=$(grep -E '^arrow-array = \{ git = ' "$ROOT/Cargo.toml")
if [ -z "$ARROW_SEED" ]; then
  echo "FAIL arrow guard seed: no arrow-array [patch] entry in $ROOT/Cargo.toml"
  exit 1
fi
D=$(ws "$ARROW_SEED"); MP="$D/Cargo.toml"
expect "arrow guard: seeded arrow-array is refused" 1 bash "$AF" victim
rm -rf "$D"
exit $fail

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

# Two matched comparisons, ABBA order, on ONE runner and one Rust toolchain.
set -euo pipefail
base_sha=${1:?usage: run-criterion-ab.sh BASE_SHA}
[[ "$base_sha" =~ ^[0-9a-f]{40}$ ]] || { echo "base must be a full commit SHA" >&2; exit 2; }
repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
artifact_root="$repo_root/criterion-results"
mkdir -p "$artifact_root"
report_root=$(mktemp -d "$artifact_root/run-XXXXXXXX")
printf '%s\n' "$report_root" > "$artifact_root/latest-run"
# Never reuse Criterion measurements from a prior invocation/cache.
export CRITERION_HOME="$report_root/raw"
base_tree=$(mktemp -d)
cleanup() {
  git worktree remove --force "$base_tree" >/dev/null 2>&1 || true
  rmdir "$base_tree" 2>/dev/null || true
}
trap cleanup EXIT INT TERM
git worktree add --detach "$base_tree" "$base_sha"
# Identical harness and dependencies against both source revisions. Baseline
# overlays only benchmark tooling, never implementation or production features.
mkdir -p "$base_tree/ferrosa-common/benches"
cp ferrosa-common/benches/task_pool.rs "$base_tree/ferrosa-common/benches/task_pool.rs"
cp Cargo.lock "$base_tree/Cargo.lock"
python3 - "$base_tree" <<'PY'
from pathlib import Path
import sys
p = Path(sys.argv[1]) / 'ferrosa-common/Cargo.toml'
s = p.read_text()
if 'criterion =' not in s:
    s = s.replace('[dev-dependencies]\n', '[dev-dependencies]\ncriterion = { version = "0.5", features = ["html_reports"] }\nallocation-counter = "0.8.1"\n', 1)
if 'sync-probe =' not in s:
    s = s.replace('[features]\n', '[features]\nsync-probe = []\n', 1)
if 'name = "task_pool"' not in s:
    s += '\n[[bench]]\nname = "task_pool"\nharness = false\n'
p.write_text(s)
PY
# Save exact measured source, including uncommitted harness/implementation.
python3 - "$report_root" <<'PY_SOURCE'
import hashlib, json, subprocess, sys
from pathlib import Path
root = Path(sys.argv[1])
(root/'candidate.patch').write_bytes(subprocess.check_output(['git','diff','--binary','HEAD']))
paths = subprocess.check_output(['git','ls-files','--modified','--others','--exclude-standard','-z'], text=True).split('\0')
manifest = {}
for name in paths:
    p = Path(name)
    if not name or name.startswith(('criterion-results/', 'target/')) or not p.is_file():
        continue
    if p.suffix not in {'.rs','.toml','.lock','.py','.sh','.yml','.md'}:
        continue
    content = p.read_bytes()
    manifest[name] = hashlib.sha256(content).hexdigest()
    dest = root/'measured-source'/name
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(content)
(root/'source-manifest.json').write_text(json.dumps(manifest, sort_keys=True, indent=2))
PY_SOURCE
# Capture each executable before building the other revision: Cargo may reuse
# an output filename, and running Cargo in the timed sequence can rebuild it.
python3 - "$base_tree" "$repo_root" "$report_root" <<'PY_BUILD'
import json, shutil, subprocess, sys
from pathlib import Path
out = Path(sys.argv[3])/'bin'
out.mkdir(exist_ok=True)
for label, tree in [('base',sys.argv[1]),('head',sys.argv[2])]:
    # Both worktrees can inherit one CARGO_TARGET_DIR. Cargo may then
    # report the second crate as fresh and benchmark the first binary twice.
    # Keep both build trees under the disposable checkout, outside artifacts.
    target = Path(sys.argv[1]) / 'target' / label
    run = subprocess.run(['cargo','bench','--target-dir',str(target),
        '-p','ferrosa-common','--bench','task_pool',
        '--no-run','--message-format=json'], cwd=tree, capture_output=True, text=True)
    (out.parent/(label+'-build.jsonl')).write_text(run.stdout)
    (out.parent/(label+'-build.stderr')).write_text(run.stderr)
    if run.returncode:
        print(run.stderr, file=sys.stderr)
        raise SystemExit(run.returncode)
    binaries = []
    for line in run.stdout.splitlines():
        try: item = json.loads(line)
        except ValueError: continue
        if item.get('reason') == 'compiler-artifact' and item.get('target',{}).get('name') == 'task_pool' and item.get('executable'):
            binaries.append(item['executable'])
    if len(binaries) != 1:
        raise SystemExit(f'expected one {label} executable, got {binaries}')
    shutil.copy2(binaries[0], out/(label+'-bench'))
PY_BUILD
python3 - "$report_root/environment.json" "$base_sha" <<'PY'
import json, os, platform, subprocess, sys
from pathlib import Path
Path(sys.argv[1]).write_text(json.dumps({
    'base_sha': sys.argv[2], 'candidate_sha': subprocess.check_output(['git','rev-parse','HEAD'], text=True).strip(),
    'candidate_dirty': bool(subprocess.check_output(['git','status','--porcelain'], text=True)),
    'rustc': subprocess.check_output(['rustc','-vV'], text=True),
    'platform': platform.platform(), 'cpu_count': os.cpu_count(),
    'cpuinfo': Path('/proc/cpuinfo').read_text() if Path('/proc/cpuinfo').exists() else platform.processor(),
    'allocator': 'System with allocation-counter, calling-thread accounting',
    'method': 'ABBA, same runner; 5% initial policy, both comparisons must reject; hosted-runner interference remains possible'
}, indent=2))
PY
run_bench() {
  local tree=$1 label=$2 binary
  shift 2
  binary="$report_root/bin/${label%-*}-bench"
  (cd "$tree" && FERROSA_BENCH_ALLOCATIONS="$report_root/$label-allocations.json" \
    "$binary" --bench "$@")
}
run_bench "$base_tree" base-0 --save-baseline ci-base-0
run_bench "$repo_root" head-0 --baseline ci-base-0
cp -R "$CRITERION_HOME" "$report_root/pair-0"
run_bench "$repo_root" head-1 --save-baseline ci-head-1
run_bench "$base_tree" base-1 --baseline ci-head-1
cp -R "$CRITERION_HOME" "$report_root/pair-1"
set +e
python3 scripts/criterion-gate.py "$report_root/pair-0" > "$report_root/verdict-0.json"
first=$?
python3 scripts/criterion-gate.py "$report_root/pair-1" --invert > "$report_root/verdict-1.json"
second=$?
set -e
cat "$report_root/verdict-0.json" "$report_root/verdict-1.json"
if (( first > 1 || second > 1 )); then exit 2; fi
# Reject only a benchmark that regresses in BOTH pairs; two different noisy
# benchmarks in separate pairs are not a reproduced slowdown.
python3 scripts/criterion-gate.py --combine "$report_root/verdict-0.json" "$report_root/verdict-1.json"

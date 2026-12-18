#!/usr/bin/env python3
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

"""Which PR test shard builds and runs each test binary.

ci.yml's three `Tests (shard N/3)` jobs used to compile the whole PR selection
each and run a third of its tests, so every test binary was built three times.
Now the shards are partitioned by test BINARY: each shard compiles and runs only
its own binaries, so each binary is built once per run and nothing is shipped
between jobs. scripts/ci/test-shards.json holds the assignment; this script
reads, checks and regenerates it.

  targets <N>                  the cargo target flags shard N builds, one per line
  owner <test-target>          the shard that builds one integration-test target
  check [--metadata m.json]    fail unless the plan assigns every test target once
  plan --metadata m.json --junit a.xml... [--timings t.html...] --out plan.json
                               regenerate the assignment from measured times

Every shard selects with `--workspace --all-features` plus target flags
(`--lib --bins`, `--test NAME`). Cargo resolves features over the whole
workspace for that selection, so every unit is built exactly as the full build
builds it. A `-p` subset resolves features over the subset only and builds
different artifacts (measured with `cargo test --unit-graph`: 44 units of
`-p ferrosa-cql --test fts_live_cluster` differ from the full build). So the
plan partitions targets, never packages.

Units of assignment:
  * the unit tests: every lib and bin unit-test binary, selected by
    `--lib --bins` (one cargo flag set selects them all, so they ride together);
  * an integration-test target NAME: `--test NAME` selects that name in every
    package, so targets sharing a name ride together;
  * every integration test of a package with a bin target: cargo builds the
    package's bins for its integration tests, so splitting them would build
    the bin twice.
"""

from __future__ import annotations

import argparse
import html
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
# FERROSA_TEST_SHARDS_PLAN points pr-test-suite.sh at another plan, so a local
# smoke can build a few small binaries instead of a whole shard.
PLAN = Path(os.environ.get("FERROSA_TEST_SHARDS_PLAN") or REPO_ROOT / "scripts" / "ci" / "test-shards.json")
UNIT = "<unit tests>"
# ci.yml saves the shared dependency cache from shard 1 only.
UNIT_TESTS_SHARD = 1
# Unmeasured binaries are weighed by these until a run's --timings replaces them.
DEFAULT_COMPILE_S = {"unit": 30.0, "test": 10.0}


def fail(message: str) -> None:
    raise SystemExit(f"plan-test-shards: {message}")


def load_plan(path: Path = PLAN) -> dict:
    plan = json.loads(path.read_text(encoding="utf-8"))
    for key in ("shards", "exclude", "unit_tests_shard", "tests"):
        if key not in plan:
            fail(f"{path}: missing `{key}`")
    return plan


def cargo_metadata() -> dict:
    out = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
        cwd=REPO_ROOT, check=True, capture_output=True, text=True,
    )
    return json.loads(out.stdout)


def inventory(metadata: dict, exclude: list[str]) -> tuple[dict[str, set[str]], set[str], int]:
    """(test-target name -> packages that have it, packages with a bin target,
    number of lib and bin unit-test binaries)."""
    members = set(metadata["workspace_members"])
    tests: dict[str, set[str]] = defaultdict(set)
    with_bins: set[str] = set()
    unit_binaries = 0
    for package in metadata["packages"]:
        if package["id"] not in members or package["name"] in exclude:
            continue
        for target in package["targets"]:
            kinds = target["kind"]
            if "bin" in kinds:
                with_bins.add(package["name"])
            if target.get("test") and set(kinds) & {"lib", "rlib", "proc-macro", "bin"}:
                unit_binaries += 1
            if kinds == ["test"]:
                tests[target["name"]].add(package["name"])
            elif target.get("test") and not set(kinds) & {"lib", "rlib", "proc-macro", "bin"}:
                # An example or bench with `test = true` is in `--tests` but in
                # neither `--lib --bins` nor any `--test NAME`.
                fail(f"{package['name']}: {kinds} target {target['name']} has test = true; "
                     "no shard selects it -- teach this script its flag")
    return tests, with_bins, unit_binaries


def groups(tests: dict[str, set[str]], with_bins: set[str]) -> list[set[str]]:
    """Target names that must share a shard (same package with bins)."""
    by_package: dict[str, set[str]] = defaultdict(set)
    for name, packages in tests.items():
        for package in packages & with_bins:
            by_package[package].add(name)
    merged: list[set[str]] = []
    for names in by_package.values():
        touching = [g for g in merged if g & names]
        for g in touching:
            merged.remove(g)
            names |= g
        merged.append(names)
    return merged


def check(plan: dict, metadata: dict) -> list[str]:
    problems = []
    tests, with_bins, _ = inventory(metadata, plan["exclude"])
    assigned = plan["tests"]
    shards = range(1, plan["shards"] + 1)
    missing = sorted(set(tests) - set(assigned))
    extra = sorted(set(assigned) - set(tests))
    if missing:
        problems.append(f"test targets assigned to no shard (run `plan` to regenerate): {missing}")
    if extra:
        problems.append(f"plan assigns test targets that do not exist: {extra}")
    bad = {n: s for n, s in assigned.items() if s not in shards}
    if bad:
        problems.append(f"shard numbers outside 1..{plan['shards']}: {bad}")
    if plan["unit_tests_shard"] != UNIT_TESTS_SHARD:
        problems.append(f"the unit tests must build in shard {UNIT_TESTS_SHARD}, which saves the shared cache")
    for group in groups(tests, with_bins):
        owners = {assigned.get(n) for n in group if n in assigned}
        if len(owners) > 1:
            problems.append(f"targets of a package with a bin are split across shards {sorted(owners)}: "
                            f"{sorted(group)} (each shard would build the bin)")
    for shard in shards:
        if not shard_targets(plan, shard):
            problems.append(f"shard {shard} builds nothing")
    return problems


def shard_targets(plan: dict, shard: int) -> list[str]:
    flags = ["--lib", "--bins"] if plan["unit_tests_shard"] == shard else []
    for name in sorted(n for n, s in plan["tests"].items() if s == shard):
        flags += ["--test", name]
    return flags


# ── regenerate ────────────────────────────────────────────────────────────


def junit_seconds(paths: list[Path]) -> dict[str, float]:
    """binary id -> summed test seconds."""
    seconds: Counter = Counter()
    for path in paths:
        for case in ET.parse(path).getroot().iter("testcase"):
            seconds[case.get("classname")] += float(case.get("time") or 0)
    return seconds


UNIT_DATA = re.compile(r"const UNIT_DATA = (\[.*?\]);", re.S)


def compile_seconds(paths: list[Path]) -> dict[tuple[str, str], float]:
    """(package, target description) -> compile seconds, from cargo --timings HTML."""
    found: dict[tuple[str, str], float] = {}
    for path in paths:
        match = UNIT_DATA.search(path.read_text(encoding="utf-8"))
        if not match:
            fail(f"{path}: no UNIT_DATA in the cargo timing report; the format changed")
        for unit in json.loads(html.unescape(match.group(1))):
            found[(unit["name"], unit["target"].strip())] = float(unit["duration"])
    return found


def is_unit_test(desc: str) -> bool:
    """A lib or bin unit-test unit in cargo's timing report: `(test)` for a
    lib, `NAME "bin" (test)` for a bin (cargo 1.98; checked on a real report)."""
    return desc == "(test)" or (desc.endswith('"bin" (test)'))


def integration_test(name: str) -> str:
    """The timing report's description of an integration-test target."""
    return f'{name} "test" (test)'


def weights(tests, unit_binaries, run_s, compile_s, threads) -> dict[str, float]:
    """Estimated shard seconds per assignment unit: compile + run / threads."""
    unit_run = sum(t for b, t in run_s.items() if "::" not in b or "::bin/" in b)
    unit_compile = [t for (_, desc), t in compile_s.items() if is_unit_test(desc)]
    out = {UNIT: unit_run / threads + (sum(unit_compile) if unit_compile
                                       else DEFAULT_COMPILE_S["unit"] * unit_binaries)}
    for name, packages in tests.items():
        run = sum(run_s.get(f"{p}::{name}", 0.0) for p in packages)
        built = [compile_s[(p, integration_test(name))] for p in packages if (p, integration_test(name)) in compile_s]
        out[name] = run / threads + (sum(built) if built else DEFAULT_COMPILE_S["test"] * len(packages))
    return out


def plan(metadata, junit_paths, timing_paths, shards, threads, exclude) -> dict:
    tests, with_bins, unit_binaries = inventory(metadata, exclude)
    weight = weights(tests, unit_binaries, junit_seconds(junit_paths), compile_seconds(timing_paths), threads)
    units = groups(tests, with_bins)
    grouped = set().union(set(), *units)
    units += [{n} for n in tests if n not in grouped]
    # The unit tests go to shard 1: they compile every package's dependencies
    # and dev-dependencies, so shard 1 is the one that saves the shared cache.
    load = {s: 0.0 for s in range(1, shards + 1)}
    load[UNIT_TESTS_SHARD] = weight[UNIT]
    assignment: dict[str, int] = {}
    # Longest processing time first: heaviest unit to the lightest shard.
    for unit in sorted(units, key=lambda u: (-sum(weight[n] for n in u), sorted(u))):
        shard = min(load, key=lambda s: (load[s], s))
        load[shard] += sum(weight[n] for n in unit)
        for name in unit:
            assignment[name] = shard
    return {
        "_comment": "Generated by scripts/ci/plan-test-shards.py plan; checked by `check`. Do not hand-balance.",
        "shards": shards,
        "threads": threads,
        "exclude": exclude,
        "measured": {
            "junit": [p.name for p in junit_paths],
            "timings": [p.name for p in timing_paths],
            "compile_estimate_seconds_when_unmeasured": DEFAULT_COMPILE_S,
        },
        "estimated_load_seconds": {str(s): round(v) for s, v in load.items()},
        "unit_tests_shard": UNIT_TESTS_SHARD,
        "tests": dict(sorted(assignment.items())),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    targets = sub.add_parser("targets")
    targets.add_argument("shard", type=int)
    owner = sub.add_parser("owner")
    owner.add_argument("target")
    chk = sub.add_parser("check")
    chk.add_argument("--metadata", type=Path)
    gen = sub.add_parser("plan")
    gen.add_argument("--metadata", type=Path, required=True)
    gen.add_argument("--junit", type=Path, nargs="+", required=True)
    gen.add_argument("--timings", type=Path, nargs="*", default=[])
    gen.add_argument("--out", type=Path, default=PLAN)
    args = parser.parse_args()

    if args.command == "plan":
        current = load_plan()
        metadata = json.loads(args.metadata.read_text(encoding="utf-8"))
        new = plan(metadata, args.junit, args.timings, current["shards"], current["threads"], current["exclude"])
        problems = check(new, metadata)
        if problems:
            fail("; ".join(problems))
        args.out.write_text(json.dumps(new, indent=2) + "\n", encoding="utf-8")
        print(f"wrote {args.out}: estimated load {new['estimated_load_seconds']}")
        return 0

    current = load_plan()
    if args.command == "targets":
        if not 1 <= args.shard <= current["shards"]:
            fail(f"shard {args.shard} is outside 1..{current['shards']}")
        flags = shard_targets(current, args.shard)
        if not flags:
            fail(f"shard {args.shard} builds nothing")
        print("\n".join(flags))
        return 0
    if args.command == "owner":
        if args.target not in current["tests"]:
            fail(f"no test target named {args.target} in the plan")
        print(current["tests"][args.target])
        return 0
    metadata = json.loads(args.metadata.read_text(encoding="utf-8")) if args.metadata else cargo_metadata()
    problems = check(current, metadata)
    for line in problems:
        print(f"::error::{line}")
    if not problems:
        print(f"every test target is built by exactly one of {current['shards']} shards")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

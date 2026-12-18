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

"""Fail unless the PR test shards ran the whole selection, each test once.

Each shard job going green says its part passed. It does not say the parts
are the whole: a shard whose filter drifted, a partition that dropped a binary,
or a shard that ran nothing would all still be green. This compares the
JUnit reports of the shard runs with the shards' `cargo nextest list` output,
and fails on any test that ran in no shard, ran in two, or ran without being
in the selection.

The shards are partitioned by test binary, so each shard lists its own
binaries (scripts/ci/pr-test-suite.sh list N) and the lists together are the
selection. A binary listed by two shards was compiled by two shards; that fails
too. `--require-pass` also fails on any test case the JUnit reports failed.

Usage:
  check-test-shards.py --expected list1.json [list2.json ...] --junit shard1.xml [shard2.xml ...]
                       [--require-pass]
"""

import argparse
import json
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

SHOW = 20


def listed(path: Path) -> tuple[set[str], set[tuple[str, str]]]:
    """(every binary id the list names, (binary id, test name) the filter selects)."""
    data = json.loads(path.read_text(encoding="utf-8"))
    suites = data.get("rust-suites")
    if not isinstance(suites, dict):
        raise SystemExit(f"{path}: no `rust-suites` object; not `cargo nextest list --message-format json` output")
    selected = set()
    for binary_id, suite in suites.items():
        for name, case in suite.get("testcases", {}).items():
            if case["filter-match"]["status"] == "matches":
                selected.add((binary_id, name))
    return set(suites), selected


def expected_tests(paths: list[Path]) -> tuple[set[tuple[str, str]], set[str]]:
    """(the union of the selected tests, binaries listed by more than one shard)."""
    selected: set[tuple[str, str]] = set()
    built = Counter()
    for path in paths:
        binaries, tests = listed(path)
        built.update(binaries)
        selected |= tests
    return selected, {binary for binary, n in built.items() if n > 1}


def junit_tests(path: Path) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
    """(every test case the JUnit report records, those it records as failed)."""
    root = ET.parse(path).getroot()
    cases, failed = [], []
    for suite in root.iter("testsuite"):
        for case in suite.iter("testcase"):
            key = (case.get("classname") or suite.get("name"), case.get("name"))
            cases.append(key)
            if case.find("failure") is not None or case.find("error") is not None:
                failed.append(key)
    return cases, failed


def describe(label: str, items) -> list[str]:
    items = sorted(items)
    lines = [f"{label}: {len(items)}"]
    lines += [f"    {binary}  {name}" for binary, name in items[:SHOW]]
    if len(items) > SHOW:
        lines.append(f"    ... and {len(items) - SHOW} more")
    return lines


def check(expected: set, shards: dict[str, list]) -> list[str]:
    problems = []
    if not expected:
        problems.append("the expected selection is empty; the list step selected nothing")
    counts = Counter()
    for cases in shards.values():
        counts.update(cases)
    ran = set(counts)
    missing = expected - ran
    extra = ran - expected
    twice = {case for case, n in counts.items() if n > 1}
    if missing:
        problems += describe("selected but run in no shard", missing)
    if extra:
        problems += describe("run but not in the selection", extra)
    if twice:
        problems += describe("run in more than one shard", twice)
    return problems


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected", type=Path, nargs="+", required=True)
    parser.add_argument("--junit", type=Path, nargs="+", required=True)
    parser.add_argument("--require-pass", action="store_true")
    args = parser.parse_args()
    expected, built_twice = expected_tests(args.expected)
    reports = {str(path): junit_tests(path) for path in args.junit}
    shards = {path: cases for path, (cases, _) in reports.items()}
    for path, cases in shards.items():
        print(f"{path}: {len(cases)} tests")
    print(f"expected (all shard lists): {len(expected)} tests; shards total: {sum(map(len, shards.values()))}")
    problems = check(expected, shards)
    if built_twice:
        problems += [f"binaries built by more than one shard: {len(built_twice)}"]
        problems += [f"    {binary}" for binary in sorted(built_twice)[:SHOW]]
    failed = [case for _, cases in reports.values() for case in cases]
    if args.require_pass and failed:
        problems += describe("failed", failed)
    for line in problems:
        print(f"::error::{line}" if not line.startswith("    ") else line)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

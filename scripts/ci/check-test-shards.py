#!/usr/bin/env python3
"""Fail unless the PR test shards ran the whole selection, each test once.

Each shard job going green says its part passed. It does not say the parts
are the whole: a shard whose filter drifted, a partition that dropped a binary,
or a shard that ran nothing would all still be green. This compares the
JUnit reports of the shard runs with `cargo nextest list` of the same
selection, unpartitioned (scripts/ci/pr-test-suite.sh list-main / list-harness),
and fails on any test that ran in no shard, ran in two, or ran without being
in the selection.

Usage:
  check-test-shards.py --expected expected.json --junit shard1.xml [shard2.xml ...]
"""

import argparse
import json
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

SHOW = 20


def expected_tests(path: Path) -> set[tuple[str, str]]:
    """(binary id, test name) for every test the unpartitioned filter selects."""
    data = json.loads(path.read_text(encoding="utf-8"))
    suites = data.get("rust-suites")
    if not isinstance(suites, dict):
        raise SystemExit(f"{path}: no `rust-suites` object; not `cargo nextest list --message-format json` output")
    selected = set()
    for binary_id, suite in suites.items():
        for name, case in suite.get("testcases", {}).items():
            if case["filter-match"]["status"] == "matches":
                selected.add((binary_id, name))
    return selected


def junit_tests(path: Path) -> list[tuple[str, str]]:
    """(binary id, test name) for every test case the JUnit report records."""
    root = ET.parse(path).getroot()
    cases = []
    for suite in root.iter("testsuite"):
        for case in suite.iter("testcase"):
            cases.append((case.get("classname") or suite.get("name"), case.get("name")))
    return cases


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
    parser.add_argument("--expected", type=Path, required=True)
    parser.add_argument("--junit", type=Path, nargs="+", required=True)
    args = parser.parse_args()
    expected = expected_tests(args.expected)
    shards = {str(path): junit_tests(path) for path in args.junit}
    for path, cases in shards.items():
        print(f"{path}: {len(cases)} tests")
    print(f"expected (unpartitioned): {len(expected)} tests; shards total: {sum(map(len, shards.values()))}")
    problems = check(expected, shards)
    for line in problems:
        print(f"::error::{line}" if not line.startswith("    ") else line)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())

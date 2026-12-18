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

"""Merge the test shards' lcov files and fail below the line-coverage floor.

The `Tests (shard N/3)` jobs each build and run their own test binaries
instrumented, and export an lcov file (scripts/ci/pr-test-suite.sh report). A
line counts as covered when any shard executed it, so the merged figure is the
coverage of the whole selection.

The floor lives in scripts/ci/coverage-floor.json. It is a ratchet: it may be
raised when coverage rises, and a PR that takes coverage below it fails. It is
never lowered to make a PR pass.

Usage: coverage-gate.py --floor FILE [--summary FILE] LCOV [LCOV ...]
"""
from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from pathlib import Path


def parse_lcov(path: Path, lines: dict[str, dict[int, bool]]) -> int:
    """Fold one lcov file into `lines` (file -> line -> executed). Returns records read."""
    records = 0
    current: str | None = None
    for raw in path.read_text().splitlines():
        if raw.startswith("SF:"):
            current = raw[3:]
        elif raw.startswith("DA:"):
            if current is None:
                raise ValueError(f"{path}: DA record outside a source file")
            number, hits = raw[3:].split(",")[:2]
            seen = lines[current]
            line = int(number)
            seen[line] = seen.get(line, False) or int(hits) > 0
        elif raw == "end_of_record":
            if current is None:
                raise ValueError(f"{path}: end_of_record without a source file")
            records += 1
            current = None
    return records


def crate_of(source: str, root: str) -> str:
    rel = source[len(root):].lstrip("/") if root and source.startswith(root) else source
    return rel.split("/", 1)[0]


def summarize(lines: dict[str, dict[int, bool]]) -> tuple[int, int, dict[str, tuple[int, int]]]:
    root = _common_root(list(lines))
    per_crate: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for source, seen in lines.items():
        entry = per_crate[crate_of(source, root)]
        entry[0] += sum(seen.values())
        entry[1] += len(seen)
    covered = sum(c for c, _ in per_crate.values())
    total = sum(t for _, t in per_crate.values())
    return covered, total, {k: (v[0], v[1]) for k, v in per_crate.items()}


def _common_root(paths: list[str]) -> str:
    if not paths:
        return ""
    parts = [p.split("/") for p in paths]
    prefix = []
    for column in zip(*parts):
        if len(set(column)) != 1:
            break
        prefix.append(column[0])
    return "/".join(prefix)


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--floor", required=True, type=Path)
    parser.add_argument("--summary", type=Path, help="append a markdown table here")
    parser.add_argument("lcov", nargs="+", type=Path)
    args = parser.parse_args(argv)

    floor = float(json.loads(args.floor.read_text())["line_percent"])
    lines: dict[str, dict[int, bool]] = defaultdict(dict)
    for path in args.lcov:
        if parse_lcov(path, lines) == 0:
            print(f"::error::{path} holds no coverage records; its shard measured nothing")
            return 1
    covered, total, per_crate = summarize(lines)
    if total == 0:
        print("::error::the merged coverage has no instrumented lines")
        return 1
    percent = 100.0 * covered / total

    rows = sorted(per_crate.items(), key=lambda kv: kv[0])
    table = ["| Crate | Lines | Covered | % |", "|---|---:|---:|---:|"]
    table += [f"| {name} | {t} | {c} | {100.0 * c / t:.1f} |" for name, (c, t) in rows if t]
    table.append(f"| **all** | {total} | {covered} | **{percent:.2f}** |")
    report = "\n".join([f"Line coverage {percent:.2f}% (floor {floor:.2f}%), "
                        f"{len(args.lcov)} shards merged.", "", *table])
    print(report)
    if args.summary:
        with args.summary.open("a") as out:
            out.write("## Coverage\n\n" + report + "\n")

    if percent < floor:
        print(f"::error::line coverage {percent:.2f}% is below the floor {floor:.2f}% "
              f"in {args.floor}")
        return 1
    if percent >= floor + 1.0:
        print(f"::notice::line coverage {percent:.2f}% is a point or more above the floor; "
              f"raise line_percent in {args.floor}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

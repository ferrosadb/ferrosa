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

"""Fail when a test in the tree is selected by no CI workflow.

The PR run leaves tests out by name (`--skip`), by binary and by crate. Each
exclusion was written for a few tests, but `--skip` matches any part of any
test's name, in any crate: `binary_`, meant for four load-generator tests, hid
33 others. On 2026-12-17, 60 tests that pass and need nothing ran in no
workflow at all, and nothing reported it (forge t_803d03be).

This takes every test in the source (rust_test_inventory.py) and every test
command in .github/workflows and scripts/ci/pr-test-suite.sh, works out what
each command selects, and lists the tests that none of them does. It has no
list of exceptions. A test that needs something special needs a job that
provides it.

A command that reports success when its time budget runs out (nightly-fuzz.yml)
counts only for a binary it names: in a whole-workspace run, the tests it never
reached are not reported.

  check-every-test-runs.py                      fail on tests no workflow selects
  check-every-test-runs.py --nextest a.json...  also fail if nextest lists a test
                                                that the source scan missed
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from rust_test_inventory import Test, inventory, packages  # noqa: E402

SUITE = "scripts/ci/pr-test-suite.sh"
VALUE_FLAGS = {
    "-p", "--package", "--exclude", "--test", "--bin", "--features", "-F", "--manifest-path",
    "--message-format", "--profile", "--target", "-j", "--jobs", "--test-threads", "-E", "--no-tests",
    "--partition", "--color", "-Z",
}
OS_FACTS = {
    "linux": {"target_os": "linux", "target_family": "unix", "target_arch": "x86_64"},
    "macos": {"target_os": "macos", "target_family": "unix", "target_vendor": "apple", "target_arch": "aarch64"},
}


@dataclass
class Lane:
    """What one test command selects."""

    where: str
    os: str = "linux"
    packages: set[str] | None = None  # None: the whole workspace
    excluded: set[str] = field(default_factory=set)
    kinds: set[str] | None = None  # None: no --lib/--bins/--tests/--test flag
    targets: set[str] = field(default_factory=set)
    all_features: bool = False
    features: set[str] = field(default_factory=set)
    filters: list[str] = field(default_factory=list)
    exact: bool = False
    skips: list[str] = field(default_factory=list)
    ignored: str = "no"  # no, only or include
    expression: str | None = None
    budgeted: bool = False

    def selects(self, test: Test) -> bool:
        if test.package in self.excluded or (self.packages is not None and test.package not in self.packages):
            return False
        named = test.kind == "test" and test.target in self.targets
        if self.budgeted and not named:
            return False
        if not named and self.kinds is not None and test.kind not in self.kinds:
            return False
        if {"no": test.ignored, "only": not test.ignored, "include": False}[self.ignored]:
            return False
        if not all(self.compiles(cfg) for cfg in test.cfgs):
            return False
        if any(s == test.name if self.exact else s in test.name for s in self.skips):
            return False
        if self.filters and not any(f == test.name if self.exact else f in test.name for f in self.filters):
            return False
        return self.expression is None or matches(self.expression, test)

    def compiles(self, cfg: str) -> bool:
        return holds(cfg[len("cfg"):], OS_FACTS[self.os], self.all_features, self.features)


def holds(predicate: str, facts: dict[str, str], all_features: bool, features: set[str]) -> bool:
    """A `cfg(...)` predicate, for a debug test build on one OS."""

    def atom(m: re.Match) -> str:
        key, value = m["key"], m["value"]
        if key in ("all", "any", "not") and value is None:
            return {"all": "all_", "any": "any_", "not": "not_"}[key]
        if key == "feature":
            return str(all_features or value in features)
        if value is not None:
            return str(facts.get(key) == value)
        return str(key in ("test", "debug_assertions") or key == facts["target_family"])

    expression = re.sub(r'(?P<key>\w+)(?:\s*=\s*"(?P<value>[^"]*)")?', atom, predicate)
    if not re.fullmatch(r"(?:True|False|all_|any_|not_|[(),\s])*", expression):
        raise ValueError(f"cannot read cfg predicate {predicate!r}")
    names = {"all_": lambda *a: all(a), "any_": lambda *a: any(a), "not_": lambda a: not a}
    return bool(eval(expression, {"__builtins__": {}}, names))  # noqa: S307 - only the tokens matched above


def matches(expression: str, test: Test) -> bool:
    """A nextest filterset made of and/or/not and binary(), package(), test()."""
    facts: list[bool] = []

    def term(m: re.Match) -> str:
        kind, body = m["kind"], m["body"]
        actual = {"binary": test.target.replace("-", "_") if test.kind == "lib" else test.target,
                  "package": test.package, "test": test.name}[kind]
        if body.startswith("/"):
            facts.append(re.search(body.strip("/"), actual) is not None)
        elif kind == "test" and not body.startswith("="):
            facts.append(body in actual)
        else:
            facts.append(actual == body.lstrip("="))
        return f" f{len(facts) - 1} "

    text = re.sub(r"\b(?P<kind>binary|package|test)\((?P<body>/(?:[^/\\]|\\.)*/|[^()]*)\)", term, expression)
    if not re.fullmatch(r"(?:\s|[()]|\band\b|\bor\b|\bnot\b|\bf\d+\b)*", text):
        raise ValueError(f"cannot read nextest expression {expression!r}")
    return bool(eval(text.strip(), {"__builtins__": {}}, {f"f{i}": v for i, v in enumerate(facts)}))  # noqa: S307


def expand(text: str) -> str:
    """One command per line: comments out, continuations joined, shell arrays inlined."""
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("#"))
    for name, body in re.findall(r"(?ms)^([A-Z_]+)=\((.*?)\)$", text):
        text = text.replace(f'"${{{name}[@]}}"', " ".join(body.split()))
    for name, value in re.findall(r"(?m)^([A-Z_]+)='([^']*)'$", text):
        text = text.replace(f'"${name}"', f"'{value}'")
    return re.sub(r"\\\n\s*", " ", text)


def words(command: str) -> list[str]:
    """The command's arguments, up to the first redirect, pipe or operator."""
    lexer = shlex.shlex(command, posix=True, punctuation_chars="|&;<>")
    lexer.whitespace_split = True
    out = []
    for word in lexer:
        if set(word) <= set("|&;<>"):
            if out and out[-1].isdigit():
                out.pop()  # the 2 of 2>&1
            break
        out.append(word)
    return out


def libtest_args(lane: Lane, args: list[str]) -> None:
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == "--skip":
            lane.skips.append(args[i + 1])
        elif arg == "--ignored":
            lane.ignored = "only"
        elif arg == "--include-ignored":
            lane.ignored = "include"
        elif arg == "--exact":
            lane.exact = True
        elif not arg.startswith("-"):
            lane.filters.append(arg)
        i += 2 if arg == "--skip" or arg in VALUE_FLAGS else 1


def cargo_lane(where: str, command: str, names: dict[str, str]) -> Lane | None:
    args = words(command)
    if "--no-run" in args or "--list" in args or "--doc" in args:
        return None
    own, rest = (args[: args.index("--")], args[args.index("--") + 1 :]) if "--" in args else (args, [])
    lane = Lane(where)
    i = 0
    while i < len(own):
        arg, _, joined = own[i].partition("=")
        takes = arg in VALUE_FLAGS and not joined
        value = joined or (own[i + 1] if takes else "")
        if arg in ("-p", "--package"):
            lane.packages = (lane.packages or set()) | {value}
        elif arg == "--manifest-path":
            if value not in names:
                raise ValueError(f"{where}: no package at {value}")
            lane.packages = {names[value]}
        elif arg == "--exclude":
            lane.excluded.add(value)
        elif arg == "--all-features":
            lane.all_features = True
        elif arg in ("--features", "-F"):
            lane.features |= set(re.split(r"[, ]+", value))
        elif arg == "--test":
            lane.targets.add(value)
            lane.kinds = lane.kinds or set()
        elif arg in ("--lib", "--bins", "--tests", "--all-targets"):
            kinds = {"--lib": {"lib"}, "--bins": {"bin"}}.get(arg, {"lib", "bin", "test"})
            lane.kinds = (lane.kinds or set()) | kinds
        elif arg == "-E":
            if lane.expression is not None:
                raise ValueError(f"{where}: nextest does not AND repeated -E flags")
            lane.expression = value
        elif not arg.startswith("-"):
            lane.filters.append(own[i])
        i += 2 if takes else 1
    libtest_args(lane, rest)
    return lane


def exported_lane(where: str, name: str, args: str) -> Lane:
    """A test binary an earlier job built with --all-features and uploaded."""
    lane = Lane(where, kinds=set(), targets={name}, all_features=True)
    libtest_args(lane, words(args))
    return lane


def lanes(repo: Path) -> list[Lane]:
    names = {str(m.resolve().relative_to(repo.resolve())): n for n, m in packages(repo).items()}
    found = []
    for path in [repo / SUITE, *sorted((repo / ".github/workflows").glob("*.yml"))]:
        text = expand(path.read_text(encoding="utf-8"))
        # Each shard builds its own targets; plan-test-shards.py checks that
        # together they are every lib, bin and integration test.
        text = text.replace('"${TARGETS[@]}"', "--lib --bins --tests")
        runner = "linux"
        for number, line in enumerate(text.splitlines(), 1):
            where = f"{path.relative_to(repo)}: {line.strip()[:100]}"
            if m := re.match(r"\s*runs-on:\s*(\S+)", line):
                runner = "macos" if m[1].startswith("macos") else "linux"
            if re.match(r"\s*(?:-\s+)?(?:name:|echo\b|description:)", line):
                continue
            lane = None
            if m := re.search(r"\bcargo\s+(?:\+\S+\s+)?(?:test|nextest\s+run)(?=\s)(.*)", line):
                lane = cargo_lane(where, m[1], names)
            elif m := re.search(r'/(?:live-cluster|jepsen)-bins/(\w+)"((?:\s+-[-\w]+(?:\s+\w+)?)*)\)?', line):
                lane = exported_lane(where, m[1], m[2])
            if lane is not None:
                lane.os = runner
                lane.budgeted = "FUZZ_BUDGET_SECS" in line
                found.append(lane)
    return found


def unselected(tests: list[Test], found: list[Lane]) -> list[Test]:
    """Tests no lane selects. A test written once per platform counts as one."""
    runs = {(t.binary_id, t.name) for t in tests if any(lane.selects(t) for lane in found)}
    left = {(t.binary_id, t.name): t for t in tests if (t.binary_id, t.name) not in runs}
    return list(left.values())


def missed_by_scan(tests: list[Test], listings: list[Path]) -> list[str]:
    """Tests nextest really lists that the source scan does not know."""
    known = {(t.binary_id, t.name) for t in tests}
    missed = set()
    for path in listings:
        for binary, suite in json.loads(path.read_text(encoding="utf-8"))["rust-suites"].items():
            missed |= {f"{binary}  {name}" for name in suite.get("testcases", {}) if (binary, name) not in known}
    return sorted(missed)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repo", type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument("--nextest", type=Path, nargs="+", default=[])
    args = parser.parse_args()
    tests, found = inventory(args.repo), lanes(args.repo)
    print(f"{len(tests)} tests in the source, {len(found)} test commands in CI")
    if not tests or not found:
        print("::error::found no tests or no test commands; this check is reading the wrong tree")
        return 1
    problems = unselected(tests, found)
    if problems:
        print(f"::error::{len(problems)} tests are selected by no workflow. Run them in a job, do not list them here:")
        for (binary, file), count in sorted(Counter((t.binary_id, t.file) for t in problems).items()):
            print(f"  {binary}  ({file}): {count}")
            for test in [t for t in problems if (t.binary_id, t.file) == (binary, file)]:
                print(f"      {test.name}")
    missed = missed_by_scan(tests, args.nextest)
    if missed:
        print(f"::error::nextest lists {len(missed)} tests that scripts/ci/rust_test_inventory.py did not find:")
        print("\n".join(f"  {line}" for line in missed))
    return 1 if problems or missed else 0


if __name__ == "__main__":
    sys.exit(main())

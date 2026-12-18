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

"""Which crates does this push change?

    scripts/changed-crates.py <from-ref> <to-ref>
    scripts/changed-crates.py --push < <git's pre-push lines>

`--push` reads what git gives a pre-push hook, one line per ref:
`<local ref> <local sha> <remote ref> <remote sha>`.

Prints one package name per line, or `--workspace` when a file every crate is
built from changed (root Cargo.toml, Cargo.lock, the toolchain, .cargo/).
Prints nothing when no crate changed. Any git or manifest error is fatal: the
caller must not read it as "nothing to test".

A merge of main into the branch is in the pushed range, but main's CI has
already tested those files, so only files that also differ from main count.
"""

import subprocess
import sys
import tomllib
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
MAIN = "origin/main"
WHOLE_WORKSPACE = {"Cargo.toml", "Cargo.lock", "rust-toolchain", "rust-toolchain.toml"}


def git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True
    ).stdout


def changed_files(base: str, head: str) -> set[str]:
    # --no-renames: a file moved between crates changes both of them.
    out = git("diff", "--name-only", "--no-renames", "-z", base, head)
    return {name for name in out.split("\0") if name}


def member_packages() -> dict[str, str]:
    """Workspace member directory -> package name."""
    manifest = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))
    packages = {}
    for pattern in manifest["workspace"]["members"]:
        for directory in ROOT.glob(pattern):
            member = directory / "Cargo.toml"
            package = tomllib.loads(member.read_text(encoding="utf-8"))["package"]
            packages[directory.relative_to(ROOT).as_posix()] = package["name"]
    return packages


def crates_for(files: set[str], members: dict[str, str]) -> list[str]:
    if any(f in WHOLE_WORKSPACE or f.startswith(".cargo/") for f in files):
        return ["--workspace"]
    owners = set()
    for name in files:
        for parent in PurePosixPath(name).parents:
            if str(parent) in members:
                owners.add(members[str(parent)])
                break
    return sorted(owners)


def is_absent(sha: str) -> bool:
    """git writes all zeros for a ref that does not exist on that side."""
    return not sha.strip("0")


def pushed_ranges(lines: list[str]) -> list[tuple[str, str]]:
    ranges = []
    for line in lines:
        _local_ref, head, _remote_ref, base = line.split()
        if is_absent(head):
            continue  # the push deletes a branch
        # A branch new to the remote has everything since main to test.
        ranges.append((git("merge-base", MAIN, head).strip() if is_absent(base) else base, head))
    return ranges


def branch_files(base: str, head: str) -> set[str]:
    files = changed_files(base, head)
    known = subprocess.run(
        ["git", "rev-parse", "-q", "--verify", MAIN], cwd=ROOT, stdout=subprocess.DEVNULL
    )
    if known.returncode:
        print(f"changed-crates: no {MAIN} here; counting every pushed file", file=sys.stderr)
    else:
        files &= changed_files(git("merge-base", MAIN, head).strip(), head)
    return files


def main() -> int:
    if sys.argv[1:] == ["--push"]:
        lines = sys.stdin.read().splitlines()
        if not lines:
            print("changed-crates: --push was given no refs on stdin", file=sys.stderr)
            return 2
        ranges = pushed_ranges(lines)
    elif len(sys.argv) == 3:
        ranges = [(sys.argv[1], sys.argv[2])]
    else:
        print("usage: changed-crates.py <from-ref> <to-ref> | --push", file=sys.stderr)
        return 2
    files = set().union(*(branch_files(base, head) for base, head in ranges))
    for crate in crates_for(files, member_packages()):
        print(crate)
    return 0


if __name__ == "__main__":
    sys.exit(main())

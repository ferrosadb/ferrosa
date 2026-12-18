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

"""Run the same fresh, locked dependency checks locally and in Security CI."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path
import subprocess
import sys
import tomllib

CARGO_DENY_VERSION = "0.20.2"


def version_errors(lock, packages, base=None):
    """Check each independent resolution, including dev and target-only crates."""
    counts = Counter(pkg["name"] for pkg in packages)
    direct = defaultdict(set)
    for pkg in packages:
        if "source" not in pkg:  # Workspace and local path dependencies.
            for edge in pkg.get("dependencies", []):
                # Cargo disambiguates duplicate package names with version and
                # (when necessary) source. Keep the entire package identifier.
                direct[edge.split()[0]].add(edge)
    for name, edges in sorted(direct.items()):
        if len(edges) > 1:
            yield f"{lock}: conflicting direct dependencies: {', '.join(sorted(edges))}"
    if base is not None:
        previous = Counter(pkg["name"] for pkg in base)
        for name, count in sorted(counts.items()):
            if count > max(1, previous[name]):
                yield f"{lock}: {name} grew from {previous[name]} to {count} copies"


def check_versions(root, locks, base_ref):
    errors = []
    tracked = set()
    if base_ref:
        tracked = set(subprocess.check_output(
            ["git", "ls-tree", "-r", "-z", "--name-only", base_ref], cwd=root,
            text=True).split("\0"))
    for lock in locks:
        packages = tomllib.loads((root / lock).read_text())["package"]
        base = None
        if base_ref:
            base = []
            if str(lock) in tracked:
                data = subprocess.check_output(
                    ["git", "show", f"{base_ref}:{lock}"], cwd=root, text=True)
                base = tomllib.loads(data)["package"]
        errors.extend(version_errors(lock, packages, base))
    for error in errors:
        print(error, file=sys.stderr)
    return not errors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tool-version", action="store_true")
    parser.add_argument("--base-ref", help="reject additional transitive copies vs this revision")
    args = parser.parse_args()
    if args.tool_version:
        print(CARGO_DENY_VERSION)
        return 0

    root = Path(subprocess.check_output(
        ["git", "rev-parse", "--show-toplevel"], text=True).strip())
    tracked = subprocess.check_output(
        ["git", "ls-files", "-z", "--", "Cargo.lock", "**/Cargo.lock"], cwd=root)
    locks = sorted({Path(name.decode()) for name in tracked.split(b"\0") if name})
    if not locks and not (root / "Cargo.toml").exists():
        return 0  # No Rust dependency graph in this checkout.
    if not locks or ((root / "Cargo.toml").exists() and Path("Cargo.lock") not in locks):
        print("Dependency gate: track Cargo.lock before pushing a Rust workspace.", file=sys.stderr)
        return 1
    policy = root / "deny.toml"
    if not policy.is_file():
        print("Dependency gate: deny.toml is missing. Update this checkout to the "
              "repository's CI dependency policy before pushing.", file=sys.stderr)
        return 1
    for lock in locks:
        if not (root / lock.with_name("Cargo.toml")).is_file():
            print(f"Dependency gate: no Cargo.toml beside tracked {lock}.", file=sys.stderr)
            return 1

    if not check_versions(root, locks, args.base_ref):
        return 1

    try:
        version = subprocess.run(["cargo", "deny", "--version"], text=True,
                                 capture_output=True, stdin=subprocess.DEVNULL)
    except FileNotFoundError:
        version = None
    if version is None or version.returncode or version.stdout.strip() != f"cargo-deny {CARGO_DENY_VERSION}":
        print(f"Dependency gate requires cargo-deny {CARGO_DENY_VERSION}, matching CI. "
              f"Install with: cargo install cargo-deny --version {CARGO_DENY_VERSION} --locked",
              file=sys.stderr)
        return 1

    for lock in locks:
        manifest = str(lock.with_name("Cargo.toml"))
        print(f"Checking dependencies: {manifest}", flush=True)
        command = ["cargo", "deny", "--manifest-path", manifest, "--config", str(policy),
                   "--all-features", "--locked"]
        # A warm local index can predate a yank that a fresh CI runner sees.
        # Refresh both data sources for every independent dependency graph.
        subprocess.run([*command, "fetch", "db", "index"], cwd=root,
                       stdin=subprocess.DEVNULL, check=True)
        subprocess.run([*command, "check", "advisories", "bans", "licenses", "sources",
                        "--hide-inclusion-graph"], cwd=root,
                       stdin=subprocess.DEVNULL, check=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except subprocess.CalledProcessError as error:
        sys.exit(error.returncode if error.returncode > 0 else 1)

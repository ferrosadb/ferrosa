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

"""Every Rust test in the tree, read from source.

`cargo nextest list` is exact but has to compile the whole workspace, and no
job compiles all of it. This reads the module tree instead: it starts at each
target's root file, follows `mod x;` and `#[path]`, and records each function
under a `#[test]` attribute with the name libtest gives it. It sees every
crate, every feature and every platform in a second or two.

scripts/ci/check-every-test-runs.py compares this with the shards' real nextest
lists in CI, so a test this misses fails there instead of being missed quietly.
"""

from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

TEST_ATTR = re.compile(r"^(?:[\w:]+::)?test\b(?:\s*\(|\s*$)")
ITEM = re.compile(
    r"\bmod\s+(?:r#)?(?P<mod>\w+)\s*(?P<end>[{;])"
    r"|\bfn\s+(?:r#)?(?P<fn>\w+)"
    r"|(?P<attr>#!?\[)"
    r"|(?P<brace>[{}])"
    r"|\bmacro_rules!\s*(?P<define>\w+)\s*(?=\{)"
    r"|\b(?P<call>\w+)!\s*[({]\s*(?P<arg>\w+)"
    r"|\binclude!\s*\(\s*\"(?P<include>[^\"]*)\""
    r"|(?P<semi>;)"
)


# `macro_rules! m { ($name:ident, ...) => { #[test] fn $name() ... } }` defines
# one test per `m!(the_name, ...)`.
MACRO_TEST = re.compile(r"#\[[\w:]*\btest\b[^\]]*\](?:\s*#\[[^\]]*\])*\s*(?:async\s+)?fn\s+\$(\w+)")
MACRO_FIRST = re.compile(r"\(\s*\$(\w+):ident")


@dataclass(frozen=True)
class Test:
    package: str
    kind: str  # lib, bin or test
    target: str  # cargo target name
    name: str  # libtest name: modules and function
    file: str
    ignored: bool = False
    cfgs: tuple[str, ...] = field(default=())

    @property
    def binary_id(self) -> str:
        """nextest's id for the binary that holds this test."""
        if self.kind == "lib":
            return self.package
        return f"{self.package}::bin/{self.target}" if self.kind == "bin" else f"{self.package}::{self.target}"


def mask(text: str) -> str:
    """Blank out comments, char literals and string bodies; keep every offset.

    String bodies become spaces, except that the caller reads attribute and
    `include!` strings from the original text at the same offsets.
    """
    out = list(text)
    i, n = 0, len(text)

    def blank(a: int, b: int) -> None:
        for k in range(a, min(b, n)):
            if out[k] != "\n":
                out[k] = " "

    raw = re.compile(r'\b(?:b|c)?r(#*)"')
    char = re.compile(r"b?'(?:\\(?:x[0-9a-fA-F]{2}|u\{[^}]*\}|.)|[^\\'\n])'", re.S)
    while i < n:
        two = text[i : i + 2]
        if two == "//":
            end = text.find("\n", i)
            end = n if end < 0 else end
            blank(i, end)
            i = end
        elif two == "/*":
            depth, j = 1, i + 2
            while j < n and depth:
                if text[j : j + 2] == "/*":
                    depth, j = depth + 1, j + 2
                elif text[j : j + 2] == "*/":
                    depth, j = depth - 1, j + 2
                else:
                    j += 1
            blank(i, j)
            i = j
        elif (text[i] in "rbc") and (m := raw.match(text, i)):
            end = text.find('"' + m.group(1), m.end())
            end = n if end < 0 else end
            blank(m.end(), end)
            i = end + 1 + len(m.group(1))
        elif text[i] == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            blank(i + 1, j)
            i = j + 1
        elif text[i] == "'" and (m := char.match(text, i)):
            blank(i + 1, m.end() - 1)
            i = m.end()
        else:
            i += 1
    return "".join(out)


def bracketed(masked: str, start: int) -> int:
    """Offset after the `]` that closes the `[` at `start`."""
    depth = 0
    for i in range(start, len(masked)):
        if masked[i] == "[":
            depth += 1
        elif masked[i] == "]":
            depth -= 1
            if depth == 0:
                return i + 1
    raise ValueError(f"unclosed attribute at offset {start}")


def closing_brace(masked: str, start: int) -> int:
    """Offset after the `}` that closes the first `{` at or after `start`."""
    depth = 0
    for m in re.finditer(r"[{}]", masked[start:]):
        depth += 1 if m.group() == "{" else -1
        if depth == 0:
            return start + m.end()
    raise ValueError(f"unclosed brace at offset {start}")


def explicit_path(attrs: list[str]) -> str | None:
    """The file or directory a `#[path = "..."]` names."""
    return next((m.group(1) for a in attrs if (m := re.match(r'path\s*=\s*"([^"]*)"', a))), None)


class Scanner:
    def __init__(self, repo: Path, package: str, kind: str, target: str):
        self.repo, self.package, self.kind, self.target = repo, package, kind, target
        self.tests: list[Test] = []
        self.files: set[Path] = set()

    def scan(self, path: Path, modules: tuple[str, ...], cfgs: tuple[str, ...], child_dir: Path) -> None:
        self.files.add(path.resolve())
        text = path.read_text(encoding="utf-8")
        masked = mask(text)
        # (module path, cfg gates, directory of its `mod x;` files, directory
        # its `#[path]`s start from: the file's own, until an inline module).
        here = (modules, cfgs, child_dir, path.parent)
        stack: list[tuple | None] = []
        attrs: list[str] = []
        test_macros: set[str] = set()
        pos = 0
        # Bounded by the file: every branch moves `pos` past its match.
        while m := ITEM.search(masked, pos):
            pos = m.end()
            if m["attr"]:
                end = bracketed(masked, m.end() - 1)
                body = " ".join(text[m.end() : end - 1].split())
                if m["attr"] == "#![":
                    if body.startswith("cfg"):
                        here = (here[0], here[1] + (body,), *here[2:])
                else:
                    attrs.append(body)
                pos = end
                continue
            if m["define"]:
                pos = closing_brace(masked, pos)
                named = set(MACRO_TEST.findall(masked[m.end() : pos]))
                if named - set(MACRO_FIRST.findall(masked[m.end() : pos])):
                    raise ValueError(f"{path}: {m['define']}! names a test by an argument that is not its first")
                if named:
                    test_macros.add(m["define"])
            elif m["call"]:
                # Only the name is consumed: the body may hold tests (proptest!).
                pos = m.start("arg")
                if masked[m.end("call") + 1 : pos].strip() == "{":
                    stack.append(None)
                if m["call"] in test_macros:
                    self.record(path, m["arg"], ["test"], here)
                    pos = m.end("arg")
            elif m["mod"]:
                inner = here[1] + tuple(a for a in attrs if a.startswith("cfg("))
                if m["end"] == "{":
                    stack.append(here)
                    explicit = explicit_path(attrs)
                    inside = here[3] / explicit if explicit else here[2] / m["mod"]
                    here = (here[0] + (m["mod"],), inner, inside, inside)
                else:
                    self.follow(path, m["mod"], attrs, here, inner)
            elif m["fn"]:
                self.record(path, m["fn"], attrs, here)
            elif m["include"] is not None:
                included = path.parent / text[m.start("include") : m.end("include")]
                if included.suffix == ".rs" and included.is_file():
                    self.scan(included, here[0], here[1], here[2])
            elif m["brace"] == "{":
                stack.append(None)
            elif m["brace"] == "}":
                if not stack:
                    raise ValueError(f"{path}: unbalanced braces at offset {m.start()}")
                here = stack.pop() or here
            attrs = []

    def follow(self, path, name, attrs, here, cfgs) -> None:
        explicit = explicit_path(attrs)
        if explicit:
            candidates = [here[3] / explicit]
        else:
            candidates = [here[2] / f"{name}.rs", here[2] / name / "mod.rs"]
        found = next((c for c in candidates if c.is_file()), None)
        if found is None:
            raise ValueError(f"{path}: `mod {name};` has no file among {[str(c) for c in candidates]}")
        children = found.parent if found.name == "mod.rs" or explicit else found.parent / name
        self.scan(found, here[0] + (name,), cfgs, children)

    def record(self, path, name, attrs, here) -> None:
        if not any(TEST_ATTR.match(a) for a in attrs):
            return
        self.tests.append(
            Test(
                package=self.package, kind=self.kind, target=self.target,
                name="::".join(here[0] + (name,)),
                file=str(path.relative_to(self.repo)),
                ignored=any(re.match(r"ignore\b", a) for a in attrs),
                cfgs=here[1] + tuple(a for a in attrs if a.startswith("cfg(")),
            )
        )


def targets(manifest: Path) -> list[tuple[str, str, Path]]:
    """(kind, target name, root file) of every target of one package with tests."""
    data = tomllib.loads(manifest.read_text(encoding="utf-8"))
    root = manifest.parent
    package = data["package"]["name"]
    found: dict[tuple[str, str], Path] = {}
    lib = data.get("lib", {})
    if (path := root / lib.get("path", "src/lib.rs")).is_file():
        found[("lib", lib.get("name", package.replace("-", "_")))] = path
    if (path := root / "src/main.rs").is_file():
        found[("bin", package)] = path
    for path in sorted(root.glob("src/bin/*.rs")):
        found[("bin", path.stem)] = path
    for path in sorted(root.glob("tests/*.rs")):
        found[("test", path.stem)] = path
    for path in sorted(root.glob("tests/*/main.rs")):
        found[("test", path.parent.name)] = path
    for kind in ("bin", "test"):
        for entry in data.get(kind, []):
            if "path" in entry:
                path = root / entry["path"]
                found = {k: v for k, v in found.items() if not (k[0] == kind and v.resolve() == path.resolve())}
                found[(kind, entry["name"])] = path
    return [(kind, name, path) for (kind, name), path in found.items()]


def packages(repo: Path) -> dict[str, Path]:
    """Package name -> manifest, for every tracked package in the repository."""
    found = {}
    for manifest in sorted(repo.glob("**/Cargo.toml")):
        parts = manifest.relative_to(repo).parts
        if {"target", ".worktrees", "node_modules", "fuzz"} & set(parts):
            continue
        data = tomllib.loads(manifest.read_text(encoding="utf-8"))
        if "package" in data:
            found[data["package"]["name"]] = manifest
    return found


def inventory(repo: Path) -> list[Test]:
    repo = repo.resolve()
    tests: list[Test] = []
    for package, manifest in packages(repo).items():
        for kind, name, path in targets(manifest):
            scanner = Scanner(repo, package, kind, name)
            # A target root's child modules sit beside it.
            scanner.scan(path, (), (), path.parent)
            tests += scanner.tests
    return tests

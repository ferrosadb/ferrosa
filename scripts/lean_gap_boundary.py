"""Boundary models: what the pinned Aeneas models as opaque on purpose, and what used them.

A boundary model is a library item (`Mutex::lock`, `AtomicU64::load`, ...) that the Aeneas
fork models as an uninterpreted function over an opaque carrier. It claims nothing about what
the item does. (What it does not capture is stated in the fork: calls are functions of their
arguments, so a proof must not relate two calls on one handle, and no `sorryAx` marks one that
does. That is why these are a class of their own.) Before the model existed, aeneas emitted the same item as a `sorry` stub, so a model
removes one `sorry` from every extraction that uses the item, without proving anything.

Counting that as a closed `sorry` would credit the ratchet with progress it did not make. So
the gap report counts boundary models as their own class (`boundary.model`), one per distinct
item an extraction references, and records the names of the `sorry` declarations beside them.
`lean_gap_ratchet.py` then shows each re-pin's `sorry` -> `boundary` moves by name.

The list of boundary models lives in the fork, in `Aeneas/Std/BoundaryManifest.lean`, as
`boundaryModels`: each entry is a name and the boundary models its type mentions
(`Mutex.lock` mentions `PoisonError`). The fork's own build checks that every listed name exists,
is not a value model, and lists exactly the edges its type has, so this file only has to read the
list, not judge it.

Extracted code also reaches a model through a library definition it names instead: a trait
instance such as `Arc.Insts.Arc_swapRef_cntRefCnt` holds the opaque `as_ptr`. The fork lists
every such definition in `boundaryUsers`, with what its body names, and its build checks that
list against the library too. Users are followed here and never counted: a `sorry` stub that
became a model reached through an instance is a move to the boundary, not a close.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

MANIFEST = Path("Aeneas/Std/BoundaryManifest.lean")

# A list ends at the first `]` alone on a line; entries' own brackets are indented.
LIST_PATTERN = r"\bmeta def {}\s*:\s*List \(String × List String\)\s*:=\s*\[(.*?)\n\]"
RE_ENTRY = re.compile(r'\(\s*"([^"\\]+)"\s*,\s*\[([^\]]*)\]\s*\)')
RE_STRING = re.compile(r'"([^"\\]+)"')
RE_COMMENT = re.compile(r"--[^\n]*")

# A declaration header in aeneas output: optional attributes and modifiers, the keyword, and the
# name when it is on the same line. aeneas sometimes breaks after the keyword (`def\n  name`).
RE_DECL = re.compile(r"^\s*(?:@\[[^\]]*\]\s*)?(?:(?:noncomputable|private|protected|partial|unsafe)\s+)*"
                     r"(?:def|axiom|opaque|structure|inductive|instance|theorem|abbrev|class|impl_def)\b"
                     r"(?:\s+(\S+))?")
RE_SORRY_WARNING = re.compile(r"^[^:\n]*:(\d+):\d+: warning: declaration uses .sorry.")
RE_NAME = re.compile(r"^[A-Za-z_][\w.']*$")

# A line that closes or opens a scope at column 0. A declaration's text never contains one, so
# the search for the declaration a line belongs to stops there. There is no distance limit: a
# derived `PartialEq::eq` over a 30-variant enum is 600 lines, and a fixed window left its errors
# owned by `?line<n>`, which a re-pin could not match to the hole that replaced them.
RE_SCOPE_EDGE = re.compile(r"^(?:end|namespace|section|mutual|noncomputable section)\b")


def scan_up(lines: list[str], index: int):
    """The lines from `index` up to the nearest scope edge, nearest first (bounded by `index`)."""
    for i in range(index, -1, -1):
        if RE_SCOPE_EDGE.match(lines[i]):
            return
        yield i


@dataclass
class Manifest:
    """The fork's boundary models and the library definitions that reach them.

    Each maps a name, as extracted code writes it, to the names it leads to: a model's type
    mentions other models, and a user's body names models and other users.
    """
    models: dict[str, list[str]]
    users: dict[str, list[str]] = field(default_factory=dict)

    def edges(self, name: str) -> list[str]:
        return self.models.get(name) or self.users.get(name) or []


def parse_list(path: Path, text: str, name: str) -> dict[str, list[str]]:
    """The entries of `meta def <name> : List (String × List String)`, checked for shape."""
    found = re.search(LIST_PATTERN.format(name), text, re.S)
    if not found:
        raise ValueError(f"{path}: no `meta def {name} : List (String × List String) "
                         f":= [` ... `]`")
    body = RE_COMMENT.sub("", found.group(1))
    entries = {n: RE_STRING.findall(deps) for n, deps in RE_ENTRY.findall(body)}
    # Every quoted name in the list must belong to a parsed entry, or an entry was misread.
    quoted = set(RE_STRING.findall(body))
    parsed = set(entries) | {d for deps in entries.values() for d in deps}
    if quoted != parsed:
        raise ValueError(f"{path}: could not parse the {name} entries for "
                         f"{', '.join(sorted(quoted - parsed)[:5])}")
    bad = [n for n in parsed if not RE_NAME.match(n)]
    if bad:
        raise ValueError(f"{path}: not Lean names in {name}: {', '.join(sorted(bad)[:5])}")
    return entries


def load_manifest(lean_pkg: Path) -> Manifest | None:
    """The boundary models the pinned Aeneas declares, and the definitions that reach them.

    Returns None when it declares none.

    None is a real answer: Aeneas before the boundary models has no manifest, and every
    extraction under it has zero boundary models. A manifest that exists but cannot be read
    is not None. It raises, because counting zero there would hide every boundary model.
    """
    path = Path(lean_pkg) / MANIFEST
    if not path.is_file():
        return None
    text = path.read_text()
    models = parse_list(path, text, "boundaryModels")
    if not models:
        raise ValueError(f"{path}: boundaryModels lists nothing")
    # A fork with models but no users list would count every model reached through an
    # instance as closed. That is the miscount the list exists to prevent, so it is required.
    users = parse_list(path, text, "boundaryUsers")
    both = set(models) & set(users)
    if both:
        raise ValueError(f"{path}: listed as both a model and a user: "
                         f"{', '.join(sorted(both)[:5])}")
    dangling = sorted({d for deps in models.values() for d in deps} - set(models))
    if dangling:
        raise ValueError(f"{path}: model edges to unlisted models: {', '.join(dangling[:5])}")
    dangling = sorted({d for deps in users.values() for d in deps} - set(models) - set(users))
    if dangling:
        raise ValueError(f"{path}: user edges to unlisted names: {', '.join(dangling[:5])}")
    return Manifest(models, users)


def referenced(lean_text: str, manifest: Manifest) -> list[str]:
    """The boundary models an extraction uses: those it names, and those its names lead to.

    A name is written where it occurs as a whole identifier: `std.sync.poison.mutex.Mutex`
    counts where the type is written, not inside `std.sync.poison.mutex.MutexGuard` or as the
    prefix of `...Mutex.lock`. The method is a boundary model of its own. A model's type can
    mention another (`Mutex.lock` returns a `PoisonError`), and a library definition the
    extraction names can hold one (`Arc.Insts.Arc_swapRef_cntRefCnt` holds `as_ptr`). Both are
    followed. Only models are returned: users lead to models but are not counted.
    """
    used = set()
    for name in [*manifest.models, *manifest.users]:
        # Not inside a longer identifier on either side, and not as the prefix of one
        # (`Mutex.lock`). A `Std.` qualifier in front is still the same item.
        pattern = r"(?:(?<![\w.'])|(?<=Std\.))" + re.escape(name) + r"(?![\w']|\.[\w])"
        if re.search(pattern, lean_text):
            used.add(name)
    frontier = list(used)
    while frontier:                     # bounded: each name enters `used` at most once
        for dep in manifest.edges(frontier.pop()):
            if dep not in used:
                used.add(dep)
                frontier.append(dep)
    return sorted(used & set(manifest.models))


def declaration_at(lines: list[str], index: int) -> str | None:
    """The name of the declaration whose text contains line `index` (0-based), if any."""
    for i in scan_up(lines, index):
        m = RE_DECL.match(lines[i])
        if not m:
            continue
        name = m.group(1)
        if name is None:
            nxt = lines[i + 1].split() if i + 1 < len(lines) else []
            name = nxt[0] if nxt else None
        return name if name and RE_NAME.match(name) else None
    return None


def owner(lines: list[str], line: int) -> str:
    """The declaration a 1-based line of generated Lean belongs to, or `?line<n>`."""
    index = line - 1
    name = declaration_at(lines, index) if 0 <= index < len(lines) else None
    return name or f"?line{line}"


# The doc comment aeneas writes above a declaration names the Rust item it came from:
# `/-- [crate::path]:` or `/-- Trait implementation: [crate::path]`.
RE_RUST_ORIGIN = re.compile(r"^/--\s*(?:Trait (?:implementation|declaration):\s*)?\[([A-Za-z_]\w*)::")
ORIGIN_WINDOW = 16


def declaration_start(lines: list[str], index: int) -> int | None:
    """The 0-based line where the declaration containing line `index` starts, if any."""
    for i in scan_up(lines, index):
        if RE_DECL.match(lines[i]):
            return i
    return None


def rust_crate_at(lines: list[str], start: int) -> str | None:
    """The Rust crate a declaration starting at line `start` was translated from, or None.

    Read from the doc comment directly above it (attributes may sit between). A declaration
    aeneas wrote without a doc comment (a closure's or fn-pointer's instance) has no origin.
    """
    for i in range(start - 1, max(start - ORIGIN_WINDOW, -1), -1):
        line = lines[i]
        if not line.strip() or RE_DECL.match(line):
            return None                 # reached the previous declaration
        m = RE_RUST_ORIGIN.match(line)
        if m:
            return m.group(1)
        if line.startswith("/--"):
            return None
    return None


def split_sorry_owners(lean_text: str, lean_output: str,
                       crate_lib: str) -> tuple[list[str], list[str]]:
    """(own, external): `sorry_owners`, split by the Rust crate each declaration came from.

    External means the doc comment names another crate (`core`, `alloc`, a dependency, another
    Ferrosa crate): a stub aeneas emits because the measured code calls it, not a hole in the
    measured crate. Ruling 2 of 2026-12-08 gives those their own class (`external.stub`).
    Anything without a readable origin is kept as the crate's own, the conservative side: the
    crate's own `sorry` names are the ones that may not grow.
    """
    lines = lean_text.splitlines()
    own: list[str] = []
    external: list[str] = []
    for raw in lean_output.splitlines():
        m = RE_SORRY_WARNING.match(re.sub(r"\x1b\[[0-9;]*m", "", raw))
        if not m:
            continue
        line = int(m.group(1))
        name = owner(lines, line)
        start = declaration_start(lines, line - 1) if 0 < line <= len(lines) else None
        origin = rust_crate_at(lines, start) if start is not None else None
        (external if origin is not None and origin != crate_lib else own).append(name)
    return own, external


RE_DOC_SOURCE = re.compile(r"^\s*Source: '([^']+)', lines (\d+):\d+-(\d+):\d+")


def doc_source_at(lines: list[str], start: int) -> str | None:
    """`file:first-last`, the Rust span in the doc comment above a declaration starting at
    `start`, or None when it has no doc comment with a `Source:` line."""
    for i in range(start - 1, max(start - ORIGIN_WINDOW, -1), -1):
        line = lines[i]
        if not line.strip() or RE_DECL.match(line):
            return None                 # reached the previous declaration
        m = RE_DOC_SOURCE.match(line)
        if m:
            return f"{m.group(1)}:{m.group(2)}-{m.group(3)}"
    return None


def sorry_sources(lean_text: str, lean_output: str) -> dict[str, str]:
    """Each `sorry` owner that has a Rust source span in its doc comment, with that span.

    A re-pin uses it to see that a hole stands where the old pin had a translation error: the
    error's `Source:` lies inside the hole's span (ruling 1 counts translation errors as errors,
    and an error that becomes a `sorry` is accounted, not new)."""
    lines = lean_text.splitlines()
    out: dict[str, str] = {}
    for raw in lean_output.splitlines():
        m = RE_SORRY_WARNING.match(re.sub(r"\x1b\[[0-9;]*m", "", raw))
        if not m:
            continue
        line = int(m.group(1))
        start = declaration_start(lines, line - 1) if 0 < line <= len(lines) else None
        span = doc_source_at(lines, start) if start is not None else None
        if span:
            out[owner(lines, line)] = span
    return out


RE_IDENT = re.compile(r"[A-Za-z_][\w.']*")


def error_dependents(lean_text: str, errored: set[str]) -> dict[str, list[str]]:
    """Each declaration whose text names a declaration that has a Lean error, with those names.

    Lean adds a declaration that failed with an error value in its place and goes on, so one
    built on it elaborates with no error and no `sorry` of its own. When a later pin prints the
    failed one as a hole, the one built on it becomes a hole too. A re-pin needs this map to
    tell that apart from a new hole (ratchet.unit_moves). A declaration with its own error is
    left out: its error already accounts for it.
    """
    lines = lean_text.splitlines()
    out: dict[str, set[str]] = {}
    current: str | None = None
    for i, line in enumerate(lines):
        if RE_SCOPE_EDGE.match(line):
            current = None
            continue
        if RE_DECL.match(line):
            current = declaration_at(lines, i)
        if current is None or current in errored:
            continue
        hits = {tok for tok in RE_IDENT.findall(RE_COMMENT.sub("", line))
                if tok in errored and tok != current}
        if hits:
            out.setdefault(current, set()).update(hits)
    return {name: sorted(deps) for name, deps in sorted(out.items())}


def sorry_owners(lean_text: str, lean_output: str) -> list[str]:
    """The declaration named by each `declaration uses sorry` warning, in warning order.

    A warning whose declaration cannot be found is kept as `?line<n>`, so the names always
    add up to the count. A name that silently went missing would make a closed `sorry` and an
    unattributed one look the same.
    """
    lines = lean_text.splitlines()
    owners = []
    for raw in lean_output.splitlines():
        m = RE_SORRY_WARNING.match(re.sub(r"\x1b\[[0-9;]*m", "", raw))
        if not m:
            continue
        owners.append(owner(lines, int(m.group(1))))
    return owners

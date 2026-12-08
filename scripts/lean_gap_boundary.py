"""Boundary models: what the pinned Aeneas models as opaque on purpose, and what used them.

A boundary model is a library item (`Mutex::lock`, `AtomicU64::load`, ...) that the Aeneas
fork models as an uninterpreted function over an opaque carrier. It is sound and it claims
nothing. Before the model existed, aeneas emitted the same item as a `sorry` stub, so a model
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
"""
from __future__ import annotations

import re
from pathlib import Path

MANIFEST = Path("Aeneas/Std/BoundaryManifest.lean")

# The list ends at the first `]` alone on a line; entries' own brackets are indented.
RE_LIST = re.compile(r"\bmeta def boundaryModels\s*:\s*List \(String × List String\)\s*:=\s*"
                     r"\[(.*?)\n\]", re.S)
RE_ENTRY = re.compile(r'\(\s*"([^"\\]+)"\s*,\s*\[([^\]]*)\]\s*\)')
RE_STRING = re.compile(r'"([^"\\]+)"')
RE_COMMENT = re.compile(r"--[^\n]*")

# A declaration header in aeneas output: optional attributes and modifiers, the keyword, and the
# name when it is on the same line. aeneas sometimes breaks after the keyword (`def\n  name`).
RE_DECL = re.compile(r"^\s*(?:@\[[^\]]*\]\s*)?(?:(?:noncomputable|private|protected|partial|unsafe)\s+)*"
                     r"(?:def|axiom|opaque|structure|inductive|instance|theorem|abbrev|class)\b"
                     r"(?:\s+(\S+))?")
RE_SORRY_WARNING = re.compile(r"^[^:\n]*:(\d+):\d+: warning: declaration uses .sorry.")
RE_NAME = re.compile(r"^[A-Za-z_][\w.']*$")

# How far above a warning to look for the declaration it belongs to. aeneas emits long
# signatures, but a declaration header further than this is someone else's.
OWNER_WINDOW = 120


def load_manifest(lean_pkg: Path) -> dict[str, list[str]] | None:
    """Each boundary model the pinned Aeneas declares, with the ones its type mentions.

    Returns None when it declares none.

    None is a real answer: Aeneas before the boundary models has no manifest, and every
    extraction under it has zero boundary models. A manifest that exists but cannot be read
    is not None. It raises, because counting zero there would hide every boundary model.
    """
    path = Path(lean_pkg) / MANIFEST
    if not path.is_file():
        return None
    text = path.read_text()
    found = RE_LIST.search(text)
    if not found:
        raise ValueError(f"{path}: no `meta def boundaryModels : List (String × List String) "
                         f":= [` ... `]`")
    body = RE_COMMENT.sub("", found.group(1))
    manifest = {name: RE_STRING.findall(deps) for name, deps in RE_ENTRY.findall(body)}
    if not manifest:
        raise ValueError(f"{path}: boundaryModels lists nothing")
    # Every quoted name in the list must belong to a parsed entry, or an entry was misread.
    quoted = set(RE_STRING.findall(body))
    parsed = set(manifest) | {d for deps in manifest.values() for d in deps}
    if quoted != parsed:
        raise ValueError(f"{path}: could not parse the entries for "
                         f"{', '.join(sorted(quoted - parsed)[:5])}")
    bad = [n for n in parsed if not RE_NAME.match(n)]
    if bad:
        raise ValueError(f"{path}: not Lean names: {', '.join(sorted(bad)[:5])}")
    dangling = sorted({d for deps in manifest.values() for d in deps} - set(manifest))
    if dangling:
        raise ValueError(f"{path}: edges to unlisted models: {', '.join(dangling[:5])}")
    return manifest


def referenced(lean_text: str, manifest: dict[str, list[str]]) -> list[str]:
    """The boundary models an extraction uses: the ones it writes, and the ones those mention.

    A name is written where it occurs as a whole identifier: `std.sync.poison.mutex.Mutex`
    counts where the type is written, not inside `std.sync.poison.mutex.MutexGuard` or as the
    prefix of `...Mutex.lock`. The method is a boundary model of its own. A model's type can
    mention another (`Mutex.lock` returns a `PoisonError`), and under the old pin aeneas emitted
    a stub for both, so the second is used too.
    """
    used = set()
    for name in manifest:
        # Not inside a longer identifier on either side, and not as the prefix of one
        # (`Mutex.lock`). A `Std.` qualifier in front is still the same item.
        pattern = r"(?:(?<![\w.'])|(?<=Std\.))" + re.escape(name) + r"(?![\w']|\.[\w])"
        if re.search(pattern, lean_text):
            used.add(name)
    frontier = list(used)
    while frontier:                     # bounded: each name enters `used` at most once
        for dep in manifest.get(frontier.pop(), []):
            if dep not in used:
                used.add(dep)
                frontier.append(dep)
    return sorted(used)


def declaration_at(lines: list[str], index: int) -> str | None:
    """The name of the declaration whose text contains line `index` (0-based), if any."""
    for i in range(index, max(index - OWNER_WINDOW, -1), -1):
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

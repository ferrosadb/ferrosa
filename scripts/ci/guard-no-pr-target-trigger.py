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

"""guard-no-pr-target-trigger.py: fail if a workflow opts into a blocked trigger.

Policy: no workflow in this repository may use `pull_request_target` under `on:`.
GitHub refuses to start that trigger in a PUBLIC repository unless an Actions
event policy allows it (enforced from 2026-12-02, after two-hour brownouts on
2026-11-09 and 2026-11-16). The refusal is invisible from the API: the run is
created, ends as `startup_failure` with zero jobs and zero check runs, and
`gh run view` only says "This run likely failed because of a workflow file
issue." — the real annotation exists on the run page and nowhere else.

Why this is a guard and not a comment: the workflow file looks healthy. It
parses, its `push` runs are green, its jobs are intact, and the only evidence is
a run that never started. Driver Smoke Tests was green on `push` and
`startup_failure` on every pull request for a day before anyone noticed (run
47230297095, 2026-12-03), and the trigger bought nothing: the job needed no
secrets and no write token, only a read of the code under test.

What it does NOT forbid: mentioning the trigger where it is not a trigger. An
`if:` test (`github.event_name != 'pull_request_target'`) or a `run:` line is
ordinary code and is scanned as such.

A workflow that genuinely needs the trigger — a bot that labels or comments on a
fork PR needs a write token — must first have an Actions event policy allowing
it, and then carries a marker on the `on:` line or on the trigger's own line:

  on:
    pull_request_target:  # pr-target-ok: labels fork PRs, allowed by policy <name>

The scan is textual: it reads the `on:` block, so a trigger spelled in a shape
this parser does not recognise (a YAML anchor, a key produced by an expression)
slips through. A reviewer still has to read a new workflow.

    scripts/ci/guard-no-pr-target-trigger.py          # this repo
    scripts/ci/guard-no-pr-target-trigger.py <dir>    # another checkout

Exit 0 clean, 1 on a violation, 2 if it cannot scan.
"""

import re
import sys
from pathlib import Path

MARKER = "pr-target-ok"
TRIGGER = "pull_request_target"
WORKFLOW_GLOBS = ("*.yml", "*.yaml")

# `on:` as a top-level key, in plain, double- or single-quoted spelling.
ON_KEY = re.compile(r"""^(?:"on"|'on'|on)\s*:\s*(.*)$""")
# A trigger key inside the block form of `on:` (indented one level or more).
TRIGGER_KEY = re.compile(r"^[ \t]+" + TRIGGER + r"\s*:")


def uncommented(line: str) -> str:
    """The line without a trailing YAML comment.

    Deliberately naive: no quoted-`#` handling. A `#` inside a quoted value on
    an `on:` line would only ever be part of a trigger name that does not exist.
    """
    cut = line.find("#")
    return line if cut < 0 else line[:cut]


def violations_in(text: str) -> list[tuple[int, str]]:
    """(line number, source line) for each pull_request_target trigger.

    Both YAML spellings are covered: the block form (`on:` followed by indented
    trigger keys) and the flow form (`on: [push, pull_request_target]`).
    """
    hits = []
    in_on = False
    block_waived = False
    for number, raw in enumerate(text.splitlines(), 1):
        line = uncommented(raw)
        if not line.strip():
            continue
        if not line[:1].isspace():
            # A top-level key ends any previous block, including `on:`.
            match = ON_KEY.match(line)
            in_on = match is not None
            block_waived = bool(match and MARKER in raw)
            if match is not None and TRIGGER in match.group(1) and not block_waived:
                hits.append((number, raw.strip()))
            continue
        if in_on and TRIGGER_KEY.match(line) and MARKER not in raw:
            if not block_waived:
                hits.append((number, raw.strip()))
    return hits


def workflow_files(root: Path) -> list[Path]:
    directory = root / ".github" / "workflows"
    return sorted(p for pattern in WORKFLOW_GLOBS for p in directory.glob(pattern))


def main(argv: list[str]) -> int:
    root = Path(argv[1] if len(argv) > 1 else ".")
    try:
        files = workflow_files(root)
    except OSError as e:
        print(f"guard-no-pr-target-trigger: cannot scan {root}: {e}", file=sys.stderr)
        return 2
    if not files:
        print(
            f"guard-no-pr-target-trigger: no workflow file under "
            f"{root / '.github' / 'workflows'}; the scan is broken",
            file=sys.stderr,
        )
        return 2

    bad = []
    for path in files:
        try:
            text = path.read_text(encoding="utf-8", errors="replace")
        except OSError as e:
            print(f"guard-no-pr-target-trigger: cannot read {path}: {e}", file=sys.stderr)
            return 2
        rel = path.relative_to(root) if path.is_relative_to(root) else path
        bad += [(rel, number, line) for number, line in violations_in(text)]

    if not bad:
        print(f"guard-no-pr-target-trigger: clean ({len(files)} workflow(s) checked)")
        return 0

    print(
        "guard-no-pr-target-trigger: a workflow triggers pull_request_target, which "
        "GitHub blocks in a public repository — the run ends as startup_failure with "
        "zero jobs and no log to read. Use `pull_request` when the job needs no "
        "secrets and no write token; otherwise have an Actions event policy allow "
        "the trigger and mark the line 'pr-target-ok: <reason>'.",
        file=sys.stderr,
    )
    for rel, number, line in bad:
        print(f"  {rel}:{number}: {line}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))

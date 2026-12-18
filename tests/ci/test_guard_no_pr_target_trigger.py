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

"""Tests for scripts/ci/guard-no-pr-target-trigger.py.

Each case builds a throwaway `.github/workflows` whose files are real YAML, so
the guard's parser meets the shapes it meets in this tree: a block-form `on:`
with an indented trigger, a flow-form `on: [push, pull_request]`, and mentions of
the trigger that are code rather than an event (`if:`, `run:`, a comment).
The last case runs it on this repository.
"""

import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
GUARD = REPO / "scripts" / "ci" / "guard-no-pr-target-trigger.py"

# The shape that produced startup_failure on every pull request (run
# 47230297095): a block-form `on:` with the trigger between `push` and `paths`.
BLOCKED = textwrap.dedent(
    """\
    name: Driver Smoke Tests

    on:
      push:
        branches: [main]
      pull_request_target:
        paths:
          - 'ferrosa-cql/**'
      workflow_dispatch:

    jobs:
      smoke:
        name: Driver Smoke
        if: github.event_name != 'pull_request_target' || github.event.pull_request.user.login == 'bkearns'
        runs-on: ubuntu-latest
        steps:
          - run: echo "the run never started"
    """
)

FIXED = textwrap.dedent(
    """\
    name: Driver Smoke Tests

    on:
      push:
        branches: [main]
      pull_request:
        paths:
          - 'ferrosa-cql/**'
      workflow_dispatch:

    jobs:
      smoke:
        name: Driver Smoke
        if: github.event_name != 'pull_request' || github.event.pull_request.user.login == 'bkearns'
        runs-on: ubuntu-latest
        steps:
          - run: echo "hello"
    """
)

FLOW_BLOCKED = textwrap.dedent(
    """\
    name: Flow
    on: [push, pull_request_target]
    jobs:
      noop:
        runs-on: ubuntu-latest
        steps:
          - run: echo hi
    """
)

FLOW_CLEAN = textwrap.dedent(
    """\
    name: Flow
    on: [push, pull_request]
    jobs:
      noop:
        runs-on: ubuntu-latest
        steps:
          - run: echo hi
    """
)

MENTIONS_ONLY = textwrap.dedent(
    """\
    name: Mentions
    # pull_request_target is blocked, so this workflow uses pull_request.
    on:
      pull_request:
        branches: [main]
    jobs:
      noop:
        runs-on: ubuntu-latest
        if: github.event_name != 'pull_request_target'
        steps:
          - name: Explain the trigger we do not use
            run: |
              echo "pull_request_target is blocked in a public repository"
              echo "pull_request_target:" > /dev/null
    """
)

MARKED_ON_TRIGGER_LINE = textwrap.dedent(
    """\
    name: Labeler
    on:
      pull_request_target:  # pr-target-ok: labels fork PRs, allowed by policy labeler
    jobs:
      label:
        runs-on: ubuntu-latest
        steps:
          - run: echo labeling
    """
)

MARKED_ON_EVENT_LINE = textwrap.dedent(
    """\
    name: Labeler
    on:  # pr-target-ok: labels fork PRs, allowed by policy labeler
      pull_request_target:
    jobs:
      label:
        runs-on: ubuntu-latest
        steps:
          - run: echo labeling
    """
)

# A workflow whose only top-level key before `on:` also holds a mapping, to show
# the block reader restarts at a top-level key rather than at any indentation.
ENV_BEFORE_ON = textwrap.dedent(
    """\
    name: Ordered
    env:
      CARGO_TERM_COLOR: always
    on:
      push:
        branches: [main]
      pull_request_target:
        branches: [main]
    jobs:
      noop:
        runs-on: ubuntu-latest
        steps:
          - run: echo hi
    """
)


def fixture(files: dict[str, str], *, with_dir: bool = True) -> tempfile.TemporaryDirectory:
    tmp = tempfile.TemporaryDirectory()
    root = Path(tmp.name)
    if with_dir:
        (root / ".github" / "workflows").mkdir(parents=True)
        for name, body in files.items():
            (root / ".github" / "workflows" / name).write_text(body, encoding="utf-8")
    return tmp


def run_guard(root: Path) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(GUARD), str(root)], capture_output=True, text=True
    )


class GuardTest(unittest.TestCase):
    def expect(self, want: int, msg: str, files: dict[str, str], **kwargs):
        with fixture(files, **kwargs) as directory:
            got = run_guard(Path(directory))
            self.assertEqual(got.returncode, want, f"{msg}\n{got.stdout}{got.stderr}")
            return got

    def test_the_blocked_driver_smoke_trigger_is_reported_with_its_line(self):
        got = self.expect(1, "block-form trigger", {"driver-tests.yml": BLOCKED})
        self.assertIn(".github/workflows/driver-tests.yml:6", got.stderr, got.stderr)
        self.assertIn("pull_request_target:", got.stderr, got.stderr)
        # The message has to name the symptom an operator will see, because the
        # run itself shows nothing but "workflow file issue".
        self.assertIn("startup_failure", got.stderr, got.stderr)

    def test_the_pull_request_trigger_is_clean(self):
        got = self.expect(0, "pull_request only", {"driver-tests.yml": FIXED})
        self.assertIn("clean (1 workflow", got.stdout, got.stdout)

    def test_a_flow_form_trigger_is_reported(self):
        got = self.expect(1, "flow-form trigger", {"flow.yml": FLOW_BLOCKED})
        self.assertIn("flow.yml:2", got.stderr, got.stderr)

    def test_a_flow_form_without_the_trigger_is_clean(self):
        self.expect(0, "flow-form pull_request", {"flow.yml": FLOW_CLEAN})

    def test_mentions_in_code_are_not_triggers(self):
        # An `if:` test and a `run:` line name the trigger without using it.
        self.expect(0, "mentions only", {"mentions.yml": MENTIONS_ONLY})

    def test_a_marker_on_the_trigger_line_waives_it(self):
        self.expect(0, "marked trigger", {"labeler.yml": MARKED_ON_TRIGGER_LINE})

    def test_a_marker_on_the_on_line_waives_the_block(self):
        self.expect(0, "marked on: line", {"labeler.yml": MARKED_ON_EVENT_LINE})

    def test_a_marker_anywhere_else_does_not_waive_it(self):
        unmarked = BLOCKED.replace("  pull_request_target:", "  pull_request_target:  # no marker")
        marked_elsewhere = (
            unmarked.replace(
                "    jobs:", "    # pr-target-ok: this is a comment, not the trigger\n    jobs:"
            )
        )
        got = self.expect(1, "stray marker", {"driver-tests.yml": marked_elsewhere})
        self.assertIn("driver-tests.yml:6", got.stderr, got.stderr)

    def test_a_trigger_after_another_mapping_key_is_still_found(self):
        got = self.expect(1, "env before on:", {"ordered.yml": ENV_BEFORE_ON})
        self.assertIn("ordered.yml:7", got.stderr, got.stderr)

    def test_every_offending_file_is_reported(self):
        got = self.expect(
            1, "two offenders", {"a.yml": BLOCKED, "b.yaml": FLOW_BLOCKED, "c.yml": FIXED}
        )
        self.assertIn("a.yml", got.stderr, got.stderr)
        self.assertIn("b.yaml", got.stderr, got.stderr)
        self.assertNotIn("c.yml", got.stderr, got.stderr)
        reported = [l for l in got.stderr.splitlines() if l.startswith("  ")]
        self.assertEqual(len(reported), 2, got.stderr)

    def test_a_checkout_with_no_workflows_is_a_broken_scan(self):
        got = self.expect(2, "nothing to scan", {}, with_dir=False)
        self.assertIn("the scan is broken", got.stderr, got.stderr)

    def test_this_repository_uses_no_blocked_trigger(self):
        got = run_guard(REPO)
        self.assertEqual(got.returncode, 0, got.stdout + got.stderr)


if __name__ == "__main__":
    unittest.main()

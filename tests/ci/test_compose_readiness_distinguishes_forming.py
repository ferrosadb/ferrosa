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

"""Readiness must tell "still forming" apart from "failed to form".

The production compose overlay waits on `GET /readyz` for each node. Ferrosa's
probe already answers that question precisely: `503` carries
`waiting_for: "raft_leader"` while a node has no leader yet, and only a genuinely
broken node reports `consensus_runtime`, `background_tasks`, `listeners` or
unreadable commit-log mutations.

The readiness loop discarded that distinction. `curl -sf` fails on any non-2xx
and prints nothing, so a node that was still legitimately electing looked exactly
like a node whose consensus runtime had died -- and the only outcome available to
the loop was "did not report ready within N seconds", after burning the WHOLE
budget on a node that had already said why it was waiting.

That is the load-dependent CI red: on a loaded runner formation legitimately
exceeds the deadline, the node fails loud and correctly, and the job goes red for
a reason unrelated to the change under test.
"""

import subprocess
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "secure-compose-smoke.sh"

# A stub `curl` that replays a scripted sequence of (status, body) pairs and
# emits exactly what `curl -w '\n%{http_code}'` emits: the body, a newline, then
# the status. Written as a file so the shell quoting is unambiguous.
STUB_CURL = r"""#!/usr/bin/env bash
case "$*" in
  *readyz*https*|*https*readyz*) ;;
  *) exit 0 ;;
esac
idx=$(cat "$STUB_INDEX")
n=$(wc -l < "$STUB_RESPONSES" | tr -d ' ')
[[ "$idx" -ge "$n" ]] && idx=$((n - 1))
echo "$idx" >> "$STUB_CALLS"
line=$(sed -n "$((idx + 1))p" "$STUB_RESPONSES")
echo "$((idx + 1))" > "$STUB_INDEX"
body="${line#*	}"
status="${line%%	*}"
printf '%s' "$body"
printf '\n%s\n' "$status"
"""


def readiness_section():
    """The readiness loop, from its heading to the next `# ──` section."""
    text = SCRIPT.read_text(encoding="utf-8")
    start = text.index("# ── readiness over HTTPS")
    rest = text[start:]
    end = rest.find("# ──", 10)
    return rest if end == -1 else rest[:end]


class ReadinessDistinguishesForming(unittest.TestCase):
    def setUp(self):
        self.section = readiness_section()

    def test_a_forming_node_is_not_reported_as_a_failure(self):
        """`waiting_for: raft_leader` must be recognised and waited out, not fatal."""
        self.assertIn(
            "raft_leader",
            self.section,
            "the readiness loop must read `waiting_for` and treat `raft_leader` as "
            "'still forming' rather than as a failure; without it a slow-but-forming "
            "cluster is indistinguishable from a dead one",
        )

    def test_a_broken_node_fails_before_the_budget_is_spent(self):
        """A node that says WHY it is broken must end the wait at once.

        Otherwise the diagnostic is only discovered after the full budget, and the
        job reports a timeout instead of the reason the node gave.
        """
        self.assertRegex(
            self.section,
            r"(consensus_runtime|background_tasks|waiting_for)",
            "the loop must act on a non-forming `waiting_for` value immediately; "
            "waiting out the whole budget on a node that already named its fault "
            "reports a timeout where the node reported a cause",
        )


class TheLoopActuallyWaitsAndFails(unittest.TestCase):
    """The section containing the right words is not the same as the loop behaving.

    The readiness loop is extracted and run against a stub `curl` and a stub
    runtime, so both directions are proved: a forming node is waited out, and a
    node that names a real fault ends the wait immediately.
    """

    def run_loop(self, responses):
        """Run the loop with a scripted `/readyz`; return (output, exit, polls)."""
        section = readiness_section()
        work = Path(tempfile.mkdtemp())
        (work / "curl").write_text(STUB_CURL, encoding="utf-8")
        (work / "curl").chmod(0o755)
        (work / "runtime").write_text("#!/usr/bin/env bash\necho running\n", encoding="utf-8")
        (work / "runtime").chmod(0o755)
        # A trailing newline is required: the stub sizes the file with `wc -l`,
        # which counts newlines, so a file without one reads as zero lines and
        # the stub replays nothing. That is a fixture bug, not a product one.
        (work / "responses").write_text(
            "".join(f"{status}\t{body}\n" for status, body in responses), encoding="utf-8"
        )
        (work / "index").write_text("0", encoding="utf-8")
        (work / "calls").write_text("", encoding="utf-8")

        script = work / "loop.sh"
        script.write_text(
            "#!/usr/bin/env bash\n"
            "set -u\n"
            'log() { echo "$*"; }\n'
            "ready_secs=30\n"
            "project=p\n"
            'runtime="$PWD/runtime"\n'
            # Run one node. `sleep 3` is kept: it is what advances `SECONDS`, so
            # replacing it made the deadline fire immediately — a fixture that
            # removed the very mechanism under test. A short budget instead keeps
            # the run fast without changing how the loop waits.
            + section.replace(
                "for pair in node1:9090 node2:9091 node3:9092;", "for pair in node1:9090;"
            ),
            encoding="utf-8",
        )
        script.chmod(0o755)
        proc = subprocess.run(
            ["bash", str(script)],
            capture_output=True,
            text=True,
            cwd=str(work),
            env={
                "PATH": f"{work}:/usr/bin:/bin",
                "SECONDS": "0",
                "STUB_RESPONSES": str(work / "responses"),
                "STUB_INDEX": str(work / "index"),
                "STUB_CALLS": str(work / "calls"),
            },
        )
        calls = (work / "calls").read_text(encoding="utf-8").split()
        return proc.stdout + proc.stderr, proc.returncode, len(calls) - 1 if calls else -1

    def test_a_forming_node_is_waited_out_and_then_accepted(self):
        out, code, polls = self.run_loop(
            [
                ("503", '{"ready":false,"waiting_for":"raft_leader","detail":"no leader yet"}'),
                ("503", '{"ready":false,"waiting_for":"raft_leader","detail":"no leader yet"}'),
                ("200", '{"ready":true}'),
            ]
        )
        self.assertEqual(code, 0, f"a forming cluster must become ready, got: {out}")
        self.assertGreaterEqual(polls, 2, f"it must keep polling while still forming: {out}")

    def test_a_node_that_names_a_real_fault_fails_at_once(self):
        out, code, polls = self.run_loop(
            [("503", '{"ready":false,"waiting_for":"consensus_runtime","detail":"failed"}')]
        )
        self.assertNotEqual(code, 0, "a dead consensus runtime must fail the job")
        self.assertIn("consensus_runtime", out, "it must name the fault the node reported")
        self.assertEqual(polls, 0, "it must not spend the budget on a node that said what is wrong")


if __name__ == "__main__":
    unittest.main()

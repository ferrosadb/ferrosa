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

import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "install-smoke.yml"


def jobs_routed_to_self_hosted(workflow: str) -> list[str]:
    """Names of the jobs whose ROUTING — not prose — names a self-hosted runner.

    Reads `runs-on:` and `runner:` values only. An earlier version searched the
    whole job block for the string "self-hosted", and when this workflow moved
    to hosted runners it kept passing on the strength of a COMMENT that still
    mentioned them: a test written to notice that nothing routes to self-hosted
    any more, satisfied by prose about self-hosted. Match on the routing lines,
    so the answer cannot come from a comment.
    """
    names = []
    for block in re.split(r"\n  (?=[a-z][a-z0-9_-]*:\n)", workflow):
        header = block.split(":", 1)[0].strip()
        if not header:
            continue
        routes = re.findall(r"^\s*(?:runs-on|runner):\s*(.+)$", block, re.M)
        if any("self-hosted" in r for r in routes):
            names.append(header)
    return names


class InstallSmokeWorkflowTest(unittest.TestCase):
    # These jobs are labelled `ubuntu-latest`/`macos-14` by their matrix `os:`
    # key, but that is a DISPLAY NAME. The `runner:` key routes them to
    # self-hosted machines, and a self-hosted machine is not a fresh hosted
    # image: it may have no passwordless sudo, and it already carries the
    # toolchain from the last build.
    #
    # Running the hosted-image install line blindly failed the Linux tarball
    # build in 10 seconds, before any compilation, on every run after builds
    # were routed here — while the identical line kept passing in the jobs that
    # really do use `runs-on: ubuntu-latest`. The `os:` label is exactly what
    # makes that easy to misread.
    #
    # Test list:
    # - [x] A dependency install never assumes passwordless sudo is available.
    # - [x] It is skipped when the tool is already present.
    # - [x] A runner that has neither says which machine and what to install.

    def test_dependency_install_does_not_assume_passwordless_sudo(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")

        # No precondition on self-hosted routing any more: ferrosa is public,
        # and GitHub does not offer self-hosted runners to a public repo's
        # workflows at an arbitrary ref, so these jobs were moved to hosted
        # runners. The guard below is kept regardless — it costs nothing on a
        # hosted runner, where `sudo -n` simply succeeds, and it is what makes
        # this workflow safe to point back at a self-hosted box later.
        self.assertEqual(
            jobs_routed_to_self_hosted(workflow),
            [],
            "these jobs are expected to run on HOSTED runners while ferrosa is "
            "public; if they have been pointed back at self-hosted, confirm the "
            "ref constraint no longer bites before trusting this workflow",
        )

        bare_sudo = re.findall(r"^\s*run: sudo apt-get .*$", workflow, re.MULTILINE)
        self.assertEqual(
            bare_sudo,
            [],
            "a one-line `run: sudo apt-get ...` assumes a hosted image. On a "
            "self-hosted runner without passwordless sudo it fails before any "
            "build step, and the only diagnostic is apt's. Guard it with "
            "`sudo -n true` and fall back to a message naming the machine. "
            f"Found: {bare_sudo}",
        )

    def test_dependency_install_is_skipped_when_already_present(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")

        installs = workflow.count("- name: Install capnproto")
        self.assertGreater(installs, 0, "expected at least one capnproto step")
        self.assertEqual(
            workflow.count("if command -v capnp >/dev/null 2>&1; then"),
            installs,
            "every capnproto step must short-circuit when capnp is already on "
            "the box. A self-hosted runner keeps what the last build installed, "
            "so re-installing it is pure latency and one more thing to fail.",
        )

    def test_a_runner_that_cannot_install_says_which_machine_and_what_to_do(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")

        self.assertIn(
            "RUNNER_NAME",
            workflow,
            "the failure must name the runner. 'apt-get failed' on a fleet of "
            "self-hosted machines does not say which one to go fix.",
        )
        self.assertIn(
            "sudo apt-get install -y capnproto",
            workflow,
            "the failure must state the command that fixes it, so the person "
            "reading the log does not have to work it out",
        )


if __name__ == "__main__":
    unittest.main()

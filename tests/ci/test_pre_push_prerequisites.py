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

"""Execute the CI mirror's setup boundary with observed external commands.

The all-features CQL test needs the same ASC bundle CI builds. These doubles
observe setup order and failure propagation; actual ASC compilation is tested
by the workspace test against a bundle produced by the real pinned builder.
"""

import re
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MIRROR = ROOT / "scripts/pre-push-mirror-ci.sh"


class PrePushPrerequisitesTest(unittest.TestCase):
    def run_mirror(self, supplied=False, build_failure=False, pushed=None, git_lines=None):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            calls = tmp / "calls"
            shim = '''#!/usr/bin/env python3
import json, os, sys
from pathlib import Path
kind = Path(sys.argv[0]).name
bundle = os.environ.get("FERROSA_ASC_BUNDLE", "")
with open(os.environ["MIRROR_CALLS"], "a") as out:
    out.write(json.dumps([kind, bundle, sys.argv[1:]]) + "\\n")
if kind == "bash":
    assert sys.argv[1] == "ferrosa-udf/examples/asc-poc/build-bundle.sh", sys.argv
    assert sys.argv[2] == bundle, sys.argv
    if os.environ["MIRROR_BUILD_FAILURE"] == "1":
        sys.exit(23)
    Path(bundle).write_text("observed compiler artifact")
else:
    assert bundle and Path(bundle).stat().st_size > 0, "cargo ran before ASC setup"
'''
            for name in ("bash", "cargo"):
                p = tmp / name
                p.write_text(shim)
                p.chmod(0o755)
            env = {**os.environ, "PATH": f"{tmp}{os.pathsep}{os.environ['PATH']}",
                   "TMPDIR": str(tmp), "MIRROR_CALLS": str(calls),
                   "MIRROR_BUILD_FAILURE": str(int(build_failure))}
            env.pop("FERROSA_ASC_BUNDLE", None)
            env.pop("FERROSA_SKIP_PREPUSH", None)
            env.pop("FERROSA_PREPUSH_ALL", None)
            env.pop("PRE_COMMIT_FROM_REF", None)
            env.pop("PRE_COMMIT_TO_REF", None)
            if pushed:
                env["PRE_COMMIT_FROM_REF"], env["PRE_COMMIT_TO_REF"] = pushed
            if supplied:
                p = tmp / "provided.mjs"
                p.write_text("provided compiler artifact")
                env["FERROSA_ASC_BUNDLE"] = str(p)
            # git calls a pre-push hook with the remote's name and URL.
            args = [] if git_lines is None else ["origin", "https://example.invalid/r.git"]
            proc = subprocess.run(["/bin/bash", str(MIRROR), *args], cwd=ROOT,
                                  input=git_lines, env=env, capture_output=True, text=True, timeout=10)
            events = [json.loads(s) for s in calls.read_text().splitlines()] if calls.exists() else []
            cleaned = not events or not Path(events[0][1]).exists()
            return proc, events, cleaned

    def test_builds_and_exports_the_bundle_before_running_tests_then_cleans_it(self):
        proc, calls, cleaned = self.run_mirror()
        self.assertEqual(0, proc.returncode, proc.stdout + proc.stderr)
        self.assertEqual(["bash", "cargo"], [c[0] for c in calls], calls)
        self.assertEqual(calls[0][1], calls[1][1])
        self.assertTrue(cleaned, calls)

    def test_without_a_pushed_range_the_whole_workspace_is_tested(self):
        proc, calls, _ = self.run_mirror(supplied=True)
        self.assertEqual(0, proc.returncode, proc.stdout + proc.stderr)
        self.assertIn("--workspace", calls[0][2])

    def test_a_push_that_changes_no_crate_runs_no_tests_and_says_so(self):
        proc, calls, _ = self.run_mirror(supplied=True, pushed=("HEAD", "HEAD"))
        self.assertEqual(0, proc.returncode, proc.stdout + proc.stderr)
        self.assertEqual([], calls)
        self.assertIn("changes no crate", proc.stdout)

    def test_gits_own_hook_call_is_scoped_by_the_refs_on_stdin(self):
        head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, check=True,
                              capture_output=True, text=True).stdout.strip()
        proc, calls, _ = self.run_mirror(
            supplied=True, git_lines=f"refs/heads/x {head} refs/heads/x {head}\n")
        self.assertEqual(0, proc.returncode, proc.stdout + proc.stderr)
        self.assertEqual([], calls)
        self.assertIn("changes no crate", proc.stdout)

    def test_gits_own_hook_call_without_refs_stops_the_push(self):
        proc, calls, _ = self.run_mirror(supplied=True, git_lines="")
        self.assertNotEqual(0, proc.returncode)
        self.assertEqual([], calls)

    def test_a_range_git_cannot_read_stops_the_push(self):
        proc, calls, _ = self.run_mirror(supplied=True, pushed=("no-such-ref", "HEAD"))
        self.assertNotEqual(0, proc.returncode)
        self.assertEqual([], calls)

    def test_a_push_leaves_out_only_the_crates_pr_ci_excludes(self):
        suite = (ROOT / "scripts/ci/pr-test-suite.sh").read_text()
        excluded = re.findall(r"--exclude (\S+?)\)?(?=\s)", re.search(r"(?m)^SELECTION=.*\n", suite).group(0))
        left_out = re.search(r"(?m)^\s+(ferrosa-[-\w |]+)\) echo \"pre-push: \$crate changed", MIRROR.read_text())
        self.assertTrue(excluded)
        self.assertEqual([c.strip() for c in left_out.group(1).split("|")], excluded)

    def test_live_s3_archive_is_excluded_from_credential_free_lanes(self):
        # The S3 test lives inline in the cluster library, outside the generic
        # guard's integration-target discovery. It must never use CI credentials
        # implicitly or fail a credential-free all-features run.
        skip = "--skip strict_pair_live_s3_ack_replays_exact_mutation"
        for lane in ("scripts/ci/pr-test-suite.sh",  # ci.yml's PR test shards
                     ".github/workflows/nightly-fuzz.yml",
                     "scripts/pre-push-mirror-ci.sh"):
            with self.subTest(lane=lane):
                self.assertTrue(skip in (ROOT / lane).read_text(), f"{lane} must exclude the opt-in S3 test")

    def test_reuses_an_explicit_bundle(self):
        proc, calls, _ = self.run_mirror(supplied=True)
        self.assertEqual(0, proc.returncode, proc.stdout + proc.stderr)
        self.assertEqual(["cargo"], [c[0] for c in calls])

    def test_build_failure_prevents_tests_and_preserves_the_error(self):
        proc, calls, cleaned = self.run_mirror(build_failure=True)
        self.assertEqual(23, proc.returncode, proc.stdout + proc.stderr)
        self.assertEqual(["bash"], [c[0] for c in calls])
        self.assertTrue(cleaned, calls)


if __name__ == "__main__":
    unittest.main()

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

"""Contract tests for .github/workflows/driver-tests.yml.

Unittest style, not pytest functions: `fmt` (a required check) runs this file,
and nothing in CI installs pytest. The assertions were pytest-style functions
until now, which meant no job collected them.
"""

import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "driver-tests.yml"


def read_workflow() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


class DriverSmokeWorkflowTest(unittest.TestCase):
    def test_driver_smoke_triggers_on_pull_request_not_the_blocked_trigger(self):
        # GitHub refuses to start `pull_request_target` in a public repository, and
        # the refusal is a run with zero jobs and no log. The suite needs no secrets
        # and no write token, so it must use `pull_request` (run 47230297095).
        workflow = read_workflow()
        on_block = workflow.split("\non:\n", 1)[1].split("\nenv:\n", 1)[0]

        self.assertNotIn("pull_request_target:", on_block)
        self.assertIn("  pull_request:\n", on_block)
        # The path filter is what keeps docs-only PRs out of the matrix.
        self.assertIn("    paths:\n", on_block)

    def test_driver_smoke_author_gate_is_written_for_the_pull_request_event(self):
        workflow = read_workflow()
        gate = workflow.split("    if: ", 1)[1].split("\n", 1)[0]

        self.assertTrue(gate.startswith("github.event_name != 'pull_request' ||"), gate)
        self.assertIn("github.event.pull_request.user.login == 'bkearns'", gate)

    def test_driver_smoke_checks_out_and_tags_the_pull_request_head(self):
        # ci.yml publishes the node image under the PR head SHA; `github.sha` on a
        # pull_request run is the merge commit, so both must name the head.
        workflow = read_workflow()
        head = "${{ github.event.pull_request.head.sha || github.sha }}"

        self.assertIn(f"          ref: {head}", workflow)
        self.assertIn(f"ferrosa-test-node:{head}", workflow)

    def test_driver_smoke_is_fail_loud(self):
        # C8 (Full CQL Driver Compatibility) is complete: the driver smoke step must
        # be fail-loud (no continue-on-error) so a driver regression fails the build.
        # See specs/coverage/driver-compat-c8.md.
        workflow = read_workflow()
        run_all_step = workflow.split("- name: Run all language driver smoke tests", 1)[1]
        run_all_step = run_all_step.split("\n\n", 1)[0]

        self.assertIn("bash tests/drivers/run-all.sh", run_all_step)
        self.assertNotIn("continue-on-error: true", run_all_step)

    def test_driver_smoke_harness_output_is_teed_to_uploaded_artifact(self):
        workflow = read_workflow()
        run_all_step = workflow.split("- name: Run all language driver smoke tests", 1)[1]
        run_all_step = run_all_step.split("\n\n", 1)[0]

        self.assertIn("mkdir -p /tmp/driver-logs", run_all_step)
        self.assertIn(
            "bash tests/drivers/run-all.sh 2>&1 | tee /tmp/driver-logs/run-all.log",
            run_all_step,
        )
        self.assertIn("exit \"${PIPESTATUS[0]}\"", run_all_step)

    def test_driver_smoke_failure_logs_are_uploaded_when_harness_fails(self):
        workflow = read_workflow()

        self.assertIn("- name: Collect driver test logs on failure", workflow)
        self.assertIn("- name: Upload driver test logs on failure", workflow)
        self.assertIn("if: failure()", workflow)
        self.assertIn("path: /tmp/driver-logs/", workflow)


JAVA_DIR = REPO_ROOT / "tests" / "drivers" / "java"
MVN_RETRY = JAVA_DIR / "mvn-retry.sh"


class JavaTestsMavenFetchTest(unittest.TestCase):
    """t_ad5a827d: one failed Maven Central fetch turned PR #711's Driver Smoke red."""

    def test_the_maven_repository_is_cached_between_runs(self):
        workflow = read_workflow()
        restore = workflow.split("- name: Restore the java-tests Maven repository", 1)[1]
        restore = restore.split("\n\n", 1)[0]
        self.assertIn("uses: actions/cache@", restore)
        self.assertIn("path: tests/drivers/java/m2-seed", restore)
        self.assertIn("hashFiles('tests/drivers/java/pom.xml'", restore)

        save = workflow.split("- name: Save the java-tests Maven repository for the cache", 1)[1]
        save = save.split("\n\n", 1)[0]
        self.assertIn("steps.m2-cache.outputs.cache-hit != 'true'", save)
        self.assertIn("ferrosa-driver-java-tests:latest", save)
        self.assertNotIn("|| true", save)

        compose = (REPO_ROOT / "tests" / "drivers" / "docker-compose.drivers.yml").read_text()
        self.assertIn("image: ferrosa-driver-java-tests:latest", compose)
        dockerfile = (JAVA_DIR / "Dockerfile").read_text()
        self.assertIn("COPY m2-seed/ /root/.m2/repository/", dockerfile)

    def test_the_image_build_never_looks_a_plugin_up_by_prefix(self):
        dockerfile = (JAVA_DIR / "Dockerfile").read_text()
        runs = [line for line in dockerfile.splitlines() if line.startswith("RUN ")]
        self.assertEqual(
            runs,
            [
                "RUN bash mvn-retry.sh -q "
                "org.apache.maven.plugins:maven-dependency-plugin:3.6.1:go-offline",
                "RUN bash mvn-retry.sh -q compile",
            ],
            "every Maven step goes through mvn-retry.sh, with no prefix lookup",
        )
        pom = (JAVA_DIR / "pom.xml").read_text()
        managed = pom.split("<pluginManagement>", 1)[1].split("</pluginManagement>", 1)[0]
        for plugin in ("maven-resources-plugin", "maven-compiler-plugin", "maven-dependency-plugin"):
            self.assertIn(f"<artifactId>{plugin}</artifactId>", managed)
        self.assertEqual(managed.count("<artifactId>"), managed.count("<version>"))

    def _run_with_fake_mvn(self, script: str, attempts: int = 3):
        import os
        import subprocess
        import tempfile

        with tempfile.TemporaryDirectory() as bindir:
            fake = Path(bindir) / "mvn"
            fake.write_text("#!/usr/bin/env bash\n" + script)
            fake.chmod(0o755)
            env = dict(os.environ)
            env.update(
                PATH=f"{bindir}:{env['PATH']}",
                MVN_ATTEMPTS=str(attempts),
                MVN_RETRY_DELAY="0",
                FAKE_STATE=str(Path(bindir) / "calls"),
            )
            return subprocess.run(
                ["bash", str(MVN_RETRY), "-q", "compile"],
                capture_output=True,
                text=True,
                env=env,
                check=False,
            )

    def test_a_fetch_failure_on_every_attempt_names_itself(self):
        r = self._run_with_fake_mvn(
            'echo "[ERROR] No plugin found for prefix \'dependency\' in the current project"\n'
            "exit 1\n"
        )
        self.assertEqual(r.returncode, 1)
        self.assertIn("FETCH FAILURE: Maven Central fetch failed on all 3 attempts", r.stderr)
        self.assertIn("No plugin found for prefix", r.stderr)

    def test_a_fetch_failure_that_clears_is_retried_and_logged(self):
        r = self._run_with_fake_mvn(
            'n=$(cat "$FAKE_STATE" 2>/dev/null || echo 0); echo $((n+1)) > "$FAKE_STATE"\n'
            'if [ "$n" -eq 0 ]; then echo "Could not transfer metadata"; exit 1; fi\n'
            "echo BUILD SUCCESS\n"
        )
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("fetch failed on attempt 1 of 3", r.stderr)
        self.assertIn("succeeded on attempt 2 of 3", r.stdout)

    def test_a_build_error_is_not_retried(self):
        r = self._run_with_fake_mvn(
            'n=$(cat "$FAKE_STATE" 2>/dev/null || echo 0); echo $((n+1)) > "$FAKE_STATE"\n'
            'echo "[ERROR] COMPILATION ERROR: cannot find symbol"; exit 1\n'
        )
        self.assertEqual(r.returncode, 1)
        self.assertIn("not a fetch failure; not retrying", r.stderr)
        self.assertNotIn("FETCH FAILURE", r.stderr)


if __name__ == "__main__":
    unittest.main()

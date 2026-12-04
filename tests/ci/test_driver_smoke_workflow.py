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


if __name__ == "__main__":
    unittest.main()

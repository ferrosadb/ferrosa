"""Every scheduled workflow reports its own failure, and its own absence.

A scheduled run that goes red is a dot on a page nobody watches. Most of the
nightlies had no signal at all (specs/ci-speed in ferrosa-suite, F0), so each
one now ends in an `alert` job that calls scheduled-failure-alert.yml, which
keeps one open issue per workflow. scheduled-workflows-ran.yml covers the runs
that never start.
"""

import datetime as dt
import importlib.util
import re
import unittest
from pathlib import Path

from tests.ci.test_ci_cache_workflow import jobs

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
ALERT = "scheduled-failure-alert.yml"
USES = f"uses: ./.github/workflows/{ALERT}"


def load_checker():
    path = REPO_ROOT / "scripts" / "ci" / "check-scheduled-workflows-ran.py"
    spec = importlib.util.spec_from_file_location("check_scheduled_workflows_ran", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def scheduled():
    found = {}
    for path in sorted(WORKFLOWS.glob("*.yml")):
        text = path.read_text(encoding="utf-8")
        if re.search(r"(?m)^  schedule:", text.split("\njobs:\n", 1)[0]):
            found[path.name] = text
    return found


class EveryScheduledWorkflowAlerts(unittest.TestCase):
    def test_there_are_scheduled_workflows(self):
        self.assertGreaterEqual(len(scheduled()), 10, "the schedule parser found too few; it is wrong")

    def test_each_has_an_alert_job_that_needs_every_other_job(self):
        for name, text in scheduled().items():
            all_jobs = jobs(text)
            self.assertIn("alert", all_jobs, f"{name} has a schedule but no `alert` job")
            alert = all_jobs["alert"]
            self.assertIn(USES, alert, name)
            others = set(all_jobs) - {"alert"}
            needs = re.search(r"(?m)^    needs: \[(.*)\]$", alert)
            self.assertIsNotNone(needs, f"{name}: alert must list its needs")
            self.assertEqual(
                {n.strip() for n in needs.group(1).split(",")}, others,
                f"{name}: alert must need every job, or a failure in one it skips goes unreported",
            )
            self.assertIn(
                "if: (failure() || cancelled()) && github.event_name == 'schedule'", alert, name
            )
            self.assertIn("issues: write", alert, name)
            self.assertIn("needs-json: ${{ toJSON(needs) }}", alert, name)


class TheAlertFilesOneIssuePerWorkflowAndFailsLoud(unittest.TestCase):
    def setUp(self):
        self.text = (WORKFLOWS / ALERT).read_text(encoding="utf-8")

    def test_it_is_only_callable(self):
        triggers = self.text.split("\njobs:\n", 1)[0]
        self.assertIn("workflow_call:", triggers)
        self.assertNotIn("pull_request", triggers)

    def test_it_reuses_the_open_issue_for_the_workflow(self):
        self.assertIn('title="Scheduled workflow failing: ${WORKFLOW}"', self.text)
        self.assertIn("gh issue list --state open --label scheduled-failure", self.text)
        self.assertIn('gh issue comment "$number"', self.text)
        self.assertIn('gh issue create --title "$title" --label scheduled-failure', self.text)

    def test_a_failure_to_file_fails_the_job(self):
        self.assertIn("set -euo pipefail", self.text)
        self.assertNotIn("|| true", self.text)
        self.assertNotIn("|| echo", self.text)
        self.assertNotIn("continue-on-error", self.text)


class TheRanCheckCoversEverySchedule(unittest.TestCase):
    def setUp(self):
        self.checker = load_checker()

    def test_daily_gets_two_days_and_weekly_eight(self):
        self.assertEqual(self.checker.allowed_gap("0 3 * * *"), dt.timedelta(days=2))
        self.assertEqual(self.checker.allowed_gap("40 9 * * 1"), dt.timedelta(days=8))

    def test_an_unknown_schedule_shape_is_refused_not_guessed(self):
        with self.assertRaises(ValueError):
            self.checker.allowed_gap("0 3 1 * *")
        with self.assertRaises(ValueError):
            self.checker.allowed_gap("0 3 * *")

    def test_it_checks_every_scheduled_workflow(self):
        self.assertEqual(set(self.checker.scheduled_workflows()), set(scheduled()))

    def test_it_runs_daily_and_alerts_on_itself(self):
        text = (WORKFLOWS / "scheduled-workflows-ran.yml").read_text(encoding="utf-8")
        self.assertIn("cron: '0 12 * * *'", text)
        self.assertIn("actions: read", text)
        self.assertIn("check-scheduled-workflows-ran.py", text)


if __name__ == "__main__":
    unittest.main()

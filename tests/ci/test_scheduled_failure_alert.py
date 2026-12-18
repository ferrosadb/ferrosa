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
        self.assertIn("label_args=(--label scheduled-failure)", self.text)
        self.assertIn('gh issue create --title "$title" "${label_args[@]}"', self.text)

    def filing_step(self):
        import yaml
        steps = yaml.safe_load(self.text)["jobs"]["file-issue"]["steps"]
        return steps, next(s for s in steps if s["name"] == "Open or update the issue for this workflow")

    def test_a_failure_to_file_fails_the_job(self):
        steps, filing = self.filing_step()
        self.assertIn("set -euo pipefail", filing["run"])
        self.assertNotIn("|| true", filing["run"])
        self.assertNotIn("|| echo", filing["run"])
        self.assertNotIn("continue-on-error", filing)
        # Only the log download may fail without failing the job, and when it
        # does the issue says so and the step warns.
        lenient = [s["name"] for s in steps if s.get("continue-on-error")]
        self.assertEqual(lenient, ["Download the run's logs"])
        self.assertIn("::warning::artifact ${LOG_ARTIFACT} could not be downloaded", filing["run"])
        self.assertIn("so no logs are attached", filing["run"])

    def test_the_detail_reaches_the_issue_and_every_comment(self):
        _, filing = self.filing_step()
        self.assertEqual(filing["env"]["DETAILS"], "${{ inputs.details }}")
        run = filing["run"]
        self.assertIn('gh issue comment "$number" --body "$(printf \'Failed again. %s%s\\n\' "$line" "${extra:+', run)
        create = run[run.index("gh issue create"):]
        self.assertIn("${extra:+", create)


class TheFilingScriptRuns(unittest.TestCase):
    """Run the filing step against a stub `gh` that records what it was asked to do."""

    def run_step(self, existing="", logs=None, log_files="", outcome="success", labels="bug,testing",
                 label_names=""):
        import json, os, subprocess, tempfile, yaml
        text = (WORKFLOWS / ALERT).read_text(encoding="utf-8")
        steps = yaml.safe_load(text)["jobs"]["file-issue"]["steps"]
        run = next(s for s in steps if s["name"] == "Open or update the issue for this workflow")["run"]
        work = Path(tempfile.mkdtemp())
        self.addCleanup(__import__("shutil").rmtree, work)
        bin_dir = work / "bin"
        bin_dir.mkdir()
        (bin_dir / "gh").write_text(
            '#!/usr/bin/env python3\nimport json,os,sys\n'
            'open(os.environ["GH_LOG"],"a").write(json.dumps(sys.argv[1:])+"\\n")\n'
            'if sys.argv[1:3]==["issue","list"]: print(os.environ.get("EXISTING",""))\n'
            'if sys.argv[1:3]==["label","list"]: print("\\n".join(filter(None, os.environ.get("LABEL_NAMES","").split(","))))\n')
        (bin_dir / "gh").chmod(0o755)
        for rel, content in (logs or {}).items():
            path = work / "alert-logs" / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "GH_LOG": str(work / "gh.log"),
               "EXISTING": existing, "LABEL_NAMES": label_names, "WORKFLOW": "Nightly X", "GITHUB_SHA": "0123456789abcdef",
               "RUN_URL": "https://example.invalid/run/1", "DETAILS": "What failed.",
               "LABELS": labels, "LOG_ARTIFACT": "x-logs" if logs is not None else "",
               "LOG_FILES": log_files, "LOGS_OUTCOME": outcome,
               "NEEDS_JSON": json.dumps({"a": {"result": "failure"}, "b": {"result": "success"}})}
        done = subprocess.run(["bash", "-c", run], cwd=work, env=env, capture_output=True, text=True)
        calls = [json.loads(l) for l in (work / "gh.log").read_text().splitlines()]
        return done, calls

    def test_a_first_failure_opens_one_labelled_issue_with_the_logs(self):
        done, calls = self.run_step(logs={"sim.log": "head\n" + "y" * 4000 + "\nTAIL", "b/c.log": "c"})
        self.assertEqual(done.returncode, 0, done.stderr)
        create = next(c for c in calls if c[:2] == ["issue", "create"])
        self.assertEqual([create[i + 1] for i, a in enumerate(create) if a == "--label"],
                         ["scheduled-failure", "bug", "testing"])
        body = create[create.index("--body") + 1]
        self.assertIn("What failed.", body)
        self.assertIn("a (failure)", body)
        self.assertIn("### sim.log (last 3,000 characters)", body)
        self.assertIn("TAIL", body)
        self.assertNotIn("head", body)
        self.assertIn("### b/c.log", body)
        self.assertIn("::error::Nightly X failed on its schedule", done.stdout)

    def test_a_later_failure_comments_with_the_detail(self):
        done, calls = self.run_step(existing="42", logs={"t.log": "x"}, log_files="t.log missing.log")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertFalse(any(c[:2] == ["issue", "create"] for c in calls))
        comment = next(c for c in calls if c[:2] == ["issue", "comment"])
        body = comment[comment.index("--body") + 1]
        self.assertTrue(body.startswith("Failed again. Run https://example.invalid/run/1"))
        self.assertIn("What failed.", body)
        self.assertIn("### t.log", body)
        self.assertIn("### missing.log\nNot in the `x-logs` artifact.", body)

    def test_a_label_the_repo_lacks_is_created_before_filing(self):
        # The Elle cert's alert names `correctness`, a label this repo never
        # created. gh refuses to file with an unknown label, so the alert job
        # failed instead of reporting the Elle failure (run 49485183126).
        done, calls = self.run_step(labels="bug,correctness", label_names="bug,testing")
        self.assertEqual(done.returncode, 0, done.stderr)
        created = [c[2] for c in calls if c[:2] == ["label", "create"] and c[2] != "scheduled-failure"]
        self.assertEqual(created, ["correctness"])
        create = next(c for c in calls if c[:2] == ["issue", "create"])
        self.assertEqual([create[i + 1] for i, a in enumerate(create) if a == "--label"],
                         ["scheduled-failure", "bug", "correctness"])

    def test_missing_logs_are_said_in_the_issue(self):
        done, calls = self.run_step(logs={}, outcome="failure")
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("::warning::artifact x-logs could not be downloaded", done.stdout)
        create = next(c for c in calls if c[:2] == ["issue", "create"])
        self.assertIn("The run left no `x-logs` artifact", create[create.index("--body") + 1])

    def test_a_gh_failure_fails_the_step(self):
        import os
        done, _ = self.run_step()
        self.assertEqual(done.returncode, 0)
        old = os.environ.get("PATH")
        # A gh that exits non-zero on create must fail the job.
        import subprocess, tempfile, yaml
        text = (WORKFLOWS / ALERT).read_text(encoding="utf-8")
        run = next(s for s in yaml.safe_load(text)["jobs"]["file-issue"]["steps"]
                   if s["name"] == "Open or update the issue for this workflow")["run"]
        work = Path(tempfile.mkdtemp())
        (work / "gh").write_text('#!/bin/sh\n[ "$2" = create ] && exit 4\nexit 0\n')
        (work / "gh").chmod(0o755)
        env = {**os.environ, "PATH": f"{work}:{old}", "WORKFLOW": "W", "GITHUB_SHA": "0" * 12,
               "RUN_URL": "u", "DETAILS": "", "LABELS": "", "LOG_ARTIFACT": "", "LOG_FILES": "",
               "LOGS_OUTCOME": "", "NEEDS_JSON": "{}"}
        failed = subprocess.run(["bash", "-c", run], cwd=work, env=env, capture_output=True, text=True)
        self.assertEqual(failed.returncode, 4)


class NoWorkflowFilesItsOwnIssue(unittest.TestCase):
    # nightly-fuzz, nightly-sim, jepsen-multi-dc, the Elle cert and lean-specs each filed their own
    # issue as well, so one red night opened two. The alert is the one filer; a
    # workflow's own text goes through its `details`, `labels` and `log-artifact`.
    def test_only_the_alert_files_issues(self):
        for path in sorted(WORKFLOWS.glob("*.yml")):
            if path.name == ALERT:
                continue
            text = path.read_text(encoding="utf-8")
            for filer in ("gh issue create", "gh issue comment", "issues.create", "issues.createComment"):
                self.assertNotIn(filer, text, f"{path.name} files its own issue ({filer})")

    def test_only_alert_jobs_hold_issues_write(self):
        for name, text in scheduled().items():
            grant = re.compile(r"(?m)^\s*issues: write\s*$")
            head = text.split("\njobs:\n", 1)[0]
            self.assertIsNone(grant.search(head), f"{name}: issues: write belongs to the alert job")
            for job, body in jobs(text).items():
                if job != "alert":
                    self.assertIsNone(grant.search(body), f"{name}:{job}")

    def test_the_old_filers_detail_moved_into_the_alert(self):
        texts = scheduled()
        self.assertIn("log-artifact: sim-logs", jobs(texts["nightly-sim.yml"])["alert"])
        self.assertIn("labels: correctness", jobs(texts["elle-strict-serializable-nightly.yml"])["alert"])
        self.assertIn("proptest-regressions", jobs(texts["nightly-fuzz.yml"])["alert"])
        multi_dc = jobs(texts["jepsen-multi-dc-nightly.yml"])["alert"]
        self.assertIn("log-artifact: tier-multi-dc-logs", multi_dc)
        self.assertIn("log-files: driver/tier-config.log tier-multi-dc.log", multi_dc)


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

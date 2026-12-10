"""The PR test suite runs in three shards, and is proved whole.

Each shard of ci.yml's `test` matrix compiles the selection and runs a third
of it, and `Tests` checks with
scripts/ci/check-test-shards.py that the thirds are the whole selection, each
test once. scripts/ci/pr-test-suite.sh holds the selection and every filter in
one place; `suite()` below parses it for the other contract tests.
"""

import importlib.util
import json
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from tests.ci.test_ci_cache_workflow import cargo_commands, code_lines, jobs

REPO_ROOT = Path(__file__).resolve().parents[2]
CI = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
SUITE = REPO_ROOT / "scripts" / "ci" / "pr-test-suite.sh"
CHECKER = REPO_ROOT / "scripts" / "ci" / "check-test-shards.py"
NEXTEST_CONFIG = (REPO_ROOT / ".config" / "nextest.toml").read_text(encoding="utf-8")

# Old required-check name -> (alias job id, the jobs whose verdict it carries).
ALIASES = {
    "Format": ("format-required-check", {"fmt"}),
    "Clippy": ("clippy-required-check", {"clippy", "criterion-regression"}),
    "Test + Coverage": ("test-coverage-required-check", {"tests", "coverage"}),
    "Cluster integration tests": ("integration-required-check", {"integration"}),
}


def suite() -> dict:
    """The selection and filters scripts/ci/pr-test-suite.sh runs.

    Keys: `selection` (the cargo selection flags), `main_filter` and
    `harness_filter` (the -E expressions), `skips` (the libtest --skip names).
    """
    text = SUITE.read_text(encoding="utf-8")
    selection = re.search(r"(?m)^SELECTION=\((.*)\)$", text).group(1)
    main_filter = re.search(r"(?m)^MAIN_FILTER='([^']+)'$", text).group(1)
    harness_filter = re.search(r"(?m)^HARNESS_FILTER='([^']+)'$", text).group(1)
    skips_block = re.search(r"(?ms)^SKIPS=\(\n(.*?)\n\)$", text).group(1)
    return {
        "selection": selection,
        "main_filter": main_filter,
        "harness_filter": harness_filter,
        "skips": re.findall(r"--skip (\S+)", skips_block),
        "text": text,
    }


def load_checker():
    spec = importlib.util.spec_from_file_location("check_test_shards", CHECKER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def nextest_list(cases: dict[str, dict[str, str]]) -> dict:
    """A `cargo nextest list --message-format json` document: binary -> test -> status."""
    return {
        "rust-suites": {
            binary: {"testcases": {name: {"filter-match": {"status": status}} for name, status in tests.items()}}
            for binary, tests in cases.items()
        }
    }


def junit(cases: list[tuple[str, str]]) -> str:
    body = "".join(f'<testcase name="{n}" classname="{b}"/>' for b, n in cases)
    return f'<testsuites><testsuite name="x">{body}</testsuite></testsuites>'


class TheShardCheckerCatchesEveryWayToLoseATest(unittest.TestCase):
    def run_checker(self, expected: dict, shards: list[list[tuple[str, str]]]):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "expected.json").write_text(json.dumps(nextest_list(expected)))
            paths = []
            for index, cases in enumerate(shards):
                path = tmp / f"junit-{index}.xml"
                path.write_text(junit(cases))
                paths.append(str(path))
            return subprocess.run(
                [sys.executable, str(CHECKER), "--expected", str(tmp / "expected.json"), "--junit", *paths],
                capture_output=True, text=True,
            )

    EXPECTED = {"a::t": {"one": "matches", "two": "matches", "skipped": "mismatch"}, "b::u": {"three": "matches"}}

    def test_the_whole_selection_once_passes(self):
        got = self.run_checker(self.EXPECTED, [[("a::t", "one")], [("a::t", "two")], [("b::u", "three")]])
        self.assertEqual(got.returncode, 0, got.stdout + got.stderr)

    def test_a_test_no_shard_ran_fails(self):
        got = self.run_checker(self.EXPECTED, [[("a::t", "one")], [("a::t", "two")], []])
        self.assertEqual(got.returncode, 1)
        self.assertIn("selected but run in no shard: 1", got.stdout)
        self.assertIn("three", got.stdout)

    def test_a_test_two_shards_ran_fails(self):
        got = self.run_checker(
            self.EXPECTED, [[("a::t", "one"), ("b::u", "three")], [("a::t", "two")], [("b::u", "three")]]
        )
        self.assertEqual(got.returncode, 1)
        self.assertIn("run in more than one shard: 1", got.stdout)

    def test_a_test_outside_the_selection_fails(self):
        got = self.run_checker(
            self.EXPECTED, [[("a::t", "one")], [("a::t", "two"), ("a::t", "skipped")], [("b::u", "three")]]
        )
        self.assertEqual(got.returncode, 1)
        self.assertIn("run but not in the selection: 1", got.stdout)

    def test_an_empty_selection_fails(self):
        got = self.run_checker({"a::t": {"one": "mismatch"}}, [[]])
        self.assertEqual(got.returncode, 1)
        self.assertIn("selected nothing", got.stdout)


class TheWorkflowShards(unittest.TestCase):
    def setUp(self):
        self.jobs = jobs(CI)
        self.suite = suite()

    def test_every_list_and_run_uses_the_one_selection(self):
        # Every CI test job shares one feature set (test_ci_cache_workflow.py).
        self.assertIn("--all-features --workspace", self.suite["selection"])
        commands = [l for l in self.suite["text"].splitlines() if re.search(r"cargo nextest (?:run|list)\b", l)]
        self.assertEqual(len(commands), 4, commands)
        for line in commands:
            self.assertIn('"${SELECTION[@]}"', line)

    def test_the_matrix_is_every_shard_the_script_partitions_into(self):
        shards = int(re.search(r"(?m)^SHARDS=(\d+)$", self.suite["text"]).group(1))
        job = self.jobs["test"]
        matrix = re.search(r"(?m)^        shard: \[(.*)\]$", job).group(1)
        self.assertEqual([int(s) for s in matrix.split(",")], list(range(1, shards + 1)))
        self.assertIn("fail-fast: false", job)
        self.assertIn("scripts/ci/pr-test-suite.sh run-main ${{ matrix.shard }}", job)
        self.assertIn('--partition "hash:$1/$SHARDS"', self.suite["text"])

    def test_the_list_and_the_run_use_the_same_filter(self):
        text = self.suite["text"]
        main = [l for l in text.splitlines() if "cargo nextest" in l and "MAIN_FILTER" in l]
        harness = [l for l in text.splitlines() if "cargo nextest" in l and "HARNESS_FILTER" in l]
        self.assertEqual(len(main), 2, "list-main and run-main")
        self.assertEqual(len(harness), 2, "list-harness and run-harness")
        for line in main:
            self.assertIn('-E "$MAIN_FILTER" -- "${SKIPS[@]}"', line)
        for line in harness:
            self.assertIn('-E "$HARNESS_FILTER"', line)
            self.assertNotIn("SKIPS", line)

    def test_shard_one_lists_and_runs_the_harnesses_once(self):
        steps = re.split(r"(?m)^      - ", self.jobs["test"])
        for marker in ("list-main", "run-harness"):
            step = next(s for s in steps if f"pr-test-suite.sh {marker}" in s)
            self.assertIn("if: matrix.shard == 1", step, marker)

    def test_each_run_writes_its_own_junit_report(self):
        self.assertIn('[profile.ci.junit]\npath = "junit.xml"', NEXTEST_CONFIG)
        self.assertIn('[profile.ci-harness.junit]\npath = "junit.xml"', NEXTEST_CONFIG)
        self.assertIn("--profile ci --partition", self.suite["text"])
        self.assertIn("--profile ci-harness -E", self.suite["text"])

    def test_tests_proves_the_shards_are_the_whole(self):
        job = self.jobs["tests"]
        self.assertRegex(job, r"(?m)^    name: Tests$")
        self.assertRegex(job, r"(?m)^    needs: test$")
        self.assertIn("if: always()", job)
        self.assertIn("if: needs.test.result != 'success'", job)
        self.assertIn("--expected shard-report/expected-main.json", job)
        self.assertIn(
            "--junit shard-report/junit-main-1.xml shard-report/junit-main-2.xml shard-report/junit-main-3.xml",
            job,
        )
        self.assertIn("--expected shard-report/expected-harness.json", job)

    def test_one_shard_saves_the_dependency_cache(self):
        job = self.jobs["test"]
        self.assertIn("shared-key: workspace-test-all-features-debug1", job)
        self.assertIn("matrix.shard == 1 }}", job)

    def test_the_background_disk_reclaim_is_waited_for_and_fails_loud(self):
        steps = re.split(r"(?m)^      - ", self.jobs["test"])
        report = next(s for s in steps if s.startswith("name: Report the disk reclaim"))
        self.assertIn("if: always()", report)
        self.assertIn('while kill -0 "$pid"', report)
        self.assertIn("exit 1", report)


class RenamedRequiredChecksKeepReportingTheOldName(unittest.TestCase):
    """D13: a required check is matched by name. Each renamed one keeps an
    alias job under the old name until the ruleset is switched."""

    def setUp(self):
        self.jobs = jobs(CI)

    def test_each_alias_carries_the_verdict_of_every_job_it_replaced(self):
        for old, (alias, carried) in ALIASES.items():
            job = self.jobs[alias]
            self.assertRegex(job, rf"(?m)^    name: {re.escape(old)}$", alias)
            needs = re.search(r"(?m)^    needs: \[(.*)\]$", job).group(1)
            self.assertEqual({n.strip() for n in needs.split(",")}, carried, alias)
            self.assertIn("if: always()", job, alias)
            self.assertIn('if v["result"]!="success"', job, alias)
            self.assertIn("sys.exit(1 if bad else 0)", job, alias)

    def test_no_other_job_reports_an_old_name(self):
        for name, job in self.jobs.items():
            title = re.search(r"(?m)^    name: (.*)$", job)
            if title and title.group(1) in ALIASES:
                self.assertEqual(name, ALIASES[title.group(1)][0])

    def test_clippy_no_longer_waits_for_the_benchmarks(self):
        clippy = "\n".join(code_lines(self.jobs["clippy"]))
        self.assertNotIn("needs:", clippy)
        self.assertNotIn("criterion-regression", clippy)

    def test_the_duplicate_guard_jobs_are_folded_into_format(self):
        self.assertNotIn("unsafe-allowlist", self.jobs)
        self.assertNotIn("no-pr-target-trigger", self.jobs)
        fmt = self.jobs["fmt"]
        self.assertIn("python3 scripts/ci-gates/guard-unsafe.py", fmt)
        self.assertIn("python3 scripts/ci/guard-no-pr-target-trigger.py", fmt)


if __name__ == "__main__":
    unittest.main()

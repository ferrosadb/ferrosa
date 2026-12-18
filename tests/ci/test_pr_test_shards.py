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
PLANNER = REPO_ROOT / "scripts" / "ci" / "plan-test-shards.py"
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
    oracle = re.search(r"(?m)^ORACLE_FILTER='([^']+)'$", text)
    skips_block = re.search(r"(?ms)^SKIPS=\(\n(.*?)\n\)$", text).group(1)
    return {
        "selection": selection,
        "main_filter": main_filter,
        "harness_filter": harness_filter,
        "oracle_filter": oracle.group(1) if oracle else "",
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

    def run_split(self, lists: list[dict], shards: list[str], *extra: str):
        """Each shard lists its own binaries; the union is the selection."""
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            expected = []
            for index, cases in enumerate(lists):
                path = tmp / f"expected-{index}.json"
                path.write_text(json.dumps(nextest_list(cases)))
                expected.append(str(path))
            junits = []
            for index, body in enumerate(shards):
                path = tmp / f"junit-{index}.xml"
                path.write_text(body)
                junits.append(str(path))
            return subprocess.run(
                [sys.executable, str(CHECKER), "--expected", *expected, "--junit", *junits, *extra],
                capture_output=True, text=True,
            )

    def test_per_shard_lists_add_up_to_the_selection(self):
        got = self.run_split(
            [{"a::t": {"one": "matches"}}, {"b::u": {"three": "matches"}}],
            [junit([("a::t", "one")]), junit([("b::u", "three")])],
        )
        self.assertEqual(got.returncode, 0, got.stdout + got.stderr)

    def test_a_binary_two_shards_built_fails(self):
        # Partitioned by binary, a binary listed by two shards was compiled twice.
        got = self.run_split(
            [{"a::t": {"one": "matches"}}, {"a::t": {"one": "mismatch"}}],
            [junit([("a::t", "one")]), junit([])],
        )
        self.assertEqual(got.returncode, 1)
        self.assertIn("built by more than one shard: 1", got.stdout)

    def test_require_pass_fails_on_a_failed_test(self):
        failed = '<testsuites><testsuite name="x"><testcase name="one" classname="a::t"><failure/></testcase></testsuite></testsuites>'
        lists = [{"a::t": {"one": "matches"}}]
        self.assertEqual(self.run_split(lists, [failed]).returncode, 0, "presence alone passes")
        got = self.run_split(lists, [failed], "--require-pass")
        self.assertEqual(got.returncode, 1)
        self.assertIn("failed: 1", got.stdout)


def fake_metadata(packages: dict[str, list[tuple[str, list[str], bool]]]) -> dict:
    """`cargo metadata --no-deps` shape: package -> [(target, kinds, test)]."""
    pkgs = [
        {"id": f"{name}#0", "name": name,
         "targets": [{"name": t, "kind": k, "test": test} for t, k, test in targets]}
        for name, targets in packages.items()
    ]
    return {"workspace_members": [p["id"] for p in pkgs], "packages": pkgs}


def load_planner():
    spec = importlib.util.spec_from_file_location("plan_test_shards", PLANNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class ThePlanBuildsEveryTestBinaryInExactlyOneShard(unittest.TestCase):
    METADATA = fake_metadata({
        "lib-a": [("lib_a", ["lib"], True), ("t1", ["test"], True), ("common", ["test"], True)],
        "lib-b": [("lib_b", ["lib"], True), ("common", ["test"], True)],
        "server": [("server", ["bin"], True), ("s1", ["test"], True), ("s2", ["test"], True)],
        "skipped": [("x", ["test"], True)],
    })

    def plan(self, tests, unit=1):
        return {"shards": 2, "exclude": ["skipped"], "unit_tests_shard": unit, "tests": tests}

    def setUp(self):
        self.planner = load_planner()

    def test_a_complete_plan_passes(self):
        plan = self.plan({"t1": 2, "common": 1, "s1": 2, "s2": 2})
        self.assertEqual(self.planner.check(plan, self.METADATA), [])

    def test_a_new_test_binary_in_no_shard_fails(self):
        problems = self.planner.check(self.plan({"common": 1, "s1": 2, "s2": 2}), self.METADATA)
        self.assertTrue(any("assigned to no shard" in p and "t1" in p for p in problems), problems)

    def test_a_target_that_no_longer_exists_fails(self):
        plan = self.plan({"t1": 2, "common": 1, "s1": 2, "s2": 2, "gone": 1})
        self.assertTrue(any("do not exist" in p for p in self.planner.check(plan, self.METADATA)))

    def test_splitting_a_bin_packages_tests_fails(self):
        # cargo builds `server` for each shard that builds one of its tests.
        problems = self.planner.check(self.plan({"t1": 2, "common": 1, "s1": 1, "s2": 2}), self.METADATA)
        self.assertTrue(any("split across shards" in p for p in problems), problems)

    def test_an_example_with_test_true_fails_loud(self):
        metadata = fake_metadata({"lib-a": [("lib_a", ["lib"], True), ("ex", ["example"], True)]})
        with self.assertRaises(SystemExit):
            self.planner.check(self.plan({}), metadata)

    def test_targets_select_by_target_never_by_package(self):
        plan = self.plan({"t1": 2, "common": 1, "s1": 2, "s2": 2})
        self.assertEqual(self.planner.shard_targets(plan, 1), ["--lib", "--bins", "--test", "common"])
        self.assertEqual(self.planner.shard_targets(plan, 2), ["--test", "s1", "--test", "s2", "--test", "t1"])

    def test_the_generator_keeps_groups_together_and_assigns_everything(self):
        plan = self.planner.plan(self.METADATA, [], [], 2, 4, ["skipped"])
        self.assertEqual(self.planner.check(plan, self.METADATA), [])
        self.assertEqual(plan["tests"]["s1"], plan["tests"]["s2"])

    def test_measured_compile_seconds_replace_the_estimate(self):
        # The description format is the one cargo 1.98 writes into
        # target/cargo-timings/cargo-timing.html (seen in a local run).
        report = ('<script>const UNIT_DATA = [{"name": "lib-a", "target": " t1 \\"test\\" (test)", '
                  '"duration": 42.5}];</script>')
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cargo-timing.html"
            path.write_text(report)
            compile_s = self.planner.compile_seconds([path])
        tests, _, units = self.planner.inventory(self.METADATA, ["skipped"])
        weight = self.planner.weights(tests, units, {"lib-a::t1": 8.0}, compile_s, 4)
        self.assertEqual(weight["t1"], 8.0 / 4 + 42.5)
        self.assertEqual(weight["s1"], self.planner.DEFAULT_COMPILE_S["test"])

    def test_a_timing_report_without_unit_data_fails_loud(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "cargo-timing.html"
            path.write_text("<html></html>")
            with self.assertRaises(SystemExit):
                self.planner.compile_seconds([path])

    def test_the_checked_in_plan_covers_this_workspace(self):
        metadata = json.loads(subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
            cwd=REPO_ROOT, check=True, capture_output=True, text=True).stdout)
        plan = self.planner.load_plan()
        self.assertEqual(self.planner.check(plan, metadata), [])
        excluded = re.findall(r"--exclude (\S+)", suite()["selection"])
        self.assertEqual(sorted(excluded), sorted(plan["exclude"]))
        self.assertEqual(plan["shards"], int(re.search(r"(?m)^SHARDS=(\d+)$", suite()["text"]).group(1)))


class TheWorkflowShards(unittest.TestCase):
    def setUp(self):
        self.jobs = jobs(CI)
        self.suite = suite()

    def test_every_list_and_run_uses_the_one_selection_and_the_shards_targets(self):
        # Every CI test job shares one feature set (test_ci_cache_workflow.py),
        # and `--workspace` keeps it the full build's: a `-p` subset resolves
        # features over the subset and builds different artifacts.
        self.assertIn("--all-features --workspace", self.suite["selection"])
        self.assertNotIn("--lib", self.suite["selection"], "targets come from the shard plan")
        self.assertNotIn("--tests", self.suite["selection"], "targets come from the shard plan")
        self.assertNotRegex(self.suite["selection"], r"(?:^|\s)-p\s")
        commands = [l for l in self.suite["text"].splitlines() if re.search(r"cargo nextest (?:run|list)\b", l)]
        self.assertEqual(len(commands), 6, commands)
        for line in commands:
            self.assertIn('"${SELECTION[@]}" "${TARGETS[@]}"', line)
        self.assertIn('scripts/ci/plan-test-shards.py targets "$shard"', self.suite["text"])

    def test_the_matrix_is_every_shard_the_plan_partitions_into(self):
        shards = int(re.search(r"(?m)^SHARDS=(\d+)$", self.suite["text"]).group(1))
        job = self.jobs["test"]
        matrix = re.search(r"(?m)^        shard: \[(.*)\]$", job).group(1)
        self.assertEqual([int(s) for s in matrix.split(",")], list(range(1, shards + 1)))
        self.assertIn("fail-fast: false", job)
        for command in ("list", "run-main", "run-harness", "run-oracle"):
            self.assertIn(f"scripts/ci/pr-test-suite.sh {command} ${{{{ matrix.shard }}}}", job, command)

    def test_no_shard_partitions_tests_by_hash(self):
        # A hash partition needs every binary in every shard: three compiles.
        self.assertNotIn("--partition", self.suite["text"])

    def test_the_list_and_the_run_use_the_same_filter(self):
        text = self.suite["text"]
        for name, count in (("MAIN_FILTER", 2), ("HARNESS_FILTER", 2), ("ORACLE_FILTER", 2)):
            lines = [l for l in text.splitlines() if "cargo nextest" in l and name in l]
            self.assertEqual(len(lines), count, name)
        for line in (l for l in text.splitlines() if "cargo nextest" in l and "MAIN_FILTER" in l):
            self.assertIn('-E "$MAIN_FILTER" -- "${SKIPS[@]}"', line)
        for line in (l for l in text.splitlines() if "cargo nextest" in l and "HARNESS_FILTER" in l):
            self.assertNotIn("SKIPS", line)
        self.assertIn("binary(differential_oracle)", self.suite["oracle_filter"])

    def test_the_list_compiles_with_timings_for_the_next_rebalance(self):
        listing = next(l for l in self.suite["text"].splitlines() if "cargo nextest list" in l and "MAIN_FILTER" in l)
        self.assertIn("--timings", listing)
        self.assertIn("cargo-timing.html", self.suite["text"])

    def test_each_run_writes_its_own_junit_report(self):
        for profile in ("ci", "ci-harness", "ci-oracle"):
            self.assertIn(f'[profile.{profile}.junit]\npath = "junit.xml"', NEXTEST_CONFIG, profile)
        self.assertIn("--profile ci -E", self.suite["text"])
        self.assertIn("--profile ci-harness", self.suite["text"])
        self.assertIn("--profile ci-oracle", self.suite["text"])
        # The oracle ran one test at a time under libtest; keep that.
        self.assertRegex(NEXTEST_CONFIG, r'\[profile\.ci-oracle\]\ntest-threads = 1')

    def test_tests_proves_the_shards_are_the_whole(self):
        job = self.jobs["tests"]
        self.assertRegex(job, r"(?m)^    name: Tests$")
        self.assertRegex(job, r"(?m)^    needs: test$")
        self.assertIn("if: always()", job)
        self.assertIn("if: needs.test.result != 'success'", job)
        self.assertIn("python3 scripts/ci/plan-test-shards.py check", job)
        for kind in ("main", "harness"):
            self.assertIn(
                f"--expected shard-report/expected-{kind}-1.json shard-report/expected-{kind}-2.json "
                f"shard-report/expected-{kind}-3.json",
                job,
            )
        self.assertIn(
            "--junit shard-report/junit-main-1.xml shard-report/junit-main-2.xml shard-report/junit-main-3.xml",
            job,
        )

    def test_the_oracle_check_keeps_its_name_and_proves_the_oracle_passed(self):
        job = self.jobs["postgres-oracle"]
        self.assertRegex(job, r"(?m)^    name: Differential Oracle \(vs PostgreSQL\)$")
        self.assertRegex(job, r"(?m)^    needs: test$")
        self.assertIn("if: always()", job)
        self.assertIn("--require-pass", job)
        self.assertIn("shard-report/expected-oracle-1.json", job)
        self.assertEqual(cargo_commands(job), [], "the oracle runs in the shard that builds it")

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

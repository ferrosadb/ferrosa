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

"""Coverage runs on every PR, in parallel with the tests, and fails the PR below a floor.

"Test + Coverage" computed no coverage after 2026-04-03, when the only coverage job (a
non-gating one) was removed. These pin the replacement: three instrumented shards of the
same selection the test shards run, a merge that counts a line covered if any shard ran
it, and a floor that fails the PR.

Correctness: run the gate script on lcov fixtures; parse ci.yml and pr-test-suite.sh.
Last revised: 2026-12-09
Last changed: New.
"""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GATE = ROOT / "scripts/ci/coverage-gate.py"
FLOOR = ROOT / "scripts/ci/coverage-floor.json"
CI = ROOT / ".github/workflows/ci.yml"
SUITE = ROOT / "scripts/ci/pr-test-suite.sh"


def load_yaml(path: Path) -> dict:
    try:
        import yaml
    except ImportError:  # pragma: no cover - PyYAML is present in CI here
        raise unittest.SkipTest("PyYAML is not installed")
    return yaml.safe_load(path.read_text())


def lcov(records: dict[str, dict[int, int]]) -> str:
    out = []
    for source, lines in records.items():
        out.append(f"SF:{source}")
        out += [f"DA:{n},{hits}" for n, hits in lines.items()]
        out.append("end_of_record")
    return "\n".join(out) + "\n"


class GateScriptTest(unittest.TestCase):
    def run_gate(self, floor: float, *shards: dict) -> subprocess.CompletedProcess:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        (root / "floor.json").write_text(json.dumps({"line_percent": floor}))
        paths = []
        for index, records in enumerate(shards, 1):
            path = root / f"lcov-{index}.info"
            path.write_text(lcov(records))
            paths.append(str(path))
        return subprocess.run([sys.executable, str(GATE), "--floor", str(root / "floor.json"), *paths],
                              capture_output=True, text=True)

    def test_a_line_any_shard_ran_counts_as_covered(self):
        one = {"/w/a/src/x.rs": {1: 1, 2: 0}, "/w/b/src/y.rs": {1: 0, 2: 0}}
        two = {"/w/a/src/x.rs": {1: 0, 2: 3}, "/w/b/src/y.rs": {1: 0, 2: 1}}
        result = self.run_gate(75.0, one, two)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("Line coverage 75.00%", result.stdout)
        self.assertIn("| a | 2 | 2 | 100.0 |", result.stdout)
        self.assertIn("| b | 2 | 1 | 50.0 |", result.stdout)

    def test_below_the_floor_fails(self):
        result = self.run_gate(80.0, {"/w/a/x.rs": {1: 1, 2: 0}})
        self.assertEqual(result.returncode, 1)
        self.assertIn("::error::line coverage 50.00% is below the floor 80.00%", result.stdout)

    def test_a_shard_that_measured_nothing_fails(self):
        result = self.run_gate(0.0, {"/w/a/x.rs": {1: 1}}, {})
        self.assertEqual(result.returncode, 1)
        self.assertIn("holds no coverage records", result.stdout)


class FloorTest(unittest.TestCase):
    def test_the_floor_is_a_real_number(self):
        floor = json.loads(FLOOR.read_text())["line_percent"]
        self.assertGreater(floor, 0, "a zero floor is a gate that cannot fail")
        self.assertLessEqual(floor, 100)


class CoverageWorkflowTest(unittest.TestCase):
    def setUp(self):
        self.jobs = load_yaml(CI)["jobs"]

    def test_the_test_shards_run_instrumented_so_tests_run_once(self):
        # There is no second, instrumented copy of the shards: they compiled
        # the selection again and ran every test a second time. The test
        # shards build instrumented and export their coverage.
        self.assertNotIn("coverage-shard", self.jobs)
        job = self.jobs["test"]
        steps = job["steps"]
        runs = "\n".join(s.get("run", "") for s in steps)
        self.assertIn("scripts/ci/pr-test-suite.sh report ${{ matrix.shard }} coverage-report/lcov-${{ matrix.shard }}.info", runs)
        tools = next(s for s in steps if s.get("uses", "").startswith("taiki-e/install-action@"))
        self.assertIn("cargo-llvm-cov", tools["with"]["tool"])
        upload = [s for s in steps if s.get("with", {}).get("name") == "coverage-report-${{ matrix.shard }}"]
        self.assertEqual(len(upload), 1)

    def test_the_coverage_export_follows_every_instrumented_run(self):
        # The lcov holds only the profiles written before the export, so it
        # comes after the main run, the harnesses and the oracle.
        runs = [s.get("run", "") for s in self.jobs["test"]["steps"]]

        def at(command):
            hits = [i for i, run in enumerate(runs) if f"pr-test-suite.sh {command} " in run]
            self.assertEqual(len(hits), 1, command)
            return hits[0]

        for command in ("run-main", "run-harness", "run-oracle"):
            self.assertLess(at(command), at("report"), command)

    def test_the_report_command_takes_the_shard_then_the_output(self):
        # Every command parses the shard first (it picks the shard's targets),
        # so `report <N> <out>` leaves exactly one argument, the lcov path.
        text = SUITE.read_text()
        report = text[text.index("  report)"):text.index("  *)")]
        self.assertIn("[ $# -eq 1 ] || usage", report)
        self.assertIn('--output-path "$1"', report)

    def test_every_shard_command_builds_and_runs_instrumented(self):
        text = SUITE.read_text()
        self.assertIn('eval "$(cargo llvm-cov show-env --export-prefix)"', text)
        self.assertLess(text.index("cargo llvm-cov show-env"), text.index("case \"$command\" in"))
        report = text[text.index("  report)"):text.index("  *)")]
        self.assertIn("cargo llvm-cov report --lcov --output-path", report)
        self.assertNotIn("cover-main", text, "one instrumented run, not a second one")

    def test_the_gate_merges_every_shard_against_the_floor(self):
        job = self.jobs["coverage"]
        self.assertEqual(job["needs"], "test")
        self.assertEqual(job["if"], "always()")
        runs = "\n".join(s.get("run", "") for s in job["steps"])
        self.assertIn("scripts/ci/coverage-gate.py --floor scripts/ci/coverage-floor.json", runs)
        for n in (1, 2, 3):
            self.assertIn(f"coverage-report/lcov-{n}.info", runs)

    def test_the_old_required_check_carries_the_coverage_verdict(self):
        alias = self.jobs["test-coverage-required-check"]
        self.assertEqual(alias["name"], "Test + Coverage")
        self.assertIn("coverage", alias["needs"])


if __name__ == "__main__":
    unittest.main()

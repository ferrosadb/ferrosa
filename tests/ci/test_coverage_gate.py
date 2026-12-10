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

    def test_shards_run_the_test_shards_selection_under_llvm_cov(self):
        job = self.jobs["coverage-shard"]
        self.assertEqual(job["strategy"]["matrix"]["shard"], [1, 2, 3])
        self.assertIs(job["strategy"]["fail-fast"], False)
        self.assertNotIn("needs", job, "coverage runs in parallel with the tests, not after them")
        runs = "\n".join(s.get("run", "") for s in job["steps"])
        self.assertIn("scripts/ci/pr-test-suite.sh cover-main ${{ matrix.shard }}", runs)
        self.assertEqual(job["runs-on"], "ubuntu-24.04")

    def test_cover_main_is_run_main_instrumented(self):
        text = SUITE.read_text()
        run = text[text.index("  run-main)"):text.index("  list-harness)")]
        cover = text[text.index("  cover-main)"):text.index("  *)")]
        for part in ('"${SELECTION[@]}"', "--profile ci", '--partition "hash:$1/$SHARDS"',
                     '-E "$MAIN_FILTER"', '-- "${SKIPS[@]}"'):
            self.assertIn(part, run)
            self.assertIn(part, cover)
        self.assertIn("cargo llvm-cov nextest", cover)
        self.assertIn("--lcov --output-path", cover)

    def test_the_gate_merges_every_shard_against_the_floor(self):
        job = self.jobs["coverage"]
        self.assertEqual(job["needs"], "coverage-shard")
        self.assertEqual(job["if"], "always()")
        runs = "\n".join(s.get("run", "") for s in job["steps"])
        self.assertIn("scripts/ci/coverage-gate.py --floor scripts/ci/coverage-floor.json", runs)
        for n in (1, 2, 3):
            self.assertIn(f"coverage-report/lcov-{n}.info", runs)
        guard = next(s for s in job["steps"] if s.get("name") == "Every coverage shard succeeded")
        self.assertIn("needs.coverage-shard.result != 'success'", guard["if"])

    def test_the_old_required_check_carries_the_coverage_verdict(self):
        alias = self.jobs["test-coverage-required-check"]
        self.assertEqual(alias["name"], "Test + Coverage")
        self.assertIn("coverage", alias["needs"])


if __name__ == "__main__":
    unittest.main()

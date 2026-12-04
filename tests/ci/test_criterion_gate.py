"""CI must reject measured regressions and missing benchmark evidence."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

class CriterionGateTest(unittest.TestCase):
    def run_gate(self, lower, missing=False, invert=False):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            if not missing:
                for name in ("warm_lookup", "parallel_lookup_4"):
                    leaf = root / "task_pool" / name
                    (leaf / "change").mkdir(parents=True)
                    (leaf / "new").mkdir()
                    (leaf / "change" / "estimates.json").write_text(json.dumps({
                        "mean": {"confidence_interval": {"lower_bound": lower,
                            "upper_bound": lower + 0.01}, "point_estimate": lower + 0.005}}))
                    (leaf / "new" / "benchmark.json").write_text(json.dumps({
                        "full_id": "task_pool/" + name}))
            return subprocess.run([sys.executable, str(ROOT / "scripts/criterion-gate.py"),
                str(root), *(["--invert"] if invert else [])], capture_output=True, text=True)

    def test_known_large_regression_fails(self):
        result = self.run_gate(0.30)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("regression", result.stdout)

    def test_improvement_passes(self):
        result = self.run_gate(-0.30)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_small_uncertain_change_passes(self):
        result = self.run_gate(-0.01)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_no_measurements_is_a_failure(self):
        result = self.run_gate(0, missing=True)
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertIn("missing", result.stdout)

    def test_inverse_comparison_rejects_a_candidate_slowdown(self):
        # Baseline is 40% faster than candidate, so candidate is slower.
        result = self.run_gate(-0.40, invert=True)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)

    def test_inverse_comparison_accepts_a_candidate_improvement(self):
        result = self.run_gate(0.40, invert=True)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_nonfinite_measurements_fail_closed(self):
        result = self.run_gate(float("nan"))
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)

    def test_two_different_slowdowns_do_not_reproduce_one_regression(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp) / name for name in ("a.json", "b.json")]
            names = ["task_pool/warm_lookup", "task_pool/parallel_lookup_4"]
            for index, path in enumerate(paths):
                path.write_text(json.dumps({"measurements": {
                    name: {"regression": position == index}
                    for position, name in enumerate(names)}}))
            command = [sys.executable, str(ROOT / "scripts/criterion-gate.py"),
                "--combine", *map(str, paths)]
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            paths[1].write_text(paths[0].read_text())
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertEqual(json.loads(result.stdout)["reproduced_regressions"], [names[0]])

    def test_required_check_fails_when_benchmark_dependency_fails(self):
        # A skipped dependent job can satisfy required-check policy, so the
        # existing required Clippy check must actually report failure.
        caller = (ROOT / ".github/workflows/ci.yml").read_text()
        # Preserve lines at the job's indentation, including its first keys.
        lines = caller.split("  clippy:\n", 1)[1].splitlines()
        selected = []
        for line in lines:
            if line.startswith("  ") and not line.startswith("    ") and line.strip():
                break
            selected.append(line)
        block = "\n".join(selected)
        self.assertIn("if: always()", block)
        self.assertIn("needs.criterion-regression.result != 'success'", block)
        self.assertIn("exit 1", block)

    def test_workflow_runs_measurement_and_gate_in_merge_queue(self):
        source = (ROOT / ".github/workflows/criterion.yml").read_text()
        for text in ("workflow_call:", "scripts/run-criterion-ab.sh", "if: always()", "contents: read"):
            self.assertIn(text, source)
        caller = (ROOT / ".github/workflows/ci.yml").read_text()
        for text in ("merge_group:", "pull_request:", "uses: ./.github/workflows/criterion.yml",
                     "needs: criterion-regression"):
            self.assertIn(text, caller)
        self.assertNotIn("continue-on-error: true", source)

if __name__ == "__main__":
    unittest.main()

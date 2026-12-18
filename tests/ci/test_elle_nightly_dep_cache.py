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

"""The Elle nightly must not spend its 45 minutes fetching dependencies.

Job 148671118513 was cancelled at the limit after `lein deps` spent 40 minutes on two
clojars poms: the ~/.m2 cache step ran after the warm step, so nothing was ever restored,
and it saved only on a green job. These pin the order, the paths and the fail-fast bound.

Correctness: parse the workflow and check step order, cache paths and the timeout.
Last revised: 2026-12-09
Last changed: New. Restore before warm, save right after it, bound the warm step.
"""
from __future__ import annotations

import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/elle-strict-serializable-nightly.yml"


def load_yaml(path: Path) -> dict:
    try:
        import yaml
    except ImportError:  # pragma: no cover - PyYAML is present in CI here
        raise unittest.SkipTest("PyYAML is not installed")
    return yaml.safe_load(path.read_text())


class ElleDepCacheTest(unittest.TestCase):
    def setUp(self):
        self.job = load_yaml(WORKFLOW)["jobs"]["elle-cert"]
        self.steps = self.job["steps"]
        self.names = [s.get("name") for s in self.steps]

    def step(self, name):
        return self.steps[self.names.index(name)]

    def test_cache_is_restored_before_the_warm_and_saved_after_it(self):
        restore = self.names.index("Restore lein/Elle deps")
        warm = self.names.index("Install Leiningen + warm Elle deps")
        save = self.names.index("Save lein/Elle deps")
        self.assertLess(restore, warm)
        self.assertLess(warm, save)
        self.assertIn("actions/cache/restore@", self.steps[restore]["uses"])
        self.assertIn("actions/cache/save@", self.steps[save]["uses"])

    def test_both_lein_directories_are_cached_on_the_project_file(self):
        restore = self.step("Restore lein/Elle deps")
        save = self.step("Save lein/Elle deps")
        for path in ("~/.m2", "~/.lein"):
            self.assertIn(path, restore["with"]["path"].split())
        self.assertEqual(restore["with"]["path"], save["with"]["path"])
        self.assertIn("hashFiles('ferrosa-jepsen/elle-checker/project.clj')", restore["with"]["key"])
        self.assertEqual(save["with"]["key"], "${{ steps.lein-cache.outputs.cache-primary-key }}")
        self.assertNotIn("always()", save.get("if", ""), "a failed warm must not save a partial cache")

    def test_the_warm_step_fails_fast_and_says_why(self):
        warm = self.step("Install Leiningen + warm Elle deps")
        self.assertLessEqual(warm["timeout-minutes"], 15)
        self.assertIn("timeout 10m lein deps", warm["run"])
        self.assertIn("::error::lein deps did not finish", warm["run"])

    def test_the_job_limit_was_not_raised(self):
        self.assertEqual(self.job["timeout-minutes"], 45)

    def test_no_job_level_cache_remains(self):
        self.assertFalse(any(s.get("uses", "").startswith("actions/cache@") for s in self.steps))


if __name__ == "__main__":
    unittest.main()

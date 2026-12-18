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

"""Tests for scripts/ci-gates/no-raw-clustering-compare.sh (t_8f93be9a).

The gate must go red on a raw byte comparison of clustering keys, so each
test plants the exact pre-fix lines this change replaced (a reverted
fixture) in a throwaway git repository and runs the gate against it.
"""

import pathlib
import subprocess
import tempfile
import unittest

REPO = pathlib.Path(__file__).resolve().parents[2]
GATE = REPO / "scripts" / "ci-gates" / "no-raw-clustering-compare.sh"

# Lines as they stood before the one comparator, one per pattern family.
REVERTED = {
    "ferrosa-storage/src/range_merger.rs": [
        "    if !partition.rows.is_sorted_by(|a, b| a.clustering <= b.clustering) {",
        "        partition.rows.sort_by(|a, b| a.clustering.cmp(&b.clustering));",
        "    if sk.map(|c| head.clustering.as_slice() < c).unwrap_or(true) {",
    ],
    "ferrosa-cluster/src/write_path.rs": [
        "    partition.rows.retain(|row| row.clustering.as_slice() > resume_clustering);",
    ],
    "ferrosa-storage/src/compaction/stream.rs": [
        "        .min_by(|a, b| a.clustering.cmp(&b.clustering))",
        "            if row.clustering < self.previous_ck {",
    ],
    "ferrosa-cluster/src/system_table_writer.rs": [
        "    match row.clustering.as_slice().cmp(target) {",
    ],
}


def run_gate(files):
    """Run the gate over a fresh git repo holding `files` ({path: [lines]})."""
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        for rel, lines in files.items():
            path = root / rel
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("\n".join(lines) + "\n")
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)
        return subprocess.run(
            ["bash", str(GATE), str(root)], capture_output=True, text=True
        )


class NoRawClusteringCompareTest(unittest.TestCase):
    def test_repository_is_clean(self):
        result = subprocess.run(
            ["bash", str(GATE), str(REPO)], capture_output=True, text=True
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_reverted_fixture_fails_naming_every_line(self):
        result = run_gate(REVERTED)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        reported = result.stdout.splitlines()
        total = sum(len(lines) for lines in REVERTED.values())
        self.assertEqual(len(reported), total, result.stdout)
        for rel, lines in REVERTED.items():
            for number, _ in enumerate(lines, start=1):
                self.assertTrue(
                    any(r.startswith(f"{rel}:{number}:") for r in reported),
                    f"{rel}:{number} not reported:\n{result.stdout}",
                )

    def test_an_allow_tag_is_not_an_escape_hatch(self):
        # There is no opt-out: a tagged raw comparison fails like any other
        # (no waivers, t_81752c74). Opaque keys use
        # ClusteringComparator::from_types(["blob"]).
        files = {
            "ferrosa-storage/src/x.rs": [
                "    rows.sort_by(|a, b| a.clustering.cmp(&b.clustering)); "
                "// clustering-order: allow(test keys are opaque bytes)",
            ]
        }
        result = run_gate(files)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertTrue(
            result.stdout.startswith("ferrosa-storage/src/x.rs:1:"), result.stdout
        )

    def test_comments_and_comparator_calls_pass(self):
        files = {
            "ferrosa-storage/src/x.rs": [
                "    // a.clustering.cmp(&b.clustering) in prose",
                "    let n = table_meta.clustering_key.len() > 3;",
                "    order.compare(&a.clustering, &b.clustering)",
            ]
        }
        result = run_gate(files)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_files_outside_the_guarded_crates_are_ignored(self):
        result = run_gate({"ferrosa-loadgen/src/main.rs": REVERTED["ferrosa-cluster/src/write_path.rs"]})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()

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

"""scripts/changed-crates.py: the crates a push is tested against."""

import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("changed_crates", ROOT / "scripts/changed-crates.py")
changed_crates = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(changed_crates)


class ChangedCratesTest(unittest.TestCase):
    def crates(self, *files):
        return changed_crates.crates_for(set(files), changed_crates.member_packages())

    def test_only_the_changed_crates(self):
        self.assertEqual(
            ["ferrosa-cluster", "ferrosa-net"],
            self.crates("ferrosa-net/src/pool.rs", "ferrosa-cluster/README.md", "specs/x.md", "scripts/y.sh"),
        )

    def test_a_crate_whose_name_prefixes_another_is_not_confused_with_it(self):
        self.assertEqual(["ferrosa"], self.crates("ferrosa/src/main.rs"))

    def test_a_package_named_differently_from_its_directory(self):
        self.assertEqual(["ferrosa-alloc-count"], self.crates("tools/alloc-count/src/lib.rs"))

    def test_files_every_crate_is_built_from_test_everything(self):
        for name in ("Cargo.lock", "Cargo.toml", "rust-toolchain.toml", ".cargo/config.toml"):
            with self.subTest(name=name):
                self.assertEqual(["--workspace"], self.crates(name, "ferrosa-net/src/pool.rs"))

    def test_a_push_without_crate_files_names_no_crate(self):
        self.assertEqual([], self.crates("specs/x.md", "tests/ci/test_x.py"))

    def test_a_deleted_branch_has_nothing_to_test(self):
        line = f"(delete) {'0' * 40} refs/heads/x {'a' * 40}"
        self.assertEqual([], changed_crates.pushed_ranges([line]))

    def test_an_existing_branch_is_tested_from_what_the_remote_has(self):
        line = f"refs/heads/x {'b' * 40} refs/heads/x {'a' * 40}"
        self.assertEqual([("a" * 40, "b" * 40)], changed_crates.pushed_ranges([line]))


if __name__ == "__main__":
    unittest.main()

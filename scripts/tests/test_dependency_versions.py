#!/usr/bin/env python3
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

from pathlib import Path
import runpy
import unittest

version_errors = runpy.run_path(str(
    Path(__file__).resolve().parents[1] / "check-dependencies.py"))["version_errors"]


class DependencyVersions(unittest.TestCase):
    def test_direct_split_fails_even_if_preexisting(self):
        pkgs = [{"name": "client", "dependencies": ["codec 1.0.0"]},
                {"name": "server", "dependencies": ["codec 2.0.0"]}]
        self.assertEqual(len(list(version_errors("Cargo.lock", pkgs, pkgs))), 1)

    def test_no_trading_one_transitive_duplicate_for_another(self):
        before = [{"name": n, "source": "registry"} for n in ("a", "a", "b")]
        after = [{"name": n, "source": "registry"} for n in ("a", "b", "b")]
        errors = list(version_errors("Cargo.lock", after, before))
        self.assertEqual(errors, ["Cargo.lock: b grew from 1 to 2 copies"])

    def test_single_new_package_and_reduced_counts_pass(self):
        old = [{"name": "a"}] * 2
        new = [{"name": "a"}, {"name": "b"}]
        self.assertFalse(list(version_errors("Cargo.lock", new, old)))

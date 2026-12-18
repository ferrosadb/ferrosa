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

"""Tests for scripts/ci/check-every-test-runs.py and its source scan.

The check reads Rust source and workflow commands itself, so each rule it
applies is pinned here on a small tree: a rule it gets wrong would report a
hidden test as covered. The last class runs it on this repository.
"""
from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "scripts" / "ci" / "check-every-test-runs.py"

spec = importlib.util.spec_from_file_location("check_every_test_runs", SCRIPT)
check = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = check
spec.loader.exec_module(check)

SUITE = """SELECTION=(--all-features --workspace --exclude beta)
MAIN_FILTER='not binary(node_process)'
SKIPS=(
  --skip ::slow::
  # A comment between patterns.
  --skip binary_
)
cargo nextest run "${SELECTION[@]}" "${TARGETS[@]}" -E "$MAIN_FILTER" -- "${SKIPS[@]}"
"""


class Tree(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.repo = Path(tmp.name).resolve()
        self.write("alpha/Cargo.toml", '[package]\nname = "alpha"\n')
        self.write("alpha/src/lib.rs", "")
        self.write("beta/Cargo.toml", '[package]\nname = "beta"\n')
        self.write("beta/src/lib.rs", "")
        self.write("scripts/ci/pr-test-suite.sh", SUITE)
        self.write(".github/workflows/nightly.yml", "")

    def write(self, rel: str, text: str) -> None:
        path = self.repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")

    def workflow(self, *commands: str, runner: str = "ubuntu-24.04") -> None:
        body = "".join(f"          {c}\n" for c in commands)
        self.write(".github/workflows/nightly.yml",
                   f"jobs:\n  a:\n    runs-on: {runner}\n    steps:\n      - run: |\n{body}")

    def names(self) -> list[str]:
        return sorted(f"{t.binary_id} {t.name}" for t in check.inventory(self.repo))

    def hidden(self) -> list[str]:
        return sorted(t.name for t in check.unselected(check.inventory(self.repo), check.lanes(self.repo)))


class SourceScan(Tree):
    def test_names_follow_files_and_inline_modules(self):
        self.write("alpha/src/lib.rs", "mod a;\n#[cfg(test)]\nmod tests {\n #[test]\n fn t() { let _ = '{'; }\n mod slow { #[tokio::test(flavor = \"x\")]\n async fn s() {} } }\n")
        self.write("alpha/src/a.rs", "mod b;\n#[test]\nfn in_a() {}\n")
        self.write("alpha/src/a/b.rs", "#[test]\nfn in_b() {}\n")
        self.write("alpha/tests/node.rs", "#[path = \"common/x.rs\"]\nmod common;\n#[test]\nfn t() {}\n")
        self.write("alpha/tests/common/x.rs", "#[test]\nfn shared() {}\n")
        self.write("alpha/src/main.rs", "#[test]\nfn in_bin() {}\n")
        self.assertEqual(self.names(), [
            "alpha a::b::in_b", "alpha a::in_a", "alpha tests::slow::s", "alpha tests::t",
            "alpha::bin/alpha in_bin", "alpha::node common::shared", "alpha::node t",
        ])

    def test_comments_and_strings_are_not_code(self):
        self.write("alpha/src/lib.rs",
                   '// #[test] fn a() {}\n/* #[test] /* } */ fn b() {} */\n'
                   'const S: &str = "}} #[test] fn c() {}";\nconst R: &str = r#"" { #[test] fn d() {}"#;\n'
                   "fn helper() {}\n#[test]\n#[should_panic(expected = \"] {\")]\nfn real<'a>() {}\n")
        self.assertEqual(self.names(), ["alpha real"])

    def test_tests_written_by_macros_are_found(self):
        self.write("alpha/src/lib.rs",
                   "macro_rules! case { ($name:ident, $n:expr) => { #[test] fn $name() { run($n) } }; }\n"
                   "case!(first, 1);\ncase!(\n    second,\n    2\n);\n"
                   "proptest! { #[test] fn prop(x in 0..9) {} }\n")
        self.assertEqual(self.names(), ["alpha first", "alpha prop", "alpha second"])

    def test_a_missing_module_file_is_an_error(self):
        self.write("alpha/src/lib.rs", "mod gone;\n")
        with self.assertRaisesRegex(ValueError, "mod gone"):
            check.inventory(self.repo)


class Selection(Tree):
    def test_a_skip_hides_every_name_it_is_part_of(self):
        # t_803d03be: a pattern for one test hid unrelated ones.
        self.write("alpha/src/lib.rs", "#[test]\nfn parses_binary_suffixes() {}\n#[test]\nfn parses() {}\n")
        self.assertEqual(self.hidden(), ["parses_binary_suffixes"])

    def test_another_workflow_covers_what_the_pr_run_leaves_out(self):
        self.write("alpha/src/lib.rs", "mod tests { mod slow { #[test]\nfn s() {} } }\n#[test]\nfn binary_a() {}\n")
        self.assertEqual(self.hidden(), ["binary_a", "tests::slow::s"])
        self.workflow("cargo test --workspace --all-features \\", "  -- ::slow::")
        self.assertEqual(self.hidden(), ["binary_a"])

    def test_excluded_crates_and_binaries_need_their_own_command(self):
        self.write("beta/src/lib.rs", "#[test]\nfn in_beta() {}\n")
        self.write("alpha/tests/node_process.rs", "#[test]\nfn boots() {}\n")
        self.assertEqual(self.hidden(), ["boots", "in_beta"])
        self.workflow("cargo test -p beta --lib", "cargo test -p alpha --test node_process 2>&1 | tee log")
        self.assertEqual(self.hidden(), [])

    def test_commands_that_run_nothing_do_not_count(self):
        self.write("beta/src/lib.rs", "#[test]\nfn in_beta() {}\n")
        self.workflow("cargo test -p beta --no-run", "cargo test -p beta -- --list", "# cargo test -p beta",
                      'echo "cargo test -p beta"', "cargo test -p beta --doc")
        self.assertEqual(self.hidden(), ["in_beta"])

    def test_ignored_tests_need_a_run_that_asks_for_them(self):
        self.write("alpha/src/lib.rs", "#[test]\n#[ignore = \"cluster\"]\nfn live() {}\n")
        self.assertEqual(self.hidden(), ["live"])
        self.workflow("cargo test --workspace -- --ignored")
        self.assertEqual(self.hidden(), [])

    def test_a_platform_test_needs_a_run_on_that_platform(self):
        self.write("beta/src/lib.rs", "#[cfg(target_os = \"macos\")]\n#[test]\nfn mac() {}\n"
                                      "#[cfg(all(unix, not(target_os = \"linux\")))]\n#[test]\nfn both() {}\n"
                                      "#[cfg(target_os = \"linux\")]\n#[test]\nfn both() {}\n")
        self.workflow("cargo test -p beta")
        self.assertEqual(self.hidden(), ["mac"])
        self.workflow("cargo test -p beta", runner="macos-15")
        self.assertEqual(self.hidden(), [])

    def test_a_feature_gated_test_needs_the_feature(self):
        self.write("beta/src/lib.rs", "#![cfg(feature = \"live\")]\n#[test]\nfn gated() {}\n")
        self.workflow("cargo test -p beta")
        self.assertEqual(self.hidden(), ["gated"])
        self.workflow("cargo test -p beta --features live")
        self.assertEqual(self.hidden(), [])

    def test_a_run_that_passes_when_time_runs_out_covers_only_the_binary_it_names(self):
        self.write("beta/src/lib.rs", "#[test]\nfn unit() {}\n")
        self.write("beta/tests/props.rs", "#[test]\nfn prop() {}\n")
        self.workflow('timeout "${FUZZ_BUDGET_SECS}" cargo test --workspace',
                      'timeout "${FILEIO_FUZZ_BUDGET_SECS}" cargo test -p beta --test props')
        self.assertEqual(self.hidden(), ["unit"])

    def test_an_uploaded_binary_counts_as_run(self):
        self.write("beta/tests/live.rs", "#![cfg(feature = \"x\")]\n#[test]\nfn a() {}\n#[test]\n#[ignore]\nfn b() {}\n")
        self.workflow('(cd "$(cat live-cluster-bins/live.cwd)" && "$GITHUB_WORKSPACE/live-cluster-bins/live" --ignored)')
        self.assertEqual(self.hidden(), ["a"])

    def test_nextest_listing_a_test_the_scan_missed_is_reported(self):
        self.write("alpha/src/lib.rs", "#[test]\nfn known() {}\n")
        listing = self.repo / "list.json"
        listing.write_text(json.dumps({"rust-suites": {"alpha": {"testcases": {"known": {}, "odd": {}}}}}))
        self.assertEqual(check.missed_by_scan(check.inventory(self.repo), [listing]), ["alpha  odd"])


class ThisRepository(unittest.TestCase):
    def test_every_test_runs_in_some_workflow(self):
        run = subprocess.run([sys.executable, str(SCRIPT)], capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, f"{run.stdout}{run.stderr}")


if __name__ == "__main__":
    unittest.main()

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

"""scripts/ci/run-exactly.sh: a nightly that names its tests must run them all."""

import subprocess
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/ci/run-exactly.sh"
TWO = "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 9 filtered out; finished in 0.01s"
NONE = "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 11 filtered out; finished in 0.00s"


def run(count: str, output: str, status: int = 0) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["bash", str(SCRIPT), count, "bash", "-c", f'printf "%s\\n" "$1"; exit {status}', "_", output],
        capture_output=True, text=True, check=False,
    )


class RunExactly(unittest.TestCase):
    def test_the_count_is_summed_over_every_binary(self):
        self.assertEqual(run("4", f"{TWO}\n{NONE}\n{TWO}").returncode, 0)

    def test_a_filter_that_matches_nothing_fails(self):
        done = run("1", NONE)
        self.assertEqual(done.returncode, 1)
        self.assertIn("expected 1 tests to pass, but 0 ran", done.stderr)

    def test_one_renamed_test_among_several_fails(self):
        self.assertEqual(run("3", TWO).returncode, 1)

    def test_a_failing_command_fails_with_its_own_status(self):
        self.assertEqual(run("2", TWO, status=101).returncode, 101)

    def test_a_count_of_zero_is_refused(self):
        self.assertEqual(run("0", NONE).returncode, 2)


if __name__ == "__main__":
    unittest.main()

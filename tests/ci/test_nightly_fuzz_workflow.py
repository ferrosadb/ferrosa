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

import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "nightly-fuzz.yml"
DOCKER_SMOKE = ROOT / "tests" / "docker-smoke.sh"


class NightlyFuzzWorkflowTest(unittest.TestCase):
    def test_property_fuzz_keeps_loadgen_coverage_but_skips_binary_smoke(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")
        match = re.search(
            r"name: Run property tests \([^\n]*fuzz session\).*?run: \|\n(?P<run>(?: {10}[^\n]*\n|\n)*)",
            workflow,
            flags=re.S,
        )
        self.assertIsNotNone(match, "nightly fuzz workflow should have a property-test run block")
        assert match is not None

        run_block = match.group("run")
        self.assertIn(
            "--all-features --workspace --lib --tests",
            run_block,
            "nightly fuzz must continue running the workspace property suite",
        )
        self.assertNotIn(
            "--exclude ferrosa-loadgen",
            run_block,
            "do not drop ferrosa-loadgen property coverage to avoid binary_smoke",
        )
        # By full name: `--skip` matches any part of any test's name in any
        # crate, and the bare prefix hid 33 unrelated tests (t_803d03be).
        self.assertNotRegex(run_block, r"--skip binary_(?!\w)")
        for smoke_test in (
            "binary_list_profiles",
            "binary_help",
            "binary_short_load_test",
            "binary_write_heavy_no_resource_abort",
        ):
            self.assertRegex(
                run_block,
                rf"--skip {smoke_test}(?!\w)",
                "nightly fuzz has no FERROSA_TEST_LOADGEN, so it skips the loadgen binary smoke tests",
            )
        self.assertIn(
            "--skip ucs_load_s3_",
            run_block,
            "nightly fuzz should intentionally skip loadgen S3 smoke tests unless it provisions FERROSA_TEST_CONTAINERS",
        )
        for smoke_test in (
            "ucs_load_read_heavy",
            "ucs_load_balanced",
            "ucs_load_write_heavy",
        ):
            self.assertIn(
                f"--skip {smoke_test}",
                run_block,
                "nightly fuzz should skip long deterministic load smoke tests while keeping proptest coverage",
            )
        self.assertNotIn(
            "--skip ucs_load_random_profile",
            run_block,
            "nightly fuzz must keep ferrosa-loadgen proptest coverage active",
        )

    def test_fuzz_job_reclaims_runner_disk_before_the_all_features_build(self):
        # This job builds the whole workspace with --all-features in debug;
        # ci.yml records that build as ">30GB of target artifacts", and a
        # GitHub-hosted runner starts with ~14GB free. Without a reclaim step
        # the runner itself dies mid-job writing its own diag log —
        # "System.IO.IOException: No space left on device :
        # /home/runner/actions-runner/cached/<v>/_diag/Worker_<ts>-utc.log" —
        # which is how nightly runs 47601412109, 47975928763, 48218248255 and
        # 48461658564 all failed, ~14 minutes in, with no failed step recorded.
        # ci.yml, nightly-slow-tests.yml, elle-strict-serializable-nightly.yml
        # and jepsen-multi-dc-nightly.yml all reclaim; this job must too, and
        # must do it before the build that fills the disk.
        workflow = WORKFLOW.read_text(encoding="utf-8")
        self.assertIn(
            "name: Free disk space",
            workflow,
            "nightly fuzz must reclaim runner disk before the --all-features build",
        )
        self.assertIn(
            "/opt/hostedtoolcache",
            workflow,
            "the reclaim must include the tool cache; dotnet/android/ghc alone "
            "still left runners at ENOSPC (see ci.yml 'Free disk space')",
        )
        self.assertLess(
            workflow.index("name: Free disk space"),
            workflow.index("name: Build AssemblyScript UDF toolchain bundle"),
            "the reclaim must run before the build, not after the disk is full",
        )

    def test_pair_failover_keeps_replica_reads_and_requires_promotion_for_writes(self):
        smoke = DOCKER_SMOKE.read_text(encoding="utf-8")
        phase_two = smoke.split("# Phase 2: Kill primary, verify degraded behavior", 1)[1]
        phase_two, phase_three = phase_two.split("# Phase 3: Operator promotion", 1)

        self.assertIn(
            'wait_for_cql_value 9043 "SELECT v FROM smoke_test.kv WHERE k = \'key1\';"',
            phase_two,
            "an unpromoted secondary must still serve its replicated data",
        )
        self.assertIn(
            '"from_node1" "unpromoted node2 read key1"',
            phase_two,
            "the replica read must return the replicated value, not merely succeed",
        )
        self.assertIn(
            'if cql2 "INSERT INTO smoke_test.kv (k, v) VALUES (\'should_fail\', \'nope\')"',
            phase_two,
            "writes must remain fenced until operator promotion",
        )
        self.assertIn(
            "Unpromoted node2 served a CQL write after node1 death",
            phase_two,
        )

        promote = 'curl -s -X POST "http://localhost:9091/api/cluster/promote"'
        self.assertIn(promote, phase_three)
        self.assertIn('wait_cql 9043 "node2" "$PAIR_CQL_TIMEOUT"', phase_three)
        for key in ("key1", "key2"):
            self.assertGreater(
                phase_three.index(f"SELECT v FROM smoke_test.kv WHERE k = '{key}';"),
                phase_three.index(promote),
                "the promoted-node phase must also verify both replicated values",
            )


if __name__ == "__main__":
    unittest.main()

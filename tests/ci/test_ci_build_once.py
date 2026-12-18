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

"""PR CI builds each shipped binary once, and every job runs one of them.

12-factor build/release/run: one build stage produces each artifact, and every
later stage runs an artifact instead of compiling its own. ci.yml used to
compile the server's release binary five times per run: musl `ferrosa/full`,
a glibc default-features node image, a glibc `flight` binary, and the glibc
install-smoke tarball on Linux and macOS.

Two binaries ship on Linux, and CI builds each of them exactly once, with the
command release.yml ships it with:

* glibc `ferrosa/full` (`build-node-image`): 15-20% faster than musl, and the
  build to ship wherever the host has a new enough glibc. The test node image,
  examples, the secure-compose overlay, the integration cluster, the
  PostgreSQL Jepsen cluster and the paired repositories all run it.
* musl `ferrosa/full` (`musl`): the static build for hosts without a usable
  glibc. The main ruleset requires its check, "Static Build (musl)".

The PR install smoke installs both tarballs, staged from those two builds.
Whether Arrow Flight listens is runtime config (`FERROSA_FLIGHT_ENABLED`), not
a third build: the test node image ships it off so the paired repositories
that pull the image see no new listener, and the jobs that need it turn it on.
"""

import re
import unittest
from pathlib import Path

from tests.ci import test_pr_test_shards
from tests.ci.test_ci_cache_workflow import cargo_commands, jobs

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPO_ROOT / ".github" / "workflows"
CI = (WORKFLOWS / "ci.yml").read_text(encoding="utf-8")
RELEASE = (WORKFLOWS / "release.yml").read_text(encoding="utf-8")
SECURE_OVERLAY = (REPO_ROOT / "docker-compose.secure.yml").read_text(encoding="utf-8")

GLIBC_TARGET = "x86_64-unknown-linux-gnu"
MUSL_TARGET = "x86_64-unknown-linux-musl"
GLIBC_BUILD = (
    f"cargo build --locked --release --target {GLIBC_TARGET} "
    "-p ferrosa -p ferrosa-ctl --features ferrosa/full"
)
MUSL_BUILD = (
    f"cargo build --release --target {MUSL_TARGET} "
    "-p ferrosa -p ferrosa-ctl --features ferrosa/full"
)
GLIBC_JOB = "glibc"  # compiles, in the Ubuntu 22.04 container
BUILD_JOB = "build-node-image"  # packages that build into the test node image
MUSL_JOB = "musl"
# Jobs that run the server binary. None of them may compile it.
CONSUMERS = ("examples", "secure-compose", "integration", "postgres-jepsen-fault")


def release_builds(job):
    # Whitespace-normalized: a joined line continuation leaves a double space.
    return [" ".join(c.split()) for c in cargo_commands(job) if re.search(r"cargo build\b.*--release", c)]


class CiBuildsEachShippedBinaryOnce(unittest.TestCase):
    def setUp(self):
        self.jobs = jobs(CI)

    def test_exactly_two_jobs_compile_a_release_binary_once_each(self):
        builders = {name for name, job in self.jobs.items() if release_builds(job)}
        self.assertEqual(builders, {GLIBC_JOB, MUSL_JOB})
        self.assertEqual(release_builds(self.jobs[GLIBC_JOB]), [GLIBC_BUILD])
        self.assertEqual(release_builds(self.jobs[MUSL_JOB]), [MUSL_BUILD])

    def test_each_build_is_the_command_release_yml_ships(self):
        release = jobs(RELEASE)
        gnu = [c.replace("${{ matrix.target }}", GLIBC_TARGET) for c in release_builds(release["build-linux-gnu"])]
        self.assertIn(GLIBC_BUILD, gnu)
        self.assertIn(MUSL_BUILD, release_builds(release["build-linux-x86_64"]))

    def test_the_glibc_build_runs_where_release_builds_it(self):
        # release.yml builds glibc in Ubuntu 22.04 (glibc 2.35) so every glibc
        # artifact runs on 22.04 and newer. CI builds in the same container, or
        # it tests a binary with a different glibc requirement than ships.
        from tests.ci.test_release_glibc import CI_UBUNTU_2204, UBUNTU_2204

        # The mirror changes only the registry hostname. Both pins include
        # the same repository and complete release manifest digest.
        self.assertIn(f"image: {CI_UBUNTU_2204}", self.jobs[GLIBC_JOB])
        self.assertIn(f"image: {UBUNTU_2204}", jobs(RELEASE)["build-linux-gnu"])
        self.assertIn('GLIBC_FLOOR: "2.35"', self.jobs[GLIBC_JOB])

    def test_the_musl_job_reports_the_required_check(self):
        # The main ruleset requires "Static Build (musl)" (gh api
        # repos/ferrosadb/ferrosa/rules/branches/main). Losing the name blocks
        # every merge until the ruleset is edited.
        self.assertRegex(self.jobs[MUSL_JOB], r"(?m)^    name: Static Build \(musl\)$")

    def test_the_duplicate_build_jobs_are_gone(self):
        self.assertNotIn("build-flight-binary", self.jobs)

    def test_the_node_image_packages_the_glibc_build_with_flight_off(self):
        # A container job has no docker daemon, so the image is packaged on
        # the host from the glibc job's artifact, without compiling.
        job = self.jobs[BUILD_JOB]
        self.assertRegex(job, rf"(?m)^    needs: {GLIBC_JOB}$")
        self.assertIn("name: ferrosa-glibc", job)
        self.assertIn("name: ferrosa-glibc", self.jobs[GLIBC_JOB])
        self.assertIn("ENV FERROSA_FLIGHT_ENABLED=false", job)
        self.assertEqual(cargo_commands(job), [])

    def test_every_consumer_runs_the_built_image_and_compiles_no_server(self):
        for name in CONSUMERS:
            job = self.jobs[name]
            self.assertRegex(job, rf"(?m)^    needs: .*\b{BUILD_JOB}\b", name)
            self.assertIn("name: ferrosa-node-image", job, name)
            self.assertEqual(release_builds(job), [], name)

    def test_the_production_overlay_turns_flight_on_by_config(self):
        self.assertRegex(SECURE_OVERLAY, r'FERROSA_FLIGHT_ENABLED: "true"')

    def test_the_pr_install_smoke_installs_both_shipped_linux_tarballs(self):
        # The PR install smoke used to compile and install a glibc
        # default-features build: a Linux release compile of a build no user
        # gets. It now stages each shipped tarball from its one build.
        job = self.jobs["install-smoke"]
        self.assertRegex(job, r"(?m)^    needs: \[glibc, musl\]$")
        for artifact, target in (("ferrosa-glibc", GLIBC_TARGET), ("ferrosa-musl-static", MUSL_TARGET)):
            self.assertIn(artifact, job)
            self.assertIn(target, job)
        self.assertIn("stage-release-tarball.sh", job)
        self.assertIn("tests/install_smoke.sh --ferrosa-tarball", job)
        self.assertEqual(cargo_commands(job), [])

    def test_the_isolated_harness_run_reuses_the_main_test_build(self):
        # `-p ferrosa` resolved features differently from the main run's
        # `--workspace` selection, so cargo rebuilt the workspace: 2m55s of
        # compile to run 24s of tests (CI run 40017365568). Both runs use the
        # same SELECTION, narrowed by a filterset, so the harness run builds
        # nothing new.
        suite = test_pr_test_shards.suite()
        runs = [l for l in suite["text"].splitlines() if re.search(r"cargo nextest (?:run|list)\b", l)]
        self.assertEqual(len(runs), 6, runs)
        for line in runs:
            self.assertIn('"${SELECTION[@]}" "${TARGETS[@]}"', line)
        self.assertIn("package(ferrosa) and (", suite["harness_filter"])

    def test_every_real_process_harness_runs_in_the_isolated_step(self):
        # A `*_process` binary boots real `ferrosa` node processes and waits on
        # their readiness. Inside the main parallel run a node can be starved
        # for its whole readiness budget, so every such binary is excluded
        # there and run on its own. The set used to be a hand-kept count of
        # six, and data_center_process / data_dir_lock_process were added
        # without joining it (t_98f192af): they ran in the main run, and
        # data_center_process failed 1 of 3 at its 120 s deadline under load
        # while passing 3/3 in 8 s alone. Derive the set from the tree instead.
        on_disk = {p.stem for p in (REPO_ROOT / "ferrosa" / "tests").glob("*_process.rs")}
        self.assertTrue(on_disk, "no ferrosa/tests/*_process.rs found; the glob is wrong")
        suite = test_pr_test_shards.suite()
        excluded = set(re.findall(r"not binary\((\w+_process)\)", suite["main_filter"]))
        selected = set(re.findall(r"binary\((\w+)\)", suite["harness_filter"]))
        self.assertEqual(excluded, on_disk, "main run must exclude every *_process binary")
        self.assertEqual(selected, on_disk, "isolated step must run every *_process binary")
        self.assertIn("scripts/ci/pr-test-suite.sh run-harness", self.jobs["test"])

    def test_jobs_that_run_a_test_binary_another_job_builds_compile_nothing(self):
        # Each test binary is built once per run. The oracle runs in the shard
        # that builds it; the live-cluster tests and the PostgreSQL fault
        # schedule run binaries a shard or jepsen-smoke built and uploaded.
        for name in ("postgres-oracle", "integration", "postgres-jepsen-fault"):
            job = self.jobs[name]
            self.assertEqual(cargo_commands(job), [], name)
            self.assertNotIn("Swatinem/rust-cache@", job, name)
            self.assertNotIn("dtolnay/rust-toolchain@", job, name)

    def test_the_live_cluster_tests_run_the_shards_binaries(self):
        job = self.jobs["integration"]
        self.assertRegex(job, r"(?m)^    needs: \[build-node-image, test\]$")
        self.assertIn("pattern: live-cluster-bins-*", job)
        self.assertIn("no shard exported", job)
        shard = self.jobs["test"]
        self.assertIn("ferrosa-cql::fts_live_cluster ferrosa-cluster::replicated_jsonb_index_live", shard)
        self.assertIn("name: live-cluster-bins-${{ matrix.shard }}", shard)

    def test_the_jepsen_tests_are_built_once(self):
        smoke = self.jobs["jepsen-smoke"]
        builds = [c for c in cargo_commands(smoke) if "--no-run" in c]
        self.assertEqual(len(builds), 1, cargo_commands(smoke))
        for target in ("--lib", "--test ci_workflow", "--test postgres_strict_serializable"):
            self.assertIn(target, builds[0])
        self.assertIn("name: jepsen-postgres-fault-bin", smoke)
        fault = self.jobs["postgres-jepsen-fault"]
        self.assertRegex(fault, r"(?m)^    needs: \[build-node-image, jepsen-smoke\]$")
        self.assertIn("name: jepsen-postgres-fault-bin", fault)

    def test_the_from_source_install_smokes_do_not_run_per_pr(self):
        # install-smoke.yml compiles ferrosa on Linux and macOS and ferrosa-memory
        # from source. It gates releases (workflow_call) and runs on main and
        # nightly; per PR, the job above covers the Linux install.
        smoke = (WORKFLOWS / "install-smoke.yml").read_text(encoding="utf-8")
        triggers = smoke.split("\njobs:\n", 1)[0]
        self.assertNotIn("pull_request_target:", triggers)
        self.assertNotIn("pull_request:", triggers)
        self.assertIn("workflow_call:", triggers)
        self.assertIn("schedule:", triggers)


if __name__ == "__main__":
    unittest.main()

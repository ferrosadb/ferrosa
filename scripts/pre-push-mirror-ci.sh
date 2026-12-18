#!/usr/bin/env bash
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

# pre-push-mirror-ci.sh — Run CI's `cargo test` invocation on the crates a push changes.
#
# The pushed range comes from pre-commit (PRE_COMMIT_FROM_REF / PRE_COMMIT_TO_REF)
# or, when git's own hook calls this with `<remote> <url>`, from the ref lines on
# stdin; scripts/changed-crates.py maps it to crates. Only those are tested here: CI
# tests the whole workspace on every PR. A change to a file every crate is built
# from (Cargo.lock, the root Cargo.toml, the toolchain) tests everything, and so
# does a run with no pushed range, or with FERROSA_PREPUSH_ALL=1.
#
# Mirrors the "Run tests" step in .github/workflows/ci.yml. Run in full, it is:
#
#   cargo test --all-features --workspace --lib --tests \
#       --exclude ferrosa-jepsen \
#       -- --skip <infrastructure-gated-test> ...
#
# The skipped tests run in the CI integration job under
# FERROSA_TEST_CONTAINERS=1 with the cluster already up. Locally,
# that's gated behind FERROSA_PRE_PUSH_INTEGRATION=1 in
# .pre-commit-config.yaml.
#
# Run this all-features gate as an unprivileged Linux user: live-infra-tests
# includes the real-file STATX_DIOALIGN probe, which rejects other platforms,
# and root bypasses the permission-failure fixtures' filesystem controls.
#
# Speed: ~30-50% faster via cargo-nextest when installed (parallel
# by binary AND by test). Falls back to `cargo test` otherwise.
#
# Bypass: FERROSA_SKIP_PREPUSH=1 git push  (or git push --no-verify)

set -euo pipefail

# Bypass when explicitly requested. Use sparingly — the whole point of
# this hook is "don't push something that will fail CI".
if [ "${FERROSA_SKIP_PREPUSH:-0}" = "1" ]; then
  echo "FERROSA_SKIP_PREPUSH=1 — skipping pre-push test gate"
  exit 0
fi

# Decide the scope before anything slow. A failure to work it out stops the push.
# The whole workspace is the default, and what
# scripts/ci/guard-all-features-lane-live-infra.py checks this lane as.
SCOPE=(--workspace --exclude ferrosa-jepsen)
scope=--workspace
if [ "${FERROSA_PREPUSH_ALL:-0}" = 1 ]; then
  echo "FERROSA_PREPUSH_ALL=1 — testing the whole workspace"
elif [ "$#" -eq 2 ]; then
  scope="$(python3 scripts/changed-crates.py --push)"
elif [ -n "${PRE_COMMIT_FROM_REF:-}" ] && [ -n "${PRE_COMMIT_TO_REF:-}" ]; then
  scope="$(python3 scripts/changed-crates.py "$PRE_COMMIT_FROM_REF" "$PRE_COMMIT_TO_REF")"
fi
if [ "$scope" != --workspace ]; then
  SCOPE=()
  for crate in $scope; do
    case "$crate" in
      # CI's test shards leave it out as well; its own jobs run it.
      ferrosa-jepsen) echo "pre-push: $crate changed; its tests run in CI's Jepsen jobs, not here" >&2 ;;
      *) SCOPE+=(-p "$crate") ;;
    esac
  done
  if [ "${#SCOPE[@]}" -eq 0 ]; then
    echo "pre-push: this push changes no crate tested here; CI runs the whole workspace"
    exit 0
  fi
fi

# Skip list — must match `.github/workflows/ci.yml` step "Run tests".
# Tests gated by FERROSA_TEST_CONTAINERS / FERROSA_TEST_FIRECRACKER /
# FERROSA_TEST_CLUSTER_NODES per CLAUDE.md test policy.
SKIPS=(
  --skip ::slow::
  --skip accord::perf
  --skip conflict_index_residency_projection_absolute
  # Absolute resident-byte bounds (measures the host, not the decode). ci.yml
  # excludes the whole binary with nextest's `-E 'not binary(accord_apply_decode_residency)'`;
  # `cargo test` has no binary filter (its `--skip` matches the TEST name, never
  # the binary name), so the mirror skips that binary's four test names instead —
  # the only form that filters under BOTH runners. This keeps this set EQUAL to
  # ci.yml's (tests/ci/test_cluster_data_loss_workflow.py pins that). The
  # load-independent replacement runs on every PR and is NOT skipped.
  --skip apply_writeset_peak_stays_within_the_input_size
  --skip apply_writeset_borrowed_does_not_hold_the_decoded_batch_resident
  --skip a_materialized_decoded_batch_trips_the_residency_guard
  --skip a_retained_input_payload_trips_the_residency_guard
  --skip cassandra_reads_compacted
  --skip compaction_end_to_end_pipeline
  --skip reads_never_panic_on_arbitrary_content
  --skip corrupt_sstable_bytes_never_panic_never_oom
  --skip peak_resident_readers_within_cap
  --skip streaming_equals_single_pass
  --skip bounded_fetch_reassembles_to_single_pass
  --skip read_merge_is_lww_no_data_loss
  --skip digest_walk_is_deterministic
  --skip differential_oracle
  --skip real_typed_edges_paged_scan_delivers_every_distinct_row
  --skip count_range_metadata_merger_dedups_real_typed_edges_sstables
  --skip promote_dir_fsync_lazyfs_crash_loses_neither_copy
  # Live-infra: needs a 3-node cluster; runs in the "Cluster integration
  # tests" CI job, as in ci.yml.
  --skip replicated_jsonb_index_builds_on_every_node
  # Live-infra: needs the 0.38.10 binary (FERROSA_TEST_UPGRADE_FROM_BIN);
  # ferrosa/tests/upgrade_from_0_38_10_process.rs.
  --skip upgrade_0_38_10_
  --skip strict_pair_live_s3_ack_replays_exact_mutation
  # Real-process 3-node harness (ferrosa/tests/formation_late_node_first_ddl_process.rs).
  # ci.yml excludes the binary from the parallel run with `-E 'not
  # binary(formation_late_node_first_ddl_process)'` and runs it in the isolated
  # harness step; as above, `cargo test` cannot filter a binary, so the mirror
  # skips its test name and ci.yml carries the same `--skip` to keep the sets equal.
  --skip first_ddl_after_formation_with_a_late_node_succeeds_and_is_visible
  # ferrosa-loadgen's live tests: four spawn `cargo run` (FERROSA_TEST_LOADGEN),
  # three need an S3 endpoint (FERROSA_TEST_CONTAINERS). Whole names: a pattern
  # like `binary_` also matched 33 tests in other crates.
  --skip binary_list_profiles
  --skip binary_help
  --skip binary_short_load_test
  --skip binary_write_heavy_no_resource_abort
  --skip ucs_load_s3_
)

# Linux-only live-infra tests: real on Linux (ci.yml and nightly run them
# there), but on any other host the same name compiles to a panic by design.
# CI never sees this list; it exists because this hook also runs on macOS, where
# without it every push failed deterministically (2026-11-22). The guard
# (scripts/ci/guard-all-features-lane-live-infra.py) fails if a new
# `cfg(all(feature = "live-infra-tests", not(target_os = "linux")))` test is
# missing here.
NON_LINUX_SKIPS=(
  --skip dio_align_probe_runs_on_a_real_linux_file
)
if [ "$(uname -s)" != Linux ]; then
  echo "pre-push: $(uname -s) host, so these Linux-only tests are skipped here (CI runs them on Linux):" >&2
  for arg in "${NON_LINUX_SKIPS[@]}"; do
    [ "$arg" = --skip ] || echo "  $arg" >&2
  done
  SKIPS+=("${NON_LINUX_SKIPS[@]}")
fi

# `cargo nextest run` hangs on this workspace's lib targets on macOS
# arm64 (no progress for 30+ min after `Finished` compile). cargo
# test does not exhibit the hang. See task #15. Until the nextest
# hang is fixed, force the cargo-test path.
#
# Use the default thread pool (one per core) — CI does the same. The
# previous `--test-threads=1` here turned a ~10–15 min mirror into a
# ~3 h sequential run with no documented justification, and CI itself
# never passed that flag (see .github/workflows/ci.yml).
# The CI job builds the pinned AssemblyScript compiler before --all-features
# tests. Reuse an explicit bundle, or build the same prerequisite locally.
if [ -z "${FERROSA_ASC_BUNDLE:-}" ]; then
  asc_dir=$(mktemp -d "${TMPDIR:-/tmp}/ferrosa-prepush-asc.XXXXXX")
  trap 'rm -rf "$asc_dir"' EXIT
  export FERROSA_ASC_BUNDLE="$asc_dir/asc-bundle.mjs"
  bash ferrosa-udf/examples/asc-poc/build-bundle.sh "$FERROSA_ASC_BUNDLE"
fi
if [ ! -s "$FERROSA_ASC_BUNDLE" ]; then
  echo "FERROSA_ASC_BUNDLE must name a non-empty compiler bundle: $FERROSA_ASC_BUNDLE" >&2
  exit 1
fi

echo "=== cargo test ${SCOPE[*]} --lib --tests (CI's flags; CI runs the whole workspace) ==="
cargo test \
  --all-features \
  "${SCOPE[@]}" --lib --tests \
  -- "${SKIPS[@]}"

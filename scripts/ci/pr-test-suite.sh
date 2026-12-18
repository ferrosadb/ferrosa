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

# The PR test suite in one place: what CI compiles, and which of those tests
# each PR runs. ci.yml's `Tests (shard N/3)` jobs call it, each with its N:
#
#   list <N> <dir>         compile shard N's test binaries (with --timings) and
#                          write its lists: expected-{main,harness,oracle}-N.json
#   run-main <N>           run shard N's tests
#   run-harness <N>        run its real-process harnesses, alone on the machine
#   run-oracle <N>         run the differential oracle against real PostgreSQL
#   export-bins <N> <list.json> <dir> <binary-id>...
#                          copy the named binaries this shard built (per its
#                          `list` output) into <dir>
#                          for a later job (the live-cluster tests)
#   report <N> <out>       shard N's line coverage, lcov to <out>
#
# Every command builds and runs INSTRUMENTED (cargo llvm-cov show-env), so the
# tests run once and the same run measures coverage: no second, instrumented
# copy of the shards compiles the selection again and reruns every test. The
# `Coverage` job merges the three lcov files and applies the floor
# (scripts/ci/coverage-gate.py). The harnesses and the oracle run instrumented
# too, so what they exercise counts.
#
# The shards are partitioned by test BINARY, not by test: each shard compiles
# and runs only its own binaries, so every test binary is built once per run.
# scripts/ci/test-shards.json assigns each one to a shard and
# scripts/ci/plan-test-shards.py checks and regenerates it. Every shard selects
# with `--workspace --all-features` plus its target flags (`--lib --bins`,
# `--test NAME`), so cargo resolves features over the whole workspace and builds
# each unit exactly as the full build does; a `-p` subset would resolve features
# over the subset and build different artifacts.
#
# Building once and shipping a nextest archive was measured and rejected: the
# archive of this selection is 14.8 GB zstd (85 GB unpacked, 339 statically
# linked binaries), 9.2 GB with dependency debuginfo off, and took 3m18s to
# write on 16 cores (specs/ci-speed, D11).
#
# The shards' JUnit reports and lists go to the `Tests` job, where
# scripts/ci/check-test-shards.py fails unless the shards' lists add up to the
# whole selection, each binary in one shard, and each listed test ran once.
#
# Contract tests that read this file: tests/ci/test_ci_build_once.py,
# tests/ci/test_ignored_test_partition.py, tests/ci/test_cluster_data_loss_workflow.py,
# tests/ci/test_pr_test_shards.py, tests/ci/test_pre_push_prerequisites.py, and
# scripts/ci/guard-all-features-lane-live-infra.py.
set -euo pipefail

SHARDS=3

# What CI compiles. Every --all-features --workspace test lane uses this set;
# the shard plan adds the targets (scripts/ci/plan-test-shards.py targets N).
SELECTION=(--all-features --workspace --exclude ferrosa-jepsen)

# The trailing `--skip <fuzz prop>` flags exclude the file-IO-heavy
# repair fuzz harness (ferrosa-storage `fuzz-fileio` feature, on under
# --all-features) from the per-PR gate; it runs deeply in
# nightly-fuzz.yml. Add new tests/repair_fuzz.rs properties to both.
# `accord::perf` and `accord::perf_regression` (the `perf-tests` feature,
# on under --all-features) assert ABSOLUTE wall-clock bounds (e.g.
# a 1000-message ReorderBuffer drain under 10 ms). On a contended
# shared runner — especially a merge-group build running several jobs
# at once — that measures the runner, not the code: it was observed at
# 52.8 ms and ejected a DOCS-ONLY PR from the merge queue
# (forge t_430e21f7). The thresholds are UNCHANGED and still enforced,
# nightly, in nightly-fuzz.yml's `perf-regression` job where the
# machine is not competing with the rest of the PR gate. Keep the two
# in sync: a new perf assertion added here must run there.
# `conflict_index_residency_projection_absolute` asserts an ABSOLUTE
# byte bound on the projected ConflictIndex residency saving. Like the
# accord perf bounds above, an absolute bound measures the runner, so it
# is skipped here and enforced nightly in nightly-fuzz.yml's
# `perf-regression` job. Keep the two in sync. Its per-PR sibling,
# `conflict_index_does_not_over_reserve_or_store_key_bytes_twice`, is a
# same-run RATIO and DOES run here.
# `accord_apply_decode_residency` (tests/) is the same class with a
# resident-byte bound instead of a wall-clock one: a counting allocator
# compares the apply path's peak live bytes against a multiple of the
# input size, so it measures the runner's allocator watermarks and the
# engine's own buffers as much as the decode — it failed this job on an
# unchanged tree. It is excluded here and runs in the SAME
# `perf-regression` job. Its load-independent replacement — the live
# entry-sized buffer budget in tests/accord_apply_decode_streaming_budget.rs
# — stays HERE, on every PR.
#
# Excluding it takes BOTH forms below, because the runners differ. A
# positional `--skip` matches the TEST name, never the binary name, so
# the old skip written as the bare binary name filtered NOTHING (the
# gate ran 4 tests, 0 skipped, and kept measuring the host). The `-E
# 'not binary(...)'` filterset is nextest's whole-binary exclusion. The
# `--skip` list still carries that binary's four test NAMES so the
# cargo-test lists that cannot express a binary filter
# (scripts/pre-push-mirror-ci.sh, nightly-fuzz.yml's fuzz session,
# bench-test-runners.sh's libtest arm) exclude the SAME tests — and
# tests/ci/test_cluster_data_loss_workflow.py's enforced ci-⇔-mirror
# `--skip` set equality holds.
# `--skip ::slow::` excludes the tests under the `slow-tests` feature
# (compiled here under --all-features, but too slow for per-PR CI);
# they run nightly in nightly-slow-tests.yml.
# LazyFS crash harness is unimplemented (T-070); in-process durability
# probes cover ordering until the crash harness exists.
# nextest, not libtest: it runs one process per test and schedules
# across every core. libtest runs each test *binary* serially, so the
# suite's wall clock was the sum of every binary's slowest test and
# one ~840s test held 43% of this job.
#
# `--` matters. Every `--skip` below is a libtest test-name filter, not
# a nextest flag (`nextest run --skip` takes a pattern and rejects
# several of these). Putting them before `--` makes nextest exit 2 with
# "unexpected argument '--skip' found" and run NOTHING — which is how
# this first failed. They are positional filters and belong after `--`,
# exactly as they were in the `cargo test` form.
#
# `--exclude` / `--lib` / `--tests` / `--all-features` take the same
# values in both runners. The `--` separator is the only difference.
# NOTE: EVERY exclusion must live in ONE `-E` expression.
#
# nextest does NOT AND repeated `-E` flags: pass two and filtering is
# silently disabled altogether. Measured on a two-binary probe crate --
# `-E 'not binary(alpha_process)' -E 'not binary(beta)'` listed BOTH
# tests, while the same two clauses joined by `and` in a single `-E`
# listed neither. This step carried two `-E` flags for a long time, so
# NO exclusion here ever took effect: the real-process cluster harnesses
# (six binaries, each spawning three real node processes) ran inside the
# ~9,700-test suite and were starved for their whole readiness budget,
# which is exactly the ~96 s failure the isolated step below exists to
# prevent. Keep one expression; never split it into a second flag.
# Keep comments out of the arrays' line continuations: in the old one-command
# form a `#` line ended the logical line and silently dropped every flag after
# it -- including the whole `--skip` list, which is how the step once ran 9,740
# tests and failed six of them.
#
# ONE expression: nextest does not AND repeated `-E` flags (see above).
MAIN_FILTER='not binary(accord_apply_decode_residency) and not binary(commit_guarantee_replica_process) and not binary(data_center_process) and not binary(data_dir_lock_process) and not binary(drop_table_replica_process) and not binary(fnf_end_to_end_process) and not binary(formation_late_node_first_ddl_process) and not binary(jsonb_first_class_cluster_process) and not binary(pg_advisory_cluster_process) and not binary(pg_public_keyspace_rf_process) and not binary(pg_select_cluster_read_process) and not binary(pg_txn_value_process) and not binary(raft_repair_process) and not binary(restart_kill_durability_process) and not binary(role_replay_failure_process) and not binary(sentry_dsn_startup_process) and not binary(upgrade_from_0_38_10_process) and not binary(upgrade_from_0_38_10_rolling_process)'
SKIPS=(
  --skip ::slow::
  --skip accord::perf
  --skip conflict_index_residency_projection_absolute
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
  --skip replicated_jsonb_index_builds_on_every_node
  # Live-infra: needs the 0.38.10 binary (FERROSA_TEST_UPGRADE_FROM_BIN);
  # ferrosa/tests/upgrade_from_0_38_10_process.rs and
  # ferrosa/tests/upgrade_from_0_38_10_rolling_process.rs.
  --skip upgrade_0_38_10_
  --skip strict_pair_live_s3_ack_replays_exact_mutation
  --skip real_typed_edges_paged_scan_delivers_every_distinct_row
  --skip count_range_metadata_merger_dedups_real_typed_edges_sstables
  --skip promote_dir_fsync_lazyfs_crash_loses_neither_copy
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

# Every `ferrosa/tests/*_process.rs` binary: each spawns real `ferrosa`
# node processes (up to three) and asserts on leader election, snapshot
# barriers, restart repair, data-center stamping or the data-dir lock.
# tests/ci/test_ci_build_once.py derives the set from the tree, so a new
# harness cannot silently land in the parallel run above. Measured 5/5 green
# locally in 13-23 s each, but inside the ~9,650-test run above a node can be
# starved for its entire 90 s readiness budget and never bind its listener --
# indistinguishable from a hang from the outside, so no harness-side budget
# rule can tell the two apart, and lengthening the budget would only mask it.
# The step above excludes these binaries; this one gives them the machine.
# The SAME package selection as the step above (`--workspace`, the same
# excludes, `--lib --tests`), narrowed by a filterset. `-p ferrosa`
# resolved features differently and rebuilt the workspace: 2m55s of
# compile for 24s of tests. tests/ci/test_ci_build_once.py pins both.
# This step carries no `--skip` list, so anything it selects by
# accident RUNS, and the file-IO-heavy tests (differential_oracle,
# cassandra_reads_compacted, compaction_end_to_end_pipeline, lazyfs
# promote, the typed-edge count merger) fail in ~0.1s without their
# infrastructure. `binary()` matches a binary name exactly, so the
# filterset selects these binaries and nothing else. Their `::slow::` tests are
# left to nightly-slow-tests.yml, as in the run above.
HARNESS_FILTER='package(ferrosa) and (binary(commit_guarantee_replica_process) or binary(data_center_process) or binary(data_dir_lock_process) or binary(drop_table_replica_process) or binary(fnf_end_to_end_process) or binary(formation_late_node_first_ddl_process) or binary(jsonb_first_class_cluster_process) or binary(pg_advisory_cluster_process) or binary(pg_public_keyspace_rf_process) or binary(pg_select_cluster_read_process) or binary(pg_txn_value_process) or binary(raft_repair_process) or binary(restart_kill_durability_process) or binary(role_replay_failure_process) or binary(sentry_dsn_startup_process) or binary(upgrade_from_0_38_10_process) or binary(upgrade_from_0_38_10_rolling_process)) and not test(/::slow::/)'

# The differential oracle compares the PostgreSQL front end with a real
# PostgreSQL in a container (FERROSA_TEST_CONTAINERS). The main run skips it
# (`--skip differential_oracle`); the shard that builds it runs it here.
ORACLE_FILTER='package(ferrosa-postgres) and binary(differential_oracle)'

usage() {
  sed -n '16,35p' "$0" >&2
  exit 2
}

[ $# -ge 2 ] || usage
command=$1
shard=$2
shift 2
[[ "$shard" =~ ^[0-9]+$ ]] && [ "$shard" -ge 1 ] && [ "$shard" -le "$SHARDS" ] || usage
mapfile -t TARGETS < <(python3 scripts/ci/plan-test-shards.py targets "$shard")
[ "${#TARGETS[@]}" -gt 0 ] || { echo "::error::shard $shard has no targets" >&2; exit 1; }
# One instrumented build for every command below: show-env exports the
# instrumentation RUSTFLAGS and LLVM_PROFILE_FILE, and leaves the target dir
# where the nextest JUnit paths expect it.
eval "$(cargo llvm-cov show-env --export-prefix)"

case "$command" in
  list)
    [ $# -eq 1 ] || usage
    mkdir -p "$1"
    # The first list compiles the shard; the other two reuse that build.
    # --timings writes target/cargo-timings/cargo-timing.html: measured compile
    # seconds per binary, which plan-test-shards.py rebalances from.
    cargo nextest list "${SELECTION[@]}" "${TARGETS[@]}" --timings --message-format json -E "$MAIN_FILTER" -- "${SKIPS[@]}" > "$1/expected-main-$shard.json"
    cp "${CARGO_TARGET_DIR:-target}/cargo-timings/cargo-timing.html" "$1/cargo-timing-$shard.html"
    cargo nextest list "${SELECTION[@]}" "${TARGETS[@]}" --message-format json -E "$HARNESS_FILTER" > "$1/expected-harness-$shard.json"
    cargo nextest list "${SELECTION[@]}" "${TARGETS[@]}" --message-format json -E "$ORACLE_FILTER" > "$1/expected-oracle-$shard.json"
    ;;
  run-main)
    [ $# -eq 0 ] || usage
    cargo nextest run "${SELECTION[@]}" "${TARGETS[@]}" --profile ci -E "$MAIN_FILTER" -- "${SKIPS[@]}"
    ;;
  run-harness)
    # Only the shard that builds package `ferrosa`'s tests has harnesses; the
    # others select none, say so, and `Tests` checks the lists add up.
    [ $# -eq 0 ] || usage
    cargo nextest run "${SELECTION[@]}" "${TARGETS[@]}" --profile ci-harness --no-tests=warn -E "$HARNESS_FILTER"
    ;;
  run-oracle)
    [ $# -eq 0 ] || usage
    owner=$(python3 scripts/ci/plan-test-shards.py owner differential_oracle)
    if [ "$owner" != "$shard" ]; then
      echo "differential_oracle is built and run by shard $owner, not shard $shard"
      exit 0
    fi
    : "${FERROSA_POSTGRES_IMAGE:?the oracle needs FERROSA_POSTGRES_IMAGE}"
    scripts/pull-images.sh "$FERROSA_POSTGRES_IMAGE"
    FERROSA_TEST_CONTAINERS=1 FERROSA_CONTAINER_RUNTIME=docker \
      cargo nextest run "${SELECTION[@]}" "${TARGETS[@]}" --profile ci-oracle -E "$ORACLE_FILTER"
    ;;
  export-bins)
    # The binaries come from this shard's own list, so they are the ones it
    # built and ran. Each goes with the directory cargo would run it in.
    [ $# -ge 3 ] || usage
    listing=$1
    out=$2
    shift 2
    mkdir -p "$out"
    python3 - "$listing" "$out" "$@" <<'PY'
import json, shutil, sys
from pathlib import Path
listing, out, wanted = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3:]
suites = json.loads(listing.read_text())["rust-suites"]
for binary_id in wanted:
    suite = suites.get(binary_id)
    if suite is None:
        print(f"{binary_id}: built by another shard")
        continue
    name = binary_id.split("::", 1)[1]
    shutil.copy2(suite["binary-path"], out / name)
    (out / f"{name}.cwd").write_text(suite["cwd"] + "\n")
    print(f"{binary_id}: exported from {suite['binary-path']}")
PY
    ;;
  report)
    # The profiles every run above wrote, merged into one lcov for this shard.
    [ $# -eq 1 ] || usage
    mkdir -p "$(dirname "$1")"
    cargo llvm-cov report --lcov --output-path "$1"
    ;;
  *)
    usage
    ;;
esac

#!/usr/bin/env bash
# The PR test suite in one place: what CI compiles, and which of those tests
# each PR runs. ci.yml's `Tests (shard N/3)` jobs call it:
#
#   list-main <out.json>     shard 1: the whole selection, unpartitioned
#   run-main <N>             run shard N of 3 of that selection
#   list-harness <out.json>  shard 1: the real-process harnesses
#   run-harness              shard 1: run them, alone on the machine
#   report <N> <out>         shard N's line coverage, lcov to <out>
#
# Every command builds and runs INSTRUMENTED (cargo llvm-cov show-env), so the
# tests run once and the same run measures coverage: no second, instrumented
# copy of the shards compiles the selection again and reruns every test. The
# `Coverage` job merges the three lcov files and applies the floor
# (scripts/ci/coverage-gate.py). The harnesses run instrumented too, so the
# node processes they start add their coverage.
#
# Each shard compiles the selection itself (the dependency cache makes that
# mostly a link) and runs its third. Building once and shipping a nextest
# archive was measured and rejected: the archive of this selection is 14.8 GB
# zstd (85 GB unpacked, 339 statically linked binaries), 9.2 GB with
# dependency debuginfo off, and took 3m18s to write on 16 cores; moving it to
# three runners cost more than the compile it saved (specs/ci-speed, D11).
#
# The shards' JUnit reports and shard 1's lists go to the `Tests` job, where
# scripts/ci/check-test-shards.py fails unless the shards ran exactly the
# unpartitioned selection, each test once.
#
# Contract tests that read this file: tests/ci/test_ci_build_once.py,
# tests/ci/test_ignored_test_partition.py, tests/ci/test_cluster_data_loss_workflow.py,
# tests/ci/test_pr_test_shards.py, tests/ci/test_pre_push_prerequisites.py, and
# scripts/ci/guard-all-features-lane-live-infra.py.
set -euo pipefail

SHARDS=3

# What CI compiles. Every --all-features --workspace test lane uses this set.
SELECTION=(--all-features --workspace --lib --tests --exclude ferrosa-jepsen --exclude ferrosa-loadgen)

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
MAIN_FILTER='not binary(accord_apply_decode_residency) and not binary(commit_guarantee_replica_process) and not binary(data_center_process) and not binary(data_dir_lock_process) and not binary(drop_table_replica_process) and not binary(formation_late_node_first_ddl_process) and not binary(jsonb_first_class_cluster_process) and not binary(pg_advisory_cluster_process) and not binary(pg_public_keyspace_rf_process) and not binary(pg_select_cluster_read_process) and not binary(pg_txn_value_process) and not binary(raft_repair_process) and not binary(role_replay_failure_process) and not binary(sentry_dsn_startup_process)'
SKIPS=(
  --skip ::slow::
  --skip accord::perf
  --skip conflict_index_residency_projection_absolute
  --skip apply_writeset_peak_stays_within_the_input_size
  --skip apply_writeset_borrowed_does_not_hold_the_decoded_batch_resident
  --skip a_materialized_decoded_batch_trips_the_residency_guard
  --skip a_retained_input_payload_trips_the_residency_guard
  --skip batch_atomicity
  --skip pause_resume
  --skip recovery_coordinator
  --skip cassandra_reads_compacted
  --skip compaction_end_to_end_pipeline
  --skip dep_wait_ordering
  --skip lwt_batch_atomicity_all
  --skip clock_skew_large_preaccept
  --skip binary_
  --skip concurrent_write
  --skip many_flushes
  --skip flush_2000
  --skip single_writer
  --skip write_flush_compact
  --skip reads_never_panic_on_arbitrary_content
  --skip corrupt_sstable_bytes_never_panic_never_oom
  --skip peak_resident_readers_within_cap
  --skip streaming_equals_single_pass
  --skip bounded_fetch_reassembles_to_single_pass
  --skip read_merge_is_lww_no_data_loss
  --skip digest_walk_is_deterministic
  --skip differential_oracle
  --skip fly_multi_node_streaming_scan
  --skip replicated_jsonb_index_builds_on_every_node
  --skip strict_pair_live_s3_ack_replays_exact_mutation
  --skip real_typed_edges_paged_scan_delivers_every_distinct_row
  --skip count_range_metadata_merger_dedups_real_typed_edges_sstables
  --skip promote_dir_fsync_lazyfs_crash_loses_neither_copy
  --skip first_ddl_after_formation_with_a_late_node_succeeds_and_is_visible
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
# filterset selects these binaries and nothing else.
HARNESS_FILTER='package(ferrosa) and (binary(commit_guarantee_replica_process) or binary(data_center_process) or binary(data_dir_lock_process) or binary(drop_table_replica_process) or binary(formation_late_node_first_ddl_process) or binary(jsonb_first_class_cluster_process) or binary(pg_advisory_cluster_process) or binary(pg_public_keyspace_rf_process) or binary(pg_select_cluster_read_process) or binary(pg_txn_value_process) or binary(raft_repair_process) or binary(role_replay_failure_process) or binary(sentry_dsn_startup_process))'

usage() {
  sed -n '2,17p' "$0" >&2
  exit 2
}

[ $# -ge 1 ] || usage
command=$1
shift
# One instrumented build for every command below: show-env exports the
# instrumentation RUSTFLAGS and LLVM_PROFILE_FILE, and leaves the target dir
# where the nextest JUnit paths expect it.
eval "$(cargo llvm-cov show-env --export-prefix)"
case "$command" in
  list-main)
    [ $# -eq 1 ] || usage
    cargo nextest list "${SELECTION[@]}" --message-format json -E "$MAIN_FILTER" -- "${SKIPS[@]}" > "$1"
    ;;
  run-main)
    [ $# -eq 1 ] && [ "$1" -ge 1 ] && [ "$1" -le "$SHARDS" ] || usage
    cargo nextest run "${SELECTION[@]}" --profile ci --partition "hash:$1/$SHARDS" -E "$MAIN_FILTER" -- "${SKIPS[@]}"
    ;;
  list-harness)
    [ $# -eq 1 ] || usage
    cargo nextest list "${SELECTION[@]}" --message-format json -E "$HARNESS_FILTER" > "$1"
    ;;
  run-harness)
    [ $# -eq 0 ] || usage
    cargo nextest run "${SELECTION[@]}" --profile ci-harness -E "$HARNESS_FILTER"
    ;;
  report)
    # The profiles every run above wrote, merged into one lcov for this shard.
    [ $# -eq 2 ] && [ "$1" -ge 1 ] && [ "$1" -le "$SHARDS" ] || usage
    mkdir -p "$(dirname "$2")"
    cargo llvm-cov report --lcov --output-path "$2"
    ;;
  *)
    usage
    ;;
esac

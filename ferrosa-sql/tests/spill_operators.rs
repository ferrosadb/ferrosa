// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Blocking-operator spill invariants (forge t_50d99192).
//!
//! `sort`, `hash_aggregate`, `hash_join` and DISTINCT dedup are *blocking*
//! operators: none of them can emit its first output row before it has consumed
//! its whole input, so pipelining is unavailable and they used to buffer the
//! entire input (and, for the join, the entire `left x right` output) in memory.
//!
//! The owner decision on t_50d99192 is that these SPILL rather than cap: a bound
//! on a RESULT turns a legitimate query into a failure. The invariant every test
//! here asserts is therefore the same one, per operator:
//!
//! > Given an input larger than the in-memory threshold, the operator returns
//! > EVERY row via spill — it never truncates, never refuses, and its peak
//! > resident row count stays far below the row count it processed.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use std::sync::Arc;

use ferrosa_sql::exec::{
    dedup, hash_aggregate, hash_join, sort, AggFunc, AggSpec, SortDir, SortKey, TryRowStream,
};
use ferrosa_sql::spill::{DirReserver, SpillCtx};
use ferrosa_sql::types::{Row, Value};

/// The resident-bytes budget these tests give an operator: small enough that
/// every one of them spills many runs and cascade-merges them, large enough that
/// a run holds a handful of rows rather than exactly one.
const TINY_THRESHOLD: u64 = 256;

/// A context whose threshold forces the spill+merge path rather than the
/// in-memory fast path. Every spilling test builds its context through here,
/// which is also where the process descriptor budget is established.
fn spilling_ctx(root: &std::path::Path) -> SpillCtx {
    raise_fd_limit();
    SpillCtx::new(Arc::new(DirReserver::new(root)), TINY_THRESHOLD)
}

fn row(vals: Vec<Value>) -> Row {
    Row::new(vals)
}

fn stream(rows: Vec<Row>) -> TryRowStream<'static> {
    Box::new(rows.into_iter().map(Ok))
}

fn drain(s: TryRowStream<'_>) -> Vec<Row> {
    s.collect::<Result<Vec<Row>, _>>().expect("no spill error")
}

/// Enough rows that the tiny threshold forces many runs and a cascade merge.
const BIG: i64 = 4_000;

/// Establish the open-file-descriptor budget these tests actually need.
///
/// Every test here forces thousands of spilled runs, and a sort's cascade merge
/// holds up to `MERGE_FANIN` (64) run files open at once while it merges them.
/// libtest runs all of a binary's tests as threads in ONE process, so the merge
/// readers of every concurrently spilling test add up: a dozen 64-reader merges
/// need on the order of 800 descriptors. A host whose soft `RLIMIT_NOFILE` is
/// the macOS default of 256 then fails a *correct* merge with `EMFILE` ("Too
/// many open files"), which is a property of the shell's descriptor default,
/// not of the spill code under test. Raise the soft limit to the hard limit
/// once so the suite measures spill behaviour rather than the host's fd
/// default. CI runs the suite under nextest (one process per test), so it never
/// shares the budget; this keeps the plain `cargo test` gate honest on a dev box.
fn raise_fd_limit() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // SAFETY: `getrlimit`/`setrlimit` are standard POSIX calls. `lim` is a
        // fully-owned, zero-initialized `rlimit` that `getrlimit` fills before
        // its fields can be read, and the read is guarded by the return code.
        unsafe {
            let mut lim: libc::rlimit = std::mem::zeroed();
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 {
                let hard = lim.rlim_max;
                if hard > lim.rlim_cur {
                    lim.rlim_cur = hard;
                    let _ = libc::setrlimit(libc::RLIMIT_NOFILE, &lim);
                }
            }
        }
    });
}

#[test]
fn sort_returns_every_row_when_forced_to_spill() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());

    // Descending input, ascending sort: nothing is already in order.
    let rows: Vec<Row> = (0..BIG).rev().map(|i| row(vec![Value::Int(i)])).collect();
    let sorted = drain(
        sort(
            stream(rows),
            &[SortKey {
                col: 0,
                dir: SortDir::Asc,
            }],
            &ctx,
        )
        .unwrap(),
    );

    assert_eq!(sorted.len() as i64, BIG, "sort must not drop or truncate");
    let got: Vec<i64> = sorted
        .iter()
        .map(|r| match r.get(0) {
            Value::Int(n) => *n,
            v => panic!("unexpected {v:?}"),
        })
        .collect();
    assert_eq!(got, (0..BIG).collect::<Vec<_>>());
    assert!(
        ctx.stats().spilled(),
        "the tiny threshold must force the spill path"
    );
    assert!(
        ctx.stats().max_resident_rows() < BIG as usize / 10,
        "peak resident rows {} must stay an order of magnitude below the {BIG} rows sorted",
        ctx.stats().max_resident_rows()
    );
}

/// Negative control (T-029, SQL-T029): the budget assertions above only mean
/// something if they FAIL when spilling is off. With an unreachable threshold the
/// sort holds the whole input, so `spilled()` is false and the peak equals the
/// row count. If this ever stops holding, the spill tests have gone vacuous.
#[test]
fn control_unbounded_threshold_keeps_everything_resident_and_never_spills() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = SpillCtx::new(Arc::new(DirReserver::new(dir.path())), u64::MAX);
    let rows: Vec<Row> = (0..BIG).rev().map(|i| row(vec![Value::Int(i)])).collect();
    let keys = [SortKey {
        col: 0,
        dir: SortDir::Asc,
    }];
    let sorted = drain(sort(stream(rows), &keys, &ctx).unwrap());

    assert_eq!(sorted.len() as i64, BIG);
    assert!(!ctx.stats().spilled(), "no spill expected under u64::MAX");
    assert!(
        ctx.stats().max_resident_rows() >= BIG as usize,
        "control must exceed the budget the spill tests enforce, got {}",
        ctx.stats().max_resident_rows()
    );
}

#[test]
fn sort_is_stable_across_spilled_runs() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());

    // Every row shares one sort key, so the output order is entirely decided by
    // stability — a k-way merge that broke ties arbitrarily would scramble it.
    let rows: Vec<Row> = (0..BIG)
        .map(|i| row(vec![Value::Int(0), Value::Int(i)]))
        .collect();
    let sorted = drain(
        sort(
            stream(rows),
            &[SortKey {
                col: 0,
                dir: SortDir::Asc,
            }],
            &ctx,
        )
        .unwrap(),
    );
    let tiebreak: Vec<i64> = sorted
        .iter()
        .map(|r| match r.get(1) {
            Value::Int(n) => *n,
            v => panic!("unexpected {v:?}"),
        })
        .collect();
    assert_eq!(tiebreak, (0..BIG).collect::<Vec<_>>());
}

#[test]
fn hash_aggregate_returns_every_group_when_forced_to_spill() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());

    // BIG distinct groups, two rows each: the group table alone was proportional
    // to the input.
    let mut rows = Vec::new();
    for i in 0..BIG {
        rows.push(row(vec![Value::Int(i), Value::Int(1)]));
        rows.push(row(vec![Value::Int(i), Value::Int(2)]));
    }
    let out = drain(
        hash_aggregate(
            stream(rows),
            &[0],
            &[
                AggSpec::new(AggFunc::Count, None),
                AggSpec::typed(AggFunc::Sum, Some(1), ferrosa_sql::ColumnType::Int),
            ],
            &ctx,
        )
        .unwrap(),
    );

    assert_eq!(out.len() as i64, BIG, "every group must be returned");
    // First-seen group order is preserved, and each group aggregates both rows.
    for (i, r) in out.iter().enumerate() {
        assert_eq!(r.get(0), &Value::Int(i as i64));
        assert_eq!(r.get(1), &Value::Int(2));
        assert_eq!(r.get(2), &Value::Int(3));
    }
    assert!(
        ctx.stats().spilled(),
        "the tiny threshold must force the spill path"
    );
    assert!(
        ctx.stats().max_resident_rows() < BIG as usize / 10,
        "peak resident rows {} must stay an order of magnitude below the {BIG} groups",
        ctx.stats().max_resident_rows()
    );
}

#[test]
fn hash_aggregate_keeps_distinct_group_keys_of_different_types_apart() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());

    // The group table keyed on structural equality, where Int(1) and Text("1")
    // are different keys. A sort-based aggregate that ordered groups with the
    // SQL comparator (which calls mixed types UNKNOWN, i.e. Equal) would merge
    // them, so grouping must use a type-aware total order.
    let rows = vec![
        row(vec![Value::Int(1)]),
        row(vec![Value::Text("1".into())]),
        row(vec![Value::Null]),
        row(vec![Value::Int(1)]),
    ];
    let out = drain(
        hash_aggregate(
            stream(rows),
            &[0],
            &[AggSpec::new(AggFunc::Count, None)],
            &ctx,
        )
        .unwrap(),
    );

    assert_eq!(
        out.len(),
        3,
        "Int(1), Text(\"1\") and NULL are three groups"
    );
    assert_eq!(out[0].0, vec![Value::Int(1), Value::Int(2)]);
    assert_eq!(out[1].0, vec![Value::Text("1".into()), Value::Int(1)]);
    assert_eq!(out[2].0, vec![Value::Null, Value::Int(1)]);
}

#[test]
fn hash_join_under_key_skew_returns_every_pair_when_forced_to_spill() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());

    // The worst site: one join key on both sides, so the output is the full
    // N x N cross product. The old operator built the entire right stream into a
    // HashMap AND accumulated every output row.
    const N: i64 = 120;
    let left: Vec<Row> = (0..N)
        .map(|i| row(vec![Value::Int(7), Value::Int(i)]))
        .collect();
    let right: Vec<Row> = (0..N)
        .map(|i| row(vec![Value::Int(7), Value::Int(i)]))
        .collect();

    let out = drain(hash_join(stream(left), stream(right), 0, 0, &ctx).unwrap());

    assert_eq!(
        out.len() as i64,
        N * N,
        "every left x right pair must be emitted"
    );
    // Output order matches the in-memory operator: left input order, then right.
    assert_eq!(out[0].0[1], Value::Int(0));
    assert_eq!(out[0].0[3], Value::Int(0));
    assert_eq!(out[1].0[3], Value::Int(1));
    assert_eq!(out[N as usize].0[1], Value::Int(1));
    assert!(
        ctx.stats().spilled(),
        "the tiny threshold must force the spill path"
    );
    assert!(
        ctx.stats().max_resident_rows() < N as usize,
        "peak resident rows {} must stay below even ONE side ({N} rows), let alone \
         the {} emitted pairs",
        ctx.stats().max_resident_rows(),
        N * N
    );
}

#[test]
fn hash_join_null_keys_never_match_under_spill() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());
    let left = vec![row(vec![Value::Null]), row(vec![Value::Int(1)])];
    let right = vec![row(vec![Value::Null]), row(vec![Value::Int(1)])];
    let out = drain(hash_join(stream(left), stream(right), 0, 0, &ctx).unwrap());
    assert_eq!(out.len(), 1, "only the non-NULL key pairs");
}

#[test]
fn dedup_returns_every_distinct_row_when_forced_to_spill() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());

    // Each value appears three times; first-occurrence order must survive.
    let mut rows = Vec::new();
    for _ in 0..3 {
        for i in 0..BIG {
            rows.push(row(vec![Value::Int(i)]));
        }
    }
    let out = drain(dedup(stream(rows), &ctx).unwrap());

    assert_eq!(out.len() as i64, BIG, "every distinct row must be returned");
    let got: Vec<i64> = out
        .iter()
        .map(|r| match r.get(0) {
            Value::Int(n) => *n,
            v => panic!("unexpected {v:?}"),
        })
        .collect();
    assert_eq!(
        got,
        (0..BIG).collect::<Vec<_>>(),
        "DISTINCT keeps first-occurrence order"
    );
    assert!(
        ctx.stats().spilled(),
        "the tiny threshold must force the spill path"
    );
    assert!(
        ctx.stats().max_resident_rows() < BIG as usize / 10,
        "peak resident rows {} must stay an order of magnitude below the {BIG} distinct rows",
        ctx.stats().max_resident_rows()
    );
}

#[test]
fn spilled_temp_state_is_removed_when_a_stream_is_dropped_mid_iteration() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());
    let rows: Vec<Row> = (0..BIG).rev().map(|i| row(vec![Value::Int(i)])).collect();

    let mut stream = sort(
        stream(rows),
        &[SortKey {
            col: 0,
            dir: SortDir::Asc,
        }],
        &ctx,
    )
    .unwrap();

    // Pull one row, then abandon the query the way a cancelled session does.
    assert!(stream.next().is_some());
    let reserved = ctx.stats().reserved_paths();
    assert_eq!(reserved.len(), 1);
    assert!(
        reserved[0].exists(),
        "runs live while the stream can be read"
    );

    drop(stream);
    assert!(
        !reserved[0].exists(),
        "dropping a spilling stream must remove its temp-sort directory"
    );
}

#[test]
fn a_spill_io_failure_fails_loud_rather_than_truncating() {
    // A reserver pointed at a path that cannot hold a directory: the operator
    // must surface the error, never quietly return a short result.
    let file = tempfile::NamedTempFile::new().unwrap();
    let ctx = SpillCtx::new(Arc::new(DirReserver::new(file.path())), TINY_THRESHOLD);
    let rows: Vec<Row> = (0..8).map(|i| row(vec![Value::Int(i)])).collect();

    let err = sort(
        stream(rows),
        &[SortKey {
            col: 0,
            dir: SortDir::Asc,
        }],
        &ctx,
    )
    .err()
    .expect("reserving a temp dir under a regular file must fail loud");
    assert!(
        format!("{err}").contains("spill"),
        "error must name the spill path: {err}"
    );
}

/// A spill that fails AFTER runs were written (the disk filled, the temp dir
/// vanished) must fail the whole operator — never hand back the rows that
/// happened to reach earlier runs as if they were the result — and the
/// reservation must still be removed.
#[test]
fn a_spill_write_failure_mid_sort_fails_loud_and_cleans_up() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());
    let probe = ctx.clone();
    // Halfway through the input, take the reserved directory away, so the
    // next run file cannot be created.
    let rows = (0..BIG).rev().enumerate().map(move |(i, v)| {
        if i == BIG as usize / 2 {
            for path in probe.stats().reserved_paths() {
                std::fs::remove_dir_all(&path).expect("remove the reserved dir");
            }
        }
        Ok(row(vec![Value::Int(v)]))
    });

    let outcome = sort(
        Box::new(rows),
        &[SortKey {
            col: 0,
            dir: SortDir::Asc,
        }],
        &ctx,
    )
    .and_then(|stream| stream.collect::<Result<Vec<Row>, _>>());
    match outcome {
        Err(err) => assert!(
            format!("{err}").contains("spill") || format!("{err}").contains("sort"),
            "error must name the spill path: {err}"
        ),
        Ok(rows) => panic!(
            "a failed spill returned {} of {BIG} rows as a complete result",
            rows.len()
        ),
    }
    for path in ctx.stats().reserved_paths() {
        assert!(
            !path.exists(),
            "{} survived the failed sort",
            path.display()
        );
    }
}

/// The same failure with the earlier runs still readable: the directory turns
/// read-only, so only the NEXT run cannot be written. A sorter that swallowed
/// that error would merge the earlier runs and return a short, sorted,
/// plausible-looking result.
#[cfg(unix)]
#[test]
fn a_run_that_cannot_be_written_fails_the_sort_even_when_earlier_runs_are_readable() {
    use std::os::unix::fs::PermissionsExt;
    // Few enough rows that the runs stay under the merge fan-in: a cascade
    // merge would itself write to the directory and fail for another reason.
    const N: i64 = 100;
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());
    let probe = ctx.clone();
    let rows = (0..N).rev().enumerate().map(move |(i, v)| {
        if i == N as usize / 2 {
            for path in probe.stats().reserved_paths() {
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o500))
                    .expect("make the reserved dir read-only");
            }
        }
        Ok(row(vec![Value::Int(v)]))
    });

    let outcome = sort(
        Box::new(rows),
        &[SortKey {
            col: 0,
            dir: SortDir::Asc,
        }],
        &ctx,
    )
    .and_then(|stream| stream.collect::<Result<Vec<Row>, _>>());
    // Hand the directory back so the TempDir can be removed.
    for path in ctx.stats().reserved_paths() {
        if path.exists() {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
                .expect("restore the reserved dir");
        }
    }
    if let Ok(rows) = outcome {
        panic!(
            "an unwritable run returned {} of {N} rows as a complete result",
            rows.len()
        );
    }
}

/// The operators are wired into the query path, not just callable in isolation:
/// a whole `SELECT ... JOIN ... GROUP BY ... ORDER BY` runs through the spilling
/// operators and still returns every row it should.
#[test]
fn a_whole_query_spills_and_still_returns_every_row() {
    use ferrosa_sql::{
        execute_with, parse, Column, ColumnType, InMemoryTable, MapCatalog, RelSchema,
    };

    const N: i64 = 400;
    let users = InMemoryTable::new(
        RelSchema::new(vec![
            Column::new("id", ColumnType::Int),
            Column::new("name", ColumnType::Text),
        ]),
        (0..N)
            .map(|i| row(vec![Value::Int(i), Value::Text(format!("user{i}").into())]))
            .collect(),
    );
    // Two orders per user, so the join output is 2N rows and every group has two.
    let orders = InMemoryTable::new(
        RelSchema::new(vec![
            Column::new("oid", ColumnType::Int),
            Column::new("uid", ColumnType::Int),
        ]),
        (0..2 * N)
            .map(|i| row(vec![Value::Int(i), Value::Int(i % N)]))
            .collect(),
    );
    let catalog = MapCatalog::new()
        .with_table("public", "users", std::sync::Arc::new(users))
        .with_table("public", "orders", std::sync::Arc::new(orders));

    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());
    let stmt = parse(
        "SELECT u.id, COUNT(*) FROM users u JOIN orders o ON u.id = o.uid \
         GROUP BY u.id ORDER BY u.id",
    )
    .expect("parses");
    let result = execute_with(&stmt, &catalog, "public", &[], &ctx).expect("executes");

    assert_eq!(
        result.rows.len() as i64,
        N,
        "one group per user, none dropped"
    );
    for (i, r) in result.rows.iter().enumerate() {
        assert_eq!(r.get(0), &Value::Int(i as i64));
        assert_eq!(r.get(1), &Value::Int(2));
    }
    assert!(
        ctx.stats().spilled(),
        "the query must have taken the spill path"
    );
    assert!(
        ctx.stats().max_resident_rows() < N as usize,
        "peak resident rows {} must stay below the {N} groups",
        ctx.stats().max_resident_rows()
    );
}

/// One float column whose spilled values include NaN, both infinities and both
/// zeros (t_ea719739). Runs were JSON, which writes a non-finite float as
/// `null` and then cannot read it back as a float.
fn special_floats_catalog(copies: usize) -> ferrosa_sql::MapCatalog {
    use ferrosa_sql::{Column, ColumnType, InMemoryTable, MapCatalog, RelSchema};
    let specials = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.0, 0.0, 1.5];
    let rows = (0..copies)
        .flat_map(|_| specials.iter().map(|x| row(vec![Value::float(*x)])))
        .chain(std::iter::once(row(vec![Value::Null])))
        .collect();
    let table = InMemoryTable::new(
        RelSchema::new(vec![Column::new("x", ColumnType::Float)]),
        rows,
    );
    MapCatalog::new().with_table("public", "t", Arc::new(table))
}

fn spilled_query(catalog: &ferrosa_sql::MapCatalog, sql: &str) -> Vec<Value> {
    let dir = tempfile::tempdir().unwrap();
    let ctx = spilling_ctx(dir.path());
    let stmt = ferrosa_sql::parse(sql).expect("parses");
    let result = ferrosa_sql::execute_with(&stmt, catalog, "public", &[], &ctx).expect("executes");
    assert!(ctx.stats().spilled(), "{sql} must take the spill path");
    result.rows.iter().map(|r| r.get(0).clone()).collect()
}

/// The float a value holds, by bit pattern (so NaN == NaN and -0.0 != 0.0).
fn float_bits(v: &Value) -> Option<u64> {
    match v {
        Value::Float(x) => Some(x.0.to_bits()),
        Value::Null => None,
        other => panic!("expected a float, got {other:?}"),
    }
}

/// PostgreSQL orders -Infinity, the zeros, 1.5, Infinity, NaN, then NULL.
#[test]
fn a_spilled_order_by_reads_back_nan_infinities_and_negative_zero() {
    const COPIES: usize = 200;
    let got = spilled_query(
        &special_floats_catalog(COPIES),
        "SELECT x FROM t ORDER BY x",
    );
    let bits: Vec<Option<u64>> = got.iter().map(float_bits).collect();
    let mut expected = vec![Some(f64::NEG_INFINITY.to_bits()); COPIES];
    // -0.0 and 0.0 tie, and the sort is stable, so each zero keeps its own sign.
    expected.extend((0..COPIES).flat_map(|_| [Some((-0.0f64).to_bits()), Some(0f64.to_bits())]));
    expected.extend(vec![Some(1.5f64.to_bits()); COPIES]);
    expected.extend(vec![Some(f64::INFINITY.to_bits()); COPIES]);
    expected.extend(vec![Some(f64::NAN.to_bits()); COPIES]);
    expected.push(None);
    assert_eq!(bits, expected);
}

/// PostgreSQL's DISTINCT keeps one NaN and one zero (-0 = 0).
#[test]
fn a_spilled_distinct_reads_back_nan_and_infinities() {
    let got = spilled_query(
        &special_floats_catalog(200),
        "SELECT DISTINCT x FROM t ORDER BY x",
    );
    let shown: Vec<String> = got
        .iter()
        .map(|v| match v {
            Value::Float(x) if x.0 == 0.0 => "0".to_string(),
            Value::Float(x) => x.0.to_string(),
            Value::Null => "NULL".to_string(),
            other => panic!("expected a float, got {other:?}"),
        })
        .collect();
    assert_eq!(shown, ["-inf", "0", "1.5", "inf", "NaN", "NULL"]);
}

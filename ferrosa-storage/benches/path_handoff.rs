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

//! Cost of handing a point read or write to a blocking thread.
//!
//! The coordinator runs every local read and write through
//! `TaskPool::spawn_blocking`. This bench runs the same `TableStore` call two
//! ways on one four-worker runtime: inline on the worker that asked, and
//! through the named blocking pool. The store call is identical, so the
//! difference is the hand-off: one wake-up to start the job and one to resume
//! the caller.
//!
//! `seq` runs one request at a time (latency of a hand-off). `conc64` keeps 64
//! requests in flight (throughput when every worker is busy, the saturated
//! case). Reads hit either the active memtable or one flushed SSTable.
//!
//! `PATH_HANDOFF_CPU=1` prints CPU per operation instead of running
//! criterion, followed by the overwrite-depth table: CPU per point read of a
//! key present in 1, 4, 8 and 16 SSTables with the point-read early exit off
//! and on (`specs/point-read-early-exit.md`). `PATH_HANDOFF_OVERWRITE_DEPTH=1`
//! prints only that table.
//!
//! Not measured here: CQL decode, replication, commit log, real files.
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::task_pool::{configure_blocking_capacity, TaskPool};
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::{
    types::{DeletionTime, LivenessInfo, Row},
    writer::WriteOptions,
};
use ferrosa_storage::{flush::InMemoryFlushTarget, store::TableStore};
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

const POOL: &str = "bench-path-handoff";
const KEYS: usize = 10_000;
const VALUE_BYTES: usize = 150;
const WORKERS: usize = 4;
const IN_FLIGHT: usize = 64;

type Store = Arc<TableStore<InMemoryFlushTarget>>;

fn schema(table: &str) -> TableSchema {
    TableSchema {
        keyspace: "bench".into(),
        table: table.into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "value".into(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        }],
        extensions: Default::default(),
    }
}

fn key(i: usize) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(format!("key-{i:08}").into_bytes()))
}

fn row(ts: i64) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(vec![b'v'; VALUE_BYTES], ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    })
}

fn populated(table: &str, flush: bool) -> (Store, Arc<Vec<DecoratedKey>>) {
    let store = Arc::new(TableStore::new(
        schema(table),
        InMemoryFlushTarget::new(),
        WriteOptions::default(),
    ));
    let keys: Vec<DecoratedKey> = (0..KEYS).map(key).collect();
    for k in &keys {
        store.write(k, row(100)).unwrap();
    }
    if flush {
        store.flush().unwrap();
        // A flush is split by token range across cores, so one flush yields
        // several SSTables; the count is printed because it sets how many
        // readers a point read may consult.
        assert!(store.sstable_count() >= 1, "flush produced no SSTable");
        assert_eq!(store.memtable_size(), 0, "flush left rows in the memtable");
        eprintln!(
            "{table}: one flush produced {} SSTables",
            store.sstable_count()
        );
    }
    let found = store.read_limited_rows(&keys[7], 1).unwrap().unwrap();
    assert_eq!(found.rows.len(), 1, "populated row must be readable");
    (store, Arc::new(keys))
}

#[derive(Clone, Copy)]
enum Op {
    Read,
    Write,
}

fn run_op(store: &Store, keys: &[DecoratedKey], op: Op, i: usize) {
    let k = &keys[i % keys.len()];
    match op {
        Op::Read => {
            let got = store.read_limited_rows(black_box(k), 1).unwrap();
            assert!(got.is_some(), "point read lost a populated row");
            black_box(got);
        }
        Op::Write => store.write(black_box(k), row(200 + i as i64)).unwrap(),
    }
}

/// Run `total` operations split over `tasks` concurrent tasks and return the
/// elapsed wall time. `handoff` selects the blocking pool over inline.
fn drive(
    rt: &tokio::runtime::Runtime,
    store: &Store,
    keys: &Arc<Vec<DecoratedKey>>,
    op: Op,
    handoff: bool,
    tasks: usize,
    total: u64,
) -> Duration {
    assert!(tasks > 0 && total > 0, "empty drive");
    let per_task = (total as usize).div_ceil(tasks);
    let started = Instant::now();
    rt.block_on(async {
        let mut joins = Vec::with_capacity(tasks);
        for t in 0..tasks {
            let (store, keys) = (store.clone(), keys.clone());
            joins.push(tokio::spawn(async move {
                for n in 0..per_task {
                    let i = t * 7919 + n;
                    if handoff {
                        let (store, keys) = (store.clone(), keys.clone());
                        TaskPool::current(POOL)
                            .spawn_blocking(move || run_op(&store, &keys, op, i))
                            .await
                            .await
                            .expect("blocking job panicked");
                    } else {
                        run_op(&store, &keys, op, i);
                        // Yield as an inline request would between frames, so
                        // one task cannot monopolise a worker for the batch.
                        tokio::task::yield_now().await;
                    }
                }
            }));
        }
        for j in joins {
            j.await.expect("bench task panicked");
        }
    });
    // Report the time for exactly `total`, not the rounded-up count.
    started
        .elapsed()
        .mul_f64(total as f64 / (per_task * tasks) as f64)
}

/// Process CPU (user, system) in seconds and context switches (voluntary,
/// involuntary) so far.
fn usage() -> (f64, f64, i64, i64) {
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `u` is a valid, writable rusage for the duration of the call.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    assert_eq!(rc, 0, "getrusage failed");
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    (secs(u.ru_utime), secs(u.ru_stime), u.ru_nvcsw, u.ru_nivcsw)
}

/// CPU time per operation with 64 requests in flight. Wall time on a shared
/// machine swings with other load; CPU charged to this process does not, and
/// CPU per operation is what limits a CPU-bound server. Three rounds per case,
/// one JSON line each, so the spread is visible.
fn cpu_ledger(
    rt: &tokio::runtime::Runtime,
    cases: &[(&str, &Store, &Arc<Vec<DecoratedKey>>, Op); 3],
) {
    const OPS: u64 = 400_000;
    const ROUNDS: usize = 3;
    for (name, store, keys, op) in cases {
        for (mode, handoff) in [("inline", false), ("spawn_blocking", true)] {
            drive(rt, store, keys, *op, handoff, IN_FLIGHT, OPS / 4);
            for round in 0..ROUNDS {
                let (u0, s0, v0, i0) = usage();
                let wall = drive(rt, store, keys, *op, handoff, IN_FLIGHT, OPS);
                let (u1, s1, v1, i1) = usage();
                let per = |x: f64| x * 1e6 / OPS as f64;
                println!(
                    concat!(
                        "{{\"case\":\"{}\",\"mode\":\"{}\",\"round\":{},\"ops\":{},",
                        "\"cpu_user_us_per_op\":{:.3},\"cpu_sys_us_per_op\":{:.3},",
                        "\"cpu_us_per_op\":{:.3},\"wall_us_per_op\":{:.3},",
                        "\"voluntary_switches_per_op\":{:.3},\"involuntary_switches_per_op\":{:.3}}}"
                    ),
                    name,
                    mode,
                    round,
                    OPS,
                    per(u1 - u0),
                    per(s1 - s0),
                    per((u1 - u0) + (s1 - s0)),
                    per(wall.as_secs_f64()),
                    (v1 - v0) as f64 / OPS as f64,
                    (i1 - i0) as f64 / OPS as f64,
                );
            }
        }
    }
}

/// A store where every key was fully overwritten `depth` times, each round
/// flushed, so every key is present in `depth` SSTables (one per flush; a
/// flush is split by token range, and a key falls in one of its SSTables).
fn overwritten(depth: usize) -> (Store, Arc<Vec<DecoratedKey>>) {
    let store = Arc::new(TableStore::new(
        schema("overwritten"),
        InMemoryFlushTarget::new(),
        WriteOptions::default(),
    ));
    let keys: Vec<DecoratedKey> = (0..KEYS).map(key).collect();
    for round in 0..depth {
        for k in &keys {
            store.write(k, row(1_000 + round as i64)).unwrap();
        }
        store.flush().unwrap();
    }
    assert_eq!(store.memtable_size(), 0, "flush left rows in the memtable");
    (store, Arc::new(keys))
}

/// CPU per point read of a key present in 1, 4, 8 and 16 SSTables, with the
/// point-read early exit off (every SSTable holding the key is read and
/// merged: the behaviour before the exit) and on. Inline, 64 in flight. One
/// JSON line per round; `sstables_read_per_op` is the store's own count of
/// SSTable partitions decoded.
fn overwrite_depth_ledger(rt: &tokio::runtime::Runtime) {
    const OPS: u64 = 200_000;
    const ROUNDS: usize = 3;
    for depth in [1usize, 4, 8, 16] {
        let (store, keys) = overwritten(depth);
        for (mode, early_exit) in [("full_merge", false), ("early_exit", true)] {
            store.set_point_read_early_exit(early_exit);
            drive(rt, &store, &keys, Op::Read, false, IN_FLIGHT, OPS / 4);
            for round in 0..ROUNDS {
                let read0 = store.point_read_sstable_partitions_read();
                let (u0, s0, _, _) = usage();
                let wall = drive(rt, &store, &keys, Op::Read, false, IN_FLIGHT, OPS);
                let (u1, s1, _, _) = usage();
                let read1 = store.point_read_sstable_partitions_read();
                let per = |x: f64| x * 1e6 / OPS as f64;
                println!(
                    concat!(
                        "{{\"case\":\"read_overwritten\",\"sstables_holding_key\":{},",
                        "\"sstables_in_view\":{},\"mode\":\"{}\",\"round\":{},\"ops\":{},",
                        "\"cpu_us_per_op\":{:.3},\"wall_us_per_op\":{:.3},",
                        "\"sstables_read_per_op\":{:.3}}}"
                    ),
                    depth,
                    store.sstable_count(),
                    mode,
                    round,
                    OPS,
                    per((u1 - u0) + (s1 - s0)),
                    per(wall.as_secs_f64()),
                    // `drive` rounds the operation count up to a multiple of
                    // the task count, so this can read slightly above depth.
                    (read1 - read0) as f64 / OPS as f64,
                );
            }
        }
    }
}

fn bench(c: &mut Criterion) {
    configure_blocking_capacity(POOL, NonZeroUsize::new(16).unwrap()).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .max_blocking_threads(16)
        .enable_all()
        .build()
        .unwrap();
    // Only the overwrite-depth table (point-read early exit, before/after).
    if std::env::var_os("PATH_HANDOFF_OVERWRITE_DEPTH").is_some() {
        overwrite_depth_ledger(&rt);
        return;
    }
    let (mem, mem_keys) = populated("memtable_hit", false);
    let (sst, sst_keys) = populated("sstable_hit", true);
    let (wr, wr_keys) = populated("write", false);
    let cases: [(&str, &Store, &Arc<Vec<DecoratedKey>>, Op); 3] = [
        ("read_memtable", &mem, &mem_keys, Op::Read),
        ("read_sstable", &sst, &sst_keys, Op::Read),
        ("write_memtable", &wr, &wr_keys, Op::Write),
    ];
    if std::env::var_os("PATH_HANDOFF_CPU").is_some() {
        cpu_ledger(&rt, &cases);
        overwrite_depth_ledger(&rt);
        return;
    }
    let mut group = c.benchmark_group("path_handoff");
    group.throughput(Throughput::Elements(1));
    for (name, store, keys, op) in cases {
        for (mode, handoff) in [("inline", false), ("spawn_blocking", true)] {
            for (load, tasks) in [("seq", 1usize), ("conc64", IN_FLIGHT)] {
                group.bench_function(format!("{name}/{mode}/{load}"), |b| {
                    b.iter_custom(|iters| drive(&rt, store, keys, op, handoff, tasks, iters))
                });
            }
        }
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(20)
        .warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(3));
    targets = bench
}
criterion_main!(benches);

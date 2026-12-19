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

//! `SkipListMemtable` point-operation cost at 1, 2 and 4 threads.
//!
//! Every shape runs against a memtable already holding `PREFILL` partitions,
//! so the index has the depth a live memtable has:
//!
//! - `new`: every write creates a partition (distinct keys), the shape of a
//!   write workload over a key space much larger than one memtable.
//! - `existing`: every write lands on a partition already in the table, keys
//!   spread over all of it.
//! - `hot`: every write lands on one of `HOT_KEYS` partitions, so writer threads
//!   meet on the same index entries and partition locks.
//! - `get-hit`: point reads of partitions in the table, keys spread over it.
//! - `get-miss`: point reads of keys the table does not hold, the shape of a
//!   read whose data lives in SSTables.
//! - `scan`: each thread walks the whole table once through `range_iter`
//!   (reported per partition visited), the shape flush and range reads take.
//!
//! Printed per shape and thread count: the median over `REPS` runs of wall
//! time per op (all threads together) and CPU time per op (wall time times
//! threads, divided by ops). Rows and keys are built before the clock starts,
//! and the memtable is prefilled outside it.
//!
//! Also printed once: the heap bytes one prefilled partition costs, measured
//! with a byte-counting allocator (`Layout::size` of live allocations), and the
//! bytes the memtable's own accounting charges for it.
//!
//! Run: `cargo bench -p ferrosa-storage --bench memtable_put`.
//! `MEMTABLE_BENCH_REPS` overrides `REPS`; `MEMTABLE_BENCH_SHAPES` takes a
//! comma-separated subset of the shape names; `MEMTABLE_BENCH_POINT_INDEX`
//! (`true`/`false`, default `false`) builds the memtables with the hash point
//! index, so one binary runs both arms interleaved.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Instant;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::memtable::skiplist::SkipListMemtable;
use ferrosa_storage::memtable::Memtable;

const PREFILL: usize = 200_000;
const OPS: usize = 400_000;
const HOT_KEYS: usize = 64;
const DEFAULT_REPS: usize = 7;

struct CountingAlloc;
static ARMED: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicI64 = AtomicI64::new(0);

// SAFETY: every call forwards to `System` with the caller's arguments; the
// counter only reads `layout.size()`.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        }
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if ARMED.load(Ordering::Relaxed) {
            LIVE.fetch_sub(layout.size() as i64, Ordering::Relaxed);
        }
        System.dealloc(ptr, layout);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if ARMED.load(Ordering::Relaxed) {
            LIVE.fetch_add(new_size as i64 - layout.size() as i64, Ordering::Relaxed);
        }
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "bench_ks".to_string(),
        table: "memtable_put".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "val".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        extensions: Default::default(),
    }
}

fn key(i: usize) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(format!("user{i:012}").into_bytes()))
}

fn row(ts: i64) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(b"payload-0123456789".to_vec(), ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    })
}

#[derive(Clone, Copy)]
enum Shape {
    New,
    Existing,
    Hot,
    GetHit,
    GetMiss,
    Scan,
}

const SHAPES: [Shape; 6] = [
    Shape::New,
    Shape::Existing,
    Shape::Hot,
    Shape::GetHit,
    Shape::GetMiss,
    Shape::Scan,
];

impl Shape {
    fn name(self) -> &'static str {
        match self {
            Shape::New => "new",
            Shape::Existing => "existing",
            Shape::Hot => "hot",
            Shape::GetHit => "get-hit",
            Shape::GetMiss => "get-miss",
            Shape::Scan => "scan",
        }
    }

    /// The key index the `op`-th operation targets.
    fn key_index(self, op: usize) -> usize {
        // A fixed odd multiplier spreads consecutive ops over the table.
        let spread = op.wrapping_mul(2_654_435_761);
        match self {
            Shape::New | Shape::GetMiss => PREFILL + op,
            Shape::Existing | Shape::GetHit | Shape::Scan => spread % PREFILL,
            Shape::Hot => spread % HOT_KEYS,
        }
    }

    fn is_write(self) -> bool {
        matches!(self, Shape::New | Shape::Existing | Shape::Hot)
    }
}

fn prefill(schema: &TableSchema) -> SkipListMemtable {
    let mem = if std::env::var("MEMTABLE_BENCH_TRIE").as_deref() == Ok("true") {
        SkipListMemtable::with_partition_trie()
    } else {
        SkipListMemtable::with_point_index(env_point_index())
    };
    for i in 0..PREFILL {
        mem.put(&key(i), row(1), schema).expect("prefill put");
    }
    mem
}

/// Run one thread's share of `shape` against `mem`.
fn drive(shape: Shape, mem: &SkipListMemtable, ops: Vec<DecoratedKey>) {
    match shape {
        Shape::Scan => {
            let seen = mem.range_iter(None, None).count();
            assert_eq!(seen, PREFILL, "the scan visited every partition");
        }
        Shape::GetHit | Shape::GetMiss => {
            let want_hit = matches!(shape, Shape::GetHit);
            for k in ops {
                let found = mem.get(&k).expect("timed get").is_some();
                assert_eq!(found, want_hit, "get-hit finds, get-miss does not");
            }
        }
        _ => unreachable!("writes take the row-carrying path"),
    }
}

/// One timed run; returns wall nanoseconds per op over `threads`.
fn run_once(shape: Shape, threads: usize, schema: &Arc<TableSchema>) -> f64 {
    let mem = Arc::new(prefill(schema));
    let per_thread = OPS / threads;
    let ops_of = |t: usize| -> Vec<usize> { (0..per_thread).map(|j| t * per_thread + j).collect() };
    let barrier = Arc::new(Barrier::new(threads + 1));
    let handles: Vec<_> = (0..threads)
        .map(|t| {
            let mem = Arc::clone(&mem);
            let schema = Arc::clone(schema);
            let barrier = Arc::clone(&barrier);
            let ops = ops_of(t);
            if shape.is_write() {
                let work: Vec<(DecoratedKey, Arc<Row>)> = ops
                    .into_iter()
                    .map(|op| (key(shape.key_index(op)), row(2 + op as i64)))
                    .collect();
                std::thread::spawn(move || {
                    barrier.wait();
                    for (k, r) in work {
                        mem.put(&k, r, &schema).expect("timed put");
                    }
                })
            } else {
                let work: Vec<DecoratedKey> = match shape {
                    Shape::Scan => Vec::new(),
                    _ => ops.into_iter().map(|op| key(shape.key_index(op))).collect(),
                };
                std::thread::spawn(move || {
                    barrier.wait();
                    drive(shape, &mem, work);
                })
            }
        })
        .collect();
    barrier.wait();
    let start = Instant::now();
    for h in handles {
        h.join().expect("bench thread panicked");
    }
    let wall = start.elapsed().as_nanos() as f64;
    let ops = match shape {
        Shape::Scan => (PREFILL * threads) as f64,
        _ => OPS as f64,
    };
    wall / ops
}

fn env_reps() -> usize {
    match std::env::var("MEMTABLE_BENCH_REPS") {
        Ok(v) => v
            .parse()
            .unwrap_or_else(|e| panic!("MEMTABLE_BENCH_REPS={v:?} is not a count: {e}")),
        Err(std::env::VarError::NotPresent) => DEFAULT_REPS,
        Err(e) => panic!("MEMTABLE_BENCH_REPS: {e}"),
    }
}

fn env_point_index() -> bool {
    match std::env::var("MEMTABLE_BENCH_POINT_INDEX") {
        Err(std::env::VarError::NotPresent) => false,
        Err(e) => panic!("MEMTABLE_BENCH_POINT_INDEX: {e}"),
        Ok(v) => match v.as_str() {
            "true" | "1" => true,
            "false" | "0" => false,
            _ => panic!("MEMTABLE_BENCH_POINT_INDEX={v:?} is not true or false"),
        },
    }
}

fn env_shapes() -> Vec<Shape> {
    let Ok(list) = std::env::var("MEMTABLE_BENCH_SHAPES") else {
        return SHAPES.to_vec();
    };
    list.split(',')
        .map(|name| {
            *SHAPES
                .iter()
                .find(|s| s.name() == name.trim())
                .unwrap_or_else(|| panic!("MEMTABLE_BENCH_SHAPES: unknown shape {name:?}"))
        })
        .collect()
}

/// Heap bytes and accounted bytes per partition after a prefill.
fn bytes_per_partition(schema: &TableSchema) {
    LIVE.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::Relaxed);
    let mem = prefill(schema);
    ARMED.store(false, Ordering::Relaxed);
    let resident = LIVE.load(Ordering::Relaxed) as f64 / PREFILL as f64;
    let accounted = mem.size_bytes() as f64 / PREFILL as f64;
    println!("bytes/partition: resident {resident:.1}  accounted {accounted:.1}  (prefill {PREFILL}, one 18-byte cell each)");
    drop(mem);
}

fn main() {
    let schema = Arc::new(schema());
    let reps = env_reps();
    bytes_per_partition(&schema);
    println!(
        "point index: {} trie: {}",
        env_point_index(),
        std::env::var("MEMTABLE_BENCH_TRIE").as_deref() == Ok("true")
    );
    println!("shape     threads    wall_ns/op   cpu_ns/op  (median of {reps}, {OPS} ops, prefill {PREFILL})");
    for shape in env_shapes() {
        for threads in [1usize, 2, 4] {
            let mut walls: Vec<f64> = (0..reps)
                .map(|_| run_once(shape, threads, &schema))
                .collect();
            walls.sort_by(f64::total_cmp);
            let wall = walls[reps / 2];
            println!(
                "{:<9} {:>7}  {:>11.1}  {:>10.1}",
                shape.name(),
                threads,
                wall,
                wall * threads as f64
            );
        }
    }
}

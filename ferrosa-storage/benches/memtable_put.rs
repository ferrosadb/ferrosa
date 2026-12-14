//! `SkipListMemtable::put` cost per write at 1, 2 and 4 writer threads.
//!
//! Three shapes, each into a memtable already holding `PREFILL` partitions so
//! the skiplist has the depth a live memtable has:
//!
//! - `new`: every write creates a partition (distinct keys), the shape of a
//!   write workload over a key space much larger than one memtable.
//! - `existing`: every write lands on a partition already in the table, keys
//!   spread over all of it.
//! - `hot`: every write lands on one of `HOT_KEYS` partitions, so writer threads
//!   meet on the same skiplist nodes and partition locks.
//!
//! Printed per shape and thread count: the median over `REPS` runs of wall
//! time per put (all threads together) and CPU time per put (wall time times
//! threads, divided by puts). Rows and keys are built before the clock starts,
//! and the memtable is prefilled outside it.
//!
//! Run: `cargo bench -p ferrosa-storage --bench memtable_put`.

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
const REPS: usize = 7;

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
}

impl Shape {
    fn name(self) -> &'static str {
        match self {
            Shape::New => "new",
            Shape::Existing => "existing",
            Shape::Hot => "hot",
        }
    }

    /// The key index the `op`-th write targets.
    fn key_index(self, op: usize) -> usize {
        // A fixed odd multiplier spreads consecutive ops over the table.
        let spread = op.wrapping_mul(2_654_435_761);
        match self {
            Shape::New => PREFILL + op,
            Shape::Existing => spread % PREFILL,
            Shape::Hot => spread % HOT_KEYS,
        }
    }
}

/// One timed run; returns wall nanoseconds for `OPS` puts over `threads`.
fn run_once(shape: Shape, threads: usize, schema: &Arc<TableSchema>) -> u128 {
    let mem = Arc::new(SkipListMemtable::new());
    for i in 0..PREFILL {
        mem.put(&key(i), row(1), schema).expect("prefill put");
    }
    let per_thread = OPS / threads;
    let work: Vec<Vec<(DecoratedKey, Arc<Row>)>> = (0..threads)
        .map(|t| {
            (0..per_thread)
                .map(|j| {
                    let op = t * per_thread + j;
                    (key(shape.key_index(op)), row(2 + op as i64))
                })
                .collect()
        })
        .collect();
    let barrier = Arc::new(Barrier::new(threads + 1));
    let handles: Vec<_> = work
        .into_iter()
        .map(|ops| {
            let mem = Arc::clone(&mem);
            let schema = Arc::clone(schema);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for (k, r) in ops {
                    mem.put(&k, r, &schema).expect("timed put");
                }
            })
        })
        .collect();
    barrier.wait();
    let start = Instant::now();
    for h in handles {
        h.join().expect("writer thread panicked");
    }
    start.elapsed().as_nanos()
}

fn main() {
    let schema = Arc::new(schema());
    println!("shape     threads  wall_ns/put  cpu_ns/put  (median of {REPS}, {OPS} puts, prefill {PREFILL})");
    for shape in [Shape::New, Shape::Existing, Shape::Hot] {
        for threads in [1usize, 2, 4] {
            let mut walls: Vec<u128> = (0..REPS)
                .map(|_| run_once(shape, threads, &schema))
                .collect();
            walls.sort_unstable();
            let wall = walls[REPS / 2] as f64 / OPS as f64;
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

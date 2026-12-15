//! Write cost into ONE wide partition, by clustering-key shape (t_1150572d).
//!
//! Every shape writes `OPS` rows into a partition already holding `PREFILL`
//! rows whose clustering keys are spaced `SPACING` apart, on both memtables:
//!
//! - `append`: every key is greater than every key in the partition.
//! - `overwrite`: every key is already in the partition.
//! - `mid-insert`: every key is NEW and lands between two existing keys, at
//!   scattered positions — the shape a replay of random clustering keys takes.
//! - `get-after-mid`: one point read after the mid-insert batch, reported per
//!   row of the batch, so a structure that defers ordering work to its first
//!   reader shows the cost there.
//!
//! Printed per memtable and shape: the median over `REPS` runs of wall time per
//! op. Rows are built before the clock starts and the partition is prefilled
//! outside it. Single-threaded: this measures the row structure, not lock
//! contention (`memtable_put` covers threads).
//!
//! Run: `cargo bench -p ferrosa-storage --bench memtable_wide_partition`.
//! `WIDE_BENCH_REPS` overrides `REPS`; `WIDE_BENCH_PREFILL` overrides
//! `PREFILL`.

use std::sync::Arc;
use std::time::Instant;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::memtable::sharded::ShardedBTreeMemtable;
use ferrosa_storage::memtable::skiplist::SkipListMemtable;
use ferrosa_storage::memtable::Memtable;

const DEFAULT_PREFILL: i32 = 200_000;
const OPS: i32 = 20_000;
const SPACING: i32 = 64;
const DEFAULT_REPS: usize = 7;

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "bench_ks".to_string(),
        table: "wide_partition".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![ColumnDefinition {
            name: "ck".to_string(),
            type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
        }],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "val".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        extensions: Default::default(),
    }
}

fn row(ck: i32, ts: i64) -> Arc<Row> {
    Arc::new(Row {
        clustering: ck.to_be_bytes().to_vec(),
        cells: vec![(0, CellValue::live(b"payload-0123456789".to_vec(), ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    })
}

#[derive(Clone, Copy, PartialEq)]
enum Shape {
    Append,
    Overwrite,
    MidInsert,
    GetAfterMid,
}

impl Shape {
    fn name(self) -> &'static str {
        match self {
            Shape::Append => "append",
            Shape::Overwrite => "overwrite",
            Shape::MidInsert => "mid-insert",
            Shape::GetAfterMid => "get-after-mid",
        }
    }

    /// The clustering key the `op`-th write of this shape targets.
    fn key(self, op: i32, prefill: i32) -> i32 {
        // An odd multiplier coprime with the prefill scatters positions.
        let slot = (i64::from(op) * 7_919 % i64::from(prefill)) as i32;
        match self {
            Shape::Append => (prefill + op) * SPACING,
            Shape::Overwrite => slot * SPACING,
            Shape::MidInsert | Shape::GetAfterMid => slot * SPACING + 1,
        }
    }
}

type Make = fn() -> Box<dyn Memtable>;

/// One timed run; wall nanoseconds per op.
fn run_once(make: Make, shape: Shape, prefill: i32, schema: &TableSchema) -> f64 {
    let pk = DecoratedKey::new(PartitionKey::new(b"wide".to_vec()));
    let mem = make();
    for i in 0..prefill {
        mem.put(&pk, row(i * SPACING, 1), schema).expect("prefill");
    }
    let rows: Vec<Arc<Row>> = (0..OPS).map(|op| row(shape.key(op, prefill), 2)).collect();
    let write_start = Instant::now();
    for r in rows {
        mem.put(&pk, r, schema).expect("timed put");
    }
    let write_wall = write_start.elapsed();
    let read_start = Instant::now();
    let read = mem.get(&pk).expect("get").expect("partition present");
    let read_wall = read_start.elapsed();
    let grown = if shape == Shape::Overwrite { 0 } else { OPS };
    assert_eq!(
        read.rows.len(),
        (prefill + grown) as usize,
        "every row landed"
    );
    let wall = if shape == Shape::GetAfterMid {
        read_wall
    } else {
        write_wall
    };
    wall.as_nanos() as f64 / f64::from(OPS)
}

fn env_usize(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(v) => v
            .parse()
            .unwrap_or_else(|e| panic!("{name}={v:?} is not a count: {e}")),
        Err(std::env::VarError::NotPresent) => default,
        Err(e) => panic!("{name}: {e}"),
    }
}

fn main() {
    let schema = schema();
    let reps = env_usize("WIDE_BENCH_REPS", DEFAULT_REPS);
    let prefill = i32::try_from(env_usize("WIDE_BENCH_PREFILL", DEFAULT_PREFILL as usize))
        .expect("WIDE_BENCH_PREFILL fits an i32");
    let makers: [(&str, Make); 2] = [
        ("skiplist", || Box::new(SkipListMemtable::new())),
        ("sharded", || Box::new(ShardedBTreeMemtable::new(4))),
    ];
    println!("memtable  shape          ns/op  (median of {reps}, {OPS} ops, prefill {prefill})");
    for (name, make) in makers {
        for shape in [
            Shape::Append,
            Shape::Overwrite,
            Shape::MidInsert,
            Shape::GetAfterMid,
        ] {
            let mut walls: Vec<f64> = (0..reps)
                .map(|_| run_once(make, shape, prefill, &schema))
                .collect();
            walls.sort_by(f64::total_cmp);
            println!("{name:<9} {:<13} {:>7.1}", shape.name(), walls[reps / 2]);
        }
    }
}

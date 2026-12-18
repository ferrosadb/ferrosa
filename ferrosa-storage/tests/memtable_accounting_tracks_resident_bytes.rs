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

//! The memtable's accounted size must track the bytes it holds.
//!
//! ## The rule
//!
//! `Memtable::size_bytes` is what the flush threshold, the write backpressure
//! limit and the memtable metrics are compared with. It must stay within
//! [`TOLERANCE_PERCENT`] of the heap bytes the memtable retains, measured here
//! with a byte-counting allocator, for three shapes: many one-row partitions
//! (a key-value table), overwrites of those rows, and wide partitions.
//!
//! ## What it guards
//!
//! The estimate once charged `size_of::<Row>()`, one cell slot and the value,
//! and nothing for a new partition: not the partition struct, not the key
//! (held twice, once by the map and once inside the partition), not the map
//! node, not the `Arc` headers. A key-value memtable was accounted at about
//! half of what it held, so a node configured to flush at 64 MiB held about
//! 120 MiB, and the backpressure limit was off by the same factor.
//!
//! ## What the counter measures
//!
//! `Layout::size` of every live allocation made while armed: what was asked
//! of the allocator. Size-class rounding inside the allocator is not included,
//! and neither is anything the memtable does not own.
//!
//! ## Harness rules
//!
//! One `#[test]`: the counter is process-wide (see
//! `memtable_write_alloc_bound.rs`). The memtable is built before arming, and
//! every key and row is built inside the window and either moved into the
//! memtable or dropped there, so the live delta is what the memtable retains.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::memtable::sharded::ShardedBTreeMemtable;
use ferrosa_storage::memtable::skiplist::SkipListMemtable;
use ferrosa_storage::memtable::Memtable;

/// The accounted size may differ from the measured resident bytes by at most
/// this share of the resident bytes, in either direction.
/// Measured difference when this was written: 0.0% (skip list) and 0.5%
/// (sharded B-tree, whose node fill is an estimate).
const TOLERANCE_PERCENT: i64 = 3;

struct CountingAlloc;
static ARMED: AtomicBool = AtomicBool::new(false);
static LIVE: AtomicI64 = AtomicI64::new(0);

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

/// Run `f` armed and return the net bytes still allocated when it returns.
fn retained_by(f: impl FnOnce()) -> i64 {
    LIVE.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::Relaxed);
    f();
    ARMED.store(false, Ordering::Relaxed);
    LIVE.load(Ordering::Relaxed)
}

fn schema(clustered: bool) -> TableSchema {
    TableSchema {
        keyspace: "ks".to_string(),
        table: "accounting".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: if clustered {
            vec![ColumnDefinition {
                name: "ck".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }]
        } else {
            vec![]
        },
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "value".to_string(),
            type_name: "org.apache.cassandra.db.marshal.BytesType".to_string(),
        }],
        extensions: Default::default(),
    }
}

fn key(n: u32) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(format!("key-{n:08}").into_bytes()))
}

fn row(clustering: Vec<u8>, fill: u8, ts: i64) -> Arc<Row> {
    Arc::new(Row {
        clustering,
        cells: vec![(0, CellValue::live(vec![fill; 150], ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    })
}

/// Assert `mem`'s accounted size is within the tolerance of `resident`.
fn assert_tracks(shape: &str, mem: &dyn Memtable, resident: i64) {
    let accounted = mem.size_bytes() as i64;
    let allowed = resident * TOLERANCE_PERCENT / 100;
    println!(
        "{shape}: resident {resident} accounted {accounted} ({:+.1}%)",
        (accounted - resident) as f64 * 100.0 / resident as f64
    );
    assert!(
        (accounted - resident).abs() <= allowed,
        "{shape}: the memtable accounts {accounted} bytes but holds {resident} \
         (allowed difference {allowed}, {TOLERANCE_PERCENT}%)"
    );
}

const PARTITIONS: u32 = 20_000;

/// One-row partitions, 12-byte key and 150-byte value: the key-value shape.
fn fill_key_value(mem: &dyn Memtable, schema: &TableSchema, fill: u8, ts: i64) {
    for n in 0..PARTITIONS {
        mem.put(&key(n), row(Vec::new(), fill, ts), schema)
            .expect("put");
    }
}

fn check_memtable(name: &str, new: fn() -> Box<dyn Memtable>) {
    let flat = schema(false);
    let mem = new();
    let inserted = retained_by(|| fill_key_value(&*mem, &flat, 1, 1_000));
    // Positive control for the counter: 20,000 rows of 162 payload bytes are
    // held, so a reading below the payload means the window measured nothing.
    assert!(
        inserted > i64::from(PARTITIONS) * 162,
        "{name}: the counter saw {inserted} bytes retained for {PARTITIONS} rows"
    );
    assert_tracks(&format!("{name} key-value insert"), &*mem, inserted);

    // Overwriting every row with a same-sized newer value retains nothing more,
    // and the accounted size must not drift either.
    let accounted_before = mem.size_bytes() as i64;
    let overwritten = retained_by(|| fill_key_value(&*mem, &flat, 2, 2_000));
    assert_tracks(
        &format!("{name} key-value overwrite"),
        &*mem,
        inserted + overwritten,
    );
    let drift = mem.size_bytes() as i64 - accounted_before;
    assert!(
        (drift - overwritten).abs() <= inserted / 100,
        "{name}: overwrites changed resident bytes by {overwritten} and accounted bytes by {drift}"
    );

    // 200 partitions of 100 clustered rows each.
    let clustered = schema(true);
    let wide = new();
    let resident = retained_by(|| {
        for partition in 0..200u32 {
            let key = key(partition);
            for ck in 0..100i32 {
                wide.put(&key, row(ck.to_be_bytes().to_vec(), 3, 1_000), &clustered)
                    .expect("put");
            }
        }
    });
    assert_tracks(&format!("{name} wide partitions"), &*wide, resident);
}

#[test]
fn accounted_size_tracks_resident_bytes() {
    check_memtable("skiplist", || Box::new(SkipListMemtable::new()));
    check_memtable("skiplist with point index", || {
        Box::new(SkipListMemtable::with_point_index(true))
    });
    check_memtable("sharded btree", || {
        Box::new(ShardedBTreeMemtable::with_default_shards())
    });
}

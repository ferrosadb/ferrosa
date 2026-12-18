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

//! A write must not allocate to record the table's commit-log position.
//!
//! The lab profile of c68a001d7 (2026-12-11, db0 at the adaptive peak) put
//! 4.7% of all node CPU in `arc_swap`'s `Debt::pay_all` under
//! `ArcSwap<Option<CommitLogPosition>>::swap`, called from
//! `StorageEngine::write_row`: every write built `Arc::new(Some(position))` and
//! stored it, and a store scans every thread's debt slots. Only flush reads the
//! value. This file counts, on the calling thread, the allocations a steady-state
//! write makes, by layout.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::Arc;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::{StorageEngine, StorageEngineConfig, TableId};

struct CountingAllocator;

thread_local! {
    static ARMED: Cell<bool> = const { Cell::new(false) };
    static IN_HOOK: Cell<bool> = const { Cell::new(false) };
    static LAYOUTS: RefCell<BTreeMap<(usize, usize), usize>> = const { RefCell::new(BTreeMap::new()) };
}

fn record(layout: Layout) {
    let _ = ARMED.try_with(|armed| {
        if !armed.get() {
            return;
        }
        // Recording into the map may itself allocate; never count that.
        let _ = IN_HOOK.try_with(|in_hook| {
            if in_hook.replace(true) {
                return;
            }
            let _ = LAYOUTS.try_with(|map| {
                *map.borrow_mut()
                    .entry((layout.size(), layout.align()))
                    .or_insert(0) += 1;
            });
            in_hook.set(false);
        });
    });
}

// SAFETY: forwards every call to System unchanged; the hook only touches
// thread-locals and guards against counting its own allocations.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(Layout::from_size_align(size, layout.align()).unwrap_or(layout));
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

/// Run `f` with counting armed on this thread; return the allocations by
/// `(size, align)`.
fn measured<T>(f: impl FnOnce() -> T) -> (T, BTreeMap<(usize, usize), usize>) {
    LAYOUTS.with(|map| map.borrow_mut().clear());
    ARMED.with(|armed| armed.set(true));
    let result = f();
    ARMED.with(|armed| armed.set(false));
    let layouts = LAYOUTS.with(|map| std::mem::take(&mut *map.borrow_mut()));
    (result, layouts)
}

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "position_probe".into(),
        table: "rows".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "v".into(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        }],
        extensions: Default::default(),
    }
}

fn row(timestamp: i64) -> Row {
    Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(b"value".to_vec(), timestamp))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
    }
}

fn engine(dir: &std::path::Path) -> StorageEngine {
    let mut config = StorageEngineConfig::test_config(dir);
    // Measure writes, not background flushes.
    config.flush_threshold_bytes = 64 * 1024 * 1024;
    config.commit_log.segment_size = 4 * 1024 * 1024;
    let engine = StorageEngine::new(config, None).unwrap();
    engine.register_table(schema()).unwrap();
    engine
}

/// A steady-state overwrite of one row allocates nothing on the calling thread.
///
/// Measured at c68a001d7 before the fix: every such write made exactly one
/// allocation, of layout (40, 8): the `Arc<Option<CommitLogPosition>>` that
/// `write_row` stored. Over the 200 measured writes that is 200 allocations;
/// the bound is a quarter of that, so amortized buffer growth elsewhere on the
/// path cannot trip it while one allocation per write always does.
#[test]
fn a_steady_state_write_does_not_allocate_to_record_its_position() {
    // The counter is live: an allocation inside the window is seen.
    let (sentinel, layouts) = measured(|| vec![7u8; 513]);
    assert_eq!(
        layouts.get(&(513, 1)),
        Some(&1),
        "the counter must see an allocation made inside its window; {layouts:?}"
    );
    std::hint::black_box(sentinel);

    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    let table = TableId::new("position_probe", "rows");
    let key = DecoratedKey::new(PartitionKey::new(b"key".to_vec()));
    const WARMUP: i64 = 64;
    const MEASURED: i64 = 200;
    let mut total = BTreeMap::new();
    for i in 0..WARMUP + MEASURED {
        let ts = 1_800_000_000_000_000 + i;
        let input = Arc::new(row(ts));
        let (result, layouts) = measured(|| engine.write(&table, &key, input, ts));
        result.unwrap();
        if i >= WARMUP {
            for (layout, n) in layouts {
                *total.entry(layout).or_insert(0usize) += n;
            }
        }
    }
    // The writes took effect: the last one is what a read returns.
    let stored = engine.read(&table, &key).unwrap().expect("row must exist");
    assert_eq!(
        stored.rows,
        [Arc::new(row(1_800_000_000_000_000 + WARMUP + MEASURED - 1))]
    );

    let allocations: usize = total.values().sum();
    assert!(
        allocations < (MEASURED as usize) / 4,
        "{MEASURED} steady-state writes made {allocations} allocations on the \
         writing thread, by (size, align): {total:?}. One per write is the \
         per-write Arc that recorded the table's commit-log position."
    );
}

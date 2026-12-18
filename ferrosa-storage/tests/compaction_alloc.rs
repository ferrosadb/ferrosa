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

//! Compaction scratch costs measured at existing public entry points.
//! Correctness: outputs retain keys, winners and collection deletion sentinels.
//! Last revised: 2026-10-23
//! Last changed: Added allocation regressions before optimizing reconciliation.

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_storage::{
    compaction::purge::{self, PurgePolicy},
    merge,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

struct Counter;
static EVENTS: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static LOCAL_EVENTS: Cell<usize> = const { Cell::new(0) };
}
fn record_allocation() {
    EVENTS.fetch_add(1, Ordering::Relaxed);
    let _ = LOCAL_EVENTS.try_with(|events| events.set(events.get() + 1));
}
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        record_allocation();
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        record_allocation();
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        record_allocation();
        unsafe { System.realloc(p, l, n) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static ALLOCATOR: Counter = Counter;
fn events() -> usize {
    LOCAL_EVENTS.with(Cell::get)
}

#[test]
fn allocation_window_separates_observer_threads_from_the_calling_thread() {
    use std::sync::atomic::AtomicBool;
    let go = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicBool::new(false));
    let peer_go = Arc::clone(&go);
    let peer_done = Arc::clone(&done);
    let peer = std::thread::spawn(move || {
        while !peer_go.load(Ordering::Acquire) {
            std::hint::spin_loop();
        }
        let bytes = std::hint::black_box(vec![1u8; 4096]);
        std::hint::black_box(&bytes);
        peer_done.store(true, Ordering::Release);
    });
    let local_before = events();
    let process_before = EVENTS.load(Ordering::Relaxed);
    go.store(true, Ordering::Release);
    while !done.load(Ordering::Acquire) {
        std::hint::spin_loop();
    }
    assert_eq!(events(), local_before);
    assert!(EVENTS.load(Ordering::Relaxed) > process_before);
    peer.join().unwrap();
    let before = events();
    let bytes = std::hint::black_box(vec![1u8; 4096]);
    assert!(
        events() > before,
        "calling-thread allocations must still count"
    );
    std::hint::black_box(bytes);
}

fn row(i: i32) -> Row {
    Row {
        clustering: i.to_be_bytes().to_vec(),
        cells: vec![(0, CellValue::live(b"v".to_vec(), 1000))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1000),
    }
}
fn partition(rows: Vec<Row>) -> Partition {
    Partition {
        key: DecoratedKey::new(PartitionKey::new(b"p".to_vec())),
        deletion: DeletionTime::LIVE,
        static_row: None,
        rows: rows.into_iter().map(Arc::new).collect(),
    }
}

// Measure this synchronous caller; observer-thread allocations are reported
// separately and fixture construction is excluded.
#[test]
fn compaction_reconciliation_retains_storage() {
    let mut p = partition((0..512).rev().map(row).collect());
    let process_before = EVENTS.load(Ordering::Relaxed);
    let before = events();
    merge::ensure_partition_rows_sorted(
        &mut p,
        &ferrosa_common::ClusteringComparator::from_types(["blob"]),
    );
    let folding = events() - before;
    let process_folding = EVENTS.load(Ordering::Relaxed) - process_before;
    assert!(p
        .rows
        .iter()
        .enumerate()
        .all(|(i, r)| r.clustering == (i as i32).to_be_bytes()));
    eprintln!("COMPACTION_ALLOC fold_events={folding} process_fold_events={process_folding}");
    // Stable sort may allocate its workspace once; folding must retain the Vec.

    let mut a = row(0);
    a.cells.reserve(8);
    let mut b = row(0);
    b.cells[0].1 = CellValue::live(b"winner".to_vec(), 2000);
    let process_before = EVENTS.load(Ordering::Relaxed);
    let before = events();
    let merged = merge::merge_rows(a, b);
    let merging = events() - before;
    let process_merging = EVENTS.load(Ordering::Relaxed) - process_before;
    assert_eq!(
        merged.cells[0].1.value.as_deref(),
        Some(b"winner".as_slice())
    );
    eprintln!("COMPACTION_ALLOC merge_events={merging} process_merge_events={process_merging}");

    let mut r = row(0);
    r.cells = vec![
        (0, CellValue::tombstone(100, 1)),
        (
            0,
            CellValue::live(b"element".to_vec(), 200).with_path(b"path".to_vec()),
        ),
        (1, CellValue::tombstone(100, 1)),
    ];
    let mut p = partition(vec![r]);
    let policy = PurgePolicy {
        gc_before: 100,
        max_purgeable_timestamp: i64::MAX,
        table_delete: DeletionTime::LIVE,
    };
    let process_before = EVENTS.load(Ordering::Relaxed);
    let before = events();
    let stats = purge::purge_partition(&mut p, &policy);
    let purging = events() - before;
    let process_purging = EVENTS.load(Ordering::Relaxed) - process_before;
    assert_eq!(stats.cell_tombstones, 1);
    assert_eq!(p.rows[0].cells.len(), 2);
    assert!(p.rows[0].cells[0].1.is_tombstone());
    assert_eq!(
        p.rows[0].cells[1].1.path.as_deref(),
        Some(b"path".as_slice())
    );
    eprintln!("COMPACTION_ALLOC purge_events={purging} process_purge_events={process_purging}");
    assert!(folding <= 1 && merging == 0 && purging == 0, "scratch allocations: fold={folding} (budget 1 stable-sort workspace), merge={merging} (budget 0 reserved storage), purge={purging} (budget 0)");
}

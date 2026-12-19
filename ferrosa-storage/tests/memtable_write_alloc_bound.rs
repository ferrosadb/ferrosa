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

//! The memtable write path must not allocate per write.
//!
//! ## The rule
//!
//! A write to an EXISTING partition must not allocate per write. The one
//! unavoidable allocation is the FIRST write to a partition: the partition, its
//! row, and the `Arc` that holds it have to be built once. Every subsequent
//! write to the same partition must merge into that storage without allocating
//! once per row.
//!
//! ## Why this is measured, not asserted
//!
//! `SkipListMemtable::put` once did, per write:
//!
//! ```text
//! let current   = entry.value().load_full();          // Arc clone
//! let old_size  = estimate_partition_size(&current);  // walks EVERY row
//! let mut merged = (*current).clone();                // deep-clones the WHOLE partition
//! merge_row_into_partition(&mut merged, row.clone(), schema)?;
//! let new_size  = estimate_partition_size(&merged);   // walks EVERY row again
//! let new_arc   = Arc::new(merged);                   // another allocation
//! ```
//!
//! That is O(rows-in-partition) per write, so filling one partition is O(N^2).
//! On a live node replaying a commit log this dominated: `sample` showed 52% of
//! wall time in `Arc<Partition>::drop_slow` -> jemalloc free, ~95% CPU for 18+
//! minutes with no progress and no CQL listener (replay is a barrier). Measured
//! here: 1000 writes into a growing partition cost 2,109,500 allocations
//! (~2109/write), and the per-write cost GREW as the partition grew.
//!
//! ## Why an allocation counter and not a stopwatch
//!
//! A stopwatch test is host-dependent and flaky. An allocation count is exact
//! and deterministic: it fails on the O(N) behaviour itself, not on how loaded
//! the machine happened to be. The peak-bytes idiom below is the one already
//! used by `recovery_oom_memory_bound.rs` and `sidecar_memory_bound.rs`.
//!
//! A "writes 1000 rows into a partition and is fast" test CANNOT catch this: the
//! deep clone is correct, merely wasteful, so every functional assertion passes.
//! The counter is what makes the cost visible.
//!
//! ## Two harness rules that make the measurement sound
//!
//! 1. **Build the input rows BEFORE arming the counter.** A `Row` is three
//!    allocations (clustering `Vec`, cells `Vec`, value `Vec`); constructing it
//!    inside the measured window counts the *test's* allocations, not `put`'s.
//!    An earlier draft of this file built rows in the window and asserted
//!    `allocs == 0`, which no correct implementation can satisfy — the assertion
//!    was unsatisfiable, not the implementation wrong.
//! 2. **Assert NON-GROWTH, never exact equality.** A correct in-place merge still
//!    allocates when an internal `Vec` has to grow (amortized, O(1)); pinning an
//!    exact count is flaky under CI load and was repaired twice in this repo
//!    (`fix/brittle-alloc-assertions`). The defect this guards against is a
//!    per-write cost that GROWS with the partition, so compare equal-size batches
//!    at different partition sizes and require the later batch not to cost more.

use std::sync::Arc;

use ferrosa_alloc_count::thread_allocations;
use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::memtable::skiplist::SkipListMemtable;
use ferrosa_storage::memtable::{Memtable, DEFAULT_SMALL_PARTITION_ROWS};

// --- allocation counter ---
//
// Counts the writing thread alone; `put` does all its work there. A
// process-wide counter also saw libtest's main thread (and any other test), so
// a busy machine could add allocations `put` never made.
// We count CALLS, not bytes: one clone of a
// large partition is one allocation but a large one, and the defect is the
// NUMBER of allocations on the path (a clone + an Arc + two walks), so calls is
// the signal that is stable across allocator and platform.

#[global_allocator]
static GLOBAL: ferrosa_alloc_count::CountingAllocator = ferrosa_alloc_count::CountingAllocator;

/// Run `f`; return its result and the number of allocations this thread made
/// during the call.
fn count_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let before = thread_allocations();
    let out = f();
    (out, thread_allocations() - before)
}

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "test_ks".to_string(),
        table: "alloc_bound".to_string(),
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

/// A key whose bytes are already the engine's decorated form.
fn key(name: &str) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(name.as_bytes().to_vec()))
}

/// One clustered row: `ck` clustering, one text cell.
fn row(ck: i32, value: &[u8], ts: i64) -> Row {
    Row {
        clustering: ck.to_be_bytes().to_vec(),
        cells: vec![(0, CellValue::live(value.to_vec(), ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    }
}

/// Build one row per clustering key. Rows are built here, OUTSIDE any measured
/// window, so the counts below reflect `put` only.
fn rows(cks: impl IntoIterator<Item = i32>) -> Vec<Arc<Row>> {
    cks.into_iter()
        .map(|ck| Arc::new(row(ck, b"payload", i64::from(ck))))
        .collect()
}

/// Measure the allocations `put` makes while inserting `rs` (already built)
/// into `key`. `rs` is moved in, so the only allocations in the window are the
/// memtable's.
fn measure(
    mem: &dyn Memtable,
    key: &DecoratedKey,
    rs: Vec<Arc<Row>>,
    schema: &TableSchema,
) -> usize {
    let (_unit, allocs) = count_allocs(|| {
        for r in rs {
            mem.put(key, r, schema).expect("put must succeed");
        }
    });
    allocs
}

/// THE RULE, all measured shapes in ONE `#[test]`.
///
/// ## Negative control (first)
///
/// A write to a NEW partition IS allowed to allocate (it builds the partition
/// and its `Arc`). If this stops allocating the counter is not working — or the
/// write path stopped building a partition at all — and the assertions below
/// would be vacuous: they would pass because nothing was measured.
///
/// ## The rule (rest)
///
/// The first write to a partition may build it. Every write after that must not
/// allocate PER WRITE: the per-write cost must not grow as the partition grows.
/// Two equal-size batches are measured, the second into a partition the first
/// already enlarged. A per-write deep clone makes the second batch cost strictly
/// more (it clones a bigger partition); an in-place merge makes them cost the
/// same, a small amortized constant. The final shape fills one partition to a
/// size no in-memory buffer would reach and requires the total to stay a small
/// constant — the O(N^2) shape that put 52% of commit-log replay into the
/// allocator cost millions here.
#[test]
fn memtable_writes_do_not_allocate_per_write() {
    let schema = schema();

    // --- negative control: the measurement is live ---
    let fresh = SkipListMemtable::new();
    let (_u, ctrl) = count_allocs(|| {
        fresh
            .put(&key("fresh"), Arc::new(row(0, b"seed", 0)), &schema)
            .expect("put must succeed");
    });
    assert!(
        ctrl > 0,
        "building a brand-new partition must allocate; 0 means the counter is \
         not armed and the assertions below prove nothing"
    );

    // --- the rule: no per-write allocation into an existing partition ---
    let mem = SkipListMemtable::new();
    let pk = key("pk");
    mem.put(&pk, Arc::new(row(0, b"seed", 0)), &schema).unwrap();

    // A partition is a sorted `Vec` up to `DEFAULT_SMALL_PARTITION_ROWS` rows
    // and a row trie past it, converting once on the write that crosses it
    // (t_c79b0200). The rule holds in each regime; the crossing is measured on
    // its own, because a one-time conversion is not a per-write cost.
    const BATCH: i32 = 64;
    const HALF: i32 = BATCH / 2;
    let small = DEFAULT_SMALL_PARTITION_ROWS as i32;
    assert!(
        BATCH < small,
        "the small-regime batches must stay below the threshold"
    );
    let first = measure(&mem, &pk, rows(1..=HALF), &schema);
    let second = measure(&mem, &pk, rows(HALF + 1..=BATCH), &schema);
    assert!(
        first < HALF as usize,
        "the first batch of {HALF} writes into an existing small partition cost {first} \
         allocations; a per-write clone of the partition is the O(N) defect"
    );
    assert!(
        second <= first + 2,
        "writing into a small partition that is {HALF} rows larger cost {second} \
         allocations vs {first} for the first batch. The per-write cost GREW with the \
         partition — that is the O(N) clone-per-write defect, and a full partition is \
         O(N^2) to fill. On a live node this put 52% of commit-log replay into the \
         allocator."
    );

    // The crossing: fill to the threshold and one past it. The conversion
    // builds the trie once, a bounded number of allocations for at most
    // `small` rows (measured 14 when this was written).
    let crossing = measure(&mem, &pk, rows(BATCH + 1..=small), &schema);
    let crossing_rows = (small - BATCH) as usize;
    assert!(
        crossing <= first * crossing_rows / HALF as usize + DEFAULT_SMALL_PARTITION_ROWS / 4,
        "converting a {small}-row partition to the trie cost {crossing} allocations \
         for {crossing_rows} writes: more than a bounded one-time build"
    );

    // Past the threshold an append fills a trie leaf and starts a new one
    // every `small` rows, so the batches here span whole leaves: two each.
    let leafy = 2 * small;
    let third = measure(&mem, &pk, rows(small + 1..=small + leafy), &schema);
    let fourth = measure(
        &mem,
        &pk,
        rows(small + leafy + 1..=small + 2 * leafy),
        &schema,
    );
    assert!(
        third < leafy as usize,
        "a batch of {leafy} writes into a trie partition cost {third} allocations; \
         a per-write copy of the partition is the O(N) defect"
    );
    assert!(
        fourth <= third + 2,
        "writing into a trie partition that is {leafy} rows larger cost {fourth} \
         allocations vs {third} for the batch before. The per-write cost GREW with \
         the partition."
    );

    // --- supersede (overwrite an EXISTING row): must not clone the winner ---
    //
    // The two batches above APPEND: every clustering key is new, so they take
    // the insert path, which MOVES the owned row into place and allocates ~0.
    // The overwrite/merge path was therefore never measured, and it pays one
    // allocation per row written: `merge_row_into_partition` reconciles the
    // incoming cell against the existing one, gets the last-write-wins winner
    // back BY REFERENCE, and then CLONES it into place. When the incoming cell
    // wins — the common case for a later write — that clone is pure waste: the
    // row is already owned here (`new_row` is moved in, and the loop destructures
    // `new_row.cells` by value), so the winner can be MOVED. The append path is
    // the proof that this owned `Row`/`CellValue` needs no per-write allocation.
    //
    // The assertion is COMPARATIVE, per harness rule 2 (never assert an exact
    // count): the supersede batch is measured against an append batch of the
    // SAME size in the same window, so the zero floor is DERIVED from the append
    // path rather than hardcoded, and the small `+ 2` tolerance absorbs the
    // amortized `Vec` growth the insert path legitimately pays.
    let sup_mem = SkipListMemtable::new();
    let sup = key("supersede");
    sup_mem
        .put(&sup, Arc::new(row(0, b"seed", 0)), &schema)
        .unwrap();
    let appended = measure(&sup_mem, &sup, rows(1..=BATCH), &schema);

    // Same clustering keys 1..=BATCH, newer timestamp (1000 > every seed ts,
    // which is `ck`), different payload, so 1000 wins LWW for every row.
    let superseding: Vec<Arc<Row>> = (1..=BATCH)
        .map(|ck| Arc::new(row(ck, b"payload2", 1000)))
        .collect();
    let supersede = measure(&sup_mem, &sup, superseding, &schema);

    // Anti-vacuity: if the merge failed to find the existing rows it would
    // INSERT them (the append path) and this shape would measure nothing. The
    // partition must hold the seed plus the BATCH merged rows — NOT 2*BATCH + 1,
    // which is what insert-instead-of-merge leaves behind.
    let partition = sup_mem
        .get(&sup)
        .expect("get must succeed")
        .expect("the superseded partition must exist");
    assert_eq!(
        partition.rows.len(),
        BATCH as usize + 1,
        "the supersede batch must MERGE into the {BATCH} existing rows, not insert \
         duplicates; {} rows means the merge did not find them and this shape \
         measures the insert path instead",
        partition.rows.len()
    );

    assert!(
        supersede <= appended + 2,
        "superseding {BATCH} existing rows cost {supersede} allocations vs {appended} \
         for appending the same batch of new rows. The merge CLONES the \
         last-write-wins winner once per row written; the incoming cell is already \
         owned and can be moved instead, which is why the append path costs nothing."
    );

    // --- headline scale: filling one partition stays linear ---
    let big = SkipListMemtable::new();
    let bkey = key("bigpk");
    big.put(&bkey, Arc::new(row(i32::MIN, b"seed", 0)), &schema)
        .unwrap();
    let n = 4000;
    let total = measure(&big, &bkey, rows(i32::MIN + 1..i32::MIN + 1 + n), &schema);
    assert!(
        total < 200,
        "filling one partition with {n} rows cost {total} allocations. An in-place \
         merge stays near a small constant (amortized Vec growth); a per-write clone \
         costs millions. This is the O(N^2) shape that stalled replay."
    );
}

/// A fresh flat write should pay only for the skiplist node. The key and row
/// are already owned, and lazy read images do not belong in this window.
#[test]
fn flat_insert_does_not_allocate_a_partition_wrapper() {
    let mut schema = schema();
    schema.clustering_columns.clear();
    let mut r = row(0, b"payload", 1);
    r.clustering.clear();
    let r = Arc::new(r);
    let mem = SkipListMemtable::new();
    mem.put(&key("warm"), r.clone(), &schema).unwrap();
    let keys: Vec<_> = (0..4096).map(|i| key(&i.to_string())).collect();
    let (_, calls) = count_allocs(|| {
        for k in &keys {
            mem.put(k, Arc::clone(&r), &schema).unwrap();
        }
    });
    eprintln!("fresh flat writes {} allocations {calls}", keys.len());
    // Allow amortized epoch maintenance outside the node itself.
    assert!(calls <= keys.len() + 64, "{calls} allocations");
    for k in &keys {
        assert!(Arc::ptr_eq(&mem.get(k).unwrap().unwrap().rows[0], &r));
    }
}

/// A partition trie amortizes both slot pages and leaves. Reusing a key
/// must never reserve a second slot, including when tokens collide.
#[test]
fn trie_shares_nodes_and_preserves_colliding_keys() {
    let mut schema = schema();
    schema.clustering_columns.clear();
    let mut r = row(0, b"payload", 1);
    r.clustering.clear();
    let r = Arc::new(r);
    let mem = SkipListMemtable::with_partition_trie();
    let mut keys: Vec<_> = (0..32768).map(|i| key(&i.to_string())).collect();
    for k in &mut keys[..500] {
        k.token = ferrosa_common::Token(-1);
    }
    let (_, calls) = count_allocs(|| {
        for k in &keys {
            mem.put(k, Arc::clone(&r), &schema).unwrap();
        }
    });
    eprintln!("trie fresh writes {} allocations {calls}", keys.len());
    assert!(calls < keys.len() / 3, "{calls} allocations");
    keys.sort();
    assert_eq!(mem.partition_count(), keys.len());
    assert!(mem
        .range_iter(None, None)
        .map(|p| p.key.clone())
        .eq(keys.iter().cloned()));
    for k in &keys {
        assert!(Arc::ptr_eq(&mem.get(k).unwrap().unwrap().rows[0], &r));
    }
}

#[test]
fn trie_cursor_pins_one_shard_root_across_leaf_splits() {
    let mut schema = schema();
    schema.clustering_columns.clear();
    let mut r = row(0, b"payload", 1);
    r.clustering.clear();
    let r = Arc::new(r);
    let mem = SkipListMemtable::with_partition_trie();
    let k = |i: u32| DecoratedKey {
        token: ferrosa_common::Token(i64::MIN),
        key: PartitionKey::new(i.to_be_bytes().to_vec()),
    };
    for i in (0..1024).step_by(2) {
        mem.put(&k(i), r.clone(), &schema).unwrap();
    }
    let mut held = mem.range_iter(None, None);
    assert_eq!(held.next().unwrap().key, k(0));
    for i in (1..1024).step_by(2) {
        mem.put(&k(i), r.clone(), &schema).unwrap();
    }
    assert!(held.map(|p| p.key.clone()).eq((2..1024).step_by(2).map(k)));
    assert!(mem
        .range_iter(Some(&k(80)), Some(&k(300)))
        .map(|p| p.key.clone())
        .eq((80..=300).map(k)));
    assert_eq!(mem.snapshot_range_limited(None, None, 10).len(), 10);
    assert_eq!(mem.partition_count(), 1024);
}

#[test]
fn trie_update_at_a_page_boundary_does_not_allocate_a_spare_page() {
    let mut schema = schema();
    schema.clustering_columns.clear();
    let mut r = row(0, b"payload", 1);
    r.clustering.clear();
    let r = Arc::new(r);
    let mem = SkipListMemtable::with_partition_trie();
    let keys: Vec<_> = (0..64)
        .map(|i| DecoratedKey {
            token: ferrosa_common::Token(0),
            key: PartitionKey::new(vec![i]),
        })
        .collect();
    for k in &keys {
        mem.put(k, r.clone(), &schema).unwrap();
    }
    let before = mem.size_bytes();
    let mut next = row(0, b"payload", 2);
    next.clustering.clear();
    let next = Arc::new(next);
    let (_, calls) = count_allocs(|| mem.put(&keys[0], next, &schema).unwrap());
    assert_eq!(calls, 0);
    assert_eq!(before, mem.size_bytes());
}

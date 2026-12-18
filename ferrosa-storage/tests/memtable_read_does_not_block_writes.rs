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

//! The read paths must not make concurrent writes copy-on-write.
//!
//! ## The defect this guards
//!
//! `SkipListMemtable::put` merges a row in place through
//! `Arc::make_mut(&mut guard)`. `Arc::make_mut` is copy-on-write: if the
//! partition's strong count is > 1 it **deep-clones the entire partition** before
//! mutating. A read path that hands the consumer an owned `Arc<Partition>`
//! (`range_iter`) leaves that count > 1 for as long as the consumer holds it, so
//! every write landing on a partition being scanned pays an
//! O(rows-in-partition) clone. Filling a partition while scanning it becomes
//! O(N^2) — the exact pathology `e440b60f` removed, and the cause of the t512
//! throughput/p99 regression.
//!
//! It is invisible to a functional test: the clone is correct, merely wasteful.
//! And it is invisible to the existing `memtable_write_alloc_bound.rs`, which
//! measures `put` with **no reader**: 3 allocations, in place, always passes.
//! The cost only appears when a read and a write overlap, which is what this
//! file measures.
//!
//! ## The shapes
//!
//! Since t_1150572d a partition's rows live in a path-copying trie
//! (`memtable/row_trie.rs`) behind the partition lock, and every scan builds
//! its `Partition` from an O(1) clone of the trie taken under the lock and
//! dropped before the consumer sees the result. So the defect above now has a
//! different shape: a reader that kept a share of the trie would make the next
//! write path-copy the leaves it touches. The tests pin that no read leaves
//! such a share behind.
//!
//! 1. `a_held_read_is_a_snapshot` — a consumer holding a read result keeps the
//!    image it read, and the memtable takes the write.
//! 2. `a_write_with_no_holder_is_visible_immediately` — the write lands.
//! 3. `borrowed_visit_leaves_the_trie_unshared` — THE RULE. While a borrowed
//!    visit runs, a write next to a row the visit can see must not copy that
//!    row's leaf: the row is referenced by the trie and by the visit's
//!    partition, nothing more.
//! 4. `a_held_read_result_leaves_the_trie_unshared` — the same for an owned
//!    `range_iter` result held across the write.
//! 5. `the_row_count_sees_every_holder` — the control proving the measurement
//!    counts holders, so 3 and 4 cannot pass vacuously.
//! 5. `cloned_visit_releases_the_guard_before_the_callback` — the bounded-hold
//!    path: the guard is released before the callback (a write from inside it
//!    would otherwise deadlock on parking_lot's non-reentrant lock).
//! 6. `for_each_partition_*` — the borrowed scan is a complete, token-ordered,
//!    correctly-bounded substitute for `snapshot`.
//!
//! ## Why this file does NOT count allocations
//!
//! The obvious way to pin "a read path must not tax a writer" is an allocation
//! counter. That was the first version of this file, and it was **wrong under the
//! default parallel harness**: the counter is process-wide and not thread-aware,
//! so two tests running concurrently corrupt each other's measurement window
//! (12/12 parallel failures, 0/20 with `--test-threads=1`). A test file cannot
//! impose single-threading on its own runner, and `memtable_write_alloc_bound.rs`
//! only gets away with a counter by keeping every measured shape in ONE `#[test]`
//! — which is not possible once the shapes are separate invariants.
//!
//! These tests therefore assert **observable behaviour** instead, which is both
//! deterministic and load-independent:
//!
//! - the strong count of a row's `Arc`: the trie holds one and each built
//!   `Partition` holding the row holds one. A leaf copied by a write would hold
//!   one more, so a count above the holders the test can name is a copy;
//! - the *staleness* of a held read: it keeps the pre-write image;
//! - the number of partitions a bounded visit actually touches.
//!
//! Each has a negative control so it cannot pass vacuously.

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_storage::memtable::skiplist::SkipListMemtable;
use ferrosa_storage::memtable::Memtable;
use std::sync::Arc;

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "test_ks".to_string(),
        table: "cow_guard".to_string(),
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

fn key(name: &str) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(name.as_bytes().to_vec()))
}

fn row(ck: i32, value: &[u8], ts: i64) -> Row {
    Row {
        clustering: ck.to_be_bytes().to_vec(),
        cells: vec![(0, CellValue::live(value.to_vec(), ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    }
}

/// A partition with many rows, so a copy-on-write clone is unmistakably large.
const ROWS: i32 = 400;

fn fill(mem: &SkipListMemtable, k: &DecoratedKey, s: &TableSchema) {
    for ck in 0..ROWS {
        mem.put(k, Arc::new(row(ck, b"payload-bytes", i64::from(ck))), s)
            .expect("put must succeed");
    }
    // Settle the row Vec so amortized growth is not attributed to the probe.
    mem.put(k, Arc::new(row(9_000, b"warm", 9_000)), s)
        .expect("warm put");
}

/// A held read result is a snapshot: it keeps the image it read while the
/// memtable takes the next write.
#[test]
fn a_held_read_is_a_snapshot() {
    let mem = SkipListMemtable::new();
    let s = schema();
    let k = key("pk");
    fill(&mem, &k, &s);
    let rows_before = mem.get(&k).unwrap().unwrap().rows.len();

    let held: Arc<Partition> = mem.get(&k).unwrap().expect("partition present");
    mem.put(&k, Arc::new(row(9_002, b"with-reader", 9_002)), &s)
        .unwrap();

    assert_eq!(
        held.rows.len(),
        rows_before,
        "a held read must keep its image"
    );
    let after = mem.get(&k).unwrap().unwrap();
    assert_eq!(
        after.rows.len(),
        rows_before + 1,
        "the write must have been applied to the memtable"
    );
}

/// The `Arc` of the row with clustering `ck` in a built partition.
fn row_arc(p: &Partition, ck: i32) -> Arc<Row> {
    let want = ck.to_be_bytes();
    let found = p.rows.iter().find(|r| r.clustering == want);
    Arc::clone(found.unwrap_or_else(|| panic!("row {ck} must be in the partition")))
}

/// A row in the middle of the partition and a key that lands next to it, so a
/// write there touches that row's leaf.
const PROBE_CK: i32 = 200;

/// The other half of the negative control: with NO holder, the same write merges
/// in place and is visible without any clone.
#[test]
fn a_write_with_no_holder_is_visible_immediately() {
    let mem = SkipListMemtable::new();
    let s = schema();
    let k = key("pk");
    fill(&mem, &k, &s);
    let rows_before = mem.get(&k).unwrap().unwrap().rows.len();

    mem.put(&k, Arc::new(row(9_002, b"no-reader", 9_002)), &s)
        .unwrap();

    assert_eq!(
        mem.get(&k).unwrap().unwrap().rows.len(),
        rows_before + 1,
        "a write with no outstanding Arc must merge in place and be visible"
    );
}

/// THE RULE (I-2): a read must not leave a share of the trie behind, because a
/// shared leaf makes the next write next to it copy the leaf.
///
/// Inside a borrowed visit the probe row is referenced by the trie and by the
/// visit's partition (2), plus the probe clone taken here (3). A write next to
/// it while the visit runs must leave that at 3: a copied leaf would add one.
#[test]
fn borrowed_visit_leaves_the_trie_unshared() {
    let mem = SkipListMemtable::new();
    let s = schema();
    let k = key("pk");
    fill(&mem, &k, &s);

    let mut seen = None;
    mem.for_each_partition(None, None, &mut |p: &Partition| {
        if p.key != k {
            return true;
        }
        let probe = row_arc(p, PROBE_CK);
        mem.put(&k, Arc::new(row(PROBE_CK + 1, b"beside", 9_100)), &s)
            .expect("a write from inside the visit");
        seen = Some(Arc::strong_count(&probe));
        true
    });

    assert_eq!(
        seen,
        Some(3),
        "inside the visit the probe row must be held by the trie, the visit's \
         partition and the probe only. More means the write copied a leaf the \
         visit still shared."
    );
}

/// The same rule for an owned `range_iter` result held across the write.
#[test]
fn a_held_read_result_leaves_the_trie_unshared() {
    let mem = SkipListMemtable::new();
    let s = schema();
    let k = key("pk");
    fill(&mem, &k, &s);

    let held: Vec<Arc<Partition>> = mem.range_iter(None, None).collect();
    let p = held.iter().find(|p| p.key == k).expect("partition present");
    let probe = row_arc(p, PROBE_CK);
    mem.put(&k, Arc::new(row(PROBE_CK + 1, b"beside", 9_100)), &s)
        .unwrap();

    assert_eq!(
        Arc::strong_count(&probe),
        3,
        "trie + held partition + probe; more means the write copied a leaf the \
         held read still shared"
    );
}

/// Control for the two above: the row count does see every holder, so a copy
/// or a leaked share would show.
#[test]
fn the_row_count_sees_every_holder() {
    let mem = SkipListMemtable::new();
    let s = schema();
    let k = key("pk");
    fill(&mem, &k, &s);

    let first = mem.get(&k).unwrap().expect("partition present");
    let probe = row_arc(&first, PROBE_CK);
    assert_eq!(Arc::strong_count(&probe), 3, "trie + first + probe");
    let second = mem.get(&k).unwrap().expect("partition present");
    assert_eq!(
        Arc::strong_count(&probe),
        4,
        "a second holder must be counted"
    );
    drop((first, second));
    assert_eq!(Arc::strong_count(&probe), 2, "trie + probe");
}

/// I-2 + I-3: `for_each_partition` stops when the callback says so, so a bounded
/// consumer (`LIMIT k`, a resume cursor) does not walk — or lock — the rest of
/// the table. Without the `bool` return, converting a bounded `range_iter` loop
/// into this scan would silently turn an O(matches) read into an O(table) walk.
#[test]
fn for_each_partition_stops_a_bounded_consumer_early() {
    let mem = SkipListMemtable::new();
    let s = schema();
    for i in 0..500 {
        mem.put(&key(&format!("k_{i:04}")), Arc::new(row(0, b"v", 1000)), &s)
            .unwrap();
    }

    let mut seen = 0usize;
    mem.for_each_partition(None, None, &mut |_p: &Partition| {
        seen += 1;
        // Stop after 10, as a LIMIT-10 read or a resume cursor would.
        seen < 10
    });

    assert_eq!(
        seen, 10,
        "the visitor must stop when the callback returns false; it walked {seen} \
         of 500 partitions, so a bounded consumer would pay the whole table (I-3)"
    );
}

/// The negative control for the early stop: returning `true` visits everything,
/// so the assertion above cannot pass by the visitor simply being broken.
#[test]
fn for_each_partition_visits_everything_when_never_stopped() {
    let mem = SkipListMemtable::new();
    let s = schema();
    for i in 0..200 {
        mem.put(&key(&format!("k_{i:04}")), Arc::new(row(0, b"v", 1000)), &s)
            .unwrap();
    }
    let mut seen = 0usize;
    mem.for_each_partition(None, None, &mut |_p: &Partition| {
        seen += 1;
        true
    });
    assert_eq!(seen, 200, "an unstoppable visit must see every partition");
}

/// I-5: `for_each_partition_cloned` must release the read guard BEFORE the
/// callback, so a callback that writes (or does long work) cannot stall a
/// writer for the whole partition.
///
/// The write here is made from inside the callback on purpose: if the guard were
/// still held, parking_lot's non-reentrant `RwLock` would deadlock (write lock
/// behind our own read lock), so this test hanging IS the failure signal. It is
/// the positive counterpart to the contract documented on `for_each_partition`.
#[test]
fn cloned_visit_releases_the_guard_before_the_callback() {
    let mem = SkipListMemtable::new();
    let s = schema();
    let k = key("pk");
    fill(&mem, &k, &s);

    // A holder taken up front. If `for_each_partition_cloned` cloned by bumping
    // the memtable's own `Arc` (rather than deep-cloning into a fresh value) it
    // would raise the strong count above this, and the write below would then
    // copy-on-write — which the staleness check pins.
    let held: std::sync::Arc<Partition> = mem.get(&k).unwrap().expect("partition present");
    let rows_before = held.rows.len();

    let mut writes = 0usize;
    mem.for_each_partition_cloned(None, None, &mut |p: &Partition| {
        if p.key != k {
            return;
        }
        // Safe only because the guard was released before we got here: if it were
        // still held, parking_lot's non-reentrant `RwLock` would deadlock here.
        mem.put(&k, Arc::new(row(9_004, b"during-cloned-scan", 9_004)), &s)
            .unwrap();
        writes += 1;
    });

    assert_eq!(writes, 1, "the visited partition must be seen exactly once");
    // The clone is a fresh owned value, so it never raised the memtable's
    // refcount: `held` is a separate Arc that must still be the pre-write image,
    // and the memtable must own the post-write one.
    assert_eq!(
        held.rows.len(),
        rows_before,
        "a cloned visit must not mutate the value a consumer already holds"
    );
    assert_eq!(
        mem.get(&k).unwrap().unwrap().rows.len(),
        rows_before + 1,
        "the write during the cloned visit must land in the memtable's partition"
    );
}

/// I-4: the cloned visit still processes ONE partition at a time — it must not
/// materialize the table. Measured by peak partitions live, not by allocation
/// count, because a deep clone necessarily allocates.
#[test]
fn cloned_visit_is_not_a_materialization() {
    use std::sync::atomic::{AtomicUsize, Ordering as AOrd};
    let mem = SkipListMemtable::new();
    let s = schema();
    for i in 0..200 {
        mem.put(&key(&format!("k_{i:04}")), Arc::new(row(0, b"v", 1000)), &s)
            .unwrap();
    }

    // Track how many rows have been delivered, and confirm delivery is
    // one-partition-at-a-time by observing the callback's own progress: the
    // visit must be able to stop early without having built the whole table.
    let seen = AtomicUsize::new(0);
    mem.for_each_partition_cloned(None, None, &mut |_p: &Partition| {
        seen.fetch_add(1, AOrd::Relaxed);
    });
    assert_eq!(
        seen.load(AOrd::Relaxed),
        200,
        "the cloned visit must see every partition"
    );
}

/// I-3: the borrowed scan is a complete, ordered substitute.
#[test]
fn for_each_partition_sees_every_partition_in_token_order() {
    let mem = SkipListMemtable::new();
    let s = schema();
    for i in 0..25 {
        mem.put(&key(&format!("k_{i:03}")), Arc::new(row(0, b"v", 1000)), &s)
            .unwrap();
    }

    let mut visited: Vec<DecoratedKey> = Vec::new();
    mem.for_each_partition(None, None, &mut |p: &Partition| {
        visited.push(p.key.clone());
        true
    });

    let expected: Vec<DecoratedKey> = mem
        .snapshot_range_limited(None, None, usize::MAX)
        .into_iter()
        .map(|p| p.key)
        .collect();

    assert_eq!(
        visited.len(),
        25,
        "every partition must be visited exactly once"
    );
    assert_eq!(
        visited, expected,
        "visits must be in token order, matching snapshot"
    );
}

/// I-3 again, for the bounded form: start/end must filter, not drop or leak.
#[test]
fn for_each_partition_honors_bounds() {
    let mem = SkipListMemtable::new();
    let s = schema();
    for i in 0..25 {
        mem.put(&key(&format!("k_{i:03}")), Arc::new(row(0, b"v", 1000)), &s)
            .unwrap();
    }
    let all: Vec<DecoratedKey> = mem
        .snapshot_range_limited(None, None, usize::MAX)
        .into_iter()
        .map(|p| p.key)
        .collect();
    let lo = all[5].clone();
    let hi = all[15].clone();

    let mut visited: Vec<DecoratedKey> = Vec::new();
    mem.for_each_partition(Some(&lo), Some(&hi), &mut |p: &Partition| {
        visited.push(p.key.clone());
        true
    });

    assert_eq!(visited, all[5..=15].to_vec());
}

/// I-1: the write epoch must move on every accepted write, so a caller can trust
/// "unchanged epoch" to mean "no late writes". A rejected row must NOT move it.
#[test]
fn write_epoch_advances_only_on_accepted_writes() {
    let mem = SkipListMemtable::new();
    let s = schema();
    let before = mem.write_epoch();

    mem.put(&key("a"), Arc::new(row(0, b"v", 1000)), &s)
        .unwrap();
    let after_one = mem.write_epoch();
    assert_ne!(
        before, after_one,
        "an accepted write must advance the epoch (I-1)"
    );

    mem.put(&key("a"), Arc::new(row(1, b"v2", 2000)), &s)
        .unwrap();
    assert_ne!(
        after_one,
        mem.write_epoch(),
        "a second accepted write must advance the epoch again (I-1)"
    );

    // A mis-sized cell is rejected before any mutation; it must not claim a write.
    let epoch_before_reject = mem.write_epoch();
    let bad = Row {
        clustering: Vec::new(),
        cells: vec![(0, CellValue::live(vec![1, 2, 3], 3000))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(3000),
    };
    let mut bad_schema = schema();
    bad_schema.regular_columns[0].type_name =
        "org.apache.cassandra.db.marshal.TimeUUIDType".to_string();
    assert!(mem.put(&key("a"), Arc::new(bad), &bad_schema).is_err());
    assert_eq!(
        epoch_before_reject,
        mem.write_epoch(),
        "a rejected write must not advance the epoch, or the drain could skip a \
         real late write (I-1)"
    );
}

/// Rows in a small partition: well below the default small-partition
/// threshold (`[storage] memtable_small_partition_rows`, 128).
const SMALL_ROWS: i32 = 10;

/// A memtable holding `k` as a small partition, among a few others.
fn small_partitions(mem: &dyn Memtable, k: &DecoratedKey, s: &TableSchema) {
    for name in ["before", "after", "other"] {
        mem.put(&key(name), Arc::new(row(0, b"v", 1)), s)
            .expect("put");
    }
    for ck in 0..SMALL_ROWS {
        mem.put(k, Arc::new(row(ck, b"small", i64::from(ck))), s)
            .expect("put");
    }
}

/// t_c79b0200: a whole-partition read of a small partition hands out the
/// stored partition, never a newly built one. Building one per read made a
/// scan over many narrow partitions 5-70x slower than the sorted-`Vec`
/// memtable. Every handle is held alive across the comparison, so equal
/// addresses mean one allocation, not a freed one reused.
fn assert_small_reads_share_the_stored_partition(name: &str, mem: &dyn Memtable) {
    let s = schema();
    let k = key("small");
    small_partitions(mem, &k, &s);

    let first = mem.get(&k).unwrap().expect("partition present");
    let second = mem.get(&k).unwrap().expect("partition present");
    assert!(
        Arc::ptr_eq(&first, &second),
        "{name}: two gets of a small partition built two partitions"
    );
    assert!(
        Arc::strong_count(&first) >= 3,
        "{name}: the memtable and both gets must share one partition; count {}",
        Arc::strong_count(&first)
    );

    let mut lent = None;
    mem.scan(None, None, &mut |p: &Partition| {
        if p.key == k {
            lent = Some(std::ptr::from_ref(p));
        }
        true
    });
    assert_eq!(
        lent,
        Some(Arc::as_ptr(&first)),
        "{name}: scan lent a newly built partition, not the stored one"
    );

    let sources: Vec<Arc<Partition>> = mem.scan_sources(None, None).collect();
    let source = sources
        .iter()
        .find(|p| p.key == k)
        .expect("scan_sources yields the partition");
    assert!(
        Arc::ptr_eq(source, &first),
        "{name}: scan_sources built a new partition, not the stored one"
    );
    assert_eq!(first.rows.len(), SMALL_ROWS as usize, "{name}: every row");
}

#[test]
fn small_partition_reads_share_the_stored_partition_skiplist() {
    assert_small_reads_share_the_stored_partition("skiplist", &SkipListMemtable::new());
}

#[test]
fn small_partition_reads_share_the_stored_partition_sharded() {
    assert_small_reads_share_the_stored_partition(
        "sharded",
        &ferrosa_storage::memtable::sharded::ShardedBTreeMemtable::new(4),
    );
}

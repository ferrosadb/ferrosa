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

//! Memtable backed by `crossbeam_skiplist::SkipMap`.
//!
//! # Concurrency model
//!
//! The **index** is lock-free: `SkipMap` gives concurrent iteration and lookup,
//! so reads and scans (`get`, `range_iter`) never block a writer and never
//! materialize. The **per-partition value** is guarded by a `parking_lot::RwLock`
//! so a write can merge a row into the partition **in place**.
//!
//! # Why an in-place merge (and not CAS-publish a new partition)
//!
//! This memtable previously published each merged partition through an
//! `arc_swap::ArcSwap`, re-writing the whole partition per row:
//!
//! 1. `get_or_insert_with()` inserts an empty partition if the key is new.
//! 2. A CAS loop `clone()`s the whole partition, merges one row, and swaps in a
//!    fresh `Arc`.
//!
//! `arc_swap` offers no `DerefMut` on its guard, so CAS-publishing a changed
//! value *requires* building a new value — the clone is structural, one deep
//! clone plus a fresh `Arc` per write, and it walks every row twice to re-size
//! the partition. That is O(rows-in-partition) per write, so filling one
//! partition is O(N^2). On a live node replaying a commit log it dominated:
//! 52% of wall time in `Arc<Partition>::drop_slow` -> jemalloc free, ~95% CPU for
//! 18+ minutes with no progress and no CQL listener (replay is a barrier).
//! Measured: 1000 writes into a growing partition cost 2,109,500 allocations
//! (~2109/write), and the cost grew as the partition grew.
//!
//! The merge is done in place instead, exactly as `ShardedBTreeMemtable::put`
//! does (`Arc::make_mut` + `merge_row_into_partition`). The lock is held only
//! for the merge of one row; `SkipMap::insert` is lock-free, so distinct
//! partitions never contend, and a same-partition CAS retry loop is replaced by
//! a short critical section. Readers (`get`) clone the `Arc` under a read lock
//! and release it immediately.
//!
//! Atomic merge: `super::sharded::merge_row_into_partition` only mutates the
//! partition after both rows are validated (see
//! `normalize_collection_rows_for_merge`, which parses every blob first and
//! applies second), so a rejected row leaves the partition exactly as it was.
//! The `validate_row_against_schema` guard runs before the lock is taken.
//!
//! See `ferrosa-storage/tests/memtable_write_alloc_bound.rs` for the regression
//! guard: writes to an existing partition must not allocate per write.
//!
//! # Point index
//!
//! Optionally (`with_point_index(true)`; the store follows `[storage]
//! memtable_point_index`, default off), beside the skiplist sits a token-keyed
//! hash index
//! (`point_index::PointIndex`) that maps each partition to the same
//! `PartitionSlot` the skiplist node holds. A point `put` or `get` on a
//! partition already in the memtable looks it up there and never walks the
//! skiplist; a `get` of a key the memtable does not hold misses there too.
//! The skiplist stays the ordered structure: flush, scans and token-ordered
//! iteration read only it. A `put` that finds no entry walks the skiplist,
//! links the partition (I-H1: skiplist first), publishes it in the index, and
//! only then merges its row (I-H2), so a point read that misses the index is
//! ordered before every row of that partition. The invariants are spelled out
//! in the `point_index` module.

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::Arc;

use crossbeam_skiplist::SkipMap;
use parking_lot::RwLock;

use ferrosa_common::key::DecoratedKey;
use ferrosa_common::schema::TableSchema;
use ferrosa_common::Result;
use ferrosa_sstable::types::{DeletionTime, Partition, Row};

use super::mem_partition::MemPartition;

use super::point_index::{Lookup, PartitionSlot, PointIndex};
use super::Memtable;

// Only an indexed partition needs a second owner. Otherwise the skiplist
// entry itself keeps the lock alive, including while a reader waits.
type DirectSlot = RwLock<MemPartition>;
enum Slots {
    Trie(super::partition_trie::Index),
    Direct(SkipMap<DecoratedKey, DirectSlot>),
    Indexed(SkipMap<DecoratedKey, PartitionSlot>, PointIndex),
}
enum Slot<'a> {
    Trie(super::partition_trie::Handle),
    Direct(crossbeam_skiplist::map::Entry<'a, DecoratedKey, DirectSlot>),
    Shared(PartitionSlot),
}
impl std::ops::Deref for Slot<'_> {
    type Target = DirectSlot;
    fn deref(&self) -> &DirectSlot {
        match self {
            Self::Trie(slot) => slot,
            Self::Direct(entry) => entry.value(),
            Self::Shared(slot) => slot,
        }
    }
}

impl Slots {
    // Filter before locking. Exactly one iterator is present, in key order.
    fn scan<'a>(
        &'a self,
        include: impl Fn(&DecoratedKey) -> bool + 'a,
    ) -> impl Iterator<Item = Slot<'a>> + 'a {
        let (direct, shared, trie) = match self {
            Self::Trie(tree) => (None, None, Some(tree.entries())),
            Self::Direct(map) => (Some(map), None, None),
            Self::Indexed(map, _) => (None, Some(map), None),
        };
        let mut trie = trie;
        let mut direct = direct.map(SkipMap::iter);
        let mut shared = shared.map(SkipMap::iter);
        std::iter::from_fn(move || {
            if let Some(iter) = &mut trie {
                iter.find(|(k, _)| include(k)).map(|(_, v)| Slot::Trie(v))
            } else if let Some(iter) = &mut direct {
                iter.find(|e| include(e.key())).map(Slot::Direct)
            } else {
                shared
                    .as_mut()?
                    .find(|e| include(e.key()))
                    .map(|e| Slot::Shared(e.value().clone()))
            }
        })
    }
}

/// Ordered partitions with optional shared slots for the point index.
pub struct SkipListMemtable {
    slots: Slots,
    size: Arc<AtomicUsize>,
    count: AtomicUsize,
    /// Smallest timestamp of anything accepted by `put` (`i64::MAX` when empty).
    min_ts: AtomicI64,
    /// Every accepted `put`, so a reader can tell in O(1) whether anything was
    /// written since it looked (see [`Memtable::write_epoch`]).
    write_epoch: AtomicUsize,
    /// Set (before the insert) by the first `put` under the reserved
    /// table-tombstone key. Every partition read also probes that key
    /// (`TableStore::table_deletion`), and a skiplist search costs a cache miss
    /// per level whether or not the key is present, so `get` answers the probe
    /// from this flag while no truncate has reached this memtable.
    table_tombstone_written: AtomicBool,
    /// Clustered rows a partition holds as a sorted `Vec` before it converts
    /// to the row trie (`[storage] memtable_small_partition_rows`).
    small_rows: usize,
    /// Skiplist searches made (`get` and the insert path), so tests can count
    /// the index walks an operation costs.
    #[cfg(test)]
    searches: AtomicUsize,
}

/// Heap bytes a partition costs before it holds a row, beyond what the empty
/// `MemPartition` itself reports ([`MemPartition::heap_bytes`]: its key's
/// bytes, charged once since the node's key, the partition's and the point
/// index's are clones sharing them, and its stored `Arc<Partition>`): the
/// locked partition (inline unless the point index shares an Arc), and
/// the skip-list node, which stores the key handle, reference count
/// and height, and its tower. Tower height is geometric with ratio one half,
/// so a node carries two links on average. The point index's table is charged
/// separately, by the bytes it actually grows ([`PointIndex::publish`]).
fn new_partition_bytes(empty_partition: usize, indexed: bool) -> usize {
    const MEAN_TOWER_LINKS: usize = 2;
    let slot = std::mem::size_of::<DirectSlot>()
        + if indexed {
            super::sharded::ARC_HEADER_BYTES + std::mem::size_of::<PartitionSlot>()
        } else {
            0
        };
    let node =
        std::mem::size_of::<DecoratedKey>() + (1 + MEAN_TOWER_LINKS) * std::mem::size_of::<usize>();
    empty_partition + slot + node
}

impl SkipListMemtable {
    /// A memtable without the point index: every point operation walks the
    /// skiplist. This is the default (`[storage] memtable_point_index`).
    pub fn new() -> Self {
        Self::with_point_index(false)
    }

    /// A memtable with the point index on or off. The store picks this once per
    /// memtable from `[storage] memtable_point_index`
    /// (`FERROSA_MEMTABLE_POINT_INDEX`); a live memtable never changes mode.
    pub fn with_point_index(enabled: bool) -> Self {
        Self::from_slots(if enabled {
            Slots::Indexed(SkipMap::new(), PointIndex::new())
        } else {
            Slots::Direct(SkipMap::new())
        })
    }

    fn from_slots(slots: Slots) -> Self {
        Self {
            slots,
            size: Arc::default(),
            count: AtomicUsize::new(0),
            min_ts: AtomicI64::new(i64::MAX),
            write_epoch: AtomicUsize::new(0),
            table_tombstone_written: AtomicBool::new(false),
            small_rows: super::DEFAULT_SMALL_PARTITION_ROWS,
            #[cfg(test)]
            searches: AtomicUsize::new(0),
        }
    }

    /// Experimental ordered partition directory. Only explicit callers select
    /// it while allocation, throughput and contention are being evaluated.
    pub fn with_partition_trie() -> Self {
        Self::from_slots(Slots::Trie(super::partition_trie::Index::new()))
    }

    /// This memtable with partitions held as a sorted `Vec` up to `rows`
    /// clustered rows (`[storage] memtable_small_partition_rows`; see
    /// `memtable::mem_partition`). The store sets it once per memtable.
    #[must_use]
    pub fn with_small_partition_rows(mut self, rows: usize) -> Self {
        self.small_rows = rows;
        self
    }

    /// Skiplist searches made so far (tests only).
    #[cfg(test)]
    pub(crate) fn skiplist_walks(&self) -> usize {
        self.searches.load(Ordering::Relaxed)
    }

    /// Count one skiplist search (tests only).
    #[inline]
    fn note_search(&self) {
        #[cfg(test)]
        self.searches.fetch_add(1, Ordering::Relaxed);
    }

    /// `true` when `key` is the reserved table-tombstone key and no `put` has
    /// ever written it here, so a lookup is known to miss without a search.
    /// The token is compared first: it is inline and almost always differs.
    #[inline]
    fn is_unwritten_table_tombstone(&self, key: &DecoratedKey) -> bool {
        let tombstone = crate::table_tombstone::table_tombstone_key_ref();
        key.token == tombstone.token
            && crate::table_tombstone::is_table_tombstone_key(key)
            && !self.table_tombstone_written.load(Ordering::Acquire)
    }

    /// `key`'s partition handle, creating the partition if this memtable has
    /// none. A partition already published in the point index costs no
    /// skiplist walk. Otherwise one walk (`get_or_insert_with`) finds or links
    /// the node, and the handle is published in the index before the caller
    /// merges a row into it (I-H1, I-H2 in `point_index`). Every writer that
    /// came through the skiplist publishes, not only the one that created the
    /// node: a second writer can find the node before its creator has
    /// published it, and must not return with its row unreachable by a point
    /// read. Publishing an already-published key is a no-op (I-H3).
    fn slot_for_write(&self, key: &DecoratedKey, schema: &TableSchema) -> Result<Slot<'_>> {
        let mut initial = 0;
        let mut make = || {
            let empty = MemPartition::for_schema(key.clone(), schema, self.small_rows);
            // A racing writer can grow the slot as soon as it is linked.
            initial =
                new_partition_bytes(empty.heap_bytes(), matches!(self.slots, Slots::Indexed(..)));
            RwLock::new(empty)
        };
        let (slot, mut grown) = match &self.slots {
            Slots::Trie(index) => {
                let (s, n) = index.insert(key, schema, self.small_rows)?;
                (Slot::Trie(s), n)
            }
            Slots::Direct(map) => {
                self.note_search();
                (Slot::Direct(map.get_or_insert_with(key.clone(), make)), 0)
            }
            Slots::Indexed(map, point) => {
                if let Lookup::Hit(slot) = point.lookup(key) {
                    return Ok(Slot::Shared(slot));
                }
                self.note_search();
                let entry = map.get_or_insert_with(key.clone(), || Arc::new(make()));
                let grown = point.publish(key, entry.value());
                (Slot::Shared(Arc::clone(entry.value())), grown)
            }
        };
        grown += initial;
        if grown > 0 {
            self.size.fetch_add(grown, Ordering::Relaxed);
        }
        Ok(slot)
    }

    /// Read a flat snapshot outside the lock. Clustered rows retain their
    /// existing locking and materialization rules.
    ///
    /// A resident-only read (`read_scope`) does not wait for a writer's row
    /// merge: it refuses with `MemtableBusy`, except off the runtime worker
    /// (CPU hand-off pool), where it waits for the writer's single merge. It
    /// also refuses a partition past the resident row budget before `read`
    /// runs.
    fn read_partition<R>(
        &self,
        key: &DecoratedKey,
        read: impl FnOnce(&MemPartition) -> R,
    ) -> Result<Option<R>> {
        self.read_slot(key, true, read)
    }

    // A whole-partition get must publish its lazy image on the resident
    // slot. Other flat reads can release the guard before invoking the reader.
    fn read_slot<R>(
        &self,
        key: &DecoratedKey,
        snapshot: bool,
        read: impl FnOnce(&MemPartition) -> R,
    ) -> Result<Option<R>> {
        if self.is_unwritten_table_tombstone(key) {
            return Ok(None);
        }
        let Some(slot) = self.slot_for_read(key)? else {
            return Ok(None);
        };
        let scoped = ferrosa_common::read_scope::active();
        let guard = if !scoped || ferrosa_common::read_scope::waits_for_locks() {
            slot.read()
        } else {
            slot.try_read().ok_or_else(|| {
                ferrosa_common::read_scope::refuse(
                    ferrosa_common::read_scope::ReadRefusal::MemtableBusy,
                )
            })?
        };
        let part = &*guard;
        if scoped {
            ferrosa_common::read_scope::check_memtable_rows(part.row_count())?;
        }
        if let Some(snapshot) = snapshot.then(|| part.flat_snapshot()).flatten() {
            drop(guard);
            return Ok(Some(read(&snapshot)));
        }
        Ok(Some(read(part)))
    }

    /// `key`'s partition handle for a read, or `None` when the memtable holds
    /// no row for it. The point index answers both a hit and an absent token
    /// without a walk (an absent token is authoritative by I-H2); only a token
    /// owned by a colliding key, or the skiplist-only reference, walks.
    fn slot_for_read(&self, key: &DecoratedKey) -> Result<Option<Slot<'_>>> {
        Ok(match &self.slots {
            Slots::Trie(index) => index.get(key)?.map(Slot::Trie),
            Slots::Direct(map) => {
                self.note_search();
                map.get(key).map(Slot::Direct)
            }
            Slots::Indexed(map, point) => match point.lookup(key) {
                Lookup::Hit(slot) => Some(Slot::Shared(slot)),
                Lookup::Absent => None,
                Lookup::Collision => {
                    self.note_search();
                    map.get(key)
                        .map(|entry| Slot::Shared(Arc::clone(entry.value())))
                }
            },
        })
    }
}

impl Default for SkipListMemtable {
    fn default() -> Self {
        Self::new()
    }
}

impl Slot<'_> {
    // Keep uncached scan images transient. Wide partitions
    // only pin the trie root under lock and materialize outside the guard.
    fn image(&self, size: &Arc<AtomicUsize>) -> Arc<Partition> {
        let guard = self.read();
        if let Some(view) = guard.flat_scan_view() {
            return view;
        }
        let snapshot = guard.clone();
        drop(guard);
        snapshot.into_partition(size)
    }
}

impl Memtable for SkipListMemtable {
    fn put(&self, key: &DecoratedKey, row: Arc<Row>, schema: &TableSchema) -> Result<()> {
        // Fail-loud guard: reject mis-sized cells before they reach the
        // memtable (mirrors the check in `ShardedBTreeMemtable::put`). Runs
        // before any lock is taken, so a rejected row never mutates the table.
        super::validate_row_against_schema(&row, schema)?;
        // Lowered before the row is visible; see `ShardedBTreeMemtable::put`.
        super::record_min_timestamp(&self.min_ts, &row);

        // Raise the table-tombstone flag before the key can become visible, so
        // a reader that sees the entry has also seen the flag (see `get`).
        if crate::table_tombstone::is_table_tombstone_key(key) {
            self.table_tombstone_written.store(true, Ordering::Release);
        }
        // Published in the point index before the row lands (I-H2).
        let slot = self.slot_for_write(key, schema)?;

        // Merge the row IN PLACE under the per-partition write lock. `Arc::make_mut`
        // reuses the partition's buffer when this memtable holds the only `Arc`
        // (the common case: readers clone the `Arc` only briefly), so an
        // existing partition is not re-written per row. Holding only this
        // partition's lock — never the map's — keeps distinct partitions
        // independent and contention short. This is what removes the O(N)
        // clone-per-write that made filling a partition O(N^2); see module docs.
        let mut guard = slot.write();
        let was_empty = guard.has_no_rows();

        // The merge returns the size change of the rows it touched; re-walking
        // the whole partition before and after made every write O(N) and a
        // replay of one partition O(N^2) (t_32b6670b).
        let delta = guard.upsert(row, schema)?;

        // Record the write only after it is in the partition, so a rejected row
        // cannot make a reader believe something landed (I-1: the epoch must be
        // exact in the conservative direction — never skip a real late write).
        self.write_epoch.fetch_add(1, Ordering::Release);

        super::sharded::apply_size_delta(&self.size, delta);
        if was_empty {
            self.count.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    fn get(&self, key: &DecoratedKey) -> Result<Option<Arc<Partition>>> {
        self.read_slot(key, false, |p| p.partition(&self.size))
    }

    fn partition_deletion(&self, key: &DecoratedKey) -> Result<Option<DeletionTime>> {
        self.read_partition(key, MemPartition::deletion)
    }

    fn get_row(&self, key: &DecoratedKey, clustering: &[u8]) -> Result<Option<Partition>> {
        self.read_partition(key, |partition| partition.get_row(clustering))?
            .transpose()
            .map(Option::flatten)
    }

    fn read_slice(
        &self,
        key: &DecoratedKey,
        slice: super::RowSlice<'_>,
    ) -> Result<Option<Partition>> {
        self.read_partition(key, |partition| partition.read_slice(slice))?
            .transpose()
    }

    fn read_range(
        &self,
        key: &DecoratedKey,
        range: &ferrosa_common::RowRange,
        direction: ferrosa_sstable::reader::RowDirection,
        limit: std::num::NonZeroUsize,
    ) -> Result<Option<ferrosa_sstable::reader::RangeSlice>> {
        self.read_partition(key, |partition| {
            partition.read_range(range, direction, limit)
        })?
        .transpose()
    }

    fn snapshot(&self) -> Vec<Partition> {
        // SkipMap iterates in key order (DecoratedKey: token then key bytes).
        self.slots
            .scan(|_| true)
            .map(|p| {
                let held = p.read().clone();
                held.to_partition()
            })
            .collect()
    }

    fn snapshot_range_limited(
        &self,
        start: Option<&DecoratedKey>,
        end: Option<&DecoratedKey>,
        limit: usize,
    ) -> Vec<Partition> {
        self.slots
            .scan(|key| start.is_none_or(|s| key >= s) && end.is_none_or(|e| key <= e))
            .take(limit)
            .map(|p| {
                let held = p.read().clone();
                held.to_partition()
            })
            .collect()
    }

    fn range_iter<'a>(
        &'a self,
        start: Option<&DecoratedKey>,
        end: Option<&DecoratedKey>,
    ) -> Box<dyn Iterator<Item = Arc<Partition>> + Send + 'a> {
        // Clone the bounds so the returned iterator owns its filter
        // predicate state — `&DecoratedKey` doesn't live long enough
        // for the iterator's lifetime.
        let start = start.cloned();
        let end = end.cloned();
        Box::new(
            self.slots
                .scan(move |key| {
                    start.as_ref().is_none_or(|s| key >= s) && end.as_ref().is_none_or(|e| key <= e)
                })
                // Take the partition under its lock (O(1): the row trie is
                // shared) and build the `Partition` after releasing it.
                .map(|entry| entry.image(&self.size)),
        )
    }

    fn size_bytes(&self) -> usize {
        self.size.load(Ordering::Relaxed)
    }
    fn partition_count(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    /// Read-only scan with a borrowed partition.
    ///
    /// Each partition is taken under its read lock as an O(1) clone of its
    /// `MemPartition` (the row trie is shared), the lock is released, and the
    /// `Partition` is built and lent to `f`. A concurrent write to that
    /// partition never waits for `f`, and while the clone is alive it copies
    /// only the trie nodes on its own path (at most `row_trie::LEAF_CAP` rows
    /// per level), never the partition: the O(rows) copy-on-write of a held
    /// `Arc<Partition>` (the t512 regression) cannot happen.
    fn for_each_partition(
        &self,
        start: Option<&DecoratedKey>,
        end: Option<&DecoratedKey>,
        f: &mut dyn FnMut(&Partition) -> bool,
    ) {
        // Compare bounds by reference.
        let in_range =
            |key: &DecoratedKey| start.is_none_or(|s| key >= s) && end.is_none_or(|e| key <= e);
        for entry in self.slots.scan(in_range) {
            let partition = entry.image(&self.size);
            if !f(&partition) {
                return;
            }
        }
    }

    /// Owned-copy scan for callbacks that do real work per row (the fulltext
    /// index build). The same as [`Memtable::for_each_partition`] here: every
    /// partition is already taken under its lock in O(1) and built after the
    /// lock is released.
    fn for_each_partition_cloned(
        &self,
        start: Option<&DecoratedKey>,
        end: Option<&DecoratedKey>,
        f: &mut dyn FnMut(&Partition),
    ) {
        let in_range =
            |key: &DecoratedKey| start.is_none_or(|s| key >= s) && end.is_none_or(|e| key <= e);
        for entry in self.slots.scan(in_range) {
            let held = entry.read().clone();
            let owned = held.to_partition();
            f(&owned);
        }
    }

    /// Every accepted `put` on this memtable; see [`Memtable::write_epoch`].
    fn write_epoch(&self) -> u64 {
        self.write_epoch.load(Ordering::Acquire) as u64
    }

    fn min_timestamp(&self) -> i64 {
        self.min_ts.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::cell::CellValue;
    use ferrosa_common::key::{DecoratedKey, PartitionKey};
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo};

    fn test_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_table".to_string(),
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

    fn make_key(s: &str) -> DecoratedKey {
        DecoratedKey::new(PartitionKey::new(s.as_bytes().to_vec()))
    }

    fn make_row(column_index: u16, value: &[u8], timestamp: i64) -> Row {
        Row {
            clustering: vec![],
            cells: vec![(column_index, CellValue::live(value.to_vec(), timestamp))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
        }
    }

    #[test]
    fn put_then_get() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        let key = make_key("pk1");
        let row = Arc::new(make_row(0, b"hello", 1000));
        mem.put(&key, Arc::clone(&row), &schema).unwrap();
        let result = mem.get(&key).unwrap();
        assert!(result.is_some());
        let partition = result.unwrap();
        assert!(Arc::ptr_eq(&partition.rows[0], &row));
        assert_eq!(
            partition.rows[0].cells[0].1.value.as_deref(),
            Some(b"hello".as_slice())
        );
    }

    #[test]
    fn published_flat_view_charged_once_and_retired_on_update() {
        let mem = SkipListMemtable::new();
        let key = make_key("cache");
        let schema = test_schema();
        mem.put(&key, Arc::new(make_row(0, b"one", 1)), &schema)
            .unwrap();
        let before = mem.size_bytes();
        let one = mem.get(&key).unwrap().unwrap();
        let cached = mem.size_bytes();
        assert!(cached > before);
        let again = mem.get(&key).unwrap().unwrap();
        assert!(Arc::ptr_eq(&one, &again));
        assert_eq!(mem.size_bytes(), cached);
        mem.put(&key, Arc::new(make_row(0, b"two", 2)), &schema)
            .unwrap();
        assert_eq!(mem.size_bytes(), before);
        let two = mem.get(&key).unwrap().unwrap();
        assert_eq!(cell_value(&one), b"one");
        assert_eq!(cell_value(&two), b"two");
        assert_eq!(mem.size_bytes(), cached);
    }

    #[test]
    fn published_flat_reader_can_hold_an_old_root_across_a_write() {
        let table = SkipListMemtable::new();
        let key = make_key("versions");
        let schema = test_schema();
        table
            .put(&key, Arc::new(make_row(0, b"old", 1)), &schema)
            .unwrap();
        std::thread::scope(|scope| {
            table
                .read_partition(&key, |old| {
                    let (tx, rx) = std::sync::mpsc::channel();
                    let table = &table;
                    let key = &key;
                    let schema = &schema;
                    scope.spawn(move || {
                        table
                            .put(key, Arc::new(make_row(0, b"new", 2)), schema)
                            .unwrap();
                        let _ = tx.send(());
                    });
                    rx.recv_timeout(std::time::Duration::from_secs(2))
                        .expect("reader held up publication");
                    assert_eq!(cell_value(&old.partition(&table.size)), b"old");
                })
                .unwrap()
                .unwrap();
        });
        assert_eq!(cell_value(&table.get(&key).unwrap().unwrap()), b"new");
    }

    #[test]
    fn published_flat_concurrent_partial_updates_keep_all_columns() {
        let table = SkipListMemtable::with_point_index(true);
        let key = make_key("race");
        let schema = wide_schema(8);
        let gate = std::sync::Barrier::new(8);
        std::thread::scope(|scope| {
            for col in 0..8u16 {
                let (table, key, schema, gate) = (&table, &key, &schema, &gate);
                scope.spawn(move || {
                    gate.wait();
                    for ts in 1..=100 {
                        table
                            .put(key, Arc::new(make_row(col, &[col as u8], ts)), schema)
                            .unwrap();
                    }
                });
            }
        });
        let image = table.get(&key).unwrap().unwrap();
        assert_eq!(image.rows[0].cells.len(), 8);
        assert!(image.rows[0].cells.iter().all(|(_, c)| c.timestamp == 100));
        assert_eq!(table.write_epoch(), 800);
        assert_eq!(table.partition_count(), 1);
    }

    /// t_2aa63e9e: inline, a writer-held partition lock refuses
    /// (`memtable_busy`); on the CPU hand-off pool the same read waits for the
    /// writer and finishes instead of refusing forever.
    #[test]
    fn a_busy_partition_refuses_inline_and_is_waited_for_off_the_worker() {
        use ferrosa_common::read_scope::{self, ReadBudget, ReadRefusal};
        let mem = Arc::new(SkipListMemtable::new());
        let key = make_key("busy");
        mem.put(&key, Arc::new(make_row(0, b"v", 1)), &test_schema())
            .unwrap();
        let entry = mem.slot_for_read(&key).unwrap().expect("written");
        let writer = entry.write();

        let (_, refused) = read_scope::resident_only(ReadBudget::default(), || mem.get(&key));
        assert_eq!(refused, Some(ReadRefusal::MemtableBusy));

        let reader = {
            let mem = Arc::clone(&mem);
            let key = key.clone();
            std::thread::spawn(move || read_scope::resident_only_off_worker(|| mem.get(&key)))
        };
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(
            !reader.is_finished(),
            "the off-worker read must wait for the writer"
        );
        drop(writer);
        let (result, refused) = reader.join().unwrap();
        assert_eq!(refused, None);
        assert!(result.unwrap().is_some());
    }

    /// Every partition read probes the reserved table-tombstone key
    /// (`TableStore::table_deletion`). On a memtable no truncate has reached,
    /// that probe must not walk the skiplist: the lab profile of 2026-12-11 put
    /// the walk at 0.3% of node CPU, a cache miss per level for a key that is
    /// never there.
    #[test]
    fn the_table_tombstone_probe_does_not_search_a_memtable_without_one() {
        // Without the point index (the default): with it, the probe's absent
        // token would also miss without a walk, so the flag's own
        // short-circuit is pinned where it is the only thing that avoids the
        // search.
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        for i in 0..1000 {
            mem.put(
                &make_key(&format!("k{i}")),
                Arc::new(make_row(0, b"v", 1)),
                &schema,
            )
            .unwrap();
        }
        let tombstone = crate::table_tombstone::table_tombstone_key_ref();
        let before = mem.searches.load(Ordering::Relaxed);
        assert!(mem.get(tombstone).unwrap().is_none());
        let walked = mem.searches.load(Ordering::Relaxed) - before;
        assert_eq!(
            walked, 0,
            "the table-tombstone probe searched the skiplist {walked} time(s) on a \
             memtable that never held the key"
        );

        // An ordinary key still searches, once.
        let before = mem.searches.load(Ordering::Relaxed);
        assert!(mem.get(&make_key("k7")).unwrap().is_some());
        assert_eq!(mem.searches.load(Ordering::Relaxed) - before, 1);
    }

    /// t_29273513: a write that creates a partition walks the skiplist once.
    /// The lab profile of 2026-12-14 put the skiplist walk (`try_pin_loop`,
    /// `insert_internal`) at 3.3% of node CPU under `put`; a write that created
    /// a partition paid a lookup that missed and then a second walk to insert.
    /// A write to an existing partition walks it zero times (t_dc47a388, see
    /// `a_point_op_on_an_existing_partition_does_not_walk_the_skiplist`).
    #[test]
    fn a_put_that_creates_a_partition_walks_the_skiplist_once() {
        let mem = SkipListMemtable::with_point_index(true);
        let schema = test_schema();
        for i in 0..1000 {
            mem.put(
                &make_key(&format!("k{i}")),
                Arc::new(make_row(0, b"v", 1)),
                &schema,
            )
            .unwrap();
        }

        let before = mem.searches.load(Ordering::Relaxed);
        mem.put(&make_key("new"), Arc::new(make_row(0, b"v", 2)), &schema)
            .unwrap();
        let created = mem.searches.load(Ordering::Relaxed) - before;

        let before = mem.searches.load(Ordering::Relaxed);
        mem.put(&make_key("k7"), Arc::new(make_row(0, b"w", 2)), &schema)
            .unwrap();
        let existing = mem.searches.load(Ordering::Relaxed) - before;

        assert_eq!(
            (created, existing),
            (1, 0),
            "skiplist walks per put (creating a partition, existing partition): \
             ({created}, {existing}); a new partition walks once, an existing one \
             is found in the point index"
        );
        // Both writes landed.
        assert_eq!(mem.partition_count(), 1001);
        let k7 = mem.get(&make_key("k7")).unwrap().unwrap();
        assert_eq!(
            k7.rows[0].cells[0].1.value.as_deref(),
            Some(b"w".as_slice())
        );
    }

    /// t_dc47a388: a point write or read on a partition the memtable already
    /// holds goes through the hash index and never walks the skiplist. At 200k
    /// partitions a write to an existing partition cost ~1 us against ~0.18 us
    /// when hot: the difference is the cache misses down the skiplist tower.
    #[test]
    fn a_point_op_on_an_existing_partition_does_not_walk_the_skiplist() {
        let mem = SkipListMemtable::with_point_index(true);
        let schema = test_schema();
        for i in 0..1000 {
            mem.put(
                &make_key(&format!("k{i}")),
                Arc::new(make_row(0, b"v", 1)),
                &schema,
            )
            .unwrap();
        }

        let before = mem.searches.load(Ordering::Relaxed);
        mem.put(&make_key("k7"), Arc::new(make_row(0, b"w", 2)), &schema)
            .unwrap();
        let put_walks = mem.searches.load(Ordering::Relaxed) - before;

        let before = mem.searches.load(Ordering::Relaxed);
        let k7 = mem.get(&make_key("k7")).unwrap().expect("k7 is present");
        let get_walks = mem.searches.load(Ordering::Relaxed) - before;

        assert_eq!(
            (put_walks, get_walks),
            (0, 0),
            "skiplist walks for a put and a get on an existing partition: \
             ({put_walks}, {get_walks}); both must be answered by the hash index"
        );
        // The write landed and the read saw it.
        assert_eq!(
            k7.rows[0].cells[0].1.value.as_deref(),
            Some(b"w".as_slice())
        );
        assert_eq!(mem.partition_count(), 1000);
    }

    /// Once a truncate writes the table tombstone, the probe finds it, in this
    /// memtable and through the resident-only read path.
    #[test]
    fn a_written_table_tombstone_is_found_by_the_probe() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        mem.put(&make_key("k"), Arc::new(make_row(0, b"v", 1)), &schema)
            .unwrap();
        let tombstone = crate::table_tombstone::table_tombstone_key();
        mem.put(
            &tombstone,
            Arc::new(crate::table_tombstone::table_tombstone_row(500, 1)),
            &schema,
        )
        .unwrap();

        let found = mem
            .get(crate::table_tombstone::table_tombstone_key_ref())
            .unwrap()
            .expect("the written table tombstone must be found");
        assert_eq!(found.deletion.marked_for_delete_at, 500);

        use ferrosa_common::read_scope::{self, ReadBudget};
        let (inline, refused) = read_scope::resident_only(ReadBudget::default(), || {
            mem.get(crate::table_tombstone::table_tombstone_key_ref())
        });
        assert_eq!(refused, None);
        assert!(inline.unwrap().is_some());
    }

    #[test]
    fn get_nonexistent_returns_none() {
        let mem = SkipListMemtable::new();
        assert!(mem.get(&make_key("missing")).unwrap().is_none());
    }

    #[test]
    fn merge_on_write_newer_wins() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        let key = make_key("pk1");
        mem.put(&key, Arc::new(make_row(0, b"old", 1000)), &schema)
            .unwrap();
        mem.put(&key, Arc::new(make_row(0, b"new", 2000)), &schema)
            .unwrap();
        let partition = mem.get(&key).unwrap().unwrap();
        assert_eq!(
            partition.rows[0].cells[0].1.value.as_deref(),
            Some(b"new".as_slice())
        );
        assert_eq!(partition.rows[0].cells[0].1.timestamp, 2000);
        assert_eq!(mem.partition_count(), 1);
    }

    #[test]
    fn merge_on_write_older_loses() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        let key = make_key("pk1");
        mem.put(&key, Arc::new(make_row(0, b"new", 2000)), &schema)
            .unwrap();
        mem.put(&key, Arc::new(make_row(0, b"old", 1000)), &schema)
            .unwrap();
        let partition = mem.get(&key).unwrap().unwrap();
        assert_eq!(
            partition.rows[0].cells[0].1.value.as_deref(),
            Some(b"new".as_slice())
        );
    }

    #[test]
    fn different_columns_merge() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        let key = make_key("pk1");
        mem.put(&key, Arc::new(make_row(0, b"v0", 1000)), &schema)
            .unwrap();
        mem.put(&key, Arc::new(make_row(1, b"v1", 1000)), &schema)
            .unwrap();
        let partition = mem.get(&key).unwrap().unwrap();
        assert_eq!(partition.rows[0].cells.len(), 2);
    }

    #[test]
    fn snapshot_returns_sorted() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        for i in 0..20 {
            let key = make_key(&format!("key_{i}"));
            mem.put(
                &key,
                Arc::new(make_row(0, format!("v{i}").as_bytes(), 1000)),
                &schema,
            )
            .unwrap();
        }
        let snapshot = mem.snapshot();
        assert_eq!(snapshot.len(), 20);
        for window in snapshot.windows(2) {
            assert!(window[0].key <= window[1].key);
        }
    }

    /// ADR-020 lazy range_iter contract for the Skiplist memtable.
    /// Iterates without materializing the full Vec; partitions come
    /// out in token order; honors start/end bounds.
    #[test]
    fn range_iter_yields_sorted_and_honors_bounds() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        for i in 0..20 {
            let key = make_key(&format!("key_{i:02}"));
            mem.put(
                &key,
                Arc::new(make_row(0, format!("v{i}").as_bytes(), 1000)),
                &schema,
            )
            .unwrap();
        }
        // Unbounded → all 20.
        let all: Vec<_> = mem.range_iter(None, None).collect();
        assert_eq!(all.len(), 20);
        for w in all.windows(2) {
            assert!(w[0].key <= w[1].key);
        }
        // Bounded — call .take(5) to prove the iterator stops pulling
        // after the consumer is done (laziness in action).
        let first_5: Vec<_> = mem.range_iter(None, None).take(5).collect();
        assert_eq!(first_5.len(), 5);
    }

    /// The read path must NOT deep-clone live row data out of the memtable on a
    /// scan. `range_iter` builds a `Partition` per entry from the row trie, and
    /// its rows are the *stored* `Arc<Row>`s (one atomic refcount bump each),
    /// never fresh `Arc`s wrapping cloned rows. Regression guard for the #1
    /// read-path lever: the memtable `Partition`/`Vec<Row>` clone measured
    /// ~7.5 % of read-path CPU. (Before the row trie, t_1150572d, the whole
    /// `Arc<Partition>` was handed out; the row bodies are what costs.)
    ///
    /// Negative control: if `range_iter` goes back to copying rows, the row
    /// addresses in `second` differ from `first` and the assertion fails.
    #[test]
    fn range_iter_does_not_deep_clone_partition_bodies() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        for i in 0..20 {
            let key = make_key(&format!("key_{i:02}"));
            mem.put(
                &key,
                Arc::new(make_row(0, format!("v{i}").as_bytes(), 1000)),
                &schema,
            )
            .unwrap();
        }

        // Cold streaming scans must not leave a wrapper per partition.
        let before = mem.size_bytes();
        let cold: Vec<_> = mem.range_iter(None, None).collect();
        assert_eq!(before, mem.size_bytes());
        for part in &cold {
            let cached = mem.get(&part.key).unwrap().unwrap();
            assert!(Arc::ptr_eq(&cached.rows[0], &part.rows[0]));
        }
        drop(cold);
        // The next scans must reuse those published point-read views.
        // `Arc::as_ptr` is the address of the shared allocation. If the scan
        // yields the stored rows, two independent scans observe the SAME
        // addresses; a deep-clone-and-rewrap allocates fresh ones each scan.
        // Both scans are held alive, so the allocator cannot hand the second
        // scan the addresses the first dropped (which would make a
        // deep-cloning implementation pass spuriously).
        let first_scan: Vec<Arc<Partition>> = mem.range_iter(None, None).collect();
        let second_scan: Vec<Arc<Partition>> = mem.range_iter(None, None).collect();
        let rows_of = |scan: &[Arc<Partition>]| -> Vec<*const Row> {
            scan.iter()
                .flat_map(|p| p.rows.iter().map(Arc::as_ptr))
                .collect()
        };
        let (first, second) = (rows_of(&first_scan), rows_of(&second_scan));

        assert_eq!(first.len(), 20);
        assert_eq!(
            first, second,
            "range_iter allocated fresh rows (addresses changed between scans): \
             it deep-cloned row bodies instead of sharing the stored Arc<Row>s"
        );
        // And both scans really point INTO the memtable's shared storage: these
        // one-row partitions are small, so each scan yields the stored
        // partition itself, held by the memtable and both scans (t_c79b0200).
        assert!(
            second_scan.iter().all(|p| Arc::strong_count(p) >= 3),
            "a scanned small partition was not shared with the memtable and the other scan"
        );
    }

    /// The read-path consumers that only *read* partitions (the fulltext index
    /// build and the flush late-writer check) scan through `range_iter` rather
    /// than `snapshot`. That substitution is only sound while the two agree
    /// exactly, so pin it: same partitions, same order, same content. A
    /// divergence would silently drop or reorder a user's partitions.
    #[test]
    fn range_iter_and_snapshot_agree_exactly() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        for i in 0..20 {
            let key = make_key(&format!("key_{i:02}"));
            mem.put(
                &key,
                Arc::new(make_row(0, format!("v{i}").as_bytes(), 1000)),
                &schema,
            )
            .unwrap();
        }

        let snapshot = mem.snapshot();
        let scanned: Vec<Arc<Partition>> = mem.range_iter(None, None).collect();
        assert_eq!(snapshot.len(), scanned.len());
        for (from_snapshot, from_scan) in snapshot.iter().zip(scanned.iter()) {
            // Same key order...
            assert_eq!(from_snapshot.key, from_scan.key);
            // ...and the same bytes, so a reader cannot tell them apart.
            assert_eq!(from_snapshot.rows.len(), from_scan.rows.len());
            for (a, b) in from_snapshot.rows.iter().zip(from_scan.rows.iter()) {
                assert_eq!(a.clustering, b.clustering);
                assert_eq!(a.cells, b.cells);
            }
        }
    }

    #[test]
    fn partition_count_and_size() {
        let mem = SkipListMemtable::new();
        let schema = test_schema();
        assert_eq!(mem.partition_count(), 0);
        assert_eq!(mem.size_bytes(), 0);
        mem.put(&make_key("k1"), Arc::new(make_row(0, b"v1", 1000)), &schema)
            .unwrap();
        assert_eq!(mem.partition_count(), 1);
        assert!(mem.size_bytes() > 0);
    }

    #[test]
    fn concurrent_puts_no_data_loss() {
        use std::thread;
        let mem = Arc::new(SkipListMemtable::new());
        let schema = Arc::new(test_schema());
        let num_threads = 8;
        let keys_per_thread = 50;
        let handles: Vec<_> = (0..num_threads)
            .map(|t| {
                let mem = Arc::clone(&mem);
                let schema = Arc::clone(&schema);
                thread::spawn(move || {
                    for k in 0..keys_per_thread {
                        let key = make_key(&format!("t{t}_k{k}"));
                        let row = make_row(0, format!("v{t}_{k}").as_bytes(), 1000 + t as i64);
                        mem.put(&key, Arc::new(row), &schema).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(mem.partition_count(), num_threads * keys_per_thread);
        for t in 0..num_threads {
            for k in 0..keys_per_thread {
                assert!(mem.get(&make_key(&format!("t{t}_k{k}"))).unwrap().is_some());
            }
        }
    }

    /// A point read of a key the memtable does not hold is answered by the
    /// point index (an absent token is authoritative, I-H2), not by a walk.
    /// That is the common read: the partition's data is in SSTables.
    #[test]
    fn a_get_of_a_key_the_memtable_does_not_hold_does_not_walk_the_skiplist() {
        let mem = SkipListMemtable::with_point_index(true);
        let schema = test_schema();
        for i in 0..1000 {
            mem.put(
                &make_key(&format!("k{i}")),
                Arc::new(make_row(0, b"v", 1)),
                &schema,
            )
            .unwrap();
        }
        let before = mem.searches.load(Ordering::Relaxed);
        assert!(mem.get(&make_key("absent")).unwrap().is_none());
        assert_eq!(mem.searches.load(Ordering::Relaxed) - before, 0);
    }

    /// Two keys with one token. The first owns the index entry; the second is
    /// found through the skiplist (one walk), and both read back their own
    /// value, in token-then-key order on a scan.
    #[test]
    fn keys_sharing_a_token_are_both_found() {
        let mem = SkipListMemtable::with_point_index(true);
        let schema = test_schema();
        let first = key_with_token(7, "first");
        let second = key_with_token(7, "second");
        mem.put(&first, Arc::new(make_row(0, b"one", 1)), &schema)
            .unwrap();
        mem.put(&second, Arc::new(make_row(0, b"two", 1)), &schema)
            .unwrap();
        mem.put(&second, Arc::new(make_row(0, b"two'", 2)), &schema)
            .unwrap();

        let before = mem.searches.load(Ordering::Relaxed);
        let a = mem.get(&first).unwrap().expect("first");
        let first_walks = mem.searches.load(Ordering::Relaxed) - before;
        let before = mem.searches.load(Ordering::Relaxed);
        let b = mem.get(&second).unwrap().expect("second");
        let second_walks = mem.searches.load(Ordering::Relaxed) - before;

        assert_eq!(cell_value(&a), b"one");
        assert_eq!(cell_value(&b), b"two'");
        assert_eq!((first_walks, second_walks), (0, 1));
        assert_eq!(mem.partition_count(), 2);
        let scanned: Vec<_> = mem.range_iter(None, None).map(|p| p.key.clone()).collect();
        assert_eq!(scanned, vec![first, second]);
    }

    /// A writer that reaches a partition another writer linked but has not
    /// yet published must publish it before its own row lands, or a point
    /// read after that writer returns misses its row (I-H2). The creator's
    /// window is staged directly: the node is linked with no index entry.
    #[test]
    fn a_writer_that_finds_an_unpublished_partition_publishes_it() {
        let mem = SkipListMemtable::with_point_index(true);
        let schema = test_schema();
        let key = make_key("raced");
        let super::Slots::Indexed(map, _) = &mem.slots else {
            unreachable!()
        };
        map.insert(
            key.clone(),
            Arc::new(RwLock::new(MemPartition::new(
                key.clone(),
                ferrosa_common::ClusteringComparator::legacy_bytewise(),
                crate::memtable::DEFAULT_SMALL_PARTITION_ROWS,
            ))),
        );
        // Before the second writer: an empty, unpublished partition reads as
        // absent, as if the creator's write had not happened yet.
        assert!(mem.get(&key).unwrap().is_none());

        mem.put(&key, Arc::new(make_row(0, b"landed", 1)), &schema)
            .unwrap();
        let read = mem
            .get(&key)
            .unwrap()
            .expect("a put that returned must be visible to a point read");
        assert_eq!(cell_value(&read), b"landed");
        assert_one_handle(&mem, &key);
    }

    /// Writers race to create the same partitions while readers point-read
    /// them. A key whose put has returned is always readable with that
    /// writer's cell, and when all writers finish every key has one handle
    /// holding every writer's cell: no partition lost, none split in two.
    #[test]
    fn racing_creators_and_point_reads_never_lose_or_split_a_partition() {
        race_creators_and_point_reads(SkipListMemtable::with_point_index(true));
        race_creators_and_point_reads(SkipListMemtable::new());
        race_creators_and_point_reads(SkipListMemtable::with_partition_trie());
    }

    fn race_creators_and_point_reads(table: SkipListMemtable) {
        const WRITERS: usize = 4;
        const KEYS: usize = 2_000;
        let mem = Arc::new(table);
        let schema = Arc::new(wide_schema(WRITERS));
        let progress: Arc<Vec<AtomicUsize>> =
            Arc::new((0..WRITERS).map(|_| AtomicUsize::new(0)).collect());
        let done = Arc::new(AtomicBool::new(false));

        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let (mem, schema, progress) =
                    (Arc::clone(&mem), Arc::clone(&schema), Arc::clone(&progress));
                std::thread::spawn(move || {
                    for i in 0..KEYS {
                        let value = format!("w{w}");
                        mem.put(
                            &make_key(&format!("race{i}")),
                            Arc::new(make_row(w as u16, value.as_bytes(), 1)),
                            &schema,
                        )
                        .unwrap();
                        progress[w].store(i + 1, Ordering::Release);
                    }
                })
            })
            .collect();
        let readers: Vec<_> = (0..2)
            .map(|r: u64| {
                let (mem, progress, done) =
                    (Arc::clone(&mem), Arc::clone(&progress), Arc::clone(&done));
                std::thread::spawn(move || {
                    let mut checked = 0usize;
                    let mut n: u64 = r;
                    while !done.load(Ordering::Acquire) {
                        n = n
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        let w = (n >> 33) as usize % WRITERS;
                        let landed = progress[w].load(Ordering::Acquire);
                        if landed == 0 {
                            continue;
                        }
                        let i = (n >> 13) as usize % landed;
                        let partition = mem
                            .get(&make_key(&format!("race{i}")))
                            .unwrap()
                            .unwrap_or_else(|| panic!("race{i} lost after writer {w} returned"));
                        let row = &partition.rows[0];
                        assert!(
                            row.cells.iter().any(|(c, _)| usize::from(*c) == w),
                            "race{i} is missing writer {w}'s cell after its put returned"
                        );
                        checked += 1;
                    }
                    checked
                })
            })
            .collect();

        for h in writers {
            h.join().unwrap();
        }
        done.store(true, Ordering::Release);
        let checked: usize = readers.into_iter().map(|h| h.join().unwrap()).sum();
        assert!(
            checked > 0,
            "the readers checked nothing; the race was not exercised"
        );

        assert_eq!(mem.partition_count(), KEYS);
        for i in 0..KEYS {
            let key = make_key(&format!("race{i}"));
            let partition = mem.get(&key).unwrap().expect("every key landed");
            assert_eq!(partition.rows[0].cells.len(), WRITERS, "race{i} split");
            if matches!(&mem.slots, super::Slots::Indexed(..)) {
                assert_one_handle(&mem, &key);
            }
        }
    }

    fn key_with_token(token: i64, bytes: &str) -> DecoratedKey {
        DecoratedKey {
            token: ferrosa_common::token::Token(token),
            key: PartitionKey::new(bytes.as_bytes().to_vec()),
        }
    }

    fn cell_value(partition: &Partition) -> &[u8] {
        partition.rows[0].cells[0]
            .1
            .value
            .as_deref()
            .expect("live cell")
    }

    fn wide_schema(columns: usize) -> TableSchema {
        let mut schema = test_schema();
        schema.regular_columns = (0..columns)
            .map(|c| ColumnDefinition {
                name: format!("c{c}"),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            })
            .collect();
        schema
    }

    /// The point index and the skiplist hold the same handle for `key`.
    fn assert_one_handle(mem: &SkipListMemtable, key: &DecoratedKey) {
        let super::Slots::Indexed(map, point) = &mem.slots else {
            unreachable!()
        };
        let node = Arc::clone(map.get(key).expect("linked").value());
        match point.lookup(key) {
            Lookup::Hit(slot) => assert!(
                Arc::ptr_eq(&slot, &node),
                "the point index and the skiplist hold different handles for {key:?}"
            ),
            Lookup::Absent | Lookup::Collision => panic!("{key:?} is not published"),
        }
    }

    /// The proptest's persisted seed (`proptest-regressions/memtable/
    /// skiplist.txt`), pinned as a plain case: two identical puts to one
    /// partition read the same with the point index on and off. The seed was
    /// recorded while a negative control published a copy of the skiplist's
    /// handle (the second put then landed in the copy, so the scan and the
    /// point read disagreed); the shipped code passes it.
    #[test]
    fn a_repeated_identical_put_reads_the_same_with_and_without_the_index() {
        let schema = test_schema();
        let key = make_key("same");
        let reads: Vec<_> = [true, false]
            .into_iter()
            .map(|on| {
                let mem = SkipListMemtable::with_point_index(on);
                for _ in 0..2 {
                    mem.put(&key, Arc::new(make_row(0, &[0], 0)), &schema)
                        .unwrap();
                }
                let point = mem.get(&key).unwrap().map(|p| (*p).clone());
                (point, mem.snapshot(), mem.partition_count())
            })
            .collect();
        assert_eq!(reads[0], reads[1]);
        assert_eq!(reads[0].1, vec![reads[0].0.clone().expect("written")]);
    }

    mod agrees_with_skiplist_only {
        // test code: proptest's `TestCaseError` never runs on a request path, so
        // the register-return limit (forge task t_6e068600) does not apply.
        #![allow(clippy::result_large_err)]
        use super::*;
        use proptest::prelude::*;

        #[derive(Debug, Clone)]
        enum Op {
            Put {
                key: u8,
                column: u16,
                value: u8,
                ts: i64,
            },
            Get {
                key: u8,
            },
        }

        /// Keys 0..4 share one token (collisions); the rest hash normally.
        fn key(n: u8) -> DecoratedKey {
            if n < 4 {
                key_with_token(99, &format!("same-token-{n}"))
            } else {
                make_key(&format!("key-{n}"))
            }
        }

        fn op() -> impl Strategy<Value = Op> {
            prop_oneof![
                (0u8..12, 0u16..3, any::<u8>(), 0i64..4).prop_map(|(key, column, value, ts)| {
                    Op::Put {
                        key,
                        column,
                        value,
                        ts,
                    }
                }),
                (0u8..14).prop_map(|key| Op::Get { key }),
            ]
        }

        fn visit(mem: &SkipListMemtable) -> Vec<Partition> {
            let mut out = Vec::new();
            mem.for_each_partition(None, None, &mut |p| {
                out.push(p.clone());
                true
            });
            out
        }

        proptest! {
            /// Any interleaving of puts and gets reads the same through the
            /// point index as through the skiplist alone, and every path a
            /// flush or scan reads (`snapshot`, `range_iter`,
            /// `for_each_partition`) emits identical partitions in identical
            /// order. Column 2 is outside the two-column schema, so some puts
            /// are rejected and must leave both memtables unchanged.
            #[test]
            fn point_index_agrees_with_the_skiplist_only_memtable(
                ops in proptest::collection::vec(op(), 1..120)
            ) {
                let schema = wide_schema(2);
                let indexed = SkipListMemtable::with_point_index(true);
                let trie = SkipListMemtable::with_partition_trie();
                let reference = SkipListMemtable::with_point_index(false);
                for op in ops {
                    match op {
                        Op::Put { key: k, column, value, ts } => {
                            let row = Arc::new(make_row(column, &[value], ts));
                            let a = indexed.put(&key(k), Arc::clone(&row), &schema).is_ok();
                            prop_assert_eq!(a,trie.put(&key(k), Arc::clone(&row), &schema).is_ok());
                            let b = reference.put(&key(k), row, &schema).is_ok();
                            prop_assert_eq!(a, b);
                        }
                        Op::Get { key: k } => {
                            let a = indexed.get(&key(k)).unwrap().map(|p| (*p).clone());
                            let from_trie = trie.get(&key(k)).unwrap();
                            prop_assert_eq!(a.as_ref(), from_trie.as_deref());
                            let b = reference.get(&key(k)).unwrap().map(|p| (*p).clone());
                            prop_assert_eq!(a, b);
                        }
                    }
                }
                prop_assert_eq!(indexed.partition_count(), reference.partition_count());
                prop_assert_eq!(trie.snapshot(), reference.snapshot());
                prop_assert_eq!(indexed.snapshot(), reference.snapshot());
                let a: Vec<Partition> = indexed.range_iter(None, None).map(|p| (*p).clone()).collect();
                let b: Vec<Partition> = reference.range_iter(None, None).map(|p| (*p).clone()).collect();
                prop_assert_eq!(a, b);
                prop_assert_eq!(visit(&indexed), visit(&reference));
            }
        }
    }
}

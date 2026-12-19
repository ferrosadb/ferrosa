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

//! The memtable's own partition (t_2bc9b809).
//!
//! [`MemPartition`] is what a memtable stores per partition key: the partition
//! deletion, the static row and the clustered rows. Both backings
//! ([`super::skiplist::SkipListMemtable`] and
//! [`super::sharded::ShardedBTreeMemtable`]) store it and write through the
//! one [`MemPartition::upsert`], so the two cannot diverge on merge rules.
//!
//! A reader asks it for what it reads — the deletion, one row, a slice of
//! rows — and gets a [`Partition`], the shared DTO the SSTable, merge and wire
//! code use. How the rows are held is this type's business alone, and it holds
//! them in three forms:
//!
//! - **Flat** (one possible position, no static columns, positive threshold):
//!   store one optional row and its byte and timestamp summary. Readers take
//!   a shared image before leaving the lock. A shared full partition view
//!   is created on demand. The view charge follows its lifetime.
//!
//! - **Small** (at most `small_rows` clustered rows, `[storage]
//!   memtable_small_partition_rows`, default [`DEFAULT_SMALL_PARTITION_ROWS`]):
//!   the stored `Arc<Partition>` with its rows in a sorted `Vec`, merged by the
//!   sorted-`Vec` merge (`merge_row_into_partition`). A whole-partition read
//!   hands out that `Arc`: no allocation, no copy (t_c79b0200). A write that
//!   lands while a reader holds it copies the partition, at most `small_rows`
//!   row pointers.
//! - **Large**: a [`RowTrie`] keyed by the clustering sort key (t_1150572d), so
//!   a write costs the same wherever its clustering key lands. A
//!   whole-partition read builds its `Partition` (O(rows), rows shared); a
//!   clone is O(1), so a scan takes one under the lock and builds after
//!   releasing it.
//!
//! A small partition converts to the trie once, on the write that takes it past
//! `small_rows`. It never converts back: a memtable partition never loses a
//! row (a delete is a tombstone row or a partition deletion), so its row count
//! never falls below the threshold again, and a flush retires the whole
//! memtable rather than shrinking its partitions.

use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering as MemoryOrder};
use std::sync::Arc;

use ferrosa_common::key::DecoratedKey;
use ferrosa_common::schema::TableSchema;
use ferrosa_common::{ClusteringComparator, Result, RowRange};
use ferrosa_sstable::reader::{RangeSlice, RowDirection};
use ferrosa_sstable::types::{DeletionTime, Partition, Row};

use super::row_trie::RowTrie;
use super::sharded::{
    estimate_partition_size, merge_partition_level, merge_row_into_partition, row_heap_bytes,
    Placement,
};
use super::RowSlice;

/// Clustered rows a partition holds as a sorted `Vec` before it converts to
/// the row trie: the trie's leaf size, so the `Vec` it replaces is never
/// longer than one leaf. `[storage] memtable_small_partition_rows`.
pub const DEFAULT_SMALL_PARTITION_ROWS: usize = 128;

/// The accepted `memtable_small_partition_rows` values. `0` keeps every
/// partition in the trie; above the end a mid-partition insert into the `Vec`
/// costs more than the trie it would have used, which is the defect t_1150572d
/// removed. A representation bound, not a result bound: every row is kept and
/// read either way.
pub const SMALL_PARTITION_ROWS_RANGE: std::ops::RangeInclusive<usize> = 0..=4096;

/// One partition held by a memtable. See the module docs.
#[derive(Clone)]
pub(crate) struct MemPartition {
    /// The table's clustering order, which the rows are kept in.
    order: ClusteringComparator,
    /// Rows above which the partition is held as a trie.
    small_rows: usize,
    body: Body,
}

#[derive(Clone)]
enum Body {
    Flat(Flat),
    Small(Arc<Partition>),
    Large(Box<Large>),
}

/// An unclustered partition has one possible position. Retain its version
/// by handle. Only callers requesting a storage Partition need a row list.
#[derive(Clone)]
struct Flat {
    key: DecoratedKey,
    deletion: DeletionTime,
    row: Option<Arc<Row>>,
    facts: super::sharded::RowFacts,
    view: View,
}

/// A scan or whole-partition read needs a Partition. Cache one per
/// immutable image. A new version never inherits the prior view.
#[derive(Default)]
struct View(std::sync::OnceLock<ChargedView>);

impl Clone for View {
    fn clone(&self) -> Self {
        Self::default()
    }
}

struct ChargedView {
    image: Arc<Partition>,
    size: Arc<AtomicUsize>,
}

impl ChargedView {
    fn charge(image: &Partition) -> usize {
        super::sharded::ARC_HEADER_BYTES
            + std::mem::size_of::<Partition>()
            + image.rows.capacity() * super::sharded::ROW_SLOT_BYTES
    }
}

impl Drop for ChargedView {
    fn drop(&mut self) {
        self.size
            .fetch_sub(Self::charge(&self.image), MemoryOrder::Relaxed);
    }
}

impl Flat {
    fn shared(&self, size: &Arc<AtomicUsize>) -> Arc<Partition> {
        let cached = self.view.0.get_or_init(|| {
            let image = Arc::new(self.materialize());
            size.fetch_add(ChargedView::charge(&image), MemoryOrder::Relaxed);
            ChargedView {
                image,
                size: size.clone(),
            }
        });
        cached.image.clone()
    }

    fn put(&mut self, row: Arc<Row>, schema: &TableSchema) -> Result<isize> {
        self.view.0.take();
        let mut no_static = None;
        let row = match merge_partition_level(&mut self.deletion, &mut no_static, row, schema)? {
            Placement::Absorbed(delta) => return Ok(delta),
            Placement::Clustered { row, .. } => row,
        };
        let before = self.facts.bytes;
        let retained = match &mut self.row {
            Some(old) => {
                super::sharded::merge_image(old, row, schema, self.facts.dense_max)?;
                old
            }
            None => self.row.insert(row),
        };
        self.facts = super::sharded::RowFacts::of(retained);
        Ok(self.facts.bytes as isize - before as isize)
    }

    fn materialize(&self) -> Partition {
        Partition {
            key: self.key.clone(),
            deletion: self.deletion,
            static_row: None,
            rows: self.row.iter().map(Arc::clone).collect(),
        }
    }
}

#[derive(Clone)]
struct Large {
    key: DecoratedKey,
    deletion: DeletionTime,
    static_row: Option<Row>,
    rows: RowTrie,
}

impl MemPartition {
    /// An empty partition for `key` of a table whose clustering order is
    /// `order`, held as a sorted `Vec` up to `small_rows` clustered rows.
    pub(crate) fn new(key: DecoratedKey, order: ClusteringComparator, small_rows: usize) -> Self {
        Self {
            order,
            small_rows,
            body: Body::Small(Arc::new(Partition {
                key,
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: Vec::new(),
            })),
        }
    }

    /// An empty partition for `key` of `schema`'s table.
    pub(crate) fn for_schema(key: DecoratedKey, schema: &TableSchema, small_rows: usize) -> Self {
        let order = ClusteringComparator::for_schema(schema);
        if small_rows != 0
            && schema.clustering_columns.is_empty()
            && schema.static_columns.is_empty()
        {
            return Self {
                order,
                small_rows,
                body: Body::Flat(Flat {
                    key,
                    deletion: DeletionTime::LIVE,
                    row: None,
                    facts: Default::default(),
                    view: View::default(),
                }),
            };
        }
        Self::new(key, order, small_rows)
    }

    /// Merge one written row: a partition tombstone into the deletion, a
    /// static-row marker into the static row, anything else into the row with
    /// its clustering key (cell-level last-write-wins, tombstone wins a tie).
    /// One set of rules for both representations. Returns the change in
    /// [`Self::heap_bytes`].
    pub(crate) fn upsert(&mut self, row: Arc<Row>, schema: &TableSchema) -> Result<isize> {
        // Legacy/raw storage clients can supply clustering bytes even with
        // no declared clustering columns. Promote before merging, preserving
        // the empty clustering position, deletion marker and held readers.
        let mut promotion = 0;
        if !row.clustering.is_empty() {
            if let Body::Flat(flat) = &self.body {
                let before = self.heap_bytes();
                self.body = Body::Small(Arc::new(flat.materialize()));
                promotion = self.heap_bytes() as isize - before as isize;
            }
        }
        let delta = promotion
            + match &mut self.body {
                Body::Flat(flat) => return flat.put(row, schema),
                Body::Small(partition) => upsert_small(partition, row, schema)?,
                Body::Large(large) => {
                    match merge_partition_level(
                        &mut large.deletion,
                        &mut large.static_row,
                        row,
                        schema,
                    )? {
                        Placement::Absorbed(delta) => delta,
                        Placement::Clustered { row, static_delta } => {
                            static_delta + large.rows.upsert(row, &self.order, schema)?
                        }
                    }
                }
            };
        if self.row_count() > self.small_rows {
            if let Body::Small(_) = self.body {
                return Ok(delta + self.convert_to_trie(schema)?);
            }
        }
        Ok(delta)
    }

    /// Move a small partition's rows into a trie: once, on the write that took
    /// it past `small_rows`. Returns the change in [`Self::heap_bytes`]
    /// (O(`small_rows`), paid once per partition).
    fn convert_to_trie(&mut self, schema: &TableSchema) -> Result<isize> {
        let Body::Small(small) = &self.body else {
            return Ok(0);
        };
        let small = Arc::clone(small);
        let before = self.heap_bytes() as isize;
        let mut rows = RowTrie::default();
        for row in &small.rows {
            rows.upsert(Arc::clone(row), &self.order, schema)?;
        }
        debug_assert_eq!(rows.len(), small.rows.len(), "conversion kept every row");
        self.body = Body::Large(Box::new(Large {
            key: small.key.clone(),
            deletion: small.deletion,
            static_row: small.static_row.clone(),
            rows,
        }));
        Ok(self.heap_bytes() as isize - before)
    }

    /// Whether the partition is held as the row trie (tests only).
    #[cfg(test)]
    pub(crate) fn is_trie(&self) -> bool {
        matches!(self.body, Body::Large(_))
    }

    /// Check the representation's invariants (tests only): a small partition's
    /// rows strictly ascend in the comparator's order and number at most
    /// `small_rows`; a large one passes the trie's shape check.
    #[cfg(test)]
    pub(crate) fn check_shape(&self) -> std::result::Result<(), String> {
        match &self.body {
            Body::Flat(flat) => {
                if flat.row.as_ref().is_some_and(|r| !r.clustering.is_empty()) {
                    Err("flat row has clustering bytes".into())
                } else {
                    Ok(())
                }
            }
            Body::Small(p) => {
                if p.rows.len() > self.small_rows {
                    return Err(format!(
                        "{} rows held small, past {}",
                        p.rows.len(),
                        self.small_rows
                    ));
                }
                match p.rows.windows(2).position(|w| {
                    !self
                        .order
                        .compare(&w[0].clustering, &w[1].clustering)
                        .is_lt()
                }) {
                    Some(at) => Err(format!("small rows out of order at {at}")),
                    None => Ok(()),
                }
            }
            Body::Large(l) => l.rows.check_shape(&self.order).map_err(|e| e.to_string()),
        }
    }

    /// Copy only the inline metadata and immutable key and row handles under the
    /// index lock so the caller can release it before running a reader.
    pub(super) fn flat_snapshot(&self) -> Option<Self> {
        matches!(self.body, Body::Flat(_)).then(|| self.clone())
    }

    #[cfg(feature = "skiplist-memtable")]
    pub(super) fn flat_scan_view(&self) -> Option<Arc<Partition>> {
        match &self.body {
            // A scan may borrow an existing point-read view, but retaining a
            // new one for every visited key makes a streaming scan O(table).
            Body::Flat(flat) => Some(
                flat.view
                    .0
                    .get()
                    .map_or_else(|| Arc::new(flat.materialize()), |v| Arc::clone(&v.image)),
            ),
            _ => None,
        }
    }

    /// Whether the partition holds no clustered row.
    pub(crate) fn has_no_rows(&self) -> bool {
        self.row_count() == 0
    }

    /// How many clustered rows the partition holds.
    pub(crate) fn row_count(&self) -> usize {
        match &self.body {
            Body::Flat(flat) => usize::from(flat.row.is_some()),
            Body::Small(partition) => partition.rows.len(),
            Body::Large(large) => large.rows.len(),
        }
    }

    /// The partition-level deletion.
    pub(crate) fn deletion(&self) -> DeletionTime {
        match &self.body {
            Body::Flat(flat) => flat.deletion,
            Body::Small(partition) => partition.deletion,
            Body::Large(large) => large.deletion,
        }
    }

    /// A flat image shares its lazily built view. A small one hands out its stored `Arc` (a
    /// reference-count bump); a large one builds the row list: O(rows), rows
    /// shared, not copied.
    pub(crate) fn partition(&self, size: &Arc<AtomicUsize>) -> Arc<Partition> {
        match &self.body {
            Body::Flat(flat) => flat.shared(size),
            Body::Small(partition) => Arc::clone(partition),
            Body::Large(large) => Arc::new(large.to_partition()),
        }
    }

    /// [`Self::partition`] for a partition the caller owns: a small one gives up
    /// its `Arc` without another reference-count bump.
    pub(crate) fn into_partition(self, size: &Arc<AtomicUsize>) -> Arc<Partition> {
        match self.body {
            Body::Flat(flat) => flat.shared(size),
            Body::Small(partition) => partition,
            Body::Large(large) => Arc::new(large.to_partition()),
        }
    }

    /// Lend the whole partition to `read`: a small one lends what it stores, a
    /// large one builds it first.
    pub(crate) fn with_partition<R>(&self, read: impl FnOnce(&Partition) -> R) -> R {
        match &self.body {
            Body::Flat(flat) => read(&flat.materialize()),
            Body::Small(partition) => read(partition),
            Body::Large(large) => read(&large.to_partition()),
        }
    }

    /// The row whose clustering key is exactly `clustering`, with the
    /// partition's deletion and static row; `None` when that leaves nothing a
    /// read must see (no such row, a live deletion, no static row).
    pub(crate) fn get_row(&self, clustering: &[u8]) -> Result<Option<Partition>> {
        let found = match &self.body {
            Body::Flat(flat) => flat.row.as_ref(),
            Body::Small(partition) => partition
                .rows
                .binary_search_by(|row| self.order.compare(&row.clustering, clustering))
                .ok()
                .map(|at| &partition.rows[at]),
            Body::Large(large) => large.rows.get(clustering, &self.order)?,
        };
        // Byte-equal, as the reads before the trie matched: a key the
        // comparator holds equal but spelled differently is not this row.
        let rows: Vec<Arc<Row>> = found
            .filter(|row| row.clustering == clustering)
            .map(Arc::clone)
            .into_iter()
            .collect();
        if rows.is_empty() && self.deletion().is_live() && !self.has_static_row() {
            return Ok(None);
        }
        Ok(Some(self.with_rows(rows)))
    }

    fn has_static_row(&self) -> bool {
        match &self.body {
            Body::Flat(_) => false,
            Body::Small(partition) => partition.static_row.is_some(),
            Body::Large(large) => large.static_row.is_some(),
        }
    }

    /// The rows `slice` selects, with the partition's deletion and static row.
    /// Seeks to `slice.after` and stops at `slice.limit`: O(log rows + limit).
    pub(crate) fn read_slice(&self, slice: RowSlice<'_>) -> Result<Partition> {
        if slice.limit == 0 {
            return Ok(self.to_partition());
        }
        let mut rows = Vec::with_capacity(slice.limit.min(self.row_count()));
        match &self.body {
            Body::Flat(flat) => {
                if let Some(row) = &flat.row {
                    if slice
                        .after
                        .is_none_or(|after| self.order.compare(&row.clustering, after).is_gt())
                    {
                        rows.push(Arc::clone(row));
                    }
                }
            }
            Body::Small(partition) => {
                let from = slice.after.map_or(0, |after| {
                    partition
                        .rows
                        .partition_point(|row| self.order.compare(&row.clustering, after).is_le())
                });
                rows.extend(partition.rows[from..].iter().take(slice.limit).cloned());
            }
            Body::Large(large) => large.rows.visit(slice.after, &self.order, &mut |row| {
                rows.push(Arc::clone(row));
                rows.len() < slice.limit
            })?,
        }
        Ok(self.with_rows(rows))
    }

    /// Up to `limit` rows of `range`, from the end `direction` names, with the
    /// partition's deletion and static row. Seeks to the first of them:
    /// O(log rows + rows returned).
    pub(crate) fn read_range(
        &self,
        range: &RowRange,
        direction: RowDirection,
        limit: NonZeroUsize,
    ) -> Result<RangeSlice> {
        let mut rows = Vec::new();
        let mut keep = |row: &Arc<Row>| {
            rows.push(Arc::clone(row));
            rows.len() < limit.get()
        };
        match &self.body {
            Body::Flat(flat) => {
                if let Some(row) = &flat.row {
                    if range.locate(&self.order, &row.clustering) == Ordering::Equal {
                        keep(row);
                    }
                }
            }
            Body::Small(partition) => {
                let side = |row: &Arc<Row>| range.locate(&self.order, &row.clustering);
                let all = &partition.rows;
                let from = all.partition_point(|row| side(row) == Ordering::Less);
                let to = from + all[from..].partition_point(|row| side(row) == Ordering::Equal);
                let inside = &all[from..to];
                // `all` stops at the first `false`: the row that fills the limit.
                let _filled = match direction {
                    RowDirection::Ascending => inside.iter().all(&mut keep),
                    RowDirection::Descending => inside.iter().rev().all(&mut keep),
                };
            }
            Body::Large(large) => {
                large
                    .rows
                    .visit_range(range, &self.order, direction, &mut keep)?
            }
        }
        let complete = rows.len() < limit.get();
        Ok(RangeSlice {
            partition: self.with_rows(rows),
            complete,
        })
    }

    /// An owned copy of the partition. Rows are shared, not copied.
    pub(crate) fn to_partition(&self) -> Partition {
        match &self.body {
            Body::Flat(flat) => flat.materialize(),
            Body::Small(partition) => {
                self.with_rows(partition.rows.iter().map(Arc::clone).collect())
            }
            Body::Large(large) => large.to_partition(),
        }
    }

    fn with_rows(&self, rows: Vec<Arc<Row>>) -> Partition {
        let (key, deletion, static_row) = match &self.body {
            Body::Flat(flat) => {
                return Partition {
                    key: flat.key.clone(),
                    deletion: flat.deletion,
                    static_row: None,
                    rows,
                }
            }
            Body::Small(p) => (&p.key, p.deletion, &p.static_row),
            Body::Large(l) => (&l.key, l.deletion, &l.static_row),
        };
        Partition {
            key: key.clone(),
            deletion,
            static_row: static_row.clone(),
            rows,
        }
    }

    /// Heap bytes the partition holds beyond its own inline struct (which the
    /// backing that stores it charges). Flat views charge separately. Small: the `Arc<Partition>` and all it
    /// holds ([`estimate_partition_size`]). Large: the boxed key, deletion and
    /// static row, and the row trie. Walks every row: use it for a partition
    /// being built, never per write into an existing one.
    pub(crate) fn heap_bytes(&self) -> usize {
        match &self.body {
            Body::Flat(flat) => flat.key.key.retained_heap_bytes() + flat.facts.bytes,
            Body::Small(partition) => estimate_partition_size(partition),
            Body::Large(large) => {
                std::mem::size_of::<Large>()
                    + large.key.key.retained_heap_bytes()
                    + large.static_row.as_ref().map_or(0, row_heap_bytes)
                    + large.rows.heap_bytes()
            }
        }
    }
}

impl Large {
    fn to_partition(&self) -> Partition {
        Partition {
            key: self.key.clone(),
            deletion: self.deletion,
            static_row: self.static_row.clone(),
            rows: self.rows.rows(),
        }
    }
}

/// Merge into a small partition with the sorted-`Vec` merge. In place when the
/// memtable holds the only handle; when a reader still holds one, the merge
/// copies the partition (at most `small_rows` row pointers) and the size change
/// is the copy's size against the original's, since the memtable stops holding
/// the original.
fn upsert_small(
    partition: &mut Arc<Partition>,
    row: Arc<Row>,
    schema: &TableSchema,
) -> Result<isize> {
    if let Some(owned) = Arc::get_mut(partition) {
        return merge_row_into_partition(owned, row, schema);
    }
    let before = estimate_partition_size(partition) as isize;
    let copy = Arc::make_mut(partition);
    merge_row_into_partition(copy, row, schema)?;
    Ok(estimate_partition_size(copy) as isize - before)
}

#[cfg(test)]
mod tests {
    //! `MemPartition` (sorted `Vec` while small, row trie past the threshold)
    //! against the sorted-`Vec` reference,
    //! `merge_row_into_partition` on a `Partition`: same contents after every
    //! write, same point and slice reads, size deltas that add up to the full
    //! walk, and the trie's shape invariants. The Lean model of the same claim
    //! is `specs/lean4/Ferrosa/Storage/MemtableRowTrie.lean`. Failing cases are
    //! persisted under `ferrosa-storage/proptest-regressions/`.

    // test code: these Results never run on a request path, so the
    // register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]

    use super::*;
    use crate::memtable::sharded::merge_row_into_partition;
    use crate::memtable::{partition_with_matching_clustering, slice_partition};
    use ferrosa_common::key::PartitionKey;
    use ferrosa_common::schema::ColumnDefinition;
    use ferrosa_common::{CellValue, RowBound};
    use ferrosa_sstable::types::LivenessInfo;
    use proptest::prelude::*;

    const INT: &str = "org.apache.cassandra.db.marshal.Int32Type";
    const TEXT: &str = "org.apache.cassandra.db.marshal.UTF8Type";
    const BLOB: &str = "org.apache.cassandra.db.marshal.BytesType";

    #[derive(Clone, Copy, Debug)]
    enum Shape {
        /// No clustering columns: one row, empty clustering.
        Unclustered,
        Int,
        /// Text keys sharing long prefixes: chains of single-byte inner nodes.
        Text,
        Blob,
        /// (int, text): the composite encoding.
        IntText,
    }

    fn column(name: &str, type_name: &str) -> ColumnDefinition {
        ColumnDefinition {
            name: name.to_string(),
            type_name: type_name.to_string(),
        }
    }

    /// Ordinals: static `s` = 0 (clustered shapes only), regular `a` next.
    fn schema(shape: Shape) -> TableSchema {
        let clustering = match shape {
            Shape::Unclustered => vec![],
            Shape::Int => vec![column("c", INT)],
            Shape::Text => vec![column("c", TEXT)],
            Shape::Blob => vec![column("c", BLOB)],
            Shape::IntText => vec![column("c1", INT), column("c2", TEXT)],
        };
        let statics = if clustering.is_empty() {
            vec![]
        } else {
            vec![column("s", TEXT)]
        };
        TableSchema {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            key_type: TEXT.to_string(),
            clustering_columns: clustering,
            static_columns: statics,
            regular_columns: vec![column("a", TEXT)],
            extensions: Default::default(),
        }
    }

    fn composite(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        for part in parts {
            out.extend_from_slice(&(part.len() as u16).to_be_bytes());
            out.extend_from_slice(part);
            out.push(0);
        }
        out
    }

    /// Clustering bytes for key number `n` of `shape`. Small `n` ranges make
    /// overwrites; the text shapes share long prefixes.
    fn clustering(shape: Shape, n: i32) -> Vec<u8> {
        let text = |n: i32| format!("{}{:05}", "p".repeat((n.rem_euclid(7) * 9) as usize), n);
        match shape {
            Shape::Unclustered => vec![],
            Shape::Int => n.to_be_bytes().to_vec(),
            Shape::Text => text(n).into_bytes(),
            Shape::Blob => n.rem_euclid(300).to_be_bytes()[1..].to_vec(),
            Shape::IntText => composite(&[&(n / 50).to_be_bytes(), text(n).as_bytes()]),
        }
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// A clustered row: key number, regular-cell value (or a cell
        /// tombstone), static cell, row deletion, timestamp.
        Row {
            n: i32,
            value: Option<u8>,
            with_static: bool,
            row_deleted: bool,
            ts: i64,
        },
        PartitionTombstone(i64),
        StaticMarker(u8, i64),
    }

    fn op(key_span: i32) -> impl Strategy<Value = Op> {
        // Few distinct timestamps, so equal-timestamp ties (tombstone wins)
        // are common.
        let ts = 0i64..6;
        prop_oneof![
            12 => (
                -key_span..key_span,
                proptest::option::weighted(0.85, any::<u8>()),
                proptest::bool::weighted(0.1),
                proptest::bool::weighted(0.05),
                ts.clone()
            )
                .prop_map(|(n, value, with_static, row_deleted, ts)| Op::Row {
                    n,
                    value,
                    with_static,
                    row_deleted,
                    ts,
                }),
            1 => ts.clone().prop_map(Op::PartitionTombstone),
            1 => (any::<u8>(), ts).prop_map(|(v, ts)| Op::StaticMarker(v, ts)),
        ]
    }

    fn deletion(ts: i64) -> DeletionTime {
        DeletionTime {
            local_deletion_time: 1,
            marked_for_delete_at: ts,
        }
    }

    fn cell(value: Option<u8>, ts: i64) -> CellValue {
        match value {
            Some(v) => CellValue::live(vec![v; usize::from(v % 5) + 1], ts),
            None => CellValue::tombstone(ts, 1),
        }
    }

    fn row_for(shape: Shape, op: &Op) -> Option<Row> {
        let clustered = !matches!(shape, Shape::Unclustered);
        let regular = u16::from(clustered);
        Some(match *op {
            Op::Row {
                n,
                value,
                with_static,
                row_deleted,
                ts,
            } => {
                let mut cells = Vec::new();
                if with_static && clustered {
                    cells.push((0, cell(Some(n as u8), ts)));
                }
                cells.push((regular, cell(value, ts)));
                Row {
                    clustering: clustering(shape, n),
                    cells,
                    deletion: if row_deleted {
                        deletion(ts)
                    } else {
                        DeletionTime::LIVE
                    },
                    primary_key_liveness: LivenessInfo::with_timestamp(ts),
                }
            }
            Op::PartitionTombstone(ts) => Row {
                clustering: vec![],
                cells: vec![],
                deletion: deletion(ts),
                primary_key_liveness: LivenessInfo::NONE,
            },
            Op::StaticMarker(v, ts) if clustered => Row {
                clustering: vec![],
                cells: vec![(0, cell(Some(v), ts))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::NONE,
            },
            Op::StaticMarker(..) => return None,
        })
    }

    fn key() -> DecoratedKey {
        DecoratedKey::new(PartitionKey::new(b"pk".to_vec()))
    }

    #[test]
    fn flat_row_cached_size_tracks_partial_and_replaced_images() {
        let schema = schema(Shape::Unclustered);
        let mut part = MemPartition::for_schema(key(), &schema, 1);
        let initial = part.heap_bytes();
        let mut total = initial as isize;
        for (index, ts, len) in [(0, 1, 9), (1, 5, 12), (0, 2, 4), (1, 3, 10), (0, 8, 40)] {
            let row = Arc::new(Row {
                clustering: vec![],
                cells: vec![(index, CellValue::live(vec![7; len], ts))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(ts),
            });
            total += part.upsert(row, &schema).unwrap();
            let Body::Flat(flat) = &part.body else {
                panic!("expected flat partition")
            };
            let saved = flat.row.as_ref().unwrap();
            let bytes = super::super::sharded::estimate_row_size(saved);
            assert_eq!(initial + bytes, total as usize);
            assert_eq!(flat.facts.bytes, bytes);
            assert_eq!(
                flat.facts.dense_max,
                saved.cells.iter().map(|c| c.1.timestamp).max()
            );
        }
    }

    #[test]
    fn flat_row_owns_no_row_vector_and_preserves_snapshots() {
        let schema = schema(Shape::Unclustered);
        let mut part = MemPartition::for_schema(key(), &schema, 1);
        let initial = part.heap_bytes() as isize;
        let row = Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(vec![1], 1))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1),
        });
        let delta = part.upsert(row.clone(), &schema).unwrap();
        assert_eq!(
            delta,
            super::super::sharded::estimate_row_size(&row) as isize
        );
        assert_eq!(initial + delta, part.heap_bytes() as isize);
        let snapshot = part.clone();
        let mut next = (*row).clone();
        next.cells[0].1 = CellValue::live(vec![3, 4, 5], 2);
        let extra = part.upsert(Arc::new(next.clone()), &schema).unwrap();
        assert_eq!(part.heap_bytes() as isize, initial + delta + extra);
        assert!(Arc::ptr_eq(
            &snapshot.partition(&Arc::default()).rows[0],
            &row
        ));
        assert_eq!(*part.partition(&Arc::default()).rows[0], next);
        assert!(part.get_row(b"wrong").unwrap().is_none());
    }

    /// Apply `ops` to both stores, checking contents, size and shape after
    /// every write and every read shape at the end.
    fn check_against_reference(
        shape: Shape,
        ops: &[Op],
        small_rows: usize,
    ) -> std::result::Result<(), TestCaseError> {
        let schema = schema(shape);
        let order = ClusteringComparator::for_schema(&schema);
        let mut reference = Partition {
            key: key(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: Vec::new(),
        };
        let mut trie = MemPartition::for_schema(key(), &schema, small_rows);
        let mut resident = trie.heap_bytes() as isize;
        let mut snapshots: Vec<(MemPartition, Partition)> = Vec::new();
        for (i, op) in ops.iter().enumerate() {
            let Some(row) = row_for(shape, op) else {
                continue;
            };
            let row = Arc::new(row);
            merge_row_into_partition(&mut reference, Arc::clone(&row), &schema)
                .map_err(|e| TestCaseError::fail(format!("reference merge: {e}")))?;
            resident += trie
                .upsert(row, &schema)
                .map_err(|e| TestCaseError::fail(format!("trie upsert: {e}")))?;
            prop_assert_eq!(&trie.to_partition(), &reference, "contents after op {}", i);
            prop_assert_eq!(
                resident,
                trie.heap_bytes() as isize,
                "size delta after op {}",
                i
            );
            prop_assert_eq!(trie.row_count(), reference.rows.len());
            if let Err(broken) = trie.check_shape() {
                return Err(TestCaseError::fail(format!("shape after op {i}: {broken}")));
            }
            // Converts once, past the threshold, and never back.
            prop_assert_eq!(
                trie.is_trie(),
                trie.row_count() > small_rows,
                "representation after op {} ({} rows, threshold {})",
                i,
                trie.row_count(),
                small_rows
            );
            if i % 97 == 0 || trie.row_count() == small_rows {
                snapshots.push((trie.clone(), reference.clone()));
            }
        }
        // Path copying: a clone taken earlier still reads as it was.
        for (snapshot, then) in &snapshots {
            prop_assert_eq!(&snapshot.to_partition(), then, "a held clone changed");
        }
        let probes: Vec<Vec<u8>> = (-40..40).map(|n| clustering(shape, n * 7)).collect();
        for probe in &probes {
            prop_assert_eq!(
                trie.get_row(probe)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?,
                partition_with_matching_clustering(&reference, probe),
                "get_row"
            );
            for limit in [1usize, 3, 200] {
                let slice = RowSlice {
                    after: Some(probe),
                    limit,
                    order: &order,
                };
                prop_assert_eq!(
                    trie.read_slice(slice)
                        .map_err(|e| TestCaseError::fail(e.to_string()))?,
                    slice_partition(&reference, slice),
                    "read_slice after a key, limit {}",
                    limit
                );
            }
        }
        check_ranges(shape, &trie, &reference)?;
        for limit in [0usize, 1, 50] {
            let slice = RowSlice {
                after: None,
                limit,
                order: &order,
            };
            prop_assert_eq!(
                trie.read_slice(slice)
                    .map_err(|e| TestCaseError::fail(e.to_string()))?,
                slice_partition(&reference, slice)
            );
        }
        Ok(())
    }

    /// Every range between a few positions, from both ends, against a filter
    /// over the reference's rows.
    fn check_ranges(
        shape: Shape,
        trie: &MemPartition,
        reference: &Partition,
    ) -> std::result::Result<(), TestCaseError> {
        let mut prefixes: Vec<Vec<u8>> =
            [-300, -50, 0, 49, 210].map(|n| clustering(shape, n)).into();
        if matches!(shape, Shape::IntText) {
            // The first column alone: u16 length and the int.
            prefixes.extend([-1, 0, 2].map(|n| clustering(shape, n * 50)[..6].to_vec()));
        }
        let mut bounds = vec![None];
        for prefix in prefixes {
            bounds.push(Some(RowBound::Before(prefix.clone())));
            bounds.push(Some(RowBound::After(prefix)));
        }
        for start in &bounds {
            for end in &bounds {
                let range = RowRange {
                    start: start.clone(),
                    end: end.clone(),
                };
                let mut inside = reference.clone();
                inside
                    .rows
                    .retain(|r| range.locate(&trie.order, &r.clustering) == Ordering::Equal);
                for direction in [RowDirection::Ascending, RowDirection::Descending] {
                    for limit in [1usize, 5, 100_000] {
                        let mut want = inside.clone();
                        want.rows.truncate(limit);
                        let got = trie
                            .read_range(&range, direction, NonZeroUsize::new(limit).unwrap())
                            .map_err(|e| TestCaseError::fail(e.to_string()))?;
                        prop_assert_eq!(&got.partition, &want, "{:?} {:?}", range, direction);
                        prop_assert_eq!(got.complete, want.rows.len() < limit);
                    }
                    inside.rows.reverse();
                }
            }
        }
        Ok(())
    }

    fn shape() -> impl Strategy<Value = Shape> {
        prop_oneof![
            Just(Shape::Unclustered),
            Just(Shape::Int),
            Just(Shape::Text),
            Just(Shape::Blob),
            Just(Shape::IntText),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]

        /// Random writes over a key span from dense (mostly overwrites) to
        /// sparse (mostly inserts), up to a few leaves' worth of rows, with a
        /// small-partition threshold from "always the trie" (0) to the
        /// default, so most cases cross it mid-run (t_c79b0200).
        #[test]
        fn trie_partition_matches_the_sorted_vec_reference(
            (shape, ops) in (shape(), prop_oneof![Just(20i32), Just(400), Just(5_000)])
                .prop_flat_map(|(shape, span)| (Just(shape), proptest::collection::vec(op(span), 1..700))),
            small_rows in prop_oneof![Just(0usize), Just(1), Just(7), Just(DEFAULT_SMALL_PARTITION_ROWS)]
        ) {
            check_against_reference(shape, &ops, small_rows)?;
        }
    }

    fn row_op(n: i32, ts: i64) -> Op {
        Op::Row {
            n,
            value: Some(n as u8),
            with_static: false,
            row_deleted: false,
            ts,
        }
    }

    /// The split paths proptest reaches only by luck: ascending appends (a new
    /// leaf past the last byte), descending prepends, a full leaf whose rows
    /// share a byte (it moves down a level), and a dense middle.
    #[test]
    fn split_shapes_match_the_reference() {
        let shapes = [Shape::Int, Shape::Text, Shape::Blob, Shape::IntText];
        let runs: [(&str, Vec<Op>); 4] = [
            ("ascending", (0..1_200).map(|n| row_op(n, 1)).collect()),
            (
                "descending",
                (0..1_200).rev().map(|n| row_op(n, 1)).collect(),
            ),
            (
                "interleaved halves",
                (0..600)
                    .flat_map(|n| [row_op(n, 1), row_op(5_000 - n, 1)])
                    .collect(),
            ),
            (
                "strided then filled",
                (0..1_200).map(|n| row_op((n * 37) % 1_200, 2)).collect(),
            ),
        ];
        for shape in shapes {
            for (name, ops) in &runs {
                for small_rows in [0, DEFAULT_SMALL_PARTITION_ROWS] {
                    if let Err(e) = check_against_reference(shape, ops, small_rows) {
                        panic!("{shape:?} {name}, threshold {small_rows}: {e}");
                    }
                }
            }
        }
    }
}

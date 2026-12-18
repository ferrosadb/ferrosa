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

//! The order a table's rows are READ in, derived from its declared
//! `CLUSTERING ORDER BY`.
//!
//! Storage keeps every partition's rows ascending in the clustering columns'
//! CQL type order ([`ClusteringComparator`], t_8f93be9a): the memtable,
//! flush, SSTable row index, compaction, the replica merge and every resume
//! cursor depend on that, and SSTables stay Cassandra-compatible because the
//! column's value bytes are stored unchanged. A column
//! declared `DESC` is therefore a READ-side property. Before this module the
//! read path never applied it, so a `DESC` table read back ascending while
//! `system_schema.columns` said `desc`
//! (`specs/todo/bug-clustering-order-desc-ignored-on-read.md`).
//!
//! [`ClusteringReadOrder`] is derived once per query from the table metadata
//! and carried to every place a SELECT turns partitions into rows. For a table
//! whose clustering columns are all ascending it is the storage order and every
//! method is a no-op, so ascending tables keep their exact behaviour and cost.
//!
//! Comparison is the one clustering comparator, per component in the column's
//! CQL type order, reversed for a `DESC` component. An ascending component
//! therefore compares exactly as storage does, and a `DESC` component exactly
//! reversed.
//!
//! Designed cost, documented: reordering needs a whole partition, so for a
//! non-ascending table the fragments of a wide partition are folded back into
//! one partition before its rows are emitted (`O(one partition)` resident),
//! and no read may cap rows inside a partition before the reorder (the cap
//! would keep the storage-first rows, not the declared-first ones).

use std::cmp::Ordering;
use std::sync::Arc;

use ferrosa_cluster::write_path::PartitionResultStream;
use ferrosa_common::ClusteringComparator;
use ferrosa_schema::{ClusteringOrder, TableMetadata};
use ferrosa_sstable::types::{Partition, Row};
use futures::StreamExt as _;

/// Per-component read direction of a table's clustering key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusteringReadOrder {
    /// `true` at position `i` when clustering column `i` is declared `DESC`.
    descending: Vec<bool>,
    /// The clustering columns' type order, with the declared directions.
    order: ClusteringComparator,
}

impl ClusteringReadOrder {
    /// The read order a table declares.
    pub fn of_table(table: &TableMetadata) -> Self {
        let types = table.clustering_key.iter().map(|(name, _)| {
            match table.columns.get(name) {
                Some(column) => ferrosa_schema::cql_to_marshal_type(&column.column_type),
                None => {
                    // Metadata whose clustering key names a column it does
                    // not define is corrupt; order that component as bytes
                    // and say so rather than refuse every read of the table.
                    tracing::error!(
                        keyspace = %table.keyspace,
                        table = %table.name,
                        column = %name,
                        "clustering key names an undefined column; ordering it as raw bytes"
                    );
                    "blob".to_string()
                }
            }
        });
        Self::new(types, table.clustering_key.iter().map(|(_, order)| *order))
    }

    /// The read order for clustering columns of opaque byte values declared
    /// with `orders`, in key order.
    pub fn from_orders(orders: impl IntoIterator<Item = ClusteringOrder>) -> Self {
        let orders: Vec<ClusteringOrder> = orders.into_iter().collect();
        Self::new(orders.iter().map(|_| "blob"), orders.iter().copied())
    }

    /// The read order for clustering columns of `types` declared with
    /// `orders`, both in key order.
    pub fn new<S: AsRef<str>>(
        types: impl IntoIterator<Item = S>,
        orders: impl IntoIterator<Item = ClusteringOrder>,
    ) -> Self {
        let descending: Vec<bool> = orders
            .into_iter()
            .map(|order| order == ClusteringOrder::Desc)
            .collect();
        let order = ClusteringComparator::with_directions(types, descending.iter().copied());
        Self { descending, order }
    }

    /// Whether reads already arrive in this order, so nothing needs reordering.
    pub fn is_storage_order(&self) -> bool {
        !self.descending.iter().any(|desc| *desc)
    }

    /// Compare two encoded clustering keys in declared read order.
    pub fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.order.compare(a, b)
    }

    /// Whether a row at `clustering` comes AFTER `cursor` in read order, i.e.
    /// it has not been delivered by a page that ended at `cursor`.
    pub fn is_after(&self, clustering: &[u8], cursor: &[u8]) -> bool {
        self.compare(clustering, cursor) == Ordering::Greater
    }

    /// Reorder one partition's storage-ordered rows into read order.
    pub fn order_rows(&self, rows: &mut [Arc<Row>]) {
        if self.is_storage_order() {
            return;
        }
        if self.descending == [true] {
            // Storage order exactly reversed: no comparisons needed.
            rows.reverse();
            return;
        }
        rows.sort_by(|x, y| self.compare(&x.clustering, &y.clustering));
    }

    /// Reorder every partition's rows into read order. Consecutive fragments
    /// of one partition (a keyed index consult yields one row per item) are
    /// folded into one partition first, because a fragment alone cannot be
    /// reordered — the same fold [`Self::order_stream`] applies to a stream.
    pub fn order_partitions(&self, partitions: &mut Vec<Partition>) {
        if self.is_storage_order() {
            return;
        }
        fold_adjacent_fragments(partitions);
        for partition in partitions.iter_mut() {
            self.order_rows(&mut partition.rows);
        }
    }

    /// The row position a secondary-index walk resumes strictly after, for a
    /// page that ended at `cursor`.
    ///
    /// The index walks rows in storage order. For a table in storage order the
    /// cursor itself is the resume point. For any other declared order the
    /// delivered rows of the cursor's partition are not a storage-order
    /// prefix, so the walk reopens that whole partition (`(pk, [])` sorts
    /// before every row of `pk`) and the page collector drops the delivered
    /// rows by comparing in declared order ([`Self::is_after`]).
    pub fn index_resume_position(
        &self,
        cursor: ferrosa_index::RowPosition,
    ) -> ferrosa_index::RowPosition {
        if self.is_storage_order() {
            return cursor;
        }
        ferrosa_index::RowPosition {
            partition_key: cursor.partition_key,
            clustering_key: Vec::new(),
        }
    }

    /// Wrap a partition stream so each partition arrives whole and in read
    /// order. Consecutive fragments of one partition (wide partitions stream
    /// as fragments) are folded first, because a fragment alone cannot be
    /// reordered. Errors are forwarded in place, never swallowed.
    pub fn order_stream(&self, stream: PartitionResultStream) -> PartitionResultStream {
        if self.is_storage_order() {
            return stream;
        }
        let state = FoldState {
            inner: stream,
            held: None,
            done: false,
            order: self.clone(),
        };
        Box::pin(futures::stream::unfold(state, FoldState::next_partition))
    }
}

/// Fold runs of adjacent partitions with the same key into one partition,
/// keeping the first fragment's key, deletion and static row (as
/// [`ClusteringReadOrder::order_stream`] does).
fn fold_adjacent_fragments(partitions: &mut Vec<Partition>) {
    let mut folded: Vec<Partition> = Vec::with_capacity(partitions.len());
    for fragment in partitions.drain(..) {
        match folded.last_mut() {
            Some(held) if held.key == fragment.key => held.rows.extend(fragment.rows),
            _ => folded.push(fragment),
        }
    }
    *partitions = folded;
}

/// Folding state for [`ClusteringReadOrder::order_stream`].
struct FoldState {
    inner: PartitionResultStream,
    held: Option<Partition>,
    done: bool,
    order: ClusteringReadOrder,
}

type FoldItem = ferrosa_cluster::error::Result<Partition>;

impl FoldState {
    fn finish(&mut self, mut partition: Partition) -> Partition {
        self.order.order_rows(&mut partition.rows);
        partition
    }

    async fn next_partition(mut self) -> Option<(FoldItem, Self)> {
        if self.done {
            return self.held.take().map(|p| {
                let p = self.finish(p);
                (Ok(p), self)
            });
        }
        loop {
            match self.inner.next().await {
                Some(Ok(fragment)) => match self.held.as_mut() {
                    Some(held) if held.key == fragment.key => held.rows.extend(fragment.rows),
                    Some(_) => {
                        let complete = self.held.replace(fragment).expect("held checked");
                        let complete = self.finish(complete);
                        return Some((Ok(complete), self));
                    }
                    None => self.held = Some(fragment),
                },
                // A failure is surfaced at once. The held partition is not
                // emitted after it: the consumer aborts the query on the error.
                Some(Err(error)) => {
                    self.held = None;
                    self.done = true;
                    return Some((Err(error), self));
                }
                None => {
                    self.done = true;
                    let p = self.held.take()?;
                    let p = self.finish(p);
                    return Some((Ok(p), self));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn composite(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = Vec::new();
        for part in parts {
            out.extend_from_slice(&(part.len() as u16).to_be_bytes());
            out.extend_from_slice(part);
        }
        out
    }

    fn row(clustering: Vec<u8>) -> Arc<Row> {
        Arc::new(Row {
            clustering,
            cells: Vec::new(),
            deletion: ferrosa_sstable::types::DeletionTime::default(),
            primary_key_liveness: ferrosa_sstable::types::LivenessInfo::default(),
        })
    }

    #[test]
    fn ascending_tables_keep_storage_order_untouched() {
        let order = ClusteringReadOrder::from_orders([ClusteringOrder::Asc, ClusteringOrder::None]);
        assert!(order.is_storage_order());
        let mut rows = vec![row(vec![2]), row(vec![1])];
        order.order_rows(&mut rows);
        assert_eq!(
            rows[0].clustering,
            [2],
            "storage order must not be re-sorted"
        );
    }

    #[test]
    fn a_single_desc_column_reverses_storage_order() {
        let order = ClusteringReadOrder::from_orders([ClusteringOrder::Desc]);
        let mut rows = vec![row(vec![1]), row(vec![2]), row(vec![3])];
        order.order_rows(&mut rows);
        let got: Vec<u8> = rows.iter().map(|r| r.clustering[0]).collect();
        assert_eq!(got, [3, 2, 1]);
        assert!(
            order.is_after(&[1], &[2]),
            "1 is read after 2 in DESC order"
        );
        assert!(!order.is_after(&[3], &[2]));
    }

    #[test]
    fn mixed_components_each_follow_their_own_direction() {
        let order = ClusteringReadOrder::from_orders([ClusteringOrder::Asc, ClusteringOrder::Desc]);
        let mut rows = vec![
            row(composite(&[&[1], &[1]])),
            row(composite(&[&[1], &[2]])),
            row(composite(&[&[2], &[1]])),
            row(composite(&[&[2], &[2]])),
        ];
        order.order_rows(&mut rows);
        let got: Vec<Vec<u8>> = rows.iter().map(|r| r.clustering.clone()).collect();
        assert_eq!(
            got,
            [
                composite(&[&[1], &[2]]),
                composite(&[&[1], &[1]]),
                composite(&[&[2], &[2]]),
                composite(&[&[2], &[1]]),
            ]
        );
    }
}

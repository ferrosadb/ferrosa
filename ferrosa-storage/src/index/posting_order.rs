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

//! The one order index postings are filed, merged, sought and resumed in.
//!
//! Correctness: an index read returns each partition's rows in the table's
//! TYPED clustering order, and a paged read resumes after a row without
//! skipping or repeating one, only if every place that orders postings — the
//! memtable index, the sidecar writer, its binary-search seek, the merge of
//! sources, the resume compare and the cluster merge of node streams — uses
//! this same order.
//! Last revised: 2026-12-03
//! Last changed: introduced; postings used to be ordered by raw clustering
//! bytes, which put `-1` after `1` for a signed, uuid or composite key
//! (t_81752c74).
//!
//! The order is `(partition key bytes, clustering key by the table's
//! ascending [`ClusteringComparator`])`. Partition keys stay in byte order:
//! that is the order index reads have always returned partitions in, and the
//! intersection merge-join depends on it. A partition posting `(pk, [])`
//! sorts before every row of `pk`, because the comparator sorts an empty key
//! first.
//!
//! [`RowPosition`] and [`RowPositionRef`] are deliberately not `Ord`, so a
//! posting cannot be ordered any other way by accident.

use std::cmp::Ordering;

use ferrosa_common::ClusteringComparator;
use ferrosa_index::RowPosition;

use super::sidecar::RowPositionRef;

/// The order of a table's index postings. Cheap to clone; comparing never
/// allocates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostingOrder {
    clustering: ClusteringComparator,
}

impl PostingOrder {
    /// Postings of a table whose clustering columns order by `clustering`.
    /// Storage keeps every column ascending (`DESC` is applied when rows are
    /// read), so any declared direction is dropped.
    pub fn new(clustering: &ClusteringComparator) -> Self {
        Self {
            clustering: clustering.ascending(),
        }
    }

    /// Postings of a table with `schema`.
    pub fn for_schema(schema: &ferrosa_common::schema::TableSchema) -> Self {
        Self::new(&ClusteringComparator::for_schema(schema))
    }

    /// Postings whose clustering keys are opaque bytes ordered bytewise: a
    /// single `blob` clustering column. For tests and tools whose keys are
    /// not typed values.
    pub fn opaque_bytes() -> Self {
        Self::new(&ClusteringComparator::from_types(["blob"]))
    }

    /// Raw byte order of `(partition key, clustering key)`: the order a
    /// version 2 sidecar was written in. Only for validating such a file
    /// before converting it; never for ordering postings.
    pub(crate) fn raw_bytes() -> Self {
        Self::new(&ClusteringComparator::legacy_bytewise())
    }

    /// The clustering comparator, ascending.
    pub fn clustering(&self) -> &ClusteringComparator {
        &self.clustering
    }

    /// Whether this order equals raw byte order of `(partition key,
    /// clustering key)` for every valid key, so postings filed in byte order
    /// (sidecar version 2) are already in this order.
    pub fn is_bytewise_compatible(&self) -> bool {
        self.clustering.is_bytewise_compatible()
    }

    /// Compare two row positions.
    pub fn rows(&self, a: RowPositionRef<'_>, b: RowPositionRef<'_>) -> Ordering {
        a.partition_key
            .cmp(b.partition_key)
            .then_with(|| self.clustering.compare(a.clustering_key, b.clustering_key))
    }

    /// Compare two owned row positions.
    pub fn owned_rows(&self, a: &RowPosition, b: &RowPosition) -> Ordering {
        self.rows(RowPositionRef::from(a), RowPositionRef::from(b))
    }

    /// Compare two `(index key, row)` entries: index key bytes, then row.
    pub fn entries(
        &self,
        a: (&[u8], RowPositionRef<'_>),
        b: (&[u8], RowPositionRef<'_>),
    ) -> Ordering {
        a.0.cmp(b.0).then_with(|| self.rows(a.1, b.1))
    }

    /// Compare two clustering keys of one partition.
    pub fn clustering_keys(&self, a: &[u8], b: &[u8]) -> Ordering {
        self.clustering.compare(a, b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int(v: i32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }

    fn pos<'a>(pk: &'a [u8], ck: &'a [u8]) -> RowPositionRef<'a> {
        RowPositionRef {
            partition_key: pk,
            clustering_key: ck,
        }
    }

    /// Signed clustering keys order by value within a partition, partitions
    /// by bytes, and a partition posting sorts before its partition's rows.
    #[test]
    fn rows_order_partition_bytes_then_typed_clustering() {
        let order = PostingOrder::new(&ClusteringComparator::from_types(["int"]));
        let (minus, plus) = (int(-1), int(1));
        assert_eq!(
            order.rows(pos(b"a", &minus), pos(b"a", &plus)),
            Ordering::Less
        );
        assert_eq!(
            order.rows(pos(b"a", &plus), pos(b"b", &minus)),
            Ordering::Less
        );
        assert_eq!(
            order.rows(pos(b"a", b""), pos(b"a", &minus)),
            Ordering::Less
        );
        assert!(!order.is_bytewise_compatible());
        // Negative control: the bytes alone disagree.
        assert!(minus > plus);
    }

    /// A declared DESC direction does not reach the posting order: storage
    /// keeps every column ascending.
    #[test]
    fn declared_directions_are_dropped() {
        let desc = ClusteringComparator::with_directions(["int"], [true]);
        let order = PostingOrder::new(&desc);
        assert_eq!(
            order.clustering_keys(&int(-1), &int(1)),
            Ordering::Less,
            "postings stay ascending"
        );
    }

    #[test]
    fn opaque_bytes_is_bytewise() {
        let order = PostingOrder::opaque_bytes();
        assert!(order.is_bytewise_compatible());
        assert_eq!(order.clustering_keys(&[0xFF], &[0x01]), Ordering::Greater);
    }
}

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

//! One page of a clustering range, merged from several partial reads of it.
//! Correctness: Paging to the end returns the rows of a full merge, in order,
//! each once, whatever page size each source stopped at.
//! Last revised: 2026-12-17
//! Last changed: Added, so a row limit cannot hide rows (t_321e923b, t_9f9249c0).
//!
//! Every source (a memtable, an SSTable, a replica) reads up to a number of its
//! own rows. One that stopped there has not said what it holds further on: a
//! newer version of another source's next row, a deletion of it, or a row
//! between two of them. So a page ends where the first such source stopped,
//! and says what is left of the range. It may hold no live row at all, when
//! every row in it is deleted; the caller reads on with what is left.

use std::cmp::Ordering;
use std::num::NonZeroUsize;

use ferrosa_common::{ClusteringComparator, RowBound, RowRange};
use ferrosa_sstable::reader::{RangeSlice, RowDirection};
use ferrosa_sstable::types::Partition;

use crate::merge::merge_partitions;

/// Merged rows of a range.
#[derive(Debug, Clone, PartialEq)]
pub struct RangePage {
    /// The partition's deletion and static row, and the page's rows in the
    /// direction read. Deleted rows are kept, for a merge with other replicas.
    pub partition: Partition,
    /// What is left to read; `None` when the page reaches the range's end.
    pub rest: Option<RowRange>,
}

/// Merge what `sources`, in precedence order, read of `range` in `direction`.
/// `None` when no source holds the partition.
pub fn merge_range_page(
    mut sources: Vec<RangeSlice>,
    range: &RowRange,
    direction: RowDirection,
    order: &ClusteringComparator,
) -> Option<RangePage> {
    // `Less` when `a` is read before `b`.
    let read_order = |a: &[u8], b: &[u8]| match direction {
        RowDirection::Ascending => order.compare(a, b),
        RowDirection::Descending => order.compare(b, a),
    };
    let end = sources
        .iter()
        .filter(|source| !source.complete)
        .filter_map(|source| source.partition.rows.last())
        .map(|row| row.clustering.clone())
        .min_by(|a, b| read_order(a, b));
    for source in &mut sources {
        let rows = &mut source.partition.rows;
        if let Some(end) = &end {
            let kept =
                rows.partition_point(|row| read_order(&row.clustering, end) != Ordering::Greater);
            rows.truncate(kept);
        }
        if direction == RowDirection::Descending {
            // The merge takes and returns rows in clustering order.
            rows.reverse();
        }
    }
    if sources.is_empty() {
        return None;
    }
    let partitions = sources.into_iter().map(|source| source.partition).collect();
    let mut partition = merge_partitions(partitions, order);
    if direction == RowDirection::Descending {
        partition.rows.reverse();
    }
    let rest = end.map(|end| rest_after(range, direction, end));
    Some(RangePage { partition, rest })
}

/// What is left of `range` once the row `last` has been read.
fn rest_after(range: &RowRange, direction: RowDirection, last: Vec<u8>) -> RowRange {
    match direction {
        RowDirection::Ascending => RowRange {
            start: Some(RowBound::After(last)),
            end: range.end.clone(),
        },
        RowDirection::Descending => RowRange {
            start: range.start.clone(),
            end: Some(RowBound::Before(last)),
        },
    }
}

impl RangePage {
    /// Add the page that follows this one.
    pub(crate) fn append(&mut self, next: RangePage) {
        let deletion = next.partition.deletion;
        // The newer deletion already took effect on the rows of `next`. A merge
        // with another replica must know, or it would bring them back.
        if deletion.marked_for_delete_at > self.partition.deletion.marked_for_delete_at {
            self.partition.deletion = deletion;
        }
        self.partition.rows.extend(next.partition.rows);
        self.rest = next.rest;
    }

    /// Keep the first `rows` rows; the others are left to read.
    pub(crate) fn truncate(
        &mut self,
        rows: NonZeroUsize,
        range: &RowRange,
        direction: RowDirection,
    ) {
        if self.partition.rows.len() <= rows.get() {
            return;
        }
        self.partition.rows.truncate(rows.get());
        let last = self.partition.rows.last().map(|row| row.clustering.clone());
        self.rest = last.map(|last| rest_after(range, direction, last));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use proptest::prelude::*;

    fn order() -> ClusteringComparator {
        ClusteringComparator::from_types(["org.apache.cassandra.db.marshal.Int32Type"])
    }

    /// `(ck, timestamp, deleted)`.
    type Write = (i32, i64, bool);

    fn row((ck, ts, deleted): Write) -> Arc<Row> {
        Arc::new(if deleted {
            Row {
                clustering: ck.to_be_bytes().to_vec(),
                cells: vec![],
                deletion: DeletionTime::new(ts, 1),
                primary_key_liveness: LivenessInfo::NONE,
            }
        } else {
            Row {
                clustering: ck.to_be_bytes().to_vec(),
                cells: vec![(0, CellValue::live(ts.to_be_bytes().to_vec(), ts))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(ts),
            }
        })
    }

    /// One source's whole partition: one write per clustering key.
    fn source(writes: &[Write], deleted_at: Option<i64>) -> Partition {
        let by_key: std::collections::BTreeMap<i32, Write> =
            writes.iter().map(|w| (w.0, *w)).collect();
        Partition {
            key: DecoratedKey::new(PartitionKey::from(b"k".as_slice())),
            deletion: deleted_at.map_or(DeletionTime::LIVE, |at| DeletionTime::new(at, 1)),
            static_row: None,
            rows: by_key.into_values().map(row).collect(),
        }
    }

    /// What a seek into `partition` returns.
    fn read(
        partition: &Partition,
        range: &RowRange,
        direction: RowDirection,
        limit: usize,
    ) -> RangeSlice {
        let mut partition = partition.clone();
        partition
            .rows
            .retain(|r| range.locate(&order(), &r.clustering) == Ordering::Equal);
        if direction == RowDirection::Descending {
            partition.rows.reverse();
        }
        partition.rows.truncate(limit);
        let complete = partition.rows.len() < limit;
        RangeSlice {
            partition,
            complete,
        }
    }

    /// Read `range` to its end, source `i` stopping after `limits[i]` rows.
    fn read_all(
        sources: &[Partition],
        limits: &[usize],
        range: &RowRange,
        direction: RowDirection,
    ) -> Vec<Arc<Row>> {
        let mut rest = Some(range.clone());
        let mut rows = Vec::new();
        for _ in 0..10_000 {
            let Some(range) = rest else {
                return rows;
            };
            let slices = sources
                .iter()
                .zip(limits)
                .map(|(source, limit)| read(source, &range, direction, *limit))
                .collect();
            let page = merge_range_page(slices, &range, direction, &order()).unwrap();
            rows.extend(page.partition.rows);
            rest = page.rest;
        }
        panic!("paging did not end");
    }

    #[test]
    fn a_page_of_deleted_rows_says_what_is_left() {
        let old = source(&[(1, 1, false), (2, 1, false), (3, 1, false)], None);
        let new = source(&[(1, 2, true), (2, 2, true)], None);
        let range = RowRange::default();
        let slices = [&new, &old]
            .map(|s| read(s, &range, RowDirection::Ascending, 2))
            .into();
        let page = merge_range_page(slices, &range, RowDirection::Ascending, &order()).unwrap();
        assert!(page.partition.rows.iter().all(|r| !r.deletion.is_live()));
        let left = RowRange {
            start: Some(RowBound::After(2_i32.to_be_bytes().to_vec())),
            end: None,
        };
        assert_eq!(page.rest, Some(left));
    }

    #[test]
    fn no_source_is_no_partition() {
        let page = merge_range_page(
            vec![],
            &RowRange::default(),
            RowDirection::Ascending,
            &order(),
        );
        assert_eq!(page, None);
    }

    /// Up to four sources with their own writes, deletions and page sizes.
    #[test]
    fn pages_add_up_to_a_full_merge() {
        let writes = prop::collection::vec((-20..20i32, 1..6i64, any::<bool>()), 0..40);
        let deleted_at = prop::option::weighted(0.2, 1..6i64);
        let end = || prop::option::of((-22..22i32, any::<bool>()));
        let reads = (
            prop::collection::vec((writes, deleted_at, 1..9usize), 1..5),
            end(),
            end(),
            any::<bool>(),
        );
        ferrosa_common::property_check::check(512, &reads, |(sources, from, to, descending)| {
            let bound = |(ck, after): (i32, bool)| {
                let key = ck.to_be_bytes().to_vec();
                if after {
                    RowBound::After(key)
                } else {
                    RowBound::Before(key)
                }
            };
            let range = RowRange {
                start: from.map(bound),
                end: to.map(bound),
            };
            let direction = if descending {
                RowDirection::Descending
            } else {
                RowDirection::Ascending
            };
            let limits: Vec<usize> = sources.iter().map(|s| s.2).collect();
            let sources: Vec<Partition> = sources
                .iter()
                .map(|(writes, at, _)| source(writes, *at))
                .collect();
            let mut want = merge_partitions(sources.clone(), &order()).rows;
            want.retain(|r| range.locate(&order(), &r.clustering) == Ordering::Equal);
            if descending {
                want.reverse();
            }
            assert_eq!(read_all(&sources, &limits, &range, direction), want);
        });
    }
}

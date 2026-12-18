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

//! Reading part of a partition: the rows between two clustering positions.
//! Correctness: Returns the rows a full read has inside the range, in the order
//! asked for, and says whether the range holds more.
//! Last revised: 2026-12-17
//! Last changed: Added, so a range costs its rows and not its partition (t_321e923b).
//!
//! A partition with a row index is entered at the range's first row (or its
//! last, in reverse) and left at the first row outside it. These are decoded
//! from the start of the partition instead, because no index in them answers
//! where a range begins:
//! - a partition too small to have a row index;
//! - a Cassandra row index, whose entries are block separators and not rows;
//! - a file of clustering-order version 1 whose byte order is not the table's
//!   order. Its whole partition is decoded and sorted.
//!
//! Bounds are in storage order, which is ascending in every column: a caller
//! reading a `DESC` table asks for the other direction.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::Arc;

use ferrosa_common::{Result, RowBound, RowRange};

use super::{PartitionLookup, PointKey, SSTableReader};
use crate::data::DataReader;
use crate::io::ReadAt;
use crate::row_index::{RowIndexEntry, RowIndexFormat};
use crate::statistics::ClusteringRowOrder;
use crate::trie::seek::{self, Side};
use crate::types::{Partition, Row};

/// Which end of the range is read first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowDirection {
    Ascending,
    Descending,
}

/// Some rows of a range, and whether they are all of it.
#[derive(Debug)]
pub struct RangeSlice {
    /// The partition's deletion and static row, and the rows read, in the
    /// direction asked for.
    pub partition: Partition,
    /// False when the read stopped at its row limit, so the range may go on
    /// after the last row here.
    pub complete: bool,
}

/// The rows read so far.
struct Rows {
    rows: Vec<Arc<Row>>,
    complete: bool,
}

impl<R: ReadAt> SSTableReader<R> {
    /// Read up to `limit` rows of `range` from the partition `key`, without
    /// the bloom filter check; see [`Self::read_admitted_partition`]. The
    /// limit counts rows of this file, deleted ones included, so a caller
    /// that merges files must not take `limit` rows as that many live ones.
    pub fn read_admitted_partition_range(
        &self,
        key: &PointKey<'_>,
        range: &RowRange,
        direction: RowDirection,
        limit: NonZeroUsize,
    ) -> Result<Option<RangeSlice>> {
        let (data_position, entry) = match self.lookup_point_key(key)? {
            PartitionLookup::RowIndex { position } => {
                let entry = self.read_row_index_entry(&self.rows, position)?;
                (entry.data_position, Some(entry))
            }
            PartitionLookup::DataDirect { position } => (position, None),
            PartitionLookup::NotFound => return Ok(None),
        };
        let source = self.point_read_source(&self.data)?;
        let mut reader = DataReader::new(&source, &self.stored, data_position);
        let Some((key, deletion, static_row)) = reader.read_partition_header_only()? else {
            return Ok(None);
        };
        let read = match entry.filter(|_| self.row_index_orders_rows()) {
            Some(entry) => match direction {
                RowDirection::Ascending => self.seek_forward(&entry, range, limit)?,
                RowDirection::Descending => self.seek_backward(&entry, range, limit)?,
            },
            None => self.scan_for_range(&mut reader, range, direction, limit)?,
        };
        Ok(Some(RangeSlice {
            partition: Partition {
                key,
                deletion,
                static_row,
                rows: read.rows,
            },
            complete: read.complete,
        }))
    }

    /// Whether the row index has an entry per row, in the table's order.
    fn row_index_orders_rows(&self) -> bool {
        self.row_index_format == RowIndexFormat::Ferrosa && !self.rows_need_resort()
    }

    fn seek_forward(
        &self,
        entry: &RowIndexEntry,
        range: &RowRange,
        limit: NonZeroUsize,
    ) -> Result<Rows> {
        let mut read = Rows {
            rows: Vec::new(),
            complete: true,
        };
        let (key, side) = self.trie_position(range.start.as_ref(), Side::Before);
        let Some(offset) = seek::first_from(&self.rows, entry.trie_root, &key, side)? else {
            return Ok(read);
        };
        let source = self.point_read_source(&self.data)?;
        let mut reader =
            DataReader::new(&source, &self.stored, entry.data_position + offset as u64);
        while let Some(row) = reader.read_next_clustered_row()? {
            match range.locate(&self.clustering_cmp, &row.clustering) {
                Ordering::Less => continue,
                Ordering::Greater => break,
                Ordering::Equal => {}
            }
            read.rows.push(Arc::new(row));
            if read.rows.len() == limit.get() {
                read.complete = false;
                break;
            }
        }
        Ok(read)
    }

    fn seek_backward(
        &self,
        entry: &RowIndexEntry,
        range: &RowRange,
        limit: NonZeroUsize,
    ) -> Result<Rows> {
        let mut read = Rows {
            rows: Vec::new(),
            complete: true,
        };
        let (mut key, mut side) = self.trie_position(range.end.as_ref(), Side::After);
        let source = self.point_read_source(&self.data)?;
        while let Some(offset) = seek::last_until(&self.rows, entry.trie_root, &key, side)? {
            let position = entry.data_position + offset as u64;
            let mut reader = DataReader::new(&source, &self.stored, position);
            let row = reader.read_next_clustered_row()?.ok_or_else(|| {
                ferrosa_common::Error::InvalidData(format!(
                    "the row index names a row at {position}, and there is none"
                ))
            })?;
            if range.locate(&self.clustering_cmp, &row.clustering) == Ordering::Less {
                break;
            }
            key.clear();
            self.stored_order.encode_sort_key(&row.clustering, &mut key);
            side = Side::Before;
            read.rows.push(Arc::new(row));
            if read.rows.len() == limit.get() {
                read.complete = false;
                break;
            }
        }
        Ok(read)
    }

    /// `bound` as a position in the row index; `open` is the side of every key.
    fn trie_position(&self, bound: Option<&RowBound>, open: Side) -> (Vec<u8>, Side) {
        let (prefix, side) = match bound {
            None => return (Vec::new(), open),
            Some(RowBound::Before(prefix)) => (prefix, Side::Before),
            Some(RowBound::After(prefix)) => (prefix, Side::After),
        };
        let mut key = Vec::with_capacity(prefix.len() + 8);
        self.stored_order.encode_sort_key_prefix(prefix, &mut key);
        if side == Side::After
            && self.row_order == ClusteringRowOrder::LegacyBytewise
            && self.header.clustering_types.len() == 1
        {
            // These keys are the raw value, which may begin a longer one:
            // "abc" is after "ab", not under it. The next key there can be is
            // the value and a zero byte.
            key.push(0);
            return (key, Side::Before);
        }
        (key, side)
    }

    /// Find the range by decoding the partition from its first row.
    fn scan_for_range(
        &self,
        reader: &mut DataReader<'_, impl ReadAt>,
        range: &RowRange,
        direction: RowDirection,
        limit: NonZeroUsize,
    ) -> Result<Rows> {
        if self.rows_need_resort() {
            return self.sort_for_range(reader, range, direction, limit);
        }
        let mut kept = VecDeque::new();
        let mut complete = true;
        while let Some(row) = reader.read_next_clustered_row()? {
            match range.locate(&self.clustering_cmp, &row.clustering) {
                Ordering::Less => continue,
                Ordering::Greater => break,
                Ordering::Equal => kept.push_back(Arc::new(row)),
            }
            match direction {
                RowDirection::Ascending if kept.len() == limit.get() => {
                    complete = false;
                    break;
                }
                RowDirection::Descending if kept.len() > limit.get() => {
                    complete = false;
                    kept.pop_front();
                }
                _ => {}
            }
        }
        let mut rows = Vec::from(kept);
        if direction == RowDirection::Descending {
            rows.reverse();
        }
        Ok(Rows { rows, complete })
    }

    /// The same for a file whose rows are not in the table's order.
    fn sort_for_range(
        &self,
        reader: &mut DataReader<'_, impl ReadAt>,
        range: &RowRange,
        direction: RowDirection,
        limit: NonZeroUsize,
    ) -> Result<Rows> {
        let mut rows = Vec::new();
        while let Some(row) = reader.read_next_clustered_row()? {
            if range.locate(&self.clustering_cmp, &row.clustering) == Ordering::Equal {
                rows.push(Arc::new(row));
            }
        }
        self.resort_rows(&mut rows);
        if direction == RowDirection::Descending {
            rows.reverse();
        }
        let complete = rows.len() <= limit.get();
        rows.truncate(limit.get());
        Ok(Rows { rows, complete })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reader::SSTableComponents;
    use crate::statistics::SerializationHeader;
    use crate::types::{DeletionTime, LivenessInfo};
    use crate::writer::{SSTableWriter, WriteOptions};
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};

    /// A clustering-order version 1 file: its rows are in raw byte order.
    fn version_1(clustering_type: &str, mut keys: Vec<Vec<u8>>) -> SSTableReader<Vec<u8>> {
        keys.sort();
        let header = SerializationHeader {
            min_timestamp: 1_000,
            min_local_deletion_time: 0,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec![clustering_type.into()],
            static_columns: vec![],
            regular_columns: vec![(
                b"v".to_vec(),
                "org.apache.cassandra.db.marshal.UTF8Type".into(),
            )],
            complex_collections: false,
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65_536,
            verify_output: true,
            format: Default::default(),
            output_cache: Default::default(),
        };
        let row = |clustering: Vec<u8>| Row {
            cells: vec![(0, CellValue::live(clustering.clone(), 1_000))],
            clustering,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1_000),
        };
        let mut writer = SSTableWriter::new(options, header);
        writer.write_legacy_clustering_order_v1();
        writer
            .add_partition(&Partition {
                key: key(),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: keys.into_iter().map(row).map(Arc::new).collect(),
            })
            .unwrap();
        let output = writer.finish().unwrap();
        assert!(!output.rows.is_empty(), "test setup: no row index");
        let reader = SSTableReader::open(SSTableComponents {
            data: output.data,
            partitions: output.partitions,
            rows: output.rows,
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();
        assert_eq!(reader.row_order, ClusteringRowOrder::LegacyBytewise);
        reader
    }

    fn key() -> DecoratedKey {
        DecoratedKey::new(PartitionKey::from(b"k".as_slice()))
    }

    /// Every range between two of `values`, both ways, two rows at a time.
    fn check(reader: &SSTableReader<Vec<u8>>, values: &[Vec<u8>]) {
        let all = reader.get_partition(&key()).unwrap().unwrap().rows;
        let mut bounds = vec![None];
        for value in values {
            bounds.push(Some(RowBound::Before(value.clone())));
            bounds.push(Some(RowBound::After(value.clone())));
        }
        for start in &bounds {
            for end in &bounds {
                let range = RowRange {
                    start: start.clone(),
                    end: end.clone(),
                };
                let mut want = all.clone();
                want.retain(|r| {
                    range.locate(&reader.clustering_cmp, &r.clustering) == Ordering::Equal
                });
                let read = |direction, limit| {
                    let limit = NonZeroUsize::new(limit).unwrap();
                    reader
                        .read_admitted_partition_range(
                            &PointKey::new(&key()),
                            &range,
                            direction,
                            limit,
                        )
                        .unwrap()
                        .unwrap()
                        .partition
                        .rows
                };
                let first = &want[..want.len().min(2)];
                assert!(read(RowDirection::Ascending, 1_000) == want, "{range:?}");
                assert!(read(RowDirection::Ascending, 2) == first, "{range:?}");
                want.reverse();
                let last = &want[..want.len().min(2)];
                assert!(read(RowDirection::Descending, 1_000) == want, "{range:?}");
                assert!(read(RowDirection::Descending, 2) == last, "{range:?}");
            }
        }
    }

    /// Raw text keys: "ab" is the start of "abc" and "ab0", and not their
    /// prefix as a clustering value.
    #[test]
    fn version_1_text_rows_are_found_by_value() {
        let mut keys: Vec<Vec<u8>> = ["a", "ab", "ab\0", "ab0", "abc", "b"]
            .map(|t| t.as_bytes().to_vec())
            .into();
        keys.extend((0..40).map(|n| format!("m{n:02}").into_bytes()));
        let reader = version_1("org.apache.cassandra.db.marshal.UTF8Type", keys.clone());
        assert!(!reader.rows_need_resort());
        let probes = ["", "a", "aa", "ab", "ab0", "abc", "m07", "m39", "z"];
        check(&reader, &probes.map(|t| t.as_bytes().to_vec()));
    }

    /// Raw int keys put the negative numbers last, so these are sorted first.
    #[test]
    fn version_1_int_rows_come_back_in_number_order() {
        let keys = (-30..30_i32).map(|n| n.to_be_bytes().to_vec()).collect();
        let reader = version_1("org.apache.cassandra.db.marshal.Int32Type", keys);
        assert!(reader.rows_need_resort());
        check(
            &reader,
            &[-99, -30, -1, 0, 7, 99].map(|n: i32| n.to_be_bytes().to_vec()),
        );
    }
}

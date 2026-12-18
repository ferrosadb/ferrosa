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

//! A range read of a partition returns what a full read has in the range, and
//! reads the range and not the partition (t_321e923b).

use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering as Atomic};
use std::sync::Arc;

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, Result, RowBound, RowRange};
use ferrosa_sstable::compression::Compression;
use ferrosa_sstable::fnf::SstableFormat;
use ferrosa_sstable::io::ReadAt;
use ferrosa_sstable::reader::{PointKey, RowDirection, SSTableComponents, SSTableReader};
use ferrosa_sstable::statistics::SerializationHeader;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_sstable::writer::{SSTableWriter, WriteOptions};

const INT: &str = "org.apache.cassandra.db.marshal.Int32Type";
const TEXT: &str = "org.apache.cassandra.db.marshal.UTF8Type";
const WRITTEN: i64 = 1_800_000_000_000_000;

/// Component bytes that count what is read from them.
struct Counted {
    bytes: Vec<u8>,
    read: Arc<AtomicU64>,
}

impl ReadAt for Counted {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let n = self.bytes.read_at(buf, offset)?;
        self.read.fetch_add(n as u64, Atomic::Relaxed);
        Ok(n)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.bytes.len() as u64)
    }
}

struct Table {
    reader: SSTableReader<Counted>,
    read: Arc<AtomicU64>,
}

fn key() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::from(b"k".as_slice()))
}

fn row(clustering: Vec<u8>) -> Arc<Row> {
    let value = format!("{:->200}", format!("{clustering:02x?}"));
    Arc::new(Row {
        clustering,
        cells: vec![(0, CellValue::live(value.into_bytes(), WRITTEN))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(WRITTEN),
    })
}

/// One partition holding a row per clustering key, which must be in order.
fn table(clustering_types: &[&str], keys: &[Vec<u8>]) -> Table {
    table_as(SstableFormat::Bti, None, clustering_types, keys)
}

fn table_as(
    format: SstableFormat,
    compression: Option<Compression>,
    clustering_types: &[&str],
    keys: &[Vec<u8>],
) -> Table {
    let header = SerializationHeader {
        min_timestamp: WRITTEN,
        min_local_deletion_time: 0,
        min_ttl: 0,
        max_timestamp: i64::MAX,
        key_type: TEXT.into(),
        clustering_types: clustering_types.iter().map(|t| t.to_string()).collect(),
        static_columns: vec![],
        regular_columns: vec![(b"v".to_vec(), TEXT.into())],
        complex_collections: false,
    };
    let options = WriteOptions {
        compression,
        bloom_fp_chance: 0.01,
        chunk_size: 4_096,
        verify_output: true,
        format,
        output_cache: Default::default(),
    };
    let mut writer = SSTableWriter::new(options, header);
    writer
        .add_partition(&Partition {
            key: key(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: keys.iter().cloned().map(row).collect(),
        })
        .unwrap();
    let output = writer.finish().unwrap();
    let read = Arc::new(AtomicU64::new(0));
    let counted = |bytes| Counted {
        bytes,
        read: read.clone(),
    };
    let reader = SSTableReader::open(SSTableComponents {
        data: counted(output.data),
        partitions: counted(output.partitions),
        rows: counted(output.rows),
        filter: output.filter,
        compression_info: output.compression_info,
        statistics: output.statistics,
    })
    .unwrap();
    Table { reader, read }
}

fn int(v: i32) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}

fn pair(text: &str, n: i32) -> Vec<u8> {
    let mut out = component(text.as_bytes());
    out.extend(component(&int(n)));
    out
}

fn component(value: &[u8]) -> Vec<u8> {
    let mut out = (value.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(value);
    out
}

/// Read all of `range`, `limit` rows at a time, each read starting where the
/// last one stopped.
fn read_in_pages<R: ReadAt>(
    reader: &SSTableReader<R>,
    key: &DecoratedKey,
    range: &RowRange,
    direction: RowDirection,
    limit: usize,
) -> Vec<Arc<Row>> {
    let limit = NonZeroUsize::new(limit).unwrap();
    let mut range = range.clone();
    let mut rows: Vec<Arc<Row>> = Vec::new();
    for _ in 0..10_000 {
        let slice = reader
            .read_admitted_partition_range(&PointKey::new(key), &range, direction, limit)
            .unwrap()
            .expect("the partition exists");
        assert!(slice.partition.rows.len() <= limit.get());
        assert!(slice.complete || slice.partition.rows.len() == limit.get());
        rows.extend(slice.partition.rows);
        if slice.complete {
            return rows;
        }
        let last = rows.last().expect("a full page").clustering.clone();
        match direction {
            RowDirection::Ascending => range.start = Some(RowBound::After(last)),
            RowDirection::Descending => range.end = Some(RowBound::Before(last)),
        }
    }
    panic!("paging did not end");
}

/// Every range between two of `bounds`, both ways, against a full read.
fn check_ranges<R: ReadAt>(
    reader: &SSTableReader<R>,
    key: &DecoratedKey,
    bounds: &[Option<RowBound>],
) {
    let full = reader
        .get_partition(key)
        .unwrap()
        .expect("the partition exists")
        .rows;
    let order = reader.clustering_comparator();
    for start in bounds {
        for end in bounds {
            let range = RowRange {
                start: start.clone(),
                end: end.clone(),
            };
            let mut want = full.clone();
            want.retain(|r| range.locate(order, &r.clustering) == Ordering::Equal);
            for limit in [3, 1_000_000] {
                let got = read_in_pages(reader, key, &range, RowDirection::Ascending, limit);
                assert!(got == want, "{range:?} ascending, {limit} at a time");
            }
            want.reverse();
            for limit in [3, 1_000_000] {
                let got = read_in_pages(reader, key, &range, RowDirection::Descending, limit);
                assert!(got == want, "{range:?} descending, {limit} at a time");
            }
        }
    }
}

fn both_sides(prefixes: impl IntoIterator<Item = Vec<u8>>) -> Vec<Option<RowBound>> {
    let mut bounds = vec![None];
    for prefix in prefixes {
        bounds.push(Some(RowBound::Before(prefix.clone())));
        bounds.push(Some(RowBound::After(prefix)));
    }
    bounds
}

/// Even keys from -60: bounds fall on rows, between rows, and outside them,
/// on both sides of zero.
#[test]
fn every_range_of_an_indexed_partition_matches_a_full_read() {
    let keys: Vec<Vec<u8>> = (-30..30).map(|n| int(n * 2)).collect();
    let table = table(&[INT], &keys);
    check_ranges(
        &table.reader,
        &key(),
        &both_sides([-99, -60, -7, 0, 1, 58, 99].map(int)),
    );
}

/// The same from compressed chunks and from `fnf` frames. The partition spans
/// several of each.
#[test]
fn every_range_matches_a_full_read_in_every_file_format() {
    let keys: Vec<Vec<u8>> = (-200..200).map(|n| int(n * 2)).collect();
    for (format, compression) in [
        (SstableFormat::Bti, Some(Compression::Lz4)),
        (SstableFormat::Fnf, None),
        (SstableFormat::Fnf, Some(Compression::Lz4)),
    ] {
        let table = table_as(format, compression, &[INT], &keys);
        assert_eq!(table.reader.is_fnf(), format == SstableFormat::Fnf);
        let bounds = both_sides([-401, -400, 33, 398].map(int));
        check_ranges(&table.reader, &key(), &bounds);
    }
}

/// Below 32 rows no row index is written.
#[test]
fn every_range_of_a_partition_without_an_index_matches_a_full_read() {
    let keys: Vec<Vec<u8>> = (-5..5).map(|n| int(n * 2)).collect();
    let table = table(&[INT], &keys);
    check_ranges(
        &table.reader,
        &key(),
        &both_sides([-99, -10, -1, 4, 99].map(int)),
    );
}

/// Two clustering columns: bounds on the first alone, and on both. "a" and
/// "ab" show that a bound on "a" is not a bound on texts starting with it.
#[test]
fn every_range_of_two_clustering_columns_matches_a_full_read() {
    let mut keys = Vec::new();
    for text in ["a", "ab", "b"] {
        keys.extend((-10..10).map(|n| pair(text, n)));
    }
    let table = table(&[TEXT, INT], &keys);
    let mut prefixes: Vec<Vec<u8>> = ["", "a", "aa", "ab", "c"]
        .iter()
        .map(|t| component(t.as_bytes()))
        .collect();
    prefixes.extend([pair("a", -3), pair("ab", 99), pair("b", 9)]);
    check_ranges(&table.reader, &key(), &both_sides(prefixes));
}

/// One text column: a value may begin another one.
#[test]
fn every_range_of_text_keys_matches_a_full_read() {
    let mut keys: Vec<Vec<u8>> = ["a", "ab", "ab\0", "ab0", "abc", "b"]
        .map(|t| t.as_bytes().to_vec())
        .into();
    keys.extend((0..40).map(|n| format!("m{n:02}").into_bytes()));
    let table = table(&[TEXT], &keys);
    let probes = ["", "a", "aa", "ab", "ab\0", "abc", "m07", "m39", "z"];
    let bounds = both_sides(probes.map(|t| t.as_bytes().to_vec()));
    check_ranges(&table.reader, &key(), &bounds);
}

/// Files a real Cassandra 5.0 wrote: their row index holds blocks, not rows.
#[test]
fn every_range_of_a_cassandra_partition_matches_a_full_read() {
    for fixture in [
        "cassandra_snappy",
        "cassandra_deflate",
        "cassandra_lz4_compacted",
    ] {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(fixture);
        let read = |name: &str| std::fs::read(dir.join(name)).unwrap();
        let reader = SSTableReader::open(SSTableComponents {
            data: read("Data.db"),
            partitions: read("Partitions.db"),
            rows: read("Rows.db"),
            filter: read("Filter.db"),
            compression_info: Some(read("CompressionInfo.db")),
            statistics: read("Statistics.db"),
        })
        .unwrap();
        let key = DecoratedKey::new(PartitionKey::from(b"alpha".as_slice()));
        let bounds = both_sides([-1, 0, 77, 199, 200].map(int));
        check_ranges(&reader, &key, &bounds);
    }
}

/// The bytes read for 20 rows in the middle, at the start and at the end do
/// not grow with the partition.
#[test]
fn a_range_reads_its_rows_and_not_the_partition() {
    let cost = |rows: i32, direction, start: i32| {
        let keys: Vec<Vec<u8>> = (0..rows).map(int).collect();
        let table = table(&[INT], &keys);
        let range = RowRange {
            start: Some(RowBound::Before(int(start))),
            end: Some(RowBound::Before(int(start + 20))),
        };
        table.read.store(0, Atomic::Relaxed);
        let got = read_in_pages(&table.reader, &key(), &range, direction, 1_000);
        assert_eq!(got.len(), 20);
        table.read.load(Atomic::Relaxed)
    };
    for direction in [RowDirection::Ascending, RowDirection::Descending] {
        for place in [0, 1, 2] {
            let start = |rows: i32| (rows - 20) / 2 * place;
            let small = cost(1_000, direction, start(1_000));
            let large = cost(10_000, direction, start(10_000));
            eprintln!("{direction:?} at {place}/2: {small} B of 1000 rows, {large} B of 10000");
            assert!(
                large < small * 3 / 2,
                "{direction:?} at {place}/2: 20 rows read {small} B from 1,000 rows \
                 and {large} B from 10,000"
            );
        }
    }
}

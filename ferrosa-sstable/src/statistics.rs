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

//! Statistics.db reader and writer for Cassandra BTI SSTables.
//!
//! The Statistics.db file contains four CRC32-checksummed components:
//!
//! | Ordinal | Name                   | Description                                     |
//! |---------|------------------------|-------------------------------------------------|
//! | 0       | ValidationMetadata     | Partitioner class name + Bloom filter FP chance  |
//! | 1       | CompactionMetadata     | HyperLogLogPlus cardinality estimate (opaque)    |
//! | 2       | StatsMetadata          | Timestamps, sizes, histograms (opaque for now)   |
//! | 3       | SerializationHeader    | Column definitions for Data.db delta decoding    |
//!
//! # File layout
//!
//! ```text
//! [i32 component_count]
//! [i32 ordinal, i32 offset] * component_count   // TOC
//! [component data]                                // concatenated
//! [u32 crc32] * component_count                   // one per component
//! ```
//!
//! The CRC32 checksum for each component covers that component's serialized bytes.

use ferrosa_common::{Error, Result};

use crate::varint;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// All four components of a Statistics.db file.
#[derive(Debug, Clone)]
pub struct Statistics {
    pub validation: ValidationMetadata,
    pub compaction: CompactionMetadata,
    pub stats: StatsMetadata,
    pub header: SerializationHeader,
    /// What the writer observed about the write times it stored, or `None`
    /// for a file whose writer did not record them (written before the
    /// trailer existed, or by Cassandra). See [`WriteTimeBounds`].
    pub write_time_bounds: Option<WriteTimeBounds>,
}

/// What an SSTable writer observed about the data it wrote, recorded so a
/// point read can prove the file holds nothing newer than what it already
/// read (`ferrosa-storage/specs/point-read-early-exit.md`).
///
/// These are facts about the bytes in `Data.db`, gathered at the one place
/// every row and partition deletion is encoded. They do not depend on the
/// [`SerializationHeader`] the writer's caller supplied, whose
/// `max_timestamp` is caller-computed and does not cover partition deletions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteTimeBounds {
    /// Largest timestamp written anywhere in the file: cell, primary-key
    /// liveness, row deletion or partition deletion. `i64::MIN` when the file
    /// holds no timestamp at all.
    pub max_timestamp: i64,
    /// At least one partition was written with a non-live deletion.
    pub has_partition_deletion: bool,
    /// At least one row (clustered or static) was written with a non-live
    /// deletion.
    pub has_row_deletion: bool,
    /// At least one static row was written.
    pub has_static_row: bool,
}

impl WriteTimeBounds {
    /// The bounds of a file nothing has been written to yet.
    pub const EMPTY: WriteTimeBounds = WriteTimeBounds {
        max_timestamp: i64::MIN,
        has_partition_deletion: false,
        has_row_deletion: false,
        has_static_row: false,
    };

    const FLAG_PARTITION_DELETION: u8 = 0x01;
    const FLAG_ROW_DELETION: u8 = 0x02;
    const FLAG_STATIC_ROW: u8 = 0x04;
    const KNOWN_FLAGS: u8 =
        Self::FLAG_PARTITION_DELETION | Self::FLAG_ROW_DELETION | Self::FLAG_STATIC_ROW;

    fn observe_timestamp(&mut self, timestamp: i64) {
        self.max_timestamp = self.max_timestamp.max(timestamp);
    }

    /// Record a partition's deletion as it is encoded.
    pub fn observe_partition_deletion(&mut self, deletion: crate::types::DeletionTime) {
        if !deletion.is_live() {
            self.has_partition_deletion = true;
            self.observe_timestamp(deletion.marked_for_delete_at);
        }
    }

    /// Record one row (static or clustered) as it is encoded.
    pub fn observe_row(&mut self, row: &crate::types::Row, is_static: bool) {
        self.has_static_row |= is_static;
        self.observe_timestamp(row.primary_key_liveness.timestamp);
        if !row.deletion.is_live() {
            self.has_row_deletion = true;
            self.observe_timestamp(row.deletion.marked_for_delete_at);
        }
        for (_, cell) in &row.cells {
            self.observe_timestamp(cell.timestamp);
        }
    }

    fn encode(&self, out: &mut Vec<u8>) {
        let mut flags = 0u8;
        if self.has_partition_deletion {
            flags |= Self::FLAG_PARTITION_DELETION;
        }
        if self.has_row_deletion {
            flags |= Self::FLAG_ROW_DELETION;
        }
        if self.has_static_row {
            flags |= Self::FLAG_STATIC_ROW;
        }
        out.extend_from_slice(WRITE_TIME_BOUNDS_MAGIC);
        out.push(WRITE_TIME_BOUNDS_VERSION);
        out.push(flags);
        out.extend_from_slice(&self.max_timestamp.to_be_bytes());
    }

    /// Decode the trailer if `data` is exactly one well-formed trailer of a
    /// known version with no unknown flag bit. Anything else is "no bounds":
    /// the file is then read on every point read, which is always correct.
    fn decode(data: &[u8]) -> Option<Self> {
        if data.len() != WRITE_TIME_BOUNDS_LEN
            || &data[..4] != WRITE_TIME_BOUNDS_MAGIC
            || data[4] != WRITE_TIME_BOUNDS_VERSION
        {
            return None;
        }
        let flags = data[5];
        if flags & !Self::KNOWN_FLAGS != 0 {
            return None;
        }
        Some(WriteTimeBounds {
            max_timestamp: i64::from_be_bytes(data[6..14].try_into().ok()?),
            has_partition_deletion: flags & Self::FLAG_PARTITION_DELETION != 0,
            has_row_deletion: flags & Self::FLAG_ROW_DELETION != 0,
            has_static_row: flags & Self::FLAG_STATIC_ROW != 0,
        })
    }
}

/// Marks the [`WriteTimeBounds`] trailer of the SerializationHeader component.
const WRITE_TIME_BOUNDS_MAGIC: &[u8; 4] = b"FWTB";
const WRITE_TIME_BOUNDS_VERSION: u8 = 1;
/// Magic (4) + version (1) + flags (1) + max timestamp (8).
const WRITE_TIME_BOUNDS_LEN: usize = 14;

/// Ordinal 0 — partitioner class name and Bloom filter false-positive chance.
#[derive(Debug, Clone)]
pub struct ValidationMetadata {
    /// Fully-qualified Java class name, e.g.
    /// `"org.apache.cassandra.dht.Murmur3Partitioner"`.
    pub partitioner_class: String,
    /// Bloom filter false-positive chance, typically 0.01.
    pub bloom_fp_chance: f64,
}

/// Ordinal 1 — HyperLogLogPlus cardinality estimate (stored as opaque bytes).
#[derive(Debug, Clone)]
pub struct CompactionMetadata {
    pub data: Vec<u8>,
}

/// Ordinal 2 — aggregate statistics (stored as opaque bytes for now).
#[derive(Debug, Clone)]
pub struct StatsMetadata {
    pub data: Vec<u8>,
}

/// The order an SSTable's rows are stored in within each partition
/// (t_8f93be9a). This is the SSTable's clustering-order format version.
///
/// | version | marker | order |
/// |---|---|---|
/// | 1 (legacy) | clustered table, EMPTY StatsMetadata (every ferrosa writer before t_8f93be9a) | raw clustering bytes |
/// | 2 | [`TYPED_CLUSTERING_ORDER_MARKER`] as the StatsMetadata of a clustered table | [`ferrosa_common::ClusteringComparator`] |
///
/// A clustered SSTable written by Cassandra carries its real (non-empty)
/// StatsMetadata and is in Cassandra's type order, which is the same order as
/// version 2. Tables without clustering columns hold one row per partition and
/// are always [`ClusteringRowOrder::Typed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusteringRowOrder {
    /// Rows ordered by the table's clustering comparator (version 2).
    Typed,
    /// Rows ordered by raw clustering bytes (version 1, before t_8f93be9a).
    LegacyBytewise,
}

/// StatsMetadata payload that marks a ferrosa-written clustered SSTable as
/// clustering-order version 2. Before it, ferrosa wrote an EMPTY StatsMetadata
/// for every clustered table (Cassandra-format clustered stats are not
/// serialized yet: see [`build_simple_bti_stats_metadata`]), so the marker is
/// unambiguous and needs no new component file.
pub const TYPED_CLUSTERING_ORDER_MARKER: &[u8] = b"ferrosa:clustering-order:v2:typed";

impl StatsMetadata {
    /// The StatsMetadata a ferrosa writer stores for a clustered table.
    pub fn typed_clustering_order() -> Self {
        Self {
            data: TYPED_CLUSTERING_ORDER_MARKER.to_vec(),
        }
    }

    /// The clustering-order version of an SSTable with this StatsMetadata and
    /// `header`.
    pub fn clustering_row_order(&self, header: &SerializationHeader) -> ClusteringRowOrder {
        if !header.clustering_types.is_empty() && self.data.is_empty() {
            ClusteringRowOrder::LegacyBytewise
        } else {
            ClusteringRowOrder::Typed
        }
    }

    /// The layout of this SSTable's Rows.db entries (t_de515fd2).
    ///
    /// Ferrosa writes Rows.db entries only for clustered tables, and every
    /// ferrosa writer stores an EMPTY StatsMetadata (version 1) or
    /// [`TYPED_CLUSTERING_ORDER_MARKER`] (version 2) for a clustered table
    /// (see [`build_simple_bti_stats_metadata`]). Any other StatsMetadata is
    /// Cassandra's real statistics, so its Rows.db is Cassandra's layout.
    pub fn row_index_format(&self) -> crate::row_index::RowIndexFormat {
        if self.data.is_empty() || self.data == TYPED_CLUSTERING_ORDER_MARKER {
            crate::row_index::RowIndexFormat::Ferrosa
        } else {
            crate::row_index::RowIndexFormat::Cassandra
        }
    }
}

/// Build Cassandra 5 BTI StatsMetadata for a simple primary-key table.
///
/// Ferrosa only needs a small subset of Cassandra's full statistics model for
/// import/read compatibility: sane histograms, no commit-log intervals, live
/// deletion markers, no tombstones, an all-clustering slice, row/cell counts,
/// and the actual first/last partition keys. The byte layout follows Apache
/// Cassandra 5.0's `StatsMetadataSerializer` for BTI SSTables.
///
/// This intentionally returns `None` for clustered tables until the clustered
/// min/max `Slice` serializer is implemented here. Callers must then either use
/// their legacy path or surface that clustered Cassandra import is unsupported.
pub fn build_simple_bti_stats_metadata(
    header: &SerializationHeader,
    first_key: &[u8],
    last_key: &[u8],
    partition_count: u64,
    total_rows: u64,
    total_columns_set: u64,
    compression_ratio: f64,
) -> Option<StatsMetadata> {
    if !header.clustering_types.is_empty() {
        return None;
    }

    let mut out = Vec::new();

    write_estimated_histogram(&mut out, 156, partition_count);
    write_estimated_histogram(&mut out, 119, total_columns_set.max(partition_count));

    // CommitLogPosition.NONE for the upper bound.
    write_commitlog_position_none(&mut out);

    let max_timestamp = if header.max_timestamp == i64::MAX {
        header.min_timestamp
    } else {
        header.max_timestamp
    };
    out.extend_from_slice(&header.min_timestamp.to_be_bytes());
    out.extend_from_slice(&max_timestamp.to_be_bytes());

    // Cassandra 5 uses unsigned deletion-time ints in this format; -1 marks
    // no local deletion time.
    out.extend_from_slice(&(-1_i32).to_be_bytes());
    out.extend_from_slice(&(-1_i32).to_be_bytes());

    out.extend_from_slice(&header.min_ttl.to_be_bytes());
    out.extend_from_slice(&0_i32.to_be_bytes());
    out.extend_from_slice(&compression_ratio.to_be_bytes());

    // Empty TombstoneHistogram: maxBinSize=0, size=0.
    out.extend_from_slice(&0_i32.to_be_bytes());
    out.extend_from_slice(&0_i32.to_be_bytes());

    // sstableLevel=0, repairedAt=0.
    out.extend_from_slice(&0_i32.to_be_bytes());
    out.extend_from_slice(&0_i64.to_be_bytes());

    // Improved min/max: empty clustering type list and Slice.ALL. With zero
    // clustering columns this is start kind=INCL_START_BOUND,size=0 and end
    // kind=INCL_END_BOUND,size=0.
    out.push(0);
    out.extend_from_slice(&[0x01, 0x00, 0x00, 0x06, 0x00, 0x00]);

    out.push(0); // hasLegacyCounterShards=false
    out.extend_from_slice(&(total_columns_set as i64).to_be_bytes());
    out.extend_from_slice(&(total_rows as i64).to_be_bytes());

    // Commit-log lower bound NONE and an empty interval set.
    write_commitlog_position_none(&mut out);
    out.extend_from_slice(&0_i32.to_be_bytes());

    out.push(0); // pendingRepair absent
    out.push(0); // isTransient=false
    out.push(0); // originatingHostId absent
    out.push(0); // hasPartitionLevelDeletions=false

    write_vint_prefixed_bytes(&mut out, first_key);
    write_vint_prefixed_bytes(&mut out, last_key);
    out.extend_from_slice(&f64::NAN.to_be_bytes());

    Some(StatsMetadata { data: out })
}

/// Ordinal 3 — column definitions needed for Data.db delta decoding.
#[derive(Debug, Clone)]
pub struct SerializationHeader {
    pub min_timestamp: i64,
    pub min_local_deletion_time: i32,
    pub min_ttl: i32,
    /// Maximum cell timestamp across all partitions in this SSTable.
    ///
    /// Computed during flush by scanning all cell timestamps. When reading
    /// a Cassandra-produced SSTable (which does not store this in the
    /// serialization header), defaults to `i64::MAX` as a conservative
    /// sentinel. Not serialized to the binary Statistics.db format.
    pub max_timestamp: i64,
    /// CQL type of the partition key, e.g. `"org.apache.cassandra.db.marshal.UTF8Type"`.
    pub key_type: String,
    /// CQL types of the clustering columns.
    pub clustering_types: Vec<String>,
    /// Static columns: (name bytes, CQL type string).
    pub static_columns: Vec<(Vec<u8>, String)>,
    /// Regular columns: (name bytes, CQL type string).
    pub regular_columns: Vec<(Vec<u8>, String)>,
    /// Whether non-frozen collection / UDT columns are stored as Cassandra's
    /// per-element **complex** cells (cell-count + cell-paths) rather than
    /// Ferrosa's legacy **whole-value** single cell. Carried on the header so it
    /// flows to every `DataReader`/`SSTableWriter` uniformly (a per-SSTable
    /// format switch). `false` = legacy whole-value (Ferrosa's current writes);
    /// Cassandra-sourced SSTables are complex → set `true` when reading them.
    ///
    /// NOT YET serialized to the binary Statistics.db (like `max_timestamp`);
    /// defaults `false` on read. Persisting it is deferred to when Ferrosa itself
    /// writes complex collections (D-write) so old whole-value and new complex
    /// SSTables coexist on the native read path (t_b7cec413).
    pub complex_collections: bool,
}

// ---------------------------------------------------------------------------
// Top-level read / write
// ---------------------------------------------------------------------------

/// Deserialize a complete Statistics.db file from `data`.
///
/// Cassandra's Statistics.db layout has inline CRC32 checksums:
///
/// ```text
/// [i32 component_count]
/// [i32 CRC of count]
/// [toc: (i32 ordinal, i32 offset) * component_count]
/// [i32 CRC of TOC]
/// [component_0 bytes] [i32 CRC]
/// [component_1 bytes] [i32 CRC]
/// ...
/// ```
///
/// Offsets in the TOC are relative to the first component byte (after the
/// TOC CRC). Each component's CRC follows its data inline.
pub fn read_statistics(data: &[u8]) -> Result<Statistics> {
    if data.len() < 8 {
        return Err(Error::InvalidFormat(
            "Statistics.db too short for component count + CRC".into(),
        ));
    }

    let component_count = i32_be(data, 0) as usize;
    if component_count != 4 {
        return Err(Error::InvalidFormat(format!(
            "expected 4 components, got {component_count}"
        )));
    }

    // Verify CRC of component count.
    let count_crc_expected = u32_be(data, 4);
    let count_crc_actual = crc32_of_i32(component_count as i32);
    if count_crc_expected != count_crc_actual {
        return Err(Error::from(ferrosa_common::ErrorKind::ChecksumMismatch {
            expected: count_crc_expected,
            actual: count_crc_actual,
        }));
    }

    // TOC: component_count * (ordinal i32, offset i32), starting at byte 8.
    let toc_size = component_count * 8;
    let toc_start = 8;
    let toc_end = toc_start + toc_size;
    if data.len() < toc_end + 4 {
        return Err(Error::InvalidFormat(
            "Statistics.db too short for TOC + CRC".into(),
        ));
    }

    // Verify CRC of TOC — Cassandra uses a cumulative CRC: the CRC32 object
    // is NOT reset after writing the count CRC, so the TOC CRC covers
    // count bytes + TOC bytes (skipping the count CRC itself).
    let toc_crc_expected = u32_be(data, toc_end);
    let toc_crc_actual = {
        let mut h = crc32fast::Hasher::new();
        h.update(&data[0..4]); // count bytes
        h.update(&data[toc_start..toc_end]); // TOC bytes
        h.finalize()
    };
    if toc_crc_expected != toc_crc_actual {
        return Err(Error::from(ferrosa_common::ErrorKind::ChecksumMismatch {
            expected: toc_crc_expected,
            actual: toc_crc_actual,
        }));
    }

    // Parse TOC entries and sort by ordinal.
    let mut toc: Vec<(i32, i32)> = Vec::with_capacity(component_count);
    for i in 0..component_count {
        let base = toc_start + i * 8;
        let ordinal = i32_be(data, base);
        let offset = i32_be(data, base + 4);
        toc.push((ordinal, offset));
    }
    toc.sort_by_key(|&(ord, _)| ord);

    // Offsets in the TOC are absolute positions within the file.
    // Each component's data ends 4 bytes before the next component starts
    // (the 4-byte inline CRC).
    let mut components: Vec<(i32, &[u8])> = Vec::with_capacity(component_count);
    for (idx, &(ordinal, offset)) in toc.iter().enumerate() {
        let comp_start = offset as usize;
        let comp_end = if idx + 1 < component_count {
            toc[idx + 1].1 as usize - 4
        } else {
            data.len() - 4
        };
        if comp_start > comp_end || comp_end > data.len() {
            return Err(Error::InvalidFormat(format!(
                "component {ordinal} has invalid range {comp_start}..{comp_end}"
            )));
        }
        let comp_data = &data[comp_start..comp_end];

        // CRC follows inline after the component data.
        let expected_crc = u32_be(data, comp_end);
        let actual_crc = crc32fast::hash(comp_data);
        if expected_crc != actual_crc {
            return Err(Error::from(ferrosa_common::ErrorKind::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
            }));
        }

        components.push((ordinal, comp_data));
    }

    // Extract each component by ordinal.
    let find = |ord: i32| -> Result<&[u8]> {
        components
            .iter()
            .find(|&&(o, _)| o == ord)
            .map(|&(_, d)| d)
            .ok_or_else(|| Error::InvalidFormat(format!("missing component ordinal {ord}")))
    };

    let validation = read_validation_metadata(find(0)?)?;
    let compaction = CompactionMetadata {
        data: find(1)?.to_vec(),
    };
    let stats = StatsMetadata {
        data: find(2)?.to_vec(),
    };
    let (header, write_time_bounds) = read_serialization_header_with_bounds(find(3)?)?;

    Ok(Statistics {
        validation,
        compaction,
        stats,
        header,
        write_time_bounds,
    })
}

/// Serialize a `Statistics` into the Statistics.db binary format.
///
/// Produces the Cassandra-compatible layout with inline CRC32 checksums.
pub fn write_statistics(stats: &Statistics) -> Vec<u8> {
    // Serialize each component.
    let comp0 = write_validation_metadata(&stats.validation);
    let comp1 = stats.compaction.data.clone();
    let comp2 = stats.stats.data.clone();
    let comp3 =
        write_serialization_header_with_bounds(&stats.header, stats.write_time_bounds.as_ref());

    let components: [(i32, &[u8]); 4] = [(0, &comp0), (1, &comp1), (2, &comp2), (3, &comp3)];

    let component_count: i32 = 4;

    let mut out = Vec::new();

    // Component count + CRC.
    out.extend_from_slice(&component_count.to_be_bytes());
    out.extend_from_slice(&crc32_of_i32(component_count).to_be_bytes());

    // TOC: ordinal + offset pairs. Offsets are absolute file positions.
    // Header is: count(4) + count_crc(4) + toc(n*8) + toc_crc(4).
    let header_size = 4 + 4 + (component_count as usize * 8) + 4;
    let toc_start = out.len();
    let mut offset: i32 = header_size as i32;
    for &(ordinal, d) in &components {
        out.extend_from_slice(&ordinal.to_be_bytes());
        out.extend_from_slice(&offset.to_be_bytes());
        // Next offset = current offset + component data len + 4 bytes CRC
        offset += d.len() as i32 + 4;
    }
    let toc_end = out.len();

    // Cumulative CRC: count bytes + TOC bytes (Cassandra doesn't reset the CRC).
    let toc_crc = {
        let mut h = crc32fast::Hasher::new();
        h.update(&out[0..4]); // count bytes
        h.update(&out[toc_start..toc_end]); // TOC bytes
        h.finalize()
    };
    out.extend_from_slice(&toc_crc.to_be_bytes());

    // Component data, each followed by its inline CRC.
    for &(_, d) in &components {
        out.extend_from_slice(d);
        let crc = crc32fast::hash(d);
        out.extend_from_slice(&crc.to_be_bytes());
    }

    out
}

// ---------------------------------------------------------------------------
// ValidationMetadata (ordinal 0)
// ---------------------------------------------------------------------------

fn read_validation_metadata(data: &[u8]) -> Result<ValidationMetadata> {
    if data.len() < 2 {
        return Err(Error::InvalidFormat("ValidationMetadata too short".into()));
    }
    let (class, consumed) = read_utf8_string(data)?;
    let rest = &data[consumed..];
    if rest.len() < 8 {
        return Err(Error::InvalidFormat(
            "ValidationMetadata missing bloom_fp_chance".into(),
        ));
    }
    let bloom_fp_chance = f64::from_be_bytes(rest[..8].try_into().unwrap());
    Ok(ValidationMetadata {
        partitioner_class: class,
        bloom_fp_chance,
    })
}

fn write_validation_metadata(v: &ValidationMetadata) -> Vec<u8> {
    let mut out = Vec::new();
    write_utf8_string(&mut out, &v.partitioner_class);
    out.extend_from_slice(&v.bloom_fp_chance.to_be_bytes());
    out
}

// ---------------------------------------------------------------------------
// SerializationHeader (ordinal 3)
// ---------------------------------------------------------------------------

/// Epoch constants for delta-encoding in the SerializationHeader.
const TIMESTAMP_EPOCH: i64 = 1_442_880_000_000_000; // Sept 22, 2015 00:00 UTC, microseconds
const DELETION_TIME_EPOCH: i32 = 1_442_880_000; // Same date, seconds
const TTL_EPOCH: i32 = 0;

/// Decode a `SerializationHeader` from its binary representation.
///
/// All fields use unsigned varints. The min_timestamp, min_local_deletion_time,
/// and min_ttl are delta-encoded against epoch constants.
pub fn read_serialization_header(data: &[u8]) -> Result<SerializationHeader> {
    read_serialization_header_with_bounds(data).map(|(header, _)| header)
}

/// [`read_serialization_header`] plus the [`WriteTimeBounds`] trailer, when
/// the component carries a well-formed one.
pub fn read_serialization_header_with_bounds(
    data: &[u8],
) -> Result<(SerializationHeader, Option<WriteTimeBounds>)> {
    let mut pos = 0;

    let min_timestamp = (read_uvint_u64(data, &mut pos)? as i64).wrapping_add(TIMESTAMP_EPOCH);
    let min_local_deletion_time =
        (read_uvint_u32(data, &mut pos)? as i32).wrapping_add(DELETION_TIME_EPOCH);
    let min_ttl = (read_uvint_u32(data, &mut pos)? as i32).wrapping_add(TTL_EPOCH);

    let key_type = read_vint_prefixed_string(data, &mut pos)?;

    let clustering_count = read_uvint_u32(data, &mut pos)? as usize;
    let mut clustering_types = Vec::with_capacity(clustering_count);
    for _ in 0..clustering_count {
        clustering_types.push(read_vint_prefixed_string(data, &mut pos)?);
    }

    let static_count = read_uvint_u32(data, &mut pos)? as usize;
    let mut static_columns = Vec::with_capacity(static_count);
    for _ in 0..static_count {
        let name = read_vint_prefixed_bytes(data, &mut pos)?;
        let typ = read_vint_prefixed_string(data, &mut pos)?;
        static_columns.push((name, typ));
    }

    let regular_count = read_uvint_u32(data, &mut pos)? as usize;
    let mut regular_columns = Vec::with_capacity(regular_count);
    for _ in 0..regular_count {
        let name = read_vint_prefixed_bytes(data, &mut pos)?;
        let typ = read_vint_prefixed_string(data, &mut pos)?;
        regular_columns.push((name, typ));
    }

    // Ferrosa extensions appended after the standard Cassandra fields:
    // `[max_timestamp uvint]?[complex_collections byte]?`. Absent → defaults
    // (Cassandra-produced SSTables lack both).
    let max_timestamp = if pos < data.len() {
        read_uvint_u64(data, &mut pos)
            .ok()
            .map_or(i64::MAX, |v| (v as i64).wrapping_add(TIMESTAMP_EPOCH))
    } else {
        i64::MAX
    };
    // A trailing byte after max_timestamp is the complex_collections flag.
    let complex_collections = pos < data.len() && data[pos] != 0;
    // The write-time bounds trailer follows the complex_collections byte,
    // which is always present (0 or 1) in a file that carries the trailer.
    let write_time_bounds = data.get(pos + 1..).and_then(WriteTimeBounds::decode);

    Ok((
        SerializationHeader {
            complex_collections,
            min_timestamp,
            min_local_deletion_time,
            min_ttl,
            max_timestamp,
            key_type,
            clustering_types,
            static_columns,
            regular_columns,
        },
        write_time_bounds,
    ))
}

/// Encode a `SerializationHeader` into its binary representation.
///
/// All fields use unsigned varints. The min_timestamp, min_local_deletion_time,
/// and min_ttl are delta-encoded against epoch constants.
pub fn write_serialization_header(h: &SerializationHeader) -> Vec<u8> {
    write_serialization_header_with_bounds(h, None)
}

/// [`write_serialization_header`] followed by the [`WriteTimeBounds`]
/// trailer when `bounds` is given. With `None` the bytes are exactly what
/// `write_serialization_header` always produced.
pub fn write_serialization_header_with_bounds(
    h: &SerializationHeader,
    bounds: Option<&WriteTimeBounds>,
) -> Vec<u8> {
    let mut out = Vec::new();
    let mut vbuf = [0u8; 9];

    // min_timestamp delta (unsigned vint).
    // wrapping_sub: values before the epoch (e.g., synthetic test timestamps)
    // produce large unsigned deltas that round-trip correctly through the
    // unsigned vint encoding + read_serialization_header's wrapping add.
    let ts_delta = h.min_timestamp.wrapping_sub(TIMESTAMP_EPOCH) as u64;
    let n = varint::write_unsigned_vint(&mut vbuf, ts_delta);
    out.extend_from_slice(&vbuf[..n]);

    // min_local_deletion_time delta (unsigned vint32)
    let ldt_delta = h.min_local_deletion_time.wrapping_sub(DELETION_TIME_EPOCH) as u32 as u64;
    let n = varint::write_unsigned_vint(&mut vbuf, ldt_delta);
    out.extend_from_slice(&vbuf[..n]);

    // min_ttl delta (unsigned vint32)
    let ttl_delta = h.min_ttl.wrapping_sub(TTL_EPOCH) as u32 as u64;
    let n = varint::write_unsigned_vint(&mut vbuf, ttl_delta);
    out.extend_from_slice(&vbuf[..n]);

    // key_type (unsigned vint32 length + UTF-8 bytes)
    write_vint_prefixed_string(&mut out, &h.key_type);

    // clustering_types
    let n = varint::write_unsigned_vint(&mut vbuf, h.clustering_types.len() as u64);
    out.extend_from_slice(&vbuf[..n]);
    for ct in &h.clustering_types {
        write_vint_prefixed_string(&mut out, ct);
    }

    // static_columns
    let n = varint::write_unsigned_vint(&mut vbuf, h.static_columns.len() as u64);
    out.extend_from_slice(&vbuf[..n]);
    for (name, typ) in &h.static_columns {
        write_vint_prefixed_bytes(&mut out, name);
        write_vint_prefixed_string(&mut out, typ);
    }

    // regular_columns
    let n = varint::write_unsigned_vint(&mut vbuf, h.regular_columns.len() as u64);
    out.extend_from_slice(&vbuf[..n]);
    for (name, typ) in &h.regular_columns {
        write_vint_prefixed_bytes(&mut out, name);
        write_vint_prefixed_string(&mut out, typ);
    }

    // Ferrosa extensions, appended after the standard Cassandra fields so a
    // Cassandra-produced SSTable (which lacks them) still reads (they default on
    // read). Layout is `[max_timestamp uvint]?[complex_collections byte]?`, in
    // this order. `complex_collections` is written as a single trailing byte
    // ONLY when true; when it is written, `max_timestamp` is ALSO written (even
    // if `i64::MAX`) so the reader never mistakes the complex byte for the
    // max_timestamp vint.
    //
    // The write-time bounds trailer comes last. A reader locates it after the
    // complex_collections byte, so with a trailer both earlier extensions are
    // always written (the byte as 0 when false). A reader that predates the
    // trailer reads the two extensions and ignores the rest.
    if h.max_timestamp != i64::MAX || h.complex_collections || bounds.is_some() {
        let max_ts_delta = h.max_timestamp.wrapping_sub(TIMESTAMP_EPOCH) as u64;
        let n = varint::write_unsigned_vint(&mut vbuf, max_ts_delta);
        out.extend_from_slice(&vbuf[..n]);
    }
    if h.complex_collections || bounds.is_some() {
        out.push(u8::from(h.complex_collections));
    }
    if let Some(bounds) = bounds {
        bounds.encode(&mut out);
    }

    out
}

// ---------------------------------------------------------------------------
// Helpers — varint-prefixed reads (SerializationHeader)
// ---------------------------------------------------------------------------

/// Read an unsigned varint as `u64` from `data[pos..]`, advancing `pos`.
fn read_uvint_u64(data: &[u8], pos: &mut usize) -> Result<u64> {
    let (val, n) = varint::read_unsigned_vint(&data[*pos..])?;
    *pos += n;
    Ok(val)
}

/// Read an unsigned varint as `u32` from `data[pos..]`, advancing `pos`.
///
/// Returns an error if the decoded value exceeds `u32::MAX`.
fn read_uvint_u32(data: &[u8], pos: &mut usize) -> Result<u32> {
    let (val, n) = varint::read_unsigned_vint(&data[*pos..])?;
    *pos += n;
    if val > u32::MAX as u64 {
        return Err(Error::InvalidData(format!(
            "unsigned vint32 value {val} exceeds u32::MAX"
        )));
    }
    Ok(val as u32)
}

/// Read a vint-length-prefixed UTF-8 string from `data[pos..]`, advancing `pos`.
///
/// The length prefix is an unsigned varint (matching Cassandra's `writeUnsignedVInt32`
/// for string lengths in `SerializationHeader`).
fn read_vint_prefixed_string(data: &[u8], pos: &mut usize) -> Result<String> {
    let len = read_uvint_u32(data, pos)? as usize;
    if *pos + len > data.len() {
        return Err(Error::InvalidData(format!(
            "vint-prefixed string length {len} exceeds available data {}",
            data.len() - *pos
        )));
    }
    let s = std::str::from_utf8(&data[*pos..*pos + len])
        .map_err(|e| Error::InvalidData(format!("invalid UTF-8: {e}")))?;
    *pos += len;
    Ok(s.to_owned())
}

/// Read vint-length-prefixed raw bytes from `data[pos..]`, advancing `pos`.
fn read_vint_prefixed_bytes(data: &[u8], pos: &mut usize) -> Result<Vec<u8>> {
    let len = read_uvint_u32(data, pos)? as usize;
    if *pos + len > data.len() {
        return Err(Error::InvalidData(format!(
            "vint-prefixed bytes length {len} exceeds available data {}",
            data.len() - *pos
        )));
    }
    let bytes = data[*pos..*pos + len].to_vec();
    *pos += len;
    Ok(bytes)
}

/// Write a vint-length-prefixed UTF-8 string.
fn write_vint_prefixed_string(out: &mut Vec<u8>, s: &str) {
    let mut vbuf = [0u8; 9];
    let n = varint::write_unsigned_vint(&mut vbuf, s.len() as u64);
    out.extend_from_slice(&vbuf[..n]);
    out.extend_from_slice(s.as_bytes());
}

/// Write vint-length-prefixed raw bytes.
fn write_vint_prefixed_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut vbuf = [0u8; 9];
    let n = varint::write_unsigned_vint(&mut vbuf, bytes.len() as u64);
    out.extend_from_slice(&vbuf[..n]);
    out.extend_from_slice(bytes);
}

fn write_commitlog_position_none(out: &mut Vec<u8>) {
    out.extend_from_slice(&(-1_i64).to_be_bytes());
    out.extend_from_slice(&0_i32.to_be_bytes());
}

fn write_estimated_histogram(out: &mut Vec<u8>, bucket_count: usize, count: u64) {
    assert!(
        bucket_count >= 2,
        "estimated histogram needs an overflow bucket"
    );
    out.extend_from_slice(&(bucket_count as i32).to_be_bytes());

    let offsets = estimated_histogram_offsets(bucket_count - 1);
    for i in 0..bucket_count {
        let offset = offsets[if i == 0 { 0 } else { i - 1 }];
        let bucket_count = if i == 0 { count as i64 } else { 0 };
        out.extend_from_slice(&offset.to_be_bytes());
        out.extend_from_slice(&bucket_count.to_be_bytes());
    }
}

fn estimated_histogram_offsets(size: usize) -> Vec<i64> {
    let mut offsets = Vec::with_capacity(size);
    let mut last = 1_i64;
    offsets.push(last);
    while offsets.len() < size {
        let mut next = ((last as f64) * 1.2).round() as i64;
        if next == last {
            next += 1;
        }
        offsets.push(next);
        last = next;
    }
    offsets
}

// ---------------------------------------------------------------------------
// Helpers — primitive encoding
// ---------------------------------------------------------------------------

/// Compute CRC32 of a single big-endian i32 value.
///
/// Cassandra's `updateChecksumInt` feeds each byte of the big-endian
/// representation individually to `java.util.zip.CRC32`.
fn crc32_of_i32(value: i32) -> u32 {
    crc32fast::hash(&value.to_be_bytes())
}

/// Read a big-endian i32 at the given byte offset.
fn i32_be(data: &[u8], off: usize) -> i32 {
    i32::from_be_bytes(data[off..off + 4].try_into().unwrap())
}

/// Read a big-endian u32 at the given byte offset.
fn u32_be(data: &[u8], off: usize) -> u32 {
    u32::from_be_bytes(data[off..off + 4].try_into().unwrap())
}

/// Read a UTF-8 string prefixed by a big-endian u16 length.
/// Returns the string and total bytes consumed (2 + len).
fn read_utf8_string(data: &[u8]) -> Result<(String, usize)> {
    if data.len() < 2 {
        return Err(Error::InvalidData(
            "not enough bytes for string length prefix".into(),
        ));
    }
    let len = u16::from_be_bytes(data[..2].try_into().unwrap()) as usize;
    let end = 2 + len;
    if data.len() < end {
        return Err(Error::InvalidData(format!(
            "string length {len} exceeds available data {}",
            data.len() - 2
        )));
    }
    let s = std::str::from_utf8(&data[2..end])
        .map_err(|e| Error::InvalidData(format!("invalid UTF-8: {e}")))?;
    Ok((s.to_owned(), end))
}

/// Write a UTF-8 string with a big-endian u16 length prefix.
fn write_utf8_string(out: &mut Vec<u8>, s: &str) {
    let len = s.len() as u16;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper: build a sample `SerializationHeader`.
    fn sample_header() -> SerializationHeader {
        SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_700_000_000_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec!["org.apache.cassandra.db.marshal.Int32Type".into()],
            static_columns: vec![(
                b"sc1".to_vec(),
                "org.apache.cassandra.db.marshal.UTF8Type".into(),
            )],
            regular_columns: vec![
                (
                    b"val".to_vec(),
                    "org.apache.cassandra.db.marshal.UTF8Type".into(),
                ),
                (
                    b"age".to_vec(),
                    "org.apache.cassandra.db.marshal.Int32Type".into(),
                ),
            ],
        }
    }

    /// Helper: build a sample `Statistics`.
    fn sample_statistics() -> Statistics {
        Statistics {
            validation: ValidationMetadata {
                partitioner_class: "org.apache.cassandra.dht.Murmur3Partitioner".into(),
                bloom_fp_chance: 0.01,
            },
            compaction: CompactionMetadata {
                data: vec![0xCA, 0xFE, 0xBA, 0xBE],
            },
            stats: StatsMetadata {
                data: vec![0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02],
            },
            header: sample_header(),
            write_time_bounds: None,
        }
    }

    // -- SerializationHeader round-trip --

    #[test]
    fn serialization_header_round_trip() {
        let original = sample_header();
        let encoded = write_serialization_header(&original);
        let decoded = read_serialization_header(&encoded).unwrap();

        assert_eq!(decoded.min_timestamp, original.min_timestamp);
        assert_eq!(
            decoded.min_local_deletion_time,
            original.min_local_deletion_time
        );
        assert_eq!(decoded.min_ttl, original.min_ttl);
        assert_eq!(decoded.key_type, original.key_type);
        assert_eq!(decoded.clustering_types, original.clustering_types);
        assert_eq!(decoded.static_columns, original.static_columns);
        assert_eq!(decoded.regular_columns, original.regular_columns);
        // Default (whole-value) round-trips as false.
        assert!(!decoded.complex_collections);
    }

    /// `complex_collections` persists through Statistics.db (the per-SSTable
    /// format switch), for both `max_timestamp` present and absent.
    #[test]
    fn serialization_header_complex_collections_round_trips() {
        for max_timestamp in [i64::MAX, 1_700_000_000_000] {
            for complex in [false, true] {
                let mut h = sample_header();
                h.max_timestamp = max_timestamp;
                h.complex_collections = complex;
                let decoded = read_serialization_header(&write_serialization_header(&h)).unwrap();
                assert_eq!(
                    decoded.complex_collections, complex,
                    "complex={complex} max_timestamp={max_timestamp}"
                );
                assert_eq!(decoded.max_timestamp, max_timestamp);
            }
        }
    }

    /// A Cassandra-produced header (no Ferrosa extension bytes) decodes with
    /// `complex_collections = false` (its collection-ness is derived elsewhere).
    #[test]
    fn cassandra_header_without_extensions_defaults_false() {
        // Encode only the standard Cassandra fields (max=MAX, complex=false → no
        // trailing extension bytes are written).
        let mut h = sample_header();
        h.max_timestamp = i64::MAX;
        h.complex_collections = false;
        let decoded = read_serialization_header(&write_serialization_header(&h)).unwrap();
        assert!(!decoded.complex_collections);
        assert_eq!(decoded.max_timestamp, i64::MAX);
    }

    #[test]
    fn serialization_header_empty_columns() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: TIMESTAMP_EPOCH,
            min_local_deletion_time: DELETION_TIME_EPOCH,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.BytesType".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![],
        };
        let encoded = write_serialization_header(&header);
        let decoded = read_serialization_header(&encoded).unwrap();

        assert_eq!(decoded.min_timestamp, TIMESTAMP_EPOCH);
        assert_eq!(decoded.min_local_deletion_time, DELETION_TIME_EPOCH);
        assert!(decoded.clustering_types.is_empty());
        assert!(decoded.static_columns.is_empty());
        assert!(decoded.regular_columns.is_empty());
    }

    #[test]
    fn serialization_header_live_partition_values() {
        // i32::MAX for local_deletion_time means "live" (no deletion).
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: TIMESTAMP_EPOCH + 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "T".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![],
        };
        let encoded = write_serialization_header(&header);
        let decoded = read_serialization_header(&encoded).unwrap();

        assert_eq!(decoded.min_timestamp, TIMESTAMP_EPOCH + 1_000_000);
        assert_eq!(decoded.min_local_deletion_time, i32::MAX);
        assert_eq!(decoded.min_ttl, 0);
    }

    #[test]
    fn serialization_header_pre_epoch_values_no_panic() {
        // Regression test: values before the delta-encoding epoch must not
        // panic on subtraction. This happens during load tests where synthetic
        // timestamps are small integers (e.g., 1000).
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1000,        // << TIMESTAMP_EPOCH
            min_local_deletion_time: 0, // << DELETION_TIME_EPOCH
            min_ttl: 0,
            max_timestamp: 5000,
            key_type: "T".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![],
        };
        let encoded = write_serialization_header(&header);
        let decoded = read_serialization_header(&encoded).unwrap();

        assert_eq!(decoded.min_timestamp, 1000);
        assert_eq!(decoded.min_local_deletion_time, 0);
        assert_eq!(decoded.max_timestamp, 5000);
    }

    // -- Full Statistics round-trip --

    #[test]
    fn statistics_round_trip() {
        let original = sample_statistics();
        let encoded = write_statistics(&original);
        let decoded = read_statistics(&encoded).unwrap();

        // ValidationMetadata
        assert_eq!(
            decoded.validation.partitioner_class,
            original.validation.partitioner_class
        );
        assert!(
            (decoded.validation.bloom_fp_chance - original.validation.bloom_fp_chance).abs()
                < f64::EPSILON
        );

        // CompactionMetadata (opaque)
        assert_eq!(decoded.compaction.data, original.compaction.data);

        // StatsMetadata (opaque)
        assert_eq!(decoded.stats.data, original.stats.data);

        // SerializationHeader
        assert_eq!(decoded.header.min_timestamp, original.header.min_timestamp);
        assert_eq!(
            decoded.header.min_local_deletion_time,
            original.header.min_local_deletion_time
        );
        assert_eq!(decoded.header.min_ttl, original.header.min_ttl);
        assert_eq!(decoded.header.key_type, original.header.key_type);
        assert_eq!(
            decoded.header.clustering_types,
            original.header.clustering_types
        );
        assert_eq!(
            decoded.header.static_columns,
            original.header.static_columns
        );
        assert_eq!(
            decoded.header.regular_columns,
            original.header.regular_columns
        );
    }

    #[test]
    fn statistics_round_trip_empty_opaque() {
        let stats = Statistics {
            validation: ValidationMetadata {
                partitioner_class: "P".into(),
                bloom_fp_chance: 0.1,
            },
            compaction: CompactionMetadata { data: vec![] },
            stats: StatsMetadata { data: vec![] },
            header: SerializationHeader {
                complex_collections: false,
                min_timestamp: TIMESTAMP_EPOCH,
                min_local_deletion_time: DELETION_TIME_EPOCH,
                min_ttl: 0,
                max_timestamp: i64::MAX,
                key_type: "K".into(),
                clustering_types: vec![],
                static_columns: vec![],
                regular_columns: vec![],
            },
            write_time_bounds: None,
        };
        let encoded = write_statistics(&stats);
        let decoded = read_statistics(&encoded).unwrap();
        assert!(decoded.compaction.data.is_empty());
        assert!(decoded.stats.data.is_empty());
        assert_eq!(decoded.write_time_bounds, None);
    }

    // -- WriteTimeBounds trailer (point-read early exit, invariant I4) --

    fn sample_bounds() -> WriteTimeBounds {
        WriteTimeBounds {
            max_timestamp: 1_700_000_000_123_456,
            has_partition_deletion: true,
            has_row_deletion: false,
            has_static_row: true,
        }
    }

    /// The trailer round-trips for every combination of the two extensions
    /// that precede it, and leaves the header fields as they were.
    #[test]
    fn write_time_bounds_round_trip_with_every_extension_combination() {
        for max_timestamp in [i64::MAX, 1_700_000_000_000] {
            for complex in [false, true] {
                for bounds in [
                    sample_bounds(),
                    WriteTimeBounds::EMPTY,
                    WriteTimeBounds {
                        max_timestamp: -5,
                        has_partition_deletion: false,
                        has_row_deletion: true,
                        has_static_row: false,
                    },
                ] {
                    let mut h = sample_header();
                    h.max_timestamp = max_timestamp;
                    h.complex_collections = complex;
                    let encoded = write_serialization_header_with_bounds(&h, Some(&bounds));
                    let (decoded, got) = read_serialization_header_with_bounds(&encoded).unwrap();
                    assert_eq!(got, Some(bounds), "complex={complex} max={max_timestamp}");
                    assert_eq!(decoded.max_timestamp, max_timestamp);
                    assert_eq!(decoded.complex_collections, complex);
                    assert_eq!(decoded.regular_columns, h.regular_columns);
                }
            }
        }
    }

    /// A header written without the trailer (every file before it existed,
    /// and every Cassandra file) reads as having no bounds, and its bytes are
    /// what they always were.
    #[test]
    fn header_without_trailer_has_no_write_time_bounds() {
        for max_timestamp in [i64::MAX, 1_700_000_000_000] {
            for complex in [false, true] {
                let mut h = sample_header();
                h.max_timestamp = max_timestamp;
                h.complex_collections = complex;
                let encoded = write_serialization_header(&h);
                assert_eq!(
                    encoded,
                    write_serialization_header_with_bounds(&h, None),
                    "no bounds must not change the encoding"
                );
                let (_, got) = read_serialization_header_with_bounds(&encoded).unwrap();
                assert_eq!(got, None, "complex={complex} max={max_timestamp}");
            }
        }
    }

    /// Anything that is not exactly one known trailer is "no bounds", never a
    /// guess: an unknown version, an unknown flag bit, a short or long tail,
    /// a wrong magic.
    #[test]
    fn malformed_or_unknown_trailer_is_no_bounds() {
        let h = sample_header();
        let good = write_serialization_header_with_bounds(&h, Some(&sample_bounds()));
        let trailer_at = good.len() - WRITE_TIME_BOUNDS_LEN;
        let read = |bytes: &[u8]| read_serialization_header_with_bounds(bytes).unwrap().1;
        assert_eq!(read(&good), Some(sample_bounds()), "positive control");

        let mut unknown_version = good.clone();
        unknown_version[trailer_at + 4] = WRITE_TIME_BOUNDS_VERSION + 1;
        assert_eq!(read(&unknown_version), None);

        let mut unknown_flag = good.clone();
        unknown_flag[trailer_at + 5] |= 0x80;
        assert_eq!(read(&unknown_flag), None);

        let mut wrong_magic = good.clone();
        wrong_magic[trailer_at] ^= 0xff;
        assert_eq!(read(&wrong_magic), None);

        assert_eq!(read(&good[..good.len() - 1]), None, "truncated trailer");
        let mut long = good.clone();
        long.push(0);
        assert_eq!(read(&long), None, "trailing byte after the trailer");
    }

    /// A reader that predates the trailer stops after the complex byte: the
    /// two older extensions decode to the same values with or without it.
    #[test]
    fn trailer_does_not_change_what_an_older_reader_decodes() {
        let mut h = sample_header();
        h.max_timestamp = 1_700_000_000_000;
        let with = write_serialization_header_with_bounds(&h, Some(&sample_bounds()));
        // An older reader's view: everything up to and including the complex byte.
        let older = &with[..with.len() - WRITE_TIME_BOUNDS_LEN];
        let decoded = read_serialization_header(older).unwrap();
        assert_eq!(decoded.max_timestamp, h.max_timestamp);
        assert!(!decoded.complex_collections);
    }

    #[test]
    fn statistics_round_trip_carries_write_time_bounds() {
        let mut stats = sample_statistics();
        stats.write_time_bounds = Some(sample_bounds());
        let decoded = read_statistics(&write_statistics(&stats)).unwrap();
        assert_eq!(decoded.write_time_bounds, Some(sample_bounds()));
    }

    #[test]
    fn observe_covers_every_timestamp_a_row_or_partition_carries() {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use ferrosa_common::CellValue;
        let row = |liveness, deletion, cell_ts| Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"v".to_vec(), cell_ts))],
            deletion,
            primary_key_liveness: liveness,
        };
        let mut b = WriteTimeBounds::EMPTY;
        b.observe_row(&row(LivenessInfo::NONE, DeletionTime::LIVE, 10), false);
        assert_eq!(b.max_timestamp, 10);
        assert!(!b.has_row_deletion && !b.has_static_row && !b.has_partition_deletion);
        b.observe_row(
            &row(LivenessInfo::with_timestamp(20), DeletionTime::LIVE, 5),
            false,
        );
        assert_eq!(b.max_timestamp, 20, "primary-key liveness counts");
        b.observe_row(&row(LivenessInfo::NONE, DeletionTime::new(30, 1), 5), false);
        assert_eq!(b.max_timestamp, 30, "row deletion counts");
        assert!(b.has_row_deletion);
        b.observe_partition_deletion(DeletionTime::LIVE);
        assert!(
            !b.has_partition_deletion,
            "a live deletion is not a deletion"
        );
        b.observe_partition_deletion(DeletionTime::new(40, 1));
        assert_eq!(b.max_timestamp, 40, "partition deletion counts");
        assert!(b.has_partition_deletion);
        b.observe_row(&row(LivenessInfo::NONE, DeletionTime::LIVE, 1), true);
        assert!(b.has_static_row);
        assert_eq!(b.max_timestamp, 40);
    }

    #[test]
    fn simple_bti_stats_metadata_records_key_range_and_counts() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: 1_000_123,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![(
                b"v".to_vec(),
                "org.apache.cassandra.db.marshal.UTF8Type".into(),
            )],
        };

        let stats = build_simple_bti_stats_metadata(&header, b"pk1", b"pk2", 2, 2, 2, 1.0).unwrap();

        assert!(!stats.data.is_empty());
        assert!(stats.data.ends_with(&[
            0x03, b'p', b'k', b'1', 0x03, b'p', b'k', b'2', 0x7f, 0xf8, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
        ]));
        assert!(stats.data.windows(8).any(|w| w == 2_i64.to_be_bytes()));
    }

    #[test]
    fn simple_bti_stats_metadata_declines_clustered_tables() {
        let mut header = sample_header();
        header.clustering_types = vec!["org.apache.cassandra.db.marshal.Int32Type".into()];

        assert!(
            build_simple_bti_stats_metadata(&header, b"a", b"b", 1, 1, 1, 1.0).is_none(),
            "clustered-table StatsMetadata needs the clustered Slice serializer"
        );
    }

    #[test]
    fn row_index_format_follows_the_writer() {
        use crate::row_index::RowIndexFormat;
        let legacy = StatsMetadata { data: Vec::new() };
        assert_eq!(legacy.row_index_format(), RowIndexFormat::Ferrosa);
        assert_eq!(
            StatsMetadata::typed_clustering_order().row_index_format(),
            RowIndexFormat::Ferrosa
        );
        // Anything else is Cassandra's real StatsMetadata.
        let cassandra = StatsMetadata {
            data: vec![0x7f, 0xf8, 0x00, 0x01],
        };
        assert_eq!(cassandra.row_index_format(), RowIndexFormat::Cassandra);
    }

    // -- CRC validation --

    #[test]
    fn statistics_crc_mismatch_detected() {
        let stats = sample_statistics();
        let mut encoded = write_statistics(&stats);

        // Corrupt one byte of component data (after TOC).
        let toc_end = 4 + 4 * 8; // 4 + 32 = 36
        if encoded.len() > toc_end {
            encoded[toc_end] ^= 0xFF;
        }

        let result = read_statistics(&encoded);
        assert!(result.is_err());
        match result.unwrap_err().into_kind() {
            ferrosa_common::ErrorKind::ChecksumMismatch { .. } => {} // expected
            other => panic!("expected ChecksumMismatch, got: {other}"),
        }
    }

    #[test]
    fn statistics_bad_component_count() {
        let mut data = vec![0u8; 40];
        // Set component count to 5 (invalid)
        data[..4].copy_from_slice(&5_i32.to_be_bytes());
        let result = read_statistics(&data);
        assert!(result.is_err());
    }

    // -- ValidationMetadata --

    #[test]
    fn validation_metadata_round_trip() {
        let v = ValidationMetadata {
            partitioner_class: "org.apache.cassandra.dht.Murmur3Partitioner".into(),
            bloom_fp_chance: 0.01,
        };
        let encoded = write_validation_metadata(&v);
        let decoded = read_validation_metadata(&encoded).unwrap();
        assert_eq!(decoded.partitioner_class, v.partitioner_class);
        assert!((decoded.bloom_fp_chance - v.bloom_fp_chance).abs() < f64::EPSILON);
    }

    // -- File structure verification --

    #[test]
    fn statistics_file_structure() {
        let stats = sample_statistics();
        let encoded = write_statistics(&stats);

        // First 4 bytes: component count = 4
        assert_eq!(i32_be(&encoded, 0), 4);

        // Bytes 4-7: CRC of count
        let count_crc = crc32_of_i32(4);
        assert_eq!(u32_be(&encoded, 4), count_crc);

        // TOC: 4 entries * 8 bytes each = 32 bytes starting at offset 8.
        // Ordinals should be 0, 1, 2, 3.
        for i in 0..4 {
            let ordinal = i32_be(&encoded, 8 + i * 8);
            assert_eq!(ordinal, i as i32);
        }

        // Byte 40-43: cumulative CRC of (count bytes + TOC bytes)
        let toc_crc = {
            let mut h = crc32fast::Hasher::new();
            h.update(&encoded[0..4]); // count
            h.update(&encoded[8..40]); // TOC
            h.finalize()
        };
        assert_eq!(u32_be(&encoded, 40), toc_crc);

        // Component 0 starts at offset stored in TOC[0] (absolute).
        let comp0_start = i32_be(&encoded, 8 + 4) as usize; // offset field of TOC[0]
        let comp1_start = i32_be(&encoded, 8 + 8 + 4) as usize; // offset field of TOC[1]
                                                                // Component 0 data is comp0_start..comp1_start-4 (minus inline CRC)
        let comp0_data = &encoded[comp0_start..comp1_start - 4];
        let comp0_crc = crc32fast::hash(comp0_data);
        assert_eq!(u32_be(&encoded, comp1_start - 4), comp0_crc);
    }
}

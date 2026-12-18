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

//! Rows.db reader for BTI SSTables.
//!
//! The row index file contains per-partition trie structures that map
//! clustering key byte-comparable prefixes to block offsets within each
//! partition's data in Data.db.
//!
//! Each partition's row index entry has a metadata footer:
//! - Partition key (u16 BE length + bytes)
//! - Data file position (i64 BE)
//! - Trie root offset within Rows.db (i64 BE)
//! - Block count (i32 BE)
//! - Deletion time: local_deletion_time (i32 BE) + marked_for_delete_at (i64 BE)
//!
//! The trie (preceding the footer) maps clustering key byte-comparable
//! prefixes to block offsets within the partition's data.
//!
//! That fixed-width layout is ferrosa's own. A Rows.db that Apache Cassandra
//! 5.0 wrote holds the same key prefix followed by its `TrieIndexEntry`
//! (variable-length integers, see [`RowIndexFormat::Cassandra`]), and its
//! trie maps block *separators* to block offsets, so it is not an exact-match
//! row map. [`read_entry_in`] decodes either layout.

use crate::io::ReadAt;
use crate::trie::node;
use crate::trie::walker;
use crate::varint::{read_signed_vint_at, read_unsigned_vint_at};
use ferrosa_common::{Error, Result};

/// The layout of a Rows.db entry, decided per SSTable by who wrote it
/// (`StatsMetadata::row_index_format`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowIndexFormat {
    /// Ferrosa's layout ([`serialize_entry`]): fixed-width big-endian fields,
    /// and a trie keyed by every row's clustering sort key whose payload is
    /// that row's offset within the partition.
    Ferrosa,
    /// Apache Cassandra 5.0 BTI (`BtiTableWriter.IndexWriter.append` +
    /// `TrieIndexEntry.serialize`): the u16-length-prefixed partition key,
    /// then, relative to the position just after the key (`base`):
    /// unsigned vint Data.db position, signed vint `trie_root - base`,
    /// unsigned vint block count, and a `DeletionTime` (one `0x80` byte when
    /// live, else 8-byte markedForDeleteAt + 4-byte unsigned
    /// localDeletionTime). Its trie maps block separators to blocks, so
    /// [`lookup_clustering_in_entry`] must not be used on it.
    Cassandra,
}

/// Cassandra's `DeletionTime` flag byte for a live (not deleted) partition.
const CASSANDRA_DELETION_IS_LIVE: u8 = 0x80;

/// Read the row index entry at `offset` in the given `format`.
pub fn read_entry_in<R: ReadAt>(
    reader: &R,
    offset: u64,
    format: RowIndexFormat,
) -> Result<RowIndexEntry> {
    match format {
        RowIndexFormat::Ferrosa => RowIndex::read_entry(reader, offset),
        RowIndexFormat::Cassandra => read_cassandra_entry(reader, offset),
    }
}

/// Decode a Cassandra 5.0 BTI Rows.db entry (see [`RowIndexFormat::Cassandra`]).
///
/// A live deletion is returned as ferrosa's live markers (`i32::MAX`,
/// `i64::MIN`). A non-live localDeletionTime is Cassandra's unsigned seconds,
/// kept bit-for-bit in the `i32` field. Fails on a trie root that is not
/// before the entry, a zero block count, or corrupt deletion flags.
pub fn read_cassandra_entry<R: ReadAt>(reader: &R, offset: u64) -> Result<RowIndexEntry> {
    let mut len_buf = [0u8; 2];
    reader.read_exact_at(&mut len_buf, offset)?;
    let pk_len = u16::from_be_bytes(len_buf) as usize;
    let mut partition_key = vec![0u8; pk_len];
    reader.read_exact_at(&mut partition_key, offset + 2)?;

    let base = offset + 2 + pk_len as u64;
    let mut pos = base;
    let (data_position, n) = read_unsigned_vint_at(reader, pos)?;
    pos += n as u64;
    let (root_delta, n) = read_signed_vint_at(reader, pos)?;
    pos += n as u64;
    let (blocks, n) = read_unsigned_vint_at(reader, pos)?;
    pos += n as u64;

    let trie_root = i64::try_from(base)
        .ok()
        .and_then(|b| b.checked_add(root_delta))
        .filter(|root| (0..offset as i64).contains(root))
        .ok_or_else(|| {
            Error::InvalidData(format!(
                "Cassandra row index entry at {offset}: trie root delta {root_delta} \
                 from {base} is not before the entry"
            ))
        })? as u64;
    let block_count = u32::try_from(blocks)
        .ok()
        .filter(|&count| count > 0)
        .ok_or_else(|| {
            Error::InvalidData(format!(
                "Cassandra row index entry at {offset}: invalid block count {blocks}"
            ))
        })?;
    let (local_deletion_time, marked_for_delete_at) = read_cassandra_deletion(reader, pos)?;

    Ok(RowIndexEntry {
        partition_key,
        data_position,
        trie_root,
        block_count,
        local_deletion_time,
        marked_for_delete_at,
    })
}

/// Decode Cassandra 5.0's `DeletionTime` at `pos` as
/// `(local_deletion_time, marked_for_delete_at)`.
fn read_cassandra_deletion<R: ReadAt>(reader: &R, pos: u64) -> Result<(i32, i64)> {
    let mut first = [0u8; 1];
    reader.read_exact_at(&mut first, pos)?;
    if first[0] == CASSANDRA_DELETION_IS_LIVE {
        return Ok((i32::MAX, i64::MIN));
    }
    if first[0] & CASSANDRA_DELETION_IS_LIVE != 0 {
        return Err(Error::InvalidData(format!(
            "Cassandra row index entry: corrupt DeletionTime flags {:#04x} at {pos}",
            first[0]
        )));
    }
    let mut buf = [0u8; 12];
    reader.read_exact_at(&mut buf, pos)?;
    let marked_for_delete_at = i64::from_be_bytes(buf[0..8].try_into().unwrap());
    let local_deletion_time = u32::from_be_bytes(buf[8..12].try_into().unwrap()) as i32;
    Ok((local_deletion_time, marked_for_delete_at))
}

/// A single partition's row index entry.
#[derive(Debug, Clone)]
pub struct RowIndexEntry {
    /// The partition key bytes.
    pub partition_key: Vec<u8>,
    /// Position in Data.db where this partition's data begins.
    pub data_position: u64,
    /// Position of the trie root in Rows.db (for clustering key lookups).
    pub trie_root: u64,
    /// Number of data blocks for this partition.
    pub block_count: u32,
    /// Local deletion time (seconds since epoch), or `i32::MAX` if live.
    pub local_deletion_time: i32,
    /// Marked-for-delete-at timestamp (microseconds), or `i64::MIN` if live.
    pub marked_for_delete_at: i64,
}

/// Size of the fixed-length portion of a row index entry footer
/// (after the variable-length partition key):
///   data_position (8) + trie_root (8) + block_count (4) +
///   local_deletion_time (4) + marked_for_delete_at (8) = 32 bytes
const FOOTER_FIXED_SIZE: usize = 8 + 8 + 4 + 4 + 8;

/// Reader for Rows.db.
pub struct RowIndex<R: ReadAt> {
    reader: R,
    entries: Vec<RowIndexEntry>,
}

impl<R: ReadAt> RowIndex<R> {
    /// Open a row index by reading entries from the given offsets.
    ///
    /// Each offset points to the start of a row index entry's metadata footer
    /// (partition key length prefix).
    pub fn open(reader: R, entry_offsets: &[u64]) -> Result<Self> {
        let mut entries = Vec::with_capacity(entry_offsets.len());
        for &offset in entry_offsets {
            entries.push(Self::read_entry(&reader, offset)?);
        }
        Ok(Self { reader, entries })
    }

    /// Read a single row index entry at the given offset.
    ///
    /// The offset points to the start of the metadata footer:
    ///   u16 BE (partition key length) + partition key bytes + fixed fields.
    pub fn read_entry(reader: &R, offset: u64) -> Result<RowIndexEntry> {
        // Read the partition key length (u16 BE).
        let mut len_buf = [0u8; 2];
        reader.read_exact_at(&mut len_buf, offset)?;
        let pk_len = u16::from_be_bytes(len_buf) as usize;

        // Read the partition key bytes + fixed footer in one read.
        let total = pk_len + FOOTER_FIXED_SIZE;
        let mut buf = vec![0u8; total];
        reader.read_exact_at(&mut buf, offset + 2)?;

        let partition_key = buf[..pk_len].to_vec();

        let fixed = &buf[pk_len..];
        let data_position = i64::from_be_bytes(fixed[0..8].try_into().unwrap()) as u64;
        let trie_root = i64::from_be_bytes(fixed[8..16].try_into().unwrap()) as u64;
        let block_count = i32::from_be_bytes(fixed[16..20].try_into().unwrap()) as u32;
        let local_deletion_time = i32::from_be_bytes(fixed[20..24].try_into().unwrap());
        let marked_for_delete_at = i64::from_be_bytes(fixed[24..32].try_into().unwrap());

        Ok(RowIndexEntry {
            partition_key,
            data_position,
            trie_root,
            block_count,
            local_deletion_time,
            marked_for_delete_at,
        })
    }

    /// Access the parsed row index entries.
    pub fn entries(&self) -> &[RowIndexEntry] {
        &self.entries
    }

    /// Look up a clustering key in a partition's trie.
    ///
    /// Uses the trie walker to find the block offset for `clustering_key`
    /// in the trie belonging to the entry at `entry_idx`.
    ///
    /// Returns `Ok(Some(block_offset))` if found, `Ok(None)` if the
    /// clustering key is not present in the trie.
    pub fn lookup_clustering(
        &self,
        entry_idx: usize,
        clustering_key: &[u8],
    ) -> Result<Option<u64>> {
        let entry = self.entries.get(entry_idx).ok_or_else(|| {
            Error::InvalidData(format!(
                "row index entry index {entry_idx} out of range (have {})",
                self.entries.len()
            ))
        })?;

        lookup_clustering_in_entry(&self.reader, entry, clustering_key)
    }
}

/// Look up a clustering key using an already-parsed row-index entry of
/// [`RowIndexFormat::Ferrosa`]; a Cassandra trie holds block separators, not
/// rows, so an exact lookup in it would miss rows that exist.
/// `clustering_key` is the trie key: for a clustering-order version 2 file
/// the comparator's sort key (`ClusteringComparator::encode_sort_key`), for a
/// version 1 file the raw clustering bytes (t_8f93be9a).
pub fn lookup_clustering_in_entry<R: ReadAt>(
    reader: &R,
    entry: &RowIndexEntry,
    clustering_key: &[u8],
) -> Result<Option<u64>> {
    let result = walker::lookup(reader, entry.trie_root, clustering_key)?;

    match result {
        walker::LookupResult::Found {
            payload_pb,
            payload_bytes,
        } => {
            // Row index trie payloads encode block offsets without a hash byte
            // (pb < 8 means no hash, the value is a signed integer).
            let (_hash, offset) = node::decode_payload(payload_pb, &payload_bytes)?;
            Ok(Some(offset as u64))
        }
        walker::LookupResult::NotFound => Ok(None),
    }
}

/// Serialize a [`RowIndexEntry`] into its on-disk footer representation.
///
/// This is useful for testing round-trips and for future write support.
pub fn serialize_entry(entry: &RowIndexEntry) -> Vec<u8> {
    let pk_len = entry.partition_key.len() as u16;
    let mut buf = Vec::with_capacity(2 + entry.partition_key.len() + FOOTER_FIXED_SIZE);

    buf.extend_from_slice(&pk_len.to_be_bytes());
    buf.extend_from_slice(&entry.partition_key);
    buf.extend_from_slice(&(entry.data_position as i64).to_be_bytes());
    buf.extend_from_slice(&(entry.trie_root as i64).to_be_bytes());
    buf.extend_from_slice(&(entry.block_count as i32).to_be_bytes());
    buf.extend_from_slice(&entry.local_deletion_time.to_be_bytes());
    buf.extend_from_slice(&entry.marked_for_delete_at.to_be_bytes());

    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trie::builder::{TrieBuilder, TriePayload};

    /// Helper: create a default (live) row index entry with the given fields.
    fn make_entry(
        partition_key: &[u8],
        data_position: u64,
        trie_root: u64,
        block_count: u32,
    ) -> RowIndexEntry {
        RowIndexEntry {
            partition_key: partition_key.to_vec(),
            data_position,
            trie_root,
            block_count,
            local_deletion_time: i32::MAX,
            marked_for_delete_at: i64::MIN,
        }
    }

    #[test]
    fn serialize_and_read_single_entry() {
        let entry = make_entry(b"my_key", 1024, 0, 4);
        let data = serialize_entry(&entry);

        let parsed = RowIndex::read_entry(&data, 0).unwrap();

        assert_eq!(parsed.partition_key, b"my_key");
        assert_eq!(parsed.data_position, 1024);
        assert_eq!(parsed.trie_root, 0);
        assert_eq!(parsed.block_count, 4);
        assert_eq!(parsed.local_deletion_time, i32::MAX);
        assert_eq!(parsed.marked_for_delete_at, i64::MIN);
    }

    #[test]
    fn serialize_and_read_with_deletion_time() {
        let entry = RowIndexEntry {
            partition_key: b"deleted".to_vec(),
            data_position: 2048,
            trie_root: 100,
            block_count: 1,
            local_deletion_time: 1700000000,
            marked_for_delete_at: 1_700_000_000_000_000,
        };
        let data = serialize_entry(&entry);

        let parsed = RowIndex::read_entry(&data, 0).unwrap();

        assert_eq!(parsed.partition_key, b"deleted");
        assert_eq!(parsed.data_position, 2048);
        assert_eq!(parsed.trie_root, 100);
        assert_eq!(parsed.block_count, 1);
        assert_eq!(parsed.local_deletion_time, 1700000000);
        assert_eq!(parsed.marked_for_delete_at, 1_700_000_000_000_000);
    }

    #[test]
    fn read_multiple_entries() {
        let entry0 = make_entry(b"pk0", 0, 0, 1);
        let entry1 = make_entry(b"pk1", 4096, 0, 2);

        let data0 = serialize_entry(&entry0);
        let data1 = serialize_entry(&entry1);

        let mut combined = Vec::new();
        combined.extend_from_slice(&data0);
        let offset1 = combined.len() as u64;
        combined.extend_from_slice(&data1);

        let row_index = RowIndex::open(combined, &[0, offset1]).unwrap();

        assert_eq!(row_index.entries().len(), 2);
        assert_eq!(row_index.entries()[0].partition_key, b"pk0");
        assert_eq!(row_index.entries()[0].data_position, 0);
        assert_eq!(row_index.entries()[0].block_count, 1);
        assert_eq!(row_index.entries()[1].partition_key, b"pk1");
        assert_eq!(row_index.entries()[1].data_position, 4096);
        assert_eq!(row_index.entries()[1].block_count, 2);
    }

    #[test]
    fn read_entry_at_nonzero_offset() {
        let entry = make_entry(b"off", 512, 0, 3);
        let serialized = serialize_entry(&entry);

        // Prepend some garbage bytes.
        let mut data = vec![0xFFu8; 100];
        data.extend_from_slice(&serialized);

        let parsed = RowIndex::read_entry(&data, 100).unwrap();
        assert_eq!(parsed.partition_key, b"off");
        assert_eq!(parsed.data_position, 512);
        assert_eq!(parsed.block_count, 3);
    }

    #[test]
    fn read_entry_empty_partition_key() {
        let entry = make_entry(b"", 0, 0, 0);
        let data = serialize_entry(&entry);

        let parsed = RowIndex::read_entry(&data, 0).unwrap();
        assert!(parsed.partition_key.is_empty());
    }

    #[test]
    fn lookup_clustering_with_trie() {
        // Build a trie that maps clustering keys to block offsets.
        // Row index tries use no hash byte (hash = None).
        let mut builder = TrieBuilder::new();
        builder
            .add(
                b"cluster_a",
                TriePayload {
                    hash: None,
                    position: 0,
                },
            )
            .unwrap();
        builder
            .add(
                b"cluster_b",
                TriePayload {
                    hash: None,
                    position: 4096,
                },
            )
            .unwrap();
        builder
            .add(
                b"cluster_c",
                TriePayload {
                    hash: None,
                    position: 8192,
                },
            )
            .unwrap();

        let (trie_data, trie_root) = builder.finish().unwrap();

        // The trie data comes first, then the row index entry footer.
        let trie_len = trie_data.len() as u64;

        let entry = make_entry(b"pk", 0, trie_root, 3);
        let entry_bytes = serialize_entry(&entry);

        let mut combined = Vec::new();
        combined.extend_from_slice(&trie_data);
        combined.extend_from_slice(&entry_bytes);

        let entry_offset = trie_len;
        let row_index = RowIndex::open(combined, &[entry_offset]).unwrap();

        // Look up each clustering key.
        assert_eq!(
            row_index.lookup_clustering(0, b"cluster_a").unwrap(),
            Some(0)
        );
        assert_eq!(
            row_index.lookup_clustering(0, b"cluster_b").unwrap(),
            Some(4096)
        );
        assert_eq!(
            row_index.lookup_clustering(0, b"cluster_c").unwrap(),
            Some(8192)
        );

        // Key not present.
        assert_eq!(row_index.lookup_clustering(0, b"cluster_d").unwrap(), None);
    }

    #[test]
    fn lookup_clustering_entry_out_of_range() {
        let entry = make_entry(b"pk", 0, 0, 1);
        let data = serialize_entry(&entry);

        let row_index = RowIndex::open(data, &[0]).unwrap();

        let err = row_index.lookup_clustering(5, b"key").unwrap_err();
        assert!(err.to_string().contains("out of range"));
    }

    #[test]
    fn lookup_clustering_not_found_in_empty_trie() {
        // Build an empty trie (no keys).
        let builder = TrieBuilder::new();
        let (trie_data, _trie_root) = builder.finish().unwrap();
        assert!(trie_data.is_empty());

        // With an empty trie, trie_root is 0 and there are no nodes.
        // Build a minimal trie with a single entry that won't match.
        let mut builder2 = TrieBuilder::new();
        builder2
            .add(
                b"x",
                TriePayload {
                    hash: None,
                    position: 42,
                },
            )
            .unwrap();
        let (trie_data, trie_root) = builder2.finish().unwrap();

        let entry = make_entry(b"pk", 0, trie_root, 1);
        let entry_bytes = serialize_entry(&entry);

        let mut combined = Vec::new();
        combined.extend_from_slice(&trie_data);
        combined.extend_from_slice(&entry_bytes);

        let row_index = RowIndex::open(combined, &[trie_data.len() as u64]).unwrap();

        // "y" is not in the trie.
        assert_eq!(row_index.lookup_clustering(0, b"y").unwrap(), None);

        // "x" should be found.
        assert_eq!(row_index.lookup_clustering(0, b"x").unwrap(), Some(42));
    }

    /// The `echo` entry of the real Cassandra 5.0 fixture
    /// `tests/fixtures/cassandra_snappy/Rows.db`, bytes 0x12..0x20: the
    /// entry's trie root node lives at 0x12 and the entry starts at 0x16.
    const CASSANDRA_ECHO_ROWS_DB: [u8; 32] = [
        0x02, 0x40, 0x78, 0x02, 0x50, 0xb0, 0x50, 0x02, 0xa0, 0xc8, 0x06, 0x03, 0x16, 0x00, 0x12,
        0x00, 0x12, 0x80, 0x21, 0x40, 0x02, 0x07, 0x00, 0x04, b'e', b'c', b'h', b'o', 0x00, 0x13,
        0x02, 0x80,
    ];

    #[test]
    fn cassandra_entry_decodes_real_fixture_bytes() {
        let entry = read_entry_in(
            &CASSANDRA_ECHO_ROWS_DB.to_vec(),
            0x16,
            RowIndexFormat::Cassandra,
        )
        .unwrap();
        assert_eq!(entry.partition_key, b"echo");
        assert_eq!(entry.data_position, 0);
        // vint 0x13 zigzag-decodes to -10, from base 0x1c (just after the key).
        assert_eq!(entry.trie_root, 0x12);
        assert_eq!(entry.block_count, 2);
        assert_eq!(entry.local_deletion_time, i32::MAX);
        assert_eq!(entry.marked_for_delete_at, i64::MIN);
    }

    #[test]
    fn ferrosa_layout_misreads_cassandra_entry() {
        // The pre-fix failure (t_de515fd2): ferrosa's fixed-width reader runs
        // off the end of a Cassandra entry.
        let read = read_entry_in(
            &CASSANDRA_ECHO_ROWS_DB.to_vec(),
            0x16,
            RowIndexFormat::Ferrosa,
        );
        assert!(read.is_err(), "fixed-width layout must not fit: {read:?}");
    }

    /// Build `prefix` bytes of filler, then a Cassandra entry for key `pk`.
    fn cassandra_entry(prefix: usize, data_pos: u64, root_delta: i64, blocks: u64) -> Vec<u8> {
        let mut out = vec![0u8; prefix];
        out.extend_from_slice(&2u16.to_be_bytes());
        out.extend_from_slice(b"pk");
        let mut buf = [0u8; 9];
        let n = crate::varint::write_unsigned_vint(&mut buf, data_pos);
        out.extend_from_slice(&buf[..n]);
        let n = crate::varint::write_signed_vint(&mut buf, root_delta);
        out.extend_from_slice(&buf[..n]);
        let n = crate::varint::write_unsigned_vint(&mut buf, blocks);
        out.extend_from_slice(&buf[..n]);
        out
    }

    #[test]
    fn cassandra_entry_decodes_deleted_partition() {
        let mut data = cassandra_entry(10, 70_000, -14, 3);
        data.extend_from_slice(&1_700_000_000_000_000i64.to_be_bytes());
        data.extend_from_slice(&3_000_000_000u32.to_be_bytes());
        let entry = read_cassandra_entry(&data, 10).unwrap();
        assert_eq!(entry.data_position, 70_000);
        assert_eq!(entry.trie_root, 0);
        assert_eq!(entry.block_count, 3);
        assert_eq!(entry.marked_for_delete_at, 1_700_000_000_000_000);
        assert_eq!(entry.local_deletion_time as u32, 3_000_000_000);
    }

    #[test]
    fn cassandra_entry_rejects_inconsistent_fields() {
        let with_live = |mut data: Vec<u8>| {
            data.push(CASSANDRA_DELETION_IS_LIVE);
            data
        };
        // The trie root must precede the entry.
        let err = read_cassandra_entry(&with_live(cassandra_entry(10, 0, 0, 1)), 10).unwrap_err();
        assert!(err.to_string().contains("trie root"), "{err}");
        let err = read_cassandra_entry(&with_live(cassandra_entry(10, 0, -20, 1)), 10).unwrap_err();
        assert!(err.to_string().contains("trie root"), "{err}");
        // An indexed partition has at least one block.
        let err = read_cassandra_entry(&with_live(cassandra_entry(10, 0, -5, 0)), 10).unwrap_err();
        assert!(err.to_string().contains("block count"), "{err}");
        // A flag byte with the live bit set must be exactly the live byte.
        let mut data = cassandra_entry(10, 0, -5, 1);
        data.push(0x81);
        let err = read_cassandra_entry(&data, 10).unwrap_err();
        assert!(err.to_string().contains("DeletionTime"), "{err}");
    }

    #[test]
    fn round_trip_large_values() {
        let entry = RowIndexEntry {
            partition_key: vec![0xAB; 300],
            data_position: u64::MAX / 2,
            trie_root: 0x7FFF_FFFF_FFFF_FFFF,
            block_count: u32::MAX / 2,
            local_deletion_time: -1,
            marked_for_delete_at: i64::MAX,
        };
        let data = serialize_entry(&entry);
        let parsed = RowIndex::read_entry(&data, 0).unwrap();

        assert_eq!(parsed.partition_key.len(), 300);
        assert_eq!(parsed.data_position, entry.data_position);
        assert_eq!(parsed.trie_root, entry.trie_root);
        assert_eq!(parsed.block_count, entry.block_count);
        assert_eq!(parsed.local_deletion_time, -1);
        assert_eq!(parsed.marked_for_delete_at, i64::MAX);
    }
}

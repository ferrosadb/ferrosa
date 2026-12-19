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

//! Mutation type and self-describing binary serialization for the commit log.
//!
//! A [`Mutation`] groups one or more row writes to a single table. Unlike
//! SSTable row format (which uses delta-encoding against a
//! `SerializationHeader`), commit log entries must be self-describing — each
//! entry carries its own keyspace, table, key, and full row data.
//!
//! The serialization is hand-rolled, writing directly into a pre-sized buffer
//! with no intermediate allocations. Call [`Mutation::serialized_size()`] to
//! compute the exact byte count, allocate a buffer, then
//! [`Mutation::serialize_into()`] to write.
//!
//! # Binary Layout
//!
//! ```text
//! Mutation: mutation_id:[u8;16]
//!         | keyspace_len:u16 | keyspace | table_len:u16 | table
//!         | key_len:u16 | key_bytes | token:i64 | timestamp:i64
//!         | row_count:u16 | rows...
//!
//! Row: clustering_len:u16 | clustering
//!    | deletion_marked_for_delete_at:i64 | deletion_local_deletion_time:u32
//!    | liveness_timestamp:i64 | liveness_ttl:i32 | liveness_local_deletion_time:i32
//!    | cell_count:u16 | cells...
//!
//! Cell: column_index:u16 | timestamp:i64 | ttl:i32 | local_deletion_time:i32
//!     | value_len:i32 (-1=tombstone) | value
//!     | [path_len:u16 | path]   -- iff the 0x8000 bit of column_index is set
//! ```
//!
//! The high bit (`0x8000`) of `column_index` flags a **complex-column cell path**
//! (a collection element identity — timeuuid/element/key). The next bit
//! (`0x4000`) is a **transient Accord list-path rebind flag**: the coordinator
//! sets it on a non-frozen `list` append cell so the replica's apply phase
//! rewrites the cell's path from the coordinator-local wall clock to the
//! Accord-agreed execution timestamp (see
//! [`Mutation::deserialize_from_rebinding_list_paths`]). It is consumed at
//! decode time and NEVER reaches the SSTable — the stored column index is always
//! the clean low-14-bit value. Real column indices are `< 0x4000`, so simple
//! cells and old segments (which never set either bit) are byte-for-byte
//! identical to the pre-path format — no version bump required.
//!
//! All multi-byte integers are big-endian.
//!
//! # Column layout
//!
//! A mutation sent to another node, or stored for one, is followed by the
//! sender's [`ColumnLayout`], which says what its ordinals stand for
//! ([`Mutation::append_layout`], [`Mutation::deserialize_with_layout`]). The
//! commit log does not store one: an ALTER flushes the table first. Decoders
//! that predate it stop after the last row and never see it.
//!
//! # Backward Compatibility
//!
//! The `mutation_id` field (16 bytes) was added in format v2.  Old segments
//! that lack it are detected by the commit-log reader, which fills
//! `mutation_id` with all-zeros.  A zero `mutation_id` is **never** used for
//! deduplication — mutations with a zero id are always re-applied on replay.

use crate::column_layout::{ColumnLayout, LayoutError};
use ferrosa_common::accord::Timestamp as AccordTimestamp;
use ferrosa_common::{
    accord_list_cell_path, list_path_element_seq, CellValue, DecoratedKey, PartitionKey, Token,
};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use std::sync::Arc;

/// A mutation: one or more row writes targeting a single table.
#[derive(Debug, Clone)]
pub struct Mutation {
    /// Globally-unique mutation identifier (16 raw bytes).
    ///
    /// Generated at write time via [`Mutation::new`] from
    /// [`ferrosa_common::mutation_id::next_mutation_id`]: a UUIDv8 of a 60-bit per-process
    /// random prefix and a 62-bit counter (decision D8), so the commit log stores it as a
    /// prefix index and a counter delta. Ids from older builds are UUIDv4 and stay valid;
    /// they are stored whole. Used during commit-log
    /// replay to deduplicate mutations that were written more than once (e.g.
    /// because a crash occurred during a previous replay).
    ///
    /// **One id per mutation — never one id per statement or per batch.** Replay
    /// dedup keys on this id alone: it keeps one set of already-applied ids for a
    /// whole replay pass, spanning every table, and skips any mutation whose
    /// non-zero id is in that set (`StorageEngine::open` for the streaming pass,
    /// `StorageEngine::replay_mutations` for the pending one). So mutations of
    /// one statement must each carry a distinct id: sharing one would make replay
    /// apply the batch's first mutation and silently drop the rest. A counter-based id is
    /// safe only if it is unique per mutation across the whole log, and a collision here is
    /// silent data loss on replay: the generator never wraps its counter (it draws a new
    /// prefix at 2^62), and a restart draws a new prefix rather than resuming one
    /// (Lean: `CommitLogFrame.mkId_injective`).
    ///
    /// A zero value (`[0u8; 16]`) is the legacy sentinel for mutations read
    /// from old commit-log segments that pre-date this field.  Zero ids are
    /// **not** deduplicated — they are always re-applied.
    pub mutation_id: [u8; 16],
    /// Keyspace name.
    pub keyspace: compact_str::CompactString,
    /// Table name.
    pub table: compact_str::CompactString,
    /// Partition key (with cached token).
    pub key: DecoratedKey,
    /// Rows to write, shared rather than copied: the same `Arc<Row>` moves
    /// from the writer into the memtable, and a mutation fanned out to several
    /// consumers (memtable, async observers, replicas) shares one allocation.
    /// Encoders serialize from `&Row`; decoders build a fresh `Arc`.
    /// Keep the common single handle inline. Multi-row mutations spill as needed.
    pub rows: smallvec::SmallVec<[Arc<Row>; 1]>,
    /// Mutation timestamp (microseconds since epoch).
    pub timestamp: i64,
    /// The columns the cells of `rows` are numbered by, when the writer said
    /// so. The engine renumbers the rows by name if the table's columns have
    /// changed since. `None` means the engine's current columns: right only
    /// for rows numbered from the engine's own schema. Not part of the
    /// commit-log entry; see `column_layout` for how it crosses nodes.
    pub layout: Option<Arc<ColumnLayout>>,
}

impl Mutation {
    /// Heap retained by a staged mutation, charging shared owners in full.
    /// The caller accounts for slots in the enclosing collection.
    pub fn retained_heap_bytes(&self) -> usize {
        usize::from(self.keyspace.is_heap_allocated()) * self.keyspace.capacity()
            + usize::from(self.table.is_heap_allocated()) * self.table.capacity()
            + self.key.key.retained_heap_bytes()
            + self.rows.capacity() * std::mem::size_of::<Arc<Row>>()
            + self
                .rows
                .iter()
                .map(|row| crate::memtable::sharded::estimate_row_size(row))
                .sum::<usize>()
    }

    /// Creates a new mutation with a freshly-generated UUID.
    ///
    /// The id is minted per mutation on purpose: replay dedup keys on it alone,
    /// so it must not be shared across the mutations of one statement or batch.
    /// See the `mutation_id` field for the reasoning and the accepted cost of the
    /// OS-entropy call.
    pub fn new(
        keyspace: String,
        table: String,
        key: DecoratedKey,
        rows: Vec<Arc<Row>>,
        timestamp: i64,
    ) -> Self {
        Self::from_names(keyspace, table, key, rows, timestamp)
    }

    /// Store short identifiers inline and retain the full spelling of longer names.
    pub fn from_names(
        keyspace: impl Into<compact_str::CompactString>,
        table: impl Into<compact_str::CompactString>,
        key: DecoratedKey,
        rows: impl Into<smallvec::SmallVec<[Arc<Row>; 1]>>,
        timestamp: i64,
    ) -> Self {
        Self {
            mutation_id: ferrosa_common::mutation_id::next_mutation_id(),
            keyspace: keyspace.into(),
            table: table.into(),
            key,
            rows: rows.into(),
            timestamp,
            layout: None,
        }
    }

    /// A one-row mutation of a statement, with the columns it was planned
    /// under.
    pub fn of_planned_row(
        table_id: &crate::TableId,
        key: DecoratedKey,
        planned: crate::column_layout::PlannedRow,
        timestamp: i64,
    ) -> Self {
        Self::from_names(
            table_id.keyspace.as_str(),
            table_id.table.as_str(),
            key,
            [planned.row],
            timestamp,
        )
        .planned_under(&planned.columns)
    }

    /// Say which columns the cells are numbered by. See [`Self::layout`].
    #[must_use]
    pub fn planned_under(mut self, layout: &Arc<ColumnLayout>) -> Self {
        self.layout = Some(Arc::clone(layout));
        self
    }

    /// Returns `true` if this mutation carries the legacy zero `mutation_id`.
    ///
    /// Zero ids must never be used for deduplication: they are always
    /// re-applied during replay for backward compatibility with old segments.
    pub fn has_legacy_id(&self) -> bool {
        self.mutation_id == [0u8; 16]
    }
}

/// Errors that can occur during deserialization.
///
/// `Truncated` carries its payload boxed so `MutationError` stays at 24 bytes:
/// every field read of a commit-log mutation returns `Result<_, MutationError>`
/// (forge task t_6e068600).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MutationError {
    /// Buffer was truncated — not enough bytes to read a field.
    Truncated(Box<TruncatedRead>),
    /// A string field contained invalid UTF-8.
    InvalidUtf8 {
        /// Which field.
        field: &'static str,
    },
    /// A cell carried the Accord list-path rebind flag (`0x4000`) but did not
    /// have a 16-byte v1-TimeUUID path to rebind — the coordinator only sets the
    /// flag on `list` append cells, which always have a 16-byte path, so this is
    /// a corrupt/forged payload. Fail loud rather than silently mis-rebind.
    InvalidRebindListPath {
        /// The actual path length found (not 16).
        len: usize,
    },
    /// More rows than the format's `row_count:u16` can describe. Refused
    /// rather than written with a wrapped count.
    TooManyRows {
        /// The number of rows offered.
        rows: usize,
    },
    /// Two serialized mutations offered to
    /// [`Mutation::concat_serialized_partition`] name different partitions.
    PartitionMismatch {
        /// Which header field differed.
        field: &'static str,
    },
    /// [`Mutation::concat_serialized_partition`] was given no mutations.
    NothingToJoin,
    /// What follows the rows is not a column layout.
    Layout(Box<LayoutError>),
}

/// Payload of [`MutationError::Truncated`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TruncatedRead {
    /// What field was being read.
    pub field: &'static str,
    /// How many bytes were needed.
    pub needed: usize,
    /// How many bytes were available.
    pub available: usize,
}

impl std::fmt::Display for MutationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MutationError::Truncated(read) => write!(
                f,
                "truncated buffer reading {}: needed {} bytes, got {}",
                read.field, read.needed, read.available
            ),
            MutationError::InvalidUtf8 { field } => {
                write!(f, "invalid UTF-8 in field {field}")
            }
            MutationError::InvalidRebindListPath { len } => write!(
                f,
                "cell has the Accord list-path rebind flag but a {len}-byte path (expected a \
                 16-byte v1 TimeUUID)"
            ),
            MutationError::TooManyRows { rows } => write!(
                f,
                "{rows} rows do not fit one mutation (row_count is a u16, max {})",
                u16::MAX
            ),
            MutationError::PartitionMismatch { field } => write!(
                f,
                "cannot join two mutations of different partitions: their {field} differs"
            ),
            MutationError::NothingToJoin => write!(f, "no mutations to join"),
            MutationError::Layout(e) => write!(f, "after the mutation's rows: {e}"),
        }
    }
}

impl std::error::Error for MutationError {}

type Result<T> = std::result::Result<T, MutationError>;

// ---------------------------------------------------------------------------
// Helper: cursor for reading from a byte slice
// ---------------------------------------------------------------------------

struct ReadCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ReadCursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn read_bytes(&mut self, n: usize, field: &'static str) -> Result<&'a [u8]> {
        if self.remaining() < n {
            return Err(MutationError::Truncated(Box::new(TruncatedRead {
                field,
                needed: n,
                available: self.remaining(),
            })));
        }
        let slice = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    fn read_u16(&mut self, field: &'static str) -> Result<u16> {
        let bytes = self.read_bytes(2, field)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn read_i32(&mut self, field: &'static str) -> Result<i32> {
        let bytes = self.read_bytes(4, field)?;
        Ok(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn read_u32(&mut self, field: &'static str) -> Result<u32> {
        let bytes = self.read_bytes(4, field)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn read_i64(&mut self, field: &'static str) -> Result<i64> {
        let bytes = self.read_bytes(8, field)?;
        Ok(i64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    fn read_string(&mut self, field: &'static str) -> Result<String> {
        let len = self.read_u16(field)? as usize;
        let bytes = self.read_bytes(len, field)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| MutationError::InvalidUtf8 { field })
    }

    fn read_byte_vec(&mut self, field: &'static str) -> Result<Vec<u8>> {
        let len = self.read_u16(field)? as usize;
        let bytes = self.read_bytes(len, field)?;
        Ok(bytes.to_vec())
    }
}

// ---------------------------------------------------------------------------
// Helper: write cursor into a mutable byte slice
// ---------------------------------------------------------------------------

struct WriteCursor<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> WriteCursor<'a> {
    fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn write_bytes(&mut self, data: &[u8]) {
        self.buf[self.pos..self.pos + data.len()].copy_from_slice(data);
        self.pos += data.len();
    }

    fn write_u16(&mut self, v: u16) {
        self.write_bytes(&v.to_be_bytes());
    }

    fn write_i32(&mut self, v: i32) {
        self.write_bytes(&v.to_be_bytes());
    }

    fn write_u32(&mut self, v: u32) {
        self.write_bytes(&v.to_be_bytes());
    }

    fn write_i64(&mut self, v: i64) {
        self.write_bytes(&v.to_be_bytes());
    }

    fn write_string(&mut self, s: &str) {
        self.write_u16(s.len() as u16);
        self.write_bytes(s.as_bytes());
    }

    fn write_byte_vec(&mut self, data: &[u8]) {
        self.write_u16(data.len() as u16);
        self.write_bytes(data);
    }
}

// ---------------------------------------------------------------------------
// Size computation helpers
// ---------------------------------------------------------------------------

/// Size of a length-prefixed string: 2-byte u16 length + string bytes.
fn string_size(s: &str) -> usize {
    2 + s.len()
}

/// Size of a length-prefixed byte array: 2-byte u16 length + data bytes.
fn byte_vec_size(data: &[u8]) -> usize {
    2 + data.len()
}

/// High bit of a cell's `column_index`, set to signal that a complex-column cell
/// **path** follows the value. Real column indices are `< 0x8000`, and a simple
/// (scalar) cell — the only kind pre-dating this and the only kind produced until
/// the write path emits complex cells — never sets it, so old commit-log segments
/// and simple cells serialize byte-for-byte as before. Only path-bearing cells use
/// the extended encoding; no format-version bump is needed.
const CELL_HAS_PATH_FLAG: u16 = 0x8000;
/// Second-highest bit of a cell's `column_index`, set by the coordinator to mark
/// a non-frozen `list` append cell whose path must be **rebound** from the
/// coordinator-local wall clock to the Accord-agreed execution timestamp at apply
/// time (see [`Mutation::deserialize_from_rebinding_list_paths`]). Transient: it
/// is stripped at decode and never persisted — the stored column index is always
/// the clean low-14-bit value. Only set on the Accord write path, so old segments
/// and the AP/logged-batch paths never carry it. Public so the CQL coordinator
/// (`ferrosa-cql`) sets exactly this bit when materializing an Accord list append
/// — one source of truth for the flag value across the serialize/deserialize seam.
pub const CELL_REBIND_LIST_PATH_FLAG: u16 = 0x4000;
/// Mask for the real column index (the low 14 bits) once both high flags are
/// stripped. Real column indices are `< 0x4000` (16384) — far beyond any table.
const CELL_COLUMN_INDEX_MASK: u16 = 0x3FFF;

/// Size of a single serialized cell.
fn cell_size(cell: &CellValue) -> usize {
    // column_index:u16 + timestamp:i64 + ttl:i32 + local_deletion_time:i32 + value_len:i32
    let header = 2 + 8 + 4 + 4 + 4; // = 22
    let value_bytes = match &cell.value {
        Some(v) => v.len(),
        None => 0, // tombstone: value_len = -1, no bytes follow
    };
    // Complex-cell path (when present): path_len:u16 + path bytes.
    let path_bytes = cell.path.as_ref().map_or(0, |p| 2 + p.len());
    header + value_bytes + path_bytes
}

/// [`row_size`] of a purged view.
fn purged_row_size(row: &crate::compaction::purge::PurgedRow<'_>) -> usize {
    byte_vec_size(row.clustering())
        + 8
        + 4
        + 8
        + 4
        + 4
        + 2
        + row.cells().map(|(_, cell)| cell_size(cell)).sum::<usize>()
}

/// Size of a single serialized row.
fn row_size(row: &Row) -> usize {
    let mut size = 0;
    // clustering_len:u16 + clustering bytes
    size += byte_vec_size(&row.clustering);
    // deletion: marked_for_delete_at:i64 + local_deletion_time:u32
    size += 8 + 4;
    // liveness: timestamp:i64 + ttl:i32 + local_deletion_time:i32
    size += 8 + 4 + 4;
    // cell_count:u16
    size += 2;
    // cells
    for (_, cell) in &row.cells {
        size += cell_size(cell);
    }
    size
}

/// The header of a serialized mutation, read without decoding its rows.
struct SerializedHeader<'a> {
    keyspace: &'a [u8],
    table: &'a [u8],
    key: &'a [u8],
    token: i64,
    /// Offset of the `timestamp:i64` field; `row_count:u16` follows it.
    timestamp_at: usize,
    timestamp: i64,
    row_count: u16,
    /// Offset of the first row.
    rows_at: usize,
}

impl<'a> SerializedHeader<'a> {
    fn read(buf: &'a [u8]) -> Result<Self> {
        let mut r = ReadCursor::new(buf);
        r.read_bytes(16, "mutation_id")?;
        let len = r.read_u16("keyspace")? as usize;
        let keyspace = r.read_bytes(len, "keyspace")?;
        let len = r.read_u16("table")? as usize;
        let table = r.read_bytes(len, "table")?;
        let len = r.read_u16("key")? as usize;
        let key = r.read_bytes(len, "key")?;
        let token = r.read_i64("token")?;
        let timestamp_at = r.pos;
        let timestamp = r.read_i64("timestamp")?;
        let row_count = r.read_u16("row_count")?;
        Ok(Self {
            keyspace,
            table,
            key,
            token,
            timestamp_at,
            timestamp,
            row_count,
            rows_at: r.pos,
        })
    }
}

impl Mutation {
    /// Computes the exact serialized byte count for this mutation.
    ///
    /// Use this to allocate a buffer before calling [`serialize_into()`](Self::serialize_into).
    pub fn serialized_size(&self) -> usize {
        let mut size = 0;
        // mutation_id: [u8; 16]
        size += 16;
        // keyspace: len:u16 + bytes
        size += string_size(&self.keyspace);
        // table: len:u16 + bytes
        size += string_size(&self.table);
        // key: len:u16 + bytes
        size += byte_vec_size(self.key.key.as_bytes());
        // token: i64
        size += 8;
        // timestamp: i64
        size += 8;
        // row_count: u16
        size += 2;
        // rows
        for row in &self.rows {
            size += row_size(row);
        }
        size
    }

    /// Join serialized mutations of ONE partition into one: the first part's
    /// header, then every part's rows in order, with the latest of their
    /// timestamps, then their column layout. The rows are copied as bytes, so
    /// nothing a decode strips (the transient list-path rebind flag) is lost.
    ///
    /// A CQL transaction stages one mutation per statement. Statements on one
    /// partition must reach the applier as ONE mutation, so the applier sees
    /// every timestamp they wrote together and keeps their order when it moves
    /// them to the agreed time (t_caa4846c).
    ///
    /// # Errors
    ///
    /// No parts, a part that does not decode, parts of different partitions
    /// (refused by the differing field, `table` first), parts whose rows were
    /// built before and after an `ALTER` (one mutation has one layout), or more
    /// rows than `row_count:u16` holds.
    pub fn concat_serialized_partition(parts: &[&[u8]]) -> Result<Vec<u8>> {
        let Some((head, rest)) = parts.split_first() else {
            return Err(MutationError::NothingToJoin);
        };
        let first = SerializedHeader::read(head)?;
        let mut rows = usize::from(first.row_count);
        let mut timestamp = first.timestamp;
        let (_, layout) = Self::deserialize_with_trailer(head, None)?;
        let head_rows = &head[first.rows_at..head.len() - layout.len()];
        let mut size = head.len();
        let mut tails = Vec::with_capacity(rest.len());
        for part in rest {
            let next = SerializedHeader::read(part)?;
            let field = if first.keyspace != next.keyspace {
                Some("keyspace")
            } else if first.table != next.table {
                Some("table")
            } else if first.key != next.key || first.token != next.token {
                Some("partition key")
            } else {
                None
            };
            if let Some(field) = field {
                return Err(MutationError::PartitionMismatch { field });
            }
            let (_, next_layout) = Self::deserialize_with_trailer(part, None)?;
            if next_layout != layout {
                return Err(MutationError::PartitionMismatch {
                    field: "column layout",
                });
            }
            rows += usize::from(next.row_count);
            timestamp = timestamp.max(next.timestamp);
            let tail = &part[next.rows_at..part.len() - layout.len()];
            size += tail.len();
            tails.push(tail);
        }
        let row_count = u16::try_from(rows).map_err(|_| MutationError::TooManyRows { rows })?;
        let mut out = Vec::with_capacity(size);
        out.extend_from_slice(&head[..first.timestamp_at]);
        out.extend_from_slice(&timestamp.to_be_bytes());
        out.extend_from_slice(&row_count.to_be_bytes());
        out.extend_from_slice(head_rows);
        for tail in tails {
            out.extend_from_slice(tail);
        }
        out.extend_from_slice(layout);
        Ok(out)
    }

    /// Computes the serialized size for a single-row mutation without first
    /// constructing an owned [`Mutation`].
    pub fn serialized_size_for_single_row(
        keyspace: &str,
        table: &str,
        key: &DecoratedKey,
        row: &Row,
    ) -> usize {
        16 + string_size(keyspace)
            + string_size(table)
            + byte_vec_size(key.key.as_bytes())
            + 8
            + 8
            + 2
            + row_size(row)
    }

    /// Serializes this mutation into a pre-sized buffer.
    ///
    /// # Panics
    ///
    /// Panics if `buf.len() < self.serialized_size()`.
    pub fn serialize_into(&self, buf: &mut [u8]) {
        assert!(
            buf.len() >= self.serialized_size(),
            "buffer too small: got {}, need {}",
            buf.len(),
            self.serialized_size()
        );

        let mut w = WriteCursor::new(buf);

        // mutation_id: 16 raw bytes (UUID)
        w.write_bytes(&self.mutation_id);

        // Mutation header
        w.write_string(&self.keyspace);
        w.write_string(&self.table);
        w.write_byte_vec(self.key.key.as_bytes());
        w.write_i64(self.key.token.0);
        w.write_i64(self.timestamp);
        w.write_u16(self.rows.len() as u16);

        // Rows
        for row in &self.rows {
            Self::serialize_row(&mut w, row);
        }
    }

    /// Serializes a single-row mutation into a pre-sized buffer without
    /// cloning the row into an owned [`Mutation`] first.
    ///
    /// # Panics
    ///
    /// Panics if `buf.len()` is too small for the serialized mutation.
    pub fn serialize_single_row_into(
        mutation_id: [u8; 16],
        keyspace: &str,
        table: &str,
        key: &DecoratedKey,
        row: &Row,
        timestamp: i64,
        buf: &mut [u8],
    ) {
        let required = Self::serialized_size_for_single_row(keyspace, table, key, row);
        assert!(
            buf.len() >= required,
            "buffer too small: got {}, need {}",
            buf.len(),
            required
        );

        let mut w = WriteCursor::new(buf);
        w.write_bytes(&mutation_id);
        w.write_string(keyspace);
        w.write_string(table);
        w.write_byte_vec(key.key.as_bytes());
        w.write_i64(key.token.0);
        w.write_i64(timestamp);
        w.write_u16(1);
        Self::serialize_row(&mut w, row);
    }

    /// Serialize a mutation of borrowed rows into a new buffer, without
    /// cloning the rows into an owned [`Mutation`] first. Byte-identical to
    /// [`Self::serialize_into`] for the same fields.
    ///
    /// Refuses more than `u16::MAX` rows (`MutationError::TooManyRows`)
    /// instead of wrapping the count.
    pub fn serialize_borrowed_rows(
        mutation_id: [u8; 16],
        keyspace: &str,
        table: &str,
        key: &DecoratedKey,
        timestamp: i64,
        rows: &[&Row],
    ) -> Result<Vec<u8>> {
        let row_count = u16::try_from(rows.len())
            .map_err(|_| MutationError::TooManyRows { rows: rows.len() })?;
        let size = 16
            + string_size(keyspace)
            + string_size(table)
            + byte_vec_size(key.key.as_bytes())
            + 8
            + 8
            + 2
            + rows.iter().map(|row| row_size(row)).sum::<usize>();
        let mut buf = vec![0u8; size];
        let mut w = WriteCursor::new(&mut buf);
        w.write_bytes(&mutation_id);
        w.write_string(keyspace);
        w.write_string(table);
        w.write_byte_vec(key.key.as_bytes());
        w.write_i64(key.token.0);
        w.write_i64(timestamp);
        w.write_u16(row_count);
        for row in rows {
            Self::serialize_row(&mut w, row);
        }
        Ok(buf)
    }

    /// [`Self::serialize_borrowed_rows`] of each row as `policy` would purge
    /// it, without copying any row. A row the purge leaves vacant is left out.
    /// A read repair uses it to send a replica only what that replica could not
    /// drop on its own ([`crate::compaction::purge::repair_guard`]). With
    /// nothing purgeable the bytes equal `serialize_borrowed_rows`. `None` when
    /// the purge leaves no row: there is nothing to write.
    pub fn serialize_purged_rows(
        mutation_id: [u8; 16],
        keyspace: &str,
        table: &str,
        key: &DecoratedKey,
        timestamp: i64,
        rows: &[&Row],
        policy: &crate::compaction::purge::PurgePolicy,
    ) -> Result<Option<Vec<u8>>> {
        use crate::compaction::purge::PurgedRow;
        let kept = || {
            rows.iter()
                .map(|row| PurgedRow::new(row, policy))
                .filter(|view| !view.is_vacant())
        };
        let kept_rows = kept().count();
        if kept_rows == 0 {
            return Ok(None);
        }
        let row_count =
            u16::try_from(kept_rows).map_err(|_| MutationError::TooManyRows { rows: kept_rows })?;
        let size = 16
            + string_size(keyspace)
            + string_size(table)
            + byte_vec_size(key.key.as_bytes())
            + 8
            + 8
            + 2
            + kept().map(|view| purged_row_size(&view)).sum::<usize>();
        let mut buf = vec![0u8; size];
        let mut w = WriteCursor::new(&mut buf);
        w.write_bytes(&mutation_id);
        w.write_string(keyspace);
        w.write_string(table);
        w.write_byte_vec(key.key.as_bytes());
        w.write_i64(key.token.0);
        w.write_i64(timestamp);
        w.write_u16(row_count);
        for view in kept() {
            Self::serialize_purged_row(&mut w, &view);
        }
        Ok(Some(buf))
    }

    /// [`Self::serialize_row`] over a purged view: the same layout.
    fn serialize_purged_row(
        w: &mut WriteCursor<'_>,
        row: &crate::compaction::purge::PurgedRow<'_>,
    ) {
        w.write_byte_vec(row.clustering());
        let deletion = row.deletion();
        w.write_i64(deletion.marked_for_delete_at);
        w.write_u32(deletion.local_deletion_time);
        let liveness = row.liveness();
        w.write_i64(liveness.timestamp);
        w.write_i32(liveness.ttl);
        w.write_i32(liveness.local_deletion_time);
        w.write_u16(row.cells().count() as u16);
        for (column_index, cell) in row.cells() {
            Self::serialize_cell(w, *column_index, cell);
        }
    }

    fn serialize_row(w: &mut WriteCursor<'_>, row: &Row) {
        // Clustering key
        w.write_byte_vec(&row.clustering);

        // Row deletion
        w.write_i64(row.deletion.marked_for_delete_at);
        w.write_u32(row.deletion.local_deletion_time);

        // Primary key liveness
        w.write_i64(row.primary_key_liveness.timestamp);
        w.write_i32(row.primary_key_liveness.ttl);
        w.write_i32(row.primary_key_liveness.local_deletion_time);

        // Cells
        w.write_u16(row.cells.len() as u16);
        for (column_index, cell) in &row.cells {
            Self::serialize_cell(w, *column_index, cell);
        }
    }

    fn serialize_cell(w: &mut WriteCursor<'_>, column_index: u16, cell: &CellValue) {
        // The caller may pre-set the transient rebind flag (0x4000) on the column
        // index for an Accord `list` append cell; pass it through so the replica's
        // apply phase can rebind the path. The path flag (0x8000) is derived from
        // the cell, never passed in — fail loud if a real index collides with it.
        let rebind = column_index & CELL_REBIND_LIST_PATH_FLAG;
        assert!(
            column_index & !(CELL_REBIND_LIST_PATH_FLAG | CELL_COLUMN_INDEX_MASK) == 0,
            "column index {} collides with a reserved cell flag (>= 0x8000, or >= 0x4000 without \
             being the rebind flag)",
            column_index & CELL_COLUMN_INDEX_MASK
        );
        let tagged = (column_index & CELL_COLUMN_INDEX_MASK)
            | rebind
            | if cell.path.is_some() {
                CELL_HAS_PATH_FLAG
            } else {
                0
            };
        w.write_u16(tagged);
        w.write_i64(cell.timestamp);
        w.write_i32(cell.ttl);
        w.write_i32(cell.local_deletion_time);

        match &cell.value {
            None => {
                // Tombstone: value_len = -1
                w.write_i32(-1);
            }
            Some(v) => {
                w.write_i32(v.len() as i32);
                w.write_bytes(v);
            }
        }

        // Complex-column cell path (path_len:u16 | path bytes), only when present.
        if let Some(path) = &cell.path {
            w.write_byte_vec(path);
        }
    }

    /// Deserializes a mutation from a byte slice.
    ///
    /// Returns an error if the buffer is truncated or contains invalid UTF-8
    /// in string fields. Any transient Accord list-path rebind flag (`0x4000`)
    /// on a cell is **stripped** (the clean column index is kept) but the path is
    /// left as-is — use [`deserialize_from_rebinding_list_paths`] on the apply
    /// path to actually rebind. In practice only the Accord apply path ever sees
    /// a flagged payload, so this default decode never encounters the flag.
    ///
    /// [`deserialize_from_rebinding_list_paths`]: Self::deserialize_from_rebinding_list_paths
    ///
    /// Every timestamp is normalised with
    /// [`ferrosa_common::normalize_cell_ts`]: bytes written by a build that
    /// stamped Accord cells in nanoseconds decode to microseconds (t_cf637b6e).
    pub fn deserialize_from(buf: &[u8]) -> Result<Self> {
        Self::deserialize_inner(buf, None).map(|(m, _)| m)
    }

    /// [`Self::deserialize_from`], also returning how many legacy nanosecond
    /// timestamps were normalised, so a caller decoding a whole unit (a
    /// commit-log segment) can report it once for the unit.
    pub fn deserialize_from_counting_legacy_ns(buf: &[u8]) -> Result<(Self, u64)> {
        Self::deserialize_inner(buf, None)
    }

    /// Deserialize a mutation, rebinding every Accord `list` append cell (flagged
    /// with `0x4000`) to the agreed execution timestamp `t`.
    ///
    /// The coordinator stamps a list append cell's path with its own wall clock
    /// *before* consensus picks `t`, which would order concurrent appends by
    /// coordinator clock rather than the Accord total order (non-strict-
    /// serializable, t_68f226b5). This rewrites each flagged cell's path to
    /// [`accord_list_cell_path(&t, element_seq)`], preserving the element's
    /// within-append order (`element_seq` recovered from the pre-consensus path's
    /// clock_seq) while making the primary order the Accord `t`. Non-flagged cells
    /// (scalars, `set`/`map` elements, non-frozen UDT fields) are untouched. The
    /// stripped-clean column index is stored, so the flag never reaches the
    /// SSTable. Fails loud if a flagged cell lacks a 16-byte path.
    pub fn deserialize_from_rebinding_list_paths(buf: &[u8], t: AccordTimestamp) -> Result<Self> {
        Self::deserialize_inner(buf, Some(t)).map(|(m, _)| m)
    }

    /// The serialized mutation with the layout its ordinals use after it.
    pub fn append_layout(mut serialized: Vec<u8>, layout: &ColumnLayout) -> Vec<u8> {
        serialized.extend_from_slice(layout.encoded());
        serialized
    }

    /// Serialize into `buf`, replacing what it held, with `layout` after the
    /// rows.
    pub fn serialize_with_layout_into(&self, layout: &ColumnLayout, buf: &mut Vec<u8>) {
        let rows = self.serialized_size();
        buf.clear();
        buf.resize(rows, 0);
        self.serialize_into(buf);
        buf.extend_from_slice(layout.encoded());
    }

    /// Replace `buf` with this mutation and the columns it was planned under
    /// ([`Self::layout`]), for a reader on another node or in a later step. A
    /// mutation that does not name them is refused: its reader would have to
    /// guess.
    pub fn serialize_planned_into(&self, buf: &mut Vec<u8>) -> ferrosa_common::Result<()> {
        let layout = self.layout.as_ref().ok_or_else(|| {
            ferrosa_common::Error::InvalidData(format!(
                "a write to {}.{} does not say which columns its cells use",
                self.keyspace, self.table
            ))
        })?;
        self.serialize_with_layout_into(layout, buf);
        Ok(())
    }

    /// This mutation's rows with their cells numbered by `columns`, for a
    /// reader that decodes by position. Rows are copied only when the numbers
    /// differ; a mutation that names no columns is returned as it is.
    /// `unknown` says what to do with a cell whose column `columns` lacks.
    pub fn rows_numbered_by(
        &self,
        columns: &Arc<ColumnLayout>,
        unknown: crate::column_layout::UnknownColumn,
    ) -> ferrosa_common::Result<std::borrow::Cow<'_, [Arc<Row>]>> {
        use std::borrow::Cow;
        let Some(own) = &self.layout else {
            return Ok(Cow::Borrowed(&self.rows));
        };
        let mapping = crate::store::admission::mapping_between(own, columns);
        if mapping.is_identity() {
            return Ok(Cow::Borrowed(&self.rows));
        }
        // Shares the rows; `map_rows` copies only those with a moved cell.
        let mut rows: Vec<Arc<Row>> = self.rows.iter().map(Arc::clone).collect();
        mapping.map_rows(&mut rows, unknown).map_err(|e| {
            crate::store::admission::schema_changed(&self.keyspace, &self.table, &e)
        })?;
        Ok(Cow::Owned(rows))
    }

    /// Read what [`Self::serialize_planned_into`] wrote. The layout stays with
    /// the mutation; it is `None` for a frame that had none.
    pub fn deserialize_planned(buf: &[u8]) -> Result<Self> {
        let (mut mutation, layout) = Self::deserialize_with_layout(buf, None)?;
        mutation.layout = layout.map(Arc::new);
        Ok(mutation)
    }

    /// Decode a mutation and return it with the undecoded bytes after its last
    /// row: a column layout, or nothing from a sender that predates them.
    /// `rebind_t` is as for [`Self::deserialize_from_rebinding_list_paths`].
    pub fn deserialize_with_trailer(
        buf: &[u8],
        rebind_t: Option<AccordTimestamp>,
    ) -> Result<(Self, &[u8])> {
        let mut legacy = LegacyNsTally::default();
        let (mutation, end) = Self::decode_fields(buf, rebind_t, &mut legacy)?;
        legacy.report();
        Ok((mutation, &buf[end..]))
    }

    /// Decode a mutation and the column layout after it: `None` when the
    /// sender predates layouts. Anything else after the rows is an error.
    /// `rebind_t` is as for [`Self::deserialize_from_rebinding_list_paths`].
    pub fn deserialize_with_layout(
        buf: &[u8],
        rebind_t: Option<AccordTimestamp>,
    ) -> Result<(Self, Option<ColumnLayout>)> {
        let (mutation, trailer) = Self::deserialize_with_trailer(buf, rebind_t)?;
        let layout =
            ColumnLayout::from_trailer(trailer).map_err(|e| MutationError::Layout(Box::new(e)))?;
        Ok((mutation, layout))
    }

    /// Decode, normalising every timestamp; returns the mutation and the
    /// number of legacy nanosecond timestamps normalised, which is also added
    /// to `legacy_ns_timestamps_normalised_total{source="mutation"}`.
    fn deserialize_inner(buf: &[u8], rebind_t: Option<AccordTimestamp>) -> Result<(Self, u64)> {
        let mut legacy = LegacyNsTally::default();
        let (mutation, _end) = Self::decode_fields(buf, rebind_t, &mut legacy)?;
        legacy.report();
        Ok((mutation, legacy.count))
    }

    /// The mutation, and the offset just past its last row.
    fn decode_fields(
        buf: &[u8],
        rebind_t: Option<AccordTimestamp>,
        legacy: &mut LegacyNsTally,
    ) -> Result<(Self, usize)> {
        let mut r = ReadCursor::new(buf);

        // mutation_id: 16 raw bytes (UUID v4, or all-zeros for legacy entries)
        let id_bytes = r.read_bytes(16, "mutation_id")?;
        let mut mutation_id = [0u8; 16];
        mutation_id.copy_from_slice(id_bytes);

        let keyspace = r.read_string("keyspace")?;
        let table = r.read_string("table")?;
        let key_bytes = r.read_byte_vec("key")?;
        let token_val = r.read_i64("token")?;
        let timestamp = legacy.normalise(r.read_i64("timestamp")?);
        let row_count = r.read_u16("row_count")? as usize;

        let key = DecoratedKey {
            token: Token(token_val),
            key: PartitionKey::new(key_bytes),
        };

        let mut rows = smallvec::SmallVec::with_capacity(row_count);
        for _ in 0..row_count {
            rows.push(Arc::new(Self::deserialize_row(&mut r, rebind_t, legacy)?));
        }

        let mutation = Mutation {
            layout: None,
            mutation_id,
            keyspace: keyspace.into(),
            table: table.into(),
            key,
            rows,
            timestamp,
        };
        Ok((mutation, r.pos))
    }

    fn deserialize_row(
        r: &mut ReadCursor<'_>,
        rebind_t: Option<AccordTimestamp>,
        legacy: &mut LegacyNsTally,
    ) -> Result<Row> {
        let clustering = r.read_byte_vec("clustering")?;

        let marked_for_delete_at = legacy.normalise(r.read_i64("deletion.marked_for_delete_at")?);
        let deletion_ldt = r.read_u32("deletion.local_deletion_time")?;
        let deletion = DeletionTime::new(marked_for_delete_at, deletion_ldt);

        let liveness_ts = legacy.normalise(r.read_i64("liveness.timestamp")?);
        let liveness_ttl = r.read_i32("liveness.ttl")?;
        let liveness_ldt = r.read_i32("liveness.local_deletion_time")?;
        let primary_key_liveness = LivenessInfo {
            timestamp: liveness_ts,
            ttl: liveness_ttl,
            local_deletion_time: liveness_ldt,
        };

        let cell_count = r.read_u16("cell_count")? as usize;
        let mut cells = Vec::with_capacity(cell_count);
        for _ in 0..cell_count {
            cells.push(Self::deserialize_cell(r, rebind_t, legacy)?);
        }

        Ok(Row {
            clustering,
            cells,
            deletion,
            primary_key_liveness,
        })
    }

    fn deserialize_cell(
        r: &mut ReadCursor<'_>,
        rebind_t: Option<AccordTimestamp>,
        legacy: &mut LegacyNsTally,
    ) -> Result<(u16, CellValue)> {
        let tagged = r.read_u16("cell.column_index")?;
        let has_path = tagged & CELL_HAS_PATH_FLAG != 0;
        let needs_rebind = tagged & CELL_REBIND_LIST_PATH_FLAG != 0;
        // The clean column index — both transient flags stripped, so the stored
        // index (and thus the SSTable) never carries them.
        let column_index = tagged & CELL_COLUMN_INDEX_MASK;
        let timestamp = legacy.normalise(r.read_i64("cell.timestamp")?);
        let ttl = r.read_i32("cell.ttl")?;
        let local_deletion_time = r.read_i32("cell.local_deletion_time")?;
        let value_len = r.read_i32("cell.value_len")?;

        let value = if value_len == -1 {
            None
        } else {
            let len = value_len as usize;
            let bytes = r.read_bytes(len, "cell.value")?;
            Some(bytes.to_vec())
        };

        // A complex-column cell path follows the value iff the flag was set. Old
        // segments and simple cells never set it, so they decode with path == None.
        let mut path = if has_path {
            Some(r.read_byte_vec("cell.path")?)
        } else {
            None
        };

        // Accord list-path rebind: when this cell was flagged AND a rebind
        // timestamp was supplied (the apply path), rewrite the coordinator-clock
        // list path to the agreed execution timestamp, preserving the element's
        // within-append order via the original path's clock_seq. A flagged cell
        // must have a 16-byte v1-TimeUUID path — fail loud otherwise.
        if needs_rebind {
            if let Some(t) = rebind_t {
                let old = path.as_deref().unwrap_or_default();
                let element_seq = list_path_element_seq(old)
                    .ok_or(MutationError::InvalidRebindListPath { len: old.len() })?;
                path = Some(accord_list_cell_path(&t, element_seq));
            }
        }

        Ok((
            column_index,
            CellValue {
                value: value.map(Into::into),
                timestamp,
                ttl,
                local_deletion_time,
                path,
            },
        ))
    }
}

/// Counts the legacy nanosecond timestamps one decode normalised (t_cf637b6e).
#[derive(Default)]
struct LegacyNsTally {
    count: u64,
}

/// Set once the first legacy-stamped mutation of this process has been
/// logged. Later ones are only counted: mutations arrive per write, so a line
/// each would bury everything else. Commit-log replay reports per segment.
static LEGACY_NS_MUTATION_SEEN: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

impl LegacyNsTally {
    #[inline]
    fn normalise(&mut self, raw: i64) -> i64 {
        if ferrosa_common::is_legacy_ns(raw) {
            self.count += 1;
        }
        ferrosa_common::normalize_cell_ts(raw)
    }

    fn report(&self) {
        if self.count == 0 {
            return;
        }
        ferrosa_common::cell_ts::record_legacy_ns_normalised(
            ferrosa_common::cell_ts::LegacyNsSource::Mutation,
            self.count,
        );
        if !LEGACY_NS_MUTATION_SEEN.swap(true, std::sync::atomic::Ordering::Relaxed) {
            tracing::warn!(
                normalised = self.count,
                "decoded a mutation carrying legacy nanosecond timestamps; they are read as \
                 microseconds (t_cf637b6e). Further ones are counted in \
                 legacy_ns_timestamps_normalised_total{{source=\"mutation\"}}, not logged"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

    #[test]
    fn inline_and_long_names_round_trip_and_charge_only_retained_heap() {
        let mut mutation = simple_mutation();
        mutation.keyspace = "public".into();
        mutation.table = "pgbench_accounts".into();
        assert!(!mutation.keyspace.is_heap_allocated());
        assert!(!mutation.table.is_heap_allocated());
        let short = mutation.retained_heap_bytes();
        mutation.table = "long_name_".repeat(6).into();
        assert_eq!(
            mutation.retained_heap_bytes(),
            short + mutation.table.capacity()
        );
        let mut buf = vec![0; mutation.serialized_size()];
        mutation.serialize_into(&mut buf);
        let decoded = Mutation::deserialize_from(&buf).unwrap();
        assert_eq!(decoded.keyspace, mutation.keyspace);
        assert_eq!(decoded.table, mutation.table);
    }

    /// Golden: the commit-log bytes of a partition key, pinned before the
    /// key's in-memory storage changed (t_7a1e2cc3). Segments on disk are read
    /// by later builds, so these bytes must never move.
    #[test]
    fn golden_key_bytes_in_commit_log_entry() {
        let m = Mutation {
            layout: None,
            mutation_id: [7u8; 16],
            keyspace: "k".into(),
            table: "t".into(),
            key: DecoratedKey {
                token: Token(0x0102_0304_0506_0708),
                key: PartitionKey::new(vec![0xDE, 0xAD, 0x00]),
            },
            rows: smallvec::smallvec![],
            timestamp: 9,
        };
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        let mut expected = vec![7u8; 16];
        expected.extend_from_slice(&[0, 1, b'k', 0, 1, b't']);
        expected.extend_from_slice(&[0, 3, 0xDE, 0xAD, 0x00]);
        expected.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
        expected.extend_from_slice(&9i64.to_be_bytes());
        expected.extend_from_slice(&[0, 0]);
        assert_eq!(buf, expected);
        let back = Mutation::deserialize_from(&buf).expect("decode golden");
        assert_eq!(back.key, m.key);
        assert_eq!(back.key.key.as_bytes(), &[0xDE, 0xAD, 0x00]);
    }

    /// A mutation as a pre-t_cf637b6e build encoded an Accord write: every LWW
    /// stamp in nanoseconds. The same bytes arrive by commit-log replay,
    /// batchlog replay, an internode `MutationForward`, a hint, repair
    /// streaming and the Accord apply/read-vote paths — all through
    /// `deserialize_inner`.
    fn legacy_ns_mutation_bytes(micros: i64) -> Vec<u8> {
        let ns = micros * 1_000 + 789;
        let m = Mutation {
            layout: None,
            mutation_id: [3u8; 16],
            keyspace: "ks".into(),
            table: "t".into(),
            key: DecoratedKey::new(PartitionKey::new(b"k".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![0, 0, 0, 1],
                cells: vec![
                    (0, CellValue::live(b"v".to_vec(), ns)),
                    (1, CellValue::tombstone(ns - 2_000, 1_700_000_000)),
                ],
                deletion: DeletionTime::new(ns - 5_000, 1_700_000_000),
                primary_key_liveness: LivenessInfo::with_timestamp(ns),
            })],
            timestamp: ns,
        };
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        buf
    }

    /// Test 11: every timestamp of a legacy mutation decodes in micros.
    #[test]
    fn legacy_nanosecond_mutation_decodes_in_microseconds() {
        let micros = 1_791_437_153_001_234;
        let bytes = legacy_ns_mutation_bytes(micros);
        let check = |m: &Mutation, path: &str| {
            assert_eq!(m.timestamp, micros, "{path}: mutation stamp");
            let row = &m.rows[0];
            assert_eq!(
                row.primary_key_liveness.timestamp, micros,
                "{path}: liveness"
            );
            assert_eq!(
                row.deletion.marked_for_delete_at,
                micros - 5,
                "{path}: row deletion"
            );
            assert_eq!(
                row.deletion.local_deletion_time, 1_700_000_000,
                "{path}: ldt"
            );
            assert_eq!(row.cells[0].1.timestamp, micros, "{path}: cell");
            assert_eq!(
                row.cells[1].1.timestamp,
                micros - 2,
                "{path}: cell tombstone"
            );
            assert_eq!(row.cells[1].1.local_deletion_time, 1_700_000_000, "{path}");
        };
        check(
            &Mutation::deserialize_from(&bytes).unwrap(),
            "deserialize_from",
        );
        check(
            &Mutation::deserialize_from_rebinding_list_paths(
                &bytes,
                AccordTimestamp::synthetic(micros as u64 * 1_000),
            )
            .unwrap(),
            "deserialize_from_rebinding_list_paths",
        );
        let (m, count) = Mutation::deserialize_from_counting_legacy_ns(&bytes).unwrap();
        check(&m, "deserialize_from_counting_legacy_ns");
        assert_eq!(count, 5, "mutation, liveness, row deletion and two cells");
    }

    /// A microsecond mutation decodes byte-for-byte as before, sentinels too.
    #[test]
    fn legacy_ns_decoding_leaves_microsecond_mutations_alone() {
        let m = Mutation {
            layout: None,
            mutation_id: [4u8; 16],
            keyspace: "ks".into(),
            table: "t".into(),
            key: DecoratedKey::new(PartitionKey::new(b"k".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(0, CellValue::live(b"v".to_vec(), 1_791_437_153_001_234))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::NONE,
            })],
            timestamp: 1_791_437_153_001_234,
        };
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        let (d, count) = Mutation::deserialize_from_counting_legacy_ns(&buf).unwrap();
        assert_eq!(count, 0);
        let mut again = vec![0u8; d.serialized_size()];
        d.serialize_into(&mut again);
        assert_eq!(again, buf);
    }

    /// Helper to create a simple mutation for testing.
    fn simple_mutation() -> Mutation {
        Mutation {
            layout: None,
            mutation_id: [1u8; 16],
            keyspace: "test_ks".into(),
            table: "test_table".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk1".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![1, 2, 3],
                cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000),
            })],
            timestamp: 42_000,
        }
    }

    fn assert_mutations_equal(a: &Mutation, b: &Mutation) {
        assert_eq!(a.mutation_id, b.mutation_id);
        assert_eq!(a.keyspace, b.keyspace);
        assert_eq!(a.table, b.table);
        assert_eq!(a.key, b.key);
        assert_eq!(a.timestamp, b.timestamp);
        assert_eq!(a.rows.len(), b.rows.len());
        for (ra, rb) in a.rows.iter().zip(b.rows.iter()) {
            assert_eq!(ra.clustering, rb.clustering);
            assert_eq!(ra.deletion, rb.deletion);
            assert_eq!(ra.primary_key_liveness, rb.primary_key_liveness);
            assert_eq!(ra.cells.len(), rb.cells.len());
            for (ca, cb) in ra.cells.iter().zip(rb.cells.iter()) {
                assert_eq!(ca, cb);
            }
        }
    }

    #[test]
    fn borrowed_rows_serialize_like_an_owned_mutation() {
        let m = simple_mutation();
        let refs: Vec<&Row> = m.rows.iter().map(|r| &**r).collect();
        let borrowed = Mutation::serialize_borrowed_rows(
            m.mutation_id,
            &m.keyspace,
            &m.table,
            &m.key,
            m.timestamp,
            &refs,
        )
        .unwrap();
        let mut owned = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut owned);
        assert_eq!(borrowed, owned);
    }

    fn purge_policy(gc_before: i64, guard: i64) -> crate::compaction::purge::PurgePolicy {
        crate::compaction::purge::PurgePolicy {
            gc_before,
            max_purgeable_timestamp: guard,
            table_delete: DeletionTime::LIVE,
        }
    }

    fn serialize_purged(m: &Mutation, rows: &[Arc<Row>], guard: i64) -> Vec<u8> {
        let refs: Vec<&Row> = rows.iter().map(|r| &**r).collect();
        Mutation::serialize_purged_rows(
            m.mutation_id,
            &m.keyspace,
            &m.table,
            &m.key,
            m.timestamp,
            &refs,
            &purge_policy(1_000_000, guard),
        )
        .unwrap()
        .expect("a row survives the purge")
    }

    #[test]
    fn purged_rows_with_nothing_purgeable_serialize_like_borrowed_rows() {
        let m = simple_mutation();
        let refs: Vec<&Row> = m.rows.iter().map(|r| &**r).collect();
        let borrowed = Mutation::serialize_borrowed_rows(
            m.mutation_id,
            &m.keyspace,
            &m.table,
            &m.key,
            m.timestamp,
            &refs,
        )
        .unwrap();
        assert_eq!(serialize_purged(&m, &m.rows, i64::MAX), borrowed);
    }

    #[test]
    fn purged_rows_with_nothing_left_are_not_a_mutation() {
        let m = simple_mutation();
        let expired = Row {
            clustering: b"expired".to_vec(),
            cells: vec![(0, CellValue::expiring(b"x".to_vec(), 500, 60, 900_000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_ttl(500, 60, 900_000),
        };
        let body = Mutation::serialize_purged_rows(
            m.mutation_id,
            &m.keyspace,
            &m.table,
            &m.key,
            m.timestamp,
            &[&expired],
            &purge_policy(1_000_000, 1_000),
        )
        .unwrap();
        assert_eq!(body, None);
    }

    #[test]
    fn purged_rows_serialize_what_purge_partition_leaves() {
        let m = simple_mutation();
        let old_ldt = 900_000;
        let expired = Row {
            clustering: b"expired".to_vec(),
            cells: vec![(0, CellValue::expiring(b"x".to_vec(), 500, 60, old_ldt))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_ttl(500, 60, old_ldt),
        };
        let guarded = Row {
            clustering: b"guarded".to_vec(),
            cells: vec![(0, CellValue::tombstone(5_000, old_ldt))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        };
        let mixed = Row {
            clustering: b"mixed".to_vec(),
            cells: vec![
                (0, CellValue::live(b"v".to_vec(), 900)),
                (1, CellValue::tombstone(800, old_ldt)),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(900),
        };
        let deletion_marker = Row {
            clustering: Vec::new(),
            cells: Vec::new(),
            deletion: DeletionTime {
                marked_for_delete_at: 100,
                local_deletion_time: old_ldt as u32,
            },
            primary_key_liveness: LivenessInfo::NONE,
        };
        let rows = vec![
            Arc::new(deletion_marker),
            Arc::new(expired),
            Arc::new(guarded.clone()),
            Arc::new(mixed.clone()),
        ];

        let mut purged_mixed = mixed;
        purged_mixed.cells.truncate(1);
        let expected_rows = [guarded, purged_mixed];
        let expected = Mutation::serialize_borrowed_rows(
            m.mutation_id,
            &m.keyspace,
            &m.table,
            &m.key,
            m.timestamp,
            &expected_rows.iter().collect::<Vec<_>>(),
        )
        .unwrap();
        assert_eq!(
            serialize_purged(&m, &rows, 1_000),
            expected,
            "the deletion marker and the expired row go; the tombstone above the guard stays"
        );
        let decoded = Mutation::deserialize_from(&expected).unwrap();
        assert_eq!(decoded.rows.len(), 2);
    }

    #[test]
    fn borrowed_rows_beyond_the_u16_count_are_refused() {
        let m = simple_mutation();
        let row: &Row = &m.rows[0];
        let refs: Vec<&Row> = std::iter::repeat_n(row, usize::from(u16::MAX) + 1).collect();
        let err = Mutation::serialize_borrowed_rows(
            m.mutation_id,
            &m.keyspace,
            &m.table,
            &m.key,
            m.timestamp,
            &refs,
        )
        .unwrap_err();
        assert_eq!(err, MutationError::TooManyRows { rows: 65_536 });
    }

    #[test]
    fn round_trip_simple() {
        let m = simple_mutation();
        let size = m.serialized_size();
        let mut buf = vec![0u8; size];
        m.serialize_into(&mut buf);
        let m2 = Mutation::deserialize_from(&buf).unwrap();
        assert_mutations_equal(&m, &m2);
    }

    #[test]
    fn round_trip_tombstone() {
        let m = Mutation {
            layout: None,
            mutation_id: [2u8; 16],
            keyspace: "ks".into(),
            table: "tbl".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![10],
                cells: vec![(0, CellValue::tombstone(5000, 1_700_000_000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(5000),
            })],
            timestamp: 5000,
        };

        let size = m.serialized_size();
        let mut buf = vec![0u8; size];
        m.serialize_into(&mut buf);

        // Verify the tombstone encodes value_len = -1
        let m2 = Mutation::deserialize_from(&buf).unwrap();
        assert!(m2.rows[0].cells[0].1.is_tombstone());
        assert!(m2.rows[0].cells[0].1.value.is_none());
        assert_mutations_equal(&m, &m2);
    }

    #[test]
    fn round_trip_expiring() {
        let m = Mutation {
            layout: None,
            mutation_id: [3u8; 16],
            keyspace: "ks".into(),
            table: "tbl".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(
                    3,
                    CellValue::expiring(b"temp".to_vec(), 2000, 3600, 1_700_003_600),
                )],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(2000),
            })],
            timestamp: 2000,
        };

        let size = m.serialized_size();
        let mut buf = vec![0u8; size];
        m.serialize_into(&mut buf);
        let m2 = Mutation::deserialize_from(&buf).unwrap();
        assert_mutations_equal(&m, &m2);

        let cell = &m2.rows[0].cells[0].1;
        assert!(cell.is_expiring());
        assert_eq!(cell.ttl, 3600);
        assert_eq!(cell.local_deletion_time, 1_700_003_600);
    }

    #[test]
    fn round_trip_empty_rows() {
        let m = Mutation {
            layout: None,
            mutation_id: [4u8; 16],
            keyspace: "ks".into(),
            table: "tbl".into(),
            key: DecoratedKey::new(PartitionKey::new(b"key".to_vec())),
            rows: smallvec::smallvec![],
            timestamp: 100,
        };

        let size = m.serialized_size();
        let mut buf = vec![0u8; size];
        m.serialize_into(&mut buf);
        let m2 = Mutation::deserialize_from(&buf).unwrap();
        assert_mutations_equal(&m, &m2);
        assert!(m2.rows.is_empty());
    }

    #[test]
    fn round_trip_multiple_rows() {
        let m = Mutation {
            layout: None,
            mutation_id: [5u8; 16],
            keyspace: "ks".into(),
            table: "tbl".into(),
            key: DecoratedKey::new(PartitionKey::new(b"multi".to_vec())),
            rows: smallvec::smallvec![
                Arc::new(Row {
                    clustering: vec![0, 0, 1],
                    cells: vec![
                        (0, CellValue::live(b"a".to_vec(), 100)),
                        (1, CellValue::live(b"b".to_vec(), 100)),
                    ],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(100),
                }),
                Arc::new(Row {
                    clustering: vec![0, 0, 2],
                    cells: vec![(0, CellValue::tombstone(200, 1_700_000_000))],
                    deletion: DeletionTime::new(200, 1_700_000_000),
                    primary_key_liveness: LivenessInfo::with_timestamp(200),
                }),
                Arc::new(Row {
                    clustering: vec![0, 0, 3],
                    cells: vec![],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::NONE,
                }),
            ],
            timestamp: 200,
        };

        let size = m.serialized_size();
        let mut buf = vec![0u8; size];
        m.serialize_into(&mut buf);
        let m2 = Mutation::deserialize_from(&buf).unwrap();
        assert_mutations_equal(&m, &m2);
        assert_eq!(m2.rows.len(), 3);
    }

    #[test]
    fn serialized_size_matches_actual() {
        let m = simple_mutation();
        let size = m.serialized_size();
        let mut buf = vec![0u8; size];
        m.serialize_into(&mut buf);

        // Verify exact size: serialize_into uses exactly `size` bytes.
        // If serialize_into wrote fewer bytes, the trailing bytes would be zeros.
        // If it needs more, it panics. We also verify by deserializing from
        // exactly that slice — the cursor should consume all bytes.
        let m2 = Mutation::deserialize_from(&buf).unwrap();
        assert_eq!(m2.serialized_size(), size);
    }

    #[test]
    fn deserialize_truncated_fails() {
        let m = simple_mutation();
        let size = m.serialized_size();
        let mut buf = vec![0u8; size];
        m.serialize_into(&mut buf);

        // Truncate at various points — all should fail
        for truncate_at in [0, 1, 2, 5, 10, size / 2, size - 1] {
            let result = Mutation::deserialize_from(&buf[..truncate_at]);
            assert!(
                result.is_err(),
                "expected error for truncation at {truncate_at}, got Ok"
            );
        }
    }

    /// A complex-column cell (with a path) round-trips through the commit-log /
    /// Accord-wire encoding — value AND path preserved — for both live and
    /// tombstone cells.
    #[test]
    fn complex_cell_path_round_trips() {
        let mut m = simple_mutation();
        Arc::make_mut(&mut m.rows[0]).cells = vec![
            (
                3,
                CellValue::live(b"elem".to_vec(), 1000).with_path(b"timeuuid-path".to_vec()),
            ),
            (
                3,
                CellValue::tombstone(1001, 1_700_000_000).with_path(b"removed-elem".to_vec()),
            ),
        ];
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        let back = Mutation::deserialize_from(&buf).unwrap();
        assert_eq!(
            back.rows[0].cells, m.rows[0].cells,
            "value + path round-trip"
        );
        assert_eq!(
            back.rows[0].cells[0].1.path.as_deref(),
            Some(b"timeuuid-path".as_slice())
        );
    }

    /// Backward-compat: a simple cell (path == None) serializes with no extra bytes
    /// and never sets the path flag — byte-for-byte identical to the pre-path
    /// format, so old commit-log segments and simple cells are unaffected. The path
    /// encoding adds exactly `u16 len + bytes`.
    #[test]
    fn simple_cell_bytes_unchanged_complex_adds_exactly_the_path() {
        let simple = CellValue::live(b"v".to_vec(), 100);
        let complex = simple.clone().with_path(b"pathXYZ".to_vec());
        assert_eq!(cell_size(&simple), 22 + 1, "simple cell has no path bytes");
        assert_eq!(
            cell_size(&complex),
            cell_size(&simple) + 2 + 7,
            "path adds only its u16 length + bytes"
        );

        // A path==None cell decodes back to path==None (no flag consumed).
        let m = simple_mutation();
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        let back = Mutation::deserialize_from(&buf).unwrap();
        assert!(back.rows[0].cells.iter().all(|(_, c)| c.path.is_none()));
    }

    // -----------------------------------------------------------------------
    // Accord list-path rebind flag (0x4000) — t_68f226b5.
    // -----------------------------------------------------------------------

    use ferrosa_common::accord::Timestamp as AccordTimestamp;

    const REBIND_FLAG: u16 = 0x4000;

    fn accord_ts(time: u64, seq: u32, node: u64) -> AccordTimestamp {
        AccordTimestamp {
            epoch: 0,
            time,
            seq,
            node,
        }
    }

    /// Serialize a one-row mutation from raw `(tagged_col_idx, cell)` tuples so a
    /// test can pre-set the 0x4000 rebind flag exactly as the coordinator would.
    fn mutation_with_cells(cells: Vec<(u16, CellValue)>) -> Vec<u8> {
        let m = Mutation {
            layout: None,
            mutation_id: [7u8; 16],
            keyspace: "ks".into(),
            table: "t".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![],
                cells,
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000),
            })],
            timestamp: 1000,
        };
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        buf
    }

    /// The DEFAULT decode strips the rebind flag into a clean column index and
    /// leaves the (coordinator-clock) path untouched — so any non-apply consumer
    /// (commit-log replay, read-vote) is unaffected and the flag never reaches the
    /// SSTable via a polluted column index.
    #[test]
    fn default_deserialize_strips_rebind_flag_keeps_path() {
        let coord_path = ferrosa_common::accord_list_cell_path(&accord_ts(999, 0, 0), 5);
        let buf = mutation_with_cells(vec![(
            3 | REBIND_FLAG,
            CellValue::live(b"elem".to_vec(), 1000).with_path(coord_path.clone()),
        )]);
        let back = Mutation::deserialize_from(&buf).unwrap();
        let (idx, cell) = &back.rows[0].cells[0];
        assert_eq!(*idx, 3, "rebind flag stripped from the stored column index");
        assert_eq!(
            cell.path.as_deref(),
            Some(coord_path.as_slice()),
            "default decode leaves the path unchanged"
        );
    }

    /// The apply decode rebinds a flagged `list` cell's path to the Accord
    /// execution timestamp, preserving the element_seq baked into the original
    /// path; a NON-flagged sibling cell (a `set` element) is left untouched.
    #[test]
    fn rebinding_deserialize_rewrites_only_flagged_list_path() {
        let element_seq = 3u16;
        // Coordinator-clock list path (wrong time, but carries element_seq).
        let coord_path = ferrosa_common::accord_list_cell_path(&accord_ts(999, 0, 0), element_seq);
        // A set element path — arbitrary 16 bytes, NOT flagged; must survive.
        let set_path = vec![0xABu8; 16];
        let buf = mutation_with_cells(vec![
            (
                2 | REBIND_FLAG,
                CellValue::live(b"L".to_vec(), 1000).with_path(coord_path),
            ),
            (
                5,
                CellValue::live(Vec::new(), 1000).with_path(set_path.clone()),
            ),
        ]);

        let t = accord_ts(4242, 7, 9);
        let back = Mutation::deserialize_from_rebinding_list_paths(&buf, t).unwrap();
        let cells = &back.rows[0].cells;

        let (list_idx, list_cell) = cells.iter().find(|(i, _)| *i == 2).unwrap();
        assert_eq!(*list_idx, 2, "clean column index stored");
        assert_eq!(
            list_cell.path.as_deref(),
            Some(ferrosa_common::accord_list_cell_path(&t, element_seq).as_slice()),
            "flagged list path rebound to the Accord execution ts, element_seq preserved"
        );

        let (_, set_cell) = cells.iter().find(|(i, _)| *i == 5).unwrap();
        assert_eq!(
            set_cell.path.as_deref(),
            Some(set_path.as_slice()),
            "a non-flagged set element path must NOT be rebound"
        );
    }

    /// Two flagged appends within one write keep their within-append order
    /// (element_seq 0 before 1) and both take the Accord `t.time` as primary
    /// order after rebind.
    #[test]
    fn rebinding_preserves_within_append_element_order() {
        let buf = mutation_with_cells(vec![
            (
                2 | REBIND_FLAG,
                CellValue::live(b"a".to_vec(), 1000).with_path(
                    ferrosa_common::accord_list_cell_path(&accord_ts(999, 0, 0), 0),
                ),
            ),
            (
                2 | REBIND_FLAG,
                CellValue::live(b"b".to_vec(), 1000).with_path(
                    ferrosa_common::accord_list_cell_path(&accord_ts(999, 0, 0), 1),
                ),
            ),
        ]);
        let t = accord_ts(5000, 1, 2);
        let back = Mutation::deserialize_from_rebinding_list_paths(&buf, t).unwrap();
        let seqs: Vec<u16> = back.rows[0]
            .cells
            .iter()
            .map(|(_, c)| {
                ferrosa_common::list_path_element_seq(c.path.as_deref().unwrap()).unwrap()
            })
            .collect();
        assert_eq!(seqs, vec![0, 1], "element order preserved across rebind");
        for (_, c) in &back.rows[0].cells {
            let p = c.path.as_deref().unwrap();
            assert_eq!(
                p,
                ferrosa_common::accord_list_cell_path(
                    &t,
                    ferrosa_common::list_path_element_seq(p).unwrap()
                )
                .as_slice(),
                "every rebound path carries the Accord t"
            );
        }
    }

    /// A flagged cell whose path is not a 16-byte v1 TimeUUID is corrupt — fail
    /// loud rather than silently mis-rebind (never fake success).
    #[test]
    fn rebinding_flagged_cell_without_16_byte_path_fails_loud() {
        let buf = mutation_with_cells(vec![(
            2 | REBIND_FLAG,
            CellValue::live(b"x".to_vec(), 1000).with_path(vec![0u8; 8]),
        )]);
        let err = Mutation::deserialize_from_rebinding_list_paths(&buf, accord_ts(1, 0, 0))
            .expect_err("a flagged cell with a non-16-byte path must fail loud");
        assert!(matches!(
            err,
            MutationError::InvalidRebindListPath { len: 8 }
        ));
    }

    // -----------------------------------------------------------------------
    // Wire-format golden test (T1 P0).
    //
    // `Mutation` is persisted to the commit log and replicated to peers, so its
    // encoding is a compatibility surface: a segment written by an older build
    // must still replay. Every later refactor of this type has to leave the
    // bytes identical, and the only way to know is to pin them. The digests
    // below were captured from the encoder BEFORE any refactor started and must
    // NEVER be regenerated to turn a red test green — a mismatch means the wire
    // format moved, which silently breaks replay of existing segments.
    // -----------------------------------------------------------------------

    /// Timestamp of the golden fixtures: microseconds, well below
    /// `LEGACY_NS_THRESHOLD`, so decoding does not normalise it.
    const GOLDEN_TS: i64 = 1_700_000_000_123_456;

    /// The golden fixture: two rows carrying a text cell, an `Int32` cell, an
    /// expiring cell and a tombstone, plus a non-zero timestamp. Everything but
    /// `mutation_id` is fixed, so the two fixtures below differ only in the id.
    fn golden_mutation(mutation_id: [u8; 16]) -> Mutation {
        Mutation {
            layout: None,
            mutation_id,
            keyspace: "golden_ks".into(),
            table: "wire_format".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk-golden".to_vec())),
            rows: smallvec::smallvec![
                Arc::new(Row {
                    clustering: vec![0, 0, 0, 1],
                    cells: vec![
                        (0, CellValue::live(b"hello, wire".to_vec(), GOLDEN_TS)),
                        (1, CellValue::live(42i32.to_be_bytes().to_vec(), GOLDEN_TS)),
                        (2, CellValue::tombstone(GOLDEN_TS - 1_000, 1_700_000_000)),
                    ],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(GOLDEN_TS),
                }),
                Arc::new(Row {
                    clustering: vec![],
                    cells: vec![
                        (0, CellValue::live(b"second row".to_vec(), GOLDEN_TS - 1)),
                        (
                            3,
                            CellValue::expiring(
                                b"ttl".to_vec(),
                                GOLDEN_TS - 2,
                                3_600,
                                1_700_003_600,
                            ),
                        ),
                    ],
                    deletion: DeletionTime::new(GOLDEN_TS - 500, 1_700_000_001),
                    primary_key_liveness: LivenessInfo::with_timestamp(GOLDEN_TS - 1),
                }),
            ],
            timestamp: GOLDEN_TS,
        }
    }

    fn encode(m: &Mutation) -> Vec<u8> {
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        assert_eq!(buf.len(), m.serialized_size(), "size computation");
        buf
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        use sha2::{Digest, Sha256};
        hex::encode(Sha256::digest(bytes))
    }

    /// T1 P1 decision: one id per mutation, never one id per statement or batch.
    ///
    /// Replay dedup keys on the id alone and spans every table in a pass (see
    /// `replay_dedup_tests`), so a shared id would apply the batch's first
    /// mutation and drop the rest. Minting must therefore stay per mutation.
    #[test]
    fn every_mutation_mints_its_own_non_zero_id() {
        let mut ids = std::collections::HashSet::new();
        for _ in 0..16 {
            let m = Mutation::new(
                "ks".to_string(),
                "t".to_string(),
                DecoratedKey::new(PartitionKey::new(b"pk".to_vec())),
                vec![],
                GOLDEN_TS,
            );
            assert_ne!(
                m.mutation_id, [0u8; 16],
                "a fresh id must never be the legacy zero sentinel"
            );
            assert!(
                ids.insert(m.mutation_id),
                "id {:?} was minted twice; ids must be unique per mutation",
                m.mutation_id
            );
        }
    }

    /// The v2 on-disk encoding of a fresh mutation, byte for byte.
    ///
    /// Wire layout this pins (see the module docs): `mutation_id:[u8;16] |
    /// keyspace_len:u16 | keyspace | table_len:u16 | table | key_len:u16 |
    /// key_bytes | token:i64 | timestamp:i64 | row_count:u16 | rows...`.
    #[test]
    fn wire_format_golden_fresh_mutation() {
        let id: [u8; 16] = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD,
            0xEE, 0xFF,
        ];
        let m = golden_mutation(id);
        let buf = encode(&m);

        assert_eq!(
            sha256_hex(&buf),
            "598ec9756f42befb79892cddb658e6d9c6698ed194d4fe8fdad5e8330d7ea289",
            "commit-log encoding of a fresh mutation changed — this breaks replay of segments \
             written by an earlier build. Do not regenerate this digest; restore the encoding."
        );

        // The id is the first field: exactly 16 bytes, in place, not widened or
        // moved. Anything else silently changes replay dedup.
        assert_eq!(&buf[..16], &id, "mutation_id must lead the encoding");

        let back = Mutation::deserialize_from(&buf).expect("golden bytes must decode");
        assert_mutations_equal(&m, &back);
        assert_eq!(back.mutation_id, id, "id survives the round trip");
        assert!(!back.has_legacy_id());
    }

    /// The same encoding for a mutation carrying the legacy zero id, the
    /// sentinel that makes replay re-apply rather than deduplicate.
    #[test]
    fn wire_format_golden_legacy_zero_id_mutation() {
        let zero = [0u8; 16];
        let m = golden_mutation(zero);
        let buf = encode(&m);

        assert_eq!(
            sha256_hex(&buf),
            "c56a455c462081dcb71053e1282023cc1427d77120ac84418b05badf23b9a095",
            "commit-log encoding of a zero-id (legacy) mutation changed — this breaks replay of \
             segments written by an earlier build. Do not regenerate this digest."
        );

        assert_eq!(&buf[..16], &zero, "a zero id is written as 16 zero bytes");
        let back = Mutation::deserialize_from(&buf).expect("golden bytes must decode");
        assert_mutations_equal(&m, &back);
        assert!(back.has_legacy_id(), "the zero-id sentinel must survive");

        // Structural pin: the fixtures are identical except for the id, so the
        // two encodings may differ in the leading 16 bytes and nowhere else.
        let fresh = encode(&golden_mutation([
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC, 0xDD,
            0xEE, 0xFF,
        ]));
        assert_eq!(
            fresh[16..],
            buf[16..],
            "the id must occupy bytes 0..16 and nowhere else"
        );
        assert_ne!(fresh[..16], buf[..16]);
    }

    fn one_row_mutation(
        table: &str,
        key: &[u8],
        ck: u8,
        cells: Vec<(u16, CellValue)>,
        ts: i64,
    ) -> Vec<u8> {
        let m = Mutation::new(
            "ks".to_string(),
            table.to_string(),
            DecoratedKey::new(PartitionKey::new(key.to_vec())),
            vec![Arc::new(Row {
                clustering: vec![0, 0, 0, ck],
                cells,
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(ts),
            })],
            ts,
        );
        encode(&m)
    }

    /// Two statements' mutations of one partition join into one: every row of
    /// both, in order, with the later timestamp; nothing else changes.
    #[test]
    fn concat_serialized_partition_keeps_both_rows_in_order() {
        let first = one_row_mutation(
            "t",
            b"k",
            1,
            vec![(0, CellValue::live(b"a".to_vec(), 10))],
            10,
        );
        let next = one_row_mutation(
            "t",
            b"k",
            2,
            vec![(0, CellValue::live(b"b".to_vec(), 12))],
            12,
        );

        let joined =
            Mutation::concat_serialized_partition(&[&first, &next]).expect("one partition");
        let m = Mutation::deserialize_from(&joined).expect("the join decodes");

        assert_eq!(
            m.mutation_id,
            first[..16],
            "the first mutation's id is kept"
        );
        assert_eq!((m.keyspace.as_str(), m.table.as_str()), ("ks", "t"));
        assert_eq!(m.key.key.as_bytes(), b"k");
        assert_eq!(m.timestamp, 12, "the later of the two timestamps");
        assert_eq!(m.rows.len(), 2);
        assert_eq!(m.rows[0].clustering, vec![0, 0, 0, 1]);
        assert_eq!(m.rows[0].cells[0].1.value.as_deref(), Some(b"a".as_slice()));
        assert_eq!(m.rows[1].clustering, vec![0, 0, 0, 2]);
        assert_eq!(m.rows[1].cells[0].1.value.as_deref(), Some(b"b".as_slice()));
        assert_eq!(m.rows[1].cells[0].1.timestamp, 12);
    }

    /// The rows are copied as bytes, so a list-append cell's transient rebind
    /// flag survives the join: the apply-path decode still rebinds its path.
    #[test]
    fn concat_serialized_partition_keeps_the_list_rebind_flag() {
        let mut cell = CellValue::live(b"x".to_vec(), 20);
        cell.path = Some(vec![0x11; 16]);
        let flagged = 3 | CELL_REBIND_LIST_PATH_FLAG;
        let first = one_row_mutation(
            "t",
            b"k",
            1,
            vec![(0, CellValue::live(b"a".to_vec(), 10))],
            10,
        );
        let next = one_row_mutation("t", b"k", 1, vec![(flagged, cell)], 20);

        let joined =
            Mutation::concat_serialized_partition(&[&first, &next]).expect("one partition");
        let t = AccordTimestamp::synthetic(5_000_000);
        let rebound = Mutation::deserialize_from_rebinding_list_paths(&joined, t).expect("decodes");
        let plain = Mutation::deserialize_from(&joined).expect("decodes");

        assert_eq!(
            rebound.rows[1].cells[0].0, 3,
            "the flag is stripped at decode"
        );
        assert_ne!(
            rebound.rows[1].cells[0].1.path, plain.rows[1].cells[0].1.path,
            "the flagged cell's path was rebound to the agreed time"
        );
        assert_eq!(plain.rows[1].cells[0].1.path, Some(vec![0x11; 16]));
    }

    /// Two different partitions are never joined: each differing header field
    /// is refused by name, and so are no parts at all.
    #[test]
    fn concat_serialized_partition_refuses_two_partitions() {
        let base = one_row_mutation("t", b"k", 1, vec![], 10);
        for (other, field) in [
            (one_row_mutation("u", b"k", 1, vec![], 10), "table"),
            (one_row_mutation("t", b"j", 1, vec![], 10), "partition key"),
        ] {
            assert_eq!(
                Mutation::concat_serialized_partition(&[&base, &other]),
                Err(MutationError::PartitionMismatch { field })
            );
        }
        assert!(matches!(
            Mutation::concat_serialized_partition(&[&base, &base[..10]]),
            Err(MutationError::Truncated { .. })
        ));
        assert_eq!(
            Mutation::concat_serialized_partition(&[]),
            Err(MutationError::NothingToJoin)
        );
    }

    fn layout_of(columns: &[&str]) -> ColumnLayout {
        let text = "org.apache.cassandra.db.marshal.UTF8Type";
        ColumnLayout::from_schema(&ferrosa_common::schema::TableSchema {
            keyspace: "ks".into(),
            table: "t".into(),
            key_type: text.into(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: columns
                .iter()
                .map(|name| ferrosa_common::schema::ColumnDefinition {
                    name: (*name).into(),
                    type_name: text.into(),
                })
                .collect(),
            extensions: Default::default(),
        })
        .unwrap()
    }

    /// Joined parts keep every row and the one layout they share.
    #[test]
    fn concat_serialized_partition_keeps_one_column_layout() {
        let layout = layout_of(&["a", "b"]);
        let part = |clustering, ts| {
            let cell = CellValue::live(b"v".to_vec(), ts);
            let part = one_row_mutation("t", b"k", clustering, vec![(1, cell)], ts);
            Mutation::append_layout(part, &layout)
        };
        let joined = Mutation::concat_serialized_partition(&[&part(1, 10), &part(2, 20)])
            .expect("one partition");
        let (mutation, joined_layout) =
            Mutation::deserialize_with_layout(&joined, None).expect("decodes");
        assert_eq!(mutation.rows.len(), 2);
        assert_eq!(mutation.rows[1].cells[0].0, 1);
        assert_eq!(joined_layout, Some(layout));
    }

    /// One mutation has one layout, so rows numbered differently never share
    /// one; a part that does not say is not assumed to agree.
    #[test]
    fn concat_serialized_partition_refuses_two_column_layouts() {
        let part = one_row_mutation("t", b"k", 1, vec![], 10);
        let before = Mutation::append_layout(part.clone(), &layout_of(&["a", "b"]));
        let after = Mutation::append_layout(part.clone(), &layout_of(&["a", "aa", "b"]));
        for other in [&after, &part] {
            assert_eq!(
                Mutation::concat_serialized_partition(&[&before, other]),
                Err(MutationError::PartitionMismatch {
                    field: "column layout"
                })
            );
        }
    }

    /// A column added between two others moves only the cells after it, so a
    /// row without such a cell is shared with the mutation and not copied.
    #[test]
    fn only_rows_with_a_moved_cell_are_copied_for_another_column_order() {
        let row = |ck: u8, ordinal: u16| {
            Arc::new(Row {
                clustering: vec![ck],
                cells: vec![(ordinal, CellValue::live(b"v".to_vec(), 10))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(10),
            })
        };
        let mutation = Mutation::new(
            "ks".to_string(),
            "t".to_string(),
            DecoratedKey::new(PartitionKey::new(b"k".to_vec())),
            vec![row(1, 0), row(2, 1)],
            10,
        )
        .planned_under(&Arc::new(layout_of(&["a", "c"])));

        let rows = mutation
            .rows_numbered_by(
                &Arc::new(layout_of(&["a", "b", "c"])),
                crate::column_layout::UnknownColumn::Refuse,
            )
            .unwrap();

        let ordinals: Vec<u16> = rows.iter().map(|row| row.cells[0].0).collect();
        assert_eq!(ordinals, [0, 2], "`c` is the third column now");
        assert_eq!(mutation.rows[1].cells[0].0, 1, "the mutation is unchanged");
        assert!(!Arc::ptr_eq(&rows[1], &mutation.rows[1]));
        assert!(
            Arc::ptr_eq(&rows[0], &mutation.rows[0]),
            "a row whose cells stay where they are was copied"
        );
    }

    #[test]
    fn bytes_after_the_rows_that_are_no_layout_are_an_error() {
        let mut part = one_row_mutation("t", b"k", 1, vec![], 10);
        part.extend_from_slice(b"not a layout");
        assert!(matches!(
            Mutation::deserialize_with_layout(&part, None),
            Err(MutationError::Layout(_))
        ));
    }
}

#[cfg(test)]
mod prop_tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use ferrosa_common::test_generators::{arb_cell_value, arb_decorated_key};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use proptest::prelude::*;

    fn arb_row() -> impl Strategy<Value = Row> {
        (
            prop::collection::vec(any::<u8>(), 0..32),
            prop::collection::vec((0u16..64, arb_cell_value()), 0..16),
            prop_oneof![
                Just(DeletionTime::LIVE),
                (1i64..1_000_000, 1u32..100_000).prop_map(|(ts, ldt)| DeletionTime::new(ts, ldt)),
            ],
            1i64..1_000_000,
        )
            .prop_map(|(clustering, mut cells, deletion, ts)| {
                cells.sort_by_key(|(idx, _)| *idx);
                cells.dedup_by_key(|(idx, _)| *idx);
                Row {
                    clustering,
                    cells,
                    deletion,
                    primary_key_liveness: LivenessInfo::with_timestamp(ts),
                }
            })
    }

    fn arb_mutation() -> impl Strategy<Value = Mutation> {
        (
            "[a-z]{1,8}",
            "[a-z]{1,8}",
            arb_decorated_key(),
            prop::collection::vec(arb_row(), 0..8),
            1i64..1_000_000,
            prop::collection::vec(any::<u8>(), 16..=16),
        )
            .prop_map(|(keyspace, table, key, rows, timestamp, id_vec)| {
                let mut mutation_id = [0u8; 16];
                mutation_id.copy_from_slice(&id_vec);
                // Ensure non-zero id to avoid the legacy-sentinel path in tests.
                if mutation_id == [0u8; 16] {
                    mutation_id[0] = 1;
                }
                Mutation {
                    layout: None,
                    mutation_id,
                    keyspace: keyspace.into(),
                    table: table.into(),
                    key,
                    rows: rows.into_iter().map(Arc::new).collect(),
                    timestamp,
                }
            })
    }

    /// A cell that MAY carry a complex-column path. Scoped to this module's
    /// commit-log round-trip — the shared `arb_cell_value` stays path-free because
    /// SSTable round-trip proptests don't yet support complex cells.
    fn arb_cell_value_maybe_path() -> impl Strategy<Value = CellValue> {
        (
            arb_cell_value(),
            prop::option::of(prop::collection::vec(any::<u8>(), 1..24)),
        )
            .prop_map(|(cell, path)| match path {
                Some(p) => cell.with_path(p),
                None => cell,
            })
    }

    /// Like `arb_row` but with per-element cells: cells are de-duplicated and sorted
    /// by `(col_idx, path)` — the same key the memtable merges on — so a column can
    /// carry many element cells with distinct paths.
    fn arb_row_with_paths() -> impl Strategy<Value = Row> {
        (
            prop::collection::vec(any::<u8>(), 0..32),
            prop::collection::vec((0u16..64, arb_cell_value_maybe_path()), 0..16),
            prop_oneof![
                Just(DeletionTime::LIVE),
                (1i64..1_000_000, 1u32..100_000).prop_map(|(ts, ldt)| DeletionTime::new(ts, ldt)),
            ],
            1i64..1_000_000,
        )
            .prop_map(|(clustering, mut cells, deletion, ts)| {
                cells.sort_by(|(a_idx, a), (b_idx, b)| (*a_idx, &a.path).cmp(&(*b_idx, &b.path)));
                cells.dedup_by(|(a_idx, a), (b_idx, b)| a_idx == b_idx && a.path == b.path);
                Row {
                    clustering,
                    cells,
                    deletion,
                    primary_key_liveness: LivenessInfo::with_timestamp(ts),
                }
            })
    }

    fn arb_mutation_with_paths() -> impl Strategy<Value = Mutation> {
        (
            "[a-z]{1,8}",
            "[a-z]{1,8}",
            arb_decorated_key(),
            prop::collection::vec(arb_row_with_paths(), 0..8),
            1i64..1_000_000,
            prop::collection::vec(any::<u8>(), 16..=16),
        )
            .prop_map(|(keyspace, table, key, rows, timestamp, id_vec)| {
                let mut mutation_id = [0u8; 16];
                mutation_id.copy_from_slice(&id_vec);
                if mutation_id == [0u8; 16] {
                    mutation_id[0] = 1;
                }
                Mutation {
                    layout: None,
                    mutation_id,
                    keyspace: keyspace.into(),
                    table: table.into(),
                    key,
                    rows: rows.into_iter().map(Arc::new).collect(),
                    timestamp,
                }
            })
    }

    fn assert_round_trips(mutation: &Mutation) {
        let size = mutation.serialized_size();
        let mut buf = vec![0u8; size];
        mutation.serialize_into(&mut buf);
        let deserialized = Mutation::deserialize_from(&buf).unwrap();
        assert_eq!(mutation.mutation_id, deserialized.mutation_id);
        assert_eq!(mutation.keyspace, deserialized.keyspace);
        assert_eq!(mutation.table, deserialized.table);
        assert_eq!(mutation.key, deserialized.key);
        assert_eq!(mutation.rows.len(), deserialized.rows.len());
        assert_eq!(mutation.timestamp, deserialized.timestamp);
        for (orig, deser) in mutation.rows.iter().zip(deserialized.rows.iter()) {
            assert_eq!(orig.clustering, deser.clustering);
            assert_eq!(orig.deletion, deser.deletion);
            assert_eq!(orig.primary_key_liveness, deser.primary_key_liveness);
            // Full cell equality includes the path.
            assert_eq!(orig.cells, deser.cells);
        }
    }

    proptest! {
        #[test]
        fn serialization_round_trip(mutation in arb_mutation()) {
            assert_round_trips(&mutation);
        }

        /// Same round-trip, now with per-element complex-column cells (paths).
        #[test]
        fn serialization_round_trip_with_paths(mutation in arb_mutation_with_paths()) {
            assert_round_trips(&mutation);
        }
    }
}

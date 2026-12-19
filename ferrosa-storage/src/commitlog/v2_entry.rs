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

//! Module: Map the engine's [`Mutation`] onto the v2 commit-log entry and back.
//! Correctness: A mutation encodes only if its token is the Murmur3 token of its key and it is
//! not a non-idempotent write without an id; decoding recomputes the token from the key.
//! Last revised: 2026-12-12
//! Last changed: First version (commit log on fnf framing, step P1).
//!
//! The codec ([`super::v2_codec`]) knows nothing of the engine's types; this
//! module is the seam. It reads rows in place through [`RowSource`], so the
//! write path copies no row into a codec type.
//!
//! What a v2 entry does not store, and how it comes back:
//! * the token: replay recomputes it with the partitioner the segment
//!   descriptor names (FMEA CF-2), so the encoder refuses a mutation whose
//!   token is not the Murmur3 token of its key;
//! * keyspace and table: an index into the section trailer (decision D6);
//! * a structured mutation id's 60-bit prefix: an index into the section's prefix records and
//!   a counter delta (decision D8). Other ids are stored whole.
//!
//! Non-idempotent mutations. The storage cell has no counter kind today, so the
//! only non-idempotent write that can reach the log is an Accord list append
//! still carrying its rebind flag ([`CELL_REBIND_LIST_PATH_FLAG`]). Such a
//! mutation is marked non-idempotent, and the encoder refuses it without a
//! non-zero `mutation_id` (decision D2).

use std::sync::Arc;

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, Token};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

use super::mutation::{Mutation, CELL_REBIND_LIST_PATH_FLAG};
use super::v2_codec::{
    entry_size, stage_entry, CellView, CodecError, Entry, EntryCell, EntryCrc, EntryHead,
    EntryKind, EntrySize, IdDict, RowSource, Section, Staged,
};

/// The keyspace a bounded local transaction's envelope is logged under.
const TRANSACTION_KEYSPACE: &str = "\0ferrosa.transaction.v1";

/// The column index bits that are a real index; the rest are legacy flags.
const COLUMN_MASK: u16 = !CELL_REBIND_LIST_PATH_FLAG;

fn cell_view(column_index: u16, cell: &CellValue) -> CellView<'_> {
    CellView {
        column: column_index & COLUMN_MASK,
        rebind_list_path: column_index & CELL_REBIND_LIST_PATH_FLAG != 0,
        timestamp: cell.timestamp,
        ttl: cell.ttl,
        local_deletion_time: cell.local_deletion_time,
        value: cell.value.as_deref(),
        path: cell.path.as_deref(),
    }
}

impl RowSource for Row {
    fn clustering(&self) -> &[u8] {
        &self.clustering
    }
    fn deletion(&self) -> (i64, u32) {
        (
            self.deletion.marked_for_delete_at,
            self.deletion.local_deletion_time,
        )
    }
    fn liveness(&self) -> (i64, i32, i32) {
        let l = &self.primary_key_liveness;
        (l.timestamp, l.ttl, l.local_deletion_time)
    }
    fn cell_count(&self) -> usize {
        self.cells.len()
    }
    fn cells(&self) -> impl Iterator<Item = CellView<'_>> {
        self.cells
            .iter()
            .map(|(column, cell)| cell_view(*column, cell))
    }
}

impl RowSource for Arc<Row> {
    fn clustering(&self) -> &[u8] {
        Row::clustering(self)
    }
    fn deletion(&self) -> (i64, u32) {
        RowSource::deletion(&**self)
    }
    fn liveness(&self) -> (i64, i32, i32) {
        RowSource::liveness(&**self)
    }
    fn cell_count(&self) -> usize {
        RowSource::cell_count(&**self)
    }
    fn cells(&self) -> impl Iterator<Item = CellView<'_>> {
        RowSource::cells(&**self)
    }
}

/// Why a mutation cannot be written as a v2 entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum V2EncodeError {
    /// The codec refused the entry.
    Codec(CodecError),
    /// The key's token is not its Murmur3 token, so replay, which recomputes
    /// the token, would place the rows elsewhere (FMEA CF-2).
    ForeignToken(Box<TokenMismatch>),
}

/// The two tokens of a [`V2EncodeError::ForeignToken`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenMismatch {
    /// The token the mutation carries.
    pub carried: i64,
    /// The Murmur3 token of its key.
    pub murmur3: i64,
}

impl std::fmt::Display for V2EncodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Codec(e) => e.fmt(f),
            Self::ForeignToken(t) => write!(
                f,
                "commit-log v2 does not store tokens and replay recomputes Murmur3; this \
                 mutation carries token {}, not its key's Murmur3 token {}",
                t.carried, t.murmur3
            ),
        }
    }
}

impl std::error::Error for V2EncodeError {}

impl From<V2EncodeError> for ferrosa_common::Error {
    fn from(e: V2EncodeError) -> Self {
        ferrosa_common::Error::InvalidData(e.to_string())
    }
}

/// A row-shaped view of the fields shared by every write path.
pub(crate) struct MutationParts<'a, R> {
    pub(crate) mutation_id: [u8; 16],
    pub(crate) keyspace: &'a str,
    pub(crate) key: &'a DecoratedKey,
    pub(crate) rows: &'a [R],
    pub(crate) timestamp: i64,
}

impl<'a> MutationParts<'a, Arc<Row>> {
    pub(crate) fn of(m: &'a Mutation) -> Self {
        Self {
            mutation_id: m.mutation_id,
            keyspace: &m.keyspace,
            key: &m.key,
            rows: &m.rows,
            timestamp: m.timestamp,
        }
    }
}

impl<R: RowSource> MutationParts<'_, R> {
    /// The entry head: `at` is where the segment's registry places the entry.
    pub(crate) fn head(&self, at: EntryAt) -> EntryHead<'_> {
        EntryHead {
            kind: if self.keyspace == TRANSACTION_KEYSPACE {
                EntryKind::TransactionRecord
            } else {
                EntryKind::Mutation
            },
            mutation_id: self.mutation_id,
            id_dict: at.id_dict,
            table: at.table,
            key: self.key.key.as_bytes(),
            timestamp: self.timestamp,
        }
    }

    /// The v2 entry size, or why the mutation cannot be logged in v2.
    pub(crate) fn size(&self, at: EntryAt, base_ts: i64) -> Result<EntrySize, V2EncodeError> {
        self.check_token()?;
        entry_size(&self.head(at), base_ts, self.rows).map_err(V2EncodeError::Codec)
    }

    /// FMEA CF-2: replay recomputes the Murmur3 token, so a key carrying any
    /// other token is refused before anything is allocated.
    fn check_token(&self) -> Result<(), V2EncodeError> {
        let murmur3 = Token::from_key(self.key.key.as_bytes());
        if murmur3 != self.key.token {
            return Err(V2EncodeError::ForeignToken(Box::new(TokenMismatch {
                carried: self.key.token.0,
                murmur3: murmur3.0,
            })));
        }
        Ok(())
    }

    /// [`Self::size`] and [`Self::encode`] in one pass, into `stage`; see
    /// [`stage_entry`].
    pub(crate) fn stage(
        &self,
        stage: &mut Vec<u8>,
        at: EntryAt,
        base_ts: i64,
    ) -> Result<Staged, V2EncodeError> {
        self.check_token()?;
        stage_entry(stage, &self.head(at), base_ts, self.rows).map_err(V2EncodeError::Codec)
    }

    /// Encodes into `out`, exactly `size.total` bytes from [`Self::size`].
    pub(crate) fn encode(
        &self,
        out: &mut [u8],
        size: EntrySize,
        at: EntryAt,
        base_ts: i64,
    ) -> EntryCrc {
        super::v2_codec::encode_entry(out, size, &self.head(at), base_ts, self.rows)
    }
}

/// Where a segment's registry places an entry: its table's index and, for an id whose prefix
/// the segment lists, the id's dictionary form (decision D8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryAt {
    /// The table's index in the section trailer.
    pub table: u32,
    /// `None`: the id is stored whole.
    pub id_dict: Option<IdDict>,
}

impl EntryAt {
    /// Table `table`, id stored whole.
    pub fn inline(table: u32) -> Self {
        Self {
            table,
            id_dict: None,
        }
    }
}

/// Sizes a whole mutation as a v2 entry, refusing it before anything is
/// allocated if it cannot be logged. Public for benchmarks.
pub fn encoded_size(m: &Mutation, at: EntryAt, base_ts: i64) -> Result<EntrySize, V2EncodeError> {
    MutationParts::of(m).size(at, base_ts)
}

/// Encodes a whole mutation into `out`, which must be exactly the length
/// [`encoded_size`] returned. Public for benchmarks.
pub fn encode_into(
    out: &mut [u8],
    size: EntrySize,
    m: &Mutation,
    at: EntryAt,
    base_ts: i64,
) -> EntryCrc {
    MutationParts::of(m).encode(out, size, at, base_ts)
}

/// Why a verified v2 entry does not map back onto a mutation.
fn invalid(why: String) -> ferrosa_common::Error {
    ferrosa_common::Error::InvalidFormat(format!("commit-log v2 entry: {why}"))
}

/// Rebuilds the mutation a verified entry of `section` holds. The token is
/// recomputed with Murmur3, the only partitioner, which replay has checked the
/// segment descriptor names.
pub fn entry_to_mutation(entry: Entry, section: &Section) -> ferrosa_common::Result<Mutation> {
    let names = section
        .table(entry.table)
        .ok_or_else(|| invalid(format!("table index {} not in the trailer", entry.table)))?;
    let keyspace = String::from_utf8(names.keyspace.clone())
        .map_err(|_| invalid("keyspace is not UTF-8".into()))?;
    let table =
        String::from_utf8(names.table.clone()).map_err(|_| invalid("table is not UTF-8".into()))?;
    let expect_txn = keyspace == TRANSACTION_KEYSPACE;
    if expect_txn != (entry.kind == EntryKind::TransactionRecord) {
        return Err(invalid(format!(
            "entry kind {:?} disagrees with keyspace {keyspace:?}",
            entry.kind
        )));
    }
    let rows = entry
        .rows
        .into_iter()
        .map(|r| Arc::new(row_of(r)))
        .collect();
    Ok(Mutation {
        layout: None,
        mutation_id: entry.mutation_id,
        keyspace: keyspace.into(),
        table: table.into(),
        key: DecoratedKey::new(PartitionKey::new(entry.key)),
        rows,
        timestamp: entry.timestamp,
    })
}

fn row_of(row: super::v2_codec::EntryRow) -> Row {
    let (lts, lttl, lldt) = row.liveness;
    Row {
        clustering: row.clustering,
        cells: row.cells.into_iter().map(cell_of).collect(),
        deletion: DeletionTime::new(row.deletion.0, row.deletion.1),
        primary_key_liveness: LivenessInfo {
            timestamp: lts,
            ttl: lttl,
            local_deletion_time: lldt,
        },
    }
}

/// The stored cell. The rebind flag is transient, as in the legacy decode:
/// the clean column index is stored and the flag dropped.
fn cell_of(cell: EntryCell) -> (u16, CellValue) {
    (
        cell.column,
        CellValue {
            value: cell.value.map(Into::into),
            timestamp: cell.timestamp,
            ttl: cell.ttl,
            local_deletion_time: cell.local_deletion_time,
            path: cell.path,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::super::entry_size_tests::{
        lab_keyvalue_mutation, LAB_TS, LEGACY_KEYVALUE_ENTRY_BYTES,
    };
    use super::super::v2_codec::{encode_section, scan, varint_len, Piece};
    use super::*;

    /// The section a single mutation round-trips through, as replay reads it.
    fn round_trip(m: &Mutation) -> Mutation {
        let size = encoded_size(m, EntryAt::inline(0), LAB_TS).expect("encodable");
        let mut bytes = vec![0u8; size.total];
        encode_into(&mut bytes, size, m, EntryAt::inline(0), LAB_TS);
        let (entry, used) = super::super::v2_codec::decode_entry(&bytes, LAB_TS).expect("decodes");
        assert_eq!(used, size.total);
        let section = Section {
            ordinal: 0,
            segment_id: 1,
            base_ts: LAB_TS,
            tables: super::super::v2_codec::TableDict::from_tables(vec![
                super::super::v2_codec::TrailerTable {
                    index: 0,
                    keyspace: m.keyspace.as_bytes().to_vec(),
                    table: m.table.as_bytes().to_vec(),
                },
            ])
            .expect("one table"),
            prefixes: Default::default(),
            entries: vec![],
        };
        entry_to_mutation(entry, &section).expect("maps back")
    }

    fn assert_same(a: &Mutation, b: &Mutation) {
        assert_eq!(a.mutation_id, b.mutation_id);
        assert_eq!(a.keyspace, b.keyspace);
        assert_eq!(a.table, b.table);
        assert_eq!(
            a.key, b.key,
            "the recomputed token must equal the written one"
        );
        assert_eq!(a.timestamp, b.timestamp);
        let rows = |m: &Mutation| m.rows.iter().map(|r| (**r).clone()).collect::<Vec<_>>();
        assert_eq!(rows(a), rows(b));
    }

    /// P1 size gate: the lab KeyValue row in v2 with its fresh 16-byte id,
    /// entry framing included; the section's 38 B prefix and trailer are per
    /// section and excluded (under 1 B an entry at the lab's section sizes).
    const V2_KEYVALUE_ENTRY_BYTES: usize = 140;
    /// The same row written with a zero id, as an ordinary cluster write may
    /// be once producers stop minting ids nothing consumes (decision D2).
    const V2_KEYVALUE_ENTRY_BYTES_NO_ID: usize = 123;

    #[test]
    fn v2_keyvalue_entry_size_is_pinned_and_at_least_30_percent_below_legacy() {
        let m = lab_keyvalue_mutation();
        // The writer's base is the segment's, so the delta is the time since the
        // segment opened; a second is a realistic upper end for a 32 MiB segment.
        let base = LAB_TS - 1_000_000;
        let size = encoded_size(&m, EntryAt::inline(0), base).expect("encodable");
        assert_eq!(
            size.total, V2_KEYVALUE_ENTRY_BYTES,
            "v2 KeyValue entry size changed"
        );
        let no_id = Mutation {
            mutation_id: [0u8; 16],
            ..m.clone()
        };
        assert_eq!(
            encoded_size(&no_id, EntryAt::inline(0), base)
                .expect("encodable")
                .total,
            V2_KEYVALUE_ENTRY_BYTES_NO_ID
        );
        let saving = 1.0 - size.total as f64 / LEGACY_KEYVALUE_ENTRY_BYTES as f64;
        assert!(
            saving >= 0.30,
            "v2 entry {} B vs legacy {} B saves only {:.1}%; the plan's gate is 30%",
            size.total,
            LEGACY_KEYVALUE_ENTRY_BYTES,
            saving * 100.0
        );
    }

    /// The v2 entry, field by field, for a single-row, single-cell write with
    /// no clustering, a non-zero id stored whole and a cell at the entry's
    /// timestamp: the lab KeyValue shape. `(field, bytes)`.
    fn v2_ledger(key: usize, value: usize, ts_delta_bytes: usize) -> Vec<(&'static str, usize)> {
        v2_ledger_with_id(&[("entry.mutation_id", 16)], key, value, ts_delta_bytes)
    }

    /// [`v2_ledger`] with the id stored through the section's prefix dictionary
    /// (decision D8): a prefix index and a zigzag counter delta from the
    /// record's base.
    fn v2_ledger_d8(
        delta: i64,
        key: usize,
        value: usize,
        ts_delta_bytes: usize,
    ) -> Vec<(&'static str, usize)> {
        let delta_bytes = varint_len(super::super::v2_codec::zigzag(delta));
        let id = [
            ("entry.id prefix index varint", 1),
            ("entry.id counter delta varint", delta_bytes),
        ];
        v2_ledger_with_id(&id, key, value, ts_delta_bytes)
    }

    fn v2_ledger_with_id(
        id: &[(&'static str, usize)],
        key: usize,
        value: usize,
        ts_delta_bytes: usize,
    ) -> Vec<(&'static str, usize)> {
        let id_bytes: usize = id.iter().map(|(_, b)| b).sum();
        let body: usize = 1
            + 1
            + id_bytes
            + varint_len(key as u64)
            + key
            + ts_delta_bytes
            + 1
            + 1
            + 1
            + 1
            + varint_len(value as u64)
            + value;
        let mut ledger = vec![
            ("entry.len varint", varint_len(body as u64)),
            ("entry.check (CRC32C low byte)", 1),
            ("entry.flags", 1),
            ("entry.table index varint", 1),
        ];
        ledger.extend_from_slice(id);
        ledger.extend([
            ("entry.key length varint", varint_len(key as u64)),
            ("entry.key", key),
            ("entry.ts delta varint", ts_delta_bytes),
            ("row.clustering length (empty)", 1),
            ("row.cell_count varint", 1),
            ("cell.column varint", 1),
            ("cell.flags", 1),
            ("cell.value length varint", varint_len(value as u64)),
            ("cell.value", value),
        ]);
        ledger
    }

    /// Lab-mean size pins (t_8edb3821, option c). The P0 fixture is a 10 B
    /// key and 100 B value; the lab row averages a 9 B key and a 150 B value,
    /// and a value of 128 B or more needs a two-byte length varint.
    const V2_LAB_MEAN_ENTRY_BYTES: usize = 190;
    /// The same at a segment older than 1.05 s: the timestamp delta is from
    /// the segment's base, and zigzag past 2^21 takes a fourth byte.
    const V2_LAB_MEAN_ENTRY_BYTES_OLD_SEGMENT: usize = 191;

    #[test]
    fn the_v2_byte_ledger_matches_the_encoder_at_the_fixture_and_the_lab_mean() {
        use super::super::entry_size_tests::{
            lab_mean_keyvalue_mutation, LAB_MEAN_VALUE_LEN, LEGACY_LAB_MEAN_ENTRY_BYTES,
        };
        let sum = |l: &[(&str, usize)]| l.iter().map(|(_, b)| b).sum::<usize>();
        // 1 s after the segment base: zigzag(1e6) needs 3 bytes.
        let fixture = encoded_size(
            &lab_keyvalue_mutation(),
            EntryAt::inline(0),
            LAB_TS - 1_000_000,
        )
        .unwrap();
        assert_eq!(sum(&v2_ledger(10, 100, 3)), fixture.total);
        assert_eq!(fixture.total, V2_KEYVALUE_ENTRY_BYTES);

        let mean = lab_mean_keyvalue_mutation();
        let at_1s = encoded_size(&mean, EntryAt::inline(0), LAB_TS - 1_000_000).unwrap();
        assert_eq!(sum(&v2_ledger(9, LAB_MEAN_VALUE_LEN, 3)), at_1s.total);
        assert_eq!(at_1s.total, V2_LAB_MEAN_ENTRY_BYTES);
        let at_10s = encoded_size(&mean, EntryAt::inline(0), LAB_TS - 10_000_000).unwrap();
        assert_eq!(sum(&v2_ledger(9, LAB_MEAN_VALUE_LEN, 4)), at_10s.total);
        assert_eq!(at_10s.total, V2_LAB_MEAN_ENTRY_BYTES_OLD_SEGMENT);

        assert_eq!(varint_len(127), 1);
        assert_eq!(
            varint_len(128),
            2,
            "a value of 128 B or more takes a 2-byte length"
        );
        // Framing and field overhead, excluding the id and the key and value
        // bytes: what a candidate can save without touching information.
        let overhead = V2_LAB_MEAN_ENTRY_BYTES - 16 - 9 - LAB_MEAN_VALUE_LEN;
        assert_eq!(overhead, 15);
        assert_eq!(LEGACY_LAB_MEAN_ENTRY_BYTES, 282);
        let cut = 1.0 - at_1s.total as f64 / LEGACY_LAB_MEAN_ENTRY_BYTES as f64;
        assert!((0.32..0.33).contains(&cut), "lab-mean cut {cut}");
    }

    /// Decision D8 pins: the lab-mean row with a generated id, stored through
    /// the section's prefix dictionary. At the record's base (the first id of
    /// its prefix in the segment) the delta is one byte.
    const V2_LAB_MEAN_ENTRY_BYTES_D8_FIRST: usize = 176;
    /// About 100k ids after the base, a segment's worth of writes on one
    /// coordinator: zigzag(100_000) takes three bytes. The figure the lab
    /// proof run compares against.
    const V2_LAB_MEAN_ENTRY_BYTES_D8: usize = 178;

    #[test]
    fn the_d8_byte_ledger_matches_the_encoder_at_the_lab_mean() {
        use super::super::entry_size_tests::{
            lab_mean_keyvalue_mutation, LAB_MEAN_VALUE_LEN, LEGACY_LAB_MEAN_ENTRY_BYTES,
        };
        use ferrosa_common::mutation_id::{compose, low_half};
        let sum = |l: &[(&str, usize)]| l.iter().map(|(_, b)| b).sum::<usize>();
        let base_counter = 1u64 << 40;
        let base = low_half(&compose(0x00AB_CDEF_0123_4567, base_counter));
        let mut mean = lab_mean_keyvalue_mutation();
        for (delta, ledger_total, pin) in [
            (
                0i64,
                sum(&v2_ledger_d8(0, 9, LAB_MEAN_VALUE_LEN, 3)),
                V2_LAB_MEAN_ENTRY_BYTES_D8_FIRST,
            ),
            (
                100_000,
                sum(&v2_ledger_d8(100_000, 9, LAB_MEAN_VALUE_LEN, 3)),
                V2_LAB_MEAN_ENTRY_BYTES_D8,
            ),
        ] {
            mean.mutation_id = compose(0x00AB_CDEF_0123_4567, base_counter + delta as u64);
            let at = EntryAt {
                table: 0,
                id_dict: Some(IdDict { index: 0, delta }),
            };
            assert_eq!(
                low_half(&mean.mutation_id) as i128 - base as i128,
                delta as i128
            );
            let size = encoded_size(&mean, at, LAB_TS - 1_000_000).unwrap();
            assert_eq!(
                ledger_total, size.total,
                "ledger and encoder disagree at delta {delta}"
            );
            assert_eq!(size.total, pin, "D8 lab-mean entry at delta {delta}");
        }
        assert_eq!(V2_LAB_MEAN_ENTRY_BYTES - V2_LAB_MEAN_ENTRY_BYTES_D8, 12);
        let cut = 1.0 - V2_LAB_MEAN_ENTRY_BYTES_D8 as f64 / LEGACY_LAB_MEAN_ENTRY_BYTES as f64;
        assert!((0.36..0.37).contains(&cut), "D8 lab-mean cut {cut}");
    }

    #[test]
    fn the_lab_keyvalue_mutation_round_trips() {
        let m = lab_keyvalue_mutation();
        assert_same(&m, &round_trip(&m));
    }

    #[test]
    fn a_foreign_token_is_refused_before_anything_is_allocated() {
        let mut m = lab_keyvalue_mutation();
        m.key.token = Token(m.key.token.0.wrapping_add(1));
        assert!(matches!(
            encoded_size(&m, EntryAt::inline(0), LAB_TS),
            Err(V2EncodeError::ForeignToken(_))
        ));
    }

    /// `clippy.toml` admits errors of at most 24 bytes on returned `Result`s.
    #[test]
    fn the_v2_errors_stay_small() {
        assert!(std::mem::size_of::<V2EncodeError>() <= 24);
        assert!(std::mem::size_of::<CodecError>() <= 24);
        assert!(std::mem::size_of::<super::super::v2_codec::FrameError>() <= 24);
    }

    /// FMEA CF-3, at the engine's type: a list append still carrying its
    /// rebind flag is non-idempotent and needs an id.
    #[test]
    fn a_list_append_without_an_id_is_refused() {
        let mut m = lab_keyvalue_mutation();
        let mut row = (*m.rows[0]).clone();
        row.cells[0].0 |= CELL_REBIND_LIST_PATH_FLAG;
        row.cells[0].1.path = Some(vec![7u8; 16]);
        m.rows = smallvec::smallvec![Arc::new(row)];
        assert!(
            encoded_size(&m, EntryAt::inline(0), LAB_TS).is_ok(),
            "with an id it is logged"
        );
        m.mutation_id = [0u8; 16];
        assert_eq!(
            encoded_size(&m, EntryAt::inline(0), LAB_TS),
            Err(V2EncodeError::Codec(CodecError::NonIdempotentWithoutId))
        );
    }

    #[test]
    fn a_whole_section_of_mutations_scans_back_to_the_same_mutations() {
        let m = lab_keyvalue_mutation();
        let parts = MutationParts::of(&m);
        let size = parts.size(EntryAt::inline(4), LAB_TS).unwrap();
        let mut bytes = vec![0u8; size.total];
        parts.encode(&mut bytes, size, EntryAt::inline(4), LAB_TS);
        let (entry, _) = super::super::v2_codec::decode_entry(&bytes, LAB_TS).unwrap();
        let tables: [(u32, &[u8], &[u8]); 1] = [(4, b"baselines", b"keyvalue")];
        let frame = encode_section((0, 9, LAB_TS), &tables, &[], &[entry.clone(), entry]).unwrap();
        let pieces = scan(&frame, 9, u32::MAX);
        let [Piece::Frame { section, .. }] = &pieces[..] else {
            panic!("one verified frame expected, got {pieces:?}");
        };
        for (_, e) in section.entries.clone() {
            assert_same(&m, &entry_to_mutation(e, section).unwrap());
        }
    }
}

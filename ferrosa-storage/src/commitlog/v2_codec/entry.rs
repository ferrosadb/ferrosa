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

//! One v2 entry: `len varint | check u8 | body`. See the module docs for the
//! body layout. Model: `CommitLogFrame.encEntry` / `decEntry`.

use super::crc::entry_check_and_crc;
use super::frame::PrefixDict;
use super::{ts_delta, ts_from_delta, unzigzag, varint_len, zigzag, CodecError, Counter};
use super::{Reader, Sink, Writer};

/// Row deletion meaning "not deleted": `(marked_for_delete_at, local_deletion_time)`.
pub const NO_DELETION: (i64, u32) = (i64::MIN, u32::MAX);
/// A cell or liveness local deletion time meaning "does not expire".
pub const NO_LOCAL_DELETION_TIME: i32 = i32::MAX;
/// A cell or liveness TTL meaning "no TTL".
pub const DEFAULT_LIVENESS_TTL: i32 = 0;
/// A liveness timestamp meaning "no liveness".
const NO_LIVENESS_TS: i64 = i64::MIN;
/// Largest column index: legacy entries keep the top two bits for flags.
const MAX_COLUMN: u16 = 0x3FFF;

const KIND_MASK: u8 = 0b0000_0011;
const E_HAS_ID: u8 = 1 << 2;
const E_MULTI_ROW: u8 = 1 << 3;
const E_ROW_META: u8 = 1 << 4;
const E_NON_IDEMPOTENT: u8 = 1 << 5;
/// The id is a prefix index and a counter delta, not 16 bytes (decision D8). Only with
/// `E_HAS_ID`.
const E_ID_DICT: u8 = 1 << 6;
const E_RESERVED: u8 = 0b1000_0000;

const R_DELETION: u8 = 1 << 0;
const R_LIVENESS_NONE: u8 = 1 << 1;
const R_LIVENESS_OWN_TS: u8 = 1 << 2;
const R_LIVENESS_TTL: u8 = 1 << 3;
const R_LIVENESS_LDT: u8 = 1 << 4;
const R_RESERVED: u8 = 0b1110_0000;

const C_TOMBSTONE: u8 = 1 << 0;
const C_OWN_TS: u8 = 1 << 1;
const C_TTL: u8 = 1 << 2;
const C_LDT: u8 = 1 << 3;
const C_PATH: u8 = 1 << 4;
const C_REBIND: u8 = 1 << 5;
const C_RESERVED: u8 = 0b1100_0000;

/// What an entry carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryKind {
    /// One mutation of one partition.
    Mutation,
    /// A bounded local transaction's envelope of mutations.
    TransactionRecord,
}

impl EntryKind {
    fn bits(self) -> u8 {
        match self {
            Self::Mutation => 0,
            Self::TransactionRecord => 1,
        }
    }

    fn from_bits(bits: u8) -> Result<Self, CodecError> {
        match bits {
            0 => Ok(Self::Mutation),
            1 => Ok(Self::TransactionRecord),
            other => Err(CodecError::UnknownKind(other)),
        }
    }
}

/// An id stored through the section's prefix dictionary (decision D8): the trailer record's
/// index and the id's counter field minus the record's base. Lean: `CommitLogFrame.IdRef.dict`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdDict {
    /// Index of the trailer's prefix record.
    pub index: u32,
    /// The id's low half minus the record's base.
    pub delta: i64,
}

/// The fixed fields of an entry being encoded.
#[derive(Debug, Clone, Copy)]
pub struct EntryHead<'a> {
    /// What the entry carries. Whether it is non-idempotent is not a field:
    /// the encoder derives it from the cells ([`rows_are_non_idempotent`]).
    pub kind: EntryKind,
    /// Zero means "no id" and is not written. A non-idempotent entry must
    /// carry one (decision D2).
    pub mutation_id: [u8; 16],
    /// How the id is stored: `None` writes its 16 bytes; `Some` writes the record index and
    /// delta, which the section's trailer must resolve back to `mutation_id` (the segment's
    /// prefix registry builds both). Only for a non-zero, structured id.
    pub id_dict: Option<IdDict>,
    /// Index into the section trailer's table dictionary.
    pub table: u32,
    /// Partition key bytes. The token is not stored; replay recomputes it.
    pub key: &'a [u8],
    /// Mutation timestamp, µs.
    pub timestamp: i64,
}

/// One cell as the encoder reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CellView<'a> {
    /// Column index, at most `0x3FFF`.
    pub column: u16,
    /// The transient Accord list-path rebind flag.
    pub rebind_list_path: bool,
    /// Cell timestamp, µs.
    pub timestamp: i64,
    /// TTL in seconds, 0 for none.
    pub ttl: i32,
    /// Local deletion time, `i32::MAX` for none.
    pub local_deletion_time: i32,
    /// `None` for a tombstone.
    pub value: Option<&'a [u8]>,
    /// Complex-column cell path.
    pub path: Option<&'a [u8]>,
}

/// A row the encoder can read: the codec does not depend on the engine's row
/// type, and the engine does not copy its rows into the codec's.
pub trait RowSource {
    /// Clustering key bytes.
    fn clustering(&self) -> &[u8];
    /// `(marked_for_delete_at, local_deletion_time)`.
    fn deletion(&self) -> (i64, u32);
    /// `(timestamp, ttl, local_deletion_time)` of the primary-key liveness.
    fn liveness(&self) -> (i64, i32, i32);
    /// Number of cells [`cells`](Self::cells) yields.
    fn cell_count(&self) -> usize;
    /// The cells, in order.
    fn cells(&self) -> impl Iterator<Item = CellView<'_>>;
}

/// A decoded entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// What the entry carries.
    pub kind: EntryKind,
    /// Whether replay cannot safely apply the entry twice. Derived from the
    /// cells ([`rows_are_non_idempotent`]); on decode the stored flag must
    /// agree. Ignored when encoding.
    pub non_idempotent: bool,
    /// Zero when the entry carried no id. Always the whole id: a dictionary id is resolved
    /// against the section's trailer when the entry is decoded.
    pub mutation_id: [u8; 16],
    /// How the id was stored, so a re-encode writes the same bytes.
    pub id_dict: Option<IdDict>,
    /// Index into the section trailer.
    pub table: u32,
    /// Partition key bytes.
    pub key: Vec<u8>,
    /// Mutation timestamp, µs.
    pub timestamp: i64,
    /// The rows.
    pub rows: Vec<EntryRow>,
}

/// A decoded row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryRow {
    /// Clustering key bytes.
    pub clustering: Vec<u8>,
    /// `(marked_for_delete_at, local_deletion_time)`.
    pub deletion: (i64, u32),
    /// `(timestamp, ttl, local_deletion_time)`.
    pub liveness: (i64, i32, i32),
    /// The cells.
    pub cells: Vec<EntryCell>,
}

/// A decoded cell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryCell {
    /// Column index.
    pub column: u16,
    /// The transient Accord list-path rebind flag.
    pub rebind_list_path: bool,
    /// Cell timestamp, µs.
    pub timestamp: i64,
    /// TTL in seconds.
    pub ttl: i32,
    /// Local deletion time.
    pub local_deletion_time: i32,
    /// `None` for a tombstone.
    pub value: Option<Vec<u8>>,
    /// Complex-column cell path.
    pub path: Option<Vec<u8>>,
}

impl EntryCell {
    /// The cell as the encoder reads it.
    pub fn view(&self) -> CellView<'_> {
        CellView {
            column: self.column,
            rebind_list_path: self.rebind_list_path,
            timestamp: self.timestamp,
            ttl: self.ttl,
            local_deletion_time: self.local_deletion_time,
            value: self.value.as_deref(),
            path: self.path.as_deref(),
        }
    }
}

impl RowSource for EntryRow {
    fn clustering(&self) -> &[u8] {
        &self.clustering
    }
    fn deletion(&self) -> (i64, u32) {
        self.deletion
    }
    fn liveness(&self) -> (i64, i32, i32) {
        self.liveness
    }
    fn cell_count(&self) -> usize {
        self.cells.len()
    }
    fn cells(&self) -> impl Iterator<Item = CellView<'_>> {
        self.cells.iter().map(EntryCell::view)
    }
}

impl Entry {
    /// The fixed fields, for re-encoding.
    pub fn head(&self) -> EntryHead<'_> {
        EntryHead {
            kind: self.kind,
            mutation_id: self.mutation_id,
            id_dict: self.id_dict,
            table: self.table,
            key: &self.key,
            timestamp: self.timestamp,
        }
    }
}

/// The byte count of an entry: its body and the whole entry with framing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntrySize {
    /// Bytes after the check byte.
    pub body: usize,
    /// `varint(body) + 1 + body`.
    pub total: usize,
}

/// A row's meta is the default one: not deleted, live at the entry's timestamp
/// with no TTL. Rows like that write no meta byte at all.
fn row_is_default<R: RowSource>(row: &R, entry_ts: i64) -> bool {
    row.deletion() == NO_DELETION
        && row.liveness() == (entry_ts, DEFAULT_LIVENESS_TTL, NO_LOCAL_DELETION_TIME)
}

/// Whether replay cannot safely apply these rows twice (decision D2).
///
/// The one non-idempotent cell this layer can carry is an Accord list append,
/// marked by the transient list-path rebind flag: replay rebinds its path, so
/// a second apply appends a second element. Storage has no counter cell kind;
/// when one is added it must be listed here, and the stored flag of every
/// entry is checked against this on decode.
pub fn rows_are_non_idempotent<R: RowSource>(rows: &[R]) -> bool {
    rows.iter()
        .any(|row| row.cells().any(|cell| cell.rebind_list_path))
}

fn entry_flags<R: RowSource>(head: &EntryHead<'_>, rows: &[R]) -> u8 {
    let mut flags = head.kind.bits();
    if head.mutation_id != [0u8; 16] {
        flags |= E_HAS_ID;
        if head.id_dict.is_some() {
            flags |= E_ID_DICT;
        }
    }
    if rows.len() != 1 {
        flags |= E_MULTI_ROW;
    }
    if !rows.iter().all(|r| row_is_default(r, head.timestamp)) {
        flags |= E_ROW_META;
    }
    if rows_are_non_idempotent(rows) {
        flags |= E_NON_IDEMPOTENT;
    }
    flags
}

/// Checks an entry before anything is allocated for it: a refusal after the
/// CAS would leave a hole in the section.
fn validate<R: RowSource>(head: &EntryHead<'_>, rows: &[R]) -> Result<(), CodecError> {
    if head.mutation_id == [0u8; 16] && rows_are_non_idempotent(rows) {
        return Err(CodecError::NonIdempotentWithoutId);
    }
    // D8: only an id this generator's shape describes goes through the dictionary; a zero or
    // foreign id written that way could not be resolved back to itself.
    if head.id_dict.is_some() && !ferrosa_common::mutation_id::is_structured(&head.mutation_id) {
        return Err(CodecError::ForeignIdInDictionary);
    }
    for row in rows {
        for cell in row.cells() {
            if cell.column > MAX_COLUMN {
                return Err(CodecError::out_of_range(
                    "cell.column",
                    u64::from(cell.column),
                ));
            }
        }
    }
    Ok(())
}

/// The size of the entry for `head` and `rows`, or why it cannot be written.
pub fn entry_size<R: RowSource>(
    head: &EntryHead<'_>,
    base_ts: i64,
    rows: &[R],
) -> Result<EntrySize, CodecError> {
    validate(head, rows)?;
    let mut counter = Counter::default();
    put_body(&mut counter, head, base_ts, rows);
    let body = counter.0;
    if u32::try_from(body).is_err() {
        return Err(CodecError::too_long("entry", body));
    }
    Ok(EntrySize {
        body,
        total: varint_len(body as u64) + 1 + body,
    })
}

/// Encodes an entry into `out`, which must be exactly `size.total` bytes from
/// [`entry_size`] for the same arguments. Returns the entry's CRC32C and
/// length, the writer's completion signal for the section's slot table (D7).
pub(crate) fn encode_entry<R: RowSource>(
    out: &mut [u8],
    size: EntrySize,
    head: &EntryHead<'_>,
    base_ts: i64,
    rows: &[R],
) -> super::EntryCrc {
    assert_eq!(
        out.len(),
        size.total,
        "entry buffer is not the sized length"
    );
    let head_len = varint_len(size.body as u64) + 1;
    let mut w = Writer::new(&mut out[head_len..]);
    put_body(&mut w, head, base_ts, rows);
    assert_eq!(w.pos(), size.body, "entry body is not the sized length");
    seal(out, size)
}

/// Writes the length varint and check byte in front of a body already at
/// `out[varint_len(body) + 1..]`, then checksums the entry.
fn seal(out: &mut [u8], size: EntrySize) -> super::EntryCrc {
    debug_assert_eq!(out.len(), size.total);
    let len_len = varint_len(size.body as u64);
    let (len_part, rest) = out.split_at_mut(len_len);
    let (check_part, body) = rest.split_at_mut(1);
    Writer::new(len_part).varint(size.body as u64);
    let (check, crc) = entry_check_and_crc(len_part, body);
    check_part[0] = check;
    super::EntryCrc {
        crc,
        len: u32::try_from(size.total).expect("entry sizing bounds the entry by u32"),
    }
}

/// Most bytes [`stage_entry`] stages. A larger entry is only sized, then
/// encoded in place, so a thread's staging buffer never holds more.
pub(crate) const STAGE_MAX: usize = 64 * 1024;

/// Room in front of a staged body for the longest length varint (a `u32`
/// takes at most five bytes) and the check byte.
const STAGE_HEAD_ROOM: usize = 6;

/// What [`stage_entry`] produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Staged {
    /// The whole entry is `stage[start..]`, checksummed.
    Entry { start: usize, crc: super::EntryCrc },
    /// Larger than [`STAGE_MAX`]: nothing usable was staged; encode it in
    /// place with [`encode_entry`] at this size.
    TooLarge(EntrySize),
}

/// Sizes, encodes and checksums an entry in one pass over its fields, into
/// `stage` (cleared first; its capacity is reused), so the writer copies it
/// into its reservation instead of sizing and encoding separately
/// (t_30f20075). The bytes are exactly [`encode_entry`]'s.
pub(crate) fn stage_entry<R: RowSource>(
    stage: &mut Vec<u8>,
    head: &EntryHead<'_>,
    base_ts: i64,
    rows: &[R],
) -> Result<Staged, CodecError> {
    validate(head, rows)?;
    stage.clear();
    stage.resize(STAGE_HEAD_ROOM, 0);
    let mut spill = super::Spill::new(stage, STAGE_MAX);
    put_body(&mut spill, head, base_ts, rows);
    let (written, whole) = spill.finish();
    let body = written - STAGE_HEAD_ROOM;
    if u32::try_from(body).is_err() {
        return Err(CodecError::too_long("entry", body));
    }
    let size = EntrySize {
        body,
        total: varint_len(body as u64) + 1 + body,
    };
    if !whole {
        return Ok(Staged::TooLarge(size));
    }
    let start = STAGE_HEAD_ROOM - (size.total - body);
    let crc = seal(&mut stage[start..], size);
    Ok(Staged::Entry { start, crc })
}

/// Pieces of [`stage_entry`] alone, for the per-component benchmark
/// (t_30f20075). None of these is used to write the log.
pub(crate) mod stage_variants {
    use super::{encode_entry, entry_size, put_body, EntryHead, RowSource, Sink, STAGE_MAX};

    /// The body through the staging sink, varints and all: `stage_entry`
    /// less validation, the length varint, check byte and checksum.
    pub(crate) fn body_varint<R: RowSource>(
        stage: &mut Vec<u8>,
        head: &EntryHead<'_>,
        base_ts: i64,
        rows: &[R],
    ) -> usize {
        stage.clear();
        let mut s = super::super::Spill::new(stage, STAGE_MAX);
        put_body(&mut s, head, base_ts, rows);
        s.finish().0
    }

    /// [`body_varint`] with every varint written as 8 fixed bytes instead:
    /// the same fields, cap check and copies, no variable-length encoding.
    /// The difference between the two is what the varints cost.
    pub(crate) fn body_fixed<R: RowSource>(
        stage: &mut Vec<u8>,
        head: &EntryHead<'_>,
        base_ts: i64,
        rows: &[R],
    ) -> usize {
        stage.clear();
        let mut s = Fixed { buf: stage, len: 0 };
        put_body(&mut s, head, base_ts, rows);
        s.len
    }

    /// The two-pass alternative to staging: size with a counter, then encode
    /// straight into `out` (standing in for the reservation), no copy.
    pub(crate) fn in_place<R: RowSource>(
        out: &mut Vec<u8>,
        head: &EntryHead<'_>,
        base_ts: i64,
        rows: &[R],
    ) -> u32 {
        let size = entry_size(head, base_ts, rows).expect("a bench entry is valid");
        out.resize(size.total, 0);
        encode_entry(&mut out[..], size, head, base_ts, rows).crc
    }

    struct Fixed<'a> {
        buf: &'a mut Vec<u8>,
        len: usize,
    }

    impl Fixed<'_> {
        #[inline]
        fn fits(&self, n: usize) -> bool {
            self.len + n <= STAGE_MAX
        }
    }

    impl Sink for Fixed<'_> {
        fn u8(&mut self, v: u8) {
            if self.fits(1) {
                self.buf.push(v);
            }
            self.len += 1;
        }
        fn bytes(&mut self, v: &[u8]) {
            if self.fits(v.len()) {
                self.buf.extend_from_slice(v);
            }
            self.len += v.len();
        }
        fn varint(&mut self, v: u64) {
            if self.fits(8) {
                self.buf.extend_from_slice(&v.to_le_bytes());
            }
            self.len += 8;
        }
    }
}

fn put_body<S: Sink, R: RowSource>(s: &mut S, head: &EntryHead<'_>, base_ts: i64, rows: &[R]) {
    let flags = entry_flags(head, rows);
    s.u8(flags);
    s.varint(u64::from(head.table));
    if flags & E_HAS_ID != 0 {
        match head.id_dict {
            Some(d) if flags & E_ID_DICT != 0 => {
                s.varint(u64::from(d.index));
                s.varint(zigzag(d.delta));
            }
            _ => s.bytes(&head.mutation_id),
        }
    }
    s.lp(head.key);
    s.varint(ts_delta(head.timestamp, base_ts));
    if flags & E_MULTI_ROW != 0 {
        s.varint(rows.len() as u64);
    }
    for row in rows {
        put_row(s, row, head.timestamp, flags & E_ROW_META != 0);
    }
}

fn put_row<S: Sink, R: RowSource>(s: &mut S, row: &R, entry_ts: i64, with_meta: bool) {
    s.lp(row.clustering());
    if with_meta {
        put_row_meta(s, row.deletion(), row.liveness(), entry_ts);
    }
    s.varint(row.cell_count() as u64);
    let mut written = 0usize;
    for cell in row.cells() {
        put_cell(s, &cell, entry_ts);
        written += 1;
    }
    assert_eq!(
        written,
        row.cell_count(),
        "RowSource::cell_count disagrees with the cells it yields"
    );
}

fn put_row_meta<S: Sink>(s: &mut S, deletion: (i64, u32), liveness: (i64, i32, i32), ts: i64) {
    let (lts, lttl, lldt) = liveness;
    let mut flags = 0u8;
    if deletion != NO_DELETION {
        flags |= R_DELETION;
    }
    if lts == NO_LIVENESS_TS {
        flags |= R_LIVENESS_NONE;
    } else if lts != ts {
        flags |= R_LIVENESS_OWN_TS;
    }
    if lttl != DEFAULT_LIVENESS_TTL {
        flags |= R_LIVENESS_TTL;
    }
    if lldt != NO_LOCAL_DELETION_TIME {
        flags |= R_LIVENESS_LDT;
    }
    s.u8(flags);
    if flags & R_DELETION != 0 {
        s.varint(ts_delta(deletion.0, ts));
        s.varint(u64::from(deletion.1));
    }
    if flags & R_LIVENESS_OWN_TS != 0 {
        s.varint(ts_delta(lts, ts));
    }
    if flags & R_LIVENESS_TTL != 0 {
        s.varint(zigzag(i64::from(lttl)));
    }
    if flags & R_LIVENESS_LDT != 0 {
        s.varint(zigzag(i64::from(lldt)));
    }
}

fn put_cell<S: Sink>(s: &mut S, cell: &CellView<'_>, entry_ts: i64) {
    let mut flags = 0u8;
    if cell.value.is_none() {
        flags |= C_TOMBSTONE;
    }
    if cell.timestamp != entry_ts {
        flags |= C_OWN_TS;
    }
    if cell.ttl != DEFAULT_LIVENESS_TTL {
        flags |= C_TTL;
    }
    if cell.local_deletion_time != NO_LOCAL_DELETION_TIME {
        flags |= C_LDT;
    }
    if cell.path.is_some() {
        flags |= C_PATH;
    }
    if cell.rebind_list_path {
        flags |= C_REBIND;
    }
    s.varint(u64::from(cell.column));
    s.u8(flags);
    if let Some(value) = cell.value {
        s.lp(value);
    }
    if flags & C_OWN_TS != 0 {
        s.varint(ts_delta(cell.timestamp, entry_ts));
    }
    if flags & C_TTL != 0 {
        s.varint(zigzag(i64::from(cell.ttl)));
    }
    if flags & C_LDT != 0 {
        s.varint(zigzag(i64::from(cell.local_deletion_time)));
    }
    if let Some(path) = cell.path {
        s.lp(path);
    }
}

/// Reads one entry's length and check byte from the front of `buf` and checks
/// the byte. Returns `(header bytes, body)`; never decodes the body. Salvage
/// walks a damaged section with this alone.
pub(crate) fn walk_entry(buf: &[u8]) -> Result<(usize, &[u8]), CodecError> {
    let mut r = Reader::new(buf);
    let body_len = r.varint_u32("entry.len")? as usize;
    let len_len = r.pos();
    let stored = r.u8("entry.check")?;
    let body = r.bytes(body_len, "entry.body")?;
    let crc = crc32c::crc32c_append(crc32c::crc32c(&buf[..len_len]), body);
    let computed = (crc & 0xFF) as u8;
    if stored != computed {
        return Err(CodecError::CheckByte { stored, computed });
    }
    Ok((len_len + 1, body))
}

/// The table index of an entry body, read without decoding the rest.
pub(crate) fn peek_entry_table(body: &[u8]) -> Result<u32, CodecError> {
    let mut r = Reader::new(body);
    let flags = r.u8("entry.flags")?;
    check_reserved(flags, E_RESERVED, "entry.flags")?;
    r.varint_u32("entry.table")
}

/// Decodes one entry from the front of `buf`; returns it and the bytes it
/// took. Model: `CommitLogFrame.decEntry`.
///
/// No prefix dictionary: an entry whose id is stored through one is refused
/// ([`CodecError::UnknownIdPrefix`]). Sections decode with [`decode_entry_in`].
pub fn decode_entry(buf: &[u8], base_ts: i64) -> Result<(Entry, usize), CodecError> {
    decode_entry_in(buf, base_ts, &PrefixDict::default())
}

/// [`decode_entry`], resolving a dictionary id against the section's prefix
/// records. Lean: `CommitLogFrame.resolve_encode`.
pub fn decode_entry_in(
    buf: &[u8],
    base_ts: i64,
    prefixes: &PrefixDict,
) -> Result<(Entry, usize), CodecError> {
    let (header, body) = walk_entry(buf)?;
    let mut r = Reader::new(body);
    let entry = decode_body(&mut r, base_ts, prefixes)?;
    if r.remaining() != 0 {
        return Err(CodecError::TrailingBytes {
            extra: r.remaining(),
        });
    }
    Ok((entry, header + body.len()))
}

fn check_reserved(flags: u8, reserved: u8, field: &'static str) -> Result<(), CodecError> {
    if flags & reserved != 0 {
        return Err(CodecError::ReservedBits {
            field,
            value: flags,
        });
    }
    Ok(())
}

/// The entry's id and how it was stored. Lean: `CommitLogFrame.decIdField`, `resolveId`.
fn decode_id(
    r: &mut Reader<'_>,
    flags: u8,
    prefixes: &PrefixDict,
) -> Result<([u8; 16], Option<IdDict>), CodecError> {
    match (flags & E_HAS_ID != 0, flags & E_ID_DICT != 0) {
        (false, false) => Ok(([0u8; 16], None)),
        (false, true) => Err(CodecError::ReservedBits {
            field: "entry.flags (dictionary id without an id)",
            value: flags,
        }),
        (true, false) => {
            let mut id = [0u8; 16];
            id.copy_from_slice(r.bytes(16, "entry.mutation_id")?);
            Ok((id, None))
        }
        (true, true) => {
            let index = r.varint_u32("entry.id_prefix")?;
            let delta = unzigzag(r.varint("entry.id_delta")?);
            let d = IdDict { index, delta };
            Ok((prefixes.resolve(d)?, Some(d)))
        }
    }
}

fn decode_body(
    r: &mut Reader<'_>,
    base_ts: i64,
    prefixes: &PrefixDict,
) -> Result<Entry, CodecError> {
    let flags = r.u8("entry.flags")?;
    check_reserved(flags, E_RESERVED, "entry.flags")?;
    let kind = EntryKind::from_bits(flags & KIND_MASK)?;
    let table = r.varint_u32("entry.table")?;
    let (mutation_id, id_dict) = decode_id(r, flags, prefixes)?;
    let flagged = flags & E_NON_IDEMPOTENT != 0;
    if flagged && mutation_id == [0u8; 16] {
        return Err(CodecError::NonIdempotentWithoutId);
    }
    let key = r.lp("entry.key")?.to_vec();
    let timestamp = ts_from_delta(r.varint("entry.ts")?, base_ts);
    let row_count = if flags & E_MULTI_ROW != 0 {
        r.varint("entry.row_count")?
    } else {
        1
    };
    // Every row takes at least two bytes, so the count cannot size an
    // allocation beyond the bytes actually present.
    let mut rows = Vec::with_capacity(bounded(row_count, r.remaining() / 2));
    for _ in 0..row_count {
        rows.push(decode_row(r, timestamp, flags & E_ROW_META != 0)?);
    }
    // The flag is derived from the cells, so a disagreement is corruption,
    // and the entry goes to quarantine rather than replay (decision D2).
    let non_idempotent = rows_are_non_idempotent(&rows);
    if flagged != non_idempotent {
        return Err(CodecError::NonIdempotentFlagMismatch { flagged });
    }
    if non_idempotent && mutation_id == [0u8; 16] {
        return Err(CodecError::NonIdempotentWithoutId);
    }
    Ok(Entry {
        kind,
        non_idempotent,
        mutation_id,
        id_dict,
        table,
        key,
        timestamp,
        rows,
    })
}

fn bounded(count: u64, cap: usize) -> usize {
    usize::try_from(count).map_or(cap, |c| c.min(cap))
}

fn decode_row(r: &mut Reader<'_>, ts: i64, with_meta: bool) -> Result<EntryRow, CodecError> {
    let clustering = r.lp("row.clustering")?.to_vec();
    let (deletion, liveness) = if with_meta {
        decode_row_meta(r, ts)?
    } else {
        (
            NO_DELETION,
            (ts, DEFAULT_LIVENESS_TTL, NO_LOCAL_DELETION_TIME),
        )
    };
    let cell_count = r.varint("row.cell_count")?;
    let mut cells = Vec::with_capacity(bounded(cell_count, r.remaining() / 2));
    for _ in 0..cell_count {
        cells.push(decode_cell(r, ts)?);
    }
    Ok(EntryRow {
        clustering,
        deletion,
        liveness,
        cells,
    })
}

fn varint_i32(r: &mut Reader<'_>, field: &'static str) -> Result<i32, CodecError> {
    let raw = r.varint(field)?;
    i32::try_from(unzigzag(raw)).map_err(|_| CodecError::out_of_range(field, raw))
}

type RowMeta = ((i64, u32), (i64, i32, i32));

fn decode_row_meta(r: &mut Reader<'_>, ts: i64) -> Result<RowMeta, CodecError> {
    let flags = r.u8("row.meta")?;
    check_reserved(flags, R_RESERVED, "row.meta")?;
    if flags & R_LIVENESS_NONE != 0 && flags & R_LIVENESS_OWN_TS != 0 {
        return Err(CodecError::ReservedBits {
            field: "row.meta",
            value: flags,
        });
    }
    let deletion = if flags & R_DELETION != 0 {
        let at = ts_from_delta(r.varint("row.deletion.at")?, ts);
        (at, r.varint_u32("row.deletion.ldt")?)
    } else {
        NO_DELETION
    };
    let lts = if flags & R_LIVENESS_NONE != 0 {
        NO_LIVENESS_TS
    } else if flags & R_LIVENESS_OWN_TS != 0 {
        ts_from_delta(r.varint("row.liveness.ts")?, ts)
    } else {
        ts
    };
    let lttl = if flags & R_LIVENESS_TTL != 0 {
        varint_i32(r, "row.liveness.ttl")?
    } else {
        DEFAULT_LIVENESS_TTL
    };
    let lldt = if flags & R_LIVENESS_LDT != 0 {
        varint_i32(r, "row.liveness.ldt")?
    } else {
        NO_LOCAL_DELETION_TIME
    };
    Ok((deletion, (lts, lttl, lldt)))
}

fn decode_cell(r: &mut Reader<'_>, ts: i64) -> Result<EntryCell, CodecError> {
    let column = r.varint("cell.column")?;
    let column = u16::try_from(column)
        .ok()
        .filter(|c| *c <= MAX_COLUMN)
        .ok_or_else(|| CodecError::out_of_range("cell.column", column))?;
    let flags = r.u8("cell.flags")?;
    check_reserved(flags, C_RESERVED, "cell.flags")?;
    let value = if flags & C_TOMBSTONE != 0 {
        None
    } else {
        Some(r.lp("cell.value")?.to_vec())
    };
    let timestamp = if flags & C_OWN_TS != 0 {
        ts_from_delta(r.varint("cell.ts")?, ts)
    } else {
        ts
    };
    let ttl = if flags & C_TTL != 0 {
        varint_i32(r, "cell.ttl")?
    } else {
        DEFAULT_LIVENESS_TTL
    };
    let local_deletion_time = if flags & C_LDT != 0 {
        varint_i32(r, "cell.ldt")?
    } else {
        NO_LOCAL_DELETION_TIME
    };
    let path = if flags & C_PATH != 0 {
        Some(r.lp("cell.path")?.to_vec())
    } else {
        None
    };
    Ok(EntryCell {
        column,
        rebind_list_path: flags & C_REBIND != 0,
        timestamp,
        ttl,
        local_deletion_time,
        value,
        path,
    })
}

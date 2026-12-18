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

//! One section as one fnf frame of kind LOG: the 38-byte reserved prefix,
//! the entries, the trailer. Model: `CommitLogFrame.encFrame` / `decFrame`.

use super::crc::CrcAccumulator;
use super::entry::{
    decode_entry_in, encode_entry, entry_size, peek_entry_table, walk_entry, Entry, IdDict,
};
use super::{CodecError, Reader, Sink};

/// fnf's sync word, the first four bytes of every frame (little-endian).
pub const SYNC: u32 = 0x464E_4601;
/// Bytes before the checksummed region: sync, length, checksum.
pub const FRAME_PREFIX_LEN: usize = 12;
/// Bytes of the fnf frame head inside the checksummed region.
pub const FRAME_HEAD_LEN: usize = 14;
/// The prefix a section reserves when it opens: frame prefix, frame head,
/// `base_ts`, `entries_len`. Written once, at flush.
pub const SECTION_PREFIX_LEN: usize = FRAME_PREFIX_LEN + FRAME_HEAD_LEN + 8 + 4;
/// The fnf frame kind of a commit-log section.
pub const KIND_LOG: u8 = 3;
/// Checksummed bytes before the entries: frame head, `base_ts`, `entries_len`.
const CHECKED_HEAD_LEN: usize = SECTION_PREFIX_LEN - FRAME_PREFIX_LEN;

#[cfg(test)]
thread_local! {
    /// Table-dictionary probes (one per element looked at) on this thread.
    static DICT_PROBES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Counts one dictionary probe, for the cost tests.
#[inline]
fn probe() {
    #[cfg(test)]
    DICT_PROBES.with(|p| p.set(p.get() + 1));
}

/// Dictionary probes on this thread since it started.
#[cfg(test)]
pub(crate) fn dict_probes() -> u64 {
    DICT_PROBES.with(|p| p.get())
}

/// One table of a section's dictionary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrailerTable {
    /// The index entries use.
    pub index: u32,
    /// Keyspace name bytes.
    pub keyspace: Vec<u8>,
    /// Table name bytes.
    pub table: Vec<u8>,
}

/// One record of a section's id-prefix dictionary (decision D8): a structured id whose high
/// half is `prefix` and whose low half is `base + delta` is stored as `(index, delta)`.
/// Lean: `CommitLogFrame.PrefixRec`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrailerPrefix {
    /// The index entries use.
    pub index: u32,
    /// The ids' high half (bytes 0..8), version nibble included.
    pub prefix: u64,
    /// The low half (bytes 8..16) deltas are taken from.
    pub base: u64,
}

/// Bytes of a prefix record past its index: prefix and base.
const PREFIX_RECORD_FIXED: usize = 16;

impl TrailerPrefix {
    /// How `id` is stored against this record, or `None` if it must be stored whole: it is
    /// not structured, has another prefix, or its delta does not fit an `i64`.
    /// Lean: `CommitLogFrame.encIdRef`.
    pub fn id_dict(&self, id: &[u8; 16]) -> Option<IdDict> {
        use ferrosa_common::mutation_id::{high_half, is_structured, low_half};
        if !is_structured(id) || high_half(id) != self.prefix {
            return None;
        }
        let delta = i64::try_from(i128::from(low_half(id)) - i128::from(self.base)).ok()?;
        Some(IdDict {
            index: self.index,
            delta,
        })
    }
}

/// A section's id-prefix dictionary, with a lookup by index. Bounded by the trailer's length:
/// each record takes at least 17 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PrefixDict {
    records: Vec<TrailerPrefix>,
    by_index: std::collections::HashMap<u32, u32>,
}

impl PrefixDict {
    /// A dictionary of `records`, in order; `None` if an index repeats.
    pub fn from_records(records: Vec<TrailerPrefix>) -> Option<Self> {
        let mut by_index = std::collections::HashMap::with_capacity(records.len());
        for (position, r) in records.iter().enumerate() {
            if by_index.insert(r.index, position as u32).is_some() {
                return None;
            }
        }
        Some(Self { records, by_index })
    }

    /// The record listed under `index`.
    pub fn get(&self, index: u32) -> Option<&TrailerPrefix> {
        self.records.get(*self.by_index.get(&index)? as usize)
    }

    /// The whole id a dictionary id stands for. A record the trailer does not list, or a delta
    /// outside the counter field, is refused, never guessed. Lean: `CommitLogFrame.resolveId`.
    pub fn resolve(&self, d: IdDict) -> Result<[u8; 16], CodecError> {
        let record = self
            .get(d.index)
            .ok_or(CodecError::UnknownIdPrefix { index: d.index })?;
        let low = u64::try_from(i128::from(record.base) + i128::from(d.delta))
            .map_err(|_| CodecError::IdDeltaOutOfRange { index: d.index })?;
        Ok(ferrosa_common::mutation_id::from_halves(record.prefix, low))
    }
}

impl std::ops::Deref for PrefixDict {
    type Target = [TrailerPrefix];

    fn deref(&self) -> &[TrailerPrefix] {
        &self.records
    }
}

/// A decoded, verified section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Section {
    /// The section's ordinal in its segment.
    pub ordinal: u32,
    /// The segment the section names.
    pub segment_id: u64,
    /// Timestamp base of the entries.
    pub base_ts: i64,
    /// The table dictionary.
    pub tables: TableDict,
    /// The id-prefix dictionary (decision D8).
    pub prefixes: PrefixDict,
    /// The entries with their offsets from the frame's first byte.
    pub entries: Vec<(u32, Entry)>,
}

impl Section {
    /// The dictionary row for `index`, in constant time.
    pub fn table(&self, index: u32) -> Option<&TrailerTable> {
        self.tables.get(index)
    }
}

/// A section's table dictionary, in trailer order, with a constant-time
/// lookup by index. The writer numbers tables densely from zero, so the
/// lookup is a vector indexed by table index; a trailer with an index past
/// four times its table count (legal, never written by
/// this writer) is looked up through a hash map instead. Either is bounded
/// by the table count, which the trailer's length bounds.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableDict {
    tables: Vec<TrailerTable>,
    /// `dense[index]` is the table's position plus one; zero is absent.
    dense: Vec<u32>,
    /// Indices too large for `dense`: index to position.
    sparse: std::collections::HashMap<u32, u32>,
}

impl TableDict {
    /// Dense slots allowed per table before falling back to the hash map.
    const DENSE_SLACK: usize = 4;

    /// A dictionary with room for `count` tables.
    fn with_capacity(count: usize) -> Self {
        Self {
            tables: Vec::with_capacity(count),
            dense: Vec::with_capacity(count),
            sparse: std::collections::HashMap::new(),
        }
    }

    /// Appends a table; `false` (and nothing added) if its index is listed.
    fn insert(&mut self, table: TrailerTable, count: usize) -> bool {
        probe();
        let position = self.tables.len() as u32 + 1;
        let index = table.index as usize;
        if index < count.saturating_mul(Self::DENSE_SLACK).max(16) {
            if self.dense.len() <= index {
                self.dense.resize(index + 1, 0);
            }
            if self.dense[index] != 0 {
                return false;
            }
            self.dense[index] = position;
        } else if self.sparse.insert(table.index, position).is_some() {
            return false;
        }
        self.tables.push(table);
        true
    }

    /// A dictionary of `tables`, in order; `None` if an index repeats.
    pub fn from_tables(tables: Vec<TrailerTable>) -> Option<Self> {
        let count = tables.len();
        let mut dict = Self::with_capacity(count);
        for table in tables {
            if !dict.insert(table, count) {
                return None;
            }
        }
        Some(dict)
    }

    /// The table listed under `index`.
    pub fn get(&self, index: u32) -> Option<&TrailerTable> {
        probe();
        let position = match self.dense.get(index as usize) {
            Some(&p) if p != 0 => p,
            _ => *self.sparse.get(&index)?,
        };
        self.tables.get(position as usize - 1)
    }

    /// Whether `index` is listed.
    pub fn contains(&self, index: u32) -> bool {
        self.get(index).is_some()
    }
}

impl std::ops::Deref for TableDict {
    type Target = [TrailerTable];

    fn deref(&self) -> &[TrailerTable] {
        &self.tables
    }
}

/// One finished entry's CRC32C and length: what a writer publishes into the
/// section's slot table (decision D7). A slot value of zero is "not finished";
/// every entry has at least one byte, so a finished one is never zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryCrc {
    /// CRC32C of the entry's bytes, length and check byte included.
    pub crc: u32,
    /// The entry's length in bytes.
    pub len: u32,
}

impl EntryCrc {
    /// The slot value: length in the high half, CRC in the low half.
    pub fn to_slot(self) -> u64 {
        (u64::from(self.len) << 32) | u64::from(self.crc)
    }

    /// The finished entry a slot holds, or `None` while its writer is still
    /// encoding.
    pub fn from_slot(slot: u64) -> Option<Self> {
        let len = (slot >> 32) as u32;
        (len != 0).then_some(Self {
            crc: slot as u32,
            len,
        })
    }
}

/// The fields of a section's prefix other than its length and checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SectionHead {
    /// The section's ordinal in its segment (`seq`).
    pub ordinal: u32,
    /// The segment id (`head_off`).
    pub segment_id: u64,
    /// Timestamp base of the entries.
    pub base_ts: i64,
    /// Length of the entry region.
    pub entries_len: u32,
}

impl SectionHead {
    /// The checksummed head bytes: frame head, `base_ts`, `entries_len`.
    fn checked_bytes(&self) -> [u8; CHECKED_HEAD_LEN] {
        let mut b = [0u8; CHECKED_HEAD_LEN];
        b[0] = KIND_LOG;
        b[1] = 0;
        b[2..6].copy_from_slice(&self.ordinal.to_le_bytes());
        b[6..14].copy_from_slice(&self.segment_id.to_le_bytes());
        b[14..22].copy_from_slice(&self.base_ts.to_le_bytes());
        b[22..26].copy_from_slice(&self.entries_len.to_le_bytes());
        b
    }
}

/// The section checksum, built from the writers' published entry checksums
/// and never from the entry bytes (decision D7).
///
/// An entry can only be pushed as an [`EntryCrc`], which exists only for a
/// finished slot: a checksum over an unfinished section cannot be formed.
pub struct SectionCrc {
    acc: CrcAccumulator,
    head: SectionHead,
    pushed: u64,
}

impl SectionCrc {
    /// Starts the checksum of a section with this head.
    pub fn new(head: SectionHead) -> Self {
        Self {
            acc: CrcAccumulator::new(crc32c::crc32c(&head.checked_bytes())),
            head,
            pushed: 0,
        }
    }

    /// Appends the next entry, in offset order.
    pub fn push(&mut self, entry: EntryCrc) {
        self.acc.push(entry.crc, entry.len);
        self.pushed += u64::from(entry.len);
    }

    /// The 38-byte prefix for this section followed by `trailer`.
    ///
    /// Fails if the entries pushed do not add up to the head's `entries_len`,
    /// or the frame would not fit its `u32` length.
    pub fn finish(mut self, trailer: &[u8]) -> Result<[u8; SECTION_PREFIX_LEN], FrameError> {
        if self.pushed != u64::from(self.head.entries_len) {
            return Err(FrameError::Shape(
                "the entry checksums pushed do not cover entries_len",
            ));
        }
        self.acc.push_bytes(trailer);
        let len = CHECKED_HEAD_LEN as u64 + self.pushed + trailer.len() as u64;
        let len = u32::try_from(len).map_err(|_| FrameError::Length {
            len,
            limit: u32::MAX,
        })?;
        Ok(encode_frame_prefix(&self.head, len, self.acc.finish()))
    }
}

/// The 38-byte prefix: sync, `len`, `crc`, then the checksummed head.
pub fn encode_frame_prefix(head: &SectionHead, len: u32, crc: u32) -> [u8; SECTION_PREFIX_LEN] {
    let mut out = [0u8; SECTION_PREFIX_LEN];
    out[0..4].copy_from_slice(&SYNC.to_le_bytes());
    out[4..8].copy_from_slice(&len.to_le_bytes());
    out[8..12].copy_from_slice(&crc.to_le_bytes());
    out[12..].copy_from_slice(&head.checked_bytes());
    out
}

fn put_trailer<S: Sink>(s: &mut S, tables: &[(u32, &[u8], &[u8])], prefixes: &[TrailerPrefix]) {
    s.varint(tables.len() as u64);
    for (index, keyspace, table) in tables {
        s.varint(u64::from(*index));
        s.lp(keyspace);
        s.lp(table);
    }
    s.varint(prefixes.len() as u64);
    for p in prefixes {
        s.varint(u64::from(p.index));
        s.bytes(&p.prefix.to_be_bytes());
        s.bytes(&p.base.to_be_bytes());
    }
}

/// The trailer naming `tables` (`(index, keyspace, table)`), then the id-prefix records
/// (decision D8: `index varint | prefix u64 | base u64`, big-endian).
pub fn encode_trailer(tables: &[(u32, &[u8], &[u8])], prefixes: &[TrailerPrefix]) -> Vec<u8> {
    let mut out = Vec::with_capacity(trailer_len(tables, prefixes));
    put_trailer(&mut out, tables, prefixes);
    out
}

/// The bytes [`encode_trailer`] writes.
pub fn trailer_len(tables: &[(u32, &[u8], &[u8])], prefixes: &[TrailerPrefix]) -> usize {
    let mut counter = super::Counter::default();
    put_trailer(&mut counter, tables, prefixes);
    counter.0
}

/// Bytes one id-prefix record takes in a trailer.
pub(crate) fn prefix_record_len(index: u32) -> usize {
    super::varint_len(u64::from(index)) + PREFIX_RECORD_FIXED
}

/// Encodes a whole section, for tests and tools. The checksum comes from the
/// per-entry checksums through [`SectionCrc`], the path the flusher takes.
pub fn encode_section(
    head: (u32, u64, i64),
    tables: &[(u32, &[u8], &[u8])],
    prefixes: &[TrailerPrefix],
    entries: &[Entry],
) -> Result<Vec<u8>, CodecError> {
    let (ordinal, segment_id, base_ts) = head;
    let mut body = Vec::new();
    let mut crcs = Vec::with_capacity(entries.len());
    for entry in entries {
        let size = entry_size(&entry.head(), base_ts, &entry.rows)?;
        let start = body.len();
        body.resize(start + size.total, 0);
        crcs.push(encode_entry(
            &mut body[start..],
            size,
            &entry.head(),
            base_ts,
            &entry.rows,
        ));
    }
    let entries_len = u32::try_from(body.len())
        .map_err(|_| CodecError::too_long("section entries", body.len()))?;
    let head = SectionHead {
        ordinal,
        segment_id,
        base_ts,
        entries_len,
    };
    let mut crc = SectionCrc::new(head);
    for c in crcs {
        crc.push(c);
    }
    let trailer = encode_trailer(tables, prefixes);
    let prefix = crc
        .finish(&trailer)
        .map_err(|_| CodecError::too_long("section", body.len() + trailer.len()))?;
    let mut out = prefix.to_vec();
    out.extend_from_slice(&body);
    out.extend_from_slice(&trailer);
    Ok(out)
}

/// Why the bytes at a position are not a verified section of this segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrameError {
    /// Fewer bytes than the frame needs.
    Truncated {
        /// Bytes the frame needs.
        need: u64,
        /// Bytes present.
        have: u64,
    },
    /// No sync word here.
    Sync,
    /// The length is below the head or above the reader's ceiling.
    Length {
        /// The length read.
        len: u64,
        /// The ceiling.
        limit: u32,
    },
    /// The CRC32C does not match the bytes.
    Checksum {
        /// Stored.
        stored: u32,
        /// Computed.
        computed: u32,
    },
    /// The frame is not a commit-log section, or its fields contradict.
    Shape(&'static str),
    /// The frame names another segment.
    ForeignSegment {
        /// The segment it names.
        found: u64,
    },
    /// The checksum verified but the body does not decode: a writer defect,
    /// never torn I/O. Quarantined like any failed section, and logged as an
    /// error by the reader (FMEA CF-5).
    Body(Box<CodecError>),
    /// An entry names a table the trailer does not list (FMEA CF-5).
    UnknownTable {
        /// The index.
        index: u32,
    },
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated { need, have } => write!(f, "frame needs {need} bytes, {have} present"),
            Self::Sync => write!(f, "no sync word"),
            Self::Length { len, limit } => write!(f, "frame length {len} outside 26..={limit}"),
            Self::Checksum { stored, computed } => {
                write!(f, "crc32c {stored:#010x} stored, {computed:#010x} computed")
            }
            Self::Shape(why) => write!(f, "not a commit-log section: {why}"),
            Self::ForeignSegment { found } => write!(f, "section names segment {found}"),
            Self::Body(e) => write!(f, "verified section does not decode: {e}"),
            Self::UnknownTable { index } => {
                write!(
                    f,
                    "entry names table {index}, which the trailer does not list"
                )
            }
        }
    }
}

impl std::error::Error for FrameError {}

fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().expect("four bytes"))
}

/// Checks sync, length, checksum and shape of the frame at the front of
/// `buf`; returns its checksummed bytes. Cheapest checks first, and the
/// length is bounded by `limit` before any byte past the prefix is read.
fn verified_body(buf: &[u8], segment_id: u64, limit: u32) -> Result<&[u8], FrameError> {
    if buf.len() < FRAME_PREFIX_LEN {
        return Err(FrameError::Truncated {
            need: FRAME_PREFIX_LEN as u64,
            have: buf.len() as u64,
        });
    }
    if le_u32(buf, 0) != SYNC {
        return Err(FrameError::Sync);
    }
    let len = le_u32(buf, 4);
    if (len as usize) < CHECKED_HEAD_LEN || len > limit {
        return Err(FrameError::Length {
            len: u64::from(len),
            limit,
        });
    }
    let need = FRAME_PREFIX_LEN as u64 + u64::from(len);
    let Some(body) = buf.get(FRAME_PREFIX_LEN..FRAME_PREFIX_LEN + len as usize) else {
        return Err(FrameError::Truncated {
            need,
            have: buf.len() as u64,
        });
    };
    let stored = le_u32(buf, 8);
    let computed = crc32c::crc32c(body);
    if stored != computed {
        return Err(FrameError::Checksum { stored, computed });
    }
    if body[0] != KIND_LOG {
        return Err(FrameError::Shape("frame kind is not LOG"));
    }
    if body[1] != 0 {
        return Err(FrameError::Shape("reserved frame flags are set"));
    }
    let found = u64::from_le_bytes(body[6..14].try_into().expect("eight bytes"));
    if found != segment_id {
        return Err(FrameError::ForeignSegment { found });
    }
    Ok(body)
}

/// Decodes and verifies the section at the front of `buf` for segment
/// `segment_id`; returns it and the bytes the frame takes. A section is
/// accepted only whole: every entry and the trailer must decode.
pub fn decode_frame(
    buf: &[u8],
    segment_id: u64,
    limit: u32,
) -> Result<(Section, usize), FrameError> {
    let body = verified_body(buf, segment_id, limit)?;
    let ordinal = le_u32(body, 2);
    let base_ts = i64::from_le_bytes(body[14..22].try_into().expect("eight bytes"));
    let entries_len = le_u32(body, 22) as usize;
    let region = &body[CHECKED_HEAD_LEN..];
    if entries_len > region.len() {
        return Err(FrameError::Shape("entries_len runs past the frame"));
    }
    let (entry_bytes, trailer) = region.split_at(entries_len);
    let (tables, prefixes) = decode_trailer(trailer).map_err(|e| FrameError::Body(Box::new(e)))?;
    let entries = decode_entries(entry_bytes, base_ts, &tables, &prefixes)?;
    Ok((
        Section {
            ordinal,
            segment_id,
            base_ts,
            tables,
            prefixes,
            entries,
        },
        FRAME_PREFIX_LEN + body.len(),
    ))
}

/// One entry of a [`VerifiedFrame`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LazyEntry {
    /// Offset from the frame's first byte.
    pub offset: u32,
    /// Bytes the entry takes, length and check byte included.
    pub len: u32,
    /// Decoded when `len` was within the verifier's decode limit; `None`
    /// otherwise, and decoded from the frame bytes only if asked for.
    pub entry: Option<Entry>,
}

/// A section whose checksum, shape and trailer verified. Its entries' check
/// bytes and table indices verified too; entries over the decode limit were
/// not decoded, so their bytes were never copied out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedFrame {
    /// The section, with `entries` empty.
    pub section: Section,
    /// Bytes the frame takes.
    pub len: usize,
    /// The entries, in offset order.
    pub entries: Vec<LazyEntry>,
}

/// [`decode_frame`] for a bounded reader: the same checks, but an entry
/// longer than `decode_limit` is walked (length, check byte, table index)
/// and not decoded.
pub fn verify_frame(
    buf: &[u8],
    segment_id: u64,
    limit: u32,
    decode_limit: usize,
) -> Result<VerifiedFrame, FrameError> {
    let body = verified_body(buf, segment_id, limit)?;
    let ordinal = le_u32(body, 2);
    let base_ts = i64::from_le_bytes(body[14..22].try_into().expect("eight bytes"));
    let entries_len = le_u32(body, 22) as usize;
    let region = &body[CHECKED_HEAD_LEN..];
    if entries_len > region.len() {
        return Err(FrameError::Shape("entries_len runs past the frame"));
    }
    let (entry_bytes, trailer) = region.split_at(entries_len);
    let body_err = |e| FrameError::Body(Box::new(e));
    let (tables, prefixes) = decode_trailer(trailer).map_err(body_err)?;
    let mut entries = Vec::new();
    let mut at = 0usize;
    while at < entry_bytes.len() {
        let (header, entry_body) = walk_entry(&entry_bytes[at..]).map_err(body_err)?;
        let len = header + entry_body.len();
        let (index, entry) = if len <= decode_limit {
            let (entry, _) =
                decode_entry_in(&entry_bytes[at..], base_ts, &prefixes).map_err(body_err)?;
            (entry.table, Some(entry))
        } else {
            (peek_entry_table(entry_body).map_err(body_err)?, None)
        };
        if !tables.contains(index) {
            return Err(FrameError::UnknownTable { index });
        }
        entries.push(LazyEntry {
            offset: (SECTION_PREFIX_LEN + at) as u32,
            len: len as u32,
            entry,
        });
        at += len;
    }
    Ok(VerifiedFrame {
        section: Section {
            ordinal,
            segment_id,
            base_ts,
            tables,
            prefixes,
            entries: Vec::new(),
        },
        len: FRAME_PREFIX_LEN + body.len(),
        entries,
    })
}

fn decode_entries(
    bytes: &[u8],
    base_ts: i64,
    tables: &TableDict,
    prefixes: &PrefixDict,
) -> Result<Vec<(u32, Entry)>, FrameError> {
    let mut entries = Vec::new();
    let mut at = 0usize;
    while at < bytes.len() {
        let (entry, used) = decode_entry_in(&bytes[at..], base_ts, prefixes)
            .map_err(|e| FrameError::Body(Box::new(e)))?;
        if !tables.contains(entry.table) {
            return Err(FrameError::UnknownTable { index: entry.table });
        }
        let offset = (SECTION_PREFIX_LEN + at) as u32;
        entries.push((offset, entry));
        at += used;
    }
    Ok(entries)
}

fn decode_trailer(bytes: &[u8]) -> Result<(TableDict, PrefixDict), CodecError> {
    let mut r = Reader::new(bytes);
    let tables = decode_trailer_tables(&mut r, bytes.len())?;
    let prefixes = decode_trailer_prefixes(&mut r, bytes.len())?;
    if r.remaining() != 0 {
        return Err(CodecError::TrailingBytes {
            extra: r.remaining(),
        });
    }
    Ok((tables, prefixes))
}

fn decode_trailer_prefixes(r: &mut Reader<'_>, len: usize) -> Result<PrefixDict, CodecError> {
    let count = r.varint("trailer.prefix_count")?;
    // Each record takes at least 17 bytes, so the trailer bounds the count.
    let cap = len / (PREFIX_RECORD_FIXED + 1);
    let count = usize::try_from(count).map_or(cap, |c| c.min(cap));
    let mut records = Vec::with_capacity(count);
    for _ in 0..count {
        let index = r.varint_u32("trailer.prefix_index")?;
        let prefix = u64::from_be_bytes(
            r.bytes(8, "trailer.prefix")?
                .try_into()
                .expect("eight bytes"),
        );
        let base = u64::from_be_bytes(
            r.bytes(8, "trailer.prefix_base")?
                .try_into()
                .expect("eight bytes"),
        );
        records.push(TrailerPrefix {
            index,
            prefix,
            base,
        });
    }
    PrefixDict::from_records(records).ok_or(CodecError::out_of_range(
        "trailer.prefix_index (listed twice)",
        0,
    ))
}

fn decode_trailer_tables(r: &mut Reader<'_>, len: usize) -> Result<TableDict, CodecError> {
    let count = r.varint("trailer.count")?;
    // Each table takes at least three bytes, so the trailer bounds the count.
    let count = usize::try_from(count).map_or(len, |c| c.min(len));
    let mut tables = TableDict::with_capacity(count);
    for _ in 0..count {
        let index = r.varint_u32("trailer.index")?;
        let keyspace = r.lp("trailer.keyspace")?.to_vec();
        let table = r.lp("trailer.table")?.to_vec();
        let fresh = TrailerTable {
            index,
            keyspace,
            table,
        };
        if !tables.insert(fresh, count) {
            return Err(CodecError::out_of_range(
                "trailer.index (listed twice)",
                u64::from(index),
            ));
        }
    }
    Ok(tables)
}

/// Whether `bytes` could be the start of a frame whose write was cut short:
/// a prefix of the sync word, or a sync word and a plausible length that runs
/// past the end. A write that tore leaves exactly this shape.
pub(crate) fn is_torn_frame_start(bytes: &[u8], limit: u32) -> bool {
    is_torn_frame_head(&bytes[..bytes.len().min(8)], bytes.len() as u64, limit)
}

/// [`is_torn_frame_start`] from the run's first (up to) eight bytes and its
/// length, for a reader that does not hold the run.
pub(crate) fn is_torn_frame_head(head: &[u8], run_len: u64, limit: u32) -> bool {
    debug_assert!(head.len() as u64 == run_len.min(8));
    let sync = SYNC.to_le_bytes();
    if head.len() < sync.len() {
        return sync.starts_with(head);
    }
    if head[..4] != sync {
        return false;
    }
    if head.len() < 8 {
        return true;
    }
    let len = le_u32(head, 4);
    (len as usize) >= CHECKED_HEAD_LEN
        && len <= limit
        && FRAME_PREFIX_LEN as u64 + u64::from(len) > run_len
}

/// The entry-region bounds a damaged frame claims, if its prefix is readable.
pub(crate) fn claimed_entries(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.len() < SECTION_PREFIX_LEN || le_u32(bytes, 0) != SYNC {
        return None;
    }
    let entries_len = le_u32(bytes, 34) as usize;
    let end = SECTION_PREFIX_LEN
        .saturating_add(entries_len)
        .min(bytes.len());
    Some(&bytes[SECTION_PREFIX_LEN..end])
}

/// Base timestamp a damaged frame claims; only meaningful with
/// [`claimed_entries`].
pub(crate) fn claimed_base_ts(bytes: &[u8]) -> Option<i64> {
    (bytes.len() >= SECTION_PREFIX_LEN)
        .then(|| i64::from_le_bytes(bytes[26..34].try_into().expect("eight bytes")))
}

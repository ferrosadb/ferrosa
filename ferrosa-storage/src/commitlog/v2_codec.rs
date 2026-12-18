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

//! Module: The commit log v2 codec: entries, sections and fnf frames, as pure functions.
//! Correctness: Every section the scan yields verified its CRC32C and names this segment;
//! every input byte is in a yielded frame or in quarantine; entries round-trip.
//! Last revised: 2026-12-12
//! Last changed: First version (commit log on fnf framing, step P1).
//!
//! This module has no atomics, no `unsafe` and no I/O (decision D5), so it can
//! be extracted to Lean and proved against
//! `specs/lean4/Ferrosa/Storage/CommitLogFrame.lean`. The engine side (CAS
//! allocation, the slot table, the flusher, quarantine files) lives in
//! `segment.rs` and `reader.rs` and calls in here.
//!
//! # Section (one fnf frame), little-endian
//!
//! ```text
//! [0..4)    sync: u32 = 0x464E4601          (fnf's sync word)
//! [4..8)    len: u32                        (bytes after the checksum)
//! [8..12)   crc32c of the `len` bytes that follow
//! [12]      kind: u8 = 3 (LOG)
//! [13]      flags: u8 = 0                   (reserved, must be zero)
//! [14..18)  seq: u32                        (the section's ordinal in the segment)
//! [18..26)  head_off: u64                   (the segment id)
//! [26..34)  base_ts: i64                    (timestamp base of the entries, µs)
//! [34..38)  entries_len: u32
//! [38..)    entries, then the trailer (table dictionary)
//! ```
//!
//! The checksum covers the frame head as in every fnf frame, so the ordinal and
//! the segment id are under it: a frame copied from another segment fails.
//!
//! # Entry
//!
//! ```text
//! len     varint   bytes of the body
//! check   u8       low 8 bits of crc32c(len bytes ++ body)
//! body:   flags u8 | table varint | [mutation_id 16 B] | key (varint len + bytes)
//!         | ts (zigzag varint, delta from base_ts) | [row count varint] | rows
//! row:    clustering (varint len + bytes) | [row meta] | cell count varint | cells
//! cell:   column varint | cell flags u8 | [value varint len + bytes]
//!         | [own ts delta] | [ttl] | [local deletion time] | [path varint len + bytes]
//! ```
//!
//! The check byte only helps salvage find entry boundaries in a section whose
//! checksum failed (decisions D1, D3); replay trusts the section checksum alone.
//!
//! # Trailer
//!
//! `count varint`, then per table `index varint | keyspace (lp) | table (lp)`.
//! It names every table index the section's entries use (decision D6).

mod crc;
mod entry;
mod frame;
mod scan;

#[cfg(test)]
mod tests;

pub use crc::crc32c_combine;
#[doc(hidden)]
pub use crc::entry_crc_variants;
pub use entry::{decode_entry, decode_entry_in};
pub(crate) use entry::{encode_entry, stage_entry, stage_variants, Staged, STAGE_MAX};
pub use entry::{
    entry_size, rows_are_non_idempotent, CellView, Entry, EntryCell, EntryHead, EntryKind,
    EntryRow, EntrySize, IdDict, RowSource, DEFAULT_LIVENESS_TTL, NO_DELETION,
    NO_LOCAL_DELETION_TIME,
};
pub use frame::{
    decode_frame, encode_frame_prefix, encode_section, encode_trailer, trailer_len, verify_frame,
    EntryCrc, FrameError, LazyEntry, PrefixDict, Section, SectionCrc, SectionHead, TableDict,
    TrailerPrefix, TrailerTable, VerifiedFrame, FRAME_HEAD_LEN, FRAME_PREFIX_LEN, KIND_LOG,
    SECTION_PREFIX_LEN, SYNC,
};
pub(crate) use frame::{is_torn_frame_head, prefix_record_len};
pub use scan::{salvage_walk, scan, Piece, SalvagedEntry};

/// Encodes one entry into `out` (exactly `size.total` bytes from
/// [`entry_size`]) and returns its slot value's contents. Public for the
/// microbenchmarks and tools; the engine calls the crate-private path.
pub fn encode_entry_into<R: RowSource>(
    out: &mut [u8],
    size: EntrySize,
    head: &EntryHead<'_>,
    base_ts: i64,
    rows: &[R],
) -> EntryCrc {
    encode_entry(out, size, head, base_ts, rows)
}

/// Why bytes do not decode as a v2 entry or section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecError {
    /// The bytes end inside a field.
    Truncated {
        /// The field being read.
        field: &'static str,
    },
    /// A varint runs past ten bytes or past `u64`.
    VarintOverflow {
        /// The field being read.
        field: &'static str,
    },
    /// A decoded number does not fit its field. Boxed so the error stays at
    /// 24 bytes (`clippy.toml`, `large-error-threshold`).
    OutOfRange(Box<FieldValue>),
    /// Reserved flag bits are set.
    ReservedBits {
        /// The flags byte.
        field: &'static str,
        /// Its value.
        value: u8,
    },
    /// The entry kind is not one this reader knows.
    UnknownKind(u8),
    /// The entry's check byte does not match its length and body.
    CheckByte {
        /// The byte stored.
        stored: u8,
        /// The byte computed.
        computed: u8,
    },
    /// The entry body has bytes left after its last field.
    TrailingBytes {
        /// How many.
        extra: usize,
    },
    /// A counter increment or list append with a zero `mutation_id`: replay
    /// could apply it twice (decision D2). Refused, never written.
    NonIdempotentWithoutId,
    /// The entry's stored non-idempotent flag disagrees with its cells: the
    /// flag is derived from the cells (a list-path rebind cell), so a
    /// disagreement is corruption. `flagged` is the stored flag.
    NonIdempotentFlagMismatch {
        /// The flag as stored.
        flagged: bool,
    },
    /// A field is longer than the format can describe; `value` is its length.
    TooLong(Box<FieldValue>),
    /// An id that is not structured (zero, UUIDv4, a constant) was handed to the encoder as a
    /// dictionary id; it is stored whole instead (decision D8). Refused, never written.
    ForeignIdInDictionary,
    /// A dictionary id names a prefix record the section's trailer does not list (FMEA CF-14).
    UnknownIdPrefix {
        /// The record index the entry names.
        index: u32,
    },
    /// A dictionary id's counter delta lands outside the 64-bit counter field: refused, never
    /// wrapped (FMEA CF-15).
    IdDeltaOutOfRange {
        /// The record index the entry names.
        index: u32,
    },
}

/// A field and the number found in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldValue {
    /// The field.
    pub field: &'static str,
    /// The number.
    pub value: u64,
}

impl CodecError {
    pub(crate) fn out_of_range(field: &'static str, value: u64) -> Self {
        Self::OutOfRange(Box::new(FieldValue { field, value }))
    }

    pub(crate) fn too_long(field: &'static str, len: usize) -> Self {
        Self::TooLong(Box::new(FieldValue {
            field,
            value: len as u64,
        }))
    }
}

impl std::fmt::Display for CodecError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Truncated { field } => write!(f, "commit-log v2: bytes end inside {field}"),
            Self::VarintOverflow { field } => {
                write!(f, "commit-log v2: varint for {field} overflows u64")
            }
            Self::OutOfRange(fv) => write!(
                f,
                "commit-log v2: {} = {} does not fit its field",
                fv.field, fv.value
            ),
            Self::ReservedBits { field, value } => {
                write!(
                    f,
                    "commit-log v2: reserved bits set in {field} ({value:#04x})"
                )
            }
            Self::UnknownKind(kind) => write!(f, "commit-log v2: unknown entry kind {kind}"),
            Self::CheckByte { stored, computed } => write!(
                f,
                "commit-log v2: entry check byte {stored:#04x}, computed {computed:#04x}"
            ),
            Self::TrailingBytes { extra } => {
                write!(
                    f,
                    "commit-log v2: {extra} bytes after the entry's last field"
                )
            }
            Self::NonIdempotentWithoutId => write!(
                f,
                "commit-log v2: a non-idempotent mutation (counter increment or list append) \
                 needs a non-zero mutation_id; refusing to log it"
            ),
            Self::NonIdempotentFlagMismatch { flagged } => write!(
                f,
                "commit-log v2: entry stores non_idempotent = {flagged} but its cells say {}; \
                 the entry is corrupt",
                !flagged
            ),
            Self::TooLong(fv) => write!(
                f,
                "commit-log v2: {} of {} bytes exceeds the format's limit",
                fv.field, fv.value
            ),
            Self::ForeignIdInDictionary => write!(
                f,
                "commit-log v2: only a structured (UUIDv8) mutation id can be stored through the \
                 prefix dictionary; this one must be stored whole"
            ),
            Self::UnknownIdPrefix { index } => write!(
                f,
                "commit-log v2: entry names id prefix record {index}, which the section's \
                 trailer does not list"
            ),
            Self::IdDeltaOutOfRange { index } => write!(
                f,
                "commit-log v2: entry's counter delta from id prefix record {index} lands \
                 outside the 64-bit counter field"
            ),
        }
    }
}

impl std::error::Error for CodecError {}

/// Bytes a LEB128 varint of `v` takes: 1 to 10.
#[inline]
pub fn varint_len(v: u64) -> usize {
    // 7 bits a byte; `| 1` makes zero one byte.
    (64 - (v | 1).leading_zeros() as usize).div_ceil(7)
}

/// Zigzag: small magnitudes of either sign map to small numbers. A bijection
/// between `i64` and `u64`.
#[inline]
pub fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

/// Inverse of [`zigzag`].
#[inline]
pub fn unzigzag(u: u64) -> i64 {
    ((u >> 1) as i64) ^ -((u & 1) as i64)
}

/// A timestamp as a zigzag delta from a base. Wrapping arithmetic makes the
/// pair total over the whole `i64` range (FMEA CF-7): no delta overflows.
#[inline]
pub fn ts_delta(ts: i64, base: i64) -> u64 {
    zigzag(ts.wrapping_sub(base))
}

/// Inverse of [`ts_delta`].
#[inline]
pub fn ts_from_delta(delta: u64, base: i64) -> i64 {
    base.wrapping_add(unzigzag(delta))
}

/// Where an encoder puts its fields. One encoding function drives both the
/// [`Counter`] (sizing) and the [`Writer`] (bytes), so the size computed before
/// allocation is the size written, by construction.
pub(crate) trait Sink {
    fn u8(&mut self, v: u8);
    fn bytes(&mut self, v: &[u8]);
    fn varint(&mut self, v: u64);
    /// A varint length then the bytes.
    fn lp(&mut self, v: &[u8]) {
        self.varint(v.len() as u64);
        self.bytes(v);
    }
}

/// Counts the bytes an encoding would take.
#[derive(Default)]
pub(crate) struct Counter(pub(crate) usize);

impl Sink for Counter {
    fn u8(&mut self, _: u8) {
        self.0 += 1;
    }
    fn bytes(&mut self, v: &[u8]) {
        self.0 += v.len();
    }
    fn varint(&mut self, v: u64) {
        self.0 += varint_len(v);
    }
}

/// Writes into a buffer sized exactly by a [`Counter`] pass. Running past the
/// end is a sizing bug, so it panics.
pub(crate) struct Writer<'a> {
    buf: &'a mut [u8],
    pos: usize,
}

impl<'a> Writer<'a> {
    pub(crate) fn new(buf: &'a mut [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn pos(&self) -> usize {
        self.pos
    }
}

impl Sink for Writer<'_> {
    fn u8(&mut self, v: u8) {
        self.buf[self.pos] = v;
        self.pos += 1;
    }

    fn bytes(&mut self, v: &[u8]) {
        self.buf[self.pos..self.pos + v.len()].copy_from_slice(v);
        self.pos += v.len();
    }

    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.u8((v as u8) | 0x80);
            v >>= 7;
        }
        self.u8(v as u8);
    }
}

/// Appends to a buffer up to a cap and counts every byte. Once a field does
/// not fit, nothing more is written (fields are sequential, so a later one
/// would land at the wrong place) and only the count goes on.
pub(crate) struct Spill<'a> {
    buf: &'a mut Vec<u8>,
    cap: usize,
    len: usize,
}

impl<'a> Spill<'a> {
    /// Appends after what `buf` already holds; the cap counts those bytes.
    pub(crate) fn new(buf: &'a mut Vec<u8>, cap: usize) -> Self {
        let len = buf.len();
        Self { buf, cap, len }
    }

    /// `(bytes counted, whether every one of them was written)`.
    pub(crate) fn finish(self) -> (usize, bool) {
        let whole = self.len <= self.cap;
        debug_assert!(!whole || self.buf.len() == self.len);
        (self.len, whole)
    }

    #[inline]
    fn fits(&self, n: usize) -> bool {
        self.len + n <= self.cap
    }
}

impl Sink for Spill<'_> {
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
        let n = varint_len(v);
        if self.fits(n) {
            Sink::varint(&mut *self.buf, v);
        }
        self.len += n;
    }
}

impl Sink for Vec<u8> {
    fn u8(&mut self, v: u8) {
        self.push(v);
    }
    fn bytes(&mut self, v: &[u8]) {
        self.extend_from_slice(v);
    }
    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.push(v as u8);
    }
}

/// Reads fields from a byte slice, failing (never panicking) on short input.
pub(crate) struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn pos(&self) -> usize {
        self.pos
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    pub(crate) fn u8(&mut self, field: &'static str) -> Result<u8, CodecError> {
        let v = *self
            .buf
            .get(self.pos)
            .ok_or(CodecError::Truncated { field })?;
        self.pos += 1;
        Ok(v)
    }

    pub(crate) fn bytes(&mut self, n: usize, field: &'static str) -> Result<&'a [u8], CodecError> {
        let end = self
            .pos
            .checked_add(n)
            .filter(|end| *end <= self.buf.len())
            .ok_or(CodecError::Truncated { field })?;
        let v = &self.buf[self.pos..end];
        self.pos = end;
        Ok(v)
    }

    pub(crate) fn varint(&mut self, field: &'static str) -> Result<u64, CodecError> {
        let mut v = 0u64;
        for i in 0..10 {
            let b = self.u8(field)?;
            let bits = u64::from(b & 0x7F);
            if i == 9 && bits > 1 {
                return Err(CodecError::VarintOverflow { field });
            }
            v |= bits << (7 * i);
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(CodecError::VarintOverflow { field })
    }

    /// A varint that must fit `u32`.
    pub(crate) fn varint_u32(&mut self, field: &'static str) -> Result<u32, CodecError> {
        let v = self.varint(field)?;
        u32::try_from(v).map_err(|_| CodecError::out_of_range(field, v))
    }

    /// A varint length then that many bytes.
    pub(crate) fn lp(&mut self, field: &'static str) -> Result<&'a [u8], CodecError> {
        let len = self.varint(field)?;
        let len = usize::try_from(len).map_err(|_| CodecError::out_of_range(field, len))?;
        self.bytes(len, field)
    }
}

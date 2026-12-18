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

//! Module: `fnf` (Ferrosa native format) framing: header, footer, frame chain and scan.
//! Correctness: No byte is handed to a caller as a frame, header or footer before its CRC32C passes.
//! Last revised: 2026-12-12
//! Last changed: The writer and reader can produce and read fnf data files (framer, slot directory).
//!
//! This is the data file of the format proposed in ADR-022
//! (`specs/decisions/022-ferrosa-native-sstable-format.md`), version 1:
//!
//! - **What a frame holds.** The bytes of a partition in the BTI encoding,
//!   split into bounded frames. The hand-rolled body of ADR-022 (meta block,
//!   cells, value arena) is not built, so the partition index, row index,
//!   filter and statistics components are the same as for a BTI table.
//! - **How a position is found.** [`directory`] maps a position in the
//!   partition stream to the frame that holds it; [`framer`] writes the
//!   frames, the directory and the footer.
//! - **Compression.** [`pack`] compresses each frame body with the table's
//!   codec; the header names the codec.
//! - **What is missing.** The hand-rolled body, encryption, integrity
//!   evidence and ranged reads against object storage. A table selects the
//!   format with `sstable_format = 'fnf'`; BTI is the default.
//!
//! All integers are little-endian. The format version is 1 and is a preview:
//! it may change, and a file written now may need rewriting (by compaction
//! with `sstable_format = 'bti'`) before a later version reads it.
//!
//! Formal model: `specs/lean4/Ferrosa/Storage/Format.lean` (framing, scan,
//! file states, resynchronisation) and `ObjectFormat.lean` (frame chain).

pub mod chain;
pub mod directory;
pub mod footer;
pub mod frame;
pub mod framer;
pub mod header;
pub mod pack;
pub mod scan;

use std::fmt;

/// First eight bytes of every `fnf` data file.
pub const HEADER_MAGIC: [u8; 8] = *b"FRSSTB01";

/// First eight bytes of an `fnf` footer. Distinct from the header's so that one
/// cannot be read as the other.
pub const FOOTER_MAGIC: [u8; 8] = *b"FRSSTF01";

/// The one format version this code reads and writes.
pub const VERSION: u16 = 1;

/// Which on-disk format a data file is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SstableFormat {
    /// Cassandra's BTI format. It has no magic, so it is "anything that is not fnf".
    #[default]
    Bti,
    /// Ferrosa native format.
    Fnf,
}

impl SstableFormat {
    /// The format an option value names: `bti` or `fnf`, in any case, with
    /// surrounding space ignored. `None` for anything else.
    pub fn parse(name: &str) -> Option<Self> {
        let name = name.trim();
        if name.eq_ignore_ascii_case("bti") {
            Some(Self::Bti)
        } else if name.eq_ignore_ascii_case("fnf") {
            Some(Self::Fnf)
        } else {
            None
        }
    }

    /// The name [`Self::parse`] accepts for this format.
    pub fn name(self) -> &'static str {
        match self {
            Self::Bti => "bti",
            Self::Fnf => "fnf",
        }
    }
}

/// Decides the format from the first bytes of a data file.
///
/// A file shorter than the magic is not `fnf`. This only selects a reader; the
/// `fnf` reader still verifies the whole header before it trusts anything.
pub fn sniff_format(head: &[u8]) -> SstableFormat {
    match head.get(..HEADER_MAGIC.len()) {
        Some(magic) if magic == HEADER_MAGIC => SstableFormat::Fnf,
        _ => SstableFormat::Bti,
    }
}

/// Why a piece of an `fnf` file was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FnfError {
    /// Fewer bytes are present than the structure needs.
    Truncated { need: u64, have: u64 },
    /// The magic is not the one this structure starts with.
    BadMagic,
    /// The header names a format version this code does not read.
    UnsupportedVersion(u16),
    /// A header or footer checksum does not match its bytes.
    ChecksumMismatch {
        what: &'static str,
        stored: u32,
        computed: u32,
    },
    /// A reserved field is not zero. It was written by something newer, or is damaged.
    ReservedNotZero { what: &'static str },
    /// The four bytes at a frame boundary are not the sync word.
    FrameSync { offset: u64 },
    /// A frame's length is below the frame head or above the caller's limit.
    FrameLength { offset: u64, len: u64, limit: u32 },
    /// A frame's checksum does not match its bytes.
    FrameChecksum {
        offset: u64,
        stored: u32,
        computed: u32,
    },
    /// A frame's kind, flags, position or back-pointer cannot occur in a written file.
    FrameShape { offset: u64, why: &'static str },
    /// A chain was given no frames.
    ChainEmpty,
    /// A chain does not start with its head frame.
    ChainNotAtHead,
    /// A frame is missing from the middle of a chain.
    ChainGap { expected: u32, found: u32 },
    /// A chain ends without a frame marked last.
    ChainNoLast,
    /// Frames follow the frame marked last.
    ChainPastLast,
    /// A frame was appended at a position its chain does not allow.
    ChainMisuse { why: &'static str },
    /// The slot directory does not describe the file it is stored in.
    Directory { why: &'static str },
}

impl fmt::Display for FnfError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated { need, have } => {
                write!(f, "fnf: truncated: need {need} bytes, have {have}")
            }
            Self::BadMagic => write!(f, "fnf: bad magic"),
            Self::UnsupportedVersion(v) => write!(f, "fnf: unsupported format version {v}"),
            Self::ChecksumMismatch {
                what,
                stored,
                computed,
            } => write!(
                f,
                "fnf: {what} checksum mismatch: stored {stored:#010x}, computed {computed:#010x}"
            ),
            Self::ReservedNotZero { what } => write!(f, "fnf: reserved field in {what} is not zero"),
            Self::FrameSync { offset } => write!(f, "fnf: no sync word at offset {offset}"),
            Self::FrameLength { offset, len, limit } => write!(
                f,
                "fnf: frame at offset {offset} has length {len}, outside the limit {limit}"
            ),
            Self::FrameChecksum {
                offset,
                stored,
                computed,
            } => write!(
                f,
                "fnf: frame at offset {offset} checksum mismatch: stored {stored:#010x}, computed {computed:#010x}"
            ),
            Self::FrameShape { offset, why } => {
                write!(f, "fnf: frame at offset {offset} is malformed: {why}")
            }
            Self::ChainEmpty => write!(f, "fnf: a partition chain has no frames"),
            Self::ChainNotAtHead => write!(f, "fnf: a partition chain does not start at its head"),
            Self::ChainGap { expected, found } => write!(
                f,
                "fnf: a partition chain is missing a frame: expected position {expected}, found {found}"
            ),
            Self::ChainNoLast => write!(f, "fnf: a partition chain has no last frame"),
            Self::ChainPastLast => write!(f, "fnf: frames follow the last frame of a chain"),
            Self::ChainMisuse { why } => write!(f, "fnf: chain writer misuse: {why}"),
            Self::Directory { why } => write!(f, "fnf: slot directory refused: {why}"),
        }
    }
}

impl std::error::Error for FnfError {}

impl From<FnfError> for ferrosa_common::Error {
    fn from(e: FnfError) -> Self {
        match e {
            FnfError::ChecksumMismatch {
                stored, computed, ..
            }
            | FnfError::FrameChecksum {
                stored, computed, ..
            } => ferrosa_common::error::ErrorKind::ChecksumMismatch {
                expected: stored,
                actual: computed,
            }
            .into(),
            FnfError::UnsupportedVersion(v) => {
                Self::UnsupportedVersion(format!("fnf format version {v}"))
            }
            other => Self::InvalidFormat(other.to_string()),
        }
    }
}

/// Reads a little-endian `u16` at `at`. The caller has checked the length.
pub(crate) fn le_u16(buf: &[u8], at: usize) -> u16 {
    let mut b = [0u8; 2];
    b.copy_from_slice(&buf[at..at + 2]);
    u16::from_le_bytes(b)
}

/// Reads a little-endian `u32` at `at`. The caller has checked the length.
pub(crate) fn le_u32(buf: &[u8], at: usize) -> u32 {
    let mut b = [0u8; 4];
    b.copy_from_slice(&buf[at..at + 4]);
    u32::from_le_bytes(b)
}

/// Reads a little-endian `u64` at `at`. The caller has checked the length.
pub(crate) fn le_u64(buf: &[u8], at: usize) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&buf[at..at + 8]);
    u64::from_le_bytes(b)
}

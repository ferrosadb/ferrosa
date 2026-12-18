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

//! Module: One `fnf` frame: sync word, length, CRC32C, frame head and an opaque body.
//! Correctness: A frame decodes only if its sync word, bounded length, CRC32C and shape all hold.
//! Last revised: 2026-12-11
//! Last changed: First version.
//!
//! ```text
//! [0..4)    sync: u32 = 0x464E4601
//! [4..8)    len: u32                   (bytes after the checksum: frame head + body)
//! [8..12)   crc32c of the `len` bytes that follow: u32
//! [12]      kind: u8                   (1 = HEAD, 2 = CONT)
//! [13]      flags: u8                  (bit 0 = LAST, bit 1 = PACKED; other bits must be zero)
//! [14..18)  seq: u32                   (position in the partition's chain, from 0)
//! [18..26)  head_off: u64              (file offset of the chain's HEAD; 0 in the HEAD)
//! [26..)    body
//! ```
//!
//! `len` is bounded by a limit the *reader* supplies. A length read from a file
//! never sizes an allocation or a read on its own (threat T-13 in
//! `specs/proposed/fnf-format/threat-model.md`).
//!
//! Model: `Format.Frame.verified`, `Format.Candidate.accepted`.

use super::{le_u32, le_u64, FnfError};

/// The four bytes every frame starts with. `Format.syncWord` in the Lean model.
pub const SYNC: u32 = 0x464E_4601;

/// Bytes before the checksummed region: sync, length, checksum.
pub const FRAME_PREFIX_LEN: usize = 12;

/// Bytes of the frame head inside the checksummed region.
pub const FRAME_HEAD_LEN: usize = 14;

/// Bytes a frame adds to its body.
pub const FRAME_OVERHEAD: usize = FRAME_PREFIX_LEN + FRAME_HEAD_LEN;

const FLAG_LAST: u8 = 0x01;
/// The body is compressed with the file's codec (`fnf::pack`).
const FLAG_PACKED: u8 = 0x02;
const KIND_HEAD: u8 = 1;
const KIND_CONT: u8 = 2;

/// Whether a frame starts a partition or continues one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameKind {
    /// First frame of a partition's chain.
    Head,
    /// A later frame of a partition's chain.
    Cont,
}

/// The fields of a frame that place it in its partition's chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHead {
    /// Whether this frame starts the chain.
    pub kind: FrameKind,
    /// Whether this frame ends the chain.
    pub last: bool,
    /// Whether the body is compressed with the file's codec.
    pub packed: bool,
    /// Position in the chain, from 0.
    pub seq: u32,
    /// File offset of the chain's head frame. Zero in the head frame itself.
    pub head_off: u64,
}

/// A verified frame, borrowing its body from the buffer it was decoded from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameRef<'a> {
    /// File offset the frame was decoded at.
    pub offset: u64,
    /// The frame's place in its chain.
    pub head: FrameHead,
    /// The frame's body.
    pub body: &'a [u8],
    /// Bytes the whole frame occupies, including [`FRAME_OVERHEAD`].
    pub total_len: usize,
}

impl FrameHead {
    /// Checks the rules that hold for any frame wherever it sits.
    fn check_shape(&self, offset: u64) -> Result<(), FnfError> {
        let why = match self.kind {
            FrameKind::Head if self.seq != 0 => "a head frame is not at position 0",
            FrameKind::Head if self.head_off != 0 => "a head frame carries a back-pointer",
            FrameKind::Cont if self.seq == 0 => "a continuation frame is at position 0",
            _ => return Ok(()),
        };
        Err(FnfError::FrameShape { offset, why })
    }
}

/// Appends one frame to `out`. On error nothing is appended.
///
/// `ceiling` bounds the frame's `len` field (frame head plus body).
pub fn encode_frame(
    head: &FrameHead,
    body: &[u8],
    ceiling: u32,
    out: &mut Vec<u8>,
) -> Result<(), FnfError> {
    head.check_shape(0)?;
    let len = FRAME_HEAD_LEN as u64 + body.len() as u64;
    if len > u64::from(ceiling) {
        return Err(FnfError::FrameLength {
            offset: 0,
            len,
            limit: ceiling,
        });
    }
    let mut frame_head = [0u8; FRAME_HEAD_LEN];
    frame_head[0] = match head.kind {
        FrameKind::Head => KIND_HEAD,
        FrameKind::Cont => KIND_CONT,
    };
    frame_head[1] =
        if head.last { FLAG_LAST } else { 0 } | if head.packed { FLAG_PACKED } else { 0 };
    frame_head[2..6].copy_from_slice(&head.seq.to_le_bytes());
    frame_head[6..14].copy_from_slice(&head.head_off.to_le_bytes());
    let crc = crc32c::crc32c_append(crc32c::crc32c(&frame_head), body);

    out.reserve(FRAME_OVERHEAD + body.len());
    out.extend_from_slice(&SYNC.to_le_bytes());
    // `len` fits: it is at most `ceiling`, a u32.
    out.extend_from_slice(&(len as u32).to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&frame_head);
    out.extend_from_slice(body);
    Ok(())
}

/// Decodes and verifies the frame that starts at `buf[0]`, which sits at file
/// offset `offset`. `limit` is the largest `len` the reader accepts.
///
/// Checks run cheapest first, and the length is bounded by `limit` before any
/// byte past the prefix is looked at.
pub fn decode_frame(buf: &[u8], offset: u64, limit: u32) -> Result<FrameRef<'_>, FnfError> {
    let Some(prefix) = buf.get(..FRAME_PREFIX_LEN) else {
        return Err(FnfError::Truncated {
            need: FRAME_PREFIX_LEN as u64,
            have: buf.len() as u64,
        });
    };
    if le_u32(prefix, 0) != SYNC {
        return Err(FnfError::FrameSync { offset });
    }
    let len = le_u32(prefix, 4);
    if (len as usize) < FRAME_HEAD_LEN || len > limit {
        return Err(FnfError::FrameLength {
            offset,
            len: u64::from(len),
            limit,
        });
    }
    let total_len = FRAME_PREFIX_LEN + len as usize;
    let Some(checked) = buf.get(FRAME_PREFIX_LEN..total_len) else {
        return Err(FnfError::Truncated {
            need: total_len as u64,
            have: buf.len() as u64,
        });
    };
    let stored = le_u32(prefix, 8);
    let computed = crc32c::crc32c(checked);
    if stored != computed {
        return Err(FnfError::FrameChecksum {
            offset,
            stored,
            computed,
        });
    }
    let head = decode_head(checked, offset)?;
    Ok(FrameRef {
        offset,
        head,
        body: &checked[FRAME_HEAD_LEN..],
        total_len,
    })
}

/// Decodes the frame head from bytes whose checksum has already passed.
fn decode_head(checked: &[u8], offset: u64) -> Result<FrameHead, FnfError> {
    debug_assert!(checked.len() >= FRAME_HEAD_LEN);
    let kind = match checked[0] {
        KIND_HEAD => FrameKind::Head,
        KIND_CONT => FrameKind::Cont,
        _ => {
            return Err(FnfError::FrameShape {
                offset,
                why: "unknown frame kind",
            })
        }
    };
    let flags = checked[1];
    if flags & !(FLAG_LAST | FLAG_PACKED) != 0 {
        return Err(FnfError::FrameShape {
            offset,
            why: "unknown frame flags",
        });
    }
    let head = FrameHead {
        kind,
        last: flags & FLAG_LAST != 0,
        packed: flags & FLAG_PACKED != 0,
        seq: le_u32(checked, 2),
        head_off: le_u64(checked, 6),
    };
    head.check_shape(offset)?;
    if head.kind == FrameKind::Cont && head.head_off >= offset {
        return Err(FnfError::FrameShape {
            offset,
            why: "a continuation frame points at or past itself",
        });
    }
    Ok(head)
}

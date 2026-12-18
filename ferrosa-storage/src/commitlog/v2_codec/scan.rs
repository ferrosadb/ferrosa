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

//! Replay's scan over a segment's sections: take every verified frame, put
//! everything else in quarantine, and resynchronize on the next sync word.
//! Model: `CommitLogFrame.scan`.
//!
//! The model moves one word at a time; this scan jumps from a failed
//! candidate to the next sync word, which is the same walk, because a frame
//! can only start at a sync word. Consecutive quarantined bytes are reported
//! as one run.

use super::entry::walk_entry;
use super::frame::{
    claimed_base_ts, claimed_entries, decode_frame, is_torn_frame_start, FrameError, Section,
    SECTION_PREFIX_LEN, SYNC,
};

/// One run of the scanned bytes. Concatenating every piece's range gives the
/// input back exactly (`CommitLogFrame.scan_preserves_bytes`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Piece {
    /// A verified section, applied by replay.
    Frame {
        /// Offset of the frame in the scanned bytes.
        offset: usize,
        /// Bytes the frame takes.
        len: usize,
        /// The decoded section.
        section: Section,
    },
    /// Bytes that are not a verified section: quarantined, never applied.
    Junk {
        /// Offset of the run.
        offset: usize,
        /// Bytes in the run.
        len: usize,
        /// Why the run's first byte did not start a verified frame.
        reason: FrameError,
    },
    /// The last bytes are the start of a frame whose write was cut short (a
    /// crash during a write never acknowledged, or a tail still being
    /// written). Not applied; the reader decides whether to wait or report.
    IncompleteTail {
        /// Offset of the tail.
        offset: usize,
        /// Bytes in the tail.
        len: usize,
    },
    /// The last bytes are all zero: space reserved and never written.
    Unwritten {
        /// Offset of the zeros.
        offset: usize,
        /// Bytes of zeros.
        len: usize,
    },
}

impl Piece {
    /// The byte range the piece covers.
    pub fn range(&self) -> std::ops::Range<usize> {
        let (offset, len) = match self {
            Self::Frame { offset, len, .. }
            | Self::Junk { offset, len, .. }
            | Self::IncompleteTail { offset, len }
            | Self::Unwritten { offset, len } => (*offset, *len),
        };
        offset..offset + len
    }
}

/// The next offset at or after `from` where the sync word starts.
fn next_sync(buf: &[u8], from: usize) -> Option<usize> {
    let sync = SYNC.to_le_bytes();
    buf.get(from..)?
        .windows(sync.len())
        .position(|w| w == sync)
        .map(|p| from + p)
}

/// Scans `buf`, the bytes of segment `segment_id` after its descriptor, into
/// pieces. `limit` is the largest frame length accepted (the segment size).
pub fn scan(buf: &[u8], segment_id: u64, limit: u32) -> Vec<Piece> {
    let mut pieces = Vec::new();
    let mut junk: Option<(usize, FrameError)> = None;
    let mut at = 0usize;
    while at < buf.len() {
        match decode_frame(&buf[at..], segment_id, limit) {
            Ok((section, len)) => {
                if let Some((start, reason)) = junk.take() {
                    pieces.push(Piece::Junk {
                        offset: start,
                        len: at - start,
                        reason,
                    });
                }
                pieces.push(Piece::Frame {
                    offset: at,
                    len,
                    section,
                });
                at += len;
            }
            Err(reason) => {
                junk.get_or_insert((at, reason));
                at = next_sync(buf, at + 1).unwrap_or(buf.len());
            }
        }
    }
    if let Some((start, reason)) = junk {
        pieces.push(terminal_run(buf, start, reason, limit));
    }
    pieces
}

/// Classifies the run that reaches the end of the bytes.
fn terminal_run(buf: &[u8], start: usize, reason: FrameError, limit: u32) -> Piece {
    let len = buf.len() - start;
    let tail = &buf[start..];
    if tail.iter().all(|b| *b == 0) {
        Piece::Unwritten { offset: start, len }
    } else if is_torn_frame_start(tail, limit) {
        Piece::IncompleteTail { offset: start, len }
    } else {
        Piece::Junk {
            offset: start,
            len,
            reason,
        }
    }
}

/// An entry the one-byte checks can still walk inside quarantined bytes.
/// Listed in the quarantine report; never applied by replay (decision D3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SalvagedEntry {
    /// Offset from the start of the quarantined run.
    pub offset: usize,
    /// Bytes the entry takes.
    pub len: usize,
}

/// Walks the entries of a quarantined run by length and check byte, from the
/// start of the frame it claims to be, stopping at the first that fails.
/// Returns the walked entries and the base timestamp the frame claims.
pub fn salvage_walk(run: &[u8]) -> (Vec<SalvagedEntry>, Option<i64>) {
    let Some(region) = claimed_entries(run) else {
        return (Vec::new(), None);
    };
    let mut walked = Vec::new();
    let mut at = 0usize;
    while at < region.len() {
        match walk_entry(&region[at..]) {
            Ok((header, body)) => {
                let len = header + body.len();
                walked.push(SalvagedEntry {
                    offset: SECTION_PREFIX_LEN + at,
                    len,
                });
                at += len;
            }
            Err(_) => break,
        }
    }
    (walked, claimed_base_ts(run))
}

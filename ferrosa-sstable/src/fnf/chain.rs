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

//! Module: A partition as a chain of bounded `fnf` frames: the writer and the reader's check.
//! Correctness: A chain with a missing frame or no last frame is refused, never read as shorter.
//! Last revised: 2026-12-13
//! Last changed: `ChainState` checks the chain one frame at a time, for readers that start mid-file.
//!
//! A partition is one or more frames written back to back. The writer holds one
//! frame at a time, so its memory does not grow with the partition. The reader
//! refuses a chain that does not start at its head, has a gap, or has no last
//! frame: rows missing because a frame is gone must be reported, since a lost
//! frame can hold a tombstone (ADR-022, "Frame chain").
//!
//! Model: `ObjectFormat.mkChain`, `wellFormed`, `reassemble`.

use super::frame::{encode_frame, FrameHead, FrameKind, FrameRef, FRAME_HEAD_LEN};
use super::FnfError;

/// The chain being written, if a partition is open.
#[derive(Debug, Clone, Copy)]
struct OpenChain {
    head_off: u64,
    next_seq: u32,
}

/// Where a reader stands in the partition chains at a frame boundary.
///
/// A reader that walks frames one at a time, possibly starting in the middle
/// of a file, carries this from frame to frame with [`ChainState::advance`].
/// The directory stores it at each slot's first frame, so a slot read on its
/// own is checked against the slots on either side of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainState {
    /// Between partitions: the next frame must be a head.
    Closed,
    /// Inside the partition whose head frame is at `head_off`: the next frame
    /// must be its continuation at position `next_seq`.
    Open {
        /// File offset of the partition's head frame.
        head_off: u64,
        /// Chain position the next frame must carry.
        next_seq: u32,
    },
}

impl ChainState {
    /// The head the next frame written from this state carries.
    pub fn next_head(self, last: bool, packed: bool) -> FrameHead {
        match self {
            Self::Closed => FrameHead {
                kind: FrameKind::Head,
                last,
                packed,
                seq: 0,
                head_off: 0,
            },
            Self::Open { head_off, next_seq } => FrameHead {
                kind: FrameKind::Cont,
                last,
                packed,
                seq: next_seq,
                head_off,
            },
        }
    }

    /// The state after the frame at file offset `offset` with head `head`,
    /// or the reason that frame cannot come next.
    pub fn advance(self, offset: u64, head: &FrameHead) -> Result<Self, FnfError> {
        let (head_off, seq) = match (self, head.kind) {
            (Self::Closed, FrameKind::Head) => (offset, 0),
            (Self::Closed, FrameKind::Cont) => return Err(FnfError::ChainNotAtHead),
            // A new head before the last frame: the chain was cut.
            (Self::Open { .. }, FrameKind::Head) => return Err(FnfError::ChainNoLast),
            (Self::Open { head_off, next_seq }, FrameKind::Cont) => {
                if head.seq != next_seq {
                    return Err(FnfError::ChainGap {
                        expected: next_seq,
                        found: head.seq,
                    });
                }
                if head.head_off != head_off {
                    return Err(FnfError::FrameShape {
                        offset,
                        why: "a continuation frame belongs to another partition",
                    });
                }
                (head_off, next_seq)
            }
        };
        if head.last {
            return Ok(Self::Closed);
        }
        let next_seq = seq.checked_add(1).ok_or(FnfError::FrameShape {
            offset,
            why: "a partition has more frames than a u32 position can number",
        })?;
        Ok(Self::Open { head_off, next_seq })
    }
}

/// Frames partitions into a data region, tracking offsets and chain positions.
#[derive(Debug)]
pub struct ChainWriter {
    offset: u64,
    ceiling: u32,
    open: Option<OpenChain>,
}

impl ChainWriter {
    /// A writer whose next frame lands at file offset `start_offset`.
    ///
    /// `ceiling` bounds each frame's length field (frame head plus body) and
    /// must leave room for a body.
    pub fn new(start_offset: u64, ceiling: u32) -> Result<Self, FnfError> {
        if ceiling as usize <= FRAME_HEAD_LEN {
            return Err(FnfError::ChainMisuse {
                why: "frame ceiling leaves no room for a body",
            });
        }
        Ok(Self {
            offset: start_offset,
            ceiling,
            open: None,
        })
    }

    /// File offset the next frame will be written at.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Whether a partition is open, that is, its last frame has not been written.
    pub fn in_partition(&self) -> bool {
        self.open.is_some()
    }

    /// Where the chains stand after the frames written so far.
    pub fn state(&self) -> ChainState {
        match self.open {
            None => ChainState::Closed,
            Some(chain) => ChainState::Open {
                head_off: chain.head_off,
                next_seq: chain.next_seq,
            },
        }
    }

    /// Appends the next frame of the current partition to `out`, starting a new
    /// partition if none is open. `last` ends the partition.
    ///
    /// Returns the file offset of the frame. On error nothing is appended and
    /// the writer is unchanged.
    pub fn append(&mut self, body: &[u8], last: bool, out: &mut Vec<u8>) -> Result<u64, FnfError> {
        self.append_stored(body, false, last, out)
    }

    /// [`Self::append`] for a body that is already in its stored form:
    /// `packed` says whether it was compressed with the file's codec.
    pub fn append_stored(
        &mut self,
        body: &[u8],
        packed: bool,
        last: bool,
        out: &mut Vec<u8>,
    ) -> Result<u64, FnfError> {
        let frame_off = self.offset;
        let head = self.state().next_head(last, packed);
        let next_seq = head.seq.checked_add(1).ok_or(FnfError::ChainMisuse {
            why: "a partition has more frames than a u32 position can number",
        })?;
        let before = out.len();
        encode_frame(&head, body, self.ceiling, out)?;
        let written = (out.len() - before) as u64;
        debug_assert!(written > 0);

        self.offset += written;
        self.open = if last {
            None
        } else {
            Some(OpenChain {
                head_off: self.open.map_or(frame_off, |c| c.head_off),
                next_seq,
            })
        };
        Ok(frame_off)
    }
}

/// Checks that `frames` are exactly one whole partition, in order, and returns
/// their bodies.
///
/// The frames must already be verified (see [`super::frame::decode_frame`]).
pub fn reassemble<'a>(frames: &[FrameRef<'a>]) -> Result<Vec<&'a [u8]>, FnfError> {
    let Some(first) = frames.first() else {
        return Err(FnfError::ChainEmpty);
    };
    if first.head.kind != FrameKind::Head {
        return Err(FnfError::ChainNotAtHead);
    }
    let mut bodies = Vec::with_capacity(frames.len());
    bodies.push(first.body);
    let mut ended = first.head.last;

    for (i, frame) in frames.iter().enumerate().skip(1) {
        if ended {
            return Err(FnfError::ChainPastLast);
        }
        check_continuation(frame, first.offset, i)?;
        bodies.push(frame.body);
        ended = frame.head.last;
    }
    if !ended {
        return Err(FnfError::ChainNoLast);
    }
    Ok(bodies)
}

/// Checks that `frame` is the continuation at position `position` of the chain
/// whose head is at `head_off`.
fn check_continuation(
    frame: &FrameRef<'_>,
    head_off: u64,
    position: usize,
) -> Result<(), FnfError> {
    if frame.head.kind != FrameKind::Cont {
        // A new head before the last frame: the chain was cut.
        return Err(FnfError::ChainNoLast);
    }
    // A chain longer than u32::MAX frames cannot be written; saturating keeps the
    // comparison honest if a caller hands in one anyway.
    let expected = u32::try_from(position).unwrap_or(u32::MAX);
    if frame.head.seq != expected {
        return Err(FnfError::ChainGap {
            expected,
            found: frame.head.seq,
        });
    }
    if frame.head.head_off != head_off {
        return Err(FnfError::FrameShape {
            offset: frame.offset,
            why: "a continuation frame belongs to another partition",
        });
    }
    Ok(())
}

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

//! Module: Scan an `fnf` data region into whole partitions, damage and an unfinished tail.
//! Correctness: Only whole, verified chains are reported as partitions; damage is reported, not skipped.
//! Last revised: 2026-12-11
//! Last changed: First version, over an in-memory region.
//!
//! The scan needs no index. It is how a file with no footer is opened, how an
//! index is rebuilt, and how a damaged region is stepped over.
//!
//! After a frame that does not verify, the scan looks forward for the sync word
//! and resumes only where **two** consecutive frames verify
//! (`Format.resyncConfident`): a body can contain the sync word. A lone frame
//! after damage, including the last frame of a file, is therefore not trusted.
//!
//! Model: `Format.scan`, `Format.stateOf`, `Format.resyncConfident`.

use super::footer::Footer;
use super::frame::{decode_frame, FrameHead, FrameKind, FRAME_OVERHEAD, SYNC};

/// A whole partition: every frame of its chain verified, in order, ending in a last frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionSpan {
    /// File offset of the partition's head frame.
    pub head_off: u64,
    /// File offset one past the partition's last frame.
    pub end_off: u64,
    /// Frames in the chain.
    pub frames: u32,
}

/// What a scan finds, in file order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScanEvent {
    /// A whole partition.
    Partition(PartitionSpan),
    /// Bytes that are not part of any whole partition: a frame that did not
    /// verify, a chain with a frame missing, or everything after a torn tail.
    Damaged { start: u64, end: u64 },
    /// The region ends inside a chain whose frames so far all verify. This is
    /// what a crash during a flush leaves.
    UnfinishedTail { head_off: u64, end: u64 },
}

#[derive(Debug, Clone, Copy)]
struct OpenChain {
    head_off: u64,
    next_seq: u32,
    frames: u32,
}

/// Iterates the [`ScanEvent`]s of a data region.
#[derive(Debug)]
pub struct Scanner<'a> {
    data: &'a [u8],
    base: u64,
    limit: u32,
    pos: usize,
    chain: Option<OpenChain>,
    pending: Option<ScanEvent>,
}

impl<'a> Scanner<'a> {
    /// Scans `data`, whose first byte sits at file offset `base`. `limit` is the
    /// largest frame length the reader accepts.
    pub fn new(data: &'a [u8], base: u64, limit: u32) -> Self {
        Self {
            data,
            base,
            limit,
            pos: 0,
            chain: None,
            pending: None,
        }
    }

    fn abs(&self, pos: usize) -> u64 {
        self.base + pos as u64
    }

    /// Folds one verified frame into the chain state.
    fn on_frame(&mut self, head: FrameHead, off: u64, end: u64) -> Option<ScanEvent> {
        match head.kind {
            FrameKind::Head => self.on_head(head.last, off, end),
            FrameKind::Cont => self.on_cont(head, off, end),
        }
    }

    fn on_head(&mut self, last: bool, off: u64, end: u64) -> Option<ScanEvent> {
        // A head while a chain is open: that chain never got its last frame.
        let abandoned = self.chain.take().map(|c| ScanEvent::Damaged {
            start: c.head_off,
            end: off,
        });
        let event = if last {
            Some(ScanEvent::Partition(PartitionSpan {
                head_off: off,
                end_off: end,
                frames: 1,
            }))
        } else {
            self.chain = Some(OpenChain {
                head_off: off,
                next_seq: 1,
                frames: 1,
            });
            None
        };
        match abandoned {
            Some(damage) => {
                self.pending = event;
                Some(damage)
            }
            None => event,
        }
    }

    fn on_cont(&mut self, head: FrameHead, off: u64, end: u64) -> Option<ScanEvent> {
        let Some(chain) = self.chain.take() else {
            // Its head was lost to earlier damage.
            return Some(ScanEvent::Damaged { start: off, end });
        };
        if chain.next_seq != head.seq || chain.head_off != head.head_off {
            return Some(ScanEvent::Damaged {
                start: chain.head_off,
                end,
            });
        }
        if head.last {
            return Some(ScanEvent::Partition(PartitionSpan {
                head_off: chain.head_off,
                end_off: end,
                frames: chain.frames.saturating_add(1),
            }));
        }
        self.chain = Some(OpenChain {
            head_off: chain.head_off,
            next_seq: head.seq.saturating_add(1),
            frames: chain.frames.saturating_add(1),
        });
        None
    }

    /// The frame at `pos` did not verify. Reports the damage and moves to the
    /// next trusted boundary, or to the end of the region.
    fn on_damage(&mut self) -> ScanEvent {
        let start = self.chain.take().map_or(self.abs(self.pos), |c| c.head_off);
        let next = self.resync(self.pos + 1).unwrap_or(self.data.len());
        debug_assert!(next > self.pos);
        self.pos = next;
        ScanEvent::Damaged {
            start,
            end: self.abs(next),
        }
    }

    /// First position at or after `from` where two consecutive frames verify.
    fn resync(&self, from: usize) -> Option<usize> {
        let sync = SYNC.to_le_bytes();
        let last_start = self.data.len().checked_sub(FRAME_OVERHEAD)?;
        (from..=last_start).find(|&q| self.data[q..q + 4] == sync && self.confident(q))
    }

    /// Whether the frame at `q` and the frame right after it both verify.
    fn confident(&self, q: usize) -> bool {
        let Ok(first) = decode_frame(&self.data[q..], self.abs(q), self.limit) else {
            return false;
        };
        let next = q + first.total_len;
        next < self.data.len()
            && decode_frame(&self.data[next..], self.abs(next), self.limit).is_ok()
    }
}

impl Iterator for Scanner<'_> {
    type Item = ScanEvent;

    fn next(&mut self) -> Option<ScanEvent> {
        if let Some(event) = self.pending.take() {
            return Some(event);
        }
        // Bounded: every pass moves `pos` forward by at least one byte.
        while self.pos < self.data.len() {
            let off = self.abs(self.pos);
            match decode_frame(&self.data[self.pos..], off, self.limit) {
                Ok(frame) => {
                    self.pos += frame.total_len;
                    let end = self.abs(self.pos);
                    if let Some(event) = self.on_frame(frame.head, off, end) {
                        return Some(event);
                    }
                }
                Err(_) => return Some(self.on_damage()),
            }
        }
        let end = self.abs(self.pos);
        self.chain.take().map(|c| ScanEvent::UnfinishedTail {
            head_off: c.head_off,
            end,
        })
    }
}

/// Totals of a scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScanReport {
    /// Whole partitions found anywhere in the region.
    pub partitions: u64,
    /// Whole partitions before the first damage or unfinished tail.
    pub prefix_partitions: u64,
    /// File offset one past the last partition of that prefix. A writer resuming
    /// a flush truncates here.
    pub verified_end: u64,
    /// Separate damaged regions.
    pub damaged_regions: u64,
    /// Bytes in damaged regions.
    pub damaged_bytes: u64,
    /// Head offset of an unfinished chain at the end of the region, if any.
    pub unfinished_tail: Option<u64>,
}

/// Scans `data` (first byte at file offset `base`) and totals what it finds.
pub fn scan_data(data: &[u8], base: u64, limit: u32) -> ScanReport {
    let mut report = ScanReport {
        partitions: 0,
        prefix_partitions: 0,
        verified_end: base,
        damaged_regions: 0,
        damaged_bytes: 0,
        unfinished_tail: None,
    };
    let mut in_prefix = true;
    let mut last_damage_end = None;
    for event in Scanner::new(data, base, limit) {
        match event {
            ScanEvent::Partition(span) => {
                report.partitions += 1;
                if in_prefix {
                    report.prefix_partitions += 1;
                    report.verified_end = span.end_off;
                }
            }
            ScanEvent::Damaged { start, end } => {
                in_prefix = false;
                if last_damage_end != Some(start) {
                    report.damaged_regions += 1;
                }
                report.damaged_bytes += end - start;
                last_damage_end = Some(end);
            }
            ScanEvent::UnfinishedTail { head_off, .. } => {
                in_prefix = false;
                report.unfinished_tail = Some(head_off);
            }
        }
    }
    debug_assert!(report.prefix_partitions <= report.partitions);
    report
}

/// The three states a reader can find a file in. `Format.FileState`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileState {
    /// The footer is valid and its count matches what the scan verified.
    Complete,
    /// No trustworthy footer; `partitions` whole partitions verify.
    Recoverable { partitions: u64 },
    /// The header is bad. Quarantined, never served and never deleted.
    Torn,
}

impl FileState {
    /// Whether reads may be served from a file in this state.
    pub fn servable(self) -> bool {
        match self {
            Self::Complete | Self::Recoverable { .. } => true,
            Self::Torn => false,
        }
    }
}

/// Decides a file's state from its header, its footer and the partitions a scan
/// verified. `Format.stateOf`.
///
/// A valid footer makes a file complete only if its count equals what the scan
/// verified; otherwise the file is downgraded to what verifies, not trusted.
pub fn state_of(header_ok: bool, footer: Option<&Footer>, verified_partitions: u64) -> FileState {
    if !header_ok {
        return FileState::Torn;
    }
    match footer {
        Some(f) if f.partition_count == verified_partitions => FileState::Complete,
        _ => FileState::Recoverable {
            partitions: verified_partitions,
        },
    }
}

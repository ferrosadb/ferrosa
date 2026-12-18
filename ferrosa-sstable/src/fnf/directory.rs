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

//! Module: The `fnf` slot directory: where each run of frames starts, in the file and in the partition stream.
//! Correctness: A slot's bytes are returned only after every frame in it passes its CRC32C, every frame continues the partition chain the directory says the slot starts in, the slot ends in the chain state the next slot starts in, and the slot's length matches the directory.
//! Last revised: 2026-12-13
//! Last changed: Each entry records the chain state at its slot's first frame, and a slot is refused unless its frames are one unbroken chain walk from that state to the next slot's.
//!
//! The frames of a file, with their heads stripped, form one byte stream: the
//! partitions back to back. The partition index and the row index hold
//! positions in that stream. The directory maps a stream position to the file
//! offset of a frame, so a reader can fetch one bounded run of frames (a
//! *slot*) without reading what comes before it.
//!
//! An entry is written for the first frame and then for the next frame that
//! starts at least `stride` stream bytes after the previous entry. A slot is
//! therefore at most `stride` plus one frame body long, and the directory
//! costs [`DIRECTORY_ENTRY_LEN`] bytes per slot.
//!
//! A frame's CRC32C proves the frame is intact, not that it belongs where it
//! sits: a verified frame with the wrong chain position, a back-pointer into
//! another partition, or a missing LAST flag would otherwise be served. So
//! each entry also records the [`ChainState`] at its slot's first frame, and
//! reading a slot walks its frames from that state and must end in the state
//! the next slot starts in (or between partitions, for the last slot). A slot
//! read on its own is thereby checked across both of its boundaries.
//!
//! The directory is stored after the last frame and is covered by a CRC32C in
//! the footer. A file whose footer or directory is missing or damaged can
//! have its directory rebuilt by walking the frames ([`Directory::rebuild`]).

use super::chain::ChainState;
use super::footer::{Footer, FOOTER_LEN};
use super::frame::{decode_frame, FRAME_HEAD_LEN, FRAME_PREFIX_LEN, SYNC};
use super::header::{Header, HEADER_LEN};
use super::pack::FrameCodec;
use super::scan::FileState;
use super::{le_u32, le_u64, FnfError};
use crate::io::ReadAt;
use ferrosa_common::Result;

/// First eight bytes of an encoded directory. Version 02 adds the chain state
/// to each entry; a version 01 directory is refused, and the file's directory
/// is rebuilt from its frames.
pub const DIRECTORY_MAGIC: [u8; 8] = *b"FRSSTD02";
/// Bytes before the first entry of an encoded directory.
pub const DIRECTORY_HEAD_LEN: usize = 40;
/// Bytes per directory entry: stream position, file offset, and the chain
/// state at the slot's first frame (head offset, next position).
pub const DIRECTORY_ENTRY_LEN: usize = 28;
const ENTRY_LEN: usize = DIRECTORY_ENTRY_LEN;
/// Largest frame body a writer may produce.
pub const MAX_FRAME_BODY: u32 = 16 * 1024 * 1024;
/// Largest frame length field a reader accepts.
pub const MAX_FRAME_LEN: u32 = MAX_FRAME_BODY + FRAME_HEAD_LEN as u32;
/// Largest stretch of file one slot may cover. A slot above this is refused.
pub const MAX_SLOT_FILE_BYTES: u64 = 256 * 1024 * 1024;
/// Most partition stream bytes one slot may hold. A slot is a stride of the
/// stream plus at most one frame body; this bounds what a directory can ask a
/// reader to allocate.
pub const MAX_SLOT_STREAM_BYTES: u64 = 256 * 1024 * 1024;
/// Largest encoded directory a reader loads (about 64 million slots).
pub const MAX_DIRECTORY_BYTES: u64 = 1024 * 1024 * 1024;

/// The start of one slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Entry {
    /// Position in the partition stream of the slot's first byte.
    pub logical: u64,
    /// File offset of the slot's first frame.
    pub file: u64,
    /// Where the partition chains stand just before the slot's first frame.
    pub chain: ChainState,
}

/// Maps partition stream positions to frames.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Directory {
    entries: Vec<Entry>,
    logical_len: u64,
    frames_end: u64,
    max_frame_len: u32,
    stride: u32,
    /// Chain state after the last frame noted. Not stored: a finished file
    /// always ends between partitions.
    chain: ChainState,
}

/// A point in a directory's growth that it can be cut back to.
#[derive(Debug, Clone, Copy)]
struct Mark {
    entries: usize,
    logical_len: u64,
    frames_end: u64,
    chain: ChainState,
}

/// What opening an `fnf` data file found.
#[derive(Debug, Clone)]
pub struct Opened {
    /// The verified file header.
    pub header: Header,
    /// The verified footer, absent when the directory was rebuilt.
    pub footer: Option<Footer>,
    /// The slot directory, stored or rebuilt.
    pub directory: Directory,
    /// `Complete` with a stored directory, `Recoverable` with a rebuilt one.
    pub state: FileState,
}

fn refuse(why: &'static str) -> FnfError {
    FnfError::Directory { why }
}

impl Directory {
    /// A directory for a file with no frames yet.
    pub fn new(max_frame_len: u32, stride: u32) -> Self {
        Self {
            entries: Vec::new(),
            logical_len: 0,
            frames_end: HEADER_LEN as u64,
            max_frame_len,
            stride,
            chain: ChainState::Closed,
        }
    }

    /// Length of the partition stream.
    pub fn logical_len(&self) -> u64 {
        self.logical_len
    }

    /// File offset one past the last frame.
    pub fn frames_end(&self) -> u64 {
        self.frames_end
    }

    /// Number of slots.
    pub fn slots(&self) -> usize {
        self.entries.len()
    }

    /// Largest frame length field the file's writer produced.
    pub fn max_frame_len(&self) -> u32 {
        self.max_frame_len
    }

    /// Records a frame that has been appended: `body_len` stream bytes at
    /// file offset `file`, ending at `file_end`, with frame head `head`.
    ///
    /// Refused, with the directory unchanged, when the frame does not
    /// continue the chain the frames before it left open, or does not start
    /// where the last one ended.
    pub fn note_frame(
        &mut self,
        file: u64,
        file_end: u64,
        body_len: u64,
        head: &super::frame::FrameHead,
    ) -> std::result::Result<(), FnfError> {
        if file != self.frames_end || file_end <= file {
            return Err(refuse(
                "a frame does not start where the previous one ended",
            ));
        }
        let after = self.chain.advance(file, head)?;
        let starts_slot = self
            .entries
            .last()
            .is_none_or(|e| self.logical_len - e.logical >= u64::from(self.stride));
        if starts_slot {
            self.entries.push(Entry {
                logical: self.logical_len,
                file,
                chain: self.chain,
            });
        }
        self.logical_len += body_len;
        self.frames_end = file_end;
        self.chain = after;
        Ok(())
    }

    /// Encodes the directory for storage after the last frame.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(DIRECTORY_HEAD_LEN + self.entries.len() * ENTRY_LEN);
        out.extend_from_slice(&DIRECTORY_MAGIC);
        out.extend_from_slice(&(self.entries.len() as u64).to_le_bytes());
        out.extend_from_slice(&self.logical_len.to_le_bytes());
        out.extend_from_slice(&self.frames_end.to_le_bytes());
        out.extend_from_slice(&self.max_frame_len.to_le_bytes());
        out.extend_from_slice(&self.stride.to_le_bytes());
        for e in &self.entries {
            out.extend_from_slice(&e.logical.to_le_bytes());
            out.extend_from_slice(&e.file.to_le_bytes());
            // `Closed` is stored as position 0, which no open chain expects.
            let (head_off, next_seq) = match e.chain {
                ChainState::Closed => (0, 0),
                ChainState::Open { head_off, next_seq } => (head_off, next_seq),
            };
            out.extend_from_slice(&head_off.to_le_bytes());
            out.extend_from_slice(&next_seq.to_le_bytes());
        }
        out
    }

    /// Decodes a directory and checks that it describes a possible file. The
    /// caller has already checked the bytes against the footer's CRC32C.
    pub fn decode(buf: &[u8]) -> std::result::Result<Self, FnfError> {
        let Some(head) = buf.get(..DIRECTORY_HEAD_LEN) else {
            return Err(FnfError::Truncated {
                need: DIRECTORY_HEAD_LEN as u64,
                have: buf.len() as u64,
            });
        };
        if head[0..8] != DIRECTORY_MAGIC {
            return Err(FnfError::BadMagic);
        }
        let count = le_u64(head, 8);
        let body = &buf[DIRECTORY_HEAD_LEN..];
        if count.checked_mul(ENTRY_LEN as u64) != Some(body.len() as u64) {
            return Err(refuse("entry count does not match the directory length"));
        }
        let entries = body
            .as_chunks::<ENTRY_LEN>()
            .0
            .iter()
            .map(|e| Entry {
                logical: le_u64(e, 0),
                file: le_u64(e, 8),
                chain: match le_u32(e, 24) {
                    0 => ChainState::Closed,
                    next_seq => ChainState::Open {
                        head_off: le_u64(e, 16),
                        next_seq,
                    },
                },
            })
            .collect();
        let directory = Self {
            entries,
            logical_len: le_u64(head, 16),
            frames_end: le_u64(head, 24),
            max_frame_len: le_u32(head, 32),
            stride: le_u32(head, 36),
            chain: ChainState::Closed,
        };
        directory.check()?;
        Ok(directory)
    }

    /// The rules every stored directory satisfies.
    fn check(&self) -> std::result::Result<(), FnfError> {
        if (self.max_frame_len as usize) <= FRAME_HEAD_LEN || self.max_frame_len > MAX_FRAME_LEN {
            return Err(refuse("frame length bound is out of range"));
        }
        let Some(first) = self.entries.first() else {
            if self.logical_len != 0 || self.frames_end != HEADER_LEN as u64 {
                return Err(refuse("no slots, but the file is said to hold frames"));
            }
            return Ok(());
        };
        if first.logical != 0 || first.file != HEADER_LEN as u64 {
            return Err(refuse("first slot does not start at the first frame"));
        }
        let ordered = self
            .entries
            .windows(2)
            .all(|w| w[0].logical < w[1].logical && w[0].file < w[1].file);
        let last = self.entries[self.entries.len() - 1];
        if !ordered || last.logical >= self.logical_len || last.file >= self.frames_end {
            return Err(refuse("slots are not in increasing order inside the file"));
        }
        if first.chain != ChainState::Closed {
            return Err(refuse("first slot does not start between partitions"));
        }
        let chains_possible = self.entries.iter().all(|e| match e.chain {
            ChainState::Closed => true,
            ChainState::Open { head_off, .. } => head_off >= HEADER_LEN as u64 && head_off < e.file,
        });
        if !chains_possible {
            return Err(refuse(
                "a slot starts inside a chain whose head is not before it",
            ));
        }
        Ok(())
    }

    /// The chain state slot `slot` must end in: the state the next slot
    /// starts in, or between partitions after the last slot.
    fn chain_after(&self, slot: usize) -> ChainState {
        self.entries
            .get(slot + 1)
            .map_or(ChainState::Closed, |e| e.chain)
    }

    /// The slot holding stream position `logical`, which must be below
    /// [`Self::logical_len`].
    pub fn slot_of(&self, logical: u64) -> usize {
        debug_assert!(logical < self.logical_len);
        self.entries
            .partition_point(|e| e.logical <= logical)
            .saturating_sub(1)
    }

    /// The stream range `[start, end)` slot `slot` covers.
    pub fn slot_range(&self, slot: usize) -> (u64, u64) {
        let start = self.entries[slot].logical;
        let end = self
            .entries
            .get(slot + 1)
            .map_or(self.logical_len, |e| e.logical);
        (start, end)
    }

    /// Where slot `slot` sits in the file: `(offset, length)` of its frames.
    pub fn slot_extent(&self, slot: usize) -> Result<(u64, usize)> {
        let Some(entry) = self.entries.get(slot) else {
            return Err(refuse("slot is past the end of the directory").into());
        };
        let file_end = self
            .entries
            .get(slot + 1)
            .map_or(self.frames_end, |e| e.file);
        let file_len = file_end - entry.file;
        if file_len > MAX_SLOT_FILE_BYTES {
            return Err(refuse("slot covers more of the file than a reader accepts").into());
        }
        Ok((entry.file, file_len as usize))
    }

    /// Bytes of the partition stream slot `slot` holds.
    pub fn slot_len(&self, slot: usize) -> Result<usize> {
        if slot >= self.entries.len() {
            return Err(refuse("slot is past the end of the directory").into());
        }
        let (start, end) = self.slot_range(slot);
        if end - start > MAX_SLOT_STREAM_BYTES {
            return Err(refuse("slot holds more of the stream than a reader accepts").into());
        }
        Ok((end - start) as usize)
    }

    /// Decodes the frames of slot `slot`, given as its file bytes `raw`, into
    /// `out`, which must be [`Self::slot_len`] bytes. Every frame is
    /// verified, and every frame must continue the partition chain from the
    /// state the directory records for the slot, ending in the state the next
    /// slot starts in; packed frames are decompressed with `codec`. Returns
    /// the bytes written, which is always `out.len()`.
    pub fn decode_slot(
        &self,
        codec: FrameCodec,
        slot: usize,
        raw: &[u8],
        out: &mut [u8],
    ) -> Result<usize> {
        let (file, file_len) = self.slot_extent(slot)?;
        if raw.len() != file_len || out.len() != self.slot_len(slot)? {
            return Err(refuse("slot buffers do not match the directory").into());
        }
        let limit = self.max_frame_len as usize - FRAME_HEAD_LEN;
        let (mut pos, mut done) = (0usize, 0usize);
        let mut chain = self.entries[slot].chain;
        // Each pass consumes a whole frame of `raw`.
        while pos < raw.len() {
            let frame = decode_frame(&raw[pos..], file + pos as u64, self.max_frame_len)?;
            chain = chain.advance(frame.offset, &frame.head)?;
            if frame.head.packed {
                done += codec.unpack(frame.body, frame.offset, limit, &mut out[done..])?;
            } else {
                let Some(dst) = out.get_mut(done..done + frame.body.len()) else {
                    return Err(refuse("slot holds more bytes than the directory says").into());
                };
                dst.copy_from_slice(frame.body);
                done += frame.body.len();
            }
            pos += frame.total_len;
        }
        if done != out.len() {
            return Err(refuse("slot does not hold the bytes the directory says it does").into());
        }
        if chain != self.chain_after(slot) {
            return Err(
                refuse("slot does not end in the chain state the next slot starts in").into(),
            );
        }
        Ok(done)
    }

    /// Reads slot `slot` from `data` into `out`, verifying every frame.
    /// `raw` is scratch for the slot's file bytes; both buffers are reused.
    pub fn read_slot<R: ReadAt>(
        &self,
        data: &R,
        slot: usize,
        raw: &mut Vec<u8>,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        self.read_slot_with(FrameCodec::None, data, slot, raw, out)
    }

    /// [`Self::read_slot`] for a file whose header names `codec`: packed
    /// frames are decompressed, each bounded by the directory's frame limit.
    pub fn read_slot_with<R: ReadAt>(
        &self,
        codec: FrameCodec,
        data: &R,
        slot: usize,
        raw: &mut Vec<u8>,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        let (file, file_len) = self.slot_extent(slot)?;
        let stream_len = self.slot_len(slot)?;
        raw.resize(file_len, 0);
        data.read_exact_at(raw, file)?;
        out.resize(stream_len, 0);
        self.decode_slot(codec, slot, raw, out).map(|_| ())
    }

    /// Opens an `fnf` data file: verifies the header, then loads the stored
    /// directory, or rebuilds it from the frames when the footer or the
    /// directory does not verify.
    pub fn open<R: ReadAt>(data: &R) -> Result<Opened> {
        Self::open_sized(data, data.len()?)
    }

    /// [`Self::open`] for a caller that has already measured the file.
    pub fn open_sized<R: ReadAt>(data: &R, len: u64) -> Result<Opened> {
        if len < HEADER_LEN as u64 {
            return Err(FnfError::Truncated {
                need: HEADER_LEN as u64,
                have: len,
            }
            .into());
        }
        let mut head = [0u8; HEADER_LEN];
        data.read_exact_at(&mut head, 0)?;
        let header = Header::decode(&head)?;
        match Self::load_stored(data, len) {
            Ok((footer, directory)) => Ok(Opened {
                header,
                footer: Some(footer),
                directory,
                state: FileState::Complete,
            }),
            Err(error) => {
                let (directory, partitions) = Self::rebuild(data, len)?;
                tracing::warn!(
                    %error,
                    partitions,
                    verified_end = directory.frames_end,
                    file_len = len,
                    "fnf file has no usable footer or directory; rebuilt the directory from its frames"
                );
                Ok(Opened {
                    header,
                    footer: None,
                    directory,
                    state: FileState::Recoverable { partitions },
                })
            }
        }
    }

    /// Loads the footer and the directory it points at.
    fn load_stored<R: ReadAt>(data: &R, len: u64) -> Result<(Footer, Self)> {
        let min = (HEADER_LEN + DIRECTORY_HEAD_LEN + FOOTER_LEN) as u64;
        if len < min {
            return Err(FnfError::Truncated {
                need: min,
                have: len,
            }
            .into());
        }
        let footer_off = len - FOOTER_LEN as u64;
        let mut tail = [0u8; FOOTER_LEN];
        data.read_exact_at(&mut tail, footer_off)?;
        let footer = Footer::decode(&tail)?;
        if footer.index_off.checked_add(footer.index_len) != Some(footer_off)
            || footer.index_off < HEADER_LEN as u64
        {
            return Err(
                refuse("footer does not point at a directory that ends where it starts").into(),
            );
        }
        if footer.index_len > MAX_DIRECTORY_BYTES {
            return Err(refuse("directory is larger than a reader loads").into());
        }
        let mut bytes = vec![0u8; footer.index_len as usize];
        data.read_exact_at(&mut bytes, footer.index_off)?;
        let computed = crc32c::crc32c(&bytes);
        if computed != footer.index_crc32c {
            return Err(FnfError::ChecksumMismatch {
                what: "directory",
                stored: footer.index_crc32c,
                computed,
            }
            .into());
        }
        let directory = Self::decode(&bytes)?;
        if directory.frames_end != footer.index_off {
            return Err(refuse("directory and footer disagree on where the frames end").into());
        }
        Ok((footer, directory))
    }

    /// Rebuilds a directory by walking frames from the header up to `end`,
    /// one frame in memory at a time. Stops at the first frame that does not
    /// verify or does not continue the chain before it, and keeps only whole
    /// partitions. Returns the directory and the
    /// number of partitions it covers.
    pub fn rebuild<R: ReadAt>(data: &R, end: u64) -> Result<(Self, u64)> {
        let mut built = Self::new(MAX_FRAME_LEN, super::framer::DEFAULT_STRIDE);
        // Where the last whole partition ended. Recorded per partition in
        // O(1) and applied once, so the rebuild stays linear in the file.
        let mut kept = built.mark();
        let mut partitions = 0u64;
        let mut frame = Vec::new();
        let mut off = HEADER_LEN as u64;
        // Each pass consumes at least a frame prefix, so this ends.
        while end - off >= FRAME_PREFIX_LEN as u64 {
            let mut prefix = [0u8; FRAME_PREFIX_LEN];
            data.read_exact_at(&mut prefix, off)?;
            let len = le_u32(&prefix, 4);
            let total = FRAME_PREFIX_LEN as u64 + u64::from(len);
            if le_u32(&prefix, 0) != SYNC || len > MAX_FRAME_LEN || total > end - off {
                break;
            }
            frame.resize(total as usize, 0);
            data.read_exact_at(&mut frame, off)?;
            let Ok(decoded) = decode_frame(&frame, off, MAX_FRAME_LEN) else {
                break;
            };
            let body_len = if decoded.head.packed {
                let Ok(len) = FrameCodec::packed_len(decoded.body, off, MAX_FRAME_BODY as usize)
                else {
                    break;
                };
                len
            } else {
                decoded.body.len()
            };
            if let Err(error) = built.note_frame(off, off + total, body_len as u64, &decoded.head) {
                // The caller logs the rebuild with the verified end; this
                // names why the walk stopped where it did.
                tracing::warn!(%error, offset = off, "fnf rebuild stopped at a broken frame chain");
                break;
            }
            off += total;
            if decoded.head.last {
                partitions += 1;
                kept = built.mark();
            }
        }
        built.truncate_to(kept);
        Ok((built, partitions))
    }

    /// Where the directory stands now, for [`Self::truncate_to`].
    fn mark(&self) -> Mark {
        Mark {
            entries: self.entries.len(),
            logical_len: self.logical_len,
            frames_end: self.frames_end,
            chain: self.chain,
        }
    }

    /// Forgets every frame noted after `mark` was taken.
    fn truncate_to(&mut self, mark: Mark) {
        debug_assert!(mark.entries <= self.entries.len());
        debug_assert!(mark.frames_end <= self.frames_end);
        self.entries.truncate(mark.entries);
        self.logical_len = mark.logical_len;
        self.frames_end = mark.frames_end;
        self.chain = mark.chain;
    }
}

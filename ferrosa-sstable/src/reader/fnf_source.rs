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

//! Module: Reads an `fnf` data file as the partition stream the BTI decoder expects.
//! Correctness: Every byte served comes from a slot whose frames passed their CRC32C.
//! Last revised: 2026-12-12
//! Last changed: Decoded slots live in the resident chunk cache, as BTI chunks do.
//!
//! The decoder asks for bytes by position in the partition stream. This
//! source finds the slot that holds the position, reads and verifies its
//! frames, and serves the bytes with the frame heads removed.
//!
//! A decoded slot is to `fnf` what a decompressed chunk is to BTI, and it is
//! cached the same way: in the process-wide resident cache when one is
//! configured (so a warm slot is served without touching the file, which is
//! what lets a point read complete inline), else in the reader's own cache.
//! A source also holds the slot it last used, so a decoder making many small
//! reads in one partition resolves the slot once.

use super::*;
use crate::fnf::directory::Directory;
use std::cell::RefCell;

/// An opened `fnf` data file.
pub(super) struct FnfFile {
    /// Maps partition stream positions to frames.
    pub(super) directory: Directory,
    /// The codec the file's frame bodies are compressed with.
    pub(super) codec: crate::fnf::pack::FrameCodec,
    /// Length of the file as stored, for whole-file digest checks.
    pub(super) physical_len: u64,
}

/// The slot a source currently holds.
struct Held {
    /// Slot index, or `usize::MAX` when nothing is held.
    slot: usize,
    /// Partition stream position of the slot's first byte.
    start: u64,
    bytes: ChunkBytes,
    raw: Vec<u8>,
}

/// A partition stream view over the frames of one `fnf` data file.
pub(super) struct FnfData<'a, R: ReadAt> {
    data: &'a R,
    file: &'a FnfFile,
    /// Shared decoded slots, for point reads. Scans pass `None` and keep
    /// their slot to themselves.
    cache: Option<&'a ChunkCache>,
    held: RefCell<Held>,
}

/// An `fnf` data file as the resident cache's loader sees it: a slot is a
/// chunk, its frames are the chunk's stored bytes.
pub(super) struct FnfSlots<'a, R: ReadAt> {
    pub(super) data: &'a R,
    pub(super) file: &'a FnfFile,
}

impl<R: ReadAt> crate::resident_cache::chunks::ChunkSource for FnfSlots<'_, R> {
    fn chunk_count(&self) -> usize {
        self.file.directory.slots()
    }
    fn decoded_len(&self, chunk: usize) -> usize {
        // A slot outside the directory holds nothing; `extent` reports it.
        self.file.directory.slot_len(chunk).unwrap_or(0)
    }
    fn extent(&self, chunk: usize) -> Result<(u64, usize)> {
        self.file.directory.slot_extent(chunk)
    }
    fn read_span(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.data.read_exact_at(buf, offset)
    }
    fn decode(&self, chunk: usize, raw: &[u8], out: &mut [u8]) -> Result<usize> {
        let len = self.file.directory.slot_len(chunk)?;
        let Some(out) = out.get_mut(..len) else {
            return Err(ferrosa_common::Error::InvalidData(
                "fnf slot is longer than the buffer it is decoded into".into(),
            ));
        };
        self.file
            .directory
            .decode_slot(self.file.codec, chunk, raw, out)
    }
    fn load_one(&self, chunk: usize, out: &mut [u8]) -> Result<usize> {
        let (offset, len) = self.extent(chunk)?;
        let mut raw = vec![0u8; len];
        self.read_span(offset, &mut raw)?;
        self.decode(chunk, &raw, out)
    }
}

impl<'a, R: ReadAt> FnfData<'a, R> {
    pub(super) fn new(data: &'a R, file: &'a FnfFile, cache: Option<&'a ChunkCache>) -> Self {
        Self {
            data,
            file,
            cache,
            held: RefCell::new(Held {
                slot: usize::MAX,
                start: 0,
                bytes: ChunkBytes::Legacy(Arc::new(Vec::new())),
                raw: Vec::new(),
            }),
        }
    }

    /// The decoded bytes of `slot`, from a cache when one holds or admits it.
    fn resolve(&self, slot: usize, raw: &mut Vec<u8>) -> Result<ChunkBytes> {
        if let Some(cache) = self.cache {
            // A resident-only read may resolve only so many slots before it
            // is handed to a blocking thread. Free outside such a read.
            ferrosa_common::read_scope::charge_chunk(
                (cache as *const ChunkCache as usize).wrapping_add(slot),
            )?;
            if let Some(resident) = &cache.resident {
                let source = FnfSlots {
                    data: self.data,
                    file: self.file,
                };
                let config = crate::resident_cache::coalesce_config().per_reader();
                if let Some(bytes) = resident.load_from(slot, &source, config)? {
                    return Ok(ChunkBytes::Native(bytes));
                }
            }
            if let Some(bytes) = cache.get(&slot) {
                return Ok(ChunkBytes::Legacy(bytes));
            }
        }
        let mut out = Vec::new();
        self.file
            .directory
            .read_slot_with(self.file.codec, self.data, slot, raw, &mut out)?;
        let bytes = Arc::new(out);
        Ok(ChunkBytes::Legacy(match self.cache {
            Some(cache) => cache.insert(slot, bytes),
            None => bytes,
        }))
    }

    /// Makes `slot` the held slot.
    fn load(&self, held: &mut Held, slot: usize) -> Result<()> {
        held.slot = usize::MAX;
        held.bytes = self.resolve(slot, &mut held.raw)?;
        held.start = self.file.directory.slot_range(slot).0;
        held.slot = slot;
        Ok(())
    }
}

impl<R: ReadAt> ReadAt for FnfData<'_, R> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let directory = &self.file.directory;
        let len = directory.logical_len();
        let mut held = self.held.borrow_mut();
        let mut done = 0usize;
        // Each pass copies at least one byte: no slot is empty.
        while done < buf.len() && offset + (done as u64) < len {
            let pos = offset + done as u64;
            let inside = held.slot != usize::MAX
                && pos >= held.start
                && pos - held.start < held.bytes.len() as u64;
            if !inside {
                self.load(&mut held, directory.slot_of(pos))?;
            }
            let at = (pos - held.start) as usize;
            let n = (held.bytes.len() - at).min(buf.len() - done);
            if n == 0 {
                return Err(ferrosa_common::Error::InvalidData(
                    "fnf slot holds no bytes at a position its directory gives it".into(),
                ));
            }
            buf[done..done + n].copy_from_slice(&held.bytes[at..at + n]);
            done += n;
        }
        Ok(done)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.file.directory.logical_len())
    }
}

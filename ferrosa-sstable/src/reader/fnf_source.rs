//! Module: Reads an `fnf` data file as the partition stream the BTI decoder expects.
//! Correctness: Every byte served comes from a slot whose frames passed their CRC32C.
//! Last revised: 2026-12-12
//! Last changed: First version.
//!
//! The decoder asks for bytes by position in the partition stream. This
//! source finds the slot that holds the position, reads and verifies its
//! frames, and serves the bytes with the frame heads removed. One decoded
//! slot is held per source, so a decoder making many small reads in one
//! partition verifies the slot once.

use super::*;
use crate::fnf::directory::Directory;
use std::cell::RefCell;

/// An opened `fnf` data file.
pub(super) struct FnfFile {
    /// Maps partition stream positions to frames.
    pub(super) directory: Directory,
    /// Length of the file as stored, for whole-file digest checks.
    pub(super) physical_len: u64,
}

/// The slot a source currently holds.
struct Held {
    /// Slot index, or `usize::MAX` when nothing is held.
    slot: usize,
    /// Partition stream position of the slot's first byte.
    start: u64,
    bytes: Arc<Vec<u8>>,
    raw: Vec<u8>,
}

/// A partition stream view over the frames of one `fnf` data file.
pub(super) struct FnfData<'a, R: ReadAt> {
    data: &'a R,
    directory: &'a Directory,
    /// Shared decoded slots, for point reads. Scans pass `None` and keep
    /// their slot to themselves.
    cache: Option<&'a ChunkCache>,
    held: RefCell<Held>,
}

impl<'a, R: ReadAt> FnfData<'a, R> {
    pub(super) fn new(data: &'a R, file: &'a FnfFile, cache: Option<&'a ChunkCache>) -> Self {
        Self {
            data,
            directory: &file.directory,
            cache,
            held: RefCell::new(Held {
                slot: usize::MAX,
                start: 0,
                bytes: Arc::new(Vec::new()),
                raw: Vec::new(),
            }),
        }
    }

    /// Makes `slot` the held slot.
    fn load(&self, held: &mut Held, slot: usize) -> Result<()> {
        let (start, _) = self.directory.slot_range(slot);
        if let Some(bytes) = self.cache.and_then(|c| c.get(&slot)) {
            held.bytes = bytes;
        } else {
            held.slot = usize::MAX;
            // Reuse the buffer unless a cache or another reader shares it.
            if Arc::get_mut(&mut held.bytes).is_none() {
                held.bytes = Arc::new(Vec::new());
            }
            let Held { bytes, raw, .. } = held;
            let out = Arc::get_mut(bytes).expect("slot buffer is unshared");
            self.directory.read_slot(self.data, slot, raw, out)?;
            if let Some(cache) = self.cache {
                held.bytes = cache.insert(slot, Arc::clone(&held.bytes));
            }
        }
        held.slot = slot;
        held.start = start;
        Ok(())
    }
}

impl<R: ReadAt> ReadAt for FnfData<'_, R> {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let len = self.directory.logical_len();
        let mut held = self.held.borrow_mut();
        let mut done = 0usize;
        // Each pass copies at least one byte: no slot is empty.
        while done < buf.len() && offset + (done as u64) < len {
            let pos = offset + done as u64;
            let inside = held.slot != usize::MAX
                && pos >= held.start
                && pos - held.start < held.bytes.len() as u64;
            if !inside {
                self.load(&mut held, self.directory.slot_of(pos))?;
            }
            let at = (pos - held.start) as usize;
            let n = (held.bytes.len() - at).min(buf.len() - done);
            debug_assert!(n > 0, "a slot holds at least one byte");
            buf[done..done + n].copy_from_slice(&held.bytes[at..at + n]);
            done += n;
        }
        Ok(done)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.directory.logical_len())
    }
}

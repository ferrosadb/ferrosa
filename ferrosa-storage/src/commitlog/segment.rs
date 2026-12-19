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

//! Last revised: 2026-12-10
//! Last changed: Overlap flushes: claim the range under the flush lock, sync outside it, publish in order.
//! Correctness: Discard cannot erase a concurrent newer dirty position; `last_flushed` never passes an unsynced byte.
//! Segment: fixed-size byte buffer with lock-free CAS allocation.
//!
//! A `Segment` is the central building block of the commit log. Writers
//! concurrently allocate non-overlapping slices from the segment's buffer
//! using an atomic compare-and-swap loop — no locks on the hot path.
//!
//! # Allocation Protocol
//!
//! 1. Writer calls [`Segment::allocate(size)`](Segment::allocate) which performs
//!    an `AtomicU64::compare_exchange` loop on the write position.
//! 2. On success, the writer receives an exclusive byte offset.
//! 3. The writer calls [`Segment::write_entry()`](Segment::write_entry) to
//!    serialize the mutation at that offset.
//!
//! If `allocate()` would exceed segment capacity, it returns `None` — the
//! caller must trigger segment rotation.
//!
//! # Entry Format
//!
//! ```text
//! entry_size:   u32 (4 bytes) — size of payload only
//! size_crc:     u32 (4 bytes) — CRC32 of the 4 entry_size bytes
//! payload:      [u8; entry_size] — serialized Mutation
//! payload_crc:  u32 (4 bytes) — CRC32 of payload
//! ```
//!
//! Entry overhead: 12 bytes (4 + 4 + 4).
//!
//! # Sync Marker Format (8 bytes)
//!
//! ```text
//! next_marker_offset: u32 — absolute byte offset of next sync marker (0 = EOF)
//! marker_crc:         u32 — CRC32 of (segment_id as u64 || next_marker_offset as u32)
//! ```
//!
//! # Sync Marker Chain: reserve-ahead, write-once
//!
//! A segment is a chain of sections. Each section starts with a head marker
//! whose `next_marker_offset` names the start of the following section (the
//! next head), or is 0 when the section runs to end of file.
//!
//! Every flush closes the current section, Cassandra-style:
//!
//! 1. Under `marker_link`, reserve the NEXT head slot `S` at the current
//!    allocation position.
//! 2. Write the CURRENT head (reserved by the previous flush, or the initial
//!    slot at `HEADER_SIZE`, and never yet on disk) with `next = S`.
//! 3. Write `[last_flushed, S)` to the file and sync it. `S` itself is not
//!    written; it becomes the new `last_flushed`.
//!
//! So each head marker is written exactly once, at or above the flush
//! watermark, and **no durable byte is ever rewritten**. A reader tailing the
//! open segment never sees a marker it already read change. The file of an
//! open segment always ends at an unwritten head slot; a reader stops there
//! (the marker lies beyond EOF) and resumes once a later flush writes it.
//!
//! When the segment cannot hold another marker (full) or is sealed for
//! rotation, the final head is written with `next = 0` (to EOF), the chain is
//! closed, and the segment accepts no more appends.
//!
//! The on-disk encoding did not change: segments written by older binaries,
//! which patched the previous marker in place and ended in a `next = 0`
//! marker, are read by the same [`SegmentReader`](super::reader::SegmentReader),
//! and an older binary reads this writer's segments.
//!
//! Compatibility is only ever a READ question, because no binary — old or new
//! — appends to a segment it did not create in the same process: segment files
//! are always created fresh (`truncate(true)`), and startup replays existing
//! segments, re-logs what it keeps into new ones, and deletes the old files. So
//! an older binary can never patch a marker in a segment this writer made.
//!
//! A torn head (bad CRC) ends the chain: the sections before it replay, and
//! the bytes after it are reported as rejected so the segment is retained
//! (`a_torn_section_head_is_rejected_not_followed`).
//!
//! # Safety
//!
//! The segment buffer is wrapped in [`UnsafeCell`] because concurrent writers
//! write to non-overlapping slices after CAS allocation. This is safe because:
//! - Each `allocate()` call atomically claims a unique, non-overlapping range.
//! - No two threads can receive the same offset range.
//! - Each thread only writes to its exclusively-owned range.

// Items are used by later tasks (SyncStrategy, Reader, CommitLog); suppress
// dead-code warnings until those modules exist.
#![allow(dead_code)]

use std::cell::UnsafeCell;
use std::fs;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use ferrosa_common::key::DecoratedKey;
use ferrosa_sstable::types::Row;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;

use super::config::{CommitLogFormat, CommitLogPosition, CommitLogSyncMode, TableId};
use super::descriptor::{SegmentDescriptor, HEADER_SIZE};
use super::mutation::Mutation;
use super::segment_v2::{self, Lookup, V2State, V2Tunables, CLOSED_SLOTS, OFFSET_MASK};
use super::v2_codec::{EntryCrc, SectionCrc, SectionHead, Staged, SECTION_PREFIX_LEN};
use super::v2_entry::{EntryAt, MutationParts};

/// The table a v2 append names: by name always, and by the log's dense
/// [`TableKey`](super::TableKey) when the caller holds one.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TableRef<'a> {
    pub keyspace: &'a str,
    pub table: &'a str,
    pub key: Option<super::TableKey>,
}

impl<'a> From<&'a TableId> for TableRef<'a> {
    /// By name only.
    fn from(table: &'a TableId) -> Self {
        Self {
            keyspace: &table.keyspace,
            table: &table.table,
            key: None,
        }
    }
}

thread_local! {
    /// Each writer thread's v2 staging buffer: an entry is encoded here once,
    /// then copied into its reservation (t_30f20075). It holds at most
    /// [`STAGE_MAX`](super::v2_codec::STAGE_MAX) bytes of entry, so its
    /// retained capacity is bounded.
    static V2_STAGE: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}

/// What [`Segment::allocate_v2`] did.
enum V2Alloc {
    /// `(offset, slot)` reserved for this writer.
    Placed(u64, u32),
    /// Full, out of slots, or sealed: rotate.
    Rotate,
    /// The open section would grow past `max_section`: close it and retry.
    CloseSection,
}

fn not_durable(reason: String) -> ferrosa_common::Error {
    ferrosa_common::Error::from(ferrosa_common::ErrorKind::CommitLogNotDurable { reason })
}

/// Held by a v2 writer from its allocation to its slot publish. Dropped while
/// armed (the writer unwound), it poisons the slot, so the flusher fails the
/// section at once instead of waiting or checksumming a hole, and releases
/// the writer's in-flight count, which its caller will never release now.
struct V2SlotGuard<'s> {
    segment: &'s Segment,
    v2: &'s V2State,
    slot: u32,
    armed: bool,
}

impl Drop for V2SlotGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        match self.v2.slots.load_full() {
            Some(slots) => slots.poison(self.slot),
            // Released only after its writers drained; a writer still here
            // means the release raced it, and its section can never close.
            None => tracing::error!(
                segment_id = self.segment.id,
                slot = self.slot,
                "commit log v2: a writer died after its slot table was released"
            ),
        }
        tracing::error!(
            segment_id = self.segment.id,
            slot = self.slot,
            "commit log v2: a writer unwound between its allocation and its publish; \
             its slot is poisoned and its section will fail"
        );
        self.segment.writer_done();
    }
}

/// Entry overhead in bytes: entry_size (4) + size_crc (4) + payload_crc (4).
pub const ENTRY_OVERHEAD: usize = 12;

/// Sync marker size in bytes: next_marker_offset (4) + marker_crc (4).
pub const SYNC_MARKER_SIZE: usize = 8;

/// Initial write position: after the 17-byte header and 8-byte first sync marker.
const INITIAL_POSITION: u64 = (HEADER_SIZE + SYNC_MARKER_SIZE) as u64;

static INCREMENTAL_FLUSHES_TOTAL: AtomicU64 = AtomicU64::new(0);
static INCREMENTAL_FLUSH_BYTES_TOTAL: AtomicU64 = AtomicU64::new(0);
static FULL_FLUSHES_TOTAL: AtomicU64 = AtomicU64::new(0);
static FULL_FLUSH_BYTES_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNCS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNC_MICROS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNC_MICROS_MAX: AtomicU64 = AtomicU64::new(0);
static SYNC_WAIT_WRITERS_NANOS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNC_WAIT_WRITERS_NANOS_MAX: AtomicU64 = AtomicU64::new(0);
static SYNC_FILE_LOCK_WAIT_NANOS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNC_FILE_LOCK_WAIT_NANOS_MAX: AtomicU64 = AtomicU64::new(0);
static SYNC_WRITE_MICROS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNC_WRITE_MICROS_MAX: AtomicU64 = AtomicU64::new(0);
static SYNC_DATA_MICROS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNC_DATA_MICROS_MAX: AtomicU64 = AtomicU64::new(0);
static SYNC_PARENT_DIR_MICROS_TOTAL: AtomicU64 = AtomicU64::new(0);
static SYNC_PARENT_DIR_MICROS_MAX: AtomicU64 = AtomicU64::new(0);

pub(crate) struct CommitLogFlushMetrics {
    pub incremental_flushes: u64,
    pub incremental_bytes: u64,
    pub full_flushes: u64,
    pub full_bytes: u64,
    pub syncs: u64,
    pub sync_micros_total: u64,
    pub sync_micros_max: u64,
    pub sync_wait_writers_nanos_total: u64,
    pub sync_wait_writers_nanos_max: u64,
    pub sync_file_lock_wait_nanos_total: u64,
    pub sync_file_lock_wait_nanos_max: u64,
    pub sync_write_micros_total: u64,
    pub sync_write_micros_max: u64,
    pub sync_data_micros_total: u64,
    pub sync_data_micros_max: u64,
    pub sync_parent_dir_micros_total: u64,
    pub sync_parent_dir_micros_max: u64,
    pub failed_sync_ranges: u64,
}

pub(crate) fn flush_metrics() -> CommitLogFlushMetrics {
    CommitLogFlushMetrics {
        incremental_flushes: INCREMENTAL_FLUSHES_TOTAL.load(Ordering::Relaxed),
        incremental_bytes: INCREMENTAL_FLUSH_BYTES_TOTAL.load(Ordering::Relaxed),
        full_flushes: FULL_FLUSHES_TOTAL.load(Ordering::Relaxed),
        full_bytes: FULL_FLUSH_BYTES_TOTAL.load(Ordering::Relaxed),
        syncs: SYNCS_TOTAL.load(Ordering::Relaxed),
        sync_micros_total: SYNC_MICROS_TOTAL.load(Ordering::Relaxed),
        sync_micros_max: SYNC_MICROS_MAX.load(Ordering::Relaxed),
        sync_wait_writers_nanos_total: SYNC_WAIT_WRITERS_NANOS_TOTAL.load(Ordering::Relaxed),
        sync_wait_writers_nanos_max: SYNC_WAIT_WRITERS_NANOS_MAX.load(Ordering::Relaxed),
        sync_file_lock_wait_nanos_total: SYNC_FILE_LOCK_WAIT_NANOS_TOTAL.load(Ordering::Relaxed),
        sync_file_lock_wait_nanos_max: SYNC_FILE_LOCK_WAIT_NANOS_MAX.load(Ordering::Relaxed),
        sync_write_micros_total: SYNC_WRITE_MICROS_TOTAL.load(Ordering::Relaxed),
        sync_write_micros_max: SYNC_WRITE_MICROS_MAX.load(Ordering::Relaxed),
        sync_data_micros_total: SYNC_DATA_MICROS_TOTAL.load(Ordering::Relaxed),
        sync_data_micros_max: SYNC_DATA_MICROS_MAX.load(Ordering::Relaxed),
        sync_parent_dir_micros_total: SYNC_PARENT_DIR_MICROS_TOTAL.load(Ordering::Relaxed),
        sync_parent_dir_micros_max: SYNC_PARENT_DIR_MICROS_MAX.load(Ordering::Relaxed),
        failed_sync_ranges: FAILED_SYNC_RANGES_TOTAL.load(Ordering::Relaxed),
    }
}

fn duration_micros(duration: Duration) -> u64 {
    duration.as_micros().min(u64::MAX as u128) as u64
}

fn update_max_u64(target: &AtomicU64, value: u64) {
    let mut current = target.load(Ordering::Relaxed);
    while value > current {
        match target.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => current = next,
        }
    }
}

fn observe_sync(duration: Duration) {
    let micros = duration_micros(duration);
    SYNC_MICROS_TOTAL.fetch_add(micros, Ordering::Relaxed);
    update_max_u64(&SYNC_MICROS_MAX, micros);
}

/// Whole nanoseconds, saturating at `u64::MAX` (~584 years).
fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

/// The two sync phases that are usually sub-microsecond (no writer in
/// flight; an uncontended file lock) sum exact nanoseconds (t_52de2122):
/// whole microseconds would add 0 for most syncs. A u64 of nanoseconds
/// holds ~584 years, so the sum cannot overflow. The fsync, write and
/// parent-directory phases are system calls of microseconds to
/// milliseconds and stay in microseconds.
fn observe_phase_nanos(total: &AtomicU64, max: &AtomicU64, duration: Duration) {
    let nanos = duration_nanos(duration);
    total.fetch_add(nanos, Ordering::Relaxed);
    update_max_u64(max, nanos);
}

fn observe_wait_writers(duration: Duration) {
    observe_phase_nanos(
        &SYNC_WAIT_WRITERS_NANOS_TOTAL,
        &SYNC_WAIT_WRITERS_NANOS_MAX,
        duration,
    );
}

fn observe_phase(total: &AtomicU64, max: &AtomicU64, duration: Duration) {
    let micros = duration_micros(duration);
    total.fetch_add(micros, Ordering::Relaxed);
    update_max_u64(max, micros);
}

/// Syncs issued, indexed by [`mode_index`]. Exported per mode so a dashboard
/// shows which call the node is really making, not only which it was told to.
static SYNCS_BY_MODE: [AtomicU64; 3] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];

fn mode_index(mode: CommitLogSyncMode) -> usize {
    match mode {
        CommitLogSyncMode::Full => 0,
        CommitLogSyncMode::Barrier => 1,
        CommitLogSyncMode::Fsync => 2,
    }
}

/// Commit-log and directory syncs issued in `mode` since the process started.
pub(crate) fn syncs_issued(mode: CommitLogSyncMode) -> u64 {
    SYNCS_BY_MODE[mode_index(mode)].load(Ordering::Relaxed)
}

/// An interrupted sync is reissued, as `std` does for `sync_all`. The bound
/// only stops a signal storm from spinning forever; it then fails loudly.
#[cfg(target_vendor = "apple")]
const MAX_EINTR_RETRIES: usize = 64;

#[cfg(target_vendor = "apple")]
fn apple_sync(file: &fs::File, mode: CommitLogSyncMode) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    for _ in 0..MAX_EINTR_RETRIES {
        // SAFETY: `fd` is owned by `file`, which outlives the call; none of
        // these calls reads or writes memory through a pointer.
        let rc = unsafe {
            match mode {
                CommitLogSyncMode::Full => libc::fcntl(fd, libc::F_FULLFSYNC),
                CommitLogSyncMode::Barrier => libc::fcntl(fd, libc::F_BARRIERFSYNC),
                // `File::sync_data` would be F_FULLFSYNC on Apple targets.
                CommitLogSyncMode::Fsync => libc::fsync(fd),
            }
        };
        if rc != -1 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
    Err(std::io::Error::other(format!(
        "commit-log {} sync interrupted {MAX_EINTR_RETRIES} times in a row",
        mode.name()
    )))
}

/// Makes `file` durable in `mode`. On non-Apple targets every mode is
/// `fdatasync`, which already flushes the device cache there.
fn sync_file(file: &fs::File, mode: CommitLogSyncMode) -> ferrosa_common::Result<()> {
    #[cfg(target_vendor = "apple")]
    apple_sync(file, mode)?;
    #[cfg(not(target_vendor = "apple"))]
    file.sync_data()?;
    SYNCS_BY_MODE[mode_index(mode)].fetch_add(1, Ordering::Relaxed);
    Ok(())
}

/// Makes a new segment's directory entry durable in `mode`.
///
/// A failure is returned, never retried another way. This used to fall back
/// from `F_FULLFSYNC` to `sync_all` on error, but `sync_all` is itself
/// `F_FULLFSYNC` on Apple targets: the fallback reissued the same call and
/// discarded the first error without a trace.
fn sync_parent_dir(path: &Path, mode: CommitLogSyncMode) -> ferrosa_common::Result<()> {
    if let Some(parent) = path.parent() {
        let dir = fs::File::open(parent)?;
        sync_file(&dir, mode)?;
    }
    Ok(())
}

/// The segment's bytes, and the only place a view of them is formed.
///
/// Several threads write this buffer at once, each owning a disjoint byte
/// range, and std has no primitive that expresses that: the only way into an
/// `UnsafeCell<Vec<u8>>` is as a whole, `&mut Vec<u8>`, and two of those from
/// two writers overlap as *references* even when the bytes they touch do not.
/// That is undefined behaviour under Stacked and Tree Borrows — not a style
/// problem — and it was the append path's shape before this type existed.
///
/// The invariant that replaces it: every reference this type hands out covers
/// exactly one reservation, `[off, off + len)`, and reservation ownership — the
/// CAS in [`Segment::allocate`] returns each offset to one caller — is what
/// makes two of them disjoint. The base pointer is captured once, at
/// construction, because re-deriving it means forming a reference to the `Vec`
/// header that every writer would then have to coordinate on.
///
/// Deliberate follow-up, not smuggled in here: per-writer shards would let each
/// writer own its buffer outright, which removes this raw pointer and both
/// `unsafe impl`s below. That is a redesign of allocation, the flush watermark
/// and the marker chain at once, so it is named here rather than done.
struct SegmentBuffer {
    /// Owns the allocation. Only [`release`](Self::release) replaces it.
    storage: UnsafeCell<Vec<u8>>,
    /// `storage`'s allocation, fixed for the buffer's life: `new` allocates the
    /// whole capacity and nothing resizes it. `release` frees it and drops
    /// `len` to zero, which every accessor checks before touching `base`.
    base: NonNull<u8>,
    /// Allocated bytes, 0 once released.
    ///
    /// Atomic because `buffer_bytes()` reads it while writers hold `&mut` into
    /// the same allocation, where reading the `Vec`'s own length field is a data
    /// race.
    len: AtomicUsize,
    /// One past the highest byte whose write has completed.
    ///
    /// Published `Release` by the writer that filled it and read `Acquire` by a
    /// flusher, so a flusher that acts on this value is guaranteed to see the
    /// bytes below it and can never publish a length whose contents do not exist
    /// yet.
    written: AtomicUsize,
}

impl SegmentBuffer {
    fn new(bytes: Vec<u8>) -> Self {
        let mut bytes = bytes;
        // `as_mut_ptr`, not `as_ptr`: a pointer derived from a shared reference
        // carries read-only permission, and every writer below writes through
        // this one.
        let base = NonNull::new(bytes.as_mut_ptr()).expect("segment buffer is non-empty");
        let len = bytes.len();
        Self {
            storage: UnsafeCell::new(bytes),
            base,
            len: AtomicUsize::new(len),
            written: AtomicUsize::new(0),
        }
    }

    /// Allocated bytes; 0 once [`release`](Self::release) has run.
    fn allocated(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    /// One past the highest byte that has been written.
    fn written(&self) -> usize {
        self.written.load(Ordering::Acquire)
    }

    /// Publishes "every byte below `end` is written".
    fn publish(&self, end: usize) {
        self.written.fetch_max(end, Ordering::Release);
    }

    /// A mutable view of exactly `[off, off + len)` — never of the whole buffer.
    ///
    /// # Safety
    ///
    /// `[off, off + len)` must be owned by the caller: a reservation from
    /// [`Segment::allocate`], or marker bytes the caller reaches under
    /// `marker_link`. No other live view may overlap it.
    // The mutation is interior — that is the whole point of the `UnsafeCell` — and the caller's
    // reservation is the safety condition, so the lint's objection is answered by `unsafe` here
    // rather than by making the API hand out a raw pointer for every caller to dereference.
    #[allow(clippy::mut_from_ref)]
    unsafe fn range_mut(&self, off: usize, len: usize) -> &mut [u8] {
        // Also the guard that a write after `release` panics instead of
        // reaching a freed allocation. One load, and it is the atomic the
        // release path has to update anyway.
        //
        // `checked_add`, not `+`: overflow checks are off in release builds, so an
        // `off` near `usize::MAX` would wrap `off + len` to a small end that passes
        // the bound and form the view far outside the allocation. An end that does
        // not fit in `usize` is outside every buffer.
        let allocated = self.allocated();
        let end = off.checked_add(len);
        assert!(
            end.is_some_and(|end| end <= allocated),
            "segment buffer range {off}..{off}+{len} is outside the {allocated}-byte buffer",
        );
        // SAFETY: the caller owns the range and `off + len` is inside the
        // allocation, so the pointer arithmetic stays in bounds and the view
        // does not overlap any other reservation's.
        unsafe { std::slice::from_raw_parts_mut(self.base.as_ptr().add(off), len) }
    }

    /// A read-only view of `[0, end)`.
    ///
    /// # Safety
    ///
    /// `end` must not exceed [`written`](Self::written) or the allocated
    /// length, and no writer may hold a mutable view of any part of `[0, end)`
    /// while this one lives, because the flusher forms it under `file_handle`
    /// after draining the append path.
    unsafe fn prefix(&self, end: usize) -> &[u8] {
        // `assert!`, not `debug_assert!`: the safety argument below is that `end`
        // is inside the allocation, so the bound must hold in release builds
        // too. It costs one load per flush and it is what turns "the caller
        // promises" into a checked precondition.
        assert!(
            end <= self.allocated(),
            "prefix {end} past the {}-byte allocation",
            self.allocated()
        );
        assert!(
            end <= self.written(),
            "prefix {end} past the {} published bytes",
            self.written()
        );
        // SAFETY: `end` is inside the allocation because the assertions above
        // bound it, and no mutable view overlaps the prefix because the caller
        // holds the lock that excludes the marker patch and the append path.
        unsafe { std::slice::from_raw_parts(self.base.as_ptr(), end) }
    }

    /// Frees the allocation.
    ///
    /// # Safety
    ///
    /// No writer and no flusher may still be able to reach the segment: every
    /// view is derived from `base`, which this frees. The caller holds
    /// `file_handle` — the lock a flusher takes before it forms its view — and
    /// the segment has been rotated out of the active slot.
    unsafe fn release(&self) {
        // Zero the length FIRST, then free. The other order leaves a window in
        // which `allocated()` still reports the old size while `base` is already
        // dangling, so a concurrent `range_mut` would pass its guard and write
        // into freed memory. With this order the guard fails closed.
        self.len.store(0, Ordering::Release);
        // SAFETY: exclusive by the caller's precondition. Replacing the `Vec`
        // drops the old allocation.
        unsafe { *self.storage.get() = Vec::new() };
    }
}

#[cfg(test)]
type DiscardCheckedHook = Box<dyn FnOnce(&Segment) + Send>;

/// A fixed-size byte buffer with lock-free CAS allocation for commit log entries.
///
/// The segment is `Send + Sync` because concurrent access to the buffer is
/// mediated by the atomic position: each writer exclusively owns the byte
/// range returned by [`allocate()`](Self::allocate).
pub struct Segment {
    /// Segment identifier (monotonically increasing).
    pub id: u64,

    /// Pre-allocated buffer of `capacity` bytes, zeroed.
    ///
    /// A [`SegmentBuffer`], so a writer can only ever get a view of its own
    /// reserved range. See that type for why the bytes must not be reached as a
    /// whole while other writers hold ranges.
    buffer: SegmentBuffer,

    /// Next write offset. Atomically advanced by `allocate()`.
    position: AtomicU64,

    /// Maximum usable bytes in the buffer.
    capacity: usize,

    /// When this segment was created (for age-based rotation).
    created_at: Instant,

    /// File path for this segment.
    path: PathBuf,

    /// Tables with uncommitted data in this segment.
    ///
    /// Offsets are advanced with CAS through immutable table snapshots.
    /// A retired sentinel and identity-checked removal prevent discard from
    /// erasing a newer write. First table registration copies metadata only.
    dirty_tables: ArcSwap<HashMap<TableId, Arc<AtomicU64>>>,
    #[cfg(test)]
    discard_checked_hook: Mutex<Option<DiscardCheckedHook>>,

    /// Number of writers currently between `allocate()` and `write_entry()`
    /// completion. `flush_to_disk()` waits for this to reach zero before
    /// reading the buffer, ensuring no partially-written entries are captured.
    in_flight_writers: AtomicU64,

    /// Flushers queued on `file_handle`: the depth of the group a single
    /// flush can make durable together.
    flush_waiters: AtomicU64,
    sealed: std::sync::atomic::AtomicBool,

    /// Persistent file handle for incremental flush. Opened on first flush,
    /// reused for subsequent appends. Its mutex is the flush lock: held while
    /// a flusher chooses its range, NOT while it writes and syncs (a claimed
    /// range holds its own `Arc` of the file).
    file_handle: Mutex<Option<Arc<std::fs::File>>>,

    /// Byte position up to which data has been flushed AND synced. Every byte
    /// below it is durable and is never written again. Only advanced under
    /// `flight`, after the sync succeeds and every earlier claimed range has
    /// been published. While the chain is open it is always the offset of a
    /// reserved head slot that is not yet on disk.
    last_flushed: AtomicU64,

    /// Claimed-but-unpublished flush ranges; see `flush_through`.
    flight: Mutex<FlightState>,
    /// Signalled whenever a claimed range is published or fails.
    flight_done: parking_lot::Condvar,

    /// Offset of the CURRENT section's head marker slot: reserved, not yet
    /// written to the buffer with its final value, never yet on disk. The
    /// next flush writes it with `next` = the slot it reserves.
    ///
    /// Only ever read or written under `marker_link`. It stays an atomic so
    /// the field carries no interior-mutability ceremony of its own; the lock
    /// is what makes the read-modify-write a single step.
    head_marker_offset: AtomicU64,

    /// Set (under `marker_link`) once the final head has been written with
    /// `next = 0`. After that no marker is ever written again and flushes
    /// carry the segment up to its allocation position.
    chain_closed: std::sync::atomic::AtomicBool,

    /// Serializes slot reservation together with writing the head that points
    /// at the reserved slot.
    ///
    /// The chain must come out in ALLOCATION order. Reserving the slot and
    /// linking the head to it under one lock makes "reserved earlier" and
    /// "sits earlier in the file" the same fact, so every `next` points
    /// forward to the very next head.
    ///
    /// It guards the eight-byte buffer writes only, not the file I/O, so
    /// concurrent flushers still sync in parallel.
    marker_link: Mutex<()>,

    /// The system call every sync of this segment issues.
    sync_mode: CommitLogSyncMode,

    /// `Some` for a v2 (fnf-framed) segment: its registry, slot table and
    /// section cursor. For v2, `position` is a packed `(slot, offset)` word
    /// (`segment_v2::pack`) and the head slot is a 38-byte frame prefix.
    v2: Option<Box<V2State>>,

    /// Runs between a v2 writer's allocation and its encode, so a test can
    /// park a writer there.
    #[cfg(test)]
    after_v2_allocate_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,

    /// Injected sync delays and failures for tests.
    #[cfg(any(test, feature = "test-support"))]
    sync_faults: Arc<SyncFaults>,
}

/// One scripted sync: how long it takes and whether it fails.
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, Default)]
pub struct SyncFault {
    /// Added to the real sync, as a slow device would.
    pub delay: Duration,
    /// Report the sync as failed (after the delay) without trusting its bytes.
    pub fail: bool,
}

/// Test-only fault injection for the commit-log device sync, shared by every
/// segment of one commit log (rotation hands it to the next segment).
///
/// A scripted fault, if any, applies to the next flush to choose its range;
/// otherwise every sync takes the simulated device's latency, if one is set
/// ([`simulate_device`](Self::simulate_device)). Every successful
/// sync records the byte range it made durable, so a test can check that no
/// write was acknowledged before its bytes were synced.
#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct SyncFaults {
    default_delay_micros: AtomicU64,
    script: Mutex<std::collections::VecDeque<SyncFault>>,
    synced: Mutex<Vec<(u64, u64, u64)>>,
    hold: Mutex<Option<Arc<SyncHold>>>,
    /// Device syncs that have started (their write is done).
    entered: Mutex<u64>,
    entered_changed: parking_lot::Condvar,
}

/// A device sync held open by a test: the sync that takes it blocks after
/// its write until [`release`](Self::release), so a test can order other
/// work against a sync that is known to be in flight.
#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub struct SyncHold {
    /// `(entered, released)`.
    state: Mutex<(bool, bool)>,
    changed: parking_lot::Condvar,
}

#[cfg(any(test, feature = "test-support"))]
impl SyncHold {
    /// Whether a sync took the hold within `timeout`.
    pub fn wait_entered(&self, timeout: Duration) -> bool {
        let mut state = self.state.lock();
        let deadline = Instant::now() + timeout;
        // Each wait ends at the deadline at the latest.
        while !state.0 {
            if self.changed.wait_until(&mut state, deadline).timed_out() {
                return state.0;
            }
        }
        true
    }

    /// Lets the held sync finish. Idempotent.
    pub fn release(&self) {
        self.state.lock().1 = true;
        self.changed.notify_all();
    }

    fn block(&self) {
        let mut state = self.state.lock();
        state.0 = true;
        self.changed.notify_all();
        // Bounded by the test, which always releases (see its guard).
        while !state.1 {
            self.changed.wait(&mut state);
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl SyncFaults {
    /// Holds the next flush's device sync open until the returned hold is
    /// released.
    pub fn hold_next(&self) -> Arc<SyncHold> {
        let hold = Arc::new(SyncHold::default());
        *self.hold.lock() = Some(Arc::clone(&hold));
        hold
    }

    fn take_hold(&self) -> Option<Arc<SyncHold>> {
        self.hold.lock().take()
    }

    fn note_sync_entered(&self) {
        *self.entered.lock() += 1;
        self.entered_changed.notify_all();
    }

    /// Waits until `n` device syncs have started, for at most `timeout`, and
    /// returns how many have.
    pub fn wait_syncs_entered(&self, n: u64, timeout: Duration) -> u64 {
        let mut entered = self.entered.lock();
        let deadline = Instant::now() + timeout;
        // Each wait ends at the deadline at the latest.
        while *entered < n {
            if self
                .entered_changed
                .wait_until(&mut entered, deadline)
                .timed_out()
            {
                break;
            }
        }
        *entered
    }

    /// Stand in for the device: every unscripted sync takes `latency` and
    /// leaves the disk alone. `Duration::ZERO` gives the real device back.
    ///
    /// A delay on top of the real sync cannot time queueing: one 235 ms stall
    /// of a shared disk reads the same as waiting behind another sync.
    pub fn simulate_device(&self, latency: Duration) {
        self.default_delay_micros
            .store(duration_micros(latency), Ordering::Release);
    }

    fn simulates_device(&self) -> bool {
        self.default_delay_micros.load(Ordering::Acquire) != 0
    }

    /// Script the next flush (in the order flushes choose their ranges).
    pub fn push(&self, fault: SyncFault) {
        self.script.lock().push_back(fault);
    }

    fn next(&self) -> SyncFault {
        self.script.lock().pop_front().unwrap_or(SyncFault {
            delay: Duration::from_micros(self.default_delay_micros.load(Ordering::Acquire)),
            fail: false,
        })
    }

    fn record(&self, segment_id: u64, start: u64, end: u64) {
        self.synced.lock().push((segment_id, start, end));
    }

    /// How far `[0, n)` of `segment_id` is covered by syncs that completed
    /// successfully, merging their ranges from offset 0.
    pub fn synced_prefix(&self, segment_id: u64) -> u64 {
        let mut ranges: Vec<(u64, u64)> = self
            .synced
            .lock()
            .iter()
            .filter(|(id, _, _)| *id == segment_id)
            .map(|(_, start, end)| (*start, *end))
            .collect();
        ranges.sort_unstable();
        let mut covered = 0;
        for (start, end) in ranges {
            if start > covered {
                break;
            }
            covered = covered.max(end);
        }
        covered
    }
}

/// What [`Segment::reserve_v2_close`] reserved.
struct V2CloseReservation {
    /// One past the section's last slot.
    slot_end: u32,
    /// One past the section's last entry byte: where the trailer goes.
    entries_end: u64,
    /// The next section's head, or `None` when this close was final.
    next_head: Option<u64>,
}

/// Flush ranges claimed under the flush lock and written outside it.
#[derive(Default)]
struct FlightState {
    /// End of the highest claimed range: the next flush claims from here.
    /// Never below `last_flushed`; a failed sync rolls it back to it.
    planned: u64,
    /// Claimed ranges not yet published or failed.
    in_flight: usize,
    /// Bumped by a failed sync: every range or waiter of an older epoch fails.
    epoch: u64,
    /// Callers waiting for another caller's range, so a test can order a
    /// later flush after the wait began.
    #[cfg(any(test, feature = "test-support"))]
    waiting: usize,
}

/// Sync ranges that failed, each failing every later unpublished range.
static FAILED_SYNC_RANGES_TOTAL: AtomicU64 = AtomicU64::new(0);

#[derive(Default)]
struct SyncPhaseDurations {
    wait_writers: Duration,
    file_lock_wait: Duration,
    write: Duration,
    sync_data: Duration,
    parent_dir_sync: Duration,
}

fn slow_sync_warn_threshold() -> Duration {
    static THRESHOLD_MICROS: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    Duration::from_micros(*THRESHOLD_MICROS.get_or_init(|| {
        std::env::var("FERROSA_COMMITLOG_SLOW_SYNC_WARN_MILLIS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(|v| v.saturating_mul(1_000))
            .unwrap_or(250_000)
    }))
}

fn maybe_warn_slow_sync(
    segment_id: u64,
    written: usize,
    total: Duration,
    phases: &SyncPhaseDurations,
) {
    if total < slow_sync_warn_threshold() {
        return;
    }
    tracing::warn!(
        segment_id,
        written,
        total_ms = total.as_secs_f64() * 1_000.0,
        wait_writers_ms = phases.wait_writers.as_secs_f64() * 1_000.0,
        file_lock_wait_ms = phases.file_lock_wait.as_secs_f64() * 1_000.0,
        write_ms = phases.write.as_secs_f64() * 1_000.0,
        sync_data_ms = phases.sync_data.as_secs_f64() * 1_000.0,
        parent_dir_sync_ms = phases.parent_dir_sync.as_secs_f64() * 1_000.0,
        "commitlog: slow sync"
    );
}

// SAFETY: `Segment`'s only field that is not `Send + Sync` on its own is its
// `SegmentBuffer` — `UnsafeCell<Vec<u8>>` and `NonNull<u8>` are deliberately
// neither. What discharges them is that buffer's invariant: every reference it
// hands out covers one reservation, the CAS in `allocate` returns each offset to
// exactly one writer so two writers' views cannot overlap, a reader only views
// the published prefix whose bytes are complete, and the one writer that reaches
// backwards (the marker patch) is synchronized against the flusher by
// `file_handle`; std has no disjoint-mutable-ranges primitive to do it instead.
unsafe impl Send for Segment {}
unsafe impl Sync for Segment {}

impl Segment {
    /// Creates a new segment with the given ID and capacity.
    ///
    /// The buffer is pre-allocated and zeroed. The 17-byte header is written
    /// immediately and the 8-byte slot at `HEADER_SIZE` is reserved as the
    /// first section's head; that marker is written by the first flush that
    /// closes a non-empty section. Syncs use the default, power-loss durable
    /// [`CommitLogSyncMode::Full`].
    pub fn new(id: u64, size: usize, dir: &Path) -> Self {
        Self::with_sync_mode(id, size, dir, CommitLogSyncMode::default())
    }

    /// Like [`new`](Self::new), syncing in `sync_mode`.
    pub fn with_sync_mode(id: u64, size: usize, dir: &Path, sync_mode: CommitLogSyncMode) -> Self {
        Self::with_format(id, size, dir, sync_mode, CommitLogFormat::Legacy)
    }

    /// Like [`with_sync_mode`](Self::with_sync_mode), writing `format`.
    pub fn with_format(
        id: u64,
        size: usize,
        dir: &Path,
        sync_mode: CommitLogSyncMode,
        format: CommitLogFormat,
    ) -> Self {
        let v2 = match format {
            CommitLogFormat::Legacy => None,
            CommitLogFormat::Fnf => {
                assert!(
                    size as u64 <= OFFSET_MASK,
                    "a v2 segment holds at most 4 GiB; {size} bytes asked for"
                );
                Some(Box::new(V2State::new(size, V2Tunables::get())))
            }
        };
        let head_len = if v2.is_some() {
            SECTION_PREFIX_LEN
        } else {
            SYNC_MARKER_SIZE
        };
        let initial = (HEADER_SIZE + head_len) as u64;
        assert!(
            size >= initial as usize + ENTRY_OVERHEAD,
            "segment size too small: need at least {} bytes",
            initial as usize + ENTRY_OVERHEAD
        );

        let mut buffer = vec![0u8; size];

        // Write the segment header (17 bytes).
        let descriptor = if v2.is_some() {
            SegmentDescriptor::v2(id)
        } else {
            SegmentDescriptor::new(id)
        };
        descriptor.write_to(&mut buffer[..HEADER_SIZE]);
        // The slot at HEADER_SIZE stays zero: it is the first section's head,
        // written once by the flush that closes that section.

        let path = dir.join(format!("commitlog-{id}.log"));

        // Everything up to the first marker exists, so it is the buffer's first
        // published length: a flusher that ran before any entry would write the
        // header and marker and stop there.
        let buffer = SegmentBuffer::new(buffer);
        buffer.publish(initial as usize);

        Segment {
            id,
            buffer,
            position: AtomicU64::new(initial),
            capacity: size,
            created_at: Instant::now(),
            path,
            dirty_tables: ArcSwap::from_pointee(HashMap::new()),
            #[cfg(test)]
            discard_checked_hook: Mutex::new(None),
            in_flight_writers: AtomicU64::new(0),
            flush_waiters: AtomicU64::new(0),
            sealed: std::sync::atomic::AtomicBool::new(false),
            file_handle: Mutex::new(None),
            last_flushed: AtomicU64::new(0),
            flight: Mutex::new(FlightState::default()),
            flight_done: parking_lot::Condvar::new(),
            head_marker_offset: AtomicU64::new(HEADER_SIZE as u64),
            chain_closed: std::sync::atomic::AtomicBool::new(false),
            marker_link: Mutex::new(()),
            sync_mode,
            v2,
            #[cfg(test)]
            after_v2_allocate_hook: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            sync_faults: Arc::default(),
        }
    }

    /// The format this segment is written in.
    pub fn format(&self) -> CommitLogFormat {
        if self.v2.is_some() {
            CommitLogFormat::Fnf
        } else {
            CommitLogFormat::Legacy
        }
    }

    /// Bytes reserved at each section's start: the 8-byte head marker, or
    /// the 38-byte v2 frame prefix.
    fn head_len(&self) -> u64 {
        if self.v2.is_some() {
            SECTION_PREFIX_LEN as u64
        } else {
            SYNC_MARKER_SIZE as u64
        }
    }

    /// The next free byte offset (the low half of a v2 allocation word).
    fn offset_now(&self) -> u64 {
        self.position.load(Ordering::Acquire) & OFFSET_MASK
    }

    /// Park the next v2 writer between allocation and encode.
    #[cfg(test)]
    pub(crate) fn set_after_v2_allocate_hook(&self, hook: impl FnOnce() + Send + 'static) {
        *self.after_v2_allocate_hook.lock() = Some(Box::new(hook));
    }

    /// Shares one commit log's section fence with this segment, so a section
    /// it cannot seal refuses the whole log's later writes. No-op for legacy.
    pub(crate) fn with_fence(mut self, fence: Arc<segment_v2::SectionFence>) -> Self {
        if let Some(v2) = self.v2.as_deref_mut() {
            v2.fence = fence;
        }
        self
    }

    /// Shrinks the v2 max section of this segment alone.
    #[cfg(test)]
    pub(crate) fn set_v2_max_section_for_test(&self, bytes: usize) {
        let v2 = self.v2.as_deref().expect("a v2 segment");
        v2.max_section.store(bytes as u64, Ordering::Relaxed);
    }

    /// Shortens (or lengthens) the v2 slot deadline of this segment alone.
    #[cfg(test)]
    pub(crate) fn set_v2_slot_wait_for_test(&self, wait: Duration) {
        let v2 = self.v2.as_deref().expect("a v2 segment");
        v2.slot_wait_ms
            .store(wait.as_millis() as u64, Ordering::Relaxed);
    }

    /// Share one commit log's sync fault injection with this segment.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn with_sync_faults(mut self, faults: Arc<SyncFaults>) -> Self {
        self.sync_faults = faults;
        self
    }

    /// The system call this segment's syncs issue.
    pub fn sync_mode(&self) -> CommitLogSyncMode {
        self.sync_mode
    }

    /// Atomically allocates `entry_total_size` bytes from the segment buffer.
    ///
    /// Returns the start offset of the exclusively-owned byte range, or `None`
    /// if the allocation would exceed segment capacity.
    ///
    /// This is the hot path — no locks, just a CAS loop.
    pub fn allocate(&self, entry_total_size: usize) -> Option<u64> {
        assert!(
            self.v2.is_none(),
            "segment {}: a v2 segment allocates through append_v2, never the legacy path",
            self.id
        );
        loop {
            let current = self.position.load(Ordering::Acquire);
            let new_pos = current + entry_total_size as u64;

            if new_pos > self.capacity as u64 {
                return None;
            }

            match self.position.compare_exchange(
                current,
                new_pos,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(current),
                Err(_) => segment_v2::note_alloc_cas_retry(), // Another thread won; retry.
            }
        }
    }

    /// Atomically allocates space AND increments the in-flight writer counter.
    ///
    /// This is the same as `allocate()` but also tracks the writer for
    /// `flush_to_disk()` coordination. The caller MUST call `writer_done()`
    /// after writing the entry AND publishing all of its dirty-table positions.
    ///
    /// Used by `CommitLog::append()` to close the window between allocation
    /// and entry write where flush could read partially-written data.
    pub fn allocate_and_begin_write(&self, entry_total_size: usize) -> Option<u64> {
        // Increment FIRST so that flush_to_disk() will wait for us even if
        // another thread interleaves between our CAS success and write_entry().
        self.in_flight_writers.fetch_add(1, Ordering::SeqCst);
        if self.sealed.load(Ordering::SeqCst) {
            self.in_flight_writers.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        match self.allocate(entry_total_size) {
            Some(offset) => Some(offset),
            None => {
                // Allocation failed (segment full) — undo the increment.
                self.in_flight_writers.fetch_sub(1, Ordering::SeqCst);
                None
            }
        }
    }

    /// Bytes an entry may end at in a v2 segment: the last section's trailer
    /// reserve and one more frame prefix stay free, so a close always fits.
    fn v2_entry_limit(&self, v2: &V2State) -> u64 {
        (self.capacity as u64).saturating_sub(v2.trailer_reserve as u64 + SECTION_PREFIX_LEN as u64)
    }

    /// One CAS for a v2 entry's bytes AND its slot (decision D7), counting
    /// the writer in `in_flight_writers` first, as
    /// [`allocate_and_begin_write`](Self::allocate_and_begin_write) does.
    /// Nothing is reserved unless it returns [`V2Alloc::Placed`].
    fn allocate_v2(&self, v2: &V2State, total: usize) -> V2Alloc {
        self.in_flight_writers.fetch_add(1, Ordering::SeqCst);
        if self.sealed.load(Ordering::SeqCst) {
            self.in_flight_writers.fetch_sub(1, Ordering::SeqCst);
            return V2Alloc::Rotate;
        }
        let limit = self.v2_entry_limit(v2);
        // Every section stays within `max_section`, prefix and the largest
        // trailer included, so the reader never buffers more than that.
        let section_room = v2.max_section().saturating_sub(v2.trailer_reserve as u64);
        let mut current = self.position.load(Ordering::Acquire);
        loop {
            let (slot, offset) = segment_v2::unpack(current);
            let end = offset + total as u64;
            let slot_free = (slot as usize) < v2.slot_count;
            if !slot_free || end > limit {
                if !slot_free && slot != CLOSED_SLOTS && end <= limit {
                    segment_v2::note_slot_exhausted(self.id, v2.slot_count);
                }
                self.in_flight_writers.fetch_sub(1, Ordering::SeqCst);
                return V2Alloc::Rotate;
            }
            // A stale head is older, so the check is only ever stricter.
            let head = self.head_marker_offset.load(Ordering::Acquire);
            let has_entries = offset > head + SECTION_PREFIX_LEN as u64;
            if has_entries && end.saturating_sub(head) > section_room {
                self.in_flight_writers.fetch_sub(1, Ordering::SeqCst);
                return V2Alloc::CloseSection;
            }
            let next = segment_v2::pack(slot + 1, end);
            match self.position.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return V2Alloc::Placed(offset, slot),
                Err(seen) => {
                    segment_v2::note_alloc_cas_retry();
                    current = seen;
                }
            }
        }
    }

    /// Appends one v2 entry: registry lookup (one snapshot load once the table
    /// and id prefix are registered), stage the entry (size, encode and
    /// checksum in one pass), one CAS, copy it in, then publish the bytes and
    /// the slot. Returns the entry's position and
    /// total size with the writer still counted in flight (the caller marks
    /// dirty tables, then calls [`writer_done`](Self::writer_done)).
    ///
    /// `Ok(None)`: the segment cannot take it (full, out of slots or table
    /// names, sealed); rotate and retry. Nothing fails after the allocation,
    /// so an allocated slot is always filled.
    pub(crate) fn append_v2<'t, R: super::v2_codec::RowSource>(
        &self,
        table: impl Into<TableRef<'t>>,
        parts: &MutationParts<'_, R>,
    ) -> ferrosa_common::Result<Option<(CommitLogPosition, usize)>> {
        let table = table.into();
        let Some(v2) = self.v2.as_deref() else {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {} is legacy; append_v2 called on it",
                self.id
            )));
        };
        let placed = match table.key {
            Some(key) => v2.registry.placed_by_key(key.0, &parts.mutation_id),
            None => v2
                .registry
                .placed(table.keyspace, table.table, &parts.mutation_id),
        };
        debug_assert!(
            table.key.is_none()
                || placed.is_none()
                || placed
                    == v2
                        .registry
                        .placed(table.keyspace, table.table, &parts.mutation_id),
            "a TableKey placed {}.{} at another table",
            table.keyspace,
            table.table
        );
        let at = match placed {
            Some((table, id_dict)) => EntryAt { table, id_dict },
            None => match self.register_v2(v2, table, &parts.mutation_id)? {
                Some(at) => at,
                None => return Ok(None),
            },
        };
        // Taken, not borrowed: nothing is held across the inline section close
        // below, and a nested append (there is none) would stage into a fresh
        // buffer rather than panic.
        let mut stage = V2_STAGE.take();
        let placed = self.place_v2(v2, &mut stage, at, parts);
        if stage.capacity() <= super::v2_codec::STAGE_MAX * 2 {
            V2_STAGE.set(stage);
        }
        placed
    }

    /// The registry's slow path: registers the table and the id's prefix as
    /// needed. `Ok(None)`: the trailer cannot list the table; rotate.
    fn register_v2(
        &self,
        v2: &V2State,
        table: TableRef<'_>,
        mutation_id: &[u8; 16],
    ) -> ferrosa_common::Result<Option<EntryAt>> {
        let index = match v2.registry.index_of(self.id, table.keyspace, table.table) {
            Lookup::Index(index) => {
                if let Some(key) = table.key {
                    v2.registry.bind_key(key.0, index);
                }
                index
            }
            Lookup::Full if v2.registry.fits_alone(table.keyspace, table.table) => return Ok(None),
            Lookup::Full => {
                return Err(ferrosa_common::Error::InvalidData(format!(
                    "commit log v2: table name {}.{} does not fit the {}-byte trailer reserve \
                     ({}); raise it",
                    table.keyspace,
                    table.table,
                    v2.trailer_reserve,
                    V2Tunables::TRAILER_RESERVE_ENV
                )))
            }
        };
        // Looked up before the allocation, as the table is: a prefix registered here is in
        // every trailer frozen after this point, so the section the entry lands in lists it.
        Ok(Some(EntryAt {
            table: index,
            id_dict: v2.registry.id_dict(self.id, mutation_id),
        }))
    }

    /// The rest of [`append_v2`](Self::append_v2), once the registry has
    /// placed the entry: stage it (size, encode and checksum in one pass),
    /// allocate, then copy it into the reservation and publish.
    fn place_v2<R: super::v2_codec::RowSource>(
        &self,
        v2: &V2State,
        stage: &mut Vec<u8>,
        at: EntryAt,
        parts: &MutationParts<'_, R>,
    ) -> ferrosa_common::Result<Option<(CommitLogPosition, usize)>> {
        let staged = parts
            .stage(stage, at, v2.base_ts)
            .map_err(ferrosa_common::Error::from)?;
        let total = match staged {
            Staged::Entry { crc, .. } => crc.len as usize,
            Staged::TooLarge(size) => size.total,
        };
        // Saturating: a segment smaller than its trailer reserve has no room
        // at all, and refuses every entry below rather than underflowing.
        let in_segment = self
            .v2_entry_limit(v2)
            .saturating_sub((HEADER_SIZE + SECTION_PREFIX_LEN) as u64);
        let in_section = v2
            .max_section()
            .saturating_sub((v2.trailer_reserve + SECTION_PREFIX_LEN) as u64);
        let largest = in_segment.min(in_section);
        if total as u64 > largest {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "commit log entry ({total} bytes) exceeds the v2 {largest}-byte entry limit; \
                 increase segment_size or {}",
                V2Tunables::MAX_SECTION_ENV
            )));
        }
        let (offset, slot) = match self.allocate_v2_closing_full_sections(v2, total)? {
            Some(placed) => placed,
            None => return Ok(None),
        };
        let mut guard = V2SlotGuard {
            segment: self,
            v2,
            slot,
            armed: true,
        };
        // Taken first: an `if let` would hold the lock while the hook parks,
        // and block every other writer's own take.
        #[cfg(test)]
        let hook = self.after_v2_allocate_hook.lock().take();
        #[cfg(test)]
        if let Some(hook) = hook {
            hook();
        }
        match staged {
            Staged::Entry { start, crc } => self.write_v2_entry(v2, offset, slot, total, |buf| {
                buf.copy_from_slice(&stage[start..]);
                crc
            }),
            Staged::TooLarge(size) => self.write_v2_entry(v2, offset, slot, total, |buf| {
                parts.encode(buf, size, at, v2.base_ts)
            }),
        }
        guard.armed = false;
        Ok(Some((
            CommitLogPosition {
                segment_id: self.id,
                offset,
            },
            total,
        )))
    }

    /// [`allocate_v2`](Self::allocate_v2), closing the open section (a flush)
    /// when the entry would grow it past `max_section`. `None`: rotate.
    fn allocate_v2_closing_full_sections(
        &self,
        v2: &V2State,
        total: usize,
    ) -> ferrosa_common::Result<Option<(u64, u32)>> {
        // One close empties the section, and the entry fits an empty one (the
        // caller checked), so a third attempt fails only if other writers
        // refilled it twice in between.
        for _ in 0..8 {
            match self.allocate_v2(v2, total) {
                V2Alloc::Placed(offset, slot) => return Ok(Some((offset, slot))),
                V2Alloc::Rotate => return Ok(None),
                V2Alloc::CloseSection => {
                    segment_v2::note_inline_section_close();
                    self.flush_to_disk()?;
                }
            }
        }
        Err(ferrosa_common::Error::InvalidData(format!(
            "commit-log segment {}: no room in a section for a {total}-byte entry after 8 \
             section closes",
            self.id
        )))
    }

    /// Fills the writer's own reservation (`fill` gets exactly `len` bytes:
    /// it copies a staged entry in, or encodes one in place) and publishes it.
    ///
    /// # Safety Argument
    ///
    /// As [`write_entry`](Self::write_entry): `allocate_v2`'s CAS returned
    /// `[offset, offset + len)` to this writer alone, so the view covers
    /// exactly the bytes it owns. The bytes are published, then the slot
    /// `Release`, so a flusher that sees the slot sees the bytes.
    fn write_v2_entry(
        &self,
        v2: &V2State,
        offset: u64,
        slot: u32,
        len: usize,
        fill: impl FnOnce(&mut [u8]) -> EntryCrc,
    ) {
        let off = offset as usize;
        // SAFETY: this writer owns [off, off + len) because `allocate_v2`'s
        // single CAS on the packed `(slot, offset)` word moved the offset past
        // it for this writer alone, so no other writer and no close (which
        // reserves only past the offset it CASes) holds an overlapping range;
        // the bytes are published before the slot, so a flusher that sees the
        // slot never reads a half-written view.
        let buf = unsafe { self.buffer.range_mut(off, len) };
        let crc = fill(buf);
        assert_eq!(
            crc.len as usize, len,
            "a v2 entry must fill its reservation"
        );
        self.buffer.publish(off + len);
        let slots = v2.slots.load();
        let slots = slots
            .as_ref()
            .expect("a v2 slot table is released only after its writers drained");
        slots.publish(slot, crc);
    }

    /// Prevent delayed holders of the old active Arc from allocating after
    /// rotation, then drain every admitted writer before the final snapshot.
    pub(crate) fn seal_writes(&self) {
        self.sealed.store(true, Ordering::SeqCst);
        while self.in_flight_writers.load(Ordering::SeqCst) != 0 {
            std::thread::yield_now();
        }
    }

    /// Decrements the in-flight writer count after entry bytes and dirty-table
    /// positions are published. Paired with `allocate_and_begin_write`. Rotation
    /// may expose the segment to reclamation as soon as this fence drains.
    pub fn writer_done(&self) {
        self.in_flight_writers.fetch_sub(1, Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn writers_in_flight_for_test(&self) -> u64 {
        self.in_flight_writers.load(Ordering::SeqCst)
    }

    /// Spins until all in-flight writers have completed their entries.
    /// Called by `flush_to_disk()` before reading the buffer.
    fn wait_for_writers(&self) -> Duration {
        let started = Instant::now();
        let mut spins = 0;
        while self.in_flight_writers.load(Ordering::Acquire) > 0 {
            spins += 1;
            if spins > 1000 {
                std::thread::yield_now();
            } else {
                std::hint::spin_loop();
            }
        }
        started.elapsed()
    }

    /// Writes a mutation entry at the given offset.
    ///
    /// The entry format is: entry_size (u32) + size_crc (u32) + payload + payload_crc (u32).
    ///
    /// The caller MUST call `writer_begin()` before this method and
    /// `writer_done()` after it returns to coordinate with `flush_to_disk()`.
    ///
    /// # Safety Argument
    ///
    /// The view taken below covers `[offset, offset + total_size)` and nothing
    /// else. `offset` came from [`allocate()`](Self::allocate), whose CAS returns
    /// each offset to exactly one caller, so writer w owns `[off, off + len)`
    /// and no two writers' views overlap — the bytes are disjoint and so are the
    /// references. The length is published `Release` after the last byte is
    /// written, which pairs with the flusher's `Acquire` load, so a flush can
    /// only ever include bytes that exist.
    pub fn write_entry(&self, offset: u64, mutation: &Mutation) -> CommitLogPosition {
        let payload_size = mutation.serialized_size();
        let total_size = ENTRY_OVERHEAD + payload_size;
        let off = offset as usize;

        debug_assert!(
            off + total_size <= self.capacity,
            "write_entry: offset {off} + size {total_size} exceeds capacity {}",
            self.capacity
        );

        // SAFETY: this writer owns [off, off + total_size) — the reservation
        // came from `allocate`, so no other writer holds an overlapping range,
        // and the slice is scoped to those bytes rather than to the buffer.
        let buf = unsafe { self.buffer.range_mut(off, total_size) };

        // 1. Write entry_size (payload size as u32, big-endian).
        let entry_size_bytes = (payload_size as u32).to_be_bytes();
        buf[..4].copy_from_slice(&entry_size_bytes);

        // 2. Write size_crc (CRC32 of the 4 entry_size bytes).
        let size_crc = crc32fast::hash(&entry_size_bytes);
        buf[4..8].copy_from_slice(&size_crc.to_be_bytes());

        // 3. Write payload (serialized mutation).
        let payload_start = 8;
        let payload_end = payload_start + payload_size;
        mutation.serialize_into(&mut buf[payload_start..payload_end]);

        // 4. Write payload_crc (CRC32 of payload bytes).
        let payload_crc = crc32fast::hash(&buf[payload_start..payload_end]);
        buf[payload_end..payload_end + 4].copy_from_slice(&payload_crc.to_be_bytes());

        // The entry exists only once every byte above is down; `Release` is what
        // stops a flusher from believing otherwise.
        self.buffer.publish(off + total_size);

        CommitLogPosition {
            segment_id: self.id,
            offset,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn write_single_row_entry(
        &self,
        offset: u64,
        mutation_id: [u8; 16],
        keyspace: &str,
        table: &str,
        key: &DecoratedKey,
        row: &Row,
        timestamp: i64,
    ) -> CommitLogPosition {
        let payload_size = Mutation::serialized_size_for_single_row(keyspace, table, key, row);
        let total_size = ENTRY_OVERHEAD + payload_size;
        let off = offset as usize;

        debug_assert!(
            off + total_size <= self.capacity,
            "write_single_row_entry: offset {off} + size {total_size} exceeds capacity {}",
            self.capacity
        );

        // SAFETY: as `write_entry` — `allocate` returned this offset to this
        // writer alone, so the view covers exactly the bytes it owns.
        let buf = unsafe { self.buffer.range_mut(off, total_size) };

        let entry_size_bytes = (payload_size as u32).to_be_bytes();
        buf[..4].copy_from_slice(&entry_size_bytes);

        let size_crc = crc32fast::hash(&entry_size_bytes);
        buf[4..8].copy_from_slice(&size_crc.to_be_bytes());

        let payload_start = 8;
        let payload_end = payload_start + payload_size;
        Mutation::serialize_single_row_into(
            mutation_id,
            keyspace,
            table,
            key,
            row,
            timestamp,
            &mut buf[payload_start..payload_end],
        );

        let payload_crc = crc32fast::hash(&buf[payload_start..payload_end]);
        buf[payload_end..payload_end + 4].copy_from_slice(&payload_crc.to_be_bytes());

        self.buffer.publish(off + total_size);

        CommitLogPosition {
            segment_id: self.id,
            offset,
        }
    }

    /// Closes the current section and returns the offset the flush must write
    /// up to (exclusive). Every byte below the returned offset is either
    /// already complete or belongs to a writer counted in `in_flight_writers`,
    /// so the caller must still `wait_for_writers` before reading the buffer.
    ///
    /// Three cases, all decided under `marker_link`:
    ///
    /// * **Chain closed** (final head already written with `next = 0`): the
    ///   last section runs to EOF, so the flush covers the whole allocation
    ///   position. No marker is written.
    /// * **Empty section** (nothing allocated since the head slot): there is
    ///   nothing to close. The flush end is the head slot itself, which leaves
    ///   any earlier, not yet durable section (a failed flush) to be written.
    ///   Without this, every idle periodic tick would burn eight bytes and a
    ///   sync.
    /// * **Otherwise** reserve the next slot `S` and write the current head
    ///   with `next = S`. The flush end is `S`: up to, not including, the new
    ///   slot, whose bytes are only written by the flush that closes ITS
    ///   section. If no slot fits, or the segment is sealed for rotation, the
    ///   head is written with `next = 0`, the chain is closed and the segment
    ///   is sealed so it never takes another append.
    ///
    /// Ordering. The head being written lies below `S`, and any flusher whose
    /// end exceeds the head obtained that end from this function after we
    /// release `marker_link`, so it observes the finished head bytes. Flushers
    /// holding an earlier end stop at or before the head and never read it.
    /// The new slot is never pointed at before this same flush writes it as
    /// the end of its range. The slot reservation itself goes through
    /// `allocate_and_begin_write`, so it counts as an in-flight writer while
    /// the head is written and also respects `sealed`.
    fn close_section(&self) -> ferrosa_common::Result<(u64, Option<Duration>)> {
        if let Some(v2) = self.v2.as_deref() {
            return self
                .close_section_v2(v2)
                .map(|(end, waited)| (end, Some(waited)));
        }
        self.close_section_legacy().map(|end| (end, None))
    }

    fn close_section_legacy(&self) -> ferrosa_common::Result<u64> {
        let _linking = self.marker_link.lock();
        if self.chain_closed.load(Ordering::Acquire) {
            return Ok(self.position.load(Ordering::Acquire));
        }
        let head = self.head_marker_offset.load(Ordering::Acquire);
        let head_end = head + SYNC_MARKER_SIZE as u64;
        let position = self.position.load(Ordering::Acquire);
        debug_assert!(
            position >= head_end,
            "allocation position {position} below the head slot end {head_end}"
        );
        if position == head_end {
            return Ok(head);
        }
        match self.allocate_and_begin_write(SYNC_MARKER_SIZE) {
            Some(slot) => {
                let linked = self.write_head_marker(head, slot);
                if linked.is_ok() {
                    self.head_marker_offset.store(slot, Ordering::Release);
                }
                self.writer_done();
                linked.map(|()| slot)
            }
            None => {
                // Full or sealed. A full segment cannot take an entry either
                // (every entry is larger than a marker); sealing says so
                // explicitly so no later append can land past the final head.
                self.sealed.store(true, Ordering::SeqCst);
                self.write_head_marker(head, 0)?;
                self.chain_closed.store(true, Ordering::Release);
                Ok(self.position.load(Ordering::Acquire))
            }
        }
    }

    /// Writes the head marker at `head` into the buffer, linking it to `next`
    /// (0 = runs to EOF). The caller holds `marker_link`.
    fn write_head_marker(&self, head: u64, next: u64) -> ferrosa_common::Result<()> {
        let next = u32::try_from(next).map_err(|_| {
            ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {}: next marker offset {next} exceeds u32",
                self.id
            ))
        })?;
        // `checked_add`: release builds wrap on overflow, and a wrapped end would
        // pass the allocation check below. An end that does not fit in `usize`
        // is outside every buffer, so it maps to the same refusal.
        let end = usize::try_from(head)
            .ok()
            .and_then(|head| head.checked_add(SYNC_MARKER_SIZE));
        // Checked against the allocation, not the view: a released buffer must
        // fail loudly here rather than hand back a slice of freed memory.
        let Some(end) = end.filter(|end| *end <= self.buffer.allocated()) else {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {}: head marker {head}..{head}+{SYNC_MARKER_SIZE} lies \
                 outside the {}-byte buffer (released before its chain was closed?)",
                self.id,
                self.buffer.allocated()
            )));
        };
        // SAFETY: `marker_link` is held for the duration, so no other marker writer
        // can claim these eight bytes; `range_mut`'s bound check then confirms the
        // reservation is still within the allocation rather than trusting the caller.
        let marker = unsafe { self.buffer.range_mut(head as usize, SYNC_MARKER_SIZE) };
        Self::write_sync_marker_into(marker, self.id, next);
        // The slot's bytes now exist, so a later flush may include them in its
        // prefix; without this the final section of a sealed segment would carry
        // an unpublished head below the watermark.
        self.buffer.publish(end);
        Ok(())
    }

    /// Closes the open v2 section and returns the flush end and how long it
    /// waited for the section's writers.
    ///
    /// Under `marker_link`, with table registration frozen:
    ///
    /// 1. Size the trailer from every table registered so far. A writer
    ///    registers its table before it allocates, so every entry already in
    ///    the section names a listed table; one that registers later
    ///    allocates after step 2 and lands in the next section.
    /// 2. One CAS reserves the trailer and the next section's prefix, with no
    ///    slot. Sealed (or no room for a prefix): reserve the trailer alone
    ///    and store [`CLOSED_SLOTS`], so no allocation can land after it.
    /// 3. Wait for every slot of the section, combine them into the section
    ///    CRC (decision D7: entry bytes are never read), and write the trailer
    ///    and this section's prefix.
    ///
    /// An empty section is left open and its head is the flush end, as in
    /// [`close_section_legacy`](Self::close_section_legacy).
    fn close_section_v2(&self, v2: &V2State) -> ferrosa_common::Result<(u64, Duration)> {
        let _linking = self.marker_link.lock();
        if let Some(reason) = v2.failed.get() {
            return Err(not_durable(reason.clone()));
        }
        if self.chain_closed.load(Ordering::Acquire) {
            return Ok((self.offset_now(), Duration::ZERO));
        }
        let head = self.head_marker_offset.load(Ordering::Acquire);
        let entries_start = head + SECTION_PREFIX_LEN as u64;
        let (frozen, tables) = v2.registry.freeze();
        let trailer = tables.trailer();
        let Some(reserved) = self.reserve_v2_close(entries_start, trailer.len())? else {
            return Ok((head, Duration::ZERO));
        };
        drop(frozen);
        let cursor = *v2.cursor.lock();
        let slots = v2.slots.load_full().ok_or_else(|| {
            ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {}: slot table released before its last section closed",
                self.id
            ))
        })?;
        let waited = match slots.wait_filled(cursor.first_slot..reserved.slot_end, v2.slot_wait()) {
            Ok(waited) => waited,
            Err(failure) => return Err(self.fail_v2_section(v2, cursor.ordinal, &failure)),
        };
        let entries_len = u32::try_from(reserved.entries_end - entries_start).map_err(|_| {
            ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {}: section entries exceed u32",
                self.id
            ))
        })?;
        let mut crc = SectionCrc::new(SectionHead {
            ordinal: cursor.ordinal,
            segment_id: self.id,
            base_ts: v2.base_ts,
            entries_len,
        });
        for slot in cursor.first_slot..reserved.slot_end {
            crc.push(slots.entry(slot).ok_or_else(|| {
                ferrosa_common::Error::InvalidData(format!(
                    "commit-log segment {}: slot {slot} empty after the wait",
                    self.id
                ))
            })?);
        }
        let prefix = crc.finish(trailer).map_err(|e| {
            ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {}: section {} cannot be framed: {e}",
                self.id, cursor.ordinal
            ))
        })?;
        self.write_v2_frame_ends(head, &prefix, reserved.entries_end, trailer)?;
        *v2.cursor.lock() = segment_v2::SectionCursor {
            ordinal: cursor.ordinal + 1,
            first_slot: reserved.slot_end,
        };
        let trailer_end = reserved.entries_end + trailer.len() as u64;
        match reserved.next_head {
            Some(next) => {
                self.head_marker_offset.store(next, Ordering::Release);
                Ok((next, waited))
            }
            None => {
                self.chain_closed.store(true, Ordering::Release);
                Ok((trailer_end, waited))
            }
        }
    }

    /// A section whose slots cannot all be read: log it at ERROR with the
    /// segment, section and slots, count it, make every later close of this
    /// segment fail with the same reason (no section after the hole is ever
    /// framed), seal the segment and fence the commit log. Nothing of the
    /// section was written, so nothing in it is acknowledged.
    fn fail_v2_section(
        &self,
        v2: &V2State,
        section: u32,
        failure: &segment_v2::SlotWaitFailure,
    ) -> ferrosa_common::Error {
        let reason = segment_v2::note_seal_failure(self.id, section, failure);
        // First failure wins; the close holds `marker_link`, so there is one.
        let reason = v2.failed.get_or_init(|| reason).clone();
        self.sealed.store(true, Ordering::SeqCst);
        v2.fence.trip(&reason);
        not_durable(reason)
    }

    /// Step 2 of [`close_section_v2`](Self::close_section_v2). `None` when
    /// the section holds no entry.
    fn reserve_v2_close(
        &self,
        entries_start: u64,
        trailer_len: usize,
    ) -> ferrosa_common::Result<Option<V2CloseReservation>> {
        let capacity = self.capacity as u64;
        let mut current = self.position.load(Ordering::Acquire);
        loop {
            let (slot, offset) = segment_v2::unpack(current);
            if offset == entries_start {
                return Ok(None);
            }
            let trailer_end = offset + trailer_len as u64;
            let with_next = trailer_end + SECTION_PREFIX_LEN as u64;
            let open = !self.sealed.load(Ordering::SeqCst) && with_next <= capacity;
            let (word, next_head) = if open {
                (segment_v2::pack(slot, with_next), Some(trailer_end))
            } else if trailer_end <= capacity {
                // Final: nothing may allocate past this trailer.
                self.sealed.store(true, Ordering::SeqCst);
                (segment_v2::pack(CLOSED_SLOTS, trailer_end), None)
            } else {
                return Err(ferrosa_common::Error::InvalidData(format!(
                    "commit-log segment {}: no room for the final trailer ({trailer_len} \
                     bytes at {offset} of {capacity}); the entry limit should forbid this",
                    self.id
                )));
            };
            match self
                .position
                .compare_exchange(current, word, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    return Ok(Some(V2CloseReservation {
                        slot_end: slot,
                        entries_end: offset,
                        next_head,
                    }))
                }
                Err(seen) => current = seen,
            }
        }
    }

    /// Writes a closed v2 section's trailer at `trailer_at` and its prefix at
    /// `head`, then publishes the trailer's end. The caller holds
    /// `marker_link` and reserved both ranges: the prefix when the previous
    /// section closed, the trailer in [`reserve_v2_close`](Self::reserve_v2_close).
    fn write_v2_frame_ends(
        &self,
        head: u64,
        prefix: &[u8; SECTION_PREFIX_LEN],
        trailer_at: u64,
        trailer: &[u8],
    ) -> ferrosa_common::Result<()> {
        let end = trailer_at as usize + trailer.len();
        // Checked against the allocation, as `write_head_marker` does, so a
        // released buffer fails loudly instead of panicking in `range_mut`.
        if end > self.buffer.allocated() {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {}: section end {end} lies outside the {}-byte buffer \
                 (released before its chain was closed?)",
                self.id,
                self.buffer.allocated()
            )));
        }
        // SAFETY: `marker_link` is held for the duration, so no other closer can
        // write these 38 bytes, and the previous close's CAS reserved them with
        // no slot, so no writer was ever handed them; `range_mut`'s bound check
        // then confirms they are still inside the allocation.
        let head_bytes = unsafe { self.buffer.range_mut(head as usize, SECTION_PREFIX_LEN) };
        head_bytes.copy_from_slice(prefix);
        // SAFETY: `marker_link` is still held, and this close's own CAS in
        // `reserve_v2_close` reserved the trailer range with no slot, so no
        // writer owns it; it starts at or after the prefix's end, so the two
        // views are disjoint.
        let trailer_bytes = unsafe { self.buffer.range_mut(trailer_at as usize, trailer.len()) };
        trailer_bytes.copy_from_slice(trailer);
        self.buffer.publish(end);
        Ok(())
    }

    /// Internal helper to write a sync marker into its own eight bytes.
    fn write_sync_marker_into(marker: &mut [u8], segment_id: u64, next_marker_offset: u32) {
        // next_marker_offset: u32 (4 bytes)
        marker[..4].copy_from_slice(&next_marker_offset.to_be_bytes());

        // marker_crc: CRC32 of (segment_id as u64 || next_marker_offset as u32)
        let mut crc_input = [0u8; 12];
        crc_input[..8].copy_from_slice(&segment_id.to_be_bytes());
        crc_input[8..12].copy_from_slice(&next_marker_offset.to_be_bytes());
        let crc = crc32fast::hash(&crc_input);
        marker[4..8].copy_from_slice(&crc.to_be_bytes());
    }

    /// Flushers currently queued on the flush/file mutex.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn flush_waiters_for_test(&self) -> u64 {
        self.flush_waiters.load(Ordering::Acquire)
    }

    /// Callers that have begun waiting for another caller's claimed range.
    #[cfg(test)]
    pub(crate) fn published_waits_for_test(&self) -> usize {
        self.flight.lock().waiting
    }

    /// Hold the real flush/file mutex while a deterministic cross-crate test runs.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn with_flush_held_for_test(&self, hold: impl FnOnce()) {
        let _file = self.file_handle.lock();
        hold();
    }

    /// Closes the current section and makes everything before the next head
    /// slot durable. This is the ONLY way bytes reach the segment file.
    ///
    /// Writes `[last_flushed, end)` at its own offset and syncs it, where
    /// `end` comes from [`close_section`](Self::close_section). Bytes below
    /// `last_flushed` are never written again. Waits for all in-flight
    /// writers before reading the buffer.
    ///
    /// Group commit: the section is closed only AFTER this flusher holds
    /// `file_handle`. Every caller that queued behind an in-flight flush has
    /// already appended its entry, so the first of them to get the lock closes
    /// one section covering the whole queue and pays one fsync for all of
    /// them; the rest find `end <= last_flushed` and return without writing.
    /// Closing before the lock gave every queued caller its own section and
    /// its own serial fsync.
    pub fn flush_to_disk(&self) -> ferrosa_common::Result<()> {
        self.flush_through(self.offset_now())
    }

    /// Whether every byte allocated below `target` is already on disk.
    ///
    /// After a flush that ran to its section's end, `last_flushed` is the
    /// offset of the reserved head slot of the next section, and the target
    /// taken right after that flush ends just past the slot:
    /// `[last_flushed, last_flushed + SYNC_MARKER_SIZE)` holds no entry, so
    /// such a target is covered. The allowance applies only while that slot
    /// is still the current head; a flush cut short at an unpublished entry
    /// leaves the watermark at an entry boundary, and then only `target <=
    /// last_flushed` counts. Anything else is answered "not durable", which
    /// costs at most a flush, never an early acknowledgement.
    pub(crate) fn is_durable_through(&self, target: u64) -> bool {
        self.covered_by(self.last_flushed.load(Ordering::Acquire), target)
    }

    /// Whether `target` lies below `watermark`, with the head-slot allowance
    /// described at [`is_durable_through`](Self::is_durable_through).
    fn covered_by(&self, watermark: u64, target: u64) -> bool {
        if target <= watermark {
            return true;
        }
        !self.chain_closed.load(Ordering::Acquire)
            && watermark > 0
            && watermark == self.head_marker_offset.load(Ordering::Acquire)
            && target <= watermark + self.head_len()
    }

    /// [`flush_to_disk`](Self::flush_to_disk) for a caller that needs only
    /// the bytes below `target`.
    ///
    /// # Overlapping flushes
    ///
    /// The flush lock (`file_handle`) is held only to CHOOSE a range: close
    /// the section, drain the append path, and claim `[planned, end)`. The
    /// write and the device sync run outside it, so a writer that appends
    /// while another flush is in flight starts its own sync at once instead
    /// of waiting for that one to finish first. A durable write therefore
    /// waits for one device sync, not two (measured 2026-12-10: 30-450 ms of
    /// lock wait in front of 25-134 ms syncs).
    ///
    /// Durability is published strictly in order: a range raises
    /// `last_flushed` only once every range before it has, so the watermark
    /// never covers a byte whose sync has not completed.
    ///
    /// Group commit: a caller whose `target` already lies inside a claimed
    /// range issues no sync; it waits for that range to be published.
    ///
    /// Failure: a failed sync fails its own range and every range claimed
    /// before the failure that is not yet published (the epoch changes), and
    /// every caller waiting on any of them. The claim rolls back to
    /// `last_flushed`, so the next flush rewrites those bytes. Nothing is
    /// ever reported durable that a successful sync did not cover.
    pub(crate) fn flush_through(&self, target: u64) -> ferrosa_common::Result<()> {
        // Lock order: file_handle, then marker_link (inside `close_section`),
        // then `flight`, as in `release_buffer`.
        let lock_start = Instant::now();
        self.flush_waiters.fetch_add(1, Ordering::AcqRel);
        let handle = self.file_handle.lock();
        self.flush_waiters.fetch_sub(1, Ordering::AcqRel);
        let file_lock_wait = lock_start.elapsed();
        if self.is_durable_through(target) {
            return Ok(());
        }
        {
            let flight = self.flight.lock();
            if self.covered_by(flight.planned, target) {
                // Wait for the claimed ranges only. A target past `planned`
                // ends in the empty head slot (`covered_by`); once a later
                // flush moves the head, that slot would count as uncovered
                // until the later range is durable too, a second sync.
                let wait_target = target.min(flight.planned);
                let epoch = flight.epoch;
                drop(flight);
                drop(handle);
                return self.wait_for_published(wait_target, epoch);
            }
        }
        let (end, waited) = self.close_section()?;
        self.flush_claimed(handle, end as usize, target, file_lock_wait, waited)
    }

    /// Claim `[planned, end)` under the flush lock, then write and sync it
    /// outside the lock and publish it in order.
    fn flush_claimed(
        &self,
        mut handle: parking_lot::MutexGuard<'_, Option<Arc<std::fs::File>>>,
        end: usize,
        target: u64,
        file_lock_wait: Duration,
        section_waited: Option<Duration>,
    ) -> ferrosa_common::Result<()> {
        let sync_start = Instant::now();
        let _span = tracing::info_span!("commitlog.sync", segment_id = self.id,).entered();
        // Every byte below `end` was allocated before `end` was chosen, so
        // its writer already counts in `in_flight_writers`. After this,
        // buffer[..end] is fully written. A v2 close already waited for
        // exactly the writers of its section (their slots), so it does not
        // wait here for writers of the next one.
        let mut phases = SyncPhaseDurations {
            wait_writers: match section_waited {
                Some(waited) => waited,
                None => self.wait_for_writers(),
            },
            file_lock_wait,
            ..SyncPhaseDurations::default()
        };
        observe_wait_writers(phases.wait_writers);
        observe_phase_nanos(
            &SYNC_FILE_LOCK_WAIT_NANOS_TOTAL,
            &SYNC_FILE_LOCK_WAIT_NANOS_MAX,
            phases.file_lock_wait,
        );
        // Publish only bytes that exist. `end` comes from the allocation, and a
        // writer can hold a reservation for a while before it has written a byte
        // of it; taking the smaller of the two costs a slow writer one extra
        // incremental flush, while taking `end` alone would write zeros over its
        // range and then move the watermark past it, so the entry would never
        // reach disk while the index said it was there.
        let end = end.min(self.buffer.written());
        let (claimed_start, epoch) = {
            let flight = self.flight.lock();
            (flight.planned as usize, flight.epoch)
        };
        if end <= claimed_start {
            // Every byte up to `end` is already claimed by an in-flight flush
            // (or durable, or the segment was released after its final
            // flush): wait for it instead of syncing again.
            drop(handle);
            return self.wait_for_published(target, epoch);
        }
        if self.buffer.allocated() < end {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "commit-log segment {}: flush to {end} past the {}-byte buffer with only \
                 {} bytes durable",
                self.id,
                self.buffer.allocated(),
                self.last_flushed.load(Ordering::Acquire)
            )));
        }

        let created = handle.is_none() && !self.path.exists();
        if handle.is_none() {
            if let Some(parent) = self.path.parent() {
                fs::create_dir_all(parent)?;
            }
            // Truncate only a file this segment has never made durable.
            let f = fs::OpenOptions::new()
                .create(true)
                .truncate(claimed_start == 0)
                .write(true)
                .open(&self.path)?;
            *handle = Some(Arc::new(f));
        }
        let Some(file) = handle.as_ref().map(Arc::clone) else {
            unreachable!("file handle opened above");
        };
        // SAFETY: `wait_for_writers()` above drained every writer of the bytes
        // below `end`; `prefix` additionally asserts they were published, so the
        // view cannot cover a reservation whose writer has not written yet. The
        // view outlives the flush lock: no writer reaches below `position`, the
        // next head slot (at `end`) is outside it, and `release_buffer` waits
        // for every claimed range to finish before it frees the allocation.
        let buf = unsafe { self.buffer.prefix(end) };

        let (start, epoch) = {
            let mut flight = self.flight.lock();
            let start = flight.planned as usize;
            flight.planned = end as u64;
            flight.in_flight += 1;
            (start, flight.epoch)
        };
        #[cfg(any(test, feature = "test-support"))]
        let (fault, hold) = (self.sync_faults.next(), self.sync_faults.take_hold());
        #[cfg(any(test, feature = "test-support"))]
        let real_device = !self.sync_faults.simulates_device();
        #[cfg(not(any(test, feature = "test-support")))]
        let real_device = true;
        // The WRITE stays under the flush lock, in claim order, so the file is
        // always a contiguous prefix of the buffer: a reader tailing the open
        // segment, or replay after a crash, never finds a later section on
        // disk with an earlier one missing. It is a page-cache copy; only the
        // device sync below, the slow part, runs outside the lock.
        // Positional: the range lands at its own offset even if an earlier
        // attempt failed partway, so a retry can never misplace it.
        let written = {
            use std::os::unix::fs::FileExt;
            let write_start = Instant::now();
            let written = file.write_all_at(&buf[start..end], start as u64);
            phases.write = write_start.elapsed();
            observe_phase(
                &SYNC_WRITE_MICROS_TOTAL,
                &SYNC_WRITE_MICROS_MAX,
                phases.write,
            );
            written
        };
        drop(handle);

        let io = (|| -> ferrosa_common::Result<()> {
            written?;
            let sync_data_start = Instant::now();
            if real_device {
                sync_file(&file, self.sync_mode)?;
            }
            #[cfg(any(test, feature = "test-support"))]
            {
                self.sync_faults.note_sync_entered();
                if let Some(hold) = &hold {
                    hold.block();
                }
                std::thread::sleep(fault.delay);
                if fault.fail {
                    return Err(std::io::Error::other("injected commit-log sync failure").into());
                }
                self.sync_faults.record(self.id, start as u64, end as u64);
            }
            phases.sync_data = sync_data_start.elapsed();
            observe_phase(
                &SYNC_DATA_MICROS_TOTAL,
                &SYNC_DATA_MICROS_MAX,
                phases.sync_data,
            );
            if created && real_device {
                let parent_sync_start = Instant::now();
                sync_parent_dir(&self.path, self.sync_mode)?;
                phases.parent_dir_sync = parent_sync_start.elapsed();
                observe_phase(
                    &SYNC_PARENT_DIR_MICROS_TOTAL,
                    &SYNC_PARENT_DIR_MICROS_MAX,
                    phases.parent_dir_sync,
                );
            }
            Ok(())
        })();
        let published = self.publish_in_order(start as u64, end as u64, epoch, io);
        if published.is_ok() {
            let written = end - start;
            INCREMENTAL_FLUSHES_TOTAL.fetch_add(1, Ordering::Relaxed);
            INCREMENTAL_FLUSH_BYTES_TOTAL.fetch_add(written as u64, Ordering::Relaxed);
            SYNCS_TOTAL.fetch_add(1, Ordering::Relaxed);
            let total = sync_start.elapsed();
            observe_sync(total);
            maybe_warn_slow_sync(self.id, written, total, &phases);
        }
        published
    }

    /// Raise `last_flushed` to `end` once every earlier range is published,
    /// or fail: a failed sync rolls the claim back and changes the epoch,
    /// which fails every other unpublished range and its waiters.
    fn publish_in_order(
        &self,
        start: u64,
        end: u64,
        epoch: u64,
        io: ferrosa_common::Result<()>,
    ) -> ferrosa_common::Result<()> {
        let mut flight = self.flight.lock();
        let outcome = match io {
            Err(error) => {
                if flight.epoch == epoch {
                    flight.epoch += 1;
                    flight.planned = self.last_flushed.load(Ordering::Acquire);
                    FAILED_SYNC_RANGES_TOTAL.fetch_add(1, Ordering::Relaxed);
                    tracing::error!(
                        segment_id = self.id,
                        start,
                        end,
                        %error,
                        "commitlog: sync failed; this range and every later unpublished range \
                         are NOT durable and will be rewritten by the next flush"
                    );
                }
                Err(error)
            }
            Ok(()) => loop {
                if flight.epoch != epoch {
                    break Err(self.earlier_sync_failed(start));
                }
                if self.last_flushed.load(Ordering::Acquire) == start {
                    // Only now is [start, end) durable, and so is all before it.
                    self.last_flushed.store(end, Ordering::Release);
                    break Ok(());
                }
                self.flight_done.wait(&mut flight);
            },
        };
        flight.in_flight -= 1;
        drop(flight);
        self.flight_done.notify_all();
        outcome
    }

    /// Wait for at most the current wave. The first caller to return can
    /// claim all queued appends in one flush. Followers still check their own
    /// targets through the normal flush path. Never hold the file lock here.
    pub(super) fn wait_for_current_sync(&self, target: u64) -> ferrosa_common::Result<()> {
        let flight = self.flight.lock();
        let through = target.min(flight.planned);
        if self.is_durable_through(through) {
            return Ok(());
        }
        let epoch = flight.epoch;
        drop(flight);
        self.wait_for_published(through, epoch)
    }

    /// Wait until `target` is durable, or fail if a sync claimed in `epoch`
    /// failed first.
    fn wait_for_published(&self, target: u64, epoch: u64) -> ferrosa_common::Result<()> {
        let mut flight = self.flight.lock();
        #[cfg(any(test, feature = "test-support"))]
        {
            flight.waiting += 1;
        }
        loop {
            if self.is_durable_through(target) {
                return Ok(());
            }
            if flight.epoch != epoch {
                return Err(self.earlier_sync_failed(target));
            }
            self.flight_done.wait(&mut flight);
        }
    }

    fn earlier_sync_failed(&self, offset: u64) -> ferrosa_common::Error {
        std::io::Error::other(format!(
            "commit-log segment {}: a sync covering offset {offset} or an earlier range failed; \
             these bytes are not durable",
            self.id
        ))
        .into()
    }

    /// Closes the persistent file handle, releasing the file descriptor.
    ///
    /// Called after the segment's final flush when it moves to `closed_segments`.
    /// The segment data is fully on disk, so the handle is no longer needed.
    /// This prevents file descriptor leaks when many segments accumulate
    /// waiting for `discard_completed()` to clean them up.
    pub fn close_file_handle(&self) {
        let mut handle = self.file_handle.lock();
        *handle = None;
    }

    /// Mark a table dirty without acquiring a map shard lock. Retired entries
    /// cannot be revived: a racing writer publishes a new tracking identity.
    pub fn mark_table_dirty(&self, table_id: &TableId, position: CommitLogPosition) {
        debug_assert_eq!(position.segment_id, self.id);
        assert_ne!(
            position.offset,
            u64::MAX,
            "dirty offset collides with retirement sentinel"
        );
        loop {
            let snapshot = self.dirty_tables.load();
            if let Some(existing) = snapshot.get(table_id) {
                let mut previous = existing.load(Ordering::Acquire);
                while previous != u64::MAX {
                    if previous >= position.offset {
                        return;
                    }
                    match existing.compare_exchange_weak(
                        previous,
                        position.offset,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return,
                        Err(actual) => previous = actual,
                    }
                }
            }
            let mut next = (**snapshot).clone();
            next.insert(table_id.clone(), Arc::new(AtomicU64::new(position.offset)));
            let previous = self
                .dirty_tables
                .compare_and_swap(&*snapshot, Arc::new(next));
            if Arc::ptr_eq(&previous, &snapshot) {
                return;
            }
        }
    }

    /// Retire only the exact dominated position we observed. A newer mark
    /// either wins the offset CAS or publishes a different identity; neither
    /// may be removed by this discard operation.
    pub fn discard_table_if_dominated(&self, table_id: &TableId, up_to_offset: u64) -> bool {
        let snapshot = self.dirty_tables.load_full();
        if let Some(entry) = snapshot.get(table_id) {
            let observed = entry.load(Ordering::Acquire);
            if observed != u64::MAX && observed <= up_to_offset {
                #[cfg(test)]
                if let Some(hook) = self.discard_checked_hook.lock().take() {
                    hook(self);
                }
                if entry
                    .compare_exchange(observed, u64::MAX, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    self.remove_retired_table(table_id, entry);
                }
            }
        }
        self.is_dirty_empty()
    }

    fn remove_retired_table(&self, table_id: &TableId, retired: &Arc<AtomicU64>) {
        self.dirty_tables.rcu(|current| {
            if current
                .get(table_id)
                .is_none_or(|entry| !Arc::ptr_eq(entry, retired))
            {
                return Arc::clone(current);
            }
            let mut next = (**current).clone();
            next.remove(table_id);
            Arc::new(next)
        });
    }

    /// All offsets in this segment are dominated by a newer segment's flush.
    pub fn discard_table_unconditional(&self, table_id: &TableId) -> bool {
        let snapshot = self.dirty_tables.load_full();
        if let Some(entry) = snapshot.get(table_id) {
            entry.store(u64::MAX, Ordering::Release);
            self.remove_retired_table(table_id, entry);
        }
        self.is_dirty_empty()
    }

    /// True when no live table offset is tracked in this snapshot.
    pub fn is_dirty_empty(&self) -> bool {
        !self
            .dirty_tables
            .load()
            .values()
            .any(|offset| offset.load(Ordering::Acquire) != u64::MAX)
    }

    /// Whether this table has unflushed data, without taking a shard lock.
    pub(crate) fn is_table_dirty(&self, table_id: &TableId) -> bool {
        self.dirty_tables
            .load()
            .get(table_id)
            .is_some_and(|offset| offset.load(Ordering::Acquire) != u64::MAX)
    }

    /// Snapshot of table identities and their latest live offsets.
    pub fn dirty_table_positions(&self) -> Vec<(TableId, CommitLogPosition)> {
        self.dirty_tables
            .load()
            .iter()
            .filter_map(|(table, offset)| {
                let offset = offset.load(Ordering::Acquire);
                (offset != u64::MAX).then(|| {
                    (
                        table.clone(),
                        CommitLogPosition {
                            segment_id: self.id,
                            offset,
                        },
                    )
                })
            })
            .collect()
    }

    /// Returns `true` if this segment is older than `max_age`.
    pub fn is_expired(&self, max_age: Duration) -> bool {
        self.created_at.elapsed() > max_age
    }

    /// Returns the current write position (next available offset).
    pub fn current_position(&self) -> u64 {
        self.offset_now()
    }

    /// Returns the segment file path.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the segment capacity.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Computes the total entry size for a mutation (payload + overhead).
    pub fn entry_total_size(mutation: &Mutation) -> usize {
        ENTRY_OVERHEAD + mutation.serialized_size()
    }

    /// The largest single entry (payload + overhead) that can ever fit in a
    /// fresh segment of `capacity` bytes.
    ///
    /// A fresh segment starts at [`INITIAL_POSITION`] (header + first head
    /// slot). One more marker slot is reserved on top. Reserve-ahead does not
    /// need it for correctness (a segment that cannot fit the next head closes
    /// its final section with `next = 0`), but it keeps the limit unchanged
    /// for callers that pre-flight batches against it. Returns 0 when the
    /// capacity cannot hold even an empty entry — callers must treat that as
    /// "no entry fits".
    pub fn max_entry_size(capacity: usize) -> usize {
        let reserved = INITIAL_POSITION as usize + SYNC_MARKER_SIZE;
        capacity.saturating_sub(reserved)
    }

    /// Computes the total entry size for a single-row borrowed mutation.
    pub fn entry_total_size_single_row(
        keyspace: &str,
        table: &str,
        key: &DecoratedKey,
        row: &Row,
    ) -> usize {
        ENTRY_OVERHEAD + Mutation::serialized_size_for_single_row(keyspace, table, key, row)
    }

    /// Returns the current heap size of the buffer in bytes.
    ///
    /// Returns the segment capacity before [`release_buffer()`](Self::release_buffer)
    /// is called, and 0 after.  Used by [`crate::commitlog::CommitLog::closed_segments_total_bytes`]
    /// to confirm that closed segments are not holding memory.
    pub fn buffer_bytes(&self) -> usize {
        // An atomic, not the `Vec`'s length field: writers hold `&mut` into this
        // allocation while this reads, and reading the header would be a data
        // race against the append path.
        self.buffer.allocated()
    }

    /// Drops the in-memory write buffer, retaining only segment metadata.
    ///
    /// Called by [`crate::commitlog::CommitLog::force_rotate`] immediately after the segment
    /// has been fsynced to disk and moved to `closed_segments`.  Replacing
    /// the 32 MB buffer with an empty `Vec` caps closed-segment memory at
    /// ~200 bytes of metadata per segment regardless of GC lag.
    ///
    /// # Precondition
    ///
    /// Must only be called after:
    /// 1. [`flush_to_disk()`](Self::flush_to_disk) (all data is on disk), and
    /// 2. The segment is no longer the active segment (no new writes possible).
    ///
    /// Writing to or re-flushing the segment after this call is safe — the
    /// position has not advanced, so incremental flush finds nothing new to write.
    pub fn release_buffer(&self) {
        // Lock against concurrent `flush_to_disk()`. A periodic flush thread
        // can have captured `snapshot_pos` and formed a view of the prefix
        // BEFORE this method runs; the flush forms that view under this same
        // lock, so holding it here means no flusher is inside its view when the
        // allocation below is freed.
        //
        // SAFETY: With the lock held, no other thread is inside
        // `flush_to_disk()` (which also acquires `file_handle`). Writers
        // cannot reach this segment via `ArcSwap` once `force_rotate()` has
        // swapped in the new active segment, so no append path will read
        // the buffer either.
        //
        // `marker_link` is taken too, because `close_section` writes head
        // markers into the buffer under it. Lock order is file_handle then
        // marker_link, the order a flusher takes them (`flush_to_disk`).
        //
        // `last_flushed` is left alone: it must never claim bytes durable
        // that are not. After the final flush the watermark already covers
        // everything a later flush could ask for (the chain is closed, or the
        // last section is empty), so a post-release flush is a no-op; one that
        // is not finds the buffer gone and fails loudly.
        let _handle = self.file_handle.lock();
        let _linking = self.marker_link.lock();
        // A claimed range writes from a view of the buffer outside the flush
        // lock: wait until every one has finished before freeing it. They
        // need only `flight` to finish, so holding the locks above is safe.
        {
            let mut flight = self.flight.lock();
            while flight.in_flight > 0 {
                self.flight_done.wait(&mut flight);
            }
        }
        // SAFETY: `marker_link` and `file_handle` are held for the duration, so no
        // flusher can be inside a prefix view and no marker writer inside a range
        // view; `release` is atomic (it zeroes the published length `Release` before
        // it drops the allocation), so a stale reservation fails its bound check
        // rather than dereferencing freed memory.
        unsafe { self.buffer.release() };
        if let Some(v2) = self.v2.as_deref() {
            v2.slots.store(None);
        }
    }

    /// Offset up to which this segment's bytes are durable on disk.
    pub(crate) fn durable_watermark(&self) -> u64 {
        self.last_flushed.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use std::collections::HashSet;
    use std::sync::Arc;

    /// The segment's written prefix, for assertions.
    ///
    /// Test-only: nothing outside this module reads the buffer as a whole, which
    /// is the point of `SegmentBuffer`.
    fn written_prefix(segment: &Segment) -> &[u8] {
        // SAFETY: the tests below are single-threaded at the point they read,
        // and `written()` bounds the view to bytes that exist.
        unsafe { segment.buffer.prefix(segment.buffer.written()) }
    }

    /// `range_mut` is the only thing between a caller's offsets and
    /// `from_raw_parts_mut`, so its bound must hold on its own, in release builds
    /// too, where integer overflow wraps silently. An `off` near `usize::MAX` makes
    /// `off + len` wrap to a small number that passes `<= allocated`, and the view
    /// is then formed far outside the allocation.
    ///
    /// RED before the fix: in this (debug) test build the unchecked `off + len`
    /// panics with "attempt to add with overflow" instead of the guard's refusal,
    /// so the expected message never appears. In a release build the same input
    /// passes the guard. It fails on the guard's arithmetic, not on a new symbol.
    #[test]
    #[should_panic(expected = "is outside the 64-byte buffer")]
    fn range_mut_refuses_a_range_whose_end_overflows_usize() {
        let buffer = SegmentBuffer::new(vec![0u8; 64]);
        // `usize::MAX - 3 + 8` wraps to 4, which is inside a 64-byte buffer.
        // SAFETY: the call must refuse before any view is formed; reaching
        // `from_raw_parts_mut` with this range is the defect under test.
        let _ = unsafe { buffer.range_mut(usize::MAX - 3, 8) };
    }

    /// Positive control for the guard above: a range that ends exactly at the
    /// allocation is still handed out, so the checked bound did not tighten the
    /// contract.
    #[test]
    fn range_mut_still_hands_out_a_range_ending_at_the_allocation() {
        let buffer = SegmentBuffer::new(vec![0u8; 64]);
        // SAFETY: single-threaded, and `[56, 64)` is the only live view.
        let view = unsafe { buffer.range_mut(56, 8) };
        view.copy_from_slice(&[7u8; 8]);
        // SAFETY: the mutable view above is dead; `prefix` only reads.
        buffer.publish(64);
        assert_eq!(unsafe { buffer.prefix(64) }[56..], [7u8; 8]);
    }

    /// `write_head_marker` must refuse a head whose marker end does not fit in
    /// `usize` with its own named error. Unchecked, `head as usize + 8` wraps in
    /// release builds to a small end that passes the allocation check.
    ///
    /// RED before the fix: the unchecked add panics (debug build) instead of
    /// returning the `InvalidData` refusal, so the call never returns at all.
    #[test]
    fn write_head_marker_refuses_a_head_whose_marker_end_overflows() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            segment.write_head_marker(u64::MAX - 3, 0)
        }));
        let err = result
            .expect("an overflowing head must be refused, not panic")
            .expect_err("an overflowing head must be refused");
        assert!(
            err.to_string().contains("lies outside the"),
            "unexpected refusal: {err}"
        );
    }

    /// Helper to create a simple mutation for testing.
    fn simple_mutation() -> Mutation {
        Mutation {
            layout: None,
            mutation_id: [0x14u8; 16],
            keyspace: "test_ks".into(),
            table: "test_table".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk1".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![1, 2, 3],
                cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000),
            })],
            timestamp: 42_000,
        }
    }

    /// Flushes one entry through `mode` and checks the bytes reached the file
    /// and that the sync was issued, and counted, under that mode.
    fn flush_one_entry_in(mode: CommitLogSyncMode) {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::with_sync_mode(1, 4096, dir.path(), mode);
        assert_eq!(segment.sync_mode(), mode);
        let m = simple_mutation();
        let offset = segment.allocate(Segment::entry_total_size(&m)).unwrap();
        segment.write_entry(offset, &m);
        let before = syncs_issued(mode);

        segment.flush_to_disk().unwrap();

        assert!(syncs_issued(mode) > before, "{mode:?} sync was not counted");
        let on_disk = fs::read(segment.path()).unwrap();
        // Everything up to the newly reserved (unwritten) head slot.
        let end = segment.current_position() as usize - SYNC_MARKER_SIZE;
        // SAFETY: single-threaded here, and `end` is at or below the published
        // prefix because the only unpublished bytes are the reserved head slot.
        let buf = unsafe { segment.buffer.prefix(end) };
        assert_eq!(segment.durable_watermark() as usize, end);
        assert_eq!(&on_disk[..], &buf[..end]);
    }

    #[test]
    fn a_full_mode_segment_flushes_and_counts_a_full_sync() {
        flush_one_entry_in(CommitLogSyncMode::Full);
    }

    #[test]
    fn a_barrier_mode_segment_flushes_and_counts_a_barrier_sync() {
        flush_one_entry_in(CommitLogSyncMode::Barrier);
    }

    #[test]
    fn an_fsync_mode_segment_flushes_and_counts_a_plain_fsync() {
        flush_one_entry_in(CommitLogSyncMode::Fsync);
    }

    #[test]
    fn a_segment_made_without_a_mode_uses_the_durable_default() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            Segment::new(1, 4096, dir.path()).sync_mode(),
            CommitLogSyncMode::Full
        );
    }

    #[test]
    fn allocate_returns_sequential_offsets() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());

        let m = simple_mutation();
        let entry_size = Segment::entry_total_size(&m);

        let offset1 = segment.allocate(entry_size).unwrap();
        let offset2 = segment.allocate(entry_size).unwrap();

        assert_eq!(offset1, INITIAL_POSITION);
        assert_eq!(offset2, INITIAL_POSITION + entry_size as u64);
        // Non-overlapping: offset2 starts where offset1's range ends.
        assert!(offset2 >= offset1 + entry_size as u64);
    }

    #[test]
    fn allocate_returns_none_when_full() {
        let dir = tempfile::tempdir().unwrap();
        // Tiny segment: just enough for header + sync marker + one small entry.
        let min_size = INITIAL_POSITION as usize + ENTRY_OVERHEAD + 1;
        let segment = Segment::new(1, min_size, dir.path());

        // This should fail because it's bigger than remaining space.
        let result = segment.allocate(min_size);
        assert!(result.is_none());
    }

    #[test]
    fn write_entry_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());

        let m = simple_mutation();
        let payload_size = m.serialized_size();
        let total_size = Segment::entry_total_size(&m);

        let offset = segment.allocate(total_size).unwrap();
        let pos = segment.write_entry(offset, &m);

        assert_eq!(pos.segment_id, 1);
        assert_eq!(pos.offset, offset);

        // Read back raw bytes and verify CRCs.
        let buf = written_prefix(&segment);
        let off = offset as usize;

        // Read entry_size.
        let entry_size = u32::from_be_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]]);
        assert_eq!(entry_size as usize, payload_size);

        // Verify size_crc.
        let size_crc = u32::from_be_bytes([buf[off + 4], buf[off + 5], buf[off + 6], buf[off + 7]]);
        let expected_size_crc = crc32fast::hash(&(payload_size as u32).to_be_bytes());
        assert_eq!(size_crc, expected_size_crc);

        // Verify payload_crc.
        let payload_start = off + 8;
        let payload_end = payload_start + payload_size;
        let payload_crc = u32::from_be_bytes([
            buf[payload_end],
            buf[payload_end + 1],
            buf[payload_end + 2],
            buf[payload_end + 3],
        ]);
        let expected_payload_crc = crc32fast::hash(&buf[payload_start..payload_end]);
        assert_eq!(payload_crc, expected_payload_crc);

        // Deserialize payload and verify content.
        let deserialized = Mutation::deserialize_from(&buf[payload_start..payload_end]).unwrap();
        assert_eq!(deserialized.keyspace, m.keyspace);
        assert_eq!(deserialized.table, m.table);
        assert_eq!(deserialized.key, m.key);
        assert_eq!(deserialized.timestamp, m.timestamp);
    }

    #[test]
    fn concurrent_allocations_no_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Arc::new(Segment::new(1, 1024 * 1024, dir.path()));
        let alloc_size = 64;
        let threads = 8;
        let allocs_per_thread = 100;

        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let seg = Arc::clone(&segment);
                std::thread::spawn(move || {
                    let mut offsets = Vec::new();
                    for _ in 0..allocs_per_thread {
                        if let Some(offset) = seg.allocate(alloc_size) {
                            offsets.push(offset);
                        }
                    }
                    offsets
                })
            })
            .collect();

        let mut all_offsets = Vec::new();
        for handle in handles {
            all_offsets.extend(handle.join().unwrap());
        }

        // All offsets should be unique.
        let unique: HashSet<u64> = all_offsets.iter().copied().collect();
        assert_eq!(unique.len(), all_offsets.len(), "offsets must be unique");

        // All ranges should be non-overlapping.
        let mut sorted = all_offsets.clone();
        sorted.sort();
        for window in sorted.windows(2) {
            assert!(
                window[1] >= window[0] + alloc_size as u64,
                "overlapping ranges: {} and {} with size {}",
                window[0],
                window[1],
                alloc_size
            );
        }
    }

    #[test]
    fn entry_overhead_is_12_bytes() {
        assert_eq!(ENTRY_OVERHEAD, 12);
        // 4 (entry_size) + 4 (size_crc) + 4 (payload_crc)
        assert_eq!(4 + 4 + 4, ENTRY_OVERHEAD);
    }

    #[test]
    fn segment_starts_after_header_and_marker() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());

        let offset = segment.allocate(ENTRY_OVERHEAD).unwrap();
        assert_eq!(offset, INITIAL_POSITION);
        assert_eq!(INITIAL_POSITION, (HEADER_SIZE + SYNC_MARKER_SIZE) as u64);
        assert_eq!(INITIAL_POSITION, 25);
    }

    #[test]
    fn flush_to_disk_writes_file() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());

        let m = simple_mutation();
        let total_size = Segment::entry_total_size(&m);
        let offset = segment.allocate(total_size).unwrap();
        segment.write_entry(offset, &m);

        segment.flush_to_disk().unwrap();

        let path = segment.path();
        assert!(path.exists());
        let contents = fs::read(path).unwrap();
        // The flush stops before the head slot it reserved for the next section.
        let expected_len = segment.current_position() as usize - SYNC_MARKER_SIZE;
        assert_eq!(contents.len(), expected_len);
    }

    #[test]
    fn discard_preserves_a_write_after_its_dominance_check() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());
        let table = TableId::new("ks", "racing");
        let before = CommitLogPosition {
            segment_id: 1,
            offset: 25,
        };
        let after = CommitLogPosition {
            segment_id: 1,
            offset: 100,
        };
        segment.mark_table_dirty(&table, before);
        let racing_table = table.clone();
        *segment.discard_checked_hook.lock() = Some(Box::new(move |segment| {
            segment.mark_table_dirty(&racing_table, after);
        }));
        assert!(
            !segment.discard_table_if_dominated(&table, before.offset),
            "a concurrent write was erased by stale dirty-table removal"
        );
        assert_eq!(
            segment.dirty_table_positions(),
            vec![(table.clone(), after)]
        );
        assert!(segment.discard_table_if_dominated(&table, after.offset));
        assert!(segment.dirty_table_positions().is_empty());
    }

    #[test]
    fn mark_table_dirty_tracks_latest_position() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());
        let table = TableId::new("ks", "tbl");

        let pos1 = CommitLogPosition {
            segment_id: 1,
            offset: 25,
        };
        let pos2 = CommitLogPosition {
            segment_id: 1,
            offset: 100,
        };

        segment.mark_table_dirty(&table, pos1);
        segment.mark_table_dirty(&table, pos2);

        let dirty = segment.dirty_table_positions();
        assert_eq!(dirty.len(), 1);
        assert_eq!(dirty[0], (table.clone(), pos2));
    }

    #[test]
    fn is_expired_checks_age() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());

        // Should not be expired with a very long max age.
        assert!(!segment.is_expired(Duration::from_secs(3600)));

        // Should be expired with zero duration.
        assert!(segment.is_expired(Duration::ZERO));
    }

    #[test]
    fn header_is_valid_after_new() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(42, 4096, dir.path());

        let buf = written_prefix(&segment);
        let descriptor = SegmentDescriptor::read_from(&buf[..HEADER_SIZE]).unwrap();
        assert_eq!(descriptor.segment_id, 42);
    }

    /// The marker bytes for `next` in segment `id`, as the reader checks them.
    fn marker_bytes(id: u64, next: u32) -> [u8; SYNC_MARKER_SIZE] {
        let mut out = [0u8; SYNC_MARKER_SIZE];
        Segment::write_sync_marker_into(&mut out, id, next);
        out
    }

    fn mutation_n(n: i64) -> Mutation {
        Mutation {
            timestamp: n,
            ..simple_mutation()
        }
    }

    fn append(segment: &Segment, m: &Mutation) {
        let offset = segment
            .allocate_and_begin_write(Segment::entry_total_size(m))
            .expect("entry fits");
        segment.write_entry(offset, m);
        segment.writer_done();
    }

    fn replay(path: &Path) -> Vec<i64> {
        let mut reader = super::super::reader::SegmentReader::open(path).unwrap();
        let stamps = reader
            .read_all()
            .unwrap()
            .into_iter()
            .map(|(_, m)| m.timestamp)
            .collect();
        assert!(
            !reader.rejected_records(),
            "a cleanly written segment must not reject any bytes"
        );
        stamps
    }

    /// Two flushed sections, `[0, 1]` then `[2]`; returns the segment path and
    /// the offset of the second section's head marker.
    fn two_flushed_sections(dir: &Path) -> (std::path::PathBuf, u64) {
        let segment = Segment::new(7, 4096, dir);
        append(&segment, &mutation_n(0));
        append(&segment, &mutation_n(1));
        let second_head = segment.current_position();
        segment.flush_to_disk().unwrap();
        append(&segment, &mutation_n(2));
        segment.flush_to_disk().unwrap();
        assert_eq!(replay(segment.path()), vec![0, 1, 2]);
        (segment.path().to_path_buf(), second_head)
    }

    fn replay_with_rejection(path: &Path) -> (Vec<i64>, bool) {
        let mut reader = super::super::reader::SegmentReader::open(path).unwrap();
        let stamps = reader
            .read_all()
            .unwrap()
            .into_iter()
            .map(|(_, m)| m.timestamp)
            .collect();
        (stamps, reader.rejected_records())
    }

    /// PR #651 review: a reserve-ahead head whose CRC is torn must not be
    /// followed. The sections before it replay; the bytes after it are
    /// REJECTED (reported, so replay keeps the segment), never read as entries.
    #[test]
    fn a_torn_section_head_is_rejected_not_followed() {
        use std::os::unix::fs::FileExt;
        let dir = tempfile::tempdir().unwrap();
        let (path, second_head) = two_flushed_sections(dir.path());
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut crc_byte = [0u8; 1];
        file.read_exact_at(&mut crc_byte, second_head + 5).unwrap();
        file.write_all_at(&[crc_byte[0] ^ 0xFF], second_head + 5)
            .unwrap();
        drop(file);

        let (stamps, rejected) = replay_with_rejection(&path);
        assert_eq!(
            stamps,
            vec![0, 1],
            "only the section before the torn head replays"
        );
        assert!(
            rejected,
            "the entries behind a torn head must be reported as rejected, not dropped silently"
        );
    }

    /// A crash mid-way through writing a head (the 8-byte marker half on
    /// disk) leaves the earlier sections intact and nothing to reject.
    #[test]
    fn a_half_written_section_head_ends_replay_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let (path, second_head) = two_flushed_sections(dir.path());
        let file = fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(second_head + (SYNC_MARKER_SIZE as u64) / 2)
            .unwrap();
        drop(file);

        assert_eq!(replay_with_rejection(&path), (vec![0, 1], false));
    }

    #[test]
    fn the_first_head_is_written_once_by_the_flush_that_closes_its_section() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());
        // Reserved, not yet written: nothing is on disk before the first flush.
        assert!(
            !segment.path().exists(),
            "the first head must not reach disk before the flush that closes its section"
        );

        append(&segment, &mutation_n(1));
        let next_slot = segment.current_position();
        segment.flush_to_disk().unwrap();

        let on_disk = fs::read(segment.path()).unwrap();
        assert_eq!(
            &on_disk[HEADER_SIZE..HEADER_SIZE + SYNC_MARKER_SIZE],
            &marker_bytes(1, next_slot as u32),
            "the first head must link forward to the slot this flush reserved"
        );
        assert_eq!(
            on_disk.len() as u64,
            next_slot,
            "the flush stops before the newly reserved, still unwritten slot"
        );
        assert_eq!(segment.durable_watermark(), next_slot);
    }

    #[test]
    fn an_idle_flush_reserves_no_marker_and_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());
        append(&segment, &mutation_n(1));
        segment.flush_to_disk().unwrap();
        let position = segment.current_position();
        let bytes = fs::read(segment.path()).unwrap();
        for _ in 0..5 {
            segment.flush_to_disk().unwrap();
        }
        assert_eq!(segment.current_position(), position);
        assert_eq!(fs::read(segment.path()).unwrap(), bytes);
    }

    /// A reader tailing the open segment sees every entry in order across
    /// many flushes, and no byte it has seen on disk ever changes, in
    /// particular no marker it already followed.
    #[test]
    fn a_tailing_reader_sees_every_entry_and_no_seen_byte_changes() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(9, 64 * 1024, dir.path());
        append(&segment, &mutation_n(0));
        segment.flush_to_disk().unwrap();

        let mut reader = super::super::reader::SegmentReader::open(segment.path()).unwrap();
        let mut seen: Vec<i64> = Vec::new();
        let mut seen_bytes = fs::read(segment.path()).unwrap();
        while let Some((_, m)) = reader.next_entry().unwrap() {
            seen.push(m.timestamp);
        }
        let mut expected = vec![0];
        assert_eq!(seen, expected);

        let mut next = 1;
        for round in 0..20 {
            // A varying number of entries per section, including none.
            for _ in 0..(round % 4) {
                append(&segment, &mutation_n(next));
                expected.push(next);
                next += 1;
            }
            segment.flush_to_disk().unwrap();
            reader.refresh().unwrap();
            while let Some((_, m)) = reader.next_entry().unwrap() {
                seen.push(m.timestamp);
            }
            assert_eq!(seen, expected, "round {round}");
            let now = fs::read(segment.path()).unwrap();
            assert_eq!(
                &now[..seen_bytes.len()],
                &seen_bytes[..],
                "round {round}: bytes the reader already saw changed"
            );
            seen_bytes = now;
        }
        assert!(!reader.rejected_records());
    }

    /// Concurrent writers and flushers: every entry is replayable, and the
    /// file only ever grows by appending.
    #[test]
    fn concurrent_writers_and_flushers_keep_every_entry_and_never_rewrite() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Arc::new(Segment::new(3, 4 * 1024 * 1024, dir.path()));
        const WRITERS: i64 = 4;
        const PER_WRITER: i64 = 200;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flushers: Vec<_> = (0..3)
            .map(|_| {
                let seg = Arc::clone(&segment);
                let stop = Arc::clone(&stop);
                std::thread::spawn(move || {
                    let mut durable: Vec<u8> = Vec::new();
                    while !stop.load(Ordering::Acquire) {
                        seg.flush_to_disk().expect("flush");
                        let now = fs::read(seg.path()).expect("read segment");
                        assert!(now.len() >= durable.len(), "file shrank");
                        assert!(
                            now[..durable.len()] == durable[..],
                            "a durable byte was rewritten"
                        );
                        durable = now;
                    }
                })
            })
            .collect();
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                let seg = Arc::clone(&segment);
                std::thread::spawn(move || {
                    for i in 0..PER_WRITER {
                        append(&seg, &mutation_n(w * PER_WRITER + i));
                        if i % 7 == 0 {
                            seg.flush_to_disk().expect("writer flush");
                        }
                    }
                })
            })
            .collect();
        for h in writers {
            h.join().unwrap();
        }
        stop.store(true, Ordering::Release);
        for h in flushers {
            h.join().unwrap();
        }
        segment.flush_to_disk().unwrap();

        let mut stamps = replay(segment.path());
        stamps.sort_unstable();
        assert_eq!(stamps, (0..WRITERS * PER_WRITER).collect::<Vec<_>>());
    }

    /// A segment written by the previous binary: the initial marker and every
    /// force_sync marker were patched in place to point forward, and the last
    /// one is an EOF marker (`next = 0`) followed by entries that a plain
    /// flush appended after it. The current reader must replay all of it.
    #[test]
    fn a_segment_in_the_old_patched_layout_still_replays() {
        let dir = tempfile::tempdir().unwrap();
        let id = 77;
        let path = dir.path().join(format!("commitlog-{id}.log"));
        let mut file = vec![0u8; HEADER_SIZE];
        SegmentDescriptor::new(id).write_to(&mut file[..HEADER_SIZE]);

        let encode = |m: &Mutation| {
            let payload_size = m.serialized_size();
            let mut entry = vec![0u8; ENTRY_OVERHEAD + payload_size];
            let size_bytes = (payload_size as u32).to_be_bytes();
            entry[..4].copy_from_slice(&size_bytes);
            entry[4..8].copy_from_slice(&crc32fast::hash(&size_bytes).to_be_bytes());
            m.serialize_into(&mut entry[8..8 + payload_size]);
            let crc = crc32fast::hash(&entry[8..8 + payload_size]);
            entry[8 + payload_size..].copy_from_slice(&crc.to_be_bytes());
            entry
        };

        // Old layout: [hdr][M0][e0 e1][M1][e2][M2 = EOF][e3 e4], where the
        // old force_sync patched M0 -> M1 and M1 -> M2 after the fact.
        let sections: [&[i64]; 3] = [&[0, 1], &[2], &[3, 4]];
        let mut marker_offsets = Vec::new();
        for stamps in sections {
            marker_offsets.push(file.len());
            file.extend_from_slice(&[0u8; SYNC_MARKER_SIZE]);
            for &n in stamps {
                file.extend(encode(&mutation_n(n)));
            }
        }
        for pair in marker_offsets.windows(2) {
            file[pair[0]..pair[0] + SYNC_MARKER_SIZE]
                .copy_from_slice(&marker_bytes(id, pair[1] as u32));
        }
        let last = *marker_offsets.last().unwrap();
        file[last..last + SYNC_MARKER_SIZE].copy_from_slice(&marker_bytes(id, 0));
        fs::write(&path, &file).unwrap();

        assert_eq!(replay(&path), vec![0, 1, 2, 3, 4]);
    }

    /// The old layout's single-section case: a plain flush with the initial
    /// EOF marker and no force_sync at all.
    #[test]
    fn an_old_single_eof_section_segment_still_replays() {
        let dir = tempfile::tempdir().unwrap();
        let id = 78;
        let path = dir.path().join(format!("commitlog-{id}.log"));
        let segment = Segment::new(id, 4096, dir.path());
        append(&segment, &mutation_n(5));
        append(&segment, &mutation_n(6));
        // Build exactly what the old Segment::new + plain flush produced. The
        // reserved-but-unwritten head slot is zero in the buffer, so padding the
        // published prefix reproduces the same bytes without reading a range this
        // segment never published.
        // SAFETY: single-threaded here; `written()` bounds the view to bytes that exist.
        let published = unsafe { segment.buffer.prefix(segment.buffer.written()) };
        let mut file = published.to_vec();
        file.resize(segment.current_position() as usize, 0);
        file[HEADER_SIZE..HEADER_SIZE + SYNC_MARKER_SIZE].copy_from_slice(&marker_bytes(id, 0));
        fs::write(&path, &file).unwrap();
        assert_eq!(replay(&path), vec![5, 6]);
    }

    /// A segment that fills up closes its final section with `next = 0`,
    /// takes no further appends, and replays fully.
    #[test]
    fn a_full_segment_closes_its_final_section_to_eof_and_replays() {
        let dir = tempfile::tempdir().unwrap();
        let entry = Segment::entry_total_size(&mutation_n(0));
        // Room for the header, the first head, three entries, one more head
        // and part of a third: the second flush cannot reserve a slot.
        let capacity = INITIAL_POSITION as usize + 3 * entry + SYNC_MARKER_SIZE + 4;
        let segment = Segment::new(5, capacity, dir.path());
        append(&segment, &mutation_n(0));
        segment.flush_to_disk().unwrap();
        let second_head = segment.durable_watermark();
        append(&segment, &mutation_n(1));
        append(&segment, &mutation_n(2));
        let before_close = fs::read(segment.path()).unwrap();
        segment.flush_to_disk().unwrap();

        let on_disk = fs::read(segment.path()).unwrap();
        assert_eq!(&on_disk[..before_close.len()], &before_close[..]);
        let h = second_head as usize;
        assert_eq!(
            &on_disk[h..h + SYNC_MARKER_SIZE],
            &marker_bytes(5, 0),
            "the final head runs to EOF"
        );
        assert_eq!(on_disk.len() as u64, segment.current_position());
        assert!(
            segment.allocate_and_begin_write(ENTRY_OVERHEAD).is_none(),
            "a closed segment accepts no more appends"
        );
        // Later flushes are no-ops: nothing is ever rewritten.
        segment.flush_to_disk().unwrap();
        assert_eq!(fs::read(segment.path()).unwrap(), on_disk);
        assert_eq!(replay(segment.path()), vec![0, 1, 2]);
    }

    /// Rotation seals a segment with room left; its final flush closes the
    /// chain with `next = 0` too.
    #[test]
    fn a_sealed_segment_closes_its_final_section_to_eof() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(6, 64 * 1024, dir.path());
        append(&segment, &mutation_n(0));
        segment.flush_to_disk().unwrap();
        let head = segment.durable_watermark() as usize;
        append(&segment, &mutation_n(1));
        segment.seal_writes();
        segment.flush_to_disk().unwrap();
        segment.close_file_handle();
        segment.release_buffer();
        segment.flush_to_disk().unwrap();

        let on_disk = fs::read(segment.path()).unwrap();
        assert_eq!(&on_disk[head..head + SYNC_MARKER_SIZE], &marker_bytes(6, 0));
        assert_eq!(replay(segment.path()), vec![0, 1]);
    }

    #[test]
    fn segment_path_format() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(42, 4096, dir.path());
        assert_eq!(
            segment.path().file_name().unwrap().to_str().unwrap(),
            "commitlog-42.log"
        );
    }

    // -----------------------------------------------------------------------
    // Buffer release tests (P0 OOM fix)
    // -----------------------------------------------------------------------

    #[test]
    fn release_buffer_frees_memory() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());

        // Write an entry and flush so the segment has real data on disk.
        let m = simple_mutation();
        let total_size = Segment::entry_total_size(&m);
        let offset = segment.allocate(total_size).unwrap();
        segment.write_entry(offset, &m);
        segment.flush_to_disk().unwrap();

        // Buffer is live before release.
        assert_eq!(segment.buffer_bytes(), 4096);

        segment.release_buffer();

        // Buffer is gone after release; only metadata remains.
        assert_eq!(segment.buffer_bytes(), 0);
    }

    #[test]
    fn release_buffer_preserves_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(42, 4096, dir.path());
        let table = TableId::new("ks", "tbl");
        let pos = CommitLogPosition {
            segment_id: 42,
            offset: 25,
        };
        segment.mark_table_dirty(&table, pos);

        segment.release_buffer();

        // Metadata fields survive the release.
        assert_eq!(segment.id, 42);
        assert_eq!(
            segment.path().file_name().unwrap().to_str().unwrap(),
            "commitlog-42.log"
        );
        let dirty = segment.dirty_table_positions();
        assert_eq!(dirty.len(), 1, "dirty_tables must survive release_buffer");
        assert_eq!(dirty[0], (table.clone(), pos));
    }

    #[test]
    fn buffer_bytes_returns_capacity_before_release() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 8192, dir.path());
        assert_eq!(segment.buffer_bytes(), 8192);
    }

    /// A reservation is a claim on bytes, not a claim that they exist yet.
    ///
    /// A flush that runs between `allocate()` and `write_entry()` must publish
    /// only the fully-written prefix. Publishing the whole reservation writes
    /// zeros over the entry, and the incremental watermark then starts past
    /// those bytes, so the entry is never written again: the index says the
    /// entry is at that offset and the file holds zeros there.
    ///
    /// `allocate()` is public and `engine.rs` writes through it, so this is a
    /// reachable window, not a synthetic one.
    #[test]
    fn a_flush_between_a_reservation_and_its_write_must_not_publish_unwritten_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 8192, dir.path());
        let m = simple_mutation();
        let total = Segment::entry_total_size(&m);

        let first = segment.allocate(total).expect("room for one entry");
        segment.write_entry(first, &m);
        segment.flush_to_disk().unwrap();

        // The window `allocate_and_begin_write()` covers with the in-flight
        // counter: the range is reserved, and no byte of it has been written.
        let second = segment.allocate(total).expect("room for a second entry");
        segment.flush_to_disk().unwrap();

        segment.write_entry(second, &m);
        segment.flush_to_disk().unwrap();

        let on_disk = fs::read(segment.path()).unwrap();
        let first_entry = &on_disk[first as usize..first as usize + total];
        let second_entry = &on_disk[second as usize..second as usize + total];
        assert_eq!(
            first_entry, second_entry,
            "the entry written after the intermediate flush is not on disk at its own \
             offset: that flush published a reserved range whose bytes did not exist yet"
        );
    }

    /// Every writer may hold a `&mut` to its own reserved range, and two
    /// writers' ranges are disjoint — but a `&mut` to the *whole* buffer on
    /// each thread means the two references overlap, which is UB under Stacked
    /// and Tree Borrows however disjoint the bytes they touch. This is the
    /// commit log's durability path, so the test drives it the way `append`
    /// does: one reservation per writer, all reservations taken before any
    /// write begins.
    ///
    /// The bytes are checked against the same writes done one at a time, so
    /// the assertion is "the concurrent result is byte-for-byte the serial
    /// result", not merely "nothing panicked".
    ///
    /// The comparison is over the buffer's published prefix, which is what both
    /// a flusher and this test read; the on-disk check is skipped under Miri,
    /// which has no `fdatasync`.
    #[test]
    fn concurrent_writers_take_disjoint_ranges_and_lose_no_bytes() {
        use std::sync::Barrier;

        const WRITERS: usize = 8;
        // Miri interprets one thread at a time and is orders of magnitude
        // slower; the aliasing violation needs only one preemption.
        let rounds = if cfg!(miri) { 4 } else { 16 };
        let total = Segment::entry_total_size(&simple_mutation());
        let capacity = 4096 + WRITERS * total;

        for _ in 0..rounds {
            // Reference: the same writes one at a time, so `expected` is the
            // concatenation of what each writer wrote and nothing else.
            let serial_dir = tempfile::tempdir().unwrap();
            let serial = Segment::new(1, capacity, serial_dir.path());
            let mut expected_offsets = Vec::new();
            for i in 0..WRITERS {
                let mut m = simple_mutation();
                m.timestamp = 1_000 + i as i64;
                let off = serial.allocate(total).expect("one block per writer");
                serial.write_entry(off, &m);
                expected_offsets.push(off);
            }
            let expected = written_prefix(&serial).to_vec();

            let dir = tempfile::tempdir().unwrap();
            let segment = Arc::new(Segment::new(1, capacity, dir.path()));
            let barrier = Arc::new(Barrier::new(WRITERS));
            let mut handles = Vec::new();
            for i in 0..WRITERS {
                let segment = Arc::clone(&segment);
                let barrier = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    let mut m = simple_mutation();
                    m.timestamp = 1_000 + i as i64;
                    let off = segment.allocate(total).expect("one block per writer");
                    // Everything is reserved before anything is written, so
                    // every writer owns its range at the same time.
                    barrier.wait();
                    segment.write_entry(off, &m);
                    (i, off)
                }));
            }
            // Reservations complete in scheduler order, not writer order, so
            // each block is checked against the offset its own writer took.
            let mut assigned: Vec<(usize, u64)> =
                handles.into_iter().map(|h| h.join().unwrap()).collect();
            assigned.sort_unstable();
            let mut offsets: Vec<u64> = assigned.iter().map(|(_, off)| *off).collect();
            offsets.sort_unstable();
            let mut expected_sorted = expected_offsets.clone();
            expected_sorted.sort_unstable();
            assert_eq!(offsets, expected_sorted, "reservations must stay disjoint");

            let actual = written_prefix(&segment);

            assert_eq!(
                actual.len(),
                expected.len(),
                "the concurrent segment published a different number of bytes"
            );
            for (i, off) in &assigned {
                let off = *off as usize;
                let serial_off = expected_offsets[*i] as usize;
                assert_eq!(
                    &actual[off..off + total],
                    &expected[serial_off..serial_off + total],
                    "writer {i}'s block at offset {off} does not hold that writer's entry"
                );
            }

            // And the buffer as a whole is the header followed by each writer's
            // block, laid down in reservation order — the concatenation, with
            // no interleaving and no gap.
            let mut blocks: Vec<(u64, usize)> =
                assigned.iter().map(|(i, off)| (*off, *i)).collect();
            blocks.sort_unstable();
            let mut concatenated = expected[..INITIAL_POSITION as usize].to_vec();
            for (_, i) in blocks {
                let serial_off = expected_offsets[i] as usize;
                concatenated.extend_from_slice(&expected[serial_off..serial_off + total]);
            }
            assert_eq!(
                actual, concatenated,
                "the segment is not the concatenation of what each writer wrote"
            );

            // The same bytes must reach the file through the flush path. Miri
            // stops at the sync syscall (`fdatasync` is unsupported there), so
            // that half is checked on a real target only.
            if !cfg!(miri) {
                segment.flush_to_disk().unwrap();
                let on_disk = fs::read(segment.path()).unwrap();
                // `concatenated` was built from a segment nothing ever flushed, so
                // its head slot is still the zero placeholder. The flush closes the
                // first section, which writes that slot's real marker (pointing at
                // the slot it reserved for the next one) and carries the file up to
                // the watermark. Substitute the marker the flush was responsible for
                // and the rest of the bytes must match block for block.
                let end = segment.durable_watermark() as usize;
                assert_eq!(
                    on_disk.len(),
                    end,
                    "the flush wrote past the durable watermark"
                );
                let mut expected_on_disk = concatenated;
                expected_on_disk[HEADER_SIZE..HEADER_SIZE + SYNC_MARKER_SIZE]
                    .copy_from_slice(&marker_bytes(1, end as u32));
                assert_eq!(
                    on_disk, expected_on_disk,
                    "the flush published different bytes"
                );
            }
        }
    }

    /// Regression: a `flush_to_disk()` racing with `release_buffer()`
    /// must not panic on `&buf[..current_pos]` when the buffer has been
    /// emptied. Pre-fix the periodic flusher would observe a torn
    /// `(ptr, len, cap)` tuple — `len = 0` while the captured
    /// `current_pos` was still > 0 — and panic with
    /// `range end index N out of range for slice of length 0`.
    /// The fix serialises `release_buffer` against the file_handle
    /// lock and adds a `buf.len() < current_pos` short-circuit at the
    /// top of `flush_to_disk`.
    #[test]
    fn flush_after_release_buffer_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let segment = Segment::new(1, 4096, dir.path());
        let m = simple_mutation();
        let total_size = Segment::entry_total_size(&m);
        let offset = segment
            .allocate(total_size)
            .expect("allocate within capacity");
        segment.write_entry(offset, &m);

        // Mimic the force_rotate ordering: flush, close, release.
        segment.flush_to_disk().expect("first flush ok");
        segment.close_file_handle();
        segment.release_buffer();

        // A late periodic flush firing now must not panic; it is a no-op.
        segment
            .flush_to_disk()
            .expect("post-release flush must succeed (no-op)");
    }

    /// Stress variant of the above: many concurrent flushes hammering
    /// a segment that gets `release_buffer`'d mid-stream. Without the
    /// lock fix this panics within the first few iterations on macOS
    /// arm64 in debug.
    #[test]
    fn flush_to_disk_race_with_release_buffer_does_not_panic() {
        for _ in 0..16 {
            let dir = tempfile::tempdir().unwrap();
            let segment = Arc::new(Segment::new(1, 8192, dir.path()));
            let m = simple_mutation();
            let total_size = Segment::entry_total_size(&m);
            for _ in 0..32 {
                if let Some(off) = segment.allocate(total_size) {
                    segment.write_entry(off, &m);
                } else {
                    break;
                }
            }

            let mut handles = Vec::new();
            for _ in 0..4 {
                let s = Arc::clone(&segment);
                handles.push(std::thread::spawn(move || {
                    for _ in 0..200 {
                        s.flush_to_disk()
                            .expect("a flush racing release must not fail");
                    }
                }));
            }
            // Mimic force_rotate: flush, close, release, while the
            // periodic-flush threads above may still be in flight.
            std::thread::sleep(std::time::Duration::from_micros(50));
            segment.flush_to_disk().expect("rotate flush ok");
            segment.close_file_handle();
            segment.release_buffer();

            for h in handles {
                h.join().expect("flush thread must not panic");
            }
        }
    }
}

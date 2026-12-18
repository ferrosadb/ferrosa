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

//! Module: the per-segment state of a v2 (fnf-framed) commit-log segment.
//! Correctness: a section is framed only once every slot it allocated is
//! filled, and its trailer lists every table an entry in it names.
//! Last revised: 2026-12-12
//! Last changed: New (commit log v2, step P3).
//!
//! Three pieces, all safe code; the buffer itself stays in `segment.rs`:
//!
//! - **The allocation word.** A v2 segment's `position` packs the next slot
//!   index (high 32 bits) with the next byte offset (low 32 bits), so one CAS
//!   hands a writer both its bytes and its slot (decision D7). Slot order is
//!   therefore offset order.
//! - **The slot table.** A writer publishes its entry's `(len, crc32c)` into
//!   its slot after the bytes are written. The flusher combines the slot
//!   values of a section into the section CRC and never reads entry bytes; an
//!   empty slot means the section is not finished and the flusher waits.
//! - **The table registry.** Entries name their table by an index into the
//!   section trailer. Lookups are lock-free; registering a table takes a
//!   mutex that the flusher also holds while it reserves a section's trailer,
//!   so a table registered after the trailer was sized lands in a later
//!   section.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use ferrosa_common::mutation_id::{high_half, is_structured, low_half};
use parking_lot::{Mutex, MutexGuard};

use super::v2_codec::{
    encode_trailer, prefix_record_len, varint_len, EntryCrc, IdDict, TrailerPrefix,
};

/// The low half of the allocation word: the next byte offset.
pub(crate) const OFFSET_MASK: u64 = u32::MAX as u64;

/// The slot count the final close stores: no slot index is below the table
/// length any more, so every later allocation fails and nothing can land
/// after the last trailer.
pub(crate) const CLOSED_SLOTS: u32 = u32::MAX;

/// Packs a slot index and a byte offset into one allocation word.
pub(crate) fn pack(slot: u32, offset: u64) -> u64 {
    debug_assert!(offset <= OFFSET_MASK, "offset {offset} exceeds u32");
    (u64::from(slot) << 32) | (offset & OFFSET_MASK)
}

/// The `(slot, offset)` an allocation word holds.
pub(crate) fn unpack(word: u64) -> (u32, u64) {
    ((word >> 32) as u32, word & OFFSET_MASK)
}

/// Sizing tunables of v2 segments, read once per process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct V2Tunables {
    /// One slot per this many bytes of segment capacity. A segment whose
    /// entries average fewer bytes runs out of slots first and rotates early
    /// (counted in `ferrosa_commitlog_v2_slot_exhausted_total`).
    pub slot_bytes: usize,
    /// Bytes kept free at the end of a segment for the last section's
    /// trailer; it also caps the tables one segment can name.
    pub trailer_reserve: usize,
    /// How long a flusher waits for the writers of its section to publish
    /// their slots. Past it the section fails, nothing in it is acknowledged
    /// and the commit log refuses every later write (fail-stop).
    pub slot_wait: Duration,
    /// The largest section, whole frame included. The writer closes a
    /// section before it would grow past this, and the reader buffers at
    /// most one section of this size, whatever the segment size.
    pub max_section: usize,
    /// The most mutation-id prefixes one segment lists (decision D8). Ids with a prefix past
    /// it are stored whole (16 bytes), counted in
    /// `ferrosa_commitlog_v2_id_inline_fallback_total`.
    pub max_id_prefixes: usize,
}

impl V2Tunables {
    pub(crate) const SLOT_BYTES_ENV: &'static str = "FERROSA_COMMITLOG_V2_SLOT_BYTES";
    pub(crate) const TRAILER_RESERVE_ENV: &'static str =
        "FERROSA_COMMITLOG_V2_TRAILER_RESERVE_BYTES";
    pub(crate) const SLOT_WAIT_ENV: &'static str = "FERROSA_COMMITLOG_V2_SLOT_WAIT_MS";
    pub(crate) const MAX_SECTION_ENV: &'static str = "FERROSA_COMMITLOG_V2_MAX_SECTION_BYTES";
    pub(crate) const MAX_ID_PREFIXES_ENV: &'static str = "FERROSA_COMMITLOG_V2_MAX_ID_PREFIXES";
    /// One prefix per process start of each coordinator whose writes reach this node; 64
    /// covers a cluster of dozens of nodes with restarts inside one segment's lifetime.
    pub(crate) const DEFAULT_MAX_ID_PREFIXES: usize = 64;
    /// 1024 records take at most 19 KiB of a 64 KiB trailer reserve.
    const MAX_ID_PREFIXES_CEILING: usize = 1024;
    const DEFAULT_SLOT_BYTES: usize = 32;
    const DEFAULT_TRAILER_RESERVE: usize = 64 * 1024;
    /// A writer encodes in well under a millisecond; ten seconds only trips
    /// on a writer that died or is stuck, never on a busy one.
    const DEFAULT_SLOT_WAIT_MS: u64 = 10_000;
    /// 64 MiB: a section that large takes a 10 ms periodic sync at 6 GB/s.
    const DEFAULT_MAX_SECTION: usize = 64 << 20;
    /// Room a section must keep for entries beyond its prefix and trailer.
    const MIN_SECTION_ENTRY_ROOM: usize = 4096;

    /// Reads every variable; a malformed or out-of-range value is an error,
    /// as is a max section with no room for entries past the trailer reserve.
    pub(crate) fn try_from_env() -> Result<Self, String> {
        let tunables = Self::read_env()?;
        let floor = tunables.trailer_reserve
            + super::v2_codec::SECTION_PREFIX_LEN
            + Self::MIN_SECTION_ENTRY_ROOM;
        if tunables.max_section < floor {
            return Err(format!(
                "{}={} leaves no room for entries: it must be at least {floor} \
                 ({} plus the section prefix and {} bytes)",
                Self::MAX_SECTION_ENV,
                tunables.max_section,
                Self::TRAILER_RESERVE_ENV,
                Self::MIN_SECTION_ENTRY_ROOM
            ));
        }
        Ok(tunables)
    }

    fn read_env() -> Result<Self, String> {
        Ok(Self {
            max_section: ferrosa_common::tunable::read_num_in(
                Self::MAX_SECTION_ENV,
                Self::DEFAULT_MAX_SECTION,
                64 << 10,
                u32::MAX as usize,
            )?,
            slot_bytes: ferrosa_common::tunable::read_num_in(
                Self::SLOT_BYTES_ENV,
                Self::DEFAULT_SLOT_BYTES,
                4,
                1 << 20,
            )?,
            trailer_reserve: ferrosa_common::tunable::read_num_in(
                Self::TRAILER_RESERVE_ENV,
                Self::DEFAULT_TRAILER_RESERVE,
                256,
                1 << 24,
            )?,
            slot_wait: Duration::from_millis(ferrosa_common::tunable::read_num_in(
                Self::SLOT_WAIT_ENV,
                Self::DEFAULT_SLOT_WAIT_MS,
                1,
                600_000,
            )?),
            max_id_prefixes: ferrosa_common::tunable::read_num_in(
                Self::MAX_ID_PREFIXES_ENV,
                Self::DEFAULT_MAX_ID_PREFIXES,
                1,
                Self::MAX_ID_PREFIXES_CEILING,
            )?,
        })
    }

    /// The process-wide values. Startup validates them first
    /// (`runtime_tuning::validate_env`), so the panic here is unreachable in
    /// a node that started.
    pub(crate) fn get() -> Self {
        static TUNABLES: OnceLock<V2Tunables> = OnceLock::new();
        *TUNABLES.get_or_init(|| ferrosa_common::tunable::or_die(Self::try_from_env()))
    }

    /// Slots for a segment of `capacity` bytes.
    pub(crate) fn slots_for(&self, capacity: usize) -> usize {
        (capacity / self.slot_bytes).clamp(1, CLOSED_SLOTS as usize - 1)
    }
}

/// Allocations refused because a v2 segment ran out of slots before bytes.
static SLOT_EXHAUSTED_TOTAL: AtomicU64 = AtomicU64::new(0);
/// Allocations refused because a v2 segment could not list another table.
static REGISTRY_FULL_TOTAL: AtomicU64 = AtomicU64::new(0);

pub(crate) fn slot_exhausted_total() -> u64 {
    SLOT_EXHAUSTED_TOTAL.load(Ordering::Relaxed)
}

pub(crate) fn registry_full_total() -> u64 {
    REGISTRY_FULL_TOTAL.load(Ordering::Relaxed)
}

/// Structured mutation ids stored whole because their segment could not list another prefix
/// (decision D8, FMEA CF-17).
static ID_INLINE_FALLBACK_TOTAL: AtomicU64 = AtomicU64::new(0);

pub(crate) fn id_inline_fallback_total() -> u64 {
    ID_INLINE_FALLBACK_TOTAL.load(Ordering::Relaxed)
}

/// Contention counters (t_89479eb6), Relaxed: each is one uncontended-path
/// increment on an already-slow branch (a lost CAS, a section close, an
/// empty slot), never on an append that goes straight through.
///
/// Allocation CASes lost to another writer or a close, both formats.
static ALLOC_CAS_RETRIES_TOTAL: AtomicU64 = AtomicU64::new(0);
/// Sections a writer closed itself because its entry would not fit.
static INLINE_SECTION_CLOSES_TOTAL: AtomicU64 = AtomicU64::new(0);
/// Slots a section close found unpublished and had to wait for.
static SLOT_WAITS_TOTAL: AtomicU64 = AtomicU64::new(0);

pub(crate) fn alloc_cas_retries_total() -> u64 {
    ALLOC_CAS_RETRIES_TOTAL.load(Ordering::Relaxed)
}

pub(crate) fn inline_section_closes_total() -> u64 {
    INLINE_SECTION_CLOSES_TOTAL.load(Ordering::Relaxed)
}

pub(crate) fn slot_waits_total() -> u64 {
    SLOT_WAITS_TOTAL.load(Ordering::Relaxed)
}

pub(crate) fn note_alloc_cas_retry() {
    ALLOC_CAS_RETRIES_TOTAL.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn note_inline_section_close() {
    INLINE_SECTION_CLOSES_TOTAL.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn note_slot_exhausted(segment_id: u64, slots: usize) {
    // Once per segment: the CAS that sees it fails, the caller rotates.
    SLOT_EXHAUSTED_TOTAL.fetch_add(1, Ordering::Relaxed);
    tracing::warn!(
        segment_id,
        slots,
        env = V2Tunables::SLOT_BYTES_ENV,
        "commitlog v2: segment ran out of entry slots before bytes; rotating early \
         (entries are smaller than the slot sizing assumes)"
    );
}

/// Sections that could not be sealed: a slot stayed empty past the deadline or
/// its writer died. Each one fences the commit log.
static SECTION_SEAL_FAILURES_TOTAL: AtomicU64 = AtomicU64::new(0);

pub(crate) fn section_seal_failures_total() -> u64 {
    SECTION_SEAL_FAILURES_TOTAL.load(Ordering::Relaxed)
}

/// The value a dying writer stores in its slot. No real entry has a length
/// of `u32::MAX` (a segment holds less than 4 GiB of entries).
const POISONED_SLOT: u64 = u64::MAX;

/// Length of the slot list in one [`SlotWaitFailure`]: how many of the
/// empty or poisoned slots its ERROR line names. It bounds one field of one
/// diagnostic value, not a query result; the full number is in `count`.
const FAILED_SLOT_LIST_LEN: usize = 32;

/// Why a section's slots could not all be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SlotWaitFailure {
    /// A writer died between its allocation and its publish.
    pub poisoned: bool,
    /// Up to [`FAILED_SLOT_LIST_LEN`] of the slots that are empty or poisoned.
    pub slots: Vec<u32>,
    /// How many there are in all.
    pub count: usize,
    /// How long the flusher waited.
    pub waited: Duration,
}

/// The `(len, crc32c)` each entry's writer publishes (decision D7).
pub(crate) struct SlotTable {
    slots: Box<[AtomicU64]>,
}

impl SlotTable {
    /// `n` empty slots. Zeroed by the allocator, so untouched pages cost no
    /// memory.
    pub(crate) fn new(n: usize) -> Self {
        assert!(n > 0, "a slot table needs at least one slot");
        Self {
            slots: bytemuck::zeroed_slice_box(n),
        }
    }

    /// Publishes a finished entry. `Release`: its bytes are written first.
    pub(crate) fn publish(&self, slot: u32, entry: EntryCrc) {
        debug_assert_ne!(entry.to_slot(), POISONED_SLOT);
        self.slots[slot as usize].store(entry.to_slot(), Ordering::Release);
    }

    /// Marks a slot whose writer died before publishing. The flusher then
    /// fails the section instead of waiting for it or checksumming a hole.
    pub(crate) fn poison(&self, slot: u32) {
        self.slots[slot as usize].store(POISONED_SLOT, Ordering::Release);
    }

    /// Waits until every slot in `range` is filled, for at most `deadline`,
    /// and returns how long it waited. A writer fills its slot without taking
    /// any lock the caller holds, so a healthy wait ends once each writer
    /// finishes encoding. A poisoned slot fails at once; an empty one fails
    /// once the deadline passes.
    pub(crate) fn wait_filled(
        &self,
        range: Range<u32>,
        deadline: Duration,
    ) -> Result<Duration, Box<SlotWaitFailure>> {
        let started = Instant::now();
        for slot in range.clone() {
            let mut spins = 0u32;
            loop {
                match self.slots[slot as usize].load(Ordering::Acquire) {
                    POISONED_SLOT => return Err(self.failure(range, true, started)),
                    0 => {}
                    _ => break,
                }
                if spins == 0 {
                    SLOT_WAITS_TOTAL.fetch_add(1, Ordering::Relaxed);
                }
                spins = spins.saturating_add(1);
                if spins <= 1000 {
                    std::hint::spin_loop();
                    continue;
                }
                if started.elapsed() >= deadline {
                    return Err(self.failure(range, false, started));
                }
                std::thread::yield_now();
            }
        }
        Ok(started.elapsed())
    }

    fn failure(&self, range: Range<u32>, poisoned: bool, started: Instant) -> Box<SlotWaitFailure> {
        let bad = |slot: &u32| {
            let v = self.slots[*slot as usize].load(Ordering::Acquire);
            v == 0 || v == POISONED_SLOT
        };
        Box::new(SlotWaitFailure {
            poisoned,
            slots: range
                .clone()
                .filter(bad)
                .take(FAILED_SLOT_LIST_LEN)
                .collect(),
            count: range.filter(bad).count(),
            waited: started.elapsed(),
        })
    }

    /// The published entry of `slot`. Call after
    /// [`wait_filled`](Self::wait_filled) returned `Ok`; an empty or poisoned
    /// slot is `None`.
    pub(crate) fn entry(&self, slot: u32) -> Option<EntryCrc> {
        match self.slots[slot as usize].load(Ordering::Acquire) {
            POISONED_SLOT => None,
            v => EntryCrc::from_slot(v),
        }
    }
}

/// Shared by every segment of one commit log. Once a section cannot be
/// sealed, the log can no longer prove what it acknowledges, so it refuses
/// every later write until the node restarts and replays (fail-stop).
#[derive(Debug, Default)]
pub(crate) struct SectionFence {
    reason: OnceLock<String>,
}

impl SectionFence {
    /// Records the first failure. Later ones are logged by their caller.
    pub(crate) fn trip(&self, reason: &str) {
        if self.reason.set(reason.to_string()).is_ok() {
            tracing::error!(
                reason,
                "commit log FENCED: a v2 section could not be sealed; every write is refused \
                 until this node restarts and replays its commit log"
            );
        }
    }

    /// `Err(CommitLogNotDurable)` once tripped.
    pub(crate) fn check(&self) -> ferrosa_common::Result<()> {
        match self.reason.get() {
            None => Ok(()),
            Some(reason) => Err(ferrosa_common::Error::from(
                ferrosa_common::ErrorKind::CommitLogNotDurable {
                    reason: format!(
                        "the commit log is fenced after a section could not be sealed \
                         ({reason}); restart the node to replay it"
                    ),
                },
            )),
        }
    }
}

/// Logs and counts a section that could not be sealed; returns its reason.
pub(crate) fn note_seal_failure(segment_id: u64, section: u32, f: &SlotWaitFailure) -> String {
    SECTION_SEAL_FAILURES_TOTAL.fetch_add(1, Ordering::Relaxed);
    let cause = if f.poisoned {
        "a writer died between its allocation and its publish"
    } else {
        "a writer did not publish its slot before the deadline"
    };
    tracing::error!(
        segment_id,
        section,
        empty_slots = ?f.slots,
        empty_slot_count = f.count,
        waited_ms = f.waited.as_millis() as u64,
        env = V2Tunables::SLOT_WAIT_ENV,
        "commit log v2: section cannot be sealed ({cause}); nothing in it is acknowledged"
    );
    format!(
        "segment {segment_id} section {section}: {cause}; {} slot(s) unfilled, first {:?}, \
         after {} ms",
        f.count,
        f.slots,
        f.waited.as_millis()
    )
}

/// What a writer learns from the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lookup {
    /// The table's index in this segment's trailers.
    Index(u32),
    /// The trailer reserve cannot list another table: rotate.
    Full,
}

/// A registered table: `(keyspace, table)` as bytes.
type TableName = (Box<[u8]>, Box<[u8]>);

#[cfg(test)]
thread_local! {
    /// Trailers serialized on this thread, for the close-cost test.
    static TRAILER_BUILDS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Trailers serialized on this thread since it started.
#[cfg(test)]
pub(crate) fn trailer_builds() -> u64 {
    TRAILER_BUILDS.with(|b| b.get())
}

#[cfg(test)]
thread_local! {
    /// Registry entries (names and lookup entries) copied by registrations
    /// on this thread, for the registration-cost test.
    static REGISTRY_ENTRY_COPIES: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Registry entries copied on this thread since it started.
#[cfg(test)]
pub(crate) fn registry_entry_copies() -> u64 {
    REGISTRY_ENTRY_COPIES.with(|c| c.get())
}

/// Buckets of [`NameLog`]: bucket `b` holds `2^b` names, so 32 cover u32.
const NAME_BUCKETS: usize = 32;

/// The append-only list of a segment's table names. A name never moves once
/// written, so a snapshot is this list plus a length: registering a table
/// writes one slot and copies nothing. Written only under the registry's
/// insert mutex; read lock-free below a published snapshot's length.
struct NameLog {
    buckets: [OnceLock<Box<[OnceLock<TableName>]>>; NAME_BUCKETS],
}

impl Default for NameLog {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| OnceLock::new()),
        }
    }
}

impl NameLog {
    /// `(bucket, offset)` of name `index`.
    fn place(index: u32) -> (usize, usize) {
        let n = u64::from(index) + 1;
        let bucket = 63 - n.leading_zeros() as usize;
        (bucket, (n - (1u64 << bucket)) as usize)
    }

    fn get(&self, index: u32) -> Option<&TableName> {
        let (bucket, offset) = Self::place(index);
        self.buckets[bucket].get()?.get(offset)?.get()
    }

    /// Writes name `index`. Each index is written once, in order.
    fn put(&self, index: u32, name: TableName) {
        let (bucket, offset) = Self::place(index);
        let slots = self.buckets[bucket]
            .get_or_init(|| (0..1usize << bucket).map(|_| OnceLock::new()).collect());
        assert!(
            slots[offset].set(name).is_ok(),
            "registry name {index} written twice"
        );
    }
}

/// Open-addressing lookup from name hash to `index + 1` (0 is empty). It
/// doubles before it is half full, so its rebuilds copy O(1) entries per
/// registration, amortized.
struct NameIndex {
    slots: Box<[AtomicU32]>,
}

impl NameIndex {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            slots: (0..capacity.next_power_of_two().max(16))
                .map(|_| AtomicU32::new(0))
                .collect(),
        }
    }

    /// Adds `index` under `hash`. The caller keeps the load under half, so
    /// a free slot exists.
    fn insert(&self, hash: u64, index: u32) {
        let mask = self.slots.len() - 1;
        let start = hash as usize & mask;
        let free = (0..self.slots.len())
            .map(|step| (start + step) & mask)
            .find(|at| self.slots[*at].load(Ordering::Relaxed) == 0)
            .expect("the name index is kept under half full");
        self.slots[free].store(index + 1, Ordering::Release);
    }
}

/// What every snapshot of one registry shares.
#[derive(Default)]
struct RegistryShared {
    names: NameLog,
}

/// Prefix counts up to which [`PrefixSet::get`] scans instead of hashing.
const SCANNED_PREFIX_COUNT: usize = 8;

/// The id prefixes a segment lists (decision D8). Append-only like the table names; a
/// registration clones it, which is bounded by `commitlog_v2_max_id_prefixes` (at most 1024).
#[derive(Default, Clone)]
struct PrefixSet {
    /// Record `i` has index `i`.
    records: Vec<TrailerPrefix>,
    by_prefix: HashMap<u64, u32>,
    /// Bytes of the records (the count varint is not included).
    records_len: usize,
}

impl PrefixSet {
    /// A segment usually lists one prefix per coordinator that wrote to it, a
    /// handful: up to [`SCANNED_PREFIX_COUNT`] are scanned, which beats hashing the
    /// key (SipHash) on every append (t_30f20075).
    fn get(&self, prefix: u64) -> Option<&TrailerPrefix> {
        if self.records.len() <= SCANNED_PREFIX_COUNT {
            return self.records.iter().find(|r| r.prefix == prefix);
        }
        self.records.get(*self.by_prefix.get(&prefix)? as usize)
    }

    fn trailer_len(&self) -> usize {
        varint_len(self.records.len() as u64) + self.records_len
    }

    /// The trailer bytes the prefix list takes once one more record is listed.
    fn trailer_len_with_one_more(&self) -> usize {
        let next = self.records.len() as u32;
        varint_len(u64::from(next) + 1) + self.records_len + prefix_record_len(next)
    }

    fn with(&self, prefix: u64, base: u64) -> (Self, TrailerPrefix) {
        let record = TrailerPrefix {
            index: self.records.len() as u32,
            prefix,
            base,
        };
        let mut next = self.clone();
        next.records.push(record);
        next.by_prefix.insert(prefix, record.index);
        next.records_len += prefix_record_len(record.index);
        (next, record)
    }
}

/// An immutable view of the tables a segment has registered: the first
/// `len` names of the shared, append-only log.
pub(crate) struct RegistrySnapshot {
    shared: Arc<RegistryShared>,
    /// Name hash to index. Shared with later snapshots until one outgrows it
    /// (they add to it; `find` skips their indices). Held here rather than
    /// behind its own `ArcSwap`, so a lookup costs one snapshot load.
    index: Arc<NameIndex>,
    /// `by_key[k] = index + 1` for a [`TableKey`](super::TableKey) `k` bound
    /// to a registered table (0: not bound). In memory only; it never changes
    /// the trailer.
    by_key: Arc<Vec<u32>>,
    len: u32,
    /// Bytes of the per-table records (the count varint is not included).
    records_len: usize,
    /// The id prefixes listed, shared by every snapshot until one registers.
    prefixes: Arc<PrefixSet>,
    /// The serialized trailer, built by the first close that needs it. The
    /// snapshot never changes, so neither do these bytes; a registration
    /// makes a new snapshot with an empty cache.
    trailer: OnceLock<Box<[u8]>>,
}

impl Default for RegistrySnapshot {
    fn default() -> Self {
        Self {
            shared: Arc::default(),
            index: Arc::new(NameIndex::with_capacity(16)),
            by_key: Arc::default(),
            len: 0,
            records_len: 0,
            prefixes: Arc::default(),
            trailer: OnceLock::new(),
        }
    }
}

fn name_hash(keyspace: &str, table: &str) -> u64 {
    name_hash_bytes(keyspace.as_bytes(), table.as_bytes())
}

/// One multiply-rotate step of the name hash (the FxHash step).
#[inline]
fn fx_step(h: u64, word: u64) -> u64 {
    const K: u64 = 0x517c_c1b7_2722_0a95;
    (h.rotate_left(5) ^ word).wrapping_mul(K)
}

/// The name index's hash of `keyspace.table`. In memory only, never stored,
/// and every hit is confirmed by comparing the names, so it needs only to
/// spread: one multiply per 8 bytes, where SipHash took about 8% of a v2
/// append (t_30f20075). Each part's length goes in first, so `("ab", "c")`
/// and `("a", "bc")` differ.
fn name_hash_bytes(keyspace: &[u8], table: &[u8]) -> u64 {
    let mut h = 0u64;
    for part in [keyspace, table] {
        h = fx_step(h, part.len() as u64);
        let (words, rest) = part.as_chunks::<8>();
        for word in words {
            h = fx_step(h, u64::from_le_bytes(*word));
        }
        if !rest.is_empty() {
            let mut tail = [0u8; 8];
            tail[..rest.len()].copy_from_slice(rest);
            h = fx_step(h, u64::from_le_bytes(tail));
        }
    }
    // The index masks the low bits, which a multiply mixes least: fold the
    // high half down.
    h ^ (h >> 32)
}

fn record_len(index: u32, keyspace: &[u8], table: &[u8]) -> usize {
    varint_len(u64::from(index))
        + varint_len(keyspace.len() as u64)
        + keyspace.len()
        + varint_len(table.len() as u64)
        + table.len()
}

impl RegistrySnapshot {
    fn find(&self, keyspace: &str, table: &str) -> Option<u32> {
        // A name registered after this snapshot is not in it: indices at or
        // past `len` are skipped. A plain loop: the iterator chain did not
        // inline and cost about 4% of an append (t_30f20075).
        let slots = &self.index.slots;
        let mask = slots.len() - 1;
        let start = name_hash(keyspace, table) as usize & mask;
        for step in 0..slots.len() {
            let stored = slots[(start + step) & mask].load(Ordering::Acquire);
            if stored == 0 {
                return None;
            }
            let i = stored - 1;
            if i < self.len
                && self
                    .shared
                    .names
                    .get(i)
                    .is_some_and(|(k, t)| **k == *keyspace.as_bytes() && **t == *table.as_bytes())
            {
                return Some(i);
            }
        }
        None
    }

    fn names(&self) -> impl Iterator<Item = &TableName> {
        (0..self.len).map(|i| {
            self.shared
                .names
                .get(i)
                .expect("every name below a published length is written")
        })
    }

    /// Tables registered.
    pub(crate) fn len(&self) -> usize {
        self.len as usize
    }

    /// The trailer bytes listing every registered table, serialized once per
    /// snapshot.
    pub(crate) fn trailer(&self) -> &[u8] {
        self.trailer
            .get_or_init(|| self.build_trailer().into_boxed_slice())
    }

    fn build_trailer(&self) -> Vec<u8> {
        let tables: Vec<(u32, &[u8], &[u8])> = self
            .names()
            .enumerate()
            .map(|(i, (k, t))| (i as u32, &k[..], &t[..]))
            .collect();
        let trailer = encode_trailer(&tables, &self.prefixes.records);
        #[cfg(test)]
        TRAILER_BUILDS.with(|b| b.set(b.get() + 1));
        debug_assert_eq!(trailer.len(), self.trailer_len());
        trailer
    }

    /// The length of [`trailer`](Self::trailer).
    pub(crate) fn trailer_len(&self) -> usize {
        varint_len(u64::from(self.len)) + self.records_len + self.prefixes.trailer_len()
    }

    /// The trailer length once `keyspace.table` is registered.
    fn trailer_len_with(&self, keyspace: &str, table: &str) -> usize {
        varint_len(u64::from(self.len) + 1)
            + self.records_len
            + record_len(self.len, keyspace.as_bytes(), table.as_bytes())
            + self.prefixes.trailer_len()
    }

    /// The trailer length once one more id prefix is listed.
    fn trailer_len_with_prefix(&self) -> usize {
        varint_len(u64::from(self.len))
            + self.records_len
            + self.prefixes.trailer_len_with_one_more()
    }

    /// Id prefixes listed.
    pub(crate) fn prefix_count(&self) -> usize {
        self.prefixes.records.len()
    }

    /// The id-prefix records the trailer lists, in index order.
    #[cfg(test)]
    pub(crate) fn prefix_records(&self) -> &[TrailerPrefix] {
        &self.prefixes.records
    }

    /// This snapshot with one more id prefix listed. Same rules as [`with`](Self::with).
    fn with_prefix(&self, prefix: u64, base: u64) -> (Self, TrailerPrefix) {
        let (prefixes, record) = self.prefixes.with(prefix, base);
        (
            Self {
                shared: Arc::clone(&self.shared),
                index: Arc::clone(&self.index),
                by_key: Arc::clone(&self.by_key),
                len: self.len,
                records_len: self.records_len,
                prefixes: Arc::new(prefixes),
                trailer: OnceLock::new(),
            },
            record,
        )
    }

    /// The table index bound to dense key `key`, if any.
    #[inline]
    fn index_by_key(&self, key: u32) -> Option<u32> {
        match self.by_key.get(key as usize) {
            Some(&slot) if slot != 0 => Some(slot - 1),
            _ => None,
        }
    }

    /// This snapshot with `key` bound to table `index`. Same rules as
    /// [`with`](Self::with). Copies the key table: once per table per segment.
    fn with_key(&self, key: u32, index: u32) -> Self {
        assert!(
            index < self.len,
            "binding key {key} to unregistered table {index}"
        );
        let mut by_key = Vec::clone(&self.by_key);
        if by_key.len() <= key as usize {
            by_key.resize(key as usize + 1, 0);
        }
        by_key[key as usize] = index + 1;
        Self {
            shared: Arc::clone(&self.shared),
            index: Arc::clone(&self.index),
            by_key: Arc::new(by_key),
            len: self.len,
            records_len: self.records_len,
            prefixes: Arc::clone(&self.prefixes),
            trailer: OnceLock::new(),
        }
    }

    /// Registers `keyspace.table` as index `len` and returns the snapshot
    /// that includes it. Call only under the registry's insert mutex, on its
    /// current snapshot, and only once the trailer is known to fit: the name
    /// enters the shared log for good.
    fn with(&self, keyspace: &str, table: &str) -> (Self, u32) {
        let index = self.len;
        let hash = name_hash(keyspace, table);
        self.shared
            .names
            .put(index, (keyspace.as_bytes().into(), table.as_bytes().into()));
        let name_index = if (index as usize + 1) * 2 > self.index.slots.len() {
            // Double and re-insert every earlier name: O(T) once per
            // doubling, so O(1) per registration, amortized.
            #[cfg(test)]
            REGISTRY_ENTRY_COPIES.with(|c| c.set(c.get() + u64::from(index)));
            let grown = NameIndex::with_capacity(self.index.slots.len() * 2);
            for (i, (k, t)) in self.names().enumerate() {
                grown.insert(name_hash_bytes(k, t), i as u32);
            }
            grown.insert(hash, index);
            Arc::new(grown)
        } else {
            self.index.insert(hash, index);
            Arc::clone(&self.index)
        };
        let records_len =
            self.records_len + record_len(index, keyspace.as_bytes(), table.as_bytes());
        (
            Self {
                shared: Arc::clone(&self.shared),
                index: name_index,
                by_key: Arc::clone(&self.by_key),
                len: index + 1,
                records_len,
                prefixes: Arc::clone(&self.prefixes),
                trailer: OnceLock::new(),
            },
            index,
        )
    }
}

/// The tables and id prefixes one segment's entries name.
pub(crate) struct TableRegistry {
    snapshot: ArcSwap<RegistrySnapshot>,
    insert: Mutex<()>,
    trailer_limit: usize,
    max_id_prefixes: usize,
    /// Set when this segment first stores an id whole because it cannot list its prefix:
    /// later ones skip the insert mutex, and the warning fires once per segment.
    prefixes_closed: AtomicBool,
}

impl TableRegistry {
    pub(crate) fn new(trailer_limit: usize) -> Self {
        Self::with_max_id_prefixes(trailer_limit, V2Tunables::DEFAULT_MAX_ID_PREFIXES)
    }

    pub(crate) fn with_max_id_prefixes(trailer_limit: usize, max_id_prefixes: usize) -> Self {
        assert!(
            max_id_prefixes >= 1,
            "a segment must be able to list one id prefix"
        );
        Self {
            snapshot: ArcSwap::from_pointee(RegistrySnapshot::default()),
            insert: Mutex::new(()),
            trailer_limit,
            max_id_prefixes,
            prefixes_closed: AtomicBool::new(false),
        }
    }

    /// How `id` is stored in this segment, registering its prefix on first use (decision D8).
    /// `None`: stored whole, because it is not a structured id, or the segment cannot list
    /// another prefix (the cap or the trailer reserve); the latter is counted and logged.
    /// Lean: `CommitLogFrame.encIdRef`, `resolve_encode`.
    pub(crate) fn id_dict(&self, segment_id: u64, id: &[u8; 16]) -> Option<IdDict> {
        if !is_structured(id) {
            return None;
        }
        let prefix = high_half(id);
        if let Some(record) = self.snapshot.load().prefixes.get(prefix) {
            return record.id_dict(id);
        }
        if self.prefixes_closed.load(Ordering::Relaxed) {
            ID_INLINE_FALLBACK_TOTAL.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let _insert = self.insert.lock();
        let current = self.snapshot.load_full();
        if let Some(record) = current.prefixes.get(prefix) {
            return record.id_dict(id);
        }
        if current.prefix_count() >= self.max_id_prefixes
            || current.trailer_len_with_prefix() > self.trailer_limit
        {
            self.close_prefixes(segment_id, current.prefix_count());
            return None;
        }
        let (next, record) = current.with_prefix(prefix, low_half(id));
        debug_assert!(next.trailer_len() <= self.trailer_limit);
        self.snapshot.store(Arc::new(next));
        record.id_dict(id)
    }

    /// Stops listing prefixes in this segment: the edge of the fallback, logged once.
    fn close_prefixes(&self, segment_id: u64, listed: usize) {
        ID_INLINE_FALLBACK_TOTAL.fetch_add(1, Ordering::Relaxed);
        if !self.prefixes_closed.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                segment_id,
                listed,
                max = self.max_id_prefixes,
                trailer_limit = self.trailer_limit,
                env = V2Tunables::MAX_ID_PREFIXES_ENV,
                "commitlog v2: segment cannot list another mutation-id prefix; ids with new \
                 prefixes are stored whole (16 bytes) until the segment rotates"
            );
        }
    }

    /// [`index_of`](Self::index_of) and [`id_dict`](Self::id_dict) from one
    /// snapshot load, when both are already registered: the steady state of
    /// every append (t_30f20075). `None`: something needs registering; call
    /// the two.
    pub(crate) fn placed(
        &self,
        keyspace: &str,
        table: &str,
        id: &[u8; 16],
    ) -> Option<(u32, Option<IdDict>)> {
        let snapshot = self.snapshot.load();
        let index = snapshot.find(keyspace, table)?;
        if !is_structured(id) {
            return Some((index, None));
        }
        let record = snapshot.prefixes.get(high_half(id))?;
        Some((index, record.id_dict(id)))
    }

    /// [`placed`](Self::placed) for a table named by the log's dense
    /// [`TableKey`](super::TableKey): an array index instead of hashing and
    /// comparing the name. `None` also when the key is not yet bound in this
    /// segment; the caller's slow path binds it ([`bind_key`](Self::bind_key)).
    pub(crate) fn placed_by_key(&self, key: u32, id: &[u8; 16]) -> Option<(u32, Option<IdDict>)> {
        let snapshot = self.snapshot.load();
        let index = snapshot.index_by_key(key)?;
        if !is_structured(id) {
            return Some((index, None));
        }
        let record = snapshot.prefixes.get(high_half(id))?;
        Some((index, record.id_dict(id)))
    }

    /// Binds dense key `key` to the registered table `index`, which the
    /// caller found by name. A key is bound to one table for good: a second
    /// binding to another table means two tables share a key, which would
    /// write entries under the wrong table, so it panics.
    pub(crate) fn bind_key(&self, key: u32, index: u32) {
        let _insert = self.insert.lock();
        let current = self.snapshot.load_full();
        match current.index_by_key(key) {
            Some(bound) if bound == index => {}
            Some(bound) => panic!(
                "commit log v2: table key {key} is bound to table {bound}, not {index}; \
                 a TableKey was used with a table or log it does not belong to"
            ),
            None => self.snapshot.store(Arc::new(current.with_key(key, index))),
        }
    }

    /// The index of `keyspace.table`, registering it on first use.
    pub(crate) fn index_of(&self, segment_id: u64, keyspace: &str, table: &str) -> Lookup {
        if let Some(i) = self.snapshot.load().find(keyspace, table) {
            return Lookup::Index(i);
        }
        let _insert = self.insert.lock();
        let current = self.snapshot.load_full();
        if let Some(i) = current.find(keyspace, table) {
            return Lookup::Index(i);
        }
        // Sized before `with`: a registration that does not fit must not
        // enter the shared name log.
        if current.trailer_len_with(keyspace, table) > self.trailer_limit {
            REGISTRY_FULL_TOTAL.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                segment_id,
                tables = current.len(),
                limit = self.trailer_limit,
                env = V2Tunables::TRAILER_RESERVE_ENV,
                "commitlog v2: segment cannot list another table in its trailer; rotating"
            );
            return Lookup::Full;
        }
        let (next, index) = current.with(keyspace, table);
        debug_assert!(next.trailer_len() <= self.trailer_limit);
        self.snapshot.store(Arc::new(next));
        Lookup::Index(index)
    }

    /// Freezes registration while a section's trailer is sized and reserved,
    /// and returns the tables to list.
    pub(crate) fn freeze(&self) -> (MutexGuard<'_, ()>, Arc<RegistrySnapshot>) {
        let guard = self.insert.lock();
        (guard, self.snapshot.load_full())
    }

    /// Whether a lone table of this name could ever be listed.
    pub(crate) fn fits_alone(&self, keyspace: &str, table: &str) -> bool {
        RegistrySnapshot::default().trailer_len_with(keyspace, table) <= self.trailer_limit
    }
}

/// Section bookkeeping; changed only under the segment's `marker_link`.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct SectionCursor {
    /// Ordinal of the open section.
    pub ordinal: u32,
    /// First slot of the open section.
    pub first_slot: u32,
}

/// Everything a v2 segment adds to a legacy one.
pub(crate) struct V2State {
    /// Timestamp base of every section, µs since the epoch at creation.
    pub base_ts: i64,
    pub registry: TableRegistry,
    /// Dropped by `release_buffer` with the buffer.
    pub slots: ArcSwapOption<SlotTable>,
    pub slot_count: usize,
    pub cursor: Mutex<SectionCursor>,
    pub trailer_reserve: usize,
    /// [`V2Tunables::slot_wait`] in ms; a test may shorten it.
    pub slot_wait_ms: AtomicU64,
    /// [`V2Tunables::max_section`]; a test may shrink it.
    pub max_section: AtomicU64,
    /// Set when a section of this segment could not be sealed: every later
    /// close returns it, so no section after the hole is ever framed.
    pub failed: OnceLock<String>,
    /// The commit log's fence; a segment built alone has its own.
    pub fence: Arc<SectionFence>,
}

impl V2State {
    pub(crate) fn new(capacity: usize, tunables: V2Tunables) -> Self {
        let slot_count = tunables.slots_for(capacity);
        Self {
            base_ts: now_micros(),
            registry: TableRegistry::with_max_id_prefixes(
                tunables.trailer_reserve,
                tunables.max_id_prefixes,
            ),
            slots: ArcSwapOption::from_pointee(SlotTable::new(slot_count)),
            slot_count,
            cursor: Mutex::new(SectionCursor::default()),
            trailer_reserve: tunables.trailer_reserve,
            slot_wait_ms: AtomicU64::new(tunables.slot_wait.as_millis() as u64),
            max_section: AtomicU64::new(tunables.max_section as u64),
            failed: OnceLock::new(),
            fence: Arc::new(SectionFence::default()),
        }
    }

    pub(crate) fn slot_wait(&self) -> Duration {
        Duration::from_millis(self.slot_wait_ms.load(Ordering::Relaxed))
    }

    pub(crate) fn max_section(&self) -> u64 {
        self.max_section.load(Ordering::Relaxed)
    }
}

fn now_micros() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        // A clock before 1970 still gives a valid base: deltas wrap.
        Err(e) => -i64::try_from(e.duration().as_micros()).unwrap_or(i64::MAX),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_allocation_word_round_trips_slot_and_offset() {
        for (slot, offset) in [(0, 0), (1, 17), (CLOSED_SLOTS, OFFSET_MASK), (7, 1 << 31)] {
            assert_eq!(unpack(pack(slot, offset)), (slot, offset));
        }
    }

    #[test]
    fn the_registry_indexes_tables_in_order_and_its_trailer_lists_them() {
        let reg = TableRegistry::new(1024);
        assert_eq!(reg.index_of(1, "ks", "a"), Lookup::Index(0));
        assert_eq!(reg.index_of(1, "ks", "b"), Lookup::Index(1));
        assert_eq!(reg.index_of(1, "ks", "a"), Lookup::Index(0));
        let (_g, snap) = reg.freeze();
        let trailer = snap.trailer();
        assert_eq!(trailer.len(), snap.trailer_len());
        assert_eq!(
            trailer,
            encode_trailer(&[(0, b"ks", b"a"), (1, b"ks", b"b")], &[])
        );
    }

    /// t_e65eec83: registering T tables copies O(T) registry entries in all
    /// (amortized O(1) each), not the whole snapshot per registration.
    #[test]
    fn registering_tables_copies_amortized_constant_entries_each() {
        for t in [64u32, 1024, 4096] {
            let reg = TableRegistry::new(usize::MAX);
            let before = registry_entry_copies();
            for i in 0..t {
                assert_eq!(reg.index_of(1, "ks", &format!("t{i}")), Lookup::Index(i));
            }
            let copies = registry_entry_copies() - before;
            let bound = 8 * u64::from(t);
            assert!(
                copies <= bound,
                "registering {t} tables copied {copies} registry entries; amortized O(1) \
                 copies at most {bound}"
            );
        }
    }

    /// Threads registering overlapping names, through index doublings, agree
    /// on one index per name, and the indices are 0..n with no gap.
    #[test]
    fn concurrent_registrations_agree_on_one_index_per_name() {
        let reg = Arc::new(TableRegistry::new(usize::MAX));
        let threads: Vec<_> = (0..8u32)
            .map(|th| {
                let reg = Arc::clone(&reg);
                std::thread::spawn(move || {
                    (0..2000u32)
                        .map(|i| {
                            let n = (i * 7 + th * 13) % 3000;
                            let Lookup::Index(got) = reg.index_of(1, "ks", &format!("t{n}")) else {
                                panic!("an unbounded registry refused t{n}");
                            };
                            (n, got)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut seen = std::collections::HashMap::new();
        for t in threads {
            for (n, got) in t.join().unwrap() {
                assert_eq!(*seen.entry(n).or_insert(got), got, "t{n} got two indices");
            }
        }
        let (_g, snap) = reg.freeze();
        let mut indices: Vec<u32> = seen.values().copied().collect();
        indices.sort_unstable();
        assert_eq!(indices, (0..snap.len() as u32).collect::<Vec<_>>());
        for (n, i) in &seen {
            assert_eq!(snap.find("ks", &format!("t{n}")), Some(*i));
        }
    }

    /// Every snapshot sees exactly the tables registered before it, at the
    /// indices they got, and finds none registered after it.
    #[test]
    fn an_older_snapshot_keeps_its_view_while_registration_continues() {
        let reg = TableRegistry::new(usize::MAX);
        for i in 0..100u32 {
            assert_eq!(reg.index_of(1, "ks", &format!("t{i}")), Lookup::Index(i));
        }
        let (guard, old) = reg.freeze();
        drop(guard);
        for i in 100..5000u32 {
            assert_eq!(reg.index_of(1, "ks", &format!("t{i}")), Lookup::Index(i));
        }
        assert_eq!(old.len(), 100);
        assert_eq!(old.find("ks", "t42"), Some(42));
        assert_eq!(old.find("ks", "t4000"), None);
        let tables: Vec<(u32, Vec<u8>)> = (0..100u32)
            .map(|i| (i, format!("t{i}").into_bytes()))
            .collect();
        let listed: Vec<(u32, &[u8], &[u8])> = tables
            .iter()
            .map(|(i, n)| (*i, &b"ks"[..], &n[..]))
            .collect();
        assert_eq!(old.trailer(), encode_trailer(&listed, &[]));
        let (_guard, new) = reg.freeze();
        assert_eq!(new.len(), 5000);
        assert_eq!(new.find("ks", "t4999"), Some(4999));
        assert_eq!(reg.index_of(1, "ks", "t17"), Lookup::Index(17));
    }

    #[test]
    fn a_full_registry_says_so_and_registers_nothing() {
        let reg = TableRegistry::new(12);
        assert_eq!(reg.index_of(1, "ks", "table"), Lookup::Index(0));
        assert_eq!(reg.index_of(1, "ks", "other"), Lookup::Full);
        assert_eq!(reg.freeze().1.len(), 1);
        assert!(!reg.fits_alone("keyspace", "a_table_name_too_long"));
    }

    #[test]
    fn an_empty_slot_reads_as_unfinished() {
        let slots = SlotTable::new(4);
        assert_eq!(slots.entry(2), None);
        let e = EntryCrc { crc: 9, len: 5 };
        slots.publish(2, e);
        assert_eq!(slots.entry(2), Some(e));
        let waited = slots.wait_filled(2..3, Duration::from_secs(5)).unwrap();
        assert!(waited < Duration::from_secs(1));
    }

    #[test]
    fn an_unfilled_slot_fails_the_wait_at_its_deadline_and_names_the_slot() {
        let slots = SlotTable::new(4);
        slots.publish(0, EntryCrc { crc: 1, len: 3 });
        let f = slots
            .wait_filled(0..3, Duration::from_millis(20))
            .unwrap_err();
        assert!(!f.poisoned);
        assert_eq!((f.slots.clone(), f.count), (vec![1, 2], 2));
        assert!(f.waited >= Duration::from_millis(20));
    }

    #[test]
    fn a_poisoned_slot_fails_the_wait_at_once_and_reads_as_no_entry() {
        let slots = SlotTable::new(2);
        slots.poison(1);
        slots.publish(0, EntryCrc { crc: 1, len: 3 });
        let f = slots
            .wait_filled(0..2, Duration::from_secs(60))
            .unwrap_err();
        assert!(f.poisoned);
        assert_eq!(f.slots, vec![1]);
        assert!(f.waited < Duration::from_secs(5));
        assert_eq!(slots.entry(1), None);
    }

    #[test]
    fn a_tripped_fence_refuses_with_the_first_reason() {
        let fence = SectionFence::default();
        assert!(fence.check().is_ok());
        fence.trip("first");
        fence.trip("second");
        let err = fence.check().unwrap_err().to_string();
        assert!(err.contains("first") && !err.contains("second"), "{err}");
    }

    #[test]
    #[serial_test::serial(env)]
    fn v2_tunables_default_and_refuse_garbage() {
        unsafe { std::env::remove_var(V2Tunables::SLOT_BYTES_ENV) };
        unsafe { std::env::remove_var(V2Tunables::TRAILER_RESERVE_ENV) };
        unsafe { std::env::remove_var(V2Tunables::SLOT_WAIT_ENV) };
        let t = V2Tunables::try_from_env().unwrap();
        assert_eq!((t.slot_bytes, t.trailer_reserve), (32, 64 * 1024));
        assert_eq!(t.slot_wait, Duration::from_secs(10));
        unsafe { std::env::set_var(V2Tunables::SLOT_BYTES_ENV, "lots") };
        let err = V2Tunables::try_from_env().unwrap_err();
        assert!(err.contains(V2Tunables::SLOT_BYTES_ENV), "{err}");
        unsafe { std::env::remove_var(V2Tunables::SLOT_BYTES_ENV) };
        for bad in ["soon", "0", "600001"] {
            unsafe { std::env::set_var(V2Tunables::SLOT_WAIT_ENV, bad) };
            let err = V2Tunables::try_from_env().unwrap_err();
            assert!(err.contains(V2Tunables::SLOT_WAIT_ENV), "{bad}: {err}");
        }
        unsafe { std::env::set_var(V2Tunables::SLOT_WAIT_ENV, "250") };
        assert_eq!(
            V2Tunables::try_from_env().unwrap().slot_wait,
            Duration::from_millis(250)
        );
        unsafe { std::env::remove_var(V2Tunables::SLOT_WAIT_ENV) };
        assert_eq!(V2Tunables::try_from_env().unwrap().max_section, 64 << 20);
        // Below the trailer reserve plus room for entries: refused.
        unsafe { std::env::set_var(V2Tunables::MAX_SECTION_ENV, "65536") };
        let err = V2Tunables::try_from_env().unwrap_err();
        assert!(err.contains(V2Tunables::MAX_SECTION_ENV), "{err}");
        unsafe { std::env::set_var(V2Tunables::MAX_SECTION_ENV, "big") };
        assert!(V2Tunables::try_from_env().is_err());
        unsafe { std::env::remove_var(V2Tunables::MAX_SECTION_ENV) };
    }

    /// Decision D8: the id-prefix cap defaults to 64, takes 1..=1024, and a malformed or
    /// out-of-range value fails loud.
    #[test]
    #[serial_test::serial(env)]
    fn the_id_prefix_cap_defaults_to_64_and_refuses_garbage() {
        unsafe { std::env::remove_var(V2Tunables::MAX_ID_PREFIXES_ENV) };
        assert_eq!(V2Tunables::try_from_env().unwrap().max_id_prefixes, 64);
        for bad in ["many", "0", "1025", "-1"] {
            unsafe { std::env::set_var(V2Tunables::MAX_ID_PREFIXES_ENV, bad) };
            let err = V2Tunables::try_from_env().unwrap_err();
            assert!(
                err.contains(V2Tunables::MAX_ID_PREFIXES_ENV),
                "{bad}: {err}"
            );
        }
        for good in [1usize, 1024] {
            unsafe { std::env::set_var(V2Tunables::MAX_ID_PREFIXES_ENV, good.to_string()) };
            assert_eq!(V2Tunables::try_from_env().unwrap().max_id_prefixes, good);
        }
        unsafe { std::env::remove_var(V2Tunables::MAX_ID_PREFIXES_ENV) };
    }

    fn id(prefix: u64, counter: u64) -> [u8; 16] {
        ferrosa_common::mutation_id::compose(prefix, counter)
    }

    /// FMEA CF-17: past the cap a new prefix is stored whole, counted, and the prefixes
    /// already listed keep their dictionary form.
    #[test]
    fn past_the_prefix_cap_ids_are_stored_whole_and_listed_ones_stay_dictionary() {
        let reg = TableRegistry::with_max_id_prefixes(usize::MAX, 2);
        let a = reg.id_dict(1, &id(1, 100)).expect("first prefix listed");
        let b = reg.id_dict(1, &id(2, 7)).expect("second prefix listed");
        assert_eq!((a.index, a.delta, b.index, b.delta), (0, 0, 1, 0));
        let before = id_inline_fallback_total();
        assert_eq!(
            reg.id_dict(1, &id(3, 0)),
            None,
            "a third prefix is past the cap"
        );
        assert_eq!(reg.id_dict(1, &id(4, 0)), None);
        assert!(
            id_inline_fallback_total() >= before + 2,
            "each fallback is counted"
        );
        assert_eq!(
            reg.id_dict(1, &id(1, 99)),
            Some(IdDict {
                index: 0,
                delta: -1
            }),
            "a listed prefix still resolves, below its base too"
        );
        assert_eq!(reg.freeze().1.prefix_count(), 2);
        // A foreign id is never a dictionary id and never counted as a fallback.
        assert_eq!(reg.id_dict(1, &uuid::Uuid::new_v4().into_bytes()), None);
    }

    /// A prefix that would not fit the trailer reserve is stored whole: the trailer the
    /// registry sizes never exceeds its limit.
    #[test]
    fn a_prefix_that_does_not_fit_the_trailer_is_stored_whole() {
        let one = RegistrySnapshot::default().trailer_len_with_prefix();
        let reg = TableRegistry::with_max_id_prefixes(one, 64);
        assert!(reg.id_dict(1, &id(1, 0)).is_some());
        assert_eq!(reg.id_dict(1, &id(2, 0)), None);
        let snap = reg.freeze().1;
        assert!(snap.trailer_len() <= one);
        assert_eq!(snap.trailer().len(), snap.trailer_len());
    }

    /// Prefixes and tables share one snapshot: registering either keeps the other, and the
    /// trailer lists both in the order they were registered.
    #[test]
    fn the_trailer_lists_tables_then_prefixes_from_one_snapshot() {
        let reg = TableRegistry::new(usize::MAX);
        assert_eq!(reg.index_of(1, "ks", "a"), Lookup::Index(0));
        let d = reg.id_dict(1, &id(5, 10)).unwrap();
        assert_eq!(reg.index_of(1, "ks", "b"), Lookup::Index(1));
        let snap = reg.freeze().1;
        let expected = encode_trailer(
            &[(0, b"ks", b"a"), (1, b"ks", b"b")],
            &[TrailerPrefix {
                index: d.index,
                prefix: ferrosa_common::mutation_id::high_half(&id(5, 10)),
                base: ferrosa_common::mutation_id::low_half(&id(5, 10)),
            }],
        );
        assert_eq!(snap.trailer(), &expected[..]);
        assert_eq!(snap.trailer_len(), expected.len());
    }
}

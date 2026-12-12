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

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use parking_lot::{Mutex, MutexGuard};

use super::v2_codec::{encode_trailer, varint_len, EntryCrc};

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
}

impl V2Tunables {
    pub(crate) const SLOT_BYTES_ENV: &'static str = "FERROSA_COMMITLOG_V2_SLOT_BYTES";
    pub(crate) const TRAILER_RESERVE_ENV: &'static str =
        "FERROSA_COMMITLOG_V2_TRAILER_RESERVE_BYTES";
    const DEFAULT_SLOT_BYTES: usize = 32;
    const DEFAULT_TRAILER_RESERVE: usize = 64 * 1024;

    /// Reads both variables; a malformed or out-of-range value is an error.
    pub(crate) fn try_from_env() -> Result<Self, String> {
        Ok(Self {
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
        self.slots[slot as usize].store(entry.to_slot(), Ordering::Release);
    }

    /// Waits until every slot in `range` is filled, and returns how long it
    /// waited. A writer fills its slot without taking any lock the caller
    /// holds, so the wait ends once each writer finishes encoding.
    pub(crate) fn wait_filled(&self, range: Range<u32>) -> Duration {
        let started = Instant::now();
        for slot in range {
            let mut spins = 0u32;
            while self.slots[slot as usize].load(Ordering::Acquire) == 0 {
                spins = spins.saturating_add(1);
                if spins > 1000 {
                    std::thread::yield_now();
                } else {
                    std::hint::spin_loop();
                }
            }
        }
        started.elapsed()
    }

    /// The published entries of `range`, in offset order. Call after
    /// [`wait_filled`](Self::wait_filled); an empty slot is `None`.
    pub(crate) fn entry(&self, slot: u32) -> Option<EntryCrc> {
        EntryCrc::from_slot(self.slots[slot as usize].load(Ordering::Acquire))
    }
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

/// An immutable view of the tables a segment has registered.
#[derive(Default)]
pub(crate) struct RegistrySnapshot {
    names: Vec<TableName>,
    by_hash: HashMap<u64, Vec<u32>>,
    /// Bytes of the per-table records (the count varint is not included).
    records_len: usize,
}

fn name_hash(keyspace: &str, table: &str) -> u64 {
    let mut h = DefaultHasher::new();
    keyspace.hash(&mut h);
    table.hash(&mut h);
    h.finish()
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
        self.by_hash
            .get(&name_hash(keyspace, table))?
            .iter()
            .copied()
            .find(|i| {
                let (k, t) = &self.names[*i as usize];
                **k == *keyspace.as_bytes() && **t == *table.as_bytes()
            })
    }

    /// Tables registered.
    pub(crate) fn len(&self) -> usize {
        self.names.len()
    }

    /// The trailer bytes listing every registered table.
    pub(crate) fn trailer(&self) -> Vec<u8> {
        let tables: Vec<(u32, &[u8], &[u8])> = self
            .names
            .iter()
            .enumerate()
            .map(|(i, (k, t))| (i as u32, &k[..], &t[..]))
            .collect();
        let trailer = encode_trailer(&tables);
        debug_assert_eq!(trailer.len(), self.trailer_len());
        trailer
    }

    /// The length of [`trailer`](Self::trailer).
    pub(crate) fn trailer_len(&self) -> usize {
        varint_len(self.names.len() as u64) + self.records_len
    }

    fn with(&self, keyspace: &str, table: &str) -> (Self, u32) {
        let index = self.names.len() as u32;
        let mut names = self.names.clone();
        names.push((keyspace.as_bytes().into(), table.as_bytes().into()));
        let mut by_hash = self.by_hash.clone();
        by_hash
            .entry(name_hash(keyspace, table))
            .or_default()
            .push(index);
        let records_len =
            self.records_len + record_len(index, keyspace.as_bytes(), table.as_bytes());
        (
            Self {
                names,
                by_hash,
                records_len,
            },
            index,
        )
    }
}

/// The tables one segment's entries name.
pub(crate) struct TableRegistry {
    snapshot: ArcSwap<RegistrySnapshot>,
    insert: Mutex<()>,
    trailer_limit: usize,
}

impl TableRegistry {
    pub(crate) fn new(trailer_limit: usize) -> Self {
        Self {
            snapshot: ArcSwap::from_pointee(RegistrySnapshot::default()),
            insert: Mutex::new(()),
            trailer_limit,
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
        let (next, index) = current.with(keyspace, table);
        if next.trailer_len() > self.trailer_limit {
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
        RegistrySnapshot::default()
            .with(keyspace, table)
            .0
            .trailer_len()
            <= self.trailer_limit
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
}

impl V2State {
    pub(crate) fn new(capacity: usize, tunables: V2Tunables) -> Self {
        let slot_count = tunables.slots_for(capacity);
        Self {
            base_ts: now_micros(),
            registry: TableRegistry::new(tunables.trailer_reserve),
            slots: ArcSwapOption::from_pointee(SlotTable::new(slot_count)),
            slot_count,
            cursor: Mutex::new(SectionCursor::default()),
            trailer_reserve: tunables.trailer_reserve,
        }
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
            encode_trailer(&[(0, b"ks", b"a"), (1, b"ks", b"b")])
        );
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
        assert!(slots.wait_filled(2..3) < Duration::from_secs(1));
    }

    #[test]
    #[serial_test::serial(env)]
    fn v2_tunables_default_and_refuse_garbage() {
        unsafe { std::env::remove_var(V2Tunables::SLOT_BYTES_ENV) };
        unsafe { std::env::remove_var(V2Tunables::TRAILER_RESERVE_ENV) };
        let t = V2Tunables::try_from_env().unwrap();
        assert_eq!((t.slot_bytes, t.trailer_reserve), (32, 64 * 1024));
        unsafe { std::env::set_var(V2Tunables::SLOT_BYTES_ENV, "lots") };
        let err = V2Tunables::try_from_env().unwrap_err();
        assert!(err.contains(V2Tunables::SLOT_BYTES_ENV), "{err}");
        unsafe { std::env::remove_var(V2Tunables::SLOT_BYTES_ENV) };
    }
}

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
    /// How long a flusher waits for the writers of its section to publish
    /// their slots. Past it the section fails, nothing in it is acknowledged
    /// and the commit log refuses every later write (fail-stop).
    pub slot_wait: Duration,
    /// The largest section, whole frame included. The writer closes a
    /// section before it would grow past this, and the reader buffers at
    /// most one section of this size, whatever the segment size.
    pub max_section: usize,
}

impl V2Tunables {
    pub(crate) const SLOT_BYTES_ENV: &'static str = "FERROSA_COMMITLOG_V2_SLOT_BYTES";
    pub(crate) const TRAILER_RESERVE_ENV: &'static str =
        "FERROSA_COMMITLOG_V2_TRAILER_RESERVE_BYTES";
    pub(crate) const SLOT_WAIT_ENV: &'static str = "FERROSA_COMMITLOG_V2_SLOT_WAIT_MS";
    pub(crate) const MAX_SECTION_ENV: &'static str = "FERROSA_COMMITLOG_V2_MAX_SECTION_BYTES";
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

/// Sections that could not be sealed: a slot stayed empty past the deadline or
/// its writer died. Each one fences the commit log.
static SECTION_SEAL_FAILURES_TOTAL: AtomicU64 = AtomicU64::new(0);

pub(crate) fn section_seal_failures_total() -> u64 {
    SECTION_SEAL_FAILURES_TOTAL.load(Ordering::Relaxed)
}

/// The value a dying writer stores in its slot. No real entry has a length
/// of `u32::MAX` (a segment holds less than 4 GiB of entries).
const POISONED_SLOT: u64 = u64::MAX;

/// Slot indices kept in a [`SlotWaitFailure`] for the log line.
const LISTED_SLOTS: usize = 32;

/// Why a section's slots could not all be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SlotWaitFailure {
    /// A writer died between its allocation and its publish.
    pub poisoned: bool,
    /// Up to [`LISTED_SLOTS`] of the slots that are empty or poisoned.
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
            slots: range.clone().filter(bad).take(LISTED_SLOTS).collect(),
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

/// An immutable view of the tables a segment has registered.
#[derive(Default)]
pub(crate) struct RegistrySnapshot {
    names: Vec<TableName>,
    by_hash: HashMap<u64, Vec<u32>>,
    /// Bytes of the per-table records (the count varint is not included).
    records_len: usize,
    /// The serialized trailer, built by the first close that needs it. The
    /// snapshot never changes, so neither do these bytes; a registration
    /// makes a new snapshot with an empty cache.
    trailer: OnceLock<Box<[u8]>>,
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

    /// The trailer bytes listing every registered table, serialized once per
    /// snapshot.
    pub(crate) fn trailer(&self) -> &[u8] {
        self.trailer
            .get_or_init(|| self.build_trailer().into_boxed_slice())
    }

    fn build_trailer(&self) -> Vec<u8> {
        let tables: Vec<(u32, &[u8], &[u8])> = self
            .names
            .iter()
            .enumerate()
            .map(|(i, (k, t))| (i as u32, &k[..], &t[..]))
            .collect();
        let trailer = encode_trailer(&tables);
        #[cfg(test)]
        TRAILER_BUILDS.with(|b| b.set(b.get() + 1));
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
                trailer: OnceLock::new(),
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
            registry: TableRegistry::new(tunables.trailer_reserve),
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
}

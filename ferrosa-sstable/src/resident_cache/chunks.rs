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

//! Immutable native chunks with reader-local radix addressing.
//! Hits take no policy lock and allocate no memory. Cold admission and sampled
//! eviction serialize metadata, never database I/O; retained leases stay charged.
use super::arena::{ArenaPool, ReadBuffer, WriteBuffer};
use super::directory::Directory;
use super::flight::{FlightError, FlightTable, Join, Lead, MergeLimits, Waited};
use super::Reservation;
use ferrosa_common::{Error, Result};
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

mod compaction;

type Key = (u64, usize);

// Bound cold-path eviction work, without limiting any query's results.
const CACHE_EVICTION_SAMPLE_SIZE: usize = 64;
#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    compaction_hits: AtomicU64,
    compaction_misses: AtomicU64,
    compaction_hit_bytes: AtomicU64,
    loads: AtomicU64,
    loaded_bytes: AtomicU64,
    /// Loads whose bytes were discarded because another load of the same
    /// chunk published first: device reads that bought nothing.
    duplicate_loads: AtomicU64,
    duplicate_loaded_bytes: AtomicU64,
    /// Bytes of published chunks that at least one read consumed.
    used_loaded_bytes: AtomicU64,
    /// Bytes of chunks removed from the cache without ever being read.
    unused_dropped_bytes: AtomicU64,
    /// Time spent inside loaders (device read plus decode), summed.
    load_nanos: AtomicU64,
    /// Device reads issued by loads (one per merged run).
    device_reads: AtomicU64,
    /// Misses served by another caller's load instead of a device read.
    coalesced_waits: AtomicU64,
    /// Device reads that covered more than one chunk, and the chunks they
    /// published beyond the first.
    merged_reads: AtomicU64,
    merged_chunks: AtomicU64,
    /// Chunks loaded ahead of any read (read-ahead).
    read_ahead_chunks: AtomicU64,
    /// Callers sent to an uncached read because a load's waiters were full.
    waiter_overflows: AtomicU64,
    evictions: AtomicU64,
    refusals: AtomicU64,
    /// Chunks admitted by a writer as it wrote them (write-through).
    written_chunks: AtomicU64,
    written_bytes: AtomicU64,
}

#[derive(Debug, Clone)]
pub(crate) struct CacheStats {
    pub capacity_bytes: u64,
    pub mapped_bytes: u64,
    pub used_bytes: u64,
    pub metadata_bytes: u64,
    pub cached_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub compaction_hits: u64,
    pub compaction_misses: u64,
    pub compaction_hit_bytes: u64,
    pub loads: u64,
    pub loaded_bytes: u64,
    pub duplicate_loads: u64,
    pub duplicate_loaded_bytes: u64,
    pub used_loaded_bytes: u64,
    pub unused_dropped_bytes: u64,
    pub load_nanos_total: u64,
    pub device_reads: u64,
    pub coalesced_waits: u64,
    pub merged_reads: u64,
    pub merged_chunks: u64,
    pub read_ahead_chunks: u64,
    pub waiter_overflows: u64,
    pub evictions: u64,
    pub admission_refusals: u64,
    pub written_chunks: u64,
    pub written_bytes: u64,
}
/// Top bit of `Entry::recent`: speculative bytes no read has consumed yet.
/// Kept in `recent` so `Entry` stays its old size (a wider entry changed the
/// admission charge and the cache's allocation pattern measurably).
const UNREAD: u64 = 1 << 63;

struct Entry {
    bytes: arc_swap::ArcSwapOption<ReadBuffer>,
    /// Clock of the last access, with [`UNREAD`] set on a speculative entry
    /// until its first read.
    recent: AtomicU64,
    directory: Weak<Directory<Entry>>,
    _charge: Reservation,
}
#[derive(Default)]
struct Policy {
    entries: BTreeMap<Key, Arc<Entry>>,
    cursor: Key,
}
pub(crate) struct ResidentCache {
    pool: Arc<ArenaPool>,
    capacity: u64,
    counters: Counters,
    cached: AtomicU64,
    clock: AtomicU64,
    policy: Mutex<Policy>,
}
struct Owner {
    id: u64,
    cache: Weak<ResidentCache>,
    directory: Arc<Directory<Entry>>,
    /// Loads of this reader's chunks in flight: single-flight and merging.
    flights: FlightTable<Option<ReadBuffer>>,
    /// Chunks of this reader that were admitted by reading its file.
    file_loads: AtomicU64,
}

/// One SSTable data file as the coalescing loader sees it.
///
/// A chunk's *extent* is where its stored bytes sit in the file; its
/// *decoded* form is what the cache keeps (decompressed, or verified).
/// Extents of consecutive chunks are contiguous in the file, so one read of
/// `extent(first).0 .. extent(last).end` covers every chunk between.
pub(crate) trait ChunkSource {
    /// Chunks in the file.
    fn chunk_count(&self) -> usize;
    /// Bytes of `chunk` once decoded: the cache lease's length.
    fn decoded_len(&self, chunk: usize) -> usize;
    /// `(offset, length)` of `chunk`'s stored bytes.
    fn extent(&self, chunk: usize) -> Result<(u64, usize)>;
    /// One device read of `buf.len()` bytes at `offset`.
    fn read_span(&self, offset: u64, buf: &mut [u8]) -> Result<()>;
    /// Decode `chunk`'s stored bytes `raw` into `out`; returns bytes written.
    fn decode(&self, chunk: usize, raw: &[u8], out: &mut [u8]) -> Result<usize>;
    /// Read and decode one chunk into `out` by the source's own fastest path.
    fn load_one(&self, chunk: usize, out: &mut [u8]) -> Result<usize>;
}

/// How misses on one reader are coalesced; see `super::CoalesceConfig`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Coalesce {
    /// How long a leading miss waits for adjacent misses to join its read.
    pub window: std::time::Duration,
    /// Largest merged read, in bytes of stored data, gaps included.
    pub max_span_bytes: usize,
    /// Largest run of unrequested bytes a merged read may cover.
    pub max_gap_bytes: usize,
    /// Chunks after a missed one loaded with it (0: none).
    pub read_ahead_chunks: usize,
}

impl Coalesce {
    /// Single-flight only: no window, no merging, no read-ahead.
    #[cfg(test)]
    pub const SINGLE_FLIGHT: Self = Self {
        window: std::time::Duration::ZERO,
        max_span_bytes: 0,
        max_gap_bytes: 0,
        read_ahead_chunks: 0,
    };

    #[cfg(test)]
    pub(crate) fn limits_for_test(&self, chunk_len: usize) -> MergeLimits {
        self.limits(chunk_len)
    }

    fn limits(&self, chunk_len: usize) -> MergeLimits {
        let chunk_len = chunk_len.max(1);
        MergeLimits {
            max_span_chunks: (self.max_span_bytes / chunk_len).max(1),
            max_gap_chunks: self.max_gap_bytes / chunk_len,
        }
    }
}
pub(crate) struct CacheHandle {
    owner: Arc<Owner>,
    cache: Arc<ResidentCache>,
    id: u64,
}
static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);

impl ResidentCache {
    pub(crate) fn new(bytes: u64) -> std::io::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            pool: ArenaPool::new(bytes)?,
            capacity: bytes,
            counters: Counters::default(),
            cached: AtomicU64::new(0),
            clock: AtomicU64::new(0),
            policy: Mutex::new(Policy::default()),
        }))
    }
    pub(crate) fn handle(self: &Arc<Self>) -> CacheHandle {
        self.handle_with_waiters(super::coalesce_config().max_waiters)
    }
    /// A reader whose chunk loads admit at most `max_waiters` followers.
    pub(crate) fn handle_with_waiters(self: &Arc<Self>, max_waiters: usize) -> CacheHandle {
        let id = NEXT_OWNER
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("immutable reader identity exhausted");
        CacheHandle {
            owner: Arc::new(Owner {
                id,
                cache: Arc::downgrade(self),
                directory: Arc::new(Directory::new(Arc::clone(&self.pool.budget))),
                flights: FlightTable::new(max_waiters),
                file_loads: AtomicU64::new(0),
            }),
            cache: Arc::clone(self),
            id,
        }
    }
    pub(crate) fn stats(&self) -> CacheStats {
        let c = &self.counters;
        let mapped_bytes = self.pool.mapped_bytes();
        let used_bytes = self.pool.budget.used.load(Ordering::Acquire);
        CacheStats {
            capacity_bytes: self.capacity,
            mapped_bytes,
            used_bytes,
            metadata_bytes: used_bytes.saturating_sub(mapped_bytes),
            cached_bytes: self.cached.load(Ordering::Relaxed),
            hits: c.hits.load(Ordering::Relaxed),
            compaction_hits: c.compaction_hits.load(Ordering::Relaxed),
            compaction_misses: c.compaction_misses.load(Ordering::Relaxed),
            compaction_hit_bytes: c.compaction_hit_bytes.load(Ordering::Relaxed),
            misses: c.misses.load(Ordering::Relaxed),
            loads: c.loads.load(Ordering::Relaxed),
            loaded_bytes: c.loaded_bytes.load(Ordering::Relaxed),
            duplicate_loads: c.duplicate_loads.load(Ordering::Relaxed),
            duplicate_loaded_bytes: c.duplicate_loaded_bytes.load(Ordering::Relaxed),
            used_loaded_bytes: c.used_loaded_bytes.load(Ordering::Relaxed),
            unused_dropped_bytes: c.unused_dropped_bytes.load(Ordering::Relaxed),
            load_nanos_total: c.load_nanos.load(Ordering::Relaxed),
            device_reads: c.device_reads.load(Ordering::Relaxed),
            coalesced_waits: c.coalesced_waits.load(Ordering::Relaxed),
            merged_reads: c.merged_reads.load(Ordering::Relaxed),
            merged_chunks: c.merged_chunks.load(Ordering::Relaxed),
            read_ahead_chunks: c.read_ahead_chunks.load(Ordering::Relaxed),
            waiter_overflows: c.waiter_overflows.load(Ordering::Relaxed),
            evictions: c.evictions.load(Ordering::Relaxed),
            written_chunks: c.written_chunks.load(Ordering::Relaxed),
            written_bytes: c.written_bytes.load(Ordering::Relaxed),
            admission_refusals: c.refusals.load(Ordering::Relaxed),
        }
    }
    fn remove(&self, policy: &mut Policy, key: Key) {
        if let Some(entry) = policy.entries.remove(&key) {
            if let Some(directory) = entry.directory.upgrade() {
                directory.remove(key.1);
            }
            if let Some(bytes) = entry.bytes.swap(None) {
                self.cached
                    .fetch_sub(bytes.capacity() as u64, Ordering::Relaxed);
                if entry.recent.load(Ordering::Relaxed) & UNREAD != 0 {
                    self.counters.unused_dropped_bytes.fetch_add(
                        AsRef::<[u8]>::as_ref(&*bytes).len() as u64,
                        Ordering::Relaxed,
                    );
                }
            }
        }
    }
    fn evict_one(&self, policy: &mut Policy) -> bool {
        let mut victim = None;
        let mut oldest = u64::MAX;
        let mut visited = 0;
        for (key, entry) in policy
            .entries
            .range((Excluded(policy.cursor), Unbounded))
            .take(CACHE_EVICTION_SAMPLE_SIZE)
        {
            visited += 1;
            policy.cursor = *key;
            let recent = entry.recent.load(Ordering::Relaxed) & !UNREAD;
            if victim.is_none() || recent < oldest {
                victim = Some(*key);
                oldest = recent;
            }
        }
        if visited == 0 {
            policy.cursor = (0, 0);
            for (key, entry) in policy.entries.iter().take(CACHE_EVICTION_SAMPLE_SIZE) {
                policy.cursor = *key;
                let recent = entry.recent.load(Ordering::Relaxed) & !UNREAD;
                if victim.is_none() || recent < oldest {
                    victim = Some(*key);
                    oldest = recent;
                }
            }
        }
        if let Some(key) = victim {
            self.remove(policy, key);
            self.counters.evictions.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
    fn allocate(&self, len: usize) -> std::io::Result<Option<WriteBuffer>> {
        if let Some(buffer) = self.pool.take(len)? {
            return Ok(Some(buffer));
        }
        if len == 0 || len as u64 > self.capacity {
            return Ok(None);
        }
        let mut policy = self.policy.lock().expect("native cache policy poisoned");
        for _ in 0..64 {
            if !self.evict_one(&mut policy) {
                break;
            }
            self.pool.trim_idle();
            if let Some(buffer) = self.pool.take(len)? {
                return Ok(Some(buffer));
            }
        }
        Ok(None)
    }
}
impl CacheHandle {
    fn lookup(&self, chunk: usize) -> Option<ReadBuffer> {
        self.owner
            .directory
            .with(chunk, |entry| {
                let bytes = entry.bytes.load();
                let read = bytes.as_ref()?.as_ref().clone();
                let now = self.cache.clock.fetch_add(1, Ordering::Relaxed) & !UNREAD;
                // Hot path: one load and one store, as before. Only the first
                // read of speculative bytes pays the swap.
                if entry.recent.load(Ordering::Relaxed) & UNREAD != 0 {
                    if entry.recent.swap(now, Ordering::Relaxed) & UNREAD != 0 {
                        self.cache
                            .counters
                            .used_loaded_bytes
                            .fetch_add(read.as_ref().len() as u64, Ordering::Relaxed);
                    }
                } else {
                    entry.recent.store(now, Ordering::Relaxed);
                }
                Some(read)
            })
            .flatten()
    }
    pub(crate) fn get(&self, chunk: usize) -> Option<ReadBuffer> {
        let value = self.lookup(chunk);
        if value.is_some() {
            self.cache.counters.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.cache.counters.misses.fetch_add(1, Ordering::Relaxed);
        }
        value
    }
    pub(crate) fn scratch(&self, len: usize) -> std::io::Result<Option<WriteBuffer>> {
        self.cache.pool.take(len)
    }
    fn reserve_entry(&self, chunk: usize, allow_eviction: bool) -> Option<Reservation> {
        // Entry, Arc headers and conservative per-entry cold BTreeMap overhead.
        let bytes = (std::mem::size_of::<Entry>() + 256) as u64;
        let mut policy = self
            .cache
            .policy
            .lock()
            .expect("native cache policy poisoned");
        for _ in 0..=64 {
            if self.owner.directory.prepare(chunk) {
                if let Some(charge) = self.cache.pool.budget.reserve(bytes) {
                    return Some(charge);
                }
            }
            if !allow_eviction || !self.cache.evict_one(&mut policy) {
                break;
            }
            self.cache.pool.trim_idle();
        }
        None
    }
    /// Single-flight load through a closure (tests and the bench probe;
    /// readers use [`Self::load_from`]).
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn load(
        &self,
        chunk: usize,
        len: usize,
        loader: impl FnOnce(&mut [u8]) -> Result<usize>,
    ) -> Result<Option<ReadBuffer>> {
        if self.cache.capacity == 0 {
            return Ok(None);
        }
        if let Some(cached) = self.get(chunk) {
            return Ok(Some(cached));
        }
        // Loading takes the policy mutex, may evict, and reads the device: a
        // resident-only read stops here.
        ferrosa_common::read_scope::gate(
            ferrosa_common::read_scope::ReadRefusal::ChunkNotResident,
        )?;
        let mut loader = Some(loader);
        for _ in 0..MAX_TAKEOVERS {
            match self.owner.flights.join(chunk, MergeLimits::NONE, false) {
                Join::Follow(flight) => match self.follow(&flight)? {
                    Some(value) => return Ok(value),
                    None => continue,
                },
                Join::Overflow => return Ok(self.overflowed()),
                Join::Lead(mut lead) => {
                    if let Some(hit) = self.lookup(chunk) {
                        lead.complete(chunk, Ok(Some(hit.clone())));
                        return Ok(Some(hit));
                    }
                    let loader = loader.take().expect("only a leader loads, once");
                    let result = self.fill(chunk, len, true, |out| {
                        self.cache
                            .counters
                            .device_reads
                            .fetch_add(1, Ordering::Relaxed);
                        loader(out)
                    });
                    lead.complete(chunk, flight_result(&result));
                    return result;
                }
            }
        }
        Err(abandoned(chunk))
    }

    /// Load `chunk` from `source`, coalescing with concurrent misses of this
    /// reader as `config` allows: one device read per chunk at a time
    /// (single-flight), adjacent misses merged into one read, and optionally
    /// `read_ahead_chunks` following chunks loaded with it.
    ///
    /// `Ok(None)` means the cache did not admit the chunk (or its waiters
    /// were full): the caller reads it uncached. A failed load fails every
    /// read waiting on it with an error, never with empty bytes.
    pub(crate) fn load_from(
        &self,
        chunk: usize,
        source: &dyn ChunkSource,
        config: Coalesce,
    ) -> Result<Option<ReadBuffer>> {
        if self.cache.capacity == 0 {
            return Ok(None);
        }
        if let Some(cached) = self.get(chunk) {
            return Ok(Some(cached));
        }
        ferrosa_common::read_scope::gate(
            ferrosa_common::read_scope::ReadRefusal::ChunkNotResident,
        )?;
        let limits = config.limits(source.decoded_len(chunk));
        for _ in 0..MAX_TAKEOVERS {
            match self.owner.flights.join(chunk, limits, true) {
                Join::Follow(flight) => match self.follow(&flight)? {
                    Some(value) => return Ok(value),
                    None => continue,
                },
                Join::Overflow => return Ok(self.overflowed()),
                Join::Lead(lead) => return self.lead(chunk, lead, source, config, limits),
            }
        }
        Err(abandoned(chunk))
    }

    /// Wait on another caller's load. `Ok(None)`: it was abandoned; retry.
    fn follow(
        &self,
        flight: &super::flight::Flight<Option<ReadBuffer>>,
    ) -> Result<Option<Option<ReadBuffer>>> {
        match super::flight::wait(flight) {
            Waited::Value(value) => {
                self.cache
                    .counters
                    .coalesced_waits
                    .fetch_add(1, Ordering::Relaxed);
                Ok(Some(value))
            }
            Waited::Error(error) => Err(error.to_error()),
            Waited::Retry => Ok(None),
        }
    }

    fn overflowed(&self) -> Option<ReadBuffer> {
        self.cache
            .counters
            .waiter_overflows
            .fetch_add(1, Ordering::Relaxed);
        None
    }

    /// The leader's part of [`Self::load_from`].
    fn lead(
        &self,
        chunk: usize,
        mut lead: Lead<'_, Option<ReadBuffer>>,
        source: &dyn ChunkSource,
        config: Coalesce,
        limits: MergeLimits,
    ) -> Result<Option<ReadBuffer>> {
        // Another load may have published between our miss and our lead.
        if let Some(hit) = self.lookup(chunk) {
            lead.close();
            lead.complete(chunk, Ok(Some(hit.clone())));
            // Gathered chunks of other callers still need their load.
            return self.finish_owned(&mut lead, chunk, source, limits, Ok(Some(hit)));
        }
        if !config.window.is_zero() {
            // The coalescing window (FERROSA_READ_COALESCE_WINDOW_MICROS,
            // capped at 10 ms): one bounded wait so adjacent misses can join
            // this read. Not a poll loop, and this thread holds no lock here.
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(config.window);
        }
        // Nobody joined and no read-ahead: today's single-chunk path, with
        // no allocation beyond the chunk's own lease.
        let one = [chunk];
        if lead.close() && config.read_ahead_chunks == 0 {
            return self
                .load_run(&mut lead, &one, source, &[], chunk)
                .unwrap_or_else(|| Err(abandoned(chunk)));
        }
        let mut chunks = lead.close_gather();
        let mut speculative = Vec::new();
        for next in chunk + 1..=chunk.saturating_add(config.read_ahead_chunks) {
            if next >= source.chunk_count() {
                break;
            }
            if chunks.contains(&next) || self.peek(next) {
                continue;
            }
            if lead.claim(next) {
                chunks.push(next);
                speculative.push(next);
            }
        }
        chunks.sort_unstable();
        // A merged read reads the gaps between requested chunks anyway: own
        // and publish them, so no byte range is fetched twice. A gap chunk
        // that is cached or another leader's cannot be owned, and then the
        // run splits there instead of reading it again.
        let mut gaps = Vec::new();
        for pair in chunks.windows(2) {
            let (a, b) = (pair[0], pair[1]);
            if b - a - 1 > limits.max_gap_chunks {
                continue;
            }
            for gap in a + 1..b {
                if !self.peek(gap) && lead.claim(gap) {
                    gaps.push(gap);
                }
            }
        }
        speculative.extend_from_slice(&gaps);
        chunks.extend(gaps);
        chunks.sort_unstable();
        self.complete_resident(&mut lead, &mut chunks, &speculative, chunk);
        let contiguous = MergeLimits {
            max_gap_chunks: 0,
            ..limits
        };
        let mut mine = None;
        for run in plan_runs(&chunks, contiguous) {
            let result = self.load_run(&mut lead, run, source, &speculative, chunk);
            if let Some(result) = result {
                mine = Some(result);
            }
        }
        mine.unwrap_or_else(|| Err(abandoned(chunk)))
    }

    /// A follower can miss, be descheduled until another flight has
    /// published and retired, then join this gather. Speculative claims
    /// have the same race. Check after acquiring ownership and before
    /// planning spans. The leader already checked its own chunk.
    fn complete_resident(
        &self,
        lead: &mut Lead<'_, Option<ReadBuffer>>,
        chunks: &mut Vec<usize>,
        speculative: &[usize],
        mine: usize,
    ) {
        chunks.retain(|&chunk| {
            if chunk == mine {
                return true;
            }
            let hit = if speculative.contains(&chunk) {
                // A speculative probe must not mark unread bytes as used.
                self.owner
                    .directory
                    .with(chunk, |entry| {
                        entry
                            .bytes
                            .load()
                            .as_ref()
                            .map(|bytes| bytes.as_ref().clone())
                    })
                    .flatten()
            } else {
                self.lookup(chunk)
            };
            if let Some(hit) = hit {
                lead.complete(chunk, Ok(Some(hit)));
                return false;
            }
            true
        });
    }

    /// Load every chunk `lead` still owns (others' gathered misses).
    fn finish_owned(
        &self,
        lead: &mut Lead<'_, Option<ReadBuffer>>,
        mine: usize,
        source: &dyn ChunkSource,
        limits: MergeLimits,
        result: Result<Option<ReadBuffer>>,
    ) -> Result<Option<ReadBuffer>> {
        let mut rest = lead.close_gather();
        self.complete_resident(lead, &mut rest, &[], mine);
        // Never span a resident gap or the leader's already completed chunk.
        let contiguous = MergeLimits {
            max_gap_chunks: 0,
            ..limits
        };
        for run in plan_runs(&rest, contiguous) {
            let _ = self.load_run(lead, run, source, &[], mine);
        }
        result
    }

    /// How many of this reader's chunks were admitted by reading its file
    /// (demand loads, read-ahead and warming), as opposed to written through.
    pub(crate) fn file_loaded_chunks(&self) -> u64 {
        self.owner.file_loads.load(Ordering::Relaxed)
    }

    /// How many of chunks `0..chunks` are cached (no hit counted, no recency).
    pub(crate) fn resident_count(&self, chunks: usize) -> usize {
        (0..chunks).filter(|&c| self.peek(c)).count()
    }

    /// Whether `chunk` is cached, without touching hit counters or recency.
    fn peek(&self, chunk: usize) -> bool {
        self.owner
            .directory
            .with(chunk, |entry| entry.bytes.load().is_some())
            .unwrap_or(false)
    }

    /// One device read covering `run`, then a decode and publish per chunk.
    /// Completes every chunk of `run` on `lead`. Returns `mine`'s result if
    /// `run` contains it.
    fn load_run(
        &self,
        lead: &mut Lead<'_, Option<ReadBuffer>>,
        run: &[usize],
        source: &dyn ChunkSource,
        speculative: &[usize],
        mine: usize,
    ) -> Option<Result<Option<ReadBuffer>>> {
        let counters = &self.cache.counters;
        if let [only] = run {
            // The common case: exactly today's single-chunk path.
            let demand = !speculative.contains(only);
            let result = self.fill(*only, source.decoded_len(*only), demand, |out| {
                counters.device_reads.fetch_add(1, Ordering::Relaxed);
                source.load_one(*only, out)
            });
            lead.complete(*only, flight_result(&result));
            return (*only == mine).then_some(result);
        }
        let raw = match self.read_run(run, source) {
            Ok(raw) => raw,
            Err(error) => {
                // Every chunk the failed read covered fails, with the error.
                let shared = FlightError::from_error(&error);
                let mut error = Some(error);
                let mut own = None;
                for &chunk in run {
                    lead.complete(chunk, Err(shared.clone()));
                    if chunk == mine {
                        own = error.take().map(Err);
                    }
                }
                return own;
            }
        };
        counters.merged_reads.fetch_add(1, Ordering::Relaxed);
        counters
            .merged_chunks
            .fetch_add(run.len() as u64 - 1, Ordering::Relaxed);
        let mut own = None;
        let base = raw.offset;
        for &chunk in run {
            let demand = !speculative.contains(&chunk);
            if !demand {
                counters.read_ahead_chunks.fetch_add(1, Ordering::Relaxed);
            }
            let result = source.extent(chunk).and_then(|(offset, len)| {
                let start = usize::try_from(offset - base)
                    .map_err(|_| Error::InvalidData("merged chunk read offset overflow".into()))?;
                let stored = raw.bytes.get(start..start + len).ok_or_else(|| {
                    Error::InvalidData(format!(
                        "merged read of {} bytes does not cover chunk {chunk}",
                        raw.bytes.len()
                    ))
                })?;
                self.fill(chunk, source.decoded_len(chunk), demand, |out| {
                    source.decode(chunk, stored, out)
                })
            });
            lead.complete(chunk, flight_result(&result));
            if chunk == mine {
                own = Some(result);
            }
        }
        own
    }

    /// The stored bytes of `run`'s first through last chunk, in one read.
    fn read_run(&self, run: &[usize], source: &dyn ChunkSource) -> Result<RawRun> {
        let (first, last) = match run {
            [first, .., last] => (*first, *last),
            _ => return Err(Error::InvalidData("empty merged chunk run".into())),
        };
        let (offset, _) = source.extent(first)?;
        let (last_offset, last_len) = source.extent(last)?;
        let end = last_offset
            .checked_add(last_len as u64)
            .ok_or_else(|| Error::InvalidData("merged chunk read end overflow".into()))?;
        let len = usize::try_from(end - offset)
            .map_err(|_| Error::InvalidData("merged chunk read too large".into()))?;
        let mut bytes = vec![0u8; len];
        let started = std::time::Instant::now();
        self.cache
            .counters
            .device_reads
            .fetch_add(1, Ordering::Relaxed);
        let read = source.read_span(offset, &mut bytes);
        self.cache.counters.load_nanos.fetch_add(
            u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        read?;
        Ok(RawRun { offset, bytes })
    }

    /// Admit chunk `chunk` from bytes a writer just produced (write-through):
    /// evicting as any admission does, never reading the file, and published
    /// speculative so `unused_dropped_bytes` shows what no read ever took.
    /// `false` when the cache refused it (counted).
    pub(crate) fn admit_written(&self, chunk: usize, bytes: &[u8], allow_eviction: bool) -> bool {
        if self.cache.capacity == 0 || bytes.is_empty() {
            return false;
        }
        let Some(charge) = self.reserve_entry(chunk, allow_eviction) else {
            self.cache.counters.refusals.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        let available = if allow_eviction {
            self.cache.allocate(bytes.len())
        } else {
            self.cache.pool.take(bytes.len())
        };
        let mut buffer = match available {
            Ok(Some(buffer)) => buffer,
            Ok(None) => {
                self.cache.counters.refusals.fetch_add(1, Ordering::Relaxed);
                return false;
            }
            Err(error) => {
                self.cache.counters.refusals.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(%error, "native cache unavailable; chunk not written through");
                return false;
            }
        };
        buffer.as_mut()[..bytes.len()].copy_from_slice(bytes);
        let read = buffer.freeze(bytes.len());
        let counters = &self.cache.counters;
        counters.written_chunks.fetch_add(1, Ordering::Relaxed);
        counters
            .written_bytes
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        self.insert(chunk, read, charge, false).1
    }

    /// Admit `chunk`, fill its lease with `fill`, and publish it.
    fn fill(
        &self,
        chunk: usize,
        len: usize,
        demand: bool,
        fill: impl FnOnce(&mut [u8]) -> Result<usize>,
    ) -> Result<Option<ReadBuffer>> {
        let Some(charge) = self.reserve_entry(chunk, true) else {
            self.cache.counters.refusals.fetch_add(1, Ordering::Relaxed);
            return Ok(None);
        };
        let mut buffer = match self.cache.allocate(len) {
            Ok(Some(buffer)) => buffer,
            Ok(None) => {
                self.cache.counters.refusals.fetch_add(1, Ordering::Relaxed);
                return Ok(None);
            }
            Err(error) => {
                self.cache.counters.refusals.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(%error,"native cache unavailable; use bounded uncached read");
                return Ok(None);
            }
        };
        let started = std::time::Instant::now();
        let loaded = fill(buffer.as_mut());
        let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.cache
            .counters
            .load_nanos
            .fetch_add(elapsed, Ordering::Relaxed);
        let loaded = loaded?;
        if loaded > len {
            return Err(Error::InvalidData(
                "chunk loader exceeded native lease".into(),
            ));
        }
        let read = buffer.freeze(loaded);
        self.owner.file_loads.fetch_add(1, Ordering::Relaxed);
        self.publish(chunk, read, charge, demand)
    }

    /// Publish freshly loaded bytes for `chunk`, or return the copy another
    /// load published first (counting this load as a duplicate). `demand`
    /// marks bytes a read is about to consume, as opposed to speculative ones.
    fn publish(
        &self,
        chunk: usize,
        read: ReadBuffer,
        charge: Reservation,
        demand: bool,
    ) -> Result<Option<ReadBuffer>> {
        let loaded = read.as_ref().len() as u64;
        let counters = &self.cache.counters;
        counters.loads.fetch_add(1, Ordering::Relaxed);
        counters.loaded_bytes.fetch_add(loaded, Ordering::Relaxed);
        let (read, inserted) = self.insert(chunk, read, charge, demand);
        if inserted && demand {
            counters
                .used_loaded_bytes
                .fetch_add(loaded, Ordering::Relaxed);
        }
        Ok(Some(read))
    }

    /// Publish `read` for `chunk` unless another load published it first, in
    /// which case that copy is returned (`false`) and this one counted a
    /// duplicate.
    fn insert(
        &self,
        chunk: usize,
        read: ReadBuffer,
        charge: Reservation,
        demand: bool,
    ) -> (ReadBuffer, bool) {
        let loaded = read.as_ref().len() as u64;
        let counters = &self.cache.counters;
        let mut policy = self
            .cache
            .policy
            .lock()
            .expect("native cache policy poisoned");
        if let Some(existing) = self.lookup(chunk) {
            counters.duplicate_loads.fetch_add(1, Ordering::Relaxed);
            counters
                .duplicate_loaded_bytes
                .fetch_add(loaded, Ordering::Relaxed);
            return (existing, false);
        }
        let now = self.cache.clock.fetch_add(1, Ordering::Relaxed) & !UNREAD;
        let entry = Arc::new(Entry {
            bytes: arc_swap::ArcSwapOption::from(Some(Arc::new(read.clone()))),
            recent: AtomicU64::new(if demand { now } else { now | UNREAD }),
            directory: Arc::downgrade(&self.owner.directory),
            _charge: charge,
        });
        assert!(
            self.owner.directory.insert(chunk, Arc::clone(&entry)),
            "prepared radix slot"
        );
        self.cache
            .cached
            .fetch_add(read.capacity() as u64, Ordering::Relaxed);
        policy.entries.insert((self.id, chunk), entry);
        (read, true)
    }
}
/// A leader abandons its load only by unwinding; a caller that sees this many
/// in a row gives up loudly rather than looping.
const MAX_TAKEOVERS: usize = 8;

fn abandoned(chunk: usize) -> Error {
    Error::Io(std::io::Error::other(format!(
        "chunk {chunk}: load abandoned by {MAX_TAKEOVERS} leaders in a row"
    )))
}

/// What a load's followers receive.
fn flight_result(
    result: &Result<Option<ReadBuffer>>,
) -> std::result::Result<Option<ReadBuffer>, FlightError> {
    match result {
        Ok(value) => Ok(value.clone()),
        Err(error) => Err(FlightError::from_error(error)),
    }
}

/// Stored bytes of a merged run, starting at file `offset`.
struct RawRun {
    offset: u64,
    bytes: Vec<u8>,
}

/// Split sorted, distinct `chunks` into runs one device read each may cover:
/// no run spans more than `max_span_chunks` chunk indices, and no two
/// neighbours in a run are more than `max_gap_chunks` unrequested chunks apart.
pub(crate) fn plan_runs(chunks: &[usize], limits: MergeLimits) -> Vec<&[usize]> {
    let mut runs = Vec::new();
    let mut start = 0;
    for i in 1..chunks.len() {
        let span = chunks[i] - chunks[start] + 1;
        let gap = chunks[i] - chunks[i - 1] - 1;
        if span > limits.max_span_chunks || gap > limits.max_gap_chunks {
            runs.push(&chunks[start..i]);
            start = i;
        }
    }
    if start < chunks.len() {
        runs.push(&chunks[start..]);
    }
    runs
}

impl Drop for Owner {
    fn drop(&mut self) {
        if let Some(cache) = self.cache.upgrade() {
            let mut policy = cache.policy.lock().expect("native cache policy poisoned");
            while let Some(key) = policy
                .entries
                .range((self.id, 0)..=(self.id, usize::MAX))
                .next()
                .map(|(key, _)| *key)
            {
                cache.remove(&mut policy, key);
            }
            cache.pool.trim_idle();
        }
    }
}

#[cfg(test)]
#[path = "coalesce_tests.rs"]
mod coalesce_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_preserves_hot_entries_at_capacity() {
        let cache = ResidentCache::new(2 * 1024 * 1024).unwrap();
        let hot = cache.handle();
        let bytes = vec![42; 16384];
        assert!(hot.admit_written(0, &bytes, true));
        let output = cache.handle();
        assert!(output.admit_written(0, &bytes, false));
        for i in 1..512 {
            output.admit_written(i, &bytes, false);
        }
        assert_eq!(cache.stats().evictions, 0);
        assert!(hot.get(0).is_some());
    }

    /// Write-through assumes nothing fits: a writer producing far more chunks
    /// than the cache holds evicts by LRU as it goes, stays within the budget,
    /// and leaves the newest chunks resident.
    ///
    /// Written after the admission path, as a guard (its red was not taken
    /// first). Its negative control, an admission that refuses instead of
    /// evicting once half the budget is used, fails it (measured).
    #[test]
    fn written_chunks_beyond_the_budget_evict_and_stay_within_it() {
        const CHUNK: usize = 16 * 1024;
        const CHUNKS: usize = 512; // 8 MiB written into a 2 MiB cache.
        let cache = ResidentCache::new(2 * 1024 * 1024).unwrap();
        let writer = cache.handle();
        let bytes = |c: usize| vec![(c % 251) as u8; CHUNK];
        for c in 0..CHUNKS {
            writer.admit_written(c, &bytes(c), true);
            let stats = cache.stats();
            assert!(
                stats.used_bytes <= stats.capacity_bytes,
                "chunk {c}: {} bytes used of {}",
                stats.used_bytes,
                stats.capacity_bytes
            );
        }
        let stats = cache.stats();
        assert_eq!(stats.written_chunks, CHUNKS as u64);
        assert!(stats.evictions > 0, "nothing was evicted: {stats:?}");
        let newest = CHUNKS - 1;
        let hit = writer.get(newest).expect("the newest chunk is resident");
        assert_eq!(hit.as_ref(), bytes(newest).as_slice());
        assert!(
            writer.resident_count(CHUNKS) < CHUNKS,
            "8 MiB cannot all be resident in 2 MiB"
        );
        assert_eq!(
            writer.file_loaded_chunks(),
            0,
            "nothing was read from a file"
        );
    }
    #[test]
    fn resident_chunks_warm_radix_hit_does_not_wait_for_policy_mutex() {
        let cache = ResidentCache::new(4 * 1024 * 1024).unwrap();
        let reader = Arc::new(cache.handle());
        drop(
            reader
                .load(4096, 4096, |b| {
                    b.fill(0x45);
                    Ok(b.len())
                })
                .unwrap()
                .unwrap(),
        );
        let policy = cache.policy.lock().unwrap();
        let (tx, rx) = crossbeam_channel::bounded(1);
        let thread = std::thread::spawn(move || {
            let value = reader.get(4096).map(|bytes| bytes.as_ref()[0]);
            tx.send(value).unwrap();
        });
        let result = rx.recv_timeout(std::time::Duration::from_secs(2));
        drop(policy); // Release even on failure so a regression cannot hang the suite.
        thread.join().unwrap();
        assert_eq!(result.unwrap(), Some(0x45));
    }

    #[test]
    fn resident_chunks_directory_and_pinned_payload_share_one_budget() {
        let cache = ResidentCache::new(256 * 1024).unwrap();
        let reader = cache.handle();
        let mut held = Vec::new();
        for key in 0..200 {
            if let Some(bytes) = reader
                .load(key, 4096, |b| {
                    b.fill(7);
                    Ok(b.len())
                })
                .unwrap()
            {
                held.push(bytes);
            }
            let stats = cache.stats();
            assert!(stats.used_bytes <= stats.capacity_bytes);
            assert_eq!(stats.used_bytes, stats.mapped_bytes + stats.metadata_bytes);
        }
        assert!(!held.is_empty());
        assert!(cache.stats().metadata_bytes > 0);
        drop(reader);
        assert_eq!(cache.stats().cached_bytes, 0);
        assert!(held.iter().all(|b| b.as_ref()[0] == 7));
        drop(held);
        cache.pool.trim_idle();
        assert_eq!(cache.stats().used_bytes, 0);
    }

    #[test]
    fn resident_chunks_warm_hit_avoids_loader_and_shares_row_bytes() {
        let cache = ResidentCache::new(256 * 1024).unwrap();
        let reader = cache.handle();
        let calls = AtomicU64::new(0);
        let first = reader
            .load(0, 4096, |bytes| {
                calls.fetch_add(1, Ordering::Relaxed);
                bytes.fill(0x51);
                Ok(bytes.len())
            })
            .unwrap()
            .expect("cache admission");
        let next = reader.get(0).expect("warm hit");
        assert_eq!(first.as_ref().as_ptr(), next.as_ref().as_ptr());
        assert!(next.as_ref().iter().all(|v| *v == 0x51));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }
    #[test]
    fn resident_chunks_new_reader_identity_never_reuses_old_bytes() {
        let cache = ResidentCache::new(256 * 1024).unwrap();
        let old = cache.handle();
        let new = cache.handle();
        assert_ne!(old.id, new.id);
        let held = old
            .load(0, 4096, |b| {
                b.fill(0xaa);
                Ok(b.len())
            })
            .unwrap()
            .unwrap();
        assert!(new.get(0).is_none());
        let fresh = new
            .load(0, 4096, |b| {
                b.fill(0xbb);
                Ok(b.len())
            })
            .unwrap()
            .unwrap();
        assert!(held.as_ref().iter().all(|v| *v == 0xaa));
        assert!(fresh.as_ref().iter().all(|v| *v == 0xbb));
    }
    #[test]
    fn resident_chunks_failed_verification_is_never_cached() {
        let cache = ResidentCache::new(256 * 1024).unwrap();
        let reader = cache.handle();
        let failed = reader.load(0, 4096, |b| {
            b.fill(0xff);
            Err(ferrosa_common::Error::InvalidData("CRC witness".into()))
        });
        assert!(failed.is_err());
        assert!(reader.get(0).is_none());
        let next = reader
            .load(0, 4096, |b| {
                b.fill(0x22);
                Ok(b.len())
            })
            .unwrap()
            .unwrap();
        assert!(next.as_ref().iter().all(|v| *v == 0x22));
    }
    #[test]
    fn resident_chunks_cross_class_pressure_can_evict_and_admit() {
        let cache = ResidentCache::new(256 * 1024).unwrap();
        let reader = cache.handle();
        drop(
            reader
                .load(0, 4096, |b| {
                    b.fill(1);
                    Ok(b.len())
                })
                .unwrap()
                .unwrap(),
        );
        let larger = reader
            .load(1, 64 * 1024, |b| {
                b.fill(2);
                Ok(b.len())
            })
            .unwrap();
        assert!(
            larger.is_some(),
            "cached small-class arena must yield under cross-class pressure"
        );
        assert!(cache.stats().mapped_bytes <= cache.stats().capacity_bytes);
    }

    #[test]
    fn resident_chunks_owner_close_invalidates_entries_but_preserves_read_pins() {
        let cache = ResidentCache::new(256 * 1024).unwrap();
        let reader = cache.handle();
        let held = reader
            .load(0, 4096, |b| {
                b.fill(0x71);
                Ok(b.len())
            })
            .unwrap()
            .unwrap();
        drop(reader);
        assert_eq!(cache.policy.lock().unwrap().entries.len(), 0);
        assert!(held.as_ref().iter().all(|b| *b == 0x71));
        assert!(cache.stats().mapped_bytes > 0);
    }

    #[test]
    fn resident_chunks_concurrent_eviction_preserves_immutable_reader_bytes() {
        let cache = ResidentCache::new(128 * 1024).unwrap();
        let reader = Arc::new(cache.handle());
        std::thread::scope(|scope| {
            for worker in 0..4 {
                let reader = Arc::clone(&reader);
                scope.spawn(move || {
                    for turn in 0..200 {
                        let key = (turn + worker * 13) % 64;
                        let expected = key as u8;
                        if let Some(bytes) = reader
                            .load(key, 4096, |b| {
                                b.fill(expected);
                                Ok(b.len())
                            })
                            .unwrap()
                        {
                            std::thread::yield_now();
                            assert!(bytes.as_ref().iter().all(|v| *v == expected));
                        }
                    }
                });
            }
        });
        let stats = cache.stats();
        assert!(stats.mapped_bytes <= stats.capacity_bytes);
        assert!(stats.cached_bytes <= stats.mapped_bytes);
    }

    #[test]
    // A sleeping loader stands in for a slow device read (test scaffolding).
    #[allow(clippy::disallowed_methods)]
    fn resident_chunks_duplicate_loaders_publish_one_accounted_entry() {
        let cache = ResidentCache::new(512 * 1024).unwrap();
        let reader = Arc::new(cache.handle());
        assert!(reader.owner.directory.prepare(7));
        let _arena_pin = reader.scratch(64 * 1024).unwrap().unwrap();
        // Concurrent loaders of one chunk: single-flight runs one loader
        // (it used to be four racing loaders with one published).
        let calls = AtomicU64::new(0);
        let barrier = std::sync::Barrier::new(4);
        let views = std::thread::scope(|scope| {
            let mut joins = Vec::new();
            for _ in 0..4 {
                let reader = Arc::clone(&reader);
                let (barrier, calls) = (&barrier, &calls);
                joins.push(scope.spawn(move || {
                    barrier.wait();
                    reader
                        .load(7, 64 * 1024, |b| {
                            calls.fetch_add(1, Ordering::Relaxed);
                            b.fill(0x61);
                            std::thread::sleep(std::time::Duration::from_millis(100));
                            Ok(b.len())
                        })
                        .unwrap()
                        .unwrap()
                }));
            }
            joins
                .into_iter()
                .map(|thread| thread.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert!(views
            .iter()
            .all(|v| v.as_ref().as_ptr() == views[0].as_ref().as_ptr()));
        assert_eq!(cache.policy.lock().unwrap().entries.len(), 1);
        assert_eq!(cache.stats().cached_bytes, 64 * 1024);
        assert_eq!(calls.load(Ordering::Relaxed), 1, "single-flight");
    }

    #[test]
    fn resident_chunks_owner_range_removal_preserves_other_reader() {
        let cache = ResidentCache::new(1024 * 1024).unwrap();
        let old = cache.handle();
        let other = cache.handle();
        for key in 0..100 {
            drop(
                old.load(key, 4096, |b| {
                    b.fill(1);
                    Ok(b.len())
                })
                .unwrap(),
            );
        }
        let held = other
            .load(0, 4096, |b| {
                b.fill(2);
                Ok(b.len())
            })
            .unwrap()
            .unwrap();
        drop(old);
        let next = other.get(0).expect("unrelated reader remains cached");
        assert_eq!(held.as_ref().as_ptr(), next.as_ref().as_ptr());
        assert_eq!(cache.policy.lock().unwrap().entries.len(), 1);
        assert_eq!(cache.stats().cached_bytes, 4096);
    }

    /// t_2aa63e9e: loads that lose a race are wasted device reads; count them
    /// apart from the load that was kept, with their bytes.
    #[test]
    // A sleeping loader stands in for a slow device read (test scaffolding).
    #[allow(clippy::disallowed_methods)]
    fn resident_chunks_duplicate_loads_are_counted_as_waste() {
        let cache = ResidentCache::new(512 * 1024).unwrap();
        let reader = Arc::new(cache.handle());
        let barrier = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                let reader = Arc::clone(&reader);
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    reader
                        .load(3, 4096, |b| {
                            std::thread::sleep(std::time::Duration::from_millis(50));
                            b.fill(9);
                            Ok(b.len())
                        })
                        .unwrap()
                        .unwrap();
                });
            }
        });
        let stats = cache.stats();
        // Without single-flight every racer reads; with it, one does. Either
        // way the counters must add up: kept + wasted = loaded.
        assert_eq!(
            stats.loaded_bytes,
            4096 + stats.duplicate_loaded_bytes,
            "{stats:?}"
        );
        assert_eq!(stats.loads, 1 + stats.duplicate_loads, "{stats:?}");
        assert_eq!(
            stats.duplicate_loads, 0,
            "single-flight leaves no duplicate: {stats:?}"
        );
    }

    /// A demand load is used by the read that asked for it; bytes dropped from
    /// the cache without ever being read are counted as unused.
    #[test]
    fn resident_chunks_count_bytes_used_and_dropped_unused() {
        let cache = ResidentCache::new(512 * 1024).unwrap();
        let reader = cache.handle();
        drop(
            reader
                .load(0, 4096, |b| {
                    b.fill(1);
                    Ok(b.len())
                })
                .unwrap(),
        );
        let stats = cache.stats();
        assert_eq!(stats.used_loaded_bytes, 4096, "{stats:?}");
        assert_eq!(stats.unused_dropped_bytes, 0, "{stats:?}");
        // A hit on an already-used chunk does not count its bytes again.
        reader.get(0).expect("hit");
        assert_eq!(cache.stats().used_loaded_bytes, 4096);
        assert!(cache.stats().load_nanos_total > 0);
        drop(reader);
        assert_eq!(cache.stats().unused_dropped_bytes, 0);
    }

    #[test]
    fn resident_chunks_zero_budget_disables_admission_without_loading() {
        let cache = ResidentCache::new(0).unwrap();
        let reader = cache.handle();
        assert!(reader
            .load(0, 4096, |_| panic!("caller must use bounded uncached path"))
            .unwrap()
            .is_none());
        assert_eq!(cache.pool.mapped_bytes(), 0);
    }
}

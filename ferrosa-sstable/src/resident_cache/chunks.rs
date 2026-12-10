//! Immutable native chunks with reader-local radix addressing.
//! Hits take no policy lock and allocate no memory. Cold admission and sampled
//! eviction serialize metadata, never database I/O; retained leases stay charged.
use super::arena::{ArenaPool, ReadBuffer, WriteBuffer};
use super::directory::Directory;
use super::Reservation;
use ferrosa_common::{Error, Result};
use std::collections::BTreeMap;
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

type Key = (u64, usize);

// Bound cold-path eviction work, without limiting any query's results.
const CACHE_EVICTION_SAMPLE_SIZE: usize = 64;
#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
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
    evictions: AtomicU64,
    refusals: AtomicU64,
}
#[derive(Debug, Clone, Copy)]
pub(crate) struct CacheStats {
    pub capacity_bytes: u64,
    pub mapped_bytes: u64,
    pub used_bytes: u64,
    pub metadata_bytes: u64,
    pub cached_bytes: u64,
    pub hits: u64,
    pub misses: u64,
    pub loads: u64,
    pub loaded_bytes: u64,
    pub duplicate_loads: u64,
    pub duplicate_loaded_bytes: u64,
    pub used_loaded_bytes: u64,
    pub unused_dropped_bytes: u64,
    pub load_nanos_total: u64,
    pub evictions: u64,
    pub admission_refusals: u64,
}
struct Entry {
    bytes: arc_swap::ArcSwapOption<ReadBuffer>,
    /// Set once a read has consumed these bytes; see `Counters::used_loaded_bytes`.
    touched: std::sync::atomic::AtomicBool,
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
        let id = NEXT_OWNER
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("immutable reader identity exhausted");
        CacheHandle {
            owner: Arc::new(Owner {
                id,
                cache: Arc::downgrade(self),
                directory: Arc::new(Directory::new(Arc::clone(&self.pool.budget))),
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
            misses: c.misses.load(Ordering::Relaxed),
            loads: c.loads.load(Ordering::Relaxed),
            loaded_bytes: c.loaded_bytes.load(Ordering::Relaxed),
            duplicate_loads: c.duplicate_loads.load(Ordering::Relaxed),
            duplicate_loaded_bytes: c.duplicate_loaded_bytes.load(Ordering::Relaxed),
            used_loaded_bytes: c.used_loaded_bytes.load(Ordering::Relaxed),
            unused_dropped_bytes: c.unused_dropped_bytes.load(Ordering::Relaxed),
            load_nanos_total: c.load_nanos.load(Ordering::Relaxed),
            evictions: c.evictions.load(Ordering::Relaxed),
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
                if !entry.touched.load(Ordering::Relaxed) {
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
            let recent = entry.recent.load(Ordering::Relaxed);
            if victim.is_none() || recent < oldest {
                victim = Some(*key);
                oldest = recent;
            }
        }
        if visited == 0 {
            policy.cursor = (0, 0);
            for (key, entry) in policy.entries.iter().take(CACHE_EVICTION_SAMPLE_SIZE) {
                policy.cursor = *key;
                let recent = entry.recent.load(Ordering::Relaxed);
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
                if !entry.touched.load(Ordering::Relaxed)
                    && !entry.touched.swap(true, Ordering::Relaxed)
                {
                    self.cache
                        .counters
                        .used_loaded_bytes
                        .fetch_add(read.as_ref().len() as u64, Ordering::Relaxed);
                }
                entry.recent.store(
                    self.cache.clock.fetch_add(1, Ordering::Relaxed),
                    Ordering::Relaxed,
                );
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
    fn reserve_entry(&self, chunk: usize) -> Option<Reservation> {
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
            if !self.cache.evict_one(&mut policy) {
                break;
            }
            self.cache.pool.trim_idle();
        }
        None
    }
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
        let Some(charge) = self.reserve_entry(chunk) else {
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
        let loaded = loader(buffer.as_mut());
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
        self.publish(chunk, read, charge, true)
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
            return Ok(Some(existing));
        }
        if demand {
            counters
                .used_loaded_bytes
                .fetch_add(loaded, Ordering::Relaxed);
        }
        let entry = Arc::new(Entry {
            touched: std::sync::atomic::AtomicBool::new(demand),
            bytes: arc_swap::ArcSwapOption::from(Some(Arc::new(read.clone()))),
            recent: AtomicU64::new(self.cache.clock.fetch_add(1, Ordering::Relaxed)),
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
        Ok(Some(read))
    }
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
mod tests {
    use super::*;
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
    fn resident_chunks_duplicate_loaders_publish_one_accounted_entry() {
        let cache = ResidentCache::new(512 * 1024).unwrap();
        let reader = Arc::new(cache.handle());
        assert!(reader.owner.directory.prepare(7));
        let _arena_pin = reader.scratch(64 * 1024).unwrap().unwrap();
        let barrier = std::sync::Barrier::new(4);
        let views = std::thread::scope(|scope| {
            let mut joins = Vec::new();
            for _ in 0..4 {
                let reader = Arc::clone(&reader);
                let barrier = &barrier;
                joins.push(scope.spawn(move || {
                    reader
                        .load(7, 64 * 1024, |b| {
                            b.fill(0x61);
                            barrier.wait();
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
    fn resident_chunks_duplicate_loads_are_counted_as_waste() {
        let cache = ResidentCache::new(512 * 1024).unwrap();
        let reader = Arc::new(cache.handle());
        let barrier = std::sync::Barrier::new(3);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                let reader = Arc::clone(&reader);
                let barrier = &barrier;
                scope.spawn(move || {
                    reader
                        .load(3, 4096, |b| {
                            barrier.wait();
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

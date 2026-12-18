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
//! Last changed: `get` serves a hit from a borrowed key, so a hit allocates nothing.
//! Correctness: Reader ownership survives eviction; cold changes serialize and publish snapshots.
//!
//! Bounded LRU pool of open SSTable readers.
//!
//! The storage engine must hold memory **bounded regardless of SSTable count**.
//! Holding one resident reader per SSTable makes resident memory `O(count)`,
//! which OOM-kills a node bloated with thousands of small SSTables (see
//! `specs/todo/p0-unbounded-sstable-reader-memory-oom.md`). This pool caps the
//! number of simultaneously-resident readers: readers are opened on demand and
//! the least-recently-used **idle** reader is evicted past the cap.
//!
//! Design decisions (see `specs/proposed/p0-bounded-sstable-reader-design.md`):
//!
//! - **Engine-wide**: one pool shared by all tables, keyed by `(table, gen)`, so
//!   the bound is global rather than per-table.
//! - **Soft cap**: an in-use reader (held by an active read/merge) is never
//!   evicted. If every cached reader is in use the cap is *exceeded* and the
//!   breach is logged + metered — correctness over a hard bound. The staged
//!   read-merge keeps a single operation's working set below the cap, so
//!   breaches should be rare.
//! - **No IO under the lock**: `get_or_open` opens the SSTable *outside* the
//!   cold writer mutex (double-checked insert); hits read an immutable snapshot.
//!   Concurrent opens of distinct generations
//!   proceed in parallel instead of serializing behind one lock.
//!
//! The pool is generic over key `K` and value `V` so it is unit-testable without
//! real SSTable files; production uses `K = (TableId, gen)` and
//! `V = SSTableReader<FileReadAt>`.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arc_swap::ArcSwap;

/// Default cap on simultaneously-resident readers. Override with
/// `FERROSA_SSTABLE_READER_CACHE_CAP`.
pub const DEFAULT_READER_CACHE_CAP: usize = 256;

/// Resolve the configured resident-reader cap (env override, sane default,
/// never zero).
pub fn configured_reader_cache_cap() -> usize {
    std::env::var("FERROSA_SSTABLE_READER_CACHE_CAP")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_READER_CACHE_CAP)
}

/// Default fan-in for a single staged token-range read-merge: at most this many
/// SSTable readers are open at any instant during one read. Override with
/// `FERROSA_READ_MERGE_FANIN`. Aligns with compaction's `max_threshold`.
pub const DEFAULT_READ_MERGE_FANIN: usize = 32;

/// Resolve the configured read-merge fan-in (env override, sane default,
/// never zero).
pub fn configured_read_merge_fanin() -> usize {
    std::env::var("FERROSA_READ_MERGE_FANIN")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_READ_MERGE_FANIN)
}

struct Entry<V> {
    value: Arc<V>,
    /// Logical clock stamp of the most recent access; lowest = least-recently-used.
    last_used: AtomicU64,
    /// Short acquisition pins close the race between idle testing and eviction.
    /// The high bit excludes new pins after eviction has claimed this entry.
    pins: AtomicUsize,
}

const EVICTING: usize = 1usize << (usize::BITS - 1);

impl<V> Entry<V> {
    fn acquire(&self) -> Option<Arc<V>> {
        self.pins
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |pins| {
                (pins < EVICTING - 1).then_some(pins + 1)
            })
            .ok()?;
        let value = Arc::clone(&self.value);
        self.pins.fetch_sub(1, Ordering::Release);
        Some(value)
    }

    fn claim_idle(&self) -> bool {
        if self
            .pins
            .compare_exchange(0, EVICTING, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        // A hit either cloned before this claim (and its Arc keeps us busy),
        // or cannot clone until the claim is released. No active reader can
        // slip between the final idle test and removal.
        if Arc::strong_count(&self.value) == 1 {
            return true;
        }
        self.pins.store(0, Ordering::Release);
        false
    }
}

/// Bounded LRU pool of open readers. See module docs.
pub struct ReaderPool<K: Eq + Hash + Clone, V> {
    inner: Mutex<HashMap<K, Arc<Entry<V>>>>,
    published: ArcSwap<HashMap<K, Arc<Entry<V>>>>,
    clock: AtomicU64,
    cap: usize,
    peak: AtomicUsize,
    soft_cap_breaches: AtomicU64,
    #[cfg(test)]
    before_evict: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl<K: Eq + Hash + Clone, V> ReaderPool<K, V> {
    /// Create a pool capped at `cap` resident readers (clamped to ≥ 1).
    pub fn new(cap: usize) -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
            published: ArcSwap::from_pointee(HashMap::new()),
            clock: AtomicU64::new(0),
            cap: cap.max(1),
            peak: AtomicUsize::new(0),
            soft_cap_breaches: AtomicU64::new(0),
            #[cfg(test)]
            before_evict: Mutex::new(None),
        }
    }

    /// Configured cap for this pool.
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// Current number of resident readers.
    pub fn resident(&self) -> usize {
        self.published.load().len()
    }

    /// High-water mark of resident readers since creation (for tests + metrics).
    pub fn peak_resident(&self) -> usize {
        self.peak.load(Ordering::Relaxed)
    }

    /// Count of times the soft cap was exceeded because all cached readers were
    /// in use. Non-zero in steady state should alert.
    pub fn soft_cap_breaches(&self) -> u64 {
        self.soft_cap_breaches.load(Ordering::Relaxed)
    }

    fn tick(&self) -> u64 {
        self.clock.fetch_add(1, Ordering::Relaxed)
    }

    /// Return the cached reader for `key` and bump its recency, or `None` when
    /// it is not resident (or is being evicted). Never opens anything.
    ///
    /// `key` may be any borrowed form of `K`, so a caller on a hot path can
    /// look up without building an owned key first. This is the hit path of
    /// [`Self::get_or_open`]: the pin, the clone and the recency bump are the
    /// same.
    pub fn get<Q>(&self, key: &Q) -> Option<Arc<V>>
    where
        K: Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let snapshot = self.published.load();
        let entry = snapshot.get(key)?;
        let value = entry.acquire()?;
        entry.last_used.fetch_max(self.tick(), Ordering::Relaxed);
        Some(value)
    }

    /// Return the cached reader for `key`, or open it via `open` and cache it.
    ///
    /// `open` is invoked **without** the pool lock held, so opens of distinct
    /// keys run concurrently. If two threads race to open the same key, both may
    /// open it but only one instance is cached; both callers receive a valid
    /// reader.
    pub fn get_or_open<F, E>(&self, key: K, open: F) -> Result<Arc<V>, E>
    where
        F: FnOnce() -> Result<V, E>,
    {
        // Fast path: already cached. Bump recency and return.
        if let Some(value) = self.get(&key) {
            return Ok(value);
        }

        // Open outside the lock (may do file IO).
        ferrosa_common::read_scope::assert_may_block("SSTable reader open");
        let value = Arc::new(open()?);

        // Re-check under the lock: another thread may have opened it meanwhile.
        let mut guard = self.inner.lock().expect("reader pool mutex poisoned");
        if let Some(entry) = guard.get_mut(&key) {
            entry.last_used.fetch_max(self.tick(), Ordering::Relaxed);
            return Ok(Arc::clone(&entry.value));
        }
        let last_used = self.tick();
        guard.insert(
            key,
            Arc::new(Entry {
                value: Arc::clone(&value),
                last_used: AtomicU64::new(last_used),
                pins: AtomicUsize::new(0),
            }),
        );
        self.enforce_cap(&mut guard);
        let previous = self.published.swap(Arc::new(guard.clone()));
        let len = guard.len();
        self.peak.fetch_max(len, Ordering::Relaxed);
        drop(guard);
        drop(previous);
        Ok(value)
    }

    /// Evict least-recently-used **idle** readers until resident ≤ cap. A reader
    /// is idle when the pool holds the only reference (`strong_count == 1`); an
    /// in-use reader is never evicted (soft cap — logged + metered).
    fn enforce_cap(&self, guard: &mut HashMap<K, Arc<Entry<V>>>) {
        while guard.len() > self.cap {
            let victim = guard
                .iter()
                .filter(|(_, e)| {
                    Arc::strong_count(&e.value) == 1 && e.pins.load(Ordering::Acquire) == 0
                })
                .min_by_key(|(_, e)| e.last_used.load(Ordering::Relaxed))
                .map(|(k, _)| k.clone());
            #[cfg(test)]
            if let Some(hook) = self.before_evict.lock().unwrap().take() {
                hook();
            }
            match victim {
                Some(key) => {
                    let entry = &guard[&key];
                    if !entry.claim_idle() {
                        continue;
                    }
                    guard.remove(&key);
                }
                None => {
                    self.soft_cap_breaches.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        resident = guard.len(),
                        cap = self.cap,
                        "SSTable reader pool over soft cap: all cached readers in use"
                    );
                    break;
                }
            }
        }
    }

    /// Insert an already-constructed `Arc<V>` for `key`, replacing any existing
    /// entry. Used to seed the pool with a reader that was just produced (flush,
    /// compaction output, or initial load) so the next access is a cache hit
    /// without reopening freshly-written files.
    pub fn insert_arc(&self, key: K, value: Arc<V>) {
        let mut guard = self.inner.lock().expect("reader pool mutex poisoned");
        let last_used = self.tick();
        guard.insert(
            key,
            Arc::new(Entry {
                value,
                last_used: AtomicU64::new(last_used),
                pins: AtomicUsize::new(0),
            }),
        );
        self.enforce_cap(&mut guard);
        let previous = self.published.swap(Arc::new(guard.clone()));
        let len = guard.len();
        self.peak.fetch_max(len, Ordering::Relaxed);
        drop(guard);
        drop(previous);
    }

    /// Drop a reader from the pool — e.g. its generation was removed by a
    /// compaction/flush swap, so it must not be served or reopened. Any caller
    /// still holding an `Arc` keeps its reader alive until it finishes.
    pub fn remove(&self, key: &K) {
        let mut guard = self.inner.lock().expect("reader pool mutex poisoned");
        guard.remove(key);
        let previous = self.published.swap(Arc::new(guard.clone()));
        drop(guard);
        drop(previous);
    }

    /// True if `key` currently has a resident entry. Test-only: lets swap
    /// correctness tests assert that a removed generation's key is gone from
    /// the pool (FMEA #4 — no stale-gen reopen).
    #[cfg(test)]
    pub fn contains(&self, key: &K) -> bool {
        self.inner
            .lock()
            .expect("reader pool mutex poisoned")
            .contains_key(key)
    }

    /// Return the cached `Arc<V>` for `key` without opening on a miss and
    /// without perturbing recency. Test-only: the read-vs-compaction race tests
    /// grab a still-cached input reader before a swap evicts it, so they can
    /// re-seed it afterwards to model a *cache-hit-then-deleted-file* mid-read
    /// (the residual window), distinct from a cache-miss reopen failure.
    #[cfg(test)]
    pub fn peek_arc(&self, key: &K) -> Option<Arc<V>> {
        self.inner
            .lock()
            .expect("reader pool mutex poisoned")
            .get(key)
            .map(|entry| Arc::clone(&entry.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    /// Open count lets tests assert cache hits avoid reopening.
    fn counting_open(counter: &AtomicU32, value: u32) -> Result<u32, ()> {
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(value)
    }

    #[test]
    fn opens_on_miss_then_serves_from_cache() {
        let pool: ReaderPool<u32, u32> = ReaderPool::new(8);
        let opens = AtomicU32::new(0);

        let a = pool.get_or_open(1, || counting_open(&opens, 100)).unwrap();
        assert_eq!(*a, 100);
        assert_eq!(opens.load(Ordering::SeqCst), 1);

        // Second get for the same key is a cache hit — open not called again,
        // and the same underlying value is returned.
        let b = pool.get_or_open(1, || counting_open(&opens, 999)).unwrap();
        assert_eq!(*b, 100);
        assert_eq!(opens.load(Ordering::SeqCst), 1, "cache hit must not reopen");
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[test]
    fn get_serves_a_hit_from_a_borrowed_key_and_never_opens() {
        let pool: ReaderPool<String, u32> = ReaderPool::new(2);
        assert!(pool.get("a").is_none(), "a miss must not open or insert");
        assert_eq!(pool.resident(), 0);

        let a = pool
            .get_or_open("a".to_string(), || Ok::<_, ()>(1))
            .unwrap();
        let hit = pool.get("a").expect("resident reader");
        assert!(Arc::ptr_eq(&a, &hit));
        drop((a, hit));

        // A `get` hit counts as a use: "a" is now more recent than "b", so the
        // next insert past the cap evicts "b".
        pool.get_or_open("b".to_string(), || Ok::<_, ()>(2))
            .unwrap();
        assert!(pool.get("a").is_some());
        pool.get_or_open("c".to_string(), || Ok::<_, ()>(3))
            .unwrap();
        assert!(pool.get("a").is_some(), "the recently used reader stays");
        assert!(pool.get("b").is_none(), "the least recently used one goes");
        // Nothing is left pinned: every idle reader can still be evicted.
        pool.get_or_open("d".to_string(), || Ok::<_, ()>(4))
            .unwrap();
        assert_eq!(pool.resident(), 2);
        assert_eq!(pool.soft_cap_breaches(), 0);
    }

    #[test]
    fn evicts_lru_idle_past_cap() {
        let pool: ReaderPool<u32, u32> = ReaderPool::new(2);
        let opens = AtomicU32::new(0);

        // Insert 3 readers, dropping each returned Arc so the pool holds the
        // only reference (idle, evictable).
        for k in 1..=3u32 {
            let _ = pool
                .get_or_open(k, || counting_open(&opens, k * 10))
                .unwrap();
        }
        assert_eq!(pool.resident(), 2, "cap=2 must evict down to 2 resident");
        assert_eq!(pool.peak_resident(), 2);
        assert_eq!(pool.soft_cap_breaches(), 0);

        // Key 1 was the LRU → evicted → reopening it calls open again.
        let before = opens.load(Ordering::SeqCst);
        let _ = pool.get_or_open(1, || counting_open(&opens, 10)).unwrap();
        assert_eq!(
            opens.load(Ordering::SeqCst),
            before + 1,
            "evicted LRU key must reopen"
        );
    }

    #[test]
    fn never_evicts_in_use_readers_soft_cap() {
        let pool: ReaderPool<u32, u32> = ReaderPool::new(1);
        let opens = AtomicU32::new(0);

        // Hold both Arcs (in use) — neither can be evicted, so the pool exceeds
        // its cap of 1 rather than dropping a reader someone is using.
        let _a = pool.get_or_open(1, || counting_open(&opens, 10)).unwrap();
        let _b = pool.get_or_open(2, || counting_open(&opens, 20)).unwrap();
        assert_eq!(pool.resident(), 2, "in-use readers must not be evicted");
        assert!(
            pool.soft_cap_breaches() >= 1,
            "exceeding the cap on in-use readers must be metered"
        );
    }

    #[test]
    fn remove_drops_entry() {
        let pool: ReaderPool<u32, u32> = ReaderPool::new(8);
        let opens = AtomicU32::new(0);
        let _ = pool.get_or_open(1, || counting_open(&opens, 10)).unwrap();
        assert_eq!(pool.resident(), 1);
        pool.remove(&1);
        assert_eq!(pool.resident(), 0);
        // Re-open after removal calls open again.
        let _ = pool.get_or_open(1, || counting_open(&opens, 10)).unwrap();
        assert_eq!(opens.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn concurrent_distinct_keys_all_cache_without_deadlock() {
        let pool: Arc<ReaderPool<u32, u32>> = Arc::new(ReaderPool::new(64));
        let mut handles = Vec::new();
        for k in 0..32u32 {
            let p = Arc::clone(&pool);
            handles.push(std::thread::spawn(move || {
                let v = p.get_or_open(k, || Ok::<u32, ()>(k * 2)).unwrap();
                assert_eq!(*v, k * 2);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(pool.resident(), 32);
        assert!(pool.peak_resident() <= 64);
    }
    #[test]
    fn cached_reader_hit_does_not_wait_for_cache_writer() {
        let pool = Arc::new(ReaderPool::<u64, u64>::new(2));
        let expected = pool.get_or_open(7, || Ok::<_, ()>(42)).unwrap();
        let writer = pool.inner.lock().unwrap();
        let (tx, rx) = crossbeam_channel::bounded(1);
        let reader = {
            let pool = pool.clone();
            std::thread::spawn(move || {
                tx.send(pool.get_or_open(7, || -> Result<u64, ()> {
                    panic!("a cache hit reopened the reader")
                }))
                .unwrap();
            })
        };
        let result = rx.recv_timeout(std::time::Duration::from_secs(1));
        drop(writer);
        reader.join().unwrap();
        let actual = result.expect("cache hit waited for writer").unwrap();
        assert!(Arc::ptr_eq(&actual, &expected));
        assert_eq!(*actual, 42);
    }
    #[test]
    fn a_hit_racing_eviction_keeps_its_reader_resident() {
        let pool = Arc::new(ReaderPool::<u64, u64>::new(1));
        drop(pool.get_or_open(1, || Ok::<_, ()>(11)).unwrap());
        let held = Arc::new(Mutex::new(None));
        let weak = Arc::downgrade(&pool);
        let held_in_hook = held.clone();
        *pool.before_evict.lock().unwrap() = Some(Box::new(move || {
            let pool = weak.upgrade().unwrap();
            *held_in_hook.lock().unwrap() = Some(
                pool.get_or_open(1, || -> Result<u64, ()> {
                    panic!("resident reader reopened")
                })
                .unwrap(),
            );
        }));
        let second = pool.get_or_open(2, || Ok::<_, ()>(22)).unwrap();
        let first = held.lock().unwrap().take().unwrap();
        assert_eq!((*first, *second), (11, 22));
        assert!(
            pool.contains(&1),
            "eviction dropped a reader that became active after selection"
        );
        assert_eq!(
            pool.resident(),
            2,
            "the documented soft cap retains both active readers"
        );
    }
}

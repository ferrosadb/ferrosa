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

//! Bounded reusable storage for immutable published values.
//! Last revised: 2026-12-03
//! Last changed: Recycle preallocated Arc storage using bounded lock-free queues.
//! Correctness: Published readers pin values; only a unique Arc can be mutated.
//! Exhaustion returns None instead of growing the pool or waiting on a lock.
//!
//! This component is not yet wired into memtables. Its allocation tests do not
//! establish the allocation behavior of the storage write path. Pool setup and
//! the caller's initialization/mutation of T can allocate; loan/freeze/clone/drop
//! do not allocate after setup. Raw Arc readers may defer reclamation.

use crossbeam_queue::ArrayQueue;
use crossbeam_utils::atomic::AtomicCell;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

struct Slot<T> {
    value: AtomicCell<Option<Arc<T>>>,
    readers: AtomicUsize,
    index: usize,
}

struct Inner<T> {
    slots: Vec<Arc<Slot<T>>>,
    free: ArrayQueue<usize>,
    recycle: Option<fn(&mut T)>,
    #[cfg(test)]
    probes: AtomicUsize,
}

impl<T> Inner<T> {
    fn recycle_unique(&self, value: &mut Arc<T>) -> std::thread::Result<()> {
        if let (Some(recycle), Some(unique)) = (self.recycle, Arc::get_mut(value)) {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| recycle(unique)))
        } else {
            Ok(())
        }
    }
}

/// A fixed collection of reusable values, constructed before serving work.
pub struct ReusablePool<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Clone for ReusablePool<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> ReusablePool<T> {
    /// Initialize every allocation up front. Zero capacity admits no values.
    /// Panics on a target without lock-free pointer-sized AtomicCell support.
    pub fn new(capacity: usize, initialize: impl FnMut(usize) -> T) -> Self {
        Self::build(capacity, initialize, None)
    }

    /// Construct with exclusive retirement cleanup. The callback should clear
    /// references, not allocate; it never runs while another Arc can observe T.
    /// It may run on retirement and again before a loan, and must be idempotent.
    /// Panics are propagated only after restoring the slot and its free index.
    pub fn with_recycle(
        capacity: usize,
        initialize: impl FnMut(usize) -> T,
        recycle: fn(&mut T),
    ) -> Self {
        Self::build(capacity, initialize, Some(recycle))
    }

    fn build(
        capacity: usize,
        mut initialize: impl FnMut(usize) -> T,
        recycle: Option<fn(&mut T)>,
    ) -> Self {
        assert!(
            AtomicCell::<Option<Arc<T>>>::is_lock_free(),
            "reusable pool requires lock-free pointer-sized atomics"
        );
        let free = ArrayQueue::new(capacity.max(1));
        let slots = (0..capacity)
            .map(|index| {
                free.push(index).expect("one index per allocated slot");
                Arc::new(Slot {
                    value: AtomicCell::new(Some(Arc::new(initialize(index)))),
                    readers: AtomicUsize::new(0),
                    index,
                })
            })
            .collect();
        Self {
            inner: Arc::new(Inner {
                slots,
                free,
                recycle,
                #[cfg(test)]
                probes: AtomicUsize::new(0),
            }),
        }
    }

    /// Obtain unique mutable ownership. A bounded pass skips objects whose
    /// last reader is still dropping, or which raw Arc readers still retain.
    /// Returns None under exhaustion rather than allocating or waiting.
    pub fn try_take(&self) -> Option<ReusableLoan<T>> {
        for _ in 0..self.inner.free.len() {
            let index = self.inner.free.pop()?;
            #[cfg(test)]
            self.inner.probes.fetch_add(1, Ordering::Relaxed);
            let slot = &self.inner.slots[index];
            let mut value = slot.value.take().expect("a free slot owns its allocation");
            if Arc::get_mut(&mut value).is_some() {
                let cleanup = self.inner.recycle_unique(&mut value);
                if let Err(panic) = cleanup {
                    slot.value.store(Some(value));
                    self.inner.free.push(index).expect("unique free index");
                    std::panic::resume_unwind(panic);
                }
                return Some(ReusableLoan {
                    value: Some(value),
                    slot: Arc::clone(slot),
                    pool: Arc::downgrade(&self.inner),
                });
            }
            // Last-handle Drop enqueues before its Arc field is destroyed.
            // Rechecking uniqueness here closes that reclamation window.
            slot.value.store(Some(value));
            self.inner.free.push(index).expect("unique free index");
        }
        None
    }
}

/// Exclusive ownership. Published allocations are never mutated in place.
pub struct ReusableLoan<T> {
    value: Option<Arc<T>>,
    slot: Arc<Slot<T>>,
    pool: Weak<Inner<T>>,
}
impl<T> Deref for ReusableLoan<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.value.as_deref().expect("loan owns value")
    }
}
impl<T> DerefMut for ReusableLoan<T> {
    fn deref_mut(&mut self) -> &mut T {
        Arc::get_mut(self.value.as_mut().expect("loan owns value"))
            .expect("loan has exclusive ownership")
    }
}
impl<T> Drop for ReusableLoan<T> {
    fn drop(&mut self) {
        if let Some(mut value) = self.value.take() {
            let pool = self.pool.upgrade();
            let cleanup = pool
                .as_ref()
                .map_or(Ok(()), |pool| pool.recycle_unique(&mut value));
            self.slot.value.store(Some(value));
            if let Some(pool) = pool {
                pool.free
                    .push(self.slot.index)
                    .expect("one returned loan per slot");
            }
            if let Err(panic) = cleanup {
                std::panic::resume_unwind(panic);
            }
        }
    }
}
impl<T> ReusableLoan<T> {
    /// End mutation and publish immutable data without allocating a new Arc.
    pub fn freeze(mut self) -> Published<T> {
        let value = self.value.take().expect("loan owns value");
        self.slot.readers.store(1, Ordering::Release);
        self.slot.value.store(Some(Arc::clone(&value)));
        Published {
            value,
            slot: Arc::clone(&self.slot),
            pool: self.pool.clone(),
        }
    }
}

/// Immutable snapshot; the last counted reader makes its slot reclaimable.
pub struct Published<T> {
    value: Arc<T>,
    slot: Arc<Slot<T>>,
    pool: Weak<Inner<T>>,
}
impl<T> Clone for Published<T> {
    fn clone(&self) -> Self {
        let previous = self.slot.readers.fetch_add(1, Ordering::Relaxed);
        // Match Arc's overflow policy; wrapping would allow premature reuse.
        if previous > isize::MAX as usize {
            std::process::abort();
        }
        Self {
            value: Arc::clone(&self.value),
            slot: Arc::clone(&self.slot),
            pool: self.pool.clone(),
        }
    }
}
impl<T> Deref for Published<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
    }
}
impl<T> Drop for Published<T> {
    fn drop(&mut self) {
        if self.slot.readers.fetch_sub(1, Ordering::AcqRel) == 1 {
            if let Some(pool) = self.pool.upgrade() {
                // Temporarily remove pool ownership. With no raw Arc reader,
                // this handle is now unique and obsolete references can be
                // released immediately, instead of retained until the next loan.
                let cleanup = if pool.recycle.is_some() {
                    drop(
                        self.slot
                            .value
                            .take()
                            .expect("published slot owns its allocation"),
                    );
                    let cleanup = pool.recycle_unique(&mut self.value);
                    self.slot.value.store(Some(Arc::clone(&self.value)));
                    cleanup
                } else {
                    Ok(())
                };
                pool.free
                    .push(self.slot.index)
                    .expect("one final release per slot");
                if let Err(panic) = cleanup {
                    std::panic::resume_unwind(panic);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_pins_its_value_until_the_last_reader_releases_it() {
        let pool = ReusablePool::new(1, |_| 0u64);
        let mut value = pool.try_take().unwrap();
        *value = 42;
        let published = value.freeze();
        let reader = published.clone();
        assert!(pool.try_take().is_none());
        drop(published);
        assert!(pool.try_take().is_none());
        assert_eq!(*reader, 42);
        drop(reader);
        let mut reused = pool.try_take().expect("last reader must release the value");
        assert_eq!(*reused, 42);
        *reused = 99;
        assert_eq!(*reused.freeze(), 99);
    }

    #[test]
    fn warmed_publication_and_reuse_allocate_nothing() {
        let pool = ReusablePool::new(8, |_| 0u64);
        // Initialize allocator/thread-local metadata outside the measurement.
        drop(pool.try_take().unwrap().freeze());
        let info = allocation_counter::measure(|| {
            for expected in 0..4096u64 {
                let mut value = pool.try_take().unwrap();
                *value = expected;
                let published = value.freeze();
                let reader = published.clone();
                assert_eq!(*reader, expected);
                drop(published);
                assert_eq!(*reader, expected);
                drop(reader);
            }
        });
        assert_eq!(
            info.count_total, 0,
            "publication allocated instead of recycling: {info:?}"
        );
        assert_eq!(info.bytes_total, 0);
    }

    #[test]
    fn exhaustion_and_abort_preserve_the_bounded_capacity() {
        let pool = ReusablePool::new(2, |index| index);
        let first = pool.try_take().unwrap();
        let second = pool.try_take().unwrap();
        assert!(pool.try_take().is_none());
        drop(first);
        assert!(pool.try_take().is_some());
        drop(second);
        let first = pool.try_take().unwrap();
        let second = pool.try_take().unwrap();
        assert_ne!(*first, *second);
        assert!(pool.try_take().is_none());
    }
    #[test]
    fn concurrent_publication_reclaims_each_slot_exactly_once() {
        struct Record {
            identity: usize,
            generation: u64,
            bytes: [u8; 64],
        }
        let pool = ReusablePool::new(4, |identity| Record {
            identity,
            generation: 0,
            bytes: [0; 64],
        });
        let owners: Vec<_> = (0..4)
            .map(|_| std::sync::atomic::AtomicBool::new(false))
            .collect();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let pool = pool.clone();
                let owners = &owners;
                scope.spawn(move || {
                    for _ in 0..512 {
                        let deadline =
                            std::time::Instant::now() + std::time::Duration::from_secs(10);
                        let mut value = loop {
                            if let Some(value) = pool.try_take() {
                                break value;
                            }
                            assert!(
                                std::time::Instant::now() < deadline,
                                "reusable slots were lost"
                            );
                            std::thread::yield_now();
                        };
                        let identity = value.identity;
                        assert!(
                            !owners[identity].swap(true, Ordering::AcqRel),
                            "slot has two owners"
                        );
                        value.generation += 1;
                        let byte = value.generation as u8;
                        value.bytes.fill(byte);
                        let published = value.freeze();
                        let reader = published.clone();
                        drop(published);
                        assert_eq!(reader.identity, identity);
                        assert_eq!(reader.bytes, [byte; 64], "published data was overwritten");
                        owners[identity].store(false, Ordering::Release);
                        drop(reader);
                    }
                });
            }
        });
        // Hold every loan simultaneously: a count alone could conceal reuse
        // of the same allocation or loss of a different slot.
        let held: Vec<_> = (0..4).map(|_| pool.try_take().unwrap()).collect();
        let mut identities: Vec<_> = held.iter().map(|value| value.identity).collect();
        identities.sort_unstable();
        assert_eq!(identities, vec![0, 1, 2, 3]);
        assert!(pool.try_take().is_none());
    }

    #[test]
    fn snapshots_survive_pool_destruction() {
        let pool = ReusablePool::new(1, |_| 42u64);
        let snapshot = pool.try_take().unwrap().freeze();
        drop(pool);
        let other = snapshot.clone();
        drop(snapshot);
        assert_eq!(*other, 42);
    }

    #[test]
    fn empty_pool_does_not_grow_on_demand() {
        let pool = ReusablePool::new(0, |_| panic!("empty pool must not initialize values"));
        assert!(pool.try_take().is_none());
    }

    #[test]
    fn deferred_reclamation_scans_available_candidates_not_total_capacity() {
        let pool = ReusablePool::new(1024, |identity| identity);
        let mut snapshots: Vec<_> = (0..1024)
            .map(|_| pool.try_take().unwrap().freeze())
            .collect();
        let released = snapshots.pop().unwrap();
        // Models an ArcSwap root reader: a raw Arc still pins the allocation
        // after the counted pool handle itself has been released.
        let raw = Arc::clone(&released.value);
        let identity = *raw;
        drop(released);
        let before = pool.inner.probes.load(Ordering::Relaxed);
        assert!(
            pool.try_take().is_none(),
            "raw Arc reader must prevent mutable reuse"
        );
        let probes = pool.inner.probes.load(Ordering::Relaxed) - before;
        assert_eq!(
            probes, 1,
            "one deferred candidate must not cause a full-capacity scan"
        );
        assert_eq!(*raw, identity);
        drop(raw);
        assert_eq!(*pool.try_take().unwrap(), identity);
    }
    #[test]
    fn immutable_payloads_are_shared_without_allocating_or_copying() {
        let payload = Arc::new(vec![23u8; 64 * 1024]);
        let pool = ReusablePool::new(2, |_| None::<Arc<Vec<u8>>>);
        drop(pool.try_take().unwrap().freeze());
        let info = allocation_counter::measure(|| {
            for _ in 0..1024 {
                let mut node = pool.try_take().unwrap();
                *node = Some(Arc::clone(&payload));
                let published = node.freeze();
                let reader = published.clone();
                assert!(Arc::ptr_eq(reader.as_ref().unwrap(), &payload));
                assert_eq!(reader.as_ref().unwrap()[0], 23);
                drop(published);
                assert_eq!(reader.as_ref().unwrap().len(), 64 * 1024);
                drop(reader);
            }
        });
        assert_eq!((info.count_total, info.bytes_total), (0, 0));
    }
    #[test]
    fn retirement_releases_payloads_without_destroying_reusable_storage() {
        let pool = ReusablePool::with_recycle(1, |_| None::<Arc<Vec<u8>>>, |value| *value = None);
        let payload = Arc::new(vec![7; 64 * 1024]);
        let weak = Arc::downgrade(&payload);
        let mut value = pool.try_take().unwrap();
        *value = Some(payload);
        let published = value.freeze();
        let reader = published.clone();
        drop(published);
        assert!(
            weak.upgrade().is_some(),
            "active reader lost its immutable payload"
        );
        assert_eq!(reader.as_ref().unwrap()[0], 7);
        drop(reader);
        assert!(
            weak.upgrade().is_none(),
            "inactive metadata pinned an obsolete payload"
        );
        assert!(pool.try_take().unwrap().is_none());
    }

    /// Regression guard for policy cleanup; the original allocation red was
    /// warmed_publication_and_reuse_allocate_nothing against heap publication.
    #[test]
    fn retirement_cleanup_also_has_zero_warmed_allocations() {
        let payload = Arc::new(vec![23u8; 64 * 1024]);
        let pool = ReusablePool::with_recycle(4, |_| None::<Arc<Vec<u8>>>, |value| *value = None);
        drop(pool.try_take().unwrap().freeze());
        let info = allocation_counter::measure(|| {
            for _ in 0..4096 {
                let mut value = pool.try_take().unwrap();
                *value = Some(Arc::clone(&payload));
                let snapshot = value.freeze();
                assert!(Arc::ptr_eq(snapshot.as_ref().unwrap(), &payload));
                drop(snapshot);
            }
        });
        assert_eq!((info.count_total, info.bytes_total), (0, 0));
    }

    #[test]
    fn a_raw_arc_defers_cleanup_without_changing_published_data() {
        let pool = ReusablePool::with_recycle(1, |_| None::<Arc<Vec<u8>>>, |value| *value = None);
        let payload = Arc::new(vec![7; 64 * 1024]);
        let weak = Arc::downgrade(&payload);
        let mut value = pool.try_take().unwrap();
        *value = Some(payload);
        let published = value.freeze();
        let raw = Arc::clone(&published.value);
        drop(published);
        assert!(pool.try_take().is_none());
        assert_eq!(raw.as_ref().as_ref().unwrap()[0], 7);
        assert!(weak.upgrade().is_some());
        drop(raw);
        let recycled = pool.try_take().unwrap();
        assert!(recycled.is_none());
        assert!(weak.upgrade().is_none());
    }

    /// Regression guard for the unwind-safe cleanup path, written after the
    /// policy implementation; this is not the red that produced that policy.
    #[test]
    fn a_panicking_cleanup_does_not_lose_its_slot() {
        struct Value {
            panic_once: bool,
        }
        fn recycle(value: &mut Value) {
            if value.panic_once {
                value.panic_once = false;
                panic!("deliberate cleanup failure");
            }
        }
        let pool = ReusablePool::with_recycle(1, |_| Value { panic_once: false }, recycle);
        let mut value = pool.try_take().unwrap();
        value.panic_once = true;
        let published = value.freeze();
        let failed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(published)));
        assert!(failed.is_err());
        let recycled = pool
            .try_take()
            .expect("cleanup panic lost a preallocated slot");
        assert!(!recycled.panic_once);
        assert!(pool.try_take().is_none());
    }
}

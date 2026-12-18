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

//! Anonymous native arenas for immutable row-data chunks.
//! Correctness: exclusive write leases own disjoint blocks. Immutable leases
//! pin a block until the final reader releases it; mapping ownership and its
//! byte reservation outlive every lease. Only the raw slice boundary is unsafe.
//! Last revised: 2026-12-06.
//! Last changed: Implement mmap-backed arenas, reusable blocks and read leases.

use super::{Budget, Reservation};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

const MIN_BLOCK: usize = 4096;
const MAX_ARENA: usize = SLAB_ALIGNMENT;
const MAX_BLOCKS: usize = 512;
const CLASSES: usize = usize::BITS as usize;

use super::aligned::{Mapping, SLAB_ALIGNMENT};

struct Arena {
    // Do not dereference this owner after publication: all access is through
    // exclusive block ownership or immutable pinning, never a whole-map borrow.
    _mapping: Mapping,
    base: NonNull<u8>,
    class: usize,
    pins: Box<[AtomicUsize]>,
    in_use: AtomicUsize,
    pool: Weak<ArenaPool>,
    _charge: Reservation,
    mapped: Arc<AtomicUsize>,
    mapped_len: usize,
}

impl Drop for Arena {
    fn drop(&mut self) {
        self.mapped.fetch_sub(self.mapped_len, Ordering::Relaxed);
    }
}

// SAFETY: the mapping never moves or resizes. A FreeBlock is not Clone, and is
// moved exactly once into an exclusive WriteBuffer. Published ReadBuffers are
// immutable. The final read pin alone recycles the block. Distinct block
// ranges do not overlap. Arc ownership keeps the mapping alive for every view.
unsafe impl Send for Arena {}
// SAFETY: identical ownership invariant as Send; no shared mutable slice exists.
unsafe impl Sync for Arena {}

struct FreeBlock {
    arena: Arc<Arena>,
    slot: usize,
}

pub(super) struct ArenaPool {
    pub(super) budget: Arc<Budget>,
    mapped: Arc<AtomicUsize>,
    page_size: usize,
    classes: Box<[Mutex<Vec<FreeBlock>>]>,
}

pub(crate) struct WriteBuffer {
    block: Option<FreeBlock>,
    len: usize,
}

pub(crate) struct ReadBuffer {
    arena: Arc<Arena>,
    slot: usize,
    len: usize,
}

fn class_index(bytes: usize) -> usize {
    bytes.trailing_zeros() as usize
}

pub(super) fn native_page_size() -> std::io::Result<usize> {
    #[cfg(miri)]
    {
        Ok(4096)
    }
    #[cfg(all(unix, not(miri)))]
    {
        // SAFETY: sysconf has a scalar-only ABI: no allocation or Rust reference
        // crosses the FFI boundary, and checked conversion rejects invalid sizes.
        let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        usize::try_from(raw)
            .ok()
            .filter(|n| n.is_power_of_two())
            .ok_or_else(|| std::io::Error::other("invalid native page size"))
    }
    #[cfg(all(windows, not(miri)))]
    {
        Ok(65536)
    }
    #[cfg(not(any(unix, windows, miri)))]
    {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "native arenas unavailable",
        ))
    }
}

impl ArenaPool {
    fn with_page_size(bytes: u64, page_size: usize) -> Arc<Self> {
        assert!(page_size.is_power_of_two());
        Arc::new(Self {
            budget: Budget::new(bytes),
            mapped: Arc::new(AtomicUsize::new(0)),
            page_size,
            classes: (0..CLASSES).map(|_| Mutex::new(Vec::new())).collect(),
        })
    }

    pub(super) fn new(bytes: u64) -> std::io::Result<Arc<Self>> {
        Ok(Self::with_page_size(bytes, native_page_size()?))
    }

    pub(super) fn take(self: &Arc<Self>, len: usize) -> std::io::Result<Option<WriteBuffer>> {
        if len == 0 {
            return Ok(None);
        }
        let Some(class) = len.max(MIN_BLOCK).checked_next_power_of_two() else {
            return Ok(None);
        };
        if class as u64 > self.budget.capacity {
            return Ok(None);
        }
        let index = class_index(class);
        {
            let mut free = self.classes[index]
                .lock()
                .expect("arena free-list poisoned");
            if let Some(block) = free.pop() {
                block.arena.in_use.fetch_add(1, Ordering::Relaxed);
                debug_assert_eq!(block.arena.pins[block.slot].load(Ordering::Relaxed), 0);
                return Ok(Some(WriteBuffer {
                    block: Some(block),
                    len,
                }));
            }
        }
        // Never hold the allocation lock while eviction or an arena's drop runs.
        self.trim_idle();
        let available = self
            .budget
            .capacity
            .saturating_sub(self.budget.used.load(Ordering::Acquire));
        let available = available / self.page_size as u64 * self.page_size as u64;
        let blocks = (available / class as u64)
            .min(MAX_BLOCKS as u64)
            .min((MAX_ARENA / class).max(1) as u64) as usize;
        if blocks == 0 {
            return Ok(None);
        }
        let Some(bytes) = blocks
            .checked_mul(class)
            .and_then(|n| n.checked_add(self.page_size - 1))
            .map(|n| n / self.page_size * self.page_size)
        else {
            return Ok(None);
        };
        if bytes as u64 > available {
            return Ok(None);
        }
        let blocks = bytes / class;
        let Some(charge) = self.budget.reserve(bytes as u64) else {
            return Ok(None);
        };
        let mut map = Mapping::new(bytes)?;
        self.mapped.fetch_add(bytes, Ordering::Relaxed);
        let base = NonNull::new(map.as_mut_ptr()).expect("nonempty native arena");
        let arena = Arc::new(Arena {
            _mapping: map,
            base,
            class,
            pins: (0..blocks).map(|_| AtomicUsize::new(0)).collect(),
            in_use: AtomicUsize::new(1),
            pool: Arc::downgrade(self),
            _charge: charge,
            mapped: Arc::clone(&self.mapped),
            mapped_len: bytes,
        });
        {
            let mut free = self.classes[index]
                .lock()
                .expect("arena free-list poisoned");
            free.reserve(blocks);
            for slot in 1..blocks {
                free.push(FreeBlock {
                    arena: Arc::clone(&arena),
                    slot,
                });
            }
        }
        Ok(Some(WriteBuffer {
            block: Some(FreeBlock { arena, slot: 0 }),
            len,
        }))
    }

    fn recycle(&self, block: FreeBlock) {
        block.arena.in_use.fetch_sub(1, Ordering::Release);
        self.classes[class_index(block.arena.class)]
            .lock()
            .expect("arena free-list poisoned")
            .push(block);
    }

    pub(super) fn trim_idle(&self) {
        for class in &self.classes {
            class
                .lock()
                .expect("arena free-list poisoned")
                .retain(|block| block.arena.in_use.load(Ordering::Acquire) != 0);
        }
    }

    pub(super) fn mapped_bytes(&self) -> u64 {
        self.mapped.load(Ordering::Acquire) as u64
    }
}

impl AsMut<[u8]> for WriteBuffer {
    fn as_mut(&mut self) -> &mut [u8] {
        let block = self.block.as_ref().expect("exclusive unfrozen block");
        // SAFETY: this non-Clone write lease owns this disjoint block, with no
        // published read pins. Its Arc retains the initialized mapping. len is
        // checked against class at allocation; slot*class is within the arena.
        unsafe {
            std::slice::from_raw_parts_mut(
                block
                    .arena
                    .base
                    .as_ptr()
                    .add(block.slot * block.arena.class),
                self.len,
            )
        }
    }
}

impl WriteBuffer {
    pub(super) fn freeze(mut self, len: usize) -> ReadBuffer {
        assert!(len <= self.len, "freeze exceeds loaded block");
        let block = self.block.take().expect("exclusive unfrozen block");
        let previous = block.arena.pins[block.slot].swap(1, Ordering::Release);
        assert_eq!(
            previous, 0,
            "an allocated block cannot already have readers"
        );
        ReadBuffer {
            arena: block.arena,
            slot: block.slot,
            len,
        }
    }
}

impl Drop for WriteBuffer {
    fn drop(&mut self) {
        if let Some(block) = self.block.take() {
            if let Some(pool) = block.arena.pool.upgrade() {
                pool.recycle(block);
            }
        }
    }
}

impl AsRef<[u8]> for ReadBuffer {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: this read pin retains the arena and prevents reuse of its
        // block until the final pin drops. No writer can own this block now.
        // The immutable slice cannot outlive this lease's shared borrow.
        unsafe {
            std::slice::from_raw_parts(
                self.arena.base.as_ptr().add(self.slot * self.arena.class),
                self.len,
            )
        }
    }
}

impl ReadBuffer {
    pub(super) fn capacity(&self) -> usize {
        self.arena.class
    }
}

impl Clone for ReadBuffer {
    fn clone(&self) -> Self {
        self.arena.pins[self.slot]
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(1).filter(|v| *v <= isize::MAX as usize)
            })
            .expect("native read pin overflow");
        Self {
            arena: Arc::clone(&self.arena),
            slot: self.slot,
            len: self.len,
        }
    }
}

impl Drop for ReadBuffer {
    fn drop(&mut self) {
        if self.arena.pins[self.slot].fetch_sub(1, Ordering::AcqRel) == 1 {
            if let Some(pool) = self.arena.pool.upgrade() {
                pool.recycle(FreeBlock {
                    arena: Arc::clone(&self.arena),
                    slot: self.slot,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn resident_arena_large_slabs_are_two_mib_aligned() {
        let pool = ArenaPool::new(8 * 1024 * 1024).unwrap();
        let mut block = pool.take(2 * 1024 * 1024).unwrap().unwrap();
        assert_eq!(block.as_mut().as_ptr() as usize % (2 * 1024 * 1024), 0);
        assert!(pool.mapped_bytes() <= 8 * 1024 * 1024);
    }

    #[test]
    fn resident_arena_charges_native_page_rounding() {
        let too_small = ArenaPool::with_page_size(8192, 16384);
        assert!(
            too_small.take(4096).unwrap().is_none(),
            "cannot fit one native page"
        );
        let pool = ArenaPool::with_page_size(16384, 16384);
        let block = pool.take(4096).unwrap().expect("native page fits");
        assert_eq!(pool.mapped_bytes(), 16384);
        drop(block);
        pool.trim_idle();
        assert_eq!(pool.mapped_bytes(), 0);
    }

    #[test]
    fn resident_arena_reuses_backing_bytes_after_final_read_lease() {
        let block_size = native_page_size().unwrap().max(4096);
        let pool = ArenaPool::new((block_size * 2) as u64).unwrap();
        let mut writable = pool.take(block_size).unwrap().expect("native block");
        writable.as_mut().fill(0x71);
        let first = writable.freeze(block_size);
        let pointer = first.as_ref().as_ptr();
        let held = first.clone();
        assert_eq!(held.as_ref().as_ptr(), pointer);
        drop(first);
        assert!(held.as_ref().iter().all(|v| *v == 0x71));
        drop(held);
        let next = pool.take(block_size).unwrap().expect("recycled block");
        assert_eq!(next.freeze(block_size).as_ref().as_ptr(), pointer);
        pool.trim_idle();
        assert_eq!(pool.budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn resident_arena_pinned_blocks_cannot_be_reused_or_overcommit() {
        let block_size = native_page_size().unwrap().max(4096);
        let pool = ArenaPool::new((block_size * 2) as u64).unwrap();
        let mut a = pool.take(block_size).unwrap().expect("first block");
        a.as_mut().fill(0xaa);
        let a = a.freeze(block_size);
        let pinned = a.clone();
        let mut b = pool.take(block_size).unwrap().expect("second block");
        assert_ne!(a.as_ref().as_ptr(), b.as_mut().as_ptr());
        b.as_mut().fill(0xbb);
        let b = b.freeze(block_size);
        assert!(pool.take(block_size).unwrap().is_none());
        drop(a);
        assert!(pool.take(block_size).unwrap().is_none());
        assert!(pinned.as_ref().iter().all(|v| *v == 0xaa));
        let pointer = pinned.as_ref().as_ptr();
        drop(pinned);
        let c = pool.take(block_size).unwrap().expect("released block");
        assert_eq!(c.freeze(block_size).as_ref().as_ptr(), pointer);
        assert!(b.as_ref().iter().all(|v| *v == 0xbb));
    }

    #[test]
    fn resident_arena_mapping_stays_charged_if_pool_drops_before_reader() {
        let block_size = native_page_size().unwrap().max(4096);
        let pool = ArenaPool::new((block_size * 2) as u64).unwrap();
        let budget = Arc::clone(&pool.budget);
        let block = pool
            .take(block_size)
            .unwrap()
            .expect("mapped block")
            .freeze(block_size);
        assert_eq!(budget.used.load(Ordering::Acquire), (block_size * 2) as u64);
        pool.trim_idle();
        assert_eq!(budget.used.load(Ordering::Acquire), (block_size * 2) as u64);
        drop(pool);
        assert_eq!(budget.used.load(Ordering::Acquire), (block_size * 2) as u64);
        drop(block);
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn resident_arena_rejects_zero_oversize_and_overflow() {
        let block_size = native_page_size().unwrap().max(4096);
        let pool = ArenaPool::new((block_size * 2) as u64).unwrap();
        for len in [0, block_size * 2 + 1, usize::MAX] {
            assert!(pool.take(len).unwrap().is_none());
        }
        assert!(ArenaPool::new(0).unwrap().take(4096).unwrap().is_none());
    }
    #[test]
    fn resident_arena_abandoned_write_lease_recycles_without_publish() {
        let size = native_page_size().unwrap().max(4096);
        let pool = ArenaPool::new((size * 2) as u64).unwrap();
        let mut first = pool.take(size).unwrap().unwrap();
        let pointer = first.as_mut().as_ptr();
        drop(first);
        let mut second = pool.take(size).unwrap().unwrap();
        assert_eq!(pointer, second.as_mut().as_ptr());
    }

    #[test]
    fn resident_arena_pool_can_drop_before_outstanding_write_freezes() {
        let size = native_page_size().unwrap().max(4096);
        let pool = ArenaPool::new((size * 2) as u64).unwrap();
        let budget = Arc::clone(&pool.budget);
        let mut writable = pool.take(size).unwrap().unwrap();
        writable.as_mut().fill(0x39);
        drop(pool);
        let read = writable.freeze(size);
        assert!(read.as_ref().iter().all(|v| *v == 0x39));
        assert!(budget.used.load(Ordering::Acquire) > 0);
        drop(read);
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn resident_arena_concurrent_read_pins_and_trim_preserve_bytes() {
        let size = native_page_size().unwrap().max(4096);
        let pool = ArenaPool::new((size * 2) as u64).unwrap();
        let mut writable = pool.take(size).unwrap().unwrap();
        writable.as_mut().fill(0xab);
        let read = writable.freeze(size);
        let barrier = std::sync::Barrier::new(5);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let held = read.clone();
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for _ in 0..32 {
                        let transient = held.clone();
                        assert!(transient.as_ref().iter().all(|v| *v == 0xab));
                        std::thread::yield_now();
                    }
                });
            }
            barrier.wait();
            drop(read);
            for _ in 0..64 {
                let mut other = pool.take(size).unwrap().expect("one free block");
                other.as_mut().fill(0xcd);
                drop(other.freeze(size));
                pool.trim_idle();
            }
        });
        pool.trim_idle();
        assert_eq!(pool.mapped_bytes(), 0);
    }
}

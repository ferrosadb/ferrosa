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

//! A counting global allocator, for tests that assert how much a code path allocates.
//!
//! This lives outside `ferrosa-graph` because that crate is sealed with
//! `#![forbid(unsafe_code)]` — the seal is a ratchet on the production surface, and implementing
//! `GlobalAlloc` is unavoidably `unsafe`. Declaring the `#[global_allocator]` static is not unsafe, so
//! the sealed crate keeps the declaration and this crate keeps the impl.
//!
//! Dev-only: nothing in a release build depends on it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

thread_local! {
    static ALLOCATED: Cell<Option<usize>> = const { Cell::new(None) };
    static EVENTS: Cell<usize> = const { Cell::new(0) };
}

/// Forwards to [`System`] while recording the calls and bytes requested through the current thread.
pub struct CountingAllocator;

fn record(bytes: usize) {
    // `try_with`: an allocation while the thread's locals are torn down must not panic.
    let _ = EVENTS.try_with(|events| events.set(events.get() + 1));
    let _ = ALLOCATED.try_with(|count| {
        if let Some(previous) = count.get() {
            count.set(Some(previous.saturating_add(bytes)));
        }
    });
}

// SAFETY: every method forwards to `System` with the arguments it was given, and touches only
// thread-local state, so the allocator imposes no requirement beyond the one `System` already has.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(size);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// Runs `operation` and returns its result with the bytes allocated on this thread while it ran.
///
/// Not re-entrant: a nested call panics rather than reporting a number that would silently include
/// the outer measurement.
pub fn allocated_bytes<T>(operation: impl FnOnce() -> T) -> (T, usize) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            ALLOCATED.with(|count| count.set(None));
        }
    }
    ALLOCATED.with(|count| assert!(count.get().is_none(), "nested allocation guard"));
    let reset = Reset;
    ALLOCATED.with(|count| count.set(Some(0)));
    let result = operation();
    let bytes = ALLOCATED.with(|count| count.get().expect("guard is active"));
    drop(reset);
    (result, bytes)
}

/// Allocator calls (`alloc`, `alloc_zeroed`, `realloc`) the calling thread has made so far; the
/// difference between two readings is the cost of the code between them.
///
/// Use this, not a process-wide counter, for an exact bound on work done on one thread. libtest's
/// main thread still allocates after it has started the test's thread, and on a busy machine that
/// lands inside the measured code. Work handed to other threads is not counted here.
pub fn thread_allocations() -> usize {
    EVENTS.with(Cell::get)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hint::{black_box, spin_loop};
    use std::sync::atomic::{AtomicU8, Ordering};

    #[global_allocator]
    static GLOBAL: CountingAllocator = CountingAllocator;

    /// Another thread allocates while the window is open. The two threads hand over through an
    /// atomic only, so nothing on this thread allocates inside the window.
    #[test]
    fn another_threads_allocations_are_not_counted() {
        static STEP: AtomicU8 = AtomicU8::new(0);
        let other = std::thread::spawn(|| {
            while STEP.load(Ordering::Acquire) != 1 {
                spin_loop();
            }
            black_box(Vec::<u8>::with_capacity(64));
            STEP.store(2, Ordering::Release);
        });
        let before = thread_allocations();
        STEP.store(1, Ordering::Release);
        while STEP.load(Ordering::Acquire) != 2 {
            spin_loop();
        }
        let counted = thread_allocations() - before;
        other.join().expect("allocating thread");
        assert_eq!(counted, 0);
    }

    /// The control: a zero elsewhere cannot come from a counter that counts nothing.
    #[test]
    fn the_calling_threads_allocations_are_counted() {
        let before = thread_allocations();
        let mut grown = black_box(Vec::<u8>::with_capacity(64));
        grown.reserve_exact(4096);
        black_box(&grown);
        black_box(vec![0u8; 64]);
        assert_eq!(
            thread_allocations() - before,
            3,
            "alloc, realloc, alloc_zeroed"
        );
    }
}

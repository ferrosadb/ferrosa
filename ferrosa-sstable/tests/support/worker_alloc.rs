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

//! Allocation counter for tests whose code under test runs on several threads
//! (the pump's flusher, the compression pool), where a per-thread count
//! (`ferrosa_alloc_count`) would miss the workers. Included by `#[path]`, so
//! only the test binaries that measure install the allocator.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Counts every allocation in the process EXCEPT those made on the process's
/// main thread, which under `cargo test` belongs to libtest's coordinator and
/// never runs a test body, a pump producer, or a flusher.
///
/// libtest's coordinator allocates on its own schedule while tests run: 60 s
/// after a test is spawned it prints "test ... has been running for over 60
/// seconds" (`get_timed_out_tests` builds a `Vec<TestDesc>`,
/// `PrettyFormatter::write_timeout` formats the line), and it formats each
/// sibling test's result as it completes. On a loaded host those land inside a
/// measured window and fail the strict zero gate with allocations the pump never
/// made. Captured backtraces showed exactly that: 3 allocations / 758 bytes, all
/// on thread "main", under `test::run_tests`. Every measuring test calls
/// [`assert_measuring_off_main_thread`], so this exclusion can never hide an
/// allocation by the code under test.
struct CountingAllocator;

static ALLOC_EVENTS: AtomicUsize = AtomicUsize::new(0);
/// Bytes requested by the same threads.
pub static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Whether the calling thread is the process's initial thread.
#[cfg(target_vendor = "apple")]
fn is_process_main_thread() -> bool {
    // SAFETY: `pthread_main_np` takes no arguments, touches no caller memory,
    // and does not allocate.
    unsafe { libc::pthread_main_np() != 0 }
}

/// Whether the calling thread is the process's initial thread.
#[cfg(target_os = "linux")]
fn is_process_main_thread() -> bool {
    // SAFETY: `gettid` and `getpid` take no arguments, touch no caller memory,
    // and do not allocate. The initial thread's tid equals the pid.
    unsafe { libc::gettid() == libc::getpid() }
}

/// Without a way to name the main thread, exclude nothing: the gate stays
/// strict (and may see libtest's own allocations) rather than going blind.
#[cfg(not(any(target_vendor = "apple", target_os = "linux")))]
fn is_process_main_thread() -> bool {
    false
}

/// The main-thread exclusion is sound only while the code being measured runs
/// elsewhere. libtest runs every test body on a spawned thread, and the
/// pump's flusher and the tests' helper threads are spawned too, so this
/// holds. If a harness ever ran a body on the main thread, fail rather than
/// silently stop counting the producer.
pub fn assert_measuring_off_main_thread() {
    assert!(
        !is_process_main_thread(),
        "allocation-measuring test is running on the process main thread, whose \
         allocations CountingAllocator excludes; the measurement would miss the producer"
    );
}

fn count_allocation(bytes: usize) {
    if is_process_main_thread() {
        return;
    }
    ALLOC_EVENTS.fetch_add(1, Ordering::Relaxed);
    ALLOC_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_allocation(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

/// Allocations made so far by every thread but the main one.
pub fn alloc_events() -> usize {
    ALLOC_EVENTS.load(Ordering::Relaxed)
}

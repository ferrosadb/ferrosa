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

//! Successful decoded trie lookups must borrow node bytes without heap work.
use ferrosa_sstable::trie::walker::lookup_payload;
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};
struct Counter;
thread_local! { static ALLOCS: Cell<usize> = const { Cell::new(0) }; }
fn record() {
    let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
}
unsafe impl GlobalAlloc for Counter {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        record();
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        record();
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        record();
        unsafe { System.realloc(p, l, n) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static GLOBAL: Counter = Counter;
fn fixture(dense: bool) -> (Vec<u8>, u64, Vec<u8>) {
    let mut bytes = vec![0x01, 42];
    if dense {
        let root = bytes.len() as u64;
        bytes.extend_from_slice(&[0xb0, 0, 255]);
        for _ in 0..256 {
            bytes.extend_from_slice(&(root as u16).to_be_bytes());
        }
        (bytes, root, vec![123])
    } else {
        let mut root = 0;
        for _ in 0..16 {
            let pos = bytes.len() as u64;
            bytes.extend_from_slice(&[0x20, b'a', (pos - root) as u8]);
            root = pos;
        }
        (bytes, root, vec![b'a'; 16])
    }
}
#[test]
fn decoded_lookup_has_zero_allocations_for_dense_and_single_nodes() {
    for dense in [true, false] {
        let (bytes, root, key) = fixture(dense);
        assert_eq!(
            lookup_payload(&bytes, root, &key).unwrap(),
            Some((None, 42))
        );
        let before = ALLOCS.with(Cell::get);
        for _ in 0..1000 {
            assert_eq!(
                std::hint::black_box(lookup_payload(&bytes, root, &key).unwrap()),
                Some((None, 42))
            );
        }
        let count = ALLOCS.with(Cell::get) - before;
        eprintln!("dense={dense}: allocations/1000 lookups={count}");
        assert_eq!(count, 0, "lookup allocated with dense={dense}");
    }
}

#[cfg(feature = "test-support")]
#[test]
fn chunk_cache_reuses_entry_headers_and_hits_allocate_nothing() {
    use ferrosa_sstable::reader::ChunkCacheProbe;
    use std::sync::Arc;
    let bytes = Arc::new(vec![9u8; 128]);
    let cache = ChunkCacheProbe::new(128, 1024 * 1024);
    for key in 0..128 {
        cache.insert(key, Arc::clone(&bytes));
    }
    let before = ALLOCS.with(Cell::get);
    for key in 128..1128 {
        cache.insert(key, Arc::clone(&bytes));
    }
    let misses = ALLOCS.with(Cell::get) - before;
    eprintln!("cache miss allocations/1000={misses}");
    assert_eq!(misses, 0, "entry headers must be reused without allocation");
    let before = ALLOCS.with(Cell::get);
    for _ in 0..1000 {
        assert!(cache.get(1127).is_some());
    }
    assert_eq!(ALLOCS.with(Cell::get) - before, 0);
}

#[test]
fn mapped_and_positional_decoded_lookups_allocate_nothing_after_open() {
    use ferrosa_sstable::io::{FdCache, FileReadAt};
    use std::{num::NonZeroUsize, sync::Arc};
    let (bytes, root, key) = fixture(true);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture-Partitions.db");
    std::fs::write(&path, bytes).unwrap();
    let mapped = FileReadAt::open(&path).unwrap();
    let positional = FileReadAt::open_with_cache(
        &path,
        Arc::new(FdCache::with_capacity(NonZeroUsize::new(2).unwrap())),
    )
    .unwrap();
    for reader in [&mapped, &positional] {
        assert_eq!(
            lookup_payload(reader, root, &key).unwrap(),
            Some((None, 42))
        );
        let before = ALLOCS.with(Cell::get);
        for _ in 0..1000 {
            assert_eq!(
                std::hint::black_box(lookup_payload(reader, root, &key).unwrap()),
                Some((None, 42))
            );
        }
        assert_eq!(ALLOCS.with(Cell::get) - before, 0);
    }
}

#[cfg(feature = "test-support")]
#[test]
fn resident_native_chunk_hits_allocate_nothing_and_preserve_payload_pointer() {
    use ferrosa_sstable::ResidentCacheProbe;
    let cache = ResidentCacheProbe::new(8 * 1024 * 1024).unwrap();
    assert!(cache.load_pattern(7, 64 * 1024, 0x72).unwrap());
    let mut pointer = std::ptr::null();
    assert!(cache.with_hit(7, |bytes| {
        pointer = bytes.as_ptr();
    }));
    for _ in 0..100 {
        assert!(cache.with_hit(7, |bytes| {
            std::hint::black_box(bytes);
        }));
    }
    let before = ALLOCS.with(Cell::get);
    for _ in 0..10_000 {
        assert!(cache.with_hit(7, |bytes| {
            assert_eq!(bytes.as_ptr(), pointer);
            assert_eq!(bytes[0], 0x72);
            std::hint::black_box(bytes);
        }));
    }
    assert_eq!(
        ALLOCS.with(Cell::get) - before,
        0,
        "warm native hits allocate"
    );
    assert!(cache.mapped_bytes() <= 8 * 1024 * 1024);
}

#[cfg(feature = "test-support")]
#[test]
fn resident_radix_dense_and_sparse_hits_have_zero_allocations() {
    use ferrosa_sstable::ResidentCacheProbe;
    let cache = ResidentCacheProbe::new(64 * 1024 * 1024).unwrap();
    for key in 0..4096 {
        assert!(cache.load_pattern(key, 4096, key as u8).unwrap());
    }
    assert!(cache.load_pattern(usize::MAX, 4096, 0xaa).unwrap());
    // Prime ArcSwap's thread-local hazard slots before measuring steady state.
    assert!(cache.with_hit(usize::MAX, |_| {}));
    let before = ALLOCS.with(Cell::get);
    for n in 0..10_000 {
        let key = (n * 97) & 4095;
        assert!(cache.with_hit(key, |bytes| assert_eq!(bytes[0], key as u8)));
        assert!(cache.with_hit(usize::MAX, |bytes| assert_eq!(bytes[0], 0xaa)));
    }
    assert_eq!(ALLOCS.with(Cell::get) - before, 0);
}

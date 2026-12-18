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

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use ferrosa_sstable::{reader::ChunkCacheProbe, ResidentCacheProbe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{sync::Arc, time::Duration};

/// Counts heap allocations so a bench can report allocations per operation.
struct Counting;
static ALLOCS: AtomicU64 = AtomicU64::new(0);
// SAFETY: forwards every call to the system allocator unchanged.
unsafe impl std::alloc::GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: std::alloc::Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        // SAFETY: same contract as the caller's.
        unsafe { std::alloc::System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: std::alloc::Layout) {
        // SAFETY: `ptr` came from `System.alloc` with this layout.
        unsafe { std::alloc::System.dealloc(ptr, layout) }
    }
}
#[global_allocator]
static GLOBAL: Counting = Counting;

/// Allocations per call of `op`, averaged over `n` calls.
fn allocs_per_op(n: u64, mut op: impl FnMut()) -> f64 {
    let before = ALLOCS.load(Ordering::Relaxed);
    for _ in 0..n {
        op();
    }
    (ALLOCS.load(Ordering::Relaxed) - before) as f64 / n as f64
}

fn cache(c: &mut Criterion) {
    let bytes = Arc::new(vec![7u8; 64 * 1024]);
    let cache = ChunkCacheProbe::new(128, 9 * 1024 * 1024);
    for key in 0..128 {
        cache.insert(key, Arc::clone(&bytes));
    }
    let mut group = c.benchmark_group("legacy_chunk_cache");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group.bench_function("hit", |b| {
        b.iter(|| black_box(cache.get(black_box(64)).unwrap()))
    });
    let mut key = 128;
    group.bench_function("churn_128_entries", |b| {
        b.iter(|| {
            key += 1;
            black_box(cache.insert(black_box(key), Arc::clone(&bytes)))
        })
    });
    group.finish();
}
fn native(c: &mut Criterion) {
    let cache = ResidentCacheProbe::new(16 * 1024 * 1024).unwrap();
    assert!(cache.load_pattern(1, 64 * 1024, 7).unwrap());
    let mut group = c.benchmark_group("native_chunk_cache");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group.bench_function("hit", |b| {
        b.iter(|| {
            assert!(cache.with_hit(black_box(1), |bytes| {
                black_box(bytes);
            }));
        })
    });
    let hit_allocs = allocs_per_op(100_000, || {
        assert!(cache.with_hit(black_box(1), |bytes| {
            black_box(bytes);
        }));
    });
    eprintln!("native_chunk_cache/hit allocations_per_op={hit_allocs:.3}");
    // A cold miss with no concurrency: 16 KiB chunks (the lab's size) cycling
    // over 8,192 keys in a 16 MiB cache that holds ~1,000, so each load finds
    // its key evicted long ago and pays admission plus eviction.
    let cold_cache = ResidentCacheProbe::new(16 * 1024 * 1024).unwrap();
    let mut cold = 0usize;
    let mut next_cold = move || {
        cold = (cold + 1) & 8191;
        cold
    };
    // Allocations in steady state, measured on the same deterministic key
    // sequence for every build: warm 16,384 loads, then count 32,768.
    {
        let fresh = ResidentCacheProbe::new(16 * 1024 * 1024).unwrap();
        let mut key = 0usize;
        let mut load = || {
            key = (key + 1) & 8191;
            assert!(fresh.load_pattern(key, 16 * 1024, 3).unwrap());
        };
        for _ in 0..16_384 {
            load();
        }
        let steady = allocs_per_op(32_768, load);
        eprintln!("native_chunk_cache/cold_miss_16k steady_allocations_per_op={steady:.3}");
    }
    group.bench_function("cold_miss_16k", |b| {
        b.iter(|| {
            assert!(cold_cache
                .load_pattern(black_box(next_cold()), 16 * 1024, 3)
                .unwrap());
        })
    });
    let miss_allocs = allocs_per_op(20_000, || {
        assert!(cold_cache.load_pattern(next_cold(), 16 * 1024, 3).unwrap());
    });
    eprintln!("native_chunk_cache/cold_miss_16k allocations_per_op={miss_allocs:.3}");
    // The same cold miss through the reader's coalescing path.
    {
        let fresh = ResidentCacheProbe::new(16 * 1024 * 1024).unwrap();
        let mut key = 0usize;
        let mut load = || {
            key = (key + 1) & 8191;
            assert!(fresh.load_from_source(key, 16 * 1024).unwrap());
        };
        for _ in 0..16_384 {
            load();
        }
        let steady = allocs_per_op(32_768, load);
        eprintln!(
            "native_chunk_cache/cold_miss_16k_load_from steady_allocations_per_op={steady:.3}"
        );
    }
    let from_cache = ResidentCacheProbe::new(16 * 1024 * 1024).unwrap();
    let mut from_key = 0usize;
    group.bench_function("cold_miss_16k_load_from", |b| {
        b.iter(|| {
            from_key = (from_key + 1) & 8191;
            assert!(from_cache
                .load_from_source(black_box(from_key), 16 * 1024)
                .unwrap());
        })
    });
    group.finish();
    let dense = ResidentCacheProbe::new(64 * 1024 * 1024).unwrap();
    for key in 0..4096 {
        assert!(dense.load_pattern(key, 4096, key as u8).unwrap());
    }
    let mut group = c.benchmark_group("native_directory");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    let mut key = 0;
    group.bench_function("hit_4096", |b| {
        b.iter(|| {
            key = (key + 97) & 4095;
            assert!(dense.with_hit(black_box(key), |bytes| {
                black_box(bytes[0]);
            }));
        })
    });
    group.finish();
}
/// p50 and p99 of `samples`, in microseconds.
fn percentiles(mut samples: Vec<Duration>) -> (f64, f64) {
    samples.sort_unstable();
    let at = |q: f64| samples[((samples.len() - 1) as f64 * q).round() as usize];
    (at(0.50).as_secs_f64() * 1e6, at(0.99).as_secs_f64() * 1e6)
}

/// N threads miss at once, on one chunk and on N adjacent chunks, against a
/// device that takes 200 us per read; 100 rounds on fresh keys each. Prints
/// device reads per round and caller p50/p99.
fn concurrent_misses(_c: &mut Criterion) {
    const THREADS: usize = 16;
    const ROUNDS: usize = 100;
    const LEN: usize = 16 * 1024;
    let device = Duration::from_micros(200);
    type Probe<'a> = &'a dyn Fn(&ResidentCacheProbe, &[usize]) -> (u64, Vec<Duration>);
    let closure: Probe = &|p, keys| p.concurrent_misses(keys, LEN, device);
    let coalesced: Probe =
        &|p, keys| p.concurrent_misses_coalesced(keys, LEN, device, Duration::ZERO);
    let windowed: Probe =
        &|p, keys| p.concurrent_misses_coalesced(keys, LEN, device, Duration::from_micros(50));
    for (path, run) in [
        ("closure", closure),
        ("load_from", coalesced),
        ("load_from_window50us", windowed),
    ] {
        for shape in ["same_chunk", "adjacent_chunks"] {
            let probe = ResidentCacheProbe::new(512 * 1024 * 1024).unwrap();
            let (mut reads, mut latencies) = (0, Vec::new());
            for round in 0..ROUNDS {
                let base = round * 64;
                let keys: Vec<usize> = (0..THREADS)
                    .map(|i| {
                        if shape == "same_chunk" {
                            base
                        } else {
                            base + i
                        }
                    })
                    .collect();
                let (r, l) = run(&probe, &keys);
                reads += r;
                latencies.extend(l);
            }
            let (p50, p99) = percentiles(latencies);
            eprintln!(
                "concurrent_misses/{path}/{shape} threads={THREADS} device_reads_per_round={:.2} \
                 p50_us={p50:.0} p99_us={p99:.0}",
                reads as f64 / ROUNDS as f64
            );
        }
    }
}

criterion_group!(benches, cache, native, concurrent_misses);
criterion_main!(benches);

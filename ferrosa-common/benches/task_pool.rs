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

//! Measure actual named-admission lookup costs, including ad-hoc handles.
//! Allocation accounting is current-thread-only and replaces System allocator
//! in this benchmark binary; it is not production jemalloc/RSS accounting.
//! Last revised: 2026-12-03
//! Correctness: warmed lookups allocate zero and same-name budgets remain shared.
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use ferrosa_common::task_pool::{configure_blocking_capacity, TaskPool};
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

fn benchmarks(c: &mut Criterion) {
    const NAME: &str = "criterion-admission";
    configure_blocking_capacity(NAME, NonZeroUsize::new(16).unwrap()).unwrap();
    let pool = TaskPool::current(NAME);
    for _ in 0..32 {
        black_box(pool.blocking_stats());
    }
    #[cfg(feature = "sync-probe")]
    let locks_before = ferrosa_common::task_pool::registry_lock_stats();
    let allocations = allocation_counter::measure(|| {
        for _ in 0..4096 {
            black_box(TaskPool::current(NAME).blocking_stats());
        }
    });
    #[cfg(feature = "sync-probe")]
    {
        let after = ferrosa_common::task_pool::registry_lock_stats();
        let acquired = after.acquisitions - locks_before.acquisitions;
        let contended = after.contended - locks_before.contended;
        assert_eq!(acquired, 0, "warmed lookup acquired the registry mutex");
        assert_eq!(
            contended, 0,
            "warmed lookup contended on the registry mutex"
        );
        if let Ok(path) = std::env::var("FERROSA_BENCH_LOCKS") {
            std::fs::write(path, format!(
                "{{\"operations\":4096,\"registry_acquisitions\":{acquired},\"registry_contended\":{contended},\"acquire_ns\":{}}}\n",
                after.acquire_ns - locks_before.acquire_ns)).unwrap();
        }
    }
    // Prove that the instrument sees a live allocation, outside the measured
    // lookup scope; otherwise zero is a vacuous allocator reading.
    let control = allocation_counter::measure(|| {
        black_box(Box::new(black_box([7u8; 4096])));
    });
    assert!(control.count_total > 0 && control.bytes_total >= 4096);
    assert_eq!(
        allocations.count_total, 0,
        "warmed admission allocated: {allocations:?}"
    );
    if let Ok(path) = std::env::var("FERROSA_BENCH_ALLOCATIONS") {
        std::fs::write(path, format!(
            "{{\"operations\":4096,\"allocations\":{},\"allocated_bytes\":{},\"peak_live_bytes\":{},\"scope\":\"calling thread; System allocator\"}}\n",
            allocations.count_total, allocations.bytes_total, allocations.bytes_max)).unwrap();
    }
    let mut group = c.benchmark_group("task_pool");
    group.throughput(Throughput::Elements(1));
    group.bench_function("warm_lookup", |b| {
        b.iter(|| black_box(TaskPool::current(NAME).blocking_stats()))
    });
    group.throughput(Throughput::Elements(4));
    group.bench_function("parallel_lookup_4", |b| {
        b.iter_custom(|iterations| {
            // Thread creation and per-thread ArcSwap initialization happen before
            // timing. Each batch then measures four concurrent clients sharing one
            // name; compare against serial lookup to expose synchronization costs.
            let ready = Arc::new(Barrier::new(5));
            let go = Arc::new(Barrier::new(5));
            std::thread::scope(|scope| {
                for _ in 0..4 {
                    let ready = ready.clone();
                    let go = go.clone();
                    scope.spawn(move || {
                        for _ in 0..32 {
                            black_box(TaskPool::current(NAME).blocking_stats());
                        }
                        ready.wait();
                        go.wait();
                        for _ in 0..iterations {
                            black_box(TaskPool::current(NAME).blocking_stats());
                        }
                    });
                }
                ready.wait();
                let started = Instant::now();
                go.wait();
                // Scoped join includes worker termination; amortized across the
                // measured batch, never interpreted as an individual lock wait.
                started
            })
            .elapsed()
        })
    });
    group.finish();
}
criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(30)
        .warm_up_time(Duration::from_secs(1)).measurement_time(Duration::from_secs(3));
    targets = benchmarks
}
criterion_main!(benches);

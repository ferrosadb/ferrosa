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

//! The per-read prize of serving a resident mapped index range inline: one
//! 4 KiB read of a locked mapped index page, run on a tokio worker either
//! inline under a resident-only scope or through a `spawn_blocking` round trip
//! (the hop every mapped index read took before `index_residency`).
//!
//! Run: `cargo bench -p ferrosa-sstable --bench mapped_index_inline`.

use std::sync::Arc;
use std::time::Instant;

use criterion::{criterion_group, criterion_main, Criterion};
use ferrosa_common::read_scope::{resident_only, ReadBudget};
use ferrosa_sstable::io::{FileReadAt, ReadAt};

const READ_BYTES: usize = 4096;

fn read_once(reader: &FileReadAt) -> u8 {
    let mut buf = [0u8; READ_BYTES];
    reader.read_exact_at(&mut buf, 8192).expect("mapped read");
    buf[READ_BYTES - 1]
}

fn bench(c: &mut Criterion) {
    // Before any index is opened: force the mapping (no owned buffer).
    std::env::set_var("FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES", "0");
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("1-Partitions.db");
    std::fs::write(&path, vec![7u8; 1 << 20]).expect("write index");
    let reader = Arc::new(FileReadAt::open(&path).expect("open mapped index"));
    // One blocking read locks the pages; the inline read below must then pass.
    read_once(&reader);
    let (_, refused) = resident_only(ReadBudget::default(), || read_once(&reader));
    assert_eq!(
        refused, None,
        "the benchmark needs the range locked resident (is RLIMIT_MEMLOCK too low?)"
    );

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("runtime");
    let mut group = c.benchmark_group("mapped_index_4k_read_on_a_tokio_worker");
    {
        let reader = Arc::clone(&reader);
        group.bench_function("spawn_blocking_round_trip", |b| {
            b.iter_custom(|iters| {
                let reader = Arc::clone(&reader);
                runtime
                    .block_on(runtime.spawn(async move {
                        let start = Instant::now();
                        for _ in 0..iters {
                            let reader = Arc::clone(&reader);
                            let byte = tokio::task::spawn_blocking(move || read_once(&reader))
                                .await
                                .expect("blocking read");
                            std::hint::black_box(byte);
                        }
                        start.elapsed()
                    }))
                    .expect("bench task panicked")
            });
        });
    }
    {
        let reader = Arc::clone(&reader);
        group.bench_function("inline_resident_read", |b| {
            b.iter_custom(|iters| {
                let reader = Arc::clone(&reader);
                runtime
                    .block_on(runtime.spawn(async move {
                        let start = Instant::now();
                        for _ in 0..iters {
                            let (byte, refused) =
                                resident_only(ReadBudget::default(), || read_once(&reader));
                            assert!(refused.is_none());
                            std::hint::black_box(byte);
                        }
                        start.elapsed()
                    }))
                    .expect("bench task panicked")
            });
        });
    }
    group.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);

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

//! Warm-cache positional I/O: per-read descriptor resolution versus one session.
//! Correctness: All cases read identical offsets into one reusable stack buffer.
//! Last revised: 2026-12-04
//! Last changed: Add a std::fs control for bounded read-session overhead.
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use ferrosa_sstable::io::{FdCache, FileReadAt, ReadAt};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

fn positional_reads(c: &mut Criterion) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("benchmark-Data.db");
    std::fs::write(&path, [0x5au8; 4096]).unwrap();
    let cache = Arc::new(FdCache::with_capacity(NonZeroUsize::new(64).unwrap()));
    let reader = FileReadAt::open_with_cache(&path, cache).unwrap();
    let mut buf = [0u8; 8];
    reader.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(buf, [0x5a; 8]);
    let mut group = c.benchmark_group("positional_reads_16x8_warm");
    group.throughput(Throughput::Elements(16));
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group.sample_size(30);
    group.bench_function("per_read_descriptor_lookup", |b| {
        b.iter(|| {
            for i in 0..16 {
                black_box(
                    reader
                        .read_at(black_box(&mut buf), black_box(i * 8))
                        .unwrap(),
                );
            }
        })
    });
    group.bench_function("one_descriptor_session", |b| {
        b.iter(|| {
            reader
                .with_read_session(|session| {
                    for i in 0..16 {
                        black_box(session.read_at(black_box(&mut buf), black_box(i * 8))?);
                    }
                    Ok(())
                })
                .unwrap();
        })
    });
    #[cfg(unix)]
    {
        let file = std::fs::File::open(&path).unwrap();
        group.bench_function("std_file_read_at", |b| {
            b.iter(|| {
                for i in 0..16 {
                    black_box(
                        std::os::unix::fs::FileExt::read_at(
                            &file,
                            black_box(&mut buf),
                            black_box(i * 8),
                        )
                        .unwrap(),
                    );
                }
            })
        });
    }
    group.finish();
}
criterion_group!(benches, positional_reads);
criterion_main!(benches);

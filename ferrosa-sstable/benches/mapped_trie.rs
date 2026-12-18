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

//! Whole trie lookup with mapped indexes versus positional I/O on identical bytes.
//! Last revised: 2026-12-04
//! Correctness: Both readers must return the same independently constructed payload.
use criterion::{black_box, criterion_group, criterion_main, Criterion};
use ferrosa_sstable::{
    io::{FdCache, FileReadAt},
    trie::walker::{lookup, lookup_payload, LookupResult},
};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

fn mapped_trie(c: &mut Criterion) {
    let mut data = vec![0x01, 42];
    let mut root = 0;
    for _ in 0..16 {
        let pos = data.len() as u64;
        data.extend_from_slice(&[0x20, b'a', (pos - root) as u8]);
        root = pos;
    }
    data.resize(8192, 0);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bench-Partitions.db");
    std::fs::write(&path, data).unwrap();
    let mapped = FileReadAt::open(&path).unwrap();
    let positional = FileReadAt::open_with_cache(
        &path,
        Arc::new(FdCache::with_capacity(NonZeroUsize::new(64).unwrap())),
    )
    .unwrap();
    let key = [b'a'; 16];
    let expected = LookupResult::Found {
        payload_pb: 1,
        payload_bytes: vec![42],
    };
    assert_eq!(lookup(&mapped, root, &key).unwrap(), expected);
    assert_eq!(lookup(&positional, root, &key).unwrap(), expected);
    let mut group = c.benchmark_group("trie_lookup_16_hops");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group.bench_function("mapped", |b| {
        b.iter(|| black_box(lookup(black_box(&mapped), root, black_box(&key)).unwrap()))
    });
    group.bench_function("positional", |b| {
        b.iter(|| black_box(lookup(black_box(&positional), root, black_box(&key)).unwrap()))
    });
    group.finish();
    let mut dense = vec![0x01, 42, 0xb0, 0, 255];
    for _ in 0..256 {
        dense.extend_from_slice(&2u16.to_be_bytes());
    }
    let mut group = c.benchmark_group("decoded_trie_lookup");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    assert_eq!(lookup_payload(&dense, 2, &[123]).unwrap(), Some((None, 42)));
    group.bench_function("dense_256", |b| {
        b.iter(|| black_box(lookup_payload(black_box(&dense), 2, black_box(&[123])).unwrap()))
    });
    group.bench_function("single_16_hops", |b| {
        b.iter(|| black_box(lookup_payload(black_box(&mapped), root, black_box(&key)).unwrap()))
    });
    group.finish();
}
criterion_group!(benches, mapped_trie);
criterion_main!(benches);

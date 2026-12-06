use criterion::{black_box, criterion_group, criterion_main, Criterion};
use ferrosa_sstable::{reader::ChunkCacheProbe, ResidentCacheProbe};
use std::{sync::Arc, time::Duration};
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
criterion_group!(benches, cache, native);
criterion_main!(benches);

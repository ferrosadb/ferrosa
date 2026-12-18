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

//! Per-append CPU cost of the commit log, by format (t_30f20075).
//!
//! Each iteration is one single-row append through the engine's own placement
//! code (what the `write_entry` metric times: size, one CAS, encode, checksum,
//! publish), plus minting the id as the write path does:
//!
//! - `legacy`: big-endian entry, UUIDv4 id (the pre-D8 build);
//! - `v2`: fnf entry, UUIDv4 id, so the id is stored whole (the lab's
//!   a6cb51a6e build);
//! - `v2_d8`: fnf entry, structured id from `next_mutation_id`, stored through
//!   the section's prefix dictionary (PR #739);
//! - `legacy_d8`: legacy entry with the structured id (legacy on this branch).
//!
//! Two rows: the lab mean (9 B key, 150 B value) and the P0 fixture (10 B key,
//! 100 B value). Microbenchmarks only: one thread, no sync, no file I/O
//! (a full 64 MiB segment is replaced in memory).
use std::hint::black_box;
use std::sync::Arc;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use ferrosa_common::mutation_id::next_mutation_id;
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::commitlog::v2_bench_support::{AppendPieces, PiecesRow, SegmentAppender};
use ferrosa_storage::commitlog::CommitLogFormat;

const SEGMENT: usize = 64 << 20;
const KEYS: usize = 1024;

/// `KEYS` keys of `key_len` bytes and one row of a `value_len`-byte value.
fn workload(key_len: usize, value_len: usize) -> (Vec<DecoratedKey>, Arc<Row>, i64) {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after 1970")
        .as_micros() as i64;
    let keys = (0..KEYS)
        .map(|n| {
            let mut k = format!("{n:0width$}", width = key_len).into_bytes();
            k.truncate(key_len);
            DecoratedKey::new(PartitionKey::new(k))
        })
        .collect();
    let value: Vec<u8> = (0..value_len).map(|i| b'a' + (i % 26) as u8).collect();
    let row = Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(value, ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    });
    (keys, row, ts)
}

/// Ids handed to the appends, pre-minted so the append numbers exclude the
/// mint (measured on its own in `mint`): the v2 dictionary sees consecutive
/// counters, as from one coordinator.
const IDS: usize = 1 << 16;

fn bench_append(c: &mut Criterion) {
    let dir = tempfile::tempdir().expect("tempdir");
    let v4: Vec<[u8; 16]> = (0..IDS)
        .map(|_| uuid::Uuid::new_v4().into_bytes())
        .collect();
    let d8: Vec<[u8; 16]> = (0..IDS).map(|_| next_mutation_id()).collect();
    for (name, key_len, value_len) in [("lab_mean_9_150", 9, 150), ("fixture_10_100", 10, 100)] {
        let (keys, row, ts) = workload(key_len, value_len);
        let mut group = c.benchmark_group(format!("append/{name}"));
        group.throughput(Throughput::Elements(1));
        for (variant, format, ids, keyed) in [
            ("legacy", CommitLogFormat::Legacy, &v4, false),
            ("v2", CommitLogFormat::Fnf, &v4, false),
            ("v2_d8", CommitLogFormat::Fnf, &d8, false),
            ("v2_d8_keyed", CommitLogFormat::Fnf, &d8, true),
        ] {
            let mut appender =
                SegmentAppender::new(dir.path(), format, SEGMENT, "baselines", "keyvalue");
            if keyed {
                appender = appender.with_table_key();
            }
            let mut n = 0usize;
            group.bench_function(variant, |b| {
                b.iter(|| {
                    n = n.wrapping_add(1);
                    black_box(appender.append(ids[n % IDS], &keys[n % KEYS], &row, ts))
                })
            });
        }
        group.finish();
    }
}

/// The id each append mints: a UUIDv4 (OS entropy per id) against D8's
/// counter.
fn bench_mint(c: &mut Criterion) {
    let mut group = c.benchmark_group("mint");
    group.bench_function("uuid_v4", |b| {
        b.iter(|| black_box(uuid::Uuid::new_v4().into_bytes()))
    });
    group.bench_function("d8", |b| b.iter(|| black_box(next_mutation_id())));
    group.finish();
}

/// The entry checksum alone, per candidate (t_30f20075), on bodies the size of
/// the two rows' entries (176 B and 124 B totals less the 2-byte head), with
/// one bare hardware pass as the floor.
fn bench_entry_crc(c: &mut Criterion) {
    use ferrosa_storage::commitlog::v2_codec::entry_crc_variants as v;
    type Variant = fn(&[u8], &[u8]) -> (u8, u32);
    for body_len in [174usize, 122] {
        let body: Vec<u8> = (0..body_len).map(|i| (i * 31 + 7) as u8).collect();
        let len_bytes = [body_len as u8 | 0x80, (body_len >> 7) as u8];
        let mut group = c.benchmark_group(format!("entry_crc/{body_len}"));
        let variants: [(&str, Variant); 7] = [
            ("combine_before", v::combine),
            ("two_pass", v::two_pass),
            ("b_chain", v::chain),
            ("ab_chain_cached", v::chain_cached),
            ("b_chain_bitwise_mul", v::chain_bitwise),
            ("current_table_chain", v::current),
            ("table_chain_cached", v::table_cached),
        ];
        for (name, f) in variants {
            group.bench_function(name, |b| {
                b.iter(|| black_box(f(black_box(&len_bytes), black_box(&body))))
            });
        }
        group.bench_function("one_hw_pass", |b| {
            b.iter(|| black_box(crc32c::crc32c(black_box(&body))))
        });
        group.finish();
    }
}

/// The v2 append taken apart (t_30f20075): each piece alone, on the same rows
/// and D8 ids as `append`, to attribute the gap to legacy by component.
fn bench_pieces(c: &mut Criterion) {
    let d8: Vec<[u8; 16]> = (0..IDS).map(|_| next_mutation_id()).collect();
    let unstructured = [0u8; 16];
    for (name, key_len, value_len) in [("lab_mean_9_150", 9, 150), ("fixture_10_100", 10, 100)] {
        let (keys, row, ts) = workload(key_len, value_len);
        let mut p = AppendPieces::new("baselines", "keyvalue", &d8[0]);
        let mut group = c.benchmark_group(format!("pieces/{name}"));
        let mut n = 0usize;
        let next = |n: &mut usize| {
            *n = n.wrapping_add(1);
            PiecesRow {
                mutation_id: d8[*n % IDS],
                key: &keys[*n % KEYS],
                row: &row,
                timestamp: ts,
            }
        };
        let probe = next(&mut n);
        let staged_len = p.stage(&probe);
        group.bench_function("registry_by_name", |b| {
            b.iter(|| {
                black_box(p.placed_by_name(black_box(
                    &d8[{
                        n += 1;
                        n % IDS
                    }],
                )))
            })
        });
        group.bench_function("registry_by_name_table_only", |b| {
            b.iter(|| black_box(p.placed_by_name(black_box(&unstructured))))
        });
        group.bench_function("registry_by_key", |b| {
            b.iter(|| {
                black_box(p.placed_by_key(black_box(
                    &d8[{
                        n += 1;
                        n % IDS
                    }],
                )))
            })
        });
        group.bench_function("registry_by_key_table_only", |b| {
            b.iter(|| black_box(p.placed_by_key(black_box(&unstructured))))
        });
        group.bench_function("token_check", |b| {
            b.iter(|| {
                let r = next(&mut n);
                black_box(p.token_check(black_box(&r)))
            })
        });
        group.bench_function("stage_entry", |b| {
            b.iter(|| {
                let r = next(&mut n);
                black_box(p.stage(black_box(&r)))
            })
        });
        group.bench_function("body_varint", |b| {
            b.iter(|| {
                let r = next(&mut n);
                black_box(p.body_varint(black_box(&r)))
            })
        });
        group.bench_function("body_fixed_width", |b| {
            b.iter(|| {
                let r = next(&mut n);
                black_box(p.body_fixed(black_box(&r)))
            })
        });
        group.bench_function("stage_and_copy", |b| {
            b.iter(|| {
                let r = next(&mut n);
                black_box(p.stage_and_copy(black_box(&r)))
            })
        });
        group.bench_function("two_pass_in_place", |b| {
            b.iter(|| {
                let r = next(&mut n);
                black_box(p.in_place(black_box(&r)))
            })
        });
        group.bench_function("copy_only", |b| {
            b.iter(|| black_box(p.copy(black_box(staged_len))))
        });
        group.finish();
    }
}

criterion_group!(
    benches,
    bench_append,
    bench_mint,
    bench_entry_crc,
    bench_pieces
);
criterion_main!(benches);

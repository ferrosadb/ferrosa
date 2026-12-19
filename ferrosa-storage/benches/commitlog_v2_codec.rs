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

//! Commit log v2 (fnf framing) codec costs, step P1 of
//! `ferrosa-suite/specs/commitlog-fnf/project-plan.md`.
//!
//! - `section_crc/combine_3000`: the flusher's section checksum built from
//!   3,000 published entry checksums (decision D7), the lab's entries per sync,
//!   against `section_crc/rehash_3000`, one CRC32C pass over the same bytes,
//!   which D7 rules out because it re-reads the section.
//! - `encode/legacy` vs `encode/v2`: one lab KeyValue entry (10 B key, 100 B
//!   text value, fresh id), sized, encoded and checksummed as the write path
//!   does it. Legacy is `serialize_into` plus its two CRC32s; v2 is the
//!   varint encoding plus the check byte and the entry CRC32C the writer
//!   publishes to its slot.
//!
//! - `dictionary_decode/tables_{16,256,4096}`: decode a section of T tables
//!   and T entries and resolve each entry's table (review finding 5).
//! - `close_trailer/cached_T` vs `rebuild_T`: the dictionary work of one
//!   section close, against serializing the dictionary on every close
//!   (review finding 6).
//! - `registry_register/tables_{256,4096}`: register T tables into one
//!   segment's registry (t_e65eec83).
//!
//! Microbenchmarks only: no I/O, no concurrency.
use std::hint::black_box;
use std::sync::Arc;

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::commitlog::v2_bench_support::Registry;
use ferrosa_storage::commitlog::v2_codec::{self, EntryCrc, SectionCrc, SectionHead};
use ferrosa_storage::commitlog::v2_entry::EntryAt;
use ferrosa_storage::commitlog::{v2_entry, Mutation};

const ENTRIES_PER_SECTION: usize = 3_000;
const TS: i64 = 1_765_500_000_123_456;

fn lab_mutation(n: u32) -> Mutation {
    let key = format!("key{n:07}").into_bytes();
    let value: Vec<u8> = (0..100u8)
        .map(|i| b'a' + ((u32::from(i) + n) % 26) as u8)
        .collect();
    Mutation {
        layout: None,
        mutation_id: *uuid_like(n),
        keyspace: "baselines".into(),
        table: "keyvalue".into(),
        key: DecoratedKey::new(PartitionKey::new(key)),
        rows: smallvec::smallvec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(value, TS))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(TS),
        })],
        timestamp: TS,
    }
}

fn uuid_like(n: u32) -> &'static [u8; 16] {
    let mut id = [0x5Au8; 16];
    id[..4].copy_from_slice(&n.to_le_bytes());
    Box::leak(Box::new(id))
}

/// One section's worth of encoded lab entries and their published checksums.
fn section(base: i64) -> (Vec<u8>, Vec<EntryCrc>) {
    let mut bytes = Vec::new();
    let mut crcs = Vec::with_capacity(ENTRIES_PER_SECTION);
    for n in 0..ENTRIES_PER_SECTION as u32 {
        let m = lab_mutation(n);
        let size = v2_entry::encoded_size(&m, EntryAt::inline(0), base).expect("encodable");
        let start = bytes.len();
        bytes.resize(start + size.total, 0);
        crcs.push(v2_entry::encode_into(
            &mut bytes[start..],
            size,
            &m,
            EntryAt::inline(0),
            base,
        ));
    }
    (bytes, crcs)
}

fn bench_section_crc(c: &mut Criterion) {
    let base = TS - 1_000_000;
    let (bytes, crcs) = section(base);
    let head = SectionHead {
        ordinal: 1,
        segment_id: 42,
        base_ts: base,
        entries_len: bytes.len() as u32,
    };
    let trailer = [1u8, 0, 9, b'b', 8, b'k'];
    let mut group = c.benchmark_group("section_crc");
    group.throughput(Throughput::Elements(ENTRIES_PER_SECTION as u64));
    group.bench_function("combine_3000", |b| {
        b.iter(|| {
            let mut crc = SectionCrc::new(head);
            for e in black_box(&crcs) {
                crc.push(*e);
            }
            black_box(crc.finish(&trailer).expect("complete"))
        })
    });
    group.bench_function("rehash_3000", |b| {
        b.iter(|| black_box(crc32c::crc32c(black_box(&bytes))))
    });
    group.finish();
}

/// What `Segment::write_entry` does for one legacy entry.
fn legacy_entry(m: &Mutation, out: &mut [u8]) -> usize {
    let payload = m.serialized_size();
    let total = 12 + payload;
    let buf = &mut out[..total];
    let size = (payload as u32).to_be_bytes();
    buf[..4].copy_from_slice(&size);
    buf[4..8].copy_from_slice(&crc32fast::hash(&size).to_be_bytes());
    m.serialize_into(&mut buf[8..8 + payload]);
    let crc = crc32fast::hash(&buf[8..8 + payload]);
    buf[8 + payload..].copy_from_slice(&crc.to_be_bytes());
    total
}

fn bench_encode(c: &mut Criterion) {
    let m = lab_mutation(7);
    let base = TS - 1_000_000;
    let mut out = vec![0u8; 4096];
    let mut group = c.benchmark_group("encode");
    group.throughput(Throughput::Elements(1));
    group.bench_function("legacy", |b| {
        b.iter(|| black_box(legacy_entry(black_box(&m), &mut out)))
    });
    group.bench_function("v2", |b| {
        b.iter(|| {
            let m = black_box(&m);
            let size = v2_entry::encoded_size(m, EntryAt::inline(0), base).expect("encodable");
            black_box(v2_entry::encode_into(
                &mut out[..size.total],
                size,
                m,
                EntryAt::inline(0),
                base,
            ))
        })
    });
    group.finish();
}

/// One section of `t` tables (listed in reverse) and one entry per table.
fn many_table_section(t: u32) -> Vec<u8> {
    let names: Vec<(u32, Vec<u8>)> = (0..t)
        .rev()
        .map(|i| (i, format!("table{i}").into_bytes()))
        .collect();
    let tables: Vec<(u32, &[u8], &[u8])> = names
        .iter()
        .map(|(i, n)| (*i, &b"ks"[..], &n[..]))
        .collect();
    let base = TS - 1_000_000;
    let entries: Vec<_> = (0..t)
        .map(|i| {
            let m = lab_mutation(i);
            let size = v2_entry::encoded_size(&m, EntryAt::inline(i), base).expect("encodable");
            let mut bytes = vec![0u8; size.total];
            v2_entry::encode_into(&mut bytes, size, &m, EntryAt::inline(i), base);
            v2_codec::decode_entry(&bytes, base).expect("decodes").0
        })
        .collect();
    v2_codec::encode_section((1, 42, base), &tables, &[], &entries).expect("encodes")
}

/// Review finding 5: decoding a section and resolving each entry's table,
/// at several table counts. With a linear dictionary the per-table cost
/// grows with T; with the indexed one it stays flat.
fn bench_dictionary(c: &mut Criterion) {
    let mut group = c.benchmark_group("dictionary_decode");
    for t in [16u32, 256, 4096] {
        let bytes = many_table_section(t);
        group.throughput(Throughput::Elements(u64::from(t)));
        group.bench_function(format!("tables_{t}"), |b| {
            b.iter(|| {
                let (section, _) =
                    v2_codec::decode_frame(black_box(&bytes), 42, u32::MAX).expect("decodes");
                let resolved = section
                    .entries
                    .iter()
                    .filter(|(_, e)| section.table(e.table).is_some())
                    .count();
                black_box(resolved)
            })
        });
    }
    group.finish();
}

/// Review finding 6: the dictionary work of one section close at a fixed
/// registry size. `cached` is the close path (the snapshot's trailer);
/// `rebuild` serializes the whole dictionary, what every close did before.
fn bench_close_trailer(c: &mut Criterion) {
    let mut group = c.benchmark_group("close_trailer");
    for t in [16u32, 256, 4096] {
        let registry = Registry::with_tables(t);
        let names: Vec<Vec<u8>> = (0..t).map(|i| format!("t{i}").into_bytes()).collect();
        group.bench_function(format!("cached_{t}"), |b| {
            b.iter(|| black_box(registry.close_trailer_len()))
        });
        group.bench_function(format!("rebuild_{t}"), |b| {
            b.iter(|| {
                let tables: Vec<(u32, &[u8], &[u8])> = names
                    .iter()
                    .enumerate()
                    .map(|(i, n)| (i as u32, &b"ks"[..], &n[..]))
                    .collect();
                black_box(v2_codec::encode_trailer(&tables, &[]).len())
            })
        });
    }
    group.finish();
}

/// t_e65eec83: registering T tables into one segment's registry, from
/// empty. Per table it should stay flat as T grows.
fn bench_register(c: &mut Criterion) {
    let mut group = c.benchmark_group("registry_register");
    for t in [256u32, 4096] {
        group.throughput(Throughput::Elements(u64::from(t)));
        group.bench_function(format!("tables_{t}"), |b| {
            b.iter(|| black_box(Registry::with_tables(black_box(t))))
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_section_crc,
    bench_encode,
    bench_dictionary,
    bench_close_trailer,
    bench_register
);
criterion_main!(benches);

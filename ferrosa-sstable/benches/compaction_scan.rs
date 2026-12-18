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

//! Warm immutable input comparison; does not measure full compaction/publication.
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::{
    compression::Compression,
    io::FileReadAt,
    reader::{SSTableComponents, SSTableReader},
    statistics::SerializationHeader,
    types::{DeletionTime, LivenessInfo, Partition, Row},
    writer::{SSTableWriter, WriteOptions},
};
use std::{sync::Arc, time::Duration};

fn bench(c: &mut Criterion) {
    let dir = tempfile::tempdir().unwrap();
    let header = SerializationHeader {
        complex_collections: false,
        min_timestamp: 1_000_000,
        min_local_deletion_time: i32::MAX,
        min_ttl: 0,
        max_timestamp: i64::MAX,
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_types: vec![],
        static_columns: vec![],
        regular_columns: vec![(
            b"v".to_vec(),
            "org.apache.cassandra.db.marshal.BytesType".into(),
        )],
    };
    let mut random = 17u64;
    let mut partitions: Vec<_> = (0..256)
        .map(|i| {
            let value = (0..600)
                .map(|_| {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    random as u8
                })
                .collect::<Vec<_>>();
            Partition {
                key: DecoratedKey::new(PartitionKey::from(format!("key-{i}").as_bytes())),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![],
                    cells: vec![(0, CellValue::live(value, 1_000_000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1_000_000),
                })],
            }
        })
        .collect();
    partitions.sort_by(|a, b| a.key.cmp(&b.key));
    let mut writer = SSTableWriter::new(
        WriteOptions {
            compression: Some(Compression::Lz4),
            chunk_size: 16 * 1024,
            bloom_fp_chance: 0.01,
            verify_output: true,
            format: Default::default(),
            output_cache: ferrosa_sstable::OutputCache::Plain,
        },
        header,
    );
    for p in &partitions {
        writer.add_partition(p).unwrap();
    }
    let out = writer.finish().unwrap();
    for (name, bytes) in [
        ("Data.db", &out.data),
        ("Partitions.db", &out.partitions),
        ("Rows.db", &out.rows),
    ] {
        std::fs::write(dir.path().join(name), bytes).unwrap();
    }
    let reader = SSTableReader::open(SSTableComponents {
        data: FileReadAt::open(dir.path().join("Data.db")).unwrap(),
        partitions: FileReadAt::open(dir.path().join("Partitions.db")).unwrap(),
        rows: FileReadAt::open(dir.path().join("Rows.db")).unwrap(),
        filter: out.filter,
        compression_info: out.compression_info,
        statistics: out.statistics,
    })
    .unwrap();
    for p in &partitions {
        assert_eq!(reader.get_partition(&p.key).unwrap().as_ref(), Some(p));
    }
    let mut group = c.benchmark_group("warm_compaction_input");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group.throughput(Throughput::Bytes(256 * 600));
    for resident_first in [false, true] {
        group.bench_function(
            if resident_first {
                "resident_first"
            } else {
                "scan_without_resident_reuse"
            },
            |b| {
                b.iter(|| {
                    let mut iter = if resident_first {
                        reader.compaction_scan_iter(64 * 1024)
                    } else {
                        reader.scan_iter()
                    }
                    .unwrap();
                    let mut rows = 0;
                    while let Some(p) = iter.next_partition().unwrap() {
                        rows += p.rows.len();
                        black_box(p);
                    }
                    assert_eq!(rows, 256);
                })
            },
        );
    }
    group.finish();
}
criterion_group!(benches, bench);
criterion_main!(benches);

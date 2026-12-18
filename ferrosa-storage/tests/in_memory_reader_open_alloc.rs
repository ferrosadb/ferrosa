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

//! Opening a pooled reader on an in-memory generation shares its component
//! bytes: what an open allocates does not depend on how large the rows are.
//!
//! `InMemoryFlushTarget` retains each generation's components so the bounded
//! reader pool can open them again after an eviction. Every open used to copy
//! Data.db, Partitions.db and Rows.db, so each pool miss cost the whole SSTable.

#[path = "support/thread_alloc.rs"]
mod thread_alloc;

use std::path::Path;

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::reader::SSTableReader;
use ferrosa_sstable::statistics::SerializationHeader;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_sstable::writer::{SSTableWriter, WriteOptions};
use ferrosa_storage::flush::{FlushTarget, InMemoryFlushTarget};

const ROWS: usize = 256;

fn key(index: usize) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::from(format!("key-{index:05}").as_bytes()))
}

fn payload(index: usize, bytes: usize) -> Vec<u8> {
    vec![(index % 251) as u8; bytes]
}

/// One generation of [`ROWS`] single-row partitions, each row `bytes` wide.
/// Returns the target and the Data.db size.
fn target_with(bytes: usize) -> (InMemoryFlushTarget, usize) {
    let mut partitions: Vec<Partition> = (0..ROWS)
        .map(|index| Partition {
            key: key(index),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![std::sync::Arc::new(Row {
                clustering: Vec::new(),
                cells: vec![(0, CellValue::live(payload(index, bytes), 1_000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1_000),
            })],
        })
        .collect();
    partitions.sort_by(|a, b| a.key.cmp(&b.key));
    let header = SerializationHeader {
        min_timestamp: 0,
        max_timestamp: 1_000,
        min_ttl: 0,
        min_local_deletion_time: 0,
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_types: vec![],
        static_columns: vec![],
        regular_columns: vec![(
            b"value".to_vec(),
            "org.apache.cassandra.db.marshal.BytesType".into(),
        )],
        complex_collections: Default::default(),
    };
    let options = WriteOptions {
        compression: None,
        ..WriteOptions::default()
    };
    let mut writer = SSTableWriter::new(options, header);
    for partition in &partitions {
        writer.add_partition(partition).unwrap();
    }
    let output = writer.finish().unwrap();
    let data_bytes = output.data.len();
    let target = InMemoryFlushTarget::new();
    target.flush(output).unwrap();
    (target, data_bytes)
}

fn open(
    target: &InMemoryFlushTarget,
) -> SSTableReader<<InMemoryFlushTarget as FlushTarget>::Reader> {
    target.open_reader(Path::new(""), 1).unwrap()
}

#[test]
fn opening_a_reader_does_not_copy_the_generation() {
    let mut opened = Vec::new();
    for bytes in [64usize, 1024, 16 * 1024] {
        let (target, data_bytes) = target_with(bytes);
        assert!(data_bytes >= ROWS * bytes, "fixture must hold the payloads");
        let (reader, allocated) = thread_alloc::allocated_bytes(|| open(&target));
        // A second open is independent of the first and reads the same rows.
        let again = open(&target);
        for index in [0, ROWS / 2, ROWS - 1] {
            for reader in [&reader, &again] {
                let partition = reader
                    .get_partition(&key(index))
                    .unwrap()
                    .expect("row is present");
                assert_eq!(partition.rows.len(), 1);
                assert_eq!(
                    partition.rows[0].cells[0].1.value.as_deref(),
                    Some(payload(index, bytes).as_slice())
                );
            }
        }
        println!("payload {bytes}: Data.db {data_bytes}, open allocated {allocated}");
        opened.push((bytes, data_bytes, allocated));
    }
    let (_, _, smallest) = opened[0];
    for (bytes, data_bytes, allocated) in &opened[1..] {
        assert!(
            *allocated < smallest + 4096,
            "an open of {bytes}-byte rows ({data_bytes} bytes of Data.db) allocated \
             {allocated} bytes against {smallest} for 64-byte rows: it copied the generation"
        );
    }
}

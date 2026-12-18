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

//! Actual point-read path with live data and a persisted table-deletion marker.
use criterion::{black_box, criterion_group, criterion_main, Criterion};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::{
    types::{DeletionTime, LivenessInfo, Row},
    writer::WriteOptions,
};
use ferrosa_storage::{
    flush::InMemoryFlushTarget,
    store::TableStore,
    table_tombstone::{table_tombstone_key, table_tombstone_row},
};
use std::{sync::Arc, time::Duration};
fn bench(c: &mut Criterion) {
    let schema = TableSchema {
        keyspace: "bench".into(),
        table: "point_read".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "v".into(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        }],
        extensions: Default::default(),
    };
    let store = TableStore::new(
        schema,
        InMemoryFlushTarget::new(),
        WriteOptions {
            compression: None,
            ..WriteOptions::default()
        },
    );
    store
        .write(
            &table_tombstone_key(),
            Arc::new(table_tombstone_row(200, 1_700_000_000)),
        )
        .unwrap();
    store.flush().unwrap();
    let key = DecoratedKey::new(PartitionKey::new(b"key".to_vec()));
    store
        .write(
            &key,
            Arc::new(Row {
                clustering: vec![],
                cells: vec![(0, CellValue::live(b"after".to_vec(), 300))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(300),
            }),
        )
        .unwrap();
    assert_eq!(
        store
            .read_limited_rows(&key, 1)
            .unwrap()
            .unwrap()
            .rows
            .len(),
        1
    );
    let mut group = c.benchmark_group("point_read_persisted_table_tombstone");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group.bench_function("active_row_one_persisted_marker", |b| {
        b.iter(|| black_box(store.read_limited_rows(black_box(&key), 1).unwrap()))
    });
    group.finish();
}
criterion_group!(benches, bench);
criterion_main!(benches);

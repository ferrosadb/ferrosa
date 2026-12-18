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

//! Reading a range of a memtable partition costs the range's rows, however many
//! rows the partition holds (t_321e923b).

#[path = "support/thread_alloc.rs"]
mod thread_alloc;

use std::num::NonZeroUsize;
use std::sync::Arc;

use ferrosa_common::schema::ColumnDefinition;
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, RowBound, RowRange, TableSchema};
use ferrosa_sstable::reader::RowDirection;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::{Memtable, ShardedBTreeMemtable, SkipListMemtable};
use thread_alloc::allocated_bytes;

fn column(name: &str, type_name: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.into(),
        type_name: format!("org.apache.cassandra.db.marshal.{type_name}"),
    }
}

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "ks".into(),
        table: "t".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![column("ck", "Int32Type")],
        static_columns: vec![],
        regular_columns: vec![column("v", "UTF8Type")],
        extensions: Default::default(),
    }
}

/// Bytes allocated to read the 20 rows in the middle of a partition of `rows`.
fn cost(memtable: &dyn Memtable, rows: i32, direction: RowDirection) -> usize {
    let key = DecoratedKey::new(PartitionKey::from(b"k".as_slice()));
    let schema = schema();
    for ck in 0..rows {
        let row = Row {
            clustering: ck.to_be_bytes().to_vec(),
            cells: vec![(0, CellValue::live(format!("v{ck}").into_bytes(), 1_000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1_000),
        };
        memtable.put(&key, Arc::new(row), &schema).unwrap();
    }
    let start = rows / 2;
    let range = RowRange {
        start: Some(RowBound::Before(start.to_be_bytes().to_vec())),
        end: Some(RowBound::Before((start + 20).to_be_bytes().to_vec())),
    };
    let (slice, allocated) = allocated_bytes(|| {
        memtable
            .read_range(&key, &range, direction, NonZeroUsize::MAX)
            .unwrap()
            .expect("the partition exists")
    });
    let mut want: Vec<Vec<u8>> = (start..start + 20)
        .map(|ck| ck.to_be_bytes().to_vec())
        .collect();
    if direction == RowDirection::Descending {
        want.reverse();
    }
    let got: Vec<Vec<u8>> = slice
        .partition
        .rows
        .iter()
        .map(|row| row.clustering.clone())
        .collect();
    assert_eq!(got, want);
    assert!(slice.complete);
    allocated
}

#[test]
fn a_range_costs_its_rows_whatever_the_partition_holds() {
    let backings: [fn() -> Box<dyn Memtable>; 2] = [
        || Box::new(ShardedBTreeMemtable::with_default_shards()),
        || Box::new(SkipListMemtable::new()),
    ];
    for (name, new) in ["sharded", "skiplist"].into_iter().zip(backings) {
        for direction in [RowDirection::Ascending, RowDirection::Descending] {
            let small = cost(&*new(), 1_000, direction);
            let large = cost(&*new(), 10_000, direction);
            eprintln!("{name} {direction:?}: {small} B of 1000 rows, {large} B of 10000");
            assert!(
                large < small * 3 / 2,
                "{name} {direction:?}: 20 rows allocated {small} B in 1,000 rows \
                 and {large} B in 10,000"
            );
        }
    }
}

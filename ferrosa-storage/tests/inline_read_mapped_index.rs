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

//! A point read whose SSTable index is a demand-paged mapping (an index over
//! the 16 MiB buffer limit in production; forced here with a buffer limit of
//! 0) runs inline once a blocking read has locked the index pages it needs.
//!
//! Its own process: the buffer limit is a process-wide environment setting,
//! and every SSTable this binary opens must be mapped.
//!
//! RED as written against the unmodified engine: the second read is refused
//! with `index_mapped`, so `InlineRead::Done` never comes back. It fails on
//! the gate's behaviour, not on a missing symbol.

use std::sync::Arc;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::read_scope::ReadRefusal;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::Token;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::engine::{InlineRead, PointRead};
use ferrosa_storage::{StorageEngine, StorageEngineConfig, TableId};

const INDEX_BUFFER_MAX_ENV: &str = "FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES";

fn table() -> TableId {
    TableId::new("ks", "tbl")
}

fn key(n: u8) -> DecoratedKey {
    DecoratedKey {
        token: Token(i64::from(n)),
        key: PartitionKey::new(vec![b'k', n]),
    }
}

fn engine(dir: &std::path::Path) -> StorageEngine {
    let engine = StorageEngine::new(StorageEngineConfig::test_config(dir), None).expect("engine");
    engine
        .register_table(TableSchema {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        })
        .expect("register table");
    engine
}

fn write(engine: &StorageEngine, n: u8, value: &[u8], ts: i64) {
    let row = Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(value.to_vec(), ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    });
    engine.write(&table(), &key(n), row, ts).expect("write");
}

const SHAPE: PointRead<'static> = PointRead::Prefix { row_limit: 0 };

#[test]
fn a_mapped_index_point_read_runs_inline_after_one_blocking_read() {
    // Set before any SSTable is opened, and never changed: this binary holds
    // one test, so no other thread reads the environment concurrently.
    std::env::set_var(INDEX_BUFFER_MAX_ENV, "0");
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    for n in 1..=4 {
        write(&engine, n, b"flushed", 1000);
    }
    engine.flush(&table()).expect("flush");

    // One blocking read touches the index pages and the data chunk.
    let blocking = engine.read_point(&table(), &key(3), SHAPE).unwrap();
    assert!(blocking.is_some(), "the flushed row");

    match engine.try_read_inline(&table(), &key(3), SHAPE).unwrap() {
        InlineRead::Done(partition) => {
            assert_eq!(format!("{partition:?}"), format!("{blocking:?}"));
        }
        InlineRead::NeedsBlockingThread { reason } => panic!(
            "a point read whose mapped index pages a blocking read already locked \
             must run inline, got a refusal: {}",
            reason.name()
        ),
    }

    // The refusal this replaces must not be the reason for any other key
    // that a blocking read has touched.
    let other = engine.read_point(&table(), &key(1), SHAPE).unwrap();
    match engine.try_read_inline(&table(), &key(1), SHAPE).unwrap() {
        InlineRead::Done(partition) => assert_eq!(format!("{partition:?}"), format!("{other:?}")),
        InlineRead::NeedsBlockingThread { reason } => {
            assert_ne!(
                reason,
                ReadRefusal::IndexMapped,
                "key 1 after a blocking read"
            );
            panic!("unexpected refusal for key 1: {}", reason.name());
        }
    }
}

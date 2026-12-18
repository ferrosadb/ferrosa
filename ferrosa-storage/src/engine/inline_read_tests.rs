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

//! Tests for [`StorageEngine::try_read_inline`]: what it returns when
//! everything is in memory, and every case where it must stop without
//! touching the disk and without blaming an SSTable.

use super::*;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::PartitionKey;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::Token;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo};

fn engine(dir: &std::path::Path) -> Arc<StorageEngine> {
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
    Arc::new(engine)
}

fn table() -> TableId {
    TableId::new("ks", "tbl")
}

fn key(n: u8) -> DecoratedKey {
    DecoratedKey {
        token: Token(i64::from(n)),
        key: PartitionKey::new(vec![b'k', n]),
    }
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

const SHAPES: [PointRead<'static>; 4] = [
    PointRead::Prefix { row_limit: 0 },
    PointRead::Prefix { row_limit: 1 },
    PointRead::Row { clustering: &[] },
    PointRead::After {
        start_clustering: &[],
        row_limit: 1,
    },
];

fn done(outcome: InlineRead) -> Option<Partition> {
    match outcome {
        InlineRead::Done(partition) => partition,
        InlineRead::NeedsBlockingThread { reason } => {
            panic!(
                "expected an inline result, got a refusal: {}",
                reason.name()
            )
        }
    }
}

fn refusal(outcome: InlineRead) -> ReadRefusal {
    match outcome {
        InlineRead::NeedsBlockingThread { reason } => reason,
        InlineRead::Done(partition) => {
            panic!("expected a refusal, the read completed inline: {partition:?}")
        }
    }
}

/// Everything a refusal must leave untouched.
#[derive(Debug, PartialEq, Eq)]
struct Blame {
    read_errors: u64,
    quarantined: Vec<String>,
    open_failures: u64,
    known_missing: usize,
}

fn blame(engine: &StorageEngine) -> Blame {
    let state = engine.table_state(&table()).expect("table registered");
    Blame {
        read_errors: engine.sstable_read_errors(&table()),
        quarantined: engine.table_quarantined_sstable_gens(&table()),
        open_failures: state.store.missing_sstable_open_failures(),
        known_missing: state.store.known_missing_sstables_for_test(),
    }
}

fn evict_every_pooled_reader(engine: &StorageEngine, dir: &std::path::Path) {
    let table_dir = dir.join("sstables").join(table().to_string());
    let gens = StorageEngine::list_generations_in_dir(&table_dir);
    assert!(!gens.is_empty(), "test setup: a flushed generation on disk");
    for gen in gens {
        engine.evict_pooled_reader_for_test(&table(), gen);
    }
}

/// Keys 1..=6 over two SSTables and the memtable: 1,2 only in the older
/// SSTable; 3,4 overwritten in the newer one; 5 overwritten in the memtable;
/// 6 only in the memtable; 7 nowhere.
fn layered(dir: &std::path::Path) -> Arc<StorageEngine> {
    let engine = engine(dir);
    for n in 1..=5 {
        write(&engine, n, b"first", 1000);
    }
    engine.flush(&table()).expect("flush 1");
    for n in 3..=4 {
        write(&engine, n, b"second", 2000);
    }
    engine.flush(&table()).expect("flush 2");
    write(&engine, 5, b"third", 3000);
    write(&engine, 6, b"only-memtable", 3000);
    engine
}

#[test]
fn a_memtable_read_completes_inline_with_the_blocking_result() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    write(&engine, 1, b"value", 1000);

    for shape in SHAPES {
        let blocking = engine.read_point(&table(), &key(1), shape).unwrap();
        let inline = done(engine.try_read_inline(&table(), &key(1), shape).unwrap());
        assert_eq!(format!("{inline:?}"), format!("{blocking:?}"), "{shape:?}");
    }
    assert!(done(
        engine
            .try_read_inline(&table(), &key(1), SHAPES[0])
            .unwrap()
    )
    .is_some());
}

#[test]
fn an_unknown_table_or_absent_key_completes_inline_as_none() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());

    let missing_table = TableId::new("ks", "missing");
    assert!(done(
        engine
            .try_read_inline(&missing_table, &key(1), SHAPES[0])
            .unwrap()
    )
    .is_none());
    assert!(done(
        engine
            .try_read_inline(&table(), &key(9), SHAPES[0])
            .unwrap()
    )
    .is_none());
}

/// Differential check: with readers pooled and chunks cached, every key and
/// shape completes inline and equals the blocking read.
#[test]
fn warm_sstable_reads_complete_inline_and_equal_the_blocking_read() {
    let dir = tempfile::tempdir().unwrap();
    let engine = layered(dir.path());
    assert!(
        engine.sstable_count(&table()) >= 2,
        "test setup: two SSTables"
    );

    for n in 1..=7 {
        for shape in SHAPES {
            // The blocking read loads whatever this key and shape need.
            let blocking = engine.read_point(&table(), &key(n), shape).unwrap();
            let inline = done(engine.try_read_inline(&table(), &key(n), shape).unwrap());
            assert_eq!(
                format!("{inline:?}"),
                format!("{blocking:?}"),
                "key {n}, {shape:?}"
            );
        }
    }
    // The comparison above is not vacuous: values come from all three layers.
    let written_at = |n: u8| {
        let partition = done(
            engine
                .try_read_inline(&table(), &key(n), SHAPES[0])
                .unwrap(),
        )
        .unwrap_or_else(|| panic!("key {n} is present"));
        partition.rows[0].cells[0].1.timestamp
    };
    assert_eq!(written_at(1), 1000, "older SSTable");
    assert_eq!(written_at(3), 2000, "newer SSTable wins");
    assert_eq!(written_at(5), 3000, "memtable wins");
    assert_eq!(written_at(6), 3000, "memtable only");
    assert!(done(
        engine
            .try_read_inline(&table(), &key(7), SHAPES[0])
            .unwrap()
    )
    .is_none());
    assert!(!ferrosa_common::read_scope::active());
}

/// Negative control: a chunk that was never read is not in the cache, so the
/// read stops before the disk; after one blocking read it completes inline.
#[test]
fn a_cold_chunk_refuses_then_completes_once_the_blocking_read_loaded_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    // The subject is a cold chunk: keep the new generation out of the cache.
    engine.set_sstable_warm_enabled(&table(), false).unwrap();
    write(&engine, 1, b"value", 1000);
    engine.flush(&table()).expect("flush");
    let before = blame(&engine);

    let reason = refusal(
        engine
            .try_read_inline(&table(), &key(1), SHAPES[0])
            .unwrap(),
    );
    assert_eq!(reason, ReadRefusal::ChunkNotResident);
    assert_eq!(blame(&engine), before, "a refusal blames no SSTable");
    assert!(!ferrosa_common::read_scope::active());

    let blocking = engine.read(&table(), &key(1)).unwrap();
    assert!(blocking.is_some());
    let inline = done(
        engine
            .try_read_inline(&table(), &key(1), SHAPES[0])
            .unwrap(),
    );
    assert_eq!(format!("{inline:?}"), format!("{blocking:?}"));
}

/// Negative control: a reader that is not in the pool would have to be
/// opened. More refusals than the view-retry bound must still quarantine
/// nothing, count no read error and record no missing generation.
#[test]
fn an_unpooled_reader_refuses_without_blaming_the_sstable() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    write(&engine, 1, b"value", 1000);
    engine.flush(&table()).expect("flush");
    let expected = engine.read(&table(), &key(1)).unwrap();
    assert!(expected.is_some());
    evict_every_pooled_reader(&engine, dir.path());
    let before = blame(&engine);

    for attempt in 0..20 {
        for shape in SHAPES {
            let reason = refusal(engine.try_read_inline(&table(), &key(1), shape).unwrap());
            assert_eq!(
                reason,
                ReadRefusal::ReaderNotResident,
                "attempt {attempt}, {shape:?}"
            );
        }
    }
    assert_eq!(
        blame(&engine),
        before,
        "refusals must not reach the retry-then-quarantine policy"
    );

    // The blocking read reopens the reader; the same read is then inline.
    let blocking = engine.read(&table(), &key(1)).unwrap();
    assert_eq!(format!("{blocking:?}"), format!("{expected:?}"));
    let inline = done(
        engine
            .try_read_inline(&table(), &key(1), SHAPES[0])
            .unwrap(),
    );
    assert_eq!(format!("{inline:?}"), format!("{expected:?}"));
    assert_eq!(blame(&engine), before);
}

#[test]
fn a_read_over_budget_refuses_and_the_default_budget_admits_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = layered(dir.path());
    for n in 1..=6 {
        engine.read(&table(), &key(n)).unwrap();
    }
    let default = ReadBudget::default();
    let try_with = |budget: ReadBudget, n: u8| {
        engine
            .try_read_inline_within(budget, &table(), &key(n), SHAPES[0])
            .unwrap()
    };

    assert!(done(try_with(default, 1)).is_some());
    assert_eq!(
        refusal(try_with(
            ReadBudget {
                sstables: 0,
                ..default
            },
            1
        )),
        ReadRefusal::BudgetExceeded
    );
    assert_eq!(
        refusal(try_with(
            ReadBudget {
                chunks: 0,
                ..default
            },
            1
        )),
        ReadRefusal::BudgetExceeded
    );
    // Key 6 is one row in the memtable.
    assert!(done(try_with(default, 6)).is_some());
    assert_eq!(
        refusal(try_with(
            ReadBudget {
                memtable_rows: 0,
                ..default
            },
            6
        )),
        ReadRefusal::BudgetExceeded
    );
}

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

//! A write numbered under one version of a table's columns, stored under
//! another (t_54e2cb63): renumbered by name, or refused with nothing written.

use super::*;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::PartitionKey;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{ErrorKind, Token};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo};
use std::time::Duration;

const TEXT: &str = "org.apache.cassandra.db.marshal.UTF8Type";

fn schema(table: &str, columns: &[&str]) -> TableSchema {
    TableSchema {
        keyspace: "ks".into(),
        table: table.into(),
        key_type: TEXT.into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: columns
            .iter()
            .map(|name| ColumnDefinition {
                name: (*name).into(),
                type_name: TEXT.into(),
            })
            .collect(),
        extensions: Default::default(),
    }
}

fn layout(columns: &[&str]) -> Arc<ColumnLayout> {
    Arc::new(ColumnLayout::from_schema(&schema("t", columns)).unwrap())
}

fn table(name: &str) -> TableId {
    TableId::new("ks", name)
}

/// Start on what a crash left in `dir`, replaying the commit log.
fn open(dir: &std::path::Path) -> Arc<StorageEngine> {
    let (engine, pending) =
        StorageEngine::open(StorageEngineConfig::test_config(dir), None).unwrap();
    assert!(pending.is_empty(), "a logged row had no table");
    Arc::new(engine)
}

/// An engine whose tables `t` and `u` have columns b and c.
fn engine(dir: &std::path::Path) -> Arc<StorageEngine> {
    let engine = open(dir);
    for name in ["t", "u"] {
        engine.register_table(schema(name, &["b", "c"])).unwrap();
    }
    // A flush also saves the schemas, which a replay needs.
    engine.flush(&table("u")).unwrap();
    engine
}

fn key(n: u8) -> DecoratedKey {
    DecoratedKey {
        token: Token(i64::from(n)),
        key: PartitionKey::new(vec![b'k', n]),
    }
}

/// A row with one text cell per `(ordinal, value)`.
fn row(cells: &[(u16, &str)]) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: cells
            .iter()
            .map(|(at, value)| (*at, CellValue::live(value.as_bytes().to_vec(), 1000)))
            .collect(),
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1000),
    })
}

/// The stored row as `column=value`, named by the table's current columns.
fn stored(engine: &StorageEngine, name: &str, n: u8) -> Option<Vec<String>> {
    let partition = engine.read(&table(name), &key(n)).unwrap()?;
    let schema = engine.table_schema(&table(name)).unwrap();
    let cells = partition.rows.first()?.cells.iter();
    Some(
        cells
            .map(|(at, cell)| {
                let column = &schema.regular_columns[usize::from(*at)].name;
                let value = String::from_utf8(cell.value.as_ref().unwrap().to_vec()).unwrap();
                format!("{column}={value}")
            })
            .collect(),
    )
}

fn is_schema_changed(error: &ferrosa_common::Error) -> bool {
    matches!(error.kind(), ErrorKind::SchemaChanged { .. })
}

#[test]
fn a_row_planned_before_an_alter_is_stored_by_name_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    let planned = engine.column_layout(&table("t")).unwrap();
    engine
        .update_table_schema(&table("t"), schema("t", &["a", "b", "c"]))
        .unwrap();

    let sent = row(&[(0, "B"), (1, "C")]);
    engine
        .write_planned(&table("t"), &key(1), sent, 1000, &planned)
        .unwrap();

    assert_eq!(stored(&engine, "t", 1).unwrap(), ["b=B", "c=C"]);
}

#[test]
fn a_row_planned_after_an_alter_is_stored_by_name_before_it_lands() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    let sent = row(&[(1, "B"), (2, "C")]);

    engine
        .write_planned(&table("t"), &key(1), sent, 1000, &layout(&["a", "b", "c"]))
        .unwrap();

    assert_eq!(stored(&engine, "t", 1).unwrap(), ["b=B", "c=C"]);
}

#[test]
fn a_column_the_table_lacks_refuses_the_row_and_logs_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let columns = layout(&["a", "b", "c"]);
    {
        let engine = engine(dir.path());
        let sent = row(&[(0, "A"), (1, "B")]);
        let error = engine
            .write_planned(&table("t"), &key(1), sent, 1000, &columns)
            .unwrap_err();
        assert!(is_schema_changed(&error), "{error}");
        assert_eq!(stored(&engine, "t", 1), None);
        // The control: a row that fits is logged, so the restart below replays.
        engine
            .write_planned(&table("t"), &key(2), row(&[(1, "B")]), 1000, &columns)
            .unwrap();
    }
    let engine = open(dir.path());
    assert_eq!(stored(&engine, "t", 2).unwrap(), ["b=B"]);
    assert_eq!(stored(&engine, "t", 1), None);
}

#[test]
fn a_renumbered_row_keeps_its_columns_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine(dir.path());
        let planned = engine.column_layout(&table("t")).unwrap();
        engine
            .update_table_schema(&table("t"), schema("t", &["a", "b", "c"]))
            .unwrap();
        let sent = row(&[(0, "B"), (1, "C")]);
        engine
            .write_planned(&table("t"), &key(1), sent, 1000, &planned)
            .unwrap();
    }
    let engine = open(dir.path());
    assert_eq!(stored(&engine, "t", 1).unwrap(), ["b=B", "c=C"]);
}

fn mutation(name: &str, n: u8, cells: &[(u16, &str)], columns: &Arc<ColumnLayout>) -> Mutation {
    Mutation::new("ks".into(), name.into(), key(n), vec![row(cells)], 1000).planned_under(columns)
}

#[test]
fn a_batch_is_renumbered_table_by_table() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    let planned = layout(&["b", "c"]);
    engine
        .update_table_schema(&table("t"), schema("t", &["a", "b", "c"]))
        .unwrap();

    let batch = vec![
        mutation("t", 1, &[(0, "B"), (1, "C")], &planned),
        mutation("u", 1, &[(0, "B"), (1, "C")], &planned),
    ];
    engine.write_atomic_batch(batch).unwrap();

    assert_eq!(stored(&engine, "t", 1).unwrap(), ["b=B", "c=C"]);
    assert_eq!(stored(&engine, "u", 1).unwrap(), ["b=B", "c=C"]);
}

#[test]
fn mixed_plans_for_one_table_refuse_the_whole_batch_before_append() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine(dir.path());
        let current = layout(&["b", "c"]);
        let batch = vec![
            mutation("t", 1, &[(0, "B")], &current),
            mutation("t", 2, &[(0, "A")], &layout(&["a", "b", "c"])),
        ];
        assert!(is_schema_changed(
            &engine.write_atomic_batch(batch).unwrap_err()
        ));
        assert_eq!(stored(&engine, "t", 1), None);
        engine
            .write_atomic_batch(vec![mutation("t", 3, &[(0, "B")], &current)])
            .unwrap();
    }
    let engine = open(dir.path());
    assert_eq!(stored(&engine, "t", 3).unwrap(), ["b=B"]);
    assert_eq!(stored(&engine, "t", 1), None);
    assert_eq!(stored(&engine, "t", 2), None);
}

#[test]
fn a_batch_with_one_row_that_does_not_fit_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = engine(dir.path());
        let batch = vec![
            mutation("u", 1, &[(0, "B")], &layout(&["b", "c"])),
            mutation("t", 1, &[(0, "A")], &layout(&["a", "b", "c"])),
        ];
        let error = engine.write_atomic_batch(batch).unwrap_err();
        assert!(is_schema_changed(&error), "{error}");
        assert_eq!(stored(&engine, "u", 1), None);
        let fits = vec![mutation("u", 2, &[(0, "B")], &layout(&["b", "c"]))];
        engine.write_atomic_batch(fits).unwrap();
    }
    let engine = open(dir.path());
    assert_eq!(stored(&engine, "u", 2).unwrap(), ["b=B"]);
    assert_eq!(stored(&engine, "u", 1), None);
}

/// The commit-log entry and the memtable row of one write use one set of
/// columns because the ALTER waits for the write to finish.
#[test]
fn an_alter_waits_for_a_write_that_is_between_the_log_and_the_memtable() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    let state = engine.require_table(&table("t")).unwrap();
    let inside = state.store.admit().unwrap();

    let alter = {
        let engine = Arc::clone(&engine);
        std::thread::spawn(move || {
            engine.update_table_schema(&table("t"), schema("t", &["a", "b", "c"]))
        })
    };
    // Wait for the ALTER to publish the next memtable; it then waits for us.
    let altered = layout(&["a", "b", "c"]);
    let started = std::time::Instant::now();
    while *engine.column_layout(&table("t")).unwrap() != *altered {
        assert!(started.elapsed() < Duration::from_secs(20), "no ALTER");
        std::thread::yield_now();
    }
    assert!(!alter.is_finished(), "the ALTER did not wait for the write");

    state
        .store
        .write_to(&inside, &key(1), row(&[(0, "B"), (1, "C")]))
        .unwrap();
    drop(inside);
    alter.join().unwrap().unwrap();

    assert_eq!(stored(&engine, "t", 1).unwrap(), ["b=B", "c=C"]);
}

#[test]
fn staged_frames_keep_the_columns_they_were_planned_under() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(&dir.path().join("data"));
    let planned = engine.column_layout(&table("t")).unwrap();
    let mut stage =
        crate::write_set_stage::WriteSetStage::with_threshold(dir.path().join("stage"), 1);
    let mut frame = Vec::new();
    mutation("t", 1, &[(0, "B"), (1, "C")], &planned)
        .serialize_with_layout_into(&planned, &mut frame);
    stage.append(&frame).unwrap();
    engine
        .update_table_schema(&table("t"), schema("t", &["a", "b", "c"]))
        .unwrap();

    engine.write_atomic_batch(stage.finish().unwrap()).unwrap();

    assert_eq!(stored(&engine, "t", 1).unwrap(), ["b=B", "c=C"]);
}

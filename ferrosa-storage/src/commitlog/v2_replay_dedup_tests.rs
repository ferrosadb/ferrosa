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

//! t_91ddc33b: does replay apply a re-delivered list append twice?
//!
//! Engine-level tests: a list column, the v2 (fnf) commit log, a crash before
//! flush, then `StorageEngine::open` plus `replay_mutations`, counting the
//! list's elements on read.

use std::path::Path;
use std::sync::Arc;

use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

use super::config::{CommitLogFormat, TableId};
use super::{CommitLog, Mutation, CELL_REBIND_LIST_PATH_FLAG};
use crate::engine::{StorageEngine, StorageEngineConfig};

const TS: i64 = 1_765_500_000_000_000;

fn config(dir: &Path) -> StorageEngineConfig {
    let mut config = StorageEngineConfig::test_config(dir);
    config.commit_log.batch.format = CommitLogFormat::Fnf;
    // Room for the 64 KiB trailer reserve plus entries.
    config.commit_log.segment_size = 1 << 20;
    config
}

fn list_schema() -> TableSchema {
    TableSchema {
        keyspace: "ks".into(),
        table: "lists".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "l".into(),
            type_name:
                "org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.UTF8Type)"
                    .into(),
        }],
        extensions: Default::default(),
    }
}

fn key() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(b"k".to_vec()))
}

/// One list-append row: an element with a fixed 16-byte timeuuid path.
fn append_row(column_index: u16) -> Row {
    element_row(column_index, 0x10)
}

/// A list-append row whose element path starts at `first`.
fn element_row(column_index: u16, first: u8) -> Row {
    let path: Vec<u8> = (0..16u8).map(|i| first + i).collect();
    Row {
        clustering: vec![],
        cells: vec![(
            column_index,
            CellValue::live(b"x".to_vec(), TS).with_path(path),
        )],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(TS),
    }
}

/// Elements of the list after reopening `dir` and replaying its log, and the
/// mutations replay delivered.
fn replay_counts(dir: &Path) -> (usize, usize) {
    let (engine, pending) = StorageEngine::open(config(dir), None).unwrap();
    let delivered = pending.len();
    engine.register_table(list_schema()).unwrap();
    engine.replay_mutations(pending).unwrap();
    let partition = engine
        .read(&TableId::new("ks", "lists"), &key())
        .unwrap()
        .expect("the appended row replays");
    let elements = partition.rows[0]
        .cells
        .iter()
        .filter(|(_, c)| c.path.is_some())
        .count();
    (elements, delivered)
}

fn elements_after_replay(dir: &Path) -> usize {
    replay_counts(dir).0
}

/// Negative control: two different appends replay as two elements, so the
/// count above can see a second element when there is one.
#[test]
fn two_different_list_appends_replay_as_two_elements() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(config(dir.path()), None).unwrap();
        engine.register_table(list_schema()).unwrap();
        let table = TableId::new("ks", "lists");
        for first in [0x10, 0x40] {
            engine
                .write(&table, &key(), Arc::new(element_row(0, first)), TS)
                .unwrap();
        }
        engine.force_commit_log_sync().unwrap();
        drop(engine);
    }
    assert_eq!(elements_after_replay(dir.path()), 2);
}

/// The append written twice through the engine (a re-delivery), then a crash
/// before any flush.
#[test]
fn a_list_append_written_twice_replays_as_one_element() {
    let dir = tempfile::tempdir().unwrap();
    {
        let engine = StorageEngine::new(config(dir.path()), None).unwrap();
        engine.register_table(list_schema()).unwrap();
        let table = TableId::new("ks", "lists");
        for _ in 0..2 {
            engine
                .write(&table, &key(), Arc::new(append_row(0)), TS)
                .unwrap();
        }
        engine.force_commit_log_sync().unwrap();
        drop(engine);
    }
    assert_eq!(elements_after_replay(dir.path()), 1);
}

/// The only shape v2 marks non-idempotent: a list append still carrying the
/// Accord rebind flag, logged twice under one mutation id (a replay re-log
/// that a second crash caught before the old segment was retired).
#[test]
fn a_flagged_list_append_logged_twice_under_one_id_replays_as_one_element() {
    let dir = tempfile::tempdir().unwrap();
    {
        let log = CommitLog::new(config(dir.path()).commit_log).unwrap();
        let mut m = Mutation::new(
            "ks".into(),
            "lists".into(),
            key(),
            vec![Arc::new(append_row(CELL_REBIND_LIST_PATH_FLAG))],
            TS,
        );
        m.mutation_id = [0x7E; 16];
        log.append(&m).unwrap();
        log.append(&m).unwrap();
        log.shutdown().unwrap();
    }
    let (elements, delivered) = replay_counts(dir.path());
    assert_eq!(
        delivered, 1,
        "engine open drops the second copy by its mutation id"
    );
    assert_eq!(elements, 1);
}

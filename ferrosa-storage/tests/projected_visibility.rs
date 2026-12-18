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

//! A projected range read decides row visibility from the WHOLE row.
//!
//! `range_iter_projected` and `range_iter_projected_fragmented` decode only the
//! values of the projected columns, but a row's visibility depends on every
//! cell: a row whose primary-key liveness has expired, or whose row deletion is
//! superseded only by a newer cell, stays alive through a column the query did
//! not read. These tests pin that a projected read returns exactly the rows a
//! full read returns, for every case `Row::is_visible_at` distinguishes, from
//! SSTables, the memtable, and both merged.
//!
//! Ferrosa has no range tombstones (a clustering-range DELETE is refused by the
//! CQL router), so there is no range-tombstone case to cover here.

use std::collections::BTreeMap;
use std::sync::Arc;

use ferrosa_common::cell::CellValue;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_storage::{BatchOp, StorageEngine, StorageEngineConfig, TableId};
use futures::StreamExt;

const KS: &str = "projected_visibility";
const TABLE: &str = "rows";
/// Column 0 (`a`) is the projection; column 1 (`b`) is never read.
const WANTED: [u16; 1] = [0];
const A: u16 = 0;
const B: u16 = 1;

fn schema() -> TableSchema {
    let column = |name: &str| ColumnDefinition {
        name: name.into(),
        type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
    };
    TableSchema {
        keyspace: KS.into(),
        table: TABLE.into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![column("a"), column("b")],
        extensions: Default::default(),
    }
}

fn engine() -> (tempfile::TempDir, StorageEngine, TableId) {
    let directory = tempfile::tempdir().expect("tempdir");
    let engine = StorageEngine::new(StorageEngineConfig::test_config(directory.path()), None)
        .expect("engine");
    engine.register_table(schema()).expect("register table");
    (directory, engine, TableId::new(KS, TABLE))
}

fn key(name: &str) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(name.as_bytes().to_vec()))
}

fn row(liveness: LivenessInfo, deletion: DeletionTime, cells: Vec<(u16, CellValue)>) -> Row {
    Row {
        clustering: vec![],
        cells,
        deletion,
        primary_key_liveness: liveness,
    }
}

/// A primary-key liveness written with a 1-second TTL long ago: expired.
fn expired_liveness(ts: i64) -> LivenessInfo {
    LivenessInfo::with_ttl(ts, 1, 1)
}

fn put(engine: &StorageEngine, table: &TableId, name: &str, row: Row, ts: i64) {
    engine
        .write(table, &key(name), Arc::new(row), ts)
        .expect("write");
}

fn delete_partition(engine: &StorageEngine, name: &str, ts: i64) {
    engine
        .apply_batch(vec![BatchOp::Tombstone {
            keyspace: KS.into(),
            table: TABLE.into(),
            key: key(name),
            clustering: None,
            timestamp: ts,
        }])
        .expect("partition delete");
}

fn now_secs() -> i32 {
    i32::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_secs(),
    )
    .expect("seconds fit i32")
}

/// Visible rows by partition key, with the projected column's value.
type Visible = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

async fn visible_rows(
    stream: std::pin::Pin<
        Box<dyn futures::Stream<Item = ferrosa_common::Result<Arc<Partition>>> + Send>,
    >,
    check_elided: bool,
) -> Visible {
    let now = now_secs();
    let partitions: Vec<Arc<Partition>> =
        stream.map(|item| item.expect("scan item")).collect().await;
    let mut visible = Visible::new();
    for partition in partitions {
        for row in &partition.rows {
            if check_elided {
                assert_unread_values_elided(row);
            }
            if !row.is_visible_at(now) {
                continue;
            }
            let a = row
                .cells
                .iter()
                .find(|(column, cell)| *column == A && cell.is_live())
                .and_then(|(_, cell)| cell.value.as_ref().map(|v| v.as_slice().to_vec()));
            visible.insert(partition.key.key.as_bytes().to_vec(), a);
        }
    }
    visible
}

/// The projection must not materialize an unread column's bytes.
fn assert_unread_values_elided(row: &Row) {
    for (column, cell) in &row.cells {
        if *column != A {
            assert!(
                cell.value.as_ref().is_none_or(|v| v.as_slice().is_empty()),
                "a projected read materialized unread column {column}: {cell:?}"
            );
        }
    }
}

/// `all_in_sstables`: every row is SSTable-resident, so no unread value may
/// be materialized (the memtable keeps its cells whole).
async fn assert_projected_matches_full(
    engine: &StorageEngine,
    table: &TableId,
    all_in_sstables: bool,
) -> Visible {
    let full = visible_rows(engine.range_iter(table, None, None), false).await;
    let projected = visible_rows(
        engine.range_iter_projected(table, WANTED.to_vec(), None, None, None),
        all_in_sstables,
    )
    .await;
    let fragmented = visible_rows(
        engine.range_iter_projected_fragmented(table, WANTED.to_vec(), None, None),
        all_in_sstables,
    )
    .await;
    assert_eq!(
        projected, full,
        "range_iter_projected differs from range_iter"
    );
    assert_eq!(
        fragmented, full,
        "range_iter_projected_fragmented differs from range_iter"
    );
    full
}

fn live(value: &str, ts: i64) -> CellValue {
    CellValue::live(value.as_bytes().to_vec(), ts)
}

/// Writes every case, flushing after the SSTable-resident writes. Returns the
/// keys that must be visible.
fn write_cases(engine: &StorageEngine, table: &TableId, flush_all: bool) -> Vec<&'static str> {
    // PK TTL expired; kept alive by unread `b` only.
    put(
        engine,
        table,
        "ttl_kept_by_b",
        row(
            expired_liveness(1000),
            DeletionTime::LIVE,
            vec![(B, live("b", 1000))],
        ),
        1000,
    );
    // Negative control: PK TTL expired and `b` expired too.
    put(
        engine,
        table,
        "ttl_all_expired",
        row(
            expired_liveness(1000),
            DeletionTime::LIVE,
            vec![(B, CellValue::expiring(b"b".to_vec(), 1000, 1, 1))],
        ),
        1000,
    );
    // Row deletion at 2000 superseded only by unread `b` at 3000.
    put(
        engine,
        table,
        "row_delete_superseded_by_b",
        row(
            LivenessInfo::with_timestamp(1000),
            DeletionTime::new(2000, 1),
            vec![(A, live("old", 1000))],
        ),
        2000,
    );
    put(
        engine,
        table,
        "row_delete_superseded_by_b",
        row(
            LivenessInfo::NONE,
            DeletionTime::LIVE,
            vec![(B, live("b", 3000))],
        ),
        3000,
    );
    // Negative control: row deletion newer than every cell.
    put(
        engine,
        table,
        "row_delete_wins",
        row(
            LivenessInfo::with_timestamp(1000),
            DeletionTime::new(4000, 1),
            vec![(B, live("b", 1000))],
        ),
        4000,
    );
    // Partition deletion at 2000; a later write survives, an older one does not.
    put(
        engine,
        table,
        "partition_delete_old",
        row(
            LivenessInfo::with_timestamp(1000),
            DeletionTime::LIVE,
            vec![(B, live("b", 1000))],
        ),
        1000,
    );
    delete_partition(engine, "partition_delete_old", 2000);
    delete_partition(engine, "partition_delete_new", 2000);
    put(
        engine,
        table,
        "partition_delete_new",
        row(
            LivenessInfo::with_ttl(3000, 1, 1),
            DeletionTime::LIVE,
            vec![(B, live("b", 3000))],
        ),
        3000,
    );
    // Merge: SSTable has PK expired + live `b`; a newer write tombstones `b`.
    put(
        engine,
        table,
        "merge_b_tombstoned",
        row(
            expired_liveness(1000),
            DeletionTime::LIVE,
            vec![(A, CellValue::tombstone(1000, 1)), (B, live("b", 1000))],
        ),
        1000,
    );
    // Merge: SSTable has PK expired + tombstoned `a`; a newer write sets `b`.
    put(
        engine,
        table,
        "merge_b_revives",
        row(
            expired_liveness(1000),
            DeletionTime::LIVE,
            vec![(A, CellValue::tombstone(1000, 1))],
        ),
        1000,
    );
    engine.flush_all().expect("flush");
    put(
        engine,
        table,
        "merge_b_tombstoned",
        row(
            LivenessInfo::NONE,
            DeletionTime::LIVE,
            vec![(B, CellValue::tombstone(2000, 1))],
        ),
        2000,
    );
    put(
        engine,
        table,
        "merge_b_revives",
        row(
            LivenessInfo::NONE,
            DeletionTime::LIVE,
            vec![(B, live("b", 2000))],
        ),
        2000,
    );
    if flush_all {
        engine.flush_all().expect("flush");
    }
    vec![
        "merge_b_revives",
        "partition_delete_new",
        "row_delete_superseded_by_b",
        "ttl_kept_by_b",
    ]
}

async fn run_cases(flush_all: bool) {
    let (_dir, engine, table) = engine();
    let mut expected = write_cases(&engine, &table, flush_all);
    expected.sort_unstable();
    let visible = assert_projected_matches_full(&engine, &table, flush_all).await;
    let keys: Vec<&str> = visible
        .keys()
        .map(|k| std::str::from_utf8(k).expect("utf8 key"))
        .collect();
    assert_eq!(keys, expected, "flush_all={flush_all}");
    // The projected column keeps its value; no case here leaves `a` live.
    assert!(visible.values().all(Option::is_none), "{visible:?}");
}

#[tokio::test]
async fn projected_scan_keeps_rows_alive_through_unread_sstable_cells() {
    run_cases(true).await;
}

#[tokio::test]
async fn projected_scan_merges_unread_cells_across_memtable_and_sstable() {
    run_cases(false).await;
}

#[tokio::test]
async fn projected_scan_still_returns_projected_values() {
    let (_dir, engine, table) = engine();
    put(
        &engine,
        &table,
        "k",
        row(
            LivenessInfo::with_timestamp(1000),
            DeletionTime::LIVE,
            vec![(A, live("a", 1000)), (B, live("b", 1000))],
        ),
        1000,
    );
    engine.flush_all().expect("flush");
    let visible = assert_projected_matches_full(&engine, &table, true).await;
    assert_eq!(visible.get(b"k".as_slice()), Some(&Some(b"a".to_vec())));
}

//! A row-limited partition read must return the first live rows, whichever
//! source holds the rows and whichever holds their tombstones.
//!
//! The limit is applied to each memtable and SSTable before they are merged.
//! That is only safe if the merge knows how far each source was read: a source
//! cut at the limit may hold live rows below the ones another source returned.
//! Each case compares the limited read with the first rows of the full read.

use std::sync::Arc;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::{StorageEngine, StorageEngineConfig, TableId};

const WRITTEN: i64 = 1_800_000_000_000_000;
const DELETED: i64 = WRITTEN + 1_000;

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "limits".into(),
        table: "events".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![ColumnDefinition {
            name: "ck".into(),
            type_name: "org.apache.cassandra.db.marshal.Int32Type".into(),
        }],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "v".into(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        }],
        extensions: Default::default(),
    }
}

fn live(ck: i32) -> Row {
    Row {
        clustering: ck.to_be_bytes().to_vec(),
        cells: vec![(0, CellValue::live(format!("v{ck}").into_bytes(), WRITTEN))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(WRITTEN),
    }
}

fn deleted(ck: i32) -> Row {
    Row {
        clustering: ck.to_be_bytes().to_vec(),
        cells: vec![],
        deletion: DeletionTime::new(DELETED, (DELETED / 1_000_000) as u32),
        primary_key_liveness: LivenessInfo::NONE,
    }
}

/// Where the second batch of writes sits when the partition is read.
#[derive(Clone, Copy, Debug)]
enum Newer {
    Memtable,
    Sstable,
}

/// Live rows 1..=10 in an SSTable, then `newer` written over them.
fn partition(dir: &std::path::Path, newer: Vec<(Row, i64)>, place: Newer) -> StorageEngine {
    let engine = StorageEngine::new(StorageEngineConfig::test_config(dir), None).unwrap();
    engine.register_table(schema()).unwrap();
    for ck in 1..=10 {
        engine
            .write(&table(), &key(), Arc::new(live(ck)), WRITTEN)
            .unwrap();
    }
    engine.flush(&table()).unwrap();
    for (row, timestamp) in newer {
        engine
            .write(&table(), &key(), Arc::new(row), timestamp)
            .unwrap();
    }
    if matches!(place, Newer::Sstable) {
        engine.flush(&table()).unwrap();
    }
    engine
}

fn table() -> TableId {
    TableId::new("limits", "events")
}

fn key() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(b"k".to_vec()))
}

/// The clustering keys of the live rows a read returned.
fn live_keys(partition: Option<ferrosa_sstable::types::Partition>) -> Vec<i32> {
    let rows = partition.map(|p| p.rows).unwrap_or_default();
    rows.iter()
        .filter(|row| !row.cells.is_empty())
        .map(|row| i32::from_be_bytes(row.clustering[..].try_into().unwrap()))
        .collect()
}

fn check(newer: impl Fn() -> Vec<(Row, i64)>, limit: usize, expected: &[i32]) {
    for place in [Newer::Memtable, Newer::Sstable] {
        let dir = tempfile::tempdir().unwrap();
        let engine = partition(dir.path(), newer(), place);
        let full = live_keys(engine.read(&table(), &key()).unwrap());
        assert_eq!(&full[..expected.len()], expected, "{place:?}: full read");
        let limited = engine.read_limited_rows(&table(), &key(), limit).unwrap();
        assert_eq!(
            live_keys(limited),
            expected,
            "{place:?}: the first {limit} live rows"
        );
    }
}

/// Every row the limit admits from the older source is deleted by the newer.
#[test]
fn a_limit_reads_past_rows_another_source_deleted() {
    check(
        || vec![(deleted(1), DELETED), (deleted(2), DELETED)],
        2,
        &[3, 4],
    );
}

/// The newer source also holds a row far past the older source's cut: the
/// older source's unread rows sort before it.
#[test]
fn a_limit_does_not_skip_rows_below_another_sources_last_row() {
    check(
        || vec![(deleted(1), DELETED), (live(20), WRITTEN)],
        2,
        &[2, 3],
    );
}

/// The same from a cursor: the read that resumes a page.
#[test]
fn a_resumed_page_reads_past_rows_another_source_deleted() {
    for place in [Newer::Memtable, Newer::Sstable] {
        let dir = tempfile::tempdir().unwrap();
        let newer = vec![
            (deleted(4), DELETED),
            (deleted(5), DELETED),
            (live(20), WRITTEN),
        ];
        let engine = partition(dir.path(), newer, place);
        let page = engine
            .read_limited_rows_from(&table(), &key(), &3i32.to_be_bytes(), 2)
            .unwrap();
        assert_eq!(live_keys(page), [6, 7], "{place:?}: two rows after 3");
    }
}

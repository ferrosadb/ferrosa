//! Tests for [`StorageEngine::try_write_inline`]: what it writes, and every
//! case where it must hand the write back untouched.

use super::*;

use crate::commitlog::config::SyncStrategyConfig;
use ferrosa_common::cell::CellValue;
use ferrosa_common::key::PartitionKey;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::Token;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo};
use std::time::Duration;

fn engine_with(
    dir: &std::path::Path,
    sync: SyncStrategyConfig,
    configure: impl FnOnce(&mut StorageEngineConfig),
) -> StorageEngine {
    let mut config = StorageEngineConfig::test_config(dir);
    config.commit_log.sync_strategy = sync;
    configure(&mut config);
    let engine = StorageEngine::new(config, None).expect("engine");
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

fn periodic() -> SyncStrategyConfig {
    SyncStrategyConfig::Periodic {
        sync_interval: Duration::from_millis(10),
    }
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

fn row(value_len: usize) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(vec![b'v'; value_len], 1000))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1000),
    })
}

fn refusal(outcome: InlineWrite) -> (Arc<Row>, InlineWriteRefusal) {
    match outcome {
        InlineWrite::NeedsBlockingThread { row, reason } => (row, reason),
        InlineWrite::Applied => panic!("the write was applied inline; expected a refusal"),
    }
}

#[test]
fn periodic_sync_write_is_applied_inline_and_readable() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), periodic(), |_| {});

    let outcome = engine
        .try_write_inline(&table(), &key(1), row(16), 1000)
        .unwrap();

    assert!(matches!(outcome, InlineWrite::Applied), "got {outcome:?}");
    assert!(
        engine.read(&table(), &key(1)).unwrap().is_some(),
        "an inline write must be readable like any other write"
    );
}

#[test]
fn batch_sync_refuses_the_inline_write_and_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), SyncStrategyConfig::Batch, |_| {});
    let sent = row(16);

    let outcome = engine
        .try_write_inline(&table(), &key(1), Arc::clone(&sent), 1000)
        .unwrap();

    let (returned, reason) = refusal(outcome);
    assert_eq!(reason, InlineWriteRefusal::SyncWaitsForFsync);
    assert!(
        Arc::ptr_eq(&returned, &sent),
        "the row comes back unchanged"
    );
    assert!(
        engine.read(&table(), &key(1)).unwrap().is_none(),
        "a refused inline write must not have written anything"
    );
}

#[test]
fn group_sync_refuses_the_inline_write() {
    let dir = tempfile::tempdir().unwrap();
    let group = SyncStrategyConfig::Group {
        max_wait: Duration::from_millis(1),
    };
    let engine = engine_with(dir.path(), group, |_| {});

    let outcome = engine
        .try_write_inline(&table(), &key(1), row(16), 1000)
        .unwrap();

    assert_eq!(refusal(outcome).1, InlineWriteRefusal::SyncWaitsForFsync);
    assert!(engine.read(&table(), &key(1)).unwrap().is_none());
}

/// A full segment means rotation: a file create plus a write and fsync of the
/// old segment. The inline write must stop before it and leave the rotation to
/// the blocking retry.
#[test]
fn full_commit_log_segment_refuses_the_inline_write_without_rotating() {
    let dir = tempfile::tempdir().unwrap();
    // 4 KiB segments (test_config) and ~1 KiB rows: full within a few writes.
    let engine = engine_with(dir.path(), periodic(), |config| {
        config.flush_threshold_bytes = u64::MAX;
    });

    let mut refused = None;
    for n in 0..8u8 {
        match engine
            .try_write_inline(&table(), &key(n), row(1000), 1000)
            .unwrap()
        {
            InlineWrite::Applied => {}
            InlineWrite::NeedsBlockingThread { row, reason } => {
                refused = Some((n, row, reason));
                break;
            }
        }
    }

    let (n, returned, reason) =
        refused.expect("eight 1 KiB rows must fill a 4 KiB commit-log segment");
    assert_eq!(reason, InlineWriteRefusal::CommitLogSegmentFull);
    assert!(n > 0, "the first row fits an empty segment");
    assert_eq!(
        engine.commit_log_closed_segment_count(),
        0,
        "the inline write must not rotate the segment"
    );
    assert!(
        engine.read(&table(), &key(n)).unwrap().is_none(),
        "a refused inline write must not reach the memtable"
    );

    // The blocking path finishes the same write, rotating as needed.
    engine.write(&table(), &key(n), returned, 1000).unwrap();
    assert_eq!(engine.commit_log_closed_segment_count(), 1);
    assert!(engine.read(&table(), &key(n)).unwrap().is_some());
}

struct NoopObserver;

impl crate::observer::WriteObserver for NoopObserver {
    fn mode(&self) -> crate::observer::ObserverMode {
        crate::observer::ObserverMode::Sync
    }

    fn tables(&self) -> Vec<TableId> {
        vec![table()]
    }

    fn on_write(&self, _table: &TableId, _mutation: &Mutation) -> Vec<Mutation> {
        Vec::new()
    }
}

#[test]
fn observed_table_refuses_the_inline_write() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), periodic(), |_| {});
    engine.register_observer(Arc::new(NoopObserver));

    let outcome = engine
        .try_write_inline(&table(), &key(1), row(16), 1000)
        .unwrap();

    assert_eq!(refusal(outcome).1, InlineWriteRefusal::TableHasObservers);
    assert!(engine.read(&table(), &key(1)).unwrap().is_none());
}

#[test]
fn inline_write_is_refused_by_memtable_backpressure() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), periodic(), |config| {
        config.flush_threshold_bytes = u64::MAX;
        config.memtable_backpressure_bytes = 1;
    });

    // An empty memtable is below the 1-byte limit; the next write is not.
    let first = engine
        .try_write_inline(&table(), &key(1), row(16), 1000)
        .unwrap();
    assert!(matches!(first, InlineWrite::Applied), "got {first:?}");

    let err = engine
        .try_write_inline(&table(), &key(2), row(16), 1000)
        .expect_err("a write over the memtable limit must be refused");
    assert!(
        matches!(err, ferrosa_common::Error::Overloaded { .. }),
        "got {err:?}"
    );
    assert!(engine.read(&table(), &key(2)).unwrap().is_none());
}

#[test]
fn inline_write_to_an_unregistered_table_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), periodic(), |_| {});

    let err = engine
        .try_write_inline(&TableId::new("ks", "missing"), &key(1), row(16), 1000)
        .expect_err("an unregistered table must fail the write, not defer it");
    assert!(err.to_string().contains("table not registered"), "{err}");
}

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
) -> Arc<StorageEngine> {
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
    Arc::new(engine)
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
        InlineWrite::NeedsObserverDispatch(_) => panic!("unexpected observer completion"),
    }
}

#[test]
fn periodic_sync_write_is_applied_inline_and_readable() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), periodic(), |_| {});

    let outcome = engine
        .try_write_inline(&table(), &key(1), row(16), 1000, None)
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
        .try_write_inline(&table(), &key(1), Arc::clone(&sent), 1000, None)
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
        .try_write_inline(&table(), &key(1), row(16), 1000, None)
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
            .try_write_inline(&table(), &key(n), row(1000), 1000, None)
            .unwrap()
        {
            InlineWrite::Applied => {}
            InlineWrite::NeedsObserverDispatch(_) => panic!("no observers registered"),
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

struct CountingObserver(Arc<std::sync::atomic::AtomicUsize>);

struct DerivingLateObserver {
    mode: crate::observer::ObserverMode,
    calls: Arc<std::sync::atomic::AtomicUsize>,
    callback_thread: Arc<std::sync::Mutex<Option<std::thread::ThreadId>>>,
}

impl crate::observer::WriteObserver for DerivingLateObserver {
    fn mode(&self) -> crate::observer::ObserverMode {
        self.mode
    }
    fn tables(&self) -> Vec<TableId> {
        vec![table()]
    }
    fn on_write(&self, _: &TableId, _: &Mutation) -> Vec<Mutation> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        *self.callback_thread.lock().unwrap() = Some(std::thread::current().id());
        vec![Mutation::new(
            "ks".into(),
            "tbl".into(),
            key(77),
            vec![row(1800)],
            1000,
        )]
    }
}

#[test]
fn late_observer_rotation_is_deferred_and_source_is_logged_once() {
    for mode in [
        crate::observer::ObserverMode::Sync,
        crate::observer::ObserverMode::Async,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let engine = engine_with(dir.path(), periodic(), |config| {
            config.flush_threshold_bytes = u64::MAX
        });
        assert!(!engine.has_observers_for_table(&table()));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let callback_thread = Arc::new(std::sync::Mutex::new(None));
        // Async registration deliberately has no receiver: exercise the closed
        // queue's derive-inline fallback on the completion thread too.
        engine.register_observer(Arc::new(DerivingLateObserver {
            mode,
            calls: Arc::clone(&calls),
            callback_thread: Arc::clone(&callback_thread),
        }));
        let outcome = engine
            .write_row(
                &table(),
                &key(1),
                row(16),
                1000,
                RowWrite {
                    planned: None,
                    admission: WatermarkAdmission::PlainWrite,
                    blocking: BlockingWork::Refused(&engine),
                },
            )
            .unwrap();
        let InlineWrite::NeedsObserverDispatch(pending) = outcome else {
            panic!("late observer completion");
        };
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(engine.read(&table(), &key(1)).unwrap().is_some());
        // Fill only the remaining WAL space without invoking observers. The
        // completion's derived entry must rotate; the source is already present.
        for _ in 0..16 {
            if engine
                .commit_log
                .try_append_single_row_without_rotation(&table(), &key(55), &row(400), 1000)
                .unwrap()
                .is_none()
            {
                break;
            }
        }
        let closed_before = engine.commit_log_closed_segment_count();
        let inline_thread = std::thread::current().id();
        std::thread::spawn(move || pending.complete())
            .join()
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_ne!(*callback_thread.lock().unwrap(), Some(inline_thread));
        assert_eq!(engine.commit_log_closed_segment_count(), closed_before + 1);
        assert!(engine.read(&table(), &key(77)).unwrap().is_some());
        let replay = engine
            .commit_log
            .replay_from(crate::commitlog::CommitLogPosition {
                segment_id: 0,
                offset: 0,
            })
            .unwrap();
        assert_eq!(
            replay.iter().filter(|m| m.key == key(1)).count(),
            1,
            "observer completion must not replay the source write"
        );
        assert_eq!(replay.iter().filter(|m| m.key == key(77)).count(), 1);
    }
}

impl crate::observer::WriteObserver for CountingObserver {
    fn mode(&self) -> crate::observer::ObserverMode {
        crate::observer::ObserverMode::Sync
    }

    fn tables(&self) -> Vec<TableId> {
        vec![table()]
    }

    fn on_write(&self, _table: &TableId, _mutation: &Mutation) -> Vec<Mutation> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Vec::new()
    }
}

#[test]
fn observer_registered_after_inline_admission_is_not_called_inline() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), periodic(), |_| {});
    assert!(!engine.has_observers_for_table(&table()));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    // Deterministic registration after the eligibility check, before its
    // write_row continuation. No timing sleep or probabilistic race loop.
    engine.register_observer(Arc::new(CountingObserver(Arc::clone(&calls))));
    let outcome = engine
        .write_row(
            &table(),
            &key(1),
            row(16),
            1000,
            RowWrite {
                planned: None,
                admission: WatermarkAdmission::PlainWrite,
                blocking: BlockingWork::Refused(&engine),
            },
        )
        .unwrap();
    assert!(engine.read(&table(), &key(1)).unwrap().is_some());
    assert_eq!(
        calls.load(Ordering::Relaxed),
        0,
        "a late observer must not execute on the inline caller"
    );
    let InlineWrite::NeedsObserverDispatch(pending) = outcome else {
        panic!("late registration requires deferred completion");
    };
    std::thread::spawn(move || pending.complete())
        .join()
        .unwrap();
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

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
        .try_write_inline(&table(), &key(1), row(16), 1000, None)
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
        .try_write_inline(&table(), &key(1), row(16), 1000, None)
        .unwrap();
    assert!(matches!(first, InlineWrite::Applied), "got {first:?}");

    let err = engine
        .try_write_inline(&table(), &key(2), row(16), 1000, None)
        .expect_err("a write over the memtable limit must be refused");
    assert!(
        matches!(err.kind(), ferrosa_common::ErrorKind::Overloaded { .. }),
        "got {err:?}"
    );
    assert!(engine.read(&table(), &key(2)).unwrap().is_none());
}

#[test]
fn inline_write_to_an_unregistered_table_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_with(dir.path(), periodic(), |_| {});

    let err = engine
        .try_write_inline(&TableId::new("ks", "missing"), &key(1), row(16), 1000, None)
        .expect_err("an unregistered table must fail the write, not defer it");
    assert!(err.to_string().contains("table not registered"), "{err}");
}

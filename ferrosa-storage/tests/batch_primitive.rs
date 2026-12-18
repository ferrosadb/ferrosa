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

//! Integration tests for the shared atomic multi-write batch / transaction
//! primitive (spec URS-QEC-X02,
//! `specs/storage-multiwrite-batch-primitive.md`).
//!
//! These tests pin the four guarantees a batch must provide:
//!
//! * **Atomicity** — a batch of mixed writes + tombstones either ALL apply or,
//!   on an injected mid-batch failure, NONE apply (no partial state readable).
//! * **Durability** — an applied batch survives a simulated process restart
//!   (it is in the commit log and replays).
//! * **Visibility** — after `apply_batch` returns `Ok`, every op is immediately
//!   readable / tombstoned.
//! * **Fail-loud** — an unsupported / unregistered batch returns a clear `Err`,
//!   never a silent partial apply (spec X01).

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use std::sync::{Arc, Mutex};

use std::path::Path;
use std::time::Duration;

use ferrosa_storage::column_layout::ColumnLayout;
use ferrosa_storage::observer::{ObserverMode, WriteObserver};
use ferrosa_storage::{
    BatchOp, CommitLogConfig, CompactionConfig, Mutation, StorageEngine, StorageEngineConfig,
    SyncStrategyConfig, TableId,
};

fn test_schema(keyspace: &str, table: &str) -> TableSchema {
    TableSchema {
        keyspace: keyspace.to_string(),
        table: table.to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![ColumnDefinition {
            name: "ck".to_string(),
            type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
        }],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "val".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        extensions: Default::default(),
    }
}

fn test_engine_config(dir: &Path) -> StorageEngineConfig {
    engine_config_with(dir, SyncStrategyConfig::Batch, 256 * 1024)
}

/// Engine config with an explicit commit-log sync strategy + segment size.
///
/// The durability and oversized-entry tests pin behavior under the PRODUCTION
/// default sync strategy (`Periodic`), not the zero-loss `Batch` strategy the
/// other tests use, so the synchronous-durability guarantee is proven where it
/// actually has to hold.
fn engine_config_with(
    dir: &Path,
    sync_strategy: SyncStrategyConfig,
    segment_size: usize,
) -> StorageEngineConfig {
    StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size,
            max_segment_age: Duration::from_secs(60),
            sync_strategy,
            batch: Default::default(),
            log_dir: dir.join("commitlog"),
            checkpoint_dir: dir.join("commitlog"),
            archive: None,
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 4096,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 5,
        data_dir: dir.to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
        write_verify: false,
    }
}

fn make_key(s: &str) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(s.as_bytes().to_vec()))
}

/// A clustering value encodes a single Int32 clustering column.
fn ck(n: i32) -> Vec<u8> {
    n.to_be_bytes().to_vec()
}

fn live_row(clustering: Vec<u8>, value: &[u8], timestamp: i64) -> Row {
    Row {
        clustering,
        cells: vec![(0, CellValue::live(value.to_vec(), timestamp))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
    }
}

/// Helper: pull the live value for a (key, clustering) out of a table, or None
/// if the partition / row is absent or fully tombstoned.
fn read_cell(
    engine: &StorageEngine,
    tid: &TableId,
    key: &DecoratedKey,
    clustering: &[u8],
) -> Option<Vec<u8>> {
    let partition = engine.read(tid, key).ok()??;
    let row = partition.rows.iter().find(|r| r.clustering == clustering)?;
    if !row.deletion.is_live() {
        return None;
    }
    row.cells
        .iter()
        .find(|(idx, _)| *idx == 0)
        .and_then(|(_, c)| c.value.as_ref().map(|value| value.to_vec()))
}

/// VISIBILITY + (single-batch) ATOMICITY: a batch of two writes and one
/// tombstone applies fully; after `apply_batch` returns `Ok`, every op is
/// immediately readable / tombstoned.
#[test]
fn apply_batch_writes_and_tombstone_all_visible() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    let tid = TableId::new("ks", "t");
    let key = make_key("p1");

    // Seed a row we will tombstone in the batch.
    engine
        .apply_batch(vec![BatchOp::Write {
            keyspace: "ks".into(),
            table: "t".into(),
            key: key.clone(),
            row: Arc::new(live_row(ck(3), b"to_delete", 100)),
            timestamp: 100,
        }])
        .unwrap();
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(3)).as_deref(),
        Some(&b"to_delete"[..])
    );

    // One mixed batch: two new writes + one row tombstone.
    engine
        .apply_batch(vec![
            BatchOp::Write {
                keyspace: "ks".into(),
                table: "t".into(),
                key: key.clone(),
                row: Arc::new(live_row(ck(1), b"alpha", 200)),
                timestamp: 200,
            },
            BatchOp::Write {
                keyspace: "ks".into(),
                table: "t".into(),
                key: key.clone(),
                row: Arc::new(live_row(ck(2), b"beta", 200)),
                timestamp: 200,
            },
            BatchOp::Tombstone {
                keyspace: "ks".into(),
                table: "t".into(),
                key: key.clone(),
                clustering: Some(ck(3)),
                timestamp: 300,
            },
        ])
        .unwrap();

    // Immediately visible: both writes readable, tombstoned row gone.
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(1)).as_deref(),
        Some(&b"alpha"[..])
    );
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(2)).as_deref(),
        Some(&b"beta"[..])
    );
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(3)),
        None,
        "tombstoned row must be gone"
    );
}

/// ATOMICITY (all-or-nothing on injected mid-batch failure): a batch where one
/// op targets an *unregistered* table must apply NONE of its ops — the already
/// registered table must show no partial state.
#[test]
fn apply_batch_all_or_nothing_on_injected_failure() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "good")).unwrap();
    // "ks.bad" is intentionally NOT registered → mid-batch failure injection.
    let good = TableId::new("ks", "good");
    let key = make_key("p1");

    let result = engine.apply_batch(vec![
        BatchOp::Write {
            keyspace: "ks".into(),
            table: "good".into(),
            key: key.clone(),
            row: Arc::new(live_row(ck(1), b"should_not_persist", 100)),
            timestamp: 100,
        },
        BatchOp::Write {
            keyspace: "ks".into(),
            table: "bad".into(), // unregistered → forces the batch to fail
            key: key.clone(),
            row: Arc::new(live_row(ck(2), b"x", 100)),
            timestamp: 100,
        },
    ]);

    assert!(
        result.is_err(),
        "batch touching an unregistered table must fail loud"
    );

    // NONE applied: the write to the *good* table must not be visible.
    assert_eq!(
        read_cell(&engine, &good, &key, &ck(1)),
        None,
        "no op may be visible after an all-or-nothing batch failure"
    );
}

/// DURABILITY: an applied batch survives a simulated process restart — it is in
/// the commit log and replays into the reopened engine.
#[test]
fn apply_batch_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let key = make_key("p1");

    {
        let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
        engine.register_table(test_schema("ks", "t")).unwrap();
        engine
            .apply_batch(vec![
                BatchOp::Write {
                    keyspace: "ks".into(),
                    table: "t".into(),
                    key: key.clone(),
                    row: Arc::new(live_row(ck(1), b"durable_a", 100)),
                    timestamp: 100,
                },
                BatchOp::Write {
                    keyspace: "ks".into(),
                    table: "t".into(),
                    key: key.clone(),
                    row: Arc::new(live_row(ck(2), b"durable_b", 100)),
                    timestamp: 100,
                },
            ])
            .unwrap();
        engine.shutdown().unwrap();
    }

    // Simulated restart: reopen the same directory, re-register schema, replay.
    let (engine, pending) = StorageEngine::open(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    engine.replay_mutations(pending).unwrap();

    let tid = TableId::new("ks", "t");
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(1)).as_deref(),
        Some(&b"durable_a"[..]),
        "batched write must survive restart via commit-log replay"
    );
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(2)).as_deref(),
        Some(&b"durable_b"[..]),
        "batched write must survive restart via commit-log replay"
    );
}

/// FAIL-LOUD: an empty batch is a no-op `Ok(())`.
#[test]
fn apply_batch_empty_is_ok() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.apply_batch(vec![]).unwrap();
}

/// FAIL-LOUD: a batch op targeting an unregistered table returns a clear error
/// (not a silent partial). The error message names the missing table.
#[test]
fn apply_batch_unregistered_table_errors_clearly() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    let err = engine
        .apply_batch(vec![BatchOp::Write {
            keyspace: "ks".into(),
            table: "missing".into(),
            key: make_key("p1"),
            row: Arc::new(live_row(ck(1), b"x", 100)),
            timestamp: 100,
        }])
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("missing") || msg.contains("not registered"),
        "error should name the unregistered table, got: {msg}"
    );
}

/// BatchTxn (Bolt explicit tx): `commit` applies all staged ops atomically;
/// `abort` leaves nothing durable / visible.
#[test]
fn batch_txn_commit_applies_abort_discards() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    let tid = TableId::new("ks", "t");
    let key = make_key("p1");

    // Abort path: staged ops never become durable / visible.
    {
        let mut txn = engine.begin_batch();
        txn.stage(BatchOp::Write {
            keyspace: "ks".into(),
            table: "t".into(),
            key: key.clone(),
            row: Arc::new(live_row(ck(9), b"rolled_back", 50)),
            timestamp: 50,
        });
        assert_eq!(txn.len(), 1);
        txn.abort();
    }
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(9)),
        None,
        "aborted op must not be visible"
    );

    // Commit path: all staged ops apply atomically.
    {
        let mut txn = engine.begin_batch();
        txn.stage(BatchOp::Write {
            keyspace: "ks".into(),
            table: "t".into(),
            key: key.clone(),
            row: Arc::new(live_row(ck(1), b"committed_a", 100)),
            timestamp: 100,
        });
        txn.stage(BatchOp::Write {
            keyspace: "ks".into(),
            table: "t".into(),
            key: key.clone(),
            row: Arc::new(live_row(ck(2), b"committed_b", 100)),
            timestamp: 100,
        });
        txn.commit().unwrap();
    }
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(1)).as_deref(),
        Some(&b"committed_a"[..])
    );
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(2)).as_deref(),
        Some(&b"committed_b"[..])
    );
}

/// DURABILITY (synchronous, under the PRODUCTION default strategy + crash):
/// after `apply_batch` returns `Ok` under `Periodic` sync, the batch is on disk
/// **before** the call returns — a crash that loses all in-memory state and the
/// background sync timer must NOT lose an acked batch.
///
/// Crash is simulated faithfully: the `Periodic` background thread is set to a
/// 1-hour interval so it cannot fsync during the test, and the engine is
/// *dropped without `shutdown()`* (no clean flush — `PeriodicSync::drop` does
/// not flush). The ONLY way the bytes can be on disk is an explicit
/// force-sync inside `apply_batch`. We then reopen the directory and replay:
/// the rows must be present.
#[test]
fn apply_batch_is_synchronously_durable_under_periodic_sync() {
    let dir = tempfile::tempdir().unwrap();
    let key = make_key("p1");
    // 1-hour interval: the periodic background thread will not fsync during the
    // test, so durability can only come from a synchronous force-sync.
    let cfg = || engine_config_with(dir.path(), periodic_one_hour(), 256 * 1024);

    {
        let engine = StorageEngine::new(cfg(), None).unwrap();
        engine.register_table(test_schema("ks", "t")).unwrap();
        engine
            .apply_batch(vec![
                BatchOp::Write {
                    keyspace: "ks".into(),
                    table: "t".into(),
                    key: key.clone(),
                    row: Arc::new(live_row(ck(1), b"acked_a", 100)),
                    timestamp: 100,
                },
                BatchOp::Write {
                    keyspace: "ks".into(),
                    table: "t".into(),
                    key: key.clone(),
                    row: Arc::new(live_row(ck(2), b"acked_b", 100)),
                    timestamp: 100,
                },
            ])
            .unwrap();
        // SIMULATED CRASH: drop the engine WITHOUT shutdown(). Under Periodic
        // the Drop path does not flush, so anything on disk got there only via
        // a synchronous fsync inside apply_batch.
        drop(engine);
    }

    let (engine, pending) = StorageEngine::open(cfg(), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    engine.replay_mutations(pending).unwrap();

    let tid = TableId::new("ks", "t");
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(1)).as_deref(),
        Some(&b"acked_a"[..]),
        "acked batch must be durable before apply_batch returns (no background sync, no clean shutdown)"
    );
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(2)).as_deref(),
        Some(&b"acked_b"[..]),
        "acked batch must be durable before apply_batch returns (no background sync, no clean shutdown)"
    );
}

/// ATOMICITY (Phase-1 mid-batch append failure): a batch whose SECOND op is too
/// large to fit a commit-log segment must apply NONE of its ops — neither
/// durably (no replay of op #1) nor in-memory. The pre-existing implementation
/// appended op #1 before op #2's append failed, leaving op #1 durable: a
/// partial apply surviving a crash. The whole-batch size pre-flight must reject
/// before any append.
#[test]
fn apply_batch_oversized_entry_applies_nothing() {
    let dir = tempfile::tempdir().unwrap();
    // Small segment so a modest row overflows a single commit-log entry. Batch
    // sync keeps the test deterministic (the failure is the append, not sync).
    let cfg = || engine_config_with(dir.path(), SyncStrategyConfig::Batch, 4 * 1024);

    let result = {
        let engine = StorageEngine::new(cfg(), None).unwrap();
        engine.register_table(test_schema("ks", "t")).unwrap();
        let key = make_key("p1");
        // Op #1 is small and would append fine; op #2's value exceeds the
        // segment capacity so its append fails mid-batch.
        let huge = vec![b'x'; 8 * 1024];
        let r = engine.apply_batch(vec![
            BatchOp::Write {
                keyspace: "ks".into(),
                table: "t".into(),
                key: key.clone(),
                row: Arc::new(live_row(ck(1), b"small_first", 100)),
                timestamp: 100,
            },
            BatchOp::Write {
                keyspace: "ks".into(),
                table: "t".into(),
                key: key.clone(),
                row: Arc::new(live_row(ck(2), &huge, 100)),
                timestamp: 100,
            },
        ]);
        assert!(
            r.is_err(),
            "a batch with an entry larger than a segment must fail loud"
        );
        // In-memory: op #1 must NOT be visible (all-or-nothing).
        let tid = TableId::new("ks", "t");
        assert_eq!(
            read_cell(&engine, &tid, &key, &ck(1)),
            None,
            "op #1 must not be visible after an all-or-nothing batch rejection"
        );
        drop(engine);
        r
    };
    assert!(result.is_err());

    // Durable: op #1 must NOT replay after a restart — nothing was appended.
    let (engine, pending) = StorageEngine::open(cfg(), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    engine.replay_mutations(pending).unwrap();
    let tid = TableId::new("ks", "t");
    assert_eq!(
        read_cell(&engine, &tid, &make_key("p1"), &ck(1)),
        None,
        "no op of a rejected batch may survive a crash (no partial durable apply)"
    );
}

/// TOMBSTONE LOWERING (whole-partition delete): a `Tombstone { clustering:
/// None }` in a batch must delete every clustered row of the partition, not
/// just an empty-clustering row. Exercises the `clustering.unwrap_or_default()`
/// partition-tombstone lowering path that the existing tests (which only delete
/// a single `Some(ck)` row) never covered.
#[test]
fn apply_batch_partition_tombstone_deletes_all_rows() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    let tid = TableId::new("ks", "t");
    let key = make_key("p1");

    // Seed two clustered rows in the partition.
    engine
        .apply_batch(vec![
            BatchOp::Write {
                keyspace: "ks".into(),
                table: "t".into(),
                key: key.clone(),
                row: Arc::new(live_row(ck(1), b"r1", 100)),
                timestamp: 100,
            },
            BatchOp::Write {
                keyspace: "ks".into(),
                table: "t".into(),
                key: key.clone(),
                row: Arc::new(live_row(ck(2), b"r2", 100)),
                timestamp: 100,
            },
        ])
        .unwrap();
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(1)).as_deref(),
        Some(&b"r1"[..])
    );
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(2)).as_deref(),
        Some(&b"r2"[..])
    );

    // Whole-partition tombstone (clustering: None) at a higher timestamp.
    engine
        .apply_batch(vec![BatchOp::Tombstone {
            keyspace: "ks".into(),
            table: "t".into(),
            key: key.clone(),
            clustering: None,
            timestamp: 200,
        }])
        .unwrap();

    // Both rows must now be gone.
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(1)),
        None,
        "partition tombstone must delete row ck(1)"
    );
    assert_eq!(
        read_cell(&engine, &tid, &key, &ck(2)),
        None,
        "partition tombstone must delete row ck(2)"
    );
}

/// A `Periodic` strategy whose background fsync interval is one hour — long
/// enough that the timer never fires during a unit test, isolating synchronous
/// durability from background flushing.
fn periodic_one_hour() -> SyncStrategyConfig {
    SyncStrategyConfig::Periodic {
        sync_interval: Duration::from_secs(3600),
    }
}

/// A torn transaction record must never replay an individually valid prefix.
#[test]
fn apply_batch_torn_log_does_not_replay_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = || engine_config_with(dir.path(), periodic_one_hour(), 256 * 1024);
    let engine = StorageEngine::new(cfg(), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    let ops: Vec<_> = (0..3)
        .map(|i| BatchOp::Write {
            keyspace: "ks".into(),
            table: "t".into(),
            key: make_key("p1"),
            row: Arc::new(live_row(ck(i), &[b'x'; 1024], 100)),
            timestamp: 100,
        })
        .collect();
    engine.apply_batch(ops).unwrap();
    drop(engine);
    let log = std::fs::read_dir(dir.path().join("commitlog"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|e| e == "log"))
        .expect("segment file");
    // Enough bytes for the first legacy mutation but not the whole batch.
    std::fs::OpenOptions::new()
        .write(true)
        .open(log)
        .unwrap()
        .set_len(1600)
        .unwrap();
    let (engine, pending) = StorageEngine::open(cfg(), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    engine.replay_mutations(pending).unwrap();
    for i in 0..3 {
        assert_eq!(
            read_cell(&engine, &TableId::new("ks", "t"), &make_key("p1"), &ck(i)),
            None,
            "torn batch must not recover a prefix"
        );
    }
}

#[test]
fn batch_txn_publishes_real_cdc_events_only_after_commit() {
    use ferrosa_cdc::{CdcBus, CdcRecvError, CdcStream};
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    let bus = CdcBus::new(16);
    engine.set_cdc_bus(bus.clone());
    let mut events = bus.subscribe(CdcStream::WrittenOnNode);
    let mut batch = engine.begin_batch();
    for i in 0..2 {
        batch.stage(BatchOp::Write {
            keyspace: "ks".into(),
            table: "t".into(),
            key: make_key("p1"),
            row: Arc::new(live_row(ck(i), b"value", 100)),
            timestamp: 100,
        });
    }
    assert_eq!(events.try_recv(), Err(CdcRecvError::Empty));
    batch.commit().unwrap();
    for i in 0..2 {
        let event = events
            .try_recv()
            .expect("committed mutation must reach CDC");
        assert_eq!(event.keyspace, "ks");
        assert_eq!(event.table, "t");
        assert_eq!(event.rows[0].clustering, ck(i));
    }
    assert_eq!(events.try_recv(), Err(CdcRecvError::Empty));
}

#[test]
fn batch_txn_cdc_cursor_resumes_between_envelope_members() {
    use ferrosa_storage::commitlog::cdc::CdcReader;
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "t")).unwrap();
    engine
        .apply_batch(
            (0..3)
                .map(|i| BatchOp::Write {
                    keyspace: "ks".into(),
                    table: "t".into(),
                    key: make_key("p1"),
                    row: Arc::new(live_row(ck(i), b"value", 100)),
                    timestamp: 100,
                })
                .collect(),
        )
        .unwrap();
    let log_dir = dir.path().join("commitlog");
    let mut reader = CdcReader::new(&log_dir, &dir.path().join("cdc"), None).unwrap();
    let (first, cursor) = reader.next_mutation().unwrap().unwrap();
    assert_eq!(first.rows[0].clustering, ck(0));
    drop(reader);
    let mut resumed = CdcReader::from_position(&log_dir, cursor, None).unwrap();
    for i in 1..3 {
        let (mutation, position) = resumed.next_mutation().unwrap().unwrap();
        assert!(position > cursor);
        assert_eq!(mutation.rows[0].clustering, ck(i));
    }
    assert!(resumed.next_mutation().unwrap().is_none());
}

/// `test_schema` after `ALTER TABLE ADD a`, which moves `val` to position 1.
fn altered_schema(keyspace: &str, table: &str) -> TableSchema {
    let mut schema = test_schema(keyspace, table);
    let mut added = schema.regular_columns[0].clone();
    added.name = "a".to_string();
    schema.regular_columns.insert(0, added);
    schema
}

/// A transaction staged before an ALTER and committed after it. Its record in
/// the log has the old positions, so the whole batch is refused for a retry.
#[test]
fn a_staged_mutation_is_refused_when_an_alter_moved_its_columns() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    let table = TableId::new("ks", "t");
    engine.register_table(test_schema("ks", "t")).unwrap();
    let staged = |schema: &TableSchema, column: u16| {
        let mut row = live_row(ck(1), b"v", 10);
        row.cells[0].0 = column;
        let columns = Arc::new(ColumnLayout::from_schema(schema).unwrap());
        Mutation::new(
            "ks".to_string(),
            "t".to_string(),
            make_key("k"),
            vec![Arc::new(row)],
            10,
        )
        .planned_under(&columns)
    };

    let mut txn = engine.begin_batch();
    txn.stage_mutation(staged(&test_schema("ks", "t"), 0));
    let altered = altered_schema("ks", "t");
    engine.update_table_schema(&table, altered.clone()).unwrap();
    let refused = txn.commit().expect_err("val moved");
    assert!(
        matches!(
            refused.kind(),
            ferrosa_common::ErrorKind::SchemaChanged { .. }
        ),
        "{refused}"
    );
    assert!(engine.read(&table, &make_key("k")).unwrap().is_none());

    let mut retry = engine.begin_batch();
    retry.stage_mutation(staged(&altered, 1));
    retry.commit().unwrap();
    let stored = engine.read(&table, &make_key("k")).unwrap().unwrap();
    assert_eq!(stored.rows[0].cells[0].0, 1);
}

/// Only a moved column refuses a staged batch: a tombstone has no columns, and
/// an ALTER that adds a column at the end moves none.
#[test]
fn a_staged_mutation_whose_columns_did_not_move_commits() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    let table = TableId::new("ks", "t");
    let schema = test_schema("ks", "t");
    engine.register_table(schema.clone()).unwrap();
    let columns = Arc::new(ColumnLayout::from_schema(&schema).unwrap());
    let mutation = |row: Row, columns: &Arc<ColumnLayout>| {
        let (ks, key) = ("ks".to_string(), make_key("k"));
        Mutation::new(ks, "t".to_string(), key, vec![Arc::new(row)], 10).planned_under(columns)
    };
    let mut tombstone = live_row(ck(2), b"", 10);
    tombstone.cells.clear();
    tombstone.deletion = DeletionTime::new(10, 0);

    let mut txn = engine.begin_batch();
    txn.stage_mutation(mutation(live_row(ck(1), b"v", 10), &columns));
    txn.stage_mutation(mutation(tombstone, &ColumnLayout::of_no_columns()));
    let mut altered = schema;
    let mut added = altered.regular_columns[0].clone();
    added.name = "z".to_string();
    altered.regular_columns.push(added);
    engine.update_table_schema(&table, altered).unwrap();
    txn.commit().unwrap();

    let value = read_cell(&engine, &table, &make_key("k"), &ck(1));
    assert_eq!(value.as_deref(), Some(&b"v"[..]));
}

/// Keeps the column layout of every mutation it is shown.
struct LayoutSpy {
    seen: Mutex<Vec<Option<Arc<ColumnLayout>>>>,
}

impl WriteObserver for LayoutSpy {
    fn mode(&self) -> ObserverMode {
        ObserverMode::Sync
    }

    fn tables(&self) -> Vec<TableId> {
        vec![TableId::new("ks", "t")]
    }

    fn on_write(&self, _table: &TableId, mutation: &Mutation) -> Vec<Mutation> {
        self.seen.lock().unwrap().push(mutation.layout.clone());
        Vec::new()
    }
}

/// An observer reads a write's cells by position, so it is told which columns
/// the stored row uses on every path that shows it one.
#[test]
fn an_observer_is_told_which_columns_a_write_uses() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    let table = TableId::new("ks", "t");
    engine.register_table(test_schema("ks", "t")).unwrap();
    let spy = Arc::new(LayoutSpy {
        seen: Mutex::new(Vec::new()),
    });
    engine.register_observer(spy.clone());
    let altered = altered_schema("ks", "t");
    engine.update_table_schema(&table, altered.clone()).unwrap();

    let row = live_row(ck(1), b"v", 10);
    engine
        .write(&table, &make_key("k"), Arc::new(row.clone()), 10)
        .unwrap();
    engine
        .batch_write(&table, vec![(make_key("k2"), row, 11)])
        .unwrap();

    let expected = Some(Arc::new(ColumnLayout::from_schema(&altered).unwrap()));
    assert_eq!(*spy.seen.lock().unwrap(), [expected.clone(), expected]);
}

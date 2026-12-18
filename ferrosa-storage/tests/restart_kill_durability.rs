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

//! Acknowledged writes must survive a crash that follows a graceful restart
//! (t_25fbffec, P0).
//!
//! The node's boot path (`ferrosa/src/main.rs`) picks its constructor by what
//! the commit-log directory holds: `StorageEngine::open` (replay) when a
//! `commitlog-*.log` file is present, `StorageEngine::new` otherwise. A clean
//! shutdown flushes every table, which deletes every closed segment and leaves
//! the checkpoint behind. [`boot`] reproduces that choice exactly.
//!
//! The crash is simulated by `std::mem::forget` of the engine: no `shutdown`,
//! no `Drop`, so no memtable flush, no final segment flush and no checkpoint
//! write happen on the way down — the same as SIGKILL. What reached the
//! segment file before the "kill" (the `Batch` strategy fsyncs before each
//! write returns) is all the next boot sees, which is also the SIGKILL case:
//! the OS page cache survives a process kill.
//!
//! The real-binary form of the same sequence, with the snapshot and restore
//! taken over the web API, is `ferrosa/tests/restart_kill_durability_process.rs`.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
    TableId,
};

const KEYSPACE: &str = "d";
const TABLE: &str = "t";

/// `CREATE TABLE d.t (k int PRIMARY KEY, v text)`.
fn schema() -> TableSchema {
    TableSchema {
        keyspace: KEYSPACE.to_string(),
        table: TABLE.to_string(),
        key_type: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "v".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        extensions: Default::default(),
    }
}

fn config(dir: &Path) -> StorageEngineConfig {
    StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size: 256 * 1024,
            max_segment_age: Duration::from_secs(60),
            sync_strategy: SyncStrategyConfig::Batch,
            batch: Default::default(),
            log_dir: dir.join("commitlog"),
            checkpoint_dir: dir.join("commitlog"),
            archive: None,
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        // Large: only the explicit flushes in the scenario may flush.
        flush_threshold_bytes: 64 * 1024 * 1024,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 3600,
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

fn table() -> TableId {
    TableId::new(KEYSPACE, TABLE)
}

fn key(k: i32) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(k.to_be_bytes().to_vec()))
}

fn value(k: i32) -> String {
    format!("v-{k}")
}

/// Whether the commit-log dir holds a segment, by the node's own test.
fn has_commitlog_segments(dir: &Path) -> bool {
    let log_dir = dir.join("commitlog");
    let entries = match std::fs::read_dir(&log_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return false,
        Err(e) => panic!("read {}: {e}", log_dir.display()),
    };
    entries.map(|e| e.expect("read dir entry")).any(|e| {
        e.file_name()
            .to_str()
            .is_some_and(|n| n.starts_with("commitlog-") && n.ends_with(".log"))
    })
}

/// Starts the engine the way `ferrosa/src/main.rs` does: replay when segments
/// exist, a fresh engine otherwise; then the table is registered and any
/// replayed mutations applied (the cluster layer's order).
fn boot(dir: &Path) -> StorageEngine {
    if !has_commitlog_segments(dir) {
        let engine = StorageEngine::new(config(dir), None).expect("new engine");
        engine.register_table(schema()).expect("register d.t");
        return engine;
    }
    let (engine, pending) = StorageEngine::open(config(dir), None).expect("open and replay");
    engine.register_table(schema()).expect("register d.t");
    engine
        .replay_mutations(pending)
        .expect("apply replayed mutations");
    engine
}

fn insert(engine: &StorageEngine, keys: std::ops::Range<i32>) {
    for k in keys {
        let ts = 1_000 + i64::from(k);
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(value(k).into_bytes(), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        };
        engine
            .write(&table(), &key(k), Arc::new(row), ts)
            .unwrap_or_else(|e| panic!("acknowledged write k={k}: {e}"));
    }
}

/// The keys in `0..upto` that do not read back with their written value.
fn missing_or_wrong(engine: &StorageEngine, upto: i32) -> Vec<i32> {
    (0..upto)
        .filter(|&k| {
            let partition = engine.read(&table(), &key(k)).expect("read d.t");
            let got = partition
                .as_ref()
                .and_then(|p| p.rows.first())
                .and_then(|r| r.cells.first())
                .and_then(|(_, c)| c.value.as_deref());
            got != Some(value(k).as_bytes())
        })
        .collect()
}

fn assert_all(engine: &StorageEngine, upto: i32, stage: &str) {
    let bad = missing_or_wrong(engine, upto);
    assert!(
        bad.is_empty(),
        "{stage}: {} of {upto} acknowledged keys missing or wrong: {bad:?}",
        bad.len()
    );
}

/// SIGKILL: no shutdown, no Drop, nothing written on the way down.
fn kill(engine: StorageEngine) {
    std::mem::forget(engine);
}

/// The t_25fbffec sequence. `snapshot` flushes every table between the two
/// first batches, which is the only part of `ferrosa-ctl snapshot create`
/// that touches the commit log or the checkpoint.
fn write_restart_write_kill(snapshot: bool) {
    let dir = tempfile::tempdir().expect("temp dir");
    let engine = boot(dir.path());
    insert(&engine, 0..100);
    if snapshot {
        engine.flush(&table()).expect("snapshot flush");
    }
    insert(&engine, 100..150);

    // SIGTERM, then start again on the same data dir.
    engine.shutdown().expect("graceful shutdown");
    drop(engine);
    let engine = boot(dir.path());
    assert_all(&engine, 150, "after the graceful restart");

    insert(&engine, 150..160);
    kill(engine);

    let engine = boot(dir.path());
    assert_all(&engine, 160, "after SIGKILL following a graceful restart");
    engine.shutdown().expect("final shutdown");
}

/// The repro from t_25fbffec: snapshot, graceful restart, write, SIGKILL.
#[test]
fn writes_after_a_graceful_restart_survive_a_kill_with_a_snapshot() {
    write_restart_write_kill(true);
}

/// The same without the snapshot: the graceful shutdown's own flush suffices.
#[test]
fn writes_after_a_graceful_restart_survive_a_kill_without_a_snapshot() {
    write_restart_write_kill(false);
}

/// Restore-on-boot (`StorageEngine::open_from_snapshot`) and a boot that finds
/// no segment file both build the engine with `StorageEngine::new` on a data
/// dir whose commit-log checkpoint survives from the previous lifetime. The
/// writes taken after that boot must survive the next SIGKILL.
#[test]
fn writes_after_a_fresh_engine_on_an_old_checkpoint_survive_a_kill() {
    let dir = tempfile::tempdir().expect("temp dir");
    let engine = boot(dir.path());
    insert(&engine, 0..100);
    engine.flush(&table()).expect("snapshot flush");
    insert(&engine, 100..150);
    engine.shutdown().expect("graceful shutdown");
    drop(engine);

    let engine = StorageEngine::new(config(dir.path()), None).expect("new engine");
    engine.register_table(schema()).expect("register d.t");
    assert_all(&engine, 150, "after the restart through StorageEngine::new");
    insert(&engine, 150..160);
    kill(engine);

    let engine = boot(dir.path());
    assert_all(
        &engine,
        160,
        "after SIGKILL following a StorageEngine::new boot",
    );
    engine.shutdown().expect("final shutdown");
}

/// Positive control: the same writes and SIGKILL with no graceful restart
/// before it, twice. Proves the harness rebuilds data from the commit log.
#[test]
fn writes_survive_repeated_kills_without_a_graceful_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let engine = boot(dir.path());
    insert(&engine, 0..100);
    engine.flush(&table()).expect("snapshot flush");
    insert(&engine, 100..150);
    kill(engine);

    let engine = boot(dir.path());
    assert_all(&engine, 150, "after the first SIGKILL");
    insert(&engine, 150..160);
    kill(engine);

    let engine = boot(dir.path());
    assert_all(&engine, 160, "after the second SIGKILL");
    engine.shutdown().expect("final shutdown");
}

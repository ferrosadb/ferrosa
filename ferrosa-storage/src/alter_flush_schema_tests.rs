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

//! Regression: a memtable replayed from a post-`ALTER TABLE ADD` commit log
//! against a STALE persisted table schema must still flush, and the added
//! column must read back.
//!
//! Field shape (`specs/implemented/bug-flush-cell-col-idx-out-of-range-audit-log.md`):
//! three nodes restarted onto a binary, replayed their commit log, and every
//! flush of `agent_memory.audit_log` failed forever with
//! `cell col_idx 5 is out of range (num_columns=4)`. The rows had been written
//! after an `ALTER TABLE ADD` (so they carry the POST-ALTER ordinals), but the
//! schema restored from the node's persisted file was still PRE-ALTER, so the
//! memtable was bound to a 4-column layout that could not hold a `col_idx 5`
//! cell.
//!
//! The fix: when a sealed memtable's rows do not fit the schema it was bound
//! to, but the rotation's TARGET schema (the committed, post-ALTER one that a
//! recovering Raft state machine hands to `update_table_schema`) does fit them,
//! the flush encodes under the target. That is the schema the rows were
//! actually written with, so no data is dropped and the added column reads
//! back.
//!
//! Uses `storage-schema.json` (a flat `Vec<TableSchema>`), the file the
//! storage engine itself persists and restores at `open` when no registry
//! `schema.json` exists. A stale copy of it is exactly what an older binary
//! leaves behind.

use std::path::Path;
use std::sync::Arc;

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

use crate::{CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, TableId};

const UTF8: &str = "org.apache.cassandra.db.marshal.UTF8Type";
const INT32: &str = "org.apache.cassandra.db.marshal.Int32Type";

fn column(name: &str, type_name: &str) -> ColumnDefinition {
    ColumnDefinition {
        name: name.to_string(),
        type_name: type_name.to_string(),
    }
}

/// `(pk text, ck int, m text, n text)` — two regular columns at flat ordinals
/// 0 and 1, mirroring `audit_log`'s four regular columns.
fn pre_alter_schema(table: &str) -> TableSchema {
    TableSchema {
        keyspace: "ks".to_string(),
        table: table.to_string(),
        key_type: UTF8.to_string(),
        clustering_columns: vec![column("ck", INT32)],
        static_columns: vec![],
        regular_columns: vec![column("m", UTF8), column("n", UTF8)],
        extensions: Default::default(),
    }
}

/// The same table after `ALTER TABLE ... ADD z text`. Regular columns are
/// ordered by name, so `z` is appended last: flat ordinals `m`=0, `n`=1,
/// `z`=2. A row that sets `z` carries `col_idx 2`, which the stale 2-column
/// schema cannot represent — the exact `col_idx 5 out of range
/// (num_columns=4)` shape from the field.
fn post_alter_schema(table: &str) -> TableSchema {
    let mut schema = pre_alter_schema(table);
    schema.regular_columns.push(column("z", UTF8));
    schema
}

/// A test engine whose config never auto-flushes, so a test decides when.
fn engine(dir: &Path) -> StorageEngine {
    let config = StorageEngineConfig {
        commit_log: CommitLogConfig {
            log_dir: dir.join("commitlog"),
            checkpoint_dir: dir.join("commitlog"),
            archive: None,
            ..CommitLogConfig::default()
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 64 * 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: u64::MAX,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 100_000,
        data_dir: dir.to_path_buf(),
        index_backend: crate::index::IndexBackendConfig::Local,
        auth_enabled: false,
        auth_warn: false,
        write_verify: true,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 4,
        cache_hot_window_secs: 900,
    };
    StorageEngine::new(config, None).unwrap()
}

fn reopen(dir: &Path) -> StorageEngine {
    let config = StorageEngineConfig {
        commit_log: CommitLogConfig {
            log_dir: dir.join("commitlog"),
            checkpoint_dir: dir.join("commitlog"),
            archive: None,
            ..CommitLogConfig::default()
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 64 * 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: u64::MAX,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 100_000,
        data_dir: dir.to_path_buf(),
        index_backend: crate::index::IndexBackendConfig::Local,
        auth_enabled: false,
        auth_warn: false,
        write_verify: true,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 4,
        cache_hot_window_secs: 900,
    };
    let (engine, pending) = StorageEngine::open(config, None).unwrap();
    engine
        .replay_mutations(pending)
        .expect("deferred replay must apply once the table is registered");
    engine
}

fn key(pk: &str) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(pk.as_bytes().to_vec()))
}

fn row(cells: &[(u16, &[u8])], ts: i64) -> Row {
    Row {
        clustering: 1i32.to_be_bytes().to_vec(),
        cells: cells
            .iter()
            .map(|(idx, v)| (*idx, CellValue::live(v.to_vec(), ts)))
            .collect(),
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    }
}

/// The same table after `ALTER TABLE ... ADD a text`. `a` sorts BEFORE `m`
/// and `n`, so the flat ordinals SHIFT: `a`=0, `m`=1, `n`=2. A pre-ALTER row's
/// `m`=0 means `a` under this schema, so the two layouts are NOT
/// ordinal-compatible.
fn post_alter_schema_sorting_first(table: &str) -> TableSchema {
    let mut schema = pre_alter_schema(table);
    schema.regular_columns.insert(0, column("a", UTF8));
    schema
}

/// Write a stale `storage-schema.json` holding the pre-ALTER table, the way an
/// older binary (or a crash before the post-ALTER persist) leaves it.
fn write_stale_storage_schema(dir: &Path, table: &str) {
    write_storage_schema(dir, pre_alter_schema(table));
}

/// Write `storage-schema.json` holding exactly `schema`.
fn write_storage_schema(dir: &Path, schema: TableSchema) {
    let stale = vec![schema];
    let bytes = serde_json::to_vec_pretty(&stale).unwrap();
    std::fs::write(dir.join("storage-schema.json"), bytes).unwrap();
    // A stale registry `schema.json` is the same hazard; make sure `open` reads
    // the flat storage file we control rather than a leftover registry one.
    let _ = std::fs::remove_file(dir.join("schema.json"));
}

/// Read one row's cells back, flattened to `(ordinal, value)`.
fn read_cells(engine: &StorageEngine, tid: &TableId, pk: &str) -> Vec<(u16, Vec<u8>)> {
    let partition = engine
        .read(tid, &key(pk))
        .expect("read must succeed")
        .expect("row must exist");
    partition
        .rows
        .iter()
        .flat_map(|r| r.cells.iter())
        .filter_map(|(idx, cell)| cell.value.as_ref().map(|v| (*idx, v.as_slice().to_vec())))
        .collect()
}

/// Positive control: the LIVE path. `ALTER TABLE ADD`, then write a row that
/// sets the new column, then flush and read it back — no restart, no stale
/// file. This path is already correct on `main`; it guards the fix against
/// regressing the ordinary ALTER flow.
#[test]
fn alter_add_then_write_new_column_and_flush_reads_back_live() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    let tid = TableId::new("ks", "live");
    engine.register_table(pre_alter_schema("live")).unwrap();

    // A pre-ALTER row, flushed under the 2-column schema.
    engine
        .write(
            &tid,
            &key("k1"),
            Arc::new(row(&[(0, b"m0"), (1, b"n0")], 1000)),
            1000,
        )
        .unwrap();
    engine.flush(&tid).unwrap();

    // ALTER TABLE ADD z text.
    engine
        .update_table_schema(&tid, post_alter_schema("live"))
        .unwrap();

    // A post-ALTER row that sets the added column (flat ordinal 2).
    engine
        .write(
            &tid,
            &key("k2"),
            Arc::new(row(&[(0, b"m1"), (1, b"n1"), (2, b"z1")], 2000)),
            2000,
        )
        .unwrap();

    engine
        .flush(&tid)
        .expect("a post-ALTER flush must encode under the new schema");

    let cells = read_cells(&engine, &tid, "k2");
    assert!(
        cells.iter().any(|(idx, v)| *idx == 2 && v == b"z1"),
        "the added column must read back at its new ordinal 2; got {cells:?}"
    );
}

/// THE BUG. Simulate a restart onto a node whose persisted schema is stale:
///
/// 1. Build the table, write a pre-ALTER row, flush (persists the 2-column
///    schema).
/// 2. `ALTER TABLE ADD z`, write a post-ALTER row that sets `z` (flat ordinal
///    2), make the commit log durable, and DON'T flush it.
/// 3. Overwrite `storage-schema.json` with the stale pre-ALTER table — the
///    state an older binary / crashed-before-persist node restarts from.
/// 4. Reopen: replay binds the post-ALTER row to the stale 2-column schema.
/// 5. A recovering Raft state machine hands the committed post-ALTER schema to
///    `update_table_schema`, which rotates the memtable and must flush it.
///
/// On `main` the rotation's flush serializes the sealed memtable under its
/// stale bound schema and the writer refuses the `col_idx 2` cell, so the
/// flush fails forever. After the fix it encodes under the committed schema,
/// the data reaches an SSTable, and `z` reads back.
#[test]
fn replayed_post_alter_rows_flush_against_the_stale_file_schema() {
    let dir = tempfile::tempdir().unwrap();
    let tid = TableId::new("ks", "recovered");

    {
        let engine = engine(dir.path());
        engine
            .register_table(pre_alter_schema("recovered"))
            .unwrap();

        engine
            .write(
                &tid,
                &key("k1"),
                Arc::new(row(&[(0, b"m0"), (1, b"n0")], 1000)),
                1000,
            )
            .unwrap();
        engine.flush(&tid).unwrap();

        engine
            .update_table_schema(&tid, post_alter_schema("recovered"))
            .unwrap();

        // Post-ALTER row: sets the new column at flat ordinal 2.
        engine
            .write(
                &tid,
                &key("k2"),
                Arc::new(row(&[(0, b"m1"), (1, b"n1"), (2, b"z1")], 2000)),
                2000,
            )
            .unwrap();

        engine.force_commit_log_sync().unwrap();
        // Leave WITHOUT flushing: the post-ALTER row lives only in the WAL.
    }

    // The persisted schema the node restarts from is stale (pre-ALTER).
    write_stale_storage_schema(dir.path(), "recovered");

    let engine = reopen(dir.path());

    // A recovering cluster state machine reconciles the committed schema the
    // same way `sync_schema_and_engine_from_state` does.
    engine
        .update_table_schema(&tid, post_alter_schema("recovered"))
        .expect("recovery must reconcile the committed schema and flush the replayed memtable");

    // The replayed row must now be durable in an SSTable, and the added column
    // must read back at its post-ALTER ordinal.
    engine
        .flush(&tid)
        .expect("a second flush after recovery must also succeed");

    let cells = read_cells(&engine, &tid, "k2");
    assert!(
        cells.iter().any(|(idx, v)| *idx == 2 && v == b"z1"),
        "the replayed added column must survive recovery and read back at ordinal 2; got {cells:?}"
    );
    assert!(
        cells.iter().any(|(idx, v)| *idx == 0 && v == b"m1"),
        "the replayed original columns must also survive; got {cells:?}"
    );
}

/// Leave a commit log whose ONE replayed memtable holds both a pre-ALTER row
/// (`k1`: `m`, `n` at ordinals 0, 1) and a post-ALTER row (`k2`, whose cells
/// are at `post_cells`), with the persisted schema file stale (pre-ALTER).
/// Neither row is flushed, so restart replays both into a memtable bound to
/// the stale schema.
fn leave_mixed_commit_log(dir: &Path, table: &str, post_cells: &[(u16, &[u8])]) {
    let engine = engine(dir);
    let tid = TableId::new("ks", table);
    engine.register_table(pre_alter_schema(table)).unwrap();
    engine
        .write(
            &tid,
            &key("k1"),
            Arc::new(row(&[(0, b"m0"), (1, b"n0")], 1000)),
            1000,
        )
        .unwrap();
    // The post-ALTER row reaches the WAL under the pre-ALTER registration, the
    // way a lagging replica or an older binary leaves it: the memtable's
    // per-cell validator skips an ordinal past the schema.
    engine
        .write(&tid, &key("k2"), Arc::new(row(post_cells, 2000)), 2000)
        .unwrap();
    engine.force_commit_log_sync().unwrap();
    drop(engine);
    write_stale_storage_schema(dir, table);
}

/// The restart/replay variant with BOTH generations of row in one memtable,
/// where the added column sorts LAST so every pre-ALTER ordinal means the same
/// column under the target schema. The flush must encode under the target,
/// both rows must read back with their own values, and both must survive a
/// second restart (the data reached an SSTable or is still replayable: nothing
/// in the memtable or the commit log was dropped).
#[test]
fn replayed_mixed_rows_with_appended_column_flush_and_survive_a_second_restart() {
    let dir = tempfile::tempdir().unwrap();
    let table = "mixed_append";
    let tid = TableId::new("ks", table);
    leave_mixed_commit_log(dir.path(), table, &[(0, b"m1"), (1, b"n1"), (2, b"z1")]);

    {
        let engine = reopen(dir.path());
        engine
            .update_table_schema(&tid, post_alter_schema(table))
            .expect("an appended column keeps every pre-ALTER ordinal valid under the target");
        engine.flush(&tid).expect("a later flush must also succeed");
        assert_eq!(
            read_cells(&engine, &tid, "k1"),
            vec![(0, b"m0".to_vec()), (1, b"n0".to_vec())],
            "the pre-ALTER row must keep m and n"
        );
        assert_eq!(
            read_cells(&engine, &tid, "k2"),
            vec![
                (0, b"m1".to_vec()),
                (1, b"n1".to_vec()),
                (2, b"z1".to_vec())
            ],
            "the post-ALTER row must keep m, n and the added z"
        );
    }

    // Second restart, now from a CURRENT schema file.
    write_storage_schema(dir.path(), post_alter_schema(table));
    let engine = reopen(dir.path());
    assert_eq!(
        read_cells(&engine, &tid, "k1"),
        vec![(0, b"m0".to_vec()), (1, b"n0".to_vec())],
        "k1 must survive the second restart"
    );
    assert_eq!(
        read_cells(&engine, &tid, "k2"),
        vec![
            (0, b"m1".to_vec()),
            (1, b"n1".to_vec()),
            (2, b"z1".to_vec())
        ],
        "k2 must survive the second restart"
    );
}

/// The same mixed memtable, but the added column `a` sorts FIRST, so the flat
/// ordinals shift (`specs/implemented/pre-alter-rows-stale-cell-ordinals.md`).
/// The target schema "fits" every ordinal, yet encoding the pre-ALTER row under
/// it would silently file `m0` under `a`. No single schema encodes this
/// memtable correctly, so the flush must REFUSE loudly through the writer's
/// bounds check, and the rows must stay in the memtable and the commit log.
#[test]
fn replayed_mixed_rows_with_shifted_ordinals_refuse_rather_than_misattribute() {
    let dir = tempfile::tempdir().unwrap();
    let table = "mixed_shift";
    let tid = TableId::new("ks", table);
    leave_mixed_commit_log(dir.path(), table, &[(0, b"a1"), (1, b"m1"), (2, b"n1")]);

    {
        let engine = reopen(dir.path());
        let err = engine
            .update_table_schema(&tid, post_alter_schema_sorting_first(table))
            .expect_err("a target whose ordinals shifted must not be used to encode old rows");
        let msg = err.to_string();
        assert!(
            msg.contains("out of range") && msg.contains("ks.mixed_shift"),
            "the refusal must be the writer's bounds check, naming the table; got: {msg}"
        );
        assert_eq!(
            read_cells(&engine, &tid, "k1"),
            vec![(1, b"m0".to_vec()), (2, b"n0".to_vec())],
            "the refused rows must stay readable, m and n under their own columns \
             (the ALTER published a, m, n)"
        );
        assert_eq!(
            read_cells(&engine, &tid, "k2"),
            vec![
                (0, b"a1".to_vec()),
                (1, b"m1".to_vec()),
                (2, b"n1".to_vec())
            ],
            "a row already numbered by the new columns is not renumbered again"
        );
    }

    // Nothing was dropped from the commit log: a restart replays both rows.
    write_stale_storage_schema(dir.path(), table);
    let engine = reopen(dir.path());
    assert_eq!(
        read_cells(&engine, &tid, "k1"),
        vec![(0, b"m0".to_vec()), (1, b"n0".to_vec())],
        "k1 must still replay from the commit log"
    );
    assert_eq!(
        read_cells(&engine, &tid, "k2"),
        vec![
            (0, b"a1".to_vec()),
            (1, b"m1".to_vec()),
            (2, b"n1".to_vec())
        ],
        "k2 must still replay from the commit log"
    );
}

/// The writer's bounds check is KEPT, and the failure it raises names the
/// table and the column count on both sides.
///
/// A row whose ordinal fits neither the memtable's bound schema nor the
/// rotation's target schema cannot be encoded by any schema. The flush must
/// still FAIL LOUD rather than write it to the wrong column or drop it, and
/// the error the caller sees must name the table and both column counts — not
/// the writer's bare `cell col_idx N is out of range (num_columns=M)`.
#[test]
fn an_unencodable_row_still_fails_loud_naming_the_table_and_both_schemas() {
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    let tid = TableId::new("ks", "unencodable");
    engine
        .register_table(pre_alter_schema("unencodable"))
        .unwrap();

    // Flat ordinal 9 fits neither the 2-column pre-ALTER schema nor the
    // 3-column post-ALTER one. The memtable's per-cell validator skips an
    // ordinal past the schema, so this row reaches the flush and only the
    // writer's bounds check can refuse it — which is exactly the check the
    // fix must not weaken.
    engine
        .write(
            &tid,
            &key("k1"),
            Arc::new(row(&[(0, b"m0"), (9, b"junk")], 1000)),
            1000,
        )
        .unwrap();

    // Force a schema rotation so the flush runs its out-of-range detection and
    // reaches the "neither schema holds it" branch.
    engine
        .update_table_schema(&tid, post_alter_schema("unencodable"))
        .expect_err("a row that fits no schema must fail the flush, not be written");

    let err = engine
        .flush(&tid)
        .expect_err("the memtable with an unencodable row must keep failing loud");
    let msg = err.to_string();
    assert!(
        msg.contains("ks.unencodable"),
        "the flush error must name the table; got: {msg}"
    );
    assert!(
        msg.contains("out of range"),
        "the writer's bounds check must still be the refusal; got: {msg}"
    );
    assert!(
        msg.contains("bound to schema with 2 column(s)"),
        "the error must name the bound schema's column count; got: {msg}"
    );
    assert!(
        msg.contains("target schema has 3 column(s)"),
        "the error must name the target schema's column count; got: {msg}"
    );
}

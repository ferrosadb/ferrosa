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

//! Integration tests for StorageEngine end-to-end workflows.

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use std::sync::Arc;

use std::path::Path;
use std::time::Duration;

use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
    TableId,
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
    StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size: 256 * 1024, // 256 KB — must fit largest mutation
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

fn make_row(value: &[u8], timestamp: i64) -> Row {
    Row {
        clustering: vec![0x00, 0x00, 0x00, 0x01],
        cells: vec![(0, CellValue::live(value.to_vec(), timestamp))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
    }
}

/// Write → read round trip through the engine.
#[test]
fn write_read_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();

    let schema = test_schema("ks", "users");
    engine.register_table(schema).unwrap();

    let tid = TableId::new("ks", "users");
    let keys: Vec<_> = (0..10).map(|i| make_key(&format!("user_{i}"))).collect();

    // Write 10 partitions.
    for (i, key) in keys.iter().enumerate() {
        let ts = (i as i64 + 1) * 1000;
        engine
            .write(
                &tid,
                key,
                Arc::new(make_row(format!("value_{i}").as_bytes(), ts)),
                ts,
            )
            .unwrap();
    }

    // Read all back.
    for (i, key) in keys.iter().enumerate() {
        let result = engine.read(&tid, key).unwrap();
        assert!(result.is_some(), "key user_{i} should exist");
        let p = result.unwrap();
        assert_eq!(
            p.rows[0].cells[0].1.value.as_deref(),
            Some(format!("value_{i}").as_bytes())
        );
    }

    engine.shutdown().unwrap();
}

/// Write → flush → read: data survives flush to SSTable.
#[test]
fn write_flush_read() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();

    let schema = test_schema("ks", "orders");
    engine.register_table(schema).unwrap();

    let tid = TableId::new("ks", "orders");

    // Write data.
    for i in 0..5 {
        let key = make_key(&format!("order_{i}"));
        engine
            .write(
                &tid,
                &key,
                Arc::new(make_row(b"pending", 1000 + i)),
                1000 + i,
            )
            .unwrap();
    }

    // Flush.
    engine.flush(&tid).unwrap();
    assert_eq!(engine.sstable_count(&tid), 1);
    assert_eq!(engine.memtable_size(&tid), 0);

    // All data still readable from SSTable.
    for i in 0..5 {
        let key = make_key(&format!("order_{i}"));
        let result = engine.read(&tid, &key).unwrap();
        assert!(result.is_some(), "order_{i} should be readable after flush");
    }

    engine.shutdown().unwrap();
}

/// Write → flush → write more → read: memtable + SSTable merge.
#[test]
fn write_flush_write_read_merges() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();

    let schema = test_schema("ks", "events");
    engine.register_table(schema).unwrap();

    let tid = TableId::new("ks", "events");
    let key = make_key("evt_1");

    // Write old value and flush.
    engine
        .write(&tid, &key, Arc::new(make_row(b"old_data", 1000)), 1000)
        .unwrap();
    engine.flush(&tid).unwrap();

    // Write new value (stays in memtable).
    engine
        .write(&tid, &key, Arc::new(make_row(b"new_data", 2000)), 2000)
        .unwrap();

    // Read should merge and return the newer value.
    let result = engine.read(&tid, &key).unwrap().unwrap();
    assert_eq!(
        result.rows[0].cells[0].1.value.as_deref(),
        Some(b"new_data".as_slice())
    );
    assert_eq!(result.rows[0].cells[0].1.timestamp, 2000);

    engine.shutdown().unwrap();
}

/// Multiple flushes accumulate SSTables; all data remains readable.
#[test]
fn multiple_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();

    let schema = test_schema("ks", "logs");
    engine.register_table(schema).unwrap();

    let tid = TableId::new("ks", "logs");

    for batch in 0..3 {
        for i in 0..5 {
            let key = make_key(&format!("batch{batch}_entry{i}"));
            let ts = (batch * 1000 + i) as i64;
            engine
                .write(&tid, &key, Arc::new(make_row(b"log_data", ts)), ts)
                .unwrap();
        }
        engine.flush(&tid).unwrap();
    }

    assert_eq!(engine.sstable_count(&tid), 3);

    // All 15 entries readable.
    for batch in 0..3 {
        for i in 0..5 {
            let key = make_key(&format!("batch{batch}_entry{i}"));
            assert!(engine.read(&tid, &key).unwrap().is_some());
        }
    }

    engine.shutdown().unwrap();
}

/// Multi-table isolation: writes to one table don't affect another.
#[test]
fn multi_table_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();

    engine.register_table(test_schema("ks", "table_a")).unwrap();
    engine.register_table(test_schema("ks", "table_b")).unwrap();

    let tid_a = TableId::new("ks", "table_a");
    let tid_b = TableId::new("ks", "table_b");
    let key = make_key("shared_key");

    engine
        .write(&tid_a, &key, Arc::new(make_row(b"from_a", 1000)), 1000)
        .unwrap();
    engine
        .write(&tid_b, &key, Arc::new(make_row(b"from_b", 2000)), 2000)
        .unwrap();

    // Each table sees its own data.
    let a = engine.read(&tid_a, &key).unwrap().unwrap();
    assert_eq!(
        a.rows[0].cells[0].1.value.as_deref(),
        Some(b"from_a".as_slice())
    );

    let b = engine.read(&tid_b, &key).unwrap().unwrap();
    assert_eq!(
        b.rows[0].cells[0].1.value.as_deref(),
        Some(b"from_b".as_slice())
    );

    // Flush one table, other is unaffected.
    engine.flush(&tid_a).unwrap();
    assert_eq!(engine.sstable_count(&tid_a), 1);
    assert_eq!(engine.sstable_count(&tid_b), 0);

    engine.shutdown().unwrap();
}

/// Concurrent writers to the same table produce no data loss.
#[test]
fn concurrent_writers() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();

    let schema = test_schema("ks", "concurrent");
    engine.register_table(schema).unwrap();

    let tid = TableId::new("ks", "concurrent");
    let engine = std::sync::Arc::new(engine);

    let threads: Vec<_> = (0..4)
        .map(|t| {
            let engine = std::sync::Arc::clone(&engine);
            let tid = tid.clone();
            std::thread::spawn(move || {
                for i in 0..25 {
                    let key = make_key(&format!("t{t}_k{i}"));
                    let ts = (t * 1000 + i) as i64;
                    engine
                        .write(&tid, &key, Arc::new(make_row(b"val", ts)), ts)
                        .unwrap();
                }
            })
        })
        .collect();

    for t in threads {
        t.join().unwrap();
    }

    // All 100 writes should be readable.
    let mut found = 0;
    for t in 0..4 {
        for i in 0..25 {
            let key = make_key(&format!("t{t}_k{i}"));
            if engine.read(&tid, &key).unwrap().is_some() {
                found += 1;
            }
        }
    }
    assert_eq!(found, 100, "all 100 writes should be readable");

    engine.shutdown().unwrap();
}

/// Write 2000 unique keys, flush once, read all back.
/// Tests the SSTable writer/reader pipeline for large partition counts.
#[test]
fn flush_2000_keys_all_readable() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();
    engine.register_table(test_schema("load", "data")).unwrap();
    let tid = TableId::new("load", "data");

    for i in 0..2000u64 {
        let key = make_key(&format!("k{i:06}"));
        let ts = i as i64;
        engine
            .write(
                &tid,
                &key,
                Arc::new(make_row(format!("v{i}").as_bytes(), ts)),
                ts,
            )
            .unwrap();
    }

    engine.flush(&tid).unwrap();

    let mut missing = 0;
    for i in 0..2000u64 {
        let key = make_key(&format!("k{i:06}"));
        if engine.read(&tid, &key).unwrap().is_none() {
            missing += 1;
            if missing <= 3 {
                eprintln!("MISSING after single flush: k{i:06}");
            }
        }
    }

    assert_eq!(
        missing, 0,
        "data loss: {missing}/2000 keys missing after single flush"
    );
    engine.shutdown().unwrap();
}

/// 1000 unique keys across 20 flush cycles — no data loss.
/// Mimics the loadgen pattern without concurrency to isolate
/// whether data loss is a flush/SSTable bug or a concurrency bug.
#[test]
fn many_flushes_no_data_loss() {
    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = StorageEngine::new(config, None).unwrap();
    engine.register_table(test_schema("load", "data")).unwrap();
    let tid = TableId::new("load", "data");

    // Write 1000 unique keys across 20 flush cycles.
    for batch in 0..20u64 {
        for i in 0..50u64 {
            let key_idx = batch * 50 + i;
            let key = make_key(&format!("k{key_idx:06}"));
            let ts = key_idx as i64 * 1000;
            engine
                .write(
                    &tid,
                    &key,
                    Arc::new(make_row(format!("v{key_idx}").as_bytes(), ts)),
                    ts,
                )
                .unwrap();
        }
        engine.flush(&tid).unwrap();
    }

    // Read back all 1000 keys.
    let mut missing = Vec::new();
    for i in 0..1000u64 {
        let key = make_key(&format!("k{i:06}"));
        if engine.read(&tid, &key).unwrap().is_none() {
            missing.push(format!("k{i:06}"));
        }
    }

    assert!(
        missing.is_empty(),
        "data loss: {}/1000 keys missing after 20 flushes: {:?}",
        missing.len(),
        &missing[..missing.len().min(10)]
    );

    engine.shutdown().unwrap();
}

/// Single writer + concurrent flusher — isolates flush race from write contention.
#[test]
fn single_writer_concurrent_flush_no_data_loss() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = Arc::new(StorageEngine::new(config, None).unwrap());
    engine.register_table(test_schema("load", "data")).unwrap();
    let tid = TableId::new("load", "data");

    let stop = Arc::new(AtomicBool::new(false));
    let counter = Arc::new(AtomicU64::new(0));

    // Single writer thread
    let eng = engine.clone();
    let tid_w = tid.clone();
    let stop_w = stop.clone();
    let counter_w = counter.clone();
    let writer = std::thread::spawn(move || {
        let mut ts = 0i64;
        while !stop_w.load(Ordering::Relaxed) {
            let idx = counter_w.fetch_add(1, Ordering::SeqCst);
            let key = make_key(&format!("k{idx:08}"));
            ts += 1;
            let _ = eng.write(
                &tid_w,
                &key,
                Arc::new(make_row(format!("v{idx}").as_bytes(), ts)),
                ts,
            );
        }
    });

    // Main thread flushes rapidly for 3 seconds.
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_secs(3) {
        std::thread::sleep(Duration::from_millis(50));
        let _ = engine.flush(&tid);
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();
    engine.flush(&tid).unwrap();

    let total = counter.load(Ordering::SeqCst);
    let mut missing = 0u64;
    for i in 0..total {
        let key = make_key(&format!("k{i:08}"));
        if engine.read(&tid, &key).unwrap().is_none() {
            missing += 1;
        }
    }

    assert_eq!(
        missing, 0,
        "data loss: {missing}/{total} keys missing with single writer + concurrent flush"
    );
    engine.shutdown().unwrap();
}

/// Concurrent writes + periodic flushes — reproduces the loadgen data loss.
/// 8 writers, main thread flushes every 50ms for 10 seconds, 5000 key space.
#[test]
fn concurrent_writes_with_flushes_no_data_loss() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let config = test_engine_config(dir.path());
    let engine = Arc::new(StorageEngine::new(config, None).unwrap());
    engine.register_table(test_schema("load", "data")).unwrap();
    let tid = TableId::new("load", "data");

    let stop = Arc::new(AtomicBool::new(false));
    let counter = Arc::new(AtomicU64::new(0));
    let written_keys = Arc::new(parking_lot::Mutex::new(
        std::collections::HashSet::<u64>::new(),
    ));

    let mut handles = vec![];
    for worker in 0..8u64 {
        let eng = engine.clone();
        let tid = tid.clone();
        let stop = stop.clone();
        let counter = counter.clone();
        let wk = written_keys.clone();
        handles.push(std::thread::spawn(move || {
            let mut ts = worker * 10_000_000;
            let mut local_counter = worker;
            while !stop.load(Ordering::Relaxed) {
                // Use a 5000 key space to create overwrites (like the loadgen).
                let key_idx = local_counter % 5000;
                local_counter += 8; // stride by worker count
                let key = make_key(&format!("k{key_idx:08}"));
                ts += 1;
                match eng.write(
                    &tid,
                    &key,
                    Arc::new(make_row(format!("v{ts}").as_bytes(), ts as i64)),
                    ts as i64,
                ) {
                    Ok(()) => {
                        counter.fetch_add(1, Ordering::SeqCst);
                        wk.lock().insert(key_idx);
                    }
                    Err(_) => {
                        // Write failed — don't count it.
                    }
                }
            }
        }));
    }

    // Flush for 10 seconds.
    let start = std::time::Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(50));
        let _ = engine.flush(&tid);
    }
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        h.join().unwrap();
    }

    // Final flush.
    engine.flush(&tid).unwrap();

    // Read back only keys that were successfully written.
    let total_ops = counter.load(Ordering::SeqCst);
    let keys = written_keys.lock().clone();
    let mut missing = 0u64;
    for &key_idx in &keys {
        let key = make_key(&format!("k{key_idx:08}"));
        if engine.read(&tid, &key).unwrap().is_none() {
            missing += 1;
        }
    }
    let read_errors = engine.sstable_read_errors(&tid);
    eprintln!(
        "[TEST] total_ops={total_ops}, unique_keys={}, missing={missing}, read_errors={read_errors}, sstables={}",
        keys.len(),
        engine.sstable_count(&tid)
    );

    assert_eq!(
        missing,
        0,
        "data loss: {missing}/{} written keys missing after concurrent write+flush",
        keys.len()
    );

    engine.shutdown().unwrap();
}

/// A partition-level DELETE of rows that were already flushed reaches the next
/// flush as a partition holding only a deletion (no rows, no static row). Flush
/// used to drop such a partition as "empty", losing the delete: the older
/// SSTable's rows read back as live again.
#[test]
fn a_partition_delete_survives_its_own_flush() {
    let dir = tempfile::tempdir().unwrap();
    let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
    engine.register_table(test_schema("ks", "deletes")).unwrap();
    let tid = TableId::new("ks", "deletes");
    let key = make_key("k");

    engine
        .write(&tid, &key, Arc::new(make_row(b"v", 1000)), 1000)
        .unwrap();
    engine.flush(&tid).unwrap();

    let delete = Row {
        clustering: vec![],
        cells: vec![],
        deletion: DeletionTime::new(2000, 1_000_000_000),
        primary_key_liveness: LivenessInfo::NONE,
    };
    engine.write(&tid, &key, Arc::new(delete), 2000).unwrap();
    let live_rows = |engine: &StorageEngine| {
        engine
            .read(&tid, &key)
            .unwrap()
            .map_or(0, |partition| partition.rows.len())
    };
    assert_eq!(
        live_rows(&engine),
        0,
        "precondition: the memtable delete suppresses the row"
    );

    engine.flush(&tid).unwrap();
    assert_eq!(
        live_rows(&engine),
        0,
        "the delete must still suppress the row once it is flushed"
    );
    assert_eq!(
        engine.sstable_count(&tid),
        2,
        "the delete is flushed to its own SSTable"
    );

    engine.shutdown().unwrap();
}

fn count_present(engine: &StorageEngine, table_id: &TableId, keys: &[DecoratedKey]) -> usize {
    keys.iter()
        .filter(|key| engine.read(table_id, key).unwrap().is_some())
        .count()
}

#[test]
fn restart_does_not_reduce_durable_state_counts() {
    let dir = tempfile::tempdir().unwrap();
    let table_a = TableId::new("durable", "table_a");
    let table_b = TableId::new("durable", "table_b");
    let keys_a: Vec<_> = (0..8).map(|i| make_key(&format!("a_{i}"))).collect();
    let keys_b: Vec<_> = (0..5).map(|i| make_key(&format!("b_{i}"))).collect();

    {
        let engine = StorageEngine::new(test_engine_config(dir.path()), None).unwrap();
        engine
            .register_table(test_schema("durable", "table_a"))
            .unwrap();
        engine
            .register_table(test_schema("durable", "table_b"))
            .unwrap();
        for (i, key) in keys_a.iter().enumerate() {
            engine
                .write(
                    &table_a,
                    key,
                    Arc::new(make_row(b"a", 1000 + i as i64)),
                    1000 + i as i64,
                )
                .unwrap();
        }
        for (i, key) in keys_b.iter().enumerate() {
            engine
                .write(
                    &table_b,
                    key,
                    Arc::new(make_row(b"b", 2000 + i as i64)),
                    2000 + i as i64,
                )
                .unwrap();
        }
        engine.flush(&table_a).unwrap();
        engine.flush(&table_b).unwrap();

        assert_eq!(count_present(&engine, &table_a, &keys_a), keys_a.len());
        assert_eq!(count_present(&engine, &table_b, &keys_b), keys_b.len());
    }

    let (engine, pending) = StorageEngine::open(test_engine_config(dir.path()), None).unwrap();
    engine
        .register_table(test_schema("durable", "table_a"))
        .unwrap();
    engine
        .register_table(test_schema("durable", "table_b"))
        .unwrap();
    engine.replay_mutations(pending).unwrap();

    let after_a = count_present(&engine, &table_a, &keys_a);
    let after_b = count_present(&engine, &table_b, &keys_b);
    assert!(
        after_a >= keys_a.len(),
        "restart reduced table_a durable row count: before={}, after={after_a}",
        keys_a.len()
    );
    assert!(
        after_b >= keys_b.len(),
        "restart reduced table_b durable row count: before={}, after={after_b}",
        keys_b.len()
    );
    assert!(
        after_a + after_b >= keys_a.len() + keys_b.len(),
        "aggregate durable row count regressed across restart"
    );
}

#[test]
fn count_monotonicity_across_restart_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let table_id = TableId::new("durable", "monotonic");
    let mut keys = Vec::new();
    let mut previous_count = 0usize;

    for cycle in 0..3 {
        {
            let (engine, pending) = if cycle == 0 {
                (
                    StorageEngine::new(test_engine_config(dir.path()), None).unwrap(),
                    Vec::new(),
                )
            } else {
                StorageEngine::open(test_engine_config(dir.path()), None).unwrap()
            };
            engine
                .register_table(test_schema("durable", "monotonic"))
                .unwrap();
            engine.replay_mutations(pending).unwrap();

            for i in 0..4 {
                let key = make_key(&format!("cycle_{cycle}_key_{i}"));
                let ts = 1000 + (cycle * 10 + i) as i64;
                engine
                    .write(&table_id, &key, Arc::new(make_row(b"v", ts)), ts)
                    .unwrap();
                keys.push(key);
            }
            engine.flush(&table_id).unwrap();

            let count = count_present(&engine, &table_id, &keys);
            assert!(
                count >= previous_count,
                "count regressed before restart in cycle {cycle}: {previous_count} -> {count}"
            );
            previous_count = count;
        }

        let (engine, pending) = StorageEngine::open(test_engine_config(dir.path()), None).unwrap();
        engine
            .register_table(test_schema("durable", "monotonic"))
            .unwrap();
        engine.replay_mutations(pending).unwrap();
        let count = count_present(&engine, &table_id, &keys);
        assert!(
            count >= previous_count,
            "count regressed after restart in cycle {cycle}: {previous_count} -> {count}"
        );
        previous_count = count;
    }
}

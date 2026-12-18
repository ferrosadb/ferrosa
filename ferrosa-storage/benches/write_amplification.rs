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

//! Write-amplification ledger for the storage engine on real files.
//!
//! Drives `StorageEngine` the way a replica is driven by the KeyValue
//! workload: uniform overwrites of a fixed key set with ~150-byte values,
//! periodic 10 ms commit log, publication verification on, size-tiered
//! compaction run to idle after each flush. One process measures one flush
//! threshold, because the byte counters are process-wide.
//!
//! Prints one JSON line: payload bytes, bytes written per purpose (commit
//! log, flush, compaction output), bytes read per purpose (flush
//! verification, compaction input by read mode, compaction output
//! verification), SSTables per flush, compactions, the memtable's accounted
//! bytes per flush, wall and CPU time. Amplification = bytes / payload bytes.
//!
//! On Linux it also records `/proc/self/io` at start and end: `rchar` and
//! `wchar` are bytes through read and write system calls (page cache
//! included), `read_bytes` and `write_bytes` are bytes the process caused to
//! be fetched from or sent to the block device. `read_bytes` is the number
//! the per-purpose read counters have to explain.
//!
//! Environment: `WA_FLUSH_THRESHOLD_MB` (default: the engine's
//! flush threshold default, 128), `WA_WRITES` (default
//! 3,000,000), `WA_KEYS` (default 1,000,000), `WA_VERIFY` (default 1).
//!
//! Not measured: replication and the filesystem journal. Device-level bytes
//! are `null` where `/proc/self/io` does not exist.
use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, TableId,
};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const VALUE_BYTES: usize = 150;
const COMPACTION_HANG_GUARD: Duration = Duration::from_secs(600);

fn env_u64(name: &str, default: u64) -> u64 {
    match std::env::var(name) {
        Ok(raw) => raw
            .parse()
            .unwrap_or_else(|e| panic!("{name}={raw:?} is not an integer: {e}")),
        Err(_) => default,
    }
}

fn config(dir: &Path, flush_threshold_bytes: u64, write_verify: bool) -> StorageEngineConfig {
    StorageEngineConfig {
        commit_log: CommitLogConfig {
            log_dir: dir.join("commitlog"),
            checkpoint_dir: dir.join("commitlog"),
            ..CommitLogConfig::default()
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 8 * 1024 * 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 3600,
        data_dir: dir.to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
        write_verify,
    }
}

fn schema() -> TableSchema {
    TableSchema {
        keyspace: "ks".into(),
        table: "keyvalue".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "value".into(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        }],
        extensions: Default::default(),
    }
}

/// Printable, poorly compressible value, like the stress client's random text.
fn value(seed: u64) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..VALUE_BYTES)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            b'!' + (x % 94) as u8
        })
        .collect()
}

/// Sum every sample of `metric` in Prometheus text (labelled or not).
fn counter(text: &str, metric: &str) -> u64 {
    let mut total = 0f64;
    let mut seen = false;
    for line in text.lines() {
        let Some(rest) = line.strip_prefix(metric) else {
            continue;
        };
        if !(rest.starts_with(' ') || rest.starts_with('{')) {
            continue;
        }
        let raw = rest.rsplit(' ').next().unwrap_or("");
        total += raw
            .parse::<f64>()
            .unwrap_or_else(|e| panic!("metric line {line:?} has no numeric value: {e}"));
        seen = true;
    }
    assert!(
        seen,
        "metric {metric} is not exported; the ledger would read zero"
    );
    total as u64
}

/// One labelled sample of `metric`, e.g. `purpose="flush_verify"`.
fn labelled(text: &str, metric: &str, label: &str) -> u64 {
    let prefix = format!("{metric}{{{label}}} ");
    let raw = text
        .lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .unwrap_or_else(|| panic!("metric {metric}{{{label}}} is not exported"));
    raw.parse::<f64>()
        .unwrap_or_else(|e| panic!("metric {metric}{{{label}}} = {raw:?} is not numeric: {e}"))
        as u64
}

/// `/proc/self/io` counters, or `None` where the file does not exist (not
/// Linux). A file that exists but cannot be parsed is a broken measurement.
#[derive(Clone, Copy, Default)]
struct ProcIo {
    rchar: u64,
    wchar: u64,
    read_bytes: u64,
    write_bytes: u64,
}

fn proc_io() -> Option<ProcIo> {
    let text = match std::fs::read_to_string("/proc/self/io") {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => panic!("/proc/self/io exists but cannot be read: {e}"),
    };
    let field = |name: &str| -> u64 {
        let prefix = format!("{name}: ");
        text.lines()
            .find_map(|line| line.strip_prefix(prefix.as_str()))
            .unwrap_or_else(|| panic!("/proc/self/io has no {name} line"))
            .trim()
            .parse()
            .unwrap_or_else(|e| panic!("/proc/self/io {name} is not an integer: {e}"))
    };
    Some(ProcIo {
        rchar: field("rchar"),
        wchar: field("wchar"),
        read_bytes: field("read_bytes"),
        write_bytes: field("write_bytes"),
    })
}

/// JSON for an optional device-level delta: a number, or `null`.
fn json_delta(pair: Option<(ProcIo, ProcIo)>, pick: fn(&ProcIo) -> u64) -> String {
    match pair {
        Some((before, after)) => (pick(&after) - pick(&before)).to_string(),
        None => "null".to_string(),
    }
}

fn cpu_seconds() -> (f64, f64) {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a valid, writable rusage for the duration of the call.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    assert_eq!(rc, 0, "getrusage failed");
    let secs = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    (secs(usage.ru_utime), secs(usage.ru_stime))
}

struct Snapshot {
    commitlog_append: u64,
    commitlog_written: u64,
    flush_bytes: u64,
    flushes: u64,
    compaction_in: u64,
    compaction_out: u64,
    compactions: u64,
    read_flush_verify: u64,
    read_compaction_verify: u64,
    read_compaction_input_direct: u64,
    read_compaction_input_cached: u64,
    compaction_input_resident: u64,
    passes_flush_verify: u64,
    passes_compaction_verify: u64,
    direct_read: u64,
    direct_write: u64,
    scan_window: u64,
    scan_sparse: u64,
    scan_discarded: u64,
}

fn snapshot() -> Snapshot {
    let storage = ferrosa_storage::metrics::render_prometheus();
    let log = ferrosa_storage::commitlog::render_prometheus();
    Snapshot {
        commitlog_append: counter(&log, "ferrosa_commitlog_append_bytes_total"),
        commitlog_written: counter(&log, "ferrosa_commitlog_flush_bytes_total")
            + counter(&log, "ferrosa_commitlog_full_flush_bytes_total"),
        flush_bytes: counter(&storage, "ferrosa_storage_flush_bytes_total"),
        flushes: counter(&storage, "ferrosa_storage_flushes_total"),
        compaction_in: counter(&storage, "ferrosa_storage_compaction_input_bytes_total"),
        compaction_out: counter(&storage, "ferrosa_storage_compaction_output_bytes_total"),
        compactions: counter(&storage, "ferrosa_storage_compaction_completed_total"),
        read_flush_verify: labelled(&storage, READ_BYTES, "purpose=\"flush_verify\""),
        read_compaction_verify: labelled(&storage, READ_BYTES, "purpose=\"compaction_verify\""),
        read_compaction_input_direct: labelled(
            &storage,
            READ_BYTES,
            "purpose=\"compaction_input_direct\"",
        ),
        read_compaction_input_cached: labelled(
            &storage,
            READ_BYTES,
            "purpose=\"compaction_input_cached\"",
        ),
        compaction_input_resident: labelled(
            &storage,
            READ_BYTES,
            "purpose=\"compaction_input_resident\"",
        ),
        passes_flush_verify: labelled(&storage, READ_PASSES, "purpose=\"flush_verify\""),
        passes_compaction_verify: labelled(&storage, READ_PASSES, "purpose=\"compaction_verify\""),
        direct_read: ferrosa_sstable::direct::direct_read_bytes_total(),
        direct_write: ferrosa_sstable::direct::direct_write_bytes_total(),
        scan_window: labelled(&storage, SCAN_FETCH, "cause=\"window\""),
        scan_sparse: labelled(&storage, SCAN_FETCH, "cause=\"sparse\""),
        scan_discarded: labelled(&storage, SCAN_FETCH, "cause=\"discarded_prefetch\""),
    }
}

const SCAN_FETCH: &str = "ferrosa_storage_compaction_scan_fetch_bytes_total";

const READ_BYTES: &str = "ferrosa_storage_sstable_read_pass_bytes_total";
const READ_PASSES: &str = "ferrosa_storage_sstable_read_passes_total";

fn main() {
    let threshold_mb = env_u64(
        "WA_FLUSH_THRESHOLD_MB",
        ferrosa_storage::engine::DEFAULT_FLUSH_THRESHOLD_BYTES / (1024 * 1024),
    );
    let writes = env_u64("WA_WRITES", 3_000_000);
    let keys = env_u64("WA_KEYS", 1_000_000);
    let verify = env_u64("WA_VERIFY", 1) != 0;
    assert!(threshold_mb > 0 && writes > 0 && keys > 0, "empty run");
    let threshold = threshold_mb * 1024 * 1024;

    let dir = tempfile::tempdir().expect("tempdir");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    let engine = StorageEngine::new(config(dir.path(), threshold, verify), Some(rt.handle()))
        .expect("engine");
    engine.register_table(schema()).expect("register table");
    let tid = TableId::new("ks", "keyvalue");

    let before = snapshot();
    let io_before = proc_io();
    let (user0, sys0) = cpu_seconds();
    let started = Instant::now();
    let mut payload_bytes = 0u64;
    let mut write_secs = 0f64;
    let mut state = 0x2545_F491_4F6C_DD1Du64;
    // Per flush: SSTables it added (compaction is idle before and after the
    // flush call, so the difference is the flush's own output), and what the
    // memtable held when it reached the threshold.
    let mut flush_sstables = 0u64;
    let mut flush_sstables_max = 0u64;
    let mut flushed_accounted_bytes = 0u64;
    let mut flushed_payload_bytes = 0u64;
    let mut payload_at_last_flush = 0u64;
    for n in 0..writes {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let key_bytes = format!("key-{:08}", (state >> 33) % keys).into_bytes();
        let ts = 1_000 + n as i64;
        let cell = value(state);
        payload_bytes += (key_bytes.len() + cell.len()) as u64;
        let key = DecoratedKey::new(PartitionKey::new(key_bytes));
        let row = Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(cell, ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        });
        let t = Instant::now();
        engine.write(&tid, &key, row, ts).expect("write");
        write_secs += t.elapsed().as_secs_f64();
        let accounted = engine.memtable_size(&tid) as u64;
        if accounted >= threshold {
            let sstables_before = engine.sstable_count(&tid) as u64;
            engine.flush(&tid).expect("flush");
            let added = engine.sstable_count(&tid) as u64 - sstables_before;
            flush_sstables += added;
            flush_sstables_max = flush_sstables_max.max(added);
            flushed_accounted_bytes += accounted;
            flushed_payload_bytes += payload_bytes - payload_at_last_flush;
            payload_at_last_flush = payload_bytes;
            rt.block_on(engine.drive_compactions_until_idle(&tid, COMPACTION_HANG_GUARD));
        }
    }
    let wall = started.elapsed().as_secs_f64();
    let (user1, sys1) = cpu_seconds();
    let io = io_before.map(|before| (before, proc_io().expect("/proc/self/io vanished")));
    let after = snapshot();

    let commitlog = after.commitlog_written - before.commitlog_written;
    let flush = after.flush_bytes - before.flush_bytes;
    let compaction_out = after.compaction_out - before.compaction_out;
    let compaction_in = after.compaction_in - before.compaction_in;
    let written = commitlog + flush + compaction_out;
    let ratio = |n: u64| n as f64 / payload_bytes as f64;
    let flushes = after.flushes - before.flushes;
    let read_flush_verify = after.read_flush_verify - before.read_flush_verify;
    let read_compaction_verify = after.read_compaction_verify - before.read_compaction_verify;
    let read_input_direct =
        after.read_compaction_input_direct - before.read_compaction_input_direct;
    let read_input_cached =
        after.read_compaction_input_cached - before.read_compaction_input_cached;
    let read_total =
        read_flush_verify + read_compaction_verify + read_input_direct + read_input_cached;
    // What the direct compaction scan fetched from the device, by cause. With
    // one fetch per input byte, window + sparse equals the direct input bytes.
    // Input taken from chunks already in memory reads no disk and is reported
    // beside it, outside the read totals.
    println!(
        concat!(
            "{{\"kind\":\"scan_fetch\",\"input_direct_bytes\":{},\"input_resident_bytes\":{},",
            "\"window_bytes\":{},",
            "\"sparse_bytes\":{},\"discarded_prefetch_bytes\":{},\"fetched_per_input_byte\":{:.3}}}"
        ),
        read_input_direct,
        after.compaction_input_resident - before.compaction_input_resident,
        after.scan_window - before.scan_window,
        after.scan_sparse - before.scan_sparse,
        after.scan_discarded - before.scan_discarded,
        ((after.scan_window - before.scan_window) + (after.scan_sparse - before.scan_sparse))
            as f64
            / read_input_direct.max(1) as f64,
    );
    // Zero flushes (a threshold above the whole run) reports zero per flush.
    let per_flush = |n: u64| n.checked_div(flushes).unwrap_or(0);
    println!(
        concat!(
            "{{\"kind\":\"reads\",\"flush_threshold_mb\":{},\"available_parallelism\":{},",
            "\"flushes\":{},\"flush_sstables\":{},\"sstables_per_flush_max\":{},",
            "\"compactions\":{},\"read_flush_verify_bytes\":{},\"flush_verify_passes\":{},",
            "\"read_compaction_input_direct_bytes\":{},\"read_compaction_input_cached_bytes\":{},",
            "\"read_compaction_verify_bytes\":{},\"compaction_verify_passes\":{},",
            "\"read_total_bytes\":{},\"read_amplification\":{:.3},\"ra_flush_verify\":{:.3},",
            "\"ra_compaction_input\":{:.3},\"ra_compaction_verify\":{:.3},",
            "\"direct_read_bytes\":{},\"direct_write_bytes\":{},",
            "\"proc_rchar\":{},\"proc_wchar\":{},\"proc_read_bytes\":{},\"proc_write_bytes\":{},",
            "\"accounted_bytes_per_flush\":{},\"payload_bytes_per_flush\":{},",
            "\"size_of_row\":{},\"size_of_cell_slot\":{}}}"
        ),
        threshold_mb,
        std::thread::available_parallelism().map_or(0, |n| n.get()),
        flushes,
        flush_sstables,
        flush_sstables_max,
        after.compactions - before.compactions,
        read_flush_verify,
        after.passes_flush_verify - before.passes_flush_verify,
        read_input_direct,
        read_input_cached,
        read_compaction_verify,
        after.passes_compaction_verify - before.passes_compaction_verify,
        read_total,
        ratio(read_total),
        ratio(read_flush_verify),
        ratio(read_input_direct + read_input_cached),
        ratio(read_compaction_verify),
        after.direct_read - before.direct_read,
        after.direct_write - before.direct_write,
        json_delta(io, |io| io.rchar),
        json_delta(io, |io| io.wchar),
        json_delta(io, |io| io.read_bytes),
        json_delta(io, |io| io.write_bytes),
        per_flush(flushed_accounted_bytes),
        per_flush(flushed_payload_bytes),
        std::mem::size_of::<Row>(),
        std::mem::size_of::<(u16, CellValue)>(),
    );
    println!(
        concat!(
            "{{\"flush_threshold_mb\":{},\"verify\":{},\"writes\":{},\"keys\":{},",
            "\"payload_bytes\":{},\"commitlog_append_bytes\":{},\"commitlog_written_bytes\":{},",
            "\"flush_bytes\":{},\"flushes\":{},\"compaction_output_bytes\":{},",
            "\"compaction_input_bytes\":{},\"written_total_bytes\":{},",
            "\"write_amplification\":{:.3},\"wa_commitlog\":{:.3},\"wa_flush\":{:.3},",
            "\"wa_compaction\":{:.3},\"readback_compaction_per_payload\":{:.3},",
            "\"wall_secs\":{:.2},\"foreground_write_secs\":{:.2},\"cpu_user_secs\":{:.2},",
            "\"cpu_sys_secs\":{:.2},\"cpu_us_per_write\":{:.2},\"final_memtable_bytes\":{}}}"
        ),
        threshold_mb,
        verify,
        writes,
        keys,
        payload_bytes,
        after.commitlog_append - before.commitlog_append,
        commitlog,
        flush,
        flushes,
        compaction_out,
        compaction_in,
        written,
        ratio(written),
        ratio(commitlog),
        ratio(flush),
        ratio(compaction_out),
        ratio(compaction_in),
        wall,
        write_secs,
        user1 - user0,
        sys1 - sys0,
        ((user1 - user0) + (sys1 - sys0)) * 1e6 / writes as f64,
        engine.memtable_size(&tid),
    );
}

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

//! Multi-writer commit-log append (t_89479eb6): N writers (1, 2, 4, 8, 16)
//! appending single-row mutations to one `CommitLog` through the engine's own
//! entry points, for each format, with the row shape of
//! `commitlog_append`'s lab-mean group (9 B key, 150 B value).
//!
//! Modes:
//! - `legacy`: legacy segments, `append_single_row`;
//! - `v2_d8`: v2 segments, `append_single_row` (the table placed by name);
//! - `v2_d8_keyed`: v2 segments, `append_keyed_row` with the key cached once,
//!   as the engine caches it per table;
//! - `v2_d8_key_per_append`: as `v2_d8_keyed`, but `CommitLog::table_key`
//!   (a mutex around a map) is called on every append.
//!
//! Every mode mints D8 ids (the log mints them itself), so the UUIDv4 `v2`
//! row of `commitlog_append` has no counterpart here.
//!
//! Two sync setups:
//! - `nosync`: a 1 GiB segment and a sync that never fires during a run, so
//!   only the appends contend (no section close, no rotation, no file I/O);
//! - `periodic`: the production defaults (32 MiB segments, 10 ms periodic
//!   sync, 64 KiB batch target) with plain fsync, so sections close and
//!   segments rotate as they do under load.
//!
//! Per run it prints the mean per-writer ns per append, aggregate appends/s,
//! the `write_entry` and `alloc` metrics per append as the node reports them
//! (exact nanoseconds since t_52de2122; `alloc` spans reserve, entry write and
//! any inline rotation), the timed path (`alloc` + `mark_dirty` +
//! `sync_notify`; the id mint, CDC and the timers themselves are outside it),
//! and the contention counters' deltas. Each cell is the median of
//! `REPS` runs with min and max. Microbenchmark: keep it to a laptop-sized
//! number of appends (`FERROSA_BENCH_MW_APPENDS`, default 200 000 per run).
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::commitlog::{
    contention_counters, CommitLog, CommitLogBatchConfig, CommitLogConfig, CommitLogFormat,
    CommitLogSyncMode, ContentionCounters, SyncStrategyConfig, TableId,
};

const KEYS: usize = 1024;
const REPS: usize = 5;
const WRITERS: [usize; 5] = [1, 2, 4, 8, 16];

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Legacy,
    V2,
    V2Keyed,
    V2KeyPerAppend,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Mode::Legacy => "legacy",
            Mode::V2 => "v2_d8",
            Mode::V2Keyed => "v2_d8_keyed",
            Mode::V2KeyPerAppend => "v2_d8_key_per_append",
        }
    }

    fn format(self) -> CommitLogFormat {
        match self {
            Mode::Legacy => CommitLogFormat::Legacy,
            _ => CommitLogFormat::Fnf,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Sync {
    None,
    Periodic,
}

impl Sync {
    fn name(self) -> &'static str {
        match self {
            Sync::None => "nosync",
            Sync::Periodic => "periodic",
        }
    }
}

fn config(dir: &std::path::Path, mode: Mode, sync: Sync) -> CommitLogConfig {
    let mut batch = CommitLogBatchConfig {
        format: mode.format(),
        sync_mode: CommitLogSyncMode::Fsync,
        sync_stall_deadline: Duration::from_secs(600),
        ..CommitLogBatchConfig::default()
    };
    let (segment_size, sync_strategy) = match sync {
        Sync::None => {
            batch.target_bytes = u64::MAX;
            batch.max_delay = Duration::from_secs(600);
            (
                1 << 30,
                SyncStrategyConfig::Periodic {
                    sync_interval: Duration::from_secs(600),
                },
            )
        }
        Sync::Periodic => (
            ferrosa_storage::commitlog::CommitLogConfig::default().segment_size,
            SyncStrategyConfig::default(),
        ),
    };
    CommitLogConfig {
        segment_size,
        sync_strategy,
        batch,
        log_dir: dir.to_path_buf(),
        checkpoint_dir: dir.to_path_buf(),
        ..CommitLogConfig::default()
    }
}

/// Keys of `key_len` bytes, distinct per writer, and one 150 B-value row.
fn workload(writer: usize) -> (Vec<DecoratedKey>, Arc<Row>, i64) {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after 1970")
        .as_micros() as i64;
    let keys = (0..KEYS)
        .map(|n| {
            let mut k = format!("{:09}", writer * KEYS + n).into_bytes();
            k.truncate(9);
            DecoratedKey::new(PartitionKey::new(k))
        })
        .collect();
    let value: Vec<u8> = (0..150).map(|i| b'a' + (i % 26) as u8).collect();
    let row = Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(value, ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    });
    (keys, row, ts)
}

struct Run {
    ns_per_append: f64,
    appends_per_sec: f64,
    metric_ns: f64,
    alloc_metric_ns: f64,
    /// `alloc` + `mark_dirty` + `sync_notify`: the timed append path.
    path_metric_ns: f64,
    counters: ContentionCounters,
}

fn delta(after: ContentionCounters, before: ContentionCounters) -> ContentionCounters {
    ContentionCounters {
        alloc_cas_retries: after.alloc_cas_retries - before.alloc_cas_retries,
        v2_inline_section_closes: after.v2_inline_section_closes - before.v2_inline_section_closes,
        v2_slot_waits: after.v2_slot_waits - before.v2_slot_waits,
        rotations: after.rotations - before.rotations,
        appends: after.appends - before.appends,
        write_entry_nanos: after.write_entry_nanos - before.write_entry_nanos,
        alloc_nanos: after.alloc_nanos - before.alloc_nanos,
        mark_dirty_nanos: after.mark_dirty_nanos - before.mark_dirty_nanos,
        sync_notify_nanos: after.sync_notify_nanos - before.sync_notify_nanos,
    }
}

fn writer_loop(log: &CommitLog, mode: Mode, table: &TableId, writer: usize, per: usize) -> f64 {
    let (keys, row, ts) = workload(writer);
    let key = log.table_key(table);
    let started = Instant::now();
    for n in 0..per {
        let k = &keys[n % KEYS];
        let appended = match mode {
            Mode::Legacy | Mode::V2 => log.append_single_row(table, k, &row, ts),
            Mode::V2Keyed => log.append_keyed_row(table, Some(key), k, &row, ts),
            Mode::V2KeyPerAppend => {
                log.append_keyed_row(table, Some(log.table_key(table)), k, &row, ts)
            }
        };
        appended.expect("bench append");
    }
    started.elapsed().as_nanos() as f64
}

fn run(mode: Mode, sync: Sync, writers: usize, total: usize) -> Run {
    let dir = tempfile::tempdir().expect("tempdir");
    let log = CommitLog::new(config(dir.path(), mode, sync)).expect("commit log");
    let table = TableId::new("baselines", "keyvalue");
    let per = total / writers;
    let barrier = Barrier::new(writers + 1);
    let before = contention_counters();
    let (wall, thread_ns) = std::thread::scope(|s| {
        let handles: Vec<_> = (0..writers)
            .map(|w| {
                let (log, table, barrier) = (&log, &table, &barrier);
                s.spawn(move || {
                    barrier.wait();
                    writer_loop(log, mode, table, w, per)
                })
            })
            .collect();
        barrier.wait();
        let started = Instant::now();
        let thread_ns: Vec<f64> = handles
            .into_iter()
            .map(|h| h.join().expect("writer"))
            .collect();
        (started.elapsed().as_secs_f64(), thread_ns)
    });
    let counters = delta(contention_counters(), before);
    log.shutdown().expect("shutdown");
    let appends = (per * writers) as f64;
    let per_append = |nanos: u64| nanos as f64 / counters.appends.max(1) as f64;
    Run {
        ns_per_append: thread_ns.iter().sum::<f64>() / appends,
        appends_per_sec: appends / wall,
        metric_ns: per_append(counters.write_entry_nanos),
        alloc_metric_ns: per_append(counters.alloc_nanos),
        path_metric_ns: per_append(
            counters.alloc_nanos + counters.mark_dirty_nanos + counters.sync_notify_nanos,
        ),
        counters,
    }
}

/// Median, min and max of `xs`.
fn spread(mut xs: Vec<f64>) -> (f64, f64, f64) {
    xs.sort_by(f64::total_cmp);
    (xs[xs.len() / 2], xs[0], xs[xs.len() - 1])
}

fn main() {
    // `cargo bench` passes `--bench`; a filter selects modes or syncs by name.
    let filter: Vec<String> = std::env::args()
        .skip(1)
        .filter(|a| !a.starts_with("--"))
        .collect();
    let total: usize = std::env::var("FERROSA_BENCH_MW_APPENDS")
        .map(|v| v.parse().expect("FERROSA_BENCH_MW_APPENDS is a number"))
        .unwrap_or(200_000);
    println!(
        "sync,mode,writers,ns_per_append_med,ns_min,ns_max,appends_per_s_med,aps_min,aps_max,\
         metric_ns_med,alloc_metric_ns_med,path_metric_ns_med,cas_retries,inline_closes,slot_waits,rotations"
    );
    for sync in [Sync::None, Sync::Periodic] {
        for mode in [Mode::Legacy, Mode::V2, Mode::V2Keyed, Mode::V2KeyPerAppend] {
            let label = format!("{}/{}", sync.name(), mode.name());
            if !filter.is_empty() && !filter.iter().any(|f| label.contains(f.as_str())) {
                continue;
            }
            for writers in WRITERS {
                let runs: Vec<Run> = (0..REPS).map(|_| run(mode, sync, writers, total)).collect();
                let (ns, ns_lo, ns_hi) = spread(runs.iter().map(|r| r.ns_per_append).collect());
                let (aps, aps_lo, aps_hi) =
                    spread(runs.iter().map(|r| r.appends_per_sec).collect());
                let (metric, _, _) = spread(runs.iter().map(|r| r.metric_ns).collect());
                let (alloc_metric, _, _) = spread(runs.iter().map(|r| r.alloc_metric_ns).collect());
                let (path_metric, _, _) = spread(runs.iter().map(|r| r.path_metric_ns).collect());
                let median = |f: fn(&ContentionCounters) -> u64| {
                    spread(runs.iter().map(|r| f(&r.counters) as f64).collect()).0
                };
                println!(
                    "{},{},{writers},{ns:.0},{ns_lo:.0},{ns_hi:.0},{aps:.0},{aps_lo:.0},{aps_hi:.0},\
                     {metric:.0},{alloc_metric:.0},{path_metric:.0},{},{},{},{}",
                    sync.name(),
                    mode.name(),
                    median(|c| c.alloc_cas_retries),
                    median(|c| c.v2_inline_section_closes),
                    median(|c| c.v2_slot_waits),
                    median(|c| c.rotations),
                );
            }
        }
    }
}

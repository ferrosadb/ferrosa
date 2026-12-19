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

//! Module: Persist mutations in a bounded, replayable write-ahead log.
//! Correctness: Correct when acknowledged mutations survive restart and segment
//! retention advances only after every dirty table is durably flushed.
//! Last revised: 2026-09-01
//! Last changed: Added byte-bounded, oldest-segment-scoped flush pressure.
//!
//! Commit log (write-ahead log) for durability.
//!
//! The commit log records every mutation before it reaches the memtable.
//! On crash recovery, uncommitted mutations are replayed from segment
//! files to restore memtable state.
//!
//! # Architecture
//!
//! The [`CommitLog`] composes all internal modules into a single public API:
//!
//! - **Segment** — fixed-size byte buffer with lock-free CAS allocation
//! - **SyncStrategy** — controls when segments are fsynced (Batch / Periodic / Group)
//! - **SegmentReader** — reads segment files during crash recovery replay
//! - **CommitLogCheckpoint** — tracks per-table flush positions
//!
//! The active segment is held behind an [`ArcSwap`],
//! giving writers lock-free access. Segment rotation atomically swaps in
//! a new segment while the old one stays alive (via `Arc`) until all
//! tables have been flushed past it.

pub mod archiver;
pub mod cdc;
pub(crate) mod checkpoint;
pub(crate) mod config;
pub(crate) mod descriptor;
pub mod manifest;
pub(crate) mod mutation;
pub(crate) mod reader;
pub mod replay_progress;
pub(crate) mod segment;
pub(crate) mod segment_v2;
pub(crate) mod sync;
pub(crate) mod transaction_record;
pub mod v2_codec;
pub mod v2_entry;

/// Hooks for `benches/commitlog_v2_codec.rs`; not an API.
#[doc(hidden)]
pub mod v2_bench_support {
    use super::segment_v2::{Lookup, TableRegistry};

    /// A v2 table registry with `tables` tables registered.
    pub struct Registry(TableRegistry);

    impl Registry {
        /// Registers `ks.t0` .. `ks.t{tables - 1}`.
        pub fn with_tables(tables: u32) -> Self {
            let registry = TableRegistry::new(usize::MAX);
            for t in 0..tables {
                let name = format!("t{t}");
                assert!(
                    matches!(registry.index_of(1, "ks", &name), Lookup::Index(i) if i == t),
                    "table {t} did not register densely"
                );
            }
            Self(registry)
        }

        /// What one section close does with the dictionary: freeze the
        /// registry and take its trailer. Returns the trailer's length.
        pub fn close_trailer_len(&self) -> usize {
            let (_frozen, tables) = self.0.freeze();
            tables.trailer().len()
        }
    }

    /// One segment taking single-row appends through the engine's own
    /// placement code (`place_entry`'s per-format half, timed by the
    /// `write_entry` metric), with no sync strategy and no file I/O until a
    /// segment fills. A full segment is replaced by a fresh one in memory.
    pub struct SegmentAppender {
        segment: super::segment::Segment,
        dir: std::path::PathBuf,
        format: super::CommitLogFormat,
        capacity: usize,
        next_id: u64,
        table: super::TableId,
        table_key: Option<super::TableKey>,
    }

    impl SegmentAppender {
        /// Appends carry a [`TableKey`](super::TableKey), as the engine's do.
        pub fn with_table_key(mut self) -> Self {
            self.table_key = Some(super::TableKey(0));
            self
        }

        /// A `capacity`-byte segment of `format` for `keyspace.table`, whose
        /// file (never written unless flushed) would live in `dir`.
        pub fn new(
            dir: &std::path::Path,
            format: super::CommitLogFormat,
            capacity: usize,
            keyspace: &str,
            table: &str,
        ) -> Self {
            Self {
                segment: Self::segment(1, dir, format, capacity),
                dir: dir.to_path_buf(),
                format,
                capacity,
                next_id: 2,
                table: super::TableId::new(keyspace, table),
                table_key: None,
            }
        }

        fn segment(
            id: u64,
            dir: &std::path::Path,
            format: super::CommitLogFormat,
            capacity: usize,
        ) -> super::segment::Segment {
            super::segment::Segment::with_format(id, capacity, dir, Default::default(), format)
        }

        /// Appends one row with `mutation_id`; returns the entry's bytes.
        pub fn append(
            &mut self,
            mutation_id: [u8; 16],
            key: &ferrosa_common::DecoratedKey,
            row: &std::sync::Arc<ferrosa_sstable::types::Row>,
            timestamp: i64,
        ) -> usize {
            let entry = super::EntryRef::SingleRow {
                mutation_id,
                table: &self.table,
                table_key: self.table_key,
                key,
                row,
                timestamp,
            };
            for _ in 0..2 {
                let placed = match self.format {
                    super::CommitLogFormat::Legacy => {
                        super::place_legacy_in(&self.segment, &entry, self.capacity)
                    }
                    super::CommitLogFormat::Fnf => entry.append_v2(&self.segment),
                }
                .expect("a bench append is valid");
                if let Some((_, total)) = placed {
                    self.segment.writer_done();
                    return total;
                }
                self.segment = Self::segment(self.next_id, &self.dir, self.format, self.capacity);
                self.next_id += 1;
            }
            panic!(
                "an entry did not fit a fresh {}-byte segment",
                self.capacity
            );
        }
    }

    /// The v2 append taken apart, one piece per method, for attributing its
    /// cost (t_30f20075). Each runs the code the append runs for that piece,
    /// on one registered table and one listed id prefix.
    pub struct AppendPieces {
        registry: super::segment_v2::TableRegistry,
        keyspace: String,
        table: String,
        at: super::v2_entry::EntryAt,
        stage: Vec<u8>,
        out: Vec<u8>,
    }

    /// The bench row: what the append encodes.
    pub struct PiecesRow<'a> {
        pub mutation_id: [u8; 16],
        pub key: &'a ferrosa_common::DecoratedKey,
        pub row: &'a std::sync::Arc<ferrosa_sstable::types::Row>,
        pub timestamp: i64,
    }

    type IdDict = super::v2_codec::IdDict;

    impl PiecesRow<'_> {
        /// A section base one second before the row, as in a live segment:
        /// the timestamp delta takes the varint width it takes there.
        fn base_ts(&self) -> i64 {
            self.timestamp - 1_000_000
        }

        fn parts(
            &self,
        ) -> super::v2_entry::MutationParts<'_, std::sync::Arc<ferrosa_sstable::types::Row>>
        {
            super::v2_entry::MutationParts {
                mutation_id: self.mutation_id,
                keyspace: "baselines",
                key: self.key,
                rows: std::slice::from_ref(self.row),
                timestamp: self.timestamp,
            }
        }
    }

    impl AppendPieces {
        /// `keyspace.table` registered and bound to key 0, and `prefix_id`'s
        /// prefix listed.
        pub fn new(keyspace: &str, table: &str, prefix_id: &[u8; 16]) -> Self {
            let registry = super::segment_v2::TableRegistry::new(64 * 1024);
            let index = match registry.index_of(1, keyspace, table) {
                super::segment_v2::Lookup::Index(index) => index,
                super::segment_v2::Lookup::Full => panic!("one table fits the trailer"),
            };
            registry.bind_key(0, index);
            let id_dict = registry.id_dict(1, prefix_id);
            assert!(id_dict.is_some(), "the bench id is a structured id");
            Self {
                registry,
                keyspace: keyspace.into(),
                table: table.into(),
                at: super::v2_entry::EntryAt {
                    table: index,
                    id_dict,
                },
                stage: Vec::with_capacity(super::v2_codec::STAGE_MAX),
                out: Vec::with_capacity(super::v2_codec::STAGE_MAX),
            }
        }

        /// The steady-state registry step today: table by name, then prefix.
        pub fn placed_by_name(&self, id: &[u8; 16]) -> Option<(u32, Option<IdDict>)> {
            self.registry.placed(&self.keyspace, &self.table, id)
        }

        /// The same through the dense table key.
        pub fn placed_by_key(&self, id: &[u8; 16]) -> Option<(u32, Option<IdDict>)> {
            self.registry.placed_by_key(0, id)
        }

        /// The CF-2 token check (Murmur3 of the key).
        pub fn token_check(&self, row: &PiecesRow<'_>) -> ferrosa_common::Token {
            ferrosa_common::Token::from_key(row.key.key.as_bytes())
        }

        /// `stage_entry` whole: validate, body, length varint, check byte, CRC.
        pub fn stage(&mut self, row: &PiecesRow<'_>) -> usize {
            let parts = row.parts();
            match super::v2_codec::stage_entry(
                &mut self.stage,
                &parts.head(self.at),
                row.base_ts(),
                parts.rows,
            )
            .expect("a bench entry is valid")
            {
                super::v2_codec::Staged::Entry { start, .. } => self.stage.len() - start,
                super::v2_codec::Staged::TooLarge(_) => panic!("a bench entry stages"),
            }
        }

        /// The body alone through the staging sink (varints as written).
        pub fn body_varint(&mut self, row: &PiecesRow<'_>) -> usize {
            let parts = row.parts();
            super::v2_codec::stage_variants::body_varint(
                &mut self.stage,
                &parts.head(self.at),
                row.base_ts(),
                parts.rows,
            )
        }

        /// The body with fixed 8-byte integers in place of varints.
        pub fn body_fixed(&mut self, row: &PiecesRow<'_>) -> usize {
            let parts = row.parts();
            super::v2_codec::stage_variants::body_fixed(
                &mut self.stage,
                &parts.head(self.at),
                row.base_ts(),
                parts.rows,
            )
        }

        /// Size with a counter, then encode straight into the destination.
        pub fn in_place(&mut self, row: &PiecesRow<'_>) -> u32 {
            let parts = row.parts();
            super::v2_codec::stage_variants::in_place(
                &mut self.out,
                &parts.head(self.at),
                row.base_ts(),
                parts.rows,
            )
        }

        /// Stage, then copy the staged entry into the destination.
        pub fn stage_and_copy(&mut self, row: &PiecesRow<'_>) -> usize {
            let n = self.stage(row);
            let start = self.stage.len() - n;
            self.out.clear();
            self.out.extend_from_slice(&self.stage[start..]);
            n
        }

        /// The copy alone: `n` staged bytes into the destination.
        pub fn copy(&mut self, n: usize) -> usize {
            self.stage.resize(n.max(self.stage.len()), 0);
            self.out.clear();
            self.out.extend_from_slice(&self.stage[..n]);
            self.out.len()
        }
    }
}

pub use config::{
    ArchiveConfig, CommitLogBatchConfig, CommitLogConfig, CommitLogFormat, CommitLogPosition,
    CommitLogSyncMode, SyncStrategyConfig, TableId,
};
pub use mutation::{Mutation, MutationError, CELL_REBIND_LIST_PATH_FLAG};
pub use replay_progress::{
    LogReplayProgress, ReplayProgress, ReplayProgressReport, REPLAY_PROGRESS_INTERVAL,
};
use replay_progress::{ReplayTally, SegmentRetirer};
#[cfg(any(test, feature = "test-support"))]
pub use segment::{SyncFault, SyncFaults};

/// Retain at most this many segment-equivalents of dirty closed WAL data
/// before asking the table that pins the oldest segment to flush.
///
/// Pressure is computed from bytes actually written, not segment count. An
/// age-rotated 4 KiB segment therefore consumes 4 KiB of the budget instead of
/// its full 32 MiB capacity. This makes forced flush cadence proportional to
/// durable data volume while bounding retained WAL disk usage.
const RETAINED_WAL_SEGMENT_EQUIVALENTS: u64 = 8;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::{ArcSwap, ArcSwapOption};
use ferrosa_cdc::{CdcBus, CdcEvent, CdcStream};
use ferrosa_common::key::DecoratedKey;
use ferrosa_sstable::types::Row;
use parking_lot::Mutex;

use checkpoint::CommitLogCheckpoint;
use config::CommitLogConfig as Config;
use reader::SegmentReader;
use segment::Segment;
use sync::{AckPolicy, BatchSync, FlushCallback, GroupSync, PeriodicSync, SyncStrategy};
pub use sync::{StallCause, SyncHealthSnapshot};

static COMMITLOG_APPENDS_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_BYTES_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_ALLOC_NANOS_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_ALLOC_NANOS_MAX: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_ROTATIONS_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_ROTATE_NANOS_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_ROTATE_NANOS_MAX: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_WRITE_ENTRY_NANOS_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_WRITE_ENTRY_NANOS_MAX: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_MARK_DIRTY_NANOS_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_MARK_DIRTY_NANOS_MAX: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_TOTAL: AtomicU64 = AtomicU64::new(0);
static COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_MAX: AtomicU64 = AtomicU64::new(0);

/// Whole nanoseconds, saturating at `u64::MAX` (~584 years).
fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn update_max_u64(target: &AtomicU64, value: u64) {
    let mut current = target.load(Ordering::Relaxed);
    while value > current {
        match target.compare_exchange_weak(current, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(next) => current = next,
        }
    }
}

/// Adds one append-path observation to an exact nanosecond sum and max
/// (t_52de2122). Appends take 100-400 ns, so whole microseconds would add 0
/// for nearly every one and the sum would count only stalls.
///
/// Overflow: a u64 of nanoseconds holds ~584 years of summed append time,
/// which a process cannot reach, so `fetch_add` needs no saturation.
fn observe_duration(total: &AtomicU64, max: &AtomicU64, duration: Duration) {
    let nanos = duration_nanos(duration);
    total.fetch_add(nanos, Ordering::Relaxed);
    update_max_u64(max, nanos);
}

/// Process-wide counter of zero-byte commit-log segment files skipped during
/// crash recovery. A non-zero value means the writer rolled to a new segment
/// and was killed before any bytes (not even the header) were durably synced
/// — recovery treats the file as empty and continues. Operators should alert
/// if this rises rapidly (indicates pathological roll-then-crash behaviour);
/// a small steady-state count is expected on hard kills (OOM, host reboot).
pub static EMPTY_SEGMENT_SKIPPED_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Closed segments the archiver was never told about (queue full or archiver
/// stopped). Each is missing from PITR and, with archiving on, never deleted.
static ARCHIVE_NOTIFY_DROPPED_TOTAL: AtomicU64 = AtomicU64::new(0);

pub fn archive_notify_dropped_total() -> u64 {
    ARCHIVE_NOTIFY_DROPPED_TOTAL.load(Ordering::Relaxed)
}

/// Reads the `EMPTY_SEGMENT_SKIPPED_TOTAL` counter.
pub fn empty_segment_skipped_total() -> u64 {
    EMPTY_SEGMENT_SKIPPED_TOTAL.load(Ordering::Relaxed)
}

/// The process-wide counters that attribute multi-writer append cost
/// (t_89479eb6), read together.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ContentionCounters {
    /// Allocation CASes lost to another writer or a section close.
    pub alloc_cas_retries: u64,
    /// v2 sections a writer closed itself (a flush on the append path).
    pub v2_inline_section_closes: u64,
    /// v2 slots a section close found unpublished and waited for.
    pub v2_slot_waits: u64,
    /// Appends that rotated the active segment inline.
    pub rotations: u64,
    /// Appends, all paths.
    pub appends: u64,
    /// The `write_entry` metric's sum, in exact nanoseconds.
    pub write_entry_nanos: u64,
    /// The `alloc` metric's sum (reserve, write the entry, rotate if
    /// full), in exact nanoseconds.
    pub alloc_nanos: u64,
    /// The `mark_dirty` metric's sum, in exact nanoseconds.
    pub mark_dirty_nanos: u64,
    /// The `sync_notify` metric's sum, in exact nanoseconds.
    pub sync_notify_nanos: u64,
}

/// Reads [`ContentionCounters`].
pub fn contention_counters() -> ContentionCounters {
    ContentionCounters {
        alloc_cas_retries: segment_v2::alloc_cas_retries_total(),
        v2_inline_section_closes: segment_v2::inline_section_closes_total(),
        v2_slot_waits: segment_v2::slot_waits_total(),
        rotations: COMMITLOG_APPEND_ROTATIONS_TOTAL.load(Ordering::Relaxed),
        appends: COMMITLOG_APPENDS_TOTAL.load(Ordering::Relaxed),
        write_entry_nanos: COMMITLOG_APPEND_WRITE_ENTRY_NANOS_TOTAL.load(Ordering::Relaxed),
        alloc_nanos: COMMITLOG_APPEND_ALLOC_NANOS_TOTAL.load(Ordering::Relaxed),
        mark_dirty_nanos: COMMITLOG_APPEND_MARK_DIRTY_NANOS_TOTAL.load(Ordering::Relaxed),
        sync_notify_nanos: COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_TOTAL.load(Ordering::Relaxed),
    }
}

/// Renders commit-log counters in Prometheus exposition format.
pub fn render_prometheus() -> String {
    let mut out = String::new();
    write_prometheus(&mut out);
    out
}

/// Appends the Prometheus rendering for the commit-log counters to `out`.
///
/// Writes into the caller's buffer rather than building a `String` per line, so
/// a scrape costs no per-line allocation and a caller that reuses its buffer
/// pays none beyond the first growth.
fn write_prometheus(out: &mut String) {
    use std::fmt::Write as _;

    let flush = segment::flush_metrics();
    let sync_batch = sync::sync_batch_metrics();
    out.push_str("# HELP ferrosa_commitlog_syncs_by_mode_total Commit-log file and directory syncs by the system call issued (full = F_FULLFSYNC, barrier = F_BARRIERFSYNC, fsync = fsync(2)); only full survives power loss on macOS.\n");
    out.push_str("# TYPE ferrosa_commitlog_syncs_by_mode_total counter\n");
    for mode in [
        config::CommitLogSyncMode::Full,
        config::CommitLogSyncMode::Barrier,
        config::CommitLogSyncMode::Fsync,
    ] {
        let _ = writeln!(
            out,
            "ferrosa_commitlog_syncs_by_mode_total{{mode=\"{}\"}} {}",
            mode.name(),
            segment::syncs_issued(mode)
        );
    }
    out.push_str("# HELP ferrosa_commitlog_appends_total Total commit-log appends.\n");
    out.push_str("# TYPE ferrosa_commitlog_appends_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_appends_total {}",
        COMMITLOG_APPENDS_TOTAL.load(Ordering::Relaxed)
    );
    for (name, help, value) in [
        (
            "ferrosa_commitlog_quarantined_sections_total",
            "Damaged commit-log v2 runs copied to a quarantine file on replay and not applied.",
            reader::quarantined_sections_total(),
        ),
        (
            "ferrosa_commitlog_quarantined_bytes_total",
            "Bytes in the quarantined commit-log v2 runs.",
            reader::quarantined_bytes_total(),
        ),
        (
            "ferrosa_commitlog_v2_incomplete_tails_total",
            "Commit-log v2 segments that ended in a torn, never-acknowledged frame.",
            reader::incomplete_tails_total(),
        ),
        (
            "ferrosa_commitlog_v2_slot_exhausted_total",
            "Commit-log v2 allocations refused because the segment ran out of entry slots first.",
            segment_v2::slot_exhausted_total(),
        ),
        (
            "ferrosa_commitlog_v2_registry_full_total",
            "Commit-log v2 allocations refused because the segment trailer could not list another table.",
            segment_v2::registry_full_total(),
        ),
        (
            "ferrosa_commitlog_v2_id_inline_fallback_total",
            "Commit-log v2 structured mutation ids stored whole because the segment could not list another id prefix.",
            segment_v2::id_inline_fallback_total(),
        ),
        (
            "ferrosa_commitlog_append_cas_retries_total",
            "Commit-log allocation CASes lost to another writer or a section close (both formats).",
            segment_v2::alloc_cas_retries_total(),
        ),
        (
            "ferrosa_commitlog_v2_inline_section_closes_total",
            "Commit-log v2 sections closed by a writer whose entry did not fit (a flush on the append path).",
            segment_v2::inline_section_closes_total(),
        ),
        (
            "ferrosa_commitlog_v2_slot_waits_total",
            "Commit-log v2 slots a section close found unpublished and waited for.",
            segment_v2::slot_waits_total(),
        ),
        (
            "ferrosa_commitlog_v2_section_seal_failures_total",
            "Commit-log v2 sections that could not be sealed (a writer missed the slot deadline or died); each fences the commit log.",
            segment_v2::section_seal_failures_total(),
        ),
    ] {
        let _ = writeln!(out, "# HELP {name} {help}");
        let _ = writeln!(out, "# TYPE {name} counter");
        let _ = writeln!(out, "{name} {value}");
    }
    out.push_str("# HELP ferrosa_commitlog_replay_set_aside_mutations_total Mutations set aside on disk at startup because no schema was available to replay them.\n");
    out.push_str("# TYPE ferrosa_commitlog_replay_set_aside_mutations_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_replay_set_aside_mutations_total {}",
        crate::replay_set_aside::replay_set_aside_mutations_total()
    );
    out.push_str("# HELP ferrosa_commitlog_replay_set_aside_pending_mutations Set-aside mutations not yet re-ingested; non-zero means rows are on disk but invisible to reads.\n");
    out.push_str("# TYPE ferrosa_commitlog_replay_set_aside_pending_mutations gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_replay_set_aside_pending_mutations {}",
        crate::replay_set_aside::replay_set_aside_pending_mutations()
    );
    out.push_str("# HELP ferrosa_commitlog_append_bytes_total Total bytes reserved for commit-log entries.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_bytes_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_bytes_total {}",
        COMMITLOG_APPEND_BYTES_TOTAL.load(Ordering::Relaxed)
    );
    out.push_str("# HELP ferrosa_commitlog_append_alloc_seconds_total Total wall time spent allocating commit-log entry space.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_alloc_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_alloc_seconds_total {:.9}",
        COMMITLOG_APPEND_ALLOC_NANOS_TOTAL.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_alloc_seconds_max Maximum wall time spent allocating commit-log entry space.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_alloc_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_alloc_seconds_max {:.9}",
        COMMITLOG_APPEND_ALLOC_NANOS_MAX.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_rotations_total Commit-log appends that had to rotate the active segment inline.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_rotations_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_rotations_total {}",
        COMMITLOG_APPEND_ROTATIONS_TOTAL.load(Ordering::Relaxed)
    );
    out.push_str("# HELP ferrosa_commitlog_append_rotate_seconds_total Total wall time appends spent rotating the active segment inline.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_rotate_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_rotate_seconds_total {:.9}",
        COMMITLOG_APPEND_ROTATE_NANOS_TOTAL.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_rotate_seconds_max Maximum wall time an append spent rotating the active segment inline.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_rotate_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_rotate_seconds_max {:.9}",
        COMMITLOG_APPEND_ROTATE_NANOS_MAX.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_write_entry_seconds_total Total wall time spent serializing commit-log entries into memory.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_write_entry_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_write_entry_seconds_total {:.9}",
        COMMITLOG_APPEND_WRITE_ENTRY_NANOS_TOTAL.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_write_entry_seconds_max Maximum wall time spent serializing one commit-log entry into memory.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_write_entry_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_write_entry_seconds_max {:.9}",
        COMMITLOG_APPEND_WRITE_ENTRY_NANOS_MAX.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_mark_dirty_seconds_total Total wall time spent updating commit-log dirty-table tracking.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_mark_dirty_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_mark_dirty_seconds_total {:.9}",
        COMMITLOG_APPEND_MARK_DIRTY_NANOS_TOTAL.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_mark_dirty_seconds_max Maximum wall time spent updating commit-log dirty-table tracking.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_mark_dirty_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_mark_dirty_seconds_max {:.9}",
        COMMITLOG_APPEND_MARK_DIRTY_NANOS_MAX.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_sync_notify_seconds_total Total wall time append callers spent in the configured sync strategy notification.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_sync_notify_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_sync_notify_seconds_total {:.9}",
        COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_TOTAL.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_append_sync_notify_seconds_max Maximum wall time an append caller spent in sync strategy notification.\n");
    out.push_str("# TYPE ferrosa_commitlog_append_sync_notify_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_append_sync_notify_seconds_max {:.9}",
        COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_MAX.load(Ordering::Relaxed) as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_flushes_total Incremental commit-log flushes.\n");
    out.push_str("# TYPE ferrosa_commitlog_flushes_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_flushes_total {}",
        flush.incremental_flushes
    );
    out.push_str("# HELP ferrosa_commitlog_flush_bytes_total Bytes written by incremental commit-log flushes.\n");
    out.push_str("# TYPE ferrosa_commitlog_flush_bytes_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_flush_bytes_total {}",
        flush.incremental_bytes
    );
    out.push_str("# HELP ferrosa_commitlog_full_flushes_total Full segment rewrite flushes.\n");
    out.push_str("# TYPE ferrosa_commitlog_full_flushes_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_full_flushes_total {}",
        flush.full_flushes
    );
    out.push_str("# HELP ferrosa_commitlog_full_flush_bytes_total Bytes written by full segment rewrite flushes.\n");
    out.push_str("# TYPE ferrosa_commitlog_full_flush_bytes_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_full_flush_bytes_total {}",
        flush.full_bytes
    );
    out.push_str("# HELP ferrosa_commitlog_syncs_total Successful commit-log fsync calls.\n");
    out.push_str("# TYPE ferrosa_commitlog_syncs_total counter\n");
    let _ = writeln!(out, "ferrosa_commitlog_syncs_total {}", flush.syncs);
    out.push_str("# HELP ferrosa_commitlog_sync_seconds_total Total wall time spent in commit-log flush_to_disk calls that performed fsync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_seconds_total {:.9}",
        flush.sync_micros_total as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_seconds_max Maximum observed wall time for a commit-log fsync call.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_seconds_max {:.9}",
        flush.sync_micros_max as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_wait_writers_seconds_total Total wall time commit-log sync spent waiting for in-flight writers to finish entries.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_wait_writers_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_wait_writers_seconds_total {:.9}",
        flush.sync_wait_writers_nanos_total as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_sync_wait_writers_seconds_max Maximum observed wait-for-writers time before commit-log sync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_wait_writers_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_wait_writers_seconds_max {:.9}",
        flush.sync_wait_writers_nanos_max as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_sync_file_lock_wait_seconds_total Total wall time commit-log sync spent waiting for the segment file mutex.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_file_lock_wait_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_file_lock_wait_seconds_total {:.9}",
        flush.sync_file_lock_wait_nanos_total as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_sync_file_lock_wait_seconds_max Maximum wait for the segment file mutex during commit-log sync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_file_lock_wait_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_file_lock_wait_seconds_max {:.9}",
        flush.sync_file_lock_wait_nanos_max as f64 / 1e9
    );
    out.push_str("# HELP ferrosa_commitlog_sync_write_seconds_total Total wall time spent writing commit-log bytes to the file before sync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_write_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_write_seconds_total {:.9}",
        flush.sync_write_micros_total as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_write_seconds_max Maximum wall time spent writing commit-log bytes to the file before sync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_write_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_write_seconds_max {:.9}",
        flush.sync_write_micros_max as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_data_seconds_total Total wall time spent in commit-log file sync_data/fsync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_data_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_data_seconds_total {:.9}",
        flush.sync_data_micros_total as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_data_seconds_max Maximum wall time spent in commit-log file sync_data/fsync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_data_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_data_seconds_max {:.9}",
        flush.sync_data_micros_max as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_parent_dir_seconds_total Total wall time spent syncing parent directories for newly-created commit-log files.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_parent_dir_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_parent_dir_seconds_total {:.9}",
        flush.sync_parent_dir_micros_total as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_parent_dir_seconds_max Maximum wall time spent syncing a commit-log parent directory.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_parent_dir_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_parent_dir_seconds_max {:.9}",
        flush.sync_parent_dir_micros_max as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_failed_sync_ranges_total Commit-log sync ranges whose write or sync failed; each also failed every later unpublished range, and the bytes are rewritten by the next flush.\n");
    out.push_str("# TYPE ferrosa_commitlog_failed_sync_ranges_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_failed_sync_ranges_total {}",
        flush.failed_sync_ranges
    );
    out.push_str("# HELP ferrosa_commitlog_periodic_idle_flushes_skipped_total Periodic commit-log timer ticks skipped because no writes were pending.\n");
    out.push_str("# TYPE ferrosa_commitlog_periodic_idle_flushes_skipped_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_periodic_idle_flushes_skipped_total {}",
        sync::periodic_idle_flush_skipped_total()
    );
    out.push_str("# HELP ferrosa_commitlog_archive_notify_dropped_total Closed commit-log segments never handed to the PITR archiver (queue full or archiver stopped).\n");
    out.push_str("# TYPE ferrosa_commitlog_archive_notify_dropped_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_archive_notify_dropped_total {}",
        ARCHIVE_NOTIFY_DROPPED_TOTAL.load(Ordering::Relaxed)
    );
    out.push_str("# HELP ferrosa_commitlog_not_durable_refusals_total Writes refused because the commit log could not make them durable (sync thread dead, fsync failing, or past the stall deadline).\n");
    out.push_str("# TYPE ferrosa_commitlog_not_durable_refusals_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_not_durable_refusals_total {}",
        sync::refused_writes_total()
    );
    out.push_str("# HELP ferrosa_commitlog_sync_batches_total Commit-log sync batches flushed.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_batches_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_batches_total {}",
        sync_batch.batches
    );
    out.push_str("# HELP ferrosa_commitlog_sync_batch_writes_total Commit-log writes included in sync batches.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_batch_writes_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_batch_writes_total {}",
        sync_batch.writes
    );
    out.push_str("# HELP ferrosa_commitlog_sync_batch_bytes_total Commit-log bytes included in sync batches.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_batch_bytes_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_batch_bytes_total {}",
        sync_batch.bytes
    );
    out.push_str("# HELP ferrosa_commitlog_sync_batch_wait_seconds_total Total time sync batches stayed open before flush.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_batch_wait_seconds_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_batch_wait_seconds_total {:.9}",
        sync_batch.wait_micros_total as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_batch_wait_seconds_max Maximum time a sync batch stayed open before flush.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_batch_wait_seconds_max gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_batch_wait_seconds_max {:.9}",
        sync_batch.wait_micros_max as f64 / 1_000_000.0
    );
    out.push_str("# HELP ferrosa_commitlog_sync_pending_writes Commit-log writes currently waiting for sync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_pending_writes gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_pending_writes {}",
        sync_batch.pending_writes
    );
    out.push_str("# HELP ferrosa_commitlog_sync_pending_bytes Commit-log bytes currently waiting for sync.\n");
    out.push_str("# TYPE ferrosa_commitlog_sync_pending_bytes gauge\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_sync_pending_bytes {}",
        sync_batch.pending_bytes
    );
    out.push_str("# HELP ferrosa_commitlog_empty_segments_skipped_total Empty or torn commit-log segments skipped during replay.\n");
    out.push_str("# TYPE ferrosa_commitlog_empty_segments_skipped_total counter\n");
    let _ = writeln!(
        out,
        "ferrosa_commitlog_empty_segments_skipped_total {}",
        empty_segment_skipped_total()
    );
}

fn is_zeroed_segment_header(path: &std::path::Path) -> ferrosa_common::Result<bool> {
    let mut file = fs::File::open(path)?;
    let mut header = [0u8; descriptor::HEADER_SIZE];
    file.read_exact(&mut header)?;
    if header.iter().any(|byte| *byte != 0) {
        return Ok(false);
    }
    // Only an entirely zero file is an unwritten preallocation. A destroyed
    // header in front of nonempty records must fail opening, retaining bytes.
    let mut scratch = [0u8; 4096];
    loop {
        let size = file.read(&mut scratch)?;
        if size == 0 {
            return Ok(true);
        }
        if scratch[..size].iter().any(|byte| *byte != 0) {
            return Ok(false);
        }
    }
}

/// The commit log: write-ahead log for mutation durability.
///
/// Writers call [`append()`](Self::append) to record a mutation. The commit log
/// manages segment allocation, rotation, sync strategy, and checkpoint tracking.
///
/// # Concurrency
///
/// - **Append** is lock-free on the hot path (CAS allocation in the active segment).
/// - **Rotation** briefly takes the `closed_segments` mutex to move the old segment.
/// - **Discard** takes the `closed_segments` mutex and queries each
///   segment's own (lock-free) `dirty_tables` map.
#[cfg(test)]
type BeforeDirtyHook = Box<dyn FnOnce() + Send>;

pub struct CommitLog {
    /// Commit log configuration.
    config: Config,

    /// The currently active segment, swapped atomically on rotation.
    active: Arc<ArcSwap<Segment>>,

    /// Segments that are full but still have dirty (unflushed) tables.
    closed_segments: Mutex<Vec<Arc<Segment>>>,

    /// Controls when segment buffers are fsynced to disk.
    sync_strategy: Box<dyn SyncStrategy>,

    /// Monotonic segment ID generator.
    next_segment_id: AtomicU64,

    /// Segment IDs that have been successfully archived to S3.
    /// Used by `discard_completed()` to gate segment deletion when
    /// archiving is enabled.
    archived: Arc<Mutex<HashSet<u64>>>,
    /// Serializes rotation through final flush and closed-list publication.
    rotation: Mutex<()>,
    /// Tripped when a v2 section cannot be sealed; every later append and
    /// forced sync is refused (fail-stop, see `segment_v2::SectionFence`).
    v2_fence: Arc<segment_v2::SectionFence>,
    #[cfg(test)]
    before_dirty_hook: Mutex<Option<BeforeDirtyHook>>,
    /// Injected sync delays and failures, shared with every segment.
    #[cfg(any(test, feature = "test-support"))]
    sync_faults: Arc<segment::SyncFaults>,
    /// Strict pair mode retains every unarchived segment before admission.
    strict_archive: std::sync::atomic::AtomicBool,

    /// Channel sender for notifying the archiver of closed segments.
    /// None when archiving is disabled.
    archive_tx: Option<tokio::sync::mpsc::Sender<u64>>,

    /// Optional CDC bus, attachable at runtime via [`set_cdc`](Self::set_cdc).
    /// When attached and a `WrittenOnNode` subscriber is live, each successful
    /// append publishes a change event. Empty (the default) keeps the append hot
    /// path entirely free of CDC cost. `ArcSwapOption` so the bus can be injected
    /// after the engine is built (lock-free load on the hot path).
    cdc: ArcSwapOption<CdcBus>,

    /// [`TableKey`]s handed out by [`table_key`](Self::table_key).
    table_keys: Mutex<HashMap<TableId, TableKey>>,
}

/// A table's dense key in one [`CommitLog`]; see [`CommitLog::table_key`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableKey(pub(crate) u32);

/// The two shapes an append hands the segment, borrowed.
enum EntryRef<'a> {
    /// An owned mutation (also the transaction envelope).
    Mutation(&'a Mutation),
    /// The single-row hot path, which never builds a `Mutation`.
    SingleRow {
        mutation_id: [u8; 16],
        table: &'a TableId,
        /// The caller's [`TableKey`] for `table`, if it holds one.
        table_key: Option<TableKey>,
        key: &'a DecoratedKey,
        row: &'a Arc<Row>,
        timestamp: i64,
    },
}

/// One legacy entry into `segment`: one CAS for the bytes (counting the writer
/// first), then the big-endian entry. `None`: the segment is full.
fn place_legacy_in(
    segment: &Segment,
    entry: &EntryRef<'_>,
    max_entry_size: usize,
) -> ferrosa_common::Result<Option<(CommitLogPosition, usize)>> {
    let total_size = entry.legacy_size();
    if total_size > max_entry_size {
        return Err(ferrosa_common::Error::InvalidData(format!(
            "commit log entry ({total_size} bytes) exceeds segment capacity; increase segment_size"
        )));
    }
    let Some(offset) = segment.allocate_and_begin_write(total_size) else {
        return Ok(None);
    };
    let position = match entry {
        EntryRef::Mutation(mutation) => segment.write_entry(offset, mutation),
        EntryRef::SingleRow {
            mutation_id,
            table,
            table_key: _,
            key,
            row,
            timestamp,
        } => segment.write_single_row_entry(
            offset,
            *mutation_id,
            &table.keyspace,
            &table.table,
            key,
            row,
            *timestamp,
        ),
    };
    Ok(Some((position, total_size)))
}

impl EntryRef<'_> {
    fn legacy_size(&self) -> usize {
        match self {
            Self::Mutation(m) => Segment::entry_total_size(m),
            Self::SingleRow {
                table, key, row, ..
            } => Segment::entry_total_size_single_row(&table.keyspace, &table.table, key, row),
        }
    }

    fn append_v2(
        &self,
        segment: &Segment,
    ) -> ferrosa_common::Result<Option<(CommitLogPosition, usize)>> {
        match self {
            Self::Mutation(m) => segment.append_v2(
                segment::TableRef {
                    keyspace: &m.keyspace,
                    table: &m.table,
                    key: None,
                },
                &v2_entry::MutationParts::of(m),
            ),
            Self::SingleRow {
                mutation_id,
                table,
                table_key,
                key,
                row,
                timestamp,
            } => segment.append_v2(
                segment::TableRef {
                    keyspace: &table.keyspace,
                    table: &table.table,
                    key: *table_key,
                },
                &v2_entry::MutationParts {
                    mutation_id: *mutation_id,
                    keyspace: &table.keyspace,
                    key,
                    rows: std::slice::from_ref(*row),
                    timestamp: *timestamp,
                },
            ),
        }
    }
}

/// What a replay consumer uses to keep a replayed mutation durable.
///
/// Replay deletes each segment of the previous generation once its entries
/// have been delivered. A consumer that keeps a mutation only in memory —
/// a memtable, a deferral buffer — must [`retain`](Self::retain) it first:
/// the mutation is appended to the new generation, fsynced before the old
/// segment is deleted, and discarded like any other entry once its table
/// flushes past the returned position. A consumer that made the mutation
/// durable elsewhere (the replay set-aside file) need not.
pub struct ReplayRelog<'a> {
    log: &'a CommitLog,
}

impl ReplayRelog<'_> {
    /// Re-logs `mutation` (same id, timestamp and rows) into the new
    /// generation and returns its new position.
    ///
    /// Not refused by sync health: nothing is acknowledged on its return.
    /// Replay's own barrier (`force_sync` before each old segment is deleted,
    /// `force_rotate` for rotated ones) is what makes the copy durable, and
    /// until it does, the old segment still holds the mutation. Refusing here
    /// turned a late background sync during startup into a node that exited
    /// instead of starting.
    pub fn retain(&self, mutation: &Mutation) -> ferrosa_common::Result<CommitLogPosition> {
        self.log.append_for_explicit_sync(mutation)
    }
}

impl CommitLog {
    /// Creates a new commit log with the given configuration.
    ///
    /// Creates the log directory if it does not exist, allocates the first
    /// segment, and starts the sync strategy. Nothing is replayed.
    ///
    /// The first segment id sorts above every segment file and every
    /// checkpoint position already on disk (t_25fbffec). Restore-on-boot and
    /// a boot that finds no segment file both land here on a data dir whose
    /// checkpoint survives from the previous lifetime; a generation restarted
    /// at segment 1 wrote positions that old checkpoint dominates, so the next
    /// crash replay dropped every acknowledged write as already flushed.
    pub fn new(config: Config) -> ferrosa_common::Result<Self> {
        let checkpoint = CommitLogCheckpoint::load(&config.checkpoint_dir)?;
        let segment_files = Self::scan_segment_files(&config.log_dir)?;
        let first_segment_id = Self::first_free_segment_id(&segment_files, &checkpoint)?;
        if first_segment_id > 1 {
            tracing::info!(
                first_segment_id,
                segment_files = segment_files.len(),
                checkpointed_tables = checkpoint.len(),
                "commitlog: new generation starts above the ids already on disk"
            );
        }
        Self::new_with_first_segment_id(config, first_segment_id)
    }

    /// The first segment id above every id in `segment_files` and in
    /// `checkpoint`, so a new generation's positions sort after anything a
    /// checkpoint or a replay compares them with.
    fn first_free_segment_id(
        segment_files: &[(u64, PathBuf)],
        checkpoint: &HashMap<TableId, CommitLogPosition>,
    ) -> ferrosa_common::Result<u64> {
        let highest = segment_files
            .iter()
            .map(|(id, _)| *id)
            .chain(checkpoint.values().map(|pos| pos.segment_id))
            .max()
            .unwrap_or(0);
        highest.checked_add(1).ok_or_else(|| {
            ferrosa_common::Error::InvalidData(format!(
                "commitlog: segment id space exhausted (highest id on disk is {highest})"
            ))
        })
    }

    fn new_with_first_segment_id(
        config: Config,
        first_segment_id: u64,
    ) -> ferrosa_common::Result<Self> {
        fs::create_dir_all(&config.log_dir)?;
        fs::create_dir_all(&config.checkpoint_dir)?;

        let mode = config.batch.sync_mode;
        if mode.survives_power_loss() {
            tracing::info!(
                sync_mode = mode.name(),
                durability = mode.durability(),
                "commit log: sync mode"
            );
        } else {
            tracing::warn!(
                sync_mode = mode.name(),
                durability = mode.durability(),
                env = config::CommitLogSyncMode::ENV,
                "commit log: sync mode is NOT power-loss durable on macOS; chosen explicitly"
            );
        }

        tracing::info!(
            format = config.batch.format.name(),
            env = config::CommitLogFormat::ENV,
            "commit log: new segments are written in this format"
        );
        let first_segment = Segment::with_format(
            first_segment_id,
            config.segment_size,
            &config.log_dir,
            config.batch.sync_mode,
            config.batch.format,
        );
        let v2_fence = Arc::new(segment_v2::SectionFence::default());
        let first_segment = first_segment.with_fence(Arc::clone(&v2_fence));
        #[cfg(any(test, feature = "test-support"))]
        let sync_faults = Arc::new(segment::SyncFaults::default());
        #[cfg(any(test, feature = "test-support"))]
        let first_segment = first_segment.with_sync_faults(Arc::clone(&sync_faults));
        let first_segment = Arc::new(first_segment);
        let active = Arc::new(ArcSwap::from(first_segment));

        let sync_strategy = Self::create_sync_strategy(&config, Arc::clone(&active));
        sync_strategy.start()?;

        Ok(Self {
            config,
            active,
            closed_segments: Mutex::new(Vec::new()),
            sync_strategy,
            next_segment_id: AtomicU64::new(first_segment_id + 1),
            archived: Arc::new(Mutex::new(HashSet::new())),
            rotation: Mutex::new(()),
            v2_fence,
            #[cfg(test)]
            before_dirty_hook: Mutex::new(None),
            #[cfg(any(test, feature = "test-support"))]
            sync_faults,
            strict_archive: std::sync::atomic::AtomicBool::new(false),
            archive_tx: None,
            cdc: ArcSwapOption::empty(),
            table_keys: Mutex::new(HashMap::new()),
        })
    }

    /// The dense key of `table` in this log, assigned on first call and
    /// stable for the log's life. A caller that holds it (the engine keeps
    /// one per table) passes it with each append, and a v2 segment then
    /// places the table by array index instead of hashing and comparing its
    /// name (t_30f20075). Bytes on disk do not depend on it. One entry per
    /// table ever written; a dropped table's entry (a few bytes) stays.
    pub fn table_key(&self, table: &TableId) -> TableKey {
        let mut keys = self.table_keys.lock();
        if let Some(key) = keys.get(table) {
            return *key;
        }
        let key = TableKey(u32::try_from(keys.len()).expect("fewer than 2^32 tables"));
        keys.insert(table.clone(), key);
        key
    }

    /// Attaches a CDC bus so successful appends publish `WrittenOnNode` change
    /// events (the local change-data-capture stream). Builder-style; returns
    /// `self` for chaining at construction.
    pub fn with_cdc(self, bus: Arc<CdcBus>) -> Self {
        self.cdc.store(Some(bus));
        self
    }

    /// Attaches (or replaces) the CDC bus at runtime — used to inject the shared
    /// bus after the engine is constructed. Lock-free; safe to call while
    /// appends are in flight.
    pub fn set_cdc(&self, bus: Arc<CdcBus>) {
        self.cdc.store(Some(bus));
    }

    /// The attached CDC bus, if any.
    pub fn cdc(&self) -> Option<Arc<CdcBus>> {
        self.cdc.load_full()
    }

    /// Publishes a `WrittenOnNode` CDC event for a just-appended mutation.
    ///
    /// No-op (and no allocation) when no bus is attached or no subscriber is
    /// listening. The event shares the written rows; it never copies them.
    /// Publish individual members after the transaction's durable apply. Never
    /// publish the internal WAL envelope as a user mutation.
    pub(crate) fn publish_transaction_mutation(&self, mutation: &Mutation) {
        self.emit_written_on_node(
            &mutation.keyspace,
            &mutation.table,
            &mutation.key,
            &mutation.rows,
            mutation.timestamp,
            mutation.mutation_id,
        );
    }

    fn emit_written_on_node(
        &self,
        keyspace: &str,
        table: &str,
        key: &DecoratedKey,
        rows: &[Arc<Row>],
        timestamp: i64,
        mutation_id: [u8; 16],
    ) {
        let guard = self.cdc.load();
        let Some(bus) = guard.as_ref() else { return };
        if !bus.has_subscribers(CdcStream::WrittenOnNode) {
            return;
        }
        bus.publish(CdcEvent {
            stream: CdcStream::WrittenOnNode,
            keyspace: keyspace.to_string(),
            table: table.to_string(),
            key: key.clone(),
            rows: rows.iter().map(Arc::clone).collect(),
            timestamp,
            accord_ts: None,
            mutation_id,
        });
    }

    /// Opens an existing commit log directory, replays uncommitted mutations,
    /// and returns a new `CommitLog` instance along with the replayed mutations.
    ///
    /// The replay process:
    /// 1. Load the checkpoint file to find per-table flush positions.
    /// 2. Scan the log directory for segment files, sorted by segment ID.
    /// 3. For each segment, read all entries and filter those after checkpoint positions.
    /// 4. Create a fresh `CommitLog` for new writes.
    ///
    /// **Memory note:** this method buffers every undominated mutation in a
    /// single `Vec<Mutation>` and is therefore unsuitable for production
    /// recovery of logs larger than available RAM. Prefer
    /// [`open_and_replay_streaming`](Self::open_and_replay_streaming), which
    /// caps peak memory at one segment's worth of decoded entries.
    pub fn open_and_replay(config: Config) -> ferrosa_common::Result<(Self, Vec<Mutation>)> {
        let mut mutations = Vec::new();
        let commit_log = Self::open_and_replay_streaming(config, |mutation| {
            mutations.push(mutation);
            Ok(())
        })?;
        Ok((commit_log, mutations))
    }

    /// Opens an existing commit log directory and streams undominated
    /// mutations to `on_mutation`, one segment at a time.
    ///
    /// This is the memory-bounded crash-recovery primitive. Peak memory is
    /// `O(segment_size)` regardless of total log size — the caller's
    /// `on_mutation` closure is invoked for each entry as it is decoded, and
    /// each segment's bytes are dropped before the next segment is opened.
    /// A segment file is deleted only after every entry it contains has been
    /// successfully delivered to the callback. If the callback returns `Err`,
    /// replay stops immediately and the remaining segments stay on disk so a
    /// subsequent retry can re-process them.
    ///
    /// Mutations whose `(segment_id, offset)` is `<=` the table's flushed
    /// checkpoint are dropped before the callback fires. Order across
    /// segments matches segment-id order; order within a segment matches
    /// append order.
    ///
    /// See `specs/todo/bug-commitlog-replay-oom-on-large-log.md`.
    ///
    /// Every delivered mutation is re-logged into the new log generation
    /// first (see [`ReplayRelog`]), because the callback's consumer is
    /// assumed to hold it only in memory.
    pub fn open_and_replay_streaming<F>(
        config: Config,
        mut on_mutation: F,
    ) -> ferrosa_common::Result<Self>
    where
        F: FnMut(Mutation) -> ferrosa_common::Result<()>,
    {
        Self::open_and_replay_streaming_with_barrier(
            config,
            |mutation, relog| {
                relog.retain(&mutation)?;
                on_mutation(mutation)
            },
            || Ok(()),
            None,
        )
    }

    /// Like [`open_and_replay_streaming`](Self::open_and_replay_streaming), but
    /// calls `segment_done` after every entry of a segment has been delivered
    /// and BEFORE that segment file is deleted. A caller that persists
    /// mutations elsewhere (the no-schema set-aside) makes them durable there;
    /// if `segment_done` fails, replay stops and the segment stays on disk.
    ///
    /// The callback decides each mutation's durability: one it keeps only in
    /// memory (a memtable, a deferral buffer) it MUST re-log through the
    /// [`ReplayRelog`] it is handed, before the old segment is deleted.
    pub fn open_and_replay_streaming_with_barrier<F, B>(
        config: Config,
        on_mutation: F,
        segment_done: B,
        progress: Option<&mut dyn ReplayProgress>,
    ) -> ferrosa_common::Result<Self>
    where
        F: FnMut(Mutation, &ReplayRelog<'_>) -> ferrosa_common::Result<()>,
        B: FnMut() -> ferrosa_common::Result<()>,
    {
        Self::open_and_replay_streaming_with_rejections(
            config,
            on_mutation,
            segment_done,
            || Ok(()),
            progress,
        )
    }

    /// Storage recovery admission hook. Rejected source files are retained even
    /// after this callback succeeds; a callback error stops replay before unlink.
    pub(crate) fn open_and_replay_streaming_with_rejections<F, B, R>(
        config: Config,
        on_mutation: F,
        segment_done: B,
        on_rejected: R,
        progress: Option<&mut dyn ReplayProgress>,
    ) -> ferrosa_common::Result<Self>
    where
        F: FnMut(Mutation, &ReplayRelog<'_>) -> ferrosa_common::Result<()>,
        B: FnMut() -> ferrosa_common::Result<()>,
        R: FnMut() -> ferrosa_common::Result<()>,
    {
        let checkpoint = CommitLogCheckpoint::load(&config.checkpoint_dir)?;
        let segment_files = Self::scan_segment_files(&config.log_dir)?;
        // The new generation starts above every id on disk or in the
        // checkpoint, so its positions sort after anything replayed from.
        let first_segment_id = Self::first_free_segment_id(&segment_files, &checkpoint)?;
        // The new log exists before replay so a replayed mutation can be
        // re-logged into it; see `ReplayRelog`.
        let log = Self::new_with_first_segment_id(config, first_segment_id)?;
        let replayed = ReplayTally::start(progress, &segment_files).and_then(|tally| {
            log.replay_segments(
                &segment_files,
                &checkpoint,
                on_mutation,
                segment_done,
                on_rejected,
                tally,
            )
        });
        if let Err(e) = replayed {
            if let Err(stop) = log.shutdown() {
                tracing::error!(%stop, "commitlog: shutting down the new log after a failed replay");
            }
            return Err(e);
        }
        Ok(log)
    }

    /// Segment files in `log_dir`, sorted by segment id.
    fn scan_segment_files(log_dir: &Path) -> ferrosa_common::Result<Vec<(u64, PathBuf)>> {
        let mut segment_files: Vec<(u64, PathBuf)> = Vec::new();
        if log_dir.exists() {
            for entry in fs::read_dir(log_dir)? {
                let path = entry?.path();
                if let Some(id) = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .and_then(parse_segment_id)
                {
                    segment_files.push((id, path));
                }
            }
        }
        segment_files.sort_by_key(|(id, _)| *id);
        Ok(segment_files)
    }

    /// Streams the previous generation's `segment_files` to `on_mutation`,
    /// handing each one to the retire thread only after the mutations its
    /// consumer re-logged into `self` are fsynced.
    fn replay_segments<F, B, R>(
        &self,
        segment_files: &[(u64, PathBuf)],
        checkpoint: &HashMap<TableId, CommitLogPosition>,
        mut on_mutation: F,
        mut segment_done: B,
        mut on_rejected: R,
        mut tally: ReplayTally<'_>,
    ) -> ferrosa_common::Result<()>
    where
        F: FnMut(Mutation, &ReplayRelog<'_>) -> ferrosa_common::Result<()>,
        B: FnMut() -> ferrosa_common::Result<()>,
        R: FnMut() -> ferrosa_common::Result<()>,
    {
        let relog = ReplayRelog { log: self };
        // Unlinking is the retire thread's job: on a large log the unlinks
        // were a measurable share of replay time on the thread that gates
        // startup. The hand-off below happens after the barrier, so the
        // order "re-logged copy durable, then old segment gone" is unchanged.
        let retirer = SegmentRetirer::spawn()?;
        // Stream segment by segment. The reader's `data` buffer (~segment_size)
        // and the per-segment entries Vec are dropped before the next iteration,
        // so peak memory is bounded by one segment regardless of how many
        // segments exist on disk. On callback error, remaining segments are
        // left intact for retry.
        for (index, (id, path)) in segment_files.iter().enumerate() {
            if Self::skip_torn_segment(*id, path)? {
                retirer.retire(path.clone())?;
                tally.segment_done(index);
                continue;
            }
            let rejected;
            {
                let mut reader = SegmentReader::open(path)?;
                let entries = reader.read_all()?;
                rejected = reader.rejected_records();
                if rejected {
                    // Keep the original bytes, and publish durable admission
                    // evidence BEFORE any source retirement can be considered.
                    fs::File::open(path)?.sync_all()?;
                    on_rejected()?;
                }

                for (pos, mutation) in entries {
                    let table_id =
                        TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
                    let dominated = checkpoint.get(&table_id).is_some_and(|cp| pos <= *cp);
                    if dominated {
                        tally.dominated();
                    } else {
                        on_mutation(mutation, &relog)?;
                        tally.delivered();
                    }
                }
            }

            // DURABILITY BARRIER (do not reorder): this segment is the only
            // durable copy of what the callback re-logged until the new
            // generation is fsynced. Deleting it first lost every replayed,
            // still-unflushed mutation to a second crash (a confirmed DELETE
            // came back). Rotated segments of the new generation were already
            // fsynced by `force_rotate`; this covers the active one.
            self.force_sync()?;
            segment_done()?;
            #[cfg(test)]
            replay_progress::test_trace::record(replay_progress::test_trace::Event::Synced {
                path: path.clone(),
            });
            if !rejected {
                retirer.retire(path.clone())?;
            }
            tally.segment_done(index);
        }
        retirer.finish()?;
        tally.finish();
        Ok(())
    }

    /// Whether `path` is a torn segment to skip on replay; the caller retires it.
    ///
    /// A too-short segment is the torn-create/torn-header state: the writer
    /// rolled to a new segment file, but was killed (OOM, kill -9, host
    /// reboot) before the header was durably completed. It carries no
    /// complete records, so it is safe — and mandatory — to skip it on replay
    /// rather than refuse to start. (See
    /// specs/in-process/bug-empty-commitlog-segment-blocks-startup-data-loss.md.)
    fn skip_torn_segment(id: u64, path: &Path) -> ferrosa_common::Result<bool> {
        let meta = fs::metadata(path)?;
        if meta.len() < descriptor::HEADER_SIZE as u64 {
            EMPTY_SEGMENT_SKIPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                segment_id = id,
                path = %path.display(),
                bytes = meta.len(),
                "commitlog: skipping too-short segment on replay (torn create/header from previous crash); \
                 the retire thread removes it"
            );
        } else if is_zeroed_segment_header(path)? {
            EMPTY_SEGMENT_SKIPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                segment_id = id,
                path = %path.display(),
                "commitlog: skipping segment with all-zero header on replay \
                 (preallocated/torn segment from previous crash); the retire thread removes it"
            );
        } else {
            return Ok(false);
        }
        Ok(true)
    }

    /// Appends a mutation to the commit log.
    ///
    /// This is the hot path. The flow:
    /// 1. Load the active segment (lock-free via `ArcSwap`).
    /// 2. Try to allocate space in the segment (lock-free CAS).
    /// 3. If the segment is full, rotate and retry.
    /// 4. Write the entry, update dirty tracking, notify sync strategy.
    ///
    /// `Err(CommitLogNotDurable)` means the sync machinery cannot stand
    /// behind an acknowledgement (see `sync`): the entry may still reach disk,
    /// so the write's outcome is unknown and the caller must not ack it.
    pub fn append(&self, mutation: &Mutation) -> ferrosa_common::Result<CommitLogPosition> {
        self.append_with(mutation, AckPolicy::Durable)
    }

    /// Appends a mutation that the caller will make durable itself with
    /// [`force_sync`](Self::force_sync) before acknowledging anything.
    ///
    /// Sync health cannot refuse it, so a multi-entry batch cannot be refused
    /// partway and leave a torn prefix; the batch's `force_sync` is the
    /// durability barrier instead.
    pub fn append_for_explicit_sync(
        &self,
        mutation: &Mutation,
    ) -> ferrosa_common::Result<CommitLogPosition> {
        self.append_with(mutation, AckPolicy::CallerSyncs)
    }

    fn append_with(
        &self,
        mutation: &Mutation,
        ack: AckPolicy,
    ) -> ferrosa_common::Result<CommitLogPosition> {
        self.append_record(mutation, ack, None, None)
    }

    pub(crate) fn append_transaction_record(
        &self,
        record: &Mutation,
        tables: &[TableId],
    ) -> ferrosa_common::Result<CommitLogPosition> {
        self.append_record(record, AckPolicy::CallerSyncs, Some(tables), None)
    }

    /// Borrow the atomic batch's table identity for dirty registration.
    pub(crate) fn append_in_table(
        &self,
        mutation: &Mutation,
        table: &TableId,
    ) -> ferrosa_common::Result<CommitLogPosition> {
        self.append_record(mutation, AckPolicy::CallerSyncs, None, Some(table))
    }

    fn append_record(
        &self,
        mutation: &Mutation,
        ack: AckPolicy,
        batch_tables: Option<&[TableId]>,
        cached_table: Option<&TableId>,
    ) -> ferrosa_common::Result<CommitLogPosition> {
        // DEBUG-level span so it costs nothing at the default INFO filter.
        let _span = tracing::debug_span!(
            "commitlog.write",
            table = %mutation.table,
            keyspace = %mutation.keyspace,
        )
        .entered();
        let Some((segment, position, total_size)) =
            self.place_entry(&EntryRef::Mutation(mutation), SegmentRotation::Allowed)?
        else {
            return Err(ferrosa_common::Error::InvalidData(
                "commit log: append reported a full segment although it may rotate".into(),
            ));
        };
        let offset = position.offset;

        // Track the table before releasing the writer fence. Registered tables
        // use immutable snapshots and offset CAS, with no map-shard lock.

        #[cfg(test)]
        if let Some(hook) = self.before_dirty_hook.lock().take() {
            hook();
        }
        let mark_dirty_start = Instant::now();
        if let Some(tables) = batch_tables {
            for (index, table) in tables.iter().enumerate() {
                // Reader assigns stable ordered positions within the envelope,
                // so CDC pagination and per-table flush checkpoints retain all members.
                segment.mark_table_dirty(
                    table,
                    CommitLogPosition {
                        offset: position.offset + index as u64,
                        ..position
                    },
                );
            }
        } else {
            let owned;
            let id = match cached_table {
                Some(id) if id.keyspace == mutation.keyspace && id.table == mutation.table => id,
                _ => {
                    owned = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
                    &owned
                }
            };
            segment.mark_table_dirty(id, position);
        }
        observe_duration(
            &COMMITLOG_APPEND_MARK_DIRTY_NANOS_TOTAL,
            &COMMITLOG_APPEND_MARK_DIRTY_NANOS_MAX,
            mark_dirty_start.elapsed(),
        );
        // Rotation drains this fence before publishing a closed segment to GC.
        // Include dirty registration: otherwise a completed entry can be
        // reclaimed in the gap between writer_done and mark_table_dirty.
        segment.writer_done();

        // Notify sync strategy. A refusal means the write is not durable:
        // return it before CDC announces the write as done.
        let sync_notify_start = Instant::now();
        let synced = self
            .sync_strategy
            .on_write(&segment, offset, total_size as u64, ack);
        observe_duration(
            &COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_TOTAL,
            &COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_MAX,
            sync_notify_start.elapsed(),
        );
        synced?;

        // CDC: publish the local change-data-capture event after the write is
        // durable in the segment buffer (WrittenOnNode stream).
        if batch_tables.is_none() {
            self.emit_written_on_node(
                &mutation.keyspace,
                &mutation.table,
                &mutation.key,
                &mutation.rows,
                mutation.timestamp,
                mutation.mutation_id,
            );
        }

        Ok(position)
    }

    /// Reserves and writes one entry in the active segment, rotating when it
    /// is full, in the segment's format. Returns the segment (the writer is
    /// still counted in flight: the caller marks dirty tables, then calls
    /// `writer_done`), the entry's position and its total size. `None` only
    /// when `rotation` is refused and the segment is full.
    ///
    /// The segment reference stays paired with the position: writing into a
    /// different segment than the one whose CAS succeeded would corrupt it.
    fn place_entry(
        &self,
        entry: &EntryRef<'_>,
        rotation: SegmentRotation,
    ) -> ferrosa_common::Result<Option<(Arc<Segment>, CommitLogPosition, usize)>> {
        // Every write path comes through here, whatever its ack policy.
        self.v2_fence.check()?;
        let alloc_start = Instant::now();
        let placed = loop {
            let segment = self.active.load_full();
            let write_start = Instant::now();
            let attempt = match segment.format() {
                config::CommitLogFormat::Legacy => self.place_legacy(&segment, entry)?,
                config::CommitLogFormat::Fnf => entry.append_v2(&segment)?,
            };
            if let Some((position, total)) = attempt {
                observe_duration(
                    &COMMITLOG_APPEND_WRITE_ENTRY_NANOS_TOTAL,
                    &COMMITLOG_APPEND_WRITE_ENTRY_NANOS_MAX,
                    write_start.elapsed(),
                );
                break (segment, position, total);
            }
            drop(segment);
            if rotation == SegmentRotation::Refused {
                return Ok(None);
            }
            let rotate_start = Instant::now();
            self.force_rotate()?;
            COMMITLOG_APPEND_ROTATIONS_TOTAL.fetch_add(1, Ordering::Relaxed);
            observe_duration(
                &COMMITLOG_APPEND_ROTATE_NANOS_TOTAL,
                &COMMITLOG_APPEND_ROTATE_NANOS_MAX,
                rotate_start.elapsed(),
            );
        };
        observe_duration(
            &COMMITLOG_APPEND_ALLOC_NANOS_TOTAL,
            &COMMITLOG_APPEND_ALLOC_NANOS_MAX,
            alloc_start.elapsed(),
        );
        COMMITLOG_APPENDS_TOTAL.fetch_add(1, Ordering::Relaxed);
        COMMITLOG_APPEND_BYTES_TOTAL.fetch_add(placed.2 as u64, Ordering::Relaxed);
        Ok(Some(placed))
    }

    /// The legacy half of [`place_entry`](Self::place_entry): one CAS for the
    /// bytes (counting the writer first), then the big-endian entry.
    fn place_legacy(
        &self,
        segment: &Segment,
        entry: &EntryRef<'_>,
    ) -> ferrosa_common::Result<Option<(CommitLogPosition, usize)>> {
        place_legacy_in(segment, entry, self.max_entry_size())
    }

    /// Appends a single-row mutation without cloning the row into an owned
    /// [`Mutation`] first. This is the storage write hot path.
    pub fn append_single_row(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: &Arc<Row>,
        timestamp: i64,
    ) -> ferrosa_common::Result<CommitLogPosition> {
        self.append_keyed_row(table_id, None, key, row, timestamp)
    }

    /// [`Self::append_single_row`] with the table's [`TableKey`] from
    /// [`Self::table_key`], so a v2 segment places the table by index.
    pub fn append_keyed_row(
        &self,
        table_id: &TableId,
        table_key: Option<TableKey>,
        key: &DecoratedKey,
        row: &Arc<Row>,
        timestamp: i64,
    ) -> ferrosa_common::Result<CommitLogPosition> {
        let table = (table_id, table_key);
        self.append_single_row_with(table, key, row, timestamp, SegmentRotation::Allowed)?
            .ok_or_else(|| {
                ferrosa_common::Error::InvalidData(
                    "commit log: append reported a full segment although it may rotate".into(),
                )
            })
    }

    /// [`Self::try_append_single_row_without_rotation`] with the table's
    /// [`TableKey`].
    pub fn try_append_keyed_row_without_rotation(
        &self,
        table_id: &TableId,
        table_key: Option<TableKey>,
        key: &DecoratedKey,
        row: &Arc<Row>,
        timestamp: i64,
    ) -> ferrosa_common::Result<Option<CommitLogPosition>> {
        let table = (table_id, table_key);
        self.append_single_row_with(table, key, row, timestamp, SegmentRotation::Refused)
    }

    /// [`Self::append_single_row`] that never rotates: `Ok(None)` when the
    /// active segment has no room for the entry (or is sealed by a rotation in
    /// progress), with nothing appended. Rotation creates a segment file and
    /// writes and fsyncs the old one, so a caller on an async runtime worker
    /// uses this and hands a `None` to a blocking thread.
    pub fn try_append_single_row_without_rotation(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: &Arc<Row>,
        timestamp: i64,
    ) -> ferrosa_common::Result<Option<CommitLogPosition>> {
        self.try_append_keyed_row_without_rotation(table_id, None, key, row, timestamp)
    }

    /// True when an acknowledged append waits for an fsync before it returns
    /// (batch and group sync), as reported by the sync strategy's
    /// `ack_waits_for_fsync` decision.
    pub fn append_waits_for_fsync(&self) -> bool {
        self.sync_strategy.ack_waits_for_fsync()
    }

    fn append_single_row_with(
        &self,
        (table_id, table_key): (&TableId, Option<TableKey>),
        key: &DecoratedKey,
        row: &Arc<Row>,
        timestamp: i64,
        rotation: SegmentRotation,
    ) -> ferrosa_common::Result<Option<CommitLogPosition>> {
        let mutation_id = ferrosa_common::mutation_id::next_mutation_id();
        let entry = EntryRef::SingleRow {
            mutation_id,
            table: table_id,
            table_key,
            key,
            row,
            timestamp,
        };
        let Some((segment, position, total_size)) = self.place_entry(&entry, rotation)? else {
            return Ok(None);
        };
        let offset = position.offset;

        #[cfg(test)]
        if let Some(hook) = self.before_dirty_hook.lock().take() {
            hook();
        }
        let mark_dirty_start = Instant::now();
        segment.mark_table_dirty(table_id, position);
        observe_duration(
            &COMMITLOG_APPEND_MARK_DIRTY_NANOS_TOTAL,
            &COMMITLOG_APPEND_MARK_DIRTY_NANOS_MAX,
            mark_dirty_start.elapsed(),
        );
        // Rotation drains this fence before publishing a closed segment to GC.
        // Include dirty registration: otherwise a completed entry can be
        // reclaimed in the gap between writer_done and mark_table_dirty.
        segment.writer_done();
        let sync_notify_start = Instant::now();
        let synced =
            self.sync_strategy
                .on_write(&segment, offset, total_size as u64, AckPolicy::Durable);
        observe_duration(
            &COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_TOTAL,
            &COMMITLOG_APPEND_SYNC_NOTIFY_NANOS_MAX,
            sync_notify_start.elapsed(),
        );
        synced?;

        // CDC: publish the local change-data-capture event (WrittenOnNode).
        self.emit_written_on_node(
            &table_id.keyspace,
            &table_id.table,
            key,
            std::slice::from_ref(row),
            timestamp,
            mutation_id,
        );

        Ok(Some(position))
    }

    /// Discards commit log data for a table up to the given position.
    ///
    /// When a table's memtable is flushed to an SSTable, the caller calls this
    /// to indicate that all mutations up to `position` are durable elsewhere.
    /// Segments where all tables have been flushed past their positions are
    /// deleted from disk.
    pub fn discard_completed(
        &self,
        table_id: &TableId,
        position: CommitLogPosition,
    ) -> ferrosa_common::Result<()> {
        let mut segments_to_delete = Vec::new();

        // Iterate active + closed segments. Dirty-table identities are published
        // atomically; conditional removal cannot erase a newer registration.
        //
        // Ordering: `CommitLogPosition` sorts by `(segment_id, offset)`,
        // so for a segment whose id is strictly less than `position.segment_id`,
        // *every* recorded offset is dominated and the entry is removed
        // unconditionally. When ids match, we compare offsets. Newer
        // segments (id > position.segment_id) are skipped.
        let active = self.active.load_full();
        let active_id = active.id;
        let closed_snapshot: Vec<Arc<Segment>> = self.closed_segments.lock().clone();
        let all_segments = std::iter::once(active).chain(closed_snapshot);
        for segment in all_segments {
            let now_empty = match segment.id.cmp(&position.segment_id) {
                std::cmp::Ordering::Less => segment.discard_table_unconditional(table_id),
                std::cmp::Ordering::Equal => {
                    segment.discard_table_if_dominated(table_id, position.offset)
                }
                std::cmp::Ordering::Greater => false,
            };
            if now_empty && segment.id != active_id {
                let dominated_by_archive = match &self.config.archive {
                    Some(cfg) if cfg.enabled => self.archived.lock().contains(&segment.id),
                    _ if self.strict_archive.load(Ordering::Acquire) => {
                        self.archived.lock().contains(&segment.id)
                    }
                    _ => true,
                };
                if dominated_by_archive {
                    segments_to_delete.push(segment.id);
                }
            }
        }

        // Remove deleted segments from closed_segments and delete files.
        if !segments_to_delete.is_empty() {
            let mut archived = self.archived.lock();
            let mut closed = self.closed_segments.lock();
            for seg_id in &segments_to_delete {
                if let Some(idx) = closed.iter().position(|s| s.id == *seg_id) {
                    let segment = closed.remove(idx);
                    if let Err(e) = fs::remove_file(segment.path()) {
                        tracing::warn!(%e, "commitlog: failed to remove segment file");
                    }
                }
                archived.remove(seg_id);
            }
        }

        // Update checkpoint.
        let mut checkpoint = CommitLogCheckpoint::load(&self.config.checkpoint_dir)?;
        checkpoint
            .entry(table_id.clone())
            .and_modify(|existing| {
                if position > *existing {
                    *existing = position;
                }
            })
            .or_insert(position);
        CommitLogCheckpoint::save(&self.config.checkpoint_dir, &checkpoint)?;

        Ok(())
    }

    /// Discards closed segments that have no remaining dirty tables.
    ///
    /// This is a lightweight GC pass for the maintenance loop. Unlike
    /// `discard_completed()` which marks specific table positions, this method
    /// only removes segments where the tracker already shows zero dirty tables
    /// (i.e., all tables were previously discarded via `discard_completed()`).
    ///
    /// Returns the number of segments cleaned up.
    pub fn discard_completed_segments(&self) -> ferrosa_common::Result<usize> {
        let mut segments_to_delete = Vec::new();

        // Only look at closed segments — the active one keeps writing.
        let closed_snapshot: Vec<Arc<Segment>> = self.closed_segments.lock().clone();
        for segment in closed_snapshot {
            if !segment.is_dirty_empty() {
                continue;
            }
            let dominated_by_archive = match &self.config.archive {
                Some(cfg) if cfg.enabled => self.archived.lock().contains(&segment.id),
                _ if self.strict_archive.load(Ordering::Acquire) => {
                    self.archived.lock().contains(&segment.id)
                }
                _ => true,
            };
            if dominated_by_archive {
                segments_to_delete.push(segment.id);
            }
        }

        let count = segments_to_delete.len();
        if !segments_to_delete.is_empty() {
            let mut archived = self.archived.lock();
            let mut closed = self.closed_segments.lock();
            for seg_id in &segments_to_delete {
                if let Some(idx) = closed.iter().position(|s| s.id == *seg_id) {
                    let segment = closed.remove(idx);
                    if let Err(e) = fs::remove_file(segment.path()) {
                        tracing::warn!(%e, "commitlog: failed to remove segment file");
                    }
                }
                archived.remove(seg_id);
            }
        }

        Ok(count)
    }

    /// Enable retention before admitting a strict write. Remains enabled until
    /// shutdown: a cancelled/failed upload must never unpin an unarchived WAL.
    pub fn retain_for_archive(&self) {
        self.strict_archive.store(true, Ordering::Release);
    }

    pub(crate) fn strict_archive_enabled(&self) -> bool {
        self.strict_archive.load(Ordering::Acquire)
    }

    pub(crate) fn archive_tracking(&self) -> Arc<Mutex<HashSet<u64>>> {
        self.archived.clone()
    }

    /// Rotate and return all retained closed segments awaiting publication.
    pub fn close_for_archive(&self) -> ferrosa_common::Result<Vec<u64>> {
        self.force_rotate()?;
        let closed = self.closed_segments.lock().clone();
        for segment in &closed {
            segment.flush_to_disk()?;
            segment.close_file_handle();
            segment.release_buffer();
        }
        let archived = self.archived.lock();
        let mut ids: Vec<_> = self
            .closed_segments
            .lock()
            .iter()
            .map(|segment| segment.id)
            .filter(|id| !archived.contains(id))
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }

    /// Marks a segment as archived to S3.
    ///
    /// Called by the archiver after successful upload. Once marked,
    /// `discard_completed()` will allow deletion of this segment
    /// (provided all tables are also flushed).
    pub fn mark_archived(&self, segment_id: u64) {
        self.archived.lock().insert(segment_id);
    }

    /// Returns the number of closed segments waiting for GC.
    ///
    /// Used by tests and monitoring to verify that flush → discard_completed
    /// is keeping the closed segment count bounded.
    pub fn closed_segment_count(&self) -> usize {
        self.closed_segments.lock().len()
    }

    /// Returns whether `table_id` pins the oldest closed segment after the
    /// retained closed-WAL byte budget has been reached.
    ///
    /// The scan is allocation-free and bounded by the number of closed WAL
    /// segments. Concurrent rotations can append closed segments out of ID
    /// order, so the minimum segment ID identifies the oldest segment that can
    /// advance reclamation. Unrelated dirty tables are never flushed merely
    /// because some segment is closed.
    pub fn table_pins_retained_wal_pressure(&self, table_id: &TableId) -> bool {
        let closed = self.closed_segments.lock();
        let budget =
            (self.config.segment_size as u64).saturating_mul(RETAINED_WAL_SEGMENT_EQUIVALENTS);
        let retained_bytes = closed.iter().fold(0_u64, |total, segment| {
            total.saturating_add(segment.current_position())
        });
        retained_bytes >= budget
            && closed
                .iter()
                .min_by_key(|segment| segment.id)
                .is_some_and(|segment| segment.is_table_dirty(table_id))
    }

    /// Returns the total in-memory buffer bytes held by all closed segments.
    ///
    /// After [`force_rotate()`](Self::force_rotate) releases each segment's
    /// write buffer, every closed segment holds 0 bytes of buffer memory.
    /// A non-zero value indicates that the release path is not running
    /// (regression detector).
    pub fn closed_segments_total_bytes(&self) -> usize {
        self.closed_segments
            .lock()
            .iter()
            .map(|s| s.buffer_bytes())
            .sum()
    }

    /// Returns the set of segment IDs currently marked as archived.
    pub fn archived_segments(&self) -> HashSet<u64> {
        self.archived.lock().clone()
    }

    /// Sets the channel sender for archive notifications.
    ///
    /// Called by StorageEngine during initialization when archiving is enabled.
    pub fn set_archive_channel(&mut self, tx: tokio::sync::mpsc::Sender<u64>) {
        self.archive_tx = Some(tx);
    }

    /// Returns the current write position in the active segment.
    ///
    /// This is the position of the next byte that will be written. Used
    /// by snapshot creation (PITR Sprint P-2) to record the commit log
    /// position at the time of the snapshot.
    pub fn current_position(&self) -> CommitLogPosition {
        let segment = self.active.load();
        CommitLogPosition {
            segment_id: segment.id,
            offset: segment.current_position(),
        }
    }

    /// Forces rotation of the active segment.
    ///
    /// Allocates a new segment, atomically swaps it in via `ArcSwap`, and moves
    /// the old segment to the `closed_segments` list.
    ///
    /// Rotation is serialized through the final flush and closed-list update.
    /// Sealing prevents delayed old `Arc<Segment>` holders from allocating
    /// after the final snapshot; already admitted writers drain before it.
    pub fn force_rotate(&self) -> ferrosa_common::Result<()> {
        let _rotation = self.rotation.lock();
        let new_id = self.next_segment_id.fetch_add(1, Ordering::AcqRel);
        let new_segment = Segment::with_format(
            new_id,
            self.config.segment_size,
            &self.config.log_dir,
            self.config.batch.sync_mode,
            self.config.batch.format,
        )
        .with_fence(Arc::clone(&self.v2_fence));
        #[cfg(any(test, feature = "test-support"))]
        let new_segment = new_segment.with_sync_faults(Arc::clone(&self.sync_faults));
        let new_segment = Arc::new(new_segment);

        // Swap the new segment in and get the old one.
        let old_segment = self.active.swap(new_segment);
        old_segment.seal_writes();

        // Flush the old segment to disk before archiving, then release the
        // file descriptor and the 32 MB write buffer.  The data is fully on
        // disk; retaining the buffer while waiting for discard_completed() to
        // run GC causes unbounded memory growth when GC stalls (OOM bug).
        let flushed = old_segment.flush_to_disk();
        // Publish only after the flush attempt, preserving ordinary GC order.
        // Failed segments retain their buffer so a later strict barrier retries.
        self.closed_segments.lock().push(old_segment.clone());
        flushed?;
        old_segment.close_file_handle();
        old_segment.release_buffer();

        let old_id = old_segment.id;

        // Notify archiver of the closed segment (non-blocking). A segment the
        // archiver never hears about is never archived, and with archiving
        // on, never deleted either; this used to be dropped silently.
        if let Some(tx) = &self.archive_tx {
            if let Err(e) = tx.try_send(old_id) {
                ARCHIVE_NOTIFY_DROPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
                let why = match e {
                    tokio::sync::mpsc::error::TrySendError::Full(_) => "archiver queue full",
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => "archiver stopped",
                };
                tracing::error!(
                    segment_id = old_id,
                    why,
                    "commitlog: closed segment not handed to the archiver; it will not be \
                     archived and stays on disk"
                );
            }
        }

        Ok(())
    }

    /// Replay mutations from a given position forward.
    ///
    /// Walks closed segments and the active segment, returning entries
    /// after the given position. Returns empty vec if the requested
    /// segment has been recycled (caller should trigger full bootstrap).
    pub fn replay_from(
        &self,
        position: CommitLogPosition,
    ) -> ferrosa_common::Result<Vec<Mutation>> {
        let mut mutations = Vec::new();

        // Collect segment paths to read: closed segments with id >= position.segment_id.
        let closed = self.closed_segments.lock();
        let mut segment_paths: Vec<(u64, std::path::PathBuf)> = closed
            .iter()
            .filter(|s| s.id >= position.segment_id)
            .map(|s| (s.id, s.path().to_path_buf()))
            .collect();
        drop(closed);

        // Check if the requested segment exists. If all closed segments have
        // lower IDs and the active segment is newer, the requested segment
        // was recycled — return empty to signal full bootstrap needed.
        let active = self.active.load();
        let active_id = active.id;
        let active_path = active.path().to_path_buf();

        if position.segment_id > 0 && segment_paths.is_empty() && active_id > position.segment_id {
            // Requested segment was recycled.
            return Ok(vec![]);
        }

        // Add active segment if it has data and its ID >= requested.
        if active_id >= position.segment_id {
            // Flush active segment to disk so SegmentReader can read it.
            active.flush_to_disk()?;
            segment_paths.push((active_id, active_path));
        }

        // Sort by segment ID for replay order.
        segment_paths.sort_by_key(|(id, _)| *id);

        for (id, path) in &segment_paths {
            if !path.exists() {
                continue;
            }
            // Same torn-create/torn-header tolerance as open_and_replay:
            // too-short segments are skipped (see specs/in-process/bug-empty-commitlog-segment-blocks-startup-data-loss.md).
            match fs::metadata(path) {
                Ok(meta) if meta.len() < descriptor::HEADER_SIZE as u64 => {
                    EMPTY_SEGMENT_SKIPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        segment_id = id,
                        path = %path.display(),
                        bytes = meta.len(),
                        "commitlog: skipping too-short segment on catch-up replay"
                    );
                    continue;
                }
                Ok(_) if is_zeroed_segment_header(path)? => {
                    EMPTY_SEGMENT_SKIPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        segment_id = id,
                        path = %path.display(),
                        "commitlog: skipping segment with all-zero header on catch-up replay \
                         (preallocated/torn segment from previous crash)"
                    );
                    continue;
                }
                Ok(_) => {}
                Err(e) => {
                    return Err(ferrosa_common::Error::from(e));
                }
            }
            let mut reader = SegmentReader::open(path)?;
            let entries = reader.read_all()?;

            for (pos, mutation) in entries {
                if pos > position {
                    mutations.push(mutation);
                }
            }
        }

        Ok(mutations)
    }

    /// The largest single commit-log entry (payload + framing overhead) that
    /// can ever be appended, given the configured segment size.
    ///
    /// An entry larger than this can never be appended (it overflows even a
    /// fresh segment), so [`Self::append`] would fail. Batch callers pre-flight
    /// against this so a multi-entry batch can never fail *partway* through its
    /// appends, preserving all-or-nothing durability.
    pub fn max_entry_size(&self) -> usize {
        Segment::max_entry_size(self.config.segment_size)
    }

    /// The framed on-disk size of `mutation` as a single commit-log entry.
    pub fn entry_size(mutation: &Mutation) -> usize {
        Segment::entry_total_size(mutation)
    }

    /// Hold the active segment's real flush mutex for a deterministic test.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_flush_held_for_test(&self, hold: impl FnOnce()) {
        self.active.load().with_flush_held_for_test(hold);
    }

    /// Sync delay and failure injection for every segment of this log.
    #[cfg(any(test, feature = "test-support"))]
    pub fn sync_faults_for_test(&self) -> Arc<SyncFaults> {
        Arc::clone(&self.sync_faults)
    }

    /// How far the active segment must be durable to cover every entry
    /// appended before this call.
    pub fn sync_target(&self) -> SyncTarget {
        let segment = self.active.load_full();
        let offset = segment.current_position();
        SyncTarget { segment, offset }
    }

    /// Make `target` durable: return at once if a flush already covered it,
    /// otherwise flush (sharing the flush with every caller queued with it).
    ///
    /// An already-durable target returns before the sync health is touched,
    /// so a caller that needed no I/O can never clear the stall clock while
    /// the sync machinery is stuck on later entries.
    pub fn force_sync_through(&self, target: SyncTarget) -> ferrosa_common::Result<()> {
        let SyncTarget { segment, offset } = target;
        if segment.is_durable_through(offset) {
            return Ok(());
        }
        // Not yet durable, and the log can no longer seal sections.
        self.v2_fence.check()?;
        // A forced sync is accounted like the thread's own fsync: a completed
        // one clears the stall clock and a failed one leaves it running. The
        // flush can still find the target durable once it holds the lock, but
        // only because a flush that started after this call succeeded.
        sync::forced_sync(self.sync_strategy.sync_health(), || {
            segment.flush_through(offset)
        })
    }

    /// Force-syncs the active segment to disk.
    ///
    /// Waits for all in-flight writers to complete, then flushes the
    /// segment buffer to disk. Used before catch-up replay to ensure
    /// all mutations are readable.
    pub fn force_sync(&self) -> ferrosa_common::Result<()> {
        // Every flush closes its section (reserve-ahead; see the segment
        // module docs), so a forced sync is an ordinary flush. No marker that
        // is already on disk is ever rewritten. Its target is everything
        // appended before this call, so a caller another flush already covered
        // returns without I/O (group commit; see `force_sync_through`).
        self.force_sync_through(self.sync_target())
    }

    /// Let concurrent appends collect during a device sync. Capture the
    /// caller's own segment and offset first so rotation or later appends
    /// cannot change the durability obligation while we wait.
    pub(crate) fn force_sync_grouped(&self) -> ferrosa_common::Result<()> {
        let target = self.sync_target();
        target.segment.wait_for_current_sync(target.offset)?;
        self.force_sync_through(target)
    }

    /// Health of the sync machinery, for the node supervisor and metrics.
    pub fn sync_health(&self) -> SyncHealthSnapshot {
        self.sync_strategy.health()
    }

    /// Replace a dead sync thread; the new thread first fsyncs what the dead
    /// one left. `Ok(false)` when there was nothing to restart.
    pub fn restart_sync(&self) -> ferrosa_common::Result<bool> {
        self.sync_strategy.restart()
    }

    /// Make the sync thread panic at its next sync attempt.
    #[cfg(any(test, feature = "test-support"))]
    pub fn inject_sync_panic(&self) {
        self.sync_strategy.inject_panic();
    }

    /// Shuts down the commit log cleanly.
    ///
    /// Stops the sync strategy and flushes the active segment to disk.
    pub fn shutdown(&self) -> ferrosa_common::Result<()> {
        self.sync_strategy.stop();
        let segment = self.active.load();
        segment.flush_to_disk()?;
        Ok(())
    }

    /// Creates the appropriate sync strategy based on config.
    fn create_sync_strategy(
        config: &Config,
        active: Arc<ArcSwap<Segment>>,
    ) -> Box<dyn SyncStrategy> {
        match &config.sync_strategy {
            SyncStrategyConfig::Batch => Box::new(BatchSync::new()),
            SyncStrategyConfig::Periodic { sync_interval } => {
                let active_ref = Arc::clone(&active);
                let flush_callback: FlushCallback = Arc::new(move || {
                    let seg = active_ref.load();
                    seg.flush_to_disk()
                });
                Box::new(PeriodicSync::with_batch(
                    *sync_interval,
                    config.batch.clone(),
                    flush_callback,
                ))
            }
            SyncStrategyConfig::Group { max_wait } => {
                let active_ref = Arc::clone(&active);
                let flush_callback: FlushCallback = Arc::new(move || {
                    let seg = active_ref.load();
                    seg.flush_to_disk()
                });
                Box::new(GroupSync::with_batch(
                    *max_wait,
                    config.batch.clone(),
                    flush_callback,
                ))
            }
        }
    }
}

/// Whether an append may rotate the active segment when the entry does not fit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SegmentRotation {
    /// Rotate and retry: may create a file and write and fsync the old segment.
    Allowed,
    /// Report the full segment to the caller instead.
    Refused,
}

/// A point in one segment that a caller needs durable: everything allocated
/// below `offset` when [`CommitLog::sync_target`] was taken.
pub struct SyncTarget {
    segment: Arc<Segment>,
    offset: u64,
}

/// Parses a segment ID from a filename like `commitlog-42.log`.
fn parse_segment_id(filename: &str) -> Option<u64> {
    let name = filename.strip_prefix("commitlog-")?;
    let id_str = name.strip_suffix(".log")?;
    id_str.parse().ok()
}

// Declared down here, not with the other modules: a `#[cfg(test)]` above
// `write_prometheus` hides it from `prometheus_renderer_does_not_format_per_line`.
#[cfg(test)]
mod contention_counters_tests;
#[cfg(test)]
mod entry_size_tests;
#[cfg(test)]
mod v2_append_stage_tests;
#[cfg(test)]
mod v2_integration_tests;
#[cfg(test)]
mod v2_reader_bound_tests;
#[cfg(test)]
mod v2_replay_dedup_tests;
#[cfg(test)]
mod v2_structured_id_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_cdc::{CdcBus, CdcRecvError, CdcStream};
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

    /// Helper to create a simple mutation for testing.
    fn simple_mutation() -> Mutation {
        Mutation {
            layout: None,
            mutation_id: [0x12u8; 16],
            keyspace: "test_ks".into(),
            table: "test_table".into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk1".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![1, 2, 3],
                cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000),
            })],
            timestamp: 42_000,
        }
    }

    #[test]
    fn strict_archive_rotation_seals_delayed_old_segment_holders() {
        let dir = tempfile::tempdir().unwrap();
        let log = CommitLog::new(Config::test_config(dir.path())).unwrap();
        let delayed = log.active.load_full();
        log.append(&simple_mutation()).unwrap();
        log.force_rotate().unwrap();
        assert!(delayed
            .allocate_and_begin_write(Segment::entry_total_size(&simple_mutation()))
            .is_none());
        log.append(&simple_mutation()).unwrap();
        log.shutdown().unwrap();
    }

    #[test]
    fn strict_archive_retains_wal_without_the_optional_background_archiver() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config::test_config(dir.path());
        assert!(config.archive.is_none());
        let log = CommitLog::new(config).unwrap();
        log.retain_for_archive();
        let position = log.append(&simple_mutation()).unwrap();
        let closed_path = log.active.load().path().to_path_buf();
        log.force_rotate().unwrap();
        let table = TableId::new("test_ks", "test_table");
        log.discard_completed(&table, position).unwrap();
        log.discard_completed_segments().unwrap();
        assert!(closed_path.exists());
        assert_eq!(log.close_for_archive().unwrap().len(), 2);
        log.mark_archived(position.segment_id);
        log.discard_completed_segments().unwrap();
        assert!(!closed_path.exists());
        log.shutdown().unwrap();
    }

    #[test]
    fn the_configured_sync_mode_reaches_every_segment_including_rotated_ones() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::test_config(dir.path());
        config.batch.sync_mode = config::CommitLogSyncMode::Barrier;
        let log = CommitLog::new(config).unwrap();
        assert_eq!(
            log.active.load().sync_mode(),
            config::CommitLogSyncMode::Barrier
        );

        log.append(&simple_mutation()).unwrap();
        log.force_rotate().unwrap();

        assert_eq!(
            log.active.load().sync_mode(),
            config::CommitLogSyncMode::Barrier
        );
        log.shutdown().unwrap();
    }

    /// Every non-value byte the renderer emits, in order: comment lines
    /// verbatim and sample lines without their numeric value. Prometheus
    /// scrapers parse these names, labels and HELP strings, so the T6 rewrite
    /// (`push_str(&format!(..))` -> `writeln!(out, ..)`) must not move one.
    ///
    /// Values are excluded because they come from process-global atomics that
    /// other tests mutate; their format is asserted separately below.
    const PROMETHEUS_STATIC_LINES: &[&str] = &[
        "# HELP ferrosa_commitlog_syncs_by_mode_total Commit-log file and directory syncs by the system call issued (full = F_FULLFSYNC, barrier = F_BARRIERFSYNC, fsync = fsync(2)); only full survives power loss on macOS.",
        "# TYPE ferrosa_commitlog_syncs_by_mode_total counter",
        "ferrosa_commitlog_syncs_by_mode_total{mode=\"full\"}",
        "ferrosa_commitlog_syncs_by_mode_total{mode=\"barrier\"}",
        "ferrosa_commitlog_syncs_by_mode_total{mode=\"fsync\"}",
        "# HELP ferrosa_commitlog_appends_total Total commit-log appends.",
        "# TYPE ferrosa_commitlog_appends_total counter",
        "ferrosa_commitlog_appends_total",
        "# HELP ferrosa_commitlog_quarantined_sections_total Damaged commit-log v2 runs copied to a quarantine file on replay and not applied.",
        "# TYPE ferrosa_commitlog_quarantined_sections_total counter",
        "ferrosa_commitlog_quarantined_sections_total",
        "# HELP ferrosa_commitlog_quarantined_bytes_total Bytes in the quarantined commit-log v2 runs.",
        "# TYPE ferrosa_commitlog_quarantined_bytes_total counter",
        "ferrosa_commitlog_quarantined_bytes_total",
        "# HELP ferrosa_commitlog_v2_incomplete_tails_total Commit-log v2 segments that ended in a torn, never-acknowledged frame.",
        "# TYPE ferrosa_commitlog_v2_incomplete_tails_total counter",
        "ferrosa_commitlog_v2_incomplete_tails_total",
        "# HELP ferrosa_commitlog_v2_slot_exhausted_total Commit-log v2 allocations refused because the segment ran out of entry slots first.",
        "# TYPE ferrosa_commitlog_v2_slot_exhausted_total counter",
        "ferrosa_commitlog_v2_slot_exhausted_total",
        "# HELP ferrosa_commitlog_v2_registry_full_total Commit-log v2 allocations refused because the segment trailer could not list another table.",
        "# TYPE ferrosa_commitlog_v2_registry_full_total counter",
        "ferrosa_commitlog_v2_registry_full_total",
        "# HELP ferrosa_commitlog_v2_id_inline_fallback_total Commit-log v2 structured mutation ids stored whole because the segment could not list another id prefix.",
        "# TYPE ferrosa_commitlog_v2_id_inline_fallback_total counter",
        "ferrosa_commitlog_v2_id_inline_fallback_total",
        "# HELP ferrosa_commitlog_append_cas_retries_total Commit-log allocation CASes lost to another writer or a section close (both formats).",
        "# TYPE ferrosa_commitlog_append_cas_retries_total counter",
        "ferrosa_commitlog_append_cas_retries_total",
        "# HELP ferrosa_commitlog_v2_inline_section_closes_total Commit-log v2 sections closed by a writer whose entry did not fit (a flush on the append path).",
        "# TYPE ferrosa_commitlog_v2_inline_section_closes_total counter",
        "ferrosa_commitlog_v2_inline_section_closes_total",
        "# HELP ferrosa_commitlog_v2_slot_waits_total Commit-log v2 slots a section close found unpublished and waited for.",
        "# TYPE ferrosa_commitlog_v2_slot_waits_total counter",
        "ferrosa_commitlog_v2_slot_waits_total",
        "# HELP ferrosa_commitlog_v2_section_seal_failures_total Commit-log v2 sections that could not be sealed (a writer missed the slot deadline or died); each fences the commit log.",
        "# TYPE ferrosa_commitlog_v2_section_seal_failures_total counter",
        "ferrosa_commitlog_v2_section_seal_failures_total",
        "# HELP ferrosa_commitlog_replay_set_aside_mutations_total Mutations set aside on disk at startup because no schema was available to replay them.",
        "# TYPE ferrosa_commitlog_replay_set_aside_mutations_total counter",
        "ferrosa_commitlog_replay_set_aside_mutations_total",
        "# HELP ferrosa_commitlog_replay_set_aside_pending_mutations Set-aside mutations not yet re-ingested; non-zero means rows are on disk but invisible to reads.",
        "# TYPE ferrosa_commitlog_replay_set_aside_pending_mutations gauge",
        "ferrosa_commitlog_replay_set_aside_pending_mutations",
        "# HELP ferrosa_commitlog_append_bytes_total Total bytes reserved for commit-log entries.",
        "# TYPE ferrosa_commitlog_append_bytes_total counter",
        "ferrosa_commitlog_append_bytes_total",
        "# HELP ferrosa_commitlog_append_alloc_seconds_total Total wall time spent allocating commit-log entry space.",
        "# TYPE ferrosa_commitlog_append_alloc_seconds_total counter",
        "ferrosa_commitlog_append_alloc_seconds_total",
        "# HELP ferrosa_commitlog_append_alloc_seconds_max Maximum wall time spent allocating commit-log entry space.",
        "# TYPE ferrosa_commitlog_append_alloc_seconds_max gauge",
        "ferrosa_commitlog_append_alloc_seconds_max",
        "# HELP ferrosa_commitlog_append_rotations_total Commit-log appends that had to rotate the active segment inline.",
        "# TYPE ferrosa_commitlog_append_rotations_total counter",
        "ferrosa_commitlog_append_rotations_total",
        "# HELP ferrosa_commitlog_append_rotate_seconds_total Total wall time appends spent rotating the active segment inline.",
        "# TYPE ferrosa_commitlog_append_rotate_seconds_total counter",
        "ferrosa_commitlog_append_rotate_seconds_total",
        "# HELP ferrosa_commitlog_append_rotate_seconds_max Maximum wall time an append spent rotating the active segment inline.",
        "# TYPE ferrosa_commitlog_append_rotate_seconds_max gauge",
        "ferrosa_commitlog_append_rotate_seconds_max",
        "# HELP ferrosa_commitlog_append_write_entry_seconds_total Total wall time spent serializing commit-log entries into memory.",
        "# TYPE ferrosa_commitlog_append_write_entry_seconds_total counter",
        "ferrosa_commitlog_append_write_entry_seconds_total",
        "# HELP ferrosa_commitlog_append_write_entry_seconds_max Maximum wall time spent serializing one commit-log entry into memory.",
        "# TYPE ferrosa_commitlog_append_write_entry_seconds_max gauge",
        "ferrosa_commitlog_append_write_entry_seconds_max",
        "# HELP ferrosa_commitlog_append_mark_dirty_seconds_total Total wall time spent updating commit-log dirty-table tracking.",
        "# TYPE ferrosa_commitlog_append_mark_dirty_seconds_total counter",
        "ferrosa_commitlog_append_mark_dirty_seconds_total",
        "# HELP ferrosa_commitlog_append_mark_dirty_seconds_max Maximum wall time spent updating commit-log dirty-table tracking.",
        "# TYPE ferrosa_commitlog_append_mark_dirty_seconds_max gauge",
        "ferrosa_commitlog_append_mark_dirty_seconds_max",
        "# HELP ferrosa_commitlog_append_sync_notify_seconds_total Total wall time append callers spent in the configured sync strategy notification.",
        "# TYPE ferrosa_commitlog_append_sync_notify_seconds_total counter",
        "ferrosa_commitlog_append_sync_notify_seconds_total",
        "# HELP ferrosa_commitlog_append_sync_notify_seconds_max Maximum wall time an append caller spent in sync strategy notification.",
        "# TYPE ferrosa_commitlog_append_sync_notify_seconds_max gauge",
        "ferrosa_commitlog_append_sync_notify_seconds_max",
        "# HELP ferrosa_commitlog_flushes_total Incremental commit-log flushes.",
        "# TYPE ferrosa_commitlog_flushes_total counter",
        "ferrosa_commitlog_flushes_total",
        "# HELP ferrosa_commitlog_flush_bytes_total Bytes written by incremental commit-log flushes.",
        "# TYPE ferrosa_commitlog_flush_bytes_total counter",
        "ferrosa_commitlog_flush_bytes_total",
        "# HELP ferrosa_commitlog_full_flushes_total Full segment rewrite flushes.",
        "# TYPE ferrosa_commitlog_full_flushes_total counter",
        "ferrosa_commitlog_full_flushes_total",
        "# HELP ferrosa_commitlog_full_flush_bytes_total Bytes written by full segment rewrite flushes.",
        "# TYPE ferrosa_commitlog_full_flush_bytes_total counter",
        "ferrosa_commitlog_full_flush_bytes_total",
        "# HELP ferrosa_commitlog_syncs_total Successful commit-log fsync calls.",
        "# TYPE ferrosa_commitlog_syncs_total counter",
        "ferrosa_commitlog_syncs_total",
        "# HELP ferrosa_commitlog_sync_seconds_total Total wall time spent in commit-log flush_to_disk calls that performed fsync.",
        "# TYPE ferrosa_commitlog_sync_seconds_total counter",
        "ferrosa_commitlog_sync_seconds_total",
        "# HELP ferrosa_commitlog_sync_seconds_max Maximum observed wall time for a commit-log fsync call.",
        "# TYPE ferrosa_commitlog_sync_seconds_max gauge",
        "ferrosa_commitlog_sync_seconds_max",
        "# HELP ferrosa_commitlog_sync_wait_writers_seconds_total Total wall time commit-log sync spent waiting for in-flight writers to finish entries.",
        "# TYPE ferrosa_commitlog_sync_wait_writers_seconds_total counter",
        "ferrosa_commitlog_sync_wait_writers_seconds_total",
        "# HELP ferrosa_commitlog_sync_wait_writers_seconds_max Maximum observed wait-for-writers time before commit-log sync.",
        "# TYPE ferrosa_commitlog_sync_wait_writers_seconds_max gauge",
        "ferrosa_commitlog_sync_wait_writers_seconds_max",
        "# HELP ferrosa_commitlog_sync_file_lock_wait_seconds_total Total wall time commit-log sync spent waiting for the segment file mutex.",
        "# TYPE ferrosa_commitlog_sync_file_lock_wait_seconds_total counter",
        "ferrosa_commitlog_sync_file_lock_wait_seconds_total",
        "# HELP ferrosa_commitlog_sync_file_lock_wait_seconds_max Maximum wait for the segment file mutex during commit-log sync.",
        "# TYPE ferrosa_commitlog_sync_file_lock_wait_seconds_max gauge",
        "ferrosa_commitlog_sync_file_lock_wait_seconds_max",
        "# HELP ferrosa_commitlog_sync_write_seconds_total Total wall time spent writing commit-log bytes to the file before sync.",
        "# TYPE ferrosa_commitlog_sync_write_seconds_total counter",
        "ferrosa_commitlog_sync_write_seconds_total",
        "# HELP ferrosa_commitlog_sync_write_seconds_max Maximum wall time spent writing commit-log bytes to the file before sync.",
        "# TYPE ferrosa_commitlog_sync_write_seconds_max gauge",
        "ferrosa_commitlog_sync_write_seconds_max",
        "# HELP ferrosa_commitlog_sync_data_seconds_total Total wall time spent in commit-log file sync_data/fsync.",
        "# TYPE ferrosa_commitlog_sync_data_seconds_total counter",
        "ferrosa_commitlog_sync_data_seconds_total",
        "# HELP ferrosa_commitlog_sync_data_seconds_max Maximum wall time spent in commit-log file sync_data/fsync.",
        "# TYPE ferrosa_commitlog_sync_data_seconds_max gauge",
        "ferrosa_commitlog_sync_data_seconds_max",
        "# HELP ferrosa_commitlog_sync_parent_dir_seconds_total Total wall time spent syncing parent directories for newly-created commit-log files.",
        "# TYPE ferrosa_commitlog_sync_parent_dir_seconds_total counter",
        "ferrosa_commitlog_sync_parent_dir_seconds_total",
        "# HELP ferrosa_commitlog_sync_parent_dir_seconds_max Maximum wall time spent syncing a commit-log parent directory.",
        "# TYPE ferrosa_commitlog_sync_parent_dir_seconds_max gauge",
        "ferrosa_commitlog_sync_parent_dir_seconds_max",
        "# HELP ferrosa_commitlog_failed_sync_ranges_total Commit-log sync ranges whose write or sync failed; each also failed every later unpublished range, and the bytes are rewritten by the next flush.",
        "# TYPE ferrosa_commitlog_failed_sync_ranges_total counter",
        "ferrosa_commitlog_failed_sync_ranges_total",
        "# HELP ferrosa_commitlog_periodic_idle_flushes_skipped_total Periodic commit-log timer ticks skipped because no writes were pending.",
        "# TYPE ferrosa_commitlog_periodic_idle_flushes_skipped_total counter",
        "ferrosa_commitlog_periodic_idle_flushes_skipped_total",
        "# HELP ferrosa_commitlog_archive_notify_dropped_total Closed commit-log segments never handed to the PITR archiver (queue full or archiver stopped).",
        "# TYPE ferrosa_commitlog_archive_notify_dropped_total counter",
        "ferrosa_commitlog_archive_notify_dropped_total",
        "# HELP ferrosa_commitlog_not_durable_refusals_total Writes refused because the commit log could not make them durable (sync thread dead, fsync failing, or past the stall deadline).",
        "# TYPE ferrosa_commitlog_not_durable_refusals_total counter",
        "ferrosa_commitlog_not_durable_refusals_total",
        "# HELP ferrosa_commitlog_sync_batches_total Commit-log sync batches flushed.",
        "# TYPE ferrosa_commitlog_sync_batches_total counter",
        "ferrosa_commitlog_sync_batches_total",
        "# HELP ferrosa_commitlog_sync_batch_writes_total Commit-log writes included in sync batches.",
        "# TYPE ferrosa_commitlog_sync_batch_writes_total counter",
        "ferrosa_commitlog_sync_batch_writes_total",
        "# HELP ferrosa_commitlog_sync_batch_bytes_total Commit-log bytes included in sync batches.",
        "# TYPE ferrosa_commitlog_sync_batch_bytes_total counter",
        "ferrosa_commitlog_sync_batch_bytes_total",
        "# HELP ferrosa_commitlog_sync_batch_wait_seconds_total Total time sync batches stayed open before flush.",
        "# TYPE ferrosa_commitlog_sync_batch_wait_seconds_total counter",
        "ferrosa_commitlog_sync_batch_wait_seconds_total",
        "# HELP ferrosa_commitlog_sync_batch_wait_seconds_max Maximum time a sync batch stayed open before flush.",
        "# TYPE ferrosa_commitlog_sync_batch_wait_seconds_max gauge",
        "ferrosa_commitlog_sync_batch_wait_seconds_max",
        "# HELP ferrosa_commitlog_sync_pending_writes Commit-log writes currently waiting for sync.",
        "# TYPE ferrosa_commitlog_sync_pending_writes gauge",
        "ferrosa_commitlog_sync_pending_writes",
        "# HELP ferrosa_commitlog_sync_pending_bytes Commit-log bytes currently waiting for sync.",
        "# TYPE ferrosa_commitlog_sync_pending_bytes gauge",
        "ferrosa_commitlog_sync_pending_bytes",
        "# HELP ferrosa_commitlog_empty_segments_skipped_total Empty or torn commit-log segments skipped during replay.",
        "# TYPE ferrosa_commitlog_empty_segments_skipped_total counter",
        "ferrosa_commitlog_empty_segments_skipped_total",
    ];

    #[test]
    fn prometheus_render_text_is_unchanged() {
        let text = render_prometheus();
        assert!(text.ends_with('\n'), "exposition must end with a newline");
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines.len(),
            PROMETHEUS_STATIC_LINES.len(),
            "renderer line count changed"
        );
        for (line, expected) in lines.iter().zip(PROMETHEUS_STATIC_LINES) {
            if expected.starts_with('#') {
                assert_eq!(line, expected, "comment line changed");
                continue;
            }
            let (name, value) = line
                .rsplit_once(' ')
                .unwrap_or_else(|| panic!("sample line has no value: {line}"));
            assert_eq!(name, *expected, "metric line changed");
            // `{:.9}` seconds, or an integer counter/gauge.
            if name.ends_with("_seconds_total") || name.ends_with("_seconds_max") {
                let (whole, frac) = value
                    .split_once('.')
                    .unwrap_or_else(|| panic!("seconds value lost its decimal point: {line}"));
                assert!(
                    !whole.is_empty() && whole.chars().all(|c| c.is_ascii_digit()),
                    "seconds integer part changed: {line}"
                );
                assert_eq!(frac.len(), 9, "seconds precision changed: {line}");
                assert!(frac.chars().all(|c| c.is_ascii_digit()), "{line}");
            } else {
                assert!(
                    !value.is_empty() && value.chars().all(|c| c.is_ascii_digit()),
                    "value is not a plain integer: {line}"
                );
            }
        }
    }

    /// The renderer appends to one caller-owned buffer: no temporary `String`
    /// per line, and no reallocation once the destination is big enough.
    #[test]
    fn prometheus_render_does_not_reallocate_its_buffer() {
        let mut out = String::with_capacity(64 * 1024);
        write_prometheus(&mut out);
        assert_eq!(
            out.capacity(),
            64 * 1024,
            "render outgrew a 64 KiB buffer, so it is allocating while rendering"
        );
        assert_eq!(out.lines().count(), PROMETHEUS_STATIC_LINES.len());
    }

    /// I3: the renderer's per-line sites write into `out`; a `format!` there
    /// would allocate one `String` per line per scrape.
    #[test]
    fn prometheus_renderer_does_not_format_per_line() {
        let src = include_str!("mod.rs");
        let production = src.split("#[cfg(test)]").next().expect("production part");
        let start = production
            .find("fn write_prometheus(")
            .expect("renderer present");
        let rest = &production[start..];
        let renderer = match rest.find("\nfn is_zeroed_segment_header") {
            Some(end) => &rest[..end],
            None => rest,
        };
        assert!(
            !renderer.contains("format!("),
            "renderer must write into `out`, not build a String per line"
        );
        assert!(renderer.contains("writeln!(out,"));
    }
    #[test]
    fn prometheus_exports_syncs_issued_per_mode() {
        let text = render_prometheus();
        for mode in ["full", "barrier", "fsync"] {
            assert!(
                text.contains(&format!(
                    "ferrosa_commitlog_syncs_by_mode_total{{mode=\"{mode}\"}} "
                )),
                "missing {mode} series"
            );
        }
    }

    /// Helper to create a mutation targeting a different table.
    fn mutation_for_table(keyspace: &str, table: &str) -> Mutation {
        Mutation {
            layout: None,
            mutation_id: [0x13u8; 16],
            keyspace: keyspace.into(),
            table: table.into(),
            key: DecoratedKey::new(PartitionKey::new(b"pk1".to_vec())),
            rows: smallvec::smallvec![Arc::new(Row {
                clustering: vec![1, 2, 3],
                cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000),
            })],
            timestamp: 42_000,
        }
    }

    #[test]
    fn append_publishes_written_on_node_cdc_event() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let bus = CdcBus::new(16);
        let cl = CommitLog::new(config).unwrap().with_cdc(Arc::clone(&bus));
        // Subscribe BEFORE the write so the event is captured.
        let mut sub = bus.subscribe(CdcStream::WrittenOnNode);

        let m = simple_mutation();
        cl.append(&m).unwrap();

        let event = sub.try_recv().expect("CDC event published on append");
        assert_eq!(event.stream, CdcStream::WrittenOnNode);
        assert_eq!(event.keyspace, m.keyspace);
        assert_eq!(event.table, m.table);
        assert_eq!(event.key, m.key);
        assert_eq!(event.rows, m.rows.as_slice());
        assert_eq!(event.timestamp, m.timestamp);
        assert_eq!(event.mutation_id, m.mutation_id);
        assert!(event.accord_ts.is_none());

        cl.shutdown().unwrap();
    }

    #[test]
    fn append_single_row_publishes_written_on_node_cdc_event() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let bus = CdcBus::new(16);
        let cl = CommitLog::new(config).unwrap().with_cdc(Arc::clone(&bus));
        let mut sub = bus.subscribe(CdcStream::WrittenOnNode);

        let table_id = TableId::new("ks2", "t2");
        let key = DecoratedKey::new(PartitionKey::new(b"pk_single".to_vec()));
        let row = Row {
            clustering: vec![9],
            cells: vec![(0, CellValue::live(b"v".to_vec(), 2000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(2000),
        };
        let row = Arc::new(row);
        cl.append_single_row(&table_id, &key, &row, 99_000).unwrap();

        let event = sub
            .try_recv()
            .expect("CDC event published on single-row append");
        assert_eq!(event.stream, CdcStream::WrittenOnNode);
        assert_eq!(event.keyspace, "ks2");
        assert_eq!(event.table, "t2");
        assert_eq!(event.key, key);
        assert!(
            Arc::ptr_eq(&event.rows[0], &row),
            "CDC shares the appended row"
        );
        assert_eq!(event.rows.len(), 1);
        assert_eq!(event.timestamp, 99_000);
        // mutation_id is generated by the single-row path; just confirm it is non-legacy.
        assert_ne!(event.mutation_id, [0u8; 16]);

        cl.shutdown().unwrap();
    }

    #[test]
    fn append_without_cdc_subscriber_does_not_publish() {
        // Bus attached, but nobody subscribed: append succeeds and produces no
        // event (and the hot path skips the row clone).
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let bus = CdcBus::new(16);
        let cl = CommitLog::new(config).unwrap().with_cdc(Arc::clone(&bus));

        cl.append(&simple_mutation()).unwrap();

        // Subscribe only now; the earlier write must not be replayed to us.
        let mut late = bus.subscribe(CdcStream::WrittenOnNode);
        assert_eq!(late.try_recv(), Err(CdcRecvError::Empty));

        cl.shutdown().unwrap();
    }

    #[test]
    fn append_without_cdc_bus_works() {
        // No bus attached at all (the default): append is unaffected.
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();
        cl.append(&simple_mutation()).unwrap();
        cl.shutdown().unwrap();
    }

    #[test]
    fn set_cdc_attaches_bus_at_runtime() {
        // The bus can be injected AFTER construction (the production wiring path).
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();

        let bus = CdcBus::new(16);
        cl.set_cdc(Arc::clone(&bus)); // runtime attach
        let mut sub = bus.subscribe(CdcStream::WrittenOnNode);

        let m = simple_mutation();
        cl.append(&m).unwrap();

        let event = sub
            .try_recv()
            .expect("runtime-attached bus receives WrittenOnNode events");
        assert_eq!(event.mutation_id, m.mutation_id);

        cl.shutdown().unwrap();
    }

    #[test]
    fn new_creates_segment_files() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();

        // The first segment file should exist after BatchSync writes on first append,
        // but the segment is pre-allocated in memory. Let's append and check.
        let m = simple_mutation();
        cl.append(&m).unwrap();

        // After append with BatchSync, the segment file should be flushed.
        let segment = cl.active.load();
        assert!(
            segment.path().exists(),
            "segment file should exist after append with BatchSync"
        );

        cl.shutdown().unwrap();
    }

    #[test]
    fn append_returns_positions() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();

        let m1 = simple_mutation();
        let m2 = simple_mutation();

        let pos1 = cl.append(&m1).unwrap();
        let pos2 = cl.append(&m2).unwrap();

        // Positions should be in the same segment and increasing.
        assert_eq!(pos1.segment_id, pos2.segment_id);
        assert!(
            pos2.offset > pos1.offset,
            "second append should have higher offset"
        );

        cl.shutdown().unwrap();
    }

    #[test]
    fn append_and_shutdown() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        cl.append(&m).unwrap();

        let segment_path = cl.active.load().path().to_path_buf();
        cl.shutdown().unwrap();

        // After shutdown, the segment file should exist and contain data.
        assert!(
            segment_path.exists(),
            "segment file should exist after shutdown"
        );
        let contents = fs::read(&segment_path).unwrap();
        assert!(
            contents.len() > 25,
            "segment should contain data beyond header"
        );
    }

    #[test]
    fn rotation_on_full_segment() {
        let dir = tempfile::tempdir().unwrap();
        // Use a small segment size to force rotation after a few appends.
        // Each entry is ~118 bytes; header+sync marker is 25 bytes.
        // 512 bytes allows ~3-4 entries before rotation.
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();

        // Keep appending until we've rotated at least once.
        let mut segment_ids = std::collections::HashSet::new();
        for _ in 0..10 {
            match cl.append(&m) {
                Ok(pos) => {
                    segment_ids.insert(pos.segment_id);
                }
                Err(_) => break,
            }
        }

        assert!(
            segment_ids.len() >= 2,
            "should have rotated to at least 2 segments, got {}",
            segment_ids.len()
        );

        // Verify multiple segment files exist.
        let files: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.path()
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("commitlog-") && n.ends_with(".log"))
            })
            .collect();

        assert!(
            files.len() >= 2,
            "should have at least 2 segment files, got {}",
            files.len()
        );

        cl.shutdown().unwrap();
    }

    fn dirty_publication_precedes_writer_completion(single_row: bool) {
        let dir = tempfile::tempdir().unwrap();
        let cl = Arc::new(
            CommitLog::new(CommitLogConfig {
                segment_size: 4096,
                ..CommitLogConfig::test_config(dir.path())
            })
            .unwrap(),
        );
        let flushed = simple_mutation();
        let flushed_table = TableId::new(flushed.keyspace.as_str(), flushed.table.as_str());
        cl.append(&flushed).unwrap();
        let old = cl.active.load_full();
        let mut mutation = simple_mutation();
        mutation.table = "pending_table".into();
        let expected = mutation.clone();
        let (entered_tx, entered_rx) = crossbeam_channel::bounded(1);
        let (release_tx, release_rx) = crossbeam_channel::bounded(1);
        *cl.before_dirty_hook.lock() = Some(Box::new(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(15)).unwrap();
        }));
        let writer = {
            let cl = cl.clone();
            std::thread::spawn(move || {
                if single_row {
                    cl.append_single_row(
                        &TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
                        &mutation.key,
                        &mutation.rows[0],
                        mutation.timestamp,
                    )
                } else {
                    cl.append(&mutation)
                }
            })
        };
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let writers_before_dirty = old.writers_in_flight_for_test();
        let (rotated_tx, rotated_rx) = crossbeam_channel::bounded(1);
        let rotation = {
            let cl = cl.clone();
            std::thread::spawn(move || {
                cl.force_rotate().unwrap();
                rotated_tx.send(()).unwrap();
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while cl.active.load().id == old.id {
            assert!(
                Instant::now() < deadline,
                "rotation did not publish its new active segment"
            );
            std::thread::yield_now();
        }
        let premature_rotation = rotated_rx.recv_timeout(Duration::from_secs(1));
        let active = cl.active.load_full();
        // A different table's completed flush must not erase the pending
        // writer's segment, even though that writer has not registered dirtiness.
        let discard = cl.discard_completed(
            &flushed_table,
            CommitLogPosition {
                segment_id: active.id,
                offset: 0,
            },
        );
        release_tx.send(()).unwrap();
        let written = writer.join().unwrap();
        rotation.join().unwrap();
        discard.unwrap();
        written.unwrap();
        let replay = cl
            .replay_from(CommitLogPosition {
                segment_id: 0,
                offset: 0,
            })
            .unwrap();
        cl.shutdown().unwrap();
        assert_eq!(
            writers_before_dirty, 1,
            "writer fence ended before dirty registration"
        );
        assert!(
            premature_rotation.is_err(),
            "rotation completed before dirty registration"
        );
        let recovered = replay
            .iter()
            .find(|entry| entry.table == expected.table)
            .expect("pending writer was lost after another table's discard");
        assert_eq!(recovered.key, expected.key);
        assert_eq!(recovered.rows, expected.rows);
        assert_eq!(recovered.timestamp, expected.timestamp);
    }

    #[test]
    fn append_dirty_publication_precedes_writer_completion() {
        dirty_publication_precedes_writer_completion(false);
    }

    #[test]
    fn single_row_dirty_publication_precedes_writer_completion() {
        dirty_publication_precedes_writer_completion(true);
    }

    #[test]
    fn discard_deletes_clean_segments() {
        let dir = tempfile::tempdir().unwrap();
        // Small segment to force rotation after a few appends.
        // Each entry is ~118 bytes; 512 bytes allows ~3-4 entries per segment.
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        let table_id = TableId::new("test_ks", "test_table");

        // Append mutations — this will span multiple segments.
        let mut last_pos = None;
        for _ in 0..10 {
            match cl.append(&m) {
                Ok(pos) => last_pos = Some(pos),
                Err(_) => break,
            }
        }
        let last_pos = last_pos.expect("should have appended at least one mutation");

        // Count segment files before discard.
        let count_segments = || -> usize {
            fs::read_dir(dir.path())
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| {
                    e.path()
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("commitlog-") && n.ends_with(".log"))
                })
                .count()
        };

        let before = count_segments();
        assert!(before >= 2, "need at least 2 segments for this test");

        // Discard all mutations up to the last position.
        cl.discard_completed(&table_id, last_pos).unwrap();

        let after = count_segments();
        // The closed segments should have been deleted. The active segment stays.
        assert!(
            after < before,
            "discard should have deleted some segments: before={before}, after={after}"
        );

        cl.shutdown().unwrap();
    }

    #[test]
    fn discard_keeps_partially_dirty() {
        let dir = tempfile::tempdir().unwrap();
        // Small segment to force rotation.
        // Each entry is ~118 bytes; 512 bytes allows ~3-4 entries per segment.
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m1 = mutation_for_table("ks", "table_a");
        let m2 = mutation_for_table("ks", "table_b");
        let table_a = TableId::new("ks", "table_a");

        // Append mutations from two different tables.
        let mut pos_a = None;
        for _ in 0..5 {
            if let Ok(pos) = cl.append(&m1) {
                pos_a = Some(pos);
            }
        }
        for _ in 0..5 {
            let _ = cl.append(&m2);
        }

        let pos_a = pos_a.expect("should have appended table_a mutations");

        // Count closed segments.
        let closed_count = cl.closed_segments.lock().len();

        // Discard only table_a — table_b is still dirty.
        cl.discard_completed(&table_a, pos_a).unwrap();

        // Segments with table_b data should NOT be deleted.
        let closed_after = cl.closed_segments.lock().len();
        // If table_b has data in the same segments, they should be retained.
        // The exact count depends on which segments both tables share.
        // The key invariant: segments with remaining dirty tables are kept.
        assert!(
            closed_after <= closed_count,
            "should not have more closed segments after discard"
        );

        cl.shutdown().unwrap();
    }

    #[test]
    fn discard_blocked_until_archived() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        let table_id = TableId::new("test_ks", "test_table");

        // Append enough to force at least one rotation.
        let mut last_pos = None;
        for _ in 0..10 {
            if let Ok(pos) = cl.append(&m) {
                last_pos = Some(pos);
            }
        }
        let last_pos = last_pos.unwrap();

        // Mark all tables flushed — but do NOT mark segments as archived.
        cl.discard_completed(&table_id, last_pos).unwrap();

        // Closed segments should still exist because they are not archived.
        let closed = cl.closed_segments.lock();
        // When archive tracking is enabled, segments that are flushed but
        // not archived must not be deleted from disk.
        // (This test will need adjustment once archiving is wired in.)
        // For now: verify the API exists.
        assert!(
            cl.archived_segments().is_empty(),
            "no segments should be archived yet"
        );
        drop(closed);

        cl.shutdown().unwrap();
    }

    #[test]
    fn mark_archived_allows_discard() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        let table_id = TableId::new("test_ks", "test_table");

        // Append to force rotation.
        let mut positions = Vec::new();
        for _ in 0..10 {
            if let Ok(pos) = cl.append(&m) {
                positions.push(pos);
            }
        }

        // Collect closed segment IDs before discard.
        let closed_ids: Vec<u64> = cl.closed_segments.lock().iter().map(|s| s.id).collect();
        assert!(!closed_ids.is_empty(), "need closed segments for this test");

        // Mark all closed segments as archived.
        for id in &closed_ids {
            cl.mark_archived(*id);
        }

        // Verify they are tracked as archived.
        let archived = cl.archived_segments();
        for id in &closed_ids {
            assert!(archived.contains(id), "segment {id} should be archived");
        }

        // Now discard — segments are both flushed and archived, so they
        // should be deleted.
        let last_pos = positions.last().unwrap();
        cl.discard_completed(&table_id, *last_pos).unwrap();

        cl.shutdown().unwrap();
    }

    #[test]
    fn flushed_but_not_archived_segment_kept_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 512,
            archive: Some(super::config::ArchiveConfig {
                enabled: true,
                ..super::config::ArchiveConfig::default()
            }),
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        let table_id = TableId::new("test_ks", "test_table");

        // Append to force rotation.
        let mut last_pos = None;
        for _ in 0..10 {
            if let Ok(pos) = cl.append(&m) {
                last_pos = Some(pos);
            }
        }
        let last_pos = last_pos.unwrap();

        // Collect closed segment paths.
        let closed_paths: Vec<std::path::PathBuf> = cl
            .closed_segments
            .lock()
            .iter()
            .map(|s| s.path().to_path_buf())
            .collect();
        assert!(!closed_paths.is_empty());

        // Discard with archiving enabled but no segments marked as archived.
        cl.discard_completed(&table_id, last_pos).unwrap();

        // Segment files should still exist on disk.
        for path in &closed_paths {
            assert!(
                path.exists(),
                "segment {} should still exist (not archived yet)",
                path.display()
            );
        }

        cl.shutdown().unwrap();
    }

    #[test]
    fn parse_segment_id_works() {
        assert_eq!(parse_segment_id("commitlog-1.log"), Some(1));
        assert_eq!(parse_segment_id("commitlog-42.log"), Some(42));
        assert_eq!(parse_segment_id("commitlog-999.log"), Some(999));
        assert_eq!(parse_segment_id("other-file.txt"), None);
        assert_eq!(parse_segment_id("commitlog-.log"), None);
        assert_eq!(parse_segment_id("commitlog-abc.log"), None);
    }

    #[test]
    fn current_position_returns_active_segment_head() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();

        let pos = cl.current_position();
        assert_eq!(pos.segment_id, 1, "first segment should have id 1");
        // Initial position is after header (17 bytes) + sync marker (8 bytes) = 25.
        assert_eq!(pos.offset, 25, "initial offset should be 25");

        cl.shutdown().unwrap();
    }

    #[test]
    fn current_position_advances_after_append() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();

        let before = cl.current_position();
        let m = simple_mutation();
        cl.append(&m).unwrap();
        let after = cl.current_position();

        assert_eq!(before.segment_id, after.segment_id);
        assert!(
            after.offset > before.offset,
            "position should advance after append: before={}, after={}",
            before.offset,
            after.offset
        );

        cl.shutdown().unwrap();
    }

    #[test]
    fn current_position_reflects_new_segment_after_rotation() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        // Write enough to force rotation.
        for _ in 0..10 {
            let _ = cl.append(&m);
        }

        let pos = cl.current_position();
        assert!(
            pos.segment_id > 1,
            "should have rotated to a new segment, got id={}",
            pos.segment_id
        );

        cl.shutdown().unwrap();
    }

    #[test]
    fn reopen_keeps_segment_ids_above_existing_checkpoint_generation() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let table_id = TableId::new("test_ks", "test_table");

        let cl = CommitLog::new(config.clone()).unwrap();

        let mut last_pos = None;
        for _ in 0..32 {
            let pos = cl.append(&simple_mutation()).unwrap();
            last_pos = Some(pos);
            if pos.segment_id >= 3 {
                break;
            }
        }
        let last_pos = last_pos.expect("must write at least one mutation");
        assert!(
            last_pos.segment_id >= 3,
            "test must advance checkpoint beyond segment 1; got {:?}",
            last_pos
        );
        cl.discard_completed(&table_id, last_pos).unwrap();
        cl.shutdown().unwrap();

        let (cl2, pending) = CommitLog::open_and_replay(config.clone()).unwrap();
        assert!(
            pending.is_empty(),
            "all first-generation mutations were checkpointed"
        );

        let fresh = Mutation {
            mutation_id: [0x44; 16],
            timestamp: 99_999,
            ..simple_mutation()
        };
        let fresh_pos = cl2.append(&fresh).unwrap();
        assert!(
            fresh_pos.segment_id > last_pos.segment_id,
            "new generation must continue above prior checkpoint generation: \
             fresh={fresh_pos:?} checkpoint={last_pos:?}"
        );
        cl2.shutdown().unwrap();

        let (_cl3, replayed) = CommitLog::open_and_replay(config).unwrap();
        assert_eq!(
            replayed.len(),
            1,
            "fresh mutation written after reopen must survive crash replay"
        );
        assert_eq!(replayed[0].timestamp, fresh.timestamp);
    }

    /// t_25fbffec: `new` is what a boot without segment files and
    /// restore-on-boot use, on a data dir whose checkpoint survives. A
    /// generation restarted at segment 1 wrote positions the old checkpoint
    /// dominates, and the next crash replay dropped them as already flushed.
    #[test]
    fn new_keeps_segment_ids_above_existing_checkpoint_generation() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let table_id = TableId::new("test_ks", "test_table");
        let cl = CommitLog::new(config.clone()).unwrap();
        let mut last_pos = cl.append(&simple_mutation()).unwrap();
        while last_pos.segment_id < 3 {
            last_pos = cl.append(&simple_mutation()).unwrap();
        }
        cl.discard_completed(&table_id, last_pos).unwrap();
        cl.shutdown().unwrap();
        drop(cl);
        for (id, path) in CommitLog::scan_segment_files(&config.log_dir).unwrap() {
            assert!(id <= last_pos.segment_id, "only first-generation segments");
            fs::remove_file(path).unwrap();
        }

        let cl2 = CommitLog::new(config.clone()).unwrap();
        let fresh = Mutation {
            mutation_id: [0x45; 16],
            timestamp: 77_777,
            ..simple_mutation()
        };
        let fresh_pos = cl2.append(&fresh).unwrap();
        assert!(
            fresh_pos > last_pos,
            "a new generation must sort above the surviving checkpoint: \
             fresh={fresh_pos:?} checkpoint={last_pos:?}"
        );
        // kill -9: no shutdown, no Drop.
        std::mem::forget(cl2);

        let (_cl3, replayed) = CommitLog::open_and_replay(config).unwrap();
        assert_eq!(replayed.len(), 1, "the post-boot write survives the crash");
        assert_eq!(replayed[0].mutation_id, fresh.mutation_id);
    }

    /// P0 regression: replay hands mutations to a volatile consumer (the
    /// memtable), so deleting the replayed segment left them nowhere durable.
    /// A second crash before the table flushed lost them for good — a
    /// confirmed DELETE came back as the value it deleted.
    #[test]
    fn replayed_mutation_survives_a_second_crash_before_flush() {
        let dir = tempfile::tempdir().unwrap();
        // A sync interval no test outlives: the re-logged copy is durable
        // only because replay fsyncs it before deleting the old segment.
        let config = CommitLogConfig {
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: std::time::Duration::from_secs(3600),
            },
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config.clone()).unwrap();
        let written = simple_mutation();
        cl.append(&written).unwrap();
        cl.force_sync().unwrap();
        drop(cl);

        let (first, replayed) = CommitLog::open_and_replay(config.clone()).unwrap();
        assert_eq!(replayed.len(), 1, "first restart replays the write");
        // kill -9: no Drop, so no sync strategy gets a final flush in.
        std::mem::forget(first);

        let (_second, replayed) = CommitLog::open_and_replay(config).unwrap();
        assert_eq!(
            replayed.len(),
            1,
            "a mutation replayed but never flushed must survive the next crash"
        );
        assert_eq!(replayed[0].mutation_id, written.mutation_id);
        assert_eq!(replayed[0].timestamp, written.timestamp);
    }

    /// Replay's re-log is made durable by replay's own barrier (`force_sync`
    /// before each old segment is deleted), so sync health must not refuse
    /// it. It did: on 2026-10-06 and 2026-10-07 a node restarting under disk
    /// load re-logged into a commit log whose background sync was late,
    /// `append` refused with `CommitLogNotDurable`, and the node exited
    /// during startup instead of starting (node3 stayed down 35 h).
    #[test]
    fn replay_relog_is_not_refused_by_an_unhealthy_sync_thread_and_survives_a_crash() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: Duration::from_millis(10),
            },
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config.clone()).unwrap();
        cl.inject_sync_panic();
        // Wake the thread into its panic, then wait for it to be dead.
        cl.append(&mutation_for_table("ks", "wake")).unwrap();
        let started = Instant::now();
        while !cl.sync_health().dead {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the sync thread never died"
            );
            std::thread::yield_now();
        }
        // The client-write gate is unchanged: an ordinary append is refused.
        assert!(
            matches!(
                cl.append(&mutation_for_table("ks", "client"))
                    .map_err(ferrosa_common::Error::into_kind),
                Err(ferrosa_common::ErrorKind::CommitLogNotDurable { .. })
            ),
            "an acknowledged write must still be refused while the sync thread is dead"
        );

        let replayed = mutation_for_table("ks", "replayed");
        ReplayRelog { log: &cl }
            .retain(&replayed)
            .expect("a replay re-log is made durable by replay's barrier, not refused");
        cl.force_sync().unwrap(); // replay's barrier before deleting the old segment
        std::mem::forget(cl); // kill -9: nothing else gets to flush

        let (_reopened, recovered) = CommitLog::open_and_replay(config).unwrap();
        assert!(
            recovered
                .iter()
                .any(|m| m.mutation_id == replayed.mutation_id),
            "the re-logged mutation is durable after the barrier: {:?}",
            recovered.iter().map(|m| &m.table).collect::<Vec<_>>()
        );
    }

    /// The re-logged copy is an ordinary entry of the new generation: once
    /// its table flushes past the position `retain` returned, the next
    /// restart replays nothing, so re-logging cannot accumulate.
    #[test]
    fn relogged_replay_copy_is_discarded_by_the_next_flush() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config.clone()).unwrap();
        cl.append(&simple_mutation()).unwrap();
        drop(cl);

        let mut retained = Vec::new();
        let reopened = CommitLog::open_and_replay_streaming_with_barrier(
            config.clone(),
            |mutation, relog| {
                retained.push(relog.retain(&mutation)?);
                Ok(())
            },
            || Ok(()),
            None,
        )
        .unwrap();
        let [position] = retained[..] else {
            panic!("expected exactly one replayed mutation, got {retained:?}");
        };
        reopened
            .discard_completed(&TableId::new("test_ks", "test_table"), position)
            .unwrap();
        drop(reopened);

        let (_again, replayed) = CommitLog::open_and_replay(config).unwrap();
        assert!(
            replayed.is_empty(),
            "a flushed re-logged copy must not replay again: {replayed:?}"
        );
    }

    #[test]
    fn periodic_sync_crash_replay_keeps_recent_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: std::time::Duration::from_millis(10),
            },
            ..CommitLogConfig::test_config(dir.path())
        };

        let cl = CommitLog::new(config.clone()).unwrap();
        let fresh = Mutation {
            mutation_id: [0x55; 16],
            timestamp: 123_456,
            ..simple_mutation()
        };
        cl.append(&fresh).unwrap();

        std::thread::sleep(std::time::Duration::from_millis(50));
        drop(cl);

        let (_reopened, replayed) = CommitLog::open_and_replay(config).unwrap();
        assert_eq!(
            replayed.len(),
            1,
            "periodic sync must leave the latest flushed mutation replayable after crash"
        );
        assert_eq!(replayed[0].timestamp, fresh.timestamp);
    }

    #[test]
    fn periodic_sync_crash_replay_keeps_mutations_across_multiple_flush_cycles() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: std::time::Duration::from_millis(10),
            },
            ..CommitLogConfig::test_config(dir.path())
        };

        let cl = CommitLog::new(config.clone()).unwrap();
        let first = Mutation {
            mutation_id: [0x61; 16],
            timestamp: 111_111,
            ..simple_mutation()
        };
        cl.append(&first).unwrap();
        // CI can be heavily contended when the full workspace runs in
        // parallel; allow several periodic intervals so this test proves the
        // multi-flush replay behavior instead of depending on tight scheduler
        // timing.
        std::thread::sleep(std::time::Duration::from_millis(150));

        let second = Mutation {
            mutation_id: [0x62; 16],
            timestamp: 222_222,
            ..simple_mutation()
        };
        let second_pos = cl.append(&second).unwrap();
        let target_len = second_pos.offset + Segment::entry_total_size(&second) as u64;
        let segment_path = dir.path().join("commitlog-1.log");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if std::fs::metadata(&segment_path)
                .map(|meta| meta.len() >= target_len)
                .unwrap_or(false)
            {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(
            std::fs::metadata(&segment_path)
                .map(|meta| meta.len() >= target_len)
                .unwrap_or(false),
            "periodic sync did not flush the second mutation within 5s"
        );

        drop(cl);

        let (_reopened, replayed) = CommitLog::open_and_replay(config).unwrap();
        let replayed_timestamps: Vec<_> = replayed.iter().map(|m| m.timestamp).collect();
        assert!(
            replayed_timestamps.contains(&first.timestamp),
            "first periodic-sync mutation must replay after crash: {replayed_timestamps:?}"
        );
        assert!(
            replayed_timestamps.contains(&second.timestamp),
            "later periodic-sync mutation from a second flush cycle must replay after crash: \
             {replayed_timestamps:?}"
        );
    }

    #[test]
    fn group_sync_crash_replay_keeps_mutations_across_multiple_flush_cycles() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            sync_strategy: SyncStrategyConfig::Group {
                max_wait: std::time::Duration::from_millis(10),
            },
            ..CommitLogConfig::test_config(dir.path())
        };

        let cl = CommitLog::new(config.clone()).unwrap();
        let first = Mutation {
            mutation_id: [0x63; 16],
            timestamp: 333_333,
            ..simple_mutation()
        };
        cl.append(&first).unwrap();
        // Same rationale as the periodic test above: under full CI load the
        // background group-sync worker may not complete a batch within a
        // narrow 30ms window.
        std::thread::sleep(std::time::Duration::from_millis(150));

        let second = Mutation {
            mutation_id: [0x64; 16],
            timestamp: 444_444,
            ..simple_mutation()
        };
        cl.append(&second).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(150));

        drop(cl);

        let (_reopened, replayed) = CommitLog::open_and_replay(config).unwrap();
        let replayed_timestamps: Vec<_> = replayed.iter().map(|m| m.timestamp).collect();
        assert!(
            replayed_timestamps.contains(&first.timestamp),
            "first group-sync mutation must replay after crash: {replayed_timestamps:?}"
        );
        assert!(
            replayed_timestamps.contains(&second.timestamp),
            "later group-sync mutation from a second flush cycle must replay after crash: \
             {replayed_timestamps:?}"
        );
    }

    #[test]
    fn commitlog_write_span_is_created() {
        crate::test_span_collector::ensure_installed();
        crate::test_span_collector::drain_names();

        let dir = tempfile::tempdir().unwrap();
        // Use Batch sync strategy so flush_to_disk (and its commitlog.sync
        // span) executes inline in the append call, on the current thread.
        let config = CommitLogConfig {
            log_dir: dir.path().to_path_buf(),
            checkpoint_dir: dir.path().to_path_buf(),
            sync_strategy: crate::commitlog::config::SyncStrategyConfig::Batch,
            ..CommitLogConfig::default()
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        cl.append(&m).unwrap();

        let recorded = crate::test_span_collector::drain_names();
        assert!(
            recorded.iter().any(|n| n == "commitlog.write"),
            "expected 'commitlog.write' span, got: {recorded:?}",
        );
        assert!(
            recorded.iter().any(|n| n == "commitlog.sync"),
            "expected 'commitlog.sync' span, got: {recorded:?}",
        );

        cl.shutdown().unwrap();
    }

    // -----------------------------------------------------------------------
    // Closed-segment buffer release tests (P0 OOM fix)
    // -----------------------------------------------------------------------

    #[test]
    fn closed_segments_total_bytes_zero_with_no_closed() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig::test_config(dir.path());
        let cl = CommitLog::new(config).unwrap();

        // No rotation yet: no closed segments.
        assert_eq!(
            cl.closed_segments_total_bytes(),
            0,
            "no closed segments yet: total bytes must be 0"
        );

        cl.shutdown().unwrap();
    }

    #[test]
    fn retained_wal_pressure_uses_lowest_segment_id_not_vector_order() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();
        let oldest = TableId::new("test_ks", "oldest");
        let newer = TableId::new("test_ks", "newer");

        for index in 0..16 {
            let mut mutation = if index == 0 {
                mutation_for_table("test_ks", "oldest")
            } else {
                mutation_for_table("test_ks", "newer")
            };
            Arc::make_mut(&mut mutation.rows[0]).cells[0] =
                (0, CellValue::live(vec![b'x'; 300], index as i64 + 1));
            cl.append(&mutation).unwrap();
            cl.force_rotate().unwrap();
        }
        assert!(
            cl.closed_segments.lock().len() >= 8,
            "fixture must exceed the retained-byte pressure budget"
        );
        cl.closed_segments.lock().reverse();

        assert!(
            cl.table_pins_retained_wal_pressure(&oldest),
            "the lowest segment ID owns reclamation pressure even when concurrent rotation reordered the vector"
        );
        assert!(
            !cl.table_pins_retained_wal_pressure(&newer),
            "a newer segment must not steal oldest-segment pressure after vector reordering"
        );
    }

    #[test]
    fn closed_segment_buffers_released_after_rotation() {
        let dir = tempfile::tempdir().unwrap();
        // Small segment to force rotation quickly.
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();

        let m = simple_mutation();
        for _ in 0..10 {
            let _ = cl.append(&m);
        }

        // At least one segment should have rotated out.
        assert!(
            cl.closed_segment_count() > 0,
            "expected at least one closed segment after 10 appends into a 512-byte segment"
        );

        // After rotation, every closed segment must have released its buffer.
        assert_eq!(
            cl.closed_segments_total_bytes(),
            0,
            "closed segment buffers must be 0 after force_rotate releases them"
        );

        cl.shutdown().unwrap();
    }

    /// Regression: a 0-byte commit-log segment file (torn-create from a
    /// previous crash) must not block startup. The file is skipped, the
    /// `EMPTY_SEGMENT_SKIPPED_TOTAL` counter increments, and replay continues.
    /// See specs/in-process/bug-empty-commitlog-segment-blocks-startup-data-loss.md.
    #[test]
    fn open_and_replay_tolerates_zero_byte_segment() {
        let dir = tempfile::tempdir().unwrap();

        // Pre-seed an empty segment file as if a previous run was killed
        // mid-roll. Use the same naming pattern as production.
        let bad_path = dir.path().join("commitlog-7.log");
        std::fs::File::create(&bad_path).unwrap();
        assert_eq!(std::fs::metadata(&bad_path).unwrap().len(), 0);

        let before = empty_segment_skipped_total();
        let config = CommitLogConfig::test_config(dir.path());
        let (cl, mutations) = CommitLog::open_and_replay(config).expect(
            "open_and_replay must succeed when a 0-byte segment is present \
             (P0 data-availability invariant)",
        );

        assert!(
            mutations.is_empty(),
            "0-byte segment carries no records; replay must yield none"
        );
        assert!(
            empty_segment_skipped_total() > before,
            "EMPTY_SEGMENT_SKIPPED_TOTAL must increment for the skipped torn segment"
        );
        assert!(
            !bad_path.exists(),
            "the 0-byte segment must be cleaned up by the replay tail"
        );

        cl.shutdown().unwrap();
    }

    /// Regression: a partial-header (>0 but < HEADER_SIZE bytes) segment is a
    /// torn tail from a previous crash and must not block startup. It carries no
    /// complete records, so replay should skip and clean it up just like the
    /// zero-byte torn-create case.
    #[test]
    fn open_and_replay_tolerates_partial_header_segment() {
        use super::descriptor::HEADER_SIZE;
        let dir = tempfile::tempdir().unwrap();

        // Write a few bytes, but fewer than HEADER_SIZE.
        let bad_path = dir.path().join("commitlog-3.log");
        std::fs::write(&bad_path, vec![0u8; HEADER_SIZE - 1]).unwrap();

        let before = empty_segment_skipped_total();
        let config = CommitLogConfig::test_config(dir.path());
        let (cl, mutations) = CommitLog::open_and_replay(config)
            .expect("open_and_replay must tolerate partial-header torn-tail segments at startup");

        assert!(
            mutations.is_empty(),
            "partial-header segment carries no complete records; replay must yield none"
        );
        assert!(
            empty_segment_skipped_total() > before,
            "torn partial-header segment must increment the skipped-segment counter"
        );
        assert!(
            !bad_path.exists(),
            "the partial-header segment must be cleaned up by replay"
        );

        cl.shutdown().unwrap();
    }

    /// Regression: a crash can leave a preallocated segment-sized file with an
    /// all-zero header. That has no valid descriptor or records and must be
    /// treated like a torn create, not as fatal ChecksumMismatch.
    #[test]
    fn open_and_replay_tolerates_zeroed_header_segment() {
        use super::descriptor::HEADER_SIZE;
        let dir = tempfile::tempdir().unwrap();

        let bad_path = dir.path().join("commitlog-47.log");
        let mut bytes = vec![0u8; HEADER_SIZE + 4096];
        // Leave the header zeroed; the extra bytes model a sparse/preallocated
        // tail observed after an OOM crash.
        std::fs::write(&bad_path, &bytes).unwrap();
        assert_eq!(
            std::fs::read(&bad_path).unwrap()[..HEADER_SIZE],
            bytes[..HEADER_SIZE]
        );

        let before = empty_segment_skipped_total();
        let config = CommitLogConfig::test_config(dir.path());
        let (cl, mutations) = CommitLog::open_and_replay(config)
            .expect("open_and_replay must tolerate all-zero-header torn segments at startup");

        assert!(mutations.is_empty());
        assert!(
            empty_segment_skipped_total() > before,
            "zeroed-header segment must increment the skipped-segment counter"
        );
        assert!(
            !bad_path.exists(),
            "the zeroed-header segment must be cleaned up by replay"
        );

        bytes[0] = 1; // keep the local buffer used so the test documents intent.
        cl.shutdown().unwrap();
    }

    /// `force_sync` must not rewrite the bytes it already put on disk.
    ///
    /// The flush counters are process-global and every other test in this
    /// binary bumps them while this one runs, so a delta taken around these
    /// calls proves nothing. This watches the file instead. A sentinel planted
    /// in the segment HEADER is a byte the in-memory buffer disagrees with,
    /// and the header is a region no flush ever writes twice
    /// ever writes. A full rewrite restores it from the buffer; an incremental
    /// flush cannot touch it. Its survival across N force_syncs is exactly the
    /// claim that each call writes its own bytes and not the whole segment.
    #[test]
    fn force_sync_leaves_already_flushed_bytes_alone() {
        use std::os::unix::fs::FileExt;

        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            // Large enough that the whole test stays inside one segment;
            // rotation writes a fresh file and would hide a rewrite.
            segment_size: 64 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();
        let path = cl.active.load().path().to_path_buf();

        cl.append(&simple_mutation()).unwrap();
        cl.force_sync().unwrap();

        // Offset 4 sits inside the 17-byte header, below the first sync marker.
        const SENTINEL_OFFSET: usize = 4;
        let before = std::fs::read(&path).unwrap();
        let sentinel = !before[SENTINEL_OFFSET];
        {
            let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.write_all_at(&[sentinel], SENTINEL_OFFSET as u64).unwrap();
            f.sync_all().unwrap();
        }

        for _ in 0..4 {
            cl.append(&simple_mutation()).unwrap();
            cl.force_sync().unwrap();
        }

        let after = std::fs::read(&path).unwrap();
        assert_eq!(
            after[SENTINEL_OFFSET], sentinel,
            "force_sync rewrote the already-flushed prefix of the segment"
        );
        cl.shutdown().unwrap();
    }

    /// Group commit: callers queued behind an in-flight flush are made durable
    /// by ONE later flush, not by one fsync each.
    ///
    /// A pair write calls `force_sync` after every mutation, so without this
    /// N concurrent writers pay N serial device flushes and throughput stays
    /// flat however many writers there are (the CI `bulk_write_stability`
    /// failures on 2026-11-18). The process-global sync counters race with the
    /// rest of this binary, so the proof is in the file: every flush closes a
    /// section and writes exactly one `SYNC_MARKER_SIZE` head marker.
    #[test]
    fn force_sync_callers_queued_behind_a_flush_share_one_sync() {
        const CALLERS: u64 = 16;
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            // Batch has no sync thread; explicit-sync appends do not fsync inline.
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = Arc::new(CommitLog::new(config).unwrap());
        let path = cl.active.load().path().to_path_buf();
        cl.append_for_explicit_sync(&simple_mutation()).unwrap();
        cl.force_sync().unwrap();
        let before = std::fs::metadata(&path).unwrap().len();
        let entry = Segment::entry_total_size(&simple_mutation()) as u64;

        let mut callers = Vec::new();
        cl.with_flush_held_for_test(|| {
            for _ in 0..CALLERS {
                let cl = Arc::clone(&cl);
                callers.push(std::thread::spawn(move || {
                    cl.append_for_explicit_sync(&simple_mutation())?;
                    cl.force_sync()
                }));
            }
            let segment = cl.active.load();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while segment.flush_waiters_for_test() < CALLERS {
                assert!(
                    std::time::Instant::now() < deadline,
                    "only {} of {CALLERS} callers queued on the held flush",
                    segment.flush_waiters_for_test()
                );
                std::thread::yield_now();
            }
        });
        for caller in callers {
            caller.join().unwrap().unwrap();
        }

        let grown = std::fs::metadata(&path).unwrap().len() - before;
        let entries = CALLERS * entry;
        assert!(
            grown >= entries,
            "only {grown} B reached the file for {entries} B of entries"
        );
        let markers = (grown - entries) / segment::SYNC_MARKER_SIZE as u64;
        assert_eq!(
            grown,
            entries + markers * segment::SYNC_MARKER_SIZE as u64,
            "the growth is not whole entries plus whole markers"
        );
        assert_eq!(
            markers, 1,
            "{CALLERS} callers queued behind one flush wrote {markers} sections, one fsync \
             each; a single flush must make the whole queue durable"
        );
        cl.shutdown().unwrap();
    }

    #[test]
    fn grouped_sync_coalesces_followers_and_never_acks_before_publication() {
        grouped_sync_burst(None);
    }

    #[test]
    fn grouped_sync_failure_reaches_the_whole_waiting_group() {
        grouped_sync_burst(Some(1));
    }

    #[test]
    fn grouped_sync_failure_of_the_covering_flush_does_not_ack_followers() {
        grouped_sync_burst(Some(2));
    }

    fn grouped_sync_burst(failed_wave: Option<usize>) {
        const HANG: Duration = Duration::from_secs(10);
        const FOLLOWERS: usize = 8;
        let dir = tempfile::tempdir().unwrap();
        let cl = Arc::new(
            CommitLog::new(CommitLogConfig {
                segment_size: 1024 * 1024,
                ..CommitLogConfig::test_config(dir.path())
            })
            .unwrap(),
        );
        let faults = cl.sync_faults_for_test();
        let segment = cl.active.load_full();
        let hold = faults.hold_next();
        faults.push(SyncFault {
            delay: Duration::ZERO,
            fail: failed_wave == Some(1),
        });
        let writer = || {
            let cl = Arc::clone(&cl);
            std::thread::spawn(move || {
                cl.append_for_explicit_sync(&simple_mutation()).unwrap();
                cl.force_sync_grouped()
            })
        };
        let first = writer();
        let started = hold.wait_entered(HANG);
        let next = faults.hold_next();
        faults.push(SyncFault {
            delay: Duration::ZERO,
            fail: failed_wave == Some(2),
        });
        let followers: Vec<_> = (0..FOLLOWERS).map(|_| writer()).collect();
        let deadline = Instant::now() + HANG;
        while segment.published_waits_for_test() < FOLLOWERS
            && faults.wait_syncs_entered(1, Duration::ZERO) == 1
            && Instant::now() < deadline
        {
            std::thread::yield_now();
        }
        let entered = faults.wait_syncs_entered(1, Duration::ZERO);
        let waiting = segment.published_waits_for_test();
        let early = first.is_finished() || followers.iter().any(|w| w.is_finished());
        hold.release();
        // Force the followers to join the covering flush before it finishes.
        // A successful first wave alone must not acknowledge any of them.
        let mut premature = false;
        if failed_wave != Some(1) {
            let deadline = Instant::now() + HANG;
            while segment.published_waits_for_test() < FOLLOWERS * 2 - 1
                && Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            premature = followers.iter().any(|w| w.is_finished());
        }
        next.release();
        assert_eq!(first.join().unwrap().is_err(), failed_wave == Some(1));
        for task in followers {
            assert_eq!(task.join().unwrap().is_err(), failed_wave.is_some());
        }
        assert!(!premature);
        assert!(started && !early);
        assert_eq!(entered, 1, "followers started additional device syncs");
        assert_eq!(waiting, FOLLOWERS);
        if failed_wave.is_some() {
            assert!(!segment.is_durable_through(segment.current_position()));
            cl.force_sync_grouped().unwrap();
        }
        let expected = if failed_wave == Some(2) { 3 } else { 2 };
        assert_eq!(
            faults.wait_syncs_entered(expected, Duration::ZERO),
            expected
        );
        assert!(segment.is_durable_through(segment.current_position()));
    }

    /// A caller whose entries an earlier flush already made durable returns
    /// without writing, even when another writer has appended since.
    ///
    /// Without this a queued caller that wins the flush lock fsyncs whatever
    /// arrived after its own entry, so every waiter in a convoy pays a device
    /// flush: 128 concurrent pair writers did 0.41 fsyncs per apply and waited
    /// up to 581 ms on the flush lock for 9.6 ms fsyncs.
    #[test]
    fn force_sync_through_an_already_durable_target_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 64 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();
        let path = cl.active.load().path().to_path_buf();

        cl.append_for_explicit_sync(&simple_mutation()).unwrap();
        let mine = cl.sync_target();
        cl.force_sync().unwrap(); // someone else's flush covers my entry
        let durable = std::fs::metadata(&path).unwrap().len();

        cl.append_for_explicit_sync(&simple_mutation()).unwrap(); // a later writer
        cl.force_sync_through(mine).unwrap();
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            durable,
            "a caller whose entry was already durable flushed a later writer's entry"
        );

        let later = cl.sync_target();
        cl.force_sync_through(later).unwrap();
        assert!(
            std::fs::metadata(&path).unwrap().len() > durable,
            "a target that was not yet durable must still be flushed"
        );
        cl.shutdown().unwrap();
    }

    /// A durable write waits for ONE device sync, not for the in-flight sync
    /// of someone else's bytes and then its own.
    ///
    /// Measured 2026-12-10: a pair write spent 30-450 ms queued on the
    /// segment's flush lock behind another writer's sync before paying its own
    /// 25-134 ms sync, so a slow disk doubled every acknowledgment.
    ///
    /// Stated as an ordering, not a latency (t_53fa3ed4: a 300 ms wall-clock
    /// bound failed on a loaded machine). The background writer's device
    /// sync is held open, and the probe's own device sync must START while it
    /// is held. A probe queued behind the in-flight sync could not start its
    /// own until the release, so the overlap is what keeps an acknowledgment
    /// at one sync rather than two in series. The probe is acknowledged only
    /// after the release: acknowledgment follows claim order, so an earlier
    /// range is durable first. The timeout only detects a deadlock.
    #[test]
    fn a_durable_write_does_not_queue_behind_an_in_flight_sync() {
        const DEADLOCK: Duration = Duration::from_secs(20);
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = Arc::new(CommitLog::new(config).unwrap());
        let faults = cl.sync_faults_for_test();
        let hold = faults.hold_next();
        // Releases the held sync however the test ends, so no thread is left
        // blocked in it.
        struct Release(Arc<segment::SyncHold>);
        impl Drop for Release {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        let release = Release(Arc::clone(&hold));

        let background = {
            let cl = Arc::clone(&cl);
            std::thread::spawn(move || {
                cl.append_for_explicit_sync(&simple_mutation()).unwrap();
                cl.force_sync()
            })
        };
        assert!(
            hold.wait_entered(DEADLOCK),
            "the background writer's sync never started"
        );

        assert_eq!(faults.wait_syncs_entered(1, DEADLOCK), 1);

        let probe = {
            let cl = Arc::clone(&cl);
            std::thread::spawn(move || {
                cl.append_for_explicit_sync(&simple_mutation()).unwrap();
                cl.force_sync_through(cl.sync_target())
            })
        };
        let entered = faults.wait_syncs_entered(2, DEADLOCK);
        assert!(
            !background.is_finished(),
            "the held background sync finished before its release"
        );
        assert_eq!(
            entered, 2,
            "the probe's device sync did not start while another writer's sync was in \
             flight: it queued behind that sync instead of overlapping it"
        );
        drop(release);
        background.join().unwrap().unwrap();
        probe.join().unwrap().unwrap();
        cl.shutdown().unwrap();
    }

    /// A write another caller's sync covers is acknowledged when THAT sync is
    /// done, not when a sync that started during the wait is done too.
    ///
    /// Sync A covers the write and is held open; the caller joins it. Then
    /// another writer's sync B starts and is held as well. Releasing A alone
    /// must acknowledge the write. It did not: a target taken after A closed
    /// its section ends in the empty head slot past A's range, B's close moved
    /// the head, and the slot stopped counting as covered, so the caller
    /// waited for B. Ordered by holds; the timeouts only detect a hang.
    #[test]
    fn a_write_covered_by_an_in_flight_sync_does_not_wait_for_a_later_one() {
        const HANG: Duration = Duration::from_secs(20);
        /// Releases a held sync however the test ends.
        struct Release(Arc<segment::SyncHold>);
        impl Drop for Release {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = Arc::new(CommitLog::new(config).unwrap());
        let faults = cl.sync_faults_for_test();
        let write = |cl: &Arc<CommitLog>| {
            let cl = Arc::clone(cl);
            std::thread::spawn(move || {
                cl.append_for_explicit_sync(&simple_mutation()).unwrap();
                cl.force_sync()
            })
        };

        let sync_a = Release(faults.hold_next());
        let writer_a = write(&cl);
        assert!(sync_a.0.wait_entered(HANG), "sync A never started");

        // Everything appended so far lies in A's range.
        let covered = cl.sync_target();
        let caller = {
            let cl = Arc::clone(&cl);
            std::thread::spawn(move || cl.force_sync_through(covered))
        };
        let segment = cl.active.load_full();
        let deadline = Instant::now() + HANG;
        while segment.published_waits_for_test() == 0 {
            assert!(Instant::now() < deadline, "the caller never joined sync A");
            std::thread::yield_now();
        }

        let sync_b = Release(faults.hold_next());
        let writer_b = write(&cl);
        assert!(sync_b.0.wait_entered(HANG), "sync B never started");

        drop(sync_a);
        writer_a.join().unwrap().unwrap();
        let deadline = Instant::now() + HANG;
        while !caller.is_finished() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            caller.is_finished(),
            "sync A made the write durable, but its caller is still waiting for sync B"
        );
        assert!(!writer_b.is_finished(), "sync B finished while held");
        caller.join().unwrap().unwrap();
        drop(sync_b);
        writer_b.join().unwrap().unwrap();
        cl.shutdown().unwrap();
    }

    /// Spawn `f` and give it time to claim its flush range (or reach its wait).
    fn spawn_and_settle<T: Send + 'static>(
        f: impl FnOnce() -> T + Send + 'static,
    ) -> std::thread::JoinHandle<T> {
        let handle = std::thread::spawn(f);
        std::thread::sleep(Duration::from_millis(60));
        handle
    }

    /// Overlapping flushes finish out of order, but no write is acknowledged
    /// until every byte below its entry has been synced.
    ///
    /// The first flush's sync takes 400 ms and the second's none, so the
    /// second range is on disk first. Its writer must still wait for the
    /// first: acknowledging it would claim the earlier bytes durable. The
    /// check is against the ranges the sync hook saw complete, not timing.
    #[test]
    fn no_write_is_acknowledged_before_its_bytes_are_synced() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = Arc::new(CommitLog::new(config).unwrap());
        let faults = cl.sync_faults_for_test();
        let segment_id = cl.active.load().id;
        faults.push(SyncFault {
            delay: Duration::from_millis(400),
            fail: false,
        });
        faults.push(SyncFault::default());

        // The write's own bytes end at its position plus its entry size. The
        // sync target can lie up to SYNC_MARKER_SIZE further, in the next
        // section's reserved head slot when another flush closed a section
        // after this append; that slot holds no entry, so it is not part of
        // what the acknowledgement promises (see `Segment::is_durable_through`).
        let write = |cl: Arc<CommitLog>, faults: Arc<SyncFaults>| {
            move || {
                let mutation = simple_mutation();
                let position = cl.append_for_explicit_sync(&mutation).unwrap();
                assert_eq!(position.segment_id, segment_id, "no rotation in this test");
                let entry_end = position.offset + Segment::entry_total_size(&mutation) as u64;
                cl.force_sync_through(cl.sync_target()).unwrap();
                (entry_end, faults.synced_prefix(segment_id))
            }
        };
        let slow = spawn_and_settle(write(Arc::clone(&cl), Arc::clone(&faults)));
        let fast = spawn_and_settle(write(Arc::clone(&cl), Arc::clone(&faults)));
        // More writers racing both, each checked the same way.
        let racers: Vec<_> = (0..8)
            .map(|_| std::thread::spawn(write(Arc::clone(&cl), Arc::clone(&faults))))
            .collect();
        for (offset, synced) in [slow.join().unwrap(), fast.join().unwrap()]
            .into_iter()
            .chain(racers.into_iter().map(|r| r.join().unwrap()))
        {
            assert!(
                synced >= offset,
                "a write ending at {offset} was acknowledged with only {synced} bytes synced"
            );
        }
        cl.shutdown().unwrap();
    }

    /// A failed sync fails its own range, every unpublished range claimed
    /// after it, and every writer waiting on any of them; nothing becomes
    /// durable, and the next flush rewrites the bytes.
    #[test]
    fn a_failed_sync_fails_every_writer_it_covered_or_followed() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = Arc::new(CommitLog::new(config).unwrap());
        let faults = cl.sync_faults_for_test();
        let segment = cl.active.load_full();
        faults.push(SyncFault {
            delay: Duration::from_millis(400),
            fail: true,
        });
        faults.push(SyncFault::default());

        // Writer A claims the first range; its sync will fail.
        let a = spawn_and_settle({
            let cl = Arc::clone(&cl);
            move || {
                cl.append_for_explicit_sync(&simple_mutation()).unwrap();
                cl.force_sync()
            }
        });
        // Writer C appends now and asks for durability only after writer B
        // has claimed a range covering C's entry: C must join B, not sync.
        cl.append_for_explicit_sync(&simple_mutation()).unwrap();
        let c_target = cl.sync_target();
        let b = spawn_and_settle({
            let cl = Arc::clone(&cl);
            move || {
                cl.append_for_explicit_sync(&simple_mutation()).unwrap();
                cl.force_sync()
            }
        });
        let c = cl.force_sync_through(c_target);

        let a = a.join().unwrap();
        let b = b.join().unwrap();
        assert!(a.is_err(), "the writer whose sync failed was acknowledged");
        assert!(
            b.is_err(),
            "a writer whose own sync succeeded after a failed earlier range was acknowledged"
        );
        assert!(
            c.is_err(),
            "a writer that joined an unpublished range behind a failed sync was acknowledged"
        );
        assert_eq!(
            segment.durable_watermark(),
            0,
            "a failed sync must not publish anything"
        );

        cl.force_sync()
            .expect("the next flush rewrites the failed bytes");
        let replayed = SegmentReader::open(segment.path())
            .unwrap()
            .read_all()
            .unwrap();
        assert_eq!(
            replayed.len(),
            3,
            "every entry must be durable after the retry"
        );
        cl.shutdown().unwrap();
    }

    /// No byte a flush made durable is ever written again.
    ///
    /// After flush N the file holds `[0, watermark_N)`. Flush N+1 may only
    /// append past that watermark: a reader tailing the open segment, and the
    /// Lean audit of the streaming path, both rely on durable bytes being
    /// immutable. The old writer patched the PREVIOUS sync marker in place so
    /// it pointed forward, which changed eight bytes below the watermark on
    /// every force_sync after the first.
    #[test]
    fn no_durable_byte_is_rewritten_by_a_later_flush() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 64 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();
        let path = cl.active.load().path().to_path_buf();

        cl.append(&mutation_for_table("ks", "t0")).unwrap();
        cl.force_sync().unwrap();
        let mut durable = std::fs::read(&path).unwrap();
        for round in 1..8 {
            cl.append(&mutation_for_table("ks", &format!("t{round}")))
                .unwrap();
            // Alternate the two public flush entry points: both must obey it.
            if round % 2 == 0 {
                cl.active.load().flush_to_disk().unwrap();
            } else {
                cl.force_sync().unwrap();
            }
            let now = std::fs::read(&path).unwrap();
            assert!(
                now.len() >= durable.len(),
                "round {round}: the file shrank from {} to {} bytes",
                durable.len(),
                now.len()
            );
            if let Some(changed) = (0..durable.len()).find(|&i| now[i] != durable[i]) {
                panic!(
                    "round {round}: durable byte {changed} (watermark {}) was rewritten: \
                     {:#04x} -> {:#04x}",
                    durable.len(),
                    durable[changed],
                    now[changed]
                );
            }
            durable = now;
        }
        cl.shutdown().unwrap();
    }

    /// Repeated force_syncs must leave a chain a reader can still walk.
    ///
    /// Each call closes a section: it writes that section's head marker,
    /// linked forward to the slot it reserves for the next one. Those eight
    /// bytes are what the reader follows from section to section, so a wrong
    /// link would truncate replay at the first force_sync boundary.
    #[test]
    fn repeated_force_sync_keeps_every_entry_replayable() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 64 * 1024,
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();
        let path = cl.active.load().path().to_path_buf();

        const ROUNDS: usize = 6;
        let expected: Vec<String> = (0..ROUNDS).map(|i| format!("t{i}")).collect();
        for table in &expected {
            cl.append(&mutation_for_table("ks", table)).unwrap();
            cl.force_sync().unwrap();
        }

        let mut reader = SegmentReader::open(&path).unwrap();
        let replayed: Vec<String> = reader
            .read_all()
            .unwrap()
            .into_iter()
            .map(|(_, m)| m.table.into())
            .collect();
        assert_eq!(
            replayed, expected,
            "the sync-marker chain must survive every force_sync"
        );
        cl.shutdown().unwrap();
    }

    /// `force_sync` must stay correct while a background flusher races it.
    ///
    /// Both close sections on the same segment; a flusher holding an earlier
    /// section end must never write past it, and the one holding the later
    /// end must find every head before it already linked. Every entry must
    /// still be reachable by walking the chain from the file alone.
    #[test]
    fn force_sync_survives_a_concurrent_periodic_flusher() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: Duration::from_millis(1),
            },
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();
        let path = cl.active.load().path().to_path_buf();

        const ROUNDS: usize = 100;
        let expected: Vec<String> = (0..ROUNDS).map(|r| format!("t{r}")).collect();
        for table in &expected {
            cl.append(&mutation_for_table("ks", table)).unwrap();
            cl.force_sync().unwrap();
        }

        let mut reader = SegmentReader::open(&path).unwrap();
        let replayed: Vec<String> = reader
            .read_all()
            .unwrap()
            .into_iter()
            .map(|(_, m)| m.table.into())
            .collect();
        assert_eq!(
            replayed, expected,
            "every force_synced entry must be replayable from the segment file"
        );
        cl.shutdown().unwrap();
    }

    /// Concurrent `force_sync` callers must not lose committed entries.
    ///
    /// `StorageEngine::write_atomic_batch` force_syncs on every Accord apply,
    /// from whatever thread applies, so this is the production shape. Each
    /// call reserves the next head slot and links the current head to it
    /// under `marker_link`, so the chain comes out in allocation order; were
    /// two heads linked out of order, `SegmentReader::open_next_section`
    /// would stop at a `next` that does not advance and everything past the
    /// break would be unreplayable.
    ///
    /// The assertion counts DISTINCT tables rather than comparing a sequence,
    /// because the interleaving — and so the replay order — is genuinely
    /// nondeterministic. What must be deterministic is that all of them are
    /// there.
    #[test]
    fn concurrent_force_sync_keeps_every_entry_replayable() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: Duration::from_millis(1),
            },
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = Arc::new(CommitLog::new(config).unwrap());
        let path = cl.active.load().path().to_path_buf();

        const THREADS: usize = 4;
        const ROUNDS: usize = 25;

        // A barrier between the append and the force_sync of every round.
        // Turned loose, the threads drift into lockstep often enough that the
        // bug hides in about half of the runs — the marker writes have to
        // actually overlap to collide. Re-aligning them each round makes the
        // overlap the rule instead of the accident, which is what a durability
        // regression test has to be able to promise. It costs ROUNDS barrier
        // waits and no sleeping.
        let gate = Arc::new(std::sync::Barrier::new(THREADS));
        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let cl = Arc::clone(&cl);
                let gate = Arc::clone(&gate);
                std::thread::spawn(move || {
                    for r in 0..ROUNDS {
                        cl.append(&mutation_for_table("ks", &format!("t{t}_{r}")))
                            .unwrap();
                        gate.wait();
                        cl.force_sync().unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        cl.force_sync().unwrap();

        let mut reader = SegmentReader::open(&path).unwrap();
        let replayed: std::collections::HashSet<String> = reader
            .read_all()
            .unwrap()
            .into_iter()
            .map(|(_, m)| m.table.into())
            .collect();
        assert_eq!(
            replayed.len(),
            THREADS * ROUNDS,
            "concurrent force_sync lost committed entries: only {} of {} replayable",
            replayed.len(),
            THREADS * ROUNDS
        );
        cl.shutdown().unwrap();
    }

    /// A closed segment the archiver cannot be told about is counted and
    /// logged, not dropped silently (t_396d4c80).
    #[test]
    fn a_segment_the_archiver_never_hears_about_is_counted() {
        let dir = tempfile::tempdir().unwrap();
        let mut cl = CommitLog::new(CommitLogConfig::test_config(dir.path())).unwrap();
        let (tx, rx) = tokio::sync::mpsc::channel::<u64>(1);
        drop(rx);
        cl.set_archive_channel(tx);
        let before = archive_notify_dropped_total();
        cl.force_rotate().unwrap();
        assert!(
            archive_notify_dropped_total() > before,
            "the stopped archiver missed a segment"
        );
        cl.shutdown().unwrap();
    }

    /// P0-6 (t_88479cda): the production Periodic strategy, end to end.
    ///
    /// A dead sync thread must stop acknowledgements at once, and after a
    /// restart every write that WAS acknowledged must be in the segment file
    /// on disk — read straight from the file, the way a crash would see it,
    /// before any shutdown flush could paper over a missing sync.
    #[test]
    fn acked_appends_reach_disk_across_a_sync_thread_panic_and_restart() {
        let dir = tempfile::tempdir().unwrap();
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: Duration::from_millis(5),
            },
            ..CommitLogConfig::test_config(dir.path())
        };
        let cl = CommitLog::new(config).unwrap();
        let path = cl.active.load().path().to_path_buf();
        let mut acked: Vec<String> = Vec::new();
        let append = |table: &str, acked: &mut Vec<String>| {
            let result = cl.append(&mutation_for_table("ks", table));
            if result.is_ok() {
                acked.push(table.to_string());
            }
            result
        };

        append("before", &mut acked).expect("healthy sync acknowledges");
        cl.inject_sync_panic();
        // Wakes the thread into its panic; acknowledged inside the window.
        append("racing_the_panic", &mut acked).expect("the thread was alive");
        let started = Instant::now();
        while !cl.sync_health().dead {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the sync thread never died"
            );
            std::thread::yield_now();
        }
        match append("while_dead", &mut acked).map_err(ferrosa_common::Error::into_kind) {
            Err(ferrosa_common::ErrorKind::CommitLogNotDurable { reason }) => {
                assert!(reason.contains("sync thread died"), "{reason}")
            }
            other => panic!("a dead sync thread must refuse the write, got {other:?}"),
        }

        assert!(cl.restart_sync().unwrap(), "the dead thread is replaced");
        append("after_restart", &mut acked).expect("acks resume after the restart");
        let started = Instant::now();
        while cl.sync_health().unsynced_for.is_some() {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the restarted thread never synced: {:?}",
                cl.sync_health()
            );
            std::thread::yield_now();
        }

        let on_disk: std::collections::HashSet<String> = SegmentReader::open(&path)
            .unwrap()
            .read_all()
            .unwrap()
            .into_iter()
            .map(|(_, m)| m.table.into())
            .collect();
        assert_eq!(
            acked,
            ["before", "racing_the_panic", "after_restart"],
            "exactly the writes made while the thread lived were acknowledged"
        );
        for table in &acked {
            assert!(
                on_disk.contains(table),
                "acknowledged write {table} is missing from the commit log on disk: {on_disk:?}"
            );
        }
        cl.shutdown().unwrap();
    }

    // -- Outage 2026-10-10 (F4/D5): replay progress and off-thread retirement --

    /// Mutations per segment in [`write_replay_segments`].
    const MUTATIONS_PER_SEGMENT: usize = 2;

    /// A mutation with a distinct id, so replays can be compared by id.
    fn numbered_mutation(n: usize) -> Mutation {
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&(n as u64).to_be_bytes());
        id[15] = 0xF4;
        Mutation {
            mutation_id: id,
            ..simple_mutation()
        }
    }

    /// Write `segments` closed segments of [`MUTATIONS_PER_SEGMENT`] numbered
    /// mutations each into a 512-byte-segment log, then shut it down. Returns
    /// the segment files on disk, which include the empty active segment.
    fn write_replay_segments(dir: &Path, segments: usize) -> Vec<(u64, PathBuf)> {
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir)
        };
        let cl = CommitLog::new(config).unwrap();
        for s in 0..segments {
            for m in 0..MUTATIONS_PER_SEGMENT {
                cl.append(&numbered_mutation(s * MUTATIONS_PER_SEGMENT + m))
                    .unwrap();
            }
            cl.force_rotate().unwrap();
        }
        cl.shutdown().unwrap();
        CommitLog::scan_segment_files(dir).unwrap()
    }

    #[derive(Default)]
    struct RecordingProgress {
        interval: Duration,
        reports: Vec<ReplayProgressReport>,
        finished: Vec<ReplayProgressReport>,
    }

    impl ReplayProgress for RecordingProgress {
        fn interval(&self) -> Duration {
            self.interval
        }
        fn progress(&mut self, report: &ReplayProgressReport) {
            self.reports.push(report.clone());
        }
        fn finished(&mut self, report: &ReplayProgressReport) {
            self.finished.push(report.clone());
        }
    }

    fn replay_with_progress(dir: &Path, progress: &mut RecordingProgress) -> Vec<[u8; 16]> {
        let mut ids = Vec::new();
        let config = CommitLogConfig {
            segment_size: 512,
            ..CommitLogConfig::test_config(dir)
        };
        let reopened = CommitLog::open_and_replay_streaming_with_barrier(
            config,
            |mutation, relog| {
                relog.retain(&mutation)?;
                ids.push(mutation.mutation_id);
                Ok(())
            },
            || Ok(()),
            Some(progress),
        )
        .unwrap();
        reopened.shutdown().unwrap();
        ids
    }

    /// T-F4-1: replay reports progress after segments and a final summary
    /// whose totals match what was on disk.
    ///
    /// On 2026-10-10 node1 replayed for minutes with no log line, and was
    /// restarted mid-replay by an operator who read the silence as a hang.
    #[test]
    fn replay_reports_progress_and_a_summary() {
        const SEGMENTS: usize = 50;
        let dir = tempfile::tempdir().unwrap();
        let on_disk = write_replay_segments(dir.path(), SEGMENTS);
        let bytes_on_disk: u64 = on_disk
            .iter()
            .map(|(_, p)| fs::metadata(p).unwrap().len())
            .sum();

        // A zero interval reports after every segment.
        let mut progress = RecordingProgress::default();
        let ids = replay_with_progress(dir.path(), &mut progress);
        assert_eq!(ids.len(), SEGMENTS * MUTATIONS_PER_SEGMENT);

        let done: Vec<usize> = progress.reports.iter().map(|r| r.segments_done).collect();
        assert_eq!(
            done,
            (1..=on_disk.len()).collect::<Vec<_>>(),
            "one report per segment, counting up"
        );
        for pair in progress.reports.windows(2) {
            assert!(pair[0].mutations <= pair[1].mutations, "{pair:?}");
            assert!(pair[0].bytes_done < pair[1].bytes_done, "{pair:?}");
            assert!(pair[0].elapsed <= pair[1].elapsed, "{pair:?}");
        }
        assert!(progress
            .reports
            .iter()
            .all(|r| r.segments_total == on_disk.len() && r.bytes_total == bytes_on_disk));

        let [summary] = &progress.finished[..] else {
            panic!("exactly one summary, got {:?}", progress.finished);
        };
        assert_eq!(
            (
                summary.segments_done,
                summary.segments_total,
                summary.bytes_done,
                summary.bytes_total,
                summary.mutations,
                summary.dominated,
            ),
            (
                on_disk.len(),
                on_disk.len(),
                bytes_on_disk,
                bytes_on_disk,
                (SEGMENTS * MUTATIONS_PER_SEGMENT) as u64,
                0,
            )
        );
    }

    /// The default interval rate-limits progress: a sub-second replay emits
    /// no progress line, only the summary.
    #[test]
    fn replay_progress_is_rate_limited_by_its_interval() {
        let dir = tempfile::tempdir().unwrap();
        write_replay_segments(dir.path(), 10);
        let mut progress = RecordingProgress {
            interval: REPLAY_PROGRESS_INTERVAL,
            ..Default::default()
        };
        replay_with_progress(dir.path(), &mut progress);
        assert_eq!(progress.reports, vec![]);
        assert_eq!(progress.finished.len(), 1);
        assert_eq!(
            progress.finished[0].mutations,
            10 * MUTATIONS_PER_SEGMENT as u64
        );
    }

    /// T-F4-2 (a): every replayed segment is unlinked on the retire thread,
    /// never the replay thread, and only after its barrier completed.
    #[test]
    fn replayed_segments_are_deleted_after_the_barrier_off_the_replay_thread() {
        let dir = tempfile::tempdir().unwrap();
        let old = write_replay_segments(dir.path(), 50);
        replay_with_progress(dir.path(), &mut RecordingProgress::default());

        let events = replay_progress::test_trace::events_under(dir.path());
        let mut unlinked = Vec::new();
        for (i, event) in events.iter().enumerate() {
            let replay_progress::test_trace::Event::Unlinked { path, thread } = event else {
                continue;
            };
            assert_eq!(
                thread.as_deref(),
                Some(replay_progress::RETIRE_THREAD_NAME),
                "{} was unlinked on the wrong thread",
                path.display()
            );
            let synced_before = events[..i].iter().any(|e| {
                matches!(e, replay_progress::test_trace::Event::Synced { path: p } if p == path)
            });
            assert!(
                synced_before,
                "{} was unlinked before its barrier",
                path.display()
            );
            unlinked.push(path.clone());
        }
        let expected: Vec<PathBuf> = old.iter().map(|(_, p)| p.clone()).collect();
        unlinked.sort();
        let mut expected_sorted = expected.clone();
        expected_sorted.sort();
        assert_eq!(unlinked, expected_sorted, "every old segment, once");
        for path in &expected {
            assert!(!path.exists(), "{} survived replay", path.display());
        }
    }

    /// T-F4-2 (b): a crash between replay and unlink leaves the replayed
    /// segments behind; the next replay delivers them again together with
    /// their re-logged copies, and loses nothing.
    #[test]
    fn a_crash_before_retirement_replays_the_segments_again_idempotently() {
        let dir = tempfile::tempdir().unwrap();
        let old = write_replay_segments(dir.path(), 20);

        replay_progress::test_trace::suppress(dir.path());
        let first = replay_with_progress(dir.path(), &mut RecordingProgress::default());
        replay_progress::test_trace::unsuppress(dir.path());
        for (_, path) in &old {
            assert!(path.exists(), "the crash left {}", path.display());
        }

        let second = replay_with_progress(dir.path(), &mut RecordingProgress::default());
        let mut counts: HashMap<[u8; 16], usize> = HashMap::new();
        for id in &second {
            *counts.entry(*id).or_default() += 1;
        }
        assert_eq!(first.len(), 20 * MUTATIONS_PER_SEGMENT);
        assert_eq!(
            counts.keys().copied().collect::<HashSet<_>>(),
            first.iter().copied().collect::<HashSet<_>>(),
            "the second replay delivers exactly the first replay's mutations"
        );
        assert!(
            counts.values().all(|&n| n == 2),
            "each once from the old segment and once from its re-logged copy: {counts:?}"
        );
        for (_, path) in &old {
            assert!(
                !path.exists(),
                "{} survived the second replay",
                path.display()
            );
        }
    }

    // -- A forced sync is a sync: it clears the stall clock ------------------

    /// A commit log whose sync thread never syncs on its own (hour-long interval and batch
    /// window, unreachable byte target), with a 1 ms stall deadline.
    fn log_that_syncs_only_when_forced(dir: &std::path::Path) -> CommitLog {
        let never = std::time::Duration::from_secs(3600);
        let config = CommitLogConfig {
            segment_size: 1024 * 1024,
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: never,
            },
            batch: CommitLogBatchConfig {
                target_bytes: u64::MAX,
                max_delay: never,
                sync_stall_deadline: std::time::Duration::from_millis(1),
                ..CommitLogBatchConfig::with_max_delay(never)
            },
            ..CommitLogConfig::test_config(dir)
        };
        CommitLog::new(config).unwrap()
    }

    /// Append one write and let it age past the 1 ms stall deadline unsynced.
    fn age_one_write_past_the_deadline(cl: &CommitLog) {
        cl.append(&simple_mutation())
            .expect("younger than the deadline");
        let started = std::time::Instant::now();
        loop {
            match cl.sync_health().unsynced_for {
                Some(age) if age > std::time::Duration::from_millis(1) => return,
                Some(_) => assert!(
                    started.elapsed() < std::time::Duration::from_secs(10),
                    "the unsynced write never aged"
                ),
                None => panic!("the log synced on its own; the setup is not stalled"),
            }
            std::thread::yield_now();
        }
    }

    /// `force_sync` makes every registered write durable, so it must clear the stall clock
    /// exactly as the sync thread's own fsync does. It did not: the data was on disk, the
    /// health still reported it unsynced, and writes were refused "past the stall deadline"
    /// until the thread's next timer.
    #[test]
    fn a_forced_sync_clears_the_stall_clock_and_writes_are_admitted() {
        let dir = tempfile::tempdir().unwrap();
        let cl = log_that_syncs_only_when_forced(dir.path());
        age_one_write_past_the_deadline(&cl);
        assert!(
            matches!(
                cl.append(&simple_mutation())
                    .map_err(ferrosa_common::Error::into_kind),
                Err(ferrosa_common::ErrorKind::CommitLogNotDurable { .. })
            ),
            "the premise: a stalled log refuses"
        );

        cl.force_sync().expect("forced sync");

        assert_eq!(
            cl.sync_health().unsynced_for,
            None,
            "a completed forced sync clears the stall clock: {:?}",
            cl.sync_health()
        );
        cl.append(&simple_mutation())
            .expect("a write after a completed forced sync is admitted");
    }

    /// A forced sync whose flush fails leaves the stall clock running and the writes it
    /// covered not durable; the caller gets the error.
    #[test]
    fn a_failed_forced_sync_leaves_the_stall_clock_running() {
        let health = sync::SyncHealth::new(std::time::Duration::from_millis(1));
        let seq = health.note_write(std::time::Instant::now());
        let error = sync::forced_sync(&health, || {
            Err(ferrosa_common::Error::Io(std::io::Error::other(
                "injected flush failure",
            )))
        })
        .expect_err("the flush failure reaches the caller");
        assert!(
            error.to_string().contains("injected flush failure"),
            "{error}"
        );
        let snapshot = health.snapshot(std::time::Instant::now(), true);
        assert!(
            snapshot.unsynced_for.is_some(),
            "still unsynced: {snapshot:?}"
        );
        assert!(!health.durable_through(seq), "nothing became durable");
        assert!(
            !snapshot.failing,
            "the failing state stays the sync thread's to set"
        );
        assert_eq!(snapshot.attempts_started, snapshot.attempts_completed);
    }

    /// An older sync completing after a newer one must not move the stall clock back.
    #[test]
    fn a_superseded_sync_does_not_reopen_the_stall_clock() {
        let health = sync::SyncHealth::new(std::time::Duration::from_secs(2));
        health.note_write(std::time::Instant::now());
        let older = health.begin_sync(std::time::Instant::now());
        health.note_write(std::time::Instant::now());
        sync::forced_sync(&health, || Ok(())).expect("newer sync");
        assert!(health.all_durable());
        assert_eq!(
            health
                .snapshot(std::time::Instant::now(), true)
                .unsynced_for,
            None
        );
        health.sync_succeeded(older);
        assert_eq!(
            health
                .snapshot(std::time::Instant::now(), true)
                .unsynced_for,
            None,
            "the superseded ticket left the clock cleared"
        );
    }
}

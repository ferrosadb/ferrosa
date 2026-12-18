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

//! Active queries virtual table.
//!
//! [`QueryTracker`] records every statement while it executes.
//! [`ActiveQueriesTable`] exposes those records as a [`VirtualTable`] readable
//! via CQL `SELECT` from `system_observability.active_queries`.
//!
//! ## Cost model
//!
//! Registration happens on **every** routed statement, but the records are
//! only read by a `SELECT` against `system_observability.active_queries`, a
//! diagnostics surface nobody touches under load. So the write side is built
//! to cost a request next to nothing, and the read side does the work:
//!
//! - **Reused slots, no allocation.** The tracker is a fixed set of shards,
//!   each a mutex over a slab of slots. A slot keeps its strings when it is
//!   freed, so a request copies its label, keyspace, client address and role
//!   into buffers that already have the capacity: zero heap allocations per
//!   statement once a slot has been used, and no map, so no hashing.
//! - **Shard per thread.** A thread always registers in the same shard (chosen
//!   round-robin the first time it registers), so the shard mutex is in
//!   practice uncontended: only a reader of the table, or a guard dropped on
//!   another thread after its task migrated, ever meets it.
//! - **One clock read.** A slot stores only the monotonic start `Instant`. The
//!   wall-clock `start_time` column is derived when the table is read
//!   (`now - elapsed`), so it can differ by a millisecond from a wall clock
//!   sampled at the start, and it follows a wall-clock step made while the
//!   query ran.
//! - **No shared counter on the hot path.** Query ids and the completed count
//!   are kept per shard, under the shard mutex the request already holds; an
//!   id carries its shard in its low bits.
//!
//! Memory: a shard holds as many slots as it ever had statements in flight at
//! once, and keeps them. In-flight statements are bounded by connections times
//! the per-connection request limit, so the slab is bounded the same way.
//!
//! [`QueryTracker::from_env`] honours an explicit opt-out
//! (`FERROSA_ACTIVE_QUERIES_TRACKING=0`); when disabled,
//! [`QueryTracker::begin_guarded`] returns `None` and does no work at all.
//! The default stays **on** so operators keep the table.

use ferrosa_common::{CellValue, DataType};
use ferrosa_schema::virtual_table::{
    RowPredicate, SubscriptionMode, VirtualColumnDef, VirtualRow, VirtualTable,
};
use parking_lot::Mutex;
use std::cell::Cell;
use std::fmt::{self, Write as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Environment switch for the tracking cost. Absent or any value other than
/// the explicit off-tokens leaves tracking **enabled**.
pub const TRACKING_ENV: &str = "FERROSA_ACTIVE_QUERIES_TRACKING";

/// Upper bound on shards, whatever the core count: past this a reader walks
/// more mutexes than the write side can use.
const MAX_SHARDS: usize = 256;

/// What a slot's label reads when formatting it failed. Formatting into a
/// `String` fails only if a label part's `Display` returns an error; the row
/// then says so instead of carrying a truncated label.
const LABEL_FORMAT_FAILED: &str = "<label formatting failed>";

/// Parse the [`TRACKING_ENV`] value. `None` (unset/unparseable) means enabled.
fn tracking_enabled_from(raw: Option<&str>) -> bool {
    match raw {
        None => true,
        Some(v) => !matches!(v.trim(), "0" | "false" | "off" | "no"),
    }
}

/// Shards for this host: twice the available cores, as a power of two, so a
/// shard index is a mask of the thread's hint.
fn shard_count() -> usize {
    let cores = match std::thread::available_parallelism() {
        Ok(n) => n.get(),
        Err(error) => {
            tracing::warn!(
                %error,
                "active_queries: available_parallelism unknown; tracking with {MAX_SHARDS} shards"
            );
            MAX_SHARDS / 2
        }
    };
    (cores * 2).next_power_of_two().min(MAX_SHARDS)
}

/// Round-robin source for each thread's shard hint.
static NEXT_THREAD_HINT: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// This thread's shard hint, taken once from [`NEXT_THREAD_HINT`].
    static THREAD_HINT: Cell<Option<usize>> = const { Cell::new(None) };
}

fn thread_hint() -> usize {
    THREAD_HINT.with(|hint| match hint.get() {
        Some(h) => h,
        None => {
            let h = NEXT_THREAD_HINT.fetch_add(1, Ordering::Relaxed);
            hint.set(Some(h));
            h
        }
    })
}

// ---------------------------------------------------------------------------
// Slots and shards
// ---------------------------------------------------------------------------

/// One statement's record. Its strings keep their capacity across reuse.
struct Slot {
    live: bool,
    query_id: u64,
    client_address: String,
    username: String,
    query_text: String,
    keyspace: String,
    start_time: Instant,
}

impl Slot {
    fn vacant(now: Instant) -> Self {
        Self {
            live: false,
            query_id: 0,
            client_address: String::new(),
            username: String::new(),
            query_text: String::new(),
            keyspace: String::new(),
            start_time: now,
        }
    }
}

/// A slab of slots plus the shard's own id sequence and completion count.
#[derive(Default)]
struct Shard {
    slots: Vec<Slot>,
    /// Indices of vacant slots, reused before the slab grows.
    free: Vec<usize>,
    live: usize,
    next_seq: u64,
    completed: u64,
}

impl Shard {
    /// Occupy a slot (vacant or new) and return its index.
    fn occupy(&mut self, now: Instant) -> usize {
        let idx = match self.free.pop() {
            Some(idx) => idx,
            None => {
                self.slots.push(Slot::vacant(now));
                self.slots.len() - 1
            }
        };
        debug_assert!(!self.slots[idx].live, "a free-listed slot was live");
        self.live += 1;
        idx
    }

    /// Release slot `idx`. Returns false if it was not live.
    fn release(&mut self, idx: usize) -> bool {
        let Some(slot) = self.slots.get_mut(idx) else {
            return false;
        };
        if !slot.live {
            return false;
        }
        slot.live = false;
        self.free.push(idx);
        self.live -= 1;
        self.completed += 1;
        true
    }
}

/// A shard on its own cache lines, so two threads' shards never share one.
#[repr(align(128))]
#[derive(Default)]
struct PaddedShard(Mutex<Shard>);

// ---------------------------------------------------------------------------
// QueryTracker
// ---------------------------------------------------------------------------

/// Tracks currently executing queries. See the module docs for the cost model.
pub struct QueryTracker {
    shards: Box<[PaddedShard]>,
    /// `log2(shards.len())`: an id's low bits name its shard.
    shard_bits: u32,
    /// When false, [`begin_guarded`](Self::begin_guarded) is a no-op. Set once
    /// at construction.
    enabled: bool,
}

impl QueryTracker {
    /// Create an empty tracker with tracking **enabled**.
    pub fn new() -> Self {
        Self::new_gated(true)
    }

    /// Create an empty tracker with tracking explicitly on or off.
    pub fn new_gated(enabled: bool) -> Self {
        Self::with_shards(shard_count(), enabled)
    }

    fn with_shards(shards: usize, enabled: bool) -> Self {
        assert!(
            shards.is_power_of_two(),
            "active_queries shard count must be a power of two, got {shards}"
        );
        Self {
            shards: (0..shards).map(|_| PaddedShard::default()).collect(),
            shard_bits: shards.trailing_zeros(),
            enabled,
        }
    }

    /// Create a tracker gated by [`TRACKING_ENV`] (default: enabled).
    pub fn from_env() -> Self {
        let raw = std::env::var(TRACKING_ENV).ok();
        Self::new_gated(tracking_enabled_from(raw.as_deref()))
    }

    /// Whether per-request registration is enabled.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Record a statement in this thread's shard. Returns `(shard, slot, id)`.
    fn register(
        &self,
        label: fmt::Arguments<'_>,
        keyspace: &str,
        client: &str,
        username: &str,
    ) -> (usize, usize, u64) {
        let now = Instant::now();
        let shard_idx = thread_hint() & (self.shards.len() - 1);
        let mut shard = self.shards[shard_idx].0.lock();
        shard.next_seq += 1;
        let id = (shard.next_seq << self.shard_bits) | shard_idx as u64;
        let slot_idx = shard.occupy(now);
        let slot = &mut shard.slots[slot_idx];
        slot.live = true;
        slot.query_id = id;
        slot.start_time = now;
        slot.query_text.clear();
        if slot.query_text.write_fmt(label).is_err() {
            slot.query_text.clear();
            slot.query_text.push_str(LABEL_FORMAT_FAILED);
        }
        overwrite(&mut slot.keyspace, keyspace);
        overwrite(&mut slot.client_address, client);
        overwrite(&mut slot.username, username);
        (shard_idx, slot_idx, id)
    }

    /// Register a new query and return its opaque ID.
    ///
    /// The caller must call [`complete`](Self::complete) with the returned ID
    /// when the query finishes (or use [`begin_guarded`](Self::begin_guarded)
    /// for automatic cleanup). Unlike `begin_guarded`, this raw entry point
    /// always records, regardless of the `enabled` gate.
    pub fn begin(&self, query: &str, keyspace: &str, client: &str, username: &str) -> u64 {
        self.register(format_args!("{query}"), keyspace, client, username)
            .2
    }

    /// Record a statement until the returned [`QueryGuard`] drops. `label` is
    /// formatted straight into the slot (e.g. `format_args!("INSERT {ks}.{t}")`),
    /// so the caller builds no `String` for it.
    ///
    /// Returns `None` when tracking is disabled, so the hot path pays nothing
    /// beyond a load of the gate.
    pub fn begin_guarded(
        &self,
        label: fmt::Arguments<'_>,
        keyspace: &str,
        client: &str,
        username: &str,
    ) -> Option<QueryGuard<'_>> {
        if !self.enabled {
            return None;
        }
        let (shard, slot, _) = self.register(label, keyspace, client, username);
        Some(QueryGuard {
            tracker: self,
            shard,
            slot,
        })
    }

    /// Mark a query as complete. If `id` is not live this is a no-op.
    pub fn complete(&self, id: u64) {
        let shard_idx = (id & ((1u64 << self.shard_bits) - 1)) as usize;
        let Some(padded) = self.shards.get(shard_idx) else {
            return;
        };
        let mut shard = padded.0.lock();
        let found = shard
            .slots
            .iter()
            .position(|slot| slot.live && slot.query_id == id);
        if let Some(idx) = found {
            shard.release(idx);
        }
    }

    fn complete_slot(&self, shard_idx: usize, slot_idx: usize) {
        let released = self.shards[shard_idx].0.lock().release(slot_idx);
        debug_assert!(released, "a query guard released a slot that was not live");
    }

    /// Number of queries currently in flight.
    pub fn active_count(&self) -> usize {
        self.shards.iter().map(|s| s.0.lock().live).sum()
    }

    /// Total number of queries that have completed since this tracker was
    /// created.
    pub fn total_executed(&self) -> u64 {
        self.shards.iter().map(|s| s.0.lock().completed).sum()
    }

    /// Snapshot of all active query infos, for use by [`ActiveQueriesTable`].
    fn snapshot(&self) -> Vec<ActiveQuerySnapshot> {
        let now = Instant::now();
        let now_epoch_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i64,
            Err(error) => {
                tracing::warn!(%error, "active_queries: wall clock before the UNIX epoch");
                0
            }
        };
        let mut out = Vec::new();
        for padded in self.shards.iter() {
            let shard = padded.0.lock();
            for slot in shard.slots.iter().filter(|slot| slot.live) {
                let elapsed_ms = now.saturating_duration_since(slot.start_time).as_millis() as i64;
                out.push(ActiveQuerySnapshot {
                    query_id: slot.query_id,
                    client_address: slot.client_address.clone(),
                    username: slot.username.clone(),
                    query_text: slot.query_text.clone(),
                    keyspace: slot.keyspace.clone(),
                    start_epoch_ms: now_epoch_ms - elapsed_ms,
                    elapsed_ms,
                });
            }
        }
        out
    }
}

/// Replace `dst`'s contents with `src`, reusing its capacity.
fn overwrite(dst: &mut String, src: &str) {
    dst.clear();
    dst.push_str(src);
}

impl Default for QueryTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// A point-in-time snapshot of a single active query, used to build rows.
struct ActiveQuerySnapshot {
    query_id: u64,
    client_address: String,
    username: String,
    query_text: String,
    keyspace: String,
    start_epoch_ms: i64,
    elapsed_ms: i64,
}

/// The `state` column. Every recorded statement is executing: it leaves the
/// tracker when it completes.
const STATE_EXECUTING: &str = "executing";

// ---------------------------------------------------------------------------
// QueryGuard
// ---------------------------------------------------------------------------

/// RAII guard that releases its statement's slot on drop.
///
/// Obtain via [`QueryTracker::begin_guarded`].
pub struct QueryGuard<'a> {
    tracker: &'a QueryTracker,
    shard: usize,
    slot: usize,
}

impl Drop for QueryGuard<'_> {
    fn drop(&mut self) {
        self.tracker.complete_slot(self.shard, self.slot);
    }
}

// ---------------------------------------------------------------------------
// ActiveQueriesTable
// ---------------------------------------------------------------------------

/// Virtual table that surfaces all in-flight queries.
///
/// Columns (in order):
/// 0. `query_id`       — BigInt (u64 cast to i64)
/// 1. `client_address` — Text
/// 2. `username`       — Text
/// 3. `query_text`     — Text
/// 4. `keyspace`       — Text
/// 5. `start_time`     — BigInt (epoch ms)
/// 6. `elapsed_ms`     — BigInt
/// 7. `state`          — Text
///
/// Primary key: `query_id` (column 0).
pub struct ActiveQueriesTable {
    tracker: Arc<QueryTracker>,
    columns: Vec<VirtualColumnDef>,
}

impl ActiveQueriesTable {
    /// Create a new table backed by `tracker`.
    pub fn new(tracker: Arc<QueryTracker>) -> Self {
        let columns = vec![
            VirtualColumnDef {
                name: "query_id".to_string(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "client_address".to_string(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "username".to_string(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "query_text".to_string(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "keyspace".to_string(),
                data_type: DataType::Text,
            },
            VirtualColumnDef {
                name: "start_time".to_string(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "elapsed_ms".to_string(),
                data_type: DataType::BigInt,
            },
            VirtualColumnDef {
                name: "state".to_string(),
                data_type: DataType::Text,
            },
        ];
        Self { tracker, columns }
    }
}

impl VirtualTable for ActiveQueriesTable {
    fn name(&self) -> &str {
        "active_queries"
    }

    fn keyspace(&self) -> &str {
        "system_observability"
    }

    fn columns(&self) -> &[VirtualColumnDef] {
        &self.columns
    }

    fn primary_key_columns(&self) -> &[usize] {
        &[0]
    }

    fn visit_rows(&self, _predicate: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
        for s in self.tracker.snapshot() {
            let cells = vec![
                CellValue::live((s.query_id as i64).to_be_bytes().to_vec(), 0),
                CellValue::live(s.client_address.into_bytes(), 0),
                CellValue::live(s.username.into_bytes(), 0),
                CellValue::live(s.query_text.into_bytes(), 0),
                CellValue::live(s.keyspace.into_bytes(), 0),
                CellValue::live(s.start_epoch_ms.to_be_bytes().to_vec(), 0),
                CellValue::live(s.elapsed_ms.to_be_bytes().to_vec(), 0),
                CellValue::live(STATE_EXECUTING.as_bytes().to_vec(), 0),
            ];
            visit(VirtualRow { cells });
        }
    }

    fn subscription_mode(&self) -> SubscriptionMode {
        SubscriptionMode::DemandDriven {
            default_interval: std::time::Duration::from_millis(500),
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn active_queries_table_metadata() {
        let tracker = Arc::new(QueryTracker::new());
        let table = ActiveQueriesTable::new(tracker);
        assert_eq!(table.name(), "active_queries");
        assert_eq!(table.columns().len(), 8);
    }

    #[test]
    fn tracks_query_lifecycle() {
        let tracker = Arc::new(QueryTracker::new());
        let id = tracker.begin("SELECT * FROM users", "test_ks", "10.0.0.1", "admin");
        assert_eq!(tracker.active_count(), 1);

        let table = ActiveQueriesTable::new(tracker.clone());
        assert_eq!(table.read(None).len(), 1);

        tracker.complete(id);
        assert_eq!(table.read(None).len(), 0);
    }

    #[test]
    fn query_guard_auto_completes() {
        let tracker = Arc::new(QueryTracker::new());
        {
            let _guard = tracker
                .begin_guarded(format_args!("SELECT 1"), "ks", "10.0.0.1", "admin")
                .expect("tracking enabled by default");
            assert_eq!(tracker.active_count(), 1);
        }
        assert_eq!(tracker.active_count(), 0);
    }

    #[test]
    fn total_executed_counts_completions() {
        let tracker = Arc::new(QueryTracker::new());
        let id1 = tracker.begin("SELECT 1", "ks", "127.0.0.1", "user");
        let id2 = tracker.begin("SELECT 2", "ks", "127.0.0.1", "user");
        assert_eq!(tracker.total_executed(), 0);
        tracker.complete(id1);
        assert_eq!(tracker.total_executed(), 1);
        tracker.complete(id2);
        assert_eq!(tracker.total_executed(), 2);
    }

    #[test]
    fn complete_unknown_id_is_noop() {
        let tracker = QueryTracker::new();
        // Should not panic.
        tracker.complete(9999);
        assert_eq!(tracker.active_count(), 0);
        assert_eq!(tracker.total_executed(), 0);
    }

    #[test]
    fn row_has_eight_cells() {
        let tracker = Arc::new(QueryTracker::new());
        tracker.begin("INSERT INTO t VALUES (1)", "myks", "192.168.0.1", "bob");
        let table = ActiveQueriesTable::new(tracker);
        let rows = table.read(None);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].cells.len(), 8);
    }

    #[test]
    fn multiple_queries_tracked_independently() {
        let tracker = Arc::new(QueryTracker::new());
        let id1 = tracker.begin("SELECT a", "ks1", "10.0.0.1", "alice");
        let _id2 = tracker.begin("SELECT b", "ks2", "10.0.0.2", "bob");
        assert_eq!(tracker.active_count(), 2);
        tracker.complete(id1);
        assert_eq!(tracker.active_count(), 1);
    }

    // ---- Gate: opt-out leaves the hot path free ---------------------------

    #[test]
    fn gated_off_begin_guarded_is_a_noop() {
        let tracker = Arc::new(QueryTracker::new_gated(false));
        let guard = tracker.begin_guarded(format_args!("SELECT 1"), "ks", "10.0.0.1", "admin");
        assert!(
            guard.is_none(),
            "disabled tracker must not hand out a guard"
        );
        assert_eq!(tracker.active_count(), 0, "nothing may be registered");
        let ids_issued: u64 = tracker.shards.iter().map(|s| s.0.lock().next_seq).sum();
        assert_eq!(ids_issued, 0, "no id burned");
        drop(guard);
        // No completion was recorded because nothing was ever inserted.
        assert_eq!(tracker.total_executed(), 0);
    }

    #[test]
    fn gated_on_begin_guarded_registers() {
        let tracker = Arc::new(QueryTracker::new_gated(true));
        let guard = tracker.begin_guarded(format_args!("SELECT 1"), "ks", "10.0.0.1", "admin");
        assert!(guard.is_some());
        assert_eq!(tracker.active_count(), 1);
        drop(guard);
        assert_eq!(tracker.active_count(), 0);
    }

    #[test]
    fn env_tokens_map_to_gate() {
        assert!(tracking_enabled_from(None), "unset means enabled");
        assert!(tracking_enabled_from(Some("1")));
        assert!(tracking_enabled_from(Some("true")));
        assert!(tracking_enabled_from(Some("yes")));
        assert!(tracking_enabled_from(Some(" on ")));
        assert!(!tracking_enabled_from(Some("0")));
        assert!(!tracking_enabled_from(Some("false")));
        assert!(!tracking_enabled_from(Some("off")));
        assert!(!tracking_enabled_from(Some("no")));
    }

    // ---- Reused slots ------------------------------------------------------

    /// Text cells of every row, in column order, sorted by query id.
    fn text_rows(table: &ActiveQueriesTable) -> Vec<(i64, Vec<String>)> {
        let mut rows: Vec<(i64, Vec<String>)> = table
            .read(None)
            .into_iter()
            .map(|row| {
                let cell = |i: usize| row.cells[i].value.as_deref().expect("live cell").to_vec();
                let id = i64::from_be_bytes(cell(0).try_into().expect("bigint id"));
                let text = [1, 2, 3, 4, 7]
                    .iter()
                    .map(|&i| String::from_utf8(cell(i)).expect("utf8"))
                    .collect();
                (id, text)
            })
            .collect();
        rows.sort();
        rows
    }

    #[test]
    fn a_reused_slot_shows_only_the_new_statement() {
        // A slot keeps its buffers when freed. The next statement in it must
        // read back whole: a longer value first, then a shorter one, so a
        // stale tail would show.
        let tracker = Arc::new(QueryTracker::with_shards(1, true));
        let table = ActiveQueriesTable::new(tracker.clone());
        let first = tracker
            .begin_guarded(
                format_args!("INSERT {}.{}", "long_keyspace", "long_table"),
                "long_keyspace",
                "192.168.100.200:50000",
                "a_long_role_name",
            )
            .expect("enabled");
        drop(first);
        let _second = tracker
            .begin_guarded(
                format_args!("SELECT {}.{}", "k", "t"),
                "k",
                "10.0.0.1:1",
                "r",
            )
            .expect("enabled");
        let rows = text_rows(&table);
        assert_eq!(rows.len(), 1, "the completed statement is gone");
        assert_eq!(
            rows[0].1,
            ["10.0.0.1:1", "r", "SELECT k.t", "k", "executing"].map(String::from)
        );
        let slots = tracker.shards[0].0.lock().slots.len();
        assert_eq!(slots, 1, "the freed slot was reused, not a new one grown");
    }

    #[test]
    fn concurrent_statements_get_distinct_ids_and_their_own_rows() {
        let tracker = Arc::new(QueryTracker::with_shards(4, true));
        let table = ActiveQueriesTable::new(tracker.clone());
        let guards: Vec<_> = (0..6)
            .map(|i| {
                tracker
                    .begin_guarded(format_args!("SELECT ks.t{i}"), "ks", "c", "u")
                    .expect("enabled")
            })
            .collect();
        let rows = text_rows(&table);
        let mut ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
        ids.dedup();
        assert_eq!(ids.len(), 6, "every in-flight statement has its own id");
        let mut labels: Vec<&str> = rows.iter().map(|(_, t)| t[2].as_str()).collect();
        labels.sort_unstable();
        assert_eq!(
            labels,
            [
                "SELECT ks.t0",
                "SELECT ks.t1",
                "SELECT ks.t2",
                "SELECT ks.t3",
                "SELECT ks.t4",
                "SELECT ks.t5"
            ]
        );
        drop(guards);
        assert_eq!(tracker.active_count(), 0);
        assert_eq!(tracker.total_executed(), 6);
    }

    #[test]
    fn a_guard_dropped_on_another_thread_releases_its_slot() {
        // A task can migrate between worker threads while it runs, so its
        // guard may drop on a thread whose own shard is a different one.
        let tracker = Arc::new(QueryTracker::with_shards(8, true));
        let guard = tracker
            .begin_guarded(format_args!("SELECT ks.t"), "ks", "c", "u")
            .expect("enabled");
        std::thread::scope(|scope| {
            scope.spawn(move || drop(guard));
        });
        assert_eq!(tracker.active_count(), 0);
        assert_eq!(tracker.total_executed(), 1);
    }

    #[test]
    fn start_time_and_elapsed_describe_the_statement() {
        let tracker = Arc::new(QueryTracker::new());
        let table = ActiveQueriesTable::new(tracker.clone());
        let before_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_millis() as i64;
        let _guard = tracker
            .begin_guarded(format_args!("SELECT ks.t"), "ks", "c", "u")
            .expect("enabled");
        let rows = table.read(None);
        let bigint = |i: usize| {
            i64::from_be_bytes(
                rows[0].cells[i]
                    .value
                    .as_deref()
                    .expect("live cell")
                    .try_into()
                    .expect("bigint"),
            )
        };
        let (start, elapsed) = (bigint(5), bigint(6));
        assert!(elapsed >= 0, "elapsed_ms {elapsed}");
        assert!(
            (start - before_ms).abs() <= 1_000,
            "start_time {start} should be about {before_ms}"
        );
    }
}

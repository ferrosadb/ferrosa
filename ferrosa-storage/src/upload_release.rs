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

//! When a node with an object store may let go of local recovery material.
//!
//! An SSTable is published without being read back, so on a node with an
//! object store the first check of its stored bytes is the upload, which
//! compares every chunk with the writer's checksum as it reads the file. Until
//! that upload has completed, the commit-log segments that hold the same
//! mutations (and, for a compaction output, its input SSTables) are the only
//! other copy on this node. [`ReleaseLedger`] records what each flush is
//! waiting on and says when its commit-log position may be released.
//!
//! The wait is bounded. When the object store is down
//! ([`RetentionConfig::down_after_failures`] consecutive failed sync passes)
//! or the oldest unverified flush is older than [`RetentionConfig::cap`], the
//! node is *degraded*: it behaves exactly like a node with no object store.
//! Commit-log positions are released on the local fsync, compaction inputs
//! are retired at once, and the background scrub runs. Uploads keep being
//! attempted and the node leaves degraded mode once they have caught up.
//!
//! This module holds no I/O. The engine calls it and acts on what it returns.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::time::Duration;

use crate::commitlog::CommitLogPosition;
use crate::TableId;

/// `[storage] upload_retention_cap_secs`: how long a flushed SSTable may wait
/// for its verified upload before the node stops holding commit-log segments
/// and compaction inputs for it.
pub const RETENTION_CAP_ENV: &str = "FERROSA_UPLOAD_RETENTION_CAP_SECS";
/// `[storage] object_store_down_after_failures`: consecutive failed sync
/// passes after which the object store is treated as down.
pub const DOWN_AFTER_FAILURES_ENV: &str = "FERROSA_OBJECT_STORE_DOWN_AFTER_FAILURES";

/// Default retention cap: 30 minutes.
pub const DEFAULT_RETENTION_CAP: Duration = Duration::from_secs(30 * 60);
/// Default: three consecutive failed sync passes mean "down".
pub const DEFAULT_DOWN_AFTER_FAILURES: u32 = 3;
const MAX_RETENTION_CAP_SECS: u64 = 7 * 24 * 60 * 60;
const MAX_DOWN_AFTER_FAILURES: u32 = 1_000;

/// The two retention settings, both from `ferrosa.toml`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionConfig {
    /// Longest wait for a verified upload before degrading.
    pub cap: Duration,
    /// Consecutive failed sync passes that mean the object store is down.
    pub down_after_failures: u32,
}

impl Default for RetentionConfig {
    fn default() -> Self {
        Self {
            cap: DEFAULT_RETENTION_CAP,
            down_after_failures: DEFAULT_DOWN_AFTER_FAILURES,
        }
    }
}

impl RetentionConfig {
    /// The settings from their raw text; unset values take the defaults.
    ///
    /// # Errors
    /// A value that does not parse or is out of range (the cap is 1 second
    /// to 7 days, the failure count 1 to 1000).
    pub fn resolve(cap_secs: Option<&str>, down_after: Option<&str>) -> Result<Self, String> {
        let cap_secs = ferrosa_common::tunable::resolve_num_in(
            RETENTION_CAP_ENV,
            cap_secs,
            DEFAULT_RETENTION_CAP.as_secs(),
            1,
            MAX_RETENTION_CAP_SECS,
        )?;
        let down_after_failures = ferrosa_common::tunable::resolve_num_in(
            DOWN_AFTER_FAILURES_ENV,
            down_after,
            DEFAULT_DOWN_AFTER_FAILURES,
            1,
            MAX_DOWN_AFTER_FAILURES,
        )?;
        Ok(Self {
            cap: Duration::from_secs(cap_secs),
            down_after_failures,
        })
    }

    /// The settings from the process environment (bridged from `ferrosa.toml`).
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn from_env() -> Result<Self, String> {
        use ferrosa_common::tunable::env_text;
        Self::resolve(
            env_text(RETENTION_CAP_ENV)?.as_deref(),
            env_text(DOWN_AFTER_FAILURES_ENV)?.as_deref(),
        )
    }
}

/// Why the node is degraded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DegradedReason {
    /// The object store failed this many sync passes in a row.
    ObjectStoreDown { consecutive_failures: u32 },
    /// The oldest flush still waiting for its verified upload is this old.
    RetentionCapExceeded { oldest: Duration },
}

impl std::fmt::Display for DegradedReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ObjectStoreDown {
                consecutive_failures,
            } => write!(
                f,
                "object store unreachable for {consecutive_failures} consecutive sync passes"
            ),
            Self::RetentionCapExceeded { oldest } => write!(
                f,
                "oldest SSTable waiting for a verified upload is {}s old",
                oldest.as_secs()
            ),
        }
    }
}

/// A change of mode reported by [`ReleaseLedger::evaluate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModeChange {
    /// Healthy to degraded.
    Entered(DegradedReason),
    /// Degraded to healthy: uploads have caught up.
    Left,
}

/// One flush whose SSTables have not all been uploaded and verified.
#[derive(Debug, Clone)]
struct PendingFlush {
    /// The table's commit-log position covered by this flush.
    position: CommitLogPosition,
    /// Generations that must be uploaded before the position is released.
    waiting_on: BTreeSet<String>,
    /// When the flush completed, on the ledger's clock.
    flushed_at: Duration,
    /// The commit-log position was already released (degraded mode). The
    /// entry stays so the upload backlog is still measured.
    released: bool,
}

/// What each table's flushes are waiting on, and the object store's health.
#[derive(Debug)]
pub struct ReleaseLedger {
    config: RetentionConfig,
    pending: HashMap<TableId, VecDeque<PendingFlush>>,
    /// Generations whose stored bytes failed a checksum at upload. Their
    /// flush is never released by degraded mode: the commit log is the copy
    /// that can rebuild them.
    corrupt: HashMap<TableId, BTreeSet<String>>,
    consecutive_failures: u32,
    degraded: Option<DegradedReason>,
}

impl ReleaseLedger {
    pub fn new(config: RetentionConfig) -> Self {
        Self {
            config,
            pending: HashMap::new(),
            corrupt: HashMap::new(),
            consecutive_failures: 0,
            degraded: None,
        }
    }

    /// Whether the node is currently behaving like one with no object store.
    pub fn degraded(&self) -> Option<DegradedReason> {
        self.degraded
    }

    /// Record a completed flush of `table` covering `position`, whose data is
    /// in `waiting_on` (every local generation of the table not yet known to
    /// be uploaded).
    ///
    /// Returns the position to release now: `Some` when nothing is waiting or
    /// the node is degraded, `None` when the commit log must be held.
    pub fn record_flush(
        &mut self,
        table: &TableId,
        position: CommitLogPosition,
        waiting_on: BTreeSet<String>,
        now: Duration,
    ) -> Option<CommitLogPosition> {
        let blocked = self.blocked_by_corruption(table, &waiting_on);
        let queue = self.pending.entry(table.clone()).or_default();
        if waiting_on.is_empty() && queue.is_empty() {
            return Some(position);
        }
        let released = self.degraded.is_some() && !blocked && queue.iter().all(|e| e.released);
        queue.push_back(PendingFlush {
            position,
            waiting_on,
            flushed_at: now,
            released,
        });
        released.then_some(position)
    }

    fn blocked_by_corruption(&self, table: &TableId, waiting_on: &BTreeSet<String>) -> bool {
        self.corrupt
            .get(table)
            .is_some_and(|corrupt| !corrupt.is_disjoint(waiting_on))
    }

    /// Generation `gen` of `table` is uploaded and verified.
    ///
    /// Returns the commit-log position that became releasable, if any: the
    /// highest position among the table's leading flushes that now wait on
    /// nothing and had not been released already.
    pub fn mark_uploaded(&mut self, table: &TableId, gen: &str) -> Option<CommitLogPosition> {
        if let Some(corrupt) = self.corrupt.get_mut(table) {
            corrupt.remove(gen);
        }
        let queue = self.pending.get_mut(table)?;
        for entry in queue.iter_mut() {
            entry.waiting_on.remove(gen);
        }
        let mut release = None;
        while queue.front().is_some_and(|e| e.waiting_on.is_empty()) {
            let entry = queue.pop_front().expect("front checked");
            if !entry.released {
                release = Some(entry.position);
            }
        }
        if queue.is_empty() {
            self.pending.remove(table);
        }
        release
    }

    /// A compaction replaced `inputs` with `output`: every flush that was
    /// waiting on an input now waits on the output instead.
    pub fn mark_superseded(&mut self, table: &TableId, inputs: &[String], output: &str) {
        let Some(queue) = self.pending.get_mut(table) else {
            return;
        };
        for entry in queue.iter_mut() {
            let before = entry.waiting_on.len();
            entry.waiting_on.retain(|gen| !inputs.contains(gen));
            if entry.waiting_on.len() != before {
                entry.waiting_on.insert(output.to_string());
            }
        }
    }

    /// Generation `gen` of `table` failed a checksum at upload. The flushes
    /// waiting on it keep their commit-log position through degraded mode.
    pub fn mark_corrupt(&mut self, table: &TableId, gen: &str) {
        self.corrupt
            .entry(table.clone())
            .or_default()
            .insert(gen.to_string());
    }

    /// Generation `gen` of `table` no longer needs an upload (its quarantine
    /// was resolved by repair, or it left the table): stop waiting on it.
    pub fn forget_generation(&mut self, table: &TableId, gen: &str) -> Option<CommitLogPosition> {
        self.mark_uploaded(table, gen)
    }

    /// The table was dropped: nothing of it is waited on any more.
    pub fn forget_table(&mut self, table: &TableId) {
        self.pending.remove(table);
        self.corrupt.remove(table);
    }

    /// Whether any flush of `table` is still waiting on `gen`.
    pub fn is_waiting_on(&self, table: &TableId, gen: &str) -> bool {
        self.pending
            .get(table)
            .is_some_and(|queue| queue.iter().any(|e| e.waiting_on.contains(gen)))
    }

    /// Every generation of `table` some flush still waits on.
    pub fn waiting_generations(&self, table: &TableId) -> BTreeSet<String> {
        self.pending
            .get(table)
            .into_iter()
            .flatten()
            .flat_map(|entry| entry.waiting_on.iter().cloned())
            .collect()
    }

    /// Whether `table` has a flush whose commit-log position is still held.
    /// While it does, another flush of the table releases nothing.
    pub fn holds_commit_log(&self, table: &TableId) -> bool {
        self.pending
            .get(table)
            .is_some_and(|queue| queue.iter().any(|entry| !entry.released))
    }

    /// Tables with at least one flush still waiting.
    pub fn waiting_tables(&self) -> Vec<TableId> {
        self.pending.keys().cloned().collect()
    }

    /// Flushes still waiting for a verified upload, across all tables.
    pub fn pending_flushes(&self) -> usize {
        self.pending.values().map(VecDeque::len).sum()
    }

    /// Flushes whose commit-log position is held because a generation they
    /// wait on failed a checksum.
    pub fn held_for_corruption(&self) -> usize {
        self.pending
            .iter()
            .map(|(table, queue)| {
                queue
                    .iter()
                    .filter(|e| !e.released && self.blocked_by_corruption(table, &e.waiting_on))
                    .count()
            })
            .sum()
    }

    /// Age of the oldest flush still waiting, ignoring flushes held for
    /// corruption (no upload will ever complete those; repair resolves them).
    pub fn oldest_pending_age(&self, now: Duration) -> Option<Duration> {
        self.pending
            .iter()
            .flat_map(|(table, queue)| {
                queue
                    .iter()
                    .filter(|e| !self.blocked_by_corruption(table, &e.waiting_on))
                    .map(|e| now.saturating_sub(e.flushed_at))
            })
            .max()
    }

    /// Record the outcome of one sync pass against the object store.
    pub fn note_sync_outcome(&mut self, succeeded: bool) {
        if succeeded {
            self.consecutive_failures = 0;
        } else {
            self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        }
    }

    /// Recompute the mode. Returns the change, if the mode changed.
    pub fn evaluate(&mut self, now: Duration) -> Option<ModeChange> {
        let reason = if self.consecutive_failures >= self.config.down_after_failures {
            Some(DegradedReason::ObjectStoreDown {
                consecutive_failures: self.consecutive_failures,
            })
        } else {
            self.oldest_pending_age(now)
                .filter(|oldest| *oldest > self.config.cap)
                .map(|oldest| DegradedReason::RetentionCapExceeded { oldest })
        };
        let was = self.degraded.is_some();
        self.degraded = reason;
        match (was, reason) {
            (false, Some(reason)) => Some(ModeChange::Entered(reason)),
            (true, None) => Some(ModeChange::Left),
            _ => None,
        }
    }

    /// Positions to release because the node is degraded: for each table, the
    /// highest position among its leading flushes that are not held for
    /// corruption. Those flushes are marked released and stay in the ledger
    /// until their upload completes.
    pub fn release_for_degraded(&mut self) -> Vec<(TableId, CommitLogPosition)> {
        if self.degraded.is_none() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let corrupt = &self.corrupt;
        for (table, queue) in &mut self.pending {
            let table_corrupt = corrupt.get(table);
            let mut release = None;
            for entry in queue.iter_mut() {
                let blocked = table_corrupt.is_some_and(|c| !c.is_disjoint(&entry.waiting_on));
                if blocked {
                    break;
                }
                if !entry.released {
                    entry.released = true;
                    release = Some(entry.position);
                }
            }
            if let Some(position) = release {
                out.push((table.clone(), position));
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table() -> TableId {
        TableId::new("ks", "t")
    }
    fn pos(segment_id: u64) -> CommitLogPosition {
        CommitLogPosition {
            segment_id,
            offset: 0,
        }
    }
    fn gens(ids: &[&str]) -> BTreeSet<String> {
        ids.iter().map(|id| (*id).to_string()).collect()
    }
    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }
    fn ledger() -> ReleaseLedger {
        ReleaseLedger::new(RetentionConfig::default())
    }

    #[test]
    fn defaults_are_thirty_minutes_and_three_failures() {
        let config = RetentionConfig::resolve(None, None).unwrap();
        assert_eq!(config.cap, Duration::from_secs(1800));
        assert_eq!(config.down_after_failures, 3);
        assert_eq!(config, RetentionConfig::default());
    }

    #[test]
    fn settings_are_read_and_malformed_values_fail_loud() {
        let config = RetentionConfig::resolve(Some("90"), Some("5")).unwrap();
        assert_eq!((config.cap, config.down_after_failures), (secs(90), 5));
        for (cap, down, name) in [
            (Some("soon"), None, RETENTION_CAP_ENV),
            (Some("0"), None, RETENTION_CAP_ENV),
            (None, Some("0"), DOWN_AFTER_FAILURES_ENV),
            (None, Some("-1"), DOWN_AFTER_FAILURES_ENV),
        ] {
            let error = RetentionConfig::resolve(cap, down).unwrap_err();
            assert!(error.contains(name), "{error} must name {name}");
        }
    }

    #[test]
    fn a_flush_is_held_until_every_generation_it_waits_on_is_uploaded() {
        let mut ledger = ledger();
        assert_eq!(
            ledger.record_flush(&table(), pos(7), gens(&["10", "11"]), secs(0)),
            None,
            "the commit log is held while uploads are outstanding"
        );
        assert_eq!(ledger.mark_uploaded(&table(), "10"), None);
        assert!(ledger.is_waiting_on(&table(), "11"));
        assert_eq!(ledger.mark_uploaded(&table(), "11"), Some(pos(7)));
        assert_eq!(ledger.pending_flushes(), 0);
    }

    #[test]
    fn a_flush_with_nothing_to_upload_releases_at_once() {
        let mut ledger = ledger();
        assert_eq!(
            ledger.record_flush(&table(), pos(3), gens(&[]), secs(0)),
            Some(pos(3))
        );
        assert_eq!(ledger.pending_flushes(), 0);
    }

    #[test]
    fn positions_release_in_order_and_never_past_an_unfinished_flush() {
        let mut ledger = ledger();
        ledger.record_flush(&table(), pos(1), gens(&["10"]), secs(0));
        ledger.record_flush(&table(), pos(2), gens(&["10", "11"]), secs(1));
        // The later flush's own SSTable finishes first: nothing is released,
        // because position 2 covers position 1 and "10" is not uploaded.
        assert_eq!(ledger.mark_uploaded(&table(), "11"), None);
        assert_eq!(ledger.mark_uploaded(&table(), "10"), Some(pos(2)));
    }

    #[test]
    fn a_compaction_output_takes_over_what_its_inputs_were_holding() {
        let mut ledger = ledger();
        ledger.record_flush(&table(), pos(4), gens(&["10", "11"]), secs(0));
        ledger.mark_superseded(&table(), &["10".into(), "11".into()], "20");
        assert!(!ledger.is_waiting_on(&table(), "10"));
        assert!(ledger.is_waiting_on(&table(), "20"));
        // An input upload that completes late releases nothing.
        assert_eq!(ledger.mark_uploaded(&table(), "10"), None);
        assert_eq!(ledger.mark_uploaded(&table(), "20"), Some(pos(4)));
    }

    #[test]
    fn three_failed_sync_passes_mean_down_and_one_success_means_up() {
        let mut ledger = ledger();
        ledger.record_flush(&table(), pos(1), gens(&["10"]), secs(0));
        ledger.note_sync_outcome(false);
        ledger.note_sync_outcome(false);
        assert_eq!(ledger.evaluate(secs(1)), None, "two failures are not down");
        ledger.note_sync_outcome(false);
        assert_eq!(
            ledger.evaluate(secs(2)),
            Some(ModeChange::Entered(DegradedReason::ObjectStoreDown {
                consecutive_failures: 3
            }))
        );
        assert_eq!(ledger.evaluate(secs(3)), None, "the edge is reported once");
        assert_eq!(
            ledger.release_for_degraded(),
            vec![(table(), pos(1))],
            "degraded releases what was held"
        );
        assert_eq!(ledger.release_for_degraded(), vec![], "and only once");

        // A flush while degraded releases at once, like a node with no store.
        assert_eq!(
            ledger.record_flush(&table(), pos(2), gens(&["10", "11"]), secs(4)),
            Some(pos(2))
        );
        assert_eq!(ledger.pending_flushes(), 2, "the backlog is still tracked");

        ledger.note_sync_outcome(true);
        assert_eq!(ledger.evaluate(secs(5)), Some(ModeChange::Left));
        // The catch-up uploads release nothing a second time.
        assert_eq!(ledger.mark_uploaded(&table(), "10"), None);
        assert_eq!(ledger.mark_uploaded(&table(), "11"), None);
        assert_eq!(ledger.pending_flushes(), 0);
    }

    #[test]
    fn the_retention_cap_degrades_and_catching_up_recovers() {
        let mut ledger = ledger();
        ledger.record_flush(&table(), pos(1), gens(&["10"]), secs(100));
        assert_eq!(
            ledger.evaluate(secs(100 + 1800)),
            None,
            "at the cap, not past it"
        );
        assert_eq!(
            ledger.evaluate(secs(100 + 1801)),
            Some(ModeChange::Entered(DegradedReason::RetentionCapExceeded {
                oldest: secs(1801)
            }))
        );
        assert_eq!(ledger.release_for_degraded(), vec![(table(), pos(1))]);
        // Still behind: still degraded, no second edge.
        assert_eq!(ledger.evaluate(secs(100 + 2000)), None);
        assert!(ledger.degraded().is_some());
        assert_eq!(ledger.mark_uploaded(&table(), "10"), None);
        assert_eq!(ledger.evaluate(secs(100 + 2001)), Some(ModeChange::Left));
    }

    #[test]
    fn a_corrupt_generation_keeps_its_commit_log_through_degraded_mode() {
        let mut ledger = ledger();
        ledger.record_flush(&table(), pos(1), gens(&["10"]), secs(0));
        ledger.record_flush(&table(), pos(2), gens(&["10", "11"]), secs(1));
        ledger.mark_corrupt(&table(), "10");
        assert_eq!(ledger.held_for_corruption(), 2);
        for _ in 0..3 {
            ledger.note_sync_outcome(false);
        }
        assert!(matches!(
            ledger.evaluate(secs(10)),
            Some(ModeChange::Entered(_))
        ));
        assert_eq!(
            ledger.release_for_degraded(),
            vec![],
            "the commit log is the copy that can rebuild a corrupt SSTable"
        );
        // It does not hold the node in degraded mode by age either.
        ledger.note_sync_outcome(true);
        assert_eq!(ledger.evaluate(secs(1_000_000)), Some(ModeChange::Left));
        // Repair resolved it: the first flush waits on nothing else.
        assert_eq!(ledger.forget_generation(&table(), "10"), Some(pos(1)));
        assert_eq!(ledger.held_for_corruption(), 0);
        assert_eq!(ledger.mark_uploaded(&table(), "11"), Some(pos(2)));
    }

    #[test]
    fn a_dropped_table_is_forgotten() {
        let mut ledger = ledger();
        ledger.record_flush(&table(), pos(1), gens(&["10"]), secs(0));
        ledger.forget_table(&table());
        assert_eq!(ledger.pending_flushes(), 0);
        assert_eq!(ledger.oldest_pending_age(secs(99)), None);
    }
}

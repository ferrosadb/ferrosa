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

//! Engine side of `upload_release`: when commit-log segments and compaction
//! inputs are let go, the object store's degraded mode, and the repair
//! trigger that checksum failures are routed to.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use super::{StorageEngine, TableState};
use crate::commitlog::CommitLogPosition;
use crate::self_heal::RepairTrigger;
use crate::store::SstableLocation;
use crate::upload_release::{ModeChange, ReleaseLedger, RetentionConfig};
use crate::TableId;

/// Compaction inputs kept on disk until their output's verified upload.
pub(super) struct HeldCompactionInputs {
    pub table_id: TableId,
    pub output_gen: String,
    pub inputs: Vec<crate::compaction::metadata::SSTableMetadata>,
    pub intent: crate::compaction::intent::CompactionIntentRecord,
    pub table_dir: std::path::PathBuf,
}

/// Per-engine release state.
pub(super) struct DurabilityState {
    ledger: parking_lot::Mutex<ReleaseLedger>,
    repair_trigger: OnceLock<Arc<dyn RepairTrigger>>,
    degraded: AtomicBool,
    origin: std::time::Instant,
    /// Seconds a test has moved the ledger's clock forward.
    #[cfg(test)]
    clock_advance_secs: AtomicU64,
    held_inputs: parking_lot::Mutex<Vec<HeldCompactionInputs>>,
}

impl DurabilityState {
    /// State with the retention settings from the environment.
    ///
    /// # Errors
    /// A malformed retention setting: the engine does not start on a guess.
    pub(super) fn from_env() -> ferrosa_common::Result<Self> {
        let config = RetentionConfig::from_env().map_err(ferrosa_common::Error::InvalidData)?;
        Ok(Self::new(config))
    }

    pub(super) fn new(config: RetentionConfig) -> Self {
        Self {
            ledger: parking_lot::Mutex::new(ReleaseLedger::new(config)),
            repair_trigger: OnceLock::new(),
            degraded: AtomicBool::new(false),
            origin: std::time::Instant::now(),
            #[cfg(test)]
            clock_advance_secs: AtomicU64::new(0),
            held_inputs: parking_lot::Mutex::new(Vec::new()),
        }
    }

    fn now(&self) -> Duration {
        let elapsed = self.origin.elapsed();
        #[cfg(test)]
        let elapsed =
            elapsed + Duration::from_secs(self.clock_advance_secs.load(Ordering::Relaxed));
        elapsed
    }
}

// Process-wide mirrors for the metrics endpoint (one engine per process in
// production; tests read the engine's own accessors instead).
static DEGRADED_GAUGE: AtomicU64 = AtomicU64::new(0);
static PENDING_FLUSHES_GAUGE: AtomicU64 = AtomicU64::new(0);
static OLDEST_PENDING_SECS_GAUGE: AtomicU64 = AtomicU64::new(0);
static HELD_FOR_CORRUPTION_GAUGE: AtomicU64 = AtomicU64::new(0);
static HELD_COMPACTION_INPUTS_GAUGE: AtomicU64 = AtomicU64::new(0);
static DEGRADED_ENTERED_TOTAL: AtomicU64 = AtomicU64::new(0);
static UPLOAD_CHECKSUM_FAILURES_TOTAL: AtomicU64 = AtomicU64::new(0);

/// One engine's upload-retention gauges.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DurabilityGauges {
    /// 1 while the node behaves as if it had no object store.
    pub degraded: u64,
    /// Flushes whose SSTables are not all uploaded and verified.
    pub pending_flushes: u64,
    /// Age in seconds of the oldest such flush.
    pub oldest_pending_secs: u64,
    /// Flushes whose commit log is held for a corrupt SSTable.
    pub held_for_corruption: u64,
    /// Compactions whose inputs are kept for the output's upload.
    pub held_compaction_inputs: u64,
}

/// The `ferrosa_storage_object_store_*` and upload-retention series, from
/// the gauges the engine last published.
pub fn render_prometheus() -> String {
    render_gauges(&DurabilityGauges {
        degraded: DEGRADED_GAUGE.load(Ordering::Relaxed),
        pending_flushes: PENDING_FLUSHES_GAUGE.load(Ordering::Relaxed),
        oldest_pending_secs: OLDEST_PENDING_SECS_GAUGE.load(Ordering::Relaxed),
        held_for_corruption: HELD_FOR_CORRUPTION_GAUGE.load(Ordering::Relaxed),
        held_compaction_inputs: HELD_COMPACTION_INPUTS_GAUGE.load(Ordering::Relaxed),
    })
}

/// `gauges` and the process counters in Prometheus text format.
pub fn render_gauges(gauges: &DurabilityGauges) -> String {
    use std::fmt::Write as _;
    let mut out = String::new();
    let mut series = |name: &str, kind: &str, help: &str, value: u64| {
        // Writing to a String cannot fail.
        let _ = writeln!(
            out,
            "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
        );
    };
    series(
        "ferrosa_storage_object_store_degraded",
        "gauge",
        "1 while the node behaves as if it had no object store (store down, or uploads behind the retention cap).",
        gauges.degraded,
    );
    series(
        "ferrosa_storage_object_store_degraded_entered_total",
        "counter",
        "Times the node entered object-store degraded mode.",
        DEGRADED_ENTERED_TOTAL.load(Ordering::Relaxed),
    );
    series(
        "ferrosa_storage_upload_pending_flushes",
        "gauge",
        "Flushes whose SSTables are not yet all uploaded and verified.",
        gauges.pending_flushes,
    );
    series(
        "ferrosa_storage_upload_oldest_pending_seconds",
        "gauge",
        "Age of the oldest flush still waiting for its verified upload.",
        gauges.oldest_pending_secs,
    );
    series(
        "ferrosa_storage_commit_log_held_for_corrupt_sstable",
        "gauge",
        "Flushes whose commit-log position is held because an SSTable failed a checksum at upload.",
        gauges.held_for_corruption,
    );
    series(
        "ferrosa_storage_compaction_inputs_held_for_upload",
        "gauge",
        "Compactions whose inputs are kept on disk until the output's verified upload.",
        gauges.held_compaction_inputs,
    );
    series(
        "ferrosa_storage_upload_checksum_failures_total",
        "counter",
        "SSTables refused by the upload because stored bytes failed a checksum.",
        UPLOAD_CHECKSUM_FAILURES_TOTAL.load(Ordering::Relaxed),
    );
    out
}

impl StorageEngine {
    /// Register the port that refills a token range from a healthy replica.
    /// The node binary calls this once at startup. A second registration is
    /// refused and logged: the first one stays.
    pub fn set_repair_trigger(&self, trigger: Arc<dyn RepairTrigger>) {
        if self.durability.repair_trigger.set(trigger).is_err() {
            tracing::error!(
                "a repair trigger is already registered on this storage engine; the second \
                 registration was ignored"
            );
        }
    }

    pub(crate) fn repair_trigger(&self) -> Option<Arc<dyn RepairTrigger>> {
        self.durability.repair_trigger.get().cloned()
    }

    /// Whether SSTables of unpinned tables are uploaded to an object store.
    pub fn has_object_store(&self) -> bool {
        self.upload_manager.is_some() && self.resolve_store_and_prefix().is_some()
    }

    /// Whether the node currently behaves as if it had no object store: the
    /// store is down, or uploads are behind by more than the retention cap.
    pub fn object_store_degraded(&self) -> bool {
        self.durability.degraded.load(Ordering::Acquire)
    }

    /// Whether `table_id`'s commit log is held for a verified upload, so
    /// another flush of it would release no segment.
    pub(super) fn commit_log_held_for_upload(&self, table_id: &TableId) -> bool {
        self.durability.ledger.lock().holds_commit_log(table_id)
    }

    /// Flushes still waiting for a verified upload.
    pub fn upload_pending_flushes(&self) -> usize {
        self.durability.ledger.lock().pending_flushes()
    }

    /// Every SSTable in `table_id`'s live view.
    pub fn table_live_sstables(&self, table_id: &TableId) -> Vec<SstableLocation> {
        self.table_state(table_id)
            .map(|state| state.store.live_sstables())
            .unwrap_or_default()
    }

    /// Quarantine `gen` of `table_id` after a checksum failure. Returns the
    /// token range it covers, or `None` when it is not in the live view.
    pub(crate) fn quarantine_table_sstable(
        &self,
        table_id: &TableId,
        gen: &str,
    ) -> Option<(i64, i64)> {
        let location = self
            .table_state(table_id)?
            .store
            .quarantine_checksum_failure(gen)?;
        Some((location.min_token, location.max_token))
    }

    fn discard_commit_log(&self, table_id: &TableId, position: CommitLogPosition) {
        if let Err(e) = self.commit_log.discard_completed(table_id, position) {
            tracing::warn!(%e, "commit log discard_completed failed for {}", table_id);
        }
    }

    /// A flush of `table_id` covering `position` is durable on local disk.
    /// Release the commit log now, or hold it for the verified upload.
    ///
    /// Released at once: a node with no object store, a pinned table (never
    /// uploaded), and a degraded node. Held otherwise, until every local
    /// generation of the table is uploaded and verified.
    pub(super) fn release_commit_log_after_flush(
        &self,
        table_id: &TableId,
        state: &TableState,
        position: CommitLogPosition,
    ) {
        if !self.has_object_store() || state.is_pinned() {
            self.discard_commit_log(table_id, position);
            return;
        }
        let waiting_on: BTreeSet<String> =
            state.store.sstable_generation_ids().into_iter().collect();
        let now = self.durability.now();
        let (release, change) = {
            let mut ledger = self.durability.ledger.lock();
            let release = ledger.record_flush(table_id, position, waiting_on, now);
            (release, ledger.evaluate(now))
        };
        if let Some(position) = release {
            self.discard_commit_log(table_id, position);
        }
        self.apply_mode_change(change);
    }

    /// Generation `gen` of `table_id` is in the object store's manifest: its
    /// stored bytes were verified by the upload that put it there.
    pub(super) fn note_generation_uploaded(&self, table_id: &TableId, gen: &str) {
        let release = self.durability.ledger.lock().mark_uploaded(table_id, gen);
        if let Some(position) = release {
            self.discard_commit_log(table_id, position);
        }
    }

    /// Settle the ledger against the object store's manifest after a sync
    /// pass saved it. `in_manifest(table, gen)` says whether a generation is
    /// listed there.
    ///
    /// A waited-on generation that is in the manifest is uploaded and
    /// verified. One that is neither in the manifest nor in the table's live
    /// view will never be uploaded (the table was dropped or pinned, or the
    /// generation left the view without a compaction recording its
    /// successor): it is dropped from the wait, and that is logged, because
    /// it releases commit log without an upload.
    pub(super) fn settle_uploads(&self, in_manifest: impl Fn(&TableId, &str) -> bool) {
        let tables = self.durability.ledger.lock().waiting_tables();
        for table_id in tables {
            let state = self.table_state(&table_id);
            let uploadable = state.as_ref().is_some_and(|state| !state.is_pinned());
            let live: BTreeSet<String> = state
                .as_ref()
                .map(|state| state.store.sstable_generation_ids().into_iter().collect())
                .unwrap_or_default();
            let waiting = self.durability.ledger.lock().waiting_generations(&table_id);
            for gen in waiting {
                if in_manifest(&table_id, &gen) {
                    self.note_generation_uploaded(&table_id, &gen);
                } else if !uploadable || !live.contains(&gen) {
                    tracing::warn!(
                        %table_id,
                        gen,
                        uploadable,
                        "upload retention: a generation a flush was waiting on will not be \
                         uploaded (table dropped or pinned, or the generation left the view); \
                         the wait on it is dropped"
                    );
                    let release = self
                        .durability
                        .ledger
                        .lock()
                        .forget_generation(&table_id, &gen);
                    if let Some(position) = release.filter(|_| state.is_some()) {
                        self.discard_commit_log(&table_id, position);
                    }
                }
            }
        }
        self.publish_durability_gauges();
    }

    /// A compaction of `table_id` replaced `inputs` with `output`.
    pub(super) fn note_compaction_superseded(
        &self,
        table_id: &TableId,
        inputs: &[String],
        output: &str,
    ) {
        self.durability
            .ledger
            .lock()
            .mark_superseded(table_id, inputs, output);
    }

    /// The upload refused `gen` of `table_id`: stored bytes failed a
    /// checksum. Quarantine it, keep its commit log, ask for a repair.
    pub(super) fn note_upload_checksum_failure(&self, table_id: &TableId, gen: &str, detail: &str) {
        UPLOAD_CHECKSUM_FAILURES_TOTAL.fetch_add(1, Ordering::Relaxed);
        self.durability.ledger.lock().mark_corrupt(table_id, gen);
        self.quarantine_and_request_repair(table_id, gen, "upload", &detail);
        self.publish_durability_gauges();
    }

    /// Record one sync pass's outcome and act on a change of mode.
    pub(super) fn note_object_store_sync(&self, succeeded: bool) {
        let now = self.durability.now();
        let change = {
            let mut ledger = self.durability.ledger.lock();
            ledger.note_sync_outcome(succeeded);
            ledger.evaluate(now)
        };
        self.apply_mode_change(change);
    }

    fn apply_mode_change(&self, change: Option<ModeChange>) {
        match change {
            Some(ModeChange::Entered(reason)) => {
                self.durability.degraded.store(true, Ordering::Release);
                DEGRADED_ENTERED_TOTAL.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    %reason,
                    "object store DEGRADED: this node now behaves as if it had no object store. \
                     Commit-log segments are released on the local fsync, compaction inputs are \
                     retired at once, and the background scrub checks local SSTables. Uploads \
                     keep being attempted."
                );
            }
            Some(ModeChange::Left) => {
                self.durability.degraded.store(false, Ordering::Release);
                tracing::warn!(
                    "object store RECOVERED: uploads have caught up; commit-log segments and \
                     compaction inputs are again held until the verified upload"
                );
            }
            None => {}
        }
        if self.object_store_degraded() {
            let releases = self.durability.ledger.lock().release_for_degraded();
            for (table_id, position) in releases {
                self.discard_commit_log(&table_id, position);
            }
        }
        self.publish_durability_gauges();
    }

    /// This engine's upload-retention gauges now.
    pub fn durability_gauges(&self) -> DurabilityGauges {
        let now = self.durability.now();
        let held_compaction_inputs = self.durability.held_inputs.lock().len() as u64;
        let ledger = self.durability.ledger.lock();
        DurabilityGauges {
            degraded: u64::from(ledger.degraded().is_some()),
            pending_flushes: ledger.pending_flushes() as u64,
            oldest_pending_secs: ledger
                .oldest_pending_age(now)
                .map_or(0, |age| age.as_secs()),
            held_for_corruption: ledger.held_for_corruption() as u64,
            held_compaction_inputs,
        }
    }

    /// Copy the gauges to the process-wide series the metrics endpoint
    /// renders (one engine per process in production).
    fn publish_durability_gauges(&self) {
        let gauges = self.durability_gauges();
        DEGRADED_GAUGE.store(gauges.degraded, Ordering::Relaxed);
        PENDING_FLUSHES_GAUGE.store(gauges.pending_flushes, Ordering::Relaxed);
        OLDEST_PENDING_SECS_GAUGE.store(gauges.oldest_pending_secs, Ordering::Relaxed);
        HELD_FOR_CORRUPTION_GAUGE.store(gauges.held_for_corruption, Ordering::Relaxed);
        HELD_COMPACTION_INPUTS_GAUGE.store(gauges.held_compaction_inputs, Ordering::Relaxed);
    }

    /// Whether a compaction's inputs must stay on disk until its output's
    /// verified upload: a healthy object store and an unpinned table.
    pub(super) fn holds_compaction_inputs(&self) -> bool {
        self.has_object_store() && !self.object_store_degraded()
    }

    /// Keep `held`'s inputs on disk until its output is uploaded or the node
    /// degrades.
    pub(super) fn hold_compaction_inputs(&self, held: HeldCompactionInputs) {
        tracing::info!(
            table_id = %held.table_id,
            output = %held.output_gen,
            inputs = held.inputs.len(),
            "compaction: inputs kept on disk until the output's verified upload"
        );
        self.durability.held_inputs.lock().push(held);
        self.publish_durability_gauges();
    }

    /// Drop the hold for `output_gen`: the caller retires the inputs itself.
    pub(super) fn release_compaction_input_hold(&self, table_id: &TableId, output_gen: &str) {
        let taken = self
            .take_held_inputs(|held| held.table_id == *table_id && held.output_gen == output_gen);
        debug_assert!(taken.len() <= 1, "one hold per compaction output");
        self.publish_durability_gauges();
    }

    /// Holds matching `due`, removed from the held set.
    fn take_held_inputs(
        &self,
        due: impl Fn(&HeldCompactionInputs) -> bool,
    ) -> Vec<HeldCompactionInputs> {
        let mut held = self.durability.held_inputs.lock();
        let (take, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut *held).into_iter().partition(due);
        *held = keep;
        take
    }

    /// Input generations of `table_id` kept on disk for an output's upload.
    /// They have left the view and must not be uploaded themselves.
    pub(super) fn held_input_generations(&self, table_id: &TableId) -> BTreeSet<String> {
        self.durability
            .held_inputs
            .lock()
            .iter()
            .filter(|held| held.table_id == *table_id)
            .flat_map(|held| held.inputs.iter().map(|input| input.id.clone()))
            .collect()
    }

    /// Retire held compaction inputs whose output `uploaded` says is in the
    /// object store's manifest, or all of them when the node is degraded.
    ///
    /// Inputs of an output that failed a checksum stay: they are the good
    /// copy of its rows.
    pub(super) async fn retire_released_compaction_inputs(
        &self,
        uploaded: impl Fn(&TableId, &str) -> bool,
    ) {
        let degraded = self.object_store_degraded();
        let due: Vec<(TableId, String)> = self
            .durability
            .held_inputs
            .lock()
            .iter()
            .filter(|held| {
                let output_corrupt = self
                    .table_quarantined_sstable_gens(&held.table_id)
                    .contains(&held.output_gen);
                !output_corrupt && (degraded || uploaded(&held.table_id, &held.output_gen))
            })
            .map(|held| (held.table_id.clone(), held.output_gen.clone()))
            .collect();
        if due.is_empty() {
            return;
        }
        let taken = self.take_held_inputs(|held| {
            due.iter()
                .any(|(table, gen)| *table == held.table_id && *gen == held.output_gen)
        });
        for mut held in taken {
            if !self
                .retire_inputs_for_finalize(
                    &held.table_id,
                    &held.inputs,
                    &mut held.intent,
                    &held.table_dir,
                )
                .await
            {
                tracing::error!(
                    table_id = %held.table_id,
                    output = %held.output_gen,
                    "compaction: held inputs could not be retired; startup reconciliation \
                     finishes it from the replacement record"
                );
            }
        }
        self.publish_durability_gauges();
    }

    /// Compactions whose inputs are currently held for an upload.
    pub fn held_compaction_input_sets(&self) -> usize {
        self.durability.held_inputs.lock().len()
    }

    /// Move the release clock forward, for a test of the retention cap.
    #[cfg(test)]
    pub(crate) fn advance_release_clock(&self, by: Duration) {
        self.durability
            .clock_advance_secs
            .fetch_add(by.as_secs(), Ordering::Relaxed);
    }

    /// Replace the retention settings, for a test. Only valid before any flush.
    #[cfg(test)]
    pub(crate) fn set_retention_config(&self, config: RetentionConfig) {
        let mut ledger = self.durability.ledger.lock();
        assert_eq!(
            ledger.pending_flushes(),
            0,
            "set the config before flushing"
        );
        *ledger = ReleaseLedger::new(config);
    }
}

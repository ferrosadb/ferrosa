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

//! The write path into [`StorageEngine`]: single-row writes, batches, and observer-derived mutations.

use std::borrow::Cow;

use super::*;
use crate::column_layout::{ColumnLayout, UnknownColumn};

#[cfg(test)]
#[path = "planned_write_tests.rs"]
mod planned_write_tests;

#[cfg(test)]
#[path = "inline_write_tests.rs"]
mod inline_write_tests;

/// Whether a row write is admitted against its row's timestamp watermark
/// (ADR-025, CL-90).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WatermarkAdmission {
    /// A client write or a hint: refused at or below the watermark.
    PlainWrite,
    /// A copy from another replica: lands at its original timestamp.
    ReplicaCopy,
}

/// Whether a row write may do work that waits on the disk.
#[derive(Clone, Copy)]
enum BlockingWork<'a> {
    /// The caller is on a thread that may block.
    Allowed,
    /// The caller is on an async runtime worker: stop before any such work.
    Refused(&'a Arc<StorageEngine>),
}

/// How [`StorageEngine::write_row`] treats a row.
struct RowWrite<'a> {
    /// The columns its cells are numbered by; `None` is the table's current
    /// ones.
    planned: Option<&'a Arc<ColumnLayout>>,
    admission: WatermarkAdmission,
    blocking: BlockingWork<'a>,
}

/// Outcome of [`StorageEngine::try_write_inline`].
#[derive(Debug)]
#[must_use = "a pending write must be completed before acknowledgment"]
pub enum InlineWrite {
    /// The row is in the commit log and the memtable, exactly as after
    /// [`StorageEngine::write`].
    Applied,
    /// The source row is applied, but observers registered during admission
    /// must finish on a blocking thread. Do not replay the source write.
    NeedsObserverDispatch(PendingObserverDispatch),
    /// Nothing was written. Finishing the write may wait on the disk, so the
    /// caller must run [`StorageEngine::write`] with `row` on a blocking thread.
    NeedsBlockingThread {
        /// The row, handed back unchanged.
        row: Arc<Row>,
        /// Why the write was not done inline.
        reason: InlineWriteRefusal,
    },
}

/// Owned, single-use completion bound to the engine that applied the source row.
#[must_use = "complete observer dispatch before acknowledging the write"]
pub struct PendingObserverDispatch {
    engine: Arc<StorageEngine>,
    mutation: Mutation,
    total_start: Instant,
    // Preserve the ordinary write's watermark-admission lifetime through dispatch.
    admitted: Option<crate::row_watermark::Admitted>,
}

impl std::fmt::Debug for PendingObserverDispatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingObserverDispatch")
            .field("keyspace", &self.mutation.keyspace)
            .field("table", &self.mutation.table)
            .finish_non_exhaustive()
    }
}

impl PendingObserverDispatch {
    /// Finish exactly once on a thread allowed to block, using the original
    /// engine. This never appends or applies the source mutation again.
    pub fn complete(self) {
        let Self {
            engine,
            mutation,
            total_start,
            admitted,
        } = self;
        // The mutation already owns these names. Construct the dispatch key
        // here instead of carrying a second TableId through every InlineWrite.
        let table_id = TableId::new(&mutation.keyspace, &mutation.table);
        engine.finish_row_write(&table_id, Some(mutation), total_start);
        drop(admitted);
    }
}

/// Why [`StorageEngine::try_write_inline`] did not write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum InlineWriteRefusal {
    /// The commit-log sync strategy (batch or group) holds the write until an
    /// fsync covers it.
    SyncWaitsForFsync,
    /// The table has write observers; their derivation runs on the write path
    /// and its cost is not bounded here.
    TableHasObservers,
    /// The active commit-log segment has no room: the append would rotate,
    /// which creates a file and writes and fsyncs the old segment.
    CommitLogSegmentFull,
}

impl InlineWriteRefusal {
    /// Every refusal, for metrics that keep one counter per reason.
    pub const ALL: [Self; 3] = [
        Self::SyncWaitsForFsync,
        Self::TableHasObservers,
        Self::CommitLogSegmentFull,
    ];

    /// Stable label for metrics and logs.
    pub fn name(self) -> &'static str {
        match self {
            Self::SyncWaitsForFsync => "sync_waits_for_fsync",
            Self::TableHasObservers => "table_has_observers",
            Self::CommitLogSegmentFull => "commit_log_segment_full",
        }
    }
}

impl StorageEngine {
    /// The local marker journal is not part of object-store snapshots.
    /// Callers must separately verify standalone (non-replicated) mode.
    pub fn supports_local_range_tombstones(
        &self,
        table_id: &TableId,
    ) -> ferrosa_common::Result<bool> {
        let state = self.table_state(table_id).ok_or_else(|| {
            ferrosa_common::Error::InvalidData(format!("table not registered: {table_id}"))
        })?;
        Ok(match &self.config.object_store {
            Some(config) => config.is_local(),
            None => self.object_store.is_none(),
        } && self.archive_store_override.is_none()
            && self.archiver_handle.is_none()
            && !self.commit_log.strict_archive_enabled()
            && state.store.clustering_column_count() > 0
            && !self.has_observers_for_table(table_id))
    }

    /// Writes a derived mutation (produced by an observer) to the commit log
    /// and the target table's memtable.
    ///
    /// Mirrors the pattern in `dispatch_sync_observers`. Errors are logged at
    /// ERROR level and the write is skipped; derived mutation failures must
    /// not crash the engine.
    ///
    /// The derived rows are shared with the memtable, never copied: a caller
    /// that also hands the same mutation to async observers (the timeseries
    /// materializer) keeps one allocation per row.
    pub(super) fn apply_derived_mutation(&self, dm: &Mutation) {
        if let Err(e) = self.check_write_admission() {
            tracing::error!(
                %e,
                keyspace = %dm.keyspace,
                table = %dm.table,
                "observer drain: local disk reserve exhausted; derived mutation dropped"
            );
            return;
        }
        if let Err(e) = self.store_derived_mutation(dm) {
            tracing::error!(
                %e,
                keyspace = %dm.keyspace,
                table = %dm.table,
                "observer drain: derived mutation not stored"
            );
        }
    }

    /// Append a mutation an observer derived, then put its rows into the
    /// memtable the append was numbered for.
    pub(super) fn store_derived_mutation(&self, dm: &Mutation) -> ferrosa_common::Result<()> {
        let table_id = TableId::new(&dm.keyspace, &dm.table);
        let tables = self.tables.load();
        let state = tables.get(&table_id).ok_or_else(|| {
            ferrosa_common::Error::InvalidFormat(format!(
                "table not registered: {table_id}; register the target table before its observer"
            ))
        })?;
        let admission = state.store.admit()?;
        let own = state.store.admitted_layout(&admission)?;
        let dm = renumbered(dm, &own)?;
        self.commit_log.append(&dm)?;
        for row in &dm.rows {
            state.store.write_to(&admission, &dm.key, Arc::clone(row))?;
        }
        Ok(())
    }

    /// A plain write of one row: admitted against the row's timestamp
    /// watermark (ADR-025, CL-90) before it reaches the commit log.
    pub fn write(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: Arc<Row>,
        timestamp: i64,
    ) -> ferrosa_common::Result<()> {
        let outcome = self.write_row(
            table_id,
            key,
            row,
            timestamp,
            RowWrite {
                planned: None,
                admission: WatermarkAdmission::PlainWrite,
                blocking: BlockingWork::Allowed,
            },
        )?;
        Self::require_applied(outcome)
    }

    /// [`Self::write`] of a row whose cells are numbered by `planned`. If an
    /// `ALTER` changed the table's columns since, the cells are renumbered by
    /// name; a column the table does not have refuses the whole write with
    /// the retryable `ErrorKind::SchemaChanged`.
    pub fn write_planned(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: Arc<Row>,
        timestamp: i64,
        planned: &Arc<ColumnLayout>,
    ) -> ferrosa_common::Result<()> {
        let outcome = self.write_row(
            table_id,
            key,
            row,
            timestamp,
            RowWrite {
                planned: Some(planned),
                admission: WatermarkAdmission::PlainWrite,
                blocking: BlockingWork::Allowed,
            },
        )?;
        Self::require_applied(outcome)
    }

    /// Whether `row` fits `table_id`'s columns now. A coordinator asks before
    /// it sends the row anywhere, so a statement planned under columns this
    /// node no longer has is refused whole instead of stored on some replicas.
    /// The write itself checks again, and is what reports a table this node
    /// does not serve.
    pub fn check_planned(
        &self,
        table_id: &TableId,
        planned: &crate::column_layout::PlannedRow,
    ) -> ferrosa_common::Result<()> {
        if !self.tables.load().contains_key(table_id) {
            return Ok(());
        }
        let own = self.column_layout(table_id)?;
        crate::store::admission::mapping_between(&planned.columns, &own)
            .map_rows(&mut [Arc::clone(&planned.row)], UnknownColumn::Refuse)
            .map(drop)
            .map_err(|e| {
                crate::store::admission::schema_changed(&table_id.keyspace, &table_id.table, &e)
            })
    }

    /// [`Self::write`] for a caller on an async runtime worker: the same
    /// write, refusing known fsync waits and segment rotation.
    ///
    /// Returns [`InlineWrite::NeedsBlockingThread`], with nothing written,
    /// when the commit-log sync strategy holds writes for an fsync, when the
    /// table has write observers, or when the active commit-log segment is
    /// full. Otherwise the write is the periodic-sync path: an append to the
    /// in-memory segment, a wake of the sync thread and a memtable insert,
    /// acknowledged before fsync. Admission (disk reserve, memtable
    /// backpressure, row watermark) and every error are those of `write`.
    ///
    /// What can still take time here: the disk-reserve check runs `statvfs` at
    /// most once a second (one caller per window), and contended memtable shard
    /// locks may wait. An observer registered between eligibility and insertion
    /// instead returns [`InlineWrite::NeedsObserverDispatch`]: the caller must
    /// move that receipt to a blocking thread and complete it before acknowledgment,
    /// without retrying the already applied source write.
    pub fn try_write_inline(
        self: &Arc<Self>,
        table_id: &TableId,
        key: &DecoratedKey,
        row: Arc<Row>,
        timestamp: i64,
        planned: Option<&Arc<ColumnLayout>>,
    ) -> ferrosa_common::Result<InlineWrite> {
        if crate::range_tombstone::tagged(&row) || self.commit_log.append_waits_for_fsync() {
            return Ok(InlineWrite::NeedsBlockingThread {
                row,
                reason: InlineWriteRefusal::SyncWaitsForFsync,
            });
        }
        if self.has_observers_for_table(table_id) {
            return Ok(InlineWrite::NeedsBlockingThread {
                row,
                reason: InlineWriteRefusal::TableHasObservers,
            });
        }
        self.write_row(
            table_id,
            key,
            row,
            timestamp,
            RowWrite {
                planned,
                admission: WatermarkAdmission::PlainWrite,
                blocking: BlockingWork::Refused(self),
            },
        )
    }

    /// A write that was allowed to block cannot come back unfinished.
    fn require_applied(outcome: InlineWrite) -> ferrosa_common::Result<()> {
        match outcome {
            InlineWrite::Applied => Ok(()),
            InlineWrite::NeedsObserverDispatch(pending) => {
                pending.complete();
                Ok(())
            }
            InlineWrite::NeedsBlockingThread { reason, .. } => {
                Err(ferrosa_common::Error::InvalidData(format!(
                    "storage write refused blocking work ({}) although it was allowed",
                    reason.name()
                )))
            }
        }
    }

    /// A row copied from another replica (Merkle repair, bootstrap or
    /// rebalance streaming, read repair). It keeps the write's original
    /// timestamp, which can sit below the row's watermark (an advisory table
    /// is floored at the clock when it is registered or gets the advisory),
    /// so it is NOT admitted against the watermark: refusing it would leave a
    /// row acknowledged below quorum before the advisory below quorum forever.
    ///
    /// Sound because the watermark rules are needed only on ONE quorum holding
    /// each write: its own acknowledging quorum after the advisory, or the
    /// quorum the fence's repair left it on before the fence let any
    /// transaction read the table. A copy elsewhere is checked by the reads
    /// and validations that see it
    /// (`Ferrosa.Accord.CommitValidationCluster.repair_then_fence_strictly_serializable`).
    /// Never call this for a client write or a hint: those are plain writes.
    pub fn write_replica_copy(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: Arc<Row>,
        timestamp: i64,
        planned: Option<&Arc<ColumnLayout>>,
    ) -> ferrosa_common::Result<()> {
        let outcome = self.write_row(
            table_id,
            key,
            row,
            timestamp,
            RowWrite {
                planned,
                admission: WatermarkAdmission::ReplicaCopy,
                blocking: BlockingWork::Allowed,
            },
        )?;
        Self::require_applied(outcome)
    }

    fn write_row(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: Arc<Row>,
        timestamp: i64,
        write: RowWrite<'_>,
    ) -> ferrosa_common::Result<InlineWrite> {
        let RowWrite {
            planned,
            admission,
            blocking,
        } = write;
        let total_start = Instant::now();
        // Per-write span emitted at DEBUG level so it is free at the
        // default INFO subscriber filter — every span allocation was
        // measurable on a 50k ops/s workload.
        let _span = tracing::debug_span!(
            "storage.write",
            table = %table_id,
        )
        .entered();
        let phase_start = Instant::now();
        if let Err(e) = self.check_write_admission() {
            crate::metrics::observe_write_phase(
                crate::metrics::WritePhase::AdmissionDisk,
                phase_start.elapsed(),
            );
            crate::metrics::observe_write_phase(
                crate::metrics::WritePhase::Total,
                total_start.elapsed(),
            );
            crate::metrics::inc_write_failure_reason(
                crate::metrics::WriteFailureReason::DiskReserve,
            );
            return Err(e);
        }
        crate::metrics::observe_write_phase(
            crate::metrics::WritePhase::AdmissionDisk,
            phase_start.elapsed(),
        );

        let phase_start = Instant::now();
        let tables = self.tables.load();
        let (state, log_key) = {
            let state = match tables.get(table_id) {
                Some(state) => state,
                None => {
                    crate::metrics::observe_write_phase(
                        crate::metrics::WritePhase::AdmissionMemtable,
                        phase_start.elapsed(),
                    );
                    crate::metrics::observe_write_phase(
                        crate::metrics::WritePhase::Total,
                        total_start.elapsed(),
                    );
                    crate::metrics::inc_write_failure_reason(
                        crate::metrics::WriteFailureReason::TableMissing,
                    );
                    return Err(ferrosa_common::Error::InvalidFormat(format!(
                        "table not registered: {table_id}"
                    )));
                }
            };
            if crate::range_tombstone::tagged(&row) {
                if !self.supports_local_range_tombstones(table_id)?
                    || timestamp != row.deletion.marked_for_delete_at
                    || key.key.as_bytes().len() > u16::MAX as usize
                {
                    return Err(ferrosa_common::Error::InvalidData(
                        "unsupported local clustering range deletion".into(),
                    ));
                }
                crate::range_tombstone::validate(&row, &state.store.clustering_order())?;
            }
            if let Err(e) = self.check_memtable_write_admission(table_id, state) {
                crate::metrics::observe_write_phase(
                    crate::metrics::WritePhase::AdmissionMemtable,
                    phase_start.elapsed(),
                );
                crate::metrics::observe_write_phase(
                    crate::metrics::WritePhase::Total,
                    total_start.elapsed(),
                );
                crate::metrics::inc_write_failure_reason(
                    crate::metrics::WriteFailureReason::MemtableBackpressure,
                );
                return Err(e);
            }
            let log_key = *state
                .commit_log_key
                .get_or_init(|| self.commit_log.table_key(table_id));
            (state, log_key)
        };
        crate::metrics::observe_write_phase(
            crate::metrics::WritePhase::AdmissionMemtable,
            phase_start.elapsed(),
        );

        // Held until the memtable insert below is done (ADR-025, CL-90). A
        // replica copy is not admitted: see `write_replica_copy`.
        let _admitted = match admission {
            WatermarkAdmission::PlainWrite => {
                Some(self.admit_plain_write(table_id, key, timestamp)?)
            }
            WatermarkAdmission::ReplicaCopy => None,
        };

        // Entered before the append and held until the insert, so an ALTER
        // cannot change the columns between the two: the log entry and the
        // memtable row use the same numbers.
        let memtable = state.store.admit()?;
        // `row` keeps its own numbers: a refusal below hands it back to be
        // written again.
        let stored = state.store.renumber(&memtable, &row, planned)?;
        let observed_columns = self
            .has_observers_for_table(table_id)
            .then(|| state.store.admitted_layout(&memtable))
            .transpose()?;

        // 1. Append to commit log for durability.
        let phase_start = Instant::now();
        let appended = match blocking {
            BlockingWork::Allowed => self
                .commit_log
                .append_keyed_row(table_id, Some(log_key), key, &stored, timestamp)
                .map(Some),
            BlockingWork::Refused(_) => self.commit_log.try_append_keyed_row_without_rotation(
                table_id,
                Some(log_key),
                key,
                &stored,
                timestamp,
            ),
        };
        let cl_pos = match appended {
            Ok(Some(pos)) => pos,
            Ok(None) => {
                // Nothing reached the log. Dropping `_admitted` ends the
                // watermark admission; the blocking retry admits again.
                crate::metrics::observe_write_phase(
                    crate::metrics::WritePhase::CommitLogAppend,
                    phase_start.elapsed(),
                );
                return Ok(InlineWrite::NeedsBlockingThread {
                    row,
                    reason: InlineWriteRefusal::CommitLogSegmentFull,
                });
            }
            Err(e) => {
                crate::metrics::observe_write_phase(
                    crate::metrics::WritePhase::CommitLogAppend,
                    phase_start.elapsed(),
                );
                crate::metrics::observe_write_phase(
                    crate::metrics::WritePhase::Total,
                    total_start.elapsed(),
                );
                crate::metrics::inc_write_failure_reason(
                    crate::metrics::WriteFailureReason::CommitLogAppend,
                );
                return Err(e);
            }
        };
        crate::metrics::observe_write_phase(
            crate::metrics::WritePhase::CommitLogAppend,
            phase_start.elapsed(),
        );
        // The observer shares the row the memtable stores (one `Arc`, no copy
        // of its cells).
        let observer_mutation = observed_columns.map(|columns| {
            Mutation::new(
                table_id.keyspace.clone(),
                table_id.table.clone(),
                key.clone(),
                vec![Arc::clone(&stored)],
                timestamp,
            )
            .planned_under(&columns)
        });

        // Past the last refusal that hands it back. The memtable merges into a
        // row it alone holds without copying the cells.
        drop(row);

        // 2. Write to the table's memtable and track commit log position.
        let phase_start = Instant::now();
        {
            if let Err(e) = state.store.write_to(&memtable, key, stored) {
                crate::metrics::observe_write_phase(
                    crate::metrics::WritePhase::MemtableWrite,
                    phase_start.elapsed(),
                );
                crate::metrics::observe_write_phase(
                    crate::metrics::WritePhase::Total,
                    total_start.elapsed(),
                );
                crate::metrics::inc_write_failure_reason(
                    crate::metrics::WriteFailureReason::MemtableWrite,
                );
                return Err(e);
            }
            state.last_commit_log_position.record(cl_pos);
            // Set the first-unflushed timestamp via CAS — succeeds at most once
            // per memtable epoch, no contention after the first write.
            if state
                .first_unflushed_write_at_nanos
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
            {
                let now = now_nanos_since_reference();
                let _ = state.first_unflushed_write_at_nanos.compare_exchange(
                    0,
                    now,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                );
            }
            // Left before the observers run: one may flush this table.
            drop(memtable);
            self.request_flush_if_needed(state);
        }
        crate::metrics::observe_write_phase(
            crate::metrics::WritePhase::MemtableWrite,
            phase_start.elapsed(),
        );

        // A late registration must not execute a callback (including the async
        // queue's blocking fallback) on the inline caller. The source is already
        // applied: hand off only completion, never ask the caller to retry it.
        let observer_mutation = match (blocking, observer_mutation) {
            (BlockingWork::Refused(engine), Some(mutation)) => {
                return Ok(InlineWrite::NeedsObserverDispatch(
                    PendingObserverDispatch {
                        engine: Arc::clone(engine),
                        mutation,
                        total_start,
                        admitted: _admitted,
                    },
                ));
            }
            (_, mutation) => mutation,
        };
        self.finish_row_write(table_id, observer_mutation, total_start);
        Ok(InlineWrite::Applied)
    }

    fn finish_row_write(
        &self,
        table_id: &TableId,
        observer_mutation: Option<Mutation>,
        total_start: Instant,
    ) {
        // 3. Notify observers after successful commit log + memtable write.
        let phase_start = Instant::now();
        if let Some(mutation) = observer_mutation {
            self.dispatch_sync_observers(table_id, &mutation);
            self.dispatch_async_observers(table_id, || mutation);
        }
        crate::metrics::observe_write_phase(
            crate::metrics::WritePhase::Observers,
            phase_start.elapsed(),
        );
        crate::metrics::observe_write_phase(
            crate::metrics::WritePhase::Total,
            total_start.elapsed(),
        );
        crate::metrics::inc_write_total();
    }

    /// Admit a plain write of `key` stamped `timestamp` against its row's
    /// timestamp watermark (ADR-025, CL-90). A CQL transaction that read the
    /// row at snapshot `ts_s`, or committed it at `ts_c`, raised the watermark;
    /// a write stamped at or below it would be ordered before that transaction
    /// although the transaction never saw it, so it is refused before it
    /// reaches the commit log. A server-stamped write is newer than any raised
    /// watermark except in that race; a backdating `USING TIMESTAMP` is
    /// refused on every row a transaction has read or written.
    pub(super) fn admit_plain_write(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        timestamp: i64,
    ) -> ferrosa_common::Result<crate::row_watermark::Admitted> {
        let tables = self.tables.load();
        let state = tables.get(table_id).ok_or_else(|| {
            ferrosa_common::Error::InvalidFormat(format!("table not registered: {table_id}"))
        })?;
        state
            .row_watermarks
            .admit(key.key.as_bytes(), timestamp)
            .map_err(|stale| {
                ferrosa_common::Error::InvalidData(format!(
                    "write to {table_id} refused: its timestamp {} is not newer than {}, the \
                     timestamp a CQL transaction read or committed this row at; a later \
                     timestamp would be ordered before a transaction that never saw it. \
                     Retry without a backdated USING TIMESTAMP",
                    stale.timestamp, stale.watermark
                ))
            })
    }

    /// Raise `key`'s row watermark in `table_id` to at least `to` (cell
    /// timestamp units, microseconds) and report whether every later plain
    /// write to the row is proven to be held to it (ADR-025, CL-90).
    pub fn raise_row_watermark(
        &self,
        table_id: &TableId,
        key: &[u8],
        to: i64,
    ) -> ferrosa_common::Result<crate::row_watermark::Raised> {
        let tables = self.tables.load();
        let state = tables.get(table_id).ok_or_else(|| {
            ferrosa_common::Error::InvalidFormat(format!("table not registered: {table_id}"))
        })?;
        Ok(state.row_watermarks.raise(key, to))
    }

    /// The newest write timestamp stored for partition `key` of `table_id`:
    /// the largest cell, liveness, row-deletion, static-row or
    /// partition-deletion timestamp the merged read returns. `None` when the
    /// partition holds nothing. A failed read is an error, never `None`.
    pub fn newest_write_timestamp(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
    ) -> ferrosa_common::Result<Option<i64>> {
        let Some(partition) = self.read(table_id, key)? else {
            return Ok(None);
        };
        let mut newest: Option<i64> = None;
        let mut see = |ts: i64| newest = Some(newest.map_or(ts, |n| n.max(ts)));
        if partition.deletion != ferrosa_sstable::types::DeletionTime::LIVE {
            see(partition.deletion.marked_for_delete_at);
        }
        if let Some(row) = &partition.static_row {
            crate::row_watermark::visit_row_timestamps(row, &mut see);
        }
        for row in &partition.rows {
            crate::row_watermark::visit_row_timestamps(row, &mut see);
        }
        Ok(newest)
    }

    /// Apply a batch of mixed ops atomically and durably (single fsync group).
    ///
    /// All-or-nothing: every op lowers to a [`Mutation`] and the whole set is
    /// applied through [`Self::write_atomic_batch`], which preflights every
    /// target table **before** appending any commit-log record. On any
    /// preflight / append failure **none** of the ops are applied and an `Err`
    /// is returned (spec URS-QEC-X02, fail-loud per X01). Ops touching the same
    /// `(keyspace, table, key)` are applied in `ops` order.
    ///
    /// An empty batch is `Ok(())`.
    pub fn apply_batch(&self, ops: Vec<BatchOp>) -> ferrosa_common::Result<()> {
        if ops.is_empty() {
            return Ok(());
        }
        self.apply_batch_mutations(ops.into_iter().map(BatchOp::into_mutation).collect())
    }

    /// [`Self::apply_batch`] for mutations, which keep the columns they were
    /// planned under.
    pub(super) fn apply_batch_mutations(
        &self,
        mutations: Vec<Mutation>,
    ) -> ferrosa_common::Result<()> {
        if mutations.is_empty() {
            return Ok(());
        }
        let record = crate::commitlog::transaction_record::encode(
            &mutations,
            self.commit_log.max_entry_size(),
        )?;
        self.write_atomic_batch_inner(mutations, Some(record), Watermarks::Enforce)
    }
}

/// [`renumbered`] for one entry of a batch whose tables have `columns`.
pub(super) fn fit_batch_entry<'m>(
    columns: &HashMap<TableId, Arc<ColumnLayout>>,
    table_id: &TableId,
    mutation: &'m Mutation,
) -> ferrosa_common::Result<Cow<'m, Mutation>> {
    let own = columns.get(table_id).ok_or_else(|| {
        ferrosa_common::Error::InvalidData(format!("batch target {table_id} was not admitted"))
    })?;
    renumbered(mutation, own)
}

/// `mutation` with its rows numbered by `own`, borrowed when they already are.
/// An unlabelled mutation is taken to use `own`.
pub(super) fn renumbered<'m>(
    mutation: &'m Mutation,
    own: &Arc<ColumnLayout>,
) -> ferrosa_common::Result<Cow<'m, Mutation>> {
    let Some(planned) = &mutation.layout else {
        return Ok(Cow::Borrowed(mutation));
    };
    let mapping = crate::store::admission::mapping_between(planned, own);
    // A tombstone names no columns, and an ALTER may have moved none of these.
    let rows = &mutation.rows;
    if rows.iter().all(|r| mapping.keeps_every_ordinal(&r.cells)) {
        return Ok(Cow::Borrowed(mutation));
    }
    let mut mutation = mutation.clone();
    mapping
        .map_rows(&mut mutation.rows, UnknownColumn::Refuse)
        .map_err(|e| {
            crate::store::admission::schema_changed(&mutation.keyspace, &mutation.table, &e)
        })?;
    mutation.layout = Some(Arc::clone(own));
    Ok(Cow::Owned(mutation))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo};

    /// RED for p0-oom-audit clone-on-row-data at `apply_derived_mutation`:
    /// each derived row used to be deep-copied into the memtable. The derived
    /// mutation now shares its rows with the memtable, so the stored row is
    /// the mutation's own allocation (pointer identity).
    #[test]
    fn apply_derived_mutation_stores_the_derived_row_without_copying_it() {
        let dir = tempfile::tempdir().unwrap();
        let engine =
            StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap();
        engine
            .register_table(TableSchema {
                keyspace: "derived_ks".to_string(),
                table: "target".to_string(),
                key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![ColumnDefinition {
                    name: "v".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                }],
                extensions: Default::default(),
            })
            .unwrap();
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        let row = Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"derived".to_vec(), 11))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(11),
        });
        let derived = Mutation::new(
            "derived_ks".to_string(),
            "target".to_string(),
            key.clone(),
            vec![Arc::clone(&row)],
            11,
        );

        engine.apply_derived_mutation(&derived);

        let stored = engine
            .read(&TableId::new("derived_ks", "target"), &key)
            .unwrap()
            .expect("the derived row was applied");
        assert_eq!(stored.rows.len(), 1);
        assert!(
            Arc::ptr_eq(&stored.rows[0], &row),
            "the memtable must hold the derived mutation's row, not a copy of it"
        );
    }
}

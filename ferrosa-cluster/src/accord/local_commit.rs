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

//! Single-node (standalone) transaction committer for CQL `BEGIN … COMMIT`
//! (ADR-025, t_45a5ff18).
//!
//! A standalone node has no Accord quorum, so [`AccordTransactionCommitter`]
//! is never offered there and, before ADR-025, every CQL `COMMIT` on a
//! standalone node was refused. The stakeholder decision recorded in ADR-025 is
//! that a single node offers transactions just as a multi-node Accord cluster
//! does, with the same read-set guarantee.
//!
//! The guarantee, stated as the Accord path states it: a transaction that READ a
//! row commits only if no other transaction committed a write to that row after
//! the transaction's snapshot. Otherwise it is refused, retryably, with nothing
//! applied.
//!
//! How, on one node:
//!
//! - one node-wide commit lock serializes snapshot-taking and commits;
//! - a snapshot is a timestamp from this node's monotonic HLC, taken UNDER that
//!   lock, so every commit ordered before it has fully applied;
//! - every committed write records its `(keyspace, partition key)` high-water
//!   mark; a commit whose read key has a mark later than its snapshot aborts;
//! - the write set is applied with the same atomic `apply_writeset` the Accord
//!   apply path uses, at the commit timestamp, while the lock is held;
//! - COMMIT returns the rows the transaction read, as of its snapshot, read
//!   under the lock after validation and before the writes apply (CL-92). A
//!   read that fails refuses the commit with nothing applied.
//!
//! The mark index is bounded by TIME, not by count. A mark matters only to a
//! transaction whose snapshot predates it, and no open CQL transaction outlives
//! the registry's maximum open timeout (`FERROSA_CQL_TRANSACTION_MAX_TIMEOUT_MS`,
//! 600 s by default): the reaper ends it, and its COMMIT is refused. So the
//! index keeps only marks newer than the HORIZON, `now − retention`, with
//! `retention` set to that configured maximum at construction, and every commit
//! prunes the marks that aged past it. A snapshot older than the horizon is
//! refused as stale, logged, and retryable, whether or not a pruned mark
//! concerned it: the history that could prove it current is gone. That keeps
//! the fail-closed property. Pruning never trades away a refusal, because a
//! pruned mark is older than the horizon, and so older than every snapshot the
//! index still accepts.
//!
//! [`AccordTransactionCommitter`]: crate::accord::transaction_commit::AccordTransactionCommitter

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ferrosa_common::accord::{HybridLogicalClock, Timestamp, TxnId};
use ferrosa_common::key::DecoratedKey;
use ferrosa_common::PartitionKey;
use ferrosa_storage::accord::{
    CommitError, CommitOutcome, CommitReads, TransactionCommitter, TransactionRead,
    TransactionWrite,
};
use ferrosa_storage::row_watermark::Raised;
use ferrosa_storage::{StorageEngine, TableId};

use crate::accord::apply::{
    ApplyMutation, EngineStorageApplier, EngineStorageReader, StorageApplier, StorageReader,
};
use crate::accord::transaction_commit::read_rows_at;

/// Largest tolerated HLC drift for the standalone clock, in nanoseconds. A
/// single node merges no remote timestamps, so this only bounds the clock's
/// own validation.
const LOCAL_CLOCK_MAX_DRIFT_NS: u64 = 500_000_000;

/// The skew margin of the standalone data check, in cell-timestamp units
/// (microseconds). A stored write stamped within this margin of the snapshot
/// cannot be ordered against it, so it refuses, retryably, and is logged.
///
/// Derivation: the HLC max drift bounds how far the clock that stamps
/// snapshots can lead the clock that stamps cells. On a standalone node both
/// are this host's wall clock: the HLC merges no remote timestamp, so its only
/// lead is its logical sequence inside one nanosecond, and both are truncated
/// to microseconds before they are compared. The bound is therefore one
/// truncation step. A cluster compares stamps from different hosts and needs
/// its configured HLC max drift instead (the cluster half of CL-90).
pub const STANDALONE_SKEW_MARGIN_US: i64 = 1;

/// A commit or snapshot timestamp in cell-timestamp units (microseconds), the
/// unit an applied transaction's cells are re-stamped in.
#[must_use]
pub fn cell_timestamp(t: Timestamp) -> i64 {
    i64::try_from(t.time / 1_000).unwrap_or(i64::MAX)
}

/// What the commit-time data check needs from storage (ADR-025, CL-90).
pub trait RowValidation: Send + Sync {
    /// Raise a row's watermark to `to` (microseconds); see
    /// [`ferrosa_storage::row_watermark`].
    fn raise_watermark(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        to: i64,
    ) -> Result<Raised, String>;

    /// The newest write timestamp stored for a partition, `None` when it holds
    /// nothing. A failed read is an error, never `None`.
    fn newest_write_timestamp(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<i64>, String>;
}

/// [`RowValidation`] over this node's storage engine.
pub struct EngineRowValidation(Arc<StorageEngine>);

impl RowValidation for EngineRowValidation {
    fn raise_watermark(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        to: i64,
    ) -> Result<Raised, String> {
        self.0
            .raise_row_watermark(&TableId::new(keyspace, table), key, to)
            .map_err(|error| error.to_string())
    }

    fn newest_write_timestamp(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
    ) -> Result<Option<i64>, String> {
        let key = DecoratedKey::new(PartitionKey::new(key.to_vec()));
        self.0
            .newest_write_timestamp(&TableId::new(keyspace, table), &key)
            .map_err(|error| error.to_string())
    }
}

/// The commit-time data check (option (c), ADR-025; `ValReg` then `Check` in
/// `Ferrosa.Accord.CommitValidation`). For each read row: raise its watermark
/// to the commit timestamp FIRST, so a plain write that lands after this point
/// is refused unless stamped above the commit; then read its newest stored
/// write and refuse when it is newer than the snapshot, or within the skew
/// margin of it. A row it cannot read, or a plain write in flight on it, also
/// refuses: nothing is ever committed unproven.
fn data_check(
    rows: &dyn RowValidation,
    reads: &[TransactionRead],
    snapshot: Timestamp,
    commit: Timestamp,
) -> Result<Option<String>, CommitError> {
    let snap_us = cell_timestamp(snapshot);
    let commit_us = cell_timestamp(commit);
    for read in reads {
        let raised = rows
            .raise_watermark(&read.keyspace, &read.table, &read.key, commit_us)
            .map_err(|reason| CommitError {
                reason: format!(
                    "could not hold a read row of {}.{} to the commit timestamp, nothing \
                     applied: {reason}",
                    read.keyspace, read.table
                ),
            })?;
        if raised == Raised::Ambiguous {
            tracing::warn!(
                keyspace = %read.keyspace,
                table = %read.table,
                "standalone transaction refused: a plain write to a row it read was in flight \
                 at commit, so the row cannot be proven unchanged; the client retries"
            );
            return Ok(Some(
                "a plain write to a row this transaction read was in flight at commit; nothing \
                 was applied, retry"
                    .to_string(),
            ));
        }
        let newest = rows
            .newest_write_timestamp(&read.keyspace, &read.table, &read.key)
            .map_err(|reason| CommitError {
                reason: format!(
                    "could not read the newest write of a read row of {}.{}, nothing applied: \
                     {reason}",
                    read.keyspace, read.table
                ),
            })?;
        let Some(newest) = newest else { continue };
        if newest > snap_us {
            return Ok(Some(
                "a row this transaction read changed before it committed; nothing was applied, \
                 retry"
                    .to_string(),
            ));
        }
        if newest > snap_us.saturating_sub(STANDALONE_SKEW_MARGIN_US) {
            tracing::warn!(
                keyspace = %read.keyspace,
                table = %read.table,
                newest,
                snapshot_us = snap_us,
                margin_us = STANDALONE_SKEW_MARGIN_US,
                "standalone transaction refused: a read row's newest write is inside the skew \
                 margin of the snapshot and cannot be ordered against it; the client retries"
            );
            return Ok(Some(
                "a row this transaction read was written too close to its snapshot to order; \
                 nothing was applied, retry"
                    .to_string(),
            ));
        }
    }
    Ok(None)
}

/// `(keyspace, partition key)`: the granularity a commit mark records.
type MarkKey = (String, Vec<u8>);

/// The commit history a standalone node's transactions validate against.
struct MarkIndex {
    /// The newest commit mark per row, for rows written inside the horizon.
    marks: HashMap<MarkKey, Timestamp>,
    /// Every mark in commit order, which is timestamp order because the HLC is
    /// monotonic and commits are serialized. Pruning pops its front.
    by_age: VecDeque<(Timestamp, MarkKey)>,
    /// How far back marks are kept: the longest an open transaction may live.
    retention_ns: u64,
}

impl MarkIndex {
    /// The oldest snapshot this index can still prove current at `now`.
    fn horizon(&self, now: Timestamp) -> Timestamp {
        Timestamp {
            epoch: now.epoch,
            time: now.time.saturating_sub(self.retention_ns),
            seq: 0,
            node: 0,
        }
    }

    fn stale_reason(
        &self,
        reads: &[TransactionRead],
        snapshot: Timestamp,
        horizon: Timestamp,
    ) -> Option<String> {
        if snapshot < horizon {
            tracing::warn!(
                ?horizon,
                ?snapshot,
                retention_ms = self.retention_ns / 1_000_000,
                "standalone transaction refused: its snapshot is older than the retained \
                 commit history, so its read set cannot be proven current; the client retries"
            );
            return Some(
                "this transaction's snapshot predates the node's retained commit history; \
                 nothing was applied, retry"
                    .to_string(),
            );
        }
        let moved = reads.iter().any(|read| {
            self.marks
                .get(&(read.keyspace.clone(), read.key.clone()))
                .is_some_and(|mark| *mark > snapshot)
        });
        moved.then(|| {
            "a row this transaction read changed before it committed; nothing was applied, retry"
                .to_string()
        })
    }

    fn record(&mut self, writes: &[TransactionWrite], t: Timestamp) {
        for write in writes {
            let key = (write.keyspace.clone(), write.key.clone());
            self.marks.insert(key.clone(), t);
            self.by_age.push_back((t, key));
        }
    }

    /// Drop every mark older than `horizon`. A row's mark is removed only when
    /// the expiring entry IS its current mark; a newer write keeps it.
    fn prune(&mut self, horizon: Timestamp) {
        while let Some((t, _)) = self.by_age.front() {
            if *t >= horizon {
                break;
            }
            let Some((t, key)) = self.by_age.pop_front() else {
                break;
            };
            if self.marks.get(&key) == Some(&t) {
                self.marks.remove(&key);
            }
        }
        debug_assert!(self.marks.len() <= self.by_age.len());
        debug_assert!(self.by_age.front().is_none_or(|(t, _)| *t >= horizon));
    }
}

/// Node-wide state shared by every standalone commit on this node. Exactly one
/// instance per node: two would let two transactions validate against
/// different histories, which is a lost update.
pub struct LocalCommitState {
    clock: HybridLogicalClock,
    index: tokio::sync::Mutex<MarkIndex>,
}

impl LocalCommitState {
    /// A fresh history for one node that keeps commit marks for `retention`.
    ///
    /// `retention` must be at least the longest a CQL transaction may stay
    /// open (the registry's configured maximum timeout): a shorter one refuses
    /// live transactions as stale, retryably but spuriously.
    ///
    /// # Panics
    /// On a zero retention, which could prove no snapshot current.
    #[must_use]
    pub fn new(node_id: u64, retention: Duration) -> Self {
        assert!(
            !retention.is_zero(),
            "a zero retention mark index could prove nothing"
        );
        let retention_ns = u64::try_from(retention.as_nanos()).unwrap_or(u64::MAX);
        Self {
            clock: HybridLogicalClock::new(node_id, LOCAL_CLOCK_MAX_DRIFT_NS),
            index: tokio::sync::Mutex::new(MarkIndex {
                marks: HashMap::new(),
                by_age: VecDeque::new(),
                retention_ns,
            }),
        }
    }

    /// How far back this history keeps commit marks.
    pub async fn retention(&self) -> Duration {
        Duration::from_nanos(self.index.lock().await.retention_ns)
    }

    /// Rows that currently hold a commit mark (inspection and tests).
    pub async fn tracked_marks(&self) -> usize {
        self.index.lock().await.marks.len()
    }
}

/// The standalone [`TransactionCommitter`]: validates a CQL transaction's read
/// set against its snapshot and applies its writes atomically, on one node.
pub struct LocalTransactionCommitter {
    state: Arc<LocalCommitState>,
    applier: Arc<dyn StorageApplier>,
    reader: Arc<dyn StorageReader>,
    rows: Arc<dyn RowValidation>,
}

impl LocalTransactionCommitter {
    /// A committer over this node's storage engine and its one shared history.
    #[must_use]
    pub fn new(engine: Arc<StorageEngine>, state: Arc<LocalCommitState>) -> Self {
        Self::with_parts(
            Arc::new(EngineStorageApplier::new(engine.clone())),
            Arc::new(EngineStorageReader::new(engine.clone())),
            Arc::new(EngineRowValidation(engine)),
            state,
        )
    }

    /// A committer over an explicit applier, reader and row validation (tests
    /// record what is applied and serve the rows read and their timestamps).
    #[must_use]
    pub fn with_parts(
        applier: Arc<dyn StorageApplier>,
        reader: Arc<dyn StorageReader>,
        rows: Arc<dyn RowValidation>,
        state: Arc<LocalCommitState>,
    ) -> Self {
        Self {
            state,
            applier,
            reader,
            rows,
        }
    }

    fn apply(&self, writes: &[TransactionWrite], t: Timestamp) -> Result<(), CommitError> {
        if writes.is_empty() {
            return Ok(());
        }
        let mutations = writes
            .iter()
            .map(|write| ApplyMutation {
                data: write.mutation.clone(),
                t,
                deps: Vec::new(),
            })
            .collect();
        self.applier
            .apply_writeset(TxnId(t), mutations)
            .map_err(|error| CommitError {
                reason: format!(
                    "standalone transaction apply failed, nothing acknowledged: {error}"
                ),
            })
    }
}

#[async_trait]
impl TransactionCommitter for LocalTransactionCommitter {
    async fn commit(&self, writes: Vec<TransactionWrite>) -> Result<CommitOutcome, CommitError> {
        self.commit_with_reads(writes, Vec::new(), None)
            .await
            .map(|(outcome, _)| outcome)
    }

    async fn commit_with_reads(
        &self,
        writes: Vec<TransactionWrite>,
        reads: Vec<TransactionRead>,
        snapshot_ts: Option<Timestamp>,
    ) -> Result<(CommitOutcome, CommitReads), CommitError> {
        let mut index = self.state.index.lock().await;
        // Taken under the lock, before validation: the horizon it fixes is
        // the one this commit both validates against and prunes to.
        let t = self.state.clock.now();
        let horizon = index.horizon(t);
        let mut rows = CommitReads::default();
        if !reads.is_empty() {
            let snapshot = snapshot_ts.ok_or_else(|| CommitError {
                reason: "a read set reached the standalone committer without a snapshot; \
                         refusing rather than committing a lost update"
                    .to_string(),
            })?;
            if let Some(reason) = index.stale_reason(&reads, snapshot, horizon) {
                return Ok((CommitOutcome::Aborted { reason }, CommitReads::default()));
            }
            // The marks above cover other transactions; the data check covers
            // every writer, plain writes included (CL-90).
            if let Some(reason) = data_check(self.rows.as_ref(), &reads, snapshot, t)? {
                return Ok((CommitOutcome::Aborted { reason }, CommitReads::default()));
            }
            // Validation proved no commit touched these rows since the snapshot,
            // so the rows as of the snapshot are the values the transaction
            // compared against (CL-92). Read before applying: a failed read
            // refuses with nothing applied.
            rows = read_rows_at(self.reader.as_ref(), &reads, snapshot)?;
        }
        self.apply(&writes, t)?;
        index.record(&writes, t);
        index.prune(horizon);
        Ok((CommitOutcome::Committed, rows))
    }

    /// The snapshot a standalone transaction's reads are validated against.
    /// Taken under the commit lock, so every earlier commit has fully applied.
    async fn begin_postgres_snapshot(&self, _keyspace: &str) -> Result<Timestamp, CommitError> {
        let _serialized = self.state.index.lock().await;
        Ok(self.state.clock.now())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accord::apply::{ApplyError, RowReadError};
    use std::time::Duration;

    #[derive(Default)]
    struct Recording {
        applied: parking_lot::Mutex<Vec<Vec<u8>>>,
    }

    impl StorageApplier for Recording {
        fn apply(&self, _txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError> {
            self.applied.lock().push(mutation.data);
            Ok(())
        }
    }

    /// Serves seeded rows and records the timestamp each read was asked at.
    #[derive(Default)]
    struct Rows {
        seeded: HashMap<Vec<u8>, Vec<u8>>,
        asked_at: parking_lot::Mutex<Vec<Timestamp>>,
        fail: bool,
    }

    impl StorageReader for Rows {
        fn read_row_at(
            &self,
            _keyspace: &str,
            _table: &str,
            key: &[u8],
            t: Timestamp,
        ) -> Result<Option<Vec<u8>>, RowReadError> {
            self.asked_at.lock().push(t);
            if self.fail {
                return Err(RowReadError {
                    reason: "disk read failed".into(),
                });
            }
            Ok(self.seeded.get(key).cloned())
        }

        fn read_clustering_row_at(
            &self,
            keyspace: &str,
            table: &str,
            key: &[u8],
            _clustering: &[u8],
            t: Timestamp,
        ) -> Result<Option<Vec<u8>>, RowReadError> {
            self.read_row_at(keyspace, table, key, t)
        }
    }

    /// Serves a newest write timestamp per row key and records the order of
    /// raise and newest calls.
    #[derive(Default)]
    struct Stamps {
        newest: parking_lot::Mutex<HashMap<Vec<u8>, i64>>,
        calls: parking_lot::Mutex<Vec<(&'static str, i64)>>,
        in_flight: bool,
        unreadable: bool,
    }

    impl RowValidation for Stamps {
        fn raise_watermark(
            &self,
            _keyspace: &str,
            _table: &str,
            _key: &[u8],
            to: i64,
        ) -> Result<Raised, String> {
            self.calls.lock().push(("raise", to));
            Ok(if self.in_flight {
                Raised::Ambiguous
            } else {
                Raised::Proven
            })
        }

        fn newest_write_timestamp(
            &self,
            _keyspace: &str,
            _table: &str,
            key: &[u8],
        ) -> Result<Option<i64>, String> {
            self.calls.lock().push(("newest", 0));
            if self.unreadable {
                return Err("sstable read failed".into());
            }
            Ok(self.newest.lock().get(key).copied())
        }
    }

    fn write(key: &[u8], byte: u8) -> TransactionWrite {
        TransactionWrite {
            keyspace: "trust_zone".into(),
            key: key.to_vec(),
            mutation: vec![byte],
        }
    }

    fn read(key: &[u8]) -> TransactionRead {
        TransactionRead {
            keyspace: "trust_zone".into(),
            table: "zone".into(),
            key: key.to_vec(),
        }
    }

    const RETAIN: Duration = Duration::from_secs(600);

    fn committer(retention: Duration) -> (LocalTransactionCommitter, Arc<Recording>) {
        let (c, applied, _) = committer_reading(retention, Rows::default());
        (c, applied)
    }

    fn committer_stamped(
        stamps: Stamps,
    ) -> (LocalTransactionCommitter, Arc<Recording>, Arc<Stamps>) {
        let applier = Arc::new(Recording::default());
        let stamps = Arc::new(stamps);
        let state = Arc::new(LocalCommitState::new(1, RETAIN));
        (
            LocalTransactionCommitter::with_parts(
                applier.clone(),
                Arc::new(Rows::default()),
                stamps.clone(),
                state,
            ),
            applier,
            stamps,
        )
    }

    /// CL-90, option (c): a PLAIN write (no commit mark) stored after the
    /// snapshot refuses the commit, unapplied; and the watermark is raised to
    /// the commit timestamp BEFORE the newest write is read (`ValReg`).
    #[tokio::test]
    async fn a_plain_write_newer_than_the_snapshot_refuses_unapplied() {
        let (c, applied, stamps) = committer_stamped(Stamps::default());
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        stamps
            .newest
            .lock()
            .insert(b"a".to_vec(), cell_timestamp(snapshot) + 1);
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            aborted_reason(&outcome).contains("changed before it committed"),
            "{outcome:?}"
        );
        assert!(applied.applied.lock().is_empty(), "nothing was applied");
        let calls = stamps.calls.lock().clone();
        assert_eq!(calls.len(), 2, "{calls:?}");
        assert_eq!(
            calls[0].0, "raise",
            "the watermark is raised first: {calls:?}"
        );
        assert!(
            calls[0].1 > cell_timestamp(snapshot),
            "to the commit timestamp"
        );
        assert_eq!(calls[1].0, "newest");
    }

    /// A stored write inside the skew margin of the snapshot cannot be ordered
    /// against it: refused, retryably.
    #[tokio::test]
    async fn a_write_inside_the_skew_margin_refuses() {
        let (c, applied, stamps) = committer_stamped(Stamps::default());
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        stamps
            .newest
            .lock()
            .insert(b"a".to_vec(), cell_timestamp(snapshot));
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            aborted_reason(&outcome).contains("too close"),
            "{outcome:?}"
        );
        assert!(applied.applied.lock().is_empty());
    }

    /// A write older than the margin commits.
    #[tokio::test]
    async fn a_write_older_than_the_margin_commits() {
        let (c, applied, stamps) = committer_stamped(Stamps::default());
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        stamps.newest.lock().insert(
            b"a".to_vec(),
            cell_timestamp(snapshot) - STANDALONE_SKEW_MARGIN_US,
        );
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        assert_eq!(*applied.applied.lock(), vec![vec![5]]);
    }

    /// Fail closed: a plain write in flight on a read row, or a newest write
    /// that cannot be read, refuses; neither is ever a commit.
    #[tokio::test]
    async fn an_in_flight_or_unreadable_row_refuses() {
        let (c, applied, _) = committer_stamped(Stamps {
            in_flight: true,
            ..Stamps::default()
        });
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            aborted_reason(&outcome).contains("in flight"),
            "{outcome:?}"
        );
        assert!(applied.applied.lock().is_empty());

        let (c, applied, _) = committer_stamped(Stamps {
            unreadable: true,
            ..Stamps::default()
        });
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        let refused = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await;
        assert!(refused.is_err(), "unreadable is not absent: {refused:?}");
        assert!(applied.applied.lock().is_empty());
    }

    fn committer_reading(
        retention: Duration,
        rows: Rows,
    ) -> (LocalTransactionCommitter, Arc<Recording>, Arc<Rows>) {
        let applier = Arc::new(Recording::default());
        let rows = Arc::new(rows);
        let state = Arc::new(LocalCommitState::new(1, retention));
        (
            LocalTransactionCommitter::with_parts(
                applier.clone(),
                rows.clone(),
                Arc::new(Stamps::default()),
                state,
            ),
            applier,
            rows,
        )
    }

    /// CL-92 on a standalone node: COMMIT hands back, positionally, the rows
    /// the transaction read, as of its snapshot — the revision a Trust Center
    /// CAS compared against — and `None` for a row that did not exist.
    #[tokio::test]
    async fn standalone_commit_returns_the_rows_the_transaction_read() {
        let rows = Rows {
            seeded: HashMap::from([(b"a".to_vec(), b"revision-1".to_vec())]),
            ..Rows::default()
        };
        let (c, applied, rows) = committer_reading(RETAIN, rows);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        let (outcome, reads) = c
            .commit_with_reads(
                vec![write(b"a", 2)],
                vec![read(b"a"), read(b"never-written")],
                Some(snapshot),
            )
            .await
            .unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        assert_eq!(
            reads.rows,
            vec![Some(b"revision-1".to_vec()), None],
            "one row per staged read, positionally aligned with the read set"
        );
        assert_eq!(
            *rows.asked_at.lock(),
            vec![snapshot, snapshot],
            "the rows are read as of the snapshot the transaction compared against"
        );
        assert_eq!(*applied.applied.lock(), vec![vec![2]]);
    }

    /// A read-back that fails refuses the commit with nothing applied: it is
    /// never reported as an absent row.
    #[tokio::test]
    async fn a_failed_read_back_refuses_with_nothing_applied() {
        let rows = Rows {
            fail: true,
            ..Rows::default()
        };
        let (c, applied, _) = committer_reading(RETAIN, rows);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        let refused = c
            .commit_with_reads(vec![write(b"a", 2)], vec![read(b"a")], Some(snapshot))
            .await;
        assert!(
            refused.is_err(),
            "a failed read is not an absent row: {refused:?}"
        );
        assert!(applied.applied.lock().is_empty(), "nothing was applied");
    }

    #[tokio::test]
    async fn an_untouched_read_commits_and_applies() {
        let (c, applied) = committer(RETAIN);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        assert_eq!(*applied.applied.lock(), vec![vec![5]]);
    }

    #[tokio::test]
    async fn a_read_row_another_transaction_wrote_is_refused_unapplied() {
        let (c, applied) = committer(RETAIN);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        c.commit(vec![write(b"a", 99)]).await.unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            matches!(outcome, CommitOutcome::Aborted { .. }),
            "committing here loses the 99: {outcome:?}"
        );
        assert_eq!(
            *applied.applied.lock(),
            vec![vec![99]],
            "the 5 was never applied"
        );
    }

    #[tokio::test]
    async fn a_write_to_a_different_row_does_not_refuse() {
        let (c, _) = committer(RETAIN);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        c.commit(vec![write(b"b", 1)]).await.unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
    }

    #[tokio::test]
    async fn a_read_set_without_a_snapshot_is_an_error_not_a_commit() {
        let (c, applied) = committer(RETAIN);
        let refused = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], None)
            .await;
        assert!(refused.is_err());
        assert!(applied.applied.lock().is_empty());
    }

    /// Long enough that a step taken right after a wait stays inside the
    /// horizon on a loaded machine, short enough to keep the suite quick.
    const SHORT_RETENTION: Duration = Duration::from_millis(400);

    /// Waits until this node's wall clock is past `retention`, so the next
    /// commit's horizon lies after every timestamp issued before the wait.
    fn outlive(retention: Duration) {
        std::thread::sleep(retention + Duration::from_millis(20));
    }

    fn aborted_reason(outcome: &CommitOutcome) -> &str {
        match outcome {
            CommitOutcome::Aborted { reason } => reason,
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    /// The fail-closed negative control: a snapshot older than the retention
    /// horizon is refused as stale, even though the mark that proved its read
    /// row moved has been pruned. A fresh snapshot then commits.
    #[tokio::test]
    async fn a_snapshot_older_than_the_horizon_is_refused_rather_than_forgetting() {
        let retention = SHORT_RETENTION;
        let (c, _) = committer(retention);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        c.commit(vec![write(b"x", 1)]).await.unwrap();
        outlive(retention);
        // This commit's horizon is past x's mark, so it prunes it.
        c.commit(vec![write(b"y", 2)]).await.unwrap();
        assert_eq!(
            c.state.tracked_marks().await,
            1,
            "x's mark is older than the horizon and was pruned on commit"
        );
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"x")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            aborted_reason(&outcome).contains("retained commit history"),
            "the mark proving x moved was pruned; refusing as stale is the only safe answer: \
             {outcome:?}"
        );
        let fresh = c.begin_postgres_snapshot("ks").await.unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"x")], Some(fresh))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            CommitOutcome::Committed,
            "a retry with a snapshot inside the horizon commits"
        );
    }

    /// A snapshot older than the horizon is refused even when nothing it read
    /// was ever written: the history that could prove it current is gone.
    #[tokio::test]
    async fn a_snapshot_older_than_the_horizon_is_refused_even_for_untouched_rows() {
        let retention = SHORT_RETENTION;
        let (c, applied) = committer(retention);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        outlive(retention);
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], Some(snapshot))
            .await
            .unwrap();
        assert!(aborted_reason(&outcome).contains("retained commit history"));
        assert!(applied.applied.lock().is_empty(), "nothing was applied");
    }

    /// Inside the horizon, a moved row is still refused: the time bound never
    /// trades away a refusal the mark proves.
    #[tokio::test]
    async fn a_snapshot_inside_the_horizon_with_a_moved_row_is_refused() {
        let (c, applied) = committer(Duration::from_secs(600));
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        c.commit(vec![write(b"x", 9)]).await.unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"x", 5)], vec![read(b"x")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            aborted_reason(&outcome).contains("changed before it committed"),
            "{outcome:?}"
        );
        assert_eq!(
            *applied.applied.lock(),
            vec![vec![9]],
            "the 5 never applied"
        );
    }

    /// A key rewritten inside the horizon keeps its NEWER mark when its older
    /// mark expires: pruning removes only the mark that aged out.
    #[tokio::test]
    async fn pruning_an_expired_mark_keeps_a_newer_mark_for_the_same_row() {
        let retention = SHORT_RETENTION;
        let (c, _) = committer(retention);
        c.commit(vec![write(b"x", 1)]).await.unwrap();
        outlive(retention);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        // Rewrites x after the snapshot; also prunes x's first mark.
        c.commit(vec![write(b"x", 2)]).await.unwrap();
        assert_eq!(c.state.tracked_marks().await, 1);
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"x", 3)], vec![read(b"x")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            aborted_reason(&outcome).contains("changed before it committed"),
            "the newer mark must survive the old one's expiry: {outcome:?}"
        );
    }

    #[test]
    #[should_panic(expected = "zero retention")]
    fn a_zero_retention_is_refused_at_construction() {
        let _ = LocalCommitState::new(1, Duration::ZERO);
    }
}

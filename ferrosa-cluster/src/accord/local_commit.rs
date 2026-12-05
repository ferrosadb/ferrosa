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
//! The mark index is BOUNDED ([`MAX_TRACKED_KEYS`]). When it fills, it is
//! cleared and its newest mark becomes a FLOOR: any snapshot older than the
//! floor is refused as stale. That trades a spurious, logged, retryable abort
//! for a bounded structure. It never trades away a refusal.
//!
//! [`AccordTransactionCommitter`]: crate::accord::transaction_commit::AccordTransactionCommitter

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use ferrosa_common::accord::{HybridLogicalClock, Timestamp, TxnId};
use ferrosa_storage::accord::{
    CommitError, CommitOutcome, CommitReads, TransactionCommitter, TransactionRead,
    TransactionWrite,
};
use ferrosa_storage::StorageEngine;

use crate::accord::apply::{
    ApplyMutation, EngineStorageApplier, EngineStorageReader, StorageApplier, StorageReader,
};
use crate::accord::transaction_commit::read_rows_at;

/// Most `(keyspace, partition key)` marks held before the index folds into a
/// floor. Sized for a single-user node's working set of recently written rows.
pub const MAX_TRACKED_KEYS: usize = 65_536;

/// Largest tolerated HLC drift for the standalone clock, in nanoseconds. A
/// single node merges no remote timestamps, so this only bounds the clock's
/// own validation.
const LOCAL_CLOCK_MAX_DRIFT_NS: u64 = 500_000_000;

/// The commit history a standalone node's transactions validate against.
struct MarkIndex {
    marks: HashMap<(String, Vec<u8>), Timestamp>,
    /// Snapshots older than this are refused: the marks that could have proved
    /// them current were folded away.
    floor: Option<Timestamp>,
    capacity: usize,
}

impl MarkIndex {
    fn stale_reason(&self, reads: &[TransactionRead], snapshot: Timestamp) -> Option<String> {
        if let Some(floor) = self.floor.filter(|floor| *floor > snapshot) {
            tracing::warn!(
                ?floor,
                ?snapshot,
                "standalone transaction refused: its snapshot predates the folded commit \
                 history, so its read set cannot be proven current; the client retries"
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
            self.marks
                .insert((write.keyspace.clone(), write.key.clone()), t);
        }
        if self.marks.len() > self.capacity {
            tracing::warn!(
                tracked = self.marks.len(),
                capacity = self.capacity,
                "standalone transaction mark index full: folding it into a floor; \
                 transactions whose snapshot predates it will be refused once and retried"
            );
            self.marks.clear();
            self.floor = Some(t);
        }
        debug_assert!(self.marks.len() <= self.capacity);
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
    /// A fresh history for one node.
    #[must_use]
    pub fn new(node_id: u64) -> Self {
        Self::with_capacity(node_id, MAX_TRACKED_KEYS)
    }

    /// A fresh history with an explicit mark capacity (tests drive the fold).
    #[must_use]
    pub fn with_capacity(node_id: u64, capacity: usize) -> Self {
        assert!(
            capacity > 0,
            "a zero-capacity mark index could prove nothing"
        );
        Self {
            clock: HybridLogicalClock::new(node_id, LOCAL_CLOCK_MAX_DRIFT_NS),
            index: tokio::sync::Mutex::new(MarkIndex {
                marks: HashMap::new(),
                floor: None,
                capacity,
            }),
        }
    }
}

impl Default for LocalCommitState {
    fn default() -> Self {
        Self::new(0)
    }
}

/// The standalone [`TransactionCommitter`]: validates a CQL transaction's read
/// set against its snapshot and applies its writes atomically, on one node.
pub struct LocalTransactionCommitter {
    state: Arc<LocalCommitState>,
    applier: Arc<dyn StorageApplier>,
    reader: Arc<dyn StorageReader>,
}

impl LocalTransactionCommitter {
    /// A committer over this node's storage engine and its one shared history.
    #[must_use]
    pub fn new(engine: Arc<StorageEngine>, state: Arc<LocalCommitState>) -> Self {
        Self::with_parts(
            Arc::new(EngineStorageApplier::new(engine.clone())),
            Arc::new(EngineStorageReader::new(engine)),
            state,
        )
    }

    /// A committer over an explicit applier and reader (tests record what is
    /// applied and serve the rows read).
    #[must_use]
    pub fn with_parts(
        applier: Arc<dyn StorageApplier>,
        reader: Arc<dyn StorageReader>,
        state: Arc<LocalCommitState>,
    ) -> Self {
        Self {
            state,
            applier,
            reader,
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
        let mut rows = CommitReads::default();
        if !reads.is_empty() {
            let snapshot = snapshot_ts.ok_or_else(|| CommitError {
                reason: "a read set reached the standalone committer without a snapshot; \
                         refusing rather than committing a lost update"
                    .to_string(),
            })?;
            if let Some(reason) = index.stale_reason(&reads, snapshot) {
                return Ok((CommitOutcome::Aborted { reason }, CommitReads::default()));
            }
            // Validation proved no commit touched these rows since the snapshot,
            // so the rows as of the snapshot are the values the transaction
            // compared against (CL-92). Read before applying: a failed read
            // refuses with nothing applied.
            rows = read_rows_at(self.reader.as_ref(), &reads, snapshot)?;
        }
        let t = self.state.clock.now();
        self.apply(&writes, t)?;
        index.record(&writes, t);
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

    fn committer(capacity: usize) -> (LocalTransactionCommitter, Arc<Recording>) {
        let (c, applied, _) = committer_reading(capacity, Rows::default());
        (c, applied)
    }

    fn committer_reading(
        capacity: usize,
        rows: Rows,
    ) -> (LocalTransactionCommitter, Arc<Recording>, Arc<Rows>) {
        let applier = Arc::new(Recording::default());
        let rows = Arc::new(rows);
        let state = Arc::new(LocalCommitState::with_capacity(1, capacity));
        (
            LocalTransactionCommitter::with_parts(applier.clone(), rows.clone(), state),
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
        let (c, applied, rows) = committer_reading(16, rows);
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
        let (c, applied, _) = committer_reading(16, rows);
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
        let (c, applied) = committer(16);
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
        let (c, applied) = committer(16);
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
        let (c, _) = committer(16);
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
        let (c, applied) = committer(16);
        let refused = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"a")], None)
            .await;
        assert!(refused.is_err());
        assert!(applied.applied.lock().is_empty());
    }

    #[tokio::test]
    async fn a_folded_history_refuses_an_older_snapshot_rather_than_forgetting() {
        let (c, _) = committer(1);
        let snapshot = c.begin_postgres_snapshot("ks").await.unwrap();
        // Two distinct keys overflow a capacity of one and fold the index.
        c.commit(vec![write(b"x", 1), write(b"y", 2)])
            .await
            .unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"x")], Some(snapshot))
            .await
            .unwrap();
        assert!(
            matches!(outcome, CommitOutcome::Aborted { .. }),
            "the mark proving x moved was folded away; refusing is the only safe answer"
        );
        let fresh = c.begin_postgres_snapshot("ks").await.unwrap();
        let (outcome, _) = c
            .commit_with_reads(vec![write(b"a", 5)], vec![read(b"x")], Some(fresh))
            .await
            .unwrap();
        assert_eq!(
            outcome,
            CommitOutcome::Committed,
            "a retry after the fold commits"
        );
    }
}

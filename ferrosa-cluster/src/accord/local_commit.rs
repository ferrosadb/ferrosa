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
//!   apply path uses, at the commit timestamp, while the lock is held.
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

use crate::accord::apply::{ApplyMutation, EngineStorageApplier, StorageApplier};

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
        assert!(capacity > 0, "a zero-capacity mark index could prove nothing");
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
}

impl LocalTransactionCommitter {
    /// A committer over this node's storage engine and its one shared history.
    #[must_use]
    pub fn new(engine: Arc<StorageEngine>, state: Arc<LocalCommitState>) -> Self {
        Self::with_applier(Arc::new(EngineStorageApplier::new(engine)), state)
    }

    /// A committer over an explicit applier (tests record what is applied).
    #[must_use]
    pub fn with_applier(applier: Arc<dyn StorageApplier>, state: Arc<LocalCommitState>) -> Self {
        Self { state, applier }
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
                reason: format!("standalone transaction apply failed, nothing acknowledged: {error}"),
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
        if !reads.is_empty() {
            let snapshot = snapshot_ts.ok_or_else(|| CommitError {
                reason: "a read set reached the standalone committer without a snapshot; \
                         refusing rather than committing a lost update"
                    .to_string(),
            })?;
            if let Some(reason) = index.stale_reason(&reads, snapshot) {
                return Ok((CommitOutcome::Aborted { reason }, CommitReads::default()));
            }
        }
        let t = self.state.clock.now();
        self.apply(&writes, t)?;
        index.record(&writes, t);
        // As on the Accord path, the rows themselves are the SELECT's to return;
        // claiming anything about them here would fabricate absence.
        Ok((CommitOutcome::Committed, CommitReads::default()))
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
    use crate::accord::apply::ApplyError;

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
        let applier = Arc::new(Recording::default());
        let state = Arc::new(LocalCommitState::with_capacity(1, capacity));
        (
            LocalTransactionCommitter::with_applier(applier.clone(), state),
            applier,
        )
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
        assert_eq!(*applied.applied.lock(), vec![vec![99]], "the 5 was never applied");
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
        c.commit(vec![write(b"x", 1), write(b"y", 2)]).await.unwrap();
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
        assert_eq!(outcome, CommitOutcome::Committed, "a retry after the fold commits");
    }
}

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

//! Session-level state for CQL connections.
//!
//! Tracks transaction state (Accord transactions) and validates statement
//! transitions. Nested transactions are rejected. DDL inside transactions
//! is rejected.

use std::time::{Duration, Instant};

use crate::error::CqlError;
use ferrosa_storage::accord::{
    CommitOutcome, CommitReads, TransactionCommitter, TransactionRead, TransactionWrite,
};
use ferrosa_storage::{BatchOp, StorageEngine};

/// Per-connection **explicit-transaction state machine** (spec URS-QEC-B02).
///
/// This is the connection-level machine that backs Bolt
/// `BEGIN` / `RUN` / `COMMIT` / `ROLLBACK` (and, in future, an analogous CQL
/// explicit-transaction surface). It deliberately separates *staging* from
/// *durability*:
///
/// * [`begin`](Self::begin) opens a transaction (assigns a `tx_id`, defers all
///   execution); a second `begin` while open FAILS LOUD (no nested tx).
/// * [`stage`](Self::stage) queues a [`BatchOp`] produced by a `RUN`/`PULL`
///   write **without** touching durable storage. Staging outside an open tx
///   FAILS LOUD.
/// * Reads inside the tx see the connection's own staged writes via
///   [`staged_ops`](Self::staged_ops).
/// * [`commit`](Self::commit) materializes a `BatchTxn` from the engine's
///   `begin_batch()`, stages every queued op onto it, and calls
///   `BatchTxn::commit` — an **atomic, durable, all-or-nothing** apply. On any
///   engine error it returns `Err` and the connection has persisted *nothing*
///   (URS-QEC-X01: never ack a transaction we didn't persist).
/// * [`rollback`](Self::rollback) discards the staged ops (`BatchTxn::abort`
///   semantics — nothing was ever written).
///
/// ## Timeout enforcement (URS-QEC-B03)
///
/// A transaction may be opened with a deadline via
/// [`begin_with_timeout`](Self::begin_with_timeout) (Bolt's `tx_timeout`
/// metadata). Once the deadline passes, the next [`stage`](Self::stage) or
/// [`commit`](Self::commit) **aborts** the transaction (discards every staged
/// write, closes the tx) and FAILS LOUD with [`crate::error::CqlErrorKind::TransactionTimeout`].
/// A timed-out `COMMIT` therefore persists *nothing* — the server never acks a
/// transaction whose budget it blew (URS-QEC-X01, fail-loud, never fake). A
/// transaction opened via plain [`begin`](Self::begin) has no deadline and
/// never expires.
///
/// Staging holds an owned `Vec<BatchOp>` rather than a live `BatchTxn` so the
/// machine does not borrow the engine across `RUN` round-trips; the borrowing
/// `BatchTxn` is materialized only for the duration of `commit`.
#[derive(Debug, Default)]
pub struct ConnTxn {
    /// `Some(tx_id)` while a transaction is open; `None` otherwise.
    open: Option<u64>,
    /// Writes staged by `RUN`/`PULL` since `begin`, in submission order.
    staged: Vec<BatchOp>,
    /// Per-transaction deadline. `Some((deadline, budget))` when the open tx was
    /// started with a timeout; `None` for an unbounded transaction.
    deadline: Option<(Instant, Duration)>,
}

impl ConnTxn {
    /// A fresh connection with no open transaction.
    pub fn new() -> Self {
        Self::default()
    }

    /// `true` while a transaction is open.
    pub fn is_open(&self) -> bool {
        self.open.is_some()
    }

    /// The open transaction's id, if any.
    pub fn tx_id(&self) -> Option<u64> {
        self.open
    }

    /// Open an explicit transaction with **no timeout** (unbounded). FAILS LOUD
    /// on a nested `BEGIN`.
    pub fn begin(&mut self, tx_id: u64) -> Result<(), CqlError> {
        self.begin_inner(tx_id, None)
    }

    /// Open an explicit transaction with a per-transaction `timeout`
    /// (URS-QEC-B03; Bolt `tx_timeout`). After `timeout` elapses, the next
    /// `stage`/`commit` aborts the tx and FAILS LOUD with
    /// [`crate::error::CqlErrorKind::TransactionTimeout`]. FAILS LOUD on a nested `BEGIN`.
    pub fn begin_with_timeout(&mut self, tx_id: u64, timeout: Duration) -> Result<(), CqlError> {
        self.begin_inner(tx_id, Some(timeout))
    }

    fn begin_inner(&mut self, tx_id: u64, timeout: Option<Duration>) -> Result<(), CqlError> {
        if self.open.is_some() {
            return Err(CqlError::Invalid(
                "BEGIN received while a transaction is already open (nested transactions \
                 are not supported)"
                    .to_string(),
            ));
        }
        self.open = Some(tx_id);
        self.staged.clear();
        self.deadline = timeout.map(|budget| (Instant::now() + budget, budget));
        Ok(())
    }

    /// If the open transaction has a deadline that has passed, ABORT it (discard
    /// staged writes, close the tx) and return the timeout error. Otherwise
    /// `Ok(())`. This is the single enforcement point shared by `stage` and
    /// `commit` so a timed-out transaction can never make progress.
    fn check_deadline(&mut self) -> Result<(), CqlError> {
        if let Some((deadline, budget)) = self.deadline {
            let now = Instant::now();
            if now >= deadline {
                let elapsed = now.duration_since(deadline) + budget;
                self.abort_state();
                return Err(CqlError::from(
                    crate::error::CqlErrorKind::TransactionTimeout {
                        timeout_ms: budget.as_millis() as u64,
                        elapsed_ms: elapsed.as_millis() as u64,
                    },
                ));
            }
        }
        Ok(())
    }

    /// Reset the machine to the no-open-transaction state, discarding any staged
    /// writes. Used by abort/commit/rollback — nothing staged is ever persisted
    /// by this call.
    fn abort_state(&mut self) {
        self.staged.clear();
        self.open = None;
        self.deadline = None;
    }

    /// Stage a write onto the open transaction's batch. FAILS LOUD if no
    /// transaction is open (a `RUN` write must not silently escape the tx) or if
    /// the transaction's timeout has already elapsed (URS-QEC-B03) — in which
    /// case the transaction is aborted and nothing is staged.
    pub fn stage(&mut self, op: BatchOp) -> Result<(), CqlError> {
        if self.open.is_none() {
            return Err(CqlError::Invalid(
                "write staged with no open explicit transaction".to_string(),
            ));
        }
        self.check_deadline()?;
        self.staged.push(op);
        Ok(())
    }

    /// The connection's own staged writes (read-your-own-writes inside the tx).
    pub fn staged_ops(&self) -> &[BatchOp] {
        &self.staged
    }

    /// Atomically commit the staged batch via the storage primitive.
    ///
    /// Opens a `BatchTxn` from `engine.begin_batch()`, stages every queued op,
    /// and calls `BatchTxn::commit` (single atomic, durable apply). On engine
    /// error the connection state is still reset (the tx is over) but the `Err`
    /// is returned so the caller emits a Bolt `FAILURE` — the transaction is
    /// **not** acknowledged as committed (URS-QEC-X01, fail-loud, no partial).
    ///
    /// FAILS LOUD if no transaction is open.
    pub fn commit(&mut self, engine: &StorageEngine) -> Result<(), CqlError> {
        if self.open.is_none() {
            return Err(CqlError::Invalid(
                "COMMIT received with no open explicit transaction".to_string(),
            ));
        }
        // Enforce the per-tx timeout BEFORE persisting: a transaction whose
        // budget has elapsed is aborted and FAILS LOUD — nothing is committed
        // (URS-QEC-B03, fail-loud, never fake).
        self.check_deadline()?;
        // Take ownership of the staged ops and close the tx regardless of
        // outcome — a commit attempt ends the transaction either way.
        let ops = std::mem::take(&mut self.staged);
        self.open = None;
        self.deadline = None;

        let mut batch = engine.begin_batch();
        for op in ops {
            batch.stage(op);
        }
        // BatchTxn::commit is atomic + durable + all-or-nothing; propagate any
        // error so the caller never acks a transaction that did not persist.
        batch.commit()?;
        Ok(())
    }

    /// Abort the open transaction, discarding all staged writes. Nothing was
    /// ever written, so this is pure in-memory cleanup. FAILS LOUD if no
    /// transaction is open.
    pub fn rollback(&mut self) -> Result<(), CqlError> {
        if self.open.is_none() {
            return Err(CqlError::Invalid(
                "ROLLBACK received with no open explicit transaction".to_string(),
            ));
        }
        self.abort_state();
        Ok(())
    }
}

/// Join every staged write to one partition into ONE write, in staging order.
///
/// Each statement stages its own mutation. The applier moves a mutation's
/// timestamps to the agreed time keeping their order, but it sees one mutation
/// at a time; two statements on one row in separate mutations both landed at
/// the agreed stamp and tied, so a DELETE then an INSERT, or an INSERT then a
/// DELETE, resolved by the tie rule instead of the order the client sent them
/// (t_caa4846c). Joined, the statements' own stamps (strictly increasing, see
/// [`CqlTransaction::claim_write_timestamp`]) order them.
///
/// Writes are grouped by keyspace and key first; only a key staged more than
/// once has its mutation headers read, to tell tables apart. Bounded by the
/// transaction's statement cap.
fn join_partition_writes(writes: Vec<TransactionWrite>) -> Result<Vec<TransactionWrite>, CqlError> {
    use std::collections::hash_map::Entry;
    use std::collections::HashMap;
    // Per (keyspace, key): the indices into `groups` of each table's group.
    let mut by_key: HashMap<(String, Vec<u8>), Vec<usize>> = HashMap::with_capacity(writes.len());
    // Each group: the writes of one partition, in staging order.
    let mut groups: Vec<Vec<TransactionWrite>> = Vec::with_capacity(writes.len());
    for write in writes {
        let slot = match by_key.entry((write.keyspace.clone(), write.key.clone())) {
            Entry::Vacant(vacant) => {
                vacant.insert(vec![groups.len()]);
                groups.push(vec![write]);
                continue;
            }
            Entry::Occupied(occupied) => occupied.into_mut(),
        };
        let mut home = None;
        for &group in slot.iter() {
            match ferrosa_storage::Mutation::concat_serialized_partition(&[
                &groups[group][0].mutation,
                &write.mutation,
            ]) {
                Ok(_) => {
                    home = Some(group);
                    break;
                }
                Err(ferrosa_storage::MutationError::PartitionMismatch { field: "table" }) => {}
                Err(error) => {
                    return Err(CqlError::ServerError(format!(
                        "could not join this transaction's writes to one partition: {error}"
                    )))
                }
            }
        }
        match home {
            Some(group) => groups[group].push(write),
            None => {
                slot.push(groups.len());
                groups.push(vec![write]);
            }
        }
    }
    groups
        .into_iter()
        .map(|mut group| {
            if group.len() == 1 {
                return Ok(group.remove(0));
            }
            let parts: Vec<&[u8]> = group.iter().map(|w| w.mutation.as_slice()).collect();
            let mutation = ferrosa_storage::Mutation::concat_serialized_partition(&parts).map_err(
                |error| {
                    CqlError::ServerError(format!(
                        "could not join this transaction's writes to one partition: {error}"
                    ))
                },
            )?;
            let first = group.swap_remove(0);
            Ok(TransactionWrite { mutation, ..first })
        })
        .collect()
}

/// Per-connection buffer for a **cluster-wide** CQL `BEGIN`/`COMMIT` transaction.
///
/// Distinct from [`ConnTxn`] (which commits a *local* atomic batch on the single
/// engine for Bolt): this buffers DML between `BEGIN` and `COMMIT` and, on
/// `COMMIT`, commits the WHOLE write-set as one multi-key Accord transaction via
/// the injected [`TransactionCommitter`] (ADR-021). `ROLLBACK` drops the buffer.
///
/// FAIL-LOUD (URS-QEC-X01): a failed commit returns `Err` and the transaction is
/// closed — the server never acks a transaction it did not commit. A statement
/// that fails *inside* a transaction poisons it: the next `COMMIT` fails loud
/// rather than committing a partial write-set.
pub struct CqlTransaction {
    open: bool,
    /// Set when a buffered statement failed (or the write-set cap was hit): the
    /// transaction can no longer commit, so a partial write-set is never
    /// committed. The client must `ROLLBACK` and retry.
    poisoned: bool,
    buffer: Vec<TransactionWrite>,
    /// Buffered `SELECT`s inside the transaction. Evaluated at the transaction's
    /// agreed commit timestamp and returned from `COMMIT` (read-in-transaction),
    /// positionally aligned with the rows in [`CommitReads`].
    reads: Vec<TransactionRead>,
    /// Set when a statement read something whose key set cannot be expressed
    /// (a scan, a system table). A COMMIT that also wrote refuses, because an
    /// unvalidated read beside a write is the lost-update shape (t_362e2e8b).
    unvalidated_read: bool,
    /// The snapshot this transaction's reads were taken at, from
    /// `begin_postgres_snapshot` at `BEGIN`. `None` before the barrier is taken
    /// (and on a bare `CqlTransaction` used without a committer), in which case
    /// COMMIT cannot validate the read set and refuses rather than committing a
    /// lost update (t_45a5ff18).
    snapshot: Option<ferrosa_common::accord::Timestamp>,
    /// Which committer issued `snapshot`. A snapshot is only comparable with the
    /// history that issued it, so COMMIT refuses when the node's committer
    /// changed underneath the transaction (standalone -> cluster) (ADR-025).
    snapshot_origin: Option<SnapshotOrigin>,
    max_statements: usize,
    /// The highest timestamp handed to a statement of this transaction. Each
    /// statement is stamped strictly above the last, so stage order is stamp
    /// order even for two statements in one microsecond or across a clock
    /// step back (t_caa4846c). `i64::MIN` before the first.
    write_floor: i64,
}

/// The commit history a transaction's snapshot belongs to (ADR-025).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotOrigin {
    /// Taken through Accord (`begin_postgres_snapshot` on a cluster committer).
    Accord,
    /// Taken from this node's standalone commit history.
    Local,
}

/// Max DML writes buffered in one transaction before it is poisoned. A client
/// must not be able to OOM the server with an unbounded open `BEGIN` (Power-of-10
/// Rule 3: every server-side dynamic collection has a hard cap).
pub const DEFAULT_MAX_TXN_STATEMENTS: usize = 10_000;

impl Default for CqlTransaction {
    fn default() -> Self {
        Self::with_write_limit(DEFAULT_MAX_TXN_STATEMENTS)
    }
}

impl CqlTransaction {
    /// A fresh connection with no open transaction.
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn with_write_limit(max_statements: usize) -> Self {
        debug_assert!(max_statements > 0);
        Self {
            open: false,
            poisoned: false,
            buffer: Vec::new(),
            reads: Vec::new(),
            unvalidated_read: false,
            snapshot: None,
            snapshot_origin: None,
            max_statements,
            write_floor: i64::MIN,
        }
    }

    /// `true` while a transaction is open.
    pub fn is_open(&self) -> bool {
        self.open
    }

    /// Number of DML writes buffered so far.
    pub fn staged_len(&self) -> usize {
        self.buffer.len()
    }

    /// `BEGIN`: open a transaction. FAILS LOUD on a nested `BEGIN`.
    pub fn begin(&mut self) -> Result<(), CqlError> {
        if self.open {
            return Err(CqlError::Invalid(
                "nested transactions are not supported".to_string(),
            ));
        }
        self.open = true;
        self.poisoned = false;
        self.buffer.clear();
        self.reads.clear();
        self.snapshot = None;
        self.snapshot_origin = None;
        self.write_floor = i64::MIN;
        Ok(())
    }

    /// The timestamp the next staged statement writes at: `now_micros`, or two
    /// above the last statement's when the clock has not moved past it. Two,
    /// because a whole-value collection write also stamps its tombstone one
    /// below its own timestamp, and that must still clear the last statement.
    pub fn claim_write_timestamp(&mut self, now_micros: i64) -> i64 {
        let stamp = now_micros.max(self.write_floor.saturating_add(2));
        debug_assert!(stamp > self.write_floor.saturating_add(1));
        self.write_floor = stamp;
        stamp
    }

    /// Record the snapshot this transaction's reads are taken at.
    ///
    /// Taken once, at `BEGIN`, by the handler that owns the committer: it is
    /// `begin_postgres_snapshot`, which publishes an Accord barrier so the
    /// snapshot has a position in the same order the writes will be ordered in.
    /// A later write to any row this transaction reads is then ordered after the
    /// snapshot and PreAccept refuses the commit.
    pub fn take_snapshot(
        &mut self,
        snapshot: ferrosa_common::accord::Timestamp,
        origin: SnapshotOrigin,
    ) {
        self.snapshot = Some(snapshot);
        self.snapshot_origin = Some(origin);
    }

    /// Which commit history issued this transaction's snapshot, if one was taken.
    #[must_use]
    pub fn snapshot_origin(&self) -> Option<SnapshotOrigin> {
        self.snapshot_origin
    }

    /// The snapshot this transaction's reads are taken at, if it was taken.
    #[must_use]
    pub fn snapshot(&self) -> Option<ferrosa_common::accord::Timestamp> {
        self.snapshot
    }

    /// Buffer one DML write. FAILS LOUD (and POISONS the transaction) if no
    /// transaction is open or the write-set cap is exceeded.
    pub fn stage(&mut self, write: TransactionWrite) -> Result<(), CqlError> {
        if !self.open {
            return Err(CqlError::Invalid(
                "DML staged outside of a transaction".to_string(),
            ));
        }
        if self.buffer.len() >= self.max_statements {
            self.poisoned = true;
            return Err(CqlError::Invalid(format!(
                "transaction write-set exceeds the {}-write limit; ROLLBACK required",
                self.max_statements
            )));
        }
        self.buffer.push(write);
        Ok(())
    }

    /// Buffer one `SELECT` read. FAILS LOUD (and POISONS the transaction) if no
    /// transaction is open or the combined statement cap is exceeded — reads
    /// count against the same bound as writes so an open `BEGIN` can never grow
    /// unboundedly (Power-of-10 Rule 3).
    pub fn stage_read(&mut self, read: TransactionRead) -> Result<(), CqlError> {
        if !self.open {
            return Err(CqlError::Invalid(
                "SELECT staged outside of a transaction".to_string(),
            ));
        }
        if self.buffer.len() + self.reads.len() >= self.max_statements {
            self.poisoned = true;
            return Err(CqlError::Invalid(format!(
                "transaction statement-set exceeds the {}-statement limit; ROLLBACK required",
                self.max_statements
            )));
        }
        self.reads.push(read);
        Ok(())
    }

    /// Record that this transaction read something with no expressible key set.
    pub fn mark_unvalidated_read(&mut self) {
        self.unvalidated_read = true;
    }

    /// The `SELECT` reads buffered so far, in staging order: the order COMMIT
    /// returns their rows in.
    pub fn staged_reads(&self) -> &[TransactionRead] {
        &self.reads
    }

    /// Number of `SELECT` reads buffered so far.
    pub fn staged_reads_len(&self) -> usize {
        self.reads.len()
    }

    /// Mark the open transaction un-committable after a statement failed inside
    /// it (e.g. a DML that could not be encoded). The next `COMMIT` fails loud
    /// rather than committing an incomplete write-set. No-op outside a txn.
    pub fn poison(&mut self) {
        if self.open {
            self.poisoned = true;
        }
    }

    /// `COMMIT`: commit the buffered write-set via `committer`, then close the
    /// transaction. FAILS LOUD if no transaction is open, or if the transaction
    /// was poisoned by an earlier failed statement (never commit a partial
    /// write-set). The buffer is drained and the transaction closed regardless of
    /// outcome — a failed commit is surfaced as `Err` (never silently retried or
    /// acked), a clean abort as the returned [`CommitOutcome`].
    pub async fn commit(
        &mut self,
        committer: &dyn TransactionCommitter,
    ) -> Result<(CommitOutcome, CommitReads), CqlError> {
        if !self.open {
            return Err(CqlError::Invalid(
                "COMMIT outside of a transaction".to_string(),
            ));
        }
        if self.poisoned {
            self.buffer.clear();
            self.reads.clear();
            self.open = false;
            self.poisoned = false;
            self.unvalidated_read = false;
            return Err(CqlError::Invalid(
                "transaction aborted by an earlier failed statement; ROLLBACK required".to_string(),
            ));
        }
        // A read this transaction could not key beside a write is the lost-update
        // shape (t_362e2e8b): the row it read may have changed and nothing can
        // prove otherwise. Refuse loudly rather than commit the write.
        if self.unvalidated_read && !self.buffer.is_empty() {
            self.buffer.clear();
            self.reads.clear();
            self.open = false;
            self.unvalidated_read = false;
            return Err(CqlError::Invalid(
                "this transaction read a range or a system table and then wrote, so its \
                 read set cannot be validated at COMMIT; name a partition key or ROLLBACK"
                    .to_string(),
            ));
        }
        // A read set cannot be validated without the snapshot the reads were
        // taken at. Committing anyway is the lost update itself (t_362e2e8b), so
        // refuse rather than report a success nobody can justify. The handler
        // takes the snapshot at BEGIN; this only fires when a caller drove
        // `CqlTransaction` directly without doing so.
        if !self.reads.is_empty() && self.snapshot.is_none() {
            self.buffer.clear();
            self.reads.clear();
            self.open = false;
            return Err(CqlError::Invalid(
                "this transaction read rows but took no snapshot at BEGIN, so its read set \
                 cannot be validated at COMMIT; ROLLBACK and retry"
                    .to_string(),
            ));
        }
        let writes = join_partition_writes(std::mem::take(&mut self.buffer));
        let reads = std::mem::take(&mut self.reads);
        let snapshot = self.snapshot.take();
        self.snapshot_origin = None;
        self.open = false;
        self.unvalidated_read = false;
        let writes = writes?;
        committer
            .commit_with_reads(writes, reads, snapshot)
            .await
            .map_err(|e| CqlError::ServerError(format!("transaction commit failed: {}", e.reason)))
    }

    /// `ROLLBACK`: discard the buffer and close. FAILS LOUD if not open.
    pub fn rollback(&mut self) -> Result<(), CqlError> {
        if !self.open {
            return Err(CqlError::Invalid(
                "ROLLBACK outside of a transaction".to_string(),
            ));
        }
        self.buffer.clear();
        self.reads.clear();
        self.open = false;
        self.poisoned = false;
        self.unvalidated_read = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tw(ks: &str, key: &[u8]) -> TransactionWrite {
        TransactionWrite {
            keyspace: ks.to_string(),
            key: key.to_vec(),
            mutation: b"m".to_vec(),
        }
    }

    fn tr(ks: &str, table: &str, key: &[u8]) -> TransactionRead {
        TransactionRead {
            keyspace: ks.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
        }
    }

    #[test]
    fn cql_txn_begin_stage_rollback() {
        let mut tx = CqlTransaction::new();
        assert!(!tx.is_open());
        tx.begin().unwrap();
        assert!(tx.is_open());
        assert!(tx.begin().is_err(), "nested BEGIN must fail loud");
        tx.stage(tw("ks", b"a")).unwrap();
        tx.stage(tw("ks", b"b")).unwrap();
        assert_eq!(tx.staged_len(), 2);
        tx.rollback().unwrap();
        assert!(!tx.is_open());
        assert_eq!(tx.staged_len(), 0, "ROLLBACK drops the buffer");
    }

    /// Each statement stamps strictly above the last, two apart, whatever the
    /// clock says: a repeat of one microsecond or a step back still orders the
    /// statements as staged (t_caa4846c). BEGIN starts the floor over.
    #[test]
    fn claimed_write_timestamps_follow_stage_order() {
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        assert_eq!(
            tx.claim_write_timestamp(100),
            100,
            "the clock, when it is ahead"
        );
        assert_eq!(tx.claim_write_timestamp(100), 102, "the same microsecond");
        assert_eq!(tx.claim_write_timestamp(50), 104, "a clock step back");
        assert_eq!(tx.claim_write_timestamp(500), 500);
        tx.rollback().unwrap();
        tx.begin().unwrap();
        assert_eq!(
            tx.claim_write_timestamp(10),
            10,
            "a new transaction starts over"
        );
    }

    /// One serialized single-row mutation of `ks.<table>` at partition `key`.
    fn partition_write(table: &str, key: &[u8], ck: u8, ts: i64) -> TransactionWrite {
        let mutation = ferrosa_storage::Mutation::new(
            "ks".to_string(),
            table.to_string(),
            ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(key.to_vec())),
            vec![std::sync::Arc::new(ferrosa_sstable::types::Row {
                clustering: vec![ck],
                cells: vec![(0, ferrosa_common::CellValue::live(vec![ck], ts))],
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(ts),
            })],
            ts,
        );
        let mut bytes = vec![0u8; mutation.serialized_size()];
        mutation.serialize_into(&mut bytes);
        TransactionWrite {
            keyspace: "ks".to_string(),
            key: key.to_vec(),
            mutation: bytes,
        }
    }

    /// Writes to one partition join into one, in staging order; another
    /// table at the same key and another key each stay their own write.
    #[test]
    fn writes_to_one_partition_join_in_staging_order() {
        let joined = join_partition_writes(vec![
            partition_write("t", b"k", 1, 10),
            partition_write("u", b"k", 7, 11),
            partition_write("t", b"j", 9, 12),
            partition_write("t", b"k", 2, 13),
            partition_write("t", b"k", 3, 15),
        ])
        .expect("join");
        let decoded: Vec<ferrosa_storage::Mutation> = joined
            .iter()
            .map(|w| ferrosa_storage::Mutation::deserialize_from(&w.mutation).expect("decodes"))
            .collect();
        let shape: Vec<(&str, &[u8], Vec<u8>)> = decoded
            .iter()
            .map(|m| {
                (
                    m.table.as_str(),
                    m.key.key.as_bytes(),
                    m.rows.iter().map(|r| r.clustering[0]).collect(),
                )
            })
            .collect();
        assert_eq!(
            shape,
            vec![
                ("t", b"k".as_slice(), vec![1, 2, 3]),
                ("u", b"k".as_slice(), vec![7]),
                ("t", b"j".as_slice(), vec![9]),
            ],
            "ks.t:k joins its three statements in order; the rest stay apart"
        );
        assert_eq!(decoded[0].timestamp, 15, "the joined write's latest stamp");
        assert_eq!(joined[0].key, b"k".to_vec());
    }

    #[test]
    fn cql_txn_stage_and_rollback_outside_fail() {
        let mut tx = CqlTransaction::new();
        assert!(tx.stage(tw("ks", b"a")).is_err());
        assert!(tx.rollback().is_err());
    }

    #[tokio::test]
    async fn cql_txn_commit_sends_buffer_to_committer_and_closes() {
        use ferrosa_storage::accord::MockTransactionCommitter;
        let committer = MockTransactionCommitter::new();
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.stage(tw("ks", b"a")).unwrap();
        tx.stage(tw("ks", b"b")).unwrap();

        let (outcome, _reads) = tx.commit(&committer).await.unwrap();

        assert_eq!(outcome, CommitOutcome::Committed);
        assert!(!tx.is_open(), "COMMIT closes the transaction");
        assert_eq!(tx.staged_len(), 0, "buffer is drained on commit");
        assert_eq!(
            committer.reads(),
            vec![vec![]],
            "no reads staged → empty read-set"
        );
    }

    #[tokio::test]
    async fn cql_txn_commit_returns_staged_reads_rows() {
        // A BEGIN; SELECT; UPDATE; COMMIT must send the read-set to the committer
        // and return the rows it observed at the agreed commit timestamp.
        use ferrosa_storage::accord::MockTransactionCommitter;
        let committer =
            MockTransactionCommitter::with_read_rows(vec![Some(b"row-a".to_vec()), None]);
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        // BEGIN takes the snapshot from the committer, exactly as the router's
        // `begin_transaction` does; the reads below are validated against it.
        let snapshot = committer
            .begin_postgres_snapshot(ferrosa_storage::accord::CQL_SNAPSHOT_KEYSPACE)
            .await
            .unwrap();
        tx.take_snapshot(snapshot, SnapshotOrigin::Local);
        tx.stage_read(tr("ks", "t", b"a")).unwrap();
        tx.stage_read(tr("ks", "t", b"b")).unwrap();
        tx.stage(tw("ks", b"a")).unwrap();

        let (outcome, reads) = tx.commit(&committer).await.unwrap();

        assert_eq!(outcome, CommitOutcome::Committed);
        assert_eq!(
            reads.rows,
            vec![Some(b"row-a".to_vec()), None],
            "COMMIT returns the per-read row bytes observed at the agreed t"
        );
        assert_eq!(
            committer.reads(),
            vec![vec![tr("ks", "t", b"a"), tr("ks", "t", b"b")]],
            "the exact buffered read-set reaches the committer, in order"
        );
        assert_eq!(tx.staged_reads_len(), 0, "read buffer is drained on commit");
        assert_eq!(
            committer.committed(),
            vec![vec![tw("ks", b"a")]],
            "the write-set still reaches the committer alongside the reads"
        );
    }

    /// Negative control for the test above: the same read-then-write with NO
    /// snapshot is refused before the committer sees anything (t_45a5ff18).
    #[tokio::test]
    async fn cql_txn_commit_refuses_reads_without_a_snapshot() {
        use ferrosa_storage::accord::MockTransactionCommitter;
        let committer =
            MockTransactionCommitter::with_read_rows(vec![Some(b"row-a".to_vec()), None]);
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.stage_read(tr("ks", "t", b"a")).unwrap();
        tx.stage(tw("ks", b"a")).unwrap();

        let refused = tx.commit(&committer).await;

        assert!(refused.is_err(), "an unvalidated read set must not commit");
        assert!(
            committer.committed().is_empty(),
            "nothing reached the committer"
        );
        assert!(!tx.is_open(), "the refused transaction is closed");
    }

    #[tokio::test]
    async fn cql_txn_commit_outside_fails() {
        use ferrosa_storage::accord::MockTransactionCommitter;
        let committer = MockTransactionCommitter::new();
        let mut tx = CqlTransaction::new();
        assert!(tx.commit(&committer).await.is_err());
    }

    #[tokio::test]
    async fn cql_txn_commit_failure_surfaced_and_closes() {
        use ferrosa_storage::accord::{CommitError, MockTransactionCommitter};
        let committer = MockTransactionCommitter::with_result(Err(CommitError {
            reason: "quorum unavailable".to_string(),
        }));
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.stage(tw("ks", b"a")).unwrap();

        let result = tx.commit(&committer).await;

        assert!(
            result.is_err(),
            "a failed commit must surface as Err — never ack an uncommitted transaction"
        );
        assert!(
            !tx.is_open(),
            "the transaction closes even when commit fails"
        );
    }

    #[tokio::test]
    async fn cql_txn_poison_blocks_commit() {
        use ferrosa_storage::accord::MockTransactionCommitter;
        let committer = MockTransactionCommitter::new();
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.stage(tw("ks", b"a")).unwrap();
        tx.poison(); // a statement failed inside the transaction

        let result = tx.commit(&committer).await;

        assert!(result.is_err(), "a poisoned transaction must NOT commit");
        assert!(
            !tx.is_open(),
            "a poisoned COMMIT still closes the transaction"
        );
        assert!(
            committer.committed().is_empty(),
            "the committer must never be called for a poisoned txn (no partial write-set)"
        );
    }

    #[tokio::test]
    async fn cql_txn_write_set_cap_poisons_and_blocks_commit() {
        use ferrosa_storage::accord::MockTransactionCommitter;
        let committer = MockTransactionCommitter::new();
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        for i in 0..DEFAULT_MAX_TXN_STATEMENTS {
            tx.stage(tw("ks", format!("k{i}").as_bytes())).unwrap();
        }
        // The write past the cap fails loud and poisons the transaction.
        assert!(
            tx.stage(tw("ks", b"over")).is_err(),
            "staging past the write-set cap must fail loud"
        );
        // COMMIT now fails (poisoned) and applies nothing — never a partial commit.
        assert!(tx.commit(&committer).await.is_err());
        assert!(committer.committed().is_empty());
    }
}

#[cfg(test)]
mod read_set_validation_tests {
    //! The defect `t_362e2e8b` names: a COMMIT inside a transaction block must
    //! refuse when a row it read changed. Ferrosa's own committer already
    //! refuses a non-empty read-set rather than fabricating row-absence — the
    //! hole is that the CQL front end never stages a read, so that refusal is
    //! unreachable and a lost update commits silently.

    use super::*;
    use ferrosa_storage::accord::{
        CommitError, MockTransactionCommitter, TransactionRead, TransactionWrite,
    };

    fn read(ks: &str, table: &str, key: &[u8]) -> TransactionRead {
        TransactionRead {
            keyspace: ks.to_string(),
            table: table.to_string(),
            key: key.to_vec(),
        }
    }

    fn write() -> TransactionWrite {
        TransactionWrite {
            keyspace: "ks".to_string(),
            key: b"a".to_vec(),
            mutation: b"m".to_vec(),
        }
    }

    #[tokio::test]
    async fn cql_commit_refuses_a_changed_read() {
        // The committer refuses a staged read-set it cannot validate. A COMMIT
        // that staged a read must surface that refusal, never a Committed
        // outcome with the concurrent write lost.
        let committer = MockTransactionCommitter::with_result(Err(CommitError {
            reason: "read-set validation unavailable".to_string(),
        }));
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.stage_read(read("ks", "t", b"a")).unwrap();
        tx.stage(write()).unwrap();

        let refused = tx.commit(&committer).await;
        assert!(
            refused.is_err(),
            "a COMMIT whose read cannot be validated must refuse; a Committed \
             outcome here is the silent lost update t_362e2e8b reports"
        );
    }

    #[test]
    fn a_transaction_with_a_staged_read_is_not_committable_without_validation() {
        // The front end must stage the read for the committer to see it. This
        // asserts the shape: a begun transaction that read a row carries it, so
        // the refusal above is reachable at all.
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        assert_eq!(tx.staged_reads_len(), 0, "nothing read yet");
        tx.stage_read(read("ks", "t", b"a")).unwrap();
        assert_eq!(
            tx.staged_reads_len(),
            1,
            "a read inside the block is buffered, so COMMIT can validate it"
        );
    }

    #[tokio::test]
    async fn a_transaction_that_scanned_and_wrote_refuses_at_commit() {
        // A read whose key set cannot be expressed (a scan, a system table)
        // beside a write is the lost-update shape: the row it read may have
        // changed and nothing can prove otherwise.
        let committer = MockTransactionCommitter::new();
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.mark_unvalidated_read();
        tx.stage(write()).unwrap();
        let refused = tx.commit(&committer).await;
        assert!(
            refused.is_err(),
            "a scan followed by a write must refuse at COMMIT, not lose the update"
        );
    }

    #[tokio::test]
    async fn a_transaction_that_only_scanned_still_commits() {
        // Nothing was written, so nothing can be lost: BEGIN; SELECT *;
        // ROLLBACK/COMMIT is a legitimate read-only form and must keep working.
        let committer = MockTransactionCommitter::new();
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.mark_unvalidated_read();
        let (outcome, _) = tx.commit(&committer).await.unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
    }

    #[tokio::test]
    async fn a_transaction_with_no_reads_still_commits() {
        // The fix must not make every transaction refuse: a write-only
        // transaction has nothing to validate and must still commit.
        let committer = MockTransactionCommitter::new();
        let mut tx = CqlTransaction::new();
        tx.begin().unwrap();
        tx.stage(write()).unwrap();
        let (outcome, reads) = tx.commit(&committer).await.unwrap();
        assert_eq!(outcome, CommitOutcome::Committed);
        assert!(reads.rows.is_empty(), "no staged reads, no returned rows");
    }
}

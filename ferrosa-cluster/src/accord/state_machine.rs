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

//! AccordStateMachine: core Accord consensus protocol handler.
//!
//! This module implements the replica-side state machine for the Accord
//! distributed transaction protocol. Each handler method processes a single
//! protocol message and returns zero or one response messages.
//!
//! # Handler contract
//!
//! Every handler follows this sequence:
//! 1. Validate ballot (NACK if a higher ballot has been promised)
//! 2. Look up or create [`TxnState`] for the transaction
//! 3. Transition the phase forward (never backward)
//! 4. Persist to the [`SyncWriter`] before producing a reply
//! 5. Return the response message (or nothing for fire-and-forget)
//!
//! # Idempotency
//!
//! Duplicate messages for the same (txn_id, phase) are idempotent: the
//! state machine returns the same response without re-persisting.
//!
//! # Persist-before-reply
//!
//! All handlers that produce a response call [`SyncWriter::write_and_sync`]
//! before returning the response. If fsync fails, no response is returned
//! (the caller must not send a reply).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use ferrosa_common::accord::{
    AcceptedBallot, BallotNumber, HybridLogicalClock, PromisedBallot, Timestamp, TxnId, TxnPhase,
    TxnState, WriteDeadline,
};
use ferrosa_common::accord_deps::DepSet;
use ferrosa_storage::accord::conflict_index::{
    ConflictIndex, InFlightWrite, TxnStatus, DEFAULT_CONFLICT_INDEX_RESERVE,
};
use ferrosa_storage::accord::sync_writer::{SyncWriteResult, SyncWriter};
use tokio::sync::Notify;

use crate::accord::applied_journal::{record_applied_marker, AppliedAck};
use crate::accord::apply::{
    DepWaitApplier, MutationView, NoopStorageApplier, StalledApplies, StorageApplier, StorageReader,
};
use crate::accord::deadline::DeadlineClock;
use crate::accord::finalized::{DecidedBy, FinalizedTxns};
use crate::accord::wait_log::{PendingConflict, PendingConflicts, TxnPhaseName, WaitLogThrottles};

// ---------------------------------------------------------------------------
// Response types
// ---------------------------------------------------------------------------

/// Response from the state machine to a protocol message.
#[derive(Debug, Clone)]
pub enum SmResponse {
    /// PreAcceptOK: agreement (possibly with adjusted timestamp and deps).
    PreAcceptOK {
        txn_id: TxnId,
        t: Timestamp,
        deps: Vec<TxnId>,
    },
    /// AcceptOK: ballot accepted.
    AcceptOK {
        txn_id: TxnId,
        ballot: BallotNumber,
        deps: Vec<TxnId>,
    },
    /// NACK: a higher ballot has been promised.
    Nack {
        txn_id: TxnId,
        promised: PromisedBallot,
    },
    /// A PostgreSQL snapshot is older than a conflicting transaction already
    /// known to this replica. No conflict-index entries were added for the
    /// rejected transaction.
    SnapshotStale,
    /// No response (fire-and-forget: Commit, Apply).
    None,
    /// The write's deadline has passed on this replica's clock, or the proposed
    /// execution time is not before it (see [`crate::accord::deadline`]).
    DeadlineExceeded,
    /// A commit with a deadline became durable here before that deadline.
    CommitOK { txn_id: TxnId },
    /// An empty Apply finalized a txn that was never registered on this replica.
    /// Its absence is terminal for dependency ordering, so parked dependents were
    /// released and the handler may acknowledge this no-write finalize.
    NoWriteFinalized,
    /// A PreAccept for a transaction this replica already knows is decided: a
    /// no-write finalize landed first, its applied state was pruned, or its id
    /// is at or below the retention/restart floor (see
    /// [`crate::accord::finalized`]). Nothing was registered. On the wire it is
    /// the empty `AccordPreAcceptOK`, indistinguishable from a lost message
    /// (FMEA CL-36).
    AlreadyDecided { txn_id: TxnId, by: DecidedBy },
}

// ---------------------------------------------------------------------------
// AccordStateMachine
// ---------------------------------------------------------------------------

/// Replica-side Accord consensus state machine.
///
/// Owns per-transaction state, a conflict index for dependency detection,
/// and a sync writer for persist-before-reply durability.
pub struct AccordStateMachine {
    /// This replica's node ID.
    node_id: u64,
    /// Per-transaction consensus state.
    txn_states: HashMap<TxnId, TxnState>,
    /// Shard-local conflict index for dependency detection.
    conflict_index: ConflictIndex,
    /// Fsync-before-ack writer (production or mock).
    sync_writer: Arc<dyn SyncWriter>,
    /// Waiters: transactions blocked on a dependency becoming committed.
    /// Maps dep_txn_id -> list of txn_ids waiting on it.
    dep_waiters: HashMap<TxnId, Vec<TxnId>>,
    /// Committed transactions (for waiter notification tracking).
    committed_txns: HashSet<TxnId>,
    /// Notified waiters from the last commit (for test inspection).
    last_notified: Vec<TxnId>,
    /// Dep-ordered apply engine: wraps the storage [`StorageApplier`] in a
    /// [`DepWaitApplier`] so a committed transaction is persisted only after all
    /// of its dependencies have applied on this replica. `handle_apply` routes
    /// every real write through this (never the raw applier directly), which is
    /// what enforces dependency order at the replica apply path — the prerequisite
    /// for serializable multi-key transactions. The inner applier defaults to
    /// [`NoopStorageApplier`] for protocol-only tests; production wires a real
    /// engine-backed applier via [`AccordStateMachine::with_applier`].
    apply_engine: Arc<DepWaitApplier>,
    /// Serializes the durable *storage* half of the apply path — the dep-ordered
    /// write-set (`write_atomic_batch` → commit-log `force_sync`) and the
    /// dep-cascade it runs — so the apply engine is never entered concurrently.
    ///
    /// The state machine's own mutex used to provide that discipline implicitly.
    /// The inbound apply path now releases that mutex across the blocking storage
    /// fsync, so one long apply no longer serializes every inbound Accord RPC
    /// behind it; this gate restores the engine's single-writer discipline WITHOUT
    /// the state lock.
    ///
    /// Lock order: the state lock is taken BEFORE this gate. The inbound apply path
    /// takes this gate alone, never while holding the state lock.
    apply_gate: Arc<parking_lot::Mutex<()>>,
    /// Transactions whose durable storage write is in flight on the lock-free
    /// apply path (see [`AccordStateMachine::begin_apply_owned`]).
    ///
    /// The reservation is what keeps the "exactly one `Applied` protocol-log marker
    /// per txn" contract that the state lock used to enforce: a duplicate Apply for
    /// a txn already persisting is a no-op here, and the caller's
    /// `await_txn_applied` then waits for the first one to finish.
    applying: HashSet<TxnId>,
    /// Write-sets whose Apply was processed before their Commit.
    ///
    /// The RPC server runs each inbound Accord message on its own task, so an Apply
    /// can reach this replica's state before the Accept and Commit sent ahead of it.
    /// The coordinator returns at quorum and does not send it again, so the rows are
    /// kept here until the Commit fixes the execution timestamp and dependencies
    /// (see [`Self::take_early_apply`]).
    early_applies: HashMap<TxnId, EarlyApply>,
    /// Optional storage read seam for the generic-`IF` linearizable read-at-`t`
    /// (Gap 4). `None` keeps the conflict-index existence path used by
    /// `INSERT IF NOT EXISTS`. Production wires an engine-backed reader via
    /// [`AccordStateMachine::with_applier_and_reader`] so generic predicates can
    /// read the real row at `t`.
    reader: Option<Arc<dyn StorageReader>>,
    /// Broadcast wake fired after every successful [`Self::handle_apply`].
    ///
    /// The `ReadVote` dep-wait (see the `AccordRead` handler) parks on this
    /// notify after dropping the state lock, so a conflicting transaction
    /// reaching `Applied` re-wakes any read that is blocked waiting for it.
    /// Using a broadcast `Notify::notify_waiters` (rather than per-txn
    /// channels) keeps the apply path lock-cheap and is safe because the waiter
    /// always re-checks the unapplied-conflict condition under the lock after a
    /// wake — a spurious or coalesced wake just costs one extra re-check.
    applied_notify: Arc<Notify>,
    /// Keeps one persistent stall from logging on every read that meets it.
    wait_log_throttles: WaitLogThrottles,
    /// Monotone count of dependency RESOLUTIONS this replica's apply path has
    /// performed: advanced once per transaction advanced to `Applied`, and once
    /// per transaction finalized without state (a dep resolved without a write).
    ///
    /// This is the **progress watermark** a dependency wait reads — the engine
    /// ADVANCING it is the evidence that a wait is making progress. A read that
    /// is merely behind a live engine (its dependencies still draining) sees the
    /// watermark advance on every poll and keeps waiting; a read whose
    /// dependencies have genuinely stalled sees it frozen for the whole interval
    /// and abstains. It is deliberately a completion count, not a wall clock: the
    /// engine advances it exactly when it finishes work, so the wait tracks the
    /// engine's progress rather than elapsed time (see
    /// [`crate::accord::handlers::await_conflicting_deps_applied`]).
    applied_epoch: u64,
    /// The node's shared hybrid logical clock (the same `Arc` the transaction
    /// committer mints `t0` from). When set, every timestamp this replica
    /// observes through consensus — a PreAccept's proposed/bumped `t`, a
    /// committed execution `t` — is fed to [`HybridLogicalClock::witness`], so
    /// this node's clock tracks the global-max execution timestamp. That keeps a
    /// later transaction's `t0` above every already-committed conflict even after
    /// the conflict has been GC'd from the [`ConflictIndex`] — the write-side
    /// monotonicity that makes concurrent list appends strict-serializable
    /// (t_813caf39). `None` in protocol-only tests that mint no timestamps.
    clock: Option<Arc<HybridLogicalClock>>,
    /// Bounded record of decided transactions, consulted before a PreAccept
    /// registers anything, so a PreAccept that arrives after the decision
    /// cannot resurrect the transaction as a conflict nothing will clear
    /// (FMEA CL-36). The bound and its justification live in
    /// [`crate::accord::finalized`].
    finalized: FinalizedTxns,
    /// Edge state for the floor-refusal warning: set on the first PreAccept
    /// refused by the floor, cleared (with one INFO) when a PreAccept is next
    /// accepted. Two lines per episode, never one per transaction.
    refusing_by_floor: bool,
    /// The clock write deadlines are judged by (see [`crate::accord::deadline`]).
    deadline_clock: DeadlineClock,
}

/// The durable half of an inbound apply: computed under the state lock, then run
/// **without** it (see [`AccordStateMachine::begin_apply_owned`]).
///
/// It OWNS everything the durable step needs — the payloads (moved in, never
/// copied), the agreed `(t, deps)`, and the `Arc`s of the apply engine, the
/// protocol-log writer and the apply gate — so it can outlive the borrow of the
/// state machine.
pub struct ApplyDurableWork {
    gate: Arc<parking_lot::Mutex<()>>,
    engine: Arc<DepWaitApplier>,
    txn_id: TxnId,
    t: Timestamp,
    deps: DepSet,
    writes: Vec<Vec<u8>>,
}

/// What [`AccordStateMachine::finish_apply`] needs back from the durable half.
pub struct ApplyDurableOutcome {
    /// Every transaction the durable step actually persisted, in apply order —
    /// the primary first, then each cascade-woken waiter. Empty when the write-set
    /// parked behind an unapplied dependency.
    applied: Vec<(TxnId, Vec<u8>)>,
    /// False when the storage write failed. The txn then stays `Committed` and the
    /// engine keeps its write-set for [`AccordStateMachine::begin_apply_retry`].
    storage_ok: bool,
}

/// The result of [`AccordStateMachine::begin_apply_owned`].
pub enum ApplyStep {
    /// No durable work is owed: `response` is final.
    Done(SmResponse),
    /// Run `work` WITHOUT the state lock, then hand its outcome to
    /// [`AccordStateMachine::finish_apply`] under it.
    Durable(Box<ApplyDurableWork>),
}

/// The durable storage step of one apply, run WITHOUT the state-machine lock so
/// an inbound Accord RPC is not serialized behind its fsync.
///
/// Holds the apply gate so the dep-ordered engine — the park decision, the
/// `pending` insert and the cascade — is never entered concurrently; the state
/// lock used to provide that single-writer discipline implicitly. The gate is
/// NOT the state lock: an inbound PreAccept/Accept/Commit/ReadVote/Recover never
/// touches the engine, so it never waits for this gate.
///
/// Durability ordering is unchanged: this returns only after `write_atomic_batch`
/// (storage commit-log `force_sync`) has returned, and the transaction is not
/// advanced to `Applied` until [`AccordStateMachine::finish_apply`] runs.
///
/// A write that names a table or column this node has not learned yet is tried
/// again until the schema arrives, for at most
/// `row_layout::SCHEMA_ARRIVAL_WAIT`: nothing
/// sends this replica the Apply again. The gate is free during the wait.
pub fn execute_apply_durability(work: ApplyDurableWork) -> ApplyDurableOutcome {
    use crate::row_layout::{SCHEMA_ARRIVAL_POLL, SCHEMA_ARRIVAL_WAIT};
    let views: Vec<MutationView<'_>> = work
        .writes
        .iter()
        .map(|data| MutationView {
            data,
            t: work.t,
            deps: &[],
        })
        .collect();
    let attempt = || {
        let _gate = work.gate.lock();
        work.engine
            .try_apply_waiting_on(work.txn_id, &work.deps, &views)
    };
    let mut outcome = attempt();
    if outcome.is_err() {
        if let Some(reason) = work.engine.applier().awaiting_schema(&views) {
            tracing::info!(txn_id = ?work.txn_id, %reason, "accord apply: waiting for this node's schema");
            for _ in 0..SCHEMA_ARRIVAL_WAIT.as_millis() / SCHEMA_ARRIVAL_POLL.as_millis() {
                std::thread::sleep(SCHEMA_ARRIVAL_POLL);
                if work.engine.applier().awaiting_schema(&views).is_none() {
                    break;
                }
            }
            outcome = attempt();
            if outcome.is_err() {
                crate::row_layout::note_refused();
            }
        }
    }
    match outcome {
        Ok(applied) => ApplyDurableOutcome {
            applied,
            storage_ok: true,
        },
        Err(e) => {
            tracing::error!(%e, "accord: storage applier failed — not advancing to Applied");
            ApplyDurableOutcome {
                applied: Vec::new(),
                storage_ok: false,
            }
        }
    }
}

/// The durable half of a retry of refused write-sets, run without the state lock
/// like [`ApplyDurableWork`] (see [`AccordStateMachine::begin_apply_retry`]).
pub struct ApplyRetryWork {
    gate: Arc<parking_lot::Mutex<()>>,
    engine: Arc<DepWaitApplier>,
    txns: Vec<TxnId>,
}

/// What [`AccordStateMachine::finish_apply_retry`] needs back.
pub struct ApplyRetryOutcome {
    reserved: Vec<TxnId>,
    applied: Vec<(TxnId, Vec<u8>)>,
}

/// Offer refused write-sets to storage again, WITHOUT the state-machine lock.
pub fn execute_apply_retry(work: ApplyRetryWork) -> ApplyRetryOutcome {
    let _gate = work.gate.lock();
    ApplyRetryOutcome {
        applied: work.engine.retry_refused(&work.txns),
        reserved: work.txns,
    }
}

/// A write-set whose Apply was processed before its Commit.
struct EarlyApply {
    since: std::time::Instant,
    writes: Vec<Vec<u8>>,
}

/// Write-sets still waiting for a Commit that has not arrived (see
/// [`AccordStateMachine::overdue_early_applies`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OverdueEarlyApplies {
    /// How many write-sets have waited at least the reporting bound.
    pub total: usize,
    /// The one that has waited longest.
    pub oldest: TxnId,
    /// How long it has waited.
    pub waited: std::time::Duration,
}

/// The in-memory decision the apply path makes before any durable work.
///
/// Shared by the synchronous borrowed entry point
/// ([`AccordStateMachine::handle_apply_writeset_borrowed`]) and the lock-free
/// owned one ([`AccordStateMachine::begin_apply_owned`]) so the two cannot drift.
enum ApplyDecision {
    /// Nothing owed: already `Applied`, or a real write for a txn we hold no state
    /// for.
    Done(SmResponse),
    /// A no-write finalize for a txn this replica never registered: record the
    /// tombstone, then cascade.
    FinalizeWithoutState,
    /// A no-write finalize for a registered txn: marker it, then cascade.
    NoWriteFinalize,
    /// A real write-set: the agreed execution `t` and the raw dependency set.
    Persist { t: Timestamp, deps: DepSet },
}

impl AccordStateMachine {
    /// Register the PostgreSQL MVCC observer on this replica's apply engine.
    /// The transaction coordinator also has a local applier, but local replica
    /// votes are applied through `apply_engine`, so observers must reach it.
    pub fn register_postgres_mvcc_observer(
        &self,
        observer: Arc<dyn ferrosa_storage::accord::PostgresMvccApplyObserver>,
    ) -> Result<(), String> {
        self.apply_engine.register_postgres_mvcc_observer(observer)
    }

    /// Prune the dep-wait graph so a test can reproduce the hole where an applied
    /// transaction is evicted while a later transaction still names it.
    #[cfg(test)]
    pub fn prune_graph_for_test(&self, max_age: std::time::Duration) -> usize {
        self.apply_engine.prune_graph_for_test(max_age)
    }

    /// How many transactions the dep-wait graph believes are applied.
    #[cfg(test)]
    pub fn applied_count_for_test(&self) -> usize {
        self.apply_engine.applied_count_for_test()
    }

    /// Describe the committed write-sets that have waited here at least `max_age`,
    /// with the protocol phase of the transaction they are queued on. See
    /// [`crate::accord::apply::DepWaitApplier::stalled`].
    pub fn stalled_applies(
        &self,
        max_age: std::time::Duration,
    ) -> Option<(StalledApplies, TxnPhaseName)> {
        self.with_root_phase(self.apply_engine.stalled(max_age)?)
    }

    /// [`Self::stalled_applies`] with the configured bound
    /// ([`crate::accord::apply::PARKED_APPLY_RECLAIM_ENV`]).
    pub fn stalled_applies_default(&self) -> Option<(StalledApplies, TxnPhaseName)> {
        self.with_root_phase(self.apply_engine.stalled_default()?)
    }

    fn with_root_phase(&self, stalled: StalledApplies) -> Option<(StalledApplies, TxnPhaseName)> {
        let phase = self
            .txn_states
            .get(&stalled.root)
            .map_or(TxnPhaseName::Absent, |state| state.phase.into());
        Some((stalled, phase))
    }

    /// Create a new state machine for the given node.
    ///
    /// Uses a [`NoopStorageApplier`]: the apply seam records `(txn_id, t)` but
    /// does NOT persist the row. Production must use [`Self::with_applier`] to
    /// supply a real engine-backed applier.
    pub fn new(node_id: u64, sync_writer: Arc<dyn SyncWriter>) -> Self {
        Self {
            node_id,
            txn_states: HashMap::new(),
            conflict_index: ConflictIndex::new(DEFAULT_CONFLICT_INDEX_RESERVE),
            sync_writer,
            dep_waiters: HashMap::new(),
            committed_txns: HashSet::new(),
            last_notified: Vec::new(),
            apply_engine: Arc::new(DepWaitApplier::new(Arc::new(NoopStorageApplier::new()))),
            apply_gate: Arc::new(parking_lot::Mutex::new(())),
            applying: HashSet::new(),
            early_applies: HashMap::new(),
            reader: None,
            applied_notify: Arc::new(Notify::new()),
            wait_log_throttles: WaitLogThrottles::default(),
            applied_epoch: 0,
            clock: None,
            finalized: FinalizedTxns::default(),
            refusing_by_floor: false,
            deadline_clock: DeadlineClock::configured(),
        }
    }

    /// Create with a real [`StorageApplier`] (production wiring).
    ///
    /// The applier persists each committed mutation to the local storage engine
    /// during [`Self::handle_apply`], closing the phantom-write gap
    /// (`bug-accord-lwt-acks-phantom-write.md`).
    pub fn with_applier(
        node_id: u64,
        sync_writer: Arc<dyn SyncWriter>,
        applier: Arc<dyn StorageApplier>,
    ) -> Self {
        Self {
            node_id,
            txn_states: HashMap::new(),
            conflict_index: ConflictIndex::new(DEFAULT_CONFLICT_INDEX_RESERVE),
            sync_writer,
            dep_waiters: HashMap::new(),
            committed_txns: HashSet::new(),
            last_notified: Vec::new(),
            apply_engine: Arc::new(DepWaitApplier::new(applier)),
            apply_gate: Arc::new(parking_lot::Mutex::new(())),
            applying: HashSet::new(),
            early_applies: HashMap::new(),
            reader: None,
            applied_notify: Arc::new(Notify::new()),
            wait_log_throttles: WaitLogThrottles::default(),
            applied_epoch: 0,
            clock: None,
            finalized: FinalizedTxns::default(),
            refusing_by_floor: false,
            deadline_clock: DeadlineClock::configured(),
        }
    }

    /// Create with a real [`StorageApplier`] **and** a [`StorageReader`]
    /// (full production wiring).
    ///
    /// The reader backs the generic-`IF` linearizable read-at-`t` (Gap 4): on a
    /// `ReadVote` carrying [`ReadPredicate::ReadRow`](crate::accord::wire::ReadPredicate),
    /// the replica reads the row at `t` and returns its bytes for the coordinator
    /// to evaluate. `INSERT IF NOT EXISTS` still uses the existence path.
    pub fn with_applier_and_reader(
        node_id: u64,
        sync_writer: Arc<dyn SyncWriter>,
        applier: Arc<dyn StorageApplier>,
        reader: Arc<dyn StorageReader>,
    ) -> Self {
        Self {
            node_id,
            txn_states: HashMap::new(),
            conflict_index: ConflictIndex::new(DEFAULT_CONFLICT_INDEX_RESERVE),
            sync_writer,
            dep_waiters: HashMap::new(),
            committed_txns: HashSet::new(),
            last_notified: Vec::new(),
            apply_engine: Arc::new(DepWaitApplier::new(applier)),
            apply_gate: Arc::new(parking_lot::Mutex::new(())),
            applying: HashSet::new(),
            early_applies: HashMap::new(),
            reader: Some(reader),
            applied_notify: Arc::new(Notify::new()),
            wait_log_throttles: WaitLogThrottles::default(),
            applied_epoch: 0,
            clock: None,
            finalized: FinalizedTxns::default(),
            refusing_by_floor: false,
            deadline_clock: DeadlineClock::configured(),
        }
    }

    /// Wire the node's shared [`HybridLogicalClock`] — the same `Arc` the
    /// transaction committer mints `t0` from — so this replica advances that
    /// clock past every execution timestamp it witnesses through consensus (see
    /// the `clock` field). Builder; returns `self`.
    ///
    /// Wiring the clock also sets the finalized-txn restart floor to the
    /// clock's `now`: this replica does not replay its Accord log, so it has
    /// no record of anything it decided before it was constructed, and every
    /// transaction minted before then is refused at PreAccept (FMEA CL-36; see
    /// [`crate::accord::finalized`] for why that is safe and its residual).
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<HybridLogicalClock>) -> Self {
        let boot_now = clock.now();
        self.finalized = std::mem::take(&mut self.finalized).with_restart_floor(boot_now);
        self.clock = Some(clock);
        self
    }

    /// Judge write deadlines by `clock` instead of the configured system clock.
    #[must_use]
    pub fn with_deadline_clock(mut self, clock: DeadlineClock) -> Self {
        self.deadline_clock = clock;
        self
    }

    pub(crate) fn deadline_clock(&self) -> &DeadlineClock {
        &self.deadline_clock
    }

    /// Record the deadline on a transaction this replica holds state for.
    pub(crate) fn remember_deadline(&mut self, txn_id: &TxnId, deadline: WriteDeadline) {
        if let Some(state) = self.txn_states.get_mut(txn_id) {
            state.deadline = Some(deadline);
        }
    }

    /// How this replica knows `txn_id` is decided, if it does.
    pub(crate) fn decided_by(&self, txn_id: &TxnId) -> Option<DecidedBy> {
        self.finalized.decided(txn_id)
    }

    /// Feed a witnessed execution timestamp to the node's shared clock, if wired,
    /// so a subsequently minted `t0` is `>= t`. No-op when no clock is wired.
    fn witness_timestamp(&self, t: Timestamp) {
        if let Some(clock) = &self.clock {
            clock.witness(t);
        }
    }

    /// Read the row at `t` via the wired [`StorageReader`], if any.
    ///
    /// Returns `Ok(None)` when no reader is wired (the caller should fall back to
    /// the existence path) or when the row does not exist at `t`. The `Some`
    /// variant carries the serialized single-partition `Mutation` bytes for the
    /// coordinator to decode and evaluate the IF predicate against.
    pub fn read_row_bytes_at(
        &self,
        read: crate::accord::wire::RowRead<'_>,
        key: &[u8],
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, crate::accord::apply::RowReadError> {
        let Some(reader) = self.reader.as_ref() else {
            return Ok(None);
        };
        let (keyspace, table) = (read.keyspace, read.table);
        reader.read_for(read, key, t).inspect_err(|e| {
            tracing::error!(%e, keyspace, table, "accord: row read failed during ReadVote; abstaining");
        })
    }

    /// This node's columns of `keyspace.table`, for the replicas of a
    /// read-vote to answer in (see
    /// [`StorageReader::column_layout`]).
    pub fn column_layout(
        &self,
        keyspace: &str,
        table: &str,
    ) -> Result<
        Option<Arc<ferrosa_storage::column_layout::ColumnLayout>>,
        crate::accord::apply::RowReadError,
    > {
        match self.reader.as_ref() {
            Some(reader) => reader.column_layout(keyspace, table),
            None => Ok(None),
        }
    }

    /// Whether a [`StorageReader`] is wired (generic-`IF` read-at-`t` available).
    pub fn has_reader(&self) -> bool {
        self.reader.is_some()
    }

    /// Handle to the broadcast notify fired after every successful apply.
    ///
    /// A `ReadVote` dep-wait acquires this, drops the state lock, and parks on
    /// [`Notify::notified`]; a conflicting transaction reaching `Applied` (via
    /// [`Self::handle_apply`]) wakes it so it can re-check its condition.
    pub fn applied_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.applied_notify)
    }

    /// The dependency-resolution progress watermark (see the `applied_epoch`
    /// field): a monotone count advanced every time this replica advances a
    /// transaction to `Applied` or finalizes one without state. Two reads that
    /// are equal bracket an interval in which the apply path resolved nothing —
    /// the only condition under which a dependency wait may abstain.
    #[inline]
    pub fn applied_epoch(&self) -> u64 {
        self.applied_epoch
    }

    /// Conflicting transactions on `key` that a linearizable read-at-`t` must
    /// wait for before reading: those that are **`Committed`** (their final
    /// execution timestamp is locked) ordered **before** `t` (`t_committed < t`)
    /// and not yet `Applied` on this replica.
    ///
    /// This is the dep-wait set for the `AccordRead` (ReadVote) handler. Reading
    /// the row before such a transaction applies would observe stale state — the
    /// concurrent-`INSERT IF NOT EXISTS` double-apply (the ReadVote
    /// linearizability gap): two contenders both read the key as absent before
    /// either applies, both gates pass, and both insert.
    ///
    /// # Which phases are waited on
    ///
    /// - `PreAccepted` / `Accepted`: a genuinely concurrent contender whose `t0 <
    ///   t` (so it may yet commit with a final `t' < t` and apply a write before
    ///   our read is valid). We wait for it to resolve — it will either apply, be
    ///   finalized as a no-write, or its final `t` will be re-evaluated against
    ///   `t` once committed (the caller re-checks this set in a bounded loop, so a
    ///   contender that commits *after* `t` simply drops out of the set on the
    ///   next iteration).
    /// - `Committed`: wait only if its locked final `t < t` (it is ordered before
    ///   us and will apply or no-write-finalize). A `Committed` txn with `t > t`
    ///   is ordered after us and is NOT a dependency.
    /// - `Applied` / pruned: already applied — never waited on.
    ///
    /// A failed transaction never lingers here: a replica whose `PreAccept`
    /// fsync fails rolls back its conflict-index registration (see
    /// [`Self::handle_preaccept`]), and a committed-but-condition-failed LWT is
    /// finalized to `Applied` as a no-write. So the wait is always bounded by
    /// real protocol progress, not by abandoned phantom entries.
    pub fn unapplied_conflicts_before(&self, key: &[u8], t: &Timestamp) -> Vec<TxnId> {
        let mut pending = Vec::new();
        for dep_id in self.conflict_index.deps_before_t(key, t) {
            if let Some(state) = self.txn_states.get(&dep_id) {
                let wait = match state.phase {
                    // Already applied: nothing to wait for.
                    TxnPhase::Applied => false,
                    // Final t locked: dependency only if ordered before us.
                    TxnPhase::Committed => state.t < *t,
                    // Final t not yet locked but t0 < t (from deps_before_t):
                    // a possible ordered-before write still in flight — wait.
                    TxnPhase::PreAccepted | TxnPhase::Accepted => true,
                };
                if wait {
                    pending.push(dep_id);
                }
            }
        }
        pending
    }

    /// A stable, order-independent signature of the conflicting dependencies a
    /// linearizable read at `t` is still waiting on, carrying each one's PHASE.
    ///
    /// This is the per-read half of the dependency wait's progress evidence. Two
    /// signatures that compare equal bracket an interval in which neither the SET
    /// of dependencies nor any dependency's PROTOCOL PROGRESS changed — a
    /// dependency advancing `PreAccepted → Accepted → Committed` is making
    /// progress even before it applies, so a wait on it must not abstain. The
    /// engine-wide [`Self::applied_epoch`] is the other half: it catches the case
    /// where a dependency sits in `Committed` while the apply path is still
    /// draining other work. A wait may abstain only when BOTH are frozen for its
    /// whole bound — a genuinely stuck dependency.
    pub fn dependency_wait_signature(&self, key: &[u8], t: &Timestamp) -> Vec<(TxnId, u8)> {
        let mut signature: Vec<(TxnId, u8)> = self
            .unapplied_conflicts_before(key, t)
            .into_iter()
            .map(|dep_id| {
                // Phases advance forward only, so the rank is a monotone tag: any
                // change is real progress, never a regression.
                let phase = self
                    .txn_states
                    .get(&dep_id)
                    .map_or(0, |state| match state.phase {
                        TxnPhase::PreAccepted => 1,
                        TxnPhase::Accepted => 2,
                        TxnPhase::Committed => 3,
                        TxnPhase::Applied => 4,
                    });
                (dep_id, phase)
            })
            .collect();
        // `sort_unstable` on `(TxnId, u8)` is a total order, so the signature is
        // independent of the `HashSet` iteration order the pending set is built
        // from.
        signature.sort_unstable();
        signature
    }

    /// Diagnostic summary of the conflicting transactions a read at `t` is still
    /// waiting on: how many, in which phases, and the oldest few.
    ///
    /// Names the poison. The live symptom of the barrier stall is only the
    /// message "dependencies were not applied locally"; a dependency that is
    /// `PreAccepted` or `Accepted` with its coordinator gone is the one that
    /// never clears, and `Committed` with an earlier `t` is the one that should
    /// have applied. Without the phase and the agreed timestamp the two are
    /// indistinguishable from the log.
    ///
    /// Bounded: the backlog behind one stuck transaction grows without limit, so
    /// listing it made each stalled vote log megabytes (t_243e5110).
    pub fn pending_conflicts_detail(&self, key: &[u8], t: &Timestamp) -> PendingConflicts {
        PendingConflicts::summarize(self.unapplied_conflicts_before(key, t).into_iter().map(
            |dep_id| {
                let state = self.txn_states.get(&dep_id);
                PendingConflict {
                    t0: dep_id.0.time,
                    node: dep_id.0.node,
                    phase: state.map_or(TxnPhaseName::Absent, |state| state.phase.into()),
                    deps: state.map_or(0, |state| state.deps.len()),
                    agreed_t: state.map_or(0, |state| state.t.time),
                }
            },
        ))
    }

    /// Throttles for this replica's stalled-wait diagnostics.
    pub(crate) fn wait_log_throttles(&self) -> &WaitLogThrottles {
        &self.wait_log_throttles
    }

    /// Diagnostic detail for a transaction's resolved dependency list: for each
    /// dep, `(t0, node, phase)` where phase is `"applied-pruned"` when THIS replica
    /// applied it and the maintenance prune has since dropped its state, and
    /// `"absent"` when this replica never registered it.
    ///
    /// Names the apply-side poison. `DepWaitApplier` gates on
    /// `DepWaitGraph::is_applied`, which only knows transactions this replica
    /// itself applied, so a dependency whose Apply never landed here parks its
    /// waiter forever. From the bare "Apply timed out … refusing ApplyOK" line the
    /// two causes are indistinguishable: a dep that is registered here but stuck
    /// (needs re-driving) versus a dep that is `absent` here (nothing will ever
    /// apply it locally).
    pub fn dep_detail(&self, txn_id: &TxnId) -> Vec<(u64, u64, &'static str)> {
        self.txn_states
            .get(txn_id)
            .map(|state| {
                state
                    .deps
                    .iter()
                    .map(|dep| match self.txn_states.get(dep) {
                        Some(dep_state) => (
                            dep.0.time,
                            dep.0.node,
                            match dep_state.phase {
                                TxnPhase::PreAccepted => "PreAccepted",
                                TxnPhase::Accepted => "Accepted",
                                TxnPhase::Committed => "Committed",
                                TxnPhase::Applied => "Applied",
                            },
                        ),
                        // Applied here and then pruned: not a missing message.
                        // Printing "absent" for it sent the 2026-12-14 node2
                        // investigation after a delivery fault (t_e87f6ac0).
                        None if self.finalized.was_applied(dep) => {
                            (dep.0.time, dep.0.node, "applied-pruned")
                        }
                        None => (dep.0.time, dep.0.node, "absent"),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Get the current state for a transaction (if any).
    pub fn get_state(&self, txn_id: &TxnId) -> Option<&TxnState> {
        self.txn_states.get(txn_id)
    }

    /// Get the last set of waiters notified by a commit.
    pub fn last_notified_waiters(&self) -> &[TxnId] {
        &self.last_notified
    }

    /// Register a waiter: `waiter_txn` is waiting for `dep_txn` to commit.
    pub fn register_dep_waiter(&mut self, dep_txn: TxnId, waiter_txn: TxnId) {
        self.dep_waiters
            .entry(dep_txn)
            .or_default()
            .push(waiter_txn);
    }

    // -----------------------------------------------------------------------
    // PreAccept handler
    // -----------------------------------------------------------------------

    /// Handle a PreAccept message.
    ///
    /// 1. Check ballot: NACK if a higher ballot has been promised.
    /// 2. Check idempotency: if already PreAccepted with same t0, return
    ///    cached response.
    /// 3. Query ConflictIndex for dependencies and timestamp conflicts.
    /// 4. Register in ConflictIndex.
    /// 5. Create/update TxnState.
    /// 6. Persist before reply.
    /// 7. Return PreAcceptOK.
    pub fn handle_preaccept(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        key: &[u8],
        ballot: BallotNumber,
        epoch: u64,
    ) -> SmResponse {
        // Single-key PreAccept is the degenerate one-entry write-set; the wire
        // path for a single-partition LWT stays byte-identical.
        self.handle_preaccept_multi(txn_id, t0, &[key], ballot, epoch)
    }

    /// PreAccept for a multi-key write-set: register the txn under EVERY key it
    /// writes and return the UNION of dependencies across all keys, bumping `t`
    /// past the max conflicting timestamp on any key. This serializes two
    /// transactions that overlap on a non-representative key (t_276e12) — the
    /// representative-first-key PreAccept would miss the conflict.
    pub fn handle_preaccept_multi(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        keys: &[&[u8]],
        ballot: BallotNumber,
        epoch: u64,
    ) -> SmResponse {
        self.handle_preaccept_multi_with_snapshot(txn_id, t0, keys, ballot, epoch, None)
    }

    /// Snapshot-aware variant used only by PostgreSQL's Accord commit path.
    /// CQL transactions continue through [`Self::handle_preaccept_multi`].
    pub fn handle_preaccept_multi_with_snapshot(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        keys: &[&[u8]],
        ballot: BallotNumber,
        _epoch: u64,
        snapshot_ts: Option<Timestamp>,
    ) -> SmResponse {
        // A PreAccept for a decided transaction must register nothing: nothing
        // would ever finalize it again, so it would sit as a pending conflict
        // and every later read on its keys would dep-wait and abstain (CL-36).
        if let Some(by) = self.finalized.decided(&txn_id) {
            self.note_refused_preaccept(txn_id, by);
            return SmResponse::AlreadyDecided { txn_id, by };
        }
        if self.refusing_by_floor {
            self.refusing_by_floor = false;
            tracing::info!("accord: PreAccepts are being accepted again after floor refusals");
        }

        // Check if we've already promised a higher ballot for this txn.
        if let Some(state) = self.txn_states.get(&txn_id) {
            if ballot < (state.max_ballot_seen.0) {
                return SmResponse::Nack {
                    txn_id,
                    promised: state.max_ballot_seen,
                };
            }

            // Idempotent: if already preaccepted (or beyond), return cached.
            if state.phase == TxnPhase::PreAccepted && state.t0 == t0 {
                return SmResponse::PreAcceptOK {
                    txn_id,
                    t: state.t,
                    deps: state.deps.iter().copied().collect(),
                };
            }

            // Reject PreAccept if already Accepted or beyond.
            if state.phase.rank() >= TxnPhase::Accepted.rank() {
                return SmResponse::Nack {
                    txn_id,
                    promised: state.max_ballot_seen,
                };
            }
        }

        // Check before registering this transaction, so an aborted stale
        // snapshot never becomes a dependency that can block subsequent reads.
        //
        // Staleness is judged against the keys THIS transaction actually WROTE,
        // never against the global data-commit marker. The marker's high-water
        // mark advances on EVERY PostgreSQL data commit, so consulting it here
        // refused any transaction whose snapshot predated ANY other commit in the
        // cluster — two transactions on DISJOINT keys of one table collided on
        // the marker alone (RT-2), which is the write-side throughput collapse:
        // every concurrent transaction is refused 40001 however unrelated its
        // rows are. PostgreSQL raises a serialization failure on read-set /
        // write-set OVERLAP; a write-only transaction's overlap is exactly the
        // keys it wrote, and each already carries its own execution high-water
        // mark (kept past GC). The two protocol keys — the data-commit marker and
        // the BEGIN/COMMIT barrier — are SHARED BOOKKEEPING, not user data, so
        // they are excluded: a same-key collision still refuses LOUD (the written
        // key's own HWM is past the snapshot) while disjoint keys commit
        // concurrently.
        if let Some(snapshot_ts) = snapshot_ts {
            use ferrosa_storage::accord::conflict_index::{
                is_postgres_write_table_key, postgres_read_lookup_key,
                postgres_row_granular_partitions,
            };
            // A partition this transaction wrote ROW by row is judged by its ROW keys
            // (`POSTGRES_ROW_KEY_PREFIX`), not by the shared partition key: two writers
            // of DIFFERENT rows of one partition commit concurrently, a second writer
            // of the SAME row is still refused on that row's key, and a partition-wide
            // write is seen through the WIDE key every row writer reads.
            let row_granular = postgres_row_granular_partitions(keys);
            let latest = keys
                .iter()
                .copied()
                .filter(|key| !row_granular.contains(key))
                .filter(|key| {
                    *key != ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_MARKER_KEY
                        && *key
                            != ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_BARRIER_KEY
                })
                // A table's WRITE watermark is not a DATA key. A transaction that
                // WROTE rows of a table registers it so a SCANNER of that table can
                // see the write; but a writer must not conflict with another writer
                // of a DISJOINT row on it (RT-2), so a plain watermark key is SKIPPED
                // here. It is consulted only through a READ registration, below.
                .filter(|key| !is_postgres_write_table_key(key))
                // A READ registration consults the key it READ, never the read key
                // itself: a reader sees a WRITER of that key, while two readers —
                // which both register under the READ prefix — never conflict with
                // each other.
                .map(postgres_read_lookup_key)
                .filter_map(|key| self.conflict_index.max_conflicting_timestamp(key))
                .max();
            if latest.is_some_and(|latest| latest > snapshot_ts) {
                return SmResponse::SnapshotStale;
            }
        }

        // Query ConflictIndex for deps using t0 (not t), UNIONED across every
        // key the transaction writes — a conflict on any key is a dependency.
        // Sorted once here, not hashed: `DepSet` is ordered.
        let mut deps: Vec<TxnId> = Vec::new();
        for key in keys {
            deps.extend(self.conflict_index.iter_before_t0(key, t0));
        }
        deps.sort_unstable();
        deps.dedup();

        // Bump our timestamp past the max conflicting t0 on ANY key, not just
        // the representative first key.
        let max_conflict = keys
            .iter()
            .filter_map(|key| self.conflict_index.max_conflicting_timestamp(key))
            .max();
        let t = match max_conflict {
            Some(ct) if ct >= t0 => t0.bump_past(&ct, self.node_id),
            _ => t0,
        };

        // Witness the proposed execution timestamp into the node's shared clock so
        // a later `t0` minted here is `>= t` (t_813caf39). `t >= t0`, so this also
        // covers the remote coordinator's proposed `t0`.
        self.witness_timestamp(t);

        // Register the txn under EVERY key it writes, so a later conflicting
        // txn on any of them sees it as a dependency. Registration is
        // all-or-nothing and cannot fail: the index GROWS to hold the whole
        // write-set (there is no capacity that could drop a key — a partial
        // registration would acknowledge a transaction without indexing all of
        // its conflicts, and one key over an old cap silently destroyed the
        // entire transaction live at pgbench -i scale).
        let newly_created = !self.txn_states.contains_key(&txn_id);
        for key in keys {
            let entry = InFlightWrite {
                txn_id,
                t0,
                // Record the bumped PROPOSED execution timestamp as this txn's
                // effective serialization point, so a concurrent PreAccept bumps
                // past `t` (not the stale `t0`). Finalized at Accept/Commit
                // (t_813caf39). `t == t0` when there was no conflict to bump past.
                accord_ts: Some(t),
                status: TxnStatus::PreAccepted,
            };
            let site = ferrosa_common::mem_probe::enter_site(
                ferrosa_common::mem_probe::SITE_SM_CONFLICT_INDEX,
            );
            self.conflict_index.register(key, entry);
            ferrosa_common::mem_probe::exit_site(site);
        }

        // Track whether THIS call created the TxnState, so a persist failure can
        // roll back cleanly (a retried/duplicate PreAccept must not be erased).
        // Create or update TxnState.
        let stored_deps = self.shared_deps(&txn_id, deps.clone());
        let state = self
            .txn_states
            .entry(txn_id)
            .or_insert_with(|| TxnState::new(txn_id, t0));
        state.pre_accept(t, stored_deps);

        // Persist before reply.
        let data = format!("PreAccepted:{}:{}", txn_id.0.time, t.time);
        if let SyncWriteResult::FsyncFailed(e) = self.sync_writer.write_and_sync(data.as_bytes()) {
            tracing::error!(
                txn_id = ?txn_id, error = %e,
                "accord: sync_writer failed during preaccept — rolling back the registration"
            );
            // Persist failed: this PreAccept is NOT durable. Roll back the
            // conflict-index registration (and the TxnState if we created it) so
            // the non-durable txn does not linger as a phantom dependency that
            // would make later linearizable reads on this key dep-wait until
            // timeout. Mirrors the commit/apply persist-before-advance discipline.
            self.conflict_index.remove(&txn_id);
            if newly_created {
                self.txn_states.remove(&txn_id);
            }
            return SmResponse::None;
        }

        SmResponse::PreAcceptOK { txn_id, t, deps }
    }

    // -----------------------------------------------------------------------
    // Accept handler
    // -----------------------------------------------------------------------

    /// Handle an Accept message.
    ///
    /// 1. Check ballot: NACK if a higher ballot has been promised.
    /// 2. If already Committed or Applied, this is a no-op (return AcceptOK).
    /// 3. Update TxnState with accepted ballot, timestamp, deps.
    /// 4. Persist before reply.
    /// 5. Return AcceptOK.
    pub fn handle_accept(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        t: Timestamp,
        deps: Vec<TxnId>,
        ballot: BallotNumber,
    ) -> SmResponse {
        // Look up or create state.
        let state = self
            .txn_states
            .entry(txn_id)
            .or_insert_with(|| TxnState::new(txn_id, t0));

        // If already committed or applied, Accept is a no-op.
        if state.phase == TxnPhase::Committed || state.phase == TxnPhase::Applied {
            return SmResponse::AcceptOK {
                txn_id,
                ballot,
                deps: state.deps.iter().copied().collect(),
            };
        }

        // Check ballot against promised ballot.
        if ballot < (state.max_ballot_seen.0) {
            return SmResponse::Nack {
                txn_id,
                promised: state.max_ballot_seen,
            };
        }

        // Dependencies observed locally during PreAccept are monotonic. A
        // delayed Accept must not erase a conflict this replica already saw.
        let mut merged = deps;
        merged.extend(state.deps.iter().copied());
        let deps_set = self.shared_deps(&txn_id, merged);
        let accepted_deps: Vec<TxnId> = deps_set.iter().copied().collect();

        // Persist BEFORE advancing in-memory state, as Commit and Apply do. A
        // failed fsync sends no reply, so nothing may change here either: the
        // conflict index must not carry a slow-path `t` this replica never
        // durably accepted.
        let data = format!("Accepted:{}:{}:{}", txn_id.0.time, t.time, ballot.0);
        if let SyncWriteResult::FsyncFailed(e) = self.sync_writer.write_and_sync(data.as_bytes()) {
            tracing::error!(
                txn_id = ?txn_id, error = %e,
                "accord: sync_writer failed during accept — not advancing to Accepted"
            );
            return SmResponse::None;
        }
        if let Some(state) = self.txn_states.get_mut(&txn_id) {
            state.accept(AcceptedBallot(ballot), t, deps_set);
        }

        // The slow path may move the execution timestamp; keep the conflict index
        // in sync so a later PreAccept bumps past the accepted `t` (t_813caf39),
        // and advance the node's shared clock past it too.
        self.conflict_index.set_commit_ts(&txn_id, t);
        self.witness_timestamp(t);

        SmResponse::AcceptOK {
            txn_id,
            ballot,
            deps: accepted_deps,
        }
    }

    // -----------------------------------------------------------------------
    // Commit handler
    // -----------------------------------------------------------------------

    /// Handle a Commit message (fire-and-forget, no response).
    ///
    /// 1. Create or update TxnState.
    /// 2. Lock the final timestamp and deps.
    /// 3. Persist.
    /// 4. Wake any dep waiters.
    pub fn handle_commit(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        t: Timestamp,
        deps: Vec<TxnId>,
    ) -> SmResponse {
        {
            let state = self
                .txn_states
                .entry(txn_id)
                .or_insert_with(|| TxnState::new(txn_id, t0));

            // Idempotent: if already committed or applied, no-op.
            if state.phase == TxnPhase::Committed || state.phase == TxnPhase::Applied {
                return SmResponse::None;
            }
        }

        // Persist the commit BEFORE advancing committed-visible state. Mirrors
        // `handle_apply`: the durable write must succeed before the txn becomes
        // observable as Committed and before its dependency waiters are woken.
        // If fsync fails we send no reply and leave the txn un-committed — the
        // coordinator gets no ack and the commit can be recovered/retried. The
        // old code mutated state (state.commit + committed_txns + woke deps)
        // before the fsync and only logged on failure, so a non-durable commit
        // could unblock dependents (phantom-commit hazard on the commit path).
        let data = format!("Committed:{}:{}", txn_id.0.time, t.time);
        if !self.sync_writer.write_and_sync(data.as_bytes()).is_ok() {
            tracing::error!(
                "accord: sync_writer failed during commit — not advancing to Committed"
            );
            return SmResponse::None;
        }

        // Durable — now safe to advance committed state and wake dependents.
        let deps_set = self.shared_deps(&txn_id, deps);
        if let Some(state) = self.txn_states.get_mut(&txn_id) {
            state.commit(t, deps_set);
        }
        self.committed_txns.insert(txn_id);

        // Lock the committed execution timestamp into the conflict index so a
        // later PreAccept on this key bumps past this txn's real serialization
        // point, not its stale proposed `t0` (t_813caf39). Without this a
        // committed append whose `t` was bumped high is under-counted and a later
        // append lands before it — a list-order real-time inversion.
        self.conflict_index.set_commit_ts(&txn_id, t);

        // Advance the node's shared clock past this execution timestamp so the
        // next `t0` this node mints is `> t` — which keeps a later append after
        // this one even once this txn is applied and GC'd from the conflict index
        // (the index-only bump above cannot survive GC). This is the write-side
        // monotonicity that makes concurrent list appends strict-serializable.
        self.witness_timestamp(t);

        // Wake dep waiters.
        self.last_notified.clear();
        if let Some(waiters) = self.dep_waiters.remove(&txn_id) {
            self.last_notified = waiters;
        }

        // Anything parked on this transaction that executes before it no longer
        // needs to wait for it.
        self.release_waiters_ordered_before(txn_id, t);

        SmResponse::None
    }

    /// Register the conflict-index entries for a transaction this replica
    /// COMMITTED but whose PreAccept it never processed.
    ///
    /// The coordinator's OWN replica drives its Commit/Apply directly and, when
    /// its PreAccept self-vote was skipped (RF=2, where `fast_quorum_size(2) == 1`
    /// would let a lone local vote short-circuit the remote fan-out), never
    /// registered its own txn under its own write-set keys. The replica then holds
    /// the txn's [`TxnState`] (so the commit is durable) but no key→txn index
    /// entry, and the ReadVote dep-wait
    /// ([`Self::unapplied_conflicts_before`], via
    /// [`ConflictIndex::deps_before_t`](ferrosa_storage::accord::conflict_index::ConflictIndex::deps_before_t))
    /// resolves NO dependency on the key. A ReadVote this replica serves at a later
    /// `t` therefore reads the replica's own committed-but-not-yet-applied (the
    /// local apply is DEFERRED until the remote Apply quorum) write as ABSENT —
    /// while a remote replica that DID register it (via the inbound PreAccept) and
    /// already applied the broadcast reads the row. The two F+1 read votes then
    /// disagree and the LWT is refused as non-linearizable
    /// (`lacked F+1 agreement`) instead of returning `ConditionNotMet`.
    ///
    /// Registering at COMMIT (with the finalized `t`) restores the symmetry with a
    /// remote replica without perturbing the PreAccept/Accept quorum: it neither
    /// counts a self-vote nor witnesses a timestamp. Idempotent — a key already
    /// carrying this txn (the RF>=3 self-vote path) is left untouched.
    pub fn register_committed_conflicts(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        keys: &[&[u8]],
        t: Timestamp,
    ) {
        for key in keys {
            if self.conflict_index.has_write(key, &txn_id) {
                continue;
            }
            self.conflict_index.register(
                key,
                InFlightWrite {
                    txn_id,
                    t0,
                    accord_ts: Some(t),
                    status: TxnStatus::Committed,
                },
            );
        }
    }

    /// Handle an Apply (fire-and-forget) — **dep-ordered** at the replica.
    ///
    /// 1. Idempotent no-op if already Applied; ignore an unknown txn.
    /// 2. No-write finalize (empty payload): an LWT whose IF condition did NOT
    ///    hold still *commits* but writes no row. It touches no storage, so there
    ///    is no dependency order to respect — advance it to `Applied` directly,
    ///    then ask the apply engine which parked waiters this unblocks and
    ///    advance them too (so a later read at `t' > t` does not block on this
    ///    phantom dependency until its dep-wait timeout).
    /// 3. Real write: route the mutation through the [`DepWaitApplier`]. If every
    ///    dependency has already applied on this replica, it persists the row
    ///    immediately and cascades to any waiters this unblocks; otherwise it
    ///    parks the mutation and returns an empty list — and we must NOT advance
    ///    the txn to `Applied`. Routing through the engine (never the raw applier)
    ///    is what enforces dependency order at the replica apply path.
    /// 4. For every transaction the engine actually persisted (the primary plus
    ///    any cascade-woken waiters), run the `bookkeep_applied` helper:
    ///    the protocol-log marker, `Applied` flag, conflict-index GC, and the
    ///    dep-wait wake. The storage write precedes the marker; the applier is
    ///    idempotent on `(txn_id, t)`, so a crash between them is recovered by the
    ///    per-txn Apply retry (never a falsely-`Applied` txn).
    pub fn handle_apply(&mut self, txn_id: TxnId, result_data: Vec<u8>) -> SmResponse {
        // A single-key Apply is the degenerate one-entry write-set. An empty
        // payload is the no-write finalize, represented as an empty write-set.
        let writes = if result_data.is_empty() {
            Vec::new()
        } else {
            vec![result_data]
        };
        self.handle_apply_writeset(txn_id, writes)
    }

    /// Apply a **multi-key** transaction: its full write-set, one encoded
    /// mutation per partition this replica owns. Every write is routed through
    /// the dep-ordered apply engine as one unit (parked together, applied
    /// atomically), so writes 2..N are never dropped.
    ///
    /// An empty `writes` (or all-empty entries) is the no-write finalize: the txn
    /// committed but writes no row (a failed-`IF` LWT), so it is advanced to
    /// `Applied` without touching storage and its dep-waiters are woken.
    ///
    /// Whatever the engine actually persists — the primary's N writes plus any
    /// cascade-woken waiters — is **deduplicated by `TxnId`** so each transaction
    /// is advanced to `Applied` and fsyncs its protocol-log marker exactly once
    /// (N markers per txn would corrupt the log).
    pub fn handle_apply_writeset(&mut self, txn_id: TxnId, writes: Vec<Vec<u8>>) -> SmResponse {
        // Owned payloads: borrow a view over them and share the ONE apply body with
        // the borrowed entry point below, so the two shapes cannot drift.
        let borrowed: Vec<&[u8]> = writes.iter().map(|write| write.as_slice()).collect();
        self.handle_apply_writeset_borrowed(txn_id, &borrowed)
    }

    /// The phase decision every apply entry point shares: already applied, a real
    /// write with state, or one of the two no-write finalizes. PURE — it mutates
    /// nothing, so a caller that turns out to owe no durable work can delegate to
    /// the synchronous body without double-doing any state change.
    fn plan_apply(&self, txn_id: TxnId, no_write: bool) -> ApplyDecision {
        match self.txn_states.get(&txn_id) {
            Some(state) => {
                // Already applied: idempotent — do not re-persist or re-apply.
                if state.phase == TxnPhase::Applied {
                    return ApplyDecision::Done(SmResponse::None);
                }
                if no_write {
                    ApplyDecision::NoWriteFinalize
                } else {
                    ApplyDecision::Persist {
                        t: state.t,
                        deps: state.deps.clone(),
                    }
                }
            }
            // No state for this txn: nothing to apply for a real write.
            None if !no_write => ApplyDecision::Done(SmResponse::None),
            // A coordinator can finalize a transaction on replicas that did not
            // register it (for example, when another replica rejected its stale
            // PostgreSQL snapshot). The missing txn still may be a dependency in
            // a committed transaction's merged dependency set. Treat the explicit
            // no-write Apply as terminal and cascade its waiters so they can apply.
            None => ApplyDecision::FinalizeWithoutState,
        }
    }

    /// The dependencies an apply must actually wait on: those that execute BEFORE
    /// this transaction and that this replica still holds live state for.
    ///
    /// The dependency set was computed from `t0`, so it can name a transaction whose
    /// final `t` was bumped past ours; that one waits for us instead (CL-28). A
    /// dependency this replica holds no live state for can never become applied here
    /// — it was applied and then pruned (`prune_applied` forgets the `TxnState` and
    /// leaves only a `finalized` tombstone), or it never registered at all — so the
    /// dep-wait graph would never resolve it and the waiter would park to
    /// abandonment (measured live: ~30% of explicit transactions hit that bound).
    /// The read path refuses to wait on such a dependency too
    /// (`unapplied_conflicts_before`), so the apply path is not stricter than it.
    /// Filtering before the graph sees the set is the whole fix. The result shares
    /// its storage with the transaction's own set, and is that set when nothing
    /// has to go.
    fn ordered_deps(&self, deps: DepSet, t: &Timestamp) -> DepSet {
        let mut ordered = deps.clone();
        for dep in deps.iter().filter(|dep| !self.waits_for(dep, t)) {
            ordered.remove(dep);
        }
        ordered
    }

    /// `wanted` as the set to store for `txn_id`, sharing what it has in common
    /// with a set this replica already holds.
    ///
    /// Two are likely to be nearly the same: the one stored for this transaction
    /// in an earlier phase, and that of the newest dependency, which was ordered
    /// behind all the others. The content is `wanted` whatever it shares with.
    fn shared_deps(&self, txn_id: &TxnId, wanted: Vec<TxnId>) -> DepSet {
        let newest = wanted.iter().max().copied();
        let bases = [Some(*txn_id), newest]
            .into_iter()
            .flatten()
            .filter_map(|id| self.txn_states.get(&id))
            .map(|state| &state.deps);
        DepSet::sharing(wanted, bases)
    }

    /// Whether a transaction executing at `t` must wait for `dep` to apply on
    /// this replica: `dep` executes before it AND this replica still holds live
    /// state for `dep`, so something can still mark it applied here (see
    /// [`Self::ordered_deps`]). The one predicate both the up-front filter and the
    /// lock-free re-check ([`Self::release_parked_from_deps_ordered_after`]) use,
    /// so a dependency the filter would drop can never stay parked on.
    fn waits_for(&self, dep: &TxnId, t: &Timestamp) -> bool {
        !self.executes_after(dep, t) && self.txn_states.contains_key(dep)
    }

    /// Apply a **multi-key** transaction from BORROWED payloads.
    ///
    /// The borrowed twin of [`Self::handle_apply_writeset`], and the path the
    /// coordinator's OWN local apply takes when its write-set is STAGED: the payloads
    /// are slices of the spill's memory map, so no owned `Vec<u8>` is materialized per
    /// entry. Behaviour is identical — every key is routed through the dep-ordered
    /// apply engine as one unit (parked together, applied atomically), writes 2..N are
    /// never dropped, and an empty payload is still the no-write finalize.
    ///
    /// Runs the durable storage step INLINE (holding the apply gate). An inbound
    /// apply uses [`Self::begin_apply_owned`] instead, so *it* does not hold the state
    /// lock across that blocking step; this entry point is for a caller that already
    /// holds the payloads by reference for the whole call.
    pub fn handle_apply_writeset_borrowed(
        &mut self,
        txn_id: TxnId,
        writes: &[&[u8]],
    ) -> SmResponse {
        let no_write = writes.iter().all(|write| write.is_empty());
        match self.plan_apply(txn_id, no_write) {
            ApplyDecision::Done(resp) => resp,
            ApplyDecision::FinalizeWithoutState => {
                // Leaves no TxnState, so remember the decision: the txn's own
                // PreAccept may still be queued behind this finalize (CL-36).
                self.finalized.record(txn_id);
                self.conflict_index.remove(&txn_id);
                // A dependency resolved without a write is still progress for any
                // read waiting on it: advance the same watermark.
                self.applied_epoch = self.applied_epoch.wrapping_add(1);
                let woken = {
                    let _gate = self.apply_gate.lock();
                    self.apply_engine.notify_applied(txn_id)
                };
                // Every woken waiter was persisted by the engine, so its rows are durable.
                self.bookkeep_applied_dedup(woken, true);
                SmResponse::NoWriteFinalized
            }
            ApplyDecision::NoWriteFinalize => {
                // No-write finalize: nothing to persist and no dependency ordering
                // to respect. Advance to Applied, then advance any waiters it
                // unblocks. NO durable row was written, so the marker is this
                // transaction's only durable record: `rows_durable = false`.
                if self.bookkeep_applied(txn_id, Vec::new(), false) == AppliedAck::Withhold {
                    // Marker fsync failed and there is no durable row behind it —
                    // fail loud, leave Committed; Apply retries.
                    return SmResponse::None;
                }
                let woken = {
                    let _gate = self.apply_gate.lock();
                    self.apply_engine.notify_applied(txn_id)
                };
                self.bookkeep_applied_dedup(woken, true);
                SmResponse::None
            }
            ApplyDecision::Persist { t, deps } => {
                // A duplicate Apply for a txn whose durable write is already in
                // flight on the lock-free path (which released the state lock across
                // it) must not run that write a second time. The caller's
                // `await_txn_applied` waits for the first one to finish.
                if self.applying.contains(&txn_id) {
                    return SmResponse::None;
                }
                let deps = self.ordered_deps(deps, &t);
                // Drop no-write entries (empty payloads): a key the replica owns but
                // for which this txn writes no row. `no_write == false` here, so at
                // least one entry survives.
                let writes: Vec<&[u8]> = writes
                    .iter()
                    .copied()
                    .filter(|data| !data.is_empty())
                    .collect();
                let views: Vec<MutationView<'_>> = writes
                    .iter()
                    .map(|data| MutationView { data, t, deps: &[] })
                    .collect();
                let applied = {
                    // Serialize with the lock-free path: the engine's park/cascade
                    // decision is a check-then-act the state lock no longer covers.
                    let _gate = self.apply_gate.lock();
                    self.apply_engine
                        .try_apply_waiting_on(txn_id, &deps, &views)
                };
                let applied = match applied {
                    Ok(applied) => applied,
                    Err(e) => {
                        // Storage apply failed: do NOT advance to Applied — fail
                        // loud, never fake success. The coordinator gets no implicit
                        // ack; the engine kept the write-set for the next retry.
                        tracing::error!(%e, "accord: storage applier failed — not advancing to Applied");
                        return SmResponse::None;
                    }
                };
                if applied.is_empty() {
                    // Parked behind an unapplied dependency. This txn advances to
                    // Applied later, when its last dependency's apply cascades to it.
                    return SmResponse::None;
                }
                // Persisted: the primary's writes plus any cascade-woken waiters.
                // Dedup by TxnId so each txn is marked Applied / fsynced exactly once.
                // The engine returned these only after its own commit-log fsync, so
                // every one of them has durable rows.
                self.bookkeep_applied_dedup(applied, true);
                SmResponse::None
            }
        }
    }

    /// Phase 1 of the **lock-free** inbound apply: decide, under the state lock, and
    /// hand back the durable work to run outside it.
    ///
    /// [`Self::handle_apply_writeset_borrowed`] split at the blocking storage step.
    /// It shares `Self::plan_apply` with that method, so the two cannot drift on
    /// the decision; the no-write finalizes have no storage batch to move out and
    /// delegate to it directly.
    ///
    /// On the real-write path it RESERVES `txn_id` in `self.applying`: a concurrent
    /// duplicate Apply then sees the reservation and does nothing, which preserves
    /// the "exactly one `Applied` marker per txn" contract the state lock used to
    /// give.
    ///
    /// A real write whose Commit has not been processed here yet is kept, not
    /// applied: until Commit this replica knows at most a proposed timestamp and a
    /// partial dependency set.
    pub fn begin_apply_owned(&mut self, txn_id: TxnId, writes: Vec<Vec<u8>>) -> ApplyStep {
        let no_write = writes.iter().all(|write| write.is_empty());
        if no_write {
            // The coordinator decided the transaction writes nothing.
            self.early_applies.remove(&txn_id);
        } else if self.awaits_commit(&txn_id) {
            tracing::debug!(
                ?txn_id,
                "accord: Apply arrived before its Commit; keeping it"
            );
            self.early_applies
                .entry(txn_id)
                .or_insert_with(|| EarlyApply {
                    since: std::time::Instant::now(),
                    writes,
                });
            return ApplyStep::Done(SmResponse::None);
        }
        match self.plan_apply(txn_id, no_write) {
            ApplyDecision::Done(resp) => ApplyStep::Done(resp),
            ApplyDecision::FinalizeWithoutState | ApplyDecision::NoWriteFinalize => {
                let borrowed: Vec<&[u8]> = writes.iter().map(Vec::as_slice).collect();
                ApplyStep::Done(self.handle_apply_writeset_borrowed(txn_id, &borrowed))
            }
            ApplyDecision::Persist { t, deps } => {
                if !self.applying.insert(txn_id) {
                    // A duplicate Apply for a txn already persisting: the caller's
                    // `await_txn_applied` waits for the first one.
                    return ApplyStep::Done(SmResponse::None);
                }
                let deps = self.ordered_deps(deps, &t);
                let writes: Vec<Vec<u8>> = writes.into_iter().filter(|w| !w.is_empty()).collect();
                ApplyStep::Durable(Box::new(ApplyDurableWork {
                    gate: Arc::clone(&self.apply_gate),
                    engine: Arc::clone(&self.apply_engine),
                    txn_id,
                    t,
                    deps,
                    writes,
                }))
            }
        }
    }

    /// Whether this replica has yet to process the Commit of `txn_id`.
    fn awaits_commit(&self, txn_id: &TxnId) -> bool {
        match self.txn_states.get(txn_id) {
            Some(state) => state.phase.rank() < TxnPhase::Committed.rank(),
            None => !self.finalized.was_applied(txn_id),
        }
    }

    /// Whether an Apply for `txn_id` is kept until its Commit.
    pub fn holds_early_apply(&self, txn_id: &TxnId) -> bool {
        self.early_applies.contains_key(txn_id)
    }

    /// Hand back the write-set kept for `txn_id`, once its Commit is durable here.
    /// `None` while the Commit is still outstanding (or its log write failed), so
    /// the rows stay kept for the next Commit delivery.
    pub fn take_early_apply(&mut self, txn_id: &TxnId) -> Option<Vec<Vec<u8>>> {
        if self.awaits_commit(txn_id) {
            return None;
        }
        self.early_applies.remove(txn_id).map(|early| early.writes)
    }

    /// The write-sets that have waited `max_age` or longer for their Commit. They
    /// are kept, not dropped: each is a committed write this replica cannot place
    /// until it learns the Commit.
    pub fn overdue_early_applies(
        &self,
        max_age: std::time::Duration,
    ) -> Option<OverdueEarlyApplies> {
        // Comparing elapsed() inside the loop adds traversal time to later
        // entries. Use one cutoff for both eligibility and oldest selection.
        let now = std::time::Instant::now();
        let mut overdue: Option<OverdueEarlyApplies> = None;
        for (txn_id, early) in &self.early_applies {
            let waited = now.saturating_duration_since(early.since);
            if waited < max_age {
                continue;
            }
            let report = overdue.get_or_insert(OverdueEarlyApplies {
                total: 0,
                oldest: *txn_id,
                waited,
            });
            report.total += 1;
            if waited > report.waited || (waited == report.waited && *txn_id < report.oldest) {
                report.oldest = *txn_id;
                report.waited = waited;
            }
        }
        overdue
    }

    /// [`Self::overdue_early_applies`] with the configured stall bound.
    pub fn overdue_early_applies_default(&self) -> Option<OverdueEarlyApplies> {
        self.overdue_early_applies(self.apply_engine.stall_bound())
    }

    /// Phase 3 of the **lock-free** inbound apply: under the state lock, mark the
    /// durably-persisted transactions `Applied`.
    ///
    /// This is exactly the tail of [`Self::handle_apply_writeset_borrowed`] —
    /// protocol-log `Applied` marker, `Applied` advance, conflict-index GC, dep-wait
    /// wake — run after the storage batch has already committed. An empty `applied`
    /// (the write-set parked on a dependency, or the storage write failed) advances
    /// nothing and stays `Committed`, exactly as the synchronous path does.
    pub fn finish_apply(&mut self, txn_id: TxnId, outcome: ApplyDurableOutcome) -> SmResponse {
        // Release the reservation whatever the outcome.
        self.applying.remove(&txn_id);
        if !outcome.storage_ok {
            return SmResponse::None;
        }
        for (id, _) in &outcome.applied {
            self.applying.remove(id);
        }
        let parked = !outcome.applied.iter().any(|(id, _)| *id == txn_id);
        // `storage_ok` was required above, so the engine's own commit-log fsync has
        // already returned for every id here: their rows are durable.
        self.bookkeep_applied_dedup(outcome.applied, true);
        if parked {
            self.release_parked_from_deps_ordered_after(txn_id);
        }
        SmResponse::None
    }

    /// Reserve every transaction whose write-set storage refused, and hand back the
    /// retry to run outside the state lock. `None` when there is nothing to retry.
    ///
    /// The coordinator does not send an Apply again once it has its quorum, so this
    /// is what brings the replica up to date after a transient storage failure. The
    /// reservation keeps a repeated Apply off the same transaction, as it does for
    /// [`Self::begin_apply_owned`].
    pub fn begin_apply_retry(&mut self) -> Option<ApplyRetryWork> {
        let mut txns = self.apply_engine.refused_txns();
        txns.retain(|txn_id| self.applying.insert(*txn_id));
        (!txns.is_empty()).then(|| ApplyRetryWork {
            gate: Arc::clone(&self.apply_gate),
            engine: Arc::clone(&self.apply_engine),
            txns,
        })
    }

    /// Release the reservations and mark what the retry persisted `Applied`.
    /// Returns how many transactions that was.
    pub fn finish_apply_retry(&mut self, outcome: ApplyRetryOutcome) -> usize {
        for txn_id in &outcome.reserved {
            self.applying.remove(txn_id);
        }
        let distinct: HashSet<TxnId> = outcome.applied.iter().map(|(id, _)| *id).collect();
        // Storage accepted every one of them, so their rows are durable.
        self.bookkeep_applied_dedup(outcome.applied, true);
        distinct.len()
    }

    /// Re-check, under the state lock, the dependencies a lock-free apply parked
    /// `waiter` on, and waive every one it no longer waits for ([`Self::waits_for`]):
    /// one that has since committed AFTER it, or one whose live state is gone.
    ///
    /// [`Self::begin_apply_owned`] filters the dependency set under the state
    /// lock, but the park happens later, without it. A dependency that commits
    /// with a later `t` in between runs [`Self::release_waiters_ordered_before`]
    /// while `waiter` is not parked yet, so nothing releases it, and `waiter`
    /// then parks on a transaction ordered after it. That transaction never
    /// applies first when its own read (a PostgreSQL snapshot barrier) waits for
    /// `waiter` — the two wait on each other until the barrier abstains. A
    /// dependency committing after this check finds `waiter` parked and releases
    /// it itself, so together the two checks leave no window.
    ///
    /// The maintenance prune can run in the same window. It drops an `Applied`
    /// dependency's `TxnState` and the dep-wait graph's record that it applied
    /// (`forget_graph_applied`), so the durable step parks `waiter` on a
    /// transaction nothing will ever mark applied again. `waiter` then stayed
    /// `Committed` for the life of the process and every later conflicting
    /// transaction parked behind it (t_e87f6ac0). A prune after this check finds
    /// nothing to break: `waiter` is parked only on dependencies with live,
    /// unapplied state, and those wake it when they apply.
    fn release_parked_from_deps_ordered_after(&mut self, waiter: TxnId) {
        let Some(t) = self
            .txn_states
            .get(&waiter)
            .filter(|state| state.phase == TxnPhase::Committed)
            .map(|state| state.t)
        else {
            // It applied while this duplicate Apply was outside the state lock.
            // Left parked, its write-set would stay held and be written again.
            let _gate = self.apply_gate.lock();
            self.apply_engine.discard_park(waiter);
            return;
        };
        let mut released: Vec<(TxnId, Vec<u8>)> = Vec::new();
        {
            // The engine's park/cascade is single-writer under the apply gate.
            let _gate = self.apply_gate.lock();
            for dep in self.apply_engine.parked_deps_of(&waiter) {
                if !self.waits_for(&dep, &t) {
                    released.extend(self.apply_engine.waive_dependency(waiter, dep));
                }
            }
        }
        // Each released write-set was applied by `waive_dependency`, so its rows
        // are durable.
        self.bookkeep_applied_dedup(released, true);
    }

    /// Whether `dep` is committed with an execution timestamp later than `t`, so
    /// it executes after a transaction at `t` and that transaction must not wait
    /// for it. A dependency whose final `t` is not yet known may still execute
    /// first, so it is not waived here; [`Self::release_waiters_ordered_before`]
    /// waives it when its commit lands.
    fn executes_after(&self, dep: &TxnId, t: &Timestamp) -> bool {
        self.txn_states
            .get(dep)
            .is_some_and(|state| state.phase == TxnPhase::Committed && state.t > *t)
    }

    /// `dep` just committed at `dep_t`. Every transaction parked on it that
    /// executes earlier (`t < dep_t`) is released from that wait and applied if it
    /// was its last (CL-28). Two transactions that each list the other as a
    /// dependency would otherwise wait on each other until a timeout failed both.
    fn release_waiters_ordered_before(&mut self, dep: TxnId, dep_t: Timestamp) {
        let mut released: Vec<(TxnId, Vec<u8>)> = Vec::new();
        {
            // Hold the apply gate: a lock-free apply parks under it, not under the
            // state lock. Without it this could waive a waiter whose waits are
            // registered but whose write-set is not stored yet, marking it applied
            // with nothing persisted.
            let _gate = self.apply_gate.lock();
            for waiter in self.apply_engine.waiters_on(&dep) {
                let executes_before = self
                    .txn_states
                    .get(&waiter)
                    .is_some_and(|state| state.phase == TxnPhase::Committed && state.t < dep_t);
                if executes_before {
                    released.extend(self.apply_engine.waive_dependency(waiter, dep));
                }
            }
        }
        // Each released waiter's parked write-set was applied by `waive_dependency`
        // (or it would not be in the list), so its rows are durable.
        self.bookkeep_applied_dedup(released, true);
    }

    /// Run [`bookkeep_applied`] **once per distinct `TxnId`** in `applied`.
    ///
    /// A multi-key txn appears as N entries with the same `TxnId` (one per
    /// applied key); the post-apply bookkeeping — protocol-log marker fsync,
    /// `Applied` advance, conflict-index GC, dep-wait wake — is a per-transaction
    /// action and must fire exactly once. The first entry's data is used; later
    /// same-txn entries are skipped (their write is already durable). Each is
    /// best-effort: a fsync failure with durable rows still advances (see
    /// [`bookkeep_applied`]); without them it leaves that txn `Committed` for its
    /// Apply retry to re-drive (storage apply is idempotent), never falsely
    /// `Applied`.
    ///
    /// `rows_durable` is the caller's knowledge of the storage half, and is uniform
    /// for one call because every entry here was returned *by* a storage apply that
    /// returned `Ok`.
    fn bookkeep_applied_dedup(&mut self, applied: Vec<(TxnId, Vec<u8>)>, rows_durable: bool) {
        let mut bookkept: HashSet<TxnId> = HashSet::new();
        for (applied_id, applied_data) in applied {
            if bookkept.insert(applied_id) {
                // The decision is consumed by the phase advance inside; only the
                // no-write path has a reply to withhold, and it calls
                // `bookkeep_applied` directly.
                let _ = self.bookkeep_applied(applied_id, applied_data, rows_durable);
            }
        }
    }

    /// Post-apply bookkeeping for a transaction the apply engine has **already
    /// persisted** (or a no-write finalize): record the protocol-log `Applied`
    /// marker and, from that one decision, advance the in-memory state to
    /// `Applied`, GC the conflict index, and wake any `ReadVote` dep-wait parked on
    /// this transaction.
    ///
    /// The marker write and the ack decision are this ONE function — the journal
    /// seam (see [`crate::accord::applied_journal`]). It returns the journal's
    /// [`AppliedAck`], and the returned `Ack` is exactly what the ack gate reads,
    /// because `Applied` is the phase [`crate::accord::handlers::await_txn_applied`]
    /// waits for. `rows_durable` keeps "the rows are on disk" apart from "the
    /// journal recorded the decision", so a marker fsync failure cannot withhold an
    /// ack for a transaction whose rows are already durable and readable (G1).
    fn bookkeep_applied(
        &mut self,
        txn_id: TxnId,
        result_data: Vec<u8>,
        rows_durable: bool,
    ) -> AppliedAck {
        let ack = record_applied_marker(&*self.sync_writer, txn_id, rows_durable);
        if ack == AppliedAck::Withhold {
            // Nothing durable records the apply: leave the txn undecided so the
            // finalize retry re-drives it.
            return AppliedAck::Withhold;
        }

        if let Some(state) = self.txn_states.get_mut(&txn_id) {
            state.apply(result_data);
        }
        self.conflict_index.mark_applied(&txn_id);
        // A completed dependency resolution: advance the progress watermark the
        // dependency wait reads. See the `applied_epoch` field.
        self.applied_epoch = self.applied_epoch.wrapping_add(1);

        // Wake any ReadVote dep-wait parked on a conflicting transaction reaching
        // Applied. Broadcast (all parked reads re-check their own condition under
        // the lock); see [`Self::applied_notify`].
        self.applied_notify.notify_waiters();

        AppliedAck::Ack
    }

    // -----------------------------------------------------------------------
    // Recover handler
    // -----------------------------------------------------------------------

    /// Handle a Recover message.
    ///
    /// Updates promised ballot (NOT accepted ballot) and returns current
    /// state for the transaction.
    pub fn handle_recover(
        &mut self,
        txn_id: TxnId,
        t0: Timestamp,
        ballot: BallotNumber,
    ) -> Option<TxnState> {
        let state = self
            .txn_states
            .entry(txn_id)
            .or_insert_with(|| TxnState::new(txn_id, t0));

        // NACK if recovery ballot is lower than our promised ballot.
        if ballot < (state.max_ballot_seen.0) {
            return None;
        }

        // Update promised ballot only (NOT accepted ballot).
        if ballot > (state.max_ballot_seen.0) {
            state.join_ballot(PromisedBallot(ballot));
        }

        Some(state.clone())
    }

    /// Mutable access to the conflict index (for test setup).
    pub fn conflict_index_mut(&mut self) -> &mut ConflictIndex {
        &mut self.conflict_index
    }

    /// Read access to the conflict index.
    pub fn conflict_index(&self) -> &ConflictIndex {
        &self.conflict_index
    }

    /// Remove transactions that have reached the Applied phase.
    ///
    /// Applied transactions are fully committed and their mutations have been
    /// persisted. Retaining them in `txn_states` and `committed_txns`
    /// indefinitely causes unbounded memory growth under sustained write load.
    ///
    /// Returns the number of entries removed.
    pub fn prune_applied(&mut self) -> usize {
        let before = self.txn_states.len() + self.committed_txns.len();

        // Collect TxnIds that have reached Applied phase.
        let applied_ids: Vec<TxnId> = self
            .txn_states
            .iter()
            .filter(|(_, state)| state.phase == TxnPhase::Applied)
            .map(|(id, _)| *id)
            .collect();

        for id in &applied_ids {
            self.txn_states.remove(id);
            self.committed_txns.remove(id);
            self.dep_waiters.remove(id);
            // Forgetting the state must not forget the decision: a PreAccept
            // delayed past this prune would otherwise register it again (CL-36). The
            // tombstone records that this txn was durably APPLIED, not merely decided, so
            // a retried Apply can still be acked from it (see `was_applied_and_pruned`).
            self.finalized.record_applied(*id);
        }

        // Also GC the conflict index for applied transactions.
        self.conflict_index.gc_applied();

        // Drop decided-txn tombstones the retention floor now covers. Without a
        // clock there is no time domain, and the record is bounded by its
        // capacity alone (the production builder warns when that happens).
        if let Some(clock) = &self.clock {
            let now = clock.now();
            self.finalized.advance_horizon(now);
        }

        // The applier's idempotency set is pruned in LOCKSTEP, on the SAME floor:
        // an entry at or below it belongs to a transaction this replica has
        // applied and can no longer be asked to re-apply, so its record can never
        // be consulted again (see `EngineStorageApplier::prune_applied_below`).
        // This is the counterpart the applied-transaction prune was missing — the
        // set used to grow with the lifetime transaction count while the volatile
        // `TxnState`s did not.
        self.prune_applied_idempotency();

        // The dep-wait graph's own `applied`/`aborted` records are forgotten on
        // the SAME state watermark, by exact id: the transactions whose `TxnState`
        // this prune just dropped. Its `prune(max_age)` is test-only, so without
        // this those sets also grew for the life of the process.
        self.apply_engine.forget_graph_applied(&applied_ids);

        let after = self.txn_states.len() + self.committed_txns.len();
        before - after
    }

    /// Drop the apply engine's idempotency records at or below the
    /// decided-transaction retention floor, returning how many were dropped.
    ///
    /// The floor ([`Self::finalized_floor`]) is the watermark past which a
    /// record can no longer be replayed: the state machine refuses a late
    /// PreAccept for a floored id (so the id can never regain a `TxnState`), and
    /// [`Self::handle_apply_writeset_borrowed`] returns *before* the applier
    /// whenever the id has no live `TxnState`. Called by [`Self::prune_applied`]
    /// so the two prunes share one watermark; exposed so a test can drive it
    /// with synthetic time instead of sleeping.
    pub fn prune_applied_idempotency(&mut self) -> usize {
        match self.finalized.floor() {
            Some(floor) => self.apply_engine.prune_applied_below(floor),
            // No floor yet (no clock wired and no restart floor): there is no
            // watermark, so there is nothing provably unreplayable to drop.
            None => 0,
        }
    }

    /// The decided-transaction retention floor, if any — the watermark past
    /// which a transaction is provably beyond replay (see
    /// [`crate::accord::finalized`]).
    pub fn finalized_floor(&self) -> Option<Timestamp> {
        self.finalized.floor()
    }

    /// Resident byte footprint of the apply engine's idempotency record, for the
    /// maintenance memory check (the set used to grow with the lifetime
    /// transaction count; it now tracks the replay window).
    pub fn applied_idempotency_footprint(&self) -> usize {
        self.apply_engine.applied_footprint_bytes()
    }

    /// Log a PreAccept refused because its transaction is already decided.
    ///
    /// A tombstone refusal is the CL-36 late PreAccept itself: rare, and logged
    /// per transaction at DEBUG (the hot-path rule forbids INFO with a txn id).
    /// A floor refusal can repeat for every transaction from a coordinator
    /// whose clock lags, so it WARNs on the edge only.
    fn note_refused_preaccept(&mut self, txn_id: TxnId, by: DecidedBy) {
        tracing::debug!(
            txn_id = ?txn_id, ?by,
            "accord: refusing a PreAccept for an already-decided transaction"
        );
        if by == DecidedBy::Floor && !self.refusing_by_floor {
            self.refusing_by_floor = true;
            tracing::warn!(
                floor = ?self.finalized.floor(),
                "accord: refusing PreAccepts at or below the decided-txn floor (restart, \
                 retention or eviction); a coordinator whose clock lags this node's will \
                 see every PreAccept refused here"
            );
        }
    }

    /// Advance the decided-txn retention horizon to `now` (see
    /// [`crate::accord::finalized::FinalizedTxns::advance_horizon`]). Called by
    /// [`Self::prune_applied`] with the wired clock; exposed so tests can drive
    /// the horizon with synthetic time instead of sleeping.
    pub fn advance_finalized_horizon(&mut self, now: Timestamp) -> usize {
        self.finalized.advance_horizon(now)
    }

    /// Number of exact decided-txn tombstones held.
    pub fn finalized_tombstones(&self) -> usize {
        self.finalized.len()
    }

    /// Whether `txn_id` was durably applied by this replica and then pruned.
    ///
    /// `prune_applied` removes the volatile `TxnState`, so `get_state` returns `None` for
    /// a transaction this replica has already applied. The Apply-ack path must not read
    /// that `None` as "never applied" — the durable apply is still true, its record lives
    /// in the applied tombstone, and a replica must not refuse to ack work it already did.
    pub fn was_applied_and_pruned(&self, txn_id: &TxnId) -> bool {
        self.finalized.was_applied(txn_id)
    }

    /// Number of transactions currently tracked.
    pub fn txn_count(&self) -> usize {
        self.txn_states.len()
    }

    /// Number of committed transactions tracked.
    pub fn committed_count(&self) -> usize {
        self.committed_txns.len()
    }
}

// ---------------------------------------------------------------------------
// Production wiring: construct a state machine with a real storage applier
// ---------------------------------------------------------------------------

/// Build the production [`AccordStateMachine`] wired to durably persist
/// applied LWT mutations to the live
/// [`StorageEngine`](ferrosa_storage::engine::StorageEngine).
///
/// This is the single construction seam used by the cluster controller
/// (`controller/cluster.rs`). It wires an
/// [`EngineStorageApplier`](crate::accord::apply::EngineStorageApplier) so that
/// `handle_apply` writes the row to storage BEFORE marking the transaction
/// `Applied` — closing the production phantom-write gap
/// (`bug-accord-lwt-acks-phantom-write.md`), where a replica recorded
/// `(txn_id, t)` and returned `ApplyOK` while nothing was persisted.
///
/// Environment variable tuning the **apply** bound: how long a transaction may
/// wait for its ordered dependencies to reach `Applied` before the coordinator
/// abandons it — rolls it back, never commits it — and tells the client to retry.
///
/// This is the knob an operator raises for a slow mutator: a client updating many
/// rows in one transaction legitimately needs a larger window than a benchmark
/// burst.
pub const TXN_TIMEOUT_ENV: &str = "FERROSA_ACCORD_TXN_TIMEOUT_SECS";

/// Environment variable tuning the **barrier** bound: how long the PostgreSQL
/// snapshot-barrier read-vote (and every inbound `ReadVote`) waits for its
/// conflicting transactions to reach `Applied` before it ABSTAINS.
///
/// A separate knob, and deliberately tighter than the apply bound, because the
/// two waits have opposite costs. Raising the apply bound buys a slow
/// transaction time to finish; raising the barrier bound only makes a *failing*
/// transaction slower — an abstain is fail-loud and the client retries, so there
/// is nothing to wait longer for.
pub const BARRIER_TIMEOUT_ENV: &str = "FERROSA_ACCORD_BARRIER_TIMEOUT_SECS";

/// Default **apply** bound.
///
/// Single-sourced from [`crate::accord::epoch_drain::DEFAULT_TXN_TIMEOUT`] on
/// purpose: the epoch drain period is sized as `SkewMax + DEFAULT_TXN_TIMEOUT`,
/// so an in-flight transaction is never cut off by a drain shorter than the
/// transaction bound. An operator who raises this must raise the drain with it.
pub const DEFAULT_TXN_TIMEOUT: std::time::Duration =
    crate::accord::epoch_drain::DEFAULT_TXN_TIMEOUT;

/// Default **barrier** abstain bound — the historical dependency-wait value.
pub const DEFAULT_BARRIER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Sentinel meaning "not yet resolved".
const TIMEOUT_UNRESOLVED: u64 = u64::MAX;

/// The resolved apply bound, cached as nanoseconds.
///
/// Read on the hot path — every inbound Apply and every abandoned transaction —
/// so it is a single relaxed atomic load: no lock, no allocation, no
/// `spawn_blocking` hop, no repeated `getenv`. An operator setting is
/// process-wide by nature (it comes from the environment at startup), so one
/// atomic is the whole store; there is deliberately no per-instance copy to
/// drift out of sync.
static TXN_TIMEOUT_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(TIMEOUT_UNRESOLVED);

/// The resolved barrier abstain bound, cached as nanoseconds (same rationale).
static BARRIER_TIMEOUT_NANOS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(TIMEOUT_UNRESOLVED);

/// Parse an operator setting into a bound.
///
/// Pure, so it is testable without touching the process environment — `set_var`
/// is process-global and racy under parallel tests. A non-numeric,
/// non-positive, or non-finite value is reported and ignored rather than
/// silently clamped to zero: zero would fail every transaction the instant it
/// parked, which is a footgun, not a configuration.
fn resolve_bound(
    raw: Option<&str>,
    env: &str,
    default: std::time::Duration,
) -> std::time::Duration {
    match raw {
        Some(value) => match value.trim().parse::<f64>() {
            Ok(secs) if secs.is_finite() && secs > 0.0 => std::time::Duration::from_secs_f64(secs),
            _ => {
                tracing::warn!(
                    value = %value,
                    env,
                    "accord: ignoring invalid timeout; using the default"
                );
                default
            }
        },
        None => default,
    }
}

/// Parse [`TXN_TIMEOUT_ENV`] into the apply bound.
pub fn resolve_txn_timeout(raw: Option<&str>) -> std::time::Duration {
    resolve_bound(raw, TXN_TIMEOUT_ENV, DEFAULT_TXN_TIMEOUT)
}

/// Parse [`BARRIER_TIMEOUT_ENV`] into the barrier abstain bound.
pub fn resolve_barrier_timeout(raw: Option<&str>) -> std::time::Duration {
    resolve_bound(raw, BARRIER_TIMEOUT_ENV, DEFAULT_BARRIER_TIMEOUT)
}

/// A cached nanosecond bound: one relaxed load once resolved, `parse` on the
/// first caller. First writer wins; a racing writer resolves the same
/// environment, so the loser's value is identical and either store is correct.
#[inline]
fn cached_bound(
    slot: &std::sync::atomic::AtomicU64,
    env: &str,
    parse: fn(Option<&str>) -> std::time::Duration,
) -> std::time::Duration {
    let cached = slot.load(std::sync::atomic::Ordering::Relaxed);
    if cached != TIMEOUT_UNRESOLVED {
        return std::time::Duration::from_nanos(cached);
    }
    let resolved = parse(std::env::var(env).ok().as_deref());
    let nanos = resolved.as_nanos().min(u64::MAX as u128) as u64;
    let _ = slot.compare_exchange(
        TIMEOUT_UNRESOLVED,
        nanos,
        std::sync::atomic::Ordering::Relaxed,
        std::sync::atomic::Ordering::Relaxed,
    );
    resolved
}

/// The process-wide **apply** bound (see [`TXN_TIMEOUT_ENV`]), a lock-free read.
#[inline]
pub fn configured_txn_timeout() -> std::time::Duration {
    cached_bound(&TXN_TIMEOUT_NANOS, TXN_TIMEOUT_ENV, resolve_txn_timeout)
}

/// The process-wide **barrier abstain** bound (see [`BARRIER_TIMEOUT_ENV`]),
/// a lock-free read.
#[inline]
pub fn configured_barrier_timeout() -> std::time::Duration {
    cached_bound(
        &BARRIER_TIMEOUT_NANOS,
        BARRIER_TIMEOUT_ENV,
        resolve_barrier_timeout,
    )
}

/// `node_id` is the Accord node identifier, `sync_writer` the protocol-log
/// fsync writer, and `storage` the live engine handle whose write/batch path
/// the applier persists through.
pub fn build_accord_state_machine(
    node_id: u64,
    sync_writer: Arc<dyn SyncWriter>,
    storage: Arc<ferrosa_storage::engine::StorageEngine>,
    clock: Option<Arc<HybridLogicalClock>>,
) -> AccordStateMachine {
    let engine_applier = Arc::new(crate::accord::apply::EngineStorageApplier::new(
        storage.clone(),
    ));
    // When a CDC bus is attached, publish CommittedToCluster on apply so live
    // CQL SUBSCRIBE ... ON COMMITTED (and Arrow Flight) see Accord-committed
    // writes; otherwise use the engine applier directly.
    let applier: Arc<dyn crate::accord::apply::StorageApplier> = match storage.cdc_bus() {
        Some(bus) => Arc::new(crate::accord::apply::CdcPublishingApplier::new(
            engine_applier,
            bus,
        )),
        None => engine_applier,
    };
    let reader = Arc::new(crate::accord::apply::EngineStorageReader::new(storage));
    let sm = AccordStateMachine::with_applier_and_reader(node_id, sync_writer, applier, reader);
    // Share the node's HLC so the replica advances it past every witnessed
    // execution timestamp (t_813caf39). `None` in setups with no shared clock.
    match clock {
        Some(c) => sm.with_clock(c),
        None => {
            tracing::warn!(
                "accord: no shared HLC wired; the decided-txn record has no restart floor or \
                 retention horizon and is bounded by capacity alone (FMEA CL-36)"
            );
            sm
        }
    }
}

// Helper extension for TxnPhase to expose rank for comparison.
trait TxnPhaseExt {
    fn rank(&self) -> u8;
}

impl TxnPhaseExt for TxnPhase {
    fn rank(&self) -> u8 {
        match self {
            TxnPhase::PreAccepted => 0,
            TxnPhase::Accepted => 1,
            TxnPhase::Committed => 2,
            TxnPhase::Applied => 3,
        }
    }
}

// ===========================================================================
// Tests — 39 total
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accord::apply::{ApplyError, ApplyMutation, StorageApplier};
    use crate::accord::handlers::DEFAULT_TXN_TIMEOUT;
    use ferrosa_storage::accord::sync_writer::{MockSyncWriter, SyncWriteCall};
    use parking_lot::Mutex;

    /// The operator tunable resolves to the bound the operator asked for, and every
    /// malformed or nonsensical value falls back to the default rather than silently
    /// disabling the bound — a 0 s bound would abandon every transaction the instant
    /// it parked, turning a config typo into an outage.
    #[test]
    fn txn_timeout_resolver_honours_valid_values_and_rejects_the_rest() {
        assert_eq!(resolve_txn_timeout(None), DEFAULT_TXN_TIMEOUT);
        assert_eq!(
            resolve_txn_timeout(Some("30")),
            std::time::Duration::from_secs(30)
        );
        assert_eq!(
            resolve_txn_timeout(Some(" 2.5 ")),
            std::time::Duration::from_secs_f64(2.5)
        );
        for bad in ["", "   ", "abc", "0", "-1", "0.0", "inf", "-inf", "NaN"] {
            assert_eq!(
                resolve_txn_timeout(Some(bad)),
                DEFAULT_TXN_TIMEOUT,
                "{bad:?} must fall back to the default, never disable the bound"
            );
        }
    }

    /// The apply bound and the barrier abstain bound are independent knobs, and
    /// both resolve/reject the same way.
    ///
    /// The apply bound buys a slow transaction time to finish; the barrier bound
    /// only paces a *failing* transaction, so it must be tunable separately and
    /// must never silently inherit the apply value.
    #[test]
    fn the_apply_and_barrier_bounds_are_independently_tunable() {
        assert_eq!(resolve_barrier_timeout(None), DEFAULT_BARRIER_TIMEOUT);
        assert_eq!(
            resolve_barrier_timeout(Some("12")),
            std::time::Duration::from_secs(12)
        );
        for bad in ["", "nope", "0", "-3", "inf", "NaN"] {
            assert_eq!(
                resolve_barrier_timeout(Some(bad)),
                DEFAULT_BARRIER_TIMEOUT,
                "{bad:?} must fall back to the barrier default"
            );
        }
        // A malformed value for one knob must not move the other.
        assert_eq!(resolve_txn_timeout(Some("nope")), DEFAULT_TXN_TIMEOUT);
        assert_ne!(
            DEFAULT_BARRIER_TIMEOUT, DEFAULT_TXN_TIMEOUT,
            "the defaults are deliberately different: an abstain has nothing to wait longer for"
        );
    }

    /// Both cached reads are stable: the first resolution wins and every later
    /// call returns the identical value from the lock-free atomic, so two
    /// concurrent waiters cannot disagree about either bound.
    #[test]
    fn configured_bounds_are_stable_across_calls() {
        let first = configured_txn_timeout();
        assert_eq!(first, configured_txn_timeout());
        assert!(first > std::time::Duration::ZERO);
        let barrier = configured_barrier_timeout();
        assert_eq!(barrier, configured_barrier_timeout());
        assert!(barrier > std::time::Duration::ZERO);
    }

    /// `dep_detail` must separate a dependency this replica never registered
    /// ("absent") from one it registered but never applied.
    ///
    /// They need different fixes, and the live log otherwise shows only a
    /// dependency count — which is why the apply-side stall could not be
    /// attributed from production.
    #[test]
    fn dep_detail_names_absent_dependencies_separately() {
        let writer = Arc::new(MockSyncWriter::new());
        let applier = Arc::new(CapturingApplier::new());
        let mut sm = AccordStateMachine::with_applier(1, writer, applier);

        let absent = txn(9, 900);
        let stuck = txn(1, 1000);
        let waiter = txn(2, 2000);
        let key = b"dep-detail-key";

        // `stuck` is registered here but never applied.
        sm.handle_preaccept(stuck, ts(1000), key, BallotNumber(0), 0);
        sm.handle_accept(stuck, ts(1000), ts(1001), vec![], BallotNumber(1));
        sm.handle_commit(stuck, ts(1000), ts(1001), vec![]);
        // `absent` is never registered on this replica at all; the waiter's
        // dependency set is the union agreed across replicas, so it can name it.
        sm.handle_preaccept(waiter, ts(2000), key, BallotNumber(0), 0);
        sm.handle_accept(
            waiter,
            ts(2000),
            ts(2001),
            vec![stuck, absent],
            BallotNumber(1),
        );
        sm.handle_commit(waiter, ts(2000), ts(2001), vec![stuck, absent]);

        let detail = sm.dep_detail(&waiter);
        assert_eq!(detail.len(), 2, "both deps must be reported: {detail:?}");
        let phases: Vec<&str> = detail.iter().map(|(_, _, phase)| *phase).collect();
        assert!(
            phases.contains(&"Committed"),
            "a registered-but-unapplied dep must show its phase: {detail:?}"
        );
        assert!(
            phases.contains(&"absent"),
            "a never-registered dep must read 'absent': {detail:?}"
        );
    }

    /// A dependency this replica holds no live state for must not park its waiter.
    ///
    /// `prune_applied` forgets an applied transaction's `TxnState` and leaves only a
    /// `finalized` tombstone; the dep-wait graph separately evicts the same
    /// transaction from its `applied` set on a retention timer. Once both have
    /// forgotten it, `graph.is_applied(dep)` is false forever and nothing can ever
    /// resolve it — so the waiter parks until its bound expires and is then
    /// abandoned. Measured live: ~30% of explicit transactions hit the bound and 4
    /// of 4 retries never committed.
    ///
    /// The read path already refuses to wait on such a dependency
    /// (`unapplied_conflicts_before`: "Applied / pruned: already applied — never
    /// waited on"). The apply path must not be stricter than the read path.
    #[test]
    fn a_dependency_forgotten_by_both_state_and_graph_does_not_park_the_waiter() {
        let writer = Arc::new(MockSyncWriter::new());
        let applier = Arc::new(CapturingApplier::new());
        let mut sm = AccordStateMachine::with_applier(1, writer, applier.clone());

        let forgotten = txn(9, 900);
        let waiter = txn(2, 2000);
        let key = b"forgotten-dep-key";

        sm.handle_preaccept(forgotten, ts(900), key, BallotNumber(0), 0);
        sm.handle_accept(forgotten, ts(900), ts(901), vec![], BallotNumber(1));
        sm.handle_commit(forgotten, ts(900), ts(901), vec![]);
        sm.handle_apply_writeset(forgotten, Vec::new());
        assert_eq!(
            sm.get_state(&forgotten).unwrap().phase,
            TxnPhase::Applied,
            "precondition: it applied here"
        );

        sm.prune_applied();
        assert!(
            sm.get_state(&forgotten).is_none(),
            "prune_applied must forget the state"
        );
        sm.prune_graph_for_test(std::time::Duration::ZERO);
        assert_eq!(
            sm.applied_count_for_test(),
            0,
            "the graph must have forgotten it too, or this test proves nothing"
        );

        sm.handle_preaccept(waiter, ts(2000), key, BallotNumber(0), 0);
        sm.handle_accept(waiter, ts(2000), ts(2001), vec![forgotten], BallotNumber(1));
        sm.handle_commit(waiter, ts(2000), ts(2001), vec![forgotten]);

        sm.handle_apply_writeset(waiter, vec![b"write-waiter".to_vec()]);

        let ids: Vec<_> = applier.captured().iter().map(|(id, _, _)| *id).collect();
        assert!(
            ids.contains(&waiter),
            "a dependency forgotten by both the state machine and the graph can never be \
             applied here, so it must not park the waiter; got {ids:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Test helpers
    // -----------------------------------------------------------------------

    /// A `StorageApplier` that captures the full mutation payload (not just
    /// `(txn_id, t)` like `NoopStorageApplier`) so a test can assert the exact
    /// mutation bytes that reached the storage seam.
    struct CapturingApplier {
        captured: Mutex<Vec<(TxnId, Vec<u8>, Timestamp)>>,
    }

    impl CapturingApplier {
        fn new() -> Self {
            Self {
                captured: Mutex::new(Vec::new()),
            }
        }

        /// All `(txn_id, mutation_data, t)` triples captured, in apply order.
        fn captured(&self) -> Vec<(TxnId, Vec<u8>, Timestamp)> {
            self.captured.lock().clone()
        }
    }

    impl StorageApplier for CapturingApplier {
        fn apply(&self, txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError> {
            self.captured
                .lock()
                .push((txn_id, mutation.data, mutation.t));
            Ok(())
        }
    }

    fn ts(micros: u64) -> Timestamp {
        Timestamp::synthetic(micros)
    }

    fn txn(src: u64, micros: u64) -> TxnId {
        TxnId::new(src, ts(micros))
    }

    #[test]
    fn overdue_report_uses_one_clock_sample_for_the_whole_map() {
        let (mut sm, _) = make_sm(1);
        let since = std::time::Instant::now() - std::time::Duration::from_millis(1);
        for i in 1..=32 {
            sm.early_applies.insert(
                txn(2, i),
                EarlyApply {
                    since,
                    writes: vec![],
                },
            );
        }
        let report = || sm.overdue_early_applies(std::time::Duration::ZERO).unwrap();
        // Same clock tick: break ties by transaction ID, independent of hash order.
        assert_eq!(report().oldest, txn(2, 1));
        // With arrivals a nanosecond apart, the first visited entry must
        // still win even if traversing the map takes longer than that.
        let mut expected = None;
        for (i, (id, early)) in sm.early_applies.iter_mut().enumerate() {
            expected.get_or_insert(*id);
            early.since += std::time::Duration::from_nanos(i as u64);
        }
        let report = sm.overdue_early_applies(std::time::Duration::ZERO).unwrap();
        assert_eq!((report.total, Some(report.oldest)), (32, expected));
    }

    fn make_sm(node_id: u64) -> (AccordStateMachine, Arc<MockSyncWriter>) {
        let writer = Arc::new(MockSyncWriter::new());
        let sm = AccordStateMachine::new(node_id, writer.clone());
        (sm, writer)
    }

    /// An applier that models `EngineStorageApplier`'s idempotency record and
    /// records the WATERMARK it is pruned at, so a test can assert the state
    /// machine drives that prune in lockstep with its own decided-txn prune
    /// instead of leaving the set unbounded.
    #[derive(Default)]
    struct WatermarkApplier {
        applied: Mutex<HashSet<TxnId>>,
        pruned_at: Mutex<Vec<Timestamp>>,
    }

    impl WatermarkApplier {
        fn applied_count(&self) -> usize {
            self.applied.lock().len()
        }

        fn contains(&self, id: &TxnId) -> bool {
            self.applied.lock().contains(id)
        }

        fn pruned_at(&self) -> Vec<Timestamp> {
            self.pruned_at.lock().clone()
        }
    }

    impl StorageApplier for WatermarkApplier {
        fn apply(&self, txn_id: TxnId, _mutation: ApplyMutation) -> Result<(), ApplyError> {
            self.applied.lock().insert(txn_id);
            Ok(())
        }

        fn prune_applied_below(&self, watermark: Timestamp) -> usize {
            self.pruned_at.lock().push(watermark);
            let mut applied = self.applied.lock();
            let before = applied.len();
            applied.retain(|id| id.0 > watermark);
            before - applied.len()
        }

        fn applied_footprint_bytes(&self) -> usize {
            self.applied.lock().len() * std::mem::size_of::<TxnId>()
        }
    }

    /// `prune_applied` drops the apply engine's idempotency records on the SAME
    /// watermark it advances for the decided-txn tombstones. That lockstep is what
    /// bounds the set to the replay window: before it, the set grew with the
    /// lifetime transaction count while the volatile `TxnState`s did not.
    #[test]
    fn prune_applied_drops_the_idempotency_record_on_the_same_watermark() {
        const SEC: u64 = 1_000_000_000;
        let applier = Arc::new(WatermarkApplier::default());
        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = AccordStateMachine::with_applier(1, writer, applier.clone());

        let old = txn(2, 100 * SEC);
        let young = txn(3, 250 * SEC);
        for (id, key, value) in [
            (old, &b"k-old"[..], &b"old"[..]),
            (young, &b"k-young"[..], &b"young"[..]),
        ] {
            sm.handle_preaccept(id, id.0, key, BallotNumber(0), 0);
            sm.handle_accept(id, id.0, id.0, vec![], BallotNumber(1));
            sm.handle_commit(id, id.0, id.0, vec![]);
            sm.handle_apply_writeset(id, vec![value.to_vec()]);
        }
        assert_eq!(
            applier.applied_count(),
            2,
            "both transactions applied through the real apply entry point"
        );
        assert_eq!(
            sm.applied_count_for_test(),
            2,
            "precondition: the dep-wait graph holds both as applied too"
        );

        // The maintenance prune's horizon: now - FINALIZED_RETENTION, now = 200 s.
        sm.advance_finalized_horizon(ts(200 * SEC));
        assert_eq!(
            sm.finalized_floor().map(|floor| floor.time),
            Some(140 * SEC),
            "the floor is now - FINALIZED_RETENTION"
        );

        sm.prune_applied();

        assert_eq!(
            applier
                .pruned_at()
                .iter()
                .map(|watermark| watermark.time)
                .collect::<Vec<_>>(),
            vec![140 * SEC],
            "the applier is pruned on the SAME floor the tombstones use"
        );
        assert!(
            !applier.contains(&old),
            "a record at or below the floor is dropped"
        );
        assert!(
            applier.contains(&young),
            "a record inside the replay window survives — the guard is not weakened"
        );
        assert_eq!(
            sm.applied_idempotency_footprint(),
            std::mem::size_of::<TxnId>()
        );
        assert_eq!(
            sm.applied_count_for_test(),
            0,
            "the dep-wait graph's own applied records are forgotten on the SAME state \
             watermark — THIS tick pruned both transactions' states, so it forgets both \
             (the forget is keyed on the state prune, not on the floor)"
        );
    }

    // =======================================================================
    // Layer 2.1 — Phase transitions (8 tests)
    // =======================================================================

    /// PreAccept on new txn sets phase to PreAccepted.
    #[test]
    fn sm_preaccept_sets_pre_accepted() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let resp = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        assert!(matches!(resp, SmResponse::PreAcceptOK { .. }));

        let state = sm.get_state(&txn_id).expect("state must exist");
        assert_eq!(state.phase, TxnPhase::PreAccepted);
    }

    /// Protocol-level regression for the Accord list-append real-time inversion
    /// (t_813caf39): a committed txn A whose execution `t` was bumped high (past
    /// an earlier conflict that has since applied + been GC'd) must still order a
    /// LATER PreAccept B after it — B's execution `t` must exceed A's. Before the
    /// fix the conflict index tracked only A's proposed `t0`, so B (with a `t0`
    /// above A's `t0` but below A's execution `t`) was NOT bumped and landed
    /// before A — reordering the list element ahead of A.
    #[test]
    fn preaccept_bumps_past_committed_conflicts_execution_ts_not_t0() {
        let (mut sm, _w) = make_sm(1);
        let key = b"k";

        // C: an early high-t0 conflict on the key.
        let c = txn(9, 1000);
        sm.handle_preaccept(c, ts(1000), key, BallotNumber(0), 0);

        // A: a lagging coordinator proposes t0 = 500, but A bumps its execution t
        // past C. Commit A at that execution t.
        let a = txn(2, 500);
        let a_t = match sm.handle_preaccept(a, ts(500), key, BallotNumber(0), 0) {
            SmResponse::PreAcceptOK { t, .. } => t,
            other => panic!("expected PreAcceptOK, got {other:?}"),
        };
        assert!(
            a_t > ts(500),
            "A must bump its execution t past the C conflict"
        );
        sm.handle_commit(a, ts(500), a_t, vec![]);

        // C applies and is GC'd, leaving only A on the key — registered with the
        // stale proposed t0=500 but a HIGH execution t.
        sm.conflict_index.mark_applied(&c);
        sm.conflict_index.gc_applied();

        // B: a later append, proposed t0 = 600 (above A's t0 but below A's exec t).
        let b = txn(3, 600);
        let b_t = match sm.handle_preaccept(b, ts(600), key, BallotNumber(0), 0) {
            SmResponse::PreAcceptOK { t, .. } => t,
            other => panic!("expected PreAcceptOK, got {other:?}"),
        };

        assert!(
            b_t > a_t,
            "a later append B must be ordered AFTER committed A (b_t={b_t:?} > a_t={a_t:?}); \
             a b_t below a_t reorders the list element ahead of A (t_813caf39)"
        );
    }

    /// A node's shared HLC must advance past every execution timestamp it
    /// commits, so a LATER append's `t0` is `>` earlier-committed appends' `t` —
    /// even after the earlier conflict is GC'd from the index. Without this a
    /// later append mints a low `t0` and lands mid-list: the write-side
    /// strict-serializability failure the fly cert exposed (t_813caf39).
    #[test]
    fn commit_witnesses_execution_ts_into_shared_clock() {
        use ferrosa_common::accord::HybridLogicalClock;
        let clock = Arc::new(HybridLogicalClock::new(1, 0));
        let (sm, _w) = make_sm(1);
        let mut sm = sm.with_clock(clock.clone());

        // An execution t 100 ms ahead of the node's wall clock (well within the
        // 500 ms drift guard) — as a conflict bump against a faster peer would
        // produce. The margin is wide enough that plain wall-clock advancement
        // during handle_commit cannot cross it, so the assertion is only met if
        // the clock actually *witnesses* the committed timestamp.
        let now0 = clock.now();
        let high = Timestamp {
            epoch: 0,
            time: now0.time + 100_000_000,
            seq: 0,
            node: 2,
        };
        let id = TxnId::new(2, high);
        sm.handle_commit(id, high, high, vec![]);

        let next = clock.now();
        assert!(
            next > high,
            "committing execution t={high:?} must advance the node's shared clock so the next \
             minted t0 ({next:?}) is > it — else a later append lands mid-list (t_813caf39)"
        );
    }

    /// Accept after PreAccept moves to Accepted.
    #[test]
    fn sm_accept_clears_preaccept() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);

        let resp = sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        assert!(matches!(resp, SmResponse::AcceptOK { .. }));

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.phase, TxnPhase::Accepted);
    }

    /// Commit after Accept moves to Committed.
    #[test]
    fn sm_commit_clears_accepted() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.phase, TxnPhase::Committed);
    }

    /// Apply after Committed moves to Applied.
    #[test]
    fn sm_apply_clears_committed() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        sm.handle_apply(txn_id, vec![42]);

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.phase, TxnPhase::Applied);
    }

    /// Number of `write_and_sync` calls (one per protocol-log marker fsync).
    fn marker_fsyncs(writer: &MockSyncWriter) -> usize {
        writer
            .calls()
            .iter()
            .filter(|c| matches!(c, SyncWriteCall::Write))
            .count()
    }

    // -----------------------------------------------------------------------
    // Step 3 — multi-key apply bookkeeping. A multi-key txn yields N applied
    // entries with the SAME TxnId; the state machine must advance it to Applied
    // and fsync its marker EXACTLY ONCE (not N times — N markers corrupt the
    // protocol log), and EVERY write must reach the storage applier.
    // -----------------------------------------------------------------------

    #[test]
    fn multi_key_apply_fsyncs_applied_marker_once_per_txn() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        let before = marker_fsyncs(&writer);

        // Two-key write-set for one txn.
        let resp = sm.handle_apply_writeset(txn_id, vec![b"w1".to_vec(), b"w2".to_vec()]);
        assert!(matches!(resp, SmResponse::None));

        assert_eq!(
            marker_fsyncs(&writer) - before,
            1,
            "the Applied marker must be fsynced ONCE per txn, not once per key"
        );
        assert_eq!(sm.get_state(&txn_id).unwrap().phase, TxnPhase::Applied);
    }

    #[test]
    fn multi_key_apply_routes_every_write_to_the_applier() {
        let capturing = Arc::new(CapturingApplier::new());
        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = AccordStateMachine::with_applier(1, writer, capturing.clone());

        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);

        sm.handle_apply_writeset(txn_id, vec![b"w1".to_vec(), b"w2".to_vec()]);

        let captured = capturing.captured();
        assert_eq!(
            captured.len(),
            2,
            "BOTH keys' writes must reach the storage applier — none dropped"
        );
        let datas: Vec<Vec<u8>> = captured.iter().map(|(_, d, _)| d.clone()).collect();
        assert!(datas.contains(&b"w1".to_vec()) && datas.contains(&b"w2".to_vec()));
        assert!(
            captured
                .iter()
                .all(|(id, _, t)| *id == txn_id && *t == ts(1001)),
            "every write carries the txn id and the agreed execution timestamp"
        );
    }

    #[test]
    fn absent_no_write_dependency_releases_parked_apply() {
        let capturing = Arc::new(CapturingApplier::new());
        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = AccordStateMachine::with_applier(1, writer, capturing.clone());

        // The dependency the waiter parks on must be REGISTERED here. A
        // transaction this replica holds no state for can never be applied here,
        // so it is not something the waiter can or should wait on — see
        // `a_dependency_forgotten_by_both_state_and_graph_does_not_park_the_waiter`.
        // Registering it is what makes this a genuine park.
        let registered_dependency = txn(2, 1000);
        let waiting_txn = txn(1, 1001);
        let t0 = ts(1001);
        let mutation = b"dependent-write".to_vec();
        sm.handle_preaccept(registered_dependency, ts(1000), b"key", BallotNumber(0), 0);
        sm.handle_preaccept(waiting_txn, t0, b"key", BallotNumber(0), 0);
        sm.handle_commit(waiting_txn, t0, ts(1002), vec![registered_dependency]);

        sm.handle_apply_writeset(waiting_txn, vec![mutation.clone()]);
        assert_eq!(
            sm.get_state(&waiting_txn).unwrap().phase,
            TxnPhase::Committed,
            "the dependent write must stay parked before its dependency resolves"
        );
        assert!(capturing.captured().is_empty());

        // The no-state arm's own contract is separate from the park: a real write
        // for a transaction this replica never registered must NOT be acknowledged
        // (an ApplyOK would claim durability it does not have), and an explicit
        // no-write finalize for it is terminal.
        let unregistered = txn(9, 999);
        assert!(
            matches!(
                sm.handle_apply_writeset(unregistered, vec![b"unexpected-write".to_vec()]),
                SmResponse::None
            ),
            "a write for a transaction this replica never registered must not be acknowledged"
        );
        assert!(matches!(
            sm.handle_apply_writeset(unregistered, Vec::new()),
            SmResponse::NoWriteFinalized
        ));

        // The registered dependency resolves — an empty Apply carries no write for
        // it — and releases its waiter. Its wire variant differs from the no-state
        // arm's (pinned above); what this test is about is that the park is released.
        sm.handle_apply_writeset(registered_dependency, Vec::new());

        assert_eq!(
            sm.get_state(&waiting_txn).unwrap().phase,
            TxnPhase::Applied,
            "a dependency finalized as no-write must release dependent writes"
        );
        assert_eq!(capturing.captured(), [(waiting_txn, mutation, ts(1002))]);
    }

    /// A no-write finalize can reach a replica BEFORE that replica's PreAccept
    /// for the same transaction (a paused replica resumes and processes both;
    /// the finalize retries for ~25 s while the PreAccept was sent first but
    /// handled later). The finalized transaction must not then register as a
    /// fresh pending conflict: nothing will ever finalize it again, so every
    /// later read or snapshot barrier on its keys dep-waits and abstains.
    #[test]
    fn preaccept_after_no_write_finalize_does_not_resurrect_the_conflict() {
        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = AccordStateMachine::new(1, writer);
        let doomed = txn(2, 1000);

        assert!(matches!(
            sm.handle_apply_writeset(doomed, Vec::new()),
            SmResponse::NoWriteFinalized
        ));
        sm.handle_preaccept(doomed, ts(1000), b"key", BallotNumber(0), 0);

        assert!(
            sm.unapplied_conflicts_before(b"key", &ts(u64::MAX / 2))
                .is_empty(),
            "a transaction already finalized as a no-write must not become a \
             pending conflict when its late PreAccept arrives"
        );
    }

    /// The refusal is recognizable (not a generic abstain) and leaves no
    /// state behind, for the single- and the multi-key PreAccept alike.
    #[test]
    fn a_late_preaccept_after_finalize_is_refused_as_already_decided() {
        let (mut sm, _w) = make_sm(1);
        let doomed = txn(2, 1000);
        sm.handle_apply_writeset(doomed, Vec::new());

        let single = sm.handle_preaccept(doomed, ts(1000), b"a", BallotNumber(0), 0);
        let multi = sm.handle_preaccept_multi(doomed, ts(1000), &[b"a", b"b"], BallotNumber(0), 0);
        for resp in [single, multi] {
            assert!(
                matches!(
                    resp,
                    SmResponse::AlreadyDecided { txn_id, by: DecidedBy::Tombstone } if txn_id == doomed
                ),
                "late PreAccept must be refused as already decided, got {resp:?}"
            );
        }
        assert!(sm.get_state(&doomed).is_none());
        assert!(sm
            .conflict_index()
            .deps_before_t0(b"a", &ts(u64::MAX / 2))
            .is_empty());
        assert!(sm
            .conflict_index()
            .deps_before_t0(b"b", &ts(u64::MAX / 2))
            .is_empty());
    }

    /// The tombstone is per transaction: a new transaction on the same keys
    /// still PreAccepts, is a pending conflict while in flight, and clears on
    /// apply. The doomed one is never among its dependencies.
    #[test]
    fn a_new_txn_on_the_same_keys_still_works_after_a_late_preaccept_is_refused() {
        let (mut sm, _w) = make_sm(1);
        let doomed = txn(2, 1000);
        sm.handle_apply_writeset(doomed, Vec::new());
        sm.handle_preaccept(doomed, ts(1000), b"key", BallotNumber(0), 0);

        let fresh = txn(3, 2000);
        let (t, deps) = match sm.handle_preaccept(fresh, ts(2000), b"key", BallotNumber(0), 0) {
            SmResponse::PreAcceptOK { t, deps, .. } => (t, deps),
            other => panic!("a fresh txn must PreAccept, got {other:?}"),
        };
        assert!(
            deps.is_empty(),
            "the refused txn must not be a dependency: {deps:?}"
        );
        assert_eq!(
            sm.unapplied_conflicts_before(b"key", &ts(u64::MAX / 2)),
            vec![fresh],
            "the fresh txn is a real pending conflict while in flight"
        );

        sm.handle_commit(fresh, ts(2000), t, deps);
        sm.handle_apply(fresh, b"row".to_vec());
        assert!(sm
            .unapplied_conflicts_before(b"key", &ts(u64::MAX / 2))
            .is_empty());
    }

    /// A restart between the finalize and the late PreAccept: the restarted
    /// replica remembers nothing (no Accord log replay), so the restart floor
    /// set when the clock is wired must refuse every transaction minted
    /// before it. A transaction minted after the restart still works.
    #[test]
    fn a_restart_between_finalize_and_the_late_preaccept_still_refuses_it() {
        use ferrosa_common::accord::HybridLogicalClock;
        let before = Arc::new(HybridLogicalClock::new(2, 0));
        let doomed = TxnId::new(2, before.now());
        {
            let (sm, _w) = make_sm(1);
            let mut sm = sm.with_clock(Arc::new(HybridLogicalClock::new(1, 0)));
            assert!(matches!(
                sm.handle_apply_writeset(doomed, Vec::new()),
                SmResponse::NoWriteFinalized
            ));
        } // the replica process dies here

        let restarted_clock = Arc::new(HybridLogicalClock::new(1, 0));
        let (sm, _w) = make_sm(1);
        let mut sm = sm.with_clock(restarted_clock.clone());
        let resp = sm.handle_preaccept(doomed, doomed.0, b"key", BallotNumber(0), 0);
        assert!(
            matches!(
                resp,
                SmResponse::AlreadyDecided {
                    by: DecidedBy::Floor,
                    ..
                }
            ),
            "a PreAccept minted before the restart must be refused, got {resp:?}"
        );
        assert!(sm
            .unapplied_conflicts_before(
                b"key",
                &Timestamp {
                    time: u64::MAX,
                    ..Timestamp::default()
                }
            )
            .is_empty());

        let fresh_t0 = restarted_clock.now();
        let fresh = TxnId::new(3, fresh_t0);
        assert!(matches!(
            sm.handle_preaccept(fresh, fresh_t0, b"key", BallotNumber(0), 0),
            SmResponse::PreAcceptOK { .. }
        ));
    }

    /// `prune_applied` forgets an applied txn's state; the decision must
    /// survive it, or a PreAccept delayed past the prune registers it again.
    #[test]
    fn a_preaccept_delayed_past_prune_applied_does_not_resurrect_the_txn() {
        let (mut sm, _w) = make_sm(1);
        let id = txn(2, 1000);
        let t = match sm.handle_preaccept(id, ts(1000), b"key", BallotNumber(0), 0) {
            SmResponse::PreAcceptOK { t, .. } => t,
            other => panic!("expected PreAcceptOK, got {other:?}"),
        };
        sm.handle_commit(id, ts(1000), t, vec![]);
        sm.handle_apply(id, b"row".to_vec());
        assert_eq!(sm.prune_applied(), 2);
        assert!(sm.get_state(&id).is_none());

        let resp = sm.handle_preaccept(id, ts(1000), b"key", BallotNumber(0), 0);
        assert!(
            matches!(resp, SmResponse::AlreadyDecided { .. }),
            "a duplicate PreAccept after prune must be refused, got {resp:?}"
        );
        assert!(sm
            .unapplied_conflicts_before(b"key", &ts(u64::MAX / 2))
            .is_empty());
    }

    /// Advancing the retention horizon (what `prune_applied` does with the
    /// wired clock) drops a tombstone only once the floor covers it: at every
    /// point the late PreAccept is still refused.
    #[test]
    fn pruning_the_finalized_record_never_drops_a_needed_tombstone() {
        const SEC: u64 = 1_000_000_000;
        let (mut sm, _w) = make_sm(1);
        let doomed = txn(2, 100 * SEC);
        sm.handle_apply_writeset(doomed, Vec::new());
        assert_eq!(sm.finalized_tombstones(), 1);

        // Inside the retention window: the tombstone is kept.
        assert_eq!(sm.advance_finalized_horizon(ts(130 * SEC)), 0);
        assert_eq!(sm.finalized_tombstones(), 1);
        assert!(matches!(
            sm.handle_preaccept(doomed, doomed.0, b"key", BallotNumber(0), 0),
            SmResponse::AlreadyDecided {
                by: DecidedBy::Tombstone,
                ..
            }
        ));

        // Past it: the tombstone goes, and the floor refuses in its place.
        assert_eq!(sm.advance_finalized_horizon(ts(200 * SEC)), 1);
        assert_eq!(sm.finalized_tombstones(), 0);
        assert!(matches!(
            sm.handle_preaccept(doomed, doomed.0, b"key", BallotNumber(0), 0),
            SmResponse::AlreadyDecided {
                by: DecidedBy::Floor,
                ..
            }
        ));
        assert!(sm
            .unapplied_conflicts_before(b"key", &ts(u64::MAX / 2))
            .is_empty());

        // A txn inside the new window is unaffected.
        let fresh = txn(3, 190 * SEC);
        assert!(matches!(
            sm.handle_preaccept(fresh, fresh.0, b"key", BallotNumber(0), 0),
            SmResponse::PreAcceptOK { .. }
        ));
    }

    // -----------------------------------------------------------------------
    // CL-28 — a dependency that executes AFTER a transaction is not waited on.
    //
    // A transaction's dependency set is computed from `t0`, but it executes at
    // its final `t`. A dependency whose `t0` is earlier yet whose final `t` was
    // bumped past ours is ordered AFTER us; it waits for us, so we must not wait
    // for it. Waiting on every dependency regardless made two crossing
    // transactions wait on each other until the 5 s dependency wait failed both.
    // -----------------------------------------------------------------------

    /// `(waiting, later)`: `waiting` has the later `t0` and the earlier final
    /// `t`, and lists `later` — whose `t0` is earlier but whose final `t` is
    /// later — as a dependency.
    fn crossed_pair() -> (TxnId, TxnId) {
        (txn(1, 1001), txn(2, 1000))
    }

    #[test]
    fn apply_does_not_wait_for_a_dependency_that_executes_after_it() {
        let capturing = Arc::new(CapturingApplier::new());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), capturing.clone());
        let (waiting, later) = crossed_pair();
        sm.handle_preaccept(later, ts(1000), b"key", BallotNumber(0), 0);
        sm.handle_commit(later, ts(1000), ts(2000), vec![]);
        sm.handle_preaccept(waiting, ts(1001), b"key", BallotNumber(0), 0);
        sm.handle_commit(waiting, ts(1001), ts(1002), vec![later]);

        sm.handle_apply_writeset(waiting, vec![b"write".to_vec()]);

        assert_eq!(
            sm.get_state(&waiting).unwrap().phase,
            TxnPhase::Applied,
            "a dependency that executes after this transaction must not block its apply"
        );
        assert_eq!(
            capturing.captured(),
            [(waiting, b"write".to_vec(), ts(1002))]
        );
    }

    #[test]
    fn a_parked_apply_is_released_when_its_dependency_commits_after_it() {
        let capturing = Arc::new(CapturingApplier::new());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), capturing.clone());
        let (waiting, later) = crossed_pair();
        sm.handle_preaccept(later, ts(1000), b"key", BallotNumber(0), 0);
        sm.handle_preaccept(waiting, ts(1001), b"key", BallotNumber(0), 0);
        sm.handle_commit(waiting, ts(1001), ts(1002), vec![later]);
        sm.handle_apply_writeset(waiting, vec![b"write".to_vec()]);
        assert_eq!(
            sm.get_state(&waiting).unwrap().phase,
            TxnPhase::Committed,
            "while the dependency's execution time is unknown it may still run first"
        );

        sm.handle_commit(later, ts(1000), ts(2000), vec![]);

        assert_eq!(
            sm.get_state(&waiting).unwrap().phase,
            TxnPhase::Applied,
            "the dependency committed after this transaction, so the wait is waived"
        );
        assert_eq!(
            capturing.captured(),
            [(waiting, b"write".to_vec(), ts(1002))]
        );
    }

    /// The LOCK-FREE inbound apply (`begin_apply_owned` → durable step →
    /// `finish_apply`) filters the dependency set under the state lock, then
    /// parks WITHOUT it. A dependency that commits with a later `t` inside that
    /// window found no parked waiter to release, and the waiter then parked on
    /// it anyway, waiting for a transaction ordered AFTER it to apply first.
    /// When that later transaction is a PostgreSQL snapshot barrier, its own
    /// read waits for this apply, so the two waited on each other until the
    /// barrier abstained with "snapshot barrier dependencies were not applied
    /// locally" (nightly fuzz 39222070801, `quorum_availability`).
    #[test]
    fn a_dependency_committing_later_during_a_lock_free_apply_does_not_park_it() {
        let capturing = Arc::new(CapturingApplier::new());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), capturing.clone());
        let (waiting, later) = crossed_pair();
        sm.handle_preaccept(later, ts(1000), b"key", BallotNumber(0), 0);
        sm.handle_preaccept(waiting, ts(1001), b"key", BallotNumber(0), 0);
        sm.handle_commit(waiting, ts(1001), ts(1002), vec![later]);

        // Phase 1 under the state lock: `later`'s final t is not known yet, so
        // it stays in the dependency set the durable step will park on.
        let work = match sm.begin_apply_owned(waiting, vec![b"write".to_vec()]) {
            ApplyStep::Durable(work) => work,
            ApplyStep::Done(response) => panic!("setup: expected durable work, got {response:?}"),
        };
        // The state lock is free while the durable step runs: `later` commits
        // AFTER `waiting` in that window.
        sm.handle_commit(later, ts(1000), ts(2000), vec![]);
        let outcome = execute_apply_durability(*work);
        sm.finish_apply(waiting, outcome);

        assert_eq!(
            sm.get_state(&waiting).unwrap().phase,
            TxnPhase::Applied,
            "a dependency that committed after this transaction while its apply was \
             outside the state lock must not hold it parked"
        );
        assert_eq!(
            capturing.captured(),
            [(waiting, b"write".to_vec(), ts(1002))]
        );
    }

    /// The same lock-free window, with the maintenance prune in it. Phase 1 keeps
    /// a dependency that is live and already `Applied`; the prune then drops its
    /// `TxnState` AND the dep-wait graph's applied record (`forget_graph_applied`)
    /// before the durable step registers its waits. The graph no longer knows the
    /// dependency applied, so the waiter parked on a transaction that will never
    /// be marked applied again: it stayed `Committed` forever, every later
    /// conflicting transaction parked behind it, and each Apply refused after the
    /// 10 s bound. Seen live 2026-12-14 on node2 of the Mac memory cluster: one
    /// root txn whose 14 dependencies were all "absent" (pruned), then 1,000+
    /// refusals chained behind it until restart (t_e87f6ac0).
    #[test]
    fn a_dependency_pruned_during_a_lock_free_apply_does_not_park_it() {
        let capturing = Arc::new(CapturingApplier::new());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), capturing.clone());
        let (waiting, dep) = (txn(1, 1001), txn(2, 1000));
        sm.handle_preaccept(dep, ts(1000), b"key", BallotNumber(0), 0);
        sm.handle_commit(dep, ts(1000), ts(1000), vec![]);
        sm.handle_apply_writeset(dep, vec![b"dep".to_vec()]);
        assert_eq!(
            sm.get_state(&dep).unwrap().phase,
            TxnPhase::Applied,
            "setup"
        );
        sm.handle_preaccept(waiting, ts(1001), b"key", BallotNumber(0), 0);
        sm.handle_commit(waiting, ts(1001), ts(1002), vec![dep]);

        // Phase 1 under the state lock: `dep` is live, so it stays in the set.
        let work = match sm.begin_apply_owned(waiting, vec![b"write".to_vec()]) {
            ApplyStep::Durable(work) => work,
            ApplyStep::Done(response) => panic!("setup: expected durable work, got {response:?}"),
        };
        // The state lock is free while the durable step waits for the blocking
        // pool: the maintenance prune runs in that window.
        assert!(sm.prune_applied() > 0, "setup: the prune must drop `dep`");
        assert_eq!(
            sm.dep_detail(&waiting),
            [(1000, dep.0.node, "applied-pruned")],
            "the Apply-timeout diagnostic must not report a pruned dependency as \
             one this replica never saw"
        );
        let outcome = execute_apply_durability(*work);
        sm.finish_apply(waiting, outcome);

        assert_eq!(
            sm.get_state(&waiting).unwrap().phase,
            TxnPhase::Applied,
            "a dependency that applied and was pruned while this apply was outside \
             the state lock must not hold it parked"
        );
        assert_eq!(
            capturing.captured(),
            [
                (dep, b"dep".to_vec(), ts(1000)),
                (waiting, b"write".to_vec(), ts(1002))
            ]
        );
    }

    /// Commit `id` at its own `t0` behind `deps`, on the one contended key.
    fn commit_on_key(sm: &mut AccordStateMachine, id: TxnId, deps: Vec<TxnId>) {
        sm.handle_preaccept(id, id.0, b"key", BallotNumber(0), 0);
        sm.handle_commit(id, id.0, id.0, deps);
    }

    /// t_243e5110: a replica stopped applying for good on one key after another,
    /// each time behind a transaction that was `Committed`, had no unapplied
    /// dependency left, and held no write-set. Maintenance dropped every write-set
    /// parked longer than the bound, although the transaction was committed and
    /// its dependency was merely slow. Nothing sends that Apply again once the
    /// coordinator has its quorum, so the replica lost the row, and every later
    /// transaction on the key parked behind the one that could never apply.
    #[test]
    fn a_committed_write_parked_past_the_bound_still_applies_when_its_dependency_does() {
        let capturing = Arc::new(CapturingApplier::new());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), capturing.clone());
        let (slow, parked, later) = (txn(2, 1000), txn(2, 2000), txn(2, 3000));
        commit_on_key(&mut sm, slow, vec![]);
        commit_on_key(&mut sm, parked, vec![slow]);
        sm.handle_apply_writeset(parked, vec![b"parked".to_vec()]);
        assert_eq!(
            sm.get_state(&parked).unwrap().phase,
            TxnPhase::Committed,
            "setup: it parks behind the slow dependency"
        );

        // The maintenance pass finds the park older than the bound.
        let (stalled, root_phase) = sm
            .stalled_applies(std::time::Duration::ZERO)
            .expect("the park is past the bound");
        assert_eq!((stalled.oldest, stalled.root), (parked, slow));
        assert_eq!(root_phase, TxnPhaseName::Committed);
        sm.handle_apply_writeset(slow, vec![b"slow".to_vec()]);
        commit_on_key(&mut sm, later, vec![slow, parked]);
        sm.handle_apply_writeset(later, vec![b"later".to_vec()]);

        assert_eq!(
            capturing.captured(),
            [
                (slow, b"slow".to_vec(), slow.0),
                (parked, b"parked".to_vec(), parked.0),
                (later, b"later".to_vec(), later.0),
            ],
            "a committed write must outlast the bound, and the key must stay usable"
        );
        assert_eq!(sm.get_state(&later).unwrap().phase, TxnPhase::Applied);
    }

    /// Refuses the next `refusals` write-sets, then captures.
    #[derive(Default)]
    struct RefusingApplier {
        refusals: std::sync::atomic::AtomicUsize,
        captured: Mutex<Vec<(TxnId, Vec<u8>)>>,
    }

    impl RefusingApplier {
        fn refuse_next(&self) {
            self.refusals.store(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl StorageApplier for RefusingApplier {
        fn apply(&self, txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError> {
            use std::sync::atomic::Ordering::SeqCst;
            if self
                .refusals
                .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                .is_ok()
            {
                return Err(ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                    txn_id,
                    reason: "injected storage refusal".into(),
                }));
            }
            self.captured.lock().push((txn_id, mutation.data));
            Ok(())
        }
    }

    /// The retry the maintenance loop runs.
    fn maintenance_retry(sm: &mut AccordStateMachine) {
        let work = sm.begin_apply_retry().expect("a refused write-set is held");
        let outcome = execute_apply_retry(work);
        sm.finish_apply_retry(outcome);
        assert!(sm.begin_apply_retry().is_none(), "nothing is left to retry");
    }

    /// One refused storage write must not cost the replica the committed row: the
    /// coordinator does not send the Apply again once it has its quorum.
    #[test]
    fn a_committed_write_storage_refused_is_applied_by_the_next_maintenance_pass() {
        let applier = Arc::new(RefusingApplier::default());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), applier.clone());
        let (first, second) = (txn(2, 1000), txn(2, 2000));
        commit_on_key(&mut sm, first, vec![]);
        commit_on_key(&mut sm, second, vec![first]);
        applier.refuse_next();
        sm.handle_apply_writeset(first, vec![b"first".to_vec()]);
        sm.handle_apply_writeset(second, vec![b"second".to_vec()]);
        assert!(applier.captured.lock().is_empty(), "setup: refused");

        maintenance_retry(&mut sm);

        assert_eq!(
            *applier.captured.lock(),
            [(first, b"first".to_vec()), (second, b"second".to_vec())]
        );
        assert_eq!(sm.get_state(&second).unwrap().phase, TxnPhase::Applied);
    }

    /// The same refusal on the cascade, where the write-set had already been taken
    /// out of the parked set.
    #[test]
    fn a_committed_write_refused_in_the_cascade_is_applied_by_the_next_maintenance_pass() {
        let applier = Arc::new(RefusingApplier::default());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), applier.clone());
        let (first, second) = (txn(2, 1000), txn(2, 2000));
        commit_on_key(&mut sm, first, vec![]);
        commit_on_key(&mut sm, second, vec![first]);
        sm.handle_apply_writeset(second, vec![b"second".to_vec()]);
        // `first` finalizes without a write, so the refusal lands on `second`.
        applier.refuse_next();
        sm.handle_apply_writeset(first, vec![Vec::new()]);
        assert!(applier.captured.lock().is_empty(), "setup: refused");

        maintenance_retry(&mut sm);

        assert_eq!(*applier.captured.lock(), [(second, b"second".to_vec())]);
        assert_eq!(sm.get_state(&second).unwrap().phase, TxnPhase::Applied);
    }

    /// Only a COMMITTED `t` is final. A dependency that is merely PreAccepted
    /// here carries this replica's PROPOSED `t`, and the final `t` is chosen
    /// from a quorum this replica may not be in, so it can still come out
    /// below ours. Waiving on a proposed `t` would let this transaction apply
    /// ahead of a dependency that executes before it.
    #[test]
    fn apply_waits_for_a_dependency_whose_later_t_is_only_proposed() {
        let capturing = Arc::new(CapturingApplier::new());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), capturing.clone());
        let (waiting, dep) = (txn(1, 1001), txn(2, 1000));
        // A conflicting txn bumps `dep`'s proposed t past `waiting`'s final t.
        let bumper = txn(3, 5000);
        sm.handle_preaccept(bumper, ts(5000), b"key", BallotNumber(0), 0);
        sm.handle_preaccept(dep, ts(1000), b"key", BallotNumber(0), 0);
        assert!(
            sm.get_state(&dep).unwrap().t > ts(1002),
            "setup: dep's proposed t must be later than the waiter's final t"
        );
        sm.handle_preaccept(waiting, ts(1001), b"other", BallotNumber(0), 0);
        sm.handle_commit(waiting, ts(1001), ts(1002), vec![dep]);

        sm.handle_apply_writeset(waiting, vec![b"write".to_vec()]);

        assert_eq!(
            sm.get_state(&waiting).unwrap().phase,
            TxnPhase::Committed,
            "a dependency whose later t is only proposed may still execute first"
        );
        assert!(capturing.captured().is_empty());
    }

    #[test]
    fn apply_still_waits_for_a_dependency_that_executes_before_it() {
        let capturing = Arc::new(CapturingApplier::new());
        let mut sm =
            AccordStateMachine::with_applier(1, Arc::new(MockSyncWriter::new()), capturing.clone());
        let (waiting, earlier) = crossed_pair();
        sm.handle_preaccept(earlier, ts(1000), b"key", BallotNumber(0), 0);
        sm.handle_commit(earlier, ts(1000), ts(1001), vec![]);
        sm.handle_preaccept(waiting, ts(1001), b"key", BallotNumber(0), 0);
        sm.handle_commit(waiting, ts(1001), ts(1002), vec![earlier]);

        sm.handle_apply_writeset(waiting, vec![b"write".to_vec()]);
        assert_eq!(
            sm.get_state(&waiting).unwrap().phase,
            TxnPhase::Committed,
            "a dependency that executes before this transaction must still be waited on"
        );
        assert!(capturing.captured().is_empty());

        sm.handle_apply_writeset(earlier, Vec::new());
        assert_eq!(sm.get_state(&waiting).unwrap().phase, TxnPhase::Applied);
    }

    #[test]
    fn single_key_handle_apply_still_fsyncs_exactly_one_marker() {
        // Regression guard: the single-key path must stay byte-identical — one
        // marker, Applied phase, just like before the writeset refactor.
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        let before = marker_fsyncs(&writer);

        sm.handle_apply(txn_id, vec![42]);

        assert_eq!(marker_fsyncs(&writer) - before, 1);
        assert_eq!(sm.get_state(&txn_id).unwrap().phase, TxnPhase::Applied);
    }

    /// Duplicate PreAccept returns same response.
    #[test]
    fn sm_idempotent_preaccept() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let resp1 = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        let resp2 = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);

        // Both should be PreAcceptOK with identical t and deps.
        match (&resp1, &resp2) {
            (
                SmResponse::PreAcceptOK {
                    t: t1, deps: d1, ..
                },
                SmResponse::PreAcceptOK {
                    t: t2, deps: d2, ..
                },
            ) => {
                assert_eq!(t1, t2, "idempotent PreAccept must return same t");
                assert_eq!(d1, d2, "idempotent PreAccept must return same deps");
            }
            _ => panic!("expected two PreAcceptOK responses"),
        }
    }

    #[test]
    fn stale_postgres_snapshot_is_rejected_before_conflict_registration() {
        let (mut sm, _) = make_sm(1);
        let earlier = txn(1, 100);
        let latest = ts(100);
        // The conflicting commit is on a DATA key the stale txn also writes: a
        // same-key collision must still refuse LOUD (RT-2 keeps this case).
        sm.handle_preaccept(earlier, latest, b"d1", BallotNumber(0), 0);
        sm.handle_commit(earlier, latest, latest, vec![]);
        sm.handle_apply(earlier, vec![]);
        let conflicts_before_stale_attempt = sm.conflict_index().len();

        let stale = txn(2, 200);
        let response = sm.handle_preaccept_multi_with_snapshot(
            stale,
            ts(200),
            &[b"d1"],
            BallotNumber(0),
            0,
            Some(ts(99)),
        );

        assert!(matches!(response, SmResponse::SnapshotStale));
        assert!(
            sm.get_state(&stale).is_none(),
            "stale txn must not be registered"
        );
        assert_eq!(
            sm.conflict_index().len(),
            conflicts_before_stale_attempt,
            "stale txn leaves no conflict entry"
        );
    }

    /// RT-2 at the Accord layer: a snapshot older than a commit on a DIFFERENT
    /// key is NOT stale. The global data-commit marker advanced, but it is shared
    /// bookkeeping, not data this transaction touched — refusing here is the
    /// false conflict that collapses concurrent write throughput.
    #[test]
    fn a_snapshot_stale_only_against_a_disjoint_key_is_not_rejected() {
        let (mut sm, _) = make_sm(1);
        let earlier = txn(1, 100);
        let latest = ts(100);
        sm.handle_preaccept(earlier, latest, b"d1", BallotNumber(0), 0);
        sm.handle_commit(earlier, latest, latest, vec![]);
        sm.handle_apply(earlier, vec![]);

        // A later txn writes only d2, with a snapshot older than d1's commit.
        let disjoint = txn(2, 200);
        let response = sm.handle_preaccept_multi_with_snapshot(
            disjoint,
            ts(200),
            &[b"d2"],
            BallotNumber(0),
            0,
            Some(ts(99)),
        );
        assert!(
            matches!(response, SmResponse::PreAcceptOK { .. }),
            "a disjoint key must not be vetoed by another key's commit: {response:?}"
        );
        assert!(
            sm.get_state(&disjoint).is_some(),
            "the disjoint txn must register"
        );
    }

    /// The two shared protocol keys are bookkeeping, not data: a snapshot older
    /// than a data commit does not make a marker/barrier-only txn stale.
    #[test]
    fn a_snapshot_older_than_a_data_commit_does_not_veto_a_protocol_key_txn() {
        use ferrosa_storage::accord::conflict_index::{
            POSTGRES_TRANSACTION_BARRIER_KEY, POSTGRES_TRANSACTION_MARKER_KEY,
        };
        let (mut sm, _) = make_sm(1);
        let earlier = txn(1, 100);
        let latest = ts(100);
        sm.handle_preaccept(earlier, latest, b"d1", BallotNumber(0), 0);
        sm.handle_commit(earlier, latest, latest, vec![]);
        sm.handle_apply(earlier, vec![]);

        let barrier_only = txn(2, 200);
        let response = sm.handle_preaccept_multi_with_snapshot(
            barrier_only,
            ts(200),
            &[POSTGRES_TRANSACTION_BARRIER_KEY],
            BallotNumber(0),
            0,
            Some(ts(99)),
        );
        assert!(
            matches!(response, SmResponse::PreAcceptOK { .. }),
            "a BEGIN barrier must not be vetoed by a data commit: {response:?}"
        );

        let marker_only = txn(3, 300);
        let response = sm.handle_preaccept_multi_with_snapshot(
            marker_only,
            ts(300),
            &[POSTGRES_TRANSACTION_MARKER_KEY],
            BallotNumber(0),
            0,
            Some(ts(99)),
        );
        assert!(
            matches!(response, SmResponse::PreAcceptOK { .. }),
            "the data-commit marker must not veto itself: {response:?}"
        );
    }

    /// Duplicate Commit is no-op.
    #[test]
    fn sm_idempotent_commit() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));

        // First commit.
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        let state1 = sm.get_state(&txn_id).unwrap().clone();
        let calls_after_first = writer.calls().len();

        // Second commit (duplicate).
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        let state2 = sm.get_state(&txn_id).unwrap();

        // State should not have changed.
        assert_eq!(state1.phase, state2.phase);
        assert_eq!(state1.t, state2.t);

        // No additional persist calls for the duplicate.
        assert_eq!(
            writer.calls().len(),
            calls_after_first,
            "duplicate commit should not persist again"
        );
    }

    /// PreAccept rejected if already Accepted.
    #[test]
    fn sm_reject_preaccept_after_accept() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));

        // PreAccept after Accept should be rejected.
        let resp = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        assert!(
            matches!(resp, SmResponse::Nack { .. }),
            "PreAccept after Accept must be NACKed"
        );
    }

    /// Accept with lower ballot rejected.
    #[test]
    fn sm_reject_accept_lower_ballot() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Accept at ballot 5.
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(5));

        // Accept at ballot 3 (lower) should be NACKed.
        let resp = sm.handle_accept(txn_id, t0, ts(1002), vec![], BallotNumber(3));
        assert!(
            matches!(resp, SmResponse::Nack { .. }),
            "Accept with lower ballot must be NACKed"
        );
    }

    // =======================================================================
    // Layer 2.2 — Ballot management (7 tests)
    // =======================================================================

    /// Initial PreAccept uses ballot 0.
    #[test]
    fn sm_preaccept_ballot_zero() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        let state = sm.get_state(&txn_id).unwrap();

        assert_eq!(
            state.max_ballot_seen,
            PromisedBallot::default(),
            "initial PreAccept should have ballot 0"
        );
        assert_eq!(
            state.accepted_ballot,
            AcceptedBallot::default(),
            "initial PreAccept accepted_ballot should be 0"
        );
    }

    /// Recover updates promised ballot, NOT accepted.
    #[test]
    fn sm_recover_updates_promised_only() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // PreAccept first.
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);

        // Recover with ballot 5.
        let result = sm.handle_recover(txn_id, t0, BallotNumber(5));
        assert!(result.is_some());

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(
            state.max_ballot_seen,
            PromisedBallot(BallotNumber(5)),
            "Recover should update promised ballot"
        );
        assert_eq!(
            state.accepted_ballot,
            AcceptedBallot::default(),
            "Recover must NOT update accepted ballot"
        );
    }

    /// Accept sets accepted_ballot.
    #[test]
    fn sm_accept_updates_accepted_ballot() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(3));
        let state = sm.get_state(&txn_id).unwrap();

        assert_eq!(
            state.accepted_ballot,
            AcceptedBallot(BallotNumber(3)),
            "Accept must set accepted_ballot"
        );
        assert!(
            (state.max_ballot_seen.0).0 >= 3,
            "max_ballot_seen must be >= accepted_ballot"
        );
    }

    /// Recovery after accept preserves accepted_ballot.
    #[test]
    fn sm_recover_after_accept_preserves_accepted() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Accept at ballot 3.
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(3));

        // Recover at ballot 7.
        sm.handle_recover(txn_id, t0, BallotNumber(7));

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(
            state.accepted_ballot,
            AcceptedBallot(BallotNumber(3)),
            "Recover must NOT change accepted_ballot"
        );
        assert_eq!(
            state.max_ballot_seen,
            PromisedBallot(BallotNumber(7)),
            "Recover must update promised ballot"
        );
    }

    /// Recovery picks by accepted_ballot (not max_ballot_seen).
    #[test]
    fn sm_recovery_selection_uses_accepted_ballot() {
        // This test verifies the returned state has the correct
        // accepted_ballot for the RecoveryCoordinator to use.
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Accept at ballot 3.
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(3));

        // Recover at ballot 10 — promised goes to 10 but accepted stays 3.
        let recovered_state = sm.handle_recover(txn_id, t0, BallotNumber(10)).unwrap();

        assert_eq!(
            recovered_state.accepted_ballot,
            AcceptedBallot(BallotNumber(3)),
            "recovered state must have accepted_ballot=3"
        );
        assert_eq!(
            recovered_state.max_ballot_seen,
            PromisedBallot(BallotNumber(10)),
            "recovered state must have promised=10"
        );
    }

    /// NACK response includes current promised ballot.
    #[test]
    fn sm_nack_carries_promised_ballot() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Accept at ballot 10.
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(10));

        // Accept at lower ballot 3 — should NACK.
        let resp = sm.handle_accept(txn_id, t0, ts(1002), vec![], BallotNumber(3));
        match resp {
            SmResponse::Nack { promised, .. } => {
                assert_eq!(
                    promised,
                    PromisedBallot(BallotNumber(10)),
                    "NACK must carry the current promised ballot"
                );
            }
            other => panic!("expected Nack, got {:?}", other),
        }
    }

    /// Higher ballot preempts lower in-progress.
    #[test]
    fn sm_higher_ballot_preempts_lower() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Accept at ballot 3.
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(3));

        // Accept at ballot 7 (higher) should succeed.
        let resp = sm.handle_accept(txn_id, t0, ts(1002), vec![], BallotNumber(7));
        assert!(
            matches!(resp, SmResponse::AcceptOK { ballot, .. } if ballot == BallotNumber(7)),
            "higher ballot must succeed"
        );

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.accepted_ballot, AcceptedBallot(BallotNumber(7)));
    }

    // =======================================================================
    // Layer 2.3 — Dependency sets (6 tests)
    // =======================================================================

    /// PreAccept deps come from ConflictIndex lookup.
    #[test]
    fn sm_preaccept_deps_from_conflict_index() {
        let (mut sm, _writer) = make_sm(1);
        let key = b"shared_key";

        // Register a pre-existing txn in the conflict index.
        let existing_txn = txn(2, 500);
        let entry = InFlightWrite {
            txn_id: existing_txn,
            t0: ts(500),
            accord_ts: None,
            status: TxnStatus::PreAccepted,
        };
        sm.conflict_index_mut().register(key, entry);

        // PreAccept a new txn on the same key with t0=1000 (> 500).
        let new_txn = txn(1, 1000);
        let resp = sm.handle_preaccept(new_txn, ts(1000), key, BallotNumber(0), 0);

        match resp {
            SmResponse::PreAcceptOK { deps, .. } => {
                assert!(
                    deps.contains(&existing_txn),
                    "deps must include the conflicting txn from ConflictIndex"
                );
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }
    }

    /// PreAccept uses t0 for dep filter (not t).
    #[test]
    fn sm_preaccept_deps_use_t0_not_t() {
        let (mut sm, _writer) = make_sm(1);
        let key = b"shared_key";

        // Register txn with t0=800.
        let txn_800 = txn(2, 800);
        let entry = InFlightWrite {
            txn_id: txn_800,
            t0: ts(800),
            accord_ts: None,
            status: TxnStatus::PreAccepted,
        };
        sm.conflict_index_mut().register(key, entry);

        // Register txn with t0=1200.
        let txn_1200 = txn(3, 1200);
        let entry = InFlightWrite {
            txn_id: txn_1200,
            t0: ts(1200),
            accord_ts: None,
            status: TxnStatus::PreAccepted,
        };
        sm.conflict_index_mut().register(key, entry);

        // PreAccept with t0=1000. deps_before_t0 should include 800 but not 1200.
        let new_txn = txn(1, 1000);
        let resp = sm.handle_preaccept(new_txn, ts(1000), key, BallotNumber(0), 0);

        match resp {
            SmResponse::PreAcceptOK { deps, .. } => {
                assert!(deps.contains(&txn_800), "should include t0=800 < t0=1000");
                assert!(
                    !deps.contains(&txn_1200),
                    "should NOT include t0=1200 > t0=1000"
                );
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }
    }

    /// Multi-key PreAccept registers the txn under EVERY key it writes, so a
    /// later txn conflicting on any one of those keys sees it as a dependency —
    /// not just on the representative first key (t_276e12).
    #[test]
    fn sm_preaccept_multi_key_registers_all_keys_for_conflict() {
        let (mut sm, _writer) = make_sm(1);
        let k1: &[u8] = b"key_one";
        let k2: &[u8] = b"key_two";

        // Txn A preaccepts BOTH keys at t0=500.
        let a = txn(2, 500);
        sm.handle_preaccept_multi(a, ts(500), &[k1, k2], BallotNumber(0), 0);

        // Txn B preaccepts ONLY k2 at t0=1000 (> 500). It must depend on A
        // because A registered itself under k2, not just its first key k1.
        let b = txn(1, 1000);
        let resp = sm.handle_preaccept(b, ts(1000), k2, BallotNumber(0), 0);
        match resp {
            SmResponse::PreAcceptOK { deps, .. } => assert!(
                deps.contains(&a),
                "B on k2 must depend on A — A must register under all its keys"
            ),
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }
    }

    /// The INVERSE of the old `sm_preaccept_capacity_failure_*` test: a multi-key
    /// write-set registers under EVERY key and votes — there is no capacity at
    /// which one key is dropped. (The retired test asserted the defect: that a
    /// 2-key write-set was refused and rolled back when the cap was 1.)
    #[test]
    fn sm_preaccept_registers_every_key_of_a_multi_key_write_set() {
        let (mut sm, _writer) = make_sm(1);
        let keys: &[&[u8]] = &[b"key_one", b"key_two"];
        let txn_id = txn(2, 500);

        let response = sm.handle_preaccept_multi(txn_id, ts(500), keys, BallotNumber(0), 0);

        assert!(
            matches!(response, SmResponse::PreAcceptOK { .. }),
            "both keys must register and the txn vote; got {response:?}"
        );
        assert_eq!(
            sm.conflict_index().len(),
            2,
            "every key of the write-set must be registered, none dropped"
        );
        assert!(sm.get_state(&txn_id).is_some());
    }

    /// `n` distinct keys, so a write-set can be built at the failing scale.
    fn distinct_keys(n: u32) -> Vec<Vec<u8>> {
        (0..n).map(|i| i.to_be_bytes().to_vec()).collect()
    }

    /// The real pgbench -i load: ONE transaction carrying ~1,000,112 keys (the
    /// TRUNCATE + COPY of pgbench_accounts, buffered and committed as one Accord
    /// transaction). At the historical fixed 100 000-entry capacity every replica
    /// refused the PreAccept — `key_count=1000112 e=conflict index at capacity` —
    /// so the coordinator collected ZERO votes and reported "Accord quorum
    /// unavailable" on a fully healthy cluster. The write-set itself is legal and
    /// the index must GROW to hold it: this test is the INVERSE of the defect — it
    /// asserts the write-set is ACCEPTED, not that it is refused.
    ///
    /// Deliberately at the failing scale. A small-N test cannot see the capacity
    /// boundary, which is how this class of defect shipped green twice.
    #[test]
    fn a_million_key_preaccept_registers_whole_and_votes() {
        let keys = distinct_keys(1_000_112);
        let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();

        let (mut sm, _w) = make_sm(1);
        let accepted = sm.handle_preaccept_multi(txn(1, 1000), ts(1000), &refs, BallotNumber(0), 0);
        assert!(
            matches!(accepted, SmResponse::PreAcceptOK { .. }),
            "a 1,000,112-key write-set the front end admits must register whole and vote; \
             got {accepted:?}"
        );
        assert_eq!(
            sm.conflict_index().len(),
            keys.len(),
            "every key of the write-set must be registered — no cap may truncate it"
        );
        // A key beyond the old 100 000 boundary must still resolve to the txn.
        assert_eq!(
            sm.conflict_index()
                .max_conflicting_timestamp(&keys[999_999]),
            Some(ts(1000)),
            "a key past the old capacity boundary must still be indexed"
        );
    }

    /// Every production constructor must build a conflict index that admits a
    /// write-set of ANY size — there is no capacity to configure, so no future
    /// constructor can silently reintroduce the fixed 100 000-entry cap. This
    /// exercises the constructor through a real multi-key PreAccept well past the
    /// old cap.
    #[test]
    fn production_constructors_admit_a_write_set_past_the_old_cap() {
        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = AccordStateMachine::new(1, writer);
        let keys = distinct_keys(120_000);
        let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
        let response = sm.handle_preaccept_multi(txn(1, 1000), ts(1000), &refs, BallotNumber(0), 0);
        assert!(
            matches!(response, SmResponse::PreAcceptOK { .. }),
            "a production-built state machine must admit a write-set past the old cap; \
             got {response:?}"
        );
        assert_eq!(sm.conflict_index().len(), keys.len());
    }

    /// Multi-key PreAccept returns the UNION of dependencies across all of the
    /// transaction's keys, not just the first.
    #[test]
    fn sm_preaccept_multi_key_unions_deps_across_keys() {
        let (mut sm, _writer) = make_sm(1);
        let k1: &[u8] = b"k1";
        let k2: &[u8] = b"k2";

        // A pre-existing conflicting txn on each key, both with t0 < 1000.
        let on_k1 = txn(2, 400);
        let on_k2 = txn(3, 600);
        sm.conflict_index_mut().register(
            k1,
            InFlightWrite {
                txn_id: on_k1,
                t0: ts(400),
                accord_ts: None,
                status: TxnStatus::PreAccepted,
            },
        );
        sm.conflict_index_mut().register(
            k2,
            InFlightWrite {
                txn_id: on_k2,
                t0: ts(600),
                accord_ts: None,
                status: TxnStatus::PreAccepted,
            },
        );

        // Txn C preaccepts {k1, k2} at t0=1000 → deps = union {on_k1, on_k2}.
        let c = txn(1, 1000);
        let resp = sm.handle_preaccept_multi(c, ts(1000), &[k1, k2], BallotNumber(0), 0);
        match resp {
            SmResponse::PreAcceptOK { deps, .. } => {
                assert!(
                    deps.contains(&on_k1),
                    "deps must include the conflict on k1"
                );
                assert!(
                    deps.contains(&on_k2),
                    "deps must include the conflict on k2"
                );
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }
    }

    /// Multi-key PreAccept bumps `t` past the max conflicting timestamp across
    /// ALL keys — a conflict on a non-first key must still push the timestamp.
    #[test]
    fn sm_preaccept_multi_key_t_bumps_past_conflict_on_any_key() {
        let (mut sm, _writer) = make_sm(1);
        let k1: &[u8] = b"quiet_key";
        let k2: &[u8] = b"busy_key";

        // A conflict on k2 (not k1) with t0=1500 >= our t0=1000.
        let hot = txn(2, 1500);
        sm.conflict_index_mut().register(
            k2,
            InFlightWrite {
                txn_id: hot,
                t0: ts(1500),
                accord_ts: None,
                status: TxnStatus::PreAccepted,
            },
        );

        // Txn C preaccepts {k1, k2} at t0=1000. Because k2 has a conflict at
        // 1500 >= 1000, C's final `t` must be bumped past 1500.
        let c = txn(1, 1000);
        let resp = sm.handle_preaccept_multi(c, ts(1000), &[k1, k2], BallotNumber(0), 0);
        match resp {
            SmResponse::PreAcceptOK { t, .. } => assert!(
                t > ts(1500),
                "t must bump past the conflict on k2 (got {t:?}), not stay at t0"
            ),
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }
    }

    /// Accept uses t (final timestamp) for dep filter, not t0.
    #[test]
    fn sm_accept_deps_use_t_not_t0() {
        // Accept handler receives deps from the coordinator (already computed).
        // This test verifies the deps are stored as provided, and that the
        // Accept handler correctly uses the provided deps (which were computed
        // using t, not t0, by the coordinator).
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        let t = ts(2000); // final timestamp is different from t0

        // Deps computed by coordinator using t (not t0).
        let dep = txn(2, 1500);
        let resp = sm.handle_accept(txn_id, t0, t, vec![dep], BallotNumber(1));

        match resp {
            SmResponse::AcceptOK { deps, .. } => {
                assert!(deps.contains(&dep), "Accept must store provided deps");
            }
            other => panic!("expected AcceptOK, got {:?}", other),
        }

        let state = sm.get_state(&txn_id).unwrap();
        assert!(
            state.deps.contains(&dep),
            "stored state must contain the dep"
        );
        assert_eq!(state.t, t, "stored t must be the accept timestamp");
    }

    /// Deps union across quorum responses.
    #[test]
    fn sm_deps_union_across_quorum() {
        // Simulate two replicas returning different dep sets.
        // The coordinator (not the SM) computes the union. Here we verify
        // that the SM stores whatever deps are passed to Accept.
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let dep_a = txn(2, 500);
        let dep_b = txn(3, 600);

        // Union of deps from two replicas: {dep_a, dep_b}.
        let union_deps = vec![dep_a, dep_b];
        sm.handle_accept(txn_id, t0, ts(1001), union_deps, BallotNumber(1));

        let state = sm.get_state(&txn_id).unwrap();
        assert!(state.deps.contains(&dep_a));
        assert!(state.deps.contains(&dep_b));
        assert_eq!(state.deps.len(), 2);
    }

    /// Extra deps are safe (conservative).
    #[test]
    fn sm_deps_superset_is_safe() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Include an extra dep that doesn't actually conflict.
        let real_dep = txn(2, 500);
        let extra_dep = txn(3, 999);
        let deps = vec![real_dep, extra_dep];

        sm.handle_accept(txn_id, t0, ts(1001), deps, BallotNumber(1));

        let state = sm.get_state(&txn_id).unwrap();
        // Both deps stored — extra deps are safe (conservative ordering).
        assert!(state.deps.contains(&real_dep));
        assert!(state.deps.contains(&extra_dep));
        assert_eq!(state.deps.len(), 2);
    }

    /// Missing deps are unsafe — smaller dep set is strictly wrong.
    #[test]
    fn sm_deps_missing_is_unsafe() {
        // This documents the invariant: the coordinator must use the union.
        // If a dep is missing, the SM stores what it's given. The test shows
        // that a smaller set does not include the missing dep.
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let dep_a = txn(2, 500);
        let _dep_b = txn(3, 600); // intentionally omitted

        sm.handle_accept(txn_id, t0, ts(1001), vec![dep_a], BallotNumber(1));

        let state = sm.get_state(&txn_id).unwrap();
        assert!(state.deps.contains(&dep_a));
        assert_eq!(
            state.deps.len(),
            1,
            "missing dep_b means only 1 dep stored — this is unsafe"
        );
    }

    // =======================================================================
    // Layer 2.4 — Persist-before-reply (4 tests)
    // =======================================================================

    /// PreAccept persists to protocol log before replying.
    #[test]
    fn sm_preaccept_persists_before_reply() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let resp = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        assert!(matches!(resp, SmResponse::PreAcceptOK { .. }));

        let calls = writer.calls();
        assert!(calls.len() >= 2, "must have at least Write + Fsync");
        assert_eq!(calls[0], SyncWriteCall::Write, "first call must be Write");
        assert_eq!(calls[1], SyncWriteCall::Fsync, "second call must be Fsync");
    }

    /// Accept persists before replying.
    #[test]
    fn sm_accept_persists_before_reply() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let resp = sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        assert!(matches!(resp, SmResponse::AcceptOK { .. }));

        let calls = writer.calls();
        assert!(calls.len() >= 2, "must have at least Write + Fsync");
        assert_eq!(calls[0], SyncWriteCall::Write);
        assert_eq!(calls[1], SyncWriteCall::Fsync);
    }

    /// Apply persists to main log before setting applied flag.
    #[test]
    fn sm_apply_persists_before_flag() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Set up a committed transaction.
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);

        // Clear write log to isolate the apply calls.
        writer.call_log.lock().unwrap().clear();

        sm.handle_apply(txn_id, vec![42]);

        let calls = writer.calls();
        assert!(calls.len() >= 2, "apply must Write + Fsync");
        assert_eq!(calls[0], SyncWriteCall::Write);
        assert_eq!(calls[1], SyncWriteCall::Fsync);

        // Applied flag must be set AFTER fsync.
        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.phase, TxnPhase::Applied);
    }

    /// The durability instant for the DATA is the storage write: the engine fsyncs
    /// its commit log before `apply` returns `Ok`, so any row the applier accepted is
    /// durable and readable. The protocol-log `Applied` marker is the journal's
    /// *record* of that decision, and crash replay re-drives it idempotently on
    /// `(txn_id, t)`.
    ///
    /// So a marker fsync failure AFTER a durable row write must not withhold the
    /// apply — withholding it is finding G1: the coordinator loses this replica's ack
    /// and reports the transaction abandoned while the row is on disk.
    ///
    /// Replaces the former `sm_crash_between_persist_and_flag`, whose assertion ("phase
    /// must still be Committed when fsync fails during apply") made the redundant
    /// marker the durability gate and thereby encoded the defect. The assertion here is
    /// STRENGTHENED, not relaxed: the fsync-failed path is proven to have run, and the
    /// retry is proven idempotent.
    #[test]
    fn sm_marker_fsync_failure_after_a_durable_row_write_still_applies() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        writer.call_log.lock().unwrap().clear();

        // Only the marker's fsync fails; the storage applier's own write — the
        // durability instant — still returns Ok, so the row is durable.
        writer.set_fsync_failure(true);
        sm.handle_apply(txn_id, vec![42]);

        assert!(
            writer.calls().contains(&SyncWriteCall::FsyncFailed),
            "precondition: the marker fsync must have been attempted and failed, so this \
             test is not vacuous; got {:?}",
            writer.calls()
        );
        assert_eq!(
            sm.get_state(&txn_id).unwrap().phase,
            TxnPhase::Applied,
            "a durably written row must be Applied even when the redundant marker fsync \
             failed — the row is readable, so denying the apply is the G1 lie"
        );

        // A retry after the disk heals is idempotent: already Applied, so it writes no
        // second marker (N markers per txn would corrupt the protocol log).
        writer.set_fsync_failure(false);
        writer.call_log.lock().unwrap().clear();
        sm.handle_apply(txn_id, vec![42]);
        assert!(
            !writer.calls().contains(&SyncWriteCall::Fsync),
            "a retried Apply for an already-Applied txn must not write a second marker; \
             got {:?}",
            writer.calls()
        );
    }

    /// NEGATIVE CONTROL for the corrected apply contract: when the STORAGE write
    /// itself fails there is no durable row at all, so the transaction must stay
    /// Committed and no `Applied` marker may be written — the replica must never claim
    /// an apply it did not durably perform. Without this, "advanced to Applied" would
    /// be satisfied by a journal that acked unconditionally.
    #[test]
    fn sm_storage_apply_failure_does_not_advance() {
        struct FailingApplier;

        impl StorageApplier for FailingApplier {
            fn apply(&self, txn_id: TxnId, _mutation: ApplyMutation) -> Result<(), ApplyError> {
                Err(ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                    txn_id,
                    reason: "simulated storage write failure".to_owned(),
                }))
            }
        }

        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = AccordStateMachine::with_applier(1, writer.clone(), Arc::new(FailingApplier));

        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        writer.call_log.lock().unwrap().clear();

        sm.handle_apply(txn_id, vec![42]);

        assert_eq!(
            sm.get_state(&txn_id).unwrap().phase,
            TxnPhase::Committed,
            "a failed storage write leaves nothing durable, so the txn must stay Committed"
        );
        assert!(
            writer.calls().is_empty(),
            "no durable row means no Applied marker may be written; got {:?}",
            writer.calls()
        );
    }

    /// RED (inc1 of accord-lwt-real-data-path): the apply seam must invoke a
    /// `StorageApplier` with the mutation payload. Today `handle_apply` only
    /// writes `"Applied:{t}"` to the protocol log and NEVER writes the row —
    /// the phantom-write bug (`bug-accord-lwt-acks-phantom-write.md`). This
    /// test drives a committed txn to `handle_apply` carrying mutation bytes
    /// and a capturing applier, then asserts the applier received exactly those
    /// bytes. It does not compile today: `AccordStateMachine` has no
    /// `StorageApplier` field and no `with_applier` constructor. inc2 adds the
    /// field + wiring to turn this GREEN; inc1+inc2 are committed together.
    #[test]
    fn sm_apply_invokes_storage_applier_with_mutation() {
        let writer = Arc::new(MockSyncWriter::new());
        let applier = Arc::new(CapturingApplier::new());
        // inc2 adds `with_applier`; until then this line fails to compile,
        // which is the intended RED state for this commit.
        let mut sm = AccordStateMachine::with_applier(1, writer.clone(), applier.clone());

        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        let t = ts(1001);
        let mutation_bytes = b"real-row-mutation".to_vec();

        // Drive a full lifecycle up to Apply.
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, t, vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, t, vec![]);
        sm.handle_apply(txn_id, mutation_bytes.clone());

        // The applier must have been invoked with the mutation payload.
        let captured = applier.captured();
        assert_eq!(
            captured.len(),
            1,
            "handle_apply must invoke the StorageApplier exactly once"
        );
        let (got_txn, got_data, got_t) = &captured[0];
        assert_eq!(*got_txn, txn_id, "applier must receive the txn id");
        assert_eq!(
            *got_data, mutation_bytes,
            "applier must receive the mutation bytes (no phantom write)"
        );
        assert_eq!(
            *got_t, t,
            "applier must receive the agreed execution timestamp"
        );
    }

    /// RED (Phase 0, t_59629c9b): the replica apply path must be DEP-ORDERED.
    /// Two committed txns on the same key, B depends on A. If Apply(B) is
    /// delivered before Apply(A), B's mutation must NOT hit storage until A has
    /// applied — then both apply in dependency order. Today `handle_apply` calls
    /// the applier DIRECTLY (no dep-wait at the state-machine apply path), so B
    /// applies immediately and out of order — this test fails until the apply
    /// path routes through dep-ordered application.
    #[test]
    fn sm_apply_is_dep_ordered_parks_until_dependency_applies() {
        let writer = Arc::new(MockSyncWriter::new());
        let applier = Arc::new(CapturingApplier::new());
        let mut sm = AccordStateMachine::with_applier(1, writer.clone(), applier.clone());

        let a = txn(1, 1000);
        let b = txn(2, 2000);
        let ta = ts(1001);
        let tb = ts(2001);
        let key = b"shared-key";

        // Commit A (no deps) and B (deps = [A]) on the same key.
        sm.handle_preaccept(a, ts(1000), key, BallotNumber(0), 0);
        sm.handle_accept(a, ts(1000), ta, vec![], BallotNumber(1));
        sm.handle_commit(a, ts(1000), ta, vec![]);

        sm.handle_preaccept(b, ts(2000), key, BallotNumber(0), 0);
        sm.handle_accept(b, ts(2000), tb, vec![a], BallotNumber(1));
        sm.handle_commit(b, ts(2000), tb, vec![a]);

        // Deliver Apply(B) BEFORE Apply(A). B depends on A (not yet applied), so
        // B must PARK — its write must not reach storage out of dependency order.
        sm.handle_apply(b, b"write-b".to_vec());
        assert!(
            applier.captured().is_empty(),
            "B must not apply before its dependency A (dep-ordered apply)"
        );

        // Now apply A → the cascade must then apply B, in dependency order.
        sm.handle_apply(a, b"write-a".to_vec());
        let ids: Vec<_> = applier.captured().iter().map(|(id, _, _)| *id).collect();
        assert_eq!(
            ids,
            vec![a, b],
            "after A applies, A then B must apply in dependency order"
        );
    }

    /// Commit must persist (fsync) BEFORE advancing committed-visible state.
    /// A disk failure during commit must NOT mark the txn Committed, must NOT
    /// add it to the committed set, and must NOT wake its dependency waiters —
    /// otherwise a non-durable commit could unblock dependents, a phantom-commit
    /// hazard on the commit path. Mirrors `sm_crash_between_persist_and_flag`
    /// for the apply path.
    #[test]
    fn sm_crash_during_commit_fsync_does_not_advance() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Advance to Accepted (ready to commit).
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));

        // A dependency waiter parked on this txn must NOT be woken by a
        // non-durable commit.
        sm.dep_waiters.insert(txn_id, vec![txn(2, 2000)]);

        // Inject disk failure for the commit's durable write.
        writer.set_fsync_failure(true);
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);

        // Commit must NOT have advanced: not durable => not observable.
        let state = sm.get_state(&txn_id).unwrap();
        assert_ne!(
            state.phase,
            TxnPhase::Committed,
            "fsync failed during commit: phase must NOT be Committed (non-durable)"
        );
        assert_eq!(
            sm.committed_count(),
            0,
            "fsync failed during commit: committed set must be empty"
        );
        assert!(
            sm.last_notified.is_empty(),
            "fsync failed during commit: dependency waiters must NOT be woken"
        );

        // On recovery: re-enable fsync and retry commit.
        writer.set_fsync_failure(false);
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(
            state.phase,
            TxnPhase::Committed,
            "retry after disk heal must commit"
        );
        assert_eq!(
            sm.committed_count(),
            1,
            "healed commit must be in committed set"
        );
        assert_eq!(
            sm.last_notified,
            vec![txn(2, 2000)],
            "healed commit must wake the parked dependency waiter"
        );
    }

    /// Accept must persist (fsync) BEFORE advancing in-memory state, like
    /// Commit and Apply. A disk failure during Accept sends no reply, so the
    /// coordinator never counts this replica — but the old code had already
    /// marked the txn Accepted, adopted the ballot and pushed the slow-path `t`
    /// into the conflict index, so the replica's memory ran ahead of its log:
    /// later PreAccepts bumped past a `t` nobody durably accepted.
    #[test]
    fn sm_crash_during_accept_fsync_does_not_advance() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        let before = sm.conflict_index.max_conflicting_timestamp(b"key1");

        writer.set_fsync_failure(true);
        let resp = sm.handle_accept(txn_id, t0, ts(5000), vec![], BallotNumber(1));

        assert!(matches!(resp, SmResponse::None), "no reply without fsync");
        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(
            state.phase,
            TxnPhase::PreAccepted,
            "fsync failed during accept: phase must NOT advance to Accepted"
        );
        assert_eq!(
            sm.conflict_index.max_conflicting_timestamp(b"key1"),
            before,
            "fsync failed during accept: the conflict index must keep the \
             durable PreAccept timestamp, not the unpersisted slow-path t"
        );

        writer.set_fsync_failure(false);
        let resp = sm.handle_accept(txn_id, t0, ts(5000), vec![], BallotNumber(1));
        assert!(matches!(resp, SmResponse::AcceptOK { .. }), "{resp:?}");
        assert_eq!(sm.get_state(&txn_id).unwrap().phase, TxnPhase::Accepted);
    }

    // =======================================================================
    // Layer 3.1 — PreAccept handler (6 tests)
    // =======================================================================

    /// No conflict: t unchanged, deps from local ConflictIndex.
    #[test]
    fn preaccept_no_conflict_fast_path() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let resp = sm.handle_preaccept(txn_id, t0, b"unique_key", BallotNumber(0), 0);

        match resp {
            SmResponse::PreAcceptOK { t, deps, .. } => {
                assert_eq!(t, t0, "no conflict: t must equal t0");
                assert!(deps.is_empty(), "no conflict: deps must be empty");
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }
    }

    /// Conflict: t bumped past conflicting t0.
    #[test]
    fn preaccept_conflict_bumps_timestamp() {
        let (mut sm, _writer) = make_sm(1);
        let key = b"contested_key";

        // Register existing txn with t0=1500 on the same key.
        let existing = txn(2, 1500);
        let entry = InFlightWrite {
            txn_id: existing,
            t0: ts(1500),
            accord_ts: None,
            status: TxnStatus::PreAccepted,
        };
        sm.conflict_index_mut().register(key, entry);

        // PreAccept new txn with t0=1000 (lower than existing t0=1500).
        let new_txn = txn(1, 1000);
        let resp = sm.handle_preaccept(new_txn, ts(1000), key, BallotNumber(0), 0);

        match resp {
            SmResponse::PreAcceptOK { t, .. } => {
                assert!(
                    t > ts(1500),
                    "t must be bumped past conflicting t0=1500, got {:?}",
                    t
                );
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }
    }

    /// New txn registered in ConflictIndex after PreAccept.
    #[test]
    fn preaccept_registers_in_conflict_index() {
        let (mut sm, _writer) = make_sm(1);
        let key = b"new_key";
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        assert!(
            sm.conflict_index().is_empty(),
            "conflict index should start empty"
        );

        sm.handle_preaccept(txn_id, t0, key, BallotNumber(0), 0);

        assert!(
            !sm.conflict_index().is_empty(),
            "txn must be registered in conflict index after PreAccept"
        );
        assert!(
            sm.conflict_index().max_conflicting_timestamp(key).is_some(),
            "key must be findable in conflict index"
        );
    }

    /// Higher promised ballot NACKs PreAccept.
    #[test]
    fn preaccept_nack_if_higher_ballot_seen() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Accept at ballot 5 (sets max_ballot_seen >= 5).
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(5));

        // PreAccept at ballot 0 should be NACKed.
        let resp = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        assert!(
            matches!(resp, SmResponse::Nack { .. }),
            "PreAccept with lower ballot must be NACKed"
        );
    }

    /// Exact same PreAccept returns cached response.
    #[test]
    fn preaccept_idempotent_on_duplicate() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        let resp1 = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        let calls_after_first = writer.calls().len();

        let resp2 = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);

        match (&resp1, &resp2) {
            (
                SmResponse::PreAcceptOK {
                    t: t1, deps: d1, ..
                },
                SmResponse::PreAcceptOK {
                    t: t2, deps: d2, ..
                },
            ) => {
                assert_eq!(t1, t2);
                assert_eq!(d1, d2);
            }
            _ => panic!("both responses must be PreAcceptOK"),
        }

        // Idempotent call should not trigger additional persist.
        // (The cached path returns early before persisting.)
        let calls_after_second = writer.calls().len();
        assert_eq!(
            calls_after_first, calls_after_second,
            "idempotent PreAccept must not re-persist"
        );
    }

    /// Different epoch triggers slow path (bumped timestamp).
    #[test]
    fn preaccept_epoch_mismatch() {
        let (mut sm, _writer) = make_sm(1);
        let key = b"epoch_key";

        // Register existing txn with epoch=0.
        let existing = txn(2, 500);
        let entry = InFlightWrite {
            txn_id: existing,
            t0: ts(500),
            accord_ts: None,
            status: TxnStatus::PreAccepted,
        };
        sm.conflict_index_mut().register(key, entry);

        // PreAccept with epoch=1 (mismatch from epoch=0 on existing txns).
        // The epoch mismatch means the coordinator's proposed t0 may be
        // from a different configuration — this triggers conflict detection.
        let new_txn = txn(1, 1000);
        let mut t0 = ts(1000);
        t0.epoch = 1; // Different epoch

        let resp = sm.handle_preaccept(new_txn, t0, key, BallotNumber(0), 1);

        // Should still get a valid response (PreAcceptOK).
        assert!(
            matches!(resp, SmResponse::PreAcceptOK { .. }),
            "epoch mismatch should still produce PreAcceptOK"
        );
    }

    // =======================================================================
    // Layer 3.2 — Accept handler (5 tests)
    // =======================================================================

    /// Normal Accept sets accepted_ballot and deps.
    #[test]
    fn accept_normal() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        let t = ts(1001);
        let dep = txn(2, 500);

        let resp = sm.handle_accept(txn_id, t0, t, vec![dep], BallotNumber(1));

        match resp {
            SmResponse::AcceptOK { ballot, deps, .. } => {
                assert_eq!(ballot, BallotNumber(1));
                assert!(deps.contains(&dep));
            }
            other => panic!("expected AcceptOK, got {:?}", other),
        }

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.phase, TxnPhase::Accepted);
        assert_eq!(state.accepted_ballot, AcceptedBallot(BallotNumber(1)));
        assert_eq!(state.t, t);
    }

    /// Lower ballot Accept NACKed.
    #[test]
    fn accept_nack_lower_ballot() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // First accept at ballot 5.
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(5));

        // Lower ballot (3) should be NACKed.
        let resp = sm.handle_accept(txn_id, t0, ts(1002), vec![], BallotNumber(3));
        assert!(matches!(resp, SmResponse::Nack { .. }));
    }

    /// Accept after PreAccept works.
    #[test]
    fn accept_after_preaccept() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        assert_eq!(sm.get_state(&txn_id).unwrap().phase, TxnPhase::PreAccepted);

        let resp = sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        assert!(matches!(resp, SmResponse::AcceptOK { .. }));
        assert_eq!(sm.get_state(&txn_id).unwrap().phase, TxnPhase::Accepted);
    }

    /// A delayed Accept must not erase a dependency this replica observed
    /// after the coordinator assembled its PreAccept quorum.
    #[test]
    fn accept_preserves_newly_observed_preaccept_dependencies() {
        let (mut sm, _writer) = make_sm(2);
        let earlier = txn(1, 900);
        let txn_id = txn(1, 1000);
        let earlier_t0 = ts(900);
        let t0 = ts(1000);

        sm.handle_preaccept(earlier, earlier_t0, b"key1", BallotNumber(0), 0);
        let preaccept = sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        assert!(
            matches!(preaccept, SmResponse::PreAcceptOK { ref deps, .. } if deps.contains(&earlier))
        );

        // The coordinator's request was built from an earlier quorum that had
        // not yet observed `earlier`.
        let accepted = sm.handle_accept(txn_id, t0, t0, vec![], BallotNumber(1));
        assert!(
            matches!(accepted, SmResponse::AcceptOK { ref deps, .. } if deps.contains(&earlier))
        );
        assert!(sm.get_state(&txn_id).unwrap().deps.contains(&earlier));
    }

    /// Accept without PreAccept (recovery path) works.
    #[test]
    fn accept_skipped_preaccept() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        // Accept directly without PreAccept — this happens in recovery.
        let resp = sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        assert!(matches!(resp, SmResponse::AcceptOK { .. }));

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.phase, TxnPhase::Accepted);
    }

    /// Accept after Commit is no-op (returns AcceptOK with committed state).
    #[test]
    fn accept_after_commit() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, ts(1001), vec![]);

        // Accept after commit should be a no-op.
        let resp = sm.handle_accept(txn_id, t0, ts(1002), vec![], BallotNumber(2));
        match resp {
            SmResponse::AcceptOK { .. } => {
                // Correct: no-op returns AcceptOK with committed state.
            }
            other => panic!("expected AcceptOK (no-op), got {:?}", other),
        }

        // Phase must still be Committed (not regressed).
        assert_eq!(sm.get_state(&txn_id).unwrap().phase, TxnPhase::Committed);
    }

    // =======================================================================
    // Layer 3.3 — Commit handler (3 tests)
    // =======================================================================

    /// Commit locks the final timestamp.
    #[test]
    fn commit_sets_final_timestamp() {
        let (mut sm, _writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        let t_final = ts(2000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1500), vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, t_final, vec![]);

        let state = sm.get_state(&txn_id).unwrap();
        assert_eq!(state.t, t_final, "commit must lock the final timestamp");
        assert_eq!(state.phase, TxnPhase::Committed);
    }

    /// Duplicate Commit is idempotent.
    #[test]
    fn commit_idempotent() {
        let (mut sm, writer) = make_sm(1);
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);

        sm.handle_preaccept(txn_id, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, ts(1001), vec![], BallotNumber(1));

        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        let calls_after_first = writer.calls().len();

        sm.handle_commit(txn_id, t0, ts(1001), vec![]);
        let calls_after_second = writer.calls().len();

        assert_eq!(
            calls_after_first, calls_after_second,
            "duplicate commit must not re-persist"
        );

        assert_eq!(sm.get_state(&txn_id).unwrap().phase, TxnPhase::Committed);
    }

    /// Commit wakes transactions waiting on deps.
    #[test]
    fn commit_wakes_dep_waiters() {
        let (mut sm, _writer) = make_sm(1);
        let dep_txn = txn(1, 1000);
        let waiter_txn = txn(2, 2000);
        let t0 = ts(1000);

        // Set up the dependency transaction.
        sm.handle_preaccept(dep_txn, t0, b"key1", BallotNumber(0), 0);
        sm.handle_accept(dep_txn, t0, ts(1001), vec![], BallotNumber(1));

        // Register a waiter.
        sm.register_dep_waiter(dep_txn, waiter_txn);

        // Commit the dependency.
        sm.handle_commit(dep_txn, t0, ts(1001), vec![]);

        let notified = sm.last_notified_waiters();
        assert_eq!(notified.len(), 1);
        assert_eq!(
            notified[0], waiter_txn,
            "commit must wake waiting transactions"
        );
    }

    #[test]
    fn prune_applied_removes_completed_transactions() {
        let (mut sm, _writer) = make_sm(1);
        let tid = txn(1, 100);
        let t0 = ts(100);

        // Drive through full lifecycle: PreAccept -> Accept -> Commit -> Apply
        sm.handle_preaccept(tid, t0, b"key", BallotNumber(0), 0);
        sm.handle_accept(tid, t0, ts(101), vec![], BallotNumber(0));
        sm.handle_commit(tid, t0, ts(101), vec![]);
        sm.handle_apply(tid, b"result".to_vec());

        assert_eq!(sm.txn_count(), 1, "transaction should be tracked");
        assert_eq!(sm.committed_count(), 1, "committed set should have entry");

        let pruned = sm.prune_applied();
        assert!(pruned > 0, "should prune at least one entry");
        assert_eq!(sm.txn_count(), 0, "txn_states should be empty after prune");
        assert_eq!(
            sm.committed_count(),
            0,
            "committed_txns should be empty after prune"
        );
    }

    #[test]
    fn prune_applied_preserves_in_flight_transactions() {
        let (mut sm, _writer) = make_sm(1);
        let applied = txn(1, 100);
        let in_flight = txn(1, 200);
        let t0 = ts(100);

        // applied goes through full lifecycle.
        sm.handle_preaccept(applied, t0, b"k1", BallotNumber(0), 0);
        sm.handle_accept(applied, t0, ts(101), vec![], BallotNumber(0));
        sm.handle_commit(applied, t0, ts(101), vec![]);
        sm.handle_apply(applied, b"done".to_vec());

        // in_flight is only preaccepted (still in consensus).
        sm.handle_preaccept(in_flight, ts(200), b"k2", BallotNumber(0), 0);

        assert_eq!(sm.txn_count(), 2);

        sm.prune_applied();

        assert_eq!(
            sm.txn_count(),
            1,
            "only the applied transaction should be pruned"
        );
        assert!(
            sm.get_state(&in_flight).is_some(),
            "in-flight transaction must survive pruning"
        );
        assert!(
            sm.get_state(&applied).is_none(),
            "applied transaction must be pruned"
        );
    }
}

// ===========================================================================
// Production-wiring tests — the state machine built for production
// (`build_accord_state_machine`) MUST durably persist an applied LWT mutation
// to the live StorageEngine. This is the headline proof that the PRODUCTION
// construction path (controller/cluster.rs) is not a phantom write: a replica
// that returns ApplyOK must have actually written the row.
//
// These tests exercise the SAME factory the controller calls (not just the
// apply unit seam covered in apply.rs), driving a real serialized commit-log
// Mutation through the full PreAccept -> Accept -> Commit -> Apply lifecycle
// and then reading the row back through the engine.
// ===========================================================================

#[cfg(test)]
mod production_wiring_tests {
    use super::*;
    use ferrosa_common::accord::{BallotNumber, Timestamp, TxnId};
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::accord::sync_writer::MockSyncWriter;
    use ferrosa_storage::engine::StorageEngine;
    use ferrosa_storage::{Mutation, StorageEngineConfig, TableId};

    const KS: &str = "lwt_ks";
    const TABLE: &str = "lwt_table";

    fn ts(micros: u64) -> Timestamp {
        Timestamp::synthetic(micros)
    }

    fn txn(src: u64, micros: u64) -> TxnId {
        TxnId::new(src, ts(micros))
    }

    fn test_schema() -> TableSchema {
        TableSchema {
            keyspace: KS.to_string(),
            table: TABLE.to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![ColumnDefinition {
                name: "ck".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        }
    }

    fn make_engine() -> (Arc<StorageEngine>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let config = StorageEngineConfig::test_config(dir.path());
        let engine = StorageEngine::new(config, None).unwrap();
        engine.register_table(test_schema()).unwrap();
        (Arc::new(engine), dir)
    }

    fn make_key(s: &str) -> DecoratedKey {
        DecoratedKey::new(PartitionKey::new(s.as_bytes().to_vec()))
    }

    fn make_row(value: &[u8], cell_ts: i64) -> Row {
        Row {
            clustering: vec![0x00, 0x00, 0x00, 0x01],
            cells: vec![(0, CellValue::live(value.to_vec(), cell_ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(cell_ts),
        }
    }

    /// Serialize a commit-log `Mutation` — the apply-payload wire format the
    /// production applier decodes.
    fn serialized_mutation(key: DecoratedKey, value: &[u8], cell_ts: i64) -> Vec<u8> {
        let m = Mutation::new(
            KS.to_string(),
            TABLE.to_string(),
            key,
            vec![Arc::new(make_row(value, cell_ts))],
            cell_ts,
        );
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        buf
    }

    fn read_cell0(engine: &StorageEngine, key: &DecoratedKey) -> Option<Vec<u8>> {
        let partition = engine.read(&TableId::new(KS, TABLE), key).unwrap()?;
        let row = partition.rows.first()?;
        row.cells
            .first()
            .and_then(|(_, c)| c.value.as_ref().map(|value| value.to_vec()))
    }

    /// RED (inc6 / task #31): the PRODUCTION state machine built by
    /// `build_accord_state_machine` must durably persist an applied LWT to the
    /// live engine. With the old wiring (`AccordStateMachine::new`, a
    /// `NoopStorageApplier`) `handle_apply` records `(txn_id, t)` and returns
    /// without writing the row — the engine read below returns `None` and this
    /// assertion FAILS. With the engine-backed applier it persists and the row
    /// is readable: the phantom write is gone.
    #[test]
    fn production_state_machine_persists_applied_lwt_to_engine() {
        let (engine, _dir) = make_engine();

        // Build EXACTLY as the controller does: the production factory.
        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = build_accord_state_machine(7, writer, engine.clone(), None);

        let key = make_key("pk-prod");
        let txn_id = txn(1, 1000);
        let t0 = ts(1000);
        let t = ts(1001);
        let payload = serialized_mutation(key.clone(), b"durable", 1001);

        // Full lifecycle to Apply, carrying the real serialized mutation.
        sm.handle_preaccept(txn_id, t0, key.key.as_bytes(), BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, t, vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, t, vec![]);
        sm.handle_apply(txn_id, payload);

        // The replica returned (would return) ApplyOK only after marking Applied;
        // Applied is reached ONLY if the engine write succeeded. Prove the row is
        // actually durable and readable — not a phantom write.
        assert_eq!(
            sm.get_state(&txn_id).map(|s| s.phase),
            Some(TxnPhase::Applied),
            "production apply must reach Applied (engine write succeeded)"
        );
        assert_eq!(
            read_cell0(&engine, &key).as_deref(),
            Some(b"durable".as_slice()),
            "applied LWT must be durably persisted + readable via the engine — \
             the production phantom write must be gone"
        );
    }

    /// Fail loud: if the production applier cannot persist (target table not
    /// registered), `handle_apply` must NOT advance to Applied — so the replica
    /// does NOT emit a spurious ApplyOK for a write that never landed.
    #[test]
    fn production_apply_failure_does_not_fake_applied() {
        let (engine, _dir) = make_engine();
        let writer = Arc::new(MockSyncWriter::new());
        let mut sm = build_accord_state_machine(7, writer, engine.clone(), None);

        let key = make_key("pk-missing-table");
        let txn_id = txn(2, 2000);
        let t0 = ts(2000);
        let t = ts(2001);

        // Mutation targets a table that was never registered on the engine.
        let m = Mutation::new(
            KS.to_string(),
            "unregistered_table".to_string(),
            key.clone(),
            vec![Arc::new(make_row(b"x", 2001))],
            2001,
        );
        let mut payload = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut payload);

        sm.handle_preaccept(txn_id, t0, key.key.as_bytes(), BallotNumber(0), 0);
        sm.handle_accept(txn_id, t0, t, vec![], BallotNumber(1));
        sm.handle_commit(txn_id, t0, t, vec![]);
        sm.handle_apply(txn_id, payload);

        assert_ne!(
            sm.get_state(&txn_id).map(|s| s.phase),
            Some(TxnPhase::Applied),
            "a failed engine apply must NOT mark the txn Applied (no fake ApplyOK)"
        );
    }
}

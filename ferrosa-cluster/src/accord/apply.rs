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

//! Accord apply phase: dep-wait + storage write (p0-03b Gap 5).
//!
//! After a transaction is Committed, each replica must:
//!
//! 1. Wait for all dependency transactions to reach the `Applied` state (dep-wait).
//! 2. Apply this transaction's mutation to local storage at the agreed timestamp.
//! 3. Advance the transaction's `TxnState` to `Applied` in the state machine.
//!
//! This module provides the [`StorageApplier`] trait (the storage integration
//! seam) and [`DepWaitApplier`] (the orchestrator that combines
//! [`DepWaitGraph`] with the applier).
//!
//! # Design
//!
//! The dep-wait graph tracks which transactions are blocked on their
//! dependencies. When a dependency is marked applied, the graph returns the set
//! of newly-unblocked transactions. The orchestrator then applies each of them
//! in turn, recursively unblocking further transactions.
//!
//! # Thread safety
//!
//! `DepWaitApplier` uses a `parking_lot::Mutex` for the dep-wait graph so it
//! can be shared across the coordinator thread and the replica handler thread.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ferrosa_common::accord::{Timestamp, TxnId};
use ferrosa_common::accord_deps::DepSet;
use ferrosa_storage::column_layout::{ColumnLayout, UnknownColumn};
use ferrosa_storage::write_set_spill::WriteSetSpill;
use ferrosa_storage::{Mutation, StorageEngine};
use parking_lot::Mutex;

use crate::accord::dep_wait::{DepWaitGraph, SlowSearchEdge, SlowSearchReporter};
use crate::row_layout::{LocalLayouts, Refusal};

// ---------------------------------------------------------------------------
// Stalled-apply reporting tunables
// ---------------------------------------------------------------------------

/// Default time a committed write-set may wait on this replica before
/// maintenance reports it as stalled.
///
/// The bound decides when to REPORT, never when to drop. It used to drop: the
/// write-set was released and its transaction left `Committed`, on the belief
/// that the coordinator would abandon the transaction. The coordinator returns
/// at quorum and does not send the Apply again, so the replica lost a committed
/// row and every later transaction on the key waited behind it (t_243e5110).
/// Must stay **strictly greater** than the coordinator's dependency-wait bound
/// ([`crate::accord::state_machine::DEFAULT_TXN_TIMEOUT`], 10 s) so an ordinary
/// wait is not reported.
///
/// Override with [`PARKED_APPLY_RECLAIM_ENV`].
pub const DEFAULT_PARKED_APPLY_RECLAIM_SECS: u64 = 60;

/// Environment override for [`DEFAULT_PARKED_APPLY_RECLAIM_SECS`], in seconds.
/// The name predates the change from dropping to reporting and is kept so
/// existing configurations still work.
pub const PARKED_APPLY_RECLAIM_ENV: &str = "FERROSA_ACCORD_PARKED_APPLY_RECLAIM_SECS";

/// Resolve the stalled-apply reporting bound from a raw env string.
///
/// A missing, empty, zero or malformed value falls back to the default (and
/// never panics at runtime). Zero is refused rather than clamped, matching the
/// sibling Accord bounds: it would report every park the instant it parked.
pub fn resolve_parked_apply_reclaim(raw: Option<&str>) -> Duration {
    let secs = raw
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .unwrap_or(DEFAULT_PARKED_APPLY_RECLAIM_SECS);
    Duration::from_secs(secs)
}

/// What this replica holds for the transaction a stalled backlog is queued on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootWriteSet {
    /// No write-set: its Apply never arrived here, or it is not decided yet.
    Missing,
    /// Storage refused the write-set, for this reason; it is retried.
    Refused(String),
    /// Held and waiting on a dependency.
    Waiting,
}

/// Committed write-sets that have waited on this replica past the bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StalledApplies {
    /// How many write-sets are past the bound.
    pub total: usize,
    /// How many of them wait for storage to accept them, not for a dependency.
    pub refused: usize,
    /// The one that has waited longest.
    pub oldest: TxnId,
    /// How long it has waited.
    pub waited: Duration,
    /// The transaction at the end of `oldest`'s chain of unapplied dependencies:
    /// once it applies, the chain drains.
    pub root: TxnId,
    /// What this replica holds for `root`.
    pub root_write_set: RootWriteSet,
}

/// A committed write-set this replica holds and has not applied yet.
struct ParkedApply {
    set: ParkedWriteSet,
    parked_at: Instant,
    /// Why storage refused it, when it waits for a retry and not a dependency.
    refused: Option<String>,
}

/// A parked write-set's payloads, held either resident or staged on disk.
///
/// The parked cost must not grow with the payload: a park whose dependency never
/// arrives is the OOM case, and it must be bounded by the configured buffer
/// rather than by how much was parked. So a write-set whose payloads reach the
/// staged floor is written to a [`WriteSetSpill`] and the park keeps only the
/// `Arc<WriteSetSpill>` plus the per-entry index and `t`; the bytes are read back
/// when the park resolves.
///
/// No dependency list is kept: the wait graph holds the one this park waits on,
/// and every entry of it has resolved by the time the payloads are used. A copy
/// per park grew with the length of the backlog (t_243e5110).
enum ParkedWriteSet {
    /// Small write-set (below the staging floor): the payloads stay resident,
    /// because a disk round-trip costs more than the bytes it would save.
    Resident(Vec<ParkedMutation>),
    /// Large write-set: payloads live in `spill`, addressed by `entries`. The
    /// `Arc<WriteSetSpill>` keeps the staging file AND its mapping alive for as
    /// long as the park can be needed, and frees both on its last drop.
    Staged {
        spill: Arc<WriteSetSpill>,
        entries: Vec<StagedMutation>,
    },
}

/// One payload that has to outlive the call it arrived in.
struct ParkedMutation {
    data: Vec<u8>,
    t: Timestamp,
}

/// One staged park entry: where its payload lives in the spill, and its `t`.
struct StagedMutation {
    index: usize,
    t: Timestamp,
}

impl ParkedWriteSet {
    /// Total payload bytes still resident for this park. Zero once staged.
    fn resident_payload_bytes(&self) -> usize {
        match self {
            Self::Resident(mutations) => mutations.iter().map(|m| m.data.len()).sum(),
            Self::Staged { .. } => 0,
        }
    }

    /// Payload bytes staged on disk for this park. Zero while resident.
    fn staged_spill_bytes(&self) -> u64 {
        match self {
            Self::Resident(_) => 0,
            Self::Staged { spill, .. } => spill.bytes(),
        }
    }

    /// Run `f` over the write-set's payloads. The set stays intact, so a refused
    /// apply can be tried again; staged payloads are borrowed from the spill's
    /// memory map.
    ///
    /// FAILS LOUD on a staged entry that cannot be read: never a silent empty
    /// apply, which would drop a committed write.
    fn with_views<T>(
        &self,
        txn_id: TxnId,
        f: impl FnOnce(&[MutationView<'_>]) -> Result<T, ApplyError>,
    ) -> Result<T, ApplyError> {
        match self {
            Self::Resident(mutations) => {
                let views: Vec<MutationView<'_>> = mutations
                    .iter()
                    .map(|m| MutationView {
                        data: &m.data,
                        t: m.t,
                        deps: &[],
                    })
                    .collect();
                f(&views)
            }
            Self::Staged { spill, entries } => {
                let views = entries
                    .iter()
                    .map(|entry| {
                        let data = spill.entry(entry.index).map_err(|err| {
                            ApplyError::from(ApplyErrorInfo {
                                txn_id,
                                reason: format!(
                                    "parked write-set read-back failed for staged entry {}: {err}",
                                    entry.index
                                ),
                            })
                        })?;
                        Ok(MutationView {
                            data,
                            t: entry.t,
                            deps: &[],
                        })
                    })
                    .collect::<Result<Vec<_>, ApplyError>>()?;
                f(&views)
            }
        }
    }
}

/// Borrowed views over owned mutations.
fn borrow_mutations(mutations: &[ApplyMutation]) -> Vec<MutationView<'_>> {
    mutations
        .iter()
        .map(|m| MutationView {
            data: &m.data,
            t: m.t,
            deps: &m.deps,
        })
        .collect()
}

/// Owned copies of borrowed payloads, for a write-set that must outlive its call.
fn own_mutations(mutations: &[MutationView<'_>]) -> Vec<ParkedMutation> {
    mutations
        .iter()
        .map(|m| ParkedMutation {
            data: m.data.to_vec(),
            t: m.t,
        })
        .collect()
}

/// The payloads of an owned write-set, moved out of it.
fn take_mutations(mutations: Vec<ApplyMutation>) -> Vec<ParkedMutation> {
    mutations
        .into_iter()
        .map(|m| ParkedMutation {
            data: m.data,
            t: m.t,
        })
        .collect()
}

/// Build the parked representation for `mutations`: staged on disk when the
/// total payload reaches `floor`, resident otherwise.
///
/// Staging DRAINS each payload into the spill as it writes, so the transient
/// peak residency is one payload, not the whole set.
fn build_parked_set(
    txn_id: TxnId,
    mutations: Vec<ParkedMutation>,
    floor: u64,
) -> Result<ParkedWriteSet, ApplyError> {
    let total: u64 = mutations.iter().map(|m| m.data.len() as u64).sum();
    if total < floor {
        return Ok(ParkedWriteSet::Resident(mutations));
    }
    let mut blobs: Vec<Vec<u8>> = Vec::with_capacity(mutations.len());
    let mut meta: Vec<Timestamp> = Vec::with_capacity(mutations.len());
    for m in mutations {
        blobs.push(m.data);
        meta.push(m.t);
    }
    let reservation = ferrosa_storage::write_set_spill::reserve_write_set_stage().map_err(|e| {
        ApplyError::from(crate::accord::apply::ApplyErrorInfo {
            txn_id,
            reason: format!("parked write-set staging setup failed: {e}"),
        })
    })?;
    let spill = WriteSetSpill::stage(reservation, &mut blobs).map_err(|e| {
        ApplyError::from(crate::accord::apply::ApplyErrorInfo {
            txn_id,
            reason: format!("parked write-set staging failed: {e}"),
        })
    })?;
    let entries = meta
        .into_iter()
        .enumerate()
        .map(|(index, t)| StagedMutation { index, t })
        .collect();
    Ok(ParkedWriteSet::Staged {
        spill: Arc::new(spill),
        entries,
    })
}

/// The union of every write-set entry's dependency set.
///
/// Dependencies are **Txn-level**: the dep-wait graph is keyed by `TxnId` (deps are a
/// property of the transaction, not of the key), so a multi-key write-set is gated by
/// the union of its entries' deps.
fn union_write_set_deps<'a, I: IntoIterator<Item = &'a TxnId>>(deps: I) -> DepSet {
    deps.into_iter().copied().collect()
}

/// Resident cost of the parked write-sets — the observability surface for the
/// OOM-relevant `pending` structure.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ParkedResidency {
    /// Number of parked write-sets.
    pub parks: usize,
    /// Payload bytes still resident across every park.
    pub resident_payload_bytes: usize,
    /// Payload bytes staged on disk behind a staged park (not resident).
    pub staged_spill_bytes: u64,
}

// ---------------------------------------------------------------------------
// StorageApplier trait — storage integration seam
// ---------------------------------------------------------------------------

/// Error applying a transaction to storage.
///
/// Boxed so the error is one pointer: every Accord apply returns
/// `Result<_, ApplyError>`, and the transaction id plus reason made it 56
/// bytes (forge task t_6e068600). Fields read through `Deref` to
/// [`ApplyErrorInfo`]; build one with `ApplyError::from(ApplyErrorInfo { .. })`.
#[derive(Clone)]
pub struct ApplyError(Box<ApplyErrorInfo>);

/// The payload of an [`ApplyError`].
#[derive(Debug, Clone)]
pub struct ApplyErrorInfo {
    pub txn_id: TxnId,
    pub reason: String,
}

impl From<ApplyErrorInfo> for ApplyError {
    fn from(info: ApplyErrorInfo) -> Self {
        Self(Box::new(info))
    }
}

impl std::ops::Deref for ApplyError {
    type Target = ApplyErrorInfo;

    fn deref(&self) -> &ApplyErrorInfo {
        &self.0
    }
}

impl std::fmt::Debug for ApplyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&*self.0, f)
    }
}

impl std::fmt::Display for ApplyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "apply failed for txn t0={}: {}",
            self.txn_id.0.time, self.reason
        )
    }
}

impl std::error::Error for ApplyError {}

/// The mutation to apply: raw bytes representing the serialized row write.
///
/// For Gap 5, this is an opaque byte vector. The production implementation
/// will decode it as a `(TableId, DecoratedKey, Row)` triple.
///
/// `data` is **owned** — but that is a property of the apply seam's *input
/// shape*, NOT a structural lifetime requirement.
///
/// A previous revision claimed a borrowed payload was impossible here. That claim
/// was wrong, and this doc supersedes it. The `'static` bound the blocking apply
/// task imposes (`handlers::on_state_machine`:
/// `F: FnOnce(&mut AccordStateMachine) -> R + Send + 'static`) constrains the
/// closure's **captures**, not the payload representation: an `Arc` IS `'static`,
/// so a closure can OWN the `Arc<WriteSetSpill>` and borrow the staging mapping
/// INSIDE its body. The dep-wait engine does exactly that — a large parked
/// write-set is held as an `Arc<WriteSetSpill>` plus per-entry indices
/// (`ParkedWriteSet::Staged`), never as resident payload bytes, so it is the Arc
/// (not an owned copy) that keeps the data alive past the coordinator's call. See
/// [`DepWaitApplier::parked_residency`].
///
/// ```no_run
/// use std::sync::Arc;
/// // An `Arc` is `'static`: a `'static` blocking task can OWN it and borrow its
/// // contents INSIDE the closure. Only a raw borrow of a stack-local cannot reach
/// // the seam — a staged `Arc<WriteSetSpill>` can.
/// let owned = vec![1u8, 2, 3];
/// let shared = Arc::new(owned);
/// let handle = std::thread::spawn(move || shared.len());
/// assert_eq!(handle.join().unwrap(), 3);
/// ```
///
/// `ApplyMutation` itself stays owned-bytes because it is the shape the
/// [`StorageApplier`] seam consumes (the applier decodes and writes each
/// payload), not because a borrow is impossible.
#[derive(Clone)]
pub struct ApplyMutation {
    /// Serialized mutation payload (table_id + key + row + etc).
    pub data: Vec<u8>,
    /// Agreed execution timestamp for this transaction.
    pub t: Timestamp,
    /// Dependency set (transactions that must be applied before this one).
    pub deps: Vec<TxnId>,
}

/// A BORROWED view of one mutation to apply — the counterpart of [`ApplyMutation`]
/// for a caller whose payload already lives in something that outlives the call.
///
/// The coordinator's own local apply is that caller: when its write-set is STAGED the
/// payloads are slices of a `WriteSetSpill`'s memory map, so the applier can be handed
/// the mapped bytes directly instead of an owned `Vec<u8>` materialized per entry. A
/// closure that OWNS the `Arc<WriteSetSpill>` is `'static`, so it satisfies the bound
/// `handlers::on_state_machine` imposes and borrows the mapping INSIDE its own body
/// (see `an_arc_owned_by_the_static_closure_lets_the_mapping_be_borrowed_inside`).
///
/// Ownership is still required where the bytes must OUTLIVE the call — parking the
/// write-set behind an unresolved dependency. That is exactly why [`ApplyMutation`]
/// keeps `data: Vec<u8>` and a large park is staged by `ParkedWriteSet`: the borrow
/// is used only on the path that persists now.
pub struct MutationView<'a> {
    /// Serialized mutation payload (table_id + key + row + etc), borrowed.
    pub data: &'a [u8],
    /// Agreed execution timestamp for this transaction.
    pub t: Timestamp,
    /// Dependency set (transactions that must be applied before this one). Empty
    /// where the set travels on its own ([`DepWaitApplier::try_apply_waiting_on`])
    /// and once every dependency has resolved: storage never reads it.
    pub deps: &'a [TxnId],
}

/// Storage integration seam: applies a committed mutation to local storage.
///
/// Implementations must:
/// 1. Write the mutation to the local `StorageEngine` at timestamp `t`.
/// 2. Be idempotent — re-applying the same `txn_id` at the same `t` is safe.
/// 3. Not block the calling thread on I/O indefinitely (async or fast sync).
pub trait StorageApplier: Send + Sync + 'static {
    /// Install the PostgreSQL MVCC version sink used by the PostgreSQL front
    /// end on this replica. Non-PostgreSQL appliers may leave the default no-op.
    fn register_postgres_mvcc_observer(
        &self,
        _observer: Arc<dyn ferrosa_storage::accord::PostgresMvccApplyObserver>,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Apply a committed mutation to local storage.
    ///
    /// Called after all dependency transactions have already been applied.
    /// The implementation must persist the write before returning `Ok(())`.
    fn apply(&self, txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError>;

    /// Apply ALL of a multi-key transaction's writes as a single atomic unit.
    ///
    /// A multi-key Accord transaction has one `txn_id` but one
    /// [`ApplyMutation`] per partition it writes. They must commit
    /// **all-or-nothing**: a failure on any key must persist none, so the
    /// transaction never tears at the replica storage seam (DATA-LOSS-CRITICAL —
    /// a partial apply that still marked the txn `Applied` would silently drop
    /// the failed key with no retry signal).
    ///
    /// The default implementation applies each mutation in turn via
    /// [`apply`](Self::apply) — adequate for test/no-op appliers, but **not**
    /// atomic. The production [`EngineStorageApplier`] overrides this to commit
    /// every partition through a single preflighted `apply_batch`.
    fn apply_writeset(
        &self,
        txn_id: TxnId,
        mutations: Vec<ApplyMutation>,
    ) -> Result<(), ApplyError> {
        for mutation in mutations {
            self.apply(txn_id, mutation)?;
        }
        Ok(())
    }

    /// Apply a write-set from BORROWED payloads, all-or-nothing.
    ///
    /// The borrowed twin of [`apply_writeset`](Self::apply_writeset): the payloads
    /// point into storage that outlives the call (a staged write-set's memory map), so
    /// an applier can decode them in place instead of copying each one into an owned
    /// [`ApplyMutation`]. The default implementation materializes owned mutations and
    /// delegates to [`apply_writeset`](Self::apply_writeset), so every existing applier
    /// keeps its behaviour unchanged; an applier whose decoder already takes `&[u8]`
    /// (the production [`EngineStorageApplier`]) overrides this to borrow.
    ///
    /// This is the seam contract the coordinator's own local apply relies on. It is
    /// runnable here — an applier handed a [`MutationView`] sees the CALLER's buffer,
    /// not a copy:
    ///
    /// ```
    /// use std::sync::Mutex;
    /// use ferrosa_cluster::accord::apply::{
    ///     ApplyError, ApplyMutation, MutationView, StorageApplier,
    /// };
    /// use ferrosa_common::accord::{Timestamp, TxnId};
    ///
    /// // Records the ADDRESS of every payload slice it is handed.
    /// struct AddressProbe(Mutex<Vec<usize>>);
    /// impl StorageApplier for AddressProbe {
    ///     fn apply(&self, _t: TxnId, _m: ApplyMutation) -> Result<(), ApplyError> {
    ///         unreachable!("write-sets go through the batch entry point")
    ///     }
    ///     fn apply_writeset_borrowed(
    ///         &self,
    ///         _t: TxnId,
    ///         mutations: &[MutationView<'_>],
    ///     ) -> Result<(), ApplyError> {
    ///         let mut seen = self.0.lock().unwrap();
    ///         for m in mutations {
    ///             seen.push(m.data.as_ptr() as usize);
    ///         }
    ///         Ok(())
    ///     }
    /// }
    ///
    /// let payload = vec![9u8; 4096];
    /// let probe = AddressProbe(Mutex::new(Vec::new()));
    /// let views = [MutationView {
    ///     data: payload.as_slice(),
    ///     t: Timestamp::new(0, 1, 1),
    ///     deps: &[],
    /// }];
    /// probe
    ///     .apply_writeset_borrowed(TxnId::new(1, Timestamp::new(0, 1, 1)), &views)
    ///     .unwrap();
    /// // The applier received the caller's OWN buffer, not a copy of it.
    /// assert_eq!(probe.0.lock().unwrap()[0], payload.as_ptr() as usize);
    /// ```
    ///
    /// The coordinator WIRING above this seam — that `apply_phase_within`'s staged
    /// self-apply really hands this entry point the spill's mapping — cannot be a doc
    /// example (it needs a live [`AccordCoordinatorDriver`](super::coordinator::AccordCoordinatorDriver),
    /// a real `AccordStateMachine`, a staged `WriteSetSpill`, and a full
    /// PreAccept/Accept/Commit/Apply round). It is pinned by the unit test
    /// `coordinator::tests::coordinator_local_apply_borrows_the_staged_write_set_not_a_copy`.
    fn apply_writeset_borrowed(
        &self,
        txn_id: TxnId,
        mutations: &[MutationView<'_>],
    ) -> Result<(), ApplyError> {
        let owned: Vec<ApplyMutation> = mutations
            .iter()
            .map(|mutation| ApplyMutation {
                data: mutation.data.to_vec(),
                t: mutation.t,
                deps: mutation.deps.to_vec(),
            })
            .collect();
        self.apply_writeset(txn_id, owned)
    }

    /// Why these writes cannot be stored until this node applies a schema change
    /// it has not applied yet (a table, or a column, the coordinator already
    /// has); `None` when the schema is not what stands in their way.
    ///
    /// Asked only after an apply failed, so the normal path never pays for it.
    fn awaiting_schema(&self, _mutations: &[MutationView<'_>]) -> Option<String> {
        None
    }

    /// Decode one write under this node's columns, as it is stored. An applier
    /// without a schema (tests) returns it as sent.
    fn decode_write(&self, data: &[u8], t: Timestamp) -> Result<Mutation, String> {
        let (storage_data, _) = ferrosa_storage::accord::decode_postgres_mvcc_mutation(data)?;
        Mutation::deserialize_from_rebinding_list_paths(storage_data, t).map_err(|e| e.to_string())
    }

    /// Forget the idempotency record of every transaction at or below `watermark`,
    /// returning how many records were dropped.
    ///
    /// The idempotency record exists so a replayed Apply of an already-applied
    /// transaction is a no-op (see [`EngineStorageApplier`]). A record may be
    /// dropped exactly when its transaction can no longer be replayed — when it
    /// is at or below the decided-transaction retention floor the state machine's
    /// maintenance prune advances ([`crate::accord::finalized`]). This seam is
    /// deliberately WATERMARK-driven, never a size cap: a cap would either drop a
    /// still-replayable record (⇒ silent double-apply) or fail to bound the set.
    ///
    /// The default implementation drops nothing — an applier that keeps no
    /// idempotency record has nothing to prune.
    fn prune_applied_below(&self, _watermark: Timestamp) -> usize {
        0
    }

    /// Resident byte footprint of this applier's idempotency record, for the
    /// maintenance memory check (0 when the applier keeps none).
    fn applied_footprint_bytes(&self) -> usize {
        0
    }
}

// ---------------------------------------------------------------------------
// StorageReader trait — linearizable read-at-t seam (symmetric to StorageApplier)
// ---------------------------------------------------------------------------

/// Error reading a row for the linearizable IF-condition read-vote.
#[derive(Debug, Clone)]
pub struct RowReadError {
    pub reason: String,
}

impl std::fmt::Display for RowReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "read-at-t failed: {}", self.reason)
    }
}

impl std::error::Error for RowReadError {}

/// Storage integration seam for the linearizable read-at-`t` that backs the
/// Accord IF-condition read-vote (Gap 4), symmetric to [`StorageApplier`].
///
/// A replica calls [`read_row_at`](StorageReader::read_row_at) during
/// `ReadVote` handling, **after** dep-wait has applied every dependency
/// `t' < t`. Because the apply seam re-stamps cells to the agreed `t` and every
/// conflicting earlier transaction is already Applied, the engine's current
/// state for the key is exactly the row state "as of `t`" — so reading the
/// live row is the linearizable read-at-`t`.
///
/// The returned bytes are a serialized single-row commit-log
/// [`Mutation`] (the same self-describing format the
/// applier consumes). `Ok(None)` means the row does not exist at `t`. Returning
/// the *raw* row — rather than a CQL-decoded value — keeps this seam in
/// `ferrosa-cluster` (which has no CQL schema): the coordinator, which owns the
/// table metadata, decodes and evaluates the predicate with the canonical
/// `eval_if_conditions`, so no divergent evaluator is forked.
pub trait StorageReader: Send + Sync + 'static {
    /// Read the current row for `(keyspace, table, key)` as of the agreed
    /// execution timestamp `t`.
    ///
    /// Returns the serialized single-partition [`Mutation`] bytes (decodable by
    /// the coordinator), followed by the columns its cells are numbered by, or `Ok(None)` if no live row exists at `t`.
    fn read_row_at(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError>;

    /// Read only the row at `clustering` of `(keyspace, table, key)` as of `t`.
    ///
    /// Returns the same single-partition [`Mutation`] encoding as
    /// [`Self::read_row_at`] holding just that row, or `Ok(None)` when the
    /// row is absent at `t`.
    fn read_clustering_row_at(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        clustering: &[u8],
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        match self.read_row_at(keyspace, table, key, t)? {
            None => Ok(None),
            Some(partition) => retain_clustering_row(&partition, clustering),
        }
    }

    /// This node's columns of `keyspace.table`, sent with a read-vote so every
    /// replica answers in them. `Ok(None)`: this reader has no schema (tests),
    /// and the vote carries none.
    fn column_layout(
        &self,
        _keyspace: &str,
        _table: &str,
    ) -> Result<Option<Arc<ColumnLayout>>, RowReadError> {
        Ok(None)
    }

    /// Dispatch a read-vote's [`RowRead`](crate::accord::RowRead). An
    /// implementation that has a schema must honour `read.layout`.
    fn read_for(
        &self,
        read: crate::accord::wire::RowRead<'_>,
        key: &[u8],
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        match read.clustering {
            None => self.read_row_at(read.keyspace, read.table, key, t),
            Some(clustering) => {
                self.read_clustering_row_at(read.keyspace, read.table, key, clustering, t)
            }
        }
    }
}

/// Keep only the row at `clustering` of an encoded single-partition read.
///
/// Returns `Ok(None)` when the partition holds no such row. The other fields,
/// including the zero `mutation_id`, are kept so equal row state still encodes
/// to equal bytes across replicas.
pub fn retain_clustering_row(
    partition: &[u8],
    clustering: &[u8],
) -> Result<Option<Vec<u8>>, RowReadError> {
    let mut mutation = Mutation::deserialize_from(partition).map_err(|e| RowReadError {
        reason: format!("decode partition read: {e}"),
    })?;
    mutation.rows.retain(|row| row.clustering == clustering);
    if mutation.rows.is_empty() {
        return Ok(None);
    }
    let mut buf = vec![0u8; mutation.serialized_size()];
    mutation.serialize_into(&mut buf);
    Ok(Some(buf))
}

// ---------------------------------------------------------------------------
// EngineStorageReader — real read-at-t via StorageEngine
// ---------------------------------------------------------------------------

/// Production [`StorageReader`] backed by the live [`StorageEngine`].
///
/// Reads the current partition for the key and, if any live row exists, returns
/// it serialized as a single-partition [`Mutation`] (keyspace/table/key/rows).
/// The read is the linearizable read-at-`t`: see [`StorageReader`] for why the
/// engine's current state equals the state as of `t` when called after dep-wait.
pub struct EngineStorageReader {
    engine: Arc<StorageEngine>,
}

impl EngineStorageReader {
    /// Create a reader backed by the live storage engine.
    pub fn new(engine: Arc<StorageEngine>) -> Self {
        Self { engine }
    }
}

impl StorageReader for EngineStorageReader {
    fn read_row_at(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        self.read_rows_at(keyspace, table, key, None, Numbering::Named, t)
    }

    fn read_clustering_row_at(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        clustering: &[u8],
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        self.read_rows_at(keyspace, table, key, Some(clustering), Numbering::Named, t)
    }

    fn column_layout(
        &self,
        keyspace: &str,
        table: &str,
    ) -> Result<Option<Arc<ColumnLayout>>, RowReadError> {
        self.engine
            .column_layout(&ferrosa_storage::TableId::new(keyspace, table))
            .map(Some)
            .map_err(|e| RowReadError {
                reason: format!("the columns of {keyspace}.{table}: {e}"),
            })
    }

    fn read_for(
        &self,
        read: crate::accord::wire::RowRead<'_>,
        key: &[u8],
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        self.read_rows_at(
            read.keyspace,
            read.table,
            key,
            read.clustering,
            read.layout.map_or(Numbering::Own, Numbering::AskedFor),
            t,
        )
    }
}

/// Which columns number the cells of an encoded read.
#[derive(Clone, Copy)]
enum Numbering<'a> {
    /// This node's, and the bytes name them. For a caller on this node.
    Named,
    /// This node's, unnamed: a voter asked by a coordinator that predates
    /// layouts and compares the votes of all replicas byte for byte.
    Own,
    /// The coordinator's, which it sent.
    AskedFor(&'a ColumnLayout),
}

impl EngineStorageReader {
    /// The live rows of the partition as of `t`, optionally only the row at
    /// `clustering`, encoded as a single-partition [`Mutation`] with its cells
    /// numbered as `numbering` says. A column the asked-for layout lacks is left out before the rows are judged live, as on a replica that has
    /// not applied its `ALTER` yet, so the two still answer alike.
    fn read_rows_at(
        &self,
        keyspace: &str,
        table: &str,
        key: &[u8],
        clustering: Option<&[u8]>,
        numbering: Numbering<'_>,
        t: Timestamp,
    ) -> Result<Option<Vec<u8>>, RowReadError> {
        use ferrosa_common::{DecoratedKey, PartitionKey};
        use ferrosa_storage::TableId;

        let table_id = TableId::new(keyspace, table);
        let decorated = DecoratedKey::new(PartitionKey::new(key.to_vec()));

        let failed = |e: String| RowReadError {
            reason: format!("engine read for {keyspace}.{table} failed: {e}"),
        };
        let read = || self.engine.read(&table_id, &decorated);
        let mut named = None;
        let partition = match numbering {
            Numbering::Own => read().map_err(|e| failed(e.to_string()))?,
            Numbering::Named => {
                let (partition, own) = self
                    .engine
                    .read_with_layout(&table_id, read)
                    .map_err(|e| failed(e.to_string()))?;
                named = Some(own);
                partition
            }
            Numbering::AskedFor(wanted) => {
                let (mut partition, own) = self
                    .engine
                    .read_with_layout(&table_id, read)
                    .map_err(|e| failed(e.to_string()))?;
                if let Some(partition) = &mut partition {
                    let omitted = crate::row_layout::mapping(Some(&own), Some(wanted))
                        .map_partition(partition, UnknownColumn::Omit)
                        .map_err(|e| failed(e.to_string()))?;
                    crate::row_layout::note_omitted(omitted);
                }
                partition
            }
        };

        Ok(partition.and_then(|partition| {
            encode_partition_at(
                keyspace,
                table,
                decorated,
                partition,
                clustering,
                named.as_deref(),
                t,
            )
        }))
    }
}

/// The live rows of `partition` as of `t`, optionally only the row at
/// `clustering`, encoded as a single-partition [`Mutation`]; `None` when no
/// row was live at `t`. Shared by the local reader and the replica reader a
/// non-replica coordinator uses (CL-92(b)), so both answer in one encoding.
/// `columns`, when given, follow the row and name what its cells are numbered
/// by ([`Mutation::deserialize_planned`]).
pub fn encode_partition_at(
    keyspace: &str,
    table: &str,
    decorated: ferrosa_common::DecoratedKey,
    partition: ferrosa_sstable::types::Partition,
    clustering: Option<&[u8]>,
    columns: Option<&ColumnLayout>,
    t: Timestamp,
) -> Option<Vec<u8>> {
    // Keep only cells written at or before the agreed `t` — the row state
    // "as of t". The bound is `t` in the cell-timestamp domain (micros, see
    // `accord_cell_timestamp`): compared raw, the nanosecond `t.time` sat
    // ~1000x above every cell and bounded nothing (t_277e2bf9).
    let cell_ts_bound = accord_cell_timestamp(t);
    let rows: smallvec::SmallVec<[Arc<ferrosa_sstable::types::Row>; 1]> = partition
        .rows
        .into_iter()
        .filter(|row| clustering.is_none_or(|ck| row.clustering == ck))
        .filter_map(|mut row| {
            // Copy on write only a shared row that actually loses a cell.
            if row
                .cells
                .iter()
                .any(|(_, cell)| cell.timestamp > cell_ts_bound)
            {
                Arc::make_mut(&mut row)
                    .cells
                    .retain(|(_, cell)| cell.timestamp <= cell_ts_bound);
            }
            // Drop a row that has no surviving live cell AND no live PK
            // liveness (it did not exist at `t`).
            let has_live_cell = row.cells.iter().any(|(_, c)| c.value.is_some());
            let has_pk_liveness = row.primary_key_liveness.has_timestamp()
                && row.primary_key_liveness.timestamp <= cell_ts_bound;
            if has_live_cell || has_pk_liveness {
                Some(row)
            } else {
                None
            }
        })
        .collect();

    if rows.is_empty() {
        return None;
    }

    // Serialize as a single-partition Mutation so the coordinator can decode
    // it with the same machinery it uses for the apply mutation.
    //
    // DETERMINISM: use the legacy-zero `mutation_id` (NOT a fresh UUID v4
    // from `Mutation::new`). Read-vote bytes are compared across replicas for
    // F+1 agreement; a per-instance random id would make identical row state
    // serialize to different bytes and break the agreement (hence
    // linearizability). The id is only a write-dedup marker, irrelevant to a
    // read snapshot.
    let cell_ts = accord_cell_timestamp(t);
    let mutation = Mutation {
        layout: None,
        mutation_id: [0u8; 16],
        keyspace: keyspace.into(),
        table: table.into(),
        key: decorated,
        rows,
        timestamp: cell_ts,
    };
    let mut buf = vec![0u8; mutation.serialized_size()];
    mutation.serialize_into(&mut buf);
    if let Some(columns) = columns {
        buf.extend_from_slice(columns.encoded());
    }
    Some(buf)
}

// ---------------------------------------------------------------------------
// NoopStorageApplier — used in tests and when storage is not wired
// ---------------------------------------------------------------------------

/// A `StorageApplier` that records apply calls without touching storage.
///
/// Used in unit tests and in the `AccordStateMachine` when a real storage
/// engine is not available (e.g. during protocol-only tests).
pub struct NoopStorageApplier {
    /// Log of (txn_id, t) pairs that were applied.
    applied: Mutex<Vec<(TxnId, Timestamp)>>,
    /// Log of (txn_id, mutation.data) — the actual payload each apply received.
    /// Recorded so tests can assert the cascade replays the REAL queued data
    /// (not an empty placeholder).
    payloads: Mutex<Vec<(TxnId, Vec<u8>)>>,
}

impl NoopStorageApplier {
    pub fn new() -> Self {
        Self {
            applied: Mutex::new(Vec::new()),
            payloads: Mutex::new(Vec::new()),
        }
    }

    /// Returns a copy of the apply log for test assertions.
    pub fn applied_log(&self) -> Vec<(TxnId, Timestamp)> {
        self.applied.lock().clone()
    }

    /// Returns true if the given txn_id has been applied.
    pub fn was_applied(&self, txn_id: &TxnId) -> bool {
        self.applied.lock().iter().any(|(id, _)| id == txn_id)
    }

    /// Number of apply calls received.
    pub fn apply_count(&self) -> usize {
        self.applied.lock().len()
    }

    /// The mutation payload the given txn was applied with (most recent), or
    /// `None` if it was never applied. Used to assert the dep-cascade replays
    /// the queued transaction's real data.
    pub fn applied_data(&self, txn_id: &TxnId) -> Option<Vec<u8>> {
        self.payloads
            .lock()
            .iter()
            .rev()
            .find(|(id, _)| id == txn_id)
            .map(|(_, d)| d.clone())
    }

    /// Drop every recorded apply at or below `watermark` from BOTH logs,
    /// returning how many apply records were dropped.
    ///
    /// Same watermark, same argument as
    /// [`EngineStorageApplier::prune_applied_below`]: a transaction past the
    /// decided-txn retention floor can no longer be replayed, so its record can
    /// never be consulted again. Both logs are append-only and were never pruned;
    /// the payload log holds a whole owned mutation per apply — the same
    /// materialization shape as the primary idempotency set, at a LARGER per-entry
    /// cost. They are pruned together so a surviving record always has its payload
    /// (an idempotent retry must still find the data it recorded).
    pub fn prune_applied_below(&self, watermark: Timestamp) -> usize {
        let dropped = {
            let mut applied = self.applied.lock();
            let before = applied.len();
            applied.retain(|(txn, _)| txn.0 > watermark);
            before - applied.len()
        };
        // Separate lock scope: never hold both logs at once (see `apply`).
        self.payloads.lock().retain(|(txn, _)| txn.0 > watermark);
        if dropped > 0 {
            tracing::info!(
                dropped,
                floor = ?watermark,
                "accord apply: pruned the noop applier's apply + payload logs"
            );
        }
        dropped
    }

    /// Resident byte footprint of both logs, for the memory gate.
    pub fn applied_footprint_bytes(&self) -> usize {
        let records = {
            let applied = self.applied.lock();
            applied.len() * std::mem::size_of::<(TxnId, Timestamp)>()
        };
        let payloads = {
            let payloads = self.payloads.lock();
            payloads
                .iter()
                .map(|(_, data)| std::mem::size_of::<(TxnId, Vec<u8>)>() + data.len())
                .sum::<usize>()
        };
        records + payloads
    }
}

impl Default for NoopStorageApplier {
    fn default() -> Self {
        Self::new()
    }
}

impl StorageApplier for NoopStorageApplier {
    fn apply(&self, txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError> {
        self.applied.lock().push((txn_id, mutation.t));
        self.payloads.lock().push((txn_id, mutation.data));
        Ok(())
    }

    /// Drop the logs the decided-transaction retention floor now covers — see
    /// [`NoopStorageApplier::prune_applied_below`].
    fn prune_applied_below(&self, watermark: Timestamp) -> usize {
        NoopStorageApplier::prune_applied_below(self, watermark)
    }

    /// See [`NoopStorageApplier::applied_footprint_bytes`].
    fn applied_footprint_bytes(&self) -> usize {
        NoopStorageApplier::applied_footprint_bytes(self)
    }
}

// ---------------------------------------------------------------------------
// EngineStorageApplier — real persistence via StorageEngine
// ---------------------------------------------------------------------------

/// Map an Accord-agreed [`Timestamp`] to the i64 cell timestamp used for
/// last-write-wins conflict resolution.
///
/// `t.time` is a hybrid-logical-clock value in **nanoseconds** since the epoch
/// (`HybridLogicalClock::now` uses `as_nanos()`); cell timestamps, which every
/// CQL write stamps and every read and merge compares, are **microseconds**
/// (`as_micros()`). Stored raw, an Accord cell sat ~1000x in the future and no
/// later plain write, UPDATE or DELETE could beat it (t_277e2bf9).
///
/// Truncating to micros keeps `t1 < t2 => cell_ts(t1) <= cell_ts(t2)`; two
/// transactions in the same microsecond tie, which is safe because Accord
/// applies conflicting transactions on a key in their agreed order, so the
/// stamp only arbitrates against writes outside the conflict set.
fn accord_cell_timestamp(t: Timestamp) -> i64 {
    i64::try_from(t.time / 1_000).unwrap_or(i64::MAX)
}

/// Every last-write-wins timestamp `row` carries: live and tombstone cell
/// stamps, primary-key liveness, and the row deletion marker.
fn row_timestamps(row: &ferrosa_sstable::types::Row) -> impl Iterator<Item = i64> + '_ {
    let liveness = row
        .primary_key_liveness
        .has_timestamp()
        .then_some(row.primary_key_liveness.timestamp);
    let deletion = (!row.deletion.is_live()).then_some(row.deletion.marked_for_delete_at);
    row.cells
        .iter()
        .map(|(_, cell)| cell.timestamp)
        .chain(liveness)
        .chain(deletion)
}

/// The order a write's own timestamps put its parts in, kept when the write is
/// moved to the agreed timestamp (t_caa4846c).
///
/// One statement writes more than one timestamp: a whole-value collection
/// write is a collection tombstone one microsecond BELOW its elements, so the
/// elements outlive the old value and not the other way round. Re-stamping
/// every part to the one agreed `cell_ts` tied the tombstone with the elements
/// it was written to sit under; a tie goes to the tombstone, so the COMMIT
/// answered success and the collection read back empty.
///
/// `distinct` holds the write's distinct timestamps, ascending. The highest
/// maps to `cell_ts` and each one below it to one microsecond less, so the
/// parts keep their order and their ties while the write as a whole moves to
/// the agreed stamp. A write with one timestamp, the common case, maps wholly
/// to `cell_ts`, as before. The spread below `cell_ts` is the count of
/// distinct timestamps less one, a few microseconds for any real statement.
struct WriteOrder<'a> {
    distinct: &'a [i64],
    cell_ts: i64,
}

impl WriteOrder<'_> {
    /// Collect `rows`' distinct timestamps into `scratch`, ascending.
    fn collect(rows: &[Arc<ferrosa_sstable::types::Row>], scratch: &mut Vec<i64>) {
        scratch.clear();
        scratch.extend(rows.iter().flat_map(|row| row_timestamps(row)));
        scratch.sort_unstable();
        scratch.dedup();
    }

    /// The agreed-time stamp for `original`, one of the collected timestamps.
    fn stamp(&self, original: i64) -> i64 {
        let rank = self.distinct.partition_point(|&ts| ts < original);
        debug_assert!(
            self.distinct.get(rank) == Some(&original),
            "every restamped timestamp was collected from the same rows"
        );
        let below = self.distinct.len().saturating_sub(1).saturating_sub(rank);
        self.cell_ts
            .saturating_sub(i64::try_from(below).unwrap_or(i64::MAX))
    }
}

/// Move every conflict-resolution timestamp carried by `row` to the agreed
/// time, keeping their order (see [`WriteOrder`]).
///
/// Touches only the last-write-wins timestamps (live + tombstone cell stamps,
/// primary-key liveness, row deletion marker) — never `ttl` or
/// `local_deletion_time`, which encode TTL/expiry semantics that are
/// independent of write ordering and must survive unchanged.
fn restamp_row(row: &mut ferrosa_sstable::types::Row, order: &WriteOrder<'_>) {
    for (_, cell) in &mut row.cells {
        cell.timestamp = order.stamp(cell.timestamp);
    }
    if row.primary_key_liveness.has_timestamp() {
        row.primary_key_liveness.timestamp = order.stamp(row.primary_key_liveness.timestamp);
    }
    if !row.deletion.is_live() {
        row.deletion.marked_for_delete_at = order.stamp(row.deletion.marked_for_delete_at);
    }
}

/// Production [`StorageApplier`] that durably persists a committed mutation to
/// the local [`StorageEngine`].
///
/// `ApplyMutation.data` is decoded as a self-describing commit-log
/// [`Mutation`], which carries the `(keyspace, table)` → `TableId`, the
/// [`DecoratedKey`](ferrosa_common::DecoratedKey), the row data, and the
/// write timestamp. Each row is written via [`StorageEngine::write`], which
/// appends to the commit log and the memtable (persist-before-return).
///
/// # Idempotency
///
/// Accord delivers `Apply` at-least-once, and recovery may re-drive it. The
/// applier records every `(txn_id, t)` it has applied and treats a repeat as a
/// no-op. This is required for correctness: cells are persisted at the agreed
/// `t` (see `accord_cell_timestamp`), so a re-applied old mutation re-uses
/// its *original* `t` and a naive re-write would resurrect a stale value over a
/// newer write to the same key (a lost-update hazard, since LWW cannot tell the
/// re-write apart from the first). Tracking applied transactions makes re-apply
/// a true no-op.
///
/// # Bound — pruned on a watermark, never a size cap
///
/// The record does not grow with the lifetime transaction count: entries at or
/// below the decided-transaction retention floor are dropped by
/// [`StorageApplier::prune_applied_below`], driven in lockstep with the state
/// machine's maintenance prune of the volatile `TxnState`s and the `finalized`
/// tombstones (see [`crate::accord::finalized`]). The floor is the instant past
/// which no Apply replay can arrive, so an entry below it can never be consulted
/// again: `AccordStateMachine::handle_apply_writeset_borrowed` returns *before*
/// this applier whenever the transaction has no live `TxnState` (applied and
/// pruned, or never registered), and a floored id cannot regain one (a late
/// PreAccept for it is refused). The footprint therefore tracks the live replay
/// window (≈ the last [`crate::accord::finalized::FINALIZED_RETENTION`]), not the
/// lifetime total.
///
/// # Last-write-wins vs the Accord total order
///
/// Cell timestamps are re-stamped to the agreed `t` at apply time, never the
/// coordinator's materialize-time wall clock — so LWW resolves against Accord's
/// agreed order even under coordinator clock skew.
pub struct EngineStorageApplier {
    engine: Arc<StorageEngine>,
    /// `(txn_id, partition-key, t.time)` triples already persisted — for
    /// idempotent re-apply. The **partition key** is part of the key so that the
    /// distinct writes of one multi-key transaction (same `txn_id` + same agreed
    /// `t`, different partition) are each tracked independently. Keying by
    /// `(txn_id, t)` alone would dedup writes 2..N of a transaction as spurious
    /// re-applies and silently drop them (DATA-LOSS).
    applied: Mutex<HashSet<(TxnId, Vec<u8>, u64)>>,
    postgres_mvcc_observers:
        parking_lot::RwLock<Vec<Arc<dyn ferrosa_storage::accord::PostgresMvccApplyObserver>>>,
}

impl EngineStorageApplier {
    /// Create an applier backed by the live storage engine.
    pub fn new(engine: Arc<StorageEngine>) -> Self {
        Self {
            engine,
            applied: Mutex::new(HashSet::new()),
            postgres_mvcc_observers: parking_lot::RwLock::new(Vec::new()),
        }
    }

    /// Number of distinct `(txn_id, t)` pairs persisted (for assertions/metrics).
    pub fn applied_count(&self) -> usize {
        self.applied.lock().len()
    }

    /// Drop every idempotency entry for a transaction at or below `watermark`,
    /// returning how many were dropped.
    ///
    /// `watermark` is the decided-transaction retention floor
    /// ([`crate::accord::finalized`]): the instant past which a transaction can
    /// no longer be replayed, so its `(txn_id, partition-key, t.time)` record can
    /// never be consulted again. The comparison is the SAME one the decided-txn
    /// record uses (`TxnId.0 <= floor`), so this set and the tombstones agree on
    /// exactly which ids are beyond replay. There is no size argument — a
    /// truncating cap would drop a still-replayable record (silent double-apply).
    pub fn prune_applied_below(&self, watermark: Timestamp) -> usize {
        let mut applied = self.applied.lock();
        let before = applied.len();
        applied.retain(|(txn, _, _)| txn.0 > watermark);
        let dropped = before - applied.len();
        if dropped > 0 {
            tracing::info!(
                dropped,
                floor = ?watermark,
                "accord apply: pruned applied idempotency entries below the replay floor"
            );
        }
        dropped
    }

    /// Resident byte footprint of the idempotency set: the per-entry fixed size
    /// plus the owned partition-key bytes. Used by the memory gate and the
    /// before/after measurement; the hash-table's slack is excluded.
    pub fn applied_footprint_bytes(&self) -> usize {
        let applied = self.applied.lock();
        let fixed = std::mem::size_of::<(TxnId, Vec<u8>, u64)>();
        applied.iter().map(|(_, key, _)| fixed + key.len()).sum()
    }

    /// Whether the set still holds the exact `(txn, key, t.time)` idempotency
    /// record — a VALUE probe for tests, so a prune is asserted on membership
    /// rather than on a total count alone.
    pub fn applied_contains(&self, txn: TxnId, key: &[u8], t_time: u64) -> bool {
        self.applied
            .lock()
            .iter()
            .any(|(t, k, time)| *t == txn && k.as_slice() == key && *time == t_time)
    }
}

impl StorageApplier for EngineStorageApplier {
    fn register_postgres_mvcc_observer(
        &self,
        observer: Arc<dyn ferrosa_storage::accord::PostgresMvccApplyObserver>,
    ) -> Result<(), String> {
        let mut observers = self.postgres_mvcc_observers.write();
        if !observers
            .iter()
            .any(|registered| Arc::ptr_eq(registered, &observer))
        {
            observers.push(observer);
        }
        Ok(())
    }

    fn apply(&self, txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError> {
        // The single-key apply is the degenerate one-entry writeset, so it
        // shares the exact persistence + idempotency path (atomic batch of one).
        self.apply_writeset(txn_id, vec![mutation])
    }

    /// Drop the idempotency records the decided-transaction retention floor now
    /// covers — see [`EngineStorageApplier::prune_applied_below`].
    fn prune_applied_below(&self, watermark: Timestamp) -> usize {
        EngineStorageApplier::prune_applied_below(self, watermark)
    }

    /// See [`EngineStorageApplier::applied_footprint_bytes`].
    fn applied_footprint_bytes(&self) -> usize {
        EngineStorageApplier::applied_footprint_bytes(self)
    }

    /// Apply every partition of a multi-key transaction **atomically**, decoding
    /// the write-set as it goes.
    ///
    /// # Residency contract
    ///
    /// Neither the encoded INPUT nor the DECODED output is held whole. The
    /// input is borrowed (`&[u8]` frames) and the decode copies only what it needs
    /// into owned rows, so nothing references an entry's `data` once it is decoded;
    /// and the decoded output is streamed into ONE atomic `write_atomic_batch`
    /// rather than accumulated as a `Vec<BatchOp>`. Pinning the input payloads, or
    /// materializing the whole decoded batch, is the RESIDENT term the COMMIT peak
    /// attributes to this path (~1.5 KB per decoded op; see
    /// `ferrosa-cluster/specs/fmea.md` CL-54).
    ///
    /// This contract is PROVEN by
    /// `tests/accord_apply_decode_residency.rs::apply_writeset_peak_stays_within_the_input_size`
    /// (the INPUT: a pinning control must sit ~a full input-size above the consuming
    /// path) and
    /// `::apply_writeset_borrowed_does_not_hold_the_decoded_batch_resident`
    /// (the OUTPUT: with the input held outside the window, a materializing decode
    /// must be separable from the streaming one). Each has a non-vacuous negative
    /// control — `a_retained_input_payload_trips_the_residency_guard` and
    /// `a_materialized_decoded_batch_trips_the_residency_guard` — that asserts the
    /// guard can fail, so neither passes blind.
    ///
    /// The per-PR gate carries the LOAD-INDEPENDENT half of that proof:
    /// `tests/accord_apply_decode_streaming_budget.rs` counts the entry-sized buffers
    /// live AT ONCE (an allocation count, not a byte watermark or a wall clock), so it
    /// cannot measure the runner, and asserts the apply holds at most one per input
    /// entry with a non-vacuous negative control. The resident-byte bounds above are
    /// ABSOLUTE, so they moved to nightly-fuzz.yml's `perf-regression` job; ci.yml
    /// excludes that whole binary (nextest `-E 'not binary(accord_apply_decode_residency)'`,
    /// plus its four test names in the cargo-test mirrors' `--skip` lists — a
    /// positional `--skip` matches the TEST name, never the binary name).
    ///
    /// The proof needs a real write-set and a real commit-log flush, so it costs
    /// seconds — which is why it lives in that integration test and NOT here. A
    /// doctest runs on *every* `cargo test --doc` and must stay in the millisecond
    /// range; the example below only pins the call's public shape and is
    /// `no_run`, so it compiles but never executes.
    ///
    /// ```no_run
    /// use ferrosa_cluster::accord::apply::{ApplyMutation, EngineStorageApplier, StorageApplier};
    /// use ferrosa_common::accord::{Timestamp, TxnId};
    ///
    /// # fn run(applier: &EngineStorageApplier, txn: TxnId, t: Timestamp, frames: Vec<Vec<u8>>) {
    /// // One already-framed apply mutation per partition the transaction wrote.
    /// let mutations: Vec<ApplyMutation> = frames
    ///     .into_iter()
    ///     .map(|data| ApplyMutation { data, t, deps: Vec::new() })
    ///     .collect();
    /// // Every partition commits through ONE atomic `apply_batch`.
    /// applier.apply_writeset(txn, mutations).unwrap();
    /// # }
    /// ```
    fn apply_writeset(
        &self,
        txn_id: TxnId,
        mutations: Vec<ApplyMutation>,
    ) -> Result<(), ApplyError> {
        // Borrow a view over the owned payloads and share the ONE decode-commit
        // body with the borrowed entry point (below), so the two shapes can never
        // drift.
        let views: Vec<MutationView<'_>> = mutations
            .iter()
            .map(|mutation| MutationView {
                data: &mutation.data,
                t: mutation.t,
                deps: &mutation.deps,
            })
            .collect();
        self.apply_writeset_views(txn_id, &views)
    }

    fn apply_writeset_borrowed(
        &self,
        txn_id: TxnId,
        mutations: &[MutationView<'_>],
    ) -> Result<(), ApplyError> {
        // A STAGED write-set reaches here: the payloads are slices of the spill's
        // memory map, decoded in place with no owned copy per entry.
        self.apply_writeset_views(txn_id, mutations)
    }

    fn awaiting_schema(&self, mutations: &[MutationView<'_>]) -> Option<String> {
        let mut layouts = LocalLayouts::default();
        mutations.iter().find_map(|view| {
            let (storage_data, _) =
                ferrosa_storage::accord::decode_postgres_mvcc_mutation(view.data).ok()?;
            match layouts.decode(&self.engine, storage_data, view.t) {
                Ok(_) | Err(Refusal::Decode(_)) => None,
                Err(e) => Some(e.to_string()),
            }
        })
    }

    fn decode_write(&self, data: &[u8], t: Timestamp) -> Result<Mutation, String> {
        let (storage_data, _) = ferrosa_storage::accord::decode_postgres_mvcc_mutation(data)?;
        LocalLayouts::default()
            .decode(&self.engine, storage_data, t)
            .map_err(|e| e.to_string())
    }
}

/// A [`ferrosa_storage::write_set_stage::WriteSetSource`] over a committed Accord
/// write-set's BORROWED payloads.
///
/// The storage layer's atomic batch visits its source more than once (preflight,
/// commit-log append, memtable apply, observer notify) and hands each mutation to
/// the visit callback **one at a time**. This source decodes and re-stamps exactly
/// ONE partition per visit and drops its decoded rows when the visit returns, so
/// the whole decoded write-set is never resident — the streaming replacement for
/// the `Vec<BatchOp>` the apply path used to build first (the largest single term
/// of the measured COMMIT peak; PG-ACC-03 / CL-54).
///
/// It borrows `mutations` and `survivors`; `write_atomic_batch` consumes it inside
/// one call, so no decoded payload outlives the apply.
struct AccordWriteSet<'s, 'v> {
    /// The write-set's partitions, in append order.
    mutations: &'s [MutationView<'v>],
    /// Indices into `mutations` the idempotency gate let through, ascending.
    survivors: &'s [usize],
    /// The columns the resolve pass renumbered each table's rows to.
    layouts: &'s LocalLayouts,
    /// Total rows across the surviving partitions. Read by `write_atomic_batch`
    /// only to decide the empty ⇒ no-op case, never as a capacity bound.
    op_count: usize,
}

impl ferrosa_storage::write_set_stage::WriteSetSource for AccordWriteSet<'_, '_> {
    fn mutation_count(&self) -> usize {
        self.op_count
    }

    fn for_each_mutation(
        &self,
        visit: &mut dyn FnMut(&Mutation) -> ferrosa_common::Result<()>,
    ) -> ferrosa_common::Result<()> {
        // One partition's distinct timestamps, reused across partitions: bounded
        // by the largest partition's timestamp count, never the write-set's.
        let mut distinct: Vec<i64> = Vec::new();
        for &index in self.survivors {
            let view = &self.mutations[index];
            // Decode + rebind exactly as the materializing path did, but for ONE
            // partition: the decoder borrows `view.data`, and nothing here holds
            // the decoded rows past the visits below.
            let (storage_data, _) =
                ferrosa_storage::accord::decode_postgres_mvcc_mutation(view.data)
                    .map_err(ferrosa_common::Error::InvalidData)?;
            let mut decoded = self
                .layouts
                .decode_again(storage_data, view.t)
                .map_err(|e| {
                    ferrosa_common::Error::InvalidData(format!(
                        "failed to decode apply mutation: {e}"
                    ))
                })?;
            // Re-stamp every cell to the Accord-agreed execution timestamp. The
            // coordinator stamps cells at materialize time with its own wall clock,
            // BEFORE consensus picks `t`; honoring that clock for LWW would let
            // coordinator skew invert the Accord total order. The agreed `t` — not
            // the wall clock — drives the last-write-wins cell timestamp.
            let cell_ts = accord_cell_timestamp(view.t);
            let keyspace = decoded.keyspace;
            let table = decoded.table;
            let key = decoded.key;
            let rows = std::mem::take(&mut decoded.rows);
            WriteOrder::collect(&rows, &mut distinct);
            let order = WriteOrder {
                distinct: &distinct,
                cell_ts,
            };
            // ONE op per row, the shape `BatchOp::Write` lowered to, so the
            // commit-log framing (one entry per row) stays byte-identical to the
            // path this replaces.
            for mut row in rows {
                // Freshly decoded, so this is the only handle: no copy.
                restamp_row(Arc::make_mut(&mut row), &order);
                let op = Mutation::from_names(
                    keyspace.as_str(),
                    table.as_str(),
                    key.clone(),
                    [row],
                    cell_ts,
                );
                visit(&op)?;
            }
        }
        Ok(())
    }
}

/// How often a transaction is renumbered again because an `ALTER` of one of its
/// tables landed between the resolve pass and the store. Each retry needs
/// another `ALTER`, and those are serialized, so more than one is already rare.
const SCHEMA_RACE_ATTEMPTS: usize = 5;

impl EngineStorageApplier {
    /// Store the surviving partitions as one atomic batch. Storage refuses the
    /// whole batch when a table's columns changed since `layouts` was read;
    /// nothing is stored then, so the same frames are renumbered to the new
    /// columns and stored again.
    fn store_survivors(
        &self,
        mutations: &[MutationView<'_>],
        survivors: &[usize],
        mut layouts: LocalLayouts,
        op_count: usize,
    ) -> Result<(), String> {
        let mut attempt = 1;
        loop {
            let stored = self.engine.write_committed_transaction(AccordWriteSet {
                mutations,
                survivors,
                layouts: &layouts,
                op_count,
            });
            match stored {
                Err(e)
                    if attempt < SCHEMA_RACE_ATTEMPTS
                        && matches!(e.kind(), ferrosa_common::ErrorKind::SchemaChanged { .. }) =>
                {
                    tracing::info!(%e, attempt, "accord apply: an ALTER landed first; renumbering");
                    layouts.reload(&self.engine).map_err(|e| e.to_string())?;
                    attempt += 1;
                }
                other => return other.map_err(|e| e.to_string()),
            }
        }
    }

    /// Decode + restamp every partition of a write-set and commit it atomically,
    /// driven from a BORROWED view of the payloads, **without materializing the
    /// decoded batch**.
    ///
    /// Both [`StorageApplier::apply_writeset`] (owned bytes moved in) and
    /// [`StorageApplier::apply_writeset_borrowed`] (a staged write-set's mapped
    /// slices) funnel here; neither pays a payload copy that this body does not
    /// need, because the decoder (`decode_postgres_mvcc_mutation` /
    /// `Mutation::deserialize_from_rebinding_list_paths`) already takes `&[u8]`.
    ///
    /// # Residency contract
    ///
    /// The decoded write-set is NEVER held whole. The resolve pass decodes each
    /// partition once, records only its small `(txn,key,t)` triple and view index,
    /// and drops its rows; the commit then streams the survivors through ONE
    /// atomic `write_atomic_batch`, which decodes one partition per visit. The
    /// earlier shape built a `Vec<BatchOp>` (one op per row, each with a
    /// keyspace/table/key clone and an owned restamped row) for the WHOLE write-set
    /// before committing — the single largest term of the measured COMMIT peak
    /// (+495 MiB over 329 873 ops, node1 at N=1 000 114). PROVEN per-PR by
    /// `tests/accord_apply_decode_streaming_budget.rs` — a live entry-sized buffer
    /// count that does not measure the machine — and nightly by the absolute
    /// resident-byte test
    /// `tests/accord_apply_decode_residency.rs::apply_writeset_borrowed_does_not_hold_the_decoded_batch_resident`,
    /// with `a_materialized_decoded_batch_trips_the_residency_guard` as the
    /// non-vacuous negative control.
    fn apply_writeset_views(
        &self,
        txn_id: TxnId,
        mutations: &[MutationView<'_>],
    ) -> Result<(), ApplyError> {
        // Resolve survivors (idempotency + MVCC metadata) WITHOUT materializing,
        // then commit every surviving op through ONE atomic `write_atomic_batch`
        // that preflights every target table BEFORE appending any commit-log
        // record — so either all surviving keys land durably or none do
        // (all-or-nothing; no partial / torn apply).
        let profile_apply = std::env::var_os("FERROSA_PG_COMMIT_PROFILE").is_some();
        if profile_apply {
            tracing::info!(
                phase = "apply_writeset.entry",
                mutations = mutations.len(),
                live_mib = ferrosa_common::mem_probe::live_mib(),
                "accord apply residency"
            );
        }
        // Pass 1 — RESOLVE, do NOT materialize. Decode each partition ONCE to
        // (a) pull out its PostgreSQL MVCC metadata envelope and (b) decide its
        // idempotency, recording ONLY the surviving view indices and their small
        // `(txn,key,t)` triples. Every decoded row set is dropped at the end of
        // its iteration, so this pass' residency is one mutation, never the whole
        // decoded write-set. The `Vec<BatchOp>` this replaces was the largest
        // single term of the measured COMMIT peak (+495 MiB over 329 873 ops on
        // node1 at N=1 000 114; see ferrosa-cluster/specs/fmea.md CL-54).
        let mut survivors: Vec<usize> = Vec::new();
        // A row whose column this node lacks is refused in this pass, before
        // anything is stored.
        let mut layouts = LocalLayouts::default();
        // The (txn,key,t) triples this call will newly persist — recorded only
        // AFTER the batch is durable, so a failed apply leaves them re-appliable.
        let mut newly_applied: Vec<(TxnId, Vec<u8>, u64)> = Vec::new();
        let mut postgres_mvcc_metadata: Vec<Vec<u8>> = Vec::new();
        // Total rows across the surviving partitions — the op count. Handed to
        // the storage batch so an all-zero-row writeset stays the true no-op it
        // was when it lowered to an empty `Vec<BatchOp>`.
        let mut op_count: usize = 0;
        let decode_started = profile_apply.then(std::time::Instant::now);

        // Capture what the post-loop steps need (the agreed stamp, the
        // all-one-timestamp invariant, and the count) BEFORE the resolve pass.
        let mutation_count = mutations.len();
        let apply_t = match mutations.first() {
            Some(first) => first.t,
            // No mutations is a no-op: nothing to preflight, nothing to apply.
            None => return Ok(()),
        };
        let mut_timestamps_uniform = mutations.iter().all(|mutation| mutation.t == apply_t);

        {
            // Snapshot the idempotency set under the lock to decide what to skip.
            let already = self.applied.lock();
            for (index, mutation) in mutations.iter().enumerate() {
                // Decode the self-describing commit-log mutation (one partition),
                // rebinding any Accord `list` append cell's path from the
                // coordinator-local wall clock to the agreed execution timestamp
                // `mutation.t` (t_68f226b5) so concurrent appends serialize in the
                // Accord order. Non-list cells are untouched. Fail loud on garbage.
                let (storage_data, metadata) =
                    ferrosa_storage::accord::decode_postgres_mvcc_mutation(mutation.data).map_err(
                        |reason| {
                            ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                                txn_id,
                                reason,
                            })
                        },
                    )?;
                if let Some(metadata) = metadata.filter(|metadata| !metadata.is_empty()) {
                    postgres_mvcc_metadata.push(metadata.to_vec());
                }
                let decoded = layouts
                    .decode(&self.engine, storage_data, mutation.t)
                    .map_err(|e| {
                        ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                            txn_id,
                            reason: format!("failed to decode apply mutation: {e}"),
                        })
                    })?;

                // Idempotency gate: an already-applied (txn,key,t) is a no-op.
                // Checked AFTER decode so the partition key is available — this is
                // what lets writes 2..N of one txn (same txn+t, different key)
                // each apply instead of being deduped as a re-apply.
                let part_key = decoded.key.key.as_bytes().to_vec();
                let idem = (txn_id, part_key, mutation.t.time);
                if already.contains(&idem) {
                    continue;
                }
                // Only the small (txn,key,t) triple and the view INDEX survive this
                // iteration; the decoded rows are dropped right here, so nothing
                // decoded accumulates across the write-set.
                op_count += decoded.rows.len();
                survivors.push(index);
                newly_applied.push(idem);
            }
        }

        // Every key was already durable — true no-op (the whole writeset was a
        // re-apply). Avoid an empty batch.
        if newly_applied.is_empty() {
            return Ok(());
        }

        // RAII leases cover validation, prepare, the complete atomic storage
        // batch and publication. Errors release every acquired lease.
        let mut postgres_lifecycle_leases = Vec::new();
        if !postgres_mvcc_metadata.is_empty() {
            let observers = self.postgres_mvcc_observers.read();
            if observers.is_empty() {
                return Err(ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                    txn_id,
                    reason: "PostgreSQL MVCC metadata has no registered apply observer".into(),
                }));
            }
            if !mut_timestamps_uniform {
                return Err(ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                    txn_id,
                    reason: "PostgreSQL MVCC writeset contains multiple Accord timestamps".into(),
                }));
            }
            for observer in observers.iter() {
                postgres_lifecycle_leases.push(
                    observer
                        .acquire_postgres_apply(&postgres_mvcc_metadata)
                        .map_err(|reason| {
                            ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                                txn_id,
                                reason,
                            })
                        })?,
                );
            }
            for observer in observers.iter() {
                observer
                    .prepare_postgres_apply(txn_id, apply_t, &postgres_mvcc_metadata)
                    .map_err(|reason| {
                        ApplyError::from(crate::accord::apply::ApplyErrorInfo { txn_id, reason })
                    })?;
            }
        }

        // Atomic commit of all surviving partitions. On any preflight/append
        // failure NONE of the ops are applied; propagated as `ApplyError`
        // (never fake success).
        let decode_ms = decode_started.map(|t| t.elapsed().as_millis() as u64);
        if profile_apply {
            tracing::info!(
                phase = "apply_writeset.decoded",
                ops = op_count,
                metadata_entries = postgres_mvcc_metadata.len(),
                live_mib = ferrosa_common::mem_probe::live_mib(),
                "accord apply residency"
            );
        }
        let apply_started = profile_apply.then(std::time::Instant::now);
        // ONE atomic call under ONE lock. The storage layer walks its source
        // (preflight, commit-log append, memtable apply, observer notify) and this
        // source decodes + re-stamps exactly ONE partition per visit, so the whole
        // decoded write-set is never resident — the `Vec<BatchOp>`/`Vec<Mutation>`
        // this replaces is gone, not merely consumed. Atomicity is unchanged: it is
        // still a single all-or-nothing batch, never split across calls.
        self.store_survivors(mutations, &survivors, layouts, op_count)
            .map_err(|reason| {
                ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                    txn_id,
                    reason: format!("storage apply_batch failed for writeset: {reason}"),
                })
            })?;
        if let Some(started) = apply_started {
            let metadata_kib: usize =
                postgres_mvcc_metadata.iter().map(Vec::len).sum::<usize>() / 1024;
            tracing::info!(
                mutations = mutation_count,
                decode_ms = decode_ms.unwrap_or(0),
                apply_batch_ms = started.elapsed().as_millis() as u64,
                metadata_kib,
                "accord apply_writeset attribution"
            );
        }

        if !postgres_mvcc_metadata.is_empty() {
            for observer in self.postgres_mvcc_observers.read().iter() {
                observer
                    .on_postgres_apply(txn_id, apply_t, &postgres_mvcc_metadata)
                    .map_err(|reason| {
                        ApplyError::from(crate::accord::apply::ApplyErrorInfo { txn_id, reason })
                    })?;
            }
        }

        // Record only after the batch is durable, so a mid-apply failure leaves
        // the txn re-appliable rather than falsely marked applied.
        let mut applied = self.applied.lock();
        for idem in newly_applied {
            applied.insert(idem);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// DepWaitApplier — orchestrates dep-wait + storage apply
// ---------------------------------------------------------------------------

/// Orchestrates the Accord apply phase.
///
/// Combines a [`DepWaitGraph`] (which tracks which transactions are ready)
/// with a [`StorageApplier`] (which writes to storage). When a transaction's
/// dependencies are all satisfied, it invokes the applier and propagates
/// the "applied" signal to any further waiters.
pub struct DepWaitApplier {
    graph: Mutex<DepWaitGraph>,
    applier: Arc<dyn StorageApplier>,
    /// The parked write-sets (one [`ParkedWriteSet`] per transaction), keyed by
    /// txn id. When the last dependency resolves, the cascade pulls the real
    /// write-set from here and applies **every** entry atomically — fixing both
    /// the empty-placeholder bug (queued txns re-applied with `data: vec![]`) and
    /// the multi-key drop (writes 2..N of a parked txn silently lost because only
    /// one was stored).
    ///
    /// A write-set stays here until it is applied, or finalized without a write:
    /// the transaction is committed and nothing sends its Apply again, so dropping
    /// it would lose the row. One storage refused also waits here, for
    /// [`Self::retry_refused`]. [`Self::stalled`] reports the ones that wait too
    /// long. A large
    /// parked write-set is STAGED on disk (see [`ParkedWriteSet`]), so the parked
    /// cost is a pointer plus indices rather than the payload bytes; without the
    /// spill a park whose dependency never arrives retains its whole write-set in
    /// RAM forever while the graph prunes its own bookkeeping.
    pending: Mutex<HashMap<TxnId, ParkedApply>>,
    /// How long a park may wait before [`Self::stalled`] reports it.
    /// Externalized: [`PARKED_APPLY_RECLAIM_ENV`], default
    /// [`DEFAULT_PARKED_APPLY_RECLAIM_SECS`].
    stall_bound: Duration,
    /// Payload bytes at or above which a PARKED write-set is staged on disk
    /// instead of retained resident. Externalized tunable
    /// (`FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES`, default
    /// [`WriteSetSpill::should_stage`]'s floor), read once here; never a cap —
    /// a larger write-set is staged, not refused.
    park_spill_floor_bytes: u64,
    /// Edge-reports dependency registrations whose cycle search exceeds the
    /// configured bound (`FERROSA_ACCORD_WAIT_SEARCH_WARN_EDGES`), so a stuck
    /// apply thread names itself in the log (t_41fc23b5).
    slow_search: Mutex<SlowSearchReporter>,
}

impl DepWaitApplier {
    pub fn new(applier: Arc<dyn StorageApplier>) -> Self {
        Self {
            graph: Mutex::new(DepWaitGraph::new()),
            applier,
            pending: Mutex::new(HashMap::new()),
            stall_bound: resolve_parked_apply_reclaim(
                std::env::var(PARKED_APPLY_RECLAIM_ENV).ok().as_deref(),
            ),
            park_spill_floor_bytes: ferrosa_storage::write_set_stage::resolve_spill_threshold(
                std::env::var(ferrosa_storage::write_set_stage::WRITE_SET_SPILL_THRESHOLD_ENV)
                    .ok()
                    .as_deref(),
            ),
            slow_search: Mutex::new(SlowSearchReporter::new(
                crate::accord::dep_wait::wait_search_warn_edges_or_panic(),
            )),
        }
    }

    /// Override the slow-registration reporting bound (edges examined). The
    /// externalized tunable is `FERROSA_ACCORD_WAIT_SEARCH_WARN_EDGES`; this
    /// builder exists so the edge reporting is testable without process env.
    pub fn with_wait_search_warn_edges(mut self, edges: u64) -> Self {
        self.slow_search = Mutex::new(SlowSearchReporter::new(edges));
        self
    }

    /// Override the payload-bytes floor at or above which a parked write-set is
    /// staged on disk instead of retained resident.
    ///
    /// The externalized tunable is
    /// `FERROSA_WRITE_SET_SPILL_THRESHOLD_BYTES`; this builder exists so the
    /// residency bound is testable without mutating process env. Never a cap.
    pub fn with_park_spill_floor(mut self, bytes: u64) -> Self {
        self.park_spill_floor_bytes = bytes;
        self
    }

    /// Resident cost of the parked write-sets. Observability for the OOM-relevant
    /// `pending` structure: `resident_payload_bytes` must stay bounded by the
    /// configured staging buffer, not grow with the parked payload.
    pub fn parked_residency(&self) -> ParkedResidency {
        let pending = self.pending.lock();
        let mut residency = ParkedResidency::default();
        for park in pending.values() {
            residency.parks += 1;
            residency.resident_payload_bytes += park.set.resident_payload_bytes();
            residency.staged_spill_bytes += park.set.staged_spill_bytes();
        }
        residency
    }

    /// Install the PostgreSQL MVCC observer on the storage applier that this
    /// replica actually uses for Accord Apply.
    /// Prune the dep-wait graph's `applied`/`aborted` sets. Test-only: production
    /// prunes the graph from its maintenance loop.
    #[cfg(test)]
    pub fn prune_graph_for_test(&self, max_age: std::time::Duration) -> usize {
        self.graph.lock().prune(max_age)
    }

    /// Hold a whole write-set until it can be applied: behind its unresolved
    /// dependencies, or, with `refused`, until storage accepts it. A large
    /// write-set is staged on disk so the resident cost is a pointer plus indices,
    /// never the payload. A repeated Apply keeps the original waiting time.
    fn park(
        &self,
        txn_id: TxnId,
        mutations: Vec<ParkedMutation>,
        refused: Option<String>,
    ) -> Result<(), ApplyError> {
        let set = build_parked_set(txn_id, mutations, self.park_spill_floor_bytes)?;
        let mut pending = self.pending.lock();
        let parked_at = pending
            .get(&txn_id)
            .map_or_else(Instant::now, |held| held.parked_at);
        pending.insert(
            txn_id,
            ParkedApply {
                set,
                parked_at,
                refused,
            },
        );
        Ok(())
    }

    /// Keep a write-set storage refused, for [`Self::retry_refused`]. The
    /// transaction is committed and its Apply is not sent again, so this replica
    /// holds the only copy that can still reach its storage.
    fn hold_refused(&self, txn_id: TxnId, mutations: Vec<ParkedMutation>, error: &ApplyError) {
        match self.park(txn_id, mutations, Some(error.reason.clone())) {
            Ok(()) => tracing::error!(
                %error,
                txn = txn_id.0.time,
                "accord apply: storage refused a committed write-set; it is kept and retried \
                 (reported once per transaction)"
            ),
            Err(stage_error) => tracing::error!(
                %error,
                %stage_error,
                txn = txn_id.0.time,
                "accord apply: storage refused a committed write-set and it could not be staged \
                 for a retry; this replica is missing the write until a repair"
            ),
        }
    }

    /// The transactions whose write-sets wait for storage to accept them, oldest
    /// first.
    pub fn refused_txns(&self) -> Vec<TxnId> {
        let mut refused: Vec<TxnId> = self
            .pending
            .lock()
            .iter()
            .filter(|(_, park)| park.refused.is_some())
            .map(|(txn_id, _)| *txn_id)
            .collect();
        refused.sort_unstable();
        refused
    }

    /// Try the refused write-sets of `txns` again, in order, with everything each
    /// one unblocks. Stops at the first one storage still refuses: the next would
    /// most likely meet the same refusal, and the next pass starts there again.
    ///
    /// Returns what [`Self::notify_applied`] does.
    pub fn retry_refused(&self, txns: &[TxnId]) -> Vec<(TxnId, Vec<u8>)> {
        let mut applied = Vec::new();
        for txn_id in txns {
            // A no-write finalize may have ended it since the caller listed it.
            let held = self
                .pending
                .lock()
                .get(txn_id)
                .is_some_and(|park| park.refused.is_some());
            if !held {
                continue;
            }
            let before = applied.len();
            applied.extend(self.apply_unblocked(VecDeque::from([*txn_id])));
            if applied.len() == before {
                break;
            }
        }
        applied
    }

    /// Describe the committed write-sets that have waited at least `max_age`, and
    /// the transaction the oldest one is ultimately queued on. `None` when
    /// nothing has waited that long.
    ///
    /// The root is what tells the causes of a stall apart: a root with no
    /// write-set never received its Apply, a refused one names the storage error.
    pub fn stalled(&self, max_age: Duration) -> Option<StalledApplies> {
        let now = Instant::now();
        let (total, refused, oldest, waited, parks) = {
            let pending = self.pending.lock();
            let mut total = 0usize;
            let mut refused = 0usize;
            let mut oldest: Option<(Instant, TxnId)> = None;
            for (txn_id, park) in pending.iter() {
                if now.duration_since(park.parked_at) < max_age {
                    continue;
                }
                total += 1;
                refused += usize::from(park.refused.is_some());
                let candidate = (park.parked_at, *txn_id);
                oldest = Some(oldest.map_or(candidate, |best| best.min(candidate)));
            }
            let (parked_at, oldest) = oldest?;
            let waited = now.duration_since(parked_at);
            (total, refused, oldest, waited, pending.len())
        };
        let root = self.root_dependency_of(oldest, parks);
        let root_write_set = match self.pending.lock().get(&root) {
            None => RootWriteSet::Missing,
            Some(park) => match &park.refused {
                Some(reason) => RootWriteSet::Refused(reason.clone()),
                None => RootWriteSet::Waiting,
            },
        };
        Some(StalledApplies {
            total,
            refused,
            oldest,
            waited,
            root,
            root_write_set,
        })
    }

    /// Follow the earliest unapplied dependency from `txn_id` until one waits on
    /// nothing. The wait graph is acyclic, so the walk ends; `max_hops` bounds it
    /// all the same.
    fn root_dependency_of(&self, txn_id: TxnId, max_hops: usize) -> TxnId {
        let graph = self.graph.lock();
        let mut root = txn_id;
        for _ in 0..=max_hops {
            match graph.earliest_dep_of(&root) {
                Some(dep) => root = dep,
                None => break,
            }
        }
        root
    }

    /// [`Self::stalled`] with this applier's configured bound (from
    /// [`PARKED_APPLY_RECLAIM_ENV`], resolved once in [`Self::new`]).
    pub fn stalled_default(&self) -> Option<StalledApplies> {
        self.stalled(self.stall_bound)
    }

    /// How long a write-set may wait before it is reported as stalled.
    pub fn stall_bound(&self) -> Duration {
        self.stall_bound
    }

    /// Number of write-sets currently parked (test-only).
    #[cfg(test)]
    pub fn parked_count_for_test(&self) -> usize {
        self.pending.lock().len()
    }

    /// Number of transactions the graph currently believes are applied.
    #[cfg(test)]
    pub fn applied_count_for_test(&self) -> usize {
        self.graph.lock().applied_count()
    }

    pub fn register_postgres_mvcc_observer(
        &self,
        observer: Arc<dyn ferrosa_storage::accord::PostgresMvccApplyObserver>,
    ) -> Result<(), String> {
        self.applier.register_postgres_mvcc_observer(observer)
    }

    /// Forget the inner applier's idempotency records for every transaction at or
    /// below `watermark` — the decided-transaction retention floor the state
    /// machine's maintenance prune advances (see
    /// [`StorageApplier::prune_applied_below`]). Delegated so the state machine,
    /// which holds this engine, can drive the prune in lockstep with its own.
    pub fn prune_applied_below(&self, watermark: Timestamp) -> usize {
        self.applier.prune_applied_below(watermark)
    }

    /// Resident byte footprint of the inner applier's idempotency record (see
    /// [`StorageApplier::applied_footprint_bytes`]).
    pub fn applied_footprint_bytes(&self) -> usize {
        self.applier.applied_footprint_bytes()
    }

    /// Forget the dep-wait graph's `applied`/`aborted` record of the given
    /// transactions by exact id — see [`DepWaitGraph::forget`]. Called in lockstep
    /// with the state machine's applied-txn prune so the graph's own bookkeeping
    /// is bounded by the same state watermark (its `prune(max_age)` had no
    /// production caller, so these sets grew for the life of the process).
    pub fn forget_graph_applied(&self, txns: &[TxnId]) -> usize {
        self.graph.lock().forget(txns)
    }

    /// Attempt to apply a committed transaction.
    ///
    /// If all dependencies in `deps` are already applied, calls `applier.apply`
    /// immediately and propagates the "applied" signal through the graph,
    /// transitively waking any parked waiters this resolves.
    ///
    /// If any dependencies are not yet applied, registers this transaction as
    /// a waiter and returns an empty `Vec`. The transaction will be applied
    /// automatically when the last dependency calls
    /// [`notify_applied`](Self::notify_applied) or [`try_apply`](Self::try_apply).
    ///
    /// Returns the `(txn_id, mutation_data)` of every transaction that was
    /// **actually persisted** by this call, in apply order — the primary first,
    /// then each cascade-woken waiter. The caller (the Accord state machine) uses
    /// this list to advance exactly those transactions to `Applied` and fire
    /// their post-apply bookkeeping (protocol-log marker, conflict-index GC,
    /// dep-wait wake). An **empty** `Vec` means the transaction parked behind an
    /// unapplied dependency and must NOT be marked applied.
    pub fn try_apply(
        &self,
        txn_id: TxnId,
        mutation: ApplyMutation,
    ) -> Result<Vec<(TxnId, Vec<u8>)>, ApplyError> {
        // The single-key path is the degenerate one-entry write-set; delegating
        // keeps it byte-identical with the multi-key path.
        self.try_apply_writeset(txn_id, vec![mutation])
    }

    /// Register this transaction's waits on every dependency that has not applied on
    /// this replica yet, as ONE graph step with ONE cycle search.
    ///
    /// Returns `Some(added)` when at least one dependency is unresolved, so the
    /// caller must PARK the write-set rather than apply it; `added` is exactly the
    /// edges this call registered, so a failed park rolls back those and no more.
    /// A cycle among parked transactions is never silently dropped: the state
    /// machine waives dependencies that execute after the waiter, so a cycle here
    /// means an ordering invariant broke — refuse the apply loudly. The graph has
    /// already rolled back exactly the edges this call added; the waits an earlier,
    /// admitted registration made stay, so its parked write-set still wakes.
    fn register_waits_or_refuse(
        &self,
        txn_id: TxnId,
        deps: &DepSet,
    ) -> Result<Option<Vec<TxnId>>, ApplyError> {
        let started = Instant::now();
        let (outcome, parked_total) = {
            let mut graph = self.graph.lock();
            let outcome = graph.register_waits(txn_id, deps);
            (outcome, graph.waiting_count())
        };
        let work = match &outcome {
            Ok(registration) => registration.work,
            Err(_) => 0,
        };
        self.report_search_cost(txn_id, deps.len(), work, parked_total, started);
        match outcome {
            Ok(registration) if registration.waiting => Ok(Some(registration.added)),
            Ok(_) => Ok(None),
            Err(error) => {
                tracing::error!(
                    txn = txn_id.0.time,
                    dep_count = deps.len(),
                    %error,
                    "accord apply: dependency cycle among parked transactions — refusing the apply"
                );
                Err(ApplyError::from(crate::accord::apply::ApplyErrorInfo {
                    txn_id,
                    reason: error.to_string(),
                }))
            }
        }
    }

    /// Edge-report a registration's search cost against the configured bound:
    /// one WARN when registrations start exceeding it (naming the transaction,
    /// its dependency count, the work, the parked backlog and the time spent under
    /// the graph lock), one INFO when they come back under it.
    fn report_search_cost(
        &self,
        txn_id: TxnId,
        dep_count: usize,
        work: u64,
        parked_total: usize,
        started: Instant,
    ) {
        let Some(edge) = self.slow_search.lock().observe(work) else {
            return;
        };
        match edge {
            SlowSearchEdge::Started { work } => tracing::warn!(
                txn = txn_id.0.time,
                dep_count,
                work,
                parked_total,
                elapsed_us = started.elapsed().as_micros() as u64,
                "accord apply: dependency registration is slow — its cycle search examined more \
                 edges than FERROSA_ACCORD_WAIT_SEARCH_WARN_EDGES; reported once per episode"
            ),
            SlowSearchEdge::Recovered {
                slow_registrations,
                worst_work,
            } => tracing::info!(
                slow_registrations,
                worst_work,
                parked_total,
                "accord apply: dependency registrations are back under the slow-search bound"
            ),
        }
    }

    /// Attempt to apply a committed **multi-key** transaction: its full
    /// write-set (one [`ApplyMutation`] per partition), parked and applied as a
    /// unit so writes 2..N are never dropped.
    ///
    /// Dependencies are **txn-level** (the dep-wait graph stays keyed by
    /// `TxnId`), so the union of every entry's `deps` gates the whole write-set.
    /// If all deps are already applied, the entire write-set is applied
    /// atomically now (via [`StorageApplier::apply_writeset`]) and the cascade
    /// runs; otherwise the whole write-set parks and an empty `Vec` is returned.
    ///
    /// Returns one `(txn_id, data)` entry **per applied write** — a multi-key
    /// txn yields N entries with the same `txn_id` — in apply order (this txn's
    /// writes first, then each cascade-woken waiter's). The state machine dedups
    /// by `txn_id` for once-per-txn `Applied` bookkeeping.
    pub fn try_apply_writeset(
        &self,
        txn_id: TxnId,
        mutations: Vec<ApplyMutation>,
    ) -> Result<Vec<(TxnId, Vec<u8>)>, ApplyError> {
        // Txn-level deps: the union across every write in the set (the graph is
        // TxnId-keyed; deps are a property of the transaction, not the key).
        let deps = union_write_set_deps(mutations.iter().flat_map(|m| m.deps.iter()));

        if let Some(added) = self.register_waits_or_refuse(txn_id, &deps)? {
            // Park the WHOLE write-set so the cascade replays every key's REAL
            // data when the last dependency resolves — not an empty placeholder,
            // and not just the first key.
            if let Err(e) = self.park(txn_id, take_mutations(mutations), None) {
                // Staging the parked payloads failed: fail loud and roll back
                // exactly the waits this call registered, so the apply can be
                // retried rather than the write silently dropped.
                self.graph.lock().unregister_waits(txn_id, &added);
                return Err(e);
            }
            return Ok(Vec::new());
        }

        // All deps satisfied — apply the whole write-set atomically now, then
        // cascade to any waiters this resolves.
        let outcome = self
            .applier
            .apply_writeset_borrowed(txn_id, &borrow_mutations(&mutations));
        if let Err(error) = outcome {
            self.hold_refused(txn_id, take_mutations(mutations), &error);
            return Err(error);
        }
        self.forget_held(&txn_id);
        let mut applied: Vec<(TxnId, Vec<u8>)> = mutations
            .into_iter()
            .map(|mutation| (txn_id, mutation.data))
            .collect();
        applied.extend(self.cascade(txn_id));
        Ok(applied)
    }

    /// Attempt to apply a committed write-set whose payloads are **borrowed**.
    ///
    /// The borrowed twin of [`Self::try_apply_writeset`], for a caller that already
    /// holds the bytes in something that outlives the call — the coordinator's own
    /// local apply, whose STAGED write-set lives in a `WriteSetSpill` memory map. On
    /// the path that persists now the payloads are decoded in place, so no owned
    /// `Vec<u8>` is materialized per entry. The PARK path is the one place the bytes
    /// must outlive the call, so the write-set is materialized there — and a large
    /// set is staged straight to disk by `build_parked_set`, not held resident.
    ///
    /// Returns the same `(txn_id, data)` shape as [`Self::try_apply_writeset`], but
    /// with ONE entry for the transaction itself: the applier persists *every* key
    /// (`apply_writeset_borrowed` is all-or-nothing), and the state machine's
    /// `bookkeep_applied_dedup` keeps only the FIRST same-txn entry — which is exactly
    /// what the owned path's N-entry report reduces to. Reporting N entries would copy
    /// every payload for a report that is discarded.
    pub fn try_apply_writeset_borrowed(
        &self,
        txn_id: TxnId,
        mutations: &[MutationView<'_>],
    ) -> Result<Vec<(TxnId, Vec<u8>)>, ApplyError> {
        let deps = union_write_set_deps(mutations.iter().flat_map(|m| m.deps.iter()));
        self.try_apply_waiting_on(txn_id, &deps, mutations)
    }

    /// [`Self::try_apply_writeset_borrowed`] for a caller that holds the
    /// transaction's dependency set itself, and not a copy in every view.
    ///
    /// The set is shared, not copied, when the write-set parks: the state machine
    /// passes the one in its `TxnState`, so a stalled transaction's dependencies
    /// are held once.
    pub fn try_apply_waiting_on(
        &self,
        txn_id: TxnId,
        deps: &DepSet,
        mutations: &[MutationView<'_>],
    ) -> Result<Vec<(TxnId, Vec<u8>)>, ApplyError> {
        if let Some(added) = self.register_waits_or_refuse(txn_id, deps)? {
            // Park the WHOLE write-set: the parked representation must outlive this
            // call, so the borrowed payloads are materialized here (a large set spills
            // to disk in `build_parked_set`).
            // This includes one whose columns this node has not learned yet. Nothing
            // sends it again, so refusing it here would lose it; if the schema is
            // still missing when the cascade reaches it, storage refuses it then
            // and `retry_refused` offers it until the schema arrives (CL-109).
            if let Err(e) = self.park(txn_id, own_mutations(mutations), None) {
                self.graph.lock().unregister_waits(txn_id, &added);
                return Err(e);
            }
            return Ok(Vec::new());
        }

        // Every key of the write-set is persisted atomically, decoded in place.
        if let Err(error) = self.applier.apply_writeset_borrowed(txn_id, mutations) {
            self.hold_refused(txn_id, own_mutations(mutations), &error);
            return Err(error);
        }
        self.forget_held(&txn_id);
        let mut applied: Vec<(TxnId, Vec<u8>)> = Vec::new();
        if let Some(first) = mutations.first() {
            applied.push((txn_id, first.data.to_vec()));
        }
        applied.extend(self.cascade(txn_id));
        Ok(applied)
    }

    /// Drop the write-set held for a transaction that needs none any more: it
    /// applied through another call, or was finalized without a write.
    fn forget_held(&self, txn_id: &TxnId) {
        self.pending.lock().remove(txn_id);
    }

    /// Take back a park made for a transaction that had already applied: its Apply
    /// was delivered twice, and the first copy was released while the second was
    /// outside the state lock. Whatever waited on it was woken by the first.
    pub fn discard_park(&self, txn_id: TxnId) {
        self.graph.lock().clear_waits(txn_id);
        self.forget_held(&txn_id);
    }

    /// Mark `just_applied` as applied and apply — in dependency order — every
    /// transaction whose *last* remaining dependency this resolves, using each
    /// waiter's parked mutation (its real data). Cascades transitively, since a
    /// woken waiter may itself unblock further waiters.
    ///
    /// Returns the `(txn_id, mutation_data)` of every waiter that was actually
    /// persisted, in apply order — so the caller can advance exactly those to
    /// `Applied`. A waiter whose apply *fails* is kept for
    /// [`Self::retry_refused`] and is NOT in the returned list (fail loud; its
    /// dependents stay parked).
    fn cascade(&self, just_applied: TxnId) -> Vec<(TxnId, Vec<u8>)> {
        let queue: VecDeque<TxnId> = self
            .graph
            .lock()
            .mark_applied(just_applied)
            .into_iter()
            .collect();
        self.apply_unblocked(queue)
    }

    /// The transactions parked waiting on `dep`.
    pub fn waiters_on(&self, dep: &TxnId) -> Vec<TxnId> {
        self.graph.lock().waiters_of(dep)
    }

    /// The dependencies `waiter` is still parked on (empty when it is not parked).
    pub fn parked_deps_of(&self, waiter: &TxnId) -> Vec<TxnId> {
        self.graph.lock().deps_of(waiter).unwrap_or_default()
    }

    /// Release `waiter` from its wait on `dep`, which executes after it and so
    /// must not hold it up (an Accord transaction waits only for dependencies
    /// that execute BEFORE it). If that was its last wait, its parked write-set is
    /// applied now and the cascade runs.
    ///
    /// Returns the `(txn_id, mutation_data)` of every transaction persisted, as
    /// [`Self::notify_applied`] does; empty when `waiter` still waits on others.
    pub fn waive_dependency(&self, waiter: TxnId, dep: TxnId) -> Vec<(TxnId, Vec<u8>)> {
        let unblocked = self.graph.lock().waive(waiter, dep);
        if !unblocked {
            return Vec::new();
        }
        self.apply_unblocked(VecDeque::from([waiter]))
    }

    /// Apply every transaction in `queue` (each now has no unresolved
    /// dependency), then everything its application unblocks, in dependency
    /// order. See [`Self::cascade`] for the return value and failure handling.
    fn apply_unblocked(&self, mut queue: VecDeque<TxnId>) -> Vec<(TxnId, Vec<u8>)> {
        let mut applied: Vec<(TxnId, Vec<u8>)> = Vec::new();
        while let Some(waiter) = queue.pop_front() {
            // Pull the waiter's parked write-set (stored when it parked in
            // `try_apply_writeset`). If absent — e.g. a no-write finalize that
            // parked nothing — there is nothing to persist; still mark it applied
            // so its own waiters proceed.
            let held = self.pending.lock().remove(&waiter);
            if let Some(mut parked) = held {
                let outcome = parked.set.with_views(waiter, |views| {
                    self.applier.apply_writeset_borrowed(waiter, views)?;
                    Ok(views
                        .iter()
                        .map(|view| (waiter, view.data.to_vec()))
                        .collect::<Vec<_>>())
                });
                match outcome {
                    // Report every key of the waiter's write-set, in order.
                    Ok(writes) => applied.extend(writes),
                    Err(error) => {
                        // The write-set did not persist (atomically, so NO key
                        // landed). Keep it for the next retry, and do not cascade
                        // past it: its dependents must not commit on a lost write.
                        if parked.refused.is_none() {
                            tracing::error!(
                                %error,
                                txn = waiter.0.time,
                                "accord dep-cascade: storage refused a parked write-set; it is \
                                 kept and retried (reported once per transaction)"
                            );
                        }
                        parked.refused = Some(error.reason.clone());
                        self.pending.lock().insert(waiter, parked);
                        continue;
                    }
                }
            }
            for woken in self.graph.lock().mark_applied(waiter) {
                queue.push_back(woken);
            }
        }
        applied
    }

    /// Notify the applier that `txn_id` has been applied externally.
    ///
    /// Called when a dependency transaction reaches `Applied` without a local
    /// row write (a no-write LWT finalize) or when a remote coordinator
    /// acknowledges its apply (via `ApplyOK`). Unblocks any waiting transactions
    /// and returns the `(txn_id, mutation_data)` of every waiter that was
    /// actually persisted as a result, in apply order (see the `cascade` helper).
    pub fn notify_applied(&self, txn_id: TxnId) -> Vec<(TxnId, Vec<u8>)> {
        // Mark the externally-applied dependency and apply any waiters it
        // unblocks, using their real parked mutations (see `cascade`).
        self.forget_held(&txn_id);
        self.cascade(txn_id)
    }

    /// Check if a transaction has been applied.
    pub fn is_applied(&self, txn_id: &TxnId) -> bool {
        self.graph.lock().is_applied(txn_id)
    }

    /// Cumulative dependency-cycle search work (edges examined) since this
    /// engine was built — see [`DepWaitGraph::cycle_search_work`].
    pub fn cycle_search_work(&self) -> u64 {
        self.graph.lock().cycle_search_work()
    }

    /// Number of transactions currently waiting on dependencies.
    pub fn waiting_count(&self) -> usize {
        self.graph.lock().waiting_count()
    }

    /// Access to the storage applier (for test assertions).
    pub fn applier(&self) -> &Arc<dyn StorageApplier> {
        &self.applier
    }
}

// ===========================================================================
// CdcPublishingApplier — publish CommittedToCluster CDC on durable apply
// ===========================================================================

/// Decorates a [`StorageApplier`] to publish a `CommittedToCluster` CDC event
/// after a successful durable apply, so live CQL `SUBSCRIBE ... ON COMMITTED`
/// (and the Arrow Flight endpoint) receive Accord-committed writes. No-op when
/// no committed-stream subscriber is attached. The inner applier's fail-loud
/// contract is preserved — the event is published only after `inner.apply`
/// returns `Ok`.
pub struct CdcPublishingApplier {
    inner: Arc<dyn StorageApplier>,
    cdc: Arc<ferrosa_cdc::CdcBus>,
}

impl CdcPublishingApplier {
    pub fn new(inner: Arc<dyn StorageApplier>, cdc: Arc<ferrosa_cdc::CdcBus>) -> Self {
        Self { inner, cdc }
    }
}

impl CdcPublishingApplier {
    /// Build the `CommittedToCluster` CDC event, or `None` when no subscriber is
    /// listening. Decode failures are returned so a committed write is never
    /// silently omitted from a requested CDC stream.
    fn committed_event(
        &self,
        mutation: &ApplyMutation,
    ) -> Result<Option<ferrosa_cdc::CdcEvent>, String> {
        if !self
            .cdc
            .has_subscribers(ferrosa_cdc::CdcStream::CommittedToCluster)
        {
            return Ok(None);
        }
        // Rebind list paths to the agreed `t` so the CDC event mirrors the
        // durably-applied rows (not the coordinator-clock paths), matching
        // `EngineStorageApplier::apply_writeset`.
        // Under this node's columns: a subscriber reads the event with them.
        let m = self
            .inner
            .decode_write(&mutation.data, mutation.t)
            .map_err(|error| format!("decode applied mutation for CDC: {error}"))?;
        // `m` is a freshly-decoded local used only to build the event, so its
        // fields are MOVED in rather than cloned — the row set in particular is
        // the whole payload of the event.
        Ok(Some(ferrosa_cdc::CdcEvent {
            stream: ferrosa_cdc::CdcStream::CommittedToCluster,
            keyspace: m.keyspace.into(),
            table: m.table.into(),
            key: m.key,
            rows: m.rows.into_vec(),
            timestamp: m.timestamp,
            accord_ts: Some(mutation.t),
            mutation_id: m.mutation_id,
        }))
    }
}

impl StorageApplier for CdcPublishingApplier {
    fn awaiting_schema(&self, mutations: &[MutationView<'_>]) -> Option<String> {
        self.inner.awaiting_schema(mutations)
    }

    fn decode_write(&self, data: &[u8], t: Timestamp) -> Result<Mutation, String> {
        self.inner.decode_write(data, t)
    }

    fn register_postgres_mvcc_observer(
        &self,
        observer: Arc<dyn ferrosa_storage::accord::PostgresMvccApplyObserver>,
    ) -> Result<(), String> {
        self.inner.register_postgres_mvcc_observer(observer)
    }

    fn apply(&self, txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError> {
        // Build the CDC event before `mutation` is consumed, and only if a
        // committed-stream subscriber is actually listening.
        let event = self.committed_event(&mutation).map_err(|reason| {
            ApplyError::from(crate::accord::apply::ApplyErrorInfo { txn_id, reason })
        })?;
        self.inner.apply(txn_id, mutation)?;
        if let Some(ev) = event {
            self.cdc.publish(ev);
        }
        Ok(())
    }

    fn apply_writeset(
        &self,
        txn_id: TxnId,
        mutations: Vec<ApplyMutation>,
    ) -> Result<(), ApplyError> {
        // Build every event up front, then route the writeset through the inner
        // applier's ATOMIC `apply_writeset` (NOT the per-key default loop, which
        // would forfeit cross-key atomicity). Publish only after the durable
        // apply returns Ok, preserving the inner fail-loud contract.
        let events: Vec<ferrosa_cdc::CdcEvent> = mutations
            .iter()
            .map(|mutation| {
                self.committed_event(mutation).map_err(|reason| {
                    ApplyError::from(crate::accord::apply::ApplyErrorInfo { txn_id, reason })
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|events| events.into_iter().flatten().collect())?;
        self.inner.apply_writeset(txn_id, mutations)?;
        for ev in events {
            self.cdc.publish(ev);
        }
        Ok(())
    }
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
#[path = "dep_wait_cost_tests.rs"]
mod dep_wait_cost_tests;

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use ferrosa_common::accord::Timestamp;

    fn ts(micros: u64) -> Timestamp {
        Timestamp::synthetic(micros)
    }

    fn txn_id(node: u64, micros: u64) -> TxnId {
        TxnId::new(node, ts(micros))
    }

    fn mutation(deps: Vec<TxnId>) -> ApplyMutation {
        ApplyMutation {
            data: b"mutation-data".to_vec(),
            t: ts(1000),
            deps,
        }
    }

    // -----------------------------------------------------------------------
    // Test 1: No deps — applies immediately
    // -----------------------------------------------------------------------

    #[test]
    fn apply_no_deps_immediate() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let txn = txn_id(1, 1000);
        let result = applier.try_apply(txn, mutation(vec![])).unwrap();

        assert_eq!(
            result.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![txn],
            "transaction with no deps must apply immediately and be reported"
        );
        assert!(
            noop.was_applied(&txn),
            "noop applier must record the application"
        );
        assert_eq!(noop.apply_count(), 1);
    }

    // A dependency cycle among parked transactions was swallowed
    // (`let _ = register_wait`): the edge was dropped, so the second transaction
    // either applied ahead of its dependency or parked with nothing to wake it.
    #[test]
    fn a_dependency_cycle_refuses_the_apply_and_leaves_no_half_registered_waits() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());
        let (first, second, other) = (txn_id(1, 1000), txn_id(2, 1001), txn_id(3, 1002));

        assert!(applier
            .try_apply(first, mutation(vec![second]))
            .unwrap()
            .is_empty());
        let refused = applier
            .try_apply(second, mutation(vec![other, first]))
            .expect_err("a cycle must be refused, not swallowed");

        assert_eq!(refused.txn_id, second);
        assert!(
            applier.waiters_on(&other).is_empty(),
            "the refused transaction must not stay registered on its other dependencies"
        );
        assert_eq!(noop.apply_count(), 0);
    }

    // -----------------------------------------------------------------------
    // Test 2: Dep already applied — applies immediately
    // -----------------------------------------------------------------------

    #[test]
    fn apply_dep_already_applied_immediate() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let dep = txn_id(1, 500);
        let txn = txn_id(2, 1000);

        // Mark dep applied first.
        applier.graph.lock().mark_applied(dep);

        // Now apply txn that depends on dep.
        let result = applier
            .try_apply(
                txn,
                ApplyMutation {
                    data: b"data".to_vec(),
                    t: ts(1000),
                    deps: vec![dep],
                },
            )
            .unwrap();

        assert!(
            !result.is_empty(),
            "transaction with already-applied dep must apply immediately"
        );
        assert!(noop.was_applied(&txn));
    }

    // -----------------------------------------------------------------------
    // Test 3: Pending dep — returns false (queued), woken by notify_applied
    // -----------------------------------------------------------------------

    #[test]
    fn apply_pending_dep_queued_then_woken() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let dep = txn_id(1, 500);
        let txn = txn_id(2, 1000);

        // Try to apply txn that depends on dep (which is not yet applied).
        let result = applier
            .try_apply(
                txn,
                ApplyMutation {
                    data: b"data".to_vec(),
                    t: ts(1000),
                    deps: vec![dep],
                },
            )
            .unwrap();

        assert!(
            result.is_empty(),
            "transaction with pending dep must be queued (empty applied list)"
        );
        assert!(
            !noop.was_applied(&txn),
            "txn must not be applied while dep is pending"
        );

        // Dep becomes available — notify the applier. The woken waiter is
        // returned so the caller can advance it to Applied.
        let woken = applier.notify_applied(dep);
        assert_eq!(
            woken.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![txn],
            "notify_applied must report the cascaded waiter"
        );

        // Txn should now be applied (woken from the dep-wait graph).
        // The waiter should have been called via cascade in notify_applied.
        assert_eq!(noop.apply_count(), 1, "cascade must apply the waiter");
    }

    // -----------------------------------------------------------------------
    // Regression (t_cb5180f9): the dep cascade must replay a queued waiter
    // with its REAL parked mutation, not an empty `data: vec![]` placeholder
    // (which silently dropped the waiter's write).
    // -----------------------------------------------------------------------

    #[test]
    fn cascade_replays_queued_mutation_real_data() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let a = txn_id(1, 500);
        let b = txn_id(2, 1000);

        // B depends on A (not yet applied) → B parks.
        let queued = applier
            .try_apply(
                b,
                ApplyMutation {
                    data: b"write-from-B".to_vec(),
                    t: ts(1000),
                    deps: vec![a],
                },
            )
            .unwrap();
        assert!(queued.is_empty(), "B must be queued behind A");
        assert!(!noop.was_applied(&b));

        // A applies (no deps) → cascade wakes B. The returned list reports A
        // then B in dependency order.
        let applied = applier
            .try_apply(
                a,
                ApplyMutation {
                    data: b"write-from-A".to_vec(),
                    t: ts(500),
                    deps: vec![],
                },
            )
            .unwrap();
        assert_eq!(
            applied.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            vec![a, b],
            "A applies immediately then cascades to B, in dependency order"
        );

        assert!(
            noop.was_applied(&b),
            "cascade must apply the queued waiter B"
        );
        assert_eq!(
            noop.applied_data(&b).as_deref(),
            Some(b"write-from-B".as_slice()),
            "B must be re-applied with its REAL parked mutation, not data: vec![]",
        );
        assert_eq!(
            noop.applied_data(&a).as_deref(),
            Some(b"write-from-A".as_slice())
        );
    }

    #[test]
    fn cascade_is_transitive_with_real_data() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());
        let (a, b, c) = (txn_id(1, 100), txn_id(2, 200), txn_id(3, 300));

        // Queue C (waits on B) and B (waits on A); both park.
        assert!(applier
            .try_apply(
                c,
                ApplyMutation {
                    data: b"C".to_vec(),
                    t: ts(300),
                    deps: vec![b]
                }
            )
            .unwrap()
            .is_empty());
        assert!(applier
            .try_apply(
                b,
                ApplyMutation {
                    data: b"B".to_vec(),
                    t: ts(200),
                    deps: vec![a]
                }
            )
            .unwrap()
            .is_empty());
        // A applies → B unblocks → C unblocks, each with its own data, reported
        // in transitive dependency order.
        assert_eq!(
            applier
                .try_apply(
                    a,
                    ApplyMutation {
                        data: b"A".to_vec(),
                        t: ts(100),
                        deps: vec![]
                    }
                )
                .unwrap()
                .iter()
                .map(|(id, _)| *id)
                .collect::<Vec<_>>(),
            vec![a, b, c],
        );

        assert_eq!(noop.applied_data(&a).as_deref(), Some(b"A".as_slice()));
        assert_eq!(noop.applied_data(&b).as_deref(), Some(b"B".as_slice()));
        assert_eq!(noop.applied_data(&c).as_deref(), Some(b"C".as_slice()));
    }

    // -----------------------------------------------------------------------
    // Multi-key (writeset) — DATA-LOSS-CRITICAL: a txn with N partition writes
    // must park ALL N and apply ALL N on resolve. The bug being fixed dropped
    // writes 2..N (the engine was keyed by txn only, so they collided/vanished).
    // -----------------------------------------------------------------------

    #[test]
    fn writeset_no_deps_applies_every_key_immediately() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let txn = txn_id(1, 1000);
        let writes = vec![
            ApplyMutation {
                data: b"key1-write".to_vec(),
                t: ts(1000),
                deps: vec![],
            },
            ApplyMutation {
                data: b"key2-write".to_vec(),
                t: ts(1000),
                deps: vec![],
            },
        ];

        let applied = applier.try_apply_writeset(txn, writes).unwrap();
        // Both writes of the SAME txn must be reported (same TxnId, distinct data).
        assert_eq!(applied.len(), 2, "every key of the txn must apply");
        assert!(applied.iter().all(|(id, _)| *id == txn));
        assert_eq!(noop.apply_count(), 2, "BOTH writes must reach the applier");
        let datas: Vec<Vec<u8>> = applied.into_iter().map(|(_, d)| d).collect();
        assert!(datas.contains(&b"key1-write".to_vec()));
        assert!(datas.contains(&b"key2-write".to_vec()));
    }

    #[test]
    fn writeset_parked_behind_dep_applies_all_keys_on_resolve() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let dep = txn_id(1, 500);
        let txn = txn_id(2, 1000);

        // Two-key write-set for `txn`, both blocked behind the unapplied `dep`.
        let writes = vec![
            ApplyMutation {
                data: b"key1-write".to_vec(),
                t: ts(1000),
                deps: vec![dep],
            },
            ApplyMutation {
                data: b"key2-write".to_vec(),
                t: ts(1000),
                deps: vec![dep],
            },
        ];
        let queued = applier.try_apply_writeset(txn, writes).unwrap();
        assert!(
            queued.is_empty(),
            "the whole multi-key txn must park behind dep"
        );
        assert_eq!(noop.apply_count(), 0, "nothing applies while parked");

        // dep resolves → the cascade must replay BOTH parked writes (today: 1).
        let woken = applier.notify_applied(dep);
        let woken_ids: Vec<_> = woken.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            woken_ids,
            vec![txn, txn],
            "BOTH writes of the multi-key txn must apply on resolve — not just the first"
        );
        assert_eq!(noop.apply_count(), 2);
        let datas: Vec<Vec<u8>> = woken.into_iter().map(|(_, d)| d).collect();
        assert!(
            datas.contains(&b"key1-write".to_vec()) && datas.contains(&b"key2-write".to_vec()),
            "the cascade must replay each key's REAL parked data"
        );
    }

    #[test]
    fn try_apply_is_single_key_writeset_delegation() {
        // The single-key path must stay behaviorally identical: one entry in,
        // one entry out, applied once.
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());
        let txn = txn_id(1, 1000);
        let applied = applier.try_apply(txn, mutation(vec![])).unwrap();
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0].0, txn);
        assert_eq!(noop.apply_count(), 1);
    }

    // -----------------------------------------------------------------------
    // Test 4: is_applied reflects state
    // -----------------------------------------------------------------------

    #[test]
    fn is_applied_tracks_state() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let txn = txn_id(1, 1000);
        assert!(!applier.is_applied(&txn), "not yet applied");

        applier.try_apply(txn, mutation(vec![])).unwrap();
        assert!(applier.is_applied(&txn), "applied after try_apply");
    }

    // -----------------------------------------------------------------------
    // Test 5: F+1 apply prerequisite — two txns on same key must order by t
    // -----------------------------------------------------------------------

    #[test]
    fn apply_ordering_by_timestamp() {
        // Two transactions on the same key. txn_b depends on txn_a.
        // Both must apply in order: txn_a first, then txn_b.
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());

        let txn_a = txn_id(1, 1000);
        let txn_b = txn_id(2, 2000);

        // Apply txn_a first (no deps).
        applier.try_apply(txn_a, mutation(vec![])).unwrap();
        assert!(noop.was_applied(&txn_a));

        // Apply txn_b (depends on txn_a which is already applied).
        let result = applier
            .try_apply(
                txn_b,
                ApplyMutation {
                    data: b"b-data".to_vec(),
                    t: ts(2000),
                    deps: vec![txn_a],
                },
            )
            .unwrap();
        assert!(
            !result.is_empty(),
            "txn_b must apply immediately (dep already applied)"
        );
        assert!(noop.was_applied(&txn_b));

        // Verify apply log order.
        let log = noop.applied_log();
        assert_eq!(log.len(), 2);
        let log_a_pos = log.iter().position(|(id, _)| id == &txn_a).unwrap();
        let log_b_pos = log.iter().position(|(id, _)| id == &txn_b).unwrap();
        assert!(
            log_a_pos < log_b_pos,
            "txn_a must be applied before txn_b in the log"
        );
    }

    // =======================================================================
    // BDD scenarios — the multi-key data-loss narrative, Given/When/Then.
    // =======================================================================

    /// A `StorageApplier` recording every applied `(txn.time, data)` in global
    /// apply order, so property tests can assert exactly-once + dependency order.
    struct RecordingApplier {
        seq: Mutex<Vec<(u64, Vec<u8>)>>,
    }

    impl RecordingApplier {
        fn new() -> Self {
            Self {
                seq: Mutex::new(Vec::new()),
            }
        }
        fn order(&self) -> Vec<(u64, Vec<u8>)> {
            self.seq.lock().clone()
        }
    }

    impl StorageApplier for RecordingApplier {
        fn apply(&self, txn_id: TxnId, mutation: ApplyMutation) -> Result<(), ApplyError> {
            self.seq.lock().push((txn_id.0.time, mutation.data));
            Ok(())
        }
    }

    #[test]
    fn bdd_multikey_txn_parked_behind_dependency_loses_no_write() {
        // GIVEN a two-key transaction B that depends on a not-yet-applied A,
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());
        let a = txn_id(1, 100);
        let b = txn_id(2, 200);
        let b_writes = vec![
            ApplyMutation {
                data: b"B/key1".to_vec(),
                t: ts(200),
                deps: vec![a],
            },
            ApplyMutation {
                data: b"B/key2".to_vec(),
                t: ts(200),
                deps: vec![a],
            },
        ];

        // WHEN B is driven before A (so B parks), then A applies,
        let parked = applier.try_apply_writeset(b, b_writes).unwrap();
        assert!(parked.is_empty(), "B parks behind A");
        let woken = applier
            .try_apply(
                a,
                ApplyMutation {
                    data: b"A/key".to_vec(),
                    t: ts(100),
                    deps: vec![],
                },
            )
            .unwrap();

        // THEN A and BOTH of B's keys are applied — no write is lost.
        let ids: Vec<TxnId> = woken.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            ids,
            vec![a, b, b],
            "A applies, then both of B's writes cascade"
        );
        assert_eq!(noop.apply_count(), 3);
    }

    // =======================================================================
    // Stalled applies — reported past the bound, never dropped.
    // =======================================================================

    fn one_write(data: &[u8], micros: u64, deps: Vec<TxnId>) -> Vec<ApplyMutation> {
        vec![ApplyMutation {
            data: data.to_vec(),
            t: ts(micros),
            deps,
        }]
    }

    /// A park past the bound is reported with the transaction its chain is queued
    /// on, and still applies EVERY key when that transaction does. It used to be
    /// dropped, which lost a committed write (t_243e5110).
    #[test]
    fn a_park_past_the_bound_names_its_root_and_still_applies_every_key() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());
        let (root, middle, oldest) = (txn_id(1, 500), txn_id(2, 1000), txn_id(2, 2000));

        let mut writes = one_write(b"key1", 2000, vec![middle]);
        writes.extend(one_write(b"key2", 2000, vec![middle]));
        assert!(applier
            .try_apply_writeset(oldest, writes)
            .unwrap()
            .is_empty());
        let behind_root = one_write(b"middle", 1000, vec![root]);
        assert!(applier
            .try_apply_writeset(middle, behind_root)
            .unwrap()
            .is_empty());

        assert_eq!(
            applier.stalled(Duration::from_secs(3600)),
            None,
            "a fresh park is not stalled"
        );
        let stalled = applier.stalled(Duration::ZERO).expect("both are overdue");
        assert_eq!((stalled.total, stalled.refused), (2, 0));
        assert_eq!((stalled.oldest, stalled.root), (oldest, root));
        assert_eq!(
            stalled.root_write_set,
            RootWriteSet::Missing,
            "the root's own Apply never arrived"
        );

        let woken = applier.notify_applied(root);
        let ids: Vec<TxnId> = woken.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, [middle, oldest, oldest]);
        assert_eq!(noop.apply_count(), 3);
        assert_eq!(applier.stalled(Duration::ZERO), None);
    }

    /// A no-write finalize ends the transaction, so the write-set held for it must
    /// go too: nothing drops held write-sets by age any more.
    #[test]
    fn a_no_write_finalize_releases_the_write_set_held_for_the_transaction() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone());
        let (dep, parked) = (txn_id(1, 500), txn_id(2, 1000));
        let writes = one_write(b"w", 1000, vec![dep]);
        assert!(applier
            .try_apply_writeset(parked, writes)
            .unwrap()
            .is_empty());

        applier.notify_applied(parked);

        assert_eq!(applier.parked_count_for_test(), 0);
        applier.notify_applied(dep);
        assert_eq!(noop.apply_count(), 0, "a finalized write must not surface");
    }

    #[test]
    fn the_parked_apply_reclaim_bound_is_externalized_and_malformed_values_fall_back() {
        assert_eq!(
            resolve_parked_apply_reclaim(None),
            Duration::from_secs(DEFAULT_PARKED_APPLY_RECLAIM_SECS)
        );
        assert_eq!(
            resolve_parked_apply_reclaim(Some(" 30 ")),
            Duration::from_secs(30)
        );
        assert_eq!(
            resolve_parked_apply_reclaim(Some("nope")),
            Duration::from_secs(DEFAULT_PARKED_APPLY_RECLAIM_SECS),
            "a malformed value fails back to the default, never panics"
        );
        assert_eq!(
            resolve_parked_apply_reclaim(Some("")),
            Duration::from_secs(DEFAULT_PARKED_APPLY_RECLAIM_SECS)
        );
        assert_eq!(
            resolve_parked_apply_reclaim(Some("0")),
            Duration::from_secs(DEFAULT_PARKED_APPLY_RECLAIM_SECS),
            "zero is refused rather than clamped, matching the sibling Accord bounds"
        );
    }

    // =======================================================================
    // Spillable parked representation — RESIDENCY must not grow with payload.
    // =======================================================================

    /// RESIDENCY (the claim this change makes, and the OOM bug it fixes): a large
    /// parked write-set is STAGED, so the parked cost is bounded by the configured
    /// buffer rather than growing with the parked payload. The measurement is
    /// [`DepWaitApplier::parked_residency`], reported from the actual parked
    /// representation (resident payload bytes vs bytes staged on disk).
    #[test]
    fn parked_write_sets_spill_so_residency_is_bounded_not_proportional_to_payload() {
        let noop = Arc::new(NoopStorageApplier::new());
        // Stage above 64 KiB so each 256 KiB write-set below crosses the floor.
        let applier = DepWaitApplier::new(noop.clone()).with_park_spill_floor(64 * 1024);
        let dep = txn_id(1, 1);

        // 40 write-sets x 256 KiB = 10 MiB of payload parked behind a dep that never
        // arrives. This is the OOM shape: N large write-sets parked at once.
        const N: usize = 40;
        const PAYLOAD: usize = 256 * 1024;
        let payload = vec![0xABu8; PAYLOAD];
        for i in 0..N {
            let txn = txn_id(2, 100 + i as u64);
            let writes = vec![ApplyMutation {
                data: payload.clone(),
                t: ts(100 + i as u64),
                deps: vec![dep],
            }];
            assert!(applier.try_apply_writeset(txn, writes).unwrap().is_empty());
        }

        let residency = applier.parked_residency();
        assert_eq!(residency.parks, N);
        assert_eq!(
            residency.resident_payload_bytes, 0,
            "residency must NOT grow with the parked payload; {N} x {PAYLOAD} bytes are parked"
        );
        assert!(
            residency.staged_spill_bytes >= (N * PAYLOAD) as u64,
            "the payloads live on disk, staged: {} bytes",
            residency.staged_spill_bytes
        );

        // No lost writes across the spill boundary: when the dep resolves, EVERY
        // parked write-set is read back from disk and applied.
        let woken = applier.notify_applied(dep);
        assert_eq!(woken.len(), N);
        assert_eq!(
            noop.apply_count(),
            N,
            "every parked write-set applies on resolve, read back from the spill"
        );
        assert_eq!(applier.parked_residency().parks, 0);
    }

    /// NEGATIVE CONTROL for the test above: with staging disabled (floor above any
    /// payload), the SAME measurement grows with the parked payload. This proves
    /// the residency guard is non-vacuous — it fails when the regression (resident
    /// parks) is reintroduced.
    #[test]
    fn control_resident_parks_grow_with_the_payload_when_staging_is_disabled() {
        let noop = Arc::new(NoopStorageApplier::new());
        let applier = DepWaitApplier::new(noop.clone()).with_park_spill_floor(u64::MAX);
        let dep = txn_id(1, 1);

        const N: usize = 40;
        const PAYLOAD: usize = 256 * 1024;
        let payload = vec![0xABu8; PAYLOAD];
        for i in 0..N {
            let txn = txn_id(2, 100 + i as u64);
            let writes = vec![ApplyMutation {
                data: payload.clone(),
                t: ts(100 + i as u64),
                deps: vec![dep],
            }];
            assert!(applier.try_apply_writeset(txn, writes).unwrap().is_empty());
        }

        let residency = applier.parked_residency();
        assert_eq!(residency.parks, N);
        assert_eq!(
            residency.resident_payload_bytes,
            N * PAYLOAD,
            "with staging off, residency is exactly the parked payload — the guard above would fail here"
        );
        assert_eq!(residency.staged_spill_bytes, 0);
    }

    /// The `'static` obstacle commit 30a776eb cited as making ownership of the
    /// payload bytes mandatory is a property of the closure's CAPTURE, not of the
    /// payload representation. An `Arc<WriteSetSpill>` IS `'static`, so a closure
    /// can OWN it and borrow the mapping INSIDE itself — which is exactly the bound
    /// `handlers::on_state_machine` imposes (`F: FnOnce(&mut AccordStateMachine) ->
    /// R + Send + 'static`). This is a COMPILE-TIME verification: the closure below
    /// would not type-check if the cited obstruction were structural.
    #[test]
    fn an_arc_owned_by_the_static_closure_lets_the_mapping_be_borrowed_inside() {
        // The identical bound `on_state_machine` (handlers.rs) imposes on the
        // closure it hands to `tokio::task::spawn_blocking`.
        fn requires_static_closure<R, F>(_f: F)
        where
            R: Send + 'static,
            F: FnOnce(&mut crate::accord::state_machine::AccordStateMachine) -> R + Send + 'static,
        {
        }

        let mut blobs = vec![b"staged-payload".to_vec()];
        let reservation = ferrosa_storage::write_set_spill::reserve_write_set_stage().unwrap();
        let spill = Arc::new(WriteSetSpill::stage(reservation, &mut blobs).unwrap());

        // The closure OWNS the Arc (so it is `'static`) and borrows the mapping
        // INSIDE its body — a borrow of its own captured value, not a capture of a
        // borrow. This is the shape the coordinator's local apply can use.
        let closure = move |_sm: &mut crate::accord::state_machine::AccordStateMachine| -> usize {
            spill.entry(0).map(<[u8]>::len).unwrap_or(0)
        };
        requires_static_closure::<usize, _>(closure);
    }

    // =======================================================================
    // Borrowed local apply — the staged write-set must NOT be copied per entry.
    // =======================================================================

    /// The coordinator's OWN local apply must hand the applier the staging mapping
    /// itself, not an owned `Vec<u8>` materialized per entry.
    ///
    /// This is an IDENTITY-level guard on purpose, NOT a value check: the owned path
    /// produces byte-identical values, so no value assertion can tell the two apart.
    /// What differs is WHERE the bytes live — the borrowed path passes
    /// `WriteSetSpill::entry`'s slice of the memory map, the owned path a fresh
    /// allocation. Recording the address of the `&[u8]` the applier is handed makes
    /// that difference observable, exactly as an allocation counter would, without a
    /// process-global allocator perturbing the 1400-test lib binary.
    ///
    /// The NEGATIVE CONTROL at the end drives the OLD (owned) shape through the same
    /// probe and shows the addresses are copies, not the mapping — so the guard can
    /// fail, and is non-vacuous.
    #[test]
    fn staged_writeset_apply_hands_the_applier_the_spill_mapping_not_a_copy() {
        use std::sync::Mutex;

        /// An applier that records the ADDRESS of every payload slice it is handed.
        struct AddressProbe {
            seen: Mutex<Vec<usize>>,
        }
        impl StorageApplier for AddressProbe {
            fn apply(&self, _txn_id: TxnId, _mutation: ApplyMutation) -> Result<(), ApplyError> {
                unreachable!("write-sets go through the batch entry points")
            }
            fn apply_writeset(
                &self,
                _txn_id: TxnId,
                mutations: Vec<ApplyMutation>,
            ) -> Result<(), ApplyError> {
                let mut seen = self.seen.lock().expect("probe mutex");
                for mutation in &mutations {
                    seen.push(mutation.data.as_ptr() as usize);
                }
                Ok(())
            }
            fn apply_writeset_borrowed(
                &self,
                _txn_id: TxnId,
                mutations: &[MutationView<'_>],
            ) -> Result<(), ApplyError> {
                let mut seen = self.seen.lock().expect("probe mutex");
                for mutation in mutations {
                    seen.push(mutation.data.as_ptr() as usize);
                }
                Ok(())
            }
        }

        // Two distinct, non-empty payloads, so no slice is the dangling empty pointer.
        let mut blobs = vec![vec![0xA1u8; 4096], vec![0xB2u8; 4096]];
        let reservation =
            ferrosa_storage::write_set_spill::reserve_write_set_stage().expect("stage dir");
        let spill = WriteSetSpill::stage(reservation, &mut blobs).expect("stage payloads");
        let staged: Vec<usize> = (0..2)
            .map(|index| spill.entry(index).expect("staged entry").as_ptr() as usize)
            .collect();

        // --- the guard: a borrowed apply must hand over the mapping itself ---
        let probe = Arc::new(AddressProbe {
            seen: Mutex::new(Vec::new()),
        });
        let applier = DepWaitApplier::new(probe.clone());
        let views: Vec<MutationView<'_>> = (0..2)
            .map(|index| MutationView {
                data: spill.entry(index).expect("staged entry"),
                t: ts(1000),
                deps: &[],
            })
            .collect();
        let applied = applier
            .try_apply_writeset_borrowed(txn_id(1, 1000), &views)
            .expect("borrowed apply runs");
        assert!(
            !applied.is_empty(),
            "no unresolved dependency, so the write-set applies now"
        );
        let seen = probe.seen.lock().expect("probe mutex").clone();
        assert_eq!(
            seen, staged,
            "the applier must be handed the spill's OWN mapping, entry for entry"
        );

        // --- NEGATIVE CONTROL: the OWNED path hands over copies, so this fails ---
        let control_probe = Arc::new(AddressProbe {
            seen: Mutex::new(Vec::new()),
        });
        let control_applier = DepWaitApplier::new(control_probe.clone());
        let owned: Vec<ApplyMutation> = (0..2)
            .map(|index| ApplyMutation {
                data: spill.mutation(index).expect("read back"),
                t: ts(1000),
                deps: vec![],
            })
            .collect();
        control_applier
            .try_apply_writeset(txn_id(2, 1000), owned)
            .expect("owned apply runs");
        let control_seen = control_probe.seen.lock().expect("probe mutex").clone();
        assert_eq!(
            control_seen
                .iter()
                .filter(|addr| staged.contains(addr))
                .count(),
            0,
            "control: the owned path must hand over COPIES, never the mapping — this is \
             what makes the guard above non-vacuous"
        );
        assert_eq!(
            control_seen.len(),
            2,
            "control: the owned path still applies every entry (it is correct, merely \
             a copy)"
        );
    }

    // =======================================================================
    // Property tests — invariants over random multi-key dependency DAGs.
    // =======================================================================

    use proptest::prelude::*;

    /// Cap on the number of transactions a generated DAG may contain.
    const MAX_TXNS: usize = 7;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]

        /// For ANY random DAG of multi-key transactions applied in ANY order:
        ///  (1) NO-LOST-WRITE / EXACTLY-ONCE — every (txn, key) write is applied
        ///      exactly once: none dropped, none double-applied.
        ///  (2) DEP-ORDER — for every dependency edge a→b, every one of a's writes
        ///      is applied before any of b's (a reaches Applied before b cascades).
        #[test]
        #[allow(clippy::needless_range_loop)] // `i` indexes a flat matrix + parallel vecs
        fn prop_multikey_dag_applies_every_write_exactly_once_in_dep_order(
            // adjacency[i*MAX_TXNS + j] = "txn i depends on txn j" (only j<i used → DAG)
            adjacency in prop::collection::vec(any::<bool>(), MAX_TXNS * MAX_TXNS),
            keys_per in prop::collection::vec(1usize..4, MAX_TXNS),
            prios in prop::collection::vec(any::<u64>(), MAX_TXNS),
            n in 2usize..=MAX_TXNS,
        ) {
            let rec = Arc::new(RecordingApplier::new());
            let applier = DepWaitApplier::new(rec.clone());

            // txn i has a distinct, increasing time so TxnIds and ordering are stable.
            let id_of = |i: usize| TxnId::new(1, ts((i as u64 + 1) * 100));

            // Build each txn's deps (j<i per adjacency) and write-set. `i`
            // indexes the flat adjacency matrix and several parallel vecs, so a
            // range loop is the clearest form here.
            let mut deps_of: Vec<Vec<TxnId>> = vec![Vec::new(); n];
            let mut writes_of: Vec<Vec<ApplyMutation>> = Vec::with_capacity(n);
            let mut expected: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
            for i in 0..n {
                for j in 0..i {
                    if adjacency[i * MAX_TXNS + j] {
                        deps_of[i].push(id_of(j));
                    }
                }
                let mut ws = Vec::new();
                for k in 0..keys_per[i] {
                    let data = format!("{i}:{k}").into_bytes();
                    expected.insert(data.clone());
                    ws.push(ApplyMutation {
                        data,
                        t: ts((i as u64 + 1) * 100),
                        deps: deps_of[i].clone(),
                    });
                }
                writes_of.push(ws);
            }

            // Attempt order: a pseudo-random permutation by (prio, index).
            let mut order: Vec<usize> = (0..n).collect();
            order.sort_by_key(|&i| (prios[i], i));

            for &i in &order {
                applier
                    .try_apply_writeset(id_of(i), writes_of[i].clone())
                    .expect("apply must not error (Noop/recording applier never fails)");
            }

            let log = rec.order();

            // (1) Exactly-once: the recorded multiset equals the expected set, with
            // no duplicates.
            let recorded: Vec<Vec<u8>> = log.iter().map(|(_, d)| d.clone()).collect();
            let recorded_set: std::collections::HashSet<Vec<u8>> = recorded.iter().cloned().collect();
            prop_assert_eq!(recorded.len(), expected.len(), "no write dropped or double-applied");
            prop_assert_eq!(recorded_set, expected, "exactly the expected writes were applied");

            // First/last global apply position per txn time.
            let mut first: std::collections::HashMap<u64, usize> = std::collections::HashMap::new();
            let mut last: std::collections::HashMap<u64, usize> = std::collections::HashMap::new();
            for (pos, (time, _)) in log.iter().enumerate() {
                first.entry(*time).or_insert(pos);
                last.insert(*time, pos);
            }

            // (2) Dep-order: along every edge a→b, all of a precedes all of b.
            for i in 0..n {
                let bt = (i as u64 + 1) * 100;
                for dep in &deps_of[i] {
                    let at = dep.0.time;
                    prop_assert!(
                        last[&at] < first[&bt],
                        "dependency {at} must fully apply before dependent {bt}"
                    );
                }
            }
        }
    }
}

// ===========================================================================
// EngineStorageApplier tests — real persistence via StorageEngine
// ===========================================================================
//
// Increment 3 of the Accord LWT data-path plan: a `StorageApplier` that
// decodes `ApplyMutation.data` as a self-describing commit-log `Mutation`
// (TableId via keyspace/table, DecoratedKey, Row, ts) and persists it through
// `StorageEngine::write`. These tests use a REAL engine (not a Noop) and
// assert the row is durably readable afterwards — closing the phantom-write
// gap at the storage seam.

#[cfg(test)]
mod engine_applier_tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use ferrosa_common::accord::{Timestamp, TxnId};
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::{Mutation, StorageEngine, StorageEngineConfig, TableId};

    const KS: &str = "lwt_ks";
    const TABLE: &str = "lwt_table";

    /// An Accord timestamp `micros` microseconds after the epoch. The HLC's
    /// `time` is nanoseconds, so this is `micros * 1000`; feeding micros into
    /// the nanosecond field is what hid t_277e2bf9 from every test here.
    fn accord_ts(micros: u64) -> Timestamp {
        Timestamp::synthetic(micros * 1_000)
    }

    /// An Accord timestamp from a raw HLC nanosecond value.
    fn accord_ts_ns(nanos: u64) -> Timestamp {
        Timestamp::synthetic(nanos)
    }

    fn txn(node: u64, micros: u64) -> TxnId {
        TxnId::new(node, accord_ts(micros))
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

    /// Encode an `ApplyMutation` whose `data` is a serialized commit-log
    /// `Mutation` — the wire format the production applier must decode.
    fn encoded_mutation(
        key: DecoratedKey,
        value: &[u8],
        cell_ts: i64,
        t: Timestamp,
        deps: Vec<TxnId>,
    ) -> ApplyMutation {
        let m = Mutation::new(
            KS.to_string(),
            TABLE.to_string(),
            key,
            vec![Arc::new(make_row(value, cell_ts))],
            cell_ts,
        );
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        ApplyMutation { data: buf, t, deps }
    }

    fn read_cell0(engine: &StorageEngine, key: &DecoratedKey) -> Option<Vec<u8>> {
        let partition = engine.read(&TableId::new(KS, TABLE), key).unwrap()?;
        let row = partition.rows.first()?;
        row.cells
            .first()
            .and_then(|(_, c)| c.value.as_ref().map(|value| value.to_vec()))
    }

    /// Read the LWW cell timestamp persisted for column 0 of the first row.
    fn read_cell0_ts(engine: &StorageEngine, key: &DecoratedKey) -> Option<i64> {
        let partition = engine.read(&TableId::new(KS, TABLE), key).unwrap()?;
        let row = partition.rows.first()?;
        row.cells.first().map(|(_, c)| c.timestamp)
    }

    // -----------------------------------------------------------------------
    // RED: applying persists a row that is then readable via the engine.
    // -----------------------------------------------------------------------
    #[test]
    fn apply_persists_row_readable_via_engine() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let key = make_key("pk1");
        let t = accord_ts(1000);
        let mutation = encoded_mutation(key.clone(), b"hello", 1000, t, vec![]);

        applier
            .apply(txn(1, 1000), mutation)
            .expect("apply must persist the mutation to the engine");

        assert_eq!(
            read_cell0(&engine, &key).as_deref(),
            Some(b"hello".as_slice()),
            "the row written by apply must be readable via the engine — \
             not a phantom write"
        );
    }

    /// Applying a mutation with an Accord `list` append cell (flagged 0x4000)
    /// rebinds the cell's path to the agreed execution timestamp `t` — not the
    /// coordinator wall clock baked in at materialize — while preserving the
    /// element_seq. This is what makes concurrent list appends strict-
    /// serializable (t_68f226b5): the persisted path orders by the Accord `t`,
    /// so a read observes the Accord serialization order.
    #[test]
    fn apply_rebinds_flagged_list_cell_path_to_accord_ts() {
        use ferrosa_common::accord_list_cell_path;
        const REBIND_FLAG: u16 = 0x4000;

        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let key = make_key("pk-list");
        let element_seq = 2u16;
        // Coordinator-clock list path: a huge wall-clock time, but it carries the
        // element_seq the rebind must preserve.
        let coord_path = accord_list_cell_path(&accord_ts(9_999_999), element_seq);
        let row = Row {
            clustering: vec![0x00, 0x00, 0x00, 0x01],
            cells: vec![(
                REBIND_FLAG, // storage column 0, flagged for rebind
                CellValue::live(b"L".to_vec(), 9_999_999).with_path(coord_path.clone()),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(9_999_999),
        };
        let m = Mutation::new(
            KS.to_string(),
            TABLE.to_string(),
            key.clone(),
            vec![Arc::new(row)],
            9_999_999,
        );
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);

        // The agreed execution ts is tiny (777) — far below the wall clock stamped
        // at materialize — so a rebound path proves the Accord ts drove it.
        let agreed = accord_ts(777);
        applier
            .apply(
                txn(1, 777),
                ApplyMutation {
                    data: buf,
                    t: agreed,
                    deps: vec![],
                },
            )
            .expect("apply must decode, rebind, and persist");

        let partition = engine
            .read(&TableId::new(KS, TABLE), &key)
            .unwrap()
            .unwrap();
        let (idx, cell) = partition.rows[0]
            .cells
            .iter()
            .find(|(_, c)| c.path.is_some())
            .expect("the persisted list cell must have a path");
        assert_eq!(
            *idx & 0xC000,
            0,
            "stored column index carries no transient flag"
        );
        assert_eq!(
            cell.path.as_deref(),
            Some(accord_list_cell_path(&agreed, element_seq).as_slice()),
            "list cell path rebound to the Accord execution ts, element_seq preserved"
        );
        assert_ne!(
            cell.path.as_deref(),
            Some(coord_path.as_slice()),
            "the coordinator wall-clock path must NOT survive"
        );
        assert_eq!(cell.timestamp, 777, "cell ts restamped to the agreed t");
    }

    // -----------------------------------------------------------------------
    // Idempotent on (txn_id, t): re-applying the same txn is a safe no-op and
    // must NOT clobber a newer value written under a different txn/timestamp.
    // -----------------------------------------------------------------------
    #[test]
    fn apply_is_idempotent_on_txn_and_timestamp() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let key = make_key("pk1");
        let id = txn(1, 1000);
        let t = accord_ts(1000);

        // First apply writes "v1".
        applier
            .apply(id, encoded_mutation(key.clone(), b"v1", 1000, t, vec![]))
            .unwrap();

        // A later txn writes "v2" with a higher cell timestamp.
        applier
            .apply(
                txn(2, 2000),
                encoded_mutation(key.clone(), b"v2", 2000, accord_ts(2000), vec![]),
            )
            .unwrap();
        assert_eq!(read_cell0(&engine, &key).as_deref(), Some(b"v2".as_slice()));

        // Re-applying the FIRST txn (same txn_id + t) must be a no-op: it must
        // not resurrect "v1" over the newer "v2".
        applier
            .apply(id, encoded_mutation(key.clone(), b"v1", 1000, t, vec![]))
            .unwrap();
        assert_eq!(
            read_cell0(&engine, &key).as_deref(),
            Some(b"v2".as_slice()),
            "re-applying an already-applied (txn_id, t) must not re-write"
        );
    }

    // -----------------------------------------------------------------------
    // Fail loud: a write to an unregistered table must return ApplyError,
    // never a silent success.
    // -----------------------------------------------------------------------
    #[test]
    fn apply_to_unregistered_table_fails_loud() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        // Build a mutation targeting a table that was never registered.
        let m = Mutation::new(
            KS.to_string(),
            "no_such_table".to_string(),
            make_key("pk1"),
            vec![Arc::new(make_row(b"x", 1000))],
            1000,
        );
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        let mutation = ApplyMutation {
            data: buf,
            t: accord_ts(1000),
            deps: vec![],
        };

        let err = applier
            .apply(txn(1, 1000), mutation)
            .expect_err("apply to an unregistered table must fail loud, not fake success");
        assert!(
            err.reason.contains("no_such_table") || err.reason.contains("not registered"),
            "error must name the failure: {}",
            err.reason
        );
    }

    // -----------------------------------------------------------------------
    // Decode failure: malformed mutation bytes must return ApplyError.
    // -----------------------------------------------------------------------
    #[test]
    fn apply_with_malformed_data_fails_loud() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine);

        let mutation = ApplyMutation {
            data: vec![0xFF, 0x00, 0x01], // truncated / not a valid Mutation
            t: accord_ts(1000),
            deps: vec![],
        };

        let err = applier
            .apply(txn(1, 1000), mutation)
            .expect_err("malformed mutation bytes must fail loud");
        assert!(!err.reason.is_empty(), "decode error must carry a reason");
    }

    // -----------------------------------------------------------------------
    // LWW honors the Accord-agreed order, NOT the coordinator wall clock.
    //
    // The coordinator stamps the Mutation's cells at materialize time with its
    // own `SystemTime::now()` micros, BEFORE consensus picks the execution
    // timestamp `t`. Under coordinator clock skew the wall-clock cell stamps can
    // invert the Accord order. The applier MUST persist cells at a timestamp
    // derived from the agreed `t` so last-write-wins resolves against Accord's
    // total order — otherwise a lost update / non-linearizable result occurs.
    // -----------------------------------------------------------------------
    #[test]
    fn apply_restamps_cells_to_accord_timestamp_not_wall_clock() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let key = make_key("pk1");

        // Txn A: Accord order t=100 (earlier), but coordinator wall clock is
        // SKEWED HIGH so its cell stamp is 9_000 (later than B's wall clock).
        let a = encoded_mutation(key.clone(), b"A", 9_000, accord_ts(100), vec![]);
        applier.apply(txn(1, 100), a).unwrap();

        // Txn B: Accord order t=200 (later), coordinator wall clock SKEWED LOW
        // so its cell stamp is 1_000 (earlier than A's wall clock).
        let b = encoded_mutation(key.clone(), b"B", 1_000, accord_ts(200), vec![]);
        applier.apply(txn(2, 200), b).unwrap();

        // If the applier wrote at the wall-clock cell stamp (9_000 vs 1_000),
        // A would win LWW and we'd read "A" — the lost-update bug. With the
        // agreed `t` (100 < 200) driving the cell timestamp, B wins.
        assert_eq!(
            read_cell0(&engine, &key).as_deref(),
            Some(b"B".as_slice()),
            "later Accord-agreed txn must win LWW regardless of coordinator clock skew"
        );
        // And the persisted cell timestamp must derive from B's agreed t (200),
        // not its wall-clock stamp (1_000).
        assert_eq!(
            read_cell0_ts(&engine, &key),
            Some(200),
            "persisted cell timestamp must be the Accord-agreed t, not wall clock"
        );
    }

    /// Restamp `rows` the way the apply path does, returning them.
    fn restamped(rows: Vec<Row>, cell_ts: i64) -> Vec<Row> {
        let rows: Vec<Arc<Row>> = rows.into_iter().map(Arc::new).collect();
        let mut distinct = Vec::new();
        WriteOrder::collect(&rows, &mut distinct);
        let order = WriteOrder {
            distinct: &distinct,
            cell_ts,
        };
        rows.into_iter()
            .map(|mut row| {
                restamp_row(Arc::make_mut(&mut row), &order);
                Arc::unwrap_or_clone(row)
            })
            .collect()
    }

    // -----------------------------------------------------------------------
    // t_caa4846c: a write's own timestamps keep their order at the agreed time.
    //
    // A whole-value collection write is a collection tombstone one microsecond
    // below its elements. Flattening both to the agreed stamp tied them, and a
    // tie goes to the tombstone, so the committed collection read back empty.
    // -----------------------------------------------------------------------
    #[test]
    fn restamp_keeps_a_collection_tombstone_below_its_elements() {
        let row = Row {
            clustering: vec![],
            cells: vec![
                (2, CellValue::tombstone(99, 1_700_000_000)),
                (2, CellValue::live(b"elem".to_vec(), 100)),
                (3, CellValue::live(b"scalar".to_vec(), 100)),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(100),
        };
        let row = &restamped(vec![row], 777)[0];
        let stamps: Vec<i64> = row.cells.iter().map(|(_, c)| c.timestamp).collect();
        assert_eq!(
            stamps,
            vec![776, 777, 777],
            "the tombstone stays one below its elements; the elements take the agreed stamp"
        );
        assert_eq!(row.primary_key_liveness.timestamp, 777);
        assert_eq!(
            row.cells[0].1.local_deletion_time, 1_700_000_000,
            "expiry is not a write-order stamp and is left alone"
        );
    }

    /// Two statements' rows on one partition, joined into one mutation, keep
    /// the statements' order: a row DELETE then an INSERT leaves the INSERT
    /// above the deletion, and a single-stamp write maps wholly to `cell_ts`.
    #[test]
    fn restamp_keeps_statement_order_across_the_rows_of_one_mutation() {
        let delete = Row {
            clustering: vec![0, 1],
            cells: vec![],
            deletion: DeletionTime::new(1_000, 1_700_000_000),
            primary_key_liveness: LivenessInfo::NONE,
        };
        let insert = Row {
            clustering: vec![0, 1],
            cells: vec![(1, CellValue::live(b"v".to_vec(), 1_002))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1_002),
        };
        let rows = restamped(vec![delete, insert], 500);
        assert_eq!(rows[0].deletion.marked_for_delete_at, 499);
        assert_eq!(rows[1].primary_key_liveness.timestamp, 500);
        assert_eq!(rows[1].cells[0].1.timestamp, 500);
        assert!(
            rows[1].is_visible_at(0),
            "the INSERT staged after the DELETE outlives it"
        );

        let single = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"x".to_vec(), 42))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(42),
        };
        let single = &restamped(vec![single], 9_000)[0];
        assert_eq!(single.cells[0].1.timestamp, 9_000);
        assert_eq!(single.primary_key_liveness.timestamp, 9_000);
    }

    // -----------------------------------------------------------------------
    // End-to-end serialize round-trip: a Mutation carrying realistic cells
    // (whose own stamp differs from `t`) survives serialize -> deserialize and
    // is persisted readable, with the cell timestamp re-stamped to `t`. Guards
    // the router serialize_into -> applier deserialize_from contract.
    // -----------------------------------------------------------------------
    #[test]
    fn apply_round_trips_serialized_mutation_and_restamps() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let key = make_key("pk-roundtrip");
        // Cell stamped with a wall-clock micros value far from the agreed t.
        let wall = 1_700_000_000_000_000_i64;
        let agreed = accord_ts(42);
        let mutation = encoded_mutation(key.clone(), b"payload", wall, agreed, vec![]);

        applier
            .apply(txn(7, 42), mutation)
            .expect("serialized mutation must round-trip and persist");

        assert_eq!(
            read_cell0(&engine, &key).as_deref(),
            Some(b"payload".as_slice()),
            "round-tripped mutation value must be readable"
        );
        assert_eq!(
            read_cell0_ts(&engine, &key),
            Some(42),
            "cell timestamp must be re-stamped to the agreed t, not the wall clock"
        );
    }

    // -----------------------------------------------------------------------
    // Multi-key idempotency — DATA-LOSS-CRITICAL. Two writes of the SAME txn at
    // the SAME agreed `t` but DIFFERENT partition keys must BOTH persist. The
    // pre-fix idempotency key was (txn_id, t.time), so the second key was
    // silently deduped as a "re-apply" and its write vanished.
    // -----------------------------------------------------------------------
    #[test]
    fn two_keys_same_txn_and_t_both_persist() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let id = txn(1, 1000);
        let t = accord_ts(1000);
        let k1 = make_key("pk1");
        let k2 = make_key("pk2");

        applier
            .apply(id, encoded_mutation(k1.clone(), b"v1", 1000, t, vec![]))
            .unwrap();
        // SAME txn_id + t, DIFFERENT key — must NOT be treated as a re-apply.
        applier
            .apply(id, encoded_mutation(k2.clone(), b"v2", 1000, t, vec![]))
            .unwrap();

        assert_eq!(read_cell0(&engine, &k1).as_deref(), Some(b"v1".as_slice()));
        assert_eq!(
            read_cell0(&engine, &k2).as_deref(),
            Some(b"v2".as_slice()),
            "second key of the same (txn,t) must persist — idempotency must include the key"
        );
    }

    // -----------------------------------------------------------------------
    // Atomic writeset apply: every key of a multi-key txn commits in ONE atomic
    // batch (all-or-nothing). A failure on ANY key persists NONE — the multi-key
    // transaction never tears at the replica storage seam.
    // -----------------------------------------------------------------------
    #[test]
    fn apply_writeset_persists_all_keys() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let id = txn(1, 1000);
        let t = accord_ts(1000);
        let k1 = make_key("pk1");
        let k2 = make_key("pk2");

        applier
            .apply_writeset(
                id,
                vec![
                    encoded_mutation(k1.clone(), b"a", 1000, t, vec![]),
                    encoded_mutation(k2.clone(), b"b", 1000, t, vec![]),
                ],
            )
            .expect("a clean multi-key writeset must persist every key");

        assert_eq!(read_cell0(&engine, &k1).as_deref(), Some(b"a".as_slice()));
        assert_eq!(read_cell0(&engine, &k2).as_deref(), Some(b"b".as_slice()));
        assert_eq!(applier.applied_count(), 2, "both (txn,key,t) recorded");
    }

    /// The streaming apply splits a multi-row mutation into one op per row (the
    /// commit-log framing shape it replaced). Every row's VALUE must survive
    /// exactly once — a count-only assertion would miss a stream that drops or
    /// duplicates rows 2..N of a partition.
    #[test]
    fn apply_writeset_preserves_every_row_value_of_a_multi_row_mutation() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let id = txn(1, 1000);
        let t = accord_ts(1000);
        let key = make_key("pk-multi");

        let clustered_row = |clustering: u8, value: &[u8], cell_ts: i64| Row {
            clustering: vec![0x00, 0x00, 0x00, clustering],
            cells: vec![(0, CellValue::live(value.to_vec(), cell_ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(cell_ts),
        };
        // THREE clustered rows in ONE mutation.
        let m = Mutation::new(
            KS.to_string(),
            TABLE.to_string(),
            key.clone(),
            vec![
                Arc::new(clustered_row(1, b"a", 1000)),
                Arc::new(clustered_row(2, b"b", 1000)),
                Arc::new(clustered_row(3, b"c", 1000)),
            ],
            1000,
        );
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        let mutation = ApplyMutation {
            data: buf,
            t,
            deps: vec![],
        };

        applier
            .apply_writeset(id, vec![mutation])
            .expect("a multi-row writeset must persist");

        let partition = engine
            .read(&TableId::new(KS, TABLE), &key)
            .unwrap()
            .expect("the written partition must be readable");
        let mut got: Vec<Vec<u8>> = partition
            .rows
            .iter()
            .filter_map(|row| {
                row.cells
                    .first()
                    .and_then(|(_, cell)| cell.value.as_ref().map(|value| value.to_vec()))
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()],
            "every clustered row VALUE of a multi-row mutation must survive exactly once"
        );
        assert_eq!(
            applier.applied_count(),
            1,
            "one (txn,key,t) recorded for the multi-row partition"
        );
    }

    #[test]
    fn apply_writeset_is_all_or_nothing_when_a_key_fails() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let id = txn(1, 1000);
        let t = accord_ts(1000);
        let k1 = make_key("pk1");
        let good = encoded_mutation(k1.clone(), b"a", 1000, t, vec![]);

        // Second write targets a table that was never registered → preflight
        // fails for the batch, so NO key may persist.
        let bad_m = Mutation::new(
            KS.to_string(),
            "no_such_table".to_string(),
            make_key("pk2"),
            vec![Arc::new(make_row(b"b", 1000))],
            1000,
        );
        let mut buf = vec![0u8; bad_m.serialized_size()];
        bad_m.serialize_into(&mut buf);
        let bad = ApplyMutation {
            data: buf,
            t,
            deps: vec![],
        };

        let err = applier
            .apply_writeset(id, vec![good, bad])
            .expect_err("a failing key must fail the whole writeset — fail loud");
        assert!(!err.reason.is_empty(), "error must carry a reason");

        assert!(
            read_cell0(&engine, &k1).is_none(),
            "all-or-nothing: the good key must NOT persist when another key in the writeset fails"
        );
        assert_eq!(
            applier.applied_count(),
            0,
            "no (txn,key,t) may be recorded for a failed writeset"
        );
    }

    #[test]
    fn apply_writeset_skips_already_applied_keys_and_applies_the_rest() {
        // A re-drive where key A already persisted (single-key apply) and the
        // writeset {A,B} arrives: A is deduped, B applies. No torn state, no
        // resurrection of A.
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let id = txn(1, 1000);
        let t = accord_ts(1000);
        let k1 = make_key("pk1");
        let k2 = make_key("pk2");

        applier
            .apply(id, encoded_mutation(k1.clone(), b"a", 1000, t, vec![]))
            .unwrap();
        // Re-drive as a writeset: A already applied (skip), B new (apply).
        applier
            .apply_writeset(
                id,
                vec![
                    encoded_mutation(k1.clone(), b"a", 1000, t, vec![]),
                    encoded_mutation(k2.clone(), b"b", 1000, t, vec![]),
                ],
            )
            .unwrap();

        assert_eq!(read_cell0(&engine, &k1).as_deref(), Some(b"a".as_slice()));
        assert_eq!(read_cell0(&engine, &k2).as_deref(), Some(b"b".as_slice()));
        assert_eq!(applier.applied_count(), 2);
    }

    /// Build an `ApplyMutation` whose decoded `Mutation` targets `table` (use an
    /// unregistered table name to force a preflight failure).
    fn encoded_mutation_for_table(
        table: &str,
        key: DecoratedKey,
        value: &[u8],
        t: Timestamp,
    ) -> ApplyMutation {
        let m = Mutation::new(
            KS.to_string(),
            table.to_string(),
            key,
            vec![Arc::new(make_row(value, 1000))],
            1000,
        );
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        ApplyMutation {
            data: buf,
            t,
            deps: vec![],
        }
    }

    // =======================================================================
    // Idempotency-set bound — the set is pruned on a WATERMARK (the decided-txn
    // retention floor), never a size cap.
    //
    // Before this, `EngineStorageApplier::applied` grew with the LIFETIME
    // transaction count: it held an owned partition key per applied mutation and
    // was never pruned (2.74 GB anonymous heap ⇒ the node OOM-killed, exit 137).
    // The set's job is to make a replayed Apply a no-op, so a record may be
    // dropped exactly when its transaction can no longer be replayed — at or
    // below the floor the state machine's maintenance prune advances.
    // =======================================================================

    /// A record is dropped EXACTLY when its transaction is at or below the replay
    /// watermark; records above it survive, which is what keeps a replay of a
    /// still-live transaction a no-op. Asserted on MEMBERSHIP (the `(txn, key, t)`
    /// triple), not on a total count.
    #[test]
    fn applied_idempotency_record_is_dropped_only_below_the_replay_watermark() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        // Milliseconds→seconds: `accord_ts` takes micros, and the id / agreed `t`
        // of each transaction is its own timestamp.
        let secs = |s: u64| s * 1_000_000;
        let a = txn(1, secs(100));
        let b = txn(2, secs(200));
        let c = txn(3, secs(300));
        let (ka, kb, kc) = (make_key("pk-100"), make_key("pk-200"), make_key("pk-300"));
        for (id, key) in [(a, &ka), (b, &kb), (c, &kc)] {
            applier
                .apply(
                    id,
                    encoded_mutation(key.clone(), b"v", id.0.time as i64, id.0, vec![]),
                )
                .unwrap();
        }
        let entry = std::mem::size_of::<(TxnId, Vec<u8>, u64)>();
        assert_eq!(applier.applied_count(), 3, "three applied transactions");
        assert!(applier.applied_contains(a, b"pk-100", a.0.time));
        assert!(applier.applied_contains(b, b"pk-200", b.0.time));
        assert!(applier.applied_contains(c, b"pk-300", c.0.time));
        assert_eq!(
            applier.applied_footprint_bytes(),
            3 * entry + b"pk-100".len() + b"pk-200".len() + b"pk-300".len()
        );

        // The watermark is 240 s: past a and b, short of c.
        let dropped = applier.prune_applied_below(accord_ts(secs(240)));
        assert_eq!(dropped, 2, "the two floored records are dropped");
        assert_eq!(applier.applied_count(), 1);
        assert!(
            !applier.applied_contains(a, b"pk-100", a.0.time),
            "a record at or below the floor is gone"
        );
        assert!(!applier.applied_contains(b, b"pk-200", b.0.time));
        assert!(
            applier.applied_contains(c, b"pk-300", c.0.time),
            "a record ABOVE the floor survives — the replay window is preserved"
        );
        assert_eq!(
            applier.applied_footprint_bytes(),
            entry + b"pk-300".len(),
            "the footprint drops with the records, not with a cap"
        );

        // VALUE: the surviving record still guards its transaction — a replayed
        // Apply writes nothing (the commit log does not move) and the row is
        // unchanged.
        let before = engine.commit_log_position();
        applier
            .apply(
                c,
                encoded_mutation(kc.clone(), b"v", c.0.time as i64, c.0, vec![]),
            )
            .unwrap();
        let after = engine.commit_log_position();
        assert_eq!(
            (before.segment_id, before.offset),
            (after.segment_id, after.offset),
            "a replay inside the window must be a no-op — the guard is intact"
        );
        assert_eq!(
            applier.applied_count(),
            1,
            "the replay recorded nothing new"
        );
        assert_eq!(read_cell0(&engine, &kc).as_deref(), Some(b"v".as_slice()));
    }

    /// NEGATIVE CONTROL, SHOWN TO FAIL: prune with a watermark ABOVE a
    /// still-live transaction (an over-eager prune — exactly what a size cap
    /// would do) and the guard goes red — the replay is no longer a no-op and
    /// the commit log advances. This is the double-apply the watermark exists to
    /// prevent, and it is what makes the test above non-vacuous.
    #[test]
    fn a_watermark_past_a_live_transaction_drops_the_guard_and_double_applies() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        let live = txn(7, 300_000_000); // 300 s
        let key = make_key("pk-live");
        let reapply = || {
            applier
                .apply(
                    live,
                    encoded_mutation(key.clone(), b"v", live.0.time as i64, live.0, vec![]),
                )
                .unwrap();
        };

        reapply();
        let guarded_before = engine.commit_log_position();
        reapply();
        let guarded_after = engine.commit_log_position();
        assert_eq!(
            (guarded_before.segment_id, guarded_before.offset),
            (guarded_after.segment_id, guarded_after.offset),
            "precondition: WITH the guard, a replay writes nothing"
        );

        // The unsafe prune: 400 s, past the still-live 300 s transaction.
        let dropped = applier.prune_applied_below(accord_ts(400_000_000));
        assert_eq!(
            dropped, 1,
            "the over-eager prune dropped a live transaction's guard"
        );
        assert!(!applier.applied_contains(live, b"pk-live", live.0.time));

        let unsafe_before = engine.commit_log_position();
        reapply();
        let unsafe_after = engine.commit_log_position();
        assert!(
            (unsafe_before.segment_id, unsafe_before.offset)
                != (unsafe_after.segment_id, unsafe_after.offset),
            "NEGATIVE CONTROL: with the guard pruned past the safe watermark the replay \
             DOUBLE-APPLIES (the commit log advances) — the guard is not vacuous"
        );
    }

    /// The footprint tracks the REPLAY WINDOW, never the cumulative transaction
    /// count: three rounds of identical size each prune back to the same bounded
    /// footprint, instead of growing monotonically with N. This is the before/after
    /// the OOM fix is credited with.
    #[test]
    fn applied_idempotency_footprint_tracks_the_replay_window_not_the_lifetime_count() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());

        const PER_ROUND: u64 = 400;
        let mut peaks = Vec::new();
        for round in 0..3u64 {
            // Rounds are 100 s apart, so a watermark just past a round prunes
            // exactly that round and never a later one.
            let base = (round + 1) * 100_000_000;
            for i in 0..PER_ROUND {
                let id = txn(1, base + i);
                applier
                    .apply(
                        id,
                        encoded_mutation(
                            make_key(&format!("pk-r{round}-{i}")),
                            b"v",
                            id.0.time as i64,
                            id.0,
                            vec![],
                        ),
                    )
                    .unwrap();
            }
            let peak = (applier.applied_count(), applier.applied_footprint_bytes());
            let watermark = accord_ts(base + PER_ROUND);
            let dropped = applier.prune_applied_below(watermark);
            assert_eq!(dropped, PER_ROUND as usize, "exactly this round's records");
            assert_eq!(applier.applied_count(), 0, "pruned to the empty window");
            assert_eq!(applier.applied_footprint_bytes(), 0);
            peaks.push(peak);
        }

        eprintln!(
            "applied idempotency footprint per round (entries, bytes): {peaks:?} \
             — bounded by the round, not by 2× or 3× PER_ROUND"
        );
        assert_eq!(
            peaks[0], peaks[1],
            "round 2 does not add to round 1: the set tracks the window, not N"
        );
        assert_eq!(
            peaks[0], peaks[2],
            "round 3 likewise — the footprint is invariant across the cumulative total"
        );
    }

    /// The twin: `NoopStorageApplier` keeps TWO append-only logs (the apply record
    /// and the payload it was applied with) and neither was ever pruned. Both are
    /// dropped on the SAME watermark, together, so a surviving record always keeps
    /// its payload for an idempotent retry.
    #[test]
    fn noop_applier_apply_and_payload_logs_are_bounded_by_the_same_watermark() {
        let noop = NoopStorageApplier::new();
        let secs = |s: u64| s * 1_000_000;
        let old = txn(1, secs(100));
        let young = txn(2, secs(300));
        for (id, payload) in [(old, &b"old-payload"[..]), (young, &b"young-payload"[..])] {
            noop.apply(
                id,
                ApplyMutation {
                    data: payload.to_vec(),
                    t: id.0,
                    deps: vec![],
                },
            )
            .unwrap();
        }
        assert_eq!(noop.apply_count(), 2);
        assert!(noop.was_applied(&old) && noop.was_applied(&young));

        let dropped = noop.prune_applied_below(accord_ts(secs(240)));
        assert_eq!(dropped, 1, "only the floored transaction is dropped");
        assert_eq!(noop.apply_count(), 1);
        // VALUE: the record and its payload go together; the live transaction keeps
        // BOTH, so a replay still finds the data it recorded.
        assert!(!noop.was_applied(&old));
        assert_eq!(
            noop.applied_data(&old),
            None,
            "the floored transaction's payload is pruned with its record"
        );
        assert!(noop.was_applied(&young));
        assert_eq!(
            noop.applied_data(&young).as_deref(),
            Some(b"young-payload".as_slice())
        );
    }

    // =======================================================================
    // BDD scenario — atomic rollback of a partial multi-key write-set.
    // =======================================================================
    #[test]
    fn bdd_failed_key_rolls_back_the_whole_multikey_writeset() {
        // GIVEN a real engine and a two-key write-set whose second key targets an
        // unregistered table,
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());
        let good_key = make_key("ok");
        let t = accord_ts(1000);
        let good = encoded_mutation(good_key.clone(), b"v", 1000, t, vec![]);
        let bad = encoded_mutation_for_table("missing_table", make_key("bad"), b"x", t);

        // WHEN the write-set is applied,
        let res = applier.apply_writeset(txn(1, 1000), vec![good, bad]);

        // THEN it fails loud AND the good key did not persist (all-or-nothing).
        assert!(res.is_err(), "a failing key fails the whole write-set");
        assert!(
            read_cell0(&engine, &good_key).is_none(),
            "atomic rollback: no key persists when any key in the set fails"
        );
        assert_eq!(applier.applied_count(), 0);
    }

    // =======================================================================
    // Property tests — idempotent replay / LWW-by-agreed-t, and atomicity.
    // =======================================================================
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]

        /// IDEMPOTENT REPLAY + LWW-BY-AGREED-T. For a single key written by
        /// several transactions at distinct agreed timestamps, applying those
        /// writes in ANY order with ARBITRARY duplicates always converges to the
        /// value of the highest agreed `t` — re-applying an already-applied
        /// (txn,key,t) is a no-op and never resurrects a stale value.
        #[test]
        fn prop_idempotent_replay_converges_to_highest_agreed_t(
            arrivals in prop::collection::vec(0usize..6, 1..24),
        ) {
            let (engine, _dir) = make_engine();
            let applier = EngineStorageApplier::new(engine.clone());
            let key = make_key("pk");

            for &w in &arrivals {
                let t = accord_ts((w as u64 + 1) * 100);
                applier
                    .apply(
                        txn(1, (w as u64 + 1) * 100),
                        encoded_mutation(key.clone(), format!("v{w}").as_bytes(), ((w + 1) * 100) as i64, t, vec![]),
                    )
                    .unwrap();
            }

            let winner = *arrivals.iter().max().unwrap();
            let want = format!("v{winner}");
            let got = read_cell0(&engine, &key);
            prop_assert_eq!(
                got.as_deref(),
                Some(want.as_bytes()),
                "the write with the highest agreed t wins regardless of arrival order/duplicates"
            );
        }

        /// ATOMIC VISIBILITY. A multi-key write-set is all-or-nothing: if any key
        /// fails (unregistered table), NONE of the keys persist; if all succeed,
        /// ALL persist. A read can never observe a partial multi-key transaction.
        #[test]
        fn prop_writeset_apply_is_atomic_all_or_nothing(
            n_keys in 1usize..5,
            fail_at in prop::option::of(0usize..5),
        ) {
            let (engine, _dir) = make_engine();
            let applier = EngineStorageApplier::new(engine.clone());
            let t = accord_ts(1000);

            let keys: Vec<DecoratedKey> = (0..n_keys).map(|k| make_key(&format!("pk{k}"))).collect();
            let mut muts = Vec::with_capacity(n_keys);
            for (k, key) in keys.iter().enumerate() {
                if fail_at == Some(k) {
                    muts.push(encoded_mutation_for_table("missing_table", key.clone(), b"x", t));
                } else {
                    muts.push(encoded_mutation(key.clone(), format!("v{k}").as_bytes(), 1000, t, vec![]));
                }
            }

            let res = applier.apply_writeset(txn(1, 1000), muts);
            let expect_fail = fail_at.map(|f| f < n_keys).unwrap_or(false);

            if expect_fail {
                prop_assert!(res.is_err(), "a failing key must fail the whole write-set");
                for key in &keys {
                    prop_assert!(
                        read_cell0(&engine, key).is_none(),
                        "all-or-nothing: no key may persist when the write-set fails"
                    );
                }
                prop_assert_eq!(applier.applied_count(), 0);
            } else {
                prop_assert!(res.is_ok());
                for (k, key) in keys.iter().enumerate() {
                    let want = format!("v{k}");
                    let got = read_cell0(&engine, key);
                    prop_assert_eq!(
                        got.as_deref(),
                        Some(want.as_bytes()),
                        "every key of a clean write-set persists"
                    );
                }
            }
        }
    }

    // -----------------------------------------------------------------------
    // StorageReader / EngineStorageReader: linearizable read-at-t.
    //
    // The reader is symmetric to the applier: a replica calls read_row_at
    // during ReadVote (after dep-wait), and the coordinator decodes the
    // returned Mutation bytes to evaluate the generic IF predicate.
    // -----------------------------------------------------------------------

    fn decode_cell0(bytes: &[u8]) -> Option<Vec<u8>> {
        let m = Mutation::deserialize_from(bytes).expect("reader bytes must decode as a Mutation");
        let row = m.rows.first()?;
        row.cells
            .first()
            .and_then(|(_, c)| c.value.as_ref().map(|value| value.to_vec()))
    }

    #[test]
    fn read_row_at_returns_none_for_absent_row() {
        let (engine, _dir) = make_engine();
        let reader = EngineStorageReader::new(engine);

        let got = reader
            .read_row_at(KS, TABLE, b"missing", accord_ts(1000))
            .expect("read must succeed");
        assert!(got.is_none(), "absent row must read as None at t");
    }

    #[test]
    fn read_row_at_returns_serialized_row_when_present() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());
        let reader = EngineStorageReader::new(engine.clone());

        let key = make_key("pk1");
        let t = accord_ts(1000);
        applier
            .apply(
                txn(1, 1000),
                encoded_mutation(key.clone(), b"hello", 1000, t, vec![]),
            )
            .unwrap();

        let bytes = reader
            .read_row_at(KS, TABLE, b"pk1", accord_ts(1000))
            .expect("read must succeed")
            .expect("row written at t must be visible to read_row_at");
        assert_eq!(
            decode_cell0(&bytes).as_deref(),
            Some(b"hello".as_slice()),
            "read_row_at must return the row that was applied at t"
        );
    }

    // -----------------------------------------------------------------------
    // Accord `t.time` is NANOSECONDS; cell timestamps are MICROSECONDS
    // (t_277e2bf9, the unfinished half of t_8ef73ee1).
    //
    // `HybridLogicalClock::now` stamps `t.time` from `as_nanos()`, while every
    // CQL write stamps cells from `as_micros()`. Storing `t.time` as the cell
    // timestamp put LWT cells ~1000x in the future, so no later plain write,
    // UPDATE or DELETE could ever beat them. The helpers above take micro-sized
    // inputs into the nanosecond field, which is why the missing conversion
    // looked right in every older test: these use wall-clock magnitudes.
    // -----------------------------------------------------------------------

    /// Wall-clock now in the two domains, as production stamps them.
    fn wall_now() -> (u64, i64) {
        let since = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        (since.as_nanos() as u64, since.as_micros() as i64)
    }

    #[test]
    fn a_plain_write_after_an_lwt_wins_last_write_wins() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());
        let key = make_key("pk1");
        let (t_ns, _) = wall_now();
        applier
            .apply(
                TxnId::new(1, accord_ts_ns(t_ns)),
                encoded_mutation(key.clone(), b"lwt", 0, accord_ts_ns(t_ns), vec![]),
            )
            .unwrap();

        // A plain CQL write one millisecond later, stamped in micros.
        let (_, now_us) = wall_now();
        engine
            .write(
                &TableId::new(KS, TABLE),
                &key,
                Arc::new(make_row(b"plain", now_us + 1_000)),
                now_us + 1_000,
            )
            .unwrap();
        assert_eq!(
            read_cell0(&engine, &key).as_deref(),
            Some(b"plain".as_slice()),
            "a later plain write must beat an LWT-written cell"
        );
    }

    #[test]
    fn an_lwt_cell_is_stamped_in_microseconds() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());
        let key = make_key("pk1");
        let (t_ns, _) = wall_now();
        applier
            .apply(
                TxnId::new(1, accord_ts_ns(t_ns)),
                encoded_mutation(key.clone(), b"lwt", 0, accord_ts_ns(t_ns), vec![]),
            )
            .unwrap();
        assert_eq!(read_cell0_ts(&engine, &key), Some((t_ns / 1_000) as i64));
    }

    #[test]
    fn a_read_at_t_excludes_a_plain_write_made_after_t() {
        let (engine, _dir) = make_engine();
        let reader = EngineStorageReader::new(engine.clone());
        let key = make_key("pk1");
        let (t_ns, now_us) = wall_now();
        engine
            .write(
                &TableId::new(KS, TABLE),
                &key,
                Arc::new(make_row(b"later", now_us + 60_000_000)),
                now_us + 60_000_000,
            )
            .unwrap();
        assert!(
            reader
                .read_row_at(KS, TABLE, b"pk1", accord_ts_ns(t_ns))
                .unwrap()
                .is_none(),
            "a cell written a minute after t is not part of the row as of t"
        );
    }

    #[test]
    fn a_read_vote_row_carries_a_microsecond_timestamp() {
        let (engine, _dir) = make_engine();
        let reader = EngineStorageReader::new(engine.clone());
        let key = make_key("pk1");
        let (t_ns, now_us) = wall_now();
        engine
            .write(
                &TableId::new(KS, TABLE),
                &key,
                Arc::new(make_row(b"v", now_us - 1)),
                now_us - 1,
            )
            .unwrap();
        let bytes = reader
            .read_row_at(KS, TABLE, b"pk1", accord_ts_ns(t_ns))
            .unwrap()
            .expect("row written before t");
        let m = Mutation::deserialize_from(&bytes).unwrap();
        assert_eq!(m.timestamp, (t_ns / 1_000) as i64);
    }

    /// A read-vote names the statement's clustering row, and the replica returns
    /// only that row, so a wide partition does not cross the wire and an
    /// unrelated row cannot make replicas disagree (t_5504f601).
    #[test]
    fn read_clustering_row_at_returns_only_that_row() {
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());
        let reader = EngineStorageReader::new(engine.clone());

        let t = accord_ts(1000);
        for (n, ck, value) in [(1u64, 1u8, b"first"), (2, 2, b"other")] {
            let mut row = make_row(value, 1000);
            row.clustering = vec![0, 0, 0, ck];
            let m = Mutation::new(
                KS.to_string(),
                TABLE.to_string(),
                make_key("pk1"),
                vec![Arc::new(row)],
                1000,
            );
            let mut buf = vec![0u8; m.serialized_size()];
            m.serialize_into(&mut buf);
            applier
                .apply(
                    txn(n, 1000),
                    ApplyMutation {
                        data: buf,
                        t,
                        deps: vec![],
                    },
                )
                .unwrap();
        }

        let bytes = reader
            .read_clustering_row_at(KS, TABLE, b"pk1", &[0, 0, 0, 2], t)
            .expect("read must succeed")
            .expect("row 2 exists");
        let m = Mutation::deserialize_from(&bytes).expect("decode");
        assert_eq!(m.rows.len(), 1, "only the named row is returned");
        assert_eq!(m.rows[0].clustering, vec![0, 0, 0, 2]);
        assert_eq!(decode_cell0(&bytes).as_deref(), Some(b"other".as_slice()));

        assert!(
            reader
                .read_clustering_row_at(KS, TABLE, b"pk1", &[0, 0, 0, 3], t)
                .expect("read must succeed")
                .is_none(),
            "a row the partition does not hold reads as absent"
        );
    }

    #[test]
    fn read_row_at_excludes_cells_written_after_t() {
        // A cell written at a HIGHER agreed t must NOT be visible to a read at a
        // lower t — the read is honestly as-of-t (defensive bound).
        let (engine, _dir) = make_engine();
        let applier = EngineStorageApplier::new(engine.clone());
        let reader = EngineStorageReader::new(engine.clone());

        let key = make_key("pk1");
        // Write at agreed t=2000 (cell stamped 2000 by the applier).
        applier
            .apply(
                txn(1, 2000),
                encoded_mutation(key.clone(), b"future", 5_000, accord_ts(2000), vec![]),
            )
            .unwrap();

        // Read as of t=1000 — the future write (cell ts 2000) is excluded, so
        // the row reads as absent.
        let got = reader
            .read_row_at(KS, TABLE, b"pk1", accord_ts(1000))
            .expect("read must succeed");
        assert!(
            got.is_none(),
            "a cell written at a later agreed t must not be visible to a read at an earlier t"
        );
    }

    /// Data integrity of the `committed_event` move fix: the event moved out of
    /// the decoded mutation must carry EXACTLY the same field values the clone
    /// path produced. The row set (the event's whole payload) must be preserved
    /// byte-for-byte — rows must not be dropped, reordered, or re-timestamped by
    /// moving instead of cloning `m.rows`.
    #[test]
    fn committed_event_moves_the_row_set_byte_identical() {
        let (engine, _dir) = make_engine();
        let bus = ferrosa_cdc::CdcBus::new(64);
        engine.set_cdc_bus(bus.clone());
        let applier = CdcPublishingApplier::new(Arc::new(EngineStorageApplier::new(engine)), bus);
        let mut sub = applier
            .cdc
            .subscribe(ferrosa_cdc::CdcStream::CommittedToCluster);

        let key = make_key("move-pk");
        let t = accord_ts(4_242);
        // Two rows at distinct clusterings so an order/content change is visible.
        let mut m = Mutation::new(
            KS.to_string(),
            TABLE.to_string(),
            key.clone(),
            vec![Arc::new(make_row(b"first", 1_000))],
            1_000,
        );
        m.rows.push(Arc::new(make_row(b"second", 2_000)));
        let mut buf = vec![0u8; m.serialized_size()];
        m.serialize_into(&mut buf);
        let am = ApplyMutation {
            data: buf,
            t,
            deps: vec![],
        };

        applier.apply(txn(1, 4_242), am).expect("accord apply");

        let ev = sub.try_recv().expect("CommittedToCluster delivered");
        assert_eq!(ev.stream, ferrosa_cdc::CdcStream::CommittedToCluster);
        assert_eq!(ev.keyspace, KS);
        assert_eq!(ev.table, TABLE);
        assert_eq!(ev.key, key, "moved key must equal the mutation's key");
        assert_eq!(ev.timestamp, m.timestamp);
        assert_eq!(ev.accord_ts, Some(t));
        assert_eq!(
            ev.rows.len(),
            m.rows.len(),
            "the move must carry EVERY row, none dropped"
        );
        for (i, (ev_row, src_row)) in ev.rows.iter().zip(m.rows.iter()).enumerate() {
            assert_eq!(
                ev_row, src_row,
                "row {i} must survive the move byte-for-byte and in order"
            );
        }
    }

    // -----------------------------------------------------------------------
    // End-to-end streaming SUBSCRIBE latency with two simultaneous connections:
    // one on the local-commit stream (WrittenOnNode, fired at commit-log append)
    // and one on the full-Accord stream (CommittedToCluster, fired by the
    // CdcPublishingApplier after a durable Accord apply). Measures write->deliver
    // latency for each path and prints the distribution.
    //
    // NOTE: single-node, in-process push bus — both streams deliver in
    // microseconds. The local-vs-committed *gap* (cluster consensus / quorum
    // round-trip) only manifests in a multi-node deployment; here both paths are
    // dominated by the same local commit-log append.
    fn report(label: &str, samples: &mut [u64]) {
        samples.sort_unstable();
        let n = samples.len();
        let avg = samples.iter().sum::<u64>() / n as u64;
        let p50 = samples[n / 2];
        let p99 = samples[(n * 99 / 100).min(n - 1)];
        eprintln!(
            "SUBSCRIBE latency [{label}] over {n} writes: avg={:.1}µs p50={:.1}µs p99={:.1}µs",
            avg as f64 / 1000.0,
            p50 as f64 / 1000.0,
            p99 as f64 / 1000.0,
        );
    }

    #[tokio::test]
    async fn subscribe_latency_two_connections_local_and_full_accord() {
        let (engine, _dir) = make_engine();
        let bus = ferrosa_cdc::CdcBus::new(8192);
        engine.set_cdc_bus(bus.clone());

        // Two simultaneous subscriber connections.
        let mut local = bus.subscribe(ferrosa_cdc::CdcStream::WrittenOnNode);
        let mut committed = bus.subscribe(ferrosa_cdc::CdcStream::CommittedToCluster);

        let applier =
            CdcPublishingApplier::new(Arc::new(EngineStorageApplier::new(engine.clone())), bus);

        const WARMUP: usize = 20;
        const N: usize = 300;

        // --- Local-commit path: plain engine writes fire WrittenOnNode only. ---
        let mut local_ns = Vec::with_capacity(N);
        for i in 0..(WARMUP + N) {
            let key = make_key(&format!("local{i}"));
            let m = Mutation::new(
                KS.to_string(),
                TABLE.to_string(),
                key,
                vec![Arc::new(make_row(
                    format!("v{i}").as_bytes(),
                    1_000 + i as i64,
                ))],
                1_000 + i as i64,
            );
            let t0 = std::time::Instant::now();
            engine.write_atomic_batch(vec![m]).expect("local write");
            let ev = local.recv().await.expect("WrittenOnNode delivered");
            let dt = t0.elapsed();
            assert_eq!(ev.stream, ferrosa_cdc::CdcStream::WrittenOnNode);
            if i >= WARMUP {
                local_ns.push(dt.as_nanos() as u64);
            }
        }

        // --- Full-Accord path: applier.apply does a durable apply, then the
        //     decorator publishes CommittedToCluster (and the inner write fires
        //     WrittenOnNode, which we drain). ---
        let mut committed_ns = Vec::with_capacity(N);
        for i in 0..(WARMUP + N) {
            let key = make_key(&format!("accord{i}"));
            let t = accord_ts(10_000 + i as u64);
            let m = encoded_mutation(
                key,
                format!("v{i}").as_bytes(),
                10_000 + i as i64,
                t,
                vec![],
            );
            let t0 = std::time::Instant::now();
            applier
                .apply(txn(1, 10_000 + i as u64), m)
                .expect("accord apply");
            let ev = committed
                .recv()
                .await
                .expect("CommittedToCluster delivered");
            let dt = t0.elapsed();
            assert_eq!(ev.stream, ferrosa_cdc::CdcStream::CommittedToCluster);
            assert_eq!(
                ev.accord_ts,
                Some(t),
                "committed event carries the accord ts"
            );
            // Drain the WrittenOnNode the inner write produced, so the local
            // subscriber does not lag.
            local.recv().await.expect("inner WrittenOnNode");
            if i >= WARMUP {
                committed_ns.push(dt.as_nanos() as u64);
            }
        }

        report("local commit (WrittenOnNode)", &mut local_ns);
        report("full accord (CommittedToCluster)", &mut committed_ns);
        assert_eq!(local_ns.len(), N);
        assert_eq!(committed_ns.len(), N);
    }

    // -----------------------------------------------------------------------
    // MULTI-NODE model: two nodes, each with its own StorageEngine + push CDC
    // bus. Node A takes local writes (WrittenOnNode); node B is a replica that
    // applies cluster-committed writes via the real Accord apply path
    // (CdcPublishingApplier -> CommittedToCluster). Subscribers on each node
    // measure write->deliver latency, PROVING delivery is event-driven push:
    //   * delivery is dominated by the commit cost, with NO poll-interval floor;
    //   * a committed write's event is already queued when its apply returns;
    //     a poll-based CDC would deliver it at a later tick.
    //
    // (A fully network-formed cluster latency number additionally needs the
    // live-infra cluster harness; this models the replica apply + CDC fan-out,
    // which is where CommittedToCluster actually fires on a cluster commit.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multinode_subscribe_is_realtime_push_not_poll() {
        // --- Two independent nodes. ---
        let (engine_a, _da) = make_engine();
        let bus_a = ferrosa_cdc::CdcBus::new(8192);
        engine_a.set_cdc_bus(bus_a.clone());
        let (engine_b, _db) = make_engine();
        let bus_b = ferrosa_cdc::CdcBus::new(8192);
        engine_b.set_cdc_bus(bus_b.clone());

        // Two subscriber connections, one per node.
        let mut sub_a_local = bus_a.subscribe(ferrosa_cdc::CdcStream::WrittenOnNode);
        let mut sub_b_committed = bus_b.subscribe(ferrosa_cdc::CdcStream::CommittedToCluster);

        // Node B applies cluster-committed writes (replica apply path).
        let applier_b =
            CdcPublishingApplier::new(Arc::new(EngineStorageApplier::new(engine_b.clone())), bus_b);

        const N: usize = 200;
        let mut a_local_ns = Vec::with_capacity(N);
        let mut b_committed_ns = Vec::with_capacity(N);
        for i in 0..N {
            // Local commit on node A -> WrittenOnNode delivered to A's subscriber.
            let m_a = Mutation::new(
                KS.to_string(),
                TABLE.to_string(),
                make_key(&format!("a{i}")),
                vec![Arc::new(make_row(
                    format!("v{i}").as_bytes(),
                    1_000 + i as i64,
                ))],
                1_000 + i as i64,
            );
            let t0 = std::time::Instant::now();
            engine_a
                .write_atomic_batch(vec![m_a])
                .expect("node A write");
            sub_a_local.recv().await.expect("A WrittenOnNode delivered");
            a_local_ns.push(t0.elapsed().as_nanos() as u64);

            // Cluster-committed apply on node B -> CommittedToCluster to B's sub.
            let t = accord_ts(100_000 + i as u64);
            let m_b = encoded_mutation(
                make_key(&format!("b{i}")),
                format!("v{i}").as_bytes(),
                100_000 + i as i64,
                t,
                vec![],
            );
            let t1 = std::time::Instant::now();
            applier_b
                .apply(txn(2, 100_000 + i as u64), m_b)
                .expect("node B apply");
            sub_b_committed
                .recv()
                .await
                .expect("B CommittedToCluster delivered");
            b_committed_ns.push(t1.elapsed().as_nanos() as u64);
        }
        report("node A local-commit (WrittenOnNode)", &mut a_local_ns);
        report(
            "node B cluster-committed (CommittedToCluster)",
            &mut b_committed_ns,
        );

        // --- Push-vs-poll discriminator: the apply itself delivers the event, so
        //     it is already in the subscriber's queue when the apply returns. A
        //     poll-based CDC would deliver it at some later tick. No clock: a slow
        //     disk makes the apply slow, not the delivery late. ---
        let t = accord_ts(900_000);
        let m = encoded_mutation(make_key("idle"), b"x", 900_000, t, vec![]);
        applier_b
            .apply(txn(2, 900_000), m)
            .expect("post-idle apply");
        let ev = sub_b_committed
            .try_recv()
            .expect("the committed event is queued before the apply returns");
        assert_eq!(ev.accord_ts, Some(t));
    }
}

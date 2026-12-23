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

//! PostgreSQL-only MVCC snapshots and optimistic serializability validation.
//!
//! CQL transactions are coordinated by Accord. This manager is deliberately
//! separate: it versions PostgreSQL row images and tracks the oldest live
//! PostgreSQL snapshot.
//! Runtime bounds cover scan buffering and snapshot retention; malformed
//! environment settings log and use defaults. There is deliberately NO bound on
//! a transaction's write count: the front end's write-set SPILLS to disk (see
//! `txn_write_set`), so the retired `FERROSA_POSTGRES_MAX_TXN_WRITES` knob is gone.
//! Last revised: 2026-10-24
//! Last changed: Persistent snapshot roots with per-scope apply reservations.

#[path = "writer_ownership.rs"]
pub(crate) mod writer_ownership;

use std::collections::HashMap;
use std::collections::HashSet;
use std::env;
use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use arc_swap::ArcSwap;
use imbl::{HashMap as PersistentMap, HashSet as PersistentSet, OrdMap};
use std::time::{Duration, Instant};

use ferrosa_common::accord::{Timestamp, TxnId};
use ferrosa_sql::{Row, Value};
use ferrosa_storage::commitlog::Mutation;

pub(crate) const DEFAULT_SCAN_BUFFER_ROWS: usize = 64;
const DEFAULT_MAX_SNAPSHOT_AGE: Duration = Duration::from_secs(600);
const DEFAULT_SNAPSHOT_REAPER_INTERVAL: Duration = Duration::from_secs(1);
const SCAN_BUFFER_ROWS_ENV: &str = "FERROSA_POSTGRES_SCAN_BUFFER_ROWS";
const MAX_SNAPSHOT_AGE_MS_ENV: &str = "FERROSA_POSTGRES_MVCC_MAX_SNAPSHOT_AGE_MS";
const SNAPSHOT_REAPER_INTERVAL_MS_ENV: &str = "FERROSA_POSTGRES_MVCC_SNAPSHOT_REAPER_INTERVAL_MS";
/// Enables per-`COMMIT` phase timing and resident-history accounting. Off by
/// default: the counters are relaxed atomics, but a disabled run must not pay
/// even that on the hot path.
const COMMIT_PROFILE_ENV: &str = "FERROSA_PG_COMMIT_PROFILE";

/// Per-phase wall-clock and resident-history accounting for the PostgreSQL MVCC
/// apply seam. These answer, with evidence rather than a guess, how a large
/// transaction's commit cost and resident memory split between the four
/// candidates: the version-history insert itself, distributed (Accord)
/// registration, the apply fan-out, and row decode/encode.
#[derive(Default)]
pub(crate) struct MvccProfile {
    enabled: AtomicBool,
    /// `prepare_postgres_apply` — decode metadata + insert history.
    prepare_calls: AtomicU64,
    prepare_ns: AtomicU64,
    prepare_decoded: AtomicU64,
    /// `record_applied_accord_commit` — decode metadata + insert history.
    apply_calls: AtomicU64,
    apply_ns: AtomicU64,
    apply_decoded: AtomicU64,
    /// Time spent inside `prune_versions`.
    prune_calls: AtomicU64,
    prune_ns: AtomicU64,
    /// Versions inserted into either history map (keyed insert of a cloned Row).
    versions_inserted: AtomicU64,
}

impl MvccProfile {
    fn from_env() -> Self {
        let profile = Self::default();
        profile
            .enabled
            .store(env::var_os(COMMIT_PROFILE_ENV).is_some(), Ordering::Relaxed);
        profile
    }

    fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    fn add(counter: &AtomicU64, nanos: u64) {
        counter.fetch_add(nanos, Ordering::Relaxed);
    }
}

/// Resident byte accounting for the two MVCC history maps, plus the entry
/// counts needed to read the numbers as a per-key cost. The byte figure is a
/// deterministic ESTIMATE of row payloads and logical key bytes (not HAMT
/// structural overhead or an allocator probe): it is meant to compare before/after and to separate MVCC history
/// residency from the rest of the process, not to be byte-exact.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct MvccHistoryStats {
    pub local_keys: usize,
    pub local_versions: usize,
    pub local_bytes: usize,
    pub distributed_keys: usize,
    pub distributed_versions: usize,
    pub distributed_bytes: usize,
    pub applied_accord_txns: usize,
}

impl MvccHistoryStats {
    pub(crate) fn total_keys(&self) -> usize {
        self.local_keys + self.distributed_keys
    }

    pub(crate) fn total_versions(&self) -> usize {
        self.local_versions + self.distributed_versions
    }

    pub(crate) fn total_bytes(&self) -> usize {
        self.local_bytes + self.distributed_bytes
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MvccConfig {
    scan_buffer_rows: usize,
    max_snapshot_age: Duration,
    snapshot_reaper_interval: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MvccConfigError(String);

impl fmt::Display for MvccConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for MvccConfigError {}

impl Default for MvccConfig {
    fn default() -> Self {
        Self {
            scan_buffer_rows: DEFAULT_SCAN_BUFFER_ROWS,
            max_snapshot_age: DEFAULT_MAX_SNAPSHOT_AGE,
            snapshot_reaper_interval: DEFAULT_SNAPSHOT_REAPER_INTERVAL,
        }
    }
}

impl MvccConfig {
    fn from_overrides(
        scan_buffer_rows: Option<&str>,
        max_snapshot_age_ms: Option<&str>,
        snapshot_reaper_interval_ms: Option<&str>,
    ) -> Result<Self, MvccConfigError> {
        let defaults = Self::default();
        let scan_buffer_rows = parse_positive_usize(
            SCAN_BUFFER_ROWS_ENV,
            scan_buffer_rows,
            defaults.scan_buffer_rows,
        )?;
        let max_snapshot_age = parse_positive_duration(
            MAX_SNAPSHOT_AGE_MS_ENV,
            max_snapshot_age_ms,
            defaults.max_snapshot_age,
        )?;
        let snapshot_reaper_interval = parse_positive_duration(
            SNAPSHOT_REAPER_INTERVAL_MS_ENV,
            snapshot_reaper_interval_ms,
            defaults.snapshot_reaper_interval,
        )?;
        Ok(Self {
            scan_buffer_rows,
            max_snapshot_age,
            snapshot_reaper_interval,
        })
    }

    fn from_env() -> Self {
        fn read(name: &str) -> Result<Option<String>, MvccConfigError> {
            match env::var(name) {
                Ok(value) => Ok(Some(value)),
                Err(env::VarError::NotPresent) => Ok(None),
                Err(error) => Err(MvccConfigError(format!("could not read {name}: {error}"))),
            }
        }

        let overrides = (|| {
            let scan_buffer_rows = read(SCAN_BUFFER_ROWS_ENV)?;
            let max_snapshot_age_ms = read(MAX_SNAPSHOT_AGE_MS_ENV)?;
            let snapshot_reaper_interval_ms = read(SNAPSHOT_REAPER_INTERVAL_MS_ENV)?;
            Self::from_overrides(
                scan_buffer_rows.as_deref(),
                max_snapshot_age_ms.as_deref(),
                snapshot_reaper_interval_ms.as_deref(),
            )
        })();
        match overrides {
            Ok(config) => config,
            Err(error) => {
                tracing::error!(%error, "invalid PostgreSQL MVCC configuration; using defaults");
                Self::default()
            }
        }
    }
}

fn parse_positive_usize(
    name: &str,
    value: Option<&str>,
    default: usize,
) -> Result<usize, MvccConfigError> {
    let Some(value) = value else {
        return Ok(default);
    };
    let parsed = value
        .parse::<usize>()
        .map_err(|error| MvccConfigError(format!("invalid {name} value {value:?}: {error}")))?;
    if parsed == 0 {
        return Err(MvccConfigError(format!("{name} must be greater than zero")));
    }
    Ok(parsed)
}

fn parse_positive_duration(
    name: &str,
    value: Option<&str>,
    default: Duration,
) -> Result<Duration, MvccConfigError> {
    let Some(value) = value else {
        return Ok(default);
    };
    let millis = value
        .parse::<u64>()
        .map_err(|error| MvccConfigError(format!("invalid {name} value {value:?}: {error}")))?;
    if millis == 0 {
        return Err(MvccConfigError(format!("{name} must be greater than zero")));
    }
    Ok(Duration::from_millis(millis))
}

/// A PostgreSQL transaction's buffered storage mutation. It is applied only
/// by the PostgreSQL MVCC commit path; Cassandra's Accord buffers are separate.
#[derive(Clone, Debug)]
pub struct PgWrite(pub(crate) Mutation, pub(crate) uuid::Uuid);

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct RowKey {
    pub(crate) table: Arc<str>,
    pub(crate) table_id: uuid::Uuid,
    pub(crate) key: Arc<[Value]>,
}

// Query a reservation by borrowed SQL values, including wide text keys.
// Keep the field order identical to RowKey's derived Hash and Eq.
trait KeyParts {
    fn parts(&self) -> (&str, uuid::Uuid, &[Value]);
}
impl KeyParts for RowKey {
    fn parts(&self) -> (&str, uuid::Uuid, &[Value]) {
        (&self.table, self.table_id, &self.key)
    }
}
impl KeyParts for (&str, uuid::Uuid, &[Value]) {
    fn parts(&self) -> (&str, uuid::Uuid, &[Value]) {
        *self
    }
}
impl<'a> std::borrow::Borrow<dyn KeyParts + 'a> for RowKey {
    fn borrow(&self) -> &(dyn KeyParts + 'a) {
        self
    }
}
impl std::hash::Hash for dyn KeyParts + '_ {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.parts().hash(h);
    }
}
impl PartialEq for dyn KeyParts + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}
impl Eq for dyn KeyParts + '_ {}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RowChange {
    pub table: String,
    pub table_id: uuid::Uuid,
    pub key: Vec<Value>,
    pub partition_key: Vec<u8>,
    pub before: Option<Row>,
    pub after: Option<Row>,
}

/// Local versions have no replication envelope. Only an immutable relation
/// name and its incarnation are needed to locate the version tree.
pub(crate) struct LocalChange {
    key: RowKey,
    before: SharedRow,
    after: SharedRow,
}

fn freeze_row(row: Row) -> Arc<[Value]> {
    row.0.into()
}

impl LocalChange {
    pub(crate) fn new(
        table: Arc<str>,
        table_id: uuid::Uuid,
        key: impl Into<Arc<[Value]>>,
        before: Option<Row>,
        after: SharedRow,
    ) -> Self {
        #[cfg(test)]
        LOCAL_WRAPPERS.set(LOCAL_WRAPPERS.get() + 1);
        Self {
            key: RowKey {
                table,
                table_id,
                key: key.into(),
            },
            before: before.map(freeze_row),
            after,
        }
    }
}

// Immutable HAMT paths and row payloads are structurally shared. A snapshot
// owns its root through the registry; expiry drops ownership without a sweep.
// None is a tracked absence. The outer Option returned by row() distinguishes
// it from an untracked key that must fall through to physical storage.
pub(crate) type SharedRow = Option<Arc<[Value]>>;

/// A single-table insert overlay already owns the distinct keys and final
/// images. Keep it intact for CAS retries. General batches preserve order.
pub(crate) enum LocalBatch {
    Ordered(Vec<LocalChange>),
    Overlay(RelationId, HashMap<Arc<[Value]>, SharedRow>),
}

#[derive(Clone, Copy)]
enum Group<'a> {
    Ordered(&'a [LocalChange]),
    Overlay(&'a HashMap<Arc<[Value]>, SharedRow>),
}

struct Image<'a> {
    key: &'a Arc<[Value]>,
    before: Option<&'a Arc<[Value]>>,
    after: &'a SharedRow,
}

impl<'a> Group<'a> {
    fn rows(self) -> impl Iterator<Item = Image<'a>> + Clone {
        let (ordered, overlay) = match self {
            Self::Ordered(rows) => (rows, None),
            Self::Overlay(map) => (&[][..], Some(map)),
        };
        ordered
            .iter()
            .map(|c| Image {
                key: &c.key.key,
                before: c.before.as_ref(),
                after: &c.after,
            })
            .chain(overlay.into_iter().flatten().map(|(key, after)| Image {
                key,
                before: None,
                after,
            }))
    }
}
impl LocalBatch {
    fn len(&self) -> usize {
        match self {
            Self::Ordered(v) => v.len(),
            Self::Overlay(_, map) => map.len(),
        }
    }

    fn groups(&self) -> impl Iterator<Item = (RelationId, Group<'_>)> {
        let (ordered, overlay) = match self {
            Self::Ordered(v) => (v.as_slice(), None),
            Self::Overlay(rel, map) => (&[][..], Some((rel.clone(), Group::Overlay(map)))),
        };
        ordered
            .chunk_by(|a, b| a.key.table_id == b.key.table_id && a.key.table == b.key.table)
            .map(|g| {
                let k = &g[0].key;
                ((k.table.clone(), k.table_id), Group::Ordered(g))
            })
            .chain(overlay)
    }

    fn write_keys(&self) -> HashSet<RowKey> {
        let mut keys = HashSet::with_capacity(self.len());
        for ((table, table_id), group) in self.groups() {
            keys.extend(group.rows().map(|r| RowKey {
                table: table.clone(),
                table_id,
                key: r.key.clone(),
            }));
        }
        keys
    }
}

// Absence from BOTH version trees proves that this batch has no newer
// versions. The proof belongs to this candidate root and is repeated on CAS.
fn fresh_relation(state: &State, changes: &LocalBatch, distinct: usize) -> Option<RelationId> {
    if changes.len() != distinct {
        return None;
    }
    let mut runs = changes.groups();
    let (relation, group) = runs.next()?;
    if runs.next().is_some() {
        return None;
    }
    let existing = state.local.get(&relation);
    let cluster = state.cluster.get(&relation);
    group
        .rows()
        .all(|c| {
            #[cfg(test)]
            CONFLICT_PROBES.set(CONFLICT_PROBES.get() + 1);
            c.before.is_none()
                && c.after.is_some()
                && !existing.is_some_and(|t| t.contains_key(c.key))
                && !cluster.is_some_and(|t| t.contains_key(c.key))
        })
        .then_some(relation)
}

fn pending_absence(state: &State, relation: &RelationId, key: &[Value]) -> bool {
    let probe = (relation.0.as_ref(), relation.1, key);
    state
        .reservations
        .values()
        .any(|r| r.fresh.as_ref() == Some(relation) && r.writes.contains(&probe as &dyn KeyParts))
}

/// Focus mutable paths only when first-touch baselines are actually missing.
/// Already-versioned writes must not detach a shared snapshot just to look up keys.
fn reserve_baselines(state: &mut State, relation: RelationId, group: Group<'_>) {
    let existing = state.local.get(&relation);
    let Some(start) = group
        .rows()
        .position(|change| !existing.is_some_and(|table| table.contains_key(change.key)))
    else {
        return;
    };
    let cluster = state.cluster.get(&relation);
    let table = state.local.entry(relation.clone()).or_default();
    let keys = state.keys.entry(relation.clone()).or_default();
    for change in group.rows().skip(start) {
        let key = change.key;
        if table.contains_key(key) {
            continue;
        }
        if !cluster.is_some_and(|rows| rows.contains_key(key)) {
            keys.push_back(Arc::clone(key));
        }
        // An unrelated commit epoch must not manufacture a write conflict if
        // physical apply fails. Older readers resolve known absence via the head.
        let baseline = LocalVersion {
            xmin: 0,
            row: change.before.cloned(),
            baseline_absent: change.before.is_none(),
        };
        if !baseline.baseline_absent {
            for (_, active) in state.active_snapshots.iter_mut() {
                if active.cluster_ts.is_some() {
                    continue;
                }
                active
                    .late
                    .entry(relation.clone())
                    .or_default()
                    .entry(Arc::clone(key))
                    .or_insert_with(|| baseline.clone());
            }
        }
        table.insert(Arc::clone(key), baseline);
    }
}

/// Point reads grow persistently across statements. A reservation already knows
/// its entire write batch, so publish that immutable set in one allocation for
/// the buckets instead of allocating HAMT paths for every key. Never mutate
/// published buckets, including after a failed apply or a CAS retry.
#[derive(Clone, Default)]
struct RowKeys {
    points: PersistentSet<RowKey>,
    batch: Option<Arc<HashSet<RowKey>>>,
}

impl RowKeys {
    fn contains(&self, key: &RowKey) -> bool {
        self.points.contains(key) || self.batch.as_ref().is_some_and(|b| b.contains(key))
    }

    fn iter(&self) -> impl Iterator<Item = &RowKey> {
        self.points
            .iter()
            .chain(self.batch.iter().flat_map(|b| b.iter()))
    }

    fn include_batch(&mut self, batch: &Arc<HashSet<RowKey>>) {
        // Reusing a snapshot after a failed commit must retain its old dependencies.
        if let Some(previous) = self.batch.replace(batch.clone()) {
            self.points.extend(previous.iter().cloned());
        }
    }
}
type RelationId = (Arc<str>, uuid::Uuid);
type TableRows<V> = PersistentMap<RelationId, PersistentMap<Arc<[Value]>, V>>;
type LocalRows = TableRows<LocalVersion>;
// Execution time orders visibility. A transaction's creation ID may sort
// differently, so it must never serve as the cluster snapshot horizon.
type ClusterRows = TableRows<OrdMap<Timestamp, ClusterVersion>>;

#[derive(Clone)]
struct ClusterVersion {
    // One shared ID for every row in this publication. Before-images from
    // physical storage predate tracking and have no known creator.
    xmin: Option<Arc<TxnId>>,
    row: SharedRow,
}

#[derive(Clone)]
struct LocalVersion {
    /// Commit order within this manager. Zero predates local MVCC tracking.
    /// This is not an on-disk XID or an Accord timestamp.
    xmin: u64,
    row: SharedRow,
    /// A snapshot root missing this key predates its first admission to local
    /// MVCC, when physical storage also had no row. Preserve that fact across
    /// later head updates instead of inserting None into every older root.
    baseline_absent: bool,
}
impl LocalVersion {
    fn visible_at(&self, snapshot: &MvccSnapshot) -> bool {
        self.xmin <= snapshot.read_ts
    }
}

/// Original snapshot lifetime, shared with local ownership and the idle session.
/// Expiry requests cleanup only in cancellable phases; it never revokes a lease
/// from an applying commit. Notifications occur after a successful metadata CAS.
pub(crate) struct TransactionLifetime {
    deadline: Instant,
    expired: AtomicBool,
    wake: tokio::sync::Notify,
}
impl TransactionLifetime {
    pub(crate) fn is_expired(&self) -> bool {
        self.expired.load(Ordering::Acquire) || Instant::now() >= self.deadline
    }

    fn expire(&self) {
        self.expired.store(true, Ordering::Release);
        self.wake.notify_waiters();
    }

    pub(crate) async fn until_expired(&self) {
        let notified = self.wake.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_expired() {
            return;
        }
        tokio::select! {
            () = &mut notified => {},
            () = tokio::time::sleep_until(self.deadline.into()) => {},
        }
    }
}

#[derive(Clone)]
struct ActiveSnapshot {
    cluster_ts: Option<Timestamp>,
    started_at: Instant,
    lifetime: Arc<TransactionLifetime>,
    local: LocalRows,
    // Before-images for physical keys first tracked after this snapshot.
    // Keep the captured table root untouched when adding a late baseline.
    late: LocalRows,
    cluster: ClusterRows,
    reads: RowKeys,
    relations: PersistentMap<String, uuid::Uuid>,
}
#[derive(Clone)]
struct Reservation {
    /// Every row is a new local key in this relation. The existing write
    /// set masks physical storage until the same CAS publishes all versions.
    fresh: Option<RelationId>,
    writes: Arc<HashSet<RowKey>>,
    reads: RowKeys,
    tables: HashSet<RelationId>,
}
#[derive(Clone, Default)]
struct State {
    commit_seq: u64,
    next_snapshot_id: u64,
    active_snapshots: PersistentMap<u64, ActiveSnapshot>,
    local: LocalRows,
    cluster: ClusterRows,
    cluster_applied: TableRows<Timestamp>,
    // Append once on first admission to either local or Accord history.
    // A scan needs only an immutable sequence, never a second point index.
    keys: PersistentMap<RelationId, imbl::Vector<Arc<[Value]>>>,
    reservations: PersistentMap<u64, Reservation>,
    applied_accord_txns: PersistentSet<(TxnId, Timestamp)>,
    table_epochs: PersistentMap<RelationId, u64>,

    /// The newest Accord timestamp applied locally (synthetic 0 before any).
    max_applied_cluster_ts: Option<Timestamp>,
    /// Floors of cluster snapshots whose Accord barrier is in flight
    /// ([`MvccManager::reserve_cluster_snapshot_floor`]): head compaction keeps, per
    /// key, the newest version at or before the lowest floor.
    snapshot_floors: PersistentMap<u64, Timestamp>,
    // Only keys where a pending barrier has delayed head reclamation.
    delayed: PersistentMap<RelationId, PersistentSet<Arc<[Value]>>>,
    next_floor_id: u64,
}

impl State {
    fn publish_epoch(&mut self, relation: RelationId) {
        if self.table_epochs.get(&relation) != Some(&self.commit_seq) {
            #[cfg(test)]
            EPOCH_WRITES.set(EPOCH_WRITES.get() + 1);
            self.table_epochs.insert(relation, self.commit_seq);
        }
    }
}

/// Atomic persistent metadata publication. Physical storage/WAL work remains
/// external, with no metadata mutex or global pending owner held across it.
pub struct MvccManager {
    pub(crate) writers: writer_ownership::WriterLocks,
    state: Arc<ArcSwap<State>>,
    next_reservation: AtomicU64,
    config: MvccConfig,
    profile: Arc<MvccProfile>,
    schema: std::sync::OnceLock<Arc<ferrosa_schema::Schema>>,
}

#[cfg(test)]
thread_local! {
 pub(crate) static TABLE_EDITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static EPOCH_WRITES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
 pub(crate) static DUPLICATE_KEYS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
#[cfg(test)]
thread_local! {
    pub(crate) static AFTER_APPLY: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static BEFORE_CAS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    static AFTER_LIVENESS: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = const { std::cell::RefCell::new(None) };
    pub(crate) static LOCAL_WRAPPERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CONFLICT_PROBES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CAS_RETRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Retry pure metadata only. Never invoke storage or a user callback here.
fn update<R>(state: &ArcSwap<State>, f: impl Fn(&mut State) -> R) -> R {
    loop {
        let old = state.load_full();
        let mut next = (*old).clone();
        let result = f(&mut next);
        #[cfg(test)]
        {
            let hook = BEFORE_CAS.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook {
                hook();
            }
        }
        let previous = state.compare_and_swap(&old, Arc::new(next));
        if Arc::ptr_eq(&old, &previous) {
            #[cfg(test)]
            PUBLICATIONS.set(PUBLICATIONS.get() + 1);
            return result;
        }
        #[cfg(test)]
        CAS_RETRIES.with(|retries| retries.set(retries.get() + 1));
    }
}

struct ApplyReservation<'a> {
    manager: &'a MvccManager,
    id: u64,
    armed: bool,
}
impl Drop for ApplyReservation<'_> {
    fn drop(&mut self) {
        if self.armed {
            update(&self.manager.state, |state| {
                // A failed apply may have reached storage. Keep masking its
                // physical rows even after releasing the reservation.
                if let Some(r) = state.reservations.remove(&self.id) {
                    if let Some(rel) = r.fresh {
                        let table = state.local.entry(rel).or_default();
                        for key in r.writes.iter() {
                            table.insert(
                                key.key.clone(),
                                LocalVersion {
                                    xmin: 0,
                                    row: None,
                                    baseline_absent: true,
                                },
                            );
                        }
                    }
                }
            });
        }
    }
}

impl Default for MvccManager {
    fn default() -> Self {
        Self::with_config(MvccConfig::default())
    }
}

#[derive(Clone)]
pub(crate) struct MvccSnapshot {
    id: u64,
    read_ts: u64,
    cluster_ts: Option<Timestamp>,
    _lease: Arc<SnapshotLease>,
    pub(crate) lifetime: Arc<TransactionLifetime>,
}

impl MvccSnapshot {
    pub(crate) fn cluster_timestamp(&self) -> Option<Timestamp> {
        self.cluster_ts
    }
}

struct SnapshotLease {
    id: u64,
    state: Weak<ArcSwap<State>>,
}

/// A cluster snapshot whose Accord barrier is in flight. Its barrier timestamp will be
/// newer than every commit applied locally BEFORE the barrier started (the barrier
/// conflicts with every PostgreSQL commit on the shared barrier key), but commits newer
/// than the barrier may be applied locally before the snapshot is registered. While
/// this floor is held, head compaction keeps the version such a snapshot needs: the
/// newest one at or before the floor. Dropped once the snapshot is registered (it
/// then owns its own root) or the barrier failed.
pub(crate) struct SnapshotFloor {
    id: u64,
    state: Weak<ArcSwap<State>>,
}

/// Keep every unresolved newer image and the predecessor needed by the
/// earliest pending barrier. Return true only when the floor pins history.
fn trim_head(
    versions: &mut OrdMap<Timestamp, ClusterVersion>,
    latest: Timestamp,
    floor: Option<Timestamp>,
) -> bool {
    let cutoff = floor
        .and_then(|at| {
            versions
                .range(..=at.min(latest))
                .next_back()
                .map(|(ts, _)| *ts)
        })
        .unwrap_or(latest);
    while let Some(ts) = versions
        .iter()
        .next()
        .map(|(ts, _)| *ts)
        .filter(|ts| *ts < cutoff)
    {
        versions.remove(&ts);
    }
    cutoff < latest
}

impl State {
    fn release_floor(&mut self, id: u64) {
        let Some(old) = self.snapshot_floors.remove(&id) else {
            return;
        };
        let floor = self.snapshot_floors.values().min().copied();
        if floor.is_some_and(|next| next <= old) {
            return;
        }
        for (table, keys) in std::mem::take(&mut self.delayed) {
            for key in keys {
                let latest = self.cluster_applied[&table][&key];
                let versions = self.cluster.get_mut(&table).unwrap().get_mut(&key).unwrap();
                if trim_head(versions, latest, floor) {
                    self.delayed.entry(table.clone()).or_default().insert(key);
                }
            }
        }
    }

    /// A snapshot created during a barrier can inherit multiple versions of
    /// touched keys. It only needs the one visible at its fixed timestamp.
    fn cluster_root_at(&self, at: Timestamp) -> ClusterRows {
        let mut root = self.cluster.clone();
        for (table, keys) in &self.delayed {
            for key in keys {
                let versions = root.get_mut(table).unwrap().get_mut(key).unwrap();
                *versions = versions
                    .range(..=at)
                    .next_back()
                    .map(|(ts, v)| OrdMap::unit(*ts, v.clone()))
                    .unwrap_or_default();
            }
        }
        root
    }
}

impl Drop for SnapshotFloor {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            update(&state, |state| {
                state.release_floor(self.id);
            });
        }
    }
}

impl Drop for SnapshotLease {
    fn drop(&mut self) {
        if let Some(state) = self.state.upgrade() {
            update(&state, |state| {
                state.active_snapshots.remove(&self.id);
            });
        }
    }
}

impl MvccManager {
    /// Build a manager using validated runtime environment settings. Invalid
    /// values are logged and the full default set is used.
    pub fn from_env() -> Self {
        Self::with_config(MvccConfig::from_env())
    }

    fn with_config(config: MvccConfig) -> Self {
        Self {
            writers: Default::default(),
            state: Arc::new(ArcSwap::from_pointee(State::default())),
            next_reservation: AtomicU64::new(1),
            config,
            profile: Arc::new(MvccProfile::from_env()),
            schema: std::sync::OnceLock::new(),
        }
    }

    /// Attach the shared schema before registering the replica apply observer.
    pub fn attach_schema(&self, schema: Arc<ferrosa_schema::Schema>) {
        let existing = self.schema.get_or_init(|| schema.clone());
        assert!(
            Arc::ptr_eq(existing, &schema),
            "MVCC manager attached to another schema"
        );
    }

    pub(crate) fn bind_relation(
        &self,
        snapshot: &MvccSnapshot,
        table: &str,
        id: uuid::Uuid,
    ) -> Result<(), MvccCommitError> {
        // A stale statement must never retire the replacement's heads. Resolve
        // against the authority while fencing schema mutation through this CAS.
        let _lifecycle = self.schema.get().map(|schema| schema.lifecycle_read());
        if let Some(schema) = self.schema.get() {
            if !schema
                .snapshot()
                .tables
                .values()
                .any(|meta| meta.id == id && format!("{}.{}", meta.keyspace, meta.name) == table)
            {
                return Err(MvccCommitError::SerializationFailure);
            }
        }
        {
            let state = self.state.load();
            let active = state
                .active_snapshots
                .get(&snapshot.id)
                .ok_or(MvccCommitError::SnapshotExpired)?;
            if active.relations.get(table) == Some(&id) {
                return Ok(());
            }
        }
        update(&self.state, |state| {
            let active = state
                .active_snapshots
                .get_mut(&snapshot.id)
                .ok_or(MvccCommitError::SnapshotExpired)?;
            if active.relations.get(table).is_some_and(|old| *old != id) {
                return Err(MvccCommitError::SerializationFailure);
            }
            active.relations.insert(table.to_owned(), id);
            // Drop only retired heads. Retained snapshots continue owning their
            // immutable roots until expiry/release; unrelated histories stay put.
            let retired: Vec<_> = state
                .keys
                .keys()
                .filter(|(name, old_id)| name.as_ref() == table && *old_id != id)
                .cloned()
                .collect();
            for relation in retired {
                state.keys.remove(&relation);
                state.local.remove(&relation);
                state.cluster.remove(&relation);
                state.cluster_applied.remove(&relation);
                state.delayed.remove(&relation);
                state.table_epochs.remove(&relation);
            }
            Ok(())
        })
    }

    /// Caller holds a schema lifecycle lease through physical apply.
    pub(crate) fn validate_relations(
        &self,
        schema: &ferrosa_schema::Schema,
        snapshot: &MvccSnapshot,
    ) -> Result<(), MvccCommitError> {
        let state = self.state.load();
        let active = state
            .active_snapshots
            .get(&snapshot.id)
            .ok_or(MvccCommitError::SnapshotExpired)?;
        let schema = schema.snapshot();
        for (name, id) in &active.relations {
            if !schema.tables.values().any(|table| {
                table.id == *id && format!("{}.{}", table.keyspace, table.name) == *name
            }) {
                return Err(MvccCommitError::SerializationFailure);
            }
        }
        Ok(())
    }

    /// Resident-history accounting: entry counts and an estimated byte cost for
    /// both version maps. Used to attribute the resident term of a large commit
    /// and to prove the size bound holds.
    pub(crate) fn history_stats(&self) -> MvccHistoryStats {
        let state = self.state.load();
        history_stats(&state)
    }

    /// Cumulative per-phase timings since process start, as `(label, calls,
    /// nanos)` triples. Empty unless [`COMMIT_PROFILE_ENV`] was set.
    pub(crate) fn profile_report(&self) -> Vec<(&'static str, u64, u64)> {
        let profile = &self.profile;
        vec![
            (
                "mvcc.prepare_postgres_apply",
                profile.prepare_calls.load(Ordering::Relaxed),
                profile.prepare_ns.load(Ordering::Relaxed),
            ),
            (
                "mvcc.on_postgres_apply",
                profile.apply_calls.load(Ordering::Relaxed),
                profile.apply_ns.load(Ordering::Relaxed),
            ),
            (
                "mvcc.prune_versions",
                profile.prune_calls.load(Ordering::Relaxed),
                profile.prune_ns.load(Ordering::Relaxed),
            ),
        ]
    }

    /// Number of decoded `RowChange`s seen by the apply observer (the row
    /// decode/encode volume the commit pays for).
    pub(crate) fn profile_decoded(&self) -> u64 {
        self.profile
            .prepare_decoded
            .load(Ordering::Relaxed)
            .saturating_add(self.profile.apply_decoded.load(Ordering::Relaxed))
    }

    /// Number of row versions inserted into either history map.
    pub(crate) fn profile_versions_inserted(&self) -> u64 {
        self.profile.versions_inserted.load(Ordering::Relaxed)
    }

    pub(crate) fn scan_buffer_rows(&self) -> usize {
        self.config.scan_buffer_rows
    }

    pub(crate) fn spawn_snapshot_reaper(manager: Arc<Self>) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(manager.config.snapshot_reaper_interval);
            loop {
                interval.tick().await;
                let expired = manager.expire_snapshots_before(Instant::now());
                if expired > 0 {
                    tracing::warn!(
                        expired,
                        "expired PostgreSQL MVCC snapshot(s) past maximum age"
                    );
                }
            }
        })
    }

    fn expire_snapshots_before(&self, now: Instant) -> usize {
        let expired = update(&self.state, |state| {
            let expired: Vec<_> = state
                .active_snapshots
                .iter()
                .filter(|(_, snapshot)| {
                    now.saturating_duration_since(snapshot.started_at)
                        >= self.config.max_snapshot_age
                })
                .map(|(id, snapshot)| (*id, snapshot.lifetime.clone()))
                .collect();
            for (id, _) in &expired {
                state.active_snapshots.remove(id);
            }
            expired
        });
        // CAS retries must never send speculative cancellation notifications.
        for (_, lifetime) in &expired {
            lifetime.expire();
        }
        expired.len()
    }

    #[cfg(test)]
    pub(crate) fn with_max_age_for_test(age: Duration) -> Self {
        Self::with_config(MvccConfig {
            max_snapshot_age: age,
            ..MvccConfig::default()
        })
    }

    #[cfg(test)]
    pub(crate) fn deadline_for_test(&self, snapshot: &MvccSnapshot) -> Instant {
        self.state.load().active_snapshots[&snapshot.id].started_at + self.config.max_snapshot_age
    }

    #[cfg(test)]
    pub(crate) fn expire_all_snapshots_for_test(&self) -> usize {
        self.expire_snapshots_before(
            Instant::now() + self.config.max_snapshot_age + Duration::from_millis(1),
        )
    }

    pub(crate) fn snapshot(&self) -> MvccSnapshot {
        self.snapshot_at(None)
    }

    /// Hold the history a cluster snapshot about to be established will need. Take it
    /// BEFORE driving the snapshot barrier; drop it after
    /// [`Self::snapshot_with_cluster_ts`] registered the snapshot.
    pub(crate) fn reserve_cluster_snapshot_floor(&self) -> SnapshotFloor {
        let id = update(&self.state, |state| {
            state.next_floor_id = state.next_floor_id.wrapping_add(1).max(1);
            let floor = state
                .max_applied_cluster_ts
                .unwrap_or_else(|| Timestamp::synthetic(0));
            state.snapshot_floors.insert(state.next_floor_id, floor);
            state.next_floor_id
        });
        SnapshotFloor {
            id,
            state: Arc::downgrade(&self.state),
        }
    }

    pub(crate) fn snapshot_with_cluster_ts(&self, cluster_ts: Timestamp) -> MvccSnapshot {
        self.snapshot_at(Some(cluster_ts))
    }

    fn snapshot_at(&self, cluster_ts: Option<Timestamp>) -> MvccSnapshot {
        let started_at = Instant::now();
        let lifetime = Arc::new(TransactionLifetime {
            deadline: started_at + self.config.max_snapshot_age,
            expired: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
        });
        let (id, read_ts) = update(&self.state, |state| {
            state.next_snapshot_id = state.next_snapshot_id.wrapping_add(1).max(1);
            let id = state.next_snapshot_id;
            state.active_snapshots.insert(
                id,
                ActiveSnapshot {
                    cluster_ts,
                    started_at,
                    lifetime: lifetime.clone(),
                    // Only one visibility domain is ever consulted. Keeping
                    // both roots would pin unrelated versions until expiry.
                    late: LocalRows::default(),
                    local: if cluster_ts.is_none() {
                        state.local.clone()
                    } else {
                        LocalRows::default()
                    },
                    cluster: if let Some(at) = cluster_ts {
                        state.cluster_root_at(at)
                    } else {
                        ClusterRows::default()
                    },
                    reads: RowKeys::default(),
                    relations: PersistentMap::new(),
                },
            );
            (id, state.commit_seq)
        });
        MvccSnapshot {
            lifetime,
            id,
            read_ts,
            cluster_ts,
            _lease: Arc::new(SnapshotLease {
                id,
                state: Arc::downgrade(&self.state),
            }),
        }
    }

    pub(crate) fn current_commit_seq(&self) -> u64 {
        self.state.load().commit_seq
    }

    pub(crate) fn validate_commit(
        &self,
        snapshot: &MvccSnapshot,
        read_tables: &HashSet<String>,
    ) -> Result<(), MvccCommitError> {
        let state = self.state.load();
        validate_snapshot(&state, snapshot, read_tables, false)
    }

    /// An index over physical storage can narrow a statement snapshot only if
    /// this relation has neither changed nor entered physical apply since it.
    pub(crate) fn relation_stable(
        &self,
        snapshot: &MvccSnapshot,
        table: &str,
        id: uuid::Uuid,
    ) -> bool {
        let state = self.state.load();
        !state
            .table_epochs
            .get(&(Arc::from(table), id))
            .is_some_and(|seq| *seq > snapshot.read_ts)
            && !state
                .reservations
                .values()
                .any(|reservation| reservation.writes.iter().any(|key| key.table_id == id))
    }

    pub(crate) fn relation_changed_since(
        &self,
        snapshot: &MvccSnapshot,
        table: &str,
        id: uuid::Uuid,
    ) -> bool {
        self.state
            .load()
            .table_epochs
            .get(&(Arc::from(table), id))
            .is_some_and(|seq| *seq > snapshot.read_ts)
    }

    /// Whether `snapshot` is still live in this manager. The pre-statement
    /// liveness probe uses this, NOT [`Self::validate_commit`]: a read-set
    /// conflict is a COMMIT-time decision, and must not abort a later read on a
    /// still-valid snapshot (which must keep reading from its BEGIN snapshot).
    pub(crate) fn snapshot_is_active(&self, snapshot: &MvccSnapshot) -> bool {
        let state = self.state.load();
        let active =
            !snapshot.lifetime.is_expired() && state.active_snapshots.contains_key(&snapshot.id);
        #[cfg(test)]
        {
            let hook = AFTER_LIVENESS.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook {
                hook();
            }
        }
        active
    }

    #[cfg(test)]
    pub(crate) fn expire_after_liveness_for_test(manager: Arc<Self>) {
        AFTER_LIVENESS.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                manager.expire_all_snapshots_for_test();
            }))
        });
    }

    /// Record a row read BY KEY under `snapshot`, so commit judges that read at
    /// row granularity instead of by table identity. A snapshot that has already
    /// left `active_snapshots` records nothing: its transaction is over and the
    /// entry would be pruned anyway. Called only for an exact-key point read on
    /// a table's partition key (see `server::track_select_reads`).
    pub(crate) fn record_point_read(&self, snapshot: &MvccSnapshot, row: RowKey) {
        // A snapshot's read set grows monotonically until retirement.
        // An already registered read therefore needs no CAS or path copy.
        if self
            .state
            .load()
            .active_snapshots
            .get(&snapshot.id)
            .is_none_or(|active| active.reads.contains(&row))
        {
            return;
        }
        update(&self.state, |state| {
            if let Some(active) = state.active_snapshots.get_mut(&snapshot.id) {
                // The retry closure must retain both immutable owners.
                active.reads.points.insert(RowKey {
                    table: Arc::clone(&row.table),
                    table_id: row.table_id,
                    key: Arc::clone(&row.key),
                });
            }
        });
    }

    pub(crate) fn table_view(
        &self,
        snapshot: &MvccSnapshot,
        table: &str,
        table_id: uuid::Uuid,
    ) -> MvccTableView {
        MvccTableView {
            state: self.state.clone(),
            snapshot: snapshot.clone(),
            table: (Arc::from(table), table_id),
            schema: self.schema.get().cloned(),
            schema_key: self.schema.get().and_then(|schema| {
                schema
                    .snapshot()
                    .tables
                    .iter()
                    .find(|(_, meta)| {
                        meta.id == table_id && format!("{}.{}", meta.keyspace, meta.name) == table
                    })
                    .map(|(key, _)| key.clone())
            }),
        }
    }

    /// Value-assertion convenience over the real production view iterator.
    #[cfg(test)]
    pub(crate) fn table_overlay(
        &self,
        snapshot: &MvccSnapshot,
        table: &str,
    ) -> Result<HashMap<Vec<Value>, SharedRow>, MvccCommitError> {
        self.table_view(snapshot, table, uuid::Uuid::nil())
            .rows()?
            .map(|image| {
                let (key, row) = image?;
                Ok((key.to_vec(), row))
            })
            .collect()
    }

    // Historical wire-format fixtures also exercise the local reservation logic.
    #[cfg(test)]
    /// Reserve scopes and publish before-images before the single storage effect.
    pub(crate) fn commit(
        &self,
        snapshot: &MvccSnapshot,
        read_tables: &HashSet<String>,
        changes: Vec<RowChange>,
        apply: impl FnOnce() -> Result<(), ferrosa_common::Error>,
    ) -> Result<u64, MvccCommitError> {
        self.commit_local(
            snapshot,
            read_tables,
            changes
                .into_iter()
                .map(|c| {
                    LocalChange::new(
                        c.table.into(),
                        c.table_id,
                        c.key,
                        c.before,
                        c.after.map(freeze_row),
                    )
                })
                .collect(),
            apply,
        )
    }

    /// Reserve scopes and publish before-images before the single storage effect.
    #[cfg(test)]
    pub(crate) fn commit_local(
        &self,
        snapshot: &MvccSnapshot,
        read_tables: &HashSet<String>,
        changes: Vec<LocalChange>,
        apply: impl FnOnce() -> Result<(), ferrosa_common::Error>,
    ) -> Result<u64, MvccCommitError> {
        self.commit_batch(
            std::borrow::Cow::Borrowed(snapshot),
            read_tables,
            LocalBatch::Ordered(changes),
            apply,
        )
    }

    /// Reserve scopes and publish before-images before the single storage effect.
    pub(crate) fn commit_batch(
        &self,
        lease: std::borrow::Cow<'_, MvccSnapshot>,
        read_tables: &HashSet<String>,
        changes: LocalBatch,
        apply: impl FnOnce() -> Result<(), ferrosa_common::Error>,
    ) -> Result<u64, MvccCommitError> {
        let snapshot = lease.as_ref();
        let id = self.next_reservation.fetch_add(1, Ordering::Relaxed);
        // The reservation and every CAS retry reuse the same immutable key bytes.
        let writes: Arc<HashSet<RowKey>> = Arc::new(changes.write_keys());
        update(&self.state, |state| {
            // Attach dependencies to this candidate root before validation.
            // A retry starts from a new root, and a failed validation retains
            // the dependencies just like a failed physical apply.
            if !writes.is_empty() {
                let active = state
                    .active_snapshots
                    .get_mut(&snapshot.id)
                    .ok_or(MvccCommitError::SnapshotExpired)?;
                active.reads.include_batch(&writes);
            }
            // The read set now includes every write, so this is the only
            // version check needed, including on a CAS retry.
            let fresh = fresh_relation(state, &changes, writes.len());
            validate_snapshot(state, snapshot, read_tables, fresh.is_some())?;
            let request = Reservation {
                fresh,
                writes: writes.clone(),
                reads: state.active_snapshots[&snapshot.id].reads.clone(),
                tables: read_tables
                    .iter()
                    .map(|name| {
                        (
                            Arc::from(name.as_str()),
                            state.active_snapshots[&snapshot.id]
                                .relations
                                .get(name)
                                .copied()
                                .unwrap_or_default(),
                        )
                    })
                    .collect(),
            };
            if state
                .reservations
                .values()
                .any(|other| reservations_conflict(&request, other))
            {
                return Err(MvccCommitError::SerializationFailure);
            }
            #[cfg(test)]
            if let LocalBatch::Ordered(changes) = &changes {
                for change in changes {
                    let reserved = writes.get(&change.key).expect("reserved key");
                    if !Arc::ptr_eq(&reserved.key, &change.key.key) {
                        DUPLICATE_KEYS.set(DUPLICATE_KEYS.get() + 1);
                    }
                }
            }
            if let Some(rel) = &request.fresh {
                let keys = state.keys.entry(rel.clone()).or_default();
                for (_, group) in changes.groups() {
                    for change in group.rows() {
                        keys.push_back(change.key.clone());
                    }
                }
            } else {
                for (relation, group) in changes.groups() {
                    reserve_baselines(state, relation, group);
                }
            }
            state.reservations.insert(id, request);
            Ok(())
        })?;
        let mut reservation = ApplyReservation {
            manager: self,
            id,
            armed: true,
        };
        apply().map_err(MvccCommitError::Storage)?;
        #[cfg(test)]
        AFTER_APPLY.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        let (seq, retained) = update(&self.state, |state| {
            // Only COPY hands over its private, single-use snapshot. The
            // reservation has masked the physical inserts throughout apply.
            // Once storage succeeds and no snapshot can see the old state,
            // the storage image suffices, just as after a restart. Recheck
            // inside the CAS loop: a reader may arrive during the write.
            if let Some(rel) = state.reservations[&id].fresh.as_ref() {
                if matches!(lease, std::borrow::Cow::Owned(_))
                    && Arc::strong_count(&snapshot._lease) == 1
                    && snapshot.cluster_ts.is_none()
                    && state.active_snapshots.len() == 1
                    && state.active_snapshots.contains_key(&snapshot.id)
                    && state.snapshot_floors.is_empty()
                    && state.reservations.len() == 1
                    && !state.local.contains_key(rel)
                    && !state.cluster.contains_key(rel)
                    && state
                        .keys
                        .get(rel)
                        .is_some_and(|keys| keys.len() == changes.len())
                {
                    state.commit_seq = state.commit_seq.saturating_add(1);
                    state.keys.remove(rel);
                    state.publish_epoch(rel.clone());
                    state.active_snapshots.remove(&snapshot.id);
                    state.reservations.remove(&id);
                    return (state.commit_seq, 0);
                }
            }
            if changes.len() != 0 {
                state.commit_seq = state.commit_seq.saturating_add(1);
                // Image collection groups by relation. Focus the persistent map
                // once per run, preserving mutation order and older snapshot roots.
                for (relation, group) in changes.groups() {
                    #[cfg(test)]
                    TABLE_EDITS.set(TABLE_EDITS.get() + 1);
                    let fresh = state.reservations[&id].fresh.is_some();
                    let table = state.local.entry(relation.clone()).or_default();
                    for change in group.rows() {
                        if fresh {
                            table.insert(
                                change.key.clone(),
                                LocalVersion {
                                    xmin: state.commit_seq,
                                    row: change.after.clone(),
                                    baseline_absent: true,
                                },
                            );
                            continue;
                        }
                        let version = table
                            .get_mut(change.key)
                            .expect("reservation published the local baseline");
                        // Only the private COW path changes. A delete also gets
                        // a new stamp, so a stale writer conflicts with it.
                        *version = LocalVersion {
                            xmin: state.commit_seq,
                            row: change.after.clone(),
                            baseline_absent: version.baseline_absent,
                        };
                    }
                    state.publish_epoch(relation);
                }
            }
            state.reservations.remove(&id);
            (state.commit_seq, changes.len() as u64)
        });
        reservation.armed = false;
        drop(reservation);
        if self.profile.is_enabled() {
            MvccProfile::add(&self.profile.versions_inserted, retained);
        }
        Ok(seq)
    }

    fn record_applied_accord_commit(
        &self,
        txn_id: TxnId,
        timestamp: Timestamp,
        changes: Vec<RowChange>,
    ) -> u64 {
        let images = cluster_images(txn_id, changes);
        let (seq, inserted) = update(&self.state, |state| {
            if images.is_empty() || state.applied_accord_txns.contains(&(txn_id, timestamp)) {
                return (state.commit_seq, false);
            }
            publish_cluster_images(state, timestamp, &images);
            state.applied_accord_txns.insert((txn_id, timestamp));
            state.max_applied_cluster_ts = Some(
                state
                    .max_applied_cluster_ts
                    .map_or(timestamp, |current| current.max(timestamp)),
            );
            let floor = state.snapshot_floors.values().min().copied();
            state.commit_seq = state.commit_seq.saturating_add(1);
            for (table, key, _, _) in &images {
                state.table_epochs.insert(table.clone(), state.commit_seq);
                let applied = state
                    .cluster_applied
                    .entry(table.clone())
                    .or_default()
                    .entry(key.clone())
                    .or_insert(timestamp);
                *applied = (*applied).max(timestamp);
                let versions = state.cluster.get_mut(table).unwrap().get_mut(key).unwrap();
                if trim_head(versions, *applied, floor) {
                    state
                        .delayed
                        .entry(table.clone())
                        .or_default()
                        .insert(key.clone());
                }
            }
            (state.commit_seq, true)
        });
        if inserted && self.profile.is_enabled() {
            MvccProfile::add(&self.profile.versions_inserted, images.len() as u64);
        }
        seq
    }

    #[cfg(test)]
    pub(crate) fn count_allocations_for_test(f: impl FnOnce()) -> usize {
        tests::allocation_probe::count(f)
    }

    #[cfg(test)]
    pub(crate) fn active_snapshot_count(&self) -> usize {
        self.state.load().active_snapshots.len()
    }
    #[cfg(test)]
    fn retained_version_count(&self) -> usize {
        self.history_stats().local_versions
    }
}

#[derive(Clone)]
pub(crate) struct MvccTableView {
    state: Arc<ArcSwap<State>>,
    snapshot: MvccSnapshot,
    table: RelationId,
    schema: Option<Arc<ferrosa_schema::Schema>>,
    schema_key: Option<(String, String)>,
}
impl MvccTableView {
    pub(crate) fn ensure_active(&self) -> Result<(), MvccCommitError> {
        if let Some(schema) = &self.schema {
            let snapshot = schema.snapshot();
            if self
                .schema_key
                .as_ref()
                .and_then(|key| snapshot.tables.get(key))
                .is_none_or(|table| table.id != self.table.1)
            {
                return Err(MvccCommitError::SerializationFailure);
            }
        }
        if self
            .state
            .load()
            .active_snapshots
            .contains_key(&self.snapshot.id)
        {
            Ok(())
        } else {
            Err(MvccCommitError::SnapshotExpired)
        }
    }

    /// Local snapshot images are immutable and first-touch before-images
    /// can only be added while the snapshot is active. Their cardinality
    /// therefore detects every new visible replacement during a count.
    /// Cluster version chains can change without adding a key.
    pub(crate) fn local_count_stamp(&self) -> Option<(usize, usize)> {
        let state = self.state.load();
        let active = state.active_snapshots.get(&self.snapshot.id)?;
        if active.cluster_ts.is_some() {
            return None;
        }
        // The key directory includes pending inserts before their version
        // tree exists. A length-only stamp cannot certify those counts.
        if state
            .reservations
            .values()
            .any(|r| r.fresh.as_ref() == Some(&self.table))
        {
            return None;
        }
        // Also guard implicit absences recorded only in the live table.
        Some((
            active.local.get(&self.table).map_or(0, PersistentMap::len)
                + active.late.get(&self.table).map_or(0, PersistentMap::len),
            state.local.get(&self.table).map_or(0, PersistentMap::len),
        ))
    }

    pub(crate) fn row(&self, key: &[Value]) -> Result<Option<SharedRow>, MvccCommitError> {
        self.ensure_active()?;
        let state = self.state.load();
        let active = state
            .active_snapshots
            .get(&self.snapshot.id)
            .ok_or(MvccCommitError::SnapshotExpired)?;
        if let Some(ts) = active.cluster_ts {
            match active
                .cluster
                .get(&self.table)
                .and_then(|table| table.get(key))
            {
                Some(versions) => versions
                    .range(..=ts)
                    .next_back()
                    .map(|(_, version)| Some(version.row.as_ref().map(Arc::clone)))
                    .ok_or(MvccCommitError::SnapshotExpired),
                None => Ok(None),
            }
        } else {
            let historical = active
                .local
                .get(&self.table)
                .and_then(|table| table.get(key))
                .or_else(|| {
                    active
                        .late
                        .get(&self.table)
                        .and_then(|table| table.get(key))
                });
            if let Some(version) = historical {
                // Do not expose a future row or fall back to newer physical
                // storage if a root and its visibility horizon disagree.
                if !version.visible_at(&self.snapshot) {
                    return Err(MvccCommitError::SnapshotExpired);
                }
                return Ok(Some(version.row.as_ref().map(Arc::clone)));
            }
            // This root predates a key whose first physical image was absent.
            // Distinguish that known absence from an untracked physical row.
            let absent = state
                .local
                .get(&self.table)
                .and_then(|table| table.get(key))
                .is_some_and(|version| version.baseline_absent);
            Ok((absent || pending_absence(&state, &self.table, key)).then_some(None))
        }
    }
    /// Enumerate a persistent KEY-ONLY root. Each payload is resolved from the
    /// current active registry just before yielding. An unpolled iterator pins
    /// no historical row root, so expiry frees payloads even while it is held.
    pub(crate) fn rows(&self) -> Result<SnapshotRows, MvccCommitError> {
        self.ensure_active()?;
        let keys = self
            .state
            .load()
            .keys
            .get(&self.table)
            .cloned()
            .unwrap_or_default();
        let view = self.clone();
        Ok(Box::new(keys.into_iter().filter_map(
            move |key| match view.row(key.as_ref()) {
                Ok(Some(row)) => Some(Ok((key, row))),
                Ok(None) => None,
                Err(error) => Some(Err(error)),
            },
        )))
    }
}

type SnapshotRows =
    Box<dyn Iterator<Item = Result<(Arc<[Value]>, SharedRow), MvccCommitError>> + Send>;

type ClusterImage = (RelationId, Arc<[Value]>, SharedRow, ClusterVersion);
fn cluster_images(txn_id: TxnId, changes: Vec<RowChange>) -> Vec<ClusterImage> {
    let creator = Arc::new(txn_id);
    changes
        .into_iter()
        .map(|c| {
            (
                (Arc::from(c.table), c.table_id),
                Arc::from(c.key),
                c.before.map(freeze_row),
                ClusterVersion {
                    xmin: Some(Arc::clone(&creator)),
                    row: c.after.map(freeze_row),
                },
            )
        })
        .collect()
}
fn publish_cluster_images(state: &mut State, timestamp: Timestamp, images: &[ClusterImage]) {
    let baseline = Timestamp::synthetic(0);
    for (table, key, before, after) in images {
        if !state
            .cluster
            .get(table)
            .is_some_and(|rows| rows.contains_key(key))
            && !state
                .local
                .get(table)
                .is_some_and(|rows| rows.contains_key(key))
            && !pending_absence(state, table, key)
        {
            state
                .keys
                .entry(table.clone())
                .or_default()
                .push_back(Arc::clone(key));
        }
        let publish = |root: &mut ClusterRows, horizon: Option<Timestamp>| {
            let versions = root
                .entry(table.clone())
                .or_default()
                .entry(key.clone())
                .or_insert_with(|| {
                    OrdMap::unit(
                        baseline,
                        ClusterVersion {
                            xmin: None,
                            row: before.clone(),
                        },
                    )
                });
            let Some(at) = horizon else {
                if !versions.contains_key(&timestamp) {
                    versions.insert(timestamp, after.clone());
                }
                return;
            };
            // An established reader has a fixed horizon. Keep only its best
            // match, even when callbacks arrive out of execution order. An
            // empty history remains tracked so a stale reader fails closed.
            let current = versions.range(..=at).next_back();
            if timestamp <= at && current.is_none_or(|(ts, _)| *ts < timestamp) {
                *versions = OrdMap::unit(timestamp, after.clone());
            } else if versions.len() > 1 || current.is_none() {
                *versions = current
                    .map(|(ts, version)| OrdMap::unit(*ts, version.clone()))
                    .unwrap_or_default();
            }
        };
        // The head keeps unresolved versions and any pending barrier floor.
        publish(&mut state.cluster, None);
        for (_, active) in state.active_snapshots.iter_mut() {
            if let Some(at) = active.cluster_ts {
                publish(&mut active.cluster, Some(at));
            }
        }
    }
}
fn reservations_conflict(a: &Reservation, b: &Reservation) -> bool {
    a.writes.iter().any(|key| {
        b.writes.contains(key)
            || b.reads.contains(key)
            || b.tables.contains(&(key.table.clone(), key.table_id))
    }) || b
        .writes
        .iter()
        .any(|key| a.reads.contains(key) || a.tables.contains(&(key.table.clone(), key.table_id)))
}

impl ferrosa_storage::accord::PostgresMvccApplyObserver for MvccManager {
    fn acquire_postgres_apply(&self, metadata: &[Vec<u8>]) -> Result<Box<dyn Send>, String> {
        let schema = self
            .schema
            .get()
            .ok_or("PostgreSQL MVCC observer has no shared schema")?;
        let lease = schema.lifecycle_read();
        let snapshot = schema.snapshot();
        let current: HashMap<_, _> = snapshot
            .tables
            .values()
            .map(|table| (format!("{}.{}", table.keyspace, table.name), table.id))
            .collect();
        for payload in metadata {
            let (name, id) = crate::row_change_codec::decode_table_identity(payload)?;
            let valid = match current.get(&name) {
                Some(current_id) => *current_id == id,
                None => schema.prepared_relation_matches(&name, id),
            };
            if !valid {
                return Err(format!(
                    "PostgreSQL table incarnation changed: {name} ({id})"
                ));
            }
        }
        Ok(Box::new(lease))
    }

    fn prepare_postgres_apply(
        &self,
        txn_id: TxnId,
        timestamp: Timestamp,
        metadata: &[Vec<u8>],
    ) -> Result<(), String> {
        let started = self.profile.is_enabled().then(Instant::now);
        let changes = decode_row_changes(metadata)?;
        if let Some(schema) = self.schema.get() {
            validate_replica_relations(schema, &changes)?;
        }
        let decoded = changes.len();
        let images = cluster_images(txn_id, changes);
        update(&self.state, |state| {
            if !state.applied_accord_txns.contains(&(txn_id, timestamp)) {
                publish_cluster_images(state, timestamp, &images);
            }
        });
        if let Some(started) = started {
            let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            MvccProfile::add(&self.profile.prepare_calls, 1);
            MvccProfile::add(&self.profile.prepare_ns, elapsed);
            MvccProfile::add(
                &self.profile.prepare_decoded,
                u64::try_from(decoded).unwrap_or(u64::MAX),
            );
            if ferrosa_common::mem_probe::installed() {
                tracing::info!(
                    phase = "mvcc.prepare_postgres_apply",
                    decoded,
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    "pg commit residency"
                );
            }
        }
        Ok(())
    }

    fn on_postgres_apply(
        &self,
        txn_id: TxnId,
        timestamp: Timestamp,
        metadata: &[Vec<u8>],
    ) -> Result<(), String> {
        let started = self.profile.is_enabled().then(Instant::now);
        let changes = decode_row_changes(metadata)?;
        if let Some(schema) = self.schema.get() {
            validate_replica_relations(schema, &changes)?;
        }
        let decoded = changes.len();
        self.record_applied_accord_commit(txn_id, timestamp, changes);
        if let Some(started) = started {
            let elapsed = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            MvccProfile::add(&self.profile.apply_calls, 1);
            MvccProfile::add(&self.profile.apply_ns, elapsed);
            MvccProfile::add(
                &self.profile.apply_decoded,
                u64::try_from(decoded).unwrap_or(u64::MAX),
            );
            if ferrosa_common::mem_probe::installed() {
                tracing::info!(
                    phase = "mvcc.on_postgres_apply",
                    decoded,
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    "pg commit residency"
                );
            }
        }
        Ok(())
    }
}

fn validate_replica_relations(
    schema: &ferrosa_schema::Schema,
    changes: &[RowChange],
) -> Result<(), String> {
    let snapshot = schema.snapshot();
    let current: HashMap<_, _> = snapshot
        .tables
        .values()
        .map(|table| (format!("{}.{}", table.keyspace, table.name), table.id))
        .collect();
    for change in changes {
        let valid = match current.get(&change.table) {
            Some(current_id) => *current_id == change.table_id,
            None => schema.prepared_relation_matches(&change.table, change.table_id),
        };
        if !valid {
            return Err(format!(
                "PostgreSQL table incarnation changed: {} ({})",
                change.table, change.table_id
            ));
        }
    }
    Ok(())
}

fn decode_row_changes(metadata: &[Vec<u8>]) -> Result<Vec<RowChange>, String> {
    let mut changes = Vec::new();
    for payload in metadata {
        let mut partition_changes = crate::row_change_codec::decode_partition(payload)
            .map_err(|error| format!("decode PostgreSQL MVCC apply metadata: {error}"))?;
        changes.append(&mut partition_changes);
    }
    Ok(changes)
}

fn row_changed(state: &State, snapshot: &MvccSnapshot, row: &RowKey) -> bool {
    #[cfg(test)]
    CONFLICT_PROBES.set(CONFLICT_PROBES.get() + 1);
    state
        .local
        .get(&(row.table.clone(), row.table_id))
        .and_then(|table| table.get(row.key.as_ref()))
        .is_some_and(|v| !v.visible_at(snapshot))
        || snapshot.cluster_ts.is_some_and(|ts| {
            state
                .cluster
                .get(&(row.table.clone(), row.table_id))
                .and_then(|table| table.get(row.key.as_ref()))
                .and_then(|v| v.get_max())
                .is_some_and(|(latest, _)| *latest > ts)
        })
}
fn validate_snapshot(
    state: &State,
    snapshot: &MvccSnapshot,
    tables: &HashSet<String>,
    batch_proven_absent: bool,
) -> Result<(), MvccCommitError> {
    if snapshot.lifetime.is_expired() {
        return Err(MvccCommitError::SnapshotExpired);
    }
    let active = state
        .active_snapshots
        .get(&snapshot.id)
        .ok_or(MvccCommitError::SnapshotExpired)?;
    // Prior failed batches were moved to points. They, relation reads and
    // concurrent reservations must still be validated even for fresh inserts.
    if (if batch_proven_absent {
        active
            .reads
            .points
            .iter()
            .any(|r| row_changed(state, snapshot, r))
    } else {
        active.reads.iter().any(|r| row_changed(state, snapshot, r))
    }) || tables.iter().any(|table| {
        state
            .table_epochs
            .get(&(
                Arc::from(table.as_str()),
                active.relations.get(table).copied().unwrap_or_default(),
            ))
            .is_some_and(|epoch| *epoch > snapshot.read_ts)
    }) || state.reservations.values().any(|other| {
        other.writes.iter().any(|row| {
            active.reads.contains(row)
                || (tables.contains(row.table.as_ref())
                    && active
                        .relations
                        .get(row.table.as_ref())
                        .copied()
                        .unwrap_or_default()
                        == row.table_id)
        })
    }) {
        return Err(MvccCommitError::SerializationFailure);
    }
    Ok(())
}

/// Estimated resident bytes of a `Value`'s heap payload (the inline slot is
/// counted separately). Underestimates nothing that matters for a comparison
/// and deliberately does NOT allocate: it is a walk, not a serialization.
pub(crate) fn value_heap_bytes(value: &Value) -> usize {
    match value {
        Value::Array(array) => {
            array.items.len() * std::mem::size_of::<Value>()
                + array.items.iter().map(value_heap_bytes).sum::<usize>()
        }
        Value::Null
        | Value::Int(_)
        | Value::Bool(_)
        | Value::Float(_)
        | Value::Uuid(_)
        | Value::Timestamp(_)
        | Value::Date(_)
        | Value::Time(_)
        | Value::Inet(_)
        | Value::Interval(_) => 0,
        Value::Bytea(bytes) => bytes.len(),
        Value::Text(text) => text.len(),
        Value::JsonPath(text) => text.len(),
        Value::Numeric { unscaled, .. } => unscaled.to_signed_bytes_le().len(),
        Value::Jsonb(doc) => doc.as_bytes().len(),
        Value::TextArray(items) => items
            .iter()
            .map(|item| item.as_ref().map_or(0, String::len))
            .sum(),
    }
}

fn values_bytes(values: &[Value]) -> usize {
    std::mem::size_of_val(values) + values.iter().map(value_heap_bytes).sum::<usize>()
}

fn history_stats(state: &State) -> MvccHistoryStats {
    let mut stats = MvccHistoryStats {
        applied_accord_txns: state.applied_accord_txns.len(),
        ..Default::default()
    };
    let mut local = HashSet::new();
    let mut cluster = HashSet::new();
    for root in std::iter::once(&state.local).chain(
        state
            .active_snapshots
            .values()
            .flat_map(|a| [&a.local, &a.late]),
    ) {
        for (table, rows) in root {
            for (key, version) in rows {
                if local.insert((table, key, version.row.as_ref().map(Arc::as_ptr))) {
                    stats.local_versions += 1;
                    stats.local_bytes +=
                        values_bytes(key) + version.row.as_deref().map_or(0, values_bytes);
                }
            }
        }
    }
    for root in
        std::iter::once(&state.cluster).chain(state.active_snapshots.values().map(|a| &a.cluster))
    {
        for (table, rows) in root {
            for (key, versions) in rows {
                for (ts, version) in versions {
                    let row = &version.row;
                    if cluster.insert((
                        table,
                        key,
                        ts,
                        version.xmin.as_deref(),
                        row.as_ref().map(Arc::as_ptr),
                    )) {
                        stats.distributed_versions += 1;
                        stats.distributed_bytes +=
                            values_bytes(key) + row.as_deref().map_or(0, values_bytes);
                    }
                }
            }
        }
    }
    stats.local_keys = state.local.values().map(PersistentMap::len).sum();
    stats.distributed_keys = state.cluster.values().map(PersistentMap::len).sum();
    stats
}

// No `PartialEq`/`Eq`: `Storage` now carries `ferrosa_common::Error`, which
// wraps `std::io::Error` and is deliberately not comparable. Match on the
// variant instead of comparing whole values.
#[derive(Debug)]
pub(crate) enum MvccCommitError {
    SerializationFailure,
    SnapshotExpired,
    /// The commit's storage write failed, carrying the TYPED error.
    ///
    /// This used to be a `String`. Stringifying it here destroyed the one thing
    /// the PostgreSQL front end needs to answer the client correctly: whether
    /// the failure was deliberate backpressure (`Error::is_backpressure()`) or a
    /// real fault. Without the type every commit failure mapped to SQLSTATE
    /// `58000 system_error`, which drivers do not retry, so a producer
    /// outrunning the device was never told to slow down.
    Storage(ferrosa_common::Error),
}

#[cfg(test)]
thread_local! { pub(crate) static PUBLICATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn reservation_batches_retain_point_reads_and_failed_attempts() {
        let key = |n| RowKey {
            table: "public.kv".into(),
            table_id: uuid::Uuid::nil(),
            key: vec![Value::Int(n)].into(),
        };
        let mut reads = RowKeys::default();
        reads.points.insert(key(1));
        let batch = Arc::new(HashSet::from([key(2)]));
        reads.include_batch(&batch);
        let old = reads.clone();
        reads.include_batch(&Arc::new(HashSet::from([key(3)])));
        assert!(old.contains(&key(1)) && old.contains(&key(2)));
        assert!(!old.contains(&key(3)));
        assert!((1..=3).all(|n| reads.contains(&key(n))));
        assert_eq!(reads.iter().count(), 3);
    }

    #[test]
    fn copy_cost_reservation_clone_does_not_allocate() {
        let key = RowKey {
            table: "public.accounts".into(),
            table_id: uuid::Uuid::nil(),
            key: vec![Value::Int(1)].into(),
        };
        assert_eq!(
            allocation_probe::count(|| {
                std::hint::black_box(key.clone());
            }),
            0
        );
    }

    // Count only allocations made by the current test thread. Other tests and
    // background runtimes must not affect this allocation regression.
    pub(crate) mod allocation_probe {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::cell::Cell;

        thread_local! {
            static COUNT: Cell<Option<(usize, usize)>> = const { Cell::new(None) };
        }

        struct CountingAllocator;

        fn record(size: usize) {
            let _ = COUNT.try_with(|count| {
                if let Some(value) = count.get() {
                    count.set(Some((value.0 + 1, value.1 + size)));
                }
            });
        }

        unsafe impl GlobalAlloc for CountingAllocator {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                record(layout.size());
                unsafe { System.alloc(layout) }
            }
            unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
                record(layout.size());
                unsafe { System.alloc_zeroed(layout) }
            }
            unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
                record(size);
                unsafe { System.realloc(ptr, layout, size) }
            }
            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                unsafe { System.dealloc(ptr, layout) }
            }
        }

        #[global_allocator]
        static ALLOCATOR: CountingAllocator = CountingAllocator;

        pub fn count(f: impl FnOnce()) -> usize {
            measure(f).0
        }

        pub fn measure(f: impl FnOnce()) -> (usize, usize) {
            struct Reset;
            impl Drop for Reset {
                fn drop(&mut self) {
                    COUNT.with(|count| count.set(None));
                }
            }
            COUNT.with(|count| {
                assert!(count.get().is_none());
                count.set(Some((0, 0)));
            });
            let reset = Reset;
            f();
            let result = COUNT.with(|count| count.get().unwrap());
            drop(reset);
            result
        }
    }

    #[test]
    fn repeated_point_read_does_not_publish_another_root() {
        let manager = MvccManager::default();
        let snapshot = manager.snapshot();
        let key = RowKey {
            table: "public.kv".into(),
            table_id: uuid::Uuid::new_v4(),
            key: vec![Value::Int(42)].into(),
        };
        manager.record_point_read(&snapshot, key.clone());
        let root = manager.state.load_full();
        assert!(root.active_snapshots[&snapshot.id].reads.contains(&key));
        let cost = allocation_probe::measure(|| manager.record_point_read(&snapshot, key));
        assert_eq!(cost, (0, 0));
        assert!(Arc::ptr_eq(&root, &manager.state.load_full()));
    }

    #[test]
    fn binding_replacement_reclaims_only_retired_heads_and_keeps_snapshot_roots() {
        let manager = MvccManager::default();
        let old_id = uuid::Uuid::new_v4();
        let new_id = uuid::Uuid::new_v4();
        let mut old = change(None, Some(row("retired")));
        old.table_id = old_id;
        let mut keep = change(None, Some(row("kept")));
        keep.table = "public.keep".into();
        manager
            .commit(
                &manager.snapshot(),
                &HashSet::new(),
                vec![old, keep],
                || Ok(()),
            )
            .unwrap();
        let retained = manager.snapshot();
        let fresh = manager.snapshot();
        manager
            .bind_relation(&fresh, "public.items", new_id)
            .unwrap();
        assert_eq!(
            manager.history_stats().local_keys,
            1,
            "retired heads must be reclaimed independently of unrelated tables"
        );
        assert_eq!(
            manager
                .table_overlay(&retained, "public.keep")
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("kept"))
        );
        assert!(
            manager.history_stats().local_versions >= 2,
            "retained snapshots still own their roots"
        );
    }

    fn shared_image(value: &str) -> SharedRow {
        Some(freeze_row(row(value)))
    }

    fn row(value: &str) -> Row {
        Row::new(vec![Value::Text(value.to_string().into())])
    }

    fn assert_snapshot_row(
        manager: &MvccManager,
        snapshot: &MvccSnapshot,
        table: &str,
        key: &[Value],
        expected: Option<Row>,
    ) {
        let overlay = manager.table_overlay(snapshot, table).unwrap();
        assert_eq!(overlay.get(key), Some(&expected.map(freeze_row)));
    }

    fn change(before: Option<Row>, after: Option<Row>) -> RowChange {
        RowChange {
            table: "public.items".to_string(),
            table_id: uuid::Uuid::nil(),
            key: vec![Value::Int(1)],
            partition_key: vec![1],
            before,
            after,
        }
    }

    /// Behavioral liveness red: the old state mutex blocks BEGIN and its read
    /// while another commit is paused inside apply. Release the writer before
    /// asserting, so even the negative control leaves no blocked test threads.
    #[test]
    fn snapshot_reads_progress_while_an_apply_is_paused() {
        let manager = Arc::new(MvccManager::default());
        let initial = manager.snapshot();
        manager
            .commit(
                &initial,
                &HashSet::new(),
                vec![change(None, Some(row("before")))],
                || Ok(()),
            )
            .unwrap();
        drop(initial);

        let writer_snapshot = manager.snapshot();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer_manager = manager.clone();
        let writer = std::thread::spawn(move || {
            writer_manager
                .commit(
                    &writer_snapshot,
                    &HashSet::new(),
                    vec![change(Some(row("before")), Some(row("after")))],
                    || {
                        entered_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        Ok(())
                    },
                )
                .unwrap();
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let (read_tx, read_rx) = std::sync::mpsc::channel();
        let reader_manager = manager.clone();
        let reader = std::thread::spawn(move || {
            let snapshot = reader_manager.snapshot();
            let value = reader_manager
                .table_overlay(&snapshot, "public.items")
                .unwrap()
                .get(&vec![Value::Int(1)])
                .cloned();
            read_tx.send(value).unwrap();
        });
        let observed = read_rx.recv_timeout(Duration::from_secs(5));
        release_tx.send(()).unwrap();
        writer.join().unwrap();
        reader.join().unwrap();

        assert!(
            observed.is_ok(),
            "snapshot read waited for a paused storage apply"
        );
        assert_eq!(observed.unwrap(), Some(shared_image("before")));
    }

    #[test]
    fn snapshot_reads_the_version_visible_at_begin() {
        let manager = Arc::new(MvccManager::default());
        let initial = manager.snapshot();
        manager
            .commit(
                &initial,
                &HashSet::new(),
                vec![change(None, Some(row("before")))],
                || Ok(()),
            )
            .unwrap();
        let reader = manager.snapshot();
        let writer = manager.snapshot();
        manager
            .commit(
                &writer,
                &HashSet::new(),
                vec![change(Some(row("before")), Some(row("after")))],
                || Ok(()),
            )
            .unwrap();

        assert_snapshot_row(
            &manager,
            &reader,
            "public.items",
            &[Value::Int(1)],
            Some(row("before")),
        );
    }

    #[test]
    fn read_predicate_changed_after_snapshot_rejects_commit() {
        let manager = Arc::new(MvccManager::default());
        let reader = manager.snapshot();
        let writer = manager.snapshot();
        manager
            .commit(
                &writer,
                &HashSet::new(),
                vec![change(None, Some(row("new")))],
                || Ok(()),
            )
            .unwrap();

        let result = manager.commit(
            &reader,
            &HashSet::from(["public.items".to_string()]),
            Vec::new(),
            || Ok(()),
        );
        assert!(
            matches!(result, Err(MvccCommitError::SerializationFailure)),
            "{result:?}"
        );
    }

    #[test]
    fn dropping_snapshot_releases_it_from_retention_tracking() {
        let manager = Arc::new(MvccManager::default());
        let snapshot = manager.snapshot();
        assert_eq!(manager.active_snapshot_count(), 1);
        drop(snapshot);
        assert_eq!(manager.active_snapshot_count(), 0);
    }

    #[test]
    fn version_gc_retains_oldest_live_snapshot_then_reclaims_history() {
        let manager = Arc::new(MvccManager::default());
        let setup = manager.snapshot();
        manager
            .commit(
                &setup,
                &HashSet::new(),
                vec![change(None, Some(row("v1")))],
                || Ok(()),
            )
            .unwrap();
        drop(setup);

        let reader = manager.snapshot();
        let writer = manager.snapshot();
        manager
            .commit(
                &writer,
                &HashSet::new(),
                vec![change(Some(row("v1")), Some(row("v2")))],
                || Ok(()),
            )
            .unwrap();
        assert_eq!(manager.retained_version_count(), 2);
        assert_snapshot_row(
            &manager,
            &reader,
            "public.items",
            &[Value::Int(1)],
            Some(row("v1")),
        );

        drop(reader);
        drop(writer);
        assert_eq!(manager.retained_version_count(), 1);
    }

    // Regression controls for the new reservation path. These complement the
    // original paused-apply behavioral red; each mutation is exercised below.
    #[test]
    fn disjoint_writer_progresses_and_overlap_is_refused_before_effects() {
        let manager = Arc::new(MvccManager::default());
        let writer_snapshot = manager.snapshot();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer_manager = manager.clone();
        let writer = std::thread::spawn(move || {
            writer_manager.commit(
                &writer_snapshot,
                &HashSet::new(),
                vec![change(Some(row("before")), Some(row("after")))],
                || {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                },
            )
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let during = manager.snapshot();
        let view = manager.table_view(&during, "public.items", uuid::Uuid::nil());
        assert_eq!(
            view.row(&[Value::Int(1)]).unwrap().unwrap(),
            shared_image("before")
        );
        let effects = AtomicU64::new(0);
        for kind in ["write", "point", "scan"] {
            let snapshot = manager.snapshot();
            let mut tables = HashSet::new();
            let mut changes = Vec::new();
            match kind {
                "write" => changes.push(change(Some(row("before")), Some(row("overlap")))),
                "point" => manager.record_point_read(
                    &snapshot,
                    RowKey {
                        table: "public.items".into(),
                        table_id: uuid::Uuid::nil(),
                        key: vec![Value::Int(1)].into(),
                    },
                ),
                "scan" => {
                    tables.insert("public.items".into());
                }
                _ => unreachable!(),
            }
            let result = manager.commit(&snapshot, &tables, changes, || {
                effects.fetch_add(1, Ordering::Relaxed);
                Ok(())
            });
            assert!(
                matches!(result, Err(MvccCommitError::SerializationFailure)),
                "{kind}: {result:?}"
            );
        }
        assert_eq!(effects.load(Ordering::Relaxed), 0);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let other_manager = manager.clone();
        let other = std::thread::spawn(move || {
            let mut disjoint = change(None, Some(row("disjoint")));
            disjoint.key = vec![Value::Int(2)];
            let result = other_manager.commit(
                &other_manager.snapshot(),
                &HashSet::new(),
                vec![disjoint],
                || Ok(()),
            );
            done_tx.send(result).unwrap();
        });
        let progressed = done_rx.recv_timeout(Duration::from_secs(5));
        release_tx.send(()).unwrap();
        writer.join().unwrap().unwrap();
        other.join().unwrap();
        assert!(
            progressed.is_ok(),
            "disjoint writer waited for paused apply"
        );
        progressed.unwrap().unwrap();
        let latest = manager
            .table_overlay(&manager.snapshot(), "public.items")
            .unwrap();
        assert_eq!(
            latest.get(&vec![Value::Int(1)]),
            Some(&shared_image("after"))
        );
        assert_eq!(
            latest.get(&vec![Value::Int(2)]),
            Some(&shared_image("disjoint"))
        );
        assert_eq!(
            view.row(&[Value::Int(1)]).unwrap().unwrap(),
            shared_image("before")
        );
    }

    #[test]
    fn metadata_cas_interference_never_repeats_apply_and_failure_releases_reservation() {
        let manager = Arc::new(MvccManager::default());
        let calls = AtomicU64::new(0);
        let snapshot = manager.snapshot();
        manager
            .commit(
                &snapshot,
                &HashSet::new(),
                vec![change(Some(row("before")), Some(row("after")))],
                || {
                    calls.fetch_add(1, Ordering::Relaxed);
                    // Additional root replacement after reservation.
                    for _ in 0..32 {
                        let concurrent = manager.snapshot();
                        manager.record_point_read(
                            &concurrent,
                            RowKey {
                                table: "other".into(),
                                table_id: uuid::Uuid::nil(),
                                key: vec![Value::Int(5)].into(),
                            },
                        );
                    }
                    // Force an actual failed metadata CAS in final publication, not
                    // merely a root replacement somewhere before that CAS loads.
                    let interfering = manager.clone();
                    BEFORE_CAS.with(|slot| {
                        *slot.borrow_mut() = Some(Box::new(move || {
                            let concurrent = interfering.snapshot();
                            drop(concurrent);
                        }))
                    });
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(CAS_RETRIES.with(|retries| retries.get()) >= 1);
        let snapshot = manager.snapshot();
        let result = manager.commit(
            &snapshot,
            &HashSet::new(),
            vec![change(Some(row("after")), Some(row("failed")))],
            || {
                Err(ferrosa_common::Error::InvalidData(
                    "injected storage failure".into(),
                ))
            },
        );
        assert!(matches!(result, Err(MvccCommitError::Storage(_))));
        assert!(manager.state.load().reservations.is_empty());
        assert_eq!(
            manager
                .table_overlay(&manager.snapshot(), "public.items")
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("after"))
        );
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = manager.commit(
                &snapshot,
                &HashSet::new(),
                vec![change(Some(row("after")), None)],
                || panic!("injected apply unwind"),
            );
        }));
        assert!(unwound.is_err());
        assert!(manager.state.load().reservations.is_empty());
        manager
            .commit(
                &snapshot,
                &HashSet::new(),
                vec![change(Some(row("after")), Some(row("retry")))],
                || Ok(()),
            )
            .unwrap();
        assert_eq!(
            manager
                .table_overlay(&manager.snapshot(), "public.items")
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("retry"))
        );
    }

    /// A failed first touch must not manufacture a write epoch from unrelated
    /// commits. The old reader's key has never successfully changed.
    #[test]
    fn failed_first_touch_does_not_conflict_with_an_unchanged_old_point_read() {
        let manager = MvccManager::default();
        let old = manager.snapshot();
        manager.record_point_read(
            &old,
            RowKey {
                table: "public.items".into(),
                table_id: uuid::Uuid::nil(),
                key: vec![Value::Int(1)].into(),
            },
        );
        let mut unrelated = change(None, Some(row("other")));
        unrelated.key = vec![Value::Int(2)];
        manager
            .commit(
                &manager.snapshot(),
                &HashSet::new(),
                vec![unrelated],
                || Ok(()),
            )
            .unwrap();
        let failed = manager.commit(
            &manager.snapshot(),
            &HashSet::new(),
            vec![change(Some(row("before")), Some(row("failed")))],
            || {
                Err(ferrosa_common::Error::InvalidData(
                    "injected storage failure".into(),
                ))
            },
        );
        assert!(matches!(failed, Err(MvccCommitError::Storage(_))));
        manager
            .validate_commit(&old, &HashSet::new())
            .expect("failed first touch must not create a committed version");
        assert_eq!(
            manager
                .table_overlay(&old, "public.items")
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("before"))
        );
    }

    #[test]
    fn genuinely_racing_overlapping_writers_publish_exactly_one_value() {
        let manager = Arc::new(MvccManager::default());
        let barrier = Arc::new(std::sync::Barrier::new(3));
        let effects = Arc::new(AtomicU64::new(0));
        let handles: Vec<_> = ["left", "right"]
            .into_iter()
            .map(|value| {
                let snapshot = manager.snapshot();
                let manager = manager.clone();
                let barrier = barrier.clone();
                let effects = effects.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    (
                        value,
                        manager.commit(
                            &snapshot,
                            &HashSet::new(),
                            vec![change(None, Some(row(value)))],
                            || {
                                effects.fetch_add(1, Ordering::Relaxed);
                                Ok(())
                            },
                        ),
                    )
                })
            })
            .collect();
        barrier.wait();
        let outcomes: Vec<_> = handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();
        assert_eq!(effects.load(Ordering::Relaxed), 1);
        assert_eq!(
            outcomes.iter().filter(|(_, result)| result.is_ok()).count(),
            1
        );
        for (value, result) in outcomes {
            match result {
                Ok(_) => assert_eq!(
                    manager
                        .table_overlay(&manager.snapshot(), "public.items")
                        .unwrap()
                        .get(&vec![Value::Int(1)]),
                    Some(&shared_image(value))
                ),
                Err(MvccCommitError::SerializationFailure) => {}
                Err(error) => panic!("unexpected refusal: {error:?}"),
            }
        }
    }

    #[test]
    fn snapshot_lease_clones_and_expiry_release_actual_payload_owners() {
        let manager = MvccManager::default();
        manager
            .commit(
                &manager.snapshot(),
                &HashSet::new(),
                vec![change(None, Some(row("v1")))],
                || Ok(()),
            )
            .unwrap();
        let old = manager.snapshot();
        let cloned = old.clone();
        let shared = manager
            .table_view(&old, "public.items", uuid::Uuid::nil())
            .row(&[Value::Int(1)])
            .unwrap()
            .unwrap();
        let weak = Arc::downgrade(shared.as_ref().unwrap());
        drop(shared);
        manager
            .commit(
                &manager.snapshot(),
                &HashSet::new(),
                vec![change(Some(row("v1")), None)],
                || Ok(()),
            )
            .unwrap();
        assert!(weak.upgrade().is_some());
        drop(old);
        assert!(weak.upgrade().is_some());
        assert_eq!(
            manager
                .table_overlay(&cloned, "public.items")
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("v1"))
        );
        drop(cloned);
        assert!(
            weak.upgrade().is_none(),
            "last lease must free historical payload"
        );
        manager
            .commit(
                &manager.snapshot(),
                &HashSet::new(),
                vec![change(None, Some(row("v2")))],
                || Ok(()),
            )
            .unwrap();
        let expired = manager.snapshot();
        manager
            .commit(
                &manager.snapshot(),
                &HashSet::new(),
                vec![change(Some(row("v2")), Some(row("v3")))],
                || Ok(()),
            )
            .unwrap();
        let view = manager.table_view(&expired, "public.items", uuid::Uuid::nil());
        let shared = view.row(&[Value::Int(1)]).unwrap().unwrap();
        let weak = Arc::downgrade(shared.as_ref().unwrap());
        drop(shared);
        assert!(weak.upgrade().is_some());
        let mut held_iterator = view.rows().unwrap();
        manager.expire_all_snapshots_for_test();
        assert!(
            weak.upgrade().is_none(),
            "expired handles must not pin roots"
        );
        assert!(matches!(
            held_iterator.next().unwrap(),
            Err(MvccCommitError::SnapshotExpired)
        ));
        drop(held_iterator);
        assert!(matches!(
            view.row(&[Value::Int(1)]),
            Err(MvccCommitError::SnapshotExpired)
        ));
    }

    #[test]
    fn cluster_late_prepare_out_of_order_apply_and_replay_preserve_timestamp_views() {
        use ferrosa_storage::accord::PostgresMvccApplyObserver;
        let manager = MvccManager::default();
        let early = manager.snapshot_with_cluster_ts(Timestamp::synthetic(15));
        let middle = manager.snapshot_with_cluster_ts(Timestamp::synthetic(25));
        let latest = manager.snapshot_with_cluster_ts(Timestamp::synthetic(35));
        let encode = |before, after| {
            crate::row_change_codec::encode_partition(&[change(
                Some(row(before)),
                Some(row(after)),
            )])
            .unwrap()
        };
        let t30 = Timestamp::synthetic(30);
        let id30 = TxnId::new(1, t30);
        manager
            .prepare_postgres_apply(id30, t30, &[encode("v0", "v30")])
            .unwrap();
        let t20 = Timestamp::synthetic(20);
        let id20 = TxnId::new(1, t20);
        // Skipping prepare must still preserve metadata, and must not overwrite
        // a newer physical/apply head when callbacks arrive out of order.
        manager
            .on_postgres_apply(id30, t30, &[encode("v0", "v30")])
            .unwrap();
        manager
            .on_postgres_apply(id20, t20, &[encode("v0", "v20")])
            .unwrap();
        for (snapshot, expected) in [(&early, "v0"), (&middle, "v20"), (&latest, "v30")] {
            assert_eq!(
                manager
                    .table_overlay(snapshot, "public.items")
                    .unwrap()
                    .get(&vec![Value::Int(1)]),
                Some(&shared_image(expected))
            );
        }
        let seq = manager.current_commit_seq();
        manager
            .prepare_postgres_apply(id20, t20, &[encode("v0", "v20")])
            .unwrap();
        manager
            .on_postgres_apply(id20, t20, &[encode("v0", "v20")])
            .unwrap();
        assert_eq!(manager.current_commit_seq(), seq);
        assert_eq!(
            manager
                .table_overlay(
                    &manager.snapshot_with_cluster_ts(Timestamp::synthetic(40)),
                    "public.items"
                )
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("v30"))
        );
        drop(early);
        drop(middle);
        drop(latest);
        assert_eq!(
            manager.history_stats().distributed_versions,
            1,
            "replay must not repopulate obsolete head history"
        );
    }

    /// A timestamp older than the retained head cannot fall through to latest
    /// physical storage. Reject unavailable history rather than leaking it.
    #[test]
    fn unavailable_cluster_history_fails_instead_of_reading_latest_storage() {
        use ferrosa_storage::accord::PostgresMvccApplyObserver;
        let manager = MvccManager::default();
        let ts = Timestamp::synthetic(30);
        let metadata = crate::row_change_codec::encode_partition(&[change(
            Some(row("old")),
            Some(row("latest")),
        )])
        .unwrap();
        manager
            .on_postgres_apply(TxnId::new(1, ts), ts, &[metadata])
            .unwrap();
        let stale = manager.snapshot_with_cluster_ts(Timestamp::synthetic(25));
        let view = manager.table_view(&stale, "public.items", uuid::Uuid::nil());
        assert!(
            matches!(
                view.row(&[Value::Int(1)]),
                Err(MvccCommitError::SnapshotExpired)
            ),
            "missing history must not use the current physical row"
        );
        assert!(matches!(
            view.rows().unwrap().next().unwrap(),
            Err(MvccCommitError::SnapshotExpired)
        ));
    }

    /// A snapshot whose Accord barrier was STARTED before a commit applied locally may
    /// still be registered after it (the barrier's timestamp precedes the commit's, the
    /// local apply races the registration). The pending floor taken before the barrier
    /// keeps the history that snapshot needs, so it reads the row as of its timestamp
    /// instead of failing "snapshot expired".
    #[test]
    fn a_floor_taken_before_the_barrier_keeps_the_history_its_snapshot_needs() {
        use ferrosa_storage::accord::PostgresMvccApplyObserver;
        let manager = MvccManager::default();
        let floor = manager.reserve_cluster_snapshot_floor();
        let ts = Timestamp::synthetic(30);
        let metadata = crate::row_change_codec::encode_partition(&[change(
            Some(row("old")),
            Some(row("latest")),
        )])
        .unwrap();
        manager
            .on_postgres_apply(TxnId::new(1, ts), ts, &[metadata])
            .unwrap();
        let snapshot = manager.snapshot_with_cluster_ts(Timestamp::synthetic(25));
        drop(floor);
        let view = manager.table_view(&snapshot, "public.items", uuid::Uuid::nil());
        let seen = view
            .row(&[Value::Int(1)])
            .expect("the history is retained, not expired");
        assert_eq!(
            seen,
            Some(shared_image("old")),
            "the snapshot reads the row as of its own timestamp"
        );
        // Without a floor, a later snapshot needs only the head: history is reclaimed.
        let next = Timestamp::synthetic(40);
        let metadata = crate::row_change_codec::encode_partition(&[change(
            Some(row("latest")),
            Some(row("newest")),
        )])
        .unwrap();
        drop(view);
        drop(snapshot);
        manager
            .on_postgres_apply(TxnId::new(2, next), next, &[metadata])
            .unwrap();
        assert_eq!(manager.history_stats().distributed_versions, 1);
    }

    fn insert_batch(start: i64, n: i64) -> Vec<LocalChange> {
        let table: Arc<str> = "public.items".into();
        (start..start + n)
            .map(|k| {
                LocalChange::new(
                    Arc::clone(&table),
                    uuid::Uuid::nil(),
                    vec![Value::Int(k)],
                    None,
                    shared_image("v"),
                )
            })
            .collect()
    }

    #[test]
    fn dropping_last_barrier_releases_hidden_history_without_another_write() {
        let m = MvccManager::default();
        let floor = m.reserve_cluster_snapshot_floor();
        let apply = |n, before, after| {
            let ts = Timestamp::synthetic(n);
            m.record_applied_accord_commit(
                TxnId::new(1, ts),
                ts,
                vec![change(Some(row(before)), Some(row(after)))],
            );
        };
        apply(10, "start", "middle");
        let second = m.reserve_cluster_snapshot_floor();
        apply(20, "middle", "last");
        let relation = (Arc::<str>::from("public.items"), uuid::Uuid::nil());
        let key = [Value::Int(1)];
        let middle = Arc::downgrade(
            m.state.load().cluster[&relation][key.as_slice()][&Timestamp::synthetic(10)]
                .row
                .as_ref()
                .unwrap(),
        );
        drop(floor);
        assert!(middle.upgrade().is_some());
        let latest = m.snapshot_with_cluster_ts(Timestamp::synthetic(20));
        drop(second);
        assert!(
            middle.upgrade().is_none(),
            "head or newer reader pinned a hidden row"
        );
        assert_eq!(
            m.table_view(&latest, "public.items", uuid::Uuid::nil())
                .row(&key)
                .unwrap()
                .unwrap(),
            shared_image("last")
        );
    }

    #[test]
    fn resolved_accord_versions_drop_while_unrelated_and_older_readers_stay_live() {
        use ferrosa_storage::accord::PostgresMvccApplyObserver;
        let m = MvccManager::default();
        let old = m.snapshot_with_cluster_ts(Timestamp::synthetic(5));
        let apply = |n, before, after| {
            let ts = Timestamp::synthetic(n);
            let id = TxnId::new(1, ts);
            let metadata = [crate::row_change_codec::encode_partition(&[change(
                Some(row(before)),
                Some(row(after)),
            )])
            .unwrap()];
            m.prepare_postgres_apply(id, ts, &metadata).unwrap();
            m.on_postgres_apply(id, ts, &metadata).unwrap();
        };
        apply(10, "start", "middle");
        let local = m.snapshot();
        let key = [Value::Int(1)];
        let at = |s: &MvccSnapshot| {
            m.table_view(s, "public.items", uuid::Uuid::nil())
                .row(&key)
                .unwrap()
                .unwrap()
        };
        let middle = m.snapshot_with_cluster_ts(Timestamp::synthetic(10));
        let retired = Arc::downgrade(at(&middle).as_ref().unwrap());
        apply(20, "middle", "latest");
        assert_eq!(at(&old), shared_image("start"));
        assert_eq!(at(&middle), shared_image("middle"));
        drop(middle);
        assert!(
            retired.upgrade().is_none(),
            "invisible version pinned after its last reader dropped"
        );
        assert!(m.snapshot_is_active(&local));
        assert_eq!(at(&old), shared_image("start"));
        assert_eq!(
            at(&m.snapshot_with_cluster_ts(Timestamp::synthetic(20))),
            shared_image("latest")
        );
    }

    #[test]
    fn accord_xmin_is_shared_and_execution_time_orders_versions() {
        use ferrosa_storage::accord::PostgresMvccApplyObserver;
        let m = MvccManager::default();
        let first = TxnId::new(1, Timestamp::synthetic(9));
        let second = TxnId::new(1, Timestamp::synthetic(5));
        assert!(first > second);
        let t1 = Timestamp::synthetic(10);
        let t2 = Timestamp::synthetic(20);
        let old = m.snapshot_with_cluster_ts(Timestamp::synthetic(1));
        let middle = m.snapshot_with_cluster_ts(t1);
        let latest = m.snapshot_with_cluster_ts(t2);
        for (creator, ts, value) in [(first, t1, "a"), (second, t2, "b")] {
            let left = change(None, Some(row(value)));
            let mut right = left.clone();
            right.key = vec![Value::Int(2)];
            let metadata = [crate::row_change_codec::encode_partition(&[left, right]).unwrap()];
            m.prepare_postgres_apply(creator, ts, &metadata).unwrap();
            m.on_postgres_apply(creator, ts, &metadata).unwrap();
            m.on_postgres_apply(creator, ts, &metadata).unwrap();
        }
        let relation: RelationId = ("public.items".into(), uuid::Uuid::nil());
        let state = m.state.load();
        for (snapshot, creator, expected) in [
            (&old, None, None),
            (&middle, Some(first), Some(row("a"))),
            (&latest, Some(second), Some(row("b"))),
        ] {
            let versions = &state.active_snapshots[&snapshot.id].cluster[&relation];
            let at = |n| {
                versions
                    .get(&[Value::Int(n)][..])
                    .unwrap()
                    .range(..=snapshot.cluster_ts.unwrap())
                    .next_back()
                    .unwrap()
                    .1
            };
            assert_eq!(at(1).xmin.as_deref(), creator.as_ref());
            if let Some(id) = &at(1).xmin {
                assert!(Arc::ptr_eq(id, at(2).xmin.as_ref().unwrap()));
            }
            assert_snapshot_row(&m, snapshot, "public.items", &[Value::Int(1)], expected);
        }
        assert_eq!(
            state.cluster[&relation]
                .get(&[Value::Int(1)][..])
                .unwrap()
                .get_max()
                .unwrap()
                .1
                .xmin
                .as_deref(),
            Some(&second)
        );
    }

    #[test]
    fn xmin_refuses_newer_versions_in_a_mismatched_root() {
        let manager = MvccManager::default();
        let old = manager.snapshot();
        manager
            .commit_local(
                &manager.snapshot(),
                &HashSet::new(),
                insert_batch(1, 1),
                || Ok(()),
            )
            .unwrap();
        // Fault injection: pair a newer root with an older visibility horizon.
        // Neither showing a future value nor falling back to physical storage is safe.
        let mut mismatched = manager.snapshot();
        mismatched.read_ts = old.read_ts;
        let view = manager.table_view(&mismatched, "public.items", uuid::Uuid::nil());
        assert!(matches!(
            view.row(&[Value::Int(1)]),
            Err(MvccCommitError::SnapshotExpired)
        ));
    }

    fn overlay_for(key: i64) -> LocalBatch {
        LocalBatch::Overlay(
            (Arc::from("public.items"), uuid::Uuid::nil()),
            HashMap::from([(Arc::<[Value]>::from([Value::Int(key)]), shared_image("new"))]),
        )
    }

    #[test]
    fn fresh_overlay_still_checks_prior_point_reads_and_failed_batches() {
        for failed_apply in [false, true] {
            let m = MvccManager::default();
            let stale = m.snapshot();
            if failed_apply {
                let result = m.commit_batch(
                    std::borrow::Cow::Borrowed(&stale),
                    &HashSet::new(),
                    overlay_for(1),
                    || Err(ferrosa_common::Error::InvalidData("injected".into())),
                );
                assert!(matches!(result, Err(MvccCommitError::Storage(_))));
            } else {
                m.record_point_read(
                    &stale,
                    RowKey {
                        table: Arc::from("public.items"),
                        table_id: uuid::Uuid::nil(),
                        key: Arc::from([Value::Int(1)]),
                    },
                );
            }
            m.commit_batch(
                std::borrow::Cow::Borrowed(&m.snapshot()),
                &HashSet::new(),
                overlay_for(1),
                || Ok(()),
            )
            .unwrap();
            let result = m.commit_batch(
                std::borrow::Cow::Borrowed(&stale),
                &HashSet::new(),
                overlay_for(2),
                || panic!("stale writer reached apply"),
            );
            assert!(matches!(result, Err(MvccCommitError::SerializationFailure)));
        }
    }

    #[test]
    fn copy_preserves_history_for_snapshot_arriving_during_apply() {
        let m = MvccManager::default();
        let mut reader = None;
        m.commit_batch(
            std::borrow::Cow::Owned(m.snapshot()),
            &HashSet::new(),
            overlay_for(7),
            || {
                reader = Some(m.snapshot());
                Ok(())
            },
        )
        .unwrap();
        let observe = |snap: &MvccSnapshot| {
            m.table_view(snap, "public.items", uuid::Uuid::nil())
                .row(&[Value::Int(7)])
                .unwrap()
        };
        assert_eq!(observe(&reader.unwrap()), Some(None));
        assert_eq!(observe(&m.snapshot()), Some(shared_image("new")));
    }

    #[test]
    fn fresh_overlay_hides_inflight_inserts_and_refuses_competing_writer() {
        let m = MvccManager::default();
        let old = m.snapshot();
        let observe = |snap: &MvccSnapshot| {
            m.table_view(snap, "public.items", uuid::Uuid::nil())
                .row(&[Value::Int(7)])
                .unwrap()
        };
        m.commit_batch(
            std::borrow::Cow::Borrowed(&m.snapshot()),
            &HashSet::new(),
            overlay_for(7),
            || {
                assert_eq!(observe(&old), Some(None));
                let other = m.commit_batch(
                    std::borrow::Cow::Borrowed(&m.snapshot()),
                    &HashSet::new(),
                    overlay_for(7),
                    || panic!("duplicate writer reached apply"),
                );
                assert!(matches!(other, Err(MvccCommitError::SerializationFailure)));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(observe(&old), Some(None));
        assert_eq!(observe(&m.snapshot()), Some(shared_image("new")));
    }

    #[test]
    fn one_validation_per_reserved_key_and_one_atomic_reservation() {
        let m = MvccManager::default();
        let snap = m.snapshot();
        CONFLICT_PROBES.set(0);
        PUBLICATIONS.set(0);
        m.commit_local(&snap, &HashSet::new(), insert_batch(0, 64), || Ok(()))
            .unwrap();
        assert_eq!((CONFLICT_PROBES.get(), PUBLICATIONS.get()), (64, 2));
    }

    #[test]
    fn scan_keeps_one_key_across_replacement_delete_and_reinsert() {
        let m = MvccManager::default();
        let write = |v| {
            m.commit(
                &m.snapshot(),
                &HashSet::new(),
                vec![change(None, v)],
                || Ok(()),
            )
            .unwrap()
        };
        write(Some(row("original")));
        let snap = m.snapshot();
        let view = m.table_view(&snap, "public.items", uuid::Uuid::nil());
        let scan = view.rows().unwrap();
        write(None);
        let deleted = m.snapshot();
        write(Some(row("latest")));
        for (snapshot, expected) in [
            (&snap, Some(row("original"))),
            (&deleted, None),
            (&m.snapshot(), Some(row("latest"))),
        ] {
            let rows = m
                .table_view(snapshot, "public.items", uuid::Uuid::nil())
                .rows()
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, expected.map(freeze_row));
        }
        assert_eq!(
            scan.map(|r| r.unwrap().1).collect::<Vec<_>>(),
            vec![shared_image("original")]
        );
    }

    #[test]
    fn scan_index_deduplicates_local_and_accord_keys_in_either_order() {
        for local_first in [true, false] {
            let manager = MvccManager::default();
            let local = || {
                manager
                    .commit(
                        &manager.snapshot(),
                        &HashSet::new(),
                        vec![change(None, Some(row("local")))],
                        || Ok(()),
                    )
                    .unwrap();
            };
            let images = cluster_images(
                TxnId::new(7, Timestamp::synthetic(4)),
                vec![change(None, Some(row("replicated")))],
            );
            let replicated = || {
                update(&manager.state, |state| {
                    publish_cluster_images(state, Timestamp::synthetic(10), &images);
                })
            };
            if local_first {
                local();
            }
            replicated();
            if !local_first {
                local();
            }
            replicated();
            for (snapshot, value) in [
                (manager.snapshot(), "local"),
                (
                    manager.snapshot_with_cluster_ts(Timestamp::synthetic(11)),
                    "replicated",
                ),
            ] {
                let view = manager.table_view(&snapshot, "public.items", uuid::Uuid::nil());
                let mut scan = view.rows().unwrap();
                assert_eq!(scan.next().unwrap().unwrap().1, shared_image(value));
                assert!(scan.next().is_none());
            }
        }
    }

    #[test]
    fn fresh_batch_masks_physical_rows_without_building_two_version_trees() {
        let m = MvccManager::default();
        let old = m.snapshot();
        let rel: RelationId = ("public.items".into(), uuid::Uuid::nil());
        let view = m.table_view(&old, &rel.0, rel.1);
        let writer = m.snapshot();
        m.commit_local(&writer, &HashSet::new(), insert_batch(0, 128), || {
            assert_eq!(view.row(&[Value::Int(4)]).unwrap(), Some(None));
            assert_eq!(view.row(&[Value::Int(129)]).unwrap(), None);
            assert_eq!(
                view.rows()
                    .unwrap()
                    .filter(|r| r.as_ref().unwrap().1.is_none())
                    .count(),
                128
            );
            assert!(
                !m.state.load().local.contains_key(&rel),
                "fresh keys were materialized before apply"
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(view.row(&[Value::Int(4)]).unwrap(), Some(None));
        assert_eq!(m.state.load().local[&rel].len(), 128);
        let now = m.snapshot();
        let failed = m.commit_local(&now, &HashSet::new(), insert_batch(128, 128), || {
            Err(ferrosa_common::Error::InvalidData(
                "partial physical apply".into(),
            ))
        });
        assert!(matches!(failed, Err(MvccCommitError::Storage(_))));
        let current = m.table_view(&m.snapshot(), &rel.0, rel.1);
        assert_eq!(current.row(&[Value::Int(129)]).unwrap(), Some(None));
        assert_eq!(current.rows().unwrap().count(), 256);
        assert!(m.state.load().reservations.is_empty());
    }

    #[test]
    fn paused_batch_and_failed_retry_never_publish_partial_versions() {
        let m = MvccManager::default();
        let writer = m.snapshot();
        let mut held = None;
        let result = m.commit_local(&writer, &HashSet::new(), insert_batch(0, 128), || {
            held = Some(m.snapshot());
            Err(ferrosa_common::Error::InvalidData("failed apply".into()))
        });
        assert!(matches!(result, Err(MvccCommitError::Storage(_))));
        assert_eq!(m.current_commit_seq(), 0);
        let held = held.unwrap();
        let mut during = None;
        m.commit_local(&writer, &HashSet::new(), insert_batch(0, 128), || {
            during = Some(m.snapshot());
            Ok(())
        })
        .unwrap();
        for (snap, visible) in [
            (writer, false),
            (held, false),
            (during.unwrap(), false),
            (m.snapshot(), true),
        ] {
            let view = m.table_view(&snap, "public.items", uuid::Uuid::nil());
            let mut count = 0;
            for item in view.rows().unwrap() {
                assert_eq!(item.unwrap().1.is_some(), visible);
                count += 1;
            }
            assert_eq!(count, 128);
        }
    }

    #[test]
    fn mvcc_commit_batch_probe() {
        let m = MvccManager::default();
        let old = m.snapshot();
        let mut elapsed = Duration::ZERO;
        let (calls, bytes) = allocation_probe::measure(|| {
            for batch in 0..100 {
                let data = insert_batch(batch * 1000, 1000);
                let snapshot = m.snapshot();
                let start = Instant::now();
                m.commit_local(&snapshot, &HashSet::new(), data, || Ok(()))
                    .unwrap();
                elapsed += start.elapsed();
            }
        });
        assert_eq!(m.current_commit_seq(), 100);
        assert_eq!(
            m.table_view(&old, "public.items", uuid::Uuid::nil())
                .row(&[Value::Int(99999)])
                .unwrap(),
            Some(None)
        );
        assert_eq!(
            m.table_view(&m.snapshot(), "public.items", uuid::Uuid::nil())
                .rows()
                .unwrap()
                .fold(0, |n, result| {
                    result.unwrap();
                    n + 1
                }),
            100000
        );
        eprintln!(
            "mvcc rows=100000 ns={} calls={calls} bytes={bytes}",
            elapsed.as_nanos()
        );
    }

    /// Fresh rows require one commit's metadata, not a row image per held reader.
    /// Compare real commits in the same run, excluding fixture construction.
    #[test]
    fn fresh_insert_reader_fanout_does_not_multiply_commit_allocations() {
        fn measured_commit(rows: usize, readers: usize) -> usize {
            let manager = MvccManager::default();
            let held: Vec<_> = (0..readers).map(|_| manager.snapshot()).collect();
            let writer = manager.snapshot();
            let read_tables = HashSet::new();
            let changes = (0..rows)
                .map(|key| RowChange {
                    table: "public.items".into(),
                    table_id: uuid::Uuid::nil(),
                    key: vec![Value::Int(key as i64)],
                    partition_key: (key as u64).to_be_bytes().to_vec(),
                    before: None,
                    after: Some(row("inserted")),
                })
                .collect();
            let allocations = MvccManager::count_allocations_for_test(|| {
                manager
                    .commit(&writer, &read_tables, changes, || Ok(()))
                    .unwrap();
            });
            // Keep every reader live through the measured commit and verify the
            // absence is known, rather than an unknown physical-row fallback.
            for snapshot in &held {
                for key in [0, rows - 1] {
                    let view = manager.table_view(snapshot, "public.items", uuid::Uuid::nil());
                    let visible = view.row(&[Value::Int(key as i64)]).unwrap();
                    assert_eq!(visible, Some(None));
                }
            }
            let new = manager.snapshot();
            let visible = manager
                .table_view(&new, "public.items", uuid::Uuid::nil())
                .row(&[Value::Int((rows - 1) as i64)])
                .unwrap();
            assert_eq!(visible, Some(shared_image("inserted")));
            allocations
        }

        let curve: Vec<_> = [128, 256]
            .into_iter()
            .map(|rows| {
                let one_reader = measured_commit(rows, 1);
                let sixteen_readers = measured_commit(rows, 16);
                (rows, one_reader, sixteen_readers)
            })
            .collect();
        for (rows, one_reader, sixteen_readers) in curve {
            assert!(
                one_reader > 0,
                "allocation probe must observe real commit work"
            );
            // Holding 16x as many readers must not double the whole commit's
            // allocations. 2x leaves room for HAMT depth/registry differences;
            // it rejects per-key work replicated into each reader's row map.
            assert!(sixteen_readers <= one_reader * 2,
                "fresh INSERT allocation work multiplied with held readers: rows={rows}, one_reader={one_reader}, sixteen_readers={sixteen_readers}, budget={}", one_reader * 2);
        }
    }

    /// Publish known absence before storage apply, while retaining real first-
    /// touch before-images. Both snapshots must keep that view after publication.
    #[test]
    fn commit_publishes_original_key_and_row_allocations() {
        let manager = Arc::new(MvccManager::default());
        let snapshot = manager.snapshot();
        let change = LocalChange::new(
            "public.items".into(),
            uuid::Uuid::nil(),
            vec![Value::Int(2)],
            None,
            shared_image("fresh"),
        );
        let key = change.key.clone();
        let after = change.after.clone().unwrap();
        manager
            .commit_local(&snapshot, &HashSet::new(), vec![change], || Ok(()))
            .unwrap();
        let state = manager.state.load();
        let table = &state.local[&(key.table, key.table_id)];
        let (published, version) = table.get_key_value(&key.key).unwrap();
        assert!(Arc::ptr_eq(published, &key.key));
        assert!(Arc::ptr_eq(version.row.as_ref().unwrap(), &after));
    }

    #[test]
    fn first_touch_keeps_the_original_snapshot_index_immutable() {
        let manager = MvccManager::default();
        let old = manager.snapshot();
        let table: RelationId = ("public.items".into(), uuid::Uuid::nil());
        let view = manager.table_view(&old, &table.0, table.1);
        let writer = manager.snapshot();
        manager
            .commit(
                &writer,
                &HashSet::new(),
                vec![change(Some(row("old")), Some(row("new")))],
                || Ok(()),
            )
            .unwrap();
        assert_eq!(
            view.row(&[Value::Int(1)]).unwrap(),
            Some(shared_image("old"))
        );
        assert!(
            !manager.state.load().active_snapshots[&old.id]
                .local
                .contains_key(&table),
            "first update rewrote a reader's captured index"
        );
    }

    #[test]
    fn fresh_insert_reader_views_keep_known_absence_and_first_touch_before_images() {
        let manager = Arc::new(MvccManager::default());
        let old = manager.snapshot();
        let writer_snapshot = manager.snapshot();
        let fresh_key = vec![Value::Int(2)];
        let existing_key = vec![Value::Int(1)];
        assert!(
            manager
                .table_view(&old, "public.items", uuid::Uuid::nil())
                .row(&fresh_key)
                .unwrap()
                .is_none(),
            "fixture starts with no MVCC baseline for the fresh key"
        );
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer_manager = manager.clone();
        let writer = std::thread::spawn(move || {
            let mut fresh = change(None, Some(row("inserted")));
            fresh.key = vec![Value::Int(2)];
            fresh.partition_key = vec![2];
            writer_manager
                .commit(
                    &writer_snapshot,
                    &HashSet::new(),
                    vec![
                        change(Some(row("physical-before")), Some(row("updated"))),
                        fresh,
                    ],
                    || {
                        entered_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        Ok(())
                    },
                )
                .unwrap();
        });
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let reader_manager = manager.clone();
        let reader_old = old.clone();
        let (read_tx, read_rx) = std::sync::mpsc::channel();
        let reader = std::thread::spawn(move || {
            let during = reader_manager.snapshot();
            let observations: Vec<_> = [&reader_old, &during]
                .into_iter()
                .map(|snapshot| {
                    let view =
                        reader_manager.table_view(snapshot, "public.items", uuid::Uuid::nil());
                    (
                        view.row(&[Value::Int(2)]).map(|row| {
                            row.map(|shared| shared.map(|values| Row::new(values.to_vec())))
                        }),
                        view.row(&[Value::Int(1)]).map(|row| {
                            row.map(|shared| shared.map(|values| Row::new(values.to_vec())))
                        }),
                    )
                })
                .collect();
            read_tx.send((during, observations)).unwrap();
        });
        // Release and join before asserting, so a visibility/liveness failure
        // cannot leave the writer blocked inside the apply callback.
        let observed = read_rx.recv_timeout(Duration::from_secs(5));
        release_tx.send(()).unwrap();
        writer.join().unwrap();
        reader.join().unwrap();
        let (during, observations) = observed.expect("snapshot reads progress during paused apply");
        for (fresh, existing) in observations {
            assert_eq!(
                fresh.unwrap(),
                Some(None),
                "fresh key has known absence during apply"
            );
            assert_eq!(
                existing.unwrap(),
                Some(Some(row("physical-before"))),
                "first-touch before-image remains visible during apply"
            );
        }
        for snapshot in [&old, &during] {
            let view = manager.table_view(snapshot, "public.items", uuid::Uuid::nil());
            assert_eq!(view.row(&fresh_key).unwrap(), Some(None));
            assert_eq!(
                view.row(&existing_key).unwrap(),
                Some(shared_image("physical-before"))
            );
        }
        let new = manager.snapshot();
        let view = manager.table_view(&new, "public.items", uuid::Uuid::nil());
        assert_eq!(
            view.row(&fresh_key).unwrap(),
            Some(shared_image("inserted"))
        );
        assert_eq!(
            view.row(&existing_key).unwrap(),
            Some(shared_image("updated"))
        );
    }

    #[test]
    fn per_key_commit_work_does_not_copy_unrelated_row_history() {
        let mut curve = Vec::new();
        for size in [128, 1024, 8192] {
            let manager = MvccManager::default();
            let changes = (0..size)
                .map(|i| {
                    let mut item = change(None, Some(row("resident")));
                    item.key = vec![Value::Int(i)];
                    item
                })
                .collect();
            manager
                .commit(&manager.snapshot(), &HashSet::new(), changes, || Ok(()))
                .unwrap();
            let snapshot = manager.snapshot();
            let allocations = allocation_probe::count(|| {
                manager
                    .commit(
                        &snapshot,
                        &HashSet::new(),
                        vec![change(Some(row("resident")), Some(row("changed")))],
                        || Ok(()),
                    )
                    .unwrap();
            });
            curve.push((size, allocations));
            assert_eq!(
                manager
                    .table_overlay(&manager.snapshot(), "public.items")
                    .unwrap()
                    .get(&vec![Value::Int(size - 1)]),
                Some(&shared_image("resident"))
            );
        }
        if let Ok(path) = env::var("FERROSA_MVCC_SCALE_EVIDENCE") {
            std::fs::write(path, format!("{curve:?}\n")).unwrap();
        }
        // Measured on the production entry point: 42 / 45 / 45 allocations at
        // 128 / 1024 / 8192 resident keys. A 64x resident-size increase can add
        // HAMT depth, never a copy per row. 4x allows randomized HAMT shape
        // variation while rejecting whole-root copying (64x). No timing gate.
        assert!(curve[2].1 < curve[0].1 * 4, "allocation curve {curve:?}");
    }

    /// Recording one more point read costs the same however many reads the
    /// transaction already recorded: the read set shares its keys, it does not
    /// copy the recorded ones that sit beside the new one.
    #[test]
    fn recording_a_point_read_does_not_copy_the_recorded_keys() {
        let key = |i: i64| RowKey {
            table: "public.items".into(),
            table_id: uuid::Uuid::nil(),
            key: vec![Value::Int(i)].into(),
        };
        let mut curve = Vec::new();
        for size in [16, 256, 4096] {
            let manager = MvccManager::default();
            let reader = manager.snapshot();
            for i in 0..size {
                manager.record_point_read(&reader, key(i));
            }
            // The average over several keys, so one lucky trie position does
            // not stand for all of them.
            let probes = 32;
            let next: Vec<_> = (size..size + probes).map(key).collect();
            let allocations = allocation_probe::count(|| {
                for key in next {
                    manager.record_point_read(&reader, key);
                }
            });
            curve.push((size, allocations / probes as usize));

            // The set holds what was recorded: the first and the last read each
            // conflict with a later write of that key, an unread key does not.
            for (written, conflicts) in [(0, true), (size + probes - 1, true), (-1, false)] {
                let manager = MvccManager::default();
                let reader = manager.snapshot();
                for i in 0..size + probes {
                    manager.record_point_read(&reader, key(i));
                }
                let mut write = change(None, Some(row("new")));
                write.key = vec![Value::Int(written)];
                manager
                    .commit(&manager.snapshot(), &HashSet::new(), vec![write], || Ok(()))
                    .unwrap();
                let verdict = manager.validate_commit(&reader, &HashSet::new());
                assert_eq!(
                    matches!(verdict, Err(MvccCommitError::SerializationFailure)),
                    conflicts,
                    "write of key {written} after {size} recorded reads: {verdict:?}"
                );
            }
        }
        // Measured: 4 / 5 / 5 allocations at 16 / 256 / 4096 recorded reads with
        // shared keys, 38 / 22 / 19 with owned ones. The count is the trie path
        // (its depth), so it does not depend on the host.
        assert!(
            curve.iter().all(|(_, allocations)| *allocations < 12),
            "allocations per recorded read {curve:?}"
        );
    }

    #[test]
    fn mvcc_config_defaults_scan_buffer_and_snapshot_max_age() {
        let config = MvccConfig::from_overrides(None, None, None).unwrap();
        assert_eq!(config.scan_buffer_rows, DEFAULT_SCAN_BUFFER_ROWS);
        assert_eq!(config.max_snapshot_age, Duration::from_secs(600));
    }

    #[test]
    fn mvcc_config_accepts_scan_buffer_and_snapshot_max_age_overrides() {
        let config = MvccConfig::from_overrides(Some("128"), Some("30000"), Some("250")).unwrap();
        assert_eq!(config.scan_buffer_rows, 128);
        assert_eq!(config.max_snapshot_age, Duration::from_secs(30));
        assert_eq!(config.snapshot_reaper_interval, Duration::from_millis(250));
        assert_eq!(MvccManager::with_config(config).scan_buffer_rows(), 128);
    }

    #[test]
    fn mvcc_config_rejects_zero_and_malformed_overrides() {
        assert!(MvccConfig::from_overrides(Some("0"), None, None).is_err());
        assert!(MvccConfig::from_overrides(None, Some("0"), None).is_err());
        assert!(MvccConfig::from_overrides(None, None, Some("0")).is_err());
        assert!(MvccConfig::from_overrides(Some("x"), None, None).is_err());
        assert!(MvccConfig::from_overrides(None, Some("x"), None).is_err());
    }

    /// RED-first (caps-gone-postgres): the retired `FERROSA_POSTGRES_MAX_TXN_WRITES`
    /// knob bounds NOTHING any more — the front end's write-set spills — but
    /// `from_env` still PARSES it, and a zero or malformed value makes the WHOLE
    /// MVCC config fall back to its defaults. A typo in a dead knob therefore
    /// silently resets the live `scan_buffer_rows` setting. Removing the knob
    /// removes that coupling.
    ///
    /// Crosses the real config-resolution path the server runs at startup
    /// (`ferrosa::main` calls `MvccManager::from_env()` -> `MvccConfig::from_env()`),
    /// not a unit shim: the assertion is on the resolution `from_env` performs.
    #[test]
    fn a_retired_write_cap_setting_cannot_reset_the_other_mvcc_settings() {
        static ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        const VARS: [&str; 4] = [
            "FERROSA_POSTGRES_MAX_TXN_WRITES",
            "FERROSA_POSTGRES_SCAN_BUFFER_ROWS",
            "FERROSA_POSTGRES_MVCC_MAX_SNAPSHOT_AGE_MS",
            "FERROSA_POSTGRES_MVCC_SNAPSHOT_REAPER_INTERVAL_MS",
        ];
        let saved: Vec<(String, Option<String>)> = VARS
            .iter()
            .map(|name| ((*name).to_string(), env::var(name).ok()))
            .collect();

        // A retired, value-less knob set to a bad value, beside a LIVE live knob.
        env::set_var("FERROSA_POSTGRES_MAX_TXN_WRITES", "0");
        env::set_var("FERROSA_POSTGRES_SCAN_BUFFER_ROWS", "128");

        let config = MvccConfig::from_env();

        for (name, value) in saved {
            match value {
                Some(value) => env::set_var(&name, value),
                None => env::remove_var(&name),
            }
        }

        assert_eq!(
            config.scan_buffer_rows, 128,
            "a bad value for the RETIRED write-count knob must not reset the live \
             scan-buffer setting to its default"
        );
    }

    #[test]
    fn expiring_an_old_snapshot_releases_history_and_rejects_commit() {
        // Exercise expiry at explicit age boundaries, without making setup
        // commits race an artificial five-millisecond wall-clock lifetime.
        let manager = MvccManager::default();
        let setup = manager.snapshot();
        manager
            .commit(
                &setup,
                &HashSet::new(),
                vec![change(None, Some(row("v1")))],
                || Ok(()),
            )
            .unwrap();
        drop(setup);

        let old_snapshot = manager.snapshot();
        let writer = manager.snapshot();
        manager
            .commit(
                &writer,
                &HashSet::new(),
                vec![change(Some(row("v1")), Some(row("v2")))],
                || Ok(()),
            )
            .unwrap();
        drop(writer);
        assert_eq!(manager.retained_version_count(), 2);

        let deadline = manager.deadline_for_test(&old_snapshot);
        assert_eq!(
            manager.expire_snapshots_before(deadline - Duration::from_nanos(1)),
            0,
            "a snapshot remains active immediately before its age limit"
        );
        assert_eq!(manager.active_snapshot_count(), 1);
        assert_eq!(manager.retained_version_count(), 2);
        assert_eq!(
            manager
                .table_overlay(&old_snapshot, "public.items")
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("v1"))
        );
        let expired = manager.expire_snapshots_before(deadline);
        assert_eq!(expired, 1);
        assert_eq!(manager.active_snapshot_count(), 0);
        assert_eq!(manager.retained_version_count(), 1);
        assert!(
            matches!(
                manager.validate_commit(&old_snapshot, &HashSet::new()),
                Err(MvccCommitError::SnapshotExpired)
            ),
            "an expired snapshot must refuse its commit"
        );
        let fresh = manager.snapshot();
        assert_eq!(
            manager
                .table_overlay(&fresh, "public.items")
                .unwrap()
                .get(&vec![Value::Int(1)]),
            Some(&shared_image("v2"))
        );
        assert!(manager.validate_commit(&fresh, &HashSet::new()).is_ok());
    }

    #[test]
    fn staged_multi_row_accord_commit_is_visible_as_one_snapshot_version() {
        let manager = MvccManager::default();
        let before = vec![
            RowChange {
                table: "public.items".to_string(),
                table_id: uuid::Uuid::nil(),
                key: vec![Value::Int(1)],
                partition_key: vec![1],
                before: Some(row("left-before")),
                after: Some(row("left-after")),
            },
            RowChange {
                table: "public.items".to_string(),
                table_id: uuid::Uuid::nil(),
                key: vec![Value::Int(2)],
                partition_key: vec![2],
                before: Some(row("right-before")),
                after: Some(row("right-after")),
            },
        ];
        let metadata = crate::row_change_codec::encode_partition(&before).unwrap();
        let commit_ts = Timestamp::synthetic(20);
        <MvccManager as ferrosa_storage::accord::PostgresMvccApplyObserver>::prepare_postgres_apply(
            &manager,
            TxnId::new(1, Timestamp::synthetic(21)),
            commit_ts,
            &[metadata],
        )
        .unwrap();

        let old_snapshot = manager.snapshot_at(Some(Timestamp::synthetic(19)));
        let committed_snapshot = manager.snapshot_at(Some(commit_ts));
        let old_rows = manager
            .table_overlay(&old_snapshot, "public.items")
            .unwrap();
        let committed_rows = manager
            .table_overlay(&committed_snapshot, "public.items")
            .unwrap();

        assert_eq!(
            old_rows.get(&vec![Value::Int(1)]).and_then(Option::as_ref),
            shared_image("left-before").as_ref()
        );
        assert_eq!(
            old_rows.get(&vec![Value::Int(2)]).and_then(Option::as_ref),
            shared_image("right-before").as_ref()
        );
        assert_eq!(
            committed_rows
                .get(&vec![Value::Int(1)])
                .and_then(Option::as_ref),
            shared_image("left-after").as_ref()
        );
        assert_eq!(
            committed_rows
                .get(&vec![Value::Int(2)])
                .and_then(Option::as_ref),
            shared_image("right-after").as_ref()
        );
    }
}

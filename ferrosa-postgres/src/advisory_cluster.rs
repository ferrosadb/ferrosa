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

//! Cluster-wide session advisory locks (forge t_b2d244ba).
//!
//! Model and proofs: `specs/lean4/Ferrosa/Sql/ClusterAdvisoryLock.lean`.
//!
//! The lock table lives in a linearizable compare-and-set store ([`AdvisoryLockStore`]):
//! on a cluster, Accord's single-row conditional write. Each key has a [`LockRow`]
//! naming one owner `(node, incarnation, session)` and a hold count; each node has a
//! [`Liveness`] row it renews every `renew`. Every change is one CAS against the row as
//! last read, so the store serializes all nodes and a row names at most one owner.
//!
//! Liveness does not assume synchronized clocks, only bounded clock RATES:
//!
//! * A node that cannot complete a renewal within `fence_after` of STARTING one
//!   **fences**: every session on it is finished (its operations fail, and the front end
//!   terminates its connection) and the node stops renewing.
//! * A contender may take a key from a live-looking holder only after seeing the
//!   holder's liveness row unchanged for `takeover_after`, and only by first CAS-marking
//!   that exact row dead (so a late renewal fails), then CAS-replacing the lock row.
//! * [`ClusterTiming::new`] refuses a configuration without `fence_after * 3 <
//!   takeover_after`: by `fence_before_takeover` (`SafeTiming F L lo hi` with
//!   `lo = 1, hi = 3`), fencing then precedes takeover whenever no node's clock runs
//!   more than three times as fast as another's.
//!
//! A restarted node takes a new incarnation; rows of its old incarnation are stale and
//! may be replaced at once.
//!
//! Not provided: deadlock detection (on a cluster node any cycle, same-node or cross-node,
//! waits until a session ends), and fencing of a COMMIT already handed to Accord when its node
//! fences (`ferrosa-postgres/specs/fmea.md`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::{watch, Notify};
use tokio::time::Instant;

use crate::advisory::{AdvisoryError, DEFAULT_LOCKS_PER_SESSION};

/// The store could not be read or written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreError(pub String);

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "advisory lock store: {}", self.0)
    }
}

/// A session, named cluster-wide.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Owner {
    pub node: u64,
    pub incarnation: u64,
    pub session: u64,
}

/// Who holds a key, and how many times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockRow {
    pub owner: Owner,
    pub count: u32,
}

/// A node's liveness row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Liveness {
    pub incarnation: u64,
    pub heartbeat: u64,
    pub dead: bool,
}

/// A linearizable store of lock and liveness rows. Each `cas_*` applies `new` only if
/// the row still equals `expected` (`None` = absent), and says whether it did.
#[async_trait]
pub trait AdvisoryLockStore: Send + Sync {
    async fn lock_row(&self, key: i64) -> Result<Option<LockRow>, StoreError>;
    async fn cas_lock_row(
        &self,
        key: i64,
        expected: Option<LockRow>,
        new: Option<LockRow>,
    ) -> Result<bool, StoreError>;
    async fn liveness(&self, node: u64) -> Result<Option<Liveness>, StoreError>;
    async fn cas_liveness(
        &self,
        node: u64,
        expected: Option<Liveness>,
        new: Option<Liveness>,
    ) -> Result<bool, StoreError>;
}

/// An in-process store: linearizable because every operation takes one mutex. The
/// test double for a cluster, and the store of a single-process multi-node harness.
#[derive(Default)]
pub struct MemoryLockStore {
    locks: Mutex<HashMap<i64, LockRow>>,
    live: Mutex<HashMap<u64, Liveness>>,
}

fn guard<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every critical section below is a read or a single insert/remove, so a poisoned
    // map is still consistent.
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn cas_map<K: Eq + std::hash::Hash, V: PartialEq + Copy>(
    map: &mut HashMap<K, V>,
    key: K,
    expected: Option<V>,
    new: Option<V>,
) -> bool {
    if map.get(&key).copied() != expected {
        return false;
    }
    match new {
        Some(v) => map.insert(key, v),
        None => map.remove(&key),
    };
    true
}

#[async_trait]
impl AdvisoryLockStore for MemoryLockStore {
    async fn lock_row(&self, key: i64) -> Result<Option<LockRow>, StoreError> {
        Ok(guard(&self.locks).get(&key).copied())
    }
    async fn cas_lock_row(
        &self,
        key: i64,
        expected: Option<LockRow>,
        new: Option<LockRow>,
    ) -> Result<bool, StoreError> {
        Ok(cas_map(&mut guard(&self.locks), key, expected, new))
    }
    async fn liveness(&self, node: u64) -> Result<Option<Liveness>, StoreError> {
        Ok(guard(&self.live).get(&node).copied())
    }
    async fn cas_liveness(
        &self,
        node: u64,
        expected: Option<Liveness>,
        new: Option<Liveness>,
    ) -> Result<bool, StoreError> {
        Ok(cas_map(&mut guard(&self.live), node, expected, new))
    }
}

/// Renewal and takeover periods.
#[derive(Debug, Clone, Copy)]
pub struct ClusterTiming {
    renew: Duration,
    fence_after: Duration,
    takeover_after: Duration,
}

impl ClusterTiming {
    /// Refuses a configuration under which a holder might not fence before a takeover.
    pub fn new(
        renew: Duration,
        fence_after: Duration,
        takeover_after: Duration,
    ) -> Result<Self, String> {
        // In nanoseconds (u128), where the multiples cannot overflow.
        if renew.as_nanos() == 0 || renew.as_nanos() * 2 > fence_after.as_nanos() {
            return Err(format!(
                "advisory lock renewal {renew:?} must be positive and fit twice in the fence \
                 deadline {fence_after:?}"
            ));
        }
        if fence_after.as_nanos() * 3 >= takeover_after.as_nanos() {
            return Err(format!(
                "advisory lock fence deadline {fence_after:?} must be under a third of the \
                 takeover wait {takeover_after:?}"
            ));
        }
        Ok(Self {
            renew,
            fence_after,
            takeover_after,
        })
    }

    /// Production periods: renew every 1 s, fence after 5 s, take over after 20 s.
    pub fn production() -> Self {
        Self {
            renew: Duration::from_secs(1),
            fence_after: Duration::from_secs(5),
            takeover_after: Duration::from_secs(20),
        }
    }
}

/// Renewal attempts made when registering a new incarnation before giving up.
const REGISTER_ATTEMPTS: usize = 16;
/// Poll interval bounds while waiting for a key held on another node.
const WAIT_MIN: Duration = Duration::from_millis(5);
const WAIT_MAX: Duration = Duration::from_millis(250);

/// One node's participation in the cluster lock table.
pub struct AdvisoryNode {
    id: u64,
    incarnation: u64,
    store: Arc<dyn AdvisoryLockStore>,
    timing: ClusterTiming,
    next_session: AtomicU64,
    fenced: watch::Sender<bool>,
    /// Woken when a hold on this node is released, so same-node waiters retry at once.
    released: Notify,
    /// Rows of dropped sessions, released by the renewal task.
    orphans: Mutex<Vec<(i64, LockRow)>>,
    renewal: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl AdvisoryNode {
    /// Register a new incarnation of node `id` and start renewing it.
    pub async fn start(
        id: u64,
        store: Arc<dyn AdvisoryLockStore>,
        timing: ClusterTiming,
    ) -> Result<Arc<Self>, StoreError> {
        let live = register(id, store.as_ref()).await?;
        let node = Arc::new(Self {
            id,
            incarnation: live.incarnation,
            store,
            timing,
            next_session: AtomicU64::new(1),
            fenced: watch::channel(false).0,
            released: Notify::new(),
            orphans: Mutex::new(Vec::new()),
            renewal: Mutex::new(None),
        });
        let task = tokio::spawn(renew_loop(Arc::downgrade(&node), live));
        *guard(&node.renewal) = Some(task);
        tracing::info!(
            node = id,
            incarnation = live.incarnation,
            "advisory lock node started"
        );
        Ok(node)
    }

    /// A handle for one connection.
    pub fn session(self: &Arc<Self>) -> ClusterSession {
        ClusterSession {
            node: Arc::clone(self),
            id: self.next_session.fetch_add(1, Ordering::Relaxed),
            held: HashMap::new(),
            limit: DEFAULT_LOCKS_PER_SESSION,
        }
    }

    /// Whether this incarnation has fenced; it then serves no lock operation again.
    pub fn is_fenced(&self) -> bool {
        *self.fenced.borrow()
    }

    /// Stop renewing without releasing anything: what a crash looks like to the cluster.
    pub fn crash_for_test(&self) {
        if let Some(task) = guard(&self.renewal).take() {
            task.abort();
        }
    }

    fn owner(&self, session: u64) -> Owner {
        Owner {
            node: self.id,
            incarnation: self.incarnation,
            session,
        }
    }

    fn fence(&self, why: &str) {
        if !self.fenced.send_replace(true) {
            tracing::error!(
                node = self.id,
                incarnation = self.incarnation,
                why,
                "advisory lock node fenced: its sessions are terminated"
            );
        }
        self.released.notify_waiters();
    }

    async fn release_orphans(&self) {
        let pending = std::mem::take(&mut *guard(&self.orphans));
        let mut kept = Vec::new();
        for (key, row) in pending {
            match self.store.cas_lock_row(key, Some(row), None).await {
                // `false`: the row is no longer ours (taken over); nothing to release.
                Ok(_) => self.released.notify_waiters(),
                Err(error) => {
                    tracing::warn!(key, %error, "advisory lock release deferred");
                    kept.push((key, row));
                }
            }
        }
        guard(&self.orphans).extend(kept);
    }
}

/// Claim the next incarnation of `id`.
async fn register(id: u64, store: &dyn AdvisoryLockStore) -> Result<Liveness, StoreError> {
    for _ in 0..REGISTER_ATTEMPTS {
        let old = store.liveness(id).await?;
        let new = Liveness {
            incarnation: old.map_or(1, |l| l.incarnation + 1),
            heartbeat: 0,
            dead: false,
        };
        if store.cas_liveness(id, old, Some(new)).await? {
            return Ok(new);
        }
    }
    Err(StoreError(format!(
        "node {id}'s liveness row kept changing; is another process using this node id?"
    )))
}

/// Renew every `renew`; fence when a renewal has not completed `fence_after` after the
/// last successful one STARTED, or when the row was changed under us.
async fn renew_loop(node: Weak<AdvisoryNode>, mut live: Liveness) {
    let mut last_ok_start = Instant::now();
    loop {
        let Some(n) = node.upgrade() else { return };
        let deadline = last_ok_start + n.timing.fence_after;
        let wake = (Instant::now() + n.timing.renew).min(deadline);
        drop(n);
        tokio::time::sleep_until(wake).await;
        let Some(n) = node.upgrade() else { return };
        if Instant::now() >= deadline {
            n.fence("no renewal completed before the fence deadline");
            return;
        }
        let started = Instant::now();
        let next = Liveness {
            heartbeat: live.heartbeat + 1,
            ..live
        };
        let attempt = n.store.cas_liveness(n.id, Some(live), Some(next));
        match tokio::time::timeout_at(deadline, attempt).await {
            Ok(Ok(true)) => {
                live = next;
                last_ok_start = started;
            }
            Ok(Ok(false)) => {
                n.fence("liveness row changed: another node declared this incarnation dead");
                return;
            }
            Ok(Err(error)) => tracing::warn!(node = n.id, %error, "advisory lock renewal failed"),
            Err(_) => {
                n.fence("renewal did not complete before the fence deadline");
                return;
            }
        }
        n.release_orphans().await;
    }
}

/// What one attempt on a key found.
enum Attempt {
    Taken,
    /// Held by a live-looking owner, whose liveness row is `live`.
    Held {
        owner: Owner,
        live: Liveness,
    },
}

/// One connection's cluster-wide advisory locks.
pub struct ClusterSession {
    node: Arc<AdvisoryNode>,
    id: u64,
    /// The rows this session last wrote: only this session changes them.
    held: HashMap<i64, LockRow>,
    /// Distinct keys this session may hold at once.
    limit: usize,
}

fn store_error(error: StoreError) -> AdvisoryError {
    AdvisoryError::Unavailable(error.to_string())
}

impl ClusterSession {
    /// Becomes `true` when this session's node fences.
    pub fn fenced(&self) -> watch::Receiver<bool> {
        self.node.fenced.subscribe()
    }

    fn check_live(&self) -> Result<(), AdvisoryError> {
        if self.node.is_fenced() {
            return Err(AdvisoryError::Fenced);
        }
        Ok(())
    }

    /// `pg_try_advisory_lock(key)`.
    pub async fn try_lock(&mut self, key: i64) -> Result<bool, AdvisoryError> {
        Ok(matches!(self.attempt(key).await?, Attempt::Taken))
    }

    /// `pg_advisory_lock(key)`: wait until the key is free, ours, or its holder's node
    /// has been silent for the takeover wait.
    pub async fn lock(&mut self, key: i64) -> Result<(), AdvisoryError> {
        let mut seen: Option<(Owner, Liveness, Instant)> = None;
        let mut pause = WAIT_MIN;
        loop {
            let (owner, live) = match self.attempt(key).await? {
                Attempt::Taken => return Ok(()),
                Attempt::Held { owner, live } => (owner, live),
            };
            let since = match seen {
                Some((o, l, at)) if o.node == owner.node && l == live => at,
                _ => Instant::now(),
            };
            seen = Some((owner, live, since));
            if since.elapsed() >= self.node.timing.takeover_after {
                self.declare_dead(owner.node, live).await?;
                continue;
            }
            let released = self.node.released.notified();
            tokio::select! {
                () = released => {}
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(WAIT_MAX);
        }
    }

    /// `pg_advisory_unlock(key)`.
    pub async fn unlock(&mut self, key: i64) -> Result<bool, AdvisoryError> {
        self.check_live()?;
        let Some(row) = self.held.get(&key).copied() else {
            return Ok(false);
        };
        let new = (row.count > 1).then(|| LockRow {
            count: row.count - 1,
            ..row
        });
        if !self
            .node
            .store
            .cas_lock_row(key, Some(row), new)
            .await
            .map_err(store_error)?
        {
            return Err(self.lost(key));
        }
        match new {
            Some(row) => self.held.insert(key, row),
            None => {
                self.node.released.notify_waiters();
                self.held.remove(&key)
            }
        };
        Ok(true)
    }

    async fn attempt(&mut self, key: i64) -> Result<Attempt, AdvisoryError> {
        self.check_live()?;
        let store = Arc::clone(&self.node.store);
        if let Some(row) = self.held.get(&key).copied() {
            let count = row
                .count
                .checked_add(1)
                .ok_or(AdvisoryError::TooManyLocks { limit: self.limit })?;
            let new = LockRow { count, ..row };
            if !store
                .cas_lock_row(key, Some(row), Some(new))
                .await
                .map_err(store_error)?
            {
                return Err(self.lost(key));
            }
            self.held.insert(key, new);
            return Ok(Attempt::Taken);
        }
        if self.held.len() >= self.limit {
            return Err(AdvisoryError::TooManyLocks { limit: self.limit });
        }
        let current = store.lock_row(key).await.map_err(store_error)?;
        if let Some(row) = current {
            let live = store.liveness(row.owner.node).await.map_err(store_error)?;
            match live {
                Some(l) if !l.dead && l.incarnation == row.owner.incarnation => {
                    return Ok(Attempt::Held {
                        owner: row.owner,
                        live: l,
                    });
                }
                // Stale: the owner's incarnation is dead or superseded.
                _ => {}
            }
        }
        let mine = LockRow {
            owner: self.node.owner(self.id),
            count: 1,
        };
        if store
            .cas_lock_row(key, current, Some(mine))
            .await
            .map_err(store_error)?
        {
            self.held.insert(key, mine);
            return Ok(Attempt::Taken);
        }
        // Someone else changed the row between the read and the CAS: report it as held
        // by whoever is there now, so `lock` keeps waiting and `try` answers false.
        let now = store.lock_row(key).await.map_err(store_error)?;
        let owner = now.map_or(mine.owner, |r| r.owner);
        let live = store.liveness(owner.node).await.map_err(store_error)?;
        Ok(Attempt::Held {
            owner,
            live: live.unwrap_or(Liveness {
                incarnation: owner.incarnation,
                heartbeat: 0,
                dead: false,
            }),
        })
    }

    /// Mark `node`'s incarnation dead, against exactly the liveness row we watched.
    async fn declare_dead(&self, node: u64, seen: Liveness) -> Result<(), AdvisoryError> {
        let dead = Liveness { dead: true, ..seen };
        let applied = self
            .node
            .store
            .cas_liveness(node, Some(seen), Some(dead))
            .await
            .map_err(store_error)?;
        if applied {
            tracing::warn!(
                node,
                incarnation = seen.incarnation,
                "advisory lock holder silent past the takeover wait; declared dead"
            );
        }
        Ok(())
    }

    /// Our row changed under us: only a takeover does that, so this node has been
    /// declared dead and must fence.
    fn lost(&mut self, key: i64) -> AdvisoryError {
        self.held.remove(&key);
        self.node
            .fence("a held advisory lock row was replaced by another node");
        AdvisoryError::Fenced
    }
}

impl Drop for ClusterSession {
    // `len() > 0`, not `!is_empty()`: the Lean extraction has no model of
    // `HashMap::is_empty`, and each unmodeled call is a counted gap (`specs/lean/gaps/`).
    #[allow(clippy::len_zero)]
    fn drop(&mut self) {
        if self.node.is_fenced() {
            return;
        }
        let held = std::mem::take(&mut self.held);
        if held.len() > 0 {
            let mut orphans = guard(&self.node.orphans);
            for pair in held {
                orphans.push(pair);
            }
        }
    }
}

/// A listener's cluster lock configuration: the node id, the store, and the current
/// incarnation. A fenced incarnation is replaced on the next use; its own sessions stay
/// fenced (their connections are terminated).
pub struct ClusterLocks {
    node_id: u64,
    store: Arc<dyn AdvisoryLockStore>,
    timing: ClusterTiming,
    current: tokio::sync::Mutex<Option<Arc<AdvisoryNode>>>,
    /// Distinct keys each session may hold at once.
    limit: usize,
}

impl ClusterLocks {
    pub fn new(node_id: u64, store: Arc<dyn AdvisoryLockStore>, timing: ClusterTiming) -> Self {
        Self {
            node_id,
            store,
            timing,
            current: tokio::sync::Mutex::new(None),
            limit: DEFAULT_LOCKS_PER_SESSION,
        }
    }

    /// Sessions may each hold `limit` distinct keys (default
    /// [`DEFAULT_LOCKS_PER_SESSION`]).
    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    /// A session on the live incarnation, starting one if there is none or it fenced.
    pub async fn session(&self) -> Result<ClusterSession, AdvisoryError> {
        let mut current = self.current.lock().await;
        let node = match current.as_ref() {
            Some(node) if !node.is_fenced() => Arc::clone(node),
            _ => {
                let node = AdvisoryNode::start(self.node_id, Arc::clone(&self.store), self.timing)
                    .await
                    .map_err(store_error)?;
                *current = Some(Arc::clone(&node));
                node
            }
        };
        let mut session = node.session();
        session.limit = self.limit;
        Ok(session)
    }
}

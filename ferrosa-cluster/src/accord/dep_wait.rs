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

//! Dependency wait graph with cycle detection and deadlock breaking.
//!
//! In the Accord protocol, a transaction that is committed but not yet applied
//! must wait for all of its dependencies to be applied first. This module
//! implements a waits-for graph that tracks these dependency relationships and
//! refuses any registration that would close a cycle (a deadlock).
//!
//! # Cycle search (t_41fc23b5)
//!
//! The graph is kept ACYCLIC: an edge set that would close a cycle is rolled
//! back and refused, and no other operation adds edges. So a registration can
//! only close a cycle through the waiter itself, via a path from one of the
//! edges it ADDED back to the waiter. `find_cycle_through` searches for exactly
//! that path, once per registration (not once per dependency), iteratively, and
//! BIDIRECTIONALLY: forward from the new dependencies to what they wait on and
//! backward from the waiter to what waits on it, always expanding the side that
//! has done less work, and stopping as soon as either side is exhausted. Its
//! cost is therefore bounded by about twice the SMALLER of the two reachable
//! sets (plus one node's degree), never by the whole backlog: an in-order
//! backlog (nothing waits on the newest transaction yet) costs one unit per
//! dependency. It used to run a fresh recursive DFS of everything reachable
//! from the waiter, with a fresh visited set and a sort of every node's deps,
//! once PER dependency, under the graph lock — a live node spent 100% of a
//! data-rt thread in it.
//!
//! # Deadlock breaking
//!
//! When a cycle is detected, the transaction with the **highest** `t0`
//! (coordinator-proposed timestamp) is aborted. This is deterministic: every
//! replica will make the same choice for the same cycle.
//!
//! # Timeout
//!
//! If a transaction waits longer than 10 seconds for a dependency, it is
//! aborted with a timeout error.

// these calls block waiting on other transactions; the wait dominates any return cost.
#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};

use ferrosa_common::accord::TxnId;
use ferrosa_common::accord_deps::DepSet;

/// Default dependency wait timeout: 10 seconds.
const DEP_WAIT_TIMEOUT: Duration = Duration::from_secs(10);

/// Cycle-search work (edges examined) above which ONE registration is reported
/// as slow. Externalized tunable: [`WAIT_SEARCH_WARN_EDGES_ENV`], also settable
/// as `[accord] wait_search_warn_edges` in `ferrosa.toml`. A REPORTING bound,
/// never a cap: the search always completes, so the cycle answer is never
/// guessed. The fixed search costs about one unit per dependency on an in-order
/// backlog, so 100,000 is far above healthy and far below the per-dependency
/// re-walk that pinned a node (t_41fc23b5).
pub const DEFAULT_WAIT_SEARCH_WARN_EDGES: u64 = 100_000;

/// Environment variable for [`DEFAULT_WAIT_SEARCH_WARN_EDGES`].
pub const WAIT_SEARCH_WARN_EDGES_ENV: &str = "FERROSA_ACCORD_WAIT_SEARCH_WARN_EDGES";

/// Parse the slow-registration bound. Unset means the default; a value that is
/// not a whole number above zero is an error, never a silent default.
pub fn parse_wait_search_warn_edges(raw: Option<&str>) -> Result<u64, String> {
    let Some(raw) = raw else {
        return Ok(DEFAULT_WAIT_SEARCH_WARN_EDGES);
    };
    match raw.trim().parse::<u64>() {
        Ok(edges) if edges > 0 => Ok(edges),
        Ok(_) => Err(format!(
            "{WAIT_SEARCH_WARN_EDGES_ENV} = {raw:?} must be above zero"
        )),
        Err(e) => Err(format!(
            "{WAIT_SEARCH_WARN_EDGES_ENV} = {raw:?} is not a whole number: {e}"
        )),
    }
}

fn env_wait_search_warn_edges() -> Result<u64, String> {
    match std::env::var(WAIT_SEARCH_WARN_EDGES_ENV) {
        Ok(raw) => parse_wait_search_warn_edges(Some(&raw)),
        Err(std::env::VarError::NotPresent) => parse_wait_search_warn_edges(None),
        Err(std::env::VarError::NotUnicode(raw)) => Err(format!(
            "{WAIT_SEARCH_WARN_EDGES_ENV} = {raw:?} is not valid UTF-8"
        )),
    }
}

/// Check the dep-wait tunables in the environment. The node calls this at
/// startup and refuses to start on an error.
pub fn validate_tunable_env() -> Result<(), String> {
    env_wait_search_warn_edges().map(|_| ())
}

/// The slow-registration bound from the environment. A malformed value is
/// refused at startup by [`validate_tunable_env`]; one set later (an embedding
/// test) fails loud here rather than running with a bound nobody chose.
pub(crate) fn wait_search_warn_edges_or_panic() -> u64 {
    env_wait_search_warn_edges().unwrap_or_else(|e| panic!("{e}"))
}

/// A change in whether dependency registrations are slow — reported on the
/// EDGES of an episode, never once per registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlowSearchEdge {
    /// The first registration over the bound after a healthy one.
    Started {
        /// Work that registration cost.
        work: u64,
    },
    /// The first registration back under the bound.
    Recovered {
        /// Registrations over the bound during the episode.
        slow_registrations: u64,
        /// The most expensive of them.
        worst_work: u64,
    },
}

/// Turns per-registration search costs into episode edges: one line when
/// registrations start exceeding the bound, one when they come back under it,
/// however long the episode lasts.
#[derive(Debug, Clone)]
pub struct SlowSearchReporter {
    bound: u64,
    slow_registrations: u64,
    worst_work: u64,
}

impl SlowSearchReporter {
    /// A reporter for `bound` edges examined per registration (above zero).
    pub fn new(bound: u64) -> Self {
        assert!(
            bound > 0,
            "a slow-search bound of zero would report every registration"
        );
        Self {
            bound,
            slow_registrations: 0,
            worst_work: 0,
        }
    }

    /// Record one registration's search work; returns the edge it crossed, if any.
    pub fn observe(&mut self, work: u64) -> Option<SlowSearchEdge> {
        let slow = work > self.bound;
        let in_episode = self.slow_registrations > 0;
        match (slow, in_episode) {
            (true, false) => {
                self.slow_registrations = 1;
                self.worst_work = work;
                Some(SlowSearchEdge::Started { work })
            }
            (true, true) => {
                self.slow_registrations += 1;
                self.worst_work = self.worst_work.max(work);
                None
            }
            (false, true) => {
                let edge = SlowSearchEdge::Recovered {
                    slow_registrations: self.slow_registrations,
                    worst_work: self.worst_work,
                };
                self.slow_registrations = 0;
                self.worst_work = 0;
                Some(edge)
            }
            (false, false) => None,
        }
    }
}

// ---------------------------------------------------------------------------
// DepWaitError
// ---------------------------------------------------------------------------

/// Errors that can occur during dependency waiting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DepWaitError {
    /// A cycle was detected in the waits-for graph.
    CycleDetected {
        /// The transactions forming the cycle, in order.
        cycle: Vec<TxnId>,
    },
    /// The transaction with the highest t0 in a cycle was aborted.
    Aborted {
        /// The transaction that was aborted.
        txn_id: TxnId,
        /// Reason for the abort.
        reason: String,
    },
    /// The wait timed out after the configured duration.
    Timeout {
        /// The transaction that timed out.
        txn_id: TxnId,
        /// How long the transaction waited.
        waited: Duration,
    },
}

impl std::fmt::Display for DepWaitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DepWaitError::CycleDetected { cycle } => {
                write!(f, "dependency cycle detected: {} transactions", cycle.len())
            }
            DepWaitError::Aborted { txn_id, reason } => {
                write!(f, "transaction t0={} aborted: {}", txn_id.0.time, reason)
            }
            DepWaitError::Timeout { txn_id, waited } => {
                write!(
                    f,
                    "transaction t0={} timed out after {:?}",
                    txn_id.0.time, waited
                )
            }
        }
    }
}

impl std::error::Error for DepWaitError {}

// ---------------------------------------------------------------------------
// DepWaitGraph
// ---------------------------------------------------------------------------

/// One parked transaction.
struct Wait {
    /// What it was registered on. SHARED with the transaction's own state, so it
    /// also names dependencies that have resolved since; ask
    /// [`DepWaitGraph::is_open_for`] which still hold it up.
    deps: DepSet,
    /// When it registered, in registration order (see [`DepWaitGraph::open`]).
    seq: u64,
    /// One dependency that still holds it up. Only when that one resolves is the
    /// list looked at again. `None` only for a waiter whose last dependency was
    /// aborted, which nothing wakes.
    watch: Option<TxnId>,
    /// For timeout tracking.
    since: Instant,
}

/// The earliest possible id, for range scans over `(dependency, waiter)` pairs.
const FIRST_TXN: TxnId = TxnId(ferrosa_common::accord::Timestamp {
    epoch: 0,
    time: 0,
    seq: 0,
    node: 0,
});

/// Waits-for graph for Accord dependency ordering.
///
/// Tracks which transactions are waiting on which dependencies, detects
/// cycles, and breaks deadlocks by aborting the transaction with the
/// highest `t0` in the cycle.
///
/// # Storage (t_243e5110)
///
/// A waiter `w` waits on dependency `d` exactly when `w`'s list names `d` and `d`
/// has not resolved since `w` registered. No edge is stored on its own: N
/// transactions stalled on one key have N²/2 edges, and holding those twice was
/// most of the memory that killed a node. Both directions are answered from the
/// shared lists and `open`.
pub struct DepWaitGraph {
    /// The parked transactions.
    waiting: HashMap<TxnId, Wait>,
    /// The same, by registration order, for [`Self::waiters_of`].
    by_seq: BTreeMap<u64, TxnId>,
    /// Dependencies some waiter registered on that have not resolved, with the
    /// `seq` of the first registration that named them.
    ///
    /// An entry applies only to waiters registered at or after it. That keeps a
    /// resolved dependency resolved for the waiters that saw it resolve even when
    /// its `applied` record is forgotten and a later waiter names it again.
    open: BTreeMap<TxnId, u64>,
    /// `(dependency, waiter)` for every waiter's `watch`.
    watched: BTreeSet<(TxnId, TxnId)>,
    next_seq: u64,
    /// Applied transactions mapped to the time they were marked applied.
    /// Entries are pruned by [`prune()`](Self::prune) to bound memory.
    applied: HashMap<TxnId, Instant>,
    /// Aborted transactions mapped to the time they were aborted.
    /// Entries are pruned by [`prune()`](Self::prune) to bound memory.
    aborted: HashMap<TxnId, Instant>,
    /// Configurable timeout duration.
    timeout: Duration,
    /// Cumulative cycle-search work: one unit per graph edge (or seed) examined.
    search_work: u64,
    /// Reused search state, so a registration allocates nothing in steady state.
    scratch: SearchScratch,
}

/// What one successful [`DepWaitGraph::register_waits`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitRegistration {
    /// At least one dependency is not applied: the caller must PARK the waiter.
    pub waiting: bool,
    /// The edges this call ADDED (dependencies the waiter was not already
    /// waiting on). [`DepWaitGraph::unregister_waits`] rolls back exactly these.
    pub added: Vec<TxnId>,
    /// Cycle-search work this registration cost (edges or seeds examined).
    pub work: u64,
}

/// Search state reused across registrations: parent maps that double as the
/// visited sets, and the two work stacks. Cleared, not reallocated, per search.
#[derive(Default)]
struct SearchScratch {
    /// Forward-visited node -> the node it was reached from (a seed maps to the
    /// waiter, which ends the walk back).
    forward: HashMap<TxnId, TxnId>,
    /// Backward-visited node -> the node it waits on, one step toward the waiter
    /// (the waiter maps to itself).
    backward: HashMap<TxnId, TxnId>,
    forward_stack: Vec<TxnId>,
    backward_stack: Vec<TxnId>,
}

/// Scratch capacity kept between searches; a larger one-off search is released
/// back to this so a single huge backlog does not pin its high-water mark.
const SCRATCH_RETAINED_ENTRIES: usize = 16 * 1024;

impl SearchScratch {
    fn reset(&mut self) {
        self.forward.clear();
        self.backward.clear();
        self.forward_stack.clear();
        self.backward_stack.clear();
        self.forward.shrink_to(SCRATCH_RETAINED_ENTRIES);
        self.backward.shrink_to(SCRATCH_RETAINED_ENTRIES);
        self.forward_stack.shrink_to(SCRATCH_RETAINED_ENTRIES);
        self.backward_stack.shrink_to(SCRATCH_RETAINED_ENTRIES);
    }
}

impl DepWaitGraph {
    /// Create a new empty wait graph with the default 10-second timeout.
    pub fn new() -> Self {
        Self::with_timeout(DEP_WAIT_TIMEOUT)
    }

    /// Create a new wait graph with a custom timeout.
    pub fn with_timeout(timeout: Duration) -> Self {
        Self {
            waiting: HashMap::new(),
            by_seq: BTreeMap::new(),
            open: BTreeMap::new(),
            watched: BTreeSet::new(),
            next_seq: 0,
            applied: HashMap::new(),
            aborted: HashMap::new(),
            timeout,
            search_work: 0,
            scratch: SearchScratch::default(),
        }
    }

    /// Register a dependency wait: `waiter` is waiting for `dep` to be applied.
    ///
    /// Returns `Ok(())` if the wait was registered (or `dep` is already applied),
    /// or `Err(DepWaitError::CycleDetected)` if adding this edge would create a cycle.
    /// The single-edge form of [`Self::register_waits`].
    pub fn register_wait(&mut self, waiter: TxnId, dep: TxnId) -> Result<(), DepWaitError> {
        self.register_waits(waiter, &DepSet::from(vec![dep]))
            .map(|_| ())
    }

    /// Register every wait `waiter` has on `deps` as ONE step: add each edge to
    /// a dependency that has not applied, then search for a cycle once.
    ///
    /// Invariants (t_41fc23b5):
    /// - no cycle is ever admitted: if the added edges close one, every edge
    ///   THIS call added is rolled back and `CycleDetected` is returned;
    /// - no wait is lost: edges the waiter already had are kept on a refusal
    ///   (an earlier, admitted registration's parked write-set still needs them
    ///   to wake), and an edge is added for every unapplied dependency;
    /// - a refusal leaves no partial edge: the graph is exactly as before.
    ///
    /// `waiting` is true when any dependency is unapplied (even if the edge was
    /// already registered), so the caller parks exactly as before.
    pub fn register_waits(
        &mut self,
        waiter: TxnId,
        deps: &DepSet,
    ) -> Result<WaitRegistration, DepWaitError> {
        let held = self.waiting.get(&waiter);
        let mut waiting = false;
        let mut added: Vec<TxnId> = Vec::new();
        for dep in deps.iter() {
            if self.applied.contains_key(dep) {
                continue;
            }
            waiting = true;
            if !held.is_some_and(|wait| self.waits_on(wait, dep)) {
                added.push(*dep);
            }
        }
        if added.is_empty() {
            // Nothing to wait for, or every edge was already admitted: nothing
            // new can close a cycle.
            return Ok(WaitRegistration {
                waiting,
                added,
                work: 0,
            });
        }

        self.add_edges(waiter, deps, &added);
        let (cycle, work) = self.find_cycle_through(waiter, &added);
        self.search_work = self.search_work.saturating_add(work);
        if let Some(cycle) = cycle {
            self.unregister_waits(waiter, &added);
            return Err(DepWaitError::CycleDetected { cycle });
        }
        Ok(WaitRegistration {
            waiting,
            added,
            work,
        })
    }

    /// Record `waiter` as waiting on `added` (the unresolved entries of `deps` it
    /// was not waiting on yet) besides whatever it already waits on.
    fn add_edges(&mut self, waiter: TxnId, deps: &DepSet, added: &[TxnId]) {
        let seq = self.next_seq;
        self.next_seq += 1;
        let (deps, since) = match self.waiting.get(&waiter) {
            // Share the caller's list whole. The entries in it that have applied
            // are not open, so they hold nothing up.
            None => (deps.clone(), Instant::now()),
            // The new `seq` would reopen a dependency that resolved for this
            // waiter and that another one has named since, so drop the resolved.
            Some(wait) => {
                let mut merged = wait.deps.clone();
                for dep in wait.deps.iter().filter(|dep| !self.waits_on(wait, dep)) {
                    merged.remove(dep);
                }
                for dep in added {
                    merged.insert(*dep);
                }
                (merged, wait.since)
            }
        };
        self.remove_waiter(&waiter);
        for dep in added {
            self.open.entry(*dep).or_insert(seq);
        }
        self.by_seq.insert(seq, waiter);
        self.waiting.insert(
            waiter,
            Wait {
                deps,
                seq,
                watch: None,
                since,
            },
        );
        let watching = self.watch_next(waiter);
        debug_assert!(watching, "a waiter with an added edge waits on something");
    }

    /// Whether `dep`, named by a waiter that registered at `seq`, still holds it up.
    fn is_open_for(&self, seq: u64, dep: &TxnId) -> bool {
        self.open.get(dep).is_some_and(|opened| *opened <= seq)
    }

    fn waits_on(&self, wait: &Wait, dep: &TxnId) -> bool {
        self.is_open_for(wait.seq, dep) && wait.deps.contains(dep)
    }

    /// Point `waiter`'s watch at a dependency that still holds it up. `false`
    /// when there is none left.
    fn watch_next(&mut self, waiter: TxnId) -> bool {
        let Some(wait) = self.waiting.get(&waiter) else {
            return false;
        };
        let (old, next) = (wait.watch, self.unresolved_dep(wait));
        if let Some(old) = old {
            self.watched.remove(&(old, waiter));
        }
        if let Some(next) = next {
            self.watched.insert((next, waiter));
        }
        if let Some(wait) = self.waiting.get_mut(&waiter) {
            wait.watch = next;
        }
        next.is_some()
    }

    /// A dependency that still holds `wait` up, if there is one.
    ///
    /// Looks at the waiter's list and at the open dependencies in step, newest
    /// first, and stops when either runs out: the cost is about twice the shorter
    /// of the two. The newest is the best one to watch, because a backlog drains
    /// oldest first and the watch then moves at most once.
    fn unresolved_dep(&self, wait: &Wait) -> Option<TxnId> {
        let (first, last) = (wait.deps.first()?, wait.deps.last()?);
        let mut open = self.open.range(first..=last).rev();
        for dep in wait.deps.iter().rev() {
            if self.is_open_for(wait.seq, dep) {
                return Some(*dep);
            }
            let (candidate, opened) = open.next()?;
            if *opened <= wait.seq && wait.deps.contains(candidate) {
                return Some(*candidate);
            }
        }
        None
    }

    /// Roll back exactly the edges `waiter -> dep` for each `dep` in `added`
    /// (what one [`Self::register_waits`] call returned), leaving every other
    /// wait in place. When that leaves `waiter` waiting on nothing, its wait
    /// entry is cleared too, as for a woken waiter.
    pub fn unregister_waits(&mut self, waiter: TxnId, added: &[TxnId]) {
        let Some(wait) = self.waiting.get_mut(&waiter) else {
            return;
        };
        for dep in added {
            wait.deps.remove(dep);
        }
        if !self.watch_next(waiter) {
            self.remove_waiter(&waiter);
        }
    }

    /// Break a cycle by aborting the transaction with the highest `t0`.
    ///
    /// Returns the `TxnId` of the aborted transaction and removes all its
    /// edges from the graph.
    pub fn break_cycle(&mut self, cycle: &[TxnId]) -> Result<TxnId, DepWaitError> {
        assert!(!cycle.is_empty(), "cycle must not be empty");

        // Find the transaction with the highest t0.
        let victim = cycle
            .iter()
            .max_by_key(|txn_id| txn_id.0)
            .copied()
            .expect("cycle is non-empty");

        // Remove victim from the graph.
        self.remove_txn(victim);
        self.aborted.insert(victim, Instant::now());

        Ok(victim)
    }

    /// Mark a transaction as applied (completed).
    ///
    /// Returns the set of transactions that were waiting on this dep and
    /// are now unblocked (have no remaining dependencies).
    pub fn mark_applied(&mut self, txn_id: TxnId) -> Vec<TxnId> {
        self.applied.insert(txn_id, Instant::now());
        self.open.remove(&txn_id);

        // Only a waiter watching this dependency can have lost its last one: any
        // other is watching one that is still open.
        let mut woken = Vec::new();
        for waiter in self.watchers_of(txn_id) {
            if !self.watch_next(waiter) {
                self.remove_waiter(&waiter);
                woken.push(waiter);
            }
        }

        // Also remove the txn itself if it was waiting on anything.
        self.remove_waiter(&txn_id);
        woken
    }

    fn watchers_of(&self, dep: TxnId) -> Vec<TxnId> {
        self.watched
            .range((dep, FIRST_TXN)..)
            .take_while(|(watched, _)| *watched == dep)
            .map(|(_, waiter)| *waiter)
            .collect()
    }

    /// Forget every wait `waiter` registered (its forward edges only; others
    /// waiting on `waiter` keep waiting). Used when a transaction's apply is
    /// refused part-way through registering its waits, so no half-registered
    /// waiter is later woken with nothing parked to apply.
    pub fn clear_waits(&mut self, waiter: TxnId) {
        self.remove_waiter(&waiter);
    }

    fn remove_waiter(&mut self, waiter: &TxnId) {
        if let Some(wait) = self.waiting.remove(waiter) {
            self.by_seq.remove(&wait.seq);
            if let Some(dep) = wait.watch {
                self.watched.remove(&(dep, *waiter));
            }
        }
    }

    /// The transactions currently parked waiting on `dep`.
    pub fn waiters_of(&self, dep: &TxnId) -> Vec<TxnId> {
        self.possible_waiters_of(dep)
            .filter(|waiter| self.is_edge(waiter, dep))
            .collect()
    }

    /// Every waiter that registered since `dep` was first named: the only ones
    /// that can be waiting on it. Empty for a dependency nobody names, which is
    /// what a transaction committing in order is.
    fn possible_waiters_of(&self, dep: &TxnId) -> impl Iterator<Item = TxnId> + '_ {
        let opened = self.open.get(dep).copied();
        opened
            .into_iter()
            .flat_map(|opened| self.by_seq.range(opened..).map(|(_, waiter)| *waiter))
    }

    fn is_edge(&self, waiter: &TxnId, dep: &TxnId) -> bool {
        self.waiting
            .get(waiter)
            .is_some_and(|wait| self.waits_on(wait, dep))
    }

    /// Drop `waiter`'s wait on `dep` WITHOUT marking `dep` applied: the caller
    /// has established that `dep` executes after `waiter`, so `waiter` must not
    /// wait for it. Returns `true` when that was `waiter`'s last wait, i.e. it is
    /// now unblocked (its graph entries are cleared, as for a woken waiter).
    /// Returns `false` when `waiter` still waits on others or was not waiting on
    /// `dep` at all.
    pub fn waive(&mut self, waiter: TxnId, dep: TxnId) -> bool {
        if !self.is_edge(&waiter, &dep) {
            return false;
        }
        self.unregister_waits(waiter, &[dep]);
        !self.waiting.contains_key(&waiter)
    }

    /// Check if a transaction has been applied.
    pub fn is_applied(&self, txn_id: &TxnId) -> bool {
        self.applied.contains_key(txn_id)
    }

    /// Check if a transaction has been aborted.
    pub fn is_aborted(&self, txn_id: &TxnId) -> bool {
        self.aborted.contains_key(txn_id)
    }

    /// Returns the number of entries in the applied set.
    pub fn applied_count(&self) -> usize {
        self.applied.len()
    }

    /// Returns the number of entries in the aborted set.
    pub fn aborted_count(&self) -> usize {
        self.aborted.len()
    }

    /// Evicts entries from `applied` and `aborted` that are older than `max_age`.
    ///
    /// Returns the total number of entries removed.
    ///
    /// Call this periodically from the maintenance loop (e.g., every 60 seconds
    /// with `max_age = 10 * timeout`) to prevent the sets from growing
    /// without bound under sustained write traffic.
    pub fn prune(&mut self, max_age: Duration) -> usize {
        let now = Instant::now();
        let before = self.applied.len() + self.aborted.len();
        self.applied
            .retain(|_, inserted_at| now.duration_since(*inserted_at) < max_age);
        self.aborted
            .retain(|_, inserted_at| now.duration_since(*inserted_at) < max_age);
        let after = self.applied.len() + self.aborted.len();
        before - after
    }

    /// Forget the `applied`/`aborted` record of the given transactions by EXACT
    /// id, returning how many `applied` entries were dropped.
    ///
    /// This is the bound the graph's own bookkeeping needs in production, and it
    /// is deliberately NOT `prune(max_age)`: an AGE bound applied to the graph
    /// alone can forget a dependency whose `TxnState` is still live (the apply
    /// path keeps such a dependency in the waiter's set), so the waiter registers
    /// on it, is never woken (it was already marked applied), and parks until its
    /// own bound expires and is abandoned — the liveness failure the apply path
    /// already fixed once. The state is the right key, not the clock.
    ///
    /// Called in lockstep with the state machine's applied-txn prune, on the ids
    /// it just forgot: once a transaction's `TxnState` is gone no live waiter can
    /// name it (the apply path filters out dependencies with no live state), and
    /// every waiter it had was woken when it was marked applied — so its record
    /// can never be read again.
    pub fn forget(&mut self, txns: &[TxnId]) -> usize {
        let mut forgotten = 0;
        for txn in txns {
            if self.applied.remove(txn).is_some() {
                forgotten += 1;
            }
            self.aborted.remove(txn);
        }
        // A dependency whose last waiter was waived or refused stays open until
        // it applies. One that never does would stay for good.
        if self.waiting.is_empty() {
            self.open.clear();
        }
        forgotten
    }

    /// Check if a transaction is currently waiting.
    pub fn is_waiting(&self, txn_id: &TxnId) -> bool {
        self.waiting.contains_key(txn_id)
    }

    /// The transactions that `txn_id` is waiting on, earliest first. `None` when
    /// it is not parked.
    pub fn deps_of(&self, txn_id: &TxnId) -> Option<Vec<TxnId>> {
        self.waiting
            .get(txn_id)
            .map(|wait| self.unresolved(wait).collect())
    }

    /// The earliest transaction that `txn_id` is waiting on.
    pub fn earliest_dep_of(&self, txn_id: &TxnId) -> Option<TxnId> {
        self.waiting
            .get(txn_id)
            .and_then(|wait| self.unresolved(wait).next())
    }

    fn unresolved<'a>(&'a self, wait: &'a Wait) -> impl Iterator<Item = TxnId> + 'a {
        wait.deps
            .iter()
            .copied()
            .filter(move |dep| self.is_open_for(wait.seq, dep))
    }

    /// Check for timed-out waiters.
    ///
    /// Returns the list of transactions that have exceeded the timeout.
    pub fn check_timeouts(&self) -> Vec<TxnId> {
        let now = Instant::now();
        self.waiting
            .iter()
            .filter(|(_, wait)| now.duration_since(wait.since) >= self.timeout)
            .map(|(txn_id, _)| *txn_id)
            .collect()
    }

    /// Abort a transaction due to timeout.
    ///
    /// Returns a `DepWaitError::Timeout` with the elapsed duration.
    pub fn abort_timeout(&mut self, txn_id: TxnId) -> DepWaitError {
        let waited = self
            .waiting
            .get(&txn_id)
            .map(|wait| Instant::now().duration_since(wait.since))
            .unwrap_or(self.timeout);

        self.remove_txn(txn_id);
        self.aborted.insert(txn_id, Instant::now());

        DepWaitError::Timeout { txn_id, waited }
    }

    /// Cumulative cycle-search work since this graph was built: one unit per
    /// edge (or seed) the search examined. The deterministic cost instrument the
    /// scale tests bound, and a counter a metrics exporter can sample.
    pub fn cycle_search_work(&self) -> u64 {
        self.search_work
    }

    /// Return the number of transactions currently waiting.
    pub fn waiting_count(&self) -> usize {
        self.waiting.len()
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    /// Remove a transaction from the graph entirely: its own waits, and every
    /// wait on it. A waiter that leaves with nothing to wait for stays parked;
    /// only an applied dependency wakes one.
    fn remove_txn(&mut self, txn_id: TxnId) {
        self.remove_waiter(&txn_id);
        self.open.remove(&txn_id);
        for waiter in self.watchers_of(txn_id) {
            self.watch_next(waiter);
        }
    }

    /// Find a path from one of `seeds` (the dependencies a registration just added
    /// as `waiter -> seed` edges) back to `waiter`, i.e. a cycle those edges close.
    ///
    /// Returns the cycle (starting at `waiter`, in wait order) or `None`, plus the
    /// work done: one unit per seed and per edge examined. The search is iterative
    /// and bidirectional (see the module docs): it always expands the side that has
    /// examined fewer edges, and a side that runs out of nodes has enumerated its
    /// whole reachable set without meeting the other, which proves no path exists.
    ///
    /// Precondition: the graph WITHOUT the seed edges is acyclic (the invariant
    /// [`Self::register_waits`] maintains), so any new cycle passes through
    /// `waiter` and one of the seed edges. The answer (cycle or not) is
    /// deterministic, and only the cycle's existence is acted on.
    fn find_cycle_through(&mut self, waiter: TxnId, seeds: &[TxnId]) -> (Option<Vec<TxnId>>, u64) {
        let mut scratch = std::mem::take(&mut self.scratch);
        let found = self.search(waiter, seeds, &mut scratch);
        self.scratch = scratch;
        found
    }

    fn search(
        &self,
        waiter: TxnId,
        seeds: &[TxnId],
        scratch: &mut SearchScratch,
    ) -> (Option<Vec<TxnId>>, u64) {
        scratch.reset();
        let mut work: u64 = 0;
        for seed in seeds {
            work += 1;
            if *seed == waiter {
                return (Some(vec![waiter]), work);
            }
            if scratch.forward.insert(*seed, waiter).is_none() {
                scratch.forward_stack.push(*seed);
            }
        }
        scratch.backward.insert(waiter, waiter);
        scratch.backward_stack.push(waiter);

        let (mut forward_work, mut backward_work) = (0u64, 0u64);
        // Each iteration pops a node that was pushed at most once per side, so the
        // loop runs at most once per node of either side. Reaching the cap would mean
        // a node was pushed twice — a broken visited set — and is refused loudly
        // rather than answered "no cycle".
        let max_iterations = 2 * (self.waiting.len() + self.open.len() + seeds.len() + 2);
        for iteration in 0.. {
            assert!(
                iteration <= max_iterations,
                "dep-wait cycle search exceeded its node bound ({max_iterations}): visited sets are corrupt"
            );
            let meet = if backward_work <= forward_work {
                let Some(node) = scratch.backward_stack.pop() else {
                    break;
                };
                // A waiter that turns out not to name the node was still examined.
                let waiters = self
                    .possible_waiters_of(&node)
                    .map(|waiter| self.is_edge(&waiter, &node).then_some(waiter));
                expand(
                    waiters,
                    node,
                    &mut scratch.backward,
                    &scratch.forward,
                    &mut scratch.backward_stack,
                    &mut backward_work,
                )
            } else {
                let Some(node) = scratch.forward_stack.pop() else {
                    break;
                };
                let deps = self
                    .waiting
                    .get(&node)
                    .into_iter()
                    .flat_map(|wait| self.unresolved(wait).map(Some));
                expand(
                    deps,
                    node,
                    &mut scratch.forward,
                    &scratch.backward,
                    &mut scratch.forward_stack,
                    &mut forward_work,
                )
            };
            if let Some(meet) = meet {
                work += forward_work + backward_work;
                return (Some(cycle_through(waiter, meet, scratch)), work);
            }
        }
        work += forward_work + backward_work;
        (None, work)
    }
}

/// Expand `node` on one side of the search: visit each neighbour once, recording
/// `node` as its parent. `None` is a candidate that proved not to be one. Returns
/// the first neighbour the OTHER side has already visited — where the two
/// searches meet.
fn expand(
    neighbours: impl Iterator<Item = Option<TxnId>>,
    node: TxnId,
    visited: &mut HashMap<TxnId, TxnId>,
    other: &HashMap<TxnId, TxnId>,
    stack: &mut Vec<TxnId>,
    work: &mut u64,
) -> Option<TxnId> {
    for next in neighbours {
        *work += 1;
        let Some(next) = next else { continue };
        if visited.contains_key(&next) {
            continue;
        }
        visited.insert(next, node);
        if other.contains_key(&next) {
            return Some(next);
        }
        stack.push(next);
    }
    None
}

/// Rebuild the cycle once the searches meet at `meet`: `waiter`, then the
/// forward chain seed -> ... -> `meet`, then the backward chain from `meet` on
/// toward (and excluding) `waiter`.
fn cycle_through(waiter: TxnId, meet: TxnId, scratch: &SearchScratch) -> Vec<TxnId> {
    let mut forward_chain: Vec<TxnId> = Vec::new();
    let mut cursor = meet;
    for _ in 0..=scratch.forward.len() {
        if cursor == waiter && !forward_chain.is_empty() {
            break;
        }
        forward_chain.push(cursor);
        match scratch.forward.get(&cursor) {
            Some(parent) if *parent != waiter => cursor = *parent,
            _ => break,
        }
    }
    forward_chain.reverse();
    let mut cycle = vec![waiter];
    cycle.extend(forward_chain.into_iter().filter(|n| *n != waiter));
    let mut cursor = meet;
    for _ in 0..=scratch.backward.len() {
        match scratch.backward.get(&cursor) {
            Some(next) if *next != waiter && *next != cursor => {
                cycle.push(*next);
                cursor = *next;
            }
            _ => break,
        }
    }
    cycle
}

impl Default for DepWaitGraph {
    fn default() -> Self {
        Self::new()
    }
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::accord::Timestamp;
    use std::collections::HashSet;

    /// Helper: create a TxnId with a given time value for easy ordering.
    fn txn(time: u64) -> TxnId {
        TxnId(Timestamp {
            epoch: 0,
            time,
            seq: 0,
            node: 1,
        })
    }

    // -----------------------------------------------------------------------
    // Test 1: dep_wait_simple_chain
    // -----------------------------------------------------------------------

    #[test]
    fn dep_wait_simple_chain() {
        // A waits for B. B completes. A wakes.
        let mut graph = DepWaitGraph::new();

        let a = txn(100);
        let b = txn(200);

        // A registers a wait on B.
        graph.register_wait(a, b).expect("no cycle");

        // A should be waiting.
        assert!(graph.is_waiting(&a), "A must be waiting");
        assert!(!graph.is_waiting(&b), "B must not be waiting");

        // B completes (applied).
        let woken = graph.mark_applied(b);

        // A should be woken.
        assert_eq!(woken, vec![a], "A must be woken when B is applied");
        assert!(!graph.is_waiting(&a), "A must no longer be waiting");
        assert!(graph.is_applied(&b), "B must be marked as applied");
    }

    // -----------------------------------------------------------------------
    // Test 2: dep_wait_transitive
    // -----------------------------------------------------------------------

    #[test]
    fn dep_wait_transitive() {
        // A waits for B, B waits for C. C completes, then B completes.
        // Both wake in order.
        let mut graph = DepWaitGraph::new();

        let a = txn(100);
        let b = txn(200);
        let c = txn(300);

        // A waits for B.
        graph.register_wait(a, b).expect("no cycle");
        // B waits for C.
        graph.register_wait(b, c).expect("no cycle");

        assert!(graph.is_waiting(&a));
        assert!(graph.is_waiting(&b));

        // C completes -> B wakes.
        let woken_from_c = graph.mark_applied(c);
        assert_eq!(woken_from_c, vec![b], "B must wake when C is applied");
        assert!(graph.is_waiting(&a), "A must still be waiting (on B)");

        // B completes -> A wakes.
        let woken_from_b = graph.mark_applied(b);
        assert_eq!(woken_from_b, vec![a], "A must wake when B is applied");
        assert!(!graph.is_waiting(&a), "A must no longer be waiting");
    }

    // -----------------------------------------------------------------------
    // Test 3: dep_wait_deadlock_detection
    // -----------------------------------------------------------------------

    #[test]
    fn dep_wait_deadlock_detection() {
        // A -> B -> A cycle detected.
        let mut graph = DepWaitGraph::new();

        let a = txn(100);
        let b = txn(200);

        // A waits for B.
        graph.register_wait(a, b).expect("no cycle yet");

        // B waits for A -> cycle!
        let result = graph.register_wait(b, a);
        assert!(result.is_err(), "cycle must be detected");

        match result.unwrap_err() {
            DepWaitError::CycleDetected { cycle } => {
                // The cycle must contain both A and B.
                assert!(
                    cycle.contains(&a) && cycle.contains(&b),
                    "cycle must contain both A ({:?}) and B ({:?}), got {:?}",
                    a,
                    b,
                    cycle,
                );
            }
            other => panic!("expected CycleDetected, got {:?}", other),
        }
    }

    // -----------------------------------------------------------------------
    // Test 4: dep_wait_cycle_break
    // -----------------------------------------------------------------------

    #[test]
    fn dep_wait_cycle_break() {
        // Cycle A -> B -> A, broken by aborting highest t0 (B, t0=200).
        let mut graph = DepWaitGraph::new();

        let a = txn(100); // lower t0
        let b = txn(200); // higher t0

        // A waits for B.
        graph.register_wait(a, b).expect("no cycle yet");

        // B waits for A -> cycle detected.
        let result = graph.register_wait(b, a);
        assert!(result.is_err());

        let cycle = match result.unwrap_err() {
            DepWaitError::CycleDetected { cycle } => cycle,
            other => panic!("expected CycleDetected, got {:?}", other),
        };

        // Break the cycle: victim must be B (highest t0 = 200).
        let victim = graph.break_cycle(&cycle).expect("break_cycle must succeed");
        assert_eq!(
            victim, b,
            "victim must be B (highest t0); got t0={}",
            victim.0.time,
        );
        assert!(graph.is_aborted(&b), "B must be marked as aborted");

        // A should no longer be blocked (B was removed from graph).
        // A was waiting on B, and B was removed, so A's dep set is cleared.
        // But since we rolled back B->A before returning the cycle error,
        // only A->B exists. After break_cycle removes B, A is unblocked.
        assert!(
            !graph.is_waiting(&a) || graph.deps_of(&a).is_none_or(|d| d.is_empty()),
            "A must not be blocked after cycle break",
        );
    }

    // -----------------------------------------------------------------------
    // Test 5: dep_wait_timeout
    // -----------------------------------------------------------------------

    #[test]
    fn dep_wait_timeout() {
        // Use a very short timeout to test timeout behavior.
        let mut graph = DepWaitGraph::with_timeout(Duration::from_millis(1));

        let a = txn(100);
        let b = txn(200);

        graph.register_wait(a, b).expect("no cycle");

        // Wait for the timeout to elapse.
        std::thread::sleep(Duration::from_millis(5));

        // Check timeouts.
        let timed_out = graph.check_timeouts();
        assert!(
            timed_out.contains(&a),
            "A must be in the timed-out set; got {:?}",
            timed_out,
        );

        // Abort the timed-out transaction.
        let err = graph.abort_timeout(a);
        match err {
            DepWaitError::Timeout { txn_id, waited } => {
                assert_eq!(txn_id, a, "timed out txn must be A");
                assert!(
                    waited >= Duration::from_millis(1),
                    "waited duration must be >= 1ms, got {:?}",
                    waited,
                );
            }
            other => panic!("expected Timeout, got {:?}", other),
        }

        assert!(graph.is_aborted(&a), "A must be marked as aborted");
        assert!(
            !graph.is_waiting(&a),
            "A must not be waiting after timeout abort"
        );
    }

    // -----------------------------------------------------------------------
    // Test 6: dep_wait_already_applied
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Test: applied/aborted set size accessors
    // -----------------------------------------------------------------------

    #[test]
    fn applied_count_tracks_mark_applied() {
        let mut graph = DepWaitGraph::new();
        assert_eq!(graph.applied_count(), 0);
        graph.mark_applied(txn(1));
        graph.mark_applied(txn(2));
        assert_eq!(graph.applied_count(), 2);
    }

    #[test]
    fn aborted_count_tracks_break_cycle() {
        let mut graph = DepWaitGraph::new();
        assert_eq!(graph.aborted_count(), 0);

        let a = txn(100);
        let b = txn(200);
        graph.register_wait(a, b).unwrap();
        let result = graph.register_wait(b, a);
        let cycle = match result.unwrap_err() {
            DepWaitError::CycleDetected { cycle } => cycle,
            other => panic!("expected CycleDetected, got {:?}", other),
        };
        graph.break_cycle(&cycle).unwrap();
        assert_eq!(graph.aborted_count(), 1);
    }

    // -----------------------------------------------------------------------
    // Test: prune evicts stale applied entries
    // -----------------------------------------------------------------------

    #[test]
    fn prune_removes_old_applied_entries() {
        let mut graph = DepWaitGraph::new();
        graph.mark_applied(txn(1));
        graph.mark_applied(txn(2));
        assert_eq!(graph.applied_count(), 2);

        // Zero duration: every entry is "older than max_age", so all are pruned.
        let pruned = graph.prune(Duration::ZERO);
        assert_eq!(pruned, 2);
        assert_eq!(graph.applied_count(), 0);
        assert!(!graph.is_applied(&txn(1)));
        assert!(!graph.is_applied(&txn(2)));
    }

    #[test]
    fn prune_keeps_recent_applied_entries() {
        let mut graph = DepWaitGraph::new();
        graph.mark_applied(txn(1));
        graph.mark_applied(txn(2));

        // Very long max_age: nothing is old enough to prune.
        let pruned = graph.prune(Duration::from_secs(3600));
        assert_eq!(pruned, 0);
        assert_eq!(graph.applied_count(), 2);
        assert!(graph.is_applied(&txn(1)));
        assert!(graph.is_applied(&txn(2)));
    }

    #[test]
    fn prune_removes_old_aborted_entries() {
        let mut graph = DepWaitGraph::new();

        let a = txn(100);
        let b = txn(200);
        graph.register_wait(a, b).unwrap();
        let result = graph.register_wait(b, a);
        let cycle = match result.unwrap_err() {
            DepWaitError::CycleDetected { cycle } => cycle,
            other => panic!("expected cycle, got {:?}", other),
        };
        graph.break_cycle(&cycle).unwrap();
        assert_eq!(graph.aborted_count(), 1);

        let pruned = graph.prune(Duration::ZERO);
        assert!(pruned >= 1, "at least one aborted entry must be pruned");
        assert_eq!(graph.aborted_count(), 0);
    }

    #[test]
    fn applied_set_bounded_by_pruning() {
        let mut graph = DepWaitGraph::new();

        for i in 0..1000u64 {
            graph.mark_applied(txn(i));
        }
        assert_eq!(graph.applied_count(), 1000);

        let pruned = graph.prune(Duration::ZERO);
        assert_eq!(pruned, 1000);
        assert_eq!(graph.applied_count(), 0);
    }

    /// `forget` drops the record of EXACTLY the named ids — the state machine's
    /// applied-txn prune tells it which — and leaves every other transaction's
    /// `applied` record intact so a waiter can still see it.
    #[test]
    fn forget_drops_only_the_named_ids_and_leaves_the_rest_applied() {
        let mut graph = DepWaitGraph::new();
        graph.mark_applied(txn(1));
        graph.mark_applied(txn(2));
        graph.mark_applied(txn(3));
        assert_eq!(graph.applied_count(), 3);

        let forgotten = graph.forget(&[txn(1), txn(3)]);
        assert_eq!(forgotten, 2, "both named ids were applied here");
        assert!(!graph.is_applied(&txn(1)));
        assert!(!graph.is_applied(&txn(3)));
        assert!(
            graph.is_applied(&txn(2)),
            "a still-live transaction's record is untouched — the waiter still resolves"
        );

        // Forgetting an id that was never applied is a no-op, not a panic.
        assert_eq!(graph.forget(&[txn(99)]), 0);
        assert_eq!(graph.applied_count(), 1);
    }

    #[test]
    fn dep_wait_already_applied() {
        // Wait on an already-applied txn returns immediately.
        let mut graph = DepWaitGraph::new();

        let a = txn(100);
        let b = txn(200);

        // B is already applied.
        graph.mark_applied(b);
        assert!(graph.is_applied(&b));

        // A tries to wait on B -> returns Ok immediately, no edge added.
        graph.register_wait(a, b).expect("must not error");

        // A must NOT be in the waiting set (no edge was added).
        assert!(
            !graph.is_waiting(&a),
            "A must not be waiting on an already-applied dep",
        );

        assert_eq!(graph.waiting_count(), 0, "graph must have no waiters",);
    }

    // -----------------------------------------------------------------------
    // Test 7: dep_wait_concurrent_wakeup
    // -----------------------------------------------------------------------

    #[test]
    fn dep_wait_concurrent_wakeup() {
        // Multiple waiters (A, B, C) all wait on D. D completes -> all wake.
        let mut graph = DepWaitGraph::new();

        let a = txn(100);
        let b = txn(200);
        let c = txn(300);
        let d = txn(400);

        graph.register_wait(a, d).expect("no cycle");
        graph.register_wait(b, d).expect("no cycle");
        graph.register_wait(c, d).expect("no cycle");

        assert_eq!(
            graph.waiting_count(),
            3,
            "three transactions must be waiting"
        );

        // D completes -> all three wake.
        let mut woken = graph.mark_applied(d);
        woken.sort(); // Sort for deterministic comparison.

        let mut expected = vec![a, b, c];
        expected.sort();

        assert_eq!(woken, expected, "all three waiters must be woken",);

        assert_eq!(
            graph.waiting_count(),
            0,
            "no transactions should be waiting after D is applied",
        );
    }

    #[test]
    fn waiving_the_last_wait_unblocks_the_waiter_without_applying_the_dependency() {
        let mut graph = DepWaitGraph::new();
        let (waiter, dep) = (txn(1), txn(2));
        graph.register_wait(waiter, dep).expect("no cycle");

        assert!(graph.waive(waiter, dep), "the last wait was waived");

        assert!(!graph.is_waiting(&waiter));
        assert!(graph.waiters_of(&dep).is_empty());
        assert!(
            !graph.is_applied(&dep),
            "a waived dependency has not applied; later waiters must still wait for it"
        );
    }

    #[test]
    fn waiving_one_of_several_waits_leaves_the_waiter_blocked() {
        let mut graph = DepWaitGraph::new();
        let (waiter, waived, kept) = (txn(1), txn(2), txn(3));
        graph.register_wait(waiter, waived).expect("no cycle");
        graph.register_wait(waiter, kept).expect("no cycle");

        assert!(!graph.waive(waiter, waived), "another wait remains");
        assert!(!graph.waive(waiter, waived), "waiving twice is a no-op");
        assert!(!graph.waive(txn(9), kept), "not that transaction's wait");

        assert_eq!(graph.waiters_of(&kept), vec![waiter]);
        assert_eq!(graph.mark_applied(kept), vec![waiter]);
    }

    #[test]
    fn clearing_waits_drops_only_the_forward_edges() {
        let mut graph = DepWaitGraph::new();
        let (waiter, dep, dependent) = (txn(1), txn(2), txn(3));
        graph.register_wait(waiter, dep).expect("no cycle");
        graph.register_wait(dependent, waiter).expect("no cycle");

        graph.clear_waits(waiter);

        assert!(!graph.is_waiting(&waiter));
        assert!(graph.waiters_of(&dep).is_empty());
        assert_eq!(
            graph.waiters_of(&waiter),
            vec![dependent],
            "transactions waiting on the cleared one keep waiting"
        );
    }

    // -----------------------------------------------------------------------
    // t_41fc23b5: the single bidirectional search against a naive reference
    // -----------------------------------------------------------------------

    /// The reference the search replaced, kept as an oracle: after adding the
    /// edges, does ANY cycle exist in the whole graph (plain recursive DFS over
    /// every node)? Exponential care is not needed: proptest graphs are tiny.
    fn naive_has_cycle(edges: &HashMap<u64, HashSet<u64>>) -> bool {
        fn visit(
            n: u64,
            edges: &HashMap<u64, HashSet<u64>>,
            on_path: &mut HashSet<u64>,
            done: &mut HashSet<u64>,
        ) -> bool {
            if on_path.contains(&n) {
                return true;
            }
            if !done.insert(n) {
                return false;
            }
            on_path.insert(n);
            let found = edges
                .get(&n)
                .into_iter()
                .flatten()
                .any(|m| visit(*m, edges, on_path, done));
            on_path.remove(&n);
            found
        }
        let mut done = HashSet::new();
        edges
            .keys()
            .any(|n| visit(*n, edges, &mut HashSet::new(), &mut done))
    }

    proptest::proptest! {
        /// For any sequence of multi-dependency registrations over a small node
        /// set: the graph refuses exactly when the naive full-graph DFS finds a
        /// cycle after adding the edges, a refusal leaves the edge set exactly as
        /// before, an admission adds exactly the new edges, and a reported cycle
        /// is a real closed walk through the waiter.
        #[test]
        fn register_waits_refuses_exactly_what_a_naive_full_dfs_refuses(
            steps in proptest::collection::vec(
                (0u64..12, proptest::collection::vec(0u64..12, 1..5)),
                1..60,
            )
        ) {
            let mut graph = DepWaitGraph::new();
            let mut model: HashMap<u64, HashSet<u64>> = HashMap::new();
            for (waiter, deps) in steps {
                let mut candidate = model.clone();
                candidate.entry(waiter).or_default().extend(deps.iter().copied());
                let expect_cycle = naive_has_cycle(&candidate);
                let ids: Vec<TxnId> = deps.iter().map(|d| txn(*d)).collect();
                match graph.register_waits(txn(waiter), &DepSet::from(ids.clone())) {
                    Ok(registration) => {
                        proptest::prop_assert!(!expect_cycle, "admitted a cycle: {waiter} -> {deps:?}");
                        proptest::prop_assert!(registration.waiting);
                        model = candidate;
                    }
                    Err(DepWaitError::CycleDetected { cycle }) => {
                        proptest::prop_assert!(expect_cycle, "refused an acyclic registration");
                        proptest::prop_assert_eq!(cycle[0], txn(waiter));
                        // A closed walk: each node waits on the next, last on the first.
                        for (i, from) in cycle.iter().enumerate() {
                            let to = cycle[(i + 1) % cycle.len()];
                            let waits = if *from == txn(waiter) {
                                ids.contains(&to)
                                    || graph.deps_of(from).is_some_and(|d| d.contains(&to))
                            } else {
                                graph.deps_of(from).is_some_and(|d| d.contains(&to))
                            };
                            proptest::prop_assert!(waits, "{from:?} does not wait on {to:?} in {cycle:?}");
                        }
                    }
                    Err(other) => proptest::prop_assert!(false, "unexpected {other:?}"),
                }
                // The graph's edges equal the model's, after every step.
                for n in 0u64..12 {
                    let got: HashSet<TxnId> = graph
                        .deps_of(&txn(n))
                        .into_iter()
                        .flatten()
                        .collect();
                    let want: HashSet<TxnId> =
                        model.get(&n).into_iter().flatten().map(|d| txn(*d)).collect();
                    proptest::prop_assert_eq!(got, want, "edges of {}", n);
                    let mut back: Vec<TxnId> = graph.waiters_of(&txn(n));
                    back.sort();
                    let mut want_back: Vec<TxnId> = model
                        .iter()
                        .filter(|(_, ds)| ds.contains(&n))
                        .map(|(w, _)| txn(*w))
                        .collect();
                    want_back.sort();
                    proptest::prop_assert_eq!(back, want_back, "waiters of {}", n);
                }
            }
        }
    }

    /// The search visits nothing beyond what it must: with nothing waiting on
    /// the waiter, the reverse side is empty and the cost is one unit per seed,
    /// however large the parked graph behind the dependencies is.
    #[test]
    fn a_waiter_nobody_waits_on_costs_one_unit_per_new_dependency() {
        let mut graph = DepWaitGraph::new();
        for i in 1..2_000u64 {
            graph
                .register_waits(txn(i), &vec![txn(i - 1)].into())
                .unwrap();
        }
        let registration = graph
            .register_waits(txn(5_000), &vec![txn(1_999), txn(1_000), txn(7)].into())
            .unwrap();
        assert_eq!(registration.work, 3, "three seeds, an empty reverse side");
        assert_eq!(registration.added.len(), 3);
    }

    /// Re-registering edges a waiter already holds adds nothing and searches
    /// nothing (it was admitted before), but still reports it must wait.
    #[test]
    fn re_registering_held_edges_is_free_and_still_waiting() {
        let mut graph = DepWaitGraph::new();
        let deps = DepSet::from(vec![txn(1)]);
        graph.register_waits(txn(2), &deps).unwrap();
        let again = graph.register_waits(txn(2), &deps).unwrap();
        assert!(again.waiting);
        assert!(again.added.is_empty());
        assert_eq!(again.work, 0);
    }

    #[test]
    fn the_slow_search_reporter_reports_episode_edges_not_events() {
        let mut reporter = SlowSearchReporter::new(10);
        assert_eq!(reporter.observe(5), None, "healthy");
        assert_eq!(
            reporter.observe(11),
            Some(SlowSearchEdge::Started { work: 11 })
        );
        assert_eq!(reporter.observe(50), None, "still slow: no second line");
        assert_eq!(reporter.observe(20), None);
        assert_eq!(
            reporter.observe(3),
            Some(SlowSearchEdge::Recovered {
                slow_registrations: 3,
                worst_work: 50
            })
        );
        assert_eq!(reporter.observe(3), None, "recovered once");
        assert_eq!(reporter.observe(10), None, "the bound itself is not slow");
    }

    #[test]
    fn the_slow_search_bound_parses_or_fails_loud() {
        assert_eq!(
            parse_wait_search_warn_edges(None),
            Ok(DEFAULT_WAIT_SEARCH_WARN_EDGES)
        );
        assert_eq!(parse_wait_search_warn_edges(Some(" 250 ")), Ok(250));
        for bad in ["0", "", "-1", "lots", "1.5"] {
            let err = parse_wait_search_warn_edges(Some(bad)).unwrap_err();
            assert!(err.contains(WAIT_SEARCH_WARN_EDGES_ENV), "{bad:?}: {err}");
        }
    }
}

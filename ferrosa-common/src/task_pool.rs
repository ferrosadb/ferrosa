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

//! Last revised: 2026-12-03
//! Last changed: Publish immutable admission snapshots for lock-free registered-name lookup.
//! Correctness: One semaphore per name; bounded jobs retain permits through completion.
//!
//! Explicit spawn targets for subsystem-owned work, with bounded admission
//! for blocking jobs.
//!
//! # Why blocking work is admitted against a capacity
//!
//! tokio's blocking pool has a thread ceiling but its *queue* has no capacity:
//! once every blocking thread is busy, `spawn_blocking` keeps accepting
//! closures and parks them in an unbounded queue. Each queued closure owns its
//! payload (a Raft snapshot's bytes, a write batch, a partition list), so under
//! sustained load that queue is a memory leak with a queue in front of it.
//!
//! [`TaskPool::spawn_blocking`] therefore awaits an owned permit from the
//! pool's [`Semaphore`] *before* handing the closure to tokio. The permit is
//! moved into the closure and dropped when the closure returns or unwinds, so a
//! panicking job releases its slot too. A caller that finds the pool full waits
//! (backpressure travels to the async caller) instead of enqueueing.
//!
//! # Why the bound lives in a process-wide registry keyed by pool name
//!
//! `TaskPool::current("name")` is constructed ad hoc at call sites — often a
//! fresh value per call (`coordinator/write.rs`, `raft/state_machine.rs`). A
//! semaphore owned by each `TaskPool` value would therefore bound nothing. The
//! semaphore is instead looked up by name in a process-wide registry, so every
//! `TaskPool` that names the same pool shares one bound, whatever runtime it
//! targets. A single shared default bound was rejected: it would let one busy
//! subsystem (repair merkle builds, say) starve an unrelated latency-critical
//! one (the Raft log store) of admission.
//!
//! # Capacity
//!
//! The default is `4 × available_parallelism`, clamped to `[8, 128]`
//! ([`default_blocking_capacity`]). Blocking work here is mostly disk and
//! object-store I/O (sled flushes, fsyncs, SSTable reads), where running a few
//! jobs per core keeps the device queue full; the clamp keeps a 1-core
//! container usable and keeps the sum across the ~15 named pools in the same
//! range as tokio's default 512 blocking threads.
//!
//! Overrides, read once when a pool is first used:
//! - `FERROSA_BLOCKING_POOL_CAPACITY_<NAME>` — one pool; `<NAME>` is the pool
//!   name upper-cased with `-` replaced by `_` (`raft-log-store` →
//!   `FERROSA_BLOCKING_POOL_CAPACITY_RAFT_LOG_STORE`).
//! - `FERROSA_BLOCKING_POOL_CAPACITY` — every pool without its own override.
//!
//! A value that is not a positive integer is rejected with an `error!` line
//! naming the variable and the value, and resolution falls through to the next
//! source (global override, then the default). It never silently defaults.
//!
//! # Observability
//!
//! Each pool counts the callers that had to wait (`waits_total`), the time
//! they waited (`wait_nanos_total`, and the worst single wait
//! `wait_nanos_max`), the callers waiting now (`waiting`) and the jobs holding
//! a permit (`in_flight`); see
//! [`TaskPool::blocking_stats`] and [`blocking_pool_stats`]. Saturation is
//! logged on its EDGES: one `warn!` when a caller first has to wait, one
//! `info!` when the last waiter is admitted — not a line per wait.
//!
//! # One level per pool
//!
//! A job must not submit more work to its OWN pool and wait for it (via
//! `Handle::block_on`): it would wait for a permit while holding one, and at
//! capacity every job does that and nothing finishes. `spawn_blocking` panics,
//! naming the pool, when called from a job of the same pool — always, not only
//! at capacity, so the mistake fails in tests. Calling a different pool is
//! allowed.
//!
//! # Closed semaphore
//!
//! The semaphores are private to this module and never closed. A closed one is
//! a programming error, so `spawn_blocking` panics with the pool name rather
//! than falling back to unbounded submission.

use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// Global capacity override for every blocking pool without its own override.
pub const BLOCKING_POOL_CAPACITY_ENV: &str = "FERROSA_BLOCKING_POOL_CAPACITY";

const DEFAULT_JOBS_PER_CORE: usize = 4;
const DEFAULT_MIN_CAPACITY: usize = 8;
const DEFAULT_MAX_CAPACITY: usize = 128;

/// Explicit spawn target for subsystem-owned async work.
///
/// `TaskPool::current` is a named fallback for code paths that do not yet
/// receive a dedicated runtime. Production hot paths should prefer
/// `TaskPool::runtime` so work lands on a tunable subsystem runtime.
///
/// Blocking work submitted through [`TaskPool::spawn_blocking`] is admitted
/// against the named pool's capacity; see the module docs.
#[derive(Clone)]
pub struct TaskPool {
    name: &'static str,
    runtime: Option<Arc<tokio::runtime::Runtime>>,
}

impl TaskPool {
    pub fn current(name: &'static str) -> Self {
        Self {
            name,
            runtime: None,
        }
    }

    pub fn runtime(name: &'static str, runtime: Arc<tokio::runtime::Runtime>) -> Self {
        Self {
            name,
            runtime: Some(runtime),
        }
    }

    pub fn from_optional_runtime(
        name: &'static str,
        runtime: Option<Arc<tokio::runtime::Runtime>>,
    ) -> Self {
        match runtime {
            Some(runtime) => Self::runtime(name, runtime),
            None => Self::current(name),
        }
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn runtime_ref(&self) -> Option<&tokio::runtime::Runtime> {
        self.runtime.as_deref()
    }

    pub fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if let Some(runtime) = &self.runtime {
            runtime.spawn(future)
        } else {
            tokio::spawn(future)
        }
    }

    /// Run `f` on a blocking thread once this pool has capacity for it.
    ///
    /// Waits for a permit from the pool's process-wide semaphore BEFORE the
    /// closure reaches tokio, so at most `capacity` closures of this pool are
    /// running or queued in tokio at once. The permit is released when `f`
    /// returns or panics. Dropping the returned handle detaches the job; it
    /// keeps its permit until it finishes.
    ///
    /// # Panics
    ///
    /// If the pool's semaphore has been closed. It never is: that would be a
    /// programming error in this module, and running unbounded instead would
    /// hide it.
    pub async fn spawn_blocking<F, R>(&self, f: F) -> tokio::task::JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        refuse_reentry(self.name);
        let permit = admission_for(self.name).acquire().await;
        let name = self.name;
        let job = move || {
            let _permit = permit;
            let _held = HeldPermit::enter(name);
            f()
        };
        if let Some(runtime) = &self.runtime {
            runtime.spawn_blocking(job)
        } else {
            tokio::task::spawn_blocking(job)
        }
    }

    /// Admission counters for this pool (shared with every `TaskPool` of the
    /// same name). Registers the pool if it has not been used yet.
    pub fn blocking_stats(&self) -> BlockingPoolStats {
        admission_for(self.name).stats()
    }
}

thread_local! {
    /// The blocking pool whose permit the job on this thread holds, if any.
    static HELD_POOL: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

/// Marks this thread as running a job of `name` for the job's lifetime, and
/// restores the previous mark on drop (also when the job panics).
struct HeldPermit {
    previous: Option<&'static str>,
}

impl HeldPermit {
    fn enter(name: &'static str) -> Self {
        Self {
            previous: HELD_POOL.with(|held| held.replace(Some(name))),
        }
    }
}

impl Drop for HeldPermit {
    fn drop(&mut self) {
        HELD_POOL.with(|held| held.set(self.previous));
    }
}

/// Panic if this thread is already running a job of pool `name`.
///
/// A blocking job cannot `.await`, so a job that needs more work from its own
/// pool reaches for `Handle::block_on(pool.spawn_blocking(..))` — and then
/// waits for a permit while holding one. At capacity every job does that and
/// nothing finishes, with no error anywhere. The rule is one level per pool;
/// refusing at once, even while a permit is free, makes a violation fail in
/// any test that exercises it instead of only under production load. Calling
/// a DIFFERENT pool from a job is allowed.
fn refuse_reentry(name: &'static str) {
    if HELD_POOL.with(std::cell::Cell::get) == Some(name) {
        panic!(
            "a job re-entered blocking pool {name:?}: it would wait for a permit while \
             holding one, which deadlocks once the pool is at capacity. Do the inner work \
             in the same job, or submit it from async code"
        );
    }
}

/// A snapshot of one blocking pool's admission state, for export as metrics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockingPoolStats {
    pub name: &'static str,
    /// The most jobs that may hold a permit at once.
    pub capacity: usize,
    /// Jobs holding a permit: running, or queued inside tokio.
    pub in_flight: usize,
    /// Callers waiting for a permit right now.
    pub waiting: usize,
    /// Callers that ever had to wait for a permit.
    pub waits_total: u64,
    /// Nanoseconds callers spent waiting for a permit, summed. With
    /// `waits_total` this attributes latency to admission (t_2aa63e9e).
    pub wait_nanos_total: u64,
    /// The longest single wait for a permit since start, in nanoseconds.
    pub wait_nanos_max: u64,
    /// True between a saturation edge and the matching recovery edge.
    pub saturated: bool,
}

/// Admission counters for every blocking pool used so far, sorted by name.
pub fn blocking_pool_stats() -> Vec<BlockingPoolStats> {
    let mut stats: Vec<BlockingPoolStats> = admission_snapshot()
        .load()
        .values()
        .map(|admission| admission.stats())
        .collect();
    stats.sort_by_key(|s| s.name);
    stats
}

/// Fix a pool's capacity before its first use.
///
/// Fails if the pool is already registered with a different capacity: its
/// semaphore exists and callers may hold permits from it, so it cannot be
/// resized safely. Re-configuring with the same capacity is a no-op.
// pool registration at startup.
#[allow(clippy::result_large_err)]
pub fn configure_blocking_capacity(
    name: &'static str,
    capacity: NonZeroUsize,
) -> Result<(), BlockingPoolAlreadyRegistered> {
    let mut registry = lock_registry();
    if let Some(existing) = registry.get(name) {
        if existing.capacity == capacity.get() {
            return Ok(());
        }
        return Err(BlockingPoolAlreadyRegistered {
            name,
            existing: existing.capacity,
            requested: capacity.get(),
        });
    }
    registry.insert(name, Box::leak(Box::new(Admission::new(name, capacity))));
    admission_snapshot().store(Arc::new(registry.clone()));
    Ok(())
}

/// [`configure_blocking_capacity`] was called for a pool already in use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockingPoolAlreadyRegistered {
    pub name: &'static str,
    pub existing: usize,
    pub requested: usize,
}

impl std::fmt::Display for BlockingPoolAlreadyRegistered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "blocking pool {:?} is already registered with capacity {}; cannot set {}",
            self.name, self.existing, self.requested
        )
    }
}

impl std::error::Error for BlockingPoolAlreadyRegistered {}

/// A capacity override that is not a positive integer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CapacityParseError {
    Empty,
    Zero,
    NotANumber(String),
}

impl std::fmt::Display for CapacityParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "empty value; expected a positive integer"),
            Self::Zero => write!(f, "0 would admit no blocking work; expected >= 1"),
            Self::NotANumber(raw) => write!(f, "{raw:?} is not a positive integer"),
        }
    }
}

impl std::error::Error for CapacityParseError {}

/// Parse a capacity override. Surrounding whitespace is ignored.
pub fn parse_blocking_capacity(raw: &str) -> Result<NonZeroUsize, CapacityParseError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CapacityParseError::Empty);
    }
    let value: usize = trimmed
        .parse()
        .map_err(|_| CapacityParseError::NotANumber(trimmed.to_string()))?;
    NonZeroUsize::new(value).ok_or(CapacityParseError::Zero)
}

/// The per-pool override variable for `name`.
pub fn per_pool_capacity_env(name: &str) -> String {
    let suffix: String = name
        .chars()
        .map(|c| match c {
            '-' | '.' | ' ' => '_',
            c => c.to_ascii_uppercase(),
        })
        .collect();
    format!("{BLOCKING_POOL_CAPACITY_ENV}_{suffix}")
}

/// `4 × available_parallelism`, clamped to `[8, 128]`; see the module docs.
pub fn default_blocking_capacity() -> NonZeroUsize {
    let cores = match std::thread::available_parallelism() {
        Ok(n) => n.get(),
        Err(error) => {
            tracing::warn!(
                %error,
                "available_parallelism unknown; sizing blocking pools for 1 core"
            );
            1
        }
    };
    let capacity = cores
        .saturating_mul(DEFAULT_JOBS_PER_CORE)
        .clamp(DEFAULT_MIN_CAPACITY, DEFAULT_MAX_CAPACITY);
    NonZeroUsize::new(capacity).expect("clamped to a positive minimum")
}

/// Resolve a pool's capacity: per-pool override, then global, then default.
/// Every rejected override is logged; see the module docs.
fn resolve_capacity(name: &str, lookup: impl Fn(&str) -> Option<String>) -> NonZeroUsize {
    for var in [
        per_pool_capacity_env(name),
        BLOCKING_POOL_CAPACITY_ENV.to_string(),
    ] {
        let Some(raw) = lookup(&var) else {
            continue;
        };
        match parse_blocking_capacity(&raw) {
            Ok(capacity) => return capacity,
            Err(error) => tracing::error!(
                pool = name,
                variable = %var,
                value = %raw,
                %error,
                "rejected blocking-pool capacity override; falling through to the next source"
            ),
        }
    }
    default_blocking_capacity()
}

fn env_lookup(var: &str) -> Option<String> {
    match std::env::var(var) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(raw)) => Some(raw.to_string_lossy().into_owned()),
    }
}

#[cfg(feature = "sync-probe")]
static REGISTRY_ACQUIRED: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "sync-probe")]
static REGISTRY_CONTENDED: AtomicU64 = AtomicU64::new(0);
#[cfg(feature = "sync-probe")]
static REGISTRY_WAIT_NS: AtomicU64 = AtomicU64::new(0);

/// Admission-registry lock observations for an explicitly instrumented build.
/// Does not count semaphore, runtime, cache or storage synchronization.
#[cfg(feature = "sync-probe")]
#[derive(Debug, Clone, Copy)]
pub struct RegistryLockStats {
    /// Successful cold-registry mutex acquisitions.
    pub acquisitions: u64,
    /// Acquisitions whose initial try_lock found another holder.
    pub contended: u64,
    /// Total time to acquire, including measurement and uncontended overhead.
    pub acquire_ns: u64,
}

/// Read counters without acquiring the registry writer mutex.
#[cfg(feature = "sync-probe")]
pub fn registry_lock_stats() -> RegistryLockStats {
    RegistryLockStats {
        acquisitions: REGISTRY_ACQUIRED.load(Ordering::Relaxed),
        contended: REGISTRY_CONTENDED.load(Ordering::Relaxed),
        acquire_ns: REGISTRY_WAIT_NS.load(Ordering::Relaxed),
    }
}

type Admissions = HashMap<&'static str, &'static Admission>;
type Registry = Mutex<Admissions>;

fn lock_registry() -> std::sync::MutexGuard<'static, Admissions> {
    static REGISTRY: OnceLock<Registry> = OnceLock::new();
    // Nothing panics while the lock is held (get/insert only; capacity is
    // resolved outside it), so poisoning is a bug worth crashing on.
    let mutex = REGISTRY.get_or_init(|| Mutex::new(HashMap::new()));
    #[cfg(not(feature = "sync-probe"))]
    {
        mutex.lock().expect("blocking-pool registry mutex poisoned")
    }
    #[cfg(feature = "sync-probe")]
    {
        let started = std::time::Instant::now();
        let guard = match mutex.try_lock() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => {
                REGISTRY_CONTENDED.fetch_add(1, Ordering::Relaxed);
                mutex.lock().expect("blocking-pool registry mutex poisoned")
            }
            Err(std::sync::TryLockError::Poisoned(_)) => {
                panic!("blocking-pool registry mutex poisoned")
            }
        };
        REGISTRY_ACQUIRED.fetch_add(1, Ordering::Relaxed);
        REGISTRY_WAIT_NS.fetch_add(
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        guard
    }
}

#[cfg(test)]
thread_local! {
    static SNAPSHOT_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Immutable map publication: registered-name reads never acquire the cold
/// registration mutex. Only first registration/configuration clones the map;
/// every value names the same process-lifetime Admission, so publication cannot split a budget.
fn admission_snapshot() -> &'static arc_swap::ArcSwap<Admissions> {
    #[cfg(test)]
    SNAPSHOT_VISITS.with(|count| count.set(count.get() + 1));
    static SNAPSHOT: OnceLock<arc_swap::ArcSwap<Admissions>> = OnceLock::new();
    SNAPSHOT.get_or_init(|| arc_swap::ArcSwap::from_pointee(HashMap::new()))
}

thread_local! {
    // Registrations are permanent and cannot be resized or replaced. Borrow
    // the last one on this worker, including its live counters and semaphore.
    static LAST_ADMISSION: std::cell::Cell<Option<&'static Admission>> =
        const { std::cell::Cell::new(None) };
}

fn admission_for(name: &'static str) -> &'static Admission {
    if let Some(previous) = LAST_ADMISSION.get() {
        if previous.name == name {
            return previous;
        }
    }
    let admission = lookup_admission(name);
    LAST_ADMISSION.set(Some(admission));
    admission
}

fn lookup_admission(name: &'static str) -> &'static Admission {
    if let Some(existing) = admission_snapshot().load().get(name) {
        return existing;
    }
    let capacity = resolve_capacity(name, env_lookup);
    let mut registry = lock_registry();
    // A concurrent registration may have won before we acquired the writer.
    if let Some(existing) = registry.get(name) {
        return existing;
    }
    tracing::debug!(pool = name, capacity, "registered blocking pool");
    // Pool names and their budgets are process-lifetime registrations: neither
    // removal nor resizing exists. Give the admission that same lifetime so
    // lookups borrow it without bouncing a shared Arc refcount between CPUs.
    // Exactly one allocation is retained per registered name, as in the static
    // registry before this change; no per-request allocation or retained entry.
    let admission: &'static Admission = Box::leak(Box::new(Admission::new(name, capacity)));
    registry.insert(name, admission);
    admission_snapshot().store(Arc::new(registry.clone()));
    admission
}

/// One named pool's bound and counters.
struct Admission {
    name: &'static str,
    capacity: usize,
    semaphore: Arc<Semaphore>,
    waits_total: AtomicU64,
    wait_nanos_total: AtomicU64,
    wait_nanos_max: AtomicU64,
    waiting: AtomicUsize,
    saturated: AtomicBool,
}

impl Admission {
    fn new(name: &'static str, capacity: NonZeroUsize) -> Self {
        Self {
            name,
            capacity: capacity.get(),
            semaphore: Arc::new(Semaphore::new(capacity.get())),
            waits_total: AtomicU64::new(0),
            wait_nanos_total: AtomicU64::new(0),
            wait_nanos_max: AtomicU64::new(0),
            waiting: AtomicUsize::new(0),
            saturated: AtomicBool::new(false),
        }
    }

    async fn acquire(&self) -> OwnedSemaphorePermit {
        match Arc::clone(&self.semaphore).try_acquire_owned() {
            Ok(permit) => return permit,
            Err(TryAcquireError::NoPermits) => {}
            Err(TryAcquireError::Closed) => self.closed(),
        }
        // Counted for the life of the wait, including a caller cancelled
        // mid-wait: the guard's drop records the exit either way.
        let _waiter = Waiter::enter(self);
        match Arc::clone(&self.semaphore).acquire_owned().await {
            Ok(permit) => permit,
            Err(_closed) => self.closed(),
        }
    }

    fn closed(&self) -> ! {
        panic!(
            "blocking pool {:?}: admission semaphore closed; refusing to run blocking work unbounded",
            self.name
        )
    }

    fn stats(&self) -> BlockingPoolStats {
        BlockingPoolStats {
            name: self.name,
            capacity: self.capacity,
            in_flight: self
                .capacity
                .saturating_sub(self.semaphore.available_permits()),
            waiting: self.waiting.load(Ordering::Acquire),
            waits_total: self.waits_total.load(Ordering::Relaxed),
            wait_nanos_total: self.wait_nanos_total.load(Ordering::Relaxed),
            wait_nanos_max: self.wait_nanos_max.load(Ordering::Relaxed),
            saturated: self.saturated.load(Ordering::Acquire),
        }
    }
}

/// A caller waiting for a permit. Records the saturation and recovery edges.
struct Waiter<'a> {
    admission: &'a Admission,
    started: std::time::Instant,
}

impl<'a> Waiter<'a> {
    fn enter(admission: &'a Admission) -> Self {
        admission.waits_total.fetch_add(1, Ordering::Relaxed);
        admission.waiting.fetch_add(1, Ordering::AcqRel);
        if !admission.saturated.swap(true, Ordering::AcqRel) {
            tracing::warn!(
                pool = admission.name,
                capacity = admission.capacity,
                "blocking pool saturated; callers now wait for admission"
            );
        }
        Self {
            admission,
            started: std::time::Instant::now(),
        }
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        let admission = self.admission;
        // A cancelled wait is counted too: it was time the caller spent here.
        let waited = u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        admission
            .wait_nanos_total
            .fetch_add(waited, Ordering::Relaxed);
        admission
            .wait_nanos_max
            .fetch_max(waited, Ordering::Relaxed);
        let was = admission.waiting.fetch_sub(1, Ordering::AcqRel);
        if was == 1 && admission.saturated.swap(false, Ordering::AcqRel) {
            tracing::info!(
                pool = admission.name,
                capacity = admission.capacity,
                waits_total = admission.waits_total.load(Ordering::Relaxed),
                "blocking pool recovered; no caller is waiting for admission"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("test capacity must be non-zero")
    }

    /// Poll `cond` until it holds, panicking with `what` after 5 s.
    async fn wait_for(what: &str, cond: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !cond() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn at_most_capacity_blocking_jobs_are_admitted() {
        const POOL: &str = "test-bound-two-of-five";
        configure_blocking_capacity(POOL, nz(2)).expect("fresh pool");
        let pool = TaskPool::current(POOL);
        let entered = Arc::new(AtomicUsize::new(0));
        let (release_tx, release_rx) = crossbeam_channel::unbounded::<()>();

        let callers: Vec<_> = (0..5)
            .map(|_| {
                let pool = pool.clone();
                let entered = Arc::clone(&entered);
                let release_rx = release_rx.clone();
                tokio::spawn(async move {
                    let handle = pool
                        .spawn_blocking(move || {
                            entered.fetch_add(1, Ordering::AcqRel);
                            release_rx.recv().expect("release sender alive");
                        })
                        .await;
                    handle.await.expect("blocking job must not panic");
                })
            })
            .collect();

        wait_for("two jobs to start", || entered.load(Ordering::Acquire) >= 2).await;
        wait_for("three callers to wait", || {
            pool.blocking_stats().waiting == 3
        })
        .await;
        // Give an unbounded pool every chance to start the other three.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            entered.load(Ordering::Acquire),
            2,
            "more blocking closures started than the pool's capacity"
        );
        let stats = pool.blocking_stats();
        assert_eq!(stats.in_flight, 2, "{stats:?}");
        assert_eq!(stats.waiting, 3, "{stats:?}");
        assert!(stats.waits_total >= 3, "{stats:?}");
        assert!(stats.saturated, "saturation edge not recorded: {stats:?}");

        for _ in 0..5 {
            release_tx.send(()).expect("jobs alive");
        }
        for caller in callers {
            caller.await.expect("caller task");
        }
        assert_eq!(entered.load(Ordering::Acquire), 5);
        let stats = pool.blocking_stats();
        assert_eq!((stats.in_flight, stats.waiting), (0, 0), "{stats:?}");
        assert!(!stats.saturated, "recovery edge not recorded: {stats:?}");
    }

    /// t_2aa63e9e: a wait COUNT cannot attribute p99. The time callers spent
    /// waiting for admission, total and worst single wait, is kept per pool.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn admission_wait_time_is_measured_total_and_max() {
        const POOL: &str = "test-wait-seconds";
        configure_blocking_capacity(POOL, nz(1)).expect("fresh pool");
        let pool = TaskPool::current(POOL);
        let (release_tx, release_rx) = crossbeam_channel::unbounded::<()>();
        let holder = pool
            .spawn_blocking(move || release_rx.recv().expect("release sender alive"))
            .await;
        let waiter = {
            let pool = pool.clone();
            tokio::spawn(async move { pool.spawn_blocking(|| ()).await.await })
        };
        wait_for("one caller to wait", || pool.blocking_stats().waiting == 1).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        release_tx.send(()).expect("holder alive");
        holder.await.expect("holder job");
        waiter.await.expect("waiter task").expect("waiter job");

        let stats = pool.blocking_stats();
        assert_eq!(stats.waits_total, 1, "{stats:?}");
        assert!(
            stats.wait_nanos_total >= 150_000_000,
            "the 150 ms wait must be counted: {stats:?}"
        );
        assert!(stats.wait_nanos_max >= 150_000_000, "{stats:?}");
        assert!(stats.wait_nanos_max <= stats.wait_nanos_total, "{stats:?}");
    }

    /// Negative control: a caller admitted at once adds no wait time.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_immediate_admission_adds_no_wait_time() {
        const POOL: &str = "test-wait-seconds-none";
        configure_blocking_capacity(POOL, nz(4)).expect("fresh pool");
        let pool = TaskPool::current(POOL);
        for _ in 0..8 {
            pool.spawn_blocking(|| ()).await.await.expect("job");
        }
        let stats = pool.blocking_stats();
        assert_eq!(
            (
                stats.waits_total,
                stats.wait_nanos_total,
                stats.wait_nanos_max
            ),
            (0, 0, 0),
            "{stats:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pools_with_the_same_name_share_one_bound() {
        const POOL: &str = "test-shared-bound";
        configure_blocking_capacity(POOL, nz(1)).expect("fresh pool");
        let first = TaskPool::current(POOL);
        let second = TaskPool::current(POOL);
        let (release_tx, release_rx) = crossbeam_channel::bounded::<()>(1);

        let holder = first
            .spawn_blocking(move || release_rx.recv().expect("release sender alive"))
            .await;
        let blocked = tokio::time::timeout(
            Duration::from_millis(200),
            second.spawn_blocking(|| "second"),
        )
        .await;
        assert!(
            blocked.is_err(),
            "a second TaskPool of the same name was admitted past the shared bound"
        );

        let second_job =
            tokio::spawn(async move { second.spawn_blocking(|| "second").await.await });
        wait_for("the second instance to wait", || {
            first.blocking_stats().waiting == 1
        })
        .await;
        release_tx.send(()).expect("holder alive");
        holder.await.expect("holder job");
        let output = second_job.await.expect("second caller");
        assert_eq!(output.expect("second job"), "second");
    }

    /// A job that blocks on its own pool waits for a permit while holding one;
    /// at capacity that deadlocks silently. The re-entry is refused loudly at
    /// once instead — even with a free permit, so the bug shows in tests rather
    /// than only under production load.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_job_that_reenters_its_own_pool_fails_loud_instead_of_deadlocking() {
        const POOL: &str = "test-reentry";
        configure_blocking_capacity(POOL, nz(2)).expect("fresh pool");
        let pool = TaskPool::current(POOL);
        let runtime = tokio::runtime::Handle::current();
        let inner = pool.clone();
        let outcome = pool
            .spawn_blocking(move || {
                runtime.block_on(async { inner.spawn_blocking(|| 1).await.await })
            })
            .await
            .await;
        let err = outcome.expect_err("re-entering the same pool must panic");
        let message = err
            .into_panic()
            .downcast::<String>()
            .map(|s| *s)
            .unwrap_or_default();
        assert!(
            message.contains("re-entered blocking pool \"test-reentry\""),
            "panic must name the pool: {message:?}"
        );
        assert_eq!(pool.blocking_stats().in_flight, 0);

        // A different pool is not re-entry.
        configure_blocking_capacity("test-reentry-other", nz(1)).expect("fresh pool");
        let other = TaskPool::current("test-reentry-other");
        let runtime = tokio::runtime::Handle::current();
        let nested = pool
            .spawn_blocking(move || {
                runtime.block_on(async { other.spawn_blocking(|| 2).await.await })
            })
            .await
            .await
            .expect("calling another pool from a job is allowed");
        assert_eq!(nested.expect("inner job"), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_panicking_job_releases_its_permit() {
        const POOL: &str = "test-panic-release";
        configure_blocking_capacity(POOL, nz(1)).expect("fresh pool");
        let pool = TaskPool::current(POOL);

        let panicked = pool
            .spawn_blocking(|| panic!("deliberate test panic"))
            .await
            .await;
        assert!(
            panicked.expect_err("the job panicked").is_panic(),
            "expected a panic JoinError"
        );
        assert_eq!(pool.blocking_stats().in_flight, 0);

        let later = tokio::time::timeout(Duration::from_secs(5), pool.spawn_blocking(|| 7))
            .await
            .expect("a later job must be admitted after a panic released the permit");
        assert_eq!(later.await.expect("later job"), 7);
    }

    /// Holding the registration writer must not stop an already registered
    /// pool, including the ad-hoc handles constructed for each request.
    #[test]
    fn registered_admission_does_not_wait_for_the_registry_writer() {
        const POOL: &str = "test-lock-free-registered-admission";
        configure_blocking_capacity(POOL, nz(2)).unwrap();
        let expected = admission_for(POOL);
        let writer = lock_registry();
        let (tx, rx) = crossbeam_channel::bounded(1);
        let lookup = std::thread::spawn(move || {
            tx.send(admission_for(POOL)).unwrap();
        });
        let observed = rx.recv_timeout(Duration::from_secs(1));
        // Always release/join before asserting so a failing test cannot leak
        // a thread holding up the remainder of the test process.
        drop(writer);
        lookup.join().unwrap();
        let actual = observed.expect("registered admission waited for registry writer");
        assert!(std::ptr::eq(actual, expected));
        assert_eq!(actual.capacity, 2);
    }

    #[test]
    fn consecutive_pool_requests_skip_the_shared_snapshot() {
        let first = admission_for("test-warm-first");
        let before = SNAPSHOT_VISITS.get();
        let same = admission_for("test-warm-first");
        assert!(std::ptr::eq(first, same));
        assert_eq!(SNAPSHOT_VISITS.get(), before);
        let other = admission_for("test-warm-second");
        assert!(!std::ptr::eq(first, other));
        assert!(std::ptr::eq(first, admission_for("test-warm-first")));
        let remote = std::thread::spawn(|| {
            let registered = admission_for("test-warm-first");
            let before = SNAPSHOT_VISITS.get();
            assert!(std::ptr::eq(registered, admission_for("test-warm-first")));
            assert_eq!(SNAPSHOT_VISITS.get(), before);
            registered
        });
        assert!(std::ptr::eq(first, remote.join().unwrap()));
    }

    #[test]
    fn capacity_override_parsing() {
        assert_eq!(parse_blocking_capacity("8"), Ok(nz(8)));
        assert_eq!(parse_blocking_capacity(" 32\n"), Ok(nz(32)));
        assert_eq!(parse_blocking_capacity("0"), Err(CapacityParseError::Zero));
        assert_eq!(parse_blocking_capacity(""), Err(CapacityParseError::Empty));
        assert_eq!(
            parse_blocking_capacity("  "),
            Err(CapacityParseError::Empty)
        );
        assert_eq!(
            parse_blocking_capacity("-1"),
            Err(CapacityParseError::NotANumber("-1".into()))
        );
        assert_eq!(
            parse_blocking_capacity("lots"),
            Err(CapacityParseError::NotANumber("lots".into()))
        );
    }

    #[test]
    fn capacity_resolution_order_and_rejection() {
        let per_pool = per_pool_capacity_env("raft-log-store");
        assert_eq!(per_pool, "FERROSA_BLOCKING_POOL_CAPACITY_RAFT_LOG_STORE");

        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |var: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == var)
                    .map(|(_, v)| v.to_string())
            }
        };
        let default = default_blocking_capacity();

        assert_eq!(resolve_capacity("raft-log-store", env(&[])), default);
        assert_eq!(
            resolve_capacity("raft-log-store", env(&[(BLOCKING_POOL_CAPACITY_ENV, "16")])),
            nz(16)
        );
        assert_eq!(
            resolve_capacity(
                "raft-log-store",
                env(&[
                    ("FERROSA_BLOCKING_POOL_CAPACITY_RAFT_LOG_STORE", "3"),
                    (BLOCKING_POOL_CAPACITY_ENV, "16"),
                ])
            ),
            nz(3),
            "the per-pool override wins"
        );
        assert_eq!(
            resolve_capacity(
                "raft-log-store",
                env(&[
                    ("FERROSA_BLOCKING_POOL_CAPACITY_RAFT_LOG_STORE", "0"),
                    (BLOCKING_POOL_CAPACITY_ENV, "16"),
                ])
            ),
            nz(16),
            "a rejected per-pool override falls through to the global one"
        );
        assert_eq!(
            resolve_capacity(
                "raft-log-store",
                env(&[(BLOCKING_POOL_CAPACITY_ENV, "many")])
            ),
            default,
            "a rejected global override falls through to the default"
        );
    }

    #[test]
    fn default_capacity_is_clamped() {
        let capacity = default_blocking_capacity().get();
        assert!(
            (DEFAULT_MIN_CAPACITY..=DEFAULT_MAX_CAPACITY).contains(&capacity),
            "{capacity}"
        );
    }

    #[test]
    fn reconfiguring_a_registered_pool_is_refused() {
        const POOL: &str = "test-reconfigure";
        configure_blocking_capacity(POOL, nz(4)).expect("fresh pool");
        configure_blocking_capacity(POOL, nz(4)).expect("same capacity is a no-op");
        assert_eq!(
            configure_blocking_capacity(POOL, nz(5)),
            Err(BlockingPoolAlreadyRegistered {
                name: POOL,
                existing: 4,
                requested: 5,
            })
        );
        let before = SNAPSHOT_VISITS.get();
        assert!(blocking_pool_stats().iter().any(|s| s.name == POOL));
        assert_eq!(
            SNAPSHOT_VISITS.get(),
            before + 1,
            "metrics must read the published map"
        );
    }
}

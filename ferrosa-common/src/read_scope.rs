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

//! Resident-only read scope: run a synchronous read on an async runtime worker
//! and have it stop, with a reason, at the first step that could wait.
//!
//! A storage read is synchronous code that usually needs nothing but memory:
//! a memtable, a pooled SSTable reader, a cached chunk. Occasionally it needs
//! a file open, a `pread`, a contended lock or an object-store fetch, and then
//! it must not run on a runtime worker. [`resident_only`] marks the current
//! thread for the duration of one read. While the mark is set, each place that
//! could wait calls [`gate`] (or [`refuse`]) and returns an error instead of
//! proceeding; the caller of [`resident_only`] gets the read's result together
//! with the first refusal, and hands the read to a blocking thread when there
//! is one.
//!
//! The refusal is recorded in the scope, not only in the returned error, so a
//! layer that wraps, logs or swallows the error cannot turn a refused read
//! into a completed one. Code that treats read errors as evidence (retry,
//! quarantine) checks [`refused`] first.
//!
//! [`assert_may_block`] is the complement: blocking primitives call it, and a
//! call that happens inside a scope means a gate is missing. That is a bug; it
//! is counted, logged once, and panics in debug and test builds.

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

mod quiesce;
pub use quiesce::{quiesce, QuiesceTimeout};

/// Why a resident-only read stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReadRefusal {
    /// Inline reads are switched off; the caller never entered a scope.
    Disabled,
    /// A memtable partition lock was held by a writer.
    MemtableBusy,
    /// Some SSTable recently failed to open; the fail-fast cache needs its lock.
    KnownMissingSstable,
    /// An SSTable reader is not in the reader pool and would have to be opened.
    ReaderNotResident,
    /// A data chunk is not in the resident cache and would have to be read.
    ChunkNotResident,
    /// An index component is a demand-paged file mapping, which can page-fault.
    IndexMapped,
    /// A file would have to be opened, read or stat'ed, or fetched remotely.
    FileIo,
    /// The read needs more chunks, SSTables or memtable rows than one inline
    /// read may use.
    BudgetExceeded,
}

impl ReadRefusal {
    /// Every refusal, for metrics that keep one counter per reason.
    pub const ALL: [Self; 8] = [
        Self::Disabled,
        Self::MemtableBusy,
        Self::KnownMissingSstable,
        Self::ReaderNotResident,
        Self::ChunkNotResident,
        Self::IndexMapped,
        Self::FileIo,
        Self::BudgetExceeded,
    ];

    /// Stable label for metrics and logs.
    pub fn name(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::MemtableBusy => "memtable_busy",
            Self::KnownMissingSstable => "known_missing_sstable",
            Self::ReaderNotResident => "reader_not_resident",
            Self::ChunkNotResident => "chunk_not_resident",
            Self::IndexMapped => "index_mapped",
            Self::FileIo => "file_io",
            Self::BudgetExceeded => "budget_exceeded",
        }
    }
}

/// The most work one inline read may do before it is handed off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadBudget {
    /// Data chunks resolved from the resident cache.
    pub chunks: u32,
    /// SSTable readers taken from the pool.
    pub sstables: u32,
    /// Rows in one memtable partition the read may copy.
    pub memtable_rows: usize,
}

impl Default for ReadBudget {
    /// 8 chunks (512 KiB decoded at 64 KiB chunks), 32 SSTables, 1,024 rows.
    fn default() -> Self {
        Self {
            chunks: 8,
            sstables: 32,
            memtable_rows: 1024,
        }
    }
}

/// Environment variable naming [`ReadBudget::chunks`].
pub const READ_INLINE_MAX_CHUNKS_ENV: &str = "FERROSA_READ_INLINE_MAX_CHUNKS";
/// Environment variable naming [`ReadBudget::sstables`].
pub const READ_INLINE_MAX_SSTABLES_ENV: &str = "FERROSA_READ_INLINE_MAX_SSTABLES";
/// Environment variable naming [`ReadBudget::memtable_rows`].
pub const READ_INLINE_MAX_MEMTABLE_ROWS_ENV: &str = "FERROSA_READ_INLINE_MAX_MEMTABLE_ROWS";
/// Environment variable that switches inline local reads on or off.
pub const READ_INLINE_ENV: &str = "FERROSA_READ_INLINE";

impl ReadBudget {
    /// The budget from the three optional settings (`None` or blank keeps the
    /// default). Pure; each limit is `1..=` a ceiling that keeps one inline
    /// read short enough to run on an async worker.
    ///
    /// # Errors
    /// A setting is set but is not a whole number in range; the message names
    /// the variable.
    pub fn resolve(
        chunks: Option<&str>,
        sstables: Option<&str>,
        memtable_rows: Option<&str>,
    ) -> Result<Self, String> {
        use crate::tunable::resolve_num_in;
        let d = Self::default();
        Ok(Self {
            chunks: resolve_num_in(READ_INLINE_MAX_CHUNKS_ENV, chunks, d.chunks, 1, 4096)?,
            sstables: resolve_num_in(READ_INLINE_MAX_SSTABLES_ENV, sstables, d.sstables, 1, 4096)?,
            memtable_rows: resolve_num_in(
                READ_INLINE_MAX_MEMTABLE_ROWS_ENV,
                memtable_rows,
                d.memtable_rows,
                1,
                1_000_000,
            )?,
        })
    }

    /// The budget from the process environment.
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn try_from_env() -> Result<Self, String> {
        use crate::tunable::env_text;
        Self::resolve(
            env_text(READ_INLINE_MAX_CHUNKS_ENV)?.as_deref(),
            env_text(READ_INLINE_MAX_SSTABLES_ENV)?.as_deref(),
            env_text(READ_INLINE_MAX_MEMTABLE_ROWS_ENV)?.as_deref(),
        )
    }

    /// The process-wide configured budget, read from the environment once.
    ///
    /// # Panics
    /// A setting is malformed and [`Self::try_from_env`] was not checked at
    /// startup; the message names the variable.
    pub fn configured() -> Self {
        static BUDGET: std::sync::OnceLock<ReadBudget> = std::sync::OnceLock::new();
        *BUDGET.get_or_init(|| crate::tunable::or_die(Self::try_from_env()))
    }
}

/// `FERROSA_READ_INLINE`: unset or blank keeps inline reads on; `0/false/off/no`
/// turn them off; `1/true/on/yes` keep them on; anything else is an error.
///
/// # Errors
/// The value is set but is not a boolean; the message names the variable.
pub fn inline_reads_enabled_from(value: Option<&str>) -> Result<bool, String> {
    crate::tunable::resolve_bool(READ_INLINE_ENV, value, true)
}

/// [`inline_reads_enabled_from`] on the process environment.
///
/// # Errors
/// See [`inline_reads_enabled_from`].
pub fn inline_reads_from_env() -> Result<bool, String> {
    inline_reads_enabled_from(crate::tunable::env_text(READ_INLINE_ENV)?.as_deref())
}

/// Check every inline-read setting in the environment. Called once at startup
/// so a typo is a clean error, not a panic on the first read.
///
/// # Errors
/// A setting is malformed; the message names the variable.
pub fn validate_env() -> Result<(), String> {
    inline_reads_from_env()?;
    ReadPools::try_from_env()?;
    ReadBudget::try_from_env().map(|_| ())
}

#[cfg(test)]
mod budget_tunable_tests {
    use super::*;

    #[test]
    fn the_inline_switch_takes_booleans_and_refuses_typos() {
        assert_eq!(inline_reads_enabled_from(None), Ok(true));
        assert_eq!(inline_reads_enabled_from(Some("")), Ok(true));
        assert_eq!(inline_reads_enabled_from(Some("1")), Ok(true));
        for off in ["0", "false", "OFF", " off "] {
            assert_eq!(inline_reads_enabled_from(Some(off)), Ok(false), "{off:?}");
        }
        let err = inline_reads_enabled_from(Some("flase")).unwrap_err();
        assert!(err.contains(READ_INLINE_ENV), "{err}");
    }

    #[test]
    fn unset_settings_keep_the_default_budget() {
        assert_eq!(
            ReadBudget::resolve(None, None, None),
            Ok(ReadBudget::default())
        );
        assert_eq!(
            ReadBudget::resolve(Some(""), Some(" "), None),
            Ok(ReadBudget::default())
        );
    }

    #[test]
    fn each_setting_overrides_only_its_own_limit() {
        let budget = ReadBudget::resolve(Some("4"), Some("16"), Some("512")).unwrap();
        assert_eq!(
            budget,
            ReadBudget {
                chunks: 4,
                sstables: 16,
                memtable_rows: 512
            }
        );
        let only_rows = ReadBudget::resolve(None, None, Some("7")).unwrap();
        assert_eq!(only_rows.memtable_rows, 7);
        assert_eq!(only_rows.chunks, ReadBudget::default().chunks);
    }

    #[test]
    fn a_malformed_setting_is_an_error_naming_the_variable() {
        for bad in ["lots", "0", "-1", "1.5", "99999999"] {
            let err = ReadBudget::resolve(Some(bad), None, None).unwrap_err();
            assert!(err.contains(READ_INLINE_MAX_CHUNKS_ENV), "{bad}: {err}");
            let err = ReadBudget::resolve(None, Some(bad), None).unwrap_err();
            assert!(err.contains(READ_INLINE_MAX_SSTABLES_ENV), "{bad}: {err}");
            let err = ReadBudget::resolve(None, None, Some(bad)).unwrap_err();
            assert!(
                err.contains(READ_INLINE_MAX_MEMTABLE_ROWS_ENV),
                "{bad}: {err}"
            );
        }
    }
}

impl ReadRefusal {
    /// Whether the read stopped because it needs the device (or object
    /// storage), as opposed to CPU work or a briefly held memory lock.
    ///
    /// The two go to different hand-off pools (t_2aa63e9e): a read waiting on
    /// I/O must never make a read that only needs CPU wait for its slot.
    /// `Disabled` and `KnownMissingSstable` count as I/O: a disabled read may
    /// touch anything, and a known-missing generation is a file-system state.
    pub fn needs_io(self) -> bool {
        match self {
            Self::MemtableBusy | Self::BudgetExceeded => false,
            Self::Disabled
            | Self::KnownMissingSstable
            | Self::ReaderNotResident
            | Self::ChunkNotResident
            | Self::IndexMapped
            | Self::FileIo => true,
        }
    }
}

impl ReadBudget {
    /// No limit: for a read already off the runtime worker, where CPU work
    /// blocks nobody else.
    pub const UNLIMITED: Self = Self {
        chunks: u32::MAX,
        sstables: u32::MAX,
        memtable_rows: usize::MAX,
    };
}

/// Environment variable naming the I/O hand-off pool's size.
pub const READ_IO_POOL_THREADS_ENV: &str = "FERROSA_READ_IO_POOL_THREADS";
/// Environment variable naming the CPU hand-off pool's size.
pub const READ_CPU_POOL_THREADS_ENV: &str = "FERROSA_READ_CPU_POOL_THREADS";

/// Sizes of the two pools a refused point read is handed to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadPools {
    /// Reads that need the device. Sized to device concurrency: each slot is
    /// a read parked in `pread` or a page fault, not a busy core.
    pub io_threads: usize,
    /// Reads refused for CPU reasons (budget, a writer holding a memtable
    /// lock). Sized to cores: these reads never wait on the device.
    pub cpu_threads: usize,
}

/// Default I/O pool size: enough outstanding reads to keep an NVMe or EBS
/// queue busy (the lab peaked at ~5k read IOPS on 4 vCPU).
pub const DEFAULT_READ_IO_POOL_THREADS: usize = 32;

impl ReadPools {
    /// I/O: 32. CPU: one per core, at least 2.
    pub fn defaults() -> Self {
        let cores = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);
        Self {
            io_threads: DEFAULT_READ_IO_POOL_THREADS,
            cpu_threads: cores.max(2),
        }
    }

    /// The sizes from the two optional settings (`None` or blank keeps the
    /// default). Pure.
    ///
    /// # Errors
    /// A setting is set but is not a whole number in `1..=1024`.
    pub fn resolve(io: Option<&str>, cpu: Option<&str>) -> Result<Self, String> {
        use crate::tunable::resolve_num_in;
        let d = Self::defaults();
        Ok(Self {
            io_threads: resolve_num_in(READ_IO_POOL_THREADS_ENV, io, d.io_threads, 1, 1024)?,
            cpu_threads: resolve_num_in(READ_CPU_POOL_THREADS_ENV, cpu, d.cpu_threads, 1, 1024)?,
        })
    }

    /// The sizes from the process environment.
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn try_from_env() -> Result<Self, String> {
        use crate::tunable::env_text;
        Self::resolve(
            env_text(READ_IO_POOL_THREADS_ENV)?.as_deref(),
            env_text(READ_CPU_POOL_THREADS_ENV)?.as_deref(),
        )
    }

    /// The process-wide sizes, read from the environment once.
    ///
    /// # Panics
    /// A setting is malformed and [`validate_env`] was not checked at startup.
    pub fn configured() -> Self {
        static POOLS: std::sync::OnceLock<ReadPools> = std::sync::OnceLock::new();
        *POOLS.get_or_init(|| crate::tunable::or_die(Self::try_from_env()))
    }
}

#[derive(Clone, Copy)]
struct Scope {
    budget: ReadBudget,
    /// Off the runtime worker on the CPU pool: a memtable lock held by a
    /// writer is waited for (one row merge) instead of refusing.
    waits_for_locks: bool,
    chunks: u32,
    /// The chunk charged last, so a decoder that asks for the same chunk
    /// once per field is charged for it once.
    last_chunk: Option<usize>,
    sstables: u32,
    refused: Option<ReadRefusal>,
}

thread_local! {
    /// The resident-only scope of the read running on this thread, if any.
    static SCOPE: Cell<Option<Scope>> = const { Cell::new(None) };
}

static VIOLATIONS: AtomicU64 = AtomicU64::new(0);
static VIOLATION_LOGGED: AtomicBool = AtomicBool::new(false);

/// Restores the thread's previous scope on drop, including on a panic. Leaving the outermost
/// scope also marks the thread outside for [`quiesce()`].
struct Restore(Option<Scope>);

impl Drop for Restore {
    fn drop(&mut self) {
        SCOPE.with(|scope| scope.set(self.0));
        if self.0.is_none() {
            quiesce::mark_left();
        }
    }
}

/// Run `read` on this thread with blocking work refused, and return its
/// result with the first refusal, if any.
///
/// When the second value is `Some`, the first is not a usable answer whatever
/// it looks like: run the read again where it may block.
///
/// `read` is a plain closure so the scope cannot be held across an `.await`.
pub fn resident_only<T>(budget: ReadBudget, read: impl FnOnce() -> T) -> (T, Option<ReadRefusal>) {
    enter(budget, false, read)
}

/// [`resident_only`] for a read already on a blocking thread of the CPU
/// hand-off pool: no budget, and a memtable lock held by a writer is waited
/// for. Device I/O is still refused, so the read moves to the I/O pool
/// instead of holding a CPU slot while it waits on the disk.
pub fn resident_only_off_worker<T>(read: impl FnOnce() -> T) -> (T, Option<ReadRefusal>) {
    enter(ReadBudget::UNLIMITED, true, read)
}

/// Whether the read on this thread may wait for a briefly held memory lock.
/// False outside a scope is irrelevant: there, nothing refuses.
pub fn waits_for_locks() -> bool {
    SCOPE.with(|scope| scope.get().is_some_and(|s| s.waits_for_locks))
}

fn enter<T>(
    budget: ReadBudget,
    waits_for_locks: bool,
    read: impl FnOnce() -> T,
) -> (T, Option<ReadRefusal>) {
    let outermost = !active();
    if outermost {
        // Before the scope is visible to the read, so every check the read makes comes after
        // the mark in the total order `quiesce` relies on.
        quiesce::mark_entered();
    }
    let previous = SCOPE.with(|scope| {
        scope.replace(Some(Scope {
            budget,
            waits_for_locks,
            chunks: 0,
            last_chunk: None,
            sstables: 0,
            refused: None,
        }))
    });
    debug_assert!(
        previous.is_none(),
        "a resident-only read scope was entered inside another one"
    );
    let restore = Restore(previous);
    let result = read();
    let refused = refused();
    drop(restore);
    (result, refused)
}

/// Whether a resident-only read is running on this thread.
pub fn active() -> bool {
    SCOPE.with(|scope| scope.get().is_some())
}

/// The reason the read on this thread was refused, if it was.
pub fn refused() -> Option<ReadRefusal> {
    SCOPE.with(|scope| scope.get().and_then(|s| s.refused))
}

/// Record that the read on this thread cannot continue without waiting, and
/// build the error that unwinds it. The first reason recorded is kept.
///
/// Call only when [`active`]; outside a scope there is nothing to refuse.
pub fn refuse(reason: ReadRefusal) -> crate::Error {
    SCOPE.with(|scope| {
        if let Some(mut current) = scope.get() {
            current.refused.get_or_insert(reason);
            scope.set(Some(current));
        } else {
            debug_assert!(false, "read_scope::refuse called outside a scope");
        }
    });
    crate::Error::Io(std::io::Error::new(
        std::io::ErrorKind::WouldBlock,
        format!("resident-only read refused: {}", reason.name()),
    ))
}

/// Pass outside a scope; refuse with `reason` inside one.
pub fn gate(reason: ReadRefusal) -> crate::Result<()> {
    if active() {
        return Err(refuse(reason));
    }
    Ok(())
}

fn charge(spend: impl FnOnce(&mut Scope) -> bool) -> crate::Result<()> {
    let within = SCOPE.with(|scope| match scope.get() {
        None => true,
        Some(mut current) => {
            let within = spend(&mut current);
            scope.set(Some(current));
            within
        }
    });
    if within {
        Ok(())
    } else {
        Err(refuse(ReadRefusal::BudgetExceeded))
    }
}

/// Count one resolved data chunk against the scope's budget.
///
/// `chunk` identifies the chunk (any value that differs between chunks of
/// the readers one read touches). Consecutive charges for the same chunk
/// count once: some decoders resolve their chunk again for every field.
pub fn charge_chunk(chunk: usize) -> crate::Result<()> {
    charge(|scope| {
        if scope.last_chunk != Some(chunk) {
            scope.last_chunk = Some(chunk);
            scope.chunks += 1;
        }
        scope.chunks <= scope.budget.chunks
    })
}

/// Count one consulted SSTable against the scope's budget.
pub fn charge_sstable() -> crate::Result<()> {
    charge(|scope| {
        scope.sstables += 1;
        scope.sstables <= scope.budget.sstables
    })
}

/// Refuse when a memtable partition holds more rows than the scope may copy.
pub fn check_memtable_rows(rows: usize) -> crate::Result<()> {
    let limit = SCOPE.with(|scope| scope.get().map(|s| s.budget.memtable_rows));
    match limit {
        Some(limit) if rows > limit => Err(refuse(ReadRefusal::BudgetExceeded)),
        _ => Ok(()),
    }
}

/// Called by a primitive that may wait (file open, device read, object-store
/// fetch, blocking-pool submission) just before it does.
///
/// Inside a resident-only scope this means a gate is missing above `site`.
/// The call is counted and logged once per process; debug and test builds
/// panic so the missing gate fails the test that reached it.
pub fn assert_may_block(site: &'static str) {
    if !active() {
        return;
    }
    VIOLATIONS.fetch_add(1, Ordering::Relaxed);
    if !VIOLATION_LOGGED.swap(true, Ordering::Relaxed) {
        tracing::error!(
            site,
            "blocking work reached inside a resident-only read: a runtime worker is \
             waiting. Further occurrences are counted in \
             ferrosa_read_scope_violations_total, not logged"
        );
    }
    if cfg!(debug_assertions) {
        panic!("blocking work at {site} inside a resident-only read scope");
    }
}

/// How many times blocking work was reached inside a scope. Zero unless a
/// gate is missing.
pub fn violations_total() -> u64 {
    VIOLATIONS.load(Ordering::Relaxed)
}

/// Whether `error` is the one [`refuse`] builds.
pub fn is_refusal(error: &crate::Error) -> bool {
    matches!(error.kind(), crate::ErrorKind::Io(e) if e.kind() == std::io::ErrorKind::WouldBlock)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gates_pass_outside_a_scope_and_refuse_inside_one() {
        assert!(!active());
        assert!(gate(ReadRefusal::FileIo).is_ok());
        assert_eq!(refused(), None);

        let (result, refusal) = resident_only(ReadBudget::default(), || {
            assert!(active());
            gate(ReadRefusal::FileIo)
        });

        assert!(is_refusal(&result.unwrap_err()));
        assert_eq!(refusal, Some(ReadRefusal::FileIo));
        assert!(!active(), "the scope ends with the closure");
        assert!(gate(ReadRefusal::FileIo).is_ok());
    }

    #[test]
    fn a_read_that_meets_no_gate_is_not_refused() {
        let (value, refusal) = resident_only(ReadBudget::default(), || 7);
        assert_eq!((value, refusal), (7, None));
    }

    #[test]
    fn the_first_refusal_is_kept_even_when_the_error_is_swallowed() {
        let (value, refusal) = resident_only(ReadBudget::default(), || {
            let _swallowed = gate(ReadRefusal::ReaderNotResident);
            let _later = gate(ReadRefusal::ChunkNotResident);
            "looks complete"
        });
        assert_eq!(value, "looks complete");
        assert_eq!(refusal, Some(ReadRefusal::ReaderNotResident));
    }

    #[test]
    fn budgets_refuse_past_the_limit_and_not_at_it() {
        let budget = ReadBudget {
            chunks: 2,
            sstables: 1,
            memtable_rows: 3,
        };
        let (_, refusal) = resident_only(budget, || {
            charge_chunk(1).unwrap();
            charge_chunk(1).unwrap();
            charge_chunk(1).unwrap();
            charge_chunk(2).unwrap();
            charge_sstable().unwrap();
            check_memtable_rows(3).unwrap();
        });
        assert_eq!(refusal, None);

        for over in [
            (|| {
                charge_chunk(1)
                    .and_then(|()| charge_chunk(2))
                    .and_then(|()| charge_chunk(1))
            }) as fn() -> crate::Result<()>,
            || charge_sstable().and_then(|()| charge_sstable()),
            || check_memtable_rows(4),
        ] {
            let (result, refusal) = resident_only(budget, over);
            assert!(is_refusal(&result.unwrap_err()));
            assert_eq!(refusal, Some(ReadRefusal::BudgetExceeded));
        }
    }

    #[test]
    fn budgets_are_not_charged_outside_a_scope() {
        for _ in 0..100 {
            charge_chunk(0).unwrap();
            charge_sstable().unwrap();
        }
        check_memtable_rows(usize::MAX).unwrap();
    }

    #[test]
    fn a_panic_inside_the_scope_leaves_the_thread_unscoped() {
        let outcome = std::panic::catch_unwind(|| {
            resident_only(ReadBudget::default(), || panic!("controlled panic"))
        });
        assert!(outcome.is_err());
        assert!(!active());
        assert!(gate(ReadRefusal::FileIo).is_ok());
    }

    #[test]
    fn blocking_work_outside_a_scope_is_allowed() {
        // Must neither panic nor refuse: this is every ordinary blocking read.
        assert_may_block("test");
        assert_eq!(refused(), None);
    }

    // Release builds count and log instead of panicking.
    #[cfg(debug_assertions)]
    #[test]
    fn blocking_work_inside_a_scope_fails_loud() {
        let before = violations_total();
        let outcome = std::panic::catch_unwind(|| {
            resident_only(ReadBudget::default(), || assert_may_block("test"))
        });
        assert!(
            outcome.is_err(),
            "a missing gate must fail the test that reaches it"
        );
        assert!(violations_total() > before);
        assert!(!active());
    }

    #[test]
    fn only_budget_and_memtable_refusals_are_cpu_bound() {
        let cpu: Vec<_> = ReadRefusal::ALL
            .iter()
            .filter(|r| !r.needs_io())
            .copied()
            .collect();
        assert_eq!(
            cpu,
            [ReadRefusal::MemtableBusy, ReadRefusal::BudgetExceeded]
        );
    }

    #[test]
    fn the_off_worker_scope_has_no_budget_and_still_refuses_io() {
        let (result, refusal) = resident_only_off_worker(|| {
            assert!(waits_for_locks());
            for chunk in 0..10_000 {
                charge_chunk(chunk).unwrap();
            }
            check_memtable_rows(usize::MAX - 1).unwrap();
            gate(ReadRefusal::ChunkNotResident)
        });
        assert!(is_refusal(&result.unwrap_err()));
        assert_eq!(refusal, Some(ReadRefusal::ChunkNotResident));
        let ((), _) = resident_only(ReadBudget::default(), || assert!(!waits_for_locks()));
    }

    #[test]
    fn read_pool_sizes_resolve_and_refuse_typos() {
        let d = ReadPools::defaults();
        assert_eq!(d.io_threads, DEFAULT_READ_IO_POOL_THREADS);
        assert!(d.cpu_threads >= 2);
        assert_eq!(ReadPools::resolve(None, Some(" ")), Ok(d));
        assert_eq!(
            ReadPools::resolve(Some("64"), Some("3")),
            Ok(ReadPools {
                io_threads: 64,
                cpu_threads: 3
            })
        );
        for bad in ["0", "many", "-2", "4096"] {
            let err = ReadPools::resolve(Some(bad), None).unwrap_err();
            assert!(err.contains(READ_IO_POOL_THREADS_ENV), "{bad}: {err}");
            let err = ReadPools::resolve(None, Some(bad)).unwrap_err();
            assert!(err.contains(READ_CPU_POOL_THREADS_ENV), "{bad}: {err}");
        }
    }

    #[test]
    fn every_reason_has_a_distinct_label() {
        let mut names: Vec<_> = ReadRefusal::ALL.iter().map(|r| r.name()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), ReadRefusal::ALL.len());
    }
}

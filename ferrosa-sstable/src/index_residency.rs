//! Module: Guarantee that the mapped index pages an inline read uses are resident.
//! Correctness: A page's bit is set only after `mlock` locked it and its bytes were reserved from
//!   the index budget, so a set bit means the page cannot fault. A page is unlocked only after
//!   its bit was cleared and `read_scope::quiesce` saw every inline reader that might have read
//!   the bit leave its scope (see `eviction`). Reservations are released only after the pages
//!   they cover are unlocked or unmapped.
//! Last revised: 2026-12-14
//! Last changed: Every `index_mapped` refusal is counted by cause, and a just-written
//!   generation's mapping can be locked whole ahead of its reads from free budget (t_bdad08a4).
//!
//! An index component over the buffer limit (`FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES`) is a
//! demand-paged file mapping, and a read of it can page-fault to the device. A resident-only
//! read therefore refused every mapped read (`ReadRefusal::IndexMapped`) and the coordinator
//! handed it to a blocking thread, although the pages it needed were almost always resident.
//!
//! "Almost always" is not good enough on a runtime worker, and a `mincore` probe followed by an
//! access races with eviction. So residency is made a guarantee instead of measured: when a read
//! on the blocking path (outside any read scope) has touched a range, the pages it spans are
//! `mlock`ed, their bytes are reserved from the shared index budget
//! (`index_memory::IndexBufferBudget`), and only then are their bits set. A locked page
//! cannot be evicted, so the inline gate can trust a set bit with no syscall.
//!
//! When the lock cannot be taken (budget exhausted, `RLIMIT_MEMLOCK`, `EPERM`), the bits stay
//! clear and the read is refused inline exactly as before: the fallback is the old behaviour.
//! Each refusal is counted in `ferrosa_sstable_index_page_lock_refused_total{reason}`, and the
//! edges (started failing, reason changed, recovered) are logged, never each event.
//!
//! Locked pages have a way back. When a lock is refused because the budget is full, the
//! coldest locked pages of every mapping on that budget are unlocked first and the lock is
//! retried once (`eviction`). Coldness is an access bit per page that the inline path sets with
//! a relaxed store, cleared CLOCK-style by the evictor. An unlocked page is read on the blocking
//! path again next time, which locks it again: the fallback is the hop.

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

mod eviction;
pub use eviction::{page_unlock_drain_timeouts_total, page_unlocked_total, PageUnlockReason};

use crate::index_memory::{IndexBufferBudget, IndexBufferReservation};

/// Environment variable that turns locking of resident mapped index pages on or off
/// (TOML `[storage] index_mmap_lock_resident`). Default on.
pub const INDEX_MMAP_LOCK_RESIDENT_ENV: &str = "FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT";

/// `FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT`: unset or blank keeps locking on; `0/false/off/no`
/// turn it off; `1/true/on/yes` keep it on; anything else is an error naming the variable.
///
/// # Errors
/// The value is set but is not a boolean.
pub fn lock_resident_from(value: Option<&str>) -> Result<bool, String> {
    ferrosa_common::tunable::resolve_bool(INDEX_MMAP_LOCK_RESIDENT_ENV, value, true)
}

/// [`lock_resident_from`] on the process environment.
///
/// # Errors
/// See [`lock_resident_from`].
pub fn lock_resident_from_env() -> Result<bool, String> {
    lock_resident_from(ferrosa_common::tunable::env_text(INDEX_MMAP_LOCK_RESIDENT_ENV)?.as_deref())
}

/// Environment variable bounding how long unlocking cold pages waits for inline readers to
/// leave their read scopes, in milliseconds (TOML `[storage] index_unlock_drain_timeout_ms`).
pub const INDEX_UNLOCK_DRAIN_TIMEOUT_MS_ENV: &str = "FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS";

/// Default drain bound. An inline read is bounded by its read budget and refuses all I/O, so it
/// ends in microseconds; a scope still open after this long is a stall, and the unlock is
/// abandoned (counted and logged) rather than waited out.
pub const DEFAULT_INDEX_UNLOCK_DRAIN_TIMEOUT_MS: u64 = 1_000;

/// `FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS`: unset or blank keeps the default; otherwise
/// a whole number of milliseconds in `1..=60000`.
///
/// # Errors
/// The value is set but is not a number in range; the message names the variable.
pub fn drain_timeout_from(value: Option<&str>) -> Result<Duration, String> {
    ferrosa_common::tunable::resolve_num_in(
        INDEX_UNLOCK_DRAIN_TIMEOUT_MS_ENV,
        value,
        DEFAULT_INDEX_UNLOCK_DRAIN_TIMEOUT_MS,
        1,
        60_000,
    )
    .map(Duration::from_millis)
}

/// [`drain_timeout_from`] on the process environment.
///
/// # Errors
/// See [`drain_timeout_from`].
pub fn drain_timeout_from_env() -> Result<Duration, String> {
    drain_timeout_from(
        ferrosa_common::tunable::env_text(INDEX_UNLOCK_DRAIN_TIMEOUT_MS_ENV)?.as_deref(),
    )
}

/// The OS page size, the unit `mlock` locks and the bitmap tracks.
pub(crate) fn page_size() -> usize {
    static PAGE: OnceLock<usize> = OnceLock::new();
    *PAGE.get_or_init(|| {
        // SAFETY: sound because sysconf takes no pointers, so it cannot touch our memory;
        // the result is checked (a -1 failure is rejected by the try_from below).
        let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page = usize::try_from(raw).expect("sysconf(_SC_PAGESIZE) failed");
        assert!(
            page.is_power_of_two(),
            "OS page size {page} is not a power of two"
        );
        page
    })
}

/// Why the pages a blocking read touched were not locked (their bits stay clear, so later
/// inline reads of them are still refused and handed off).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageLockRefusal {
    /// `FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT` is off.
    Disabled,
    /// The shared index budget (`FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES`) is exhausted.
    Budget,
    /// `mlock` returned `ENOMEM`/`EAGAIN`: `RLIMIT_MEMLOCK` (systemd `LimitMEMLOCK`) is reached.
    MemlockLimit,
    /// `mlock` returned `EPERM`: the process may not lock memory.
    Permission,
    /// `mlock` failed with any other error.
    Other,
}

impl PageLockRefusal {
    /// Every reason, for one counter per reason.
    pub const ALL: [Self; 5] = [
        Self::Disabled,
        Self::Budget,
        Self::MemlockLimit,
        Self::Permission,
        Self::Other,
    ];

    /// Stable label for metrics and logs.
    pub fn name(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Budget => "budget",
            Self::MemlockLimit => "memlock_limit",
            Self::Permission => "permission",
            Self::Other => "other",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Disabled => 0,
            Self::Budget => 1,
            Self::MemlockLimit => 2,
            Self::Permission => 3,
            Self::Other => 4,
        }
    }

    fn from_errno(errno: i32) -> Self {
        match errno {
            libc::ENOMEM | libc::EAGAIN => Self::MemlockLimit,
            libc::EPERM => Self::Permission,
            _ => Self::Other,
        }
    }
}

static REFUSED: [AtomicU64; 5] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];
static LOCKED_BYTES: AtomicU64 = AtomicU64::new(0);
/// 0 while locking succeeds; otherwise `1 + reason index` of the refusal that started the
/// current failing episode. Only edges are logged.
static FAILING: AtomicU8 = AtomicU8::new(0);

/// Blocking reads whose touched index pages were not locked, by reason.
pub fn page_lock_refused_total(reason: PageLockRefusal) -> u64 {
    REFUSED[reason.index()].load(Ordering::Relaxed)
}

/// Bytes of mapped index pages currently locked (and reserved from the index budget).
pub fn locked_bytes() -> u64 {
    LOCKED_BYTES.load(Ordering::Relaxed)
}

fn record_refusal(reason: PageLockRefusal, bytes: u64) {
    REFUSED[reason.index()].fetch_add(1, Ordering::Relaxed);
    if reason == PageLockRefusal::Disabled {
        return; // The operator's choice, not a failure.
    }
    let code = 1 + reason.index() as u8;
    if FAILING.swap(code, Ordering::Relaxed) == code {
        return;
    }
    match reason {
        PageLockRefusal::MemlockLimit | PageLockRefusal::Permission => tracing::warn!(
            reason = reason.name(),
            bytes,
            "mapped index pages could not be locked: RLIMIT_MEMLOCK is too low or the process \
             may not lock memory. Raise it (systemd `LimitMEMLOCK=infinity`, or `ulimit -l`); \
             until then mapped index reads keep going to a blocking thread. Further refusals \
             are counted in ferrosa_sstable_index_page_lock_refused_total, not logged"
        ),
        _ => tracing::warn!(
            reason = reason.name(),
            bytes,
            "mapped index pages could not be locked; mapped index reads keep going to a \
             blocking thread. Further refusals are counted in \
             ferrosa_sstable_index_page_lock_refused_total, not logged"
        ),
    }
}

fn record_locked(bytes: u64) {
    LOCKED_BYTES.fetch_add(bytes, Ordering::Relaxed);
    let previous = FAILING.swap(0, Ordering::Relaxed);
    if previous != 0 {
        let reason = PageLockRefusal::ALL[usize::from(previous - 1)];
        tracing::warn!(
            previous_reason = reason.name(),
            "mapped index pages are being locked again; resident mapped index reads run inline"
        );
    }
}

/// Render the page-lock metrics (Prometheus text exposition).
pub fn render_prometheus(out: &mut String) {
    out.push_str(
        "# HELP ferrosa_sstable_index_page_lock_refused_total Blocking reads of a mapped index whose pages were not locked, by reason; their later inline reads are still handed to a blocking thread. memlock_limit or permission means RLIMIT_MEMLOCK (systemd LimitMEMLOCK) must be raised.\n\
         # TYPE ferrosa_sstable_index_page_lock_refused_total counter\n",
    );
    for reason in PageLockRefusal::ALL {
        out.push_str(&format!(
            "ferrosa_sstable_index_page_lock_refused_total{{reason=\"{}\"}} {}\n",
            reason.name(),
            page_lock_refused_total(reason)
        ));
    }
    out.push_str(
        "# HELP ferrosa_sstable_index_locked_bytes Bytes of mapped index pages locked resident so inline reads may use them.\n\
         # TYPE ferrosa_sstable_index_locked_bytes gauge\n",
    );
    out.push_str(&format!(
        "ferrosa_sstable_index_locked_bytes {}\n",
        locked_bytes()
    ));
    out.push_str(
        "# HELP ferrosa_sstable_index_mapped_refusals_total Resident-only reads whose first refusal was a mapped index read (handed off as index_mapped), by what the refused pages' history says: cold_mapping (no page of the generation ever locked, e.g. just written), first_touch, refused_before, unlocked, lock_refused, lock_disabled.\n\
         # TYPE ferrosa_sstable_index_mapped_refusals_total counter\n",
    );
    for cause in MappedRefusalCause::ALL {
        out.push_str(&format!(
            "ferrosa_sstable_index_mapped_refusals_total{{cause=\"{}\"}} {}\n",
            cause.name(),
            mapped_refusals_total(cause)
        ));
    }
    out.push_str(
        "# HELP ferrosa_sstable_index_lock_ahead_total Mapped index components of generations this node just wrote (flush, compaction) locked before publication, by outcome. budget means the free index budget was short, so nothing was locked or evicted and the first reads lock their own pages on a blocking thread.\n\
         # TYPE ferrosa_sstable_index_lock_ahead_total counter\n",
    );
    for (label, counter) in LOCK_AHEAD_LABELS.iter().zip(&LOCK_AHEAD) {
        out.push_str(&format!(
            "ferrosa_sstable_index_lock_ahead_total{{outcome=\"{label}\"}} {}\n",
            counter.load(Ordering::Relaxed)
        ));
    }
    eviction::render_prometheus(out);
}

/// How a mapping locks its resident pages: on or off, the budget the locked bytes come from, and
/// how long unlocking may wait for inline readers.
#[derive(Clone)]
pub(crate) struct PageLocking {
    pub(crate) enabled: bool,
    pub(crate) budget: Arc<IndexBufferBudget>,
    pub(crate) drain_timeout: Duration,
}

impl PageLocking {
    /// The process settings: the switch and drain bound from the environment, the shared budget.
    pub(crate) fn from_env() -> Result<Self, String> {
        Ok(Self {
            enabled: lock_resident_from_env()?,
            budget: Arc::clone(crate::index_memory::buffer_budget()),
            drain_timeout: drain_timeout_from_env()?,
        })
    }
}

/// Why an inline read of a mapped index was refused (`ReadRefusal::IndexMapped`): what the
/// refused pages' history says, read with loads only on the refusal path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MappedRefusalCause {
    /// `FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT` is off, so no page is ever locked.
    LockDisabled,
    /// The last attempt to lock pages of this mapping was refused (budget, `RLIMIT_MEMLOCK`,
    /// permission); see `ferrosa_sstable_index_page_lock_refused_total`.
    LockRefused,
    /// A page was locked once and has been unlocked since (cold-page eviction).
    Unlocked,
    /// An inline read was refused on a page before, and nothing has locked it since: the
    /// blocking read that followed did not lock what the inline read needed, or a concurrent
    /// first touch got there first.
    RefusedBefore,
    /// No page of this mapping has ever been locked: a generation nobody has read on a
    /// blocking thread yet, typically one just written by flush or compaction.
    ColdMapping,
    /// Other pages of this mapping are locked, but not these, and no read was refused on them.
    FirstTouch,
}

impl MappedRefusalCause {
    /// Every cause, for one counter per cause.
    pub const ALL: [Self; 6] = [
        Self::LockDisabled,
        Self::LockRefused,
        Self::Unlocked,
        Self::RefusedBefore,
        Self::ColdMapping,
        Self::FirstTouch,
    ];

    /// Stable label for metrics and logs.
    pub fn name(self) -> &'static str {
        match self {
            Self::LockDisabled => "lock_disabled",
            Self::LockRefused => "lock_refused",
            Self::Unlocked => "unlocked",
            Self::RefusedBefore => "refused_before",
            Self::ColdMapping => "cold_mapping",
            Self::FirstTouch => "first_touch",
        }
    }

    fn index(self) -> usize {
        match self {
            Self::LockDisabled => 0,
            Self::LockRefused => 1,
            Self::Unlocked => 2,
            Self::RefusedBefore => 3,
            Self::ColdMapping => 4,
            Self::FirstTouch => 5,
        }
    }
}

static MAPPED_REFUSALS: [AtomicU64; 6] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

/// Resident-only reads whose first refusal was a mapped index read, by cause.
pub fn mapped_refusals_total(cause: MappedRefusalCause) -> u64 {
    MAPPED_REFUSALS[cause.index()].load(Ordering::Relaxed)
}

/// How locking a just-written generation's mapped index ahead of its reads ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockAhead {
    /// Every page is locked; `bytes` were newly locked (and reserved).
    Locked {
        /// Bytes newly locked by this call.
        bytes: u64,
    },
    /// Page locking is off (`FERROSA_SSTABLE_INDEX_MMAP_LOCK_RESIDENT`).
    Disabled,
    /// The free index budget is short of `bytes`: nothing was locked and nothing was evicted.
    /// The generation's first reads lock their pages on the blocking path, as before.
    Budget {
        /// Bytes the whole mapping needed.
        bytes: u64,
    },
    /// `mlock` refused (counted in `ferrosa_sstable_index_page_lock_refused_total` too).
    Refused(PageLockRefusal),
}

impl LockAhead {
    /// Stable label for metrics and logs.
    pub fn name(self) -> &'static str {
        match self {
            Self::Locked { .. } => "locked",
            Self::Disabled => "disabled",
            Self::Budget { .. } => "budget",
            Self::Refused(reason) => reason.name(),
        }
    }

    fn index(self) -> usize {
        match self {
            Self::Locked { .. } => 0,
            Self::Disabled => 1,
            Self::Budget { .. } => 2,
            Self::Refused(PageLockRefusal::MemlockLimit) => 3,
            Self::Refused(PageLockRefusal::Permission) => 4,
            Self::Refused(
                PageLockRefusal::Other | PageLockRefusal::Disabled | PageLockRefusal::Budget,
            ) => 5,
        }
    }
}

/// Labels of the lock-ahead counter, in `LockAhead::index` order.
const LOCK_AHEAD_LABELS: [&str; 6] = [
    "locked",
    "disabled",
    "budget",
    "memlock_limit",
    "permission",
    "other",
];

static LOCK_AHEAD: [AtomicU64; 6] = [
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
    AtomicU64::new(0),
];

/// Mapped index components of just-written generations locked ahead of their reads, by
/// outcome label (`locked`, `disabled`, `budget`, `memlock_limit`, `permission`, `other`);
/// `None` for any other label.
pub fn lock_ahead_total(outcome: &str) -> Option<u64> {
    LOCK_AHEAD_LABELS
        .iter()
        .position(|label| *label == outcome)
        .map(|i| LOCK_AHEAD[i].load(Ordering::Relaxed))
}

/// One bit per OS page of a mapping: set means locked resident. A bit is set only under the
/// ledger lock after `mlock`, and cleared only under it by `eviction` before the drain.
pub(crate) struct ResidentPages {
    words: Box<[AtomicU64]>,
    /// One bit per page: an inline read used it since the evictor last looked. A heuristic: the
    /// inline path sets it with a relaxed load-then-store, so concurrent setters can lose each
    /// other's bits, which only makes a page look colder than it is.
    access: Box<[AtomicU64]>,
    /// One bit per page: it has been locked at some point. Set with its `words` bit, never
    /// cleared. Read only to name a refusal's cause.
    ever_locked: Box<[AtomicU64]>,
    /// One bit per page: an inline read was refused on it since it was last locked. Set on the
    /// refusal path, cleared when the page is locked. Read only to name a refusal's cause.
    refused: Box<[AtomicU64]>,
    /// 0 while the last lock attempt on this mapping succeeded (or none was made); otherwise
    /// `1 + PageLockRefusal::index` of the refusal.
    lock_failed: AtomicU8,
    /// Some page of this mapping has been locked since its reader finished opening it
    /// ([`Self::opened`] clears what the opener's own reads locked).
    any_locked: AtomicBool,
    len: u64,
    locking: PageLocking,
    /// The bytes locked so far, held from the budget. Taken only on the blocking path.
    ledger: Mutex<Option<IndexBufferReservation>>,
    /// Pages unlocked by eviction, for the drain-ordering tests.
    #[cfg(test)]
    unlocked_pages: AtomicU64,
}

/// `[lo, hi]` bits of one word.
fn mask(lo: usize, hi: usize) -> u64 {
    debug_assert!(lo <= hi && hi < 64);
    (u64::MAX >> (63 - hi)) & (u64::MAX << lo)
}

impl ResidentPages {
    pub(crate) fn new(len: u64, locking: PageLocking) -> Self {
        let page = page_size() as u64;
        let pages = len.div_ceil(page);
        let words = usize::try_from(pages.div_ceil(64)).expect("mapping fits in memory");
        let bitmap = || (0..words).map(|_| AtomicU64::new(0)).collect();
        Self {
            words: bitmap(),
            access: bitmap(),
            ever_locked: bitmap(),
            refused: bitmap(),
            lock_failed: AtomicU8::new(0),
            any_locked: AtomicBool::new(false),
            len,
            locking,
            ledger: Mutex::new(None),
            #[cfg(test)]
            unlocked_pages: AtomicU64::new(0),
        }
    }

    /// The first and last page `[offset, offset + len)` spans, clamped to the mapping;
    /// `None` for an empty or out-of-range span.
    fn span(&self, offset: u64, len: usize) -> Option<(usize, usize)> {
        let end = offset.checked_add(len as u64)?.min(self.len);
        if len == 0 || offset >= end {
            return None;
        }
        let page = page_size() as u64;
        Some(((offset / page) as usize, ((end - 1) / page) as usize))
    }

    /// Apply `visit(word index, mask)` to every bitmap word of pages `first..=last`, stopping
    /// when it returns false.
    fn each_mask(first: usize, last: usize, mut visit: impl FnMut(usize, u64) -> bool) {
        for w in first / 64..=last / 64 {
            let lo = if w == first / 64 { first % 64 } else { 0 };
            let hi = if w == last / 64 { last % 64 } else { 63 };
            if !visit(w, mask(lo, hi)) {
                return;
            }
        }
    }

    /// Apply `visit(word, mask)` to every word of pages `first..=last`, stopping when it
    /// returns false.
    fn each_word(&self, first: usize, last: usize, mut visit: impl FnMut(&AtomicU64, u64) -> bool) {
        Self::each_mask(first, last, |w, m| visit(&self.words[w], m));
    }

    /// Why an inline read of `[offset, offset + len)` was refused: the history of the pages it
    /// spans that are not locked. Loads only; called on the refusal path, never on admission.
    pub(crate) fn refusal_cause(&self, offset: u64, len: usize) -> MappedRefusalCause {
        if !self.locking.enabled {
            return MappedRefusalCause::LockDisabled;
        }
        if self.lock_failed.load(Ordering::Relaxed) != 0 {
            return MappedRefusalCause::LockRefused;
        }
        let Some((first, last)) = self.span(offset, len) else {
            return MappedRefusalCause::FirstTouch; // Unreachable: an empty span is admitted.
        };
        let (mut unlocked, mut refused) = (false, false);
        Self::each_mask(first, last, |w, m| {
            let missing = m & !self.words[w].load(Ordering::Relaxed);
            unlocked |= missing & self.ever_locked[w].load(Ordering::Relaxed) != 0;
            refused |= missing & self.refused[w].load(Ordering::Relaxed) != 0;
            true
        });
        let any_locked = self.any_locked.load(Ordering::Relaxed);
        match (unlocked, refused, any_locked) {
            (true, _, _) => MappedRefusalCause::Unlocked,
            (false, true, _) => MappedRefusalCause::RefusedBefore,
            (false, false, false) => MappedRefusalCause::ColdMapping,
            (false, false, true) => MappedRefusalCause::FirstTouch,
        }
    }

    /// Remember that an inline read was refused on the pages of `[offset, offset + len)`.
    /// Relaxed load-then-store, like the access bits: a lost bit only names a later refusal
    /// `first_touch` instead of `refused_before`.
    fn note_refused(&self, offset: u64, len: usize) {
        if let Some((first, last)) = self.span(offset, len) {
            Self::each_mask(first, last, |w, m| {
                let seen = self.refused[w].load(Ordering::Relaxed);
                if seen & m != m {
                    self.refused[w].store(seen | m, Ordering::Relaxed);
                }
                true
            });
        }
    }

    /// Whether every page of `[offset, offset + len)` is locked resident. No syscall.
    ///
    /// The loads are `SeqCst`: with the scope entry's `SeqCst` store and the evictor's `SeqCst`
    /// clear, they are what lets `read_scope::quiesce` see every reader that saw a bit set.
    pub(crate) fn covers(&self, offset: u64, len: usize) -> bool {
        let Some((first, last)) = self.span(offset, len) else {
            return true; // Nothing to touch.
        };
        let mut all = true;
        self.each_word(first, last, |word, m| {
            all = word.load(Ordering::SeqCst) & m == m;
            all
        });
        all
    }

    /// The inline gate: whether `[offset, offset + len)` is locked resident, and if it is, mark
    /// its pages recently used. Loads and at most one relaxed store per word; no syscall.
    pub(crate) fn admit_inline(&self, offset: u64, len: usize) -> bool {
        if !self.covers(offset, len) {
            return false;
        }
        if let Some((first, last)) = self.span(offset, len) {
            for w in first / 64..=last / 64 {
                let lo = if w == first / 64 { first % 64 } else { 0 };
                let hi = if w == last / 64 { last % 64 } else { 63 };
                let m = mask(lo, hi);
                let seen = self.access[w].load(Ordering::Relaxed);
                if seen & m != m {
                    self.access[w].store(seen | m, Ordering::Relaxed);
                }
            }
        }
        true
    }

    fn missing_pages(&self, first: usize, last: usize) -> u64 {
        let mut missing = 0u64;
        self.each_word(first, last, |word, m| {
            missing += u64::from((m & !word.load(Ordering::Acquire)).count_ones());
            true
        });
        missing
    }

    /// After a read on the blocking path touched `[offset, offset + len)` of `mapping`, lock
    /// the pages it spans and mark them. Never call inside a read scope: it takes a lock, makes
    /// a syscall that may fault pages in, and may wait for inline readers to drain.
    ///
    /// When the budget is full, cold locked pages on the same budget are unlocked and the
    /// reservation is tried once more.
    pub(crate) fn lock_after_read(&self, mapping: &[u8], offset: u64, len: usize) {
        debug_assert_eq!(mapping.len() as u64, self.len);
        if self.covers(offset, len) {
            return;
        }
        ferrosa_common::read_scope::assert_may_block("mapped index page lock");
        let Some((first, last)) = self.span(offset, len) else {
            return;
        };
        if !self.locking.enabled {
            record_refusal(PageLockRefusal::Disabled, 0);
            return;
        }
        let page = page_size() as u64;
        for attempt in 0..2 {
            let mut ledger = self.ledger.lock().expect("index page lock ledger poisoned");
            let missing = self.missing_pages(first, last);
            if missing == 0 {
                return; // Another blocking read locked them while this one waited.
            }
            let bytes = missing * page;
            if let Some(reservation) = self.locking.budget.reserve(bytes) {
                if let Err(reason) =
                    self.lock_reserved(mapping, &mut ledger, reservation, first, last)
                {
                    // Counted and edge-logged by `refuse_lock`; the bits stay clear, so
                    // inline reads of these pages keep the hop.
                    debug_assert_ne!(reason, PageLockRefusal::Disabled);
                }
                return;
            }
            // The evictor takes ledgers (this one included), so release it first.
            drop(ledger);
            if attempt == 1 || eviction::evict_for(&self.locking, bytes) == 0 {
                self.refuse_lock(PageLockRefusal::Budget, bytes);
                return;
            }
        }
    }

    fn lock_reserved(
        &self,
        mapping: &[u8],
        ledger: &mut Option<IndexBufferReservation>,
        reservation: IndexBufferReservation,
        first: usize,
        last: usize,
    ) -> Result<u64, PageLockRefusal> {
        let page = page_size();
        let bytes = reservation.bytes();
        let start = first * page;
        let end = ((last + 1) * page).min(mapping.len());
        // SAFETY: `start..end` lies inside `mapping`, a live mapping whose start is page
        // aligned, so the range is valid for mlock; locking already-locked pages is harmless.
        let rc = unsafe { libc::mlock(mapping.as_ptr().add(start).cast(), end - start) };
        if rc != 0 {
            let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            drop(reservation);
            let reason = PageLockRefusal::from_errno(errno);
            self.refuse_lock(reason, bytes);
            return Err(reason);
        }
        match ledger.as_mut() {
            Some(held) => held.absorb(reservation),
            None => *ledger = Some(reservation),
        }
        record_locked(bytes);
        self.lock_failed.store(0, Ordering::Relaxed);
        self.any_locked.store(true, Ordering::Relaxed);
        Self::each_mask(first, last, |w, m| {
            self.ever_locked[w].fetch_or(m, Ordering::Relaxed);
            self.refused[w].fetch_and(!m, Ordering::Relaxed);
            self.words[w].fetch_or(m, Ordering::Release);
            true
        });
        Ok(bytes)
    }

    /// The reader owning this mapping has finished opening it: the pages its own reads (the
    /// footer, the root) locked do not make the generation one that reads have used.
    pub(crate) fn opened(&self) {
        self.any_locked.store(false, Ordering::Relaxed);
    }

    /// Lock every page of `mapping` before any read reaches it, taking only free budget: never
    /// evicts another mapping's pages. Blocking path only: `mlock` faults in pages that are not
    /// resident. Access bits stay clear, so pages no read uses are the first eviction victims.
    pub(crate) fn lock_ahead(&self, mapping: &[u8]) -> LockAhead {
        debug_assert_eq!(mapping.len() as u64, self.len);
        ferrosa_common::read_scope::assert_may_block("mapped index lock ahead");
        if !self.locking.enabled {
            return LockAhead::Disabled;
        }
        let Some((first, last)) = self.span(0, mapping.len()) else {
            return LockAhead::Locked { bytes: 0 };
        };
        let mut ledger = self.ledger.lock().expect("index page lock ledger poisoned");
        let missing = self.missing_pages(first, last);
        if missing == 0 {
            return LockAhead::Locked { bytes: 0 };
        }
        let bytes = missing * page_size() as u64;
        let Some(reservation) = self.locking.budget.reserve(bytes) else {
            return LockAhead::Budget { bytes };
        };
        match self.lock_reserved(mapping, &mut ledger, reservation, first, last) {
            Ok(bytes) => LockAhead::Locked { bytes },
            Err(reason) => LockAhead::Refused(reason),
        }
    }

    /// A lock of this mapping's pages was refused: counted and edge-logged process-wide, and
    /// remembered here so the inline refusals that follow are named `lock_refused`.
    fn refuse_lock(&self, reason: PageLockRefusal, bytes: u64) {
        self.lock_failed
            .store(1 + reason.index() as u8, Ordering::Relaxed);
        record_refusal(reason, bytes);
    }

    /// Bytes this mapping holds locked (and reserved).
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> u64 {
        self.ledger
            .lock()
            .expect("index page lock ledger poisoned")
            .as_ref()
            .map_or(0, IndexBufferReservation::bytes)
    }

    /// Pages eviction has unlocked from this mapping.
    #[cfg(test)]
    pub(crate) fn unlocked_pages(&self) -> u64 {
        self.unlocked_pages.load(Ordering::SeqCst)
    }
}

impl Drop for ResidentPages {
    fn drop(&mut self) {
        let held = self
            .ledger
            .get_mut()
            .map(|ledger| ledger.as_ref().map_or(0, IndexBufferReservation::bytes))
            .unwrap_or_else(|poisoned| {
                poisoned
                    .into_inner()
                    .as_ref()
                    .map_or(0, IndexBufferReservation::bytes)
            });
        LOCKED_BYTES.fetch_sub(held, Ordering::Relaxed);
        // The reservation itself is released when `ledger` drops, after this.
    }
}

#[cfg(test)]
mod eviction_tests;
#[cfg(test)]
mod lock_ahead_tests;
#[cfg(test)]
mod memlock_tests;

/// A demand-paged index mapping with its resident-page bitmap.
///
/// Field order is drop order: the mapping is unmapped (which unlocks its pages) before the
/// bitmap's reservation goes back to the budget, so the budget never under-counts locked bytes.
pub(crate) struct MappedIndex {
    pub(crate) mmap: memmap2::Mmap,
    pub(crate) resident: ResidentPages,
}

impl MappedIndex {
    /// Wrap `mmap` and register it with the evictor, so its cold locked pages can be unlocked
    /// when another mapping on the same budget needs room.
    pub(crate) fn open(mmap: memmap2::Mmap, locking: PageLocking) -> Arc<Self> {
        let resident = ResidentPages::new(mmap.len() as u64, locking);
        let mapped = Arc::new(Self { mmap, resident });
        eviction::register(&mapped);
        mapped
    }

    /// Before touching `[offset, offset + len)`: inside a read scope, refuse unless every
    /// page is locked resident (and mark the pages used). Outside a scope, pass.
    pub(crate) fn admit(&self, offset: u64, len: usize) -> ferrosa_common::Result<()> {
        use ferrosa_common::read_scope;
        if read_scope::active() && !self.resident.admit_inline(offset, len) {
            // The refusal path: the read is handed off anyway. Name the cause when this is
            // the read's first refusal, the one its hand-off is counted under.
            if read_scope::refused().is_none() {
                let cause = self.resident.refusal_cause(offset, len);
                MAPPED_REFUSALS[cause.index()].fetch_add(1, Ordering::Relaxed);
            }
            self.resident.note_refused(offset, len);
            return Err(read_scope::refuse(read_scope::ReadRefusal::IndexMapped));
        }
        Ok(())
    }

    /// Lock the whole mapping ahead of reads (see [`ResidentPages::lock_ahead`]), counted by
    /// outcome. A short budget is logged at debug: it is the designed fallback, and the counter
    /// is what an operator watches.
    pub(crate) fn lock_ahead(&self) -> LockAhead {
        let outcome = self.resident.lock_ahead(&self.mmap);
        LOCK_AHEAD[outcome.index()].fetch_add(1, Ordering::Relaxed);
        if let LockAhead::Budget { bytes } = outcome {
            tracing::debug!(
                bytes,
                "index of a new generation not locked ahead: the free index budget is short"
            );
        }
        outcome
    }

    /// After a read of `[offset, offset + len)`: on the blocking path, lock what it touched.
    pub(crate) fn touched(&self, offset: u64, len: usize) {
        if !ferrosa_common::read_scope::active() {
            self.resident.lock_after_read(&self.mmap, offset, len);
        }
    }
}

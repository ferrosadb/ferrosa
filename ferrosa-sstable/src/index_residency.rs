//! Module: Guarantee that the mapped index pages an inline read uses are resident.
//! Correctness: A page's bit is set only after `mlock` locked it and its bytes were reserved from
//!   the index budget, and it is never cleared while the mapping lives, so a set bit means the
//!   page cannot fault. The reservation is released only after the mapping is unmapped.
//! Last revised: 2026-12-14
//! Last changed: The memlock_limit/permission refusals are tested in a child process with a
//!   lowered RLIMIT_MEMLOCK (`memlock_tests`).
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

use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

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
}

/// How a mapping locks its resident pages: on or off, and the budget the locked bytes come from.
#[derive(Clone)]
pub(crate) struct PageLocking {
    pub(crate) enabled: bool,
    pub(crate) budget: Arc<IndexBufferBudget>,
}

/// One bit per OS page of a mapping: set means locked resident, for the mapping's lifetime.
pub(crate) struct ResidentPages {
    words: Box<[AtomicU64]>,
    len: u64,
    locking: PageLocking,
    /// The bytes locked so far, held from the budget. Taken only on the blocking path.
    ledger: Mutex<Option<IndexBufferReservation>>,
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
        Self {
            words: (0..words).map(|_| AtomicU64::new(0)).collect(),
            len,
            locking,
            ledger: Mutex::new(None),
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

    /// Apply `visit(word, mask)` to every word of pages `first..=last`, stopping when it
    /// returns false.
    fn each_word(&self, first: usize, last: usize, mut visit: impl FnMut(&AtomicU64, u64) -> bool) {
        for w in first / 64..=last / 64 {
            let lo = if w == first / 64 { first % 64 } else { 0 };
            let hi = if w == last / 64 { last % 64 } else { 63 };
            if !visit(&self.words[w], mask(lo, hi)) {
                return;
            }
        }
    }

    /// Whether every page of `[offset, offset + len)` is locked resident. No syscall.
    pub(crate) fn covers(&self, offset: u64, len: usize) -> bool {
        let Some((first, last)) = self.span(offset, len) else {
            return true; // Nothing to touch.
        };
        let mut all = true;
        self.each_word(first, last, |word, m| {
            all = word.load(Ordering::Acquire) & m == m;
            all
        });
        all
    }

    /// After a read on the blocking path touched `[offset, offset + len)` of `mapping`, lock
    /// the pages it spans and mark them. Never call inside a read scope: it takes a lock and
    /// makes a syscall that may fault pages in.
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
        let mut ledger = self.ledger.lock().expect("index page lock ledger poisoned");
        let mut missing = 0u64;
        self.each_word(first, last, |word, m| {
            missing += u64::from((m & !word.load(Ordering::Acquire)).count_ones());
            true
        });
        if missing == 0 {
            return; // Another blocking read locked them while this one waited.
        }
        let page = page_size();
        let bytes = missing * page as u64;
        let Some(reservation) = self.locking.budget.reserve(bytes) else {
            record_refusal(PageLockRefusal::Budget, bytes);
            return;
        };
        let start = first * page;
        let end = ((last + 1) * page).min(mapping.len());
        // SAFETY: `start..end` lies inside `mapping`, a live mapping whose start is page
        // aligned, so the range is valid for mlock; locking already-locked pages is harmless.
        let rc = unsafe { libc::mlock(mapping.as_ptr().add(start).cast(), end - start) };
        if rc != 0 {
            let errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0);
            drop(reservation);
            record_refusal(PageLockRefusal::from_errno(errno), bytes);
            return;
        }
        match ledger.as_mut() {
            Some(held) => held.absorb(reservation),
            None => *ledger = Some(reservation),
        }
        record_locked(bytes);
        self.each_word(first, last, |word, m| {
            word.fetch_or(m, Ordering::Release);
            true
        });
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
    pub(crate) fn new(mmap: memmap2::Mmap, locking: PageLocking) -> Self {
        let resident = ResidentPages::new(mmap.len() as u64, locking);
        Self { mmap, resident }
    }

    /// Before touching `[offset, offset + len)`: inside a read scope, refuse unless every
    /// page is locked resident. Outside a scope, pass.
    pub(crate) fn admit(&self, offset: u64, len: usize) -> ferrosa_common::Result<()> {
        if ferrosa_common::read_scope::active() && !self.resident.covers(offset, len) {
            return Err(ferrosa_common::read_scope::refuse(
                ferrosa_common::read_scope::ReadRefusal::IndexMapped,
            ));
        }
        Ok(())
    }

    /// After a read of `[offset, offset + len)`: on the blocking path, lock what it touched.
    pub(crate) fn touched(&self, offset: u64, len: usize) {
        if !ferrosa_common::read_scope::active() {
            self.resident.lock_after_read(&self.mmap, offset, len);
        }
    }
}

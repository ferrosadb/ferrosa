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

//! Unlock cold locked pages when the index budget is full.
//!
//! Trigger: a page lock refused for budget (`ResidentPages::lock_after_read`). No clock.
//! Choice: CLOCK over every live mapping on the same budget. A locked page whose access bit is
//! set loses the bit and is spared; one whose bit is clear is unlocked. Two passes at most, so a
//! page read since the last pass survives one round.
//!
//! Order, per mapping, and why an inline read can never fault on an unlocked page:
//!
//! 1. Under the mapping's ledger lock (the only place bits change), clear the victims' bits with
//!    a `SeqCst` read-modify-write.
//! 2. `read_scope::quiesce`: wait until every thread that was inside a read scope has left it.
//!    A reader that entered before the clear is waited for; one that enters after it sees the
//!    bit clear and refuses (see `ferrosa_common::read_scope` quiesce notes).
//! 3. Only then `munlock` the victims and give their bytes back to the budget.
//!
//! If the drain times out, the victims are still locked, so their bits are set again and
//! nothing is unlocked: counted in `ferrosa_sstable_index_page_unlock_drain_timeouts_total` and
//! logged on the edges.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, TryLockError, Weak};

use ferrosa_common::read_scope::{quiesce, QuiesceTimeout};

use super::{mask, page_size, MappedIndex, PageLocking, ResidentPages, LOCKED_BYTES};

/// Why locked pages were unlocked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageUnlockReason {
    /// A lock was refused because the shared index budget was full.
    Budget,
}

impl PageUnlockReason {
    /// Every reason, for one counter per reason.
    pub const ALL: [Self; 1] = [Self::Budget];

    /// Stable label for metrics and logs.
    pub fn name(self) -> &'static str {
        match self {
            Self::Budget => "budget",
        }
    }
}

static UNLOCKED_BUDGET: AtomicU64 = AtomicU64::new(0);
static DRAIN_TIMEOUTS: AtomicU64 = AtomicU64::new(0);
static DRAIN_FAILING: AtomicBool = AtomicBool::new(false);

/// Pages unlocked to make room in the budget, by reason.
pub fn page_unlocked_total(reason: PageUnlockReason) -> u64 {
    match reason {
        PageUnlockReason::Budget => UNLOCKED_BUDGET.load(Ordering::Relaxed),
    }
}

/// Unlocks abandoned because an inline reader stayed in its scope past the drain bound.
pub fn page_unlock_drain_timeouts_total() -> u64 {
    DRAIN_TIMEOUTS.load(Ordering::Relaxed)
}

fn record_drain_timeout(timeout: QuiesceTimeout) {
    DRAIN_TIMEOUTS.fetch_add(1, Ordering::Relaxed);
    if !DRAIN_FAILING.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            stragglers = timeout.stragglers,
            waited_ms = timeout.waited.as_millis() as u64,
            "cold mapped index pages were not unlocked: {timeout}, past \
             FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS. The pages stay locked and new \
             locks may be refused for budget. Further timeouts are counted in \
             ferrosa_sstable_index_page_unlock_drain_timeouts_total, not logged"
        );
    }
}

fn record_drain_ok() {
    if DRAIN_FAILING.swap(false, Ordering::Relaxed) {
        tracing::warn!("inline readers drain again; cold mapped index pages are being unlocked");
    }
}

/// Render the unlock metrics (Prometheus text exposition).
pub(super) fn render_prometheus(out: &mut String) {
    out.push_str(
        "# HELP ferrosa_sstable_index_page_unlocked_total Locked mapped index pages unlocked to make room, by reason; their next read hops to a blocking thread and locks them again.\n\
         # TYPE ferrosa_sstable_index_page_unlocked_total counter\n",
    );
    for reason in PageUnlockReason::ALL {
        out.push_str(&format!(
            "ferrosa_sstable_index_page_unlocked_total{{reason=\"{}\"}} {}\n",
            reason.name(),
            page_unlocked_total(reason)
        ));
    }
    out.push_str(
        "# HELP ferrosa_sstable_index_page_unlock_drain_timeouts_total Unlocks of cold mapped index pages abandoned because an inline reader stayed in its read scope past FERROSA_SSTABLE_INDEX_UNLOCK_DRAIN_TIMEOUT_MS.\n\
         # TYPE ferrosa_sstable_index_page_unlock_drain_timeouts_total counter\n",
    );
    out.push_str(&format!(
        "ferrosa_sstable_index_page_unlock_drain_timeouts_total {}\n",
        page_unlock_drain_timeouts_total()
    ));
}

struct Registry {
    mappings: Vec<Weak<MappedIndex>>,
    /// Where the next eviction starts, so successive evictions sweep different mappings first.
    hand: usize,
}

fn registry() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        Mutex::new(Registry {
            mappings: Vec::new(),
            hand: 0,
        })
    })
}

/// One eviction at a time: two evictors would each drain for the other's victims.
static EVICTING: Mutex<()> = Mutex::new(());

/// Make `mapped` a candidate for eviction. Dropped mappings are pruned here, so the registry
/// holds at most the live mappings plus those dropped since the last open.
pub(super) fn register(mapped: &Arc<MappedIndex>) {
    let mut registry = registry().lock().expect("index page registry poisoned");
    registry.mappings.retain(|m| m.strong_count() > 0);
    registry.mappings.push(Arc::downgrade(mapped));
}

/// The live mappings on `locking`'s budget, starting at the clock hand, which moves on by one.
fn candidates(locking: &PageLocking) -> Vec<Arc<MappedIndex>> {
    let mut registry = registry().lock().expect("index page registry poisoned");
    registry.mappings.retain(|m| m.strong_count() > 0);
    let n = registry.mappings.len();
    if n == 0 {
        return Vec::new();
    }
    let start = registry.hand % n;
    registry.hand = start + 1;
    (0..n)
        .filter_map(|i| registry.mappings[(start + i) % n].upgrade())
        .filter(|m| Arc::ptr_eq(&m.resident.locking.budget, &locking.budget))
        .collect()
}

/// Unlock cold locked pages on `locking`'s budget until `bytes` are free or nothing cold is
/// left. Returns the bytes given back. Blocking path only: it waits for inline readers.
pub(super) fn evict_for(locking: &PageLocking, bytes: u64) -> u64 {
    let _one_at_a_time = EVICTING.lock().expect("index page evictor poisoned");
    let mappings = candidates(locking);
    let page = page_size() as u64;
    let want = bytes.div_ceil(page);
    let mut freed = 0u64;
    for _pass in 0..2 {
        for mapped in &mappings {
            if freed >= want {
                return freed * page;
            }
            match mapped
                .resident
                .unlock_cold(&mapped.mmap, want - freed, locking.drain_timeout)
            {
                Ok(pages) => freed += pages,
                Err(timeout) => {
                    record_drain_timeout(timeout);
                    return freed * page;
                }
            }
        }
    }
    freed * page
}

/// Contiguous runs of set bits in `m`, as `(lo, hi)` inclusive.
fn runs(mut m: u64) -> impl Iterator<Item = (usize, usize)> {
    std::iter::from_fn(move || {
        if m == 0 {
            return None;
        }
        let lo = m.trailing_zeros() as usize;
        let hi = lo + (m >> lo).trailing_ones() as usize - 1;
        m &= !mask(lo, hi);
        Some((lo, hi))
    })
}

impl ResidentPages {
    /// Pick up to `want` cold locked pages, clearing the access bit of the warm ones it passes.
    fn pick_cold(&self, want: u64) -> Vec<(usize, u64)> {
        let mut victims = Vec::new();
        let mut taken = 0u64;
        for (w, word) in self.words.iter().enumerate() {
            if taken >= want {
                break;
            }
            // Stable: bits change only under the ledger lock, which the caller holds.
            let locked = word.load(Ordering::Relaxed);
            if locked == 0 {
                continue;
            }
            let accessed = self.access[w].load(Ordering::Relaxed);
            let warm = locked & accessed;
            if warm != 0 {
                self.access[w].fetch_and(!warm, Ordering::Relaxed); // Second chance.
            }
            let mut cold = locked & !accessed;
            let mut take = 0u64;
            while cold != 0 && taken < want {
                let bit = cold.isolate_lowest_one();
                take |= bit;
                cold &= !bit;
                taken += 1;
            }
            if take != 0 {
                victims.push((w, take));
            }
        }
        victims
    }

    /// Unlock up to `want` cold pages of `mapping`: clear their bits, drain inline readers,
    /// then `munlock` and release their bytes. Skips a mapping whose ledger is busy.
    ///
    /// # Errors
    /// The drain timed out; the pages are still locked and their bits are set again.
    fn unlock_cold(
        &self,
        mapping: &[u8],
        want: u64,
        drain_timeout: std::time::Duration,
    ) -> Result<u64, QuiesceTimeout> {
        let mut ledger = match self.ledger.try_lock() {
            Ok(ledger) => ledger,
            Err(TryLockError::WouldBlock) => return Ok(0), // Locking now; not cold.
            Err(TryLockError::Poisoned(_)) => panic!("index page lock ledger poisoned"),
        };
        let victims = self.pick_cold(want);
        if victims.is_empty() {
            return Ok(0);
        }
        for &(w, m) in &victims {
            self.words[w].fetch_and(!m, Ordering::SeqCst);
        }
        if let Err(timeout) = quiesce(drain_timeout) {
            for &(w, m) in &victims {
                // Still locked, so publishing them again is safe.
                self.words[w].fetch_or(m, Ordering::Release);
            }
            return Err(timeout);
        }
        record_drain_ok();
        let page = page_size();
        let mut unlocked = 0u64;
        for &(w, m) in &victims {
            for (lo, hi) in runs(m) {
                let (first, last) = (w * 64 + lo, w * 64 + hi);
                let start = first * page;
                let end = ((last + 1) * page).min(mapping.len());
                // SAFETY: sound because `start..end` lies inside `mapping`, a live mapping (the
                // caller holds its Arc) whose start is page aligned, so the range is valid for
                // munlock; munlock never touches the bytes. No inline reader can use these pages:
                // their bits were cleared and quiesce drained every scope that saw them set.
                let rc = unsafe { libc::munlock(mapping.as_ptr().add(start).cast(), end - start) };
                if rc != 0 {
                    // The pages stay locked and reserved; a later read locks and reserves them
                    // again, so the budget over-counts rather than under-counts.
                    tracing::error!(
                        error = %std::io::Error::last_os_error(),
                        start,
                        end,
                        "munlock of a cold mapped index range failed; its bytes stay reserved"
                    );
                    continue;
                }
                let run = (last - first + 1) as u64;
                // At the munlock itself, so the ordering tests observe the unlock, not a
                // summary written after it.
                #[cfg(test)]
                self.unlocked_pages.fetch_add(run, Ordering::SeqCst);
                unlocked += run;
            }
        }
        let bytes = unlocked * page as u64;
        ledger
            .as_mut()
            .expect("a mapping with locked pages holds a reservation")
            .release(bytes);
        LOCKED_BYTES.fetch_sub(bytes, Ordering::Relaxed);
        UNLOCKED_BUDGET.fetch_add(unlocked, Ordering::Relaxed);
        Ok(unlocked)
    }
}

#[cfg(test)]
mod tests {
    use super::runs;

    #[test]
    fn runs_split_a_mask_into_contiguous_ranges() {
        assert_eq!(runs(0).count(), 0);
        assert_eq!(runs(0b1).collect::<Vec<_>>(), [(0, 0)]);
        assert_eq!(runs(0b0111_0110).collect::<Vec<_>>(), [(1, 2), (4, 6)]);
        assert_eq!(runs(u64::MAX).collect::<Vec<_>>(), [(0, 63)]);
        assert_eq!(runs(1 << 63).collect::<Vec<_>>(), [(63, 63)]);
    }
}

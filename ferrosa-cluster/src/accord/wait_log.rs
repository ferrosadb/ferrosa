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

//! Module: bounded, throttled diagnostics for stalled Accord waits.
//! Correctness: a diagnostic line's size does not grow with the backlog it
//! describes, and one persistent stall logs at most once per interval with the
//! number of reports it stands for.
//! Last revised: 2026-12-16
//! Last changed: New. A 75,000-transaction backlog wrote 6 MB per stalled vote,
//! 270 GB in eleven hours, on a live node (t_243e5110).

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use ferrosa_common::accord::TxnPhase;

/// Entries a diagnostic line names before it switches to a count.
pub(crate) const MAX_LOGGED_ENTRIES: usize = 8;

/// How often one persistent stall may log.
pub(crate) const STALL_LOG_INTERVAL: Duration = Duration::from_secs(30);

/// Formats at most [`MAX_LOGGED_ENTRIES`] items and the number left out.
pub(crate) struct Bounded<'a, T>(pub(crate) &'a [T]);

impl<T: fmt::Debug> fmt::Debug for Bounded<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let shown = &self.0[..self.0.len().min(MAX_LOGGED_ENTRIES)];
        f.debug_list().entries(shown).finish()?;
        match self.0.len() - shown.len() {
            0 => Ok(()),
            more => write!(f, " (+{more} more)"),
        }
    }
}

/// A transaction's phase on this replica, or that it never registered here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum TxnPhaseName {
    /// This replica holds no state for the transaction.
    Absent,
    /// PreAccepted.
    PreAccepted,
    /// Accepted.
    Accepted,
    /// Committed but not applied.
    Committed,
    /// Applied.
    Applied,
}

impl From<TxnPhase> for TxnPhaseName {
    fn from(phase: TxnPhase) -> Self {
        match phase {
            TxnPhase::PreAccepted => Self::PreAccepted,
            TxnPhase::Accepted => Self::Accepted,
            TxnPhase::Committed => Self::Committed,
            TxnPhase::Applied => Self::Applied,
        }
    }
}

/// One conflicting transaction a read is waiting on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct PendingConflict {
    /// Proposed timestamp (`t0`) of the transaction.
    pub t0: u64,
    /// Node that coordinated it.
    pub node: u64,
    /// Protocol phase on this replica.
    pub phase: TxnPhaseName,
    /// Size of its own dependency set.
    pub deps: usize,
    /// Agreed timestamp, or 0 when this replica never registered it.
    pub agreed_t: u64,
}

/// A bounded description of the transactions a read is waiting on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PendingConflicts {
    /// How many transactions are pending.
    pub total: usize,
    /// How many are in each phase.
    pub by_phase: std::collections::BTreeMap<TxnPhaseName, usize>,
    /// The oldest few by `t0`: what a stuck backlog is queued behind.
    pub oldest: Vec<PendingConflict>,
}

impl PendingConflicts {
    /// Summarize `conflicts`, holding no more than [`MAX_LOGGED_ENTRIES`] of them.
    pub(crate) fn summarize(conflicts: impl Iterator<Item = PendingConflict>) -> Self {
        let mut summary = Self::default();
        for conflict in conflicts {
            summary.total += 1;
            *summary.by_phase.entry(conflict.phase).or_default() += 1;
            let at = summary.oldest.partition_point(|kept| *kept < conflict);
            if at < MAX_LOGGED_ENTRIES {
                if summary.oldest.len() == MAX_LOGGED_ENTRIES {
                    summary.oldest.pop();
                }
                summary.oldest.insert(at, conflict);
            }
        }
        summary
    }
}

/// Lets one report through per interval and counts the ones it held back.
///
/// A stalled dependency is re-reported by every read and Apply that meets it, so
/// the first report and a periodic count say everything the repeats would.
#[derive(Debug)]
pub(crate) struct LogThrottle {
    interval: Duration,
    started: Instant,
    next_allowed_ms: AtomicU64,
    suppressed: AtomicU64,
}

impl LogThrottle {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            interval,
            started: Instant::now(),
            next_allowed_ms: AtomicU64::new(0),
            suppressed: AtomicU64::new(0),
        }
    }

    /// `Some(reports held back since the last one)` when the caller may log.
    pub(crate) fn permit(&self) -> Option<u64> {
        self.permit_at(self.started.elapsed())
    }

    fn permit_at(&self, elapsed: Duration) -> Option<u64> {
        let now = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let next = self.next_allowed_ms.load(Ordering::Acquire);
        let interval = u64::try_from(self.interval.as_millis()).unwrap_or(u64::MAX);
        // One winner per interval: a caller that loses the exchange lost it to
        // another report of the same stall.
        let won = now >= next
            && self
                .next_allowed_ms
                .compare_exchange(
                    next,
                    now.saturating_add(interval),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok();
        if won {
            Some(self.suppressed.swap(0, Ordering::AcqRel))
        } else {
            self.suppressed.fetch_add(1, Ordering::AcqRel);
            None
        }
    }
}

/// The throttles one replica's stalled-wait diagnostics share.
#[derive(Debug)]
pub(crate) struct WaitLogThrottles {
    pub(crate) read_stall: LogThrottle,
    pub(crate) apply_timeout: LogThrottle,
}

impl Default for WaitLogThrottles {
    fn default() -> Self {
        Self {
            read_stall: LogThrottle::new(STALL_LOG_INTERVAL),
            apply_timeout: LogThrottle::new(STALL_LOG_INTERVAL),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conflict(t0: u64) -> PendingConflict {
        PendingConflict {
            t0,
            node: 1,
            phase: TxnPhaseName::Committed,
            deps: 30,
            agreed_t: t0,
        }
    }

    #[test]
    fn a_huge_backlog_formats_as_small_as_a_modest_one() {
        // Descending, so keeping the oldest needs real selection.
        let huge = PendingConflicts::summarize((0..75_000).rev().map(conflict));
        assert_eq!(huge.total, 75_000);
        assert_eq!(huge.by_phase[&TxnPhaseName::Committed], 75_000);
        let t0s: Vec<u64> = huge.oldest.iter().map(|c| c.t0).collect();
        assert_eq!(t0s, (0..MAX_LOGGED_ENTRIES as u64).collect::<Vec<_>>());
        let line = format!("{huge:?}");
        assert!(line.len() < 2_000, "{} bytes: {line}", line.len());
    }

    #[test]
    fn bounded_names_the_first_entries_and_counts_the_rest() {
        assert_eq!(format!("{:?}", Bounded(&[1, 2])), "[1, 2]");
        let many: Vec<u32> = (0..100).collect();
        assert_eq!(
            format!("{:?}", Bounded(&many)),
            "[0, 1, 2, 3, 4, 5, 6, 7] (+92 more)"
        );
    }

    #[test]
    fn a_persistent_stall_logs_once_per_interval_and_counts_the_rest() {
        let throttle = LogThrottle::new(Duration::from_secs(30));
        assert_eq!(throttle.permit_at(Duration::ZERO), Some(0), "first is loud");
        for second in 1..30 {
            assert_eq!(throttle.permit_at(Duration::from_secs(second)), None);
        }
        assert_eq!(throttle.permit_at(Duration::from_secs(30)), Some(29));
        assert_eq!(throttle.permit_at(Duration::from_secs(60)), Some(0));
    }
}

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

//! Per-row timestamp watermarks: the timestamp cache that lets a CQL
//! transaction validate its reads against the data beside plain writes
//! (ADR-025, FMEA CL-90, proof `Ferrosa.Accord.CommitValidation`).
//!
//! A transaction reads a row at its snapshot `ts_s` and commits at `ts_c`.
//! At COMMIT it refuses when a read row's newest stored write is newer than
//! `ts_s` (the data check). That check alone misses a plain write that was
//! stamped early and lands late: it was invisible to the read, its stamp
//! passes the check, and timestamp order puts it before the transaction
//! (`lateWrite_not_serializable` in the proof). So:
//!
//! - a transactional read raises its row's watermark to `ts_s` before it reads
//!   (`ReadReg`);
//! - a commit raises the watermark of every row it read or writes to `ts_c`
//!   before it checks the data (`ValReg`);
//! - a plain write whose timestamp is at or below its row's watermark is
//!   refused before it reaches the commit log ([`RowWatermarks::admit`]).
//!
//! The write and the watermark race. Each bucket also counts writes between
//! admission and the memtable insert. A raiser that finds that count non-zero
//! after raising cannot prove the in-flight write saw the new watermark, and
//! reports [`Raised::Ambiguous`]; the caller refuses (fail closed). Raising
//! before reading the count, and counting before reading the watermark, both
//! with `SeqCst`, is what makes one of the two sides see the other.
//!
//! Rows hash into a fixed number of buckets per table, so memory is fixed per
//! registered table and nothing grows with traffic. A collision only makes a
//! watermark higher than its row needs: a spurious, retryable refusal, never a
//! missed one. Watermarks are not persisted: after a restart every one is
//! absent. A table carrying the "transactional table" advisory (ADR-025
//! point 10) gets a table-wide FLOOR instead, raised to the clock when the
//! table is registered (at boot, or when this node applies the advisory): a
//! write stamped at or below it is refused, so no write stamped before the
//! restart or before the advisory can land under a commit made before it
//! ([`RowWatermarks::raise_floor`]).

use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};
use std::sync::Arc;

/// Buckets per table. Fixed: 1024 × 12 bytes per registered table.
const BUCKETS: usize = 1024;

/// One bucket's watermark: absent until a transaction raises it.
///
/// Read only through [`Mark::get`], which returns `None` for a bucket no
/// transaction raised. An absent mark holds nothing back: a row no transaction
/// touched admits every stamp, `i64::MIN` included (legacy tombstones carry
/// it). There is no atomic `Option<i64>`, so absence is stored as the one raw
/// value a raise can never write: [`Mark::raise`] lifts a raise to `i64::MIN`
/// to `i64::MIN + 1`, which refuses a write stamped `i64::MIN` exactly as a
/// mark at `i64::MIN` would (and `i64::MIN + 1` as well: a spurious,
/// retryable refusal, never a missed one).
struct Mark(AtomicI64);

impl Mark {
    const ABSENT_RAW: i64 = i64::MIN;

    fn absent() -> Self {
        Self(AtomicI64::new(Self::ABSENT_RAW))
    }

    fn get(&self) -> Option<i64> {
        let raw = self.0.load(Ordering::SeqCst);
        (raw != Self::ABSENT_RAW).then_some(raw)
    }

    fn raise(&self, to: i64) {
        self.0
            .fetch_max(to.max(Self::ABSENT_RAW + 1), Ordering::SeqCst);
    }
}

/// What raising a watermark proved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Raised {
    /// No write was between admission and its memtable insert: every later
    /// write to the row is held to the raised watermark.
    Proven,
    /// A write was in flight; it may have been admitted against the old
    /// watermark. The caller must not rely on the row.
    Ambiguous,
}

/// One table's row watermarks, in cell-timestamp units (microseconds).
pub struct RowWatermarks {
    marks: Box<[Mark]>,
    in_flight: Box<[AtomicU32]>,
    /// A table-wide watermark under every row's (absent until raised).
    floor: Mark,
}

impl Default for RowWatermarks {
    fn default() -> Self {
        Self {
            marks: (0..BUCKETS).map(|_| Mark::absent()).collect(),
            in_flight: (0..BUCKETS).map(|_| AtomicU32::new(0)).collect(),
            floor: Mark::absent(),
        }
    }
}

/// Holds a row's in-flight count from admission until the memtable insert is
/// done (or failed). Dropping it ends the write.
pub struct Admitted {
    table: Arc<RowWatermarks>,
    bucket: usize,
}

impl Drop for Admitted {
    fn drop(&mut self) {
        let prior = self.table.in_flight[self.bucket].fetch_sub(1, Ordering::SeqCst);
        debug_assert!(prior > 0, "row watermark in-flight count underflow");
    }
}

/// A plain write refused because a transaction read or committed its row at a
/// timestamp at or after the write's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleWrite {
    /// The refused write's timestamp.
    pub timestamp: i64,
    /// The row's watermark.
    pub watermark: i64,
}

fn bucket(key: &[u8]) -> usize {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.hash(&mut hasher);
    // Modulo of a u64 by a small constant fits in usize on every target.
    usize::try_from(hasher.finish() % BUCKETS as u64).unwrap_or(0)
}

impl RowWatermarks {
    /// Admit a plain write of `key` stamped `timestamp`, or refuse it when the
    /// row's watermark is at or above the stamp. Hold the returned guard until
    /// the memtable insert has finished.
    pub fn admit(self: &Arc<Self>, key: &[u8], timestamp: i64) -> Result<Admitted, StaleWrite> {
        let b = bucket(key);
        self.in_flight[b].fetch_add(1, Ordering::SeqCst);
        let guard = Admitted {
            table: Arc::clone(self),
            bucket: b,
        };
        let held_to = match (self.marks[b].get(), self.floor.get()) {
            (Some(mark), Some(floor)) => Some(mark.max(floor)),
            (mark, floor) => mark.or(floor),
        };
        match held_to {
            Some(watermark) if timestamp <= watermark => Err(StaleWrite {
                timestamp,
                watermark,
            }),
            _ => Ok(guard),
        }
    }

    /// Raise `key`'s watermark to at least `to`, then report whether any write
    /// was in flight on its bucket.
    pub fn raise(&self, key: &[u8], to: i64) -> Raised {
        let b = bucket(key);
        self.marks[b].raise(to);
        if self.in_flight[b].load(Ordering::SeqCst) == 0 {
            Raised::Proven
        } else {
            Raised::Ambiguous
        }
    }

    /// Raise every row's watermark to at least `to` at once: the restart and
    /// advisory floor (ADR-025 point 10). A write already in flight was
    /// admitted against the old floor; the floor only protects writes
    /// admitted after it, which is all a boot-time or apply-time floor needs
    /// (nothing in flight predates the engine's own registration of the
    /// table at boot, and an advisory's fence waits out the rest).
    pub fn raise_floor(&self, to: i64) {
        self.floor.raise(to);
    }

    /// The table-wide floor, `None` when none was raised (inspection and tests).
    pub fn floor(&self) -> Option<i64> {
        self.floor.get()
    }

    /// The watermark `key` is currently held to, `None` when no transaction
    /// raised it (inspection and tests).
    pub fn watermark(&self, key: &[u8]) -> Option<i64> {
        self.marks[bucket(key)].get()
    }
}

/// Visit every last-write-wins timestamp a row carries: its cells, its
/// primary-key liveness and its deletion marker (the stamps a transaction's
/// apply re-stamps to its commit timestamp).
pub fn visit_row_timestamps(row: &ferrosa_sstable::types::Row, see: &mut impl FnMut(i64)) {
    for (_, cell) in &row.cells {
        see(cell.timestamp);
    }
    if row.primary_key_liveness.has_timestamp() {
        see(row.primary_key_liveness.timestamp);
    }
    if !row.deletion.is_live() {
        see(row.deletion.marked_for_delete_at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_at_or_below_the_watermark_is_refused_and_above_it_admitted() {
        let w = Arc::new(RowWatermarks::default());
        assert!(w.admit(b"k", 5).is_ok(), "no watermark yet");
        assert_eq!(w.raise(b"k", 10), Raised::Proven);
        assert_eq!(
            w.admit(b"k", 10).err(),
            Some(StaleWrite {
                timestamp: 10,
                watermark: 10
            })
        );
        assert!(w.admit(b"k", 9).is_err(), "a backdated stamp is refused");
        assert!(w.admit(b"k", 11).is_ok());
    }

    #[test]
    fn a_raise_never_lowers_a_watermark() {
        let w = Arc::new(RowWatermarks::default());
        w.raise(b"k", 10);
        w.raise(b"k", 3);
        assert_eq!(w.watermark(b"k"), Some(10));
    }

    #[test]
    fn a_raise_during_an_admitted_write_is_ambiguous_until_it_ends() {
        let w = Arc::new(RowWatermarks::default());
        let admitted = w.admit(b"k", 5).expect("admitted before the raise");
        assert_eq!(
            w.raise(b"k", 10),
            Raised::Ambiguous,
            "the in-flight write was admitted against the old watermark"
        );
        drop(admitted);
        assert_eq!(w.raise(b"k", 10), Raised::Proven);
    }

    /// A row no transaction touched holds no write back, whatever its stamp:
    /// legacy data carries `i64::MIN` tombstones (legacy_ns_compat_tests).
    #[test]
    fn an_untouched_row_admits_every_timestamp_even_the_minimum() {
        let w = Arc::new(RowWatermarks::default());
        assert_eq!(w.watermark(b"k"), None);
        assert!(w.admit(b"k", i64::MIN).is_ok());
    }

    #[test]
    fn a_raise_to_the_minimum_still_holds_a_write_stamped_at_it() {
        let w = Arc::new(RowWatermarks::default());
        assert_eq!(w.raise(b"k", i64::MIN), Raised::Proven);
        assert!(w.admit(b"k", i64::MIN).is_err());
        assert!(w.admit(b"k", i64::MIN + 2).is_ok());
    }

    #[test]
    fn a_floor_holds_every_row_below_it_and_a_row_mark_still_counts() {
        let w = Arc::new(RowWatermarks::default());
        w.raise_floor(100);
        assert!(w.admit(b"k", 100).is_err(), "at the floor");
        assert!(w.admit(b"other", 50).is_err(), "below the floor, any row");
        assert!(w.admit(b"k", 101).is_ok());
        w.raise(b"k", 200);
        assert!(
            w.admit(b"k", 150).is_err(),
            "the row mark is above the floor"
        );
        assert!(
            w.admit(b"other", 150).is_ok(),
            "another row is held to the floor only"
        );
        w.raise_floor(10);
        assert_eq!(w.floor(), Some(100), "a floor never lowers");
    }

    #[test]
    fn a_refused_write_does_not_stay_in_flight() {
        let w = Arc::new(RowWatermarks::default());
        w.raise(b"k", 10);
        assert!(w.admit(b"k", 1).is_err());
        assert_eq!(w.raise(b"k", 10), Raised::Proven);
    }
}

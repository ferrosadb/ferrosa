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

//! Wait until every resident-only read that might have seen a value has finished.
//!
//! Quiescent-state-based reclamation over the read scope. Each thread owns a slot holding a
//! sequence number: odd while the thread is inside a scope, even outside. Entering and leaving
//! a scope is one store each to the thread's own slot, which no other thread writes, so it is
//! uncontended.
//!
//! [`quiesce`] is for a writer that wants to take something away from inline readers (a mapped
//! page it is about to unlock). The writer first unpublishes it (clears the bit the inline
//! path checks), then calls [`quiesce`], which waits until every thread that was inside a scope
//! at that moment has left it. After that no inline reader can still be using what was
//! unpublished:
//!
//! - The scope entry is a `SeqCst` store to the slot, and the inline path's check is a `SeqCst`
//!   load. The writer's unpublish is a `SeqCst` read-modify-write, and [`quiesce`] reads the
//!   slots with `SeqCst` loads. All four are in one total order, so of a reader's entry and the
//!   writer's unpublish, one comes first. If the entry comes first, the writer's snapshot sees
//!   the slot odd and waits for it. If the unpublish comes first, the reader's check sees it
//!   cleared and the reader refuses. (The Dekker pattern: neither side can miss both.)
//! - The scope exit is a `Release` store, and the wait reads it with `SeqCst` (which acquires),
//!   so everything the reader did inside the scope happens before the writer goes on.
//!
//! The wait is bounded. A scope on a runtime worker is bounded by its read budget, and every
//! scope refuses I/O, so a scope that does not end within the timeout is a bug or a stall.
//! [`quiesce`] then returns [`QuiesceTimeout`] and the caller must keep what it unpublished
//! (re-publish it) instead of reclaiming it.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// One thread's scope sequence: odd inside a scope, even outside. Padded to its own cache line
/// so the owner's stores never contend with another thread's.
#[repr(align(128))]
struct Slot {
    seq: AtomicU64,
    /// Set when the thread exits; the registry drops dead slots.
    dead: AtomicBool,
}

fn registry() -> &'static Mutex<Vec<Arc<Slot>>> {
    static SLOTS: OnceLock<Mutex<Vec<Arc<Slot>>>> = OnceLock::new();
    SLOTS.get_or_init(|| Mutex::new(Vec::new()))
}

/// The thread's handle on its slot; marks it dead when the thread exits.
struct Handle(Arc<Slot>);

impl Handle {
    fn register() -> Self {
        let slot = Arc::new(Slot {
            seq: AtomicU64::new(0),
            dead: AtomicBool::new(false),
        });
        let mut slots = registry()
            .lock()
            .expect("read scope slot registry poisoned");
        slots.retain(|s| !s.dead.load(Ordering::Relaxed));
        slots.push(Arc::clone(&slot));
        Self(slot)
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.0.dead.store(true, Ordering::Relaxed);
    }
}

thread_local! {
    static HANDLE: Handle = Handle::register();
}

/// Mark this thread inside a scope. Called by the outermost scope entry only.
pub(super) fn mark_entered() {
    HANDLE.with(|handle| {
        let seq = handle.0.seq.load(Ordering::Relaxed);
        debug_assert!(seq % 2 == 0, "scope entered twice without leaving");
        handle.0.seq.store(seq + 1, Ordering::SeqCst);
    });
}

/// Mark this thread outside any scope. Called by the outermost scope exit only, including on
/// a panic.
pub(super) fn mark_left() {
    HANDLE.with(|handle| {
        let seq = handle.0.seq.load(Ordering::Relaxed);
        debug_assert!(seq % 2 == 1, "scope left without entering");
        handle.0.seq.store(seq + 1, Ordering::Release);
    });
}

/// Some thread stayed inside its read scope past the timeout.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuiesceTimeout {
    /// Threads still inside the scope they were in when the wait began.
    pub stragglers: usize,
    /// How long the wait lasted.
    pub waited: Duration,
}

impl std::fmt::Display for QuiesceTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} thread(s) stayed inside a resident-only read scope for {:?}",
            self.stragglers, self.waited
        )
    }
}

/// Wait until every thread that is inside a read scope now has left that scope, or until
/// `timeout`. Scopes entered after this call starts are not waited for.
///
/// Call it after unpublishing what the readers must stop using; see the module notes for why
/// that order is what makes the wait sufficient.
///
/// # Errors
/// [`QuiesceTimeout`] when a thread is still in the same scope after `timeout`. The caller must
/// not reclaim what it unpublished.
///
/// # Panics
/// When called inside a read scope: the caller would wait for itself.
pub fn quiesce(timeout: Duration) -> Result<(), QuiesceTimeout> {
    assert!(
        !super::active(),
        "read_scope::quiesce called inside a resident-only read scope; it would wait for itself"
    );
    let started = Instant::now();
    let mut pending: Vec<(Arc<Slot>, u64)> = {
        let slots = registry()
            .lock()
            .expect("read scope slot registry poisoned");
        slots
            .iter()
            .filter_map(|slot| {
                let seq = slot.seq.load(Ordering::SeqCst);
                (seq % 2 == 1).then(|| (Arc::clone(slot), seq))
            })
            .collect()
    };
    let mut spins = 0u32;
    while !pending.is_empty() {
        pending.retain(|(slot, seq)| slot.seq.load(Ordering::SeqCst) == *seq);
        if pending.is_empty() {
            break;
        }
        let waited = started.elapsed();
        if waited >= timeout {
            return Err(QuiesceTimeout {
                stragglers: pending.len(),
                waited,
            });
        }
        spins = spins.saturating_add(1);
        if spins < 64 {
            std::hint::spin_loop();
        } else if spins < 1024 {
            std::thread::yield_now();
        } else {
            std::thread::sleep(Duration::from_micros(50));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::{resident_only, ReadBudget};
    use super::*;
    use std::sync::mpsc;

    /// `quiesce` waits for every thread in a scope, and these tests park readers in one on
    /// purpose, so they run one at a time.
    fn serial() -> std::sync::MutexGuard<'static, ()> {
        static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
        SERIAL
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Start a thread that enters a scope, says so, and stays until told to leave.
    fn reader_in_scope() -> (mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (leave_tx, leave_rx) = mpsc::channel::<()>();
        let reader = std::thread::spawn(move || {
            let ((), _) = resident_only(ReadBudget::default(), || {
                entered_tx.send(()).expect("signal entry");
                leave_rx.recv().expect("wait for leave");
            });
        });
        entered_rx.recv().expect("reader entered");
        (leave_tx, reader)
    }

    #[test]
    fn quiesce_with_no_reader_in_a_scope_returns_at_once() {
        let _serial = serial();
        quiesce(Duration::from_secs(5)).expect("nothing to wait for");
    }

    #[test]
    fn quiesce_waits_for_a_reader_already_in_a_scope_to_leave() {
        let _serial = serial();
        let (leave, reader) = reader_in_scope();
        let (done_tx, done_rx) = mpsc::channel();
        let waiter = std::thread::spawn(move || {
            let outcome = quiesce(Duration::from_secs(30));
            done_tx.send(outcome).expect("report");
        });
        assert!(
            done_rx.recv_timeout(Duration::from_millis(300)).is_err(),
            "quiesce returned while a reader was still inside its scope"
        );
        leave.send(()).expect("release reader");
        let outcome = done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("quiesce returns once the reader left");
        assert_eq!(outcome, Ok(()));
        reader.join().expect("reader");
        waiter.join().expect("waiter");
    }

    #[test]
    fn quiesce_gives_up_after_its_timeout_and_counts_the_stragglers() {
        let _serial = serial();
        let (leave, reader) = reader_in_scope();
        let err = quiesce(Duration::from_millis(50)).expect_err("a reader never left");
        assert!(err.stragglers >= 1, "{err}");
        assert!(err.waited >= Duration::from_millis(50));
        leave.send(()).expect("release reader");
        reader.join().expect("reader");
    }

    #[test]
    fn quiesce_inside_a_scope_fails_loud() {
        let _serial = serial();
        let outcome = std::panic::catch_unwind(|| {
            resident_only(ReadBudget::default(), || quiesce(Duration::from_millis(1)))
        });
        assert!(
            outcome.is_err(),
            "quiesce inside a scope would wait for itself"
        );
    }

    #[test]
    fn a_reader_that_panics_inside_its_scope_does_not_hold_up_quiesce() {
        let _serial = serial();
        // Synchronise on the reader leaving its scope, not on a wall-clock guess: the panic
        // hook runs (and prints a backtrace whenever RUST_BACKTRACE is set) before unwinding
        // reaches the scope guard, so "panicked" and "left the scope" are different moments.
        let (left_tx, left_rx) = mpsc::channel::<()>();
        let (leave_tx, leave_rx) = mpsc::channel::<()>();
        let reader = std::thread::spawn(move || {
            let outcome = std::panic::catch_unwind(|| {
                resident_only(ReadBudget::default(), || panic!("controlled panic"))
            });
            assert!(outcome.is_err());
            // Stay alive after the scope was left: the slot must already read "outside".
            left_tx.send(()).expect("signal the scope was left");
            leave_rx.recv().expect("wait for leave");
        });
        left_rx.recv().expect("the panicked scope was left");
        // Returns with the thread that panicked still running, i.e. without waiting for it.
        quiesce(Duration::from_millis(200)).expect("the panicked scope was left");
        leave_tx.send(()).expect("release reader");
        reader.join().expect("reader");
    }
}

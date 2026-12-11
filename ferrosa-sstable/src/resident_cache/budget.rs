//! Atomic native-byte reservations; retained ownership remains charged.
//! Correctness: checked admission never exceeds capacity; final drop releases.
//! Last revised: 2026-12-06.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

pub(super) struct Budget {
    pub(super) capacity: u64,
    pub(super) used: AtomicU64,
}

pub(super) struct Reservation {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Budget {
    pub(super) fn new(capacity: u64) -> Arc<Self> {
        Arc::new(Self {
            capacity,
            used: AtomicU64::new(0),
        })
    }

    pub(super) fn reserve(self: &Arc<Self>, bytes: u64) -> Option<Reservation> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= self.capacity)
            })
            .ok()?;
        Some(Reservation {
            budget: Arc::clone(self),
            bytes,
        })
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::Release);
    }
}

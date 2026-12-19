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

//! Process-local point-in-time leases.
// A lease owns encoded metadata and an immutable document file. Its random ID is valid only on
// this process for one principal, admission epoch and Raft term. Retained
// bytes remain charged until the final reader releases the view.
use super::*;
use arc_swap::ArcSwapOption;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

const SLOTS: usize = 32;
const DEFAULT_MAX_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_MAX_AGE: Duration = Duration::from_secs(300);

#[derive(Clone, Copy, Debug)]
pub(super) struct Scope<'a> {
    pub role: &'a str,
    pub epoch: u64,
    pub term: u64,
}

pub(super) struct View {
    pub name: Arc<str>,
    pub data: Box<[u8]>,
    pub reader: Option<Arc<scan::Reader>>,
    id: Uuid,
    role: Box<str>,
    epoch: u64,
    term: u64,
    deadline: AtomicU64,
    absolute: u64,
    charge: usize,
    retained: Arc<AtomicUsize>,
}

impl Drop for View {
    fn drop(&mut self) {
        self.retained.fetch_sub(self.charge, Ordering::AcqRel);
    }
}

pub(super) struct Registry {
    slots: [ArcSwapOption<View>; SLOTS],
    retained: Arc<AtomicUsize>,
    max_views: usize,
    max_bytes: usize,
    max_age: Duration,
    origin: Instant,
}

impl Default for Registry {
    fn default() -> Self {
        Self::build(SLOTS, DEFAULT_MAX_BYTES, DEFAULT_MAX_AGE)
    }
}

impl Registry {
    #[cfg(test)]
    pub(super) fn with_limits(
        max_views: usize,
        max_bytes: usize,
        max_age: Duration,
    ) -> Result<Self> {
        if max_views == 0 || max_views > SLOTS {
            return Err(error(500, "invalid_limit", "max_views must be 1..=32"));
        }
        if max_age.is_zero() {
            return Err(error(500, "invalid_limit", "max_age must be non-zero"));
        }
        Ok(Self::build(max_views, max_bytes, max_age))
    }

    fn build(max_views: usize, max_bytes: usize, max_age: Duration) -> Self {
        Self {
            slots: std::array::from_fn(|_| ArcSwapOption::<View>::empty()),
            // Readers can outlive the listener and release their charge on last drop.
            retained: Arc::new(AtomicUsize::new(0)),
            max_views,
            max_bytes,
            max_age,
            origin: Instant::now(),
        }
    }

    #[cfg(test)]
    pub(super) fn open(
        &self,
        scope: Scope<'_>,
        name: Arc<str>,
        data: Box<[u8]>,
        ttl: Duration,
    ) -> Result<Uuid> {
        self.open_snapshot(scope, name, data, None, ttl)
    }
    pub(super) fn open_snapshot(
        &self,
        scope: Scope<'_>,
        name: Arc<str>,
        data: Box<[u8]>,
        reader: Option<Arc<scan::Reader>>,
        ttl: Duration,
    ) -> Result<Uuid> {
        let now = self.now();
        self.sweep(now);
        let charge = data.len();
        if !self.reserve(charge) {
            return Err(error(429, "capacity", "retained bytes limit"));
        }
        let id = Uuid::new_v4();
        let abs = now.saturating_add(Self::nanos(self.max_age));
        let deadline = now.saturating_add(Self::nanos(ttl)).min(abs);
        // The request role cannot outlive its request. Store one owner per lease.
        let role = Box::from(scope.role);
        // A concurrent close can remove the slot while readers still own the image.
        let view = Arc::new(View {
            id,
            name,
            data,
            reader,
            role,
            epoch: scope.epoch,
            term: scope.term,
            deadline: AtomicU64::new(deadline),
            absolute: abs,
            charge,
            retained: Arc::clone(&self.retained),
        });
        let empty: Option<Arc<View>> = None;
        for slot in &self.slots[..self.max_views] {
            if slot.load_full().is_some() {
                continue;
            }
            let old = slot.compare_and_swap(&empty, Some(Arc::clone(&view)));
            if old.is_none() {
                return Ok(id);
            }
        }
        Err(error(429, "capacity", "view limit"))
    }

    pub(super) fn get(
        &self,
        id: Uuid,
        scope: Scope<'_>,
        ttl: Option<Duration>,
    ) -> Result<Arc<View>> {
        let now = self.now();
        self.sweep(now);
        for slot in &self.slots[..self.max_views] {
            let view = match slot.load_full() {
                Some(v) => v,
                None => continue,
            };
            if view.id != id {
                continue;
            }
            if now >= view.deadline.load(Ordering::Acquire) {
                let _ = Self::cas_remove(slot, view);
                return Err(error(
                    404,
                    "search_context_missing_exception",
                    "view expired",
                ));
            }
            if view.role.as_ref() != scope.role
                || view.epoch != scope.epoch
                || view.term != scope.term
            {
                return Err(error(
                    404,
                    "search_context_missing_exception",
                    "view not found",
                ));
            }
            if let Some(ttl) = ttl {
                let target = now.saturating_add(Self::nanos(ttl)).min(view.absolute);
                if view
                    .deadline
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
                        (old > now).then_some(target)
                    })
                    .is_err()
                {
                    return Err(error(
                        404,
                        "search_context_missing_exception",
                        "view expired",
                    ));
                }
            }
            return Ok(view);
        }
        Err(error(
            404,
            "search_context_missing_exception",
            "view not found",
        ))
    }

    pub(super) fn close(&self, id: Uuid, scope: Scope<'_>) -> bool {
        let now = self.now();
        for slot in &self.slots[..self.max_views] {
            let view = match slot.load_full() {
                Some(v) => v,
                None => continue,
            };
            if view.id != id {
                continue;
            }
            if now >= view.deadline.load(Ordering::Acquire) {
                let _ = Self::cas_remove(slot, view);
                return false;
            }
            if view.role.as_ref() != scope.role
                || view.epoch != scope.epoch
                || view.term != scope.term
            {
                return false;
            }
            return Self::cas_remove(slot, view);
        }
        false
    }

    fn sweep(&self, now: u64) {
        for slot in &self.slots[..self.max_views] {
            let view = match slot.load_full() {
                Some(v) => v,
                None => continue,
            };
            // Claim expiry before clearing the slot. A concurrent renewal must win or lose atomically.
            if view
                .deadline
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
                    (old <= now).then_some(0)
                })
                .is_ok()
            {
                Self::cas_remove(slot, view);
            }
        }
    }

    fn cas_remove(slot: &ArcSwapOption<View>, expected: Arc<View>) -> bool {
        // The held Arc prevents address reuse until the comparison completes.
        let old = slot.compare_and_swap(&expected, None);
        old.as_ref()
            .is_some_and(|actual| Arc::ptr_eq(actual, &expected))
    }

    fn reserve(&self, bytes: usize) -> bool {
        self.retained
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|&total| total <= self.max_bytes)
            })
            .is_ok()
    }

    fn now(&self) -> u64 {
        Self::nanos(self.origin.elapsed())
    }
    fn nanos(d: Duration) -> u64 {
        u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    fn sc(role: &str, epoch: u64, term: u64) -> Scope<'_> {
        Scope { role, epoch, term }
    }
    fn open_ok(reg: &Registry, s: Scope<'_>, name: &str, data: Vec<u8>, ttl: Duration) -> Uuid {
        reg.open(s, Arc::from(name), data.into_boxed_slice(), ttl)
            .expect("open")
    }
    fn status<T>(result: Result<T>) -> u16 {
        result.err().expect("expected failure").0
    }

    #[test]
    fn concurrent_admission_respects_retained_payload_limit() {
        let registry = Registry::with_limits(32, 16, Duration::from_secs(300)).unwrap();
        let scope = sc("alpha", 1, 1);
        std::thread::scope(|threads| {
            let registry = &registry;
            let tasks: Vec<_> = (0..32)
                .map(|_| {
                    threads.spawn(move || {
                        registry.open(
                            scope,
                            Arc::from("i"),
                            Box::new([0]),
                            Duration::from_secs(30),
                        )
                    })
                })
                .collect();
            let mut accepted = Vec::new();
            for task in tasks {
                match task.join().unwrap() {
                    Ok(id) => accepted.push(id),
                    Err(failure) => assert_eq!(failure.0, 429),
                }
            }
            assert_eq!(accepted.len(), 16);
            for id in accepted {
                assert!(registry.close(id, scope));
            }
        });
        assert_eq!(registry.retained.load(Ordering::Acquire), 0);
    }

    #[test]
    fn lifecycle_close_twice_and_final_drop_reservation() {
        let reg = Registry::default();
        let s = sc("alpha", 1, 2);
        let id = open_ok(&reg, s, "snap", vec![1u8, 2, 3], Duration::from_secs(60));
        assert_eq!(reg.retained.load(Ordering::Acquire), 3);
        let view = reg.get(id, s, Some(Duration::from_secs(120))).expect("get");
        assert_eq!(&*view.name, "snap");
        assert_eq!(&*view.data, &[1u8, 2, 3][..]);
        assert!(reg.close(id, s));
        assert!(!reg.close(id, s));
        assert_eq!(status(reg.get(id, s, None)), 404);
        assert_eq!(reg.retained.load(Ordering::Acquire), 3);
        drop(view);
        assert_eq!(reg.retained.load(Ordering::Acquire), 0);
    }

    #[test]
    fn expired_handles_fail_closed_and_release_bytes() {
        let reg = Registry::default();
        let s = sc("alpha", 3, 4);
        let id = open_ok(&reg, s, "gone", vec![7u8, 8], Duration::ZERO);
        assert_eq!(status(reg.get(id, s, None)), 404);
        assert!(!reg.close(id, s));
        assert_eq!(reg.retained.load(Ordering::Acquire), 0);
    }

    #[test]
    fn renew_sets_deadline_and_releases_after_last_arc() {
        let reg = Registry::default();
        let s = sc("alpha", 9, 10);
        let id = open_ok(&reg, s, "v", vec![1u8], Duration::from_secs(60));
        let held = reg.get(id, s, Some(Duration::ZERO)).expect("renew");
        assert_eq!(status(reg.get(id, s, None)), 404);
        assert_eq!(reg.retained.load(Ordering::Acquire), 1);
        drop(held);
        assert_eq!(reg.retained.load(Ordering::Acquire), 0);
    }

    #[test]
    fn capacity_view_and_byte_limits_fail_loudly_without_leaks() {
        let reg = Registry::default();
        let s = sc("alpha", 5, 6);
        let mut ids = Vec::with_capacity(32);
        for _ in 0..32 {
            ids.push(open_ok(&reg, s, "v", vec![1u8], Duration::from_secs(300)));
        }
        assert_eq!(reg.retained.load(Ordering::Acquire), 32);
        assert_eq!(
            status(reg.open(
                s,
                Arc::from("extra"),
                vec![1u8].into_boxed_slice(),
                Duration::from_secs(300),
            )),
            429
        );
        assert_eq!(reg.retained.load(Ordering::Acquire), 32);
        assert!(reg.close(ids[0], s));
        assert_eq!(reg.retained.load(Ordering::Acquire), 31);
        let _ = open_ok(&reg, s, "replacement", vec![1u8], Duration::from_secs(300));
        let small = Registry::with_limits(32, 4, Duration::from_secs(300)).expect("limits");
        assert_eq!(
            status(small.open(
                s,
                Arc::from("big"),
                vec![0u8; 5].into_boxed_slice(),
                Duration::from_secs(60),
            )),
            429
        );
        assert_eq!(small.retained.load(Ordering::Acquire), 0);
        let id = open_ok(&small, s, "fit", vec![0u8; 4], Duration::from_secs(60));
        assert_eq!(small.retained.load(Ordering::Acquire), 4);
        assert!(small.close(id, s));
        assert_eq!(small.retained.load(Ordering::Acquire), 0);
    }

    #[test]
    fn stale_principal_epoch_and_term_are_rejected() {
        let reg = Registry::default();
        let good = sc("alpha", 7, 8);
        let id = open_ok(&reg, good, "v", vec![1u8], Duration::from_secs(60));
        for bad in [sc("beta", 7, 8), sc("alpha", 8, 8), sc("alpha", 7, 9)] {
            assert_eq!(status(reg.get(id, bad, None)), 404);
            assert!(!reg.close(id, bad));
        }
        assert!(reg.get(id, good, None).is_ok());
        assert!(reg.close(id, good));
        assert_eq!(reg.retained.load(Ordering::Acquire), 0);
    }
}

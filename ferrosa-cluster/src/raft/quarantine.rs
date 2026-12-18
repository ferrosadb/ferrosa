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

//! Shared recovery admission for inconsistent Raft state.
//! Correctness: busy publication is refused; detection never waits for I/O.
//! Last revised: 2026-11-05
//! Last changed: type retryable refusals and wake drains on publication release.

use parking_lot::{Mutex, MutexGuard, RwLock};
use std::{collections::BTreeMap, fmt};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryRefusalKind {
    Busy,
    Quarantined,
    EpochChanged,
    InvalidDrain,
}

struct PublicationLease<'a> {
    guard: Option<MutexGuard<'a, ()>>,
    released: &'a tokio::sync::Notify,
}
impl Drop for PublicationLease<'_> {
    fn drop(&mut self) {
        // Unlock before waking waiters, including the unwind path.
        drop(self.guard.take());
        self.released.notify_waiters();
    }
}

/// A refused recovery admission. Boxed so the error is one pointer: the
/// admission check runs on Raft apply and publication, and the kind, epoch and
/// reason made it 40 bytes (forge task t_6e068600). Fields read through
/// `Deref` to [`RecoveryRefusalInfo`].
#[derive(Clone)]
pub struct RecoveryRefusal(Box<RecoveryRefusalInfo>);

/// The payload of a [`RecoveryRefusal`].
#[derive(Debug, Clone)]
pub struct RecoveryRefusalInfo {
    pub kind: RecoveryRefusalKind,
    pub epoch: u64,
    pub reason: String,
}
impl From<RecoveryRefusalInfo> for RecoveryRefusal {
    fn from(info: RecoveryRefusalInfo) -> Self {
        Self(Box::new(info))
    }
}
impl std::ops::Deref for RecoveryRefusal {
    type Target = RecoveryRefusalInfo;

    fn deref(&self) -> &RecoveryRefusalInfo {
        &self.0
    }
}
impl fmt::Debug for RecoveryRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, f)
    }
}
impl fmt::Display for RecoveryRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "recovery quarantine (epoch {}): {}",
            self.epoch, self.reason
        )
    }
}
impl std::error::Error for RecoveryRefusal {}

#[derive(Default)]
struct AdmissionState {
    epoch: u64,
    faults: BTreeMap<String, String>,
}

/// Every client/readiness/snapshot/vote/ack consumer shares this node gate.
/// Per-group recovery producers must not clear another group's fault.
#[derive(Default)]
pub struct RecoveryAdmission {
    transition: RwLock<AdmissionState>,
    publication: Mutex<()>,
    epoch_changed: tokio::sync::Notify,
    publication_released: tokio::sync::Notify,
}
impl RecoveryAdmission {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn epoch(&self) -> u64 {
        self.transition.read().epoch
    }
    pub fn reason(&self) -> Option<String> {
        self.transition
            .read()
            .faults
            .iter()
            .next()
            .map(|(group, reason)| format!("{group}: {reason}"))
    }
    pub fn admits(&self) -> Result<(), RecoveryRefusal> {
        let state = self.transition.read();
        Self::check(&state, None)
    }
    pub fn admits_epoch(&self, epoch: u64) -> Result<(), RecoveryRefusal> {
        let state = self.transition.read();
        Self::check(&state, Some(epoch))
    }
    /// Close in memory before any durable progress I/O or peer repair work.
    pub fn quarantine(&self, group: &str, reason: impl Into<String>) -> u64 {
        let reason = reason.into();
        let mut state = self.transition.write();
        state.faults.insert(group.into(), reason);
        let epoch = Self::advance(&mut state);
        drop(state);
        self.epoch_changed.notify_waiters();
        self.publication_released.notify_waiters();
        epoch
    }
    /// Clear `group`'s fault after its verified repair, at the epoch the repair
    /// was prepared under.
    ///
    /// Any fault raised since then has advanced the epoch, so a stale repair
    /// cannot reopen a gate a newer failure closed. Other groups' faults are
    /// untouched, so admission stays closed while any of them remains.
    pub fn release(&self, group: &str, epoch: u64) -> Result<u64, RecoveryRefusal> {
        let mut state = self.transition.write();
        if state.epoch != epoch {
            return Err(RecoveryRefusal::from(
                crate::raft::quarantine::RecoveryRefusalInfo {
                    kind: RecoveryRefusalKind::EpochChanged,
                    epoch: state.epoch,
                    reason: format!("a fault was raised after {group}'s repair was prepared"),
                },
            ));
        }
        if state.faults.remove(group).is_none() {
            return Err(RecoveryRefusal::from(
                crate::raft::quarantine::RecoveryRefusalInfo {
                    kind: RecoveryRefusalKind::InvalidDrain,
                    epoch: state.epoch,
                    reason: format!("{group} holds no recovery fault to release"),
                },
            ));
        }
        let reopened = Self::advance(&mut state);
        drop(state);
        tracing::info!(
            group,
            epoch = reopened,
            "recovery fault released after verified repair"
        );
        self.epoch_changed.notify_waiters();
        Ok(reopened)
    }
    /// Register before checking state so a transition cannot be lost before
    /// suspension. Terminal epoch exhaustion also wakes; callers must recheck
    /// admission after every wake, even when the returned epoch is unchanged.
    pub async fn changed_since(&self, seen: u64) -> u64 {
        loop {
            let changed = self.epoch_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let observed = {
                let state = self.transition.read();
                (state.epoch, state.faults.contains_key("epoch"))
            };
            if observed.0 != seen || observed.1 {
                return observed.0;
            }
            changed.await;
        }
    }
    /// Refuse a busy publisher without waiting, including cross-thread nesting.
    /// No fault-state lock is held across caller code: detection and admission
    /// remain callable from the closure.
    /// A changed epoch rejects the result; already-admitted I/O is not rolled back.
    pub fn with_admission_epoch<T>(
        &self,
        epoch: u64,
        publish: impl FnOnce() -> T,
    ) -> Result<T, RecoveryRefusal> {
        self.admits_epoch(epoch)?;
        let _publisher = self.try_publication()?;
        self.admits_epoch(epoch)?;
        let result = publish();
        self.admits_epoch(epoch)?;
        Ok(result)
    }

    /// Prove no old publisher remains only for the exact quarantined epoch.
    /// Busy publication is refused, never waited upon: a cross-thread nested
    /// caller must not create a dependency cycle with the current publisher.
    pub fn drain_publications(&self, expected_epoch: u64) -> Result<(), RecoveryRefusal> {
        self.check_drain(expected_epoch)?;
        let _publisher = self.try_publication()?;
        self.check_drain(expected_epoch)
    }
    /// Await a busy publication without polling. Exact epoch checks on every
    /// wake ensure detection cannot accidentally make an old drain valid.
    pub async fn drain_publications_async(
        &self,
        expected_epoch: u64,
    ) -> Result<(), RecoveryRefusal> {
        loop {
            let released = self.publication_released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            match self.drain_publications(expected_epoch) {
                Err(error) if error.kind == RecoveryRefusalKind::Busy => released.await,
                result => return result,
            }
        }
    }
    fn try_publication(&self) -> Result<PublicationLease<'_>, RecoveryRefusal> {
        self.publication
            .try_lock()
            .map(|guard| PublicationLease {
                guard: Some(guard),
                released: &self.publication_released,
            })
            .ok_or_else(|| {
                RecoveryRefusal::from(crate::raft::quarantine::RecoveryRefusalInfo {
                    kind: RecoveryRefusalKind::Busy,
                    epoch: self.epoch(),
                    reason: "recovery publication is busy".into(),
                })
            })
    }
    fn check_drain(&self, expected_epoch: u64) -> Result<(), RecoveryRefusal> {
        let state = self.transition.read();
        if state.epoch != expected_epoch {
            return Err(RecoveryRefusal::from(
                crate::raft::quarantine::RecoveryRefusalInfo {
                    kind: RecoveryRefusalKind::EpochChanged,
                    epoch: state.epoch,
                    reason: "stale recovery publication drain".into(),
                },
            ));
        }
        if state.faults.is_empty() {
            return Err(RecoveryRefusal::from(
                crate::raft::quarantine::RecoveryRefusalInfo {
                    kind: RecoveryRefusalKind::InvalidDrain,
                    epoch: state.epoch,
                    reason: "publication drain requires quarantine".into(),
                },
            ));
        }
        Ok(())
    }

    fn check(state: &AdmissionState, epoch: Option<u64>) -> Result<(), RecoveryRefusal> {
        if let Some((group, reason)) = state.faults.iter().next() {
            return Err(RecoveryRefusal::from(
                crate::raft::quarantine::RecoveryRefusalInfo {
                    kind: RecoveryRefusalKind::Quarantined,
                    epoch: state.epoch,
                    reason: format!("{group}: {reason}"),
                },
            ));
        }
        if epoch.is_some_and(|expected| expected != state.epoch) {
            return Err(RecoveryRefusal::from(
                crate::raft::quarantine::RecoveryRefusalInfo {
                    kind: RecoveryRefusalKind::EpochChanged,
                    epoch: state.epoch,
                    reason: "stale recovery admission epoch".into(),
                },
            ));
        }
        Ok(())
    }
    fn advance(state: &mut AdmissionState) -> u64 {
        match state.epoch.checked_add(1) {
            Some(next) => state.epoch = next,
            None => {
                state
                    .faults
                    .insert("epoch".into(), "recovery epoch exhausted".into());
            }
        }
        state.epoch
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn healthy_gate_opens_all_shared_checks() {
        let gate = RecoveryAdmission::new();
        let epoch = gate.epoch();
        assert!(gate.admits().is_ok());
        assert!(gate.admits_epoch(epoch).is_ok());
        assert_eq!(gate.with_admission_epoch(epoch, || 7).unwrap(), 7);
    }
    #[test]
    fn publication_holds_the_publisher_lease() {
        let gate = RecoveryAdmission::new();
        gate.with_admission_epoch(gate.epoch(), || {
            assert!(gate.publication.try_lock().is_none());
        })
        .unwrap();
    }
    #[test]
    fn recursive_checks_and_fault_detection_do_not_wait_on_publication() {
        let gate = RecoveryAdmission::new();
        let epoch = gate.epoch();
        let result = gate.with_admission_epoch(epoch, || {
            assert!(gate.admits().is_ok());
            assert!(gate.with_admission_epoch(epoch, || ()).is_err());
            assert!(gate.drain_publications(epoch).is_err());
            gate.quarantine("dc1", "fault during publication");
            assert!(gate.admits().is_err());
        });
        assert!(result.is_err());
        assert!(gate.reason().unwrap().contains("fault during publication"));
    }
    #[test]
    fn detection_closes_publication_and_retains_group_reason() {
        let gate = RecoveryAdmission::new();
        let epoch = gate.epoch();
        gate.quarantine("dc1", "projection index 5 failed");
        assert!(gate.admits().is_err());
        assert!(gate.admits_epoch(epoch).is_err());
        assert!(gate
            .with_admission_epoch(epoch, || panic!("closed gate published"))
            .is_err());
        assert!(gate.reason().unwrap().contains("index 5"));
    }
    #[test]
    fn recursive_publication_is_refused_before_waiting() {
        let gate = RecoveryAdmission::new();
        let epoch = gate.epoch();
        gate.with_admission_epoch(epoch, || {
            assert!(
                gate.with_admission_epoch(epoch, || ()).is_err(),
                "nested publication must be refused rather than overlap the current publisher"
            );
        })
        .unwrap();
    }
    #[test]
    fn cross_thread_nested_publication_refuses_instead_of_waiting() {
        let gate = std::sync::Arc::new(RecoveryAdmission::new());
        let (send, receive) = std::sync::mpsc::channel();
        let mut child = None;
        let mut nested_result = None;
        gate.with_admission_epoch(gate.epoch(), || {
            let nested = std::sync::Arc::clone(&gate);
            child = Some(std::thread::spawn(move || {
                let result = nested.with_admission_epoch(nested.epoch(), || ());
                send.send(result).unwrap();
            }));
            // Cleanup deadline only: the held publication makes the blocked
            // dependency deterministic; release it before joining on failure.
            nested_result = receive.recv_timeout(std::time::Duration::from_secs(5)).ok();
        })
        .unwrap();
        child.unwrap().join().unwrap();
        assert!(
            matches!(nested_result, Some(Err(_))),
            "nested cross-thread publisher waited on its parent"
        );
    }

    #[test]
    fn drain_requires_current_quarantined_epoch() {
        let gate = RecoveryAdmission::new();
        let healthy = gate.epoch();
        assert!(gate.drain_publications(healthy).is_err());
        let closed = gate.quarantine("group", "projection failure");
        assert!(gate.drain_publications(healthy).is_err());
        assert!(gate.drain_publications(closed).is_ok());
    }
    #[tokio::test]
    async fn epoch_change_wakes_registered_and_late_waiters() {
        use std::{future::Future, task::Poll};
        let gate = RecoveryAdmission::new();
        let initial = gate.epoch();
        let mut wait = Box::pin(gate.changed_since(initial));
        std::future::poll_fn(|context| {
            assert!(wait.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        let closed = gate.quarantine("group", "projection failure");
        assert_eq!(wait.await, closed);
        assert_eq!(gate.changed_since(initial).await, closed);
    }
    #[tokio::test]
    async fn terminal_overflow_fault_wakes_without_an_epoch_delta() {
        use std::{future::Future, task::Poll};
        let gate = RecoveryAdmission::new();
        gate.transition.write().epoch = u64::MAX;
        let mut wait = Box::pin(gate.changed_since(u64::MAX));
        std::future::poll_fn(|context| {
            assert!(wait.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        gate.quarantine("group", "projection failure");
        std::future::poll_fn(|context| {
            assert!(
                matches!(wait.as_mut().poll(context), Poll::Ready(u64::MAX)),
                "terminal fault must wake the registered consumer even though epoch cannot advance"
            );
            Poll::Ready(())
        })
        .await;
        assert!(gate.admits().is_err());
    }

    #[test]
    fn a_verified_repair_releases_its_own_fault_at_its_own_epoch() {
        let gate = RecoveryAdmission::new();
        let closed = gate.quarantine("local-raft", "interrupted apply");
        let reopened = gate.release("local-raft", closed).unwrap();
        assert!(gate.admits().is_ok());
        assert!(
            reopened > closed,
            "release is a transition consumers observe"
        );
        assert!(gate.admits_epoch(reopened).is_ok());
    }

    #[test]
    fn a_fault_raised_after_preparation_keeps_the_gate_closed() {
        let gate = RecoveryAdmission::new();
        let prepared = gate.quarantine("local-raft", "interrupted apply");
        gate.quarantine("local-raft", "a second failure during repair");
        assert_eq!(
            gate.release("local-raft", prepared).unwrap_err().kind,
            RecoveryRefusalKind::EpochChanged
        );
        assert!(gate.admits().is_err());
    }

    #[test]
    fn releasing_one_group_does_not_clear_another() {
        let gate = RecoveryAdmission::new();
        gate.quarantine("local-raft", "interrupted apply");
        let current = gate.quarantine("other", "unrelated fault");
        gate.release("local-raft", current).unwrap();
        assert!(gate.reason().unwrap().contains("unrelated fault"));
        assert!(gate.admits().is_err());
        assert_eq!(
            gate.release("missing", gate.epoch()).unwrap_err().kind,
            RecoveryRefusalKind::InvalidDrain
        );
    }

    #[test]
    fn busy_and_quarantined_refusals_are_distinct() {
        let gate = RecoveryAdmission::new();
        gate.with_admission_epoch(gate.epoch(), || {
            assert_eq!(
                gate.with_admission_epoch(gate.epoch(), || ())
                    .unwrap_err()
                    .kind,
                RecoveryRefusalKind::Busy
            );
        })
        .unwrap();
        gate.quarantine("group", "projection failure");
        assert_eq!(
            gate.admits().unwrap_err().kind,
            RecoveryRefusalKind::Quarantined
        );
    }
    #[tokio::test]
    async fn publication_release_wakes_registered_quarantine_drain() {
        use std::{future::Future, task::Poll};
        let gate = RecoveryAdmission::new();
        let lease = gate.try_publication().unwrap();
        let closed = gate.quarantine("group", "projection failure");
        let mut drain = Box::pin(gate.drain_publications_async(closed));
        std::future::poll_fn(|context| {
            assert!(drain.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        let newer = gate.quarantine("group", "another projection failure");
        std::future::poll_fn(|context| {
            assert!(
                matches!(drain.as_mut().poll(context), Poll::Ready(Err(error))
                if error.kind == RecoveryRefusalKind::EpochChanged)
            );
            Poll::Ready(())
        })
        .await;
        let mut drain = Box::pin(gate.drain_publications_async(newer));
        std::future::poll_fn(|context| {
            assert!(drain.as_mut().poll(context).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(lease);
        std::future::poll_fn(|context| {
            assert!(matches!(drain.as_mut().poll(context), Poll::Ready(Ok(()))));
            Poll::Ready(())
        })
        .await;
    }
}

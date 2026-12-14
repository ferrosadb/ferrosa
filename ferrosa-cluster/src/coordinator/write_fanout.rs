//! Collects one write's replica results without a task per write.
//!
//! Every replica write already runs in its own task (the local write on the
//! blocking pool, each remote write as a `MutationForward` send). Each of
//! those tasks holds a [`ReplicaReporter`] and hands its result to the write's
//! [`FanOutCollector`] when it finishes.
//!
//! While the coordinator is waiting for its consistency level, results queue
//! in the collector's slot and the coordinator consumes them. Once the
//! coordinator stops waiting (quorum met, an error returned, or its future
//! dropped), the collector **detaches**: from then on each replica task
//! settles its own result as a post-quorum straggler, which means it counts
//! the post-quorum metrics and stores a hint for a failed remote replica.
//! Results that were already queued when the collector detached are settled
//! by the detach itself.
//!
//! The handoff is decided under one mutex: a result goes either into the slot
//! (before the detach) or to the straggler path (after the detach), never to
//! both and never to neither.
//!
//! # Bounds
//!
//! The slot holds at most one result per reporter, and the collector issues
//! one reporter per replica of this write, so it is bounded by the replica
//! count and is allocated once at that size. There is no shared queue and no
//! long-lived drainer, so there is nothing that can overflow or die: a
//! straggler's hint is stored by the straggler's own task.
//!
//! # Lost results
//!
//! A reporter dropped without reporting (its task panicked or was cancelled)
//! delivers [`Reported::Lost`], so the collector never waits for a result
//! that cannot arrive. A lost straggler is logged at WARN and counted in
//! `ferrosa_coordinator_post_quorum_lost_total`; no hint can be stored for it,
//! because whether the replica applied the write is unknown.
//!
//! # Admission
//!
//! The write's admission permit lives in the shared state, so it is released
//! when the coordinator and every replica task have finished with it: an
//! outstanding straggler keeps counting against the write concurrency limit,
//! exactly as when a drain task held it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use ferrosa_common::key::DecoratedKey;
use ferrosa_storage::TableId;
use tokio::sync::Notify;

use super::{metrics, ClusterCoordinator, ReplicaResult, TrackedWritePermit};

/// One replica task's outcome, as delivered to the collector.
pub(super) enum Reported {
    /// The replica write finished. `dc` is the replica's datacenter on the
    /// NTS path and empty otherwise.
    Done { result: ReplicaResult, dc: String },
    /// The replica task ended without reporting (panic or cancellation).
    Lost,
}

/// What a straggler needs to hint its own failure after the coordinator has
/// returned. Absent when the write has no remote replica, since only remote
/// replicas are hinted.
pub(super) struct StragglerHint {
    pub(super) hint_store: Option<Arc<crate::hints::HintStore>>,
    pub(super) table_id: TableId,
    pub(super) key: DecoratedKey,
    pub(super) body: Bytes,
    pub(super) timestamp: i64,
    pub(super) reason: &'static str,
}

struct Slot {
    detached: bool,
    ready: Vec<Reported>,
}

struct Shared {
    slot: Mutex<Slot>,
    notify: Notify,
    hint: Option<StragglerHint>,
    _permit: TrackedWritePermit,
}

impl Shared {
    /// The critical sections only push, pop, take and set a flag, none of
    /// which can panic, so a poisoned lock still guards a consistent slot.
    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn deliver(&self, item: Reported) {
        let mut slot = self.lock();
        if slot.detached {
            drop(slot);
            self.settle_straggler(item);
            return;
        }
        slot.ready.push(item);
        drop(slot);
        self.notify.notify_one();
    }

    /// Handle a result that arrived after the coordinator stopped waiting.
    fn settle_straggler(&self, item: Reported) {
        let result = match item {
            Reported::Done { result, .. } => result,
            Reported::Lost => {
                metrics::inc_post_quorum_lost();
                tracing::warn!("post-quorum replica write task ended without a result");
                return;
            }
        };
        let hid = match result {
            ReplicaResult::Ack { host_id: Some(_) } => {
                metrics::inc_post_quorum_remote_ack();
                return;
            }
            ReplicaResult::Ack { host_id: None } | ReplicaResult::Failure { host_id: None } => {
                return;
            }
            ReplicaResult::Failure { host_id: Some(hid) } => hid,
        };
        metrics::inc_post_quorum_remote_failure();
        let Some(hint) = &self.hint else {
            tracing::error!(
                %hid,
                "internal: post-quorum remote failure on a write with no encoded body — \
                 divergent replica will require anti-entropy repair"
            );
            metrics::inc_hint_rejected();
            return;
        };
        if let Err(e) = ClusterCoordinator::store_hints_with_store(
            hint.hint_store.as_ref(),
            &hint.table_id,
            &hint.key,
            &hint.body,
            hint.timestamp,
            [hid],
            hint.reason,
        ) {
            tracing::error!(%e, %hid, reason = hint.reason, "post-quorum hint store failed");
        }
    }
}

/// The coordinator's end of one write's fan-out. Dropping it detaches.
pub(super) struct FanOutCollector {
    shared: Arc<Shared>,
    outstanding: usize,
}

impl FanOutCollector {
    pub(super) fn new(
        replicas: usize,
        hint: Option<StragglerHint>,
        permit: TrackedWritePermit,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                slot: Mutex::new(Slot {
                    detached: false,
                    ready: Vec::with_capacity(replicas),
                }),
                notify: Notify::new(),
                hint,
                _permit: permit,
            }),
            outstanding: 0,
        }
    }

    /// A reporter for one replica task. Each reporter delivers exactly once.
    pub(super) fn reporter(&mut self) -> ReplicaReporter {
        self.outstanding += 1;
        ReplicaReporter {
            shared: Some(Arc::clone(&self.shared)),
        }
    }

    /// The next replica result, or `None` once every reporter has delivered.
    pub(super) async fn next(&mut self) -> Option<Reported> {
        if self.outstanding == 0 {
            return None;
        }
        loop {
            let notified = self.shared.notify.notified();
            if let Some(item) = self.shared.lock().ready.pop() {
                self.outstanding -= 1;
                return Some(item);
            }
            notified.await;
        }
    }
}

impl Drop for FanOutCollector {
    fn drop(&mut self) {
        let queued = {
            let mut slot = self.shared.lock();
            slot.detached = true;
            std::mem::take(&mut slot.ready)
        };
        for item in queued {
            self.shared.settle_straggler(item);
        }
    }
}

/// A replica task's end of the fan-out.
pub(super) struct ReplicaReporter {
    shared: Option<Arc<Shared>>,
}

impl ReplicaReporter {
    pub(super) fn report(mut self, result: ReplicaResult, dc: String) {
        if let Some(shared) = self.shared.take() {
            shared.deliver(Reported::Done { result, dc });
        }
    }
}

impl Drop for ReplicaReporter {
    fn drop(&mut self) {
        if let Some(shared) = self.shared.take() {
            shared.deliver(Reported::Lost);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Semaphore;

    fn collector(sem: &Arc<Semaphore>, replicas: usize) -> FanOutCollector {
        let permit = TrackedWritePermit::new(sem.clone().try_acquire_owned().unwrap());
        FanOutCollector::new(replicas, None, permit)
    }

    #[tokio::test]
    async fn reporter_dropped_without_reporting_delivers_lost() {
        let sem = Arc::new(Semaphore::new(1));
        let mut fan_out = collector(&sem, 1);
        let reporter = fan_out.reporter();
        tokio::spawn(async move {
            let _reporter = reporter;
            panic!("replica task panics before reporting");
        });
        assert!(matches!(fan_out.next().await, Some(Reported::Lost)));
        assert!(fan_out.next().await.is_none(), "one reporter, one result");
    }

    #[tokio::test]
    async fn results_arrive_in_any_order_and_then_end() {
        let sem = Arc::new(Semaphore::new(1));
        let mut fan_out = collector(&sem, 2);
        let a = fan_out.reporter();
        let b = fan_out.reporter();
        b.report(ReplicaResult::Ack { host_id: None }, "dc2".into());
        a.report(ReplicaResult::Failure { host_id: None }, "dc1".into());
        let mut dcs = Vec::new();
        while let Some(item) = fan_out.next().await {
            let Reported::Done { dc, .. } = item else {
                panic!("no reporter was lost");
            };
            dcs.push(dc);
        }
        dcs.sort();
        assert_eq!(dcs, ["dc1", "dc2"]);
    }

    #[tokio::test]
    async fn permit_is_held_until_the_last_straggler_reports() {
        let sem = Arc::new(Semaphore::new(1));
        let mut fan_out = collector(&sem, 2);
        let fast = fan_out.reporter();
        let straggler = fan_out.reporter();
        fast.report(ReplicaResult::Ack { host_id: None }, String::new());
        assert!(fan_out.next().await.is_some());
        drop(fan_out);
        assert_eq!(
            sem.available_permits(),
            0,
            "straggler still holds the permit"
        );
        straggler.report(ReplicaResult::Ack { host_id: None }, String::new());
        assert_eq!(
            sem.available_permits(),
            1,
            "last report releases the permit"
        );
    }
}

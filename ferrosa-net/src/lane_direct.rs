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

//! The data lane's direct send path (t_f19500d6).
//!
//! A request used to reach the [`RpcClient`] only through the lane actor: the
//! caller sent it to the actor over a channel, the actor sent it, and the reply
//! came back through the actor and a second oneshot. On a node where callers
//! run on the CQL runtime and the actor on the data runtime, that is a
//! cross-runtime wake each way for every replica RPC.
//!
//! Now a data-lane `send` calls the client itself when it can do so without
//! changing what the actor guarantees:
//!
//! - **The lane is connected.** The actor publishes its client here when it
//!   connects and withdraws it the moment the lane leaves `Connected`.
//! - **Nothing is queued in the actor.** A request never overtakes one that is
//!   already waiting for a slot.
//! - **The lane is not shut down.** A request to a shut-down lane is refused
//!   by the actor path (`LaneShutdown`), so the caller retries on the pool
//!   that replaced it.
//! - **It is not a groupable write.** When both peers accept
//!   `CAP_MUTATION_GROUP`, a `MutationForward` still goes through the actor,
//!   which groups the writes that queue in its mailbox. Sending them direct
//!   would stop them queueing, and so stop the grouping; which costs less has
//!   not been measured (t_f19500d6 follow-up).
//! - **A stream slot is free.** The window is one counter shared by both
//!   paths, so the per-lane cap still bounds requests in flight.
//! - **The process-wide data-lane cap admits it**, exactly as in the actor.
//!
//! What the actor did for a request, the direct path still does:
//!
//! - **A request runs to its end.** [`RunToEnd`] moves a request whose caller
//!   stopped waiting to a task, so it keeps its slot until it finishes
//!   (`RpcClient::send_with_timeout` is not cancel-safe).
//! - **A panic stays in its request** ([`rpc_outcome`]).
//! - **Lane health sees the outcome.** A failure is always reported to the
//!   actor; a success is reported while the lane's health is not clear, so a
//!   failure run is still cleared only by a real round trip. A healthy lane
//!   sends the actor nothing.
//! - **A queued request is sent when a slot frees.** A direct request that
//!   releases its slot while requests are queued wakes the actor.
//!
//! Only the data lane uses it. The Raft lane's actor runs on its own threads
//! so data-path load cannot delay a heartbeat; its requests keep going through
//! it, as do fire-and-forget messages on every lane.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;

use arc_swap::ArcSwapOption;
use tokio::sync::mpsc;

use crate::codec::Lane;
use crate::config::NetConfig;
use crate::error::{NetErrorKind, Result};
use crate::lane_actor::{rpc_outcome, LaneCommand};
use crate::message::Message;
use crate::metrics;
use crate::reconnect::LaneState;
use crate::rpc::client::RpcClient;
use crate::task_pool::TaskPool;

/// What a lane actor shares with its handles.
///
/// The stream window lives here for every lane: the actor's own dispatch takes
/// and releases slots through it too. The rest is used only on the data lane.
pub(crate) struct DirectPath {
    lane: Lane,
    /// The connected client; `None` whenever the lane is not `Connected`, and
    /// always `None` on lanes that do not use the direct path.
    client: ArcSwapOption<RpcClient>,
    /// Requests holding a stream slot, from either path.
    in_flight: AtomicUsize,
    /// Requests queued in the actor, waiting for a slot. Published by the
    /// actor before it tries for a slot and after it dispatches.
    queued: AtomicUsize,
    /// `max_streams_per_lane`; zero until the actor's config is known.
    stream_limit: AtomicUsize,
    data_lane_max_in_flight: AtomicUsize,
    /// This node's advertised capabilities, from the actor's config.
    advertised_capabilities: AtomicU32,
    /// Both peers accept `MutationGroup`: writes stay on the actor path.
    groups_writes: AtomicBool,
    /// The lane's health has a failure run or an open episode, so a success
    /// must be reported to the actor to clear it.
    failing: AtomicBool,
    /// Edge flag for health outcomes dropped because the mailbox was full.
    dropping_reports: AtomicBool,
    /// Weak, so the handles' shared state does not keep the actor's mailbox
    /// open: the actor exits when the last real handle is gone.
    actor: mpsc::WeakSender<LaneCommand>,
    task_pool: OnceLock<TaskPool>,
}

impl DirectPath {
    pub(crate) fn new(lane: Lane, actor: mpsc::WeakSender<LaneCommand>) -> Self {
        Self {
            lane,
            client: ArcSwapOption::empty(),
            in_flight: AtomicUsize::new(0),
            queued: AtomicUsize::new(0),
            stream_limit: AtomicUsize::new(0),
            data_lane_max_in_flight: AtomicUsize::new(0),
            advertised_capabilities: AtomicU32::new(0),
            groups_writes: AtomicBool::new(false),
            failing: AtomicBool::new(false),
            dropping_reports: AtomicBool::new(false),
            actor,
            task_pool: OnceLock::new(),
        }
    }

    /// Called once, when the actor is spawned: the limits come from its
    /// config, and its initial client is published before it first runs.
    pub(crate) fn arm(&self, config: &NetConfig, task_pool: TaskPool, state: &LaneState) {
        self.stream_limit
            .store(config.max_streams_per_lane.max(1), Ordering::Relaxed);
        self.data_lane_max_in_flight
            .store(config.data_lane_max_in_flight, Ordering::Relaxed);
        self.advertised_capabilities
            .store(config.advertised_capabilities, Ordering::Relaxed);
        if self.task_pool.set(task_pool).is_err() {
            tracing::error!(lane = ?self.lane, "direct path armed twice; keeping the first task pool");
        }
        if let LaneState::Connected(client) = state {
            self.publish_client(Some(client));
        }
    }

    fn uses_direct_path(&self) -> bool {
        self.lane == Lane::Data
    }

    /// Publish the lane's connected client, or withdraw it with `None`.
    pub(crate) fn publish_client(&self, client: Option<&RpcClient>) {
        if !self.uses_direct_path() {
            return;
        }
        if let Some(client) = client {
            let shared =
                self.advertised_capabilities.load(Ordering::Relaxed) & client.peer_capabilities();
            self.groups_writes.store(
                shared & crate::handshake::CAP_MUTATION_GROUP != 0,
                Ordering::Relaxed,
            );
        }
        self.client.store(client.map(|c| Arc::new(c.clone())));
    }

    /// Publish how many requests wait in the actor's queue.
    ///
    /// `SeqCst`, paired with [`Self::release_slot`]: the actor stores this
    /// before it tries for a slot, and a releaser frees its slot before it
    /// reads this, so either the actor sees the free slot or the releaser sees
    /// the queue and wakes the actor. A queued request is never stranded.
    pub(crate) fn publish_queued(&self, queued: usize) {
        self.queued.store(queued, Ordering::SeqCst);
    }

    /// Publish whether the lane's health is clear.
    pub(crate) fn publish_health(&self, clear: bool) {
        self.failing.store(!clear, Ordering::Release);
    }

    /// Take a stream slot if fewer than `limit` are held.
    pub(crate) fn try_acquire_slot(&self, limit: usize) -> bool {
        self.in_flight
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                (held < limit).then_some(held + 1)
            })
            .is_ok()
    }

    /// Release a stream slot. Returns whether requests are queued in the actor.
    pub(crate) fn release_slot(&self) -> bool {
        let released = self
            .in_flight
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |held| {
                held.checked_sub(1)
            });
        if released.is_err() {
            // A slot released twice would let the window admit one request
            // too many forever. Loud, never silently clamped into place.
            tracing::error!(lane = ?self.lane, "stream slot released with none held; window accounting is wrong");
            debug_assert!(false, "stream slot released with none held");
        }
        self.queued.load(Ordering::SeqCst) > 0
    }

    /// Admit a request to the direct path: the connected client, with a
    /// stream slot and a process-wide data-lane admission taken for it.
    /// `None` sends the request through the actor instead.
    pub(crate) fn try_begin(&self, msg: &Message, shut_down: bool) -> Option<Arc<RpcClient>> {
        if !self.uses_direct_path() || shut_down || self.queued.load(Ordering::SeqCst) != 0 {
            return None;
        }
        if matches!(msg, Message::MutationForward(_)) && self.groups_writes.load(Ordering::Relaxed)
        {
            return None;
        }
        let client = self.client.load_full()?;
        if !self.try_acquire_slot(self.stream_limit.load(Ordering::Relaxed)) {
            return None;
        }
        let cap = self.data_lane_max_in_flight.load(Ordering::Relaxed);
        if !metrics::try_start_rpc(self.lane, cap) {
            // The actor queues it and retries when the process-wide cap
            // frees, as it does for its own requests.
            if self.release_slot() {
                self.wake_actor();
            }
            return None;
        }
        Some(client)
    }

    /// Ask the actor to dispatch its queue: a slot freed outside it.
    fn wake_actor(&self) {
        let Some(actor) = self.actor.upgrade() else {
            return; // The lane is shut down; nothing is queued any more.
        };
        if let Err(mpsc::error::TrySendError::Full(_)) =
            actor.try_send(LaneCommand::DispatchPending)
        {
            // Every Send or Fire in a full mailbox dispatches the queue when
            // the actor reaches it, so the wake is redundant, not lost.
            tracing::debug!(lane = ?self.lane, "lane mailbox full; queued requests dispatch with the next command");
        }
    }

    /// Feed a direct request's outcome to the actor's lane health.
    fn report(&self, ok: bool) {
        let must_report = if ok {
            self.failing.load(Ordering::Acquire)
        } else {
            // Set before sending, so successes after this failure are
            // reported even before the actor publishes its verdict.
            self.failing.store(true, Ordering::Release);
            true
        };
        if !must_report {
            return;
        }
        let Some(actor) = self.actor.upgrade() else {
            return;
        };
        match actor.try_send(LaneCommand::DirectOutcome { ok }) {
            Ok(()) => {
                if self.dropping_reports.swap(false, Ordering::AcqRel) {
                    tracing::info!(lane = ?self.lane, "lane health outcomes reach the actor again");
                }
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                if !self.dropping_reports.swap(true, Ordering::AcqRel) {
                    tracing::warn!(
                        lane = ?self.lane,
                        "lane mailbox full; dropping direct-request health outcomes until it drains \
                         (requests through the actor are still counted)"
                    );
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }

    fn task_pool(&self) -> TaskPool {
        self.task_pool
            .get()
            .cloned()
            .unwrap_or_else(|| TaskPool::current("lane-direct"))
    }
}

/// Send `msg` on `client` with a slot already taken by [`DirectPath::try_begin`].
pub(crate) fn send_direct(
    direct: Arc<DirectPath>,
    client: Arc<RpcClient>,
    msg: Message,
    timeout: Duration,
) -> RunToEnd<Result<Message>> {
    let pool = direct.task_pool();
    RunToEnd::new(Box::pin(direct_request(direct, client, msg, timeout)), pool)
}

async fn direct_request(
    direct: Arc<DirectPath>,
    client: Arc<RpcClient>,
    msg: Message,
    timeout: Duration,
) -> Result<Message> {
    let lane = direct.lane;
    let result = rpc_outcome(lane, client.send_with_timeout(msg, lane, timeout)).await;
    if matches!(&result, Err(e) if matches!(e.kind(), NetErrorKind::Timeout(_))) {
        metrics::record_rpc_timeout(lane);
    }
    metrics::finish_rpc(lane);
    if direct.release_slot() {
        direct.wake_actor();
    }
    direct.report(result.is_ok());
    result
}

/// A future that finishes even if its caller stops waiting: dropped before
/// it completes, it hands the rest of the work to a task. Its output is then
/// discarded, as a request's was when its caller dropped the actor's reply.
pub(crate) struct RunToEnd<T: Send + 'static> {
    inner: Option<Pin<Box<dyn Future<Output = T> + Send>>>,
    pool: TaskPool,
}

impl<T: Send + 'static> RunToEnd<T> {
    fn new(inner: Pin<Box<dyn Future<Output = T> + Send>>, pool: TaskPool) -> Self {
        Self {
            inner: Some(inner),
            pool,
        }
    }
}

impl<T: Send + 'static> Future for RunToEnd<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            panic!("RunToEnd polled after it completed");
        };
        let output = std::task::ready!(inner.as_mut().poll(cx));
        this.inner = None;
        Poll::Ready(output)
    }
}

impl<T: Send + 'static> Drop for RunToEnd<T> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        if self.pool.runtime_ref().is_none() && tokio::runtime::Handle::try_current().is_err() {
            tracing::error!(
                "a direct lane request was dropped outside any runtime before it finished; \
                 it is abandoned and its stream slot is not released"
            );
            return;
        }
        self.pool.spawn(async move {
            inner.await;
        });
    }
}

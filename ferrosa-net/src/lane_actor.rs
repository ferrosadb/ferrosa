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

//! Actor-based lane management for cancel-safe internode RPC.
//!
//! Each network lane (Raft, Data, Bulk) is owned by a single spawned task that
//! processes `LaneCommand`s sequentially via an mpsc channel.  Callers
//! interact through [`LaneHandle`], a thin Clone wrapper around the sender.
//!
//! This design eliminates the cancel-safety hazard of holding a `tokio::Mutex`
//! across `await` points (network round-trips).  The actor exclusively owns
//! [`LaneState`], so no mutex is needed.
//!
//! ## Reconnect lifecycle
//!
//! A lane never gives up on its peer. A short outage is retried quickly; a
//! long one is retried slowly and indefinitely, until the peer returns or the
//! lane is shut down (`remove_peer`).
//!
//! ```text
//! Connected ──(disconnect)──► Reconnecting(exhaustion_count=0)   fast phase:
//!                                    │                           exponential backoff,
//!                    reconnect_fast_attempts() reached           ≤ 30 s between attempts
//!                                    │
//!                                    ▼
//!                       exhaustion_count+1 < DORMANT_AFTER_EXHAUSTIONS?
//!                              yes │                  no │
//!                                  ▼                     ▼
//!                            Reconnecting              Dormant (slow-retry)
//!                         (exhaustion_count+1)    one attempt every slow_retry_interval()
//!                                                 (+ up to 25% jitter), forever
//!                                                       │ success
//!                                                       ▼
//!                                                   Connected
//! ```
//!
//! Logging is edge-only: one line on losing the connection, one on dropping
//! into slow-retry, one on recovery. Per-attempt detail is DEBUG, and the
//! attempts are counted in `reconnect::total_reconnect_attempts`.

use std::collections::VecDeque;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use tokio::sync::{mpsc, oneshot, Notify};
use uuid::Uuid;

use crate::codec::Lane;
use crate::config::NetConfig;
use crate::error::{NetError, NetErrorKind, Result};
use crate::lane_direct::{send_direct, DirectPath};
use crate::message::Message;
use crate::metrics;
use crate::reconnect::{
    connect_once_cancelable, connect_with_retry_cancelable, dec_dormant_peer_count,
    inc_dormant_peer_count, lane_probe_timeout, slow_retry_interval, spawn_alive_watcher,
    with_jitter, LaneAction, LaneHealth, LaneState, DORMANT_AFTER_EXHAUSTIONS,
};
use crate::rpc::client::RpcClient;
use crate::task_pool::TaskPool;

/// Default channel capacity for lane actor commands. Read via
/// `lane_channel_capacity()` so operators can tune via
/// `FERROSA_LANE_CHANNEL_CAPACITY` without recompiling — the value was
/// raised 64 → 256 to fix the Raft starvation bug
/// (specs/in-process/bug-bulk-write-raft-starvation.md), and any
/// future workload-specific tuning shouldn't require another rebuild.
pub const DEFAULT_LANE_CHANNEL_CAPACITY: usize = 256;
const DATA_LANE_CAP_RETRY_DELAY: Duration = Duration::from_micros(250);

/// Resolved channel capacity. Looks up
/// `FERROSA_LANE_CHANNEL_CAPACITY` once per call; any value that
/// fails to parse or is zero falls back to
/// `DEFAULT_LANE_CHANNEL_CAPACITY`.
pub fn lane_channel_capacity() -> usize {
    std::env::var("FERROSA_LANE_CHANNEL_CAPACITY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_LANE_CHANNEL_CAPACITY)
}

pub const DEFAULT_LANE_PENDING_STREAM_CAPACITY: usize = 4096;

pub fn lane_pending_stream_capacity() -> usize {
    std::env::var("FERROSA_LANE_PENDING_STREAM_CAPACITY")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_LANE_PENDING_STREAM_CAPACITY)
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

/// Commands sent to a lane actor via [`LaneHandle`].
pub(crate) enum LaneCommand {
    /// Request/response RPC: send a message and wait for a reply.
    ///
    /// `timeout` is the caller's whole budget, measured from `enqueued_at`
    /// (when the caller asked), not from dispatch: time spent waiting for the
    /// lane counts against it (outage 2026-10-10, D2).
    Send {
        msg: Message,
        timeout: Duration,
        enqueued_at: tokio::time::Instant,
        reply: oneshot::Sender<Result<Message>>,
    },
    /// Fire-and-forget: send a message with no response expected.
    Fire {
        msg: Message,
        timeout: Duration,
        enqueued_at: tokio::time::Instant,
        reply: oneshot::Sender<Result<()>>,
    },
    SendComplete {
        result: Result<Message>,
        reply: oneshot::Sender<Result<Message>>,
    },
    FireComplete {
        result: Result<()>,
        reply: oneshot::Sender<Result<()>>,
    },
    /// A request sent on the data lane's direct path ended. Sent for a
    /// failure, and for a success while the lane's health is not clear.
    DirectOutcome { ok: bool },
    /// Internal wake-up used when a lane was blocked by the process-wide Data
    /// lane cap and no completion on this particular peer lane is guaranteed
    /// to arrive.
    DispatchPending,
    /// Replace the current RPC client (used after successful reconnect).
    SwapClient(RpcClient),
    /// Mark the current connection unusable and stop dispatching new work to it.
    ConnectionLost,
    /// Signal that one full `connect_with_retry` cycle was exhausted.
    ///
    /// Carries the `exhaustion_count` value at the time of spawning so the
    /// actor can detect stale signals from earlier reconnect tasks that raced
    /// with a successful connection.
    MarkFailed { exhaustion_count: u32 },
    /// Trigger a slow-retry probe attempt.  Sent by the dormant wake-up task
    /// after sleeping for one jittered [`slow_retry_interval`].
    DormantProbe,
    /// A lane health probe answered: the connection is alive after all, so the
    /// peer is slow rather than gone and keeps its connection.
    ProbeSucceeded,
    /// A lane health probe timed out or failed: the connection is dead.
    ProbeFailed,
    /// Query the current lane status.
    QueryStatus {
        reply: oneshot::Sender<LaneStatusReport>,
    },
    /// Gracefully shut down the actor loop.
    #[allow(dead_code)] // used in tests; part of actor API
    Shutdown,
}

/// One dispatched request: resolves to the `SendComplete` / `FireComplete`
/// command the actor handles when the request ends.
type InFlightRpc = Pin<Box<dyn Future<Output = LaneCommand> + Send>>;

/// The lane's stream window: how many requests are dispatched, and the
/// requests themselves.
///
/// A dispatched request is a future polled by the actor loop, not a task of
/// its own. The task used to give three things, kept here:
///
/// - **The actor is never blocked by a request.** The loop polls `rpcs`
///   beside its mailbox, so every request and every command makes progress.
/// - **A dispatched request runs to its end.** `RpcClient::send_with_timeout`
///   is not cancel-safe. When the loop exits, [`finish_in_flight`] moves the
///   requests still running to a task.
/// - **A panic stays in its request.** [`rpc_outcome`] answers a panicking
///   request with an error, so the actor survives and the stream slot and the
///   process-wide in-flight count are released (a panicking task leaked both).
///
/// The slot count itself is [`DirectPath`]'s, shared with the data lane's
/// direct send path.
struct StreamWindow {
    rpcs: FuturesUnordered<InFlightRpc>,
}

/// The result of one request future, with a panic turned into an error.
pub(crate) async fn rpc_outcome<T>(
    lane: Lane,
    request: impl Future<Output = Result<T>>,
) -> Result<T> {
    match AssertUnwindSafe(request).catch_unwind().await {
        Ok(result) => result,
        Err(_panic) => {
            tracing::error!(?lane, "lane request panicked; answered as a failed request");
            Err(NetError::Protocol(format!(
                "{lane:?} lane request panicked"
            )))
        }
    }
}

/// Drive the requests still in flight when the actor loop exits. Their
/// callers are answered `LaneShutdown` as each request ends: the reply
/// sender is dropped with the finished command, exactly as when a request
/// task could no longer reach the stopped actor.
fn finish_in_flight(lane: Lane, ctx: &ActorReconnectContext, window: StreamWindow) {
    let mut rpcs = window.rpcs;
    if rpcs.is_empty() {
        return;
    }
    tracing::debug!(
        ?lane,
        peer = %ctx.peer_host,
        in_flight = rpcs.len(),
        "lane actor stopped with requests in flight; finishing them on a task"
    );
    ctx.task_pool
        .spawn(async move { while rpcs.next().await.is_some() {} });
}

enum PendingLaneCommand {
    Send {
        msg: Message,
        timeout: Duration,
        reply: oneshot::Sender<Result<Message>>,
        enqueued_at: tokio::time::Instant,
    },
    Fire {
        msg: Message,
        timeout: Duration,
        reply: oneshot::Sender<Result<()>>,
        enqueued_at: tokio::time::Instant,
    },
}

/// What to do with a queued request when a stream slot is free for it.
enum QueuedVerdict {
    /// Send it with this much of its budget left.
    Dispatch(Duration),
    /// The caller dropped its reply receiver: nobody is waiting.
    Abandoned,
    /// Its whole budget was spent queued.
    Expired { queued: Duration },
}

/// Decide a queued request's fate. A request whose caller gave up is never
/// written to the peer, and one whose budget ran out while queued is answered
/// `Timeout` without being sent (D2): delivering either only adds load to a
/// peer that is already the bottleneck.
fn queued_verdict(
    reply_closed: bool,
    timeout: Duration,
    enqueued_at: tokio::time::Instant,
) -> QueuedVerdict {
    if reply_closed {
        return QueuedVerdict::Abandoned;
    }
    let queued = enqueued_at.elapsed();
    match timeout.checked_sub(queued) {
        Some(remaining) if !remaining.is_zero() => QueuedVerdict::Dispatch(remaining),
        _ => QueuedVerdict::Expired { queued },
    }
}

fn expired_in_queue_error(lane: Lane, timeout: Duration, queued: Duration) -> NetError {
    NetError::Timeout(format!(
        "{lane:?} lane request spent {queued:?} of its {timeout:?} budget queued; not sent"
    ))
}

// ---------------------------------------------------------------------------
// Status
// ---------------------------------------------------------------------------

/// Snapshot of a lane's current state, returned by [`LaneHandle::query_status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaneStatusReport {
    Connected,
    Reconnecting,
    /// The lane is in the slow-retry phase: the fast reconnect cycles were
    /// exhausted. It probes the peer once per [`slow_retry_interval`] (plus
    /// jitter) for as long as the lane exists.
    Dormant,
    /// Kept for legacy callers; the actor never transitions to this in normal
    /// operation — use `Dormant` instead.
    Failed,
}

// ---------------------------------------------------------------------------
// LaneHandle
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Thread reaping
// ---------------------------------------------------------------------------

/// Wakes a lane actor's dedicated OS thread when the last [`LaneHandle`] is
/// dropped, so that a pool which is created but never installed (a dial that
/// times out, a cancelled `spawn_tracked`, a retry that supersedes it) does not
/// leave its thread — and its single-threaded tokio runtime — alive forever.
///
/// [`LaneHandle::shutdown`] remains the graceful path: it delivers
/// `LaneCommand::Shutdown` so the actor can drain. This is the backstop for the
/// path that never gets to call it. It is only safe because the actor's own
/// `ActorReconnectContext` holds a handle clone, so "sender count reaches zero"
/// can never be used as the signal — the reaper is explicit instead.
pub(crate) struct ThreadReaper {
    notify: Notify,
    cancelled: Arc<AtomicBool>,
    /// Live [`LaneHandle`] clones. Reaching zero is the only condition under
    /// which a dropped handle asks the thread to exit — a *temporary* clone
    /// dropped while the pool still holds one must not kill a healthy actor.
    handles: AtomicUsize,
}

impl ThreadReaper {
    fn new(cancelled: Arc<AtomicBool>) -> Self {
        Self {
            notify: Notify::new(),
            cancelled,
            handles: AtomicUsize::new(0),
        }
    }

    /// Register a new handle clone against this reaper.
    fn acquire(self: &Arc<Self>) -> Arc<HandleGuard> {
        self.handles.fetch_add(1, Ordering::AcqRel);
        Arc::new(HandleGuard {
            reaper: Arc::clone(self),
        })
    }

    /// Release a handle clone; wake the thread if it was the last one.
    fn release(&self) {
        if self.handles.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.cancelled.store(true, Ordering::Release);
            self.notify.notify_one();
        }
    }

    /// Resolve once the last handle is dropped.
    pub(crate) async fn wait(&self) {
        self.notify.notified().await;
    }

    /// Whether the thread has been asked to exit.
    pub(crate) fn is_woken(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

/// One handle clone's registration, held inside its [`LaneHandle`]. Counting
/// lives here (not in the handle) because [`LaneHandle`] derives `Clone`: a
/// derived clone would copy the count, whereas `Arc::clone` of a guard shares
/// it. Releasing through the guard keeps the count exact under every clone.
pub(crate) struct HandleGuard {
    reaper: Arc<ThreadReaper>,
}

impl Drop for HandleGuard {
    fn drop(&mut self) {
        self.reaper.release();
    }
}

/// Cancel-safe handle for sending commands to a lane actor.
///
/// `Clone` is cheap (just an `mpsc::Sender` clone + a `Lane` copy).
/// All methods use `reserve().await` + `permit.send()` for cancel safety:
/// if a caller is cancelled between reserving a slot and sending the command,
/// the permit is simply dropped — no half-sent state.
///
/// For a pooled (Raft lane) actor the handle also carries a shared
/// `HandleGuard`, which drops exactly once — when the last handle goes away —
/// and wakes the actor's reaper. The actor's own `ActorReconnectContext` clone
/// deliberately carries **no** guard, so it does not hold the count open.
#[derive(Clone)]
pub struct LaneHandle {
    tx: mpsc::Sender<LaneCommand>,
    lane: Lane,
    default_timeout: Duration,
    cancelled: Arc<AtomicBool>,
    /// State shared with the actor: the stream window, and on the data lane
    /// the direct send path.
    direct: Arc<DirectPath>,
    /// `None` for actors that run on a runtime owned elsewhere (a `TaskPool`);
    /// only the pooled Raft lane actor needs reaping.
    _guard: Option<Arc<HandleGuard>>,
}

impl LaneHandle {
    /// Which lane this handle targets.
    #[allow(dead_code)] // used in tests; part of actor API
    pub fn lane(&self) -> Lane {
        self.lane
    }
    pub fn cancel_token(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancelled)
    }

    /// The thread reaper this actor is registered with, if it is a
    /// dedicated-thread (Raft lane) actor. Test-only accessor.
    #[cfg(test)]
    pub(crate) fn reaper(&self) -> Option<Arc<ThreadReaper>> {
        self._guard.as_ref().map(|guard| Arc::clone(&guard.reaper))
    }

    /// Send a request/response message through the lane actor.
    ///
    /// Uses `reserve().await` + `permit.send()` for cancel safety.
    /// Falls back to `lane.timeout()` when `timeout_override` is `None`.
    pub(crate) async fn send(
        &self,
        msg: Message,
        timeout_override: Option<Duration>,
    ) -> Result<Message> {
        let timeout = timeout_override.unwrap_or(self.default_timeout);
        let shut_down = self.cancelled.load(Ordering::Acquire);
        if let Some(client) = self.direct.try_begin(&msg, shut_down) {
            // Connected, nothing queued, a slot taken: send it here rather
            // than through the actor (see `lane_direct`).
            return send_direct(Arc::clone(&self.direct), client, msg, timeout).await;
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        // The budget starts now, before any wait for the lane (D2).
        let enqueued_at = tokio::time::Instant::now();

        // Reserve a slot in the channel — cancel-safe because dropping the
        // permit before calling `permit.send()` simply releases the slot.
        let started = Instant::now();
        let permit = self
            .tx
            .reserve()
            .await
            .map_err(|_| NetError::lane_shutdown())?;
        metrics::record_lane_queue_wait(self.lane, started.elapsed());
        let capacity = self.tx.max_capacity();
        metrics::observe_lane_queue(
            self.lane,
            capacity.saturating_sub(self.tx.capacity()),
            capacity,
        );
        permit.send(LaneCommand::Send {
            msg,
            timeout,
            enqueued_at,
            reply: reply_tx,
        });

        reply_rx.await.map_err(|_| NetError::lane_shutdown())?
    }

    /// Fire-and-forget a message through the lane actor.
    ///
    /// Uses `reserve().await` + `permit.send()` for cancel safety.
    pub(crate) async fn fire(
        &self,
        msg: Message,
        timeout_override: Option<Duration>,
    ) -> Result<()> {
        let timeout = timeout_override.unwrap_or(self.default_timeout);
        let (reply_tx, reply_rx) = oneshot::channel();
        let enqueued_at = tokio::time::Instant::now();

        let started = Instant::now();
        let permit = self
            .tx
            .reserve()
            .await
            .map_err(|_| NetError::lane_shutdown())?;
        metrics::record_lane_queue_wait(self.lane, started.elapsed());
        let capacity = self.tx.max_capacity();
        metrics::observe_lane_queue(
            self.lane,
            capacity.saturating_sub(self.tx.capacity()),
            capacity,
        );
        permit.send(LaneCommand::Fire {
            msg,
            timeout,
            enqueued_at,
            reply: reply_tx,
        });

        reply_rx.await.map_err(|_| NetError::lane_shutdown())?
    }

    /// Attempt to swap in a new RPC client (best-effort, non-blocking).
    pub(crate) fn try_swap_client(&self, client: RpcClient) {
        if let Err(e) = self.tx.try_send(LaneCommand::SwapClient(client)) {
            tracing::error!(%e, "net: lane command send failed");
        }
    }

    /// Transition a connected lane to reconnecting after its TCP client dies.
    pub(crate) fn mark_reconnecting(&self) {
        if let Err(e) = self.tx.try_send(LaneCommand::ConnectionLost) {
            tracing::error!(%e, "net: lane command send failed");
        }
    }

    /// Signal that a `connect_with_retry` cycle was exhausted.
    ///
    /// `exhaustion_count` is the count that was current when the retry task
    /// was spawned; the actor uses it to discard stale signals.
    pub fn mark_failed(&self, exhaustion_count: u32) {
        if let Err(e) = self
            .tx
            .try_send(LaneCommand::MarkFailed { exhaustion_count })
        {
            tracing::error!(%e, "net: lane command send failed");
        }
    }

    /// Trigger a dormant probe attempt (best-effort, non-blocking).
    pub(crate) fn trigger_dormant_probe(&self) {
        if let Err(e) = self.tx.try_send(LaneCommand::DormantProbe) {
            tracing::error!(%e, "net: dormant probe command send failed");
        }
    }

    /// Query the current lane status.
    pub async fn query_status(&self) -> Result<LaneStatusReport> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let permit = self
            .tx
            .reserve()
            .await
            .map_err(|_| NetError::lane_shutdown())?;
        permit.send(LaneCommand::QueryStatus { reply: reply_tx });
        reply_rx.await.map_err(|_| NetError::lane_shutdown())
    }

    /// Request a graceful shutdown of the actor loop.
    #[allow(dead_code)] // used in tests; part of actor API
    pub async fn shutdown(&self) {
        self.cancelled.store(true, Ordering::Relaxed);
        let _ = self.tx.send(LaneCommand::Shutdown).await;
    }
}

// ---------------------------------------------------------------------------
// ActorReconnectContext
// ---------------------------------------------------------------------------

/// Everything needed to drive reconnection from within the actor.
///
/// Cloned into alive-watcher closures so a fresh reconnect can be kicked off
/// whenever the underlying TCP connection drops.
#[derive(Clone)]
pub struct ActorReconnectContext {
    pub lane: Lane,
    pub config: Arc<NetConfig>,
    pub local_host_id: Uuid,
    /// Peer address as a hostname:port or IP:port string.
    /// Stored as a string (not a resolved `SocketAddr`) so DNS is re-resolved on
    /// every reconnect attempt, allowing container restarts with new IPs to
    /// reconnect without requiring a restart on this side.
    pub peer_host: String,
    pub tls_connector: Option<Arc<tokio_rustls::TlsConnector>>,
    pub handle: LaneHandle,
    pub cancelled: Arc<AtomicBool>,
    pub task_pool: TaskPool,
}

impl ActorReconnectContext {
    /// Spawn a background task that runs `connect_with_retry`.
    ///
    /// On success, delivers `SwapClient` to the actor.
    /// On exhaustion, calls `handle.mark_failed(exhaustion_count)`.
    pub(crate) fn spawn_reconnect(&self, exhaustion_count: u32) {
        let ctx = self.clone();
        self.task_pool.spawn(async move {
            if ctx.cancelled.load(Ordering::Relaxed) {
                return;
            }
            let result = connect_with_retry_cancelable(
                Arc::clone(&ctx.config),
                ctx.local_host_id,
                &ctx.peer_host,
                ctx.lane,
                ctx.tls_connector.clone(),
                Some(Arc::clone(&ctx.cancelled)),
                ctx.task_pool.clone(),
            )
            .await;

            if ctx.cancelled.load(Ordering::Relaxed) {
                return;
            }
            match result {
                Some(client) => {
                    ctx.handle.try_swap_client(client);
                }
                None => {
                    ctx.handle.mark_failed(exhaustion_count);
                }
            }
        });
    }

    /// Schedule a slow-retry probe after sleeping for one jittered
    /// [`slow_retry_interval`].
    ///
    /// The probe is triggered by sending `DormantProbe` to the actor, which
    /// then decides whether to fire a connection attempt.
    pub(crate) fn spawn_dormant_probe(&self) {
        let handle = self.handle.clone();
        let cancelled = Arc::clone(&self.cancelled);
        self.task_pool.spawn(async move {
            tokio::time::sleep(with_jitter(slow_retry_interval())).await;
            if cancelled.load(Ordering::Relaxed) {
                return;
            }
            handle.trigger_dormant_probe();
        });
    }
}

// ---------------------------------------------------------------------------
// Spawn + actor loop
// ---------------------------------------------------------------------------

/// Spawn a lane actor and return a [`LaneHandle`] for interacting with it.
///
/// The `ctx_builder` closure receives the freshly-created [`LaneHandle`] and
/// must return an [`ActorReconnectContext`].  This resolves the circular
/// dependency: the actor needs a handle to itself (via the reconnect context)
/// but the handle is only available after the channel is created.
pub fn spawn_lane_actor(
    lane: Lane,
    initial_state: LaneState,
    ctx_builder: impl FnOnce(LaneHandle) -> ActorReconnectContext,
) -> LaneHandle {
    spawn_lane_actor_with_timeout(lane, initial_state, lane.timeout(), ctx_builder)
}

pub fn spawn_lane_actor_with_timeout(
    lane: Lane,
    initial_state: LaneState,
    default_timeout: Duration,
    ctx_builder: impl FnOnce(LaneHandle) -> ActorReconnectContext,
) -> LaneHandle {
    let (tx, rx) = mpsc::channel(lane_channel_capacity());
    let handle = LaneHandle {
        direct: Arc::new(DirectPath::new(lane, tx.downgrade())),
        tx,
        lane,
        default_timeout,
        cancelled: Arc::new(AtomicBool::new(false)),
        _guard: None,
    };
    let ctx = ctx_builder(handle.clone());
    handle
        .direct
        .arm(&ctx.config, ctx.task_pool.clone(), &initial_state);
    ctx.task_pool
        .spawn(lane_actor_loop(lane, initial_state, rx, ctx.clone(), None));
    handle
}

pub(crate) fn spawn_lane_actor_on_pool_with_timeout(
    lane: Lane,
    initial_state: LaneState,
    default_timeout: Duration,
    task_pool: TaskPool,
    ctx_builder: impl FnOnce(LaneHandle) -> ActorReconnectContext,
) -> LaneHandle {
    let (tx, rx) = mpsc::channel(lane_channel_capacity());
    let handle = LaneHandle {
        direct: Arc::new(DirectPath::new(lane, tx.downgrade())),
        tx,
        lane,
        default_timeout,
        cancelled: Arc::new(AtomicBool::new(false)),
        _guard: None,
    };
    let ctx = ctx_builder(handle.clone());
    handle
        .direct
        .arm(&ctx.config, ctx.task_pool.clone(), &initial_state);
    task_pool.spawn(lane_actor_loop(lane, initial_state, rx, ctx, None));
    handle
}

/// Spawns a lane actor for the Raft lane, **assigned** to the fixed-width
/// [`crate::lane_thread_pool::LaneThreadPool`] rather than given a dedicated OS
/// thread per dial.
///
/// The isolation that motivated the dedicated thread (`0af43df8`: Raft
/// heartbeats must not be starved by data-path saturation) is preserved — the
/// pool threads run nothing but Raft lane actors, so a saturated `data-rt` still
/// cannot delay a heartbeat. What changes is the *shape*: the thread count is
/// now a tunable constant (`FERROSA_RAFT_LANE_POOL_THREADS`, default 2) instead
/// of one thread per dial that leaks whenever a pool is created and dropped
/// before `add_peer`.
///
/// The actor loop logic is identical to [`spawn_lane_actor`]; only the execution
/// context differs.
#[allow(dead_code)]
pub(crate) fn spawn_raft_lane_actor(
    lane: Lane,
    initial_state: LaneState,
    peer_label: String,
    ctx_builder: impl FnOnce(LaneHandle) -> ActorReconnectContext + Send + 'static,
) -> LaneHandle {
    spawn_raft_lane_actor_with_timeout(lane, initial_state, lane.timeout(), peer_label, ctx_builder)
}

pub(crate) fn spawn_raft_lane_actor_with_timeout(
    lane: Lane,
    initial_state: LaneState,
    default_timeout: Duration,
    _peer_label: String,
    ctx_builder: impl FnOnce(LaneHandle) -> ActorReconnectContext + Send + 'static,
) -> LaneHandle {
    let (tx, rx) = mpsc::channel(lane_channel_capacity());
    let cancelled = Arc::new(AtomicBool::new(false));
    let reaper = Arc::new(ThreadReaper::new(Arc::clone(&cancelled)));
    let handle = LaneHandle {
        direct: Arc::new(DirectPath::new(lane, tx.downgrade())),
        tx,
        lane,
        default_timeout,
        cancelled,
        _guard: Some(reaper.acquire()),
    };
    // The context gets a handle clone WITHOUT a guard. Its `ctx_builder`
    // typically retains the handle inside `ActorReconnectContext`, and the
    // actor loop owns that context until it exits — so a counting guard here
    // would never drop and the count could never reach zero. Excluding the
    // context clone is what makes "all handles dropped" reachable; the loop
    // only exits on `Shutdown` or channel close, and the reaper is the backstop
    // for the pool that never gets to send either.
    let mut ctx_handle = handle.clone();
    ctx_handle._guard = None;
    let ctx = ctx_builder(ctx_handle);
    handle
        .direct
        .arm(&ctx.config, ctx.task_pool.clone(), &initial_state);

    // Assign the actor to the pool instead of spawning a thread. A worker hosts
    // several actors concurrently (they are network-wait dominated), so the pool
    // may be narrower than the peer count. The reaper still races the loop so a
    // pool dropped before `add_peer` releases its actor slot promptly.
    crate::lane_thread_pool::lane_thread_pool().assign(async move {
        tokio::select! {
            _ = lane_actor_loop(lane, initial_state, rx, ctx, Some(Arc::clone(&reaper))) => {}
            _ = reaper.wait() => {}
        }
    });

    handle
}

/// The core actor loop.  Owns `LaneState` exclusively — no mutex required.
///
/// Processes commands sequentially from the mpsc receiver until `Shutdown`
/// is received or the channel is closed.
async fn lane_actor_loop(
    lane: Lane,
    mut state: LaneState,
    mut rx: mpsc::Receiver<LaneCommand>,
    ctx: ActorReconnectContext,
    reaper: Option<Arc<ThreadReaper>>,
) {
    let stream_limit = ctx.config.max_streams_per_lane.max(1);
    let pending_stream_capacity = lane_pending_stream_capacity();
    let direct = Arc::clone(&ctx.handle.direct);
    let mut window = StreamWindow {
        rpcs: FuturesUnordered::new(),
    };
    let mut pending_streams = VecDeque::new();
    let mut dispatch_retry_scheduled = false;
    let mut carried = None;
    // Per-RPC outcomes fed back into connection health. A half-open socket has
    // no clean close for the alive watcher to observe, so this is the only
    // signal that the peer has stopped answering.
    let mut health = LaneHealth::default();

    // The node this lane was opened to. Every later reconnect must reach the
    // same node: a different one that took over the address (container IP
    // reuse) is refused rather than silently swapped in.
    let expected_peer = match &state {
        LaneState::Connected(client) => Some(client.peer_host_id()),
        LaneState::Reconnecting { .. } | LaneState::Dormant => None,
    };
    let mut identity_refusal_logged = false;

    // If initial state is Connected, attach an alive watcher immediately.
    if let LaneState::Connected(ref client) = state {
        watch_connection(client, &ctx);
    }

    loop {
        // Exit as soon as every external handle is gone. The reaper's flag is
        // *polled*, not awaited: `Notify::notified()` only registers a waiter
        // when it is first polled, and this thread's runtime may not poll it
        // promptly, so a release that lands before the first poll could be
        // missed and the thread stranded — exactly what the reaper exists to
        // prevent. One wake per 50 ms at idle, on the raft lane only.
        let cmd = if let Some(cmd) = carried.take() {
            cmd
        } else {
            tokio::select! {
                maybe = rx.recv() => match maybe {
                    Some(cmd) => cmd,
                    // All senders gone. The raft actor's context holds one, so this
                    // is the pooled/plain actors' exit path, unchanged.
                    None => break,
                },
                // A dispatched request ended: handled like any other command.
                Some(done) = window.rpcs.next(), if !window.rpcs.is_empty() => done,
                _ = async {
                    match &reaper {
                        Some(reaper) => loop {
                            if reaper.is_woken() {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        },
                        None => std::future::pending::<()>().await,
                    }
                } => break,
            }
        };
        match cmd {
            LaneCommand::Send {
                msg,
                timeout,
                enqueued_at,
                reply,
            } => {
                if pending_streams.len() >= pending_stream_capacity {
                    if lane == Lane::Data {
                        metrics::record_data_lane_rejected();
                    }
                    let _ = reply.send(Err(NetError::overloaded()));
                    continue;
                }
                push_pending_stream(
                    lane,
                    &mut pending_streams,
                    PendingLaneCommand::Send {
                        msg,
                        timeout,
                        reply,
                        enqueued_at,
                    },
                );
                if lane == Lane::Data
                    && matches!(
                        pending_streams.back(),
                        Some(PendingLaneCommand::Send {
                            msg: Message::MutationForward(_),
                            ..
                        })
                    )
                    && matches!(&state, LaneState::Connected(c) if groups_enabled(c, &ctx.config))
                {
                    while pending_streams.len() < pending_stream_capacity.min(8) {
                        match rx.try_recv() {
                            Ok(LaneCommand::Send {
                                msg: msg @ Message::MutationForward(_),
                                timeout,
                                enqueued_at,
                                reply,
                            }) => push_pending_stream(
                                lane,
                                &mut pending_streams,
                                PendingLaneCommand::Send {
                                    msg,
                                    timeout,
                                    enqueued_at,
                                    reply,
                                },
                            ),
                            Ok(other) => {
                                carried = Some(other);
                                break;
                            }
                            Err(_) => break,
                        }
                    }
                }
                dispatch_retry_scheduled = dispatch_stream_window(
                    &state,
                    lane,
                    &ctx,
                    stream_limit,
                    &mut window,
                    &mut pending_streams,
                    dispatch_retry_scheduled,
                );
            }
            LaneCommand::Fire {
                msg,
                timeout,
                enqueued_at,
                reply,
            } => {
                if pending_streams.len() >= pending_stream_capacity {
                    if lane == Lane::Data {
                        metrics::record_data_lane_rejected();
                    }
                    let _ = reply.send(Err(NetError::overloaded()));
                    continue;
                }
                push_pending_stream(
                    lane,
                    &mut pending_streams,
                    PendingLaneCommand::Fire {
                        msg,
                        timeout,
                        reply,
                        enqueued_at,
                    },
                );
                dispatch_retry_scheduled = dispatch_stream_window(
                    &state,
                    lane,
                    &ctx,
                    stream_limit,
                    &mut window,
                    &mut pending_streams,
                    dispatch_retry_scheduled,
                );
            }
            LaneCommand::SendComplete { result, reply } => {
                direct.release_slot();
                let action = note_lane_outcome(&mut health, &result, lane, &ctx.peer_host);
                let _ = reply.send(result);
                match action {
                    LaneAction::Probe => spawn_lane_probe(&ctx),
                    LaneAction::Reconnect => {
                        condemn_lane(&mut state, &mut pending_streams, lane, &ctx)
                    }
                    LaneAction::None => {}
                }
                dispatch_retry_scheduled = dispatch_stream_window(
                    &state,
                    lane,
                    &ctx,
                    stream_limit,
                    &mut window,
                    &mut pending_streams,
                    dispatch_retry_scheduled,
                );
            }
            LaneCommand::FireComplete { result, reply } => {
                direct.release_slot();
                let action = note_lane_outcome(&mut health, &result, lane, &ctx.peer_host);
                let _ = reply.send(result);
                match action {
                    LaneAction::Probe => spawn_lane_probe(&ctx),
                    LaneAction::Reconnect => {
                        condemn_lane(&mut state, &mut pending_streams, lane, &ctx)
                    }
                    LaneAction::None => {}
                }
                dispatch_retry_scheduled = dispatch_stream_window(
                    &state,
                    lane,
                    &ctx,
                    stream_limit,
                    &mut window,
                    &mut pending_streams,
                    dispatch_retry_scheduled,
                );
            }
            LaneCommand::DirectOutcome { ok } => {
                // The request already released its slot; only health is left.
                match note_outcome(&mut health, ok, lane, &ctx.peer_host) {
                    LaneAction::Probe => spawn_lane_probe(&ctx),
                    LaneAction::Reconnect => {
                        condemn_lane(&mut state, &mut pending_streams, lane, &ctx)
                    }
                    LaneAction::None => {}
                }
            }
            LaneCommand::DispatchPending => {
                dispatch_retry_scheduled = false;
                dispatch_retry_scheduled = dispatch_stream_window(
                    &state,
                    lane,
                    &ctx,
                    stream_limit,
                    &mut window,
                    &mut pending_streams,
                    dispatch_retry_scheduled,
                );
            }
            LaneCommand::SwapClient(new_client) => {
                if let Some(expected) = expected_peer {
                    let answered_by = new_client.peer_host_id();
                    if answered_by != expected {
                        // One line per refusal episode, not per attempt: the
                        // retry machinery keeps dialing until the right node
                        // answers.
                        if !identity_refusal_logged {
                            identity_refusal_logged = true;
                            tracing::error!(
                                ?lane,
                                peer = %ctx.peer_host,
                                %expected,
                                %answered_by,
                                "reconnect refused: peer identity mismatch; the address is now \
                                 answered by a different node. Retrying until the expected node returns"
                            );
                        }
                        drop(new_client);
                        match &state {
                            LaneState::Dormant => ctx.spawn_dormant_probe(),
                            LaneState::Reconnecting {
                                exhaustion_count, ..
                            } => ctx.handle.mark_failed(*exhaustion_count),
                            LaneState::Connected(_) => {}
                        }
                        continue;
                    }
                }
                identity_refusal_logged = false;
                health.record_success(Instant::now());
                if matches!(state, LaneState::Dormant) {
                    dec_dormant_peer_count();
                    tracing::info!(
                        ?lane,
                        peer = %ctx.peer_host,
                        "lane reconnected after slow-retry"
                    );
                } else {
                    tracing::info!(?lane, peer = %ctx.peer_host, "lane reconnected");
                }
                watch_connection(&new_client, &ctx);
                direct.publish_client(Some(&new_client));
                state = LaneState::Connected(Box::new(new_client));
                dispatch_retry_scheduled = dispatch_stream_window(
                    &state,
                    lane,
                    &ctx,
                    stream_limit,
                    &mut window,
                    &mut pending_streams,
                    dispatch_retry_scheduled,
                );
            }
            LaneCommand::ConnectionLost => {
                if matches!(state, LaneState::Connected(_)) {
                    begin_reconnect(&mut state, &mut pending_streams, lane, &ctx);
                }
            }
            LaneCommand::MarkFailed { exhaustion_count } => {
                let current_exhaustion = match &state {
                    LaneState::Reconnecting {
                        exhaustion_count: ec,
                        ..
                    } => *ec,
                    // If the lane is already Connected or Dormant, this is a
                    // stale signal from a reconnect task that raced.
                    LaneState::Connected(_) | LaneState::Dormant => {
                        tracing::debug!(?lane, "ignoring MarkFailed: lane is not Reconnecting");
                        continue;
                    }
                };

                // Ignore stale signals from earlier exhaustion cycles.
                if exhaustion_count < current_exhaustion {
                    tracing::debug!(
                        ?lane,
                        signal_exhaustion = exhaustion_count,
                        current_exhaustion,
                        "ignoring stale MarkFailed signal"
                    );
                    continue;
                }

                let next_exhaustion = current_exhaustion + 1;

                if next_exhaustion >= DORMANT_AFTER_EXHAUSTIONS {
                    tracing::warn!(
                        ?lane,
                        peer = %ctx.peer_host,
                        exhaustion_count = next_exhaustion,
                        probe_interval = ?slow_retry_interval(),
                        "lane entering slow-retry: fast reconnect cycles exhausted; probing \
                         until the peer returns"
                    );
                    state = LaneState::Dormant;
                    inc_dormant_peer_count();
                    ctx.spawn_dormant_probe();
                } else {
                    tracing::warn!(
                        ?lane,
                        peer = %ctx.peer_host,
                        exhaustion_count = next_exhaustion,
                        remaining_before_dormant = DORMANT_AFTER_EXHAUSTIONS - next_exhaustion,
                        "lane reconnection exhausted, scheduling retry cycle"
                    );
                    state = LaneState::Reconnecting {
                        attempt: 0,
                        exhaustion_count: next_exhaustion,
                    };
                    let retry_ctx = ctx.clone();
                    ctx.task_pool.spawn(async move {
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        retry_ctx.spawn_reconnect(next_exhaustion);
                    });
                }
            }
            LaneCommand::DormantProbe => {
                // Only act if still dormant; discard if we've already recovered.
                if !matches!(state, LaneState::Dormant) {
                    tracing::debug!(?lane, "ignoring DormantProbe: lane not dormant");
                    continue;
                }
                tracing::debug!(?lane, peer = %ctx.peer_host, "dormant probe firing");
                let probe_ctx = ctx.clone();
                ctx.task_pool.spawn(async move {
                    if probe_ctx.cancelled.load(Ordering::Relaxed) {
                        return;
                    }
                    let result = connect_once_cancelable(
                        Arc::clone(&probe_ctx.config),
                        probe_ctx.local_host_id,
                        &probe_ctx.peer_host,
                        probe_ctx.lane,
                        probe_ctx.tls_connector.clone(),
                        Some(Arc::clone(&probe_ctx.cancelled)),
                        probe_ctx.task_pool.clone(),
                    )
                    .await;
                    if probe_ctx.cancelled.load(Ordering::Relaxed) {
                        return;
                    }
                    match result {
                        Some(client) => {
                            probe_ctx.handle.try_swap_client(client);
                        }
                        None => {
                            // Probe failed; schedule the next one.
                            probe_ctx.spawn_dormant_probe();
                        }
                    }
                });
            }
            LaneCommand::ProbeSucceeded => note_probe_succeeded(&mut health, lane, &ctx.peer_host),
            LaneCommand::ProbeFailed => {
                if health.probe_failed() == LaneAction::Reconnect {
                    tracing::warn!(
                        ?lane,
                        peer = %ctx.peer_host,
                        "lane probe failed; the peer is unreachable, reconnecting"
                    );
                    condemn_lane(&mut state, &mut pending_streams, lane, &ctx);
                }
            }
            LaneCommand::QueryStatus { reply } => {
                let report = match &state {
                    LaneState::Connected(_) => LaneStatusReport::Connected,
                    LaneState::Reconnecting { .. } => LaneStatusReport::Reconnecting,
                    LaneState::Dormant => LaneStatusReport::Dormant,
                };
                let _ = reply.send(report);
            }
            LaneCommand::Shutdown => {
                if matches!(state, LaneState::Dormant) {
                    dec_dormant_peer_count();
                }
                tracing::info!(?lane, "lane actor: shutting down");
                break;
            }
        }
        direct.publish_health(health.is_clear());
    }
    direct.publish_client(None);

    // Channel closed without explicit Shutdown — clean up dormant count.
    if matches!(state, LaneState::Dormant) {
        dec_dormant_peer_count();
    }
    finish_in_flight(lane, &ctx, window);
    drop(pending_streams);
    refuse_late_commands(lane, &ctx, rx).await;
}

/// Answer everything still headed for a stopped lane's mailbox.
///
/// A caller reserves its slot and then posts. One that reserved before the
/// lane stopped can post after it, and dropping the receiver empties the
/// mailbox only once: a later command stayed there for as long as any handle
/// lived, holding its reply sender, so the caller waited forever. After
/// `close`, `recv` ends only when every reserved slot is used or released.
/// No slot is held across an await, so that is at once. Dropping a command
/// drops its reply sender, which its caller reads as `LaneShutdown`.
async fn refuse_late_commands(
    lane: Lane,
    ctx: &ActorReconnectContext,
    mut rx: mpsc::Receiver<LaneCommand>,
) {
    rx.close();
    let mut refused = 0usize;
    while let Some(command) = rx.recv().await {
        drop(command);
        refused += 1;
    }
    if refused > 0 {
        tracing::debug!(?lane, peer = %ctx.peer_host, refused, "lane stopped; refused commands still queued for it");
    }
}

/// Dispatch queued lane commands while the per-peer/per-lane stream window has
/// capacity. The actor owns the window state, so this does not add a semaphore
/// or shared mutex on the hot path.
fn dispatch_stream_window(
    state: &LaneState,
    lane: Lane,
    ctx: &ActorReconnectContext,
    stream_limit: usize,
    window: &mut StreamWindow,
    pending_streams: &mut VecDeque<PendingLaneCommand>,
    retry_already_scheduled: bool,
) -> bool {
    let direct = &ctx.handle.direct;
    let client = match state {
        LaneState::Connected(c) => c.clone(),
        LaneState::Reconnecting { .. } | LaneState::Dormant => {
            fail_pending_streams_reconnecting(lane, pending_streams);
            direct.publish_queued(pending_streams.len());
            metrics::observe_lane_pending_streams(lane, pending_streams.len());
            return false;
        }
    };
    let mut retry_scheduled = false;

    // Published before trying for a slot: see `DirectPath::publish_queued`.
    direct.publish_queued(pending_streams.len());
    while !pending_streams.is_empty() && direct.try_acquire_slot(stream_limit) {
        let Some(pending) = pending_streams.pop_front() else {
            direct.release_slot();
            break;
        };

        match pending {
            PendingLaneCommand::Send {
                msg,
                timeout,
                reply,
                enqueued_at,
            } => {
                let remaining = match queued_verdict(reply.is_closed(), timeout, enqueued_at) {
                    QueuedVerdict::Dispatch(remaining) => remaining,
                    QueuedVerdict::Abandoned => {
                        direct.release_slot();
                        metrics::record_lane_abandoned_unsent(lane);
                        tracing::debug!(?lane, peer = %ctx.peer_host, "queued request abandoned by its caller; not sent");
                        continue;
                    }
                    QueuedVerdict::Expired { queued } => {
                        direct.release_slot();
                        metrics::record_lane_expired_in_queue(lane);
                        metrics::record_rpc_timeout(lane);
                        // The caller is still waiting (checked above); if it
                        // stops in this instant there is nobody left to tell.
                        let _ = reply.send(Err(expired_in_queue_error(lane, timeout, queued)));
                        continue;
                    }
                };
                if !metrics::try_start_rpc(lane, ctx.config.data_lane_max_in_flight) {
                    direct.release_slot();
                    // Requeued with its original `enqueued_at`: the wait for
                    // the process-wide cap also counts against its budget.
                    pending_streams.push_front(PendingLaneCommand::Send {
                        msg,
                        timeout,
                        reply,
                        enqueued_at,
                    });
                    metrics::observe_lane_pending_streams(lane, pending_streams.len());
                    if !retry_already_scheduled {
                        schedule_dispatch_retry(ctx);
                    }
                    retry_scheduled = true;
                    break;
                }

                metrics::record_lane_stream_wait(lane, enqueued_at.elapsed(), stream_limit);
                let client = client.clone();
                if lane == Lane::Data
                    && matches!(msg, Message::MutationForward(_))
                    && !pending_streams.is_empty()
                    && groups_enabled(&client, &ctx.config)
                {
                    if let Some((items, others)) = collect_group(
                        &msg,
                        timeout,
                        enqueued_at,
                        pending_streams,
                        ctx.config.max_frame_body_size as usize,
                    ) {
                        window.rpcs.push(Box::pin(send_group(
                            *client, items, others, reply, remaining,
                        )));
                        continue;
                    }
                }
                window.rpcs.push(Box::pin(async move {
                    let result =
                        rpc_outcome(lane, client.send_with_timeout(msg, lane, remaining)).await;
                    if matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_))) {
                        metrics::record_rpc_timeout(lane);
                    }
                    metrics::finish_rpc(lane);
                    LaneCommand::SendComplete { result, reply }
                }));
            }
            PendingLaneCommand::Fire {
                msg,
                timeout,
                reply,
                enqueued_at,
            } => {
                let remaining = match queued_verdict(reply.is_closed(), timeout, enqueued_at) {
                    QueuedVerdict::Dispatch(remaining) => remaining,
                    QueuedVerdict::Abandoned => {
                        direct.release_slot();
                        metrics::record_lane_abandoned_unsent(lane);
                        tracing::debug!(?lane, peer = %ctx.peer_host, "queued fire abandoned by its caller; not sent");
                        continue;
                    }
                    QueuedVerdict::Expired { queued } => {
                        direct.release_slot();
                        metrics::record_lane_expired_in_queue(lane);
                        metrics::record_rpc_timeout(lane);
                        let _ = reply.send(Err(expired_in_queue_error(lane, timeout, queued)));
                        continue;
                    }
                };
                if !metrics::try_start_rpc(lane, ctx.config.data_lane_max_in_flight) {
                    direct.release_slot();
                    pending_streams.push_front(PendingLaneCommand::Fire {
                        msg,
                        timeout,
                        reply,
                        enqueued_at,
                    });
                    metrics::observe_lane_pending_streams(lane, pending_streams.len());
                    if !retry_already_scheduled {
                        schedule_dispatch_retry(ctx);
                    }
                    retry_scheduled = true;
                    break;
                }

                metrics::record_lane_stream_wait(lane, enqueued_at.elapsed(), stream_limit);
                let client = client.clone();
                window.rpcs.push(Box::pin(async move {
                    let fire = async {
                        match tokio::time::timeout(remaining, client.fire(msg, lane)).await {
                            Ok(Ok(())) => Ok(()),
                            Ok(Err(e)) => Err(e),
                            Err(_elapsed) => {
                                Err(NetError::Timeout(format!("{lane:?} lane fire timeout")))
                            }
                        }
                    };
                    let result = rpc_outcome(lane, fire).await;
                    if matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_))) {
                        metrics::record_rpc_timeout(lane);
                    }
                    metrics::finish_rpc(lane);
                    LaneCommand::FireComplete { result, reply }
                }));
            }
        }
    }
    direct.publish_queued(pending_streams.len());
    metrics::observe_lane_pending_streams(lane, pending_streams.len());
    retry_scheduled
}

type Reply = oneshot::Sender<Result<Message>>;

fn groups_enabled(client: &RpcClient, config: &NetConfig) -> bool {
    config.advertised_capabilities
        & client.peer_capabilities()
        & crate::handshake::CAP_MUTATION_GROUP
        != 0
}

fn collect_group(
    first: &Message,
    timeout: Duration,
    start: tokio::time::Instant,
    queue: &mut VecDeque<PendingLaneCommand>,
    max: usize,
) -> Option<(Vec<bytes::Bytes>, Vec<Reply>)> {
    let Message::MutationForward(first) = first else {
        return None;
    };
    let mut len = 5 + first.len();
    let mut items = Vec::new();
    let mut others = Vec::new();
    while items.len() < 8 {
        let Some(PendingLaneCommand::Send {
            msg: Message::MutationForward(body),
            timeout: t,
            reply,
            enqueued_at,
        }) = queue.front()
        else {
            break;
        };
        len += 4 + body.len();
        if len > max
            || *t != timeout
            || *enqueued_at < start
            || reply.is_closed()
            || enqueued_at.elapsed() >= timeout
        {
            break;
        }
        if items.is_empty() {
            items.reserve_exact(8);
            others.reserve_exact(7);
            items.push(first.clone());
        }
        let Some(PendingLaneCommand::Send {
            msg: Message::MutationForward(body),
            reply,
            ..
        }) = queue.pop_front()
        else {
            unreachable!()
        };
        items.push(body);
        others.push(reply);
    }
    (!others.is_empty()).then_some((items, others))
}

#[test]
fn grouped_failures_retain_retry_class() {
    for error in [
        NetError::Timeout("peer".into()),
        NetError::reconnecting(),
        NetError::overloaded(),
        NetError::lane_shutdown(),
    ] {
        let sibling = sibling_error(&error);
        assert_eq!(
            std::mem::discriminant(error.kind()),
            std::mem::discriminant(sibling.kind())
        );
    }
}

// Every caller needs the original error class to make the same retry decision.
fn sibling_error(err: &NetError) -> NetError {
    use NetErrorKind::*;
    match err.kind() {
        Timeout(s) => NetError::Timeout(s.clone()),
        Reconnecting => NetError::reconnecting(),
        Overloaded => NetError::overloaded(),
        LaneShutdown => NetError::lane_shutdown(),
        Io(e) => NetError::Io(
            e.raw_os_error()
                .map(std::io::Error::from_raw_os_error)
                .unwrap_or_else(|| std::io::Error::new(e.kind(), e.to_string())),
        ),
        Protocol(s) => NetError::Protocol(s.clone()),
        PeerSuspected(id) => NetError::PeerSuspected(*id),
        FrameTooLarge { size, max } => FrameTooLarge {
            size: *size,
            max: *max,
        }
        .into(),
        InvalidLane(n) => NetError::InvalidLane(*n),
        UnknownMessageType(n) => NetError::UnknownMessageType(*n),
        HandshakeFailed(s) => NetError::HandshakeFailed(s.clone()),
        StartupFailed(s) => NetError::StartupFailed(s.clone()),
        RemoteHandlerFailed {
            msg_type,
            kind,
            detail,
        } => RemoteHandlerFailed {
            msg_type: *msg_type,
            kind: *kind,
            detail: detail.clone(),
        }
        .into(),
    }
}

/// Validate the entire response before notifying any caller. An all-success
/// response needs no results allocation. Only typed failures carry a body.
fn decode_group_ack(msg: Message, count: usize) -> Result<Option<Vec<Result<Message>>>> {
    use bytes::Buf;
    let invalid = || NetError::Protocol("invalid grouped acknowledgement".into());
    let Message::MutationAck(mut body) = msg else {
        return Err(invalid());
    };
    if body.len() == count && body.iter().all(|v| *v == 1) {
        return Ok(None);
    }
    let mut results = Vec::with_capacity(count);
    for _ in 0..count {
        let outcome = match body.try_get_u8().map_err(|_| invalid())? {
            0 => Err(NetError::Timeout(
                "replica withheld mutation acknowledgement".into(),
            )),
            1 => Ok(Message::MutationAck(bytes::Bytes::new())),
            2 => {
                let failure = crate::rpc::error_reply::RpcErrorReply::decode(&mut body)?;
                Err(NetErrorKind::RemoteHandlerFailed {
                    msg_type: crate::codec::MsgType::MutationForward,
                    kind: failure.kind,
                    detail: failure.detail,
                }
                .into())
            }
            _ => return Err(invalid()),
        };
        results.push(outcome);
    }
    if !body.is_empty() {
        return Err(invalid());
    }
    Ok(Some(results))
}

#[test]
fn group_ack_rejects_partial_trailing_and_unknown_statuses() {
    for bad in [&[1u8][..], &[1, 1, 1], &[1, 3], &[1, 2, 6, 0, 3, 65]] {
        assert!(
            decode_group_ack(Message::MutationAck(bytes::Bytes::copy_from_slice(bad)), 2).is_err()
        );
    }
}

async fn send_group(
    client: RpcClient,
    items: Vec<bytes::Bytes>,
    others: Vec<Reply>,
    reply: Reply,
    remaining: Duration,
) -> LaneCommand {
    let lane = Lane::Data;
    let response = rpc_outcome(
        lane,
        client.send_with_timeout(Message::MutationGroup(items), lane, remaining),
    )
    .await;
    metrics::finish_rpc(lane);
    let result = match response.and_then(|msg| decode_group_ack(msg, others.len() + 1)) {
        Ok(None) => {
            for tx in others {
                let _ = tx.send(Ok(Message::MutationAck(bytes::Bytes::new())));
            }
            Ok(Message::MutationAck(bytes::Bytes::new()))
        }
        Ok(Some(results)) => {
            let mut replies = results.into_iter();
            let first = replies.next().expect("validated nonempty group");
            for (tx, outcome) in others.into_iter().zip(replies) {
                let _ = tx.send(outcome);
            }
            first
        }
        Err(err) => {
            if matches!(err.kind(), NetErrorKind::Timeout(_)) {
                metrics::record_rpc_timeout(lane);
            }
            for tx in others {
                let _ = tx.send(Err(sibling_error(&err)));
            }
            Err(err)
        }
    };
    LaneCommand::SendComplete { result, reply }
}

fn push_pending_stream(
    lane: Lane,
    pending_streams: &mut VecDeque<PendingLaneCommand>,
    pending: PendingLaneCommand,
) {
    pending_streams.push_back(pending);
    metrics::observe_lane_pending_streams(lane, pending_streams.len());
}

fn schedule_dispatch_retry(ctx: &ActorReconnectContext) {
    let tx = ctx.handle.tx.clone();
    ctx.task_pool.spawn(async move {
        tokio::time::sleep(DATA_LANE_CAP_RETRY_DELAY).await;
        let _ = tx.send(LaneCommand::DispatchPending).await;
    });
}

/// Feed one RPC outcome into the lane's health.
///
/// Logs the edges of a failing episode only: a WARN at its first probe and one
/// INFO when a real round trip ends it, with the counts in between. A slow peer
/// that answers every probe while its RPCs time out is probed again after each
/// run of failures, and logging each cycle wrote ~134 lines a second
/// (t_d0727b01).
fn note_lane_outcome<T>(
    health: &mut LaneHealth,
    result: &Result<T>,
    lane: Lane,
    peer: &str,
) -> LaneAction {
    note_outcome(health, result.is_ok(), lane, peer)
}

/// [`note_lane_outcome`] for an outcome known only as success or failure.
fn note_outcome(health: &mut LaneHealth, ok: bool, lane: Lane, peer: &str) -> LaneAction {
    if ok {
        if let Some(episode) = health.record_success(Instant::now()) {
            tracing::info!(
                ?lane,
                peer = %peer,
                failures = episode.failures,
                probes = episode.probes,
                "lane recovered: a round trip succeeded after a failing episode"
            );
        }
        return LaneAction::None;
    }
    let action = health.record_failure(Instant::now());
    let first_probe = health.episode().is_some_and(|e| e.probes == 1);
    if action == LaneAction::Probe && !first_probe {
        tracing::debug!(?lane, peer = %peer, "lane still failing; probing again");
    } else if action == LaneAction::Probe {
        tracing::warn!(
            ?lane,
            peer = %peer,
            "lane failing repeatedly with no success in between; probing the connection before declaring \
             it dead — a half-open socket never signals its own death, so the alive watcher \
             cannot fire and every RPC would otherwise time out forever"
        );
    }
    action
}

/// Feed a successful health probe into the lane's health.
/// Reports the episode's first probe success only.
fn note_probe_succeeded(health: &mut LaneHealth, lane: Lane, peer: &str) {
    if health.probe_succeeded() {
        tracing::info!(
            ?lane,
            peer = %peer,
            "lane probe succeeded; keeping the connection — the peer is slow, not gone"
        );
    }
}

/// Probe a suspected lane on its existing connection.
///
/// The probe travels the lane's normal send path, so it exercises exactly the
/// path the timeouts came from. Its result is fed back to the actor, which
/// decides whether to keep the connection or hand the lane to the ladder.
fn spawn_lane_probe(ctx: &ActorReconnectContext) {
    let handle = ctx.handle.clone();
    let tx = ctx.handle.tx.clone();
    let cancelled = Arc::clone(&ctx.cancelled);
    ctx.task_pool.spawn(async move {
        if cancelled.load(Ordering::Relaxed) {
            return;
        }
        let probe = Message::Ping {
            nonce: 0,
            sent_at: 0,
        };
        let outcome = handle.send(probe, Some(lane_probe_timeout())).await;
        if cancelled.load(Ordering::Relaxed) {
            return;
        }
        let cmd = if outcome.is_ok() {
            LaneCommand::ProbeSucceeded
        } else {
            LaneCommand::ProbeFailed
        };
        let _ = tx.send(cmd).await;
    });
}

/// Move a connected lane to `Reconnecting` and fail its queued work.
///
/// Shared by the alive watcher (`ConnectionLost`) and the consecutive-failure
/// path, so a wedged lane enters exactly the same backoff/dormant ladder a clean
/// close would have taken it into.
fn begin_reconnect(
    state: &mut LaneState,
    pending_streams: &mut VecDeque<PendingLaneCommand>,
    lane: Lane,
    ctx: &ActorReconnectContext,
) {
    tracing::warn!(
        ?lane,
        peer = %ctx.peer_host,
        "lane connection lost; entering reconnecting state"
    );
    // Withdrawn first, so no direct request starts on a lost connection.
    ctx.handle.direct.publish_client(None);
    *state = LaneState::Reconnecting {
        attempt: 0,
        exhaustion_count: 0,
    };
    fail_pending_streams_reconnecting(lane, pending_streams);
    ctx.handle.direct.publish_queued(pending_streams.len());
}

/// Give up on a connected lane that its own failure run condemned (timeouts,
/// then a failed probe) and dial the peer again.
///
/// `begin_reconnect` alone only changes state: on the `ConnectionLost` path the
/// alive watcher has already started the dial, but a condemned connection is
/// still open, so nothing else ever would — the lane sat in `Reconnecting`
/// answering `lane is reconnecting` forever (t_dbcde486). The condemned client
/// is closed first so its socket is released rather than read forever, and its
/// watcher ignores that close (see [`watch_connection`]).
fn condemn_lane(
    state: &mut LaneState,
    pending_streams: &mut VecDeque<PendingLaneCommand>,
    lane: Lane,
    ctx: &ActorReconnectContext,
) {
    let LaneState::Connected(client) = &*state else {
        // Already reconnecting or dormant: a dial is in flight or scheduled.
        return;
    };
    client.close();
    begin_reconnect(state, pending_streams, lane, ctx);
    ctx.spawn_reconnect(0);
}

/// Watch `client`'s connection and hand the lane to the reconnect ladder when
/// it is lost — unless the actor closed it itself ([`condemn_lane`]), which has
/// already started the one redial; acting on it again would dial twice and
/// condemn the replacement connection with a stale `ConnectionLost`.
fn watch_connection(client: &RpcClient, ctx: &ActorReconnectContext) {
    let closed_locally = client.closing_token();
    let watcher_ctx = ctx.clone();
    spawn_alive_watcher(
        client.alive_rx(),
        move || {
            if closed_locally.is_cancelled() {
                return;
            }
            watcher_ctx.handle.mark_reconnecting();
            watcher_ctx.spawn_reconnect(0);
        },
        ctx.task_pool.clone(),
    );
}

fn fail_pending_streams_reconnecting(
    lane: Lane,
    pending_streams: &mut VecDeque<PendingLaneCommand>,
) {
    while let Some(pending) = pending_streams.pop_front() {
        // Count requests nobody is waiting for, so the abandoned-unsent metric
        // covers every path that discards queued work, not only dispatch.
        match pending {
            PendingLaneCommand::Send { reply, .. } if reply.is_closed() => {
                metrics::record_lane_abandoned_unsent(lane);
            }
            PendingLaneCommand::Fire { reply, .. } if reply.is_closed() => {
                metrics::record_lane_abandoned_unsent(lane);
            }
            PendingLaneCommand::Send { reply, .. } => {
                let _ = reply.send(Err(NetError::reconnecting()));
            }
            PendingLaneCommand::Fire { reply, .. } => {
                let _ = reply.send(Err(NetError::reconnecting()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serial_test::serial;

    /// Every `ferrosa_net` event at INFO or above, as "LEVEL message fields".
    #[derive(Clone, Default)]
    struct LaneLog(Arc<std::sync::Mutex<Vec<String>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LaneLog {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Text(String);
            impl tracing::field::Visit for Text {
                fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                    use std::fmt::Write as _;
                    // Writing into a String cannot fail.
                    let _ = write!(self.0, "{}={:?} ", f.name(), v);
                }
            }
            let meta = event.metadata();
            if *meta.level() > tracing::Level::INFO || !meta.target().starts_with("ferrosa_net") {
                return;
            }
            let mut text = Text(String::new());
            event.record(&mut text);
            self.0
                .lock()
                .expect("log capture lock")
                .push(format!("{} {}", meta.level(), text.0));
        }
    }

    impl LaneLog {
        fn count(&self, needle: &str) -> usize {
            let lines = self.0.lock().expect("log capture lock");
            lines.iter().filter(|l| l.contains(needle)).count()
        }
    }

    /// t_d0727b01. A peer that answers the health ping while its data RPCs
    /// keep timing out is probed again after every run of failures, which is
    /// right: detection must stay armed. But each cycle logged a WARN and an
    /// INFO, so one slow episode wrote ~134 WARN lines per second (node3,
    /// 2026-12-14) and 125,854 in 12.7 h (node2), and rotation then discarded
    /// the onset. Report the EDGES: one WARN when the episode starts, one line
    /// when a real round trip ends it, with the counts in between.
    #[test]
    fn a_slow_peers_probe_cycles_are_reported_once_per_episode() {
        use tracing_subscriber::layer::SubscriberExt as _;
        let log = LaneLog::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(log.clone()));
        let mut health = LaneHealth::new(3, Duration::ZERO);
        let timeout: Result<()> = Err(NetError::Timeout("data lane rpc timeout".into()));
        let ok: Result<()> = Ok(());

        let mut probes = 0;
        for _cycle in 0..40 {
            for _ in 0..3 {
                if note_lane_outcome(&mut health, &timeout, Lane::Data, "127.0.0.1:17001")
                    == LaneAction::Probe
                {
                    probes += 1;
                }
            }
            note_probe_succeeded(&mut health, Lane::Data, "127.0.0.1:17001");
        }
        assert_eq!(probes, 40, "every run of failures must still be probed");
        assert_eq!(
            log.count("lane failing repeatedly"),
            1,
            "one WARN per episode, not one per probe cycle"
        );
        assert!(
            log.count("lane probe succeeded") <= 1,
            "the probe-success INFO must not repeat per cycle"
        );

        note_lane_outcome(&mut health, &ok, Lane::Data, "127.0.0.1:17001");
        assert_eq!(log.count("lane recovered"), 1, "a real round trip ends it");
        assert_eq!(
            log.count("failures=120"),
            1,
            "the end-of-episode line carries the failure count"
        );
        assert_eq!(log.count("probes=40"), 1, "and the probe count");

        // Not a latch: the next episode is reported again.
        for _ in 0..3 {
            note_lane_outcome(&mut health, &timeout, Lane::Data, "127.0.0.1:17001");
        }
        assert_eq!(log.count("lane failing repeatedly"), 2);
    }

    #[test]
    fn lane_handle_is_clone() {
        fn assert_clone<T: Clone>() {}
        assert_clone::<LaneHandle>();
    }

    /// The reaper must fire only when the *last* registered handle drops.
    ///
    /// A `LaneHandle` is cloned freely (into `PeerState`, in-flight commands,
    /// temporary borrows). If an intermediate drop woke the thread, a healthy
    /// raft lane would die the moment any caller released a clone.
    #[test]
    fn reaper_wakes_only_when_the_last_registered_handle_drops() {
        let reaper = Arc::new(ThreadReaper::new(Arc::new(AtomicBool::new(false))));

        let first = reaper.acquire();
        let second = reaper.acquire();

        drop(first);
        assert!(
            !reaper.is_woken(),
            "an outstanding handle must keep the actor thread alive"
        );

        drop(second);
        assert!(
            reaper.is_woken(),
            "dropping the last handle must ask the actor thread to exit"
        );
    }

    /// Dropping the last handle must actually tear the actor thread down — not
    /// merely flip a flag.
    ///
    /// Portable: it observes the reaper's own `Arc` (the thread holds one clone
    /// for its whole life, the spawn's `select!` holds another). When the thread
    /// stops, its clone is released and the count falls to exactly what the
    /// spawn scope still holds. `/proc/self/task` is the tempting instrument but
    /// is Linux-only and cannot run in the macOS dev loop, which is how this test
    /// went un-compiled until Linux CI caught the missing `handle` field.
    #[tokio::test]
    async fn dropping_the_last_handle_reaps_the_raft_lane_thread() {
        let handle = spawn_raft_lane_actor_with_timeout(
            Lane::Raft,
            LaneState::Reconnecting {
                attempt: 0,
                exhaustion_count: 0,
            },
            Duration::from_secs(30),
            "reapx".to_owned(),
            |h| ActorReconnectContext {
                lane: Lane::Raft,
                config: Arc::new(NetConfig::default()),
                local_host_id: Uuid::new_v4(),
                peer_host: "127.0.0.1:1".to_owned(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                // The context holds a handle clone WITHOUT a counting guard, so
                // it does not keep the actor alive; dropping the returned
                // `handle` below is therefore the last release.
                handle: h,
                task_pool: TaskPool::current("reap-test"),
            },
        );

        let weak = Arc::downgrade(&handle.reaper().expect("raft actor carries a reaper"));
        assert!(
            weak.upgrade().is_some(),
            "the raft actor's reaper must be reachable before the drop"
        );

        drop(handle);

        // The actor's poll interval is 50 ms; give it a generous number of them.
        for _ in 0..100 {
            if weak.upgrade().is_none() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!(
            "the raft actor thread was not reaped after the last handle dropped: \
             its reaper is still alive"
        );
    }

    #[test]
    fn lane_status_report_variants() {
        assert_eq!(LaneStatusReport::Connected, LaneStatusReport::Connected);
        assert_eq!(
            LaneStatusReport::Reconnecting,
            LaneStatusReport::Reconnecting
        );
        assert_eq!(LaneStatusReport::Dormant, LaneStatusReport::Dormant);
        assert_ne!(LaneStatusReport::Connected, LaneStatusReport::Dormant);
    }

    #[test]
    fn actor_reconnect_context_is_clone() {
        fn assert_clone<T: Clone>() {}
        assert_clone::<ActorReconnectContext>();
    }

    /// A loopback peer that completes the internode handshake on every
    /// connection and then never answers again: the half-open case, where the
    /// socket stays open so the alive watcher never fires. Returns the address
    /// and counters of the handshakes it completed and of the connections the
    /// CLIENT closed (the peer read EOF).
    async fn spawn_silent_peer(peer_id: Uuid) -> SilentPeer {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handshakes = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicUsize::new(0));
        let frames = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&handshakes);
        let closed_counter = Arc::clone(&closed);
        let frame_counter = Arc::clone(&frames);
        tokio::spawn(async move {
            let config = NetConfig::default();
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                let mut framed = tokio_util::codec::Framed::new(
                    stream,
                    crate::codec::InternodeCodec::new(config.max_frame_body_size),
                );
                if crate::handshake::accept_handshake(&mut framed, &config, peer_id)
                    .await
                    .is_ok()
                {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
                // Hold the connection open and never answer; count it when the
                // client closes its end.
                let closed_counter = Arc::clone(&closed_counter);
                let frame_counter = Arc::clone(&frame_counter);
                tokio::spawn(async move {
                    use futures::StreamExt;
                    while let Some(Ok(_ignored)) = framed.next().await {
                        frame_counter.fetch_add(1, Ordering::SeqCst);
                    }
                    closed_counter.fetch_add(1, Ordering::SeqCst);
                });
            }
        });
        SilentPeer {
            addr,
            handshakes,
            closed,
            frames,
        }
    }

    struct SilentPeer {
        addr: std::net::SocketAddr,
        handshakes: Arc<AtomicUsize>,
        closed: Arc<AtomicUsize>,
        /// Request frames the peer has read (and not answered).
        frames: Arc<AtomicUsize>,
    }

    fn alive_tasks() -> usize {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    }

    /// Poll `sends` (none may finish) until the silent peer has read `want`
    /// request frames. Bounded.
    async fn drive_until_peer_read<F>(
        sends: &mut futures::stream::FuturesUnordered<F>,
        peer: &SilentPeer,
        want: usize,
    ) where
        F: std::future::Future<Output = Result<Message>>,
    {
        use futures::StreamExt;
        let deadline = Instant::now() + Duration::from_secs(10);
        while peer.frames.load(Ordering::SeqCst) < want {
            assert!(Instant::now() < deadline, "requests never reached the peer");
            let early = tokio::time::timeout(Duration::from_millis(10), sends.next()).await;
            assert!(early.is_err(), "the silent peer never answers: {early:?}");
        }
    }

    /// A request in flight on a lane is a future the lane actor polls, not a
    /// task of its own: sending costs caller -> actor -> write loop, and the
    /// reply comes back read loop -> actor -> caller. With a task per request
    /// each direction had one more hand-off, and this count was 5.
    #[tokio::test]
    async fn requests_in_flight_are_polled_by_the_actor_without_a_task_each() {
        let peer = spawn_silent_peer(Uuid::new_v4()).await;
        let handle = connected_raft_lane(&peer).await;
        // Let the actor start and attach its connection watcher first.
        assert_eq!(
            handle.query_status().await.unwrap(),
            LaneStatusReport::Connected
        );
        let before = alive_tasks();

        let mut sends: futures::stream::FuturesUnordered<_> = (0..5u64)
            .map(|nonce| {
                handle.send(
                    Message::Ping { nonce, sent_at: 0 },
                    Some(Duration::from_secs(60)),
                )
            })
            .collect();
        drive_until_peer_read(&mut sends, &peer, 5).await;

        assert_eq!(
            alive_tasks() - before,
            0,
            "five requests in flight must not hold five tasks"
        );
    }

    /// A panic inside one request is that request's failure: the actor that
    /// polls it keeps running and the caller gets an error. The task that
    /// used to run each request isolated the actor the same way (but left the
    /// caller with `LaneShutdown` and leaked the stream slot).
    ///
    /// Written with the change: `rpc_outcome` did not exist before it, so
    /// this could only fail to compile. Its negative control (awaiting the
    /// request without `catch_unwind`) lets the panic escape into the test.
    #[tokio::test]
    async fn a_panicking_request_is_answered_as_a_failed_request() {
        let outcome: Result<Message> =
            rpc_outcome(Lane::Data, async { panic!("request blew up") }).await;
        assert!(
            matches!(&outcome, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Protocol(reason) if reason.contains("panicked"))),
            "got {outcome:?}"
        );
        let passed_through = rpc_outcome(Lane::Data, async { Ok(7u8) }).await;
        assert!(matches!(passed_through, Ok(7)));
    }

    /// A request already dispatched must run to its end even when the actor
    /// shuts down: `RpcClient::send_with_timeout` is not cancel-safe, and a
    /// spawned task used to guarantee it. The caller therefore hears
    /// `LaneShutdown` when the request ends (here, at its timeout against a
    /// silent peer), not the instant the actor stops.
    #[tokio::test]
    async fn a_dispatched_request_runs_to_its_end_after_the_actor_shuts_down() {
        use futures::StreamExt;
        let peer = spawn_silent_peer(Uuid::new_v4()).await;
        let handle = connected_raft_lane(&peer).await;
        let timeout = Duration::from_millis(600);

        let started = Instant::now();
        let mut sends: futures::stream::FuturesUnordered<_> = std::iter::once(handle.send(
            Message::Ping {
                nonce: 1,
                sent_at: 0,
            },
            Some(timeout),
        ))
        .collect();
        drive_until_peer_read(&mut sends, &peer, 1).await;
        handle.shutdown().await;

        let outcome = tokio::time::timeout(Duration::from_secs(10), sends.next())
            .await
            .expect("the caller must be answered")
            .expect("one send");
        assert!(
            matches!(outcome, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::LaneShutdown)),
            "got {outcome:?}"
        );
        assert!(
            started.elapsed() >= timeout,
            "the request was dropped at shutdown after {:?}, before its {timeout:?} end",
            started.elapsed()
        );
    }

    /// A data lane over an in-memory socket that records every byte the
    /// client writes, to a peer that acks each request and keeps the frames it
    /// read, in order.
    async fn counted_data_lane(
        batch: bool,
    ) -> (
        LaneHandle,
        crate::rpc::write_batch::test_io::WriteProbe,
        Arc<parking_lot::Mutex<Vec<crate::codec::Frame>>>,
    ) {
        use futures::{SinkExt, StreamExt};
        let (client_io, peer_io) = tokio::io::duplex(4 << 20);
        let (client_io, probe) = crate::rpc::write_batch::test_io::CountingStream::new(client_io);
        let received = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let peer_received = Arc::clone(&received);
        tokio::spawn(async move {
            let mut config = NetConfig::default();
            if !batch {
                config.advertised_capabilities &= !(1 << 14);
            }
            let mut framed = tokio_util::codec::Framed::new(
                peer_io,
                crate::codec::InternodeCodec::new(config.max_frame_body_size),
            );
            crate::handshake::accept_handshake(&mut framed, &config, Uuid::new_v4())
                .await
                .expect("handshake");
            while let Some(Ok(frame)) = framed.next().await {
                let ack = crate::codec::Frame {
                    header: crate::codec::FrameHeader::new(
                        crate::codec::MsgType::MutationAck,
                        Lane::Data,
                        frame.header.stream_id,
                        0,
                    ),
                    body: if frame.header.msg_type as u8 == 0x84 {
                        bytes::Bytes::from_static(&[1, 0, 1])
                    } else {
                        bytes::Bytes::new()
                    },
                };
                peer_received.lock().push(frame);
                framed.send(ack).await.expect("ack");
            }
        });
        let config = Arc::new(NetConfig::default());
        let peer_addr: std::net::SocketAddr = "127.0.0.1:7998".parse().unwrap();
        let client = RpcClient::connect_over_stream(
            Arc::clone(&config),
            Uuid::new_v4(),
            peer_addr,
            client_io,
        )
        .await
        .expect("handshake over the in-memory socket");
        let pool = TaskPool::current("test-data-lane");
        let handle = spawn_lane_actor(Lane::Data, LaneState::Connected(Box::new(client)), |h| {
            ActorReconnectContext {
                lane: Lane::Data,
                config,
                local_host_id: Uuid::new_v4(),
                peer_host: peer_addr.to_string(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: pool,
            }
        });
        (handle, probe, received)
    }

    // Process-wide counters and slots must be isolated from other lane tests.
    #[tokio::test]
    async fn retries_charge_stream_wait_only_when_dispatched() {
        const CHILD: &str = "FERROSA_TEST_LANE_WAIT_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .env(CHILD, "1")
                .args([
                    "retries_charge_stream_wait_only_when_dispatched",
                    "--nocapture",
                ])
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout} {}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }
        let metric = |key: &str| -> f64 {
            metrics::render_prometheus()
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(' ')?;
                    (name == key).then(|| value.parse().unwrap())
                })
                .unwrap()
        };
        let wait = || metric(r#"ferrosa_net_lane_stream_wait_seconds_total{lane="data"}"#);
        for fire in [true, false] {
            let before = wait();
            let blocked = metric("ferrosa_net_data_lane_cap_blocked_total");
            let (handle, _, frames) = counted_data_lane(false).await;
            let cap = NetConfig::default().data_lane_max_in_flight;
            for _ in 0..cap {
                assert!(metrics::try_start_rpc(Lane::Data, cap));
            }
            let task = tokio::spawn(async move {
                let msg = Message::MutationForward(mutation_body(7));
                if fire {
                    handle.fire(msg, None).await.unwrap();
                } else {
                    assert!(matches!(
                        handle.send(msg, None).await,
                        Ok(Message::MutationAck(_))
                    ));
                }
            });
            tokio::time::timeout(Duration::from_secs(5), async {
                while metric("ferrosa_net_data_lane_cap_blocked_total") < blocked + 2.0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(frames.lock().is_empty());
            assert_eq!(wait(), before, "blocked retries have not dispatched");
            for _ in 0..cap {
                metrics::finish_rpc(Lane::Data);
            }
            tokio::time::timeout(Duration::from_secs(5), async {
                task.await.unwrap();
                while frames.lock().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(wait() > before);
            let frames = frames.lock();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].body, mutation_body(7));
        }
    }

    #[tokio::test]
    async fn queued_mutations_use_separate_streams_with_legacy_peer() {
        let (handle, _, received) = counted_data_lane(false).await;
        let replies = futures::future::join_all(
            (0..3).map(|i| handle.send(Message::MutationForward(mutation_body(i)), None)),
        )
        .await;
        assert!(replies.iter().all(Result::is_ok));
        let frames = received.lock();
        assert_eq!(frames.len(), 3);
        assert!(frames
            .iter()
            .all(|f| f.header.msg_type == crate::codec::MsgType::MutationForward));
    }

    #[tokio::test]
    async fn queued_mutations_share_one_stream_and_preserve_individual_failures() {
        let (handle, _, received) = counted_data_lane(true).await;
        let results = futures::future::join_all(
            (0..3).map(|i| handle.send(Message::MutationForward(mutation_body(i)), None)),
        )
        .await;
        let frames = received.lock();
        assert_eq!(frames.len(), 1);
        assert_eq!(
            frames[0].header.msg_type,
            crate::codec::MsgType::MutationGroup
        );
        assert!(matches!(
            results[1].as_ref().unwrap_err().kind(),
            NetErrorKind::Timeout(_)
        ));
        let mut expected = vec![3u8];
        for i in 0..3 {
            expected.extend_from_slice(&206u32.to_be_bytes());
            expected.extend_from_slice(&mutation_body(i));
        }
        assert_eq!(frames[0].body.as_ref(), expected);
        assert!(matches!(
            results.as_slice(),
            [
                Ok(Message::MutationAck(_)),
                Err(_),
                Ok(Message::MutationAck(_))
            ]
        ));
    }

    /// A replica-write-sized body (206 bytes; 250 with the v1 header) that
    /// identifies `n`.
    fn mutation_body(n: u8) -> bytes::Bytes {
        bytes::Bytes::from((0..206u8).map(|i| i ^ n).collect::<Vec<u8>>())
    }

    /// Requests queued on a data lane when its actor runs share socket
    /// writes, and reach the peer whole and in queue order: the actor hands
    /// them to the connection's writer before that writer runs, and the
    /// writer encodes every queued frame before one flush (`write_batch`).
    #[tokio::test]
    async fn data_lane_requests_queued_together_share_a_socket_write() {
        use futures::StreamExt;
        const K: u8 = 16;
        let (handle, probe, received) = counted_data_lane(false).await;
        let writes_before = probe.writes();
        let bytes_before = probe.bytes().len();

        // Single-threaded: the actor cannot run until this task waits, so all
        // K requests are queued in its mailbox when it wakes.
        let sends: futures::stream::FuturesUnordered<_> = (0..K)
            .map(|n| handle.send(Message::MutationForward(mutation_body(n)), None))
            .collect();
        let acks: Vec<_> = tokio::time::timeout(Duration::from_secs(10), sends.collect::<Vec<_>>())
            .await
            .expect("every request is acked");
        for ack in acks {
            assert!(matches!(ack, Ok(Message::MutationAck(_))), "got {ack:?}");
        }

        let frames = received.lock().clone();
        let bodies: Vec<bytes::Bytes> = frames.iter().map(|f| f.body.clone()).collect();
        let expected: Vec<bytes::Bytes> = (0..K).map(mutation_body).collect();
        assert_eq!(bodies, expected, "every body intact, in queue order");
        assert!(
            frames.iter().all(
                |f| f.header.msg_type == crate::codec::MsgType::MutationForward
                    && f.header.lane == Lane::Data
            ),
            "every frame is a data-lane MutationForward"
        );
        let written = probe.bytes().len() - bytes_before;
        assert_eq!(
            written,
            usize::from(K) * 250,
            "44-byte header + 206-byte body each"
        );
        let writes = probe.writes() - writes_before;
        assert!(
            writes < usize::from(K),
            "{K} queued requests took {writes} socket writes"
        );
    }

    /// Negative control: a lone request is written at once, with no timer
    /// and no wait for a second one. On a paused clock any timer the writer
    /// waited on would show as elapsed time.
    #[tokio::test(start_paused = true)]
    async fn a_lone_data_lane_request_is_written_at_once() {
        let (handle, probe, received) = counted_data_lane(false).await;
        let writes_before = probe.writes();
        let started = tokio::time::Instant::now();
        let ack = handle
            .send(Message::MutationForward(mutation_body(7)), None)
            .await;
        assert!(matches!(ack, Ok(Message::MutationAck(_))), "got {ack:?}");
        assert_eq!(
            started.elapsed(),
            Duration::ZERO,
            "the request waited on a timer before it was written"
        );
        assert_eq!(probe.writes() - writes_before, 1);
        assert_eq!(
            received.lock().last().map(|f| f.body.clone()),
            Some(mutation_body(7))
        );
    }

    /// Open a Raft lane, already `Connected`, to `peer`.
    async fn connected_raft_lane(peer: &SilentPeer) -> LaneHandle {
        let config = Arc::new(NetConfig::default());
        let pool = TaskPool::current("test-lane");
        let client = crate::reconnect::connect_once_cancelable(
            Arc::clone(&config),
            Uuid::new_v4(),
            &peer.addr.to_string(),
            Lane::Raft,
            None,
            None,
            pool.clone(),
        )
        .await
        .expect("the silent peer completes the first handshake");
        assert_eq!(peer.handshakes.load(Ordering::SeqCst), 1);
        let peer_host = peer.addr.to_string();
        spawn_lane_actor(Lane::Raft, LaneState::Connected(Box::new(client)), |h| {
            ActorReconnectContext {
                lane: Lane::Raft,
                config,
                local_host_id: Uuid::new_v4(),
                peer_host,
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: pool,
            }
        })
    }

    /// Time out enough requests to cross the failure threshold. The probe that
    /// follows also times out against the silent peer and condemns the lane.
    ///
    /// Only a request that was sent says anything about the peer. One whose
    /// budget ran out in the queue is an error to its caller but no failure of
    /// the lane, so it must not be counted here either: on a busy host any ping
    /// can expire that way. The first one always does.
    async fn drive_lane_to_condemnation(handle: &LaneHandle) {
        const MAX_PINGS: u64 = 100;
        let mut sent = 0;
        for nonce in 0..MAX_PINGS {
            let budget = Duration::from_millis(if nonce == 0 { 0 } else { 100 });
            let error = handle
                .send(Message::Ping { nonce, sent_at: 0 }, Some(budget))
                .await
                .expect_err("the silent peer must not answer")
                .to_string();
            let expired_in_queue = error.contains("not sent");
            assert!(nonce > 0 || expired_in_queue, "no budget: {error}");
            sent += u32::from(!expired_in_queue);
            if sent == crate::reconnect::lane_failure_threshold() {
                return;
            }
        }
        panic!("only {sent} of {MAX_PINGS} pings left the queue");
    }

    /// Bounded wait for `counter` to reach `want`: well past the probe timeout
    /// plus the first reconnect backoff.
    async fn wait_for_count(counter: &AtomicUsize, want: usize) {
        let deadline =
            Instant::now() + crate::reconnect::lane_probe_timeout() + Duration::from_secs(10);
        while counter.load(Ordering::SeqCst) < want && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// t_dbcde486: a lane condemned by its own failure run (timeouts, then a
    /// failed probe) must DIAL THE PEER AGAIN and return to `Connected`.
    ///
    /// Live symptom: on a 3-node cluster every Raft lane went to `Reconnecting`
    /// together ~5 min after a rolling restart and stayed there for hours —
    /// every RPC answered `lane is reconnecting; retry later`, no
    /// `lane reconnected` line, metadata Raft in an election storm.
    ///
    /// RED as written against v0.29.0: the condemn path (`begin_reconnect`)
    /// only flips the state to `Reconnecting`. Unlike the alive-watcher path it
    /// never calls `spawn_reconnect`, so no dial is ever made and the peer sees
    /// exactly one handshake. It fails on the actor's behaviour, not on a
    /// missing symbol.
    #[tokio::test]
    async fn a_condemned_lane_redials_the_peer_and_reconnects() {
        let peer = spawn_silent_peer(Uuid::new_v4()).await;
        let handle = connected_raft_lane(&peer).await;

        drive_lane_to_condemnation(&handle).await;

        wait_for_count(&peer.handshakes, 2).await;
        assert_eq!(
            peer.handshakes.load(Ordering::SeqCst),
            2,
            "a condemned lane never dialled the peer again; status = {:?}",
            handle.query_status().await
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut status = handle.query_status().await.unwrap();
        while status != LaneStatusReport::Connected && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
            status = handle.query_status().await.unwrap();
        }
        assert_eq!(status, LaneStatusReport::Connected);

        handle.shutdown().await;
    }

    /// t_dbcde486: condemning a lane must CLOSE the connection it gives up on.
    ///
    /// `RpcClient` is cloned per request, so dropping the actor's copy closes
    /// nothing: the read loop owns the socket's read half and, against a peer
    /// that is alive but not answering, reads forever. Live, node1 held 15
    /// sockets to node3 where 3 lanes need 3.
    ///
    /// RED as written against v0.29.0: the peer never reads EOF on the
    /// condemned connection.
    #[tokio::test]
    async fn a_condemned_lane_closes_the_connection_it_gave_up_on() {
        let peer = spawn_silent_peer(Uuid::new_v4()).await;
        let handle = connected_raft_lane(&peer).await;

        drive_lane_to_condemnation(&handle).await;

        wait_for_count(&peer.closed, 1).await;
        assert_eq!(
            peer.closed.load(Ordering::SeqCst),
            1,
            "the condemned connection was never closed; status = {:?}",
            handle.query_status().await
        );

        handle.shutdown().await;
    }

    /// One condemnation is ONE redial. Closing the condemned connection ends its
    /// read loop, which fires that connection's alive watcher; a watcher that
    /// acted on a connection the actor already retired would dial a second time
    /// and condemn the fresh connection with a stale `ConnectionLost`.
    #[tokio::test]
    async fn a_condemned_lane_redials_exactly_once() {
        let peer = spawn_silent_peer(Uuid::new_v4()).await;
        let handle = connected_raft_lane(&peer).await;

        drive_lane_to_condemnation(&handle).await;
        wait_for_count(&peer.handshakes, 2).await;
        wait_for_count(&peer.closed, 1).await;

        // Long enough for a stray watcher's redial to land (first backoff step).
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(
            peer.handshakes.load(Ordering::SeqCst),
            2,
            "one condemnation must produce exactly one redial"
        );
        assert_eq!(
            peer.closed.load(Ordering::SeqCst),
            1,
            "the fresh connection must not be torn down by a stale loss signal"
        );
        assert_eq!(
            handle.query_status().await.unwrap(),
            LaneStatusReport::Connected
        );

        handle.shutdown().await;
    }

    #[tokio::test]
    async fn reconnecting_lane_returns_reconnecting_error() {
        let handle = spawn_lane_actor(
            Lane::Data,
            LaneState::Reconnecting {
                attempt: 1,
                exhaustion_count: 0,
            },
            |h| ActorReconnectContext {
                lane: Lane::Data,
                config: Arc::new(NetConfig::default()),
                local_host_id: Uuid::new_v4(),
                peer_host: "127.0.0.1:9999".to_owned(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: TaskPool::current("test-lane"),
            },
        );

        assert_eq!(handle.lane(), Lane::Data);

        let result = handle
            .send(
                Message::Ping {
                    nonce: 1,
                    sent_at: 0,
                },
                None,
            )
            .await;
        assert!(
            matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Reconnecting)),
            "expected Reconnecting, got {result:?}"
        );

        let status = handle.query_status().await.unwrap();
        assert_eq!(status, LaneStatusReport::Reconnecting);

        handle.shutdown().await;
    }

    // Drives a lane to `Dormant`, which mutates the process-wide
    // `DORMANT_PEER_COUNT` metric. Share the `dormant_peer_counter` serial key
    // with the counter assertions in `reconnect.rs` so this never increments the
    // global concurrently with their absolute-value checks.
    #[tokio::test]
    #[serial(dormant_peer_counter)]
    async fn mark_failed_transitions_through_exhaustion_to_dormant() {
        let handle = spawn_lane_actor(
            Lane::Bulk,
            LaneState::Reconnecting {
                attempt: 0,
                exhaustion_count: 0,
            },
            |h| ActorReconnectContext {
                lane: Lane::Bulk,
                config: Arc::new(NetConfig::default()),
                local_host_id: Uuid::new_v4(),
                peer_host: "127.0.0.1:9999".to_owned(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: TaskPool::current("test-lane"),
            },
        );

        let status = handle.query_status().await.unwrap();
        assert_eq!(status, LaneStatusReport::Reconnecting);

        // Drive to dormant by sending MarkFailed DORMANT_AFTER_EXHAUSTIONS times.
        for i in 0..DORMANT_AFTER_EXHAUSTIONS {
            handle.mark_failed(i);
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
        }

        let status = handle.query_status().await.unwrap();
        assert_eq!(
            status,
            LaneStatusReport::Dormant,
            "should be Dormant after {DORMANT_AFTER_EXHAUSTIONS} exhaustions"
        );

        handle.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_stops_actor() {
        let handle = spawn_lane_actor(
            Lane::Raft,
            LaneState::Reconnecting {
                attempt: 0,
                exhaustion_count: 0,
            },
            |h| ActorReconnectContext {
                lane: Lane::Raft,
                config: Arc::new(NetConfig::default()),
                local_host_id: Uuid::new_v4(),
                peer_host: "127.0.0.1:9999".to_owned(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: TaskPool::current("test-lane"),
            },
        );

        handle.shutdown().await;
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        let result = handle
            .send(
                Message::Ping {
                    nonce: 1,
                    sent_at: 0,
                },
                None,
            )
            .await;
        assert!(
            matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::LaneShutdown)),
            "expected LaneShutdown after shutdown, got {result:?}"
        );
    }

    /// A caller that reserved its slot before the lane stopped may post its
    /// command only afterwards. Dropping the receiver empties the mailbox
    /// once, so such a command stayed in it, unanswered, for as long as any
    /// handle lived: the caller of a replaced peer waited forever.
    #[tokio::test]
    async fn a_command_posted_after_the_lane_stopped_is_still_answered() {
        let handle = spawn_lane_actor(
            Lane::Data,
            LaneState::Reconnecting {
                attempt: 0,
                exhaustion_count: 0,
            },
            |h| ActorReconnectContext {
                lane: Lane::Data,
                config: Arc::new(NetConfig::default()),
                local_host_id: Uuid::new_v4(),
                peer_host: "127.0.0.1:9999".to_owned(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: TaskPool::current("test-lane"),
            },
        );
        let permit = handle.tx.reserve().await.expect("the lane is running");

        handle.shutdown().await;
        handle.tx.closed().await;

        let (reply, answer) = oneshot::channel();
        permit.send(LaneCommand::QueryStatus { reply });
        let answer = tokio::time::timeout(Duration::from_secs(5), answer)
            .await
            .expect("a command posted to a stopped lane must not wait forever");
        assert!(answer.is_err(), "a stopped lane has no status: {answer:?}");
    }

    #[tokio::test]
    async fn stale_mark_failed_ignored() {
        let handle = spawn_lane_actor(
            Lane::Raft,
            LaneState::Reconnecting {
                attempt: 0,
                exhaustion_count: 1,
            },
            |h| ActorReconnectContext {
                lane: Lane::Raft,
                config: Arc::new(NetConfig::default()),
                local_host_id: Uuid::new_v4(),
                peer_host: "127.0.0.1:9999".to_owned(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool: TaskPool::current("test-lane"),
            },
        );

        // Send a stale signal (exhaustion_count=0, current=1).
        handle.mark_failed(0);
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }

        // Lane should still be Reconnecting.
        let status = handle.query_status().await.unwrap();
        assert_eq!(
            status,
            LaneStatusReport::Reconnecting,
            "stale MarkFailed should be ignored"
        );

        handle.shutdown().await;
    }

    // -----------------------------------------------------------------------
    // Half-open lane detection
    //
    // A half-open connection produces no clean close, so the alive watcher never
    // fires and the lane stays `Connected` while every RPC times out. Per-RPC
    // timeouts therefore have to feed back into lane health. The policy is a pure
    // value so it is testable without sockets; the actor loop only performs the
    // action the value names.
    //
    // A wedged lane is PROBED before it is disconnected: a peer that is merely
    // slow (a GC pause, host contention) answers the probe and keeps its
    // connection. Only a probe that fails condemns the lane.
    // -----------------------------------------------------------------------

    /// A synthetic, strictly increasing clock. The policy must not read the wall
    /// clock itself, or its window behaviour could not be tested.
    fn at(ms: u64) -> Instant {
        Instant::now() + Duration::from_millis(ms)
    }

    #[test]
    fn lane_health_below_threshold_takes_no_action() {
        let mut h = LaneHealth::new(3, Duration::from_secs(30));
        assert_eq!(h.record_failure(at(0)), LaneAction::None);
        assert_eq!(h.record_failure(at(1)), LaneAction::None);
        assert!(!h.is_probing());
        assert!(!h.is_condemned());
    }

    #[test]
    fn lane_health_probes_before_declaring_the_lane_dead() {
        let mut h = LaneHealth::new(2, Duration::from_secs(30));
        assert_eq!(h.record_failure(at(0)), LaneAction::None);
        assert_eq!(
            h.record_failure(at(1)),
            LaneAction::Probe,
            "a suspected lane must be probed, not disconnected on suspicion"
        );
        assert!(h.is_probing());
        assert!(
            !h.is_condemned(),
            "the lane is not dead until the probe fails"
        );
    }

    #[test]
    fn lane_health_probe_failure_condemns_the_lane() {
        let mut h = LaneHealth::new(2, Duration::from_secs(30));
        h.record_failure(at(0));
        h.record_failure(at(1));
        assert_eq!(
            h.probe_failed(),
            LaneAction::Reconnect,
            "a peer that fails the probe is unreachable; hand it to the ladder"
        );
        assert!(h.is_condemned());
    }

    #[test]
    fn lane_health_probe_success_keeps_a_slow_peer() {
        let mut h = LaneHealth::new(2, Duration::from_secs(30));
        h.record_failure(at(0));
        h.record_failure(at(1));
        h.record_success(at(2));
        assert!(!h.is_condemned(), "the peer answered: slow, not gone");
        assert!(!h.is_probing());
        assert_eq!(
            h.record_failure(at(3)),
            LaneAction::None,
            "the counter is re-armed and needs the full threshold again"
        );
    }

    #[test]
    fn lane_health_never_re_probes_or_re_reconnects() {
        let mut h = LaneHealth::new(1, Duration::from_secs(30));
        assert_eq!(h.record_failure(at(0)), LaneAction::Probe);
        for ms in 1..10 {
            assert_eq!(
                h.record_failure(at(ms)),
                LaneAction::None,
                "a probe is already in flight; starting another would multiply dials"
            );
        }
        assert_eq!(h.probe_failed(), LaneAction::Reconnect);
        for ms in 10..20 {
            assert_eq!(
                h.record_failure(at(ms)),
                LaneAction::None,
                "a reconnect is already running; the ladder owns the next move"
            );
        }
        assert_eq!(
            h.probe_failed(),
            LaneAction::None,
            "a stale probe result must not re-condemn the lane"
        );
    }

    #[test]
    fn lane_health_success_clears_the_run() {
        let mut h = LaneHealth::new(3, Duration::from_secs(30));
        h.record_failure(at(0));
        h.record_failure(at(1));
        h.record_success(at(2));
        assert_eq!(
            h.record_failure(at(3)),
            LaneAction::None,
            "only CONSECUTIVE failures count toward the threshold"
        );
    }

    #[test]
    fn lane_health_interleaved_successes_never_probe() {
        let mut h = LaneHealth::new(3, Duration::from_secs(30));
        for i in 0..10u64 {
            h.record_failure(at(i * 3));
            h.record_failure(at(i * 3 + 1));
            h.record_success(at(i * 3 + 2));
            assert!(
                !h.is_probing(),
                "a lane that answers between failures is slow, not dead"
            );
        }
    }

    /// REPLACES `lane_health_failures_outside_the_window_do_not_accumulate`,
    /// which asserted the opposite of this. That test pinned a time window as
    /// the reset condition for a run of failures, so failures minutes apart
    /// never accumulated. Elapsed time is not evidence that a connection
    /// recovered -- only a successful round trip is, which `record_success`
    /// records. The lane this policy exists to catch is HALF-OPEN: it fails on
    /// EVERY use while delivering nothing, and its traffic may be sparse (a Raft
    /// heartbeat every few minutes). Under the window such a lane was never
    /// probed, never condemned and never re-dialled -- the live
    /// `timeout: Raft lane timeout` loop, repeating for twenty minutes.
    ///
    /// The slow peer the old test protected is protected by the PROBE instead,
    /// which `lane_health_probe_success_keeps_a_slow_peer` and
    /// `lane_health_interleaved_successes_never_probe` still pin.
    #[test]
    fn lane_health_sparse_failures_still_accumulate() {
        let mut h = LaneHealth::new(3, Duration::from_secs(10));
        assert_eq!(h.record_failure(at(0)), LaneAction::None);
        assert_eq!(h.record_failure(at(60_000)), LaneAction::None);
        assert_eq!(
            h.record_failure(at(120_000)),
            LaneAction::Probe,
            "three failures with no success between them is a wedge at any spacing"
        );
        assert!(h.is_probing());
    }

    #[test]
    fn lane_health_failures_inside_the_window_accumulate() {
        let mut h = LaneHealth::new(3, Duration::from_secs(10));
        assert_eq!(h.record_failure(at(0)), LaneAction::None);
        assert_eq!(h.record_failure(at(1_000)), LaneAction::None);
        assert_eq!(
            h.record_failure(at(2_000)),
            LaneAction::Probe,
            "three failures inside the window are a wedged connection"
        );
    }

    #[test]
    fn lane_health_zero_window_means_no_time_limit() {
        let mut h = LaneHealth::new(2, Duration::ZERO);
        assert_eq!(h.record_failure(at(0)), LaneAction::None);
        assert_eq!(
            h.record_failure(at(3_600_000)),
            LaneAction::Probe,
            "a zero window must not permanently disarm the guard"
        );
    }
}

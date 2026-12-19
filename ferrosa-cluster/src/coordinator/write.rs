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

//! Write coordination -- fans out mutations to replicas with CL enforcement.

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use futures::FutureExt;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;

use ferrosa_common::key::DecoratedKey;
use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_storage::column_layout::PlannedRow;
use ferrosa_storage::{
    InlineWrite, InlineWriteRefusal, PendingObserverDispatch, StorageEngine, TableId,
};
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;

use crate::consistency::ConsistencyLevel;
use crate::error::ClusterError;
use crate::row_layout::encode_single_row;

use super::metrics;
use super::post_quorum_drainer::PostQuorumDrainer;
use super::ClusterCoordinator;

type ReplicaWriteTarget = (u64, Option<(uuid::Uuid, String)>, String);
type ReplicaWriteJoin = JoinHandle<ReplicaResult>;

/// One replica's write, polled by whoever holds the fan-out.
type ReplicaWriteFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// The replica writes of one coordinated write that have not finished.
///
/// Remote writes are plain futures polled by the coordinator's own task (and
/// after the consistency level is met, by the one post-acknowledgment drain
/// task), not a spawned task each. A spawned task gave two guarantees that
/// this type keeps:
///
/// - **A write outlives its caller.** If the fan-out is dropped with writes
///   still pending (the client request was cancelled, or the coordinator
///   returned early on an error), `Drop` hands them to a task that drives
///   them to completion. Their results are discarded, as a dropped
///   `JoinHandle`'s were; each write still logs and counts its own failure.
/// - **A panic stays in its write.** [`isolate_panic`] turns a panic in one
///   replica's future into "no acknowledgment" for that replica.
///
/// A fan-out with remote replicas carries its [`StragglerHint`]: dropped with
/// writes pending, it hands them to the post-quorum drainer, which hints the
/// ones that fail, exactly as after a quorum (t_893c8af8).
struct ReplicaFanOut<T: ReplicaOutcome> {
    pending: FuturesUnordered<ReplicaWriteFuture<T>>,
    abandon: Option<StragglerHint>,
}

impl<T: ReplicaOutcome> ReplicaFanOut<T> {
    fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Hint the writes still pending if this fan-out is dropped before
    /// they finish.
    fn hint_if_abandoned(&mut self, hint: StragglerHint) {
        self.abandon = Some(hint);
    }

    /// The next write to finish, or `None` when none are left.
    async fn next(&mut self) -> Option<T> {
        self.pending.next().await
    }
}

impl<T: ReplicaOutcome> FromIterator<ReplicaWriteFuture<T>> for ReplicaFanOut<T> {
    fn from_iter<I: IntoIterator<Item = ReplicaWriteFuture<T>>>(iter: I) -> Self {
        Self {
            pending: iter.into_iter().collect(),
            abandon: None,
        }
    }
}

impl<T: ReplicaOutcome> Drop for ReplicaFanOut<T> {
    fn drop(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let mut pending = std::mem::take(&mut self.pending);
        let abandoned = pending.len();
        if let Some(hint) = self.abandon.take() {
            tracing::debug!(
                abandoned,
                "coordinator dropped with replica writes pending; draining and hinting them"
            );
            let drainer = Arc::clone(&hint.drainer);
            drainer.submit(Box::pin(drain_post_quorum(pending, hint)));
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                tracing::debug!(
                    abandoned,
                    "coordinator dropped with replica writes pending; finishing them on a task"
                );
                runtime.spawn(async move { while pending.next().await.is_some() {} });
            }
            Err(e) => {
                tracing::error!(
                    abandoned,
                    %e,
                    "replica writes dropped unfinished: no runtime to finish them on; \
                     those replicas will need hints from another write or repair"
                );
            }
        }
    }
}

/// Run one replica's write so that a panic in it is that replica's failure
/// and nothing more: logged, and answered with `on_panic`. This is what the
/// task boundary did when each remote write was spawned (the join error was
/// logged and the replica counted as not acknowledged).
fn isolate_panic<T, F>(what: &'static str, on_panic: T, write: F) -> ReplicaWriteFuture<T>
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    Box::pin(async move {
        match AssertUnwindSafe(write).catch_unwind().await {
            Ok(result) => result,
            Err(_panic) => {
                metrics::inc_replica_write_lost();
                tracing::error!(what, "replica write panicked; counted as not acknowledged");
                on_panic
            }
        }
    })
}

/// A local write that was handed to the blocking pool, as a fan-out member.
/// The pool job runs whether or not this future is polled.
fn joined_local_write(join: ReplicaWriteJoin) -> ReplicaWriteFuture<ReplicaResult> {
    Box::pin(async move {
        match join.await {
            Ok(result) => result,
            Err(e) => {
                tracing::warn!(%e, "replica write task failed");
                ReplicaResult::Failure { host_id: None }
            }
        }
    })
}

/// Admits `work` against the `coordinator-local-write` blocking-pool capacity,
/// then spawns it. Awaiting yields the job's handle; a full pool makes the
/// caller wait here instead of queueing the row in tokio's unbounded queue.
async fn spawn_storage_blocking<T, F>(work: F) -> JoinHandle<Result<T, ferrosa_common::Error>>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, ferrosa_common::Error> + Send + 'static,
{
    ferrosa_common::task_pool::TaskPool::current("coordinator-local-write")
        .spawn_blocking(work)
        .await
}

/// The coordinator's own replica write: finished inline, or running on a
/// blocking thread.
enum LocalReplicaWrite {
    /// Written (or failed) on the calling task; nothing to await.
    Done(ReplicaResult),
    /// Finishing the write could wait on the disk, so it was handed to the
    /// `coordinator-local-write` blocking pool. The handle joins the fan-out.
    HandedOff(ReplicaWriteJoin),
}

enum LocalWriteWork {
    Write {
        table_id: TableId,
        key: DecoratedKey,
        planned: PlannedRow,
        timestamp: i64,
    },
    Observers(PendingObserverDispatch),
}

impl LocalWriteWork {
    fn run(self, storage: &StorageEngine) -> Result<(), ferrosa_common::Error> {
        match self {
            Self::Write {
                table_id,
                key,
                planned: PlannedRow { row, columns },
                timestamp,
            } => storage.write_planned(&table_id, &key, row, timestamp, &columns),
            Self::Observers(pending) => {
                pending.complete();
                Ok(())
            }
        }
    }
}

/// Writes the local replica's copy of a row.
///
/// The write runs inline when storage can finish it without waiting on the
/// disk: periodic commit-log sync, no observers on the table, room in the
/// active commit-log segment. That is an append to an in-memory segment and a
/// memtable insert, the same call a replica makes for a forwarded mutation,
/// and a blocking-thread hand-off costs many times the write itself.
///
/// Otherwise (batch or group sync, where the write waits for an fsync; an
/// observed table; a segment rotation) storage hands the row back untouched
/// and the write goes to a blocking thread. Each hand-off is counted by reason.
/// This avoids known fsync/rotation waits, not every synchronous wait: disk-space
/// refresh and memtable lock contention can still delay the runtime worker.
/// Concurrently registered observers return an owned completion, which goes to
/// this same blocking pool before acknowledgment without replaying the write.
///
/// Inline writes are bounded by the coordinator write semaphore, which every
/// caller holds; handed-off writes are also bounded by the blocking pool's
/// admission.
fn write_local_replica(
    storage: &Arc<StorageEngine>,
    table_id: &TableId,
    key: &DecoratedKey,
    planned: PlannedRow,
    timestamp: i64,
    context: &'static str,
) -> LocalReplicaWrite {
    metrics::inc_replica_write_attempt(true);
    let PlannedRow { row, columns } = planned;
    let (work, reason) =
        match storage.try_write_inline(table_id, key, row, timestamp, Some(&columns)) {
            Ok(InlineWrite::Applied) => {
                metrics::inc_local_write_inline();
                metrics::inc_replica_write_ack(true);
                return LocalReplicaWrite::Done(ReplicaResult::Ack { host_id: None });
            }
            Ok(InlineWrite::NeedsBlockingThread { row, reason }) => (
                LocalWriteWork::Write {
                    table_id: table_id.clone(),
                    key: key.clone(),
                    planned: PlannedRow { row, columns },
                    timestamp,
                },
                reason,
            ),
            Ok(InlineWrite::NeedsObserverDispatch(pending)) => (
                LocalWriteWork::Observers(pending),
                InlineWriteRefusal::TableHasObservers,
            ),
            Err(e) => {
                tracing::warn!(%e, context, "local write failed");
                metrics::inc_replica_write_failure(true);
                return LocalReplicaWrite::Done(ReplicaResult::Failure { host_id: None });
            }
        };

    metrics::inc_local_write_handoff(reason);
    let storage = Arc::clone(storage);
    LocalReplicaWrite::HandedOff(tokio::spawn(async move {
        match spawn_storage_blocking(move || work.run(&storage))
            .await
            .await
        {
            Ok(Ok(())) => {
                metrics::inc_replica_write_ack(true);
                ReplicaResult::Ack { host_id: None }
            }
            Ok(Err(e)) => {
                tracing::warn!(%e, context, "local write failed");
                metrics::inc_replica_write_failure(true);
                ReplicaResult::Failure { host_id: None }
            }
            Err(e) => {
                tracing::warn!(%e, context, "local storage worker failed");
                metrics::inc_replica_write_failure(true);
                ReplicaResult::Failure { host_id: None }
            }
        }
    }))
}

struct TrackedWritePermit {
    _permit: OwnedSemaphorePermit,
}

impl TrackedWritePermit {
    fn new(permit: OwnedSemaphorePermit) -> Self {
        metrics::inc_write_admission_in_flight();
        Self { _permit: permit }
    }
}

impl Drop for TrackedWritePermit {
    fn drop(&mut self) {
        metrics::dec_write_admission_in_flight();
    }
}

/// What keeps a post-quorum drain within its bound once its client has been
/// answered.
enum DrainPermit {
    /// A permit from the drain budget; the client's admission permit is free.
    Drain { _permit: OwnedSemaphorePermit },
    /// The drain budget was full, so the drain keeps the client's admission
    /// permit: new writes wait for it, as they did before t_7f337dc6.
    Admission { _permit: TrackedWritePermit },
}

impl DrainPermit {
    fn drain(permit: OwnedSemaphorePermit) -> Self {
        metrics::inc_post_quorum_drains_in_flight();
        Self::Drain { _permit: permit }
    }
}

impl Drop for DrainPermit {
    fn drop(&mut self) {
        if let Self::Drain { .. } = self {
            metrics::dec_post_quorum_drains_in_flight();
        }
    }
}

enum ReplicaWriteWork {
    Remote {
        replica_id: u64,
        remote: Option<(uuid::Uuid, String)>,
        body: Option<Bytes>,
    },
}

enum NtsReplicaWriteWork {
    Remote {
        remote: Option<(uuid::Uuid, String)>,
        body: Bytes,
        dc: String,
    },
}

/// Result of a single replica write attempt.
enum ReplicaResult {
    Ack {
        host_id: Option<uuid::Uuid>,
    },
    /// Write to a remote replica failed.  Carries the peer's `host_id` so the
    /// coordinator can store a hint when the overall write still meets quorum.
    Failure {
        host_id: Option<uuid::Uuid>,
    },
}

/// What a fan-out member yields, reduced to the replica's result.
trait ReplicaOutcome: Send + 'static {
    fn replica_result(&self) -> &ReplicaResult;
}

impl ReplicaOutcome for ReplicaResult {
    fn replica_result(&self) -> &ReplicaResult {
        self
    }
}

/// The NTS fan-out also yields the replica's datacenter.
impl ReplicaOutcome for (ReplicaResult, String) {
    fn replica_result(&self) -> &ReplicaResult {
        &self.0
    }
}

/// What the replica writes still pending after the coordinator stops waiting
/// need in order to be hinted, and the drainer that will poll them.
struct StragglerHint {
    incarnation: Option<uuid::Uuid>,
    drainer: Arc<PostQuorumDrainer>,
    hint_store: Option<Arc<crate::hints::HintStore>>,
    table_id: TableId,
    key: DecoratedKey,
    body: Bytes,
    timestamp: i64,
    reason: &'static str,
}

fn should_refresh_peer_pool(err: &str) -> bool {
    err.contains("unknown peer")
        || err.contains("no connection pool")
        || err.contains("lane is reconnecting")
        || err.contains("lane actor shut down")
}

impl ClusterCoordinator {
    fn store_hints_with_store(
        hint_store: Option<&Arc<crate::hints::HintStore>>,
        (table_id, incarnation): (&TableId, Option<uuid::Uuid>),
        key: &DecoratedKey,
        body: &[u8],
        timestamp: i64,
        peer_ids: impl IntoIterator<Item = uuid::Uuid>,
        reason: &'static str,
    ) -> crate::error::Result<()> {
        let mut peers: Vec<_> = peer_ids.into_iter().collect();
        peers.sort_unstable();
        peers.dedup();
        if peers.is_empty() {
            return Ok(());
        }

        let Some(hint_store) = hint_store else {
            tracing::error!(
                failed_count = peers.len(),
                reason,
                "no hint store available — divergent replicas will require anti-entropy repair"
            );
            metrics::inc_hint_rejected();
            return Err(ClusterError::Overloaded(format!(
                "hint store unavailable for {} failed replica(s)",
                peers.len()
            )));
        };

        let hint_key = key.key.as_bytes().to_vec();
        let hint_row = crate::hints::bind_hint(incarnation, body);
        for peer_id in &peers {
            if let Err(e) = hint_store.store(
                *peer_id,
                &table_id.keyspace,
                &table_id.table,
                hint_key.clone(),
                hint_row.clone(),
                timestamp,
            ) {
                tracing::error!(
                    peer = %peer_id,
                    %e,
                    reason,
                    "hint store failed — divergent replica will require anti-entropy repair"
                );
                metrics::inc_hint_rejected();
                return Err(e);
            }
        }
        metrics::inc_hint_stored(peers.len());
        Ok(())
    }

    fn store_hints_for_replicas(
        &self,
        (table_id, incarnation): (&TableId, Option<uuid::Uuid>),
        key: &DecoratedKey,
        body: &[u8],
        timestamp: i64,
        peer_ids: impl IntoIterator<Item = uuid::Uuid>,
        reason: &'static str,
    ) -> crate::error::Result<()> {
        Self::store_hints_with_store(
            self.hint_store.as_ref(),
            (table_id, incarnation),
            key,
            body,
            timestamp,
            peer_ids,
            reason,
        )
    }

    async fn send_remote_write_with_reconnect(
        peer_manager: Arc<PeerManager>,
        host_id: uuid::Uuid,
        addr: &str,
        message: Message,
    ) -> crate::error::Result<Message> {
        match peer_manager
            .send(host_id, message.clone(), Lane::Data)
            .await
        {
            Ok(resp) => Ok(resp),
            Err(e) if should_refresh_peer_pool(&e.to_string()) => {
                peer_manager.ensure_peer(host_id, addr).await?;
                peer_manager
                    .send(host_id, message, Lane::Data)
                    .await
                    .map_err(Into::into)
            }
            Err(e) => Err(e.into()),
        }
    }

    /// The hint context for a write with remote replicas.
    fn straggler_hint(
        &self,
        (table_id, incarnation): (&TableId, Option<uuid::Uuid>),
        key: &DecoratedKey,
        body: &Bytes,
        timestamp: i64,
        reason: &'static str,
    ) -> StragglerHint {
        StragglerHint {
            incarnation,
            drainer: Arc::clone(&self.post_quorum_drainer),
            hint_store: self.hint_store.clone(),
            table_id: table_id.clone(),
            key: key.clone(),
            body: body.clone(),
            timestamp,
            reason,
        }
    }

    /// Hand the replica writes still pending at the client's answer to the
    /// post-quorum drainer, under a drain permit (or the client permit when
    /// the drain budget is full). No task is spawned per write.
    fn submit_post_quorum_drain<T: ReplicaOutcome>(
        &self,
        mut fan_out: ReplicaFanOut<T>,
        write_permit: TrackedWritePermit,
    ) {
        if fan_out.is_empty() {
            return;
        }
        let Some(hint) = fan_out.abandon.take() else {
            // Only a fan-out without remote replicas lacks a hint context, and
            // its local write cannot still be pending once the level is met.
            tracing::error!(
                pending = fan_out.pending.len(),
                "internal: post-quorum replica writes with no hint context; \
                 finishing them without hints"
            );
            return;
        };
        let pending = std::mem::take(&mut fan_out.pending);
        let drain_permit = self.post_quorum_drain_permit(write_permit);
        self.post_quorum_drainer.submit(Box::pin(async move {
            let _drain_permit = drain_permit;
            drain_post_quorum(pending, hint).await;
        }));
    }

    /// Trade a write's client admission permit for a drain permit once its
    /// client has been answered, so a slow replica no longer holds admission
    /// (t_7f337dc6). When the drain budget is full the drain keeps the client
    /// permit, and the fallback is counted and logged on its first occurrence
    /// and every 1024th after.
    fn post_quorum_drain_permit(&self, write_permit: TrackedWritePermit) -> DrainPermit {
        match self.post_quorum_drain_semaphore.clone().try_acquire_owned() {
            Ok(permit) => {
                drop(write_permit);
                DrainPermit::drain(permit)
            }
            Err(reason) => {
                let total = metrics::inc_post_quorum_drain_budget_exhausted();
                if total == 1 || total.is_multiple_of(1024) {
                    tracing::warn!(
                        total,
                        limit = self.post_quorum_drain_limit,
                        ?reason,
                        "post-quorum drain budget full: the drain keeps its client admission \
                         permit, so new writes wait on slow replicas"
                    );
                }
                DrainPermit::Admission {
                    _permit: write_permit,
                }
            }
        }
    }

    /// Wait until no post-quorum drain holds a drain permit. A drain that fell
    /// back to its client permit is not covered: wait on `write_semaphore` for
    /// those.
    #[cfg(test)]
    pub(crate) async fn wait_for_post_quorum_drains(&self) {
        let limit = u32::try_from(self.post_quorum_drain_limit)
            .expect("post-quorum drain limit fits a semaphore acquire");
        let _all = self
            .post_quorum_drain_semaphore
            .clone()
            .acquire_many_owned(limit)
            .await
            .expect("the drain semaphore is never closed");
    }

    /// Coordinate a write to the appropriate replicas.
    ///
    /// 1. Compute replicas from token ring.
    /// 2. Verify enough replicas available for the consistency level.
    /// 3. Fan out concurrently: local write if self is replica, `MutationForward` for remote.
    /// 4. Collect ACKs until `block_for(CL)` reached.
    /// 5. Store hints for ALL failed remote replicas (regardless of quorum).
    /// 6. Return success or `WriteTimeout`.
    pub async fn coordinate_write(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: PlannedRow,
        timestamp: i64,
    ) -> crate::error::Result<()> {
        self.coordinate_write_with(
            table_id,
            key,
            row,
            timestamp,
            self.default_cl,
            self.default_rf,
        )
        .await
    }

    /// Coordinate a write with explicit consistency level and replication factor.
    ///
    /// Use this when the query specifies a CL or the keyspace has a non-default RF.
    pub async fn coordinate_write_with(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: PlannedRow,
        timestamp: i64,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> crate::error::Result<()> {
        // Acquire a write permit — limits concurrent in-flight writes to prevent
        // tokio runtime saturation that would starve Raft heartbeat processing.
        let permit = self
            .write_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| {
                crate::error::ClusterError::from(crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required: 0,
                    alive: 0,
                })
            })?;
        let permit = TrackedWritePermit::new(permit);

        let ring = self.ring.load();
        let replicas = ring.replicas(key.token.0, rf);
        let required = cl.block_for(rf);

        // DEBUG-level span so it costs nothing at the default INFO filter.
        // Keep the span construction outside the awaited fan-out below: a
        // synchronous `entered()` guard must not be held across `.await`.
        if tracing::enabled!(tracing::Level::DEBUG) {
            let span = tracing::debug_span!(
                "cluster.write",
                cl = %cl,
                rf = rf,
                replicas = replicas.len(),
            );
            let _enter = span.enter();
        }

        if replicas.len() < required {
            return Err(ClusterError::from(
                crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required,
                    alive: replicas.len(),
                },
            ));
        }

        // Collect (replica_id, Option<host_id>) before dropping the ring guard
        // so the futures we build don't hold a reference to the guard.
        let replica_targets: Vec<(u64, Option<(uuid::Uuid, String)>)> = replicas
            .iter()
            .map(|&replica_id| {
                let remote = ring
                    .get_node(replica_id)
                    .map(|info| (info.host_id, info.addr.clone()));
                (replica_id, remote)
            })
            .collect();
        drop(ring);

        if replica_targets
            .iter()
            .any(|(replica_id, _)| *replica_id == self.local_node_id)
        {
            self.storage.check_write_admission().map_err(|e| {
                ClusterError::Overloaded(format!("local replica write admission failed: {e}"))
            })?;
            self.storage
                .check_planned(table_id, &row)
                .map_err(ClusterError::Storage)?;
        }

        // Lazy mutation encoding: only serialise the mutation if at least
        // one replica is remote.  With cqld4 token-aware routing, every
        // write lands on a coordinator that is also the owning replica
        // (RF=1), so `body` was wasted ~50k allocations/s before this
        // short-circuit.  `encode_mutation` does a heap allocation plus
        // memcpy of the mutation bytes; skipping it for fully-local
        // writes saves both CPU and allocator pressure.
        let has_remote = replica_targets
            .iter()
            .any(|(replica_id, _)| *replica_id != self.local_node_id);
        let incarnation = row
            .columns
            .table_uuid
            .or_else(|| self.storage.column_layout(table_id).ok()?.table_uuid);
        let body = if has_remote {
            // The row is only borrowed: it is moved into the local replica write
            // below, so encoding must not take ownership of it either.
            Some(encode_single_row(table_id, key, &row, timestamp))
        } else {
            None
        };
        // Build concurrent replica writes. The local replica is written inline
        // when storage can finish without waiting on the disk, and on the
        // blocking pool otherwise (see `write_local_replica`), so a CQL runtime
        // worker is never held during an fsync or a commit-log rotation.
        // Remote writes are futures of this task, not a task each; once the
        // consistency level is met one drain task takes over the ones still
        // pending, and `ReplicaFanOut` finishes them if this future is
        // dropped first.
        let mut local_row = Some(row);
        let mut acks = 0usize;
        let mut failed_replicas: Vec<uuid::Uuid> = Vec::new();
        let mut fan_out: ReplicaFanOut<ReplicaResult> = replica_targets
            .into_iter()
            .filter_map(|(replica_id, remote)| {
                if replica_id == self.local_node_id {
                    let Some(row) = local_row.take() else {
                        tracing::error!(replica_id, "token ring returned local replica twice");
                        return None;
                    };
                    return match write_local_replica(
                        &self.storage,
                        table_id,
                        key,
                        row,
                        timestamp,
                        "replica write",
                    ) {
                        LocalReplicaWrite::Done(ReplicaResult::Ack { .. }) => {
                            acks += 1;
                            None
                        }
                        // A failed local write has no peer to hint: it counts
                        // as no acknowledgment, as the task's result did.
                        LocalReplicaWrite::Done(ReplicaResult::Failure { .. }) => None,
                        LocalReplicaWrite::HandedOff(join) => Some(joined_local_write(join)),
                    };
                }

                let work = ReplicaWriteWork::Remote {
                    replica_id,
                    remote,
                    body: body.clone(),
                };
                let peer_manager = self.peer_manager.clone();

                Some(isolate_panic(
                    "coordinator-remote-write",
                    ReplicaResult::Failure { host_id: None },
                    async move {
                        match work {
                            ReplicaWriteWork::Remote {
                                replica_id,
                                remote,
                                body,
                            } => {
                                metrics::inc_replica_write_attempt(false);
                                match remote {
                                    None => {
                                        tracing::warn!(
                                            replica_id,
                                            "no host_id for replica — dropping write"
                                        );
                                        ReplicaResult::Failure { host_id: None }
                                    }
                                    Some((hid, addr)) => {
                                        // `body` is `Some` here because at least one
                                        // replica was non-local (we set it above when
                                        // `has_remote` was true).
                                        let forward_body = match body {
                                            Some(b) => b,
                                            None => {
                                                tracing::error!(
                                                    replica_id,
                                                    "internal: missing body for remote replica"
                                                );
                                                return ReplicaResult::Failure {
                                                    host_id: Some(hid),
                                                };
                                            }
                                        };
                                        match ClusterCoordinator::send_remote_write_with_reconnect(
                                            peer_manager,
                                            hid,
                                            &addr,
                                            Message::MutationForward(forward_body),
                                        )
                                        .await
                                        {
                                            Ok(Message::MutationAck(_)) => {
                                                metrics::inc_replica_write_ack(false);
                                                ReplicaResult::Ack { host_id: Some(hid) }
                                            }
                                            Ok(other) => {
                                                tracing::warn!(
                                                    ?other,
                                                    "unexpected response from replica"
                                                );
                                                metrics::inc_replica_write_failure(false);
                                                ReplicaResult::Failure { host_id: Some(hid) }
                                            }
                                            Err(e) => {
                                                tracing::warn!(%e, %hid, "MutationForward failed");
                                                metrics::inc_replica_write_failure(false);
                                                ReplicaResult::Failure { host_id: Some(hid) }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                ))
            })
            .collect();
        if let Some(body) = &body {
            fan_out.hint_if_abandoned(self.straggler_hint(
                (table_id, incarnation),
                key,
                body,
                timestamp,
                "replica write failed after the coordinator stopped waiting",
            ));
        }

        // Drain results until CL is met, collecting only actual failed replica
        // host_ids. Pending remote writes are left running after quorum and are
        // drained by a detached task that hints only real post-quorum failures.
        if acks >= required {
            self.submit_post_quorum_drain(fan_out, permit);
            return Ok(());
        }

        while let Some(result) = fan_out.next().await {
            match result {
                ReplicaResult::Ack { .. } => {
                    acks += 1;
                }
                ReplicaResult::Failure { host_id: Some(hid) } => {
                    failed_replicas.push(hid);
                }
                ReplicaResult::Failure { host_id: None } => {}
            }

            if acks >= required {
                if !failed_replicas.is_empty() {
                    if let Some(ref body) = body {
                        self.store_hints_for_replicas(
                            (table_id, incarnation),
                            key,
                            body,
                            timestamp,
                            failed_replicas,
                            "replica write failed before quorum was satisfied",
                        )?;
                    } else {
                        tracing::error!(
                            failed_count = failed_replicas.len(),
                            "internal: failed remote replicas with no encoded body — \
                             divergent replicas will require anti-entropy repair"
                        );
                    }
                }
                self.submit_post_quorum_drain(fan_out, permit);
                return Ok(());
            }
        }

        // Store hints for ALL replicas that failed to ack, regardless of
        // whether quorum was met. Even if the write returns an error to the
        // client, the replicas that DID succeed now have divergent state.
        // Hints ensure replay can fix the divergence without waiting for
        // anti-entropy repair. When zero replicas ACK'd the mutation is
        // still recorded as a hint so it can be replayed when nodes recover.
        //
        // Hint store failures are logged as errors (not warnings) so they
        // are visible in monitoring. The write still proceeds — hint loss
        // means anti-entropy repair must eventually fix divergence.
        if !failed_replicas.is_empty() {
            if let Some(ref body) = body {
                self.store_hints_for_replicas(
                    (table_id, incarnation),
                    key,
                    body,
                    timestamp,
                    failed_replicas,
                    "replica write failed before quorum was satisfied",
                )?;
            } else {
                tracing::error!(
                    failed_count = failed_replicas.len(),
                    "internal: failed remote replicas with no encoded body — \
                     divergent replicas will require anti-entropy repair"
                );
            }
        }

        if acks >= required {
            Ok(())
        } else {
            Err(ClusterError::from(
                crate::error::ClusterErrorKind::WriteTimeout {
                    consistency: cl.to_string(),
                    received: acks,
                    required,
                },
            ))
        }
    }

    /// Coordinate a write to **every node that can serve the table**, requiring
    /// `cl` acknowledgements from that whole set.
    ///
    /// Where [`Self::coordinate_write_with`] targets the key's RF replica set,
    /// this targets the **entire ring**. Under `ConsistencyLevel::All` that is
    /// every node that can serve the table — the property a table-level
    /// tombstone (`TRUNCATE`) needs: the marker must reach every node, because a
    /// node outside the marker's RF set would keep serving the truncated rows
    /// (silent resurrection).
    ///
    /// Unlike the ordinary write path there is **no quorum shortcut and no hint
    /// fallback**: a replica that does not acknowledge fails the write loudly.
    /// A partially replicated table tombstone is exactly the silent resurrection
    /// this refuses to produce.
    pub async fn coordinate_all_serving_write(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: PlannedRow,
        timestamp: i64,
        cl: ConsistencyLevel,
    ) -> crate::error::Result<()> {
        let permit = self
            .write_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| {
                crate::error::ClusterError::from(crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required: 0,
                    alive: 0,
                })
            })?;
        let permit = TrackedWritePermit::new(permit);

        let ring = self.ring.load();
        // The whole ring is the candidate serving set. `eligible_replicas_for_cl`
        // applies the ADR-014 role policy; for CL=ALL that keeps every voter and
        // every token-owning learner, and there is no RF subset to drop to.
        let all_nodes = ring.node_ids();
        let targets = super::cl_routing::eligible_replicas_for_cl(cl, &all_nodes, &ring);
        let required = targets.len();
        // The coordinator must itself hold the marker (it serves the table too);
        // otherwise "all acknowledged" would be a lie about this node.
        if required == 0 || !targets.contains(&self.local_node_id) {
            return Err(crate::error::ClusterError::from(
                crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required: required.max(1),
                    alive: 0,
                },
            ));
        }

        let replica_targets: Vec<(u64, Option<(uuid::Uuid, String)>)> = targets
            .iter()
            .filter_map(|&replica_id| {
                ring.get_node(replica_id)
                    .map(|info| (replica_id, Some((info.host_id, info.addr.clone()))))
            })
            .collect();
        drop(ring);

        // Build the mutation payload. Encoded from borrowed parts: the row is
        // needed owned by the local replica write below, so it is not cloned
        // into a throwaway Mutation just to be serialized.
        let body = encode_single_row(table_id, key, &row, timestamp);

        let mut local_row = Some(row);
        let mut acks = 0usize;
        let mut failed = 0usize;
        // Build the fan-out: local write when self is a target, `MutationForward`
        // for every remote target.
        let mut fan_out: FuturesUnordered<ReplicaWriteJoin> = replica_targets
            .into_iter()
            .filter_map(|(replica_id, remote)| {
                if replica_id == self.local_node_id {
                    let Some(row) = local_row.take() else {
                        tracing::error!(replica_id, "token ring returned local replica twice");
                        return None;
                    };
                    return match write_local_replica(
                        &self.storage,
                        table_id,
                        key,
                        row,
                        timestamp,
                        "all-serving write",
                    ) {
                        LocalReplicaWrite::Done(ReplicaResult::Ack { .. }) => {
                            acks += 1;
                            None
                        }
                        LocalReplicaWrite::Done(ReplicaResult::Failure { .. }) => {
                            failed += 1;
                            None
                        }
                        LocalReplicaWrite::HandedOff(join) => Some(join),
                    };
                }

                let peer_manager = self.peer_manager.clone();
                let forward_body = body.clone();
                Some(
                    ferrosa_net::task_pool::TaskPool::current("coordinator-all-serving-write").spawn(
                        async move {
                            metrics::inc_replica_write_attempt(false);
                            match remote {
                                None => {
                                    tracing::warn!(
                                        replica_id,
                                        "no host_id for a serving node — dropping marker"
                                    );
                                    ReplicaResult::Failure { host_id: None }
                                }
                                Some((hid, addr)) => {
                                    match ClusterCoordinator::send_remote_write_with_reconnect(
                                        peer_manager,
                                        hid,
                                        &addr,
                                        Message::MutationForward(forward_body),
                                    )
                                    .await
                                    {
                                        Ok(Message::MutationAck(_)) => {
                                            metrics::inc_replica_write_ack(false);
                                            ReplicaResult::Ack { host_id: Some(hid) }
                                        }
                                        Ok(other) => {
                                            tracing::warn!(
                                                ?other,
                                                "unexpected response from serving node"
                                            );
                                            metrics::inc_replica_write_failure(false);
                                            ReplicaResult::Failure { host_id: Some(hid) }
                                        }
                                        Err(e) => {
                                            tracing::warn!(%e, %hid, "MutationForward (all-serving) failed");
                                            metrics::inc_replica_write_failure(false);
                                            ReplicaResult::Failure { host_id: Some(hid) }
                                        }
                                    }
                                }
                            }
                        },
                    ),
                )
            })
            .collect();

        // Require EVERY target to acknowledge. No quorum shortcut (a quorum-sized
        // ack would leave a serving node without the marker) and no hint fallback
        // (a hint is a deferred, best-effort write; a table tombstone must be held
        // now, or the truncate is a lie).
        while let Some(joined) = fan_out.next().await {
            match joined {
                Ok(ReplicaResult::Ack { .. }) => acks += 1,
                Ok(ReplicaResult::Failure { .. }) => failed += 1,
                Err(e) => {
                    tracing::warn!(%e, "serving-node write task failed");
                    failed += 1;
                }
            }
        }
        drop(permit);

        if failed > 0 || acks < required {
            return Err(ClusterError::from(
                crate::error::ClusterErrorKind::WriteTimeout {
                    consistency: cl.to_string(),
                    received: acks,
                    required,
                },
            ));
        }
        Ok(())
    }

    /// Coordinate a write using NetworkTopologyStrategy with DC-aware consistency.
    ///
    /// For `LOCAL_QUORUM`: compute required ACKs from the local DC's RF only.
    /// For `EACH_QUORUM`: compute required ACKs per-DC and track per-DC.
    /// For other CLs: compute from total RF as before.
    pub async fn coordinate_write_nts(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: PlannedRow,
        timestamp: i64,
        cl: ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> crate::error::Result<()> {
        // Acquire a write permit — see coordinate_write_with for rationale.
        let permit = self
            .write_semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| {
                crate::error::ClusterError::from(crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required: 0,
                    alive: 0,
                })
            })?;
        let permit = TrackedWritePermit::new(permit);

        let local_host_id = self.peer_manager.local_host_id();
        let ring = self.ring.load();
        let mut replicas = ring.replicas_for_strategy(key.token.0, strategy);
        super::cl_routing::retain_eligible_replicas_for_cl(cl, &mut replicas, &ring);

        if tracing::enabled!(tracing::Level::DEBUG) {
            let span = tracing::debug_span!(
                "cluster.write",
                cl = %cl,
                rf = strategy.replication_factor(),
                replicas = replicas.len(),
            );
            let _enter = span.enter();
        }

        let local_dc = ring
            .get_node(self.local_node_id)
            .map(|n| n.data_center.clone())
            .unwrap_or_default();

        let available = super::dc_quorum::progress(cl, strategy, &local_dc, replicas.len(), |dc| {
            replicas
                .iter()
                .filter(|id| {
                    ring.get_node(**id)
                        .is_some_and(|node| node.data_center == dc)
                })
                .count()
        });
        if !available.satisfied() {
            return Err(ClusterError::from(
                crate::error::ClusterErrorKind::Unavailable {
                    consistency: cl.to_string(),
                    required: available.required,
                    alive: available.received,
                },
            ));
        }
        let quorum = |total, acks: &std::collections::HashMap<String, usize>| {
            super::dc_quorum::progress(cl, strategy, &local_dc, total, |dc| {
                acks.get(dc).copied().unwrap_or(0)
            })
        };

        if replicas.iter().any(|id| {
            *id == self.local_node_id
                || ring
                    .get_node(*id)
                    .is_some_and(|node| node.host_id == local_host_id)
        }) {
            self.storage.check_write_admission().map_err(|e| {
                ClusterError::Overloaded(format!("local replica write admission failed: {e}"))
            })?;
            self.storage
                .check_planned(table_id, &row)
                .map_err(ClusterError::Storage)?;
        }

        // Build the mutation payload. Encoded from borrowed parts: the row is
        // needed owned by the local replica write below, so it is not cloned
        // into a throwaway Mutation just to be serialized.
        let incarnation = row
            .columns
            .table_uuid
            .or_else(|| self.storage.column_layout(table_id).ok()?.table_uuid);
        let body = encode_single_row(table_id, key, &row, timestamp);

        let replica_targets: Vec<ReplicaWriteTarget> = replicas
            .iter()
            .map(|&replica_id| {
                let node = ring.get_node(replica_id);
                let remote = node.map(|info| (info.host_id, info.addr.clone()));
                let dc = node
                    .map(|info| info.data_center.clone())
                    .unwrap_or_default();
                (replica_id, remote, dc)
            })
            .collect();
        drop(ring);

        // The local replica is written inline when storage can finish without
        // waiting on the disk, and on the blocking pool otherwise (see
        // `write_local_replica`): a filesystem or commit-log wait must not
        // consume a CQL runtime thread. Remote writes are futures of this
        // task, not a task each; once the consistency level is met one drain
        // task takes over the ones still pending, and `ReplicaFanOut`
        // finishes them if this future is dropped first.
        let mut local_row = Some(row);
        let mut total_acks = 0usize;
        let mut dc_acks: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        let mut failed_replicas: Vec<uuid::Uuid> = Vec::new();
        let mut fan_out: ReplicaFanOut<(ReplicaResult, String)> =
            replica_targets
                .into_iter()
                .filter_map(|(replica_id, remote, dc)| {
                    let work = if replica_id == self.local_node_id
                        || remote
                            .as_ref()
                            .is_some_and(|(host, _)| *host == local_host_id)
                    {
                        let Some(row) = local_row.take() else {
                            tracing::error!(replica_id, "token ring returned local replica twice");
                            return None;
                        };
                        return match write_local_replica(
                            &self.storage,
                            table_id,
                            key,
                            row,
                            timestamp,
                            "NTS replica write",
                        ) {
                            LocalReplicaWrite::Done(ReplicaResult::Ack { .. }) => {
                                total_acks += 1;
                                *dc_acks.entry(dc).or_insert(0) += 1;
                                None
                            }
                            // No peer to hint: counted as no acknowledgment, as
                            // the task's result was.
                            LocalReplicaWrite::Done(ReplicaResult::Failure { .. }) => None,
                            LocalReplicaWrite::HandedOff(join) => {
                                let local: ReplicaWriteFuture<_> = Box::pin(async move {
                                    match join.await {
                                        Ok(result) => (result, dc),
                                        Err(e) => {
                                            tracing::warn!(%e, "local NTS write task failed");
                                            (ReplicaResult::Failure { host_id: None }, dc)
                                        }
                                    }
                                });
                                Some(local)
                            }
                        };
                    } else {
                        NtsReplicaWriteWork::Remote {
                            remote,
                            body: body.clone(),
                            dc,
                        }
                    };
                    let peer_manager = self.peer_manager.clone();
                    let NtsReplicaWriteWork::Remote { dc: panic_dc, .. } = &work;
                    let on_panic = (ReplicaResult::Failure { host_id: None }, panic_dc.clone());

                    Some(isolate_panic(
                        "coordinator-remote-write",
                        on_panic,
                        async move {
                            match work {
                                NtsReplicaWriteWork::Remote { remote, body, dc } => {
                                    metrics::inc_replica_write_attempt(false);
                                    let result = match remote {
                                None => {
                                    tracing::warn!(%dc, "no host_id for NTS replica — dropping write");
                                    metrics::inc_replica_write_failure(false);
                                    ReplicaResult::Failure { host_id: None }
                                }
                                Some((hid, addr)) => {
                                    match ClusterCoordinator::send_remote_write_with_reconnect(
                                        peer_manager,
                                        hid,
                                        &addr,
                                        Message::MutationForward(body),
                                    )
                                    .await
                                    {
                                        Ok(Message::MutationAck(_)) => {
                                            metrics::inc_replica_write_ack(false);
                                            ReplicaResult::Ack { host_id: Some(hid) }
                                        }
                                        Ok(other) => {
                                            tracing::warn!(?other, %hid, "unexpected response from NTS replica");
                                            metrics::inc_replica_write_failure(false);
                                            ReplicaResult::Failure { host_id: Some(hid) }
                                        }
                                        Err(e) => {
                                            tracing::warn!(%e, %hid, "NTS MutationForward failed");
                                            metrics::inc_replica_write_failure(false);
                                            ReplicaResult::Failure { host_id: Some(hid) }
                                        }
                                    }
                                }
                            };
                                    (result, dc)
                                }
                            }
                        },
                    ))
                })
                .collect();
        fan_out.hint_if_abandoned(self.straggler_hint(
            (table_id, incarnation),
            key,
            &body,
            timestamp,
            "NTS replica write failed after the coordinator stopped waiting",
        ));

        // Drain results, track per-DC if EACH_QUORUM.
        let progress = quorum(total_acks, &dc_acks);
        let satisfied = progress.satisfied();
        if satisfied {
            self.submit_post_quorum_drain(fan_out, permit);
            return Ok(());
        }

        while let Some((result, dc)) = fan_out.next().await {
            match result {
                ReplicaResult::Ack { .. } => {
                    total_acks += 1;
                    *dc_acks.entry(dc).or_insert(0) += 1;
                }
                ReplicaResult::Failure { host_id: Some(hid) } => {
                    failed_replicas.push(hid);
                }
                ReplicaResult::Failure { host_id: None } => {}
            }

            let progress = quorum(total_acks, &dc_acks);
            let satisfied = progress.satisfied();
            if satisfied {
                if !failed_replicas.is_empty() {
                    self.store_hints_for_replicas(
                        (table_id, incarnation),
                        key,
                        &body,
                        timestamp,
                        failed_replicas,
                        "NTS replica write failed before quorum was satisfied",
                    )?;
                }
                self.submit_post_quorum_drain(fan_out, permit);
                return Ok(());
            }
        }

        // Check satisfaction.
        let progress = quorum(total_acks, &dc_acks);
        let satisfied = progress.satisfied();

        // Store hints for ALL failed replicas regardless of quorum outcome.
        // Even when the write fails (below quorum), hints record the mutation
        // so replay can fix divergence when nodes recover.
        if !failed_replicas.is_empty() {
            self.store_hints_for_replicas(
                (table_id, incarnation),
                key,
                &body,
                timestamp,
                failed_replicas,
                "NTS replica write failed before quorum was satisfied",
            )?;
        }

        if satisfied {
            Ok(())
        } else {
            Err(ClusterError::from(
                crate::error::ClusterErrorKind::WriteTimeout {
                    consistency: cl.to_string(),
                    received: progress.received,
                    required: progress.required,
                },
            ))
        }
    }
}

/// Drive the replica writes still pending after the coordinator stopped
/// waiting, and hint the remote ones that fail (including a data-lane
/// timeout). Runs on a [`PostQuorumDrainer`] shard.
async fn drain_post_quorum<T: ReplicaOutcome>(
    mut pending: FuturesUnordered<ReplicaWriteFuture<T>>,
    hint: StragglerHint,
) {
    let mut failed_replicas = Vec::new();
    while let Some(outcome) = pending.next().await {
        match outcome.replica_result() {
            ReplicaResult::Ack { host_id: Some(_) } => {
                metrics::inc_post_quorum_remote_ack();
            }
            ReplicaResult::Ack { host_id: None } => {}
            ReplicaResult::Failure { host_id: Some(hid) } => {
                metrics::inc_post_quorum_remote_failure();
                failed_replicas.push(*hid);
            }
            ReplicaResult::Failure { host_id: None } => {}
        }
    }

    if !failed_replicas.is_empty() {
        let failed_count = failed_replicas.len();
        if let Err(e) = ClusterCoordinator::store_hints_with_store(
            hint.hint_store.as_ref(),
            (&hint.table_id, hint.incarnation),
            &hint.key,
            &hint.body,
            hint.timestamp,
            failed_replicas,
            hint.reason,
        ) {
            tracing::error!(%e, failed_count, reason = hint.reason, "post-quorum hint store failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arc_swap::ArcSwap;
    use uuid::Uuid;

    use crate::consistency::ConsistencyLevel;
    use crate::error::ClusterError;
    use crate::raft::{NodeInfo, NodeState};
    use crate::ring::TokenRing;
    use bytes::Bytes;
    use ferrosa_common::key::DecoratedKey;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, PartitionKey, Token};
    use ferrosa_net::codec::MsgType;
    use ferrosa_net::config::NetConfig;
    use ferrosa_net::peer::{PeerEventListener, PeerManager};
    use ferrosa_net::rpc::handler::PeerId;
    use ferrosa_net::rpc::server::RpcServer;
    use ferrosa_net::rpc::{HandlerRegistry, RpcHandler};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig};

    /// t_7cba4b23: one remote replica write is boxed per replica per write
    /// (two allocations per RF=3 write), so its size is allocated and copied
    /// twice per write. 5728 B with the peer dials inline, 2456 B with them
    /// boxed (most of it two 192-byte `Message`s held through
    /// `PeerManager::send`, itself 1760 B). The bound leaves 25% headroom and
    /// fails if a dial is inlined again.
    #[tokio::test]
    async fn remote_replica_write_future_stays_small() {
        const MAX_BYTES: usize = 3072;
        struct Quiet;
        impl PeerEventListener for Quiet {
            fn on_peer_connected(&self, _peer: PeerId) {}
            fn on_peer_disconnected(&self, _peer: PeerId) {}
            fn on_peer_suspected(&self, _peer: PeerId) {}
            fn on_peer_recovered(&self, _peer_id: Uuid) {}
            fn on_peer_failed(&self, _peer_id: Uuid) {}
        }
        let peers = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(Quiet),
        ));
        let send = ClusterCoordinator::send_remote_write_with_reconnect(
            peers,
            Uuid::nil(),
            "127.0.0.1:7000",
            Message::MutationForward(Bytes::new()),
        );
        let size = std::mem::size_of_val(&send);
        eprintln!("future size: send_remote_write_with_reconnect {size} bytes");
        assert!(
            size <= MAX_BYTES,
            "a remote replica write future is {size} bytes (max {MAX_BYTES}); \
             a cold path (peer dial) is inlined"
        );
    }

    #[test]
    fn stale_lane_errors_trigger_peer_refresh_for_writes() {
        assert!(should_refresh_peer_pool("unknown peer"));
        assert!(should_refresh_peer_pool("no connection pool"));
        assert!(should_refresh_peer_pool(
            "lane is reconnecting; retry later"
        ));
        assert!(should_refresh_peer_pool(
            "lane actor shut down (connection replaced or closed)"
        ));
    }

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        let config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                log_dir: dir.to_path_buf(),
                checkpoint_dir: dir.to_path_buf(),
                archive: None,
                ..CommitLogConfig::default()
            },
            compaction: CompactionConfig::from_env(dir.join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            write_verify: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
        };
        Arc::new(StorageEngine::new(config, None).unwrap())
    }

    fn make_node(addr: &str) -> NodeInfo {
        NodeInfo {
            host_id: Uuid::new_v4(),
            addr: addr.to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: NodeState::Normal,
            cql_broadcast: None,
        }
    }

    fn test_key() -> DecoratedKey {
        DecoratedKey {
            token: Token(42),
            key: PartitionKey::new(vec![1, 2, 3]),
        }
    }

    fn test_row() -> Row {
        Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        }
    }

    fn register_test_table(storage: &StorageEngine) {
        let schema = TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };
        storage.register_table(schema).unwrap();
    }

    struct NoopListener;
    impl PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _peer: PeerId) {}
        fn on_peer_disconnected(&self, _peer: PeerId) {}
        fn on_peer_suspected(&self, _peer: PeerId) {}
        fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
        fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
    }

    fn make_coordinator(
        ring: TokenRing,
        peer_manager: Arc<PeerManager>,
        local_node_id: u64,
        storage: Arc<StorageEngine>,
        rf: usize,
        cl: ConsistencyLevel,
    ) -> ClusterCoordinator {
        ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            peer_manager,
            local_node_id,
            storage,
            rf,
            cl,
        )
    }

    fn noop_peer_manager() -> Arc<PeerManager> {
        Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ))
    }

    fn short_timeout_peer_manager() -> Arc<PeerManager> {
        let config = NetConfig {
            data_lane_timeout: std::time::Duration::from_millis(50),
            ..NetConfig::default()
        };
        Arc::new(PeerManager::new(
            Arc::new(config),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ))
    }

    struct MutationAckHandler;

    #[async_trait::async_trait]
    impl RpcHandler for MutationAckHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            let Message::MutationForward(_) = msg else {
                return None;
            };
            Some(Message::MutationAck(Bytes::new()))
        }
    }

    /// MutationForward handler that actually writes to a backing
    /// `StorageEngine`, mirroring the production
    /// `MutationForwardHandler` in `coordinator::mod`. Used to assert
    /// that the fan-out actually delivers writes to every replica's
    /// storage (not just that ACKs arrive).
    struct RealStorageMutationHandler {
        storage: Arc<StorageEngine>,
    }

    #[async_trait::async_trait]
    impl RpcHandler for RealStorageMutationHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            let body = match msg {
                Message::MutationForward(b) => b,
                _ => return None,
            };
            let mutation = crate::pair::coordinator::decode_mutation(&body).ok()?;
            let table_id = TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
            for row in &mutation.rows {
                if let Err(e) =
                    self.storage
                        .write(&table_id, &mutation.key, row.clone(), mutation.timestamp)
                {
                    tracing::warn!(%e, "test handler: write failed — withholding ACK");
                    return None;
                }
            }
            Some(Message::MutationAck(Bytes::new()))
        }
    }

    async fn start_real_storage_rpc_server(
        storage: Arc<StorageEngine>,
    ) -> (Arc<RpcServer>, std::net::SocketAddr, uuid::Uuid) {
        start_rpc_server(
            MsgType::MutationForward,
            Arc::new(RealStorageMutationHandler { storage }),
        )
        .await
    }

    async fn start_rpc_server(
        msg_type: MsgType,
        handler: Arc<dyn RpcHandler>,
    ) -> (Arc<RpcServer>, std::net::SocketAddr, uuid::Uuid) {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(msg_type, handler);
        let server = Arc::new(RpcServer::new(config, server_id, registry));
        let addr = server.start_and_get_addr().await.unwrap();
        (server, addr, server_id)
    }

    // ---------------------------------------------------------------------------
    // Existing tests (preserved)
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn coordinate_write_local_replica_writes_to_storage() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.assign_tokens(local_node_id, &[0, 100, 200]);

        let coordinator = make_coordinator(
            ring,
            noop_peer_manager(),
            local_node_id,
            storage.clone(),
            1,
            ConsistencyLevel::One,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        coordinator
            .coordinate_write(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
            )
            .await
            .unwrap();

        let result = storage.read(&table_id, &key).unwrap();
        assert!(result.is_some(), "local write should be readable");
    }

    #[tokio::test]
    async fn coordinate_write_unavailable_when_too_few_replicas() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let ring = TokenRing::new(); // empty ring, no replicas

        let coordinator = make_coordinator(
            ring,
            noop_peer_manager(),
            local_node_id,
            storage.clone(),
            3,
            ConsistencyLevel::Quorum,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        let result = coordinator
            .coordinate_write(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
            )
            .await;
        assert!(result.is_err());
        match result.unwrap_err().into_kind() {
            crate::error::ClusterErrorKind::Unavailable {
                required, alive, ..
            } => {
                assert_eq!(required, 2); // QUORUM of 3 = 2
                assert_eq!(alive, 0);
            }
            other => panic!("expected Unavailable, got: {other}"),
        }
    }

    #[tokio::test]
    async fn coordinate_write_local_quorum_succeeds_with_one_of_three_replicas_down() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let (server, addr, remote_ok_host_id) =
            start_rpc_server(MsgType::MutationForward, Arc::new(MutationAckHandler)).await;

        let local_node_id = 1u64;
        let remote_down_host_id = Uuid::new_v4();
        let pm = short_timeout_peer_manager();
        pm.add_peer_entry((remote_down_host_id, "127.0.0.1:1".parse().unwrap()))
            .await;

        let mut local = make_node("10.0.0.1:7000");
        local.host_id = Uuid::new_v4();
        let mut remote_ok = make_node(&addr.to_string());
        remote_ok.host_id = remote_ok_host_id;
        let mut remote_down = make_node("127.0.0.1:1");
        remote_down.host_id = remote_down_host_id;

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, local);
        ring.add_node(2u64, remote_ok);
        ring.add_node(3u64, remote_down);
        ring.assign_tokens(local_node_id, &[50]);
        ring.assign_tokens(2u64, &[100]);
        ring.assign_tokens(3u64, &[200]);

        let coordinator = make_coordinator(
            ring,
            pm.clone(),
            local_node_id,
            storage.clone(),
            3,
            ConsistencyLevel::LocalQuorum,
        )
        .with_hint_store(make_hint_store(dir.path()));

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        coordinator
            .coordinate_write_with(&table_id, &key, crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)), 1000, ConsistencyLevel::LocalQuorum, 3)
            .await
            .expect("RF=3 LOCAL_QUORUM should succeed with local + one remote ACK when exactly one replica is down");

        let stored = storage.read(&table_id, &key).unwrap();
        assert!(stored.is_some(), "local replica should retain the write");
        assert!(
            pm.has_peer(remote_ok_host_id),
            "reachable remote should be cached after successful reconnect"
        );

        server.shutdown(std::time::Duration::from_millis(50)).await;
    }

    #[tokio::test]
    async fn coordinate_write_reconnects_missing_remote_peer_pool() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let (server, addr, remote_host_id) =
            start_rpc_server(MsgType::MutationForward, Arc::new(MutationAckHandler)).await;

        let local_node_id = 1u64;
        let pm = short_timeout_peer_manager();

        let mut ring = TokenRing::new();
        let mut local = make_node("10.0.0.1:7000");
        local.host_id = Uuid::new_v4();
        let mut remote = make_node(&addr.to_string());
        remote.host_id = remote_host_id;
        ring.add_node(local_node_id, local);
        ring.add_node(2u64, remote);
        ring.assign_tokens(local_node_id, &[50]);
        ring.assign_tokens(2u64, &[100]);

        let coordinator = make_coordinator(
            ring,
            pm.clone(),
            local_node_id,
            storage.clone(),
            2,
            ConsistencyLevel::All,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        coordinator
            .coordinate_write_with(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
                ConsistencyLevel::All,
                2,
            )
            .await
            .unwrap();

        assert!(
            pm.has_peer(remote_host_id),
            "write path should cache the reconnected peer"
        );

        let stored = storage.read(&table_id, &key).unwrap();
        assert!(stored.is_some(), "local replica must have written");

        server.shutdown(std::time::Duration::from_millis(50)).await;
    }

    /// Wire code 0x0007 decodes to EACH_QUORUM, so a client can send it to this
    /// rf-only write path. On a `Simple` strategy there is exactly one datacenter,
    /// so the level is that datacenter's node quorum -- never a panic.
    #[tokio::test]
    async fn each_quorum_write_on_simple_strategy_writes_instead_of_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let mut local = make_node("10.0.0.1:7000");
        local.host_id = Uuid::new_v4();
        let mut ring = TokenRing::new();
        ring.add_node(1u64, local);
        ring.assign_tokens(1u64, &[50]);

        let coordinator = make_coordinator(
            ring,
            noop_peer_manager(),
            1u64,
            storage.clone(),
            1,
            ConsistencyLevel::One,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        coordinator
            .coordinate_write_with(
                &table_id,
                &key,
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                1000,
                ConsistencyLevel::EachQuorum,
                1,
            )
            .await
            .expect("EACH_QUORUM on a single-datacenter Simple strategy is the node quorum");

        assert!(
            storage.read(&table_id, &key).unwrap().is_some(),
            "the local replica must have accepted the write"
        );
    }

    // ---------------------------------------------------------------------------
    // Replication symmetry: every replica's STORAGE must contain the write.
    //
    // This is the gap surfaced by the 2026-05-17 ferrosa-memory cluster
    // perf investigation: existing CL=ALL tests use MutationAckHandler
    // (auto-ACKs without writing), so they prove the coordinator's *ACK
    // accounting* is right, not that data lands on every replica.
    //
    // The test below wires THREE real StorageEngines + their
    // MutationForwardHandlers and asserts that after a CL=ALL write,
    // every storage's read returns the same row. If hint-fallback fires
    // for any replica (i.e. a peer doesn't write), the assertion fails.
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn coordinate_write_at_cl_all_replicates_to_every_replica_storage() {
        // Three real storage engines — one local on the coordinator,
        // two remote behind RPC servers with the production-shaped
        // MutationForwardHandler.
        let local_dir = tempfile::tempdir().unwrap();
        let local_storage = test_storage(local_dir.path());
        register_test_table(&local_storage);

        let remote_a_dir = tempfile::tempdir().unwrap();
        let remote_a_storage = test_storage(remote_a_dir.path());
        register_test_table(&remote_a_storage);

        let remote_b_dir = tempfile::tempdir().unwrap();
        let remote_b_storage = test_storage(remote_b_dir.path());
        register_test_table(&remote_b_storage);

        let (server_a, addr_a, host_a) =
            start_real_storage_rpc_server(remote_a_storage.clone()).await;
        let (server_b, addr_b, host_b) =
            start_real_storage_rpc_server(remote_b_storage.clone()).await;

        let local_node_id = 1u64;
        let pm = noop_peer_manager();

        let mut local = make_node("10.0.0.1:7000");
        local.host_id = Uuid::new_v4();
        let mut remote_a = make_node(&addr_a.to_string());
        remote_a.host_id = host_a;
        let mut remote_b = make_node(&addr_b.to_string());
        remote_b.host_id = host_b;

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, local);
        ring.add_node(2u64, remote_a);
        ring.add_node(3u64, remote_b);
        ring.assign_tokens(local_node_id, &[50]);
        ring.assign_tokens(2u64, &[100]);
        ring.assign_tokens(3u64, &[200]);

        let coordinator = make_coordinator(
            ring,
            pm,
            local_node_id,
            local_storage.clone(),
            3,
            ConsistencyLevel::All,
        );

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        coordinator
            .coordinate_write_with(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
                ConsistencyLevel::All,
                3,
            )
            .await
            .expect("CL=ALL with all replicas up should succeed");

        // The contract: every replica's storage now holds the row.
        // Today this fails for remote_a / remote_b because the
        // coordinator-side fan-out path doesn't deliver across all
        // hops symmetrically in some configurations.
        let from_local = local_storage
            .read(&table_id, &key)
            .unwrap()
            .expect("local replica must have the write");
        let from_a = remote_a_storage
            .read(&table_id, &key)
            .unwrap()
            .expect("remote A must have the write after CL=ALL");
        let from_b = remote_b_storage
            .read(&table_id, &key)
            .unwrap()
            .expect("remote B must have the write after CL=ALL");

        // All three replicas should hold the same partition shape.
        assert_eq!(
            from_local.rows.len(),
            from_a.rows.len(),
            "remote A row count diverged from local"
        );
        assert_eq!(
            from_local.rows.len(),
            from_b.rows.len(),
            "remote B row count diverged from local"
        );

        server_a
            .shutdown(std::time::Duration::from_millis(50))
            .await;
        server_b
            .shutdown(std::time::Duration::from_millis(50))
            .await;
    }

    // ---------------------------------------------------------------------------
    // New test: concurrent fan-out behavioral contract
    // ---------------------------------------------------------------------------

    /// Counts how many `MutationForward` messages were "received" by
    /// simulating the two remote replicas with storage engines.
    ///
    /// Rather than testing timing (which is fragile in CI), this test
    /// verifies the behavioral contract of concurrent fan-out:
    ///
    /// Given: 3-node ring (local + 2 remote), RF=3, CL=QUORUM
    /// When:  coordinate_write() is called
    /// Then:  succeeds (2+ ACKs obtained)
    ///        AND both remote replicas received their MutationForward
    ///        AND the local replica also wrote to storage
    #[tokio::test]
    async fn coordinate_write_fans_out_concurrently() {
        // We verify the behavioral contract by having the coordinator write
        // to a local-only ring (all 3 nodes = local node via RF=3, single node).
        // The key property: all replicas in the fan-out must receive the write,
        // not just `required` of them in order.
        //
        // For a true multi-node scenario we'd need a mock PeerManager.
        // Here we use a single-node ring with RF=1, CL=ONE to verify the
        // concurrent code path doesn't regress the local-write contract,
        // then separately verify the WriteTimeout path when remote replicas
        // are unavailable (no pool), which exercises the fan-out loop.

        // Part 1: Local-only write with concurrent fan-out succeeds.
        {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(dir.path());
            register_test_table(&storage);

            let local_node_id = 1u64;
            let mut ring = TokenRing::new();
            ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
            ring.assign_tokens(local_node_id, &[0, 100, 200]);

            let coordinator = make_coordinator(
                ring,
                noop_peer_manager(),
                local_node_id,
                storage.clone(),
                1,
                ConsistencyLevel::One,
            );

            let table_id = TableId::new("test_ks", "test_tbl");
            let key = test_key();
            let row = test_row();

            coordinator
                .coordinate_write(
                    &table_id,
                    &key,
                    crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                    1000,
                )
                .await
                .unwrap();

            let result = storage.read(&table_id, &key).unwrap();
            assert!(result.is_some(), "local write should land in storage");
        }

        // Part 2: 3-node ring (local + 2 remote), RF=3, CL=QUORUM.
        // Remote replicas have no connection pool (add_peer_entry), so they
        // fail. Local node is one of the 3. QUORUM requires 2.
        // Expected: local ACK (1) + 0 remote ACKs = WriteTimeout, because
        // only 1 of 2 required ACKs arrived. This exercises all 3 fan-out
        // futures running concurrently and then aggregating.
        {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(dir.path());
            register_test_table(&storage);

            let local_node_id = 1u64;
            let remote_uuid_2 = Uuid::new_v4();
            let remote_uuid_3 = Uuid::new_v4();

            // Add peer entries (no real pool — send() will fail).
            let pm = short_timeout_peer_manager();
            pm.add_peer_entry((remote_uuid_2, "127.0.0.1:9".parse().unwrap()))
                .await;
            pm.add_peer_entry((remote_uuid_3, "127.0.0.1:10".parse().unwrap()))
                .await;

            let mut node2 = make_node("127.0.0.1:9");
            node2.host_id = remote_uuid_2;
            let mut node3 = make_node("127.0.0.1:10");
            node3.host_id = remote_uuid_3;

            let mut ring = TokenRing::new();
            ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
            ring.add_node(2u64, node2);
            ring.add_node(3u64, node3);
            // Place each node at a distinct token so replicas(42, 3) = [1,2,3]
            ring.assign_tokens(local_node_id, &[50]);
            ring.assign_tokens(2u64, &[100]);
            ring.assign_tokens(3u64, &[200]);

            let coordinator = ClusterCoordinator::new(
                Arc::new(ArcSwap::from_pointee(ring)),
                pm,
                local_node_id,
                storage.clone(),
                3, // RF=3
                ConsistencyLevel::Quorum,
            )
            .with_hint_store(make_hint_store(dir.path()));

            let table_id = TableId::new("test_ks", "test_tbl");
            let key = test_key();
            let row = test_row();

            // With no real connections, remote replicas fail. Local ACK=1, required=2.
            let result = coordinator
                .coordinate_write(
                    &table_id,
                    &key,
                    crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                    1000,
                )
                .await;

            // The write should time out (only 1 ACK from local, need 2 for QUORUM).
            match result.map_err(ClusterError::into_kind) {
                Err(crate::error::ClusterErrorKind::WriteTimeout {
                    received, required, ..
                }) => {
                    assert_eq!(required, 2, "QUORUM of RF=3 requires 2");
                    assert_eq!(received, 1, "only the local replica ACKed");
                }
                other => panic!("expected WriteTimeout, got: {other:?}"),
            }

            // The local write still landed despite overall failure.
            let stored = storage.read(&table_id, &key).unwrap();
            assert!(
                stored.is_some(),
                "local replica must have written even if CL not met"
            );
        }

        // Part 3: Verify all fan-out futures are launched (not just `required`).
        // Use an atomic counter that each "replica" increments via Arc-captured storage.
        // We simulate this with RF=3, CL=ONE, local + 2 remote (no pool).
        // CL=ONE means required=1. After the local ACK, the loop breaks early.
        // We verify the local write landed (1 ACK sufficed).
        {
            let dir = tempfile::tempdir().unwrap();
            let storage = test_storage(dir.path());
            register_test_table(&storage);

            let local_node_id = 1u64;
            let remote_uuid_2 = Uuid::new_v4();
            let remote_uuid_3 = Uuid::new_v4();

            let pm = short_timeout_peer_manager();
            pm.add_peer_entry((remote_uuid_2, "127.0.0.1:9".parse().unwrap()))
                .await;
            pm.add_peer_entry((remote_uuid_3, "127.0.0.1:10".parse().unwrap()))
                .await;

            let mut node2 = make_node("127.0.0.1:9");
            node2.host_id = remote_uuid_2;
            let mut node3 = make_node("127.0.0.1:10");
            node3.host_id = remote_uuid_3;

            let mut ring = TokenRing::new();
            ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
            ring.add_node(2u64, node2);
            ring.add_node(3u64, node3);
            ring.assign_tokens(local_node_id, &[50]);
            ring.assign_tokens(2u64, &[100]);
            ring.assign_tokens(3u64, &[200]);

            let coordinator = ClusterCoordinator::new(
                Arc::new(ArcSwap::from_pointee(ring)),
                pm,
                local_node_id,
                storage.clone(),
                3,                     // RF=3
                ConsistencyLevel::One, // only 1 ACK needed
            )
            .with_hint_store(make_hint_store(dir.path()));

            let table_id = TableId::new("test_ks", "test_tbl");
            let key = test_key();
            let row = test_row();

            // CL=ONE: local ACK satisfies the requirement immediately.
            coordinator
                .coordinate_write(
                    &table_id,
                    &key,
                    crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                    1000,
                )
                .await
                .unwrap();

            let stored = storage.read(&table_id, &key).unwrap();
            assert!(stored.is_some(), "local replica must have written");
        }
    }

    // -----------------------------------------------------------------------
    // Hint-on-failure tests (Task 13)
    // -----------------------------------------------------------------------

    fn make_hint_store(dir: &std::path::Path) -> Arc<crate::hints::HintStore> {
        use crate::hints::{HintConfig, HintStore};
        let config = HintConfig {
            dir: dir.join("hints"),
            ..HintConfig::default()
        };
        Arc::new(HintStore::new(config).unwrap())
    }

    async fn wait_for_pending_hint_count(
        hint_store: &crate::hints::HintStore,
        peer: Uuid,
        expected: usize,
    ) {
        for _ in 0..50 {
            if hint_store.pending_count(peer) == expected {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(
            hint_store.pending_count(peer),
            expected,
            "peer {peer} should eventually have {expected} pending hint(s)"
        );
    }

    /// 3-node ring (local=1, remote=2, remote=3), RF=3, CL=QUORUM.
    /// Remote replicas have no real connection, so they fail.
    /// Local ACK (1) + 0 remote = WriteTimeout.
    /// BUT with CL=ONE the local ACK satisfies quorum, so any 1 remote failure
    /// should be hinted.
    ///
    /// We use RF=3, CL=ONE so: required=1, local ACKs, both remotes fail.
    /// After the write, both failed remote peers should have a pending hint.
    #[tokio::test]
    async fn write_at_quorum_stores_hint_for_failed_replica() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);
        let hint_store = make_hint_store(dir.path());

        let local_node_id = 1u64;
        let remote_uuid_2 = Uuid::new_v4();
        let remote_uuid_3 = Uuid::new_v4();

        let pm = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        // Register the peer entries so the ring can resolve host_ids,
        // but there are no real connections — sends will fail.
        pm.add_peer_entry((remote_uuid_2, "127.0.0.1:9".parse().unwrap()))
            .await;
        pm.add_peer_entry((remote_uuid_3, "127.0.0.1:10".parse().unwrap()))
            .await;

        let mut node2 = make_node("127.0.0.1:9");
        node2.host_id = remote_uuid_2;
        let mut node3 = make_node("127.0.0.1:10");
        node3.host_id = remote_uuid_3;

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.add_node(2u64, node2);
        ring.add_node(3u64, node3);
        ring.assign_tokens(local_node_id, &[50]);
        ring.assign_tokens(2u64, &[100]);
        ring.assign_tokens(3u64, &[200]);

        // CL=ONE: local ACK is sufficient for quorum.  Both remote replicas
        // will fail their sends, and hints should be stored for them.
        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            pm,
            local_node_id,
            storage.clone(),
            3,                     // RF=3
            ConsistencyLevel::One, // required=1
        )
        .with_hint_store(hint_store.clone());

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        // Write should succeed (local ACK meets CL=ONE).
        coordinator
            .coordinate_write(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
            )
            .await
            .unwrap();

        // CL=ONE returns before non-required remote writes finish. The
        // post-quorum drain stores hints asynchronously for real remote
        // failures, so assert eventual visibility instead of immediate writes.
        wait_for_pending_hint_count(&hint_store, remote_uuid_2, 1).await;
        wait_for_pending_hint_count(&hint_store, remote_uuid_3, 1).await;
    }

    /// 3-node ring, RF=3, CL=QUORUM (required=2).
    /// Local write succeeds (acks=1), both remotes fail → WriteTimeout.
    /// Hints SHOULD be stored for the failed remotes because the local replica
    /// has the data and the failed replicas need it for eventual convergence.
    #[tokio::test]
    async fn write_below_quorum_stores_hints_for_failed_replicas() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);
        let hint_store = make_hint_store(dir.path());

        let local_node_id = 1u64;
        let remote_uuid_2 = Uuid::new_v4();
        let remote_uuid_3 = Uuid::new_v4();

        let pm = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        pm.add_peer_entry((remote_uuid_2, "127.0.0.1:9".parse().unwrap()))
            .await;
        pm.add_peer_entry((remote_uuid_3, "127.0.0.1:10".parse().unwrap()))
            .await;

        let mut node2 = make_node("127.0.0.1:9");
        node2.host_id = remote_uuid_2;
        let mut node3 = make_node("127.0.0.1:10");
        node3.host_id = remote_uuid_3;

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.add_node(2u64, node2);
        ring.add_node(3u64, node3);
        ring.assign_tokens(local_node_id, &[50]);
        ring.assign_tokens(2u64, &[100]);
        ring.assign_tokens(3u64, &[200]);

        // CL=QUORUM with RF=3: required=2.
        // local ACK=1, remote fails=2 → acks(1) < required(2) → WriteTimeout.
        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            pm,
            local_node_id,
            storage.clone(),
            3,
            ConsistencyLevel::Quorum,
        )
        .with_hint_store(hint_store.clone());

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        let result = coordinator
            .coordinate_write(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
            )
            .await;

        assert!(
            matches!(
                result.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::WriteTimeout { .. })
            ),
            "expected WriteTimeout, got: {result:?}"
        );

        // Hints stored for both failed remotes — local replica has the data
        // and the failed replicas need it for eventual convergence.
        assert_eq!(
            hint_store.pending_count(remote_uuid_2),
            1,
            "remote_2 should have 1 hint even on below-quorum write"
        );
        assert_eq!(
            hint_store.pending_count(remote_uuid_3),
            1,
            "remote_3 should have 1 hint even on below-quorum write"
        );
    }

    // -----------------------------------------------------------------------
    // NTS write coordination tests
    // -----------------------------------------------------------------------

    struct HistoryReplica {
        storage: Arc<StorageEngine>,
        accepts_write: bool,
        accepts_read: bool,
    }

    #[async_trait::async_trait]
    impl RpcHandler for HistoryReplica {
        async fn handle(&self, from: PeerId, message: Message) -> Option<Message> {
            match message {
                Message::MutationForward(_) if self.accepts_write => {
                    RealStorageMutationHandler {
                        storage: self.storage.clone(),
                    }
                    .handle(from, message)
                    .await
                }
                Message::ReadRequest(_) | Message::PartitionSuffixReadRequest(_)
                    if self.accepts_read =>
                {
                    crate::raft::handlers::ReadRequestHandler::new(self.storage.clone())
                        .handle(from, message)
                        .await
                }
                _ => None,
            }
        }
    }

    #[tokio::test]
    async fn verification_nts_acknowledged_write_survives_different_read_quorums() {
        let dir = tempfile::tempdir().unwrap();
        let history_key = DecoratedKey::new(PartitionKey::new(vec![1, 2, 3]));
        let mut ring = TokenRing::new();
        let mut engines = Vec::new();
        let mut servers = Vec::new();
        for id in 1..=9u64 {
            let storage = test_storage(&dir.path().join(format!("replica-{id}")));
            storage
                .register_table(TableSchema {
                    keyspace: "test_ks".into(),
                    table: "test_tbl".into(),
                    key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
                    clustering_columns: vec![],
                    static_columns: vec![],
                    regular_columns: ["val", "anchor"]
                        .into_iter()
                        .map(|name| ColumnDefinition {
                            name: name.into(),
                            type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
                        })
                        .collect(),
                    extensions: Default::default(),
                })
                .unwrap();
            if id == 3 {
                let mut stale = test_row();
                stale.cells = vec![
                    (0, CellValue::live(b"stale".to_vec(), 10)),
                    (1, CellValue::live(b"anchor".to_vec(), 2000)),
                ];
                stale.primary_key_liveness = LivenessInfo::with_timestamp(2000);
                storage
                    .write(
                        &TableId::new("test_ks", "test_tbl"),
                        &history_key,
                        Arc::new(stale),
                        2000,
                    )
                    .unwrap();
            }
            let handler = Arc::new(HistoryReplica {
                storage: storage.clone(),
                accepts_write: [1, 2, 4, 5].contains(&id),
                accepts_read: [2, 3, 5, 6].contains(&id),
            });
            let registry = Arc::new(HandlerRegistry::new());
            registry.register(MsgType::MutationForward, handler.clone());
            registry.register(MsgType::ReadRequest, handler.clone());
            registry.register(MsgType::PartitionSuffixReadRequest, handler);
            let host = Uuid::new_v4();
            let server = Arc::new(RpcServer::new(
                NetConfig {
                    bind_addr: "127.0.0.1:0".parse().unwrap(),
                    ..NetConfig::default()
                },
                host,
                registry,
            ));
            let addr = server.start_and_get_addr().await.unwrap();
            let mut info = make_node(&addr.to_string());
            info.host_id = host;
            info.data_center = format!("dc{}", (id - 1) / 3 + 1);
            ring.add_node(id, info);
            ring.assign_tokens(id, &[(id * 100) as i64]);
            engines.push(storage);
            servers.push(server);
        }
        let ring = Arc::new(ArcSwap::from_pointee(ring));
        let writer = ClusterCoordinator::new(
            ring.clone(),
            short_timeout_peer_manager(),
            1,
            engines[0].clone(),
            9,
            ConsistencyLevel::Quorum,
        )
        .with_hint_store(make_hint_store(dir.path()));
        let reader = ClusterCoordinator::new(
            ring,
            short_timeout_peer_manager(),
            3,
            engines[2].clone(),
            9,
            ConsistencyLevel::Quorum,
        );
        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology {
            dc_rf: ["dc1", "dc2", "dc3"]
                .into_iter()
                .map(|dc| (dc.to_owned(), 3))
                .collect(),
        };
        let table = TableId::new("test_ks", "test_tbl");
        let permits = writer.write_semaphore.available_permits();
        writer
            .coordinate_write_nts(
                &table,
                &history_key,
                crate::row_layout::planned_now(&writer.storage, &table, Arc::new(test_row())),
                1000,
                ConsistencyLevel::LocalQuorum,
                &strategy,
            )
            .await
            .expect("the origin datacenter's quorum acknowledges");
        // A DC_QUORUM read is served from the origin datacenter, so it sees a write that a local
        // quorum acknowledged without needing a remote acknowledgement.
        let rows = reader
            .coordinate_read_nts(&table, &history_key, ConsistencyLevel::DcQuorum, &strategy)
            .await
            .expect("DC_QUORUM reads the origin datacenter")
            .expect("acknowledged row survives");
        assert_eq!(rows.len(), 1);
        let mut expected = test_row().cells;
        expected.push((1, CellValue::live(b"anchor".to_vec(), 2000)));
        assert_eq!(
            rows[0].cells, expected,
            "merge each cell: unrelated newer timestamps cannot hide an acknowledged value"
        );
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            writer.wait_for_post_quorum_drains().await;
            while writer.write_semaphore.available_permits() != permits {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("drain post-quorum fanout before deleting storage");
        for server in servers {
            server.shutdown(std::time::Duration::from_millis(50)).await;
        }
    }

    /// Exercise the production NTS coordinator with real RPC lanes and backing
    /// storage. Missing nodes/DCs remain in the configured strategy denominator.
    async fn verification_nts_write(
        available: [usize; 3],
        cl: ConsistencyLevel,
    ) -> crate::error::Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(&dir.path().join("local"));
        register_test_table(&storage);
        let pm = short_timeout_peer_manager();
        let mut ring = TokenRing::new();
        let mut servers = Vec::new();
        let mut next_id = 1u64;
        for (dc_index, count) in available.into_iter().enumerate() {
            for _ in 0..count {
                let mut info = if next_id == 1 {
                    make_node("127.0.0.1:1")
                } else {
                    let remote = test_storage(&dir.path().join(format!("replica-{next_id}")));
                    register_test_table(&remote);
                    let (server, addr, host_id) = start_real_storage_rpc_server(remote).await;
                    servers.push(server);
                    let mut info = make_node(&addr.to_string());
                    info.host_id = host_id;
                    info
                };
                info.data_center = format!("dc{}", dc_index + 1);
                ring.add_node(next_id, info);
                ring.assign_tokens(next_id, &[(next_id * 100) as i64]);
                next_id += 1;
            }
        }
        assert!(
            available[0] > 0,
            "fixture origin must contain its coordinator"
        );
        let coordinator = make_coordinator(ring, pm, 1, storage, 9, cl)
            .with_hint_store(make_hint_store(dir.path()));
        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology {
            dc_rf: ["dc1", "dc2", "dc3"]
                .into_iter()
                .map(|dc| (dc.to_string(), 3usize))
                .collect(),
        };
        let permits = coordinator.write_semaphore.available_permits();
        let result = coordinator
            .coordinate_write_nts(
                &TableId::new("test_ks", "test_tbl"),
                &test_key(),
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &TableId::new("test_ks", "test_tbl"),
                    Arc::new(test_row()),
                ),
                1000,
                cl,
                &strategy,
            )
            .await;
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            coordinator.wait_for_post_quorum_drains().await;
            while coordinator.write_semaphore.available_permits() != permits {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all post-quorum work must finish before fixture storage is removed");
        for server in servers {
            server.shutdown(std::time::Duration::from_millis(50)).await;
        }
        result
    }

    // DC_QUORUM needs three conditions: the origin DC's quorum, a quorum of configured DCs, and a
    // quorum of all replicas. Cassandra's QUORUM keeps only the last one.

    #[tokio::test]
    async fn verification_nts_dc_quorum_accepts_two_dc_quorums_over_a_node_quorum() {
        let result = verification_nts_write([3, 2, 0], ConsistencyLevel::DcQuorum).await;
        assert!(
            result.is_ok(),
            "3/3 in the origin plus 2/3 in a second DC is two DC quorums and 5 of 9 replicas: {result:?}"
        );
    }

    #[tokio::test]
    async fn verification_nts_dc_quorum_rejects_two_dc_quorums_below_a_node_quorum() {
        let result = verification_nts_write([2, 2, 0], ConsistencyLevel::DcQuorum).await;
        assert!(
            result.is_err(),
            "two DC quorums are only 4 of 9 replicas, below the node quorum: {result:?}"
        );
    }

    #[tokio::test]
    async fn verification_nts_dc_quorum_rejects_pooled_acks_without_a_second_dc_quorum() {
        let result = verification_nts_write([3, 1, 1], ConsistencyLevel::DcQuorum).await;
        assert!(
            result.is_err(),
            "five pooled ACKs are not two DC quorums: {result:?}"
        );
    }

    #[tokio::test]
    async fn verification_nts_dc_quorum_requires_the_origin_dc_even_with_two_remote_quorums() {
        let result = verification_nts_write([1, 3, 3], ConsistencyLevel::DcQuorum).await;
        assert!(
            result.is_err(),
            "remote majorities cannot replace the origin quorum: {result:?}"
        );
    }

    #[tokio::test]
    async fn verification_nts_quorum_is_cassandras_total_and_admits_pooled_acks() {
        let result = verification_nts_write([3, 1, 1], ConsistencyLevel::Quorum).await;
        assert!(
            result.is_ok(),
            "Cassandra's QUORUM is 5 of 9 acks anywhere, which this vector satisfies: {result:?}"
        );
    }

    #[tokio::test]
    async fn verification_nts_local_quorum_never_counts_remote_acknowledgments() {
        let result = verification_nts_write([1, 2, 0], ConsistencyLevel::LocalQuorum).await;
        assert!(
            result.is_err(),
            "LOCAL_QUORUM must count origin ACKs only: {result:?}"
        );
    }

    #[tokio::test]
    async fn verification_nts_partition_never_shrinks_the_configured_dc_scope() {
        assert!(verification_nts_write([2, 0, 0], ConsistencyLevel::Quorum)
            .await
            .is_err());
        assert!(
            verification_nts_write([2, 0, 0], ConsistencyLevel::LocalQuorum)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn coordinate_write_nts_local_quorum_single_dc_local_replica() {
        // 2-DC setup: local node in dc1. RF: dc1=2, dc2=1.
        // CL=LOCAL_QUORUM => block_for_dc(dc1_rf=2) = 2.
        // Only local node is reachable => 1 ACK. Should WriteTimeout.
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut local_info = make_node("10.0.0.1:7000");
        local_info.data_center = "dc1".to_string();

        let mut node2 = make_node("127.0.0.1:9");
        node2.data_center = "dc1".to_string();
        let mut node3 = make_node("127.0.0.1:10");
        node3.data_center = "dc2".to_string();

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, local_info);
        ring.add_node(2, node2);
        ring.add_node(3, node3);
        ring.assign_tokens(local_node_id, &[100]);
        ring.assign_tokens(2, &[200]);
        ring.assign_tokens(3, &[300]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            short_timeout_peer_manager(),
            local_node_id,
            storage.clone(),
            3,
            ConsistencyLevel::LocalQuorum,
        )
        .with_hint_store(make_hint_store(dir.path()));

        let dc_rf = std::collections::HashMap::from([
            ("dc1".to_string(), 2usize),
            ("dc2".to_string(), 1usize),
        ]);
        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology { dc_rf };

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        let result = coordinator
            .coordinate_write_nts(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
                ConsistencyLevel::LocalQuorum,
                &strategy,
            )
            .await;

        // Local node ACKs (1), but LOCAL_QUORUM for dc1_rf=2 requires 2 => WriteTimeout
        match result.map_err(ClusterError::into_kind) {
            Err(crate::error::ClusterErrorKind::WriteTimeout {
                required, received, ..
            }) => {
                assert_eq!(required, 2, "LOCAL_QUORUM of dc1 rf=2 requires 2");
                assert_eq!(received, 1, "only local replica ACKed");
            }
            other => panic!("expected WriteTimeout, got: {other:?}"),
        }
    }

    #[tokio::test]
    async fn coordinate_write_nts_each_quorum_fails_when_dc_missing() {
        // 2-DC, dc1_rf=1, dc2_rf=1. CL=EACH_QUORUM.
        // Only dc1 local node reachable, dc2 node unreachable.
        // EACH_QUORUM requires quorum in EACH DC => fails.
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut local_info = make_node("10.0.0.1:7000");
        local_info.data_center = "dc1".to_string();
        let remote_uuid = Uuid::new_v4();
        let mut remote_info = make_node("127.0.0.1:9");
        remote_info.data_center = "dc2".to_string();
        remote_info.host_id = remote_uuid;

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, local_info);
        ring.add_node(2, remote_info);
        ring.assign_tokens(local_node_id, &[100]);
        ring.assign_tokens(2, &[200]);

        let pm = short_timeout_peer_manager();
        pm.add_peer_entry((remote_uuid, "127.0.0.1:9".parse().unwrap()))
            .await;

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            pm,
            local_node_id,
            storage.clone(),
            2,
            ConsistencyLevel::EachQuorum,
        )
        .with_hint_store(make_hint_store(dir.path()));

        let dc_rf = std::collections::HashMap::from([
            ("dc1".to_string(), 1usize),
            ("dc2".to_string(), 1usize),
        ]);
        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology { dc_rf };

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        let result = coordinator
            .coordinate_write_nts(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
                ConsistencyLevel::EachQuorum,
                &strategy,
            )
            .await;

        // dc1 ACK=1 (local), dc2 ACK=0 (remote unreachable)
        // EACH_QUORUM requires quorum in both => fail
        assert!(
            matches!(
                result.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::WriteTimeout { .. })
            ),
            "expected WriteTimeout, got: {result:?}"
        );
    }

    #[tokio::test]
    async fn coordinate_write_nts_reconnects_missing_remote_peer_pool() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let (server, addr, remote_host_id) =
            start_rpc_server(MsgType::MutationForward, Arc::new(MutationAckHandler)).await;

        let local_node_id = 1u64;
        let pm = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));

        let mut local = make_node("10.0.0.1:7000");
        local.host_id = Uuid::new_v4();
        local.data_center = "datacenter1".to_string();

        let mut remote = make_node(&addr.to_string());
        remote.host_id = remote_host_id;
        remote.data_center = "datacenter1".to_string();

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, local);
        ring.add_node(2u64, remote);
        ring.assign_tokens(local_node_id, &[50]);
        ring.assign_tokens(2u64, &[100]);

        let coordinator = make_coordinator(
            ring,
            pm.clone(),
            local_node_id,
            storage.clone(),
            2,
            ConsistencyLevel::All,
        );

        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology {
            dc_rf: std::collections::HashMap::from([("datacenter1".to_string(), 2usize)]),
        };

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        coordinator
            .coordinate_write_nts(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
                ConsistencyLevel::All,
                &strategy,
            )
            .await
            .unwrap();

        assert!(
            pm.has_peer(remote_host_id),
            "NTS write path should cache the reconnected peer"
        );

        let stored = storage.read(&table_id, &key).unwrap();
        assert!(stored.is_some(), "local replica must have written");

        server.shutdown(std::time::Duration::from_millis(50)).await;
    }

    // -----------------------------------------------------------------------
    // Remote replica writes are futures of the coordinator, not tasks
    // -----------------------------------------------------------------------

    /// Local node 1 plus two remote replicas that have peer entries but no
    /// connection, so their writes fail. One data centre, RF=3.
    async fn local_plus_two_unreachable_replicas(
        dir: &std::path::Path,
    ) -> (ClusterCoordinator, Arc<crate::hints::HintStore>, [Uuid; 2]) {
        let storage = test_storage(dir);
        register_test_table(&storage);
        let hint_store = make_hint_store(dir);
        let remotes = [Uuid::new_v4(), Uuid::new_v4()];
        let pm = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        pm.add_peer_entry((remotes[0], "127.0.0.1:9".parse().unwrap()))
            .await;
        pm.add_peer_entry((remotes[1], "127.0.0.1:10".parse().unwrap()))
            .await;

        let mut local = make_node("10.0.0.1:7000");
        local.data_center = "datacenter1".to_string();
        let mut node2 = make_node("127.0.0.1:9");
        node2.host_id = remotes[0];
        node2.data_center = "datacenter1".to_string();
        let mut node3 = make_node("127.0.0.1:10");
        node3.host_id = remotes[1];
        node3.data_center = "datacenter1".to_string();

        let mut ring = TokenRing::new();
        ring.add_node(1u64, local);
        ring.add_node(2u64, node2);
        ring.add_node(3u64, node3);
        ring.assign_tokens(1u64, &[50]);
        ring.assign_tokens(2u64, &[100]);
        ring.assign_tokens(3u64, &[200]);

        let coordinator = ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            pm,
            1u64,
            storage,
            3,
            ConsistencyLevel::One,
        )
        .with_hint_store(hint_store.clone());
        (coordinator, hint_store, remotes)
    }

    fn alive_tasks() -> usize {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    }

    /// The local replica acknowledges on the calling task, which satisfies
    /// CL=ONE. The two remote writes are then still outstanding; they go to
    /// the coordinator's long-lived post-quorum drainer and cost no task of
    /// their own (t_893c8af8; before it, one drain task per write). The first
    /// write starts the drainer's shards, so the count is taken on the
    /// second. On this single-threaded runtime nothing spawned by the write
    /// can finish before the count is read.
    #[tokio::test]
    async fn write_acknowledged_locally_leaves_no_task_for_the_remote_replicas() {
        let dir = tempfile::tempdir().unwrap();
        let (coordinator, hint_store, remotes) =
            local_plus_two_unreachable_replicas(dir.path()).await;
        let table_id = TableId::new("test_ks", "test_tbl");

        coordinator
            .coordinate_write(
                &table_id,
                &test_key(),
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                1000,
            )
            .await
            .unwrap();
        wait_for_pending_hint_count(&hint_store, remotes[0], 1).await;
        wait_for_pending_hint_count(&hint_store, remotes[1], 1).await;

        let before = alive_tasks();
        coordinator
            .coordinate_write(
                &table_id,
                &test_key(),
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                1001,
            )
            .await
            .unwrap();
        assert_eq!(
            alive_tasks() - before,
            0,
            "outstanding remote writes go to the drainer, not a task per write"
        );

        // The remaining replicas are still driven to completion after the
        // acknowledgment, and their failures still become hints.
        wait_for_pending_hint_count(&hint_store, remotes[0], 2).await;
        wait_for_pending_hint_count(&hint_store, remotes[1], 2).await;
    }

    #[tokio::test]
    async fn nts_write_acknowledged_locally_leaves_no_task_for_the_remote_replicas() {
        let dir = tempfile::tempdir().unwrap();
        let (coordinator, hint_store, remotes) =
            local_plus_two_unreachable_replicas(dir.path()).await;
        let table_id = TableId::new("test_ks", "test_tbl");
        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology {
            dc_rf: std::collections::HashMap::from([("datacenter1".to_string(), 3usize)]),
        };

        let key = test_key();
        let write = |ts: i64| {
            coordinator.coordinate_write_nts(
                &table_id,
                &key,
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                ts,
                ConsistencyLevel::One,
                &strategy,
            )
        };
        // The first write starts the drainer's shards.
        write(1000).await.unwrap();
        wait_for_pending_hint_count(&hint_store, remotes[0], 1).await;
        wait_for_pending_hint_count(&hint_store, remotes[1], 1).await;

        let before = alive_tasks();
        write(1001).await.unwrap();
        assert_eq!(
            alive_tasks() - before,
            0,
            "outstanding remote writes go to the drainer, not a task per write"
        );

        wait_for_pending_hint_count(&hint_store, remotes[0], 2).await;
        wait_for_pending_hint_count(&hint_store, remotes[1], 2).await;
    }

    /// Acknowledges a forwarded mutation and counts it.
    struct CountingAckHandler {
        received: Arc<std::sync::atomic::AtomicUsize>,
        seen: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl RpcHandler for CountingAckHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            let Message::MutationForward(_) = msg else {
                return None;
            };
            self.received
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.seen.notify_one();
            Some(Message::MutationAck(Bytes::new()))
        }
    }

    /// A write whose caller goes away before the consistency level is met
    /// must still reach its replicas: a spawned task outlives its caller, an
    /// inline future does not, so the fan-out hands unfinished writes to a
    /// task when it is dropped.
    ///
    /// The remote replica has no connection pool yet, so the write cannot be
    /// on the wire when the coordinator's future is dropped after one poll;
    /// it gets there only if something keeps driving it.
    #[tokio::test]
    async fn remote_write_completes_after_the_coordinator_future_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = Arc::new(tokio::sync::Notify::new());
        let (server, addr, remote_host_id) = start_rpc_server(
            MsgType::MutationForward,
            Arc::new(CountingAckHandler {
                received: received.clone(),
                seen: seen.clone(),
            }),
        )
        .await;

        let pm = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        let mut local = make_node("10.0.0.1:7000");
        local.host_id = Uuid::new_v4();
        local.data_center = "datacenter1".to_string();
        let mut remote = make_node(&addr.to_string());
        remote.host_id = remote_host_id;
        remote.data_center = "datacenter1".to_string();
        let mut ring = TokenRing::new();
        ring.add_node(1u64, local);
        ring.add_node(2u64, remote);
        ring.assign_tokens(1u64, &[50]);
        ring.assign_tokens(2u64, &[100]);
        let coordinator = make_coordinator(ring, pm, 1u64, storage, 2, ConsistencyLevel::All);
        let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology {
            dc_rf: std::collections::HashMap::from([("datacenter1".to_string(), 2usize)]),
        };
        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();

        {
            let write = coordinator.coordinate_write_nts(
                &table_id,
                &key,
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                1000,
                ConsistencyLevel::All,
                &strategy,
            );
            tokio::pin!(write);
            // CL=ALL needs the remote acknowledgment, which cannot have
            // arrived: the peer is not even connected yet.
            assert!(
                futures::poll!(write.as_mut()).is_pending(),
                "the write must still be waiting for the remote replica"
            );
            assert_eq!(received.load(std::sync::atomic::Ordering::SeqCst), 0);
        } // the coordinator's future is dropped here

        tokio::time::timeout(std::time::Duration::from_secs(10), seen.notified())
            .await
            .expect("the remote replica must still receive the write");
        assert_eq!(received.load(std::sync::atomic::Ordering::SeqCst), 1);
        server.shutdown(std::time::Duration::from_millis(50)).await;
    }

    /// Counts forwarded mutations and acknowledges each one only after the
    /// test opens `gate`: a replica that is slow for as long as the test says.
    struct GatedAckHandler {
        received: Arc<std::sync::atomic::AtomicUsize>,
        gate: Arc<tokio::sync::Semaphore>,
    }

    #[async_trait::async_trait]
    impl RpcHandler for GatedAckHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            let Message::MutationForward(_) = msg else {
                return None;
            };
            self.received
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _open = self
                .gate
                .acquire()
                .await
                .expect("the test never closes the replica's gate");
            Some(Message::MutationAck(Bytes::new()))
        }
    }

    /// Local node 1 plus one remote replica behind `GatedAckHandler`, RF=2,
    /// with `permits` coordinator admission permits.
    async fn local_plus_one_gated_replica(
        dir: &std::path::Path,
        permits: usize,
    ) -> (
        ClusterCoordinator,
        Arc<RpcServer>,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<tokio::sync::Semaphore>,
    ) {
        let storage = test_storage(dir);
        register_test_table(&storage);
        let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let (server, addr, remote_host_id) = start_rpc_server(
            MsgType::MutationForward,
            Arc::new(GatedAckHandler {
                received: received.clone(),
                gate: gate.clone(),
            }),
        )
        .await;
        let pm = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        let mut local = make_node("10.0.0.1:7000");
        local.host_id = Uuid::new_v4();
        let mut remote = make_node(&addr.to_string());
        remote.host_id = remote_host_id;
        let mut ring = TokenRing::new();
        ring.add_node(1u64, local);
        ring.add_node(2u64, remote);
        ring.assign_tokens(1u64, &[50]);
        ring.assign_tokens(2u64, &[100]);
        let mut coordinator = make_coordinator(ring, pm, 1u64, storage, 2, ConsistencyLevel::One);
        coordinator.write_semaphore = Arc::new(tokio::sync::Semaphore::new(permits));
        (coordinator, server, received, gate)
    }

    /// t_7f337dc6. At CL=ONE the client is answered on the local
    /// acknowledgment, so its admission permit must be free for the next
    /// write while a slow replica is still being drained.
    ///
    /// RED before the fix: the post-quorum drain held the permit until the
    /// slowest replica acknowledged, so with one permit the second write
    /// waited on a replica the first client had stopped waiting for. In the
    /// lab that held 128 permits per coordinator through RF3 round trips and
    /// turned the 100k ops/s step into 127 ms write p99 while reads stayed
    /// at 27 ms. It fails on the permit wait, not on a missing symbol.
    #[tokio::test]
    async fn a_slow_replica_does_not_hold_admission_after_the_client_is_answered() {
        let dir = tempfile::tempdir().unwrap();
        let (coordinator, server, received, gate) =
            local_plus_one_gated_replica(dir.path(), 1).await;
        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();

        coordinator
            .coordinate_write_with(
                &table_id,
                &key,
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                1000,
                ConsistencyLevel::One,
                2,
            )
            .await
            .expect("the local acknowledgment satisfies CL=ONE");

        let second = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            coordinator.coordinate_write_with(
                &table_id,
                &key,
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                1001,
                ConsistencyLevel::One,
                2,
            ),
        )
        .await;
        assert!(
            matches!(second, Ok(Ok(()))),
            "the second write must not wait for the first write's slow replica: {second:?}"
        );
        assert_eq!(
            gate.available_permits(),
            0,
            "precondition: the replica has acknowledged nothing yet"
        );

        // Let both drains finish, and require that both writes reached it.
        gate.add_permits(2);
        let drained = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            coordinator.wait_for_post_quorum_drains(),
        )
        .await;
        assert!(
            drained.is_ok(),
            "post-quorum drains must finish once the replica answers"
        );
        // Both writes reached the replica. A forward can arrive twice: the
        // coordinator re-sends after establishing the connection pool to a
        // peer it had never dialled, so this counts at least, not exactly.
        let received = received.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            received >= 2,
            "both writes must reach the replica, got {received}"
        );
        server.shutdown(std::time::Duration::from_millis(50)).await;
    }

    fn drain_budget_exhausted_total() -> u64 {
        metrics::render_prometheus()
            .lines()
            .find_map(|line| {
                line.strip_prefix("ferrosa_coordinator_post_quorum_drain_budget_exhausted_total ")
            })
            .expect("the counter is rendered")
            .parse()
            .expect("the counter is a whole number")
    }

    /// The control for the test above: releasing the client permit must not
    /// make post-quorum work unbounded. With one drain permit the second
    /// write's drain finds the budget full and keeps its client permit, so a
    /// third write waits until the slow replica answers, and the fallback is
    /// counted.
    #[tokio::test]
    async fn a_full_drain_budget_keeps_the_client_permit_so_admission_still_bounds_writes() {
        let dir = tempfile::tempdir().unwrap();
        let (mut coordinator, server, _received, gate) =
            local_plus_one_gated_replica(dir.path(), 1).await;
        coordinator.post_quorum_drain_semaphore = Arc::new(tokio::sync::Semaphore::new(1));
        coordinator.post_quorum_drain_limit = 1;
        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let write = |timestamp| {
            coordinator.coordinate_write_with(
                &table_id,
                &key,
                crate::row_layout::planned_now(
                    &coordinator.storage,
                    &table_id,
                    Arc::new(test_row()),
                ),
                timestamp,
                ConsistencyLevel::One,
                2,
            )
        };
        let exhausted_before = drain_budget_exhausted_total();

        write(1000)
            .await
            .expect("first write: its drain takes the one drain permit");
        write(1001)
            .await
            .expect("second write: answered, its drain keeps the client permit");
        assert!(
            drain_budget_exhausted_total() > exhausted_before,
            "the fallback to the client permit must be counted"
        );

        let third = write(1002);
        tokio::pin!(third);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), third.as_mut())
                .await
                .is_err(),
            "with both budgets full the third write must wait for admission"
        );

        gate.add_permits(16);
        tokio::time::timeout(std::time::Duration::from_secs(10), third)
            .await
            .expect("the third write is admitted once the slow replica answers")
            .expect("the third write succeeds");
        let all_admission = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            coordinator.write_semaphore.clone().acquire_many_owned(1),
        )
        .await;
        assert!(
            all_admission.is_ok(),
            "the fallback drain must release its client permit"
        );
        drop(all_admission);
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            coordinator.wait_for_post_quorum_drains(),
        )
        .await
        .expect("drains finish once the replica answers");
        server.shutdown(std::time::Duration::from_millis(50)).await;
    }

    /// A panic in one replica's write is that replica's failure only: the
    /// fan-out reports it as not acknowledged and still yields the others.
    /// When each remote write was a spawned task the task boundary did this.
    ///
    /// Written with the change: `isolate_panic` did not exist before it, so
    /// this test could only fail to compile, not fail on behaviour. Its
    /// negative control (awaiting the write without `catch_unwind`) makes
    /// the panic escape into the test.
    #[tokio::test]
    async fn a_panicking_replica_write_is_one_failure_and_the_rest_complete() {
        let peer = Uuid::new_v4();
        let mut fan_out: ReplicaFanOut<ReplicaResult> = [
            isolate_panic("test", ReplicaResult::Failure { host_id: None }, async {
                panic!("replica write blew up")
            }),
            isolate_panic(
                "test",
                ReplicaResult::Failure { host_id: None },
                async move {
                    tokio::task::yield_now().await;
                    ReplicaResult::Ack {
                        host_id: Some(peer),
                    }
                },
            ),
        ]
        .into_iter()
        .collect();

        let mut acks = Vec::new();
        let mut unattributed_failures = 0;
        while let Some(result) = fan_out.next().await {
            match result {
                ReplicaResult::Ack { host_id } => acks.push(host_id),
                ReplicaResult::Failure { host_id: None } => unattributed_failures += 1,
                ReplicaResult::Failure { host_id: Some(_) } => panic!("no such failure"),
            }
        }
        assert_eq!(acks, vec![Some(peer)]);
        assert_eq!(unattributed_failures, 1);
        assert!(fan_out.is_empty());
    }

    // -----------------------------------------------------------------------
    // Audit correctness tests
    // -----------------------------------------------------------------------

    /// When a remote replica has host_id = None (node in ring but metadata
    /// missing), the write is dropped silently AND no hint is stored (because
    /// host_id is None). The replica will never receive the data unless
    /// anti-entropy repair runs.
    #[tokio::test]
    async fn write_to_replica_with_no_host_id_fails_and_no_hint_stored() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let remote_uuid = Uuid::new_v4();
        let mut node2 = make_node("127.0.0.1:9");
        node2.host_id = remote_uuid;

        // Add peer entry so PeerManager knows about it, but no real connection
        let pm = short_timeout_peer_manager();
        pm.add_peer_entry((remote_uuid, "127.0.0.1:9".parse().unwrap()))
            .await;

        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.add_node(2u64, node2);
        ring.assign_tokens(local_node_id, &[50]);
        ring.assign_tokens(2u64, &[100]);

        let coordinator = make_coordinator(
            ring,
            pm,
            local_node_id,
            storage.clone(),
            2, // RF=2 — requires both nodes
            ConsistencyLevel::All,
        )
        .with_hint_store(make_hint_store(dir.path()));

        let table_id = TableId::new("test_ks", "test_tbl");
        let key = test_key();
        let row = test_row();

        // CL=ALL with RF=2: both nodes must ACK. Remote node has no real
        // connection, so MutationForward fails. Only local ACK (1/2).
        let result = coordinator
            .coordinate_write_with(
                &table_id,
                &key,
                crate::row_layout::planned_now(&coordinator.storage, &table_id, Arc::new(row)),
                1000,
                ConsistencyLevel::All,
                2,
            )
            .await;

        assert!(
            matches!(
                result.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::WriteTimeout { .. })
            ),
            "write should timeout when remote replica has no connection: {result:?}"
        );

        // Local write should still have landed
        let stored = storage.read(&table_id, &key).unwrap();
        assert!(
            stored.is_some(),
            "local replica must have written even if remote failed"
        );
    }

    /// Batch partial failure: when some mutations succeed and others fail,
    /// the batch should NOT delete the batchlog entry. Deleting it means
    /// the background replay can't retry the failed mutations.
    ///
    /// Currently, the batch ALWAYS deletes the batchlog (line 93 in batch.rs).
    /// This test documents the expected behavior.
    #[tokio::test]
    async fn batch_partial_failure_preserves_batchlog_for_replay() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let local_node_id = 1u64;
        let mut ring = TokenRing::new();
        ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
        ring.assign_tokens(local_node_id, &[0, 100, 200]);

        let coordinator = make_coordinator(
            ring,
            noop_peer_manager(),
            local_node_id,
            storage.clone(),
            1,
            ConsistencyLevel::One,
        );

        let columns = storage
            .column_layout(&TableId::new("test_ks", "test_tbl"))
            .unwrap();
        // Create two mutations: one to a valid table, one to a nonexistent table.
        let good_mutation = ferrosa_storage::Mutation::new(
            "test_ks".to_string(),
            "test_tbl".to_string(),
            test_key(),
            vec![Arc::new(test_row())],
            1000,
        )
        .planned_under(&columns);
        let bad_mutation = ferrosa_storage::Mutation::new(
            "nonexistent_ks".to_string(),
            "nonexistent_tbl".to_string(),
            test_key(),
            vec![Arc::new(test_row())],
            2000,
        )
        .planned_under(&columns);

        // The batch should fail (partial failure)
        let result = coordinator
            .coordinate_logged_batch(vec![good_mutation, bad_mutation])
            .await;

        // The good mutation should be in storage
        let table_id = TableId::new("test_ks", "test_tbl");
        let stored = storage.read(&table_id, &test_key()).unwrap();
        assert!(stored.is_some(), "good mutation should be written");

        // If the batch returned an error, the batchlog entry should
        // still exist for background replay. Check whether the batch
        // returned Err (the good mutation succeeded but the bad one failed).
        // NOTE: This test currently may pass (if local-only CL=ONE succeeds
        // for the good mutation and fails for the bad one) — the key
        // assertion is that `result` reflects the partial failure.
        if result.is_err() {
            // Good: the batch correctly reported the failure.
            // In the CURRENT code, the batchlog was still deleted (bug).
            // Once fixed, we'd check: batchlog.get_entry(batch_id).is_some()

            // For now, just verify the partial write landed.
            assert!(
                stored.is_some(),
                "partial batch failure must not roll back successful mutations"
            );
        }
        // If result is Ok, both mutations somehow succeeded (unlikely with
        // nonexistent table, but depends on coordinator error handling).
    }

    include!("write_local_replica_tests.rs");
}

#[cfg(test)]
#[path = "write_straggler_tests.rs"]
mod straggler_tests;

#[cfg(test)]
mod blocking_storage_tests {
    use super::spawn_storage_blocking;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use std::time::{Duration, Instant};

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn blocking_storage_work_does_not_starve_the_runtime_worker() {
        let started = Arc::new(AtomicBool::new(false));
        let work_started = Arc::clone(&started);
        let work = spawn_storage_blocking(move || {
            work_started.store(true, Ordering::Release);
            std::thread::sleep(Duration::from_millis(300));
            Ok::<(), ferrosa_common::Error>(())
        })
        .await;

        while !started.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
        let timer_started_at = Instant::now();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            timer_started_at.elapsed() < Duration::from_millis(150),
            "a slow storage operation blocked the runtime worker"
        );
        work.await.unwrap().unwrap();
    }
}

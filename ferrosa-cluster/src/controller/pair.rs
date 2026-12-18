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

//! Pair mode transition logic.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use ferrosa_net::codec::{Lane, MsgType};
use ferrosa_net::error::{NetError, NetErrorKind};
use ferrosa_net::message::Message;
use ferrosa_net::pool::PriorityPool;
use ferrosa_storage::CommitLogPosition;
use uuid::Uuid;

use crate::ddl_path::DdlPath;
use crate::mode::DeploymentMode;
use crate::pair::coordinator::{encode_mutation, PairCoordinator};
use crate::pair::ddl::{DdlCoordinator, PairDdlForwardHandler, PairSchemaSyncHandler};
use crate::pair::{PairRole, PairState};
use crate::state::PairClusterState;
use crate::write_path::WritePath;

use super::token::send_schema_sync_to_peer;
use super::{ClusterStateHolder, ModeController, PairContext};

/// How long one replayed mutation waits for a `Data` lane that is still
/// redialling before the catch-up is reported failed. Bounded, because a lane
/// that never comes up must still fail the catch-up rather than hold the
/// switchover gate open.
const REPLAY_LANE_RETRY_BUDGET: Duration = Duration::from_secs(10);

/// Pause between replay attempts while the `Data` lane is reconnecting.
const REPLAY_LANE_RETRY_INTERVAL: Duration = Duration::from_millis(20);

/// Send one replayed mutation on the `Data` lane, waiting out a lane that is
/// still in its redial ladder.
///
/// A rejoined peer registers as soon as its FIRST lane lands, and the digest
/// that starts the replay travels on `Bulk`, so the replay routinely begins
/// while `Data` is still reconnecting: nightly Docker Smoke 2026-12-04 read
/// that refusal, which never left this process, as "catch-up FAILED" and then
/// refused every switchover to a peer that was 150 ms from being reachable.
async fn send_replay_mutation(
    pm: &ferrosa_net::peer::PeerManager,
    peer_host_id: Uuid,
    body: bytes::Bytes,
) -> ferrosa_net::error::Result<Message> {
    let deadline = Instant::now() + REPLAY_LANE_RETRY_BUDGET;
    loop {
        let attempt = pm
            .send_with_timeout(
                peer_host_id,
                Message::PairWriteForward(body.clone()),
                Lane::Data,
                Duration::from_secs(5),
            )
            .await;
        // Only a lane that refused the request before it left this process is
        // retried; anything the peer answers, and every other transport error,
        // decides the catch-up on the spot.
        match attempt {
            Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Reconnecting) => {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    return Err(NetError::reconnecting());
                };
                tokio::time::sleep(REPLAY_LANE_RETRY_INTERVAL.min(remaining)).await;
            }
            other => return other,
        }
    }
}

/// Replay the local commit log to a rejoined peer. Returns `true` only when
/// every mutation was acknowledged by the peer.
///
/// `peer_has` is the peer's own log digest: mutations in it are already
/// durable there, so they are skipped. Passing `None` (no digest available)
/// replays the whole log, which is always correct and merely larger.
async fn replay_commit_log_to_peer(
    storage: &ferrosa_storage::StorageEngine,
    pm: &ferrosa_net::peer::PeerManager,
    peer_host_id: Uuid,
    peer_has: Option<&std::collections::HashSet<[u8; 16]>>,
) -> bool {
    let position = CommitLogPosition {
        segment_id: 0,
        offset: 0,
    };
    let mutations = match storage.replay_from(position) {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(%e, "catch-up replay_from failed; catch-up FAILED");
            return false;
        }
    };
    let mutations: Vec<_> = match peer_has {
        Some(has) => mutations
            .into_iter()
            .filter(|m| !has.contains(&m.mutation_id))
            .collect(),
        None => mutations,
    };
    if mutations.is_empty() {
        tracing::info!("peer already holds every mutation in the retained log");
        return true;
    }
    tracing::info!(count = mutations.len(), "replaying data to rejoined peer");
    for mutation in &mutations {
        let body = encode_mutation(mutation);
        // Bounded per mutation: a peer that stops answering must fail the
        // catch-up, not hold the switchover gate open forever.
        match send_replay_mutation(pm, peer_host_id, body).await {
            Ok(Message::PairWriteAck(_)) => {}
            Ok(other) => {
                tracing::warn!(
                    response = ?other.msg_type(),
                    "catch-up replay: peer did not ack a mutation; catch-up FAILED"
                );
                return false;
            }
            Err(e) => {
                tracing::warn!(%e, "catch-up replay send failed; catch-up FAILED");
                return false;
            }
        }
    }
    tracing::info!("catch-up replay complete");
    true
}

/// Bring a rejoined peer up to date. Schema first: replayed cells are
/// positional, so they are only meaningful against the same table layout. Then
/// the local commit log, which is the only copy of everything this node
/// committed while the peer was away. Returns `true` only when both steps were
/// acknowledged.
/// Where a rejoin catch-up stopped, so the switchover refusal can name the step
/// that failed rather than reporting a generic "peer is missing writes".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CatchUpOutcome {
    Complete,
    SchemaUnconfirmed,
    ReplayFailed,
}

async fn catch_up_rejoined_peer(
    storage: &ferrosa_storage::StorageEngine,
    pm: &ferrosa_net::peer::PeerManager,
    peer_host_id: Uuid,
    schema: &ferrosa_schema::Schema,
) -> CatchUpOutcome {
    if !send_schema_sync_to_peer(pm, peer_host_id, schema).await {
        tracing::warn!("schema catch-up unconfirmed; not replaying data, catch-up FAILED");
        return CatchUpOutcome::SchemaUnconfirmed;
    }
    if catch_up_replay_data(storage, pm, peer_host_id).await {
        CatchUpOutcome::Complete
    } else {
        CatchUpOutcome::ReplayFailed
    }
}

/// The data half of catch-up: digest what the peer already holds, replay the
/// rest. Split from the schema step because the rejoin path engages its
/// switchover gate only once the peer is schema-current.
async fn catch_up_replay_data(
    storage: &ferrosa_storage::StorageEngine,
    pm: &ferrosa_net::peer::PeerManager,
    peer_host_id: Uuid,
) -> bool {
    // Force sync commit log to disk before replay.
    if let Err(e) = storage.force_commit_log_sync() {
        tracing::warn!(%e, "failed to force commit log sync before catch-up replay");
    }
    // Ask what the peer already holds before sending anything: after a short
    // bounce its log still has almost everything, and re-sending it costs a
    // round trip per mutation. A peer that cannot answer (log larger than the
    // digest limit, unreadable log, older build) simply gets the full replay.
    let digest = match crate::pair::catchup::request_log_digest(
        pm,
        peer_host_id,
        crate::pair::catchup::DEFAULT_DIGEST_LIMIT,
    )
    .await
    {
        Ok(digest) => digest,
        Err(e) => {
            tracing::warn!(%e, "log digest request failed; replaying the full log");
            None
        }
    };
    match &digest {
        Some(ids) => tracing::info!(
            peer_holds = ids.len(),
            "catch-up digest received; replaying only what the peer lacks"
        ),
        None => tracing::info!("no digest from peer; replaying the full retained log"),
    }
    replay_commit_log_to_peer(storage, pm, peer_host_id, digest.as_ref()).await
}

impl ModeController {
    /// The primary's half of a rejoin: replay what the returning peer missed.
    ///
    /// The re-pair path (`transition_to_pair`) runs on the side that RECONNECTS, which
    /// on a rejoin is the returning secondary — the node with nothing to send. The
    /// primary holds the writes committed while the peer was down, and it never sees a
    /// mode transition for this, only the peer's inbound connection. So the replay is
    /// scheduled from the connection event, and only on the primary's side.
    ///
    /// Nightly Docker Smoke, 2026-12-01: node1 was killed, node2 promoted, node1 came
    /// back as a secondary that replayed nothing, and Phase 5's switchover handed the
    /// primary role to a node missing an acknowledged write (`switched node1 failover1
    /// did not become visible in 30s`).
    pub(crate) fn schedule_pair_catch_up_for_returning_peer(&self, peer_host_id: Uuid) {
        // Unit tests drive state transitions without an async runtime; there is then
        // nothing to schedule and nothing should be.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        // Read the pair context under the lock and keep only what is `Clone`;
        // `PairContext` itself is not.
        let (role_arc, catch_up) = {
            let guard = self.pair_context.lock();
            let Some(context) = guard.as_ref() else {
                return;
            };
            if context.peer_host_id != peer_host_id {
                return;
            }
            (context.role.clone(), context.catch_up.clone())
        };
        if **role_arc.load() != PairRole::Primary {
            return;
        }
        // One replay per reconnection: the peer's connection arrives once per lane.
        if !catch_up.try_begin() {
            tracing::debug!(
                %peer_host_id,
                "rejoin catch-up already in flight; not scheduling a second replay"
            );
            return;
        }
        let pm = match &**self.peer_manager.load() {
            Some(pm) => pm.clone(),
            None => {
                catch_up.fail();
                return;
            }
        };
        let storage = self.storage.clone();
        let schema = self.schema.clone();
        let peer_id = peer_host_id;
        self.spawn_tracked(async move {
            for _attempt in 0..10 {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                if pm.has_peer(peer_id) {
                    break;
                }
            }
            if !pm.has_peer(peer_id) {
                tracing::warn!(%peer_id, "returning peer never became reachable; catch-up skipped");
                catch_up.fail();
                return;
            }
            if !send_schema_sync_to_peer(&pm, peer_id, &schema).await {
                tracing::warn!(%peer_id, "schema catch-up unconfirmed; data replay not attempted");
                catch_up.fail_schema();
                return;
            }
            if catch_up_replay_data(&storage, &pm, peer_id).await {
                catch_up.complete();
            } else {
                catch_up.fail();
            }
        });
    }

    fn choose_pair_role(
        &self,
        peer_host_id: Uuid,
        _peer_addr: SocketAddr,
        _need_reverse: bool,
        was_promoted: bool,
    ) -> PairRole {
        match crate::pair::authority::PairAuthority::read(
            self.storage.data_dir(),
            self.local_host_id,
        ) {
            Ok(Some(record)) => {
                return if record.peer == peer_host_id
                    && record.primary == self.local_host_id
                    && (was_promoted
                        || self.pair_context.lock().as_ref().is_some_and(|ctx| {
                            ctx.peer_host_id == peer_host_id
                                && **ctx.role.load() == PairRole::Primary
                        }))
                {
                    PairRole::Primary
                } else {
                    PairRole::Secondary
                };
            }
            Err(error) => {
                tracing::error!(%error, "pair authority cannot be recovered; remaining read-only");
                return PairRole::Secondary;
            }
            Ok(None) => {}
        }
        if was_promoted || self.local_host_id <= peer_host_id {
            PairRole::Primary
        } else {
            PairRole::Secondary
        }
    }

    pub(super) fn transition_to_pair(
        &self,
        peer_host_id: Uuid,
        peer_addr: SocketAddr,
        need_reverse: bool,
    ) {
        self.transition_to_pair_inner(peer_host_id, peer_addr, need_reverse, false)
    }

    /// [`Self::transition_to_pair`], but an OPERATOR has waived the
    /// state-machine check that forbids `Cluster -> Pair`.
    ///
    /// Waiving that one check is the smallest possible override, which is the
    /// point. Entering pair mode is refused for a cluster member because the
    /// shapes commit differently, so the refusal has to be lifted for an
    /// operator to be able to downgrade at all. Everything else stays
    /// unconditional, because the machinery is what makes pair mode correct
    /// once you are in it:
    ///
    /// - the T-300 jsonb check still runs (no departure from standalone with
    ///   jsonb columns present);
    /// - a peer_manager is still required, because installing a pair write path
    ///   with no peer to replicate to would accept writes nothing could mirror;
    /// - the real pair coordinator/handlers/write path are still installed --
    ///   this does NOT simply declare `Pair` and leave a cluster write path in
    ///   place, which is the split brain T8b exists to prevent.
    ///
    /// The mode is then set by `force_mode_override`, which is deliberately
    /// unguarded and logs at WARN with both modes, so an override can never be
    /// mistaken for a normal transition when reading logs afterwards.
    pub(super) fn transition_to_pair_operator_override(
        &self,
        peer_host_id: Uuid,
        peer_addr: SocketAddr,
    ) {
        self.transition_to_pair_inner(peer_host_id, peer_addr, true, true)
    }

    fn transition_to_pair_inner(
        &self,
        peer_host_id: Uuid,
        peer_addr: SocketAddr,
        need_reverse: bool,
        operator_override: bool,
    ) {
        // Refuse before touching anything, not after.
        //
        // This function installs `WritePath::pair(...)` -- which accepts writes
        // as a pair primary -- well before it asks whether the mode change is
        // allowed. Checking only at the end is not a guard: a refused call
        // leaves `mode = Cluster` on a node whose write path has already become
        // a pair coordinator, so it accepts writes outside Raft while the rest
        // of the cluster keeps running consensus, and every mode-based check
        // still reports Cluster. That is the split brain T8b of
        // `specs/reference/cluster-formation-state-machine.md` exists to
        // prevent, made harder to see rather than easier.
        //
        // Callers hold `transition_guard`, so the mode cannot change between
        // this check and the commit below.
        let current = **self.mode.load();
        if !operator_override && !current.can_transition_to(DeploymentMode::Pair) {
            tracing::error!(
                %current,
                "refused illegal transition to pair; write path left untouched"
            );
            return;
        }

        let peer_manager = match &**self.peer_manager.load() {
            Some(pm) => pm.clone(),
            None => {
                tracing::error!("cannot transition to pair: peer_manager not set");
                return;
            }
        };

        // Reconnect can race a switchover after peer loss moves us into
        // DegradedPair. Serialize the role decision and installation with the
        // existing writer/transfer gate; transition_guard alone does not cover
        // switchover. Refuse a busy synchronous callback without consuming
        // operator promotion state or restoring a withdrawn primary.
        let existing_coordinator = match &**self.write_path.load() {
            WritePath::Pair(c) | WritePath::DegradedPair(c) => Some(c.clone()),
            _ => None,
        };
        let _existing_handoff = match existing_coordinator.as_ref() {
            Some(coordinator) => {
                match coordinator.handoff_gate().try_write() {
                    Ok(guard) => Some(guard),
                    Err(_) => {
                        tracing::warn!("pair reconnect deferred: authority transfer or admitted write in progress");
                        return;
                    }
                }
            }
            None => None,
        };

        // Pair-role election must be deterministic across both directions of the
        // same peer relationship. During cluster bootstrap a joiner can receive
        // the seed's reverse inbound connection before its own outbound
        // `on_peer_connected()` fires; if role selection depends only on
        // connection direction, both sides can become primary and stale pair-mode
        // handlers will keep forwarding writes after cluster promotion.
        //
        // Keep force-promoted nodes primary, otherwise use host-id ordering so the
        // same two nodes always elect the same primary no matter which socket
        // wins the race.
        let was_promoted = self.force_promoted.swap(false, Ordering::AcqRel);
        let local_epoch = self.promote_epoch.load(Ordering::SeqCst);
        let role = self.choose_pair_role(peer_host_id, peer_addr, need_reverse, was_promoted);
        if crate::pair::authority::PairAuthority::read(self.storage.data_dir(), self.local_host_id)
            .ok()
            .flatten()
            .is_none()
        {
            let primary = if role == PairRole::Primary {
                self.local_host_id
            } else {
                peer_host_id
            };
            if let Err(error) = crate::pair::authority::PairAuthority::store(
                self.storage.data_dir(),
                self.local_host_id,
                peer_host_id,
                primary,
            ) {
                tracing::error!(%error, "cannot persist initial pair ownership; transition refused");
                self.write_path.store(Arc::new(WritePath::Unavailable));
                self.ddl_path.store(Arc::new(DdlPath::Unavailable));
                return;
            }
        }
        let role_arc = self
            .pair_context
            .lock()
            .as_ref()
            .filter(|ctx| ctx.peer_host_id == peer_host_id)
            .map(|ctx| ctx.role.clone())
            .unwrap_or_else(|| Arc::new(ArcSwap::from_pointee(role)));
        role_arc.store(Arc::new(role));

        let coordinator = match &**self.write_path.load() {
            WritePath::Pair(c) | WritePath::DegradedPair(c)
                if self
                    .pair_context
                    .lock()
                    .as_ref()
                    .is_some_and(|ctx| ctx.peer_host_id == peer_host_id) =>
            {
                c.clone()
            }
            _ => Arc::new(
                PairCoordinator::new(
                    role_arc.clone(),
                    peer_host_id,
                    self.storage.clone(),
                    peer_manager.clone(),
                )
                .with_strict_quorum(self.config.pair_quorum_strict),
            ),
        };

        // Register pair mode RPC handlers dynamically
        let write_fwd_handler = Arc::new(crate::pair::handler::PairWriteForwardHandler::new(
            role_arc.clone(),
            coordinator.clone(),
        ));
        self.registry
            .register(MsgType::PairWriteForward, write_fwd_handler);
        let batch_fwd_handler = Arc::new(crate::pair::handler::PairBatchForwardHandler::new(
            role_arc.clone(),
            coordinator.clone(),
        ));
        self.registry
            .register(MsgType::PairBatchForward, batch_fwd_handler);

        let role_swap_handler = Arc::new(crate::pair::switchover::RoleSwapHandler::durable(
            self.local_host_id,
            peer_host_id,
            role_arc.clone(),
            self.storage.data_dir().to_path_buf(),
            coordinator.handoff_gate().clone(),
        ));
        self.registry
            .register(MsgType::RoleSwap, role_swap_handler.clone());
        self.registry
            .register(MsgType::PairAuthority, role_swap_handler);

        // DDL coordination
        let ddl_coordinator = Arc::new(
            DdlCoordinator::new(
                role_arc.clone(),
                peer_host_id,
                self.schema.clone(),
                self.storage.clone(),
                peer_manager.clone(),
            )
            .with_handoff_gate(coordinator.handoff_gate().clone()),
        );

        let ddl_fwd_handler = Arc::new(PairDdlForwardHandler::new(
            role_arc.clone(),
            ddl_coordinator.clone(),
        ));
        self.registry
            .register(MsgType::PairDdlForward, ddl_fwd_handler);

        let schema_sync_handler = Arc::new(PairSchemaSyncHandler::new(
            self.schema.clone(),
            self.storage.clone(),
            role_arc.clone(),
        ));
        self.registry
            .register(MsgType::PairSchemaSync, schema_sync_handler);

        self.ddl_path
            .store(Arc::new(DdlPath::Pair(ddl_coordinator)));

        self.write_path
            .store(Arc::new(WritePath::pair(coordinator)));

        let pair_state = Arc::new(tokio::sync::RwLock::new(PairState::new(
            role,
            peer_host_id,
            peer_addr,
        )));
        self.cluster_state.store(Arc::new(ClusterStateHolder::Pair(
            PairClusterState::with_peer_manager(
                self.config.clone(),
                pair_state,
                peer_manager.clone(),
            ),
        )));

        // Store pair context for switchover/promote
        let catch_up = Arc::new(crate::pair::switchover::CatchUpGate::default());
        *self.pair_context.lock() = Some(PairContext {
            role: role_arc,
            peer_host_id,
            peer_addr,
            catch_up: catch_up.clone(),
        });

        if operator_override {
            self.force_mode_override(DeploymentMode::Pair, "operator downgrade: cluster -> pair");
        } else {
            self.try_transition_mode(DeploymentMode::Pair);
        }
        tracing::info!(
            %role,
            peer = %peer_host_id,
            promoted = was_promoted,
            promote_epoch = local_epoch,
            operator_override,
            "mode transition: -> pair"
        );

        // When triggered by an inbound peer connection, our peer_manager doesn't
        // have the peer registered — create a reverse outbound pool for RPC sends.
        if need_reverse {
            let pm = peer_manager.clone();
            let net_cfg = self.net_config.clone();
            let local_id = self.local_host_id;
            // Already the peer's internode address (`on_inbound_peer` passes
            // its resolved reverse address). Never `peer_addr.ip()` + our own
            // port: co-located nodes on distinct ports would dial themselves
            // (t_7c01df7e).
            let reverse_addr = peer_addr;
            if !self.admit_dial_target(peer_host_id, reverse_addr) {
                return;
            }
            let raft_rt = self.raft_runtime.get().cloned();
            let data_rt = self.data_runtime.get().cloned();
            self.spawn_tracked(async move {
                // Retry connecting to peer's RPC server with backoff.
                for attempt in 0..10 {
                    match PriorityPool::connect(
                        net_cfg.clone(),
                        local_id,
                        &reverse_addr.to_string(),
                        raft_rt.clone(),
                        data_rt.clone(),
                    )
                    .await
                    {
                        Ok(pool) => {
                            pm.add_peer((peer_host_id, reverse_addr), pool).await;
                            tracing::info!(%peer_host_id, %reverse_addr, attempt, "reverse connection established");
                            return;
                        }
                        Err(e) => {
                            if attempt < 9 {
                                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                            } else {
                                tracing::warn!(%e, attempt, "reverse connection to peer failed after retries");
                            }
                        }
                    }
                }
            });
        }

        // After force-promoted re-pairing, correct the peer's role and replay data.
        // `catch_up` stays in progress until every step is acknowledged, so a
        // switchover cannot promote the peer half caught up.
        if was_promoted {
            let pm = peer_manager;
            let storage = self.storage.clone();
            let schema = self.schema.clone();
            catch_up.begin();
            self.spawn_tracked(async move {
                // Retry sending RoleSwap until peer is ready (replaces 4s fixed sleep).
                for _attempt in 0..8 {
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    if pm.has_peer(peer_host_id) {
                        break;
                    }
                }

                // Known pair members restart fenced. Never send legacy role assignments:
                // their unversioned grants cannot distinguish stale authority.
                // Schema before mutation replay: replayed cells are positional,
                // so they are only meaningful against the same table layout.
                match catch_up_rejoined_peer(&storage, &pm, peer_host_id, &schema).await {
                    CatchUpOutcome::Complete => catch_up.complete(),
                    CatchUpOutcome::SchemaUnconfirmed => catch_up.fail_schema(),
                    CatchUpOutcome::ReplayFailed => catch_up.fail(),
                }
            });
        } else if role == PairRole::Primary {
            // Normal pair rejoin (no force-promote). The returning node is stale in
            // two ways, not one: it missed schema changes *and* every mutation this
            // primary committed while it was down. Syncing only the schema leaves it
            // data-stale while looking healthy, and the first switchover hands the
            // primary role to a node that is missing acknowledged writes -- which is
            // what docker-smoke's Phase 5 caught. `catch_up` is held across the
            // replay for the same reason it is on the promoted path: a switchover
            // must not promote a peer that is still catching up.
            let pm = peer_manager;
            let storage = self.storage.clone();
            let schema = self.schema.clone();
            let catch_up = catch_up.clone();
            // Transition code also runs from contexts with no async runtime (unit
            // tests driving state transitions directly). There, nothing can be
            // scheduled and nothing should be: leave the gate as the caller set it.
            if tokio::runtime::Handle::try_current().is_err() {
                tracing::debug!("no async runtime; rejoin catch-up not scheduled");
                return;
            }
            self.spawn_tracked(async move {
                // Wait for the rejoin connection before doing anything: a peer
                // that never shows up has nothing to catch up.
                for _attempt in 0..10 {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                    if pm.has_peer(peer_host_id) {
                        break;
                    }
                }
                if !pm.has_peer(peer_host_id) {
                    tracing::debug!("rejoined peer never became reachable; catch-up skipped");
                    return;
                }
                // Schema first. If the peer will not take the schema snapshot,
                // nothing is replayed and the gate is never engaged: a peer that
                // cannot accept the sync is not one a switchover can promote.
                if !send_schema_sync_to_peer(&pm, peer_host_id, &schema).await {
                    tracing::warn!("schema catch-up unconfirmed; data replay not attempted");
                    catch_up.fail_schema();
                    return;
                }
                // From here the peer is reachable and schema-current, and the
                // replay is the only step left that a switchover must not jump
                // ahead of. Hold the gate for exactly that window.
                catch_up.begin();
                if catch_up_replay_data(&storage, &pm, peer_host_id).await {
                    catch_up.complete();
                } else {
                    catch_up.fail();
                }
            });
        }
    }
}

#[cfg(test)]
mod handoff_reconnect_tests {
    use super::super::tests::test_schema;
    use super::*;
    use crate::config::ClusterConfig;
    use ferrosa_net::config::NetConfig;
    use ferrosa_net::peer::PeerManager;
    use ferrosa_net::rpc::HandlerRegistry;
    use ferrosa_storage::StorageEngine;
    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngineConfig};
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
    #[tokio::test]
    async fn verification_pair_reconnect_cannot_restore_primary_while_handoff_gate_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let local = Uuid::from_u128(1);
        let peer = Uuid::from_u128(2);
        let storage = test_storage(dir.path());
        let net = Arc::new(NetConfig::default());
        let (controller, _handles) = ModeController::new(
            Arc::new(ClusterConfig::default()),
            net.clone(),
            local,
            storage,
            test_schema(),
            Arc::new(HandlerRegistry::new()),
        );
        let manager = Arc::new(PeerManager::with_weak_listener(
            net,
            local,
            controller.as_peer_listener(),
        ));
        controller.set_peer_manager(manager);
        let addr = "127.0.0.1:7001".parse().unwrap();
        controller.transition_to_pair(peer, addr, false);
        let coordinator = match &**controller.write_path.load() {
            WritePath::Pair(c) => c.clone(),
            _ => panic!("initial pair must exist"),
        };
        let role = controller
            .pair_context
            .lock()
            .as_ref()
            .unwrap()
            .role
            .clone();
        assert_eq!(**role.load(), PairRole::Primary);
        let gate = coordinator.handoff_gate().clone();
        let handoff = gate.write().await;
        // Model a previously promoted primary after withdrawal and before the
        // durable peer-owner store in initiate_switchover. Reconnect must not
        // consume the promotion flag or restore Primary inside this interval.
        controller.force_promoted.store(true, Ordering::Release);
        role.store(Arc::new(PairRole::Secondary));
        // A disconnect during the handoff moves Pair to DegradedPair; only
        // that mode admits the reconnect transition (Pair -> Pair is refused).
        controller.transition_to_degraded();
        assert_eq!(
            controller.mode(),
            super::super::DeploymentMode::DegradedPair
        );
        controller.transition_to_pair(peer, addr, false);
        assert_eq!(
            **role.load(),
            PairRole::Secondary,
            "reconnect resurrected the transferring old primary"
        );
        assert!(
            controller.force_promoted.load(Ordering::Acquire),
            "blocked reconnect must not consume operator state"
        );
        crate::pair::authority::PairAuthority::store(dir.path(), local, peer, peer).unwrap();
        drop(handoff);
        // Positive control: reconnect works after transfer, retaining the
        // peer-owner assignment and the existing admission gate.
        controller.transition_to_pair(peer, addr, false);
        assert_eq!(**role.load(), PairRole::Secondary);
        let after = match &**controller.write_path.load() {
            WritePath::Pair(c) => c.clone(),
            _ => panic!("pair must remain installed"),
        };
        assert!(Arc::ptr_eq(after.handoff_gate(), &gate));
        controller.shutdown().await;
    }
}

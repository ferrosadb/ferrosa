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

//! Peer connection event admission and deployment-mode planning.
//!
//! Responsibility: validate peer identity, maintain the bounded connected-peer
//! set, and translate transport callbacks into serialized mode transitions.
//! Correctness: the local host is never admitted as its own peer, so self-loop
//! transports cannot satisfy pair/trio formation thresholds or enter Raft maps.
//! Last revised: 2026-08-26.
//! Last changed: reject inbound and outbound self-connections before mutation.

use std::net::ToSocketAddrs;
use std::sync::Arc;

/// Count of schema snapshots pushed to a (re)joining peer.
///
/// The observable signal that the schema catch-up path actually ran. A rejoining
/// node can converge without it only if its missed DDL is still in the retained
/// Raft log, so a test that needs to prove the push happened cannot infer it from
/// convergence alone -- it must read this. Same shape as
/// `raft::snapshot_pusher::INSTALLSNAPSHOT_PUSHES_TOTAL`.
pub static SCHEMA_SNAPSHOT_PUSHES_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Total schema snapshots pushed to (re)joining peers.
pub fn schema_snapshot_pushes_total() -> u64 {
    SCHEMA_SNAPSHOT_PUSHES_TOTAL.load(std::sync::atomic::Ordering::Relaxed)
}

use ferrosa_net::peer::PeerEventListener;
use ferrosa_net::rpc::handler::PeerId;
use ferrosa_net::rpc::InboundPeerCallback;

use crate::hints::delivery::HintDeliveryTask;
use crate::mode::DeploymentMode;

use super::peer_plan::{self, PeerConnectPlanInput, PeerEventAction, PeerRecoveredPlanInput};
use super::ModeController;

pub(super) fn track_connected_peer(
    peers: &mut Vec<(uuid::Uuid, std::net::SocketAddr)>,
    host_id: uuid::Uuid,
    addr: std::net::SocketAddr,
    capacity: usize,
) {
    if let Some((_, existing_addr)) = peers.iter_mut().find(|(id, _)| *id == host_id) {
        *existing_addr = addr;
        return;
    }

    if peers.len() >= capacity {
        tracing::warn!(
            cap = capacity,
            "connected_peers at capacity — evicting oldest entry"
        );
        peers.remove(0);
    }
    peers.push((host_id, addr));
}

pub(super) fn resolve_inbound_reverse_addr(
    observed_addr: std::net::SocketAddr,
    local_internode_port: u16,
    internode_broadcast: Option<&str>,
) -> std::net::SocketAddr {
    internode_broadcast
        .and_then(|addr| addr.trim().to_socket_addrs().ok()?.next())
        .unwrap_or_else(|| std::net::SocketAddr::new(observed_addr.ip(), local_internode_port))
}

#[cfg(test)]
pub(super) fn should_send_cluster_invite_after_join_trigger(
    join_enqueued: bool,
    last_sent: Option<std::time::Instant>,
    now: std::time::Instant,
) -> bool {
    // Join proposals and ClusterInvite delivery solve different problems.
    // A recreated existing member may already be present in the ring with
    // current metadata, so trigger_cluster_join() intentionally dedupes the
    // JoinNode/UpdateNodeInfo proposal. That peer can still be in pair mode,
    // though, and needs a fresh ClusterInvite to transition into cluster mode
    // and register Raft/Bulk/Data handlers.
    peer_plan::should_send_cluster_invite(join_enqueued, last_sent, now)
}

#[cfg(test)]
pub(super) fn should_refresh_outbound_peer_for_inbound(
    known_addr: Option<&str>,
    live: bool,
    inbound_reverse_addr: std::net::SocketAddr,
) -> bool {
    should_refresh_outbound_peer_for_inbound_impl(known_addr, live, inbound_reverse_addr)
}

#[cfg(test)]
pub(super) fn should_install_refreshed_outbound_peer(
    observed_addr: Option<&str>,
    current_addr: Option<&str>,
) -> bool {
    should_install_refreshed_outbound_peer_impl(observed_addr, current_addr)
}

fn should_refresh_outbound_peer_for_inbound_impl(
    known_addr: Option<&str>,
    live: bool,
    inbound_reverse_addr: std::net::SocketAddr,
) -> bool {
    let desired = inbound_reverse_addr.to_string();
    !matches!((known_addr, live), (Some(known), true) if known == desired)
}

fn should_install_refreshed_outbound_peer_impl(
    observed_addr: Option<&str>,
    current_addr: Option<&str>,
) -> bool {
    observed_addr == current_addr
}

async fn refresh_outbound_peer_for_inbound(
    peer_manager: Arc<ferrosa_net::peer::PeerManager>,
    net_config: Arc<ferrosa_net::config::NetConfig>,
    local_host_id: uuid::Uuid,
    raft_runtime: Option<Arc<tokio::runtime::Runtime>>,
    data_runtime: Option<Arc<tokio::runtime::Runtime>>,
    host_id: uuid::Uuid,
    reverse_addr: std::net::SocketAddr,
) {
    let known_addr = peer_manager.peer_addr(host_id).await;
    let live = peer_manager.has_live_peer(host_id);
    if !should_refresh_outbound_peer_for_inbound_impl(known_addr.as_deref(), live, reverse_addr) {
        return;
    }

    match ferrosa_net::pool::PriorityPool::connect(
        net_config,
        local_host_id,
        &reverse_addr.to_string(),
        raft_runtime,
        data_runtime,
    )
    .await
    {
        Ok(pool) => {
            let current_addr = peer_manager.peer_addr(host_id).await;
            if !should_install_refreshed_outbound_peer_impl(
                known_addr.as_deref(),
                current_addr.as_deref(),
            ) {
                tracing::info!(
                    peer = %host_id,
                    observed_addr = ?known_addr,
                    current_addr = ?current_addr,
                    attempted_addr = %reverse_addr,
                    "skipping stale inbound peer refresh; peer address changed while connecting"
                );
                return;
            }
            peer_manager.add_peer((host_id, reverse_addr), pool).await;
            tracing::info!(
                peer = %host_id,
                previous_addr = ?known_addr,
                new_addr = %reverse_addr,
                "inbound peer address refreshed outbound connection"
            );
        }
        Err(e) => {
            tracing::warn!(
                peer = %host_id,
                previous_addr = ?known_addr,
                new_addr = %reverse_addr,
                %e,
                "failed to refresh outbound connection from inbound peer address"
            );
        }
    }
}

impl ModeController {
    /// Whether a connecting peer may be tracked at all. After the cluster was
    /// dissolved into a pair only the partner is admitted: a former member
    /// counted as a peer would make the pair re-enter cluster formation and
    /// rebuild the old group (t_47bbeb66).
    fn admits_peer_after_dissolution(
        &self,
        host_id: uuid::Uuid,
        addr: std::net::SocketAddr,
    ) -> bool {
        let state = self.dissolution.load();
        if state.admits_peer(self.local_host_id, host_id) {
            return true;
        }
        tracing::error!(
            peer = %host_id,
            %addr,
            reason = ?state.raft_refusal(),
            "refusing a peer: this node's cluster was dissolved into a pair and it \
             is not the pair partner"
        );
        false
    }

    fn execute_peer_event_plan(
        &self,
        actions: Vec<PeerEventAction>,
        all_peers_after_track: &[(uuid::Uuid, std::net::SocketAddr)],
        pair_transition_enters_cluster: bool,
    ) {
        let mut join_enqueued_invite = None;
        let mut invite_sent = false;

        for action in actions {
            match action {
                PeerEventAction::TrackPeer { .. } => {}
                PeerEventAction::TransitionToPair {
                    host_id,
                    addr,
                    inbound,
                } => self.transition_to_pair(host_id, addr, inbound),
                PeerEventAction::TransitionToForming => {
                    if pair_transition_enters_cluster {
                        self.transition_to_cluster(all_peers_after_track.to_vec());
                    } else {
                        self.transition_to_forming(all_peers_after_track.to_vec());
                    }
                }
                PeerEventAction::TriggerClusterJoin {
                    host_id,
                    addr,
                    cql_broadcast,
                    internode_broadcast,
                } => {
                    tracing::info!(peer = %host_id, "new peer connected in cluster mode, triggering join");
                    // CL-76: this peer's arrival may be what COMPLETES this DC's declared
                    // membership, at which point its seed initialises the group (it could
                    // not claim the role earlier without forming a one-voter group).
                    self.initialise_local_group_if_complete(all_peers_after_track);
                    if self.trigger_cluster_join(host_id, addr, cql_broadcast, internode_broadcast)
                    {
                        join_enqueued_invite = Some(host_id);
                    }
                    // A peer that was away longer than the Raft log's retained
                    // window cannot recover the schema it missed by log replay:
                    // those entries have been snapshotted and purged, so it comes
                    // back permanently diverged, re-offering the schema it already
                    // has. Push it the cluster's schema.
                    //
                    // The Raft state-machine snapshot is not sufficient on its own
                    // -- it carries table metadata for the state machine, while the
                    // CQL-visible registry is restored by a separate path -- so a
                    // node restored from a purged log still answers "unconfigured
                    // table" for tables it never learned.
                    self.spawn_schema_snapshot_push(host_id);
                }
                PeerEventAction::SendClusterInvite { host_id, force: _ } => {
                    invite_sent = true;
                    self.send_cluster_invite_to(host_id);
                }
                PeerEventAction::RejoinClusterWithRaftInit => {
                    // This node came back holding a `cluster-member` marker,
                    // so it started in DegradedCluster with no Raft in this
                    // process. Quorum is now reachable, so rebuild Raft from
                    // persisted state rather than flipping the mode label and
                    // leaving the node in Cluster with nothing behind it.
                    tracing::info!(
                        peers = all_peers_after_track.len(),
                        "returning cluster member reached quorum with no Raft in \
                         this process; initialising Raft to rejoin"
                    );
                    self.transition_to_cluster(all_peers_after_track.to_vec());
                }
                PeerEventAction::RestoreClusterMode => {
                    tracing::info!("quorum restored — transitioning back to Cluster");
                    self.try_transition_mode(DeploymentMode::Cluster);
                    // Raft will resume accepting writes once leader is re-elected.
                    // Write path and DDL path are restored by the Raft leader
                    // election callback (already in transition_to_cluster's async task).
                }
                PeerEventAction::DeliverHints { host_id } => self.spawn_hint_delivery(host_id),
            }
        }

        if let Some(host_id) = join_enqueued_invite {
            if !invite_sent {
                self.send_cluster_invite_to(host_id);
            }
        }
    }

    /// Push this node's schema to a peer that has just (re)joined.
    ///
    /// Leader-only, and deliberately so: the receiving handler treats tables its
    /// own schema holds that the incoming snapshot lacks as dropped, and deletes
    /// them. A stale sender would therefore destroy the receiver's newer tables.
    /// See [`super::cluster::should_send_schema_snapshot`].
    fn spawn_schema_snapshot_push(&self, peer_id: uuid::Uuid) {
        let local_host_id = self.local_host_id;
        let schema = self.schema.clone();
        // Read the node-id -> host-id map by value now: the spawned task cannot
        // borrow `self`, and the map must be the one that exists at send time
        // rather than re-read through a live controller borrow.
        let raft_node_map = self
            .raft_node_map
            .load_full()
            .map(|m| m.read().unwrap_or_else(|e| e.into_inner()).clone());
        let Some(raft) = self.raft() else {
            return;
        };
        let peer_manager = match &**self.peer_manager.load() {
            Some(pm) => pm.clone(),
            None => {
                tracing::warn!(%peer_id, "schema snapshot push skipped: peer_manager not set");
                return;
            }
        };

        self.spawn_tracked(async move {
            let leader_node_id = match raft.current_leader().await {
                Some(lid) => lid,
                None => {
                    tracing::warn!(
                        %peer_id,
                        "schema snapshot push skipped: no raft leader known"
                    );
                    return;
                }
            };
            // The map was captured by value, not read through `self` inside the
            // task: the task outlives the borrow of `self`.
            let leader_host_id = raft_node_map
                .as_ref()
                .and_then(|map| map.get(&leader_node_id).copied());
            if !super::cluster::should_send_schema_snapshot(local_host_id, leader_host_id) {
                tracing::debug!(
                    %peer_id,
                    ?leader_host_id,
                    "schema snapshot push skipped: this node is not the raft leader"
                );
                return;
            }

            tracing::info!(
                %peer_id,
                "pushing the cluster schema to a (re)joining peer"
            );
            // Operator visibility, and the signal an integration test asserts on:
            // this counter is the only way to distinguish "the push ran" from
            // "the peer happened to converge some other way". Mirrors
            // `INSTALLSNAPSHOT_PUSHES_TOTAL` in raft/snapshot_pusher.rs. Counted
            // only when the peer acknowledged it: a failed send is logged by the
            // helper and must not read as a push that happened.
            if super::token::send_schema_sync_to_peer(&peer_manager, peer_id, &schema).await {
                SCHEMA_SNAPSHOT_PUSHES_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        });
    }

    fn spawn_hint_delivery(&self, peer_id: uuid::Uuid) {
        let peer_manager = match &**self.peer_manager.load() {
            Some(pm) => pm.clone(),
            None => {
                tracing::warn!(%peer_id, "hint delivery skipped: peer_manager not set");
                return;
            }
        };

        if !self.hint_deliveries_in_flight.lock().insert(peer_id) {
            tracing::debug!(%peer_id, "hint delivery already running for peer; not starting another");
            return;
        }
        let hint_store = self.hint_store.clone();
        let hint_config = self.hint_config.clone();
        let in_flight = self.hint_deliveries_in_flight.clone();
        let storage = self.storage.clone();

        self.spawn_tracked(async move {
            HintDeliveryTask::run(peer_id, hint_store, peer_manager, storage, &hint_config).await;
            in_flight.lock().remove(&peer_id);
        });
    }

    /// Start the periodic hint-delivery sweep. Every `delivery_interval_ms`
    /// it delivers to each live peer that has pending hints and no delivery
    /// already running — the replicas recovery-triggered delivery never
    /// reaches because they never went down.
    pub(super) fn spawn_hint_delivery_sweep(&self, cancel: tokio_util::sync::CancellationToken) {
        let Some(peer_manager) = (**self.peer_manager.load()).clone() else {
            tracing::error!("hint delivery sweep not started: peer_manager not set");
            return;
        };
        let hint_store = self.hint_store.clone();
        let hint_config = self.hint_config.clone();
        let in_flight = self.hint_deliveries_in_flight.clone();
        let data_runtime = self.data_runtime.get().cloned();
        let storage = self.storage.clone();
        let period = std::time::Duration::from_millis(hint_config.delivery_interval_ms.max(100));
        self.spawn_tracked(async move {
            let mut interval = tokio::time::interval(period);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = interval.tick() => {}
                }
                let pending = hint_store.peers_with_pending_hints();
                if pending.is_empty() {
                    continue;
                }
                let due = {
                    let busy = in_flight.lock();
                    crate::hints::delivery::peers_due_for_hint_delivery(
                        &pending,
                        |p| peer_manager.has_live_peer(p),
                        &busy,
                    )
                };
                for peer_id in due {
                    if !in_flight.lock().insert(peer_id) {
                        continue;
                    }
                    tracing::info!(
                        %peer_id,
                        pending = hint_store.pending_count(peer_id),
                        "hint delivery sweep: delivering to a live peer"
                    );
                    let (store, pm, engine, cfg, flight) = (
                        hint_store.clone(),
                        peer_manager.clone(),
                        storage.clone(),
                        hint_config.clone(),
                        in_flight.clone(),
                    );
                    let job = async move {
                        HintDeliveryTask::run(peer_id, store, pm, engine, &cfg).await;
                        flight.lock().remove(&peer_id);
                    };
                    // Detached: on shutdown the runtime aborts it mid-replay.
                    // That is safe — `cleanup` only runs after a complete
                    // replay, so undelivered hints stay on disk.
                    match &data_runtime {
                        Some(rt) => drop(rt.spawn(job)),
                        None => drop(tokio::spawn(job)),
                    }
                }
            }
        });
    }
}

impl PeerEventListener for ModeController {
    fn on_peer_connected(&self, peer: PeerId) {
        let (host_id, addr) = peer;
        if host_id == self.local_host_id {
            tracing::error!(
                peer = %host_id,
                %addr,
                "rejecting outbound self-connection from cluster formation"
            );
            return;
        }
        if !self.admits_peer_after_dissolution(host_id, addr) {
            return;
        }
        tracing::info!(peer = %host_id, %addr, "peer connected");

        // Bridge the peer's announced data center into the controller's own
        // map. For an OUTBOUND connection `PeerManager::install_pool` has
        // already stored the handshake's advertised topology (its
        // `store_broadcasts` runs before this callback), so this is a
        // non-blocking read of a value that is already there — but nothing
        // copied it into `peer_dcs`, and the leader dials its peers outbound
        // after ClusterInvite. Without this bridge the peers the leader itself
        // dialled stayed unclassified and `partition_peers_by_dc` treated them
        // as local (the bug): LOCAL_* quorum counting counted remote-DC
        // replicas, and ring build re-authored them under OUR dc.
        //
        // Deliberate choice: a SYNC peer-manager read. This callback cannot
        // await, and `peer_dcs` is a `std::sync::Mutex` map, so the pair
        // `get_peer_data_center_sync` (try_read) → `record_peer_dc` is the
        // only option that neither blocks nor spawns. It allocates one String
        // per connection establishment — the same discipline `on_inbound_peer`
        // already uses — not per message, so the handshake hot path is
        // untouched. `get_peer_data_center_sync` returns None on lock
        // contention; that only leaves the peer classified as local, the same
        // safe single-DC fallback the rolling-upgrade path takes, and the
        // inbound callback remains the authority for a peer learned that way.
        //
        // Recorded BEFORE the transition guard below, so an outbound
        // connection that triggers `transition_to_cluster` cannot race a
        // snapshot of an empty map.
        let announced_dc = match &**self.peer_manager.load() {
            Some(pm) => pm.get_peer_data_center_sync(host_id),
            None => None,
        };
        if let Some(dc) = announced_dc {
            if !dc.trim().is_empty() {
                self.record_peer_dc(host_id, dc);
            }
        }
        // The rack half of the same bridge, off the same already-stored
        // handshake value: recording only the DC would let `peer_topology`
        // pair this peer's remote DC with OUR rack.
        let announced_rack = match &**self.peer_manager.load() {
            Some(pm) => pm.get_peer_rack_sync(host_id),
            None => None,
        };
        if let Some(rack) = announced_rack {
            if !rack.trim().is_empty() {
                self.record_peer_rack(host_id, rack);
            }
        }

        // Track this peer
        {
            // R-C-U: the tracked set is republished whole, so a reader (a mode
            // transition, a peer plan, the DC registry) never takes a lock and
            // never sees a half-updated list.
            self.connected_peers.rcu(|current| {
                let mut next = (**current).clone();
                track_connected_peer(&mut next, host_id, addr, super::MAX_CONNECTED_PEERS);
                next
            });
        }

        // Register this peer's host_id in the raft network factory's node_map so
        // the leader can route raft RPCs to it. Idempotent, and a no-op before
        // cluster formation. Critically this covers an already-committed member
        // that reconnects AFTER the leader restarted: no `JoinNode` fires (it is
        // already a member) and it may be absent from the leader's freshly
        // recovered formation map, so without registering here every raft RPC to
        // it stays "registration pending" forever and the leader churns.
        self.register_peer_in_raft_node_map(host_id);

        // Hold the transition guard across mode-check-and-transition to prevent
        // two simultaneous peer connections from both triggering transition_to_pair.
        let guard_start = std::time::Instant::now();
        let _guard = self.transition_guard.lock();
        let current_mode = **self.mode.load();
        let all_peers = self.connected_peers.load_full();
        let (cql_broadcast, internode_broadcast) =
            if matches!(current_mode, DeploymentMode::Cluster) {
                let pm = self.peer_manager.load();
                let pm = pm.as_ref().as_ref();
                (
                    pm.and_then(|pm| pm.get_peer_cql_broadcast_sync(host_id)),
                    pm.and_then(|pm| pm.get_peer_internode_broadcast_sync(host_id)),
                )
            } else {
                (None, None)
            };
        let plan = peer_plan::plan_peer_connected(PeerConnectPlanInput {
            mode: current_mode,
            host_id,
            addr,
            inbound: false,
            connected_peers_after_track: (*all_peers).clone(),
            committed_cluster_size: self
                .committed_cluster_size
                .load(std::sync::atomic::Ordering::Relaxed),
            join_enqueued: false,
            last_invite_sent: self.recent_reconnect_invites.lock().get(&host_id).copied(),
            now: std::time::Instant::now(),
            cql_broadcast,
            internode_broadcast,
            raft_initialized: self.raft().is_some(),
        });
        self.execute_peer_event_plan(plan, &all_peers, false);

        // Record how long the transition guard was held.
        drop(_guard);
        self.contention_metrics
            .record_guard_hold(guard_start.elapsed());
    }

    fn on_peer_disconnected(&self, peer: PeerId) {
        let (host_id, _addr) = peer;
        tracing::warn!(peer = %host_id, "peer disconnected");

        // Remove from tracked peers
        {
            self.connected_peers.rcu(|current| {
                let mut next = (**current).clone();
                next.retain(|(id, _)| *id != host_id);
                next
            });
        }

        // Hold the transition guard to prevent a disconnect handler from racing
        // with a connect handler during mode transition.
        let _guard = self.transition_guard.lock();
        let current_mode = **self.mode.load();
        match current_mode {
            DeploymentMode::Pair => {
                self.transition_to_degraded();
            }
            DeploymentMode::Cluster => {
                // Check if remaining connected peers can form a quorum.
                // Use committed cluster size (not dynamic connected count)
                // to prevent premature quorum claims after partitions.
                let connected = self.connected_peers.load().len();
                let committed = self
                    .committed_cluster_size
                    .load(std::sync::atomic::Ordering::Relaxed);
                let total = if committed > 0 {
                    committed
                } else {
                    connected + 1
                };
                let quorum = (total / 2) + 1;
                if connected + 1 < quorum {
                    tracing::warn!(
                        connected,
                        committed_size = total,
                        quorum,
                        "quorum lost — transitioning to DegradedCluster"
                    );
                    self.try_transition_mode(DeploymentMode::DegradedCluster);
                    self.write_path
                        .store(Arc::new(crate::write_path::WritePath::unavailable()));
                    // DDL unavailable without quorum
                    self.ddl_path
                        .store(Arc::new(crate::ddl_path::DdlPath::Unavailable));
                }
                // If quorum intact, Raft handles it — no mode change needed.
            }
            _ => {}
        }
    }

    fn on_peer_suspected(&self, peer: PeerId) {
        let (host_id, _addr) = peer;
        tracing::warn!(peer = %host_id, "peer suspected dead (not transitioning)");
        // Three missed heartbeats is the watchdog's evidence that the transport
        // is gone, so a peer it declared dead is no longer a connected peer.
        // Leaving it in the live view made `refuse_promotion_over_a_connected_peer`
        // refuse an operator promotion of the surviving pair member ("still
        // connected") until the lanes failed — nightly smoke run 43549692347.
        // `Topology/Pair.lean` admits `Step.promote1` only while the peer is
        // down, and `on_peer_recovered` re-adds a missing peer. No mode
        // transition: a suspect is not a confirmed outage.
        self.connected_peers.rcu(|current| {
            let mut next = (**current).clone();
            next.retain(|(id, _)| *id != host_id);
            next
        });
    }

    fn on_peer_recovered(&self, peer_id: uuid::Uuid) {
        tracing::info!(%peer_id, "peer recovered — planning invite and hint delivery");

        // A fully failed reconnect removed this peer from the live view. A
        // successful transport recovery must restore the ordinary connect path.
        let missing = !self
            .connected_peers
            .load()
            .iter()
            .any(|(id, _)| *id == peer_id);
        if missing {
            let manager = self.peer_manager.load_full();
            if let Some(addr) = manager
                .as_ref()
                .as_ref()
                .and_then(|pm| pm.peer_socket_addr_sync(peer_id))
            {
                self.on_peer_connected((peer_id, addr));
            }
        }

        let pending_hint_count = self.hint_store.pending_count(peer_id);
        let peer_manager_available = self.peer_manager.load().is_some();
        let plan = peer_plan::plan_peer_recovered(PeerRecoveredPlanInput {
            mode: **self.mode.load(),
            host_id: peer_id,
            pending_hint_count,
            peer_manager_available,
        });
        self.execute_peer_event_plan(plan, &[], false);
    }

    fn on_peer_failed(&self, peer_id: uuid::Uuid) {
        let peer = self
            .connected_peers
            .load()
            .iter()
            .find(|(id, _)| *id == peer_id)
            .copied();
        if let Some(peer) = peer {
            // This changes reachability only. The committed voter/replica scope
            // remains fixed, so a partition cannot lower quorum requirements.
            self.on_peer_disconnected(peer);
        }
    }
}

impl InboundPeerCallback for ModeController {
    fn on_inbound_peer(
        &self,
        peer_id: PeerId,
        cql_broadcast: Option<String>,
        internode_broadcast: Option<String>,
        capabilities: u32,
        data_center: Option<String>,
        rack: Option<String>,
    ) {
        let (host_id, addr) = peer_id;
        if host_id == self.local_host_id {
            tracing::error!(
                peer = %host_id,
                %addr,
                "rejecting inbound self-connection from cluster formation"
            );
            return;
        }
        if !self.admits_peer_after_dissolution(host_id, addr) {
            return;
        }
        let reverse_addr = resolve_inbound_reverse_addr(
            addr,
            self.net_config.bind_addr.port(),
            internode_broadcast.as_deref(),
        );
        tracing::info!(
            peer = %host_id,
            %addr,
            ?cql_broadcast,
            ?internode_broadcast,
            ?data_center,
            ?rack,
            "inbound peer connected"
        );

        // Record the peer's announced data center BEFORE anything can build
        // topology from it. `transition_to_cluster` (cluster.rs) reads
        // `peer_dcs_snapshot()` synchronously, and for an inbound connection
        // this callback is the only place the announcement arrives — the
        // outbound path learns it in `PeerManager::add_peer`. Without this,
        // every peer stays unclassified and `partition_peers_by_dc` treats it
        // as local (the bug): LOCAL_* quorum counting then includes remote-DC
        // replicas and DC-aware placement stamps peers with OUR DC.
        //
        // Must happen before the `transition_guard` is taken below, so a
        // concurrent cluster transition cannot snapshot an empty map.
        if let Some(ref dc) = data_center {
            self.record_peer_dc(host_id, dc.clone());
            // Mirror into PeerManager so system.peers/peers_v2 report the
            // peer's own DC. try_write: this callback cannot await (see
            // `set_peer_data_center_sync`); the controller map above is the
            // authority for placement either way.
            if !dc.trim().is_empty() {
                if let Some(pm) = &**self.peer_manager.load() {
                    pm.set_peer_data_center_sync(host_id, dc.clone());
                }
            }
        }
        // Same recording for the rack half of the announced topology, in the
        // same place and under the same non-empty guard: every producer authors
        // a peer's `NodeInfo` from `peer_topology(.., peer_dcs, peer_racks, ..)`,
        // so recording only the DC would pair a remote DC with OUR rack.
        if let Some(ref rack_name) = rack {
            if !rack_name.trim().is_empty() {
                self.record_peer_rack(host_id, rack_name.clone());
            }
        }

        // Register this peer here too, not only in `on_peer_connected`.
        //
        // Which handler runs is decided by who dialled whom, and that has
        // nothing to do with whether the leader needs to route Raft RPCs to
        // this node. A seed is dialled BY its peers, so a leader that is also a
        // seed sees every one of them inbound and registered none of them.
        //
        // Observed 2026-08-21 rolling the native cluster: node3 restarted
        // first and initialised Raft with `peers=1`, node1 came up nine minutes
        // later and dialled node3 as its seed, and node3 never learned node1's
        // node_id. Every AppendEntries to it returned "registration pending"
        // while node1 sat at "no raft leader elected yet" and the other two
        // held a quorum without it.
        //
        // `trigger_cluster_join` cannot cover this: node1 was already in the
        // recovered ring with unchanged metadata, so it returns early before
        // reaching any registration. Idempotent, and a no-op before formation.
        self.register_peer_in_raft_node_map(host_id);

        // Record the capabilities this peer advertised on the handshake that
        // just landed. Our outbound pool's snapshot was taken when WE dialled
        // it and can predate the peer's restart, so without this a rolling
        // upgrade never unlocks the jsonb DDL gate until the observer itself
        // restarts (t_d853fa2a). An inbound handshake proves the peer runs that
        // build NOW; latest-wins in the peer manager keeps it fail-closed.
        if let Some(pm) = &**self.peer_manager.load() {
            let pm = pm.clone();
            let hid = host_id;
            ferrosa_net::task_pool::TaskPool::current("peer-inbound-capabilities").spawn(
                async move {
                    pm.record_inbound_capabilities(hid, capabilities).await;
                },
            );
        }

        // Store the peer's CQL broadcast address (from handshake) in PeerManager
        // so system.peers can return it instead of the container-internal IP.
        if let Some(ref broadcast) = cql_broadcast {
            if let Some(pm) = &**self.peer_manager.load() {
                let pm = pm.clone();
                let hid = host_id;
                let broadcast = broadcast.clone();
                ferrosa_net::task_pool::TaskPool::current("peer-cql-broadcast").spawn(async move {
                    pm.set_peer_cql_broadcast(hid, broadcast).await;
                });
            }
        }

        // Store the peer's internode broadcast hostname so the outbound
        // on_peer_connected path (which reads it back) and committed membership
        // use the re-resolvable hostname instead of a frozen IP.
        if let Some(ref broadcast) = internode_broadcast {
            if let Some(pm) = &**self.peer_manager.load() {
                let pm = pm.clone();
                let hid = host_id;
                let broadcast = broadcast.clone();
                ferrosa_net::task_pool::TaskPool::current("peer-internode-broadcast").spawn(
                    async move {
                        pm.set_peer_internode_broadcast(hid, broadcast).await;
                    },
                );
            }
        }
        if let Some(pm) = &**self.peer_manager.load() {
            let pm = pm.clone();
            let net_config = self.net_config.clone();
            let local_host_id = self.local_host_id;
            let raft_runtime = self.raft_runtime.get().cloned();
            let data_runtime = self.data_runtime.get().cloned();
            self.spawn_tracked(refresh_outbound_peer_for_inbound(
                pm,
                net_config,
                local_host_id,
                raft_runtime,
                data_runtime,
                host_id,
                reverse_addr,
            ));
        }

        // Track this peer
        {
            self.connected_peers.rcu(|current| {
                let mut next = (**current).clone();
                track_connected_peer(&mut next, host_id, reverse_addr, super::MAX_CONNECTED_PEERS);
                next
            });
        }

        let _guard = self.transition_guard.lock();
        let current_mode = **self.mode.load();
        let all_peers = self.connected_peers.load_full();
        let plan = peer_plan::plan_peer_connected(PeerConnectPlanInput {
            mode: current_mode,
            host_id,
            // The peer's internode address, in every mode. The observed `addr`
            // is the ephemeral source port of its outbound connection, and a
            // pair transition used to rebuild a dial target from it as
            // `addr.ip()` + OUR port -- ourselves, when nodes share a host on
            // distinct ports (t_7c01df7e).
            addr: reverse_addr,
            inbound: true,
            connected_peers_after_track: (*all_peers).clone(),
            committed_cluster_size: self
                .committed_cluster_size
                .load(std::sync::atomic::Ordering::Relaxed),
            join_enqueued: false,
            last_invite_sent: self.recent_reconnect_invites.lock().get(&host_id).copied(),
            now: std::time::Instant::now(),
            cql_broadcast,
            internode_broadcast,
            raft_initialized: self.raft().is_some(),
        });
        self.execute_peer_event_plan(plan, &all_peers, true);

        // A returning secondary re-pairs from its own side, so the mode transition —
        // and the rejoin catch-up it schedules — happens on the node with nothing to
        // send. The primary sees only this connection, and it holds the writes the peer
        // missed, so it schedules the replay here (nightly docker-smoke 2026-12-01).
        self.schedule_pair_catch_up_for_returning_peer(host_id);
    }
}

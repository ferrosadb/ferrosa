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

//! Mode controller — manages runtime transitions between deployment modes.
//!
//! The controller implements [`ferrosa_net::peer::PeerEventListener`] and swaps the active
//! [`WritePath`] and [`ClusterStateHolder`] atomically when the deployment mode
//! changes (standalone → pair → cluster).
//! Responsibility: serialize topology transitions and expose health/readiness
//! that matches the active write and consensus paths.
//! Correctness: explicit cluster-size intent fails closed until the matching
//! standalone, pair, or committed Raft membership is observable; fatal
//! consensus state additionally closes data readiness without disabling native
//! protocol diagnostics.
//! Last revised: 2026-08-27
//! Last changed: Combined declared-topology readiness with bounded consensus
//! supervision and protocol-responsive fail-closed admission.
//!
//! Failover lifecycle:
//!   1. Pair mode active, both nodes connected
//!   2. Peer disconnects → writes become unavailable (degraded)
//!   3. Operator calls `force_promote()` → standalone with direct writes
//!   4. Peer reconnects → auto re-pair, promoted node stays primary
//!   5. Operator can `switchover()` to swap roles

pub mod bootstrap;
pub mod cluster;
pub mod cluster_rejoin;
pub mod data_movement;
pub mod dissolution;
mod invite;
mod membership;
mod operator;
mod pair;
mod peer_events;
mod peer_plan;
mod raft_repair;
mod token;

pub use cluster::bootstrap_silent_failure_counts;
pub use cluster_rejoin::{
    cluster_rejoin_attempts_total, cluster_rejoin_failures_total, CLUSTER_REJOIN_ATTEMPTS_TOTAL,
    CLUSTER_REJOIN_FAILURES_TOTAL,
};

pub use peer_events::{schema_snapshot_pushes_total, SCHEMA_SNAPSHOT_PUSHES_TOTAL};
pub use token::deterministic_tokens_for_node;
#[cfg(test)]
pub(crate) use token::generate_deterministic_token;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::SocketAddr;
#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::Arc;
use std::time::Duration;

/// Maximum tracked connected peers before eviction (prevents unbounded growth).
pub(super) const MAX_CONNECTED_PEERS: usize = 1000;
/// Maximum pending join requests before eviction.
#[allow(dead_code)] // Used in tests; retained for future eviction logic.
pub(super) const MAX_PENDING_JOINS: usize = 100;
/// Maximum seen invite initiators before eviction.
#[allow(dead_code)]
pub(super) const MAX_SEEN_INVITE_INITIATORS: usize = 100;
/// Minimum interval between cluster-mode reconnect invites for the same peer.
pub(super) const CLUSTER_RECONNECT_INVITE_COOLDOWN: Duration = Duration::from_secs(30);

use parking_lot::Mutex;

use arc_swap::ArcSwap;
use uuid::Uuid;

mod cross_dc;
use ferrosa_net::config::NetConfig;
use ferrosa_net::rpc::HandlerRegistry;
use ferrosa_schema::system::peers::{ClusterState, PeerInfo};
use ferrosa_schema::Schema;
use ferrosa_storage::engine::StorageEngine;

use crate::config::ClusterConfig;
use crate::consensus_health::ConsensusHealth;
use crate::ddl_path::DdlPath;
use crate::hints::{HintConfig, HintStore};
use crate::mode::DeploymentMode;
use crate::pair::PairRole;
use crate::raft::{FerrosRaft, RaftGroupId};
use crate::ring::TokenRing;
use crate::state::PairClusterState;
use crate::write_path::WritePath;

// Re-exports used by tests via `use super::*`.
#[cfg(test)]
pub(crate) use crate::error::ClusterError;
#[cfg(test)]
pub(crate) use crate::raft::uuid_to_node_id;
#[cfg(test)]
pub(crate) use ferrosa_net::codec::MsgType;
#[cfg(test)]
pub(crate) use ferrosa_net::peer::{PeerEventListener, PeerManager};
#[cfg(test)]
pub(crate) use ferrosa_net::rpc::InboundPeerCallback;

/// Swappable cluster state — enum dispatch to avoid trait object Sized issues.
pub enum ClusterStateHolder {
    Standalone,
    Pair(PairClusterState),
    Cluster(crate::state::RaftClusterState),
}

impl ClusterState for ClusterStateHolder {
    fn peers(&self) -> Vec<PeerInfo> {
        match self {
            Self::Standalone => vec![],
            Self::Pair(s) => s.peers(),
            Self::Cluster(s) => s.peers(),
        }
    }
}

/// Pair mode context stored across transitions.
pub(super) struct PairContext {
    pub(super) role: Arc<ArcSwap<PairRole>>,
    pub(super) peer_host_id: Uuid,
    #[allow(dead_code)]
    pub(super) peer_addr: SocketAddr,
    /// Data catch-up replayed to this peer after a force-promoted re-pair.
    pub(super) catch_up: Arc<crate::pair::switchover::CatchUpGate>,
}

/// Atomic counters for lock contention measurements.
///
/// Tracks how long the transition guard is held and how many times it
/// was acquired. Useful for diagnosing cluster mode transition latency.
pub struct ContentionMetrics {
    /// Number of times the transition guard was acquired.
    pub transition_guard_acquires: std::sync::atomic::AtomicU64,
    /// Cumulative nanoseconds spent holding the transition guard.
    pub transition_guard_hold_ns: std::sync::atomic::AtomicU64,
}

impl ContentionMetrics {
    pub fn new() -> Self {
        Self {
            transition_guard_acquires: std::sync::atomic::AtomicU64::new(0),
            transition_guard_hold_ns: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Record a transition guard acquisition with the given hold duration.
    pub fn record_guard_hold(&self, duration: std::time::Duration) {
        self.transition_guard_acquires
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.transition_guard_hold_ns.fetch_add(
            duration.as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
    }
}

impl Default for ContentionMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Boot-state consensus gate (2026-10-10 outage hardening).
///
/// The internode RPC listener binds *before* the boot-time object-store work
/// (`validate_object_store_access` / `probe_s3_cas` / `replay_pending_uploads` /
/// `bootstrap_from_s3`), so a node becomes reachable on the internode lane in a
/// bounded time even when the object store is slow or black-holed. This gate is
/// what keeps that reordering from sacrificing correctness: consensus (starting
/// Raft) must not begin until the node holds the state it is required to hold.
///
/// `main` arms the gate ([`ModeController::defer_consensus_until_boot_state`])
/// before the listener binds and opens it
/// ([`ModeController::mark_boot_state_loaded`]) once the object-store boot work
/// has completed. So the ordering the old code enforced by *blocking the
/// listener* — "consensus starts only after the object-store boot work" — is
/// preserved, while *reachability* is decoupled from object-store health.
///
/// Default-**open** (`loaded = true`): a controller that is never armed behaves
/// exactly as before, so unit tests and any non-boot construction are unchanged.
pub(super) struct ConsensusBootGate {
    loaded: AtomicBool,
    /// A transition requested while the gate was closed, re-driven when it opens.
    deferred: Mutex<Option<Vec<(Uuid, SocketAddr)>>>,
}

impl Default for ConsensusBootGate {
    fn default() -> Self {
        Self {
            loaded: AtomicBool::new(true),
            deferred: Mutex::new(None),
        }
    }
}

/// Manages deployment mode transitions at runtime.
///
/// Created at startup with standalone mode. When peers connect/disconnect,
/// transitions the mode and atomically swaps the write path and cluster state.
pub struct ModeController {
    /// Monotonic process-wide consensus health, read synchronously by CQL and
    /// readiness so neither path waits on a failed Raft runtime.
    pub(super) consensus_health: Arc<ConsensusHealth>,
    pub(super) recovery_admission: Arc<crate::raft::quarantine::RecoveryAdmission>,
    pub(super) repair_preparations: Arc<
        parking_lot::Mutex<
            HashMap<RaftGroupId, crate::raft::recovery_session::RepairPreparationState>,
        >,
    >,
    pub(super) repair_preparation_changed: Arc<tokio::sync::Notify>,
    /// Per-follower replication progress, fed by the leader's snapshot pusher
    /// and Raft network; read by readiness and the metrics endpoint.
    pub(super) replication_health: Arc<crate::raft::replication_health::ReplicationHealth>,
    /// Accepted AppendEntries since process start, fed by the Raft append
    /// handler; read by readiness as evidence that the named leader is live.
    pub(super) leader_contact: Arc<crate::raft::leader_contact::LeaderContact>,
    pub(super) mode: Arc<ArcSwap<DeploymentMode>>,
    pub(super) write_path: Arc<ArcSwap<WritePath>>,
    pub(super) cluster_state: Arc<ArcSwap<ClusterStateHolder>>,
    pub(super) storage: Arc<StorageEngine>,
    pub(super) schema: Arc<Schema>,
    pub(super) ddl_path: Arc<ArcSwap<DdlPath>>,
    pub(super) config: Arc<ClusterConfig>,
    pub(super) net_config: Arc<NetConfig>,
    pub(super) local_host_id: Uuid,
    pub(super) peer_manager: ArcSwap<Option<Arc<ferrosa_net::peer::PeerManager>>>,
    pub(super) registry: Arc<HandlerRegistry>,
    /// Stored during pair mode for switchover/promote operations.
    pub(super) pair_context: Mutex<Option<PairContext>>,
    /// Set by force_promote — overrides UUID election on next pair transition.
    pub(super) force_promoted: AtomicBool,
    /// Process-local operator-promotion telemetry. This is not a handshake
    /// authority or a split-brain fence; durable pair generations and explicit
    /// operator fencing govern ownership.
    pub(super) promote_epoch: std::sync::atomic::AtomicU64,
    /// Handle to this controller for components it OWNS and that must call back
    /// into it — the DDL path's cross-DC relay. A weak handle because the
    /// controller owns those components: a strong reference would be a cycle.
    /// Set once at construction, from the `Arc<Self>` the constructor makes.
    pub(super) self_weak: std::sync::OnceLock<std::sync::Weak<ModeController>>,
    /// All connected peers, tracked across mode transitions.
    /// Published whole on every change (`arc-swap`), like [`Self::ring`] and
    /// [`Self::mode`]: every reader wants the entire list (a mode transition, a
    /// peer plan, the DC registry), and each of those was cloning it out from
    /// under a mutex — a lock plus an allocation on paths that run per relayed
    /// operation. Readers take an atomic load; writers republish via R-C-U.
    pub(super) connected_peers: Arc<ArcSwap<Vec<(Uuid, SocketAddr)>>>,
    /// Whether this node's cluster was dissolved into a pair (t_47bbeb66).
    /// Loaded from the durable marker at construction and set by the
    /// downgrade; while not `None`, Raft never starts and only the pair
    /// partner is admitted as a peer.
    pub(super) dissolution: ArcSwap<dissolution::DissolutionState>,
    /// Test override for how the downgrade reaches its named peer. `None`
    /// uses the internode connection ([`dissolution::NetPairDissolveTransport`]).
    pub(super) pair_dissolve_transport:
        ArcSwap<Option<Arc<dyn dissolution::PairDissolveTransport>>>,
    /// Per-DC Raft groups, set asynchronously after cluster transition
    /// completes. Multi-DC deployments populate one entry per DC; single-DC
    /// (the default) populates a single entry under
    /// [`RaftGroupId::default_dc`]. Replaces the prior single
    /// `raft_instance` field — see ADR-015.
    pub(super) raft_groups: Arc<ArcSwap<HashMap<RaftGroupId, Arc<FerrosRaft>>>>,
    pub(super) physical_raft_workers: Arc<crate::raft::physical_apply::PhysicalRaftWorkers>,
    pub(super) raft_retirement_operation: tokio::sync::Mutex<()>,
    /// Known DC for each connected peer. Populated by
    /// [`Self::record_peer_dc`] when a peer announces its DC during the
    /// connection handshake. Used by `transition_to_cluster` to filter
    /// Raft voters down to the local DC (W6.3).
    ///
    /// Peers absent from this map default to the local DC — this
    /// preserves single-DC behavior unchanged.
    /// Published as one immutable map per change (`arc-swap`), like
    /// [`Self::ring`] and [`Self::raft_groups`] above: the peers surface reads
    /// this PER ROW when it authors `system.peers`/`system.local`, so a lock
    /// here serialises every CQL reader against every handshake, and a snapshot
    /// taken under the lock deep-copies the whole map. Readers take an atomic
    /// load instead; a recording (rare, once per handshake) publishes a new map
    /// by R-C-U so concurrent announcements cannot lose each other.
    pub(super) peer_dcs: Arc<ArcSwap<HashMap<Uuid, String>>>,
    /// Known rack for each connected peer. Exact mirror of [`Self::peer_dcs`]:
    /// populated by [`Self::record_peer_rack`] from the same handshake that
    /// announces the peer's DC, and read by every producer that authors a
    /// peer's `NodeInfo` (`transition_to_cluster`'s ring build + seed join,
    /// `handle_join_request`).
    ///
    /// It exists on the controller (not only in `PeerManager`) for the same
    /// reason `peer_dcs` does: the producers run synchronously / inside an
    /// owned `async move` block and must not reach through the
    /// `ArcSwap<Option<PeerManager>>` guard, and a single in-scope map is what
    /// keeps the ring entry and the voter classification from disagreeing.
    ///
    /// Peers absent from this map default to the local rack — this preserves
    /// single-DC, single-rack behavior unchanged, including for a peer still on
    /// a version that announces no topology.
    /// Same publication model as [`Self::peer_dcs`] and for the same reason:
    /// read per row by the peers surface, written once per handshake.
    pub(super) peer_racks: Arc<ArcSwap<HashMap<Uuid, String>>>,
    /// Persistent hint store — holds mutations destined for temporarily
    /// unreachable replicas.  Shared with `ClusterCoordinator`.
    pub(super) hint_store: Arc<HintStore>,
    /// Hint delivery configuration — batch size, interval, etc.
    pub(super) hint_config: HintConfig,
    /// Peers with a hint delivery running now. Shared by recovery-triggered
    /// delivery and the periodic sweep so one peer is never drained twice at
    /// once (two drains would replay the same hints and race `cleanup`).
    pub(super) hint_deliveries_in_flight: Arc<Mutex<std::collections::HashSet<Uuid>>>,
    /// Set of host IDs approved to join the cluster.
    ///
    /// Mirrors `RaftState.approved_nodes` for synchronous access in join checks.
    /// Updated when `ApproveNode` commands are committed.
    pub(super) approved_nodes: Mutex<BTreeSet<Uuid>>,
    /// Live token ring, set when transitioning to cluster mode.
    /// `None` in standalone and pair modes.
    pub(super) ring: Arc<ArcSwap<Option<Arc<TokenRing>>>>,
    /// Peers whose join has been triggered via `handle_join_request`.
    ///
    /// Tracked so that the same peer is not re-admitted on reconnect and
    /// for testability (unit tests can inspect pending joins without
    /// requiring a full Raft cluster).
    pub(super) pending_joins: Arc<Mutex<Vec<Uuid>>>,
    /// Serializes guarded data-owner admission across distinct joining hosts.
    pub(super) membership_admission: Arc<tokio::sync::Mutex<()>>,
    pub(super) membership_bootstrap: Arc<std::sync::atomic::AtomicBool>,
    /// Serializes mode transitions. Held across the check-and-transition
    /// window to prevent concurrent `on_peer_connected` calls from both
    /// triggering `transition_to_pair` when two peers arrive simultaneously.
    pub(super) transition_guard: Mutex<()>,
    /// Set, once, before this node attempts to initialise its DC's Raft group late
    /// (CL-76). An `AtomicBool` claimed by CAS, not a mutex: the attempt is made from
    /// a peer event, and a lock there would serialise connection handling for a flag
    /// written a handful of times per process. `Arc` so the spawned initialise can
    /// release the claim if it fails.
    pub(super) seed_initialisation_claimed: Arc<std::sync::atomic::AtomicBool>,
    /// Tests only: drop the one-shot proposals of this node's own ring admission,
    /// as a leadership change between the check and the write does (CL-78).
    #[cfg(test)]
    pub(super) lose_own_admission: Arc<std::sync::atomic::AtomicBool>,
    /// Formation epoch — incremented each time we enter Forming state.
    /// Used to reject stale ClusterInvite messages from previous formation attempts.
    pub(super) formation_epoch: std::sync::atomic::AtomicU64,
    /// Initiators already seen in this formation epoch. Deduplicates invites.
    pub(super) seen_invite_initiators: Mutex<BTreeSet<Uuid>>,
    /// Last time this node sent a cluster-mode reconnect invite to a peer.
    /// Prevents duplicate inbound/outbound reconnect callbacks from swapping
    /// lanes and destabilising Raft while still allowing a recreated peer to
    /// receive a fresh invite after startup.
    /// Shared so a failed delivery can hand its reservation back from the
    /// spawned send task, which outlives the `&self` that started it.
    pub(super) recent_reconnect_invites: Arc<Mutex<BTreeMap<Uuid, std::time::Instant>>>,
    /// Last time this node attempted to OPEN a connection to a peer discovered
    /// in an inbound `ClusterInvite`. Without this, a discovered peer that can
    /// never be reached (e.g. a stale host_id whose address resolves to a dead
    /// listener) is re-dialed on every invite round; with the invite
    /// re-broadcast loop that is a self-amplifying connection storm that
    /// exhausts the local ephemeral port range (`Can't assign requested
    /// address`) and wedges all outbound networking. Gated by the same
    /// `CLUSTER_RECONNECT_INVITE_COOLDOWN` as delivery so a vanished peer is
    /// retried at most once per cooldown instead of unboundedly.
    pub(super) recent_invite_connects: Mutex<BTreeMap<Uuid, std::time::Instant>>,
    /// The address each formation path last chose to dial for a peer (the
    /// invite handler, the pair reverse dial, the pair -> cluster reverse
    /// dials). Every one goes through [`Self::admit_dial_target`], which is
    /// where a dial to our own address on another peer's behalf is refused
    /// (t_7c01df7e). Bounded by `MAX_CONNECTED_PEERS`.
    pub(super) dial_targets: Mutex<BTreeMap<Uuid, SocketAddr>>,
    /// Tracks all spawned background tasks. Replaces fire-and-forget spawns
    /// so panics are detected and tasks can be cancelled on shutdown.
    pub(super) background_tasks: Mutex<tokio::task::JoinSet<()>>,
    /// Cancellation token — cancelled during shutdown to signal all background
    /// tasks to stop. Passed to spawned tasks that should respect graceful shutdown.
    pub(super) cancel: tokio_util::sync::CancellationToken,
    /// Committed cluster size — set when transitioning to Cluster mode.
    /// Used for quorum calculations instead of the dynamic connected count
    /// to prevent false quorum restoration after network partitions.
    pub(super) committed_cluster_size: AtomicUsize,
    /// Receiver for DDL operations queued during Forming state.
    pub(super) ddl_queue_rx: Arc<
        parking_lot::Mutex<Option<tokio::sync::mpsc::Receiver<crate::pair::ddl::DdlOperation>>>,
    >,
    /// Contention metrics for the transition guard.
    pub contention_metrics: Arc<ContentionMetrics>,
    /// Dedicated Raft runtime for openraft tasks.
    pub(super) raft_runtime: std::sync::OnceLock<Arc<tokio::runtime::Runtime>>,
    /// Dedicated Data runtime for internode IO.
    pub(super) data_runtime: std::sync::OnceLock<Arc<tokio::runtime::Runtime>>,
    /// The raft network factory's shared `node_id → host_id` map, captured at
    /// cluster formation. `on_peer_connected` registers a (re)connecting peer's
    /// host_id here so the leader can route raft RPCs to it — closing the gap
    /// where a peer that is already a committed member reconnects after the
    /// leader restarted (no `JoinNode`, so the leader would otherwise never learn
    /// its host_id → "registration pending" forever). Empty until formation.
    pub(super) raft_node_map: arc_swap::ArcSwapOption<std::sync::RwLock<HashMap<u64, uuid::Uuid>>>,
    /// Host IDs learned on a connection BEFORE [`Self::raft_node_map`] was
    /// published (it appears at `transition_to_cluster`, i.e. at formation).
    ///
    /// A seed dial can land seconds before formation — in the 2026-10-15 wedge
    /// node2 connected 5.3 s early and never reconnected — so a registration
    /// arriving while the map is `None` must be RETAINED, not dropped.
    /// [`Self::publish_raft_node_map`] drains this set into the map the moment it
    /// lands. Discarding it is what stranded node2: every raft RPC to it stayed
    /// `UnresolvedRaftTarget` → `Unreachable`, so the node could never form.
    pub(super) pending_raft_node_registrations: Mutex<std::collections::HashSet<uuid::Uuid>>,
    /// Shared slot publishing this node's live `AccordState` to the session
    /// layer. Empty in standalone/pair; filled in `transition_to_cluster` with
    /// the SAME state the node's `AccordHandler` serves, so the transaction
    /// committer can cast the coordinator's own PreAccept vote locally (a node
    /// is never in its own peer map). Read by `SessionCore` via
    /// [`Self::accord_state_slot`].
    pub(super) accord_state_slot: crate::accord::AccordStateSlot,
    /// The node's shared hybrid logical clock — the same `Arc` the CQL layer's
    /// transaction committer mints `t0` from. Set once at startup via
    /// [`Self::set_accord_clock`] and handed to the node's `AccordStateMachine`
    /// at formation so the replica advances it past every execution timestamp it
    /// witnesses (write-side monotonicity for strict-serializable list appends,
    /// t_813caf39). Empty until set.
    pub(super) accord_clock: std::sync::OnceLock<Arc<ferrosa_common::accord::HybridLogicalClock>>,
    /// Boot-state consensus gate — consensus must not start until the node's
    /// required state is loaded. See [`ConsensusBootGate`]. Default-open.
    pub(super) consensus_boot_gate: ConsensusBootGate,
}

/// Handles returned from ModeController::new() for wiring into SharedState.
pub struct ModeControllerHandles {
    pub write_path: Arc<ArcSwap<WritePath>>,
    pub cluster_state: Arc<ArcSwap<ClusterStateHolder>>,
    pub ddl_path: Arc<ArcSwap<DdlPath>>,
}

pub(super) fn declared_topology_is_ready(
    expected_cluster_size: usize,
    mode: DeploymentMode,
    role: Option<PairRole>,
    has_raft_leader: bool,
    committed_voters: usize,
) -> bool {
    match expected_cluster_size {
        0 => match mode {
            DeploymentMode::Standalone => true,
            DeploymentMode::Pair => role.is_some(),
            DeploymentMode::Forming => false,
            DeploymentMode::Cluster => true,
            DeploymentMode::DegradedPair | DeploymentMode::DegradedCluster => true,
        },
        1 => mode == DeploymentMode::Standalone,
        2 => matches!(mode, DeploymentMode::Pair | DeploymentMode::DegradedPair) && role.is_some(),
        expected => {
            mode == DeploymentMode::Cluster && has_raft_leader && committed_voters >= expected
        }
    }
}

impl ModeController {
    /// Create a new ModeController in standalone mode.
    pub fn new(
        config: Arc<ClusterConfig>,
        net_config: Arc<NetConfig>,
        local_host_id: Uuid,
        storage: Arc<StorageEngine>,
        schema: Arc<Schema>,
        registry: Arc<HandlerRegistry>,
    ) -> (Arc<Self>, ModeControllerHandles) {
        let write_path = Arc::new(ArcSwap::from_pointee(WritePath::direct(storage.clone())));
        let cluster_state = Arc::new(ArcSwap::from_pointee(ClusterStateHolder::Standalone));
        let ddl_path = Arc::new(ArcSwap::from_pointee(DdlPath::Direct {
            schema: schema.clone(),
            engine: storage.clone(),
        }));

        match crate::pair::authority::PairAuthority::read(storage.data_dir(), local_host_id) {
            Ok(Some(_record)) => {
                write_path.store(Arc::new(WritePath::Unavailable));
                ddl_path.store(Arc::new(DdlPath::Unavailable));
            }
            Err(error) => {
                tracing::error!(%error, "pair authority recovery failed; writes fenced");
                write_path.store(Arc::new(WritePath::Unavailable));
                ddl_path.store(Arc::new(DdlPath::Unavailable));
            }
            _ => {}
        }

        // Build a HintConfig from ClusterConfig, then initialise the store.
        // If the hint store fails to initialise (e.g. bad directory permissions)
        // we log the error and continue — the worst outcome is missing hints, not
        // a crash at startup.
        let hint_config = HintConfig {
            dir: config.hinted_handoff_dir.clone(),
            max_per_peer_mb: config.hinted_handoff_max_mb,
            ..HintConfig::default()
        };
        let hint_store = match HintStore::new(hint_config.clone()) {
            Ok(hs) => Arc::new(hs),
            Err(e) => {
                tracing::error!("hint store initialisation failed: {e} — hinted handoff disabled");
                Arc::new(
                    HintStore::new(HintConfig {
                        dir: std::env::temp_dir().join("ferrosa_hints_fallback"),
                        ..HintConfig::default()
                    })
                    .unwrap_or_else(|_| {
                        // If even the fallback fails, create a store in a temp dir.
                        HintStore::new(HintConfig::default()).expect("fallback hint store failed")
                    }),
                )
            }
        };

        // What this node IS, before anything tells it what it looks like.
        //
        // Mode used to start unconditionally at Standalone and climb from peer
        // connections, so a node that had been a committed cluster member
        // forgot on restart and re-derived its shape from whoever reconnected
        // first. For a node whose only seed is one peer that is Pair -- while
        // the leader still counts it as a member and keeps sending it
        // AppendEntries. Observed on node1, 2026-08-20.
        //
        // Raft membership on disk outranks a peer count, so a returning member
        // starts DegradedCluster and can only recover to Cluster. The planner
        // already handles that state: it emits RestoreClusterMode once the
        // committed quorum is reached.
        // Only ask the filesystem when the config says where to look.
        //
        // Falling back to the compiled-in `/var/lib/ferrosa` here would make a
        // controller's initial mode -- and so whether it serves queries --
        // depend on ambient host state instead of its configuration. A node
        // that genuinely keeps Raft state there sets `raft_data_dir` or
        // `FERROSA_DATA_DIR`; anything else is an unconfigured controller,
        // which in practice means a test.
        let dissolution_state = match super::controller::cluster::configured_raft_dir(&config) {
            Some(raft_dir) => dissolution::read_dissolution(&raft_dir),
            None => dissolution::DissolutionState::None,
        };
        let initial_mode = match super::controller::cluster::configured_raft_dir(&config) {
            // A dissolved cluster outranks the cluster-member marker: the node
            // is half of a pair now, never a returning member (t_47bbeb66).
            Some(_)
                if matches!(
                    dissolution_state,
                    dissolution::DissolutionState::Unreadable(_)
                ) =>
            {
                tracing::error!(reason = ?dissolution_state.raft_refusal(), "dissolution retirement is incomplete; refusing local write ownership");
                DeploymentMode::DegradedCluster
            }
            Some(_) if dissolution_state != dissolution::DissolutionState::None => {
                tracing::warn!(
                    reason = ?dissolution_state.raft_refusal(),
                    "this node's cluster was dissolved into a pair; starting Standalone, \
                     Raft disabled, only the pair partner admitted"
                );
                DeploymentMode::Standalone
            }
            Some(raft_dir) => {
                DeploymentMode::initial_for_restart(DeploymentMode::was_cluster_member(&raft_dir))
            }
            None => {
                tracing::debug!(
                    "no raft_data_dir or FERROSA_DATA_DIR configured; not reading a \
                     cluster-member marker from the default location"
                );
                DeploymentMode::Standalone
            }
        };
        if initial_mode != DeploymentMode::Standalone {
            tracing::info!(
                mode = %initial_mode,
                "this node has been a cluster member; rejoining rather than forming"
            );
        }

        // The controller's mode cell IS the schema's mode cell (T-300): the
        // jsonb DDL gate reads it at every entry and apply, so it can never
        // lag a transition the controller has made.
        schema.set_deployment_mode(initial_mode);
        let consensus_health = Arc::new(ConsensusHealth::new());
        if matches!(
            dissolution_state,
            dissolution::DissolutionState::Unreadable(_)
        ) {
            consensus_health.fail(
                "raft_retirement_incomplete",
                format_args!("{:?}", dissolution_state.raft_refusal()),
            );
        }
        let controller = Arc::new(Self {
            self_weak: std::sync::OnceLock::new(),
            consensus_health,
            recovery_admission: Arc::new(crate::raft::quarantine::RecoveryAdmission::new()),
            repair_preparations: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            repair_preparation_changed: Arc::new(tokio::sync::Notify::new()),
            replication_health: Arc::new(crate::raft::replication_health::ReplicationHealth::new()),
            leader_contact: Arc::new(crate::raft::leader_contact::LeaderContact::new()),
            mode: schema.deployment_mode_handle(),
            write_path: write_path.clone(),
            cluster_state: cluster_state.clone(),
            storage,
            schema,
            ddl_path: ddl_path.clone(),
            config,
            net_config,
            local_host_id,
            peer_manager: ArcSwap::from_pointee(None),
            registry,
            pair_context: Mutex::new(None),
            force_promoted: AtomicBool::new(false),
            promote_epoch: std::sync::atomic::AtomicU64::new(0),
            connected_peers: Arc::new(ArcSwap::from_pointee(Vec::new())),
            dissolution: ArcSwap::from_pointee(dissolution_state),
            pair_dissolve_transport: ArcSwap::from_pointee(None),
            raft_groups: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            physical_raft_workers: Arc::new(
                crate::raft::physical_apply::PhysicalRaftWorkers::default(),
            ),
            raft_retirement_operation: tokio::sync::Mutex::new(()),
            peer_dcs: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            peer_racks: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            hint_store,
            hint_config,
            hint_deliveries_in_flight: Arc::new(Mutex::new(std::collections::HashSet::new())),
            approved_nodes: Mutex::new(BTreeSet::new()),
            ring: Arc::new(ArcSwap::from_pointee(None)),
            pending_joins: Arc::new(Mutex::new(Vec::new())),
            membership_admission: Arc::new(tokio::sync::Mutex::new(())),
            membership_bootstrap: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            transition_guard: Mutex::new(()),
            seed_initialisation_claimed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            lose_own_admission: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            formation_epoch: std::sync::atomic::AtomicU64::new(0),
            seen_invite_initiators: Mutex::new(BTreeSet::new()),
            recent_reconnect_invites: Arc::new(Mutex::new(BTreeMap::new())),
            recent_invite_connects: Mutex::new(BTreeMap::new()),
            dial_targets: Mutex::new(BTreeMap::new()),
            background_tasks: Mutex::new(tokio::task::JoinSet::new()),
            cancel: tokio_util::sync::CancellationToken::new(),
            committed_cluster_size: AtomicUsize::new(0),
            ddl_queue_rx: Arc::new(parking_lot::Mutex::new(None)),
            contention_metrics: Arc::new(ContentionMetrics::new()),
            raft_runtime: std::sync::OnceLock::new(),
            data_runtime: std::sync::OnceLock::new(),
            raft_node_map: arc_swap::ArcSwapOption::empty(),
            pending_raft_node_registrations: Mutex::new(std::collections::HashSet::new()),
            accord_state_slot: crate::accord::empty_accord_state_slot(),
            accord_clock: std::sync::OnceLock::new(),
            consensus_boot_gate: ConsensusBootGate::default(),
        });

        let handles = ModeControllerHandles {
            write_path,
            cluster_state,
            ddl_path,
        };

        // Published at construction, before anything can ask for it, so a
        // component built later (the DDL path's cross-DC relay) always finds it.
        let _ = controller.self_weak.set(Arc::downgrade(&controller));

        (controller, handles)
    }

    /// The shared slot that publishes this node's live `AccordState` once the
    /// cluster forms. The session layer clones this into `SessionCore` so its
    /// transaction committer can vote the coordinator's own PreAccept locally.
    /// Empty until `transition_to_cluster` fills it (standalone/pair return an
    /// empty slot, and the committer then uses remote-only votes).
    pub fn accord_state_slot(&self) -> crate::accord::AccordStateSlot {
        self.accord_state_slot.clone()
    }

    /// Register the node's shared [`HybridLogicalClock`](ferrosa_common::accord::HybridLogicalClock)
    /// — the same `Arc` the CQL transaction committer mints `t0` from — so the
    /// state machine built at formation advances it past every witnessed
    /// execution timestamp (t_813caf39). Called once at startup, before
    /// formation. Idempotent: a second set is ignored (the clock is process-wide).
    pub fn set_accord_clock(&self, clock: Arc<ferrosa_common::accord::HybridLogicalClock>) {
        let _ = self.accord_clock.set(clock);
    }

    /// The node's shared HLC, if registered ([`Self::set_accord_clock`]).
    pub(super) fn accord_clock(&self) -> Option<Arc<ferrosa_common::accord::HybridLogicalClock>> {
        self.accord_clock.get().cloned()
    }

    /// Register a (re)connecting peer's `host_id` in the raft network factory's
    /// shared node_map so the leader can resolve it and route raft RPCs to it.
    ///
    /// Idempotent (`HashMap` insert). Before the map is published the host_id is
    /// retained in [`Self::pending_raft_node_registrations`] and applied by
    /// [`Self::publish_raft_node_map`], because a peer can connect seconds before
    /// formation and never reconnect. This is what lets an already-committed
    /// member that reconnects *after the leader restarted* become raft-routable
    /// again: such a reconnect triggers no `JoinNode`, so the leader's join-time
    /// registration never fires and — without this — the peer stays
    /// "registration pending" forever, wedging replication.
    pub(super) fn register_peer_in_raft_node_map(&self, host_id: uuid::Uuid) {
        match self.raft_node_map.load_full() {
            Some(map) => Self::insert_raft_node(&map, host_id),
            None => {
                // Formation has not published the map yet. Retain the
                // registration: dropping it here is the defect that stranded a
                // peer which connected before formation and never came back.
                self.pending_raft_node_registrations.lock().insert(host_id);
            }
        }
    }

    /// Publish the raft network factory's `node_id → host_id` map at cluster
    /// formation, applying every registration that arrived while it did not exist.
    ///
    /// Replaces a bare `raft_node_map.store(..)`: the map must be complete with
    /// respect to the peers this node actually holds a connection to, otherwise a
    /// peer that connected before formation (and never reconnects) is absent from
    /// the map the Raft network resolves against, and every RPC to it is
    /// `UnresolvedRaftTarget`.
    pub(super) fn publish_raft_node_map(
        &self,
        map: Arc<std::sync::RwLock<HashMap<u64, uuid::Uuid>>>,
    ) {
        // Seed from the live connected set: the map must cover every peer this
        // node is connected to, not only the snapshot formation was handed.
        for (host_id, _addr) in self.connected_peers.load().iter() {
            Self::insert_raft_node(&map, *host_id);
        }
        let pending: Vec<uuid::Uuid> = self
            .pending_raft_node_registrations
            .lock()
            .drain()
            .collect();
        for host_id in pending {
            Self::insert_raft_node(&map, host_id);
        }
        self.raft_node_map.store(Some(map));
    }

    /// Insert one `node_id → host_id` pair into the shared raft node_map.
    fn insert_raft_node(
        map: &Arc<std::sync::RwLock<HashMap<u64, uuid::Uuid>>>,
        host_id: uuid::Uuid,
    ) {
        map.write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(crate::raft::uuid_to_node_id(host_id), host_id);
    }

    /// Test-only snapshot of the raft node_map contents (`None` before formation).
    #[cfg(test)]
    pub(super) fn raft_node_map_snapshot(&self) -> Option<HashMap<u64, uuid::Uuid>> {
        self.raft_node_map
            .load_full()
            .map(|m| m.read().unwrap_or_else(|e| e.into_inner()).clone())
    }

    /// Create a standalone-mode `ModeController` for unit tests.
    ///
    /// No networking, no handlers — only mode/role queries (e.g. `is_cql_ready()`)
    /// work.  All other fields are initialised to harmless defaults.
    pub fn standalone_for_test(schema: Arc<Schema>, engine: Arc<StorageEngine>) -> Arc<Self> {
        let write_path = Arc::new(ArcSwap::from_pointee(WritePath::direct(engine.clone())));
        let cluster_state = Arc::new(ArcSwap::from_pointee(ClusterStateHolder::Standalone));
        let ddl_path = Arc::new(ArcSwap::from_pointee(DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        }));
        let hint_config = HintConfig::default();
        let hint_store = Arc::new(HintStore::new(hint_config.clone()).expect("test hint store"));

        Arc::new(Self {
            self_weak: std::sync::OnceLock::new(),
            consensus_health: Arc::new(ConsensusHealth::new()),
            recovery_admission: Arc::new(crate::raft::quarantine::RecoveryAdmission::new()),
            repair_preparations: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            repair_preparation_changed: Arc::new(tokio::sync::Notify::new()),
            replication_health: Arc::new(crate::raft::replication_health::ReplicationHealth::new()),
            leader_contact: Arc::new(crate::raft::leader_contact::LeaderContact::new()),
            mode: {
                schema.set_deployment_mode(DeploymentMode::Standalone);
                schema.deployment_mode_handle()
            },
            write_path,
            cluster_state,
            storage: engine,
            schema,
            ddl_path,
            config: Arc::new(ClusterConfig::default()),
            net_config: Arc::new(NetConfig::default()),
            local_host_id: Uuid::new_v4(),
            peer_manager: ArcSwap::from_pointee(None),
            registry: Arc::new(HandlerRegistry::new()),
            pair_context: Mutex::new(None),
            force_promoted: AtomicBool::new(false),
            promote_epoch: std::sync::atomic::AtomicU64::new(0),
            connected_peers: Arc::new(ArcSwap::from_pointee(Vec::new())),
            dissolution: ArcSwap::from_pointee(dissolution::DissolutionState::None),
            pair_dissolve_transport: ArcSwap::from_pointee(None),
            raft_groups: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            physical_raft_workers: Arc::new(
                crate::raft::physical_apply::PhysicalRaftWorkers::default(),
            ),
            raft_retirement_operation: tokio::sync::Mutex::new(()),
            peer_dcs: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            peer_racks: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            hint_store,
            hint_config,
            hint_deliveries_in_flight: Arc::new(Mutex::new(std::collections::HashSet::new())),
            approved_nodes: Mutex::new(BTreeSet::new()),
            ring: Arc::new(ArcSwap::from_pointee(None)),
            pending_joins: Arc::new(Mutex::new(Vec::new())),
            membership_admission: Arc::new(tokio::sync::Mutex::new(())),
            membership_bootstrap: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            transition_guard: Mutex::new(()),
            seed_initialisation_claimed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            lose_own_admission: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            formation_epoch: std::sync::atomic::AtomicU64::new(0),
            seen_invite_initiators: Mutex::new(BTreeSet::new()),
            recent_reconnect_invites: Arc::new(Mutex::new(BTreeMap::new())),
            recent_invite_connects: Mutex::new(BTreeMap::new()),
            dial_targets: Mutex::new(BTreeMap::new()),
            background_tasks: Mutex::new(tokio::task::JoinSet::new()),
            cancel: tokio_util::sync::CancellationToken::new(),
            committed_cluster_size: AtomicUsize::new(0),
            ddl_queue_rx: Arc::new(parking_lot::Mutex::new(None)),
            contention_metrics: Arc::new(ContentionMetrics::new()),
            raft_runtime: std::sync::OnceLock::new(),
            data_runtime: std::sync::OnceLock::new(),
            raft_node_map: arc_swap::ArcSwapOption::empty(),
            pending_raft_node_registrations: Mutex::new(std::collections::HashSet::new()),
            accord_state_slot: crate::accord::empty_accord_state_slot(),
            accord_clock: std::sync::OnceLock::new(),
            consensus_boot_gate: ConsensusBootGate::default(),
        })
    }

    /// Create a pair-secondary `ModeController` for unit tests.
    ///
    /// Like `standalone_for_test`, but the mode is `Pair` and the role is
    /// `Secondary`, so `is_cql_ready()` returns `false`.  Useful for testing
    /// CQL connection rejection on secondary nodes.
    pub fn pair_secondary_for_test(schema: Arc<Schema>, engine: Arc<StorageEngine>) -> Arc<Self> {
        let write_path = Arc::new(ArcSwap::from_pointee(WritePath::direct(engine.clone())));
        let cluster_state = Arc::new(ArcSwap::from_pointee(ClusterStateHolder::Standalone));
        let ddl_path = Arc::new(ArcSwap::from_pointee(DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        }));
        let hint_config = HintConfig::default();
        let hint_store = Arc::new(HintStore::new(hint_config.clone()).expect("test hint store"));

        let role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
        let pair_ctx = PairContext {
            role,
            peer_host_id: Uuid::new_v4(),
            peer_addr: "127.0.0.1:7000".parse().unwrap(),
            catch_up: Arc::default(),
        };

        Arc::new(Self {
            self_weak: std::sync::OnceLock::new(),
            consensus_health: Arc::new(ConsensusHealth::new()),
            recovery_admission: Arc::new(crate::raft::quarantine::RecoveryAdmission::new()),
            repair_preparations: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            repair_preparation_changed: Arc::new(tokio::sync::Notify::new()),
            replication_health: Arc::new(crate::raft::replication_health::ReplicationHealth::new()),
            leader_contact: Arc::new(crate::raft::leader_contact::LeaderContact::new()),
            mode: {
                schema.set_deployment_mode(DeploymentMode::Pair);
                schema.deployment_mode_handle()
            },
            write_path,
            cluster_state,
            storage: engine,
            schema,
            ddl_path,
            config: Arc::new(ClusterConfig::default()),
            net_config: Arc::new(NetConfig::default()),
            local_host_id: Uuid::new_v4(),
            peer_manager: ArcSwap::from_pointee(None),
            registry: Arc::new(HandlerRegistry::new()),
            pair_context: Mutex::new(Some(pair_ctx)),
            force_promoted: AtomicBool::new(false),
            promote_epoch: std::sync::atomic::AtomicU64::new(0),
            connected_peers: Arc::new(ArcSwap::from_pointee(Vec::new())),
            dissolution: ArcSwap::from_pointee(dissolution::DissolutionState::None),
            pair_dissolve_transport: ArcSwap::from_pointee(None),
            raft_groups: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            physical_raft_workers: Arc::new(
                crate::raft::physical_apply::PhysicalRaftWorkers::default(),
            ),
            raft_retirement_operation: tokio::sync::Mutex::new(()),
            peer_dcs: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            peer_racks: Arc::new(ArcSwap::from_pointee(HashMap::new())),
            hint_store,
            hint_config,
            hint_deliveries_in_flight: Arc::new(Mutex::new(std::collections::HashSet::new())),
            approved_nodes: Mutex::new(BTreeSet::new()),
            ring: Arc::new(ArcSwap::from_pointee(None)),
            pending_joins: Arc::new(Mutex::new(Vec::new())),
            membership_admission: Arc::new(tokio::sync::Mutex::new(())),
            membership_bootstrap: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            transition_guard: Mutex::new(()),
            seed_initialisation_claimed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            lose_own_admission: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            formation_epoch: std::sync::atomic::AtomicU64::new(0),
            seen_invite_initiators: Mutex::new(BTreeSet::new()),
            recent_reconnect_invites: Arc::new(Mutex::new(BTreeMap::new())),
            recent_invite_connects: Mutex::new(BTreeMap::new()),
            dial_targets: Mutex::new(BTreeMap::new()),
            background_tasks: Mutex::new(tokio::task::JoinSet::new()),
            cancel: tokio_util::sync::CancellationToken::new(),
            committed_cluster_size: AtomicUsize::new(0),
            ddl_queue_rx: Arc::new(parking_lot::Mutex::new(None)),
            contention_metrics: Arc::new(ContentionMetrics::new()),
            raft_runtime: std::sync::OnceLock::new(),
            data_runtime: std::sync::OnceLock::new(),
            raft_node_map: arc_swap::ArcSwapOption::empty(),
            pending_raft_node_registrations: Mutex::new(std::collections::HashSet::new()),
            accord_state_slot: crate::accord::empty_accord_state_slot(),
            accord_clock: std::sync::OnceLock::new(),
            consensus_boot_gate: ConsensusBootGate::default(),
        })
    }

    /// Set the peer manager reference. Must be called after PeerManager is created.
    ///
    /// Also registers the `ClusterInviteHandler` so this node can process
    /// incoming `ClusterInvite` messages and connect to discovered peers.
    /// Read access to the registered `PeerManager`, if any.
    ///
    /// Returns `None` until `set_peer_manager` has been called — typically
    /// during early bootstrap before networking comes up. Used by the
    /// `/admin/membership-snapshot` endpoint (Sprint 2 W2.3).
    /// The relay a component this controller owns uses to reach the other DCs.
    ///
    /// `None` while the controller is not (yet) behind an `Arc` — every literal
    /// constructor publishes it immediately, so this is only None on paths that
    /// never relay (single-node and pair modes, where there is no other DC).
    pub fn relay_handle(&self) -> Option<Arc<dyn crate::ddl_path::DdlRelay>> {
        let controller = self.self_weak.get()?.upgrade()?;
        Some(controller as Arc<dyn crate::ddl_path::DdlRelay>)
    }

    pub fn peer_manager_arc(&self) -> Option<Arc<ferrosa_net::peer::PeerManager>> {
        self.peer_manager.load().as_ref().clone()
    }

    /// This controller as the event listener of the peer manager it will own.
    ///
    /// Weak, so `PeerManager::with_weak_listener` does not form a cycle with
    /// `set_peer_manager`: a strong one kept every controller, its storage
    /// engine and the engine's threads alive forever (CL-35).
    pub fn as_peer_listener(
        self: &Arc<Self>,
    ) -> std::sync::Weak<dyn ferrosa_net::peer::PeerEventListener> {
        let listener: Arc<dyn ferrosa_net::peer::PeerEventListener> = self.clone();
        Arc::downgrade(&listener)
    }

    pub fn set_peer_manager(self: &Arc<Self>, pm: Arc<ferrosa_net::peer::PeerManager>) {
        // Register ClusterInvite handler so this node can process
        // incoming invites and connect to discovered peers.
        // The handler gets a Weak<ModeController> so it can trigger
        // cluster transition when receiving an invite in Pair mode.
        use ferrosa_net::codec::MsgType;
        let invite_handler = Arc::new(cluster::ClusterInviteHandler::new(
            self.local_host_id,
            pm.clone(),
            self.net_config.clone(),
            Arc::downgrade(self),
        ));
        self.registry
            .register(MsgType::ClusterInvite, invite_handler);
        self.registry.register(
            MsgType::ClusterMembershipForward,
            Arc::new(crate::raft_forward::ClusterMembershipForwardUnavailableHandler),
        );
        self.registry.register(
            MsgType::PairDissolve,
            Arc::new(dissolution::PairDissolveHandler {
                controller: Arc::downgrade(self),
            }),
        );

        // Start the peer failure detector now that this controller owns the
        // manager. Every path that adopts one comes through here, so no
        // caller can forget it (t_3c5eef9f: a manager whose loop never runs
        // reports every peer reachable forever, and a DDL wait that ends on
        // "this voter is lost" never ends).
        pm.ensure_heartbeat_loop();
        self.peer_manager.store(Arc::new(Some(pm)));
    }

    /// Set a dedicated runtime for Raft consensus tasks.
    pub fn set_raft_runtime(&self, rt: Arc<tokio::runtime::Runtime>) {
        let _ = self.raft_runtime.set(rt);
    }

    /// Set a dedicated runtime for internode data IO.
    pub fn set_data_runtime(&self, rt: Arc<tokio::runtime::Runtime>) {
        let _ = self.data_runtime.set(rt);
    }

    /// Get current deployment mode.
    pub fn mode(&self) -> DeploymentMode {
        **self.mode.load()
    }

    /// Name of the live DDL path (see [`DdlPath::kind`]). Lags [`Self::mode`]
    /// during the transition to cluster mode; readiness probes that need
    /// Raft-routed DDL must wait for `"cluster"`.
    pub fn ddl_path_kind(&self) -> &'static str {
        self.ddl_path.load().kind()
    }

    /// Get current pair role, if in pair mode.
    pub fn role(&self) -> Option<PairRole> {
        let ctx = self.pair_context.lock();
        ctx.as_ref().map(|c| **c.role.load())
    }

    /// Whether this node should accept CQL client connections.
    ///
    /// Pair replicas accept read traffic. Mutation and DDL dispatch enforce
    /// primary authority rather than rejecting a connection before its opcode.
    pub fn is_cql_ready(&self) -> bool {
        if !self.consensus_is_healthy() {
            return false;
        }
        self.accepts_cql_connections()
    }

    /// The cluster size this node was told to expect (`FERROSA_EXPECTED_CLUSTER_SIZE`),
    /// or 0 when none was declared.
    pub fn expected_cluster_size(&self) -> usize {
        self.config.expected_cluster_size
    }

    /// The cluster size this node has actually COMMITTED to — itself plus the
    /// peers it invited/joined when it last entered formation — or `0` before any
    /// formation.
    ///
    /// Unlike [`Self::expected_cluster_size`], which is only an operator
    /// declaration, this is the membership the node can really be read from. The
    /// PostgreSQL-wire front end answers every `SELECT` from LOCAL storage only
    /// (`storage_provider::produce_scan` never fans a range read across the ring),
    /// so its default keyspace must be replicated to this many nodes or a scan
    /// silently returns a fraction of the committed rows. See
    /// `postgres_default_keyspace_replication_factor_for_cluster`.
    pub fn committed_cluster_size(&self) -> usize {
        self.committed_cluster_size
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether declared deployment state permits a native-protocol connection.
    /// Consensus health is intentionally excluded: a failed node must still
    /// answer OPTIONS/STARTUP and return typed errors for data opcodes.
    pub fn accepts_cql_connections(&self) -> bool {
        if matches!(&**self.write_path.load(), WritePath::Unavailable) {
            return false;
        }
        let expected = self.config.expected_cluster_size;
        // Membership/leadership is observable before the asynchronous bootstrap
        // publishes Raft-backed DDL. Declared clusters must not admit clients
        // into a local-only or queued DDL path during that publication gap.
        if expected >= 3 && !matches!(&**self.ddl_path.load(), DdlPath::Cluster { .. }) {
            return false;
        }
        self.declared_topology_is_ready()
    }

    /// Whether declared mode, leadership and voter count are established.
    ///
    /// This excludes DDL publication and consensus health so readiness can name
    /// those missing conditions separately. Native admission additionally checks
    /// DDL publication through [`Self::accepts_cql_connections`].
    pub fn declared_topology_is_ready(&self) -> bool {
        let expected = self.config.expected_cluster_size;
        let (has_raft_leader, committed_voters) = if expected >= 3 {
            self.raft()
                .map(|raft| {
                    let metrics = raft.metrics().borrow().clone();
                    (
                        metrics.current_leader.is_some(),
                        metrics.membership_config.membership().voter_ids().count(),
                    )
                })
                .unwrap_or((false, 0))
        } else {
            (false, 0)
        };

        declared_topology_is_ready(
            expected,
            self.mode(),
            self.role(),
            has_raft_leader,
            committed_voters,
        )
    }

    /// Shared, monotonic health gate for the process's consensus lane.
    /// Shared online-recovery admission fence for client, snapshot and Raft RPC surfaces.
    pub fn recovery_admission(&self) -> Arc<crate::raft::quarantine::RecoveryAdmission> {
        Arc::clone(&self.recovery_admission)
    }

    pub fn consensus_health(&self) -> Arc<ConsensusHealth> {
        self.consensus_health.clone()
    }

    /// Per-follower replication progress (lag, stalls, snapshot-send failures).
    pub fn replication_health(&self) -> Arc<crate::raft::replication_health::ReplicationHealth> {
        self.replication_health.clone()
    }

    /// Accepted-AppendEntries evidence shared with the Raft append handler.
    pub fn leader_contact(&self) -> Arc<crate::raft::leader_contact::LeaderContact> {
        self.leader_contact.clone()
    }

    /// Whether `raft`'s leader is live by this process's own evidence, not by
    /// the persisted vote alone. The window is the election timeout maximum:
    /// past it, Raft itself treats the leader as gone.
    pub fn raft_leader_liveness(
        &self,
        raft: &crate::raft::FerrosRaft,
    ) -> crate::raft::leader_contact::LeaderLiveness {
        use crate::raft::leader_contact::{leader_liveness, LeaderView};
        let view = {
            let m = raft.metrics();
            let m = m.borrow();
            LeaderView {
                id: m.id,
                state: m.state,
                current_term: m.current_term,
                current_leader: m.current_leader,
                millis_since_quorum_ack: m.millis_since_quorum_ack,
            }
        };
        let window = std::time::Duration::from_millis(self.config.raft_election_timeout_max_ms);
        leader_liveness(
            view,
            self.leader_contact.last(),
            std::time::Instant::now(),
            window,
        )
    }

    /// Synchronous fast path used by readiness and CQL dispatch.
    #[cfg(test)]
    pub(crate) async fn wait_for_raft_repair_preparation(
        &self,
        dc: &str,
    ) -> Result<Arc<crate::raft::recovery_session::ActiveRaftRepair>, String> {
        loop {
            let notified = self.repair_preparation_changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self
                .repair_preparations
                .lock()
                .get(&RaftGroupId::for_dc(dc))
            {
                Some(crate::raft::recovery_session::RepairPreparationState::Prepared(value)) => {
                    return Ok(Arc::clone(value))
                }
                Some(crate::raft::recovery_session::RepairPreparationState::Failed(error)) => {
                    return Err(error.clone())
                }
                _ => {}
            }
            notified.await;
        }
    }

    pub fn consensus_is_healthy(&self) -> bool {
        self.consensus_health.is_healthy() && self.recovery_admission.admits().is_ok()
    }

    /// Get local host_id.
    pub fn host_id(&self) -> Uuid {
        self.local_host_id
    }

    /// The schema this node currently holds.
    ///
    /// Reported, not reconciled: a caller comparing this across nodes is the only
    /// way to observe schema divergence, because every node's peer rows carry its
    /// own version (`ferrosa-schema/src/system/peers.rs` writes `peer.schema_version
    /// = snap.version`), so any check built on replicated peer metadata agrees
    /// with itself. See `controller::bootstrap::replay_schema::postcondition`.
    pub fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }

    /// Graceful shutdown: cancel all background tasks and wait for them to finish.
    ///
    /// Call before dropping the node to ensure in-flight Raft proposals,
    /// schema syncs, and cluster joins complete or abort cleanly.
    pub async fn shutdown(&self) {
        tracing::info!("ModeController shutting down — cancelling background tasks");
        self.cancel.cancel();

        // Take the JoinSet out of the Mutex to avoid holding the lock across await.
        let mut tasks = {
            let mut guard = self.background_tasks.lock();
            std::mem::take(&mut *guard)
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while let Some(result) = tokio::time::timeout_at(deadline, tasks.join_next())
            .await
            .ok()
            .flatten()
        {
            match result {
                Ok(()) => {}
                Err(e) if e.is_cancelled() => {}
                Err(e) => tracing::warn!("background task panicked during shutdown: {e}"),
            }
        }
        let remaining = tasks.len();
        if remaining > 0 {
            tracing::warn!(remaining, "shutdown timed out — aborting remaining tasks");
            tasks.abort_all();
        }
        tracing::info!("ModeController shutdown complete");
    }

    /// Return a child cancellation token for background tasks that should
    /// stop on shutdown.
    pub fn cancel_token(&self) -> tokio_util::sync::CancellationToken {
        self.cancel.clone()
    }

    /// Spawn a tracked background task. Unlike bare `tokio::spawn`, panics
    /// in these tasks are detectable via the JoinSet and tasks can be
    /// cancelled on shutdown.
    pub(super) fn spawn_tracked<F>(&self, future: F)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut tasks = self.background_tasks.lock();
        if let Some(rt) = self.data_runtime.get() {
            tasks.spawn_on(future, rt.handle());
        } else {
            tasks.spawn(future);
        }
    }

    /// Get the Raft instance, if cluster mode initialization has completed.
    ///
    /// Backward-compat shim for single-DC callers (see ADR-015): if
    /// exactly one Raft group exists, return it; otherwise return the
    /// group bound to the local node's `data_center` (or
    /// [`RaftGroupId::default_dc`] when no DC was configured). Returns
    /// `None` when no group has been installed yet (standalone, pair,
    /// or pre-init cluster mode).
    ///
    /// Multi-DC callers should prefer [`Self::raft_for_dc`] or
    /// [`Self::raft_for_group`] for clarity.
    pub fn raft(&self) -> Option<Arc<FerrosRaft>> {
        let groups = self.raft_groups.load();
        if groups.len() == 1 {
            return groups.values().next().cloned();
        }
        // Multi-DC (or empty): prefer the local DC's group.
        let local_id = RaftGroupId::for_dc(&self.config.data_center);
        if let Some(g) = groups.get(&local_id) {
            return Some(g.clone());
        }
        // Last-ditch fallback: the conventional "default" group.
        groups.get(&RaftGroupId::default_dc()).cloned()
    }

    /// Look up the Raft group bound to a specific DC name.
    ///
    /// Returns `None` if no group has been installed for that DC, or
    /// if cluster mode initialization has not yet completed.
    pub fn raft_for_dc(&self, dc_name: &str) -> Option<Arc<FerrosRaft>> {
        self.raft_for_group(RaftGroupId::for_dc(dc_name))
    }

    /// Look up the Raft group bound to a specific [`RaftGroupId`].
    pub fn raft_for_group(&self, id: RaftGroupId) -> Option<Arc<FerrosRaft>> {
        self.raft_groups.load().get(&id).cloned()
    }

    /// Snapshot of the current Raft group map.
    ///
    /// Returns a fresh `HashMap` (not held under any lock) so callers
    /// can iterate without touching the live `ArcSwap`.
    pub fn raft_groups(&self) -> HashMap<RaftGroupId, Arc<FerrosRaft>> {
        (**self.raft_groups.load()).clone()
    }

    /// Install a Raft group under the given [`RaftGroupId`].
    ///
    /// Idempotent: re-installing the same id replaces the prior entry.
    /// Used by cluster bootstrap (and tests) to publish the per-DC
    /// `Arc<FerrosRaft>` once initialization completes. Operator
    /// surface for W6.7 (`bootstrap-dc`) wraps this.
    pub fn set_raft_for_group(&self, id: RaftGroupId, raft: Arc<FerrosRaft>) {
        let current = self.raft_groups.load_full();
        let mut next: HashMap<RaftGroupId, Arc<FerrosRaft>> = (*current).clone();
        next.insert(id, raft);
        self.raft_groups.store(Arc::new(next));
    }

    /// Convenience wrapper for [`Self::set_raft_for_group`] that derives
    /// the `RaftGroupId` from a DC name.
    pub fn set_raft_for_dc(&self, dc_name: &str, raft: Arc<FerrosRaft>) {
        self.set_raft_for_group(RaftGroupId::for_dc(dc_name), raft);
    }

    /// Publish an externally constructed group with its actual physical owner.
    ///
    /// The supplied state machine must be the one owned by this Raft worker,
    /// and the log store must be the store used to create that worker. This
    /// adapter preserves the normal retirement and committed-coverage checks.
    pub fn set_tracked_raft_for_dc(
        self: &Arc<Self>,
        dc_name: &str,
        raft: Arc<FerrosRaft>,
        state_machine: &crate::raft::state_machine::FerrosStateMachine,
        log_store: &crate::raft::log_store::SledLogStore,
    ) -> impl std::future::Future<Output = crate::error::Result<()>> + Send + 'static {
        // Capture actual ownership synchronously. The returned future borrows
        // neither the machine nor its observer lock while shutdown is awaited.
        let group = RaftGroupId::for_dc(dc_name);
        let lifecycle = state_machine.physical_lifecycle();
        let committed = log_store.committed_reader();
        let controller = Arc::clone(self);
        async move {
            // An unpolled publication must not reserve a live worker. Once
            // polled, reserve/install/publish complete without an intervening
            // await, so cancellation cannot abandon a half-installed owner.
            let registration = controller
                .physical_raft_workers
                .reserve(group, lifecycle)
                .inspect(|registration| registration.bind_log(committed));
            let publication = registration.and_then(|registration| {
                if registration.install_raft(Arc::clone(&raft))
                    && registration.publish(|| {
                        controller.set_raft_for_group(group, Arc::clone(&raft));
                    })
                {
                    Ok(())
                } else {
                    Err("physical Raft registration sealed before publication".into())
                }
            });
            if let Err(reason) = publication {
                raft.shutdown().await.map_err(|error| {
                    crate::error::ClusterError::RaftError(format!(
                        "stop unpublished tracked Raft worker: {error}"
                    ))
                })?;
                return Err(crate::error::ClusterError::RaftError(reason));
            }
            Ok(())
        }
    }

    /// Fence and drain one quarantined Raft group without sealing other groups.
    /// The returned scope is quiescence evidence only; it never clears a fault,
    /// authorizes storage activation or reopens admission.
    pub async fn retire_raft_group_for_recovery(
        &self,
        dc_name: &str,
        recovery_epoch: u64,
    ) -> crate::error::Result<Arc<crate::raft::RetiredRaftGroup>> {
        self.recovery_admission
            .drain_publications_async(recovery_epoch)
            .await
            .map_err(|error| crate::error::ClusterError::RaftError(error.to_string()))?;
        let retired = self
            .physical_raft_workers
            .stop_group_for_recovery(RaftGroupId::for_dc(dc_name), &self.raft_groups.load_full())
            .await
            .map_err(crate::error::ClusterError::RaftError)?;
        self.recovery_admission
            .drain_publications_async(recovery_epoch)
            .await
            .map_err(|error| crate::error::ClusterError::RaftError(error.to_string()))?;
        Ok(retired)
    }

    /// Record a connected peer's DC. Called by the peer handshake (or
    /// tests, before triggering `transition_to_cluster`) so that the
    /// per-DC Raft formation path (W6.3) can filter local-DC voters
    /// from cross-DC peers.
    ///
    /// Idempotent: re-recording overwrites the prior entry. Pass the
    /// peer's `data_center` as configured at the peer (matches the
    /// `FERROSA_DATA_CENTER` env var on that node).
    pub fn record_peer_dc(&self, host_id: Uuid, dc_name: impl Into<String>) {
        let dc = dc_name.into();
        // R-C-U rather than load-then-store: two peers announcing at once must
        // both land, and a plain store would drop the other's entry.
        self.peer_dcs.rcu(|current| {
            let mut next = (**current).clone();
            next.insert(host_id, dc.clone());
            next
        });
    }

    /// Look up a peer's DC, if known. Returns `None` for peers that
    /// have not announced a DC; callers should treat that as "same DC
    /// as local" for backward compat.
    pub fn peer_dc(&self, host_id: Uuid) -> Option<String> {
        self.peer_dcs.load().get(&host_id).cloned()
    }

    /// Snapshot of the peer-DC map. Used by `transition_to_cluster` and
    /// by tests.
    /// One refcount bump, no copy: callers deref to `&HashMap` exactly as
    /// before, so no call site changes shape.
    pub(crate) fn peer_dcs_snapshot(&self) -> Arc<HashMap<Uuid, String>> {
        self.peer_dcs.load_full()
    }

    /// Record a connected peer's rack. Mirror of [`Self::record_peer_dc`] for
    /// the other half of the announced topology, called from the same two
    /// handshake paths (`on_inbound_peer`, `on_peer_connected`) that record the
    /// DC.
    ///
    /// A rack is only useful paired with a DC: [`peer_topology`] takes both
    /// from these maps, so recording one without the other would let a peer's
    /// ring entry mix a remote DC with our rack.
    ///
    /// Idempotent: re-recording overwrites the prior entry. Pass the peer's
    /// `rack` as configured at the peer (matches `FERROSA_RACK` on that node).
    ///
    /// [`peer_topology`]: cluster::peer_topology
    pub fn record_peer_rack(&self, host_id: Uuid, rack_name: impl Into<String>) {
        let rack = rack_name.into();
        self.peer_racks.rcu(|current| {
            let mut next = (**current).clone();
            next.insert(host_id, rack.clone());
            next
        });
    }

    /// Look up a peer's rack, if known. Returns `None` for peers that have not
    /// announced one; callers should treat that as "same rack as local".
    pub fn peer_rack(&self, host_id: Uuid) -> Option<String> {
        self.peer_racks.load().get(&host_id).cloned()
    }

    /// Snapshot of the peer-rack map — the counterpart of
    /// [`Self::peer_dcs_snapshot`], so every producer that authors a peer's
    /// `NodeInfo` can resolve both halves of its topology from one place with
    /// no `PeerManager`/`ArcSwap` access.
    pub(crate) fn peer_racks_snapshot(&self) -> Arc<HashMap<Uuid, String>> {
        self.peer_racks.load_full()
    }

    /// Return a snapshot of the current token ring.
    ///
    /// Returns the live [`TokenRing`] if the node is in cluster mode with an
    /// initialized ring, `None` otherwise (standalone or pair mode).
    pub fn token_ring(&self) -> Option<Arc<TokenRing>> {
        (**self.ring.load()).clone()
    }

    /// Directly install a token ring.
    ///
    /// Used by the cluster mode transition and in tests to seed ring state
    /// without going through a full peer-connection lifecycle.
    pub fn set_token_ring(&self, ring: Arc<TokenRing>) {
        self.ring.store(Arc::new(Some(ring)));
    }

    /// Return a reference to the shared hint store.
    ///
    /// Used by callers that build a [`crate::coordinator::ClusterCoordinator`] and want to
    /// attach the same `HintStore` instance via
    /// [`crate::coordinator::ClusterCoordinator::with_hint_store`].
    pub fn hint_store(&self) -> Arc<HintStore> {
        self.hint_store.clone()
    }

    /// Replace the set of connected peers without a network handshake.
    ///
    /// **Test helper**, like [`Self::set_mode_for_test`]: lets external-crate
    /// tests state which members are up for checks that read it (the operator
    /// downgrade). Production code must never call this.
    pub fn set_connected_peers_for_test(&self, peers: Vec<(Uuid, SocketAddr)>) {
        self.connected_peers.store(Arc::new(peers));
    }

    /// Replace how the operator downgrade reaches its named peer.
    ///
    /// **Test helper**: lets a test wire two in-process controllers together
    /// without sockets. Production code must never call this.
    pub fn set_pair_dissolve_transport_for_test(
        &self,
        transport: Arc<dyn dissolution::PairDissolveTransport>,
    ) {
        self.pair_dissolve_transport
            .store(Arc::new(Some(transport)));
    }

    /// Why this node must not start Raft, if it must not (t_47bbeb66).
    pub fn raft_start_refusal(&self) -> Option<String> {
        self.dissolution.load().raft_refusal()
    }

    /// Arm the boot-state consensus gate: no Raft may start until
    /// [`Self::mark_boot_state_loaded`] is called. `main` calls this before the
    /// internode listener binds so the listener can come up ahead of the
    /// boot-time object-store work without letting a peer's reconnect start
    /// consensus against state the node does not yet hold.
    pub fn defer_consensus_until_boot_state(&self) {
        self.consensus_boot_gate
            .loaded
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Whether the boot-state gate is open (the node holds its required state).
    /// **Test helper** — production code opens the gate via
    /// [`Self::mark_boot_state_loaded`].
    pub fn consensus_boot_ready(&self) -> bool {
        self.consensus_boot_gate
            .loaded
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// The transition deferred while the boot-state gate was closed, if any.
    /// **Test helper.** Returns the exact peer list recorded, so a test can
    /// assert the VALUE preserved, not merely that something was stored.
    #[cfg(test)]
    pub(super) fn deferred_boot_transition_for_test(&self) -> Option<Vec<(Uuid, SocketAddr)>> {
        self.consensus_boot_gate.deferred.lock().clone()
    }

    /// Open the boot-state gate and re-drive any cluster transition that was
    /// requested while it was closed.
    ///
    /// Called by `main` once the boot-time object-store work has completed (the
    /// local replay, and for a cold start the object-store restore). Idempotent.
    /// The deferred transition is re-driven on the Raft runtime so opening the
    /// gate never blocks the caller.
    pub fn mark_boot_state_loaded(self: &Arc<Self>) {
        self.consensus_boot_gate
            .loaded
            .store(true, std::sync::atomic::Ordering::Release);
        let deferred = self.consensus_boot_gate.deferred.lock().take();
        if let Some(peers) = deferred {
            tracing::info!(
                peer_count = peers.len(),
                "boot state loaded — re-driving the cluster transition deferred while \
                 the object-store boot work ran"
            );
            let this = Arc::clone(self);
            let run = async move {
                let _guard = this.transition_guard.lock();
                // Re-check under the guard, exactly as the peer-event path does:
                // a peer that reconnected after the gate opened may already have
                // driven this transition, in which case there is nothing to
                // re-drive and a second Raft init must not be started.
                if matches!(this.mode(), DeploymentMode::Cluster) {
                    tracing::debug!(
                        "boot-state re-drive skipped: this node already reached Cluster"
                    );
                    return;
                }
                this.transition_to_cluster(peers);
            };
            match self.raft_runtime.get() {
                Some(rt) => {
                    rt.spawn(run);
                }
                None => {
                    tokio::spawn(run);
                }
            }
        }
    }

    /// If the boot-state gate is still closed, record the requested transition
    /// and return `true` (the caller must not start Raft). Returns `false` when
    /// the gate is open and the transition may proceed.
    fn defer_transition_if_boot_loading(&self, peers: &[(Uuid, SocketAddr)]) -> bool {
        if self
            .consensus_boot_gate
            .loaded
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return false;
        }
        tracing::warn!(
            peer_count = peers.len(),
            "cluster transition requested before boot state is loaded — deferring until the \
             node holds its required state; the internode lane is up but consensus (Raft) has \
             not started"
        );
        *self.consensus_boot_gate.deferred.lock() = Some(peers.to_vec());
        true
    }

    /// The peers this node currently tracks as connected. **Test helper.**
    pub fn connected_peers_for_test(&self) -> Arc<Vec<(Uuid, SocketAddr)>> {
        self.connected_peers.load_full()
    }

    /// What this node knows about a dissolution of its cluster into a pair.
    pub fn dissolution_state(&self) -> dissolution::DissolutionState {
        (**self.dissolution.load()).clone()
    }

    /// Override the deployment mode without performing a real cluster transition.
    ///
    /// This is a **test helper**: it directly replaces the stored mode so that
    /// tests in external crates can drive mode-dependent behaviour (e.g. the
    /// `/readyz` readiness probe) without standing up a full Raft cluster.
    ///
    /// Production code must never call this method — use the proper transition
    /// methods (`transition_to_pair`, `transition_to_cluster`, etc.) instead.
    pub fn set_mode_for_test(&self, mode: DeploymentMode) {
        self.mode.store(Arc::new(mode));
    }

    /// Move to `target`, refusing any transition the state machine forbids.
    ///
    /// Every mode change went through a bare `self.mode.store(...)` that asked
    /// nothing about the current state, so `DeploymentMode::can_transition_to`
    /// -- which encodes the rules correctly and has its own tests -- was never
    /// called by production code at all. A guard nothing consults is a comment.
    ///
    /// That is how a node that had been a multi-node Raft cluster ended up in
    /// pair mode (node1, 2026-08-20): `enter_pair_mode` stored `Pair`
    /// unconditionally. It then replicated DDL point-to-point instead of
    /// through a quorum, timed out, and served CQL with an empty schema.
    ///
    /// Returns whether the move happened. A refusal is logged at ERROR and
    /// leaves the mode untouched: continuing in the current mode is always
    /// safer than entering one the machine says is unreachable, because the
    /// forbidden directions are precisely the ones that weaken consistency.
    /// Set the mode in defiance of the state machine, at an operator's request.
    ///
    /// Separate from [`Self::try_transition_mode`] and deliberately not
    /// guarded. `force_promote_to_standalone` exists so a human can break a
    /// split brain by declaring one node authoritative, and the machine
    /// correctly forbids `Cluster -> Standalone` -- so routing that through the
    /// guard would refuse the recovery action the operator invoked precisely
    /// because the cluster is already broken.
    ///
    /// The distinction is the point: automatic lifecycle changes are guarded,
    /// operator overrides are not, and the two must not share a code path or
    /// the exception silently becomes the rule. Logged at WARN with both modes
    /// so an override is never mistaken for a normal transition when reading
    /// logs afterwards.
    pub(super) fn force_mode_override(&self, target: DeploymentMode, reason: &str) {
        let current = **self.mode.load();
        tracing::warn!(
            %current,
            %target,
            reason,
            "operator override: setting mode outside the state machine"
        );
        self.mode.store(Arc::new(target));
    }

    /// Admit `addr` as the address to dial for `peer`, or refuse it.
    ///
    /// Refused when it is this node's own internode address and `peer` is
    /// not this node: that connection would reach ourselves and be filed
    /// under the peer's host id, so a request "to the peer" lands on our own
    /// handler and its reply to our own id fails `unknown peer`
    /// (t_7c01df7e). Logged at ERROR, because it means a formation path
    /// computed a wrong address.
    pub(super) fn admit_dial_target(&self, peer: Uuid, addr: SocketAddr) -> bool {
        let own = [self.net_config.bind_addr, self.net_config.broadcast_addr];
        if peer != self.local_host_id && own.contains(&addr) {
            tracing::error!(
                %peer,
                %addr,
                "refusing to dial our own internode address on another peer's behalf"
            );
            return false;
        }
        let mut targets = self.dial_targets.lock();
        if targets.len() >= MAX_CONNECTED_PEERS && !targets.contains_key(&peer) {
            if let Some(oldest) = targets.keys().next().copied() {
                targets.remove(&oldest);
            }
        }
        targets.insert(peer, addr);
        true
    }

    /// The address a formation path last admitted for `peer`.
    #[cfg(test)]
    pub(super) fn dial_target(&self, peer: Uuid) -> Option<SocketAddr> {
        self.dial_targets.lock().get(&peer).copied()
    }

    pub(super) fn try_transition_mode(&self, target: DeploymentMode) -> bool {
        try_transition_mode_swap(&self.mode, target)
    }
}

/// Move `mode` to `target`, refusing any transition the state machine forbids.
///
/// A free function rather than a method so it can be called from code that
/// cannot name `&self` — notably inside the `async move` task spawned by
/// `transition_to_cluster`, which owns its captures and holds no borrow of the
/// controller. Taking the `ArcSwap` handle directly is deliberate: a caller
/// that has only the handle must still be forced through the guard, which is
/// the entire point. Every automatic mode change reaches the store through
/// here, so no second code path can set the mode unchecked.
///
/// Returns whether the move happened. A refusal is logged at ERROR and leaves
/// the mode untouched.
pub(super) fn try_transition_mode_swap(
    mode: &ArcSwap<DeploymentMode>,
    target: DeploymentMode,
) -> bool {
    let current = **mode.load();
    if current == target {
        return true;
    }
    if !current.can_transition_to(target) {
        tracing::error!(
            %current,
            %target,
            "refused illegal mode transition; staying in the current mode"
        );
        return false;
    }
    mode.store(Arc::new(target));
    tracing::info!(%current, %target, "mode transition");
    true
}

#[cfg(test)]
mod tests;

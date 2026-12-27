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

//! Cluster mode transition logic: forming and full cluster.
//!
//! Responsibility: construct the Raft/ring/write-path stack and publish it in
//! formation order while preserving queued schema mutations.
//! Correctness: formation work is bounded, cancel-aware, and never advertises
//! durable topology before the relevant consensus state exists; Raft fatal
//! metrics are supervised by the shared fail-closed health gate.
//! Last revised: 2026-08-27
//! Last changed: Combined bounded formation/DDL replay with fatal Raft metrics
//! supervision.

use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;

const MAX_CLUSTER_MEMBER_MARKER_BYTES: usize = 4096;

/// Everything the openraft `Config` is built from, besides the environment.
pub(crate) struct OpenraftConfigInputs {
    pub(crate) cluster_name: String,
    pub(crate) heartbeat_ms: u64,
    pub(crate) election_min_ms: u64,
    pub(crate) election_max_ms: u64,
    pub(crate) max_payload_entries: u64,
    pub(crate) snapshot_logs_since_last: u64,
    pub(crate) enable_pre_vote: bool,
    pub(crate) check_quorum_ratio: f64,
}

/// Default per-chunk deadline for a Raft snapshot transfer, in milliseconds.
///
/// openraft's 200 ms default included the time a chunk waited in the Bulk
/// lane queue, so on 2026-10-10 a backed-up lane timed out every chunk and the
/// leader resent the same snapshot without end (F2, D2). 30 s covers a 3 MiB
/// chunk at roughly 1 Mbit/s and stays below the Bulk lane's own 60 s timeout.
pub(crate) const DEFAULT_INSTALL_SNAPSHOT_TIMEOUT_MS: u64 = 30_000;
const INSTALL_SNAPSHOT_TIMEOUT_ENV: &str = "FERROSA_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS";

/// `FERROSA_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS`, or the default. An unusable
/// value is refused with a warning naming it, as the other Raft overrides do.
fn install_snapshot_timeout_ms(env: &impl Fn(&str) -> Option<String>) -> u64 {
    let Some(raw) = env(INSTALL_SNAPSHOT_TIMEOUT_ENV) else {
        return DEFAULT_INSTALL_SNAPSHOT_TIMEOUT_MS;
    };
    match raw.parse::<u64>() {
        Ok(ms) if ms > 0 => ms,
        Ok(_) => {
            tracing::warn!(
                "{INSTALL_SNAPSHOT_TIMEOUT_ENV} must be greater than zero, using default \
                 {DEFAULT_INSTALL_SNAPSHOT_TIMEOUT_MS}"
            );
            DEFAULT_INSTALL_SNAPSHOT_TIMEOUT_MS
        }
        Err(e) => {
            tracing::warn!(
                %e,
                value = %raw,
                "{INSTALL_SNAPSHOT_TIMEOUT_ENV} parse error, using default \
                 {DEFAULT_INSTALL_SNAPSHOT_TIMEOUT_MS}"
            );
            DEFAULT_INSTALL_SNAPSHOT_TIMEOUT_MS
        }
    }
}

/// Build this node's openraft `Config`. `env` reads an environment variable;
/// tests pass a closure instead of mutating the process environment.
///
/// openraft's `ConfigError` is large by design (dictated by the crate).
#[allow(clippy::result_large_err)]
pub(crate) fn build_openraft_config(
    inputs: OpenraftConfigInputs,
    env: impl Fn(&str) -> Option<String>,
) -> Result<openraft::Config, openraft::ConfigError> {
    openraft::Config {
        install_snapshot_timeout: install_snapshot_timeout_ms(&env),
        cluster_name: inputs.cluster_name,
        heartbeat_interval: inputs.heartbeat_ms,
        // Data replication gets 10x the heartbeat timeout so followers
        // have time for sled disk writes without blocking heartbeats.
        replication_lag_timeout: inputs.heartbeat_ms * 10,
        election_timeout_min: inputs.election_min_ms,
        election_timeout_max: inputs.election_max_ms,
        max_payload_entries: inputs.max_payload_entries,
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(inputs.snapshot_logs_since_last),
        enable_pre_vote: inputs.enable_pre_vote,
        check_quorum_ratio: inputs.check_quorum_ratio,
        ..Default::default()
    }
    .validate()
}

#[cfg(test)]
mod openraft_config_tests {
    use super::*;

    fn inputs() -> OpenraftConfigInputs {
        OpenraftConfigInputs {
            cluster_name: "t".to_string(),
            heartbeat_ms: 500,
            election_min_ms: 3000,
            election_max_ms: 6000,
            max_payload_entries: 300,
            snapshot_logs_since_last: 1000,
            enable_pre_vote: true,
            check_quorum_ratio: 0.0,
        }
    }

    /// T-F2-6 (outage 2026-10-10, F2/D2). openraft's 200 ms default
    /// `install_snapshot_timeout` covered the time a chunk spent queued on the
    /// Bulk lane, so a backed-up lane timed out every chunk. The default must
    /// cover a 3 MiB chunk at roughly 1 Mbit/s (about 25 s) and stay below the
    /// Bulk lane's 60 s; an operator can override it.
    #[test]
    fn raft_config_sets_install_snapshot_timeout_above_chunk_transfer_budget() {
        let config = build_openraft_config(inputs(), |_| None).expect("valid config");
        assert_eq!(
            config.install_snapshot_timeout, 30_000,
            "default install_snapshot_timeout"
        );
        assert!(config.install_snapshot_timeout >= 10_000);
        assert!(
            u128::from(config.install_snapshot_timeout)
                < ferrosa_net::codec::Lane::Bulk.timeout().as_millis()
        );

        let overridden = build_openraft_config(inputs(), |key| {
            (key == "FERROSA_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS").then(|| "45000".to_string())
        })
        .expect("valid config");
        assert_eq!(overridden.install_snapshot_timeout, 45_000);

        for bad in ["0", "soon"] {
            let fallback = build_openraft_config(inputs(), |key| {
                (key == "FERROSA_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS").then(|| bad.to_string())
            })
            .expect("valid config");
            assert_eq!(
                fallback.install_snapshot_timeout, 30_000,
                "an unusable override ({bad:?}) falls back to the default"
            );
        }
    }
}

struct SavedClusterMemberMarker {
    bytes: [u8; MAX_CLUSTER_MEMBER_MARKER_BYTES],
    len: usize,
}

fn read_cluster_member_marker(
    marker: &std::path::Path,
) -> std::io::Result<Option<SavedClusterMemberMarker>> {
    let mut file = match std::fs::File::open(marker) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    let declared_len = file.metadata()?.len();
    if declared_len > MAX_CLUSTER_MEMBER_MARKER_BYTES as u64 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "cluster membership marker is {declared_len} bytes; maximum is {MAX_CLUSTER_MEMBER_MARKER_BYTES}"
            ),
        ));
    }

    let len = declared_len as usize;
    let mut bytes = [0u8; MAX_CLUSTER_MEMBER_MARKER_BYTES];
    file.read_exact(&mut bytes[..len])?;
    let mut extra = [0u8; 1];
    if file.read(&mut extra)? != 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "cluster membership marker grew beyond its validated bound",
        ));
    }
    Ok(Some(SavedClusterMemberMarker { bytes, len }))
}

fn restore_cluster_member_marker_atomic(
    raft_dir: &std::path::Path,
    saved: &SavedClusterMemberMarker,
) -> std::io::Result<()> {
    let live = raft_dir.join(DeploymentMode::CLUSTER_MEMBER_MARKER);
    let staging = raft_dir.join(".cluster-member.staging");
    let result = (|| {
        let mut file = std::fs::File::create(&staging)?;
        file.write_all(&saved.bytes[..saved.len])?;
        file.flush()?;
        file.sync_all()?;
        if file.metadata()?.len() != saved.len as u64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "staged cluster membership marker length mismatch",
            ));
        }
        std::fs::rename(&staging, &live)?;
        std::fs::File::open(raft_dir)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&staging);
    }
    result
}

/// Process-wide counters for cluster-bootstrap silent-failure detectors.
/// These fire when previously-swallowed paths now surface errors loudly:
///
/// - `RAFT_PUBLISH_NO_SUBSCRIBERS` — the LazyRaft watch had no live
///   subscribers when the spawned bootstrap task tried to publish the new
///   Raft instance. A non-zero value means a node booted Raft but no
///   handler could observe it; the cluster will appear healthy but reads
///   and writes through that node will hang.
/// - `RAFT_INITIALIZE_FAILURES` — `raft.initialize(members)` returned
///   Err. Some Errs are benign ("already initialized") and are kept
///   suppressed; this counter only tracks the unexpected variants.
/// - `LEADER_ELECTION_TIMEOUTS` — the seed waited ~30s for a leader and
///   gave up, falling back to Pair mode. A non-zero value here is
///   normally a bug (network partition, peer crash during formation),
///   not steady-state behavior.
pub(crate) static RAFT_PUBLISH_NO_SUBSCRIBERS: AtomicU64 = AtomicU64::new(0);
pub(crate) static RAFT_INITIALIZE_FAILURES: AtomicU64 = AtomicU64::new(0);
pub(crate) static LEADER_ELECTION_TIMEOUTS: AtomicU64 = AtomicU64::new(0);
/// Number of times cluster formation started with fewer nodes than the
/// configured replication factor. Non-zero means writes during this
/// formation window had reduced durability — run repair to recover.
pub static FORMATION_REDUCED_DURABILITY_WRITES: AtomicU64 = AtomicU64::new(0);

/// Snapshot of the silent-failure counters. Public so the metrics endpoint
/// and tests can observe whether the cluster bootstrap has produced any
/// signals that would previously have been hidden.
pub fn bootstrap_silent_failure_counts() -> (u64, u64, u64) {
    (
        RAFT_PUBLISH_NO_SUBSCRIBERS.load(AtomicOrdering::Relaxed),
        RAFT_INITIALIZE_FAILURES.load(AtomicOrdering::Relaxed),
        LEADER_ELECTION_TIMEOUTS.load(AtomicOrdering::Relaxed),
    )
}

use arc_swap::ArcSwap;
use ferrosa_net::codec::{Lane, MsgType};
use ferrosa_net::config::NetConfig;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_net::pool::PriorityPool;
use ferrosa_net::rpc::handler::PeerId;
use ferrosa_net::rpc::RpcHandler;
use uuid::Uuid;

use crate::consistency::ConsistencyLevel;
use crate::coordinator::{
    batch::{BatchlogDeleteHandler, BatchlogReplayHandler, BatchlogWriteHandler},
    ClusterCoordinator, RepairWriteHandler, TruncateForwardHandler,
};
use crate::ddl_path::{execute_via_raft, DdlPath};
use crate::mode::DeploymentMode;
use crate::pair::ddl::{DdlOperation, PairSchemaSyncHandler};
use crate::raft::handlers::{
    FulltextSearchHandler, FulltextSearchScoredHandler, IndexReadInPartitionHandler,
    RaftAppendHandler, RaftPreVoteHandler, RaftSnapshotHandler, RaftVoteHandler, RangeReadHandler,
    ReadRequestHandler,
};
use crate::raft::log_store::SledLogStore;
use crate::raft::network::FerrosRaftNetworkFactory;
use crate::raft::state_machine::FerrosStateMachine;
use crate::raft::{uuid_to_node_id, FerrosRaft, NodeInfo, NodeState};
use crate::ring::TokenRing;
use crate::state::RaftClusterState;
use crate::streaming::{
    sender::{SstableSendRequest, StreamSender},
    StreamConfig,
};
use crate::write_path::WritePath;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum InvitePeerConnectionPlan {
    SkipSelf,
    KeepLiveKnownPeer {
        known_addr: String,
        invite_addr: SocketAddr,
    },
    AlreadyConnected,
    Connect {
        reverse_addr: SocketAddr,
        previous_addr: Option<String>,
    },
}

/// Decide whether and where to dial one peer named in a `ClusterInvite`.
///
/// `peer_addr` is used as the invite states it. Invites are built from
/// `connected_peers`, whose addresses `on_inbound_peer` has already resolved
/// to each peer's advertised internode address, plus the sender's own
/// broadcast address -- so the port is the PEER's port.
///
/// It used to be rebuilt as `peer_addr.ip()` + this node's own bind port,
/// which only works while every node shares one internode port (containers).
/// Co-located nodes do not (t_7c01df7e): node3 on :29200, invited to reach
/// node1 at 127.0.0.1:29000, dialled 127.0.0.1:29200 -- itself -- and filed
/// that pool under node1's host id. A range read "to node1" then landed on
/// node3's own handler, its reply to node3's own id failed "unknown peer",
/// and the read idled out after 30 s.
pub(super) fn plan_invite_peer_connection(
    local_host_id: Uuid,
    peer_id: Uuid,
    peer_addr: SocketAddr,
    known_addr: Option<&str>,
    live: bool,
) -> InvitePeerConnectionPlan {
    if peer_id == local_host_id {
        return InvitePeerConnectionPlan::SkipSelf;
    }

    let reverse_addr = peer_addr;
    let invite_addr = reverse_addr.to_string();

    if live {
        return match known_addr {
            Some(known) if known == invite_addr => InvitePeerConnectionPlan::AlreadyConnected,
            Some(known) => InvitePeerConnectionPlan::KeepLiveKnownPeer {
                known_addr: known.to_string(),
                invite_addr: reverse_addr,
            },
            None => InvitePeerConnectionPlan::AlreadyConnected,
        };
    }

    InvitePeerConnectionPlan::Connect {
        reverse_addr,
        previous_addr: known_addr.map(ToOwned::to_owned),
    }
}

/// The internode address to record for a `ClusterInvite`'s initiator.
///
/// `observed` is the RPC sender's address: the source address of the
/// connection the invite arrived on, whose port is ephemeral. Prefer the
/// address we already dial the initiator at, then the internode address it
/// advertised in its handshake. Only when neither is known fall back to the
/// observed IP plus OUR port -- the old assumption, wrong for co-located
/// nodes -- and report that by returning `true` so the caller can log it.
pub(super) fn plan_invite_initiator_addr(
    known: Option<&str>,
    advertised: Option<&str>,
    observed: SocketAddr,
    local_internode_port: u16,
) -> (SocketAddr, bool) {
    if let Some(addr) = known.and_then(|known| known.parse().ok()) {
        return (addr, false);
    }
    if let Some(addr) = advertised.and_then(|advertised| {
        std::net::ToSocketAddrs::to_socket_addrs(advertised.trim())
            .ok()?
            .next()
    }) {
        return (addr, false);
    }
    (SocketAddr::new(observed.ip(), local_internode_port), true)
}

use super::{ClusterStateHolder, ModeController};

/// May this node claim the seed role — the right to call `raft.initialize()` — for
/// its own data center?
///
/// CL-76: `is_highest_uuid` alone is NOT sufficient. The comparison is "self +
/// peers", so a node that knows no peer of its OWN DC finds itself the highest UUID
/// in a set of one and initialises a ONE-VOTER group. A DC whose nodes each do that
/// ends up with one group per node, none of which can ever reach
/// `expected_cluster_size`, and the DC never accepts clients.
///
/// The role is claimable only from a COMPLETE membership for that DC (self + the
/// same-DC peers this node knows) — except when no size was declared, where a lone
/// node is a single-node cluster and must still initialise itself.
pub(super) fn should_claim_seed_role(
    expected_cluster_size: usize,
    local_peer_count: usize,
    is_highest_uuid: bool,
) -> bool {
    let topology_is_complete =
        expected_cluster_size == 0 || local_peer_count + 1 >= expected_cluster_size;
    topology_is_complete && is_highest_uuid
}

pub(super) fn should_initialize_seed_membership(
    was_seed: bool,
    has_recovered_membership: bool,
    has_recovered_topology_state: bool,
) -> bool {
    was_seed && !has_recovered_membership && !has_recovered_topology_state
}

pub(super) fn should_run_bootstrap_streaming(has_recovered_topology_state: bool) -> bool {
    !has_recovered_topology_state
}

/// Whether THIS node may send a peer its schema snapshot on join.
///
/// **Only the Raft leader may send.** The receiving handler
/// (`PairSchemaSyncHandler`) does not merely add tables. In pair mode, and in
/// cluster mode on builds before t_6da20a45, it treats a table the incoming
/// snapshot lacks as dropped: it unregisters the table and deletes its local
/// SSTable directory, exactly as `DropTable` would. This build refuses such a
/// snapshot in cluster mode, but an older receiver may still be in the cluster.
///
/// Sending is therefore **destructive in the wrong direction**: a node holding a
/// stale schema would tell a healthy peer that the newer tables it never learned
/// about had been dropped, and the healthy peer would delete them. A naive "send
/// my schema when a peer joins" turns a benign divergence into data loss.
///
/// The leader is the authority for schema: DDL is committed through Raft, so the
/// leader's applied schema is the cluster's. Leadership can move between the
/// decision and the send, and this deliberately treats that as a reason NOT to
/// send -- a peer that is genuinely behind will be sent a snapshot by whichever
/// node is leader once they reconnect.
///
/// Kept as a pure function so the rule is testable without a cluster: the bug it
/// guards against is silent and destroys data, which is the worst combination to
/// leave covered only by an integration test.
pub(super) fn should_send_schema_snapshot(
    local_host_id: uuid::Uuid,
    leader_host_id: Option<uuid::Uuid>,
) -> bool {
    match leader_host_id {
        // Only when this node IS the leader, and only when both identities are
        // known. `None` (no leader, or an unresolved node id) means no authority
        // to speak for the cluster's schema.
        Some(leader) => leader == local_host_id,
        None => false,
    }
}

/// Keyspaces that should be re-proposed through Raft during the
/// post-Raft-init schema-convergence pass (`transition_to_cluster`
/// `ReplaySchema` phase).
///
/// The built-in Cassandra system keyspaces (`system`, `system_schema`,
/// `system_auth`, etc.) are hardcoded on every node and never need
/// replay. **The graph engine's `system_graph_<user_ks>` keyspaces are
/// NOT built-in** — they are constructed lazily on the first graph
/// query, often while the local node's `DdlPath` is still `Direct` or
/// `Forming`. If that happens, the adjacency keyspace + table get
/// registered locally only; followers never learn about them and
/// reject every adjacency `MutationForward` with
/// "table not registered: system_graph_<ks>.adjacency".
///
/// Including `system_graph_*` here lets the leader re-fire those
/// `CreateKeyspace` + `CreateTable` ops through Raft on Cluster-mode
/// transition, which propagates them to every replica's state
/// machine and storage engine.
/// Rerun this node's bootstrap after a restart found it `Joining` with no
/// verified bootstrap record (P0-4). Success records completion and promotes
/// the node; failure leaves it `Joining` and is logged by
/// [`super::data_movement::bootstrap_verified`]. Nothing here promotes on
/// error.
async fn rerun_local_bootstrap(
    local_node_id: u64,
    raft: Arc<crate::raft::FerrosRaft>,
    peer_manager: Arc<ferrosa_net::peer::PeerManager>,
    ring_holder: Arc<arc_swap::ArcSwap<Option<Arc<crate::ring::TokenRing>>>>,
    storage: Arc<ferrosa_storage::engine::StorageEngine>,
    schema: &ferrosa_schema::Schema,
) {
    let Some(ring) = ring_holder.load_full().as_ref().clone() else {
        tracing::error!(
            local = local_node_id,
            "cannot rerun bootstrap: no token ring; the node stays Joining"
        );
        return;
    };
    let tables = match super::data_movement::replicated_tables(&schema.snapshot()) {
        Ok(tables) => tables,
        Err(e) => {
            tracing::error!(
                local = local_node_id,
                %e,
                "cannot rerun bootstrap: table replication unknown; the node stays Joining"
            );
            return;
        }
    };
    tracing::warn!(
        local = local_node_id,
        tables = tables.len(),
        "this node is Joining with no verified bootstrap record; rerunning its bootstrap"
    );
    let executor = super::data_movement::bootstrap_executor(
        storage,
        peer_manager.clone(),
        &ring,
        local_node_id,
    );
    let proposer = super::data_movement::ForwardingProposer {
        raft,
        peer_manager,
        ring: ring_holder,
        // Membership commands change no schema: carry the node's CURRENT
        // version, never a fresh random one (t_7dda9421).
        schema_version: schema.snapshot().version,
    };
    if let Err(e) = super::data_movement::bootstrap_verified(
        &proposer,
        &ring,
        local_node_id,
        &tables,
        &executor,
    )
    .await
    {
        // Covers a failed proposal of the record or the promotion too, which
        // `bootstrap_verified` returns without logging.
        tracing::error!(
            local = local_node_id,
            %e,
            "bootstrap rerun did not complete; the node stays Joining until the next restart"
        );
    }
}

pub(super) fn keyspace_needs_cluster_replay(name: &str) -> bool {
    !ferrosa_schema::is_system_keyspace(name)
}

/// Resolve the formation replication factor from the current schema.
///
/// Reads all user keyspaces (non-system) from `schema` and returns the
/// maximum RF across them.  For `NetworkTopologyStrategy`, uses the
/// per-DC factor for `local_dc` if present; otherwise sums all DC values.
/// Returns `default_rf` (typically 1 or 3) when there are no user keyspaces.
///
/// This must NOT hardcode 1 — the caller is responsible for emitting a
/// WARN when the cluster does not yet have enough nodes to satisfy this RF.
pub(super) fn resolve_formation_rf(
    schema: &ferrosa_schema::Schema,
    local_dc: &str,
    default_rf: usize,
) -> usize {
    let snapshot = schema.snapshot();
    let mut max_rf = default_rf;

    for (name, ks) in &snapshot.keyspaces {
        if ferrosa_schema::is_system_keyspace(name) {
            continue;
        }
        let rf = match ks.replication.strategy.as_str() {
            "SimpleStrategy" => ks
                .replication
                .options
                .get("replication_factor")
                .and_then(|v| v.parse::<usize>().ok())
                .unwrap_or(1),
            "NetworkTopologyStrategy" => {
                if let Some(dc_rf) = ks.replication.options.get(local_dc) {
                    dc_rf.parse::<usize>().unwrap_or(1)
                } else {
                    // Sum all DCs, skipping the "class" meta-key.
                    ks.replication
                        .options
                        .iter()
                        .filter(|(k, _)| k.as_str() != "class")
                        .filter_map(|(_, v)| v.parse::<usize>().ok())
                        .sum()
                }
            }
            _ => 1,
        };
        if rf > max_rf {
            max_rf = rf;
        }
    }

    max_rf
}

/// Drain a DDL queue (W1.14, P0-1 hazard).
///
/// On the leader-elected path of `transition_to_cluster` we replay
/// every operation queued during the Forming state.  Naive `try_recv`
/// loops drop ops sent *during* the drain (a sender that loaded the
/// `DdlPath::Forming` Arc just before the swap to `Cluster` and
/// hadn't yet completed the send).  This helper waits until the
/// channel has been observed empty `REQUIRED_CONSECUTIVE_EMPTY` times
/// in a row, with a `COOL_DOWN` delay between probes, capped by a
/// hard wall-clock deadline.  This gives in-flight `Forming` senders
/// up to `COOL_DOWN * REQUIRED_CONSECUTIVE_EMPTY` (= 150 ms) to land.
///
/// Generic over the op-processor `F` so unit tests can substitute a
/// counter without spinning up a Raft.
pub(super) async fn drain_ddl_queue<Op, F, Fut>(
    mut rx: tokio::sync::mpsc::Receiver<Op>,
    mut process: F,
) -> usize
where
    F: FnMut(Op) -> Fut,
    Fut: std::future::Future<Output = crate::error::Result<()>>,
{
    const COOL_DOWN: std::time::Duration = std::time::Duration::from_millis(50);
    const REQUIRED_CONSECUTIVE_EMPTY: usize = 3;
    const HARD_DEADLINE: std::time::Duration = std::time::Duration::from_secs(5);

    let mut replayed = 0usize;
    let drain_deadline = tokio::time::Instant::now() + HARD_DEADLINE;
    let mut consecutive_empty = 0usize;

    while consecutive_empty < REQUIRED_CONSECUTIVE_EMPTY
        && tokio::time::Instant::now() < drain_deadline
    {
        match rx.try_recv() {
            Ok(op) => {
                consecutive_empty = 0;
                if let Err(e) = process(op).await {
                    tracing::warn!(%e, "drain_ddl_queue: process failed");
                } else {
                    replayed += 1;
                }
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {
                consecutive_empty += 1;
                tokio::time::sleep(COOL_DOWN).await;
            }
            Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                break;
            }
        }
    }
    replayed
}

/// W6.3: per-DC log directory layout.
///
/// Each DC's Raft log lives in `raft_data_dir/<dc-name>/`, isolated
/// from any other DC running on the same physical disk. Single-DC
/// deployments transparently land under
/// `raft_data_dir/<DEFAULT_DC_NAME>/` — readers tolerant to legacy
/// `raft_data_dir/` layouts must migrate at upgrade (ADR-015 R3).
/// Where this node's Raft state lives, from config alone.
///
/// Extracted so startup and runtime cannot disagree about the path. The
/// cluster-membership marker is written by `transition_to_cluster` and read
/// before any peer connects; if those two computed the directory differently
/// the marker would be written where nobody looks, and the node would forget
/// it was a member -- the exact bug this is fixing, reintroduced by a
/// duplicated expression.
impl ModeController {
    pub(super) fn bind_raft_recovery_admission(
        &self,
        state_machine: &mut FerrosStateMachine,
        log_store: &mut SledLogStore,
    ) {
        state_machine.set_recovery_admission(Arc::clone(&self.recovery_admission));
        log_store.set_recovery_admission(Arc::clone(&self.recovery_admission));
    }

    /// Move a stranded Raft directory aside and start a clean one, keeping the
    /// `cluster-member` marker.
    ///
    /// The marker has to survive. It is what tells the restarted node it was a
    /// cluster member, so it comes back as `DegradedCluster` -- refusing
    /// queries until it has real data -- instead of forming a fresh pair on
    /// top of a cluster it is still a committed member of. Losing it here
    /// would turn a recoverable strand into the split brain the deployment
    /// mode work exists to prevent.
    ///
    /// The old directory is retained rather than deleted: it is the only
    /// evidence of how the node got stranded.
    pub(crate) fn reset_unusable_raft_state(
        raft_dir: &std::path::Path,
    ) -> std::io::Result<Option<std::path::PathBuf>> {
        let marker = raft_dir.join(DeploymentMode::CLUSTER_MEMBER_MARKER);
        let saved_marker = read_cluster_member_marker(&marker)?;

        let counts = crate::raft::log_store::SledLogStore::reset(raft_dir)
            .map_err(|e| std::io::Error::other(e.to_string()))?;

        if let Some(saved) = saved_marker {
            restore_cluster_member_marker_atomic(raft_dir, &saved)?;
        }

        Ok(counts.backup_path)
    }
}

pub fn resolve_raft_dir(config: &crate::config::ClusterConfig) -> std::path::PathBuf {
    configured_raft_dir(config)
        .unwrap_or_else(|| raft_log_dir_for_dc(&default_raft_base(), &config.data_center))
}

/// Where this config *says* its Raft state lives, if it says at all.
///
/// `None` means neither `raft_data_dir` nor `FERROSA_DATA_DIR` was set and the
/// caller would be falling back to the compiled-in `/var/lib/ferrosa`.
///
/// The distinction matters for decisions that read the filesystem to work out
/// what this node *is*. `ModeController::new` consults the `cluster-member`
/// marker to decide whether to come up as a returning cluster member, and with
/// a default-constructed config that lookup lands on a machine-global path --
/// so a controller's initial mode, and therefore whether it will serve
/// queries, would depend on ambient host state rather than on its
/// configuration. Unit tests build controllers with `ClusterConfig::default()`
/// all the time; on a host with `FERROSA_DATA_DIR` exported, or where
/// `/var/lib` is unreadable (`was_cluster_member` deliberately assumes
/// membership on an unreadable marker), they would silently start in a
/// different mode than the one they assert.
pub fn configured_raft_dir(config: &crate::config::ClusterConfig) -> Option<std::path::PathBuf> {
    let local_dc = config.data_center.clone();
    let base = match config.raft_data_dir_for_dc(&local_dc) {
        Some(dir) => dir,
        None => std::path::Path::new(&std::env::var("FERROSA_DATA_DIR").ok()?).join("raft"),
    };
    Some(raft_log_dir_for_dc(&base, &local_dc))
}

fn default_raft_base() -> std::path::PathBuf {
    std::path::Path::new(
        &std::env::var("FERROSA_DATA_DIR").unwrap_or_else(|_| "/var/lib/ferrosa".into()),
    )
    .join("raft")
}

pub fn raft_log_dir_for_dc(base: &std::path::Path, dc_name: &str) -> std::path::PathBuf {
    base.join(dc_name)
}

/// Resolve the DC to commit for a peer in this node's topology.
///
/// The announced DC is the authority: a peer that told us it lives in `dc2`
/// must never be recorded under OUR DC. Peers that announced nothing (an
/// older peer mid-rolling-upgrade, or none configured) fall back to the local
/// DC — the behaviour before DC advertisement existed, so classifying them
/// cannot change an existing single-DC cluster.
///
/// This is deliberately the same rule [`partition_peers_by_dc`] applies, so a
/// peer's ring entry and its voter classification cannot disagree.
pub fn dc_for_peer(
    host_id: uuid::Uuid,
    peer_dcs: &std::collections::HashMap<uuid::Uuid, String>,
    local_dc: &str,
) -> String {
    match peer_dcs.get(&host_id) {
        Some(dc) if !dc.trim().is_empty() => dc.clone(),
        _ => local_dc.to_string(),
    }
}

/// Resolved (data_center, rack) for a peer, as committed into topology.
pub type PeerTopology = (String, String);

/// Resolve the `(dc, rack)` to commit for a peer.
///
/// The peer's announced values win and absent ones fall back to the local
/// node's — the single rule every producer (initial ring, recovered-topology
/// refresh, seed join, membership admission) shares, so no two sites can
/// disagree and no peer is ever recorded under another node's topology.
pub fn peer_topology(
    host_id: uuid::Uuid,
    peer_dcs: &std::collections::HashMap<uuid::Uuid, String>,
    peer_racks: &std::collections::HashMap<uuid::Uuid, String>,
    local_dc: &str,
    local_rack: &str,
) -> PeerTopology {
    let dc = dc_for_peer(host_id, peer_dcs, local_dc);
    let rack = match peer_racks.get(&host_id) {
        Some(rack) if !rack.trim().is_empty() => rack.clone(),
        _ => local_rack.to_string(),
    };
    (dc, rack)
}

/// The `NodeInfo` the seed commits for one peer it is admitting
/// (`transition_to_cluster`'s seed-join loop, after leader election).
///
/// Split out of that loop for the same reason
/// [`build_recovered_topology_refresh_plan`] is a free function: the loop only
/// runs after a real `raft.initialize()` + leader election across a live
/// multi-node cluster, so the rule it applies — a peer is committed under THE
/// PEER's announced dc/rack — is not otherwise reachable from a test.
///
/// It resolves both halves through [`peer_topology`], the single rule the ring
/// build and the recovered-topology refresh also use, so a peer's committed
/// membership and its ring entry cannot disagree.
pub(super) fn seed_join_node_info(
    peer_uuid: uuid::Uuid,
    addr: SocketAddr,
    peer_internode_broadcast: Option<&str>,
    peer_cql_broadcast: Option<String>,
    peer_dcs: &std::collections::HashMap<uuid::Uuid, String>,
    peer_racks: &std::collections::HashMap<uuid::Uuid, String>,
    // The local node's own (data_center, rack) - the fallback for a peer that
    // announced neither. Grouped as a tuple so the parameter list stays cohesive.
    local_topology: (&str, &str),
) -> crate::raft::NodeInfo {
    let (local_dc, local_rack) = local_topology;
    let (data_center, rack) = peer_topology(peer_uuid, peer_dcs, peer_racks, local_dc, local_rack);
    crate::raft::NodeInfo {
        host_id: peer_uuid,
        addr: super::membership::node_info_addr(addr, peer_internode_broadcast),
        data_center,
        rack,
        state: crate::raft::NodeState::Normal,
        cql_broadcast: peer_cql_broadcast,
    }
}

/// W6.3: partition a `(host_id, addr)` peer list by DC, given a lookup
/// table from `host_id` to DC name. Peers not present in `dcs` default
/// to `local_dc` — this preserves single-DC behavior when no per-peer
/// DC metadata has been published.
///
/// Returns `(local_dc_peers, other_dcs)` where `other_dcs` groups
/// non-local peers by DC name. Local-DC voters drive Raft membership;
/// non-local-DC peers participate in cross-DC routing only (Sprint 7
/// will plumb them into Accord).
/// Result of [`partition_peers_by_dc`] — groups peers by DC.
pub type PeerDcPartition = (
    Vec<(uuid::Uuid, SocketAddr)>,
    std::collections::BTreeMap<String, Vec<(uuid::Uuid, SocketAddr)>>,
);

pub fn partition_peers_by_dc(
    peers: &[(uuid::Uuid, SocketAddr)],
    dcs: &std::collections::HashMap<uuid::Uuid, String>,
    local_dc: &str,
) -> PeerDcPartition {
    let mut local = Vec::new();
    let mut others: std::collections::BTreeMap<String, Vec<(uuid::Uuid, SocketAddr)>> =
        std::collections::BTreeMap::new();
    for (uuid, addr) in peers {
        let dc = dc_for_peer(*uuid, dcs, local_dc);
        if dc == local_dc {
            local.push((*uuid, *addr));
        } else {
            others.entry(dc).or_default().push((*uuid, *addr));
        }
    }
    (local, others)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_recovered_topology_refresh_plan(
    local_host_id: uuid::Uuid,
    local_addr: String,
    local_cql_broadcast: Option<String>,
    data_center: &str,
    rack: &str,
    peers: &[(uuid::Uuid, SocketAddr)],
    peer_cql_broadcasts: &std::collections::HashMap<uuid::Uuid, Option<String>>,
    peer_internode_broadcasts: &std::collections::HashMap<uuid::Uuid, Option<String>>,
    peer_dcs: &std::collections::HashMap<uuid::Uuid, String>,
    peer_racks: &std::collections::HashMap<uuid::Uuid, String>,
) -> Vec<crate::raft::NodeInfo> {
    let mut plan = Vec::with_capacity(peers.len() + 1);
    plan.push(crate::raft::NodeInfo {
        host_id: local_host_id,
        addr: local_addr,
        data_center: data_center.to_string(),
        rack: rack.to_string(),
        state: crate::raft::NodeState::Normal,
        cql_broadcast: local_cql_broadcast,
    });
    for (peer_uuid, addr) in peers {
        // Prefer the re-resolvable advertised internode hostname; fall back to
        // the observed connection IP only when no hostname was advertised.
        let peer_internode_broadcast = peer_internode_broadcasts.get(peer_uuid).cloned().flatten();
        let node_addr =
            super::membership::node_info_addr(*addr, peer_internode_broadcast.as_deref());
        // The refresh commits THE PEER's DC/rack. Re-authoring it under our own
        // would silently undo every correct ring entry on the first leader
        // restart with recovered topology, re-enabling the LOCAL_QUORUM bug.
        let (peer_dc, peer_rack) =
            peer_topology(*peer_uuid, peer_dcs, peer_racks, data_center, rack);
        plan.push(crate::raft::NodeInfo {
            host_id: *peer_uuid,
            addr: node_addr,
            data_center: peer_dc,
            rack: peer_rack,
            state: crate::raft::NodeState::Normal,
            cql_broadcast: peer_cql_broadcasts.get(peer_uuid).cloned().flatten(),
        });
    }
    plan
}

pub(super) fn build_recovered_topology_token_repair_plan(
    refresh_plan: &[crate::raft::NodeInfo],
    num_tokens: usize,
) -> Vec<(u64, Vec<crate::raft::Token>)> {
    refresh_plan
        .iter()
        .map(|node_info| {
            let node_id = uuid_to_node_id(node_info.host_id);
            (
                node_id,
                crate::controller::token::deterministic_tokens_for_node(node_id, num_tokens),
            )
        })
        .collect()
}

pub(super) fn build_initial_raft_members(
    local_host_id: uuid::Uuid,
    local_addr: SocketAddr,
    peers: &[(uuid::Uuid, SocketAddr)],
) -> std::collections::BTreeMap<u64, openraft::BasicNode> {
    let local_node_id = uuid_to_node_id(local_host_id);
    let mut members = std::collections::BTreeMap::new();
    members.insert(
        local_node_id,
        openraft::BasicNode {
            addr: local_addr.to_string(),
        },
    );
    for (peer_uuid, addr) in peers {
        let peer_node_id = uuid_to_node_id(*peer_uuid);
        members.insert(
            peer_node_id,
            openraft::BasicNode {
                addr: addr.to_string(),
            },
        );
    }
    members
}

pub(super) fn build_raft_members_from_node_info(
    nodes: &[crate::raft::NodeInfo],
) -> std::collections::BTreeMap<u64, openraft::BasicNode> {
    nodes
        .iter()
        .map(|node| {
            (
                uuid_to_node_id(node.host_id),
                openraft::BasicNode {
                    addr: node.addr.clone(),
                },
            )
        })
        .collect()
}

pub(super) fn membership_addresses_need_repair(
    current: &std::collections::BTreeMap<u64, openraft::BasicNode>,
    desired: &std::collections::BTreeMap<u64, openraft::BasicNode>,
) -> bool {
    desired.iter().any(|(node_id, desired_node)| {
        !desired_node.addr.is_empty()
            && current
                .get(node_id)
                .is_none_or(|current_node| current_node.addr != desired_node.addr)
    })
}

impl ModeController {
    /// Send a `ClusterInvite` to a single peer with the current cluster's
    /// known peer list (everyone except the recipient). Used when a peer
    /// connects (or reconnects) after this node has already finished its
    /// pair → forming → cluster transition: the original one-shot invite
    /// from `transition_to_cluster` is long gone, but the new peer still
    /// needs to learn about the cluster so it can transition out of pair
    /// mode and register its Raft handlers.
    ///
    /// Without this, recreating any single node post-cluster-formation
    /// silently breaks Raft quorum forever — the recreated node stays
    /// in pair mode, the leader's elections fail (no votes), and reads
    /// at LOCAL_QUORUM time out.
    pub(crate) fn send_cluster_invite_to(&self, recipient: Uuid) {
        let pm_guard = self.peer_manager.load();
        let Some(pm) = pm_guard.as_ref().as_ref().cloned() else {
            return;
        };
        let local_host_id = self.local_host_id;
        let connected_peers = self.connected_peers.load_full();
        let Some(plan) =
            super::invite::plan_reconnect_invite(super::invite::ReconnectInvitePlanInput {
                local_host_id,
                local_addr: Some(self.net_config.broadcast_addr),
                recipient,
                connected_peers: &connected_peers,
            })
        else {
            return;
        };
        let reserved_at = std::time::Instant::now();
        {
            let mut recent = self.recent_reconnect_invites.lock();
            if !super::invite::reserve_reconnect_invite(
                &mut recent,
                recipient,
                reserved_at,
                super::CLUSTER_RECONNECT_INVITE_COOLDOWN,
                super::MAX_CONNECTED_PEERS,
            ) {
                tracing::debug!(peer = %recipient, "ClusterInvite delivery suppressed by reconnect cooldown");
                return;
            }
        }
        let invite = Message::ClusterInvite {
            initiator: plan.initiator,
            peers: plan.peers,
        };
        let pm_clone = pm.clone();
        let recent_invites = self.recent_reconnect_invites.clone();
        self.spawn_tracked(async move {
            let mut last_error = None;
            for attempt in 0..10 {
                match pm_clone.send(recipient, invite.clone(), Lane::Data).await {
                    Ok(_) => {
                        tracing::info!(
                            peer = %recipient,
                            "ClusterInvite delivered (cluster-mode reconnect)"
                        );
                        return;
                    }
                    Err(e) => {
                        if attempt < 9 {
                            tracing::debug!(
                                peer = %recipient, attempt, %e,
                                "ClusterInvite delivery retry (cluster-mode reconnect)"
                            );
                            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        }
                        last_error = Some(e.to_string());
                    }
                }
            }

            // Report the reason, and give the cooldown back.
            //
            // This branch used to log a WARN without the error -- the retries
            // carried `%e` at debug, which is off by default, so operators
            // learned that delivery failed and never why. The peer this invite
            // was for cannot join the cluster without it, and the function's
            // own doc comment says as much: failing here "silently breaks Raft
            // quorum forever".
            //
            // Releasing the reservation matters as much as the log line.
            // Nothing re-triggers an invite except a peer-connect event, and
            // the reservation taken above would suppress the next one for the
            // rest of the cooldown -- so a single failed delivery could strand
            // a peer in Pair mode indefinitely, which is what happened to
            // node1 on 2026-08-20.
            tracing::warn!(
                peer = %recipient,
                error = last_error.as_deref().unwrap_or("unknown"),
                "ClusterInvite delivery failed after 10 attempts (cluster-mode \
                 reconnect); this peer cannot join until an invite reaches it. \
                 Releasing the cooldown so the next peer event can retry."
            );
            super::invite::release_reconnect_invite(
                &mut recent_invites.lock(),
                recipient,
                reserved_at,
            );
        });
    }

    /// Transition from Pair to Forming: broadcast ClusterInvite and prepare
    /// for mesh formation. Does NOT initialize Raft — that happens in
    /// `transition_to_cluster` after all peers are connected.
    pub(super) fn transition_to_forming(&self, peers: Vec<(Uuid, SocketAddr)>) {
        // Boot-state gate: must precede `try_transition_mode(Forming)` so a
        // deferred transition never leaves the node labelled Forming with no
        // Raft behind it. See [`ModeController::defer_consensus_until_boot_state`].
        if self.defer_transition_if_boot_loading(&peers) {
            return;
        }
        if self.peer_manager.load().is_none() {
            tracing::error!("cannot transition to forming: peer_manager not set");
            return;
        }

        self.try_transition_mode(DeploymentMode::Forming);
        // Record committed cluster size for quorum calculations (peers + self).
        self.committed_cluster_size
            .store(peers.len() + 1, std::sync::atomic::Ordering::Relaxed);
        // Queue DDL during formation — operations are replayed after Raft leader
        // election instead of being rejected (FMEA F3).
        let (ddl_tx, ddl_rx) =
            tokio::sync::mpsc::channel(crate::ddl_path::FORMING_DDL_QUEUE_CAPACITY);
        *self.ddl_queue_rx.lock() = Some(ddl_rx);
        self.ddl_path
            .store(Arc::new(DdlPath::Forming { queue: ddl_tx }));
        self.formation_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.seen_invite_initiators.lock().clear();
        tracing::info!(
            peer_count = peers.len(),
            epoch = self
                .formation_epoch
                .load(std::sync::atomic::Ordering::Relaxed),
            "mode transition: pair -> forming (broadcasting ClusterInvite)"
        );

        // ClusterInvite delivery moved into the Raft init task (transition_to_cluster)
        // to ensure invites arrive before elections start.

        // Record when we entered Forming — the timeout check happens in the
        // Raft init background task (transition_to_cluster) and also in
        // on_peer_connected if mode is still Forming.
        // The actual timeout logic is inside transition_to_cluster's leader
        // election poll: if election doesn't complete in 30s AND formation
        // timeout is exceeded, the mode reverts to Pair.

        // Now proceed to cluster transition with all known peers.
        // In the future, this will wait for mesh completion before Raft init.
        // For now, proceed immediately (matches current behavior).
        self.transition_to_cluster(peers);
    }

    /// Initialise this DC's Raft group once its declared membership is complete and
    /// this node is that DC's seed.
    ///
    /// CL-76: the peer that COMPLETES a DC's membership usually arrives after this node
    /// entered cluster mode — and at the earlier point the node knew no same-DC peer, so
    /// it correctly did not claim the seed role (see `should_claim_seed_role`) and no
    /// group was initialised. Without this, nobody in such a DC ever calls
    /// `raft.initialize`, and the DC waits for a leader that will never be elected.
    ///
    /// Deliberately does NOT re-enter [`Self::transition_to_cluster`]: that path gates the
    /// initialise on `should_initialize_seed_membership`, whose `has_recovered_topology_state`
    /// term is already true for a node that has transitioned once, so a second transition
    /// can never initialise (measured on the six-process test: 15 transitions, zero
    /// `raft.initialize` calls). It initialises the group that ALREADY EXISTS instead, and
    /// claims the attempt once by CAS so a burst of peer events cannot churn formation.
    ///
    /// Idempotent: a group with any voter is left alone, and the ordinary path owns it
    /// from then on.
    pub(super) fn initialise_local_group_if_complete(
        &self,
        peers: &[(Uuid, std::net::SocketAddr)],
    ) {
        let mode_ok = matches!(self.mode(), DeploymentMode::Cluster);
        let raft = self.raft();
        let voters = raft.as_ref().map(|r| {
            r.metrics()
                .borrow()
                .membership_config
                .membership()
                .voter_ids()
                .count()
        });
        tracing::debug!(
            mode = ?self.mode(),
            mode_ok,
            has_raft = raft.is_some(),
            voters = ?voters,
            "CL-76: late-initialise entry"
        );
        if !mode_ok {
            return;
        }
        let Some(raft) = raft else {
            return;
        };
        if voters.unwrap_or(0) > 0 {
            return;
        }
        let local_dc = self.config.data_center.clone();
        let peer_dcs = self.peer_dcs_snapshot();
        let (local_peers, _) = partition_peers_by_dc(peers, &peer_dcs, &local_dc);
        let is_highest = local_peers
            .iter()
            .map(|(id, _)| *id)
            .chain(std::iter::once(self.local_host_id))
            .max()
            == Some(self.local_host_id);
        let claimable = should_claim_seed_role(
            self.config.expected_cluster_size,
            local_peers.len(),
            is_highest,
        );
        tracing::debug!(
            local_dc = %local_dc,
            connected = peers.len(),
            local_peers = local_peers.len(),
            is_highest,
            expected = self.config.expected_cluster_size,
            claimable,
            "CL-76: late-initialise check"
        );
        if !claimable {
            return;
        }
        // Lock-free single-claim: at most one initialise in flight, no mutex on the
        // peer-event path.
        if self
            .seed_initialisation_claimed
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
            )
            .is_err()
        {
            return;
        }
        let members = build_initial_raft_members(
            self.local_host_id,
            self.net_config.broadcast_addr,
            &local_peers,
        );
        tracing::info!(
            local_dc = %local_dc,
            members = members.len(),
            "CL-76: this DC's declared membership is complete and this node is its seed \
             — initialising the group now"
        );
        let claim = self.seed_initialisation_claimed.clone();
        self.spawn_tracked(async move {
            if let Err(e) = raft.initialize(members).await {
                tracing::warn!(
                    %e,
                    "CL-76: late raft.initialize failed — releasing the claim so a later \
                     peer event can retry (an 'already initialised' error is benign)"
                );
                claim.store(false, std::sync::atomic::Ordering::Release);
            }
        });
    }

    /// This node's per-DC Raft directory: the log store, the persisted
    /// snapshot and, beside it, the recovery journal.
    pub(super) fn local_raft_dir(&self) -> std::path::PathBuf {
        let local_dc = &self.config.data_center;
        let raft_base = if let Some(dir) = self.config.raft_data_dir_for_dc(local_dc) {
            dir
        } else {
            let data_dir =
                std::env::var("FERROSA_DATA_DIR").unwrap_or_else(|_| "/var/lib/ferrosa".into());
            std::path::Path::new(&data_dir).join("raft")
        };
        raft_log_dir_for_dc(&raft_base, local_dc)
    }

    /// 4. TokenRing with deterministic initial token assignment
    /// 5. ClusterCoordinator for replica-aware writes
    /// 6. Swaps write path, DDL path, and cluster state atomically
    pub(super) fn transition_to_cluster(&self, peers: Vec<(Uuid, SocketAddr)>) {
        // Repeated peer discovery must retain the existing session and its file leases.
        if let Some(preparation) = self
            .repair_preparations
            .lock()
            .get(&crate::raft::RaftGroupId::for_dc(&self.config.data_center))
        {
            match preparation {
                crate::raft::recovery_session::RepairPreparationState::Pending => {
                    tracing::debug!("Raft repair preparation is still draining")
                }
                crate::raft::recovery_session::RepairPreparationState::Prepared(active) => {
                    tracing::debug!(epoch = active.epoch, required_snapshot_index = active.preparation.required_snapshot_index, committed_target = ?active.preparation.committed_target, "Raft repair awaits verified installation")
                }
                crate::raft::recovery_session::RepairPreparationState::Failed(reason) => {
                    tracing::warn!(%reason, "Raft repair preparation remains quarantined")
                }
            }
            return;
        }

        // A node whose cluster was dissolved into a pair never runs Raft again
        // (t_47bbeb66): rebuilding it from the persisted log would rejoin the
        // old group beside the pair.
        if let Some(reason) = self.raft_start_refusal() {
            tracing::error!(%reason, "refusing to start Raft");
            return;
        }
        // Boot-state gate: the internode listener binds before the boot-time
        // object-store work, so a peer can reconnect while that work is still
        // running. Do not start Raft (elections) until the node holds the state
        // it is required to hold; the request is re-driven once boot completes.
        // See [`ModeController::defer_consensus_until_boot_state`].
        if self.defer_transition_if_boot_loading(&peers) {
            return;
        }
        // RE-ENTRY CHECK, here and not at the end of this function.
        //
        // It used to live only beside the `try_transition_mode(Cluster)` swap
        // below, 345 lines AFTER `open_raft_log_store_with_recovery`. That is 345
        // lines too late: a second transition re-opened the sled Raft directory
        // the first one's Raft already held and only then discovered the mode
        // could not move. Two `ClusterInvite` copies that arrive together (0.34 ms
        // apart on a real 3-node start) did exactly that, and the second one
        // dead-ended the node in Forming with no Raft (CL-25, t_4e9a3e61). The
        // bounded re-open schedule added for that give-up now makes it worse
        // rather than better: a re-open can SUCCEED and install a second Raft over
        // the first one's store.
        //
        // Refuse before any of the work: nothing below this line runs for a node
        // that is already a cluster member, so the sled directory is never touched.
        // The modes that MUST still transition are unaffected —
        // `can_transition_to(Cluster)` allows Standalone, Pair, Forming,
        // DegradedPair and DegradedCluster (the rejoin path that rebuilds Raft from
        // persisted state, `RejoinClusterWithRaftInit`), and refuses only Cluster.
        let current = self.mode();
        if current == DeploymentMode::Cluster {
            tracing::error!(
                %current,
                "refusing a second cluster transition: this node is already a cluster member \
                 and its Raft holds the log store; re-opening it would race that sled \
                 directory lock (CL-25)"
            );
            return;
        }
        if !current.can_transition_to(DeploymentMode::Cluster) {
            tracing::error!(
                %current,
                target = %DeploymentMode::Cluster,
                "refusing illegal mode transition; staying in the current mode"
            );
            return;
        }
        if self.raft().is_some() {
            tracing::error!(
                %current,
                "refusing a second cluster transition: this node already runs a Raft instance; \
                 a second one would re-open the log store the first holds (CL-25)"
            );
            return;
        }
        // Every path into the cluster shape must be able to RECEIVE the
        // leader's schema snapshot (`spawn_schema_snapshot_push`). This used to
        // be registered only on the formation-timeout branch, so a returning
        // member that rejoined on quorum (`RejoinClusterWithRaftInit`), or a
        // node that formed normally, dropped every push with
        // `no handler registered msg_type=PairSchemaSync` (t_107a4431).
        // Registered before any Raft work, so it exists by the time a leader
        // can know about this node.
        self.registry.register(
            MsgType::PairSchemaSync,
            Arc::new(PairSchemaSyncHandler::for_cluster(
                self.schema.clone(),
                self.storage.clone(),
                // In the cluster shape this node only ever RECEIVES the
                // leader's schema here, so it is a receiver.
                Arc::new(ArcSwap::from_pointee(crate::pair::PairRole::Secondary)),
            )),
        );
        // `peers` are internode addresses as tracked in `connected_peers`: the
        // address dialled for an outbound peer, the resolved advertised
        // address for an inbound one. They used to be rewritten to each
        // peer's IP plus OUR port, which put every co-located peer at our own
        // address in the ring (t_7c01df7e).
        let phase_runner = super::bootstrap::runner::BootstrapPhaseRunner::canonical();
        tracing::debug!(
            phase_count = phase_runner.phase_order().len(),
            "transition_to_cluster: bootstrap phase runner selected"
        );

        // ADR-015: partition the peer set by DC. Only same-DC
        // peers participate in this node's Raft group; cross-DC peers
        // are tracked in the controller's connected_peers map for
        // future Accord routing but are not voters here.
        //
        // Backward-compat: peers with no recorded DC default to the
        // local DC, so existing single-DC clusters keep their full
        // peer list as voters unchanged.
        let local_dc = self.config.data_center.clone();
        let peer_dc_map = self.peer_dcs_snapshot();
        let (peers, cross_dc_peers) = partition_peers_by_dc(&peers, &peer_dc_map, &local_dc);
        if !cross_dc_peers.is_empty() {
            tracing::info!(
                local_dc = %local_dc,
                local_voters = peers.len(),
                cross_dc_count = cross_dc_peers.values().map(|v| v.len()).sum::<usize>(),
                "transition_to_cluster: cross-DC peers excluded from local Raft group; Accord cross-DC routing is deferred"
            );
        }
        let peer_manager = match &**self.peer_manager.load() {
            Some(pm) => pm.clone(),
            None => {
                tracing::error!("cannot transition to cluster: peer_manager not set");
                return;
            }
        };
        let peer_cql_broadcasts: std::collections::HashMap<Uuid, Option<String>> = peers
            .iter()
            .map(|(peer_uuid, _)| {
                (
                    *peer_uuid,
                    peer_manager.get_peer_cql_broadcast_sync(*peer_uuid),
                )
            })
            .collect();
        // Parallel map of advertised internode-broadcast hostnames so the
        // recovered-topology refresh commits re-resolvable hostnames (not frozen
        // IPs) for peers, matching what trigger_cluster_join commits on join.
        let peer_internode_broadcasts: std::collections::HashMap<Uuid, Option<String>> = peers
            .iter()
            .map(|(peer_uuid, _)| {
                (
                    *peer_uuid,
                    peer_manager.get_peer_internode_broadcast_sync(*peer_uuid),
                )
            })
            .collect();
        let peer_racks = self.peer_racks_snapshot();

        // Determine whether this node is the seed (responsible for calling
        // raft.initialize()). The seed is the node with the highest UUID among
        // ALL cluster members (self + all peers). We must include self in the
        // comparison to handle the case where the ClusterInvite's peer list
        // does not include the initiator — without this, a node that only sees
        // a subset of peers can incorrectly believe it is the seed (RC-3 race).
        let mut all_member_uuids: Vec<uuid::Uuid> = peers.iter().map(|(id, _)| *id).collect();
        all_member_uuids.push(self.local_host_id);
        let max_uuid = all_member_uuids.iter().max().copied().unwrap_or_default();
        // CL-76: `max({self}) == self` is vacuously true, so the role is claimed only
        // from a COMPLETE membership for this DC — see `should_claim_seed_role`.
        let was_seed = should_claim_seed_role(
            self.config.expected_cluster_size,
            peers.len(),
            self.local_host_id == max_uuid,
        );
        if !was_seed && self.local_host_id == max_uuid {
            tracing::info!(
                local_dc = %self.config.data_center,
                local_peers = peers.len(),
                expected = self.config.expected_cluster_size,
                "CL-76: this node is the highest UUID but its DC's membership is not \
                 complete here yet; not claiming the seed role (a later peer event \
                 initialises the group once it is)"
            );
        }

        // Flush all memtables to SSTables before the write path switches to the
        // ClusterCoordinator. Data written in standalone/pair mode lives only in
        // node1's memtable — without flushing, token redistribution makes it
        // unreachable via the coordinator (P0 data loss bug).
        if let Err(e) = self.storage.flush_all() {
            tracing::error!(%e, "failed to flush memtables before cluster transition");
        }

        // 0. Ensure PeerManager has outbound connections to ALL peers.
        //
        // BUG FIX: When transitioning from pair → cluster, only the first peer
        // (from transition_to_pair) has a reverse outbound pool. The second peer
        // (which triggered this transition) may only have an inbound connection.
        // Raft needs to SEND to all peers, so we must create outbound pools for
        // any peer the PeerManager doesn't already know about.
        let net_cfg = self.net_config.clone();
        let local_id = self.local_host_id;
        let raft_rt_for_connect = self.raft_runtime.get().cloned();
        let data_rt_for_connect = self.data_runtime.get().cloned();
        for (peer_uuid, peer_addr) in &peers {
            if !peer_manager.has_live_peer(*peer_uuid)
                && self.admit_dial_target(*peer_uuid, *peer_addr)
            {
                let pm = peer_manager.clone();
                let cfg = net_cfg.clone();
                let uuid = *peer_uuid;
                let reverse_addr = *peer_addr;
                let raft_rt = raft_rt_for_connect.clone();
                let data_rt = data_rt_for_connect.clone();
                self.spawn_tracked(async move {
                    match PriorityPool::connect(
                        cfg,
                        local_id,
                        &reverse_addr.to_string(),
                        raft_rt,
                        data_rt,
                    )
                    .await
                    {
                        Ok(pool) => {
                            pm.add_peer((uuid, reverse_addr), pool).await;
                            tracing::info!(%uuid, %reverse_addr, "cluster: reverse connection established");
                        }
                        Err(e) => {
                            tracing::warn!(%uuid, %e, "cluster: reverse connection failed");
                        }
                    }
                });
            }
        }

        // 1. Create sled log store. W6.3 (ADR-015): per-DC subdir so a
        // node hosting multiple DCs (operator command `bootstrap-dc`,
        // W6.7) keeps each DC's log isolated. Single-DC deployments
        // land under `<base>/<local_dc>/`; on upgrade, an installer or
        // operator must migrate any existing flat-layout `raft_data_dir`
        // (ADR-015 R3). W6.8: a per-DC override
        // (`FERROSA_RAFT_DATA_DIR_<DC>`) takes precedence over the
        // node-level default.
        let raft_dir = self.local_raft_dir();
        if let Err(e) = std::fs::create_dir_all(&raft_dir) {
            tracing::error!(%e, dir = %raft_dir.display(), "failed to create per-DC raft log dir");
            return;
        }
        let mut log_store = match open_raft_log_store_with_recovery(&raft_dir) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(%e, dir = %raft_dir.display(), "failed to create Raft log store");
                return;
            }
        };
        let snapshot_path = raft_dir.join("state-machine.snapshot.bin");

        // 2. Create state machine from current schema
        let mut state_machine = FerrosStateMachine::with_side_effects_and_snapshot_path(
            self.schema.clone(),
            self.storage.clone(),
            snapshot_path,
        );
        // Join the two halves of the purge guard. The log store will not purge
        // past what this state machine reports durable; without this handshake
        // the watermark stays 0 and the guard is inert.
        state_machine.set_durable_applied_handle(log_store.durable_applied_handle());
        self.bind_raft_recovery_admission(&mut state_machine, &mut log_store);
        // Serve repairing peers from this group's committed snapshots. It is
        // registered before the quarantine check so a quarantined node answers
        // with a named refusal (its admission is closed) instead of leaving the
        // asker to time out. Raft handlers resolve the instance lazily.
        use crate::raft::handlers::LazyRaft;
        let (raft_tx, lazy_raft) = LazyRaft::channel();
        self.registry.register(
            MsgType::RaftRepairSnapshotRequest,
            Arc::new(
                crate::raft::repair_snapshot::RaftRepairSnapshotHandler::new(
                    self.config.data_center.clone(),
                    state_machine.snapshot_slot(),
                    Arc::clone(&self.recovery_admission),
                    lazy_raft.clone(),
                    crate::raft::repair_snapshot::DEFAULT_BUILD_WAIT,
                ),
            ),
        );
        self.registry.register(
            MsgType::SchemaDropRecordRequest,
            Arc::new(crate::raft::drop_record::SchemaDropRecordHandler::new(
                self.storage.clone(),
                lazy_raft.clone(),
            )),
        );
        self.registry.register(
            MsgType::SchemaAppliedRequest,
            Arc::new(crate::raft::schema_applied::SchemaAppliedHandler::new(
                lazy_raft.clone(),
            )),
        );
        let mut physical_registration = match self.physical_raft_workers.reserve(
            crate::raft::RaftGroupId::for_dc(&self.config.data_center),
            state_machine.physical_lifecycle(),
        ) {
            Ok(registration) => registration,
            Err(error) => {
                self.consensus_health
                    .fail("raft_physical_retirement", format_args!("{error}"));
                return;
            }
        };

        // A persisted snapshot that predates a committed table replacement
        // can only be ordered against the on-disk incarnation through the
        // committed entries after it (t_0a6633c5).
        state_machine.set_committed_log(log_store.committed_reader());
        let recovered_persisted_snapshot = match state_machine.recover_from_persisted_snapshot() {
            Ok(recovered) => recovered,
            Err(e) => {
                tracing::error!(%e, "refusing Raft startup after persisted snapshot recovery failed");
                self.consensus_health
                    .fail("raft_snapshot_recovery", format_args!("{e}"));
                return;
            }
        };

        if state_machine.recovery_requires_repair() {
            physical_registration.bind_log(log_store.committed_reader());
            let Some(session) = state_machine.recovery_session_handle() else {
                tracing::error!("quarantined state machine has no recovery session");
                return;
            };
            drop(state_machine);
            drop(log_store);
            let group = crate::raft::RaftGroupId::for_dc(&self.config.data_center);
            let epoch = self.recovery_admission.epoch();
            let admission = Arc::clone(&self.recovery_admission);
            let workers = Arc::clone(&self.physical_raft_workers);
            let groups = self.raft_groups.load_full();
            let preparations = Arc::clone(&self.repair_preparations);
            let changed = Arc::clone(&self.repair_preparation_changed);
            let controller = self.self_weak.get().cloned();
            preparations.lock().insert(
                group,
                crate::raft::recovery_session::RepairPreparationState::Pending,
            );
            ferrosa_net::task_pool::TaskPool::current("raft-repair-prepare").spawn(async move {
                let result = async {
                    admission
                        .drain_publications_async(epoch)
                        .await
                        .map_err(|e| e.to_string())?;
                    let retired = workers.stop_group_for_recovery(group, &groups).await?;
                    admission
                        .drain_publications_async(epoch)
                        .await
                        .map_err(|e| e.to_string())?;
                    let prepared = ferrosa_net::task_pool::TaskPool::current("raft-repair-journal")
                        .spawn_blocking(move || {
                            let preparation = session.prepare_from_retired(&retired)?;
                            Ok::<_, std::io::Error>(Arc::new(
                                crate::raft::recovery_session::ActiveRaftRepair::new(
                                    preparation,
                                    epoch,
                                    session,
                                    retired,
                                ),
                            ))
                        })
                        .await
                        .await
                        .map_err(|e| e.to_string())?
                        .map_err(|e| e.to_string())?;
                    admission
                        .drain_publications_async(prepared.epoch)
                        .await
                        .map_err(|e| e.to_string())?;
                    let record = prepared
                        .record()
                        .map_err(|e| e.to_string())?
                        .ok_or_else(|| "prepared repair journal disappeared".to_owned())?;
                    if record.retirement_scope != Some(prepared.preparation.retirement_scope) {
                        return Err("prepared repair scope changed".to_owned());
                    }
                    Ok::<_, String>(prepared)
                }
                .await;
                let prepared = result.is_ok();
                preparations.lock().insert(
                    group,
                    match result {
                        Ok(value) => {
                            crate::raft::recovery_session::RepairPreparationState::Prepared(value)
                        }
                        Err(error) => {
                            crate::raft::recovery_session::RepairPreparationState::Failed(error)
                        }
                    },
                );
                drop(groups);
                drop(workers);
                drop(preparations);
                changed.notify_waiters();
                if prepared {
                    match controller.and_then(|weak| weak.upgrade()) {
                        Some(controller) => controller.spawn_raft_repair_driver(),
                        None => tracing::error!(
                            "Raft repair prepared after its controller was dropped; \
                             no installer runs"
                        ),
                    }
                }
            });
            return;
        }

        // Reconcile the state machine against the log store's purge point
        // BEFORE openraft reads either. Two durable facts have to agree for a
        // node to restart on its own log, and until 2026-08-20 nothing checked
        // that they did -- openraft found out during re-apply and failed Fatal
        // with an index range and no cause. See `crate::raft::local_state`.
        match log_store.last_purged_log_id() {
            Ok(purge_point) => {
                // Contiguity is the third durable fact that has to agree, and the
                // one nothing checked until now: a hole leaves the applied/purged
                // pair perfectly healthy while openraft cannot replay a single
                // entry past it, so the node fails Fatal and stays down.
                let log_gap = match log_store.log_gap() {
                    Ok(gap) => gap,
                    Err(e) => {
                        tracing::warn!(%e, "failed to scan the Raft log for holes");
                        None
                    }
                };
                let classification = crate::raft::local_state::classify_local_raft_state(
                    state_machine.last_applied_index(),
                    purge_point.map(|log_id| log_id.index),
                    log_gap,
                );
                // Two shapes make the persisted log unusable, and they need the
                // SAME repair, so they are collapsed into one reason and one reset
                // rather than two copies of each.
                let unusable_reason = match classification {
                    crate::raft::local_state::LocalRaftState::StrandedBehindPurge {
                        last_applied,
                        last_purged,
                    } => Some(format!(
                        "entries {}..={} were purged before they were applied, so this \
                         node holds no copy of them",
                        last_applied + 1,
                        last_purged
                    )),
                    crate::raft::local_state::LocalRaftState::LogHasGap { from, to } => {
                        Some(format!(
                            "entries {from}..={to} are absent from the log above the purge \
                             point (a hole), so openraft cannot replay past them"
                        ))
                    }
                    crate::raft::local_state::LocalRaftState::NeedsPurgePointBaseline {
                        ..
                    } => {
                        state_machine.recover_from_purge_point(purge_point);
                        None
                    }
                    crate::raft::local_state::LocalRaftState::Usable => None,
                };

                if let Some(reason) = unusable_reason {
                    tracing::error!(
                        dir = %raft_dir.display(),
                        "local Raft state is unusable: {reason}. Resetting local Raft state \
                         (retained for inspection) and rejoining to receive a snapshot from \
                         the leader -- without this the node fails Fatal at boot and stays \
                         down while the cluster serves on the remaining peers."
                    );
                    match Self::reset_unusable_raft_state(&raft_dir) {
                        Ok(backup) => {
                            tracing::warn!(
                                backup = %backup
                                    .as_deref()
                                    .unwrap_or(std::path::Path::new("<none>"))
                                    .display(),
                                "unusable Raft state moved aside; rebuilding from the leader"
                            );
                            match SledLogStore::new(&raft_dir) {
                                Ok(fresh) => {
                                    log_store = fresh;
                                    state_machine =
                                        FerrosStateMachine::with_side_effects_and_snapshot_path(
                                            self.schema.clone(),
                                            self.storage.clone(),
                                            raft_dir.join("state-machine.snapshot.bin"),
                                        );
                                    state_machine.set_durable_applied_handle(
                                        log_store.durable_applied_handle(),
                                    );
                                    self.bind_raft_recovery_admission(
                                        &mut state_machine,
                                        &mut log_store,
                                    );
                                    physical_registration =
                                        match self.physical_raft_workers.reserve(
                                            crate::raft::RaftGroupId::for_dc(
                                                &self.config.data_center,
                                            ),
                                            state_machine.physical_lifecycle(),
                                        ) {
                                            Ok(registration) => registration,
                                            Err(error) => {
                                                self.consensus_health.fail(
                                                    "raft_physical_retirement",
                                                    format_args!("{error}"),
                                                );
                                                return;
                                            }
                                        };
                                }
                                Err(e) => {
                                    tracing::error!(
                                        %e,
                                        "failed to recreate Raft log store after reset"
                                    );
                                    return;
                                }
                            }
                        }
                        Err(e) => {
                            tracing::error!(
                                %e,
                                "could not reset unusable Raft state; this node cannot \
                                 rejoin and needs operator repair"
                            );
                            return;
                        }
                    }
                }
            }
            Err(e) => tracing::warn!(%e, "failed to read last_purged from log store"),
        }

        if !state_machine.has_topology_state() {
            match log_store.recover_topology_state() {
                Ok(topology) if !topology.members.is_empty() || !topology.token_map.is_empty() => {
                    tracing::warn!(
                        member_count = topology.members.len(),
                        token_count = topology.token_map.len(),
                        "raft state machine snapshot missing topology; recovered committed topology from raft log"
                    );
                    state_machine.seed_topology(topology.members, topology.token_map);
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(%e, "failed to recover topology from raft log"),
            }
        }

        // Recover membership from the log if it was lost (e.g., OOM kill
        // before snapshot persisted). Without valid membership, no election
        // can happen and the cluster stays stuck as Learners.
        let has_recovered_membership = match log_store.find_last_membership() {
            Ok(membership) => {
                let recovered_from_log = membership.is_some();
                state_machine.recover_membership(membership);
                let recovered_from_topology =
                    state_machine.recover_membership_from_topology_state();
                if recovered_from_topology && !recovered_from_log {
                    tracing::warn!(
                        member_count = state_machine.state().members.len(),
                        "raft membership was missing from log; synthesized voters from committed topology state"
                    );
                }
                recovered_from_log || recovered_from_topology
            }
            Err(e) => {
                tracing::warn!(%e, "failed to scan log for membership");
                let recovered_from_topology =
                    state_machine.recover_membership_from_topology_state();
                if recovered_from_topology {
                    tracing::warn!(
                        member_count = state_machine.state().members.len(),
                        "raft membership scan failed; synthesized voters from committed topology state"
                    );
                }
                recovered_from_topology
            }
        };
        let has_recovered_topology_state = state_machine.has_topology_state();

        // 3. Create network factory
        let network_factory =
            FerrosRaftNetworkFactory::new(peer_manager.clone(), self.replication_health.clone());
        let local_node_id = uuid_to_node_id(self.local_host_id);

        // Register node mappings for all peers
        for (peer_uuid, _addr) in &peers {
            let peer_node_id = uuid_to_node_id(*peer_uuid);
            network_factory.register_node(peer_node_id, *peer_uuid);
        }
        // Register self
        network_factory.register_node(local_node_id, self.local_host_id);

        // Capture the node_map Arc before the factory is consumed by FerrosRaft::new.
        // This shared map is used by DdlPath::Cluster to resolve leader NodeId → Uuid.
        let node_map_for_ddl = network_factory.node_map();
        let node_map_for_bootstrap = node_map_for_ddl.clone();
        // Publish the shared node_map so `on_peer_connected` can register a
        // (re)connecting peer's host_id — the leader must learn a reconnecting
        // committed member's host_id even when no `JoinNode` fires, or raft RPCs
        // to it stay "registration pending" forever.
        //
        // Publication also applies every host_id learned BEFORE this point: a
        // seed dial can land seconds before formation, and a bare `store` here
        // would start the map without it. In the 2026-10-15 wedge node2 connected
        // 5.3 s early, was never re-registered, and stayed `UnresolvedRaftTarget`
        // for the whole run, so the node could not form.
        self.publish_raft_node_map(node_map_for_ddl.clone());
        // Clone peer_manager for DdlPath::Cluster forwarding (ClusterCoordinator
        // will consume `peer_manager` below).
        let peer_manager_for_ddl = peer_manager.clone();
        let peer_manager_for_bootstrap = peer_manager.clone();
        let local_host_id_for_refresh = self.local_host_id;
        // Advertise the re-resolvable internode-broadcast HOSTNAME (when configured)
        // as this node's own NodeInfo.addr, so the seed/self membership entry is not
        // frozen to the startup IP and re-resolves across container IP churn.
        let local_addr_for_refresh = self.net_config.advertised_internode_addr();
        let local_raft_addr_for_init = self.net_config.broadcast_addr;
        let local_cql_broadcast_for_refresh = self.config.cql_broadcast.clone();

        // 4. Build TokenRing with deterministic initial tokens.
        // If a durable snapshot was recovered, let the state machine repopulate
        // the live ring from committed topology instead of reseeding a fresh
        // local-only bootstrap view.
        let ring_arc = Arc::new(ArcSwap::from_pointee(TokenRing::new()));
        if state_machine.has_topology_state() {
            tracing::info!(
                recovered_persisted_snapshot,
                member_count = state_machine.state().members.len(),
                token_count = state_machine.state().token_map.len(),
                "recovered raft topology from persisted state machine snapshot"
            );
            state_machine.set_ring(ring_arc.clone());
            state_machine.set_ring_observer(self.ring.clone());
            state_machine.sync_live_ring_from_state();
        } else {
            let mut ring = TokenRing::new();

            // Add local node — use the re-resolvable internode-broadcast hostname
            // (when configured) so the seed entry survives container IP churn.
            let broadcast = self.net_config.advertised_internode_addr();
            ring.add_node(
                local_node_id,
                NodeInfo {
                    host_id: self.local_host_id,
                    addr: broadcast,
                    data_center: self.config.data_center.clone(),
                    rack: self.config.rack.clone(),
                    state: NodeState::Normal,
                    cql_broadcast: self.config.cql_broadcast.clone(),
                },
            );

            // Add peers
            // Each peer's ring entry carries THE PEER's announced DC/rack, not
            // ours — a peer in dc2 recorded under our dc1 would make LOCAL_*
            // quorum counting (and NTS placement) treat a remote replica as
            // local. Peers that announced nothing fall back to the local DC
            // via `dc_for_peer`, preserving single-DC behaviour for a peer
            // that is still on the old version.
            //
            // Both halves come from the controller's own maps through the one
            // shared rule, so this entry cannot mix our DC with the peer's rack
            // (or vice versa) and cannot disagree with the recovered-topology
            // refresh or the seed-authored `JoinNode` for the same peer.
            for (peer_uuid, addr) in &peers {
                let peer_node_id = uuid_to_node_id(*peer_uuid);
                let peer_internode_broadcast =
                    peer_internode_broadcasts.get(peer_uuid).cloned().flatten();
                let (peer_dc, peer_rack) = super::cluster::peer_topology(
                    *peer_uuid,
                    &peer_dc_map,
                    &peer_racks,
                    &local_dc,
                    &self.config.rack,
                );
                ring.add_node(
                    peer_node_id,
                    NodeInfo {
                        host_id: *peer_uuid,
                        addr: super::membership::node_info_addr(
                            *addr,
                            peer_internode_broadcast.as_deref(),
                        ),
                        data_center: peer_dc,
                        rack: peer_rack,
                        state: NodeState::Normal,
                        cql_broadcast: peer_cql_broadcasts.get(peer_uuid).cloned().flatten(),
                    },
                );
            }

            let num_tokens = self.config.num_tokens as usize;
            let local_tokens =
                crate::controller::token::deterministic_tokens_for_node(local_node_id, num_tokens);
            ring.assign_tokens(local_node_id, &local_tokens);

            tracing::info!(
                local = local_node_id,
                peer_count = peers.len(),
                num_tokens,
                "building initial token ring (self-only); peers will populate via Raft"
            );

            ring_arc.store(Arc::new(ring));

            let mut members = std::collections::BTreeMap::new();
            let mut token_map = std::collections::BTreeMap::new();
            let ring_snap = ring_arc.load();
            if let Some(info) = ring_snap.get_node(local_node_id) {
                members.insert(local_node_id, info.clone());
            }
            for tok in &local_tokens {
                token_map.insert(*tok, local_node_id);
            }
            state_machine.seed_topology(members, token_map);
            state_machine.await_own_admission(local_node_id);
            state_machine.set_ring(ring_arc.clone());
            state_machine.set_ring_observer(self.ring.clone());
        }

        // Expose the live ring snapshot for observability (web API, CLI).
        // We capture a snapshot of the ring at this point; it will be updated
        // by the Raft state machine as tokens are reassigned.
        {
            let ring_snapshot = Arc::new((**ring_arc.load()).clone());
            self.set_token_ring(ring_snapshot);
        }

        // 5. Create coordinator
        //
        // Use the maximum RF across all user keyspaces so the coordinator
        // enforces the durability guarantee the operator configured.
        // CL=ONE is kept intentionally: during formation the cluster may not
        // yet have enough live replicas to meet a higher CL, and CL is
        // orthogonal to RF — operators can ALTER the CL policy once all nodes
        // reach Normal state.
        //
        // If fewer nodes are currently available than the configured RF, we
        // accept writes with reduced durability and emit a loud warning so
        // operators know to run REPAIR once the ring is fully formed.
        let initial_rf = resolve_formation_rf(&self.schema, &self.config.data_center, 3);
        let cluster_size = peers.len() + 1; // self + peers
        let initial_cl = ConsistencyLevel::One;
        if initial_rf > cluster_size {
            FORMATION_REDUCED_DURABILITY_WRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::warn!(
                configured_rf = initial_rf,
                current_cluster_size = cluster_size,
                "FORMATION DURABILITY WARNING: cluster has fewer nodes than configured RF; \
                 writes during formation have reduced durability. Run REPAIR once all \
                 nodes reach Normal state to restore full replication."
            );
        }
        let coordinator = Arc::new(
            ClusterCoordinator::new(
                ring_arc.clone(),
                peer_manager,
                local_node_id,
                self.storage.clone(),
                initial_rf,
                initial_cl,
            )
            .with_hint_store(self.hint_store.clone()),
        );

        let repair_metrics_for_handler = coordinator.repair_metrics.clone();
        // Capture handles for the ADR-020 streaming-handler registration
        // below; the coordinator itself is moved into WritePath::cluster
        // on the next line and is no longer directly accessible.
        let stream_router_for_handler = coordinator.stream_router();
        let peer_manager_for_handler = coordinator.peer_manager.clone();
        let peer_manager_for_fulltext = coordinator.peer_manager.clone();

        // 6. Swap write path — cluster coordinator handles replica routing.
        self.write_path
            .store(Arc::new(WritePath::cluster(coordinator)));

        // Raft initialization and Cluster DDL publication happen asynchronously.
        // A Direct CREATE here would acknowledge only a local change: subsequent
        // local-schema replay does not invoke the remote-DC relay. Keep an
        // existing formation queue, or install one for a direct cluster entry,
        // so early callers get the retriable formation error until publication.
        if !matches!(&**self.ddl_path.load(), DdlPath::Forming { .. }) {
            let (queue, receiver) =
                tokio::sync::mpsc::channel(crate::ddl_path::FORMING_DDL_QUEUE_CAPACITY);
            *self.ddl_queue_rx.lock() = Some(receiver);
            self.ddl_path.store(Arc::new(DdlPath::Forming { queue }));
        }

        // Swap cluster state to Raft-based
        self.cluster_state
            .store(Arc::new(ClusterStateHolder::Cluster(
                RaftClusterState::with_peer_manager(
                    ring_arc,
                    local_node_id,
                    peer_manager_for_bootstrap.clone(),
                ),
            )));

        // Clear pair context — no longer in pair mode
        *self.pair_context.lock() = None;

        self.try_transition_mode(DeploymentMode::Cluster);

        // Durably record that this node has been a cluster member, BEFORE
        // announcing the transition. On restart this is what stops the node
        // re-deriving its shape from whichever peer reconnects first and
        // settling into a pair while the leader is still replicating to it.
        //
        // A failure here is logged, not fatal: the node is a working cluster
        // member right now, and refusing to run because a marker could not be
        // written would turn a future recovery problem into a present outage.
        // It does mean a restart would forget, so it is an ERROR.
        let raft_dir = resolve_raft_dir(&self.config);
        if let Err(error) = DeploymentMode::record_cluster_membership(&raft_dir) {
            tracing::error!(
                %error,
                dir = %raft_dir.display(),
                "could not record cluster membership; this node will forget it was \
            a member if it restarts, and may rejoin as a pair"
            );
        }

        tracing::info!(
            node_id = local_node_id,
            peers = peers.len(),
            "mode transition: pair -> cluster (raft init spawned)"
        );

        // Spawn background Raft initialization — Raft::new() is async and
        // must not block the PeerEventListener callback.
        physical_registration.bind_log(log_store.committed_reader());
        let raft_groups_swap = self.raft_groups.clone();
        let local_raft_group_id = crate::raft::RaftGroupId::for_dc(&self.config.data_center);
        // CL-76: handles the election loop needs to notice a completed DC membership
        // without touching the controller (which this spawned task cannot borrow).
        let connected_peers_for_init = self.connected_peers.clone();
        let peer_dcs_for_init = self.peer_dcs.clone();
        let peer_racks_for_init = self.peer_racks.clone();
        let seed_claim_for_init = self.seed_initialisation_claimed.clone();
        // Whether the one-shot proposals of this node's own admission are sent.
        // Tests drop them, as losing leadership at that moment does (CL-78).
        #[cfg(not(test))]
        let propose_own_admission_once = true;
        #[cfg(test)]
        let propose_own_admission_once = !self
            .lose_own_admission
            .load(std::sync::atomic::Ordering::Acquire);
        let ddl_path = self.ddl_path.clone();
        let mode_swap = self.mode.clone();
        let registry = self.registry.clone();
        let storage_for_bootstrap = self.storage.clone();
        let schema_for_bootstrap = self.schema.clone();
        let ring_for_bootstrap = self.ring.clone();
        // Used by the bootstrap-promotion logic later in the spawn block to
        // count how many BootstrapComplete acks to wait for and to issue
        // SetNodeState{Normal} for each non-leader. Local view of the
        // member set is fine here because it's only used for bookkeeping
        // (counts + iteration), NOT for token-ring construction (which is
        // now Raft-driven via the seed-authored JoinNode + AssignTokens).
        let mut all_node_ids_for_bootstrap: Vec<u64> = std::iter::once(local_node_id)
            .chain(peers.iter().map(|(uuid, _)| uuid_to_node_id(*uuid)))
            .collect();
        let cluster_name = self.config.cluster_name.clone();
        let replication_health_for_pusher = self.replication_health.clone();
        let config_for_promotion = self.config.clone();
        let raft_heartbeat_ms = self.config.raft_heartbeat_ms;
        let raft_election_min_ms = self.config.raft_election_timeout_min_ms;
        let raft_election_max_ms = self.config.raft_election_timeout_max_ms;
        // ADR-012: PreVote + CheckQuorum knobs from the ferrosa-cluster config.
        let raft_enable_pre_vote = self.config.raft_enable_pre_vote;
        let raft_check_quorum_ratio = self.config.raft_check_quorum_ratio;
        let schema_for_replay = self.schema.clone();
        let replicated_schema = state_machine.replicated_schema();
        let unadmitted_seed = state_machine.unadmitted_seed();
        let storage_for_replay = self.storage.clone();
        let ddl_queue_rx = self.ddl_queue_rx.clone();
        let raft_runtime: Option<Arc<tokio::runtime::Runtime>> = self.raft_runtime.get().cloned();
        // Cancel token forwarded into the bootstrap spawn so that the election
        // guard watchdog respects graceful shutdown.
        let election_guard_cancel = self.cancel.clone();
        // Register Raft RPC handlers BEFORE spawning the init task.
        // Handlers use LazyRaft to wait for the instance to be ready.
        // This eliminates the race where vote requests arrive before
        // handlers are registered.
        let append_handler = Arc::new(RaftAppendHandler::new(
            lazy_raft.clone(),
            self.leader_contact.clone(),
        ));
        self.registry
            .register(MsgType::RaftAppendEntries, append_handler);

        let vote_handler = Arc::new(RaftVoteHandler::new(lazy_raft.clone()));
        self.registry.register(MsgType::RaftVote, vote_handler);

        // Replace the pair-mode DDL forward handler NOW, not after the leader's
        // topology wait. A follower publishes its Cluster DDL path and starts
        // forwarding as soon as its own wait ends; a leader that still has the
        // pair handler applies the forwarded DDL locally, outside Raft, and acks
        // it as done (forge t_0cfbb511). Until the Raft instance is published a
        // forward waits for it.
        let cluster_ddl_handler = Arc::new(crate::ddl_path::LazyClusterDdlForwardHandler::new(
            lazy_raft.clone(),
            peer_manager_for_ddl.clone(),
            node_map_for_ddl.clone(),
        ));
        self.registry.register(
            MsgType::PairDdlForward,
            Arc::new(super::membership::control::DdlHandler(cluster_ddl_handler)),
        );

        // The PreVote receive side is registered unconditionally, even while
        // `raft_enable_pre_vote` is false. A node must be able to ANSWER a
        // pre-vote before any node is allowed to SEND one, or the first node
        // upgraded in a rolling restart would probe peers that reject the
        // frame, read the rejections as "no", and never win an election.
        let pre_vote_handler = Arc::new(RaftPreVoteHandler::new(lazy_raft.clone()));
        self.registry
            .register(MsgType::RaftPreVote, pre_vote_handler);

        let snapshot_handler = Arc::new(RaftSnapshotHandler::new(lazy_raft));
        self.registry
            .register(MsgType::RaftInstallSnapshot, snapshot_handler);

        let (cluster_forward_tx, cluster_forward_lazy_raft) = LazyRaft::channel();
        let cluster_forward_handler = Arc::new(
            crate::raft_forward::LazyClusterMembershipForwardHandler::new(
                cluster_forward_lazy_raft,
            ),
        );
        let cluster_forward_handler = Arc::new(super::membership::control::Handler::new(
            self.self_weak.get().cloned().unwrap_or_default(),
            cluster_forward_handler,
        ));
        self.registry
            .register(MsgType::ClusterMembershipForward, cluster_forward_handler);

        let repair_handler = Arc::new(RepairWriteHandler::new(
            self.storage.clone(),
            repair_metrics_for_handler,
        ));
        self.registry.register(MsgType::RepairWrite, repair_handler);

        let range_read_handler = Arc::new(RangeReadHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::RangeReadRequest, range_read_handler);

        // ADR-020 streaming range-read handlers. These coexist with
        // the legacy single-shot RangeReadRequest path above —
        // the streaming path is selected by the coordinator only
        // when FERROSA_BULK_STREAMING_RANGE_READ=1. Both endpoints
        // are registered on every node so a mixed-mode cluster can
        // serve either flow.
        //
        // Server side: handles inbound RangeReadStreamRequest by
        // spawning a task that fires chunks back to the originator
        // via PeerManager::fire on Lane::Bulk.
        use crate::coordinator::range_read_stream::STREAMING_CHUNK_PARTITIONS;
        use crate::coordinator::stream_request_handler::{
            PeerManagerSinkFactory, RangeReadStreamRequestHandler,
        };
        let sink_factory = Arc::new(PeerManagerSinkFactory::new(peer_manager_for_handler));
        // The new StreamRangeReader trait (ADR-020 Phase 2 work) is
        // implemented on `Arc<StorageEngine>` because the impl needs
        // to clone the engine handle for spawn_blocking. The factory
        // wraps that in another Arc for shared ownership across
        // concurrent RPC handlers — `Arc<Arc<StorageEngine>>` is
        // cheap (two atomic pointer copies) and lets the trait stay
        // generic over `R: StreamRangeReader + 'static`.
        let stream_request_handler = Arc::new(RangeReadStreamRequestHandler::new(
            Arc::new(self.storage.clone()),
            sink_factory,
            STREAMING_CHUNK_PARTITIONS,
        ));
        self.registry.register(
            MsgType::RangeReadStreamRequest,
            stream_request_handler.clone(),
        );
        // The SAME handler also serves RangeReadStreamCancel: it owns the
        // per-request `CancellationToken` map, so a coordinator that abandons a
        // coordinated stream mid-flight (every paged read, on every page but
        // the last — t_3fc6be3c/t_dc729b1d) can fire `RangeReadStreamCancel`
        // and have the in-flight producer stop between batches. Without this
        // registration the cancel frame arrives with no handler and is
        // dropped, leaking a whole-table scan onto the Bulk lane.
        // And the streaming keyed index read: its windows share the producer
        // and the cancellation map above.
        self.registry.register(
            MsgType::IndexReadInPartitionStreamRequest,
            stream_request_handler.clone(),
        );
        self.registry
            .register(MsgType::RangeReadStreamCancel, stream_request_handler);

        // Coordinator side: routes inbound chunk/heartbeat/done
        // frames through the coordinator's shared StreamRouter so
        // they reach the per-request consume_range_stream receiver.
        // Single handler instance registered against all three
        // streaming response MsgTypes.
        use crate::coordinator::stream_frame_router::StreamFrameRouter;
        let frame_router = Arc::new(StreamFrameRouter::new(stream_router_for_handler));
        self.registry
            .register(MsgType::RangeReadStreamChunk, frame_router.clone());
        self.registry
            .register(MsgType::RangeReadStreamHeartbeat, frame_router.clone());
        self.registry
            .register(MsgType::RangeReadStreamDone, frame_router.clone());

        // Streaming fulltext search (t_4ae47a9f) — the fts_match twin of the
        // ADR-020 streaming range read. Server side: walks the local FTI via
        // fulltext_search_each on a blocking thread and fires bounded key
        // chunks back on Lane::Bulk. Registered on every node alongside the
        // legacy single-shot FulltextSearchRequest so mixed-mode clusters can
        // serve either flow (the coordinator picks per query shape).
        use crate::coordinator::fulltext_stream::{
            FulltextSearchStreamRequestHandler, FULLTEXT_STREAM_CHUNK_KEYS,
        };
        let fulltext_sink_factory = Arc::new(
            crate::coordinator::stream_request_handler::PeerManagerSinkFactory::new(
                peer_manager_for_fulltext,
            ),
        );
        let fulltext_stream_handler = Arc::new(FulltextSearchStreamRequestHandler::new(
            Arc::new(self.storage.clone()),
            fulltext_sink_factory,
            FULLTEXT_STREAM_CHUNK_KEYS,
        ));
        self.registry.register(
            MsgType::FulltextSearchStreamRequest,
            fulltext_stream_handler.clone(),
        );
        // Same handler serves Cancel — it owns the per-request tokens.
        self.registry
            .register(MsgType::FulltextSearchStreamCancel, fulltext_stream_handler);
        // Coordinator side: the shared StreamFrameRouter routes the fulltext
        // response frames through the same seq/Done bookkeeping.
        self.registry
            .register(MsgType::FulltextSearchStreamChunk, frame_router.clone());
        self.registry
            .register(MsgType::FulltextSearchStreamHeartbeat, frame_router.clone());
        self.registry
            .register(MsgType::FulltextSearchStreamDone, frame_router);

        // Keyed (partition-restricted) secondary-index reads (t_430c4188) —
        // without this, a remote coordinator's keyed index consult would time
        // out and the query would degrade to its partition-scan fallback.
        self.registry.register(
            MsgType::ScopedAnnDigestRequest,
            Arc::new(crate::coordinator::read::scoped_ann::Handler(
                self.storage.clone(),
            )),
        );
        let index_read_in_partition_handler =
            Arc::new(IndexReadInPartitionHandler::new(self.storage.clone()));
        self.registry.register(
            MsgType::IndexReadInPartitionRequest,
            index_read_in_partition_handler,
        );

        let fulltext_search_handler = Arc::new(FulltextSearchHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::FulltextSearchRequest, fulltext_search_handler);
        let fulltext_scored_handler =
            Arc::new(FulltextSearchScoredHandler::new(self.storage.clone()));
        self.registry.register(
            MsgType::FulltextSearchScoredRequest,
            fulltext_scored_handler,
        );

        let read_handler = Arc::new(ReadRequestHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::ReadRequest, read_handler.clone());
        self.registry
            .register(MsgType::PartitionSuffixReadRequest, read_handler.clone());
        self.registry
            .register(MsgType::PurgedReadRequest, read_handler);

        // Register batchlog handlers — without these, logged batch writes
        // sent to remote nodes are silently dropped.
        let batchlog_write = Arc::new(BatchlogWriteHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::BatchlogWrite, batchlog_write);
        let batchlog_delete = Arc::new(BatchlogDeleteHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::BatchlogDelete, batchlog_delete);
        let batchlog_replay = Arc::new(BatchlogReplayHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::BatchlogReplay, batchlog_replay);

        // Register truncate handler — without this, TRUNCATE TABLE only
        // clears the coordinator's local storage; remote replicas keep data.
        let truncate_handler = Arc::new(TruncateForwardHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::TruncateForward, truncate_handler);

        // Register Accord consensus handlers for all 6 inbound message types.
        // The AccordHandler dispatches to a shared AccordStateMachine. Response
        // types (PreAcceptOK, AcceptOK, ReadOK, ApplyOK, RecoverOK) are sent
        // back by the coordinator, not received as RPC requests.
        let accord_state_for_maintenance;
        {
            use crate::accord::handlers::{publish_accord_state, AccordHandler, AccordState};
            use crate::accord::state_machine::build_accord_state_machine;
            use ferrosa_storage::accord::sync_writer::FileSyncWriter;

            let accord_dir = std::env::var("FERROSA_DATA_DIR")
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|_| std::path::PathBuf::from("/var/lib/ferrosa"))
                .join("accord");
            let accord_dir = match std::fs::create_dir_all(&accord_dir) {
                Ok(()) => accord_dir,
                Err(_) => {
                    // Fallback to temp dir (e.g., in tests or containerless envs).
                    let tmp = std::env::temp_dir().join("ferrosa-accord");
                    let _ = std::fs::create_dir_all(&tmp);
                    tmp
                }
            };
            // The sync writer needs the append-only log FILE, not the directory.
            // Passing `accord_dir` here made every write_and_sync open a directory
            // (EISDIR) → every PreAccept persist failed → SmResponse::None → every
            // Accord transaction failed "quorum unavailable" (self + remote votes).
            let sync_writer = Arc::new(FileSyncWriter::new(accord_dir.join("protocol.log")));
            // Wire the live StorageEngine into the Accord state machine so an
            // applied LWT is durably persisted BEFORE the replica returns
            // ApplyOK — closing the production phantom-write gap
            // (bug-accord-lwt-acks-phantom-write.md). Previously this used
            // `AccordStateMachine::new`, which carries a NoopStorageApplier:
            // a replica recorded (txn_id, t) and acked while nothing landed.
            let built: AccordState = Arc::new(parking_lot::Mutex::new(build_accord_state_machine(
                uuid_to_node_id(self.local_host_id),
                sync_writer,
                self.storage.clone(),
                self.accord_clock(),
            )));
            // Publish into the shared slot so the session layer's transaction
            // committer votes the coordinator's own PreAccept against THIS exact
            // instance (same Arc the handler serves) — the last mile that makes
            // live BEGIN…COMMIT reach quorum instead of "Accord quorum
            // unavailable" (a node is never in its own peer map).
            let accord_state = match publish_accord_state(&self.accord_state_slot, built) {
                Ok(state) => state,
                Err(error) => {
                    tracing::error!(%error, "failed to register PostgreSQL MVCC observer on Accord state");
                    return;
                }
            };
            accord_state_for_maintenance = accord_state.clone();

            let accord_handler = Arc::new(AccordHandler::new(
                accord_state,
                uuid_to_node_id(self.local_host_id),
            ));
            self.registry
                .register(MsgType::AccordPreAccept, accord_handler.clone());
            self.registry
                .register(MsgType::AccordPreAcceptV2, accord_handler.clone());
            self.registry
                .register(MsgType::AccordAccept, accord_handler.clone());
            self.registry
                .register(MsgType::AccordCommit, accord_handler.clone());
            self.registry
                .register(MsgType::AccordRead, accord_handler.clone());
            self.registry
                .register(MsgType::AccordApply, accord_handler.clone());
            self.registry
                .register(MsgType::AccordApplyV2, accord_handler.clone());
            self.registry
                .register(MsgType::AccordApplyV2Capnp, accord_handler.clone());
            self.registry
                .register(MsgType::AccordApplyV2Region, accord_handler.clone());
            self.registry
                .register(MsgType::AccordDeadline, accord_handler.clone());
            self.registry
                .register(MsgType::AccordRecover, accord_handler);
        }

        // Register streaming handlers — row-based and SSTable file-based.
        // Without these, bootstrap streaming from the leader fails with
        // "no handler registered msg_type=StreamStart" on the receiver.
        let stream_handler = Arc::new(crate::streaming::StreamHandler::new(self.storage.clone()));
        self.registry
            .register(MsgType::StreamStart, stream_handler.clone());
        self.registry
            .register(MsgType::StreamChunk, stream_handler.clone());
        self.registry.register(MsgType::StreamEnd, stream_handler);

        let data_dir = std::env::var("FERROSA_DATA_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| std::path::PathBuf::from("/var/lib/ferrosa"));
        let sstable_stream_handler =
            Arc::new(crate::streaming::SstableStreamHandler::new(data_dir));
        self.registry
            .register(MsgType::SstableStreamStart, sstable_stream_handler.clone());
        self.registry
            .register(MsgType::SstableStreamChunk, sstable_stream_handler.clone());
        self.registry
            .register(MsgType::SstableStreamEnd, sstable_stream_handler);

        // Register BootstrapComplete handler — increments a shared counter
        // so the leader's polling loop can track how many nodes have finished.
        let bootstrap_complete_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        {
            let counter = bootstrap_complete_count.clone();
            struct BootstrapCompleteHandler {
                counter: Arc<std::sync::atomic::AtomicUsize>,
            }
            #[async_trait::async_trait]
            impl RpcHandler for BootstrapCompleteHandler {
                async fn handle(
                    &self,
                    _from: ferrosa_net::rpc::handler::PeerId,
                    msg: Message,
                ) -> Option<Message> {
                    if let Message::BootstrapComplete { node_id } = msg {
                        let prev = self
                            .counter
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        tracing::info!(
                            count = prev + 1,
                            %node_id,
                            "received BootstrapComplete from peer"
                        );
                    }
                    Some(Message::BootstrapCompleteAck)
                }
            }
            let handler = Arc::new(BootstrapCompleteHandler { counter });
            self.registry.register(MsgType::BootstrapComplete, handler);
        }

        // Deliver hints to live replicas too, not only to ones that recover.
        self.spawn_hint_delivery_sweep(self.cancel.clone());

        // Spawn periodic maintenance loop for memory-bounded data structures
        // and storage drain work requested by foreground writes.
        {
            let storage = self.storage.clone();
            let accord_state = accord_state_for_maintenance;
            // Honor shutdown: without this the maintenance loop ignores the
            // cancel token and shutdown() blocks the full 10s drain deadline
            // before abort_all() force-kills it (×3 nodes = ~30s in tests).
            let maint_cancel = self.cancel.clone();
            self.spawn_tracked(async move {
                let urgent_flush_interval_millis =
                    std::env::var("FERROSA_URGENT_FLUSH_INTERVAL_MILLIS")
                        .ok()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(100u64)
                        .max(1);
                let mut interval = tokio::time::interval(std::time::Duration::from_millis(
                    urgent_flush_interval_millis,
                ));
                let mut ticks = 0u64;
                let mut applies_stalled = false;
                let mut commits_overdue = false;
                loop {
                    // Stop promptly on shutdown instead of being force-aborted.
                    tokio::select! {
                        _ = maint_cancel.cancelled() => break,
                        _ = interval.tick() => {}
                    }
                    ticks = ticks.wrapping_add(1);

                    if storage.take_flush_request() {
                        let storage_for_flush = storage.clone();
                        match tokio::task::spawn_blocking(move || {
                            storage_for_flush.flush_if_needed()
                        })
                        .await
                        {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => tracing::warn!(
                                %e,
                                "maintenance: requested storage flush failed"
                            ),
                            Err(e) => tracing::warn!(
                                %e,
                                "maintenance: requested storage flush task failed"
                            ),
                        }
                    }

                    if storage.take_s3_sync_request() {
                        match storage.sync_sstables_to_s3().await {
                            Ok(uploaded) => {
                                if uploaded > 0 {
                                    tracing::info!(
                                        uploaded,
                                        "maintenance: uploaded queued SSTables to S3"
                                    );
                                }
                            }
                            Err(e) => tracing::warn!(
                                %e,
                                "maintenance: requested S3 SSTable sync failed"
                            ),
                        }
                    }

                    // Log closed-segment buffer memory (P0 OOM regression detector).
                    let closed_buf_bytes = storage.closed_segment_buffer_bytes();
                    if closed_buf_bytes > 0 {
                        tracing::warn!(
                            closed_buf_bytes,
                            "maintenance: closed commit log segments still holding buffer memory"
                        );
                    }

                    // A committed write-set storage refused is this replica's only
                    // copy: the coordinator does not send the Apply again.
                    let retry_ticks = (1_000u64 / urgent_flush_interval_millis).max(1);
                    if ticks.is_multiple_of(retry_ticks) {
                        let retried =
                            crate::accord::handlers::retry_refused_applies(&accord_state).await;
                        if let Some(applied @ 1..) = retried {
                            tracing::info!(
                                applied,
                                "maintenance: applied Accord write-sets storage had refused"
                            );
                        }
                    }

                    let prune_ticks = (60_000u64 / urgent_flush_interval_millis).max(1);
                    if ticks.is_multiple_of(prune_ticks) {
                        // Prune applied Accord transactions to prevent unbounded
                        // memory growth in txn_states and committed_txns. The SAME
                        // call drops the apply engine's idempotency records at or
                        // below the decided-transaction retention floor it just
                        // advanced (`prune_applied_idempotency`), so that set is
                        // bounded by the replay window, not the lifetime
                        // transaction count — it used to hold an owned partition
                        // key per applied mutation forever.
                        // On the blocking pool: the mutex may be held through a
                        // protocol-log fsync (see `on_state_machine`).
                        let counts =
                            crate::accord::handlers::on_state_machine(&accord_state, |sm| {
                                let pruned = sm.prune_applied();
                                (pruned, sm.txn_count(), sm.applied_idempotency_footprint())
                            })
                            .await;
                        let Some((pruned, accord_txns, applied_idem_bytes)) = counts else {
                            continue;
                        };
                        if pruned > 0 {
                            tracing::info!(
                                pruned,
                                applied_idem_bytes,
                                "maintenance: pruned applied Accord transactions"
                            );
                        }

                        // Name what a stalled backlog is queued on. One line a
                        // minute while it lasts, and one when it clears.
                        let stalled =
                            crate::accord::handlers::on_state_machine(&accord_state, |sm| {
                                sm.stalled_applies_default()
                            })
                            .await
                            .flatten();
                        match &stalled {
                            Some((stalled, root_phase)) => tracing::error!(
                                total = stalled.total,
                                refused = stalled.refused,
                                oldest = ?stalled.oldest,
                                waited = ?stalled.waited,
                                root = ?stalled.root,
                                ?root_phase,
                                root_write_set = ?stalled.root_write_set,
                                "maintenance: committed Accord write-sets are not applying on \
                                 this replica; they are kept until the root transaction applies"
                            ),
                            None if applies_stalled => tracing::info!(
                                "maintenance: the stalled Accord write-sets have applied"
                            ),
                            None => {}
                        }
                        applies_stalled = stalled.is_some();

                        // An Apply kept for a Commit that has not arrived. Same
                        // rhythm: one line a minute, and one when it clears.
                        let overdue =
                            crate::accord::handlers::on_state_machine(&accord_state, |sm| {
                                sm.overdue_early_applies_default()
                            })
                            .await
                            .flatten();
                        match &overdue {
                            Some(overdue) => tracing::error!(
                                total = overdue.total,
                                oldest = ?overdue.oldest,
                                waited = ?overdue.waited,
                                "maintenance: Accord write-sets arrived here but their Commit has \
                                 not; they are kept until it does"
                            ),
                            None if commits_overdue => tracing::info!(
                                "maintenance: no Accord write-set is waiting for its Commit"
                            ),
                            None => {}
                        }
                        commits_overdue = overdue.is_some();

                        // Log table-level memory stats.
                        let table_count = storage.table_count();
                        tracing::info!(
                            table_count,
                            closed_buf_bytes,
                            accord_txns,
                            applied_idem_bytes,
                            "maintenance: periodic memory check"
                        );
                    }
                }
            });
        }

        let bootstrap_complete_counter = bootstrap_complete_count;
        let consensus_health = self.consensus_health();
        // Taken here, not inside the task: the task must not borrow `self`.
        let ddl_relay = self.relay_handle();
        self.spawn_tracked(async move {
            // Deliver ClusterInvite to all peers BEFORE starting Raft.
            // This ensures peers transition to cluster mode and register
            // Raft handlers before elections begin.
            // Build invite inside the async block using captured peer list.
            // local_host_id is captured via the `peers` vec (all peers except self).
            let invite_initiator = {
                // Recover the local UUID from the node_map.
                // Read through poison — a poisoned lock still has valid data.
                let map = node_map_for_bootstrap.read().unwrap_or_else(|e| e.into_inner());
                map.get(&local_node_id).copied().unwrap_or_default()
            };
            let invite = Message::ClusterInvite {
                initiator: invite_initiator,
                peers: peers
                    .iter()
                    .map(|(id, addr)| (*id, *addr))
                    .collect(),
            };
            for (peer_id, _) in &peers {
                for attempt in 0..10 {
                    match peer_manager_for_bootstrap
                        .send(*peer_id, invite.clone(), Lane::Data)
                        .await
                    {
                        Ok(_) => {
                            tracing::info!(peer = %peer_id, "ClusterInvite delivered");
                            break;
                        }
                        Err(e) => {
                            if attempt < 9 {
                                tracing::debug!(
                                    peer = %peer_id, attempt, %e,
                                    "ClusterInvite delivery retry"
                                );
                                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                            } else {
                                tracing::warn!(
                                    peer = %peer_id,
                                    "ClusterInvite delivery failed after 10 attempts"
                                );
                            }
                        }
                    }
                }
            }

            // Build openraft Config
            //
            // ADR-012 wires `enable_pre_vote` (Ongaro §9.6) and
            // `check_quorum_ratio` (Ongaro §6.4). Both fields are ferrosa-fork
            // extensions exposed by the patched openraft (`correctness/prevote-checkquorum`
            // branch) and inert against upstream openraft (defaults are
            // upstream-compatible: pre_vote=false, ratio=0.0).
            let raft_max_payload_entries = match std::env::var("FERROSA_RAFT_MAX_PAYLOAD_ENTRIES")
                .ok()
                .and_then(|raw| match raw.parse::<u64>() {
                    Ok(n) if n > 0 => Some(n),
                    Ok(_) => {
                        tracing::warn!(
                            "FERROSA_RAFT_MAX_PAYLOAD_ENTRIES must be greater than zero, using default"
                        );
                        None
                    }
                    Err(e) => {
                        tracing::warn!(
                            %e,
                            "FERROSA_RAFT_MAX_PAYLOAD_ENTRIES parse error, using default"
                        );
                        None
                    }
                }) {
                Some(n) => n,
                None => openraft::Config::default().max_payload_entries,
            };

            // The snapshot policy decides how many committed entries are retained
            // before a snapshot is taken and the log below it purged.
            //
            // A node that is away longer than this window cannot recover the
            // schema it missed by log replay -- the entries are gone -- so this
            // number is what makes schema catch-up necessary rather than optional.
            // Overridable so a test can force the purged-window condition without
            // writing a thousand entries; the production default is unchanged.
            let raft_snapshot_logs_since_last = match std::env::var("FERROSA_RAFT_SNAPSHOT_LOGS")
                .ok()
                .and_then(|raw| raw.parse::<u64>().ok())
            {
                Some(n) if n > 0 => n,
                Some(_) => {
                    tracing::warn!(
                        "FERROSA_RAFT_SNAPSHOT_LOGS must be greater than zero, using default 1000"
                    );
                    1000
                }
                None => 1000,
            };

            let raft_config = match build_openraft_config(
                OpenraftConfigInputs {
                    cluster_name,
                    heartbeat_ms: raft_heartbeat_ms,
                    election_min_ms: raft_election_min_ms,
                    election_max_ms: raft_election_max_ms,
                    max_payload_entries: raft_max_payload_entries,
                    snapshot_logs_since_last: raft_snapshot_logs_since_last,
                    enable_pre_vote: raft_enable_pre_vote,
                    check_quorum_ratio: raft_check_quorum_ratio,
                },
                |key| std::env::var(key).ok(),
            ) {
                Ok(cfg) => Arc::new(cfg),
                Err(e) => {
                    tracing::error!(%e, "invalid raft config, staying in cluster mode without raft DDL");
                    return;
                }
            };

            // Option B: Wait for Raft lane readiness before creating the
            // Raft instance. Elections start as soon as `FerrosRaft::new()`
            // returns, so outbound connections must exist first.
            {
                let deadline = tokio::time::Instant::now()
                    + std::time::Duration::from_secs(10);
                for (peer_uuid, _) in &peers {
                    let mut waited = false;
                    while !peer_manager_for_bootstrap.has_live_peer(*peer_uuid) {
                        if !waited {
                            tracing::debug!(
                                peer = %peer_uuid,
                                "waiting for peer connection..."
                            );
                            waited = true;
                        }
                        if tokio::time::Instant::now() > deadline {
                            tracing::warn!(
                                peer = %peer_uuid,
                                "Raft lane readiness timeout — proceeding anyway"
                            );
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                }
                tracing::info!("all Raft lane connections verified");
            }

            // Non-seed nodes create Raft promptly — they need to be ready
            // to RESPOND to Vote RPCs from the seed. Without a Raft instance,
            // the LazyRaft handlers timeout, preventing the seed from winning.
            // The key invariant: only the seed calls initialize(), so only the
            // seed starts elections. Non-seeds are passive responders.

            // Create the Raft instance on the dedicated Raft runtime so openraft's
            // internal tasks (replication, election) run there. This keeps
            // reply_rx.await off the busy main runtime, eliminating 100ms+
            // scheduling delays on heartbeat round-trips.
            let persisted_raft_state = match <SledLogStore as openraft::storage::RaftLogStorage<
                crate::raft::FerrosRaftConfig,
            >>::get_log_state(&mut log_store)
            .await
            {
                Ok(log_state) => {
                    let has_persisted_vote =
                        match <SledLogStore as openraft::storage::RaftLogStorage<
                            crate::raft::FerrosRaftConfig,
                        >>::read_vote(&mut log_store)
                        .await
                        {
                            Ok(vote) => vote.is_some(),
                            Err(e) => {
                                tracing::warn!(%e, "failed to read raft vote before bootstrap");
                                false
                            }
                        };
                    (log_state.last_log_id.is_some(), has_persisted_vote)
                }
                Err(e) => {
                    tracing::warn!(%e, "failed to read raft log state before bootstrap");
                    (false, false)
                }
            };

            let raft = if let Some(raft_rt) = raft_runtime.as_ref() {
                match raft_rt
                    .spawn(async move {
                        FerrosRaft::new(
                            local_node_id,
                            raft_config,
                            network_factory,
                            log_store,
                            state_machine,
                        )
                        .await
                    })
                    .await
                {
                    Ok(Ok(r)) => r,
                    Ok(Err(fatal)) => {
                        tracing::error!(%fatal, "raft initialization failed (Fatal)");
                        return;
                    }
                    Err(e) => {
                        tracing::error!(%e, "raft runtime join error");
                        return;
                    }
                }
            } else {
                match FerrosRaft::new(
                    local_node_id,
                    raft_config,
                    network_factory,
                    log_store,
                    state_machine,
                )
                .await
                {
                    Ok(r) => r,
                    Err(fatal) => {
                        tracing::error!(%fatal, "raft initialization failed (Fatal)");
                        return;
                    }
                }
            };

            let raft_arc = Arc::new(raft);
            if !physical_registration.install_raft(Arc::clone(&raft_arc)) {
                let _ = raft_arc.shutdown().await;
                return;
            }

            // Publish the Raft instance — handlers waiting in LazyRaft::get() will unblock.
            // If no subscribers are listening (LazyRaft was never queried), the
            // watch send returns Err. That's not benign at bootstrap time: it
            // means the cluster came up but nothing in this process has hold
            // of the Raft handle, so the node will silently fall behind.
            // Surface this as an error and increment the silent-failure
            // counter so the situation is observable.
            if !physical_registration.publish(|| {
            if let Err(e) = raft_tx.send(Some(raft_arc.clone())) {
                RAFT_PUBLISH_NO_SUBSCRIBERS.fetch_add(1, AtomicOrdering::Relaxed);
                tracing::error!(
                    error = %e,
                    "raft instance published to a watch with no subscribers — \
                     LazyRaft consumers may be missing; node will not handle Raft RPCs"
                );
            }
            if let Err(e) = cluster_forward_tx.send(Some(raft_arc.clone())) {
                RAFT_PUBLISH_NO_SUBSCRIBERS.fetch_add(1, AtomicOrdering::Relaxed);
                tracing::error!(
                    error = %e,
                    "raft instance published to ClusterMembershipForward watch with no subscribers"
                );
            }
            }) { return; }

            // Also publish to the controller's raft_groups map so that
            // controller.raft() returns Some() during the election loop.
            // Without this, external callers (tests, DDL) cannot observe
            // the leader until the entire background task completes.
            //
            // ADR-015: per-DC Raft groups are keyed by RaftGroupId derived
            // from the configured data_center. Single-DC deployments install
            // exactly one group; multi-DC bootstrap (Sprint 6 W6.3) extends
            // this to one per DC.
            if !physical_registration.publish(|| {
                let prev = raft_groups_swap.load_full();
                let mut next: std::collections::HashMap<
                    crate::raft::RaftGroupId,
                    Arc<FerrosRaft>,
                > = (*prev).clone();
                next.insert(local_raft_group_id, raft_arc.clone());
                raft_groups_swap.store(Arc::new(next));
            }) {
                return;
            }

            // Spawn the election-storm watchdog (P0-17 fix, path c).
            //
            // The watchdog monitors term deltas on this node.  When a node
            // whose log has fallen behind the cluster repeatedly fires
            // elections (storm), the watchdog suppresses elections via
            // `enable_elect(false)` so the leader can deliver an
            // InstallSnapshot without contention.  Elections are
            // automatically re-enabled after STORM_SUPPRESS_MS.
            {
                use crate::raft::election_guard::run_election_guard;
                let guard_raft = raft_arc.clone();
                let guard_cancel = election_guard_cancel.clone();
                let guard_timeout_min = raft_election_min_ms;
                ferrosa_net::task_pool::TaskPool::current("raft-election-guard").spawn(async move {
                    run_election_guard(guard_raft, guard_cancel, guard_timeout_min).await;
                });
            }

            // Publish Raft leadership/term as Prometheus gauges. A dedicated
            // poller (NOT the election guard — the guard is ADR-012-deprecated)
            // derives leadership from `current_leader()`, the same reliable
            // source `/readyz` uses.
            {
                use crate::raft::consensus_metrics::run_consensus_metrics_poller;
                let metrics_raft = raft_arc.clone();
                let metrics_cancel = election_guard_cancel.clone();
                let metrics_health = consensus_health.clone();
                ferrosa_net::task_pool::TaskPool::current("raft-consensus-metrics").spawn(
                    async move {
                        run_consensus_metrics_poller(
                            metrics_raft,
                            metrics_cancel,
                            metrics_health,
                        )
                        .await;
                    },
                );
            }

            // Spawn the leader-side snapshot-push sweep (P0-20 fix, path b).
            //
            // When this node is the leader, the sweep periodically detects
            // followers whose matched log is far behind the committed index and
            // calls trigger().snapshot() + trigger().heartbeat() to push the
            // snapshot.  This closes the gap left by P0-17/P0-19: the election
            // guard suppresses the storm, but the leader still needs to be
            // nudged to actually deliver the snapshot.
            {
                use crate::raft::snapshot_pusher::run_snapshot_pusher;
                let pusher_raft = raft_arc.clone();
                let pusher_cancel = election_guard_cancel.clone();
                let pusher_health = replication_health_for_pusher.clone();
                ferrosa_net::task_pool::TaskPool::current("raft-snapshot-pusher").spawn(async move {
                    run_snapshot_pusher(
                        pusher_raft,
                        pusher_cancel,
                        5_000, // sweep every 5 s
                        10,    // lag_threshold: 10 entries
                        pusher_health,
                    )
                    .await;
                });
            }

            // Build initial membership: all known nodes including self.
            // OpenRaft commits this map durably; the local seed must not
            // author itself with an empty address.
            let members = build_initial_raft_members(
                local_host_id_for_refresh,
                local_raft_addr_for_init,
                &peers,
            );

            // Only the seed (original Primary) calls initialize().
            // Non-seed nodes will receive their membership via AppendEntries
            // from the leader. This prevents CF-T17 (membership race from
            // independent initialize() calls with potentially different member lists).
            let mut initialized_seed_membership = should_initialize_seed_membership(
                was_seed,
                has_recovered_membership,
                has_recovered_topology_state,
            );
            let mut initialized_peers = peers.clone();
            if initialized_seed_membership {
                if let Err(e) = raft_arc.initialize(members).await {
                    // Some failures are expected (already initialized after a
                    // restart-and-rejoin); others (e.g. APIError on a corrupt
                    // log) are real. Increment the counter unconditionally so
                    // the rate is visible in metrics; operators correlate
                    // with logs to distinguish benign from real.
                    RAFT_INITIALIZE_FAILURES.fetch_add(1, AtomicOrdering::Relaxed);
                    tracing::warn!(%e, "raft initialize returned error (may be already initialized)");
                }
            } else if was_seed {
                tracing::info!(
                    has_persisted_log = persisted_raft_state.0,
                    has_persisted_vote = persisted_raft_state.1,
                    has_recovered_membership,
                    has_recovered_topology_state,
                    "seed has persisted raft state; skipping initialize and waiting for election"
                );
            } else {
                tracing::info!("non-seed node — skipping raft.initialize(), waiting for leader AppendEntries");
            }

            // Wait for leader election.
            //
            // W1.17 — the deadline is driven by `formation_timeout_secs`
            // when configured (operator override) so a small test or
            // failure-mode harness can assert the Forming → Pair
            // fallback fires deterministically.  Default keeps the
            // historical ~30 s budget.
            let formation_deadline_secs = config_for_promotion
                .formation_timeout_secs
                .unwrap_or(30);
            let formation_deadline_secs = formation_deadline_secs.max(1);
            let election_start = tokio::time::Instant::now();
            let election_deadline = election_start
                + std::time::Duration::from_secs(formation_deadline_secs);

            // The formation deadline is a REPORT, not a verdict (t_9c219a2b).
            // When it passes with no leader, this runs once: count it, say so at
            // ERROR, degrade, and arm the rejoin. The wait below then KEEPS
            // waiting for a leader, so a DC whose voters arrive late still forms.
            // Ending the wait here used to strand the node: the late initialise
            // and the leader arm below (ring admission, Cluster DDL path) never
            // ran again, so a DC that missed its deadline never formed.
            let degrade_after_formation_deadline = || {
                // Previously logged at warn and silently reverted to Pair mode —
                // operators had no metric to alert on. Now: count the timeout
                // (silent-failure detector) and surface at error level.
                LEADER_ELECTION_TIMEOUTS.fetch_add(1, AtomicOrdering::Relaxed);
                tracing::error!(
                    peers = peers.len(),
                    deadline_secs = formation_deadline_secs,
                    "raft leader election timed out — cluster formation did not complete; \
                     still waiting for a leader"
                );
                // NO automatic downgrade to Pair.
                //
                // This used to store `DeploymentMode::Pair` directly, via the
                // raw `mode_swap` handle -- bypassing `try_transition_mode`
                // and with it the state machine, which forbids
                // `Cluster -> Pair` (see `DeploymentMode::can_transition_to`
                // and the note on `next_mode`). The bypass shipped because
                // the guard in `tests.rs` looked for the literal
                // `mode.store(` while this line says `mode_swap.store(`: the
                // rule was correct, consulted, and evaded by an alias.
                //
                // Moving a node out of a Raft cluster is a change of the
                // system's guarantees: a pair replicates point-to-point and
                // accepts writes a quorum would have refused, while the rest
                // of the cluster keeps committing through Raft. So it is an
                // operator action, exactly like promoting a secondary to
                // primary -- not something a timeout decides.
                //
                // Degrading keeps those guarantees intact, so it is still
                // automatic: the node stops serving as a healthy cluster
                // member until it has a quorum, which is the failure this
                // timeout actually represents.
                //
                // The durable marker decides which way down. A node that has
                // EVER been a committed cluster member must never become a
                // pair again -- that is the rule `DeploymentMode` already
                // documents, and the marker is how it survives the fact that
                // mode itself lives only in memory. node2 (2026-10-01) proved
                // the gap: it started `degraded-cluster` from the marker,
                // timed out, and this line demoted it to `Pair` anyway.
                //
                // So: a former member degrades and needs an operator to go
                // further. A node that never was a member is still forming
                // for the first time with too few peers (its seeds are
                // unreachable, say), and there it is legitimate to fall back
                // to Pair -- no multi-node cluster ever existed, which is the
                // same reason `Forming -> Pair` is legal in the state
                // machine. `Forming -> DegradedPair` is the shape for that
                // case: it keeps the peer context for recovery, exactly as
                // `Pair -> DegradedPair` does, and leaves no way to reach
                // `Pair` for a node that was ever a member.
                let raft_dir = configured_raft_dir(&config_for_promotion);
                let was_member = raft_dir
                    .as_deref()
                    .map(DeploymentMode::was_cluster_member)
                    .unwrap_or(false);
                let fallback = if was_member {
                    DeploymentMode::DegradedCluster
                } else {
                    DeploymentMode::DegradedPair
                };
                super::try_transition_mode_swap(&mode_swap, fallback);
                tracing::warn!(
                    was_cluster_member = was_member,
                    target = %fallback,
                    "cluster formation timed out. A node that has ever been a \
                     cluster member never becomes a pair again; a downgrade is \
                     an operator action (see ferrosa-ctl), not a timeout."
                );
                // Restore DDL path from Blocked to Direct (single-node fallback).
                // Without this, DDL stays blocked indefinitely after failed formation.
                ddl_path.store(Arc::new(DdlPath::Direct {
                    schema: schema_for_replay.clone(),
                    engine: storage_for_bootstrap.clone(),
                }));
                tracing::info!("DDL path restored to Direct after formation timeout");

                // A node coming back inside the cluster shape must be able to
                // RECEIVE the cluster's schema, not only offer its own. The
                // ReplaySchema phase pushes this node's schema outward, so a
                // node that missed DDL while it was down re-offers the tables
                // it already has (each a no-op) and never learns the ones it
                // lacks -- the divergence never repairs.
                //
                // Pair mode registers this handler on its way through pair;
                // a returning member never forms a pair, so it would
                // otherwise have nowhere to receive a schema snapshot.
                registry.register(
                    MsgType::PairSchemaSync,
                    Arc::new(PairSchemaSyncHandler::for_cluster(
                        schema_for_replay.clone(),
                        storage_for_bootstrap.clone(),
                        // A returning member only ever RECEIVES the
                        // cluster's schema here, so it is a receiver.
                        Arc::new(ArcSwap::from_pointee(crate::pair::PairRole::Secondary)),
                    )),
                );

                // P0-21 FIX: Spawn a background rejoin task that contacts
                // the existing cluster's leader and asks it to add this node
                // as a voter via JoinNode.  This closes the gap where the
                // node is stuck in election-storm limbo with no path to
                // converge (P0-17/P0-19 suppress elections, P0-20 pusher
                // stays silent because this node isn't in the voter set).
                {
                    use crate::controller::cluster_rejoin::attempt_rejoin;
                    let rejoin_self_id = local_host_id_for_refresh;
                    let rejoin_self_addr = local_addr_for_refresh.clone();
                    let rejoin_dc = config_for_promotion.data_center.clone();
                    let rejoin_rack = config_for_promotion.rack.clone();
                    let rejoin_cql_broadcast = local_cql_broadcast_for_refresh.clone();
                    let rejoin_peers = peers.clone();
                    let rejoin_pm = peer_manager_for_bootstrap.clone();
                    ferrosa_net::task_pool::TaskPool::current("cluster-rejoin").spawn(async move {
                        tracing::info!(
                            self_id = %rejoin_self_id,
                            peer_count = rejoin_peers.len(),
                            "cluster_rejoin: formation timed out — attempting to add self \
                             to existing cluster voter set (P0-21)"
                        );
                        match attempt_rejoin(
                            rejoin_self_id,
                            rejoin_self_addr,
                            rejoin_dc,
                            rejoin_rack,
                            rejoin_cql_broadcast,
                            rejoin_peers,
                            rejoin_pm,
                        )
                        .await
                        {
                            Ok(()) => {
                                tracing::info!(
                                    self_id = %rejoin_self_id,
                                    "cluster_rejoin: JoinNode accepted by leader — \
                                     awaiting snapshot + replication convergence"
                                );
                            }
                            Err(e) => {
                                tracing::error!(
                                    self_id = %rejoin_self_id,
                                    error = %e,
                                    "cluster_rejoin: EXHAUSTED — node is NOT a voter. \
                                     Operator intervention required. \
                                     (CLUSTER_REJOIN_FAILURES_TOTAL incremented, P0-21)"
                                );
                            }
                        }
                    });
                }
            };
            let mut formation_overdue = false;
            let mut leader = None;
            let mut attempt: u32 = 0;
            loop {
                // CL-76: this node entered cluster mode knowing fewer peers than its
                // DC declares, so it correctly did not claim the seed role and NO group
                // was initialised. The peer that completes the membership usually
                // arrives while we are here — and the group handle exists only in this
                // task (measured: on the seed of a late-forming DC, a peer-event
                // callback sees `raft()` as `None` 84 times out of 84, because this
                // task has not published the group yet). So the late initialise belongs
                // in this loop: lock-free reads of the published peer state, then a CAS
                // claim so it happens at most once.
                if !seed_claim_for_init.load(std::sync::atomic::Ordering::Acquire) {
                    let connected = connected_peers_for_init.load_full();
                    let dcs = peer_dcs_for_init.load_full();
                    let (local_peers, _) = partition_peers_by_dc(
                        connected.as_slice(),
                        &dcs,
                        &config_for_promotion.data_center,
                    );
                    let is_highest = local_peers
                        .iter()
                        .map(|(id, _)| *id)
                        .chain(std::iter::once(local_host_id_for_refresh))
                        .max()
                        == Some(local_host_id_for_refresh);
                    if should_claim_seed_role(
                        config_for_promotion.expected_cluster_size,
                        local_peers.len(),
                        is_highest,
                    ) && seed_claim_for_init
                        .compare_exchange(
                            false,
                            true,
                            std::sync::atomic::Ordering::AcqRel,
                            std::sync::atomic::Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        let members_now = build_initial_raft_members(
                            local_host_id_for_refresh,
                            local_raft_addr_for_init,
                            &local_peers,
                        );
                        tracing::info!(
                            local_dc = %config_for_promotion.data_center,
                            members = members_now.len(),
                            "CL-76: this DC's membership completed while waiting for a \
                             leader — initialising the group now"
                        );
                        match raft_arc.initialize(members_now).await {
                            Ok(()) => {
                                // The exact successfully initialized scope owns topology
                                // publication too; the earlier transition may know fewer peers.
                                initialized_seed_membership = true;
                                initialized_peers = local_peers;
                                all_node_ids_for_bootstrap = std::iter::once(local_node_id)
                                    .chain(initialized_peers.iter().map(|(id, _)| uuid_to_node_id(*id)))
                                    .collect();
                            }
                            Err(e) => {
                                tracing::warn!(%e, "late raft.initialize failed; releasing the claim so a later iteration can retry");
                                seed_claim_for_init.store(false, std::sync::atomic::Ordering::Release);
                            }
                        }
                    }
                }
                if let Some(lid) = raft_arc.current_leader().await {
                    leader = Some(lid);
                    break;
                }
                if !formation_overdue && tokio::time::Instant::now() >= election_deadline {
                    formation_overdue = true;
                    degrade_after_formation_deadline();
                }
                // Bounded by shutdown, not by the deadline.
                if election_guard_cancel.is_cancelled() {
                    break;
                }
                let backoff =
                    std::time::Duration::from_millis(if attempt < 10 { 100 } else { 500 });
                tokio::time::sleep(backoff).await;
                attempt = attempt.saturating_add(1);
            }

            match leader {
                Some(lid) => {
                    if formation_overdue {
                        // The recovery edge of the deadline report above. A peer
                        // event may already have restored `Cluster`; this is then
                        // a no-op.
                        let restored =
                            super::try_transition_mode_swap(&mode_swap, DeploymentMode::Cluster);
                        tracing::warn!(
                            leader = lid,
                            waited_secs = election_start.elapsed().as_secs(),
                            deadline_secs = formation_deadline_secs,
                            restored,
                            "raft leader elected after the formation deadline; completing formation"
                        );
                    }
                    tracing::info!(
                        leader = lid,
                        "raft leader elected, swapping DDL path to Cluster"
                    );
                    if has_recovered_topology_state {
                        let refresh_plan = build_recovered_topology_refresh_plan(
                            local_host_id_for_refresh,
                            local_addr_for_refresh.clone(),
                            local_cql_broadcast_for_refresh.clone(),
                            &config_for_promotion.data_center,
                            &config_for_promotion.rack,
                            &peers,
                            &peer_cql_broadcasts,
                            &peer_internode_broadcasts,
                            &peer_dc_map,
                            &peer_racks,
                        );
                        let desired_raft_members = build_raft_members_from_node_info(&refresh_plan);
                        let raft_for_membership_repair = raft_arc.clone();
                        ferrosa_net::task_pool::TaskPool::current("raft-membership-repair").spawn(async move {
                            let mut interval =
                                tokio::time::interval(std::time::Duration::from_secs(2));
                            let mut clean_observations = 0u8;
                            loop {
                                interval.tick().await;
                                let metrics = raft_for_membership_repair.metrics().borrow().clone();
                                if metrics.state != openraft::ServerState::Leader {
                                    clean_observations = 0;
                                    continue;
                                }
                                let current_members = metrics
                                    .membership_config
                                    .nodes()
                                    .map(|(node_id, node)| (*node_id, node.clone()))
                                    .collect();
                                if !membership_addresses_need_repair(
                                    &current_members,
                                    &desired_raft_members,
                                ) {
                                    clean_observations = clean_observations.saturating_add(1);
                                    if clean_observations >= 2 {
                                        tracing::info!(
                                            "OpenRaft membership node addresses match recovered topology"
                                        );
                                        return;
                                    }
                                    continue;
                                }
                                clean_observations = 0;
                                if let Err(e) = raft_for_membership_repair
                                    .change_membership(
                                        openraft::ChangeMembers::SetNodes(
                                            desired_raft_members.clone(),
                                        ),
                                        true,
                                    )
                                    .await
                                {
                                    tracing::warn!(
                                        %e,
                                        "leader failed to repair OpenRaft membership node addresses; will retry"
                                    );
                                } else {
                                    tracing::info!(
                                        "submitted OpenRaft membership node-address repair"
                                    );
                                }
                            }
                        });
                    }
                    if has_recovered_topology_state && lid == local_node_id {
                        let refresh_plan = build_recovered_topology_refresh_plan(
                            local_host_id_for_refresh,
                            local_addr_for_refresh.clone(),
                            local_cql_broadcast_for_refresh.clone(),
                            &config_for_promotion.data_center,
                            &config_for_promotion.rack,
                            &peers,
                            &peer_cql_broadcasts,
                            &peer_internode_broadcasts,
                            &peer_dc_map,
                            &peer_racks,
                        );
                        let token_repair_plan = build_recovered_topology_token_repair_plan(
                            &refresh_plan,
                            config_for_promotion.num_tokens as usize,
                        );
                        for node_info in refresh_plan {
                            if let Err(e) = raft_arc
                                .client_write(crate::raft::RaftCommand {
                                    op: crate::raft::RaftOp::UpdateNodeInfo(node_info.clone()),
                                    schema_version: Uuid::new_v4(),
                                })
                                .await
                            {
                                tracing::warn!(
                                    host_id = %node_info.host_id,
                                    leader = lid,
                                    %e,
                                    "leader failed to refresh recovered topology metadata"
                                );
                            }
                        }
                        for (node_id, tokens) in token_repair_plan {
                            if let Err(e) = raft_arc
                                .client_write(crate::raft::RaftCommand {
                                    op: crate::raft::RaftOp::AssignTokens { node_id, tokens },
                                    schema_version: Uuid::new_v4(),
                                })
                                .await
                            {
                                tracing::warn!(
                                    node_id,
                                    leader = lid,
                                    %e,
                                    "leader failed to refresh recovered topology token assignment"
                                );
                            }
                        }
                    }
                    // This node as its own ring admission describes it.
                    let own_node_info = crate::raft::NodeInfo {
                        host_id: local_host_id_for_refresh,
                        addr: local_addr_for_refresh.clone(),
                        data_center: config_for_promotion.data_center.clone(),
                        rack: config_for_promotion.rack.clone(),
                        state: crate::raft::NodeState::Normal,
                        cql_broadcast: local_cql_broadcast_for_refresh.clone(),
                    };
                    if initialized_seed_membership {
                        // Author peer topology only AFTER a leader exists.
                        // Firing client_write() immediately after initialize()
                        // races with leader election and yields
                        // "has to forward request to: None, None" on the seed.
                        let seed_num_tokens = config_for_promotion.num_tokens as usize;

                        // Propose JoinNode + AssignTokens for the seed
                        // itself, so the seed's identity replicates to every
                        // follower's `state.members` / `state.token_map`.
                        // Without this, follower state machines only learn
                        // about *peers* and never about the seed — meaning
                        // their `system.peers` view reports zero tokens for
                        // the seed and writes coordinated through followers
                        // never land on the seed's token range.  Cassandra
                        // load tests then see roughly N-1 owners instead of
                        // N, and the "diabolical" single-owner pattern
                        // persists from the follower side.
                        // The seed initialized Raft but need not win the election.
                        // When it did not, these proposals come back
                        // `LeftToLeader`, and the leader re-proposes every voter
                        // the group has not admitted in the topology wait below
                        // (t_9c219a2b).
                        if propose_own_admission_once {
                            let (join_cmd, assign_cmd) =
                                ring_admission(own_node_info.clone(), seed_num_tokens);
                            if let Err(e) = crate::raft_forward::propose_ring_member_via_raft(
                                &raft_arc, join_cmd, assign_cmd,
                            )
                            .await
                            {
                                tracing::warn!(
                                    local = local_node_id,
                                    leader = lid,
                                    %e,
                                    "seed: ring admission for self failed after leader election"
                                );
                            }
                        }

                        let initialized_dcs = peer_dcs_for_init.load_full();
                        let initialized_racks = peer_racks_for_init.load_full();
                        for (peer_uuid, addr) in &initialized_peers {
                            let peer_node_id = uuid_to_node_id(*peer_uuid);
                            let peer_internode_broadcast = peer_manager_for_bootstrap.get_peer_internode_broadcast_sync(*peer_uuid);
                            let node_info = seed_join_node_info(
                                *peer_uuid,
                                *addr,
                                peer_internode_broadcast.as_deref(),
                                peer_manager_for_bootstrap.get_peer_cql_broadcast_sync(*peer_uuid),
                                &initialized_dcs,
                                &initialized_racks,
                                (
                                    &config_for_promotion.data_center,
                                    &config_for_promotion.rack,
                                ),
                            );
                            let join_cmd = crate::raft::RaftCommand {
                                op: crate::raft::RaftOp::JoinNode(node_info),
                                schema_version: Uuid::new_v4(),
                            };
                            let peer_tokens = crate::controller::token::deterministic_tokens_for_node(
                                peer_node_id,
                                seed_num_tokens,
                            );
                            let assign_cmd = crate::raft::RaftCommand {
                                op: crate::raft::RaftOp::AssignTokens {
                                    node_id: peer_node_id,
                                    tokens: peer_tokens,
                                },
                                schema_version: Uuid::new_v4(),
                            };
                            if let Err(e) = crate::raft_forward::propose_ring_member_via_raft(
                                &raft_arc,
                                join_cmd,
                                assign_cmd,
                            )
                            .await
                            {
                                tracing::warn!(
                                    peer = %peer_uuid,
                                    leader = lid,
                                    %e,
                                    "seed: ring admission for peer failed after leader election"
                                );
                            }
                        }
                        tracing::info!(
                            peer_count = initialized_peers.len(),
                            leader = lid,
                            "seed: submitted JoinNode + AssignTokens via Raft for every peer"
                        );
                    }
                    if !has_recovered_topology_state {
                        // Wait for every initial voter to own tokens before
                        // publishing the Cluster DDL path. Like the election wait,
                        // the deadline is reported, not obeyed (t_9c219a2b): it
                        // used to end in a bare `return`, which left the node
                        // `Forming` for good.
                        //
                        // Admission is the LEADER's job. A forwarded `JoinNode` or
                        // `AssignTokens` is refused by the leader's membership
                        // control by design ("legacy ownership/promotion requires
                        // verified membership admission"), so a follower cannot
                        // admit itself. And every node seeds ITS OWN entry into its
                        // local state machine at transition (`seed_topology`), which
                        // is never replicated, so only the leader can see what its
                        // followers lack. So the leader proposes its own admission
                        // now, and while the topology is incomplete re-proposes
                        // every voter missing from its ring. Followers wait.
                        if lid == local_node_id && propose_own_admission_once {
                            let (join_cmd, assign_cmd) = ring_admission(
                                own_node_info.clone(),
                                config_for_promotion.num_tokens as usize,
                            );
                            if let Err(e) = crate::raft_forward::propose_ring_member_via_raft(
                                &raft_arc,
                                join_cmd,
                                assign_cmd,
                            )
                            .await
                            {
                                tracing::warn!(%e, "leader: ring admission for self failed");
                            }
                        }
                        let voters: Vec<_> = raft_arc.metrics().borrow().membership_config.membership().voter_ids().collect();
                        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(formation_deadline_secs);
                        let mut overdue = false;
                        let mut next_readmission =
                            tokio::time::Instant::now() + INITIAL_TOPOLOGY_READMISSION_INTERVAL;
                        let mut last_readmission_error: Option<String> = None;
                        loop {
                            // Read the record before the ring: both are
                            // published by the apply, the ring first, so a
                            // cleared record is never paired with an older ring.
                            let unadmitted = **unadmitted_seed.load();
                            let mut missing = voters_awaiting_admission(
                                &voters,
                                (**ring_for_bootstrap.load()).as_deref(),
                                unadmitted,
                            );
                            if missing.is_empty() {
                                if overdue {
                                    tracing::warn!(
                                        voters = voters.len(),
                                        waited_secs = formation_deadline_secs,
                                        "initial voter topology published token ownership after its deadline"
                                    );
                                }
                                break;
                            }
                            if election_guard_cancel.is_cancelled() {
                                tracing::info!("shutdown before the initial voter topology published");
                                return;
                            }
                            let now = tokio::time::Instant::now();
                            if !overdue && now >= deadline {
                                overdue = true;
                                tracing::error!(
                                    voters = voters.len(),
                                    missing = ?missing,
                                    deadline_secs = formation_deadline_secs,
                                    "initial voter topology did not publish token ownership; refusing \
                                     client admission and still waiting"
                                );
                            }
                            if now >= next_readmission
                                && raft_arc.current_leader().await == Some(local_node_id)
                            {
                                next_readmission = now + INITIAL_TOPOLOGY_READMISSION_INTERVAL;
                                // This node has no connection to itself, so it
                                // is admitted from its own description.
                                let own_admission = missing
                                    .iter()
                                    .position(|id| *id == local_node_id)
                                    .map(|at| {
                                        missing.swap_remove(at);
                                        own_node_info.clone()
                                    });
                                let resolved = {
                                    let map = node_map_for_bootstrap
                                        .read()
                                        .unwrap_or_else(|e| e.into_inner());
                                    resolve_missing_voters(
                                        &missing,
                                        &map,
                                        &connected_peers_for_init.load_full(),
                                    )
                                };
                                let outcome = redrive_ring_admissions(
                                    &raft_arc,
                                    own_admission,
                                    resolved,
                                    &peer_manager_for_bootstrap,
                                    (&peer_dcs_for_init.load_full(), &peer_racks_for_init.load_full()),
                                    (&config_for_promotion.data_center, &config_for_promotion.rack),
                                    config_for_promotion.num_tokens as usize,
                                )
                                .await;
                                // Report the edges: a new failure, and the first
                                // success after one. Not every attempt.
                                match outcome {
                                    Ok(()) => {
                                        if last_readmission_error.take().is_some() {
                                            tracing::info!("leader: re-proposed the missing ring admissions");
                                        }
                                    }
                                    Err(e) => {
                                        if last_readmission_error.as_deref() != Some(e.as_str()) {
                                            tracing::warn!(
                                                error = %e,
                                                "leader: re-proposing a missing ring admission failed; retrying"
                                            );
                                            last_readmission_error = Some(e);
                                        }
                                    }
                                }
                            }
                            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        }
                    }
                    // The cluster DDL forward handler is already registered: it
                    // replaced the pair handler at the start of this transition
                    // (`LazyClusterDdlForwardHandler`), so a forward that raced
                    // this point was proposed through Raft, not applied locally.
                    if has_recovered_topology_state {
                        let voters=crate::raft::schema_applied::PeerVoters {
                            peers:&peer_manager_for_ddl, node_map:&node_map_for_ddl,
                        };
                        if !voters.await_rejoin(&raft_arc).await { return; }
                    }
                    let peers_for_drain = Arc::clone(&peer_manager_for_ddl);
                    let node_map_for_drain = Arc::clone(&node_map_for_ddl);
                    ddl_path.store(Arc::new(DdlPath::Cluster {
                        raft: raft_arc.clone(),
                        peer_manager: peer_manager_for_ddl,
                        node_map: node_map_for_ddl,
                        // A DDL committed into this DC is relayed to the other
                        // DCs — one copy each — by the controller's relay.
                        relay: ddl_relay.clone(),
                    }));


                    // Drain any DDL operations queued during Forming state.
                    let maybe_rx = ddl_queue_rx.lock().take();
                    if let Some(rx) = maybe_rx {
                        let raft_for_drain = raft_arc.clone();
                        let replayed = drain_ddl_queue(rx, |op| {
                            let raft = raft_for_drain.clone();
                            let peers = Arc::clone(&peers_for_drain);
                            let node_map = Arc::clone(&node_map_for_drain);
                            async move {
                                let voters = crate::raft::schema_applied::PeerVoters {
                                    peers: &peers,
                                    node_map: &node_map,
                                };
                                execute_via_raft(&raft, &op, &voters).await.map(|_| ())
                            }
                        })
                        .await;
                        if replayed > 0 {
                            tracing::info!(
                                count = replayed,
                                "replayed queued DDL operations from Forming state",
                            );
                        }
                    }

                    // --- ReplaySchema phase: schema convergence (all nodes) ---
                    //
                    // Every node replays its local schema so that all peers
                    // learn about user-created keyspaces/tables. The leader
                    // proposes directly via Raft; non-leaders forward to the
                    // leader via the existing PairDdlForward RPC.
                    {
                        let schema_snap = schema_for_replay.snapshot();
                        // See `keyspace_needs_cluster_replay` for why we
                        // use exact-match `is_system_keyspace` here
                        // instead of a `starts_with("system")` prefix
                        // check: `system_graph_<user_ks>` keyspaces are
                        // user-data-derived and MUST replicate.
                        let user_ks: Vec<_> = schema_snap
                            .keyspaces
                            .iter()
                            .filter(|(name, _)| keyspace_needs_cluster_replay(name))
                            .collect();
                        let user_tables: Vec<_> = schema_snap
                            .tables
                            .iter()
                            .filter(|((ks, _), _)| keyspace_needs_cluster_replay(ks))
                            .collect();

                        if !user_ks.is_empty() || !user_tables.is_empty() {
                            use super::bootstrap::replay_schema::{
                                replay_round, report_round, ForwardRetryPolicy, LabeledDdl,
                                ReplayTarget,
                            };
                            tracing::info!(
                                ks_count = user_ks.len(),
                                table_count = user_tables.len(),
                                is_leader = lid == local_node_id,
                                "replaying local schema to the Raft leader"
                            );
                            // Keyspaces first: a table's keyspace must exist
                            // when the table is applied.
                            let ops: Vec<LabeledDdl> = user_ks
                                .iter()
                                .map(|(name, ks)| LabeledDdl {
                                    label: (*name).clone(),
                                    op: DdlOperation::CreateKeyspace((*ks).clone()),
                                })
                                .chain(user_tables.iter().map(|((ks, tbl), table)| LabeledDdl {
                                    label: format!("{ks}.{tbl}"),
                                    op: DdlOperation::CreateTable(Box::new((*table).clone())),
                                }))
                                .collect();
                            let total = ops.len();
                            let policy = ForwardRetryPolicy::default();
                            let target = ReplayTarget {
                                raft: &raft_arc,
                                peer_manager: &peer_manager_for_bootstrap,
                                node_map: &node_map_for_bootstrap,
                                local_node_id,
                            };
                            // Round 1 inline, as before; retries run in the
                            // background so bootstrap is not held up by an
                            // election in progress (t_0b4e9b99).
                            let failures = replay_round(&target, ops).await;
                            if let Some((mut pending, mut delay)) =
                                report_round(&policy, 1, total, failures)
                            {
                                let raft = raft_arc.clone();
                                let peer_manager = peer_manager_for_bootstrap.clone();
                                let node_map = node_map_for_bootstrap.clone();
                                ferrosa_net::task_pool::TaskPool::current("schema-replay-retry").spawn(async move {
                                    let target = ReplayTarget {
                                        raft: &raft,
                                        peer_manager: &peer_manager,
                                        node_map: &node_map,
                                        local_node_id,
                                    };
                                    for round in 2..=policy.max_rounds {
                                        tokio::time::sleep(delay).await;
                                        let failures = replay_round(&target, pending).await;
                                        match report_round(&policy, round, total, failures) {
                                            Some((next, next_delay)) => {
                                                pending = next;
                                                delay = next_delay;
                                            }
                                            None => break,
                                        }
                                    }
                                });
                            }

                            // Types, indexes and functions: only those the
                            // group lacks and no member dropped (CL-107).
                            let raft = raft_arc.clone();
                            let peer_manager = peer_manager_for_bootstrap.clone();
                            let node_map = node_map_for_bootstrap.clone();
                            let schema = schema_for_replay.clone();
                            let at_start = schema_snap.clone();
                            let group = replicated_schema.clone();
                            let engine = storage_for_replay.clone();
                            ferrosa_net::task_pool::TaskPool::current("schema-object-replay").spawn(async move {
                                let target = ReplayTarget {
                                    raft: &raft,
                                    peer_manager: &peer_manager,
                                    node_map: &node_map,
                                    local_node_id,
                                };
                                super::bootstrap::replay_objects::replicate_missing_objects(
                                    &target, &engine, &schema, &at_start, &group,
                                )
                                .await;
                            });
                        }
                    }

                    if should_run_bootstrap_streaming(has_recovered_topology_state) {
                        // --- BootstrapStream phase: data streaming (all nodes) ---
                        //
                        // Every node reads from its local storage and streams
                        // partitions that belong to other nodes per the new ring.
                        // Nodes with no data complete instantly (zero iterations).
                        //
                        // Skip this on restart when topology was already recovered:
                        // the cluster is reforming, not adding new token owners.
                        tracing::info!("starting bootstrap streaming to new token owners");


                        if let Some(ring) = &**ring_for_bootstrap.load() {
                            let schema_snap = schema_for_bootstrap.snapshot();
                            let config = StreamConfig::default();
                            let node_map = node_map_for_bootstrap.read().unwrap_or_else(|e| e.into_inner()).clone();
                            let mut session_counter = 0_u64;

                            for (ks, tbl) in schema_snap.tables.keys() {
                                if ks.starts_with("system") {
                                    continue;
                                }
                                let table_id = ferrosa_storage::commitlog::TableId::new(ks, tbl);
                                // Prefer SSTable file streaming before any row-range scan.
                                // `StorageEngine::read_range` materializes all partitions from
                                // all SSTables before applying its limit; on large recovered
                                // tables that can OOM the joining/restarting node before the
                                // existing bulk path has a chance to run.
                                if let Err(e) = storage_for_bootstrap.flush_all() {
                                    tracing::warn!(%e, ks, tbl, "bootstrap: flush before SSTable stream failed; skipping row fallback to avoid unbounded materialization");
                                    continue;
                                }

                                let sstable_base = storage_for_bootstrap
                                    .data_dir()
                                    .join("sstables")
                                    .join(table_id.to_string());

                                let sstable_dirs: Vec<std::path::PathBuf> = match std::fs::read_dir(&sstable_base) {
                                    Ok(entries) => entries
                                        .filter_map(|e| e.ok())
                                        .filter(|e| e.path().is_dir())
                                        .map(|e| e.path())
                                        .collect(),
                                    Err(_) => {
                                        tracing::debug!(ks, tbl, "bootstrap: no SSTable dir at {}, using empty/small row path", sstable_base.display());
                                        vec![]
                                    }
                                };

                                let stream_plan = super::bootstrap::bootstrap_stream::plan_table_stream(
                                    super::bootstrap::bootstrap_stream::TableStreamPlanInput {
                                        sstable_dir_count: sstable_dirs.len(),
                                    },
                                );
                                if let super::bootstrap::bootstrap_stream::TableStreamPlan::SstableBulk { .. } = stream_plan {
                                    tracing::info!(
                                        ks,
                                        tbl,
                                        sstables = sstable_dirs.len(),
                                        "bootstrap: using SSTable bulk transfer before row materialization"
                                    );

                                    let mut sstable_streamed = false;
                                    for sstable_dir in &sstable_dirs {
                                        let sstable_id = sstable_dir
                                            .file_name()
                                            .map(|n| n.to_string_lossy().to_string())
                                            .unwrap_or_else(|| "unknown".to_string());

                                        for (&target_node_id, &target_uuid) in &node_map {
                                            if target_node_id == local_node_id {
                                                continue;
                                            }
                                            session_counter += 1;
                                            let request = SstableSendRequest {
                                                sstable_dir,
                                                keyspace: ks,
                                                table: tbl,
                                                sstable_id: &sstable_id,
                                                session_id: session_counter,
                                                source_node: local_node_id,
                                                chunk_size: config.chunk_size_bytes,
                                            };
                                            match StreamSender::send_sstable_files(
                                                &request,
                                                &peer_manager_for_bootstrap,
                                                target_uuid,
                                            )
                                            .await
                                            {
                                                Ok(bytes) => {
                                                    tracing::info!(
                                                        target = target_node_id,
                                                        bytes,
                                                        sstable_id = %sstable_id,
                                                        "bootstrap: SSTable streamed {ks}.{tbl}"
                                                    );
                                                    sstable_streamed = true;
                                                }
                                                Err(e) => {
                                                    tracing::warn!(
                                                        %e,
                                                        target = target_node_id,
                                                        sstable_id = %sstable_id,
                                                        "bootstrap: SSTable stream failed for {ks}.{tbl}; not falling back to unbounded row materialization"
                                                    );
                                                }
                                            }
                                        }
                                    }

                                    if !sstable_streamed {
                                        tracing::warn!(
                                            ks,
                                            tbl,
                                            sstables = sstable_dirs.len(),
                                            "bootstrap: all SSTable streams failed; leaving table for retry/repair instead of row materialization"
                                        );
                                    }
                                    continue;
                                }

                                match stream_plan {
                                    super::bootstrap::bootstrap_stream::TableStreamPlan::StreamRows => {}
                                    super::bootstrap::bootstrap_stream::TableStreamPlan::RetryRequired => {
                                        tracing::warn!(
                                            ks,
                                            tbl,
                                            "bootstrap: table stream requires retry/repair; skipping row streaming"
                                        );
                                        continue;
                                    }
                                    super::bootstrap::bootstrap_stream::TableStreamPlan::SstableBulk { .. } => unreachable!(
                                        "SSTable-backed bootstrap tables return above and never row-stream"
                                    ),
                                }

                                // Stream EVERY partition of the table, one at a
                                // time, into the per-owner batches. There is no row
                                // cap: the capped read this replaces silently dropped
                                // the tail of a table larger than the limit.
                                let super::bootstrap::bootstrap_stream::RowFallback { by_node, layout } = match super::bootstrap::bootstrap_stream::stream_row_fallback_into(
                                    &storage_for_bootstrap,
                                    &table_id,
                                    ks,
                                    tbl,
                                    local_node_id,
                                    |token| ring.primary_owner(token).unwrap_or(local_node_id),
                                ) {
                                    Ok(read) => read,
                                    Err(e) => {
                                        tracing::warn!(%e, ks, tbl, "bootstrap: failed to stream in-memory table");
                                        continue;
                                    }
                                };

                                for (target_node_id, mutations) in by_node {
                                    let target_uuid = node_map.get(&target_node_id).copied();

                                    if let Some(uuid) = target_uuid {
                                        session_counter += 1;
                                        let count = mutations.len();
                                        if let Err(e) = StreamSender::send_stream(
                                            crate::streaming::NumberedRows { layout: &layout, mutations },
                                            &peer_manager_for_bootstrap,
                                            uuid,
                                            session_counter,
                                            (i64::MIN, i64::MAX),
                                            local_node_id,
                                            &config,
                                        )
                                        .await
                                        {
                                            tracing::warn!(
                                                %e,
                                                target = target_node_id,
                                                "bootstrap streaming failed for {ks}.{tbl}"
                                            );
                                        } else {
                                            tracing::info!(
                                                target = target_node_id,
                                                count,
                                                "bootstrapped {ks}.{tbl} to node {target_node_id}"
                                            );
                                        }
                                    }
                                }
                            }
                            tracing::info!("bootstrap streaming complete on this node");
                        }

                        if lid != local_node_id {
                            let leader_uuid = {
                                let map = node_map_for_bootstrap.read().unwrap_or_else(|e| e.into_inner());
                                map.get(&lid).copied()
                            };
                            if let Some(leader_uuid) = leader_uuid {
                                let msg = Message::BootstrapComplete {
                                    node_id: local_id,
                                };
                                if let Err(e) = peer_manager_for_bootstrap
                                    .send(leader_uuid, msg, Lane::Data)
                                    .await
                                {
                                    tracing::warn!(%e, "failed to send BootstrapComplete to leader");
                                } else {
                                    tracing::info!("sent BootstrapComplete to leader");
                                }
                            }
                        }

                        if lid == local_node_id {
                            let promotion_timeout = config_for_promotion
                                .formation_timeout_secs
                                .map(|s| s / 3)
                                .unwrap_or(20);

                            let expected_count = all_node_ids_for_bootstrap
                                .iter()
                                .filter(|&&nid| nid != local_node_id)
                                .count();
                            let mut received_count = 0usize;
                            let deadline = tokio::time::Instant::now()
                                + std::time::Duration::from_secs(promotion_timeout);

                            tracing::info!(
                                expected = expected_count,
                                timeout_secs = promotion_timeout,
                                "leader waiting for BootstrapComplete from joining nodes"
                            );

                            while received_count < expected_count {
                                if tokio::time::Instant::now() >= deadline {
                                    tracing::warn!(
                                        received = received_count,
                                        expected = expected_count,
                                        "promotion timeout — proceeding with available nodes"
                                    );
                                    break;
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                                received_count = bootstrap_complete_counter
                                    .load(std::sync::atomic::Ordering::Relaxed);
                            }

                            tracing::info!(
                                received = received_count,
                                "proceeding to promote joining nodes"
                            );
                            for &nid in &all_node_ids_for_bootstrap {
                                // P0-4: a member still `Joining` without a
                                // verified bootstrap record must not be
                                // promoted here either. Formation peers are
                                // committed `Normal`, so this only bites a
                                // joiner that arrived through another path.
                                let unverified_joiner = ring_for_bootstrap
                                    .load()
                                    .as_ref()
                                    .as_ref()
                                    .and_then(|ring| {
                                        ring.get_node(nid).map(|info| {
                                            info.state == NodeState::Joining
                                                && !ring.bootstrap_complete(nid)
                                        })
                                    })
                                    .unwrap_or(false);
                                if unverified_joiner {
                                    tracing::error!(
                                        node_id = nid,
                                        "not promoting a Joining member with no verified \
                                         bootstrap record; it stays Joining until its \
                                         bootstrap completes"
                                    );
                                    continue;
                                }
                                if nid != local_node_id {
                                    let cmd = crate::raft::RaftCommand {
                                        op: crate::raft::RaftOp::SetNodeState {
                                            node_id: nid,
                                            state: NodeState::Normal,
                                        },
                                        schema_version: Uuid::new_v4(),
                                    };
                                    if let Err(e) = raft_arc.client_write(cmd).await {
                                        tracing::warn!(
                                            node_id = nid,
                                            %e,
                                            "failed to promote node to Normal"
                                        );
                                    }
                                }
                            }
                            tracing::info!("bootstrap complete — all nodes promoted to Normal");
                        }
                    } else {
                        tracing::info!(
                            "raft recovered committed topology; skipping bootstrap streaming and promotion"
                        );
                        // Recovery pass. The promote phase above runs only on a
                        // FRESH join. On restart it was skipped entirely, so a
                        // node that was mid-join when this leader last stopped
                        // stayed `Joining` FOREVER: `TokenRing::replicas()`
                        // skips non-Normal members, so that node's tokens were
                        // silently served by other nodes (repair run from it
                        // saw zero owned ranges, and its own full scans missed
                        // a partition).
                        //
                        // P0-4: a `Joining` member is EITHER a join whose
                        // promotion the restart lost OR a join whose bootstrap
                        // stream the restart cut off. Only the committed
                        // `RecordBootstrapComplete` tells them apart, so only
                        // recorded joiners are promoted here. The others stay
                        // `Joining` (out of `replicas()`) and must rerun their
                        // bootstrap; promoting them would make a replica with
                        // no data.
                        let member_states: std::collections::BTreeMap<u64, NodeState> =
                            match ring_for_bootstrap.load().as_ref().as_ref() {
                                Some(ring) => ring
                                    .node_ids()
                                    .into_iter()
                                    .filter_map(|id| ring.get_node(id).map(|info| (id, info.state)))
                                    .collect(),
                                None => std::collections::BTreeMap::new(),
                            };
                        let recorded: std::collections::BTreeSet<u64> =
                            match ring_for_bootstrap.load().as_ref().as_ref() {
                                Some(ring) => member_states
                                    .keys()
                                    .copied()
                                    .filter(|id| ring.bootstrap_complete(*id))
                                    .collect(),
                                None => std::collections::BTreeSet::new(),
                            };
                        let promote_plan = crate::repair::coordinator::promote_joining_members(
                            &member_states,
                            &recorded,
                        );
                        let awaiting = crate::repair::coordinator::joiners_awaiting_bootstrap(
                            &member_states,
                            &recorded,
                        );
                        if !awaiting.is_empty() {
                            tracing::error!(
                                ?awaiting,
                                local = local_node_id,
                                "recovered topology has Joining members with no verified \
                                 bootstrap record; they are NOT promoted and stay out of \
                                 replicas() until their bootstrap reruns and records completion"
                            );
                        }
                        // A joiner reruns its own bootstrap: it pulls every
                        // range it will own from the current replicas, records
                        // completion through Raft, then promotes itself. Other
                        // nodes only report it; the joiner holds the storage
                        // the data must land in.
                        if awaiting.contains(&local_node_id) {
                            rerun_local_bootstrap(
                                local_node_id,
                                raft_arc.clone(),
                                peer_manager_for_bootstrap.clone(),
                                ring_for_bootstrap.clone(),
                                storage_for_bootstrap.clone(),
                                &schema_for_bootstrap,
                            )
                            .await;
                        }
                        if !promote_plan.is_empty() {
                            let stuck: Vec<(u64, NodeState)> = member_states
                                .iter()
                                .filter(|(_, st)| !matches!(st, NodeState::Normal))
                                .map(|(id, st)| (*id, *st))
                                .collect();
                            tracing::warn!(
                                ?stuck,
                                "recovered topology still has non-Normal members — resuming \
                                 the Promote phase so their tokens stop being misrouted"
                            );
                            for op in promote_plan {
                                let cmd = crate::raft::RaftCommand {
                                    op,
                                    schema_version: Uuid::new_v4(),
                                };
                                // A recovery pass can run on ANY node, and
                                // `client_write` on a non-leader returns a
                                // ForwardToLeader hint rather than applying.
                                // Logging that as a failure left the node stuck
                                // (observed live: "has to forward request to:
                                // Some(...)"). Route it through the canonical
                                // classify-then-forward chain, the same one the
                                // membership refresh uses.
                                let outcome = match raft_arc.client_write(cmd.clone()).await {
                                    Ok(_) => Ok(()),
                                    Err(raft_err) => Err(
                                        crate::raft_forward::classify_client_write_error(
                                            &raft_err,
                                        ),
                                    ),
                                };
                                let dispatch_pm = peer_manager_for_bootstrap.clone();
                                let dispatch_ring = ring_for_bootstrap.clone();
                                let dispatch_result =
                                    crate::raft_forward::dispatch_propose_outcome(
                                        outcome,
                                        cmd,
                                        move |leader_node_id| {
                                            (**dispatch_ring.load()).as_ref().and_then(|ring| {
                                                ring.get_node(leader_node_id).map(|n| n.host_id)
                                            })
                                        },
                                        move |leader_uuid, cmd| {
                                            let pm = dispatch_pm.clone();
                                            async move {
                                                crate::raft_forward::forward_raft_command_to_leader(
                                                    pm.as_ref(),
                                                    leader_uuid,
                                                    cmd,
                                                )
                                                .await
                                            }
                                        },
                                    )
                                    .await;
                                if let Err(e) = dispatch_result {
                                    tracing::warn!(%e, "recovery promote failed");
                                }
                            }
                        }
                    }
                }
                None => {
                    // The wait above ends without a leader only at shutdown.
                    tracing::info!(
                        "shutdown before a raft leader was elected; cluster formation abandoned"
                    );
                }
            }

            // Store the raft instance so it is accessible via controller.raft()
            // (ADR-015: keyed by per-DC RaftGroupId).
            physical_registration.publish(|| {
                let prev = raft_groups_swap.load_full();
                let mut next: std::collections::HashMap<
                    crate::raft::RaftGroupId,
                    Arc<FerrosRaft>,
                > = (*prev).clone();
                next.insert(local_raft_group_id, raft_arc);
                raft_groups_swap.store(Arc::new(next));
            });
        });
    }
}

/// How often the leader re-proposes the admissions still missing from the
/// initial voter topology (t_9c219a2b). Long enough that the normal path, where
/// every voter is admitted within milliseconds of the election, never
/// re-proposes at all.
const INITIAL_TOPOLOGY_READMISSION_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(2);

/// A member's ring admission: `JoinNode` for `node_info`, then `AssignTokens`
/// with that member's deterministic tokens.
///
/// Re-proposing it is safe. `JoinNode` upserts the member and `AssignTokens`
/// inserts the same deterministic tokens again, so the formation wait can repeat
/// it until the admission lands instead of giving up after one attempt.
pub(super) fn ring_admission(
    node_info: NodeInfo,
    num_tokens: usize,
) -> (crate::raft::RaftCommand, crate::raft::RaftCommand) {
    let node_id = uuid_to_node_id(node_info.host_id);
    let tokens = crate::controller::token::deterministic_tokens_for_node(node_id, num_tokens);
    debug_assert_eq!(tokens.len(), num_tokens, "one token per vnode");
    (
        crate::raft::RaftCommand {
            op: crate::raft::RaftOp::JoinNode(node_info),
            schema_version: Uuid::new_v4(),
        },
        crate::raft::RaftCommand {
            op: crate::raft::RaftOp::AssignTokens { node_id, tokens },
            schema_version: Uuid::new_v4(),
        },
    )
}

/// The initial voters the group has not admitted with token ownership yet.
///
/// `unadmitted_seed` is this node while its ring entry is only its own local
/// seed. That entry looks complete in this node's ring and exists in nobody
/// else's, so without it a leader would never notice its own admission was lost
/// (CL-78).
pub(super) fn voters_awaiting_admission(
    voters: &[u64],
    ring: Option<&TokenRing>,
    unadmitted_seed: Option<u64>,
) -> Vec<u64> {
    let admitted = |id: u64| {
        unadmitted_seed != Some(id)
            && ring.is_some_and(|ring| {
                ring.get_node(id).is_some_and(|info| info.state.is_voter())
                    && !ring.tokens_for_node(id).is_empty()
            })
    };
    voters.iter().copied().filter(|id| !admitted(*id)).collect()
}

/// The voters the leader can re-admit, and the ones it cannot describe.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct MissingVoters {
    /// Missing voters that are connected now, with the host id from the Raft
    /// node map and the address they connected from.
    pub(super) admissible: Vec<(Uuid, SocketAddr)>,
    /// Missing voters with no node-map entry or no live connection. Their
    /// `NodeInfo` cannot be authored yet; they are retried on a later pass.
    pub(super) unresolved: Vec<u64>,
}

/// Pair each voter missing from the ring with what the leader needs to
/// re-propose its admission: its host id (Raft node map) and its address (the
/// live connection). Order follows `missing`, so retries are deterministic.
pub(super) fn resolve_missing_voters(
    missing: &[u64],
    node_map: &std::collections::HashMap<u64, Uuid>,
    connected: &[(Uuid, SocketAddr)],
) -> MissingVoters {
    let mut resolved = MissingVoters {
        admissible: Vec::with_capacity(missing.len()),
        unresolved: Vec::new(),
    };
    for &node_id in missing {
        let connection = node_map
            .get(&node_id)
            .and_then(|host| connected.iter().find(|(peer, _)| peer == host));
        match connection {
            Some(&(host, addr)) => resolved.admissible.push((host, addr)),
            None => resolved.unresolved.push(node_id),
        }
    }
    debug_assert_eq!(
        resolved.admissible.len() + resolved.unresolved.len(),
        missing.len(),
        "every missing voter is either admissible or unresolved"
    );
    resolved
}

/// On the leader, re-propose its own ring admission when the group lacks it
/// (`own`), and that of every admissible missing voter, authored exactly as the
/// seed authors a peer's (`seed_join_node_info` plus deterministic tokens).
/// Proposes every one before reporting, so one
/// failure does not starve the rest; the error names the first failure and
/// every voter that could not be described.
async fn redrive_ring_admissions(
    raft: &FerrosRaft,
    own: Option<NodeInfo>,
    missing: MissingVoters,
    peer_manager: &PeerManager,
    peer_topology: (
        &std::collections::HashMap<Uuid, String>,
        &std::collections::HashMap<Uuid, String>,
    ),
    local_topology: (&str, &str),
    num_tokens: usize,
) -> std::result::Result<(), String> {
    let peers = missing.admissible.into_iter().map(|(host, addr)| {
        let broadcast = peer_manager.get_peer_internode_broadcast_sync(host);
        seed_join_node_info(
            host,
            addr,
            broadcast.as_deref(),
            peer_manager.get_peer_cql_broadcast_sync(host),
            peer_topology.0,
            peer_topology.1,
            local_topology,
        )
    });
    let mut first_error: Option<String> = None;
    for info in own.into_iter().chain(peers) {
        let host = info.host_id;
        let (join_cmd, assign_cmd) = ring_admission(info, num_tokens);
        let outcome =
            crate::raft_forward::propose_ring_member_via_raft(raft, join_cmd, assign_cmd).await;
        match outcome {
            Ok(crate::raft_forward::RingAdmission::Committed) => {}
            // Leadership moved mid-pass; the new leader re-drives.
            Ok(crate::raft_forward::RingAdmission::LeftToLeader) => {
                first_error.get_or_insert_with(|| format!("{host}: no longer the raft leader"));
            }
            Err(e) => {
                first_error.get_or_insert_with(|| format!("{host}: {e}"));
            }
        }
    }
    match (first_error, missing.unresolved.is_empty()) {
        (None, true) => Ok(()),
        (error, _) => Err(format!(
            "{}; not connected or not in the node map: {:?}",
            error.as_deref().unwrap_or("no proposal failed"),
            missing.unresolved
        )),
    }
}

/// Pauses before each extra re-open of the Raft log store, after the production
/// retry budget (`LockRetryPolicy::DEFAULT`) has been exhausted.
///
/// Bounded, and deliberately short: the last re-open starts 3 s after the first
/// failure, and only a transition that has already lost its Raft is ever on this
/// path. Nothing here widens the production budget — sled's lock is taken for
/// the node's whole lifetime when the holder is another live node, so a real
/// dual-open conflict still surfaces a typed error after this schedule too.
const LOG_STORE_RECOVERY_PAUSES_MS: [u64; 4] = [200, 400, 800, 1600];

/// Open the Raft log store, re-opening through the in-process directory-lock
/// race (t_e67af7e7) after the production retry budget has been exhausted.
///
/// `SledLogStore::new` retries under `LockRetryPolicy::DEFAULT` (10 attempts,
/// 50 ms apart, ~490 ms) — deliberately short, because a formation attempt that
/// waits longer misses its leader window (CL-Tsledrevert). That budget is NOT
/// widened here. What is added is what happens when it is exhausted. On
/// 2026-10-13, three real node processes started under deliberate CPU
/// contention on one box, and the production open gave up (`sled directory lock
/// still held; giving up ... attempts=10 waited_ms=488`) while another
/// in-process handle still held sled's directory lock. The caller at that point
/// used to `return` from the whole cluster transition: the node was left in
/// `Forming` with NO Raft instance and nothing armed to try again, so `/readyz`
/// answered `{"ready":false,"waiting_for":"raft_leader"}` — "raft not yet
/// initialized" — for as long as the process lived, no leader could ever be
/// elected on it, and only an unrelated later peer event re-drove the
/// transition. The lock is released within milliseconds to seconds of the
/// give-up, so a short bounded re-open recovers the node instead of abandoning
/// consensus (t_4e9a3e61).
// sled::Error is third-party; this opens the Raft log store at startup.
#[allow(clippy::result_large_err)]
pub(super) fn open_raft_log_store_with_recovery(
    raft_dir: &std::path::Path,
) -> Result<SledLogStore, sled::Error> {
    let first = match SledLogStore::new(raft_dir) {
        Ok(store) => return Ok(store),
        Err(e) => e,
    };
    if !SledLogStore::is_lock_contention(&first) {
        // Not the in-process lock race: re-opening would not tell us anything.
        return Err(first);
    }
    let mut last = first;
    for (attempt, pause_ms) in LOG_STORE_RECOVERY_PAUSES_MS.iter().enumerate() {
        tracing::warn!(
            dir = %raft_dir.display(),
            attempt = attempt + 1,
            pause_ms,
            %last,
            "raft log store open gave up; re-opening (in-process lock contention, t_e67af7e7)"
        );
        std::thread::sleep(std::time::Duration::from_millis(*pause_ms));
        match SledLogStore::new(raft_dir) {
            Ok(store) => {
                tracing::info!(
                    dir = %raft_dir.display(),
                    attempt = attempt + 1,
                    "raft log store recovered after the production retry gave up"
                );
                return Ok(store);
            }
            Err(e) if !SledLogStore::is_lock_contention(&e) => return Err(e),
            Err(e) => last = e,
        }
    }
    Err(last)
}

// ---------------------------------------------------------------------------
// ClusterInviteHandler — connects to discovered peers on invite receipt
// ---------------------------------------------------------------------------

/// RPC handler for `ClusterInvite` messages.
///
/// When a node receives a `ClusterInvite`, it:
/// 1. Connects to any peers listed in the invite that it doesn't already know.
/// 2. Re-broadcasts the invite to those newly connected peers.
/// 3. Replies with `ClusterInviteAck`.
pub struct ClusterInviteHandler {
    local_host_id: Uuid,
    peer_manager: Arc<PeerManager>,
    net_config: Arc<NetConfig>,
    /// Weak reference to the ModeController for triggering cluster transition
    /// when this node receives a ClusterInvite while in Pair mode.
    controller: std::sync::Weak<ModeController>,
}

impl ClusterInviteHandler {
    pub fn new(
        local_host_id: Uuid,
        peer_manager: Arc<PeerManager>,
        net_config: Arc<NetConfig>,
        controller: std::sync::Weak<ModeController>,
    ) -> Self {
        Self {
            local_host_id,
            peer_manager,
            net_config,
            controller,
        }
    }
}

#[async_trait::async_trait]
impl RpcHandler for ClusterInviteHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        let (initiator, peers) = match msg {
            Message::ClusterInvite { initiator, peers } => (initiator, peers),
            _ => return None,
        };

        tracing::info!(
            %initiator,
            peer_count = peers.len(),
            "received ClusterInvite"
        );

        // Find peers we don't already know about, plus peers whose
        // address has changed since we last connected. The address-
        // change case is critical for recovery: when a node is recreated
        // (eg `podman compose up -d` after a stop+rm), it comes up with
        // a fresh container IP. The old peer entry in peer_manager
        // points at the dead address and `has_live_peer` returns true
        // (the entry exists, even if the underlying TCP pool is broken).
        // Without refreshing on address change, every peer keeps trying
        // to reach the recreated node at its dead address forever
        // ("No route to host"), Raft replication times out, and reads
        // at LOCAL_QUORUM fail.
        let mut new_peers = Vec::new();
        for (peer_id, peer_addr) in &peers {
            let known_addr = self.peer_manager.peer_addr(*peer_id).await;
            let live = self.peer_manager.has_live_peer(*peer_id);
            match plan_invite_peer_connection(
                self.local_host_id,
                *peer_id,
                *peer_addr,
                known_addr.as_deref(),
                live,
            ) {
                InvitePeerConnectionPlan::SkipSelf | InvitePeerConnectionPlan::AlreadyConnected => {
                }
                InvitePeerConnectionPlan::KeepLiveKnownPeer {
                    known_addr,
                    invite_addr,
                } => {
                    tracing::warn!(
                        peer = %peer_id,
                        %known_addr,
                        %invite_addr,
                        "cluster invite: ignoring conflicting address for live peer"
                    );
                }
                InvitePeerConnectionPlan::Connect {
                    reverse_addr,
                    previous_addr,
                } => {
                    if previous_addr.as_deref() != Some(&reverse_addr.to_string()) {
                        tracing::info!(
                            peer = %peer_id,
                            old_addr = ?previous_addr,
                            new_addr = %reverse_addr,
                            "cluster invite: peer address changed, refreshing reverse connection"
                        );
                    }
                    new_peers.push((*peer_id, reverse_addr));
                }
            }
        }

        // Connect to unknown peers using a local JoinSet so we can await
        // completion before re-broadcasting (replaces raw tokio::spawn +
        // fixed 500ms sleep).
        let mut connect_tasks = tokio::task::JoinSet::new();
        let raft_rt_for_connect = self.peer_manager.raft_runtime();
        let data_rt_for_connect = self.peer_manager.data_runtime();
        // Resolve the controller once for the per-peer connect cooldown below.
        // A live upgrade is the normal case; if it fails the node is shutting
        // down (no further invite rounds, so no storm to guard against).
        let connect_cooldown_ctrl = self.controller.upgrade();
        for (peer_id, reverse_addr) in &new_peers {
            // Rate-limit connect attempts per discovered peer. A peer that can
            // never be reached (stale host_id, dead listener) would otherwise
            // be re-dialed on every invite round, and the re-broadcast below
            // keeps the rounds coming — a self-amplifying connection storm that
            // exhausts the local ephemeral port range and wedges all outbound
            // networking. The cooldown caps it to one attempt per peer per
            // CLUSTER_RECONNECT_INVITE_COOLDOWN, mirroring invite delivery.
            if let Some(ctrl) = connect_cooldown_ctrl.as_ref() {
                let mut recent = ctrl.recent_invite_connects.lock();
                if !super::invite::reserve_reconnect_invite(
                    &mut recent,
                    *peer_id,
                    std::time::Instant::now(),
                    super::CLUSTER_RECONNECT_INVITE_COOLDOWN,
                    super::MAX_CONNECTED_PEERS,
                ) {
                    tracing::debug!(
                        peer = %peer_id,
                        "cluster invite: connect to discovered peer suppressed by cooldown"
                    );
                    continue;
                }
            }

            if let Some(ctrl) = connect_cooldown_ctrl.as_ref() {
                if !ctrl.admit_dial_target(*peer_id, *reverse_addr) {
                    continue;
                }
            }
            let pm = self.peer_manager.clone();
            let cfg = self.net_config.clone();
            let local_id = self.local_host_id;
            let uuid = *peer_id;
            let addr = *reverse_addr;
            let raft_rt = raft_rt_for_connect.clone();
            let data_rt = data_rt_for_connect.clone();

            connect_tasks.spawn(async move {
                match PriorityPool::connect(cfg, local_id, &addr.to_string(), raft_rt, data_rt)
                    .await
                {
                    Ok(pool) => {
                        pm.add_peer((uuid, addr), pool).await;
                        tracing::info!(
                            %uuid,
                            %addr,
                            "cluster invite: connected to discovered peer"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(
                            %uuid,
                            %e,
                            "cluster invite: failed to connect to discovered peer"
                        );
                    }
                }
            });
        }

        // Wait for all connection tasks to complete, then re-broadcast
        // immediately. This replaces the previous raw tokio::spawn + 500ms
        // sleep, providing both panic visibility and faster re-broadcast.
        if !new_peers.is_empty() {
            let pm = self.peer_manager.clone();
            let invite = Message::ClusterInvite {
                initiator,
                peers: peers.clone(),
            };

            // Drain the JoinSet — log any panicked tasks.
            while let Some(result) = connect_tasks.join_next().await {
                if let Err(e) = result {
                    tracing::error!("invite handler connection task panicked: {e}");
                }
            }

            // Re-broadcast immediately now that connections are established.
            for (peer_id, _) in &new_peers {
                if let Err(e) = pm.fire(*peer_id, invite.clone(), Lane::Data).await {
                    tracing::debug!(
                        peer = %peer_id,
                        %e,
                        "cluster invite: re-broadcast failed (peer may not be connected yet)"
                    );
                }
            }
        }

        // If this node is in Pair mode, the invite signals that a 3rd node
        // has joined and we should transition to cluster mode. Without this,
        // only the node that saw the 3rd peer connection transitions — the
        // other nodes stay in Pair forever and never register Raft handlers.
        if let Some(ctrl) = self.controller.upgrade() {
            // Resolve the initiator's address FIRST — it awaits, and a std
            // `transition_guard` must not be held across an await (that would make
            // this RPC handler's future `!Send` and it would not compile). This is
            // the order FMEA CL-25 prescribes: resolve, then guard, then transition.
            // Include the initiator in the peer list so that all nodes have a
            // complete view of cluster membership. Without this, a node receiving
            // the invite would only see a subset of peers and might incorrectly
            // determine the seed (RC-3 race).
            let mut all_peers: Vec<(Uuid, std::net::SocketAddr)> = peers
                .iter()
                .filter(|(id, _)| *id != self.local_host_id)
                .cloned()
                .collect();
            // Add the initiator if not already in the list. Use the sender's
            // address from the RPC handler (from.1).
            if initiator != self.local_host_id && !all_peers.iter().any(|(id, _)| *id == initiator)
            {
                let known = self.peer_manager.peer_addr(initiator).await;
                let advertised = self
                    .peer_manager
                    .get_peer_internode_broadcast_sync(initiator);
                let (addr, assumed) = plan_invite_initiator_addr(
                    known.as_deref(),
                    advertised.as_deref(),
                    from.1,
                    self.net_config.bind_addr.port(),
                );
                if assumed {
                    tracing::warn!(
                        %initiator,
                        observed = %from.1,
                        chosen = %addr,
                        "cluster invite: initiator's internode address unknown; \
                         assuming it shares our internode port"
                    );
                }
                all_peers.push((initiator, addr));
            }

            // Hold `transition_guard` across the mode re-read and the transition,
            // exactly as every other caller does (`on_peer_connected`,
            // `on_inbound_peer`, the deferred boot re-drive, `upgrade()`). Every
            // invite receiver re-broadcasts the invite, so copies arrive together
            // — 0.34 ms apart on a real 3-node start — and without the guard both
            // copies see Pair and both call `transition_to_cluster`. The second one
            // then re-opens the sled Raft directory that the first one's Raft
            // already holds, burns the whole ~490 ms lock-retry budget and returns
            // from the transition, dead-ending the node in Forming with no Raft
            // (FMEA CL-25; the give-up in the node log of t_4e9a3e61). The re-entry
            // check inside `transition_to_cluster` sits 345 lines AFTER that open,
            // so it cannot prevent this — only the guard can.
            let _transition_guard = ctrl.transition_guard.lock();
            let mode = ctrl.mode();
            if (mode == DeploymentMode::Pair || mode == DeploymentMode::Standalone)
                && all_peers.len() >= 2
            {
                tracing::info!(
                    peer_count = all_peers.len(),
                    "cluster invite: triggering cluster transition from {mode:?}"
                );
                ctrl.transition_to_cluster(all_peers);
            }
        }

        Some(Message::ClusterInviteAck {
            host_id: self.local_host_id,
        })
    }
}

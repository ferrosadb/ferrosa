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

//! Raft network adapter wrapping ferrosa-net's [`PeerManager`].
//!
//! [`FerrosRaftNetworkFactory`] implements openraft's `RaftNetworkFactory` and
//! creates [`FerrosRaftNetwork`] instances, one per target node.  Each
//! `FerrosRaftNetwork` serialises openraft RPCs with bincode, wraps them in the
//! appropriate [`Message`] variant, and sends them over [`Lane::Raft`] through
//! the `PeerManager`.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytes::Bytes;
use openraft::error::{InstallSnapshotError, NetworkError, RPCError, RaftError, Unreachable};
use openraft::network::RPCOption;
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    PreVoteRequest, PreVoteResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, RaftNetwork, RaftNetworkFactory};
use uuid::Uuid;

use ferrosa_net::codec::Lane;
use ferrosa_net::error::{NetError, NetErrorKind};
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;

use super::replication_health::ReplicationHealth;
use super::FerrosRaftConfig;

/// Delay before handing a transient reconnecting lane back to OpenRaft as
/// `Unreachable`.
///
/// OpenRaft's replication core enters `backoff_drain_events` after an
/// `Unreachable` error. Returning Ferrosa's local `NetErrorKind::Reconnecting`
/// immediately can turn a transient lane reconnect into a hot event-drain loop
/// on one runtime worker. Sleeping here makes the Raft network future itself
/// carry the reconnect backoff instead of fast-failing into OpenRaft.
const RAFT_RECONNECTING_ERROR_BACKOFF: std::time::Duration = std::time::Duration::from_millis(500);
const RPC_TIMEOUT_CLEANUP_HEADROOM: Duration = Duration::from_millis(50);

// ---------------------------------------------------------------------------
// FerrosRaftNetworkFactory
// ---------------------------------------------------------------------------

/// Factory that creates per-node [`FerrosRaftNetwork`] instances.
///
/// Maintains a mapping from openraft `u64` node IDs to ferrosa [`Uuid`] host
/// IDs so that the underlying [`PeerManager`] (which works with `Uuid`) can be
/// driven by openraft (which works with `u64`).
pub struct FerrosRaftNetworkFactory {
    peer_manager: Arc<PeerManager>,
    /// Maps openraft u64 node IDs to ferrosa Uuid host IDs.
    ///
    /// Uses `std::sync::RwLock` rather than `tokio::sync::RwLock` because the
    /// critical section is a trivial `HashMap::insert` — no async work is done
    /// under the lock.  This allows `register_node` to be called from both sync
    /// and async contexts without `block_on` / `block_in_place` gymnastics.
    node_map: Arc<RwLock<HashMap<u64, Uuid>>>,
    /// Where snapshot-chunk send outcomes are recorded per target.
    replication_health: Arc<ReplicationHealth>,
}

impl FerrosRaftNetworkFactory {
    /// Create a new factory backed by `peer_manager`, recording snapshot-send
    /// outcomes into `replication_health`.
    pub fn new(peer_manager: Arc<PeerManager>, replication_health: Arc<ReplicationHealth>) -> Self {
        Self {
            peer_manager,
            node_map: Arc::new(RwLock::new(HashMap::new())),
            replication_health,
        }
    }

    /// Register a node ID -> host ID mapping.
    ///
    /// Must be called before openraft asks the factory to create a network
    /// client for a given node ID.  Safe to call from both sync and async
    /// contexts.
    pub fn register_node(&self, node_id: u64, host_id: Uuid) {
        self.node_map
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(node_id, host_id);
    }

    /// Async version of `register_node` — kept for API compatibility.
    pub async fn register_node_async(&self, node_id: u64, host_id: Uuid) {
        self.register_node(node_id, host_id);
    }

    /// Return a clone of the `Arc` pointing to the node_id → host_id mapping.
    ///
    /// Callers such as [`crate::ddl_path::DdlPath::Cluster`] can hold this
    /// reference to resolve a Raft leader `u64` NodeId to the `Uuid` needed by
    /// [`ferrosa_net::peer::PeerManager`] without duplicating the map.
    pub fn node_map(&self) -> Arc<std::sync::RwLock<std::collections::HashMap<u64, Uuid>>> {
        Arc::clone(&self.node_map)
    }

    /// Look up the host UUID for a given openraft node ID.
    fn resolve_host_id(&self, node_id: u64) -> Option<Uuid> {
        self.node_map
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&node_id)
            .copied()
    }
}

impl RaftNetworkFactory<FerrosRaftConfig> for FerrosRaftNetworkFactory {
    type Network = FerrosRaftNetwork;

    async fn new_client(&mut self, target: u64, _node: &BasicNode) -> FerrosRaftNetwork {
        // The host UUID is resolved PER RPC, never baked in here: openraft
        // caches this client per target, and a client built before the
        // node_id → host_id registration landed used to freeze `Uuid::nil()`
        // forever — every retry then failed with "unknown peer: 00000000-…"
        // and the cluster never healed even after the peer registered. Two
        // live manifestations: the CI formation race (seed initializes raft
        // before `register_node` runs for its peers → Vote RPCs unroutable →
        // candidate stuck at term 1 while everyone else stays a Learner) and
        // the 2026-07-16 dev-cluster incident (AppendEntries retry loop at
        // 500 ms for hours). Resolving at send time makes a late
        // registration heal the client on its next retry.
        if self.resolve_host_id(target).is_none() {
            tracing::info!(
                node_id = target,
                "raft network client created before host_id registration; \
                 RPCs are Unreachable until the mapping registers, then heal"
            );
        }

        FerrosRaftNetwork {
            peer_manager: Arc::clone(&self.peer_manager),
            target,
            node_map: Arc::clone(&self.node_map),
            replication_health: Arc::clone(&self.replication_health),
        }
    }
}

// ---------------------------------------------------------------------------
// FerrosRaftNetwork
// ---------------------------------------------------------------------------

/// A single-target network connection for Raft RPCs.
///
/// All methods serialise the request with bincode, forward it via
/// [`PeerManager::send`] on [`Lane::Raft`], and deserialise the response.
///
/// The target's host UUID is looked up in the shared `node_map` on EVERY
/// RPC (a `HashMap` read under an uncontended `RwLock` — noise next to a
/// network round-trip). An unregistered target yields
/// [`openraft::error::Unreachable`], which openraft backs off and retries —
/// and the retry succeeds as soon as `register_node` lands. Never cache the
/// resolution here: a frozen nil UUID is permanent unreachability.
pub struct FerrosRaftNetwork {
    peer_manager: Arc<PeerManager>,
    target: u64,
    node_map: Arc<RwLock<HashMap<u64, Uuid>>>,
    replication_health: Arc<ReplicationHealth>,
}

impl FerrosRaftNetwork {
    /// Resolve the target's host UUID from the live registration map.
    /// `None` until `register_node(target, ..)` has been called.
    fn current_target_host_id(&self) -> Option<Uuid> {
        self.node_map
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&self.target)
            .copied()
    }
}

/// Error for an RPC attempted before the target's `node_id → host_id`
/// mapping registered. Mapped to [`openraft::error::Unreachable`] so
/// openraft backs off and retries (the retry heals once registration lands).
#[derive(Debug)]
struct UnresolvedRaftTarget(u64);

impl std::fmt::Display for UnresolvedRaftTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "raft node {} has no registered host_id yet (registration pending)",
            self.0
        )
    }
}

impl std::error::Error for UnresolvedRaftTarget {}

/// Serialise `value` with bincode, wrapping any error as an openraft
/// [`RPCError`] (specifically a [`NetworkError`]).
///
/// openraft's error types are large by design (dictated by the crate).
#[allow(clippy::result_large_err)]
///
/// The body is in v0.41.4's column layout unless some column carries
/// `char_width` (see `cluster_config_wire::serialize_compatible`), so a peer
/// still on v0.41.4 reads every request that does not need the new field.
fn encode<T: serde::Serialize>(
    value: &T,
) -> Result<Bytes, RPCError<u64, BasicNode, RaftError<u64>>> {
    crate::config::cluster_config_wire::serialize_compatible(value)
        .map(|(bytes, _layout)| Bytes::from(bytes))
        .map_err(|e| RPCError::Network(NetworkError::new(&*e)))
}

/// Deserialise `bytes` with bincode into `T`, mapping errors to openraft's
/// [`NetworkError`] (the response was received but was malformed).
///
/// openraft's error types are large by design (dictated by the crate).
#[allow(clippy::result_large_err)]
fn decode<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> Result<T, RPCError<u64, BasicNode, RaftError<u64>>> {
    bincode::deserialize(bytes).map_err(|e| RPCError::Network(NetworkError::new(&*e)))
}

/// Deserialise `bytes` with bincode into `T` for InstallSnapshot error variant.
///
/// openraft's error types are large by design (dictated by the crate).
#[allow(clippy::result_large_err)]
fn decode_snapshot<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> Result<T, RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>> {
    bincode::deserialize(bytes).map_err(|e| RPCError::Network(NetworkError::new(&*e)))
}

/// Map a [`ferrosa_net::error::NetError`] to openraft's [`Unreachable`] so
/// that openraft backs off before retrying the node.
fn net_error_to_unreachable(
    e: ferrosa_net::error::NetError,
) -> RPCError<u64, BasicNode, RaftError<u64>> {
    RPCError::Unreachable(Unreachable::new(&e))
}

/// Same mapping for the InstallSnapshot error variant.
fn net_error_to_unreachable_snapshot(
    e: ferrosa_net::error::NetError,
) -> RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>> {
    RPCError::Unreachable(Unreachable::new(&e))
}

async fn backoff_transient_raft_reconnect(e: &NetError) {
    if matches!(e.kind(), NetErrorKind::Reconnecting) {
        tokio::time::sleep(RAFT_RECONNECTING_ERROR_BACKOFF).await;
    }
}

fn lane_timeout_for_rpc(option: &RPCOption) -> Duration {
    option
        .hard_ttl()
        .checked_sub(RPC_TIMEOUT_CLEANUP_HEADROOM)
        .unwrap_or_else(|| option.hard_ttl())
}

impl RaftNetwork<FerrosRaftConfig> for FerrosRaftNetwork {
    /// Forward an `AppendEntries` RPC to the target node.
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<FerrosRaftConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let Some(target_host_id) = self.current_target_host_id() else {
            tracing::warn!(
                node_id = self.target,
                "AppendEntries before host_id registration; Unreachable until it lands"
            );
            return Err(RPCError::Unreachable(Unreachable::new(
                &UnresolvedRaftTarget(self.target),
            )));
        };
        let payload = encode(&rpc)?;
        let response = match self
            .peer_manager
            .send_with_timeout(
                target_host_id,
                Message::RaftAppendEntries(payload),
                Lane::Raft,
                lane_timeout_for_rpc(&option),
            )
            .await
        {
            Ok(response) => response,
            Err(e) => {
                tracing::warn!(target = %target_host_id, %e, "AppendEntries send failed");
                backoff_transient_raft_reconnect(&e).await;
                return Err(net_error_to_unreachable(e));
            }
        };

        match response {
            Message::RaftAppendResponse(bytes) => decode(&bytes),
            other => {
                tracing::error!(target = %target_host_id, msg_type = ?other.msg_type(), "AppendEntries got unexpected response type");
                Err(RPCError::Network(NetworkError::new(&UnexpectedResponse(
                    format!("expected RaftAppendResponse, got {:?}", other.msg_type()),
                ))))
            }
        }
    }

    /// Forward an `InstallSnapshot` RPC chunk to the target node, recording
    /// the outcome in the per-peer consecutive snapshot-send failure streak
    /// (outage 2026-10-10, D4): ~160,000 failed cycles to one follower were
    /// visible only by reading logs.
    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<FerrosRaftConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        let result = self.send_install_snapshot(rpc, option).await;
        self.replication_health
            .record_snapshot_send(self.target, result.is_ok());
        if let Err(e) = &result {
            tracing::debug!(
                node_id = self.target,
                consecutive_failures = self.replication_health.snapshot_send_failures(self.target),
                error = %e,
                "InstallSnapshot chunk failed"
            );
        }
        result
    }

    /// Forward a `Vote` RPC to the target node.
    async fn vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.send_vote(rpc, option).await
    }

    /// Send a PreVote probe (Ongaro §9.6, ADR-012).
    ///
    /// Mirrors [`Self::vote`] but carries `Message::RaftPreVote`, so a peer
    /// running a build without PreVote rejects the frame rather than
    /// misreading a non-mutating probe as a real, term-advancing vote.
    ///
    /// A failure here is a "no", not an error to retry: `run_pre_vote_round`
    /// counts anything that is not an explicit grant as a rejection and the
    /// node stays a Follower. That is the safe direction — a missed pre-vote
    /// costs one election timeout, while a false grant is what inflates terms.
    async fn pre_vote(
        &mut self,
        rpc: PreVoteRequest<u64>,
        option: RPCOption,
    ) -> Result<PreVoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        self.send_pre_vote(rpc, option).await
    }
}

// The bodies of the `RaftNetwork` methods above. openraft's error types are
// large by design (dictated by the crate), as on the trait methods themselves.
#[allow(clippy::result_large_err)]
impl FerrosRaftNetwork {
    async fn send_install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<FerrosRaftConfig>,
        option: RPCOption,
    ) -> Result<
        InstallSnapshotResponse<u64>,
        RPCError<u64, BasicNode, RaftError<u64, InstallSnapshotError>>,
    > {
        let Some(target_host_id) = self.current_target_host_id() else {
            tracing::warn!(
                node_id = self.target,
                "InstallSnapshot before host_id registration; Unreachable until it lands"
            );
            return Err(RPCError::Unreachable(Unreachable::new(
                &UnresolvedRaftTarget(self.target),
            )));
        };
        let payload = bincode::serialize(&rpc)
            .map(Bytes::from)
            .map_err(|e| RPCError::Network(NetworkError::new(&*e)))?;

        // W4.13 (Sprint 4): InstallSnapshot rides on the Bulk lane,
        // not the Raft lane.  Sending a 100 MB snapshot down Lane::Raft
        // pushed AppendEntries p99 from ~5 ms to ~600 ms, well over
        // election_timeout_min, causing avoidable elections.
        // See `crate::raft::snapshot_transport::snapshot_lane`.
        let response = match self
            .peer_manager
            .send_with_timeout(
                target_host_id,
                Message::RaftInstallSnapshot(payload),
                crate::raft::snapshot_transport::snapshot_lane(),
                lane_timeout_for_rpc(&option),
            )
            .await
        {
            Ok(response) => response,
            Err(e) => {
                backoff_transient_raft_reconnect(&e).await;
                return Err(net_error_to_unreachable_snapshot(e));
            }
        };

        match response {
            // The install-snapshot response is encoded the same way: bincode of
            // `InstallSnapshotResponse`.  We reuse the same message type for the
            // response body because the codec is symmetric.
            Message::RaftAppendResponse(bytes) => decode_snapshot(&bytes),
            other => Err(RPCError::Network(NetworkError::new(&UnexpectedResponse(
                format!(
                    "expected RaftAppendResponse (snapshot ack), got {:?}",
                    other.msg_type()
                ),
            )))),
        }
    }

    async fn send_vote(
        &mut self,
        rpc: VoteRequest<u64>,
        option: RPCOption,
    ) -> Result<VoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let Some(target_host_id) = self.current_target_host_id() else {
            tracing::warn!(
                node_id = self.target,
                "Vote before host_id registration; Unreachable until it lands"
            );
            return Err(RPCError::Unreachable(Unreachable::new(
                &UnresolvedRaftTarget(self.target),
            )));
        };
        let payload = encode(&rpc)?;
        let response = match self
            .peer_manager
            .send_with_timeout(
                target_host_id,
                Message::RaftVote(payload),
                Lane::Raft,
                lane_timeout_for_rpc(&option),
            )
            .await
        {
            Ok(response) => response,
            Err(e) => {
                tracing::debug!(target = %target_host_id, %e, "Vote send failed");
                backoff_transient_raft_reconnect(&e).await;
                return Err(net_error_to_unreachable(e));
            }
        };

        match response {
            Message::RaftVoteResponse(bytes) => decode(&bytes),
            other => {
                tracing::error!(target = %target_host_id, msg_type = ?other.msg_type(), "Vote got unexpected response type");
                Err(RPCError::Network(NetworkError::new(&UnexpectedResponse(
                    format!("expected RaftVoteResponse, got {:?}", other.msg_type()),
                ))))
            }
        }
    }

    async fn send_pre_vote(
        &mut self,
        rpc: PreVoteRequest<u64>,
        option: RPCOption,
    ) -> Result<PreVoteResponse<u64>, RPCError<u64, BasicNode, RaftError<u64>>> {
        let Some(target_host_id) = self.current_target_host_id() else {
            tracing::warn!(
                node_id = self.target,
                "PreVote before host_id registration; Unreachable until it lands"
            );
            return Err(RPCError::Unreachable(Unreachable::new(
                &UnresolvedRaftTarget(self.target),
            )));
        };
        let payload = encode(&rpc)?;
        let response = match self
            .peer_manager
            .send_with_timeout(
                target_host_id,
                Message::RaftPreVote(payload),
                Lane::Raft,
                lane_timeout_for_rpc(&option),
            )
            .await
        {
            Ok(response) => response,
            Err(e) => {
                tracing::debug!(target = %target_host_id, %e, "PreVote send failed");
                backoff_transient_raft_reconnect(&e).await;
                return Err(net_error_to_unreachable(e));
            }
        };

        match response {
            Message::RaftPreVoteResponse(bytes) => decode(&bytes),
            other => {
                tracing::error!(target = %target_host_id, msg_type = ?other.msg_type(), "PreVote got unexpected response type");
                Err(RPCError::Network(NetworkError::new(&UnexpectedResponse(
                    format!("expected RaftPreVoteResponse, got {:?}", other.msg_type()),
                ))))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helper: UnexpectedResponse
// ---------------------------------------------------------------------------

/// A local error type for unexpected response message variants.
#[derive(Debug)]
struct UnexpectedResponse(String);

impl std::fmt::Display for UnexpectedResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unexpected response: {}", self.0)
    }
}

impl std::error::Error for UnexpectedResponse {}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::net::SocketAddr;
    use std::str::FromStr;
    use std::sync::Arc;

    use ferrosa_net::config::NetConfig;
    use ferrosa_net::peer::PeerEventListener;
    use ferrosa_net::rpc::handler::PeerId;

    // Minimal no-op listener for PeerManager construction.
    struct NoopListener;
    impl PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _: PeerId) {}
        fn on_peer_disconnected(&self, _: PeerId) {}
        fn on_peer_suspected(&self, _: PeerId) {}
        fn on_peer_recovered(&self, _: uuid::Uuid) {}
        fn on_peer_failed(&self, _: uuid::Uuid) {}
    }

    fn make_peer_manager() -> Arc<PeerManager> {
        let config = Arc::new(NetConfig::default());
        Arc::new(PeerManager::new(
            config,
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ))
    }

    // -- reconnecting errors are not fast-failed into OpenRaft -------------

    #[tokio::test]
    async fn transient_reconnecting_error_is_backed_off_before_openraft_error() {
        let start = tokio::time::Instant::now();
        backoff_transient_raft_reconnect(&ferrosa_net::error::NetError::reconnecting()).await;
        assert!(
            start.elapsed() >= RAFT_RECONNECTING_ERROR_BACKOFF,
            "Reconnecting lanes must be delayed before returning Unreachable to OpenRaft"
        );
    }

    // -- factory_creates_network -------------------------------------------

    #[tokio::test]
    async fn factory_creates_network() {
        let pm = make_peer_manager();
        let mut factory =
            FerrosRaftNetworkFactory::new(Arc::clone(&pm), Arc::new(ReplicationHealth::new()));

        let host_id = Uuid::new_v4();
        let node_id: u64 = 1;
        factory.register_node_async(node_id, host_id).await;

        let node = BasicNode {
            addr: "127.0.0.1:7001".to_string(),
        };
        let network = factory.new_client(node_id, &node).await;

        assert_eq!(network.current_target_host_id(), Some(host_id));
    }

    // -- factory_unknown_node_is_unresolved ---------------------------------

    #[tokio::test]
    async fn factory_unknown_node_is_unresolved() {
        let pm = make_peer_manager();
        let mut factory = FerrosRaftNetworkFactory::new(pm, Arc::new(ReplicationHealth::new()));

        // No registration — the client exists but resolves to nothing, so
        // every RPC maps to Unreachable (openraft backs off and retries).
        let node = BasicNode {
            addr: "127.0.0.1:7001".to_string(),
        };
        let network = factory.new_client(999, &node).await;
        assert_eq!(network.current_target_host_id(), None);
    }

    // -- late_registration_heals_existing_client -----------------------------
    //
    // THE formation-race regression pin (PR #264 CI failure + the 2026-07-16
    // live incident): openraft caches one network client per target, so a
    // client created BEFORE `register_node` ran must pick the mapping up on
    // its next RPC — a baked-in nil UUID is permanent unreachability (the
    // candidate spins at term=1 while every peer stays a Learner and no
    // leader is ever elected).
    #[tokio::test]
    async fn late_registration_heals_existing_client() {
        let pm = make_peer_manager();
        let mut factory = FerrosRaftNetworkFactory::new(pm, Arc::new(ReplicationHealth::new()));

        let node = BasicNode {
            addr: "127.0.0.1:7001".to_string(),
        };
        // Client created while the registration is still in flight.
        let network = factory.new_client(42, &node).await;
        assert_eq!(
            network.current_target_host_id(),
            None,
            "pre-registration: unresolved, RPCs are Unreachable"
        );

        // Registration lands later (formation loop / membership observer).
        let host_id = Uuid::new_v4();
        factory.register_node(42, host_id);

        assert_eq!(
            network.current_target_host_id(),
            Some(host_id),
            "the EXISTING client must observe the late registration — \
             freezing nil at construction is the bug this pins"
        );
    }

    // -- snapshot-send failures feed the per-peer streak (outage 2026-10-10, D4)

    #[tokio::test]
    async fn failed_snapshot_chunks_are_counted_per_target() {
        use openraft::{CommittedLeaderId, LogId, SnapshotMeta, Vote};
        let health = Arc::new(ReplicationHealth::new());
        let mut factory = FerrosRaftNetworkFactory::new(make_peer_manager(), Arc::clone(&health));
        let node = BasicNode {
            addr: "127.0.0.1:7001".to_string(),
        };
        // 7: never registered. 8: registered, but the peer manager has no
        // connection to it, so the send itself fails.
        factory.register_node(8, Uuid::new_v4());
        let mut unregistered = factory.new_client(7, &node).await;
        let mut unconnected = factory.new_client(8, &node).await;
        let chunk = || InstallSnapshotRequest::<FerrosRaftConfig> {
            vote: Vote::new_committed(3, 1),
            meta: SnapshotMeta {
                last_log_id: Some(LogId::new(CommittedLeaderId::new(3, 1), 47_870)),
                last_membership: Default::default(),
                snapshot_id: "47870-test".to_string(),
            },
            offset: 0,
            data: vec![0; 16],
            done: true,
        };
        let option = || RPCOption::new(Duration::from_millis(500));

        for _ in 0..3 {
            assert!(unregistered
                .install_snapshot(chunk(), option())
                .await
                .is_err());
        }
        assert!(unconnected
            .install_snapshot(chunk(), option())
            .await
            .is_err());

        assert_eq!(health.snapshot_send_failures(7), 3);
        assert_eq!(health.snapshot_send_failures(8), 1);
        let mut out = String::new();
        health.render_prometheus(&mut out);
        assert!(
            out.contains("ferrosa_raft_snapshot_send_consecutive_failures{peer=\"7\"} 3\n"),
            "{out}"
        );
    }

    // -- node_map_registration ---------------------------------------------

    #[tokio::test]
    async fn node_map_registration() {
        let pm = make_peer_manager();
        let factory = FerrosRaftNetworkFactory::new(pm, Arc::new(ReplicationHealth::new()));

        let ids: Vec<(u64, Uuid)> = (0..5).map(|i| (i, Uuid::new_v4())).collect();

        for (node_id, host_id) in &ids {
            factory.register_node_async(*node_id, *host_id).await;
        }

        // Verify all mappings are present and correct.
        let map = factory.node_map.read().expect("lock");
        for (node_id, host_id) in &ids {
            assert_eq!(
                map.get(node_id),
                Some(host_id),
                "node_id {node_id} should map to {host_id}"
            );
        }
        assert_eq!(map.len(), 5);
    }

    // -- node_map_overwrite ------------------------------------------------

    #[tokio::test]
    async fn node_map_overwrite() {
        let pm = make_peer_manager();
        let factory = FerrosRaftNetworkFactory::new(pm, Arc::new(ReplicationHealth::new()));

        let first = Uuid::new_v4();
        let second = Uuid::new_v4();

        factory.register_node_async(1, first).await;
        factory.register_node_async(1, second).await;

        let map = factory.node_map.read().expect("lock");
        assert_eq!(
            map.get(&1),
            Some(&second),
            "second registration should overwrite the first"
        );
    }

    // -- encode_decode_roundtrip -------------------------------------------

    #[test]
    fn encode_decode_vote_request_roundtrip() {
        use openraft::{CommittedLeaderId, LogId, Vote};

        let req = VoteRequest {
            vote: Vote::new(1, 42),
            last_log_id: Some(LogId::new(CommittedLeaderId::new(1, 0), 5)),
        };

        let bytes = bincode::serialize(&req).expect("serialize");
        let decoded: VoteRequest<u64> = bincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(decoded.vote, req.vote);
        assert_eq!(decoded.last_log_id, req.last_log_id);
    }

    // -- addr parsing sanity -----------------------------------------------

    #[test]
    fn socket_addr_parse() {
        // BasicNode stores addr as a String; verify our test addresses parse.
        let addr = "127.0.0.1:7001";
        assert!(SocketAddr::from_str(addr).is_ok());
    }
}

#[cfg(test)]
#[path = "wire_compat/char_width_rpc_tests.rs"]
mod char_width_rpc_wire_compat_tests;

#[cfg(test)]
#[path = "wire_compat/v0_38_10_tests.rs"]
mod v0_38_10_wire_compat_tests;

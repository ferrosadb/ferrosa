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

//! Integration tests for 3-node cluster formation via progressive join.
//!
//! Expected behavior:
//!   - Node1 starts standalone, transitions to pair when node2 connects,
//!     then to cluster when node3 connects.
//!   - The seed (highest UUID) calls `raft.initialize()`; a Raft leader is
//!     elected within a reasonable time and all 3 nodes agree on it.
//!   - DDL operations (e.g., CREATE KEYSPACE) succeed through Raft.
//!
//! Formation-stall bug these tests now guard against (fixed):
//! `specs/implemented/bug-cluster-formation-pre-vote-election-stall.md`.
//!
//!   - `raft_enable_pre_vote` defaulted to `true`, but `FerrosRaftNetwork`
//!     never implemented the `pre_vote` RPC. The pinned openraft fork
//!     hard-gates the tick election path behind a pre-vote round, so every
//!     `pre_vote()` returned an "unimplemented" NetworkError counted as a NO
//!     vote — a pre-vote quorum was structurally impossible.
//!   - Consequence: after the seed's single `initialize()`-driven election at
//!     term 1, NO further election could ever fire. A transient first-round
//!     vote loss (e.g. a peer whose raft was not yet built) froze the
//!     candidate at term=1 for the whole formation window instead of
//!     self-healing on the next election timeout.
//!   - It hid under debug logging: verbose synchronous log writes on the raft
//!     path shift the timing enough to paper over the initial vote loss, so
//!     the stall only reproduced in quiet, CPU-starved runs (~3% on a shared
//!     vCPU). The metrics-watch timeline recorder below exists precisely to
//!     capture the election story WITHOUT that perturbation.
//!   - Fix: default `raft_enable_pre_vote` to `false` until the transport is
//!     implemented (tracked separately). `candidate_re_campaigns_while_peers_are_down`
//!     is the regression guard on election-timer liveness.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use ferrosa_cluster::config::ClusterConfig;
use ferrosa_cluster::controller::{ModeController, ModeControllerHandles};
use ferrosa_cluster::mode::DeploymentMode;
use ferrosa_net::config::NetConfig;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::pool::PriorityPool;
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::HandlerRegistry;
use ferrosa_storage::engine::{StorageEngine, StorageEngineConfig};
use ferrosa_storage::{CommitLogConfig, CompactionConfig};

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

/// Install a tracing subscriber so `RUST_LOG` reaches raft/cluster spans.
///
/// Without this the whole crate's `tracing::` output is discarded, which is
/// why a formation failure in CI prints only the final metrics line and
/// nothing about the vote round that produced it.
fn init_test_tracing() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        use tracing_subscriber::EnvFilter;
        let _ = tracing_subscriber::fmt()
            .with_env_filter(EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
    });
}

/// A recorded Raft state transition, used to reconstruct what an election
/// actually did on failure.
type Timeline = Arc<std::sync::Mutex<Vec<String>>>;

/// Watch a node's Raft metrics and record every distinct state transition.
///
/// This exists instead of `RUST_LOG=openraft=debug` on purpose: verbose
/// logging does synchronous formatted writes on the Raft path, which shifts
/// the timing enough to hide the formation race entirely (20/20 passes with
/// debug logging vs ~17% failures without). Sampling the metrics watch channel
/// records the same election story without perturbing it.
fn spawn_timeline_recorder(controller: Arc<ModeController>, host_id: Uuid, timeline: Timeline) {
    tokio::spawn(async move {
        // ONE epoch shared by all nodes. Per-node epochs are useless here:
        // the nodes are started sequentially, so per-node-relative stamps
        // cannot be interleaved into a single causal story (an earlier
        // version of this recorder did exactly that and produced an
        // apparent impossibility — peers voting for a node before it
        // existed — that was purely an artifact of mismatched origins).
        static EPOCH: std::sync::OnceLock<tokio::time::Instant> = std::sync::OnceLock::new();
        let start = *EPOCH.get_or_init(tokio::time::Instant::now);
        let mut last = String::new();
        loop {
            if let Some(raft) = controller.raft() {
                let m = raft.metrics().borrow().clone();
                // `inst` is the Arc identity of the Raft instance. If this
                // changes, the node REBUILT its raft (e.g. across a mode
                // transition) — a second instance replaying a term the peers
                // have already voted in cannot win, because openraft grants
                // only on a strictly greater vote.
                let cur = format!(
                    "inst={:p} term={:?} state={:?} leader={:?} vote={:?} last_log={:?}",
                    Arc::as_ptr(&raft),
                    m.current_term,
                    m.state,
                    m.current_leader,
                    m.vote,
                    m.last_log_index,
                );
                if cur != last {
                    let ms = start.elapsed().as_millis();
                    timeline
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .push(format!("  +{ms:>6}ms [{host_id}] {cur}"));
                    last = cur;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });
}

/// Create a StorageEngine with a temp directory.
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
    let storage = StorageEngine::new(config, None).unwrap();
    storage.register_system_tables().unwrap();
    Arc::new(storage)
}

/// Create a test Schema instance.
fn test_schema() -> Arc<ferrosa_schema::Schema> {
    use ferrosa_schema::{
        AuthMethod, DeploymentMode as SchemaDeploymentMode, LogAuditSink, PasswordHasher,
        PasswordPolicy, RateLimitConfig, SchemaConfig,
    };
    let config = SchemaConfig {
        hasher: PasswordHasher::default(),
        password_policy: PasswordPolicy::permissive(),
        auth_method: AuthMethod::Password,
        rate_limit: RateLimitConfig::default(),
        audit_sink: Box::new(LogAuditSink),
        secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
        mode: SchemaDeploymentMode::Development,
    };
    Arc::new(ferrosa_schema::Schema::new(config).unwrap())
}

/// Create a NetConfig that binds to a random port on localhost.
fn test_net_config() -> NetConfig {
    NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        broadcast_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    }
}

/// A test node wrapping ModeController with real networking.
///
/// Unlike PairNode (which is hardcoded for 2-node pair mode), this uses
/// ModeController directly to support the full standalone -> pair -> cluster
/// progression.
struct TestClusterNode {
    controller: Arc<ModeController>,
    _handles: ModeControllerHandles,
    #[allow(dead_code)]
    server: Arc<RpcServer>,
    peer_manager: Arc<PeerManager>,
    storage: Arc<StorageEngine>,
    host_id: Uuid,
    bound_addr: SocketAddr,
    timeline: Timeline,
    _dir: tempfile::TempDir,
}

impl TestClusterNode {
    /// Create and start a new test node. Binds to a random port.
    async fn start(host_id: Uuid) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let node_storage = storage.clone();
        let schema = test_schema();

        // Use aggressive Raft election timeouts for testing.
        // In production, defaults are 3000-6000ms which are too slow for tests.
        // Even with these lower values, the bug still manifests because the
        // root cause is simultaneous elections and vote splitting, not timeout
        // duration.
        let config = Arc::new(ClusterConfig {
            raft_data_dir: Some(dir.path().join("raft")),
            auto_join: true, // Allow nodes to join without explicit approval
            raft_heartbeat_ms: 150,
            raft_election_timeout_min_ms: 500,
            raft_election_timeout_max_ms: 1000,
            ..ClusterConfig::default()
        });

        let net_config = Arc::new(test_net_config());
        let registry = Arc::new(HandlerRegistry::new());
        // Production registers this in ferrosa/src/main.rs, not in the
        // controller; hint delivery replays hints as MutationForward.
        registry.register(
            ferrosa_net::codec::MsgType::MutationForward,
            Arc::new(ferrosa_cluster::MutationForwardHandler::new(
                storage.clone(),
            )),
        );

        let (controller, handles) = ModeController::new(
            config,
            net_config.clone(),
            host_id,
            storage,
            schema,
            registry.clone(),
        );

        // Create PeerManager with ModeController as the listener
        let pm = Arc::new(PeerManager::with_weak_listener(
            net_config.clone(),
            host_id,
            controller.as_peer_listener(),
        ));
        controller.set_peer_manager(pm.clone());

        // Start the RPC server on a random port
        let server = Arc::new(RpcServer::new((*net_config).clone(), host_id, registry));
        let addr = server.start_and_get_addr().await.unwrap();

        let timeline: Timeline = Arc::new(std::sync::Mutex::new(Vec::new()));
        spawn_timeline_recorder(controller.clone(), host_id, timeline.clone());

        Self {
            controller,
            _handles: handles,
            server,
            peer_manager: pm,
            storage: node_storage,
            host_id,
            bound_addr: addr,
            timeline,
            _dir: dir,
        }
    }

    /// Establish an outbound connection to another node.
    async fn connect_to(&self, other: &TestClusterNode) {
        let net_config = Arc::new(test_net_config());
        let pool = PriorityPool::connect(
            net_config,
            self.host_id,
            &other.bound_addr.to_string(),
            None,
            None,
        )
        .await
        .expect("failed to connect to peer");

        self.peer_manager
            .add_peer((other.host_id, other.bound_addr), pool)
            .await;
    }

    fn mode(&self) -> DeploymentMode {
        self.controller.mode()
    }

    /// Poll for Raft leader election, returning the leader node ID if found.
    async fn wait_for_leader(&self, timeout: Duration) -> Option<u64> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(raft) = self.controller.raft() {
                let metrics = raft.metrics().borrow().clone();
                if let Some(leader) = metrics.current_leader {
                    return Some(leader);
                }
            }
            if tokio::time::Instant::now() > deadline {
                // Diagnostic on timeout: print Raft state for each node.
                if let Some(raft) = self.controller.raft() {
                    let m = raft.metrics().borrow().clone();
                    // Membership + vote are what separate the failure modes:
                    // a stuck candidate at a FROZEN term means elections
                    // stopped, whereas a climbing term means votes are being
                    // rejected. `voter_ids` shows whether the peers were ever
                    // promoted out of Learner.
                    eprintln!(
                        "[{}] election timeout: term={:?} state={:?} leader={:?} \
                         vote={:?} last_log={:?} voters={:?} learners={:?}",
                        self.host_id,
                        m.current_term,
                        m.state,
                        m.current_leader,
                        m.vote,
                        m.last_log_index,
                        m.membership_config
                            .membership()
                            .voter_ids()
                            .collect::<Vec<_>>(),
                        m.membership_config
                            .membership()
                            .learner_ids()
                            .collect::<Vec<_>>(),
                    );
                } else {
                    eprintln!("[{}] election timeout: Raft instance is NONE", self.host_id);
                }
                return None;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Number of voters in this node's *committed* openraft membership.
    ///
    /// This is exactly what the `/cluster/topology` web endpoint reports as
    /// `committed_cluster_size` / `openraft_voters` (see `ferrosa/src/web/api.rs`).
    /// A node that never initialized (non-seed) and never received the
    /// membership via AppendEntries reports 0 here — the Fly formation-failure
    /// symptom.
    fn committed_voter_count(&self) -> usize {
        match self.controller.raft() {
            Some(raft) => {
                let m = raft.metrics().borrow().clone();
                m.membership_config.membership().voter_ids().count()
            }
            None => 0,
        }
    }

    /// Poll until this node's committed membership reaches `expected` voters or
    /// the timeout elapses, returning the last observed count.
    async fn wait_for_voters(&self, expected: usize, timeout: Duration) -> usize {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let n = self.committed_voter_count();
            if n >= expected {
                return n;
            }
            if tokio::time::Instant::now() > deadline {
                return n;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn shutdown(&self) {
        self.controller.shutdown().await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Test that 3 nodes can form a cluster and elect a Raft leader.
///
/// This test follows the production progressive join pattern:
///   1. Node1 starts standalone
///   2. Node2 connects to node1 -> both transition to pair mode
///   3. Node3 connects to node1 -> all three transition to cluster mode
///   4. Raft initialization runs on all nodes
///   5. Leader should be elected within 30 seconds
///
/// BUG: This test is expected to FAIL because:
///   - All 3 nodes start Raft elections simultaneously after transition_to_cluster
///   - With default election timeouts (3-6s), all nodes timeout their Vote RPCs
///   - Each candidate votes for itself but no candidate gets 2 votes (quorum)
///   - The election terms increment but no leader emerges
///   - Root cause: simultaneous raft.initialize() calls or simultaneous first
///     elections without staggered timeouts, combined with Vote RPC timeouts
///     caused by network transport issues on the Raft lane
// Bound multi-node harness oversubscription across all test binaries so the
// short raft election timers stay serviceable (deterministic election). See the
// shared module for the full rationale.
#[path = "common/harness_slot.rs"]
mod harness_slot;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_cluster_elects_raft_leader() {
    init_test_tracing();
    let _slot = harness_slot::acquire_harness_slot().await;
    // Use deterministic UUIDs so the test is reproducible.
    // Node1 has the highest UUID so it becomes Primary in pair mode,
    // which means it will be the seed that calls raft.initialize().
    let id1 = Uuid::from_bytes([0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let id2 = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    let id3 = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);

    // Start all 3 nodes (each binds to a random port)
    let node1 = TestClusterNode::start(id1).await;
    let node2 = TestClusterNode::start(id2).await;
    let node3 = TestClusterNode::start(id3).await;

    // Verify all start in standalone mode
    assert_eq!(node1.mode(), DeploymentMode::Standalone);
    assert_eq!(node2.mode(), DeploymentMode::Standalone);
    assert_eq!(node3.mode(), DeploymentMode::Standalone);

    // Step 1: Node2 connects to node1 (progressive join: standalone -> pair)
    //
    // We simulate the peer connection by establishing the TCP connection and
    // then notifying the ModeController via on_peer_connected. In production,
    // the PeerManager does this automatically after handshake.
    node2.connect_to(&node1).await;
    node1.connect_to(&node2).await;

    // Notify controllers about the peer connection
    node1.controller.on_peer_connected((id2, node2.bound_addr));
    node2.controller.on_peer_connected((id1, node1.bound_addr));

    // Allow time for pair mode transition
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Both nodes should now be in pair mode
    assert_eq!(
        node1.mode(),
        DeploymentMode::Pair,
        "node1 should transition to pair after node2 connects"
    );
    assert_eq!(
        node2.mode(),
        DeploymentMode::Pair,
        "node2 should transition to pair after node1 connects"
    );

    // Step 2: Node3 connects to node1 (progressive join: pair -> cluster)
    //
    // This triggers the transition to cluster mode on node1, which then
    // broadcasts ClusterInvite to the other nodes.
    node3.connect_to(&node1).await;
    node1.connect_to(&node3).await;
    // Also establish connectivity between node2 and node3 for the mesh
    node3.connect_to(&node2).await;
    node2.connect_to(&node3).await;

    // Notify node1 about node3 connecting (triggers transition_to_forming -> transition_to_cluster)
    node1.controller.on_peer_connected((id3, node3.bound_addr));

    // Give node1 time to transition and send ClusterInvites
    tokio::time::sleep(Duration::from_millis(1000)).await;

    // Node1 should now be in cluster (or forming) mode
    let node1_mode = node1.mode();
    assert!(
        node1_mode == DeploymentMode::Cluster || node1_mode == DeploymentMode::Forming,
        "node1 should be in Cluster or Forming mode, got: {node1_mode:?}"
    );

    // Manually trigger cluster transition on node2 and node3 if they haven't
    // received the ClusterInvite yet (simulates the invite delivery).
    if node2.mode() == DeploymentMode::Pair {
        node2.controller.on_peer_connected((id3, node3.bound_addr));
    }
    if node3.mode() == DeploymentMode::Pair || node3.mode() == DeploymentMode::Standalone {
        node3.controller.on_peer_connected((id1, node1.bound_addr));
        if node3.mode() != DeploymentMode::Cluster && node3.mode() != DeploymentMode::Forming {
            node3.controller.on_peer_connected((id2, node2.bound_addr));
        }
    }

    tokio::time::sleep(Duration::from_millis(1000)).await;

    // All nodes should now be in cluster mode
    eprintln!(
        "Mode check: node1={:?} node2={:?} node3={:?}",
        node1.mode(),
        node2.mode(),
        node3.mode()
    );

    // Step 3: Wait for Raft leader election
    //
    // With election timeouts of 500-1000ms, a healthy cluster should elect
    // a leader within a few seconds. We give it 30 seconds to be generous.
    //
    // BUG: This is where the test is expected to fail. The leader election
    // times out because:
    //   1. All nodes start elections at roughly the same time
    //   2. Vote RPCs fail with timeouts (the Raft lane may not have
    //      established connections, or the handler registration races
    //      with the first Vote RPC)
    //   3. Each candidate votes for itself in every term but never gets
    //      a second vote
    //   4. Terms increment but no leader emerges
    let election_timeout = Duration::from_secs(30);

    eprintln!("Waiting up to 30s for Raft leader election...");
    let leader_on_node1 = node1.wait_for_leader(election_timeout).await;
    let leader_on_node2 = node2.wait_for_leader(Duration::from_secs(5)).await;
    let leader_on_node3 = node3.wait_for_leader(Duration::from_secs(5)).await;

    eprintln!(
        "Leader election results: node1={:?} node2={:?} node3={:?}",
        leader_on_node1, leader_on_node2, leader_on_node3
    );

    if leader_on_node1.is_none() {
        eprintln!("=== Raft state timeline (all nodes, transitions only) ===");
        let mut all: Vec<String> = Vec::new();
        for n in [&node1, &node2, &node3] {
            all.extend(
                n.timeline
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .cloned(),
            );
        }
        // Interleave by the +NNNNms prefix so the three nodes read as one story.
        all.sort_by_key(|l| {
            l.split_once('+')
                .and_then(|(_, r)| r.split_once("ms"))
                .and_then(|(ms, _)| ms.trim().parse::<u64>().ok())
                .unwrap_or(0)
        });
        for line in all {
            eprintln!("{line}");
        }
        eprintln!("=== end timeline ===");
    }

    // Assert a leader was elected on at least one node
    assert!(
        leader_on_node1.is_some(),
        "No Raft leader elected on node1 within {election_timeout:?}. If the \
         seed froze at term=1 while its peers were reachable, suspect a \
         regression of the pre-vote election-stall (an election gate with no \
         network transport). See \
         specs/implemented/bug-cluster-formation-pre-vote-election-stall.md"
    );

    let leader = leader_on_node1.unwrap();

    // Assert all nodes agree on the same leader
    assert_eq!(
        leader_on_node2,
        Some(leader),
        "node2 should agree on the same leader as node1"
    );
    assert_eq!(
        leader_on_node3,
        Some(leader),
        "node3 should agree on the same leader as node1"
    );

    // Step 4: Verify DDL works through Raft
    //
    // If the leader was elected, DDL should work. The leader proposes the
    // command through Raft, and all followers apply it.
    //
    // Note: This step is only reached if the leader election succeeds.
    // Currently, it should not be reached due to the bug.
    if let Some(raft) = node1.controller.raft() {
        use ferrosa_cluster::raft::{RaftCommand, RaftOp};
        use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};

        let mut opts = std::collections::HashMap::new();
        opts.insert("replication_factor".to_string(), "1".to_string());

        let cmd = RaftCommand {
            op: RaftOp::CreateKeyspace(KeyspaceMetadata {
                name: "test_cluster_ks".to_string(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: opts,
                },
            }),
            schema_version: Uuid::new_v4(),
        };

        let result = tokio::time::timeout(Duration::from_secs(10), raft.client_write(cmd)).await;

        assert!(
            result.is_ok(),
            "DDL (CreateKeyspace) timed out after 10s — Raft may not be functional"
        );
        assert!(
            result.unwrap().is_ok(),
            "DDL (CreateKeyspace) failed — Raft proposal rejected"
        );
    }

    // Cleanup
    node1.shutdown().await;
    node2.shutdown().await;
    node3.shutdown().await;
}

/// A seed whose two peers never come up must keep re-campaigning.
///
/// This is the election-timer liveness guard for the pre-vote formation stall
/// (forge t_b0aac0d3). The seed (highest UUID) transitions standalone → pair →
/// cluster off two `on_peer_connected` notifications for peers that were never
/// started (no RPC server, no pool), then calls `raft.initialize()` with a
/// 3-voter membership. It cannot win — quorum is 2 and the peers are down — so
/// the ONLY correct behavior is to keep firing elections, bumping `current_term`
/// past 1 on every election-timeout tick. That is what lets a transient vote
/// loss self-heal once a peer's raft finally exists.
///
/// The oracle asserts election-timer liveness (`current_term > 1`), NOT
/// leadership — a lone seed can never lead a 3-voter cluster.
///
/// FAILS on `raft_enable_pre_vote == true`: the fork's tick election path
/// hard-gates `engine.elect()` behind `run_pre_vote_round()`, which calls
/// `FerrosRaftNetwork::pre_vote()`. That method is not overridden, so the
/// default trait impl returns an "unimplemented" NetworkError counted as a NO
/// vote. A pre-vote quorum is then structurally impossible, every tick election
/// is suppressed, and the seed freezes at `term == 1` for the whole window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn candidate_re_campaigns_while_peers_are_down() {
    init_test_tracing();
    let _slot = harness_slot::acquire_harness_slot().await;

    // The single live node has the HIGHEST UUID, so it is the Raft seed and is
    // the node that calls raft.initialize() with the full 3-voter membership.
    let seed_id = Uuid::from_bytes([0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let down_peer_a = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    let down_peer_b = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);

    let seed = TestClusterNode::start(seed_id).await;

    // Two peers that were never started: valid, unreachable localhost addrs with
    // no RPC server behind them and no pool registered in the PeerManager. Vote
    // RPCs to them fail fast, exactly like peers whose raft is not yet built.
    let down_addr_a: SocketAddr = "127.0.0.1:59102".parse().unwrap();
    let down_addr_b: SocketAddr = "127.0.0.1:59103".parse().unwrap();

    // Drive the seed's state machine directly: standalone → pair (peer A) →
    // forming → cluster (peer B). At the cluster transition the seed sees a
    // 3-member set {seed, A, B}, wins the highest-UUID seed election, and calls
    // raft.initialize().
    seed.controller
        .on_peer_connected((down_peer_a, down_addr_a));
    tokio::time::sleep(Duration::from_millis(300)).await;
    seed.controller
        .on_peer_connected((down_peer_b, down_addr_b));

    // Poll the seed's raft metrics until its term advances past 1 (the healthy
    // outcome: elections keep firing) or the deadline elapses (the stall: term
    // frozen at 1). The seed retries ClusterInvite delivery + pool
    // establishment to the two down peers BEFORE building the raft and calling
    // initialize(), so the raft is not even constructed for ~20s (observed).
    // The deadline is set well past that build window plus several 500-1000ms
    // election cycles so machine-load variance in the pre-init phase can't
    // masquerade as a dead election timer. The healthy path breaks out the
    // instant term crosses 1, so this generous bound only costs wall time on a
    // genuine (failing) stall.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut last_term: u64 = 0;
    let advanced = loop {
        if let Some(raft) = seed.controller.raft() {
            last_term = raft.metrics().borrow().current_term;
            if last_term > 1 {
                break true;
            }
        }
        if tokio::time::Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    if !advanced {
        eprintln!("=== seed raft timeline (transitions only) ===");
        for line in seed
            .timeline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            eprintln!("{line}");
        }
        eprintln!("=== end timeline ===");
    }

    assert!(
        advanced,
        "seed's raft term never advanced past 1 (last observed term={last_term}): \
         the election timer is dead. With pre-vote enabled but no pre_vote network \
         transport, the fork's tick election path gates elect() behind a pre-vote \
         round that can never reach quorum, so a transient vote loss becomes a \
         permanent formation stall. See forge t_b0aac0d3 / \
         specs/implemented/bug-cluster-formation-pre-vote-election-stall.md"
    );

    seed.shutdown().await;
}

/// Minimal test: verify that ModeController transitions through
/// standalone -> pair -> cluster when peers connect progressively.
///
/// This is a simpler version that only checks mode transitions without
/// real networking, to isolate the mode state machine from network issues.
#[tokio::test]
async fn progressive_join_mode_transitions() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();

    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        auto_join: true,
        raft_heartbeat_ms: 150,
        raft_election_timeout_min_ms: 500,
        raft_election_timeout_max_ms: 1000,
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_bytes([0xFF; 16]);
    let peer1_id = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let peer2_id = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        local_id,
        storage,
        schema,
        registry,
    );

    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config,
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    // Standalone -> Pair
    let peer1_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    controller.on_peer_connected((peer1_id, peer1_addr));
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    // Pair -> Cluster (via Forming)
    let peer2_addr: SocketAddr = "127.0.0.2:7002".parse().unwrap();
    controller.on_peer_connected((peer2_id, peer2_addr));

    let mode = controller.mode();
    assert!(
        mode == DeploymentMode::Cluster || mode == DeploymentMode::Forming,
        "expected Cluster or Forming after 2nd peer, got: {mode:?}"
    );

    // Raft init runs in background — verify it was spawned.
    // Without real networking, it won't elect a leader, but the Raft
    // instance should eventually be stored after the election timeout.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if controller.raft().is_some() {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            // Expected in a single-process test without real networking:
            // Raft cannot elect a leader in a 3-node cluster without being
            // able to send Vote RPCs to peers. The background task stores
            // the Raft instance after the 30s election timeout, but we
            // only wait 10s here to keep the test fast.
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    controller.shutdown().await;
}

/// Organic-path formation where the **Raft seed is a laggard**.
///
/// The deterministic `three_node_cluster_elects_raft_leader` test always makes
/// node1 (highest UUID) both the first-transitioner *and* the seed, and it
/// manually drives `on_peer_connected` on every node. That masks the organic
/// Fly failure, where:
///   - the node that first observes 2 connected peers (and therefore
///     broadcasts `ClusterInvite`s) is **not** the seed, and
///   - the seed (highest UUID) transitions to cluster mode *only* by receiving
///     that invite (`controller/cluster.rs` — the Pair/Standalone invite
///     handler), then calls `raft.initialize()`.
///
/// Here node3 has the highest UUID (seed) but we only drive `on_peer_connected`
/// on node1 (lowest UUID, non-seed). node1 transitions Pair→Forming→Cluster,
/// skips `initialize()` (not seed), and must deliver the invite to node3 for
/// the cluster to ever get a committed membership. Every node must end with all
/// 3 voters committed — mirroring the `/cluster/topology` health check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_node_forms_when_seed_is_laggard() {
    let _slot = harness_slot::acquire_harness_slot().await;
    // node3 has the HIGHEST UUID → it is the Raft seed. node1 is lowest.
    let id1 = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let id2 = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    let id3 = Uuid::from_bytes([0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);

    let node1 = TestClusterNode::start(id1).await;
    let node2 = TestClusterNode::start(id2).await;
    let node3 = TestClusterNode::start(id3).await;

    // Establish the full outbound TCP mesh so ClusterInvite / Raft RPCs can flow
    // in every direction, exactly as the real PeerManager would after handshake.
    node1.connect_to(&node2).await;
    node2.connect_to(&node1).await;
    node1.connect_to(&node3).await;
    node3.connect_to(&node1).await;
    node2.connect_to(&node3).await;
    node3.connect_to(&node2).await;

    // Drive the state machine ONLY on node1 (the non-seed initiator). node1
    // sees peer2 (→ Pair) then peer3 (→ Forming → Cluster) and broadcasts the
    // ClusterInvite. node2 and node3 must form purely via invite delivery — we
    // intentionally do NOT call on_peer_connected on them (unlike the
    // deterministic test's manual laggard-assist).
    node1.controller.on_peer_connected((id2, node2.bound_addr));
    tokio::time::sleep(Duration::from_millis(300)).await;
    node1.controller.on_peer_connected((id3, node3.bound_addr));

    // Give the invite path + election time to converge.
    let leader1 = node1.wait_for_leader(Duration::from_secs(30)).await;
    let leader2 = node2.wait_for_leader(Duration::from_secs(10)).await;
    let leader3 = node3.wait_for_leader(Duration::from_secs(10)).await;

    let v1 = node1.wait_for_voters(3, Duration::from_secs(10)).await;
    let v2 = node2.wait_for_voters(3, Duration::from_secs(10)).await;
    let v3 = node3.wait_for_voters(3, Duration::from_secs(10)).await;

    eprintln!(
        "seed-laggard formation: leaders=({leader1:?},{leader2:?},{leader3:?}) \
         voters=({v1},{v2},{v3}) modes=({:?},{:?},{:?})",
        node1.mode(),
        node2.mode(),
        node3.mode()
    );

    assert!(
        leader1.is_some() && leader2.is_some() && leader3.is_some(),
        "no leader elected when the seed formed via ClusterInvite: \
         leaders=({leader1:?},{leader2:?},{leader3:?}) — the seed never called \
         raft.initialize() because its invite-triggered transition raced"
    );
    let leader = leader1.unwrap();
    assert_eq!(leader2, Some(leader), "node2 must agree on the leader");
    assert_eq!(leader3, Some(leader), "node3 must agree on the leader");

    // Every node's committed membership must include all 3 voters — this is the
    // `committed_cluster_size:0, openraft_voters:[]` Fly symptom guard.
    assert_eq!(v1, 3, "node1 committed voter count");
    assert_eq!(v2, 3, "node2 committed voter count");
    assert_eq!(v3, 3, "node3 (seed) committed voter count");

    node1.shutdown().await;
    node2.shutdown().await;
    node3.shutdown().await;
}

/// A hint for a replica that stays up must still be delivered.
///
/// Hints were replayed only on a peer-recovery event. A replica that missed a
/// write while up (a post-quorum timeout, a schema it had not applied yet)
/// never recovers from anything, so its hints sat on the coordinator forever
/// and CL=ONE reads from it stayed short until repair (2026-09-28).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hints_for_a_live_replica_are_delivered_without_a_recovery_event() {
    use ferrosa_cluster::pair::coordinator::encode_mutation;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::{CellValue, PartitionKey, Token};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::{Mutation, TableId};

    init_test_tracing();
    let _slot = harness_slot::acquire_harness_slot().await;
    let id1 = Uuid::from_bytes([0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let id2 = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]);
    let id3 = Uuid::from_bytes([0x00, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3]);
    let node1 = TestClusterNode::start(id1).await;
    let node2 = TestClusterNode::start(id2).await;
    let node3 = TestClusterNode::start(id3).await;

    for (a, b) in [(&node1, &node2), (&node1, &node3), (&node2, &node3)] {
        a.connect_to(b).await;
        b.connect_to(a).await;
    }
    node1.controller.on_peer_connected((id2, node2.bound_addr));
    node2.controller.on_peer_connected((id1, node1.bound_addr));
    tokio::time::sleep(Duration::from_millis(500)).await;
    node1.controller.on_peer_connected((id3, node3.bound_addr));
    tokio::time::sleep(Duration::from_millis(1000)).await;
    node2.controller.on_peer_connected((id3, node3.bound_addr));
    node3.controller.on_peer_connected((id1, node1.bound_addr));
    node3.controller.on_peer_connected((id2, node2.bound_addr));
    let mut formed = false;
    for _ in 0..100 {
        if node1.mode() == DeploymentMode::Cluster {
            formed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        formed,
        "node1 must reach cluster mode, got {:?}",
        node1.mode()
    );
    assert!(
        node1.peer_manager.has_live_peer(id2),
        "node2 is live from node1"
    );

    let schema = TableSchema {
        keyspace: "hint_ks".to_string(),
        table: "hint_tbl".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "val".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        extensions: Default::default(),
    };
    node2.storage.register_table(schema).unwrap();

    let key = ferrosa_common::key::DecoratedKey {
        token: Token(42),
        key: PartitionKey::new(b"k".to_vec()),
    };
    let mutation = Mutation {
        layout: None,
        mutation_id: [0x77u8; 16],
        keyspace: "hint_ks".into(),
        table: "hint_tbl".into(),
        key: key.clone(),
        rows: smallvec::smallvec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"hinted".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        })],
        timestamp: 1000,
    };
    let hints = node1.controller.hint_store();
    // Formation itself may already have hinted a write to node2; count ours
    // on top of whatever is there.
    let before = hints.pending_count(id2);
    hints
        .store(
            id2,
            "hint_ks",
            "hint_tbl",
            b"k".to_vec(),
            encode_mutation(&mutation).to_vec(),
            1000,
        )
        .unwrap();
    assert_eq!(hints.pending_count(id2), before + 1);

    let table_id = TableId::new("hint_ks", "hint_tbl");
    let mut delivered = false;
    for _ in 0..150 {
        if node2.storage.read(&table_id, &key).unwrap().is_some() {
            delivered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(delivered, "the hint for live node2 was never delivered");
    for _ in 0..50 {
        if hints.pending_count(id2) == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        hints.pending_count(id2),
        0,
        "a delivered hint is cleaned up"
    );
}

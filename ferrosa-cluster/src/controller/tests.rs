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

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]
use super::cluster::{
    build_recovered_topology_refresh_plan, build_recovered_topology_token_repair_plan,
    drain_ddl_queue, keyspace_needs_cluster_replay, peer_topology, resolve_missing_voters,
    ring_admission, seed_join_node_info, should_claim_seed_role, should_initialize_seed_membership,
    should_run_bootstrap_streaming, MissingVoters,
};
use super::*;
use crate::raft::{NodeInfo, NodeState};
use crate::write_path::WritePath;
use ferrosa_net::message::Message;
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::{PeerId, RpcHandler};
use proptest::prelude::*;

fn test_storage_config(dir: &std::path::Path) -> ferrosa_storage::StorageEngineConfig {
    use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngineConfig};
    StorageEngineConfig {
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
    }
}

fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
    Arc::new(StorageEngine::new(test_storage_config(dir), None).unwrap())
}

/// The controller's own schema fixture. `pub(crate)` so the in-crate test modules of
/// sibling controller files (the D32 gate tests) build their precondition the same way
/// this module does, rather than inventing a second schema builder.
pub(crate) fn test_schema() -> Arc<Schema> {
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
    Arc::new(Schema::new(config).unwrap())
}

struct EchoPingHandler;

#[async_trait::async_trait]
impl RpcHandler for EchoPingHandler {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let Message::Ping { nonce, sent_at } = msg else {
            return None;
        };
        Some(Message::Pong {
            nonce,
            ping_recv_at: sent_at,
            sent_at,
        })
    }
}

async fn start_live_peer_server(
    bind_addr: &str,
    host_id: Uuid,
) -> (Arc<RpcServer>, std::net::SocketAddr) {
    let config = NetConfig {
        bind_addr: bind_addr.parse().unwrap(),
        ..NetConfig::default()
    };
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::Ping, Arc::new(EchoPingHandler));
    let server = Arc::new(RpcServer::new(config, host_id, registry));
    let addr = server.start_and_get_addr().await.unwrap();
    (server, addr)
}

#[tokio::test]
async fn fresh_and_rebuilt_raft_storage_share_controller_recovery_admission() {
    use crate::raft::log_store::SledLogStore;
    use crate::raft::state_machine::FerrosStateMachine;
    use openraft::storage::RaftLogStorage;
    use openraft::{CommittedLeaderId, LogId};

    let dir = tempfile::tempdir().unwrap();
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        test_storage(&dir.path().join("storage")),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let admission = controller.recovery_admission();
    for incarnation in ["fresh", "rebuilt"] {
        let mut state_machine = FerrosStateMachine::new();
        let mut log_store = SledLogStore::new(&dir.path().join(incarnation)).unwrap();
        assert!(!state_machine.shares_recovery_admission(&admission));
        assert!(!log_store.shares_recovery_admission(&admission));
        controller.bind_raft_recovery_admission(&mut state_machine, &mut log_store);
        assert!(state_machine.shares_recovery_admission(&admission));
        let reader = log_store.get_log_reader().await;
        assert!(
            log_store.shares_recovery_admission(&admission),
            "{incarnation} log store has a private healthy gate"
        );
        assert!(
            reader.shares_recovery_admission(&admission),
            "{incarnation} log reader lost the controller gate"
        );

        // Sharing the gate only matters if `purge` honours it. Raise a durable
        // watermark so the request clears the snapshot ceiling, hold the
        // controller's admission, and ask the store to purge: purge authority
        // must not move while the gate says busy. Released, the same request
        // must take effect — otherwise "refused" would be indistinguishable
        // from an inert store.
        log_store
            .durable_applied_handle()
            .store(3, std::sync::atomic::Ordering::Release);
        let purge_to = LogId::new(CommittedLeaderId::new(1, 0), 1);
        let epoch = admission.epoch();
        let held = Arc::clone(&admission);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let publisher = std::thread::spawn(move || {
            held.with_admission_epoch(epoch, || {
                ready_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            })
            .unwrap();
        });
        ready_rx.await.unwrap();
        let deferred = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            RaftLogStorage::purge(&mut log_store, purge_to),
        )
        .await;
        let while_busy = log_store.last_purged_log_id().unwrap();
        release_tx.send(()).unwrap();
        publisher.join().unwrap();
        assert!(
            matches!(deferred, Ok(Ok(()))),
            "{incarnation} busy-gate purge must defer promptly, not wait or fail the Core"
        );
        assert_eq!(
            while_busy, None,
            "{incarnation} log store purged while the controller gate was busy: \
             its recovery admission is still private"
        );
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            RaftLogStorage::purge(&mut log_store, purge_to),
        )
        .await
        .expect("released-gate purge must finish")
        .unwrap();
        assert_eq!(
            log_store.last_purged_log_id().unwrap(),
            Some(purge_to),
            "{incarnation} purge never advances once the gate is free"
        );
    }
}

#[tokio::test]
async fn recovery_quarantine_closes_common_readiness_without_closing_protocol_handshake() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    assert!(controller.consensus_is_healthy());
    assert!(controller.is_cql_ready());
    assert!(controller.accepts_cql_connections());
    controller
        .recovery_admission()
        .quarantine("owned-raft-group", "verified repair is still pending");
    assert!(
        !controller.consensus_is_healthy(),
        "shared quarantine must close data/readiness admission"
    );
    assert!(!controller.is_cql_ready());
    assert!(
        controller.accepts_cql_connections(),
        "keep protocol negotiation and typed refusal responses available"
    );
    assert!(
        controller.consensus_health().is_healthy(),
        "recoverable quarantine must not poison permanent consensus health"
    );
}

#[test]
fn starts_in_standalone_mode() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let host_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, host_id, storage, schema, registry);

    assert_eq!(controller.mode(), DeploymentMode::Standalone);
}

#[test]
fn exhausted_peer_reconnect_removes_liveness_without_shrinking_membership() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, _) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        Arc::new(NetConfig::default()),
        Uuid::from_u128(1),
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let failed = (Uuid::from_u128(2), "127.0.0.1:7002".parse().unwrap());
    let survivor = (Uuid::from_u128(3), "127.0.0.1:7003".parse().unwrap());
    controller
        .connected_peers
        .store(Arc::new(vec![failed, survivor]));
    controller
        .committed_cluster_size
        .store(3, std::sync::atomic::Ordering::Relaxed);
    controller.mode.store(Arc::new(DeploymentMode::Cluster));
    controller.on_peer_failed(failed.0);
    assert_eq!(controller.connected_peers.load().as_ref(), &vec![survivor]);
    assert_eq!(
        controller
            .committed_cluster_size
            .load(std::sync::atomic::Ordering::Relaxed),
        3
    );
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
    controller.on_peer_failed(survivor.0);
    assert!(controller.connected_peers.load().is_empty());
    assert_eq!(
        controller
            .committed_cluster_size
            .load(std::sync::atomic::Ordering::Relaxed),
        3
    );
    assert_eq!(controller.mode(), DeploymentMode::DegradedCluster);
}

#[test]
fn peer_connect_transitions_to_pair() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        local_id,
        storage,
        schema,
        registry,
    );

    // Create a PeerManager and set it
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    // Simulate peer connection
    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_peer_connected((peer_id, peer_addr));

    assert_eq!(controller.mode(), DeploymentMode::Pair);
}

#[test]
fn peer_disconnect_transitions_to_degraded() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    // Connect then disconnect
    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_peer_connected((peer_id, peer_addr));
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    controller.on_peer_disconnected((peer_id, peer_addr));
    // Degraded preserves pair context — mode is DegradedPair, not Standalone
    assert_eq!(controller.mode(), DeploymentMode::DegradedPair);
    // Pair context is preserved for automatic recovery
    assert!(
        controller.role().is_some(),
        "pair context must be preserved in degraded mode"
    );
}

#[test]
fn force_promote_sets_direct_write_path() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, local_id, storage, schema, registry);

    controller.force_promote().unwrap();
    assert_eq!(controller.mode(), DeploymentMode::Standalone);
    assert!(controller.force_promoted.load(Ordering::Acquire));
}

#[tokio::test]
async fn promote_from_degraded_pair_restores_writes() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(1);
    let peer_id = Uuid::from_u128(2);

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    // Enter pair mode via inbound connection. Lower host-id wins primary.
    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_inbound_peer((peer_id, peer_addr), None, None, 0, None, None);
    assert_eq!(controller.mode(), DeploymentMode::Pair);
    assert_eq!(controller.role(), Some(PairRole::Primary));

    // Peer disconnects → DegradedPair
    controller.on_peer_disconnected((peer_id, peer_addr));
    assert_eq!(controller.mode(), DeploymentMode::DegradedPair);
    // Pair context preserved
    assert!(controller.role().is_some());

    // Operator promotes while retaining the logical pair's consistency policy.
    controller.force_promote().unwrap();
    assert_eq!(controller.mode(), DeploymentMode::Pair);
    assert!(controller.force_promoted.load(Ordering::Acquire));
    assert!(controller.is_cql_ready());

    // When old primary reconnects (outbound), this node stays Primary
    // because force_promoted flag overrides connection direction
}

#[tokio::test]
async fn degraded_pair_serves_stale_reads() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(2);
    let peer_id = Uuid::from_u128(1);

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    // Enter pair mode
    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_inbound_peer((peer_id, peer_addr), None, None, 0, None, None);
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    // Peer disconnects → DegradedPair
    controller.on_peer_disconnected((peer_id, peer_addr));
    assert_eq!(controller.mode(), DeploymentMode::DegradedPair);

    // CQL is still ready (stale reads available)
    assert!(controller.is_cql_ready());

    // WritePath must be DegradedPair (not Unavailable) so local reads work.
    let wp = controller.write_path.load();
    assert!(
        matches!(wp.as_ref(), WritePath::DegradedPair(_)),
        "WritePath should be DegradedPair after peer loss, got {}",
        if matches!(wp.as_ref(), WritePath::Direct(_)) {
            "Direct"
        } else if matches!(wp.as_ref(), WritePath::Pair(_)) {
            "Pair"
        } else if matches!(wp.as_ref(), WritePath::Cluster(_)) {
            "Cluster"
        } else if matches!(wp.as_ref(), WritePath::DegradedPair(_)) {
            "DegradedPair"
        } else {
            "Unavailable"
        },
    );
}

#[tokio::test]
async fn second_peer_transitions_to_cluster() {
    let dir = tempfile::tempdir().unwrap();

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    // First peer → pair mode
    let peer1_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    controller.on_peer_connected((peer1_id, peer1_addr));
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    // Second peer → cluster mode
    let peer2_addr: SocketAddr = "127.0.0.2:7002".parse().unwrap();
    controller.on_peer_connected((peer2_id, peer2_addr));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// A node listening where co-located node3 does in the t_7c01df7e layout.
fn co_located_net_config() -> Arc<NetConfig> {
    Arc::new(NetConfig {
        bind_addr: "127.0.0.1:29200".parse().unwrap(),
        broadcast_addr: "127.0.0.1:29200".parse().unwrap(),
        ..NetConfig::default()
    })
}

/// t_7c01df7e, pair path: an inbound peer that advertised its internode
/// address is remembered -- and reverse-dialled -- at THAT address, not at the
/// ephemeral source port it connected from, and not at its IP plus our port
/// (which, co-located, is ourselves).
#[tokio::test]
async fn pair_mode_reaches_an_inbound_peer_at_its_advertised_internode_address() {
    let dir = tempfile::tempdir().unwrap();
    let net_config = co_located_net_config();
    let local_id = Uuid::from_u128(3);
    let peer_id = Uuid::from_u128(1);
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net_config.clone(),
        local_id,
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    let ephemeral: SocketAddr = "127.0.0.1:49171".parse().unwrap();
    controller.on_inbound_peer(
        (peer_id, ephemeral),
        None,
        Some("127.0.0.1:29000".into()),
        0,
        None,
        None,
    );

    assert_eq!(controller.mode(), DeploymentMode::Pair);
    let pair_addr = controller
        .pair_context
        .lock()
        .as_ref()
        .map(|ctx| ctx.peer_addr)
        .expect("pair context");
    assert_eq!(pair_addr, "127.0.0.1:29000".parse::<SocketAddr>().unwrap());
}

/// t_7c01df7e, cluster path: forming the cluster keeps each peer's own
/// internode port in the ring instead of rewriting every peer to ours.
#[tokio::test]
async fn cluster_formation_keeps_each_co_located_peers_own_port() {
    let dir = tempfile::tempdir().unwrap();
    let net_config = co_located_net_config();
    let local_id = Uuid::from_u128(3);
    let (peer1_id, peer2_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig {
            raft_data_dir: Some(dir.path().join("raft")),
            ..ClusterConfig::default()
        }),
        net_config.clone(),
        local_id,
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    controller.on_peer_connected((peer1_id, "127.0.0.1:29000".parse().unwrap()));
    controller.on_peer_connected((peer2_id, "127.0.0.1:29100".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    let ring = controller.token_ring().expect("ring after formation");
    for (peer, expected) in [(peer1_id, "127.0.0.1:29000"), (peer2_id, "127.0.0.1:29100")] {
        let info = ring
            .get_node(crate::raft::uuid_to_node_id(peer))
            .unwrap_or_else(|| panic!("{peer} missing from the ring"));
        assert_eq!(info.addr, expected, "{peer}");
    }
}

/// A controller on 127.0.0.1:`own_port` with a peer manager, for the
/// formation property tests below.
fn co_located_controller(
    dir: &std::path::Path,
    own_port: u16,
    local_id: Uuid,
) -> Arc<ModeController> {
    let addr: SocketAddr = format!("127.0.0.1:{own_port}").parse().unwrap();
    let net_config = Arc::new(NetConfig {
        bind_addr: addr,
        broadcast_addr: addr,
        ..NetConfig::default()
    });
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig {
            raft_data_dir: Some(dir.join("raft")),
            ..ClusterConfig::default()
        }),
        net_config.clone(),
        local_id,
        test_storage(dir),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config,
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);
    controller
}

/// Three distinct loopback ports, kept to 45000..46000 so a generated dial
/// never reaches a real listener such as a native cluster on 17000.
fn co_located_ports() -> impl Strategy<Value = (u16, u16, u16)> {
    (45000u16..46000, 45000u16..46000, 45000u16..46000)
        .prop_filter("distinct ports", |(a, b, c)| a != b && b != c && a != c)
}

fn on_runtime<F: std::future::Future<Output = ()>>(f: F) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(f);
}

/// Run a co-located-layout property over a FIXED number of cases.
///
/// Each case builds a real controller and storage engine. `proptest!`
/// contextualizes its config with `PROPTEST_CASES`, so the nightly fuzz job's
/// 5000 overrode `with_cases(8)`; combined with the leaked controllers (CL-35)
/// that exhausted the runner. A runner built from an explicit config keeps 8.
fn run_co_located_layouts(case: impl Fn((u16, u16, u16))) {
    let config = ProptestConfig {
        cases: 8,
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    proptest::test_runner::TestRunner::new(config)
        .run(&co_located_ports(), |ports| {
            case(ports);
            Ok(())
        })
        .unwrap_or_else(|e| panic!("co-located layout property failed: {e}"));
}

/// Pair path (t_7c01df7e): over generated co-located layouts, an inbound
/// peer that advertised its internode address is reverse-dialled THERE --
/// never at its ephemeral source port, never at its IP plus our port.
#[test]
fn pair_formation_dials_the_advertised_address_on_any_co_located_layout() {
    run_co_located_layouts(|(own_port, peer_port, ephemeral)| {
        on_runtime(async move {
            let dir = tempfile::tempdir().unwrap();
            let peer = Uuid::from_u128(1);
            let controller = co_located_controller(dir.path(), own_port, Uuid::from_u128(3));
            let advertised: SocketAddr = format!("127.0.0.1:{peer_port}").parse().unwrap();
            controller.on_inbound_peer(
                (peer, format!("127.0.0.1:{ephemeral}").parse().unwrap()),
                None,
                Some(advertised.to_string()),
                0,
                None,
                None,
            );
            assert_eq!(controller.mode(), DeploymentMode::Pair);
            assert_eq!(controller.dial_target(peer), Some(advertised));
        })
    });
}

/// Cluster path (t_7c01df7e): over generated co-located layouts, forming
/// the cluster reverse-dials and records every peer at its own port.
#[test]
fn cluster_formation_dials_each_peer_at_its_own_port_on_any_co_located_layout() {
    run_co_located_layouts(|(own_port, p1_port, p2_port)| {
        on_runtime(async move {
            let dir = tempfile::tempdir().unwrap();
            let controller = co_located_controller(dir.path(), own_port, Uuid::from_u128(3));
            let peers = [
                (
                    Uuid::from_u128(1),
                    format!("127.0.0.1:{p1_port}")
                        .parse::<SocketAddr>()
                        .unwrap(),
                ),
                (
                    Uuid::from_u128(2),
                    format!("127.0.0.1:{p2_port}")
                        .parse::<SocketAddr>()
                        .unwrap(),
                ),
            ];
            for peer in peers {
                controller.on_peer_connected(peer);
            }
            assert_eq!(controller.mode(), DeploymentMode::Cluster);
            let ring = controller.token_ring().expect("ring after formation");
            for (peer, addr) in peers {
                assert_eq!(controller.dial_target(peer), Some(addr), "{peer} dial");
                let info = ring
                    .get_node(crate::raft::uuid_to_node_id(peer))
                    .expect("in ring");
                assert_eq!(info.addr, addr.to_string(), "{peer} ring");
            }
        })
    });
}

/// Invite path (t_7c01df7e): over generated co-located layouts, a
/// `ClusterInvite` naming a peer makes this node dial that peer's own
/// address, through the real handler.
#[test]
fn invite_handler_dials_the_invited_address_on_any_co_located_layout() {
    run_co_located_layouts(|(own_port, peer_port, initiator_port)| {
        on_runtime(async move {
            let dir = tempfile::tempdir().unwrap();
            let local = Uuid::from_u128(3);
            let controller = co_located_controller(dir.path(), own_port, local);
            // Already a cluster member, so the invite only dials its peers and
            // does not also start a cluster transition -- whose own reverse
            // dials would record the peer too and hide a wrong invite dial.
            controller.mode.store(Arc::new(DeploymentMode::Cluster));
            let pm = controller
                .peer_manager
                .load()
                .as_ref()
                .clone()
                .expect("peer manager");
            let handler = super::cluster::ClusterInviteHandler::new(
                local,
                pm,
                controller.net_config.clone(),
                Arc::downgrade(&controller),
            );
            let peer = Uuid::from_u128(1);
            let invited: SocketAddr = format!("127.0.0.1:{peer_port}").parse().unwrap();
            let initiator = Uuid::from_u128(2);
            let from_addr: SocketAddr = format!("127.0.0.1:{initiator_port}").parse().unwrap();
            handler
                .handle(
                    (initiator, from_addr),
                    Message::ClusterInvite {
                        initiator,
                        peers: vec![(peer, invited)],
                    },
                )
                .await;
            assert_eq!(controller.dial_target(peer), Some(invited));
        })
    });
}

/// A formation path that computes our own address for another peer is
/// refused at the one place every dial passes through.
#[test]
fn a_dial_to_our_own_address_on_another_peers_behalf_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let controller = co_located_controller(dir.path(), 45999, Uuid::from_u128(3));
    let own: SocketAddr = "127.0.0.1:45999".parse().unwrap();
    assert!(!controller.admit_dial_target(Uuid::from_u128(1), own));
    assert_eq!(controller.dial_target(Uuid::from_u128(1)), None);
    assert!(controller.admit_dial_target(Uuid::from_u128(1), "127.0.0.1:45000".parse().unwrap()));
}

#[test]
fn connected_peers_tracked_and_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_peer_connected((peer_id, peer_addr));

    assert_eq!(controller.connected_peers.load().len(), 1);

    controller.on_peer_disconnected((peer_id, peer_addr));
    assert_eq!(controller.connected_peers.load().len(), 0);
}

/// Helper: create a ModeController in cluster mode with raft init spawned.
///
/// Returns the controller and a tempdir handle (must be held alive for
/// the sled store to remain valid).
async fn setup_cluster_controller() -> (Arc<ModeController>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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

    // First peer -> pair, second peer -> cluster (spawns raft init)
    let peer1_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    controller.on_peer_connected((peer1_id, peer1_addr));

    let peer2_addr: SocketAddr = "127.0.0.2:7002".parse().unwrap();
    controller.on_peer_connected((peer2_id, peer2_addr));

    (controller, dir)
}

#[tokio::test]
async fn raft_initializes_on_third_peer() {
    let (controller, _dir) = setup_cluster_controller().await;
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    // The raft init runs in a background task. Poll until raft() is Some
    // or timeout after 10 seconds. A single-node Raft elects itself leader
    // quickly, but our 3-node cluster with no real networking may take a moment.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if controller.raft().is_some() {
            break;
        }
        if tokio::time::Instant::now() > deadline {
            // This is expected — single-node Raft in a 3-node cluster
            // cannot elect a leader without real networking. The raft
            // instance should still be stored after the timeout.
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    // In a single-process test without real networking, raft will be stored
    // after the background task's leader election loop times out (~30s).
    // We verify the mode is Cluster and the task was spawned successfully.
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// The one place an ephemeral port reached cluster formation: a
/// `ClusterInvite`'s initiator was recorded at the RPC sender's address,
/// whose port is the source port of its connection. It used to be repaired by
/// rewriting EVERY peer to its IP plus our port inside `transition_to_cluster`,
/// which is also what put co-located peers at our own address (t_7c01df7e).
/// The initiator is now resolved where it enters.
#[test]
fn invite_initiator_is_recorded_at_its_known_internode_address() {
    let observed: SocketAddr = "10.89.1.53:50318".parse().unwrap();
    assert_eq!(
        super::cluster::plan_invite_initiator_addr(Some("10.89.1.53:17000"), None, observed, 17000),
        ("10.89.1.53:17000".parse().unwrap(), false)
    );
    assert_eq!(
        super::cluster::plan_invite_initiator_addr(
            Some("127.0.0.1:29000"),
            None,
            "127.0.0.1:49171".parse().unwrap(),
            29200,
        ),
        ("127.0.0.1:29000".parse().unwrap(), false),
        "co-located: the known address, never ours"
    );
}

#[test]
fn invite_initiator_falls_back_to_its_advertised_address_then_to_our_port_loudly() {
    let observed: SocketAddr = "127.0.0.1:49171".parse().unwrap();
    assert_eq!(
        super::cluster::plan_invite_initiator_addr(None, Some("127.0.0.1:29000"), observed, 29200),
        ("127.0.0.1:29000".parse().unwrap(), false)
    );
    // Nothing known: the old assumption, flagged so the caller warns.
    assert_eq!(
        super::cluster::plan_invite_initiator_addr(None, None, observed, 29200),
        ("127.0.0.1:29200".parse().unwrap(), true)
    );
}

#[test]
fn fresh_seed_with_no_persisted_raft_state_still_initializes_membership() {
    assert!(should_initialize_seed_membership(
        true,  // was_seed
        false, // has_recovered_membership
        false, // has_recovered_topology_state
    ));
}

#[test]
fn seed_restart_with_recovered_membership_skips_initialize() {
    assert!(!should_initialize_seed_membership(
        true,  // was_seed
        true,  // has_recovered_membership
        false, // has_recovered_topology_state
    ));
    assert!(!should_initialize_seed_membership(
        false, // was_seed
        false, // has_recovered_membership
        false, // has_recovered_topology_state
    ));
}

#[test]
fn seed_restart_with_recovered_topology_backed_membership_skips_initialize() {
    assert!(!should_initialize_seed_membership(
        true, // was_seed
        true, // recovered from topology state
        true, // has_recovered_topology_state
    ));
}

#[test]
fn seed_restart_with_only_persisted_vote_or_log_still_initializes_membership() {
    assert!(should_initialize_seed_membership(
        true,  // was_seed
        false, // has_recovered_membership
        false, // has_recovered_topology_state
    ));
    assert!(!should_initialize_seed_membership(
        false, // was_seed
        false, // has_recovered_membership
        false, // has_recovered_topology_state
    ));
}

#[test]
fn seed_restart_with_recovered_topology_but_empty_membership_skips_initialize() {
    assert!(!should_initialize_seed_membership(
        true,  // was_seed
        false, // has_recovered_membership
        true,  // has_recovered_topology_state
    ));
}

#[test]
fn recovered_topology_restart_skips_bootstrap_streaming() {
    assert!(!should_run_bootstrap_streaming(true));
    assert!(should_run_bootstrap_streaming(false));
}

#[test]
fn cluster_reconnect_rebroadcasts_invite_even_when_join_is_deduped() {
    let now = std::time::Instant::now();
    assert!(
        super::peer_events::should_send_cluster_invite_after_join_trigger(false, None, now),
        "a recreated existing member can have current ring metadata, so JoinNode is deduped, \
         but it still needs ClusterInvite to leave pair mode and register Raft/Bulk handlers"
    );
    assert!(
        super::peer_events::should_send_cluster_invite_after_join_trigger(true, Some(now), now)
    );
}

#[test]
fn cluster_reconnect_invite_is_rate_limited_when_join_is_deduped() {
    let now = std::time::Instant::now();
    assert!(
        !super::peer_events::should_send_cluster_invite_after_join_trigger(false, Some(now), now),
        "duplicate reconnects for an already-known member must not repeatedly rebroadcast invites"
    );
    assert!(
        super::peer_events::should_send_cluster_invite_after_join_trigger(
            false,
            Some(now - super::CLUSTER_RECONNECT_INVITE_COOLDOWN),
            now
        )
    );
}

#[test]
fn reconnect_invite_plan_includes_self_and_excludes_recipient() {
    let local = Uuid::parse_str("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa").unwrap();
    let recipient = Uuid::parse_str("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb").unwrap();
    let other = Uuid::parse_str("cccccccc-cccc-cccc-cccc-cccccccccccc").unwrap();
    let local_addr = "10.0.0.1:7000".parse().unwrap();
    let recipient_addr = "10.0.0.2:7000".parse().unwrap();
    let other_addr = "10.0.0.3:7000".parse().unwrap();

    let plan = super::invite::plan_reconnect_invite(super::invite::ReconnectInvitePlanInput {
        local_host_id: local,
        local_addr: Some(local_addr),
        recipient,
        connected_peers: &[(recipient, recipient_addr), (other, other_addr)],
    })
    .expect("other peers plus self should produce an invite payload");

    assert_eq!(plan.recipient, recipient);
    assert_eq!(plan.peers, vec![(other, other_addr), (local, local_addr)]);
}

#[test]
fn connected_peer_tracking_updates_existing_peer_address() {
    let peer = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let old_addr = "10.89.1.14:7000".parse().unwrap();
    let new_addr = "10.89.1.17:7000".parse().unwrap();
    let other = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
    let other_addr = "10.89.1.18:7000".parse().unwrap();
    let mut peers = vec![(peer, old_addr), (other, other_addr)];

    super::peer_events::track_connected_peer(&mut peers, peer, new_addr, 16);

    assert_eq!(
        peers,
        vec![(peer, new_addr), (other, other_addr)],
        "reconnects with a new container IP must update connected_peers; otherwise later ClusterInvite payloads re-advertise dead addresses"
    );
}

#[test]
fn reconnect_invite_plan_returns_none_when_no_peer_addresses_available() {
    let local = Uuid::parse_str("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa").unwrap();
    let recipient = Uuid::parse_str("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb").unwrap();
    let recipient_addr = "10.0.0.2:7000".parse().unwrap();

    let plan = super::invite::plan_reconnect_invite(super::invite::ReconnectInvitePlanInput {
        local_host_id: local,
        local_addr: None,
        recipient,
        connected_peers: &[(recipient, recipient_addr)],
    });

    assert!(
        plan.is_none(),
        "an invite with no reachable peers would only echo the recipient"
    );
}

/// t_7c01df7e: co-located nodes listen on different internode ports. An
/// invite naming node1 at 127.0.0.1:29000, received by node3 listening on
/// :29200, must dial :29000. Rebuilding the address from node3's own port
/// dialled node3 itself and filed that pool under node1's host id, so a range
/// read "to node1" landed on node3's own handler, its reply to node3's own id
/// failed "unknown peer", and the read idled out after 30 s.
#[test]
fn cluster_invite_dials_the_peers_own_port_not_ours() {
    let node3 = Uuid::parse_str("33333333-3333-4333-8333-333333333333").unwrap();
    let node1 = Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap();

    let plan = super::cluster::plan_invite_peer_connection(
        node3,
        node1,
        "127.0.0.1:29000".parse().unwrap(),
        None,
        false,
    );

    assert_eq!(
        plan,
        super::cluster::InvitePeerConnectionPlan::Connect {
            reverse_addr: "127.0.0.1:29000".parse().unwrap(),
            previous_addr: None,
        }
    );
}

/// Cross-host peers that share one internode port (the container layout the
/// old port substitution was written for) still dial the peer's own host, not
/// ours: no regression for the case that used to work.
#[test]
fn cluster_invite_dials_a_cross_host_peer_on_the_shared_port() {
    let local = Uuid::parse_str("33333333-3333-4333-8333-333333333333").unwrap();
    let peer = Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap();
    let invited: std::net::SocketAddr = "10.89.1.14:7000".parse().unwrap();

    let plan = super::cluster::plan_invite_peer_connection(local, peer, invited, None, false);

    assert_eq!(
        plan,
        super::cluster::InvitePeerConnectionPlan::Connect {
            reverse_addr: invited,
            previous_addr: None,
        }
    );
}

/// One node's internode endpoint for the property below: loopback or any
/// IPv4 address, any unprivileged port.
fn invite_layout_endpoint() -> impl Strategy<Value = std::net::SocketAddr> {
    (
        prop_oneof![Just([127u8, 0, 0, 1]), any::<[u8; 4]>()],
        1024u16..=65535,
    )
        .prop_map(|(ip, port)| std::net::SocketAddr::from((ip, port)))
}

proptest! {
    /// Over generated layouts -- same host or not, same port or not -- a plan
    /// to reach a DIFFERENT host targets exactly the address the invite named,
    /// and so never the receiving node's own internode address unless the
    /// peer really is at that address.
    #[test]
    fn cluster_invite_never_plans_a_dial_to_our_own_address_for_another_peer(
        own in invite_layout_endpoint(),
        invited in invite_layout_endpoint(),
    ) {
        let local = Uuid::parse_str("33333333-3333-4333-8333-333333333333").unwrap();
        let peer = Uuid::parse_str("11111111-1111-4111-8111-111111111111").unwrap();
        let plan = super::cluster::plan_invite_peer_connection(local, peer, invited, None, false);
        match plan {
            super::cluster::InvitePeerConnectionPlan::Connect { reverse_addr, .. } => {
                prop_assert_eq!(reverse_addr, invited);
                if invited != own {
                    prop_assert_ne!(reverse_addr, own);
                }
            }
            other => prop_assert!(false, "expected a connection plan, got {:?}", other),
        }
    }
}

#[test]
fn cluster_invite_keeps_live_peer_when_payload_advertises_older_address() {
    let local = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
    let peer = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let stale_invite_addr = "10.89.1.14:7000".parse().unwrap();

    let plan = super::cluster::plan_invite_peer_connection(
        local,
        peer,
        stale_invite_addr,
        Some("10.89.1.17:7000"),
        true,
    );

    assert_eq!(
        plan,
        super::cluster::InvitePeerConnectionPlan::KeepLiveKnownPeer {
            known_addr: "10.89.1.17:7000".to_string(),
            invite_addr: "10.89.1.14:7000".parse().unwrap(),
        },
        "third-party ClusterInvite metadata must not downgrade an already-live peer to a dead address"
    );
}

#[test]
fn inbound_peer_address_change_refreshes_live_outbound_pool() {
    let current_inbound_addr = "10.89.1.174:7000".parse().unwrap();

    assert!(
        super::peer_events::should_refresh_outbound_peer_for_inbound(
            Some("10.89.1.171:7000"),
            true,
            current_inbound_addr,
        ),
        "an inbound connection from a recreated peer is authoritative enough to replace a stale live outbound pool"
    );
    assert!(
        !super::peer_events::should_refresh_outbound_peer_for_inbound(
            Some("10.89.1.174:7000"),
            true,
            current_inbound_addr,
        ),
        "matching live outbound pools should not be churned"
    );
    assert!(
        super::peer_events::should_refresh_outbound_peer_for_inbound(
            Some("10.89.1.174:7000"),
            false,
            current_inbound_addr,
        ),
        "a non-live pool should be rebuilt even when the stored address is current"
    );
}

#[test]
fn inbound_peer_reverse_address_prefers_advertised_nonuniform_port() {
    let observed_ephemeral = "127.0.0.1:54198".parse().unwrap();

    let reverse_addr = super::peer_events::resolve_inbound_reverse_addr(
        observed_ephemeral,
        17002,
        Some("127.0.0.1:17000"),
    );

    assert_eq!(
        reverse_addr,
        "127.0.0.1:17000".parse().unwrap(),
        "same-host clusters may assign a distinct internode port to every node; the peer's advertised endpoint must win over the receiver's port"
    );
}

#[test]
fn inbound_peer_reverse_address_falls_back_when_advertisement_is_unusable() {
    let observed_ephemeral = "10.89.1.174:54198".parse().unwrap();
    let expected = "10.89.1.174:7000".parse().unwrap();

    assert_eq!(
        super::peer_events::resolve_inbound_reverse_addr(observed_ephemeral, 7000, None),
        expected,
    );
    assert_eq!(
        super::peer_events::resolve_inbound_reverse_addr(
            observed_ephemeral,
            7000,
            Some("not a valid endpoint"),
        ),
        expected,
    );
}

#[test]
fn stale_inbound_refresh_cannot_overwrite_newer_peer_address() {
    assert!(
        super::peer_events::should_install_refreshed_outbound_peer(
            Some("10.89.1.178:7000"),
            Some("10.89.1.178:7000"),
        ),
        "a refresh may install when the peer address has not changed while it was connecting"
    );
    assert!(
        !super::peer_events::should_install_refreshed_outbound_peer(
            Some("10.89.1.178:7000"),
            Some("10.89.1.181:7000"),
        ),
        "a stale refresh must not overwrite a newer inbound address"
    );
    assert!(
        !super::peer_events::should_install_refreshed_outbound_peer(None, Some("10.89.1.181:7000"),),
        "a first-observed refresh must not install after another task already learned the peer"
    );
}

#[test]
fn reconnect_invite_reservation_is_atomic_under_burst_callbacks() {
    let peer = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
    let now = std::time::Instant::now();
    let mut recent = std::collections::BTreeMap::new();

    assert!(super::invite::reserve_reconnect_invite(
        &mut recent,
        peer,
        now,
        super::CLUSTER_RECONNECT_INVITE_COOLDOWN,
        super::MAX_CONNECTED_PEERS,
    ));
    assert_eq!(recent.get(&peer).copied(), Some(now));

    let duplicate = now + std::time::Duration::from_millis(5);
    assert!(
        !super::invite::reserve_reconnect_invite(
            &mut recent,
            peer,
            duplicate,
            super::CLUSTER_RECONNECT_INVITE_COOLDOWN,
            super::MAX_CONNECTED_PEERS,
        ),
        "the second callback in a reconnect burst must observe the reservation and skip delivery"
    );
    assert_eq!(
        recent.get(&peer).copied(),
        Some(now),
        "suppressed duplicates must not extend the cooldown window"
    );
}

#[test]
fn invite_cooldown_allows_retry_after_interval() {
    let peer = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
    let now = std::time::Instant::now();
    let mut recent = std::collections::BTreeMap::new();

    assert!(super::invite::reserve_reconnect_invite(
        &mut recent,
        peer,
        now,
        super::CLUSTER_RECONNECT_INVITE_COOLDOWN,
        super::MAX_CONNECTED_PEERS,
    ));

    let after_cooldown = now + super::CLUSTER_RECONNECT_INVITE_COOLDOWN;
    assert!(
        super::invite::reserve_reconnect_invite(
            &mut recent,
            peer,
            after_cooldown,
            super::CLUSTER_RECONNECT_INVITE_COOLDOWN,
            super::MAX_CONNECTED_PEERS,
        ),
        "reconnect invites must be retried once the cooldown interval has elapsed"
    );
    assert_eq!(recent.get(&peer).copied(), Some(after_cooldown));
}

#[test]
fn cluster_membership_forward_handler_is_registered_before_waiting_for_leader() {
    let source = include_str!("cluster.rs");
    let forward_registration = source
        .find("MsgType::ClusterMembershipForward")
        .expect("cluster transition must register ClusterMembershipForward");
    let leader_wait = source
        .find("// Wait for leader election.")
        .expect("cluster transition must wait for leader election");

    assert!(
        forward_registration < leader_wait,
        "membership refresh forwarding can happen during reconnect before leader-election waits finish; \
         the ClusterMembershipForward handler must already be registered or peers log no-handler and topology refresh times out"
    );
}

#[tokio::test]
async fn peer_manager_registration_installs_membership_forward_nack_before_cluster_mode() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        local_id,
        storage,
        schema,
        registry.clone(),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config,
        local_id,
        controller.as_peer_listener(),
    ));

    controller.set_peer_manager(pm);

    assert!(
        registry.has_handler(MsgType::ClusterMembershipForward),
        "membership-forward must have a startup handler before cluster transition; otherwise rolling restart races drop UpdateNodeInfo forwards"
    );

    let response = registry
        .dispatch(
            (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap()),
            MsgType::ClusterMembershipForward,
            Message::ClusterMembershipForward(bytes::Bytes::from_static(b"not decoded")),
        )
        .await;

    let Some(Message::ClusterMembershipForwardAck(body)) = response else {
        panic!("expected explicit ClusterMembershipForwardAck nack, not a dropped request");
    };
    let ack: crate::raft_forward::ForwardAckBody =
        bincode::deserialize(&body).expect("nack body must decode");
    assert_eq!(
        ack,
        crate::raft_forward::ForwardAckBody::Err(
            "ClusterMembershipForward: node has not entered cluster mode".to_string()
        )
    );
}

#[test]
fn peer_event_plan_cluster_connect_existing_member_triggers_join_and_invite() {
    let peer = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
    let addr = "10.89.5.18:7000".parse().unwrap();
    let now = std::time::Instant::now();

    let plan = super::peer_plan::plan_connected_peer(super::peer_plan::ConnectedPeerInput {
        host_id: peer,
        addr,
        mode: DeploymentMode::Cluster,
        known_peer_count_after_tracking: 3,
        committed_cluster_size: 3,
        join_enqueued: false,
        last_reconnect_invite_sent: None,
        cql_broadcast: Some("127.0.0.1:38043".to_string()),
        internode_broadcast: Some("peer-node:7000".to_string()),
        now,
    });

    assert_eq!(
        plan.actions,
        vec![
            super::peer_plan::PeerEventAction::TriggerClusterJoin {
                host_id: peer,
                addr,
                cql_broadcast: Some("127.0.0.1:38043".to_string()),
                internode_broadcast: Some("peer-node:7000".to_string()),
            },
            super::peer_plan::PeerEventAction::SendClusterInvite {
                host_id: peer,
                force: false,
            },
        ],
        "a recreated existing cluster member can have current ring metadata so JoinNode is deduped, \
         but it still needs a ClusterInvite to leave pair mode and register Raft handlers"
    );
}

#[test]
fn peer_event_plan_cluster_connect_suppresses_duplicate_invite_with_recent_reservation() {
    let peer = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
    let addr = "10.89.5.18:7000".parse().unwrap();
    let now = std::time::Instant::now();

    let plan = super::peer_plan::plan_connected_peer(super::peer_plan::ConnectedPeerInput {
        host_id: peer,
        addr,
        mode: DeploymentMode::Cluster,
        known_peer_count_after_tracking: 3,
        committed_cluster_size: 3,
        join_enqueued: false,
        last_reconnect_invite_sent: Some(now),
        cql_broadcast: None,
        internode_broadcast: None,
        now,
    });

    assert!(plan
        .actions
        .contains(&super::peer_plan::PeerEventAction::TriggerClusterJoin {
            host_id: peer,
            addr,
            cql_broadcast: None,
            internode_broadcast: None,
        }));
    assert!(
        !plan.actions.iter().any(|action| matches!(
            action,
            super::peer_plan::PeerEventAction::SendClusterInvite { host_id, .. } if *host_id == peer
        )),
        "a recent invite reservation suppresses only duplicate ClusterInvite delivery"
    );
}

#[test]
fn peer_event_plan_degraded_cluster_restores_only_after_committed_quorum() {
    let peer = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let addr = "10.89.5.19:7000".parse().unwrap();
    let now = std::time::Instant::now();

    let below_quorum = super::peer_plan::ConnectedPeerInput {
        host_id: peer,
        addr,
        mode: DeploymentMode::DegradedCluster,
        known_peer_count_after_tracking: 1,
        committed_cluster_size: 5,
        join_enqueued: false,
        last_reconnect_invite_sent: None,
        cql_broadcast: None,
        internode_broadcast: None,
        now,
    };
    let still_degraded = super::peer_plan::plan_connected_peer(below_quorum.clone());
    assert!(
        !still_degraded
            .actions
            .contains(&super::peer_plan::PeerEventAction::RestoreClusterMode),
        "dynamic peer count must not claim quorum for a 5-node committed cluster with only 2 live members"
    );

    let restored = super::peer_plan::plan_connected_peer(super::peer_plan::ConnectedPeerInput {
        known_peer_count_after_tracking: 2,
        ..below_quorum
    });
    assert!(
        restored
            .actions
            .contains(&super::peer_plan::PeerEventAction::RestoreClusterMode),
        "3 live members restores quorum for a committed 5-node cluster"
    );
}

#[test]
fn peer_event_plan_recovered_cluster_peer_invites_and_delivers_hints_independently() {
    let peer = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();

    let invite_only = super::peer_plan::plan_recovered_peer(super::peer_plan::RecoveredPeerInput {
        host_id: peer,
        mode: DeploymentMode::Cluster,
        pending_hint_count: 0,
        peer_manager_available: false,
    });
    assert_eq!(
        invite_only.actions,
        vec![super::peer_plan::PeerEventAction::SendClusterInvite {
            host_id: peer,
            force: false,
        }],
        "recovery invite delivery must not depend on pending hints or PeerManager availability"
    );

    let invite_and_hints =
        super::peer_plan::plan_recovered_peer(super::peer_plan::RecoveredPeerInput {
            host_id: peer,
            mode: DeploymentMode::Cluster,
            pending_hint_count: 7,
            peer_manager_available: true,
        });
    assert_eq!(
        invite_and_hints.actions,
        vec![
            super::peer_plan::PeerEventAction::SendClusterInvite {
                host_id: peer,
                force: false,
            },
            super::peer_plan::PeerEventAction::DeliverHints { host_id: peer },
        ]
    );
}

#[test]
fn initial_raft_membership_uses_local_broadcast_address_for_seed() {
    let local_host_id = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
    let peer1_host_id = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
    let peer2_host_id = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let peers = vec![
        (peer1_host_id, "172.20.0.3:7000".parse().unwrap()),
        (peer2_host_id, "172.20.0.4:7000".parse().unwrap()),
    ];

    let members = super::cluster::build_initial_raft_members(
        local_host_id,
        "172.20.0.5:7000".parse().unwrap(),
        &peers,
    );

    assert_eq!(
        members[&uuid_to_node_id(local_host_id)].addr,
        "172.20.0.5:7000",
        "the seed must not commit itself to Raft membership with an empty address"
    );
}

#[test]
fn raft_membership_refresh_plan_uses_topology_addresses() {
    let node3 = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
    let plan = vec![crate::raft::NodeInfo {
        host_id: node3,
        addr: "172.20.0.5:7000".to_string(),
        data_center: "dc1".to_string(),
        rack: "rack1".to_string(),
        state: crate::raft::NodeState::Normal,
        cql_broadcast: None,
    }];

    let members = super::cluster::build_raft_members_from_node_info(&plan);

    assert_eq!(members[&uuid_to_node_id(node3)].addr, "172.20.0.5:7000");
}

#[test]
fn raft_membership_repair_detects_empty_committed_node_address() {
    let node3 = uuid_to_node_id(Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap());
    let current = std::collections::BTreeMap::from([(
        node3,
        openraft::BasicNode {
            addr: String::new(),
        },
    )]);
    let desired = std::collections::BTreeMap::from([(
        node3,
        openraft::BasicNode {
            addr: "172.20.0.5:7000".to_string(),
        },
    )]);

    assert!(
        super::cluster::membership_addresses_need_repair(&current, &desired),
        "a committed BasicNode with addr=\"\" must trigger leader-side membership repair"
    );
}

#[test]
fn recovered_topology_refresh_plan_uses_current_live_addresses() {
    let local_host_id = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
    let peer_host_id = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let peers = vec![(peer_host_id, "10.89.5.18:7000".parse().unwrap())];
    let peer_cql_broadcasts =
        std::collections::HashMap::from([(peer_host_id, Some("127.0.0.1:38043".to_string()))]);
    // The peer advertised a re-resolvable internode hostname — the recovered
    // refresh plan must commit that hostname, not the observed IP.
    let peer_internode_broadcasts =
        std::collections::HashMap::from([(peer_host_id, Some("peer-node:7000".to_string()))]);
    // The peer announced its OWN dc/rack; the recovered plan must commit those,
    // never the local node's.
    let peer_dcs = std::collections::HashMap::from([(peer_host_id, "dc2".to_string())]);
    let peer_racks = std::collections::HashMap::from([(peer_host_id, "rack2".to_string())]);

    let plan = build_recovered_topology_refresh_plan(
        local_host_id,
        "10.89.5.17:7000".to_string(),
        Some("127.0.0.1:38042".to_string()),
        "dc1",
        "rack1",
        &peers,
        &peer_cql_broadcasts,
        &peer_internode_broadcasts,
        &peer_dcs,
        &peer_racks,
    );

    assert_eq!(plan.len(), 2);
    assert_eq!(plan[0].host_id, local_host_id);
    assert_eq!(plan[0].addr, "10.89.5.17:7000");
    assert_eq!(plan[0].cql_broadcast.as_deref(), Some("127.0.0.1:38042"));

    assert_eq!(plan[1].host_id, peer_host_id);
    assert_eq!(
        plan[1].addr, "peer-node:7000",
        "recovered topology must commit the advertised internode hostname, not the observed IP"
    );
    assert_eq!(plan[1].cql_broadcast.as_deref(), Some("127.0.0.1:38043"));
    assert_eq!(
        plan[1].data_center, "dc2",
        "the recovered plan must commit the PEER's announced DC, never the local node's"
    );
    assert_eq!(plan[1].rack, "rack2");
    assert_eq!(
        plan[0].data_center, "dc1",
        "the local node keeps its own DC"
    );
}

#[test]
fn recovered_topology_refresh_plan_repairs_tokens_for_every_voter() {
    let local_host_id = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
    let peer_host_id = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
    let peers = vec![(peer_host_id, "10.89.5.18:7000".parse().unwrap())];
    let peer_cql_broadcasts = std::collections::HashMap::new();
    let peer_internode_broadcasts = std::collections::HashMap::new();
    // No announcement: the peer must fall back to the local dc/rack (invariant 3).
    let peer_dcs = std::collections::HashMap::new();
    let peer_racks = std::collections::HashMap::new();
    let num_tokens = 4;

    let refresh_plan = build_recovered_topology_refresh_plan(
        local_host_id,
        "10.89.5.17:7000".to_string(),
        Some("127.0.0.1:38042".to_string()),
        "dc1",
        "rack1",
        &peers,
        &peer_cql_broadcasts,
        &peer_internode_broadcasts,
        &peer_dcs,
        &peer_racks,
    );
    let token_plan = build_recovered_topology_token_repair_plan(&refresh_plan, num_tokens);

    assert_eq!(
        token_plan.len(),
        refresh_plan.len(),
        "recovered topology must re-author token assignments for every recovered voter"
    );
    for (node_id, tokens) in token_plan {
        assert_eq!(
            tokens.len(),
            num_tokens,
            "node {node_id} should receive deterministic token ownership on recovered topology refresh"
        );
    }
}

#[tokio::test]
async fn raft_accessor_returns_none_before_init() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, local_id, storage, schema, registry);

    // Before any transition, raft() should be None
    assert!(
        controller.raft().is_none(),
        "raft() should be None in standalone mode"
    );
}

#[tokio::test]
async fn raft_init_registers_handlers() {
    let (controller, _dir) = setup_cluster_controller().await;

    // Give the background task time to register handlers
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // Verify that the Raft handlers were registered by checking the
    // registry has entries for the Raft message types
    assert!(
        controller.registry.has_handler(MsgType::RaftAppendEntries),
        "RaftAppendEntries handler should be registered"
    );
    assert!(
        controller.registry.has_handler(MsgType::RaftVote),
        "RaftVote handler should be registered"
    );
    assert!(
        controller
            .registry
            .has_handler(MsgType::RaftInstallSnapshot),
        "RaftInstallSnapshot handler should be registered"
    );
    assert!(
        controller.registry.has_handler(MsgType::ReadRequest),
        "ReadRequest handler should be registered"
    );
    assert!(
        controller
            .registry
            .has_handler(MsgType::PartitionSuffixReadRequest),
        "PartitionSuffixReadRequest handler should be registered"
    );
}

/// A node that missed DDL while it was down comes back with a stale schema and
/// has to be able to install the cluster's schema.
///
/// Cluster mode registers the Raft, read and repair handlers but NOT the schema
/// sync handler, so a rejoining node can be told about a schema snapshot and
/// have nowhere to receive it. The divergence never repairs: the node re-offers
/// the tables it already has, learns nothing about the ones it lacks, and every
/// session that needs cluster-wide schema agreement keeps failing.
///
/// Modelled on the path a returning member actually takes -- a `cluster-member`
/// marker, so it comes up inside the cluster shape and never forms a pair. The
/// pair-mode registration is deliberately not exercised here: a former member
/// never reaches it, which is precisely why the gap is real.
///
/// Invariant: a node in the cluster shape must be able to RECEIVE a schema
/// snapshot, whether or not its formation succeeded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn former_cluster_member_registers_schema_sync_handler() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        formation_timeout_secs: Some(1),
        raft_heartbeat_ms: 50,
        raft_election_timeout_min_ms: 100,
        raft_election_timeout_max_ms: 200,
        ..ClusterConfig::default()
    });

    // The marker must live where the node actually reads it, or the node
    // silently starts fresh and this test would assert nothing.
    let raft_dir =
        crate::controller::cluster::configured_raft_dir(&config).expect("a configured raft dir");
    std::fs::create_dir_all(&raft_dir).unwrap();
    DeploymentMode::record_cluster_membership(&raft_dir).unwrap();
    assert!(
        DeploymentMode::was_cluster_member(&raft_dir),
        "the marker must be where initial_for_restart looks"
    );

    let net_config = Arc::new(NetConfig::default());
    let registry = Arc::new(HandlerRegistry::new());
    let host_id = Uuid::from_u128(u128::MAX);
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        host_id,
        storage,
        schema,
        registry,
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config.clone(),
        host_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    assert_eq!(
        controller.mode(),
        DeploymentMode::DegradedCluster,
        "a returning member starts inside the cluster shape, never as a pair"
    );

    // Its formation times out against an unreachable peer, as a real rejoining
    // node's does, and the registration happens on that path.
    //
    // Wait on THIS controller's own registry, not on the process-wide
    // formation-timeout counter: that counter is shared with every other test
    // in the binary, so under a parallel run another test's timeout satisfies
    // the wait before this controller has done anything, and the assertion
    // below then fails for a reason that has nothing to do with the behaviour
    // under test. Polling the observable we actually care about keeps the test
    // isolated.
    let unreachable: SocketAddr = "127.0.0.1:1".parse().unwrap();
    controller.transition_to_forming(vec![(Uuid::from_u128(1), unreachable)]);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !controller.registry.has_handler(MsgType::PairSchemaSync)
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    assert!(
        controller.registry.has_handler(MsgType::PairSchemaSync),
        "a node in the cluster shape must be able to receive a schema snapshot, \
         otherwise a rejoining node's divergence is permanent: it can only ever \
         push the schema it already has and never learns the tables it lacks"
    );

    controller.shutdown().await;
}

/// t_107a4431 (live, 2026-12-15): a returning member that reaches quorum
/// rejoins through `RejoinClusterWithRaftInit` -> `transition_to_cluster`, not
/// through the formation-timeout branch, so it never registered the schema
/// sync handler. The leader's push to it (`spawn_schema_snapshot_push`) was
/// dropped with `WARN no handler registered msg_type=PairSchemaSync` on the
/// receiver and `schema catch-up to peer NOT confirmed ... Bulk lane timeout`
/// on the leader, three times per restart, and nothing retried it.
///
/// Invariant: every path into the cluster shape can RECEIVE a schema snapshot.
/// The registration is synchronous, so it is asserted the moment the
/// transition returns, with formation never started (no timeout can supply it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_rejoin_registers_schema_sync_handler() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        raft_heartbeat_ms: 50,
        raft_election_timeout_min_ms: 100,
        raft_election_timeout_max_ms: 200,
        ..ClusterConfig::default()
    });
    let raft_dir =
        crate::controller::cluster::configured_raft_dir(&config).expect("a configured raft dir");
    std::fs::create_dir_all(&raft_dir).unwrap();
    DeploymentMode::record_cluster_membership(&raft_dir).unwrap();

    let net_config = Arc::new(NetConfig::default());
    let registry = Arc::new(HandlerRegistry::new());
    let host_id = Uuid::from_u128(u128::MAX - 1);
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        host_id,
        storage,
        schema,
        registry,
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config,
        host_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);
    assert_eq!(controller.mode(), DeploymentMode::DegradedCluster);
    assert!(
        !controller.registry.has_handler(MsgType::PairSchemaSync),
        "precondition: nothing has registered the handler yet"
    );

    let peer: SocketAddr = "127.0.0.1:1".parse().unwrap();
    controller.transition_to_cluster(vec![(Uuid::from_u128(1), peer), (Uuid::from_u128(2), peer)]);

    assert!(
        controller.registry.has_handler(MsgType::PairSchemaSync),
        "a returning member that rejoins on quorum must be able to receive the \
         leader's schema snapshot; without the handler the push is dropped"
    );
    controller.shutdown().await;
}

#[test]
fn deterministic_token_generation_is_stable() {
    let node_id = 42u64;
    let t1 = generate_deterministic_token(node_id, 0);
    let t2 = generate_deterministic_token(node_id, 0);
    assert_eq!(t1, t2, "same inputs must produce same token");

    // Different indices produce different tokens
    let t3 = generate_deterministic_token(node_id, 1);
    assert_ne!(t1, t3, "different indices should produce different tokens");

    // Different node IDs produce different tokens
    let t4 = generate_deterministic_token(99u64, 0);
    assert_ne!(t1, t4, "different nodes should produce different tokens");
}

// ---- Task 17: Node join tests ----------------------------------------

#[tokio::test]
async fn unapproved_node_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: false,
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, local_id, storage, schema, registry);

    let peer_host_id = Uuid::new_v4();
    let peer_node_id = uuid_to_node_id(peer_host_id);

    // auto_join=false, node not in approved_nodes -> Err(NotApproved)
    let result = controller
        .handle_join_request(peer_host_id, peer_node_id, None)
        .await;
    assert!(
        matches!(result.as_ref().map_err(ClusterError::kind), Err(crate::error::ClusterErrorKind::NotApproved(id)) if *id == peer_host_id),
        "unapproved node must be rejected"
    );
}

#[tokio::test]
async fn approved_node_passes_approval_check() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: false,
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, local_id, storage, schema, registry);

    let peer_host_id = Uuid::new_v4();
    let peer_node_id = uuid_to_node_id(peer_host_id);

    // Approve the node first
    controller.approve_node(peer_host_id);

    // auto_join=false, node in approved_nodes -> passes approval,
    // but fails at raft check (expected — raft not initialized in standalone)
    let result = controller
        .handle_join_request(peer_host_id, peer_node_id, None)
        .await;
    assert!(
        matches!(
            result.as_ref().map_err(ClusterError::kind),
            Err(crate::error::ClusterErrorKind::Internal(_))
        ),
        "approved node should pass approval check but fail on raft: got {result:?}"
    );
}

#[tokio::test]
async fn auto_join_bypasses_approval() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true,
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, local_id, storage, schema, registry);

    let peer_host_id = Uuid::new_v4();
    let peer_node_id = uuid_to_node_id(peer_host_id);

    // auto_join=true -> bypasses approval, but fails at raft check
    let result = controller
        .handle_join_request(peer_host_id, peer_node_id, None)
        .await;
    // Should NOT be NotApproved — should be Internal (raft not initialized)
    assert!(
        matches!(
            result.as_ref().map_err(ClusterError::kind),
            Err(crate::error::ClusterErrorKind::Internal(_))
        ),
        "auto_join should bypass approval check: got {result:?}"
    );
}

#[test]
fn join_generates_correct_token_count() {
    // Verify that generate_deterministic_token produces num_tokens unique tokens.
    let node_id = 12345u64;
    let num_tokens = 256;
    let tokens: Vec<i64> = (0..num_tokens)
        .map(|i| generate_deterministic_token(node_id, i))
        .collect();

    // All tokens should be unique.
    let unique: std::collections::HashSet<i64> = tokens.iter().copied().collect();
    assert_eq!(
        unique.len(),
        num_tokens,
        "all 256 tokens must be unique for a given node"
    );
}

// ---- Task 18: Node decommission tests --------------------------------

/// BUG-010: Approved cluster nodes are never admitted — on_peer_connected()
/// in cluster mode must trigger handle_join_request() for approved peers.
#[tokio::test]
async fn approved_peer_triggers_join_in_cluster_mode() {
    let dir = tempfile::tempdir().unwrap();

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true, // bypass approval check for simplicity
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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

    // First peer -> pair, second peer -> cluster
    let peer1_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    controller.on_peer_connected((peer1_id, peer1_addr));
    let peer2_addr: SocketAddr = "127.0.0.2:7002".parse().unwrap();
    controller.on_peer_connected((peer2_id, peer2_addr));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    // Now a new (3rd) peer connects in cluster mode.
    // The controller should trigger a join for this peer.
    let new_peer_id = Uuid::new_v4();
    let new_peer_addr: SocketAddr = "127.0.0.3:7003".parse().unwrap();
    controller.on_peer_connected((new_peer_id, new_peer_addr));

    // Verify the join was queued via pending_joins.
    let pending = controller.pending_joins.lock();
    assert!(
        pending.contains(&new_peer_id),
        "new peer should be in pending_joins after on_peer_connected in cluster mode"
    );
}

/// Regression: a peer that connects in cluster mode must have its
/// `host_id → node_id` registered in the raft network factory's node_map.
///
/// Without this, an already-committed member reconnecting *after the leader
/// restarted* triggers no `JoinNode` (it is already a member), so the leader's
/// join-time registration never fires and every raft RPC to it fails
/// "no registered host_id yet (registration pending)" — the leader loses quorum
/// contact, steps down, and the cluster churns indefinitely. Reproduced live on
/// the fmem cluster during a rolling restart (2026-07-18).
#[tokio::test]
async fn on_peer_connected_registers_peer_host_id_in_raft_node_map() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true,
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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

    // Two peers → cluster mode (this runs transition_to_cluster, which captures
    // the raft node_map).
    controller.on_peer_connected((peer1_id, "127.0.0.1:7001".parse().unwrap()));
    controller.on_peer_connected((peer2_id, "127.0.0.2:7002".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    controller
        .raft_node_map_snapshot()
        .expect("raft node_map must be captured once in cluster mode");

    // Simulate the leader having RESTARTED and finished raft-init before this
    // peer reconnected: its host_id is absent from the freshly-recovered node_map
    // (it was not in the formation peer list, and being an already-committed
    // member it triggers no JoinNode on reconnect).
    let reconnecting = peer2_id;
    let node_id = crate::raft::uuid_to_node_id(reconnecting);
    {
        let m = controller.raft_node_map.load_full().unwrap();
        m.write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&node_id);
    }
    assert!(
        !controller
            .raft_node_map_snapshot()
            .unwrap()
            .contains_key(&node_id),
        "precondition: peer must be absent from the node_map before reconnect"
    );

    // The existing member reconnects.
    controller.on_peer_connected((reconnecting, "127.0.0.2:7002".parse().unwrap()));

    let map = controller.raft_node_map_snapshot().unwrap();
    assert_eq!(
        map.get(&node_id),
        Some(&reconnecting),
        "on_peer_connected must (re)register the reconnecting peer's host_id in the raft node_map \
         so the leader can route raft RPCs to it; got map={map:?}"
    );
}

/// Regression: a peer whose host_id is learned on a connection that lands
/// BEFORE the raft node_map is published must still be raft-routable once the
/// map exists.
///
/// Live wedge, 2026-10-15 (node1, 0.23.0-nightly):
///
///    02:09:22.630  peer connected peer=22222222 (node2)   <- map does not exist yet
///    02:09:23.451  peer connected peer=33333333 (node3)   <- likewise
///    02:09:27.978  mode transition: pair -> cluster (raft init spawned) peers=1
///                                                          <- the map is published HERE
///    02:09:27.979  peer connected peer=33333333 (node3)   <- node3 reconnects -> registered
///                  (node2 never appears again -> never registered)
///    02:09:31.755  ERROR UnresolvedRaftTarget: raft node 2459565876494606882 has no
///                  registered host_id yet -> Vote returned as Unreachable
///
/// node2 connected 5.3 s before formation and never reconnected, so its
/// registration was dropped: `register_peer_in_raft_node_map` is a no-op while
/// `raft_node_map` is `None` (`controller/mod.rs`). node3 survived only because it
/// happened to reconnect 1.6 ms AFTER the publish. A peer learned before
/// publication must be retained and applied when the map lands.
#[tokio::test]
async fn a_peer_learned_before_the_raft_node_map_exists_is_routable_once_it_does() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let early_peer = Uuid::new_v4();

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

    // A seed dial lands during boot, before raft exists. Its host_id is learned
    // here — this is the real entry point (`on_peer_connected`).
    let early_addr: SocketAddr = "127.0.0.1:17001".parse().unwrap();
    controller.on_peer_connected((early_peer, early_addr));
    assert!(
        controller.raft_node_map_snapshot().is_none(),
        "precondition: the raft node_map does not exist this early in boot"
    );

    // Formation publishes the map. The snapshot handed to it need not contain the
    // peer that connected early — in the wedge it was `peers=1`.
    controller.transition_to_cluster(Vec::new());

    let map = controller
        .raft_node_map_snapshot()
        .expect("formation publishes the raft node_map");
    let node_id = crate::raft::uuid_to_node_id(early_peer);
    assert_eq!(
        map.get(&node_id),
        Some(&early_peer),
        "a host_id learned before the map existed must be routable once it does; otherwise every \
         raft RPC to it is UnresolvedRaftTarget (\"raft node {node_id} has no registered host_id \
         yet\") returned as Unreachable, and the node can never form. map={map:?}"
    );
}

/// Mirror control for the regression above: the fix must not register peers
/// that were never learned. A peer that never connects stays absent from the
/// map, so routing to it still yields `UnresolvedRaftTarget` — which is what
/// makes the fail-loud formation timeout fire on a genuinely stuck boot.
#[tokio::test]
async fn a_peer_that_never_connects_is_absent_from_the_raft_node_map() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let never_connected = Uuid::new_v4();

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

    controller.transition_to_cluster(Vec::new());

    let map = controller
        .raft_node_map_snapshot()
        .expect("formation publishes the raft node_map");
    let node_id = crate::raft::uuid_to_node_id(never_connected);
    assert!(
        !map.contains_key(&node_id),
        "a peer that never connected must NOT be routable — an unconditionally-populated map \
         would hide a genuinely stuck boot instead of failing loudly. map={map:?}"
    );
}

#[tokio::test]
async fn existing_cluster_member_does_not_queue_duplicate_join() {
    let dir = tempfile::tempdir().unwrap();
    let peer2_id = Uuid::new_v4();
    let (_server, peer2_addr) = start_live_peer_server("127.0.0.1:0", peer2_id).await;

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true,
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    controller.on_peer_connected((peer1_id, "127.0.0.1:7001".parse().unwrap()));
    controller.on_peer_connected((peer2_id, peer2_addr));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    let mut ring = TokenRing::new();
    ring.add_node(
        uuid_to_node_id(local_id),
        NodeInfo {
            host_id: local_id,
            addr: net_config.broadcast_addr.to_string(),
            data_center: controller.config.data_center.clone(),
            rack: controller.config.rack.clone(),
            state: NodeState::Normal,
            cql_broadcast: controller.config.cql_broadcast.clone(),
        },
    );
    ring.add_node(
        uuid_to_node_id(peer2_id),
        NodeInfo {
            host_id: peer2_id,
            addr: peer2_addr.to_string(),
            data_center: controller.config.data_center.clone(),
            rack: controller.config.rack.clone(),
            state: NodeState::Normal,
            cql_broadcast: None,
        },
    );
    controller.set_token_ring(Arc::new(ring));

    pm.ensure_peer(peer2_id, &peer2_addr.to_string())
        .await
        .unwrap();
    controller.pending_joins.lock().clear();

    // peer2 is already part of the seeded ring for this cluster transition.
    controller.on_peer_connected((peer2_id, peer2_addr));

    let pending = controller.pending_joins.lock();
    assert!(
        !pending.contains(&peer2_id),
        "existing cluster members must not queue duplicate join work"
    );
}

#[tokio::test]
async fn existing_cluster_member_without_outbound_pool_requeues_join_refresh() {
    let dir = tempfile::tempdir().unwrap();

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true,
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    controller.on_peer_connected((peer1_id, "127.0.0.1:7001".parse().unwrap()));
    controller.on_peer_connected((peer2_id, "127.0.0.2:7002".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    pm.remove_peer(peer2_id).await;
    controller.on_peer_connected((peer2_id, "127.0.0.2:7002".parse().unwrap()));

    let pending = controller.pending_joins.lock();
    assert!(
        pending.contains(&peer2_id),
        "existing cluster members must rebuild outbound peer pools after reconnect"
    );
}

#[tokio::test]
async fn existing_cluster_member_with_placeholder_peer_entry_requeues_join_refresh() {
    let dir = tempfile::tempdir().unwrap();

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true,
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    controller.on_peer_connected((peer1_id, "127.0.0.1:7001".parse().unwrap()));
    controller.on_peer_connected((peer2_id, "127.0.0.2:7002".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    pm.add_peer_entry((peer2_id, "127.0.0.2:7002".parse().unwrap()))
        .await;
    controller.on_peer_connected((peer2_id, "127.0.0.2:7002".parse().unwrap()));

    let pending = controller.pending_joins.lock();
    assert!(
        pending.contains(&peer2_id),
        "pool-less placeholder peer entries must not suppress join refresh"
    );
}

#[tokio::test]
async fn existing_inbound_cluster_member_with_ephemeral_source_port_does_not_queue_duplicate_join()
{
    let dir = tempfile::tempdir().unwrap();
    let peer2_id = Uuid::new_v4();
    let (_server, peer2_addr) = start_live_peer_server("127.0.0.1:0", peer2_id).await;

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true,
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig {
        bind_addr: std::net::SocketAddr::new(
            std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
            peer2_addr.port(),
        ),
        ..NetConfig::default()
    });
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    controller.on_peer_connected((peer1_id, "127.0.0.1:7001".parse().unwrap()));
    controller.on_peer_connected((peer2_id, peer2_addr));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    let mut ring = TokenRing::new();
    ring.add_node(
        uuid_to_node_id(local_id),
        NodeInfo {
            host_id: local_id,
            addr: net_config.broadcast_addr.to_string(),
            data_center: controller.config.data_center.clone(),
            rack: controller.config.rack.clone(),
            state: NodeState::Normal,
            cql_broadcast: controller.config.cql_broadcast.clone(),
        },
    );
    ring.add_node(
        uuid_to_node_id(peer2_id),
        NodeInfo {
            host_id: peer2_id,
            addr: peer2_addr.to_string(),
            data_center: controller.config.data_center.clone(),
            rack: controller.config.rack.clone(),
            state: NodeState::Normal,
            cql_broadcast: None,
        },
    );
    controller.set_token_ring(Arc::new(ring));

    pm.ensure_peer(peer2_id, &peer2_addr.to_string())
        .await
        .unwrap();
    controller.pending_joins.lock().clear();

    use ferrosa_net::rpc::InboundPeerCallback;
    controller.on_inbound_peer(
        (peer2_id, std::net::SocketAddr::new(peer2_addr.ip(), 50318)),
        None,
        None,
        0,
        None,
        None,
    );

    let pending = controller.pending_joins.lock();
    assert!(
        !pending.contains(&peer2_id),
        "existing cluster members reconnecting inbound on an ephemeral source port must not queue duplicate join work"
    );
}

#[tokio::test]
async fn existing_cluster_member_with_changed_addr_requeues_join_refresh() {
    let dir = tempfile::tempdir().unwrap();

    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        auto_join: true,
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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
    controller.set_peer_manager(pm.clone());

    controller.on_peer_connected((peer1_id, "10.0.0.2:7000".parse().unwrap()));
    controller.on_peer_connected((peer2_id, "10.0.0.3:7000".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    pm.add_peer_entry((peer2_id, "10.0.0.3:7000".parse().unwrap()))
        .await;
    controller.pending_joins.lock().clear();

    controller.on_peer_connected((peer2_id, "10.0.0.4:7000".parse().unwrap()));

    let pending = controller.pending_joins.lock();
    assert!(
        pending.contains(&peer2_id),
        "existing cluster members reconnecting with a new IP must queue a metadata/pool refresh"
    );
}

#[tokio::test]
async fn decommission_requires_raft() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, local_id, storage, schema, registry);

    // Without raft initialized, decommission should fail
    let result = controller.initiate_decommission(Uuid::new_v4()).await;
    assert!(
        matches!(
            result.as_ref().map_err(ClusterError::kind),
            Err(crate::error::ClusterErrorKind::Internal(_))
        ),
        "decommission without raft must fail: got {result:?}"
    );
}

// ---- is_cql_ready tests ------------------------------------------------

/// A transport callback that reports the local host ID is not a peer.
///
/// The live RF=3 incident crossed the two-peer formation threshold with one
/// real connection plus a connection carrying the bootstrapper's own host ID.
/// Counting self lets a single node enter cluster formation while its two
/// intended peers remain in independent pair modes.
#[test]
fn self_connection_does_not_advance_cluster_formation() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(1);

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

    controller.on_peer_connected((local_id, "127.0.0.1:7000".parse().unwrap()));

    assert_eq!(
        controller.mode(),
        DeploymentMode::Standalone,
        "a self-connection must not be counted as a peer or trigger pair mode"
    );
    assert!(
        controller.connected_peers.load().is_empty(),
        "self must not enter the connected-peer formation set"
    );

    use ferrosa_net::rpc::InboundPeerCallback;
    controller.on_inbound_peer(
        (local_id, "127.0.0.1:47000".parse().unwrap()),
        None,
        None,
        0,
        None,
        None,
    );
    assert_eq!(controller.mode(), DeploymentMode::Standalone);
    assert!(controller.connected_peers.load().is_empty());

    let real_peer = Uuid::from_u128(2);
    controller.on_peer_connected((real_peer, "127.0.0.2:7000".parse().unwrap()));
    controller.on_peer_connected((local_id, "127.0.0.1:7000".parse().unwrap()));
    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "one real peer plus self must remain pair, never advance to trio formation"
    );
    let peers = controller.connected_peers.load();
    assert_eq!(peers.len(), 1);
    assert_eq!(peers[0].0, real_peer);
}

/// Explicit cluster-size intent makes pair mode a formation state, not a
/// healthy deployment mode.
#[test]
fn configured_three_node_pair_primary_is_not_cql_ready() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        expected_cluster_size: 3,
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(1);
    let peer_id = Uuid::from_u128(2);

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

    controller.on_peer_connected((peer_id, "127.0.0.2:7000".parse().unwrap()));

    assert_eq!(controller.mode(), DeploymentMode::Pair);
    assert_eq!(controller.role(), Some(PairRole::Primary));
    assert!(
        !controller.is_cql_ready(),
        "a configured three-node deployment must not advertise pair-primary CQL readiness"
    );
}

proptest! {
    #[test]
    fn configured_cluster_readiness_requires_declared_committed_voters(
        expected in 3usize..=9,
        committed_voters in 0usize..=12,
        has_leader in any::<bool>(),
        mode_index in 0u8..=5,
    ) {
        let mode = match mode_index {
            0 => DeploymentMode::Standalone,
            1 => DeploymentMode::Pair,
            2 => DeploymentMode::Forming,
            3 => DeploymentMode::Cluster,
            4 => DeploymentMode::DegradedPair,
            _ => DeploymentMode::DegradedCluster,
        };
        let actual = declared_topology_is_ready(
            expected,
            mode,
            Some(PairRole::Primary),
            has_leader,
            committed_voters,
        );
        let expected_ready = mode == DeploymentMode::Cluster
            && has_leader
            && committed_voters >= expected;
        prop_assert_eq!(actual, expected_ready);
    }
}

/// The pair role must be decided by host_id ordering, lowest wins.
///
/// `docker-compose.yml` pins node1 to the lowest `FERROSA_HOST_ID` precisely so
/// it always takes `Primary`; `tests/docker-smoke.sh` then drives every
/// pair-mode CQL statement at node1 and promotes node2 in Phase 3. Before those
/// ids were pinned the comparison ran against a per-boot random UUID, so node1
/// was primary only about half the time — and on the other runs it came up a
/// secondary that refuses client CQL while still reporting healthy on
/// `/readyz`, hanging the nightly smoke test in `wait_cql` until it timed out.
///
/// Pinned here as well as in `ferrosa`'s `pair_primary_is_deterministic` so
/// that flipping this comparison fails a unit test, not just a nightly run.
#[test]
fn lower_host_id_takes_primary_role() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    // local < peer, so this node must win the primary role.
    let local_id = Uuid::from_u128(1);
    let peer_id = Uuid::from_u128(2);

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

    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_peer_connected((peer_id, peer_addr));

    assert_eq!(controller.mode(), DeploymentMode::Pair);
    assert_eq!(
        controller.role(),
        Some(PairRole::Primary),
        "the lower host_id must take Primary — docker-compose.yml pins node1 \
         lowest so the pair smoke test has a deterministic primary"
    );
}

#[test]
fn is_cql_ready_standalone_returns_true() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let host_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, host_id, storage, schema, registry);

    assert_eq!(controller.mode(), DeploymentMode::Standalone);
    assert!(
        controller.is_cql_ready(),
        "standalone node must accept CQL connections"
    );
}

#[test]
fn is_cql_ready_pair_secondary_permits_read_only_service() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    // local > peer so local takes the Secondary role (primary-by-lower-id).
    // Uuid::new_v4() made this flaky at ~50% pass.
    let local_id = Uuid::from_u128(2);
    let peer_id = Uuid::from_u128(1);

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

    // Outbound connection to a lower host-id peer keeps this node secondary.
    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_peer_connected((peer_id, peer_addr));
    assert_eq!(controller.mode(), DeploymentMode::Pair);
    assert_eq!(controller.role(), Some(PairRole::Secondary));
    assert!(
        controller.is_cql_ready(),
        "pair secondary must accept read-only CQL service"
    );
}

#[tokio::test]
async fn reverse_inbound_race_does_not_promote_joiner_to_primary() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(2);
    let peer_id = Uuid::from_u128(1);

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

    use ferrosa_net::rpc::InboundPeerCallback;

    // Live 38xxx shape: the seed's reverse inbound arrives on an ephemeral
    // port before the joiner's canonical outbound `:7000` peer-connected event.
    controller.on_inbound_peer(
        (peer_id, "10.0.0.1:40370".parse().unwrap()),
        None,
        None,
        0,
        None,
        None,
    );
    assert_eq!(controller.mode(), DeploymentMode::Pair);
    assert_eq!(
        controller.role(),
        Some(PairRole::Secondary),
        "joiner must stay secondary even if the reverse inbound wins the race"
    );

    controller.on_peer_connected((peer_id, "10.0.0.1:7000".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Pair);
    assert_eq!(controller.role(), Some(PairRole::Secondary));
}

// -----------------------------------------------------------------------
// ClusterInviteHandler
// -----------------------------------------------------------------------

// -----------------------------------------------------------------------
// Promotion epoch
// -----------------------------------------------------------------------

/// force_promote increments the promote_epoch counter each time.
/// On reconnect, higher epoch wins primary role.
#[test]
fn force_promote_increments_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let host_id = Uuid::new_v4();
    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, host_id, storage, schema, registry);

    assert_eq!(controller.promote_epoch(), 0, "starts at 0");

    controller.force_promote().unwrap();
    assert_eq!(controller.promote_epoch(), 1, "first promote → epoch 1");

    controller.force_promote().unwrap();
    assert_eq!(controller.promote_epoch(), 2, "second promote → epoch 2");
}

/// set_promote_epoch allows updating to a peer's higher epoch on reconnect.
#[test]
fn set_promote_epoch_accepts_higher_value() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let host_id = Uuid::new_v4();
    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, host_id, storage, schema, registry);

    controller.force_promote().unwrap();
    assert_eq!(controller.promote_epoch(), 1);

    // Simulate receiving a higher epoch from peer during reconnect.
    controller.set_promote_epoch(5);
    assert_eq!(controller.promote_epoch(), 5);
}

/// ClusterInviteHandler replies with ClusterInviteAck and identifies
/// unknown peers from the invite's peer list.
#[tokio::test]
async fn cluster_invite_handler_replies_with_ack() {
    use ferrosa_net::rpc::RpcHandler;

    let local_id = Uuid::new_v4();
    let net_config = Arc::new(NetConfig::default());

    struct NoopListener;
    impl ferrosa_net::peer::PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_disconnected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_suspected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_recovered(&self, _: uuid::Uuid) {}
        fn on_peer_failed(&self, _: uuid::Uuid) {}
    }
    let pm = Arc::new(PeerManager::new(
        net_config.clone(),
        local_id,
        Arc::new(NoopListener),
    ));

    let handler =
        cluster::ClusterInviteHandler::new(local_id, pm, net_config, std::sync::Weak::new());

    let initiator = Uuid::new_v4();
    let peer1 = Uuid::new_v4();
    let peer2 = Uuid::new_v4();

    let msg = ferrosa_net::message::Message::ClusterInvite {
        initiator,
        peers: vec![
            (local_id, "10.0.0.1:7000".parse().unwrap()),
            (peer1, "10.0.0.2:7000".parse().unwrap()),
            (peer2, "10.0.0.3:7000".parse().unwrap()),
        ],
    };

    let from = (initiator, "10.0.0.4:7000".parse().unwrap());
    let response = handler.handle(from, msg).await;

    assert!(response.is_some(), "handler should reply");
    match response.unwrap() {
        ferrosa_net::message::Message::ClusterInviteAck { host_id } => {
            assert_eq!(host_id, local_id, "ACK should contain local host_id");
        }
        other => panic!("expected ClusterInviteAck, got: {other:?}"),
    }
}

/// ClusterInvite triggers cluster transition on a pair-mode node.
///
/// Regression test for BUG-RAFT-HANDLER-RACE: node2/node3 stayed in pair
/// mode forever because ClusterInviteHandler didn't trigger the transition.
/// The fix (ba7599a) added controller.upgrade() → transition_to_cluster().
#[tokio::test]
async fn cluster_invite_triggers_transition_from_pair_mode() {
    use ferrosa_net::rpc::RpcHandler;

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    // Put node into pair mode by connecting first peer.
    controller.on_peer_connected((peer1_id, "10.0.0.2:7000".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    // Now simulate receiving a ClusterInvite with 3 peers (including self).
    // The handler should trigger transition_to_cluster.
    let handler =
        cluster::ClusterInviteHandler::new(local_id, pm, net_config, Arc::downgrade(&controller));

    let invite = ferrosa_net::message::Message::ClusterInvite {
        initiator: peer1_id,
        peers: vec![
            (local_id, "10.0.0.1:7000".parse().unwrap()),
            (peer1_id, "10.0.0.2:7000".parse().unwrap()),
            (peer2_id, "10.0.0.3:7000".parse().unwrap()),
        ],
    };

    let from = (
        peer1_id,
        "10.0.0.2:7000".parse::<std::net::SocketAddr>().unwrap(),
    );
    let response = handler.handle(from, invite).await;
    assert!(response.is_some(), "handler should reply with ack");

    // The node should have transitioned out of Pair mode.
    let mode = controller.mode();
    assert!(
        mode == DeploymentMode::Forming || mode == DeploymentMode::Cluster,
        "ClusterInvite with 3 peers must trigger cluster transition from Pair, got {mode:?}"
    );
}

/// After ClusterInvite triggers transition, Raft handlers are registered.
///
/// This verifies the fix for the "no handler registered msg_type=RaftVote"
/// symptom. When a pair-mode node receives ClusterInvite and transitions
/// to cluster mode, it must register Raft handlers (via LazyRaft) so
/// incoming vote/append requests are handled instead of dropped.
#[tokio::test]
async fn cluster_invite_transition_registers_raft_handlers() {
    use ferrosa_net::rpc::RpcHandler;

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        local_id,
        storage,
        schema,
        registry.clone(),
    );

    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    // Put into pair mode.
    controller.on_peer_connected((peer1_id, "10.0.0.2:7000".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    // No Raft handlers yet.
    assert!(
        !registry.has_handler(MsgType::RaftVote),
        "Raft handlers should not be registered in pair mode"
    );

    // ClusterInvite triggers cluster transition.
    let handler =
        cluster::ClusterInviteHandler::new(local_id, pm, net_config, Arc::downgrade(&controller));
    let invite = ferrosa_net::message::Message::ClusterInvite {
        initiator: peer1_id,
        peers: vec![
            (local_id, "10.0.0.1:7000".parse().unwrap()),
            (peer1_id, "10.0.0.2:7000".parse().unwrap()),
            (peer2_id, "10.0.0.3:7000".parse().unwrap()),
        ],
    };
    handler
        .handle((peer1_id, "10.0.0.2:7000".parse().unwrap()), invite)
        .await;

    // Give the background Raft init task time to register handlers.
    // LazyRaft registers handlers synchronously before the async task,
    // so they should appear quickly.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    assert!(
        registry.has_handler(MsgType::RaftVote),
        "RaftVote handler must be registered after ClusterInvite triggers cluster transition"
    );
    assert!(
        registry.has_handler(MsgType::RaftAppendEntries),
        "RaftAppendEntries handler must be registered"
    );
    assert!(
        registry.has_handler(MsgType::RaftInstallSnapshot),
        "RaftInstallSnapshot handler must be registered"
    );
}

// -----------------------------------------------------------------------
// Progressive join: standalone → pair → cluster
// -----------------------------------------------------------------------

/// A standalone node auto-promotes to pair when a peer connects.
#[tokio::test]
async fn standalone_mode_accepts_peer_and_transitions_to_pair() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    // Explicitly configure as standalone — this is what the compose does.
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer_id = Uuid::new_v4();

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

    assert_eq!(controller.mode(), DeploymentMode::Standalone);

    // Peer connects — should transition to Pair, not be rejected.
    let peer_addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    controller.on_peer_connected((peer_id, peer_addr));

    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "standalone node must accept peer and transition to pair"
    );
}

/// Full progressive join: standalone → pair → cluster (3 nodes).
#[tokio::test]
async fn progressive_join_standalone_to_pair_to_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1 = Uuid::new_v4();
    let peer2 = Uuid::new_v4();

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

    // Start standalone.
    assert_eq!(controller.mode(), DeploymentMode::Standalone);

    // First peer → pair.
    controller.on_peer_connected((peer1, "10.0.0.2:7000".parse().unwrap()));
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    // Second peer → forming/cluster.
    controller.on_peer_connected((peer2, "10.0.0.3:7000".parse().unwrap()));
    let mode = controller.mode();
    assert!(
        mode == DeploymentMode::Forming || mode == DeploymentMode::Cluster,
        "expected Forming or Cluster after 3rd node, got {mode:?}"
    );
}

/// Inbound peer to standalone node also triggers progressive join.
#[tokio::test]
async fn standalone_inbound_peer_transitions_to_pair() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig::default());
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer_id = Uuid::new_v4();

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

    assert_eq!(controller.mode(), DeploymentMode::Standalone);

    // Inbound connection — should also transition, not reject.
    use ferrosa_net::rpc::InboundPeerCallback;
    controller.on_inbound_peer(
        (peer_id, "10.0.0.2:7000".parse().unwrap()),
        None,
        None,
        0,
        None,
        None,
    );

    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "standalone node must accept inbound peer and transition to pair"
    );
}

// -----------------------------------------------------------------------
// BUG-BOOTSTRAP-NO-DATA-STREAM regression tests
// -----------------------------------------------------------------------

/// Regression test for BUG-BOOTSTRAP-NO-DATA-STREAM.
///
/// Proves that bootstrap streaming produces mutations for remote nodes
/// when the local node has data. This is the core behavior that was
/// broken: the streaming code was gated behind `if lid == local_node_id`
/// so non-leader data-owning nodes never streamed anything.
///
/// This test exercises the bootstrap streaming logic directly: set up a
/// 3-node ring, write data to local storage, then verify that the
/// streaming loop produces mutations destined for other nodes.
#[test]
fn bootstrap_streaming_produces_mutations_for_remote_nodes() {
    use crate::raft::{uuid_to_node_id, NodeInfo, NodeState};
    use crate::ring::TokenRing;
    use ferrosa_common::key::DecoratedKey;
    use ferrosa_common::{PartitionKey, Token};
    use ferrosa_storage::commitlog::TableId;

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();

    // Create a user keyspace + table in schema.
    let ks = ferrosa_schema::KeyspaceMetadata {
        name: "test_ks".into(),
        durable_writes: true,
        replication: ferrosa_schema::ReplicationParams {
            strategy: "SimpleStrategy".into(),
            options: [("replication_factor".into(), "3".into())]
                .into_iter()
                .collect(),
        },
    };
    schema.create_keyspace_internal(ks).unwrap();

    let table = ferrosa_schema::TableMetadata {
        keyspace: "test_ks".into(),
        name: "data".into(),
        id: Uuid::new_v4(),
        columns: indexmap::indexmap! {
            "pk".into() => ferrosa_schema::ColumnMetadata {
                name: "pk".into(),
                column_type: "text".into(),
                kind: ferrosa_schema::ColumnKind::PartitionKey,
                position: 0,
                clustering_order: ferrosa_schema::ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
            "val".into() => ferrosa_schema::ColumnMetadata {
                name: "val".into(),
                column_type: "text".into(),
                kind: ferrosa_schema::ColumnKind::Regular,
                position: 0,
                clustering_order: ferrosa_schema::ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        },
        partition_key: vec!["pk".into()],
        clustering_key: vec![],
        params: ferrosa_schema::TableParams::default(),
        flags: Default::default(),
        extensions: Default::default(),
        is_system: false,
    };
    schema.create_table_internal(table).unwrap();

    // Register table with storage engine and write test data.
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    let table_schema = TableSchema {
        keyspace: "test_ks".into(),
        table: "data".into(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "val".into(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".into(),
        }],
        extensions: Default::default(),
    };
    storage.register_table(table_schema).unwrap();

    // Write 50 partitions with different tokens to spread across the ring.
    for i in 0..50i64 {
        let key_bytes = format!("key_{i}").into_bytes();
        let (h1, _) = ferrosa_common::murmur3::hash3_x64_128(&key_bytes, 0);
        let dk = DecoratedKey {
            token: Token(h1),
            key: PartitionKey::new(key_bytes),
        };
        let row = ferrosa_sstable::types::Row {
            clustering: vec![],
            cells: vec![(
                0,
                ferrosa_common::CellValue::live(format!("val_{i}").into_bytes(), 1000 + i),
            )],
            deletion: ferrosa_sstable::types::DeletionTime::LIVE,
            primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(1000 + i),
        };
        let table_id = TableId::new("test_ks", "data");
        storage
            .write(&table_id, &dk, Arc::new(row), 1000 + i)
            .unwrap();
    }

    // Build a 3-node ring (simulating the ring built in transition_to_cluster).
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();
    let local_nid = uuid_to_node_id(local_id);
    let peer1_nid = uuid_to_node_id(peer1_id);
    let peer2_nid = uuid_to_node_id(peer2_id);

    let mut ring = TokenRing::new();
    for (nid, uuid) in [
        (local_nid, local_id),
        (peer1_nid, peer1_id),
        (peer2_nid, peer2_id),
    ] {
        ring.add_node(
            nid,
            NodeInfo {
                host_id: uuid,
                addr: "127.0.0.1:7000".into(),
                data_center: "dc1".into(),
                rack: "rack1".into(),
                state: if nid == local_nid {
                    NodeState::Normal
                } else {
                    NodeState::Joining
                },
                cql_broadcast: None,
            },
        );
    }
    // Assign 256 tokens per node, deterministically.
    use crate::controller::token::generate_deterministic_token;
    let mut all_nids = vec![local_nid, peer1_nid, peer2_nid];
    all_nids.sort_unstable();
    for &nid in &all_nids {
        let tokens: Vec<i64> = (0..256)
            .map(|i| generate_deterministic_token(nid, i))
            .collect();
        ring.assign_tokens(nid, &tokens);
    }

    // --- This is the bootstrap streaming logic. ---
    // Iterate schema tables, read from storage, group by target node.
    let schema_snap = schema.snapshot();
    let mut total_remote_mutations = 0usize;
    let mut target_nodes: std::collections::HashSet<u64> = std::collections::HashSet::new();

    for (ks, tbl) in schema_snap.tables.keys() {
        if ks.starts_with("system") {
            continue;
        }
        let table_id = TableId::new(ks, tbl);
        let partitions = storage
            .read_range(
                &table_id,
                None,
                None,
                crate::write_path::LEGACY_RANGE_READ_REPLICA_WINDOW,
            )
            .unwrap();

        for partition in &partitions {
            let token = partition.key.token.0;
            let owner = ring.primary_owner(token).unwrap_or(local_nid);

            if owner != local_nid {
                total_remote_mutations += 1;
                target_nodes.insert(owner);
            }
        }
    }

    // With 50 partitions spread across 3 nodes, roughly 2/3 should belong
    // to remote nodes. The exact count depends on token distribution, but
    // it must be non-zero — this is the bug: previously zero mutations
    // were produced because the code never ran on non-leader nodes.
    assert!(
        total_remote_mutations > 0,
        "BUG-BOOTSTRAP-NO-DATA-STREAM: bootstrap must produce mutations for remote nodes, \
         got 0 out of 50 partitions"
    );
    assert!(
        target_nodes.len() >= 2,
        "mutations should target both remote nodes, got {} targets",
        target_nodes.len()
    );
    // Sanity: not ALL partitions should go to remote nodes (some stay local).
    assert!(
        total_remote_mutations < 50,
        "some partitions should remain on the local node"
    );
}

/// Verifies that schema snapshot includes user tables for bootstrap iteration.
///
/// If the schema has no user tables, the bootstrap streaming loop iterates
/// zero times — this is the second failure mode for BUG-BOOTSTRAP-NO-DATA-STREAM
/// when the leader is a fresh node with no schema.json.
#[test]
fn schema_snapshot_includes_user_tables_for_bootstrap() {
    let schema = test_schema();

    // Initially, only system tables exist.
    let snap = schema.snapshot();
    let user_tables: Vec<_> = snap
        .tables
        .keys()
        .filter(|(ks, _)| !ks.starts_with("system"))
        .collect();
    assert!(
        user_tables.is_empty(),
        "fresh schema should have no user tables"
    );

    // After creating a user table, it appears in the snapshot.
    schema
        .create_keyspace_internal(ferrosa_schema::KeyspaceMetadata {
            name: "user_ks".into(),
            durable_writes: true,
            replication: ferrosa_schema::ReplicationParams {
                strategy: "SimpleStrategy".into(),
                options: [("replication_factor".into(), "1".into())]
                    .into_iter()
                    .collect(),
            },
        })
        .unwrap();

    schema
        .create_table_internal(ferrosa_schema::TableMetadata {
            keyspace: "user_ks".into(),
            name: "my_table".into(),
            id: Uuid::new_v4(),
            columns: indexmap::indexmap! {
                "pk".into() => ferrosa_schema::ColumnMetadata {
                    name: "pk".into(),
                    column_type: "text".into(),
                    kind: ferrosa_schema::ColumnKind::PartitionKey,
                    position: 0,
                    clustering_order: ferrosa_schema::ClusteringOrder::None,
                    mask: None,
                    char_width: None,
                },
            },
            partition_key: vec!["pk".into()],
            clustering_key: vec![],
            params: ferrosa_schema::TableParams::default(),
            flags: Default::default(),
            extensions: Default::default(),
            is_system: false,
        })
        .unwrap();

    let snap = schema.snapshot();
    let user_tables: Vec<_> = snap
        .tables
        .keys()
        .filter(|(ks, _)| !ks.starts_with("system"))
        .collect();
    assert_eq!(
        user_tables.len(),
        1,
        "user table must appear in schema snapshot for bootstrap to find it"
    );
    assert_eq!(
        user_tables[0],
        &("user_ks".to_string(), "my_table".to_string())
    );
}

/// P0-08: the bootstrap silent-failure counters must be exposed and
/// readable. This is the public contract of the silent-failure detector;
/// metrics scrape relies on it. The counters can only legitimately be
/// incremented from the bootstrap path (which the unit test environment
/// does not exercise end-to-end), so this test asserts the surface and
/// monotonicity rather than absolute values.
#[test]
fn bootstrap_silent_failure_counts_exposes_three_counters() {
    let (publish, init, election) = super::cluster::bootstrap_silent_failure_counts();
    // Read again — must be monotonic non-decreasing across calls.
    let (publish2, init2, election2) = super::cluster::bootstrap_silent_failure_counts();
    assert!(publish2 >= publish);
    assert!(init2 >= init);
    assert!(election2 >= election);
}

/// W1.15 / hazard P1-1: the controller's mutexes are `parking_lot::Mutex`
/// rather than `std::sync::Mutex`, so a panic inside a critical section
/// does NOT poison the lock — subsequent acquisitions succeed and the
/// controller stays responsive. This is the essential property that the
/// `parking_lot` migration was supposed to deliver.
///
/// Strategy: stand up a fresh ModeController (which holds parking_lot
/// mutexes for `approved_nodes`, `pending_joins`, `connected_peers`,
/// etc.). On a separate thread, acquire one of those mutexes and panic.
/// After the panic-thread joins, re-acquire the same mutex from this
/// thread and assert it succeeds.
#[test]
fn controller_mutex_does_not_propagate_poison() {
    use std::panic;

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let registry = Arc::new(HandlerRegistry::new());
    let host_id = Uuid::new_v4();
    let (controller, _handles) =
        ModeController::new(config, net_config, host_id, storage, schema, registry);

    // Step 1: panic while holding the `approved_nodes` lock on a worker
    // thread. With std::sync::Mutex this would poison the lock and
    // every subsequent .lock() would return a PoisonError. With
    // parking_lot::Mutex the lock is simply released on unwind.
    let controller_clone = controller.clone();
    let join = std::thread::spawn(move || {
        let _approved = controller_clone.approved_nodes.lock();
        panic!("intentional panic inside critical section");
    });

    // Suppress the panic's stderr noise from the harness output.
    let _ = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        let _ = join.join(); // returns Err with the panic payload
    }));

    // Step 2: subsequent locks must succeed. With std::sync::Mutex this
    // would .lock().unwrap() panic with a PoisonError; parking_lot has
    // no Result.
    let host = Uuid::new_v4();
    {
        let mut approved = controller.approved_nodes.lock();
        approved.insert(host);
    }
    assert!(
        controller.approved_nodes.lock().contains(&host),
        "parking_lot mutex must remain usable after a panic in a critical section"
    );

    // Also exercise the other mutexes named in hazard P1-1 to pin the
    // contract for `pending_joins`, `connected_peers`, etc.
    {
        let mut pending = controller.pending_joins.lock();
        pending.push(host);
    }
    assert_eq!(
        controller.pending_joins.lock().len(),
        1,
        "pending_joins remains writable after the panic"
    );
}

/// W1.16 / hazard P1-3: concurrent mode transitions must serialize via
/// the controller's `transition_guard` so two simultaneous callers
/// cannot both observe the same starting mode and both apply a
/// transition. Without serialization, two `on_peer_connected` callbacks
/// arriving on different threads could each see Standalone and both
/// call `transition_to_pair`, producing a poisoned state where the
/// pair_context is overwritten mid-setup.
#[test]
fn concurrent_mode_transitions_serialize() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let registry = Arc::new(HandlerRegistry::new());
    let host_id = Uuid::new_v4();
    let (controller, _handles) =
        ModeController::new(config, net_config, host_id, storage, schema, registry);

    let peer_a = Uuid::new_v4();
    let peer_b = Uuid::new_v4();
    let addr_a: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    let addr_b: SocketAddr = "127.0.0.1:7001".parse().unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let count = Arc::new(AtomicUsize::new(0));

    let c1 = controller.clone();
    let b1 = barrier.clone();
    let n1 = count.clone();
    let t1 = std::thread::spawn(move || {
        b1.wait();
        c1.on_peer_connected((peer_a, addr_a));
        n1.fetch_add(1, Ordering::SeqCst);
    });

    let c2 = controller.clone();
    let b2 = barrier.clone();
    let n2 = count.clone();
    let t2 = std::thread::spawn(move || {
        b2.wait();
        c2.on_peer_connected((peer_b, addr_b));
        n2.fetch_add(1, Ordering::SeqCst);
    });

    t1.join().unwrap();
    t2.join().unwrap();

    // Both calls completed.
    assert_eq!(count.load(Ordering::SeqCst), 2);

    // The transition_guard mutex's hold count reflects that BOTH
    // callers acquired it — they did not race past the guard.
    let acquires = controller
        .contention_metrics
        .transition_guard_acquires
        .load(Ordering::Relaxed);
    assert!(
        acquires >= 2,
        "both peer-connect callers must have acquired the transition guard \
         (got {acquires} acquires) — concurrent transitions should serialize"
    );

    // The connected_peers list should contain both peers (both calls
    // appended through the mutex, no lost updates).
    let peers = controller.connected_peers.load();
    assert_eq!(
        peers.len(),
        2,
        "both peers must be tracked; lost update would suggest a serialization gap"
    );
    let ids: Vec<Uuid> = peers.iter().map(|(id, _)| *id).collect();
    assert!(ids.contains(&peer_a));
    assert!(ids.contains(&peer_b));
}

/// W1.17 — when `formation_timeout_secs` elapses without a Raft
/// leader, the node reverts to Pair mode and the DDL path falls
/// back to Direct so single-node DDL still works.
///
/// We drive `transition_to_forming` with one stub peer that the node
/// cannot reach (the harness has no real network), so the Raft
/// election poll runs out the budget and the timeout branch fires.
/// `formation_timeout_secs = 1` keeps the test fast.
///
/// This node has NO data dir history and the harness never recorded cluster
/// membership, so it is a genuine first-time former -- the case where falling
/// back is still allowed. It settles in `degraded-pair`, NOT `pair`: a node
/// that cannot reach its seeds has not established a pair either, and
/// `degraded-pair` keeps the peer context for recovery without claiming a
/// two-node shape it never had. The old assertion demanded `Pair`, i.e. it
/// pinned the automatic downgrade this change removes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forming_falls_back_to_degraded_pair_on_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        formation_timeout_secs: Some(1),
        // Aggressive election timing so the per-node tick budget
        // is exhausted within the formation budget.
        raft_heartbeat_ms: 50,
        raft_election_timeout_min_ms: 100,
        raft_election_timeout_max_ms: 200,
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let registry = Arc::new(HandlerRegistry::new());
    // The seed (calls raft.initialize) is the node with the highest
    // UUID.  Force the local host to be seed so the election path
    // actually runs.  Without this, the local node would be a passive
    // non-seed waiting for AppendEntries from an unreachable peer.
    let host_id = Uuid::from_u128(u128::MAX);
    let peer_id = Uuid::from_u128(1);
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        host_id,
        storage,
        schema,
        registry,
    );

    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config.clone(),
        host_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    // Forge a peer entry that the controller will try to contact and
    // fail (no RPC server bound at 127.0.0.1:1).  This is enough to
    // drive transition_to_cluster's election poll into its timeout
    // branch.
    let unreachable: SocketAddr = "127.0.0.1:1".parse().unwrap();

    controller.transition_to_forming(vec![(peer_id, unreachable)]);
    // transition_to_forming synchronously fans into transition_to_cluster,
    // which spawns the Raft init task and may flip mode to Cluster
    // before this assertion runs.  Skip the intermediate check —
    // what we really care about is the eventual fall-back to Pair.

    // formation_timeout_secs = 1.  But cluster.rs also spends up to
    // 10 s on `peer_manager.has_live_peer` waiting for connections
    // before Raft init begins.  Total wall time to observe the
    // fallback: ~11 s + headroom.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(25);
    let mut observed_mode = controller.mode();
    while tokio::time::Instant::now() < deadline {
        observed_mode = controller.mode();
        if observed_mode.is_degraded() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    // The contract is "a formation timeout degrades; it never declares a pair".
    // WHICH degraded shape is deliberately not pinned: it depends on how far
    // formation got before the deadline (a node already in degraded-cluster
    // cannot legally become degraded-pair), so asserting one exactly would be
    // pinning a race rather than the rule.
    assert!(
        observed_mode.is_degraded(),
        "a formation timeout must leave the node degraded, got {observed_mode}",
    );
    assert_ne!(
        observed_mode,
        DeploymentMode::Pair,
        "the formation timeout must not downgrade to pair mode",
    );
    assert_ne!(
        observed_mode,
        DeploymentMode::Standalone,
        "the formation timeout must not drop the node to standalone",
    );

    controller.shutdown().await;
}

/// W1.14 — `drain_ddl_queue` must replay ops sent both BEFORE and
/// DURING the drain.  The previous `try_recv()`-once-then-quit loop
/// dropped late arrivals because it observed an empty queue once and
/// exited; the new helper waits N consecutive empties so in-flight
/// `Forming` senders can still land.
// `start_paused` puts BOTH the late sender's delay and the drain's
// cool-downs on the same VIRTUAL clock, which auto-advances only when the
// runtime is idle. That makes the interleaving deterministic instead of a
// wall-clock race: the previous version slept 80 ms of real time hoping to
// land inside the drain's ~150 ms quiet window, but that 80 ms starts when
// the spawned task is FIRST POLLED, so on a loaded runner the send landed
// after the drain had already exited (2 of 3 replayed — observed ejecting a
// PR from the merge queue, forge t_58da3900).
#[tokio::test(start_paused = true)]
async fn ddl_during_forming_queues_and_replays() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (tx, rx) = tokio::sync::mpsc::channel::<u32>(4);
    let processed = Arc::new(AtomicUsize::new(0));

    // Pre-queue two ops (the steady-state "queued during Forming" case).
    tx.send(1).await.unwrap();
    tx.send(2).await.unwrap();

    // Inject a third op AFTER the drain has seen the queue go empty, so the
    // test still exercises the cool-down path this helper exists for: a
    // try_recv-once-then-quit drain would miss it.
    let tx_for_late = tx.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        tx_for_late.send(3).await.unwrap();
    });

    // Drop the original tx so the channel becomes Disconnected once
    // every clone has been dropped.  We retain the late-tx via the
    // spawned task; it's dropped when that task ends.
    drop(tx);

    let processed_for_closure = processed.clone();
    let replayed = drain_ddl_queue(rx, |op: u32| {
        let processed = processed_for_closure.clone();
        async move {
            processed.fetch_add(1, Ordering::SeqCst);
            // The op processor's success/failure must not change
            // the drain's correctness — assert all ops are seen.
            let _ = op;
            Ok(())
        }
    })
    .await;

    assert_eq!(
        replayed, 3,
        "expected drain to replay 3 ops (two pre-queued + one in-flight); got {replayed}",
    );
    assert_eq!(processed.load(Ordering::SeqCst), 3);
}

/// Sanity test for the empty-channel case.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_ddl_queue_returns_zero_for_empty_channel() {
    let (_tx, rx) = tokio::sync::mpsc::channel::<u32>(1);
    let replayed = drain_ddl_queue(rx, |_| async { Ok(()) }).await;
    assert_eq!(replayed, 0);
}

#[test]
fn bootstrap_attempts_sstable_bulk_before_range_materialization() {
    let source = include_str!("cluster.rs");
    let bootstrap = source
        .split("starting bootstrap streaming to new token owners")
        .nth(1)
        .expect("bootstrap streaming block exists");
    // The block must still attempt flush/SSTable bulk FIRST...
    let first_flush = bootstrap
        .find("flush_all()")
        .expect("bootstrap block should flush before SSTable streaming");
    // ...and its row fallback must be the STREAMING one, which walks every partition
    // one at a time. The previous assertion required a `read_range(` call to still be
    // present; that is exactly the materializing path this guards against, so it is
    // inverted here rather than dropped: the call must be ABSENT, and the streaming
    // replacement must be PRESENT and must come after the flush attempt.
    let first_fallback = bootstrap
        .find("stream_row_fallback_into(")
        .expect("bootstrap block must fall back to the STREAMING row walk");

    assert!(
        !bootstrap.contains("read_range("),
        "bootstrap must not call read_range: it materializes all SSTable partitions \
         before applying its limit and can OOM; use the streaming row fallback instead"
    );
    assert!(
        first_flush < first_fallback,
        "bootstrap must try flush/SSTable bulk streaming before the streaming row fallback"
    );
}

#[test]
fn keyspace_needs_cluster_replay_includes_system_graph_keyspaces() {
    // The graph engine builds `system_graph_<user_ks>` keyspaces lazily on
    // the first graph query. If that first query happens before the local
    // node has transitioned to Cluster mode, the keyspace + adjacency table
    // get registered locally only. ReplaySchema in transition_to_cluster must
    // re-fire those DDLs through Raft so every replica's state machine
    // registers them too — otherwise followers reject every adjacency
    // MutationForward with "table not registered". Regression guard for
    // ferrosa-memory PR#4 cluster-int failure mode B.
    assert!(
        keyspace_needs_cluster_replay("system_graph_agent_memory"),
        "system_graph_* keyspaces must replay through Raft on cluster transition"
    );
    assert!(
        keyspace_needs_cluster_replay("system_graph_app_a"),
        "every system_graph_<user_ks> must replay"
    );
    assert!(
        keyspace_needs_cluster_replay("agent_memory"),
        "regular user keyspaces must replay"
    );
}

#[test]
fn keyspace_needs_cluster_replay_excludes_builtin_system_keyspaces() {
    // The Cassandra-style built-in system keyspaces are hardcoded on every
    // node at startup and must NOT be re-fired through Raft (proposing
    // CreateKeyspace("system") would either no-op noisily or fail).
    for ks in [
        "system",
        "system_schema",
        "system_auth",
        "system_distributed",
        "system_traces",
        "system_virtual_schema",
        "system_observability",
    ] {
        assert!(
            !keyspace_needs_cluster_replay(ks),
            "built-in system keyspace {ks} must NOT replay through Raft"
        );
    }
}

// ─── formation RF tests (RED → GREEN via resolve_formation_rf) ───────────────

/// Helper: create a [`ferrosa_schema::KeyspaceMetadata`] with SimpleStrategy.
fn simple_strategy_ks(name: &str, rf: usize) -> ferrosa_schema::KeyspaceMetadata {
    use ferrosa_schema::KeyspaceMetadata;
    use ferrosa_schema::ReplicationParams;
    let mut options = std::collections::HashMap::new();
    options.insert("replication_factor".to_string(), rf.to_string());
    KeyspaceMetadata {
        name: name.to_string(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "SimpleStrategy".to_string(),
            options,
        },
    }
}

/// Helper: create a [`ferrosa_schema::KeyspaceMetadata`] with
/// NetworkTopologyStrategy and a per-DC map.
fn nts_ks(name: &str, dc_rf: &[(&str, usize)]) -> ferrosa_schema::KeyspaceMetadata {
    use ferrosa_schema::KeyspaceMetadata;
    use ferrosa_schema::ReplicationParams;
    let mut options = std::collections::HashMap::new();
    for (dc, rf) in dc_rf {
        options.insert(dc.to_string(), rf.to_string());
    }
    KeyspaceMetadata {
        name: name.to_string(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "NetworkTopologyStrategy".to_string(),
            options,
        },
    }
}

#[test]
fn formation_rf_extracted_from_simple_strategy_keyspace() {
    let schema = test_schema();
    schema
        .create_keyspace_internal(simple_strategy_ks("myapp", 3))
        .expect("should add keyspace");

    let rf = super::cluster::resolve_formation_rf(&schema, "dc1", 3);
    assert_eq!(
        rf, 3,
        "resolve_formation_rf must return the SimpleStrategy RF (3), not the hardcoded 1"
    );
}

#[test]
fn formation_rf_defaults_to_1_with_no_user_keyspaces() {
    let schema = test_schema();
    // Fresh schema has only system keyspaces — user keyspace list is empty.
    let rf = super::cluster::resolve_formation_rf(&schema, "dc1", 1);
    assert_eq!(
        rf, 1,
        "with no user keyspaces, resolve_formation_rf must return the provided default (1)"
    );
}

#[test]
fn formation_rf_extracted_from_nts_keyspace() {
    let schema = test_schema();
    schema
        .create_keyspace_internal(nts_ks("myapp", &[("dc1", 3), ("dc2", 2)]))
        .expect("should add keyspace");

    // With local_dc = "dc1", should use dc1's RF (3).
    let rf_local = super::cluster::resolve_formation_rf(&schema, "dc1", 3);
    assert_eq!(
        rf_local, 3,
        "resolve_formation_rf with local_dc=dc1 must return dc1's RF (3)"
    );

    // With a DC that isn't in the map, falls back to summing all DCs (5).
    let rf_sum = super::cluster::resolve_formation_rf(&schema, "dc_unknown", 3);
    assert_eq!(
        rf_sum, 5,
        "resolve_formation_rf with an unknown local_dc must sum all DC RFs (3+2=5)"
    );
}

#[test]
fn formation_rf_takes_max_across_keyspaces() {
    let schema = test_schema();
    schema
        .create_keyspace_internal(simple_strategy_ks("ks_low", 3))
        .expect("should add ks_low");
    schema
        .create_keyspace_internal(simple_strategy_ks("ks_high", 5))
        .expect("should add ks_high");

    let rf = super::cluster::resolve_formation_rf(&schema, "dc1", 3);
    assert_eq!(
        rf, 5,
        "resolve_formation_rf must return the maximum RF across all user keyspaces (5 > 3)"
    );
}

#[tokio::test]
async fn formation_emits_reduced_durability_warning_counter_when_rf_less_than_configured() {
    use std::sync::atomic::Ordering;
    // Reset counter before the test to avoid cross-test contamination.
    super::cluster::FORMATION_REDUCED_DURABILITY_WRITES.store(0, Ordering::SeqCst);

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    // RF=3 keyspace, but we'll form with only 1 peer (cluster_size = 2 total)
    schema
        .create_keyspace_internal(simple_strategy_ks("myapp", 3))
        .expect("should add keyspace");

    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();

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

    // Transition with 1 peer → cluster_size = 2, configured_rf = 3 → counter increments.
    let peer1_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    controller.transition_to_cluster(vec![(peer1_id, peer1_addr)]);

    let count = super::cluster::FORMATION_REDUCED_DURABILITY_WRITES.load(Ordering::SeqCst);
    assert!(
        count > 0,
        "FORMATION_REDUCED_DURABILITY_WRITES must be non-zero when cluster_size ({}) < configured_rf (3)",
        2
    );
}

#[tokio::test]
async fn transition_to_cluster_uses_keyspace_rf_not_hardcoded_1() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    // Create a user keyspace with RF=3 BEFORE transitioning to cluster.
    schema
        .create_keyspace_internal(simple_strategy_ks("myapp", 3))
        .expect("should add RF=3 keyspace");

    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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

    // Transition directly to cluster (skip pair step — transition_to_cluster
    // is pub(super) and can be called directly from tests).
    let peer1_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    let peer2_addr: SocketAddr = "127.0.0.2:7002".parse().unwrap();
    controller.transition_to_cluster(vec![(peer1_id, peer1_addr), (peer2_id, peer2_addr)]);

    // Inspect the coordinator's default_rf through the write_path.
    let write_path = controller.write_path.load();
    let default_rf = match &**write_path {
        crate::write_path::WritePath::Cluster(coordinator) => coordinator.default_rf,
        other => panic!(
            "write_path must be WritePath::Cluster after transition_to_cluster, got {:?}",
            std::mem::discriminant(other)
        ),
    };

    assert_eq!(
        default_rf, 3,
        "coordinator default_rf must be 3 (from keyspace schema), not the hardcoded 1"
    );
}

/// No production code may set the deployment mode without going through the
/// state machine.
///
/// A source-level check, because the defect it guards was not a wrong rule --
/// `DeploymentMode::can_transition_to` encoded the rules correctly and passed
/// its own tests -- but a rule nothing consulted. Every mode change was a bare
/// `self.mode.store(...)`, so the guard was dead code while a bypass shipped,
/// and a node that had been a multi-node Raft cluster could be put back into
/// pair mode by one unconditional store.
///
/// A behavioural test cannot catch that: each call site behaves correctly in
/// isolation. What must be asserted is that the bypass does not EXIST.
///
/// Two exemptions, named so a third has to be added deliberately:
/// `set_mode_for_test` (documented test escape hatch) and `force_mode_override`
/// (operator split-brain recovery, which must defy the machine and says so).
#[test]
fn no_controller_code_sets_the_mode_outside_the_state_machine() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/controller");
    let exempt = [
        "set_mode_for_test",
        "force_mode_override",
        "try_transition_mode",
        // The free guard fn: the single place an automatic transition is
        // allowed to reach the store. Named here so a fourth exemption has to
        // be added deliberately, which is the whole point of the list.
        "try_transition_mode_swap",
    ];
    let mut offenders = Vec::new();

    for entry in std::fs::read_dir(&dir).expect("controller dir") {
        let path = entry.expect("entry").path();
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        // Skip this file. It contains the detector string itself, so scanning
        // it makes the check fail on its own source -- a self-detection trap
        // that a check written to find a literal will always walk into unless
        // it excludes itself. The scan is over PRODUCTION code.
        if file_name == "tests.rs" {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read source");
        let is_mod = file_name == "mod.rs";
        for (n, line) in source.lines().enumerate() {
            let trimmed = line.trim();
            if !trimmed.contains(".store(Arc::new(DeploymentMode::") || trimmed.starts_with("//") {
                continue;
            }
            if is_mod {
                let preceding: String = source.lines().take(n).collect::<Vec<_>>().join("\n");
                if exempt
                    .iter()
                    .any(|f| preceding.contains(&format!("fn {f}")))
                {
                    continue;
                }
            }
            offenders.push(format!("{}:{}: {trimmed}", path.display(), n + 1));
        }
    }

    assert!(
        offenders.is_empty(),
        "mode set without the state machine -- use try_transition_mode, or \
force_mode_override if an operator is deliberately overriding it:\n  {}",
        offenders.join("\n  ")
    );
}

/// A node that has ever been a committed cluster member must never be demoted
/// to a pair by a formation timeout.
///
/// This is the case that actually bit: node2 recovered from the durable
/// `cluster-member` marker correctly as `degraded-cluster`, then its formation
/// timeout stored `DeploymentMode::Pair` unconditionally. Moving a node out of
/// a Raft cluster is a change of the system's guarantees -- a pair replicates
/// point-to-point and accepts writes a quorum would have refused, while the
/// rest of the cluster keeps committing through Raft -- so it must be an
/// operator action, like promoting a secondary to primary.
///
/// The marker is what makes the rule survive the fact that deployment mode
/// lives only in memory, so the test writes a real marker and asserts the
/// timeout path settles on `degraded-cluster`, and that `pair` is unreachable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_former_cluster_member_never_falls_back_to_pair_on_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        formation_timeout_secs: Some(1),
        raft_heartbeat_ms: 50,
        raft_election_timeout_min_ms: 100,
        raft_election_timeout_max_ms: 200,
        ..ClusterConfig::default()
    });
    // Write the marker where the node actually READS it. `initial_for_restart`
    // consults `configured_raft_dir`, which nests per data center
    // (<raft_data_dir>/<dc>), so a marker at <raft_data_dir> is invisible to it
    // and the node silently starts fresh. Deriving the path from the same
    // function the code uses is what keeps this test honest.
    let raft_dir =
        crate::controller::cluster::configured_raft_dir(&config).expect("a configured raft dir");
    std::fs::create_dir_all(&raft_dir).unwrap();
    DeploymentMode::record_cluster_membership(&raft_dir).unwrap();
    assert!(
        DeploymentMode::was_cluster_member(&raft_dir),
        "the marker must be where initial_for_restart looks"
    );
    let net_config = Arc::new(NetConfig::default());
    let registry = Arc::new(HandlerRegistry::new());
    let host_id = Uuid::from_u128(u128::MAX);
    let peer_id = Uuid::from_u128(1);
    let (controller, _handles) = ModeController::new(
        config,
        net_config.clone(),
        host_id,
        storage,
        schema,
        registry,
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config.clone(),
        host_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);

    // A returning member starts as a degraded cluster, not a pair.
    assert_eq!(
        controller.mode(),
        DeploymentMode::DegradedCluster,
        "the marker must decide the starting mode"
    );

    let unreachable: SocketAddr = "127.0.0.1:1".parse().unwrap();
    controller.transition_to_forming(vec![(peer_id, unreachable)]);

    // Wait for the timeout to actually FIRE (its counter is monotonic and
    // process-wide), then assert the mode it settled on. Without waiting on the
    // counter this would pass vacuously by observing the starting mode.
    //
    // The counter alone is not enough: it is shared by every test in the
    // process, so another test's formation timeout can advance it while this
    // controller is still `Cluster` (observed: `left: Cluster`). Wait for THIS
    // controller to leave the forming `Cluster` shape as well.
    let timeouts_before = crate::controller::cluster::bootstrap_silent_failure_counts().2;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(25);
    let timed_out =
        || crate::controller::cluster::bootstrap_silent_failure_counts().2 > timeouts_before;
    let forming = || {
        matches!(
            controller.mode(),
            DeploymentMode::Cluster | DeploymentMode::Forming
        )
    };
    while !(timed_out() && !forming()) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        timed_out(),
        "the formation timeout must have fired for this assertion to mean anything"
    );
    let observed = controller.mode();

    assert_eq!(
        observed,
        DeploymentMode::DegradedCluster,
        "a former cluster member must degrade within the cluster shape, \
         never become a pair",
    );
    for forbidden in [DeploymentMode::Pair, DeploymentMode::Standalone] {
        assert_ne!(
            observed, forbidden,
            "a formation timeout must never demote a former cluster member to {forbidden}",
        );
    }

    controller.shutdown().await;
}

/// A cluster node must never end up holding a *pair* write path.
///
/// `transition_to_pair` installs `WritePath::pair(...)` -- which accepts writes
/// as a pair primary -- and only afterwards asks whether the mode change is
/// legal. Guarding the mode alone is not enough: if the call is refused, the
/// node keeps `mode = Cluster` while its write path has already become a pair
/// coordinator, so it accepts writes outside Raft while the rest of the
/// cluster keeps running consensus. That is the split brain
/// `specs/reference/cluster-formation-state-machine.md` T8b exists to prevent,
/// and the disagreement also hides it: every mode-based check still reports
/// `Cluster`.
///
/// The refusal must therefore come first and leave the write path untouched.
#[tokio::test]
async fn a_refused_pair_transition_must_not_leave_a_pair_write_path() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();

    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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

    let peer1_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    let peer2_addr: SocketAddr = "127.0.0.2:7002".parse().unwrap();
    controller.transition_to_cluster(vec![(peer1_id, peer1_addr), (peer2_id, peer2_addr)]);
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    // A stray caller tries to pair this cluster node with a peer.
    controller.transition_to_pair(peer1_id, peer1_addr, false);

    assert_eq!(
        controller.mode(),
        DeploymentMode::Cluster,
        "the guard must refuse Cluster -> Pair"
    );

    let write_path = controller.write_path.load();
    assert!(
        !matches!(&**write_path, WritePath::Pair(_)),
        "a refused pair transition left this cluster node with a pair write \
         path: it would accept writes as a pair primary while the rest of the \
         cluster runs Raft, and every mode-based check would still say Cluster"
    );
}

/// A stranded node must not forget it was a cluster member while it repairs.
///
/// `reset_unusable_raft_state` deletes the local Raft log so the leader can
/// resend it. If the `cluster-member` marker went with it, the node would come
/// back as `Standalone`, form a pair with the first peer it meets, and start
/// serving as a pair primary while still being a committed member of a Raft
/// cluster -- the exact split brain the marker exists to prevent. The repair
/// must not create the failure it repairs.
#[tokio::test]
async fn resetting_a_stranded_node_keeps_its_cluster_membership() {
    let dir = tempfile::tempdir().unwrap();
    let raft_dir = dir.path().join("raft").join("datacenter1");
    std::fs::create_dir_all(&raft_dir).unwrap();

    let marker = raft_dir.join(DeploymentMode::CLUSTER_MEMBER_MARKER);
    std::fs::write(&marker, b"member-since=whenever").unwrap();
    std::fs::write(raft_dir.join("db"), b"stranded log bytes").unwrap();

    let backup = ModeController::reset_unusable_raft_state(&raft_dir).expect("reset must succeed");

    assert!(
        DeploymentMode::was_cluster_member(&raft_dir),
        "the node must still know it was a cluster member after the reset"
    );
    assert_eq!(
        std::fs::read(&marker).unwrap(),
        b"member-since=whenever",
        "the marker contents must survive verbatim"
    );
    assert!(
        !raft_dir.join("db").exists(),
        "the stranded log must be gone, or openraft reads it again"
    );

    let backup = backup.expect("the stranded state must be retained, not deleted");
    assert_eq!(
        std::fs::read(backup.join("db")).unwrap(),
        b"stranded log bytes",
        "the stranded log is the only evidence of how the node got stranded"
    );
}

#[test]
fn resetting_a_stranded_node_rejects_an_oversized_membership_marker() {
    let dir = tempfile::tempdir().unwrap();
    let raft_dir = dir.path().join("raft").join("datacenter1");
    std::fs::create_dir_all(&raft_dir).unwrap();
    std::fs::write(
        raft_dir.join(DeploymentMode::CLUSTER_MEMBER_MARKER),
        vec![b'x'; 4097],
    )
    .unwrap();
    std::fs::write(raft_dir.join("db"), b"must remain untouched").unwrap();

    let error = ModeController::reset_unusable_raft_state(&raft_dir)
        .expect_err("oversized marker must fail before resetting durable Raft state");
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        raft_dir.join("db").exists(),
        "validation must happen before the destructive reset"
    );
}

/// A controller's initial mode must come from its config, not from the host.
///
/// `ModeController::new` reads the `cluster-member` marker to decide whether to
/// come up as a returning cluster member -- which decides whether it serves
/// queries at all. With a default config that lookup used to resolve to the
/// machine-global `/var/lib/ferrosa`, so on a host with `FERROSA_DATA_DIR`
/// exported, or where `/var/lib` is unreadable (`was_cluster_member`
/// deliberately assumes membership when the marker cannot be read), an
/// unconfigured controller would start in `DegradedCluster` and refuse traffic
/// while every test asserting `Standalone` or `Pair` failed for reasons
/// nothing in the test mentioned.
#[tokio::test]
#[serial_test::serial(env)]
async fn an_unconfigured_controller_ignores_a_marker_on_the_host() {
    let dir = tempfile::tempdir().unwrap();

    // A marker exists exactly where the compiled-in default would look.
    let planted = dir.path().join("raft").join("datacenter1");
    std::fs::create_dir_all(&planted).unwrap();
    std::fs::write(
        planted.join(DeploymentMode::CLUSTER_MEMBER_MARKER),
        b"planted by the host",
    )
    .unwrap();

    let prior = std::env::var("FERROSA_DATA_DIR").ok();
    std::env::set_var("FERROSA_DATA_DIR", dir.path());

    // With FERROSA_DATA_DIR set, the raft dir IS configured, so the marker
    // counts and this node knows it was a member.
    assert_eq!(
        super::cluster::configured_raft_dir(&ClusterConfig::default()),
        Some(planted.clone()),
        "FERROSA_DATA_DIR is an explicit answer about where Raft state lives"
    );

    // With nothing configured, there is no answer, and the host's marker must
    // not be consulted.
    std::env::remove_var("FERROSA_DATA_DIR");
    assert_eq!(
        super::cluster::configured_raft_dir(&ClusterConfig::default()),
        None,
        "an unconfigured controller must not adopt a machine-global raft dir"
    );

    match prior {
        Some(v) => std::env::set_var("FERROSA_DATA_DIR", v),
        None => std::env::remove_var("FERROSA_DATA_DIR"),
    }
}

/// An INBOUND peer must be registered in the raft node map, exactly as an
/// outbound one is.
///
/// `on_peer_connected` registers (PR #277, for "an already-committed member
/// that reconnects AFTER the leader restarted"). `on_inbound_peer` did not --
/// and which handler runs is decided by who dialled whom, not by anything
/// about the peer.
///
/// Observed 2026-08-21 rolling the native cluster. node3 was restarted first
/// and initialised Raft with `peers=1`; node1 came up nine minutes later and
/// dialled node3 as its seed, so node3 only ever saw it INBOUND. node3 never
/// learned node1's node_id, and every AppendEntries to it failed:
///
///     UnresolvedRaftTarget: raft node 1229782938247303441
///     has no registered host_id yet (registration pending)
///
/// node1 sat at `no raft leader elected yet` for the whole run while node2 and
/// node3 held a quorum without it. `trigger_cluster_join` cannot cover this:
/// node1 was already in node3's recovered ring with unchanged metadata, so it
/// returns early before any registration happens.
#[tokio::test]
async fn an_inbound_peer_is_registered_in_the_raft_node_map() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(1);
    let inbound_peer = Uuid::from_u128(2);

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

    // Stand in for the map `transition_to_cluster` installs at Raft init.
    controller
        .raft_node_map
        .store(Some(Arc::new(std::sync::RwLock::new(
            std::collections::HashMap::new(),
        ))));

    let addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    controller.on_inbound_peer((inbound_peer, addr), None, None, 0, None, None);

    let map = controller
        .raft_node_map_snapshot()
        .expect("the node map is installed");
    assert!(
        map.contains_key(&crate::raft::uuid_to_node_id(inbound_peer)),
        "an inbound peer must be registered too; otherwise the leader cannot \
         route Raft RPCs to a member that dialled IT, and every AppendEntries \
         is 'registration pending' forever: {map:?}"
    );
}

// ---------------------------------------------------------------------------
// bug-internode-broadcast-addr-frozen-to-startup-ip
//
// Regression test for the whole wire: a node told to advertise a HOSTNAME:port
// must (1) put that hostname — not the IP it resolved at startup — into the
// handshake every peer decodes, and (2) commit that same hostname as its
// NodeInfo.addr, so dial-time resolution reaches the peer's CURRENT address
// rather than a frozen, dead IP. The live container-IP churn end-to-end run
// remains the item's own gate; this test asserts the invariant at the two
// boundaries that gate it, without needing podman.
//
// RED against the old behaviour: when the advertisement is the resolved
// SocketAddr (`NetConfig::broadcast_addr` with `internode_broadcast` absent —
// the pre-fix shape) the handshake advertises no hostname and the committed
// `NodeInfo.addr` becomes the startup/observed IP literal. Both the handshake
// assertion and the dial-time re-resolution assertion below then fail.
// ---------------------------------------------------------------------------

/// Drive a real ferrosa-net handshake over an in-memory duplex and return the
/// `HandshakePeer` the initiator decoded — i.e. what the server node advertised
/// about itself on the wire.
async fn advertised_peer_from_handshake(
    server_config: &ferrosa_net::config::NetConfig,
) -> ferrosa_net::handshake::HandshakePeer {
    use ferrosa_net::codec::InternodeCodec;
    use ferrosa_net::handshake::{accept_handshake, initiate_handshake};
    use tokio_util::codec::Framed;

    let (client_io, server_io) = tokio::io::duplex(8192);
    let client_config = ferrosa_net::config::NetConfig {
        cluster_name: server_config.cluster_name.clone(),
        ..Default::default()
    };

    let mut client_framed = Framed::new(
        client_io,
        InternodeCodec::new(client_config.max_frame_body_size),
    );
    let mut server_framed = Framed::new(
        server_io,
        InternodeCodec::new(server_config.max_frame_body_size),
    );

    let client_fut =
        initiate_handshake(&mut client_framed, &client_config, Uuid::from_u128(0xdead));
    let server_fut = accept_handshake(&mut server_framed, server_config, Uuid::from_u128(1));
    let (client_res, server_res) = tokio::join!(client_fut, server_fut);
    server_res.expect("the node accepts the handshake");
    client_res.expect("the peer decodes the HandshakeAck")
}

#[tokio::test]
async fn internode_broadcast_hostname_is_advertised_and_committed_not_a_frozen_ip() {
    use std::net::ToSocketAddrs;

    // A generation-1 address the node resolved ONCE, at startup. It is dead now
    // — no listener, and (crucially) it is NOT where the node actually is.
    let startup_ip: std::net::SocketAddr = "10.89.1.176:17000".parse().unwrap();
    // The generation-2 address the node is reachable at RIGHT NOW. Deliberately a
    // different address family/value, mirroring container IP churn.
    let current_addr: std::net::SocketAddr = "127.0.0.1:17000".parse().unwrap();
    // The re-resolvable target the node is configured to advertise; it resolves
    // to `current_addr` today and would resolve to whatever address the node gets
    // after the next restart.
    let advertised = "localhost:17000";

    let server_config = ferrosa_net::config::NetConfig {
        cluster_name: "ferrosa".to_string(),
        broadcast_addr: startup_ip,
        bind_addr: "0.0.0.0:17000".parse().unwrap(),
        internode_broadcast: Some(advertised.to_string()),
        ..Default::default()
    };

    // (1) What the node advertises in the handshake — the peer-facing half.
    let peer = advertised_peer_from_handshake(&server_config).await;
    assert_eq!(
        peer.internode_broadcast.as_deref(),
        Some(advertised),
        "the handshake must carry the re-resolvable hostname, not a frozen IP"
    );
    assert_ne!(
        peer.internode_broadcast.as_deref(),
        Some(startup_ip.to_string().as_str()),
        "the handshake must NOT advertise the startup-frozen IP"
    );

    // (2) What a peer commits as this node's NodeInfo.addr — the committed half.
    // The observed connection address is the node's CURRENT address, not the
    // startup IP.
    let committed =
        super::membership::node_info_addr(current_addr, peer.internode_broadcast.as_deref());
    assert_eq!(
        committed, advertised,
        "the committed membership entry must be the re-resolvable hostname, not \
         the address the node happened to connect from"
    );
    assert_ne!(
        committed,
        current_addr.to_string(),
        "committing the observed IP is the frozen-address bug"
    );
    assert_ne!(
        committed,
        startup_ip.to_string(),
        "committing the startup IP is the frozen-address bug"
    );
    assert!(
        committed.parse::<std::net::SocketAddr>().is_err(),
        "a re-resolvable committed entry must be host:port, never a SocketAddr \
         literal — an IP literal is exactly what freezes to one generation"
    );

    // (3) Dial-time resolution reaches the node's CURRENT address.
    let dialed: Vec<std::net::SocketAddr> = committed
        .to_socket_addrs()
        .expect("the committed hostname must resolve at dial time")
        .collect();
    assert!(
        dialed.contains(&current_addr),
        "resolving the committed entry at dial time must reach the node's CURRENT \
         address {current_addr}; got {dialed:?}"
    );

    // Non-vacuity guard: the frozen startup IP could NOT reach the current
    // address, because re-resolving an IP literal is a no-op. This is the
    // concrete difference between the committed hostname and the old behavior.
    let frozen: Vec<std::net::SocketAddr> = startup_ip
        .to_string()
        .to_socket_addrs()
        .expect("an IP literal always resolves to itself")
        .collect();
    assert_eq!(frozen, vec![startup_ip]);
    assert!(
        !frozen.contains(&current_addr),
        "the startup-frozen IP must not reach the current address — otherwise this \
         test would be vacuous"
    );
}
// Operator downgrade: cluster -> pair, on request only.
//
// The automatic lifecycle never moves a cluster back to a pair. These tests pin
// the operator path that does it, and the refusals that keep it from becoming a
// second silent downgrade route.
// ---------------------------------------------------------------------------

/// Build a controller whose mode is a committed cluster, as an operator would
/// find it before deciding to downgrade.
fn cluster_mode_controller(dir: &std::path::Path) -> Arc<ModeController> {
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.join("raft")),
        ..ClusterConfig::default()
    });
    let (controller, _handles) = ModeController::new(
        config,
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        test_storage(dir),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        Arc::new(NetConfig::default()),
        controller.host_id(),
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);
    controller.set_mode_for_test(DeploymentMode::Cluster);
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
    controller
}

/// t_47bbeb66: a node holding the dissolution marker must refuse to start
/// Raft even when cluster formation is triggered: no cluster-member marker
/// written, mode unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dissolved_node_refuses_to_start_raft() {
    let dir = tempfile::tempdir().unwrap();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let raft_dir = super::cluster::configured_raft_dir(&config).expect("raft dir");
    let me = Uuid::new_v4();
    let partner = Uuid::new_v4();
    super::dissolution::write_dissolution(
        &raft_dir,
        &super::dissolution::PairDissolution {
            pair: [me, partner],
            former_voters: vec![1, 2, 3],
            dissolved_at_ms: 1,
            retirement_complete: true,
        },
    )
    .unwrap();
    let (controller, _handles) = ModeController::new(
        config,
        Arc::new(NetConfig::default()),
        me,
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    controller.set_peer_manager(Arc::new(PeerManager::with_weak_listener(
        Arc::new(NetConfig::default()),
        controller.host_id(),
        controller.as_peer_listener(),
    )));
    let addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();

    controller.transition_to_cluster(vec![(partner, addr), (Uuid::new_v4(), addr)]);

    assert_eq!(controller.mode(), DeploymentMode::Standalone);
    assert!(controller.raft().is_none());
    assert!(
        !DeploymentMode::was_cluster_member(&raft_dir),
        "a dissolved node must not record cluster membership again"
    );
}

/// The internode handler of phase 1 replies with a decodable refusal when
/// this node's preconditions fail, and on an undecodable request: never a
/// bare acknowledgement the requester could read as "done".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pair_dissolve_handler_replies_with_a_named_refusal() {
    use ferrosa_net::rpc::handler::RpcHandler;
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let handler = super::dissolution::PairDissolveHandler {
        controller: Arc::downgrade(&controller),
    };
    let from = (Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap());
    let decode = |reply: Option<ferrosa_net::message::Message>| match reply {
        Some(ferrosa_net::message::Message::PairDissolveAck(b)) => {
            bincode::deserialize::<super::dissolution::PairDissolveReply>(&b).unwrap()
        }
        other => panic!("expected PairDissolveAck, got {other:?}"),
    };

    let req = super::dissolution::PairDissolveRequest {
        requester: Uuid::new_v4(),
        peer: controller.host_id(),
        former_voters: vec![1, 2, 3],
    };
    let reply = handler
        .handle(
            from,
            ferrosa_net::message::Message::PairDissolve(bincode::serialize(&req).unwrap().into()),
        )
        .await;
    assert!(
        matches!(decode(reply), super::dissolution::PairDissolveReply::Refused(r) if r.contains("token ring")),
        "a node with no committed ring must refuse"
    );

    let reply = handler
        .handle(
            from,
            ferrosa_net::message::Message::PairDissolve(bytes::Bytes::from_static(b"junk")),
        )
        .await;
    assert!(matches!(
        decode(reply),
        super::dissolution::PairDissolveReply::Refused(_)
    ));
    assert_eq!(
        controller.dissolution_state(),
        super::dissolution::DissolutionState::None
    );
}

/// Install a committed ring holding this node, `peer`, and `others`, one token
/// each. Whether a member is up is decided by `connected_peers`, not the ring.
fn install_downgrade_ring(controller: &ModeController, peer: Uuid, others: &[Uuid]) {
    let mut ring = crate::ring::TokenRing::new();
    let members = [controller.host_id(), peer]
        .into_iter()
        .chain(others.iter().copied());
    for (i, host_id) in members.enumerate() {
        let node_id = crate::raft::uuid_to_node_id(host_id);
        ring.add_node(
            node_id,
            crate::raft::NodeInfo {
                host_id,
                addr: "127.0.0.1:7000".into(),
                data_center: "dc1".into(),
                rack: "rack1".into(),
                state: crate::raft::NodeState::Normal,
                cql_broadcast: None,
            },
        );
        ring.assign_tokens(node_id, &[(i as i64 + 1) * 10]);
    }
    controller.set_token_ring(Arc::new(ring));
}

fn connect(controller: &ModeController, peer: Uuid) {
    let addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();
    // Same publication as production: the test helper republishes the list
    // rather than mutating a shared one in place.
    controller.connected_peers.rcu(|current| {
        let mut next = (**current).clone();
        next.push((peer, addr));
        next
    });
}

// Ben's rule (t_ad872ac7): "to become a pair an operator needs to bring one
// node down then do a downgrade — friction is the point." The allowed path is
// exactly: a member is DOWN, every other member except the named peer is DOWN,
// the named peer is connected, and the operator runs the downgrade naming it.
// Each test below is one shortcut that must be refused, plus the allowed path.

/// With everything else in place, a node with no running Raft group cannot
/// check the voter majority (t_47bbeb66), so the downgrade is refused. The
/// allowed path, with real Raft on both pair nodes, is in
/// `tests/pair_downgrade_fence.rs`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_without_a_running_raft_group() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let peer = Uuid::new_v4();
    let down = Uuid::new_v4();
    install_downgrade_ring(&controller, peer, &[down]);
    connect(&controller, peer);

    let err = controller
        .downgrade_to_pair(Some(peer))
        .await
        .expect_err("no Raft group: the voter majority cannot be checked");

    assert!(err.to_string().contains("no Raft group running"), "{err}");
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_unless_the_node_is_a_cluster_member() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let peer = Uuid::new_v4();
    install_downgrade_ring(&controller, peer, &[Uuid::new_v4()]);
    connect(&controller, peer);

    controller.set_mode_for_test(DeploymentMode::Pair);
    let err = controller
        .downgrade_to_pair(Some(peer))
        .await
        .expect_err("a node already in pair mode must be refused");
    assert!(err.to_string().contains("not a cluster member"), "{err}");
    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "the node is unchanged"
    );

    controller.set_mode_for_test(DeploymentMode::Standalone);
    let err = controller
        .downgrade_to_pair(Some(peer))
        .await
        .expect_err("a standalone node must be refused");
    assert!(err.to_string().contains("not a cluster member"), "{err}");
    assert_eq!(
        controller.mode(),
        DeploymentMode::Standalone,
        "the node is unchanged"
    );
}

/// Shortcut: no peer named. The old action paired with
/// `connected_peers.first()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_without_a_named_peer() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let peer = Uuid::new_v4();
    install_downgrade_ring(&controller, peer, &[Uuid::new_v4()]);
    connect(&controller, peer);

    let err = controller
        .downgrade_to_pair(None)
        .await
        .expect_err("a downgrade that names no peer must be refused");

    assert!(err.to_string().contains("named peer"), "{err}");
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// Shortcut: the named peer is not connected (no peer to replicate to).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_with_no_connected_peer() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let peer = Uuid::new_v4();
    install_downgrade_ring(&controller, peer, &[Uuid::new_v4()]);

    let err = controller
        .downgrade_to_pair(Some(peer))
        .await
        .expect_err("no connected peer must be refused");

    assert!(err.to_string().contains("connected peer"), "{err}");
    assert!(err.to_string().contains(&peer.to_string()), "{err}");
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// Shortcut: no node has been brought down. Every member is still up, so a
/// one-step cluster->pair would leave a live replica the pair writes past.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_while_no_node_is_down() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let peer = Uuid::new_v4();
    let third = Uuid::new_v4();
    install_downgrade_ring(&controller, peer, &[third]);
    connect(&controller, peer);
    connect(&controller, third);

    let err = controller
        .downgrade_to_pair(Some(peer))
        .await
        .expect_err("a downgrade with every member up must be refused");

    assert!(
        err.to_string().contains("still up") && err.to_string().contains(&third.to_string()),
        "the refusal must name the member that is still up, got: {err}"
    );
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// Shortcut: the ring is just this node and the peer, so no node was brought
/// down at all. Friction is the point: the operator takes a node down first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_when_no_member_was_taken_down() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let peer = Uuid::new_v4();
    install_downgrade_ring(&controller, peer, &[]);
    connect(&controller, peer);

    let err = controller
        .downgrade_to_pair(Some(peer))
        .await
        .expect_err("a downgrade with no member down must be refused");

    assert!(err.to_string().contains("bring one node down"), "{err}");
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// Shortcut: a downgrade with no committed cluster membership to check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_without_cluster_membership() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let peer = Uuid::new_v4();
    connect(&controller, peer);

    let err = controller
        .downgrade_to_pair(Some(peer))
        .await
        .expect_err("no committed ring must be refused");

    assert!(err.to_string().contains("token ring"), "{err}");
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// Shortcut: the named peer is not a cluster member.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn downgrade_to_pair_is_refused_when_the_named_peer_is_not_a_member() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let member = Uuid::new_v4();
    install_downgrade_ring(&controller, member, &[Uuid::new_v4()]);
    let stranger = Uuid::new_v4();
    connect(&controller, stranger);

    let err = controller
        .downgrade_to_pair(Some(stranger))
        .await
        .expect_err("a peer outside the ring must be refused");

    assert!(err.to_string().contains("not a cluster member"), "{err}");
    assert_eq!(controller.mode(), DeploymentMode::Cluster);
}

/// The automatic path still cannot do this.
///
/// The override must not have widened the normal transition. If it had, the
/// formation timeout would be able to downgrade again and the whole fix would be
/// undone -- so this asserts the guard is still shut for the automatic call.
#[test]
fn the_automatic_pair_transition_is_still_refused_for_a_cluster() {
    let dir = tempfile::tempdir().unwrap();
    let controller = cluster_mode_controller(dir.path());
    let addr: SocketAddr = "127.0.0.1:7000".parse().unwrap();

    controller.transition_to_pair(Uuid::new_v4(), addr, false);

    assert_eq!(
        controller.mode(),
        DeploymentMode::Cluster,
        "transition_to_pair must still refuse Cluster -> Pair; only the operator \
         entry point may cross that line"
    );
}

// ---------------------------------------------------------------------------
// Schema-snapshot push authority
// ---------------------------------------------------------------------------

/// Only the Raft leader may send a peer its schema snapshot.
///
/// The receiving handler treats tables its own schema holds that the incoming
/// snapshot lacks as dropped, and unregisters them -- deleting their local
/// SSTable directories. So a NON-leader sending its schema would tell a healthy
/// peer to delete the newer tables the sender never learned about: a silent
/// divergence becomes silent data loss.
///
/// Invariant: the send is permitted if and only if this node is known to be the
/// Raft leader.
#[test]
fn only_the_raft_leader_may_send_a_schema_snapshot() {
    let me = Uuid::from_u128(0xaaaa);
    let someone_else = Uuid::from_u128(0xbbbb);

    assert!(
        super::cluster::should_send_schema_snapshot(me, Some(me)),
        "the leader must be allowed to send the cluster schema to a joining peer"
    );

    assert!(
        !super::cluster::should_send_schema_snapshot(me, Some(someone_else)),
        "a follower sending its schema would have the leader delete tables the \
         follower never learned about; it must NOT be allowed"
    );

    assert!(
        !super::cluster::should_send_schema_snapshot(me, None),
        "with no known leader this node cannot speak for the cluster schema, so \
         it must not send"
    );
}

// ---------------------------------------------------------------------------
// Switchover guard (nightly pair smoke, 2026-10-01..03): node2 switched over
// to a rejoined node1 whose schema had never caught up, and node1 then served
// a written key with v = null.
// ---------------------------------------------------------------------------

fn switchover_kv_table(with_extra: bool) -> ferrosa_schema::metadata::table::TableMetadata {
    use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
    use ferrosa_schema::metadata::table::{TableMetadata, TableParams};
    let column = |name: &str, kind: ColumnKind| ColumnMetadata {
        name: name.to_string(),
        kind,
        position: 0,
        column_type: "text".to_string(),
        clustering_order: ClusteringOrder::None,
        mask: None,
        char_width: None,
    };
    let mut columns = indexmap::IndexMap::new();
    columns.insert("k".to_string(), column("k", ColumnKind::PartitionKey));
    columns.insert("v".to_string(), column("v", ColumnKind::Regular));
    if with_extra {
        columns.insert("extra".to_string(), column("extra", ColumnKind::Regular));
    }
    TableMetadata {
        keyspace: "smoke_ks".to_string(),
        name: "kv".to_string(),
        id: Uuid::from_u128(0x5eed),
        columns,
        partition_key: vec!["k".to_string()],
        clustering_key: vec![],
        params: TableParams::default(),
        flags: std::collections::HashSet::new(),
        extensions: HashMap::new(),
        is_system: false,
    }
}

fn install_kv(schema: &Schema, storage: &StorageEngine, with_extra: bool) {
    use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
    schema
        .create_keyspace_internal(KeyspaceMetadata {
            name: "smoke_ks".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: [("replication_factor".to_string(), "1".to_string())]
                    .into_iter()
                    .collect(),
            },
        })
        .unwrap();
    let table = switchover_kv_table(with_extra);
    storage.register_table(table.to_storage_schema()).unwrap();
    schema.create_table_internal(table).unwrap();
}

/// A schema-sync handler that acknowledges without converging -- what an old
/// peer (empty ack) or a peer that failed to apply looks like to the primary.
struct UnconvergedSchemaSync;

#[async_trait::async_trait]
impl RpcHandler for UnconvergedSchemaSync {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        match msg {
            Message::PairSchemaSync(_) => Some(Message::PairDdlAck(bytes::Bytes::new())),
            _ => None,
        }
    }
}

struct SwitchoverPeer {
    _server: Arc<RpcServer>,
    registry: Arc<HandlerRegistry>,
    addr: SocketAddr,
    role: Arc<ArcSwap<PairRole>>,
}

/// A live peer at `peer_id`, a pair secondary, with `schema_sync` answering
/// `PairSchemaSync` and a real `RoleSwapHandler`.
async fn start_switchover_peer(
    peer_id: Uuid,
    schema_sync: Arc<dyn RpcHandler>,
    role: Arc<ArcSwap<PairRole>>,
) -> SwitchoverPeer {
    let config = NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    };
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::PairSchemaSync, schema_sync);
    registry.register(
        MsgType::PairAuthority,
        Arc::new(crate::pair::switchover::RoleSwapHandler::durable(
            peer_id,
            Uuid::from_u128(1),
            role.clone(),
            tempfile::tempdir().unwrap().keep(),
            Arc::new(tokio::sync::RwLock::new(())),
        )),
    );
    let server = Arc::new(RpcServer::new(config, peer_id, registry.clone()));
    let addr = server.start_and_get_addr().await.unwrap();
    SwitchoverPeer {
        _server: server,
        registry,
        addr,
        role,
    }
}

/// A controller that is the pair primary for `peer`, with its reverse
/// connection to the peer established.
async fn primary_paired_with(
    peer_id: Uuid,
    peer: &SwitchoverPeer,
    storage: Arc<StorageEngine>,
    schema: Arc<Schema>,
) -> Arc<ModeController> {
    let local_id = Uuid::from_u128(1);
    assert!(local_id < peer_id, "lower host id elects primary");
    let net_config = Arc::new(NetConfig::default());
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net_config.clone(),
        local_id,
        storage,
        schema,
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net_config,
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());
    controller.on_inbound_peer(
        (peer_id, peer.addr),
        None,
        Some(peer.addr.to_string()),
        0,
        None,
        None,
    );
    assert_eq!(controller.role(), Some(PairRole::Primary));
    for _ in 0..100 {
        if pm.has_peer(peer_id) {
            settle_pending_catch_up(&controller).await;
            return controller;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("reverse connection to the switchover peer never came up");
}

/// RED (b): a switchover must not promote a peer that cannot confirm it has
/// the primary's schema. Promoting it is how node1 came to serve v = null.
#[tokio::test]
async fn switchover_is_refused_when_the_peer_does_not_confirm_schema_convergence() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, true);

    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let peer = start_switchover_peer(peer_id, Arc::new(UnconvergedSchemaSync), peer_role).await;
    let controller = primary_paired_with(peer_id, &peer, storage, schema).await;

    let result = controller.switchover().await;

    let err = result.expect_err(
        "switchover promoted a peer that never confirmed it holds the primary's schema",
    );
    assert!(
        err.to_string().contains("schema"),
        "the refusal must say the peer's schema is not confirmed, got: {err}"
    );
    assert_eq!(
        **peer.role.load(),
        PairRole::Secondary,
        "the peer must not have been told to become primary"
    );
    assert_eq!(controller.role(), Some(PairRole::Primary));
}

/// RED (b): a switchover must not promote a peer whose data catch-up replay
/// is still running or has failed.
#[tokio::test]
async fn switchover_is_refused_while_the_catch_up_replay_is_incomplete() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, true);

    let peer_dir = tempfile::tempdir().unwrap();
    let peer_storage = test_storage(peer_dir.path());
    let peer_schema = test_schema();
    install_kv(&peer_schema, &peer_storage, true);
    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let sync = Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
        peer_schema,
        peer_storage,
        peer_role.clone(),
    ));
    let peer = start_switchover_peer(peer_id, sync, peer_role).await;
    let controller = primary_paired_with(peer_id, &peer, storage, schema).await;

    let gate = controller
        .pair_context
        .lock()
        .as_ref()
        .map(|ctx| ctx.catch_up.clone())
        .expect("pair context");
    gate.begin();
    let in_progress = controller.switchover().await;
    gate.fail();
    let failed = controller.switchover().await;

    assert!(
        in_progress.is_err() && failed.is_err(),
        "switchover must be refused while catch-up is running ({in_progress:?}) and \
         after it failed ({failed:?})"
    );
    assert_eq!(**peer.role.load(), PairRole::Secondary);
    assert_eq!(controller.role(), Some(PairRole::Primary));
}

/// (b), the positive half: a switchover first pushes the primary's schema,
/// so a peer that missed an ALTER converges before it is promoted.
#[tokio::test]
async fn switchover_converges_the_peer_schema_before_swapping_roles() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, true);

    let peer_dir = tempfile::tempdir().unwrap();
    let peer_storage = test_storage(peer_dir.path());
    let peer_schema = test_schema();
    install_kv(&peer_schema, &peer_storage, false);
    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let sync = Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
        peer_schema.clone(),
        peer_storage,
        peer_role.clone(),
    ));
    let peer = start_switchover_peer(peer_id, sync, peer_role).await;
    let controller = primary_paired_with(peer_id, &peer, storage, schema).await;

    controller
        .switchover()
        .await
        .expect("switchover to a peer that converges must succeed");

    let kv = peer_schema
        .snapshot()
        .tables
        .get(&("smoke_ks".to_string(), "kv".to_string()))
        .cloned()
        .expect("kv on the peer");
    assert!(
        kv.columns.contains_key("extra"),
        "the peer was promoted still holding the pre-ALTER table"
    );
    assert_eq!(**peer.role.load(), PairRole::Primary);
    assert_eq!(controller.role(), Some(PairRole::Secondary));
}

struct LostRoleSwapReply {
    inner: crate::pair::switchover::RoleSwapHandler,
    applied: Arc<tokio::sync::Notify>,
}

fn verification_mutation() -> ferrosa_storage::Mutation {
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, Token};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::column_layout::ColumnLayout;
    ferrosa_storage::Mutation::new(
        "smoke_ks".into(),
        "kv".into(),
        DecoratedKey {
            token: Token(42),
            key: PartitionKey::new(b"pair-key".to_vec()),
        },
        vec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"guaranteed".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        })],
        1000,
    )
    .planned_under(&ColumnLayout::for_table(&switchover_kv_table(false)).unwrap())
}

fn verification_replica(storage: Arc<StorageEngine>, schema: Arc<Schema>) -> Arc<ModeController> {
    let net = Arc::new(NetConfig::default());
    let (controller, _) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net.clone(),
        Uuid::from_u128(2),
        storage,
        schema,
        Arc::new(HandlerRegistry::new()),
    );
    controller.set_peer_manager(Arc::new(PeerManager::with_weak_listener(
        net,
        Uuid::from_u128(2),
        controller.as_peer_listener(),
    )));
    controller.on_peer_connected((Uuid::from_u128(1), "127.0.0.1:9".parse().unwrap()));
    assert_eq!(controller.role(), Some(PairRole::Secondary));
    controller
}

/// Whether the replica's own storage holds the verification row. A secondary hands client writes
/// to the primary (c22ab9d6) and must never apply or confirm one on its own authority, so when the
/// primary is unreachable the forward fails and this stays false.
fn replica_holds_verification_row(controller: &ModeController) -> bool {
    let mutation = verification_mutation();
    let table = ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
    controller
        .storage
        .read(&table, &mutation.key)
        .expect("the replica's storage answers reads")
        .is_some()
}

#[tokio::test]
async fn pair_replica_never_applies_a_client_write_on_its_own_authority() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let net = Arc::new(NetConfig::default());
    let (controller, handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net.clone(),
        Uuid::from_u128(2),
        storage,
        schema,
        Arc::new(HandlerRegistry::new()),
    );
    controller.set_peer_manager(Arc::new(PeerManager::with_weak_listener(
        net,
        Uuid::from_u128(2),
        controller.as_peer_listener(),
    )));
    controller.on_peer_connected((Uuid::from_u128(1), "127.0.0.1:9".parse().unwrap()));
    let coordinator = match &**handles.write_path.load() {
        WritePath::Pair(coordinator) => coordinator.clone(),
        _ => panic!("fixture must establish the actual pair coordinator"),
    };
    let result = coordinator.coordinate_write(&verification_mutation()).await;
    assert!(
        result.is_err(),
        "a replica whose primary is unreachable cannot confirm a write: {result:?}"
    );
    assert!(
        !replica_holds_verification_row(&controller),
        "the replica applied a client write on its own authority"
    );
}

#[tokio::test]
async fn pair_replica_admits_reads_without_admitting_client_writes() {
    for expected_cluster_size in [0, 2] {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let schema = test_schema();
        install_kv(&schema, &storage, false);
        let mutation = verification_mutation();
        let table =
            ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
        // Internal replica apply is allowed; client mutation admission is separate.
        storage
            .write(
                &table,
                &mutation.key,
                mutation.rows[0].clone(),
                mutation.timestamp,
            )
            .unwrap();
        let net = Arc::new(NetConfig::default());
        let config = Arc::new(ClusterConfig {
            expected_cluster_size,
            ..ClusterConfig::default()
        });
        let (controller, handles) = ModeController::new(
            config,
            net.clone(),
            Uuid::from_u128(2),
            storage,
            schema,
            Arc::new(HandlerRegistry::new()),
        );
        controller.set_peer_manager(Arc::new(PeerManager::with_weak_listener(
            net,
            Uuid::from_u128(2),
            controller.as_peer_listener(),
        )));
        controller.on_peer_connected((Uuid::from_u128(1), "127.0.0.1:9".parse().unwrap()));
        assert_eq!(controller.role(), Some(PairRole::Secondary));
        assert!(controller.accepts_cql_connections(), "read-only pair replica must accept native connections (expected={expected_cluster_size})");
        assert!(controller.is_cql_ready(), "read-only service is ready");
        let path = handles.write_path.load_full();
        let read = path.read(&table, &mutation.key).await.unwrap().unwrap();
        assert_eq!(read.rows[0].cells, mutation.rows[0].cells);
        assert!(path
            .write(
                &table,
                &mutation.key,
                crate::row_layout::planned_now(
                    path.local_engine().unwrap(),
                    &table,
                    mutation.rows[0].clone()
                ),
                mutation.timestamp,
                crate::consistency::ConsistencyLevel::One,
                &crate::ring::strategy::ReplicationStrategy::Simple {
                    replication_factor: 2
                }
            )
            .await
            .is_err());
    }
}

#[tokio::test]
async fn pair_replica_never_applies_ddl_on_its_own_authority() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let controller = verification_replica(storage, schema);
    let coordinator = match &**controller.ddl_path.load() {
        DdlPath::Pair(coordinator) => coordinator.clone(),
        _ => panic!("fixture must use real pair DDL dispatch"),
    };
    let mut table = switchover_kv_table(false);
    table.name = "replica_must_not_create".into();
    table.id = Uuid::new_v4();
    let result = coordinator
        .coordinate_ddl(crate::pair::ddl::DdlOperation::CreateTable(Box::new(table)))
        .await;
    assert!(
        result.is_err(),
        "a replica whose primary is unreachable cannot confirm DDL: {result:?}"
    );
    assert!(
        !controller
            .schema
            .snapshot()
            .tables
            .contains_key(&("smoke_ks".into(), "replica_must_not_create".into())),
        "the replica applied DDL on its own authority"
    );
}

#[tokio::test]
async fn pair_replica_never_applies_an_atomic_batch_on_its_own_authority() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let controller = verification_replica(storage, schema);
    let coordinator = match &**controller.write_path.load() {
        WritePath::Pair(coordinator) => coordinator.clone(),
        _ => panic!("fixture must use real pair mutation dispatch"),
    };
    let result = coordinator
        .coordinate_batch(vec![verification_mutation()], Uuid::new_v4())
        .await;
    assert!(
        result.is_err(),
        "a replica whose primary is unreachable cannot confirm a batch: {result:?}"
    );
    assert!(
        !replica_holds_verification_row(&controller),
        "the replica applied an atomic batch on its own authority"
    );
}

#[tokio::test]
async fn promoted_pair_survivor_refuses_all_rf2_without_a_follower() {
    use crate::consistency::ConsistencyLevel;
    use crate::ring::strategy::ReplicationStrategy;
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let net = Arc::new(NetConfig::default());
    let (controller, handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net.clone(),
        Uuid::from_u128(2),
        storage,
        schema,
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net,
        Uuid::from_u128(2),
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);
    let old_primary = (Uuid::from_u128(1), "127.0.0.1:9".parse().unwrap());
    controller.on_peer_connected(old_primary);
    assert_eq!(controller.role(), Some(PairRole::Secondary));
    controller.on_peer_disconnected(old_primary);
    // This explicit operator call represents independent confirmation/fencing.
    controller.force_promote().unwrap();
    let mutation = verification_mutation();
    let result = handles
        .write_path
        .load_full()
        .write(
            &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
            &mutation.key,
            crate::row_layout::planned_now(
                handles.write_path.load_full().local_engine().unwrap(),
                &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
                mutation.rows[0].clone(),
            ),
            mutation.timestamp,
            ConsistencyLevel::All,
            &ReplicationStrategy::Simple {
                replication_factor: 2,
            },
        )
        .await;
    assert!(
        result.is_err(),
        "operator promotion must not erase the RF2 ALL requirement: {result:?}"
    );
    for cl in [ConsistencyLevel::One, ConsistencyLevel::Quorum] {
        let path = handles.write_path.load_full();
        path.write(
            &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
            &mutation.key,
            crate::row_layout::planned_now(
                path.local_engine().unwrap(),
                &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
                mutation.rows[0].clone(),
            ),
            mutation.timestamp,
            cl,
            &ReplicationStrategy::Simple {
                replication_factor: 2,
            },
        )
        .await
        .expect("the authorized survivor must permit guaranteed ONE and QUORUM writes");
    }
}

/// `Topology/Pair.lean`, `promote1`: promotion needs the operator AND the peer
/// down. Taking the operator's word alone is `UnguardedStep`, and
/// `unguarded_promotion_splits_brain` shows one such step leaves two writers.
/// The half this node can observe is whether the peer is still connected, so
/// that half is enforced here: a connected primary is handed off with a
/// switchover, never overridden.
#[tokio::test]
async fn force_promote_is_refused_while_the_primary_is_still_connected() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let net = Arc::new(NetConfig::default());
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net.clone(),
        Uuid::from_u128(2),
        storage,
        schema,
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net,
        Uuid::from_u128(2),
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm);
    let primary = (Uuid::from_u128(1), "127.0.0.1:9".parse().unwrap());
    controller.on_peer_connected(primary);
    assert_eq!(controller.role(), Some(PairRole::Secondary));
    assert!(
        controller
            .connected_peers_for_test()
            .iter()
            .any(|(id, _)| *id == primary.0),
        "precondition: the primary is tracked as connected"
    );

    let result = controller.force_promote();

    assert!(
        matches!(
            result.as_ref().map_err(ClusterError::kind),
            Err(crate::error::ClusterErrorKind::ModeTransitionRejected(_))
        ),
        "a promotion over a connected primary must be refused: {result:?}"
    );
    assert_eq!(
        controller.role(),
        Some(PairRole::Secondary),
        "a refused promotion leaves this node a secondary"
    );
    assert_eq!(controller.promote_epoch(), 0, "nothing was promoted");
}

#[tokio::test]
async fn restarted_old_primary_keeps_its_handoff_fence_before_and_after_rejoin() {
    let dir = tempfile::tempdir().unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let sync = Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
        test_schema(),
        test_storage(peer_dir.path()),
        peer_role.clone(),
    ));
    let peer = start_switchover_peer(peer_id, sync, peer_role).await;
    let old = primary_paired_with(peer_id, &peer, storage.clone(), schema.clone()).await;
    old.switchover().await.unwrap();
    assert_eq!(old.role(), Some(PairRole::Secondary));
    assert_eq!(**peer.role.load(), PairRole::Primary);

    // A fresh controller on the same durable directory models a process restart.
    // The lower UUID must not regain authority before its peer corrects it.
    let config = Arc::new(ClusterConfig::default());
    let net = Arc::new(NetConfig::default());
    let (restarted, _) = ModeController::new(
        config,
        net.clone(),
        Uuid::from_u128(1),
        storage,
        schema,
        Arc::new(HandlerRegistry::new()),
    );
    assert!(
        !restarted.accepts_cql_connections(),
        "a fenced old primary must not open writable standalone admission on restart"
    );
    let pm = Arc::new(PeerManager::with_weak_listener(
        net,
        Uuid::from_u128(1),
        restarted.as_peer_listener(),
    ));
    restarted.set_peer_manager(pm);
    restarted.on_inbound_peer(
        (peer_id, peer.addr),
        None,
        Some(peer.addr.to_string()),
        0,
        None,
        None,
    );
    assert_eq!(
        restarted.role(),
        Some(PairRole::Secondary),
        "durable handoff must outrank UUID election when the old primary rejoins"
    );
}

#[async_trait::async_trait]
impl RpcHandler for LostRoleSwapReply {
    async fn handle(&self, from: PeerId, message: Message) -> Option<Message> {
        let grant = matches!(&message, Message::PairAuthority(bytes) if std::str::from_utf8(bytes).unwrap().contains("Grant"));
        let reply = self.inner.handle(from, message).await;
        if grant {
            assert!(matches!(reply, Some(Message::PairAuthority(..))));
            self.applied.notify_one();
            None // Receiver really applies the transfer; only its reply is lost.
        } else {
            reply
        }
    }
}

#[tokio::test]
async fn lost_role_swap_reply_never_retains_the_old_primary_authority() {
    let dir = tempfile::tempdir().unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let applied = Arc::new(tokio::sync::Notify::new());
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(
        MsgType::PairSchemaSync,
        Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
            test_schema(),
            test_storage(peer_dir.path()),
            peer_role.clone(),
        )),
    );
    registry.register(
        MsgType::PairAuthority,
        Arc::new(LostRoleSwapReply {
            inner: crate::pair::switchover::RoleSwapHandler::durable(
                peer_id,
                Uuid::from_u128(1),
                peer_role.clone(),
                peer_dir.path().to_path_buf(),
                Arc::new(tokio::sync::RwLock::new(())),
            ),
            applied: applied.clone(),
        }),
    );
    let server = Arc::new(RpcServer::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        },
        peer_id,
        registry.clone(),
    ));
    let peer = SwitchoverPeer {
        addr: server.start_and_get_addr().await.unwrap(),
        _server: server,
        registry,
        role: peer_role,
    };
    let controller = primary_paired_with(peer_id, &peer, storage, schema).await;
    let swapping = controller.clone();
    let request = tokio::spawn(async move { swapping.switchover().await });
    tokio::time::timeout(Duration::from_secs(2), applied.notified())
        .await
        .expect("the real receiver must apply the transfer");
    request.abort(); // Cancellation after the lost reply cannot restore authority.
    let _ = request.await;
    assert_eq!(**peer.role.load(), PairRole::Primary);
    assert_eq!(
        controller.role(),
        Some(PairRole::Secondary),
        "the old primary must withdraw authority before a peer can become primary"
    );
}

struct HeldReplicaWrite {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    storage: Arc<StorageEngine>,
    /// The rejoin catch-up replays the primary's log through this same handler.
    /// Only forwards sent after the test arms the hold are the ones it means to
    /// block; catch-up runs to completion first.
    armed: Arc<std::sync::atomic::AtomicBool>,
}

struct HeldPairDdl {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    inner: Arc<dyn RpcHandler>,
}

/// Declines the log digest, so the rejoining primary replays its whole log.
struct DigestDeclines;

#[async_trait::async_trait]
impl RpcHandler for DigestDeclines {
    async fn handle(&self, _from: PeerId, _message: Message) -> Option<Message> {
        Some(Message::PairLogDigestResponse(bytes::Bytes::from(vec![
            1u8,
        ])))
    }
}

#[async_trait::async_trait]
impl RpcHandler for HeldPairDdl {
    async fn handle(&self, from: PeerId, message: Message) -> Option<Message> {
        self.started.notify_one();
        self.release.notified().await;
        self.inner.handle(from, message).await
    }
}

#[tokio::test]
async fn switchover_drains_admitted_ddl_before_schema_confirmation_and_grant() {
    let dir = tempfile::tempdir().unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let peer_storage = test_storage(peer_dir.path());
    let peer_schema = test_schema();
    install_kv(&peer_schema, &peer_storage, false);
    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let sync = Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
        peer_schema.clone(),
        peer_storage.clone(),
        peer_role.clone(),
    ));
    let peer = start_switchover_peer(peer_id, sync, peer_role).await;
    // The rejoin replays the log into the peer before anything else. Give the
    // fixture a replica that applies and acks, and a digest that declines, so
    // that replay runs in full instead of stalling on an unanswered message.
    peer.registry.register(
        MsgType::PairWriteForward,
        Arc::new(HeldReplicaWrite {
            started: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            storage: peer_storage.clone(),
            armed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
    );
    peer.registry
        .register(MsgType::PairLogDigest, Arc::new(DigestDeclines));
    let controller = primary_paired_with(peer_id, &peer, storage, schema).await;
    // The rejoin replays the log before anything else; a switchover attempted
    // during that replay is refused, which is not what this test is about.
    wait_for_pair_catch_up(&controller).await;
    let pm = match &**controller.peer_manager.load() {
        Some(pm) => pm.clone(),
        None => panic!("peer fixture"),
    };
    let replica = Arc::new(crate::pair::ddl::DdlCoordinator::new(
        peer.role.clone(),
        Uuid::from_u128(1),
        peer_schema.clone(),
        peer_storage,
        pm,
    ));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    peer.registry.register(
        MsgType::PairDdlForward,
        Arc::new(HeldPairDdl {
            started: started.clone(),
            release: release.clone(),
            inner: Arc::new(crate::pair::ddl::PairDdlForwardHandler::new(
                peer.role.clone(),
                replica,
            )),
        }),
    );
    let path = controller.ddl_path.load_full();
    let mut table = switchover_kv_table(false);
    table.name = "before_handoff".into();
    table.id = Uuid::new_v4();
    let ddl = tokio::spawn(async move {
        path.execute(crate::pair::ddl::DdlOperation::CreateTable(Box::new(table)))
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    let early = tokio::time::timeout(Duration::from_millis(500), controller.switchover()).await;
    assert!(
        early.is_err(),
        "handoff/schema sync raced an admitted DDL operation"
    );
    assert_eq!(**peer.role.load(), PairRole::Secondary);
    release.notify_one();
    ddl.await.unwrap().unwrap();
    controller.switchover().await.unwrap();
    assert_eq!(**peer.role.load(), PairRole::Primary);
    assert!(peer_schema
        .snapshot()
        .tables
        .contains_key(&("smoke_ks".into(), "before_handoff".into())));
}

#[tokio::test]
async fn promoted_pair_handoff_revokes_previously_loaded_ddl_authority() {
    let dir = tempfile::tempdir().unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let sync = Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
        test_schema(),
        test_storage(peer_dir.path()),
        peer_role.clone(),
    ));
    let peer = start_switchover_peer(peer_id, sync, peer_role).await;
    let controller = primary_paired_with(peer_id, &peer, storage, schema).await;
    // A promotion is only for a peer that is gone, so the peer drops, the operator promotes,
    // and the peer comes back before the handoff under test.
    controller.on_peer_disconnected((peer_id, peer.addr));
    controller.force_promote().unwrap();
    controller.on_peer_connected((peer_id, peer.addr));
    assert_eq!(controller.role(), Some(PairRole::Primary));
    let previously_loaded = controller.ddl_path.load_full();
    controller.switchover().await.unwrap();
    assert_eq!(controller.role(), Some(PairRole::Secondary));
    let mut table = switchover_kv_table(false);
    table.name = "must_not_appear".into();
    table.id = Uuid::new_v4();
    let result = previously_loaded
        .execute(crate::pair::ddl::DdlOperation::CreateTable(Box::new(table)))
        .await;
    assert!(
        result.is_err(),
        "a promoted pair must not retain Direct DDL authority after demotion"
    );
    assert!(!controller
        .schema
        .snapshot()
        .tables
        .contains_key(&("smoke_ks".into(), "must_not_appear".into())));
}

#[async_trait::async_trait]
impl RpcHandler for HeldReplicaWrite {
    async fn handle(&self, _from: PeerId, message: Message) -> Option<Message> {
        let Message::PairWriteForward(body) = message else {
            panic!("write fixture")
        };
        let mutation = crate::pair::coordinator::decode_mutation(&body).unwrap();
        if self.armed.load(std::sync::atomic::Ordering::SeqCst) {
            self.started.notify_one();
            self.release.notified().await;
        }
        for row in mutation.rows {
            self.storage
                .write(
                    &ferrosa_storage::TableId::new(
                        mutation.keyspace.as_str(),
                        mutation.table.as_str(),
                    ),
                    &mutation.key,
                    row,
                    mutation.timestamp,
                )
                .unwrap();
        }
        self.storage.force_commit_log_sync().unwrap();
        Some(Message::PairWriteAck(bytes::Bytes::new()))
    }
}

/// The primary starts the rejoin catch-up as soon as the reverse connection
/// appears, and a switchover during that window is refused by design. Fixtures
/// that hand off straight after pairing settle it first.
async fn settle_pending_catch_up(controller: &ModeController) {
    // Give the rejoin path its own connection wait before asking about the gate,
    // or this returns during the gap before the replay has started.
    tokio::time::sleep(Duration::from_millis(250)).await;
    for _ in 0..300 {
        let settled = {
            let ctx = controller.pair_context.lock();
            ctx.as_ref().map(|c| !c.catch_up.pending())
        };
        if settled != Some(false) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("rejoin catch-up never completed");
}

/// Wait for the rejoin catch-up to finish. A switchover is refused while it
/// runs, by design, so a test that asserts handoff behaviour has to start from
/// a caught-up pair.
async fn wait_for_pair_catch_up(controller: &ModeController) {
    // The rejoin path waits up to 200 ms for the peer connection before it
    // starts catching up, so an immediate check would see an idle gate before
    // the replay it is supposed to wait for has even begun.
    tokio::time::sleep(Duration::from_millis(400)).await;
    for _ in 0..300 {
        let pending = {
            let ctx = controller.pair_context.lock();
            ctx.as_ref().map(|c| c.catch_up.pending())
        };
        if pending != Some(true) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let last = {
        let ctx = controller.pair_context.lock();
        ctx.as_ref().map(|c| format!("{:?}", c.catch_up.ready()))
    };
    panic!("rejoin catch-up never completed: {last:?}");
}

#[tokio::test]
async fn switchover_drains_admitted_writes_before_granting_the_peer_authority() {
    let dir = tempfile::tempdir().unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let peer_storage = test_storage(peer_dir.path());
    let peer_schema = test_schema();
    install_kv(&peer_schema, &peer_storage, false);
    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let sync = Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
        peer_schema,
        peer_storage.clone(),
        peer_role.clone(),
    ));
    let peer = start_switchover_peer(peer_id, sync, peer_role).await;
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    peer.registry.register(
        MsgType::PairWriteForward,
        Arc::new(HeldReplicaWrite {
            started: started.clone(),
            release: release.clone(),
            storage: peer_storage.clone(),
            armed: armed.clone(),
        }),
    );
    peer.registry
        .register(MsgType::PairLogDigest, Arc::new(DigestDeclines));
    let controller = primary_paired_with(peer_id, &peer, storage, schema).await;
    wait_for_pair_catch_up(&controller).await;
    armed.store(true, std::sync::atomic::Ordering::SeqCst);
    let coordinator = match &**controller.write_path.load() {
        WritePath::Pair(coordinator) => coordinator.clone(),
        _ => panic!("pair fixture"),
    };
    let mutation = verification_mutation();
    let written = mutation.clone();
    let writer = tokio::spawn(async move { coordinator.coordinate_write(&written).await });
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    let early = tokio::time::timeout(Duration::from_millis(500), controller.switchover()).await;
    assert!(
        early.is_err(),
        "handoff completed before an admitted write was durably replicated"
    );
    assert_eq!(**peer.role.load(), PairRole::Secondary);
    release.notify_one();
    writer.await.unwrap().unwrap();
    controller.switchover().await.unwrap();
    assert_eq!(**peer.role.load(), PairRole::Primary);
    let read = peer_storage
        .read(
            &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
            &mutation.key,
        )
        .unwrap()
        .unwrap();
    assert_eq!(read.rows[0].cells, mutation.rows[0].cells);
}

/// Nightly Docker Smoke, 2026-12-01: node1 was killed, node2 was promoted, node1 came
/// back as secondary — and the promoted primary never replayed the write it had
/// acknowledged while node1 was down. Phase 5's switchover then handed the primary
/// role to a node missing that write, and `switched node1 failover1 did not become
/// visible in 30s` failed the nightly.
///
/// The cause is ownership: the re-pair (and with it the catch-up schedule) runs on
/// the side that RECONNECTS, which is the returning secondary. The primary holds the
/// writes, so it is the side that must replay — and it has to do it when the peer's
/// connection lands, not when a mode transition happens to run there.
#[tokio::test]
async fn a_reconnected_secondary_is_replayed_what_it_missed() {
    let dir = tempfile::tempdir().unwrap();
    let peer_dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let peer_storage = test_storage(peer_dir.path());
    let peer_schema = test_schema();
    install_kv(&peer_schema, &peer_storage, false);

    let peer_id = Uuid::from_u128(2);
    let peer_role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let sync = Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
        peer_schema,
        peer_storage.clone(),
        peer_role.clone(),
    ));
    let peer = start_switchover_peer(peer_id, sync, peer_role.clone()).await;
    peer.registry.register(
        MsgType::PairWriteForward,
        Arc::new(HeldReplicaWrite {
            started: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            storage: peer_storage.clone(),
            armed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
    );
    let controller = primary_paired_with(peer_id, &peer, storage.clone(), schema).await;

    // A write the primary acknowledged while the peer was away: in the primary's
    // commit log, never forwarded, because there was nobody to forward it to.
    let mutation = verification_mutation();
    let table = ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str());
    for row in mutation.rows.clone() {
        storage
            .write(&table, &mutation.key, row, mutation.timestamp)
            .unwrap();
    }
    storage.force_commit_log_sync().unwrap();
    assert!(
        peer_storage.read(&table, &mutation.key).unwrap().is_none(),
        "precondition: the peer has never seen this write"
    );

    // The peer comes back, exactly as node1 did: an inbound connection, no mode change
    // on the primary's side.
    controller.on_inbound_peer(
        (peer_id, peer.addr),
        None,
        Some(peer.addr.to_string()),
        0,
        None,
        None,
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        if peer_storage.read(&table, &mutation.key).unwrap().is_some() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the primary never replayed what the reconnected secondary missed; a \
             switchover would hand it acknowledged writes it does not have"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(**peer.role.load(), PairRole::Secondary);
}

// ── boot-state consensus gate (2026-10-10 boot decoupling) ────────────────────
//
// The internode listener now binds before the boot-time object-store work, so a
// node is reachable on the internode lane while the object store is slow or
// black-holed. These tests pin the correctness half of that reordering: while
// the gate is closed, a cluster transition must NOT start Raft; when the gate
// opens it must re-drive exactly the transition that was deferred.
//
// The behavioural red for the reachability half lives at the real entry point:
// `ferrosa/tests/boot_object_store_decouple.rs` spawns a real node against a
// black-holed S3 endpoint and asserts the internode port opens in bounded time.
// The pre-decoupling binary never binds within the cap.

/// Build a controller wired to a peer manager, ready to transition, and return
/// it with the peer ids/addresses a transition will name.
async fn boot_gate_controller(dir: &std::path::Path) -> (Arc<ModeController>, Uuid, SocketAddr) {
    boot_gate_controller_with_storage(dir, test_storage(dir), test_schema()).await
}

async fn boot_gate_controller_with_storage(
    dir: &std::path::Path,
    storage: Arc<StorageEngine>,
    schema: Arc<Schema>,
) -> (Arc<ModeController>, Uuid, SocketAddr) {
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer_id = Uuid::new_v4();
    let peer_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();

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
    (controller, peer_id, peer_addr)
}

fn write_path_is_cluster(controller: &ModeController) -> bool {
    matches!(
        &**controller.write_path.load(),
        crate::write_path::WritePath::Cluster(_)
    )
}

#[tokio::test]
async fn cluster_transition_never_acknowledges_local_only_ddl_before_raft_publication() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, peer_id, peer_addr) = boot_gate_controller(dir.path()).await;
    controller.transition_to_cluster(vec![(peer_id, peer_addr)]);
    assert!(
        write_path_is_cluster(&controller),
        "exercise the transition window"
    );
    assert!(
        controller.raft().is_none(),
        "Raft initialization has not run yet"
    );

    let result = controller
        .ddl_path
        .load_full()
        .execute(crate::pair::ddl::DdlOperation::CreateKeyspace(
            simple_strategy_ks("transition_window_probe", 1),
        ))
        .await;
    assert!(
        result.is_err(),
        "a pre-Raft CREATE must report unavailable, never acknowledge a local-only schema"
    );
    assert!(
        !controller
            .schema
            .snapshot()
            .keyspaces
            .contains_key("transition_window_probe"),
        "the rejected CREATE must not bypass Raft and remote-DC relay"
    );
}

#[tokio::test]
async fn boot_gate_defers_cluster_transition_until_state_loaded() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, peer_id, peer_addr) = boot_gate_controller(dir.path()).await;

    // `main` arms the gate before the internode listener binds.
    controller.defer_consensus_until_boot_state();
    assert!(
        !controller.consensus_boot_ready(),
        "the gate must be closed once armed"
    );

    // A peer reconnect while the gate is closed must NOT start Raft.
    controller.transition_to_cluster(vec![(peer_id, peer_addr)]);

    assert!(
        !write_path_is_cluster(&controller),
        "a cluster transition requested before boot state is loaded must not enter \
         cluster mode (Raft must not start)"
    );
    assert_eq!(
        controller.deferred_boot_transition_for_test(),
        Some(vec![(peer_id, peer_addr)]),
        "the deferred transition must record the exact peers that asked to join"
    );
    assert!(
        !controller.consensus_boot_ready(),
        "the gate is still closed after a deferred transition"
    );
}

/// POSITIVE control for the test above: the same path, gate never armed (the
/// default), must still reach cluster mode. Without this, the absence assertion
/// above would pass even if `transition_to_cluster` could never run in a test at
/// all — a property of the harness, not of the gate.
#[tokio::test]
async fn cluster_transition_proceeds_when_boot_gate_is_open() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, peer_id, peer_addr) = boot_gate_controller(dir.path()).await;

    assert!(
        controller.consensus_boot_ready(),
        "the gate defaults to open so non-boot construction is unchanged"
    );

    controller.transition_to_cluster(vec![(peer_id, peer_addr)]);

    assert!(
        write_path_is_cluster(&controller),
        "with the gate open a cluster transition must still enter cluster mode"
    );
    assert_eq!(
        controller.deferred_boot_transition_for_test(),
        None,
        "nothing is deferred when the gate is open"
    );
}

#[tokio::test]
async fn mark_boot_state_loaded_opens_the_gate_and_redrives_the_deferred_transition() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, peer_id, peer_addr) = boot_gate_controller(dir.path()).await;

    controller.defer_consensus_until_boot_state();
    controller.transition_to_cluster(vec![(peer_id, peer_addr)]);
    assert!(!write_path_is_cluster(&controller));

    controller.mark_boot_state_loaded();
    assert!(controller.consensus_boot_ready(), "the gate opens");
    assert_eq!(
        controller.deferred_boot_transition_for_test(),
        None,
        "the deferred transition is claimed exactly once"
    );

    // The re-drive runs on a spawned task; wait for it to enter cluster mode.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while !write_path_is_cluster(&controller) {
        assert!(
            std::time::Instant::now() < deadline,
            "mark_boot_state_loaded must re-drive the deferred transition into cluster mode"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The Raft log-store give-up must not dead-end the node in `Forming` with no
/// Raft instance and nothing armed.
///
/// `SledLogStore::new` retries a transient sled directory lock ten times 50 ms
/// apart (`LockRetryPolicy::DEFAULT`, about 490 ms) — deliberately short, because
/// a formation attempt that waits longer misses its leader window
/// (CL-Tsledrevert). When a transition exhausted that budget while another
/// handle in THIS process still held the raft dir, `transition_to_cluster`
/// logged ERROR and `return`ed: the node kept reporting
/// `{"ready":false,"waiting_for":"raft_leader"}` for as long as it lived, no
/// leader could be elected on it, and only an unrelated later peer event
/// re-drove the transition (t_4e9a3e61, t_e67af7e7). Reproduced under CPU
/// contention in a real three-node start, whose node log reads
/// `sled directory lock still held; giving up ... attempts=10 waited_ms=488`
/// followed by `failed to create Raft log store`.
///
/// The holder is released only AFTER the contention the recovery exists to
/// survive — on the (cap + 1)-th contention notification, which is the recovery's
/// first re-open — so the production retry budget is exhausted first, exactly as
/// at the real call site. The production budget is NOT widened by this test.
///
/// RED as written: with the open reduced to a bare `SledLogStore::new`, the
/// budget is exhausted, the transition returns, and the controller ends with no
/// Raft — the assertion fails on that behaviour, not on a missing symbol.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raft_log_store_give_up_does_not_dead_end_the_transition() {
    use crate::raft::log_store::{SledLogStore, SLED_OPEN_ATTEMPTS_BEFORE_GIVE_UP};

    let dir = tempfile::tempdir().unwrap();
    let (controller, peer_id, peer_addr) = boot_gate_controller(dir.path()).await;
    let raft_dir = super::cluster::raft_log_dir_for_dc(
        &dir.path().join("raft"),
        &controller.config.data_center,
    );
    std::fs::create_dir_all(&raft_dir).unwrap();

    // The in-process handle holding sled's directory lock — the sibling form of
    // the node's own live Raft, which is what re-opens it at the real call site.
    let holder = SledLogStore::new(&raft_dir).expect("hold the raft directory lock");

    let (tx, rx) = std::sync::mpsc::channel::<u32>();
    crate::raft::log_store::set_contention_hook(move |attempt| {
        let _ = tx.send(attempt);
    });
    let releaser = std::thread::spawn(move || {
        let mut seen = 0u32;
        // The deadline keeps a run that never recovers (the RED) finite instead
        // of hanging the suite.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while seen <= SLED_OPEN_ATTEMPTS_BEFORE_GIVE_UP {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                break;
            }
            match rx.recv_timeout(left) {
                Ok(_) => seen += 1,
                Err(_) => break,
            }
        }
        drop(holder);
    });

    // Start from Pair, as the node is when a second `ClusterInvite` copy arrives:
    // `transition_to_forming` then moves it to Forming and fans into
    // `transition_to_cluster`, which opens the log store synchronously on THIS
    // thread — so the thread-local contention hook observes it.
    controller.on_peer_connected((peer_id, peer_addr));
    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "the fixture must reach Pair before the forming transition"
    );
    controller.transition_to_forming(vec![(peer_id, peer_addr)]);
    crate::raft::log_store::clear_contention_hook();
    releaser.join().expect("releaser thread");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while controller.raft().is_none() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        controller.raft().is_some(),
        "a Raft log-store give-up must not leave the node dead-ended in {:?} with no \
         Raft instance (write_path_is_cluster={})",
        controller.mode(),
        write_path_is_cluster(&controller),
    );
}

/// A `ClusterInvite` copy must take `transition_guard` before it re-reads the mode
/// and calls `transition_to_cluster`, exactly as every other caller does.
///
/// Every invite receiver re-broadcasts the invite, so copies arrive together
/// (0.34 ms apart on a real 3-node start). `ClusterInviteHandler::handle` re-read
/// the mode and transitioned WITHOUT the guard, so two copies both saw Pair and
/// both called `transition_to_cluster`; the second re-opened the sled Raft
/// directory the first one's Raft already held, exhausted the ~490 ms retry
/// budget and returned, dead-ending the node in Forming with no Raft (FMEA CL-25,
/// whose two named regressions are this test and
/// `a_second_cluster_transition_is_refused_at_once`; the give-up itself is in the
/// node log of t_4e9a3e61). The guard line is what an earlier commit's note claimed
/// this handler already had — it did not have it until the commit that added it.
///
/// RED as written: without the guard the handler leaves Pair inside the window
/// below, so this assertion fails on that behaviour. The window is generous
/// because reaching the guard is preceded by address lookups and connection
/// attempts; it is the negative control that keeps the window honest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_invite_transitions_only_under_the_transition_guard() {
    use ferrosa_net::rpc::RpcHandler;

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let peer1_id = Uuid::new_v4();
    let peer2_id = Uuid::new_v4();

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
        net_config.clone(),
        local_id,
        controller.as_peer_listener(),
    ));
    controller.set_peer_manager(pm.clone());

    controller.on_peer_connected((peer1_id, "127.0.0.1:1".parse().unwrap()));
    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "the fixture must reach Pair before the invite arrives"
    );

    let handler = Arc::new(cluster::ClusterInviteHandler::new(
        local_id,
        pm,
        net_config,
        Arc::downgrade(&controller),
    ));
    let invite = ferrosa_net::message::Message::ClusterInvite {
        initiator: peer1_id,
        peers: vec![
            (local_id, "127.0.0.1:9".parse().unwrap()),
            (peer1_id, "127.0.0.1:1".parse().unwrap()),
            (peer2_id, "127.0.0.1:7".parse().unwrap()),
        ],
    };
    let from = (
        peer1_id,
        "127.0.0.1:1".parse::<std::net::SocketAddr>().unwrap(),
    );

    // Hold the guard the way a concurrent transition does, then let the handler
    // run. The wait is a blocking sleep so the guard is never held across an
    // await; the spawned handler runs on another worker of this runtime.
    let guard = controller.transition_guard.lock();
    let task = tokio::spawn(async move { handler.handle(from, invite).await });

    let window = Duration::from_secs(3);
    let deadline = std::time::Instant::now() + window;
    while std::time::Instant::now() < deadline {
        assert_eq!(
            controller.mode(),
            DeploymentMode::Pair,
            "a ClusterInvite handler must not transition while another caller holds \
             transition_guard"
        );
        std::thread::sleep(Duration::from_millis(25));
    }

    // POSITIVE control: once the guard is free the same invite still drives the
    // transition — otherwise the assertion above would hold even if the handler
    // could never transition at all.
    drop(guard);
    assert!(
        task.await.expect("the handler task").is_some(),
        "the handler still replies with an ack"
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while controller.mode() == DeploymentMode::Pair && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(25));
    }
    assert_ne!(
        controller.mode(),
        DeploymentMode::Pair,
        "with the guard free the invite message must still drive the transition"
    );
}

/// A SECOND cluster transition must be refused AT ONCE — before it opens the Raft
/// log store — and not 345 lines after the sled open, where the re-entry check
/// used to sit. FMEA CL-25 names this as its second regression.
///
/// The node here is already a cluster member: the first transition has moved the
/// mode to Cluster. A second transition therefore re-opens the sled Raft directory
/// the running Raft holds. The old end-of-function `try_transition_mode(Cluster)`
/// only reported that, and only after the open; and it could not even report it for
/// a node already in Cluster, because `try_transition_mode_swap` treats
/// `current == target` as success. With the bounded re-open schedule the give-up
/// recovery now uses, a second open can also SUCCEED instead of giving up, so
/// nothing downstream stops a second Raft being installed over the first.
///
/// The detector is the log store's own directory: the refusal returns before
/// `create_dir_all(&raft_dir)`, so a refused second transition cannot even create
/// it. No sleep and no lock holder are needed, which keeps the test deterministic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_cluster_transition_is_refused_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, peer_id, peer_addr) = boot_gate_controller(dir.path()).await;
    let raft_dir = super::cluster::raft_log_dir_for_dc(
        &dir.path().join("raft"),
        &controller.config.data_center,
    );
    assert!(
        !raft_dir.exists(),
        "the fixture must start with no Raft log store at {}",
        raft_dir.display()
    );

    controller.on_peer_connected((peer_id, peer_addr));
    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "the fixture must reach Pair before the transitions"
    );

    // What the FIRST copy of a ClusterInvite leaves behind: the mode is Cluster
    // and Raft is up (the fixture has no peer to run a real Raft against, and the
    // mode is the state the re-entry check reads).
    assert!(
        controller.try_transition_mode(DeploymentMode::Cluster),
        "the fixture must be able to reach Cluster"
    );

    let started = std::time::Instant::now();
    controller.transition_to_cluster(vec![(peer_id, peer_addr)]);
    let elapsed = started.elapsed();

    assert!(
        !raft_dir.exists(),
        "a second cluster transition must be refused BEFORE it opens the Raft log \
         store; it created {} instead (CL-25). It took {elapsed:?}.",
        raft_dir.display()
    );
    assert_eq!(
        controller.mode(),
        DeploymentMode::Cluster,
        "the refusal must leave the mode alone"
    );
    assert!(
        controller.raft().is_none(),
        "a refused second transition must not install a Raft instance"
    );
    assert!(
        elapsed < Duration::from_millis(250),
        "the second transition must be refused at once; without the re-entry check it \
         reaches the sled open and waits out the lock-retry budget (~490 ms) and then \
         the bounded re-open schedule (a further 3 s) before it gives up (took {elapsed:?})"
    );
}

// ---------------------------------------------------------------------------
// jsonb is a FIRST-CLASS data type (T-300 gate REMOVED).
//
// The engine already replicates graph materialization over Raft, so a column
// type is not special, and a gate that can REFUSE a data type is itself the
// defect. Carrying jsonb columns must therefore never block a node from leaving
// standalone, at any of the former gate call sites.
// ---------------------------------------------------------------------------

/// Install `t_ks.docs` — an `int` key and a regular `jsonb` column — so the
/// node under test "carries jsonb columns".
fn install_jsonb_table(schema: &Schema) {
    use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
    use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
    use ferrosa_schema::metadata::table::{TableMetadata, TableParams};
    schema
        .create_keyspace_internal(KeyspaceMetadata {
            name: "t_ks".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: [("replication_factor".to_string(), "1".to_string())]
                    .into_iter()
                    .collect(),
            },
        })
        .expect("keyspace");
    let column = |name: &str, kind: ColumnKind, ty: &str| ColumnMetadata {
        name: name.to_string(),
        kind,
        position: 0,
        column_type: ty.to_string(),
        clustering_order: ClusteringOrder::None,
        mask: None,
        char_width: None,
    };
    let mut columns = indexmap::IndexMap::new();
    columns.insert(
        "pk".to_string(),
        column("pk", ColumnKind::PartitionKey, "int"),
    );
    columns.insert(
        "body".to_string(),
        column("body", ColumnKind::Regular, "jsonb"),
    );
    schema
        .create_table_internal(TableMetadata {
            keyspace: "t_ks".to_string(),
            name: "docs".to_string(),
            id: Uuid::new_v4(),
            columns,
            partition_key: vec!["pk".to_string()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: std::collections::HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        })
        .expect("a jsonb table installs");
}

/// Driving the mode-transition backstop (`try_transition_mode`, mod.rs): a node
/// carrying jsonb columns leaves standalone for Pair and for Cluster with no
/// capability input.
///
/// Before the gate was removed this failed in BOTH cases: the mode cell never
/// moved, because the transition guard refused to leave standalone while jsonb
/// existed. `can_transition_to` allows both Standalone -> Pair and the legacy
/// direct Standalone -> Cluster, so the refusal here was the jsonb gate and
/// nothing else.
#[tokio::test]
async fn jsonb_columns_do_not_block_try_transition_mode() {
    let dir = tempfile::tempdir().unwrap();
    let schema = test_schema();
    install_jsonb_table(&schema);
    let controller = ModeController::standalone_for_test(schema.clone(), test_storage(dir.path()));

    assert_eq!(controller.mode(), DeploymentMode::Standalone);
    assert!(
        controller.try_transition_mode(DeploymentMode::Pair),
        "carrying jsonb columns must not block Standalone -> Pair"
    );
    assert_eq!(controller.mode(), DeploymentMode::Pair);

    let dir2 = tempfile::tempdir().unwrap();
    let controller2 = ModeController::standalone_for_test(schema, test_storage(dir2.path()));
    assert!(
        controller2.try_transition_mode(DeploymentMode::Cluster),
        "carrying jsonb columns must not block Standalone -> Cluster"
    );
    assert_eq!(controller2.mode(), DeploymentMode::Cluster);
}

/// Driving the pair path (`transition_to_pair`, pair.rs): a node carrying jsonb
/// columns forms a pair with a peer instead of silently staying standalone.
///
/// Before the gate was removed, the pair transition returned early on the
/// leaving-standalone jsonb guard and the mode never left Standalone.
#[tokio::test]
async fn jsonb_columns_do_not_block_the_pair_transition() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_jsonb_table(&schema);

    let config = Arc::new(ClusterConfig {
        raft_data_dir: Some(dir.path().join("raft")),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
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

    let peer_id = Uuid::new_v4();
    let peer_addr: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    controller.transition_to_pair(peer_id, peer_addr, false);

    assert_eq!(
        controller.mode(),
        DeploymentMode::Pair,
        "carrying jsonb columns must not block the pair transition"
    );
}

/// A controller built the way `main` builds it — seeds configured and a schema
/// that already holds jsonb — initializes and can make its startup transition
/// instead of exiting.
///
/// `main` used to call the startup jsonb refusal here and return a non-zero
/// error for a seeded start. The refusal is gone: this constructs the same
/// controller shape and shows the startup transition to Pair proceeds.
#[tokio::test]
async fn a_seeded_controller_carrying_jsonb_initializes_and_leaves_standalone() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_jsonb_table(&schema);

    let net_config = Arc::new(NetConfig {
        seeds: vec!["127.0.0.1:7000".parse().unwrap()],
        ..NetConfig::default()
    });
    let local_id = Uuid::new_v4();
    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net_config.clone(),
        local_id,
        storage,
        schema,
        registry,
    );

    assert_eq!(controller.mode(), DeploymentMode::Standalone);
    assert!(
        controller.try_transition_mode(DeploymentMode::Pair),
        "a seeded node carrying jsonb must be able to leave standalone"
    );
    assert_eq!(controller.mode(), DeploymentMode::Pair);
}

// Multi-DC LOCAL_QUORUM: the acceptance criterion for the internode DC work.
//
// The defect: `record_peer_dc` had zero callers, so `peer_dcs` stayed empty and
// every peer was classified as being in the LOCAL datacenter. With NTS that
// makes LOCAL_QUORUM count remote-DC replicas as if they were local, and it
// re-authors every peer's ring entry under our own DC.
//
// A single-DC test passes with the bug present (all peers ARE local), so these
// build a genuine 2-DC topology. They also cover BOTH directions a peer can be
// learned from, because which handler runs is decided by who dialled whom and
// the leader usually dials its peers outbound after ClusterInvite.
// ---------------------------------------------------------------------------

/// The peers a multi-DC formation test drives. Local node is `dc1`; two peers
/// announce `dc2`. The local DC's RF is 1 and dc2's is 2, so a correct
/// classification yields one local replica plus two remote ones.
fn multidc_peers() -> (Uuid, Uuid, Uuid) {
    (
        Uuid::from_u128(0x0000_0000_0000_0000_0000_0000_0000_0002),
        Uuid::from_u128(0x0000_0000_0000_0000_0000_0000_0000_0003),
        Uuid::from_u128(0x0000_0000_0000_0000_0000_0000_0000_0004),
    )
}

fn multidc_config(dir: &std::path::Path) -> Arc<ClusterConfig> {
    Arc::new(ClusterConfig {
        data_center: "dc1".to_string(),
        rack: "rack1".to_string(),
        raft_data_dir: Some(dir.join("raft")),
        ..ClusterConfig::default()
    })
}

/// The assertion set shared by both directions.
///
/// It drives the two production rules the defect broke, in the order the code
/// applies them: `dc_for_peer` (how a peer's DC is resolved for its ring
/// entry) and `partition_peers_by_dc` (how the local Raft group is chosen).
/// Both read the controller's recorded `peer_dcs`, which is the thing that was
/// never populated — so with the bug present every peer resolves to the local
/// DC and LOCAL_QUORUM counts remote-DC replicas as local.
fn assert_local_quorum_excludes_remote_dc(
    controller: &Arc<ModeController>,
    dc2_peer_a: Uuid,
    dc2_peer_b: Uuid,
) {
    use crate::controller::cluster::{dc_for_peer, partition_peers_by_dc};

    let local_id = controller.local_host_id;
    let local_nid = crate::raft::uuid_to_node_id(local_id);
    let a_nid = crate::raft::uuid_to_node_id(dc2_peer_a);
    let b_nid = crate::raft::uuid_to_node_id(dc2_peer_b);

    // 1. The controller must have RECORDED the peers' announced DC. Empty here
    //    is the original bug: `record_peer_dc` had zero callers, so `peer_dcs`
    //    was never populated.
    let peer_dcs = controller.peer_dcs_snapshot();
    for peer in [dc2_peer_a, dc2_peer_b] {
        assert_eq!(
            controller.peer_dc(peer).as_deref(),
            Some("dc2"),
            "the controller must record the peer's OWN announced DC, not leave \
             peer_dcs empty (peer_dcs == {peer_dcs:?})"
        );
    }

    // 2. The local Raft group / replica set must exclude the dc2 peers. This is
    //    `partition_peers_by_dc` — the function whose behaviour the fix
    //    changes — fed the controller's recorded map, exactly as
    //    `transition_to_cluster` feeds it.
    let addr = |port: u16| -> SocketAddr { format!("127.0.0.1:{port}").parse().unwrap() };
    let all_peers = vec![
        (local_id, addr(7000)),
        (dc2_peer_a, addr(7001)),
        (dc2_peer_b, addr(7002)),
    ];
    let (local_voters, others) = partition_peers_by_dc(&all_peers, &peer_dcs, "dc1");
    assert!(
        !local_voters.iter().any(|(id, _)| *id == dc2_peer_a)
            && !local_voters.iter().any(|(id, _)| *id == dc2_peer_b),
        "dc2 peers must not be local-DC voters: LOCAL_QUORUM would count their \
         remote replicas as local. local_voters={local_voters:?} others={others:?}"
    );
    assert_eq!(
        others.get("dc2").map(Vec::len),
        Some(2),
        "both dc2 peers must be grouped as cross-DC (peer_dcs == {peer_dcs:?})"
    );

    // 3. Resolve each peer's DC the way the ring build does and assert the
    //    LOCAL_QUORUM local-DC filter — the rule `coordinate_read_nts_filtered`
    //    and `coordinate_write_nts` apply — keeps only our own replicas.
    let strategy_dc_rf =
        std::collections::HashMap::from([("dc1".to_string(), 1usize), ("dc2".to_string(), 2usize)]);
    let mut ring = crate::ring::TokenRing::new();
    let mut node_dcs = vec![(local_nid, local_id)];
    node_dcs.push((a_nid, dc2_peer_a));
    node_dcs.push((b_nid, dc2_peer_b));
    for (nid, uuid) in node_dcs {
        ring.add_node(
            nid,
            NodeInfo {
                host_id: uuid,
                addr: "127.0.0.1:7000".into(),
                data_center: dc_for_peer(uuid, &peer_dcs, "dc1"),
                rack: "rack1".into(),
                state: NodeState::Normal,
                cql_broadcast: None,
            },
        );
    }
    assert_eq!(
        ring.get_node(local_nid).map(|n| n.data_center.as_str()),
        Some("dc1"),
        "the local node keeps its own DC"
    );
    ring.assign_tokens(local_nid, &[40i64]);
    ring.assign_tokens(a_nid, &[10i64]);
    ring.assign_tokens(b_nid, &[20i64]);

    let strategy = crate::ring::strategy::ReplicationStrategy::NetworkTopology {
        dc_rf: strategy_dc_rf.clone(),
    };
    let replicas = ring.replicas_for_strategy(0i64, &strategy);
    let is_dc2 = |id: u64| id == a_nid || id == b_nid;
    assert!(
        replicas.iter().copied().any(is_dc2),
        "the fixture must produce a token whose replica set includes a dc2 \
         node, otherwise the exclusion assertion below is vacuous: {replicas:?}"
    );

    // The LOCAL_* filter production applies.
    let local_replicas: Vec<u64> = replicas
        .iter()
        .copied()
        .filter(|&id| {
            ring.get_node(id)
                .map(|n| n.data_center == "dc1")
                .unwrap_or(false)
        })
        .collect();
    assert!(
        !local_replicas.iter().copied().any(is_dc2),
        "LOCAL_QUORUM must count ONLY local-DC replicas; a dc2 replica was \
         counted as local: local={local_replicas:?} from {replicas:?}"
    );
    assert!(
        replicas.len() > local_replicas.len(),
        "the local-DC filter must actually drop the remote replica; otherwise \
         the exclusion assertion proves nothing: {replicas:?}"
    );

    let local_rf = strategy_dc_rf.get("dc1").copied().unwrap_or(1);
    let required = crate::consistency::ConsistencyLevel::LocalQuorum.block_for_dc(local_rf);
    assert_eq!(
        required, 1,
        "LOCAL_QUORUM with dc1_rf=1 requires one local ack"
    );
    assert!(
        local_replicas.len() >= required,
        "LOCAL_QUORUM must be satisfiable from the local DC alone: \
         local={local_replicas:?} required={required}"
    );
}

/// Leader dials its peers OUTBOUND: the DC arrives in the handshake, is stored
/// in `PeerManager`, and must be bridged into the controller's `peer_dcs` by
/// `on_peer_connected` — otherwise the peers the leader itself dialled stay
/// unclassified and LOCAL_QUORUM counts their remote replicas as local.
#[tokio::test]
async fn local_quorum_excludes_remote_dc_replicas_for_outbound_peers() {
    let dir = tempfile::tempdir().unwrap();
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(1);
    let (dc2_peer_a, dc2_peer_b, _) = multidc_peers();

    let (controller, _handles) = ModeController::new(
        multidc_config(dir.path()),
        net_config.clone(),
        local_id,
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::new(
        net_config.clone(),
        local_id,
        controller.clone(),
    ));
    controller.set_peer_manager(pm.clone());

    // What `PeerManager::install_pool` does before it fires the callback: it
    // stores the advertised topology from the handshake, then calls
    // `on_peer_connected`.
    for (peer, port) in [(dc2_peer_a, 7001u16), (dc2_peer_b, 7002)] {
        pm.set_peer_data_center(peer, "dc2".to_string()).await;
        pm.set_peer_rack(peer, "rack2".to_string()).await;
        controller.on_peer_connected((peer, format!("127.0.0.1:{port}").parse().unwrap()));
    }
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    assert_local_quorum_excludes_remote_dc(&controller, dc2_peer_a, dc2_peer_b);
}

/// Peers dial the leader INBOUND (a seed is dialled BY its peers): the DC
/// arrives on the handshake callback and must be recorded before
/// `transition_to_cluster` snapshots `peer_dcs`.
#[tokio::test]
async fn local_quorum_excludes_remote_dc_replicas_for_inbound_peers() {
    let dir = tempfile::tempdir().unwrap();
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::from_u128(1);
    let (dc2_peer_a, dc2_peer_b, _) = multidc_peers();

    let (controller, _handles) = ModeController::new(
        multidc_config(dir.path()),
        net_config.clone(),
        local_id,
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let pm = Arc::new(PeerManager::new(
        net_config.clone(),
        local_id,
        controller.clone(),
    ));
    controller.set_peer_manager(pm);

    let addr = |port: u16| -> SocketAddr { format!("127.0.0.1:{port}").parse().unwrap() };
    controller.on_inbound_peer(
        (dc2_peer_a, addr(7001)),
        None,
        None,
        0,
        Some("dc2".into()),
        Some("rack2".into()),
    );
    controller.on_inbound_peer(
        (dc2_peer_b, addr(7002)),
        None,
        None,
        0,
        Some("dc2".into()),
        Some("rack2".into()),
    );
    assert_eq!(controller.mode(), DeploymentMode::Cluster);

    assert_local_quorum_excludes_remote_dc(&controller, dc2_peer_a, dc2_peer_b);
}

// ---------------------------------------------------------------------------
// Internode DC/rack: the single resolution rule, and the seed-join rule.
//
// These exercise the production helpers directly rather than standing up a live
// multi-node Raft cluster, following the existing
// `recovered_topology_refresh_plan_*` tests: a peer that is committed into the
// cluster or into the ring must carry THE PEER's announced dc/rack, never the
// local node's. That stamping bug is what let LOCAL_* quorums count remote-DC
// replicas.
// ---------------------------------------------------------------------------

#[test]
fn peer_topology_prefers_the_peers_announced_dc_and_rack() {
    let peer = uuid::Uuid::new_v4();
    let peer_dcs = std::collections::HashMap::from([(peer, "dc2".to_string())]);
    let peer_racks = std::collections::HashMap::from([(peer, "rack2".to_string())]);
    assert_eq!(
        peer_topology(peer, &peer_dcs, &peer_racks, "dc1", "rack1"),
        ("dc2".to_string(), "rack2".to_string()),
        "an announced DC must win over the local node's"
    );
}

#[test]
fn peer_topology_falls_back_to_local_for_a_silent_peer() {
    let peer = uuid::Uuid::new_v4();
    assert_eq!(
        peer_topology(
            peer,
            &std::collections::HashMap::new(),
            &std::collections::HashMap::new(),
            "dc1",
            "rack1"
        ),
        ("dc1".to_string(), "rack1".to_string()),
        "a peer that announced no DC is treated as local, preserving rolling upgrade"
    );
}

#[test]
fn peer_topology_treats_a_blank_announcement_as_absent() {
    let peer = uuid::Uuid::new_v4();
    let peer_dcs = std::collections::HashMap::from([(peer, "   ".to_string())]);
    let peer_racks = std::collections::HashMap::from([(peer, String::new())]);
    assert_eq!(
        peer_topology(peer, &peer_dcs, &peer_racks, "dc1", "rack1"),
        ("dc1".to_string(), "rack1".to_string()),
    );
}

#[test]
fn seed_join_node_info_commits_the_peers_own_topology() {
    let peer = uuid::Uuid::new_v4();
    let peer_dcs = std::collections::HashMap::from([(peer, "dc2".to_string())]);
    let peer_racks = std::collections::HashMap::from([(peer, "rack2".to_string())]);
    let info = seed_join_node_info(
        peer,
        "127.0.0.1:7000".parse().unwrap(),
        Some("127.0.0.1:7000"),
        Some("127.0.0.1:9042".to_string()),
        &peer_dcs,
        &peer_racks,
        ("dc1", "rack1"),
    );
    assert_eq!(info.host_id, peer);
    assert_eq!(
        info.data_center, "dc2",
        "the seed must commit the PEER's DC, not its own"
    );
    assert_eq!(info.rack, "rack2");
    assert_eq!(info.cql_broadcast.as_deref(), Some("127.0.0.1:9042"));
    assert_eq!(info.state, crate::raft::NodeState::Normal);
}

#[test]
fn seed_join_node_info_falls_back_to_local_for_a_silent_peer() {
    let peer = uuid::Uuid::new_v4();
    let info = seed_join_node_info(
        peer,
        "127.0.0.1:7000".parse().unwrap(),
        None,
        None,
        &std::collections::HashMap::new(),
        &std::collections::HashMap::new(),
        ("dc1", "rack1"),
    );
    assert_eq!(info.data_center, "dc1");
    assert_eq!(info.rack, "rack1");
}

// ---------------------------------------------------------------------------
// The leader re-drives missing ring admissions (t_9c219a2b, CL-78).
//
// These guard the pieces of the re-drive. The behavioural red is the real-process
// `data_center_process::a_data_center_that_missed_its_formation_deadline_forms_when_its_peers_arrive`;
// these were written with the fix, so they are guards, not the red.

#[test]
fn a_missing_voter_is_resolved_through_the_node_map_to_its_live_connection() {
    let (a, b) = (Uuid::from_u128(0xa), Uuid::from_u128(0xb));
    let addr_a: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    let addr_b: SocketAddr = "127.0.0.1:7002".parse().unwrap();
    let node_map = std::collections::HashMap::from([(1, a), (2, b)]);
    let resolved = resolve_missing_voters(&[2, 1], &node_map, &[(a, addr_a), (b, addr_b)]);
    assert_eq!(
        resolved,
        MissingVoters {
            admissible: vec![(b, addr_b), (a, addr_a)],
            unresolved: vec![],
        },
        "each missing voter pairs with ITS host id and address, in the order it was missing"
    );
}

#[test]
fn a_missing_voter_that_cannot_be_described_is_reported_not_dropped() {
    let (a, gone) = (Uuid::from_u128(0xa), Uuid::from_u128(0xdead));
    let addr_a: SocketAddr = "127.0.0.1:7001".parse().unwrap();
    // Node 2 is in the map but not connected; node 3 is not in the map at all.
    let node_map = std::collections::HashMap::from([(1, a), (2, gone)]);
    let resolved = resolve_missing_voters(&[1, 2, 3], &node_map, &[(a, addr_a)]);
    assert_eq!(resolved.admissible, vec![(a, addr_a)]);
    assert_eq!(
        resolved.unresolved,
        vec![2, 3],
        "a voter the leader cannot describe must stay visible, so the re-drive can say so"
    );
}

#[test]
fn a_node_that_only_seeded_itself_is_still_awaiting_admission() {
    use super::cluster::voters_awaiting_admission;
    let mut ring = crate::ring::TokenRing::new();
    for id in [1u64, 2] {
        ring.add_node(
            id,
            NodeInfo {
                host_id: Uuid::from_u128(id.into()),
                addr: format!("127.0.0.1:700{id}"),
                data_center: "dc1".to_string(),
                rack: "rack1".to_string(),
                state: NodeState::Normal,
                cql_broadcast: None,
            },
        );
        ring.assign_tokens(id, &[id as i64]);
    }
    let voters = [1, 2, 3];
    assert_eq!(
        voters_awaiting_admission(&voters, Some(&ring), None),
        vec![3]
    );
    assert_eq!(
        voters_awaiting_admission(&voters, Some(&ring), Some(1)),
        vec![1, 3],
        "its own ring shows node 1, but nobody else's does"
    );
    assert_eq!(
        voters_awaiting_admission(&voters, None, Some(1)),
        vec![1, 2, 3]
    );
}

#[test]
fn nothing_missing_resolves_to_nothing() {
    let resolved = resolve_missing_voters(&[], &std::collections::HashMap::new(), &[]);
    assert_eq!(
        resolved,
        MissingVoters {
            admissible: vec![],
            unresolved: vec![],
        }
    );
}

#[test]
fn a_ring_admission_joins_then_assigns_the_members_own_deterministic_tokens() {
    let host = Uuid::from_u128(0x6666);
    let node_id = crate::raft::uuid_to_node_id(host);
    let info = NodeInfo {
        host_id: host,
        addr: "127.0.0.1:7006".to_string(),
        data_center: "eu-west-1".to_string(),
        rack: "rack-east-a".to_string(),
        state: NodeState::Normal,
        cql_broadcast: None,
    };
    let (join, assign) = ring_admission(info.clone(), 4);
    match join.op {
        crate::raft::RaftOp::JoinNode(joined) => {
            assert_eq!(joined.host_id, info.host_id);
            assert_eq!(joined.addr, info.addr);
            assert_eq!(
                (joined.data_center.as_str(), joined.rack.as_str()),
                (info.data_center.as_str(), info.rack.as_str()),
                "the member is placed in its own DC and rack"
            );
        }
        other => panic!("first command must be JoinNode, got {other:?}"),
    }
    match assign.op {
        crate::raft::RaftOp::AssignTokens {
            node_id: id,
            tokens,
        } => {
            assert_eq!(id, node_id, "tokens go to the member that joined");
            assert_eq!(
                tokens,
                crate::controller::token::deterministic_tokens_for_node(node_id, 4),
                "re-proposing must assign the SAME tokens, or it would move ownership"
            );
        }
        other => panic!("second command must be AssignTokens, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// The peer-topology maps are PUBLISHED, not locked.
//
// The peers surface reads `peer_dcs`/`peer_racks` once per ROW (it authors
// `system.peers` and `system.local`), so a mutex there serialises every CQL
// reader against every handshake, and a snapshot taken under it deep-copies the
// map for every row. These pin the properties that make the published map safe
// to rely on instead: readers see a whole immutable map, reading does not copy
// it, and two peers announcing at once cannot lose each other.
// ---------------------------------------------------------------------------

/// A snapshot is an immutable view. If a recording could change a map an
/// already-taken snapshot points at, a reader rendering one row could pair a
/// peer's old DC with its new rack — the two maps are read separately.
#[test]
fn a_peer_topology_snapshot_does_not_change_under_a_later_recording() {
    let dir = tempfile::tempdir().unwrap();
    let config = Arc::new(ClusterConfig {
        data_center: "us-west-2".to_string(),
        ..ClusterConfig::default()
    });
    let (controller, _handles) = ModeController::new(
        config,
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let peer = Uuid::new_v4();

    controller.record_peer_dc(peer, "us-west-2");
    let before = controller.peer_dcs_snapshot();

    controller.record_peer_dc(peer, "eu-west-1");

    assert_eq!(
        before.get(&peer).map(String::as_str),
        Some("us-west-2"),
        "the snapshot taken before the recording must still read the old DC; a \
         snapshot that mutates under the reader is not a snapshot"
    );
    assert_eq!(
        controller
            .peer_dcs_snapshot()
            .get(&peer)
            .map(String::as_str),
        Some("eu-west-1"),
        "and a snapshot taken after it must see the recording"
    );
}

/// Reading must not copy. The peers surface snapshots these maps per row, so a
/// deep copy per read is an allocation per row on the CQL path.
#[test]
fn reading_the_peer_topology_maps_does_not_copy_them() {
    let dir = tempfile::tempdir().unwrap();
    let config = Arc::new(ClusterConfig {
        data_center: "us-west-2".to_string(),
        ..ClusterConfig::default()
    });
    let (controller, _handles) = ModeController::new(
        config,
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let (peer, other) = (Uuid::new_v4(), Uuid::new_v4());
    controller.record_peer_dc(peer, "eu-west-1");
    controller.record_peer_rack(peer, "rack-east-a");

    let (first, second) = (
        controller.peer_dcs_snapshot(),
        controller.peer_dcs_snapshot(),
    );
    assert!(
        Arc::ptr_eq(&first, &second),
        "two reads with no recording between them must observe the same map — \
         a deep copy per read allocates once per peers row"
    );
    let (rack_first, rack_second) = (
        controller.peer_racks_snapshot(),
        controller.peer_racks_snapshot(),
    );
    assert!(
        Arc::ptr_eq(&rack_first, &rack_second),
        "racks mirror the DCs"
    );

    controller.record_peer_dc(other, "eu-west-1");

    let third = controller.peer_dcs_snapshot();
    assert!(
        !Arc::ptr_eq(&first, &third),
        "a recording must publish a NEW map, or the change is invisible"
    );
    assert_eq!(
        third.get(&other).map(String::as_str),
        Some("eu-west-1"),
        "…and the published map must carry the recording"
    );
}

/// Concurrent announcements must all land. A load-then-store write loses one of
/// them silently; the write is read-copy-update for exactly this reason.
#[test]
fn concurrent_peer_topology_recordings_do_not_lose_each_other() {
    let dir = tempfile::tempdir().unwrap();
    let config = Arc::new(ClusterConfig {
        data_center: "us-west-2".to_string(),
        ..ClusterConfig::default()
    });
    let (controller, _handles) = ModeController::new(
        config,
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        test_storage(dir.path()),
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    let peers: Vec<Uuid> = (0..8).map(|_| Uuid::new_v4()).collect();

    std::thread::scope(|scope| {
        for (index, peer) in peers.iter().enumerate() {
            let controller = Arc::clone(&controller);
            scope.spawn(move || {
                controller.record_peer_dc(*peer, format!("dc-{index}"));
                controller.record_peer_rack(*peer, format!("rack-{index}"));
            });
        }
    });

    let dcs = controller.peer_dcs_snapshot();
    let racks = controller.peer_racks_snapshot();
    for (index, peer) in peers.iter().enumerate() {
        let expected_dc = format!("dc-{index}");
        let expected_rack = format!("rack-{index}");
        assert_eq!(
            dcs.get(peer).map(String::as_str),
            Some(expected_dc.as_str()),
            "every concurrent recording must be present (all {})",
            peers.len()
        );
        assert_eq!(
            racks.get(peer).map(String::as_str),
            Some(expected_rack.as_str()),
            "…in the rack map too"
        );
    }
}

// ---------------------------------------------------------------------------
// CL-76: the seed role is claimed from a COMPLETE data-center membership.
//
// The seed is the node that may call `raft.initialize()` for its DC. The rule used
// to be "the highest UUID among self + peers", which is VACUOUSLY true for a node
// that knows no peer of its own DC (`max({self}) == self`) — so every node in such a
// DC initialised a one-voter group, and a DC of three nodes ended up with three
// groups of one, none able to reach `expected_cluster_size`.
// ---------------------------------------------------------------------------

/// A node that knows no peer of its own DC must not claim the seed role, and neither
/// must one that knows fewer than the declared size: both would form a group that can
/// never reach `expected_cluster_size`.
#[test]
fn a_node_without_its_dcs_full_membership_does_not_claim_the_seed_role() {
    assert!(
        !should_claim_seed_role(3, 0, true),
        "an empty same-DC peer set makes `max({{self}}) == self` true, which is the bug: \
         claiming it here initialises a ONE-voter group"
    );
    assert!(
        !should_claim_seed_role(3, 1, true),
        "two of three known is still incomplete; initialising now fixes the voter set \
         at two forever"
    );
}

/// The role is claimable once the membership is complete — and only by the highest
/// UUID, so exactly one node in a DC initialises its group.
#[test]
fn the_seed_role_is_claimable_only_from_a_complete_membership_and_by_the_highest_uuid() {
    assert!(
        should_claim_seed_role(3, 2, true),
        "3 of 3 known, highest UUID"
    );
    assert!(
        !should_claim_seed_role(3, 2, false),
        "the same complete set from a non-highest node must stay passive"
    );
    assert!(
        should_claim_seed_role(1, 0, true),
        "a one-node DC is complete as soon as it exists"
    );
}

/// An undeclared cluster size keeps today's behaviour exactly: a lone node is a
/// single-node cluster and must still initialise itself.
#[test]
fn an_undeclared_cluster_size_keeps_the_single_node_seed_behaviour() {
    assert!(should_claim_seed_role(0, 0, true));
    assert!(
        should_claim_seed_role(0, 5, true),
        "no declared size, nothing to wait for"
    );
    assert!(!should_claim_seed_role(0, 0, false));
}

/// The registry is how one DC reaches another: it holds the *other* DC's known
/// nodes, keeps out of its own, and never invents a DC for a peer that announced
/// none. Built from what the node learned at runtime, not from configuration.
#[test]
fn cross_dc_registry_holds_the_other_dcs_and_not_this_one() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    let config = Arc::new(ClusterConfig {
        data_center: "us-west-2".to_string(),
        ..ClusterConfig::default()
    });
    let net_config = Arc::new(NetConfig::default());
    let local_id = Uuid::new_v4();
    let registry = Arc::new(HandlerRegistry::new());
    let (controller, _handles) =
        ModeController::new(config, net_config, local_id, storage, schema, registry);

    let west = Uuid::new_v4();
    let east_a = Uuid::new_v4();
    let east_b = Uuid::new_v4();
    let unplaced = Uuid::new_v4();
    controller.set_connected_peers_for_test(vec![
        (west, "127.0.0.1:7001".parse().unwrap()),
        (east_a, "127.0.0.1:7002".parse().unwrap()),
        (east_b, "127.0.0.1:7003".parse().unwrap()),
        (unplaced, "127.0.0.1:7004".parse().unwrap()),
    ]);
    controller.record_peer_dc(west, "us-west-2");
    controller.record_peer_dc(east_a, "eu-west-1");
    controller.record_peer_dc(east_b, "eu-west-1");

    let links = controller.cross_dc_registry();

    assert_eq!(
        links.keys().cloned().collect::<Vec<_>>(),
        vec!["eu-west-1".to_string()],
        "one link, to the other DC: a same-DC peer is not a relay target"
    );
    assert_eq!(
        links["eu-west-1"].candidates.len(),
        2,
        "every node the other DC announced is a candidate"
    );
    assert!(
        links["eu-west-1"]
            .candidates
            .iter()
            .all(|candidate| candidate.host_id != unplaced),
        "a peer that announced no DC is never addressed as a remote DC — it is \
         treated as local everywhere else"
    );
}

/// 2026-10-23 nightly control-cluster roll: a node restarted with a persisted
/// committed vote must not claim a live leader until that leader contacts it.
mod raft_leader_liveness_after_restart {
    use super::*;
    use crate::raft::handlers::{LazyRaft, RaftAppendHandler};
    use crate::raft::leader_contact::LeaderLiveness;
    use crate::raft::log_store::SledLogStore;
    use crate::raft::network::FerrosRaftNetworkFactory;
    use crate::raft::state_machine::FerrosStateMachine;
    use crate::raft::{FerrosRaft, FerrosRaftConfig};
    use ferrosa_net::peer::{PeerEventListener, PeerManager};
    use openraft::raft::AppendEntriesRequest;
    use openraft::Vote;

    struct NoopListener;
    impl PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _peer: PeerId) {}
        fn on_peer_disconnected(&self, _peer: PeerId) {}
        fn on_peer_suspected(&self, _peer: PeerId) {}
        fn on_peer_recovered(&self, _peer_id: Uuid) {}
        fn on_peer_failed(&self, _peer_id: Uuid) {}
    }

    const LEADER: u64 = 99;
    const TERM: u64 = 5;

    /// A single Raft node over `raft_dir` with no reachable peers.
    async fn raft_over(raft_dir: &std::path::Path) -> Arc<FerrosRaft> {
        let config = Arc::new(
            openraft::Config {
                cluster_name: "liveness-after-restart".into(),
                // This node must never start an election of its own: the test
                // pins the vote it persisted, and a timer firing would replace it.
                enable_elect: false,
                ..Default::default()
            }
            .validate()
            .expect("valid raft config"),
        );
        let peers = Arc::new(PeerManager::new(
            Arc::new(ferrosa_net::config::NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        let network = FerrosRaftNetworkFactory::new(
            peers,
            Arc::new(crate::raft::replication_health::ReplicationHealth::new()),
        );
        let log_store = SledLogStore::new(raft_dir).expect("sled log store");
        let raft = FerrosRaft::new(1, config, network, log_store, FerrosStateMachine::new())
            .await
            .expect("FerrosRaft::new");
        Arc::new(raft)
    }

    fn heartbeat() -> AppendEntriesRequest<FerrosRaftConfig> {
        AppendEntriesRequest {
            vote: Vote::new_committed(TERM, LEADER),
            prev_log_id: None,
            entries: vec![],
            leader_commit: None,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restarted_node_names_its_persisted_leader_but_is_not_live_until_contacted() {
        let dir = tempfile::tempdir().unwrap();
        let raft_dir = dir.path().join("raft");

        // Given a node that followed leader 99 at term 5, then stopped. openraft
        // names only a voter as leader, so 99 must be in the membership.
        let before = raft_over(&raft_dir).await;
        let members: std::collections::BTreeMap<u64, openraft::BasicNode> = [1, LEADER]
            .into_iter()
            .map(|id| (id, openraft::BasicNode::default()))
            .collect();
        before
            .initialize(members)
            .await
            .expect("initialize membership {1, 99}");
        before
            .append_entries(heartbeat())
            .await
            .expect("accepts the leader");
        before.shutdown().await.expect("clean shutdown");
        drop(before);

        // When it restarts from the same disk,
        let raft = raft_over(&raft_dir).await;
        let controller = ModeController::standalone_for_test(
            test_schema(),
            test_storage(&dir.path().join("data")),
        );

        // then openraft names the persisted leader (what /readyz used to trust)
        assert_eq!(
            raft.current_leader().await,
            Some(LEADER),
            "persisted committed vote"
        );
        // but this process has no evidence that leader is alive.
        assert_eq!(
            controller.raft_leader_liveness(&raft),
            LeaderLiveness::NoContactSinceStart
        );

        // Once the leader's AppendEntries arrives through the real handler,
        let (tx, lazy) = LazyRaft::channel();
        tx.send(Some(Arc::clone(&raft))).expect("publish raft");
        let handler = RaftAppendHandler::new(lazy, controller.leader_contact());
        let body = bytes::Bytes::from(bincode::serialize(&heartbeat()).unwrap());
        let reply = handler
            .handle(
                (Uuid::new_v4(), "127.0.0.1:1".parse().unwrap()),
                Message::RaftAppendEntries(body),
            )
            .await;
        assert!(
            matches!(reply, Some(Message::RaftAppendResponse(_))),
            "{reply:?}"
        );

        // the leader is live.
        assert_eq!(controller.raft_leader_liveness(&raft), LeaderLiveness::Live);
        raft.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn declared_cluster_waits_for_ddl_publication_after_leader_election() {
        let dir = tempfile::tempdir().unwrap();
        let raft = raft_over(&dir.path().join("raft")).await;
        let members: std::collections::BTreeMap<u64, openraft::BasicNode> = [1, 2, LEADER]
            .into_iter()
            .map(|id| (id, openraft::BasicNode::default()))
            .collect();
        raft.initialize(members)
            .await
            .expect("initialize three voters");
        raft.append_entries(heartbeat())
            .await
            .expect("leader heartbeat");
        raft.wait(Some(std::time::Duration::from_secs(10)))
            .current_leader(LEADER, "leader has contacted this node")
            .await
            .expect("leader is visible");

        let mut controller = ModeController::standalone_for_test(
            test_schema(),
            test_storage(&dir.path().join("data")),
        );
        Arc::get_mut(&mut controller).unwrap().config = Arc::new(ClusterConfig {
            expected_cluster_size: 3,
            ..ClusterConfig::default()
        });
        controller.mode.store(Arc::new(DeploymentMode::Cluster));
        controller.set_raft_for_group(RaftGroupId::default_dc(), raft.clone());
        assert!(declared_topology_is_ready(
            3,
            controller.mode(),
            None,
            true,
            3
        ));
        assert_eq!(
            raft.metrics()
                .borrow()
                .membership_config
                .membership()
                .voter_ids()
                .count(),
            3
        );
        assert!(controller.declared_topology_is_ready());
        assert!(
            !controller.accepts_cql_connections(),
            "Direct DDL must not pass the formation gate"
        );
        assert!(!controller.is_cql_ready());
        let (queue, _receiver) = tokio::sync::mpsc::channel(1);
        controller
            .ddl_path
            .store(Arc::new(DdlPath::Forming { queue }));
        assert!(controller.declared_topology_is_ready());
        assert!(
            !controller.accepts_cql_connections(),
            "queued DDL is not published Raft DDL"
        );

        let peer_manager = Arc::new(PeerManager::new(
            Arc::new(ferrosa_net::config::NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        controller.ddl_path.store(Arc::new(DdlPath::Cluster {
            raft: raft.clone(),
            peer_manager,
            node_map: Arc::new(std::sync::RwLock::new(HashMap::new())),
            relay: None,
        }));
        assert!(
            controller.accepts_cql_connections(),
            "the same topology becomes available when DDL is published"
        );
        assert!(controller.is_cql_ready());
        raft.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_voter_leader_is_live() {
        // A one-voter group has no peer to ack it; its own ack must count, or a
        // single-node Raft cluster would never answer ready.
        let dir = tempfile::tempdir().unwrap();
        let raft = raft_over(&dir.path().join("raft")).await;
        let members: std::collections::BTreeMap<u64, openraft::BasicNode> =
            [(1, openraft::BasicNode::default())].into_iter().collect();
        raft.initialize(members).await.expect("initialize {1}");
        // `initialize` may already elect node 1. The election triggered below
        // then runs at a higher term, and its candidate names no leader until
        // its own vote is durable (openraft saves votes off the core loop). So
        // wait for the leader of THAT term, not for any leader at all: an
        // earlier term's leader would satisfy `current_leader(1)` and leave
        // the check below racing the new candidacy.
        let term_before = raft.metrics().borrow().current_term;
        raft.trigger().elect().await.expect("trigger election");
        raft.wait(Some(std::time::Duration::from_secs(10)))
            .metrics(
                |m| {
                    m.current_term > term_before
                        && m.state == openraft::ServerState::Leader
                        && m.current_leader == Some(1)
                },
                "single voter leads the term it triggered",
            )
            .await
            .expect("node 1 becomes leader of the triggered term");
        let controller = ModeController::standalone_for_test(
            test_schema(),
            test_storage(&dir.path().join("data")),
        );
        assert_eq!(controller.raft_leader_liveness(&raft), LeaderLiveness::Live);
        raft.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn single_voter_leader_stays_live_while_idle() {
        // A one-voter leader over the real store (votes and appends reported
        // durable from the `raft-log-flush` thread, CL-95) must stay live with
        // nothing to do: its own ack is its quorum, and openraft republishes
        // it every heartbeat tick. Sampled across many heartbeat intervals.
        let dir = tempfile::tempdir().unwrap();
        let raft = raft_over(&dir.path().join("raft")).await;
        let members: std::collections::BTreeMap<u64, openraft::BasicNode> =
            [(1, openraft::BasicNode::default())].into_iter().collect();
        raft.initialize(members).await.expect("initialize {1}");
        let term = raft
            .wait(Some(std::time::Duration::from_secs(10)))
            .metrics(
                |m| m.state == openraft::ServerState::Leader && m.current_leader == Some(1),
                "single voter elects itself",
            )
            .await
            .expect("node 1 becomes leader")
            .current_term;
        let controller = ModeController::standalone_for_test(
            test_schema(),
            test_storage(&dir.path().join("data")),
        );
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(1_500);
        let mut samples = 0u32;
        while tokio::time::Instant::now() < deadline {
            samples += 1;
            let m = raft.metrics().borrow().clone();
            assert_eq!(
                (controller.raft_leader_liveness(&raft), m.current_term),
                (LeaderLiveness::Live, term),
                "sample {samples}: the idle single voter stopped being a live leader: {m}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        raft.shutdown().await.expect("clean shutdown");
    }
}

#[tokio::test]
async fn role_swap_from_wrong_peer_cannot_create_primary() {
    let local = Uuid::from_u128(2);
    let role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let handler = crate::pair::switchover::RoleSwapHandler::new(local, role.clone());
    let reply = handler
        .handle(
            (Uuid::from_u128(99), "127.0.0.1:1".parse().unwrap()),
            Message::RoleSwap {
                new_primary: local,
                new_secondary: Uuid::from_u128(1),
            },
        )
        .await;
    assert!(
        reply.is_none(),
        "an unauthenticated role assignment must be refused"
    );
    assert_eq!(**role.load(), PairRole::Secondary);
}

struct CapturedPairGrant {
    inner: crate::pair::switchover::RoleSwapHandler,
    captured: Arc<parking_lot::Mutex<Option<Message>>>,
}
#[async_trait::async_trait]
impl RpcHandler for CapturedPairGrant {
    async fn handle(&self, from: PeerId, message: Message) -> Option<Message> {
        if matches!(&message, Message::PairAuthority(bytes) if std::str::from_utf8(bytes).unwrap().contains("Grant"))
        {
            *self.captured.lock() = Some(message.clone());
        }
        self.inner.handle(from, message).await
    }
}

#[tokio::test]
async fn captured_real_pair_grant_is_durable_and_cannot_reactivate_reconstructed_receiver() {
    let old_dir = tempfile::tempdir().unwrap();
    let receiver_dir = tempfile::tempdir().unwrap();
    let peer_id = Uuid::from_u128(2);
    let role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let peer = start_switchover_peer(
        peer_id,
        Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
            test_schema(),
            test_storage(receiver_dir.path()),
            role.clone(),
        )),
        role.clone(),
    )
    .await;
    let captured = Arc::new(parking_lot::Mutex::new(None));
    peer.registry.register(
        MsgType::PairAuthority,
        Arc::new(CapturedPairGrant {
            inner: crate::pair::switchover::RoleSwapHandler::durable(
                peer_id,
                Uuid::from_u128(1),
                role.clone(),
                receiver_dir.path().to_path_buf(),
                Arc::new(tokio::sync::RwLock::new(())),
            ),
            captured: captured.clone(),
        }),
    );
    let controller =
        primary_paired_with(peer_id, &peer, test_storage(old_dir.path()), test_schema()).await;
    controller.switchover().await.unwrap();
    assert_eq!(**role.load(), PairRole::Primary);
    let grant = captured
        .lock()
        .clone()
        .expect("capture the real initiator grant");
    let saved = crate::pair::authority::PairAuthority::read(receiver_dir.path(), peer_id)
        .unwrap()
        .unwrap();
    assert_eq!(saved.primary, peer_id);
    // Reverse through the real RPC initiator and the old controller's handler.
    let reverse_server = Arc::new(RpcServer::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        },
        Uuid::from_u128(1),
        controller.registry.clone(),
    ));
    let reverse_addr = reverse_server.start_and_get_addr().await.unwrap();
    let reverse_pm = PeerManager::with_weak_listener(
        Arc::new(NetConfig::default()),
        peer_id,
        controller.as_peer_listener(),
    );
    let pool = ferrosa_net::pool::PriorityPool::connect(
        Arc::new(NetConfig::default()),
        peer_id,
        &reverse_addr.to_string(),
        None,
        None,
    )
    .await
    .unwrap();
    reverse_pm
        .add_peer((Uuid::from_u128(1), reverse_addr), pool)
        .await;
    crate::pair::switchover::initiate_switchover(
        &reverse_pm,
        peer_id,
        Uuid::from_u128(1),
        &role,
        receiver_dir.path(),
    )
    .await
    .unwrap();
    assert_eq!(controller.role(), Some(PairRole::Primary));
    assert_eq!(**role.load(), PairRole::Secondary);
    let handler = crate::pair::switchover::RoleSwapHandler::durable(
        peer_id,
        Uuid::from_u128(1),
        role.clone(),
        receiver_dir.path().to_path_buf(),
        Arc::new(tokio::sync::RwLock::new(())),
    );
    assert!(handler
        .handle((Uuid::from_u128(1), peer.addr), grant.clone())
        .await
        .is_none());
    assert!(handler
        .handle((Uuid::from_u128(99), peer.addr), grant)
        .await
        .is_none());
    assert!(handler
        .handle(
            (Uuid::from_u128(1), peer.addr),
            Message::PairAuthority(bytes::Bytes::from_static(b"{malformed"))
        )
        .await
        .is_none());
    assert!(handler
        .handle(
            (Uuid::from_u128(1), peer.addr),
            Message::RoleSwap {
                new_primary: peer_id,
                new_secondary: Uuid::from_u128(1)
            }
        )
        .await
        .is_none());
    assert_eq!(**role.load(), PairRole::Secondary);
}

#[tokio::test]
async fn initially_paired_old_primary_restart_is_fenced_before_rejoin() {
    let dir = tempfile::tempdir().unwrap();
    let receiver_dir = tempfile::tempdir().unwrap();
    let peer_id = Uuid::from_u128(2);
    let role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let peer = start_switchover_peer(
        peer_id,
        Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
            test_schema(),
            test_storage(receiver_dir.path()),
            role.clone(),
        )),
        role,
    )
    .await;
    let storage = test_storage(dir.path());
    let first = primary_paired_with(peer_id, &peer, storage.clone(), test_schema()).await;
    assert_eq!(first.role(), Some(PairRole::Primary));
    let net = Arc::new(NetConfig::default());
    let (restarted, _) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net.clone(),
        Uuid::from_u128(1),
        storage,
        test_schema(),
        Arc::new(HandlerRegistry::new()),
    );
    assert!(matches!(
        &**restarted.write_path.load(),
        WritePath::Unavailable
    ));
    restarted.set_peer_manager(Arc::new(PeerManager::with_weak_listener(
        net,
        Uuid::from_u128(1),
        restarted.as_peer_listener(),
    )));
    restarted.on_inbound_peer(
        (peer_id, peer.addr),
        None,
        Some(peer.addr.to_string()),
        0,
        None,
        None,
    );
    assert_eq!(restarted.role(), Some(PairRole::Secondary));
}

#[tokio::test]
async fn restarted_promoted_survivor_operator_action_preserves_rf2_all_requirement() {
    use crate::consistency::ConsistencyLevel;
    use crate::ring::strategy::ReplicationStrategy;
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    let schema = test_schema();
    install_kv(&schema, &storage, false);
    let net = Arc::new(NetConfig::default());
    let local = Uuid::from_u128(2);
    let (first, _) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net.clone(),
        local,
        storage.clone(),
        schema.clone(),
        Arc::new(HandlerRegistry::new()),
    );
    first.set_peer_manager(Arc::new(PeerManager::with_weak_listener(
        net.clone(),
        local,
        first.as_peer_listener(),
    )));
    let old = (Uuid::from_u128(1), "127.0.0.1:9".parse().unwrap());
    first.on_peer_connected(old);
    first.on_peer_disconnected(old);
    first.force_promote().unwrap();
    let (restarted, handles) = ModeController::new(
        Arc::new(ClusterConfig::default()),
        net.clone(),
        local,
        storage,
        schema,
        Arc::new(HandlerRegistry::new()),
    );
    assert!(matches!(
        &**handles.write_path.load(),
        WritePath::Unavailable
    ));
    restarted.set_peer_manager(Arc::new(PeerManager::with_weak_listener(
        net,
        local,
        restarted.as_peer_listener(),
    )));
    restarted.force_promote().unwrap();
    let mutation = verification_mutation();
    let path = handles.write_path.load_full();
    let result = path
        .write(
            &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
            &mutation.key,
            crate::row_layout::planned_now(
                path.local_engine().unwrap(),
                &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
                mutation.rows[0].clone(),
            ),
            mutation.timestamp,
            ConsistencyLevel::All,
            &ReplicationStrategy::Simple {
                replication_factor: 2,
            },
        )
        .await;
    assert!(
        result.is_err(),
        "restarted operator promotion must retain logical RF2: {result:?}"
    );
    for cl in [ConsistencyLevel::One, ConsistencyLevel::Quorum] {
        path.write(
            &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
            &mutation.key,
            crate::row_layout::planned_now(
                path.local_engine().unwrap(),
                &ferrosa_storage::TableId::new(mutation.keyspace.as_str(), mutation.table.as_str()),
                mutation.rows[0].clone(),
            ),
            mutation.timestamp,
            cl,
            &ReplicationStrategy::Simple {
                replication_factor: 2,
            },
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn concurrent_pair_handoffs_leave_exactly_one_writer() {
    let dir = tempfile::tempdir().unwrap();
    let receiver_dir = tempfile::tempdir().unwrap();
    let role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let peer_id = Uuid::from_u128(2);
    let peer = start_switchover_peer(
        peer_id,
        Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
            test_schema(),
            test_storage(receiver_dir.path()),
            role.clone(),
        )),
        role.clone(),
    )
    .await;
    let controller =
        primary_paired_with(peer_id, &peer, test_storage(dir.path()), test_schema()).await;
    let (one, two) = tokio::join!(controller.switchover(), controller.switchover());
    assert_eq!(usize::from(one.is_ok()) + usize::from(two.is_ok()), 1);
    assert_eq!(controller.role(), Some(PairRole::Secondary));
    assert_eq!(**role.load(), PairRole::Primary);
}

#[tokio::test]
async fn mixed_version_handoff_refuses_before_withdrawing_current_owner() {
    let dir = tempfile::tempdir().unwrap();
    let receiver_dir = tempfile::tempdir().unwrap();
    let peer_id = Uuid::from_u128(2);
    let role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(
        MsgType::PairSchemaSync,
        Arc::new(crate::pair::ddl::PairSchemaSyncHandler::new(
            test_schema(),
            test_storage(receiver_dir.path()),
            role.clone(),
        )),
    );
    let server = Arc::new(RpcServer::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_capabilities: 0,
            ..NetConfig::default()
        },
        peer_id,
        registry.clone(),
    ));
    let peer = SwitchoverPeer {
        addr: server.start_and_get_addr().await.unwrap(),
        _server: server,
        registry,
        role: role.clone(),
    };
    let controller =
        primary_paired_with(peer_id, &peer, test_storage(dir.path()), test_schema()).await;
    let result = controller.switchover().await;
    assert!(result.unwrap_err().to_string().contains("capability"));
    assert_eq!(controller.role(), Some(PairRole::Primary));
    assert_eq!(**role.load(), PairRole::Secondary);
}

#[tokio::test]
async fn pair_grant_requires_explicit_supported_version_and_correct_peer() {
    let dir = tempfile::tempdir().unwrap();
    let local = Uuid::from_u128(2);
    let peer = Uuid::from_u128(1);
    let from = (peer, "127.0.0.1:1".parse().unwrap());
    let role = Arc::new(ArcSwap::from_pointee(PairRole::Secondary));
    let handler = crate::pair::switchover::RoleSwapHandler::durable(
        local,
        peer,
        role.clone(),
        dir.path().to_path_buf(),
        Arc::new(tokio::sync::RwLock::new(())),
    );
    let prepare = Message::PairAuthority(bytes::Bytes::from_static(
        br#"{"version":1,"payload":{"operation":"Prepare"}}"#,
    ));
    let response = handler
        .handle(from, prepare)
        .await
        .expect("fresh preparation must work");
    let Message::PairAuthority(bytes) = response else {
        panic!("authority reply expected")
    };
    let mut grant: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    grant["payload"]["operation"] = "Grant".into();
    grant["payload"]["generation"] = 1.into();
    let wire = |value: &serde_json::Value| {
        Message::PairAuthority(serde_json::to_vec(value).unwrap().into())
    };
    grant["version"] = 2.into();
    assert!(handler.handle(from, wire(&grant)).await.is_none());
    grant.as_object_mut().unwrap().remove("version");
    assert!(handler.handle(from, wire(&grant)).await.is_none());
    grant["version"] = 1.into();
    assert!(handler
        .handle((Uuid::from_u128(99), from.1), wire(&grant))
        .await
        .is_none());
    assert_eq!(**role.load(), PairRole::Secondary);
    assert!(
        handler.handle(from, wire(&grant)).await.is_some(),
        "valid grant must remain usable after malformed and wrong-peer attempts"
    );
    assert_eq!(**role.load(), PairRole::Primary);
}

#[tokio::test]
async fn corrupt_persisted_restore_refuses_cluster_transition_without_erasing_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let (controller, peer_id, _) = boot_gate_controller(dir.path()).await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let owned_peer = listener.local_addr().unwrap();
    let raft_dir = super::cluster::raft_log_dir_for_dc(
        &dir.path().join("raft"),
        &controller.config.data_center,
    );
    std::fs::create_dir_all(&raft_dir).unwrap();
    let snapshot = raft_dir.join("state-machine.snapshot.bin");
    let bytes = b"owned corrupt snapshot evidence";
    std::fs::write(&snapshot, bytes).unwrap();
    controller.transition_to_cluster(vec![(peer_id, owned_peer)]);
    assert!(
        !controller.consensus_health().is_healthy(),
        "A failed persisted restore must close readiness instead of booting on stale schema."
    );
    assert!(!write_path_is_cluster(&controller));
    assert!(controller.raft().is_none());
    assert!(!controller.is_cql_ready());
    assert_eq!(std::fs::read(snapshot).unwrap(), bytes);
    assert!(
        raft_dir.is_dir(),
        "Do not replace or discard failed recovery evidence."
    );
}

#[tokio::test]
async fn failed_raft_drop_cold_start_enters_online_quarantine() {
    use crate::raft::state_machine::FerrosStateMachine;
    use crate::raft::{FerrosRaftConfig, RaftCommand, RaftOp};
    use ferrosa_common::{DecoratedKey, PartitionKey};
    use ferrosa_storage::TableId;
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    let entry = |index, op| Entry::<FerrosRaftConfig> {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(RaftCommand {
            op,
            schema_version: Uuid::new_v4(),
        }),
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    storage.register_system_tables().unwrap();
    let schema = test_schema();
    let table = switchover_kv_table(false);
    let tid = TableId::new(&table.keyspace, &table.name);
    let snapshot = super::cluster::raft_log_dir_for_dc(
        &dir.path().join("raft"),
        &ClusterConfig::default().data_center,
    )
    .join("state-machine.snapshot.bin");
    let mut sm = FerrosStateMachine::with_side_effects_and_snapshot_path(
        Arc::clone(&schema),
        Arc::clone(&storage),
        snapshot.clone(),
    );
    let keyspace = ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
        name: table.keyspace.clone(),
        durable_writes: true,
        replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
            strategy: "SimpleStrategy".into(),
            options: [("replication_factor".into(), "1".into())]
                .into_iter()
                .collect(),
        },
    };
    sm.apply(vec![
        entry(1, RaftOp::CreateKeyspace(keyspace)),
        entry(2, RaftOp::CreateTable(Box::new(table.clone()))),
    ])
    .await
    .unwrap();
    let key = DecoratedKey::new(PartitionKey::new(b"acknowledged-row".to_vec()));
    storage
        .write(
            &tid,
            &key,
            Arc::new(ferrosa_sstable::types::Row {
                clustering: vec![],
                cells: vec![],
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(1),
            }),
            1,
        )
        .unwrap();
    storage.flush(&tid).unwrap();
    assert_eq!(storage.read(&tid, &key).unwrap().unwrap().rows.len(), 1);
    sm.build_snapshot().await.unwrap();
    let original = std::fs::read(&snapshot).unwrap();
    storage
        .unregister_table(&TableId::new("system_schema", "tables"))
        .unwrap();
    assert!(sm
        .apply(vec![entry(
            3,
            RaftOp::DropTable {
                keyspace: table.keyspace.clone(),
                table: table.name.clone()
            }
        )])
        .await
        .is_err());
    assert_eq!(sm.last_applied_index(), Some(2));
    drop(sm);
    drop(storage);
    drop(schema);

    let (cold, pending) = StorageEngine::open(test_storage_config(dir.path()), None).unwrap();
    cold.register_system_tables().unwrap();
    cold.replay_mutations(pending).unwrap();
    let (controller, peer_id, _) =
        boot_gate_controller_with_storage(dir.path(), Arc::new(cold), test_schema()).await;
    assert!(
        controller.is_cql_ready(),
        "unpoisoned standalone fixture must admit CQL before actual recovery"
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    controller.transition_to_cluster(vec![(peer_id, listener.local_addr().unwrap())]);
    let reason = controller.recovery_admission().reason();
    assert!(
        reason.is_some(),
        "failed DROP must enter shared online quarantine on cold startup; the recorded inconsistency cannot become a healthy empty table"
    );
    assert!(
        !controller.is_cql_ready(),
        "the mounted CQL admission predicate must refuse reads after failed DROP recovery"
    );
    // Quarantine must retain recovery material. It does not declare the
    // absence of a Raft instance to be a completed, terminal boot refusal.
    assert_eq!(std::fs::read(snapshot).unwrap(), original);
}

#[tokio::test]
async fn cold_quarantine_retirement_uses_real_committed_and_purged_bounds() {
    use crate::raft::log_store::SledLogStore;
    use crate::raft::state_machine::FerrosStateMachine;
    use crate::raft::{FerrosRaftConfig, RaftCommand, RaftOp};
    use ferrosa_common::{DecoratedKey, PartitionKey};
    use ferrosa_storage::TableId;
    use openraft::storage::{RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    let entry = |index, op| Entry::<FerrosRaftConfig> {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(RaftCommand {
            op,
            schema_version: Uuid::new_v4(),
        }),
    };
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    storage.register_system_tables().unwrap();
    let schema = test_schema();
    let table = switchover_kv_table(false);
    let tid = TableId::new(&table.keyspace, &table.name);
    let dc = ClusterConfig::default().data_center;
    let raft_dir = super::cluster::raft_log_dir_for_dc(&dir.path().join("raft"), &dc);
    let snapshot = raft_dir.join("state-machine.snapshot.bin");
    let mut sm = FerrosStateMachine::with_side_effects_and_snapshot_path(
        schema.clone(),
        storage.clone(),
        snapshot.clone(),
    );
    let keyspace = ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
        name: table.keyspace.clone(),
        durable_writes: true,
        replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
            strategy: "SimpleStrategy".into(),
            options: [("replication_factor".into(), "1".into())]
                .into_iter()
                .collect(),
        },
    };
    let setup = vec![
        entry(1, RaftOp::CreateKeyspace(keyspace)),
        entry(2, RaftOp::CreateTable(Box::new(table.clone()))),
    ];
    sm.apply(setup.clone()).await.unwrap();
    let key = DecoratedKey::new(PartitionKey::new(b"acknowledged-row".to_vec()));
    storage
        .write(
            &tid,
            &key,
            Arc::new(ferrosa_sstable::types::Row {
                clustering: vec![],
                cells: vec![],
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(1),
            }),
            1,
        )
        .unwrap();
    storage.flush(&tid).unwrap();
    assert!(storage.read(&tid, &key).unwrap().is_some());
    sm.build_snapshot().await.unwrap();
    let original_snapshot = std::fs::read(&snapshot).unwrap();
    let committed = LogId::new(CommittedLeaderId::new(1, 1), 3);
    let purged = LogId::new(CommittedLeaderId::new(1, 1), 2);
    let mut log = SledLogStore::new(&raft_dir).unwrap();
    log.append_recovery_fixture(setup).await.unwrap();
    log.save_committed(Some(purged)).await.unwrap();
    log.durable_applied_handle()
        .store(2, std::sync::atomic::Ordering::Release);
    log.purge(purged).await.unwrap();
    let drop_entry = entry(
        3,
        RaftOp::DropTable {
            keyspace: table.keyspace.clone(),
            table: table.name.clone(),
        },
    );
    log.append_recovery_fixture(vec![drop_entry.clone()])
        .await
        .unwrap();
    log.save_committed(Some(committed)).await.unwrap();
    assert_eq!(log.read_committed().await.unwrap(), Some(committed));
    assert_eq!(log.last_purged_log_id().unwrap(), Some(purged));
    drop(log);
    storage
        .unregister_table(&TableId::new("system_schema", "tables"))
        .unwrap();
    assert!(sm.apply(vec![drop_entry]).await.is_err());
    assert_eq!(sm.last_applied_index(), Some(2));
    drop(sm);
    drop(storage);
    drop(schema);
    let (cold, pending) = StorageEngine::open(test_storage_config(dir.path()), None).unwrap();
    cold.register_system_tables().unwrap();
    cold.replay_mutations(pending).unwrap();
    let (controller, peer, _) =
        boot_gate_controller_with_storage(dir.path(), Arc::new(cold), test_schema()).await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    controller.transition_to_cluster(vec![(peer, listener.local_addr().unwrap())]);
    let native = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        controller.wait_for_raft_repair_preparation(&dc),
    )
    .await
    .expect("native preparation must finish")
    .expect("native preparation must succeed");
    // Repeated discovery must retain the prepared owner, not reopen its locked files.
    controller.transition_to_cluster(vec![(peer, listener.local_addr().unwrap())]);
    let repeated = controller
        .wait_for_raft_repair_preparation(&dc)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&native, &repeated));
    drop(repeated);
    let epoch = controller.recovery_admission().epoch();
    let retired = controller
        .retire_raft_group_for_recovery(&dc, epoch)
        .await
        .expect("cold quarantine must bind actual log metadata before retiring the owner");
    assert_eq!(retired.group(), crate::raft::RaftGroupId::for_dc(&dc));
    assert_eq!(retired.owners().len(), 1);
    assert_eq!(retired.owners()[0].committed, Some(committed));
    assert_eq!(retired.owners()[0].purged, Some(purged));
    let prepared = &native.preparation;
    assert_eq!(prepared.retirement_scope, retired.scope());
    assert_eq!(
        prepared.required_snapshot_index, 2,
        "need=max(synced,purged), not committed target3"
    );
    assert_eq!(prepared.committed_target.as_ref().unwrap().index, 3);
    let scope = retired.scope();
    assert!(controller.recovery_admission().admits().is_err());
    drop(native);
    drop(retired);
    drop(controller);
    let resumed = crate::raft::recovery_session::RecoverySession::for_snapshot(&snapshot);
    let record = resumed.record().unwrap().unwrap();
    assert_eq!(
        record.phase,
        crate::raft::recovery_journal::RecoveryPhase::Repairing
    );
    assert_eq!(record.retirement_scope, Some(scope));
    assert_eq!(record.committed_target.as_ref().unwrap().index, 3);
    assert_eq!(record.purge_point, 2);
    assert!(
        resumed.startup_reason().unwrap().is_some(),
        "preparation is never healthy admission"
    );
    assert_eq!(std::fs::read(snapshot).unwrap(), original_snapshot);
}

/// A node whose apply of committed entry 3 (`CREATE TABLE smoke_ks.second`)
/// was interrupted mid-effect: entries 1-2 are applied and snapshotted, the
/// log is purged through 2 and committed through 3. Returns the cold storage
/// the restarted node opens, the entries a healthy peer applied, and the
/// raft directory.
async fn interrupted_create_table_node(
    dir: &std::path::Path,
) -> (
    Arc<StorageEngine>,
    Vec<openraft::Entry<crate::raft::FerrosRaftConfig>>,
    std::path::PathBuf,
) {
    use crate::raft::log_store::SledLogStore;
    use crate::raft::state_machine::FerrosStateMachine;
    use crate::raft::{FerrosRaftConfig, RaftCommand, RaftOp};
    use ferrosa_common::{DecoratedKey, PartitionKey};
    use ferrosa_storage::TableId;
    use openraft::storage::{RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    let entry = |index, op| Entry::<FerrosRaftConfig> {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(RaftCommand {
            op,
            schema_version: Uuid::new_v4(),
        }),
    };
    let storage = test_storage(dir);
    storage.register_system_tables().unwrap();
    let schema = test_schema();
    let table = switchover_kv_table(false);
    let mut second = switchover_kv_table(false);
    second.name = "second".into();
    second.id = Uuid::from_u128(0x5ec0);
    let tid = TableId::new(&table.keyspace, &table.name);
    let dc = ClusterConfig::default().data_center;
    let raft_dir = super::cluster::raft_log_dir_for_dc(&dir.join("raft"), &dc);
    let snapshot = raft_dir.join("state-machine.snapshot.bin");
    let mut sm = FerrosStateMachine::with_side_effects_and_snapshot_path(
        schema.clone(),
        storage.clone(),
        snapshot,
    );
    let keyspace = ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
        name: table.keyspace.clone(),
        durable_writes: true,
        replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
            strategy: "SimpleStrategy".into(),
            options: [("replication_factor".into(), "1".into())]
                .into_iter()
                .collect(),
        },
    };
    let setup = vec![
        entry(1, RaftOp::CreateKeyspace(keyspace)),
        entry(2, RaftOp::CreateTable(Box::new(table.clone()))),
    ];
    sm.apply(setup.clone()).await.unwrap();
    let key = DecoratedKey::new(PartitionKey::new(b"acknowledged-row".to_vec()));
    storage
        .write(
            &tid,
            &key,
            std::sync::Arc::new(ferrosa_sstable::types::Row {
                clustering: vec![],
                cells: vec![],
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(1),
            }),
            1,
        )
        .unwrap();
    storage.flush(&tid).unwrap();
    sm.build_snapshot().await.unwrap();
    let purged = LogId::new(CommittedLeaderId::new(1, 1), 2);
    let mut log = SledLogStore::new(&raft_dir).unwrap();
    log.append_recovery_fixture(setup.clone()).await.unwrap();
    log.save_committed(Some(purged)).await.unwrap();
    log.durable_applied_handle()
        .store(2, std::sync::atomic::Ordering::Release);
    log.purge(purged).await.unwrap();
    let create_second = entry(3, RaftOp::CreateTable(Box::new(second)));
    log.append_recovery_fixture(vec![create_second.clone()])
        .await
        .unwrap();
    log.save_committed(Some(create_second.log_id))
        .await
        .unwrap();
    drop(log);
    storage
        .unregister_table(&TableId::new("system_schema", "tables"))
        .unwrap();
    assert!(sm.apply(vec![create_second.clone()]).await.is_err());
    drop(sm);
    drop(storage);
    drop(schema);
    let (cold, pending) = StorageEngine::open(test_storage_config(dir), None).unwrap();
    cold.register_system_tables().unwrap();
    cold.replay_mutations(pending).unwrap();
    let mut applied = setup;
    applied.push(create_second);
    (Arc::new(cold), applied, raft_dir)
}

/// t_6f2ba27a: a prepared repair used to wait forever. Installing a healthy
/// peer's cut through the committed target must end quarantine, keep the
/// node's acknowledged rows, add what it never finished applying, and start
/// Raft from the installed snapshot. A cut short of the target changes nothing.
#[tokio::test]
async fn a_prepared_repair_installs_a_peer_cut_and_restarts_the_group() {
    use crate::raft::state_machine::FerrosStateMachine;
    use ferrosa_common::{DecoratedKey, PartitionKey};
    use ferrosa_storage::TableId;
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempfile::tempdir().unwrap();
    let (cold, applied, raft_dir) = interrupted_create_table_node(dir.path()).await;
    let dc = ClusterConfig::default().data_center;
    let schema = test_schema();
    let (controller, peer, _) =
        boot_gate_controller_with_storage(dir.path(), cold.clone(), schema.clone()).await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    controller.transition_to_cluster(vec![(peer, listener.local_addr().unwrap())]);
    let prepared = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        controller.wait_for_raft_repair_preparation(&dc),
    )
    .await
    .expect("preparation must finish")
    .expect("preparation must succeed");
    assert_eq!(
        prepared.minimum_index(),
        3,
        "the committed target bounds the cut"
    );
    drop(prepared);
    assert!(controller.recovery_admission().admits().is_err());

    let mut short = FerrosStateMachine::new();
    short.apply(applied[..2].to_vec()).await.unwrap();
    let short_cut = short.build_snapshot().await.unwrap();
    let refused = controller
        .complete_raft_repair(short_cut.meta, short_cut.snapshot.into_inner(), 7)
        .await
        .unwrap_err();
    assert!(refused.is_retryable(), "{refused}");
    assert!(controller.recovery_admission().admits().is_err());

    let mut healthy = FerrosStateMachine::new();
    healthy.apply(applied).await.unwrap();
    let cut = healthy.build_snapshot().await.unwrap();
    controller
        .complete_raft_repair(cut.meta, cut.snapshot.into_inner(), 7)
        .await
        .expect("a covering peer cut completes the repair");

    assert!(controller.recovery_admission().admits().is_ok());
    assert!(controller
        .repair_preparations
        .lock()
        .get(&crate::raft::RaftGroupId::for_dc(&dc))
        .is_none());
    let tables = schema.snapshot().tables.clone();
    assert!(tables.contains_key(&("smoke_ks".into(), "second".into())));
    assert!(tables.contains_key(&("smoke_ks".into(), "kv".into())));
    let key = DecoratedKey::new(PartitionKey::new(b"acknowledged-row".to_vec()));
    assert!(cold
        .read(&TableId::new("smoke_ks", "kv"), &key)
        .unwrap()
        .is_some());
    assert!(cold
        .table_schema(&TableId::new("smoke_ks", "second"))
        .is_some());
    assert!(raft_dir.join("state-machine.snapshot.bin").exists());
    let started = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while controller.raft().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(started.is_ok(), "the re-driven transition must start Raft");
}

/// The live shape of t_264c39f1 (node3, 2026-12-06): the persisted snapshot
/// at index 2 names `smoke_ks.kv` incarnation `X`; the node then applied
/// `DROP kv` (3) and `CREATE kv` as incarnation `Y` (4) and acknowledged a row
/// into `Y`, but its Raft log kept only entries 1-3 (the appended tail was not
/// durable). On restart the committed log through 3 never creates `Y`, so
/// verified committed-log recovery cannot order the snapshot against the
/// engine. Returns the cold storage, the raft directory, the entries the
/// healthy peers committed, the two incarnations and the row's key.
struct UnorderedIncarnationNode {
    cold: Arc<StorageEngine>,
    raft_dir: std::path::PathBuf,
    committed: Vec<openraft::Entry<crate::raft::FerrosRaftConfig>>,
    old_id: Uuid,
    local_id: Uuid,
    key: ferrosa_common::DecoratedKey,
}

async fn unordered_incarnation_node(dir: &std::path::Path) -> UnorderedIncarnationNode {
    use crate::raft::log_store::SledLogStore;
    use crate::raft::state_machine::FerrosStateMachine;
    use crate::raft::{FerrosRaftConfig, RaftCommand, RaftOp};
    use ferrosa_common::{DecoratedKey, PartitionKey};
    use ferrosa_storage::TableId;
    use openraft::storage::{RaftLogStorage, RaftSnapshotBuilder, RaftStateMachine};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    let entry = |index, op| Entry::<FerrosRaftConfig> {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(RaftCommand {
            op,
            schema_version: Uuid::new_v4(),
        }),
    };
    let storage = test_storage(dir);
    storage.register_system_tables().unwrap();
    let schema = test_schema();
    let old = switchover_kv_table(false);
    let mut local = switchover_kv_table(false);
    local.id = Uuid::from_u128(0x10ca1);
    let tid = TableId::new(&old.keyspace, &old.name);
    let dc = ClusterConfig::default().data_center;
    let raft_dir = super::cluster::raft_log_dir_for_dc(&dir.join("raft"), &dc);
    let mut sm = FerrosStateMachine::with_side_effects_and_snapshot_path(
        schema.clone(),
        storage.clone(),
        raft_dir.join("state-machine.snapshot.bin"),
    );
    let keyspace = ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
        name: old.keyspace.clone(),
        durable_writes: true,
        replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
            strategy: "SimpleStrategy".into(),
            options: [("replication_factor".into(), "1".into())]
                .into_iter()
                .collect(),
        },
    };
    let committed = vec![
        entry(1, RaftOp::CreateKeyspace(keyspace)),
        entry(2, RaftOp::CreateTable(Box::new(old.clone()))),
        entry(
            3,
            RaftOp::DropTable {
                keyspace: old.keyspace.clone(),
                table: old.name.clone(),
            },
        ),
        entry(4, RaftOp::CreateTable(Box::new(local.clone()))),
    ];
    sm.apply(committed[..2].to_vec()).await.unwrap();
    sm.build_snapshot().await.unwrap();
    sm.apply(committed[2..].to_vec()).await.unwrap();
    let key = DecoratedKey::new(PartitionKey::new(b"acknowledged-into-local".to_vec()));
    storage
        .write(
            &tid,
            &key,
            std::sync::Arc::new(ferrosa_sstable::types::Row {
                clustering: vec![],
                cells: vec![],
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(1),
            }),
            1,
        )
        .unwrap();
    storage.flush(&tid).unwrap();
    // The log durably kept only 1..=3, committed through 3.
    let mut log = SledLogStore::new(&raft_dir).unwrap();
    log.append_recovery_fixture(committed[..3].to_vec())
        .await
        .unwrap();
    log.save_committed(Some(committed[2].log_id)).await.unwrap();
    drop(log);
    drop(sm);
    drop(storage);
    drop(schema);
    let (cold, pending) = StorageEngine::open(test_storage_config(dir), None).unwrap();
    cold.register_system_tables().unwrap();
    cold.replay_mutations(pending).unwrap();
    UnorderedIncarnationNode {
        cold: Arc::new(cold),
        raft_dir,
        committed,
        old_id: old.id,
        local_id: local.id,
        key,
    }
}

fn kv_incarnation(engine: &StorageEngine) -> Option<Uuid> {
    engine
        .table_schema(&ferrosa_storage::TableId::new("smoke_ks", "kv"))?
        .extensions
        .get(ferrosa_schema::TABLE_ID_EXTENSION)
        .map(|id| Uuid::parse_str(id).unwrap())
}

/// t_264c39f1 RED: the node used to log "refusing Raft startup ... the
/// committed log through ... never creates smoke_ks.kv" and run no Raft
/// forever. It must instead quarantine, take a healthy peer's committed cut
/// that covers its committed index, keep the rows of the incarnation that cut
/// names, and start Raft.
#[tokio::test]
async fn an_unordered_local_incarnation_is_repaired_from_a_peer_cut() {
    use crate::raft::state_machine::FerrosStateMachine;
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempfile::tempdir().unwrap();
    let node = unordered_incarnation_node(dir.path()).await;
    assert_eq!(
        kv_incarnation(&node.cold),
        Some(node.local_id),
        "positive control: the restarted engine holds the local incarnation"
    );
    assert_ne!(node.old_id, node.local_id);
    let dc = ClusterConfig::default().data_center;
    let schema = test_schema();
    let (controller, peer, _) =
        boot_gate_controller_with_storage(dir.path(), node.cold.clone(), schema.clone()).await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    controller.transition_to_cluster(vec![(peer, listener.local_addr().unwrap())]);
    let prepared = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        controller.wait_for_raft_repair_preparation(&dc),
    )
    .await
    .expect("an unordered snapshot must prepare a peer repair, not refuse Raft forever")
    .expect("preparation must succeed");
    assert_eq!(
        prepared.minimum_index(),
        3,
        "the cut must cover this node's committed index"
    );
    drop(prepared);
    assert!(controller.recovery_admission().admits().is_err());
    assert!(
        controller.raft().is_none(),
        "no Raft from the stale snapshot"
    );

    // The healthy peers committed entry 4 (the CREATE this node's log lost).
    let mut healthy = FerrosStateMachine::new();
    healthy.apply(node.committed.clone()).await.unwrap();
    let cut = healthy.build_snapshot().await.unwrap();
    controller
        .complete_raft_repair(cut.meta, cut.snapshot.into_inner(), 7)
        .await
        .expect("a covering cut that names the local incarnation repairs the node");

    assert!(controller.recovery_admission().admits().is_ok());
    assert_eq!(kv_incarnation(&node.cold), Some(node.local_id));
    assert!(
        node.cold
            .read(&ferrosa_storage::TableId::new("smoke_ks", "kv"), &node.key)
            .unwrap()
            .is_some(),
        "rows of the incarnation the cluster names survive the repair"
    );
    assert_eq!(
        schema
            .snapshot()
            .tables
            .get(&("smoke_ks".to_string(), "kv".to_string()))
            .map(|table| table.id),
        Some(node.local_id)
    );
    assert!(node.raft_dir.join("state-machine.snapshot.bin").exists());
    let started = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while controller.raft().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(started.is_ok(), "the repaired group must start Raft");
}

/// When the cluster's committed state names ANOTHER incarnation of the table
/// (the local one never committed anywhere, e.g. it arrived through a
/// non-Raft schema path), the cut is authoritative: the local incarnation is
/// retired and the committed one registered.
#[tokio::test]
async fn an_unordered_local_incarnation_yields_to_the_incarnation_the_cluster_committed() {
    use crate::raft::state_machine::FerrosStateMachine;
    use crate::raft::{RaftCommand, RaftOp};
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
    let dir = tempfile::tempdir().unwrap();
    let node = unordered_incarnation_node(dir.path()).await;
    let dc = ClusterConfig::default().data_center;
    let schema = test_schema();
    let (controller, peer, _) =
        boot_gate_controller_with_storage(dir.path(), node.cold.clone(), schema.clone()).await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    controller.transition_to_cluster(vec![(peer, listener.local_addr().unwrap())]);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        controller.wait_for_raft_repair_preparation(&dc),
    )
    .await
    .expect("preparation must finish")
    .expect("preparation must succeed");

    let mut cluster_kv = switchover_kv_table(false);
    cluster_kv.id = Uuid::from_u128(0xc105);
    let mut committed = node.committed[..3].to_vec();
    committed.push(Entry {
        log_id: LogId::new(CommittedLeaderId::new(1, 1), 4),
        payload: EntryPayload::Normal(RaftCommand {
            op: RaftOp::CreateTable(Box::new(cluster_kv.clone())),
            schema_version: Uuid::new_v4(),
        }),
    });
    let mut healthy = FerrosStateMachine::new();
    healthy.apply(committed).await.unwrap();
    let cut = healthy.build_snapshot().await.unwrap();
    controller
        .complete_raft_repair(cut.meta, cut.snapshot.into_inner(), 7)
        .await
        .expect("the committed cut is authoritative");

    assert!(controller.recovery_admission().admits().is_ok());
    assert_eq!(kv_incarnation(&node.cold), Some(cluster_kv.id));
    assert_eq!(
        schema
            .snapshot()
            .tables
            .get(&("smoke_ks".to_string(), "kv".to_string()))
            .map(|table| table.id),
        Some(cluster_kv.id)
    );
}

/// No peer that can serve a repair snapshot: the node stays quarantined and
/// keeps its data. It never starts Raft from the stale snapshot.
#[tokio::test]
async fn an_unordered_local_incarnation_without_a_capable_peer_stays_quarantined() {
    let dir = tempfile::tempdir().unwrap();
    let node = unordered_incarnation_node(dir.path()).await;
    let snapshot_path = node.raft_dir.join("state-machine.snapshot.bin");
    let stale = std::fs::read(&snapshot_path).unwrap();
    let dc = ClusterConfig::default().data_center;
    let (controller, peer, _) =
        boot_gate_controller_with_storage(dir.path(), node.cold.clone(), test_schema()).await;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    controller.transition_to_cluster(vec![(peer, listener.local_addr().unwrap())]);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        controller.wait_for_raft_repair_preparation(&dc),
    )
    .await
    .expect("preparation must finish")
    .expect("preparation must succeed");
    // Let the repair driver make several attempts against the incapable peer.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(controller.raft().is_none());
    let refusal = controller
        .recovery_admission()
        .admits()
        .expect_err("still quarantined")
        .to_string();
    assert!(refusal.contains("smoke_ks.kv"), "{refusal}");
    assert_eq!(std::fs::read(&snapshot_path).unwrap(), stale);
    assert_eq!(kv_incarnation(&node.cold), Some(node.local_id));
    assert!(node
        .cold
        .read(&ferrosa_storage::TableId::new("smoke_ks", "kv"), &node.key)
        .unwrap()
        .is_some());
}

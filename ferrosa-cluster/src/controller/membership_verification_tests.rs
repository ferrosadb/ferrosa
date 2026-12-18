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

//! Real Raft/TCP regression for late initial membership topology publication.
use crate::{
    config::ClusterConfig,
    controller::{ModeController, ModeControllerHandles},
    raft::uuid_to_node_id,
};
use ferrosa_net::{
    config::NetConfig,
    peer::{PeerEventListener, PeerManager},
    pool::PriorityPool,
    rpc::{server::RpcServer, HandlerRegistry},
};
use ferrosa_storage::{
    engine::{StorageEngine, StorageEngineConfig},
    CommitLogConfig, CompactionConfig,
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use uuid::Uuid;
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
    let storage = Arc::new(StorageEngine::new(config, None).unwrap());
    // Exercise the same canonical projection authority as real node startup.
    storage.register_system_tables().unwrap();
    storage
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

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _: (Uuid, SocketAddr)) {}
    fn on_peer_disconnected(&self, _: (Uuid, SocketAddr)) {}
    fn on_peer_suspected(&self, _: (Uuid, SocketAddr)) {}
    fn on_peer_recovered(&self, _: Uuid) {}
    fn on_peer_failed(&self, _: Uuid) {}
}
struct Node {
    controller: Arc<ModeController>,
    _handles: ModeControllerHandles,
    server: Arc<RpcServer>,
    pm: Arc<PeerManager>,
    id: Uuid,
    addr: SocketAddr,
    schema: Arc<ferrosa_schema::Schema>,
    dir: tempfile::TempDir,
}
fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
impl Node {
    fn transition(&self, peers: Vec<(Uuid, SocketAddr)>) {
        let _guard = self.controller.transition_guard.lock();
        self.controller.transition_to_cluster(peers);
    }
    async fn start(id: Uuid) -> Self {
        Self::start_with(id, 5, false).await
    }
    async fn start_with(id: Uuid, expected: usize, auto_join: bool) -> Self {
        Self::start_in(tempfile::tempdir().unwrap(), id, expected, auto_join).await
    }
    /// Stop this node and return a copy of its data directory, for
    /// [`Self::start_in`]. A copy, because in this process the stopped node's
    /// handlers keep its Raft log open, and the log takes one owner.
    async fn stop(self) -> tempfile::TempDir {
        // The controller does not stop Raft, which would keep voting and keep the
        // log directory locked.
        if let Some(raft) = self.controller.raft() {
            raft.shutdown().await.expect("stop this node's Raft");
        }
        self.controller.shutdown().await;
        self.server.shutdown(Duration::from_millis(50)).await;
        let copy = tempfile::tempdir().unwrap();
        copy_tree(self.dir.path(), copy.path());
        copy
    }
    async fn start_in(dir: tempfile::TempDir, id: Uuid, expected: usize, auto_join: bool) -> Self {
        let config = Arc::new(ClusterConfig {
            expected_cluster_size: expected,
            auto_join,
            num_tokens: 2,
            raft_data_dir: Some(dir.path().join("raft")),
            raft_heartbeat_ms: 100,
            raft_election_timeout_min_ms: 400,
            raft_election_timeout_max_ms: 800,
            ..ClusterConfig::default()
        });
        let net = Arc::new(test_net_config());
        let registry = Arc::new(HandlerRegistry::new());
        let storage = test_storage(dir.path());
        use ferrosa_net::codec::MsgType;
        registry.register(MsgType::Ping, Arc::new(ferrosa_net::rpc::PingHandler));
        registry.register(
            MsgType::MutationForward,
            Arc::new(crate::MutationForwardHandler::new(storage.clone())),
        );
        registry.register(
            MsgType::RepairMerkleRequest,
            Arc::new(crate::repair::rpc::RepairMerkleHandler::new(
                storage.clone(),
            )),
        );
        registry.register(
            MsgType::RepairFetchRequest,
            Arc::new(crate::repair::rpc::RepairFetchHandler::new(storage.clone())),
        );
        registry.register(
            MsgType::RepairApplyRequest,
            Arc::new(crate::repair::rpc::RepairApplyHandler::new(storage.clone())),
        );
        let schema = test_schema();
        let (controller, handles) = ModeController::new(
            config,
            net.clone(),
            id,
            storage,
            Arc::clone(&schema),
            registry.clone(),
        );
        let pm = Arc::new(PeerManager::new(net.clone(), id, Arc::new(NoopListener)));
        controller.set_peer_manager(pm.clone());
        let server = Arc::new(RpcServer::new((*net).clone(), id, registry));
        let addr = server.start_and_get_addr().await.unwrap();
        Self {
            controller,
            _handles: handles,
            server,
            pm,
            id,
            addr,
            schema,
            dir,
        }
    }
}

/// Connect every node to every other before the production transition is
/// invoked explicitly.
async fn dial_all(nodes: &[Node]) {
    for source in nodes {
        let mut connected = Vec::new();
        for target in nodes {
            if source.id == target.id {
                continue;
            }
            let pool = PriorityPool::connect(
                Arc::new(test_net_config()),
                source.id,
                &target.addr.to_string(),
                None,
                None,
            )
            .await
            .unwrap();
            source.pm.add_peer((target.id, target.addr), pool).await;
            source.controller.register_peer_in_raft_node_map(target.id);
            connected.push((target.id, target.addr));
        }
        source.controller.connected_peers.store(Arc::new(connected));
    }
}

/// Holds `schema`'s lifecycle lock on a thread of its own until dropped. A node
/// with this schema applies no DDL entry; joins and token entries do not need it.
struct DdlApplyHold {
    release: std::sync::mpsc::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl DdlApplyHold {
    fn new(schema: Arc<ferrosa_schema::Schema>) -> Self {
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (taken, is_taken) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let _held = schema.lifecycle_write();
            taken.send(()).expect("the test waits for the lock");
            // Ends on a message or when the sender is dropped.
            let _ended = released.recv();
        });
        is_taken.recv().expect("the holder thread takes the lock");
        Self {
            release,
            thread: Some(thread),
        }
    }
}
impl Drop for DdlApplyHold {
    fn drop(&mut self) {
        // An error means the thread has already ended, and the lock is free.
        let _already_ended = self.release.send(());
        if let Some(thread) = self.thread.take() {
            thread.join().expect("the holder thread must not panic");
        }
    }
}

/// Poll `condition` until it holds; `false` if it does not within `budget`.
async fn eventually(budget: Duration, mut condition: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + budget;
    while !condition() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    true
}

/// t_3c5eef9f. A DDL does not wait for a voter that is down, so a voter that
/// comes back must apply what it missed before it serves clients. Otherwise a
/// client that connects to it is told that a keyspace created long ago does not
/// exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_returning_node_accepts_no_clients_until_it_has_applied_the_ddl_it_missed() {
    const MISSED: &str = "created_while_away";
    let mut nodes = Vec::new();
    for id in 1..=3u128 {
        nodes.push(Node::start_with(Uuid::from_u128(id), 3, false).await);
    }
    dial_all(&nodes).await;
    for node in &nodes {
        node.transition((**node.controller.connected_peers.load()).clone());
    }
    let formed = eventually(Duration::from_secs(30), || {
        nodes.iter().all(|n| n.controller.accepts_cql_connections())
    })
    .await;
    assert!(formed, "setup: the cluster formed");

    let leader = nodes[0]
        .controller
        .raft()
        .and_then(|raft| raft.metrics().borrow().current_leader)
        .expect("a formed cluster has a leader");
    let away = nodes
        .iter()
        .position(|n| uuid_to_node_id(n.id) != leader)
        .expect("a follower");
    let away_id = nodes[away].id;
    let departed = nodes.remove(away);
    let dir = departed.stop().await;
    // Stopping the listener leaves accepted connections alive in this shared
    // runtime. Close those lanes as a real process exit would. Keep the Raft
    // voter and its node-map entry until dial_all reconnects the same host.
    for node in &nodes {
        node.pm.remove_peer(away_id).await;
    }

    let leading = nodes
        .iter()
        .find(|n| uuid_to_node_id(n.id) == leader)
        .expect("the leader is still up");
    leading
        .controller
        .ddl_path
        .load_full()
        .execute(crate::pair::ddl::DdlOperation::CreateKeyspace(
            ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
                name: MISSED.to_string(),
                durable_writes: true,
                replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: std::collections::HashMap::from([(
                        "replication_factor".to_string(),
                        "3".to_string(),
                    )]),
                },
            },
        ))
        .await
        .expect("two of three voters commit a DDL");
    let missed_index = leading
        .controller
        .raft()
        .and_then(|raft| raft.metrics().borrow().last_applied)
        .expect("the leader applied the DDL")
        .index;

    nodes.push(Node::start_in(dir, away_id, 3, false).await);
    let back = nodes.last().expect("the node that came back");
    let hold = DdlApplyHold::new(Arc::clone(&back.schema));
    dial_all(&nodes).await;
    back.transition((**back.controller.connected_peers.load()).clone());
    let stored = eventually(Duration::from_secs(30), || {
        back.controller.declared_topology_is_ready()
            && back
                .controller
                .raft()
                .is_some_and(|raft| raft.metrics().borrow().last_log_index >= Some(missed_index))
    })
    .await;
    assert!(
        stored,
        "setup: the node rejoined and has the missed DDL (index {missed_index}) in its log: \
         mode {:?}, raft {:?}",
        back.controller.mode(),
        back.controller.raft().map(|raft| {
            let m = raft.metrics().borrow().clone();
            (m.state, m.current_leader, m.last_log_index, m.last_applied)
        })
    );
    assert!(
        !back.schema.snapshot().keyspaces.contains_key(MISSED),
        "setup: it has not applied the missed DDL"
    );

    // "Never opens" has no event, so it is watched for a while. Before the fix
    // the node opened as soon as it had published its DDL path.
    let opened_early = eventually(Duration::from_secs(5), || {
        back.controller.accepts_cql_connections()
    })
    .await;
    drop(hold);
    let opened = eventually(Duration::from_secs(30), || {
        back.controller.accepts_cql_connections()
    })
    .await;
    let caught_up = back.schema.snapshot().keyspaces.contains_key(MISSED);
    for node in nodes {
        node.stop().await;
    }
    assert!(
        !opened_early,
        "the node accepted clients before it had applied a DDL committed while it was away"
    );
    assert!(opened, "the node accepts clients once it has caught up");
    assert!(caught_up, "and it has the keyspace by then");
}

/// CL-78: a leader whose own ring admission was lost must still be admitted.
///
/// Each node seeds its own entry into its local ring, and that entry is never
/// replicated. The proposal that replicates it is made once, at the leader
/// check, so leadership moving at that moment loses it. The node that then
/// leads finds itself in its own ring, sees nobody missing, and completes,
/// while every other node waits for it for good. Here every node drops that
/// one proposal, so whichever leads is the one nobody else has.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_leader_whose_own_admission_was_lost_is_still_admitted_everywhere() {
    let mut nodes = Vec::new();
    for id in 1..=3u128 {
        let node = Node::start_with(Uuid::from_u128(id), 3, false).await;
        node.controller
            .lose_own_admission
            .store(true, std::sync::atomic::Ordering::Release);
        nodes.push(node);
    }
    dial_all(&nodes).await;
    for node in &nodes {
        node.transition((**node.controller.connected_peers.load()).clone());
    }
    let routes_to = |node: &Node| {
        node.controller
            .token_ring()
            .map_or(0, |ring| ring.replicas(42, 3).len())
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let complete = loop {
        let complete = nodes
            .iter()
            .all(|node| node.controller.accepts_cql_connections() && routes_to(node) == 3);
        if complete || tokio::time::Instant::now() >= deadline {
            break complete;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let observed: Vec<_> = nodes
        .iter()
        .map(|node| {
            (
                node.id,
                node.controller.accepts_cql_connections(),
                routes_to(node),
            )
        })
        .collect();
    for node in &nodes {
        node.controller.shutdown().await;
        node.server.shutdown(Duration::from_millis(50)).await;
    }
    assert!(
        complete,
        "every node must route to all three and accept clients (id, accepts, replicas): {observed:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn verification_membership_late_initial_five_publish_complete_routing() {
    let mut nodes = Vec::new();
    for id in 1..=5u128 {
        nodes.push(Node::start(Uuid::from_u128(id)).await);
    }
    // The seed's captured transition view is deliberately the original three;
    // connected_peers is the complete view the late-initialization loop sees.
    // auto_join=false prevents reconnect-driven admissions from hiding a
    // missing authoritative seed topology (formation is explicitly configured).
    dial_all(&nodes).await;
    for (i, node) in nodes.iter().enumerate() {
        let mut peers = (**node.controller.connected_peers.load()).clone();
        if i == 4 {
            peers.truncate(2);
        }
        node.transition(peers);
    }
    let expected: std::collections::BTreeSet<_> =
        nodes.iter().map(|n| uuid_to_node_id(n.id)).collect();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let mut ready_with_incomplete_routing;
    let complete = loop {
        ready_with_incomplete_routing = nodes.iter().any(|node| {
            node.controller.accepts_cql_connections()
                && node
                    .controller
                    .token_ring()
                    .is_none_or(|ring| ring.replicas(42, 5).len() != 5)
        });
        if ready_with_incomplete_routing {
            break false;
        }
        let complete = nodes.iter().all(|node| {
            node.controller.accepts_cql_connections()
                && node.controller.token_ring().is_some_and(|ring| {
                    ring.node_ids()
                        .into_iter()
                        .collect::<std::collections::BTreeSet<_>>()
                        == expected
                        && ring.replicas(42, 5).len() == 5
                })
        });
        if complete || tokio::time::Instant::now() >= deadline {
            break complete;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    let observed: Vec<_> = nodes
        .iter()
        .map(|node| {
            let voters = node.controller.raft().map(|raft| {
                raft.metrics()
                    .borrow()
                    .membership_config
                    .membership()
                    .voter_ids()
                    .count()
            });
            let ring = node.controller.token_ring();
            (
                node.id,
                voters,
                node.controller.accepts_cql_connections(),
                ring.as_ref().map(|r| r.node_ids().len()),
                ring.as_ref().map(|r| r.replicas(42, 5).len()),
            )
        })
        .collect();
    for node in &nodes {
        node.controller.shutdown().await;
        node.server.shutdown(Duration::from_millis(50)).await;
    }
    assert!(
        complete,
        "five ready voters must have five routable replicas (unsafe admission={ready_with_incomplete_routing}): {observed:?}"
    );
}

/// A slow disk must not cost a healthy leader its leadership.
///
/// Every raft log fsync and vote save on all three nodes takes 700 ms, while a
/// writer keeps the log busy. The leader must keep its term and every node
/// must keep seeing it: no `ForwardToLeader`, no leader change, and a
/// leadership check (`get_read_log_id`: one heartbeat round through the core
/// to a quorum, without `ensure_linearizable`'s wait for the apply, which a
/// slow fsync delays by design) confirmed within the election timeout. One
/// round gives each follower a single heartbeat interval to answer, so a busy
/// machine can lose a round under a healthy leader: a failed round is asked
/// again after 20 ms, as the leadership hand-off does. A node
/// whose Raft core waits for its own fsync handles no heartbeat, vote or
/// replication reply meanwhile, so a 700 ms fsync is enough to trip
/// CheckQuorum (0.75 x 800 ms) and step the leader down.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial(sled_global_lock)]
async fn a_slow_raft_fsync_does_not_cost_the_leader_its_leadership() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("openraft=info,ferrosa_cluster::raft=info")
        .with_test_writer()
        .try_init();
    const FSYNC: Duration = Duration::from_millis(700);
    const ELECTION_TIMEOUT_MAX_MS: u64 = 800;
    const RUN: Duration = Duration::from_secs(6);
    let mut nodes = Vec::new();
    for id in 31..=33 {
        nodes.push(Node::start_with(Uuid::from_u128(id), 3, true).await);
    }
    mesh(&nodes).await;
    for n in &nodes {
        n.transition((**n.controller.connected_peers.load()).clone());
    }
    assert!(wait_ready(&nodes, 3).await, "three nodes must be ready");
    let raft0 = nodes[0].controller.raft().unwrap();
    let leader_id = raft0.current_leader().await.unwrap();
    let leader = nodes
        .iter()
        .find(|n| uuid_to_node_id(n.id) == leader_id)
        .unwrap();
    let raft = leader.controller.raft().unwrap();
    let term = raft.metrics().borrow().current_term;
    let info = leader
        .controller
        .token_ring()
        .unwrap()
        .get_node(leader_id)
        .unwrap()
        .clone();

    for n in &nodes {
        crate::raft::log_store::FsyncDelay::set(n.dir.path(), FSYNC);
    }
    let writer = {
        let raft = raft.clone();
        let schema = leader.controller.schema.clone();
        tokio::spawn(async move {
            let start = tokio::time::Instant::now();
            let (mut ok, mut failed) = (0u32, Vec::new());
            while start.elapsed() < RUN {
                let cmd = crate::raft::RaftCommand {
                    op: crate::raft::RaftOp::UpdateNodeInfo(info.clone()),
                    schema_version: schema.snapshot().version,
                };
                // A write that never returns is a failure too, not a hang.
                match tokio::time::timeout(Duration::from_secs(5), raft.client_write(cmd)).await {
                    Ok(Ok(_)) => ok += 1,
                    Ok(Err(e)) => failed.push(e.to_string()),
                    Err(_) => failed.push("client_write did not return in 5 s".into()),
                }
            }
            (ok, failed)
        })
    };
    let start = tokio::time::Instant::now();
    let mut worst_quorum_ack_ms = 0u64;
    let mut worst_leader_check = Duration::ZERO;
    let mut leader_check_errors = Vec::new();
    let mut next_check = start;
    let mut seen_leaders = std::collections::BTreeSet::new();
    let mut seen_terms = std::collections::BTreeSet::new();
    while start.elapsed() < RUN {
        for n in &nodes {
            let m = n.controller.raft().unwrap().metrics().borrow().clone();
            seen_leaders.insert(m.current_leader);
            seen_terms.insert(m.current_term);
            if n.id == leader.id {
                worst_quorum_ack_ms =
                    worst_quorum_ack_ms.max(m.millis_since_quorum_ack.unwrap_or(u64::MAX));
            }
        }
        if tokio::time::Instant::now() >= next_check {
            let t = tokio::time::Instant::now();
            let deadline = t + Duration::from_millis(ELECTION_TIMEOUT_MAX_MS);
            let mut lost_rounds = Vec::new();
            // Bounded by the deadline; each lost round waits 20 ms.
            let confirmed = loop {
                match tokio::time::timeout_at(deadline, raft.get_read_log_id()).await {
                    Ok(Ok(_)) => break true,
                    Ok(Err(e)) => lost_rounds.push(e.to_string()),
                    Err(_) => lost_rounds.push("no answer by the election timeout".into()),
                }
                if tokio::time::Instant::now() >= deadline {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            if !lost_rounds.is_empty() {
                println!("leadership check: confirmed {confirmed} after losing {lost_rounds:?}");
            }
            if !confirmed {
                leader_check_errors.push(format!("{lost_rounds:?}"));
            }
            worst_leader_check = worst_leader_check.max(t.elapsed());
            next_check = tokio::time::Instant::now() + Duration::from_millis(100);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (ok, failed) = writer.await.unwrap();
    for n in &nodes {
        crate::raft::log_store::FsyncDelay::set(n.dir.path(), Duration::ZERO);
    }
    for node in &nodes {
        tokio::time::timeout(Duration::from_secs(10), node.controller.shutdown())
            .await
            .expect("controller shutdown hung");
        node.server.shutdown(Duration::from_millis(50)).await;
    }
    println!(
        "fsync {FSYNC:?}: writes ok {ok}, failed {}, leaders seen {seen_leaders:?}, terms seen {seen_terms:?}, worst leader quorum-ack age {worst_quorum_ack_ms} ms, worst leadership check {worst_leader_check:?}, leadership check errors {}",
        failed.len(),
        leader_check_errors.len()
    );
    assert!(
        leader_check_errors.is_empty(),
        "the leader could not confirm its leadership under a slow fsync: {leader_check_errors:?}"
    );
    assert!(
        worst_leader_check < Duration::from_millis(ELECTION_TIMEOUT_MAX_MS),
        "a leadership check took {worst_leader_check:?}, beyond the {ELECTION_TIMEOUT_MAX_MS} ms election timeout"
    );
    assert!(
        failed.is_empty(),
        "writes failed under a slow fsync: {failed:?}"
    );
    assert_eq!(
        seen_leaders,
        std::collections::BTreeSet::from([Some(leader_id)]),
        "the leader changed or a node lost it under a slow fsync"
    );
    assert_eq!(seen_terms, std::collections::BTreeSet::from([term]));
    assert!(
        worst_quorum_ack_ms < ELECTION_TIMEOUT_MAX_MS,
        "leader quorum contact went {worst_quorum_ack_ms} ms stale (election timeout {ELECTION_TIMEOUT_MAX_MS} ms)"
    );
    assert!(ok > 0, "no write completed in {RUN:?}");
}

/// A leader confirms its leadership while a log fsync holds the disk.
///
/// The deterministic form of the CI failure of the test above ("not enough
/// for a quorum", with `Raft lane timeout` on AppendEntries). sled guards every
/// tree in the process with one lock whose read side a flush holds for the
/// whole fsync (see `SledFlushStall`). While a writer keeps the cores
/// appending, this holds that lock for 1.5 s, as one slow fsync would. A
/// leadership check is a heartbeat round through the leader's core to a
/// quorum of follower cores, none of which needs the disk, so every check must
/// still answer within the election timeout. RED before the fix: every core
/// awaited its append's `apply_batch`, which waited for the flush, so the
/// checks failed or took the whole stall.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial(sled_global_lock)]
async fn the_leader_confirms_leadership_while_a_log_fsync_holds_the_disk() {
    const STALL: Duration = Duration::from_millis(1500);
    const ELECTION_TIMEOUT_MAX_MS: u64 = 800;
    let mut nodes = Vec::new();
    for id in 41..=43 {
        nodes.push(Node::start_with(Uuid::from_u128(id), 3, true).await);
    }
    mesh(&nodes).await;
    for n in &nodes {
        n.transition((**n.controller.connected_peers.load()).clone());
    }
    assert!(wait_ready(&nodes, 3).await, "three nodes must be ready");
    let leader_id = nodes[0]
        .controller
        .raft()
        .unwrap()
        .current_leader()
        .await
        .unwrap();
    let leader = nodes
        .iter()
        .find(|n| uuid_to_node_id(n.id) == leader_id)
        .unwrap();
    let raft = leader.controller.raft().unwrap();
    let info = leader
        .controller
        .token_ring()
        .unwrap()
        .get_node(leader_id)
        .unwrap()
        .clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let writer = {
        let (raft, schema) = (raft.clone(), leader.controller.schema.clone());
        let (stop, writes) = (stop.clone(), writes.clone());
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let cmd = crate::raft::RaftCommand {
                    op: crate::raft::RaftOp::UpdateNodeInfo(info.clone()),
                    schema_version: schema.snapshot().version,
                };
                let written = tokio::time::timeout(Duration::from_secs(10), raft.client_write(cmd))
                    .await
                    .expect("client_write did not return in 10 s");
                written.expect("client_write failed");
                writes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        })
    };
    // Bounded wait until the cores are appending.
    for _ in 0..500 {
        if writes.load(std::sync::atomic::Ordering::Relaxed) >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        writes.load(std::sync::atomic::Ordering::Relaxed) >= 3,
        "precondition: the writer must be committing before the stall"
    );

    let stall = crate::raft::log_store::SledFlushStall::begin();
    let start = tokio::time::Instant::now();
    let mut checks = Vec::new();
    while start.elapsed() < STALL {
        let t = tokio::time::Instant::now();
        let outcome = tokio::time::timeout(Duration::from_secs(5), raft.get_read_log_id()).await;
        checks.push((
            t.elapsed(),
            match outcome {
                Ok(Ok(_)) => None,
                Ok(Err(e)) => Some(e.to_string()),
                Err(_) => Some("get_read_log_id did not return in 5 s".to_string()),
            },
        ));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(stall);
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let writer_result = tokio::time::timeout(Duration::from_secs(15), writer).await;
    for node in &nodes {
        tokio::time::timeout(Duration::from_secs(10), node.controller.shutdown())
            .await
            .expect("controller shutdown hung");
        node.server.shutdown(Duration::from_millis(50)).await;
    }
    let worst = checks.iter().map(|(d, _)| *d).max().unwrap_or_default();
    let errors: Vec<_> = checks.iter().filter_map(|(_, e)| e.clone()).collect();
    println!(
        "stall {STALL:?}: {} leadership checks, worst {worst:?}, errors {errors:?}",
        checks.len()
    );
    assert!(
        checks.len() >= 5,
        "only {} leadership checks completed in a {STALL:?} stall: each took {:?}",
        checks.len(),
        checks.iter().map(|(d, _)| *d).collect::<Vec<_>>()
    );
    assert!(
        errors.is_empty(),
        "the leader could not confirm its leadership while a log fsync held the disk: {errors:?}"
    );
    assert!(
        worst < Duration::from_millis(ELECTION_TIMEOUT_MAX_MS),
        "a leadership check took {worst:?} while a log fsync held the disk, beyond the \
         {ELECTION_TIMEOUT_MAX_MS} ms election timeout"
    );
    writer_result
        .expect("the writer did not stop within 15 s of the stall ending")
        .expect("writer task");
}

/// What a leader loss on a slow disk looked like from the two survivors.
struct SlowVoteElection {
    worst_probe: Duration,
    probe_errors: Vec<String>,
    elections_called: u32,
    old_term: u64,
    survivor_ids: Vec<u64>,
    /// `(current_leader, current_term)` per survivor when the run ended.
    ends: Vec<(Option<u64>, u64)>,
}

impl SlowVoteElection {
    /// Did both survivors end following the same survivor, in a new term?
    fn settled(&self) -> bool {
        let leader = self.ends[0].0;
        leader.is_some_and(|l| self.survivor_ids.contains(&l))
            && self
                .ends
                .iter()
                .all(|e| e.0 == leader && e.1 > self.old_term)
    }
}

/// Start three nodes (ids `first..first+3`), stop the leader, give the two
/// survivors a `fsync` delay on every raft flush and vote save, call an
/// election from one survivor, and for `run` probe each survivor's Raft core
/// (`with_raft_state` runs inside the core loop).
///
/// The followers would wait out their own election timers (and the
/// election-storm guard), so the election is called from one survivor, again
/// each second while the term has not moved. It is spawned, so a core stuck
/// on a save cannot stall the probe loop.
async fn slow_vote_election(first: u128, fsync: Duration, run: Duration) -> SlowVoteElection {
    let mut nodes = Vec::new();
    for id in first..first + 3 {
        nodes.push(Node::start_with(Uuid::from_u128(id), 3, true).await);
    }
    mesh(&nodes).await;
    for n in &nodes {
        n.transition((**n.controller.connected_peers.load()).clone());
    }
    assert!(wait_ready(&nodes, 3).await, "three nodes must be ready");
    let leader_id = nodes[0]
        .controller
        .raft()
        .unwrap()
        .current_leader()
        .await
        .unwrap();
    let old_term = nodes[0]
        .controller
        .raft()
        .unwrap()
        .metrics()
        .borrow()
        .current_term;
    let (gone, survivors): (Vec<Node>, Vec<Node>) = nodes
        .into_iter()
        .partition(|n| uuid_to_node_id(n.id) == leader_id);
    assert_eq!((gone.len(), survivors.len()), (1, 2));

    for n in &survivors {
        crate::raft::log_store::FsyncDelay::set(n.dir.path(), fsync);
    }
    for n in &gone {
        let raft = n.controller.raft().unwrap();
        tokio::time::timeout(Duration::from_secs(10), raft.shutdown())
            .await
            .expect("leader raft shutdown hung")
            .expect("leader raft shutdown failed");
        tokio::time::timeout(Duration::from_secs(10), n.controller.shutdown())
            .await
            .expect("leader shutdown hung");
        n.server.shutdown(Duration::from_millis(50)).await;
    }

    let start = tokio::time::Instant::now();
    let mut worst_probe = Duration::ZERO;
    let mut probe_errors = Vec::new();
    let mut elections_called = 0u32;
    let mut next_elect = start;
    while start.elapsed() < run {
        let term_now = survivors[0]
            .controller
            .raft()
            .unwrap()
            .metrics()
            .borrow()
            .current_term;
        if term_now == old_term && tokio::time::Instant::now() >= next_elect {
            let raft = survivors[0].controller.raft().unwrap();
            tokio::spawn(async move {
                if let Err(e) = raft.trigger().elect().await {
                    tracing::warn!(error = %e, "trigger election failed");
                }
            });
            elections_called += 1;
            next_elect = tokio::time::Instant::now() + Duration::from_secs(1);
        }
        for n in &survivors {
            let raft = n.controller.raft().unwrap();
            let t = tokio::time::Instant::now();
            match tokio::time::timeout(Duration::from_secs(5), raft.with_raft_state(|_| ())).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => probe_errors.push(e.to_string()),
                Err(_) => probe_errors.push("core probe did not return in 5 s".into()),
            }
            worst_probe = worst_probe.max(t.elapsed());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let ends: Vec<(Option<u64>, u64)> = survivors
        .iter()
        .map(|n| {
            let m = n.controller.raft().unwrap().metrics().borrow().clone();
            (m.current_leader, m.current_term)
        })
        .collect();
    for n in &survivors {
        crate::raft::log_store::FsyncDelay::set(n.dir.path(), Duration::ZERO);
    }
    for n in &survivors {
        tokio::time::timeout(Duration::from_secs(10), n.controller.shutdown())
            .await
            .expect("controller shutdown hung");
        n.server.shutdown(Duration::from_millis(50)).await;
    }
    let out = SlowVoteElection {
        worst_probe,
        probe_errors,
        elections_called,
        old_term,
        survivor_ids: survivors.iter().map(|n| uuid_to_node_id(n.id)).collect(),
        ends,
    };
    println!(
        "vote fsync {fsync:?}: worst core probe {:?}, probe errors {}, elections called {}, old term {}, survivors end at {:?}",
        out.worst_probe,
        out.probe_errors.len(),
        out.elections_called,
        out.old_term,
        out.ends
    );
    out
}

/// A slow vote save must not stall a node's Raft core.
///
/// The leader of three goes away and every fsync on the two survivors takes
/// 700 ms, so the elections that follow save votes on a slow disk: each
/// candidate's own vote, each grant, the new leader's vote on the follower.
/// Throughout, each survivor's Raft core must keep serving its loop: a probe
/// that runs inside the core must return well inside the 700 ms a save takes.
/// A core that waits for its own vote save handles nothing else meanwhile;
/// before the fix, probes here waited out their 5 s timeout and the elections
/// queued up behind the saves (terms 2, 3, 4 with nothing answered).
///
/// This test does NOT assert that a leader is elected. Raft sends a grant
/// only once the voter's vote is on disk, and the candidate waits for a grant
/// for `election_timeout_min` (400 ms in this harness), shorter than a 700 ms
/// save, so at this fsync no election can complete however the core is
/// built. That is this harness's timing envelope (production runs 3000 ms),
/// pinned by `an_election_completes_when_the_vote_save_fits_the_vote_deadline`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial(sled_global_lock)]
async fn a_slow_vote_save_does_not_stall_the_raft_core() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("openraft=info,ferrosa_cluster::raft=info")
        .with_test_writer()
        .try_init();
    // Well under one 700 ms save, well above a core turn on a loaded runner.
    const CORE_PROBE_BOUND: Duration = Duration::from_millis(300);
    let r = slow_vote_election(41, Duration::from_millis(700), Duration::from_secs(6)).await;
    assert!(
        r.probe_errors.is_empty(),
        "core probes failed: {:?}",
        r.probe_errors
    );
    assert!(
        r.worst_probe < CORE_PROBE_BOUND,
        "a Raft core went {:?} without serving its loop while a vote was saved (bound {CORE_PROBE_BOUND:?})",
        r.worst_probe
    );
    assert!(
        r.ends.iter().all(|e| e.1 > r.old_term),
        "no election ran, so no vote was saved under test: {:?}",
        r.ends
    );
}

/// With every vote save slow but inside the vote deadline, the survivors of
/// a leader loss elect a new leader and both follow it.
///
/// Guards the off-loop vote save: replies held until the vote is durable must
/// still be sent, and the election timer, which now runs from when the vote
/// is durable, must still let an election finish. A 250 ms save fits inside
/// the 400 ms a candidate waits for a grant.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[serial_test::serial(sled_global_lock)]
async fn an_election_completes_when_the_vote_save_fits_the_vote_deadline() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("openraft=info,ferrosa_cluster::raft=info")
        .with_test_writer()
        .try_init();
    let r = slow_vote_election(51, Duration::from_millis(250), Duration::from_secs(6)).await;
    assert!(
        r.probe_errors.is_empty(),
        "core probes failed: {:?}",
        r.probe_errors
    );
    assert!(
        r.settled(),
        "the survivors did not settle on one new leader: {:?}",
        r.ends
    );
}

async fn mesh(nodes: &[Node]) {
    for source in nodes {
        let mut peers = Vec::new();
        for target in nodes {
            if source.id == target.id {
                continue;
            }
            if !source.pm.has_live_peer(target.id) {
                let pool = PriorityPool::connect(
                    Arc::new(test_net_config()),
                    source.id,
                    &target.addr.to_string(),
                    None,
                    None,
                )
                .await
                .unwrap();
                source.pm.add_peer((target.id, target.addr), pool).await;
            }
            source.controller.register_peer_in_raft_node_map(target.id);
            peers.push((target.id, target.addr));
        }
        source.controller.connected_peers.store(Arc::new(peers));
    }
}

async fn wait_ready(nodes: &[Node], voters: usize) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if nodes.iter().all(|n| {
            n.controller.accepts_cql_connections()
                && n.controller.raft().is_some_and(|r| {
                    r.metrics()
                        .borrow()
                        .membership_config
                        .membership()
                        .voter_ids()
                        .count()
                        == voters
                })
                && n.controller
                    .token_ring()
                    .is_some_and(|r| r.replicas(0, voters).len() == voters)
        }) {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn verification_membership_sequential_three_four_five_preserves_rf5_canary() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("ferrosa_cluster::controller=info,ferrosa_cluster::repair=info,ferrosa_cluster::membership=info,ferrosa_cluster::raft=warn")
        .with_test_writer()
        .try_init();
    use crate::{
        consistency::ConsistencyLevel as CL,
        raft::{NodeState, RaftCommand, RaftOp},
        ring::strategy::ReplicationStrategy,
    };
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_schema::metadata::{
        column::{ClusteringOrder, ColumnKind, ColumnMetadata},
        keyspace::{KeyspaceMetadata, ReplicationParams},
        table::TableParams,
    };
    use ferrosa_schema::TableMetadata;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    let mut nodes = Vec::new();
    for id in 3..=5 {
        nodes.push(Node::start_with(Uuid::from_u128(id), 3, true).await);
    }
    mesh(&nodes).await;
    for n in &nodes {
        n.transition((**n.controller.connected_peers.load()).clone());
    }
    assert!(wait_ready(&nodes, 3).await, "initial three must be ready");
    let leader_id = nodes[0]
        .controller
        .raft()
        .unwrap()
        .current_leader()
        .await
        .unwrap();
    let leader_index = nodes
        .iter()
        .position(|n| uuid_to_node_id(n.id) == leader_id)
        .unwrap();
    let raft = nodes[leader_index].controller.raft().unwrap();
    // Real legacy RPC negative control plus benign metadata-forward mirror.
    let legacy_sender = (leader_index + 1) % nodes.len();
    let unknown = crate::raft::NodeInfo {
        host_id: Uuid::from_u128(99),
        addr: "127.0.0.1:9999".into(),
        data_center: nodes[leader_index].controller.config.data_center.clone(),
        rack: "rack1".into(),
        state: NodeState::Normal,
        cql_broadcast: None,
    };
    let denied = crate::raft_forward::forward_raft_command_to_leader(
        &nodes[legacy_sender].pm,
        nodes[leader_index].id,
        RaftCommand {
            op: RaftOp::JoinNode(unknown.clone()),
            schema_version: nodes[leader_index].controller.schema.snapshot().version,
        },
    )
    .await;
    assert!(
        denied.is_err(),
        "legacy RPC cannot bypass verified admission with Normal"
    );
    assert!(nodes[leader_index]
        .controller
        .token_ring()
        .unwrap()
        .get_node(uuid_to_node_id(unknown.host_id))
        .is_none());
    let ddl = crate::pair::ddl::DdlOperation::JoinNode(unknown.clone())
        .to_bytes()
        .unwrap();
    let denied = nodes[legacy_sender]
        .pm
        .send(
            nodes[leader_index].id,
            ferrosa_net::message::Message::PairDdlForward(ddl),
            ferrosa_net::codec::Lane::Data,
        )
        .await;
    assert!(
        denied.is_err(),
        "legacy DDL envelope cannot bypass verified admission"
    );
    let existing = nodes[leader_index]
        .controller
        .token_ring()
        .unwrap()
        .get_node(leader_id)
        .unwrap()
        .clone();
    crate::raft_forward::forward_raft_command_to_leader(
        &nodes[legacy_sender].pm,
        nodes[leader_index].id,
        RaftCommand {
            op: RaftOp::UpdateNodeInfo(existing),
            schema_version: nodes[leader_index].controller.schema.snapshot().version,
        },
    )
    .await
    .expect("benign legacy metadata refresh remains compatible");
    let ks = KeyspaceMetadata {
        name: "grow_ks".into(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "SimpleStrategy".into(),
            options: std::collections::HashMap::from([("replication_factor".into(), "5".into())]),
        },
    };
    let columns = indexmap::IndexMap::from([
        (
            "id".into(),
            ColumnMetadata {
                name: "id".into(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "blob".into(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        ),
        (
            "value".into(),
            ColumnMetadata {
                name: "value".into(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "text".into(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        ),
    ]);
    let table = TableMetadata {
        keyspace: "grow_ks".into(),
        name: "canary".into(),
        id: Uuid::new_v4(),
        columns,
        partition_key: vec!["id".into()],
        clustering_key: vec![],
        params: TableParams::default(),
        flags: Default::default(),
        extensions: Default::default(),
        is_system: false,
    };
    for op in [
        RaftOp::CreateKeyspace(ks),
        RaftOp::CreateTable(Box::new(table)),
    ] {
        raft.client_write(RaftCommand {
            op,
            schema_version: Uuid::new_v4(),
        })
        .await
        .unwrap();
    }
    let table = ferrosa_storage::TableId::new("grow_ks", "canary");
    let key = DecoratedKey::new(PartitionKey::new(b"canonical-growth-key".to_vec()));
    let row = Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(b"before-join".to_vec(), 1000))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1000),
    };
    let strategy = ReplicationStrategy::Simple {
        replication_factor: 5,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !nodes.iter().all(|n| {
        n.controller
            .schema
            .snapshot()
            .tables
            .contains_key(&("grow_ks".into(), "canary".into()))
    }) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "schema must replicate before data write"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    nodes[leader_index]
        .controller
        .write_path
        .load_full()
        .write(
            &table,
            &key,
            crate::row_layout::planned_now(
                nodes[leader_index]
                    .controller
                    .write_path
                    .load_full()
                    .local_engine()
                    .unwrap(),
                &table,
                Arc::new(row.clone()),
            ),
            1000,
            CL::Quorum,
            &strategy,
        )
        .await
        .unwrap();
    let mut failure = None;
    for id in [2, 1] {
        nodes.push(Node::start_with(Uuid::from_u128(id), 3, true).await);
        mesh(&nodes).await;
        let newcomer = nodes.last().unwrap();
        newcomer.transition((**newcomer.controller.connected_peers.load()).clone());
        let requester = if id == 1 {
            (leader_index + 1) % 3
        } else {
            leader_index
        };
        nodes[requester]
            .controller
            .trigger_cluster_join(newcomer.id, newcomer.addr, None, None);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let new_data = newcomer
                .controller
                .storage
                .read(&table, &key)
                .ok()
                .flatten();
            let new_state = nodes[leader_index]
                .controller
                .token_ring()
                .and_then(|r| r.get_node(uuid_to_node_id(newcomer.id)).map(|n| n.state));
            if new_state == Some(NodeState::Normal)
                && new_data
                    .as_ref()
                    .is_none_or(|p| p.rows != vec![Arc::new(row.clone())])
            {
                failure = Some(format!(
                    "node{id} marked Normal before verified canary copy"
                ));
                break;
            }
            let voters = nodes[leader_index]
                .controller
                .raft()
                .unwrap()
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .voter_ids()
                .count();
            if voters == nodes.len() && wait_ready(&nodes, nodes.len()).await {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                failure = Some(format!(
                    "growth to{} stalled with{voters} voters, newcomer state{new_state:?}, metrics={:?}, leader_progress={:?}, verified={:?}",
                    nodes.len(), newcomer.controller.raft().map(|r| { let m=r.metrics().borrow().clone(); (m.state,m.current_leader,m.last_applied,m.last_log_index,m.membership_config.membership().voter_ids().count()) }),
                    nodes[leader_index].controller.raft().map(|r| { let m=r.metrics().borrow().clone(); (m.current_leader,m.last_log_index,m.last_applied,m.replication) }),
                    nodes[leader_index].controller.token_ring().map(|r|r.bootstrap_complete(uuid_to_node_id(newcomer.id)))
                ));
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if failure.is_some() {
            break;
        }
        for n in &nodes {
            let value = n
                .controller
                .write_path
                .load_full()
                .pk_read(&table, &key, CL::Quorum, &strategy)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                value.rows,
                vec![Arc::new(row.clone())],
                "RF5 QUORUM canary survives admission on{}",
                n.id
            );
        }
    }
    for n in &nodes {
        n.controller.shutdown().await;
        n.server.shutdown(Duration::from_millis(50)).await;
    }
    assert!(
        failure.is_none(),
        "safe sequential growth failed: {failure:?}"
    );
}

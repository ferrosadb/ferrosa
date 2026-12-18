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

//! Behaviour of replica writes that are still outstanding when the write
//! reaches its consistency level ("stragglers").
//!
//! Fixture: a three-node ring, RF=3, the coordinator is one replica, one remote
//! replica acknowledges at once and one remote replica is gated by the test.
//! QUORUM (2 of 3) is met by the local and the fast replica, so the gated
//! replica is always a straggler, and the test controls when, and how, it
//! answers.
//!
//! Each case runs through both write entry points
//! (`coordinate_write_with` and `coordinate_write_nts`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use bytes::Bytes;
use tokio::sync::Notify;
use uuid::Uuid;

use ferrosa_common::key::DecoratedKey;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::{CellValue, PartitionKey, Token};
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::message::Message;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::PeerId;
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::{HandlerRegistry, RpcHandler};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, TableId,
};

use crate::consistency::ConsistencyLevel;
use crate::hints::{HintConfig, HintStore};
use crate::raft::{NodeInfo, NodeState};
use crate::ring::strategy::ReplicationStrategy;
use crate::ring::TokenRing;

use super::ClusterCoordinator;

/// How the gated replica answers once the test opens its gate.
#[derive(Clone, Copy)]
enum Reply {
    /// `MutationAck`: a straggler that succeeds.
    Ack,
    /// A message that is not `MutationAck`: a straggler that fails.
    Wrong,
    /// Never answers, so the coordinator's data-lane timeout fires.
    Never,
}

struct GatedReplica {
    reply: Reply,
    gated: AtomicBool,
    gate: Notify,
}

#[async_trait::async_trait]
impl RpcHandler for GatedReplica {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let Message::MutationForward(_) = msg else {
            panic!("gated replica only serves MutationForward, got {msg:?}");
        };
        if self.gated.load(Ordering::Acquire) {
            match self.reply {
                Reply::Never => std::future::pending::<()>().await,
                Reply::Ack | Reply::Wrong => self.gate.notified().await,
            }
        }
        match self.reply {
            Reply::Ack | Reply::Never => Some(Message::MutationAck(Bytes::new())),
            Reply::Wrong => Some(Message::Pong {
                nonce: 0,
                ping_recv_at: 0,
                sent_at: 0,
            }),
        }
    }
}

struct AckReplica;

#[async_trait::async_trait]
impl RpcHandler for AckReplica {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let Message::MutationForward(_) = msg else {
            panic!("ack replica only serves MutationForward, got {msg:?}");
        };
        Some(Message::MutationAck(Bytes::new()))
    }
}

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: PeerId) {}
    fn on_peer_disconnected(&self, _peer: PeerId) {}
    fn on_peer_suspected(&self, _peer: PeerId) {}
    fn on_peer_recovered(&self, _peer_id: Uuid) {}
    fn on_peer_failed(&self, _peer_id: Uuid) {}
}

#[derive(Clone, Copy, Debug)]
enum EntryPoint {
    Simple,
    Nts,
}

struct Fixture {
    _dir: tempfile::TempDir,
    coordinator: ClusterCoordinator,
    hint_store: Arc<HintStore>,
    slow: Arc<GatedReplica>,
    slow_host: Uuid,
    fast_host: Uuid,
    servers: Vec<Arc<RpcServer>>,
}

async fn start_server(
    handler: Arc<dyn RpcHandler>,
) -> (Arc<RpcServer>, std::net::SocketAddr, Uuid) {
    let config = NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    };
    let host = Uuid::new_v4();
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::MutationForward, handler);
    let server = Arc::new(RpcServer::new(config, host, registry));
    let addr = server.start_and_get_addr().await.unwrap();
    (server, addr, host)
}

fn storage(dir: &std::path::Path) -> Arc<StorageEngine> {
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
        flush_threshold_bytes: 1 << 30,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 3600,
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
    storage
        .register_table(TableSchema {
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
        })
        .unwrap();
    storage
}

fn node(addr: String, host_id: Uuid) -> NodeInfo {
    NodeInfo {
        host_id,
        addr,
        data_center: "dc1".to_string(),
        rack: "rack1".to_string(),
        state: NodeState::Normal,
        cql_broadcast: None,
    }
}

async fn fixture(reply: Reply, data_lane_timeout: Duration) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let storage = storage(dir.path());
    let hint_store = Arc::new(
        HintStore::new(HintConfig {
            dir: dir.path().join("hints"),
            ..HintConfig::default()
        })
        .unwrap(),
    );
    let slow = Arc::new(GatedReplica {
        reply,
        gated: AtomicBool::new(true),
        gate: Notify::new(),
    });
    let (fast_server, fast_addr, fast_host) = start_server(Arc::new(AckReplica)).await;
    let (slow_server, slow_addr, slow_host) = start_server(slow.clone()).await;

    let mut ring = TokenRing::new();
    ring.add_node(1, node("127.0.0.1:1".to_string(), Uuid::new_v4()));
    ring.add_node(2, node(fast_addr.to_string(), fast_host));
    ring.add_node(3, node(slow_addr.to_string(), slow_host));
    ring.assign_tokens(1, &[50]);
    ring.assign_tokens(2, &[100]);
    ring.assign_tokens(3, &[200]);

    let pm = Arc::new(PeerManager::new(
        Arc::new(NetConfig {
            data_lane_timeout,
            ..NetConfig::default()
        }),
        Uuid::new_v4(),
        Arc::new(NoopListener),
    ));
    let coordinator = ClusterCoordinator::new(
        Arc::new(ArcSwap::from_pointee(ring)),
        pm,
        1,
        storage,
        3,
        ConsistencyLevel::Quorum,
    )
    .with_hint_store(hint_store.clone());
    Fixture {
        _dir: dir,
        coordinator,
        hint_store,
        slow,
        slow_host,
        fast_host,
        servers: vec![fast_server, slow_server],
    }
}

fn key() -> DecoratedKey {
    DecoratedKey {
        token: Token(42),
        key: PartitionKey::new(vec![1, 2, 3]),
    }
}

fn row() -> Row {
    Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1000),
    }
}

impl Fixture {
    async fn write(&self, entry: EntryPoint) -> crate::error::Result<()> {
        let table = TableId::new("test_ks", "test_tbl");
        match entry {
            EntryPoint::Simple => {
                self.coordinator
                    .coordinate_write_with(
                        &table,
                        &key(),
                        crate::row_layout::planned_now(
                            &self.coordinator.storage,
                            &table,
                            Arc::new(row()),
                        ),
                        1000,
                        ConsistencyLevel::Quorum,
                        3,
                    )
                    .await
            }
            EntryPoint::Nts => {
                let strategy = ReplicationStrategy::NetworkTopology {
                    dc_rf: [("dc1".to_string(), 3usize)].into_iter().collect(),
                };
                self.coordinator
                    .coordinate_write_nts(
                        &table,
                        &key(),
                        crate::row_layout::planned_now(
                            &self.coordinator.storage,
                            &table,
                            Arc::new(row()),
                        ),
                        1000,
                        ConsistencyLevel::LocalQuorum,
                        &strategy,
                    )
                    .await
            }
        }
    }

    fn release_straggler(&self) {
        self.slow.gate.notify_one();
    }

    async fn wait_for_hints(&self, peer: Uuid, expected: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.hint_store.pending_count(peer) != expected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "peer {peer}: expected {expected} pending hint(s), found {}",
                self.hint_store.pending_count(peer)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn wait_for_permits(&self, expected: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while self.coordinator.write_semaphore.available_permits() != expected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "write permits: expected {expected}, found {}",
                self.coordinator.write_semaphore.available_permits()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn wait_for_drain_permits(&self, expected: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let sem = &self.coordinator.post_quorum_drain_semaphore;
        while sem.available_permits() != expected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "drain permits: expected {expected}, found {}",
                sem.available_permits()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn shutdown(self) {
        for server in self.servers {
            server.shutdown(Duration::from_millis(50)).await;
        }
    }
}

async fn straggler_timeout_after_quorum_is_hinted(entry: EntryPoint) {
    let fx = fixture(Reply::Never, Duration::from_secs(1)).await;
    let permits = fx.coordinator.write_semaphore.available_permits();

    fx.write(entry)
        .await
        .expect("local + fast replica make quorum");
    assert_eq!(
        fx.hint_store.pending_count(fx.slow_host),
        0,
        "{entry:?}: the straggler has not timed out yet, so no hint exists"
    );

    fx.wait_for_hints(fx.slow_host, 1).await;
    fx.wait_for_permits(permits).await;
    fx.wait_for_drain_permits(fx.coordinator.post_quorum_drain_limit)
        .await;
    assert_eq!(fx.hint_store.pending_count(fx.fast_host), 0);
    fx.shutdown().await;
}

async fn straggler_failure_after_quorum_is_hinted(entry: EntryPoint) {
    let fx = fixture(Reply::Wrong, Duration::from_secs(10)).await;
    let permits = fx.coordinator.write_semaphore.available_permits();

    fx.write(entry)
        .await
        .expect("local + fast replica make quorum");
    assert_eq!(fx.hint_store.pending_count(fx.slow_host), 0);

    fx.release_straggler();
    fx.wait_for_hints(fx.slow_host, 1).await;
    fx.wait_for_permits(permits).await;
    fx.wait_for_drain_permits(fx.coordinator.post_quorum_drain_limit)
        .await;
    assert_eq!(fx.hint_store.pending_count(fx.fast_host), 0);
    fx.shutdown().await;
}

/// A straggler that acknowledges is not hinted. Admission follows CL-96: the
/// client's admission permit is released when the client is answered, and the
/// outstanding straggler holds a permit from the post-quorum drain budget
/// until it answers.
async fn straggler_ack_after_quorum_holds_drain_permit_and_is_not_hinted(entry: EntryPoint) {
    let fx = fixture(Reply::Ack, Duration::from_secs(10)).await;
    let permits = fx.coordinator.write_semaphore.available_permits();
    let drain = fx.coordinator.post_quorum_drain_limit;

    fx.write(entry)
        .await
        .expect("local + fast replica make quorum");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        fx.coordinator.write_semaphore.available_permits(),
        permits,
        "{entry:?}: the client permit is released when the client is answered"
    );
    assert_eq!(
        fx.coordinator
            .post_quorum_drain_semaphore
            .available_permits(),
        drain - 1,
        "{entry:?}: the outstanding straggler holds one drain permit"
    );

    fx.release_straggler();
    fx.wait_for_drain_permits(drain).await;
    assert_eq!(fx.hint_store.pending_count(fx.slow_host), 0);
    assert_eq!(fx.hint_store.pending_count(fx.fast_host), 0);
    fx.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simple_straggler_timeout_after_quorum_is_hinted() {
    straggler_timeout_after_quorum_is_hinted(EntryPoint::Simple).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nts_straggler_timeout_after_quorum_is_hinted() {
    straggler_timeout_after_quorum_is_hinted(EntryPoint::Nts).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simple_straggler_failure_after_quorum_is_hinted() {
    straggler_failure_after_quorum_is_hinted(EntryPoint::Simple).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nts_straggler_failure_after_quorum_is_hinted() {
    straggler_failure_after_quorum_is_hinted(EntryPoint::Nts).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simple_straggler_ack_after_quorum_holds_drain_permit_and_is_not_hinted() {
    straggler_ack_after_quorum_holds_drain_permit_and_is_not_hinted(EntryPoint::Simple).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nts_straggler_ack_after_quorum_holds_drain_permit_and_is_not_hinted() {
    straggler_ack_after_quorum_holds_drain_permit_and_is_not_hinted(EntryPoint::Nts).await;
}

/// Tasks alive on the coordinator's runtime above the idle baseline while one
/// gated request to the slow replica is outstanding: first for a bare
/// `PeerManager::send` in one spawned task (the reference: that task plus
/// whatever the net layer keeps per in-flight request), then for a write
/// whose straggler is that replica. Returns `(reference, write)`.
///
/// The baseline is taken after a warm-up write that itself left a straggler,
/// so long-lived machinery (lanes, the post-quorum drainer) already exists.
fn tasks_per_outstanding_straggler(entry: EntryPoint) -> (usize, usize) {
    let server_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let client_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    // Servers (and their per-request handler tasks) live on their own runtime
    // so only coordinator-side tasks are counted.
    let fx = server_rt.block_on(fixture(Reply::Ack, Duration::from_secs(10)));
    let counts = client_rt.block_on(async {
        let permits = fx.coordinator.write_semaphore.available_permits();
        let drain = fx.coordinator.post_quorum_drain_limit;
        fx.write(entry).await.expect("warm-up write");
        fx.release_straggler();
        fx.wait_for_permits(permits).await;
        fx.wait_for_drain_permits(drain).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let metrics = tokio::runtime::Handle::current().metrics();
        let baseline = metrics.num_alive_tasks();

        let pm = fx.coordinator.peer_manager.clone();
        let slow_host = fx.slow_host;
        let bare = tokio::spawn(async move {
            pm.send(
                slow_host,
                Message::MutationForward(Bytes::from_static(b"x")),
                ferrosa_net::codec::Lane::Data,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        let reference = metrics.num_alive_tasks().saturating_sub(baseline);
        fx.release_straggler();
        let reply = bare.await.expect("bare send task");
        assert!(
            matches!(reply, Ok(Message::MutationAck(_))),
            "bare send: {reply:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(metrics.num_alive_tasks(), baseline, "baseline restored");

        fx.write(entry)
            .await
            .expect("local + fast replica make quorum");
        // Let the local and fast-replica work finish; the straggler stays.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let write = metrics.num_alive_tasks().saturating_sub(baseline);

        fx.release_straggler();
        fx.wait_for_drain_permits(drain).await;
        (reference, write)
    });
    server_rt.block_on(fx.shutdown());
    counts
}

/// The reference counts one spawned task for the bare send; a write's
/// replica sends are futures, not tasks, so an outstanding straggler should
/// cost one task fewer than the reference: no task of its own.
fn assert_no_task_per_write(entry: EntryPoint) {
    let (reference, write) = tasks_per_outstanding_straggler(entry);
    assert!(reference >= 1, "the bare send is a task: {reference}");
    assert_eq!(
        write,
        reference - 1,
        "{entry:?}: a write with one outstanding straggler keeps {write} task(s) alive; \
         a bare spawned send keeps {reference}, one of which is the send's own task. \
         Anything above {} is a task per write.",
        reference - 1
    );
}

#[test]
fn simple_outstanding_straggler_costs_no_task_of_its_own() {
    assert_no_task_per_write(EntryPoint::Simple);
}

#[test]
fn nts_outstanding_straggler_costs_no_task_of_its_own() {
    assert_no_task_per_write(EntryPoint::Nts);
}

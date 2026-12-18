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

//! Write fan-out with a post-quorum straggler on every write.
//!
//! Three remote replicas over loopback, RF=3, QUORUM (2 acks). Two replicas
//! acknowledge at once; the third sleeps before acknowledging, so every write
//! returns at quorum with one replica write still outstanding. The coordinator
//! is not a replica, so no local storage write is measured: the numbers are
//! the coordinator's fan-out, collection and straggler handling plus the
//! loopback RPCs.
//!
//! One iteration issues `BATCH` concurrent writes and waits for all of them to
//! reach quorum. Stragglers from earlier iterations are still in flight, as
//! they are under a steady write load.
//!
//! Two measurements of the same loop:
//! - `wall`: elapsed time, dominated by loopback round trips.
//! - `coordinator_busy`: time the coordinator runtime's workers spent busy
//!   per batch (tokio `worker_total_busy_duration`, summed over workers). The
//!   replicas run on a separate runtime, so this is the coordinator's own
//!   CPU, which is what a per-write task costs.

use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use bytes::Bytes;
use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use uuid::Uuid;

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::coordinator::ClusterCoordinator;
use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::ring::TokenRing;
use ferrosa_common::key::DecoratedKey;
use ferrosa_common::{CellValue, PartitionKey, Token};
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::message::Message;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::PeerId;
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::{HandlerRegistry, RpcHandler};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::column_layout::{ColumnLayout, PlannedRow};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, TableId,
};

const BATCH: usize = 64;
const STRAGGLER_DELAY: Duration = Duration::from_millis(2);

struct Replica {
    delay: Option<Duration>,
}

#[async_trait::async_trait]
impl RpcHandler for Replica {
    async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
        let Message::MutationForward(_) = msg else {
            panic!("bench replica only serves MutationForward, got {msg:?}");
        };
        if let Some(delay) = self.delay {
            tokio::time::sleep(delay).await;
        }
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

/// The bench table's one column, as its planner would name it.
fn columns() -> ColumnLayout {
    ColumnLayout::from_schema(&ferrosa_common::schema::TableSchema {
        keyspace: "bench_ks".into(),
        table: "bench_tbl".into(),
        key_type: "org.apache.cassandra.db.marshal.BytesType".into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ferrosa_common::schema::ColumnDefinition {
            name: "v".into(),
            type_name: "org.apache.cassandra.db.marshal.BytesType".into(),
        }],
        extensions: Default::default(),
    })
    .expect("bench columns")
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
    Arc::new(StorageEngine::new(config, None).expect("bench storage engine"))
}

async fn start_replica(delay: Option<Duration>) -> (Arc<RpcServer>, String, Uuid) {
    let host = Uuid::new_v4();
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::MutationForward, Arc::new(Replica { delay }));
    let server = Arc::new(RpcServer::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("bind addr"),
            ..NetConfig::default()
        },
        host,
        registry,
    ));
    let addr = server.start_and_get_addr().await.expect("start replica");
    (server, addr.to_string(), host)
}

fn row() -> Row {
    Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(1000),
    }
}

fn bench_post_quorum_fanout(c: &mut Criterion) {
    let server_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("server runtime");
    let client_rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("client runtime");

    let replicas = server_rt.block_on(async {
        vec![
            start_replica(None).await,
            start_replica(None).await,
            start_replica(Some(STRAGGLER_DELAY)).await,
        ]
    });
    let mut ring = TokenRing::new();
    for (i, (_, addr, host)) in replicas.iter().enumerate() {
        let id = i as u64 + 1;
        ring.add_node(
            id,
            NodeInfo {
                host_id: *host,
                addr: addr.clone(),
                data_center: "dc1".to_string(),
                rack: "rack1".to_string(),
                state: NodeState::Normal,
                cql_broadcast: None,
            },
        );
        ring.assign_tokens(id, &[id as i64 * 100]);
    }

    let dir = tempfile::tempdir().expect("bench dir");
    let coordinator = client_rt.block_on(async {
        let pm = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));
        // Node 99 is not in the ring: the coordinator holds no replica.
        Arc::new(ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            pm,
            99,
            storage(dir.path()),
            3,
            ConsistencyLevel::Quorum,
        ))
    });

    let table = TableId::new("bench_ks", "bench_tbl");
    let key = DecoratedKey {
        token: Token(42),
        key: PartitionKey::new(vec![1, 2, 3]),
    };
    let row = PlannedRow::new(Arc::new(row()), Arc::new(columns()));

    let write_batch = || {
        let coordinator = coordinator.clone();
        let table = table.clone();
        let key = key.clone();
        let row = row.clone();
        async move {
            let writes =
                (0..BATCH).map(|_| coordinator.coordinate_write(&table, &key, row.clone(), 1000));
            for result in futures::future::join_all(writes).await {
                result.expect("quorum write");
            }
        }
    };
    // Connect the lanes with one write before any concurrent batch: the first
    // send to each replica dials it, and concurrent first sends would race.
    client_rt.block_on(async {
        coordinator
            .coordinate_write(&table, &key, row.clone(), 1000)
            .await
            .expect("warm-up write");
        tokio::time::sleep(STRAGGLER_DELAY * 10).await;
    });
    run_batch(&client_rt, write_batch());

    let mut group = c.benchmark_group("post_quorum_fanout");
    group.throughput(Throughput::Elements(BATCH as u64));
    group.bench_function("rf3_quorum2_one_slow_replica/wall", |b| {
        b.iter(|| run_batch(&client_rt, write_batch()))
    });
    group.bench_function("rf3_quorum2_one_slow_replica/coordinator_busy", |b| {
        b.iter_custom(|iters| {
            let start = busy(&client_rt);
            for _ in 0..iters {
                run_batch(&client_rt, write_batch());
            }
            busy(&client_rt).saturating_sub(start)
        })
    });
    group.finish();

    // Let the last stragglers finish before the replicas go away.
    client_rt.block_on(async { tokio::time::sleep(STRAGGLER_DELAY * 10).await });
    server_rt.block_on(async {
        for (server, _, _) in replicas {
            server.shutdown(Duration::from_millis(50)).await;
        }
    });
}

/// Run one batch as a task, so all of the coordinator's work happens on the
/// runtime's workers (and is counted by `busy`), not on the bench thread.
fn run_batch<F>(rt: &tokio::runtime::Runtime, batch: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    rt.block_on(rt.spawn(batch)).expect("batch task");
}

/// Total time the runtime's worker threads have spent busy so far.
fn busy(rt: &tokio::runtime::Runtime) -> Duration {
    let metrics = rt.metrics();
    (0..metrics.num_workers())
        .map(|w| metrics.worker_total_busy_duration(w))
        .sum()
}

criterion_group!(benches, bench_post_quorum_fanout);
criterion_main!(benches);

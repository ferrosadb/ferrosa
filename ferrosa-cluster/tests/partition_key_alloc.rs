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

//! Partition-key copies through the cluster coordinator (t_7a1e2cc3).
//!
//! The CQL layer builds a request's `DecoratedKey` once and hands the write
//! path and the read path a reference to it. From there the key must be
//! moved, borrowed, or shared by reference count, never copied: the memtable
//! keeps it twice (index and partition), the coordinator's read result carries
//! it, and each copy used to be a heap allocation plus a memcpy.
//!
//! Method: a partition key of a length nothing else on the path allocates
//! (`KEY_LEN`), and a process-wide allocator that counts allocations of exactly
//! that size while armed. The key is built before the window opens, so the
//! count is copies made by the coordinator, the write path and storage.
//! Single-node ring, RF 1: every replica is the local one.
//!
//! All shapes run in one `#[test]`: the counter is process-wide.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use arc_swap::ArcSwap;
use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::coordinator::ClusterCoordinator;
use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::ring::strategy::ReplicationStrategy;
use ferrosa_cluster::ring::TokenRing;
use ferrosa_cluster::WritePath;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::CellValue;
use ferrosa_net::config::NetConfig;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::column_layout::PlannedRow;
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, TableId,
};

/// Prime, and unlike any frame, row or buffer size on the path.
const KEY_LEN: usize = 211;
const OPS: usize = 64;
const KS: &str = "key_alloc_ks";
const TBL: &str = "kv";

struct KeySizedCounter;

static ARMED: AtomicBool = AtomicBool::new(false);
static KEY_ALLOCS: AtomicUsize = AtomicUsize::new(0);

fn note(size: usize) {
    if size == KEY_LEN && ARMED.load(Ordering::Relaxed) {
        KEY_ALLOCS.fetch_add(1, Ordering::Relaxed);
    }
}

unsafe impl GlobalAlloc for KeySizedCounter {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }
}

#[global_allocator]
static GLOBAL: KeySizedCounter = KeySizedCounter;

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_disconnected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_suspected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
    fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
}

fn engine(dir: &std::path::Path) -> Arc<StorageEngine> {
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
        // Keep every row in the memtable: this counts the request path.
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
    let engine = Arc::new(StorageEngine::new(config, None).expect("storage engine"));
    engine
        .register_table(TableSchema {
            keyspace: KS.to_string(),
            table: TBL.to_string(),
            key_type: "org.apache.cassandra.db.marshal.BytesType".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "v".to_string(),
                type_name: "org.apache.cassandra.db.marshal.BytesType".to_string(),
            }],
            extensions: Default::default(),
        })
        .expect("register table");
    engine
}

fn single_node_write_path(storage: Arc<StorageEngine>) -> WritePath {
    let host_id = uuid::Uuid::new_v4();
    let mut ring = TokenRing::new();
    ring.add_node(
        1,
        NodeInfo {
            host_id,
            addr: "127.0.0.1:1".to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: NodeState::Normal,
            cql_broadcast: None,
        },
    );
    ring.assign_tokens(1, &[i64::MIN / 2, 0, i64::MAX / 2]);
    let peers = Arc::new(PeerManager::new(
        Arc::new(NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("literal address"),
            ..NetConfig::default()
        }),
        host_id,
        Arc::new(NoopListener),
    ));
    WritePath::Cluster(Arc::new(ClusterCoordinator::new(
        Arc::new(ArcSwap::from_pointee(ring)),
        peers,
        1,
        storage,
        1,
        ConsistencyLevel::One,
    )))
}

fn key(i: usize) -> DecoratedKey {
    let mut bytes = vec![0x5Au8; KEY_LEN];
    bytes[..8].copy_from_slice(&(i as u64).to_be_bytes());
    DecoratedKey::new(PartitionKey::new(bytes))
}

fn row(ts: i64) -> Arc<Row> {
    Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(vec![0xAB; 100], ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    })
}

/// Key-sized allocations per request while `f` runs `OPS` requests.
async fn per_op<F, Fut>(label: &str, f: F) -> f64
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    KEY_ALLOCS.store(0, Ordering::Relaxed);
    ARMED.store(true, Ordering::SeqCst);
    f().await;
    ARMED.store(false, Ordering::SeqCst);
    let per_op = KEY_ALLOCS.load(Ordering::Relaxed) as f64 / OPS as f64;
    eprintln!("coordinator {label}: {per_op:.2} key-sized allocations/request");
    per_op
}

#[tokio::test(flavor = "current_thread")]
async fn coordinator_never_copies_the_partition_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let storage = engine(dir.path());
    let table = TableId::new(KS, TBL);
    let columns = storage.column_layout(&table).expect("table columns");
    let path = single_node_write_path(storage);
    let strategy = ReplicationStrategy::Simple {
        replication_factor: 1,
    };
    let cl = ConsistencyLevel::One;
    // Built outside every window: the request's decoded key.
    let keys: Vec<DecoratedKey> = (0..2 * OPS).map(key).collect();
    let rows: Vec<Arc<Row>> = (0..3 * OPS).map(|i| row(1_000 + i as i64)).collect();

    // Warm the paths (table store, memtable shards, metrics).
    for (k, r) in keys[..OPS].iter().zip(&rows[..OPS]) {
        path.write(
            &table,
            k,
            PlannedRow::new(Arc::clone(r), Arc::clone(&columns)),
            1_000,
            cl,
            &strategy,
        )
        .await
        .expect("warm write");
    }

    let fresh = per_op("write (new partition)", || async {
        for (k, r) in keys[OPS..].iter().zip(&rows[OPS..2 * OPS]) {
            path.write(
                &table,
                k,
                PlannedRow::new(Arc::clone(r), Arc::clone(&columns)),
                2_000,
                cl,
                &strategy,
            )
            .await
            .expect("write");
        }
    })
    .await;
    let over = per_op("write (existing partition)", || async {
        for (k, r) in keys[..OPS].iter().zip(&rows[2 * OPS..]) {
            path.write(
                &table,
                k,
                PlannedRow::new(Arc::clone(r), Arc::clone(&columns)),
                3_000,
                cl,
                &strategy,
            )
            .await
            .expect("overwrite");
        }
    })
    .await;
    let read = per_op("read", || async {
        for k in &keys[..OPS] {
            let partition = path
                .pk_read_limited_rows(&table, k, cl, &strategy, 0)
                .await
                .expect("read")
                .expect("the row was written");
            assert_eq!(partition.rows.len(), 1);
        }
    })
    .await;

    for (label, n) in [
        ("new-partition write", fresh),
        ("overwrite", over),
        ("read", read),
    ] {
        assert_eq!(
            n, 0.0,
            "a coordinator {label} copied the partition key: {n:.2} key-sized \
             allocations per request (the key is shared, never copied)"
        );
    }
}

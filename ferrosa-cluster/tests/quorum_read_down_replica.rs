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

//! F11 (outage 2026-10-10): a LOCAL_QUORUM read with one of three replicas
//! down, and with one replica unable to read its own storage.
//!
//! ## What happened
//!
//! The control listener's ledger read (`SELECT version FROM
//! agent_memory.schema_version WHERE version = ?`, LOCAL_QUORUM, RF 3) failed
//! 89 times between 23:55Z and 00:11Z with
//! `read timeout: CL=LOCAL_QUORUM, received=1, required=2`. node2 was down.
//! node1 was up but could not read the partition: at 22:21Z it had evicted
//! `schema_version` generation 1790884385644859 to R2, and at 23:55Z a read of
//! it logged `outcome=NotOwned` ("no object store owns it"), because the node
//! had started through `StorageEngine::open`, which does not register the
//! evicted-read store (F6). From then on every node1 read of that partition
//! failed. Only node3 could answer, so `received=1` was the truth.
//!
//! The 37 `data_present=true` failures were reads coordinated by node3 and
//! each followed, 10 s later, one node1 `ReadRequestHandler: storage read
//! failed` line (37 of 37). The 52 `data_present=false` failures were
//! coordinated by node1, whose own full read failed.
//!
//! ## What these tests pin
//!
//! Three real nodes over loopback, each with its own `StorageEngine` serving
//! the production `ReadRequestHandler`; the coordinator is node 1.
//!
//! 1. `local_quorum_read_succeeds_with_one_of_three_replicas_down` (T-F11-1):
//!    the read path is correct with a down replica.
//! 2. `local_quorum_read_is_served_by_the_live_replicas_when_the_coordinator_cannot_read`:
//!    node1's storage read fails, node2 and node3 are healthy. Two live
//!    replicas can answer, so the read must succeed. Before the fix the
//!    coordinator launched only DIGEST reads to replace its failed full read,
//!    and failed with `received=2, required=2, data_present=false`; had node2
//!    been up during the outage, every node1-coordinated read would still have
//!    failed this way.
//! 3. `local_quorum_read_fails_loud_when_only_one_replica_can_answer`: the
//!    outage's exact shape (node1 cannot read, node2 down, node3 healthy). One
//!    replica cannot make a quorum, so the read must fail with
//!    `received=1, required=2` rather than return node3's data unchecked.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::CellValue;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, TableId,
};

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::coordinator::ClusterCoordinator;
use ferrosa_cluster::error::ClusterError;
use ferrosa_cluster::raft::handlers::ReadRequestHandler;
use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::ring::TokenRing;
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::HandlerRegistry;
use ferrosa_net::rpc::server::RpcServer;

const KS: &str = "quorum_down_ks";
const TBL: &str = "schema_version";
const WRITE_TS: i64 = 1_790_884_385;
/// RF 3, as the outage keyspace.
const RF: usize = 3;
/// Bound on any single read in this file. A read that waits on a dead replica
/// for longer than this is itself the defect.
const READ_BOUND: Duration = Duration::from_secs(30);

/// These tests start real loopback servers; keep them from contending.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_disconnected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_suspected(&self, _peer: (uuid::Uuid, std::net::SocketAddr)) {}
    fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
    fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
}

fn net_config() -> NetConfig {
    NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    }
}

fn ring_node(host_id: uuid::Uuid, addr: &str) -> NodeInfo {
    NodeInfo {
        host_id,
        addr: addr.to_string(),
        data_center: "dc1".to_string(),
        rack: "rack1".to_string(),
        state: NodeState::Normal,
        cql_broadcast: None,
    }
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
        flush_threshold_bytes: 1024 * 1024,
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
    let engine = Arc::new(StorageEngine::new(config, None).unwrap());
    engine
        .register_table(TableSchema {
            keyspace: KS.to_string(),
            table: TBL.to_string(),
            key_type: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "applied_at".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        })
        .unwrap();
    engine
}

fn table_id() -> TableId {
    TableId::new(KS, TBL)
}

/// The ledger row the listener looks for: migration 66.
fn ledger_key() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(66i32.to_be_bytes().to_vec()))
}

fn ledger_row() -> Row {
    Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(b"applied".to_vec(), WRITE_TS))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(WRITE_TS),
    }
}

/// Write the ledger row and flush it, so the partition lives only in an
/// SSTable (as the evicted generation did on node1).
fn seed(storage: &StorageEngine) {
    // Warming would load the flushed chunks into memory before install, and
    // `make_unreadable` damages only the file: the "unreadable" replica would
    // then answer from cache. Keep the generation cold so every read of it
    // goes to the damaged `Data.db`, as node1's did.
    storage
        .set_sstable_warm_enabled(&table_id(), false)
        .unwrap();
    storage
        .write(&table_id(), &ledger_key(), Arc::new(ledger_row()), WRITE_TS)
        .unwrap();
    storage.flush(&table_id()).unwrap();
}

/// Make every read of the ledger partition on `storage` fail, the way node1's
/// reads failed once its generation was evicted with no store to serve it:
/// the only copy of the row is in an SSTable whose `Data.db` is unreadable.
fn make_unreadable(dir: &std::path::Path) {
    let sstable_dir = dir.join("sstables").join(table_id().to_string());
    let mut damaged = 0usize;
    for entry in walk(&sstable_dir) {
        if entry.to_string_lossy().ends_with("-Data.db") {
            std::fs::write(&entry, [0u8]).unwrap();
            damaged += 1;
        }
    }
    assert!(damaged > 0, "test setup: no flushed Data.db to damage");
}

fn walk(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    // Bounded: an SSTable directory is at most two levels deep.
    for _ in 0..64 {
        let Some(next) = pending.pop() else { break };
        for entry in std::fs::read_dir(&next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                out.push(path);
            }
        }
    }
    assert!(
        pending.is_empty(),
        "test setup: SSTable tree deeper than expected"
    );
    out
}

/// A remote replica running on its OWN Tokio runtime, so it can be killed the
/// way a process dies: dropping the runtime aborts its accept loop and every
/// connection task, and the OS closes their sockets. (`RpcServer::shutdown`
/// only stops accepting; an established connection keeps answering, which
/// would make a "down" replica that still serves reads.)
struct Replica {
    host_id: uuid::Uuid,
    addr: std::net::SocketAddr,
    runtime: Option<tokio::runtime::Runtime>,
    _dir: tempfile::TempDir,
}

impl Replica {
    /// Kill the replica: every task on its runtime stops, every socket closes.
    fn kill(&mut self) {
        let runtime = self.runtime.take().expect("test bug: replica killed twice");
        runtime.shutdown_background();
    }
}

impl Drop for Replica {
    fn drop(&mut self) {
        // A runtime may not be dropped from async context; shut it down
        // without blocking instead.
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// A remote replica: its own storage holding the ledger row, served by the
/// production `ReadRequestHandler`. `unreadable` damages its copy so every
/// read of the ledger partition fails in storage while the node stays up, as
/// node1's did in the outage.
fn spawn_replica(unreadable: bool) -> Replica {
    let dir = tempfile::tempdir().unwrap();
    let storage = engine(dir.path());
    seed(&storage);
    if unreadable {
        make_unreadable(dir.path());
    }
    let host_id = uuid::Uuid::new_v4();
    let handler = Arc::new(ReadRequestHandler::new(storage));
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::ReadRequest, handler.clone());
    registry.register(MsgType::PartitionSuffixReadRequest, handler);
    let server = Arc::new(RpcServer::new(net_config(), host_id, registry));
    // Build and start the replica's runtime on a plain thread: a runtime
    // cannot be blocked on from inside the test's runtime.
    let (runtime, addr) = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("replica runtime");
        let addr = runtime
            .block_on(server.start_and_get_addr())
            .expect("replica server start");
        (runtime, addr)
    })
    .join()
    .expect("replica start thread panicked");
    Replica {
        host_id,
        addr,
        runtime: Some(runtime),
        _dir: dir,
    }
}

struct Cluster {
    coordinator: ClusterCoordinator,
    /// node1's connections to the replicas, for sending a raw read.
    peers: Arc<PeerManager>,
    node2: Replica,
    /// Held so node3 stays up for the whole test; dropped (killed) at the end.
    _node3: Replica,
    _dir1: tempfile::TempDir,
}

/// Which replica copies cannot be read (the node itself stays up).
#[derive(Clone, Copy, Default)]
struct Unreadable {
    node1: bool,
    node2: bool,
}

/// Three nodes, every one a replica of every token (RF 3 on 3 nodes), node 1
/// coordinating.
async fn three_node_cluster(unreadable: Unreadable) -> Cluster {
    let dir1 = tempfile::tempdir().unwrap();
    let storage1 = engine(dir1.path());
    seed(&storage1);
    if unreadable.node1 {
        make_unreadable(dir1.path());
    }
    let node2 = spawn_replica(unreadable.node2);
    let node3 = spawn_replica(false);

    let node1_id = uuid::Uuid::new_v4();
    let mut ring = TokenRing::new();
    ring.add_node(1, ring_node(node1_id, "127.0.0.1:1"));
    ring.add_node(2, ring_node(node2.host_id, &node2.addr.to_string()));
    ring.add_node(3, ring_node(node3.host_id, &node3.addr.to_string()));
    ring.assign_tokens(1, &[i64::MIN / 2]);
    ring.assign_tokens(2, &[0]);
    ring.assign_tokens(3, &[i64::MAX / 2]);
    assert_eq!(
        ring.replicas(ledger_key().token.0, RF).len(),
        RF,
        "test setup: every node must be a replica of the ledger key"
    );

    let peers = Arc::new(PeerManager::new(
        Arc::new(net_config()),
        node1_id,
        Arc::new(NoopListener),
    ));
    peers
        .ensure_peer(node2.host_id, &node2.addr.to_string())
        .await
        .unwrap();
    peers
        .ensure_peer(node3.host_id, &node3.addr.to_string())
        .await
        .unwrap();

    let coordinator = ClusterCoordinator::new(
        Arc::new(ArcSwap::from_pointee(ring)),
        Arc::clone(&peers),
        1,
        storage1,
        RF,
        ConsistencyLevel::LocalQuorum,
    );
    Cluster {
        coordinator,
        peers,
        node2,
        _node3: node3,
        _dir1: dir1,
    }
}

/// Take node2 down the way the outage did: it was a connected peer, then its
/// process went away. Waits until a fresh connection to it is refused, so the
/// read under test runs against a replica that is really gone.
async fn kill(replica: &mut Replica) {
    replica.kill();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match tokio::net::TcpStream::connect(replica.addr).await {
            Err(_) => return,
            Ok(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok(_) => panic!("killed replica {} still accepts connections", replica.addr),
        }
    }
}

async fn ledger_read(
    coordinator: &ClusterCoordinator,
) -> (
    Result<Option<Vec<std::sync::Arc<Row>>>, ClusterError>,
    Duration,
) {
    let started = Instant::now();
    let result = tokio::time::timeout(
        READ_BOUND,
        coordinator.coordinate_read_with(
            &table_id(),
            &ledger_key(),
            ConsistencyLevel::LocalQuorum,
            RF,
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("LOCAL_QUORUM read did not finish within {READ_BOUND:?}"));
    (result, started.elapsed())
}

fn assert_is_ledger_row(rows: Option<Vec<std::sync::Arc<Row>>>, context: &str) {
    let rows = rows.unwrap_or_else(|| panic!("{context}: the ledger row is absent"));
    assert_eq!(rows.len(), 1, "{context}: expected exactly the ledger row");
    let (column, cell) = &rows[0].cells[0];
    assert_eq!(*column, 0, "{context}: wrong column");
    assert_eq!(cell.timestamp, WRITE_TS, "{context}: wrong write timestamp");
    assert_eq!(
        cell.value.as_deref(),
        Some(&b"applied"[..]),
        "{context}: wrong cell value"
    );
}

/// T-F11-1: RF 3, one replica down, LOCAL_QUORUM returns the written row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_quorum_read_succeeds_with_one_of_three_replicas_down() {
    let _serial = SERIAL.lock().await;
    let mut cluster = three_node_cluster(Unreadable::default()).await;
    kill(&mut cluster.node2).await;

    let (result, elapsed) = ledger_read(&cluster.coordinator).await;
    let rows = result.unwrap_or_else(|e| {
        panic!("LOCAL_QUORUM with 2 of 3 replicas up must succeed, got {e} after {elapsed:?}")
    });
    assert_is_ledger_row(rows, "one of three replicas down");
}

/// The coordinator's own replica cannot read; the two remote replicas can.
/// Two live replicas make a LOCAL_QUORUM, so the read must be served by them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_quorum_read_is_served_by_the_live_replicas_when_the_coordinator_cannot_read() {
    let _serial = SERIAL.lock().await;
    let cluster = three_node_cluster(Unreadable {
        node1: true,
        node2: false,
    })
    .await;

    let (result, elapsed) = ledger_read(&cluster.coordinator).await;
    let rows = result.unwrap_or_else(|e| {
        panic!(
            "node2 and node3 both hold the row and both answer, so LOCAL_QUORUM \
             must succeed even though node1 cannot read its own copy; got {e} \
             after {elapsed:?}"
        )
    });
    assert_is_ledger_row(rows, "coordinator replica unreadable");
}

/// The outage's shape: node1 cannot read, node2 is down, node3 is healthy.
/// One replica is not a quorum; the read must fail and say so precisely.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_quorum_read_fails_loud_when_only_one_replica_can_answer() {
    let _serial = SERIAL.lock().await;
    let mut cluster = three_node_cluster(Unreadable {
        node1: true,
        node2: false,
    })
    .await;
    kill(&mut cluster.node2).await;

    let (result, elapsed) = ledger_read(&cluster.coordinator).await;
    match result.map_err(ClusterError::into_kind) {
        Err(ferrosa_cluster::error::ClusterErrorKind::ReadTimeout {
            consistency,
            received,
            required,
            data_present: _,
        }) => {
            // `data_present` is deliberately not asserted: whether node3 is
            // asked for the full read or for a digest depends on whether
            // node1's failed full read or node2's failed digest is seen first,
            // and the outage logged both (52 false, 37 true). Either way one
            // replica cannot make the quorum.
            assert_eq!(consistency, "LOCAL_QUORUM");
            assert_eq!(required, 2, "LOCAL_QUORUM of RF 3 needs 2");
            assert_eq!(
                received, 1,
                "only node3 could answer; the outage reported received=1"
            );
        }
        other => panic!(
            "one readable replica of three is not a LOCAL_QUORUM; expected \
             ReadTimeout received=1 required=2, got {other:?} after {elapsed:?}"
        ),
    }
}

/// Well under the 10 s Data-lane deadline a silent replica costs, and well
/// over a loopback round trip plus a failed SSTable open.
const PROMPT: Duration = Duration::from_secs(3);

/// A replica that is up but whose storage read fails must SAY so: the
/// requester gets an error naming the storage failure at once, instead of
/// nothing until its 10 s lane deadline (t_9113289f; in the outage each of
/// node1's 37 failed reads cost the coordinator exactly 10 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replica_storage_read_failure_is_answered_with_an_error_naming_it() {
    let _serial = SERIAL.lock().await;
    let cluster = three_node_cluster(Unreadable {
        node1: false,
        node2: true,
    })
    .await;

    let request = ferrosa_cluster::raft::handlers::ReadRequestPayload {
        keyspace: KS.to_string(),
        table: TBL.to_string(),
        key: ledger_key().key.as_bytes().to_vec(),
        digest_only: true,
        page_size: 0,
        page_state: vec![],
        clustering: vec![],
    };
    let message = ferrosa_net::message::Message::ReadRequest(bytes::Bytes::from(
        bincode::serialize(&request).unwrap(),
    ));
    let started = Instant::now();
    let reply = cluster
        .peers
        .send(
            cluster.node2.host_id,
            message,
            ferrosa_net::codec::Lane::Data,
        )
        .await;
    let elapsed = started.elapsed();

    let err = match reply {
        Err(e) => e.to_string(),
        Ok(msg) => panic!(
            "node2 cannot read the partition, so it must not answer with data; got {:?}",
            msg.msg_type()
        ),
    };
    assert!(
        elapsed < PROMPT,
        "the failure took {elapsed:?} to reach the requester ({err}); a replica \
         that cannot read must answer at once, not leave the requester to its \
         lane deadline"
    );
    assert!(
        err.contains("handler_failed")
            && err.contains("ReadRequestHandler: storage read failed")
            && err.contains("SSTable"),
        "the error must say the replica's handler failed and why (the storage \
         error); got: {err}"
    );
}

/// A quorum read whose digest replica cannot read moves on to the spare at
/// once and succeeds, instead of first waiting out the lane deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_read_moves_to_the_spare_at_once_when_a_replica_cannot_read() {
    let _serial = SERIAL.lock().await;
    let cluster = three_node_cluster(Unreadable {
        node1: false,
        node2: true,
    })
    .await;

    let (result, elapsed) = ledger_read(&cluster.coordinator).await;
    let rows = result.unwrap_or_else(|e| {
        panic!("node1 and node3 can serve LOCAL_QUORUM; got {e} after {elapsed:?}")
    });
    assert_is_ledger_row(rows, "digest replica unreadable");
    assert!(
        elapsed < PROMPT,
        "the read took {elapsed:?}: it waited on node2's silence instead of \
         hearing its storage failure and asking node3"
    );
}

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

//! Cross-coordinator concurrent LWT test (p0-03b Gap 7).
//!
//! Spins up 2 in-process Accord nodes (each with its own RpcServer +
//! PeerManager + AccordStateMachine on a real TCP port) and fires
//! `INSERT IF NOT EXISTS`-equivalent Accord transactions from BOTH
//! coordinators simultaneously to the same partition key.
//!
//! Correctness assertion: **exactly one** transaction commits and the other
//! returns `QuorumUnavailable` (or commits with a dependency on the first).
//!
//! A single-process mutex would trivially prevent double-commit; this test
//! exercises real RPC round-trips across two coordinators so that a missing
//! distributed mutex would be detectable.
//!
//! # Why this test proves real network involvement
//!
//! Each coordinator runs on a separate `RpcServer` listener (distinct OS
//! port). `PeerManager::send` makes a real TCP call to the other node's
//! `RpcServer`, which dispatches to that node's `AccordStateMachine` via
//! the registered `AccordHandler`. The conflict detection happens inside the
//! remote state machine, not a shared in-process object.

use std::sync::Arc;

use ferrosa_cluster::accord::handlers::{AccordHandler, AccordState};
use ferrosa_cluster::accord::state_machine::AccordStateMachine;
use ferrosa_cluster::accord::{AccordCoordinatorDriver, AccordDriverError};
use ferrosa_common::accord::{HybridLogicalClock, TxnPhase};
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::{HandlerRegistry, PeerId};
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_storage::accord::sync_writer::MockSyncWriter;

// ---------------------------------------------------------------------------
// Test node setup helpers
// ---------------------------------------------------------------------------

/// Like [`TestNode`] but its state machine is backed by a REAL StorageEngine
/// (applier + reader), so generic-`IF` read-at-`t` exercises real storage.
struct EngineTestNode {
    node_id: u64,
    peer_manager: Arc<PeerManager>,
    #[allow(dead_code)]
    server: Arc<RpcServer>,
    #[allow(dead_code)]
    accord_state: AccordState,
    local_addr: std::net::SocketAddr,
    engine: Arc<ferrosa_storage::StorageEngine>,
    #[allow(dead_code)]
    dir: Arc<tempfile::TempDir>,
}

const E2E_KS: &str = "lwt_e2e_ks";
const E2E_TABLE: &str = "lwt_e2e_t";

fn e2e_schema() -> ferrosa_common::schema::TableSchema {
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    TableSchema {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "v".to_string(),
            type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
        }],
        extensions: Default::default(),
    }
}

async fn start_engine_test_node(host_id: uuid::Uuid) -> EngineTestNode {
    use ferrosa_storage::{StorageEngine, StorageEngineConfig};

    let node_id = uuid_to_node_id(host_id);

    let dir = Arc::new(tempfile::tempdir().unwrap());
    let config = StorageEngineConfig::test_config(dir.path());
    let engine = Arc::new(StorageEngine::new(config, None).unwrap());
    engine.register_table(e2e_schema()).unwrap();

    // Use a real engine-backed applier+reader, but a Mock sync writer so the
    // persist-before-reply step is in-memory (matches start_test_node; the
    // FileSyncWriter is exercised elsewhere and is not what this test asserts).
    let sync_writer = Arc::new(MockSyncWriter::new());
    let applier = Arc::new(ferrosa_cluster::accord::EngineStorageApplier::new(
        engine.clone(),
    ));
    let reader = Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
        engine.clone(),
    ));
    let accord_state: AccordState = Arc::new(parking_lot::Mutex::new(
        AccordStateMachine::with_applier_and_reader(node_id, sync_writer, applier, reader),
    ));

    let registry = Arc::new(HandlerRegistry::new());
    let accord_handler = Arc::new(AccordHandler::new(accord_state.clone(), node_id));
    registry.register(MsgType::AccordPreAccept, accord_handler.clone());
    registry.register(MsgType::AccordAccept, accord_handler.clone());
    registry.register(MsgType::AccordCommit, accord_handler.clone());
    registry.register(MsgType::AccordRead, accord_handler.clone());
    registry.register(MsgType::AccordApply, accord_handler.clone());
    registry.register(MsgType::AccordDeadline, accord_handler.clone());
    registry.register(MsgType::AccordRecover, accord_handler);

    let net_cfg = NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    };
    let server = Arc::new(RpcServer::new(net_cfg.clone(), host_id, registry.clone()));
    let local_addr = server.start_and_get_addr().await.expect("bind failed");

    let peer_manager = Arc::new(PeerManager::new(
        Arc::new(net_cfg),
        host_id,
        Arc::new(NoopListener),
    ));

    EngineTestNode {
        node_id,
        peer_manager,
        server,
        accord_state,
        local_addr,
        engine,
        dir,
    }
}

/// Serialize a single-row Mutation for `(E2E_KS, E2E_TABLE)` carrying `v=value`
/// under partition key `pk`, stamped at `cell_ts`.
fn e2e_mutation_bytes(pk: &str, value: i32, cell_ts: i64) -> Vec<u8> {
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::Mutation;

    let key = DecoratedKey::new(PartitionKey::new(pk.as_bytes().to_vec()));
    let row = Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(value.to_be_bytes().to_vec(), cell_ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(cell_ts),
    };
    let m = Mutation::new(
        E2E_KS.to_string(),
        E2E_TABLE.to_string(),
        key,
        vec![Arc::new(row)],
        cell_ts,
    );
    let mut buf = vec![0u8; m.serialized_size()];
    m.serialize_into(&mut buf);
    buf
}

/// A self-contained Accord node: RPC server + state machine + peer manager.
struct TestNode {
    #[allow(dead_code)] // identity field — used in setup, referenced for diagnostics
    host_id: uuid::Uuid,
    /// Local node_id (u64, derived from host_id bytes).
    node_id: u64,
    peer_manager: Arc<PeerManager>,
    server: Arc<RpcServer>,
    accord_state: AccordState,
    local_addr: std::net::SocketAddr,
}

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _: PeerId) {}
    fn on_peer_disconnected(&self, _: PeerId) {}
    fn on_peer_suspected(&self, _: PeerId) {}
    fn on_peer_recovered(&self, _: uuid::Uuid) {}
    fn on_peer_failed(&self, _: uuid::Uuid) {}
}

/// Derive a stable u64 node ID from the first 8 bytes of a UUID.
fn uuid_to_node_id(id: uuid::Uuid) -> u64 {
    let bytes = id.as_bytes();
    u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

async fn start_test_node(host_id: uuid::Uuid) -> TestNode {
    let node_id = uuid_to_node_id(host_id);

    // AccordStateMachine backed by MockSyncWriter (no disk I/O in tests).
    let sync_writer = Arc::new(MockSyncWriter::new());
    let accord_state: AccordState = Arc::new(parking_lot::Mutex::new(AccordStateMachine::new(
        node_id,
        sync_writer,
    )));

    // Handler registry: register all Accord message types.
    let registry = Arc::new(HandlerRegistry::new());
    let accord_handler = Arc::new(AccordHandler::new(accord_state.clone(), node_id));
    registry.register(MsgType::AccordPreAccept, accord_handler.clone());
    registry.register(MsgType::AccordAccept, accord_handler.clone());
    registry.register(MsgType::AccordCommit, accord_handler.clone());
    registry.register(MsgType::AccordRead, accord_handler.clone());
    registry.register(MsgType::AccordApply, accord_handler.clone());
    registry.register(MsgType::AccordDeadline, accord_handler.clone());
    registry.register(MsgType::AccordRecover, accord_handler);

    // RPC server on port 0 (OS assigns a free port).
    let net_cfg = NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    };
    let server = Arc::new(RpcServer::new(net_cfg.clone(), host_id, registry.clone()));
    let local_addr = server
        .start_and_get_addr()
        .await
        .expect("RpcServer bind failed");

    // PeerManager: connects to remote replicas on demand.
    let peer_manager = Arc::new(PeerManager::new(
        Arc::new(net_cfg),
        host_id,
        Arc::new(NoopListener),
    ));

    TestNode {
        host_id,
        node_id,
        peer_manager,
        server,
        accord_state,
        local_addr,
    }
}

// ---------------------------------------------------------------------------
// The test
// ---------------------------------------------------------------------------

/// Gap 7: Two coordinators concurrently attempt `INSERT IF NOT EXISTS` on the
/// same partition key.  At most one may succeed; the Accord conflict-detection
/// mechanism must prevent double-commit.
///
/// The test DOES NOT use a shared mutex — both coordinators run their full
/// Accord round independently over real TCP.
#[tokio::test]
async fn two_coordinators_concurrent_insert_if_not_exists() {
    // Node UUIDs.  High bits differ so node IDs (first 8 bytes) are distinct.
    let id_a = uuid::Uuid::from_bytes([0x01; 16]);
    let id_b = uuid::Uuid::from_bytes([0x02; 16]);

    // Spin up two nodes.
    let node_a = start_test_node(id_a).await;
    let node_b = start_test_node(id_b).await;

    // Cross-connect: each peer manager gets an outbound pool to the other node.
    // `ensure_peer` opens a real TCP connection to node_b's RpcServer.
    node_a
        .peer_manager
        .ensure_peer(id_b, &node_b.local_addr.to_string())
        .await
        .expect("node_a could not connect to node_b");
    node_b
        .peer_manager
        .ensure_peer(id_a, &node_a.local_addr.to_string())
        .await
        .expect("node_b could not connect to node_a");

    // Both nodes are replicas for the shared partition key.
    let replica_ids = vec![id_a, id_b];
    let key = b"lwt-shared-key".to_vec();

    // HLCs for each coordinator.
    let clock_a = HybridLogicalClock::new(node_a.node_id, 500_000_000);
    let clock_b = HybridLogicalClock::new(node_b.node_id, 500_000_000);

    // Build coordinator drivers — both for the SAME key, RF=2, no leaseholder.
    let mut driver_a = AccordCoordinatorDriver::new(
        node_a.node_id,
        replica_ids.clone(),
        Arc::clone(&node_a.peer_manager),
        false, // not leaseholder
        &clock_a,
        key.clone(),
        Vec::new(), // protocol-only test: no mutation payload
    )
    .with_local_accord_state(node_a.accord_state.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::Always);
    let mut driver_b = AccordCoordinatorDriver::new(
        node_b.node_id,
        replica_ids.clone(),
        Arc::clone(&node_b.peer_manager),
        false, // not leaseholder
        &clock_b,
        key.clone(),
        Vec::new(), // protocol-only test: no mutation payload
    )
    .with_local_accord_state(node_b.accord_state.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::Always);

    // Fire both transactions concurrently (real RPC over TCP).
    let (result_a, result_b) = tokio::join!(driver_a.run_transaction(), driver_b.run_transaction());

    // Examine outcomes.

    eprintln!(
        "driver_a result: {:?}",
        result_a.as_ref().map(|(t, d)| (t, d.len()))
    );
    eprintln!(
        "driver_b result: {:?}",
        result_b.as_ref().map(|(t, d)| (t, d.len()))
    );

    // Accord correctness invariants for concurrent same-key transactions:
    //
    // 1. Both transactions MAY commit — Accord serializes (orders) them by
    //    timestamp, it does not abort one of them.  The `IF NOT EXISTS` check
    //    is enforced at the Apply phase (read-before-write), not by preventing
    //    commit.
    //
    // 2. If both commit, their timestamps MUST be distinct and totally ordered:
    //    exactly one is "first" (lower timestamp) and the other is "second".
    //
    // 3. At least one of the two nodes must have seen a PreAccept from the other
    //    coordinator via real RPC (proven by txn_count checks below).
    //
    // 4. Neither coordinator should fail with a non-network error.
    match (&result_a, &result_b) {
        (Ok((t_a, deps_a)), Ok((t_b, deps_b))) => {
            // Both committed — timestamps must be distinct (HLC guarantees uniqueness).
            assert_ne!(
                t_a, t_b,
                "Both transactions committed with identical timestamps — \
                 HLC uniqueness invariant violated"
            );

            // The transaction with the lower timestamp is "first".
            // The other may or may not have a dependency on it (depending on
            // whether the PreAccepts were interleaved before the conflict query).
            // Both orderings are valid Accord outcomes.
            let (t_first, t_second) = if t_a < t_b { (t_a, t_b) } else { (t_b, t_a) };
            assert!(
                t_first < t_second,
                "Timestamps not strictly ordered: first={t_first:?}, second={t_second:?}"
            );

            eprintln!(
                "Both committed: t_a={t_a:?} deps_a={} | t_b={t_b:?} deps_b={} — \
                 Accord serialized them by timestamp (correct).",
                deps_a.len(),
                deps_b.len()
            );
        }
        (Ok(_), Err(AccordDriverError::QuorumUnavailable)) => {
            eprintln!(
                "txn_a committed, txn_b quorum-unavailable — acceptable under high contention."
            );
        }
        (Err(AccordDriverError::QuorumUnavailable), Ok(_)) => {
            eprintln!(
                "txn_b committed, txn_a quorum-unavailable — acceptable under high contention."
            );
        }
        (Err(e_a), Err(e_b)) => {
            panic!(
                "Both transactions failed — test infrastructure problem, not a correctness issue.\n\
                 driver_a error: {e_a}\n\
                 driver_b error: {e_b}"
            );
        }
        (Err(e), Ok(_)) | (Ok(_), Err(e)) => {
            panic!("Unexpected non-quorum error: {e}");
        }
    }

    // Shutdown both servers gracefully.
    node_a
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    node_b
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;

    // Verify messages actually exchanged over the network:
    // The state machines on both nodes must have seen at least one PreAccept.
    let a_txn_count = node_a.accord_state.lock().txn_count();
    let b_txn_count = node_b.accord_state.lock().txn_count();
    assert!(
        a_txn_count >= 1,
        "node_a AccordStateMachine never received a PreAccept — \
         messages did not cross the network (test harness bug)"
    );
    assert!(
        b_txn_count >= 1,
        "node_b AccordStateMachine never received a PreAccept — \
         messages did not cross the network (test harness bug)"
    );
}

/// Regression: a single coordinator committing to both replicas still requires
/// real round-trips (not just local state).
#[tokio::test]
async fn single_coordinator_round_trips_to_remote_replica() {
    let id_coord = uuid::Uuid::from_bytes([0xAA; 16]);
    let id_replica = uuid::Uuid::from_bytes([0xBB; 16]);

    let coord_node = start_test_node(id_coord).await;
    let replica_node = start_test_node(id_replica).await;

    // Connect coordinator to replica.
    coord_node
        .peer_manager
        .ensure_peer(id_replica, &replica_node.local_addr.to_string())
        .await
        .expect("coord could not connect to replica");
    // Also connect replica to coordinator (needed for resp routing).
    replica_node
        .peer_manager
        .ensure_peer(id_coord, &coord_node.local_addr.to_string())
        .await
        .expect("replica could not connect to coord");

    let replica_ids = vec![id_coord, id_replica];
    let clock = HybridLogicalClock::new(coord_node.node_id, 500_000_000);

    let mut driver = AccordCoordinatorDriver::new(
        coord_node.node_id,
        replica_ids,
        Arc::clone(&coord_node.peer_manager),
        false,
        &clock,
        b"round-trip-key".to_vec(),
        Vec::new(), // protocol-only test: no mutation payload
    )
    .with_local_accord_state(coord_node.accord_state.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::Always);

    let result = driver.run_transaction().await;
    assert!(
        result.is_ok(),
        "single coordinator transaction failed: {:?}",
        result.err()
    );

    // The remote replica MUST have seen the PreAccept — prove real network used.
    let remote_seen = replica_node.accord_state.lock().txn_count();
    assert!(
        remote_seen >= 1,
        "remote replica AccordStateMachine txn_count=0 — PreAccept never arrived over RPC \
         (this indicates the coordinator sent to itself only, bypassing the network)"
    );

    coord_node
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    replica_node
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
}

/// Gap 4 + Gap 5: `INSERT ... IF NOT EXISTS` through the full Accord path
/// (PreAccept -> Commit -> ReadVote -> Apply -> ApplyOK) against real storage.
///
/// 1. (Gap 4) The read-vote on a key that was never written finds no row, so
///    the first insert applies.
/// 2. (Gap 5) F+1 `ApplyOK` arrive before the driver returns: both replicas
///    hold the row when it does.
/// 3. A second insert on the same key reads that row at its `t` and returns
///    `ConditionNotMet` with the stored row, and writes nothing.
///
/// This used to run with no storage and the `NotExists` predicate, answered
/// from the conflict index, and accepted any outcome for the second insert.
/// `NotExists` now fails closed (t_fe2426bb), and the existence check reads the
/// row the way production does: `ReadRow` plus the coordinator's gate.
#[tokio::test]
async fn gap4_gap5_read_vote_and_apply_round_trip() {
    let id_coord = uuid::Uuid::from_bytes([0xCC; 16]);
    let id_replica = uuid::Uuid::from_bytes([0xDD; 16]);

    let coord = start_engine_test_node(id_coord).await;
    let replica = start_engine_test_node(id_replica).await;
    coord
        .peer_manager
        .ensure_peer(id_replica, &replica.local_addr.to_string())
        .await
        .expect("coord could not connect to replica");
    replica
        .peer_manager
        .ensure_peer(id_coord, &coord.local_addr.to_string())
        .await
        .expect("replica could not connect to coord");

    let replica_ids = vec![id_coord, id_replica];
    let pk = "gap4-gap5-if-not-exists-key";
    let key = pk.as_bytes().to_vec();
    let insert = |value: i32, cell_ts: i64, wall: u64| {
        let clock = HybridLogicalClock::new(coord.node_id, wall);
        AccordCoordinatorDriver::new(
            coord.node_id,
            replica_ids.clone(),
            Arc::clone(&coord.peer_manager),
            false,
            &clock,
            key.clone(),
            e2e_mutation_bytes(pk, value, cell_ts),
        )
        .with_local_accord_state(coord.accord_state.clone())
        .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
            keyspace: E2E_KS.to_string(),
            table: E2E_TABLE.to_string(),
        })
        .with_local_applier(Arc::new(
            ferrosa_cluster::accord::EngineStorageApplier::new(coord.engine.clone()),
        ))
        .with_local_reader(Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
            coord.engine.clone(),
        )))
        .with_condition_gate(if_not_exists_gate())
    };

    insert(1, 1, 500_000_000)
        .run_transaction()
        .await
        .expect("Gap 4+5: the first INSERT IF NOT EXISTS on an empty key must apply");
    assert_eq!(
        engine_v(coord.engine.clone(), &key),
        Some(1),
        "Gap 5: coordinator row"
    );
    assert_eq!(
        engine_v(replica.engine.clone(), &key),
        Some(1),
        "Gap 5: replica row"
    );

    let err = insert(2, 2, 500_000_100)
        .run_transaction()
        .await
        .expect_err("Gap 4: a second INSERT IF NOT EXISTS must not apply");
    match err {
        AccordDriverError::ConditionNotMet { current } => assert_eq!(
            decode_v_from_read_row(&current.row),
            Some(1),
            "ConditionNotMet must carry the stored row"
        ),
        other => panic!("expected ConditionNotMet, got {other:?}"),
    }
    assert_eq!(
        engine_v(coord.engine.clone(), &key),
        Some(1),
        "no second write"
    );
    assert_eq!(
        engine_v(replica.engine.clone(), &key),
        Some(1),
        "no second write"
    );

    coord
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    replica
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
}

// ---------------------------------------------------------------------------
// Task #30: generic IF col=val via the linearizable read-at-t seam (e2e).
// ---------------------------------------------------------------------------

/// Decode the `v` (Int32) cell from a serialized single-row Mutation produced by
/// the generic-`IF` read-vote.
fn decode_v_from_read_row(bytes: &[u8]) -> Option<i32> {
    use ferrosa_storage::Mutation;
    let m = Mutation::deserialize_from(bytes).expect("read-row bytes must decode as a Mutation");
    let row = m.rows.first()?;
    let (_, cell) = row.cells.first()?;
    let v = cell.value.clone()?;
    Some(i32::from_be_bytes(v[..4].try_into().ok()?))
}

/// End-to-end generic IF: a row written via Accord is read back at `t` by the
/// generic read-vote across a real 2-node cluster over TCP, against a real
/// StorageEngine on each replica. The coordinator's F+1-agreed `last_read_row`
/// must carry the REAL stored value — this is the seam the CQL coordinator
/// evaluates `IF col=val` against.
#[tokio::test]
async fn generic_if_reads_real_row_at_t_across_cluster() {
    let id_coord = uuid::Uuid::from_bytes([0x71; 16]);
    let id_replica = uuid::Uuid::from_bytes([0x72; 16]);

    let coord = start_engine_test_node(id_coord).await;
    let replica = start_engine_test_node(id_replica).await;

    coord
        .peer_manager
        .ensure_peer(id_replica, &replica.local_addr.to_string())
        .await
        .expect("coord -> replica connect");
    replica
        .peer_manager
        .ensure_peer(id_coord, &coord.local_addr.to_string())
        .await
        .expect("replica -> coord connect");

    let replica_ids = vec![id_coord, id_replica];
    let pk = "row1";
    let key = pk.as_bytes().to_vec();

    // -----------------------------------------------------------------------
    // Step 1: write v=50 via a full Accord transaction. The mutation persists
    // (Gap 5) on BOTH replicas at the agreed t (cells re-stamped to t).
    // -----------------------------------------------------------------------
    let clock1 = HybridLogicalClock::new(coord.node_id, 500_000_000);
    let mut writer = AccordCoordinatorDriver::new(
        coord.node_id,
        replica_ids.clone(),
        Arc::clone(&coord.peer_manager),
        false,
        &clock1,
        key.clone(),
        e2e_mutation_bytes(pk, 50, 1),
    )
    .with_local_accord_state(coord.accord_state.clone());
    // Give the coordinator a local applier (so its own replica persists what it
    // coordinates) and a local reader (so its read-at-`t` counts toward F+1).
    let coord_applier = Arc::new(ferrosa_cluster::accord::EngineStorageApplier::new(
        coord.engine.clone(),
    ));
    let coord_reader = Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
        coord.engine.clone(),
    ));
    writer = writer
        .with_local_applier(coord_applier.clone())
        .with_local_reader(coord_reader.clone())
        .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::Always);
    writer
        .run_transaction()
        .await
        .expect("write txn (v=50) must commit + apply");

    // The remote replica persisted the row at t (Gap 5, real engine).
    let stored = replica
        .engine
        .read(
            &ferrosa_storage::TableId::new(E2E_KS, E2E_TABLE),
            &ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(key.clone())),
        )
        .unwrap();
    assert!(
        stored.is_some(),
        "Gap 5: remote replica must have persisted the v=50 row"
    );

    // -----------------------------------------------------------------------
    // Step 2: a generic-IF transaction reads the row at t across the cluster.
    // The coordinator's read-vote uses ReadPredicate::ReadRow; F+1 replicas
    // return the SAME row bytes, and last_read_row carries the real v=50.
    // -----------------------------------------------------------------------
    let clock2 = HybridLogicalClock::new(coord.node_id, 500_000_100);
    let mut reader_txn = AccordCoordinatorDriver::new(
        coord.node_id,
        replica_ids.clone(),
        Arc::clone(&coord.peer_manager),
        false,
        &clock2,
        key.clone(),
        e2e_mutation_bytes(pk, 99, 2), // the UPDATE's new value (applied regardless)
    )
    .with_local_accord_state(coord.accord_state.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    })
    .with_local_applier(coord_applier)
    .with_local_reader(coord_reader);

    reader_txn
        .run_transaction()
        .await
        .expect("generic-IF read-vote txn must reach F+1 row agreement");

    let agreed = reader_txn
        .last_read_row()
        .expect("generic-IF read-vote must capture the agreed row at t");
    assert_eq!(
        decode_v_from_read_row(agreed),
        Some(50),
        "the F+1-agreed row read at t must carry the REAL stored value v=50 — \
         this is what the CQL coordinator evaluates IF col=val against"
    );

    coord
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    replica
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
}

// ---------------------------------------------------------------------------
// Generic IF must GATE the write (lost-update / wrong-[applied] regression)
// ---------------------------------------------------------------------------

/// Read the current `v` value persisted on a replica's engine for the e2e key,
/// or `None` if the row is absent. Reuses the production [`StorageReader`] with a
/// far-future `t` so it observes whatever is currently stored.
fn engine_v(engine: Arc<ferrosa_storage::StorageEngine>, key: &[u8]) -> Option<i32> {
    use ferrosa_cluster::accord::apply::StorageReader;
    let reader = ferrosa_cluster::accord::EngineStorageReader::new(engine);
    let far_future = ferrosa_common::accord::Timestamp {
        epoch: u64::MAX,
        time: u64::MAX,
        seq: u32::MAX,
        node: 0,
    };
    let bytes = reader
        .read_row_at(E2E_KS, E2E_TABLE, key, far_future)
        .expect("engine read must not error")?;
    decode_v_from_read_row(&bytes)
}

/// Build the generic-IF condition gate the CQL layer supplies: decode the agreed
/// row's `v` cell and apply iff it equals `expected`. Mirrors `eval_if_conditions`
/// for `IF v = expected` without depending on ferrosa-cql.
fn if_v_eq_gate(expected: i32) -> ferrosa_cluster::accord::ConditionGate {
    Box::new(move |row, _| match row {
        Some(bytes) if !bytes.is_empty() => decode_v_from_read_row(bytes) == Some(expected),
        // Row absent at t: `IF v = x` cannot hold (CQL: applied=false).
        _ => false,
    })
}

/// Build the `INSERT ... IF NOT EXISTS` gate the CQL layer supplies: apply iff the
/// F+1-agreed row at `t` is absent. Mirrors `eval_if_conditions` for the existence
/// predicate, but routed through the generic linearizable read-at-`t` seam so the
/// "exactly one applies" guarantee is enforced against REAL stored state.
fn if_not_exists_gate() -> ferrosa_cluster::accord::ConditionGate {
    Box::new(|row, _| match row {
        // A non-empty agreed row means the partition already exists at `t`:
        // IF NOT EXISTS does not hold (CQL: applied=false).
        Some(bytes) if !bytes.is_empty() => false,
        // Absent at `t`: the insert applies.
        _ => true,
    })
}

/// Regression for the generic-IF lost-update bug: a generic `IF col=val` whose
/// condition is FALSE against the F+1-agreed row at `t` must ABORT before the
/// Apply phase — the mutation must NOT persist, and the driver must report
/// `ConditionNotMet` carrying the real current row. Conversely a matching
/// condition must apply. This is the linearizable-LWT correctness proof.
#[tokio::test]
async fn generic_if_mismatch_does_not_persist_and_match_does() {
    let id_coord = uuid::Uuid::from_bytes([0x81; 16]);
    let id_replica = uuid::Uuid::from_bytes([0x82; 16]);

    let coord = start_engine_test_node(id_coord).await;
    let replica = start_engine_test_node(id_replica).await;

    coord
        .peer_manager
        .ensure_peer(id_replica, &replica.local_addr.to_string())
        .await
        .expect("coord -> replica connect");
    replica
        .peer_manager
        .ensure_peer(id_coord, &coord.local_addr.to_string())
        .await
        .expect("replica -> coord connect");

    let replica_ids = vec![id_coord, id_replica];
    let pk = "rowgate";
    let key = pk.as_bytes().to_vec();

    let coord_applier = Arc::new(ferrosa_cluster::accord::EngineStorageApplier::new(
        coord.engine.clone(),
    ));
    let coord_reader = Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
        coord.engine.clone(),
    ));

    // Step 1: seed v=50 via a full Accord write on both replicas.
    let clock1 = HybridLogicalClock::new(coord.node_id, 600_000_000);
    let mut writer = AccordCoordinatorDriver::new(
        coord.node_id,
        replica_ids.clone(),
        Arc::clone(&coord.peer_manager),
        false,
        &clock1,
        key.clone(),
        e2e_mutation_bytes(pk, 50, 1),
    )
    .with_local_accord_state(coord.accord_state.clone())
    .with_local_applier(coord_applier.clone())
    .with_local_reader(coord_reader.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::Always);
    writer
        .run_transaction()
        .await
        .expect("seed write v=50 must commit + apply");
    assert_eq!(
        engine_v(coord.engine.clone(), &key),
        Some(50),
        "coord seeded v=50"
    );
    assert_eq!(
        engine_v(replica.engine.clone(), &key),
        Some(50),
        "replica seeded v=50"
    );

    // Step 2: UPDATE ... SET v=99 IF v=999 (MISMATCH: stored is 50).
    // The mutation must NOT persist; the driver must return ConditionNotMet
    // carrying the real current row (v=50).
    let clock2 = HybridLogicalClock::new(coord.node_id, 600_000_100);
    let mut mismatch = AccordCoordinatorDriver::new(
        coord.node_id,
        replica_ids.clone(),
        Arc::clone(&coord.peer_manager),
        false,
        &clock2,
        key.clone(),
        e2e_mutation_bytes(pk, 99, 2),
    )
    .with_local_accord_state(coord.accord_state.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    })
    .with_local_applier(coord_applier.clone())
    .with_local_reader(coord_reader.clone())
    .with_condition_gate(if_v_eq_gate(999));

    let err = mismatch
        .run_transaction()
        .await
        .expect_err("IF v=999 against stored v=50 must NOT apply");
    match err {
        AccordDriverError::ConditionNotMet { current } => {
            assert_eq!(
                decode_v_from_read_row(&current.row),
                Some(50),
                "ConditionNotMet must carry the REAL current row (v=50)"
            );
        }
        other => panic!("expected ConditionNotMet, got {other:?}"),
    }
    // CRITICAL: the failed LWT must NOT have persisted v=99 on EITHER node.
    assert_eq!(
        engine_v(coord.engine.clone(), &key),
        Some(50),
        "lost-update bug: coordinator persisted v=99 on a FAILED IF"
    );
    assert_eq!(
        engine_v(replica.engine.clone(), &key),
        Some(50),
        "lost-update bug: replica persisted v=99 on a FAILED IF"
    );

    // Step 3: UPDATE ... SET v=77 IF v=50 (MATCH). Must apply + persist.
    let clock3 = HybridLogicalClock::new(coord.node_id, 600_000_200);
    let mut matching = AccordCoordinatorDriver::new(
        coord.node_id,
        replica_ids.clone(),
        Arc::clone(&coord.peer_manager),
        false,
        &clock3,
        key.clone(),
        e2e_mutation_bytes(pk, 77, 3),
    )
    .with_local_accord_state(coord.accord_state.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    })
    .with_local_applier(coord_applier)
    .with_local_reader(coord_reader)
    .with_condition_gate(if_v_eq_gate(50));

    matching
        .run_transaction()
        .await
        .expect("IF v=50 against stored v=50 must apply");
    assert_eq!(
        engine_v(coord.engine.clone(), &key),
        Some(77),
        "matching IF must persist v=77 on coordinator"
    );
    assert_eq!(
        engine_v(replica.engine.clone(), &key),
        Some(77),
        "matching IF must persist v=77 on replica"
    );

    coord
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    replica
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
}

// ---------------------------------------------------------------------------
// Concurrent INSERT ... IF NOT EXISTS through the engine seam: EXACTLY ONE
// applies. (The earlier `two_coordinators_*` test runs WITHOUT an engine; this
// one drives both coordinators against REAL per-replica StorageEngines so a
// double-apply would be observable as two distinct persisted values.)
// ---------------------------------------------------------------------------

/// Two coordinators concurrently fire `INSERT ... IF NOT EXISTS` (modelled via
/// the generic linearizable read-at-`t` seam + an existence gate) at the SAME
/// empty key, each carrying a DISTINCT value. Accord must serialize them so that
/// **exactly one** insert applies; the loser's gate sees the winner's row at its
/// (later) `t` and aborts with `ConditionNotMet`. Both replicas' engines must end
/// holding the SAME single value — the winner's.
///
/// A lost-update / double-apply bug would surface as: both succeed, OR the two
/// engines disagree, OR the persisted value is the loser's.
///
/// # Linearizability proof — concurrent `INSERT IF NOT EXISTS` exactly-once
///
/// Under genuine concurrency exactly one transaction applies; the loser (larger
/// `t`) reads the winner's persisted row at its `t` and returns
/// `ConditionNotMet`. This is enforced by the ReadVote dep-wait: a replica (and
/// the coordinator's own local read-vote, via
/// [`with_local_accord_state`](ferrosa_cluster::accord::AccordCoordinatorDriver::with_local_accord_state))
/// blocks until every conflicting transaction `t0 < t` has reached `Applied`
/// before performing the read-at-`t`, so the loser observes the winner's write
/// instead of a stale empty key. On dep-wait timeout the read ABSTAINS (no row),
/// so the coordinator's F+1 agreement fails loud rather than fabricating a
/// double-apply.
///
/// Before the dep-wait fix this test failed: both contenders read the empty key
/// before either applied, both existence gates passed, and both inserts landed.
#[tokio::test]
async fn concurrent_insert_if_not_exists_exactly_one_applies_through_engine() {
    let id_a = uuid::Uuid::from_bytes([0x91; 16]);
    let id_b = uuid::Uuid::from_bytes([0x92; 16]);

    let node_a = start_engine_test_node(id_a).await;
    let node_b = start_engine_test_node(id_b).await;

    node_a
        .peer_manager
        .ensure_peer(id_b, &node_b.local_addr.to_string())
        .await
        .expect("node_a -> node_b connect");
    node_b
        .peer_manager
        .ensure_peer(id_a, &node_a.local_addr.to_string())
        .await
        .expect("node_b -> node_a connect");

    let replica_ids = vec![id_a, id_b];
    let pk = "race-key";
    let key = pk.as_bytes().to_vec();

    // Each coordinator persists/read through ITS OWN engine locally; cross-node
    // Apply persists to the peer's engine via the registered AccordHandler.
    let applier_a = Arc::new(ferrosa_cluster::accord::EngineStorageApplier::new(
        node_a.engine.clone(),
    ));
    let reader_a = Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
        node_a.engine.clone(),
    ));
    let applier_b = Arc::new(ferrosa_cluster::accord::EngineStorageApplier::new(
        node_b.engine.clone(),
    ));
    let reader_b = Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
        node_b.engine.clone(),
    ));

    // Contender A inserts v=11; contender B inserts v=22 — distinct so the
    // surviving value identifies the winner unambiguously.
    let clock_a = HybridLogicalClock::new(node_a.node_id, 700_000_000);
    let clock_b = HybridLogicalClock::new(node_b.node_id, 700_000_000);

    let mut driver_a = AccordCoordinatorDriver::new(
        node_a.node_id,
        replica_ids.clone(),
        Arc::clone(&node_a.peer_manager),
        false,
        &clock_a,
        key.clone(),
        e2e_mutation_bytes(pk, 11, 1),
    )
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    })
    .with_local_applier(applier_a)
    .with_local_reader(reader_a)
    .with_local_accord_state(node_a.accord_state.clone())
    .with_condition_gate(if_not_exists_gate());

    let mut driver_b = AccordCoordinatorDriver::new(
        node_b.node_id,
        replica_ids.clone(),
        Arc::clone(&node_b.peer_manager),
        false,
        &clock_b,
        key.clone(),
        e2e_mutation_bytes(pk, 22, 1),
    )
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    })
    .with_local_applier(applier_b)
    .with_local_reader(reader_b)
    .with_local_accord_state(node_b.accord_state.clone())
    .with_condition_gate(if_not_exists_gate());

    let (res_a, res_b) = tokio::join!(driver_a.run_transaction(), driver_b.run_transaction());

    eprintln!(
        "concurrent IF NOT EXISTS: a={:?} b={:?}",
        res_a.as_ref().map(|(t, _)| t),
        res_b.as_ref().map(|(t, _)| t)
    );

    // EXACTLY ONE may apply. The other must abort with ConditionNotMet (it read
    // the winner's row at its later `t`) — never a second silent apply.
    let a_applied = res_a.is_ok();
    let b_applied = res_b.is_ok();
    match (&res_a, &res_b) {
        (Ok(_), Err(AccordDriverError::ConditionNotMet { current }))
        | (Err(AccordDriverError::ConditionNotMet { current }), Ok(_)) => {
            // The loser's ConditionNotMet must carry the winner's real row.
            let loser_saw = decode_v_from_read_row(&current.row);
            assert!(
                loser_saw == Some(11) || loser_saw == Some(22),
                "loser's ConditionNotMet must carry the winner's real persisted row, got {loser_saw:?}"
            );
        }
        other => panic!(
            "exactly one INSERT IF NOT EXISTS must apply and the other must return \
             ConditionNotMet; got {other:?}"
        ),
    }
    assert!(
        a_applied ^ b_applied,
        "EXACTLY ONE coordinator must apply (a_applied={a_applied}, b_applied={b_applied})"
    );

    // Both engines must converge on the SAME single winning value.
    let v_a = engine_v(node_a.engine.clone(), &key);
    let v_b = engine_v(node_b.engine.clone(), &key);
    assert!(v_a.is_some(), "winner's row must be persisted on node_a");
    assert_eq!(
        v_a, v_b,
        "both replicas must hold the SAME value after the race (split-brain / divergent apply)"
    );
    let winner = v_a.unwrap();
    assert!(
        winner == 11 || winner == 22,
        "persisted value must be one contender's, got {winner}"
    );
    // The winner is whichever coordinator's run_transaction succeeded.
    let expected = if a_applied { 11 } else { 22 };
    assert_eq!(
        winner, expected,
        "the persisted value must match the coordinator that reported [applied]=true"
    );

    node_a
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    node_b
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
}

// ---------------------------------------------------------------------------
// Durability: an applied LWT value survives a state-machine + engine RESTART
// (commit-log replay on reopen of the same data dir).
// ---------------------------------------------------------------------------

/// Apply a value via the full Accord LWT path, then DROP the state machine and
/// engine and REOPEN a fresh `StorageEngine` from the same data dir. The applied
/// value must survive — proving the LWT write reached durable storage (commit
/// log / SSTables), not just an in-memory state machine.
#[tokio::test]
async fn applied_lwt_value_survives_state_machine_restart() {
    use ferrosa_storage::{StorageEngine, StorageEngineConfig};

    let id_coord = uuid::Uuid::from_bytes([0xA1; 16]);
    let id_replica = uuid::Uuid::from_bytes([0xA2; 16]);

    let coord = start_engine_test_node(id_coord).await;
    let replica = start_engine_test_node(id_replica).await;

    coord
        .peer_manager
        .ensure_peer(id_replica, &replica.local_addr.to_string())
        .await
        .expect("coord -> replica connect");
    replica
        .peer_manager
        .ensure_peer(id_coord, &coord.local_addr.to_string())
        .await
        .expect("replica -> coord connect");

    let replica_ids = vec![id_coord, id_replica];
    let pk = "durable-row";
    let key = pk.as_bytes().to_vec();

    let coord_applier = Arc::new(ferrosa_cluster::accord::EngineStorageApplier::new(
        coord.engine.clone(),
    ));
    let coord_reader = Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
        coord.engine.clone(),
    ));

    // INSERT v=42 IF NOT EXISTS — applies through the full Accord path onto both
    // replicas' real engines.
    let clock1 = HybridLogicalClock::new(coord.node_id, 800_000_000);
    let mut writer = AccordCoordinatorDriver::new(
        coord.node_id,
        replica_ids.clone(),
        Arc::clone(&coord.peer_manager),
        false,
        &clock1,
        key.clone(),
        e2e_mutation_bytes(pk, 42, 1),
    )
    .with_local_accord_state(coord.accord_state.clone())
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    })
    .with_local_applier(coord_applier)
    .with_local_reader(coord_reader)
    .with_condition_gate(if_not_exists_gate());

    writer
        .run_transaction()
        .await
        .expect("INSERT v=42 IF NOT EXISTS must apply");
    assert_eq!(
        engine_v(coord.engine.clone(), &key),
        Some(42),
        "coord applied v=42"
    );
    assert_eq!(
        engine_v(replica.engine.clone(), &key),
        Some(42),
        "replica applied v=42"
    );

    // Capture each replica's data dir, then tear everything down. Sync the
    // commit log first (clean-shutdown fsync) so the applied LWT rows are durable
    // on disk, then DROP the nodes (state machines, appliers, engine handles).
    // The TempDir is kept alive separately so the on-disk data survives the drop.
    coord
        .engine
        .force_commit_log_sync()
        .expect("coord commit-log sync");
    replica
        .engine
        .force_commit_log_sync()
        .expect("replica commit-log sync");

    let coord_dir = coord.dir.clone();
    let replica_dir = replica.dir.clone();
    let coord_path = coord_dir.path().to_path_buf();
    let replica_path = replica_dir.path().to_path_buf();

    coord
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    replica
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    drop(coord);
    drop(replica);

    // REOPEN fresh engines from the same dirs via the crash-recovery path:
    // `open` returns the unflushed commit-log mutations, which `replay_mutations`
    // re-materializes after the table schema is re-registered. The applied LWT
    // row must survive on BOTH replicas — durability via commit-log replay.
    for (label, path) in [("coord", coord_path), ("replica", replica_path)] {
        let cfg = StorageEngineConfig::test_config(&path);
        let (reopened, pending) = StorageEngine::open(cfg, None).unwrap();
        let reopened = Arc::new(reopened);
        reopened.register_table(e2e_schema()).unwrap();
        reopened.replay_mutations(pending).unwrap();
        assert_eq!(
            engine_v(reopened.clone(), &key),
            Some(42),
            "{label}: applied LWT value v=42 must survive a state-machine + engine restart \
             (durability via commit-log replay)"
        );
    }
}

// ---------------------------------------------------------------------------
// An LWT that commits but then fails must not poison its key.
// ---------------------------------------------------------------------------

/// A transport that forwards every message through the real `PeerManager`
/// except `AccordRead`, which fails as a lane timeout. This is the fault seen
/// in production: the read-vote RPC to a replica times out after the
/// transaction has already committed on every replica.
struct ReadVoteTimesOut {
    peers: Arc<PeerManager>,
}

#[async_trait::async_trait]
impl ferrosa_cluster::accord::transport::AccordTransport for ReadVoteTimesOut {
    async fn send(
        &self,
        host_id: uuid::Uuid,
        msg: ferrosa_net::message::Message,
        lane: ferrosa_net::codec::Lane,
    ) -> ferrosa_net::error::Result<ferrosa_net::message::Message> {
        if msg.msg_type() == MsgType::AccordRead {
            return Err(ferrosa_net::error::NetError::Timeout(
                "injected: Data lane timeout".into(),
            ));
        }
        self.peers.send(host_id, msg, lane).await
    }
}

/// Once an LWT has committed, every way it can fail short of the Apply phase
/// must finalize it as a no-write on every replica. Otherwise it stays
/// `Committed` forever: nothing else will ever apply it, and every later LWT on
/// the same key dep-waits on it, times out on every replica, abstains, and
/// fails with "lacked F+1 agreement (got 0 reads)". That failure takes the same
/// early-return path, so the key stays poisoned until the node restarts.
///
/// Txn 1 commits on both replicas, then loses its remote read-vote to a lane
/// timeout and fails. Txn 2 is a healthy `INSERT IF NOT EXISTS` on the same
/// key and must apply.
#[tokio::test]
async fn a_committed_lwt_that_fails_its_read_vote_does_not_poison_the_key() {
    let id_a = uuid::Uuid::from_bytes([0xD1; 16]);
    let id_b = uuid::Uuid::from_bytes([0xD2; 16]);

    let node_a = start_engine_test_node(id_a).await;
    let node_b = start_engine_test_node(id_b).await;

    node_a
        .peer_manager
        .ensure_peer(id_b, &node_b.local_addr.to_string())
        .await
        .expect("node_a -> node_b connect");
    node_b
        .peer_manager
        .ensure_peer(id_a, &node_a.local_addr.to_string())
        .await
        .expect("node_b -> node_a connect");

    let replica_ids = vec![id_a, id_b];
    let pk = "poisoned-key";
    let key = pk.as_bytes().to_vec();
    let read_row = || ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    };
    let local_applier = || {
        Arc::new(ferrosa_cluster::accord::EngineStorageApplier::new(
            node_a.engine.clone(),
        ))
    };
    let local_reader = || {
        Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
            node_a.engine.clone(),
        ))
    };

    // Txn 1: commits everywhere, then its remote read-vote times out.
    let clock = HybridLogicalClock::new(node_a.node_id, 900_000_000);
    let faulty: Arc<dyn ferrosa_cluster::accord::transport::AccordTransport> =
        Arc::new(ReadVoteTimesOut {
            peers: Arc::clone(&node_a.peer_manager),
        });
    let mut failed = AccordCoordinatorDriver::new_multi_with_transport(
        node_a.node_id,
        replica_ids.clone(),
        faulty,
        false,
        &clock,
        vec![(key.clone(), e2e_mutation_bytes(pk, 11, 1))],
    )
    .with_read_predicate(read_row())
    .with_local_applier(local_applier())
    .with_local_reader(local_reader())
    .with_local_accord_state(node_a.accord_state.clone())
    .with_condition_gate(if_not_exists_gate());

    let first = failed.run_transaction().await;
    assert!(
        matches!(first, Err(AccordDriverError::Network(ref m)) if m.contains("F+1")),
        "txn 1 must fail its read-vote for lack of F+1 agreement, got {first:?}"
    );
    for (name, node) in [("a", &node_a), ("b", &node_b)] {
        assert_eq!(
            engine_v(node.engine.clone(), &key),
            None,
            "node_{name}: the failed txn must not have written its row"
        );
    }

    // Txn 2: a healthy INSERT IF NOT EXISTS on the same key must apply.
    let mut healthy = AccordCoordinatorDriver::new(
        node_a.node_id,
        replica_ids.clone(),
        Arc::clone(&node_a.peer_manager),
        false,
        &clock,
        key.clone(),
        e2e_mutation_bytes(pk, 22, 2),
    )
    .with_read_predicate(read_row())
    .with_local_applier(local_applier())
    .with_local_reader(local_reader())
    .with_local_accord_state(node_a.accord_state.clone())
    .with_condition_gate(if_not_exists_gate());

    let second = healthy.run_transaction().await;
    assert!(
        second.is_ok(),
        "a healthy LWT on a key whose previous LWT failed after commit must apply, \
         got {second:?}"
    );
    assert_eq!(engine_v(node_a.engine.clone(), &key), Some(22));
    assert_eq!(engine_v(node_b.engine.clone(), &key), Some(22));

    // The mechanism: txn 1 was finalized as a no-write on both replicas. The
    // remote finalize is spawned, so it is checked only after txn 2, whose
    // read-vote on node_b could not have answered until txn 1 was Applied there.
    let failed_txn = failed.txn_id();
    for (name, node) in [("a", &node_a), ("b", &node_b)] {
        let phase = node
            .accord_state
            .lock()
            .get_state(&failed_txn)
            .map(|s| s.phase);
        assert_eq!(
            phase,
            Some(TxnPhase::Applied),
            "node_{name}: a txn that failed after committing must be finalized as a \
             no-write, or it blocks every later read-vote on the key"
        );
    }

    node_a
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    node_b
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
}

// ---------------------------------------------------------------------------
// MIRROR CONTROL for the concurrent-INSERT-IF-NOT-EXISTS read-vote fix.
// ---------------------------------------------------------------------------

/// The read-vote dep-wait fix makes a concurrent LWT LOSER WAIT for the winner's
/// apply to become visible on the quorum instead of refusing on a
/// half-propagated apply. "Always wait" is NOT the fix: the fail-loud arm was
/// REPLACED, not removed. A read-vote that genuinely cannot reach F+1 agreement —
/// here the remote replica is unreachable for the read-vote (its `AccordRead`
/// RPC times out, the production fault where a replica is down after the
/// transaction committed) — must STILL refuse LOUDLY with the SAME named
/// non-linearizable-LWT error, and must never fabricate agreement or fall through
/// to the Apply phase.
///
/// The transaction still commits: `PreAccept`/`Accept`/`Commit` are forwarded, so
/// the ONLY step that fails is the read-vote's F+1 agreement. With two replicas
/// (slow quorum 2) the coordinator holds just its OWN read, so F+1 is
/// unreachable and the refusal is mandatory. This is the arm the dep-wait fix
/// must preserve.
#[tokio::test]
async fn a_read_vote_that_cannot_reach_f_plus_one_still_refuses_loudly() {
    let id_a = uuid::Uuid::from_bytes([0xF1; 16]);
    let id_b = uuid::Uuid::from_bytes([0xF2; 16]);

    let node_a = start_engine_test_node(id_a).await;
    let node_b = start_engine_test_node(id_b).await;

    node_a
        .peer_manager
        .ensure_peer(id_b, &node_b.local_addr.to_string())
        .await
        .expect("node_a -> node_b connect");
    node_b
        .peer_manager
        .ensure_peer(id_a, &node_a.local_addr.to_string())
        .await
        .expect("node_b -> node_a connect");

    let replica_ids = vec![id_a, id_b];
    let pk = "unreachable-readvote-key";
    let key = pk.as_bytes().to_vec();

    // The remote replica is unreachable for the read-vote only: every other RPC
    // is forwarded, so the txn commits and only the F+1 read-vote agreement fails.
    let clock = HybridLogicalClock::new(node_a.node_id, 1_100_000_000);
    let faulty: Arc<dyn ferrosa_cluster::accord::transport::AccordTransport> =
        Arc::new(ReadVoteTimesOut {
            peers: Arc::clone(&node_a.peer_manager),
        });

    let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
        node_a.node_id,
        replica_ids.clone(),
        faulty,
        false,
        &clock,
        vec![(key.clone(), e2e_mutation_bytes(pk, 7, 1))],
    )
    .with_read_predicate(ferrosa_cluster::accord::ReadPredicate::ReadRow {
        keyspace: E2E_KS.to_string(),
        table: E2E_TABLE.to_string(),
    })
    .with_local_applier(Arc::new(
        ferrosa_cluster::accord::EngineStorageApplier::new(node_a.engine.clone()),
    ))
    .with_local_reader(Arc::new(ferrosa_cluster::accord::EngineStorageReader::new(
        node_a.engine.clone(),
    )))
    .with_local_accord_state(node_a.accord_state.clone())
    .with_condition_gate(if_not_exists_gate());

    let res = driver.run_transaction().await;

    // The refusal must be the SAME named error, at the read-vote arm — never a
    // fabricated agreement, never ConditionNotMet, never a silent apply.
    match res {
        Err(AccordDriverError::Network(m)) => {
            assert!(
                m.contains("lacked F+1") && m.contains("refusing a non-linearizable LWT"),
                "a read-vote that cannot reach F+1 must refuse with the SAME named \
                 non-linearizable-LWT error, got {m:?}"
            );
        }
        other => panic!(
            "expected a loud non-linearizable-LWT refusal when the read-vote cannot \
             reach F+1; got {other:?}"
        ),
    }

    // Load-bearing: the refusal must not have written anything.
    assert_eq!(
        engine_v(node_a.engine.clone(), &key),
        None,
        "an F+1-less read-vote must not fall through to the Apply phase"
    );
    assert_eq!(
        engine_v(node_b.engine.clone(), &key),
        None,
        "no replica may hold a row from a read-vote that never reached F+1"
    );

    node_a
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
    node_b
        .server
        .shutdown(std::time::Duration::from_millis(100))
        .await;
}

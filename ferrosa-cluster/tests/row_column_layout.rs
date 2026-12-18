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

//! Rows that cross nodes land under the right column while the nodes disagree
//! about the table's columns (t_91e466cd).
//!
//! A cell travels as `(ordinal, value)`, the ordinal being the column's place
//! among the SENDER's name-sorted columns. `ALTER TABLE ... ADD` re-sorts them,
//! so while one node has applied an ALTER and another has not, the same ordinal
//! names two columns. The tables here hold neighbouring `text` columns on
//! purpose: a shifted `text` cell decodes fine and is silently wrong.
//!
//! Harness: two real engines whose schemas differ by exactly one column, for
//! the whole test. Nothing depends on when an ALTER is applied. Node 1
//! coordinates and is a replica; node 2 serves the production handlers over
//! loopback.

use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use futures::StreamExt;

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::coordinator::metrics::ReadRepairMetrics;
use ferrosa_cluster::coordinator::stream_frame_router::StreamFrameRouter;
use ferrosa_cluster::coordinator::stream_request_handler::{
    PeerManagerSinkFactory, RangeReadStreamRequestHandler,
};
use ferrosa_cluster::coordinator::{
    ClusterCoordinator, MutationForwardHandler, RepairWriteHandler,
};
use ferrosa_cluster::raft::handlers::{partition_to_wire, RangeReadHandler, ReadRequestHandler};
use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::repair::rpc::{RepairApplyRequestPayload, RepairApplyResponsePayload};
use ferrosa_cluster::repair::{
    LocalRepairExecutor, RemoteRepairStore, RepairApplyHandler, RepairFetchHandler,
    RepairMerkleHandler, SessionExecutor, StorageEngineRepairStore,
};
use ferrosa_cluster::ring::TokenRing;
use ferrosa_cluster::streaming::{
    NumberedRows, StreamConfig, StreamHandler, StreamSender, StreamedMutation,
};
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::CellValue;
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::handshake::LOCAL_CAPABILITIES;
use ferrosa_net::message::Message;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::{HandlerRegistry, PeerId, RpcHandler};
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_storage::column_layout::{ColumnLayout, PlannedRow};
use ferrosa_storage::{Mutation, StorageEngine, StorageEngineConfig, TableId};

const KS: &str = "layout_ks";
const TBL: &str = "kv";
const TEXT: &str = "org.apache.cassandra.db.marshal.UTF8Type";
const BIGINT: &str = "org.apache.cassandra.db.marshal.LongType";

/// The columns before the ALTER. `b` and `d` are the same type.
const BEFORE: &[(&str, &str)] = &[("b", TEXT), ("d", TEXT), ("n", BIGINT)];
/// After `ALTER TABLE kv ADD c text`: `d` and `n` move up by one.
const AFTER: &[(&str, &str)] = &[("b", TEXT), ("c", TEXT), ("d", TEXT), ("n", BIGINT)];

type Columns = &'static [(&'static str, &'static str)];

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: PeerId) {}
    fn on_peer_disconnected(&self, _peer: PeerId) {}
    fn on_peer_suspected(&self, _peer: PeerId) {}
    fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
    fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
}

fn table() -> TableId {
    TableId::new(KS, TBL)
}

fn key() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(b"pk".to_vec()))
}

fn schema(columns: Columns) -> TableSchema {
    TableSchema {
        keyspace: KS.into(),
        table: TBL.into(),
        key_type: TEXT.into(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: columns
            .iter()
            .map(|(name, type_name)| ColumnDefinition {
                name: (*name).into(),
                type_name: (*type_name).into(),
            })
            .collect(),
        extensions: Default::default(),
    }
}

/// A row holding `values` by column name, numbered as `columns` numbers them.
fn row(columns: Columns, values: &[(&str, Vec<u8>)], timestamp: i64) -> Arc<Row> {
    let schema = schema(columns);
    let mut cells: Vec<(u16, CellValue)> = values
        .iter()
        .map(|(name, value)| {
            let ordinal = schema.column_index(name).expect("column exists");
            (ordinal, CellValue::live(value.clone(), timestamp))
        })
        .collect();
    cells.sort_by_key(|(ordinal, _)| *ordinal);
    Arc::new(Row {
        clustering: vec![],
        cells,
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
    })
}

/// `row` as a statement planned under `columns` hands it to the write path.
fn planned(columns: Columns, row: Arc<Row>) -> PlannedRow {
    let columns = ColumnLayout::from_schema(&schema(columns)).expect("layout");
    PlannedRow::new(row, Arc::new(columns))
}

/// What `rows` say, by the column names of `columns`.
fn named(columns: Columns, rows: &[Arc<Row>]) -> Vec<(String, Vec<u8>)> {
    let schema = schema(columns);
    rows.iter()
        .flat_map(|row| row.cells.iter())
        .map(|(ordinal, cell)| {
            let name = schema
                .column_at_ordinal(*ordinal)
                .map_or_else(|| format!("<no column {ordinal}>"), |c| c.name.clone());
            let value = cell.value.as_ref().map(|v| v.to_vec()).unwrap_or_default();
            (name, value)
        })
        .collect()
}

fn values() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("b", b"value-of-b".to_vec()),
        ("d", b"value-of-d".to_vec()),
        ("n", 7_i64.to_be_bytes().to_vec()),
    ]
}

fn expected() -> Vec<(String, Vec<u8>)> {
    values()
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect()
}

fn net_config(capabilities: u32) -> NetConfig {
    NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        advertised_capabilities: capabilities,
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

struct Pair {
    coordinator: Arc<ClusterCoordinator>,
    local: Arc<StorageEngine>,
    remote: Arc<StorageEngine>,
    peers: Arc<PeerManager>,
    remote_host: uuid::Uuid,
    servers: Vec<Arc<RpcServer>>,
    _dirs: Vec<tempfile::TempDir>,
}

impl Pair {
    /// Node 1 coordinates with `local` columns; node 2 replicates with
    /// `remote` columns.
    async fn new(local_columns: Columns, remote_columns: Columns) -> Self {
        let dirs: Vec<_> = (0..2).map(|_| tempfile::tempdir().unwrap()).collect();
        let open = |dir: &tempfile::TempDir, columns| {
            let engine =
                StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap();
            engine.register_table(schema(columns)).unwrap();
            Arc::new(engine)
        };
        let local = open(&dirs[0], local_columns);
        let remote = open(&dirs[1], remote_columns);

        let (local_host, remote_host) = (uuid::Uuid::new_v4(), uuid::Uuid::new_v4());
        let back = Arc::new(PeerManager::new(
            Arc::new(net_config(LOCAL_CAPABILITIES)),
            remote_host,
            Arc::new(NoopListener),
        ));
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(
            MsgType::RangeReadStreamRequest,
            Arc::new(RangeReadStreamRequestHandler::new(
                Arc::new(remote.clone()),
                Arc::new(PeerManagerSinkFactory::new(back.clone())),
                ferrosa_cluster::coordinator::range_read_stream::STREAMING_CHUNK_PARTITIONS,
            )),
        );
        registry.register(
            MsgType::ReadRequest,
            Arc::new(ReadRequestHandler::new(remote.clone())),
        );
        registry.register(
            MsgType::RangeReadRequest,
            Arc::new(RangeReadHandler::new(remote.clone())),
        );
        registry.register(
            MsgType::MutationForward,
            Arc::new(MutationForwardHandler::new(remote.clone())),
        );
        registry.register(
            MsgType::RepairWrite,
            Arc::new(RepairWriteHandler::new(
                remote.clone(),
                Arc::new(ReadRepairMetrics::default()),
            )),
        );
        let streams = Arc::new(StreamHandler::new(remote.clone()));
        for kind in [
            MsgType::StreamStart,
            MsgType::StreamChunk,
            MsgType::StreamEnd,
        ] {
            registry.register(kind, streams.clone());
        }
        registry.register(
            MsgType::RepairMerkleRequest,
            Arc::new(RepairMerkleHandler::new(remote.clone())),
        );
        registry.register(
            MsgType::RepairFetchRequest,
            Arc::new(RepairFetchHandler::new(remote.clone())),
        );
        registry.register(
            MsgType::RepairApplyRequest,
            Arc::new(RepairApplyHandler::new(remote.clone())),
        );
        let remote_server = Arc::new(RpcServer::new(
            net_config(LOCAL_CAPABILITIES),
            remote_host,
            registry,
        ));
        let remote_addr = remote_server
            .start_and_get_addr()
            .await
            .unwrap()
            .to_string();

        let mut ring = TokenRing::new();
        ring.add_node(1, ring_node(local_host, "127.0.0.1:1"));
        ring.assign_tokens(1, &[i64::MIN]);
        ring.add_node(2, ring_node(remote_host, &remote_addr));
        ring.assign_tokens(2, &[0]);
        let peers = Arc::new(PeerManager::new(
            Arc::new(net_config(LOCAL_CAPABILITIES)),
            local_host,
            Arc::new(NoopListener),
        ));
        peers.ensure_peer(remote_host, &remote_addr).await.unwrap();
        let coordinator = Arc::new(ClusterCoordinator::new(
            Arc::new(ArcSwap::from_pointee(ring)),
            peers.clone(),
            1,
            local.clone(),
            2,
            ConsistencyLevel::All,
        ));
        let frames = Arc::new(StreamFrameRouter::new(coordinator.stream_router()));
        let registry = Arc::new(HandlerRegistry::new());
        for kind in [
            MsgType::RangeReadStreamChunk,
            MsgType::RangeReadStreamHeartbeat,
            MsgType::RangeReadStreamDone,
        ] {
            registry.register(kind, frames.clone());
        }
        let local_server = Arc::new(RpcServer::new(
            net_config(LOCAL_CAPABILITIES),
            local_host,
            registry,
        ));
        let local_addr = local_server.start_and_get_addr().await.unwrap().to_string();
        back.ensure_peer(local_host, &local_addr).await.unwrap();
        Self {
            coordinator,
            local,
            remote,
            peers,
            remote_host,
            servers: vec![remote_server, local_server],
            _dirs: dirs,
        }
    }

    async fn range_read(&self, wanted: Option<Vec<u16>>) -> Vec<Arc<Row>> {
        let opened = match wanted {
            Some(wanted) => {
                self.coordinator
                    .coordinate_range_read_projected_stream_all_with(
                        &table(),
                        wanted,
                        ConsistencyLevel::All,
                        2usize,
                    )
                    .await
            }
            None => {
                self.coordinator
                    .coordinate_range_read_stream_all_with(
                        &table(),
                        0,
                        ConsistencyLevel::All,
                        2usize,
                    )
                    .await
            }
        };
        let mut stream = opened.expect("the range read opens");
        let mut rows = Vec::new();
        while let Some(item) = tokio::time::timeout(Duration::from_secs(20), stream.next())
            .await
            .expect("the range read stalled")
        {
            rows.extend(item.expect("range read item").rows);
        }
        rows
    }

    async fn shutdown(self) {
        for server in &self.servers {
            server.shutdown(Duration::from_millis(50)).await;
        }
    }
}

fn run<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

/// Each scenario as two tests: the replica one column ahead of the
/// coordinator, and one column behind.
macro_rules! both_ways {
    ($($scenario:ident),+ $(,)?) => {$(
        mod $scenario {
            #[test]
            fn replica_one_column_ahead() {
                super::run(super::$scenario(super::BEFORE, super::AFTER));
            }

            #[test]
            fn replica_one_column_behind() {
                super::run(super::$scenario(super::AFTER, super::BEFORE));
            }
        }
    )+};
}

both_ways!(
    a_point_read_maps_the_replicas_row_by_column_name,
    a_streamed_range_read_maps_the_replicas_rows_by_column_name,
    a_projected_range_read_asks_for_columns_by_name,
    a_forwarded_write_is_stored_by_column_name,
    anti_entropy_repair_moves_rows_by_column_name,
    a_row_stream_is_stored_by_column_name,
);

async fn a_point_read_maps_the_replicas_row_by_column_name(local: Columns, remote: Columns) {
    let pair = Pair::new(local, remote).await;
    pair.remote
        .write(&table(), &key(), row(remote, &values(), 1000), 1000)
        .unwrap();
    let rows = pair
        .coordinator
        .coordinate_read_with(&table(), &key(), ConsistencyLevel::All, 2)
        .await
        .expect("the read succeeds")
        .expect("the row is found");
    assert_eq!(named(local, &rows), expected());
    pair.shutdown().await;
}

async fn a_streamed_range_read_maps_the_replicas_rows_by_column_name(
    local: Columns,
    remote: Columns,
) {
    let pair = Pair::new(local, remote).await;
    pair.remote
        .write(&table(), &key(), row(remote, &values(), 1000), 1000)
        .unwrap();
    let rows = pair.range_read(None).await;
    assert_eq!(named(local, &rows), expected());
    pair.shutdown().await;
}

/// The projection travels as ordinals too: the request says "column 1" in the
/// coordinator's numbering.
async fn a_projected_range_read_asks_for_columns_by_name(local: Columns, remote: Columns) {
    let pair = Pair::new(local, remote).await;
    pair.remote
        .write(&table(), &key(), row(remote, &values(), 1000), 1000)
        .unwrap();
    pair.remote.flush(&table()).unwrap();
    let wanted = schema(local).column_index("d").unwrap();
    let rows = pair.range_read(Some(vec![wanted])).await;
    // Columns outside the projection come back without their value.
    let mut with_value = named(local, &rows);
    with_value.retain(|(_, value)| !value.is_empty());
    assert_eq!(with_value, vec![("d".to_string(), b"value-of-d".to_vec())]);
    pair.shutdown().await;
}

/// A forwarded write is stored, so a shifted cell is lasting damage.
async fn a_forwarded_write_is_stored_by_column_name(local: Columns, remote: Columns) {
    let pair = Pair::new(local, remote).await;
    pair.coordinator
        .coordinate_write_with(
            &table(),
            &key(),
            planned(local, row(local, &values(), 1000)),
            1000,
            ConsistencyLevel::All,
            2,
        )
        .await
        .expect("both replicas acknowledge");
    for (node, engine, columns) in [
        ("local", &pair.local, local),
        ("remote", &pair.remote, remote),
    ] {
        let stored = engine.read(&table(), &key()).unwrap().expect("stored");
        assert_eq!(named(columns, &stored.rows), expected(), "{node}");
    }
    pair.shutdown().await;
}

fn key_named(name: &str) -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(name.as_bytes().to_vec()))
}

fn stored(engine: &StorageEngine, columns: Columns, key: &DecoratedKey) -> Vec<(String, Vec<u8>)> {
    let partition = engine.read(&table(), key).unwrap();
    named(columns, &partition.map(|p| p.rows).unwrap_or_default())
}

/// Each node holds a row the other is missing; one repair session gives both
/// nodes both rows.
async fn anti_entropy_repair_moves_rows_by_column_name(local: Columns, remote: Columns) {
    let pair = Pair::new(local, remote).await;
    let (here, there) = (key_named("only-local"), key_named("only-remote"));
    pair.local
        .write(&table(), &here, row(local, &values(), 1000), 1000)
        .unwrap();
    pair.remote
        .write(&table(), &there, row(remote, &values(), 1000), 1000)
        .unwrap();
    let executor = LocalRepairExecutor {
        local: Arc::new(StorageEngineRepairStore::new(pair.local.clone())),
        remotes: std::collections::HashMap::from([(
            2,
            Arc::new(RemoteRepairStore {
                host_id: pair.remote_host,
                peer_manager: pair.peers.clone(),
            }) as _,
        )]),
    };
    let stats = executor
        .run_session(&table(), i64::MIN, i64::MAX, 2)
        .await
        .expect("the session succeeds");
    assert_eq!(
        (stats.partitions_streamed_in, stats.partitions_streamed_out),
        (1, 1)
    );
    for key in [&here, &there] {
        assert_eq!(stored(&pair.local, local, key), expected(), "local");
        assert_eq!(stored(&pair.remote, remote, key), expected(), "remote");
    }
    pair.shutdown().await;
}

async fn stream_row(pair: &Pair, columns: Columns, row: Arc<Row>) -> Result<u64, String> {
    let partition = Partition {
        key: key(),
        deletion: DeletionTime::LIVE,
        static_row: None,
        rows: vec![row],
    };
    let mutation = StreamedMutation::from_partition(KS, TBL, &partition).unwrap();
    StreamSender::send_stream(
        NumberedRows {
            layout: &ColumnLayout::from_schema(&schema(columns)).unwrap(),
            mutations: vec![mutation],
        },
        &pair.peers,
        pair.remote_host,
        ferrosa_cluster::streaming::new_session_id(),
        (i64::MIN, i64::MAX),
        1,
        &StreamConfig::default(),
    )
    .await
    .map_err(|e| e.to_string())
}

async fn a_row_stream_is_stored_by_column_name(local: Columns, remote: Columns) {
    let pair = Pair::new(local, remote).await;
    stream_row(&pair, local, row(local, &values(), 1000))
        .await
        .expect("the stream is applied");
    assert_eq!(stored(&pair.remote, remote, &key()), expected());
    pair.shutdown().await;
}

/// A value for the column only [`AFTER`] has. By position it would fit: there
/// [`BEFORE`] has `d`, of the same type.
fn values_with_c() -> Vec<(&'static str, Vec<u8>)> {
    vec![("b", b"value-of-b".to_vec()), ("c", b"value-of-c".to_vec())]
}

fn expected_with_c() -> Vec<(String, Vec<u8>)> {
    values_with_c()
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect()
}

/// A value for a column the receiver has not heard of is neither dropped nor
/// stored elsewhere: the whole message fails, and succeeds once the ALTER has
/// arrived.
#[test]
fn a_value_for_a_column_the_receiver_lacks_is_refused_until_the_alter_arrives() {
    run(async {
        let pair = Pair::new(AFTER, BEFORE).await;
        let sent = row(AFTER, &values_with_c(), 1000);

        let write = pair
            .coordinator
            .coordinate_write_with(
                &table(),
                &key(),
                planned(AFTER, sent.clone()),
                1000,
                ConsistencyLevel::All,
                2,
            )
            .await;
        assert!(write.is_err(), "the replica must not acknowledge");
        assert_eq!(stored(&pair.remote, BEFORE, &key()), vec![]);

        stream_row(&pair, AFTER, sent.clone())
            .await
            .expect_err("the stream must fail");
        assert_eq!(stored(&pair.remote, BEFORE, &key()), vec![]);

        let applied = send_repair_apply(&pair.remote, &sent, Some(AFTER)).await;
        assert_eq!(applied.applied, 0);
        assert!(applied.error.is_some(), "the repair must say it failed");
        assert_eq!(stored(&pair.remote, BEFORE, &key()), vec![]);

        pair.remote
            .update_table_schema(&table(), schema(AFTER))
            .unwrap();
        stream_row(&pair, AFTER, sent)
            .await
            .expect("the stream is applied");
        assert_eq!(stored(&pair.remote, AFTER, &key()), expected_with_c());
        pair.shutdown().await;
    });
}

fn repair_apply_payload(row: &Row) -> RepairApplyRequestPayload {
    RepairApplyRequestPayload {
        keyspace: KS.into(),
        table: TBL.into(),
        partitions: vec![partition_to_wire(Partition {
            key: key(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row.clone())],
        })],
    }
}

fn old_peer() -> PeerId {
    (uuid::Uuid::new_v4(), "127.0.0.1:1".parse().unwrap())
}

/// Give `engine` a repair apply request, from an older build when `sender` is
/// `None`.
async fn send_repair_apply(
    engine: &Arc<StorageEngine>,
    row: &Row,
    sender: Option<Columns>,
) -> RepairApplyResponsePayload {
    let mut body = bincode::serialize(&repair_apply_payload(row)).unwrap();
    if let Some(columns) = sender {
        body.extend_from_slice(
            ColumnLayout::from_schema(&schema(columns))
                .unwrap()
                .encoded(),
        );
    }
    let reply = RepairApplyHandler::new(engine.clone())
        .handle(old_peer(), Message::RepairApplyRequest(body.into()))
        .await;
    let Some(Message::RepairApplyResponse(body)) = reply else {
        panic!("expected a repair apply response, got {reply:?}");
    };
    bincode::deserialize(&body).unwrap()
}

/// New node receiving from an old one: a message without a layout is served,
/// by position, as it was before layouts existed.
#[test]
fn messages_from_an_older_build_are_still_accepted() {
    run(async {
        let pair = Pair::new(BEFORE, BEFORE).await;
        let sent = row(BEFORE, &values(), 1000);

        let mutation = Mutation::new(KS.into(), TBL.into(), key(), vec![sent.clone()], 1000);
        let mut body = vec![0; mutation.serialized_size()];
        mutation.serialize_into(&mut body);
        let ack = MutationForwardHandler::new(pair.remote.clone())
            .handle(old_peer(), Message::MutationForward(body.into()))
            .await;
        assert!(ack.is_some(), "an old coordinator's write is acknowledged");
        assert_eq!(stored(&pair.remote, BEFORE, &key()), expected());

        let applied = send_repair_apply(&pair.local, &sent, None).await;
        assert!(applied.error.is_none(), "{:?}", applied.error);
        assert_eq!(stored(&pair.local, BEFORE, &key()), expected());
        pair.shutdown().await;
    });
}

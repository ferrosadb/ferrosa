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

//! A SERIAL SELECT sees every conditional write that was confirmed to its
//! client, whichever node is asked. Access control relies on it: a revoked
//! permission must not be read back as granted from a node that lags.
//!
//! Three nodes, RF 3, each with its own storage, Accord state and CQL router,
//! talking over real internode TCP. One node's Accord handler drops messages,
//! so it never learns of the write; the write is confirmed through another node
//! and the SERIAL read goes to the node that lags. Two things carry the
//! guarantee: a conditional write is confirmed after a quorum applied it, and a
//! serial read waits for a quorum, so the two share a replica.
//!
//! Every case first checks that the lagging node's own storage is stale;
//! without that the read could pass because nothing lagged.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use ferrosa_cluster::accord::{
    AccordHandler, AccordState, AccordStateMachine, EngineStorageApplier, EngineStorageReader,
};
use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::coordinator::ClusterCoordinator;
use ferrosa_cluster::raft::handlers::ReadRequestHandler;
use ferrosa_cluster::raft::{NodeInfo, NodeState};
use ferrosa_cluster::ring::TokenRing;
use ferrosa_cluster::{ClusterStateHolder, RaftClusterState, WritePath};
use ferrosa_common::accord::HybridLogicalClock;
use ferrosa_cql::accord_router::effective_serial_consistency;
use ferrosa_cql::router::{route, RequestContext, RouteResult, SharedState};
use ferrosa_cql::test_util::{standalone_for_test_with, StandaloneOptions};
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::message::Message;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::{HandlerRegistry, PeerId, RpcHandler};
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_schema::auth::role::AuthContext;
use uuid::Uuid;

const RF: usize = 3;
/// Nodes, by index: the write goes through `WRITER`, the read through `LAGGING`.
const WRITER: usize = 0;
const LAGGING: usize = 2;

const ACCORD: [MsgType; 10] = [
    MsgType::AccordPreAccept,
    MsgType::AccordPreAcceptV2,
    MsgType::AccordAccept,
    MsgType::AccordCommit,
    MsgType::AccordRead,
    MsgType::AccordApply,
    MsgType::AccordApplyV2,
    MsgType::AccordApplyV2Capnp,
    MsgType::AccordApplyV2Region,
    MsgType::AccordDeadline,
];

/// What a node misses.
#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(u8)]
enum Lag {
    None,
    /// It voted on the write, then heard neither Commit nor Apply.
    CommitAndApply,
    /// It heard nothing of the write.
    Everything,
}

/// A node's Accord handler behind a switch that loses messages.
struct Lossy {
    inner: AccordHandler,
    lag: Arc<AtomicU8>,
}

#[async_trait::async_trait]
impl RpcHandler for Lossy {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        let lag = self.lag.load(Ordering::SeqCst);
        let early = matches!(
            msg.msg_type(),
            MsgType::AccordPreAccept
                | MsgType::AccordPreAcceptV2
                | MsgType::AccordAccept
                | MsgType::AccordRead
        );
        if lag == Lag::Everything as u8 || (lag == Lag::CommitAndApply as u8 && !early) {
            return None;
        }
        self.inner.handle(from, msg).await
    }
}

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: (Uuid, SocketAddr)) {}
    fn on_peer_disconnected(&self, _peer: (Uuid, SocketAddr)) {}
    fn on_peer_suspected(&self, _peer: (Uuid, SocketAddr)) {}
    fn on_peer_recovered(&self, _peer_id: Uuid) {}
    fn on_peer_failed(&self, _peer_id: Uuid) {}
}

struct Node {
    id: Uuid,
    state: Arc<SharedState>,
    peers: Arc<PeerManager>,
    _rpc: Arc<RpcServer>,
    addr: SocketAddr,
    lag: Arc<AtomicU8>,
    _dir: tempfile::TempDir,
}

/// A node with its table, not yet part of a ring.
async fn start_node(n: u8) -> Node {
    let id = Uuid::from_bytes([n + 1; 16]);
    let node_id = u64::from_be_bytes([n + 1; 8]);
    let dir = tempfile::tempdir().unwrap();
    let net = NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        ..NetConfig::default()
    };
    let peers = Arc::new(PeerManager::new(
        Arc::new(net.clone()),
        id,
        Arc::new(NoopListener),
    ));
    let options = StandaloneOptions {
        flush_threshold_bytes: 1 << 30,
        host_id: Some(id),
        peer_manager: Some(peers.clone()),
        ..StandaloneOptions::default()
    };
    let mut state = standalone_for_test_with(dir.path(), options);
    let shared = Arc::get_mut(&mut state).expect("one owner at setup");
    let core = Arc::get_mut(&mut shared.core).expect("one owner at setup");
    core.accord_clock = Some(Arc::new(HybridLogicalClock::new(node_id, 0)));
    for cql in [
        "CREATE KEYSPACE ks WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 3}",
        "CREATE TABLE ks.grants (p text, c int, v text, PRIMARY KEY (p, c))",
    ] {
        run(&state, cql, ConsistencyLevel::One).await.unwrap();
    }

    let engine = state.engine.clone();
    let accord: AccordState = Arc::new(parking_lot::Mutex::new(
        AccordStateMachine::with_applier_and_reader(
            node_id,
            Arc::new(ferrosa_storage::accord::sync_writer::MockSyncWriter::new()),
            Arc::new(EngineStorageApplier::new(engine.clone())),
            Arc::new(EngineStorageReader::new(engine.clone())),
        ),
    ));
    ferrosa_cluster::accord::publish_accord_state(&state.accord_state, accord.clone()).unwrap();

    let lag = Arc::new(AtomicU8::new(Lag::None as u8));
    let handler = Arc::new(Lossy {
        inner: AccordHandler::new(accord, node_id),
        lag: lag.clone(),
    });
    let registry = Arc::new(HandlerRegistry::new());
    for msg_type in ACCORD {
        registry.register(msg_type, handler.clone());
    }
    let reads = Arc::new(ReadRequestHandler::new(engine));
    registry.register(MsgType::ReadRequest, reads.clone());
    registry.register(MsgType::PartitionSuffixReadRequest, reads.clone());
    registry.register(MsgType::PurgedReadRequest, reads);
    let rpc = Arc::new(RpcServer::new(net, id, registry));
    let addr = rpc.start_and_get_addr().await.unwrap();
    Node {
        id,
        state,
        peers,
        _rpc: rpc,
        addr,
        lag,
        _dir: dir,
    }
}

/// Three nodes, each a replica of every token, in cluster mode.
async fn cluster() -> Vec<Node> {
    let mut nodes = Vec::new();
    for n in 0..RF as u8 {
        nodes.push(start_node(n).await);
    }
    let mut ring = TokenRing::new();
    for (i, node) in nodes.iter().enumerate() {
        let info = NodeInfo {
            host_id: node.id,
            addr: node.addr.to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: NodeState::Normal,
            cql_broadcast: None,
        };
        ring.add_node(i as u64 + 1, info);
        ring.assign_tokens(i as u64 + 1, &[(i as i64 - 1) * (i64::MAX / 2)]);
    }
    let ring = Arc::new(ArcSwap::from_pointee(ring));
    for (i, node) in nodes.iter().enumerate() {
        for other in nodes.iter().filter(|other| other.id != node.id) {
            let addr = other.addr.to_string();
            node.peers.ensure_peer(other.id, &addr).await.unwrap();
        }
        let local = i as u64 + 1;
        let coordinator = ClusterCoordinator::new(
            ring.clone(),
            node.peers.clone(),
            local,
            node.state.engine.clone(),
            RF,
            ConsistencyLevel::LocalQuorum,
        );
        node.state
            .write_path
            .store(Arc::new(WritePath::cluster(Arc::new(coordinator))));
        let holder = ClusterStateHolder::Cluster(RaftClusterState::new(ring.clone(), local));
        node.state.cluster_state.store(Arc::new(holder));
    }
    nodes
}

/// Run `cql` the way a connection does. The reply is the RESULT frame body.
async fn run(
    state: &SharedState,
    cql: &str,
    consistency: ConsistencyLevel,
) -> Result<Vec<u8>, String> {
    let auth = AuthContext {
        role: "cassandra".into(),
        is_superuser: true,
        must_change_password: false,
    };
    let ctx = RequestContext {
        auth: &auth,
        current_keyspace: &None,
        consistency,
        serial_consistency: effective_serial_consistency(consistency, None),
        paging: Default::default(),
        client_address: String::new(),
        protocol_version: 4,
    };
    let stmt = ferrosa_cql::parser::parse(cql).expect(cql);
    match route(state, &ctx, stmt).await {
        Ok(RouteResult::Result(body)) => Ok(body.to_vec()),
        Ok(_) => panic!("{cql}: not a result frame"),
        Err(e) => Err(e.to_string()),
    }
}

/// How a RESULT frame of one text column ends: the row count, then the cell.
fn reply_tail(value: Option<&str>) -> Vec<u8> {
    let Some(value) = value else {
        return 0i32.to_be_bytes().to_vec();
    };
    let len = i32::try_from(value.len()).unwrap();
    [&1i32.to_be_bytes(), &len.to_be_bytes(), value.as_bytes()].concat()
}

/// Whether `node`'s own storage has a live value for `c = 1` of `p`.
fn holds(node: &Node, p: &str, value: &str) -> bool {
    use ferrosa_common::{DecoratedKey, PartitionKey};
    let table = ferrosa_storage::TableId::new("ks", "grants");
    let key = DecoratedKey::new(PartitionKey::new(p.as_bytes().to_vec()));
    let partition = node.state.engine.read(&table, &key).unwrap();
    partition.is_some_and(|partition| {
        let mut cells = partition.rows.iter().flat_map(|row| row.cells.iter());
        cells.any(|(_, cell)| cell.value.as_deref() == Some(value.as_bytes()))
    })
}

/// One confirmed conditional write that the lagging node misses.
struct Case {
    name: &'static str,
    /// The row's value before the write.
    before: Option<&'static str>,
    write: &'static str,
    after: Option<&'static str>,
}

const CASES: [Case; 3] = [
    Case {
        name: "insert",
        before: None,
        write: "INSERT INTO ks.grants (p, c, v) VALUES ('{p}', 1, 'new') IF NOT EXISTS",
        after: Some("new"),
    },
    Case {
        name: "update",
        before: Some("old"),
        write: "UPDATE ks.grants SET v = 'new' WHERE p = '{p}' AND c = 1 IF v = 'old'",
        after: Some("new"),
    },
    Case {
        name: "delete",
        before: Some("old"),
        write: "DELETE FROM ks.grants WHERE p = '{p}' AND c = 1 IF EXISTS",
        after: None,
    },
];

/// Give every node `case.before`, then confirm `case.write` through `WRITER`
/// while `LAGGING` misses it.
async fn confirm_write_past_lagging_node(nodes: &[Node], case: &Case, lag: Lag, p: &str) {
    if let Some(before) = case.before {
        let seed =
            format!("INSERT INTO ks.grants (p, c, v) VALUES ('{p}', 1, '{before}') IF NOT EXISTS");
        conditional(&nodes[WRITER], &seed).await;
        for _ in 0..200 {
            if nodes.iter().all(|node| holds(node, p, before)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let everywhere = nodes.iter().all(|node| holds(node, p, before));
        assert!(everywhere, "{p}: the first value must reach every node");
    }
    nodes[LAGGING].lag.store(lag as u8, Ordering::SeqCst);
    conditional(&nodes[WRITER], &case.write.replace("{p}", p)).await;

    let stale = match case.before {
        Some(before) => holds(&nodes[LAGGING], p, before),
        None => !holds(&nodes[LAGGING], p, "new"),
    };
    assert!(stale, "{p}: the lagging node must not have the write");
}

/// A conditional write whose client is told it applied.
async fn conditional(node: &Node, cql: &str) {
    let reply = run(&node.state, cql, ConsistencyLevel::Quorum).await;
    let applied = [&1i32.to_be_bytes()[..], &1i32.to_be_bytes(), &[1]].concat();
    let reply = reply.unwrap_or_else(|e| panic!("{cql}: {e}"));
    assert!(reply.ends_with(&applied), "{cql}: not applied: {reply:?}");
}

async fn read_on_lagging_node(
    nodes: &[Node],
    p: &str,
    level: ConsistencyLevel,
) -> Result<Vec<u8>, String> {
    let cql = format!("SELECT v FROM ks.grants WHERE p = '{p}' AND c = 1");
    run(&nodes[LAGGING].state, &cql, level).await
}

async fn serial_reads_see_confirmed_writes(lag: Lag) {
    let nodes = cluster().await;
    for case in &CASES {
        for level in [ConsistencyLevel::Serial, ConsistencyLevel::LocalSerial] {
            let p = format!("{}-{level:?}", case.name);
            nodes[LAGGING].lag.store(Lag::None as u8, Ordering::SeqCst);
            confirm_write_past_lagging_node(&nodes, case, lag, &p).await;
            match read_on_lagging_node(&nodes, &p, level).await {
                Ok(reply) => assert!(
                    reply.ends_with(&reply_tail(case.after)),
                    "{p} ({lag:?}): a confirmed write was not seen: {reply:?}"
                ),
                // A node that voted knows a write is pending. Until it hears the
                // outcome it refuses to read: safe, as the old row is not shown.
                Err(error) => assert!(
                    lag == Lag::CommitAndApply && error.contains("dep-wait timed out"),
                    "{p} ({lag:?}): {error}"
                ),
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_read_on_a_node_that_missed_commit_and_apply_never_shows_the_old_row() {
    serial_reads_see_confirmed_writes(Lag::CommitAndApply).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_serial_read_on_a_node_that_missed_the_whole_write_sees_it() {
    serial_reads_see_confirmed_writes(Lag::Everything).await;
}

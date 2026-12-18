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

//! The `fnf` cluster feature gate, over real internode handshakes (ADR-022).
//!
//! A table takes `sstable_format = 'fnf'` only when every other node of the
//! cluster runs a build that reads `fnf` files. A node learns what a peer
//! reads from the capability bits of the internode handshake. The unit test
//! of the gate feeds it bits by hand; these tests let the bits travel.
//!
//! Each test builds node A (the coordinator of the DDL) with a real
//! `PeerManager`, and node B as a real internode `RpcServer` advertising the
//! capability set under test. A's cluster view names B as its peer. Nothing
//! tells A what B reads except B's handshake.

use std::net::SocketAddr;
use std::sync::Arc;

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::pair::{PairRole, PairState};
use ferrosa_cluster::{ClusterConfig, ClusterStateHolder, PairClusterState};
use ferrosa_cql::router::{route, RequestContext, SharedState};
use ferrosa_cql::test_util::{standalone_for_test_with, StandaloneOptions};
use ferrosa_net::config::NetConfig;
use ferrosa_net::handshake::{CAP_FNF_READ, LOCAL_CAPABILITIES};
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::HandlerRegistry;
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_schema::auth::role::AuthContext;
use uuid::Uuid;

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: (Uuid, SocketAddr)) {}
    fn on_peer_disconnected(&self, _peer: (Uuid, SocketAddr)) {}
    fn on_peer_suspected(&self, _peer: (Uuid, SocketAddr)) {}
    fn on_peer_recovered(&self, _peer_id: Uuid) {}
    fn on_peer_failed(&self, _peer_id: Uuid) {}
}

fn net_config(capabilities: u32) -> NetConfig {
    NetConfig {
        bind_addr: "127.0.0.1:0".parse().unwrap(),
        advertised_capabilities: capabilities,
        ..NetConfig::default()
    }
}

/// The node the DDL is sent to.
struct Coordinator {
    state: Arc<SharedState>,
    peers: Arc<PeerManager>,
    _dir: tempfile::TempDir,
}

/// The other node of the cluster: an internode server and nothing else.
struct Peer {
    id: Uuid,
    rpc: Arc<RpcServer>,
    addr: SocketAddr,
}

async fn peer_advertising(capabilities: u32) -> Peer {
    let id = Uuid::new_v4();
    let registry = Arc::new(HandlerRegistry::new());
    let rpc = Arc::new(RpcServer::new(net_config(capabilities), id, registry));
    let addr = rpc.start_and_get_addr().await.unwrap();
    Peer { id, rpc, addr }
}

/// A coordinator whose cluster view holds `peer` and nobody else.
fn coordinator_with_peer(peer: &Peer) -> Coordinator {
    let id = Uuid::new_v4();
    let dir = tempfile::tempdir().unwrap();
    let peers = Arc::new(PeerManager::new(
        Arc::new(net_config(LOCAL_CAPABILITIES)),
        id,
        Arc::new(NoopListener),
    ));
    let state = standalone_for_test_with(
        dir.path(),
        StandaloneOptions {
            host_id: Some(id),
            peer_manager: Some(peers.clone()),
            ..StandaloneOptions::default()
        },
    );
    let pair = PairState::new(PairRole::Primary, peer.id, peer.addr);
    state
        .cluster_state
        .store(Arc::new(ClusterStateHolder::Pair(PairClusterState::new(
            Arc::new(ClusterConfig::default()),
            Arc::new(tokio::sync::RwLock::new(pair)),
        ))));
    Coordinator {
        state,
        peers,
        _dir: dir,
    }
}

async fn ask(node: &Coordinator, cql: &str) -> Result<(), String> {
    let auth = AuthContext {
        role: "cassandra".into(),
        is_superuser: true,
        must_change_password: false,
    };
    let keyspace = Some("gate".to_string());
    let ctx = RequestContext {
        auth: &auth,
        current_keyspace: &keyspace,
        consistency: ConsistencyLevel::One,
        serial_consistency: None,
        paging: ferrosa_cql::paging::PagingParams {
            page_size: None,
            paging_state: None,
        },
        client_address: "gate:0".to_string(),
        protocol_version: 4,
    };
    route(&node.state, &ctx, ferrosa_cql::parser::parse(cql).unwrap())
        .await
        .map(|_| ())
        .map_err(|e| e.to_string())
}

async fn create_keyspace(node: &Coordinator) {
    ask(
        node,
        "CREATE KEYSPACE gate WITH replication = \
         {'class': 'SimpleStrategy', 'replication_factor': 1}",
    )
    .await
    .unwrap();
}

const CREATE_FNF: &str = "CREATE TABLE gate.native (k int PRIMARY KEY, v text) \
                          WITH sstable_format = 'fnf'";
const CREATE_BTI: &str = "CREATE TABLE gate.classic (k int PRIMARY KEY, v text) \
                          WITH sstable_format = 'bti'";
const ALTER_TO_FNF: &str = "ALTER TABLE gate.classic WITH sstable_format = 'fnf'";

/// The peer's handshake says its build does not read `fnf`. `CREATE` and
/// `ALTER` to `fnf` are refused and name the node; BTI is untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_whose_build_does_not_read_fnf_refuses_the_table_option() {
    let peer = peer_advertising(LOCAL_CAPABILITIES & !CAP_FNF_READ).await;
    let node = coordinator_with_peer(&peer);
    node.peers
        .ensure_peer(peer.id, &peer.addr.to_string())
        .await
        .unwrap();
    create_keyspace(&node).await;

    let refused = ask(&node, CREATE_FNF).await.expect_err("fnf was accepted");
    assert!(
        refused.contains(&peer.id.to_string()) && refused.contains("does not read fnf"),
        "{refused}"
    );
    ask(&node, CREATE_BTI).await.unwrap();
    let refused = ask(&node, ALTER_TO_FNF)
        .await
        .expect_err("ALTER to fnf was accepted");
    assert!(refused.contains(&peer.id.to_string()), "{refused}");
    peer.rpc
        .shutdown(std::time::Duration::from_millis(50))
        .await;
}

/// A peer the node has never shaken hands with has an unknown build, and
/// unknown is not "reads `fnf`".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_was_never_reached_refuses_the_table_option() {
    let peer = peer_advertising(LOCAL_CAPABILITIES).await;
    let node = coordinator_with_peer(&peer);
    create_keyspace(&node).await;

    let refused = ask(&node, CREATE_FNF).await.expect_err("fnf was accepted");
    assert!(
        refused.contains(&peer.id.to_string()) && refused.contains("not connected"),
        "{refused}"
    );
    peer.rpc
        .shutdown(std::time::Duration::from_millis(50))
        .await;
}

/// The peer's handshake says it reads `fnf`: both statements go through.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_reads_fnf_lets_the_table_option_through() {
    let peer = peer_advertising(LOCAL_CAPABILITIES).await;
    let node = coordinator_with_peer(&peer);
    node.peers
        .ensure_peer(peer.id, &peer.addr.to_string())
        .await
        .unwrap();
    create_keyspace(&node).await;

    ask(&node, CREATE_FNF).await.unwrap();
    ask(&node, CREATE_BTI).await.unwrap();
    ask(&node, ALTER_TO_FNF).await.unwrap();
    peer.rpc
        .shutdown(std::time::Duration::from_millis(50))
        .await;
}

/// The node default is a setting, not a statement, so the same question is
/// asked on a timer. One peer that does not read `fnf` closes the storage
/// engine's gate; the node then writes BTI for tables that name no format.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_node_default_gate_follows_what_the_peers_advertise() {
    use ferrosa_storage::fnf_gate::ClusterFnfGate;

    let old = peer_advertising(LOCAL_CAPABILITIES & !CAP_FNF_READ).await;
    let node = coordinator_with_peer(&old);
    let gate = ClusterFnfGate::new(true);
    assert!(
        !ferrosa_cql::fnf_gate::observe(&node.state, &gate).await,
        "a peer not yet reached is not known to read fnf"
    );
    assert!(!gate.reads_fnf());
    node.peers
        .ensure_peer(old.id, &old.addr.to_string())
        .await
        .unwrap();
    assert!(!ferrosa_cql::fnf_gate::observe(&node.state, &gate).await);
    assert!(!gate.reads_fnf(), "an old build keeps the gate closed");

    let new = peer_advertising(LOCAL_CAPABILITIES).await;
    let node = coordinator_with_peer(&new);
    let gate = ClusterFnfGate::new(false);
    node.peers
        .ensure_peer(new.id, &new.addr.to_string())
        .await
        .unwrap();
    assert!(ferrosa_cql::fnf_gate::observe(&node.state, &gate).await);
    assert!(gate.reads_fnf(), "a cluster that reads fnf opens the gate");
    for peer in [old, new] {
        peer.rpc
            .shutdown(std::time::Duration::from_millis(50))
            .await;
    }
}

/// A node with no peers has nobody to wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standalone_node_opens_the_node_default_gate() {
    use ferrosa_storage::fnf_gate::ClusterFnfGate;

    let dir = tempfile::tempdir().unwrap();
    let state = standalone_for_test_with(dir.path(), StandaloneOptions::default());
    let gate = ClusterFnfGate::new(false);
    assert!(ferrosa_cql::fnf_gate::observe(&state, &gate).await);
    assert!(gate.reads_fnf());
}

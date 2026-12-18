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

//! A DDL is reported done only once every other voter has APPLIED it, or was
//! lost, or runs an older build (t_3c5eef9f, CL-120).
//!
//! The leader used to answer once every voter had stored the log entry. A client
//! that then read through another node could be told the new table did not exist
//! (PostgreSQL `42P01`). CQL drivers poll the schema version after a DDL, so they
//! rarely noticed; PostgreSQL clients do not.
//!
//! # Instrument
//!
//! Three real Raft voters in one process; the leader reaches its followers'
//! `SchemaAppliedHandler`s through a real `PeerManager`, whose heartbeat loop
//! runs, so "lost" is the production failure detector. A follower's state
//! machine can be held: it replicates and votes, and applies nothing. Each step
//! waits on an event (a request reaching a follower, a DDL's answer), never on
//! a pause, except where a test says so.

mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use common::raft_harness::TestCluster;
use ferrosa_cluster::ddl_path::DdlPath;
use ferrosa_cluster::pair::ddl::DdlOperation;
use ferrosa_cluster::raft::handlers::LazyRaft;
use ferrosa_cluster::raft::schema_applied::SchemaAppliedHandler;
use ferrosa_cluster::raft::FerrosRaft;
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::handshake::{CAP_SCHEMA_APPLIED, LOCAL_CAPABILITIES};
use ferrosa_net::message::Message;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::handler::{PingHandler, RpcHandler};
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::{HandlerOutcome, HandlerRegistry, PeerId};
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use uuid::Uuid;

const KS: &str = "applied_everywhere_ks";

/// Turns a hang into a named failure. Nothing in the product is bounded by it.
const TEST_WINDOW: Duration = Duration::from_secs(60);

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: PeerId) {}
    fn on_peer_disconnected(&self, _peer: PeerId) {}
    fn on_peer_suspected(&self, _peer: PeerId) {}
    fn on_peer_recovered(&self, _peer_id: Uuid) {}
    fn on_peer_failed(&self, _peer_id: Uuid) {}
}

fn create_keyspace() -> DdlOperation {
    DdlOperation::CreateKeyspace(KeyspaceMetadata {
        name: KS.to_string(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "SimpleStrategy".to_string(),
            options: HashMap::from([("replication_factor".to_string(), "3".to_string())]),
        },
    })
}

async fn within<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(TEST_WINDOW, future)
        .await
        .unwrap_or_else(|_| panic!("{what} did not happen within {TEST_WINDOW:?}"))
}

/// Counts the schema-applied requests a follower receives, then serves them.
struct Counted {
    inner: SchemaAppliedHandler,
    asked: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

#[async_trait]
impl RpcHandler for Counted {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, from: PeerId, msg: Message) -> HandlerOutcome {
        self.asked.fetch_add(1, Ordering::SeqCst);
        self.notify.notify_waiters();
        self.inner.handle_outcome(from, msg).await
    }
}

/// A TCP link between the leader and one follower's server that the test can
/// cut: every connection through it closes and new ones are refused, as when
/// the follower's machine goes away. Stopping the server instead would not do:
/// its accepted connections keep answering heartbeats.
struct Link {
    cut: tokio::sync::watch::Sender<bool>,
}

impl Link {
    async fn to(target: SocketAddr) -> (SocketAddr, Link) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the link's listener");
        let addr = listener.local_addr().expect("the link's address");
        let (cut, watch) = tokio::sync::watch::channel(false);
        tokio::spawn(async move {
            let mut accept_cut = watch.clone();
            loop {
                let mut inbound = tokio::select! {
                    accepted = listener.accept() => accepted.expect("the link accepts").0,
                    // Returning drops the listener: new dials are refused.
                    _ = accept_cut.wait_for(|cut| *cut) => return,
                };
                let mut conn_cut = watch.clone();
                tokio::spawn(async move {
                    let mut outbound = TcpStream::connect(target)
                        .await
                        .expect("the link reaches the follower's server");
                    tokio::select! {
                        // Either side closing ends this connection; that is
                        // the link's whole job, so the result has no consumer.
                        _ended = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                        _ = conn_cut.wait_for(|cut| *cut) => {}
                    }
                });
            }
        });
        (addr, Link { cut })
    }

    fn cut(&self) {
        self.cut.send_replace(true);
    }
}

/// One follower behind its own RPC server, reached through a [`Link`].
struct Follower {
    node_id: u64,
    server: Arc<RpcServer>,
    link: Link,
    asked: Arc<AtomicUsize>,
    notify: Arc<Notify>,
}

impl Follower {
    /// Wait until this follower has been asked at least `n` times.
    async fn asked_at_least(&self, n: usize) {
        loop {
            let notified = self.notify.notified();
            if self.asked.load(Ordering::SeqCst) >= n {
                return;
            }
            notified.await;
        }
    }
}

/// The leader's DDL path, its followers behind real RPC servers.
struct Fixture {
    cluster: TestCluster,
    path: Arc<DdlPath>,
    leader: u64,
    followers: [Follower; 2],
    heartbeat: tokio::task::JoinHandle<()>,
}

/// Serve a follower's handlers the way its node does.
fn follower_handlers(
    raft: Arc<FerrosRaft>,
) -> (Arc<HandlerRegistry>, Arc<AtomicUsize>, Arc<Notify>) {
    let (tx, lazy) = LazyRaft::channel();
    tx.send(Some(raft)).expect("the handler holds the receiver");
    let asked = Arc::new(AtomicUsize::new(0));
    let notify = Arc::new(Notify::new());
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(MsgType::Ping, Arc::new(PingHandler));
    registry.register(
        MsgType::SchemaAppliedRequest,
        Arc::new(Counted {
            inner: SchemaAppliedHandler::new(lazy),
            asked: Arc::clone(&asked),
            notify: Arc::clone(&notify),
        }),
    );
    (registry, asked, notify)
}

async fn fixture() -> Fixture {
    fixture_advertising(LOCAL_CAPABILITIES).await
}

/// A fixture whose followers advertise `capabilities`.
async fn fixture_advertising(capabilities: u32) -> Fixture {
    let cluster = TestCluster::with_voters(3).await;
    let leader = cluster.pin_leadership(Duration::from_secs(10)).await;
    let ids: Vec<u64> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != leader)
        .collect();

    let peers = Arc::new(PeerManager::new(
        Arc::new(NetConfig {
            heartbeat_interval: Duration::from_millis(100),
            heartbeat_timeout: Duration::from_millis(300),
            ..NetConfig::default()
        }),
        Uuid::new_v4(),
        Arc::new(NoopListener),
    ));
    let mut node_map = HashMap::new();
    let mut followers = Vec::new();
    for id in ids {
        let host = Uuid::new_v4();
        let raft = cluster.raft_for_node_id(id).expect("follower raft");
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("loopback address"),
            advertised_capabilities: capabilities,
            ..NetConfig::default()
        };
        let (handlers, asked, notify) = follower_handlers(raft);
        let server = Arc::new(RpcServer::new(config, host, handlers));
        let addr = server.start_and_get_addr().await.expect("follower server");
        let (linked, link) = Link::to(addr).await;
        peers
            .ensure_peer(host, &linked.to_string())
            .await
            .expect("leader connects to the follower");
        node_map.insert(id, host);
        followers.push(Follower {
            node_id: id,
            server,
            link,
            asked,
            notify,
        });
    }
    let heartbeat = peers.ensure_heartbeat_loop().expect("fresh peer manager");
    let path = Arc::new(DdlPath::Cluster {
        raft: cluster.raft_for_node_id(leader).expect("leader raft"),
        peer_manager: peers,
        node_map: Arc::new(RwLock::new(node_map)),
        relay: None,
    });
    Fixture {
        cluster,
        path,
        leader,
        followers: followers
            .try_into()
            .unwrap_or_else(|_| panic!("two followers")),
        heartbeat,
    }
}

impl Fixture {
    fn machine(&self, node_id: u64) -> common::raft_harness::SharedStateMachine {
        self.cluster
            .nodes()
            .iter()
            .find(|n| n.node_id == node_id)
            .expect("node is in the cluster")
            .state_machine
            .clone()
    }

    async fn has_keyspace(&self, node_id: u64) -> bool {
        self.machine(node_id)
            .snapshot_state()
            .await
            .keyspaces
            .contains_key(KS)
    }

    async fn stop(self) {
        self.heartbeat.abort();
        for follower in &self.followers {
            follower.server.shutdown(Duration::from_millis(50)).await;
        }
        self.cluster.shutdown().await;
    }
}

/// RED as written on the stored-only barrier: `execute` returned while the held
/// follower had not applied the CREATE.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ddl_is_not_done_until_a_lagging_follower_has_applied_it() {
    let fx = fixture().await;
    let lagging = &fx.followers[1];
    let held = fx.machine(lagging.node_id).hold_apply().await;

    let path = Arc::clone(&fx.path);
    let ddl = tokio::spawn(async move { path.execute(create_keyspace()).await });
    // Asked, answered "not yet" at the end of its round, asked again.
    within(
        "the lagging follower being asked twice",
        lagging.asked_at_least(2),
    )
    .await;
    assert!(
        fx.has_keyspace(fx.followers[0].node_id).await,
        "precondition: the DDL committed and the other follower applied it"
    );
    let answered_early = ddl.is_finished();
    drop(held);
    within("the DDL's answer", ddl)
        .await
        .expect("the DDL task must not panic")
        .expect("the DDL committed");

    assert!(
        !answered_early,
        "CREATE was reported done while a connected voter had not applied it: a client \
         reading through that node is told the object does not exist"
    );
    assert!(
        fx.has_keyspace(lagging.node_id).await,
        "every connected voter has the keyspace once CREATE returns"
    );
    fx.stop().await;
}

/// A follower whose link is cut is lost once the leader's failure detector
/// suspects it: the DDL does not wait for it. It finishes while that follower
/// still has not applied the change.
///
/// RED before t_3c5eef9f's rework: the DDL waited out its 5 s budget for it,
/// every time (1,200 DDLs over 20 connections took 301 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_follower_does_not_delay_a_ddl() {
    let fx = fixture().await;
    let lost = &fx.followers[1];
    let held = fx.machine(lost.node_id).hold_apply().await;
    lost.link.cut();
    let peers = match &*fx.path {
        DdlPath::Cluster { peer_manager, .. } => Arc::clone(peer_manager),
        _ => unreachable!("the fixture builds a cluster path"),
    };
    let host = match &*fx.path {
        DdlPath::Cluster { node_map, .. } => node_map.read().expect("node map")[&lost.node_id],
        _ => unreachable!("the fixture builds a cluster path"),
    };
    let mut changes = peers.liveness_changes();
    within("the leader suspecting the stopped follower", async {
        while peers.is_reachable(host).await {
            changes.changed().await.expect("peer manager alive");
        }
    })
    .await;

    within(
        "a DDL with one follower lost",
        fx.path.execute(create_keyspace()),
    )
    .await
    .expect("a DDL commits with two of three voters");
    // Read through the guard: the held state machine's lock is the guard.
    assert!(
        !held.state().keyspaces.contains_key(KS),
        "the DDL finished without waiting for the lost follower"
    );
    drop(held);
    fx.stop().await;
}

/// The leader has committed the DDL and is still applying it. The client must not
/// be told that it was "not committed": it was, and it takes effect.
///
/// Both followers apply the DDL here, and a follower applies only what is
/// committed. The limit that used to expire was 5 s, so the leader is held longer
/// than that: a missing answer has no event to wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_ddl_is_not_refused_while_the_leader_is_still_applying_it() {
    const PAST_THE_OLD_LIMIT: Duration = Duration::from_secs(7);
    let fx = fixture().await;
    let held = fx.machine(fx.leader).hold_apply().await;

    let path = Arc::clone(&fx.path);
    let mut ddl = tokio::spawn(async move { path.execute(create_keyspace()).await });
    let early = tokio::time::timeout(PAST_THE_OLD_LIMIT, &mut ddl).await;
    for follower in &fx.followers {
        assert!(
            fx.has_keyspace(follower.node_id).await,
            "precondition: the DDL is committed"
        );
    }
    drop(held);
    let answer = match early {
        Ok(answered) => answered,
        Err(_still_waiting) => within("the DDL's answer", ddl).await,
    };
    answer
        .expect("the DDL task must not panic")
        .expect("a committed DDL must not be reported as failed");
    fx.stop().await;
}

/// During a rolling upgrade a voter on an older build does not know the new
/// message: an unknown type byte would drop its whole connection. It is not
/// asked, the DDL does not wait for it, and it is logged as "not confirmed".
/// The DDL finishes while that voter is held, so it did not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_voter_is_not_asked_and_does_not_delay_a_ddl() {
    let fx = fixture_advertising(LOCAL_CAPABILITIES & !CAP_SCHEMA_APPLIED).await;
    let older = &fx.followers[1];
    let held = fx.machine(older.node_id).hold_apply().await;

    within(
        "a DDL with an older voter held",
        fx.path.execute(create_keyspace()),
    )
    .await
    .expect("the DDL committed");
    assert_eq!(
        older.asked.load(Ordering::SeqCst),
        0,
        "an older voter must never receive the new message"
    );
    assert!(
        !held.state().keyspaces.contains_key(KS),
        "the DDL finished without the older voter's apply"
    );
    drop(held);
    fx.stop().await;
}

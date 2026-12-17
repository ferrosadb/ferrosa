//! A DDL is reported done only once every live voter has APPLIED it (t_3c5eef9f).
//!
//! The leader used to answer once every voter had stored the log entry. A client
//! that then read through another node could be told the new table did not exist
//! (PostgreSQL `42P01`). CQL drivers poll the schema version after a DDL, so they
//! rarely noticed; PostgreSQL clients do not.
//!
//! # Instrument
//!
//! Three real Raft voters in one process. One follower's state machine is held:
//! it replicates and votes, and applies nothing. Nothing here depends on speed.
//!
//! RED as written on the old barrier: `execute` returns while the held follower
//! has not applied the CREATE. It fails on that behaviour, not on a missing
//! symbol.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use common::raft_harness::TestCluster;
use ferrosa_cluster::ddl_path::DdlPath;
use ferrosa_cluster::pair::ddl::DdlOperation;
use ferrosa_cluster::raft::handlers::LazyRaft;
use ferrosa_cluster::raft::schema_applied::SchemaAppliedHandler;
use ferrosa_cluster::raft::FerrosRaft;
use ferrosa_net::codec::MsgType;
use ferrosa_net::config::NetConfig;
use ferrosa_net::handshake::{CAP_SCHEMA_APPLIED, LOCAL_CAPABILITIES};
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::{HandlerRegistry, PeerId};
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
use uuid::Uuid;

const KS: &str = "applied_everywhere_ks";

/// How long the follower is held. The old barrier answers in milliseconds.
const HELD: Duration = Duration::from_secs(1);

/// The DDL budget (5 s) plus scheduling margin, below the 10 s Data lane
/// deadline of a node that forwarded the DDL.
const ONE_BUDGET: Duration = Duration::from_secs(8);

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

/// The leader's DDL path, its followers behind real RPC servers.
struct Fixture {
    cluster: TestCluster,
    path: Arc<DdlPath>,
    followers: [u64; 2],
    servers: Vec<Arc<RpcServer>>,
}

/// Serve a follower's handlers the way its node does.
fn follower_handlers(raft: Arc<FerrosRaft>) -> Arc<HandlerRegistry> {
    let (tx, lazy) = LazyRaft::channel();
    tx.send(Some(raft)).expect("the handler holds the receiver");
    let registry = Arc::new(HandlerRegistry::new());
    registry.register(
        MsgType::SchemaAppliedRequest,
        Arc::new(SchemaAppliedHandler::new(lazy)),
    );
    registry
}

async fn fixture() -> Fixture {
    fixture_advertising(LOCAL_CAPABILITIES).await
}

/// A fixture whose followers advertise `capabilities`.
async fn fixture_advertising(capabilities: u32) -> Fixture {
    let cluster = TestCluster::with_voters(3).await;
    let leader = cluster.pin_leadership(Duration::from_secs(10)).await;
    let followers: Vec<u64> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != leader)
        .collect();
    let followers: [u64; 2] = followers.try_into().expect("two followers");

    let peers = Arc::new(PeerManager::new(
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        Arc::new(NoopListener),
    ));
    let mut node_map = HashMap::new();
    let mut servers = Vec::new();
    for id in followers {
        let host = Uuid::new_v4();
        let raft = cluster.raft_for_node_id(id).expect("follower raft");
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("loopback address"),
            advertised_capabilities: capabilities,
            ..NetConfig::default()
        };
        let server = Arc::new(RpcServer::new(config, host, follower_handlers(raft)));
        let addr = server.start_and_get_addr().await.expect("follower server");
        peers
            .ensure_peer(host, &addr.to_string())
            .await
            .expect("leader connects to the follower");
        node_map.insert(id, host);
        servers.push(server);
    }
    let path = Arc::new(DdlPath::Cluster {
        raft: cluster.raft_for_node_id(leader).expect("leader raft"),
        peer_manager: peers,
        node_map: Arc::new(RwLock::new(node_map)),
        relay: None,
    });
    Fixture {
        cluster,
        path,
        followers,
        servers,
    }
}

impl Fixture {
    async fn has_keyspace(&self, node_id: u64) -> bool {
        let machine = self
            .cluster
            .nodes()
            .iter()
            .find(|n| n.node_id == node_id)
            .expect("node is in the cluster")
            .state_machine
            .clone();
        machine.snapshot_state().await.keyspaces.contains_key(KS)
    }

    async fn stop(self) {
        for server in &self.servers {
            server.shutdown(Duration::from_millis(50)).await;
        }
        self.cluster.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ddl_is_not_done_until_a_lagging_follower_has_applied_it() {
    let fx = fixture().await;
    let lagging = fx.followers[1];
    let machine = fx
        .cluster
        .nodes()
        .iter()
        .find(|n| n.node_id == lagging)
        .expect("lagging follower")
        .state_machine
        .clone();
    let held = machine.hold_apply().await;

    let path = Arc::clone(&fx.path);
    let ddl = tokio::spawn(async move { path.execute(create_keyspace()).await });
    tokio::time::sleep(HELD).await;
    assert!(
        fx.has_keyspace(fx.followers[0]).await,
        "precondition: the DDL committed and the other follower applied it"
    );
    let answered_early = ddl.is_finished();
    drop(held);
    ddl.await
        .expect("the DDL task must not panic")
        .expect("the DDL committed");

    assert!(
        !answered_early,
        "CREATE was reported done while a live voter had not applied it: a client \
         reading through that node is told the object does not exist"
    );
    assert!(
        fx.has_keyspace(lagging).await,
        "every live voter has the keyspace once CREATE returns"
    );
    fx.stop().await;
}

/// A voter that never applies must not hold a DDL past its one budget: the DDL
/// is committed, and the client is told so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_that_never_applies_delays_a_ddl_by_one_budget_at_most() {
    let fx = fixture().await;
    let machine = fx
        .cluster
        .nodes()
        .iter()
        .find(|n| n.node_id == fx.followers[1])
        .expect("stuck follower")
        .state_machine
        .clone();
    let held = machine.hold_apply().await;

    let started = Instant::now();
    fx.path
        .execute(create_keyspace())
        .await
        .expect("a committed DDL succeeds although one voter is stuck");
    let elapsed = started.elapsed();
    assert!(
        elapsed <= ONE_BUDGET,
        "the wait for a stuck voter must end with the DDL's own budget, took {elapsed:?}"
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
    let leader = fx
        .cluster
        .nodes()
        .iter()
        .find(|n| !fx.followers.contains(&n.node_id))
        .expect("the leader")
        .state_machine
        .clone();
    let held = leader.hold_apply().await;

    let path = Arc::clone(&fx.path);
    let mut ddl = tokio::spawn(async move { path.execute(create_keyspace()).await });
    let early = tokio::time::timeout(PAST_THE_OLD_LIMIT, &mut ddl).await;
    for follower in fx.followers {
        assert!(
            fx.has_keyspace(follower).await,
            "precondition: the DDL is committed"
        );
    }
    drop(held);
    let answer = match early {
        Ok(answered) => answered,
        Err(_still_waiting) => ddl.await,
    };
    answer
        .expect("the DDL task must not panic")
        .expect("a committed DDL must not be reported as failed");
    fx.stop().await;
}

/// During a rolling upgrade a voter on an older build does not know the new
/// message: an unknown type byte would drop its whole connection. It is not
/// asked, and the DDL does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_voter_is_not_asked_and_does_not_delay_a_ddl() {
    let fx = fixture_advertising(LOCAL_CAPABILITIES & !CAP_SCHEMA_APPLIED).await;
    let machine = fx
        .cluster
        .nodes()
        .iter()
        .find(|n| n.node_id == fx.followers[1])
        .expect("older follower")
        .state_machine
        .clone();
    let held = machine.hold_apply().await;

    tokio::time::timeout(Duration::from_secs(4), fx.path.execute(create_keyspace()))
        .await
        .expect("a DDL must not spend its 5 s budget on a voter it cannot ask")
        .expect("the DDL committed");
    drop(held);
    fx.stop().await;
}

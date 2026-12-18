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

//! A forwarded DDL the leader could not commit must be answered with the
//! leader's own failure, promptly, never left to the forwarder's Data lane
//! timeout.
//!
//! # Defect (ferrosa-memory-private #287, job 146028882773)
//!
//! A non-leader node forwards a client's DDL to the Raft leader as
//! `PairDdlForward` on `Lane::Data` (`ddl_path::forward_ddl_to_leader`). The
//! leader's `ClusterDdlForwardHandler` ran `execute_via_raft` and, on EVERY
//! failure (a proposal not agreed within its 5 s bound, an election-window
//! refusal, a chained forward that failed, a leader missing from its node map),
//! logged it and returned `None`. The RPC server treats `None` as "no reply", so
//! the forwarder sent nothing back to its client until its own Data lane
//! deadline (10 s) fired, and the client saw
//! `cluster error: net: timeout: Data lane timeout` — the leader's real reason
//! existed only in the leader's log. The failing memory test took 10.177 s.
//!
//! # Instrument
//!
//! The in-process 3-voter harness builds real `FerrosRaft` instances.
//! `isolate_by_node_id` severs every RPC to and from the leader while it keeps
//! believing it leads, so `execute_via_raft` deterministically fails with
//! `DdlProposalNotAgreed` after its 5 s bound. The leader's handler is served by
//! a real `RpcServer`, and the forwarder is a real `PeerManager` sending the
//! same frame `forward_ddl_to_leader` sends, with the production Data lane
//! timeout (10 s).
//!
//! RED as written on the unfixed handler: the send fails with
//! `NetErrorKind::Timeout("Data lane timeout")` after ~10 s. It fails on the
//! handler's behaviour (no reply), not on a missing symbol.

mod common;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use common::raft_harness::TestCluster;
use ferrosa_cluster::ddl_path::ClusterDdlForwardHandler;
use ferrosa_cluster::pair::ddl::DdlOperation;
use ferrosa_net::codec::{Lane, MsgType};
use ferrosa_net::config::NetConfig;
use ferrosa_net::error::NetErrorKind;
use ferrosa_net::message::Message;
use ferrosa_net::peer::{PeerEventListener, PeerManager};
use ferrosa_net::rpc::error_reply::RemoteFailureKind;
use ferrosa_net::rpc::server::RpcServer;
use ferrosa_net::rpc::{HandlerRegistry, PeerId};
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
use uuid::Uuid;

const KS: &str = "forwarded_ddl_ks";

/// The leader's own proposal bound (`DDL_AGREEMENT_TIMEOUT`, 5 s) plus
/// scheduling margin. It sits below the Data lane timeout (10 s), so a reply
/// that only arrives at the lane deadline cannot pass.
const ANSWERED_WITHIN: Duration = Duration::from_secs(8);

struct NoopListener;
impl PeerEventListener for NoopListener {
    fn on_peer_connected(&self, _peer: PeerId) {}
    fn on_peer_disconnected(&self, _peer: PeerId) {}
    fn on_peer_suspected(&self, _peer: PeerId) {}
    fn on_peer_recovered(&self, _peer_id: Uuid) {}
    fn on_peer_failed(&self, _peer_id: Uuid) {}
}

fn keyspace() -> KeyspaceMetadata {
    let mut options = HashMap::new();
    options.insert("replication_factor".to_string(), "3".to_string());
    KeyspaceMetadata {
        name: KS.to_string(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "SimpleStrategy".to_string(),
            options,
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forwarded_ddl_the_leader_cannot_commit_is_answered_with_its_failure_not_a_lane_timeout()
{
    // Given a leader that believes it leads but can commit nothing.
    let cluster = TestCluster::with_voters(3).await;
    let leader_id = cluster
        .wait_for_all_voters_leader(Duration::from_secs(10))
        .await
        .expect("all voters should agree on a leader");
    let raft = cluster
        .raft_for_node_id(leader_id)
        .expect("leader raft handle present");
    cluster.isolate_by_node_id(leader_id);
    assert_eq!(
        raft.metrics().borrow().state,
        openraft::ServerState::Leader,
        "precondition: the isolated node must still consider itself the leader, so the \
         forwarded DDL reaches a proposal that cannot commit"
    );

    // ...serving forwarded DDL through the production handler on a real server.
    let registry = Arc::new(HandlerRegistry::new());
    let leader_peers = Arc::new(PeerManager::new(
        Arc::new(NetConfig::default()),
        Uuid::new_v4(),
        Arc::new(NoopListener),
    ));
    registry.register(
        MsgType::PairDdlForward,
        Arc::new(ClusterDdlForwardHandler::new(
            Arc::clone(&raft),
            leader_peers,
            Arc::new(RwLock::new(HashMap::new())),
        )),
    );
    let server_id = Uuid::new_v4();
    let server = Arc::new(RpcServer::new(
        NetConfig {
            bind_addr: "127.0.0.1:0".parse().expect("loopback addr parses"),
            ..NetConfig::default()
        },
        server_id,
        registry,
    ));
    let addr = server
        .start_and_get_addr()
        .await
        .expect("leader rpc server starts");

    // When a follower forwards a DDL to it, exactly as forward_ddl_to_leader
    // does, with the production Data lane timeout.
    let config = NetConfig::default();
    assert_eq!(
        config.data_lane_timeout,
        Duration::from_secs(10),
        "precondition: the forwarder uses the production Data lane timeout"
    );
    let forwarder = PeerManager::new(Arc::new(config), Uuid::new_v4(), Arc::new(NoopListener));
    forwarder
        .ensure_peer(server_id, &addr.to_string())
        .await
        .expect("forwarder connects to the leader");
    let body = DdlOperation::CreateKeyspace(keyspace())
        .to_bytes()
        .expect("DDL encodes");

    let started = Instant::now();
    let outcome = forwarder
        .send(server_id, Message::PairDdlForward(body), Lane::Data)
        .await;
    let elapsed = started.elapsed();

    // Then the forwarder hears the leader's failure, not its own lane timeout.
    let err = match outcome {
        Ok(reply) => panic!(
            "a DDL the leader never committed must not be acknowledged, got {:?}",
            reply.msg_type()
        ),
        Err(e) => e,
    };
    match err.kind() {
        NetErrorKind::RemoteHandlerFailed {
            msg_type,
            kind,
            detail,
        } => {
            assert_eq!(*msg_type, MsgType::PairDdlForward);
            assert_eq!(
                *kind,
                RemoteFailureKind::HandlerFailed,
                "an unconfirmed proposal is a handler failure, got {kind:?}: {detail}"
            );
            assert!(
                detail.contains(KS) && detail.contains("not agreed"),
                "the reply must carry the leader's reason and name the statement, got: {detail}"
            );
        }
        other => panic!(
            "the forwarder must receive the leader's failure, not {other} after {elapsed:?}: \
             a leader-side DDL failure surfaced to the client as a Data lane timeout"
        ),
    }
    assert!(
        elapsed <= ANSWERED_WITHIN,
        "the failure must arrive when the leader gives up (~5 s), not at the forwarder's \
         10 s lane deadline; elapsed={elapsed:?}"
    );

    server.shutdown(Duration::from_millis(50)).await;
}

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

//! A DDL that arrives while no Raft leader is elected waits, bounded, for one
//! (t_79b85264).
//!
//! `DdlPath::Cluster` used to fail such a DDL at once with "DDL forwarding
//! failed: no Raft leader elected yet". A fault schedule makes that routine:
//! #699's PostgreSQL Jepsen run paused node 3 and the workload's DROP TABLE
//! landed in the election. These tests force the election deterministically:
//! the leader is isolated, the node that receives the DDL campaigns but loses
//! every vote reply (so it is a candidate and names no leader), and the other
//! voters cannot win.

mod common;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use common::raft_harness::TestCluster;
use ferrosa_cluster::ddl_path::{route_ddl_to_leader, DdlRoute};
use ferrosa_cluster::pair::ddl::DdlOperation;
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};

fn create_keyspace(name: &str) -> DdlOperation {
    let mut options = HashMap::new();
    options.insert("replication_factor".to_string(), "3".to_string());
    DdlOperation::CreateKeyspace(KeyspaceMetadata {
        name: name.to_string(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "SimpleStrategy".to_string(),
            options,
        },
    })
}

/// Exercise the same election retry as DdlPath::Cluster. Use the harness
/// transport for reachability: the other voter remains reachable even while
/// vote replies are lost. No forwarding target can satisfy this test.
async fn route(
    cluster: &TestCluster,
    node_id: u64,
    op: DdlOperation,
) -> ferrosa_cluster::error::Result<DdlRoute> {
    let raft = cluster.raft_for_node_id(node_id).expect("raft handle");
    route_ddl_to_leader(&raft, &op, |_| None, &cluster.voters_for(node_id)).await
}

/// Make a follower campaign without ever learning it won: the leader is
/// isolated, no other voter may win, and the follower's vote replies are lost.
/// Returns once the follower is a candidate, so it names no leader.
async fn campaigning_follower(cluster: &TestCluster) -> u64 {
    let leader = cluster.require_leader(Duration::from_secs(10)).await;
    let follower = cluster
        .node_ids()
        .into_iter()
        .find(|&id| id != leader)
        .expect("a follower");
    // `require_leader` returns as soon as the LEADER names itself, which can be
    // before the initial membership entry reached the other nodes. A node that
    // has not received it is an uninitialised Learner; isolate the leader then
    // and it stays a Learner forever, never a candidate. Wait until every
    // non-leader is a Follower of this leader first.
    let joined_by = Instant::now() + Duration::from_secs(10);
    for id in cluster.node_ids().into_iter().filter(|&id| id != leader) {
        let raft = cluster.raft_for_node_id(id).expect("raft handle");
        loop {
            let m = raft.metrics().borrow().clone();
            if m.state == openraft::ServerState::Follower && m.current_leader == Some(leader) {
                break;
            }
            assert!(
                Instant::now() < joined_by,
                "node {id} never joined leader {leader}: {:?} leader {:?}",
                m.state,
                m.current_leader
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    for id in cluster.node_ids() {
        if id != follower {
            // Neither campaigns nor wins: a voter campaigning on its own would
            // vote for itself and keep outbidding the follower's term.
            cluster.block_votes_from(id, true);
            let raft = cluster.raft_for_node_id(id).expect("raft handle");
            raft.runtime_config().elect(false);
        }
    }
    cluster.lose_vote_replies_to(follower, true);
    cluster.isolate_by_node_id(leader);
    cluster.set_lost(leader, true);
    let raft = cluster.raft_for_node_id(follower).expect("raft handle");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let m = raft.metrics().borrow().clone();
        if m.state == openraft::ServerState::Candidate && m.current_leader.is_none() {
            return follower;
        }
        assert!(
            Instant::now() < deadline,
            "the follower never became a candidate: {:?} leader {:?}",
            m.state,
            m.current_leader
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// RED: the DDL arrives while no leader is known; one is elected 500 ms later.
/// The DDL must wait for it and commit, not fail at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_without_a_leader_waits_for_the_election_and_commits() {
    let cluster = TestCluster::with_voters(3).await;
    let follower = campaigning_follower(&cluster).await;

    let heal_later = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        // Only the follower can win: it is the only node whose votes flow.
        cluster.lose_vote_replies_to(follower, false);
    };
    let (res, ()) = tokio::join!(
        route(&cluster, follower, create_keyspace("ddl_leader_wait_ks")),
        heal_later
    );
    assert!(
        matches!(res, Ok(DdlRoute::Committed(_))),
        "the candidate must commit the DDL once it wins: {res:?}"
    );
    // The isolated old leader still believes it leads, so ask the follower.
    let m = cluster
        .raft_for_node_id(follower)
        .expect("raft handle")
        .metrics()
        .borrow()
        .clone();
    assert_eq!(
        (m.state, m.current_leader),
        (openraft::ServerState::Leader, Some(follower)),
        "only the follower could win the election, and the DDL committed on it"
    );
    cluster.shutdown().await;
}

/// Negative control: no leader is ever elected. The DDL fails by name, after
/// waiting its bound and not much longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_that_never_finds_a_leader_fails_by_name_within_its_bound() {
    let cluster = TestCluster::with_voters(3).await;
    let follower = campaigning_follower(&cluster).await;

    let started = Instant::now();
    let err = route(&cluster, follower, create_keyspace("ddl_no_leader_ks"))
        .await
        .expect_err("no leader was ever elected: the DDL must fail");
    let waited = started.elapsed();
    let msg = err.to_string();
    assert!(
        msg.contains("DDL forwarding failed for") && msg.contains("no reachable Raft leader"),
        "the failure must name DDL forwarding and the missing leader: {msg}"
    );
    // Bound: max(DDL_AGREEMENT_TIMEOUT 5 s, 2 x election_timeout_max 400 ms) = 5 s.
    assert!(
        waited >= Duration::from_millis(4_000) && waited < Duration::from_secs(12),
        "must wait for a leader up to its bound, then stop: waited {waited:?}"
    );
    cluster.shutdown().await;
}

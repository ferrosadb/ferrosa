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

//! A DDL waits with no time limit, and every wait ends on an event
//! (t_3c5eef9f, CL-120).
//!
//! openraft's `client_write` does not notify a pending proposal while its leader
//! keeps trying to reach a quorum (openraft `core/raft_core.rs`:
//! `client_resp_channels` drains only on apply or on truncation). The DDL path
//! used to bound that await, and every wait after it, with one 5 s budget. A
//! committed DDL that was slow to apply was then reported as "not agreed", and
//! with one voter down every DDL waited out the whole 5 s for it (1,200 DDLs
//! over 20 connections took 301 s).
//!
//! Now:
//! - a leader that cannot reach a majority before proposing refuses with
//!   `DdlProposalNotAgreed`, and nothing enters the log;
//! - a proposal in the log that loses its majority ends with
//!   `DdlOutcomeUnknown`, never "not committed" and never done, and it commits
//!   once the voters return;
//! - a leadership change answers definitely through `client_write` itself;
//! - a lost voter delays nobody, and a connected voter that has not applied is
//!   waited for;
//! - DDLs never wait for each other, and a dropped DDL leaves nothing behind.
//!
//! # Instrument
//!
//! The in-process 3-voter harness (`tests/common/raft_harness.rs`). Raft traffic
//! is cut with `isolate_by_node_id`; the DDL path's view of a lost peer is set
//! separately with `set_lost`, as `PeerManager` reports it once a peer is
//! suspected. Each step waits on Raft metrics or on the DDL's own result, never
//! on a pause. `TEST_WINDOW` only turns a hang into a named failure.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::raft_harness::{HarnessVoters, TestCluster};
use ferrosa_cluster::ddl_path::execute_via_raft;
use ferrosa_cluster::error::ClusterErrorKind;
use ferrosa_cluster::pair::ddl::DdlOperation;
use ferrosa_cluster::raft::schema_applied::confirm_applied;
use ferrosa_cluster::raft::FerrosRaft;
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};

const KS: &str = "bounded_ddl_ks";

/// Turns a hang into a named failure. Nothing in the product is bounded by it.
const TEST_WINDOW: Duration = Duration::from_secs(60);

fn keyspace() -> KeyspaceMetadata {
    keyspace_named(KS)
}

fn keyspace_named(name: &str) -> KeyspaceMetadata {
    let mut options = HashMap::new();
    options.insert("replication_factor".to_string(), "3".to_string());
    KeyspaceMetadata {
        name: name.to_string(),
        durable_writes: true,
        replication: ReplicationParams {
            strategy: "SimpleStrategy".to_string(),
            options,
        },
    }
}

async fn within<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(TEST_WINDOW, future)
        .await
        .unwrap_or_else(|_| panic!("{what} did not happen within {TEST_WINDOW:?}"))
}

fn last_log_index(raft: &FerrosRaft) -> u64 {
    raft.metrics().borrow().last_log_index.unwrap_or(0)
}

/// Wait until `raft`'s log holds an entry past `index`.
async fn wait_for_log_past(raft: &FerrosRaft, index: u64) {
    within(
        "the proposal entering the leader's log",
        raft.wait(None)
            .metrics(|m| m.last_log_index.unwrap_or(0) > index, "log past index"),
    )
    .await
    .expect("metrics channel open");
}

async fn has_keyspace(cluster: &TestCluster, node_id: u64, name: &str) -> bool {
    cluster
        .nodes()
        .iter()
        .find(|n| n.node_id == node_id)
        .expect("node is in the cluster")
        .state_machine
        .snapshot_state()
        .await
        .keyspaces
        .contains_key(name)
}

struct Pinned {
    cluster: TestCluster,
    leader: u64,
    raft: Arc<FerrosRaft>,
    followers: [u64; 2],
}

async fn pinned() -> Pinned {
    let cluster = TestCluster::with_voters(3).await;
    let leader = cluster.pin_leadership(Duration::from_secs(10)).await;
    let raft = cluster.raft_for_node_id(leader).expect("leader raft");
    let followers: Vec<u64> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != leader)
        .collect();
    Pinned {
        followers: followers.try_into().expect("two followers"),
        cluster,
        leader,
        raft,
    }
}

/// A leader that cannot reach a majority does not propose, and says "not
/// committed, retry": true, because nothing entered the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_without_a_reachable_majority_refuses_before_proposing() {
    let p = pinned().await;
    p.cluster.isolate_by_node_id(p.leader);
    for follower in p.followers {
        p.cluster.set_lost(follower, true);
    }
    let before = last_log_index(&p.raft);
    let voters = p.cluster.voters_for(p.leader);

    let err = within(
        "the refusal",
        execute_via_raft(&p.raft, &DdlOperation::CreateKeyspace(keyspace()), &voters),
    )
    .await
    .expect_err("a DDL that cannot be committed must not be reported as done");

    match err.kind() {
        ClusterErrorKind::DdlProposalNotAgreed {
            operation,
            required,
            alive,
        } => {
            assert!(operation.contains(KS), "names the statement: {operation:?}");
            assert_eq!((*required, *alive), (2, 1));
        }
        other => panic!("expected DdlProposalNotAgreed, got {other:?}"),
    }
    assert_eq!(
        last_log_index(&p.raft),
        before,
        "\"not committed\" is said only when nothing entered the log"
    );
}

/// Two of three voters are cut off after the CREATE entered the leader's log.
/// The wait ends with "outcome unknown", and when they return the CREATE
/// commits after all: "not committed" would have been false.
///
/// RED before t_3c5eef9f's rework: `DdlProposalNotAgreed` ("not committed")
/// after the 5 s budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn losing_the_majority_after_proposing_gives_outcome_unknown_and_the_change_commits_later() {
    let p = pinned().await;
    for follower in p.followers {
        p.cluster.isolate_by_node_id(follower);
    }
    let before = last_log_index(&p.raft);
    let voters = Arc::new(p.cluster.voters_for(p.leader));
    let ddl = {
        let (raft, voters) = (Arc::clone(&p.raft), Arc::clone(&voters));
        tokio::spawn(async move {
            execute_via_raft(&raft, &DdlOperation::CreateKeyspace(keyspace()), &*voters).await
        })
    };
    wait_for_log_past(&p.raft, before).await;
    for follower in p.followers {
        p.cluster.set_lost(follower, true);
    }

    let err = within("the DDL's answer", ddl)
        .await
        .expect("the DDL task must not panic")
        .expect_err("a DDL whose majority was lost is not done");
    match err.kind() {
        ClusterErrorKind::DdlOutcomeUnknown { operation, .. } => {
            assert!(operation.contains(KS), "names the statement: {operation:?}");
        }
        other => panic!("expected DdlOutcomeUnknown, never \"not committed\"; got {other:?}"),
    }
    assert!(err.to_string().contains("may still take effect"), "{err}");

    p.cluster.heal();
    let committed_at = before + 1;
    for node in p.cluster.node_ids() {
        let raft = p.cluster.raft_for_node_id(node).expect("raft");
        within(
            "the CREATE applying once the voters returned",
            raft.wait(None)
                .applied_index_at_least(Some(committed_at), "create applied"),
        )
        .await
        .expect("metrics channel open");
        assert!(
            has_keyspace(&p.cluster, node, KS).await,
            "node {node}: the CREATE committed once its voters returned"
        );
    }
}

/// One voter lost, one connected and not applying. The DDL commits (leader and
/// the stuck voter store it), waits for the stuck voter, and never for the lost
/// one: it finishes while the lost voter is still gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ddl_waits_for_a_stuck_connected_voter_and_not_for_a_lost_one() {
    let p = pinned().await;
    let [lost, stuck] = p.followers;
    p.cluster.isolate_by_node_id(lost);
    p.cluster.set_lost(lost, true);
    let machine = p
        .cluster
        .nodes()
        .iter()
        .find(|n| n.node_id == stuck)
        .expect("stuck voter")
        .state_machine
        .clone();
    let held = machine.hold_apply().await;
    let before = last_log_index(&p.raft);

    let voters = Arc::new(p.cluster.voters_for(p.leader));
    let ddl = {
        let (raft, voters) = (Arc::clone(&p.raft), Arc::clone(&voters));
        tokio::spawn(async move {
            let index =
                execute_via_raft(&raft, &DdlOperation::CreateKeyspace(keyspace()), &*voters)
                    .await?;
            // execute_via_raft is the internal path; the client path then waits
            // for the voters, as here.
            confirm_applied(&*voters, &raft, index).await;
            Ok::<_, ferrosa_cluster::ClusterError>(())
        })
    };
    // The leader applied it: committed. The stuck voter has not.
    within(
        "the leader applying the CREATE",
        p.raft
            .wait(None)
            .applied_index_at_least(Some(before + 1), "leader applied"),
    )
    .await
    .expect("metrics channel open");
    // Read through the guard: the held state machine's lock is the guard.
    assert!(
        !held.state().keyspaces.contains_key(KS),
        "precondition: the stuck voter has not applied it"
    );
    // The stuck voter answered "not yet" and was asked again: the DDL did not
    // take the first answer as final.
    within(
        "the stuck voter being asked twice",
        voters.wait_for_asks(stuck, 2),
    )
    .await;
    assert!(
        !ddl.is_finished(),
        "the DDL answered while a connected voter had not applied it"
    );

    drop(held);
    within("the DDL once the stuck voter applied", ddl)
        .await
        .expect("the DDL task must not panic")
        .expect("the DDL committed");
    assert!(has_keyspace(&p.cluster, stuck, KS).await);
    assert!(
        !has_keyspace(&p.cluster, lost, KS).await,
        "the DDL finished without the lost voter, which has not returned"
    );
}

/// A DDL waiting for a voter does not hold up the next DDL. The voter is stuck
/// on the first DDL only (it answers "not yet" for that index), so the second
/// can finish while the first still waits: unless the first holds something the
/// second needs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_waiting_ddl_does_not_hold_up_the_next_one() {
    let p = pinned().await;
    let stuck = p.followers[1];
    let voters = Arc::new(p.cluster.voters_for(p.leader));
    let first_index = last_log_index(&p.raft) + 1;
    voters.withhold(stuck, first_index);
    let spawn = |name: &'static str| {
        let (raft, voters) = (Arc::clone(&p.raft), Arc::clone(&voters));
        tokio::spawn(async move {
            let index = execute_via_raft(
                &raft,
                &DdlOperation::CreateKeyspace(keyspace_named(name)),
                &*voters,
            )
            .await?;
            confirm_applied(&*voters, &raft, index).await;
            Ok::<_, ferrosa_cluster::ClusterError>(index)
        })
    };
    let first = spawn("first_waiting_ks");
    within(
        "the first DDL waiting on the stuck voter",
        voters.wait_for_asks(stuck, 1),
    )
    .await;

    let second = within(
        "the second DDL, while the first waits",
        spawn("second_waiting_ks"),
    )
    .await
    .expect("no panic")
    .expect("second committed");
    assert!(second > first_index, "the second DDL is the later entry");
    assert!(
        !first.is_finished(),
        "precondition: the first DDL is still waiting for the stuck voter"
    );
    voters.release(stuck, first_index);
    let first = within("the first DDL once released", first)
        .await
        .expect("no panic")
        .expect("first committed");
    assert_eq!(first, first_index);
}

/// A client that goes away ends its own wait. Nothing it started keeps running:
/// the only other holder of its voters handle is gone once the task is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_ddl_ends_its_wait_and_leaves_nothing_behind() {
    let p = pinned().await;
    let stuck = p.followers[0];
    let machine = p
        .cluster
        .nodes()
        .iter()
        .find(|n| n.node_id == stuck)
        .expect("stuck voter")
        .state_machine
        .clone();
    let held = machine.hold_apply().await;
    let voters: Arc<HarnessVoters> = Arc::new(p.cluster.voters_for(p.leader));
    let before = last_log_index(&p.raft);
    let ddl = {
        let (raft, voters) = (Arc::clone(&p.raft), Arc::clone(&voters));
        tokio::spawn(async move {
            let index =
                execute_via_raft(&raft, &DdlOperation::CreateKeyspace(keyspace()), &*voters)
                    .await
                    .expect("committed");
            confirm_applied(&*voters, &raft, index).await;
        })
    };
    within(
        "the leader applying the CREATE",
        p.raft
            .wait(None)
            .applied_index_at_least(Some(before + 1), "leader applied"),
    )
    .await
    .expect("metrics channel open");

    ddl.abort();
    let ended = ddl.await;
    assert!(
        ended.is_err_and(|e| e.is_cancelled()),
        "the wait was cancelled"
    );
    assert_eq!(
        Arc::strong_count(&voters),
        1,
        "nothing the dropped DDL started still holds its voters"
    );
    drop(held);
}

/// A leadership change gives the waiting client a definite answer. The leader
/// is cut off (but not lost: the DDL path still sees its voters), proposes, and
/// the others elect a new leader. When the cut ends the new leader truncates
/// the entry: `client_write` answers `ForwardToLeader`, so the DDL was not
/// committed, and it never takes effect.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_proposal_truncated_by_a_new_leader_is_answered_as_not_committed() {
    let p = pinned().await;
    p.cluster.isolate_by_node_id(p.leader);
    let before = last_log_index(&p.raft);
    let voters = Arc::new(p.cluster.voters_for(p.leader));
    let ddl = {
        let (raft, voters) = (Arc::clone(&p.raft), Arc::clone(&voters));
        tokio::spawn(async move {
            execute_via_raft(&raft, &DdlOperation::CreateKeyspace(keyspace()), &*voters).await
        })
    };
    wait_for_log_past(&p.raft, before).await;

    p.cluster.unpin_leadership();
    let follower_raft = p
        .cluster
        .raft_for_node_id(p.followers[0])
        .expect("follower raft");
    let old = p.leader;
    let new_leader = within(
        "the followers electing a new leader",
        follower_raft
            .wait(None)
            .metrics(|m| m.current_leader.is_some_and(|l| l != old), "new leader"),
    )
    .await
    .expect("metrics channel open")
    .current_leader
    .expect("a leader");
    p.cluster.heal();

    let err = within("the old leader's answer", ddl)
        .await
        .expect("the DDL task must not panic")
        .expect_err("a truncated proposal is not done");
    assert!(
        matches!(err.kind(), ClusterErrorKind::NotLeader { .. }),
        "a truncated proposal is answered ForwardToLeader (never committed): {err:?}"
    );
    let new_raft = p.cluster.raft_for_node_id(new_leader).expect("raft");
    let new_index = new_raft
        .metrics()
        .borrow()
        .last_applied
        .map_or(0, |l| l.index);
    for node in p.cluster.node_ids() {
        let raft = p.cluster.raft_for_node_id(node).expect("raft");
        within(
            "every node catching up with the new leader",
            raft.wait(None)
                .applied_index_at_least(Some(new_index), "caught up"),
        )
        .await
        .expect("metrics channel open");
        assert!(
            !has_keyspace(&p.cluster, node, KS).await,
            "node {node}: the truncated CREATE must never take effect"
        );
    }
}

/// How many DDLs the lost-voter measurement runs.
const LOST_VOTER_DDLS: usize = 200;

/// A voter known to be lost delays nobody.
///
/// Before t_3c5eef9f's rework every DDL waited out the 5 s budget for a down
/// voter: 1,200 DDLs over 20 connections took 301 s on a 3-node cluster
/// (t_3c5eef9f). After it, on this in-process harness (debug build, Mac,
/// 2026-12-17): 200 DDLs one after another took 11.1 s, 56 ms each; the test
/// prints the figure on every run. The test asserts only that each DDL finished
/// with the voter still lost; it has no time limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_voter_delays_no_ddl() {
    let p = pinned().await;
    let lost = p.followers[0];
    p.cluster.isolate_by_node_id(lost);
    p.cluster.set_lost(lost, true);
    let voters = p.cluster.voters_for(p.leader);
    let started = Instant::now();
    within("the DDLs with one voter lost", async {
        for i in 0..LOST_VOTER_DDLS {
            let op = DdlOperation::CreateKeyspace(keyspace_named(&format!("lost_voter_{i}")));
            let index = execute_via_raft(&p.raft, &op, &voters)
                .await
                .unwrap_or_else(|e| panic!("DDL {i} failed: {e}"));
            confirm_applied(&voters, &p.raft, index).await;
        }
    })
    .await;
    let elapsed = started.elapsed();
    eprintln!(
        "{LOST_VOTER_DDLS} DDLs, one after another, with one of three voters lost: {elapsed:?} \
         ({:?} each)",
        elapsed / LOST_VOTER_DDLS as u32
    );
    assert!(
        !has_keyspace(&p.cluster, lost, "lost_voter_0").await,
        "precondition: the lost voter stayed away throughout"
    );
}

/// ferrosa-memory-private #287/#288: a leader with a working quorum that is
/// committing steadily never refuses a DDL that is merely queued.
///
/// The old 5 s budget, measured from the proposal, refused DDL queued behind
/// its siblings on a healthy leader: a test with 96 concurrent DDL clients failed 722 of 2400
/// DDL with "DDL proposal not agreed ... alive=1" while the leader applied ~13
/// DDL/s. There is no budget now; this keeps the burst as a guard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_committing_steadily_never_refuses_a_queued_ddl() {
    const BURST: usize = 1500;
    let p = pinned().await;
    let voters = Arc::new(p.cluster.voters_for(p.leader));
    let proposals: Vec<_> = (0..BURST)
        .map(|i| {
            let (raft, voters) = (Arc::clone(&p.raft), Arc::clone(&voters));
            tokio::spawn(async move {
                let op = DdlOperation::CreateKeyspace(keyspace_named(&format!("burst_{i}")));
                execute_via_raft(&raft, &op, &*voters).await
            })
        })
        .collect();
    let mut refused = Vec::new();
    for (i, proposal) in proposals.into_iter().enumerate() {
        let outcome = within("a queued proposal", proposal)
            .await
            .expect("the proposal task must not panic");
        if let Err(e) = outcome {
            refused.push(format!("burst_{i}: {e}"));
        }
    }
    assert!(
        refused.is_empty(),
        "{} of {BURST} DDL were refused by a leader that committed throughout; first: {:?}",
        refused.len(),
        refused.first()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transactional_create_requires_every_member_even_with_a_quorum() {
    let p = pinned().await;
    let lost = p.followers[0];
    let voters = p.cluster.voters_for(p.leader);
    let index = execute_via_raft(&p.raft, &DdlOperation::CreateKeyspace(keyspace()), &voters)
        .await
        .expect("committed");
    p.cluster.isolate_by_node_id(lost);
    p.cluster.set_lost(lost, true);
    let result = within(
        "strict schema confirmation",
        ferrosa_cluster::raft::schema_applied::confirm_all_members(&voters, &p.raft, index),
    )
    .await;
    assert!(result.is_err(), "a quorum cannot authorize row apply");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transactional_create_waits_for_the_last_apply() {
    let p = pinned().await;
    let slow = p.followers[1];
    let voters = Arc::new(p.cluster.voters_for(p.leader));
    let index = execute_via_raft(&p.raft, &DdlOperation::CreateKeyspace(keyspace()), &*voters)
        .await
        .expect("committed");
    voters.withhold(slow, index);
    let confirmation = {
        let (raft, voters) = (Arc::clone(&p.raft), Arc::clone(&voters));
        tokio::spawn(async move {
            ferrosa_cluster::raft::schema_applied::confirm_all_members(&*voters, &raft, index).await
        })
    };
    within(
        "a repeated request for the missing ACK",
        voters.wait_for_asks(slow, 2),
    )
    .await;
    assert!(!confirmation.is_finished());
    voters.release(slow, index);
    within("all members confirmed", confirmation)
        .await
        .unwrap()
        .unwrap();
}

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

//! Leadership hand-off before a leader removes or demotes itself (t_79b85264).
//!
//! `MembershipChanger::transfer_leadership_away_from` used to report success
//! as soon as the leader left the Leader state. When the transfer target's
//! election then failed, the old leader could win the next election, and the
//! caller acted on a hand-off that never happened. That is the merge-queue
//! failure of `learner_lifecycle::demote_voter_to_learner_transfers_leader_first_if_needed`.
//!
//! These tests make the target's election fail on purpose: the harness drops
//! every (pre)vote request a blocked node sends, while it still accepts the
//! TimeoutNow and still answers append-entries, so it can depose the leader but
//! never win. No timing luck is involved.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use common::raft_harness::{HarnessRaftKnobs, TestCluster};
use ferrosa_cluster::membership::{MembershipChanger, MembershipError};
use ferrosa_cluster::raft::{uuid_to_node_id, FerrosRaft};

/// Seed voters of `TestCluster::with_voters(3)`.
const SEEDS: [u64; 3] = [1, 2, 3];

/// A 3-voter cluster plus a fourth voter `node_id` (host `host`) that leads.
async fn cluster_led_by_a_new_voter(port: u16) -> (TestCluster, Uuid, u64) {
    led_by_a_new_voter(port, HarnessRaftKnobs::default()).await
}

async fn led_by_a_new_voter(port: u16, knobs: HarnessRaftKnobs) -> (TestCluster, Uuid, u64) {
    let cluster = TestCluster::with_voters_and_knobs(3, knobs).await;
    cluster.pin_leadership(Duration::from_secs(10)).await;
    let host = Uuid::new_v4();
    let node_id = uuid_to_node_id(host);
    cluster.add_pending_node(node_id).await;
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    MembershipChanger::new(
        cluster.leader_node().raft.clone(),
        cluster.membership_network(),
    )
    .add_voter(host, addr)
    .await
    .expect("add the fourth voter");

    // Only the new voter may win an election from here on, so the transfer to
    // it below cannot be won by anyone else.
    for seed in SEEDS {
        cluster.block_votes_from(seed, true);
    }
    cluster.unpin_leadership();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while cluster.current_leader_id() != Some(node_id) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "setup: the new voter never became leader"
        );
        if let Some(raft) = cluster
            .current_leader_id()
            .and_then(|l| cluster.raft_for_node_id(l))
        {
            // Errors here are a race with an election already moving
            // leadership; the loop re-checks who leads.
            let _ = raft.trigger().transfer_to(node_id).await;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (cluster, host, node_id)
}

fn term_and_state(cluster: &TestCluster, node_id: u64) -> (u64, openraft::ServerState) {
    let m = cluster
        .raft_for_node_id(node_id)
        .expect("raft handle")
        .metrics()
        .borrow()
        .clone();
    (m.current_term, m.state)
}

/// Turn tick-driven elections on `node_id` on or off. A TimeoutNow still
/// makes it campaign either way.
fn ticks(cluster: &TestCluster, node_id: u64, on: bool) {
    cluster
        .raft_for_node_id(node_id)
        .expect("raft handle")
        .runtime_config()
        .elect(on);
}

/// openraft's own wait for a transfer target (`5 x election_timeout_max`,
/// harness 400 ms) plus margin: by then the pre-fix hand-off had returned.
const OLD_TRANSFER_WINDOW: Duration = Duration::from_millis(5 * 400 + 500);

/// RED for t_79b85264, the merge-queue shape. The first target's candidacy
/// deposes the leader (the voters, and the leader itself, see and grant its
/// term) but the target never learns it won, and for longer than the transfer
/// window nobody leads. A hand-off that returns on step-down reports
/// `NotLeader { leader: None }` although no hand-off happened. The fixed
/// hand-off waits until another voter is observed leading, and names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hand_off_waits_for_another_leader_after_the_old_one_steps_down() {
    let (cluster, host, node_id) = cluster_led_by_a_new_voter(9995).await;
    let first_target = SEEDS[0];
    // The target's vote requests reach the voters, its replies are lost.
    cluster.block_votes_from(first_target, false);
    cluster.lose_vote_replies_to(first_target, true);

    let release = async {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        let mut delivered_at = None;
        loop {
            let (term, state) = term_and_state(&cluster, node_id);
            if delivered_at.is_none() && cluster.timeout_now_delivered(first_target) >= 1 {
                delivered_at = Some(tokio::time::Instant::now());
            }
            if let (Some(at), false) = (delivered_at, state == openraft::ServerState::Leader) {
                // Deposed. Nobody may lead until the transfer window is over:
                // the target stops campaigning, the old leader may not.
                // Block the target's votes BEFORE anything else and keep its
                // replies lost: unsetting the loss first opened a window in
                // which its next vote round could win.
                ticks(&cluster, node_id, false);
                cluster.block_votes_from(first_target, true);
                tokio::time::sleep_until(at + OLD_TRANSFER_WINDOW).await;
                for seed in &SEEDS[1..] {
                    cluster.block_votes_from(*seed, false);
                }
                return term;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the first target's candidacy never deposed node {node_id} \
                 (term {term}, state {state:?}, timeout_now to {first_target}: {})",
                cluster.timeout_now_delivered(first_target)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let changer = MembershipChanger::new(
        cluster.raft_for_node_id(node_id).expect("raft handle"),
        cluster.membership_network(),
    );
    let (res, deposed_term) = tokio::join!(changer.demote_voter_to_learner(host), release);
    ticks(&cluster, node_id, true);

    let reported = match res {
        Err(MembershipError::NotLeader {
            leader_node_id: Some(l),
        }) => l,
        other => panic!(
            "expected NotLeader naming the voter that took over (node {node_id} was deposed \
             in term {deposed_term}), got {other:?}"
        ),
    };
    assert!(
        SEEDS[1..].contains(&reported),
        "the hand-off must name a voter that could win, got {reported}"
    );
    cluster.shutdown().await;
}

/// RED for t_79b85264, the re-election shape. The first target cannot win, so
/// the old leader still (or again) leads after the transfer window. The other
/// voters can win only an election a transfer hands them. A hand-off that
/// tries once leaves the old leader in charge; the fixed hand-off transfers
/// again, to the next voter, and names it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hand_off_retries_when_the_old_leader_still_leads() {
    let (cluster, host, node_id) = cluster_led_by_a_new_voter(9997).await;
    assert_eq!(
        cluster.pin_leadership(Duration::from_secs(10)).await,
        node_id,
        "the added voter must lead the settled retry scenario"
    );
    // Keep seed timers pinned until transfer. A vote filter alone does
    // not prevent a local campaign or a competing election timeout.
    for seed in &SEEDS[1..] {
        cluster.block_votes_until_transferred_to(*seed);
        cluster.block_votes_from(*seed, false);
    }
    ticks(&cluster, node_id, true);
    let changer = MembershipChanger::new(
        cluster.raft_for_node_id(node_id).expect("raft handle"),
        cluster.membership_network(),
    );
    // Let the old leader reclaim after the deliberately failed transfer.
    // Once a retry arrives, let that target retry its election after voter
    // leases expire, without an unrelated timer racing it.
    let handoff = changer.demote_voter_to_learner(host);
    tokio::pin!(handoff);
    let res = tokio::select! {
        res = &mut handoff => res,
        seed = cluster.wait_for_transfer_to(&SEEDS[1..]) => {
            ticks(&cluster, node_id, false);
            ticks(&cluster, seed, true);
            handoff.await
        }
    };

    match res {
        Err(MembershipError::NotLeader {
            leader_node_id: Some(l),
        }) => assert!(
            SEEDS[1..].contains(&l) && cluster.timeout_now_delivered(l) > 0,
            "a later attempt hands leadership to another voter, got {l}"
        ),
        other => panic!("expected NotLeader naming the voter that took over, got {other:?}"),
    }
    // The first target got its one TimeoutNow and could not win. Under load a
    // later attempt can fail before dispatch (catch-up) and move on to the
    // next voter, so which seed wins is not pinned.
    assert_eq!(cluster.timeout_now_delivered(SEEDS[0]), 1);
    cluster.shutdown().await;
}

/// The first (term, state) a node campaigned in, once it has.
type OwnCampaign = Arc<Mutex<Option<(u64, openraft::ServerState)>>>;

/// Record the first (term, state) in which `raft` campaigns for itself in a
/// term after the current one, from every metrics change it publishes.
fn watch_for_own_campaign(raft: &FerrosRaft) -> (tokio::task::JoinHandle<()>, OwnCampaign) {
    let mut rx = raft.metrics();
    let (start_term, node_id) = {
        let m = rx.borrow();
        (m.current_term, m.id)
    };
    let seen = Arc::new(Mutex::new(None));
    let campaigned = seen.clone();
    let watcher = tokio::spawn(async move {
        loop {
            {
                let m = rx.borrow_and_update();
                let own_vote = m.vote.leader_id().voted_for() == Some(node_id);
                let newer = m.vote.leader_id().get_term() > start_term;
                if m.state == openraft::ServerState::Candidate || (own_vote && newer) {
                    campaigned
                        .lock()
                        .expect("watch lock")
                        .get_or_insert((m.current_term, m.state));
                }
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    });
    (watcher, seen)
}

/// t_21ff8f9a. Every voter is healthy and no vote is dropped, so the first
/// voter asked to take over must do so, and the old leader must not run
/// against it. The other voters still hold the old leader's lease when the
/// TimeoutNow arrives and refuse the first vote request. The chosen voter asks
/// again when its own election timer fires. That timer is the slow one here
/// (at least 1.4 s, against at most 0.8 s for the old leader) and still fires
/// inside the 2 s transfer window. An old leader that campaigns meanwhile wins
/// back the leadership it is handing over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_old_leader_does_not_campaign_against_the_voter_it_chose() {
    let knobs = HarnessRaftKnobs {
        election_timeout_of: Some((SEEDS[0], 1400, 1500)),
        ..HarnessRaftKnobs::default()
    };
    let (cluster, host, node_id) = led_by_a_new_voter(9992, knobs).await;
    assert_eq!(
        cluster.pin_leadership(Duration::from_secs(10)).await,
        node_id,
        "setup: the added voter must lead"
    );
    for seed in SEEDS {
        cluster.block_votes_from(seed, false);
    }
    ticks(&cluster, node_id, true);
    ticks(&cluster, SEEDS[0], true);
    let raft = cluster.raft_for_node_id(node_id).expect("raft handle");
    let (watcher, campaigned) = watch_for_own_campaign(&raft);
    let res = MembershipChanger::new(raft.clone(), cluster.membership_network())
        .demote_voter_to_learner(host)
        .await;
    watcher.abort();
    let campaigned = *campaigned.lock().expect("watch lock");
    let deliveries = SEEDS.map(|s| cluster.timeout_now_delivered(s));
    assert_eq!(
        campaigned, None,
        "the old leader campaigned (term, state) while handing over to voter {}; the hand-off \
         returned {res:?}, TimeoutNow deliveries per voter {deliveries:?}",
        SEEDS[0]
    );
    match res {
        Err(MembershipError::NotLeader {
            leader_node_id: Some(l),
        }) => assert_eq!(l, SEEDS[0], "deliveries per voter: {deliveries:?}"),
        other => panic!(
            "expected voter {} to take over, got {other:?} (deliveries per voter: {deliveries:?})",
            SEEDS[0]
        ),
    }
    assert_eq!(
        deliveries,
        [1, 0, 0],
        "one transfer to the first voter is enough"
    );
    cluster.shutdown().await;
}

/// Pinning must recognize a leader added after the bootstrap voters. Otherwise
/// it can never settle this valid four-voter cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pin_leadership_settles_on_an_added_voter() {
    let (cluster, _host, node_id) = cluster_led_by_a_new_voter(9993).await;
    assert_eq!(
        cluster.pin_leadership(Duration::from_secs(10)).await,
        node_id,
        "pinning must recognize the added voter that leads"
    );
    cluster.shutdown().await;
}

/// Negative control: no other voter can ever win. The hand-off must not
/// report success, must not spin forever, and must fail by name after trying
/// the other voters in turn.
///
/// Known limit of the 8.4 s budget (measured 2026-12-05, PR #708): under
/// `taskpolicy -b` (efficiency cores, lowest priority) with 100 competing CPU
/// burners, the whole tokio runtime went unpolled for ~6 s (an 800 ms timeout
/// fired at +5.9 s), and 2 of 28 runs could not reach a second voter. No loop
/// inside an 8.4 s budget survives a 6 s stall. Under equal-priority load (100
/// burners, no QoS clamp) every run dispatched to all three voters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hand_off_that_no_voter_can_win_fails_by_name() {
    let (cluster, host, node_id) = cluster_led_by_a_new_voter(9996).await;
    let changer = MembershipChanger::new(
        cluster.raft_for_node_id(node_id).expect("raft handle"),
        cluster.membership_network(),
    );
    let started = std::time::Instant::now();
    let res = changer.demote_voter_to_learner(host).await;
    let waited = started.elapsed();
    match res {
        Err(MembershipError::RaftError(msg)) => assert!(
            msg.contains("demote_voter_to_learner: leadership transfer away from node")
                && msg.contains("did not complete"),
            "the failure must name the hand-off: {msg}"
        ),
        other => panic!("expected the hand-off to fail by name, got {other:?}"),
    }
    // Budget: max(5 s, 3 attempts x (5 + 2) x election_timeout_max 400 ms) = 8.4 s.
    assert!(
        waited < Duration::from_secs(12),
        "the hand-off must stop at its budget, waited {waited:?}"
    );
    assert!(
        cluster.timeout_now_delivered(SEEDS[0]) >= 1
            && cluster.timeout_now_delivered(SEEDS[1]) >= 1,
        "the hand-off must try the next voter after the first fails (deliveries: {:?})",
        SEEDS.map(|s| cluster.timeout_now_delivered(s))
    );
    cluster.shutdown().await;
}

/// A node whose tick elections are disabled must not campaign, not even to
/// take back leadership after a failed hand-off attempt. No voter can win
/// here, so the old leader is deposed after the first attempt and nobody
/// leads; the hand-off must wait (and fail by name), never force an election.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hand_off_never_campaigns_when_tick_elections_are_off() {
    let (cluster, host, node_id) = cluster_led_by_a_new_voter(9994).await;
    let raft = cluster.raft_for_node_id(node_id).expect("raft handle");
    let start_term = raft.metrics().borrow().current_term;
    ticks(&cluster, node_id, false);
    let (watcher, campaigned) = watch_for_own_campaign(&raft);
    let res = MembershipChanger::new(raft.clone(), cluster.membership_network())
        .demote_voter_to_learner(host)
        .await;
    watcher.abort();
    ticks(&cluster, node_id, true);
    assert!(
        res.is_err(),
        "no voter can win, so the hand-off cannot succeed: {res:?}"
    );
    let seen = *campaigned.lock().expect("watch lock");
    assert_eq!(
        seen, None,
        "node {node_id} campaigned during the hand-off (term, state) with tick elections \
         off; the hand-off began in term {start_term}"
    );
    cluster.shutdown().await;
}

//! A CQL DDL whose Raft proposal cannot commit must fail **bounded**, loudly and
//! retryably — never hang until the client's own deadline fires.
//!
//! `ddl_path::execute_via_raft` awaits `raft.client_write` with no deadline.
//! Every other wait on that path is bounded (`DDL_AGREEMENT_TIMEOUT` = 5 s), but
//! openraft's `client_write` has no deadline of its own, and it does not notify
//! a pending proposal when the leader stops leading: `client_resp_channels` is
//! drained only when the entry is applied (openraft `core/raft_core.rs:802`) or
//! when a conflicting log truncates it (`:1960`). So once a standing leader
//! cannot reach a quorum — which a fault schedule guarantees while a node is
//! paused and stepping down — the proposal never returns and the only thing
//! that eventually fires is the CQL client's 30 s deadline. That is the
//! "drop strict-serializability workload table through CQL / Request execution
//! exceeded a client timeout of 30000ms" teardown failure behind the merge-queue
//! ejections of PR #551.
//!
//! # Instrument
//!
//! The in-process 3-voter harness (`tests/common/raft_harness.rs`) builds **real**
//! `FerrosRaft` instances inside a `#[tokio::test]` — so the note in
//! `ddl_path.rs` claiming a `FerrosRaft` cannot be built without a running tokio
//! runtime is wrong, and no dockerised fault schedule is needed to reproduce
//! this. `TestCluster::isolate_by_node_id` severs every RPC to and from the
//! leader inside `NodeRegistry::is_partitioned`, leaving the node still
//! believing it is the leader (the harness runs openraft's upstream default
//! `check_quorum_ratio = 0.0`, and even with CheckQuorum on, a stepped-down
//! leader still never notifies the pending proposal) while no proposal can
//! reach a quorum commit. Deterministic: no timing race, no load dependence.

mod common;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use common::raft_harness::TestCluster;
use ferrosa_cluster::ddl_path::execute_via_raft;
use ferrosa_cluster::pair::ddl::DdlOperation;
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};

const KS: &str = "bounded_ddl_ks";

/// Outer window for the test itself. Must be comfortably longer than the bound
/// the DDL path is allowed to take (`DDL_AGREEMENT_TIMEOUT` = 5 s) so the test
/// measures the *product's* bound and not its own; a hang on the unfixed code
/// trips this and is reported as a hang, never as a fast failure.
const TEST_WINDOW: Duration = Duration::from_secs(25);

/// The product's own bound, plus generous scheduling margin for a loaded host.
const EXPECTED_BOUND: Duration = Duration::from_secs(15);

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

/// A DDL the client asked for and that was never confirmed must be reported as
/// a failure the caller can retry: never `Ok` (it was not committed), and never
/// a hang.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_proposal_on_a_leader_that_cannot_commit_fails_bounded_and_names_the_operation() {
    let cluster = TestCluster::with_voters(3).await;
    let leader_id = cluster
        .wait_for_all_voters_leader(Duration::from_secs(10))
        .await
        .expect("all voters should agree on a leader");
    let raft = cluster
        .raft_for_node_id(leader_id)
        .expect("leader raft handle present");

    // Sever every RPC to and from the leader. It keeps believing it is the
    // leader, but no proposal of its can ever reach a quorum.
    cluster.isolate_by_node_id(leader_id);
    let state = raft.metrics().borrow().state;
    assert_eq!(
        state,
        openraft::ServerState::Leader,
        "precondition: the isolated node must still consider itself the leader, \
         otherwise openraft would reject the proposal up front with ForwardToLeader \
         and this test would not exercise the unbounded await (state={state:?})"
    );

    let started = Instant::now();
    let outcome = tokio::time::timeout(
        TEST_WINDOW,
        execute_via_raft(&raft, &DdlOperation::CreateKeyspace(keyspace())),
    )
    .await;
    let elapsed = started.elapsed();

    let result = outcome.unwrap_or_else(|_elapsed| {
        panic!(
            "execute_via_raft did not return within {TEST_WINDOW:?} (waited {elapsed:?}) while the \
             leader could not commit: the proposal is awaited with no deadline, so nothing stops \
             it running until the CQL client's own 30 s deadline fires (#551)"
        )
    });

    let err = result.expect_err(
        "a DDL that was never committed must be reported as failed, never as done: \
         reporting Ok here means a DDL the client believes landed may not exist",
    );

    assert!(
        elapsed <= EXPECTED_BOUND,
        "the DDL proposal must give up on its own bound ({EXPECTED_BOUND:?}) rather than \
         waiting on the client's deadline; elapsed={elapsed:?}"
    );

    let message = err.to_string();
    assert!(
        message.contains(KS),
        "the failure must name the DDL that could not complete (expected it to mention \
         {KS:?}), got: {message}"
    );

    // The bound that expired is the existing agreement bound, and the class is a
    // retryable one: the DDL is unconfirmed, so the client must retry (possibly
    // on another node) rather than treat the statement as done.
    match err.kind() {
        ferrosa_cluster::error::ClusterErrorKind::DdlProposalNotAgreed {
            operation,
            required,
            alive,
            timeout_ms,
            elapsed_ms,
        } => {
            assert!(
                operation.contains(KS),
                "the error must name the statement, got {operation:?}"
            );
            assert_eq!(
                *required, 2,
                "a 3-voter group needs 2 voters to agree, got {required}"
            );
            assert_eq!(
                *alive, 1,
                "only the local voter holds the unconfirmed proposal, got {alive}"
            );
            assert_eq!(
                *timeout_ms, 5000,
                "the bound must be the existing 5 s agreement bound, not a new one"
            );
            assert!(
                *elapsed_ms >= 5000,
                "the proposal must have been awaited for the whole bound, got {elapsed_ms}ms"
            );
        }
        other => panic!(
            "expected ClusterError::DdlProposalNotAgreed (retryable, unconfirmed DDL), got \
             {other:?}"
        ),
    }
}

/// When the commit lands. Late enough that a fresh 5 s barrier after it
/// overruns the budget, early enough that the commit itself is inside it.
const COMMIT_AFTER: Duration = Duration::from_millis(2500);

/// The DDL budget (`DDL_AGREEMENT_TIMEOUT`, 5 s) plus scheduling margin.
/// Measured on the unfixed code: 7.5 s (commit at ~2.5 s, then a fresh
/// 5 s replication barrier). The margin stays well under the 10 s Data lane
/// deadline that a forwarding node waits on.
const ONE_BUDGET: Duration = Duration::from_secs(6);

/// t_2561f3bb: the leader's commit and its wait for followers to replicate
/// share ONE `DDL_AGREEMENT_TIMEOUT`, counted from the proposal.
///
/// Each used to get its own 5 s, so a slow commit followed by a lagging voter
/// kept a forwarded DDL's leader busy for up to 10 s: exactly the Data lane
/// deadline the forwarding node waits on. A DDL that COMMITTED then reached
/// its client as `net: timeout: Data lane timeout`.
///
/// Fixture: every follower isolated with elections pinned off, the proposal
/// started, one follower let back in at `COMMIT_AFTER` (the commit), the other
/// left out (the lagging voter the barrier waits on).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_commit_and_a_lagging_voter_share_one_ddl_budget() {
    let cluster = TestCluster::with_voters(3).await;
    let leader_id = cluster.pin_leadership(Duration::from_secs(10)).await;
    let raft = cluster
        .raft_for_node_id(leader_id)
        .expect("leader raft handle present");
    let followers: Vec<u64> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != leader_id)
        .collect();
    let [slow, lagging] = followers[..] else {
        panic!("a 3-voter cluster has two followers, got {followers:?}");
    };
    cluster.isolate_by_node_id(slow);
    cluster.isolate_by_node_id(lagging);

    let started = Instant::now();
    let proposal = {
        let raft = std::sync::Arc::clone(&raft);
        tokio::spawn(async move {
            execute_via_raft(&raft, &DdlOperation::CreateKeyspace(keyspace())).await
        })
    };
    tokio::time::sleep(COMMIT_AFTER).await;
    cluster.rejoin_by_node_id(slow);

    let joined = tokio::time::timeout(TEST_WINDOW, proposal)
        .await
        .unwrap_or_else(|_| panic!("execute_via_raft did not return within {TEST_WINDOW:?}"));
    let elapsed = started.elapsed();
    let index = joined
        .expect("the proposal task must not panic")
        .expect("a quorum (leader + the rejoined follower) committed the DDL: it must be Ok");

    assert!(
        index > 0,
        "the committed DDL has a real log index, got {index}"
    );
    assert!(
        elapsed >= COMMIT_AFTER,
        "precondition: the commit must have been slow (no quorum before {COMMIT_AFTER:?}), \
         elapsed={elapsed:?}"
    );
    assert!(
        elapsed <= ONE_BUDGET,
        "a slow commit followed by a lagging voter must still finish inside the one 5 s DDL \
         budget, not 5 s for the commit plus a fresh 5 s for replication (which reaches the \
         forwarder's 10 s Data lane deadline); elapsed={elapsed:?}"
    );
}

/// How far, committed one log fsync at a time (as openraft did before it batched
/// queued client writes), the burst below must outlast the 5 s DDL budget. The
/// burst is sized from this machine's measured commit cost, not fixed: a fixed
/// 1500 outlasted the budget on a Mac (all 1500 refused before batching) but not
/// on a CI runner whose fsync is faster (2.5 ms per commit, 3.8 s serial).
const BURST_BUDGET_MULTIPLE: u32 = 2;

/// Fewest proposals in the burst, whatever the machine.
const BURST_MIN: usize = 1500;

/// Most proposals in the burst. A machine that commits faster than this many
/// fit in twice the budget fails the precondition loudly instead of spawning
/// an unbounded burst.
const BURST_MAX: usize = 20_000;

/// Proposals needed so that, committed one at a time at `per_commit` each,
/// the burst takes `BURST_BUDGET_MULTIPLE` times the 5 s budget.
fn burst_size(per_commit: Duration) -> usize {
    let target = Duration::from_secs(5) * BURST_BUDGET_MULTIPLE;
    let nanos = per_commit.as_nanos().max(1);
    let needed = target.as_nanos().div_ceil(nanos);
    usize::try_from(needed)
        .unwrap_or(usize::MAX)
        .clamp(BURST_MIN, BURST_MAX)
}

/// DDL committed one after another to measure what one commit costs on this
/// machine, so the burst test can show its burst is long enough to matter.
const SERIAL_SAMPLE: u32 = 20;

fn keyspace_named(name: &str) -> KeyspaceMetadata {
    KeyspaceMetadata {
        name: name.to_string(),
        ..keyspace()
    }
}

/// ferrosa-memory-private #287/#288: a leader with a working quorum that is
/// committing steadily must never refuse a DDL that is merely queued.
///
/// `DDL_AGREEMENT_TIMEOUT` exists to catch a leader that CANNOT commit (no
/// quorum; see the tests above). Measured as wall clock from the proposal, it
/// also refused DDL queued behind its siblings on a healthy leader: memory's CI
/// cluster (repro: scripts/repro/memory-ci-ddl, 96 concurrent DDL clients)
/// failed 722 of 2400 DDL with "DDL proposal not agreed ... alive=1" while the
/// leader applied ~13 DDL/s throughout.
///
/// The cause was openraft appending each client write on its own and waiting
/// for that append's fsync before taking the next, so N queued DDL cost N
/// serial fsyncs. The fork now appends every queued write under one fsync.
///
/// RED on openraft `cb4a01f6` (no batching): on a Mac, all 1500 proposals of a burst
/// that size failed with `DdlProposalNotAgreed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_committing_steadily_never_refuses_a_queued_ddl() {
    let cluster = TestCluster::with_voters(3).await;
    let leader_id = cluster.pin_leadership(Duration::from_secs(10)).await;
    let raft = cluster
        .raft_for_node_id(leader_id)
        .expect("leader raft handle present");

    // What one commit costs here when nothing is queued behind it.
    let serial_started = Instant::now();
    for i in 0..SERIAL_SAMPLE {
        let op = DdlOperation::CreateKeyspace(keyspace_named(&format!("serial_{i}")));
        execute_via_raft(&raft, &op)
            .await
            .unwrap_or_else(|e| panic!("serial DDL {i} on an idle leader failed: {e}"));
    }
    let per_commit = serial_started.elapsed() / SERIAL_SAMPLE;
    let burst = burst_size(per_commit);
    let serial_burst = per_commit * burst as u32;
    assert!(
        serial_burst > Duration::from_secs(5),
        "precondition: committed one at a time, the burst must outlast the 5 s budget, or \
         this test proves nothing about queued proposals; per commit {per_commit:?}, \
         {burst} serial commits {serial_burst:?}"
    );

    let started = Instant::now();
    let proposals: Vec<_> = (0..burst)
        .map(|i| {
            let raft = raft.clone();
            tokio::spawn(async move {
                let op = DdlOperation::CreateKeyspace(keyspace_named(&format!("burst_{i}")));
                execute_via_raft(&raft, &op).await
            })
        })
        .collect();
    let mut refused = Vec::new();
    for (i, proposal) in proposals.into_iter().enumerate() {
        let outcome = tokio::time::timeout(TEST_WINDOW * 2, proposal)
            .await
            .unwrap_or_else(|_| panic!("proposal {i} did not return within {:?}", TEST_WINDOW * 2))
            .expect("the proposal task must not panic");
        if let Err(e) = outcome {
            refused.push(format!("burst_{i}: {e}"));
        }
    }
    let elapsed = started.elapsed();

    assert!(
        refused.is_empty(),
        "{} of {burst} DDL were refused by a leader that committed throughout ({elapsed:?}; \
         one at a time they would take {serial_burst:?}); first: {:?}",
        refused.len(),
        refused.first()
    );
}

#[test]
fn the_burst_is_sized_to_outlast_the_budget_on_this_machine() {
    // CI's measured cost: 1500 would have taken only 3.8 s serially.
    let ci = Duration::from_micros(2_523);
    let n = burst_size(ci);
    assert!(ci * n as u32 >= Duration::from_secs(10), "n={n}");
    // A slow disk keeps the floor.
    assert_eq!(burst_size(Duration::from_millis(50)), BURST_MIN);
    // A very fast one is capped rather than unbounded.
    assert_eq!(burst_size(Duration::from_nanos(1)), BURST_MAX);
    assert_eq!(burst_size(Duration::ZERO), BURST_MAX);
}

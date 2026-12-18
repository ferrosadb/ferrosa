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

//! The two replies that carry a committed transaction's stored dependencies,
//! against nodes running v0.41.10 (t_243e5110).
//!
//! How a replica STORES those lists in memory is free to change; the bytes it
//! sends are not. During a rolling upgrade a v0.41.10 recovery coordinator
//! decodes this build's `AccordRecoverOK`, and this build decodes a v0.41.10
//! replica's.
//!
//! Fixtures: `tests/fixtures/accord_{recover_ok,late_accept_ok}_{1,3}dep_v0_41_10.bin`,
//! recorded from a build of the v0.41.10 release commit (ec5efe8b2) by running
//! [`replies`] there, through that build's own `AccordHandler`.
//!
//! Correctness: the dependency ORDER was never part of the format (v0.41.10
//! stores a `HashSet`, so it differs from run to run); everything else is
//! compared byte for byte, and the one-dependency replies, which have only one
//! order, are compared whole.
//! Last revised: 2026-12-17
//! Last changed: first version.

use std::collections::HashSet;
use std::sync::Arc;

use bytes::Bytes;
use ferrosa_cluster::accord::handlers::{AccordHandler, AccordState};
use ferrosa_cluster::accord::state_machine::AccordStateMachine;
use ferrosa_common::accord::{
    AcceptedBallot, BallotNumber, PromisedBallot, Timestamp, TxnId, TxnPhase, TxnState,
};
use ferrosa_net::message::Message;
use ferrosa_net::rpc::handler::RpcHandler;
use ferrosa_storage::accord::sync_writer::MockSyncWriter;

// --- driver (also compiled on the v0.41.10 tree to record the fixtures) ---

// Mirrors of the crate-private request frames in `accord/wire.rs`.
#[derive(serde::Serialize)]
struct Commit {
    txn_id: TxnId,
    t0: Timestamp,
    t: Timestamp,
    deps: Vec<TxnId>,
}
#[derive(serde::Serialize)]
struct Accept {
    txn_id: TxnId,
    t0: Timestamp,
    t: Timestamp,
    deps: Vec<TxnId>,
    ballot: BallotNumber,
}
#[derive(serde::Serialize)]
struct Recover {
    txn_id: TxnId,
    t0: Timestamp,
    ballot: BallotNumber,
}

fn stamp(time: u64) -> Timestamp {
    Timestamp {
        epoch: 3,
        time: 1_797_000_000_000_000_000 + time,
        seq: 5,
        node: 2,
    }
}

fn subject() -> TxnId {
    TxnId(stamp(1_000))
}

fn deps(count: u64) -> Vec<TxnId> {
    (1..=count).map(|i| TxnId(stamp(i * 10))).collect()
}

fn frame<T: serde::Serialize>(payload: &T) -> Bytes {
    Bytes::from(bincode::serialize(payload).expect("encode frame"))
}

/// Commit [`subject`] with `count` dependencies on a fresh replica, then ask for
/// the two replies that send the stored list back: `(RecoverOK, AcceptOK)`.
async fn replies(count: u64) -> (Vec<u8>, Vec<u8>) {
    let sm = AccordStateMachine::new(1, Arc::new(MockSyncWriter::new()));
    let state: AccordState = Arc::new(parking_lot::Mutex::new(sm));
    let handler = AccordHandler::new(state, 1);
    let peer = (
        uuid::Uuid::from_u128(2),
        "127.0.0.1:0".parse().expect("address"),
    );
    let (txn_id, t0, t) = (subject(), subject().0, stamp(2_000));
    let commit = Commit {
        txn_id,
        t0,
        t,
        deps: deps(count),
    };
    let reply = handler
        .handle(peer, Message::AccordCommit(frame(&commit)))
        .await;
    assert!(matches!(reply, Some(Message::AccordCommit(_))), "committed");

    let recover = Recover {
        txn_id,
        t0,
        ballot: BallotNumber(9),
    };
    let reply = handler
        .handle(peer, Message::AccordRecover(frame(&recover)))
        .await;
    let Some(Message::AccordRecoverOK(recovered)) = reply else {
        panic!("no RecoverOK");
    };

    // Arrives after the commit, so the replica answers from what it stored and
    // not from this frame's own (empty) list.
    let accept = Accept {
        txn_id,
        t0,
        t,
        deps: Vec::new(),
        ballot: BallotNumber(9),
    };
    let reply = handler
        .handle(peer, Message::AccordAccept(frame(&accept)))
        .await;
    let Some(Message::AccordAcceptOK(accepted)) = reply else {
        panic!("no AcceptOK");
    };
    (recovered.to_vec(), accepted.to_vec())
}

// --- end of driver ---

/// v0.41.10's `TxnState`, field for field: what an old node decodes into.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct OldTxnState {
    txn_id: TxnId,
    t0: Timestamp,
    t: Timestamp,
    t_max: Timestamp,
    deps: HashSet<TxnId>,
    phase: TxnPhase,
    max_ballot_seen: PromisedBallot,
    accepted_ballot: AcceptedBallot,
    result: Option<Vec<u8>>,
}

/// v0.41.10's `AcceptOkPayload`.
#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct OldAcceptOk {
    txn_id: TxnId,
    deps: Vec<TxnId>,
}

const RECOVER_1: &[u8] = include_bytes!("fixtures/accord_recover_ok_1dep_v0_41_10.bin");
const RECOVER_3: &[u8] = include_bytes!("fixtures/accord_recover_ok_3dep_v0_41_10.bin");
const ACCEPT_1: &[u8] = include_bytes!("fixtures/accord_late_accept_ok_1dep_v0_41_10.bin");
const ACCEPT_3: &[u8] = include_bytes!("fixtures/accord_late_accept_ok_3dep_v0_41_10.bin");

fn expected_old_state(count: u64) -> OldTxnState {
    OldTxnState {
        txn_id: subject(),
        t0: subject().0,
        t: stamp(2_000),
        t_max: stamp(2_000),
        deps: deps(count).into_iter().collect(),
        phase: TxnPhase::Committed,
        max_ballot_seen: PromisedBallot(BallotNumber(9)),
        accepted_ballot: AcceptedBallot::default(),
        result: None,
    }
}

/// Encoded size of one dependency: two `u64`, a `u32` and a `u64`.
const DEP_BYTES: usize = 28;

/// `frame` with the run of `count` encoded dependencies starting at `at` sorted.
fn with_sorted_deps(frame: &[u8], at: usize, count: usize) -> Vec<u8> {
    let end = at + count * DEP_BYTES;
    let mut runs: Vec<&[u8]> = frame[at..end].chunks(DEP_BYTES).collect();
    runs.sort_unstable();
    [&frame[..at], &runs.concat(), &frame[end..]].concat()
}

#[tokio::test]
async fn this_build_sends_the_bytes_v0_41_10_sent() {
    let (recover, accept) = replies(1).await;
    assert_eq!(recover, RECOVER_1, "RecoverOK with one dependency");
    assert_eq!(accept, ACCEPT_1, "late AcceptOK with one dependency");

    // The count sits just before the list: after the `Some` tag, the id and
    // three timestamps in RecoverOK, and after the id in AcceptOK.
    let (recover, accept) = replies(3).await;
    let recover_at = 1 + 4 * DEP_BYTES + 8;
    assert_eq!(
        with_sorted_deps(&recover, recover_at, 3),
        with_sorted_deps(RECOVER_3, recover_at, 3),
        "RecoverOK with three dependencies"
    );
    let accept_at = DEP_BYTES + 8;
    assert_eq!(
        with_sorted_deps(&accept, accept_at, 3),
        with_sorted_deps(ACCEPT_3, accept_at, 3),
        "late AcceptOK with three dependencies"
    );
}

#[tokio::test]
async fn a_v0_41_10_node_decodes_what_this_build_sends() {
    let (recover, accept) = replies(3).await;
    let state: Option<OldTxnState> = bincode::deserialize(&recover).expect("old RecoverOK decode");
    assert_eq!(state, Some(expected_old_state(3)));
    let ok: OldAcceptOk = bincode::deserialize(&accept).expect("old AcceptOK decode");
    assert_eq!(ok.txn_id, subject());
    assert_eq!(
        ok.deps.into_iter().collect::<HashSet<_>>(),
        deps(3).into_iter().collect::<HashSet<_>>()
    );
}

#[test]
fn this_build_decodes_what_a_v0_41_10_node_sends() {
    let state: Option<TxnState> = bincode::deserialize(RECOVER_3).expect("RecoverOK decode");
    let state = state.expect("the old node held the transaction");
    assert!(state.deadline.is_none());
    let want = expected_old_state(3);
    assert_eq!(
        (state.txn_id, state.t0, state.t),
        (want.txn_id, want.t0, want.t)
    );
    assert_eq!(
        (state.t_max, state.phase, state.result),
        (want.t_max, want.phase, want.result)
    );
    assert_eq!(state.max_ballot_seen, want.max_ballot_seen);
    assert_eq!(state.accepted_ballot, want.accepted_ballot);
    assert_eq!(
        state.deps.iter().copied().collect::<HashSet<_>>(),
        want.deps
    );
}

#[test]
fn a_deadline_cannot_be_silently_lost_by_an_old_recovery_coordinator() {
    let mut state = bincode::deserialize::<Option<TxnState>>(RECOVER_3)
        .unwrap()
        .unwrap();
    let deadline = ferrosa_common::accord::WriteDeadline::from_epoch_ms(1000).unwrap();
    state.deadline = Some(deadline);
    state.result = Some(vec![1, 2, 3]);
    let bytes = bincode::serialize(&Some(&state)).unwrap();
    assert!(bincode::deserialize::<Option<OldTxnState>>(&bytes).is_err());
    let decoded = bincode::deserialize::<Option<TxnState>>(&bytes)
        .unwrap()
        .unwrap();
    assert_eq!(decoded.deadline, Some(deadline));
    assert_eq!(decoded.phase, state.phase);
    assert_eq!(decoded.result, state.result);
    assert!(bincode::deserialize::<Option<TxnState>>(&bytes[..bytes.len() - 1]).is_err());
}

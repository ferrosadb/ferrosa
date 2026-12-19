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

//! How long a DDL waits, and for whom (t_3c5eef9f, CL-120).
//!
//! A DDL has no time limit. Each wait on its path ends on an event:
//!
//! - **The proposal.** Once the change is in the leader's log, the leader waits
//!   until it has applied it, or until fewer voters than a majority are
//!   reachable. openraft's `client_write` answers when the entry applies, and
//!   when a new leader truncates it (`ForwardToLeader`: never committed). A
//!   leader that stays connected therefore always gets a definite answer, also
//!   across a leadership change. A leader that loses its majority does not: it
//!   answers [`crate::error::ClusterErrorKind::DdlOutcomeUnknown`], because the
//!   entry may still commit once the voters return. Before proposing, a leader
//!   that cannot reach a majority refuses with
//!   [`crate::error::ClusterErrorKind::DdlProposalNotAgreed`]: nothing entered
//!   the log, so "not committed, retry" is true.
//! - **The voters.** A committed DDL is stored on a majority and applied by the
//!   leader. The other voters apply it a little later, and a client told "done"
//!   in between could read through one that does not know the new table yet
//!   (42P01). So the node answering the client asks every other voter, which
//!   replies once its own state machine has applied the entry. The wait for one
//!   voter ends when it has applied the entry, when it is lost (suspected,
//!   disconnected or removed: [`ferrosa_net::peer::PeerManager::is_reachable`]),
//!   or at once for a voter on an older build, which cannot be asked. The last
//!   two are logged as "not confirmed"; nothing counts them as applied. A voter
//!   that is connected and has not applied the entry is waited for
//!   ([`CONNECTED_VOTER_POLICY`], the one place that rule lives).
//!
//! Nothing here holds a lock across a wait, so DDLs never wait for each other:
//! each may wait for the same stuck voter, independently. A client that goes
//! away drops its future, which drops every request and subscription it made.
//!
//! Wire: `SchemaAppliedRequest` (index, then round in milliseconds) and
//! `SchemaAppliedResponse` (the applied index), big-endian `u64`s. Sent only to
//! a peer that advertised `CAP_SCHEMA_APPLIED`. A voter answers when it has
//! applied the index or at the end of the round, whichever is first; the round
//! keeps a request inside its lane's deadline and decides nothing: the asker
//! asks again.

use std::collections::HashMap;
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_net::rpc::error_reply::RemoteFailureKind;
use ferrosa_net::rpc::handler::{HandlerOutcome, PeerId, RpcHandler};
use tokio::sync::watch;
use uuid::Uuid;

use super::handlers::{unexpected_message, LazyRaft};
use super::FerrosRaft;

/// Longest a voter holds a request before it answers, whatever the request
/// asks for. Below the Data lane's 10 s deadline.
const MAX_ROUND: Duration = Duration::from_secs(5);

/// The round a leader asks for.
const ROUND: Duration = Duration::from_secs(2);

/// What to do about a voter that is connected and has not applied a committed
/// DDL. Ben's decision (Q1, t_3c5eef9f): wait. This is the only place the rule
/// is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectedVoterPolicy {
    /// Keep asking until it applies the change or is lost.
    Wait,
}

/// The rule in force; see [`ConnectedVoterPolicy`].
pub const CONNECTED_VOTER_POLICY: ConnectedVoterPolicy = ConnectedVoterPolicy::Wait;

fn encode_request(index: u64, round: Duration) -> Bytes {
    let round_ms = u64::try_from(round.as_millis()).unwrap_or(u64::MAX);
    let mut body = Vec::with_capacity(16);
    body.extend_from_slice(&index.to_be_bytes());
    body.extend_from_slice(&round_ms.to_be_bytes());
    Bytes::from(body)
}

fn decode_request(body: &[u8]) -> Result<(u64, Duration), String> {
    let words: [u8; 16] = body
        .try_into()
        .map_err(|_| format!("a schema-applied request has 16 bytes, got {}", body.len()))?;
    let (index, round) = words.split_at(8);
    let word = |b: &[u8]| b.iter().fold(0u64, |n, byte| (n << 8) | u64::from(*byte));
    Ok((
        word(index),
        Duration::from_millis(word(round)).min(MAX_ROUND),
    ))
}

fn decode_response(message: Message) -> Result<u64, String> {
    let Message::SchemaAppliedResponse(body) = message else {
        return Err(format!(
            "expected SchemaAppliedResponse, got {:?}",
            message.msg_type()
        ));
    };
    let word: [u8; 8] = body
        .as_ref()
        .try_into()
        .map_err(|_| format!("a schema-applied response has 8 bytes, got {}", body.len()))?;
    Ok(u64::from_be_bytes(word))
}

/// One answer to "have you applied this index?".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Round {
    Applied,
    /// Not yet, at the end of the round: ask again.
    NotYet {
        applied: u64,
    },
    /// An older build, which cannot be asked.
    Older,
    /// The request failed. Asked again at the next liveness event.
    Failed(String),
}

/// What woke a waiter.
pub struct VoterEvents {
    liveness: watch::Receiver<u64>,
    rounds: Option<watch::Receiver<u64>>,
}

impl VoterEvents {
    /// `liveness` changes when a voter becomes reachable or is lost. `rounds`,
    /// when given, changes once per failure-detector round, and wakes a waiter
    /// whose last request failed without a liveness change.
    pub fn new(liveness: watch::Receiver<u64>, rounds: Option<watch::Receiver<u64>>) -> Self {
        Self { liveness, rounds }
    }

    /// The next liveness change. `false` once nothing can announce one again
    /// (the node is shutting down).
    async fn liveness_changed(&mut self) -> bool {
        self.liveness.changed().await.is_ok()
    }

    /// The next liveness change or failure-detector round.
    async fn liveness_changed_or_next_round(&mut self) -> bool {
        match &mut self.rounds {
            Some(rounds) => tokio::select! {
                changed = self.liveness.changed() => changed.is_ok(),
                round = rounds.changed() => round.is_ok(),
            },
            None => self.liveness.changed().await.is_ok(),
        }
    }
}

/// The other voters, as one node sees them.
#[async_trait]
pub trait DdlVoters: Send + Sync {
    /// Subscribe BEFORE reading [`Self::reachable`], so that a change in
    /// between is not missed.
    fn subscribe(&self) -> VoterEvents;
    /// Connected and not suspected.
    async fn reachable(&self, node_id: u64) -> bool;
    /// Ask once whether `node_id` has applied `index`.
    async fn ask(&self, node_id: u64, index: u64) -> Round;
}

/// The voters behind this node's [`PeerManager`].
pub(crate) struct PeerVoters<'a> {
    pub(crate) peers: &'a PeerManager,
    pub(crate) node_map: &'a RwLock<HashMap<u64, Uuid>>,
}

impl PeerVoters<'_> {
    /// Catch up to a point the current leader has applied before reopening
    /// a recovered node. A log tail may contain uncommitted entries, so use
    /// the leader's applied index instead of waiting for the local log end.
    pub(crate) async fn await_rejoin(&self, raft: &FerrosRaft) -> bool {
        let mut changes = raft.metrics();
        loop {
            let (leader, term, own) = {
                let m = changes.borrow_and_update();
                (m.current_leader, m.current_term, m.id)
            };
            if let Some(leader) = leader {
                if leader == own {
                    return true;
                }
                if let Some(host) = self.host(leader) {
                    if let Some(caps) = self.peers.peer_capabilities(host).await {
                        if caps & ferrosa_net::handshake::CAP_SCHEMA_APPLIED == 0 {
                            tracing::warn!(
                                leader,
                                "older leader cannot report the applied schema index"
                            );
                            return true;
                        }
                        let request = Message::SchemaAppliedRequest(encode_request(0, ROUND));
                        if let Ok(message) = self.peers.send(host, request, Lane::Data).await {
                            if let Ok(index) = decode_response(message) {
                                if raft
                                    .wait(Some(MAX_ROUND))
                                    .applied_index_at_least(Some(index), "rejoin schema")
                                    .await
                                    .is_ok()
                                {
                                    let m = changes.borrow();
                                    if m.current_term == term && m.current_leader == Some(leader) {
                                        return true;
                                    }
                                }
                            }
                        }
                    }
                }
            }
            // A peer may reconnect without a change of leader.
            tokio::select! {
                result=changes.changed()=>if result.is_err(){return false;},
                ()=tokio::time::sleep(ROUND)=>{}
            }
        }
    }

    fn host(&self, node_id: u64) -> Option<Uuid> {
        self.node_map
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&node_id)
            .copied()
    }
}

#[async_trait]
impl DdlVoters for PeerVoters<'_> {
    fn subscribe(&self) -> VoterEvents {
        VoterEvents::new(
            self.peers.liveness_changes(),
            Some(self.peers.heartbeat_rounds()),
        )
    }

    async fn reachable(&self, node_id: u64) -> bool {
        match self.host(node_id) {
            Some(host) => self.peers.is_reachable(host).await,
            None => false,
        }
    }

    async fn ask(&self, node_id: u64, index: u64) -> Round {
        let Some(host) = self.host(node_id) else {
            return Round::Failed("its host id is not known".to_string());
        };
        match self.peers.peer_capabilities(host).await {
            None => return Round::Failed("not connected".to_string()),
            Some(caps) if caps & ferrosa_net::handshake::CAP_SCHEMA_APPLIED == 0 => {
                return Round::Older
            }
            Some(_) => {}
        }
        let request = Message::SchemaAppliedRequest(encode_request(index, ROUND));
        match self.peers.send(host, request, Lane::Data).await {
            Err(e) => Round::Failed(e.to_string()),
            Ok(message) => match decode_response(message) {
                Ok(applied) if applied >= index => Round::Applied,
                Ok(applied) => Round::NotYet { applied },
                Err(reason) => Round::Failed(reason),
            },
        }
    }
}

/// Voter ids in `raft`'s membership, and this node's own id.
fn voter_ids(raft: &FerrosRaft) -> (Vec<u64>, u64) {
    let metrics = raft.metrics();
    let metrics = metrics.borrow();
    let ids = metrics.membership_config.membership().voter_ids().collect();
    (ids, metrics.id)
}

/// Voters a commit needs, and how many are reachable now, this node included.
async fn reachable_majority(voters: &dyn DdlVoters, raft: &FerrosRaft) -> (usize, usize) {
    let (ids, me) = voter_ids(raft);
    let mut reachable = 0;
    for id in &ids {
        if *id == me || voters.reachable(*id).await {
            reachable += 1;
        }
    }
    (ids.len() / 2 + 1, reachable)
}

/// `Some((required, reachable))` when fewer voters than a majority are
/// reachable now.
pub(crate) async fn majority_unreachable(
    voters: &dyn DdlVoters,
    raft: &FerrosRaft,
) -> Option<(usize, usize)> {
    let (required, reachable) = reachable_majority(voters, raft).await;
    (reachable < required).then_some((required, reachable))
}

/// Resolves when fewer voters than a majority are reachable, saying why.
pub(crate) async fn majority_lost(voters: &dyn DdlVoters, raft: &FerrosRaft) -> String {
    loop {
        let mut events = voters.subscribe();
        if let Some((required, reachable)) = majority_unreachable(voters, raft).await {
            return format!(
                "only {reachable} of the {required} voters a commit needs are reachable"
            );
        }
        if !events.liveness_changed().await {
            return "this node is shutting down".to_string();
        }
    }
}

/// How the wait for one voter ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VoterOutcome {
    Applied,
    /// On an older build: not confirmed.
    Older,
    /// Lost before it confirmed: not confirmed.
    Lost(String),
}

/// Wait until `node_id` has applied `index`, or is lost, or turns out to be on
/// an older build.
pub async fn wait_for_voter(voters: &dyn DdlVoters, node_id: u64, index: u64) -> VoterOutcome {
    let mut last_failure: Option<String> = None;
    loop {
        let mut events = voters.subscribe();
        if !voters.reachable(node_id).await {
            return VoterOutcome::Lost(
                last_failure.unwrap_or_else(|| "not connected, or suspected".to_string()),
            );
        }
        let round = tokio::select! {
            round = voters.ask(node_id, index) => round,
            // Asked again once the peer's state is re-read above.
            alive = events.liveness_changed() => {
                if !alive {
                    return VoterOutcome::Lost("this node is shutting down".to_string());
                }
                continue;
            }
        };
        match round {
            Round::Applied => return VoterOutcome::Applied,
            Round::Older => return VoterOutcome::Older,
            Round::NotYet { applied } => match CONNECTED_VOTER_POLICY {
                ConnectedVoterPolicy::Wait => {
                    tracing::debug!(node_id, index, applied, "ddl: voter has not applied it yet");
                }
            },
            Round::Failed(reason) => {
                // Edges only: the first failure of a run, not each one.
                if last_failure.as_deref() != Some(reason.as_str()) {
                    tracing::warn!(node_id, index, %reason, "ddl: could not ask a voter; asking again");
                }
                last_failure = Some(reason);
                if !events.liveness_changed_or_next_round().await {
                    return VoterOutcome::Lost("this node is shutting down".to_string());
                }
            }
        }
    }
}

/// Wait until every other voter has applied `index`, or is lost, or runs an
/// older build. Logs each voter that did not confirm.
pub async fn confirm_applied(voters: &dyn DdlVoters, raft: &FerrosRaft, index: u64) {
    let (ids, me) = voter_ids(raft);
    let others: Vec<u64> = ids.into_iter().filter(|id| *id != me).collect();
    if others.is_empty() {
        return;
    }
    // A follower learns that the entry is committed from the leader's next
    // message. On the leader, send one now instead of at the next heartbeat.
    if raft.metrics().borrow().current_leader == Some(me) {
        if let Err(e) = raft.trigger().heartbeat().await {
            tracing::warn!(index, error = %e, "ddl: could not send the commit to the voters early");
        }
    }
    let outcomes =
        futures::future::join_all(others.iter().map(|id| wait_for_voter(voters, *id, index))).await;
    for (node_id, outcome) in others.iter().zip(outcomes) {
        match outcome {
            VoterOutcome::Applied => {}
            VoterOutcome::Older => tracing::info!(
                node_id,
                index,
                "ddl: not confirmed: this voter runs an older build and cannot be asked \
                 whether it applied the change; a read through it may briefly use the old schema"
            ),
            VoterOutcome::Lost(reason) => tracing::warn!(
                node_id,
                index,
                %reason,
                "ddl: not confirmed: this voter was lost before it confirmed that it applied \
                 the change; it applies it when it returns"
            ),
        }
    }
}

/// Transactional CREATE requires confirmation from every member of this
/// Raft group, including learners. Ordinary DDL keeps its quorum policy.
/// A configuration change invalidates the set of acknowledgements.
pub async fn confirm_all_members(
    voters: &dyn DdlVoters,
    raft: &FerrosRaft,
    index: u64,
) -> Result<(), String> {
    let metrics = raft.metrics();
    let (configuration, me) = {
        let state = metrics.borrow();
        (state.membership_config.clone(), state.id)
    };
    if index == 0 || !configuration.membership().nodes().any(|(id, _)| *id == me) {
        return Err("no confirmed local Raft membership or schema index".into());
    }
    let peers = configuration
        .membership()
        .nodes()
        .map(|(id, _)| *id)
        .filter(|id| *id != me);
    let remote = futures::future::try_join_all(peers.map(|id| async move {
        match wait_for_voter(voters, id, index).await {
            VoterOutcome::Applied => Ok(()),
            other => Err(format!(
                "member {id} did not confirm schema index {index}: {other:?}"
            )),
        }
    }));
    let local = async {
        wait_for_own_apply(raft, index)
            .await
            .then_some(())
            .ok_or_else(|| format!("local apply stopped before schema index {index}"))
    };
    tokio::try_join!(local, remote)?;
    if configuration != metrics.borrow().membership_config {
        return Err("Raft membership changed during schema confirmation".into());
    }
    Ok(())
}

/// Wait until THIS node has applied `index`. Registers on the metrics channel
/// before reading it, so an apply in between is not missed.
pub async fn wait_for_own_apply(raft: &FerrosRaft, index: u64) -> bool {
    let mut metrics = raft.metrics();
    loop {
        let applied = metrics
            .borrow_and_update()
            .last_applied
            .map_or(0, |log_id| log_id.index);
        if applied >= index {
            return true;
        }
        if metrics.changed().await.is_err() {
            return false;
        }
    }
}

/// Serves `SchemaAppliedRequest`.
pub struct SchemaAppliedHandler {
    raft: LazyRaft,
}

impl SchemaAppliedHandler {
    pub fn new(raft: LazyRaft) -> Self {
        Self { raft }
    }

    /// This node's applied index, once it reaches the one asked for or the
    /// round ends.
    async fn answer(&self, body: &[u8]) -> Result<u64, String> {
        let (index, round) = decode_request(body)?;
        let raft = self
            .raft
            .current()
            .ok_or("Raft is not running on this node")?;
        // Not reaching the index within the round is an ordinary answer: the
        // asker asks again.
        let reached = raft
            .wait(Some(round))
            .applied_index_at_least(Some(index), "schema applied")
            .await
            .is_ok();
        tracing::debug!(index, reached, "ddl: answered a schema-applied request");
        let applied = raft.metrics().borrow().last_applied;
        Ok(applied.map_or(0, |log_id| log_id.index))
    }
}

#[async_trait]
impl RpcHandler for SchemaAppliedHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        let body = match msg {
            Message::SchemaAppliedRequest(body) => body,
            other => return unexpected_message("SchemaAppliedHandler", &other),
        };
        match self.answer(&body).await {
            Ok(applied) => HandlerOutcome::Reply(Message::SchemaAppliedResponse(
                Bytes::copy_from_slice(&applied.to_be_bytes()),
            )),
            Err(reason) => HandlerOutcome::fail(RemoteFailureKind::HandlerFailed, reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_round_trips_and_its_round_is_capped() {
        let body = encode_request(0x0102_0304_0506_0708, Duration::from_millis(250));
        assert_eq!(
            body.as_ref(),
            [1, 2, 3, 4, 5, 6, 7, 8, 0, 0, 0, 0, 0, 0, 0, 250],
            "the body is a shipped layout"
        );
        assert_eq!(
            decode_request(&body),
            Ok((0x0102_0304_0506_0708, Duration::from_millis(250)))
        );
        let long = encode_request(1, Duration::from_secs(3600));
        assert_eq!(decode_request(&long), Ok((1, MAX_ROUND)));
    }

    #[test]
    fn a_body_of_the_wrong_length_is_refused() {
        assert!(decode_request(&[0; 15]).is_err());
        assert!(decode_request(&[0; 17]).is_err());
        let short = Message::SchemaAppliedResponse(Bytes::from_static(&[0; 7]));
        assert!(decode_response(short).is_err());
    }

    #[test]
    fn a_round_fits_inside_the_data_lane_deadline() {
        assert!(ROUND <= MAX_ROUND);
        assert!(MAX_ROUND < Lane::Data.timeout());
    }
}

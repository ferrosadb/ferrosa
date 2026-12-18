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

//! What a peer tells a node that is trying to join, and what the node does
//! with the answer.
//!
//! # Why this exists
//!
//! A joining node used to decide its own shape from local information: its
//! peer count and its own remembered mode. Both can be wrong or absent. A node
//! reimaged clean has no memory at all, and a node whose marker file was lost
//! looks identical to a brand new one. It would then form a pair while the
//! cluster still counted it as a member and kept replicating to it -- which is
//! what node1 did on 2026-08-20.
//!
//! The authority is the CLUSTER, not the node. Raft membership says who is a
//! member; the joining node asks and is told. Local state is a cache, and the
//! protocol must be correct when that cache is empty.
//!
//! # The rules, as specified
//!
//! - A peer answers only if it can see a committed quorum. A partitioned
//!   minority stays silent rather than risk a stale answer.
//! - Removal is recorded, so a decommissioned node is told it was
//!   decommissioned rather than merely being unknown.
//! - A returning member does not bind CQL until it holds the data for the
//!   tokens it owns.
//! - Catch-up is by Raft log where the log still reaches; a full token stream
//!   only when the log was purged past the node's position.

use serde::{Deserialize, Serialize};

/// What a peer replies when asked "am I a member of this cluster?".
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MembershipAnswer {
    /// The answering peer cannot see a committed quorum, so it does not know.
    ///
    /// Distinct from every other answer: it is the absence of one. A joiner
    /// must wait and ask again rather than treat it as "not a member", because
    /// a partitioned minority reporting "you are not a member" is exactly how a
    /// live member gets talked into forming a pair.
    NoQuorum,
    /// Committed membership has never contained this node.
    NotAMember,
    /// This node was removed deliberately.
    Decommissioned {
        /// Unix seconds, for the operator reading the refusal.
        at: u64,
        by: String,
    },
    /// This node is in committed membership and must rejoin.
    ///
    /// Carries no token assignment, deliberately. Ownership is decided by
    /// `AssignTokens` over Raft and nowhere else; putting it here too would
    /// create a second source of truth for which node serves which keys, and
    /// the two could disagree -- the same shape as the two DeploymentMode
    /// copies this branch removed. The answer says the node must rejoin and
    /// whether a replay can carry it; Raft says what it then owns.
    Member {
        /// Whether the cluster currently has quorum WITHOUT this node.
        cluster_degraded: bool,
        /// The oldest log index the cluster can still replay to this node.
        /// `None` when the log has not been purged at all.
        earliest_available_log_index: Option<u64>,
    },
}

/// How a returning member gets current before it serves anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatchUp {
    /// The cluster's log still reaches this node's position; ordinary Raft
    /// replication will carry it forward. Seconds, not minutes.
    RaftLog,
    /// The log was purged past this node's position, so there is no path from
    /// where it is to where the cluster is. A full stream is required.
    ///
    /// Which tokens is not stated here and cannot be: the node learns that from
    /// `AssignTokens` over Raft after it rejoins. The order is deliberate --
    /// rejoin, be told what you own, stream that, then serve.
    StreamOwnedTokens,
}

/// What the joining node does with the answer it got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JoinAction {
    /// Ask again. The peer could not answer authoritatively.
    WaitAndRetry,
    /// No membership anywhere: this is a new node.
    FormStandalone,
    /// Removed deliberately. Do not rejoin, and say why.
    RefuseDecommissioned { at: u64, by: String },
    /// Rejoin. Reform Raft, learn what this node owns, get current, then serve.
    Rejoin { catch_up: CatchUp },
}

impl JoinAction {
    /// May the node accept CQL connections in this state?
    ///
    /// Only `FormStandalone` and a completed rejoin may. A node that is
    /// waiting, refusing, or catching up must not BIND the port at all --
    /// a refused TCP connection is something every driver already treats as
    /// "try another node", with no new client code path, and it cannot be
    /// mistaken for an empty result the way a served query can.
    #[must_use]
    pub fn may_serve_queries(&self) -> bool {
        matches!(self, Self::FormStandalone)
    }
}

/// What the answering peer knows when a node asks about its membership.
///
/// Deliberately plain data. The peer side is where a wrong answer does the
/// most damage -- it is authoritative for another node's identity -- so the
/// decision is separated from the Raft handles that produce these facts, and
/// tested without them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerKnowledge {
    /// Can this peer currently see a committed quorum?
    pub has_quorum: bool,
    /// Is the asking node in committed Raft membership?
    pub in_committed_membership: bool,
    /// A recorded decommission for the asking node, if there is one.
    pub decommissioned: Option<(u64, String)>,
    /// Does the cluster have quorum WITHOUT the asking node?
    pub quorum_without_asker: bool,
    /// Oldest log index still replayable, if the log has been purged.
    pub earliest_available_log_index: Option<u64>,
}

/// Answer a membership question, from one peer's knowledge.
///
/// Quorum is checked FIRST and unconditionally. A peer that cannot see a
/// committed quorum knows nothing it may assert about another node, including
/// that the node is unknown to it -- a partitioned minority has every reason to
/// believe a member it cannot reach is not a member.
///
/// The decommission record is checked BEFORE membership, because removal is the
/// stronger statement. A node can be absent from current membership precisely
/// because it was removed, and reporting that as "never seen" loses the reason
/// and invites it to rejoin as a new node carrying data it no longer owns.
#[must_use]
pub fn answer_membership(knowledge: &PeerKnowledge) -> MembershipAnswer {
    if !knowledge.has_quorum {
        return MembershipAnswer::NoQuorum;
    }
    if let Some((at, by)) = &knowledge.decommissioned {
        return MembershipAnswer::Decommissioned {
            at: *at,
            by: by.clone(),
        };
    }
    if !knowledge.in_committed_membership {
        return MembershipAnswer::NotAMember;
    }
    MembershipAnswer::Member {
        // Degraded from the ASKER's point of view: the cluster is missing it.
        cluster_degraded: !knowledge.quorum_without_asker,
        earliest_available_log_index: knowledge.earliest_available_log_index,
    }
}

/// Decide what to do with a peer's answer.
///
/// `local_last_log_index` is where this node's Raft log stops. It decides
/// between log catch-up and a full stream: if the cluster has purged past that
/// point there is no route from here to there.
#[must_use]
pub fn plan_join(answer: &MembershipAnswer, local_last_log_index: Option<u64>) -> JoinAction {
    match answer {
        MembershipAnswer::NoQuorum => JoinAction::WaitAndRetry,
        MembershipAnswer::NotAMember => JoinAction::FormStandalone,
        MembershipAnswer::Decommissioned { at, by } => JoinAction::RefuseDecommissioned {
            at: *at,
            by: by.clone(),
        },
        MembershipAnswer::Member {
            earliest_available_log_index,
            ..
        } => {
            let catch_up = match (local_last_log_index, earliest_available_log_index) {
                // The cluster purged past where this node stopped, so no
                // sequence of log entries connects them.
                (Some(local), Some(earliest)) if local + 1 < *earliest => {
                    CatchUp::StreamOwnedTokens
                }
                // A member with no log at all -- reimaged clean -- cannot be
                // caught up by replay either.
                (None, _) => CatchUp::StreamOwnedTokens,
                _ => CatchUp::RaftLog,
            };
            JoinAction::Rejoin { catch_up }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(earliest: Option<u64>) -> MembershipAnswer {
        MembershipAnswer::Member {
            cluster_degraded: true,
            earliest_available_log_index: earliest,
        }
    }

    fn knows(has_quorum: bool) -> PeerKnowledge {
        PeerKnowledge {
            has_quorum,
            in_committed_membership: true,
            decommissioned: None,
            quorum_without_asker: false,
            earliest_available_log_index: Some(900),
        }
    }

    /// The join answer must NOT carry token ownership.
    ///
    /// The node gets its tokens FROM THE CLUSTER -- but from `AssignTokens`
    /// over Raft, which is the one authority for who serves which keys, not
    /// from the join handshake. Carrying them in both places would create two
    /// sources of truth that can disagree, the shape of defect this branch
    /// already removed once by deleting the duplicate DeploymentMode.
    ///
    /// The sequence is: rejoin, be told what you own, stream that, then serve.
    /// This pins the first half -- the answer says only whether a replay can
    /// carry the node, never what it will own.
    ///
    /// Enforced structurally: `MembershipAnswer::Member` has no token field, so
    /// adding one back breaks this construction at compile time rather than
    /// slipping through as an unused extra.
    #[test]
    fn the_membership_answer_never_states_token_ownership() {
        let answer = MembershipAnswer::Member {
            cluster_degraded: true,
            earliest_available_log_index: Some(900),
        };
        assert_eq!(
            plan_join(&answer, None),
            JoinAction::Rejoin {
                catch_up: CatchUp::StreamOwnedTokens
            },
            "the decision is WHETHER to stream; Raft supplies what"
        );
    }

    /// A node told to stream still must not serve, because at that moment it
    /// does not even know what it owns yet.
    #[test]
    fn a_node_awaiting_its_token_assignment_cannot_serve() {
        let action = plan_join(&member(None), None);
        assert_eq!(
            action,
            JoinAction::Rejoin {
                catch_up: CatchUp::StreamOwnedTokens
            }
        );
        assert!(
            !action.may_serve_queries(),
            "it has not been told what it owns, so any answer would be about keys \
it may not hold"
        );
    }

    /// A peer that cannot see a quorum says so, whatever else it believes.
    ///
    /// Checked FIRST and unconditionally. A partitioned minority has every
    /// reason to believe a member it cannot reach is not a member -- its
    /// membership view may be stale, its peer list short. It knows nothing it
    /// may assert about another node's identity, including that the node is
    /// unknown.
    #[test]
    fn a_peer_without_quorum_asserts_nothing() {
        let mut knowledge = knows(false);
        knowledge.in_committed_membership = false;
        assert_eq!(answer_membership(&knowledge), MembershipAnswer::NoQuorum);

        knowledge.in_committed_membership = true;
        knowledge.decommissioned = Some((1, "op".into()));
        assert_eq!(
            answer_membership(&knowledge),
            MembershipAnswer::NoQuorum,
            "not even a decommission record may be asserted without quorum"
        );
    }

    /// Removal outranks absence from membership.
    ///
    /// A removed node is ALSO absent from current membership -- that is what
    /// removal does. Checking membership first would report it as "never seen",
    /// losing the reason and inviting it to rejoin as a new node while holding
    /// data it no longer owns.
    #[test]
    fn a_decommission_is_reported_even_though_the_node_is_also_absent() {
        let mut knowledge = knows(true);
        knowledge.in_committed_membership = false;
        knowledge.decommissioned = Some((1_787_000_000, "bkearns".into()));
        assert_eq!(
            answer_membership(&knowledge),
            MembershipAnswer::Decommissioned {
                at: 1_787_000_000,
                by: "bkearns".into()
            },
            "removal is the stronger statement and must survive the node's absence"
        );
    }

    /// A node the cluster has never seen is told so, and forms standalone.
    #[test]
    fn an_unknown_node_is_told_it_is_not_a_member() {
        let mut knowledge = knows(true);
        knowledge.in_committed_membership = false;
        assert_eq!(answer_membership(&knowledge), MembershipAnswer::NotAMember);
        assert_eq!(
            plan_join(&answer_membership(&knowledge), None),
            JoinAction::FormStandalone
        );
    }

    /// "Degraded" is from the ASKER's point of view: the cluster is missing it.
    #[test]
    fn degraded_means_the_cluster_lacks_quorum_without_the_asker() {
        let mut knowledge = knows(true);
        knowledge.quorum_without_asker = false;
        assert!(matches!(
            answer_membership(&knowledge),
            MembershipAnswer::Member {
                cluster_degraded: true,
                ..
            }
        ));

        knowledge.quorum_without_asker = true;
        assert!(matches!(
            answer_membership(&knowledge),
            MembershipAnswer::Member {
                cluster_degraded: false,
                ..
            }
        ));
    }

    /// End to end: the peer answers, the joiner acts, and the result is a
    /// rejoin that streams and does not serve. The node1 case, with the
    /// authority in the right place.
    #[test]
    fn a_clean_member_asking_a_healthy_peer_rejoins_without_serving() {
        let knowledge = knows(true);
        let action = plan_join(&answer_membership(&knowledge), None);
        assert_eq!(
            action,
            JoinAction::Rejoin {
                catch_up: CatchUp::StreamOwnedTokens
            }
        );
        assert!(!action.may_serve_queries());
    }

    /// The case that started this: a node reimaged clean, with no local memory
    /// of ever having been a member.
    ///
    /// A marker file cannot help here -- there is no marker, because there is
    /// no disk. The peer is the only thing that knows, and it says so. Without
    /// this the node counts one peer, calls itself a pair, and serves an empty
    /// dataset for tokens the cluster believes it owns.
    #[test]
    fn a_clean_node_the_cluster_still_owns_rejoins_and_streams() {
        let action = plan_join(&member(Some(900)), None);
        assert_eq!(
            action,
            JoinAction::Rejoin {
                catch_up: CatchUp::StreamOwnedTokens
            },
            "no local log means no replay is possible; a full stream is required"
        );
        assert!(
            !action.may_serve_queries(),
            "and it must not serve until it holds that data"
        );
    }

    /// A node only briefly down catches up through the log.
    #[test]
    fn a_briefly_absent_member_catches_up_through_the_raft_log() {
        let action = plan_join(&member(Some(900)), Some(1200));
        assert_eq!(
            action,
            JoinAction::Rejoin {
                catch_up: CatchUp::RaftLog
            },
            "the log still reaches this node, so replication is enough"
        );
        assert!(!action.may_serve_queries(), "still not until it is current");
    }

    /// Purged past the node's position: no sequence of entries connects them.
    #[test]
    fn a_member_behind_the_purge_point_must_stream() {
        let action = plan_join(&member(Some(900)), Some(100));
        assert_eq!(
            action,
            JoinAction::Rejoin {
                catch_up: CatchUp::StreamOwnedTokens
            }
        );
    }

    /// Exactly at the boundary is still replayable. An off-by-one here streams
    /// gigabytes for a node that needed one entry.
    #[test]
    fn the_purge_boundary_is_inclusive() {
        assert_eq!(
            plan_join(&member(Some(900)), Some(899)),
            JoinAction::Rejoin {
                catch_up: CatchUp::RaftLog
            }
        );
        assert_eq!(
            plan_join(&member(Some(900)), Some(898)),
            JoinAction::Rejoin {
                catch_up: CatchUp::StreamOwnedTokens
            }
        );
    }

    /// A peer without quorum must not be believed, in either direction.
    ///
    /// This is the answer that prevents the whole failure: a partitioned
    /// minority saying "you are not a member" is precisely how a live member
    /// gets talked into forming a pair. Waiting is correct even though it looks
    /// like being stuck -- stuck is visible, wrong is not.
    #[test]
    fn a_peer_without_quorum_is_never_treated_as_an_answer() {
        let action = plan_join(&MembershipAnswer::NoQuorum, Some(1200));
        assert_eq!(action, JoinAction::WaitAndRetry);
        assert!(!action.may_serve_queries());
        assert_ne!(
            action,
            JoinAction::FormStandalone,
            "'I cannot tell you' must never collapse into 'you are not a member'"
        );
    }

    /// A decommissioned node is refused, and told why.
    #[test]
    fn a_decommissioned_node_refuses_to_rejoin_and_says_why() {
        let action = plan_join(
            &MembershipAnswer::Decommissioned {
                at: 1_787_000_000,
                by: "bkearns".into(),
            },
            Some(1200),
        );
        assert_eq!(
            action,
            JoinAction::RefuseDecommissioned {
                at: 1_787_000_000,
                by: "bkearns".into()
            }
        );
        assert!(
            !action.may_serve_queries(),
            "a removed node must not serve; it holds data it no longer owns"
        );
    }

    /// A genuinely new node still forms standalone and serves. The fix must not
    /// make first boot wait for a cluster that does not exist.
    #[test]
    fn an_unknown_node_forms_standalone_and_may_serve() {
        let action = plan_join(&MembershipAnswer::NotAMember, None);
        assert_eq!(action, JoinAction::FormStandalone);
        assert!(action.may_serve_queries());
    }

    /// Serving is the exception, not the default.
    #[test]
    fn only_a_standalone_node_may_serve_before_rejoining() {
        let states = [
            plan_join(&MembershipAnswer::NoQuorum, None),
            plan_join(&member(Some(1)), None),
            plan_join(&member(Some(1)), Some(1000)),
            plan_join(
                &MembershipAnswer::Decommissioned {
                    at: 0,
                    by: "x".into(),
                },
                None,
            ),
        ];
        for state in states {
            assert!(
                !state.may_serve_queries(),
                "{state:?} must not bind CQL: a refused connection is something every \
driver already handles, and an empty answer is not"
            );
        }
    }
}

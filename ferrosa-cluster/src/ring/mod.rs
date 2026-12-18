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

//! Token ring for data sharding across cluster nodes.
//!
//! Maps i64 tokens to node IDs via BTreeMap. Replica selection walks
//! clockwise from the partition token, collecting distinct nodes.

pub mod strategy;

use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::{BTreeMap, HashSet};

use crate::raft::{NodeInfo, Token};

/// Token ring mapping tokens to owning node IDs.
///
/// Uses BTreeMap for O(log n) lookup and efficient clockwise walks
/// via range queries.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TokenRing {
    /// Token → owning node_id.
    ring: BTreeMap<Token, u64>,
    /// Node metadata.
    nodes: BTreeMap<u64, NodeInfo>,
    /// Members with a committed `RecordBootstrapComplete` (P0-4), copied from
    /// `RaftState::bootstrap_complete` by the state machine's ring sync so the
    /// promote pass can gate on it. Not serialized: it is derived state.
    #[serde(skip)]
    bootstrap_complete: std::collections::BTreeSet<u64>,
}

impl TokenRing {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add or update a node's metadata.
    pub fn add_node(&mut self, node_id: u64, info: NodeInfo) {
        self.nodes.insert(node_id, info);
    }

    /// Remove a node and all its tokens.
    pub fn remove_node(&mut self, node_id: u64) {
        self.nodes.remove(&node_id);
        self.ring.retain(|_, &mut n| n != node_id);
    }

    /// Assign tokens to a node.
    pub fn assign_tokens(&mut self, node_id: u64, tokens: &[Token]) {
        for &token in tokens {
            self.ring.insert(token, node_id);
        }
    }

    /// Find RF replicas for a token using SimpleStrategy.
    /// Walks clockwise from token, collecting distinct node IDs.
    ///
    /// W8.1/W8.6: includes `NodeState::Normal` voters and
    /// `NodeState::Learner { owns_tokens: true }` replicas.
    /// Excludes `Joining`, `Leaving`, `Decommissioned`, and
    /// `Learner { owns_tokens: false }`.
    pub fn replicas(&self, token: Token, rf: usize) -> Vec<u64> {
        let mut result = Vec::with_capacity(rf);
        let mut seen = HashSet::new();

        let is_replica_eligible = |nid: u64| -> bool {
            self.nodes.get(&nid).is_some_and(|n| match n.state {
                crate::raft::NodeState::Normal => true,
                crate::raft::NodeState::Learner { owns_tokens } => owns_tokens,
                _ => false,
            })
        };
        // Bind to a stable name so the reuse below reads naturally.
        let is_normal = is_replica_eligible;

        // Walk clockwise from token (entries >= token)
        for (_, &node_id) in self.ring.range(token..) {
            if seen.insert(node_id) && is_normal(node_id) {
                result.push(node_id);
                if result.len() >= rf {
                    return result;
                }
            }
        }

        // Wrap around to the beginning of the ring
        for &node_id in self.ring.values() {
            if seen.insert(node_id) && is_normal(node_id) {
                result.push(node_id);
                if result.len() >= rf {
                    return result;
                }
            }
        }

        result
    }

    /// Returns the primary owner of a token regardless of node state.
    /// Used by bootstrap streaming to find which node WILL own a partition.
    pub fn primary_owner(&self, token: Token) -> Option<u64> {
        self.ring
            .range(token..)
            .next()
            .or_else(|| self.ring.iter().next())
            .map(|(_, &nid)| nid)
    }

    /// Number of distinct nodes in the ring.
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    /// Total number of token positions.
    pub fn token_count(&self) -> usize {
        self.ring.len()
    }

    /// Get node info by ID.
    pub fn get_node(&self, node_id: u64) -> Option<&NodeInfo> {
        self.nodes.get(&node_id)
    }

    /// Get all node IDs.
    pub fn node_ids(&self) -> Vec<u64> {
        self.nodes.keys().copied().collect()
    }

    /// Get all tokens assigned to a specific node.
    pub fn tokens_for_node(&self, node_id: u64) -> Vec<Token> {
        self.ring
            .iter()
            .filter(|(_, &n)| n == node_id)
            .map(|(&t, _)| t)
            .collect()
    }

    /// Select up to `count` batchlog replica host_ids, excluding the local node.
    ///
    /// Prefers nodes in a different datacenter. Falls back to same-DC nodes
    /// if the cluster is single-DC. Returns an empty vec if this is a
    /// single-node cluster.
    pub fn select_batchlog_replicas(&self, local_node_id: u64, count: usize) -> Vec<uuid::Uuid> {
        let local_dc = self.get_node(local_node_id).map(|n| n.data_center.clone());

        // Collect all nodes except local.
        let mut candidates: Vec<&NodeInfo> = self
            .nodes
            .iter()
            .filter(|(id, _)| **id != local_node_id)
            .map(|(_, info)| info)
            .collect();

        // Sort: different DC first, then same DC.
        if let Some(ref dc) = local_dc {
            candidates.sort_by_key(|n| if n.data_center == *dc { 1 } else { 0 });
        }

        candidates.iter().take(count).map(|n| n.host_id).collect()
    }

    /// Replace the set of members whose bootstrap completed and was verified.
    pub fn set_bootstrap_complete(&mut self, nodes: std::collections::BTreeSet<u64>) {
        self.bootstrap_complete = nodes;
    }

    /// Whether `node_id` has a committed, verified bootstrap record (P0-4).
    pub fn bootstrap_complete(&self, node_id: u64) -> bool {
        self.bootstrap_complete.contains(&node_id)
    }

    /// Update the lifecycle state of a node.
    pub fn set_node_state(&mut self, node_id: u64, state: crate::raft::NodeState) {
        if let Some(info) = self.nodes.get_mut(&node_id) {
            info.state = state;
        }
    }

    /// Select replicas based on a [`strategy::ReplicationStrategy`].
    ///
    /// Dispatches to [`Self::replicas`] for `Simple` or [`Self::nts_replicas`] for
    /// `NetworkTopology`.
    pub fn replicas_for_strategy(
        &self,
        token: Token,
        strategy: &strategy::ReplicationStrategy,
    ) -> Vec<u64> {
        match strategy {
            strategy::ReplicationStrategy::Simple { replication_factor } => {
                self.replicas(token, *replication_factor)
            }
            strategy::ReplicationStrategy::NetworkTopology { dc_rf } => {
                self.nts_replicas(token, dc_rf)
            }
        }
    }

    /// The replica **host ids** (not internal node ids) that own `token` under
    /// `strategy`. Convenience over [`Self::replicas_for_strategy`] for callers
    /// that address replicas by `host_id` — e.g. the Accord coordinator driver,
    /// whose per-shard quorum (`ShardQuorum`/`ParticipantSet`) is keyed by host
    /// id. A node missing a registry entry is skipped (it cannot be a usable
    /// replica target). Order follows `replicas_for_strategy`.
    pub fn replica_host_ids_for_strategy(
        &self,
        token: Token,
        strategy: &strategy::ReplicationStrategy,
    ) -> Vec<uuid::Uuid> {
        self.replicas_for_strategy(token, strategy)
            .into_iter()
            .filter_map(|id| self.get_node(id).map(|n| n.host_id))
            .collect()
    }

    /// Find replicas for a token using NetworkTopologyStrategy.
    ///
    /// Walks clockwise from `token`, filling per-DC quotas from `dc_rf`
    /// with rack diversity: prefers nodes from unrepresented racks before
    /// accepting duplicate racks. Matches Cassandra's
    /// `NetworkTopologyStrategy.calculateNaturalReplicas`.
    ///
    /// Runs once per coordinated read and write, so its scratch state lives on
    /// the stack: per-DC quotas, racks and skipped nodes are small inline
    /// vectors searched linearly, and the visited-node set stays inline up to
    /// 32 distinct nodes (`NTS_INLINE_NODES`). For a cluster within those bounds
    /// the returned `Vec` is the only allocation (pinned by
    /// `tests/nts_replicas_alloc.rs`). A larger cluster spills to the heap and
    /// stays correct.
    pub fn nts_replicas(
        &self,
        token: Token,
        dc_rf: &std::collections::HashMap<String, usize>,
    ) -> Vec<u64> {
        // Per-DC state, one entry per DC named in `dc_rf`.
        let mut dcs: SmallVec<[NtsDc<'_>; NTS_INLINE_DCS]> = dc_rf
            .iter()
            .map(|(dc, &rf)| NtsDc::new(dc.as_str(), rf))
            .collect();

        // Pre-compute: distinct racks per DC, over every member of the DC.
        for info in self.nodes.values() {
            if let Some(dc) = dcs.iter_mut().find(|d| d.name == info.data_center) {
                if !dc.racks.contains(&info.rack.as_str()) {
                    dc.racks.push(info.rack.as_str());
                }
            }
        }

        let total_rf: usize = dc_rf.values().sum();
        let mut result = Vec::with_capacity(total_rf);
        let mut seen = SeenNodes::default();

        // Clockwise iterator: range [token..] then wrap to [..token)
        let clockwise = self.ring.range(token..).chain(self.ring.range(..token));

        for (_, &node_id) in clockwise {
            if dcs.iter().all(|d| d.needed == 0) {
                break;
            }
            if !seen.insert(node_id) {
                continue; // skip duplicate vnodes
            }

            let info = match self.nodes.get(&node_id) {
                Some(i) => i,
                None => continue,
            };
            // W8.6: skip nodes that don't own tokens
            // (NodeState::Learner { owns_tokens: false } and any
            // non-Normal/Learner state — Joining, Leaving,
            // Decommissioned).
            let eligible = matches!(
                info.state,
                crate::raft::NodeState::Normal
                    | crate::raft::NodeState::Learner { owns_tokens: true }
            );
            if !eligible {
                continue;
            }
            let rack = info.rack.as_str();

            let dc = match dcs.iter_mut().find(|d| d.name == info.data_center) {
                Some(dc) if dc.needed > 0 => dc,
                _ => continue, // DC not in dc_rf or already filled
            };

            if dc.seen_racks.len() < dc.racks.len() {
                // Not all racks represented yet for this DC
                if dc.seen_racks.contains(&rack) {
                    // This rack already represented; skip for now
                    dc.skipped.push(node_id);
                    continue;
                }
                dc.seen_racks.push(rack);
            }

            result.push(node_id);
            dc.needed -= 1;

            // If all racks now covered for this DC, drain skipped nodes
            if dc.seen_racks.len() == dc.racks.len() {
                dc.drain_skipped_into(&mut result);
            }
        }

        // Final drain: if we went around the whole ring and some DCs still
        // have skipped nodes that weren't drained (e.g., more racks in dc_rf
        // than exist), drain them now.
        for dc in &mut dcs {
            dc.drain_skipped_into(&mut result);
        }

        result
    }
}

/// DCs a keyspace names before [`TokenRing::nts_replicas`]'s per-DC state
/// spills to the heap.
const NTS_INLINE_DCS: usize = 4;
/// Racks per DC before the rack lists spill to the heap.
const NTS_INLINE_RACKS: usize = 8;
/// Distinct nodes visited before the visited set spills to a `HashSet`.
const NTS_INLINE_NODES: usize = 32;

/// One DC's quota and rack-diversity state for [`TokenRing::nts_replicas`].
struct NtsDc<'a> {
    name: &'a str,
    /// Replicas this DC still needs.
    needed: usize,
    /// Every distinct rack among the DC's members.
    racks: SmallVec<[&'a str; NTS_INLINE_RACKS]>,
    /// Racks already holding a chosen replica.
    seen_racks: SmallVec<[&'a str; NTS_INLINE_RACKS]>,
    /// Eligible nodes passed over because their rack was already represented,
    /// in ring order; `skipped_taken` of them have been used.
    skipped: SmallVec<[u64; NTS_INLINE_RACKS]>,
    skipped_taken: usize,
}

impl<'a> NtsDc<'a> {
    fn new(name: &'a str, rf: usize) -> Self {
        Self {
            name,
            needed: rf,
            racks: SmallVec::new(),
            seen_racks: SmallVec::new(),
            skipped: SmallVec::new(),
            skipped_taken: 0,
        }
    }

    /// Fill this DC's remaining quota from its skipped nodes, oldest first.
    fn drain_skipped_into(&mut self, result: &mut Vec<u64>) {
        while self.needed > 0 && self.skipped_taken < self.skipped.len() {
            result.push(self.skipped[self.skipped_taken]);
            self.skipped_taken += 1;
            self.needed -= 1;
        }
    }
}

/// The set of node ids [`TokenRing::nts_replicas`] has visited: inline and
/// searched linearly while small, a `HashSet` once it outgrows
/// [`NTS_INLINE_NODES`], so a large cluster's walk stays linear in the ring.
// The inline variant is large on purpose: this value lives on one stack frame
// for one call, and keeping it inline is what makes the call allocation-free.
#[allow(clippy::large_enum_variant)]
enum SeenNodes {
    Inline(SmallVec<[u64; NTS_INLINE_NODES]>),
    Spilled(HashSet<u64>),
}

impl Default for SeenNodes {
    fn default() -> Self {
        Self::Inline(SmallVec::new())
    }
}

impl SeenNodes {
    /// `true` when `node_id` was not seen before (and is now).
    fn insert(&mut self, node_id: u64) -> bool {
        match self {
            Self::Inline(nodes) if nodes.contains(&node_id) => false,
            Self::Inline(nodes) if nodes.len() < NTS_INLINE_NODES => {
                nodes.push(node_id);
                true
            }
            Self::Inline(nodes) => {
                let mut set: HashSet<u64> = nodes.iter().copied().collect();
                set.insert(node_id);
                *self = Self::Spilled(set);
                true
            }
            Self::Spilled(set) => set.insert(node_id),
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use crate::raft::NodeState;
    use std::collections::HashMap;
    use uuid::Uuid;

    fn make_node(addr: &str) -> NodeInfo {
        NodeInfo {
            host_id: Uuid::new_v4(),
            addr: addr.to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: NodeState::Normal,
            cql_broadcast: None,
        }
    }

    fn make_node_dc(addr: &str, dc: &str, rack: &str) -> NodeInfo {
        NodeInfo {
            host_id: Uuid::new_v4(),
            addr: addr.to_string(),
            data_center: dc.to_string(),
            rack: rack.to_string(),
            state: NodeState::Normal,
            cql_broadcast: None,
        }
    }

    #[test]
    fn replicas_single_node_rf1() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.assign_tokens(1, &[0, 100, 200]);

        let replicas = ring.replicas(50, 1);
        assert_eq!(replicas, vec![1]);
    }

    #[test]
    fn replicas_three_nodes_rf3() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));
        ring.add_node(3, make_node("10.0.0.3:7000"));
        // Place each node at a distinct token position.
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);
        ring.assign_tokens(3, &[300]);

        let mut replicas = ring.replicas(0, 3);
        replicas.sort_unstable();
        assert_eq!(replicas, vec![1, 2, 3]);
    }

    #[test]
    fn replicas_wraps_around() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));
        // Node 1 at a low token, node 2 at a mid-range token.
        ring.assign_tokens(1, &[i64::MIN]);
        ring.assign_tokens(2, &[0]);

        // Query near i64::MAX — should find no entry >= that token, then wrap.
        let replicas = ring.replicas(i64::MAX, 1);
        // After wrapping, the first entry is i64::MIN owned by node 1.
        assert_eq!(replicas, vec![1]);
    }

    #[test]
    fn replicas_skips_duplicate_vnodes() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));
        // Node 1 owns many vnodes, node 2 owns one.
        ring.assign_tokens(1, &[10, 20, 30, 40]);
        ring.assign_tokens(2, &[50]);

        // RF=2: should return node 1 once, then node 2.
        let replicas = ring.replicas(0, 2);
        assert_eq!(replicas.len(), 2);
        assert!(replicas.contains(&1));
        assert!(replicas.contains(&2));
        // Node 1 must not appear twice.
        assert_eq!(replicas.iter().filter(|&&n| n == 1).count(), 1);
    }

    #[test]
    fn replicas_rf_exceeds_nodes() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);

        // RF=3 but only 2 distinct nodes — should return 2.
        let replicas = ring.replicas(0, 3);
        assert_eq!(replicas.len(), 2);
    }

    #[test]
    fn replicas_empty_ring() {
        let ring = TokenRing::new();
        let replicas = ring.replicas(42, 3);
        assert!(replicas.is_empty());
    }

    #[test]
    fn assign_tokens_and_count() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        let tokens: Vec<Token> = (0..256).map(|i| i as Token * 1_000_000).collect();
        ring.assign_tokens(1, &tokens);
        assert_eq!(ring.token_count(), 256);
    }

    #[test]
    fn remove_node_removes_tokens() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.assign_tokens(1, &[10, 20, 30]);
        assert_eq!(ring.token_count(), 3);

        ring.remove_node(1);
        assert_eq!(ring.token_count(), 0);
        assert_eq!(ring.node_count(), 0);
    }

    #[test]
    fn node_management() {
        let mut ring = TokenRing::new();
        let info = make_node("10.0.0.1:7000");
        ring.add_node(42, info.clone());

        assert_eq!(ring.node_count(), 1);
        assert!(ring.get_node(42).is_some());
        assert_eq!(ring.get_node(42).unwrap().addr, "10.0.0.1:7000");

        let ids = ring.node_ids();
        assert_eq!(ids, vec![42]);

        ring.remove_node(42);
        assert_eq!(ring.node_count(), 0);
        assert!(ring.get_node(42).is_none());
    }

    #[test]
    fn tokens_for_node_returns_assigned_tokens() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));

        ring.assign_tokens(1, &[10, 20, 30]);
        ring.assign_tokens(2, &[40, 50]);

        let mut node1_tokens = ring.tokens_for_node(1);
        node1_tokens.sort_unstable();
        assert_eq!(node1_tokens, vec![10, 20, 30]);

        let mut node2_tokens = ring.tokens_for_node(2);
        node2_tokens.sort_unstable();
        assert_eq!(node2_tokens, vec![40, 50]);

        // Non-existent node returns empty
        assert!(ring.tokens_for_node(99).is_empty());
    }

    #[test]
    fn set_node_state_updates_state() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        assert_eq!(ring.get_node(1).unwrap().state, NodeState::Normal);

        ring.set_node_state(1, NodeState::Leaving);
        assert_eq!(ring.get_node(1).unwrap().state, NodeState::Leaving);

        ring.set_node_state(1, NodeState::Decommissioned);
        assert_eq!(ring.get_node(1).unwrap().state, NodeState::Decommissioned);
    }

    // -----------------------------------------------------------------------
    // W8.1 — NodeState::Learner is distinct from voter Normal: a learner with
    // owns_tokens=false must be excluded from `replicas()` (voter quorum).
    // -----------------------------------------------------------------------

    #[test]
    fn node_state_learner_distinct_from_voter() {
        // Build a ring with two voters and one learner. The learner sits on a
        // token between the two voters; if `replicas()` ignored the role table
        // it would be returned. With NodeState::Learner { owns_tokens: false }
        // the learner must NOT appear.
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000")); // Normal voter
        ring.add_node(2, make_node("10.0.0.2:7000")); // Normal voter
        let mut learner = make_node("10.0.0.3:7000");
        learner.state = NodeState::Learner { owns_tokens: false };
        ring.add_node(3, learner);

        // Place the learner between the two voters in the ring.
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(3, &[150]); // learner — must be skipped
        ring.assign_tokens(2, &[200]);

        // RF=2: must return the two voters, never the learner.
        let replicas = ring.replicas(50, 2);
        assert_eq!(
            replicas.len(),
            2,
            "expected exactly two voter replicas, got {replicas:?}"
        );
        assert!(
            !replicas.contains(&3),
            "learner with owns_tokens=false must be excluded from replicas(): {replicas:?}"
        );
    }

    /// W8.6 RED. A learner with `owns_tokens=false` must not appear in
    /// `ring.replicas(token)` for any RF; an owns_tokens=true learner
    /// IS included. Reads at CL=ALL therefore skip the witness because
    /// it is never in the replica list.
    #[test]
    fn learner_with_owns_tokens_false_excluded_from_replicas() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000")); // voter
        ring.add_node(2, make_node("10.0.0.2:7000")); // voter

        let mut owning_learner = make_node("10.0.0.3:7000");
        owning_learner.state = NodeState::Learner { owns_tokens: true };
        ring.add_node(3, owning_learner);

        let mut witness = make_node("10.0.0.4:7000");
        witness.state = NodeState::Learner { owns_tokens: false };
        ring.add_node(4, witness);

        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);
        ring.assign_tokens(3, &[150]);
        ring.assign_tokens(4, &[175]); // witness sits in between

        let replicas = ring.replicas(50, 4);
        assert!(
            !replicas.contains(&4),
            "owns_tokens=false learner must be excluded; got {replicas:?}"
        );
        assert_eq!(replicas.len(), 3, "three eligible nodes — got {replicas:?}");
        assert!(replicas.contains(&3));
    }

    /// W8.6 RED. NetworkTopologyStrategy must also exclude
    /// `owns_tokens=false` learners.
    #[test]
    fn nts_replicas_excludes_witness_learner() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node_dc("10.0.0.1:7000", "dc1", "rack-a"));
        ring.add_node(2, make_node_dc("10.0.0.2:7000", "dc1", "rack-b"));
        let mut witness = make_node_dc("10.0.0.3:7000", "dc1", "rack-c");
        witness.state = NodeState::Learner { owns_tokens: false };
        ring.add_node(3, witness);
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);
        ring.assign_tokens(3, &[150]);

        let dc_rf: HashMap<String, usize> = HashMap::from([("dc1".to_string(), 3)]);
        let replicas = ring.nts_replicas(50, &dc_rf);
        assert!(
            !replicas.contains(&3),
            "NTS must exclude owns_tokens=false learner; got {replicas:?}"
        );
    }

    #[test]
    fn decommission_removes_node_from_ring() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));
        ring.assign_tokens(1, &[10, 20, 30]);
        ring.assign_tokens(2, &[40, 50, 60]);

        assert_eq!(ring.node_count(), 2);
        assert_eq!(ring.token_count(), 6);

        // Simulate decommission: mark leaving, then remove
        ring.set_node_state(1, NodeState::Leaving);
        assert_eq!(ring.get_node(1).unwrap().state, NodeState::Leaving);

        ring.remove_node(1);
        assert_eq!(ring.node_count(), 1);
        assert_eq!(ring.token_count(), 3);
        assert!(ring.get_node(1).is_none());
        assert!(ring.tokens_for_node(1).is_empty());
    }

    // -----------------------------------------------------------------------
    // NTS replica selection tests
    // -----------------------------------------------------------------------

    #[test]
    fn nts_replicas_two_dc_basic() {
        // 6 nodes: 3 in dc1 (racks a,b,c), 3 in dc2 (racks a,b,c)
        // dc1_rf=3, dc2_rf=2 => total 5 replicas
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node_dc("10.0.0.1:7000", "dc1", "rack-a"));
        ring.add_node(2, make_node_dc("10.0.0.2:7000", "dc1", "rack-b"));
        ring.add_node(3, make_node_dc("10.0.0.3:7000", "dc1", "rack-c"));
        ring.add_node(4, make_node_dc("10.0.0.4:7000", "dc2", "rack-a"));
        ring.add_node(5, make_node_dc("10.0.0.5:7000", "dc2", "rack-b"));
        ring.add_node(6, make_node_dc("10.0.0.6:7000", "dc2", "rack-c"));

        // Interleave tokens so nodes alternate DCs
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(4, &[200]);
        ring.assign_tokens(2, &[300]);
        ring.assign_tokens(5, &[400]);
        ring.assign_tokens(3, &[500]);
        ring.assign_tokens(6, &[600]);

        let dc_rf = HashMap::from([("dc1".to_string(), 3usize), ("dc2".to_string(), 2usize)]);
        let replicas = ring.nts_replicas(0, &dc_rf);

        // Should have 5 total replicas
        assert_eq!(replicas.len(), 5);
        // 3 from dc1
        let dc1_count = replicas
            .iter()
            .filter(|&&id| ring.get_node(id).unwrap().data_center == "dc1")
            .count();
        assert_eq!(dc1_count, 3, "dc1 should have 3 replicas");
        // 2 from dc2
        let dc2_count = replicas
            .iter()
            .filter(|&&id| ring.get_node(id).unwrap().data_center == "dc2")
            .count();
        assert_eq!(dc2_count, 2, "dc2 should have 2 replicas");
        // All distinct
        let unique: HashSet<u64> = replicas.iter().copied().collect();
        assert_eq!(unique.len(), 5, "all replicas should be distinct nodes");
    }

    #[test]
    fn nts_replicas_prefers_rack_diversity() {
        // 4 nodes in dc1: 2 in rack-a, 2 in rack-b. dc1_rf=3.
        // The algorithm should pick from both racks before doubling up.
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node_dc("10.0.0.1:7000", "dc1", "rack-a"));
        ring.add_node(2, make_node_dc("10.0.0.2:7000", "dc1", "rack-a"));
        ring.add_node(3, make_node_dc("10.0.0.3:7000", "dc1", "rack-b"));
        ring.add_node(4, make_node_dc("10.0.0.4:7000", "dc1", "rack-b"));

        // Token order: node1(100), node2(200), node3(300), node4(400)
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);
        ring.assign_tokens(3, &[300]);
        ring.assign_tokens(4, &[400]);

        let dc_rf = HashMap::from([("dc1".to_string(), 3usize)]);
        let replicas = ring.nts_replicas(0, &dc_rf);

        assert_eq!(replicas.len(), 3);

        // Both racks must be represented
        let racks: HashSet<&str> = replicas
            .iter()
            .map(|&id| ring.get_node(id).unwrap().rack.as_str())
            .collect();
        assert!(racks.contains("rack-a"), "rack-a must be represented");
        assert!(racks.contains("rack-b"), "rack-b must be represented");
    }

    #[test]
    fn nts_replicas_wraps_around_ring() {
        // All nodes near the end of the ring. Query from near i64::MAX.
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node_dc("10.0.0.1:7000", "dc1", "rack-a"));
        ring.add_node(2, make_node_dc("10.0.0.2:7000", "dc1", "rack-b"));
        ring.assign_tokens(1, &[i64::MIN]);
        ring.assign_tokens(2, &[i64::MIN + 100]);

        let dc_rf = HashMap::from([("dc1".to_string(), 2usize)]);
        let replicas = ring.nts_replicas(i64::MAX, &dc_rf);

        assert_eq!(replicas.len(), 2);
        let unique: HashSet<u64> = replicas.iter().copied().collect();
        assert_eq!(unique.len(), 2);
    }

    #[test]
    fn nts_replicas_rf_exceeds_dc_nodes() {
        // dc1 has 2 nodes but rf=3: should return only 2 from dc1
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node_dc("10.0.0.1:7000", "dc1", "rack-a"));
        ring.add_node(2, make_node_dc("10.0.0.2:7000", "dc1", "rack-b"));

        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);

        let dc_rf = HashMap::from([("dc1".to_string(), 3usize)]);
        let replicas = ring.nts_replicas(0, &dc_rf);

        // Can only return 2 (all dc1 nodes), not 3
        assert_eq!(replicas.len(), 2);
    }

    #[test]
    fn nts_replicas_empty_ring() {
        let ring = TokenRing::new();
        let dc_rf = HashMap::from([("dc1".to_string(), 3usize)]);
        let replicas = ring.nts_replicas(42, &dc_rf);
        assert!(replicas.is_empty());
    }

    #[test]
    fn nts_replicas_dc_not_in_ring() {
        // dc_rf references "dc2" but no nodes are in dc2
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node_dc("10.0.0.1:7000", "dc1", "rack-a"));
        ring.assign_tokens(1, &[100]);

        let dc_rf = HashMap::from([("dc1".to_string(), 1usize), ("dc2".to_string(), 2usize)]);
        let replicas = ring.nts_replicas(0, &dc_rf);

        // Should get 1 from dc1, 0 from dc2 (no nodes exist)
        assert_eq!(replicas.len(), 1);
    }

    // -----------------------------------------------------------------------
    // replicas_for_strategy dispatch tests
    // -----------------------------------------------------------------------

    use crate::ring::strategy::ReplicationStrategy;

    #[test]
    fn replicas_for_strategy_simple_delegates() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);

        let strategy = ReplicationStrategy::Simple {
            replication_factor: 2,
        };
        let replicas = ring.replicas_for_strategy(0, &strategy);
        assert_eq!(replicas.len(), 2);
    }

    #[test]
    fn replica_host_ids_for_strategy_maps_node_ids_to_host_ids() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.add_node(2, make_node("10.0.0.2:7000"));
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);
        let strategy = ReplicationStrategy::Simple {
            replication_factor: 2,
        };

        // The host-id variant must return exactly the host ids of the node-id
        // replicas, in the same order (this is what the Accord participant set
        // consumes — replicas addressed by host_id).
        let node_ids = ring.replicas_for_strategy(0, &strategy);
        let expected: Vec<uuid::Uuid> = node_ids
            .iter()
            .map(|&id| {
                ring.get_node(id)
                    .expect("replica must be in the ring")
                    .host_id
            })
            .collect();
        let host_ids = ring.replica_host_ids_for_strategy(0, &strategy);

        assert_eq!(host_ids.len(), 2, "RF=2 → two replica host ids");
        assert_eq!(
            host_ids, expected,
            "host-id variant must mirror the node-id replicas"
        );
    }

    #[test]
    fn replicas_for_strategy_nts_delegates() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node_dc("10.0.0.1:7000", "dc1", "rack-a"));
        ring.add_node(2, make_node_dc("10.0.0.2:7000", "dc2", "rack-a"));
        ring.assign_tokens(1, &[100]);
        ring.assign_tokens(2, &[200]);

        let dc_rf = HashMap::from([("dc1".to_string(), 1usize), ("dc2".to_string(), 1usize)]);
        let strategy = ReplicationStrategy::NetworkTopology { dc_rf };
        let replicas = ring.replicas_for_strategy(0, &strategy);
        assert_eq!(replicas.len(), 2);
    }

    // -----------------------------------------------------------------------
    // Batchlog replica selection tests
    // -----------------------------------------------------------------------

    #[test]
    fn select_batchlog_replicas_excludes_local() {
        let mut ring = TokenRing::new();
        let node1 = make_node("10.0.0.1:7000");
        let node2 = make_node("10.0.0.2:7000");
        let node3 = make_node("10.0.0.3:7000");

        let id2 = node2.host_id;
        let id3 = node3.host_id;

        ring.add_node(1, node1);
        ring.add_node(2, node2);
        ring.add_node(3, node3);
        ring.assign_tokens(1, &[0]);
        ring.assign_tokens(2, &[100]);
        ring.assign_tokens(3, &[200]);

        let replicas = ring.select_batchlog_replicas(1, 2);
        assert_eq!(replicas.len(), 2);
        // Should not include the local node's host_id
        let local_host_id = ring.get_node(1).unwrap().host_id;
        assert!(!replicas.contains(&local_host_id));
        // Should include both remote nodes
        assert!(replicas.contains(&id2));
        assert!(replicas.contains(&id3));
    }

    #[test]
    fn select_batchlog_replicas_single_node_returns_empty() {
        let mut ring = TokenRing::new();
        ring.add_node(1, make_node("10.0.0.1:7000"));
        ring.assign_tokens(1, &[0]);

        let replicas = ring.select_batchlog_replicas(1, 2);
        assert!(
            replicas.is_empty(),
            "single node ring has no remote replicas"
        );
    }

    use proptest::prelude::*;

    proptest! {
        #[test]
        fn nts_replicas_never_exceed_available_nodes(
            num_dc1_nodes in 1usize..=8,
            num_dc2_nodes in 1usize..=8,
            dc1_rf in 1usize..=5,
            dc2_rf in 1usize..=5,
            query_token in prop::num::i64::ANY,
        ) {
            let mut ring = TokenRing::new();
            let mut next_id = 1u64;
            let mut token = -1_000_000i64;

            for i in 0..num_dc1_nodes {
                let rack = format!("rack-{}", i % 3);
                ring.add_node(next_id, make_node_dc(
                    &format!("10.0.1.{}:7000", next_id),
                    "dc1",
                    &rack,
                ));
                ring.assign_tokens(next_id, &[token]);
                next_id += 1;
                token += 100;
            }
            for i in 0..num_dc2_nodes {
                let rack = format!("rack-{}", i % 3);
                ring.add_node(next_id, make_node_dc(
                    &format!("10.0.2.{}:7000", next_id),
                    "dc2",
                    &rack,
                ));
                ring.assign_tokens(next_id, &[token]);
                next_id += 1;
                token += 100;
            }

            let dc_rf = HashMap::from([
                ("dc1".to_string(), dc1_rf),
                ("dc2".to_string(), dc2_rf),
            ]);
            let replicas = ring.nts_replicas(query_token, &dc_rf);

            // Invariant 1: no duplicate nodes
            let unique: HashSet<u64> = replicas.iter().copied().collect();
            prop_assert_eq!(unique.len(), replicas.len(),
                "replicas must be distinct");

            // Invariant 2: per-DC count <= min(dc_rf, dc_nodes)
            let dc1_replicas: Vec<_> = replicas.iter()
                .filter(|&&id| ring.get_node(id).unwrap().data_center == "dc1")
                .collect();
            let dc2_replicas: Vec<_> = replicas.iter()
                .filter(|&&id| ring.get_node(id).unwrap().data_center == "dc2")
                .collect();
            prop_assert!(dc1_replicas.len() <= dc1_rf.min(num_dc1_nodes),
                "dc1 replicas {} exceeds min(rf={}, nodes={})",
                dc1_replicas.len(), dc1_rf, num_dc1_nodes);
            prop_assert!(dc2_replicas.len() <= dc2_rf.min(num_dc2_nodes),
                "dc2 replicas {} exceeds min(rf={}, nodes={})",
                dc2_replicas.len(), dc2_rf, num_dc2_nodes);

            // Invariant 3: total replicas = sum of per-DC actual counts
            prop_assert_eq!(
                replicas.len(),
                dc1_replicas.len() + dc2_replicas.len(),
                "total should equal dc1 + dc2"
            );

            // Invariant 4: when enough nodes, per-DC count equals RF
            if num_dc1_nodes >= dc1_rf {
                prop_assert_eq!(dc1_replicas.len(), dc1_rf,
                    "dc1 should fill to rf={} with {} nodes", dc1_rf, num_dc1_nodes);
            }
            if num_dc2_nodes >= dc2_rf {
                prop_assert_eq!(dc2_replicas.len(), dc2_rf,
                    "dc2 should fill to rf={} with {} nodes", dc2_rf, num_dc2_nodes);
            }
        }

        /// The stack-resident `nts_replicas` chooses exactly what the
        /// HashMap-based implementation it replaced chose: the same replicas,
        /// in the same order within each DC. Covers vnodes, rack skipping,
        /// ineligible members, a DC with no members, and clusters past the
        /// inline bounds (more than `NTS_INLINE_NODES` nodes, more racks than
        /// `NTS_INLINE_RACKS`).
        #[test]
        fn nts_replicas_matches_the_hashmap_reference(
            nodes in prop::collection::vec((0u8..3, 0u8..10, 0u8..5), 1..48),
            vnodes in 1usize..6,
            rfs in (0usize..5, 0usize..5, 0usize..3),
            token_seed in any::<u64>(),
            query_token in prop::num::i64::ANY,
        ) {
            let mut ring = TokenRing::new();
            let mut tokens = token_seed;
            for (i, &(dc, rack, state)) in nodes.iter().enumerate() {
                let id = i as u64 + 1;
                let mut info = make_node_dc("n:7000", &format!("dc{dc}"), &format!("r{rack}"));
                info.state = match state {
                    0 => NodeState::Joining,
                    1 => NodeState::Learner { owns_tokens: false },
                    2 => NodeState::Learner { owns_tokens: true },
                    _ => NodeState::Normal,
                };
                ring.add_node(id, info);
                let owned: Vec<i64> = (0..vnodes)
                    .map(|_| {
                        tokens = tokens.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                        tokens as i64
                    })
                    .collect();
                ring.assign_tokens(id, &owned);
            }
            // dc3 never has members: its quota can never fill.
            let dc_rf = HashMap::from([
                ("dc0".to_string(), rfs.0),
                ("dc1".to_string(), rfs.1),
                ("dc3".to_string(), rfs.2),
            ]);
            let got = ring.nts_replicas(query_token, &dc_rf);
            let want = reference_nts_replicas(&ring, query_token, &dc_rf);
            for dc in ["dc0", "dc1", "dc3"] {
                let in_dc = |ids: &[u64]| -> Vec<u64> {
                    ids.iter()
                        .copied()
                        .filter(|&id| ring.get_node(id).unwrap().data_center == dc)
                        .collect()
                };
                prop_assert_eq!(in_dc(&got), in_dc(&want), "replicas of {} differ", dc);
            }
            prop_assert_eq!(got.len(), want.len());
        }
    }

    /// The implementation `nts_replicas` had before its scratch state moved to
    /// the stack, kept verbatim as the oracle for
    /// `nts_replicas_matches_the_hashmap_reference`.
    fn reference_nts_replicas(
        ring: &TokenRing,
        token: Token,
        dc_rf: &HashMap<String, usize>,
    ) -> Vec<u64> {
        use std::collections::HashMap as Map;

        let mut dc_racks: Map<&str, HashSet<&str>> = Map::new();
        for info in ring.nodes.values() {
            if dc_rf.contains_key(&info.data_center) {
                dc_racks
                    .entry(&info.data_center)
                    .or_default()
                    .insert(&info.rack);
            }
        }
        let rack_count: Map<&str, usize> = dc_racks
            .iter()
            .map(|(&dc, racks)| (dc, racks.len()))
            .collect();

        let total_rf: usize = dc_rf.values().sum();
        let mut result = Vec::with_capacity(total_rf);
        let mut seen = HashSet::new();
        let mut needed: Map<&str, usize> =
            dc_rf.iter().map(|(dc, &rf)| (dc.as_str(), rf)).collect();
        let mut seen_racks: Map<&str, HashSet<&str>> = Map::new();
        let mut skipped: Map<&str, Vec<u64>> = Map::new();
        let all_filled = |needed: &Map<&str, usize>| needed.values().all(|&n| n == 0);
        let clockwise = ring.ring.range(token..).chain(ring.ring.range(..token));

        for (_, &node_id) in clockwise {
            if all_filled(&needed) {
                break;
            }
            if !seen.insert(node_id) {
                continue;
            }
            let info = match ring.nodes.get(&node_id) {
                Some(i) => i,
                None => continue,
            };
            let eligible = matches!(
                info.state,
                NodeState::Normal | NodeState::Learner { owns_tokens: true }
            );
            if !eligible {
                continue;
            }
            let dc = info.data_center.as_str();
            let rack = info.rack.as_str();
            let dc_needed = match needed.get_mut(dc) {
                Some(n) if *n > 0 => n,
                _ => continue,
            };
            let dc_rack_count = rack_count.get(dc).copied().unwrap_or(0);
            let dc_seen_racks = seen_racks.entry(dc).or_default();
            if dc_seen_racks.len() < dc_rack_count {
                if dc_seen_racks.contains(rack) {
                    skipped.entry(dc).or_default().push(node_id);
                    continue;
                }
                dc_seen_racks.insert(rack);
            }
            result.push(node_id);
            *dc_needed -= 1;
            if dc_seen_racks.len() == dc_rack_count {
                let dc_skipped = skipped.entry(dc).or_default();
                while *dc_needed > 0 && !dc_skipped.is_empty() {
                    result.push(dc_skipped.remove(0));
                    *dc_needed -= 1;
                }
            }
        }
        for (dc, dc_skipped) in &mut skipped {
            let dc_needed = match needed.get_mut(dc) {
                Some(n) if *n > 0 => n,
                _ => continue,
            };
            while *dc_needed > 0 && !dc_skipped.is_empty() {
                result.push(dc_skipped.remove(0));
                *dc_needed -= 1;
            }
        }
        result
    }
}

/// After the fix: all nodes Normal → replicas() returns the correct owner.
#[test]
fn replicas_all_normal_routes_to_correct_owner() {
    use crate::raft::{NodeInfo, NodeState};

    let mut ring = TokenRing::new();
    for (id, addr) in [(1, "n1"), (2, "n2"), (3, "n3")] {
        ring.add_node(
            id,
            NodeInfo {
                host_id: uuid::Uuid::new_v4(),
                addr: format!("{addr}:7000"),
                data_center: "dc1".into(),
                rack: "r1".into(),
                state: NodeState::Normal, // all Normal after fix
                cql_broadcast: None,
            },
        );
    }
    ring.assign_tokens(1, &[0, 100, 200]);
    ring.assign_tokens(2, &[50, 150, 250]);
    ring.assign_tokens(3, &[75, 175, 275]);

    // Token 60: clockwise walk finds 75 (node3) first → node3 owns (50,75]
    let replicas = ring.replicas(60, 1);
    assert_eq!(replicas.len(), 1);
    assert_eq!(replicas[0], 3, "token 60 → node3 (owns (50,75])");

    // Token 30: clockwise finds 50 (node2) → node2 owns (0,50]
    let replicas = ring.replicas(30, 1);
    assert_eq!(replicas[0], 2, "token 30 → node2");
}

/// Documents the P0 data scatter bug: when peers are Joining,
/// replicas() skips them and returns the only Normal node — causing
/// every coordinator to write locally instead of forwarding to the
/// correct owner.
#[test]
fn replicas_joining_peers_misroutes_to_only_normal_node() {
    use crate::raft::{NodeInfo, NodeState};

    let mut ring = TokenRing::new();
    ring.add_node(
        1,
        NodeInfo {
            host_id: uuid::Uuid::new_v4(),
            addr: "n1:7000".into(),
            data_center: "dc1".into(),
            rack: "r1".into(),
            state: NodeState::Normal, // only this node is Normal
            cql_broadcast: None,
        },
    );
    for id in [2, 3] {
        ring.add_node(
            id,
            NodeInfo {
                host_id: uuid::Uuid::new_v4(),
                addr: format!("n{id}:7000"),
                data_center: "dc1".into(),
                rack: "r1".into(),
                state: NodeState::Joining, // peers are Joining
                cql_broadcast: None,
            },
        );
    }
    ring.assign_tokens(1, &[0, 100, 200]);
    ring.assign_tokens(2, &[50, 150, 250]);
    ring.assign_tokens(3, &[75, 175, 275]);

    // Token 60 should go to node2, but node2 is Joining → skipped.
    // replicas() falls through to node1 (only Normal node).
    let replicas = ring.replicas(60, 1);
    assert_eq!(replicas.len(), 1);
    // This documents the BUG — node 1 is returned instead of node 2.
    // On each node's ring, only SELF is Normal, so every node thinks
    // it owns every token → writes scatter.
    assert_eq!(
        replicas[0], 1,
        "with Joining peers, replicas() misroutes to the only Normal node"
    );
}

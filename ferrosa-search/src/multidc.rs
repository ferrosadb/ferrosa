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

//! Per-DC Raft groups only publish local tokens. For a fully replicated
//! catalog every partition has the same owners, so the peer registry and
//! the configured RF suffice without guessing remote token ownership.
use super::*;
use crate::cluster::unavailable;
use ferrosa_cluster::{
    accord::{AccordTransactionCommitter, EngineStorageApplier, EngineStorageReader},
    raft::{uuid_to_node_id, NodeInfo, NodeState},
    ring::{strategy::ReplicationStrategy, TokenRing},
    ClusterCoordinator, ConsistencyLevel, WritePath,
};
use ferrosa_storage::accord::TransactionCommitter;

pub struct Placement {
    pub path: Arc<WritePath>,
    pub committer: Arc<dyn TransactionCommitter>,
    pub ring: Arc<TokenRing>,
}

pub fn placement(core: &SessionCore, strategy: &ReplicationStrategy) -> Result<Placement> {
    let controller = &core.mode_controller;
    let local = controller
        .token_ring()
        .ok_or_else(|| unavailable("no local ring"))?;
    let peers = core
        .peer_manager
        .clone()
        .ok_or_else(|| unavailable("no peer manager"))?;
    let clock = core
        .accord_clock
        .clone()
        .ok_or_else(|| unavailable("no Accord clock"))?;
    let local_dc = &core.node_config.data_center;
    let factors = strategy.dc_replication_factors();
    if factors.get(local_dc) != Some(&local.node_count())
        || local.node_ids().iter().any(|&id| {
            local
                .get_node(id)
                .is_none_or(|n| n.state != NodeState::Normal || &n.data_center != local_dc)
        })
    {
        return Err(unavailable(
            "multi-DC search requires all local voters to be replicas and ready",
        ));
    }
    let registry = controller.cross_dc_registry();
    let mut ring = (*local).clone();
    for (dc, &rf) in factors {
        if dc == local_dc {
            continue;
        }
        let link = registry
            .get(dc)
            .ok_or_else(|| unavailable("remote data center missing"))?;
        if rf == 0 || link.candidates.len() != rf {
            return Err(unavailable("incomplete or ambiguous remote DC placement"));
        }
        for peer in &link.candidates {
            let host_id = peer.host_id;
            let id = uuid_to_node_id(host_id);
            if ring.get_node(id).is_some() {
                return Err(unavailable("duplicate replica identity"));
            }
            ring.add_node(
                id,
                NodeInfo {
                    addr: peer.addr.to_string(),
                    host_id,
                    data_center: dc.clone(),
                    rack: controller.peer_rack(host_id).unwrap_or_default(),
                    state: NodeState::Normal,
                    cql_broadcast: None,
                },
            );
            // The read coordinator walks tokens to enumerate hosts. One point
            // per remote host suffices only because RF equals the DC size.
            let token = ferrosa_common::Token::from_key(host_id.as_bytes()).0;
            ring.assign_tokens(id, &[token]);
        }
    }
    let hosts = ring.replica_host_ids_for_strategy(0, strategy);
    cluster::validate_placement(strategy, &hosts)?;
    let ring = Arc::new(ring);
    let me = core.node_config.host_id;
    let coordinator = ClusterCoordinator::new(
        Arc::new(arc_swap::ArcSwap::new(ring.clone())),
        peers.clone(),
        uuid_to_node_id(me),
        core.engine.clone(),
        hosts.len(),
        ConsistencyLevel::Quorum,
    );
    let mut prefix = [0; 8];
    prefix.copy_from_slice(&me.as_bytes()[..8]);
    let tx = AccordTransactionCommitter::new(
        u64::from_be_bytes(prefix),
        clock,
        peers,
        Arc::new(EngineStorageApplier::new(core.engine.clone())),
        Arc::new(move |_, _| Some(hosts.clone())),
    )
    .with_local_accord_state_slot(&core.accord_state)
    .with_row_reader(Arc::new(EngineStorageReader::new(core.engine.clone())));
    Ok(Placement {
        path: Arc::new(WritePath::cluster(Arc::new(coordinator))),
        committer: Arc::new(tx),
        ring,
    })
}

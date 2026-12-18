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

//! The transaction fence on a cluster (ADR-025 point 10; t_2ad8bdb5, t_c57e6b0f).
//!
//! A cluster transaction validates a read of table `T` only once three things
//! hold, in this order:
//!
//! 1. `T` carries the advisory (`transaction.advisory = 'true'`), so a
//!    coordinator that has applied it refuses a plain write below QUORUM;
//! 2. every ring member has APPLIED the advisory. Each node records that it
//!    did through Raft (`transaction.advisory.applied.<host id>`, set by
//!    [`acknowledge_applied_advisories`]), so the fence can see it. Raft alone
//!    exposes only the leader's replicated index, not each member's applied
//!    one;
//! 3. a repair of `T` compared every replica of every range and copied each
//!    write to the replicas missing it ([`repair_to_every_replica`]), so a
//!    write acknowledged at ONE before the advisory is now on a quorum.
//!
//! Then one node proposes `transaction.fence = 'open'`. Until a coordinator
//! has applied that, a cluster transaction that reads `T` refuses, retryably.
//! The state lives only in the Raft-replicated schema, so it survives a
//! coordinator restart, and a member that joins later learns it from the log.
//!
//! The proof is
//! `Ferrosa.Accord.CommitValidationCluster.repair_then_fence_strictly_serializable`.
//! `fenceWithoutRepair_not_serializable` is why step 3 is required, and
//! `repairAfterRead_not_serializable` is why the fence holds the transactional
//! READ until the repair completes, not only COMMIT.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use uuid::Uuid;

use ferrosa_common::schema::{
    advisory_applied_by, advisory_applied_key, has_open_transaction_fence,
    has_transaction_advisory, TRANSACTION_FENCE_EXTENSION, TRANSACTION_FENCE_OPEN,
};
use ferrosa_schema::TableUpdates;
use ferrosa_storage::TableId;

use crate::pair::ddl::DdlOperation;
use crate::repair::{RepairStore, SessionExecutor};
use crate::ring::strategy::ReplicationStrategy;
use crate::ring::TokenRing;

/// Where a table stands on the way to an open fence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FenceState {
    /// The fence is open: a transaction on the table may validate.
    Open,
    /// The table has no advisory, so plain writes below QUORUM are still
    /// admitted and no transaction on it can be validated.
    NoAdvisory,
    /// These ring members have not recorded applying the advisory.
    AwaitingMembers(Vec<Uuid>),
    /// Every member applied the advisory; the repair has not completed.
    AwaitingRepair,
}

/// The fence state of a table with `extensions`, given the ring's members.
#[must_use]
pub fn fence_state(extensions: &HashMap<String, String>, members: &[Uuid]) -> FenceState {
    if has_open_transaction_fence(extensions) {
        return FenceState::Open;
    }
    if !has_transaction_advisory(extensions) {
        return FenceState::NoAdvisory;
    }
    let missing: Vec<Uuid> = members
        .iter()
        .filter(|host| !advisory_applied_by(extensions, host))
        .copied()
        .collect();
    if missing.is_empty() {
        FenceState::AwaitingRepair
    } else {
        FenceState::AwaitingMembers(missing)
    }
}

/// Why the fence did not open on this attempt. Every case leaves the fence
/// closed; none is a silent pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FenceError {
    /// The table is not in this node's schema.
    UnknownTable,
    /// The table has no advisory; set it with `ALTER TABLE … WITH extensions
    /// = {'transaction.advisory': 'true'}`.
    NoAdvisory,
    /// The ring cannot be read, or a member is joining or leaving.
    Ring(String),
    /// These members have not recorded applying the advisory yet.
    AwaitingMembers(Vec<Uuid>),
    /// The repair did not reach every replica of every range.
    Repair(String),
    /// The ring changed while the repair ran; the repair proves nothing about
    /// the new placement.
    RingChanged,
    /// Proposing the open fence through Raft failed.
    Propose(String),
}

impl std::fmt::Display for FenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnknownTable => write!(f, "the table is not in this node's schema"),
            Self::NoAdvisory => write!(
                f,
                "the table has no transaction advisory; set it with ALTER TABLE ... WITH \
                 extensions = {{'transaction.advisory': 'true'}}"
            ),
            Self::Ring(reason) => write!(f, "the ring is not settled: {reason}"),
            Self::AwaitingMembers(hosts) => write!(
                f,
                "{} ring member(s) have not applied the advisory yet: {hosts:?}",
                hosts.len()
            ),
            Self::Repair(reason) => write!(f, "the repair to every replica failed: {reason}"),
            Self::RingChanged => write!(f, "the ring changed while the repair ran"),
            Self::Propose(reason) => write!(f, "opening the fence through Raft failed: {reason}"),
        }
    }
}

/// What the fence driver needs from the node.
#[async_trait]
pub trait FencePorts: Send + Sync {
    /// `table`'s extensions in this node's APPLIED schema; `None` if absent.
    fn extensions(&self, table: &TableId) -> Option<HashMap<String, String>>;
    /// The ring now: every member must be a settled replica.
    fn ring(&self) -> Result<Arc<TokenRing>, FenceError>;
    /// Repair `table` to every replica of every range under `ring`.
    async fn repair_to_every_replica(
        &self,
        table: &TableId,
        ring: &TokenRing,
    ) -> Result<(), String>;
    /// Propose `op` through Raft and wait until it commits.
    async fn propose(&self, op: DdlOperation) -> Result<(), String>;
}

/// Drive the fence on `table` one step at a time, and open it when every
/// condition holds. Idempotent: two nodes driving the same table at once
/// repair twice and propose the same marker twice, which merges.
///
/// # Errors
///
/// [`FenceError`] names the condition that is not met yet; the fence stays
/// closed.
pub async fn drive_fence(ports: &dyn FencePorts, table: &TableId) -> Result<(), FenceError> {
    let ring = ports.ring()?;
    match current_state(ports, table, &ring)? {
        FenceState::Open => return Ok(()),
        FenceState::NoAdvisory => return Err(FenceError::NoAdvisory),
        FenceState::AwaitingMembers(hosts) => return Err(FenceError::AwaitingMembers(hosts)),
        FenceState::AwaitingRepair => {}
    }
    ports
        .repair_to_every_replica(table, &ring)
        .await
        .map_err(FenceError::Repair)?;
    // A member that joined or left during the repair was not covered by it.
    let after = ports.ring()?;
    if ring_signature(&after) != ring_signature(&ring) {
        return Err(FenceError::RingChanged);
    }
    if let FenceState::AwaitingMembers(hosts) = current_state(ports, table, &after)? {
        return Err(FenceError::AwaitingMembers(hosts));
    }
    ports
        .propose(fence_open_op(table))
        .await
        .map_err(FenceError::Propose)?;
    tracing::info!(table = %table, "transaction fence opened: every member applied the advisory and the repair reached every replica");
    Ok(())
}

fn current_state(
    ports: &dyn FencePorts,
    table: &TableId,
    ring: &TokenRing,
) -> Result<FenceState, FenceError> {
    let extensions = ports.extensions(table).ok_or(FenceError::UnknownTable)?;
    Ok(fence_state(&extensions, &member_host_ids(ring)))
}

/// Every ring member's host id, in node-id order.
#[must_use]
pub fn member_host_ids(ring: &TokenRing) -> Vec<Uuid> {
    ring.node_ids()
        .into_iter()
        .filter_map(|id| ring.get_node(id).map(|info| info.host_id))
        .collect()
}

/// What must not change while a repair runs: who is in the ring, in what
/// state, holding which tokens.
fn ring_signature(ring: &TokenRing) -> Vec<(u64, String, Vec<i64>)> {
    ring.node_ids()
        .into_iter()
        .map(|id| {
            let state = ring
                .get_node(id)
                .map_or_else(String::new, |info| format!("{:?}", info.state));
            (id, state, ring.tokens_for_node(id))
        })
        .collect()
}

/// The Raft operation that opens the fence on `table`.
#[must_use]
pub fn fence_open_op(table: &TableId) -> DdlOperation {
    extension_op(
        table,
        TRANSACTION_FENCE_EXTENSION.to_string(),
        TRANSACTION_FENCE_OPEN.to_string(),
    )
}

/// The Raft operation that sets `table`'s advisory. Proposed by the first
/// cluster transaction that reads a table without it (stakeholder decision
/// 2026-12-05, t_6e20e476).
#[must_use]
pub fn advisory_op(table: &TableId) -> DdlOperation {
    extension_op(
        table,
        ferrosa_common::schema::TRANSACTION_ADVISORY_EXTENSION.to_string(),
        "true".to_string(),
    )
}

/// The Raft operation recording that node `host_id` applied `table`'s advisory.
#[must_use]
pub fn advisory_applied_op(table: &TableId, host_id: &Uuid) -> DdlOperation {
    extension_op(table, advisory_applied_key(host_id), "true".to_string())
}

fn extension_op(table: &TableId, key: String, value: String) -> DdlOperation {
    DdlOperation::AlterTable {
        keyspace: table.keyspace.clone(),
        table: table.table.clone(),
        updates: Box::new(TableUpdates {
            params: None,
            add_columns: Vec::new(),
            drop_columns: Vec::new(),
            extensions: Some(HashMap::from([(key, value)])),
        }),
    }
}

/// The tables whose advisory this node has applied but not yet recorded.
#[must_use]
pub fn unacknowledged_advisories(
    snapshot: &ferrosa_schema::SchemaSnapshot,
    host_id: &Uuid,
) -> Vec<TableId> {
    let mut tables: Vec<TableId> = snapshot
        .tables
        .iter()
        .filter(|(_, meta)| {
            has_transaction_advisory(&meta.extensions)
                && !advisory_applied_by(&meta.extensions, host_id)
        })
        .map(|((ks, table), _)| TableId::new(ks, table))
        .collect();
    tables.sort_by(|a, b| (&a.keyspace, &a.table).cmp(&(&b.keyspace, &b.table)));
    tables
}

/// Record, through Raft, every advisory this node has applied and not yet
/// recorded. Reads this node's APPLIED schema, so a record is never ahead of
/// the apply it stands for. Returns how many were recorded.
///
/// # Errors
///
/// The first proposal that fails; the rest are retried on the next pass.
pub async fn acknowledge_applied_advisories(
    schema: &ferrosa_schema::Schema,
    ddl: &crate::DdlPath,
    host_id: &Uuid,
) -> crate::Result<usize> {
    let pending = unacknowledged_advisories(&schema.snapshot(), host_id);
    for table in &pending {
        ddl.execute(advisory_applied_op(table, host_id)).await?;
        tracing::info!(table = %table, %host_id, "recorded that this node applied the transaction advisory");
    }
    Ok(pending.len())
}

/// One range of the token space for the repair: tokens in
/// `[start, end)`, held by `replicas`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FenceRange {
    pub start: i64,
    pub end: i64,
    pub replicas: Vec<u64>,
}

/// Every range of the token space with the replicas that own it under
/// `strategy`.
///
/// A partition belongs to the first ring token at or after its own
/// (`TokenRing::replicas` walks clockwise from the partition's token), so
/// the range `(t_prev, t]` is owned by `t`'s replicas: as a half-open range,
/// `[t_prev + 1, t + 1)`. The wrap range `(t_last, MAX)` and `[MIN, t_0]`
/// belong to `t_0`. Like the rest of repair, the exclusive end cannot name
/// `i64::MAX` itself.
///
/// # Errors
///
/// A range with fewer replicas than the strategy places: a member is
/// joining, leaving or missing, and a repair would not reach every replica.
pub fn fence_ranges(
    ring: &TokenRing,
    strategy: &ReplicationStrategy,
) -> Result<Vec<FenceRange>, String> {
    let mut tokens: Vec<i64> = ring
        .node_ids()
        .into_iter()
        .flat_map(|id| ring.tokens_for_node(id))
        .collect();
    tokens.sort_unstable();
    tokens.dedup();
    let Some(&first) = tokens.first() else {
        return Err("the ring has no tokens".to_string());
    };
    let owner_end = |t: i64| t.saturating_add(1);
    let mut ranges = vec![(i64::MIN, owner_end(first), first)];
    for pair in tokens.windows(2) {
        ranges.push((owner_end(pair[0]), owner_end(pair[1]), pair[1]));
    }
    let last = *tokens.last().expect("non-empty");
    if owner_end(last) < i64::MAX {
        ranges.push((owner_end(last), i64::MAX, first));
    }
    ranges
        .into_iter()
        .filter(|(start, end, _)| start < end)
        .map(|(start, end, owner)| {
            let replicas = ring.replicas_for_strategy(owner, strategy);
            if replicas.len() < strategy.replication_factor() {
                return Err(format!(
                    "range [{start}, {end}) has {} of {} replicas; a member is not a settled \
                     replica",
                    replicas.len(),
                    strategy.replication_factor()
                ));
            }
            Ok(FenceRange {
                start,
                end,
                replicas,
            })
        })
        .collect()
}

/// Repair `table` so every replica of every range holds every write any of
/// them holds.
///
/// Per range, the first replica exchanges with each other replica in turn
/// (row by row, both directions, cell-level last-write-wins), twice: after
/// the first round the first replica holds the union, and the second round
/// gives it to every other replica. A quorum is all the proof needs; every
/// replica is what two rounds give.
///
/// The first replica need not be this node: `stores` maps every node to a
/// store, local or remote, and the exchange runs through this node.
///
/// # Errors
///
/// The first session that fails, or a replica with no store. Nothing is
/// skipped.
pub async fn repair_to_every_replica(
    table: &TableId,
    ranges: &[FenceRange],
    stores: &HashMap<u64, Arc<dyn RepairStore>>,
) -> Result<(), String> {
    const ROUNDS: usize = 2;
    for round in 1..=ROUNDS {
        for range in ranges {
            repair_range(table, range, stores)
                .await
                .map_err(|reason| format!("round {round} of {ROUNDS}: {reason}"))?;
        }
    }
    Ok(())
}

async fn repair_range(
    table: &TableId,
    range: &FenceRange,
    stores: &HashMap<u64, Arc<dyn RepairStore>>,
) -> Result<(), String> {
    let store_of = |node: u64| {
        stores
            .get(&node)
            .cloned()
            .ok_or_else(|| format!("no repair store for replica {node}"))
    };
    let (&first, peers) = range
        .replicas
        .split_first()
        .ok_or_else(|| format!("range [{}, {}) has no replica", range.start, range.end))?;
    let executor = crate::repair::LocalRepairExecutor {
        local: store_of(first)?,
        remotes: peers
            .iter()
            .map(|&peer| store_of(peer).map(|store| (peer, store)))
            .collect::<Result<_, _>>()?,
    };
    for &peer in peers {
        executor
            .run_session(table, range.start, range.end, peer)
            .await
            .map_err(|reason| {
                format!(
                    "range [{}, {}) between replicas {first} and {peer}: {reason}",
                    range.start, range.end
                )
            })?;
    }
    Ok(())
}

/// The production [`FencePorts`]: this node's applied schema, its ring, its
/// storage and the repair RPCs to every other member, and Raft for the
/// proposal.
pub struct ClusterFencePorts {
    pub schema: Arc<ferrosa_schema::Schema>,
    pub ddl_path: Arc<arc_swap::ArcSwap<crate::DdlPath>>,
    pub mode_controller: Arc<crate::ModeController>,
    pub engine: Arc<ferrosa_storage::StorageEngine>,
}

impl ClusterFencePorts {
    fn strategy_of(&self, table: &TableId) -> Result<ReplicationStrategy, String> {
        let snap = self.schema.snapshot();
        let keyspace = snap
            .keyspaces
            .get(&table.keyspace)
            .ok_or_else(|| format!("keyspace {} is not in the schema", table.keyspace))?;
        ReplicationStrategy::try_from(&keyspace.replication)
            .map_err(|e| format!("replication of {} is unreadable: {e}", table.keyspace))
    }

    fn stores(&self, ring: &TokenRing) -> Result<HashMap<u64, Arc<dyn RepairStore>>, String> {
        let peer_manager = self
            .mode_controller
            .peer_manager_arc()
            .ok_or_else(|| "the peer manager is not running".to_string())?;
        let me = self.mode_controller.host_id();
        let mut stores: HashMap<u64, Arc<dyn RepairStore>> = HashMap::new();
        for id in ring.node_ids() {
            let info = ring
                .get_node(id)
                .ok_or_else(|| format!("ring member {id} has no node record"))?;
            let store: Arc<dyn RepairStore> = if info.host_id == me {
                Arc::new(crate::repair::StorageEngineRepairStore::new(
                    self.engine.clone(),
                ))
            } else {
                Arc::new(crate::repair::RemoteRepairStore {
                    host_id: info.host_id,
                    peer_manager: peer_manager.clone(),
                })
            };
            stores.insert(id, store);
        }
        Ok(stores)
    }
}

#[async_trait]
impl FencePorts for ClusterFencePorts {
    fn extensions(&self, table: &TableId) -> Option<HashMap<String, String>> {
        self.schema
            .snapshot()
            .tables
            .get(&(table.keyspace.clone(), table.table.clone()))
            .map(|meta| meta.extensions.clone())
    }

    fn ring(&self) -> Result<Arc<TokenRing>, FenceError> {
        let ring = self
            .mode_controller
            .token_ring()
            .ok_or_else(|| FenceError::Ring("this node has no token ring".to_string()))?;
        for id in ring.node_ids() {
            let state = ring.get_node(id).map(|info| info.state);
            let settled = matches!(
                state,
                Some(crate::raft::NodeState::Normal | crate::raft::NodeState::Learner { .. })
            );
            if !settled {
                return Err(FenceError::Ring(format!(
                    "member {id} is {state:?}, not a settled replica"
                )));
            }
        }
        Ok(ring)
    }

    async fn repair_to_every_replica(
        &self,
        table: &TableId,
        ring: &TokenRing,
    ) -> Result<(), String> {
        let ranges = fence_ranges(ring, &self.strategy_of(table)?)?;
        let stores = self.stores(ring)?;
        repair_to_every_replica(table, &ranges, &stores).await
    }

    async fn propose(&self, op: DdlOperation) -> Result<(), String> {
        let ddl = self.ddl_path.load_full();
        if !matches!(&*ddl, crate::DdlPath::Cluster { .. }) {
            return Err(format!(
                "the DDL path is {}, not cluster; the fence opens only through Raft",
                ddl.kind()
            ));
        }
        ddl.execute(op).await.map_err(|e| e.to_string())
    }
}

/// How often the fence loop looks for an advisory to record or a fence to
/// open.
///
/// Short, because a transaction that set the advisory waits on the fence
/// ([`TRANSACTION_FENCE_WAIT`]). A pass on a node that is not the driver,
/// or on a table whose fence is open, reads the schema and does nothing else.
pub const FENCE_LOOP_INTERVAL: std::time::Duration = std::time::Duration::from_secs(2);

/// How long a cluster transaction waits for a closed fence to open before it
/// fails loud with `TransactionFenceClosed`. Under a driver's default 12 s
/// request timeout, so the client sees the named error, not a client-side
/// timeout. A fence whose repair takes longer keeps opening in the background
/// and the retry succeeds.
pub const TRANSACTION_FENCE_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// How often a waiting transaction re-reads the fence from its applied schema.
pub const TRANSACTION_FENCE_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// The node that drives a fence: the ring member with the lowest host id, so
/// one node repairs instead of every node at once. Every node still records
/// its own advisory, and every node's transactions read the fence from the
/// replicated schema.
#[must_use]
pub fn is_fence_driver(ring: &TokenRing, me: &Uuid) -> bool {
    member_host_ids(ring).iter().min() == Some(me)
}

/// The tables carrying the advisory whose fence is not open.
#[must_use]
pub fn closed_fences(snapshot: &ferrosa_schema::SchemaSnapshot) -> Vec<TableId> {
    let mut tables: Vec<TableId> = snapshot
        .tables
        .iter()
        .filter(|(_, meta)| {
            has_transaction_advisory(&meta.extensions)
                && !has_open_transaction_fence(&meta.extensions)
        })
        .map(|((ks, table), _)| TableId::new(ks, table))
        .collect();
    tables.sort_by(|a, b| (&a.keyspace, &a.table).cmp(&(&b.keyspace, &b.table)));
    tables
}

/// One pass of the fence loop: record this node's applied advisories, then,
/// on the driving node, drive every closed fence. Returns each closed table's
/// outcome on this pass.
pub async fn fence_pass(ports: &ClusterFencePorts) -> Vec<(TableId, Result<(), FenceError>)> {
    let ddl = ports.ddl_path.load_full();
    if !matches!(&*ddl, crate::DdlPath::Cluster { .. }) {
        return Vec::new();
    }
    let me = ports.mode_controller.host_id();
    if let Err(error) = acknowledge_applied_advisories(&ports.schema, &ddl, &me).await {
        tracing::warn!(%error, "recording this node's applied transaction advisories failed; retrying next pass");
    }
    let Some(ring) = ports.mode_controller.token_ring() else {
        return Vec::new();
    };
    if !is_fence_driver(&ring, &me) {
        return Vec::new();
    }
    let mut outcomes = Vec::new();
    for table in closed_fences(&ports.schema.snapshot()) {
        let outcome = drive_fence(ports, &table).await;
        outcomes.push((table, outcome));
    }
    outcomes
}

/// Run [`fence_pass`] every [`FENCE_LOOP_INTERVAL`] until `shutdown` flips.
/// A table's fence error is logged when it changes, not on every pass: the
/// loop retries every few seconds and a line per pass would bury the change.
pub fn spawn_fence_loop(
    ports: Arc<ClusterFencePorts>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut last: HashMap<TableId, String> = HashMap::new();
        let mut ticker = tokio::time::interval(FENCE_LOOP_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {}
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        tracing::info!("transaction fence loop stopping on shutdown");
                        return;
                    }
                    continue;
                }
            }
            for (table, outcome) in fence_pass(&ports).await {
                match outcome {
                    Ok(()) => {
                        last.remove(&table);
                    }
                    Err(error) => {
                        let text = error.to_string();
                        if last.get(&table) != Some(&text) {
                            tracing::warn!(table = %table, %error, "transaction fence still closed");
                            last.insert(table, text);
                        }
                    }
                }
            }
        }
    })
}

#[cfg(test)]
mod tests;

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

//! Verified data movement for membership changes (P0-2, P0-4).
//!
//! A membership change that moves replica ownership commits only after the
//! data it moves has landed and been verified. This module holds the pieces
//! that decide what must move and drive it, separate from the Raft and network
//! handles so each guard can be tested on its own:
//!
//! - [`DecommissionPlan`]: for a leaving node, which nodes become replicas of
//!   each token. It covers EVERY range the leaving node replicates, not only
//!   the ranges it is primary for, and it honours each keyspace's own
//!   replication strategy.
//! - [`stream_decommission_data`]: stream the leaving node's local partitions
//!   to every new owner. Each batch must come back verified (the receiver
//!   checked count and checksum and applied it). Any read error, stream error
//!   or short apply aborts the whole transfer.
//! - [`decommission_verified`]: `Leaving` → stream → `LeaveNode`. On any
//!   failure `LeaveNode` is not proposed and the node stays `Leaving`.
//! - [`bootstrap_verified`]: for a `Joining` node, a verified anti-entropy
//!   pull of every range it will replicate, from every current replica, then
//!   `RecordBootstrapComplete`, then `Normal`. On any failure nothing is
//!   recorded and the node stays `Joining`. The restart promote pass only
//!   promotes recorded joiners, and reruns this for an unrecorded local one.

// membership data movement: once per topology change.
#![allow(clippy::result_large_err)]

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};

use ferrosa_sstable::types::Partition;
use ferrosa_storage::column_layout::ColumnLayout;
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::TableId;

use crate::error::{ClusterError, Result};
use crate::raft::{DataMovementEvidence, NodeState, RaftOp};
use crate::ring::strategy::ReplicationStrategy;
use crate::ring::TokenRing;

use std::sync::Arc;
use std::time::Duration;

/// Partitions sent to one target per verified stream session.
///
/// Bounds the per-target buffer the decommission holds in memory. The
/// receiver also caps a session (50 000 mutations, 128 MiB); a batch of very
/// wide partitions that exceeds the byte cap is REJECTED by the receiver, which
/// aborts the decommission loudly rather than losing data.
pub const DECOMMISSION_BATCH_PARTITIONS: usize = 64;

/// Why a verified data movement did not complete. Every variant aborts the
/// membership change it guards.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataMovementError {
    /// The leaving node replicates `token` but no other node would replicate
    /// it after the change: the data would have nowhere to go.
    NoRemainingReplica { table: String, token: i64 },
    /// Reading the leaving node's local partitions failed.
    Read { table: String, error: String },
    /// Streaming a batch to `target` failed or was rejected by the receiver.
    Stream {
        table: String,
        target: u64,
        error: String,
    },
    /// The receiver confirmed fewer partitions than were sent.
    Unverified {
        table: String,
        target: u64,
        sent: u64,
        applied: u64,
    },
}

impl std::fmt::Display for DataMovementError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoRemainingReplica { table, token } => write!(
                f,
                "{table}: token {token} would have no replica after the change"
            ),
            Self::Read { table, error } => write!(f, "{table}: local read failed: {error}"),
            Self::Stream {
                table,
                target,
                error,
            } => write!(f, "{table}: stream to node {target} failed: {error}"),
            Self::Unverified {
                table,
                target,
                sent,
                applied,
            } => write!(
                f,
                "{table}: node {target} verified {applied} of {sent} partitions"
            ),
        }
    }
}

impl From<DataMovementError> for ClusterError {
    fn from(e: DataMovementError) -> Self {
        ClusterError::DataMovementUnverified(e.to_string())
    }
}

/// One table's local partitions and the columns their cells are numbered by.
pub struct TableScan {
    pub layout: Arc<ColumnLayout>,
    pub partitions: BoxStream<'static, ferrosa_common::Result<Partition>>,
}

impl TableScan {
    /// Open a scan of `table`. Opening it fixes its columns.
    pub fn open(storage: &StorageEngine, table: &TableId) -> ferrosa_common::Result<Self> {
        let (partitions, layout) =
            storage.read_with_layout(table, || Ok(storage.range_iter(table, None, None)))?;
        Ok(Self {
            layout,
            partitions: partitions.map(|p| p.map(Arc::unwrap_or_clone)).boxed(),
        })
    }
}

/// Sends a batch of one table's partitions to one target and returns how many
/// the target verified and applied.
///
/// Production: [`StreamSenderStreamer`]. Tests inject failures.
#[async_trait]
pub trait PartitionStreamer: Send + Sync {
    async fn stream(
        &self,
        target: u64,
        table: &TableId,
        layout: &ColumnLayout,
        partitions: Vec<Partition>,
    ) -> std::result::Result<u64, String>;
}

/// Proposes a membership op and waits for it to commit.
#[async_trait]
pub trait MembershipProposer: Send + Sync {
    async fn propose(&self, op: RaftOp) -> Result<()>;
}

#[async_trait]
impl MembershipProposer for crate::raft::FerrosRaft {
    /// NOTE (t_7dda9421): this impl still mints a fresh `schema_version`. A bare
    /// `openraft::Raft` handle holds no schema registry, so it cannot read the
    /// node's actual committed version, and the membership / data-movement ops
    /// it sends change no schema (the state machine's `schema_changed` gate
    /// ignores the value). Production callers in `ferrosa-cluster` now use
    /// [`ForwardingProposer`], which does carry the actual version; this impl is
    /// left for callers that hold only the raft handle. The smallest change that
    /// removes the mint entirely is a `schema_version: Uuid` parameter on
    /// [`MembershipProposer::propose`], threaded from the caller's `Schema`.
    async fn propose(&self, op: RaftOp) -> Result<()> {
        self.client_write(crate::raft::RaftCommand {
            op,
            schema_version: uuid::Uuid::new_v4(),
        })
        .await
        .map(|_| ())
        .map_err(|e| ClusterError::RaftError(e.to_string()))
    }
}

/// Replica sets before and after `leaving` departs.
#[derive(Debug, Clone)]
pub struct DecommissionPlan {
    leaving: u64,
    /// The ring with the leaving node counted as a replica (it is `Leaving`
    /// in the live ring, which `replicas()` skips).
    before: TokenRing,
    /// The ring with the leaving node removed.
    after: TokenRing,
}

impl DecommissionPlan {
    pub fn new(ring: &TokenRing, leaving: u64) -> Self {
        let mut before = ring.clone();
        before.set_node_state(leaving, NodeState::Normal);
        let mut after = ring.clone();
        after.remove_node(leaving);
        Self {
            leaving,
            before,
            after,
        }
    }

    /// Nodes that must receive the leaving node's copy of `token`: the
    /// replicas after the change that were not replicas before. Empty when the
    /// leaving node does not replicate `token`.
    pub fn targets(
        &self,
        table: &TableId,
        token: i64,
        strategy: &ReplicationStrategy,
    ) -> std::result::Result<Vec<u64>, DataMovementError> {
        let before = self.before.replicas_for_strategy(token, strategy);
        if !before.contains(&self.leaving) {
            return Ok(Vec::new());
        }
        let after = self.after.replicas_for_strategy(token, strategy);
        if after.is_empty() {
            return Err(DataMovementError::NoRemainingReplica {
                table: table.to_string(),
                token,
            });
        }
        Ok(after.into_iter().filter(|n| !before.contains(n)).collect())
    }

    /// Every node that receives data for `table` when the node leaves: the
    /// union of [`Self::targets`] over the ring ranges (replica sets are
    /// constant within a range, so a range's end token stands for all of it).
    /// A range the leaving node replicates that would be left with no replica
    /// is an error even if it holds no data.
    pub fn range_targets(
        &self,
        table: &TableId,
        strategy: &ReplicationStrategy,
    ) -> std::result::Result<std::collections::BTreeSet<u64>, DataMovementError> {
        let mut out = std::collections::BTreeSet::new();
        for end in self.range_ends() {
            out.extend(self.targets(table, end, strategy)?);
        }
        Ok(out)
    }

    fn range_ends(&self) -> Vec<i64> {
        let mut ends: Vec<i64> = self
            .before
            .node_ids()
            .into_iter()
            .flat_map(|n| self.before.tokens_for_node(n))
            .collect();
        ends.sort_unstable();
        ends.dedup();
        ends
    }

    /// Ring ranges (by their end token) the leaving node replicates under
    /// `strategy`. Reported as evidence: every one of them is covered by the
    /// transfer, whether or not it holds data.
    pub fn replicated_ranges(&self, strategy: &ReplicationStrategy) -> u64 {
        self.range_ends()
            .into_iter()
            .filter(|&t| {
                self.before
                    .replicas_for_strategy(t, strategy)
                    .contains(&self.leaving)
            })
            .count() as u64
    }
}

/// Stream every local partition of every table in `tables` to each node that
/// becomes its replica when the plan's node leaves.
///
/// One pass over the table per receiving node, each pass moving partitions
/// straight from the local scan into bounded batches of
/// [`DECOMMISSION_BATCH_PARTITIONS`] for that node. Partitions are never
/// copied for a second target and at most one batch is held at a time; the
/// price is one extra local scan per additional target (at most RF of them
/// per range).
///
/// All-or-nothing: the first read error, stream error, rejected session or
/// short apply returns an error and nothing further is sent. Batches already
/// delivered stay delivered (they are ordinary replica writes the new owner
/// will own anyway); the caller must not commit the membership change.
pub async fn stream_decommission_data<F>(
    plan: &DecommissionPlan,
    tables: &[(TableId, ReplicationStrategy)],
    scan: F,
    streamer: &dyn PartitionStreamer,
) -> std::result::Result<DataMovementEvidence, DataMovementError>
where
    F: Fn(&TableId) -> ferrosa_common::Result<TableScan>,
{
    let mut evidence = DataMovementEvidence::default();
    for (table, strategy) in tables {
        evidence.ranges += plan.replicated_ranges(strategy);
        for target in plan.range_targets(table, strategy)? {
            let read_failed = |e: ferrosa_common::Error| DataMovementError::Read {
                table: table.to_string(),
                error: e.to_string(),
            };
            let TableScan { layout, partitions } = scan(table).map_err(read_failed)?;
            let batches = partitions
                .map_err(read_failed)
                .try_filter_map(|partition| {
                    let keep = plan
                        .targets(table, partition.key.token.0, strategy)
                        .map(|targets| targets.contains(&target).then_some(partition));
                    async move { keep }
                })
                .try_chunks(DECOMMISSION_BATCH_PARTITIONS);
            futures::pin_mut!(batches);
            while let Some(batch) = batches.next().await {
                let batch = batch.map_err(|e| e.1)?;
                send_verified(streamer, target, table, &layout, batch, &mut evidence).await?;
            }
        }
    }
    Ok(evidence)
}

async fn send_verified(
    streamer: &dyn PartitionStreamer,
    target: u64,
    table: &TableId,
    layout: &ColumnLayout,
    batch: Vec<Partition>,
    evidence: &mut DataMovementEvidence,
) -> std::result::Result<(), DataMovementError> {
    let sent = batch.len() as u64;
    let applied = streamer
        .stream(target, table, layout, batch)
        .await
        .map_err(|error| DataMovementError::Stream {
            table: table.to_string(),
            target,
            error,
        })?;
    if applied != sent {
        return Err(DataMovementError::Unverified {
            table: table.to_string(),
            target,
            sent,
            applied,
        });
    }
    evidence.sessions += 1;
    evidence.partitions += sent;
    Ok(())
}

/// Decommission `node_id`: mark it `Leaving`, stream and verify its data, and
/// only then propose `LeaveNode`.
///
/// On a transfer failure `LeaveNode` is NOT proposed: the node stays `Leaving`
/// (out of `replicas()`, never promoted back by the restart pass) and keeps
/// all its data, and the error names what failed. Rerunning the decommission
/// restreams everything; the receivers apply with last-write-wins, so a
/// repeated batch is harmless.
pub async fn decommission_verified<F>(
    proposer: &dyn MembershipProposer,
    ring: &TokenRing,
    node_id: u64,
    tables: &[(TableId, ReplicationStrategy)],
    scan: F,
    streamer: &dyn PartitionStreamer,
) -> Result<DataMovementEvidence>
where
    F: Fn(&TableId) -> ferrosa_common::Result<TableScan>,
{
    proposer
        .propose(super::membership::decommission_drain_op(node_id))
        .await?;
    let plan = DecommissionPlan::new(ring, node_id);
    let evidence = match stream_decommission_data(&plan, tables, scan, streamer).await {
        Ok(evidence) => evidence,
        Err(e) => {
            DECOMMISSION_ABORTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::error!(
                node_id,
                error = %e,
                "decommission ABORTED: data movement was not verified; LeaveNode NOT \
                 proposed, the node stays Leaving and keeps its data. Fix the cause and \
                 rerun the decommission"
            );
            return Err(e.into());
        }
    };
    proposer.propose(RaftOp::LeaveNode { node_id }).await?;
    tracing::info!(
        node_id,
        sessions = evidence.sessions,
        ranges = evidence.ranges,
        partitions = evidence.partitions,
        "decommission complete: every replicated range streamed and verified, LeaveNode committed"
    );
    Ok(evidence)
}

/// The keyspace/table list a membership change must move (decommission and
/// bootstrap alike), each with its keyspace's replication strategy.
///
/// Includes `system_graph_<ks>` keyspaces (user data; the old code skipped
/// every keyspace starting with "system" and so dropped them) and excludes the
/// built-in system keyspaces, whose content is replicated through Raft. A
/// keyspace with no metadata or an unparseable strategy is an error: guessing
/// a replica set would stream to the wrong owners.
pub fn replicated_tables(
    snapshot: &ferrosa_schema::SchemaSnapshot,
) -> Result<Vec<(TableId, ReplicationStrategy)>> {
    let mut out = Vec::new();
    for (ks, tbl) in snapshot.tables.keys() {
        if !super::cluster::keyspace_needs_cluster_replay(ks) {
            continue;
        }
        let meta = snapshot.keyspaces.get(ks).ok_or_else(|| {
            ClusterError::DataMovementUnverified(format!(
                "table {ks}.{tbl} has no keyspace metadata; cannot compute its replicas"
            ))
        })?;
        let strategy = ReplicationStrategy::try_from(&meta.replication)
            .map_err(|e| ClusterError::DataMovementUnverified(format!("keyspace {ks}: {e}")))?;
        out.push((TableId::new(ks, tbl), strategy));
    }
    out.sort_by_key(|(table, _)| table.to_string());
    Ok(out)
}

/// Encode one partition as the row-stream wire mutation.
///
/// The single place a membership transfer turns a `Partition` into a
/// `StreamedMutation`. It uses the same encoder as rebalance and repair
/// streaming, so the static row and the partition deletion travel too (P0-3).
pub fn partition_to_streamed_mutation(
    table: &TableId,
    partition: Partition,
) -> std::result::Result<crate::streaming::StreamedMutation, String> {
    crate::streaming::StreamedMutation::from_partition(table.keyspace(), table.table(), &partition)
        .map_err(|e| {
            format!(
                "{table}: failed to encode partition {:?}: {e}",
                partition.key
            )
        })
}

/// Production [`PartitionStreamer`]: one row-stream session per batch, with
/// the receiver's `StreamEnd` verdict as the verification.
pub struct StreamSenderStreamer {
    pub peer_manager: std::sync::Arc<ferrosa_net::peer::PeerManager>,
    pub ring: std::sync::Arc<TokenRing>,
    /// openraft NodeId of the node sending (the leaving node).
    pub source_node: u64,
}

#[async_trait]
impl PartitionStreamer for StreamSenderStreamer {
    async fn stream(
        &self,
        target: u64,
        table: &TableId,
        layout: &ColumnLayout,
        partitions: Vec<Partition>,
    ) -> std::result::Result<u64, String> {
        let host_id = self
            .ring
            .get_node(target)
            .map(|n| n.host_id)
            .ok_or_else(|| format!("node {target} is not in the token ring"))?;
        let mutations = partitions
            .into_iter()
            .map(|p| partition_to_streamed_mutation(table, p))
            .collect::<std::result::Result<Vec<_>, String>>()?;
        let session_id = crate::streaming::new_session_id();
        crate::streaming::StreamSender::send_stream(
            crate::streaming::NumberedRows { layout, mutations },
            &self.peer_manager,
            host_id,
            session_id,
            (i64::MIN, i64::MAX),
            self.source_node,
            &crate::streaming::StreamConfig::default(),
        )
        .await
        .map_err(|e| e.to_string())
    }
}

/// Decommissions aborted because data movement was not verified. Exposed for
/// metrics; a non-zero value means a node is parked in `Leaving`.
pub static DECOMMISSION_ABORTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Bootstrap (P0-4): Joining -> verified pull of every owned range -> record ->
// Normal.
// ---------------------------------------------------------------------------

/// One verified pull: anti-entropy session between the joiner and `source`
/// over `[start, end)` of `table`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapSession {
    pub table: TableId,
    pub start: i64,
    pub end: i64,
    pub source: u64,
}

/// The half-open `[start, end)` segments that make up the ring range ending
/// at `ends[i]` (a token `t` belongs to the first ring token `>= t`).
///
/// The wrap range (after the last token, through `i64::MIN`, to the first
/// token) is split in two. `[start, end)` cannot express `i64::MAX` itself,
/// the same limit every repair session has; a partition at exactly that token
/// is not covered.
fn range_segments(ends: &[i64], i: usize) -> Vec<(i64, i64)> {
    let end = ends[i].saturating_add(1);
    if i > 0 {
        return vec![(ends[i - 1].saturating_add(1), end)];
    }
    let mut segments = vec![(i64::MIN, end)];
    let after_last = ends[ends.len() - 1].saturating_add(1);
    if after_last < i64::MAX {
        segments.push((after_last, i64::MAX));
    }
    segments
}

/// Every session a joining node must complete before it may be promoted: for
/// each table, each ring range the joiner will replicate once `Normal`, from
/// EVERY current replica of that range (writes taken at CL ONE may sit on any
/// one of them).
///
/// Returns the sessions and the number of ranges covered.
pub fn bootstrap_sessions(
    ring: &TokenRing,
    joiner: u64,
    tables: &[(TableId, ReplicationStrategy)],
) -> std::result::Result<(Vec<BootstrapSession>, u64), DataMovementError> {
    let mut target = ring.clone();
    target.set_node_state(joiner, NodeState::Normal);
    let mut ends: Vec<i64> = ring
        .node_ids()
        .into_iter()
        .flat_map(|n| ring.tokens_for_node(n))
        .collect();
    ends.sort_unstable();
    ends.dedup();

    let mut sessions = Vec::new();
    let mut ranges = 0u64;
    for (table, strategy) in tables {
        for (i, &end_token) in ends.iter().enumerate() {
            if !target
                .replicas_for_strategy(end_token, strategy)
                .contains(&joiner)
            {
                continue;
            }
            let sources: Vec<u64> = ring
                .replicas_for_strategy(end_token, strategy)
                .into_iter()
                .filter(|&n| n != joiner)
                .collect();
            if sources.is_empty() {
                return Err(DataMovementError::NoRemainingReplica {
                    table: table.to_string(),
                    token: end_token,
                });
            }
            ranges += 1;
            for (start, end) in range_segments(&ends, i) {
                sessions.extend(sources.iter().map(|&source| BootstrapSession {
                    table: table.clone(),
                    start,
                    end,
                    source,
                }));
            }
        }
    }
    Ok((sessions, ranges))
}

/// Run every bootstrap session. All-or-nothing: the first failed session is
/// returned and nothing is recorded.
///
/// Each session is a Merkle anti-entropy exchange
/// ([`crate::repair::SessionExecutor`]): both sides hash the range, and only
/// leaves whose hashes differ are streamed. A session that returns `Ok` has
/// compared the joiner's copy of the range against the source's, which is the
/// per-range checksum verification.
pub async fn verify_bootstrap(
    sessions: &[BootstrapSession],
    ranges: u64,
    executor: &dyn crate::repair::SessionExecutor,
) -> std::result::Result<DataMovementEvidence, DataMovementError> {
    let mut evidence = DataMovementEvidence {
        ranges,
        ..Default::default()
    };
    for s in sessions {
        let stats = executor
            .run_session(&s.table, s.start, s.end, s.source)
            .await
            .map_err(|error| DataMovementError::Stream {
                table: s.table.to_string(),
                target: s.source,
                error: format!("bootstrap session [{}, {}): {error}", s.start, s.end),
            })?;
        evidence.sessions += 1;
        evidence.partitions += stats.partitions_streamed_in;
    }
    Ok(evidence)
}

/// Fold only plans whose COMPLETE source set is identical over the full ring.
/// The plan and executor were built from one pinned ring/schema snapshot.
/// Partial coverage, gaps, differing tables or differing source sets retain
/// their exact sessions. Half-open MIN..MAX semantics are unchanged.
fn compact_full_ring_sources(sessions: Vec<BootstrapSession>) -> Vec<BootstrapSession> {
    let mut order: Vec<_> = (0..sessions.len()).collect();
    order.sort_unstable_by(|&a, &b| {
        let a = &sessions[a];
        let b = &sessions[b];
        (&a.table.keyspace, &a.table.table, a.source, a.start, a.end).cmp(&(
            &b.table.keyspace,
            &b.table.table,
            b.source,
            b.start,
            b.end,
        ))
    });
    let mut full: std::collections::HashMap<TableId, bool> = std::collections::HashMap::new();
    let mut group = 0;
    while group < order.len() {
        let first = &sessions[order[group]];
        let mut cursor = i64::MIN;
        let mut covered = true;
        let mut end = group;
        while end < order.len() {
            let session = &sessions[order[end]];
            if session.table != first.table || session.source != first.source {
                break;
            }
            if session.start > cursor {
                covered = false;
            }
            cursor = cursor.max(session.end);
            end += 1;
        }
        let complete = covered && cursor == i64::MAX;
        full.entry(first.table.clone())
            .and_modify(|all| *all &= complete)
            .or_insert(complete);
        group = end;
    }
    let mut emitted: std::collections::HashMap<TableId, std::collections::HashSet<u64>> =
        std::collections::HashMap::new();
    let mut compact = Vec::with_capacity(sessions.len());
    for mut session in sessions {
        if full.get(&session.table) == Some(&true) {
            if emitted
                .get(&session.table)
                .is_some_and(|sources| sources.contains(&session.source))
            {
                continue;
            }
            emitted
                .entry(session.table.clone())
                .or_default()
                .insert(session.source);
            session.start = i64::MIN;
            session.end = i64::MAX;
        }
        compact.push(session);
    }
    compact
}

/// Verify a joining replica's data and commit `RecordBootstrapComplete`.
/// This leaves it Joining so membership promotion can follow independently.
///
/// This is both the first bootstrap and its resumption after a restart. A
/// restart can cut a bootstrap off at any point; rerunning every session is
/// safe because anti-entropy converges (ranges already in sync cost one Merkle
/// comparison and move nothing). On any failure nothing is recorded and the
/// node stays `Joining`, out of `replicas()`.
pub async fn bootstrap_data_verified(
    proposer: &dyn MembershipProposer,
    ring: &TokenRing,
    joiner: u64,
    tables: &[(TableId, ReplicationStrategy)],
    executor: &dyn crate::repair::SessionExecutor,
) -> Result<DataMovementEvidence> {
    let outcome = match bootstrap_sessions(ring, joiner, tables) {
        Ok((sessions, ranges)) => {
            let sessions = compact_full_ring_sources(sessions);
            tracing::info!(
                joiner,
                sessions = sessions.len(),
                ranges,
                "verifying joining replica ranges"
            );
            verify_bootstrap(&sessions, ranges, executor).await
        }
        Err(e) => Err(e),
    };
    let evidence = match outcome {
        Ok(evidence) => evidence,
        Err(e) => {
            BOOTSTRAP_ABORTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::error!(
                joiner,
                error = %e,
                "bootstrap NOT verified; nothing recorded, the node stays Joining (out of \
                 replicas()) and is not promoted. It reruns on the next restart"
            );
            return Err(e.into());
        }
    };
    proposer
        .propose(RaftOp::RecordBootstrapComplete {
            node_id: joiner,
            evidence: evidence.clone(),
        })
        .await?;
    tracing::info!(
        joiner,
        sessions = evidence.sessions,
        ranges = evidence.ranges,
        partitions = evidence.partitions,
        "bootstrap data verified and recorded; membership promotion remains separate"
    );
    Ok(evidence)
}

pub use crate::raft_forward::LeaderRetry;

/// The joiner-local bootstrap's production schedule: retry until `budget` from
/// now, backing off 100 ms .. 2 s between attempts.
pub fn joiner_leader_retry(budget: Duration) -> LeaderRetry {
    LeaderRetry::within(budget, Duration::from_millis(100), Duration::from_secs(2))
}

/// Whether `e` means "no Raft leader could take the proposal right now": an
/// election is in progress, the forward target just stepped down, or the
/// leader was unreachable. A later attempt can succeed once a leader is
/// elected. Every other error is final.
fn is_leaderless(e: &ClusterError) -> bool {
    use crate::raft_forward::{FORWARD_LEADER_HOST_UNKNOWN, FORWARD_NO_LEADER};
    match e.kind() {
        crate::error::ClusterErrorKind::NotLeader { .. }
        | crate::error::ClusterErrorKind::Net(_) => true,
        crate::error::ClusterErrorKind::Internal(m) => {
            m.starts_with(FORWARD_NO_LEADER) || m.contains(FORWARD_LEADER_HOST_UNKNOWN)
        }
        // A forwarded proposal reached a node that was no longer leader; its
        // refusal comes back as openraft's ForwardToLeader text.
        crate::error::ClusterErrorKind::RaftError(m) => m.contains("has to forward request to"),
        _ => false,
    }
}

/// The joiner-local bootstrap (`membership_control::launch_bootstrap`): verify
/// this replica's data, then commit `RecordBootstrapComplete`.
///
/// The record must reach the Raft leader, and a joiner often proposes it during
/// an election (its own admission moves the voter set). A leaderless refusal is
/// therefore retried, re-running the whole verified bootstrap each time: it is
/// idempotent (anti-entropy converges, a range already in sync moves nothing),
/// so the record always carries evidence from the attempt that landed. Retries
/// stop at `retry.deadline`, which fails loud. Any other error fails on the
/// first attempt. Logging reports edges only: the first leaderless refusal and
/// the recovery (t_79b85264).
pub async fn joiner_bootstrap(
    proposer: &dyn MembershipProposer,
    ring: &TokenRing,
    joiner: u64,
    tables: &[(TableId, ReplicationStrategy)],
    executor: &dyn crate::repair::SessionExecutor,
    retry: LeaderRetry,
) -> Result<DataMovementEvidence> {
    crate::raft_forward::retry_while_leaderless(
        &format!("joiner bootstrap of node {joiner} (RecordBootstrapComplete)"),
        retry,
        is_leaderless,
        || bootstrap_data_verified(proposer, ring, joiner, tables, executor),
    )
    .await
}

/// Verify data, record completion, and promote the application replica.
/// Existing recovery callers retain their original verified promotion sequence.
pub async fn bootstrap_verified(
    proposer: &dyn MembershipProposer,
    ring: &TokenRing,
    joiner: u64,
    tables: &[(TableId, ReplicationStrategy)],
    executor: &dyn crate::repair::SessionExecutor,
) -> Result<DataMovementEvidence> {
    let evidence = bootstrap_data_verified(proposer, ring, joiner, tables, executor).await?;
    proposer
        .propose(RaftOp::SetNodeState {
            node_id: joiner,
            state: NodeState::Normal,
        })
        .await?;
    Ok(evidence)
}

/// Anti-entropy executor for a joiner's bootstrap: this node's storage as the
/// local side, every other ring member reachable over the repair RPCs.
pub fn bootstrap_executor(
    storage: std::sync::Arc<ferrosa_storage::engine::StorageEngine>,
    peer_manager: std::sync::Arc<ferrosa_net::peer::PeerManager>,
    ring: &TokenRing,
    local: u64,
) -> crate::repair::LocalRepairExecutor {
    let local_store: std::sync::Arc<dyn crate::repair::RepairStore> =
        std::sync::Arc::new(crate::repair::StorageEngineRepairStore::new(storage));
    let remotes = ring
        .node_ids()
        .into_iter()
        .filter(|&id| id != local)
        .filter_map(|id| {
            ring.get_node(id).map(|info| {
                let remote: std::sync::Arc<dyn crate::repair::RepairStore> =
                    std::sync::Arc::new(crate::repair::RemoteRepairStore {
                        host_id: info.host_id,
                        peer_manager: peer_manager.clone(),
                    });
                (id, remote)
            })
        })
        .collect();
    crate::repair::LocalRepairExecutor {
        local: local_store,
        remotes,
    }
}

/// Bootstraps that failed verification. A non-zero value means a node is
/// parked in `Joining`.
pub static BOOTSTRAP_ABORTS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// [`MembershipProposer`] that forwards to the Raft leader when this node is
/// not the leader. A joining node is rarely the leader, and a bare
/// `client_write` on a follower only returns a ForwardToLeader hint.
pub struct ForwardingProposer {
    pub raft: std::sync::Arc<crate::raft::FerrosRaft>,
    pub peer_manager: std::sync::Arc<ferrosa_net::peer::PeerManager>,
    pub ring: std::sync::Arc<arc_swap::ArcSwap<Option<std::sync::Arc<TokenRing>>>>,
    /// The node's CURRENT committed schema version, stamped on the membership /
    /// data-movement commands this proposer sends. Those operations change no
    /// schema, so they must carry the actual version, never a freshly minted
    /// random one (bug: schema_version diverges after restart, t_7dda9421).
    /// The caller reads it from the shared `Schema` it already holds.
    pub schema_version: uuid::Uuid,
}

#[async_trait]
impl MembershipProposer for ForwardingProposer {
    async fn propose(&self, op: RaftOp) -> Result<()> {
        let cmd = crate::raft::RaftCommand {
            op,
            schema_version: self.schema_version,
        };
        let outcome = match self.raft.client_write(cmd.clone()).await {
            Ok(_) => Ok(()),
            Err(e) => Err(crate::raft_forward::classify_client_write_error(&e)),
        };
        let ring = self.ring.clone();
        let pm = self.peer_manager.clone();
        crate::raft_forward::dispatch_propose_outcome(
            outcome,
            cmd,
            move |leader| {
                (**ring.load())
                    .as_ref()
                    .and_then(|r| r.get_node(leader).map(|n| n.host_id))
            },
            move |leader_uuid, cmd| async move {
                crate::raft_forward::forward_raft_command_to_leader(&pm, leader_uuid, cmd).await
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::Mutex as StdMutex;

    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, Token};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

    use crate::raft::NodeInfo;

    fn node(id: u64) -> NodeInfo {
        NodeInfo {
            host_id: uuid::Uuid::from_u128(id as u128),
            addr: format!("10.0.0.{id}:7000"),
            data_center: "dc1".into(),
            rack: "rack1".into(),
            state: NodeState::Normal,
            cql_broadcast: None,
        }
    }

    /// Decommission and bootstrap stream through this one encoder, so it must
    /// carry a partition's static row and partition deletion (P0-3), not only
    /// its clustered rows: without the deletion, rows the source deleted
    /// resurrect on the new owner.
    #[test]
    fn membership_transfer_encodes_static_row_and_partition_deletion() {
        use crate::partition_state_fixture as fx;
        let source = fx::source_partition();
        assert!(source.static_row.is_some() && !source.deletion.is_live());

        let mutation = partition_to_streamed_mutation(&fx::table_id(), source.clone()).unwrap();
        let decoded = crate::streaming::decode_partition_envelope(&mutation.row).unwrap();

        assert_eq!(
            decoded.deletion, source.deletion,
            "partition deletion dropped"
        );
        assert_eq!(decoded.static_row, source.static_row, "static row dropped");
        assert_eq!(decoded.rows.count(), source.rows.len());
    }

    /// Nodes 1..=4 with one token each at 100, 200, 300, 400. A token `t` is
    /// owned by the first ring token >= t, so with RF=2:
    /// - token 50  -> [1, 2]  (node 1 PRIMARY)
    /// - token 350 -> [4, 1]  (node 1 a NON-primary replica)
    /// - token 250 -> [3, 4]  (node 1 not a replica)
    fn four_node_ring(leaving: u64) -> TokenRing {
        let mut ring = TokenRing::new();
        for id in 1..=4u64 {
            ring.add_node(id, node(id));
            ring.assign_tokens(id, &[id as i64 * 100]);
        }
        ring.set_node_state(leaving, NodeState::Leaving);
        ring
    }

    fn rf2() -> ReplicationStrategy {
        ReplicationStrategy::Simple {
            replication_factor: 2,
        }
    }

    fn table() -> TableId {
        TableId::new("ks", "t")
    }

    fn partition(token: i64, key: &[u8]) -> Partition {
        Partition {
            key: DecoratedKey {
                token: Token(token),
                key: PartitionKey::new(key.to_vec()),
            },
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(0, CellValue::live(b"v".to_vec(), 1))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1),
            })],
        }
    }

    fn scan_yielding(items: Vec<ferrosa_common::Result<Partition>>) -> TableScan {
        TableScan {
            layout: Arc::new(crate::partition_state_fixture::layout()),
            partitions: futures::stream::iter(items).boxed(),
        }
    }

    fn scan_of(parts: Vec<Partition>) -> impl Fn(&TableId) -> ferrosa_common::Result<TableScan> {
        move |_| Ok(scan_yielding(parts.clone().into_iter().map(Ok).collect()))
    }

    /// Records every batch; fails (or under-applies) for one target if asked.
    #[derive(Default)]
    struct RecordingStreamer {
        sent: StdMutex<Vec<(u64, Vec<Vec<u8>>)>>,
        fail_target: Option<u64>,
        short_target: Option<u64>,
    }

    #[async_trait]
    impl PartitionStreamer for RecordingStreamer {
        async fn stream(
            &self,
            target: u64,
            _table: &TableId,
            _layout: &ColumnLayout,
            partitions: Vec<Partition>,
        ) -> std::result::Result<u64, String> {
            if self.fail_target == Some(target) {
                return Err("receiver rejected the stream: checksum mismatch".into());
            }
            let keys = partitions
                .iter()
                .map(|p| p.key.key.as_bytes().to_vec())
                .collect::<Vec<_>>();
            let n = keys.len() as u64;
            self.sent.lock().unwrap().push((target, keys));
            if self.short_target == Some(target) {
                return Ok(n - 1);
            }
            Ok(n)
        }
    }

    #[derive(Default)]
    struct RecordingProposer {
        ops: StdMutex<Vec<RaftOp>>,
    }

    #[async_trait]
    impl MembershipProposer for RecordingProposer {
        async fn propose(&self, op: RaftOp) -> Result<()> {
            self.ops.lock().unwrap().push(op);
            Ok(())
        }
    }

    impl RecordingProposer {
        fn proposed_leave(&self) -> bool {
            self.ops
                .lock()
                .unwrap()
                .iter()
                .any(|op| matches!(op, RaftOp::LeaveNode { .. }))
        }
    }

    fn sent_to(streamer: &RecordingStreamer, target: u64) -> Vec<Vec<u8>> {
        streamer
            .sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, _)| *t == target)
            .flat_map(|(_, keys)| keys.clone())
            .collect()
    }

    /// P0-2: a stream that fails for one range must NOT commit `LeaveNode`.
    /// The old code logged the failure and proposed `LeaveNode` anyway, so the
    /// range's only extra copy vanished with the node.
    #[tokio::test]
    async fn a_failed_stream_does_not_commit_leave_node() {
        let ring = four_node_ring(1);
        let proposer = RecordingProposer::default();
        // token 350's new owner is node 2; that stream fails.
        let streamer = RecordingStreamer {
            fail_target: Some(2),
            ..Default::default()
        };

        let result = decommission_verified(
            &proposer,
            &ring,
            1,
            &[(table(), rf2())],
            scan_of(vec![partition(50, b"a"), partition(350, b"b")]),
            &streamer,
        )
        .await;

        let err = result.expect_err("a failed stream must abort the decommission");
        assert!(
            matches!(err.kind(), crate::error::ClusterErrorKind::DataMovementUnverified(m) if m.contains("node 2")),
            "the error must name the failed target, got {err}"
        );
        assert!(
            !proposer.proposed_leave(),
            "LeaveNode must not be proposed after a failed stream: {:?}",
            proposer.ops.lock().unwrap()
        );
        assert!(
            matches!(
                proposer.ops.lock().unwrap().as_slice(),
                [RaftOp::SetNodeState {
                    node_id: 1,
                    state: NodeState::Leaving
                }]
            ),
            "the node must be left Leaving"
        );
    }

    /// P0-2: a range the leaving node replicates but is NOT primary for must be
    /// streamed to its new owner. The old code streamed only partitions whose
    /// primary owner was the leaving node, to a single target.
    #[tokio::test]
    async fn replica_ranges_are_streamed_not_only_primary_ranges() {
        let ring = four_node_ring(1);
        let proposer = RecordingProposer::default();
        let streamer = RecordingStreamer::default();

        let evidence = decommission_verified(
            &proposer,
            &ring,
            1,
            &[(table(), rf2())],
            scan_of(vec![
                partition(50, b"primary"),
                partition(350, b"replica"),
                partition(250, b"unrelated"),
            ]),
            &streamer,
        )
        .await
        .expect("a fully verified transfer must decommission");

        // token 50: [1,2] -> [2,3]: node 3 is the new owner.
        assert_eq!(sent_to(&streamer, 3), vec![b"primary".to_vec()]);
        // token 350: [4,1] -> [4,2]: node 2 is the new owner. This is the
        // non-primary replica range the old code never streamed.
        assert_eq!(sent_to(&streamer, 2), vec![b"replica".to_vec()]);
        assert!(
            sent_to(&streamer, 4).is_empty(),
            "node 4 already had its copy"
        );
        assert_eq!(evidence.partitions, 2);
        // Node 1 replicates the ranges ending at 100 (primary) and 400.
        assert_eq!(evidence.ranges, 2);
        assert!(proposer.proposed_leave(), "LeaveNode after verification");
    }

    /// A receiver that applies fewer partitions than were sent is not a
    /// verified transfer.
    #[tokio::test]
    async fn a_short_apply_does_not_commit_leave_node() {
        let ring = four_node_ring(1);
        let proposer = RecordingProposer::default();
        let streamer = RecordingStreamer {
            short_target: Some(3),
            ..Default::default()
        };

        let err = decommission_verified(
            &proposer,
            &ring,
            1,
            &[(table(), rf2())],
            scan_of(vec![partition(50, b"a"), partition(60, b"b")]),
            &streamer,
        )
        .await
        .expect_err("a short apply must abort");

        assert!(err.to_string().contains("verified 1 of 2"), "{err}");
        assert!(!proposer.proposed_leave());
    }

    /// A local read error aborts. The old code `continue`d past it, skipping
    /// the partition and still committing `LeaveNode`.
    #[tokio::test]
    async fn a_local_read_error_does_not_commit_leave_node() {
        let ring = four_node_ring(1);
        let proposer = RecordingProposer::default();
        let streamer = RecordingStreamer::default();
        let scan = |_: &TableId| {
            Ok(scan_yielding(vec![
                Ok(partition(50, b"a")),
                Err(ferrosa_common::Error::InvalidData("sstable corrupt".into())),
            ]))
        };

        let err = decommission_verified(&proposer, &ring, 1, &[(table(), rf2())], scan, &streamer)
            .await
            .expect_err("a read error must abort");

        assert!(err.to_string().contains("sstable corrupt"), "{err}");
        assert!(!proposer.proposed_leave());
    }

    /// The last replica of a range cannot leave: its data would have nowhere
    /// to go.
    #[tokio::test]
    async fn the_last_replica_cannot_leave() {
        let mut ring = TokenRing::new();
        ring.add_node(1, node(1));
        ring.assign_tokens(1, &[100]);
        let proposer = RecordingProposer::default();

        let err = decommission_verified(
            &proposer,
            &ring,
            1,
            &[(table(), rf2())],
            scan_of(vec![partition(50, b"a")]),
            &RecordingStreamer::default(),
        )
        .await
        .expect_err("leaving with no remaining replica must abort");

        assert!(err.to_string().contains("no replica"), "{err}");
        assert!(!proposer.proposed_leave());
    }

    // ---- bootstrap (P0-4) ----------------------------------------------

    /// Mock anti-entropy executor: records sessions, fails one source if asked.
    #[derive(Default)]
    struct RecordingExecutor {
        calls: StdMutex<Vec<(i64, i64, u64)>>,
        fail_source: Option<u64>,
    }

    #[async_trait]
    impl crate::repair::SessionExecutor for RecordingExecutor {
        async fn run_session(
            &self,
            _table: &TableId,
            range_start: i64,
            range_end: i64,
            peer: u64,
        ) -> std::result::Result<crate::repair::SessionStats, String> {
            if self.fail_source == Some(peer) {
                return Err("peer connection reset mid-stream".into());
            }
            self.calls
                .lock()
                .unwrap()
                .push((range_start, range_end, peer));
            Ok(crate::repair::SessionStats {
                partitions_streamed_in: 5,
                ..Default::default()
            })
        }
    }

    /// Nodes 1..=4 at tokens 100..=400, node 4 `Joining`. With RF=2 and node 4
    /// counted, node 4 replicates the ranges ending at 300 ((200,300] ->
    /// [3,4]) and 400 ((300,400] -> [4,1]).
    fn ring_with_joiner() -> TokenRing {
        let mut ring = TokenRing::new();
        for id in 1..=4u64 {
            ring.add_node(id, node(id));
            ring.assign_tokens(id, &[id as i64 * 100]);
        }
        ring.set_node_state(4, NodeState::Joining);
        ring
    }

    /// The plan covers every range the joiner will replicate, from every
    /// current replica of that range, and nothing else.
    #[test]
    fn bootstrap_plan_pulls_every_owned_range_from_every_current_replica() {
        let (sessions, ranges) =
            bootstrap_sessions(&ring_with_joiner(), 4, &[(table(), rf2())]).unwrap();

        let got: Vec<(i64, i64, u64)> = sessions
            .iter()
            .map(|s| (s.start, s.end, s.source))
            .collect();
        // (200,300]: current replicas [3,1]; (300,400]: current [1,2].
        assert_eq!(
            got,
            vec![(201, 301, 3), (201, 301, 1), (301, 401, 1), (301, 401, 2)],
        );
        assert_eq!(ranges, 2);
    }

    #[test]
    fn verification_bootstrap_compaction_preserves_wrap_gaps_and_sources() {
        let session = |source, start, end| BootstrapSession {
            table: table(),
            source,
            start,
            end,
        };
        let original = vec![
            session(1, 10, i64::MAX),
            session(2, i64::MIN, 0),
            session(1, i64::MIN, 10),
            session(2, 0, i64::MAX),
        ];
        let compact = compact_full_ring_sources(original.clone());
        assert_eq!(compact.len(), 2);
        let coverage = |sessions: &[BootstrapSession], token: i64| {
            sessions
                .iter()
                .filter(|s| s.start <= token && token < s.end)
                .map(|s| (s.table.clone(), s.source))
                .collect::<std::collections::HashSet<_>>()
        };
        for token in [i64::MIN, -1, 0, 9, 10, i64::MAX - 1, i64::MAX] {
            assert_eq!(
                coverage(&original, token),
                coverage(&compact, token),
                "half-open coverage at{token}"
            );
        }
        let gap = vec![session(1, i64::MIN, 0), session(1, 1, i64::MAX)];
        assert_eq!(
            compact_full_ring_sources(gap.clone()),
            gap,
            "a one-token gap cannot disappear"
        );
        let different_sources = vec![session(1, i64::MIN, i64::MAX), session(2, 0, i64::MAX)];
        assert_eq!(
            compact_full_ring_sources(different_sources.clone()),
            different_sources,
            "changing source sets cannot merge"
        );
        let mut different_tables = original;
        different_tables[0].table = TableId::new("other", "table");
        assert_eq!(
            compact_full_ring_sources(different_tables.clone()),
            different_tables,
            "coverage cannot cross table identity"
        );
    }

    #[tokio::test]
    async fn verification_bootstrap_full_ring_sessions_are_compacted() {
        let proposer = RecordingProposer::default();
        let executor = RecordingExecutor::default();
        let evidence = bootstrap_data_verified(
            &proposer,
            &ring_with_joiner(),
            4,
            &[(
                table(),
                ReplicationStrategy::Simple {
                    replication_factor: 5,
                },
            )],
            &executor,
        )
        .await
        .unwrap();
        assert_eq!(
            evidence.sessions, 3,
            "one full-ring verification per unchanged source identity set"
        );
        let calls = executor.calls.lock().unwrap();
        assert!(calls
            .iter()
            .all(|(start, end, _)| (*start, *end) == (i64::MIN, i64::MAX)));
        assert_eq!(
            calls
                .iter()
                .map(|(_, _, source)| *source)
                .collect::<std::collections::BTreeSet<_>>(),
            [1, 2, 3].into()
        );
        assert!(
            proposer
                .ops
                .lock()
                .unwrap()
                .iter()
                .all(|op| !matches!(op, RaftOp::SetNodeState { .. })),
            "data-only verification cannot promote"
        );
    }

    /// P0-4: a bootstrap that a failure cuts off records nothing and promotes
    /// nothing; the node stays `Joining`.
    #[tokio::test]
    async fn an_interrupted_bootstrap_records_nothing_and_does_not_promote() {
        let proposer = RecordingProposer::default();
        let executor = RecordingExecutor {
            fail_source: Some(2),
            ..Default::default()
        };

        let err = bootstrap_verified(
            &proposer,
            &ring_with_joiner(),
            4,
            &[(table(), rf2())],
            &executor,
        )
        .await
        .expect_err("a failed session must abort the bootstrap");

        assert!(err.to_string().contains("connection reset"), "{err}");
        assert!(
            proposer.ops.lock().unwrap().is_empty(),
            "nothing may be recorded or promoted: {:?}",
            proposer.ops.lock().unwrap()
        );
    }

    /// The verified path records completion BEFORE promoting, so a restart
    /// between the two finds the record and the promote pass finishes it.
    #[tokio::test]
    async fn a_verified_bootstrap_records_then_promotes() {
        let proposer = RecordingProposer::default();
        let executor = RecordingExecutor::default();

        let evidence = bootstrap_verified(
            &proposer,
            &ring_with_joiner(),
            4,
            &[(table(), rf2())],
            &executor,
        )
        .await
        .expect("all sessions succeed");

        assert_eq!(evidence.sessions, 4);
        assert_eq!(evidence.ranges, 2);
        assert_eq!(evidence.partitions, 20);
        let ops = proposer.ops.lock().unwrap();
        assert!(
            matches!(
                ops.as_slice(),
                [
                    RaftOp::RecordBootstrapComplete { node_id: 4, .. },
                    RaftOp::SetNodeState {
                        node_id: 4,
                        state: NodeState::Normal
                    }
                ]
            ),
            "record first, then promote: {ops:?}"
        );
    }

    /// A joiner that would own a range nobody else holds cannot be verified.
    #[tokio::test]
    async fn a_bootstrap_with_no_source_is_refused() {
        let mut ring = TokenRing::new();
        ring.add_node(4, node(4));
        ring.assign_tokens(4, &[400]);
        ring.set_node_state(4, NodeState::Joining);
        let proposer = RecordingProposer::default();

        let err = bootstrap_verified(
            &proposer,
            &ring,
            4,
            &[(table(), rf2())],
            &RecordingExecutor::default(),
        )
        .await
        .expect_err("no source replica must abort");
        assert!(err.to_string().contains("no replica"), "{err}");
        assert!(proposer.ops.lock().unwrap().is_empty());
    }

    /// Proposer that fails with scripted errors before it accepts, or forever.
    #[derive(Default)]
    struct ScriptedProposer {
        failures: StdMutex<std::collections::VecDeque<ClusterError>>,
        forever: Option<fn() -> ClusterError>,
        attempts: std::sync::atomic::AtomicUsize,
        ops: StdMutex<Vec<RaftOp>>,
    }

    #[async_trait]
    impl MembershipProposer for ScriptedProposer {
        async fn propose(&self, op: RaftOp) -> Result<()> {
            self.attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(make) = self.forever {
                return Err(make());
            }
            if let Some(e) = self.failures.lock().unwrap().pop_front() {
                return Err(e);
            }
            self.ops.lock().unwrap().push(op);
            Ok(())
        }
    }

    fn fast_retry(budget: Duration) -> LeaderRetry {
        LeaderRetry {
            deadline: tokio::time::Instant::now() + budget,
            base_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(20),
        }
    }

    /// t_79b85264: the merge-queue failure of
    /// `verification_membership_sequential_three_four_five_preserves_rf5_canary`.
    /// The joiner verified its data, then proposed `RecordBootstrapComplete`
    /// during an election: the leader it forwarded to had just stepped down and
    /// answered "has to forward request to: None, None". The bootstrap gave up
    /// for good, and admission waited on bootstrap_complete until it timed out.
    /// Every leaderless shape seen on that path must be retried until a leader
    /// takes the record.
    #[tokio::test]
    async fn joiner_bootstrap_retries_the_record_while_no_leader_is_reachable() {
        let proposer = ScriptedProposer {
            failures: StdMutex::new(
                [
                    ClusterError::Internal("raft forward: no leader currently elected".into()),
                    ClusterError::RaftError("has to forward request to: None, None".into()),
                    ClusterError::from(crate::error::ClusterErrorKind::NotLeader {
                        leader_id: None,
                    }),
                ]
                .into(),
            ),
            ..Default::default()
        };
        let evidence = joiner_bootstrap(
            &proposer,
            &ring_with_joiner(),
            4,
            &[(table(), rf2())],
            &RecordingExecutor::default(),
            fast_retry(Duration::from_secs(5)),
        )
        .await
        .expect("the record must land once a leader is reachable");
        assert_eq!(evidence.sessions, 4);
        assert_eq!(
            proposer.attempts.load(std::sync::atomic::Ordering::SeqCst),
            4,
            "three leaderless refusals, then the accepted record"
        );
        assert!(matches!(
            proposer.ops.lock().unwrap().as_slice(),
            [RaftOp::RecordBootstrapComplete { node_id: 4, .. }]
        ));
    }

    /// Negative control: a joiner that never reaches a leader fails loud,
    /// promptly, at its deadline. It does not spin past it.
    #[tokio::test]
    async fn joiner_bootstrap_without_any_leader_fails_at_its_deadline() {
        let proposer = ScriptedProposer {
            forever: Some(|| {
                ClusterError::from(crate::error::ClusterErrorKind::NotLeader { leader_id: None })
            }),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let err = joiner_bootstrap(
            &proposer,
            &ring_with_joiner(),
            4,
            &[(table(), rf2())],
            &RecordingExecutor::default(),
            fast_retry(Duration::from_millis(300)),
        )
        .await
        .expect_err("no leader ever: the bootstrap must fail");
        let waited = started.elapsed();
        assert!(
            err.to_string().contains("no reachable Raft leader"),
            "the error must name the cause: {err}"
        );
        assert!(
            waited >= Duration::from_millis(250) && waited < Duration::from_secs(3),
            "must retry until, and stop at, the deadline: waited {waited:?}"
        );
        assert!(proposer.attempts.load(std::sync::atomic::Ordering::SeqCst) > 1);
    }

    /// Negative control: a refusal that no leader change can fix is not
    /// retried. It surfaces on the first attempt.
    #[tokio::test]
    async fn joiner_bootstrap_does_not_retry_a_non_leader_error() {
        let proposer = ScriptedProposer {
            forever: Some(|| ClusterError::RaftError("Fatal: raft core stopped".into())),
            ..Default::default()
        };
        let err = joiner_bootstrap(
            &proposer,
            &ring_with_joiner(),
            4,
            &[(table(), rf2())],
            &RecordingExecutor::default(),
            fast_retry(Duration::from_secs(5)),
        )
        .await
        .expect_err("a fatal raft error must fail");
        assert!(err.to_string().contains("raft core stopped"), "{err}");
        assert_eq!(
            proposer.attempts.load(std::sync::atomic::Ordering::SeqCst),
            1
        );
    }

    /// The wrap range is covered on both sides of `i64::MIN`.
    #[test]
    fn the_wrap_range_is_split_into_two_segments() {
        assert_eq!(
            range_segments(&[100, 200], 0),
            vec![(i64::MIN, 101), (201, i64::MAX)]
        );
        assert_eq!(range_segments(&[100, 200], 1), vec![(101, 201)]);
        assert_eq!(
            range_segments(&[100], 0),
            vec![(i64::MIN, 101), (101, i64::MAX)]
        );
    }
}

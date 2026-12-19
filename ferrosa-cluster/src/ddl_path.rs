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

//! DDL path abstraction for runtime mode transitions.
//!
//! Parallels `WritePath` — the CQL router calls `DdlPath::execute()`
//! for all DDL operations. Swapped atomically via `ArcSwap`.
//! Responsibility: route each schema mutation through the authority for the
//! current deployment mode.
//! Correctness: formation buffering is explicitly bounded and saturated
//! producers fail immediately; the queue can never become an unbounded heap.
//! Last revised: 2026-09-27
//! Last changed: Coordinate table DDL with compaction cancellation and completion.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use uuid::Uuid;

use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_schema::Schema;
use ferrosa_storage::engine::StorageEngine;

use crate::error::{ClusterError, Result};
use crate::pair::ddl::{DdlCoordinator, DdlOperation};
use crate::raft::schema_applied::{self as ddl_wait, DdlVoters, PeerVoters};
use crate::raft::{FerrosRaft, RaftCommand, RaftOp};
use crate::system_table_writer::SystemTableWriter;

/// Build an index this node learned about from somewhere other than a CQL
/// session — a replicated `CREATE INDEX`, by any of the three DDL paths.
///
/// Only `ferrosa_cql::router::route_create_index` in `ferrosa-cql` wires an index into storage,
/// and it runs on the one node whose session received the statement. Every
/// other replica recorded the index in `Schema` and in `system_schema.indexes`
/// and built nothing, while `DropIndex` three arms down has always called
/// `engine.drop_index`. The planner reads the replicated schema, so it selects
/// the index on every node; a global index read fans out to all of them, and
/// the replicas that never built it either answered for their whole slice with
/// zero rows or refuse the read outright.
///
/// Registering is best-effort in one narrow sense only: a table this node has
/// not registered yet cannot take an index, and that is reported by
/// `register_index_in_engine` returning `Ok(false)` after logging why. A real
/// failure is returned, not swallowed.
pub fn build_replicated_index(
    engine: &Arc<StorageEngine>,
    idx: &ferrosa_schema::metadata::index::IndexMetadata,
    partition_key: &[String],
    site: &str,
) -> Result<()> {
    let Some(target_col) = idx.target_columns.first() else {
        tracing::warn!(
            keyspace = %idx.keyspace,
            table = %idx.table,
            index = %idx.name,
            "replicated CREATE INDEX has no target column — nothing to build"
        );
        return Ok(());
    };
    engine
        .register_index_in_engine(
            &ferrosa_storage::TableId::new(&idx.keyspace, &idx.table),
            ferrosa_storage::engine::IndexToRegister {
                index_name: &idx.name,
                index_type: idx.index_type,
                target_col,
                partition_key_columns: partition_key,
                filter_predicate: idx.filter_predicate.clone(),
                options: &idx.options,
                // Live DDL: a CREATE INDEX can outrun its CREATE TABLE on this
                // node, and the table is on its way.
                defer_until_table_exists: true,
                site,
            },
        )
        .map_err(ClusterError::Storage)?;
    Ok(())
}

/// Maximum schema operations retained while a node is forming a Raft group.
///
/// Clients already receive a retriable error in this state. This queue only
/// bridges operations that raced the path swap, so a small fixed bound is
/// sufficient and provides deterministic backpressure.
pub(crate) const FORMING_DDL_QUEUE_CAPACITY: usize = 128;

/// How long a DDL that arrives while this node is forming its Raft group waits
/// for the group to publish the replicated path before it is refused.
///
/// A node lists its peers (`system.peers`) as soon as they connect, but it only
/// publishes [`DdlPath::Cluster`] once a Raft leader is elected. A client that
/// treats "both peers listed" as ready therefore sends its first DDL into that
/// window. Measured: about half a second when the members start together, two
/// to three seconds when one starts a second late (forge t_0cfbb511). The bound
/// is several times the worst observed window and well under the formation
/// deadline (30 s by default), after which the node degrades and the path
/// changes anyway. Expiry is the evidence that formation is stuck: it is never a
/// reason to widen the bound.
pub const FORMING_DDL_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Re-check interval while a DDL waits out formation.
const FORMING_DDL_POLL: std::time::Duration = std::time::Duration::from_millis(20);

/// The DDL path a statement must run on, waiting out cluster formation.
///
/// Returns the live path at once unless it is [`DdlPath::Forming`]. While it is
/// forming, waits up to `bound` for the formation task to publish the outcome
/// (normally [`DdlPath::Cluster`]), then returns that. A DDL must never be run
/// on the forming path: it can neither commit there nor be told truthfully what
/// happened to it.
///
/// Fails with [`crate::error::ClusterErrorKind::DdlFormationInProgress`] when formation is still
/// running at `bound`: the DDL was not applied anywhere and the client must
/// retry. Both edges are logged — a wait that ended in a published path at
/// INFO, a refusal at WARN — so a slow formation shows up next to the DDL it
/// held.
pub async fn load_settled(
    swap: &arc_swap::ArcSwap<DdlPath>,
    bound: std::time::Duration,
) -> Result<Arc<DdlPath>> {
    let started = tokio::time::Instant::now();
    let deadline = started + bound;
    let mut path = swap.load_full();
    while matches!(*path, DdlPath::Forming { .. }) {
        if tokio::time::Instant::now() >= deadline {
            let waited_ms = started.elapsed().as_millis() as u64;
            let bound_ms = bound.as_millis() as u64;
            tracing::warn!(
                waited_ms,
                bound_ms,
                "DDL refused: this node is still forming its Raft group (no leader \
                 elected) after the DDL formation wait; the DDL was not applied"
            );
            return Err(ClusterError::from(
                crate::error::ClusterErrorKind::DdlFormationInProgress {
                    waited_ms,
                    bound_ms,
                },
            ));
        }
        tokio::time::sleep(FORMING_DDL_POLL).await;
        path = swap.load_full();
    }
    let waited = started.elapsed();
    if waited >= FORMING_DDL_POLL {
        tracing::info!(
            waited_ms = waited.as_millis() as u64,
            path = path.kind(),
            "DDL waited for cluster formation to publish the DDL path"
        );
    }
    Ok(path)
}

/// The active DDL path. Swapped atomically via `ArcSwap` when
/// the deployment mode changes (standalone → pair → cluster).
/// The relay a committed DDL uses to tell the OTHER data centers.
///
/// Implemented by `ModeController`. A trait rather than a concrete type so the
/// call site's contract — what a DDL does about a DC it could not reach — is
/// testable without a transport, which is the part that decides whether a client
/// is told its DDL succeeded.
#[async_trait::async_trait]
pub trait DdlRelay: Send + Sync {
    /// Unknown topology cannot certify a single-group transaction.
    fn has_remote_groups(&self) -> bool {
        true
    }

    /// Deliver this DDL to every remote DC, at the standard `cl` demands.
    async fn relay_committed_ddl(
        &self,
        op: &DdlOperation,
        cl: crate::consistency::ConsistencyLevel,
    ) -> crate::accord::cross_dc_dispatch::CrossDcOutcome;
}

pub enum DdlPath {
    /// Standalone: DDL applied directly to local schema + storage.
    Direct {
        schema: Arc<Schema>,
        engine: Arc<StorageEngine>,
    },
    /// Pair mode: DDL routed through DdlCoordinator (primary authority).
    Pair(Arc<DdlCoordinator>),
    /// Cluster mode: DDL proposed via Raft consensus.
    ///
    /// When this node is not the Raft leader, the operation is transparently
    /// forwarded to the current leader via [`PeerManager`] so that the CQL
    /// client never sees a `NotLeader` error.
    Cluster {
        raft: Arc<FerrosRaft>,
        /// PeerManager used to forward DDL to the Raft leader.
        peer_manager: Arc<PeerManager>,
        /// Maps openraft `u64` NodeId → ferrosa `Uuid` host_id.
        ///
        /// Shared with [`crate::raft::network::FerrosRaftNetworkFactory`]
        /// so that both the Raft transport and the DDL forwarding path use
        /// the same up-to-date mapping without a separate sync mechanism.
        node_map: Arc<RwLock<HashMap<u64, Uuid>>>,
        /// Tells the other data centers about a DDL this one committed.
        ///
        /// `None` when this controller has no relay handle (single-DC and pair
        /// modes): there is no other DC, so a committed DDL owes nobody.
        relay: Option<Arc<dyn DdlRelay>>,
    },
    /// Forming: cluster formation in progress.
    ///
    /// DDL operations are queued and replayed after Raft leader election
    /// in `transition_to_cluster`. The client receives a retriable error
    /// so it can retry after formation completes (FMEA F3).
    Forming {
        queue: tokio::sync::mpsc::Sender<DdlOperation>,
    },
    /// Degraded: peer lost, DDL rejected until operator promotes.
    Unavailable,
}

/// Reserved control field on authenticated Raft CREATE commands. Never
/// accept it from a client DDL operation or publish it in user metadata.
pub const PRIVATE_CREATE: &str = "\0ferrosa.pg.create";

#[derive(Clone)]
pub enum CreatePhase {
    Record(String),
    Prepare,
    Publish,
    Abort,
}

impl DdlPath {
    pub fn private_recovery_leader(&self) -> bool {
        let Self::Cluster { raft, .. } = self else {
            return false;
        };
        let rx = raft.metrics();
        let state = rx.borrow();
        state.current_leader == Some(state.id)
    }

    /// Stable lowercase name of the live path, for status endpoints.
    ///
    /// `Cluster` is the only path on which DDL is Raft-replicated. A node
    /// reports `mode = cluster` from the start of `transition_to_cluster` but
    /// stays on `Direct` until a Raft leader exists, so probes that need
    /// cluster-routed DDL must wait for `"cluster"` here, not for the mode.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Direct { .. } => "direct",
            Self::Pair(_) => "pair",
            Self::Cluster { .. } => "cluster",
            Self::Forming { .. } => "forming",
            Self::Unavailable => "unavailable",
        }
    }

    /// A single Raft group must confirm that every replica has installed
    /// the private layout before Accord can be asked to write its rows.
    pub async fn transactional_create(
        &self,
        mut table: Box<ferrosa_schema::TableMetadata>,
        phase: CreatePhase,
    ) -> std::result::Result<(), String> {
        let Self::Cluster {
            raft,
            peer_manager,
            node_map,
            relay,
        } = self
        else {
            return Err("transactional CREATE requires one settled Raft group".into());
        };
        if relay
            .as_ref()
            .is_some_and(|relay| relay.has_remote_groups())
        {
            return Err("transactional CREATE across Raft groups is unsupported".into());
        }
        let membership = raft.metrics().borrow().membership_config.clone();
        let me = raft.metrics().borrow().id;
        let voters = PeerVoters {
            peers: peer_manager,
            node_map,
        };
        let resolve = |id: u64| node_map.read().ok()?.get(&id).copied();
        for (id, _) in membership.membership().nodes() {
            if *id == me {
                continue;
            }
            let host = resolve(*id).ok_or_else(|| format!("unknown member {id}"))?;
            let caps = peer_manager
                .peer_capabilities(host)
                .await
                .unwrap_or_default();
            let needed = ferrosa_net::handshake::CAP_CREATE_RECOVERY
                | ferrosa_net::handshake::CAP_PRIVATE_CREATE
                | ferrosa_net::handshake::CAP_SCHEMA_APPLIED;
            if caps & needed != needed || !voters.reachable(*id).await {
                return Err(format!(
                    "member {id} is unavailable or cannot confirm private schema"
                ));
            }
        }
        let action = match phase {
            CreatePhase::Prepare => "open".to_owned(),
            CreatePhase::Record(value) => value,
            CreatePhase::Publish => "publish".to_owned(),
            CreatePhase::Abort => "abort".to_owned(),
        };
        if table
            .extensions
            .insert(PRIVATE_CREATE.into(), action)
            .is_some()
        {
            return Err("reserved schema field".into());
        }
        let op = DdlOperation::CreateTable(table);
        require_members_read_char_width(raft, peer_manager, node_map, &op)
            .await
            .map_err(|e| e.to_string())?;
        let index = match route_ddl(raft, &op, resolve, &voters, AfterCommit::Return)
            .await
            .map_err(|e| e.to_string())?
        {
            DdlRoute::Committed(i) => i,
            DdlRoute::Forward(host) => {
                forward_ddl_to_leader(Some((raft, &voters)), peer_manager, host, &op)
                    .await
                    .map_err(|e| e.to_string())?
            }
        };
        if membership != raft.metrics().borrow().membership_config {
            return Err("membership changed during transactional DDL".into());
        }
        ddl_wait::confirm_all_members(&voters, raft, index).await
    }

    /// Execute a DDL operation on the current path.
    ///
    /// - `Direct`: applies directly to local schema + storage.
    /// - `Pair`: routes through `DdlCoordinator` (primary authority).
    /// - `Cluster`: proposes via Raft `client_write`; if this node is not the
    ///   leader, transparently forwards the DDL to the leader via
    ///   [`PeerManager`] so the CQL client never sees a `NotLeader` error.
    /// - `Unavailable`: returns an error immediately.
    pub async fn execute(&self, op: DdlOperation) -> Result<()> {
        // DDL runs at a level that does not make the client wait on a WAN: the
        // local DC's agreement is the client's write, and a remote DC that is
        // owed the copy is counted for repair. A caller that needs every DC to
        // acknowledge before the client is told (EACH_QUORUM/ALL) uses
        // `execute_with_cl`.
        self.execute_with_cl(op, crate::consistency::ConsistencyLevel::Quorum)
            .await
    }

    /// Execute a DDL and deliver it to the other DCs at the standard `cl`
    /// demands.
    pub async fn execute_with_cl(
        &self,
        op: DdlOperation,
        cl: crate::consistency::ConsistencyLevel,
    ) -> Result<()> {
        if matches!(&op,DdlOperation::CreateTable(table) if table.extensions.contains_key(PRIVATE_CREATE))
            || matches!(&op,DdlOperation::AlterTable{updates,..} if updates.extensions.as_ref().is_some_and(|fields|fields.contains_key(PRIVATE_CREATE)))
        {
            return Err(ClusterError::Internal("reserved schema field".into()));
        }
        match self {
            Self::Direct { schema, engine } => {
                // Reuse DdlCoordinator's local-apply logic by constructing a
                // temporary coordinator with no peer.  The coordinator's
                // `apply_ddl_locally` is the canonical single-node DDL path.
                //
                // We do this inline rather than constructing a DdlCoordinator
                // (which requires a peer_host_id and peer_manager) by reusing
                // the same Schema/StorageEngine operations that DdlCoordinator
                // would perform.
                let pauses = pause_ddl_compactions(&op, schema, engine).await?;
                let schema = Arc::clone(schema);
                let engine = Arc::clone(engine);
                ferrosa_net::task_pool::TaskPool::current("ddl-direct")
                    .spawn_blocking(move || {
                        let _pauses = pauses;
                        apply_direct(&op, &schema, &engine)
                    })
                    .await
                    .await
                    .map_err(|error| {
                        ClusterError::Internal(format!("direct DDL task failed: {error}"))
                    })?
            }
            Self::Pair(coordinator) => coordinator.coordinate_ddl(op).await,
            Self::Cluster {
                raft,
                peer_manager,
                node_map,
                relay,
            } => {
                // Before anything is proposed or forwarded: a width no member
                // can lose (CL-102).
                require_members_read_char_width(raft, peer_manager, node_map, &op).await?;
                let resolve = |leader_node_id: u64| {
                    node_map
                        .read()
                        .expect("node_map lock poisoned")
                        .get(&leader_node_id)
                        .copied()
                };
                let voters = PeerVoters {
                    peers: peer_manager,
                    node_map,
                };
                let committed = match route_ddl(
                    raft,
                    &op,
                    resolve,
                    &voters,
                    AfterCommit::WaitForVoters,
                )
                .await
                {
                    // This node led: it has applied the DDL (client_write awaits
                    // that), and every other voter has applied it or was lost.
                    Ok(DdlRoute::Committed(_index)) => Ok(()),
                    // Forward to the leader; `forward_ddl_to_leader` then waits
                    // for THIS node and the other voters, so the client sees its
                    // own write wherever it reads next.
                    Ok(DdlRoute::Forward(uuid)) => {
                        forward_ddl_to_leader(Some((raft, &voters)), peer_manager, uuid, &op)
                            .await
                            .map(|_committed| ())
                    }
                    Err(e) => Err(e),
                };
                // Committed in THIS data center — that is the client's write.
                // The other DCs are told afterwards, one copy each, and only a
                // level that requires every DC can make that a failure here.
                committed?;
                relay_after_commit(relay.as_ref(), &op, cl).await
            }
            Self::Forming { queue } => {
                // Queue the operation for replay after leader election.
                // Still return an error to the client so they know to retry
                // (the DDL will be applied automatically but the client can't
                // observe the result until formation completes).
                match queue.try_send(op) {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                        return Err(ClusterError::Internal(
                            "DDL unavailable: cluster formation queue is full — retry shortly"
                                .into(),
                        ));
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                        tracing::error!("ddl: formation queue closed before path transition");
                        return Err(ClusterError::Internal(
                            "DDL unavailable: cluster formation queue closed — retry shortly"
                                .into(),
                        ));
                    }
                }
                Err(ClusterError::Internal(
                    "DDL unavailable: cluster formation in progress, will be applied after leader election — retry shortly".into(),
                ))
            }
            Self::Unavailable => Err(ClusterError::Internal(
                "DDL unavailable: peer lost, wait for operator action".into(),
            )),
        }
    }
}

// ---------------------------------------------------------------------------
// Direct (standalone) DDL
// ---------------------------------------------------------------------------

/// Apply a `DdlOperation` directly to the local schema and storage engine.
///
/// This mirrors [`DdlCoordinator::apply_ddl_locally`] exactly but does not
/// require constructing a coordinator (which needs a peer ID and PeerManager).
pub(crate) async fn pause_ddl_compactions(
    op: &DdlOperation,
    schema: &Schema,
    engine: &Arc<StorageEngine>,
) -> Result<Vec<ferrosa_storage::compaction::TableCompactionPause>> {
    let mut pauses = Vec::new();
    match op {
        DdlOperation::DropTable { keyspace, table } => {
            pauses.push(
                engine
                    .pause_table_compactions(
                        &ferrosa_storage::TableId::new(keyspace, table),
                        ferrosa_common::CancelReason::TableDropped,
                    )
                    .await
                    .map_err(ClusterError::Storage)?,
            );
        }
        DdlOperation::DropKeyspace(name) => {
            let snapshot = schema.snapshot();
            for (keyspace, table) in snapshot.tables.keys().filter(|(ks, _)| ks == name) {
                pauses.push(
                    engine
                        .pause_table_compactions(
                            &ferrosa_storage::TableId::new(keyspace, table),
                            ferrosa_common::CancelReason::TableDropped,
                        )
                        .await
                        .map_err(ClusterError::Storage)?,
                );
            }
        }
        _ => {}
    }
    Ok(pauses)
}

/// Read the complete resource permission set after an authorized mutation.
fn permission_poststate(
    schema: &Schema,
    role: &str,
    resource: &ferrosa_schema::Resource,
) -> Option<ferrosa_schema::GrantEntry> {
    schema
        .snapshot()
        .grants
        .get(role)?
        .iter()
        .find(|grant| grant.resource == *resource)
        .cloned()
}

/// Apply an authorized direct operation synchronously under the schema lifecycle fence.
///
/// Call from a blocking worker. The caller owns any required compaction pauses;
/// physical cleanup still refuses success if compactions have not drained. This
/// is shared by `DdlPath::execute` and CQL authorization jobs so their persisted
/// effects use the same implementation without retaining a lease across an await.
pub fn apply_direct(op: &DdlOperation, schema: &Schema, engine: &Arc<StorageEngine>) -> Result<()> {
    let _lifecycle = schema.lifecycle_write();
    match op {
        DdlOperation::CreateKeyspace(ks) => {
            schema
                .create_keyspace_internal(ks.clone())
                .map_err(|e| ClusterError::Internal(format!("create_keyspace: {e}")))?;
        }
        DdlOperation::DropKeyspace(name) => {
            let snap = schema.snapshot();
            schema
                .drop_keyspace_internal(name)
                .map_err(|e| ClusterError::Internal(format!("drop_keyspace: {e}")))?;
            for (keyspace, table) in snap.tables.keys().filter(|(keyspace, _)| keyspace == name) {
                let tid = ferrosa_storage::TableId::new(keyspace, table);
                engine
                    .unregister_table(&tid)
                    .map_err(ClusterError::Storage)?;
            }
        }
        DdlOperation::CreateTable(table) => {
            schema
                .create_table_internal(*table.clone())
                .map_err(|e| ClusterError::Internal(format!("create_table: {e}")))?;
            let storage_schema = table.to_storage_schema();
            let tid = ferrosa_storage::TableId::new(&table.keyspace, &table.name);
            engine
                .register_table(storage_schema.clone())
                .map_err(ClusterError::Storage)?;

            // Durability barrier, matching the direct CQL DDL path: the schema
            // record must be on disk before this operation reports success. A
            // follower applies the Raft entry and then acknowledges, so a kill
            // between the apply and a later maintenance tick would otherwise
            // leave a table the cluster believes exists with no durable local
            // record to rebuild it from after restart (t_0acc233d).
            //
            // `update_table_schema` flushes the (empty, for a new table) memtable
            // and persists the schema record. Errors propagate so the apply fails
            // loudly rather than committing an entry the node cannot honour.
            engine
                .update_table_schema(&tid, storage_schema)
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::DropTable { keyspace, table } => {
            schema
                .drop_table_internal(keyspace, table)
                .map_err(|e| ClusterError::Internal(format!("drop_table: {e}")))?;
            let tid = ferrosa_storage::TableId::new(keyspace, table);
            engine
                .unregister_table(&tid)
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::AlterKeyspace { name, updates } => {
            schema
                .alter_keyspace_internal(name, updates.clone())
                .map_err(|e| ClusterError::Internal(format!("alter_keyspace: {e}")))?;
        }
        DdlOperation::AlterTable {
            keyspace,
            table,
            updates,
        } => {
            schema
                .alter_table_internal(keyspace, table, *updates.clone())
                .map_err(|e| ClusterError::Internal(format!("alter_table: {e}")))?;
            // Propagate the post-ALTER column set to the storage engine so
            // flush builds the SerializationHeader with the correct column
            // list. See bug-sstable-writer-produces-zero-byte-rows-db.md.
            let snap = schema.snapshot();
            if let Some(tbl) = snap.tables.get(&(keyspace.clone(), table.clone())) {
                let tid = ferrosa_storage::TableId::new(keyspace, table);
                engine
                    .update_table_schema(&tid, tbl.to_storage_schema())
                    .map_err(ClusterError::Storage)?;
            }
        }
        DdlOperation::CreateRole(role) => {
            schema
                .create_role_internal(role.clone())
                .map_err(|e| ClusterError::Internal(format!("create_role: {e}")))?;
        }
        DdlOperation::AlterRole { name, updates } => {
            schema
                .alter_role_internal(name, updates.clone())
                .map_err(|e| ClusterError::Internal(format!("alter_role: {e}")))?;
        }
        DdlOperation::DropRole(name) => {
            schema
                .drop_role_internal(name)
                .map_err(|e| ClusterError::Internal(format!("drop_role: {e}")))?;
        }
        DdlOperation::Grant(entry) => {
            schema
                .grant_internal(entry.clone())
                .map_err(|e| ClusterError::Internal(format!("grant: {e}")))?;
            let poststate =
                permission_poststate(schema, &entry.role, &entry.resource).ok_or_else(|| {
                    ClusterError::Internal("grant poststate missing after mutation".into())
                })?;
            SystemTableWriter::new(Arc::clone(engine))
                .apply(
                    ferrosa_schema::system::persistence::SystemTableMutation::GrantUpdated(
                        poststate,
                    ),
                )
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::Revoke {
            role,
            resource,
            permission,
        } => {
            schema
                .revoke_internal(role, resource, permission)
                .map_err(|e| ClusterError::Internal(format!("revoke: {e}")))?;
            use ferrosa_schema::system::persistence::SystemTableMutation;
            let projection = match permission_poststate(schema, role, resource)
                .filter(|grant| !grant.permissions.is_empty())
            {
                Some(poststate) => SystemTableMutation::GrantUpdated(poststate),
                None => SystemTableMutation::PermissionRevoked {
                    role: role.clone(),
                    resource: resource.clone(),
                    permission: *permission,
                },
            };
            SystemTableWriter::new(Arc::clone(engine))
                .apply(projection)
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::GrantRole {
            member,
            granted_role,
        } => {
            schema
                .grant_role_internal(member, granted_role)
                .map_err(|e| ClusterError::Internal(format!("grant_role: {e}")))?;
            if let Some(role) = schema.snapshot().roles.get(member) {
                SystemTableWriter::new(Arc::clone(engine))
                    .apply(
                        ferrosa_schema::system::persistence::SystemTableMutation::RoleCreated(
                            role.clone(),
                        ),
                    )
                    .map_err(ClusterError::Storage)?;
            }
        }
        DdlOperation::RevokeRole {
            member,
            granted_role,
        } => {
            schema
                .revoke_role_internal(member, granted_role)
                .map_err(|e| ClusterError::Internal(format!("revoke_role: {e}")))?;
            if let Some(role) = schema.snapshot().roles.get(member) {
                SystemTableWriter::new(Arc::clone(engine))
                    .apply(
                        ferrosa_schema::system::persistence::SystemTableMutation::RoleCreated(
                            role.clone(),
                        ),
                    )
                    .map_err(ClusterError::Storage)?;
            }
        }
        DdlOperation::CreateIndex(idx) => {
            schema
                .create_index_internal(idx.clone())
                .map_err(|e| ClusterError::Internal(format!("create_index: {e}")))?;
            build_replicated_index(
                engine,
                idx,
                schema
                    .snapshot()
                    .tables
                    .get(&(idx.keyspace.clone(), idx.table.clone()))
                    .map(|t| t.partition_key.as_slice())
                    .unwrap_or(&[]),
                "replicated DDL",
            )?;
            SystemTableWriter::new(Arc::clone(engine))
                .apply(
                    ferrosa_schema::system::persistence::SystemTableMutation::IndexCreated(
                        idx.clone(),
                    ),
                )
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::DropIndex {
            keyspace,
            table,
            index,
        } => {
            schema
                .drop_index_internal(keyspace, table, index)
                .map_err(|e| ClusterError::Internal(format!("drop_index: {e}")))?;
            engine
                .drop_index(&ferrosa_storage::TableId::new(keyspace, table), index)
                .map_err(ClusterError::Storage)?;
            SystemTableWriter::new(Arc::clone(engine))
                .apply(
                    ferrosa_schema::system::persistence::SystemTableMutation::IndexDropped {
                        keyspace: keyspace.clone(),
                        table: table.clone(),
                        name: index.clone(),
                    },
                )
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::CreateType(ref udt) => {
            schema
                .create_type_internal(udt)
                .map_err(|e| ClusterError::Internal(format!("create_type: {e}")))?;
            SystemTableWriter::new(Arc::clone(engine))
                .apply(
                    ferrosa_schema::system::persistence::SystemTableMutation::TypeCreated(
                        udt.clone(),
                    ),
                )
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::DropType {
            ref keyspace,
            ref name,
        } => {
            schema
                .drop_type_internal(keyspace, name)
                .map_err(|e| ClusterError::Internal(format!("drop_type: {e}")))?;
            SystemTableWriter::new(Arc::clone(engine))
                .apply(
                    ferrosa_schema::system::persistence::SystemTableMutation::TypeDropped {
                        keyspace: keyspace.clone(),
                        name: name.clone(),
                    },
                )
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::CreateFunction(ref func) => {
            schema
                .create_function_internal(func)
                .map_err(|e| ClusterError::Internal(format!("create_function: {e}")))?;
            SystemTableWriter::new(Arc::clone(engine))
                .apply(
                    ferrosa_schema::system::persistence::SystemTableMutation::FunctionCreated(
                        func.clone(),
                    ),
                )
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::DropFunction {
            ref keyspace,
            ref name,
            ref arg_types,
        } => {
            schema
                .drop_function_internal(keyspace, name, arg_types)
                .map_err(|e| ClusterError::Internal(format!("drop_function: {e}")))?;
            SystemTableWriter::new(Arc::clone(engine))
                .apply(
                    ferrosa_schema::system::persistence::SystemTableMutation::FunctionDropped {
                        keyspace: keyspace.clone(),
                        name: name.clone(),
                        arg_types: arg_types.clone(),
                    },
                )
                .map_err(ClusterError::Storage)?;
        }
        DdlOperation::CreateAggregate(ref agg) => {
            schema
                .create_aggregate_internal(agg)
                .map_err(|e| ClusterError::Internal(format!("create_aggregate: {e}")))?;
        }
        DdlOperation::DropAggregate {
            ref keyspace,
            ref name,
            ref arg_types,
        } => {
            schema
                .drop_aggregate_internal(keyspace, name, arg_types)
                .map_err(|e| ClusterError::Internal(format!("drop_aggregate: {e}")))?;
        }
        DdlOperation::JoinNode(_) => {
            // Topology-only operation — not applied to local schema directly.
            // The leader handles this via client_write(RaftOp::JoinNode(..));
            // apply_direct is only called in standalone mode where there is
            // no cluster membership to update.
            return Ok(());
        }
    }
    schema.set_schema_version(Uuid::new_v4());
    Ok(())
}

// ---------------------------------------------------------------------------
// Leader forwarding
// ---------------------------------------------------------------------------

/// What a DDL that already committed in its own DC owes the other DCs.
///
/// One copy per remote DC is the relay's business; this is what the DDL's own
/// outcome means for the caller:
///
/// - no relay (single-DC / pair mode): there is no other DC, so nothing is owed.
/// - `Complete` / `SingleDc`: every remote DC has it, or there is none.
/// - `PendingLocally`: the level does not require a remote DC, so the client is
///   satisfied — the copy is owed and already counted for repair.
/// - `NotSatisfied`: the level DID require every DC and one did not take the
///   DDL. That must not be reported as success: the DDL is committed here and
///   missing there, and the operator has to know.
pub async fn relay_after_commit(
    relay: Option<&Arc<dyn DdlRelay>>,
    op: &DdlOperation,
    cl: crate::consistency::ConsistencyLevel,
) -> Result<()> {
    let Some(relay) = relay else {
        return Ok(());
    };
    match relay.relay_committed_ddl(op, cl).await {
        crate::accord::cross_dc_dispatch::CrossDcOutcome::NotSatisfied { missing, .. } => {
            Err(ClusterError::Internal(format!(
                "DDL committed in this data center but {} did not take it at {cl:?}: \
                 the schema is now divergent until that DC is repaired",
                missing.join(", ")
            )))
        }
        crate::accord::cross_dc_dispatch::CrossDcOutcome::Complete(_)
        | crate::accord::cross_dc_dispatch::CrossDcOutcome::PendingLocally { .. }
        | crate::accord::cross_dc_dispatch::CrossDcOutcome::SingleDc => Ok(()),
    }
}

/// Forward a [`DdlOperation`] to the Raft leader node.
///
/// Serialises `op` with JSON (reusing the pair-mode DDL wire format),
/// sends it as [`Message::PairDdlForward`] on [`Lane::Data`], and waits for
/// [`Message::PairDdlAck`].  The leader runs a
/// [`ClusterDdlForwardHandler`] that calls `execute_via_raft` locally —
/// since the leader is the Raft leader, the proposal succeeds immediately.
/// Returns the committed Raft log index of the applied DDL (or `0` if the leader
/// returned a legacy empty ack), so chained forwards can relay it.
///
/// Pass `client = Some(..)` on the **client DDL path**: once the leader has
/// committed the DDL, this node waits until it has applied it itself (same-node
/// read-your-writes) and until every other voter has applied it or was lost
/// ([`ddl_wait::confirm_applied`]). Neither wait has a time limit. The
/// leader's handler does not wait for the voters, so the forward's own lane
/// deadline covers only the commit. Membership/bootstrap forwards (JoinNode,
/// schema hand-off) pass `None` — they have no waiting client and may lack a
/// usable local raft.
///
/// A forward that may have reached the leader and got no answer (a lane
/// timeout, a dropped connection) fails as
/// [`crate::error::ClusterErrorKind::DdlOutcomeUnknown`]: the leader may have
/// committed it.
pub(crate) async fn forward_ddl_to_leader(
    client: Option<(&FerrosRaft, &dyn DdlVoters)>,
    peer_manager: &PeerManager,
    leader_uuid: Uuid,
    op: &DdlOperation,
) -> Result<u64> {
    // Borrowed, never taken: a caller on the commit path relays the SAME
    // operation to the other DCs after forwarding it, and this function only
    // serialises it -- an owned parameter forces a whole-operation clone at
    // every site for no reason.
    let body = op.to_bytes()?;
    let resp = match peer_manager
        .send(
            leader_uuid,
            Message::PairDdlForward(body.clone()),
            Lane::Data,
        )
        .await
    {
        Ok(resp) => resp,
        Err(e)
            if e.to_string().contains("unknown peer")
                || e.to_string().contains("no connection pool") =>
        {
            let addr = peer_manager.peer_addr(leader_uuid).await.ok_or_else(|| {
                ClusterError::Internal(format!(
                    "DDL forwarding failed: missing address for leader {leader_uuid}"
                ))
            })?;
            peer_manager
                .ensure_peer(leader_uuid, &addr)
                .await
                .map_err(ClusterError::Net)?;
            peer_manager
                .send(leader_uuid, Message::PairDdlForward(body), Lane::Data)
                .await
                .map_err(|e| forward_failure(op, e))?
        }
        Err(e) => return Err(forward_failure(op, e)),
    };

    match resp {
        Message::PairDdlAck(bytes) => {
            // The leader returns the committed Raft log index of the DDL (8-byte
            // big-endian). Before acking the client, wait for THIS node's state
            // machine to apply up to that index, so a following DML on the same
            // connection observes the schema change (same-node read-your-writes).
            // Older acks carry an empty payload — skip the wait for those.
            let committed = if bytes.len() >= 8 {
                u64::from_be_bytes(
                    bytes[..8]
                        .try_into()
                        .expect("slice of length 8 converts to [u8; 8]"),
                )
            } else {
                0
            };
            if let (Some((raft, voters)), true) = (client, committed > 0) {
                wait_after_forward(raft, voters, committed).await;
            }
            Ok(committed)
        }
        other => Err(ClusterError::Internal(format!(
            "unexpected response from leader during DDL forward: {:?}",
            other.msg_type()
        ))),
    }
}

/// A forward that failed. Before the request left this node (the lane is
/// reconnecting) or with the leader's own refusal, the error stands as it is.
/// Otherwise the leader may have received it and committed it, so the outcome
/// is unknown.
fn forward_failure(op: &DdlOperation, e: ferrosa_net::error::NetError) -> ClusterError {
    use ferrosa_net::error::NetErrorKind;
    match e.kind() {
        NetErrorKind::Reconnecting | NetErrorKind::RemoteHandlerFailed { .. } => {
            ClusterError::Net(e)
        }
        _ => {
            tracing::error!(
                operation = %ddl_op_target(op),
                error = %e,
                "ddl: the forwarded DDL got no answer from the leader; its outcome is unknown"
            );
            ClusterError::from(crate::error::ClusterErrorKind::DdlOutcomeUnknown {
                operation: ddl_op_target(op),
                reason: format!("the forward to the leader got no answer: {e}"),
            })
        }
    }
}

/// After the leader committed a forwarded DDL: wait until this node has applied
/// it, then until the other voters have. The first wait ends early only when
/// this node loses its majority, and then it cannot learn of the commit; the
/// DDL is committed all the same, so the client is still told so.
async fn wait_after_forward(raft: &FerrosRaft, voters: &dyn DdlVoters, committed: u64) {
    tokio::select! {
        applied = ddl_wait::wait_for_own_apply(raft, committed) => {
            if !applied {
                tracing::warn!(committed, "ddl: Raft stopped before this node applied the DDL");
                return;
            }
        }
        reason = ddl_wait::majority_lost(voters, raft) => {
            tracing::warn!(
                committed,
                %reason,
                "ddl: committed, but this node lost its majority before applying it; a read \
                 through this node may use the old schema until it returns"
            );
            return;
        }
    }
    ddl_wait::confirm_applied(voters, raft, committed).await;
}

// ---------------------------------------------------------------------------
// Cluster (Raft) DDL
// ---------------------------------------------------------------------------

/// Convert a [`DdlOperation`] to the equivalent [`RaftCommand`].
///
/// The leader generates a fresh `schema_version` UUID here so that all
/// followers replicate exactly the same version after applying the log entry.
/// Borrows the operation: the caller (the commit path) still needs it to relay
/// the same operation to the other DCs, and only the payload the command owns
/// is cloned here -- one field, not the whole operation.
fn ddl_op_to_raft_command(op: &DdlOperation) -> RaftCommand {
    let raft_op = match op {
        DdlOperation::CreateKeyspace(ks) => RaftOp::CreateKeyspace(ks.clone()),
        DdlOperation::DropKeyspace(name) => RaftOp::DropKeyspace(name.clone()),
        DdlOperation::CreateTable(table) => RaftOp::CreateTable(table.clone()),
        DdlOperation::DropTable { keyspace, table } => RaftOp::DropTable {
            keyspace: keyspace.clone(),
            table: table.clone(),
        },
        DdlOperation::AlterKeyspace { name, updates } => RaftOp::AlterKeyspace {
            name: name.clone(),
            updates: updates.clone(),
        },
        DdlOperation::AlterTable {
            keyspace,
            table,
            updates,
        } => RaftOp::AlterTable {
            keyspace: keyspace.clone(),
            table: table.clone(),
            updates: updates.clone(),
        },
        DdlOperation::CreateRole(role) => RaftOp::CreateRole(role.clone()),
        DdlOperation::AlterRole { name, updates } => RaftOp::AlterRole {
            name: name.clone(),
            updates: updates.clone(),
        },
        DdlOperation::DropRole(name) => RaftOp::DropRole(name.clone()),
        DdlOperation::Grant(entry) => RaftOp::Grant(entry.clone()),
        DdlOperation::Revoke {
            role,
            resource,
            permission,
        } => RaftOp::Revoke {
            role: role.clone(),
            resource: resource.clone(),
            permission: *permission,
        },
        DdlOperation::GrantRole {
            member,
            granted_role,
        } => RaftOp::GrantRole {
            member: member.clone(),
            granted_role: granted_role.clone(),
        },
        DdlOperation::RevokeRole {
            member,
            granted_role,
        } => RaftOp::RevokeRole {
            member: member.clone(),
            granted_role: granted_role.clone(),
        },
        DdlOperation::CreateIndex(idx) => RaftOp::CreateIndex(idx.clone()),
        DdlOperation::DropIndex {
            keyspace,
            table,
            index,
        } => RaftOp::DropIndex {
            keyspace: keyspace.clone(),
            table: table.clone(),
            index: index.clone(),
        },
        DdlOperation::CreateType(udt) => RaftOp::CreateType(udt.clone()),
        DdlOperation::DropType { keyspace, name } => RaftOp::DropType {
            keyspace: keyspace.clone(),
            name: name.clone(),
        },
        DdlOperation::CreateFunction(func) => RaftOp::CreateFunction(func.clone()),
        DdlOperation::DropFunction {
            keyspace,
            name,
            arg_types,
        } => RaftOp::DropFunction {
            keyspace: keyspace.clone(),
            name: name.clone(),
            arg_types: arg_types.clone(),
        },
        DdlOperation::CreateAggregate(agg) => RaftOp::CreateAggregate(agg.clone()),
        DdlOperation::DropAggregate {
            keyspace,
            name,
            arg_types,
        } => RaftOp::DropAggregate {
            keyspace: keyspace.clone(),
            name: name.clone(),
            arg_types: arg_types.clone(),
        },
        DdlOperation::JoinNode(node_info) => RaftOp::JoinNode(node_info.clone()),
    };
    RaftCommand {
        op: raft_op,
        schema_version: Uuid::new_v4(),
    }
}

/// Invariant: a DROP that this node could not apply must fail loud to the
/// client, never be reported as done.
///
/// Propose a DDL operation through Raft consensus.
///
/// On success this node has applied the command; with
/// [`AfterCommit::WaitForVoters`] every other voter has applied it too, or was
/// lost, or runs an older build ([`crate::raft::schema_applied`]). No wait
/// here has a time limit.
///
/// On `ForwardToLeader` the caller receives [`crate::error::ClusterErrorKind::NotLeader`] with
/// the leader hint. The [`DdlPath::Cluster`] arm in `execute()` catches this
/// and transparently forwards the request to the leader instead of propagating
/// the error to the CQL client.
///
/// On an apply that was committed but refused on the applying node (the state
/// machine folds a storage failure into `RaftResponse::Error`), this returns an
/// error: a DROP that did not take effect must not be reported as success.
/// Where a DDL went once a Raft leader was found for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DdlRoute {
    /// This node led and committed it at this log index.
    Committed(u64),
    /// Another node leads; forward the DDL to this host.
    Forward(Uuid),
}

/// Smallest wait for a Raft leader a DDL gets before it fails. Nothing has been
/// proposed while it runs, so its expiry is a true "not committed, retry".
const DDL_LEADER_WAIT_FLOOR: std::time::Duration = std::time::Duration::from_secs(5);

/// What a commit waits for after this node has applied it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterCommit {
    /// Nothing more: an internal caller (schema hand-off, a forwarded DDL whose
    /// forwarding node waits for the voters itself).
    Return,
    /// Every other voter applies it, is lost, or runs an older build.
    WaitForVoters,
}

/// How long a DDL waits for a Raft leader: `DDL_LEADER_WAIT_FLOOR`, or two
/// election timeouts (a lapsed lease plus one election) when the configured
/// elections are slower than that.
pub fn ddl_leader_wait(raft: &FerrosRaft) -> std::time::Duration {
    let two_elections =
        std::time::Duration::from_millis(raft.config().election_timeout_max.saturating_mul(2));
    DDL_LEADER_WAIT_FLOOR.max(two_elections)
}

/// Propose `op` on this node, or find the leader to forward it to, waiting a
/// bounded time ([`ddl_leader_wait`]) for a leader to be elected.
///
/// Only refusals that prove nothing was proposed are retried: this node is not
/// the leader and either no leader is elected yet (an election is in progress,
/// as when a fault schedule pauses a node) or the named leader's host id is not
/// in `resolve` yet. Those used to fail the DDL at once with "DDL forwarding
/// failed: no Raft leader elected yet" (t_79b85264). A proposal that reached a
/// leader is never retried here: its failure (for example
/// [`crate::error::ClusterErrorKind::DdlProposalNotAgreed`]) is returned as is. When no leader
/// appears within the bound the DDL fails with an error naming DDL forwarding.
pub async fn route_ddl_to_leader(
    raft: &FerrosRaft,
    op: &DdlOperation,
    resolve: impl Fn(u64) -> Option<Uuid>,
    voters: &dyn DdlVoters,
) -> Result<DdlRoute> {
    route_ddl(raft, op, resolve, voters, AfterCommit::Return).await
}

/// [`route_ddl_to_leader`], waiting as `after` says when this node commits it.
async fn route_ddl(
    raft: &FerrosRaft,
    op: &DdlOperation,
    resolve: impl Fn(u64) -> Option<Uuid>,
    voters: &dyn DdlVoters,
    after: AfterCommit,
) -> Result<DdlRoute> {
    let retry = crate::raft_forward::LeaderRetry::within(
        ddl_leader_wait(raft),
        std::time::Duration::from_millis(20),
        std::time::Duration::from_millis(500),
    );
    let attempt = || async {
        match (commit_ddl(raft, op, voters, after).await).map_err(ClusterError::into_kind) {
            Ok(index) => Ok(DdlRoute::Committed(index)),
            Err(crate::error::ClusterErrorKind::NotLeader {
                leader_id: Some(leader),
            }) => resolve(leader)
                .map(DdlRoute::Forward)
                // The leader's host id is not known here yet: nothing was
                // proposed, so this is retried like a missing leader.
                .ok_or(ClusterError::from(
                    crate::error::ClusterErrorKind::NotLeader {
                        leader_id: Some(leader),
                    },
                )),
            Err(other) => Err(other.into()),
        }
    };
    crate::raft_forward::retry_while_leaderless(
        &format!("DDL forwarding failed for {}", ddl_op_target(op)),
        retry,
        |e| matches!(e.kind(), crate::error::ClusterErrorKind::NotLeader { .. }),
        attempt,
    )
    .await
}

/// Commit `op` on this node for an internal caller: no wait for the other
/// voters afterwards.
#[doc(hidden)]
pub async fn execute_via_raft(
    raft: &FerrosRaft,
    op: &DdlOperation,
    voters: &dyn DdlVoters,
) -> Result<u64> {
    commit_ddl(raft, op, voters, AfterCommit::Return).await
}

/// Commit `op` on this node, then wait as `after` says. No wait has a time
/// limit; each ends on an event ([`crate::raft::schema_applied`]).
///
/// - Fewer voters than a majority reachable BEFORE proposing:
///   [`crate::error::ClusterErrorKind::DdlProposalNotAgreed`]. Nothing entered
///   the log, so the client may retry.
/// - The proposal is in the log and the majority is lost:
///   [`crate::error::ClusterErrorKind::DdlOutcomeUnknown`]. It may still
///   commit once the voters return, so it is never reported as "not
///   committed", nor as done.
/// - A leadership change answers through `client_write` itself: the entry
///   either applies here (committed) or is truncated by the new leader
///   (`ForwardToLeader`: never committed, retried through the new leader).
async fn commit_ddl(
    raft: &FerrosRaft,
    op: &DdlOperation,
    voters: &dyn DdlVoters,
    after: AfterCommit,
) -> Result<u64> {
    // Name the statement for the failure path before the op is consumed: a DDL
    // that cannot be committed has to say which statement was left unconfirmed.
    let operation = ddl_op_target(op);
    if let Some((required, alive)) = ddl_wait::majority_unreachable(voters, raft).await {
        tracing::error!(
            operation = %operation,
            quorum_required = required,
            quorum_reachable = alive,
            "DDL not proposed: fewer voters than a majority are reachable; failing retryably"
        );
        return Err(ClusterError::from(
            crate::error::ClusterErrorKind::DdlProposalNotAgreed {
                operation,
                required,
                alive,
            },
        ));
    }
    let cmd = ddl_op_to_raft_command(op);

    // openraft's `client_write` does not notify a pending proposal when the
    // leader cannot reach a quorum: it keeps trying (forge t_e8abe81a). That is
    // the event the second arm waits for.
    let write = tokio::select! {
        write = raft.client_write(cmd) => write,
        reason = ddl_wait::majority_lost(voters, raft) => {
            tracing::error!(
                operation = %operation,
                %reason,
                "DDL outcome unknown: the proposal is in the leader's log and the voters a \
                 commit needs are not reachable; it may still take effect"
            );
            return Err(ClusterError::from(
                crate::error::ClusterErrorKind::DdlOutcomeUnknown { operation, reason },
            ));
        }
    };

    match write {
        Ok(resp) => {
            // The applying node folds a refused DROP (its storage could not
            // remove the table's SSTables) into `RaftResponse::Error`. The
            // leader applies synchronously inside `client_write`, so that
            // refusal is carried back here — surface it rather than reporting
            // success for a DROP that did not take effect (forge t_c8625592,
            // invariant "all replicas agree").
            if let crate::raft::RaftResponse::Error(reason) = &resp.data {
                return Err(ClusterError::Internal(format!(
                    "DROP/DDL refused on the applying node: {reason}"
                )));
            }
            // Applied here is not applied everywhere: a client reading through
            // another voter in that window is told the new object does not
            // exist (CL-120).
            if after == AfterCommit::WaitForVoters {
                ddl_wait::confirm_applied(voters, raft, resp.log_id.index).await;
            }
            Ok(resp.log_id.index)
        }
        Err(raft_err) => {
            // Not the leader, or truncated by a new one: never committed.
            if let Some(fwd) = raft_err.forward_to_leader() {
                return Err(ClusterError::from(
                    crate::error::ClusterErrorKind::NotLeader {
                        leader_id: fwd.leader_id,
                    },
                ));
            }
            // Any other error is a general Raft fault.
            Err(ClusterError::RaftError(raft_err.to_string()))
        }
    }
}

// ---------------------------------------------------------------------------
// ClusterDdlForwardHandler
// ---------------------------------------------------------------------------

/// Handles [`Message::PairDdlForward`] on the Raft **leader** node.
///
/// Non-leader cluster nodes forward DDL to the leader via
/// `forward_ddl_to_leader`.  The leader must have this handler registered
/// (instead of the pair-mode [`crate::pair::ddl::PairDdlForwardHandler`]) so
/// that it proposes the operation through Raft rather than applying it
/// directly.
///
/// Registered in `ModeController::transition_to_cluster` after the Raft leader
/// is elected.
pub struct ClusterDdlForwardHandler {
    raft: Arc<FerrosRaft>,
    peer_manager: Arc<PeerManager>,
    node_map: Arc<RwLock<HashMap<u64, Uuid>>>,
}

impl ClusterDdlForwardHandler {
    /// Create a new handler backed by `raft`.
    pub fn new(
        raft: Arc<FerrosRaft>,
        peer_manager: Arc<PeerManager>,
        node_map: Arc<RwLock<HashMap<u64, Uuid>>>,
    ) -> Self {
        Self {
            raft,
            peer_manager,
            node_map,
        }
    }
}

/// Every refusal below is answered, never dropped.
///
/// The forwarder waits on this reply under its Data lane deadline (10 s). A
/// handler that logged a failure and returned no reply left the forwarder's
/// client to receive `net: timeout: Data lane timeout` at that deadline, with
/// the leader's real reason only in the leader's log (ferrosa-memory-private
/// #287). Each failure is a [`HandlerOutcome::Fail`] instead, so the forwarder
/// fails when the leader does and its client is told why. Regression:
/// `tests/ddl_forward_failure_reply.rs`.
///
/// [`HandlerOutcome::Fail`]: ferrosa_net::rpc::HandlerOutcome::Fail
#[async_trait::async_trait]
impl ferrosa_net::rpc::handler::RpcHandler for ClusterDdlForwardHandler {
    async fn handle(
        &self,
        from: ferrosa_net::rpc::handler::PeerId,
        msg: Message,
    ) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(
        &self,
        from: ferrosa_net::rpc::handler::PeerId,
        msg: Message,
    ) -> ferrosa_net::rpc::HandlerOutcome {
        use ferrosa_net::rpc::error_reply::RemoteFailureKind;
        use ferrosa_net::rpc::HandlerOutcome;

        let body = match msg {
            Message::PairDdlForward(b) => b,
            other => {
                return HandlerOutcome::fail(
                    RemoteFailureKind::RequestDecodeFailed,
                    format!(
                        "the DDL forward handler received {:?}, not PairDdlForward",
                        other.msg_type()
                    ),
                )
            }
        };

        // Try decoding as raw DdlOperation first (cluster-mode forward path).
        // Fall back to DdlEnvelope (pair-mode replication path) which wraps
        // the operation in {"op": ..., "schema_version": ...}. Both formats
        // use the same PairDdlForward message type.
        let op = match DdlOperation::from_bytes(&body) {
            Ok(op) => op,
            Err(_) => {
                match crate::pair::ddl::DdlEnvelope::from_bytes(&body) {
                    Ok(envelope) => envelope.op,
                    Err(e) => {
                        tracing::error!(
                        "ClusterDdlForwardHandler: failed to decode as DdlOperation or DdlEnvelope: {e}"
                    );
                        return HandlerOutcome::fail(
                        RemoteFailureKind::RequestDecodeFailed,
                        format!("forwarded DDL decodes as neither DdlOperation nor DdlEnvelope: {e}"),
                    );
                    }
                }
            }
        };

        let voters = PeerVoters {
            peers: &self.peer_manager,
            node_map: &self.node_map,
        };
        // The forwarding node waits for the voters itself, so this reply stays
        // inside its lane deadline.
        match (commit_ddl(&self.raft, &op, &voters, AfterCommit::Return).await)
            .map_err(ClusterError::into_kind)
        {
            Ok(committed_index) => {
                // P0-21: after a successful JoinNode commit, promote the new
                // node to openraft voter via change_membership so the leader
                // will replicate / send InstallSnapshot to it.
                //
                // RaftOp::JoinNode updates the ferrosa state machine's topology
                // map but does NOT update openraft's voter set.  Without this
                // call, openraft won't send AppendEntries/InstallSnapshot to
                // the new member — the node stays stuck at T0-N0-0 forever.
                if let DdlOperation::JoinNode(ref node_info) = op {
                    use crate::raft::uuid_to_node_id;
                    use std::collections::BTreeSet;
                    let rejoin_node_id = uuid_to_node_id(node_info.host_id);
                    let mut new_members = BTreeSet::new();
                    new_members.insert(rejoin_node_id);
                    let raft = self.raft.clone();
                    let host_id = node_info.host_id;

                    // Register the rejoining node in the shared node_map so
                    // FerrosRaftNetworkFactory can resolve its UUID when openraft
                    // calls new_client() for the add_learner / AppendEntries RPCs.
                    // Without this, new_client returns Uuid::nil() and all
                    // replication to the rejoining node silently fails.
                    {
                        let mut map = self.node_map.write().unwrap_or_else(|e| e.into_inner());
                        map.insert(rejoin_node_id, host_id);
                    }
                    tracing::info!(
                        node_id = rejoin_node_id,
                        host_id = %host_id,
                        "cluster_rejoin: registered node in network factory node_map"
                    );

                    ferrosa_net::task_pool::TaskPool::current("cluster-rejoin-promote").spawn(async move {
                        // openraft 0.9 requires two steps to promote a node to voter:
                        // 1. add_learner — registers the node in openraft's node map
                        //    so the leader knows its address and can replicate to it.
                        // 2. change_membership(AddVoterIds) — promotes the learner to
                        //    a full voting member.
                        //
                        // Skipping step 1 results in:
                        //   "Learner <id> not found: add it as learner before adding it as a voter"
                        tracing::info!(
                            node_id = rejoin_node_id,
                            host_id = %host_id,
                            "cluster_rejoin: step 1 — add_learner so leader can replicate to node"
                        );
                        match raft
                            .add_learner(
                                rejoin_node_id,
                                openraft::BasicNode {
                                    addr: String::new(),
                                },
                                false,
                            )
                            .await
                        {
                            Ok(_) => {
                                tracing::info!(
                                    node_id = rejoin_node_id,
                                    host_id = %host_id,
                                    "cluster_rejoin: step 1 done — node registered as learner; \
                                     promoting to voter"
                                );
                            }
                            Err(e) => {
                                tracing::warn!(
                                    node_id = rejoin_node_id,
                                    host_id = %host_id,
                                    error = %e,
                                    "cluster_rejoin: add_learner failed — aborting voter promotion"
                                );
                                return;
                            }
                        }

                        tracing::info!(
                            node_id = rejoin_node_id,
                            host_id = %host_id,
                            "cluster_rejoin: step 2 — change_membership AddVoterIds"
                        );
                        match raft
                            .change_membership(
                                openraft::ChangeMembers::AddVoterIds(new_members),
                                true,
                            )
                            .await
                        {
                            Ok(_) => {
                                tracing::info!(
                                    node_id = rejoin_node_id,
                                    host_id = %host_id,
                                    "cluster_rejoin: change_membership AddVoterIds committed — \
                                     openraft will now replicate to rejoined node"
                                );
                            }
                            Err(e) => {
                                tracing::warn!(
                                    node_id = rejoin_node_id,
                                    host_id = %host_id,
                                    error = %e,
                                    "cluster_rejoin: change_membership AddVoterIds failed \
                                     (node may still converge via snapshot on next heartbeat)"
                                );
                            }
                        }
                    });
                }
                // Ack carries the committed log index so the forwarding
                // follower can wait for its own apply (read-your-writes).
                HandlerOutcome::Reply(Message::PairDdlAck(Bytes::copy_from_slice(
                    &committed_index.to_be_bytes(),
                )))
            }
            Err(crate::error::ClusterErrorKind::NotLeader {
                leader_id: Some(leader_node_id),
            }) => {
                let leader_uuid = self
                    .node_map
                    .read()
                    .expect("node_map lock poisoned")
                    .get(&leader_node_id)
                    .copied();

                match leader_uuid {
                    Some(uuid) => {
                        // A relay: the original forwarder waits for itself and
                        // for the voters once it has the committed index.
                        match forward_ddl_to_leader(None, &self.peer_manager, uuid, &op).await {
                            // Relay the leader's committed index back to the
                            // original forwarder so it can wait for its own apply.
                            Ok(committed) => HandlerOutcome::Reply(Message::PairDdlAck(
                                Bytes::copy_from_slice(&committed.to_be_bytes()),
                            )),
                            Err(e) => {
                                tracing::error!(
                                    leader_node_id,
                                    leader_uuid = %uuid,
                                    "ClusterDdlForwardHandler: forward to leader failed: {e}"
                                );
                                HandlerOutcome::fail(
                                    RemoteFailureKind::HandlerFailed,
                                    format!(
                                        "{}: this node is not the Raft leader and relaying it \
                                         to leader {uuid} failed: {e}",
                                        ddl_op_target(&op)
                                    ),
                                )
                            }
                        }
                    }
                    None => {
                        tracing::error!(
                            leader_node_id,
                            "ClusterDdlForwardHandler: leader node_id missing from node_map"
                        );
                        HandlerOutcome::fail(
                            RemoteFailureKind::NotReady,
                            format!(
                                "{}: this node is not the Raft leader and does not know the \
                                 host of leader node {leader_node_id} yet; nothing was proposed, \
                                 retry",
                                ddl_op_target(&op)
                            ),
                        )
                    }
                }
            }
            Err(e) if is_election_window_rejection(&e) => {
                // This node stepped down and no successor is elected yet:
                // expected for a moment around every leader change. Nothing was
                // proposed, so the forwarder is told it may retry (t_0b4e9b99).
                tracing::warn!(
                    from_host = %from.0,
                    from_addr = %from.1,
                    op = ddl_op_kind(&op),
                    "ClusterDdlForwardHandler: refused a forwarded DDL during a leader election \
                     (this node is no longer leader and no leader is known yet); the forwarder \
                     must retry: {e}"
                );
                HandlerOutcome::fail(
                    RemoteFailureKind::NotReady,
                    format!(
                        "{}: refused during a Raft leader election; nothing was proposed, \
                         retry: {e}",
                        ddl_op_target(&op)
                    ),
                )
            }
            Err(e) => {
                tracing::error!(
                    from_host = %from.0,
                    op = ddl_op_kind(&op),
                    "ClusterDdlForwardHandler: execute_via_raft failed: {e}"
                );
                HandlerOutcome::fail(RemoteFailureKind::HandlerFailed, e.to_string())
            }
        }
    }
}

/// [`ClusterDdlForwardHandler`] registered the moment a node enters cluster
/// mode, before its Raft instance exists.
///
/// A forwarded DDL must never meet the pair-mode `PairDdlForwardHandler` on a
/// node that has left pair mode: that handler applies the DDL to the local
/// schema only and acks with an empty payload, which the forwarder reads as a
/// committed DDL. The client is told CREATE succeeded while the change exists on
/// the one node that handled it and in no Raft log (forge t_0cfbb511, measured:
/// keyspace readable on the leader only). The real handler used to be
/// registered only after the leader's own topology wait, while followers
/// publish their Cluster path, and start forwarding, as soon as theirs ends.
/// Registering this one at the transition closes that window: until the Raft
/// instance is published a forward waits for it ([`LazyRaft::get`], bounded),
/// then goes through Raft like any other.
///
/// [`LazyRaft::get`]: crate::raft::handlers::LazyRaft
pub(crate) struct LazyClusterDdlForwardHandler {
    raft: crate::raft::handlers::LazyRaft,
    peer_manager: Arc<PeerManager>,
    node_map: Arc<RwLock<HashMap<u64, Uuid>>>,
}

impl LazyClusterDdlForwardHandler {
    pub(crate) fn new(
        raft: crate::raft::handlers::LazyRaft,
        peer_manager: Arc<PeerManager>,
        node_map: Arc<RwLock<HashMap<u64, Uuid>>>,
    ) -> Self {
        Self {
            raft,
            peer_manager,
            node_map,
        }
    }
}

#[async_trait::async_trait]
impl ferrosa_net::rpc::handler::RpcHandler for LazyClusterDdlForwardHandler {
    async fn handle(
        &self,
        from: ferrosa_net::rpc::handler::PeerId,
        msg: Message,
    ) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(
        &self,
        from: ferrosa_net::rpc::handler::PeerId,
        msg: Message,
    ) -> ferrosa_net::rpc::HandlerOutcome {
        let Some(raft) = self.raft.get().await else {
            tracing::error!(
                from_host = %from.0,
                "refused a forwarded DDL: this node is in cluster mode but its Raft \
                 instance never started; nothing was applied, the forwarder is told to retry"
            );
            return ferrosa_net::rpc::HandlerOutcome::fail(
                ferrosa_net::rpc::error_reply::RemoteFailureKind::NotReady,
                "this node is in cluster mode but its Raft instance has not started; \
                 nothing was applied, retry",
            );
        };
        ClusterDdlForwardHandler::new(raft, self.peer_manager.clone(), self.node_map.clone())
            .handle_outcome(from, msg)
            .await
    }
}

/// True for the refusal a node gives while no leader is known: it has just
/// stepped down (or never led) and the election has not finished.
pub(crate) fn is_election_window_rejection(error: &crate::error::ClusterErrorKind) -> bool {
    matches!(
        error,
        crate::error::ClusterErrorKind::NotLeader { leader_id: None }
    )
}

/// Variant name of a DDL operation, for logs (no schema payload).
fn ddl_op_kind(op: &DdlOperation) -> &'static str {
    match op {
        DdlOperation::CreateKeyspace(_) => "CreateKeyspace",
        DdlOperation::DropKeyspace(_) => "DropKeyspace",
        DdlOperation::CreateTable(_) => "CreateTable",
        DdlOperation::DropTable { .. } => "DropTable",
        DdlOperation::AlterKeyspace { .. } => "AlterKeyspace",
        DdlOperation::AlterTable { .. } => "AlterTable",
        _ => "other",
    }
}

/// The DDL as the client wrote it: variant name plus the object it targets, so
/// a failure can name the statement that needs retrying. No schema payload.
fn ddl_op_target(op: &DdlOperation) -> String {
    match op {
        DdlOperation::CreateKeyspace(ks) => format!("CreateKeyspace {}", ks.name),
        DdlOperation::DropKeyspace(name) => format!("DropKeyspace {name}"),
        DdlOperation::CreateTable(t) => format!("CreateTable {}.{}", t.keyspace, t.name),
        DdlOperation::DropTable { keyspace, table } => format!("DropTable {keyspace}.{table}"),
        DdlOperation::AlterKeyspace { name, .. } => format!("AlterKeyspace {name}"),
        DdlOperation::AlterTable {
            keyspace, table, ..
        } => format!("AlterTable {keyspace}.{table}"),
        DdlOperation::CreateRole(role) => format!("CreateRole {}", role.name),
        DdlOperation::AlterRole { name, .. } => format!("AlterRole {name}"),
        DdlOperation::DropRole(name) => format!("DropRole {name}"),
        DdlOperation::CreateIndex(idx) => {
            format!("CreateIndex {}.{}.{}", idx.keyspace, idx.table, idx.name)
        }
        DdlOperation::DropIndex {
            keyspace,
            table,
            index,
        } => format!("DropIndex {keyspace}.{table}.{index}"),
        other => ddl_op_kind(other).to_string(),
    }
}

/// One other member of the Raft group, as the char(n) gate sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GroupMember {
    /// openraft node id.
    node_id: u64,
    /// Host id, when this node has mapped the member to one.
    host_id: Option<Uuid>,
    /// Capability bits the member last advertised; `None` when no handshake
    /// with it has been seen.
    capabilities: Option<u32>,
}

/// Why `members` cannot all read a `char(n)` width, or `None` when they can.
/// An unmapped or never-connected member counts as not reading it.
fn char_width_unreadable_by(members: &[GroupMember]) -> Option<String> {
    let missing: Vec<String> = members
        .iter()
        .filter(|m| !crate::raft_forward_encoding::member_reads_char_width(m.capabilities))
        .map(|m| {
            let who = match m.host_id {
                Some(host_id) => format!("node {} ({host_id})", m.node_id),
                None => format!("node {} (host id not known here)", m.node_id),
            };
            match m.capabilities {
                Some(_) => format!("{who}: its build does not store a char(n) width"),
                None => format!("{who}: not connected, so its build is unknown"),
            }
        })
        .collect();
    if missing.is_empty() {
        return None;
    }
    Some(format!(
        "a char(n) column needs every node of the cluster to run a build that stores its \
         width, and these do not: {}. Finish the upgrade of every node, then retry the \
         statement",
        missing.join("; ")
    ))
}

/// The cluster feature gate for a `char(n)` width (CL-102): refuse, before
/// anything is proposed or forwarded, a DDL whose Raft command carries a
/// `char_width` while any other member of the Raft group (voter or learner)
/// has not advertised `CAP_RAFT_SCHEMA_CHAR_WIDTH`.
///
/// Without it a rolling upgrade from 0.38.10 (what ferrosa-installer 0.8.5
/// ships) breaks one of two ways, both measured on real processes: with an
/// upgraded leader, the entry is written in the `char_width` layout, every
/// 0.38.10 follower fails each AppendEntries after it, and Raft stops
/// committing any DDL until the roll ends; with a 0.38.10 leader, the JSON
/// `PairDdlForward` body's width is ignored and the table is committed
/// without it, silently and for good. Losing data or wedging Raft is worse
/// than refusing one statement until the roll is done.
async fn require_members_read_char_width(
    raft: &FerrosRaft,
    peer_manager: &PeerManager,
    node_map: &RwLock<HashMap<u64, Uuid>>,
    op: &DdlOperation,
) -> Result<()> {
    if !crate::raft_forward_codec::carries_char_width(&ddl_op_to_raft_command(op).op) {
        return Ok(());
    }
    let metrics = raft.metrics().borrow().clone();
    let others: Vec<u64> = metrics
        .membership_config
        .membership()
        .nodes()
        .map(|(node_id, _)| *node_id)
        .filter(|node_id| *node_id != metrics.id)
        .collect();
    let mut members = Vec::with_capacity(others.len());
    for node_id in others {
        let host_id = node_map
            .read()
            .expect("node_map lock poisoned")
            .get(&node_id)
            .copied();
        let capabilities = match host_id {
            Some(host_id) => peer_manager.peer_capabilities(host_id).await,
            None => None,
        };
        members.push(GroupMember {
            node_id,
            host_id,
            capabilities,
        });
    }
    match char_width_unreadable_by(&members) {
        None => Ok(()),
        Some(why) => {
            tracing::warn!(reason = %why, "refused a char(n) DDL during a mixed-version cluster");
            Err(crate::error::ClusterErrorKind::DdlNeedsUpgradedMembers(why).into())
        }
    }
}

#[cfg(test)]
mod char_width_gate_tests {
    use super::*;
    use crate::raft_forward_encoding::{CAP_RAFT_SCHEMA_CAPNP, CAP_RAFT_SCHEMA_CHAR_WIDTH};

    fn member(node_id: u64, capabilities: Option<u32>) -> GroupMember {
        GroupMember {
            node_id,
            host_id: Some(Uuid::from_u128(u128::from(node_id))),
            capabilities,
        }
    }

    /// 0.38.10's `LOCAL_CAPABILITIES` (9204ae8ab `ferrosa_net::handshake`):
    /// bits 0..=5 and 7..=11, including `CAP_RAFT_SCHEMA_CAPNP`, never the
    /// width bit.
    const V0_38_10: u32 = 0b1111_1011_1111;

    #[test]
    fn the_0_38_10_advertisement_has_the_frame_bit_and_not_the_width_bit() {
        assert_eq!(V0_38_10 & CAP_RAFT_SCHEMA_CAPNP, CAP_RAFT_SCHEMA_CAPNP);
        assert_eq!(V0_38_10 & CAP_RAFT_SCHEMA_CHAR_WIDTH, 0);
    }

    #[test]
    fn every_member_upgraded_passes_and_a_standalone_group_passes() {
        let upgraded = Some(ferrosa_net::handshake::LOCAL_CAPABILITIES);
        assert_eq!(
            char_width_unreadable_by(&[member(1, upgraded), member(2, upgraded)]),
            None
        );
        assert_eq!(char_width_unreadable_by(&[]), None);
    }

    #[test]
    fn a_0_38_10_member_is_refused_by_name_with_the_way_out() {
        let why = char_width_unreadable_by(&[
            member(1, Some(V0_38_10 | CAP_RAFT_SCHEMA_CHAR_WIDTH)),
            member(2, Some(V0_38_10)),
        ])
        .expect("a 0.38.10 member must refuse a width");
        assert!(why.contains("node 2"), "{why}");
        assert!(
            !why.contains("node 1"),
            "an upgraded member is not named: {why}"
        );
        assert!(why.contains("char(n)") && why.contains("upgrade"), "{why}");
    }

    #[test]
    fn an_unknown_or_unmapped_member_is_not_assumed_upgraded() {
        let why = char_width_unreadable_by(&[
            member(3, None),
            GroupMember {
                node_id: 4,
                host_id: None,
                capabilities: None,
            },
        ])
        .expect("unknown members must refuse a width");
        assert!(
            why.contains("node 3") && why.contains("not connected"),
            "{why}"
        );
        assert!(why.contains("node 4 (host id not known here)"), "{why}");
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;
    use std::sync::Arc;

    use ferrosa_net::codec::MsgType;
    use ferrosa_net::config::NetConfig;
    use ferrosa_net::peer::PeerEventListener;
    use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
    use ferrosa_net::rpc::server::RpcServer;
    use ferrosa_net::rpc::HandlerRegistry;
    use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};

    /// t_0b4e9b99: the refusal a just-stepped-down leader gives before the
    /// next election is expected (WARN), unlike a refusal naming a leader or
    /// any other Raft failure (ERROR).
    #[test]
    fn only_a_leaderless_refusal_is_an_election_window_rejection() {
        assert!(is_election_window_rejection(
            &crate::error::ClusterErrorKind::NotLeader { leader_id: None }
        ));
        assert!(!is_election_window_rejection(
            &crate::error::ClusterErrorKind::NotLeader { leader_id: Some(3) }
        ));
        assert!(!is_election_window_rejection(
            ClusterError::RaftError("fatal".into()).kind()
        ));
    }
    use ferrosa_schema::metadata::table::{TableMetadata, TableParams};
    use ferrosa_schema::Schema;
    use ferrosa_storage::engine::StorageEngine;
    use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngineConfig};

    use bytes::Bytes;
    use indexmap::IndexMap;
    use std::collections::HashSet;
    use uuid::Uuid;

    // -- helpers ----------------------------------------------------------

    fn test_schema() -> Arc<Schema> {
        use ferrosa_schema::{
            AuthMethod, DeploymentMode as SchemaDeploymentMode, LogAuditSink, PasswordHasher,
            PasswordPolicy, RateLimitConfig, SchemaConfig,
        };
        let config = SchemaConfig {
            hasher: PasswordHasher::default(),
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(LogAuditSink),
            secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
            mode: SchemaDeploymentMode::Development,
        };
        Arc::new(Schema::new(config).unwrap())
    }

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        Arc::new(StorageEngine::new(test_storage_config(dir), None).unwrap())
    }

    fn test_storage_config(dir: &std::path::Path) -> StorageEngineConfig {
        StorageEngineConfig {
            commit_log: CommitLogConfig {
                log_dir: dir.to_path_buf(),
                checkpoint_dir: dir.to_path_buf(),
                archive: None,
                ..CommitLogConfig::default()
            },
            compaction: CompactionConfig::from_env(dir.join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            write_verify: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
        }
    }

    async fn direct_permission_poststate_roundtrip(partial_revoke: bool) {
        use crate::system_table_loader::SystemTableLoader;
        use ferrosa_schema::{GrantEntry, Permission, Resource, RoleMetadata};
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());
        engine.register_system_tables().unwrap();
        let ddl = DdlPath::Direct {
            schema: Arc::clone(&schema),
            engine: Arc::clone(&engine),
        };
        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("poststate")))
            .await
            .unwrap();
        let role = RoleMetadata {
            name: "direct_principal".into(),
            is_superuser: false,
            can_login: false,
            salted_hash: None,
            member_of: Default::default(),
            scram: None,
        };
        ddl.execute(DdlOperation::CreateRole(role.clone()))
            .await
            .unwrap();
        let resource = Resource::Keyspace("poststate".into());
        let initial: HashSet<_> = if partial_revoke {
            [Permission::Select, Permission::Modify]
                .into_iter()
                .collect()
        } else {
            [Permission::Select].into_iter().collect()
        };
        ddl.execute(DdlOperation::Grant(GrantEntry {
            role: role.name.clone(),
            resource: resource.clone(),
            permissions: initial.clone(),
        }))
        .await
        .unwrap();
        let permissions = |grants: Vec<GrantEntry>| {
            grants
                .into_iter()
                .find(|g| g.role == role.name && g.resource == resource)
                .map(|g| g.permissions)
                .unwrap_or_default()
        };
        assert_eq!(
            permissions(
                SystemTableLoader::new(Arc::clone(&engine))
                    .load_role_permissions()
                    .unwrap()
            ),
            initial,
            "initial persisted grant positive control"
        );
        let expected: HashSet<_> = if partial_revoke {
            ddl.execute(DdlOperation::Revoke {
                role: role.name.clone(),
                resource: resource.clone(),
                permission: Permission::Select,
            })
            .await
            .unwrap();
            [Permission::Modify].into_iter().collect()
        } else {
            ddl.execute(DdlOperation::Grant(GrantEntry {
                role: role.name.clone(),
                resource: resource.clone(),
                permissions: [Permission::Modify].into_iter().collect(),
            }))
            .await
            .unwrap();
            [Permission::Select, Permission::Modify]
                .into_iter()
                .collect()
        };
        let snapshot = schema.snapshot();
        let memory = snapshot
            .grants
            .get(&role.name)
            .unwrap()
            .iter()
            .find(|g| g.resource == resource)
            .unwrap()
            .permissions
            .clone();
        assert_eq!(
            memory, expected,
            "actual Direct schema mutation must retain its poststate"
        );
        let stored = permissions(
            SystemTableLoader::new(Arc::clone(&engine))
                .load_role_permissions()
                .unwrap(),
        );
        let tid = ferrosa_storage::TableId::new("system_auth", "role_permissions");
        engine.flush(&tid).unwrap();
        engine.force_commit_log_sync().unwrap();
        drop(snapshot);
        drop(ddl);
        drop(schema);
        drop(engine);
        let (reopened, pending) =
            StorageEngine::open(test_storage_config(dir.path()), None).unwrap();
        reopened.register_system_tables().unwrap();
        reopened.replay_mutations(pending).unwrap();
        let cold = permissions(
            SystemTableLoader::new(Arc::new(reopened))
                .load_role_permissions()
                .unwrap(),
        );
        assert!(stored == expected && cold == expected,
            "Direct permission projection must persist full poststate: memory={memory:?}, stored={stored:?}, cold={cold:?}, expected={expected:?}");
    }

    #[tokio::test]
    async fn direct_permission_poststate_keeps_grant_union() {
        direct_permission_poststate_roundtrip(false).await;
    }

    #[tokio::test]
    async fn direct_permission_poststate_keeps_partial_revoke_remainder() {
        direct_permission_poststate_roundtrip(true).await;
    }

    fn simple_keyspace(name: &str) -> KeyspaceMetadata {
        let mut opts = HashMap::new();
        opts.insert("replication_factor".to_string(), "1".to_string());
        KeyspaceMetadata {
            name: name.to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: opts,
            },
        }
    }

    fn simple_table(ks: &str, name: &str) -> TableMetadata {
        use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
        let mut columns = IndexMap::new();
        columns.insert(
            "id".to_string(),
            ColumnMetadata {
                name: "id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        TableMetadata {
            keyspace: ks.to_string(),
            name: name.to_string(),
            id: Uuid::new_v4(),
            columns,
            partition_key: vec!["id".to_string()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        }
    }

    /// `simple_table` plus a regular column, so an index has something to
    /// target that is a stored cell.
    fn indexable_table(ks: &str, name: &str) -> TableMetadata {
        use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
        let mut table = simple_table(ks, name);
        table.columns.insert(
            "email".to_string(),
            ColumnMetadata {
                name: "email".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        table
    }

    struct NoopListener;
    impl PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _peer: PeerId) {}
        fn on_peer_disconnected(&self, _peer: PeerId) {}
        fn on_peer_suspected(&self, _peer: PeerId) {}
        fn on_peer_recovered(&self, _peer_id: uuid::Uuid) {}
        fn on_peer_failed(&self, _peer_id: uuid::Uuid) {}
    }

    struct PairDdlAckHandler;

    #[async_trait::async_trait]
    impl RpcHandler for PairDdlAckHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            let Message::PairDdlForward(_) = msg else {
                return None;
            };
            Some(Message::PairDdlAck(Bytes::new()))
        }
    }

    async fn start_rpc_server(
        msg_type: MsgType,
        handler: Arc<dyn RpcHandler>,
    ) -> (Arc<RpcServer>, std::net::SocketAddr, uuid::Uuid) {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(msg_type, handler);
        let server = Arc::new(RpcServer::new(config, server_id, registry));
        let addr = server.start_and_get_addr().await.unwrap();
        (server, addr, server_id)
    }

    // -- DdlPath::Direct tests --------------------------------------------

    #[tokio::test]
    async fn direct_create_keyspace_applies_locally() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine,
        };

        let op = DdlOperation::CreateKeyspace(simple_keyspace("test_ks"));
        ddl.execute(op).await.unwrap();

        let snap = schema.snapshot();
        assert!(
            snap.keyspaces.contains_key("test_ks"),
            "keyspace should be visible in schema"
        );
    }

    #[tokio::test]
    async fn create_table_via_direct_registers_in_storage() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        // Must create keyspace first.
        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("ks")))
            .await
            .unwrap();

        let table = simple_table("ks", "users");
        ddl.execute(DdlOperation::CreateTable(Box::new(table)))
            .await
            .unwrap();

        let snap = schema.snapshot();
        assert!(
            snap.tables.contains_key(&("ks".into(), "users".into())),
            "table should be in schema"
        );
        // Verify storage engine knows the table (write should succeed).
        let table_id = ferrosa_storage::TableId::new("ks", "users");
        let key = ferrosa_common::key::DecoratedKey {
            token: ferrosa_common::Token(0),
            key: ferrosa_common::PartitionKey::new(b"k".to_vec()),
        };
        let row = ferrosa_sstable::types::Row {
            clustering: vec![],
            cells: vec![],
            deletion: ferrosa_sstable::types::DeletionTime::LIVE,
            primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(1),
        };
        engine
            .write(&table_id, &key, Arc::new(row), 1)
            .expect("storage should accept write after table registered");
    }

    fn simple_index(ks: &str, table: &str, name: &str) -> ferrosa_schema::IndexMetadata {
        ferrosa_schema::IndexMetadata {
            keyspace: ks.to_string(),
            table: table.to_string(),
            name: name.to_string(),
            index_type: ferrosa_index::IndexType::BTree,
            target_columns: vec!["col".to_string()],
            filter_predicate: None,
            options: HashMap::new(),
        }
    }

    /// After a CREATE INDEX through the Direct DDL path, a row must be
    /// persisted to `system_schema.indexes` and survive a flush — exactly
    /// like the auth-table dogfooding (`GrantUpdated`/`RoleCreated`).
    #[tokio::test]
    async fn direct_create_index_persists_row_to_system_schema_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());
        // `system_schema.indexes` must be a registered table before its
        // rows can be written (bootstrap ordering).
        engine.register_system_tables().unwrap();

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        let idx = simple_index("ks", "users", "idx_col");
        ddl.execute(DdlOperation::CreateIndex(idx.clone()))
            .await
            .unwrap();

        // The Registry holds the index in memory.
        assert!(
            schema.snapshot().indexes.contains_key(&(
                "ks".into(),
                "users".into(),
                "idx_col".into()
            )),
            "index should be visible in the Registry"
        );

        // A stored row must exist in system_schema.indexes, keyed by keyspace.
        let tid = ferrosa_storage::TableId::new("system_schema", "indexes");
        let key = ferrosa_common::key::DecoratedKey::new(ferrosa_common::PartitionKey::new(
            b"ks".to_vec(),
        ));
        let before = engine
            .read(&tid, &key)
            .expect("read should succeed")
            .expect("system_schema.indexes partition should exist after CREATE INDEX");
        assert!(
            !before.rows.is_empty(),
            "stored partition should contain the index row"
        );

        // Survive a flush: the row must still be readable from the SSTable.
        engine.flush(&tid).expect("flush should succeed");
        let after = engine
            .read(&tid, &key)
            .expect("read should succeed")
            .expect("system_schema.indexes partition should survive a flush");
        assert!(
            !after.rows.is_empty(),
            "stored index row should survive a flush"
        );
    }

    /// After a DROP INDEX through the Direct DDL path, the stored row in
    /// `system_schema.indexes` must be tombstoned (no live rows remain).
    #[tokio::test]
    async fn direct_drop_index_tombstones_row_in_system_schema_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());
        engine.register_system_tables().unwrap();

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        ddl.execute(DdlOperation::CreateIndex(simple_index(
            "ks", "users", "idx_col",
        )))
        .await
        .unwrap();

        ddl.execute(DdlOperation::DropIndex {
            keyspace: "ks".into(),
            table: "users".into(),
            index: "idx_col".into(),
        })
        .await
        .unwrap();

        // The Registry no longer holds the index.
        assert!(
            !schema.snapshot().indexes.contains_key(&(
                "ks".into(),
                "users".into(),
                "idx_col".into()
            )),
            "index should be removed from the Registry"
        );

        // The stored partition must have no live index rows after the tombstone.
        let tid = ferrosa_storage::TableId::new("system_schema", "indexes");
        let key = ferrosa_common::key::DecoratedKey::new(ferrosa_common::PartitionKey::new(
            b"ks".to_vec(),
        ));
        let partition = engine.read(&tid, &key).expect("read should succeed");
        let live_rows = partition
            .map(|p| p.rows.iter().filter(|r| !r.cells.is_empty()).count())
            .unwrap_or(0);
        assert_eq!(
            live_rows, 0,
            "dropped index should leave no live rows in system_schema.indexes"
        );
    }

    /// CQL-T467ci-01: every path names itself, so a status probe can tell a
    /// cluster-routed node from one still on the local transition path.
    #[test]
    fn ddl_path_kind_names_each_variant() {
        assert_eq!(DdlPath::Unavailable.kind(), "unavailable");
        let (queue, _rx) = tokio::sync::mpsc::channel(1);
        assert_eq!(DdlPath::Forming { queue }.kind(), "forming");
    }

    #[tokio::test]
    async fn direct_unavailable_returns_error() {
        let ddl = DdlPath::Unavailable;
        let op = DdlOperation::CreateKeyspace(simple_keyspace("ks"));
        let err = ddl.execute(op).await.unwrap_err();
        assert!(
            matches!(err.kind(), crate::error::ClusterErrorKind::Internal(_)),
            "Unavailable should return Internal error, got {err:?}"
        );
    }

    // -- ddl_op_to_raft_command round-trip test --------------------------

    #[test]
    fn ddl_op_to_raft_command_create_keyspace() {
        let ks = simple_keyspace("raft_ks");
        let op = DdlOperation::CreateKeyspace(ks);
        let cmd = ddl_op_to_raft_command(&op);
        match cmd.op {
            RaftOp::CreateKeyspace(ks) => assert_eq!(ks.name, "raft_ks"),
            other => panic!("expected CreateKeyspace, got {other:?}"),
        }
    }

    #[test]
    fn ddl_op_to_raft_command_create_table() {
        let table = simple_table("ks", "tbl");
        let op = DdlOperation::CreateTable(Box::new(table));
        let cmd = ddl_op_to_raft_command(&op);
        match cmd.op {
            RaftOp::CreateTable(t) => {
                assert_eq!(t.keyspace, "ks");
                assert_eq!(t.name, "tbl");
            }
            other => panic!("expected CreateTable, got {other:?}"),
        }
    }

    #[test]
    fn ddl_op_to_raft_command_drop_keyspace() {
        let op = DdlOperation::DropKeyspace("bye_ks".into());
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(cmd.op, RaftOp::DropKeyspace(ref n) if n == "bye_ks"));
    }

    #[test]
    fn ddl_op_to_raft_command_drop_table() {
        let op = DdlOperation::DropTable {
            keyspace: "ks".into(),
            table: "tbl".into(),
        };
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(
            cmd.op,
            RaftOp::DropTable {
                ref keyspace,
                ref table
            } if keyspace == "ks" && table == "tbl"
        ));
    }

    // -- DDL statement naming (fail-loud precision) ------------------------

    /// The error a client gets for an unconfirmed DDL has to say *which*
    /// statement it was, so it can retry the right one.
    #[test]
    fn ddl_op_target_names_the_statement_and_its_object() {
        assert_eq!(
            ddl_op_target(&DdlOperation::CreateKeyspace(simple_keyspace("ks_obj"))),
            "CreateKeyspace ks_obj"
        );
        assert_eq!(
            ddl_op_target(&DdlOperation::DropTable {
                keyspace: "ks".into(),
                table: "tbl".into(),
            }),
            "DropTable ks.tbl"
        );
        assert_eq!(
            ddl_op_target(&DdlOperation::DropIndex {
                keyspace: "ks".into(),
                table: "tbl".into(),
                index: "idx".into(),
            }),
            "DropIndex ks.tbl.idx"
        );
        // A variant with no target still names its kind rather than nothing.
        assert!(!ddl_op_target(&DdlOperation::DropKeyspace("bye".into())).is_empty());
    }

    // -- crate::error::ClusterErrorKind::NotLeader display ----------------------------------

    #[test]
    fn not_leader_error_display_with_id() {
        let err = ClusterError::from(crate::error::ClusterErrorKind::NotLeader {
            leader_id: Some(42),
        });
        let msg = err.to_string();
        assert!(msg.contains("42"), "should include leader_id in message");
    }

    #[test]
    fn not_leader_error_display_without_id() {
        let err = ClusterError::from(crate::error::ClusterErrorKind::NotLeader { leader_id: None });
        let msg = err.to_string();
        assert!(
            msg.contains("unknown"),
            "should say unknown when leader_id is None"
        );
    }

    #[test]
    fn raft_error_display() {
        let err = ClusterError::RaftError("quorum lost".into());
        let msg = err.to_string();
        assert!(msg.contains("quorum lost"));
    }

    /// Verify that swapping from `Direct` to `Cluster` via `ArcSwap` works correctly.
    ///
    /// This mirrors the pattern used by `ModeController::transition_to_cluster` where
    /// the `ddl_path` ArcSwap is first set to `Direct` (while Raft initialises in the
    /// background) and then atomically replaced with `DdlPath::Cluster`.
    #[test]
    fn ddl_path_transitions_from_direct_after_raft_init() {
        use arc_swap::ArcSwap;

        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        // Start as Direct (standalone / pre-Raft-init state).
        let ddl_swap: ArcSwap<DdlPath> = ArcSwap::from_pointee(DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        });

        // Verify it's Direct initially.
        assert!(
            matches!(&**ddl_swap.load(), DdlPath::Direct { .. }),
            "initial state must be Direct"
        );

        // Simulate DdlPath::Cluster being stored after Raft initialises.
        // We use a minimal placeholder FerrosRaft struct via openraft in a way
        // that only tests the ArcSwap swap — not Raft itself.
        // (This test predates the in-process harness; a real `FerrosRaft` IS
        // constructible under a `#[tokio::test]` — see
        // `tests/common/raft_harness.rs` and the DDL proposal bound test in
        // `tests/ddl_proposal_bounded.rs`, which builds three of them.)
        // Since we can't construct a FerrosRaft without a running tokio runtime
        // and network, we just verify the enum variant discrimination.
        //
        // The actual Raft integration is covered by controller::tests::raft_initializes_on_third_peer.
        //
        // Re-swap back to Direct to assert the swap mechanism works bidirectionally.
        ddl_swap.store(Arc::new(DdlPath::Unavailable));
        assert!(
            matches!(&**ddl_swap.load(), DdlPath::Unavailable),
            "swap to Unavailable must be visible immediately"
        );

        ddl_swap.store(Arc::new(DdlPath::Direct { schema, engine }));
        assert!(
            matches!(&**ddl_swap.load(), DdlPath::Direct { .. }),
            "swap back to Direct must be visible immediately"
        );
    }

    // -- DDL forwarding: node_map resolution ----------------------------------

    /// When `NotLeader { leader_id: Some(id) }` is returned and the node_map
    /// contains an entry for that id, the forwarding path should attempt to
    /// send to the resolved UUID.
    ///
    /// Since we can't wire up a real PeerManager in a unit test (no listening
    /// socket), we test just the node_map lookup half of the forwarding path
    /// by verifying that a populated map returns the right UUID.
    #[test]
    fn node_map_lookup_resolves_leader_uuid() {
        use std::collections::HashMap;
        use std::sync::RwLock;
        use uuid::Uuid;

        let leader_node_id: u64 = 42;
        let leader_uuid = Uuid::new_v4();

        let node_map: Arc<RwLock<HashMap<u64, Uuid>>> = Arc::new(RwLock::new(HashMap::new()));
        node_map
            .write()
            .unwrap()
            .insert(leader_node_id, leader_uuid);

        let resolved = node_map.read().unwrap().get(&leader_node_id).copied();

        assert_eq!(
            resolved,
            Some(leader_uuid),
            "node_map must resolve leader_node_id to the correct UUID"
        );
    }

    /// When the node_map does NOT contain the leader's node_id, the lookup
    /// returns `None` and the error path must trigger an Internal error
    /// (not a panic).
    #[test]
    fn node_map_lookup_missing_leader_returns_none() {
        use std::collections::HashMap;
        use std::sync::RwLock;
        use uuid::Uuid;

        let node_map: Arc<RwLock<HashMap<u64, Uuid>>> = Arc::new(RwLock::new(HashMap::new()));
        // No entry registered — lookup must return None.
        let resolved = node_map.read().unwrap().get(&99u64).copied();
        assert!(
            resolved.is_none(),
            "missing entry must return None, not panic"
        );
    }

    /// Verify that `DdlOperation::to_bytes` / `from_bytes` round-trips work for
    /// the operations most likely to hit the forwarding path in a three-node
    /// cluster (CREATE KEYSPACE and CREATE TABLE).
    ///
    /// The forwarding path relies on JSON serialization; if the round-trip
    /// breaks, the leader will fail to decode the forwarded op.
    #[test]
    fn ddl_op_serialization_roundtrip_for_forwarding() {
        // CreateKeyspace round-trip
        let ks = simple_keyspace("fwd_ks");
        let op = DdlOperation::CreateKeyspace(ks);
        let bytes = op.to_bytes().expect("serialize");
        let decoded = DdlOperation::from_bytes(&bytes).expect("deserialize");
        assert!(
            matches!(decoded, DdlOperation::CreateKeyspace(ref k) if k.name == "fwd_ks"),
            "CreateKeyspace must survive the forwarding serialization round-trip"
        );

        // CreateTable round-trip
        let table = simple_table("fwd_ks", "fwd_tbl");
        let op = DdlOperation::CreateTable(Box::new(table));
        let bytes = op.to_bytes().expect("serialize");
        let decoded = DdlOperation::from_bytes(&bytes).expect("deserialize");
        assert!(
            matches!(
                decoded,
                DdlOperation::CreateTable(ref t)
                    if t.keyspace == "fwd_ks" && t.name == "fwd_tbl"
            ),
            "CreateTable must survive the forwarding serialization round-trip"
        );
    }

    #[tokio::test]
    async fn forward_ddl_to_leader_reconnects_missing_remote_peer_pool() {
        let (server, addr, leader_uuid) =
            start_rpc_server(MsgType::PairDdlForward, Arc::new(PairDdlAckHandler)).await;

        let peer_manager = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            Uuid::new_v4(),
            Arc::new(NoopListener),
        ));

        peer_manager.add_peer_entry((leader_uuid, addr)).await;

        let op = DdlOperation::CreateKeyspace(simple_keyspace("fwd_ks"));
        forward_ddl_to_leader(None, &peer_manager, leader_uuid, &op)
            .await
            .unwrap();

        assert!(
            peer_manager.has_peer(leader_uuid),
            "DDL forward path should reconnect and cache the leader peer"
        );

        server.shutdown(std::time::Duration::from_millis(50)).await;
    }

    /// Verify that the `ClusterDdlForwardHandler` returns `None` for non-DDL
    /// messages (wrong message type).
    ///
    /// This is a pure unit test that does NOT require a live Raft instance
    /// because openraft's `Raft::new` is async and needs a running cluster.
    /// We verify the message-type guard in the handler at the codec level.
    #[tokio::test]
    async fn test_forming_ddl_path_queues_and_returns_error() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let ddl = DdlPath::Forming { queue: tx };
        let op = DdlOperation::CreateKeyspace(simple_keyspace("should_queue"));
        let err = ddl.execute(op).await.unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("formation in progress"),
            "Forming error must mention 'formation in progress', got: {msg}"
        );
        // Verify the operation was queued
        let queued = rx.try_recv().expect("DDL should be queued");
        match queued {
            DdlOperation::CreateKeyspace(ks) => assert_eq!(ks.name, "should_queue"),
            other => panic!("expected CreateKeyspace, got: {other:?}"),
        }
    }

    /// A path that is not forming is returned at once: no wait, no log.
    #[tokio::test]
    async fn load_settled_returns_a_non_forming_path_immediately() {
        let swap = arc_swap::ArcSwap::from_pointee(DdlPath::Unavailable);
        let started = std::time::Instant::now();
        let path = load_settled(&swap, std::time::Duration::from_secs(5))
            .await
            .expect("a non-forming path is returned");
        assert_eq!(path.kind(), "unavailable");
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "a non-forming path must not wait: {:?}",
            started.elapsed()
        );
    }

    /// A DDL that arrives while the node is forming waits for the formation
    /// task to publish the path, then runs on THAT path — never on `Forming`,
    /// where it used to be refused with a false "peer lost" (forge t_0cfbb511).
    #[tokio::test]
    async fn load_settled_waits_for_formation_to_publish_the_path() {
        let (queue, _rx) = tokio::sync::mpsc::channel(1);
        let swap = Arc::new(arc_swap::ArcSwap::from_pointee(DdlPath::Forming { queue }));
        let publisher = Arc::clone(&swap);
        let publish_after = std::time::Duration::from_millis(150);
        let task = tokio::spawn(async move {
            tokio::time::sleep(publish_after).await;
            // Stand-in for the formation task publishing its outcome.
            publisher.store(Arc::new(DdlPath::Unavailable));
        });
        let started = std::time::Instant::now();
        let path = load_settled(&swap, std::time::Duration::from_secs(10))
            .await
            .expect("formation published within the bound");
        assert_eq!(path.kind(), "unavailable", "must return the published path");
        assert!(
            started.elapsed() >= publish_after,
            "must not return before the path was published: {:?}",
            started.elapsed()
        );
        task.await.expect("publisher task");
    }

    /// Formation that does not publish within the bound fails the DDL loudly
    /// and retryably, naming formation as the cause and saying nothing was
    /// applied. It never hangs past the bound.
    #[tokio::test]
    async fn load_settled_refuses_with_a_formation_error_after_the_bound() {
        let (queue, mut rx) = tokio::sync::mpsc::channel(1);
        let swap = arc_swap::ArcSwap::from_pointee(DdlPath::Forming { queue });
        let bound = std::time::Duration::from_millis(100);
        let started = std::time::Instant::now();
        let Err(err) = load_settled(&swap, bound).await else {
            panic!("formation never published, yet a path was returned");
        };
        let elapsed = started.elapsed();
        match err.kind() {
            crate::error::ClusterErrorKind::DdlFormationInProgress {
                waited_ms,
                bound_ms,
            } => {
                assert_eq!(*bound_ms, 100);
                assert!(*waited_ms >= 100, "waited only {waited_ms}ms");
            }
            other => panic!("expected DdlFormationInProgress, got {other:?}"),
        }
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "the wait must end at its bound, took {elapsed:?}"
        );
        let msg = err.to_string();
        assert!(msg.contains("formation in progress"), "got: {msg}");
        assert!(msg.contains("not applied"), "got: {msg}");
        assert!(msg.contains("retry"), "got: {msg}");
        assert!(
            !msg.contains("peer lost"),
            "must not report a false cause: {msg}"
        );
        assert!(
            rx.try_recv().is_err(),
            "a refused DDL must not also be queued for a later silent replay"
        );
    }

    #[tokio::test]
    async fn forming_ddl_path_fails_fast_when_bounded_queue_is_full() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let ddl = DdlPath::Forming { queue: tx };

        let first = DdlOperation::CreateKeyspace(simple_keyspace("first"));
        let first_err = ddl.execute(first).await.unwrap_err();
        assert!(first_err.to_string().contains("formation in progress"));

        let second = DdlOperation::CreateKeyspace(simple_keyspace("second"));
        let second_err = ddl.execute(second).await.unwrap_err();
        assert!(
            second_err.to_string().contains("queue is full"),
            "a saturated formation queue must fail immediately: {second_err}"
        );

        let queued = rx.try_recv().expect("first operation remains queued");
        assert!(matches!(queued, DdlOperation::CreateKeyspace(_)));
        assert!(
            rx.try_recv().is_err(),
            "bounded capacity must prevent a second queued operation"
        );
    }

    #[test]
    fn ddl_operation_from_bytes_handles_malformed_payload() {
        // Confirm that a garbage payload produces an error, not a panic.
        let result = DdlOperation::from_bytes(b"{not json}");
        assert!(
            result.is_err(),
            "malformed JSON must produce an error from DdlOperation::from_bytes"
        );
        assert!(
            matches!(
                result.unwrap_err().kind(),
                crate::error::ClusterErrorKind::Internal(_)
            ),
            "error must be ClusterError::Internal"
        );
    }

    // -- apply_direct tests for remaining DDL operation variants -----------

    /// Applying a replicated CREATE INDEX must build the index HERE, not just
    /// record it in schema.
    ///
    /// Only the node that executes the DDL used to call `engine.add_index`.
    /// Every other node wrote the schema row and the system-table row and
    /// stopped, so its table did not have the index while its schema said it
    /// did. Reads on that node then refused the index outright:
    ///
    ///   secondary index 'idx_entity_by_tenant' is not declared on this node's
    ///   table, so it cannot answer
    ///
    /// which is what took every ferrosa-memory entity stream down, on `main`
    /// and on every open PR of that repo (t_12457d3e, t_1f2741a0). It looked
    /// intermittent because a restart repairs it: `reload_indexes_from_system_schema`
    /// rebuilds indexes from the system table at startup, so the index becomes
    /// real at the next boot rather than at CREATE INDEX.
    ///
    /// `DropIndex` in this same match has always called `engine.drop_index`.
    /// Create and drop now agree that the engine is part of applying index DDL.
    #[tokio::test]
    async fn direct_create_index_wires_the_index_into_this_nodes_engine() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());
        // `system_schema.indexes` must be a registered table before its rows
        // can be written (bootstrap ordering).
        engine.register_system_tables().unwrap();
        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("idx_ks")))
            .await
            .unwrap();
        ddl.execute(DdlOperation::CreateTable(Box::new(indexable_table(
            "idx_ks", "people",
        ))))
        .await
        .unwrap();

        ddl.execute(DdlOperation::CreateIndex(ferrosa_schema::IndexMetadata {
            keyspace: "idx_ks".to_string(),
            table: "people".to_string(),
            name: "people_email_idx".to_string(),
            index_type: ferrosa_index::IndexType::BTree,
            target_columns: vec!["email".to_string()],
            filter_predicate: None,
            options: HashMap::new(),
        }))
        .await
        .unwrap();

        let table_id = ferrosa_storage::TableId::new("idx_ks", "people");
        assert!(
            engine.declares_index(&table_id, "people_email_idx"),
            "the schema records the index on this node, so this node's table must \
             have it too — otherwise reads here refuse an index the cluster believes \
             exists, and only a restart repairs it"
        );
    }

    /// A partition-key column index must be wired as one.
    ///
    /// `storage_column_index` has no ordinal for a partition-key column — the
    /// value lives in the key bytes — so the generic `add_index` cannot carry
    /// it. This is the shape that started the whole line of work
    /// (`entity_store` keyed `((tenant_id, session_id), entity_id)` with an
    /// index on `tenant_id`), and the replicated path has to pick the same
    /// variant the executing node picks.
    #[tokio::test]
    async fn direct_create_index_on_a_partition_key_column_is_wired_too() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());
        // `system_schema.indexes` must be a registered table before its rows
        // can be written (bootstrap ordering).
        engine.register_system_tables().unwrap();
        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("pk_idx_ks")))
            .await
            .unwrap();
        ddl.execute(DdlOperation::CreateTable(Box::new(indexable_table(
            "pk_idx_ks",
            "entity_store",
        ))))
        .await
        .unwrap();

        ddl.execute(DdlOperation::CreateIndex(ferrosa_schema::IndexMetadata {
            keyspace: "pk_idx_ks".to_string(),
            table: "entity_store".to_string(),
            name: "idx_by_id".to_string(),
            index_type: ferrosa_index::IndexType::BTree,
            target_columns: vec!["id".to_string()],
            filter_predicate: None,
            options: HashMap::new(),
        }))
        .await
        .unwrap();

        let table_id = ferrosa_storage::TableId::new("pk_idx_ks", "entity_store");
        assert!(
            engine.declares_index(&table_id, "idx_by_id"),
            "a partition-key column index must be wired through add_partition_key_index; \
             wiring it as a cell index (or not at all) leaves it permanently empty"
        );
    }

    #[tokio::test]
    async fn direct_drop_keyspace_removes_from_schema() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        // Create then drop.
        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("drop_ks")))
            .await
            .unwrap();
        assert!(schema.snapshot().keyspaces.contains_key("drop_ks"));

        ddl.execute(DdlOperation::DropKeyspace("drop_ks".into()))
            .await
            .unwrap();
        assert!(!schema.snapshot().keyspaces.contains_key("drop_ks"));
    }

    #[tokio::test]
    async fn direct_drop_table_removes_from_schema() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("dtks")))
            .await
            .unwrap();
        let table = simple_table("dtks", "tbl");
        ddl.execute(DdlOperation::CreateTable(Box::new(table)))
            .await
            .unwrap();
        assert!(schema
            .snapshot()
            .tables
            .contains_key(&("dtks".into(), "tbl".into())));

        // Exercise the async boundary with a real queued/running compaction.
        let tid = ferrosa_storage::TableId::new("dtks", "tbl");
        for value in 0u8..2 {
            let key = ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(vec![
                    value;
                    16
                ]));
            let row = ferrosa_sstable::types::Row {
                clustering: vec![],
                cells: vec![],
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(
                    1000 + i64::from(value),
                ),
            };
            engine
                .write(&tid, &key, Arc::new(row), 1000 + i64::from(value))
                .unwrap();
            engine.flush(&tid).unwrap();
        }
        // Hold the compaction at its first input open until released, so the
        // drop below always meets an IN-FLIGHT compaction. Without the hold a
        // two-SSTable compaction could finish first and the test would not
        // exercise drop-during-compaction at all (it failed that way once).
        use ferrosa_storage::compaction::cancel_harness::{CancelHookGuard, CancelPoint};
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = std::sync::Mutex::new(Some(entered_tx));
        let release_rx = std::sync::Mutex::new(release_rx);
        let _hold = CancelHookGuard::install(
            tid.to_string(),
            Arc::new(move |point| {
                if point != CancelPoint::InputOpen {
                    return;
                }
                // Only the first InputOpen holds; the sender is taken once.
                let Some(entered) = entered_tx.lock().unwrap().take() else {
                    return;
                };
                entered.send(()).expect("test is waiting for the hold");
                release_rx
                    .lock()
                    .unwrap()
                    .recv()
                    .expect("test releases the held compaction");
            }),
        );
        engine.force_compact_all();
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the forced compaction never reached its first input open");

        // In flight: the non-waiting unregister must refuse.
        let err = engine
            .unregister_table(&tid)
            .expect_err("unregister must refuse while a compaction is in flight");
        assert!(err.to_string().contains("active compaction"), "{err}");

        // The DDL drop must wait for the in-flight compaction: its first poll
        // blocks in the compaction drain, and it completes once released.
        let mut drop_table = Box::pin(ddl.execute(DdlOperation::DropTable {
            keyspace: "dtks".into(),
            table: "tbl".into(),
        }));
        assert!(
            futures::poll!(&mut drop_table).is_pending(),
            "DROP TABLE must wait for the in-flight compaction to drain"
        );
        release_tx.send(()).expect("the held compaction is waiting");
        drop_table.await.unwrap();
        assert!(!schema
            .snapshot()
            .tables
            .contains_key(&("dtks".into(), "tbl".into())));
    }

    /// End-to-end P0 regression for
    /// bug-sstable-writer-produces-zero-byte-rows-db.md: create a table, write
    /// a row, ALTER TABLE ADD COLUMN, write a row that uses the new column,
    /// flush, and read both rows back. Without the storage-engine schema
    /// propagation the second write would either drift cell parsing (old bug)
    /// or hit the writer's fail-loud assertion (new bug). Both must be fixed.
    #[tokio::test]
    async fn direct_alter_table_propagates_schema_to_storage() {
        use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
        use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
        use ferrosa_schema::metadata::table::TableUpdates;
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine: engine.clone(),
        };

        // Create keyspace + table with a single regular column.
        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("ks")))
            .await
            .unwrap();
        let mut table = simple_table("ks", "evolving");
        table.columns.insert(
            "v".into(),
            ColumnMetadata {
                name: "v".into(),
                kind: ColumnKind::Regular,
                position: 1,
                column_type: "text".into(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        ddl.execute(DdlOperation::CreateTable(Box::new(table)))
            .await
            .unwrap();

        let tid = ferrosa_storage::TableId::new("ks", "evolving");

        // Write a row with the single regular column and flush.
        let key1 = DecoratedKey::new(PartitionKey::new(uuid::Uuid::new_v4().as_bytes().to_vec()));
        let row1 = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"before".to_vec(), 1_000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1_000),
        };
        engine.write(&tid, &key1, Arc::new(row1), 1_000).unwrap();
        engine.flush_all().unwrap();

        // ALTER TABLE ADD extra text column.
        ddl.execute(DdlOperation::AlterTable {
            keyspace: "ks".into(),
            table: "evolving".into(),
            updates: Box::new(TableUpdates {
                params: None,
                add_columns: vec![ColumnMetadata {
                    name: "extra".into(),
                    kind: ColumnKind::Regular,
                    position: 2,
                    column_type: "text".into(),
                    clustering_order: ClusteringOrder::None,
                    mask: None,
                    char_width: None,
                }],
                drop_columns: vec![],
                extensions: None,
            }),
        })
        .await
        .unwrap();

        // Write a row that includes the newly-added column. Pre-fix, flush would
        // produce a silently corrupt SSTable (cell col_idx=1 with num_columns=1).
        // Post-fix, the propagated schema gives num_columns=2 and flush succeeds.
        let key2 = DecoratedKey::new(PartitionKey::new(uuid::Uuid::new_v4().as_bytes().to_vec()));
        let row2 = Row {
            clustering: vec![],
            cells: vec![
                (0, CellValue::live(b"after_v".to_vec(), 2_000)),
                (1, CellValue::live(b"after_extra".to_vec(), 2_000)),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(2_000),
        };
        engine.write(&tid, &key2, Arc::new(row2), 2_000).unwrap();
        engine.flush_all().unwrap();

        // Both rows must be readable.
        let r1 = engine.read(&tid, &key1).unwrap();
        assert!(r1.is_some(), "pre-ALTER row must survive");
        let r2 = engine.read(&tid, &key2).unwrap();
        assert!(r2.is_some(), "post-ALTER row must survive");
        let r2_cells = &r2.unwrap().rows[0].cells;
        assert_eq!(r2_cells.len(), 2, "post-ALTER row must have 2 cells");
    }

    #[tokio::test]
    async fn direct_alter_keyspace() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine,
        };

        ddl.execute(DdlOperation::CreateKeyspace(simple_keyspace("alks")))
            .await
            .unwrap();

        let updates = ferrosa_schema::KeyspaceUpdates {
            durable_writes: Some(false),
            replication: None,
        };
        ddl.execute(DdlOperation::AlterKeyspace {
            name: "alks".into(),
            updates,
        })
        .await
        .unwrap();

        let snap = schema.snapshot();
        let ks = snap.keyspaces.get("alks").unwrap();
        assert!(
            !ks.durable_writes,
            "durable_writes should be false after alter"
        );
    }

    #[tokio::test]
    async fn direct_create_and_drop_role() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine,
        };

        let role = ferrosa_schema::RoleMetadata {
            name: "test_role".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        ddl.execute(DdlOperation::CreateRole(role)).await.unwrap();
        assert!(schema.snapshot().roles.contains_key("test_role"));

        ddl.execute(DdlOperation::DropRole("test_role".into()))
            .await
            .unwrap();
        assert!(!schema.snapshot().roles.contains_key("test_role"));
    }

    #[tokio::test]
    async fn direct_alter_role() {
        let dir = tempfile::tempdir().unwrap();
        let schema = test_schema();
        let engine = test_storage(dir.path());

        let ddl = DdlPath::Direct {
            schema: schema.clone(),
            engine,
        };

        let role = ferrosa_schema::RoleMetadata {
            name: "ar_role".to_string(),
            is_superuser: false,
            can_login: false,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        ddl.execute(DdlOperation::CreateRole(role)).await.unwrap();

        let updates = ferrosa_schema::RoleUpdates {
            is_superuser: None,
            can_login: Some(true),
            password: None,
            hashed_password: None,
            member_of: None,
        };
        ddl.execute(DdlOperation::AlterRole {
            name: "ar_role".into(),
            updates,
        })
        .await
        .unwrap();

        let snap = schema.snapshot();
        let role = snap.roles.get("ar_role").unwrap();
        assert!(role.can_login, "role should have login enabled after alter");
    }

    // -- ddl_op_to_raft_command for remaining variants --------------------

    #[test]
    fn ddl_op_to_raft_command_alter_keyspace() {
        let updates = ferrosa_schema::KeyspaceUpdates {
            durable_writes: Some(false),
            replication: None,
        };
        let op = DdlOperation::AlterKeyspace {
            name: "ks".into(),
            updates,
        };
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(cmd.op, RaftOp::AlterKeyspace { ref name, .. } if name == "ks"));
    }

    #[test]
    fn ddl_op_to_raft_command_alter_table() {
        let updates = Box::new(ferrosa_schema::TableUpdates {
            params: None,
            add_columns: vec![],
            drop_columns: vec![],
            extensions: None,
        });
        let op = DdlOperation::AlterTable {
            keyspace: "ks".into(),
            table: "tbl".into(),
            updates,
        };
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(
            cmd.op,
            RaftOp::AlterTable { ref keyspace, ref table, .. }
            if keyspace == "ks" && table == "tbl"
        ));
    }

    #[test]
    fn ddl_op_to_raft_command_create_role() {
        let role = ferrosa_schema::RoleMetadata {
            name: "role1".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: None,
            member_of: HashSet::new(),
            scram: None,
        };
        let op = DdlOperation::CreateRole(role);
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(cmd.op, RaftOp::CreateRole(ref r) if r.name == "role1"));
    }

    #[test]
    fn ddl_op_to_raft_command_drop_role() {
        let op = DdlOperation::DropRole("role1".into());
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(cmd.op, RaftOp::DropRole(ref n) if n == "role1"));
    }

    #[test]
    fn ddl_op_to_raft_command_create_index() {
        let idx = ferrosa_schema::IndexMetadata {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            name: "idx1".to_string(),
            index_type: ferrosa_index::IndexType::BTree,
            target_columns: vec!["col".to_string()],
            filter_predicate: None,
            options: HashMap::new(),
        };
        let op = DdlOperation::CreateIndex(idx);
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(cmd.op, RaftOp::CreateIndex(ref i) if i.name == "idx1"));
    }

    #[test]
    fn ddl_op_to_raft_command_drop_index() {
        let op = DdlOperation::DropIndex {
            keyspace: "ks".into(),
            table: "tbl".into(),
            index: "idx1".into(),
        };
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(
            cmd.op,
            RaftOp::DropIndex { ref keyspace, ref table, ref index }
            if keyspace == "ks" && table == "tbl" && index == "idx1"
        ));
    }

    #[test]
    fn ddl_op_to_raft_command_grant() {
        use ferrosa_schema::{GrantEntry, Permission, Resource};
        let entry = GrantEntry {
            role: "user1".to_string(),
            resource: Resource::AllKeyspaces,
            permissions: std::iter::once(Permission::Select).collect(),
        };
        let op = DdlOperation::Grant(entry);
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(cmd.op, RaftOp::Grant(ref e) if e.role == "user1"));
    }

    #[test]
    fn ddl_op_to_raft_command_revoke() {
        use ferrosa_schema::{Permission, Resource};
        let op = DdlOperation::Revoke {
            role: "user1".to_string(),
            resource: Resource::AllKeyspaces,
            permission: Permission::Select,
        };
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(
            cmd.op,
            RaftOp::Revoke { ref role, .. } if role == "user1"
        ));
    }

    #[test]
    fn ddl_op_to_raft_command_alter_role() {
        let updates = ferrosa_schema::RoleUpdates {
            is_superuser: Some(true),
            can_login: None,
            password: None,
            hashed_password: None,
            member_of: None,
        };
        let op = DdlOperation::AlterRole {
            name: "r1".into(),
            updates,
        };
        let cmd = ddl_op_to_raft_command(&op);
        assert!(matches!(cmd.op, RaftOp::AlterRole { ref name, .. } if name == "r1"));
    }
}

/// The call-site contract: what a DDL that has already committed in its own DC
/// does about the other DCs. This is the decision that tells a CQL client whether
/// its DDL succeeded, so it is pinned here — with a recording relay, no transport.
#[cfg(test)]
mod relay_after_commit_tests {
    use super::*;
    use crate::accord::cross_dc_dispatch::{CrossDcOutcome, FanoutReport};
    use crate::consistency::ConsistencyLevel;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::OnceLock;

    fn a_ddl(name: &str) -> DdlOperation {
        use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
        let mut options = std::collections::HashMap::new();
        options.insert("replication_factor".to_string(), "3".to_string());
        DdlOperation::CreateKeyspace(KeyspaceMetadata {
            name: name.to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "NetworkTopologyStrategy".to_string(),
                options,
            },
        })
    }

    /// Answers with a scripted outcome and counts how it was called.
    ///
    /// Counting, not recording: the contract this stands in for is "one copy per
    /// remote DC" -- a COUNT -- so a lock-free `AtomicUsize` carries the
    /// assertion, and the one level the caller passed is kept in a `OnceLock`
    /// (a CAS, not a lock). A `Mutex<Vec<_>>` would allocate on every call and
    /// invite an assertion about an ORDER the relay never promised.
    struct RecordingRelay {
        calls: AtomicUsize,
        last_cl: OnceLock<ConsistencyLevel>,
        outcome: CrossDcOutcome,
    }

    impl RecordingRelay {
        fn answering(outcome: CrossDcOutcome) -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                last_cl: OnceLock::new(),
                outcome,
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        fn last_cl(&self) -> Option<&ConsistencyLevel> {
            self.last_cl.get()
        }
    }

    #[async_trait::async_trait]
    impl DdlRelay for RecordingRelay {
        async fn relay_committed_ddl(
            &self,
            _op: &DdlOperation,
            cl: ConsistencyLevel,
        ) -> CrossDcOutcome {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // First level wins; the assertions read the level actually asked for.
            let _ = self.last_cl.set(cl);
            self.outcome.clone()
        }
    }

    fn report(delivered: &[&str], failed: &[&str]) -> FanoutReport {
        FanoutReport {
            delivered: delivered.iter().map(|dc| (*dc).to_string()).collect(),
            failed: failed.iter().map(|dc| (*dc).to_string()).collect(),
            ..FanoutReport::default()
        }
    }

    /// Every remote DC took the DDL → the client's DDL is done, and the relay was
    /// asked at the level the caller gave.
    #[tokio::test]
    async fn a_ddl_every_dc_took_is_success_and_relays_at_the_given_level() {
        let relay =
            RecordingRelay::answering(CrossDcOutcome::Complete(report(&["eu-west-1"], &[])));
        let handle: Arc<dyn DdlRelay> = relay.clone();

        let outcome = relay_after_commit(
            Some(&handle),
            &a_ddl("relayed_at_each_quorum"),
            ConsistencyLevel::EachQuorum,
        )
        .await;

        assert!(outcome.is_ok(), "outcome: {outcome:?}");
        assert_eq!(
            relay.calls(),
            1,
            "exactly one copy is asked for, whatever the DC count"
        );
        assert_eq!(
            relay.last_cl(),
            Some(&ConsistencyLevel::EachQuorum),
            "the caller's level is what the relay is asked for"
        );
    }

    /// A strict level that missed a DC must fail the DDL: the schema is committed
    /// here and missing there, and a client told 'created' would have been lied to.
    #[tokio::test]
    async fn a_strict_ddl_that_missed_a_dc_fails_and_names_it() {
        let relay = RecordingRelay::answering(CrossDcOutcome::NotSatisfied {
            missing: vec!["eu-west-1".to_string()],
            report: report(&[], &["eu-west-1"]),
        });
        let handle: Arc<dyn DdlRelay> = relay.clone();

        let outcome = relay_after_commit(
            Some(&handle),
            &a_ddl("strict_missed"),
            ConsistencyLevel::EachQuorum,
        )
        .await;

        let err = outcome.expect_err("a missed DC at EACH_QUORUM must not be success");
        let message = err.to_string();
        assert!(
            message.contains("eu-west-1"),
            "the error must name the DC that did not take the DDL: {message}"
        );
        assert!(
            message.contains("EachQuorum"),
            "and the level that required it: {message}"
        );
    }

    /// A level that does not span DCs is satisfied by the local commit: the copy
    /// is owed (the relay already counted it) and the client is not held.
    #[tokio::test]
    async fn a_ddl_owed_to_a_remote_dc_does_not_fail_the_client() {
        let relay = RecordingRelay::answering(CrossDcOutcome::PendingLocally {
            owed: vec!["eu-west-1".to_string()],
            report: report(&[], &["eu-west-1"]),
        });
        let handle: Arc<dyn DdlRelay> = relay.clone();

        let outcome = relay_after_commit(
            Some(&handle),
            &a_ddl("owed_to_dc2"),
            ConsistencyLevel::LocalQuorum,
        )
        .await;

        assert!(
            outcome.is_ok(),
            "LOCAL_QUORUM committed here; the far DC's copy is a repair debt, not a failure"
        );
        assert_eq!(relay.calls(), 1);
    }

    /// Single-DC and pair modes have no other DC, so a committed DDL owes
    /// nobody — and no relay is required for the path to work.
    #[tokio::test]
    async fn a_ddl_with_no_relay_and_a_single_dc_owes_nobody() {
        let outcome =
            relay_after_commit(None, &a_ddl("single_dc"), ConsistencyLevel::EachQuorum).await;
        assert!(outcome.is_ok(), "outcome: {outcome:?}");

        let relay = RecordingRelay::answering(CrossDcOutcome::SingleDc);
        let handle: Arc<dyn DdlRelay> = relay.clone();
        let outcome = relay_after_commit(
            Some(&handle),
            &a_ddl("no_other_dc"),
            ConsistencyLevel::EachQuorum,
        )
        .await;
        assert!(outcome.is_ok(), "outcome: {outcome:?}");
    }
}

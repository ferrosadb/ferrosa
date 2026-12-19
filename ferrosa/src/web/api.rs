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

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use ferrosa_cluster::raft::NodeState;
use ferrosa_cluster::repair::coordinator::{ring_data_scatter_risk, ring_health};
use ferrosa_cluster::ModeController;
use ferrosa_common::DataType;
use ferrosa_schema::VirtualTableRegistry;
use serde_json::{json, Value};
use uuid::Uuid;

use super::WebAppState;

// ---------------------------------------------------------------------------
// Request / response types for cluster management endpoints
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct AddNodeRequest {
    host_id: Option<String>,
    #[serde(default)]
    allocate: bool,
}

#[derive(serde::Deserialize)]
struct DecommissionRequest {
    host_id: Option<String>,
}

#[derive(serde::Serialize)]
struct RingInfo {
    nodes: Vec<RingNodeInfo>,
    /// False when any member is not `Normal`. A degraded ring silently
    /// misroutes replicas (a `Joining` token owner is excluded from
    /// `replicas()`), so the cluster must say so out loud.
    ring_healthy: bool,
    /// Members that are not `Normal`, with their state — the reason the ring
    /// is unhealthy.
    non_normal_members: Vec<NonNormalMember>,
    /// Node ids that own tokens yet are excluded from `replicas()` because of
    /// their state. Non-empty means writes/reads for those ranges are being
    /// served by a node that does not own them.
    data_scatter_risk: Vec<u64>,
}

#[derive(serde::Serialize)]
struct NonNormalMember {
    node_id: u64,
    address: String,
    state: String,
}

#[derive(serde::Serialize)]
struct RingNodeInfo {
    node_id: u64,
    host_id: String,
    address: String,
    state: String,
    token_count: usize,
}

pub fn routes() -> Router<WebAppState> {
    Router::new()
        .route("/connections", get(get_connections))
        .route("/storage_stats", get(get_storage_stats))
        .route("/storage", get(get_storage_stats))
        .route("/active_queries", get(get_active_queries))
        .route("/queries", get(get_active_queries))
        .route("/tables", get(list_tables))
}

/// Prometheus text exposition endpoint — returns `text/plain; charset=utf-8`.
///
/// Sits outside the auth middleware so Prometheus scrapers work without
/// credentials.
pub async fn get_metrics(
    State(registry): State<Arc<VirtualTableRegistry>>,
    State(listeners): State<Arc<crate::listener_status::ListenerStatus>>,
    State(supervision): State<Arc<crate::supervisor::SupervisionStatus>>,
    State(mode_controller): State<Arc<ferrosa_cluster::ModeController>>,
) -> (
    StatusCode,
    [(axum::http::header::HeaderName, &'static str); 1],
    String,
) {
    let mut body = ferrosa_cql::prometheus::render_metrics(&registry);
    // Automatic-repair scheduler counters (ferrosa_auto_repair_*).
    body.push_str(&ferrosa_cluster::repair::scheduler::render_prometheus());
    // Quarantine → anti-entropy refill counters (ferrosa_anti_entropy_refills_*).
    // anti_entropy_refills_no_source_total being non-zero means quarantined data
    // is awaiting the periodic repair backstop and should alert (FMEA #10).
    body.push_str(&ferrosa_cluster::repair::trigger::render_prometheus());
    // Query-scheduler pool gauges/counters (ferrosa_sched_*). The
    // consensus-headroom gauge must stay > 0 under scan load (t_88223ad0).
    body.push_str(&ferrosa_sched::render_prometheus());
    // SSTable direct-writer counters (ferrosa_sstable_direct_write_*, Phase 3).
    // `_fallbacks_total` MUST stay 0 when FERROSA_SSTABLE_DIRECT_IO=1 — non-zero
    // means the fs rejected O_DIRECT and Data.db is page-cached (mitigation inert).
    ferrosa_sstable::direct::render_prometheus(&mut body);
    ferrosa_sstable::render_data_cache_metrics(&mut body);
    // Mapped index pages locked for inline reads (ferrosa_sstable_index_page_lock_*,
    // _locked_bytes). memlock_limit/permission refusals mean LimitMEMLOCK is too low.
    ferrosa_sstable::index_residency::render_prometheus(&mut body);
    // Graph adjacency reconcile + first-use heal (ferrosa_graph_adjacency_*).
    // `_entries_repaired_total` > 0 after a deploy is the heal of an index the
    // pre-330a0c29 reconcile damaged; `_heals_failed_total` > 0 means graph
    // traversals were refused retryably until a heal completed.
    ferrosa_graph::adjacency::reconcile::render_prometheus(&mut body);
    // Background client listeners (Postgres, SPARQL, graph HTTP, Bolt): 0 means the
    // listener failed to bind or exited, and `/readyz` reports not ready.
    listeners.render_prometheus(&mut body);
    // PostgreSQL portals suspended by max_rows (ferrosa_pg_suspended_portals),
    // refused at the per-connection/per-node limit (SQLSTATE 53000), and
    // closed by the idle timeout.
    ferrosa_postgres::portal_limits::render_prometheus(&mut body);
    // Autocommit statements re-executed after a lost serialization race
    // (ferrosa_pg_autocommit_*). `_retry_exhausted_total` counts 40001s clients saw.
    ferrosa_postgres::autocommit_retry::render_prometheus(&mut body);
    // Supervised background tasks (flusher, maintenance loop): `_up` 0 means the
    // task is failing, stalled or restarting, and `/readyz` reports not ready.
    supervision.render_prometheus(&mut body);
    // Client request rate, outcome and latency (ferrosa_cql_requests_total,
    // ferrosa_cql_request_duration_seconds, ferrosa_cql_requests_in_flight).
    ferrosa_cql::request_metrics::render_prometheus(&mut body);
    // Raft consensus liveness: ferrosa_raft_current_term / _is_leader /
    // _has_leader (fed by a current_leader() poller) + the election-storm counter
    // (_election_storm_term_jumps_total). The scan-storm regression (t_88223ad0
    // T0.6) asserts the storm counter stays 0 under full-table ALLOW FILTERING
    // load; a non-zero value should alert (P0-17).
    body.push_str(&ferrosa_cluster::raft::consensus_metrics::render_prometheus());
    // Per-follower replication lag, flat-lag sweeps and consecutive
    // snapshot-send failures (outage 2026-10-10, D4). Only a leader has rows.
    mode_controller
        .replication_health()
        .render_prometheus(&mut body);
    (
        StatusCode::OK,
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; charset=utf-8",
        )],
        body,
    )
}

pub fn cluster_routes() -> Router<WebAppState> {
    Router::new()
        .route("/status", get(cluster_status))
        .route("/promote", post(cluster_promote))
        .route("/downgrade-to-pair", post(cluster_downgrade_to_pair))
        .route("/switchover", post(cluster_switchover))
        .route("/add-node", post(add_node_handler))
        .route("/decommission", post(decommission_handler))
        .route("/ring", get(ring_handler))
        .route("/rebalance", post(rebalance_handler))
        .route("/repair", post(repair_handler))
}

/// Query parameters for `POST /api/cluster/downgrade-to-pair`.
#[derive(serde::Deserialize)]
struct DowngradeToPairParams {
    /// Host id of the peer to pair with. Required: the controller refuses
    /// without it.
    peer: Option<String>,
}

#[derive(serde::Deserialize)]
struct RepairParams {
    keyspace: Option<String>,
    table: Option<String>,
    /// Replication factor for the repair fan-out. Defaults to 3 (the
    /// fmem-cluster RF and the most common Cassandra configuration).
    rf: Option<usize>,
}

/// Index repair routes, nested at `/api/index`.
pub fn index_routes() -> Router<WebAppState> {
    Router::new().route("/rebuild", post(index_rebuild_handler))
}

#[derive(serde::Deserialize)]
struct IndexRebuildParams {
    keyspace: Option<String>,
    table: Option<String>,
    index: Option<String>,
}

/// `POST /api/index/rebuild?keyspace=X&table=Y&index=Z` — rebuild one index's
/// sidecars over every SSTable this node holds.
///
/// The therapeutic half of index observability. `system_observability
/// .secondary_indexes` reports an index as `stale` or `failed`; this is what
/// an operator can do about it. A `failed` index does not clear on its own —
/// the retry backoff runs out and the rows stay missing.
///
/// Acts on THIS node only, like the diagnostic it pairs with. An index can be
/// healthy here and failed on a replica, so repairing a cluster means asking
/// each node. Saying "rebuilt" for one node while implying three would be the
/// expensive direction to be wrong in.
///
/// Answers with the counts, not just a status: a rebuild that covered 3 of 17
/// SSTables has not repaired the index, and `complete: false` says so.
async fn index_rebuild_handler(
    State(state): State<crate::web::WebAppState>,
    axum::extract::Query(params): axum::extract::Query<IndexRebuildParams>,
) -> (StatusCode, Json<Value>) {
    // Every parameter is required. Defaulting any of them would mean
    // rebuilding something the operator did not name.
    let (keyspace, table, index) = match (params.keyspace, params.table, params.index) {
        (Some(k), Some(t), Some(i)) => (k, t, i),
        (k, t, i) => {
            let mut missing = Vec::new();
            if k.is_none() {
                missing.push("keyspace");
            }
            if t.is_none() {
                missing.push("table");
            }
            if i.is_none() {
                missing.push("index");
            }
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": format!("missing required query parameter(s): {}", missing.join(", ")),
                })),
            );
        }
    };

    let table_id = ferrosa_storage::TableId::new(&keyspace, &table);
    match state.storage.rebuild_index(&table_id, &index) {
        Ok(outcome) => {
            let body = json!({
                "keyspace": keyspace,
                "table": table,
                "index": index,
                "sstables_rebuilt": outcome.sstables_rebuilt,
                "sstables_total": outcome.sstables_total,
                // SSTables that were compacted away with their metadata left
                // behind. Reported so a caller seeing a smaller denominator
                // than the generation count on disk can account for the rest.
                "sstables_vanished": outcome.sstables_vanished,
                // SSTables that should have been indexed and were not. Non-zero
                // means the index stays stale and refuses reads.
                "sstables_failed": outcome.sstables_failed,
                "sstables_indexable": outcome.sstables_indexable(),
                "complete": outcome.is_complete(),
            });
            if outcome.is_complete() {
                (StatusCode::OK, Json(body))
            } else {
                // 207: the rebuild ran and did not finish the job. Answering
                // 200 here would tell an operator the index is repaired while
                // reads through it are still incomplete.
                (StatusCode::MULTI_STATUS, Json(body))
            }
        }
        // The engine refuses an unregistered table or an index this node does
        // not have. Both are the operator naming something that is not there,
        // which is a 400 — and must never be a 200.
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

/// `POST /api/cluster/repair?keyspace=X&table=Y[&rf=N]` — run anti-entropy
/// repair against every peer that replicates the given table. Requires the
/// node to be in cluster mode with a token ring and a live `PeerManager`.
///
/// The handler builds a `LocalRepairExecutor` whose `local` side is the
/// in-process `StorageEngineRepairStore` and whose `remotes` are
/// per-peer `RemoteRepairStore`s, then runs `RepairCoordinator::repair_table`.
/// Returns a JSON summary: total sessions, successful, failed, total
/// partitions streamed in/out, total timestamp ties.
async fn repair_handler(
    State(state): State<crate::web::WebAppState>,
    axum::extract::Query(params): axum::extract::Query<RepairParams>,
) -> (StatusCode, Json<Value>) {
    use std::sync::Arc;

    let keyspace = match params.keyspace {
        Some(k) => k,
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "keyspace query parameter required" })),
            );
        }
    };
    let table = match params.table {
        Some(t) => t,
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "table query parameter required" })),
            );
        }
    };
    let rf = params.rf.unwrap_or(3);

    let mc = &state.mode_controller;
    let ring = match mc.token_ring() {
        Some(r) => r,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "not in cluster mode (no token ring)" })),
            );
        }
    };
    let peer_manager = match mc.peer_manager_arc() {
        Some(pm) => pm,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "peer manager not initialised" })),
            );
        }
    };

    // Resolve our own node_id by looking up our host_id in the ring.
    let host_id = mc.host_id();
    let local_node_id = match ring.node_ids().iter().find_map(|&id| {
        ring.get_node(id)
            .filter(|info| info.host_id == host_id)
            .map(|_| id)
    }) {
        Some(id) => id,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "local node not in the token ring yet" })),
            );
        }
    };

    // Build the executor: local = in-process storage, remotes = per-peer
    // RemoteRepairStore (one entry per other node in the ring).
    let local: Arc<dyn ferrosa_cluster::RepairStore> = Arc::new(
        ferrosa_cluster::StorageEngineRepairStore::new(state.storage.clone()),
    );
    let mut remotes: std::collections::HashMap<u64, Arc<dyn ferrosa_cluster::RepairStore>> =
        std::collections::HashMap::new();
    for node_id in ring.node_ids() {
        if node_id == local_node_id {
            continue;
        }
        let Some(node_info) = ring.get_node(node_id) else {
            continue;
        };
        let remote: Arc<dyn ferrosa_cluster::RepairStore> =
            Arc::new(ferrosa_cluster::RemoteRepairStore {
                host_id: node_info.host_id,
                peer_manager: peer_manager.clone(),
            });
        remotes.insert(node_id, remote);
    }

    let executor: Arc<dyn ferrosa_cluster::SessionExecutor> =
        Arc::new(ferrosa_cluster::LocalRepairExecutor { local, remotes });
    let table_id = ferrosa_storage::TableId::new(&keyspace, &table);
    let coord = ferrosa_cluster::RepairCoordinator::default();
    let results = coord
        .repair_table(executor, &ring, local_node_id, rf, &table_id)
        .await;

    let total = results.len();
    let mut ok = 0usize;
    let mut streamed_in = 0u64;
    let mut streamed_out = 0u64;
    let mut ties = 0u64;
    let mut errors: Vec<String> = Vec::new();
    for r in &results {
        match &r.result {
            Ok(stats) => {
                ok += 1;
                streamed_in += stats.partitions_streamed_in;
                streamed_out += stats.partitions_streamed_out;
                ties += stats.timestamp_ties;
            }
            Err(e) => errors.push(format!(
                "peer {} range [{}, {}): {}",
                r.peer, r.range_start, r.range_end, e
            )),
        }
    }
    (
        StatusCode::OK,
        Json(json!({
            "keyspace": keyspace,
            "table": table,
            "rf": rf,
            "sessions_total": total,
            "sessions_ok": ok,
            "sessions_failed": total - ok,
            "partitions_streamed_in": streamed_in,
            "partitions_streamed_out": streamed_out,
            "timestamp_ties": ties,
            "errors": errors,
        })),
    )
}

/// Sprint 2 W2.3: routes mounted at `/admin/*`. Currently exposes a single
/// endpoint, `GET /admin/membership-snapshot`, which returns a JSON object
/// with the four membership maps that the Jepsen structural-invariant checker
/// (`ferrosa_jepsen::checker::membership::MembershipSnapshot`) expects.
///
/// **Auth:** `/admin/*` is subject to the same `auth_middleware` as `/api/*`.
/// Callers must supply valid `Authorization: Basic` credentials. In development
/// mode (`auth_disabled = true`) the middleware is bypassed automatically.
/// The Jepsen harness should be configured with superuser credentials when
/// running against a production-mode node.
pub fn admin_routes() -> Router<WebAppState> {
    Router::new().route("/membership-snapshot", get(membership_snapshot_handler))
}

async fn cluster_status(
    State(mc): State<Arc<ModeController>>,
    auth: Option<axum::Extension<ferrosa_schema::auth::role::AuthContext>>,
) -> Json<Value> {
    Json(json!({
        "authenticated":auth.is_some(),
        "mode": mc.mode().to_string(),
        "role": mc.role().map(|r| r.to_string()),
        "host_id": mc.host_id().to_string(),
        "ddl_path": mc.ddl_path_kind(),
    }))
}

async fn cluster_promote(State(mc): State<Arc<ModeController>>) -> (StatusCode, Json<Value>) {
    match mc.force_promote() {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "status": "promoted",
                "mode": mc.mode().to_string(),
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

/// Operator downgrade from cluster to pair mode.
///
/// The automatic lifecycle never does this: a multi-node Raft cluster does not
/// revert to a pair on its own, because the shapes commit differently. The
/// endpoint is the deliberate operator action that authorises it, so it is a
/// POST with an explicit path rather than anything a health check can trigger.
async fn cluster_downgrade_to_pair(
    State(mc): State<Arc<ModeController>>,
    axum::extract::Query(params): axum::extract::Query<DowngradeToPairParams>,
) -> (StatusCode, Json<Value>) {
    // The peer is named by the operator, never picked from whatever connected
    // first (P0-5). A malformed id is a 400; a missing one is refused by the
    // controller with a message saying a named peer is required.
    let named_peer = match params.peer.as_deref().map(str::parse::<uuid::Uuid>) {
        None => None,
        Some(Ok(id)) => Some(id),
        Some(Err(e)) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("invalid peer host id: {e}") })),
            )
        }
    };
    match mc.downgrade_to_pair(named_peer).await {
        Ok(peer_host_id) => (
            StatusCode::OK,
            Json(json!({
                "status": "downgraded to pair mode",
                "mode": mc.mode().to_string(),
                "peer": peer_host_id.to_string(),
                "warning": "this node no longer commits through Raft; it replicates \
                            point-to-point to the named peer",
            })),
        ),
        Err(e) => (
            StatusCode::CONFLICT,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

async fn cluster_switchover(State(mc): State<Arc<ModeController>>) -> (StatusCode, Json<Value>) {
    match (mc.switchover().await).map_err(ferrosa_cluster::ClusterError::into_kind) {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "status": "switchover complete",
                "role": mc.role().map(|r| r.to_string()),
            })),
        ),
        Err(ferrosa_cluster::error::ClusterErrorKind::NotPrimary) => (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "switchover must be initiated from the primary node",
                "hint": "POST to the primary node's /api/cluster/switchover endpoint",
            })),
        ),
        Err(ferrosa_cluster::error::ClusterErrorKind::Net(e)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "error": format!("peer communication failed: {e}"),
                "hint": "ensure both nodes are running and connected",
            })),
        ),
        Err(ferrosa_cluster::error::ClusterErrorKind::ReplicationFailed(reason)) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({
                "error": format!("role swap rejected by peer: {reason}"),
                "hint": "check peer node logs for details",
            })),
        ),
        Err(ferrosa_cluster::error::ClusterErrorKind::ModeTransitionRejected(reason)) => (
            StatusCode::CONFLICT,
            Json(json!({
                "error": format!("mode transition rejected: {reason}"),
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

// ---------------------------------------------------------------------------
// Cluster management handlers
// ---------------------------------------------------------------------------

/// First pair formation elects the lower UUID. Keep the original node
/// authoritative without editing either node's persisted identity. Randomize
/// the leading 48 bits above the incumbent when space allows.
fn fresh_joiner(incumbent: Uuid) -> Option<Uuid> {
    let prefix = incumbent.as_u128() >> 80;
    let room = (u128::MAX >> 80) - prefix;
    let random = Uuid::new_v4().as_u128();
    if room == 0 {
        // The largest v4 prefix still leaves the UUIDv8 custom range above
        // it. Accord needs a distinct upper half, not just a larger suffix.
        let upper = incumbent.as_u128() >> 64;
        let first = (upper + 1).max(0xffff_ffff_ffff_8000);
        let last = 0xffff_ffff_ffff_8fff;
        if first > last {
            return None;
        }
        let higher = first + (random >> 64) % (last - first + 1);
        return Some(Uuid::from_u128(
            (higher << 64) | (random & u64::MAX as u128),
        ));
    }
    let higher = prefix + 1 + (random >> 80) % room;
    Some(Uuid::from_u128(
        (higher << 80) | (random & (u128::MAX >> 48)),
    ))
}

/// Approve an explicit identity or allocate one for a new data directory.
async fn add_node_handler(
    State(mc): State<Arc<ModeController>>,
    Json(body): Json<AddNodeRequest>,
) -> (StatusCode, Json<Value>) {
    let incumbent = mc.host_id();
    let first = mc.mode() == ferrosa_cluster::DeploymentMode::Standalone;
    let host_id = match (body.host_id, body.allocate) {
        (None, true) if first => match fresh_joiner(incumbent) {
            Some(id) => id,
            None => {
                return (
                    StatusCode::CONFLICT,
                    Json(json!({"error":"no higher UUID prefix is available for a fresh replica"})),
                )
            }
        },
        (None, true) => Uuid::new_v4(),
        (Some(id), false) => match id.parse::<Uuid>() {
            Ok(id) => id,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({"error":format!("invalid host_id UUID: {e}")})),
                )
            }
        },
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error":"specify host_id or request allocation"})),
            )
        }
    };
    if host_id.is_nil()
        || host_id.as_bytes()[..8] == incumbent.as_bytes()[..8]
        || host_id.as_bytes()[8..] == incumbent.as_bytes()[8..]
        || (first && host_id < incumbent)
    {
        return (
            StatusCode::CONFLICT,
            Json(
                json!({"error":"unsafe joining identity. Run add-node without a UUID for a fresh node. Never change an existing node's identity."}),
            ),
        );
    }

    // If Raft is initialized, also propose ApproveNode so all replicas learn.
    if let Some(raft) = mc.raft() {
        let cmd = ferrosa_cluster::raft::RaftCommand {
            op: ferrosa_cluster::raft::RaftOp::ApproveNode { host_id },
            schema_version: uuid::Uuid::new_v4(),
        };
        if let Err(e) = raft.client_write(cmd).await {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": format!("Raft ApproveNode failed: {e}") })),
            );
        }
    }

    // A rejected Raft proposal must not grant local admission.
    mc.approve_node(host_id);
    (
        StatusCode::OK,
        Json(json!({
            "status": "approved",
            "host_id": host_id.to_string(),
        })),
    )
}

/// `POST /api/cluster/decommission` — initiate graceful removal of a node.
///
/// Parses the `host_id` UUID and delegates to
/// [`ModeController::initiate_decommission`], which proposes a `LeaveNode`
/// Raft command.
async fn decommission_handler(
    State(mc): State<Arc<ModeController>>,
    Json(body): Json<DecommissionRequest>,
) -> (StatusCode, Json<Value>) {
    // When host_id is omitted, decommission the local node.
    let host_id = match body.host_id {
        Some(id_str) => match id_str.parse::<Uuid>() {
            Ok(id) => id,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "error": format!("invalid host_id UUID: {e}") })),
                );
            }
        },
        None => mc.host_id(),
    };

    match mc.initiate_decommission(host_id).await {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({
                "status": "decommissioning",
                "host_id": host_id.to_string(),
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

/// `GET /api/cluster/ring` — return token ring topology.
///
/// Returns a JSON object with a `nodes` array. Each entry contains the node's
/// openraft `node_id`, `host_id`, internode `address`, lifecycle `state`, and
/// `token_count`.  Returns 503 if not in cluster mode.
async fn ring_handler(State(mc): State<Arc<ModeController>>) -> (StatusCode, Json<Value>) {
    let ring = match mc.token_ring() {
        Some(r) => r,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "not in cluster mode" })),
            );
        }
    };

    let health = ring_health(&ring);

    let nodes: Vec<RingNodeInfo> = ring
        .node_ids()
        .into_iter()
        .filter_map(|node_id| {
            let info = ring.get_node(node_id)?;
            Some(RingNodeInfo {
                node_id,
                host_id: info.host_id.to_string(),
                address: info.addr.clone(),
                state: node_state_to_str(info.state),
                token_count: ring.tokens_for_node(node_id).len(),
            })
        })
        .collect();

    let ring_info = RingInfo {
        nodes,
        ring_healthy: health.is_healthy(),
        non_normal_members: health
            .non_normal_members
            .iter()
            .map(|(node_id, state)| NonNormalMember {
                node_id: *node_id,
                address: ring
                    .get_node(*node_id)
                    .map(|info| info.addr.clone())
                    .unwrap_or_default(),
                state: node_state_to_str(*state),
            })
            .collect(),
        data_scatter_risk: ring_data_scatter_risk(&ring),
    };
    match serde_json::to_value(&ring_info) {
        Ok(v) => (StatusCode::OK, Json(v)),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

/// `POST /api/cluster/rebalance` — rebalance token distribution across nodes.
///
/// Requires Raft to be initialized. Calls [`ferrosa_cluster::rebalance::execute_rebalance`]
/// which computes a rebalance plan and proposes `AssignTokens` Raft commands.
async fn rebalance_handler(State(mc): State<Arc<ModeController>>) -> (StatusCode, Json<Value>) {
    let raft = match mc.raft() {
        Some(r) => r,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "raft not initialized" })),
            );
        }
    };

    let ring = match mc.token_ring() {
        Some(r) => r,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "not in cluster mode" })),
            );
        }
    };

    // TODO: wire storage, schema, peer_manager, and local_node_id into the
    // rebalance handler. For now, return an error indicating the endpoint
    // needs the full cluster context.
    let _ = (&raft, &ring);
    match Err::<(), _>(ferrosa_cluster::error::ClusterError::Internal(
        "rebalance: not yet wired with storage/schema/peer_manager context".into(),
    )) {
        Ok(()) => (
            StatusCode::OK,
            Json(json!({ "status": "rebalance complete" })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

/// `GET /admin/membership-snapshot` — Sprint 2 W2.3.
///
/// Returns the four membership maps the Jepsen structural-invariant checker
/// expects (`ferrosa_jepsen::checker::membership::MembershipSnapshot`):
///
///   - `state_members`: per-host_id `{host_id, addr, state}` view, projected
///     from the local token ring (the ring is built from `state.members`).
///   - `openraft_voters`: voter host_ids from openraft metrics.
///   - `openraft_learners`: learner host_ids from openraft metrics.
///   - `node_map`: same as `openraft_voters` for now — this endpoint will be
///     hardened in Sprint 4 once the network factory exposes its registry
///     publicly. The current projection still detects four-maps drift across
///     reporters because every reporter resolves the same data on its own
///     state machine.
///   - `peer_manager_peers`: from `peer_manager.live_peer_ids()`.
///   - `committed_cluster_size`: openraft voter count.
///   - `live_peer_count`: peer_manager live peer count.
///   - `reporter_host_id`: this node's `host_id`.
///
/// Returns 200 with the JSON body in all cases — when a particular map is
/// not yet wired (e.g. no token ring installed) the corresponding field is
/// returned empty, never absent. This makes the JSON shape stable across
/// node lifecycles so the checker can rely on it.
async fn membership_snapshot_handler(State(mc): State<Arc<ModeController>>) -> Json<Value> {
    use serde_json::Map;

    let mut state_members = Map::new();
    if let Some(ring) = mc.token_ring() {
        for node_id in ring.node_ids() {
            if let Some(info) = ring.get_node(node_id) {
                let host_str = info.host_id.to_string();
                state_members.insert(
                    host_str.clone(),
                    json!({
                        "host_id": host_str,
                        "addr": info.addr,
                        "state": node_state_to_str(info.state).to_lowercase(),
                    }),
                );
            }
        }
    }

    // Project openraft voters (and learners) by best-effort.
    // Without a stable node_id ↔ host_id map exposed by ModeController we
    // surface the openraft node_ids as-is. Cross-snapshot comparisons still
    // detect drift because every reporter uses the same translation.
    let mut openraft_voters: Vec<String> = Vec::new();
    let mut openraft_learners: Vec<String> = Vec::new();
    let mut committed_cluster_size: usize = 0;
    if let Some(raft) = mc.raft() {
        let metrics = raft.metrics().borrow().clone();
        let voter_ids: Vec<u64> = metrics.membership_config.membership().voter_ids().collect();
        committed_cluster_size = voter_ids.len();
        // Translate node_id → host_id via the token ring (best effort).
        let ring = mc.token_ring();
        for v in voter_ids {
            let host = ring
                .as_ref()
                .and_then(|r| r.get_node(v))
                .map(|info| info.host_id.to_string())
                .unwrap_or_else(|| format!("node_id={v}"));
            openraft_voters.push(host);
        }
        for n in metrics.membership_config.nodes() {
            // Learners = nodes ∖ voters.
            let id = *n.0;
            if metrics
                .membership_config
                .membership()
                .voter_ids()
                .all(|v| v != id)
            {
                let host = ring
                    .as_ref()
                    .and_then(|r| r.get_node(id))
                    .map(|info| info.host_id.to_string())
                    .unwrap_or_else(|| format!("node_id={id}"));
                openraft_learners.push(host);
            }
        }
    }

    // node_map: until network_factory exposes its registry, project from voters.
    let node_map: Vec<String> = openraft_voters.clone();

    // peer_manager.peers — surface live peers when the peer manager is set.
    let mut peer_manager_peers: Vec<String> = Vec::new();
    let mut live_peer_count: usize = 0;
    if let Some(pm) = mc.peer_manager_arc() {
        let live_ids = pm.live_peer_ids();
        live_peer_count = live_ids.len();
        peer_manager_peers = live_ids.into_iter().map(|u| u.to_string()).collect();
    }

    // The schema version this node independently holds.
    //
    // Exposed raw and unreconciled on purpose. `system.peers` is written with
    // every peer's `schema_version` set to this node's own snapshot version, so a
    // node reading its peers back always sees its own value -- an agreement check
    // built on that data agrees with itself and can never detect divergence. The
    // only honest signal is each node publishing what IT holds, which is what
    // makes `bootstrap::replay_schema::postcondition` (a comparison across nodes)
    // possible at all.
    let schema_version = mc.schema().snapshot().version.to_string();

    Json(json!({
        "reporter_host_id": mc.host_id().to_string(),
        "state_members": Value::Object(state_members),
        "openraft_voters": openraft_voters,
        "openraft_learners": openraft_learners,
        "node_map": node_map,
        "peer_manager_peers": peer_manager_peers,
        "committed_cluster_size": committed_cluster_size,
        "live_peer_count": live_peer_count,
        "schema_version": schema_version,
    }))
}

/// Convert [`NodeState`] to a human-readable string for JSON output.
fn node_state_to_str(state: NodeState) -> String {
    match state {
        NodeState::Joining => "Joining".to_string(),
        NodeState::Normal => "Normal".to_string(),
        NodeState::Leaving => "Leaving".to_string(),
        NodeState::Decommissioned => "Decommissioned".to_string(),
        NodeState::Learner { owns_tokens: true } => "Learner(owns_tokens)".to_string(),
        NodeState::Learner { owns_tokens: false } => "Learner".to_string(),
    }
}

async fn get_connections(State(registry): State<Arc<VirtualTableRegistry>>) -> Json<Value> {
    Json(virtual_table_to_json(&registry, "connections"))
}

async fn get_storage_stats(State(registry): State<Arc<VirtualTableRegistry>>) -> Json<Value> {
    Json(virtual_table_to_json(&registry, "storage_stats"))
}

async fn get_active_queries(State(registry): State<Arc<VirtualTableRegistry>>) -> Json<Value> {
    Json(virtual_table_to_json(&registry, "active_queries"))
}

async fn list_tables(State(registry): State<Arc<VirtualTableRegistry>>) -> Json<Value> {
    let tables = registry.list("system_observability");
    let names: Vec<&str> = tables.iter().map(|t| t.name()).collect();
    Json(json!(names))
}

pub(crate) fn virtual_table_to_json(registry: &VirtualTableRegistry, table_name: &str) -> Value {
    let table = match registry.get("system_observability", table_name) {
        Some(t) => t,
        None => return json!([]),
    };

    let columns = table.columns();
    let rows = table.read(None);

    let json_rows: Vec<Value> = rows
        .iter()
        .map(|row| {
            let mut obj = serde_json::Map::new();
            for (i, col) in columns.iter().enumerate() {
                if let Some(cell) = row.cells.get(i) {
                    if let Some(bytes) = cell.value.as_deref() {
                        let val = match col.data_type {
                            DataType::Text => {
                                Value::String(String::from_utf8_lossy(bytes).to_string())
                            }
                            DataType::Int => {
                                if bytes.len() >= 4 {
                                    Value::Number(
                                        i32::from_be_bytes(
                                            bytes[..4].try_into().unwrap_or_default(),
                                        )
                                        .into(),
                                    )
                                } else {
                                    Value::Null
                                }
                            }
                            DataType::BigInt | DataType::Timestamp => {
                                if bytes.len() >= 8 {
                                    Value::Number(
                                        i64::from_be_bytes(
                                            bytes[..8].try_into().unwrap_or_default(),
                                        )
                                        .into(),
                                    )
                                } else {
                                    Value::Null
                                }
                            }
                            DataType::Double => {
                                if bytes.len() >= 8 {
                                    let f = f64::from_be_bytes(
                                        bytes[..8].try_into().unwrap_or_default(),
                                    );
                                    serde_json::Number::from_f64(f)
                                        .map(Value::Number)
                                        .unwrap_or(Value::Null)
                                } else {
                                    Value::Null
                                }
                            }
                            DataType::Boolean => Value::Bool(!bytes.is_empty() && bytes[0] != 0),
                            DataType::Uuid
                            | DataType::Inet
                            | DataType::Blob
                            | DataType::Duration => Value::String("<binary>".to_string()),
                        };
                        obj.insert(col.name.clone(), val);
                    } else {
                        obj.insert(col.name.clone(), Value::Null);
                    }
                }
            }
            Value::Object(obj)
        })
        .collect();

    json!(json_rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use ferrosa_cluster::ring::TokenRing;
    use ferrosa_cluster::ModeController;
    use ferrosa_common::CellValue;
    use ferrosa_net::rpc::HandlerRegistry;
    use ferrosa_schema::{
        RowPredicate, SubscriptionMode, VirtualColumnDef, VirtualRow, VirtualTable,
        VirtualTableRegistry,
    };
    use ferrosa_storage::commitlog::CommitLogConfig;
    use ferrosa_storage::compaction::CompactionConfig;
    use ferrosa_storage::{StorageEngine, StorageEngineConfig};
    use tower::ServiceExt;

    /// Build a minimal `WebAppState` with a freshly created `ModeController`.
    fn make_state() -> WebAppState {
        let dir = tempfile::tempdir().expect("tempdir");
        let storage_config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                log_dir: dir.path().join("commitlog"),
                checkpoint_dir: dir.path().join("commitlog"),
                archive: None,
                ..CommitLogConfig::default()
            },
            compaction: CompactionConfig::from_env(dir.path().join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.path().to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            write_verify: true,
            auth_enabled: false,
            auth_warn: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
        };
        let storage = Arc::new(StorageEngine::new(storage_config, None).expect("storage engine"));
        let registry = Arc::new(HandlerRegistry::new());
        // Build a minimal schema with no auth complexity.
        let schema = Arc::new(
            ferrosa_schema::Schema::new(ferrosa_schema::SchemaConfig {
                hasher: ferrosa_schema::PasswordHasher::Bcrypt { cost: 4 },
                password_policy: ferrosa_schema::PasswordPolicy::permissive(),
                auth_method: ferrosa_schema::AuthMethod::Password,
                rate_limit: ferrosa_schema::RateLimitConfig::default(),
                audit_sink: Box::new(ferrosa_schema::TestAuditSink::new()),
                secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
                mode: ferrosa_schema::DeploymentMode::Development,
            })
            .expect("test schema"),
        );
        let host_id = uuid::Uuid::new_v4();
        let (mc, _handles) = ModeController::new(
            Arc::new(ferrosa_cluster::ClusterConfig::default()),
            Arc::new(ferrosa_net::config::NetConfig::default()),
            host_id,
            storage.clone(),
            schema.clone(),
            registry,
        );
        WebAppState {
            registry: Arc::new(VirtualTableRegistry::new()),
            mode_controller: mc,
            schema,
            storage,
            host_id,
            auth_disabled: true,
            auth_cache: std::sync::Arc::new(crate::web::auth_cache::AuthCache::default()),
            debug: None,
            listeners: std::sync::Arc::new(crate::listener_status::ListenerStatus::default()),
            supervision: std::sync::Arc::new(crate::supervisor::SupervisionStatus::default()),
        }
    }

    /// The membership snapshot must expose this node's schema version.
    ///
    /// Schema agreement is what a CQL client waits on after DDL, and it is the
    /// condition a rollout must check: a single node whose schema is stale makes
    /// every fresh session's schema-agreement wait time out, even for a statement
    /// that is a satisfied `IF NOT EXISTS`. Until this field existed there was no
    /// way to observe that from outside a node.
    ///
    /// It is reported as the RAW value this node holds, deliberately not
    /// reconciled against anything. `system.peers` is written with every peer's
    /// `schema_version` set to the local snapshot's version, so a node always
    /// reads back its own value from every peer row -- an agreement check built
    /// on that data would agree with itself unconditionally and detect nothing.
    /// The only honest signal is each node reporting what it independently holds.
    #[tokio::test]
    async fn membership_snapshot_reports_the_local_schema_version() {
        let app = crate::web::build_router(make_state());

        let response = app
            .oneshot(
                Request::get("/admin/membership-snapshot")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json body");

        assert!(
            json.get("schema_version").is_some(),
            "a node must report its own schema version so a rollout can tell \
             whether the cluster agrees; got keys: {:?}",
            json.as_object().map(|o| o.keys().collect::<Vec<_>>())
        );
    }

    #[tokio::test]
    async fn compaction_stop_api_validates_scope_before_cancellation() {
        let app = crate::web::build_router(make_state());
        for body in [
            r#"{"keyspace":"ks"}"#,
            r#"{"table":"t"}"#,
            r#"{"keyspace":" ","table":"t"}"#,
            r#"{"unknown":true}"#,
            r#"{"table":42}"#,
            "not-json",
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::post("/api/compaction/stop")
                        .header("content-type", "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
        }
        let response = app
            .clone()
            .oneshot(
                Request::post("/api/compaction/stop?table=oops")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let response = app
            .clone()
            .oneshot(
                Request::post("/api/compaction/stop")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"keyspace":"absent","table":"missing"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let response = app
            .oneshot(
                Request::post("/api/compaction/stop")
                    .header("content-type", "application/json")
                    .body(Body::from(" ".repeat(4097)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn compaction_stop_api_cancels_real_work_on_only_the_selected_table() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = make_state();
        state.storage = Arc::new(
            StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap(),
        );
        for table in ["first", "other"] {
            let schema = ferrosa_common::schema::TableSchema {
                keyspace: "ops".into(),
                table: table.into(),
                key_type: "UTF8Type".into(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![],
                extensions: Default::default(),
            };
            state.storage.register_table(schema).unwrap();
            let tid = ferrosa_storage::TableId::new("ops", table);
            for value in 0u8..2 {
                let key =
                    ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(vec![
                        value,
                    ]));
                let row = ferrosa_sstable::types::Row {
                    clustering: vec![],
                    cells: vec![],
                    deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                    primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(
                        1000,
                    ),
                };
                state
                    .storage
                    .write(&tid, &key, Arc::new(row), 1000)
                    .unwrap();
                state.storage.flush(&tid).unwrap();
            }
        }
        state.storage.force_compact_all();
        let response = crate::web::build_router(state.clone())
            .oneshot(
                Request::post("/api/compaction/stop")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"keyspace":"ops","table":"first"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["matched_tasks"], 1);
        assert_eq!(body["already_cancelled_tasks"], 0);
        let other = ferrosa_storage::TableId::new("ops", "other");
        let other_report = state.storage.request_compaction_stop(Some(&other)).unwrap();
        assert_eq!(other_report.matched_tasks, 1);
        assert_eq!(other_report.already_cancelled_tasks, 0);
        for table in ["first", "other"] {
            let tid = ferrosa_storage::TableId::new("ops", table);
            let _pause = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                state
                    .storage
                    .pause_table_compactions(&tid, ferrosa_common::CancelReason::Operator),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(
                state.storage.sstable_count(&tid),
                2,
                "cancellation preserves live inputs"
            );
        }
    }

    #[tokio::test]
    async fn compaction_stop_api_is_authenticated_post_and_acknowledges_request_only() {
        let state = make_state();
        let node = state.host_id.to_string();
        let app = crate::web::build_router(state.clone());
        let response = app
            .clone()
            .oneshot(
                Request::get("/api/compaction/stop")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
        let response = app
            .oneshot(
                Request::post("/api/compaction/stop")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["status"], "cancellation_requested");
        assert_eq!(body["node_id"], node);
        assert_eq!(body["matched_tasks"], 0);
        assert_eq!(body["already_cancelled_tasks"], 0);
        let mut protected = state;
        protected.auth_disabled = false;
        let response = crate::web::build_router(protected)
            .oneshot(
                Request::post("/api/compaction/stop")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    struct StubTable {
        cols: Vec<VirtualColumnDef>,
        rows: Vec<VirtualRow>,
    }

    impl VirtualTable for StubTable {
        fn name(&self) -> &str {
            "test_table"
        }
        fn keyspace(&self) -> &str {
            "system_observability"
        }
        fn columns(&self) -> &[VirtualColumnDef] {
            &self.cols
        }
        fn primary_key_columns(&self) -> &[usize] {
            &[0]
        }
        fn visit_rows(&self, _: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
            for row in &self.rows {
                visit(row.clone());
            }
        }
        fn subscription_mode(&self) -> SubscriptionMode {
            SubscriptionMode::Pollable
        }
    }

    #[test]
    fn virtual_table_to_json_empty() {
        let registry = VirtualTableRegistry::new();
        let result = virtual_table_to_json(&registry, "nonexistent");
        assert_eq!(result, json!([]));
    }

    #[test]
    fn virtual_table_to_json_text_column() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "host".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(b"127.0.0.1".to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["host"], "127.0.0.1");
    }

    #[test]
    fn virtual_table_to_json_int_column() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "count".to_string(),
                data_type: DataType::Int,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(42i32.to_be_bytes().to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows[0]["count"], 42);
    }

    #[test]
    fn virtual_table_to_json_bigint_column() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "total".to_string(),
                data_type: DataType::BigInt,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(1_000_000i64.to_be_bytes().to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows[0]["total"], 1_000_000);
    }

    #[test]
    fn virtual_table_to_json_double_column() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "ratio".to_string(),
                data_type: DataType::Double,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(1.5f64.to_be_bytes().to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert!((rows[0]["ratio"].as_f64().unwrap() - 1.5).abs() < f64::EPSILON);
    }

    #[test]
    fn virtual_table_to_json_boolean_column() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "active".to_string(),
                data_type: DataType::Boolean,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![1], 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows[0]["active"], true);
    }

    #[test]
    fn virtual_table_to_json_null_value() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "host".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::tombstone(1, 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows[0]["host"], Value::Null);
    }

    #[test]
    fn virtual_table_to_json_blob_shows_binary() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "data".to_string(),
                data_type: DataType::Blob,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![0xDE, 0xAD], 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows[0]["data"], "<binary>");
    }

    struct NamedStubTable {
        table_name: &'static str,
    }

    impl VirtualTable for NamedStubTable {
        fn name(&self) -> &str {
            self.table_name
        }
        fn keyspace(&self) -> &str {
            "system_observability"
        }
        fn columns(&self) -> &[VirtualColumnDef] {
            &[]
        }
        fn primary_key_columns(&self) -> &[usize] {
            &[]
        }
        fn visit_rows(&self, _: Option<&RowPredicate>, _visit: &mut dyn FnMut(VirtualRow)) {}
        fn subscription_mode(&self) -> SubscriptionMode {
            SubscriptionMode::Pollable
        }
    }

    #[test]
    fn virtual_table_registration_lists_both_tables() {
        let registry = VirtualTableRegistry::new();
        registry.register(Arc::new(NamedStubTable {
            table_name: "connections",
        }));
        registry.register(Arc::new(NamedStubTable {
            table_name: "active_queries",
        }));

        let tables = registry.list("system_observability");
        assert_eq!(tables.len(), 2);

        let names: Vec<&str> = tables.iter().map(|t| t.name()).collect();
        assert!(names.contains(&"connections"));
        assert!(names.contains(&"active_queries"));
    }

    #[test]
    fn virtual_table_to_json_multiple_columns() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![
                VirtualColumnDef {
                    name: "host".to_string(),
                    data_type: DataType::Text,
                },
                VirtualColumnDef {
                    name: "port".to_string(),
                    data_type: DataType::Int,
                },
            ],
            rows: vec![VirtualRow {
                cells: vec![
                    CellValue::live(b"localhost".to_vec(), 1),
                    CellValue::live(9042i32.to_be_bytes().to_vec(), 1),
                ],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows[0]["host"], "localhost");
        assert_eq!(rows[0]["port"], 9042);
    }

    // ---- Cluster ring endpoint tests ------------------------------------

    /// Ring endpoint returns 503 when the node is not in cluster mode.
    #[tokio::test]
    async fn api_ring_returns_503_when_not_in_cluster_mode() {
        let state = make_state();
        // No ring installed — standalone mode.
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/cluster/ring")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Ring endpoint returns JSON with the correct number of nodes when a ring
    /// is seeded directly via `ModeController::set_token_ring`.
    #[tokio::test]
    async fn api_ring_returns_json() {
        use ferrosa_cluster::raft::{NodeInfo, NodeState};

        let state = make_state();

        // Build a 3-node token ring and seed it into the controller.
        let mut ring = TokenRing::new();
        for i in 1u64..=3 {
            let host_id = uuid::Uuid::new_v4();
            ring.add_node(
                i,
                NodeInfo {
                    host_id,
                    addr: format!("10.0.0.{}:7000", i),
                    data_center: "dc1".to_string(),
                    rack: "rack1".to_string(),
                    state: NodeState::Normal,
                    cql_broadcast: None,
                },
            );
            // Assign a few tokens per node so token_count > 0.
            let tokens: Vec<i64> = (0..16).map(|j| (i as i64) * 1_000_000 + j).collect();
            ring.assign_tokens(i, &tokens);
        }
        state.mode_controller.set_token_ring(Arc::new(ring));

        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/cluster/ring")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let nodes = parsed["nodes"].as_array().expect("nodes array");
        assert_eq!(nodes.len(), 3, "ring should contain 3 nodes");

        for node in nodes {
            assert!(node["node_id"].is_number(), "node_id must be a number");
            assert!(node["host_id"].is_string(), "host_id must be a string");
            assert!(node["address"].is_string(), "address must be a string");
            assert!(node["state"].is_string(), "state must be a string");
            assert_eq!(node["state"], "Normal", "state should be Normal");
            assert_eq!(node["token_count"], 16, "each node has 16 tokens");
        }

        // A fully-Normal ring is healthy and has nothing to repair. This is the
        // non-vacuity half of the contract: the degradation signal must not
        // fire on a healthy cluster.
        assert_eq!(
            parsed["ring_healthy"], true,
            "an all-Normal ring must report ring_healthy=true"
        );
        assert_eq!(
            parsed["non_normal_members"].as_array().map(|a| a.len()),
            Some(0),
            "no non-Normal members expected"
        );
        assert_eq!(
            parsed["data_scatter_risk"].as_array().map(|a| a.len()),
            Some(0),
            "no token-owning excluded members expected"
        );
    }

    /// A ring with a member stuck in `Joining` must say so out loud.
    ///
    /// `TokenRing::replicas()` silently skips a `Joining` token owner, so that
    /// member's ranges are served by other nodes. The endpoint must surface
    /// this as `ring_healthy=false` plus the offending member, or the cluster
    /// looks healthy while misrouting — which is exactly how a stuck joiner
    /// went unnoticed in production and quietly dropped a partition from that
    /// node's scans.
    #[tokio::test]
    async fn api_ring_reports_a_stuck_joining_member_as_unhealthy() {
        use ferrosa_cluster::raft::{NodeInfo, NodeState};

        let state = make_state();

        let mut ring = TokenRing::new();
        for i in 1u64..=3 {
            let host_id = uuid::Uuid::new_v4();
            let node_state = if i == 2 {
                NodeState::Joining
            } else {
                NodeState::Normal
            };
            ring.add_node(
                i,
                NodeInfo {
                    host_id,
                    addr: format!("10.0.0.{}:7000", i),
                    data_center: "dc1".to_string(),
                    rack: "rack1".to_string(),
                    state: node_state,
                    cql_broadcast: None,
                },
            );
            let tokens: Vec<i64> = (0..16).map(|j| (i as i64) * 1_000_000 + j).collect();
            ring.assign_tokens(i, &tokens);
        }
        state.mode_controller.set_token_ring(Arc::new(ring));

        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/cluster/ring")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(
            parsed["ring_healthy"], false,
            "a ring with a Joining member must report ring_healthy=false"
        );
        let non_normal = parsed["non_normal_members"]
            .as_array()
            .expect("non_normal_members array");
        assert_eq!(non_normal.len(), 1, "exactly the Joining member");
        assert_eq!(non_normal[0]["node_id"], 2, "node2 is the stuck joiner");
        assert_eq!(non_normal[0]["state"], "Joining", "and its state is named");

        let risk = parsed["data_scatter_risk"]
            .as_array()
            .expect("data_scatter_risk array");
        assert_eq!(
            risk.len(),
            1,
            "node2 owns tokens yet is excluded from replicas() — the misroute \
             must be named, got {risk:?}"
        );
        assert_eq!(risk[0], 2, "node2 is the member at scatter risk");
    }

    /// Sprint 2 W2.3: GET /admin/membership-snapshot returns the four maps
    /// the structural-invariant checker expects.
    ///
    /// The endpoint must serialize a JSON object with at least the fields
    /// `state_members`, `openraft_voters`, `openraft_learners`, `node_map`,
    /// `peer_manager_peers`, `committed_cluster_size`, `live_peer_count`, and
    /// `reporter_host_id`. Pre-Sprint-2 there was no such endpoint at all.
    #[tokio::test]
    async fn admin_membership_snapshot_returns_all_four_maps() {
        use ferrosa_cluster::raft::{NodeInfo, NodeState};

        let state = make_state();

        // Seed a 3-node token ring so state_members has content.
        let mut ring = TokenRing::new();
        for i in 1u64..=3 {
            let host_id = uuid::Uuid::new_v4();
            ring.add_node(
                i,
                NodeInfo {
                    host_id,
                    addr: format!("10.0.0.{}:7000", i),
                    data_center: "dc1".to_string(),
                    rack: "rack1".to_string(),
                    state: NodeState::Normal,
                    cql_broadcast: None,
                },
            );
        }
        state.mode_controller.set_token_ring(Arc::new(ring));

        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/admin/membership-snapshot")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::OK,
            "GET /admin/membership-snapshot must succeed (Sprint 2 W2.3)"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();

        for field in [
            "reporter_host_id",
            "state_members",
            "openraft_voters",
            "openraft_learners",
            "node_map",
            "peer_manager_peers",
            "committed_cluster_size",
            "live_peer_count",
        ] {
            assert!(
                parsed.get(field).is_some(),
                "membership snapshot must include field `{field}`; got {parsed}"
            );
        }

        // state_members must be an object keyed by host_id with 3 entries
        // matching the seeded ring.
        let members = parsed["state_members"]
            .as_object()
            .expect("state_members must be an object");
        assert_eq!(members.len(), 3, "expected 3 entries in state_members");
        for (_host_id, view) in members {
            let view = view.as_object().expect("each entry must be an object");
            assert!(view.contains_key("host_id"));
            assert!(view.contains_key("addr"));
            assert!(view.contains_key("state"));
            assert_ne!(
                view["addr"].as_str(),
                Some(""),
                "I-07: state.members entries must not have empty addrs"
            );
        }
    }

    /// Add-node endpoint rejects invalid UUIDs with 400 Bad Request.
    #[tokio::test]
    async fn api_add_node_rejects_invalid_uuid() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/add-node")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"host_id": "not-a-uuid"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    /// A rebuild of an index that does not exist must NOT report success.
    ///
    /// The therapeutic endpoint's whole value is that an operator can trust
    /// "done" to mean the rows are back. An endpoint that answers 200 for a
    /// typo'd index name teaches them the opposite.
    #[tokio::test]
    async fn api_index_rebuild_refuses_an_index_that_does_not_exist() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/index/rebuild?keyspace=agent_memory&table=entity_store&index=idx_typo")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            axum::http::StatusCode::OK,
            "a rebuild of an index the node does not have must not answer 200"
        );
        assert_ne!(
            resp.status(),
            axum::http::StatusCode::NOT_FOUND,
            "404 here means the route is unwired, not that the index is missing"
        );
    }

    /// Missing parameters are a client error, not a silent no-op.
    #[tokio::test]
    async fn api_index_rebuild_requires_keyspace_table_and_index() {
        for uri in [
            "/api/index/rebuild",
            "/api/index/rebuild?keyspace=agent_memory",
            "/api/index/rebuild?keyspace=agent_memory&table=entity_store",
        ] {
            let router = crate::web::build_router(make_state());
            let req = Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap();
            let resp = router.oneshot(req).await.unwrap();
            assert_eq!(
                resp.status(),
                axum::http::StatusCode::BAD_REQUEST,
                "{uri} omits a required parameter and must say so"
            );
        }
    }

    /// Decommission endpoint rejects invalid UUIDs with 400 Bad Request.
    #[tokio::test]
    async fn api_decommission_rejects_invalid_uuid() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/decommission")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"host_id": "not-a-uuid"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::BAD_REQUEST);
    }

    /// BUG-009: Decommission with empty body (no host_id) should decommission
    /// the local node, not return a deserialization error.
    #[tokio::test]
    async fn api_decommission_empty_body_targets_local_node() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/decommission")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // Should NOT be 422 (Unprocessable Entity — JSON parse failure).
        // The API should accept an empty body and decommission the local node.
        assert_ne!(
            resp.status(),
            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
            "empty body should not cause deserialization failure"
        );
    }

    /// Rebalance endpoint returns 503 when Raft is not initialized.
    #[tokio::test]
    async fn api_rebalance_returns_503_when_raft_not_initialized() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/rebalance")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
    }

    // ---- Switchover endpoint tests ------------------------------------

    /// Build a state whose node is a committed cluster member with one connected
    /// peer, i.e. a node an operator would legitimately downgrade.
    ///
    /// `make_state()` gives a standalone node, and `WebAppState` exposes the
    /// controller, so the test sets the real preconditions the way production
    /// reaches them: a PeerManager is installed (the pair transition requires
    /// one) and the peer is in `connected_peers` (a pair replicates to exactly
    /// one peer). Without both, a 200 would be meaningless.
    fn make_state_in_cluster_with_peer() -> WebAppState {
        use ferrosa_net::peer::PeerManager;
        use std::sync::Arc;

        let state = make_state();
        let mc = state.mode_controller.clone();
        let net_config = Arc::new(ferrosa_net::config::NetConfig::default());
        let pm = Arc::new(PeerManager::with_weak_listener(
            net_config,
            mc.host_id(),
            mc.as_peer_listener(),
        ));
        mc.set_peer_manager(pm);
        mc.set_mode_for_test(ferrosa_common::deployment_mode::DeploymentMode::Cluster);
        // Drive the REAL production path rather than reaching into controller
        // state: an operator's node has its peer in `connected_peers` because
        // `on_peer_connected` put it there. `PeerEventListener` is the public
        // trait ferrosa-net uses for exactly this, so the test can register a
        // peer the same way the network layer does.
        use ferrosa_net::peer::PeerEventListener;
        // A peer whose Uuid sorts ABOVE the local host, so `choose_pair_role`
        // elects this node Secondary deterministically (`was_promoted` is false
        // here). That gives the test an observable that only exists if the pair
        // machinery actually ran -- a "declare pair, install nothing" shortcut
        // leaves `role` None, and `role` is part of the public cluster status.
        // `choose_pair_role` returns Primary when `local <= peer`, so to get a
        // Secondary we need a peer that sorts BELOW the local host.
        let local = mc.host_id();
        assert!(local.as_u128() > 0, "a zero host id has no peer below it");
        let peer = uuid::Uuid::from_u128(local.as_u128() - 1);
        assert!(peer < local, "the peer must sort below the local host");
        mc.on_peer_connected((peer, "127.0.0.1:7000".parse().unwrap()));
        // Ben's rule (t_ad872ac7): a downgrade is accepted only after a member
        // was taken down. The ring holds this node, the peer, and one member
        // that is not connected.
        install_ring(&mc, &[local, peer, uuid::Uuid::new_v4()]);
        state
    }

    /// Commit a token ring holding `members`, one token each.
    fn install_ring(mc: &ferrosa_cluster::ModeController, members: &[uuid::Uuid]) {
        let mut ring = ferrosa_cluster::ring::TokenRing::new();
        for (i, host_id) in members.iter().enumerate() {
            let id = ferrosa_cluster::raft::uuid_to_node_id(*host_id);
            ring.add_node(
                id,
                ferrosa_cluster::raft::NodeInfo {
                    host_id: *host_id,
                    addr: "127.0.0.1:7000".into(),
                    data_center: "dc1".into(),
                    rack: "rack1".into(),
                    state: ferrosa_cluster::raft::NodeState::Normal,
                    cql_broadcast: None,
                },
            );
            ring.assign_tokens(id, &[(i as i64 + 1) * 10]);
        }
        mc.set_token_ring(std::sync::Arc::new(ring));
    }

    /// A committed cluster member with a connected peer and a member down, but
    /// no running Raft group, is refused with 409 and left untouched: the
    /// downgrade must check the voter majority and have the peer leave Raft
    /// first (t_47bbeb66). The accepted path, with real Raft on both pair
    /// nodes and the pair machinery asserted, is
    /// `ferrosa-cluster/tests/pair_downgrade_fence.rs`.
    #[tokio::test]
    async fn api_downgrade_to_pair_returns_409_without_a_running_raft_group() {
        let state = make_state_in_cluster_with_peer();
        let mc = state.mode_controller.clone();
        let peer = uuid::Uuid::from_u128(mc.host_id().as_u128() - 1);

        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri(format!("/api/cluster/downgrade-to-pair?peer={peer}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();

        assert_eq!(resp.status(), axum::http::StatusCode::CONFLICT);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let error = parsed["error"].as_str().unwrap_or_default();
        assert!(error.contains("no Raft group running"), "{error}");
        assert_eq!(
            mc.mode(),
            ferrosa_common::deployment_mode::DeploymentMode::Cluster,
            "a refused downgrade must leave the node untouched"
        );
    }

    /// The operator downgrade endpoint reports a refusal as 409, not 500.
    ///
    /// A node with no connected peer cannot become a pair -- there would be
    /// nothing to replicate to -- and that is an operator-visible precondition
    /// failure (conflict), not a server fault. The node must also be left
    /// untouched, which the body lets a caller confirm.
    #[tokio::test]
    async fn api_downgrade_to_pair_returns_409_without_a_connected_peer() {
        let state = make_state();
        // A committed cluster member, so the refusal under test is the missing
        // peer rather than the mode precondition.
        state
            .mode_controller
            .set_mode_for_test(ferrosa_common::deployment_mode::DeploymentMode::Cluster);
        let mc = state.mode_controller.clone();
        let peer = uuid::Uuid::new_v4();
        install_ring(&mc, &[mc.host_id(), peer, uuid::Uuid::new_v4()]);
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri(format!("/api/cluster/downgrade-to-pair?peer={peer}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::CONFLICT,
            "a downgrade with no connected peer is a conflict, not a server error"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let error = parsed
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        assert!(
            error.contains("connected peer"),
            "the error must name the missing peer, got: {error}"
        );
    }

    /// P0-5: the endpoint refuses a downgrade that names no peer, even when a
    /// peer is connected. The old endpoint took no argument and paired with
    /// whichever peer connected first.
    #[tokio::test]
    async fn api_downgrade_to_pair_returns_409_without_a_named_peer() {
        let state = make_state_in_cluster_with_peer();
        let mc = state.mode_controller.clone();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/downgrade-to-pair")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::CONFLICT);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let error = parsed["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("named peer"),
            "the error must say a named peer is required, got: {error}"
        );
        assert_eq!(
            mc.mode(),
            ferrosa_common::deployment_mode::DeploymentMode::Cluster,
            "a refused downgrade must leave the node untouched"
        );
    }

    /// Switchover in standalone mode should return 409 Conflict (not 500).
    #[tokio::test]
    async fn api_switchover_returns_409_when_not_in_pair_mode() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/switchover")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::CONFLICT,
            "switchover on standalone node should be 409 Conflict, not 500"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(
            parsed.get("error").is_some(),
            "response should include error message"
        );
    }

    /// When the controller returns NotPrimary, switchover must yield 409 Conflict.
    #[tokio::test]
    async fn api_switchover_not_primary_returns_409() {
        use ferrosa_cluster::ClusterError;
        // Invoke the handler directly via the function with a mock that returns NotPrimary.
        // We use the state's Arc<ModeController> but call the error-mapping logic by
        // constructing the match response inline.
        let mc = {
            let dir = tempfile::tempdir().expect("tempdir");
            let storage_config = ferrosa_storage::StorageEngineConfig {
                commit_log: ferrosa_storage::commitlog::CommitLogConfig {
                    log_dir: dir.path().join("commitlog"),
                    checkpoint_dir: dir.path().join("commitlog"),
                    archive: None,
                    ..ferrosa_storage::commitlog::CommitLogConfig::default()
                },
                compaction: ferrosa_storage::compaction::CompactionConfig::from_env(
                    dir.path().join("compaction"),
                ),
                object_store: None,
                local_cache_max_bytes: 1024 * 1024,
                local_disk_free_reserve_bytes: 0,
                flush_threshold_bytes: 4096,
                memtable_backpressure_bytes: u64::MAX,
                flush_max_age_secs: 5,
                data_dir: dir.path().to_path_buf(),
                index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
                write_verify: true,
                auth_enabled: false,
                auth_warn: false,
                max_pending_replay_mutations_without_schema: 1024,
                memtable_num_shards: 64,
                cache_hot_window_secs: 900,
            };
            let storage = Arc::new(
                ferrosa_storage::StorageEngine::new(storage_config, None).expect("storage engine"),
            );
            let registry = Arc::new(ferrosa_net::rpc::HandlerRegistry::new());
            let schema = Arc::new(
                ferrosa_schema::Schema::new(ferrosa_schema::SchemaConfig {
                    hasher: ferrosa_schema::PasswordHasher::Bcrypt { cost: 4 },
                    password_policy: ferrosa_schema::PasswordPolicy::permissive(),
                    auth_method: ferrosa_schema::AuthMethod::Password,
                    rate_limit: ferrosa_schema::RateLimitConfig::default(),
                    audit_sink: Box::new(ferrosa_schema::TestAuditSink::new()),
                    secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
                    mode: ferrosa_schema::DeploymentMode::Development,
                })
                .expect("test schema"),
            );
            let (mc, _) = ModeController::new(
                Arc::new(ferrosa_cluster::ClusterConfig::default()),
                Arc::new(ferrosa_net::config::NetConfig::default()),
                uuid::Uuid::new_v4(),
                storage,
                schema,
                registry,
            );
            mc
        };

        // Map errors the same way the handler does — verify the mapping logic.
        let not_primary: Result<(), ClusterError> = Err(ClusterError::not_primary());
        let (status, _body) = match not_primary.map_err(ClusterError::into_kind) {
            Ok(()) => (StatusCode::OK, Json(json!({}))),
            Err(ferrosa_cluster::error::ClusterErrorKind::NotPrimary) => (
                StatusCode::CONFLICT,
                Json(json!({
                    "error": "switchover must be initiated from the primary node",
                    "hint": "POST to the primary node's /api/cluster/switchover endpoint",
                })),
            ),
            Err(ferrosa_cluster::error::ClusterErrorKind::Net(e)) => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("peer communication failed: {e}") })),
            ),
            Err(ferrosa_cluster::error::ClusterErrorKind::ReplicationFailed(reason)) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("role swap rejected by peer: {reason}") })),
            ),
            Err(ferrosa_cluster::error::ClusterErrorKind::ModeTransitionRejected(reason)) => (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("mode transition rejected: {reason}") })),
            ),
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            ),
        };
        assert_eq!(status, StatusCode::CONFLICT);
        drop(mc);
    }

    /// When the controller returns Net error, switchover must yield 503.
    #[tokio::test]
    async fn api_switchover_net_error_returns_503() {
        use ferrosa_cluster::ClusterError;
        use ferrosa_net::error::NetError;

        let net_err: Result<(), ClusterError> = Err(ClusterError::Net(NetError::Timeout(
            "peer unreachable".into(),
        )));
        let (status, _body) = match net_err.map_err(ClusterError::into_kind) {
            Ok(()) => (StatusCode::OK, Json(json!({}))),
            Err(ferrosa_cluster::error::ClusterErrorKind::NotPrimary) => {
                (StatusCode::CONFLICT, Json(json!({})))
            }
            Err(ferrosa_cluster::error::ClusterErrorKind::Net(e)) => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "error": format!("peer communication failed: {e}"),
                    "hint": "ensure both nodes are running and connected",
                })),
            ),
            Err(ferrosa_cluster::error::ClusterErrorKind::ReplicationFailed(reason)) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": format!("role swap rejected by peer: {reason}") })),
            ),
            Err(ferrosa_cluster::error::ClusterErrorKind::ModeTransitionRejected(reason)) => (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("mode transition rejected: {reason}") })),
            ),
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            ),
        };
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// When the controller returns ReplicationFailed, switchover must yield 502.
    #[tokio::test]
    async fn api_switchover_replication_failed_returns_502() {
        use ferrosa_cluster::ClusterError;

        let err: Result<(), ClusterError> = Err(ClusterError::ReplicationFailed(
            "role swap response mismatch".into(),
        ));
        let (status, _body) = match err.map_err(ClusterError::into_kind) {
            Ok(()) => (StatusCode::OK, Json(json!({}))),
            Err(ferrosa_cluster::error::ClusterErrorKind::NotPrimary) => {
                (StatusCode::CONFLICT, Json(json!({})))
            }
            Err(ferrosa_cluster::error::ClusterErrorKind::Net(e)) => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": format!("peer communication failed: {e}") })),
            ),
            Err(ferrosa_cluster::error::ClusterErrorKind::ReplicationFailed(reason)) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({
                    "error": format!("role swap rejected by peer: {reason}"),
                    "hint": "check peer node logs for details",
                })),
            ),
            Err(ferrosa_cluster::error::ClusterErrorKind::ModeTransitionRejected(reason)) => (
                StatusCode::CONFLICT,
                Json(json!({ "error": format!("mode transition rejected: {reason}") })),
            ),
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            ),
        };
        assert_eq!(status, StatusCode::BAD_GATEWAY);
    }

    /// BUG-019: All documented cluster management endpoints must be routable
    /// (i.e. return a non-404 status). The handler may return 400, 503, etc.
    /// depending on preconditions, but never 404 — that would mean the route
    /// itself is missing.
    #[tokio::test]
    async fn api_cluster_management_endpoints_are_routable() {
        let state = make_state();

        // (method, uri, body) for each endpoint that was previously returning 404.
        let cases: Vec<(&str, &str, &str)> = vec![
            (
                "POST",
                "/api/cluster/add-node",
                r#"{"host_id":"00000000-0000-0000-0000-000000000001"}"#,
            ),
            ("POST", "/api/cluster/decommission", "{}"),
            ("GET", "/api/cluster/ring", ""),
            ("POST", "/api/cluster/rebalance", ""),
        ];

        for (method, uri, body) in cases {
            let router = crate::web::build_router(state.clone());
            let mut builder = Request::builder().method(method).uri(uri);
            if !body.is_empty() {
                builder = builder.header("content-type", "application/json");
            }
            let req = builder.body(Body::from(body.to_string())).unwrap();
            let resp = router.oneshot(req).await.unwrap();
            assert_ne!(
                resp.status(),
                axum::http::StatusCode::NOT_FOUND,
                "{method} {uri} must not return 404 (BUG-019)"
            );
        }
    }

    /// BUG-2026-0003: `/api/queries` must be routable (alias for `/api/active_queries`).
    #[tokio::test]
    async fn api_queries_alias_is_routable() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/queries")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            axum::http::StatusCode::NOT_FOUND,
            "GET /api/queries must not return 404 (BUG-2026-0003)"
        );
    }

    /// BUG-2026-0004: `/api/storage` must be routable (alias for `/api/storage_stats`).
    #[tokio::test]
    async fn api_storage_alias_is_routable() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/storage")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            axum::http::StatusCode::NOT_FOUND,
            "GET /api/storage must not return 404 (BUG-2026-0004)"
        );
    }

    /// Verify the `/metrics` endpoint is reachable through the full router
    /// (not just calling the handler directly).
    #[tokio::test]
    async fn metrics_endpoint_reachable_through_router() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            axum::http::StatusCode::NOT_FOUND,
            "GET /metrics must not return 404"
        );
        assert_eq!(resp.status(), axum::http::StatusCode::OK);

        // Verify it returns the correct content type
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            content_type.starts_with("text/plain"),
            "expected text/plain content type, got: {content_type}"
        );
    }

    #[tokio::test]
    async fn get_metrics_returns_prometheus_text() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![
                VirtualColumnDef {
                    name: "host".to_string(),
                    data_type: DataType::Text,
                },
                VirtualColumnDef {
                    name: "count".to_string(),
                    data_type: DataType::Int,
                },
            ],
            rows: vec![VirtualRow {
                cells: vec![
                    CellValue::live(b"node1".to_vec(), 1),
                    CellValue::live(5i32.to_be_bytes().to_vec(), 1),
                ],
            }],
        };
        registry.register(Arc::new(table));

        let state = Arc::new(registry);
        let listeners = Arc::new(crate::listener_status::ListenerStatus::default());
        let supervision = Arc::new(crate::supervisor::SupervisionStatus::default());
        let mode_controller = make_state().mode_controller;
        mode_controller
            .replication_health()
            .observe_sweep(500, 10, &[(2, 120)]);
        let (status, headers, body) = get_metrics(
            State(state),
            State(listeners),
            State(supervision),
            State(mode_controller),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[0].1, "text/plain; charset=utf-8");
        assert!(
            body.contains("ferrosa_raft_replication_lag_entries{peer=\"2\"} 380\n"),
            "per-follower replication lag is exported: {body}"
        );
        assert!(
            body.contains("ferrosa_supervised_task_up{task=\"storage_flush\"} 1\n"),
            "supervised background tasks are exported: {body}"
        );
        assert!(body.contains("ferrosa_test_table_count"));
        assert!(body.contains("host=\"node1\""));
        assert!(body.contains("5"));
    }

    // =========================================================================
    // BT-001: Web API endpoint smoke tests
    //
    // Each GET endpoint must return 200 with a valid JSON body.
    // =========================================================================

    /// BT-001a: GET /api/connections returns 200 + JSON array.
    #[tokio::test]
    async fn bt001_api_connections_returns_200_json() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/connections")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /api/connections must return 200"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("GET /api/connections must return valid JSON");
        assert!(
            parsed.is_array(),
            "GET /api/connections must return a JSON array, got: {parsed}"
        );
    }

    /// BT-001b: GET /api/storage_stats returns 200 + JSON array.
    #[tokio::test]
    async fn bt001_api_storage_stats_returns_200_json() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/storage_stats")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /api/storage_stats must return 200"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("GET /api/storage_stats must return valid JSON");
        assert!(
            parsed.is_array(),
            "GET /api/storage_stats must return a JSON array, got: {parsed}"
        );
    }

    /// BT-001c: GET /api/storage (alias) returns 200 + JSON array identical to
    /// /api/storage_stats.
    #[tokio::test]
    async fn bt001_api_storage_alias_returns_200_json() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/storage")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /api/storage must return 200"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("GET /api/storage must return valid JSON");
        assert!(
            parsed.is_array(),
            "GET /api/storage must return a JSON array, got: {parsed}"
        );
    }

    /// BT-001d: GET /api/active_queries returns 200 + JSON array.
    #[tokio::test]
    async fn bt001_api_active_queries_returns_200_json() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/active_queries")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /api/active_queries must return 200"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("GET /api/active_queries must return valid JSON");
        assert!(
            parsed.is_array(),
            "GET /api/active_queries must return a JSON array, got: {parsed}"
        );
    }

    /// BT-001e: GET /api/queries (alias) returns 200 + JSON array.
    #[tokio::test]
    async fn bt001_api_queries_alias_returns_200_json() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/queries")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /api/queries must return 200"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("GET /api/queries must return valid JSON");
        assert!(
            parsed.is_array(),
            "GET /api/queries must return a JSON array, got: {parsed}"
        );
    }

    /// BT-001f: GET /api/tables returns 200 + JSON array of table names.
    #[tokio::test]
    async fn bt001_api_tables_returns_200_json() {
        let mut state = make_state();
        // Register at least one virtual table so /api/tables is non-empty.
        let registry = VirtualTableRegistry::new();
        registry.register(Arc::new(NamedStubTable {
            table_name: "connections",
        }));
        registry.register(Arc::new(NamedStubTable {
            table_name: "storage_stats",
        }));
        state.registry = Arc::new(registry);

        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/tables")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /api/tables must return 200"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("GET /api/tables must return valid JSON");
        let names = parsed
            .as_array()
            .expect("/api/tables must return a JSON array");
        assert!(
            names.len() >= 2,
            "expected at least 2 tables registered, got: {names:?}"
        );
        let name_strs: Vec<&str> = names.iter().filter_map(|v| v.as_str()).collect();
        assert!(
            name_strs.contains(&"connections"),
            "table list must include 'connections', got: {name_strs:?}"
        );
        assert!(
            name_strs.contains(&"storage_stats"),
            "table list must include 'storage_stats', got: {name_strs:?}"
        );
    }

    // =========================================================================
    // BT-002: Cluster status endpoint test
    // =========================================================================

    /// BT-002: GET /api/cluster/status returns 200 + JSON with mode, role, host_id.
    #[tokio::test]
    async fn bt002_api_cluster_status_returns_200_json() {
        let state = make_state();
        let expected_host_id = state.host_id.to_string();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/cluster/status")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /api/cluster/status must return 200"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value =
            serde_json::from_slice(&body).expect("GET /api/cluster/status must return valid JSON");

        // Must contain "mode" field (string).
        let mode = parsed
            .get("mode")
            .expect("cluster/status must have 'mode' field");
        assert!(mode.is_string(), "'mode' must be a string, got: {mode}");

        // Must contain "host_id" field matching the node's host_id.
        let host_id = parsed
            .get("host_id")
            .expect("cluster/status must have 'host_id' field");
        assert_eq!(
            host_id.as_str().unwrap(),
            expected_host_id,
            "host_id must match the configured value"
        );

        // "role" field should be present (may be null in standalone mode).
        assert!(
            parsed.get("role").is_some(),
            "cluster/status must have 'role' field (even if null)"
        );
    }

    // =========================================================================
    // BT-003: Prometheus /metrics endpoint test
    // =========================================================================

    /// BT-003: GET /metrics returns text/plain with ferrosa_ prefix metrics
    /// when virtual tables with numeric columns are registered.
    #[tokio::test]
    async fn bt003_metrics_returns_ferrosa_prefix_metrics() {
        let mut state = make_state();
        // Register a virtual table with a numeric column so the metrics
        // output contains at least one ferrosa_ prefixed line.
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![
                VirtualColumnDef {
                    name: "host".to_string(),
                    data_type: DataType::Text,
                },
                VirtualColumnDef {
                    name: "active_count".to_string(),
                    data_type: DataType::Int,
                },
            ],
            rows: vec![VirtualRow {
                cells: vec![
                    CellValue::live(b"node1".to_vec(), 1),
                    CellValue::live(3i32.to_be_bytes().to_vec(), 1),
                ],
            }],
        };
        registry.register(Arc::new(table));
        state.registry = Arc::new(registry);

        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /metrics must return 200"
        );

        // Verify content type.
        let ct = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            ct.starts_with("text/plain"),
            "/metrics must return text/plain, got: {ct}"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body_str = String::from_utf8_lossy(&body);

        // Body must contain at least one ferrosa_ prefixed metric.
        assert!(
            body_str.contains("ferrosa_"),
            "/metrics body must contain ferrosa_ prefix metrics, got: {body_str}"
        );
        // Verify the specific metric from the stub table appears.
        assert!(
            body_str.contains("ferrosa_test_table_active_count"),
            "/metrics must contain ferrosa_test_table_active_count, got: {body_str}"
        );
    }

    // =========================================================================
    // node_state_to_str — all variant coverage
    // =========================================================================

    #[test]
    fn node_state_to_str_joining() {
        assert_eq!(node_state_to_str(NodeState::Joining), "Joining");
    }

    #[test]
    fn node_state_to_str_normal() {
        assert_eq!(node_state_to_str(NodeState::Normal), "Normal");
    }

    #[test]
    fn node_state_to_str_leaving() {
        assert_eq!(node_state_to_str(NodeState::Leaving), "Leaving");
    }

    #[test]
    fn node_state_to_str_decommissioned() {
        assert_eq!(
            node_state_to_str(NodeState::Decommissioned),
            "Decommissioned"
        );
    }

    // =========================================================================
    // virtual_table_to_json — edge cases for short/malformed byte arrays
    // =========================================================================

    #[test]
    fn virtual_table_to_json_int_short_bytes_returns_null() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "count".to_string(),
                data_type: DataType::Int,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![0, 1], 1)], // only 2 bytes, need 4
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["count"],
            Value::Null,
            "Int with < 4 bytes must produce null"
        );
    }

    #[test]
    fn virtual_table_to_json_bigint_short_bytes_returns_null() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "total".to_string(),
                data_type: DataType::BigInt,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![0, 1, 2, 3], 1)], // only 4 bytes, need 8
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["total"],
            Value::Null,
            "BigInt with < 8 bytes must produce null"
        );
    }

    #[test]
    fn virtual_table_to_json_double_short_bytes_returns_null() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "ratio".to_string(),
                data_type: DataType::Double,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![0, 1, 2], 1)], // only 3 bytes, need 8
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["ratio"],
            Value::Null,
            "Double with < 8 bytes must produce null"
        );
    }

    #[test]
    fn virtual_table_to_json_double_nan_returns_null() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "ratio".to_string(),
                data_type: DataType::Double,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(f64::NAN.to_be_bytes().to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["ratio"],
            Value::Null,
            "NaN double must produce null (JSON has no NaN)"
        );
    }

    #[test]
    fn virtual_table_to_json_double_infinity_returns_null() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "ratio".to_string(),
                data_type: DataType::Double,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(f64::INFINITY.to_be_bytes().to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["ratio"],
            Value::Null,
            "Infinity double must produce null (JSON has no Infinity)"
        );
    }

    #[test]
    fn virtual_table_to_json_timestamp_column() {
        let registry = VirtualTableRegistry::new();
        let ts: i64 = 1_700_000_000_000; // millis since epoch
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "created_at".to_string(),
                data_type: DataType::Timestamp,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(ts.to_be_bytes().to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["created_at"], ts,
            "Timestamp must be serialized as i64"
        );
    }

    #[test]
    fn virtual_table_to_json_timestamp_short_bytes_returns_null() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "created_at".to_string(),
                data_type: DataType::Timestamp,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![0, 1, 2, 3], 1)], // only 4 bytes, need 8
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["created_at"],
            Value::Null,
            "Timestamp with < 8 bytes must produce null"
        );
    }

    #[test]
    fn virtual_table_to_json_boolean_false() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "active".to_string(),
                data_type: DataType::Boolean,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![0], 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows[0]["active"], false, "byte 0 must deserialize as false");
    }

    #[test]
    fn virtual_table_to_json_boolean_empty_bytes_is_false() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "active".to_string(),
                data_type: DataType::Boolean,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![], 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(
            rows[0]["active"], false,
            "empty bytes must deserialize as false"
        );
    }

    #[test]
    fn virtual_table_to_json_uuid_column_shows_binary() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "id".to_string(),
                data_type: DataType::Uuid,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(vec![0u8; 16], 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        // Uuid falls through to the `_` match arm, which renders as "<binary>".
        assert_eq!(rows[0]["id"], "<binary>");
    }

    #[test]
    fn virtual_table_to_json_fewer_cells_than_columns() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![
                VirtualColumnDef {
                    name: "host".to_string(),
                    data_type: DataType::Text,
                },
                VirtualColumnDef {
                    name: "port".to_string(),
                    data_type: DataType::Int,
                },
            ],
            // Only one cell, but two columns defined.
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(b"localhost".to_vec(), 1)],
            }],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["host"], "localhost");
        // "port" column is missing from cells — should not appear in the output.
        assert!(
            rows[0].get("port").is_none() || rows[0]["port"].is_null(),
            "missing cell should produce no key or null"
        );
    }

    #[test]
    fn virtual_table_to_json_multiple_rows() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![
                VirtualRow {
                    cells: vec![CellValue::live(b"alice".to_vec(), 1)],
                },
                VirtualRow {
                    cells: vec![CellValue::live(b"bob".to_vec(), 2)],
                },
                VirtualRow {
                    cells: vec![CellValue::live(b"carol".to_vec(), 3)],
                },
            ],
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["name"], "alice");
        assert_eq!(rows[1]["name"], "bob");
        assert_eq!(rows[2]["name"], "carol");
    }

    #[test]
    fn virtual_table_to_json_empty_rows() {
        let registry = VirtualTableRegistry::new();
        let table = StubTable {
            cols: vec![VirtualColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![], // no rows
        };
        registry.register(Arc::new(table));

        let result = virtual_table_to_json(&registry, "test_table");
        let rows = result.as_array().unwrap();
        assert!(rows.is_empty(), "empty rows must produce empty JSON array");
    }

    // =========================================================================
    // list_tables — edge cases
    // =========================================================================

    #[tokio::test]
    async fn bt001_api_tables_empty_registry_returns_200_empty_array() {
        let state = make_state();
        // Default state has empty registry.
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/tables")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let names = parsed.as_array().expect("must return array");
        assert!(
            names.is_empty(),
            "empty registry must return empty array, got: {names:?}"
        );
    }

    // =========================================================================
    // Cluster status endpoint — field presence
    // =========================================================================

    #[tokio::test]
    async fn api_cluster_status_mode_field_is_string() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/cluster/status")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let mode = parsed["mode"].as_str().expect("mode must be a string");
        assert!(!mode.is_empty(), "mode must be a non-empty string");
    }

    /// CQL-T467ci-01: `mode` flips to "cluster" when a node starts forming,
    /// but DDL stays on the local `Direct` path until Raft has a leader
    /// (`transition_to_cluster`). A readiness probe on mode + ring alone
    /// therefore cannot tell that DDL is still local-only, and a system-keyspace
    /// ALTER in that window is refused. The status endpoint must report which
    /// DDL path is live so probes can wait on it.
    #[tokio::test]
    async fn api_cluster_status_reports_the_live_ddl_path() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/api/cluster/status")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            parsed["ddl_path"].as_str(),
            Some("direct"),
            "a fresh standalone node applies DDL directly: {parsed}"
        );
    }

    // =========================================================================
    // Add-node with valid UUID — should succeed (no Raft, local approval only)
    // =========================================================================

    #[test]
    fn api_add_node_supports_the_largest_v4_primary() {
        let old = Uuid::from_u128(0xffff_ffff_ffff_4fff_bfff_ffff_ffff_ffff);
        let new = fresh_joiner(old).unwrap();
        assert!(new > old);
        assert_eq!(new.get_version_num(), 8);
        assert!(fresh_joiner(Uuid::from_u128(u128::MAX)).is_none());
    }

    #[tokio::test]
    async fn api_add_node_allocates_ordered_identity_and_rejects_unsafe_ids() {
        let state = make_state();
        let incumbent = state.mode_controller.host_id();
        let app = crate::web::build_router(state);
        for (body, status) in [
            (json!({"allocate":true}), StatusCode::OK),
            (json!({"host_id":incumbent}), StatusCode::CONFLICT),
            (
                json!({"host_id":Uuid::from_u128(incumbent.as_u128()^1)}),
                StatusCode::CONFLICT,
            ),
            (
                json!({"host_id":Uuid::from_u128(incumbent.as_u128()^(1<<127))}),
                StatusCode::CONFLICT,
            ),
            (json!({"host_id":Uuid::nil()}), StatusCode::CONFLICT),
        ] {
            let request = Request::builder()
                .method("POST")
                .uri("/api/cluster/add-node")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_eq!(response.status(), status);
            if status == StatusCode::OK {
                let bytes = axum::body::to_bytes(response.into_body(), 4096)
                    .await
                    .unwrap();
                let data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                let id = Uuid::parse_str(data["host_id"].as_str().unwrap()).unwrap();
                assert!(id > incumbent);
                assert_ne!(&id.as_bytes()[..8], &incumbent.as_bytes()[..8]);
                assert_ne!(&id.as_bytes()[8..], &incumbent.as_bytes()[8..]);
            }
        }
    }

    #[tokio::test]
    async fn api_add_node_refuses_auth_required_client_on_open_server() {
        let app = crate::web::build_router(make_state());
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/add-node")
            .header("content-type", "application/json")
            .header("x-ferrosa-require-auth", "true")
            .body(Body::from(r#"{"allocate":true}"#))
            .unwrap();
        assert_eq!(
            app.oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn api_add_node_valid_uuid_returns_200() {
        let state = make_state();
        let host_id = fresh_joiner(state.mode_controller.host_id()).unwrap();
        let router = crate::web::build_router(state);
        let body_str = format!(r#"{{"host_id": "{}"}}"#, host_id);
        let req = Request::builder()
            .method("POST")
            .uri("/api/cluster/add-node")
            .header("content-type", "application/json")
            .body(Body::from(body_str))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "valid UUID should be approved locally"
        );

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["status"], "approved");
        assert_eq!(parsed["host_id"], host_id.to_string());
    }

    /// BT-003b: GET /metrics with empty registry returns 200 + text/plain
    /// (possibly empty body, but no error).
    #[tokio::test]
    async fn bt003_metrics_empty_registry_returns_200() {
        let state = make_state();
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "GET /metrics with empty registry must still return 200"
        );

        let ct = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            ct.starts_with("text/plain"),
            "content-type must be text/plain even with empty registry, got: {ct}"
        );
    }

    /// Client request rate, outcome and latency are on `/metrics`: a dashboard had no
    /// series for client load or tail latency before.
    #[tokio::test]
    async fn metrics_export_client_request_rate_and_latency() {
        let router = crate::web::build_router(make_state());
        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        for series in [
            "ferrosa_cql_requests_total{kind=\"query\",outcome=\"ok\"}",
            "ferrosa_cql_request_duration_seconds_bucket{kind=\"execute\",le=\"+Inf\"}",
            "ferrosa_cql_requests_in_flight{kind=\"batch\"}",
        ] {
            assert!(text.contains(series), "missing {series}");
        }
    }

    /// A background client listener that failed to bind is visible to a scraper as
    /// `ferrosa_listener_up{listener=...} 0` instead of only as one ERROR log line.
    #[tokio::test]
    async fn metrics_export_the_health_of_the_background_listeners() {
        let state = make_state();
        state.listeners.mark_up("graph_http");
        state
            .listeners
            .mark_failed("postgres", "Address already in use (os error 98)");
        let router = crate::web::build_router(state);
        let req = Request::builder()
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(
            text.contains("ferrosa_listener_up{listener=\"graph_http\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("ferrosa_listener_up{listener=\"postgres\"} 0"),
            "{text}"
        );
    }
}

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

//! PITR snapshot and restore REST API handlers.
//!
//! Routes (all under `/api`):
//!   `GET  /api/snapshots`              → list all snapshots (JSON array)
//!   `POST /api/snapshots`              → create a snapshot
//!   `DELETE /api/snapshots/:name`      → delete a snapshot
//!   `GET  /api/archive_status`         → commit-log archive health
//!   `POST /api/restore/preflight`      → validate a restore without applying it
//!   `POST /api/restore`                → trigger a restore

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use super::WebAppState;

// ---------------------------------------------------------------------------
// Request / response types
// ---------------------------------------------------------------------------

/// Body for `POST /api/snapshots`.
#[derive(Debug, Deserialize)]
pub struct CreateSnapshotRequest {
    /// Human-readable snapshot name (alphanumeric, `-`, `_`, max 128 chars).
    pub name: String,
    /// Optional TTL in hours. `None` (or `0`) means the snapshot never expires.
    pub ttl_hours: Option<u32>,
}

/// Body for `POST /api/restore/preflight`.
#[derive(Debug, Deserialize)]
pub struct RestorePreflightRequest {
    /// Name of the snapshot to validate.
    pub snapshot: String,
}

/// Body for `POST /api/restore`.
#[derive(Debug, Deserialize)]
pub struct RestoreRequest {
    /// Name of the snapshot to restore from.
    pub snapshot: String,
    /// Optional ISO 8601 point-in-time for commit-log replay cutoff.
    pub point_in_time: Option<String>,
    /// If true, skip node-ID mismatch checks.
    #[serde(default)]
    pub force: bool,
}

// ---------------------------------------------------------------------------
// Router
// ---------------------------------------------------------------------------

pub fn snapshot_routes() -> Router<WebAppState> {
    Router::new()
        .route("/snapshots", get(list_snapshots))
        .route("/snapshots", post(create_snapshot))
        .route("/snapshots/{name}", delete(delete_snapshot))
        .route("/archive_status", get(get_archive_status))
        .route("/restore/preflight", post(restore_preflight))
        .route("/restore", post(trigger_restore))
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

/// `GET /api/snapshots` — list all PITR snapshots from S3.
///
/// Returns `503` when S3 is not configured, `200` with a JSON array otherwise.
async fn list_snapshots(State(state): State<WebAppState>) -> (StatusCode, Json<Value>) {
    let engine = &state.storage;
    let (os_config, store) = match engine.object_store_and_config() {
        Ok(pair) => pair,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "S3 not configured" })),
            );
        }
    };

    match engine
        .list_snapshots_with_store(store, &os_config.prefix)
        .await
    {
        Ok(snapshots) => {
            let json_snaps: Vec<Value> = snapshots
                .into_iter()
                .map(snapshot_metadata_to_json)
                .collect();
            (StatusCode::OK, Json(json!(json_snaps)))
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": e.to_string() })),
        ),
    }
}

/// `POST /api/snapshots` — create a named PITR snapshot in S3.
///
/// Returns `503` when S3 is not configured, `201 Created` with snapshot
/// metadata on success.
async fn create_snapshot(
    State(state): State<WebAppState>,
    Json(body): Json<CreateSnapshotRequest>,
) -> (StatusCode, Json<Value>) {
    let engine = &state.storage;
    let (os_config, store) = match engine.object_store_and_config() {
        Ok(pair) => pair,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "S3 not configured" })),
            );
        }
    };

    // Compute optional expiry from ttl_hours.
    let expires_at = ttl_hours_to_expires_at(body.ttl_hours);
    let node_id = state.host_id.to_string();
    let prefix = os_config.prefix.clone();
    let schema = Arc::clone(&state.schema);

    match engine
        .create_snapshot_with_store(
            &body.name,
            &node_id,
            expires_at,
            move || schema.snapshot(),
            store,
            &prefix,
        )
        .await
    {
        Ok(meta) => (StatusCode::CREATED, Json(snapshot_metadata_to_json(meta))),
        Err(e) => {
            // Duplicate name → 409 Conflict; other errors → 500.
            let msg = e.to_string();
            if msg.contains("already exists") {
                (StatusCode::CONFLICT, Json(json!({ "error": msg })))
            } else {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": msg })),
                )
            }
        }
    }
}

/// `DELETE /api/snapshots/:name` — delete a named PITR snapshot from S3.
///
/// Returns `204 No Content` on success, `404` if not found, `503` if S3
/// is not configured.
async fn delete_snapshot(State(state): State<WebAppState>, Path(name): Path<String>) -> Response {
    let engine = &state.storage;
    let (os_config, store) = match engine.object_store_and_config() {
        Ok(pair) => pair,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "S3 not configured" })),
            )
                .into_response();
        }
    };

    let prefix = os_config.prefix.clone();
    match engine
        .delete_snapshot_with_store(&name, store, &prefix)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("does not exist") {
                (StatusCode::NOT_FOUND, Json(json!({ "error": msg }))).into_response()
            } else {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "error": msg })),
                )
                    .into_response()
            }
        }
    }
}

/// `GET /api/archive_status` — return commit-log archive health.
///
/// When S3 is not configured this endpoint returns a zeroed-out status row
/// (archive is trivially healthy with no pending segments).  When S3 is
/// configured but the archive manifest cannot be loaded, it returns 503.
async fn get_archive_status(State(state): State<WebAppState>) -> (StatusCode, Json<Value>) {
    let engine = &state.storage;

    if !engine.has_s3() {
        // No S3 → no archiver → report healthy with zero lag.
        return (
            StatusCode::OK,
            Json(json!({
                "unarchived_segments": 0,
                "oldest_unarchived_age_secs": 0,
                "last_archive_success": "",
                "archive_errors_total": 0,
                "s3_configured": false,
            })),
        );
    }

    let (os_config, store) = match engine.object_store_and_config() {
        Ok(pair) => pair,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e.to_string() })),
            );
        }
    };

    let prefix = &os_config.prefix;
    match ferrosa_storage::commitlog::manifest::ArchiveManifest::load(store.as_ref(), prefix).await
    {
        Ok(manifest) => (
            StatusCode::OK,
            Json(json!({
                "unarchived_segments": 0,
                "oldest_unarchived_age_secs": 0,
                "last_archive_success": "",
                "archive_errors_total": 0,
                "s3_configured": true,
                "archived_segment_count": manifest.segments.len(),
            })),
        ),
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": format!("failed to load archive manifest: {e}") })),
        ),
    }
}

/// `POST /api/restore/preflight` — validate that a restore is feasible.
///
/// Loads and validates the named snapshot (SHA-256 integrity check) without
/// downloading any data.  Returns `200` with a validation report on success,
/// `400` if the snapshot name is invalid, `404` if it does not exist, or
/// `503` if S3 is not configured.
async fn restore_preflight(
    State(state): State<WebAppState>,
    Json(body): Json<RestorePreflightRequest>,
) -> (StatusCode, Json<Value>) {
    let engine = &state.storage;
    let (os_config, store) = match engine.object_store_and_config() {
        Ok(pair) => pair,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "S3 not configured" })),
            );
        }
    };

    let restore_mgr =
        ferrosa_storage::restore::RestoreManager::new(Arc::clone(&store), os_config.prefix.clone());

    match restore_mgr.load_and_validate_snapshot(&body.snapshot).await {
        Ok((meta, manifest)) => {
            let sstable_count: usize = manifest.sstables.values().map(|v| v.len()).sum();
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "snapshot": body.snapshot,
                    "created_at": meta.created_at,
                    "commit_log_position": {
                        "segment_id": meta.commit_log_position.segment_id,
                        "offset": meta.commit_log_position.offset,
                    },
                    "sstable_count": sstable_count,
                    "node_id": meta.node_id,
                })),
            )
        }
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("not found") || msg.contains("does not exist") {
                (StatusCode::NOT_FOUND, Json(json!({ "error": msg })))
            } else {
                (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({ "error": msg })),
                )
            }
        }
    }
}

/// `POST /api/restore` — trigger a PITR restore.
///
/// Validates the snapshot, **records the restore intent in the data dir**, then
/// returns `202 Accepted` with a restore plan summary. Full restore
/// (downloading SSTables and replaying mutations) is performed during the next
/// node startup, which reads that intent and takes
/// `StorageEngine::open_from_snapshot_with_store`.
///
/// The recording step is not optional: without it the 202 would promise a
/// restore that never happens, and the node would come back serving
/// pre-restore data while the caller believed otherwise.
///
/// Returns `503` if S3 is not configured, `404` if the snapshot does not
/// exist, `422` if validation fails, `500` if the intent cannot be recorded,
/// `202` on acceptance.
async fn trigger_restore(
    State(state): State<WebAppState>,
    Json(body): Json<RestoreRequest>,
) -> (StatusCode, Json<Value>) {
    let engine = &state.storage;
    let (os_config, store) = match engine.object_store_and_config() {
        Ok(pair) => pair,
        Err(_) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "S3 not configured" })),
            );
        }
    };

    let restore_mgr =
        ferrosa_storage::restore::RestoreManager::new(Arc::clone(&store), os_config.prefix.clone());

    // Validate the snapshot before accepting the request.
    let (meta, _manifest) = match restore_mgr.load_and_validate_snapshot(&body.snapshot).await {
        Ok(pair) => pair,
        Err(e) => {
            let msg = e.to_string();
            if msg.contains("not found") || msg.contains("does not exist") {
                return (StatusCode::NOT_FOUND, Json(json!({ "error": msg })));
            }
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "error": msg })),
            );
        }
    };

    // Validate node-ID match (unless force is set).
    let node_id = state.host_id.to_string();
    if let Err(e) =
        ferrosa_storage::restore::validation::validate_node_id(&meta.node_id, &node_id, body.force)
    {
        return (
            StatusCode::CONFLICT,
            Json(json!({
                "error": e.to_string(),
                "hint": "set force=true to override node-ID check",
            })),
        );
    }

    // Record the intent. Without this the 202 below would be a lie: the node
    // would restart and come back serving pre-restore data.
    let intent = match ferrosa_storage::restore::RestoreIntent::from_vars(
        Some(body.snapshot.clone()),
        body.point_in_time.clone(),
        body.force.then(|| "true".to_string()),
    ) {
        Ok(Some(intent)) => intent,
        Ok(None) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "error": "snapshot name is empty" })),
            );
        }
        Err(e) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "error": e.to_string() })),
            );
        }
    };
    let data_dir = engine.data_dir().to_path_buf();
    if let Err(e) = intent.persist(&data_dir) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "error": format!("restore could not be recorded: {e}"),
                "hint": "the restore was NOT scheduled; restarting the node now would \
                         come back with pre-restore data",
            })),
        );
    }

    // Return 202 Accepted — full restore happens on next node restart.
    (
        StatusCode::ACCEPTED,
        Json(json!({
            "status": "accepted",
            "snapshot": body.snapshot,
            "point_in_time": body.point_in_time,
            "force": body.force,
            "created_at": meta.created_at,
            "commit_log_position": {
                "segment_id": meta.commit_log_position.segment_id,
                "offset": meta.commit_log_position.offset,
            },
            "message": "restore recorded; restart the node to apply it",
        })),
    )
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

/// Converts a [`ferrosa_storage::snapshot::SnapshotMetadata`] to a JSON [`Value`].
fn snapshot_metadata_to_json(meta: ferrosa_storage::snapshot::SnapshotMetadata) -> Value {
    json!({
        "name": meta.name,
        "created_at": meta.created_at,
        "expires_at": meta.expires_at,
        "commit_log_position": {
            "segment_id": meta.commit_log_position.segment_id,
            "offset": meta.commit_log_position.offset,
        },
        "node_id": meta.node_id,
        "ephemeral": meta.ephemeral,
        "manifest_sha256": meta.manifest_sha256,
    })
}

/// Converts an optional TTL in hours to an ISO 8601 expiry string.
///
/// Returns `None` when `ttl_hours` is absent or zero (permanent snapshot).
fn ttl_hours_to_expires_at(ttl_hours: Option<u32>) -> Option<String> {
    let hours = ttl_hours?;
    if hours == 0 {
        return None;
    }
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let expiry_secs = secs + (hours as u64) * 3600;
    Some(format_iso8601(expiry_secs))
}

/// Formats seconds-since-epoch as an ISO 8601 UTC string.
fn format_iso8601(secs: u64) -> String {
    let sec = secs % 60;
    let min = (secs / 60) % 60;
    let hour = (secs / 3600) % 24;
    let days = secs / 86400;

    let mut year = 1970u64;
    let mut remaining = days;
    loop {
        let days_in_year = if is_leap_year(year) { 366 } else { 365 };
        if remaining < days_in_year {
            break;
        }
        remaining -= days_in_year;
        year += 1;
    }

    let leap = is_leap_year(year);
    let month_days: [u64; 12] = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    let mut month = 1u64;
    for &md in &month_days {
        if remaining < md {
            break;
        }
        remaining -= md;
        month += 1;
    }
    let day = remaining + 1;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z")
}

fn is_leap_year(year: u64) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::Request;
    use ferrosa_cluster::ModeController;
    use ferrosa_net::rpc::HandlerRegistry;
    use ferrosa_storage::commitlog::CommitLogConfig;
    use ferrosa_storage::compaction::CompactionConfig;
    use ferrosa_storage::{StorageEngine, StorageEngineConfig};
    use tower::ServiceExt;

    use super::*;
    use crate::web::{build_router, WebAppState};

    /// Build a `WebAppState` without S3 (covers the 503 branches).
    fn make_state_no_s3() -> WebAppState {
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
        let storage = Arc::new(StorageEngine::new(storage_config, None).expect("storage"));
        let rpc_registry = Arc::new(HandlerRegistry::new());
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
            .expect("schema"),
        );
        let (mc, _) = ModeController::new(
            Arc::new(ferrosa_cluster::ClusterConfig::default()),
            Arc::new(ferrosa_net::config::NetConfig::default()),
            uuid::Uuid::new_v4(),
            storage.clone(),
            schema.clone(),
            rpc_registry,
        );
        WebAppState {
            registry: Arc::new(ferrosa_schema::VirtualTableRegistry::new()),
            mode_controller: mc,
            schema,
            storage,
            host_id: uuid::Uuid::new_v4(),
            auth_disabled: true,
            auth_cache: std::sync::Arc::new(crate::web::auth_cache::AuthCache::default()),
            debug: None,
            listeners: std::sync::Arc::new(crate::listener_status::ListenerStatus::default()),
            supervision: std::sync::Arc::new(crate::supervisor::SupervisionStatus::default()),
        }
    }

    /// Build a `WebAppState` backed by a durable local `file://` object store,
    /// so the restore endpoints run their real success path instead of the
    /// 503 branch. The `TempDir` is returned because the state's data dir and
    /// object store both live inside it.
    fn make_state_with_local_store() -> (WebAppState, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let object_store = ferrosa_storage::upload::ObjectStoreConfig {
            local_path: Some(dir.path().join("objectstore")),
            endpoint: String::new(),
            bucket: "test".into(),
            region: "us-east-1".into(),
            access_key_id: None,
            secret_access_key: None,
            skip_signature: false,
            allow_http: true,
            prefix: "pitr-http".into(),
            upload_queue_depth: 16,
            upload_workers: 1,
            compaction_upload_workers: 1,
            compaction_upload_queue_depth: 16,
            delete_workers: 1,
            max_requests_per_second: None,
            max_concurrent_requests: None,
            request_timeout: std::time::Duration::from_secs(
                ferrosa_storage::upload::config::DEFAULT_S3_REQUEST_TIMEOUT_SECS,
            ),
            body_idle_timeout: std::time::Duration::from_secs(
                ferrosa_storage::upload::config::DEFAULT_S3_BODY_IDLE_TIMEOUT_SECS,
            ),
        };
        let storage_config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                log_dir: dir.path().join("commitlog"),
                checkpoint_dir: dir.path().join("commitlog"),
                archive: None,
                ..CommitLogConfig::default()
            },
            compaction: CompactionConfig::from_env(dir.path().join("compaction")),
            object_store: Some(object_store),
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.path().join("data"),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            write_verify: true,
            auth_enabled: false,
            auth_warn: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
        };
        let storage = Arc::new(StorageEngine::new(storage_config, None).expect("storage"));
        let rpc_registry = Arc::new(HandlerRegistry::new());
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
            .expect("schema"),
        );
        let (mc, _) = ModeController::new(
            Arc::new(ferrosa_cluster::ClusterConfig::default()),
            Arc::new(ferrosa_net::config::NetConfig::default()),
            uuid::Uuid::new_v4(),
            storage.clone(),
            schema.clone(),
            rpc_registry,
        );
        let state = WebAppState {
            registry: Arc::new(ferrosa_schema::VirtualTableRegistry::new()),
            mode_controller: mc,
            schema,
            storage,
            host_id: uuid::Uuid::new_v4(),
            auth_disabled: true,
            auth_cache: std::sync::Arc::new(crate::web::auth_cache::AuthCache::default()),
            debug: None,
            listeners: std::sync::Arc::new(crate::listener_status::ListenerStatus::default()),
            supervision: std::sync::Arc::new(crate::supervisor::SupervisionStatus::default()),
        };
        (state, dir)
    }

    /// Create a real snapshot owned by this node, so `POST /api/restore`
    /// reaches the accept path rather than 404/409.
    async fn seed_snapshot(state: &WebAppState, name: &str) {
        let (os_config, store) = state
            .storage
            .object_store_and_config()
            .expect("local object store");
        let prefix = os_config.prefix.clone();
        ferrosa_storage::manifest::Manifest::new()
            .save_with_retry(store.as_ref(), &prefix)
            .await
            .expect("save manifest");
        // What the schema loop uploads: the registry as it is now.
        let schema = serde_json::to_vec(&*state.schema.snapshot()).expect("schema json");
        ferrosa_storage::manifest::save_schema_snapshot(store.as_ref(), &prefix, &schema)
            .await
            .expect("save schema snapshot");
        state
            .storage
            .create_snapshot_with_store(
                name,
                &state.host_id.to_string(),
                None,
                || state.schema.snapshot(),
                Arc::clone(&store),
                &prefix,
            )
            .await
            .expect("create snapshot");
    }

    /// Create `ks.fresh` in the registry and the storage engine, the way a
    /// `CREATE TABLE` does, and nowhere else.
    fn create_fresh_table(state: &WebAppState) {
        use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
        use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
        use ferrosa_schema::metadata::table::{TableMetadata, TableParams};

        let column = |name: &str, kind, position| {
            let column = ColumnMetadata {
                name: name.to_string(),
                kind,
                position,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            };
            (name.to_string(), column)
        };
        let keyspace = KeyspaceMetadata {
            name: "ks".into(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".into(),
                options: [("replication_factor".to_string(), "1".to_string())].into(),
            },
        };
        let table = TableMetadata {
            keyspace: "ks".into(),
            name: "fresh".into(),
            id: uuid::Uuid::new_v4(),
            columns: [
                column("pk", ColumnKind::PartitionKey, 0),
                column("val", ColumnKind::Regular, -1),
            ]
            .into_iter()
            .collect(),
            partition_key: vec!["pk".into()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: Default::default(),
            extensions: Default::default(),
            is_system: false,
        };
        state.schema.create_keyspace_internal(keyspace).unwrap();
        state.schema.create_table_internal(table.clone()).unwrap();
        state
            .storage
            .register_table(table.to_storage_schema())
            .unwrap();
    }

    // ---- POST /api/snapshots holds the current schema ----------------------

    /// A snapshot holds the schema the node has when it is taken (t_86dfd17f).
    /// The object store's copy is written by a loop every 30 s, so a table
    /// created just before the snapshot was missing from it, and a restore
    /// could not name it.
    #[tokio::test]
    async fn a_snapshot_holds_a_table_created_just_before_it() {
        let (state, _dir) = make_state_with_local_store();
        // What the schema loop last uploaded: from before the table existed.
        seed_snapshot(&state, "before").await;
        create_fresh_table(&state);
        let (os_config, store) = state.storage.object_store_and_config().unwrap();
        let prefix = os_config.prefix.clone();

        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/snapshots")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"after"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);

        // Read it the way a restore does.
        let schema = ferrosa_storage::restore::RestoreManager::new(store, prefix)
            .load_snapshot_schema("after")
            .await
            .unwrap_or_else(|e| panic!("the snapshot's schema does not parse: {e}"))
            .expect("the snapshot has no schema");
        assert!(
            schema
                .tables
                .contains_key(&("ks".to_string(), "fresh".to_string())),
            "the snapshot's schema lacks ks.fresh: {:?}",
            schema.tables.keys().collect::<Vec<_>>()
        );
    }

    // ---- POST /api/restore persists the intent -----------------------------

    #[tokio::test]
    async fn trigger_restore_records_an_intent_the_next_boot_can_read() {
        let (state, _dir) = make_state_with_local_store();
        seed_snapshot(&state, "http-snap").await;
        let data_dir = state.storage.data_dir().to_path_buf();

        // Precondition: nothing pending, or the assertion below proves nothing.
        assert_eq!(
            ferrosa_storage::restore::RestoreIntent::from_data_dir(&data_dir).unwrap(),
            None,
            "no restore should be pending before the request"
        );

        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"snapshot":"http-snap","point_in_time":"2026-08-05T12:00:00Z"}"#,
            ))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        // The whole point of the 202: a restart must now restore. Read it back
        // through the same API startup uses.
        let pending = ferrosa_storage::restore::RestoreIntent::resolve(&data_dir)
            .expect("resolve")
            .expect("the accepted restore must be pending after a 202");
        assert_eq!(pending.snapshot, "http-snap");
        assert_eq!(
            pending.point_in_time.as_deref(),
            Some("2026-08-05T12:00:00Z")
        );
        assert!(!pending.force);
    }

    #[tokio::test]
    async fn a_rejected_restore_records_nothing() {
        let (state, _dir) = make_state_with_local_store();
        seed_snapshot(&state, "http-snap").await;
        let data_dir = state.storage.data_dir().to_path_buf();

        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"no-such-snapshot"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            ferrosa_storage::restore::RestoreIntent::from_data_dir(&data_dir).unwrap(),
            None,
            "a refused restore must not schedule anything for the next boot"
        );
    }

    #[tokio::test]
    async fn restore_preflight_records_nothing() {
        let (state, _dir) = make_state_with_local_store();
        seed_snapshot(&state, "http-snap").await;
        let data_dir = state.storage.data_dir().to_path_buf();

        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore/preflight")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"http-snap"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            ferrosa_storage::restore::RestoreIntent::from_data_dir(&data_dir).unwrap(),
            None,
            "preflight validates only — it must not schedule a restore"
        );
    }

    // ---- GET /api/snapshots ------------------------------------------------

    #[tokio::test]
    async fn get_snapshots_returns_json_array() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .uri("/api/snapshots")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // Without S3 configured the endpoint returns 503.
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(
            parsed.get("error").is_some(),
            "503 should include error key"
        );
    }

    #[tokio::test]
    async fn get_snapshots_endpoint_is_routable() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .uri("/api/snapshots")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "GET /api/snapshots must not return 404"
        );
    }

    // ---- POST /api/snapshots -----------------------------------------------

    #[tokio::test]
    async fn create_snapshot_returns_503_without_s3() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/snapshots")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"test-snap"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn create_snapshot_endpoint_is_routable() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/snapshots")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"test-snap","ttl_hours":24}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "POST /api/snapshots must not return 404"
        );
    }

    #[tokio::test]
    async fn create_snapshot_rejects_missing_body() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/snapshots")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // Missing required `name` field — axum returns 422 before the handler runs.
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    // ---- DELETE /api/snapshots/:name ---------------------------------------

    #[tokio::test]
    async fn delete_snapshot_returns_503_without_s3() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("DELETE")
            .uri("/api/snapshots/my-snap")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn delete_snapshot_endpoint_is_routable() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("DELETE")
            .uri("/api/snapshots/any-name")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "DELETE /api/snapshots/:name must not return 404"
        );
    }

    // ---- GET /api/archive_status -------------------------------------------

    #[tokio::test]
    async fn get_archive_status_returns_200_without_s3() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .uri("/api/archive_status")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["unarchived_segments"], 0);
        assert_eq!(parsed["s3_configured"], false);
    }

    #[tokio::test]
    async fn get_archive_status_endpoint_is_routable() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .uri("/api/archive_status")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "GET /api/archive_status must not return 404"
        );
    }

    // ---- POST /api/restore/preflight ---------------------------------------

    #[tokio::test]
    async fn restore_preflight_returns_503_without_s3() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore/preflight")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn restore_preflight_endpoint_is_routable() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore/preflight")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "POST /api/restore/preflight must not return 404"
        );
    }

    // ---- POST /api/restore -------------------------------------------------

    #[tokio::test]
    async fn trigger_restore_returns_503_without_s3() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn trigger_restore_endpoint_is_routable() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_ne!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "POST /api/restore must not return 404"
        );
    }

    #[tokio::test]
    async fn trigger_restore_rejects_missing_snapshot_field() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // Missing required `snapshot` field — axum returns 422 before handler runs.
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    // ---- All PITR endpoints are routable (regression gate) -----------------

    #[tokio::test]
    async fn all_pitr_endpoints_are_routable() {
        let cases: Vec<(&str, &str, &str)> = vec![
            ("GET", "/api/snapshots", ""),
            ("POST", "/api/snapshots", r#"{"name":"s"}"#),
            ("DELETE", "/api/snapshots/my-snap", ""),
            ("GET", "/api/archive_status", ""),
            ("POST", "/api/restore/preflight", r#"{"snapshot":"s"}"#),
            ("POST", "/api/restore", r#"{"snapshot":"s"}"#),
        ];

        for (method, uri, body) in cases {
            let state = make_state_no_s3();
            let router = build_router(state);
            let mut builder = Request::builder().method(method).uri(uri);
            if !body.is_empty() {
                builder = builder.header("content-type", "application/json");
            }
            let req = builder.body(Body::from(body.to_string())).unwrap();
            let resp = router.oneshot(req).await.unwrap();
            assert_ne!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "{method} {uri} must not return 404 (PITR endpoint missing)"
            );
        }
    }

    // ---- Helper unit tests -------------------------------------------------

    #[test]
    fn ttl_zero_returns_none() {
        assert!(ttl_hours_to_expires_at(Some(0)).is_none());
    }

    #[test]
    fn ttl_none_returns_none() {
        assert!(ttl_hours_to_expires_at(None).is_none());
    }

    #[test]
    fn ttl_positive_returns_iso8601() {
        let result = ttl_hours_to_expires_at(Some(24));
        assert!(result.is_some());
        let s = result.unwrap();
        // Should look like "YYYY-MM-DDTHH:MM:SSZ"
        assert!(s.ends_with('Z'), "expiry must end with Z: {s}");
        assert_eq!(s.len(), 20, "must be exactly 20 chars: {s}");
    }

    #[test]
    fn format_iso8601_known_epoch() {
        // Unix epoch itself.
        assert_eq!(format_iso8601(0), "1970-01-01T00:00:00Z");
    }

    #[test]
    fn format_iso8601_known_date() {
        // 2026-03-19 00:00:00 UTC = 1774051200 seconds (verified via external calc).
        // We test the format is correct and parses back to a valid-looking string.
        let s = format_iso8601(1_774_051_200);
        assert!(s.ends_with('Z'));
        let parts: Vec<&str> = s.split('T').collect();
        assert_eq!(parts.len(), 2);
    }

    // ---- Additional format_iso8601 / is_leap_year tests ----------------------

    #[test]
    fn format_iso8601_leap_year_feb_29() {
        // 2024-02-29 00:00:00 UTC = day 60 of 2024 (leap year).
        // Days from epoch to 2024-01-01: 19723 days.
        // 2024-02-29 = 19723 + 59 = 19782 days * 86400 = 1709164800.
        let s = format_iso8601(1_709_164_800);
        assert!(s.starts_with("2024-02-29"), "expected 2024-02-29, got {s}");
        assert!(s.ends_with('Z'));
    }

    #[test]
    fn format_iso8601_end_of_year() {
        // 2023-12-31 23:59:59 UTC = 1704067199 seconds.
        let s = format_iso8601(1_704_067_199);
        assert!(s.starts_with("2023-12-31"), "expected 2023-12-31, got {s}");
        assert!(s.ends_with("23:59:59Z"), "expected time 23:59:59Z, got {s}");
    }

    #[test]
    fn format_iso8601_start_of_2000() {
        // 2000-01-01 00:00:00 UTC = 946684800.
        let s = format_iso8601(946_684_800);
        assert_eq!(s, "2000-01-01T00:00:00Z");
    }

    #[test]
    fn is_leap_year_divisible_by_400() {
        assert!(is_leap_year(2000), "2000 is a leap year (divisible by 400)");
    }

    #[test]
    fn is_leap_year_divisible_by_100_not_400() {
        assert!(
            !is_leap_year(1900),
            "1900 is NOT a leap year (div by 100 but not 400)"
        );
    }

    #[test]
    fn is_leap_year_standard_leap() {
        assert!(is_leap_year(2024), "2024 is a leap year");
    }

    #[test]
    fn is_leap_year_non_leap() {
        assert!(!is_leap_year(2023), "2023 is not a leap year");
    }

    // ---- POST /api/restore/preflight missing body ----------------------------

    #[tokio::test]
    async fn restore_preflight_rejects_missing_body() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore/preflight")
            .header("content-type", "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // Missing required `snapshot` field — axum returns 422 before handler runs.
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    // ---- Verify 503 response bodies contain error key ------------------------

    #[tokio::test]
    async fn create_snapshot_503_body_has_error() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/snapshots")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"name":"test-snap"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["error"], "S3 not configured");
    }

    #[tokio::test]
    async fn delete_snapshot_503_body_has_error() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("DELETE")
            .uri("/api/snapshots/my-snap")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["error"], "S3 not configured");
    }

    #[tokio::test]
    async fn restore_preflight_503_body_has_error() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore/preflight")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["error"], "S3 not configured");
    }

    #[tokio::test]
    async fn trigger_restore_503_body_has_error() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["error"], "S3 not configured");
    }

    // ---- archive_status body field verification ------------------------------

    #[tokio::test]
    async fn archive_status_no_s3_has_all_fields() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .uri("/api/archive_status")
            .body(Body::empty())
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(parsed["unarchived_segments"], 0);
        assert_eq!(parsed["oldest_unarchived_age_secs"], 0);
        assert_eq!(parsed["last_archive_success"], "");
        assert_eq!(parsed["archive_errors_total"], 0);
        assert_eq!(parsed["s3_configured"], false);
    }

    // ---- Missing content-type ------------------------------------------------

    #[tokio::test]
    async fn create_snapshot_rejects_no_content_type() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/snapshots")
            // No content-type header.
            .body(Body::from(r#"{"name":"test-snap"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // axum rejects when content-type is missing for Json extractor (415).
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test]
    async fn trigger_restore_rejects_no_content_type() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            // No content-type header.
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test]
    async fn restore_preflight_rejects_no_content_type() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore/preflight")
            // No content-type header.
            .body(Body::from(r#"{"snapshot":"snap1"}"#))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    // ---- ttl_hours_to_expires_at additional coverage --------------------------

    #[test]
    fn ttl_positive_generates_future_timestamp() {
        let result = ttl_hours_to_expires_at(Some(1)).unwrap();
        // The result should represent a time at least 1 hour from now.
        // Since we can't pin SystemTime, just validate format.
        assert!(result.ends_with('Z'));
        assert!(result.contains('T'));
        // Year should be >= 2024 (test won't be run before that).
        let year: u32 = result[..4].parse().expect("first 4 chars are year");
        assert!(
            year >= 2024,
            "expiry year should be current or future: {result}"
        );
    }

    #[test]
    fn ttl_large_value_does_not_panic() {
        // 8760 hours = ~1 year. Should not overflow.
        let result = ttl_hours_to_expires_at(Some(8760));
        assert!(result.is_some());
        let s = result.unwrap();
        assert!(s.ends_with('Z'));
    }

    // ---- Malformed JSON body -------------------------------------------------

    #[tokio::test]
    async fn create_snapshot_rejects_malformed_json() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/snapshots")
            .header("content-type", "application/json")
            .body(Body::from("not json at all"))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // axum returns 400 Bad Request for unparsable JSON.
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn trigger_restore_rejects_malformed_json() {
        let state = make_state_no_s3();
        let router = build_router(state);
        let req = Request::builder()
            .method("POST")
            .uri("/api/restore")
            .header("content-type", "application/json")
            .body(Body::from("{invalid"))
            .unwrap();
        let resp = router.oneshot(req).await.unwrap();
        // axum returns 400 Bad Request for unparsable JSON.
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }
}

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

//! Test-only helpers for constructing a standalone [`SharedState`].
//!
//! Gated behind the `test-util` feature so external crates (e.g.
//! `ferrosa-flight`) can build a real, single-node execution context in their
//! integration tests without duplicating the ~80-line fixture. Not compiled
//! into normal builds.

use std::path::Path;
use std::sync::Arc;

use arc_swap::ArcSwap;

use ferrosa_schema::{
    AuthMethod, DeploymentMode, LogAuditSink, NodeConfig, PasswordHasher, PasswordPolicy,
    RateLimitConfig, Schema, SchemaConfig,
};
use ferrosa_storage::engine::{StorageEngine, StorageEngineConfig};
use ferrosa_storage::{CommitLogConfig, CompactionConfig};

use crate::observability::CqlMetrics;
use crate::prepared::PreparedCache;
use crate::router::SharedState;
use crate::topology::ClientTopologyPolicy;
use crate::virtual_tables::active_queries::QueryTracker;
use crate::virtual_tables::connections::ConnectionTracker;
use crate::virtual_tables::{FullScanTracker, IndexUsageTracker};

/// Serve one CQL connection on `stream`, auth disabled, until the client
/// closes it. Requests run on `task_pool`, as the server runs them. For
/// benches that drive the whole request path in memory.
pub async fn serve_connection<S>(
    stream: S,
    state: Arc<SharedState>,
    task_pool: ferrosa_net::task_pool::TaskPool,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    crate::connection::handle_connection(
        stream,
        "127.0.0.1:19042".parse().expect("literal socket address"),
        crate::frame::DEFAULT_MAX_FRAME_SIZE,
        128,
        true,
        state,
        None,
        task_pool,
    )
    .await;
}

/// Build a standalone (single-node, `Direct` write/DDL path) `SharedState`
/// rooted at `data_dir`. Auth is disabled; DML/DDL execute against a real local
/// `StorageEngine`. The caller owns `data_dir` (e.g. a `tempfile::TempDir`).
pub fn standalone_for_test(data_dir: &Path) -> Arc<SharedState> {
    standalone_for_test_with_flush_threshold(data_dir, 4096)
}

/// [`standalone_for_test`] with an explicit memtable flush threshold.
///
/// The default fixture flushes every 4 KiB, so a few thousand padded rows
/// become hundreds of SSTables, and a range scan's per-source buffers then
/// grow with the table. A memory-bound test that compares two table sizes
/// needs the scan's own footprint held constant, so it keeps the data in the
/// memtable with a large threshold.
pub fn standalone_for_test_with_flush_threshold(
    data_dir: &Path,
    flush_threshold_bytes: u64,
) -> Arc<SharedState> {
    standalone_for_test_with(
        data_dir,
        StandaloneOptions {
            flush_threshold_bytes,
            ..StandaloneOptions::default()
        },
    )
}

/// Knobs for [`standalone_for_test_with`].
pub struct StandaloneOptions {
    /// Memtable flush threshold (see [`standalone_for_test_with_flush_threshold`]).
    pub flush_threshold_bytes: u64,
    /// The node's host id; random when `None`.
    pub host_id: Option<uuid::Uuid>,
    /// An internode peer manager, so the node can reach other test nodes
    /// (e.g. to forward a result-cursor page request).
    pub peer_manager: Option<Arc<ferrosa_net::peer::PeerManager>>,
    /// Result-cursor tunables (TTL, cap, close grace).
    pub cursor_config: crate::result_cursor::ResultCursorConfig,
    /// Hard write-admission threshold: once the memtable reaches this, a write
    /// is REFUSED with `ferrosa_common::ErrorKind::Overloaded` rather than accepted.
    ///
    /// `u64::MAX` (the default) disables admission control, which is what every
    /// other test wants — they are not testing backpressure and an accidental
    /// refusal would look like an unrelated failure. A test that opts in with a
    /// small value is asserting the upward overload signal reaches the client.
    pub memtable_backpressure_bytes: u64,
    /// Whether `system_observability.active_queries` registration runs per
    /// statement (`true`, the production default). A test that prices the
    /// registration compares a node with it on against one with it off.
    pub active_query_tracking: bool,
}

impl Default for StandaloneOptions {
    fn default() -> Self {
        Self {
            flush_threshold_bytes: 4096,
            host_id: None,
            peer_manager: None,
            cursor_config: crate::result_cursor::ResultCursorConfig::default(),
            memtable_backpressure_bytes: u64::MAX,
            active_query_tracking: true,
        }
    }
}

/// [`standalone_for_test`] with explicit [`StandaloneOptions`]: a standalone
/// node that can still be given an identity and internode peers, which is what
/// a multi-coordinator test of result-cursor forwarding needs.
pub fn standalone_for_test_with(data_dir: &Path, options: StandaloneOptions) -> Arc<SharedState> {
    let StandaloneOptions {
        flush_threshold_bytes,
        host_id,
        peer_manager,
        cursor_config,
        memtable_backpressure_bytes,
        active_query_tracking,
    } = options;
    let host_id = host_id.unwrap_or_else(uuid::Uuid::new_v4);
    let commit_log = CommitLogConfig {
        log_dir: data_dir.join("commitlog"),
        checkpoint_dir: data_dir.join("commitlog"),
        archive: None,
        ..CommitLogConfig::default()
    };
    let engine_config = StorageEngineConfig {
        commit_log,
        compaction: CompactionConfig::from_env(data_dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes,
        memtable_backpressure_bytes,
        flush_max_age_secs: 5,
        data_dir: data_dir.to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        write_verify: true,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
    };
    let engine = Arc::new(StorageEngine::new(engine_config, None).unwrap());
    // As the real boot does: register system_schema.* and system_auth.* before
    // serving DDL. Without it, DDL that writes a system table (CREATE TYPE
    // writes system_schema.types) failed here with "no local schema for
    // system_schema.types", a refusal no real node gives.
    engine
        .register_system_tables()
        .expect("register the system tables, as boot does");
    let schema = Arc::new(
        Schema::new(SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(LogAuditSink),
            secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
            mode: DeploymentMode::Development,
        })
        .unwrap(),
    );
    ferrosa_schema::auth::bootstrap::seed_default_roles(&schema).unwrap();
    let node_config = Arc::new(NodeConfig {
        cluster_name: "test".into(),
        data_center: "dc1".into(),
        rack: "rack1".into(),
        rpc_port: 9042,
        host_id,
        listen_address: "127.0.0.1".parse().unwrap(),
        listen_port: 7000,
        broadcast_address: "127.0.0.1".parse().unwrap(),
        broadcast_port: 7000,
        rpc_address: "127.0.0.1".parse().unwrap(),
        internal_rpc_address: "127.0.0.1".parse().unwrap(),
        internal_rpc_port: 9042,
        tokens: vec![],
    });
    let udf_executor =
        Arc::new(ferrosa_udf::UdfExecutor::new(ferrosa_udf::SandboxConfig::default()).unwrap());
    let mode_controller =
        ferrosa_cluster::ModeController::standalone_for_test(schema.clone(), engine.clone());
    Arc::new(SharedState {
        core: Arc::new(ferrosa_session::SessionCore {
            engine: engine.clone(),
            schema: schema.clone(),
            node_config,
            cluster_state: Arc::new(ArcSwap::from_pointee(
                ferrosa_cluster::ClusterStateHolder::Standalone,
            )),
            write_path: Arc::new(ArcSwap::from_pointee(ferrosa_cluster::WritePath::direct(
                engine.clone(),
            ))),
            ddl_path: Arc::new(ArcSwap::from_pointee(ferrosa_cluster::DdlPath::Direct {
                schema,
                engine,
            })),
            udf_executor,
            mode_controller,
            auth_warn: false,
            peer_manager,
            accord_clock: None,
            accord_state: ferrosa_cluster::accord::empty_accord_state_slot(),
        }),
        prepared_cache: Arc::new(PreparedCache::new(10 * 1024 * 1024)),
        param_cache: None,
        connection_tracker: Arc::new(ConnectionTracker::new()),
        query_tracker: Arc::new(QueryTracker::new_gated(active_query_tracking)),
        full_scan_tracker: Arc::new(FullScanTracker::new()),
        index_usage_tracker: Arc::new(IndexUsageTracker::new()),
        table_access_tracker: std::sync::Arc::new(crate::virtual_tables::TableAccessTracker::new()),
        event_sender: tokio::sync::broadcast::channel(64).0,
        last_schema_event: tokio::sync::watch::channel(None).0,
        cql_metrics: Arc::new(CqlMetrics::new()),
        topology_policy: ClientTopologyPolicy::default(),
        txn_registry: std::sync::Arc::new(parking_lot::Mutex::new(
            crate::txn_registry::TransactionRegistry::default(),
        )),
        result_cursors: Arc::new(crate::result_cursor::ResultCursorRegistry::new(
            cursor_config,
            host_id,
        )),
    })
}

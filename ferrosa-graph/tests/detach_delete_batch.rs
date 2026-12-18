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

//! A DETACH DELETE of many vertices is one atomic batch built from a bounded
//! number of edge-table scans (t_94d9dc03).
//!
//! The statement used to stage and commit one batch per matched vertex, each
//! built from two full passes over every edge table: O(vertices x edges) reads,
//! and a failure (or timeout) part way left the vertices already committed
//! deleted. These tests drive the planned statement through the public
//! executor with an I/O wrapper that counts edge-table scans and staged
//! commits, and can fail commits.

#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::ring::strategy::ReplicationStrategy;
use ferrosa_cluster::write_path::{PartitionResultStream, WritePath};
use ferrosa_common::DecoratedKey;
use ferrosa_graph::engine::GraphEngine;
use ferrosa_graph::executor::expand::{execute_streaming, GraphEngineConfig};
use ferrosa_graph::executor::io::GraphWrite;
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_schema::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
use ferrosa_schema::metadata::table::{TableMetadata, TableParams};
use ferrosa_schema::{
    AuthMethod, ClusteringOrder, ColumnKind, ColumnMetadata, DeploymentMode, EnvSecretsProvider,
    PasswordHasher, PasswordPolicy, RateLimitConfig, Schema, SchemaConfig, TestAuditSink,
};
use ferrosa_sstable::types::Partition;
use ferrosa_storage::write_set_stage::StagedWriteSet;
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, Mutation, StorageEngine, StorageEngineConfig,
    SyncStrategyConfig, TableId,
};
use futures::TryStreamExt as _;
use indexmap::IndexMap;

const KEYSPACE: &str = "bench";
const EDGE_TABLES: [&str; 2] = ["next_e", "bucket_peer_e"];

fn admin() -> AuthContext {
    AuthContext {
        role: "ferrosa_admin".to_string(),
        is_superuser: true,
        must_change_password: false,
    }
}

fn build_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
    let config = StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size: 4096,
            max_segment_age: std::time::Duration::from_secs(60),
            sync_strategy: SyncStrategyConfig::Batch,
            batch: Default::default(),
            log_dir: dir.to_path_buf(),
            checkpoint_dir: dir.to_path_buf(),
            archive: None,
        },
        compaction: CompactionConfig::from_env(dir.join("compaction")),
        object_store: None,
        local_cache_max_bytes: 1024 * 1024,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: 1024 * 1024,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 5,
        data_dir: dir.to_path_buf(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        write_verify: true,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
    };
    Arc::new(StorageEngine::new(config, None).unwrap())
}

fn column(name: &str, kind: ColumnKind, column_type: &str) -> ColumnMetadata {
    ColumnMetadata {
        name: name.to_string(),
        kind,
        position: if kind == ColumnKind::Regular { -1 } else { 0 },
        column_type: column_type.to_string(),
        clustering_order: ClusteringOrder::None,
        mask: None,
        char_width: None,
    }
}

fn table(name: &str, columns: Vec<ColumnMetadata>, ext: &[(&str, &str)]) -> TableMetadata {
    let clustering: Vec<(String, ClusteringOrder)> = columns
        .iter()
        .filter(|c| c.kind == ColumnKind::Clustering)
        .map(|c| (c.name.clone(), ClusteringOrder::Asc))
        .collect();
    TableMetadata {
        keyspace: KEYSPACE.to_string(),
        name: name.to_string(),
        id: uuid::Uuid::new_v4(),
        partition_key: columns
            .iter()
            .filter(|c| c.kind == ColumnKind::PartitionKey)
            .map(|c| c.name.clone())
            .collect(),
        clustering_key: clustering,
        columns: columns
            .into_iter()
            .map(|c| (c.name.clone(), c))
            .collect::<IndexMap<_, _>>(),
        params: TableParams::default(),
        flags: HashSet::new(),
        extensions: ext
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        is_system: false,
    }
}

/// The benchmark graph schema: `BenchRow` vertices keyed by `pk`, and the
/// `NEXT` / `BUCKET_PEER` edge tables keyed by `(src, dst)`.
fn bench_tables() -> Vec<TableMetadata> {
    let vertex = table(
        "benchrow",
        vec![
            column("pk", ColumnKind::PartitionKey, "bigint"),
            column("bucket", ColumnKind::Regular, "bigint"),
            column("payload", ColumnKind::Regular, "text"),
        ],
        &[("graph.type", "vertex"), ("graph.label", "BenchRow")],
    );
    let edge = |name: &str, label: &str| {
        table(
            name,
            vec![
                column("src", ColumnKind::PartitionKey, "bigint"),
                column("dst", ColumnKind::Clustering, "bigint"),
            ],
            &[
                ("graph.type", "edge"),
                ("graph.label", label),
                ("graph.source", "src"),
                ("graph.target", "dst"),
                ("graph.source_label", "BenchRow"),
                ("graph.target_label", "BenchRow"),
            ],
        )
    };
    vec![
        vertex,
        edge(EDGE_TABLES[0], "NEXT"),
        edge(EDGE_TABLES[1], "BUCKET_PEER"),
    ]
}

struct Fixture {
    engine: GraphEngine,
    schema: Arc<Schema>,
    storage: Arc<StorageEngine>,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = build_storage(dir.path());
        let schema = Arc::new(
            Schema::new(SchemaConfig {
                hasher: PasswordHasher::default(),
                password_policy: PasswordPolicy::permissive(),
                auth_method: AuthMethod::Password,
                rate_limit: RateLimitConfig::default(),
                audit_sink: Box::new(TestAuditSink::new()),
                secrets: Box::new(EnvSecretsProvider),
                mode: DeploymentMode::Development,
            })
            .unwrap(),
        );
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: KEYSPACE.to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: HashMap::from([(
                            "replication_factor".to_string(),
                            "1".to_string(),
                        )]),
                    },
                },
                &admin(),
            )
            .unwrap();
        for t in bench_tables() {
            schema.create_table(t.clone(), &admin()).unwrap();
            storage.register_table(t.to_storage_schema()).unwrap();
        }
        let path = Arc::new(arc_swap::ArcSwap::from_pointee(WritePath::direct(
            storage.clone(),
        )));
        let engine = GraphEngine::new(
            schema.clone(),
            storage.clone(),
            path,
            GraphEngineConfig::default(),
            std::time::Duration::ZERO,
        );
        Self {
            engine,
            schema,
            storage,
            _dir: dir,
        }
    }

    async fn query(&self, query: &str) -> Vec<Vec<serde_json::Value>> {
        let (_, rows, _) = self
            .engine
            .execute_stream_with_params(query, KEYSPACE, &admin(), &HashMap::new())
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"));
        rows.try_collect()
            .await
            .unwrap_or_else(|e| panic!("{query}: {e}"))
    }

    async fn count(&self, query: &str) -> i64 {
        let rows = self.query(query).await;
        rows[0][0]
            .as_i64()
            .unwrap_or_else(|| panic!("{query}: {rows:?}"))
    }

    /// `n` vertices, the NEXT chain `pk -> pk + 1`, and a BUCKET_PEER edge
    /// `pk -> pk + 2`: two edge tables, edges between deleted vertices and
    /// edges from deleted vertices to survivors.
    async fn seed(&self, n: i64) {
        for pk in 1..=n {
            self.query(&format!(
                "CREATE (n:BenchRow {{pk: {pk}, bucket: {}, payload: 'x'}})",
                pk % 3
            ))
            .await;
        }
        for (label, step) in [("NEXT", 1), ("BUCKET_PEER", 2)] {
            for pk in 1..=n - step {
                self.query(&format!(
                    "MATCH (a:BenchRow {{pk: {pk}}}), (b:BenchRow {{pk: {}}}) \
                     MERGE (a)-[:{label}]->(b)",
                    pk + step
                ))
                .await;
            }
        }
    }

    /// Plan `query` and run it through the executor over `io`.
    async fn run_over(&self, io: &dyn GraphWrite, query: &str) -> ferrosa_graph::error::Result<()> {
        let statement = ferrosa_graph::parser::parse(query)?;
        let logical = ferrosa_graph::planner::validate(
            &self.schema.snapshot(),
            &admin(),
            KEYSPACE,
            statement,
        )?;
        let physical = ferrosa_graph::planner::physical::plan(logical)?;
        let config = GraphEngineConfig::default();
        let (_, rows, _) =
            execute_streaming(physical, io, KEYSPACE, &config, None, Some(&self.schema)).await?;
        rows.try_collect::<Vec<_>>().await?;
        Ok(())
    }
}

/// Delegates to a real write path, counting full scans of the edge tables and
/// staged commits; fails every staged commit after the first `allow`.
struct Counting {
    inner: WritePath,
    edge_scans: AtomicUsize,
    staged_commits: AtomicUsize,
    allow: usize,
}

impl Counting {
    fn new(storage: &Arc<StorageEngine>, allow: usize) -> Self {
        Self {
            inner: WritePath::direct(storage.clone()),
            edge_scans: AtomicUsize::new(0),
            staged_commits: AtomicUsize::new(0),
            allow,
        }
    }
}

#[async_trait]
impl GraphWrite for Counting {
    async fn read(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
    ) -> ferrosa_common::Result<Option<Partition>> {
        GraphWrite::read(&self.inner, table_id, key).await
    }
    async fn pk_read(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> ferrosa_common::Result<Option<Partition>> {
        GraphWrite::pk_read(&self.inner, table_id, key, cl, strategy).await
    }
    async fn range_read_stream_all(
        &self,
        table_id: &TableId,
        row_limit: usize,
    ) -> ferrosa_cluster::error::Result<PartitionResultStream> {
        if EDGE_TABLES.contains(&table_id.table.as_str()) {
            self.edge_scans.fetch_add(1, Ordering::SeqCst);
        }
        GraphWrite::range_read_stream_all(&self.inner, table_id, row_limit).await
    }
    async fn count_range_with(
        &self,
        table_id: &TableId,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> ferrosa_cluster::error::Result<u64> {
        GraphWrite::count_range_with(&self.inner, table_id, cl, strategy).await
    }
    fn declares_index_locally(&self, table_id: &TableId, index_name: &str) -> bool {
        GraphWrite::declares_index_locally(&self.inner, table_id, index_name)
    }
    fn index_is_current(&self, table_id: &TableId, index_name: &str) -> bool {
        GraphWrite::index_is_current(&self.inner, table_id, index_name)
    }
    async fn index_read_stream(
        &self,
        table_id: &TableId,
        index_name: &str,
        index_key: &ferrosa_index::IndexKey,
        after: Option<&ferrosa_index::RowPosition>,
    ) -> ferrosa_cluster::error::Result<PartitionResultStream> {
        GraphWrite::index_read_stream(&self.inner, table_id, index_name, index_key, after).await
    }
    async fn write(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        row: ferrosa_storage::column_layout::PlannedRow,
        timestamp: i64,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> ferrosa_common::Result<()> {
        GraphWrite::write(&self.inner, table_id, key, row, timestamp, cl, strategy).await
    }
    async fn write_batch(
        &self,
        mutations: Vec<Mutation>,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> ferrosa_common::Result<()> {
        GraphWrite::write_batch(&self.inner, mutations, cl, rf).await
    }
    async fn write_staged_batch(
        &self,
        batch: StagedWriteSet,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> ferrosa_common::Result<()> {
        let prior = self.staged_commits.fetch_add(1, Ordering::SeqCst);
        if prior >= self.allow {
            return Err(ferrosa_common::Error::InvalidData(
                "injected commit failure".to_string(),
            ));
        }
        GraphWrite::write_staged_batch(&self.inner, batch, cl, rf).await
    }
}

const DELETE_FIRST_TEN: &str = "MATCH (n:BenchRow) WHERE n.pk <= 10 DETACH DELETE n";

/// Deleting ten vertices scans each edge table a bounded number of times
/// (once for incident edges, once for protectors), not twice per vertex, and
/// commits one batch.
#[tokio::test]
async fn a_multi_vertex_detach_delete_scans_each_edge_table_twice_and_commits_once() {
    let fixture = Fixture::new();
    fixture.seed(20).await;
    let io = Counting::new(&fixture.storage, usize::MAX);
    fixture.run_over(&io, DELETE_FIRST_TEN).await.unwrap();
    let scans = io.edge_scans.load(Ordering::SeqCst);
    let commits = io.staged_commits.load(Ordering::SeqCst);
    assert!(
        scans <= 2 * EDGE_TABLES.len(),
        "deleting 10 vertices scanned the {} edge tables {scans} times; expected at most {}",
        EDGE_TABLES.len(),
        2 * EDGE_TABLES.len()
    );
    assert_eq!(commits, 1, "one DETACH DELETE statement, one atomic batch");
    // The delete itself is complete: ten vertices and every incident edge.
    assert_eq!(
        fixture.count("MATCH (n:BenchRow) RETURN count(n)").await,
        10
    );
    assert_eq!(
        fixture
            .count("MATCH (a:BenchRow)-[r:NEXT]->(b) RETURN count(r)")
            .await,
        9,
        "NEXT edges among pk 11..=20 survive"
    );
    assert_eq!(
        fixture
            .count("MATCH (a:BenchRow)-[r:BUCKET_PEER]->(b) RETURN count(r)")
            .await,
        8,
        "BUCKET_PEER edges among pk 11..=20 survive"
    );
}

/// A storage failure part way through a multi-vertex DETACH DELETE leaves no
/// vertex deleted: the statement is all or nothing.
#[tokio::test]
async fn a_multi_vertex_detach_delete_is_never_partial() {
    let fixture = Fixture::new();
    fixture.seed(20).await;
    // The first staged commit succeeds, every later one fails.
    let io = Counting::new(&fixture.storage, 1);
    let outcome = fixture.run_over(&io, DELETE_FIRST_TEN).await;
    let remaining = fixture.count("MATCH (n:BenchRow) RETURN count(n)").await;
    match outcome {
        Ok(()) => assert_eq!(remaining, 10, "a successful statement deleted all ten"),
        Err(e) => assert_eq!(
            remaining,
            20,
            "the statement failed ({e}) but left {} of its ten vertices deleted",
            20 - remaining
        ),
    }
}

/// Negative control: vertices the statement did not match, and their edges to
/// each other, are untouched, and a match of nothing writes nothing.
#[tokio::test]
async fn a_detach_delete_that_matches_nothing_commits_nothing() {
    let fixture = Fixture::new();
    fixture.seed(6).await;
    let io = Counting::new(&fixture.storage, 0);
    fixture
        .run_over(&io, "MATCH (n:BenchRow) WHERE n.pk > 100 DETACH DELETE n")
        .await
        .unwrap();
    assert_eq!(io.staged_commits.load(Ordering::SeqCst), 0);
    assert_eq!(io.edge_scans.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.count("MATCH (n:BenchRow) RETURN count(n)").await, 6);
    assert_eq!(
        fixture
            .count("MATCH (a:BenchRow)-[r:NEXT]->(b) RETURN count(r)")
            .await,
        5
    );
}

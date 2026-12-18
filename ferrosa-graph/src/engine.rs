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

//! GraphEngine: composition root for graph query processing.
//! Correctness: Correct when planning/execution share the same schema and storage
//! handles and blocking adapters receive owned handles without locks across await.
//! Last revised: 2026-08-29
//! Last changed: Exposed a crate-local storage handle for bounded durable CDC I/O.
//!
//! Wires together the parser, planner, executor, adjacency index observer,
//! and reconciliation loop. Provides the top-level `execute()` and `explain()`
//! entry points consumed by the HTTP endpoint.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use serde::Serialize;
use serde_json::Value;

use ferrosa_cluster::write_path::WritePath;
use ferrosa_schema::auth::permission::{check_permission, Permission, Resource};
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_schema::Schema;
use ferrosa_storage::StorageEngine;

use tokio_util::sync::CancellationToken;

use crate::adjacency::heal_record;
use crate::adjacency::observer::AdjacencyIndexObserver;
use crate::adjacency::reconcile::{
    reconcile_once_with, record_heal, record_query_refused_during_heal, spawn_reconciliation,
    ReconcileMode,
};
use crate::adjacency::{adjacency_keyspace_name, adjacency_table_metadata};
use crate::error::{GraphError, Result};
use crate::executor::aggregate::{create_accumulator, is_aggregate_function, Accumulator};
use crate::executor::eval::eval_expr;
use crate::executor::expand::{
    build_columns, execute_streaming, execute_streaming_owned, GraphEngineConfig, OwnedExecCtx,
};
use crate::executor::result::{GraphResult, QueryStats};
use crate::executor::spill::{OrderSemantics, RowAcc, RowRun};
use crate::executor::stream::{stream_from_rows, RowStream};
use crate::executor::subscribe::SubscriptionRegistry;
use crate::parser::{
    parse, Assignment, Expr, Literal, Pattern, ReturnClause, ReturnItem, Statement, WithPipeline,
};
use crate::planner::logical::validate;
use crate::planner::physical::{plan, PhysicalPlan};

fn adjacency_keyspace_metadata(
    snap: &ferrosa_schema::SchemaSnapshot,
    keyspace: &str,
) -> ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
    let adj_ks = adjacency_keyspace_name(keyspace);
    if let Some(source) = snap.keyspaces.get(keyspace) {
        ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
            name: adj_ks,
            durable_writes: source.durable_writes,
            replication: source.replication.clone(),
        }
    } else {
        ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
            name: adj_ks,
            durable_writes: true,
            replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: std::collections::HashMap::from([(
                    "replication_factor".to_string(),
                    "1".to_string(),
                )]),
            },
        }
    }
}

mod edge_types;
fn resolve_vertex_set(
    snapshot: &ferrosa_schema::SchemaSnapshot,
    keyspace: &str,
    pattern: &mut Pattern,
) -> Result<()> {
    match pattern {
        Pattern::Node {
            label: Some(label), ..
        } => {
            match crate::planner::logical::matching_vertices(snapshot, keyspace, label).as_slice() {
                [] => {}
                [unique] => {
                    if *unique != label {
                        *label = unique.to_string();
                    }
                }
                _ => {
                    return Err(GraphError::Validation(format!(
                        "label {label} spans multiple vertex tables in this pattern"
                    )))
                }
            }
        }
        Pattern::Path(parts) => {
            for part in parts {
                resolve_vertex_set(snapshot, keyspace, part)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Resolve all participating vertex labels and check every permission before
/// executing the first plan, including when the first label is empty.
fn unlabelled_vertex_plans(
    snap: &ferrosa_schema::SchemaSnapshot,
    auth: &AuthContext,
    keyspace: &str,
    statement: &Statement,
) -> Result<Option<Vec<PhysicalPlan>>> {
    let pattern = match statement {
        Statement::Match {
            pattern,
            where_clause: None,
            return_clause,
        } if return_clause.items.len() == 1
            && return_clause.limit.is_none()
            && return_clause.order_by.is_empty() =>
        {
            pattern
        }
        Statement::Delete {
            pattern,
            where_clause: None,
            detach: true,
            return_clause: None,
            ..
        } => pattern,
        _ => return Ok(None),
    };
    let [Pattern::Node {
        var: Some(var),
        label: None,
        props,
    }] = pattern.as_slice()
    else {
        return Ok(None);
    };
    if !props.is_empty() {
        return Ok(None);
    }
    match statement {
        Statement::Match { return_clause, .. } => {
            let Expr::Function { name, args } = &return_clause.items[0].expr else {
                return Ok(None);
            };
            if !name.eq_ignore_ascii_case("count")
                || !(args.is_empty() || matches!(args.as_slice(),[Expr::Var(v)] if v==var||v=="*"))
            {
                return Ok(None);
            }
        }
        Statement::Delete { variables, .. } if variables.len() == 1 && variables[0] == *var => {}
        _ => return Ok(None),
    }
    let mut plans = Vec::new();
    for meta in snap.tables.values().filter(|m| {
        m.keyspace == keyspace
            && m.extensions
                .get("graph.type")
                .is_some_and(|v| v == "vertex")
    }) {
        let Some(label) = meta.extensions.get("graph.label") else {
            continue;
        };
        let mut arm = statement.clone();
        if let Statement::Match { pattern, .. } | Statement::Delete { pattern, .. } = &mut arm {
            pattern[0] = Pattern::Node {
                var: Some(var.clone()),
                label: Some(label.clone()),
                props: vec![],
            };
        }
        plans.push(plan(validate(snap, auth, keyspace, arm)?)?);
    }
    Ok(Some(plans))
}

/// Present an already-complete, fixed-size [`GraphResult`] in the streaming
/// shape: FOREACH's single status row and the missing-label empty result.
/// Neither scales with stored data.
fn buffered_as_stream(result: GraphResult) -> (Vec<String>, RowStream<'static>, QueryStats) {
    (result.columns, stream_from_rows(result.rows), result.stats)
}

fn replication_needs_repair(replication: &ferrosa_schema::ReplicationParams) -> bool {
    match replication.strategy.as_str() {
        "SimpleStrategy" => !replication.options.contains_key("replication_factor"),
        "NetworkTopologyStrategy" => replication.options.is_empty(),
        _ => false,
    }
}

fn empty_match_for_missing_label(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Match { .. } | Statement::MatchWith { .. } | Statement::MatchWithOptional { .. }
    )
}

fn empty_match_result(statement: &Statement) -> GraphResult {
    let return_clause = match statement {
        Statement::Match { return_clause, .. }
        | Statement::MatchWith { return_clause, .. }
        | Statement::MatchWithOptional { return_clause, .. } => Some(return_clause),
        _ => None,
    };
    let columns = return_clause.map(build_columns).unwrap_or_default();

    // Cypher: an aggregation with no grouping keys produces exactly one row even
    // over an empty input — `count` is 0, not absent. Without this, a client
    // asking "how many nodes have this label" gets an empty result it has to
    // special-case, and `count(n)` disagrees with `count(*)` on the same query.
    //
    // Only when EVERY item is an aggregate: `RETURN n.name, count(n)` groups by
    // `n.name`, so with no rows there is genuinely no group to report.
    let rows = match return_clause {
        Some(rc) if !rc.items.is_empty() && rc.items.iter().all(|it| is_aggregate(&it.expr)) => {
            vec![rc
                .items
                .iter()
                .map(|it| empty_aggregate_value(&it.expr))
                .collect()]
        }
        _ => vec![],
    };

    GraphResult {
        columns,
        rows,
        stats: QueryStats::default(),
    }
}

/// Whether `expr` is a call to an aggregate function.
fn is_aggregate(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Function { name, .. } if crate::executor::aggregate::is_aggregate_function(name)
    )
}

/// The value an aggregate produces over zero rows: `count` → 0, `sum` → 0,
/// `min`/`max`/`avg` → null, `collect` → `[]`.
///
/// Reuses the real accumulator so the identity value cannot drift from what the
/// executor produces for the same function over an empty set.
fn empty_aggregate_value(expr: &Expr) -> serde_json::Value {
    let Expr::Function { name, args } = expr else {
        return serde_json::Value::Null;
    };
    let count_star = name.eq_ignore_ascii_case("count")
        && matches!(args.first(), Some(Expr::Var(v)) if v == "*");
    match crate::executor::aggregate::create_accumulator(name, count_star, 1) {
        Ok(acc) => acc.finish(),
        // An aggregate name the accumulator does not model: report null rather
        // than inventing a value. The executor will have rejected it earlier for
        // any statement that reaches validation.
        Err(_) => serde_json::Value::Null,
    }
}

/// Classify the bound AST before any data-dependent evaluation. Exhaustiveness
/// makes new statement variants require an explicit admission decision.
fn statement_writes(statement: &Statement) -> bool {
    match statement {
        Statement::Create { .. }
        | Statement::Set { .. }
        | Statement::Remove { .. }
        | Statement::Delete { .. }
        | Statement::MatchCreate { .. }
        | Statement::Merge { .. } => true,
        Statement::Unwind { write, .. } => write.as_deref().is_some_and(statement_writes),
        Statement::Union { arms, .. } => arms.iter().any(statement_writes),
        Statement::Foreach { body, .. } => body.iter().any(statement_writes),
        Statement::WithChain { source, .. } => statement_writes(source),
        Statement::CallSubquery { outer, inner, .. } => {
            statement_writes(outer) || statement_writes(inner)
        }
        Statement::Subscribe { inner, .. } => statement_writes(inner),
        Statement::Match { .. }
        | Statement::MatchWith { .. }
        | Statement::MatchWithOptional { .. }
        | Statement::Return { .. }
        | Statement::Unsubscribe { .. } => false,
    }
}

fn pattern_requires_adjacency(pattern: &Pattern) -> bool {
    match pattern {
        Pattern::Rel { .. } => true,
        Pattern::Path(parts) => parts.iter().any(pattern_requires_adjacency),
        Pattern::Node { props, .. } => prop_map_requires_adjacency(props),
    }
}

fn prop_map_requires_adjacency(props: &[(String, Expr)]) -> bool {
    props.iter().any(|(_, expr)| expr_requires_adjacency(expr))
}

fn expr_requires_adjacency(expr: &Expr) -> bool {
    match expr {
        Expr::Function { args, .. } | Expr::List(args) => args.iter().any(expr_requires_adjacency),
        Expr::Distinct(inner) | Expr::Not(inner) | Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
            expr_requires_adjacency(inner)
        }
        Expr::Comparison { left, right, .. }
        | Expr::In {
            value: left,
            list: right,
        }
        | Expr::Arithmetic { left, right, .. }
        | Expr::And(left, right)
        | Expr::Or(left, right)
        | Expr::Index {
            target: left,
            index: right,
        } => expr_requires_adjacency(left) || expr_requires_adjacency(right),
        Expr::ListPredicate {
            list, predicate, ..
        } => expr_requires_adjacency(list) || expr_requires_adjacency(predicate),
        Expr::ListComprehension {
            list,
            filter,
            projection,
            ..
        } => {
            expr_requires_adjacency(list)
                || filter.as_deref().is_some_and(expr_requires_adjacency)
                || projection.as_deref().is_some_and(expr_requires_adjacency)
        }
        // A pattern comprehension always traverses edges.
        Expr::PatternComprehension { .. } => true,
        Expr::Map(props) => prop_map_requires_adjacency(props),
        Expr::MapProjection { selectors, .. } => selectors.iter().any(|s| match s {
            crate::parser::MapProjectionSelector::Literal { value, .. } => {
                expr_requires_adjacency(value)
            }
            crate::parser::MapProjectionSelector::Property(_)
            | crate::parser::MapProjectionSelector::All => false,
        }),
        Expr::Slice { target, start, end } => {
            expr_requires_adjacency(target)
                || start.as_deref().is_some_and(expr_requires_adjacency)
                || end.as_deref().is_some_and(expr_requires_adjacency)
        }
        Expr::PatternPredicate { hops, .. } => !hops.is_empty(),
        Expr::Var(_) | Expr::Property { .. } | Expr::Literal(_) | Expr::Parameter(_) => false,
    }
}

fn return_clause_requires_adjacency(return_clause: &ReturnClause) -> bool {
    return_clause
        .items
        .iter()
        .any(|item| expr_requires_adjacency(&item.expr))
        || return_clause
            .order_by
            .iter()
            .any(|item| expr_requires_adjacency(&item.expr))
}

fn with_pipeline_requires_adjacency(with_pipeline: &WithPipeline) -> bool {
    return_clause_requires_adjacency(&with_pipeline.clause)
        || with_pipeline
            .where_clause
            .as_ref()
            .is_some_and(expr_requires_adjacency)
}

fn statement_requires_adjacency(statement: &Statement) -> bool {
    match statement {
        Statement::Match {
            pattern,
            where_clause,
            return_clause,
        } => {
            pattern.iter().any(pattern_requires_adjacency)
                || where_clause.as_ref().is_some_and(expr_requires_adjacency)
                || return_clause_requires_adjacency(return_clause)
        }
        Statement::WithChain {
            source,
            stages,
            return_clause,
        } => {
            statement_requires_adjacency(source)
                || stages.iter().any(|w| {
                    return_clause_requires_adjacency(&w.clause)
                        || w.where_clause.as_ref().is_some_and(expr_requires_adjacency)
                })
                || return_clause_requires_adjacency(return_clause)
        }
        Statement::MatchWith {
            pattern,
            where_clause,
            with_pipeline,
            return_clause,
        } => {
            pattern.iter().any(pattern_requires_adjacency)
                || where_clause.as_ref().is_some_and(expr_requires_adjacency)
                || with_pipeline_requires_adjacency(with_pipeline)
                || return_clause_requires_adjacency(return_clause)
        }
        Statement::Return { return_clause } => return_clause_requires_adjacency(return_clause),
        Statement::Unwind {
            expr,
            with_pipeline,
            write,
            return_clause,
            ..
        } => {
            expr_requires_adjacency(expr)
                || with_pipeline
                    .as_ref()
                    .is_some_and(with_pipeline_requires_adjacency)
                || write.as_deref().is_some_and(statement_requires_adjacency)
                || return_clause_requires_adjacency(return_clause)
        }
        Statement::Union { arms, .. } => arms.iter().any(statement_requires_adjacency),
        Statement::MatchWithOptional {
            pattern,
            where_clause,
            optional_pattern,
            optional_where_clause,
            return_clause,
        } => {
            pattern.iter().any(pattern_requires_adjacency)
                || optional_pattern.iter().any(pattern_requires_adjacency)
                || where_clause.as_ref().is_some_and(expr_requires_adjacency)
                || optional_where_clause
                    .as_ref()
                    .is_some_and(expr_requires_adjacency)
                || return_clause_requires_adjacency(return_clause)
        }
        Statement::Create {
            patterns,
            return_clause,
        } => {
            patterns.iter().any(pattern_requires_adjacency)
                || return_clause
                    .as_ref()
                    .is_some_and(return_clause_requires_adjacency)
        }
        Statement::Set {
            pattern,
            where_clause,
            assignments,
            return_clause,
        } => {
            pattern.iter().any(pattern_requires_adjacency)
                || where_clause.as_ref().is_some_and(expr_requires_adjacency)
                || assignments
                    .iter()
                    .any(|assignment| expr_requires_adjacency(&assignment.value))
                || return_clause
                    .as_ref()
                    .is_some_and(return_clause_requires_adjacency)
        }
        Statement::Remove {
            pattern,
            where_clause,
            ..
        } => {
            pattern.iter().any(pattern_requires_adjacency)
                || where_clause.as_ref().is_some_and(expr_requires_adjacency)
        }
        Statement::Delete {
            pattern,
            where_clause,
            ..
        } => {
            pattern.iter().any(pattern_requires_adjacency)
                || where_clause.as_ref().is_some_and(expr_requires_adjacency)
        }
        Statement::Subscribe { inner, .. } => statement_requires_adjacency(inner),
        // A relationship write always maintains the adjacency index.
        Statement::MatchCreate { .. } => true,
        Statement::Unsubscribe { .. } => false,
        Statement::Merge {
            patterns,
            set_clause,
            return_clause,
        } => {
            patterns.iter().any(pattern_requires_adjacency)
                || set_clause
                    .iter()
                    .any(|assignment| expr_requires_adjacency(&assignment.value))
                || return_clause
                    .as_ref()
                    .is_some_and(return_clause_requires_adjacency)
        }
        Statement::Foreach { body, .. } => body.iter().any(statement_requires_adjacency),
        Statement::CallSubquery { outer, inner, .. } => {
            statement_requires_adjacency(outer) || statement_requires_adjacency(inner)
        }
    }
}

/// Cluster-aware schema-mutation sink for graph-engine-driven DDL.
///
/// The graph engine auto-creates `system_graph_<keyspace>.adjacency`
/// when it first sees an edge table for a keyspace. The DDL must take
/// the same path as regular CQL `CREATE TABLE`: through `DdlPath`, so
/// that the cluster state machine applies it on every replica (schema
/// + `StorageEngine::register_table`). Direct calls to
/// `Schema::create_*_internal` skip the cluster apply and leave
/// replicas unable to accept `MutationForward` writes against the
/// system table.
///
/// Implementations:
/// - `LocalGraphSchemaCoordinator`: single-node / unit-test default.
///   Applies DDL to the provided `Schema` only (matches `DdlPath::Direct`).
/// - `ClusterGraphSchemaCoordinator`: production wiring. Holds the same
///   `Arc<ArcSwap<DdlPath>>` regular CQL uses, so adjacency DDL goes
///   through `DdlPath::execute(...)` and reaches every replica.
#[async_trait]
pub trait GraphSchemaCoordinator: Send + Sync {
    /// Idempotently create the adjacency keyspace cluster-wide.
    /// Must be a no-op (returning `Ok(())`) if the keyspace already exists.
    async fn apply_create_keyspace(
        &self,
        ks: ferrosa_schema::metadata::keyspace::KeyspaceMetadata,
    ) -> Result<()>;

    /// Idempotently create the adjacency table cluster-wide.
    /// Must be a no-op (returning `Ok(())`) if the table already exists.
    async fn apply_create_table(
        &self,
        table: ferrosa_schema::metadata::table::TableMetadata,
    ) -> Result<()>;

    /// Add first-write scalar columns and update this node's storage schema.
    async fn apply_add_columns(
        &self,
        _keyspace: &str,
        _table: &str,
        _columns: Vec<ferrosa_schema::metadata::column::ColumnMetadata>,
        _storage: &Arc<StorageEngine>,
    ) -> Result<()> {
        Err(GraphError::Validation(
            "graph schema coordinator does not support column DDL".into(),
        ))
    }

    /// Create a derived scalar index through the same replicated DDL path.
    async fn apply_create_index(
        &self,
        _index: ferrosa_schema::metadata::index::IndexMetadata,
    ) -> Result<()> {
        Err(GraphError::Validation(
            "graph schema coordinator does not support index DDL".into(),
        ))
    }
}

/// Local-only coordinator. Single-node / unit-test default — applies
/// DDL to the provided Schema instance and nothing else. The trait is
/// async for symmetry with the cluster coordinator; the local impl
/// completes synchronously.
pub struct LocalGraphSchemaCoordinator {
    schema: Arc<Schema>,
}

impl LocalGraphSchemaCoordinator {
    pub fn new(schema: Arc<Schema>) -> Self {
        Self { schema }
    }
}

#[async_trait]
impl GraphSchemaCoordinator for LocalGraphSchemaCoordinator {
    async fn apply_add_columns(
        &self,
        keyspace: &str,
        table: &str,
        columns: Vec<ferrosa_schema::metadata::column::ColumnMetadata>,
        storage: &Arc<StorageEngine>,
    ) -> Result<()> {
        self.schema
            .alter_table_internal(keyspace, table, column_additions(columns))
            .map_err(|error| GraphError::Validation(format!("add scalar columns: {error}")))?;
        let snapshot = self.schema.snapshot();
        let metadata = snapshot
            .tables
            .get(&(keyspace.into(), table.into()))
            .ok_or_else(|| {
                GraphError::Validation(format!(
                    "table {keyspace}.{table} disappeared during column setup"
                ))
            })?;
        storage
            .update_table_schema(
                &ferrosa_storage::TableId::new(keyspace, table),
                metadata.to_storage_schema(),
            )
            .map_err(GraphError::Storage)
    }

    async fn apply_create_index(
        &self,
        index: ferrosa_schema::metadata::index::IndexMetadata,
    ) -> Result<()> {
        self.schema
            .create_index_internal(index)
            .map_err(|error| GraphError::Validation(format!("create_index_internal: {error}")))
    }
    async fn apply_create_keyspace(
        &self,
        ks: ferrosa_schema::metadata::keyspace::KeyspaceMetadata,
    ) -> Result<()> {
        self.schema
            .create_keyspace_internal(ks)
            .map_err(|e| GraphError::Validation(format!("create_keyspace_internal: {e}")))
    }

    async fn apply_create_table(
        &self,
        table: ferrosa_schema::metadata::table::TableMetadata,
    ) -> Result<()> {
        self.schema
            .create_table_internal(table)
            .map_err(|e| GraphError::Validation(format!("create_table_internal: {e}")))
    }
}

fn column_additions(
    columns: Vec<ferrosa_schema::metadata::column::ColumnMetadata>,
) -> ferrosa_schema::metadata::table::TableUpdates {
    ferrosa_schema::metadata::table::TableUpdates {
        params: None,
        add_columns: columns,
        drop_columns: vec![],
        extensions: None,
    }
}

/// Cluster-aware coordinator. Routes adjacency DDL through the same
/// `DdlPath` regular CQL `CREATE TABLE` uses, so every replica's state
/// machine applies the DDL — registering the adjacency table in its
/// local schema and storage engine.
///
/// `Direct` (standalone) and `Pair` modes are handled by `DdlPath::execute`
/// itself; the cluster coordinator doesn't special-case them.
pub struct ClusterGraphSchemaCoordinator {
    ddl_path: Arc<ArcSwap<ferrosa_cluster::ddl_path::DdlPath>>,
}

impl ClusterGraphSchemaCoordinator {
    pub fn new(ddl_path: Arc<ArcSwap<ferrosa_cluster::ddl_path::DdlPath>>) -> Self {
        Self { ddl_path }
    }
}

#[async_trait]
impl GraphSchemaCoordinator for ClusterGraphSchemaCoordinator {
    async fn apply_add_columns(
        &self,
        keyspace: &str,
        table: &str,
        columns: Vec<ferrosa_schema::metadata::column::ColumnMetadata>,
        _storage: &Arc<StorageEngine>,
    ) -> Result<()> {
        settled_ddl_path(&self.ddl_path)
            .await?
            .execute(ferrosa_cluster::pair::ddl::DdlOperation::AlterTable {
                keyspace: keyspace.into(),
                table: table.into(),
                updates: Box::new(column_additions(columns)),
            })
            .await
            .map_err(|error| {
                GraphError::Validation(format!("cluster DDL add scalar columns: {error}"))
            })
    }

    async fn apply_create_index(
        &self,
        index: ferrosa_schema::metadata::index::IndexMetadata,
    ) -> Result<()> {
        settled_ddl_path(&self.ddl_path)
            .await?
            .execute(ferrosa_cluster::pair::ddl::DdlOperation::CreateIndex(index))
            .await
            .map_err(|error| GraphError::Validation(format!("cluster DDL CreateIndex: {error}")))
    }
    async fn apply_create_keyspace(
        &self,
        ks: ferrosa_schema::metadata::keyspace::KeyspaceMetadata,
    ) -> Result<()> {
        let guard = settled_ddl_path(&self.ddl_path).await?;
        guard
            .execute(ferrosa_cluster::pair::ddl::DdlOperation::CreateKeyspace(ks))
            .await
            .map_err(|e| GraphError::Validation(format!("cluster DDL CreateKeyspace: {e}")))
    }

    async fn apply_create_table(
        &self,
        table: ferrosa_schema::metadata::table::TableMetadata,
    ) -> Result<()> {
        let guard = settled_ddl_path(&self.ddl_path).await?;
        guard
            .execute(ferrosa_cluster::pair::ddl::DdlOperation::CreateTable(
                Box::new(table),
            ))
            .await
            .map_err(|e| GraphError::Validation(format!("cluster DDL CreateTable: {e}")))
    }
}

/// The DDL path to run on, with cluster formation waited out (bounded).
///
/// A forming path can neither commit a DDL nor report truthfully what happened
/// to it, so DDL never runs on one (forge t_0cfbb511).
async fn settled_ddl_path(
    swap: &ArcSwap<ferrosa_cluster::ddl_path::DdlPath>,
) -> Result<Arc<ferrosa_cluster::ddl_path::DdlPath>> {
    ferrosa_cluster::ddl_path::load_settled(swap, ferrosa_cluster::ddl_path::FORMING_DDL_WAIT)
        .await
        .map_err(GraphError::from)
}

/// Composite configuration for the graph engine.
pub struct GraphConfig {
    pub engine: GraphEngineConfig,
    pub http: crate::http::GraphHttpConfig,
    pub reconciliation_interval: std::time::Duration,
    pub enabled: bool,
}

impl Default for GraphConfig {
    fn default() -> Self {
        Self {
            engine: GraphEngineConfig::default(),
            http: crate::http::GraphHttpConfig::default(),
            reconciliation_interval: std::time::Duration::ZERO,
            enabled: false,
        }
    }
}

fn background_reconciliation_enabled(interval: std::time::Duration) -> bool {
    !interval.is_zero()
}

/// Default per-connection subscription limit (FMEA F5). Operators
/// can tune via `FERROSA_GRAPH_MAX_SUBSCRIPTIONS`; zero or unparseable
/// values fall back to this default.
pub const DEFAULT_MAX_SUBSCRIPTIONS: usize = 8;

fn max_subscriptions() -> usize {
    std::env::var("FERROSA_GRAPH_MAX_SUBSCRIPTIONS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_SUBSCRIPTIONS)
}

/// Spill backend backing the graph executor's unbounded ORDER BY: reserves a
/// cancellable temp-sort directory from the storage engine, exactly as the CQL
/// ORDER BY path does. The returned reservation's `Drop` removes the directory,
/// so an aborted or cancelled query cleans up like a successful one.
struct StorageEngineSpill {
    storage: Arc<StorageEngine>,
}

impl std::fmt::Debug for StorageEngineSpill {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StorageEngineSpill")
    }
}

impl crate::executor::spill::SpillReserver for StorageEngineSpill {
    fn reserve(
        &self,
        label: &str,
    ) -> ferrosa_common::Result<ferrosa_storage::TempSortTableReservation> {
        self.storage
            .reserve_order_by_temp_sort_table("graph", label)
    }
}

/// One keyspace's first-use adjacency heal, shared by every query that needs
/// it. The first poll spawns the heal as its own task, so a caller that stops
/// waiting — a client timeout drops the request's future — leaves the heal
/// running to completion instead of cancelling it half done. The error is the
/// retryable reason the heal did not complete.
///
/// `ready` resolves when the index is whole, which is all a traversal needs.
/// `recorded` reports the durable heal record separately: the record only
/// lets the NEXT start skip the heal, so it is written after `ready` resolves,
/// never in front of it. It used to be awaited inside the gate, and its
/// fsyncs (two `sync_all`s, behind a process-wide lock) were the whole of a
/// first-use heal's time: on the HTTP suite the reconcile took 0 ms and the
/// record p50 190-405 ms, max 1.8 s with the lock made per data dir, which
/// put the gate past [`HEAL_WAIT_BUDGET`] and refused queries (t_9930eb20).
#[derive(Clone)]
struct HealGate {
    ready: futures::future::Shared<
        futures::future::BoxFuture<'static, std::result::Result<(), String>>,
    >,
    recorded: tokio::sync::watch::Receiver<HealRecordState>,
}

/// Where this process's heal of a keyspace stands in the durable record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HealRecordState {
    /// The heal is running, or completed and its record is being written.
    Pending,
    /// The record says the heal completed: written by this heal, or found at
    /// start (only the local catch-up ran).
    Recorded,
    /// Not recorded: the heal failed, or the record write failed (logged at
    /// ERROR). The next start heals again.
    NotRecorded,
}

/// The longest an adjacency query waits on a running heal before it is
/// refused retryably. The heal is not tied to the query and goes on in its own
/// task. Long enough that a single-node heal is invisible (the memory
/// cluster's whole index, healed on one node, took 337-466 ms; README "Deploy
/// notes"); short enough that a cluster heal (CL ALL round trips, minutes)
/// never holds a query near a client's deadline (ferrosa-memory: 10 s).
const HEAL_WAIT_BUDGET: std::time::Duration = std::time::Duration::from_secs(1);

/// A heal for `keyspace` that runs in its own task once first polled.
fn spawn_on_first_poll_heal(
    schema: Arc<Schema>,
    write_path: Arc<ArcSwap<WritePath>>,
    storage: Arc<StorageEngine>,
    keyspace: String,
) -> HealGate {
    use futures::FutureExt;
    let (record_tx, recorded) = tokio::sync::watch::channel(HealRecordState::Pending);
    let ready = async move {
        let heal = tokio::spawn(heal_adjacency_unless_recorded(
            schema,
            write_path.load_full(),
            storage,
            keyspace,
            record_tx,
        ));
        match heal.await {
            Ok(outcome) => outcome,
            Err(join_error) => {
                tracing::error!(
                    error = %join_error,
                    "graph engine: adjacency heal task died; the next query starts another"
                );
                Err(format!(
                    "graph adjacency heal task died: {join_error}; retry"
                ))
            }
        }
    }
    .boxed()
    .shared();
    HealGate { ready, recorded }
}

/// Publish where the heal record stands. The receiver lives in the engine's
/// gate map; once the gate is dropped (a failed heal forgotten, the engine
/// dropped) nobody is waiting, and the record itself is unaffected.
fn publish_record_state(tx: &tokio::sync::watch::Sender<HealRecordState>, state: HealRecordState) {
    if tx.send(state).is_err() {
        tracing::debug!(
            ?state,
            "graph engine: no one is waiting on the adjacency heal record"
        );
    }
}

/// Durably record a completed heal of `keyspace`, off the traversal path.
async fn record_completed_heal(
    data_dir: std::path::PathBuf,
    keyspace: String,
    record_tx: tokio::sync::watch::Sender<HealRecordState>,
) {
    let ks = keyspace.clone();
    let state =
        match tokio::task::spawn_blocking(move || heal_record::record_healed(&data_dir, &ks)).await
        {
            Ok(Ok(())) => HealRecordState::Recorded,
            Ok(Err(e)) => {
                tracing::error!(
                    keyspace = %keyspace,
                    error = %e,
                    "graph engine: adjacency heal completed but was not recorded; the next start \
                     heals again"
                );
                HealRecordState::NotRecorded
            }
            Err(join_error) => {
                tracing::error!(
                    keyspace = %keyspace,
                    error = %join_error,
                    "graph engine: recording the adjacency heal died; the next start heals again"
                );
                HealRecordState::NotRecorded
            }
        };
    publish_record_state(&record_tx, state);
}

/// The heal of `keyspace`, unless this node already completed one
/// ([`heal_record`]); then only the local catch-up pass. A completed heal is
/// recorded so the next start skips it.
///
/// The record skips only the cluster-wide damage repair. Every process still
/// backfills locally: the adjacency observer is registered by the keyspace's
/// first graph query in this process, so an edge written before it (a CQL
/// INSERT, or a replica write forwarded from another node) derived no entry,
/// and nothing else builds one. See [`catch_up_adjacency`].
///
/// Fallbacks, both logged at ERROR: a record that cannot be read means heal
/// (slow but correct); a completed heal that cannot be recorded still serves,
/// and the next start heals again.
///
/// Returns as soon as the index is whole. The record of a completed heal is
/// written by its own task afterwards ([`record_completed_heal`]) and reported
/// on `record_tx`; the traversal gate never waits for it (see [`HealGate`]).
async fn heal_adjacency_unless_recorded(
    schema: Arc<Schema>,
    wp: Arc<WritePath>,
    storage: Arc<StorageEngine>,
    keyspace: String,
    record_tx: tokio::sync::watch::Sender<HealRecordState>,
) -> std::result::Result<(), String> {
    let data_dir = storage.data_dir().to_path_buf();
    let (dir, ks) = (data_dir.clone(), keyspace.clone());
    match tokio::task::spawn_blocking(move || heal_record::healed(&dir, &ks)).await {
        Ok(Ok(true)) => {
            publish_record_state(&record_tx, HealRecordState::Recorded);
            return catch_up_adjacency(schema, storage, keyspace).await;
        }
        Ok(Ok(false)) => {}
        Ok(Err(e)) => tracing::error!(
            keyspace = %keyspace,
            error = %e,
            "graph engine: cannot read the adjacency heal record; healing as if none completed"
        ),
        Err(join_error) => tracing::error!(
            keyspace = %keyspace,
            error = %join_error,
            "graph engine: reading the adjacency heal record died; healing as if none completed"
        ),
    }
    tracing::warn!(
        keyspace = %keyspace,
        wait_budget_ms = HEAL_WAIT_BUDGET.as_millis() as u64,
        "graph engine: adjacency heal started; adjacency queries that outlast the wait \
         budget are refused retryably until it completes"
    );
    if let Err(reason) = heal_adjacency(schema, wp, keyspace.clone()).await {
        publish_record_state(&record_tx, HealRecordState::NotRecorded);
        return Err(reason);
    }
    // Detached on purpose: the record outlives the gate, and a record that
    // never lands is logged by `record_completed_heal` and costs only a
    // repeated heal on the next start.
    drop(tokio::spawn(record_completed_heal(
        data_dir, keyspace, record_tx,
    )));
    Ok(())
}

/// The local catch-up on a node that already completed the heal: one
/// [`ReconcileMode::Repair`] pass over this node's own storage, which writes
/// the entries of edges that landed before this process registered its
/// adjacency observer (and tombstones the entries of edges deleted then). It
/// reads and writes locally with no network round trips: the memory cluster's
/// whole index took 337-466 ms on one node. Anything it repaired is the
/// observer gap made visible, so it is logged at WARN.
async fn catch_up_adjacency(
    schema: Arc<Schema>,
    storage: Arc<StorageEngine>,
    keyspace: String,
) -> std::result::Result<(), String> {
    let local = WritePath::direct(storage);
    let started = std::time::Instant::now();
    let metrics = reconcile_once_with(&schema, &local, &keyspace, ReconcileMode::Repair).await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    if !metrics.is_complete() {
        tracing::warn!(
            keyspace = %keyspace,
            errors = metrics.errors,
            elapsed_ms,
            "graph engine: adjacency catch-up incomplete; traversals on this keyspace fail \
             retryably until one completes"
        );
        return Err(format!(
            "graph adjacency index for keyspace {keyspace} is being brought up to date \
             ({} reconcile errors); retry",
            metrics.errors
        ));
    }
    if metrics.entries_repaired > 0 || metrics.orphans_removed > 0 {
        tracing::warn!(
            keyspace = %keyspace,
            entries_repaired = metrics.entries_repaired,
            entries_removed = metrics.orphans_removed,
            entries_checked = metrics.entries_checked,
            elapsed_ms,
            "graph engine: adjacency catch-up indexed edges written before this process \
             registered its observer"
        );
    } else {
        tracing::info!(
            keyspace = %keyspace,
            entries_checked = metrics.entries_checked,
            elapsed_ms,
            "graph engine: adjacency heal already completed on this node; local catch-up \
             found nothing to index; serving traversals"
        );
    }
    Ok(())
}

/// One complete reconcile of `keyspace` before it serves traversals, in
/// [`ReconcileMode::Rewrite`]: every entry is written to every replica,
/// because another replica's damage is invisible to this node's reads.
async fn heal_adjacency(
    schema: Arc<Schema>,
    wp: Arc<WritePath>,
    keyspace: String,
) -> std::result::Result<(), String> {
    let keyspace = keyspace.as_str();
    let started = std::time::Instant::now();
    let metrics = reconcile_once_with(&schema, &wp, keyspace, ReconcileMode::Rewrite).await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    record_heal(metrics.is_complete());
    if !metrics.is_complete() {
        tracing::warn!(
            keyspace,
            errors = metrics.errors,
            entries_checked = metrics.entries_checked,
            entries_repaired = metrics.entries_repaired,
            entries_removed = metrics.orphans_removed,
            elapsed_ms,
            "graph engine: adjacency heal incomplete; traversals on this keyspace \
             fail retryably until a heal completes"
        );
        return Err(format!(
            "graph adjacency index for keyspace {keyspace} is being repaired \
             ({} reconcile errors); retry",
            metrics.errors
        ));
    }
    if metrics.entries_repaired > 0 || metrics.orphans_removed > 0 {
        tracing::warn!(
            keyspace,
            entries_checked = metrics.entries_checked,
            entries_repaired = metrics.entries_repaired,
            entries_removed = metrics.orphans_removed,
            entries_rewritten = metrics.entries_rewritten,
            elapsed_ms,
            "graph engine: adjacency heal repaired the index before serving traversals"
        );
    } else {
        tracing::info!(
            keyspace,
            entries_checked = metrics.entries_checked,
            entries_rewritten = metrics.entries_rewritten,
            elapsed_ms,
            "graph engine: adjacency index consistent here; rewrote it to every replica; \
             serving traversals"
        );
    }
    Ok(())
}

mod bolt_indexes;

#[derive(Clone, Copy)]
struct QueryRequest<'a> {
    keyspace: &'a str,
    auth: &'a AuthContext,
    bolt_indexes: bool,
}

/// Scheduling probe for deterministic integration tests of query execution.
/// Only debug builds expose this seam; no probe is installed by normal callers.
#[cfg(debug_assertions)]
#[doc(hidden)]
#[async_trait]
pub trait QueryExecutionTestProbe: Send + Sync {
    /// Called after an execution future is polled, including a pending lock wait.
    fn after_poll(&self, ready: bool);

    /// Called only after polling writer admission returns Pending.
    fn writer_waiting(&self) {}

    /// Called after SET has read/evaluated its RHS, before writing the property.
    async fn before_property_write(&self) {}
}

#[cfg(debug_assertions)]
tokio::task_local! {
    static QUERY_EXECUTION_TEST_PROBE: Arc<dyn QueryExecutionTestProbe>;
}

#[cfg(debug_assertions)]
pub(crate) async fn before_property_write_for_test() {
    if let Ok(probe) = QUERY_EXECUTION_TEST_PROBE.try_with(Arc::clone) {
        probe.before_property_write().await;
    }
}

/// Central coordinator for graph query processing.
pub struct GraphEngine {
    publication: Arc<tokio::sync::RwLock<()>>,
    // One FIFO writer domain for every keyspace/key through this engine. Always
    // acquire BEFORE publication; a queued writer cannot delay its owner's COMMIT.
    writer_admission: Arc<tokio::sync::Mutex<()>>,
    #[cfg(debug_assertions)]
    query_test_probes: Mutex<HashMap<String, Arc<dyn QueryExecutionTestProbe>>>,
    schema: Arc<Schema>,
    /// Adjacency registration and observers, and the data dir that holds the
    /// heal record.
    storage: Arc<StorageEngine>,
    write_path: Arc<ArcSwap<WritePath>>,
    config: GraphEngineConfig,
    reconciliation_handles: Vec<tokio::task::JoinHandle<()>>,
    reconciliation_cancel: CancellationToken,
    subscription_registry: Arc<SubscriptionRegistry>,
    registered_adjacency_keyspaces: Mutex<HashSet<String>>,
    /// Per-keyspace first-use heal (see `ensure_adjacency_ready`). The entry is
    /// the heal's shared outcome; it resolves `Ok` once that keyspace's index
    /// has been reconciled completely in this process, and until then every
    /// adjacency query on it awaits the same heal. A failed heal's entry is
    /// removed so the next query starts another. Copy-on-write map: a
    /// keyspace is added once, read on every query.
    adjacency_heals: ArcSwap<HashMap<String, HealGate>>,
    /// Routes adjacency-keyspace and adjacency-table DDL through the
    /// cluster's replication path. Defaults to a local-only coordinator
    /// (`LocalGraphSchemaCoordinator`) when `GraphEngine::new` is used.
    /// Use `GraphEngine::new_with_coordinator` to inject a cluster-aware
    /// implementation so all replicas register the adjacency table.
    schema_coordinator: Arc<dyn GraphSchemaCoordinator>,
    /// Serialises implicit table creation, so two first-writes of the same new
    /// label submit ONE `CREATE TABLE` between them. The registry tolerates a
    /// repeated create, but the cluster DDL path would carry a second identical
    /// `CreateTable` entry to every replica, and a replica that already has the
    /// table fails its apply. Held only around the creation, never around a
    /// write.
    implicit_schema_gate: tokio::sync::Mutex<()>,
    bolt_indexes: bolt_indexes::BoltIndexSetup,
    /// Cached at construction so the lazy adjacency-registration path
    /// (`ensure_adjacency_storage_for_keyspace`) can spawn the
    /// reconciliation loop with the configured cadence on first use of
    /// each keyspace.
    reconciliation_interval: std::time::Duration,
}

/// Information about a vertex or edge label in the graph schema.
#[derive(Debug, Clone, Serialize)]
pub struct LabelInfo {
    /// Table name in the underlying keyspace.
    pub table: String,
    /// Graph label (from extensions).
    pub label: String,
    /// Property column names.
    pub properties: Vec<String>,
}

/// Graph schema for a keyspace: vertex and edge labels.
#[derive(Debug, Clone, Serialize)]
pub struct GraphSchema {
    /// Vertex label tables.
    pub vertices: Vec<LabelInfo>,
    /// Edge label tables.
    pub edges: Vec<LabelInfo>,
}

impl GraphEngine {
    /// Create a new `GraphEngine`.
    ///
    /// Startup wiring:
    /// - Scans schema for edge tables in each keyspace
    /// - Registers adjacency index observers
    /// - Starts background reconciliation loops
    pub fn new(
        schema: Arc<Schema>,
        storage: Arc<StorageEngine>,
        write_path: Arc<ArcSwap<WritePath>>,
        config: GraphEngineConfig,
        reconciliation_interval: std::time::Duration,
    ) -> Self {
        let coordinator: Arc<dyn GraphSchemaCoordinator> =
            Arc::new(LocalGraphSchemaCoordinator::new(Arc::clone(&schema)));
        Self::new_with_coordinator(
            schema,
            storage,
            write_path,
            config,
            reconciliation_interval,
            coordinator,
        )
    }

    /// Like `new`, but routes graph-engine-driven DDL (adjacency keyspace +
    /// adjacency table creation) through the provided coordinator. Use this
    /// in multi-node cluster wiring so every replica registers the adjacency
    /// table; `new` defaults to a local-only coordinator.
    pub fn new_with_coordinator(
        schema: Arc<Schema>,
        storage: Arc<StorageEngine>,
        write_path: Arc<ArcSwap<WritePath>>,
        mut config: GraphEngineConfig,
        reconciliation_interval: std::time::Duration,
        schema_coordinator: Arc<dyn GraphSchemaCoordinator>,
    ) -> Self {
        // Give the executor a spill backend so an unbounded ORDER BY sorts
        // through the storage engine's bounded external merge sort instead of
        // being capped in memory (t_4ce82a3e). Only set when the caller left it
        // unset, so an explicit override (tests) still wins.
        if config.spill.is_none() {
            config.spill = Some(Arc::new(StorageEngineSpill {
                storage: Arc::clone(&storage),
            }));
        }
        // Adjacency-keyspace registration is done lazily on the first
        // graph query that touches the keyspace (see
        // `ensure_adjacency_storage_for_keyspace`), so the constructor
        // doesn't need to walk edge tables here. The lazy path is the
        // only path that creates the system_graph_<ks>.adjacency table
        // — and it goes through the cluster DDL coordinator, which
        // means every replica's state machine applies the DDL and
        // registers the table in its local schema + StorageEngine.
        //
        // Repair of an existing adjacency keyspace's replication
        // settings (a no-op unless schema is out of date) also moves to
        // the lazy path; nothing here is so urgent that it can't wait
        // for the first query.
        Self {
            publication: Arc::new(tokio::sync::RwLock::new(())),
            writer_admission: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(debug_assertions)]
            query_test_probes: Mutex::new(HashMap::new()),
            schema,
            storage,
            write_path,
            config,
            reconciliation_handles: Vec::new(),
            reconciliation_cancel: CancellationToken::new(),
            subscription_registry: Arc::new(SubscriptionRegistry::new(max_subscriptions())),
            registered_adjacency_keyspaces: Mutex::new(HashSet::new()),
            adjacency_heals: ArcSwap::from_pointee(HashMap::new()),
            schema_coordinator,
            implicit_schema_gate: tokio::sync::Mutex::new(()),
            bolt_indexes: bolt_indexes::BoltIndexSetup::new(),
            reconciliation_interval,
        }
    }

    /// Test-visible alias for the lazy adjacency-registration path.
    /// Production callers go through `execute_with_params`; the test
    /// suite exercises this directly to pin the coordinator-routing
    /// contract without spinning up a full query pipeline.
    #[doc(hidden)]
    pub async fn ensure_adjacency_storage_for_keyspace_for_test(
        &self,
        keyspace: &str,
    ) -> Result<bool> {
        self.ensure_adjacency_storage_for_keyspace(keyspace).await
    }

    /// Test-visible alias for the first-use heal gate, so a test can run the
    /// heal on a cluster write path without the rest of a query's pipeline.
    #[doc(hidden)]
    pub async fn ensure_adjacency_ready_for_test(&self, keyspace: &str) -> Result<()> {
        self.ensure_adjacency_ready(keyspace).await
    }

    /// Whether `keyspace`'s first-use heal has completed in this process.
    #[doc(hidden)]
    pub fn adjacency_heal_completed_for_test(&self, keyspace: &str) -> bool {
        self.adjacency_heals
            .load()
            .get(keyspace)
            // Poll once: `peek` only sees an outcome some caller has already
            // polled out of the heal task, and none may have since it ended.
            .is_some_and(|gate| {
                matches!(
                    futures::FutureExt::now_or_never(gate.ready.clone()),
                    Some(Ok(()))
                )
            })
    }

    /// Wait for the durable record of `keyspace`'s heal in this process to
    /// settle, and return whether the record says the heal completed. The
    /// readiness signal for a test that restarts on the same data dir or
    /// edits the record: the record is written after the gate opens.
    ///
    /// Errors if no heal of `keyspace` has started in this engine, or if the
    /// heal task ended without reporting (it died).
    #[doc(hidden)]
    pub async fn adjacency_heal_recorded_for_test(&self, keyspace: &str) -> Result<bool> {
        let Some(gate) = self.adjacency_heals.load().get(keyspace).cloned() else {
            return Err(GraphError::Internal(format!(
                "no adjacency heal of keyspace {keyspace} has started in this engine"
            )));
        };
        let mut recorded = gate.recorded;
        let state = recorded
            .wait_for(|state| *state != HealRecordState::Pending)
            .await
            .map_err(|_| {
                GraphError::Internal(format!(
                    "the adjacency heal of keyspace {keyspace} ended without reporting its record"
                ))
            })?;
        Ok(*state == HealRecordState::Recorded)
    }

    async fn ensure_adjacency_storage_for_keyspace(&self, keyspace: &str) -> Result<bool> {
        let snap = self.schema.snapshot();
        let has_edge_table = snap.tables.iter().any(|((ks, _), meta)| {
            ks == keyspace && meta.extensions.get("graph.type") == Some(&"edge".to_string())
        });
        if !has_edge_table {
            return Ok(false);
        }

        // Fast path: already registered. We check the in-process set
        // before doing any DDL work; the DDL coordinator's operations
        // are idempotent but submitting them through Raft on every
        // query just to discover "no-op" would be wasteful.
        {
            let registered = self.registered_adjacency_keyspaces.lock().map_err(|_| {
                GraphError::Internal("graph adjacency keyspace registry lock poisoned".to_string())
            })?;
            if registered.contains(keyspace) {
                return Ok(false);
            }
        }

        let adj_ks = adjacency_keyspace_name(keyspace);
        let adj_meta = adjacency_keyspace_metadata(&snap, keyspace);
        if let Some(existing) = snap.keyspaces.get(&adj_ks) {
            if replication_needs_repair(&existing.replication) {
                if let Err(e) = self.schema.alter_keyspace_internal(
                    &adj_ks,
                    ferrosa_schema::metadata::keyspace::KeyspaceUpdates {
                        replication: Some(adj_meta.replication.clone()),
                        durable_writes: Some(adj_meta.durable_writes),
                    },
                ) {
                    tracing::error!(
                        keyspace = %adj_ks,
                        error = %e,
                        "graph engine: failed to repair adjacency keyspace replication"
                    );
                }
            }
        } else {
            self.schema_coordinator
                .apply_create_keyspace(adj_meta)
                .await
                .map_err(|e| {
                    GraphError::Validation(format!(
                        "failed to register graph adjacency keyspace {adj_ks}: {e}"
                    ))
                })?;
        }

        let snap = self.schema.snapshot();
        if !snap
            .tables
            .contains_key(&(adj_ks.clone(), "adjacency".to_string()))
        {
            self.schema_coordinator
                .apply_create_table(adjacency_table_metadata(keyspace))
                .await
                .map_err(|e| {
                    GraphError::Validation(format!(
                        "failed to register graph adjacency table {adj_ks}.adjacency: {e}"
                    ))
                })?;
        }

        let adj_schema = adjacency_table_metadata(keyspace).to_storage_schema();
        if let Err(e) = self.storage.register_table(adj_schema) {
            let msg = e.to_string();
            let already = msg.contains("already registered") || msg.contains("already exists");
            if !already {
                return Err(GraphError::Storage(e));
            }
        }
        let should_register_observer = {
            let mut registered = self.registered_adjacency_keyspaces.lock().map_err(|_| {
                GraphError::Internal("graph adjacency keyspace registry lock poisoned".to_string())
            })?;
            registered.insert(keyspace.to_string())
        };
        if should_register_observer {
            self.storage
                .register_observer(Arc::new(AdjacencyIndexObserver::new(
                    Arc::clone(&self.schema),
                    keyspace.to_string(),
                )));

            // Background reconciliation for this keyspace. Same gating
            // the old startup-time path used: a configured non-zero
            // interval + a tokio runtime available.
            if background_reconciliation_enabled(self.reconciliation_interval)
                && tokio::runtime::Handle::try_current().is_ok()
            {
                // Cancellation is via `self.reconciliation_cancel` (child
                // token), so the JoinHandle is intentionally dropped —
                // we don't await individual reconcile tasks at shutdown.
                drop(spawn_reconciliation(
                    Arc::clone(&self.schema),
                    Arc::new(WritePath::direct(Arc::clone(&self.storage))),
                    keyspace.to_string(),
                    self.reconciliation_interval,
                    self.reconciliation_cancel.child_token(),
                ));
            }
        }

        Ok(should_register_observer)
    }

    /// Make `keyspace`'s adjacency index ready to answer traversals: register
    /// it, then — once per node, ever — reconcile it completely before any
    /// traversal on it runs. A completed heal is recorded in the data dir
    /// ([`heal_record`]), so a restart serves at once instead of every
    /// adjacency query waiting for the whole-keyspace rewrite again.
    ///
    /// This is the deploy heal. Builds before 330a0c29 tombstoned every
    /// adjacency entry of an edge table not keyed exactly (source)/(target)
    /// (agent_memory's `typed_edges`), and left live entries for edges they
    /// deleted. Traversals now honour tombstones, so an unhealed index answers
    /// with edges missing. Every adjacency query on the keyspace awaits the
    /// same heal: concurrent first queries wait for it rather than read a
    /// half-repaired index. The heal runs in its own task, so a query that
    /// stops waiting (its client timed out) does not cancel it; on a large
    /// index the heal outlasts a client's deadline, and a heal tied to the
    /// request restarted from nothing on every query and never finished.
    /// A heal that hit any error is not marked done; the
    /// query fails with a retryable [`GraphError::Unavailable`] and the next
    /// query runs the heal again. Repairs are logged at WARN and counted in
    /// `ferrosa_graph_adjacency_entries_{repaired,removed}_total`.
    async fn ensure_adjacency_ready(&self, keyspace: &str) -> Result<()> {
        let snap = self.schema.snapshot();
        let has_edge_table = snap.tables.iter().any(|((ks, _), meta)| {
            ks == keyspace && meta.extensions.get("graph.type") == Some(&"edge".to_string())
        });
        if !has_edge_table {
            // Nothing to heal yet; a later edge table gets the heal on the
            // first query after it exists.
            return Ok(());
        }
        // Register first (idempotent, and fast once done), so the heal and
        // the traversal after it see the adjacency table.
        self.ensure_adjacency_storage_for_keyspace(keyspace).await?;
        let gate = self.adjacency_heal_gate(keyspace);
        if let Some(Ok(())) = gate.ready.peek() {
            return Ok(());
        }
        match tokio::time::timeout(HEAL_WAIT_BUDGET, gate.ready.clone()).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(reason)) => {
                self.forget_failed_heal(keyspace, &gate);
                Err(GraphError::Unavailable(reason))
            }
            Err(_still_healing) => {
                record_query_refused_during_heal();
                Err(GraphError::Unavailable(format!(
                    "graph adjacency index for keyspace {keyspace} is being repaired \
                     (the heal is still running); retry"
                )))
            }
        }
    }

    /// The heal for `keyspace`: the one in progress or completed, else a new
    /// one. Only the gate published to the map is ever polled, so a gate built
    /// by a losing concurrent caller is dropped unpolled and never spawns.
    fn adjacency_heal_gate(&self, keyspace: &str) -> HealGate {
        if let Some(gate) = self.adjacency_heals.load().get(keyspace) {
            return gate.clone();
        }
        let candidate = spawn_on_first_poll_heal(
            Arc::clone(&self.schema),
            Arc::clone(&self.write_path),
            Arc::clone(&self.storage),
            keyspace.to_string(),
        );
        let mut published = None;
        self.adjacency_heals.rcu(|gates| {
            // Copy-on-write of the small keyspace -> gate map (one entry per
            // graph keyspace), not of any row data.
            let mut next = HashMap::clone(gates);
            let gate = next
                .entry(keyspace.to_string())
                .or_insert_with(|| candidate.clone());
            published = Some(gate.clone());
            next
        });
        published.expect("rcu runs its closure at least once")
    }

    /// Drop `failed` from the map so the next query starts a fresh heal. A
    /// newer gate another caller already published is left alone.
    fn forget_failed_heal(&self, keyspace: &str, failed: &HealGate) {
        self.adjacency_heals.rcu(|gates| {
            let mut next = HashMap::clone(gates);
            if next
                .get(keyspace)
                .is_some_and(|g| g.ready.ptr_eq(&failed.ready))
            {
                next.remove(keyspace);
            }
            next
        });
    }

    /// Execute a Cypher query: parse -> validate -> plan -> execute, and drain
    /// the result. Test-only: production callers consume
    /// [`GraphEngine::execute_stream_with_params`] and never hold a result.
    #[cfg(test)]
    pub async fn execute(
        &self,
        query: &str,
        keyspace: &str,
        auth: &AuthContext,
    ) -> Result<GraphResult> {
        self.execute_with_params(query, keyspace, auth, &HashMap::new())
            .await
    }

    /// Test-only buffered façade over
    /// [`GraphEngine::execute_stream_with_params`]: drains the row stream into
    /// a `GraphResult`. There is one query pipeline, not two — this entry point
    /// adds only the materialization, and no production path calls it.
    #[cfg(test)]
    pub async fn execute_with_params(
        &self,
        query: &str,
        keyspace: &str,
        auth: &AuthContext,
        params: &HashMap<String, Value>,
    ) -> Result<GraphResult> {
        let (columns, rows, stats) = self
            .execute_stream_with_params(query, keyspace, auth, params)
            .await?;
        // `usize::MAX`, deliberately NOT `config.max_result_rows` — matching
        // `executor::expand::execute`, which has never applied a global cap.
        crate::executor::stream::collect_to_graph_result(columns, rows, stats, usize::MAX).await
    }

    /// Execute a query and return its columns, a `'static` row stream, and the
    /// stats known at that point.
    ///
    /// The streaming entry point for transports: the row stream borrows nothing
    /// from this call, so it can be handed to an HTTP response body that
    /// outlives the handler frame (see
    /// [`crate::executor::expand::OwnedExecCtx`]).
    ///
    /// # What actually streams
    ///
    /// Whatever [`crate::executor::expand::execute_streaming`] streams — today
    /// `Subscribe`, `UNION ALL`, `RETURN`-only, the `Expand` projection without
    /// `ORDER BY`, `SET`/`REMOVE`, and `DISTINCT`. Everything else computes a
    /// buffered result and hands it back as an already-materialized stream. This
    /// is a transport change, not an operator conversion.
    ///
    /// `FOREACH` and `CALL {}` are orchestrated across many sub-executions and
    /// are materialized here, exactly as before.
    ///
    /// # Stats
    ///
    /// `execution_ms` is measured where the executor measures it today — at
    /// setup, i.e. *before* the rows are pulled. A caller that drains the stream
    /// and wants a total should add its own drain time; the HTTP transport does.
    pub async fn execute_stream_with_params(
        &self,
        query: &str,
        keyspace: &str,
        auth: &AuthContext,
        params: &HashMap<String, Value>,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        self.execute_stream_with_params_policy(query, keyspace, auth, params, false)
            .await
    }

    /// Bolt setup shares the guarded execution pipeline with every transport.
    pub async fn execute_bolt_stream_with_params(
        &self,
        query: &str,
        keyspace: &str,
        auth: &AuthContext,
        params: &HashMap<String, Value>,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        self.execute_stream_with_params_policy(query, keyspace, auth, params, true)
            .await
    }

    async fn execute_stream_with_params_policy(
        &self,
        query: &str,
        keyspace: &str,
        auth: &AuthContext,
        params: &HashMap<String, Value>,
        bolt_indexes: bool,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        #[cfg(debug_assertions)]
        {
            let probe = self.query_test_probes.lock().unwrap().get(query).cloned();
            if let Some(probe) = probe {
                return QUERY_EXECUTION_TEST_PROBE
                    .scope(probe.clone(), async {
                        let mut execute = Box::pin(self.execute_stream_with_params_inner(
                            query,
                            keyspace,
                            auth,
                            params,
                            bolt_indexes,
                        ));
                        futures::future::poll_fn(|cx| {
                            let result = std::future::Future::poll(execute.as_mut(), cx);
                            probe.after_poll(result.is_ready());
                            result
                        })
                        .await
                    })
                    .await;
            }
        }
        self.execute_stream_with_params_inner(query, keyspace, auth, params, bolt_indexes)
            .await
    }

    /// Install an instance-local probe for an exact query, without global state.
    /// It covers execution setup (including the currently buffered SET operator),
    /// not subsequent lazy row-stream polling by the transport.
    #[cfg(debug_assertions)]
    #[doc(hidden)]
    pub fn set_query_execution_probe_for_test(
        &self,
        query: &str,
        probe: Arc<dyn QueryExecutionTestProbe>,
    ) {
        self.query_test_probes
            .lock()
            .unwrap()
            .insert(query.to_string(), probe);
    }

    async fn acquire_writer(&self) -> tokio::sync::OwnedMutexGuard<()> {
        let acquire = self.writer_admission.clone().lock_owned();
        tokio::pin!(acquire);
        futures::future::poll_fn(|cx| {
            let result = std::future::Future::poll(acquire.as_mut(), cx);
            #[cfg(debug_assertions)]
            if result.is_pending() {
                let _ = QUERY_EXECUTION_TEST_PROBE.try_with(|probe| probe.writer_waiting());
            }
            result
        })
        .await
    }

    async fn execute_stream_with_params_inner(
        &self,
        query: &str,
        keyspace: &str,
        auth: &AuthContext,
        params: &HashMap<String, Value>,
        bolt_indexes: bool,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        let transaction = crate::transaction::TRANSACTION_IO.try_with(Arc::clone).ok();
        let query_deadline = tokio::time::Instant::now() + self.config.query_timeout;
        let deadline = transaction.as_ref().map_or(query_deadline, |tx| {
            query_deadline.min(tokio::time::Instant::from_std(tx.deadline))
        });
        let statement = parse_named(query).and_then(|s| bind_statement_params(s, params))?;
        let subscription = matches!(statement, Statement::Subscribe { .. });
        let writing = statement_writes(&statement);
        if subscription && (transaction.is_some() || writing) {
            return Err(GraphError::Validation(
                "SUBSCRIBE requires a read-only query outside an explicit transaction".into(),
            ));
        }
        let setup = async {
            // BEGIN and read-only RUN do not acquire admission. Explicit ownership
            // lives in the transaction; autocommit ownership lives in the stream.
            let writer = if writing {
                if let Some(tx) = &transaction {
                    let mut owned = tx.writer_admission.lock().await;
                    if owned.is_none() {
                        *owned = Some(self.acquire_writer().await);
                    }
                    None
                } else {
                    Some(self.acquire_writer().await)
                }
            } else {
                None
            };
            // A waiter owns no publication read guard. Nested executions call the
            // private statement pipeline, inheriting this outer admission scope.
            let publication = if subscription {
                None
            } else {
                Some(self.publication.clone().read_owned().await)
            };
            // timeout_at polls a ready future before its timer; reject an
            // already-expired admission before any data-dependent work too.
            if tokio::time::Instant::now() >= deadline {
                return Err(GraphError::Timeout);
            }
            let (columns, rows, stats) = self
                .execute_bound_stream(
                    statement,
                    QueryRequest {
                        keyspace,
                        auth,
                        bolt_indexes,
                    },
                )
                .await?;
            Ok::<_, GraphError>((columns, rows, stats, writer, publication))
        };
        let (columns, mut rows, stats, writer, publication) =
            tokio::time::timeout_at(deadline, setup)
                .await
                .map_err(|_| GraphError::Timeout)??;
        // Tuple fields drop in order even if the stream has never been polled.
        // This makes publication-before-admission release independent of generator
        // capture order, as well as normal completion/error paths.
        let guards = (publication, writer);
        let rows = Box::pin(async_stream::stream! {
            let guards = guards;
            let error = loop {
                if !subscription && tokio::time::Instant::now() >= deadline {
                    break Some(GraphError::Timeout);
                }
                let next = if subscription {
                    Ok(futures::StreamExt::next(&mut rows).await)
                } else {
                    tokio::time::timeout_at(deadline, futures::StreamExt::next(&mut rows)).await
                };
                match next {
                    Ok(Some(Ok(row))) => yield Ok(row),
                    Ok(Some(Err(error))) => break Some(error),
                    Err(_) => break Some(GraphError::Timeout),
                    Ok(None) => break None,
                }
            };
            // Drop the lazy executor too: it can retain transaction I/O. Release
            // BEFORE yielding a terminal error, even if the consumer keeps us.
            drop(rows);
            drop(guards);
            if let Some(error) = error { yield Err(error); }
        });
        Ok((columns, rows, stats))
    }

    pub(crate) async fn begin_transaction(
        &self,
        keyspace: String,
        timeout: Duration,
    ) -> Result<Arc<crate::transaction::LocalTransaction>> {
        if !self.schema.snapshot().keyspaces.contains_key(&keyspace) {
            return Err(GraphError::Validation(format!(
                "database '{keyspace}' does not exist"
            )));
        }
        let transaction = crate::transaction::LocalTransaction::new(
            self.write_path.load_full(),
            keyspace.clone(),
            timeout,
        )?;
        // Complete committed adjacency setup before any pending edge exists.
        self.ensure_adjacency_ready(&keyspace).await?;
        Ok(Arc::new(transaction))
    }

    pub(crate) async fn execute_transaction(
        &self,
        transaction: Arc<crate::transaction::LocalTransaction>,
        query: &str,
        auth: &AuthContext,
        params: &HashMap<String, Value>,
    ) -> Result<GraphResult> {
        transaction.check_deadline()?;
        let keyspace = transaction.keyspace.clone();
        let remaining = transaction
            .deadline
            .saturating_duration_since(std::time::Instant::now());
        let execute = crate::transaction::TRANSACTION_IO.scope(transaction.clone(), async {
            let (columns, mut stream, stats) = self
                .execute_bolt_stream_with_params(query, &keyspace, auth, params)
                .await?;
            let mut rows = Vec::new();
            let mut bytes = 0usize;
            while let Some(row) = futures::StreamExt::next(&mut stream).await {
                let row = row?;
                bytes = bytes
                    .saturating_add(
                        serde_json::to_vec(&row)
                            .map_err(|e| GraphError::Internal(e.to_string()))?
                            .len(),
                    )
                    .saturating_add(row.len().saturating_mul(64) + 64);
                if bytes > crate::transaction::MAX_PENDING_BYTES {
                    return Err(GraphError::Validation(
                        "transaction result memory limit exceeded (8 MiB)".into(),
                    ));
                }
                rows.push(row);
            }
            transaction.check_deadline()?;
            Ok(GraphResult {
                columns,
                rows,
                stats,
            })
        });
        tokio::time::timeout(remaining, execute)
            .await
            .map_err(|_| GraphError::Validation("transaction timeout expired".into()))?
    }

    pub(crate) async fn commit_transaction(
        &self,
        transaction: &crate::transaction::LocalTransaction,
    ) -> Result<()> {
        let remaining = transaction
            .deadline
            .saturating_duration_since(std::time::Instant::now());
        let _guard = tokio::time::timeout(remaining, self.publication.write())
            .await
            .map_err(|_| {
                GraphError::Validation("transaction timeout expired waiting to commit".into())
            })?;
        if !Arc::ptr_eq(&transaction.path, &self.write_path.load_full()) {
            return Err(GraphError::Unavailable(
                "write topology changed during the transaction; retry on the current coordinator"
                    .into(),
            ));
        }
        transaction.commit()?;
        Ok(())
    }

    async fn ensure_bolt_indexes(
        &self,
        logical: &crate::planner::logical::LogicalPlan,
    ) -> Result<()> {
        // Validation already checked permissions on these bindings. Do not touch
        // unrelated tables just because they share a keyspace.
        for table in logical
            .bindings
            .values()
            .chain(logical.arm_bindings.iter().flat_map(|arm| arm.values()))
        {
            self.bolt_indexes
                .ensure(
                    &table.keyspace,
                    &table.table,
                    bolt_indexes::Context {
                        schema: &self.schema,
                        storage: &self.storage,
                        path: self.write_path.load_full(),
                        coordinator: &*self.schema_coordinator,
                        timeout: self.config.query_timeout,
                    },
                )
                .await?;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn hold_bolt_index_setup_for_test(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.bolt_indexes.gate.lock().await
    }

    #[cfg(test)]
    pub(crate) fn bolt_index_initializations_for_test(&self) -> usize {
        self.bolt_indexes
            .initializations
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn bound_relationship_exists(
        &self,
        request: QueryRequest<'_>,
        bindings: &HashMap<String, Value>,
        start: &str,
        hops: &[crate::parser::PatternPredicateHop],
    ) -> Result<bool> {
        use futures::TryStreamExt as _;
        let unsupported = || {
            GraphError::Validation(
                "projected pattern requires one typed relationship and two bound endpoints".into(),
            )
        };
        let [hop] = hops else {
            return Err(unsupported());
        };
        let end = hop.target_var.as_deref().ok_or_else(unsupported)?;
        if hop.rel_type.is_none() || hop.target_label.is_some() || !hop.target_props.is_empty() {
            return Err(unsupported());
        }
        let snap = self.schema.snapshot();
        let vertex = |name: &str| -> Result<Pattern> {
            let mut node = Pattern::Node {
                var: Some(name.to_owned()),
                label: None,
                props: vec![],
            };
            bind_vertex_key(
                &snap,
                request.keyspace,
                &mut node,
                bindings.get(name).ok_or_else(unsupported)?,
            )?;
            Ok(node)
        };
        let rel = Pattern::Rel {
            var: None,
            rel_type: hop.rel_type.clone(),
            direction: hop.direction,
            props: vec![],
            length_range: None,
        };
        let probe = Statement::Match {
            pattern: vec![Pattern::Path(vec![vertex(start)?, rel, vertex(end)?])],
            where_clause: None,
            return_clause: ReturnClause {
                items: vec![ReturnItem {
                    expr: Expr::Literal(Literal::Integer(1)),
                    alias: None,
                }],
                distinct: false,
                order_by: vec![],
                limit: Some(1),
                skip: 0,
            },
        };
        let (_, mut rows, _) = self.execute_statement_streaming(probe, request).await?;
        Ok(rows.try_next().await?.is_some())
    }

    async fn execute_bound_stream(
        &self,
        statement: Statement,
        request: QueryRequest<'_>,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        let mut statement = statement;
        if let Statement::Unwind { expr, .. } = &mut statement {
            if let Expr::Function { name, args } = expr {
                if args.is_empty() && matches!(name.as_str(), "db.labels" | "db.relationshipTypes")
                {
                    let kind = if name == "db.labels" {
                        "vertex"
                    } else {
                        "edge"
                    };
                    let snap = self.schema.snapshot();
                    let labels = snap
                        .tables
                        .values()
                        .filter(|m| {
                            m.keyspace == request.keyspace
                                && m.extensions.get("graph.type").is_some_and(|v| v == kind)
                        })
                        .filter(|m| {
                            check_permission(
                                &snap,
                                request.auth,
                                Permission::Select,
                                &Resource::Table(m.keyspace.clone(), m.name.clone()),
                            )
                            .is_ok()
                        })
                        .filter_map(|m| m.extensions.get("graph.label"))
                        .flat_map(|s| {
                            s.split('#')
                                .next()
                                .unwrap_or_default()
                                .split(':')
                                .map(str::to_owned)
                        })
                        .collect::<std::collections::BTreeSet<_>>();
                    *expr = Expr::List(
                        labels
                            .into_iter()
                            .map(|v| Expr::Literal(Literal::String(v)))
                            .collect(),
                    );
                }
            }
        }
        if let Statement::WithChain {
            source,
            stages,
            return_clause,
        } = statement
        {
            use futures::TryStreamExt as _;
            let (mut cols, mut rows, stats) =
                self.execute_statement_streaming(*source, request).await?;
            for (i, stage) in stages.iter().enumerate() {
                let next = stages.get(i + 1).map_or(&return_clause, |s| &s.clause);
                let mut projected = std::borrow::Cow::Borrowed(next);
                let mut checks = vec![];
                for (idx, item) in next.items.iter().enumerate() {
                    let (inner, invert) = match &item.expr {
                        Expr::Not(e) => (e.as_ref(), true),
                        e => (e, false),
                    };
                    if let Expr::PatternPredicate {
                        start_var,
                        hops,
                        negated,
                    } = inner
                    {
                        let key = format!(" predicate {idx}");
                        let field = &mut projected.to_mut().items[idx];
                        if field.alias.is_none() {
                            field.alias = Some(build_columns(next)[idx].clone());
                        }
                        field.expr = Expr::Var(key.clone());
                        checks.push((key, start_var, hops, invert ^ *negated));
                    }
                }
                let mut trailing = TrailingReturn::new(&projected, &self.config)?;
                while let Some(row) = rows.try_next().await? {
                    let mut binding: HashMap<_, _> = cols.iter().cloned().zip(row).collect();
                    if let Some(filter) = &stage.where_clause {
                        if eval_expr(filter, &binding)? != Value::Bool(true) {
                            continue;
                        }
                    }
                    for (key, var, hops, invert) in &checks {
                        let exists = self
                            .bound_relationship_exists(request, &binding, var, hops)
                            .await?;
                        binding.insert(key.clone(), Value::Bool(exists ^ invert));
                    }
                    trailing.feed(&binding)?;
                }
                (cols, rows) = trailing.finish(&self.config)?;
            }
            return Ok((cols, rows, stats));
        }
        if let Statement::Foreach { var, list, body } = statement {
            let result = self.execute_foreach(&var, &list, &body, request).await?;
            return Ok(buffered_as_stream(result));
        }
        if let Statement::CallSubquery {
            outer,
            imports,
            inner,
            return_clause,
        } = statement
        {
            if imports.is_empty() {
                let (columns, rows, stats) =
                    self.execute_statement_streaming(*inner, request).await?;
                if let Some(rc) = return_clause {
                    let mut trailing = TrailingReturn::new(&rc, &self.config)?;
                    trailing.feed_rows(&HashMap::new(), &columns, rows).await?;
                    let (columns, rows) = trailing.finish(&self.config)?;
                    return Ok((columns, rows, stats));
                }
                return Ok((columns, rows, stats));
            }
            return self
                .execute_call_subquery(*outer, &imports, *inner, return_clause, request)
                .await;
        }
        if let Statement::Unwind {
            expr,
            var,
            write: Some(inner),
            with_pipeline,
            return_clause,
        } = &statement
        {
            let post = with_pipeline
                .as_ref()
                .filter(|_| !return_clause.items.is_empty())
                .map(|w| (w, return_clause));
            return self
                .execute_unwind_write(expr, var, inner, post, request)
                .await;
        }
        if let Statement::MatchWith {
            pattern,
            where_clause,
            with_pipeline,
            return_clause,
        } = &statement
        {
            if return_has_aggregate(&with_pipeline.clause) {
                use futures::TryStreamExt as _;
                validate(
                    &self.schema.snapshot(),
                    request.auth,
                    request.keyspace,
                    statement.clone(),
                )?;
                let grouped = Statement::Match {
                    pattern: pattern.clone(),
                    where_clause: where_clause.clone(),
                    return_clause: with_pipeline.clause.clone(),
                };
                let (cols, mut rows, stats) =
                    self.execute_statement_streaming(grouped, request).await?;
                let mut trailing = TrailingReturn::new(return_clause, &self.config)?;
                while let Some(row) = rows.try_next().await? {
                    let binding = cols.iter().cloned().zip(row).collect();
                    if let Some(filter) = &with_pipeline.where_clause {
                        if eval_expr(filter, &binding)? != Value::Bool(true) {
                            continue;
                        }
                    }
                    trailing.feed(&binding)?;
                }
                let (columns, rows) = trailing.finish(&self.config)?;
                return Ok((columns, rows, stats));
            }
        }
        self.execute_statement_streaming(statement, request).await
    }

    /// Create the backing tables a write statement implies.
    ///
    /// Schema-on-write: `CREATE (n:BenchRow {..})` against a keyspace with no
    /// `BenchRow` table declares that table first, then the write runs against it
    /// exactly as if the client had issued the `CREATE TABLE` itself. Reads never
    /// reach the creation path (`planner::implicit::labels_needing_tables` returns
    /// nothing for them), so the empty-result behaviour of a `MATCH` on an unknown
    /// label is untouched.
    ///
    /// Fails loud rather than skipping: a write whose table cannot be created must
    /// not report success, and must not fall through to the executor to be dropped.
    async fn ensure_write_tables(
        &self,
        statement: &Statement,
        keyspace: &str,
        auth: &AuthContext,
    ) -> Result<()> {
        if crate::planner::implicit::labels_needing_tables(
            &self.schema.snapshot(),
            keyspace,
            statement,
        )?
        .is_empty()
        {
            return Ok(());
        }

        if crate::transaction::TRANSACTION_IO.try_with(|_| ()).is_ok() {
            return Err(GraphError::Validation("create graph labels before BEGIN; schema changes are not part of the row transaction".into()));
        }

        let _gate = self.implicit_schema_gate.lock().await;
        // Re-derive under the gate: a racing first-write of the same label may have
        // created these tables while this statement waited, and only the writer that
        // still sees them missing issues DDL.
        let snap = self.schema.snapshot();
        let labels = crate::planner::implicit::labels_needing_tables(&snap, keyspace, statement)?;
        if labels.is_empty() {
            return Ok(());
        }
        if !snap.keyspaces.contains_key(keyspace) {
            return Err(GraphError::Validation(format!(
                "keyspace '{keyspace}' does not exist, so a backing table cannot be created \
                 for label '{}'",
                labels[0].label
            )));
        }
        // The table is DDL, so it takes the permission explicit DDL takes. Without
        // this the write path would hand any writer the keyspace's schema.
        check_permission(
            &snap,
            auth,
            Permission::Create,
            &Resource::Keyspace(keyspace.to_string()),
        )
        .map_err(|e| {
            GraphError::PermissionDenied(format!(
                "this write introduces label(s) {} in keyspace {keyspace}, and creating their \
                 backing tables requires CREATE on the keyspace: {e}",
                labels
                    .iter()
                    .map(|l| format!("'{}'", l.label))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))
        })?;

        let mut snap = snap;
        for label in &labels {
            let table = crate::planner::implicit::table_metadata(&snap, keyspace, label)?;
            self.create_label_table(table, keyspace, &label.label)
                .await?;
            snap = self.schema.snapshot();
        }
        Ok(())
    }

    /// Create one label's backing table through the same schema sink the adjacency
    /// DDL uses, then register it for storage.
    ///
    /// Idempotent: the table may already exist by the time this runs.
    async fn create_label_table(
        &self,
        table: ferrosa_schema::metadata::table::TableMetadata,
        keyspace: &str,
        label: &str,
    ) -> Result<()> {
        let name = table.name.clone();
        let key = (keyspace.to_string(), name.clone());
        if let Some(existing) = self.schema.snapshot().tables.get(&key) {
            if existing
                .extensions
                .get("graph.label")
                .is_some_and(|existing_label| existing_label.eq_ignore_ascii_case(label))
            {
                return Ok(());
            }
            // Creating nothing and letting the write proceed would write nowhere:
            // the label still would not resolve. Name the table in the way.
            return Err(GraphError::Validation(format!(
                "cannot create a backing table for label '{label}': {keyspace}.{name} already \
                 exists and is not the graph table for that label. Rename the existing table, \
                 or create the graph table with CREATE TABLE {keyspace}.{name} (...) WITH \
                 extensions = {{'graph.type': ..., 'graph.label': '{label}'}}."
            )));
        }
        // Register with storage BEFORE publishing to the schema. The schema
        // snapshot is the gate's fast path: a racing writer that sees the table
        // there skips the gate entirely, so publishing first would let it write
        // into a table storage has not registered yet ("table not registered").
        // Registering first makes schema visibility imply readiness; the call is
        // idempotent, so a retry after a failed DDL is harmless.
        self.storage
            .register_table(table.to_storage_schema())
            .map_err(GraphError::Storage)?;
        self.schema_coordinator
            .apply_create_table(table.clone())
            .await
            .map_err(|e| {
                GraphError::Validation(format!(
                    "failed to create the backing table {keyspace}.{name} for label '{label}': {e}"
                ))
            })?;
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn hold_bolt_schema_setup_for_test(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.implicit_schema_gate.lock().await
    }

    async fn ensure_bolt_columns(
        &self,
        statement: &Statement,
        keyspace: &str,
        auth: &AuthContext,
    ) -> Result<()> {
        use crate::planner::implicit::columns_needing_declarations;
        if columns_needing_declarations(&self.schema.snapshot(), keyspace, statement)?.is_empty() {
            return Ok(());
        }
        if crate::transaction::TRANSACTION_IO.try_with(|_| ()).is_ok() {
            return Err(GraphError::Validation(
                "declare graph properties before BEGIN; schema changes are not part of the row transaction".into(),
            ));
        }
        tokio::time::timeout(self.config.query_timeout, async {
        let _gate = self.implicit_schema_gate.lock().await;
        let snapshot = self.schema.snapshot();
        let additions = columns_needing_declarations(&snapshot, keyspace, statement)?;
        // Check all schema permissions before applying any changes.
        for table in additions.keys() {
            check_permission(
                &snapshot,
                auth,
                Permission::Alter,
                &Resource::Table(keyspace.into(), table.clone()),
            )
            .map_err(|error| {
                GraphError::PermissionDenied(format!(
                    "first-write columns require ALTER on {keyspace}.{table}: {error}"
                ))
            })?;
        }
        for (table, columns) in additions {
            self.schema_coordinator
                .apply_add_columns(keyspace, &table, columns, &self.storage)
                .await?;
        }
        Ok(())
        }).await.map_err(|_|GraphError::Validation(format!(
            "first-write scalar columns for keyspace '{keyspace}' are not ready after {:?}; retry",self.config.query_timeout)))?
    }

    /// A property-bound MATCH can disambiguate a shared label (for example
    /// Place on both City and Country). Resolve only a unique physical set.
    /// The actual write still applies the complete pattern and predicate.
    async fn bind_endpoint(
        &self,
        snapshot: &ferrosa_schema::SchemaSnapshot,
        request: QueryRequest<'_>,
        node: &mut Pattern,
    ) -> Result<bool> {
        use futures::TryStreamExt as _;
        let Pattern::Node {
            label: Some(label),
            var: Some(name),
            props,
        } = node
        else {
            resolve_vertex_set(snapshot, request.keyspace, node)?;
            return Ok(true);
        };
        let labels = crate::planner::logical::matching_vertices(snapshot, request.keyspace, label);
        if labels.len() < 2 || props.is_empty() {
            resolve_vertex_set(snapshot, request.keyspace, node)?;
            return Ok(true);
        }
        let mut plans = Vec::new();
        for candidate in labels {
            let probe = Statement::Match {
                pattern: vec![Pattern::Node {
                    label: Some(candidate.to_owned()),
                    var: Some(name.clone()),
                    props: props.clone(),
                }],
                where_clause: None,
                return_clause: ReturnClause {
                    distinct: false,
                    items: vec![ReturnItem {
                        expr: Expr::Var(name.clone()),
                        alias: None,
                    }],
                    order_by: vec![],
                    skip: 0,
                    limit: Some(1),
                },
            };
            plans.push((
                candidate,
                validate(snapshot, request.auth, request.keyspace, probe)?,
            ));
        }
        let mut found = None;
        for (candidate, logical) in plans {
            let (_, mut rows, _) =
                execute_streaming_owned(plan(logical)?, self.owned_exec_ctx(request.keyspace))
                    .await?;
            if rows.try_next().await?.is_some() && found.replace(candidate).is_some() {
                return Err(GraphError::Validation(format!(
                    "ambiguous endpoint: {label} matches multiple vertex tables"
                )));
            }
        }
        let Some(candidate) = found else {
            return Ok(false);
        };
        *label = candidate.to_owned();
        Ok(true)
    }

    /// Validate, plan, and execute a single non-orchestrated statement (i.e.
    /// not FOREACH / CALL {}, which the engine expands first), as a stream.
    /// Shared by the top-level query path and the orchestrators.
    async fn execute_statement_streaming(
        &self,
        statement: Statement,
        request: QueryRequest<'_>,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        let QueryRequest {
            keyspace,
            auth,
            bolt_indexes,
        } = request;
        let mut statement = statement;
        // Bind MATCH endpoints to their full vertex identity before edge
        // schema inference. Never choose arbitrarily between label sets.
        let matched = match &mut statement {
            Statement::MatchWithOptional {
                pattern,
                optional_pattern,
                return_clause,
                ..
            } => {
                let snapshot = self.schema.snapshot();
                for path in pattern.iter_mut() {
                    let Pattern::Path(parts) = path else { continue };
                    for part in parts.iter_mut() {
                        if !self.bind_endpoint(&snapshot, request, part).await? {
                            return Ok((
                                build_columns(return_clause),
                                stream_from_rows(Vec::new()),
                                QueryStats::default(),
                            ));
                        }
                    }
                    edge_types::specialize_path(&snapshot, keyspace, parts, &[]);
                    for other in optional_pattern.iter_mut() {
                        if let Pattern::Path(tail) = other {
                            edge_types::specialize_path(&snapshot, keyspace, tail, parts);
                        }
                    }
                }
                None
            }
            Statement::MatchCreate {
                pattern,
                return_clause,
                ..
            } => {
                let snapshot = self.schema.snapshot();
                for p in pattern {
                    if !self.bind_endpoint(&snapshot, request, p).await? {
                        return Ok((
                            return_clause
                                .as_ref()
                                .map(build_columns)
                                .unwrap_or_default(),
                            stream_from_rows(Vec::new()),
                            QueryStats::default(),
                        ));
                    }
                }
                edge_types::specialize(&snapshot, keyspace, &mut statement);
                None
            }
            Statement::Match {
                pattern,
                where_clause,
                return_clause,
            } if !matches!(pattern.as_slice(), [Pattern::Node { .. }]) => {
                let snapshot = self.schema.snapshot();
                if let [Pattern::Path(parts)] = pattern.as_slice() {
                    if let Some(paths) = edge_types::shared_label_hops(
                        &snapshot,
                        keyspace,
                        parts,
                        return_clause.distinct && where_clause.is_some(),
                        self.config.max_fan_out_per_hop,
                    )? {
                        let arms = edge_types::binding_queries(parts, paths, where_clause);
                        let plans = arms
                            .into_iter()
                            .map(|arm| validate(&snapshot, auth, keyspace, arm))
                            .collect::<Result<Vec<_>>>()?;
                        self.ensure_adjacency_ready(keyspace).await?;
                        return self.project_label_arms(plans, return_clause, request).await;
                    }
                }
                Some(pattern)
            }
            Statement::Set { pattern, .. }
            | Statement::Delete { pattern, .. }
            | Statement::Remove { pattern, .. } => Some(pattern),
            _ => None,
        };
        if let Some(matched) = matched {
            let snapshot = self.schema.snapshot();
            for p in matched {
                resolve_vertex_set(&snapshot, keyspace, p)?;
            }
            edge_types::specialize(&snapshot, keyspace, &mut statement);
        }
        // Create any table this write implies BEFORE the adjacency setup: that setup
        // only brings up a keyspace's adjacency index once the keyspace has an edge
        // table, so a first edge write has to exist first or it derives adjacency
        // rows into a table that was never registered.
        self.ensure_write_tables(&statement, keyspace, auth).await?;
        if bolt_indexes {
            self.ensure_bolt_columns(&statement, keyspace, auth).await?;
        }
        if statement_requires_adjacency(&statement) {
            self.ensure_adjacency_ready(keyspace).await?;
        }
        let snap = self.schema.snapshot();
        if let Some(plans) = unlabelled_vertex_plans(&snap, auth, keyspace, &statement)? {
            use futures::TryStreamExt as _;
            let mut count = 0_i64;
            let mut stats = QueryStats::default();
            for physical in plans {
                let (_, mut rows, part) =
                    execute_streaming_owned(physical, self.owned_exec_ctx(keyspace)).await?;
                stats.vertices_read += part.vertices_read;
                stats.edges_read += part.edges_read;
                stats.vertices_deleted += part.vertices_deleted;
                stats.edges_deleted += part.edges_deleted;
                stats.execution_ms += part.execution_ms;
                while let Some(row) = rows.try_next().await? {
                    if matches!(statement, Statement::Match { .. }) {
                        count += row.first().and_then(Value::as_i64).ok_or_else(|| {
                            GraphError::Internal("expected per-label vertex count".into())
                        })?;
                    }
                }
            }
            let (columns, rows) = if let Statement::Match { return_clause, .. } = &statement {
                (build_columns(return_clause), vec![vec![Value::from(count)]])
            } else {
                (vec![], vec![])
            };
            return Ok((columns, stream_from_rows(rows), stats));
        }
        if let Some(result) = self.match_label_sets(&snap, &statement, request).await? {
            return Ok(result);
        }
        let logical = match validate(&snap, auth, keyspace, statement.clone()) {
            Ok(logical) => logical,
            Err(GraphError::Validation(msg))
                if msg.contains("no table with graph.label")
                    && empty_match_for_missing_label(&statement) =>
            {
                return Ok(buffered_as_stream(empty_match_result(&statement)));
            }
            Err(e) => return Err(e),
        };
        if bolt_indexes {
            self.ensure_bolt_indexes(&logical).await?;
        }
        let physical = plan(logical)?;
        execute_streaming_owned(physical, self.owned_exec_ctx(keyspace)).await
    }

    /// Multi-label vertices live in exactly one table, keyed by their full
    /// label set. A subset read may see several such tables. Validate every
    /// arm before opening any of them, then apply the projection once across
    /// all arms so aggregates, ordering, DISTINCT and pagination stay global.
    async fn match_label_sets(
        &self,
        snap: &ferrosa_schema::SchemaSnapshot,
        stmt: &Statement,
        request: QueryRequest<'_>,
    ) -> Result<Option<(Vec<String>, RowStream<'static>, QueryStats)>> {
        let Statement::Match {
            pattern,
            where_clause,
            return_clause,
        } = stmt
        else {
            return Ok(None);
        };
        let [Pattern::Node {
            label: Some(wanted),
            var: Some(var),
            props,
        }] = pattern.as_slice()
        else {
            return Ok(None);
        };
        let labels = crate::planner::logical::matching_vertices(snap, request.keyspace, wanted);
        if labels.is_empty() || (labels.len() == 1 && labels[0].eq_ignore_ascii_case(wanted)) {
            return Ok(None);
        }
        let mut plans = Vec::new();
        for label in labels {
            let arm = Statement::Match {
                pattern: vec![Pattern::Node {
                    var: Some(var.clone()),
                    label: Some(label.to_owned()),
                    props: props.clone(),
                }],
                where_clause: where_clause.clone(),
                return_clause: ReturnClause {
                    distinct: false,
                    items: vec![ReturnItem {
                        expr: Expr::Var(var.clone()),
                        alias: None,
                    }],
                    order_by: vec![],
                    skip: 0,
                    limit: None,
                },
            };
            let logical = validate(snap, request.auth, request.keyspace, arm)?;
            plans.push(logical);
        }
        self.project_label_arms(plans, return_clause, request)
            .await
            .map(Some)
    }

    async fn project_label_arms(
        &self,
        plans: Vec<crate::planner::logical::LogicalPlan>,
        return_clause: &ReturnClause,
        request: QueryRequest<'_>,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        let mut result = TrailingReturn::new(return_clause, &self.config)?;
        let mut stats = QueryStats::default();
        for logical in plans {
            if request.bolt_indexes {
                self.ensure_bolt_indexes(&logical).await?;
            }
            let (columns, rows, part) =
                execute_streaming_owned(plan(logical)?, self.owned_exec_ctx(request.keyspace))
                    .await?;
            stats.vertices_read += part.vertices_read;
            stats.execution_ms += part.execution_ms;
            stats.edges_read += part.edges_read;
            result.feed_rows(&HashMap::new(), &columns, rows).await?;
        }
        let (columns, rows) = result.finish(&self.config)?;
        Ok((columns, rows, stats))
    }

    /// Collect the engine's execution handles as owned values.
    ///
    /// `load_full()` rather than `load()`, and `virtual_tables_arc()` rather
    /// than `virtual_tables()`: both of the borrowed forms produce a guard or a
    /// reference tied to *this* frame, which is precisely what stops a row
    /// stream from outliving the handler that started it.
    fn owned_exec_ctx(&self, keyspace: &str) -> OwnedExecCtx {
        OwnedExecCtx {
            write_path: crate::transaction::TRANSACTION_IO
                .try_with(|tx| tx.clone() as Arc<dyn crate::executor::io::GraphWrite>)
                .unwrap_or_else(|_| self.write_path.load_full()),
            keyspace: keyspace.to_string(),
            config: Arc::new(self.config.clone()),
            virtual_tables: Some(self.schema.virtual_tables_arc()),
            schema: Some(Arc::clone(&self.schema)),
        }
    }

    /// Execute `UNWIND <list> AS var <update clause>`: run the update clause once
    /// per list element, with `var` bound to that element.
    ///
    /// Each element is materialized into the clause (the same value-substitution
    /// the FOREACH and `CALL {}` orchestrators use), which is then validated,
    /// planned, and executed per iteration, in list order. The rows every
    /// iteration projects are united, so `UNWIND $rows AS row CREATE (n:L {k:
    /// row.k}) RETURN 1` yields one row per element and writes all N — no silent
    /// truncation, and every element writes or the failing element's error
    /// surfaces.
    ///
    /// This is the batch-load path a real Bolt workload uses: the parameterised
    /// list of maps and the equivalent inline list behave identically, because
    /// both reach this loop as the same list expression (a parameter binds to the
    /// expression its JSON value denotes — see `json_param_to_expr`).
    async fn execute_unwind_write(
        &self,
        expr: &Expr,
        var: &str,
        inner: &Statement,
        post: Option<(&WithPipeline, &ReturnClause)>,
        request: QueryRequest<'_>,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        let list_value = eval_expr(expr, &HashMap::new())
            .map_err(|e| GraphError::Validation(format!("UNWIND list expression: {e}")))?;
        let elements = match list_value {
            Value::Array(items) => items,
            Value::Null => Vec::new(),
            other => {
                return Err(GraphError::Validation(format!(
                    "UNWIND expects a list expression, got {other}"
                )));
            }
        };

        // Every element runs (and writes) before the first row is returned, in
        // list order; their rows go to one spill-backed run, not a `Vec`.
        let mut aggregate = post
            .map(|(w, _)| TrailingReturn::new(&w.clause, &self.config))
            .transpose()?;
        let mut columns: Option<Vec<String>> = None;
        let mut run: Option<RowRun> = None;
        let mut stats = QueryStats::default();
        for element in &elements {
            let replacement = value_to_expr(element)?;
            let bound = subst_var_statement(inner.clone(), var, &replacement);
            let (element_columns, rows, element_stats) =
                self.execute_statement_streaming(bound, request).await?;
            stats.vertices_written += element_stats.vertices_written;
            stats.vertices_read += element_stats.vertices_read;
            stats.edges_read += element_stats.edges_read;
            stats.vertices_deleted += element_stats.vertices_deleted;
            stats.edges_deleted += element_stats.edges_deleted;
            if let Some(counter) = &mut aggregate {
                use futures::TryStreamExt as _;
                let mut rows = rows;
                while rows.try_next().await?.is_some() {
                    counter.feed(&HashMap::new())?;
                }
                continue;
            }
            set_or_check_columns(&mut columns, &element_columns)?;
            let run = match run.as_mut() {
                Some(run) => run,
                None => run.insert(RowRun::new(
                    &element_columns,
                    &self.config,
                    "graph_unwind_write",
                )?),
            };
            run.drain(rows).await?;
        }

        if let (Some(counter), Some((pipeline, rc))) = (aggregate, post) {
            let (columns, rows) = self.finish_write_count(counter, pipeline, rc).await?;
            return Ok((columns, rows, stats));
        }
        let rows = match run {
            Some(run) => run.finish()?,
            None => stream_from_rows(Vec::new()),
        };
        Ok((columns.unwrap_or_default(), rows, stats))
    }

    async fn finish_write_count(
        &self,
        counter: TrailingReturn<'_>,
        pipeline: &WithPipeline,
        rc: &ReturnClause,
    ) -> Result<(Vec<String>, RowStream<'static>)> {
        use futures::TryStreamExt as _;
        let (cols, mut rows) = counter.finish(&self.config)?;
        let mut output = TrailingReturn::new(rc, &self.config)?;
        while let Some(row) = rows.try_next().await? {
            let binding = cols.iter().cloned().zip(row).collect();
            if let Some(filter) = &pipeline.where_clause {
                if eval_expr(filter, &binding)? != Value::Bool(true) {
                    continue;
                }
            }
            output.feed(&binding)?;
        }
        output.finish(&self.config)
    }

    /// Execute `FOREACH (var IN list | body...)`: run each body update clause
    /// once per list element.
    ///
    /// The whole FOREACH tree — including **nested FOREACH bodies** — is recursively
    /// materialized, validated, and planned into one ordered list of physical plans
    /// **before any is executed** (`plan_foreach`). The plans preserve openCypher
    /// per-element source ordering: for each outer element, that element's body
    /// clauses (and the fully-expanded plans of any nested FOREACH) appear in source
    /// order before the next element's. Execution then runs the list in order.
    ///
    /// Rollback scope (deliberate, fail-loud): WritePath has no cross-statement
    /// transaction, so the guaranteed-atomic class is the **validate/plan failure
    /// class** — if any (element × clause), at any nesting depth, fails to validate
    /// or plan (unknown label, type error, malformed clause), the call returns the
    /// error with ZERO writes performed. An execution-time failure (a write error
    /// after earlier plans committed) is surfaced loudly but cannot be rolled back
    /// here; that would require a storage-level batch and is not claimed.
    async fn execute_foreach(
        &self,
        var: &str,
        list: &Expr,
        body: &[Statement],
        request: QueryRequest<'_>,
    ) -> Result<GraphResult> {
        let keyspace = request.keyspace;
        // Phase 1 — recursively plan the entire FOREACH tree. Any validation/plan
        // failure (at any depth) aborts here, before a single write.
        let planned = self.plan_foreach(var, list, body, request).await?;
        let element_count = planned.element_count;

        // Phase 2 — execute the pre-planned clauses in source order.
        let mut stats = QueryStats::default();
        for physical in planned.plans {
            let wp = self.owned_exec_ctx(keyspace).write_path;
            let (_columns, rows, clause_stats) = execute_streaming(
                physical,
                &wp,
                keyspace,
                &self.config,
                Some(self.schema.virtual_tables()),
                Some(&self.schema),
            )
            .await?;
            // A FOREACH body returns nothing: pull each clause to its end so
            // it is complete before the next one runs, and drop its rows.
            drain_discarding(rows).await?;
            stats.vertices_written += clause_stats.vertices_written;
            stats.vertices_deleted += clause_stats.vertices_deleted;
        }

        Ok(GraphResult {
            columns: vec!["status".to_string()],
            rows: vec![vec![Value::String(format!(
                "FOREACH applied to {element_count} element(s)"
            ))]],
            stats,
        })
    }

    /// Recursively materialize + validate + plan a FOREACH into an ordered list of
    /// physical plans, preserving per-element source ordering. Nested FOREACHs are
    /// expanded in place (their plans interleave at the point the nested clause
    /// appears, once per outer element). No execution happens here, so any failure
    /// leaves zero writes.
    async fn plan_foreach(
        &self,
        var: &str,
        list: &Expr,
        body: &[Statement],
        request: QueryRequest<'_>,
    ) -> Result<PlannedForeach> {
        let QueryRequest {
            keyspace,
            auth,
            bolt_indexes,
        } = request;
        let list_value = eval_expr(list, &HashMap::new())
            .map_err(|e| GraphError::Validation(format!("FOREACH list expression: {e}")))?;
        let elements = match list_value {
            Value::Array(items) => items,
            Value::Null => Vec::new(),
            other => {
                return Err(GraphError::Validation(format!(
                    "FOREACH expects a list, got {other}"
                )));
            }
        };

        let mut plans: Vec<PhysicalPlan> = Vec::new();
        for element in &elements {
            let replacement = value_to_expr(element)?;
            for stmt in body {
                let bound = subst_var_statement(stmt.clone(), var, &replacement);
                match bound {
                    Statement::Foreach {
                        var: inner_var,
                        list: inner_list,
                        body: inner_body,
                    } => {
                        // Expand the nested loop in place, preserving source order.
                        let nested = Box::pin(self.plan_foreach(
                            &inner_var,
                            &inner_list,
                            &inner_body,
                            request,
                        ))
                        .await?;
                        plans.extend(nested.plans);
                    }
                    leaf => {
                        self.ensure_write_tables(&leaf, keyspace, auth).await?;
                        if bolt_indexes {
                            self.ensure_bolt_columns(&leaf, keyspace, auth).await?;
                        }
                        if statement_requires_adjacency(&leaf) {
                            self.ensure_adjacency_ready(keyspace).await?;
                        }
                        let snap = self.schema.snapshot();
                        let logical = validate(&snap, auth, keyspace, leaf)?;
                        if bolt_indexes {
                            self.ensure_bolt_indexes(&logical).await?;
                        }
                        plans.push(plan(logical)?);
                    }
                }
            }
        }

        Ok(PlannedForeach {
            plans,
            element_count: elements.len(),
        })
    }

    /// Execute a correlated `CALL {}` subquery: run the `inner` subquery once per
    /// `outer` row, with each `imports` variable bound to that row, and unite the
    /// results.
    ///
    /// Semantics (openCypher CALL {} subquery):
    /// - **Returning** subquery: the inner statement projects rows. Each inner row
    ///   is paired with its driving outer row. The optional trailing `return_clause`
    ///   projects over the combined `outer ∪ inner` bindings; without one, the inner
    ///   rows are returned directly. Result rows are the UNION over all outer rows.
    /// - **Unit** subquery: the inner statement performs only updates (no RETURN).
    ///   It runs for its write side effects once per outer row and does not change
    ///   the outer cardinality; the outer rows pass through unchanged (or are
    ///   projected by the trailing RETURN if present).
    ///
    /// Correlation is by value substitution (the same machinery as FOREACH): each
    /// outer row's imported values are materialized into the inner statement before
    /// it is validated/planned/executed. Reads of imported node properties
    /// (`p.name`) resolve against the materialized node map.
    ///
    /// Fail-loud: a nested `CALL {}` inside the body is rejected at parse time;
    /// any inner validation/plan/exec error surfaces with the outer row's context.
    async fn execute_call_subquery(
        &self,
        outer: Statement,
        imports: &[String],
        inner: Statement,
        return_clause: Option<ReturnClause>,
        request: QueryRequest<'_>,
    ) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
        use futures::StreamExt as _;

        // 1. Run the outer query, projecting each imported variable as a column so
        //    we can bind it per row. The outer is the MATCH built by the parser with
        //    an empty RETURN; we replace it with `RETURN <imports...>`.
        //
        //    The outer match set is read COMPLETELY, into a spill-backed run,
        //    before the first inner execution: an inner write must not change
        //    the rows the outer MATCH is still producing (Halloween).
        let following_match = matches!(&outer,Statement::Match{return_clause,..} if !return_clause.items.is_empty())
            && matches!(&inner, Statement::Match { .. });
        let outer = project_imports(outer, imports)?;
        let (import_cols, outer_rows, _outer_stats) =
            self.execute_statement_streaming(outer, request).await?;
        let mut outer_rows = crate::executor::spill::spill_run(
            &import_cols,
            outer_rows,
            &self.config,
            "graph_call_outer",
        )
        .await?;

        let inner_returns = statement_is_returning(&inner);
        let mut out_columns: Option<Vec<String>> = None;
        let mut out_run: Option<RowRun> = None;
        // The trailing RETURN is a single projection over the whole united
        // stream, so DISTINCT / ORDER BY / LIMIT / aggregation apply once at
        // the end — never per outer row.
        let mut trailing = return_clause
            .as_ref()
            .map(|rc| TrailingReturn::new(rc, &self.config))
            .transpose()?;
        let mut stats = QueryStats::default();

        // 2. For each outer row, materialize imports into the inner subquery and run.
        while let Some(outer_row) = outer_rows.next().await {
            let import_bindings: HashMap<String, Value> =
                import_cols.iter().cloned().zip(outer_row?).collect();

            // Substitute every imported variable into the inner statement, then
            // constant-fold the now-closed expressions (e.g. `p.age + 1000` becomes
            // a literal once `p` is materialized) so update clauses that only accept
            // literal property values still see one.
            let mut bound_inner = inner.clone();
            for name in imports {
                if let Some(value) = import_bindings.get(name) {
                    if following_match {
                        bind_imported_vertex(
                            &self.schema.snapshot(),
                            request.keyspace,
                            &mut bound_inner,
                            value,
                        )?;
                        continue;
                    }
                    let replacement = value_to_expr(value)?;
                    bound_inner = subst_var_statement(bound_inner, name, &replacement);
                }
            }
            let bound_inner = fold_constants_statement(bound_inner)?;

            let (inner_columns, inner_rows, inner_stats) = self
                .execute_statement_streaming(bound_inner, request)
                .await?;
            stats.vertices_written += inner_stats.vertices_written;
            stats.vertices_deleted += inner_stats.vertices_deleted;
            stats.vertices_read += inner_stats.vertices_read;
            stats.edges_read += inner_stats.edges_read;
            stats.edges_deleted += inner_stats.edges_deleted;

            // 3. Combine per the subquery shape.
            match (trailing.as_mut(), inner_returns) {
                // Trailing RETURN over a returning inner: one combined
                // `outer ∪ inner` binding per inner row.
                (Some(trailing), true) => {
                    trailing
                        .feed_rows(&import_bindings, &inner_columns, inner_rows)
                        .await?;
                }
                // Trailing RETURN over a unit inner: the inner contributes no
                // columns, so the RETURN sees one binding per outer row.
                (Some(trailing), false) => {
                    drain_discarding(inner_rows).await?;
                    trailing.feed(&import_bindings)?;
                }
                // No trailing RETURN: unite the inner rows directly.
                (None, true) => {
                    set_or_check_columns(&mut out_columns, &inner_columns)?;
                    let run = match out_run.as_mut() {
                        Some(run) => run,
                        None => out_run.insert(RowRun::new(
                            &inner_columns,
                            &self.config,
                            "graph_call_rows",
                        )?),
                    };
                    run.drain(inner_rows).await?;
                }
                // Unit subquery with no trailing RETURN: nothing to project; the
                // writes already happened. (Outer cardinality is preserved but
                // yields no columns, matching a write-only statement's empty
                // result shape.)
                (None, false) => drain_discarding(inner_rows).await?,
            }
        }

        // 4. A trailing RETURN finishes its pipeline: grouped aggregation (if any
        //    aggregate item), then DISTINCT, ORDER BY, and LIMIT — matching
        //    openCypher RETURN semantics so these operators are never silently
        //    dropped (URS-QEC-X01).
        if let Some(trailing) = trailing {
            let (columns, rows) = trailing.finish(&self.config)?;
            return Ok((columns, rows, stats));
        }
        let rows = match out_run {
            Some(run) => run.finish()?,
            None => stream_from_rows(Vec::new()),
        };
        Ok((out_columns.unwrap_or_default(), rows, stats))
    }

    /// Explain a query: parse -> validate -> plan (return plan description).
    pub fn explain(&self, query: &str, keyspace: &str, auth: &AuthContext) -> Result<String> {
        let statement = parse_named(query)?;
        let snap = self.schema.snapshot();
        let logical = validate(&snap, auth, keyspace, statement)?;
        let physical = plan(logical)?;
        Ok(format_plan(&physical))
    }

    /// Execute a subscribe query. Returns the initial snapshot, subscription ID,
    /// poll interval, and delta flag. The HTTP layer manages the actual SSE stream.
    pub async fn execute_subscribe(
        &self,
        query: &str,
        keyspace: &str,
        auth: &AuthContext,
    ) -> Result<(
        (Vec<String>, RowStream<'static>, QueryStats),
        Duration,
        bool,
    )> {
        let statement = parse_named(query)?;

        // Verify this is actually a SUBSCRIBE statement.
        match &statement {
            Statement::Subscribe { .. } => {}
            Statement::Unsubscribe { .. } => {
                return Err(GraphError::Validation(
                    "use the unsubscribe endpoint for UNSUBSCRIBE queries".to_string(),
                ));
            }
            _ => {
                return Err(GraphError::Validation(
                    "expected a SUBSCRIBE statement".to_string(),
                ));
            }
        }

        let snap = self.schema.snapshot();
        let logical = validate(&snap, auth, keyspace, statement)?;
        let physical = plan(logical)?;

        // Extract interval and delta from the Subscribe plan.
        let (interval, delta) = match &physical {
            PhysicalPlan::Subscribe {
                interval, delta, ..
            } => (*interval, *delta),
            _ => unreachable!("SUBSCRIBE statement must produce Subscribe plan"),
        };

        // Start the initial snapshot; the caller pulls its rows.
        let snapshot = execute_streaming_owned(physical, self.owned_exec_ctx(keyspace)).await?;

        Ok((snapshot, interval, delta))
    }

    /// Get a reference to the subscription registry.
    pub fn subscription_registry(&self) -> &Arc<SubscriptionRegistry> {
        &self.subscription_registry
    }

    /// Clone the storage handle for bounded blocking adapters such as durable
    /// graph CDC. Callers must keep disk I/O off async executor threads.
    pub(crate) fn storage(&self) -> Arc<StorageEngine> {
        Arc::clone(&self.storage)
    }

    /// List vertex and edge tables with their labels in a keyspace.
    pub fn graph_schema(&self, keyspace: &str) -> Result<GraphSchema> {
        let snap = self.schema.snapshot();

        let mut vertices = Vec::new();
        let mut edges = Vec::new();

        for ((ks, _), meta) in &snap.tables {
            if ks != keyspace {
                continue;
            }
            let graph_type = meta.extensions.get("graph.type");
            let graph_label = meta.extensions.get("graph.label");

            if let (Some(gtype), Some(label)) = (graph_type, graph_label) {
                let properties: Vec<String> = meta
                    .columns
                    .keys()
                    .filter(|c| {
                        // Exclude partition key and clustering columns from "properties"
                        // list — those are structural, not user properties.
                        let col = &meta.columns[c.as_str()];
                        col.kind == ferrosa_schema::metadata::column::ColumnKind::Regular
                    })
                    .cloned()
                    .collect();

                let info = LabelInfo {
                    table: meta.name.clone(),
                    label: label.clone(),
                    properties,
                };

                match gtype.as_str() {
                    "vertex" => vertices.push(info),
                    "edge" => edges.push(info),
                    _ => {} // unknown graph.type — skip
                }
            }
        }

        Ok(GraphSchema { vertices, edges })
    }

    /// Cancel and abort reconciliation tasks (for graceful shutdown).
    pub fn shutdown(&mut self) {
        self.reconciliation_cancel.cancel();
        for handle in self.reconciliation_handles.drain(..) {
            handle.abort();
        }
    }
}

impl Drop for GraphEngine {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Convert a query parameter's JSON value into the expression the parameter
/// stands for.
///
/// Scalars become literals; a JSON array becomes a list expression and a JSON
/// object a map expression, so a structured parameter (e.g. the list of maps a
/// batch load passes to `UNWIND $rows AS row`) binds to exactly the expression
/// the equivalent inline literal would produce. Binding only scalars here is what
/// made `UNWIND $rows` fail while `UNWIND [{...}]` worked.
fn json_param_to_expr(name: &str, value: &Value) -> Result<Expr> {
    match value {
        Value::Null | Value::Bool(_) | Value::String(_) | Value::Number(_) => {
            json_param_to_literal(name, value).map(Expr::Literal)
        }
        Value::Array(items) => Ok(Expr::List(
            items
                .iter()
                .map(|item| json_param_to_expr(name, item))
                .collect::<Result<Vec<_>>>()?,
        )),
        Value::Object(map) => Ok(Expr::Map(
            map.iter()
                .map(|(key, item)| Ok((key.clone(), json_param_to_expr(name, item)?)))
                .collect::<Result<Vec<_>>>()?,
        )),
    }
}
/// Convert a scalar query parameter's JSON value into a literal. Callers holding
/// a possibly-structured value go through [`json_param_to_expr`].
fn json_param_to_literal(name: &str, value: &Value) -> Result<Literal> {
    match value {
        Value::Null => Ok(Literal::Null),
        Value::Bool(v) => Ok(Literal::Bool(*v)),
        Value::String(v) => Ok(Literal::String(v.clone())),
        Value::Number(v) => {
            if let Some(i) = v.as_i64() {
                Ok(Literal::Integer(i))
            } else if let Some(f) = v.as_f64() {
                Ok(Literal::Float(f))
            } else {
                Err(GraphError::Validation(format!(
                    "parameter ${name} number cannot be represented"
                )))
            }
        }
        Value::Array(_) | Value::Object(_) => Err(GraphError::Validation(format!(
            "parameter ${name} must be a scalar value"
        ))),
    }
}

fn bind_expr_params(expr: Expr, params: &HashMap<String, Value>) -> Result<Expr> {
    Ok(match expr {
        Expr::Parameter(name) => {
            let value = params.get(&name).ok_or_else(|| {
                GraphError::Validation(format!("missing required query parameter ${name}"))
            })?;
            json_param_to_expr(&name, value)?
        }
        Expr::Function { name, args } => Expr::Function {
            name,
            args: args
                .into_iter()
                .map(|arg| bind_expr_params(arg, params))
                .collect::<Result<Vec<_>>>()?,
        },
        Expr::Distinct(inner) => Expr::Distinct(Box::new(bind_expr_params(*inner, params)?)),
        Expr::Comparison { left, op, right } => Expr::Comparison {
            left: Box::new(bind_expr_params(*left, params)?),
            op,
            right: Box::new(bind_expr_params(*right, params)?),
        },
        Expr::In { value, list } => Expr::In {
            value: Box::new(bind_expr_params(*value, params)?),
            list: Box::new(bind_expr_params(*list, params)?),
        },
        Expr::Arithmetic { left, op, right } => Expr::Arithmetic {
            left: Box::new(bind_expr_params(*left, params)?),
            op,
            right: Box::new(bind_expr_params(*right, params)?),
        },
        Expr::And(left, right) => Expr::And(
            Box::new(bind_expr_params(*left, params)?),
            Box::new(bind_expr_params(*right, params)?),
        ),
        Expr::Or(left, right) => Expr::Or(
            Box::new(bind_expr_params(*left, params)?),
            Box::new(bind_expr_params(*right, params)?),
        ),
        Expr::Not(inner) => Expr::Not(Box::new(bind_expr_params(*inner, params)?)),
        Expr::PatternPredicate {
            start_var,
            hops,
            negated,
        } => Expr::PatternPredicate {
            start_var,
            hops: hops
                .into_iter()
                .map(|hop| {
                    Ok(crate::parser::PatternPredicateHop {
                        target_var: hop.target_var,
                        rel_type: hop.rel_type,
                        direction: hop.direction,
                        target_label: hop.target_label,
                        target_props: bind_prop_map_params(hop.target_props, params)?,
                    })
                })
                .collect::<std::result::Result<Vec<_>, GraphError>>()?,
            negated,
        },
        Expr::IsNull(inner) => Expr::IsNull(Box::new(bind_expr_params(*inner, params)?)),
        Expr::IsNotNull(inner) => Expr::IsNotNull(Box::new(bind_expr_params(*inner, params)?)),
        Expr::List(items) => Expr::List(
            items
                .into_iter()
                .map(|item| bind_expr_params(item, params))
                .collect::<Result<Vec<_>>>()?,
        ),
        Expr::ListPredicate {
            kind,
            var,
            list,
            predicate,
        } => Expr::ListPredicate {
            kind,
            var,
            list: Box::new(bind_expr_params(*list, params)?),
            predicate: Box::new(bind_expr_params(*predicate, params)?),
        },
        Expr::Map(props) => Expr::Map(bind_prop_map_params(props, params)?),
        Expr::Index { target, index } => Expr::Index {
            target: Box::new(bind_expr_params(*target, params)?),
            index: Box::new(bind_expr_params(*index, params)?),
        },
        Expr::Slice { target, start, end } => Expr::Slice {
            target: Box::new(bind_expr_params(*target, params)?),
            start: start
                .map(|expr| bind_expr_params(*expr, params).map(Box::new))
                .transpose()?,
            end: end
                .map(|expr| bind_expr_params(*expr, params).map(Box::new))
                .transpose()?,
        },
        other => other,
    })
}

fn bind_prop_map_params(
    props: Vec<(String, Expr)>,
    params: &HashMap<String, Value>,
) -> Result<Vec<(String, Expr)>> {
    props
        .into_iter()
        .map(|(name, expr)| Ok((name, bind_expr_params(expr, params)?)))
        .collect()
}

fn bind_pattern_params(pattern: Pattern, params: &HashMap<String, Value>) -> Result<Pattern> {
    Ok(match pattern {
        Pattern::Node { var, label, props } => Pattern::Node {
            var,
            label,
            props: bind_prop_map_params(props, params)?,
        },
        Pattern::Rel {
            var,
            rel_type,
            direction,
            props,
            length_range,
        } => Pattern::Rel {
            var,
            rel_type,
            direction,
            props: bind_prop_map_params(props, params)?,
            length_range,
        },
        Pattern::Path(elements) => Pattern::Path(
            elements
                .into_iter()
                .map(|p| bind_pattern_params(p, params))
                .collect::<Result<Vec<_>>>()?,
        ),
    })
}

fn bind_patterns_params(
    patterns: Vec<Pattern>,
    params: &HashMap<String, Value>,
) -> Result<Vec<Pattern>> {
    patterns
        .into_iter()
        .map(|pattern| bind_pattern_params(pattern, params))
        .collect()
}

fn bind_return_clause_params(
    clause: ReturnClause,
    params: &HashMap<String, Value>,
) -> Result<ReturnClause> {
    Ok(ReturnClause {
        distinct: clause.distinct,
        items: clause
            .items
            .into_iter()
            .map(|item| {
                Ok(crate::parser::ReturnItem {
                    expr: bind_expr_params(item.expr, params)?,
                    alias: item.alias,
                })
            })
            .collect::<Result<Vec<_>>>()?,
        order_by: clause
            .order_by
            .into_iter()
            .map(|item| {
                Ok(crate::parser::OrderItem {
                    expr: bind_expr_params(item.expr, params)?,
                    direction: item.direction,
                })
            })
            .collect::<Result<Vec<_>>>()?,
        skip: clause.skip,
        limit: clause.limit,
    })
}

fn bind_assignments_params(
    assignments: Vec<Assignment>,
    params: &HashMap<String, Value>,
) -> Result<Vec<Assignment>> {
    assignments
        .into_iter()
        .map(|assignment| {
            Ok(Assignment {
                on_create: assignment.on_create,
                var: assignment.var,
                property: assignment.property,
                value: bind_expr_params(assignment.value, params)?,
            })
        })
        .collect()
}

/// Parse `query` and give its anonymous labelled nodes internal variables, so
/// every later stage resolves them like the named form (t_4fdfeb33, t_4620c815).
fn parse_named(query: &str) -> Result<Statement> {
    Ok(crate::planner::anonymous::name_anonymous_nodes(parse(
        query,
    )?))
}

fn bind_statement_params(
    statement: Statement,
    params: &HashMap<String, Value>,
) -> Result<Statement> {
    Ok(match statement {
        Statement::Match {
            pattern,
            where_clause,
            return_clause,
        } => Statement::Match {
            pattern: bind_patterns_params(pattern, params)?,
            where_clause: where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            return_clause: bind_return_clause_params(return_clause, params)?,
        },
        Statement::Union { arms, all } => Statement::Union {
            arms: arms
                .into_iter()
                .map(|arm| bind_statement_params(arm, params))
                .collect::<Result<Vec<_>>>()?,
            all,
        },
        Statement::Unwind {
            expr,
            var,
            with_pipeline,
            write,
            return_clause,
        } => Statement::Unwind {
            expr: bind_expr_params(expr, params)?,
            var,
            with_pipeline: with_pipeline
                .map(|pipeline| {
                    Ok::<WithPipeline, GraphError>(WithPipeline {
                        clause: bind_return_clause_params(pipeline.clause, params)?,
                        where_clause: pipeline
                            .where_clause
                            .map(|expr| bind_expr_params(expr, params))
                            .transpose()?,
                    })
                })
                .transpose()?,
            write: write
                .map(|inner| bind_statement_params(*inner, params).map(Box::new))
                .transpose()?,
            return_clause: bind_return_clause_params(return_clause, params)?,
        },
        Statement::Return { return_clause } => Statement::Return {
            return_clause: bind_return_clause_params(return_clause, params)?,
        },
        Statement::MatchWith {
            pattern,
            where_clause,
            with_pipeline,
            return_clause,
        } => Statement::MatchWith {
            pattern: bind_patterns_params(pattern, params)?,
            where_clause: where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            with_pipeline: WithPipeline {
                clause: bind_return_clause_params(with_pipeline.clause, params)?,
                where_clause: with_pipeline
                    .where_clause
                    .map(|expr| bind_expr_params(expr, params))
                    .transpose()?,
            },
            return_clause: bind_return_clause_params(return_clause, params)?,
        },
        Statement::MatchWithOptional {
            pattern,
            where_clause,
            optional_pattern,
            optional_where_clause,
            return_clause,
        } => Statement::MatchWithOptional {
            pattern: bind_patterns_params(pattern, params)?,
            where_clause: where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            optional_pattern: bind_patterns_params(optional_pattern, params)?,
            optional_where_clause: optional_where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            return_clause: bind_return_clause_params(return_clause, params)?,
        },
        Statement::Create {
            patterns,
            return_clause,
        } => Statement::Create {
            patterns: bind_patterns_params(patterns, params)?,
            return_clause: return_clause
                .map(|clause| bind_return_clause_params(clause, params))
                .transpose()?,
        },
        Statement::Set {
            pattern,
            where_clause,
            assignments,
            return_clause,
        } => Statement::Set {
            pattern: bind_patterns_params(pattern, params)?,
            where_clause: where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            assignments: bind_assignments_params(assignments, params)?,
            return_clause: return_clause
                .map(|clause| bind_return_clause_params(clause, params))
                .transpose()?,
        },
        Statement::Remove {
            return_clause,
            pattern,
            where_clause,
            items,
        } => Statement::Remove {
            return_clause: return_clause
                .map(|clause| bind_return_clause_params(clause, params))
                .transpose()?,
            pattern: bind_patterns_params(pattern, params)?,
            where_clause: where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            // REMOVE items carry only variable/property/label identifiers, no
            // parameterizable expressions, so they pass through unchanged.
            items,
        },
        Statement::Delete {
            return_clause,
            pattern,
            where_clause,
            detach,
            variables,
        } => Statement::Delete {
            return_clause: return_clause
                .map(|clause| bind_return_clause_params(clause, params))
                .transpose()?,
            pattern: bind_patterns_params(pattern, params)?,
            where_clause: where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            detach,
            variables,
        },
        Statement::Subscribe {
            inner,
            interval,
            delta,
        } => Statement::Subscribe {
            inner: Box::new(bind_statement_params(*inner, params)?),
            interval,
            delta,
        },
        Statement::Merge {
            patterns,
            set_clause,
            return_clause,
        } => Statement::Merge {
            patterns: bind_patterns_params(patterns, params)?,
            set_clause: bind_assignments_params(set_clause, params)?,
            return_clause: return_clause
                .map(|clause| bind_return_clause_params(clause, params))
                .transpose()?,
        },
        Statement::MatchCreate {
            return_clause,
            pattern,
            where_clause,
            create,
        } => Statement::MatchCreate {
            return_clause: return_clause
                .map(|clause| bind_return_clause_params(clause, params))
                .transpose()?,
            pattern: bind_patterns_params(pattern, params)?,
            where_clause: where_clause
                .map(|expr| bind_expr_params(expr, params))
                .transpose()?,
            create: bind_patterns_params(create, params)?,
        },
        Statement::Unsubscribe { stream_id } => Statement::Unsubscribe { stream_id },
        Statement::Foreach { var, list, body } => Statement::Foreach {
            var,
            list: bind_expr_params(list, params)?,
            body: body
                .into_iter()
                .map(|stmt| bind_statement_params(stmt, params))
                .collect::<Result<Vec<_>>>()?,
        },
        Statement::WithChain {
            source,
            stages,
            return_clause,
        } => Statement::WithChain {
            source: Box::new(bind_statement_params(*source, params)?),
            stages: stages
                .into_iter()
                .map(|s| {
                    Ok(WithPipeline {
                        clause: bind_return_clause_params(s.clause, params)?,
                        where_clause: s
                            .where_clause
                            .map(|e| bind_expr_params(e, params))
                            .transpose()?,
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            return_clause: bind_return_clause_params(return_clause, params)?,
        },
        Statement::CallSubquery {
            outer,
            imports,
            inner,
            return_clause,
        } => Statement::CallSubquery {
            outer: Box::new(bind_statement_params(*outer, params)?),
            imports,
            inner: Box::new(bind_statement_params(*inner, params)?),
            return_clause: return_clause
                .map(|clause| bind_return_clause_params(clause, params))
                .transpose()?,
        },
    })
}

/// Rebind using the complete physical identity, including composite keys.
/// An arbitrary user-facing property named id is not sufficient.
fn bind_imported_vertex(
    snapshot: &ferrosa_schema::SchemaSnapshot,
    ks: &str,
    stmt: &mut Statement,
    value: &Value,
) -> Result<()> {
    let invalid =
        || GraphError::Validation("WITH requires a vertex with its complete primary key".into());
    let Statement::Match { pattern, .. } = stmt else {
        return Err(invalid());
    };
    let [Pattern::Path(parts)] = pattern.as_mut_slice() else {
        return Err(invalid());
    };
    bind_vertex_key(snapshot, ks, parts.first_mut().ok_or_else(invalid)?, value)
}

fn bind_vertex_key(
    snapshot: &ferrosa_schema::SchemaSnapshot,
    ks: &str,
    node: &mut Pattern,
    value: &Value,
) -> Result<()> {
    let invalid = || GraphError::Validation("expected a vertex with complete primary key".into());
    let Pattern::Node { label, props, .. } = node else {
        return Err(invalid());
    };
    let full = value
        .get("__ferrosa_labels")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?
        .iter()
        .map(Value::as_str)
        .collect::<Option<Vec<_>>>()
        .ok_or_else(invalid)?
        .join(":");
    let meta = snapshot
        .tables
        .values()
        .find(|m| {
            m.keyspace == ks
                && m.extensions.get("graph.label") == Some(&full)
                && m.extensions
                    .get("graph.type")
                    .is_some_and(|t| t == "vertex")
        })
        .ok_or_else(invalid)?;
    for key in meta
        .partition_key
        .iter()
        .chain(meta.clustering_key.iter().map(|(k, _)| k))
    {
        props.push((
            key.clone(),
            value_to_expr(value.get(key).ok_or_else(invalid)?)?,
        ));
    }
    *label = Some(full);
    Ok(())
}

/// Rewrite the `outer` driving statement of a CALL {} subquery so it projects each
/// imported variable as a column (`RETURN p, q, ...`). The parser builds the outer
/// as a `MATCH` with an empty RETURN; here we fill in the projection so the engine
/// can read one binding per imported variable per row.
///
/// Only a plain `MATCH` outer is supported as the CALL {} driver. Anything else
/// fails loud rather than silently dropping the correlation.
fn project_imports(outer: Statement, imports: &[String]) -> Result<Statement> {
    match outer {
        Statement::Match {
            ref return_clause, ..
        } if !return_clause.items.is_empty() => Ok(outer),
        Statement::Match {
            pattern,
            where_clause,
            ..
        } => Ok(Statement::Match {
            pattern,
            where_clause,
            return_clause: ReturnClause {
                distinct: false,
                items: imports
                    .iter()
                    .map(|name| ReturnItem {
                        expr: Expr::Var(name.clone()),
                        alias: Some(name.clone()),
                    })
                    .collect(),
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        }),
        other => Err(GraphError::Validation(format!(
            "CALL {{}} subquery driver must be a MATCH, got {other:?}"
        ))),
    }
}

/// Whether a statement projects rows (has a RETURN). Returning statements feed the
/// CALL {} union; non-returning (unit) statements run only for write side effects.
fn statement_is_returning(stmt: &Statement) -> bool {
    match stmt {
        Statement::Match { .. }
        | Statement::MatchWith { .. }
        | Statement::MatchWithOptional { .. }
        | Statement::Unwind { .. }
        | Statement::Return { .. }
        | Statement::WithChain { .. }
        | Statement::Union { .. } => true,
        Statement::Create { return_clause, .. } => return_clause.is_some(),
        Statement::Merge { return_clause, .. } => return_clause.is_some(),
        Statement::Set { return_clause, .. } => return_clause.is_some(),
        Statement::CallSubquery { return_clause, .. } => return_clause.is_some(),
        Statement::Remove { return_clause, .. }
        | Statement::Delete { return_clause, .. }
        | Statement::MatchCreate { return_clause, .. } => return_clause.is_some(),
        Statement::Foreach { .. } | Statement::Subscribe { .. } | Statement::Unsubscribe { .. } => {
            false
        }
    }
}

/// Whether an expression contains an aggregate function call anywhere in its tree.
/// Used to decide whether the trailing CALL {} RETURN groups+aggregates over the
/// united rows or projects them one-to-one.
fn expr_contains_aggregate(expr: &Expr) -> bool {
    match expr {
        Expr::Function { name, args } => {
            is_aggregate_function(name) || args.iter().any(expr_contains_aggregate)
        }
        Expr::Distinct(inner) | Expr::Not(inner) | Expr::IsNull(inner) | Expr::IsNotNull(inner) => {
            expr_contains_aggregate(inner)
        }
        Expr::Comparison { left, right, .. }
        | Expr::Arithmetic { left, right, .. }
        | Expr::And(left, right)
        | Expr::Or(left, right) => expr_contains_aggregate(left) || expr_contains_aggregate(right),
        Expr::In { value, list } => expr_contains_aggregate(value) || expr_contains_aggregate(list),
        Expr::List(items) => items.iter().any(expr_contains_aggregate),
        Expr::Index { target, index } => {
            expr_contains_aggregate(target) || expr_contains_aggregate(index)
        }
        Expr::Slice { target, start, end } => {
            expr_contains_aggregate(target)
                || start.as_deref().is_some_and(expr_contains_aggregate)
                || end.as_deref().is_some_and(expr_contains_aggregate)
        }
        _ => false,
    }
}

/// The trailing `RETURN` of a CALL {} subquery, accumulated incrementally over
/// the united `outer ∪ inner` bindings, applying the complete openCypher RETURN
/// pipeline:
///
/// 1. If any RETURN item contains an aggregate (`count`/`sum`/`avg`/`min`/`max`/
///    `collect`), group by the *non-aggregate* items and aggregate per group,
///    one accumulator per (group, aggregate item). Otherwise project one row per
///    binding as it arrives.
/// 2. DISTINCT (dedup whole rows), ORDER BY (`sort_rows` semantics) and LIMIT,
///    on the spill-backed result stream.
///
/// None of these are silently dropped — a trailing DISTINCT/ORDER BY/LIMIT/aggregate
/// is honored or fails loud, satisfying URS-QEC-X01.
///
/// # Memory
///
/// No binding is retained. A row-per-binding RETURN projects each binding as it
/// is fed and hands the row to a spill-backed [`RowAcc`]; an aggregating RETURN
/// keeps one accumulator per group (bounded by `max_groups`, and `collect()` by
/// `max_collect_size`, exactly as before).
enum TrailingReturn<'r> {
    Rows {
        rc: &'r ReturnClause,
        acc: RowAcc,
    },
    Aggregate {
        rc: &'r ReturnClause,
        groups: TrailingGroups,
    },
}

/// Per-group aggregation state for an aggregating trailing RETURN.
struct TrailingGroups {
    item_is_aggregate: Vec<bool>,
    has_group_keys: bool,
    /// Serialized grouping key -> index into `groups` (first-seen order).
    index: HashMap<String, usize>,
    groups: Vec<TrailingGroup>,
    max_groups: usize,
    max_collect_size: usize,
}

struct TrailingGroup {
    key_vals: Vec<Value>,
    /// One slot per RETURN item; `None` for a grouping-key item.
    slots: Vec<Option<AggregateSlot>>,
}

/// One aggregate item's running state within one group.
struct AggregateSlot {
    arg: Option<Expr>,
    count_star: bool,
    /// `Some` for a `DISTINCT` argument: the argument values already counted.
    seen: Option<HashSet<String>>,
    acc: Box<dyn Accumulator>,
}

/// head(collect(x)) only needs the first non-null input of each group.
#[derive(Default)]
struct FirstValue(Value);
impl Accumulator for FirstValue {
    fn accumulate(&mut self, value: &Value) {
        if self.0.is_null() && !value.is_null() {
            self.0 = value.clone();
        }
    }
    fn finish(&self) -> Value {
        self.0.clone()
    }
    fn name(&self) -> &str {
        "head(collect)"
    }
}

impl AggregateSlot {
    /// Validate a RETURN aggregate expression and start its accumulator.
    ///
    /// Supports a bare aggregate call (`count(*)`, `sum(x)`, `collect(x)`),
    /// including a `DISTINCT` argument (`count(DISTINCT n.age)`). A
    /// non-aggregate expression nested around an aggregate (e.g. `count(*) + 1`)
    /// is rejected fail-loud rather than silently mis-evaluated.
    fn new(expr: &Expr, max_collect_size: usize) -> Result<Self> {
        let unsupported = || {
            GraphError::Validation(format!(
                "unsupported aggregate expression in CALL {{}} trailing RETURN: {expr:?} \
                 (only a bare aggregate call such as count(*) is supported)"
            ))
        };
        let Expr::Function { name, args } = expr else {
            return Err(unsupported());
        };
        if name.eq_ignore_ascii_case("head") {
            if let [Expr::Function { name, args }] = args.as_slice() {
                if let [arg] = args.as_slice() {
                    if name.eq_ignore_ascii_case("collect")
                        && !matches!(arg, Expr::Distinct(_))
                        && !expr_contains_aggregate(arg)
                    {
                        return Ok(Self {
                            arg: Some(arg.clone()),
                            count_star: false,
                            seen: None,
                            acc: Box::new(FirstValue::default()),
                        });
                    }
                }
            }
        }
        if !is_aggregate_function(name) {
            return Err(unsupported());
        }
        let (arg, distinct): (Option<&Expr>, bool) = match args.as_slice() {
            [] => (None, false),
            [Expr::Distinct(inner)] => (Some(inner.as_ref()), true),
            [single] => (Some(single), false),
            _ => {
                return Err(GraphError::Validation(format!(
                    "aggregate {name}() in CALL {{}} trailing RETURN takes a single argument"
                )))
            }
        };
        let count_star =
            name.eq_ignore_ascii_case("count") && matches!(arg, Some(Expr::Var(v)) if v == "*");
        Ok(Self {
            arg: arg.cloned(),
            count_star,
            seen: if distinct { Some(HashSet::new()) } else { None },
            acc: create_accumulator(name, count_star, max_collect_size)?,
        })
    }

    fn accumulate(&mut self, binding: &HashMap<String, Value>) -> Result<()> {
        let value = match &self.arg {
            // count(*) counts every row regardless of the argument value.
            _ if self.count_star => Value::from(1),
            Some(e) => eval_expr(e, binding)?,
            None => Value::Null,
        };
        if let Some(seen) = &mut self.seen {
            if !seen.insert(serde_json::to_string(&value).unwrap_or_default()) {
                return Ok(());
            }
        }
        self.acc.accumulate(&value);
        Ok(())
    }
}

impl TrailingGroups {
    fn new(rc: &ReturnClause, config: &GraphEngineConfig) -> Self {
        let mut item_is_aggregate = Vec::with_capacity(rc.items.len());
        let mut has_group_keys = false;
        for item in &rc.items {
            let is_aggregate = expr_contains_aggregate(&item.expr);
            has_group_keys |= !is_aggregate;
            item_is_aggregate.push(is_aggregate);
        }
        Self {
            has_group_keys,
            item_is_aggregate,
            index: HashMap::new(),
            groups: Vec::new(),
            max_groups: config.max_groups,
            max_collect_size: config.max_collect_size,
        }
    }

    fn new_group(&self, rc: &ReturnClause, key_vals: Vec<Value>) -> Result<TrailingGroup> {
        let mut slots = Vec::with_capacity(rc.items.len());
        for (item, is_agg) in rc.items.iter().zip(&self.item_is_aggregate) {
            let slot = if *is_agg {
                Some(AggregateSlot::new(&item.expr, self.max_collect_size)?)
            } else {
                None
            };
            slots.push(slot);
        }
        Ok(TrailingGroup { key_vals, slots })
    }

    fn feed(&mut self, rc: &ReturnClause, binding: &HashMap<String, Value>) -> Result<()> {
        // The grouping key is the tuple of evaluated non-aggregate items.
        let mut key_vals = Vec::new();
        for (item, is_agg) in rc.items.iter().zip(&self.item_is_aggregate) {
            if !*is_agg {
                key_vals.push(eval_expr(&item.expr, binding)?);
            }
        }
        let key_str = serde_json::to_string(&key_vals).unwrap_or_default();
        let at = match self.index.get(&key_str) {
            Some(at) => *at,
            None => {
                if self.groups.len() >= self.max_groups {
                    return Err(GraphError::ResourceLimit(format!(
                        "CALL {{}} trailing aggregation group count limit exceeded: {} (limit: {})",
                        self.groups.len() + 1,
                        self.max_groups
                    )));
                }
                let group = self.new_group(rc, key_vals)?;
                self.groups.push(group);
                self.index.insert(key_str, self.groups.len() - 1);
                self.groups.len() - 1
            }
        };
        for slot in self.groups[at].slots.iter_mut() {
            let Some(slot) = slot else { continue };
            slot.accumulate(binding)?;
        }
        Ok(())
    }

    /// One row per group, in first-seen key order.
    fn finish(mut self, rc: &ReturnClause) -> Result<Vec<Vec<Value>>> {
        // No rows and no grouping keys: still emit a single implicit group so
        // bare aggregates (e.g. count(*)) return their zero value rather than
        // no rows.
        if self.groups.is_empty() && !self.has_group_keys {
            let implicit = self.new_group(rc, Vec::new())?;
            self.groups = vec![implicit];
        }
        let mut rows = Vec::with_capacity(self.groups.len());
        for group in self.groups {
            let mut keys = group.key_vals.into_iter();
            let mut row = Vec::with_capacity(group.slots.len());
            for slot in group.slots {
                row.push(match slot {
                    Some(slot) => slot.acc.finish(),
                    None => keys.next().unwrap_or(Value::Null),
                });
            }
            rows.push(row);
        }
        Ok(rows)
    }
}

impl<'r> TrailingReturn<'r> {
    fn new(rc: &'r ReturnClause, config: &GraphEngineConfig) -> Result<Self> {
        if return_has_aggregate(rc) {
            return Ok(Self::Aggregate {
                rc,
                groups: TrailingGroups::new(rc, config),
            });
        }
        Ok(Self::Rows {
            rc,
            acc: trailing_acc(rc, config)?,
        })
    }

    /// Fold one combined `outer ∪ inner` binding into the RETURN.
    fn feed(&mut self, binding: &HashMap<String, Value>) -> Result<()> {
        match self {
            Self::Rows { rc, acc } => {
                let mut row = Vec::with_capacity(rc.items.len());
                for item in &rc.items {
                    row.push(eval_expr(&item.expr, binding)?);
                }
                acc.push(row, binding)
            }
            Self::Aggregate { rc, groups } => groups.feed(rc, binding),
        }
    }

    /// Feed one combined binding per inner row: the outer row's imports
    /// overlaid with the inner row's columns.
    async fn feed_rows(
        &mut self,
        imports: &HashMap<String, Value>,
        inner_columns: &[String],
        inner_rows: RowStream<'_>,
    ) -> Result<()> {
        use futures::TryStreamExt as _;
        inner_rows
            .try_for_each(|row| {
                let mut combined = imports.clone();
                combined.extend(inner_columns.iter().cloned().zip(row));
                futures::future::ready(self.feed(&combined))
            })
            .await
    }

    /// The RETURN's columns and its rows, after DISTINCT, ORDER BY and LIMIT.
    fn finish(self, config: &GraphEngineConfig) -> Result<(Vec<String>, RowStream<'static>)> {
        let (rc, acc) = match self {
            Self::Rows { rc, acc } => (rc, acc),
            Self::Aggregate { rc, groups } => {
                let mut acc = trailing_acc(rc, config)?;
                let no_bindings = HashMap::new();
                for row in groups.finish(rc)? {
                    acc.push(row, &no_bindings)?;
                }
                (rc, acc)
            }
        };
        Ok((build_columns(rc), acc.into_stream(rc)?))
    }
}

/// Whether any RETURN item contains an aggregate: such a RETURN groups and
/// aggregates instead of projecting one row per binding.
fn return_has_aggregate(rc: &ReturnClause) -> bool {
    for item in &rc.items {
        if expr_contains_aggregate(&item.expr) {
            return true;
        }
    }
    false
}

/// The spill-backed accumulator a trailing RETURN's rows go into, with the
/// `sort_rows` (projected-column) ORDER BY semantics the in-memory tail used.
fn trailing_acc(rc: &ReturnClause, config: &GraphEngineConfig) -> Result<RowAcc> {
    RowAcc::new(
        &build_columns(rc),
        rc,
        config,
        "graph_call_return",
        OrderSemantics::ProjectedColumns,
    )
}

/// Test bridge: run a trailing RETURN over an in-memory list of bindings.
#[cfg(test)]
fn project_trailing_return(
    rc: &ReturnClause,
    bindings: &[HashMap<String, Value>],
    config: &GraphEngineConfig,
) -> Result<(Vec<String>, Vec<Vec<Value>>)> {
    let mut trailing = TrailingReturn::new(rc, config)?;
    for binding in bindings {
        trailing.feed(binding)?;
    }
    let (columns, rows) = trailing.finish(config)?;
    let rows = futures::executor::block_on(crate::executor::stream::collect_rows(rows))?;
    Ok((columns, rows))
}

/// Pull a stream to its end, discarding its rows (a unit statement's status
/// row, or an orchestrated write whose rows the caller does not return). The
/// first error is returned.
async fn drain_discarding(rows: RowStream<'_>) -> Result<()> {
    use futures::TryStreamExt as _;
    rows.try_for_each(|_| futures::future::ready(Ok(()))).await
}

/// Set the output columns on first use, or verify subsequent unions agree. Mirrors
/// the UNION arm-shape check: differing column shapes across outer rows is a hard
/// error, not a silent last-write-wins.
fn set_or_check_columns(slot: &mut Option<Vec<String>>, cols: &[String]) -> Result<()> {
    match slot {
        Some(existing) if existing.as_slice() != cols => Err(GraphError::Validation(
            "CALL {} subquery produced inconsistent column shapes across rows".to_string(),
        )),
        Some(_) => Ok(()),
        None => {
            *slot = Some(cols.to_vec());
            Ok(())
        }
    }
}

/// Convert a runtime JSON value into the equivalent literal `Expr`.
///
/// Used to materialize a FOREACH loop element into the body's expressions:
/// scalars become `Literal`s, arrays become `Expr::List`, and objects become
/// `Expr::Map`, so nested structures (e.g. `FOREACH (m IN [{name:'a'}] | ...)`)
/// substitute correctly.
/// Fully-expanded plan for a FOREACH subtree: physical plans in per-element
/// source order, plus the outer element count for the status row.
struct PlannedForeach {
    plans: Vec<PhysicalPlan>,
    element_count: usize,
}

fn value_to_expr(value: &Value) -> Result<Expr> {
    Ok(match value {
        Value::Null => Expr::Literal(Literal::Null),
        Value::Bool(b) => Expr::Literal(Literal::Bool(*b)),
        Value::String(s) => Expr::Literal(Literal::String(s.clone())),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Expr::Literal(Literal::Integer(i))
            } else if let Some(f) = n.as_f64() {
                Expr::Literal(Literal::Float(f))
            } else {
                return Err(GraphError::Validation(
                    "number cannot be represented".to_string(),
                ));
            }
        }
        Value::Array(items) => Expr::List(
            items
                .iter()
                .map(value_to_expr)
                .collect::<Result<Vec<_>>>()?,
        ),
        Value::Object(map) => Expr::Map(
            map.iter()
                .map(|(k, v)| Ok((k.clone(), value_to_expr(v)?)))
                .collect::<Result<Vec<_>>>()?,
        ),
    })
}

/// Substitute every reference to FOREACH loop variable `var` in `expr` with
/// `replacement` (the materialized current element). A nested FOREACH/comprehension
/// that rebinds the same name shadows the outer binding, so substitution stops at
/// the shadowing scope.
pub(crate) fn subst_var_expr(expr: Expr, var: &str, replacement: &Expr) -> Expr {
    let recur = |e: Expr| subst_var_expr(e, var, replacement);
    let boxed = |e: Box<Expr>| Box::new(subst_var_expr(*e, var, replacement));
    match expr {
        Expr::Var(name) if name == var => replacement.clone(),
        // Property access on the substituted variable: when `replacement` is the
        // materialized node/map (the common case for an imported CALL {} variable),
        // resolve `var.name` to the map's `name` entry. This lets a correlated
        // subquery read properties off an imported node (`WITH p ... p.name`).
        // A missing key resolves to NULL (openCypher property-of-missing-key).
        Expr::Property { var: pvar, name } if pvar == var => {
            if let Expr::Map(entries) = replacement {
                entries
                    .iter()
                    .find(|(k, _)| k == &name)
                    .map(|(_, v)| v.clone())
                    .unwrap_or(Expr::Literal(Literal::Null))
            } else {
                Expr::Property { var: pvar, name }
            }
        }
        Expr::Function { name, args } => Expr::Function {
            name,
            args: args.into_iter().map(recur).collect(),
        },
        Expr::Distinct(inner) => Expr::Distinct(boxed(inner)),
        Expr::Comparison { left, op, right } => Expr::Comparison {
            left: boxed(left),
            op,
            right: boxed(right),
        },
        Expr::In { value, list } => Expr::In {
            value: boxed(value),
            list: boxed(list),
        },
        Expr::Arithmetic { left, op, right } => Expr::Arithmetic {
            left: boxed(left),
            op,
            right: boxed(right),
        },
        Expr::And(l, r) => Expr::And(boxed(l), boxed(r)),
        Expr::Or(l, r) => Expr::Or(boxed(l), boxed(r)),
        Expr::Not(inner) => Expr::Not(boxed(inner)),
        Expr::List(items) => Expr::List(items.into_iter().map(recur).collect()),
        Expr::ListPredicate {
            kind,
            var: inner_var,
            list,
            predicate,
        } => {
            let list = boxed(list);
            // Inner var shadows the loop var inside the predicate.
            let predicate = if inner_var == var {
                predicate
            } else {
                boxed(predicate)
            };
            Expr::ListPredicate {
                kind,
                var: inner_var,
                list,
                predicate,
            }
        }
        Expr::ListComprehension {
            var: inner_var,
            list,
            filter,
            projection,
        } => {
            let list = boxed(list);
            let shadowed = inner_var == var;
            let map_inner = |b: Box<Expr>| {
                if shadowed {
                    b
                } else {
                    Box::new(subst_var_expr(*b, var, replacement))
                }
            };
            Expr::ListComprehension {
                var: inner_var,
                list,
                filter: filter.map(map_inner),
                projection: projection.map(map_inner),
            }
        }
        Expr::Map(props) => Expr::Map(
            props
                .into_iter()
                .map(|(k, v)| (k, subst_var_expr(v, var, replacement)))
                .collect(),
        ),
        Expr::Index { target, index } => Expr::Index {
            target: boxed(target),
            index: boxed(index),
        },
        Expr::Slice { target, start, end } => Expr::Slice {
            target: boxed(target),
            start: start.map(boxed),
            end: end.map(boxed),
        },
        Expr::IsNull(inner) => Expr::IsNull(boxed(inner)),
        Expr::IsNotNull(inner) => Expr::IsNotNull(boxed(inner)),
        other => other,
    }
}

/// Substitute the loop variable in a property map (pattern props / map literals).
fn subst_var_prop_map(
    props: Vec<(String, Expr)>,
    var: &str,
    replacement: &Expr,
) -> Vec<(String, Expr)> {
    props
        .into_iter()
        .map(|(k, v)| (k, subst_var_expr(v, var, replacement)))
        .collect()
}

/// Substitute the loop variable inside a pattern's property values.
fn subst_var_pattern(pattern: Pattern, var: &str, replacement: &Expr) -> Pattern {
    match pattern {
        Pattern::Node {
            var: node_var,
            label,
            props,
        } => Pattern::Node {
            var: node_var,
            label,
            props: subst_var_prop_map(props, var, replacement),
        },
        Pattern::Rel {
            var: rel_var,
            rel_type,
            direction,
            props,
            length_range,
        } => Pattern::Rel {
            var: rel_var,
            rel_type,
            direction,
            props: subst_var_prop_map(props, var, replacement),
            length_range,
        },
        Pattern::Path(elements) => Pattern::Path(
            elements
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
        ),
    }
}

/// Substitute the FOREACH loop variable `var` throughout a body update statement,
/// materializing the current element as `replacement`. Only update clauses appear
/// in a FOREACH body; non-update statements are returned unchanged (they are
/// rejected at parse time, so this is purely defensive).
fn subst_var_statement(stmt: Statement, var: &str, replacement: &Expr) -> Statement {
    match stmt {
        Statement::MatchCreate {
            pattern,
            where_clause,
            create,
            return_clause,
        } => Statement::MatchCreate {
            pattern: pattern
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
            create: create
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
            where_clause: where_clause.map(|w| subst_var_expr(w, var, replacement)),
            return_clause,
        },
        Statement::Create {
            patterns,
            return_clause,
        } => Statement::Create {
            patterns: patterns
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
            return_clause,
        },
        Statement::Merge {
            patterns,
            set_clause,
            return_clause,
        } => Statement::Merge {
            patterns: patterns
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
            set_clause: set_clause
                .into_iter()
                .map(|a| Assignment {
                    on_create: a.on_create,
                    var: a.var,
                    property: a.property,
                    value: subst_var_expr(a.value, var, replacement),
                })
                .collect(),
            return_clause,
        },
        Statement::Set {
            pattern,
            where_clause,
            assignments,
            return_clause,
        } => Statement::Set {
            pattern: pattern
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
            where_clause: where_clause.map(|w| subst_var_expr(w, var, replacement)),
            assignments: assignments
                .into_iter()
                .map(|a| Assignment {
                    on_create: a.on_create,
                    var: a.var,
                    property: a.property,
                    value: subst_var_expr(a.value, var, replacement),
                })
                .collect(),
            return_clause: return_clause.map(|rc| subst_var_return_clause(rc, var, replacement)),
        },
        // Nested FOREACH: the inner loop var shadows the outer one inside its body.
        Statement::Foreach {
            var: inner_var,
            list,
            body,
        } => {
            let list = subst_var_expr(list, var, replacement);
            let body = if inner_var == var {
                body
            } else {
                body.into_iter()
                    .map(|s| subst_var_statement(s, var, replacement))
                    .collect()
            };
            Statement::Foreach {
                var: inner_var,
                list,
                body,
            }
        }
        // Read statements appear as CALL {} subquery bodies (correlated reads). The
        // imported variable is materialized into their projections / patterns /
        // filters so the subquery sees the outer row.
        Statement::Return { return_clause } => Statement::Return {
            return_clause: subst_var_return_clause(return_clause, var, replacement),
        },
        Statement::Match {
            pattern,
            where_clause,
            return_clause,
        } => Statement::Match {
            pattern: pattern
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
            where_clause: where_clause.map(|w| subst_var_expr(w, var, replacement)),
            return_clause: subst_var_return_clause(return_clause, var, replacement),
        },
        Statement::MatchWith {
            pattern,
            where_clause,
            with_pipeline,
            return_clause,
        } => Statement::MatchWith {
            pattern: pattern
                .into_iter()
                .map(|p| subst_var_pattern(p, var, replacement))
                .collect(),
            where_clause: where_clause.map(|w| subst_var_expr(w, var, replacement)),
            with_pipeline: subst_var_with_pipeline(with_pipeline, var, replacement),
            return_clause: subst_var_return_clause(return_clause, var, replacement),
        },
        Statement::Unwind {
            expr,
            var: unwind_var,
            with_pipeline,
            write,
            return_clause,
        } => {
            // The UNWIND alias shadows the imported var inside the rest of the query.
            let expr = subst_var_expr(expr, var, replacement);
            if unwind_var == var {
                Statement::Unwind {
                    expr,
                    var: unwind_var,
                    with_pipeline,
                    write,
                    return_clause,
                }
            } else {
                Statement::Unwind {
                    expr,
                    var: unwind_var,
                    with_pipeline: with_pipeline
                        .map(|wp| subst_var_with_pipeline(wp, var, replacement)),
                    write: write
                        .map(|inner| Box::new(subst_var_statement(*inner, var, replacement))),
                    return_clause: subst_var_return_clause(return_clause, var, replacement),
                }
            }
        }
        // Any other statement form as a subquery body is not substituted here; it is
        // either rejected upstream or correlation-free, so pass through unchanged.
        other => other,
    }
}

/// Substitute the imported variable throughout a RETURN clause (projection items
/// and ORDER BY expressions). LIMIT/DISTINCT carry no variable references.
fn subst_var_return_clause(rc: ReturnClause, var: &str, replacement: &Expr) -> ReturnClause {
    ReturnClause {
        distinct: rc.distinct,
        items: rc
            .items
            .into_iter()
            .map(|item| ReturnItem {
                expr: subst_var_expr(item.expr, var, replacement),
                alias: item.alias,
            })
            .collect(),
        order_by: rc
            .order_by
            .into_iter()
            .map(|o| crate::parser::OrderItem {
                expr: subst_var_expr(o.expr, var, replacement),
                direction: o.direction,
            })
            .collect(),
        skip: rc.skip,
        limit: rc.limit,
    }
}

/// Substitute the imported variable inside a WITH pipeline (its projection and
/// trailing WHERE filter).
fn subst_var_with_pipeline(wp: WithPipeline, var: &str, replacement: &Expr) -> WithPipeline {
    WithPipeline {
        clause: subst_var_return_clause(wp.clause, var, replacement),
        where_clause: wp.where_clause.map(|w| subst_var_expr(w, var, replacement)),
    }
}

/// Whether an expression is *closed*: it contains no free variable, property, or
/// parameter reference, so it can be evaluated with empty bindings. Used to decide
/// whether a substituted expression can be safely constant-folded to a literal.
fn expr_is_closed(expr: &Expr) -> bool {
    match expr {
        Expr::Var(_) | Expr::Property { .. } | Expr::Parameter(_) => false,
        Expr::Literal(_) => true,
        Expr::Distinct(e) | Expr::Not(e) | Expr::IsNull(e) | Expr::IsNotNull(e) => {
            expr_is_closed(e)
        }
        Expr::Comparison { left, right, .. }
        | Expr::Arithmetic { left, right, .. }
        | Expr::And(left, right)
        | Expr::Or(left, right) => expr_is_closed(left) && expr_is_closed(right),
        Expr::In { value, list } => expr_is_closed(value) && expr_is_closed(list),
        Expr::Index { target, index } => expr_is_closed(target) && expr_is_closed(index),
        Expr::Function { args, .. } => args.iter().all(expr_is_closed),
        Expr::List(items) => items.iter().all(expr_is_closed),
        Expr::Map(entries) => entries.iter().all(|(_, v)| expr_is_closed(v)),
        // Conservatively treat any other form as non-closed: do not fold it.
        _ => false,
    }
}

/// Constant-fold a closed expression to a literal by evaluating it with empty
/// bindings. Non-closed (still-correlated/pattern-referencing) expressions are
/// returned unchanged so the executor evaluates them in context.
fn fold_expr(expr: Expr) -> Result<Expr> {
    if expr_is_closed(&expr) {
        let value = eval_expr(&expr, &HashMap::new())?;
        return value_to_expr(&value);
    }
    Ok(expr)
}

/// Fold the property-map of a pattern (node/rel props): any closed value becomes a
/// literal. Used after import substitution so update clauses that require literal
/// property values accept correlated-then-folded derived values.
fn fold_pattern(pattern: Pattern) -> Result<Pattern> {
    let fold_props = |props: Vec<(String, Expr)>| -> Result<Vec<(String, Expr)>> {
        props
            .into_iter()
            .map(|(k, v)| Ok((k, fold_expr(v)?)))
            .collect()
    };
    Ok(match pattern {
        Pattern::Node { var, label, props } => Pattern::Node {
            var,
            label,
            props: fold_props(props)?,
        },
        Pattern::Rel {
            var,
            rel_type,
            direction,
            props,
            length_range,
        } => Pattern::Rel {
            var,
            rel_type,
            direction,
            props: fold_props(props)?,
            length_range,
        },
        Pattern::Path(elements) => Pattern::Path(
            elements
                .into_iter()
                .map(fold_pattern)
                .collect::<Result<Vec<_>>>()?,
        ),
    })
}

/// Constant-fold closed expressions in an import-substituted inner subquery
/// statement. Only update clauses (whose property/assignment values may need to be
/// literals) are folded; read clauses are left for the executor to evaluate.
fn fold_constants_statement(stmt: Statement) -> Result<Statement> {
    Ok(match stmt {
        Statement::Create {
            patterns,
            return_clause,
        } => Statement::Create {
            patterns: patterns
                .into_iter()
                .map(fold_pattern)
                .collect::<Result<Vec<_>>>()?,
            return_clause,
        },
        Statement::Merge {
            patterns,
            set_clause,
            return_clause,
        } => Statement::Merge {
            patterns: patterns
                .into_iter()
                .map(fold_pattern)
                .collect::<Result<Vec<_>>>()?,
            set_clause: set_clause
                .into_iter()
                .map(|a| {
                    Ok(Assignment {
                        on_create: a.on_create,
                        var: a.var,
                        property: a.property,
                        value: fold_expr(a.value)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            return_clause,
        },
        Statement::Set {
            pattern,
            where_clause,
            assignments,
            return_clause,
        } => Statement::Set {
            pattern,
            where_clause,
            assignments: assignments
                .into_iter()
                .map(|a| {
                    Ok(Assignment {
                        on_create: a.on_create,
                        var: a.var,
                        property: a.property,
                        value: fold_expr(a.value)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?,
            return_clause,
        },
        // Read clauses and others: no folding needed (executor evaluates exprs).
        other => other,
    })
}

/// Format a physical plan as a human-readable string for EXPLAIN output.
fn format_plan(plan: &PhysicalPlan) -> String {
    match plan {
        PhysicalPlan::Union { arms, all } => {
            format!("Union {{ all: {all}, arms: {} }}", arms.len())
        }
        PhysicalPlan::Unwind {
            var, return_clause, ..
        } => {
            format!(
                "Unwind {{ var: {var}, return: {} item(s) }}",
                return_clause.items.len()
            )
        }
        PhysicalPlan::ReturnOnly { return_clause } => {
            format!(
                "ReturnOnly {{ return: {} item(s) }}",
                return_clause.items.len()
            )
        }
        PhysicalPlan::Expand {
            anchor,
            hops,
            optional_hops,
            post_filters: _,
            with_pipeline,
            return_clause,
        } => {
            let mut out = String::new();
            out.push_str("Expand {\n");
            out.push_str(&format!(
                "  anchor: {}.{} (var: {:?})\n",
                anchor.table.keyspace, anchor.table.table, anchor.var
            ));
            if !anchor.filters.is_empty() {
                out.push_str(&format!(
                    "  filters: {} expression(s)\n",
                    anchor.filters.len()
                ));
            }
            for (i, hop) in hops.iter().enumerate() {
                out.push_str(&format!(
                    "  hop[{}]: edge_label={:?}, direction={:?}, var={:?}\n",
                    i, hop.edge_label, hop.direction, hop.var
                ));
            }
            if with_pipeline.is_some() {
                out.push_str(
                    "  with: pipeline
",
                );
            }
            for (i, hop) in optional_hops.iter().enumerate() {
                out.push_str(&format!(
                    "  optional_hop[{}]: edge_label={:?}, direction={:?}, var={:?}\n",
                    i, hop.edge_label, hop.direction, hop.var
                ));
            }
            out.push_str(&format!(
                "  return: {} item(s)\n",
                return_clause.items.len()
            ));
            out.push('}');
            out
        }
        PhysicalPlan::CreateNodes { creates, .. } => {
            let mut out = String::new();
            out.push_str("CreateNodes {\n");
            for (i, op) in creates.iter().enumerate() {
                out.push_str(&format!(
                    "  create[{}]: {}.{} (var: {:?}, props: {})\n",
                    i,
                    op.table.keyspace,
                    op.table.table,
                    op.var,
                    op.props.len()
                ));
            }
            out.push('}');
            out
        }
        PhysicalPlan::SetProperties {
            expand,
            assignments,
            variable_tables,
            return_clause,
        } => {
            let mut out = String::new();
            out.push_str("SetProperties {\n");
            out.push_str(&format!("  expand: {}\n", format_plan(expand)));
            out.push_str(&format!("  assignments: {}\n", assignments.len()));
            out.push_str(&format!("  variable_tables: {:?}\n", variable_tables));
            match return_clause {
                Some(rc) => out.push_str(&format!("  return: {} item(s)\n", rc.items.len())),
                None => out.push_str("  return: none (status row)\n"),
            }
            out.push('}');
            out
        }
        PhysicalPlan::RemoveProperties {
            return_clause: _,
            expand,
            items,
            variable_tables,
        } => {
            let mut out = String::new();
            out.push_str("RemoveProperties {\n");
            out.push_str(&format!("  expand: {}\n", format_plan(expand)));
            out.push_str(&format!("  items: {}\n", items.len()));
            out.push_str(&format!("  variable_tables: {:?}\n", variable_tables));
            out.push('}');
            out
        }
        PhysicalPlan::CreateRelationships {
            parts,
            filter,
            rels,
            ..
        } => {
            let mut out = String::from("CreateRelationships {\n");
            for part in parts {
                out.push_str(&format!("  match: {}\n", format_plan(part)));
            }
            out.push_str(&format!("  filter: {:?}\n", filter));
            for rel in rels {
                out.push_str(&format!(
                    "  create: ({})-[:{}]->({})\n",
                    rel.src_var, rel.edge.label, rel.dst_var
                ));
            }
            out.push('}');
            out
        }
        PhysicalPlan::DeleteNodes {
            return_clause: _,
            expand,
            variables,
            detach,
            variable_tables,
        } => {
            let mut out = String::new();
            out.push_str("DeleteNodes {\n");
            out.push_str(&format!("  expand: {}\n", format_plan(expand)));
            out.push_str(&format!("  variables: {:?}\n", variables));
            out.push_str(&format!("  detach: {}\n", detach));
            out.push_str(&format!("  variable_tables: {:?}\n", variable_tables));
            out.push('}');
            out
        }
        PhysicalPlan::Aggregate {
            inner,
            group_keys,
            projections,
            return_clause,
        } => {
            use crate::planner::physical::AggregateProjection;
            let mut out = String::new();
            out.push_str("Aggregate {\n");
            out.push_str(&format!("  inner: {}\n", format_plan(inner)));
            out.push_str(&format!("  group_keys: {:?}\n", group_keys));
            for (i, proj) in projections.iter().enumerate() {
                match proj {
                    AggregateProjection::GroupKey(idx) => {
                        out.push_str(&format!("  projection[{}]: GroupKey({})\n", i, idx));
                    }
                    AggregateProjection::AggregateFunc { name, .. } => {
                        out.push_str(&format!("  projection[{}]: {}()\n", i, name));
                    }
                }
            }
            out.push_str(&format!(
                "  return: {} item(s)\n",
                return_clause.items.len()
            ));
            out.push('}');
            out
        }
        PhysicalPlan::Subscribe {
            inner,
            interval,
            delta,
            return_clause,
        } => {
            let mut out = String::new();
            out.push_str("Subscribe {\n");
            out.push_str(&format!("  inner: {}\n", format_plan(inner)));
            out.push_str(&format!("  interval: {:?}\n", interval));
            out.push_str(&format!("  delta: {}\n", delta));
            out.push_str(&format!(
                "  return: {} item(s)\n",
                return_clause.items.len()
            ));
            out.push('}');
            out
        }
        PhysicalPlan::ExpandVarLength {
            anchor,
            hop,
            min_hops,
            max_hops,
            return_clause,
        } => {
            let mut out = String::new();
            out.push_str("ExpandVarLength {\n");
            out.push_str(&format!(
                "  anchor: {}.{} (var: {:?})\n",
                anchor.table.keyspace, anchor.table.table, anchor.var
            ));
            out.push_str(&format!(
                "  hop: edge_label={:?}, direction={:?}, var={:?}\n",
                hop.edge_label, hop.direction, hop.var
            ));
            out.push_str(&format!("  range: {}..{}\n", min_hops, max_hops));
            out.push_str(&format!(
                "  return: {} item(s)\n",
                return_clause.items.len()
            ));
            out.push('}');
            out
        }
        PhysicalPlan::WcoJoin {
            plan,
            return_clause,
        } => {
            let mut out = String::new();
            out.push_str("WcoJoin (leapfrog triejoin) {\n");
            out.push_str(&format!("  variables: {:?}\n", plan.variables));
            for (i, rel) in plan.relations.iter().enumerate() {
                out.push_str(&format!(
                    "  relation[{}]: ({})--[{:?} {:?}]-->({})\n",
                    i, rel.src_var, rel.edge_label, rel.direction, rel.dst_var
                ));
            }
            out.push_str(&format!(
                "  return: {} item(s)\n",
                return_clause.items.len()
            ));
            out.push('}');
            out
        }
        PhysicalPlan::MergeUpsert {
            merges,
            set_clause,
            return_clause,
        } => {
            let mut out = String::new();
            out.push_str("MergeUpsert {\n");
            for (i, op) in merges.iter().enumerate() {
                out.push_str(&format!(
                    "  merge[{}]: {}.{} (var: {:?}, match_props: {})\n",
                    i,
                    op.table.keyspace,
                    op.table.table,
                    op.var,
                    op.match_props.len()
                ));
            }
            out.push_str(&format!(
                "  set_clause: {} assignment(s)\n",
                set_clause.len()
            ));
            if let Some(rc) = return_clause {
                out.push_str(&format!("  return: {} item(s)\n", rc.items.len()));
            }
            out.push('}');
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn graph_config_defaults() {
        let config = GraphConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.reconciliation_interval, std::time::Duration::ZERO);
        assert!(!background_reconciliation_enabled(
            config.reconciliation_interval
        ));
    }

    #[test]
    fn positive_reconciliation_interval_enables_background_safety_net() {
        assert!(background_reconciliation_enabled(
            std::time::Duration::from_secs(300)
        ));
    }

    /// Cypher: an aggregation with no grouping keys always produces exactly one
    /// row, even over an empty input — `count` is 0, not absent. A client asking
    /// "how many nodes have this label" must get a number, not an empty result
    /// it has to special-case.
    ///
    /// RED before the fix: `empty_match_result` returned `rows: vec![]` for
    /// every statement, so `RETURN count(n)` over a label with no backing table
    /// came back with zero rows.
    #[test]
    fn an_empty_match_returns_one_row_for_an_ungrouped_aggregate() {
        let stmt = crate::parser::parse("MATCH (n:Missing) RETURN count(n) AS c")
            .expect("statement parses");
        let result = empty_match_result(&stmt);

        assert_eq!(result.columns, vec!["c".to_string()]);
        assert_eq!(
            result.rows.len(),
            1,
            "an ungrouped aggregate over an empty match must yield exactly one row"
        );
        assert_eq!(result.rows[0], vec![serde_json::json!(0)]);
    }

    /// The shortcut's original, correct behaviour: a plain projection over no
    /// rows is empty. This pins it so the aggregate fix above cannot regress it.
    #[test]
    fn an_empty_match_returns_no_rows_for_a_plain_projection() {
        let stmt = crate::parser::parse("MATCH (n:Missing) RETURN n.name AS name")
            .expect("statement parses");
        let result = empty_match_result(&stmt);

        assert_eq!(result.columns, vec!["name".to_string()]);
        assert!(
            result.rows.is_empty(),
            "a non-aggregate projection over an empty match must stay empty"
        );
    }

    /// Helper to create a StorageEngine for tests using a temp directory.
    fn test_storage_engine(dir: &std::path::Path) -> StorageEngine {
        use ferrosa_storage::{
            CommitLogConfig, CompactionConfig, StorageEngineConfig, SyncStrategyConfig,
        };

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
            flush_threshold_bytes: 4096,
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
        StorageEngine::new(config, None).unwrap()
    }

    /// Helper to create a Schema for tests.
    fn test_schema() -> Schema {
        use ferrosa_schema::{
            AuthMethod, DeploymentMode, EnvSecretsProvider, PasswordHasher, PasswordPolicy,
            RateLimitConfig, SchemaConfig, TestAuditSink,
        };

        Schema::new(SchemaConfig {
            hasher: PasswordHasher::default(),
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        })
        .unwrap()
    }

    fn superuser_auth() -> AuthContext {
        AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    struct CountingGraphSchemaCoordinator {
        keyspaces: AtomicUsize,
        tables: AtomicUsize,
    }

    impl CountingGraphSchemaCoordinator {
        fn new() -> Self {
            Self {
                keyspaces: AtomicUsize::new(0),
                tables: AtomicUsize::new(0),
            }
        }

        fn calls(&self) -> usize {
            self.keyspaces.load(Ordering::SeqCst) + self.tables.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl GraphSchemaCoordinator for CountingGraphSchemaCoordinator {
        async fn apply_create_keyspace(
            &self,
            _ks: ferrosa_schema::metadata::keyspace::KeyspaceMetadata,
        ) -> Result<()> {
            self.keyspaces.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn apply_create_table(
            &self,
            _table: ferrosa_schema::metadata::table::TableMetadata,
        ) -> Result<()> {
            self.tables.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn register_minimal_edge_table(schema: &Schema, keyspace: &str) {
        use std::collections::{HashMap, HashSet};

        use ferrosa_schema::{
            ClusteringOrder, ColumnKind, ColumnMetadata, TableFlag, TableMetadata, TableParams,
        };
        use indexmap::IndexMap;

        schema
            .create_keyspace_internal(ferrosa_schema::KeyspaceMetadata {
                name: keyspace.to_string(),
                durable_writes: true,
                replication: ferrosa_schema::ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            })
            .unwrap();

        let mut columns = IndexMap::new();
        columns.insert(
            "src_id".to_string(),
            ColumnMetadata {
                name: "src_id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "dst_id".to_string(),
            ColumnMetadata {
                name: "dst_id".to_string(),
                kind: ColumnKind::Clustering,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::Asc,
                mask: None,
                char_width: None,
            },
        );

        let mut extensions = HashMap::new();
        extensions.insert("graph.type".to_string(), "edge".to_string());
        extensions.insert("graph.label".to_string(), "KNOWS".to_string());
        extensions.insert("graph.source".to_string(), "src_id".to_string());
        extensions.insert("graph.target".to_string(), "dst_id".to_string());
        extensions.insert("graph.source_label".to_string(), "Person".to_string());
        extensions.insert("graph.target_label".to_string(), "Person".to_string());

        schema
            .create_table_internal(TableMetadata {
                keyspace: keyspace.to_string(),
                name: "knows_e".to_string(),
                id: uuid::Uuid::new_v4(),
                columns,
                partition_key: vec!["src_id".to_string()],
                clustering_key: vec![("dst_id".to_string(), ClusteringOrder::Asc)],
                params: TableParams::default(),
                flags: HashSet::from([TableFlag::Compound]),
                extensions,
                is_system: false,
            })
            .unwrap();
    }

    #[tokio::test]
    async fn scalar_return_does_not_touch_lazy_adjacency_registration() {
        let schema = Arc::new(test_schema());
        register_minimal_edge_table(&schema, "agent_memory");

        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(test_storage_engine(dir.path()));
        storage
            .register_table(
                schema
                    .snapshot()
                    .tables
                    .get(&("agent_memory".to_string(), "knows_e".to_string()))
                    .unwrap()
                    .to_storage_schema(),
            )
            .unwrap();

        let coordinator = Arc::new(CountingGraphSchemaCoordinator::new());
        let engine = GraphEngine::new_with_coordinator(
            Arc::clone(&schema),
            Arc::clone(&storage),
            Arc::new(arc_swap::ArcSwap::from_pointee(
                ferrosa_cluster::write_path::WritePath::direct(storage),
            )),
            GraphEngineConfig::default(),
            std::time::Duration::ZERO,
            coordinator.clone(),
        );

        // The invariant is "does not wait on adjacency DDL/reconcile", which the
        // `coordinator.calls() == 0` assertion below proves deterministically. The
        // timeout is only a hang guard: a 250 ms bound here measured the scheduler,
        // not the code, and failed whenever the host was busy.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            engine.execute("RETURN 1", "agent_memory", &superuser_auth()),
        )
        .await
        .expect("scalar RETURN should complete without adjacency DDL/reconcile")
        .expect("scalar RETURN should succeed");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            coordinator.calls(),
            0,
            "scalar RETURN must not force lazy adjacency registration for unrelated edge tables"
        );
    }

    #[test]
    fn parameter_list_of_maps_binds_to_the_inline_list_expression() {
        // The parameterised and inline forms must reach the executor as the same
        // expression, so every downstream behaviour (rows, writes, stats) is
        // shared rather than re-implemented.
        let params = HashMap::from([(
            "rows".to_string(),
            serde_json::json!([{"id": 1, "k": "t"}, {"id": 2, "k": "u"}]),
        )]);
        let bound = bind_statement_params(
            parse("UNWIND $rows AS row RETURN row.id AS v").unwrap(),
            &params,
        )
        .unwrap();
        let inline =
            parse("UNWIND [{id: 1, k: 't'}, {id: 2, k: 'u'}] AS row RETURN row.id AS v").unwrap();

        match (bound, inline) {
            (Statement::Unwind { expr: bound, .. }, Statement::Unwind { expr: inline, .. }) => {
                assert_eq!(
                    bound, inline,
                    "a list-of-maps parameter must bind to the inline list's expression"
                )
            }
            other => panic!("expected two UNWIND statements, got {other:?}"),
        }
    }

    #[test]
    fn parameter_map_binds_to_the_inline_map_expression() {
        let params = HashMap::from([(
            "m".to_string(),
            serde_json::json!({"name": "Alice", "age": 30}),
        )]);
        let bound = bind_statement_params(parse("RETURN $m AS v").unwrap(), &params).unwrap();
        let inline = parse("RETURN {name: 'Alice', age: 30} AS v").unwrap();
        // Entry ORDER is not part of the equivalence and cannot be: the parameter
        // arrives as a JSON object (key-sorted) while an inline literal keeps source
        // order. A map literal evaluates to the same value either way, so compare the
        // key/value SET — asserting on order would pin a property the engine never
        // promised for parameters.
        match (bound, inline) {
            (Statement::Return { return_clause: b }, Statement::Return { return_clause: i }) => {
                assert_eq!(b.items.len(), i.items.len(), "same number of return items");
                assert_eq!(b.items[0].alias, i.items[0].alias, "same alias");
                assert_eq!(
                    sorted_map_entries(&b.items[0].expr),
                    sorted_map_entries(&i.items[0].expr),
                    "the bound parameter must carry the inline literal's key/value set"
                );
            }
            other => panic!("expected two RETURN statements, got {other:?}"),
        }
    }

    /// The `(key, value)` pairs of a map expression, sorted by key, so two maps with
    /// the same content compare equal regardless of their entry order.
    fn sorted_map_entries(expr: &Expr) -> Vec<(String, String)> {
        match expr {
            Expr::Map(entries) => {
                let mut pairs: Vec<(String, String)> = entries
                    .iter()
                    .map(|(k, v)| (k.clone(), format!("{v:?}")))
                    .collect();
                pairs.sort();
                pairs
            }
            other => panic!("expected a map expression, got {other:?}"),
        }
    }

    #[test]
    fn set_return_clause_gets_its_parameters_bound() {
        let params = HashMap::from([("v".to_string(), serde_json::json!("q"))]);
        let bound = bind_statement_params(
            parse("MATCH (n:Person) SET n.value = $v RETURN n.value AS v").unwrap(),
            &params,
        )
        .unwrap();
        match bound {
            Statement::Set { return_clause, .. } => {
                let return_clause = return_clause.expect("trailing RETURN");
                assert_eq!(
                    return_clause.items[0].expr,
                    Expr::Property {
                        var: "n".into(),
                        name: "value".into()
                    }
                );
            }
            other => panic!("expected Set, got {other:?}"),
        }
    }

    #[test]
    fn relationship_patterns_still_require_lazy_adjacency_registration() {
        let relationship_query = parse("MATCH (:Person)-[:KNOWS]->(:Person) RETURN 1").unwrap();
        assert!(
            statement_requires_adjacency(&relationship_query),
            "relationship traversals must still materialize adjacency storage"
        );

        let scalar_query = parse("RETURN 1").unwrap();
        assert!(
            !statement_requires_adjacency(&scalar_query),
            "scalar queries must stay independent from adjacency storage"
        );
    }

    #[test]
    fn graph_schema_empty_keyspace() {
        let schema = Arc::new(test_schema());

        let tmp = tempfile::tempdir().unwrap();
        let storage = Arc::new(test_storage_engine(tmp.path()));

        let write_path = Arc::new(arc_swap::ArcSwap::from_pointee(
            ferrosa_cluster::write_path::WritePath::direct(Arc::clone(&storage)),
        ));
        let engine = GraphEngine::new(
            schema,
            storage,
            write_path,
            GraphEngineConfig::default(),
            std::time::Duration::from_secs(300),
        );

        let gs = engine.graph_schema("nonexistent").unwrap();
        assert!(gs.vertices.is_empty());
        assert!(gs.edges.is_empty());
    }

    #[test]
    fn format_plan_expand() {
        use crate::parser::{Expr, ReturnClause, ReturnItem};
        use crate::planner::logical::ResolvedTable;
        use crate::planner::physical::Anchor;

        let plan = PhysicalPlan::Expand {
            anchor: Anchor {
                var: Some("n".to_string()),
                table: ResolvedTable {
                    keyspace: "social".to_string(),
                    table: "person_v".to_string(),
                    graph_type: "vertex".to_string(),
                    label: "Person".to_string(),
                },
                props: vec![],
                filters: vec![],
            },
            hops: vec![],
            optional_hops: vec![],
            post_filters: vec![],
            with_pipeline: None,
            return_clause: ReturnClause {
                distinct: false,
                items: vec![ReturnItem {
                    expr: Expr::Var("n".to_string()),
                    alias: None,
                }],
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        };

        let output = format_plan(&plan);
        assert!(output.contains("Expand"));
        assert!(output.contains("social.person_v"));
        assert!(output.contains("1 item(s)"));
    }

    #[test]
    fn label_info_serialize() {
        let info = LabelInfo {
            table: "person_v".to_string(),
            label: "Person".to_string(),
            properties: vec!["name".to_string(), "age".to_string()],
        };
        let json = serde_json::to_string(&info).unwrap();
        assert!(json.contains("person_v"));
        assert!(json.contains("Person"));
        assert!(json.contains("name"));
    }

    #[test]
    fn graph_schema_serialize() {
        let gs = GraphSchema {
            vertices: vec![LabelInfo {
                table: "person_v".to_string(),
                label: "Person".to_string(),
                properties: vec!["name".to_string()],
            }],
            edges: vec![],
        };
        let json = serde_json::to_string(&gs).unwrap();
        assert!(json.contains("vertices"));
        assert!(json.contains("Person"));
    }

    #[test]
    fn adjacency_keyspace_inherits_source_replication() {
        let schema = test_schema();
        schema
            .create_keyspace_internal(ferrosa_schema::KeyspaceMetadata {
                name: "agent_memory".to_string(),
                durable_writes: false,
                replication: ferrosa_schema::ReplicationParams {
                    strategy: "NetworkTopologyStrategy".to_string(),
                    options: std::collections::HashMap::from([(
                        "datacenter1".to_string(),
                        "3".to_string(),
                    )]),
                },
            })
            .unwrap();

        let snap = schema.snapshot();
        let adj = adjacency_keyspace_metadata(&snap, "agent_memory");
        assert_eq!(adj.name, "system_graph_agent_memory");
        assert!(!adj.durable_writes);
        assert_eq!(adj.replication.strategy, "NetworkTopologyStrategy");
        assert_eq!(
            adj.replication.options.get("datacenter1"),
            Some(&"3".to_string())
        );
    }

    #[test]
    fn adjacency_keyspace_defaults_to_simple_strategy_rf1() {
        let snap = test_schema().snapshot();
        let adj = adjacency_keyspace_metadata(&snap, "missing");
        assert_eq!(adj.name, "system_graph_missing");
        assert_eq!(adj.replication.strategy, "SimpleStrategy");
        assert_eq!(
            adj.replication.options.get("replication_factor"),
            Some(&"1".to_string())
        );
    }

    #[test]
    fn replication_repair_detects_missing_simple_strategy_rf() {
        let broken = ferrosa_schema::ReplicationParams {
            strategy: "SimpleStrategy".to_string(),
            options: std::collections::HashMap::new(),
        };
        assert!(replication_needs_repair(&broken));
    }

    #[tokio::test]
    async fn engine_lazy_path_re_registers_adjacency_table_in_schema() {
        use std::collections::{HashMap, HashSet};

        use ferrosa_schema::{
            ClusteringOrder, ColumnKind, ColumnMetadata, TableFlag, TableMetadata, TableParams,
        };
        use indexmap::IndexMap;

        let schema = Arc::new(test_schema());
        schema
            .create_keyspace_internal(ferrosa_schema::KeyspaceMetadata {
                name: "agent_memory".to_string(),
                durable_writes: true,
                replication: ferrosa_schema::ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: std::collections::HashMap::from([(
                        "replication_factor".to_string(),
                        "1".to_string(),
                    )]),
                },
            })
            .unwrap();

        let mut extensions = HashMap::new();
        extensions.insert("graph.type".to_string(), "edge".to_string());
        extensions.insert("graph.label".to_string(), "TYPED_EDGE".to_string());
        extensions.insert("graph.source".to_string(), "src_id".to_string());
        extensions.insert("graph.target".to_string(), "dst_id".to_string());
        extensions.insert("graph.source_label".to_string(), "Entity".to_string());
        extensions.insert("graph.target_label".to_string(), "Entity".to_string());

        let mut columns = IndexMap::new();
        columns.insert(
            "tenant_id".to_string(),
            ColumnMetadata {
                name: "tenant_id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "session_id".to_string(),
            ColumnMetadata {
                name: "session_id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 1,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "src_id".to_string(),
            ColumnMetadata {
                name: "src_id".to_string(),
                kind: ColumnKind::Clustering,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::Asc,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "edge_type".to_string(),
            ColumnMetadata {
                name: "edge_type".to_string(),
                kind: ColumnKind::Clustering,
                position: 1,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::Asc,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "dst_id".to_string(),
            ColumnMetadata {
                name: "dst_id".to_string(),
                kind: ColumnKind::Clustering,
                position: 2,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::Asc,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "weight".to_string(),
            ColumnMetadata {
                name: "weight".to_string(),
                kind: ColumnKind::Regular,
                position: -1,
                column_type: "float".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );

        schema
            .create_table_internal(TableMetadata {
                keyspace: "agent_memory".to_string(),
                name: "typed_edges".to_string(),
                id: uuid::Uuid::new_v4(),
                columns,
                partition_key: vec!["tenant_id".to_string(), "session_id".to_string()],
                clustering_key: vec![
                    ("src_id".to_string(), ClusteringOrder::Asc),
                    ("edge_type".to_string(), ClusteringOrder::Asc),
                    ("dst_id".to_string(), ClusteringOrder::Asc),
                ],
                params: TableParams::default(),
                flags: HashSet::from([TableFlag::Compound]),
                extensions,
                is_system: false,
            })
            .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(test_storage_engine(dir.path()));
        storage
            .register_table(
                schema
                    .snapshot()
                    .tables
                    .get(&("agent_memory".to_string(), "typed_edges".to_string()))
                    .unwrap()
                    .to_storage_schema(),
            )
            .unwrap();

        let engine = GraphEngine::new(
            Arc::clone(&schema),
            storage.clone(),
            Arc::new(arc_swap::ArcSwap::from_pointee(
                ferrosa_cluster::write_path::WritePath::direct(storage),
            )),
            GraphEngineConfig::default(),
            std::time::Duration::from_secs(60),
        );

        // Adjacency registration is lazy now — the constructor doesn't
        // create it. The first query (or the test hook below, which
        // mirrors the lazy path) is what materialises the system
        // adjacency keyspace + table on every replica via the
        // GraphSchemaCoordinator.
        engine
            .ensure_adjacency_storage_for_keyspace_for_test("agent_memory")
            .await
            .expect("lazy adjacency registration");

        let snap = schema.snapshot();
        assert!(
            snap.keyspaces.contains_key("system_graph_agent_memory"),
            "graph engine lazy path must register the adjacency keyspace in the live schema"
        );
        assert!(
            snap.tables.contains_key(&(
                "system_graph_agent_memory".to_string(),
                "adjacency".to_string()
            )),
            "graph engine lazy path must register the adjacency table in the live schema"
        );
    }

    fn binding(pairs: &[(&str, Value)]) -> HashMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn rc_single(expr: Expr, alias: &str) -> ReturnClause {
        ReturnClause {
            distinct: false,
            items: vec![ReturnItem {
                expr,
                alias: Some(alias.to_string()),
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        }
    }

    #[test]
    fn expr_contains_aggregate_detects_nested_calls() {
        assert!(expr_contains_aggregate(&Expr::Function {
            name: "count".into(),
            args: vec![Expr::Var("*".into())],
        }));
        // Aggregate buried inside arithmetic is still detected.
        assert!(expr_contains_aggregate(&Expr::Arithmetic {
            left: Box::new(Expr::Function {
                name: "sum".into(),
                args: vec![Expr::Var("x".into())],
            }),
            op: crate::parser::ArithOp::Add,
            right: Box::new(Expr::Literal(Literal::Integer(1))),
        }));
        // No aggregate: a plain property projection.
        assert!(!expr_contains_aggregate(&Expr::Property {
            var: "p".into(),
            name: "age".into(),
        }));
    }

    #[test]
    fn trailing_return_count_star_groups_over_all_rows() {
        let rc = rc_single(
            Expr::Function {
                name: "count".into(),
                args: vec![Expr::Var("*".into())],
            },
            "n",
        );
        let rows = vec![
            binding(&[("a", Value::from(1))]),
            binding(&[("a", Value::from(2))]),
            binding(&[("a", Value::from(3))]),
        ];
        let (cols, out) =
            project_trailing_return(&rc, &rows, &GraphEngineConfig::default()).unwrap();
        assert_eq!(cols, vec!["n".to_string()]);
        assert_eq!(out, vec![vec![Value::from(3u64)]]);
    }

    #[test]
    fn trailing_return_count_star_empty_stream_is_zero_row() {
        let rc = rc_single(
            Expr::Function {
                name: "count".into(),
                args: vec![Expr::Var("*".into())],
            },
            "n",
        );
        let (_cols, out) =
            project_trailing_return(&rc, &[], &GraphEngineConfig::default()).unwrap();
        assert_eq!(
            out,
            vec![vec![Value::from(0u64)]],
            "bare count(*) over an empty united stream must emit one row with 0"
        );
    }

    #[test]
    fn trailing_return_distinct_dedups_whole_rows() {
        let rc = ReturnClause {
            distinct: true,
            items: vec![ReturnItem {
                expr: Expr::Var("one".into()),
                alias: Some("one".into()),
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        };
        let rows = vec![
            binding(&[("one", Value::from(1))]),
            binding(&[("one", Value::from(1))]),
            binding(&[("one", Value::from(1))]),
        ];
        let (_cols, out) =
            project_trailing_return(&rc, &rows, &GraphEngineConfig::default()).unwrap();
        assert_eq!(out, vec![vec![Value::from(1)]]);
    }

    #[test]
    fn trailing_return_limit_truncates() {
        let mut rc = rc_single(Expr::Var("a".into()), "a");
        rc.limit = Some(1);
        let rows = vec![
            binding(&[("a", Value::from(10))]),
            binding(&[("a", Value::from(20))]),
            binding(&[("a", Value::from(30))]),
        ];
        let (_cols, out) =
            project_trailing_return(&rc, &rows, &GraphEngineConfig::default()).unwrap();
        assert_eq!(out.len(), 1, "LIMIT 1 must truncate to one row");
    }

    #[test]
    fn trailing_return_non_bare_aggregate_fails_loud() {
        // `count(*) + 1` wraps an aggregate in arithmetic. We do not silently
        // mis-evaluate it — we fail loud (URS-QEC-X01).
        let rc = rc_single(
            Expr::Arithmetic {
                left: Box::new(Expr::Function {
                    name: "count".into(),
                    args: vec![Expr::Var("*".into())],
                }),
                op: crate::parser::ArithOp::Add,
                right: Box::new(Expr::Literal(Literal::Integer(1))),
            },
            "n",
        );
        let rows = vec![binding(&[("a", Value::from(1))])];
        let err = project_trailing_return(&rc, &rows, &GraphEngineConfig::default())
            .expect_err("non-bare aggregate must be rejected, not silently wrong");
        assert!(
            matches!(err, GraphError::Validation(_)),
            "expected a loud validation error, got {err:?}"
        );
    }

    /// A vertex table keyed by `(pk, ck)`, one text clustering column.
    fn register_item_vertex_table(schema: &Schema, storage: &StorageEngine) {
        use ferrosa_schema::{
            ClusteringOrder, ColumnKind, ColumnMetadata, TableFlag, TableMetadata, TableParams,
        };
        let column = |name: &str, kind, column_type: &str, position| ColumnMetadata {
            name: name.to_string(),
            kind,
            position,
            column_type: column_type.to_string(),
            clustering_order: if kind == ColumnKind::Clustering {
                ClusteringOrder::Asc
            } else {
                ClusteringOrder::None
            },
            mask: None,
            char_width: None,
        };
        schema
            .create_keyspace_internal(ferrosa_schema::KeyspaceMetadata {
                name: "g".to_string(),
                durable_writes: true,
                replication: ferrosa_schema::ReplicationParams {
                    strategy: "SimpleStrategy".to_string(),
                    options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
                },
            })
            .unwrap();
        let columns = [
            column("pk", ColumnKind::PartitionKey, "int", 0),
            column("ck", ColumnKind::Clustering, "text", 0),
            column("v", ColumnKind::Regular, "text", -1),
        ];
        let table = TableMetadata {
            keyspace: "g".to_string(),
            name: "item".to_string(),
            id: uuid::Uuid::new_v4(),
            columns: columns.into_iter().map(|c| (c.name.clone(), c)).collect(),
            partition_key: vec!["pk".to_string()],
            clustering_key: vec![("ck".to_string(), ClusteringOrder::Asc)],
            params: TableParams::default(),
            flags: HashSet::from([TableFlag::Compound]),
            extensions: HashMap::from([
                ("graph.type".to_string(), "vertex".to_string()),
                ("graph.label".to_string(), "Item".to_string()),
            ]),
            is_system: false,
        };
        storage.register_table(table.to_storage_schema()).unwrap();
        schema.create_table_internal(table).unwrap();
    }

    /// With one text clustering column, `''` encodes to no clustering bytes,
    /// which storage reads as the partition (t_2f8f982c). A CREATE or MERGE of
    /// such a vertex is refused naming the column, and the partition's other
    /// vertices stay.
    #[tokio::test]
    async fn a_vertex_with_an_empty_lone_clustering_value_is_refused_by_name() {
        let schema = Arc::new(test_schema());
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(test_storage_engine(dir.path()));
        register_item_vertex_table(&schema, &storage);
        let engine = GraphEngine::new(
            Arc::clone(&schema),
            Arc::clone(&storage),
            Arc::new(arc_swap::ArcSwap::from_pointee(
                ferrosa_cluster::write_path::WritePath::direct(Arc::clone(&storage)),
            )),
            GraphEngineConfig::default(),
            std::time::Duration::ZERO,
        );
        let auth = superuser_auth();
        let run = |query: &'static str| engine.execute(query, "g", &auth);
        run("CREATE (:Item {pk: 1, ck: 'a', v: 'x'})")
            .await
            .unwrap();
        run("CREATE (:Item {pk: 1, ck: 'b', v: 'x'})")
            .await
            .unwrap();

        let mut wrong = Vec::new();
        let statements = [
            "CREATE (:Item {pk: 1, ck: '', v: 'y'})",
            "CREATE (:Item {pk: 1, ck: ''})",
            "MERGE (:Item {pk: 1, ck: ''})",
            "MERGE (n:Item {pk: 1, ck: ''}) SET n.v = 'y'",
        ];
        for query in statements {
            match run(query).await {
                Ok(_) => wrong.push(format!("{query}: accepted")),
                Err(e) if !e.to_string().contains("'ck'") => {
                    wrong.push(format!("{query}: does not name ck: {e}"))
                }
                Err(_) => {}
            }
        }
        let left = run("MATCH (n:Item {pk: 1}) RETURN n.ck, n.v")
            .await
            .unwrap();
        let left: Vec<String> = left.rows.iter().map(|r| format!("{r:?}")).collect();
        if left.len() != 2 {
            wrong.push(format!("rows of partition 1 afterwards: {left:?}"));
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }
}

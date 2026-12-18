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

//! Expand executor: traverses graph patterns via the adjacency index.
//!
//! Executes a `PhysicalPlan::Expand` by:
//! 1. Looking up anchor candidates via native/secondary keys, a range stream,
//!    or a registered virtual table
//! 2. For each hop, reading the adjacency index to find neighbors
//! 3. Building a `GraphResult` with columns from the return clause
//!
//! Correctness: keyed anchors read only their adjacency partition, and hop
//! frontiers stop at the configured fan-out bound without a duplicate neighbor
//! vector.
//! Last revised: 2026-11-03
//! Last changed: Preserve scoped logical/physical identity in traversal, DELETE and DETACH.

use crate::executor::io::GraphWrite;
use std::sync::Arc;

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use ferrosa_cluster::consistency::ConsistencyLevel;
use ferrosa_cluster::ring::strategy::ReplicationStrategy;
use ferrosa_cluster::write_path::PartitionResultStream;
#[cfg(test)]
use ferrosa_cluster::write_path::WritePath;
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_index::IndexType;
use ferrosa_schema::{Schema, VirtualTableRegistry};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::column_layout::{ColumnLayout, PlannedRow};
use ferrosa_storage::{Mutation, TableId};
use futures::StreamExt as _;

use crate::adjacency::observer::{
    derive_adjacency_mutations, derive_adjacency_row_mutations, planned_adjacency_row,
};
use crate::adjacency::schema::{adjacency_keyspace_name, DIRECTION_IN, DIRECTION_OUT};
use crate::error::{GraphError, Result};
use crate::executor::aggregate::{create_accumulator, Accumulator};
use crate::executor::eval;
use crate::executor::result::{GraphResult, QueryStats};
use crate::executor::stream::{chain_streams, dedup_stream, stream_from_rows, RowStream};
use crate::parser::{
    CompareOp, Direction, Expr, Literal, PatternComprehensionHop, RemoveItem, ReturnClause,
    ReturnItem, SortDir, WithPipeline,
};
use crate::planner::physical::{AggregateProjection, Anchor, CreateOp, Hop, MergeOp, PhysicalPlan};
mod adjacency_write;
mod create_rel;
pub mod detach_delete;
#[cfg(test)]
use adjacency_write::is_transient_replica_lag;
use adjacency_write::{
    explicit_adjacency_for, restore_entries_shared_with_live_edges,
    write_explicit_adjacency_entries,
};

/// Maximum neighbor hydrations in flight at once within a single hop
/// (t_4ce82a3e). Bounds the concurrent storage reads a high-degree hub can
/// launch: fan-out is unbounded, in-flight work is not. Small enough that the
/// per-hop future set stays cheap, large enough to overlap read latency.
const HOP_HYDRATION_CONCURRENCY: usize = 16;

#[derive(Debug, Clone)]
struct ExpandState {
    current_key: DecoratedKey,
    bindings: HashMap<String, serde_json::Value>,
}

struct MergeWriteShape {
    key: DecoratedKey,
    clustering: Vec<u8>,
    create_cells: Vec<(u16, CellValue)>,
    /// The columns `create_cells` is numbered by.
    columns: Arc<ColumnLayout>,
    used_schema_layout: bool,
}

struct MatchedTableRow {
    key: DecoratedKey,
    clustering: Vec<u8>,
    json: serde_json::Value,
}

pub(crate) fn graph_replication_strategy(
    schema: Option<&Schema>,
    keyspace: &str,
) -> Result<ReplicationStrategy> {
    let Some(schema) = schema else {
        return Ok(ReplicationStrategy::Simple {
            replication_factor: 1,
        });
    };

    let snap = schema.snapshot();
    let Some(keyspace_meta) = snap.keyspaces.get(keyspace) else {
        return Ok(ReplicationStrategy::Simple {
            replication_factor: 1,
        });
    };

    ReplicationStrategy::try_from(&keyspace_meta.replication).map_err(|err| {
        GraphError::Validation(format!(
            "invalid replication strategy for keyspace '{keyspace}': {err}"
        ))
    })
}

/// Configuration for the graph query engine (T4 DoS limits).
#[derive(Debug, Clone)]
pub struct GraphEngineConfig {
    /// Maximum query execution time.
    pub query_timeout: Duration,
    /// Maximum number of result rows.
    ///
    /// DEPRECATED — being removed (t_4ce82a3e). This used to SILENTLY TRUNCATE
    /// the result set (`break`, no error, no flag), so a client could not tell a
    /// partial answer from a complete one. ORDER BY now spills instead of
    /// capping (see `spill`); the remaining uses are on the not-yet-converted
    /// varpath/leapfrog paths.
    pub max_result_rows: usize,
    /// Backend for spilling an unbounded ORDER BY to disk. `None` = sort in
    /// memory (unit tests, embedded use). See
    /// [`crate::executor::spill::SpillReserver`].
    pub spill: Option<std::sync::Arc<dyn crate::executor::spill::SpillReserver>>,
    /// Bytes of rows to accumulate before spilling a sorted run.
    pub spill_threshold_bytes: u64,
    /// Maximum fan-out per hop (T4: limits adjacency reads).
    pub max_fan_out_per_hop: usize,
    /// Maximum number of groups in an aggregation (FMEA F7).
    pub max_groups: usize,
    /// Maximum number of values in a `collect()` accumulator (FMEA F6).
    pub max_collect_size: usize,
    /// Maximum number of vertices visited during variable-length path BFS
    /// (threat T13, FMEA F3: DoS protection for `[*]` patterns).
    pub max_var_path_visited: usize,
}

impl Default for GraphEngineConfig {
    fn default() -> Self {
        Self {
            query_timeout: Duration::from_secs(30),
            max_result_rows: 10_000,
            spill: None,
            // 64 MiB of accumulated rows before a run is spilled — large enough
            // that ordinary queries never touch disk, small enough that a huge
            // sort stays bounded.
            spill_threshold_bytes: 64 * 1024 * 1024,
            max_fan_out_per_hop: 10_000,
            max_groups: 100_000,
            max_collect_size: 10_000,
            max_var_path_visited: 100_000,
        }
    }
}

/// The columns, row stream, and stats produced by [`execute_streaming`].
type StreamingPlanResult<'a> = Result<(Vec<String>, RowStream<'a>, QueryStats)>;

/// Execute a physical plan against the storage engine.
///
/// If `virtual_tables` is provided, the executor checks the registry before
/// going to storage for anchor lookups. Virtual tables (e.g. in
/// `system_observability`) return rows directly from memory.
///
/// If `schema` is provided, column names from table metadata are used to
/// map cell indices to property names (e.g., `name`, `age`) so that Cypher
/// property lookups like `a.name` resolve correctly.
///
/// Test-only buffered façade over [`execute_streaming`]: it drains the row
/// stream into a `GraphResult` so tests can compare whole results. No
/// production path collects a result; every caller consumes the stream.
#[cfg(test)]
pub async fn execute(
    plan: PhysicalPlan,
    write_path: &dyn GraphWrite,
    keyspace: &str,
    config: &GraphEngineConfig,
    virtual_tables: Option<&VirtualTableRegistry>,
    schema: Option<&Schema>,
) -> Result<GraphResult> {
    let (columns, rows_stream, stats) =
        execute_streaming(plan, write_path, keyspace, config, virtual_tables, schema).await?;
    // `usize::MAX`, deliberately NOT `config.max_result_rows`: `execute` has
    // never applied a global row cap. The caps live inside individual operators
    // (leapfrog, the virtual-table anchor, projection), and a UNION of capped
    // arms may legitimately return more than `max_result_rows` rows today.
    // Capping here would silently truncate results that currently come back in
    // full — a behavior change, and a silent one.
    crate::executor::stream::collect_to_graph_result(columns, rows_stream, stats, usize::MAX).await
}

/// Streaming entry point: the projected column names, a pull-based row stream,
/// and the query's [`QueryStats`].
///
/// This is the ONLY executor entry point production code uses; there is no
/// buffered `GraphResult` path (the `execute` façade is test-only).
///
/// # What streams
///
/// - `Subscribe` — passthrough to the inner plan.
/// - `Union` — concatenation via [`chain_streams`]; without `ALL`, a
///   first-seen [`dedup_stream`] on pull. A later arm is never polled until the
///   earlier arms are drained (its setup still runs eagerly, for the stats).
/// - `ReturnOnly`, `Unwind` without ORDER BY — produced on pull.
/// - `Expand` — the anchor scan's states go to a spill-backed run and are
///   pulled back one at a time by the hops and the projection; an ORDER BY
///   spills and streams its merge.
/// - `WcoJoin`, `ExpandVarLength` — their accumulators spill and the merge is
///   consumed on pull.
///
/// # What completes at setup
///
/// Writes (`CreateNodes`, `MergeUpsert`, `SetProperties`, `RemoveProperties`,
/// `DeleteNodes`) and `Aggregate` finish their work before returning — a write
/// must never be half-applied by a consumer that stops pulling. SET / REMOVE /
/// DELETE read their whole match set into a spill-backed run BEFORE the first
/// write (no Halloween re-match), and SET's RETURN rows stream back from a
/// spill-backed accumulator.
///
/// # Stats
///
/// `QueryStats` is returned alongside the stream rather than after it, so every
/// operator finishes the work its stats count (scans, hops, writes) before
/// this function returns; only projection and spill replay happen on pull.
pub async fn execute_streaming<'a>(
    plan: PhysicalPlan,
    write_path: &'a dyn GraphWrite,
    keyspace: &'a str,
    config: &'a GraphEngineConfig,
    virtual_tables: Option<&'a VirtualTableRegistry>,
    schema: Option<&'a Schema>,
) -> StreamingPlanResult<'a> {
    execute_streaming_inner(plan, write_path, keyspace, config, virtual_tables, schema).await
}

/// Owned handles for one query execution — the same inputs
/// [`execute_streaming`] borrows, held by value.
///
/// # Why this exists
///
/// [`execute_streaming`] returns a `RowStream<'a>` that borrows its inputs. That
/// is exactly what we want inside the executor (no per-row clones), and exactly
/// what a *transport* cannot use: an HTTP response body outlives the handler
/// frame, so `axum::body::Body::from_stream` demands `Stream + Send + 'static`.
///
/// Two concrete borrows blocked it. `arc_swap::ArcSwap::load()` yields a `Guard`
/// that is a local of the calling frame, and `Schema::snapshot()` /
/// `Schema::virtual_tables()` borrow the `Arc<Schema>` the caller is holding.
/// Both have owned counterparts (`load_full()`, `virtual_tables_arc()`, an
/// `Arc<Schema>` clone), which is what this struct collects.
///
/// This is a wrapper, not a second executor: [`execute_streaming_owned`] calls
/// straight through to [`execute_streaming`]. There is one dispatch.
pub struct OwnedExecCtx {
    /// From `ArcSwap::load_full()`, not `load()` — an owned `Arc`, not a `Guard`.
    pub write_path: std::sync::Arc<dyn GraphWrite>,
    /// Owned copy of the caller's `&str`.
    pub keyspace: String,
    /// Owned config; `GraphEngineConfig` is small and `Clone`.
    pub config: std::sync::Arc<GraphEngineConfig>,
    /// From `Schema::virtual_tables_arc()`, not `virtual_tables()`.
    pub virtual_tables: Option<std::sync::Arc<VirtualTableRegistry>>,
    /// An `Arc<Schema>` clone, not a `&Schema`.
    pub schema: Option<std::sync::Arc<Schema>>,
}

/// One item of the internal owned execution generator.
///
/// The generator has to deliver the columns and stats *through* the stream
/// (they are produced inside it, where the borrows of the owned context live),
/// so the first item is the head and every later item is a row.
/// [`execute_streaming_owned`] peels the head back off, which is why this type
/// never escapes the module.
enum OwnedStreamItem {
    Head(Vec<String>, QueryStats),
    Row(crate::executor::stream::RowVals),
}

/// [`execute_streaming`] with owned handles: the row stream is `'static`, so it
/// can be handed to a response body that outlives this frame.
///
/// # Error timing (this is a transport-visible contract)
///
/// A failure raised while *setting up* the execution — validation, a fallback
/// plan's whole buffered execution, the first storage read — comes back as
/// `Err` from this function, before the caller has written a byte. That is what
/// lets the HTTP layer still choose a status code.
///
/// A failure raised *after* the first row has been yielded can only appear as an
/// `Err` item on the stream. A transport must abort the body there; the status
/// line is already on the wire.
///
/// # Laziness
///
/// Unchanged from [`execute_streaming`]: whatever streams there streams here,
/// and whatever falls back to a buffered `GraphResult` there falls back here.
/// Wrapping does not convert an operator.
pub async fn execute_streaming_owned(
    plan: PhysicalPlan,
    ctx: OwnedExecCtx,
) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
    use futures::StreamExt as _;

    let mut items = Box::pin(owned_stream_items(plan, ctx));

    // Drive the generator up to (and including) the head. This is what runs
    // setup, so a setup error is returned as `Err` rather than becoming the
    // stream's first item.
    let (columns, stats) = match items.next().await {
        Some(Ok(OwnedStreamItem::Head(columns, stats))) => (columns, stats),
        Some(Ok(OwnedStreamItem::Row(_))) => {
            return Err(GraphError::Internal(
                "owned execution stream yielded a row before its head".to_string(),
            ))
        }
        Some(Err(e)) => return Err(e),
        None => {
            return Err(GraphError::Internal(
                "owned execution stream ended before its head".to_string(),
            ))
        }
    };

    let rows: RowStream<'static> = Box::pin(items.map(|item| match item {
        Ok(OwnedStreamItem::Row(row)) => Ok(row),
        // Fail loud rather than drop: a second head would mean the generator
        // below was restructured and this peel is now wrong.
        Ok(OwnedStreamItem::Head(..)) => Err(GraphError::Internal(
            "owned execution stream yielded a second head".to_string(),
        )),
        Err(e) => Err(e),
    }));

    Ok((columns, rows, stats))
}

/// The owned execution generator.
///
/// `ctx` is *moved into* the async generator, so the `&ctx.write_path` /
/// `&ctx.keyspace` / `&ctx.config` borrows [`execute_streaming`] needs are
/// borrows of the generator's own locals — legal to hold across yield points,
/// and invisible from outside. That is what turns a `RowStream<'a>` into a
/// `'static` one without cloning per row, spawning a task, or duplicating the
/// executor.
fn owned_stream_items(
    plan: PhysicalPlan,
    ctx: OwnedExecCtx,
) -> impl futures::Stream<Item = Result<OwnedStreamItem>> + Send + 'static {
    use futures::StreamExt as _;

    async_stream::stream! {
        let started = execute_streaming(
            plan,
            &ctx.write_path,
            &ctx.keyspace,
            &ctx.config,
            ctx.virtual_tables.as_deref(),
            ctx.schema.as_deref(),
        )
        .await;

        let (columns, mut rows, stats) = match started {
            Ok(started) => started,
            Err(e) => {
                yield Err(e);
                return;
            }
        };

        yield Ok(OwnedStreamItem::Head(columns, stats));

        while let Some(row) = rows.next().await {
            match row {
                Ok(row) => yield Ok(OwnedStreamItem::Row(row)),
                Err(e) => {
                    // Surface and stop: continuing past an error would emit a
                    // short result that looks complete.
                    yield Err(e);
                    return;
                }
            }
        }
    }
}

/// Boxed body of [`execute_streaming`].
///
/// `Subscribe` and `Union` recurse into it, so the future has to be type-erased.
fn execute_streaming_inner<'a>(
    plan: PhysicalPlan,
    write_path: &'a dyn GraphWrite,
    keyspace: &'a str,
    config: &'a GraphEngineConfig,
    virtual_tables: Option<&'a VirtualTableRegistry>,
    schema: Option<&'a Schema>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = StreamingPlanResult<'a>> + Send + 'a>> {
    Box::pin(async move {
        let start = Instant::now();

        match plan {
            // --- converted: streams for real ---------------------------------
            PhysicalPlan::Subscribe { inner, .. } => {
                // The initial snapshot IS the inner plan's result. Passthrough,
                // including the inner plan's own `start` for `execution_ms`,
                // exactly as the buffered path's recursive `execute` call did.
                execute_streaming_inner(
                    *inner,
                    write_path,
                    keyspace,
                    config,
                    virtual_tables,
                    schema,
                )
                .await
            }
            PhysicalPlan::Union { arms, all } => {
                let mut columns: Option<Vec<String>> = None;
                let mut stats = QueryStats::default();
                let mut arm_streams: Vec<RowStream<'a>> = Vec::with_capacity(arms.len());
                for arm in arms {
                    let (arm_columns, arm_stream, arm_stats) = execute_streaming_inner(
                        arm,
                        write_path,
                        keyspace,
                        config,
                        virtual_tables,
                        schema,
                    )
                    .await?;
                    if let Some(existing) = &columns {
                        if existing != &arm_columns {
                            return Err(GraphError::Validation(
                                "UNION arms must return identical columns".to_string(),
                            ));
                        }
                    } else {
                        columns = Some(arm_columns);
                    }
                    stats.vertices_read += arm_stats.vertices_read;
                    stats.edges_read += arm_stats.edges_read;
                    stats.vertices_written += arm_stats.vertices_written;
                    stats.vertices_deleted += arm_stats.vertices_deleted;
                    // `edges_deleted` is NOT summed here. That omission is
                    // carried over verbatim from the buffered UNION: fixing it
                    // would change what a `UNION` over DELETE arms reports, so
                    // it is out of scope for a behavior-preserving scaffold.
                    arm_streams.push(arm_stream);
                }
                stats.execution_ms = start.elapsed().as_millis() as u64;
                let rows = chain_streams(arm_streams);
                // `UNION` without ALL: first-seen dedup on pull, the same
                // order the drained `retain` produced.
                let rows = if all { rows } else { dedup_stream(rows) };
                Ok((columns.unwrap_or_default(), rows, stats))
            }
            PhysicalPlan::ReturnOnly { return_clause } => {
                Ok(return_only_stream(return_clause, start))
            }
            PhysicalPlan::Expand {
                anchor,
                hops,
                optional_hops,
                post_filters,
                with_pipeline,
                return_clause,
            } => {
                execute_expand_streaming(
                    ExpandParts {
                        anchor,
                        hops,
                        optional_hops,
                        post_filters,
                        with_pipeline,
                        return_clause,
                    },
                    ExpandCtx {
                        write_path,
                        keyspace,
                        config,
                        virtual_tables,
                        schema,
                        start,
                    },
                )
                .await
            }

            // Worst-case-optimal join. Its accumulator already spilled while
            // accumulating; routing it here is what lets the spill survive to
            // the transport instead of being collected back into a Vec by the
            // fallback below.
            PhysicalPlan::WcoJoin {
                plan,
                return_clause,
            } => {
                super::leapfrog::execute_wco_join_streaming(
                    write_path,
                    keyspace,
                    &plan,
                    &return_clause,
                    config,
                    start,
                    virtual_tables,
                    schema,
                )
                .await
            }

            // Variable-length path. Its ORDER BY sink spills while the rows
            // are produced; routing it here is what lets the merge reach the
            // transport on pull instead of being collected by the fallback.
            PhysicalPlan::ExpandVarLength {
                anchor,
                hop,
                min_hops,
                max_hops,
                return_clause,
            } => {
                super::varpath::execute_var_length_streaming(
                    write_path,
                    keyspace,
                    &anchor,
                    &hop,
                    min_hops,
                    max_hops,
                    &return_clause,
                    config,
                    start,
                    virtual_tables,
                    schema,
                )
                .await
            }

            // --- write and blocking operators: complete at setup -------------
            //
            // These finish their work before returning (a write must not be
            // half-applied by a consumer that stops pulling), so their result
            // is handed back as an already-produced stream.
            PhysicalPlan::Unwind {
                expr,
                var,
                with_pipeline,
                return_clause,
            } => execute_unwind(&expr, &var, with_pipeline.as_ref(), return_clause, start),
            PhysicalPlan::CreateNodes {
                creates,
                return_clause,
            } => Ok(produced(
                execute_create(
                    write_path,
                    &creates,
                    return_clause.as_ref(),
                    config,
                    start,
                    schema,
                )
                .await?,
            )),
            PhysicalPlan::CreateRelationships {
                return_clause,
                parts,
                filter,
                rels,
                endpoint_tables,
            } => {
                create_rel::execute_match_create(
                    parts,
                    create_rel::MatchCreate {
                        return_clause: return_clause.as_ref(),
                        filter: filter.as_ref(),
                        rels: &rels,
                        endpoint_tables: &endpoint_tables,
                    },
                    ExpandCtx {
                        write_path,
                        keyspace,
                        config,
                        virtual_tables,
                        schema,
                        start,
                    },
                )
                .await
            }
            PhysicalPlan::SetProperties {
                expand,
                assignments,
                variable_tables,
                return_clause,
            } => {
                execute_set(
                    write_path,
                    *expand,
                    keyspace,
                    &assignments,
                    &variable_tables,
                    return_clause.as_ref(),
                    config,
                    virtual_tables,
                    start,
                    schema,
                )
                .await
            }
            PhysicalPlan::RemoveProperties {
                return_clause,
                expand,
                items,
                variable_tables,
            } => {
                execute_remove(
                    return_clause.as_ref(),
                    write_path,
                    *expand,
                    keyspace,
                    &items,
                    &variable_tables,
                    config,
                    virtual_tables,
                    start,
                    schema,
                )
                .await
            }
            PhysicalPlan::DeleteNodes {
                return_clause,
                expand,
                variables,
                detach,
                variable_tables,
            } => Ok(produced(
                execute_delete(
                    return_clause.as_ref(),
                    write_path,
                    *expand,
                    keyspace,
                    &variables,
                    detach,
                    config,
                    virtual_tables,
                    start,
                    schema,
                    &variable_tables,
                )
                .await?,
            )),
            PhysicalPlan::Aggregate {
                inner,
                group_keys,
                projections,
                return_clause,
            } => Ok(produced(
                execute_aggregate(
                    write_path,
                    keyspace,
                    *inner,
                    &group_keys,
                    &projections,
                    &return_clause,
                    config,
                    start,
                    virtual_tables,
                    schema,
                )
                .await?,
            )),
            PhysicalPlan::MergeUpsert {
                merges,
                set_clause,
                return_clause,
            } => Ok(produced(
                execute_merge(
                    write_path,
                    &merges,
                    &set_clause,
                    return_clause.as_ref(),
                    config,
                    start,
                    schema,
                )
                .await?,
            )),
        }
    })
}

/// `RETURN <exprs>` with no MATCH: at most one row, built on pull.
///
/// The buffered form projected the row, ran `sort_rows`, then
/// `rows.truncate(limit)`. Streaming, the truncate is a `take`, so `LIMIT 0`
/// short-circuits before the projection is evaluated at all. `ORDER BY` is
/// dropped on purpose: sorting a one-row result is the identity.
fn return_only_stream<'a>(
    return_clause: ReturnClause,
    start: Instant,
) -> (Vec<String>, RowStream<'a>, QueryStats) {
    use futures::StreamExt as _;

    let columns = build_columns(&return_clause);
    let limit = return_clause
        .limit
        .map(|limit| limit.max(0) as usize)
        .unwrap_or(usize::MAX);
    let row =
        futures::stream::once(
            async move { eval_return_items(&return_clause.items, &HashMap::new()) },
        );
    let stats = QueryStats {
        vertices_read: 0,
        edges_read: 0,
        vertices_written: 0,
        vertices_deleted: 0,
        edges_deleted: 0,
        execution_ms: start.elapsed().as_millis() as u64,
    };
    (
        columns,
        Box::pin(row.skip(return_clause.skip).take(limit)),
        stats,
    )
}

/// Present an operator result that is already complete (a write, or a
/// blocking operator that finished at setup) in the streaming shape.
fn produced<'a>(result: GraphResult) -> (Vec<String>, RowStream<'a>, QueryStats) {
    (result.columns, stream_from_rows(result.rows), result.stats)
}

fn graph_filter_passes<'a>(
    expr: &'a Expr,
    write_path: &'a dyn GraphWrite,
    keyspace: &'a str,
    schema: Option<&'a Schema>,
    bindings: &'a HashMap<String, serde_json::Value>,
    current_var: &'a str,
    current_key: &'a DecoratedKey,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool>> + Send + 'a>> {
    Box::pin(async move {
        match expr {
            Expr::And(left, right) => Ok(graph_filter_passes(
                left,
                write_path,
                keyspace,
                schema,
                bindings,
                current_var,
                current_key,
            )
            .await?
                && graph_filter_passes(
                    right,
                    write_path,
                    keyspace,
                    schema,
                    bindings,
                    current_var,
                    current_key,
                )
                .await?),
            Expr::Or(left, right) => Ok(graph_filter_passes(
                left,
                write_path,
                keyspace,
                schema,
                bindings,
                current_var,
                current_key,
            )
            .await?
                || graph_filter_passes(
                    right,
                    write_path,
                    keyspace,
                    schema,
                    bindings,
                    current_var,
                    current_key,
                )
                .await?),
            Expr::Not(inner) => Ok(!graph_filter_passes(
                inner,
                write_path,
                keyspace,
                schema,
                bindings,
                current_var,
                current_key,
            )
            .await?),
            Expr::PatternPredicate {
                start_var,
                hops,
                negated,
            } => {
                let exists = pattern_predicate_exists(
                    write_path,
                    keyspace,
                    schema,
                    bindings,
                    current_var,
                    current_key,
                    start_var,
                    hops,
                )
                .await?;
                Ok(if *negated { !exists } else { exists })
            }
            _ => eval::filter_passes(expr, bindings),
        }
    })
}

#[allow(clippy::too_many_arguments)]
async fn pattern_predicate_exists(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    schema: Option<&Schema>,
    bindings: &HashMap<String, serde_json::Value>,
    current_var: &str,
    current_key: &DecoratedKey,
    start_var: &str,
    hops: &[crate::parser::PatternPredicateHop],
) -> Result<bool> {
    if hops.is_empty() {
        return Ok(bindings.contains_key(start_var));
    }
    if start_var != current_var {
        return Err(GraphError::Validation(format!(
            "pattern predicate start variable `{start_var}` is not bound at this point"
        )));
    }

    let adj_ks = adjacency_keyspace_name(keyspace);
    let adj_table_id = TableId::new(&adj_ks, "adjacency");
    let mut frontier = vec![current_key.clone()];

    for (hop_index, hop) in hops.iter().enumerate() {
        let mut next_frontier = Vec::new();
        for vertex_key in &frontier {
            let mut source_keys = vec![vertex_key.clone()];
            let hex_candidate = DecoratedKey::new(ferrosa_common::PartitionKey::new(
                hex::encode(vertex_key.key.as_bytes()).into_bytes(),
            ));
            source_keys.push(hex_candidate);
            if hop_index == 0 {
                if let Some(serde_json::Value::Object(obj)) = bindings.get(start_var) {
                    for (name, value) in obj {
                        if name == "id" || name.ends_with("_id") {
                            if let serde_json::Value::String(s) = value {
                                let candidate = DecoratedKey::new(
                                    ferrosa_common::PartitionKey::new(s.as_bytes().to_vec()),
                                );
                                if !source_keys
                                    .iter()
                                    .any(|key| key.key.as_bytes() == candidate.key.as_bytes())
                                {
                                    source_keys.push(candidate);
                                }
                            }
                        }
                    }
                }
            }
            // The adjacency and edge tables are keyed by source vertex for outgoing traversals.
            // Direction::Both can use that same outgoing index here; incoming-only predicates
            // need a reverse adjacency/edge index before they can be efficient.
            if matches!(hop.direction, Direction::In) {
                return Err(GraphError::Validation(
                    "incoming pattern predicates require a reverse adjacency index".into(),
                ));
            }

            let mut neighbor_ids = Vec::new();
            for source_key in &source_keys {
                if let Some(partition) = write_path.read(&adj_table_id, source_key).await? {
                    for row in &partition.rows {
                        if let Some(neighbor_id) = traversable_neighbor_id(
                            row,
                            hop.rel_type.as_deref(),
                            Some(DIRECTION_OUT),
                        ) {
                            neighbor_ids.push(neighbor_id);
                        }
                    }
                }
            }

            // Indexed fallback: if derived adjacency rows are unavailable, read the
            // relationship table partition for this source vertex. This is still a
            // primary-key lookup, not a full edge-table scan.
            if neighbor_ids.is_empty() {
                if let (Some(schema_ref), Some(rel_type)) = (schema, hop.rel_type.as_ref()) {
                    if let Some(edge_meta) =
                        resolve_table_by_graph_label(schema_ref, keyspace, rel_type)
                    {
                        if edge_meta
                            .extensions
                            .get("graph.type")
                            .is_some_and(|graph_type| graph_type == "edge")
                        {
                            let edge_tid = TableId::new(&edge_meta.keyspace, &edge_meta.name);
                            let strategy = graph_replication_strategy(schema, &edge_meta.keyspace)?;
                            for source_key in &source_keys {
                                if let Some(edge_partition) = write_path
                                    .pk_read(
                                        &edge_tid,
                                        source_key,
                                        ConsistencyLevel::One,
                                        &strategy,
                                    )
                                    .await?
                                {
                                    for row in &edge_partition.rows {
                                        if let Some(components) = decode_clustering_components(
                                            &row.clustering,
                                            edge_meta.clustering_key.len(),
                                        ) {
                                            if let Some(dst) = components.first() {
                                                neighbor_ids.push(dst.clone());
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            for neighbor_id in neighbor_ids {
                let neighbor_key =
                    DecoratedKey::new(ferrosa_common::PartitionKey::new(neighbor_id.clone()));

                if let Some(target_label) = &hop.target_label {
                    let Some(schema_ref) = schema else {
                        return Err(GraphError::Validation(
                            "pattern predicate label filters require schema metadata".into(),
                        ));
                    };
                    let Some(target_meta) =
                        resolve_table_by_graph_label(schema_ref, keyspace, target_label)
                    else {
                        return Err(GraphError::Validation(format!(
                            "unknown graph label in pattern predicate: {target_label}"
                        )));
                    };
                    let target_tid = TableId::new(&target_meta.keyspace, &target_meta.name);
                    let matched = find_vertex_match(
                        write_path,
                        &target_tid,
                        &target_meta,
                        &HashMap::new(),
                        &neighbor_id,
                        hop.target_props.as_slice(),
                        "_pattern_predicate_target",
                        schema,
                    )
                    .await?;
                    if matched.is_none() {
                        continue;
                    }
                }

                next_frontier.push(neighbor_key);
            }
        }
        if next_frontier.is_empty() {
            return Ok(false);
        }
        next_frontier.sort_by(|a, b| a.key.as_bytes().cmp(b.key.as_bytes()));
        next_frontier.dedup_by(|a, b| a.key.as_bytes() == b.key.as_bytes());
        frontier = next_frontier;
    }

    Ok(!frontier.is_empty())
}

/// Whether an expression (or any sub-expression) is a pattern comprehension,
/// which requires graph-aware evaluation during projection.
fn expr_has_pattern_comprehension(expr: &Expr) -> bool {
    match expr {
        Expr::PatternComprehension { .. } => true,
        Expr::Function { args, .. } | Expr::List(args) => {
            args.iter().any(expr_has_pattern_comprehension)
        }
        Expr::Distinct(e) | Expr::Not(e) | Expr::IsNull(e) | Expr::IsNotNull(e) => {
            expr_has_pattern_comprehension(e)
        }
        Expr::Comparison { left, right, .. }
        | Expr::Arithmetic { left, right, .. }
        | Expr::And(left, right)
        | Expr::Or(left, right)
        | Expr::In {
            value: left,
            list: right,
        }
        | Expr::Index {
            target: left,
            index: right,
        } => expr_has_pattern_comprehension(left) || expr_has_pattern_comprehension(right),
        Expr::ListPredicate {
            list, predicate, ..
        } => expr_has_pattern_comprehension(list) || expr_has_pattern_comprehension(predicate),
        Expr::ListComprehension {
            list,
            filter,
            projection,
            ..
        } => {
            expr_has_pattern_comprehension(list)
                || filter
                    .as_deref()
                    .is_some_and(expr_has_pattern_comprehension)
                || projection
                    .as_deref()
                    .is_some_and(expr_has_pattern_comprehension)
        }
        Expr::Map(props) => props.iter().any(|(_, e)| expr_has_pattern_comprehension(e)),
        Expr::MapProjection { selectors, .. } => selectors.iter().any(|s| match s {
            crate::parser::MapProjectionSelector::Literal { value, .. } => {
                expr_has_pattern_comprehension(value)
            }
            _ => false,
        }),
        Expr::Slice { target, start, end } => {
            expr_has_pattern_comprehension(target)
                || start.as_deref().is_some_and(expr_has_pattern_comprehension)
                || end.as_deref().is_some_and(expr_has_pattern_comprehension)
        }
        Expr::Var(_)
        | Expr::Property { .. }
        | Expr::Literal(_)
        | Expr::Parameter(_)
        | Expr::PatternPredicate { .. } => false,
    }
}

/// Evaluate a RETURN/projection expression with graph context.
///
/// Pattern comprehensions need to traverse edges, so they cannot be handled by
/// the pure-binding [`eval::eval_expr`]. This function intercepts them (and any
/// nesting that contains them) and delegates everything else to `eval_expr`.
#[allow(clippy::too_many_arguments)]
fn graph_eval_expr<'a>(
    expr: &'a Expr,
    write_path: &'a dyn GraphWrite,
    keyspace: &'a str,
    schema: Option<&'a Schema>,
    bindings: &'a HashMap<String, serde_json::Value>,
    current_var: &'a str,
    current_key: &'a DecoratedKey,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<serde_json::Value>> + Send + 'a>> {
    Box::pin(async move {
        match expr {
            Expr::PatternComprehension {
                start_var,
                hops,
                filter,
                projection,
            } => {
                eval_pattern_comprehension(
                    write_path,
                    keyspace,
                    schema,
                    bindings,
                    current_var,
                    current_key,
                    start_var,
                    hops,
                    filter.as_deref(),
                    projection,
                )
                .await
            }
            Expr::Function { name, args }
                if name.eq_ignore_ascii_case("size")
                    && matches!(args.as_slice(), [Expr::PatternComprehension { .. }]) =>
            {
                let result = graph_eval_expr(
                    &args[0],
                    write_path,
                    keyspace,
                    schema,
                    bindings,
                    current_var,
                    current_key,
                )
                .await?;
                Ok(serde_json::json!(result.as_array().map(Vec::len)))
            }
            // No graph-aware sub-evaluation needed for other expression kinds.
            _ => eval::eval_expr(expr, bindings),
        }
    })
}

/// Evaluate a pattern comprehension `[ (start)-[:R]->(m) WHERE p | proj ]`.
///
/// Traverses a single hop from the already-bound `start_var`, binds each
/// matched target node to its variable, applies the optional `filter`, and
/// collects the `projection` per surviving match into a list.
///
/// Multi-hop comprehensions are not yet supported and fail loud rather than
/// returning a partial/wrong list.
#[allow(clippy::too_many_arguments)]
async fn eval_pattern_comprehension(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    schema: Option<&Schema>,
    bindings: &HashMap<String, serde_json::Value>,
    current_var: &str,
    current_key: &DecoratedKey,
    start_var: &str,
    hops: &[PatternComprehensionHop],
    filter: Option<&Expr>,
    projection: &Expr,
) -> Result<serde_json::Value> {
    if hops.len() != 1 {
        return Err(GraphError::Validation(
            "multi-hop pattern comprehensions are not yet supported".into(),
        ));
    }
    if start_var != current_var {
        return Err(GraphError::Validation(format!(
            "pattern comprehension start variable `{start_var}` is not bound at this point"
        )));
    }
    let hop = &hops[0];
    let inferred_label = if hop.target_label.is_none() && !matches!(hop.direction, Direction::Both)
    {
        schema
            .zip(hop.rel_type.as_deref())
            .and_then(|(schema, kind)| resolve_table_by_graph_label(schema, keyspace, kind))
            .and_then(|meta| {
                meta.extensions
                    .get(if matches!(hop.direction, Direction::In) {
                        "graph.source_label"
                    } else {
                        "graph.target_label"
                    })
                    .cloned()
            })
    } else {
        None
    };
    let neighbor_ids = comprehension_neighbor_ids(
        write_path,
        keyspace,
        schema,
        current_key,
        hop.direction,
        hop.rel_type.as_deref(),
    )
    .await?;

    let mut out = Vec::new();
    for neighbor_id in neighbor_ids {
        let target_json = resolve_target_node_json(
            write_path,
            keyspace,
            schema,
            &neighbor_id,
            hop.target_label.as_deref().or(inferred_label.as_deref()),
            hop.target_props.as_slice(),
            hop.target_var.as_deref().unwrap_or("_comprehension_target"),
        )
        .await?;
        let Some(target_json) = target_json else {
            continue;
        };

        let mut scoped = bindings.clone();
        if let Some(target_var) = &hop.target_var {
            scoped.insert(target_var.clone(), target_json);
        }
        if let Some(pred) = filter {
            if !eval::filter_passes(pred, &scoped)? {
                continue;
            }
        }
        out.push(eval::eval_expr(projection, &scoped)?);
    }
    Ok(serde_json::Value::Array(out))
}

/// Collect neighbor vertex ids for a source vertex over an optional
/// relationship type, using the adjacency index with an edge-table fallback.
async fn comprehension_neighbor_ids(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    schema: Option<&Schema>,
    source_key: &DecoratedKey,
    direction: Direction,
    rel_type: Option<&str>,
) -> Result<Vec<Vec<u8>>> {
    let adj_ks = adjacency_keyspace_name(keyspace);
    let adj_table_id = TableId::new(&adj_ks, "adjacency");

    let hex_candidate = DecoratedKey::new(PartitionKey::new(
        hex::encode(source_key.key.as_bytes()).into_bytes(),
    ));
    let source_keys = [source_key.clone(), hex_candidate];

    let mut neighbor_ids = Vec::new();
    for key in &source_keys {
        if let Some(partition) = write_path.read(&adj_table_id, key).await? {
            for row in &partition.rows {
                if let Some(neighbor_id) =
                    traversable_neighbor_id(row, rel_type, expected_adjacency_direction(direction))
                {
                    neighbor_ids.push(neighbor_id);
                }
            }
        }
    }

    if neighbor_ids.is_empty() && !matches!(direction, Direction::In) {
        if let (Some(schema_ref), Some(rel_type)) = (schema, rel_type) {
            if let Some(edge_meta) = resolve_table_by_graph_label(schema_ref, keyspace, rel_type) {
                if edge_meta
                    .extensions
                    .get("graph.type")
                    .is_some_and(|graph_type| graph_type == "edge")
                {
                    let edge_tid = TableId::new(&edge_meta.keyspace, &edge_meta.name);
                    let strategy = graph_replication_strategy(schema, &edge_meta.keyspace)?;
                    for key in &source_keys {
                        if let Some(edge_partition) = write_path
                            .pk_read(&edge_tid, key, ConsistencyLevel::One, &strategy)
                            .await?
                        {
                            for row in &edge_partition.rows {
                                if let Some(components) = decode_clustering_components(
                                    &row.clustering,
                                    edge_meta.clustering_key.len(),
                                ) {
                                    if let Some(dst) = components.first() {
                                        neighbor_ids.push(dst.clone());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(neighbor_ids)
}

/// Load a neighbor vertex's properties as JSON, honoring an optional label and
/// inline property filter. Returns `None` when the label is missing or the
/// inline filter does not match.
async fn resolve_target_node_json(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    schema: Option<&Schema>,
    neighbor_id: &[u8],
    target_label: Option<&str>,
    target_props: &[(String, Expr)],
    var_name: &str,
) -> Result<Option<serde_json::Value>> {
    let Some(target_label) = target_label else {
        // Unlabeled target: expose the neighbor id (hex) when we cannot resolve
        // a concrete row, so projections like `| id(m)` still work.
        return Ok(Some(serde_json::Value::String(hex::encode(neighbor_id))));
    };
    let Some(schema_ref) = schema else {
        return Err(GraphError::Validation(
            "pattern comprehension label filters require schema metadata".into(),
        ));
    };
    let Some(target_meta) = resolve_table_by_graph_label(schema_ref, keyspace, target_label) else {
        return Err(GraphError::Validation(format!(
            "unknown graph label in pattern comprehension: {target_label}"
        )));
    };
    let target_tid = TableId::new(&target_meta.keyspace, &target_meta.name);
    let matched = find_vertex_match(
        write_path,
        &target_tid,
        &target_meta,
        &HashMap::new(),
        neighbor_id,
        target_props,
        var_name,
        schema,
    )
    .await?;
    Ok(matched.map(|m| m.json))
}

fn execute_unwind(
    expr: &Expr,
    var: &str,
    with_pipeline: Option<&WithPipeline>,
    return_clause: ReturnClause,
    start: Instant,
) -> StreamingPlanResult<'static> {
    use futures::StreamExt as _;

    let value = eval::eval_expr(expr, &HashMap::new())?;
    let values = match value {
        serde_json::Value::Array(values) => values,
        serde_json::Value::Null => Vec::new(),
        other => {
            return Err(GraphError::Validation(format!(
                "UNWIND expects a list expression, got {other:?}"
            )))
        }
    };
    // The list is a literal of the query itself, so these states are bounded
    // by the request, not by stored data.
    let mut states: Vec<ExpandState> = Vec::with_capacity(values.len());
    for value in values {
        states.push(ExpandState {
            current_key: DecoratedKey::new(PartitionKey::new(Vec::new())),
            bindings: HashMap::from([(var.to_string(), value)]),
        });
    }
    if let Some(with_pipeline) = with_pipeline {
        states = apply_with_pipeline(states, with_pipeline)?;
    }

    let columns = build_columns(&return_clause);
    let stats = QueryStats {
        execution_ms: start.elapsed().as_millis() as u64,
        ..QueryStats::default()
    };

    // ORDER BY must see every row before any row is final, so it stays a
    // pipeline-breaker over the (query-bounded) UNWIND list. Without it,
    // projection and LIMIT stream: rows are produced on pull and `take(limit)`
    // stops pulling.
    if return_clause.order_by.is_empty() {
        let limit = match return_clause.limit {
            Some(l) => l.max(0) as usize,
            None => usize::MAX,
        };
        let rows: RowStream<'static> = Box::pin(
            futures::stream::iter(states)
                .skip(return_clause.skip)
                .map(move |state| eval_return_items(&return_clause.items, &state.bindings))
                .take(limit),
        );
        return Ok((columns, rows, stats));
    }
    let mut rows = Vec::with_capacity(states.len());
    for state in &states {
        rows.push(eval_return_items(&return_clause.items, &state.bindings)?);
    }
    sort_projected_rows_by_bindings(&mut rows, &states, &return_clause)?;
    rows.drain(..return_clause.skip.min(rows.len()));
    if let Some(limit) = return_clause.limit {
        rows.truncate(limit.max(0) as usize);
    }
    Ok((columns, stream_from_rows(rows), stats))
}

/// The borrowed pieces of a `PhysicalPlan::Expand`.
#[derive(Clone, Copy)]
struct ExpandPlan<'p> {
    anchor: &'p Anchor,
    hops: &'p [Hop],
    optional_hops: &'p [Hop],
    post_filters: &'p [Expr],
    with_pipeline: Option<&'p crate::parser::WithPipeline>,
    return_clause: &'p ReturnClause,
}

/// The shared execution context an Expand runs against.
#[derive(Clone, Copy)]
struct ExpandCtx<'a> {
    write_path: &'a dyn GraphWrite,
    keyspace: &'a str,
    config: &'a GraphEngineConfig,
    virtual_tables: Option<&'a VirtualTableRegistry>,
    schema: Option<&'a Schema>,
    start: Instant,
}

/// Outcome of an Expand's state-materialization phase.
enum ExpandStates {
    /// Virtual-table anchor: `execute_virtual_anchor` produced the whole result
    /// itself. Deliberately NOT converted to streaming — its handling of
    /// `ORDER BY`/`DISTINCT` is under separate investigation, and streaming it
    /// would lock in the current behavior.
    Virtual(GraphResult),
    /// The surviving states after hops, post-filters, OPTIONAL MATCH and the
    /// WITH pipeline, plus the stats accumulated getting there.
    Materialized(Frontier, QueryStats),
}

/// A lazily pulled sequence of expand states.
type StateStream = std::pin::Pin<Box<dyn futures::Stream<Item = Result<ExpandState>> + Send>>;

/// The current set of expand states.
///
/// `Spilled` is the anchor scan's output (and anything derived from it
/// without a hop): a spill-backed run, replayed once, in scan order. It is
/// never resident as a whole. `Resident` is a hop frontier, which
/// `max_fan_out_per_hop` already bounds, or the edge-anchored initial states.
enum Frontier {
    Resident(Vec<ExpandState>),
    Spilled(StateStream),
}

impl Frontier {
    /// Pull the states one at a time, in order.
    fn into_stream(self) -> StateStream {
        match self {
            Self::Resident(states) => Box::pin(futures::stream::iter(states.into_iter().map(Ok))),
            Self::Spilled(states) => states,
        }
    }
}

/// Tests hand a plain list of states where a frontier is expected; production
/// code builds `Frontier::Resident` or `Frontier::Spilled` itself.
#[cfg(test)]
impl From<Vec<ExpandState>> for Frontier {
    fn from(states: Vec<ExpandState>) -> Self {
        Self::Resident(states)
    }
}

/// The spill layout of one expand state: its partition key (hex) and its
/// bindings (a JSON object). Bindings are MOVED into the row, never cloned.
fn state_run_columns() -> [String; 2] {
    ["__state_key".to_string(), "__state_bindings".to_string()]
}

fn encode_state(state: ExpandState) -> crate::executor::stream::RowVals {
    let key = serde_json::Value::String(hex::encode(state.current_key.key.as_bytes()));
    // Each binding moves into the spilled object; nothing is copied.
    let mut bindings = serde_json::Map::new();
    for (name, value) in state.bindings {
        bindings.insert(name, value);
    }
    vec![key, serde_json::Value::Object(bindings)]
}

/// Rebuild a state from its spilled row. The key is re-decorated with the
/// engine's partitioner (Murmur3), which is how it was decorated on read.
/// Move a spilled bindings object back into a binding map.
fn bindings_from_object(
    object: serde_json::Map<String, serde_json::Value>,
) -> HashMap<String, serde_json::Value> {
    let mut bindings = HashMap::new();
    for (name, value) in object {
        bindings.insert(name, value);
    }
    bindings
}

/// [`decode_state`] over a spilled run's item, passing a read error through.
fn decode_state_row(row: Result<crate::executor::stream::RowVals>) -> Result<ExpandState> {
    match row {
        Ok(row) => decode_state(row),
        Err(e) => Err(e),
    }
}

fn decode_state(row: crate::executor::stream::RowVals) -> Result<ExpandState> {
    let mut values = row.into_iter();
    let (Some(serde_json::Value::String(key_hex)), Some(serde_json::Value::Object(bindings)), None) =
        (values.next(), values.next(), values.next())
    else {
        return Err(GraphError::Internal(
            "spilled expand state is not [key, bindings]".to_string(),
        ));
    };
    let key = match hex::decode(&key_hex) {
        Ok(key) => key,
        Err(e) => {
            return Err(GraphError::Internal(format!(
                "spilled expand state key: {}",
                hex_error_text(&e)
            )))
        }
    };
    Ok(ExpandState {
        current_key: DecoratedKey::new(PartitionKey::new(key)),
        bindings: bindings_from_object(bindings),
    })
}

/// A spill-backed run of expand states in arrival order (see
/// [`crate::executor::spill::RowRun`]).
struct StateRun(crate::executor::spill::RowRun);

impl StateRun {
    fn new(config: &GraphEngineConfig, label: &str) -> Result<Self> {
        crate::executor::spill::RowRun::new(&state_run_columns(), config, label).map(Self)
    }

    fn append(&mut self, state: ExpandState) -> Result<()> {
        self.0.append(encode_state(state))
    }

    fn finish(self) -> Result<StateStream> {
        use futures::StreamExt as _;
        let rows = self.0.finish()?;
        Ok(Box::pin(rows.map(decode_state_row)))
    }
}

/// Whether `state` passes every predicate in `filters`.
async fn state_passes_filters(
    filters: &[Expr],
    ctx: ExpandCtx<'_>,
    anchor_var: &str,
    state: &ExpandState,
) -> Result<bool> {
    for filter in filters {
        if !graph_filter_passes(
            filter,
            ctx.write_path,
            ctx.keyspace,
            ctx.schema,
            &state.bindings,
            anchor_var,
            &state.current_key,
        )
        .await?
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A canonical text key for a binding map: entries in key order, so two maps
/// with the same contents always produce the same key. (A `HashMap`'s own
/// iteration order differs between instances.)
fn canonical_bindings_key(bindings: &HashMap<String, serde_json::Value>) -> String {
    let ordered: std::collections::BTreeMap<&String, &serde_json::Value> =
        bindings.iter().collect();
    serde_json::to_string(&ordered).unwrap_or_default()
}

/// Project one state through a WITH clause: the WITH items become the new
/// bindings, and the WITH ... WHERE decides whether it survives.
fn with_project_state(
    with_pipeline: &crate::parser::WithPipeline,
    state: ExpandState,
) -> Result<Option<ExpandState>> {
    let mut bindings = HashMap::new();
    for item in &with_pipeline.clause.items {
        let value = eval::eval_expr(&item.expr, &state.bindings)?;
        let name = match &item.alias {
            Some(alias) => alias.clone(),
            None => expr_to_column_name(&item.expr),
        };
        bindings.insert(name, value);
    }
    if let Some(where_clause) = &with_pipeline.where_clause {
        if !eval::filter_passes(where_clause, &bindings)? {
            return Ok(None);
        }
    }
    Ok(Some(ExpandState {
        current_key: state.current_key,
        bindings,
    }))
}

/// The WITH pipeline over a spilled frontier: projection, WHERE and DISTINCT
/// on pull; ORDER BY through a spill-backed sort keyed exactly as
/// [`apply_with_pipeline`] keys it (each term evaluated against the projected
/// bindings, compared with `pipeline_value_cmp`); LIMIT as `take`.
///
/// DISTINCT keeps one key per distinct projected binding, as `dedup_stream`
/// does for rows.
async fn with_pipeline_stream(
    states: StateStream,
    with_pipeline: &crate::parser::WithPipeline,
    config: &GraphEngineConfig,
) -> Result<StateStream> {
    use futures::{StreamExt as _, TryStreamExt as _};

    let projection = with_pipeline.clone();
    let mut states: StateStream = Box::pin(states.try_filter_map(move |state| {
        futures::future::ready(with_project_state(&projection, state))
    }));
    if with_pipeline.clause.distinct {
        let mut seen = HashSet::new();
        states = Box::pin(states.try_filter(move |state| {
            futures::future::ready(seen.insert(canonical_bindings_key(&state.bindings)))
        }));
    }
    let clause = &with_pipeline.clause;
    if !clause.order_by.is_empty() {
        let Some(mut sink) = crate::executor::spill::OrderBySink::new(
            &state_run_columns(),
            clause,
            config,
            "graph_with_order_by",
            crate::executor::spill::OrderSemantics::Bindings,
        )?
        else {
            return Err(GraphError::Internal(
                "WITH ORDER BY reached without an ORDER BY".to_string(),
            ));
        };
        states
            .try_for_each(|state| {
                let keyed = clause
                    .order_by
                    .iter()
                    .map(|order| eval::eval_expr(&order.expr, &state.bindings))
                    .collect::<Result<Vec<_>>>()
                    .and_then(|keys| sink.push_keyed(encode_state(state), keys));
                futures::future::ready(keyed)
            })
            .await?;
        states = Box::pin(sink.finish_stream()?.map(decode_state_row));
    }
    if let Some(limit) = clause.limit {
        states = Box::pin(states.take(limit.max(0) as usize));
    }
    Ok(states)
}

/// Owned pieces of a `PhysicalPlan::Expand`, for the streaming entry point.
///
/// Owned rather than borrowed because the projection stream outlives the
/// destructured plan: `execute_streaming` consumes the `PhysicalPlan` by value,
/// so nothing in the returned stream may borrow from it.
struct ExpandParts {
    anchor: Anchor,
    hops: Vec<Hop>,
    optional_hops: Vec<Hop>,
    post_filters: Vec<Expr>,
    with_pipeline: Option<crate::parser::WithPipeline>,
    return_clause: ReturnClause,
}

/// Execute a `PhysicalPlan::Expand`, streaming the projection when it is safe.
///
/// Phase A (which states survive) stops early for eligible bounded anchor
/// scans; the anchor states go to a spill-backed run, which the hops pull one
/// state at a time (each hop frontier stays `max_fan_out_per_hop`-bounded).
/// Phase B projects one state per pull, so a `LIMIT k` projects k states.
///
/// An `ORDER BY` projects every state into the spilling [`OrderBySink`] and
/// streams the merge; a virtual-table anchor returns
/// `execute_virtual_anchor`'s result as produced.
///
/// [`OrderBySink`]: crate::executor::spill::OrderBySink
///
/// `DISTINCT` composes as [`dedup_stream`] on top of the projection — see that
/// function for the deliberate first-seen-vs-sorted order change.
async fn execute_expand_streaming<'a>(
    parts: ExpandParts,
    ctx: ExpandCtx<'a>,
) -> StreamingPlanResult<'a> {
    let plan = ExpandPlan {
        anchor: &parts.anchor,
        hops: &parts.hops,
        optional_hops: &parts.optional_hops,
        post_filters: &parts.post_filters,
        with_pipeline: parts.with_pipeline.as_ref(),
        return_clause: &parts.return_clause,
    };

    let (states, mut stats) = match expand_to_states(plan, ctx).await? {
        ExpandStates::Virtual(result) => {
            return Ok((result.columns, stream_from_rows(result.rows), result.stats));
        }
        ExpandStates::Materialized(states, stats) => (states, stats),
    };

    // ORDER BY (with or without DISTINCT) is a pipeline breaker: no row is
    // final until every row is projected. But "must see every row" does not
    // mean "must hold every row": project each state straight INTO the
    // ORDER BY sink and stream the merged output — the full result set is
    // never resident (t_3f2f961a).
    //
    // There is no buffered fallback here any more. It used to catch an order
    // term that was not a projected column, which then sorted the whole
    // result in memory; that term now travels as a hidden sort key, so every
    // ORDER BY takes this arm.
    //
    // DISTINCT used to be excluded here because the buffered tail re-sorted by
    // debug string after the ORDER BY sort, so streaming it would have changed
    // observable behaviour. That re-sort was a bug — it discarded the query's
    // ORDER BY — and now that the buffered tail dedups without reordering, both
    // forms are first-seen order and the exclusion has nothing left to protect.
    if !parts.return_clause.order_by.is_empty() {
        let columns = build_columns(&parts.return_clause);
        let proj = ExpandProjection {
            needs_graph_projection: parts
                .return_clause
                .items
                .iter()
                .any(|item| expr_has_pattern_comprehension(&item.expr)),
            anchor_var: parts.anchor.var.clone().unwrap_or_default(),
            return_clause: parts.return_clause.clone(),
            write_path: ctx.write_path,
            keyspace: ctx.keyspace,
            schema: ctx.schema,
        };
        let sorted = order_states_stream(
            states,
            &proj,
            ctx.config,
            ctx.start,
            "graph_order_by_stream",
        )
        .await?;
        stats.execution_ms = ctx.start.elapsed().as_millis() as u64;
        return Ok((columns, sorted, stats));
    }

    let columns = build_columns(&parts.return_clause);
    let needs_graph_projection = parts
        .return_clause
        .items
        .iter()
        .any(|item| expr_has_pattern_comprehension(&item.expr));
    let tail = parts.return_clause.clone();
    // Stats are returned up front (see `execute_streaming`), so `execution_ms`
    // is measured here rather than after the last row. For a streamed Expand it
    // therefore EXCLUDES projection time, where the buffered path included it.
    // Fixing that needs the deferred stats handle, not a change here.
    stats.execution_ms = ctx.start.elapsed().as_millis() as u64;

    let ExpandParts {
        anchor,
        return_clause,
        ..
    } = parts;
    let rows = project_states_stream(
        states,
        ExpandProjection {
            return_clause,
            // Matches the buffered tail's `anchor.var.as_deref().unwrap_or("")`.
            anchor_var: anchor.var.unwrap_or_default(),
            needs_graph_projection,
            write_path: ctx.write_path,
            keyspace: ctx.keyspace,
            schema: ctx.schema,
        },
    );
    let rows = crate::executor::spill::distinct_then_limit(rows, &tail);
    Ok((columns, rows, stats))
}

/// Phase A of an Expand: anchor scan, hop traversal, post-filters, OPTIONAL
/// MATCH and the WITH pipeline — everything that decides WHICH states survive.
///
/// Shared verbatim by the buffered and streaming tails, so the two can never
/// disagree about what matched. Eligible anchor LIMITs stop scanning early; the hop loop still
/// materializes the frontier (later increments), and `max_fan_out_per_hop`
/// still guards it exactly as before.
async fn expand_to_states(plan: ExpandPlan<'_>, ctx: ExpandCtx<'_>) -> Result<ExpandStates> {
    let ExpandPlan {
        anchor,
        hops,
        optional_hops,
        post_filters,
        with_pipeline,
        return_clause,
    } = plan;
    let ExpandCtx {
        write_path,
        keyspace,
        config,
        virtual_tables,
        schema,
        start,
    } = ctx;
    let mut stats = QueryStats::default();

    // Step 1: Anchor lookup.
    // Check if the anchor table is a virtual table before going to storage.
    let is_virtual = virtual_tables
        .map(|vt| {
            vt.get(&anchor.table.keyspace, &anchor.table.table)
                .is_some()
        })
        .unwrap_or(false);

    if is_virtual {
        // Virtual table path: read rows directly from the registry.
        return execute_virtual_anchor(
            virtual_tables.expect("checked above"),
            anchor,
            return_clause,
            config,
            start,
        )
        .map(ExpandStates::Virtual);
    }

    // These operators must see the candidate set before limiting. Without
    // them, a no-hop anchor can stop as soon as enough matching rows survive.
    // Never cap anchors feeding hops: early anchors may have no matching edges.
    let limit_is_safe = return_clause.skip == 0
        && return_clause.order_by.is_empty()
        && !return_clause.distinct
        && with_pipeline.is_none()
        && post_filters.is_empty()
        && optional_hops.is_empty();
    let pushdown_cap = return_clause
        .limit
        .filter(|limit| limit_is_safe && *limit > 0)
        .map(|limit| limit as usize);
    let anchor_cap = if hops.is_empty() && limit_is_safe {
        return_clause.limit.map(|limit| limit.max(0) as usize)
    } else {
        None
    };
    if anchor_cap == Some(0) {
        return Ok(ExpandStates::Materialized(
            Frontier::Resident(Vec::new()),
            stats,
        ));
    }

    // `post_filters_pending`: WHERE predicates over hop-bound variables still
    // to apply. With no traversal hops the anchor states ARE the matched
    // pattern, so the scan applies them before a state enters the run.
    let (mut current_states, traversal_hops, post_filters_pending): (Frontier, &[Hop], bool) =
        if let Some(states) = try_edge_anchored_initial_states(
            write_path,
            anchor,
            hops,
            optional_hops,
            config.max_fan_out_per_hop,
            schema,
            &mut stats,
        )
        .await?
        {
            check_timeout(start, config.query_timeout)?;
            (Frontier::Resident(states), &hops[1..], true)
        } else {
            let anchor_meta =
                table_metadata_for(schema, &anchor.table.keyspace, &anchor.table.table);
            let mut anchor_partitions =
                stream_anchor_partitions(write_path, anchor, anchor_meta.as_ref(), schema).await?;
            check_timeout(start, config.query_timeout)?;

            // Resolve column names from schema for property mapping.
            let anchor_col_names =
                column_names_for_table(schema, &anchor.table.keyspace, &anchor.table.table);

            // Apply WHERE filters to anchor partitions using the expression evaluator.
            // Skip partitions that are fully tombstoned (no live cells in any row
            // and no live static row) — these represent deleted vertices whose
            // tombstones have not yet been purged by compaction.
            //
            // The scan is PULLED one partition at a time (t_bc5f0e6f): a partition
            // that fails the anchor predicates is dropped before the next is read,
            // so an anchor whose filters select a handful of vertices costs a
            // handful of states no matter how large the table is. `check_timeout`
            // per partition keeps the WORK bounded — deliberately a work bound, not
            // a result bound: only an eligible explicit query LIMIT stops `states`.
            //
            // The surviving states go to a spill-backed run in scan order, not a
            // `Vec`: an anchor that selects most of a large table spills past
            // `spill_threshold_bytes`, and the hops / projection pull the run back
            // one state at a time. The scan still completes here, before any
            // downstream work, so `stats` is final and a write operator above
            // this Expand never interleaves with it.
            let anchor_var = anchor.var.as_deref().unwrap_or("_anon");
            let filter_in_scan = hops.is_empty();
            let post_filter_var = anchor.var.as_deref().unwrap_or("");
            let mut run = StateRun::new(config, "graph_anchor_states")?;
            let mut kept = 0usize;
            'anchor_scan: while let Some(partition) = anchor_partitions.next().await {
                let partition = &partition?;
                stats.vertices_read += 1;
                check_timeout(start, config.query_timeout)?;
                if is_partition_dead(partition) {
                    continue;
                }

                if let Some(meta) = anchor_meta.as_ref() {
                    for row in &partition.rows {
                        if crate::adjacency::schema::row_is_deleted(row) {
                            continue;
                        }
                        let row_json = row_to_json(meta, partition, row);
                        if !prop_map_passes(anchor_var, &anchor.props, &row_json)? {
                            continue;
                        }

                        let mut bindings = HashMap::new();
                        bindings.insert(anchor_var.to_string(), row_json);
                        let current_key =
                            graph_vertex_lookup_key(meta, partition, row, &anchor.props)?;

                        let mut passes = true;
                        for filter in &anchor.filters {
                            if !graph_filter_passes(
                                filter,
                                write_path,
                                keyspace,
                                schema,
                                &bindings,
                                anchor_var,
                                &current_key,
                            )
                            .await?
                            {
                                passes = false;
                                break;
                            }
                        }
                        let state = ExpandState {
                            current_key,
                            bindings,
                        };
                        if passes
                            && (!filter_in_scan
                                || state_passes_filters(post_filters, ctx, post_filter_var, &state)
                                    .await?)
                        {
                            run.append(state)?;
                            kept += 1;
                            if anchor_cap.is_some_and(|cap| kept >= cap) {
                                break 'anchor_scan;
                            }
                        }
                    }
                } else {
                    let hex_id = hex::encode(partition.key.key.as_bytes());
                    let row_json = eval::partition_to_json(partition, &hex_id, &anchor_col_names);
                    let mut bindings = HashMap::new();
                    bindings.insert(anchor_var.to_string(), row_json);

                    let mut passes = true;
                    for filter in &anchor.filters {
                        if !graph_filter_passes(
                            filter,
                            write_path,
                            keyspace,
                            schema,
                            &bindings,
                            anchor_var,
                            &partition.key,
                        )
                        .await?
                        {
                            passes = false;
                            break;
                        }
                    }
                    let state = ExpandState {
                        current_key: partition.key.clone(),
                        bindings,
                    };
                    if passes
                        && (!filter_in_scan
                            || state_passes_filters(post_filters, ctx, post_filter_var, &state)
                                .await?)
                    {
                        run.append(state)?;
                        kept += 1;
                        if anchor_cap.is_some_and(|cap| kept >= cap) {
                            break 'anchor_scan;
                        }
                    }
                }
            }
            (Frontier::Spilled(run.finish()?), hops, !filter_in_scan)
        };

    // Step 2: For each hop, traverse adjacency index.
    let adj_ks = adjacency_keyspace_name(keyspace);
    let adj_table_id = TableId::new(&adj_ks, "adjacency");

    // t_0cc8d63e: LIMIT short-circuit. For a plain bounded expansion — no
    // ORDER BY / DISTINCT / WITH pipeline / post-MATCH WHERE / OPTIONAL MATCH
    // (each of which reorders rows or needs the full set before limiting) — the
    // first `limit` rows in expansion order are exactly the final answer. So we
    // may stop expanding (and hydrating) the LAST hop as soon as `limit` rows
    // accumulate, instead of hydrating the whole fan-out and truncating at the
    // end. Aggregates never reach this path (they use PhysicalPlan::Aggregate).
    for hop in traversal_hops.iter() {
        check_timeout(start, config.query_timeout)?;
        // LIMIT short-circuit on EVERY hop, not just the last (t_4ce82a3e
        // increment 4).
        //
        // Why an INTERMEDIATE hop may also stop at `limit`: `pushdown_cap` is
        // only set when there is no ORDER BY / DISTINCT / WITH pipeline /
        // post-MATCH WHERE / OPTIONAL MATCH (see its definition above). With all
        // of those absent, nothing between the hop loop and the projection can
        // drop or reorder a state, and the projection emits EXACTLY ONE row per
        // surviving state. So `limit` states at any hop can already produce the
        // whole answer: expanding an extra state could only ever yield rows past
        // the limit, which are discarded. Each state's own fan-out still feeds
        // the next hop — we simply stop collecting NEW states once we hold
        // enough to satisfy the limit.
        //
        // (Without the guard conditions this would be wrong: a post-filter could
        // drop a state, an ORDER BY could promote a later one, and truncating
        // early would lose rows. That is exactly why the cap is `None` then.)
        let cap_this_hop = pushdown_cap;

        let mut next_states = Vec::new();
        // The frontier is pulled one state at a time: the anchor frontier is a
        // spilled run, so it is never resident as a whole.
        let mut frontier = current_states.into_stream();
        while let Some(state) = frontier.next().await {
            let state = state?;
            let capped = expand_state_across_hop(
                write_path,
                schema,
                config,
                &adj_table_id,
                hop,
                cap_this_hop,
                &state,
                &mut next_states,
                &mut stats,
            )
            .await?;
            if capped {
                break;
            }
        }
        if let Some(cap) = cap_this_hop {
            next_states.truncate(cap);
        }
        stats.vertices_read += next_states.len();
        current_states = Frontier::Resident(next_states);
    }

    // Apply WHERE predicates that reference hop-bound variables. The required
    // pattern is now fully matched, so every variable (anchor + each hop's
    // target) is bound in each state — these predicates would wrongly filter
    // everything out if evaluated earlier at the anchor scan.
    if post_filters_pending && !post_filters.is_empty() {
        // Pending only when traversal hops ran (or the edge-anchored path
        // produced the frontier), and both leave a resident, fan-out-limited
        // frontier.
        let Frontier::Resident(states) = current_states else {
            return Err(GraphError::Internal(
                "post-MATCH filters pending over a spilled anchor frontier".to_string(),
            ));
        };
        let anchor_var = anchor.var.as_deref().unwrap_or("");
        let mut kept = Vec::with_capacity(states.len());
        for state in states {
            if state_passes_filters(post_filters, ctx, anchor_var, &state).await? {
                kept.push(state);
            }
        }
        current_states = Frontier::Resident(kept);
    }

    if !optional_hops.is_empty() {
        current_states = execute_optional_hops(
            write_path,
            keyspace,
            current_states,
            optional_hops,
            config,
            start,
            schema,
            &mut stats,
        )
        .await?;
    }

    if let Some(with_pipeline) = with_pipeline {
        current_states = match current_states {
            Frontier::Resident(states) => {
                Frontier::Resident(apply_with_pipeline(states, with_pipeline)?)
            }
            Frontier::Spilled(states) => {
                Frontier::Spilled(with_pipeline_stream(states, with_pipeline, config).await?)
            }
        };
    }

    Ok(ExpandStates::Materialized(current_states, stats))
}

/// Expand ONE frontier state across `hop`, appending its surviving neighbor
/// states to `next_states` (fan-out limited). Returns `true` once the hop's
/// LIMIT push-down cap is met, so the caller stops pulling states.
#[allow(clippy::too_many_arguments)]
async fn expand_state_across_hop(
    write_path: &dyn GraphWrite,
    schema: Option<&Schema>,
    config: &GraphEngineConfig,
    adj_table_id: &TableId,
    hop: &Hop,
    cap_this_hop: Option<usize>,
    state: &ExpandState,
    next_states: &mut Vec<ExpandState>,
    stats: &mut QueryStats,
) -> Result<bool> {
    let vertex_key = &state.current_key;
    // Read adjacency entries for this vertex.
    let adj_partition = write_path.read(adj_table_id, vertex_key).await?;
    if let Some(partition) = adj_partition {
        stats.edges_read += partition.rows.len();

        // If this hop has property filters and an edge table, read
        // the edge partition once so we can check edge properties.
        let edge_meta = hop
            .edge_table
            .as_ref()
            .and_then(|et| table_metadata_for(schema, &et.keyspace, &et.table));
        let vertex_meta = hop
            .vertex_table
            .as_ref()
            .and_then(|vt| table_metadata_for(schema, &vt.keyspace, &vt.table));

        let mut pairs_iter = partition.rows.iter().filter_map(|row| {
            traversable_neighbor_id(
                row,
                hop.edge_label.as_deref(),
                expected_adjacency_direction(hop.direction),
            )
            .map(|nid| (row, nid))
        });

        // Hydrate this vertex's neighbors with BOUNDED CONCURRENCY
        // (t_4ce82a3e increment 3).
        //
        // Every input to `hydrate_hop_neighbor` is shared/immutable, so
        // neighbors of one vertex hydrate independently. The futures are
        // held in a `FuturesUnordered` that this loop drives INLINE —
        // which, unlike `buffer_unordered`/`tokio::spawn`, does NOT
        // require `Send + 'static`: the set polls the futures in place,
        // so they may keep borrowing `write_path`/`schema`/`hop`/`state`
        // /`row`. That is what dissolves the old "Send is not general
        // enough" wall WITHOUT the clone-per-neighbor restructure the
        // task forbids — the only owned input is `nid`, exactly as
        // before.
        //
        // In-flight is capped at HOP_HYDRATION_CONCURRENCY so a
        // high-degree hub cannot launch unbounded concurrent reads, and
        // `cap_this_hop` (LIMIT push-down) still stops the moment the
        // cap is met, keeping the bounded-query storage-touch guarantee
        // (http_limit_short_circuits_expansion_hydration).
        //
        // Ordering: results are drained in completion order, so a
        // `cap_this_hop` prefix could differ from the sequential order.
        // Capped hops therefore stay STRICTLY SEQUENTIAL (concurrency
        // would change which rows a LIMIT returns); only uncapped hops —
        // where the full fan-out is consumed and order is re-established
        // downstream — hydrate concurrently.
        if cap_this_hop.is_some() {
            for (row, nid) in pairs_iter {
                if let Some(st) = hydrate_hop_neighbor(
                    write_path,
                    schema,
                    hop,
                    state,
                    vertex_key,
                    edge_meta.as_ref(),
                    vertex_meta.as_ref(),
                    row,
                    nid,
                )
                .await?
                {
                    push_state_with_fan_out_limit(next_states, st, config.max_fan_out_per_hop)?;
                    if cap_this_hop.is_some_and(|cap| next_states.len() >= cap) {
                        return Ok(true);
                    }
                }
            }
        } else {
            use futures::stream::{FuturesUnordered, StreamExt as _};
            let mut in_flight = FuturesUnordered::new();
            loop {
                while in_flight.len() < HOP_HYDRATION_CONCURRENCY {
                    let Some((row, nid)) = pairs_iter.next() else {
                        break;
                    };
                    in_flight.push(hydrate_hop_neighbor(
                        write_path,
                        schema,
                        hop,
                        state,
                        vertex_key,
                        edge_meta.as_ref(),
                        vertex_meta.as_ref(),
                        row,
                        nid,
                    ));
                }
                let Some(hydrated) = in_flight.next().await else {
                    break;
                };
                if let Some(st) = hydrated? {
                    push_state_with_fan_out_limit(next_states, st, config.max_fan_out_per_hop)?;
                }
            }
        }
    }
    Ok(false)
}

/// Stream the anchor table's candidate partitions: a direct primary-key lookup
/// when the anchor's properties pin the full key, a maintained secondary-index
/// stream for exact scalar equality, else a lazy range scan of the table.
///
/// Extracted from `execute_expand` so the anchor read strategy is one named
/// decision the pull-based streaming `AnchorScan` (t_4ce82a3e,
/// specs/streaming-executor-design.md) can reuse.
///
/// The range arm USED TO return `Vec<Partition>` — the single widest-blast-
/// radius materialization in the graph read path (t_250fa355, t_bc5f0e6f):
/// every `MATCH` whose anchor properties do not pin the full primary key read
/// the entire anchor table into RAM before examining one candidate. Both arms
/// now hand back a stream, so the caller holds one partition at a time. The pk
/// arm was already bounded and yields at most one.
///
/// This bounds MEMORY, not the answer: the scan still visits every partition
/// and the caller still keeps every state that passes its filters.
async fn stream_anchor_partitions(
    write_path: &dyn GraphWrite,
    anchor: &Anchor,
    anchor_meta: Option<&ferrosa_schema::metadata::table::TableMetadata>,
    schema: Option<&Schema>,
) -> Result<PartitionResultStream> {
    let anchor_table_id = TableId::new(&anchor.table.keyspace, &anchor.table.table);
    if let Some(meta) = anchor_meta {
        if let Some((key, _clustering)) =
            build_direct_lookup_shape(meta, &HashMap::new(), &anchor.props, &HashMap::new())?
        {
            let strategy = graph_replication_strategy(schema, &anchor.table.keyspace)?;
            let hit = write_path
                .pk_read(&anchor_table_id, &key, ConsistencyLevel::One, &strategy)
                .await?;
            return Ok(Box::pin(futures::stream::iter(hit.into_iter().map(Ok))));
        }
        if let Some(schema) = schema {
            let snapshot = schema.snapshot();
            let candidates =
                anchor
                    .props
                    .iter()
                    .map(|(name, value)| (name.as_str(), value))
                    .chain(anchor.filters.iter().filter_map(|filter| {
                        anchor_property_equality(filter, anchor.var.as_deref())
                    }));
            for (property, value) in candidates {
                let Some(column) = meta.columns.get(property) else {
                    continue;
                };
                let Some(probe) = super::scalar_index::probe(value, &column.column_type) else {
                    continue;
                };
                for index in snapshot.indexes.values() {
                    if index.keyspace == anchor.table.keyspace
                        && index.table == anchor.table.table
                        && index.target_columns.as_slice() == [property]
                        && index.filter_predicate.is_none()
                        && matches!(index.index_type, IndexType::BTree | IndexType::Hash)
                        && write_path.declares_index_locally(&anchor_table_id, &index.name)
                        && write_path.index_is_current(&anchor_table_id, &index.name)
                    {
                        // A current index miss is authoritative. The normal
                        // property/WHERE checks still recheck every candidate;
                        // errors or declaration races propagate to the caller.
                        let first = write_path
                            .index_read_stream(&anchor_table_id, &index.name, &probe.key, None)
                            .await?;
                        if probe.aliases.is_empty() {
                            return Ok(first);
                        }
                        let mut streams = vec![first];
                        for key in probe.aliases {
                            streams.push(
                                write_path
                                    .index_read_stream(&anchor_table_id, &index.name, &key, None)
                                    .await?,
                            );
                        }
                        return Ok(Box::pin(futures::stream::iter(streams).flatten()));
                    }
                }
            }
        }
    }
    Ok(write_path
        .range_read_stream_all(&anchor_table_id, 0)
        .await?)
}

fn anchor_property_equality<'a>(
    filter: &'a Expr,
    anchor_var: Option<&str>,
) -> Option<(&'a str, &'a Expr)> {
    let Expr::Comparison {
        left,
        op: CompareOp::Eq,
        right,
    } = filter
    else {
        return None;
    };
    match (left.as_ref(), right.as_ref()) {
        (Expr::Property { var, name }, value) | (value, Expr::Property { var, name })
            if Some(var.as_str()) == anchor_var =>
        {
            Some((name, value))
        }
        _ => None,
    }
}

/// Project one expand state's bindings into a result row per the RETURN items.
///
/// Extracted from the `execute_expand` projection loop so the pull-based
/// streaming `Project` operator (t_4ce82a3e, specs/streaming-executor-design.md)
/// reuses this exact per-state logic instead of re-deriving it — and so the
/// materialize loop no longer inlines it. `needs_graph_projection` selects the
/// graph-aware path (pattern comprehensions need traversal keyed on the anchor
/// var) vs. the cheap binding-only evaluator.
async fn project_state(
    return_clause: &ReturnClause,
    needs_graph_projection: bool,
    write_path: &dyn GraphWrite,
    keyspace: &str,
    schema: Option<&Schema>,
    anchor_var: &str,
    state: &ExpandState,
) -> Result<Vec<serde_json::Value>> {
    let mut row = Vec::with_capacity(return_clause.items.len());
    for item in &return_clause.items {
        let value = if needs_graph_projection {
            graph_eval_expr(
                &item.expr,
                write_path,
                keyspace,
                schema,
                &state.bindings,
                anchor_var,
                &state.current_key,
            )
            .await?
        } else {
            eval::eval_expr(&item.expr, &state.bindings)?
        };
        row.push(value);
    }
    Ok(row)
}

/// Everything the Expand projection needs once the surviving states are final.
///
/// Owned (`return_clause`, `anchor_var`) rather than borrowed, because the
/// projection stream outlives the destructured `PhysicalPlan` it came from.
struct ExpandProjection<'a> {
    return_clause: ReturnClause,
    anchor_var: String,
    needs_graph_projection: bool,
    write_path: &'a dyn GraphWrite,
    keyspace: &'a str,
    schema: Option<&'a Schema>,
}

/// Project every surviving state sequentially, pushing each row straight into
/// the ORDER BY sink together with the bindings it was projected from (the
/// sink evaluates the hidden sort keys from them) — the interim rows `Vec`
/// never exists, so projection memory is bounded by the spill threshold
/// rather than the result size (t_3f2f961a).
///
/// Checks the query timeout once per state: projection can read storage (a
/// pattern comprehension traverses per row), so it is WORK and gets the same
/// bound as the hop loop. The buffered tail historically skipped that check —
/// a gap, not a behavior worth preserving.
async fn project_states_into_sink(
    states: Frontier,
    proj: &ExpandProjection<'_>,
    sink: crate::executor::spill::OrderBySink,
    start: Instant,
    query_timeout: std::time::Duration,
) -> Result<crate::executor::spill::OrderBySink> {
    use futures::TryStreamExt as _;
    // The sink is threaded through the fold by value: each pulled state is
    // projected and handed to the spill-bounded sink before the next is read.
    states
        .into_stream()
        .try_fold(sink, |mut sink, state| async move {
            check_timeout(start, query_timeout)?;
            let row = project_state(
                &proj.return_clause,
                proj.needs_graph_projection,
                proj.write_path,
                proj.keyspace,
                proj.schema,
                &proj.anchor_var,
                &state,
            )
            .await?;
            sink.push(row, &state.bindings)?;
            Ok(sink)
        })
        .await
}

/// Phase B for an ordered Expand, shared by the streaming and buffered entry
/// points so they cannot drift: project every state into an [`OrderBySink`]
/// with `sort_projected_rows_by_bindings` semantics, then sort → DISTINCT →
/// LIMIT on the merged stream.
///
/// The sink is spill-backed whenever a backend is configured, whether or not
/// the ORDER BY terms are projected; the hidden keys are stripped before the
/// stream yields a row.
///
/// [`OrderBySink`]: crate::executor::spill::OrderBySink
async fn order_states_stream(
    states: impl Into<Frontier>,
    proj: &ExpandProjection<'_>,
    config: &GraphEngineConfig,
    start: Instant,
    label: &str,
) -> Result<RowStream<'static>> {
    let columns = build_columns(&proj.return_clause);
    let Some(sink) = crate::executor::spill::OrderBySink::new(
        &columns,
        &proj.return_clause,
        config,
        label,
        crate::executor::spill::OrderSemantics::Bindings,
    )?
    else {
        return Err(GraphError::Internal(
            "ordered Expand tail reached without an ORDER BY".to_string(),
        ));
    };
    let sink =
        project_states_into_sink(states.into(), proj, sink, start, config.query_timeout).await?;
    Ok(crate::executor::spill::distinct_then_limit(
        sink.finish_stream()?,
        &proj.return_clause,
    ))
}

/// Project the surviving expand states lazily: one [`project_state`] call per
/// pull, in expansion order.
///
/// This is the streaming replacement for the materializing projection loop. Two
/// things it does NOT do, and one thing it drops:
///
/// - It does not sort. `ORDER BY` must see every row before the first is final,
///   so an ordered Expand keeps the buffered tail.
/// - It does not dedup. `DISTINCT` composes on top via
///   [`dedup_stream`](crate::executor::stream::dedup_stream).
/// - It never needed a per-state clone of the bindings: that existed only to
///   let `sort_projected_rows_by_bindings` order by non-projected
///   expressions, and the ordered tail now carries those as hidden sort keys.
///
/// The states themselves are still materialized by the hop loop; making the
/// hops lazy is a later increment.
fn project_states_stream<'a>(
    states: impl Into<Frontier>,
    projection: ExpandProjection<'a>,
) -> RowStream<'a> {
    use futures::StreamExt as _;
    let properties = if projection.needs_graph_projection {
        None
    } else {
        owned_property_layout(projection.return_clause.items.iter().map(|item| &item.expr))
    };
    Box::pin(futures::stream::unfold(
        (states.into().into_stream(), projection, properties, false),
        |(mut states, projection, properties, failed)| async move {
            // Stop after a failure rather than projecting the rest: a caller
            // that kept pulling would see a partial result follow an error.
            if failed {
                return None;
            }
            let state = match states.next().await? {
                Ok(state) => state,
                Err(e) => return Some((Err(e), (states, projection, properties, true))),
            };
            let row = match properties.as_deref() {
                Some(properties) => Ok(project_owned_properties(state, properties)),
                None => {
                    project_state(
                        &projection.return_clause,
                        projection.needs_graph_projection,
                        projection.write_path,
                        projection.keyspace,
                        projection.schema,
                        &projection.anchor_var,
                        &state,
                    )
                    .await
                }
            };
            let failed = row.is_err();
            Some((row, (states, projection, properties, failed)))
        },
    ))
}

/// Plan moves once per query. Repeated properties clone until their last use.
fn owned_property_layout<'e>(
    expressions: impl DoubleEndedIterator<Item = &'e Expr>,
) -> Option<Vec<(String, String, bool)>> {
    let mut seen = HashSet::new();
    let mut properties = Vec::new();
    for expr in expressions.rev() {
        let Expr::Property { var, name } = expr else {
            return None;
        };
        let last_use = seen.insert((var.as_str(), name.as_str()));
        properties.push((var.clone(), name.clone(), last_use));
    }
    if properties.is_empty() {
        return None;
    }
    properties.reverse();
    Some(properties)
}

/// Project owned state; the stream no longer needs its input bindings afterward.
fn project_owned_properties(
    mut state: ExpandState,
    properties: &[(String, String, bool)],
) -> Vec<serde_json::Value> {
    properties
        .iter()
        .map(|(var, name, last_use)| {
            let Some(serde_json::Value::Object(object)) = state.bindings.get_mut(var) else {
                return serde_json::Value::Null;
            };
            if *last_use {
                object.remove(name).unwrap_or(serde_json::Value::Null)
            } else {
                object.get(name).cloned().unwrap_or(serde_json::Value::Null)
            }
        })
        .collect()
}

/// Evaluate RETURN/WITH items against one row's bindings.
///
/// An evaluation error fails the row, and so the query. Cypher's own nulls
/// (an unbound variable, a missing property, null input to an operator) are
/// `Ok(Null)` from [`eval::eval_expr`] and stay Null cells; what this refuses
/// to do is turn a real error (`x IN <non-list>`, an unbound parameter, an
/// unknown function, ...) into a Null cell on a query reporting success.
pub(super) fn eval_return_items(
    items: &[crate::parser::ReturnItem],
    bindings: &HashMap<String, serde_json::Value>,
) -> Result<Vec<serde_json::Value>> {
    items
        .iter()
        .map(|item| eval::eval_expr(&item.expr, bindings))
        .collect()
}

/// Sort UNWIND's projected rows by bindings semantics. The keys are computed
/// once per row before sorting, so an ORDER BY term that fails to evaluate
/// fails the query instead of sorting as Null.
fn sort_projected_rows_by_bindings(
    rows: &mut Vec<Vec<serde_json::Value>>,
    states: &[ExpandState],
    return_clause: &ReturnClause,
) -> Result<()> {
    if return_clause.order_by.is_empty() {
        return Ok(());
    }
    if rows.len() != states.len() {
        return Err(GraphError::Internal(format!(
            "ORDER BY over {} projected rows paired with {} binding states",
            rows.len(),
            states.len()
        )));
    }

    let columns = build_columns(return_clause);
    let mut keyed = Vec::with_capacity(rows.len());
    for (row, state) in rows.drain(..).zip(states.iter()) {
        let keys = return_clause
            .order_by
            .iter()
            .map(|order| projected_order_value(&order.expr, &columns, &row, &state.bindings))
            .collect::<Result<Vec<_>>>()?;
        keyed.push((keys, row));
    }
    keyed.sort_by(|(a, _), (b, _)| compare_order_keys(a, b, &return_clause.order_by));
    rows.extend(keyed.into_iter().map(|(_, row)| row));
    Ok(())
}

/// Compare two precomputed ORDER BY key vectors with the bindings comparator.
fn compare_order_keys(
    a: &[serde_json::Value],
    b: &[serde_json::Value],
    order_by: &[crate::parser::OrderItem],
) -> std::cmp::Ordering {
    for ((av, bv), order) in a.iter().zip(b).zip(order_by) {
        let cmp = pipeline_value_cmp(av, bv);
        if cmp != std::cmp::Ordering::Equal {
            return match order.direction {
                SortDir::Asc => cmp,
                SortDir::Desc => cmp.reverse(),
            };
        }
    }
    std::cmp::Ordering::Equal
}

/// The value an ORDER BY term sorts by under bindings semantics: the term
/// evaluated against the row's bindings, falling back to its projected column
/// (an alias, or a value only the projection computes). Also the hidden-key
/// evaluation of `spill::OrderSemantics::Bindings`, so a spilled Expand sort
/// orders exactly like this in-memory one.
///
/// When the binding-level evaluation fails, the projected column decides: a
/// projected term (e.g. a pattern predicate or comprehension that only the
/// graph-aware projection can evaluate) was already computed for this row, so
/// its column is the value. A term that fails AND is not projected has no
/// value at all, and the error propagates — it is never sorted as Null.
pub(super) fn projected_order_value(
    expr: &Expr,
    columns: &[String],
    row: &[serde_json::Value],
    bindings: &HashMap<String, serde_json::Value>,
) -> Result<serde_json::Value> {
    let column_name = expr_to_column_name(expr);
    let projected = || {
        columns
            .iter()
            .position(|col| col == &column_name)
            .and_then(|idx| row.get(idx).cloned())
    };
    match eval::eval_expr(expr, bindings) {
        Ok(value) if !value.is_null() => Ok(value),
        Ok(_) => Ok(projected().unwrap_or(serde_json::Value::Null)),
        Err(err) => projected().ok_or(err),
    }
}

/// The bindings-semantics comparator (see [`projected_order_value`]).
pub(super) fn pipeline_value_cmp(
    a: &serde_json::Value,
    b: &serde_json::Value,
) -> std::cmp::Ordering {
    match (a, b) {
        (serde_json::Value::Number(an), serde_json::Value::Number(bn)) => an
            .as_f64()
            .partial_cmp(&bn.as_f64())
            .unwrap_or(std::cmp::Ordering::Equal),
        (serde_json::Value::String(as_), serde_json::Value::String(bs)) => as_.cmp(bs),
        (serde_json::Value::Bool(ab), serde_json::Value::Bool(bb)) => ab.cmp(bb),
        _ => format!("{a:?}").cmp(&format!("{b:?}")),
    }
}

fn apply_with_pipeline(
    states: Vec<ExpandState>,
    with_pipeline: &crate::parser::WithPipeline,
) -> Result<Vec<ExpandState>> {
    let mut projected = Vec::with_capacity(states.len());
    for state in states {
        if let Some(state) = with_project_state(with_pipeline, state)? {
            projected.push(state);
        }
    }

    if with_pipeline.clause.distinct {
        let mut seen = std::collections::HashSet::new();
        let mut distinct = Vec::with_capacity(projected.len());
        for state in projected {
            if seen.insert(canonical_bindings_key(&state.bindings)) {
                distinct.push(state);
            }
        }
        projected = distinct;
    }

    if !with_pipeline.clause.order_by.is_empty() {
        let order_by = &with_pipeline.clause.order_by;
        let mut keyed = Vec::with_capacity(projected.len());
        for state in projected {
            let mut keys = Vec::with_capacity(order_by.len());
            for order in order_by {
                keys.push(eval::eval_expr(&order.expr, &state.bindings)?);
            }
            keyed.push((keys, state));
        }
        keyed.sort_by(|(a, _), (b, _)| compare_order_keys(a, b, order_by));
        projected = Vec::with_capacity(keyed.len());
        for (_, state) in keyed {
            projected.push(state);
        }
    }

    if let Some(limit) = with_pipeline.clause.limit {
        projected.truncate(limit.max(0) as usize);
    }
    Ok(projected)
}

#[allow(clippy::too_many_arguments)]
async fn execute_optional_hops(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    states: Frontier,
    optional_hops: &[Hop],
    config: &GraphEngineConfig,
    start: Instant,
    schema: Option<&Schema>,
    stats: &mut QueryStats,
) -> Result<Frontier> {
    let optional_vars: Vec<String> = optional_hops
        .iter()
        .flat_map(|hop| hop.var.iter().chain(hop.rel_var.iter()))
        .cloned()
        .collect();
    let mut result = Vec::new();
    let adj_table_id = TableId::new(adjacency_keyspace_name(keyspace), "adjacency");
    let mut outer = states.into_stream();
    while let Some(original) = outer.next().await {
        let mut original = original?;
        // Borrow the driving row on the first hop. Keep it for the null
        // extension only if no complete optional path survives.
        let mut current = None;
        for hop in optional_hops {
            check_timeout(start, config.query_timeout)?;
            let mut next_states = Vec::new();
            for state in current
                .as_deref()
                .unwrap_or(std::slice::from_ref(&original))
            {
                expand_optional_state(
                    write_path,
                    schema,
                    config,
                    &adj_table_id,
                    hop,
                    state,
                    &mut next_states,
                    stats,
                )
                .await?;
            }
            stats.vertices_read += next_states.len();
            current = Some(next_states);
        }
        let matches = current.unwrap_or_default();
        if matches.is_empty() {
            for var in &optional_vars {
                original
                    .bindings
                    .entry(var.clone())
                    .or_insert(serde_json::Value::Null);
            }
            push_state_with_fan_out_limit(&mut result, original, config.max_fan_out_per_hop)?;
        }

        for state in matches {
            push_state_with_fan_out_limit(&mut result, state, config.max_fan_out_per_hop)?;
        }
    }
    Ok(Frontier::Resident(result))
}

#[allow(clippy::too_many_arguments)]
async fn expand_optional_state(
    write_path: &dyn GraphWrite,
    schema: Option<&Schema>,
    config: &GraphEngineConfig,
    adj_table_id: &TableId,
    hop: &Hop,
    state: &ExpandState,
    next_states: &mut Vec<ExpandState>,
    stats: &mut QueryStats,
) -> Result<()> {
    let source;
    let vertex_key = if let Some(var) = &hop.source_var {
        let node = state.bindings.get(var).ok_or_else(|| {
            GraphError::Validation(format!("unbound OPTIONAL MATCH source {var}"))
        })?;
        if node.is_null() {
            return Ok(());
        }
        let key = node
            .get("__ferrosa_key")
            .and_then(serde_json::Value::as_str)
            .and_then(|id| hex::decode(id).ok())
            .ok_or_else(|| {
                GraphError::Validation(format!("missing OPTIONAL MATCH key for {var}"))
            })?;
        source = DecoratedKey::new(PartitionKey::new(key));
        &source
    } else {
        &state.current_key
    };
    if matches!(hop.direction, Direction::In) {
        return Err(GraphError::Validation(
            "incoming OPTIONAL MATCH requires a reverse adjacency index".into(),
        ));
    }
    if let Some(partition) = write_path.read(adj_table_id, vertex_key).await? {
        stats.edges_read += partition.rows.len();
        let edge_meta = hop
            .edge_table
            .as_ref()
            .and_then(|et| table_metadata_for(schema, &et.keyspace, &et.table));
        let vertex_meta = hop
            .vertex_table
            .as_ref()
            .and_then(|vt| table_metadata_for(schema, &vt.keyspace, &vt.table));
        for row in &partition.rows {
            if !adjacency_row_matches_direction(&row.clustering, hop.direction) {
                continue;
            }
            let Some(neighbor_id) = traversable_neighbor_id(
                row,
                hop.edge_label.as_deref(),
                expected_adjacency_direction(hop.direction),
            ) else {
                continue;
            };
            // The adjacency entry follows the traversal direction. The edge
            // table and the relationship value always use stored orientation.
            // traversable_neighbor_id validated the direction component above.
            let incoming = row.clustering.get(2) == Some(&DIRECTION_IN);
            let (source, target) = if incoming {
                (neighbor_id.as_slice(), vertex_key.key.as_bytes())
            } else {
                (vertex_key.key.as_bytes(), neighbor_id.as_slice())
            };
            let edge_match = if !hop.prop_filters.is_empty() || hop.rel_var.is_some() {
                if let (Some(et), Some(meta)) = (hop.edge_table.as_ref(), edge_meta.as_ref()) {
                    let edge_tid = TableId::new(&et.keyspace, &et.table);
                    find_edge_match(
                        write_path,
                        &edge_tid,
                        meta,
                        &state.bindings,
                        &hop.prop_filters,
                        source,
                        target,
                        schema,
                    )
                    .await?
                } else {
                    None
                }
            } else {
                None
            };
            if !hop.prop_filters.is_empty()
                && !edge_row_passes_filters(edge_match.as_ref(), &hop.prop_filters)
            {
                continue;
            }
            let mut target_bindings = HashMap::new();
            if let Some(var_name) = &hop.var {
                if let Some(value) = state.bindings.get(var_name) {
                    target_bindings.insert(var_name.clone(), value.clone());
                }
            }
            if let Some(edge_match) = edge_match.as_ref() {
                target_bindings.insert("_edge".to_string(), edge_match.json.clone());
            }
            let neighbor_json = if let (Some(vertex_tid), Some(meta)) = (
                hop.vertex_table
                    .as_ref()
                    .map(|vt| TableId::new(&vt.keyspace, &vt.table)),
                vertex_meta.as_ref(),
            ) {
                find_vertex_match(
                    write_path,
                    &vertex_tid,
                    meta,
                    &target_bindings,
                    &neighbor_id,
                    hop.target_props
                        .iter()
                        .filter(|(name, _)| name != "__where__")
                        .cloned()
                        .collect::<Vec<_>>()
                        .as_slice(),
                    hop.var.as_deref().unwrap_or("_optional_hop"),
                    schema,
                )
                .await?
                .map(|matched| matched.json)
            } else {
                None
            };
            if hop.vertex_table.is_some() && neighbor_json.is_none() {
                continue;
            }
            if let Some(bound) = hop.var.as_ref().and_then(|v| state.bindings.get(v)) {
                if neighbor_json.as_ref() != Some(bound) {
                    continue;
                }
            }
            let mut bindings = state.bindings.clone();
            if let Some(var_name) = &hop.var {
                bindings.insert(
                    var_name.clone(),
                    neighbor_json
                        .unwrap_or_else(|| serde_json::Value::String(hex::encode(&neighbor_id))),
                );
            }
            let neighbor_key =
                DecoratedKey::new(ferrosa_common::PartitionKey::new(neighbor_id.clone()));
            if let Some(rel_var) = &hop.rel_var {
                let edge_json = edge_binding_json(
                    row,
                    edge_match.as_ref(),
                    hop.edge_label.as_deref(),
                    if incoming { &neighbor_key } else { vertex_key },
                    target,
                );
                bindings.insert(rel_var.clone(), edge_json);
            }
            push_state_with_fan_out_limit(
                next_states,
                ExpandState {
                    current_key: neighbor_key,
                    bindings,
                },
                config.max_fan_out_per_hop,
            )?;
        }
    }

    Ok(())
}

/// Add one result state while enforcing the fan-out limit before growing the
/// frontier beyond its configured memory bound.
fn push_state_with_fan_out_limit(
    states: &mut Vec<ExpandState>,
    state: ExpandState,
    limit: usize,
) -> Result<()> {
    if states.len() >= limit {
        return Err(GraphError::ResourceLimit(format!(
            "fan-out limit exceeded: {} neighbors (limit: {})",
            states.len() + 1,
            limit
        )));
    }
    states.push(state);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn try_edge_anchored_initial_states(
    write_path: &dyn GraphWrite,
    anchor: &Anchor,
    hops: &[Hop],
    optional_hops: &[Hop],
    max_fan_out_per_hop: usize,
    schema: Option<&Schema>,
    stats: &mut QueryStats,
) -> Result<Option<Vec<ExpandState>>> {
    let Some(hop) = hops.first() else {
        return Ok(None);
    };
    let Some(edge_table) = hop.edge_table.as_ref() else {
        return Ok(None);
    };
    let Some(edge_meta) = table_metadata_for(schema, &edge_table.keyspace, &edge_table.table)
    else {
        return Ok(None);
    };
    let Some(source_col) = edge_meta.extensions.get("graph.source") else {
        return Ok(None);
    };
    let Some(target_col) = edge_meta.extensions.get("graph.target") else {
        return Ok(None);
    };

    // Keep this fast path deliberately narrow: it replaces the pathological
    // unanchored vertex-table scan for `MATCH (a)-[r {prop}]->(b)` with a
    // single relationship-table scan filtered by edge properties. Anchored
    // node patterns and anchor WHERE filters still use the general executor.
    if !anchor.props.is_empty()
        || !anchor.filters.is_empty()
        || hop.prop_filters.is_empty()
        || matches!(hop.direction, Direction::Both)
        || !optional_hops.is_empty()
    {
        return Ok(None);
    }

    let edge_tid = TableId::new(&edge_table.keyspace, &edge_table.table);
    let strategy = graph_replication_strategy(schema, &edge_table.keyspace)?;
    // STREAMED (t_bc5f0e6f): this fast path exists to replace a pathological
    // vertex-table scan with a single relationship-table scan — but it read
    // that relationship table into a `Vec<Partition>` first, which is the same
    // unbounded materialization one table over. Both arms now yield partitions
    // one at a time; the pk arm yields at most one.
    let mut edge_partitions: PartitionResultStream = if let Some((key, _clustering)) =
        build_direct_lookup_shape(
            &edge_meta,
            &HashMap::new(),
            &hop.prop_filters,
            &HashMap::new(),
        )? {
        let hit = write_path
            .pk_read(&edge_tid, &key, ConsistencyLevel::One, &strategy)
            .await?;
        Box::pin(futures::stream::iter(hit.into_iter().map(Ok)))
    } else {
        write_path.range_read_stream_all(&edge_tid, 0).await?
    };
    let source_vertex_tid = TableId::new(&anchor.table.keyspace, &anchor.table.table);
    let source_vertex_meta =
        table_metadata_for(schema, &anchor.table.keyspace, &anchor.table.table);
    let target_vertex = hop.vertex_table.as_ref();
    let target_vertex_tid = target_vertex.map(|vt| TableId::new(&vt.keyspace, &vt.table));
    let target_vertex_meta =
        target_vertex.and_then(|vt| table_metadata_for(schema, &vt.keyspace, &vt.table));

    let mut states = Vec::new();
    while let Some(partition) = edge_partitions.next().await {
        let partition = partition?;
        if is_partition_dead(&partition) {
            continue;
        }
        stats.edges_read += partition.rows.len();
        for row in &partition.rows {
            // A deleted edge in a partition that still holds live ones
            // (typed_edges keeps a session's edges in one partition).
            if crate::adjacency::schema::row_is_deleted(row) {
                continue;
            }
            let edge_json = row_to_json(&edge_meta, &partition, row);
            let edge_match = MatchedTableRow {
                key: partition.key.clone(),
                clustering: row.clustering.clone(),
                json: edge_json.clone(),
            };
            if !edge_row_passes_filters(Some(&edge_match), &hop.prop_filters) {
                continue;
            }

            let Some(raw_source_id) = extract_column_bytes_from_row(
                &edge_meta,
                partition.key.key.as_bytes(),
                row,
                source_col,
            ) else {
                continue;
            };
            let Some(raw_target_id) = extract_column_bytes_from_row(
                &edge_meta,
                partition.key.key.as_bytes(),
                row,
                target_col,
            ) else {
                continue;
            };
            let (source_id, target_id) = match hop.direction {
                Direction::Out => (raw_source_id, raw_target_id),
                Direction::In => (raw_target_id, raw_source_id),
                Direction::Both => unreachable!("Both is rejected above"),
            };

            let mut edge_bindings = HashMap::new();
            edge_bindings.insert("_edge".to_string(), edge_json.clone());

            let source_json = if let Some(meta) = source_vertex_meta.as_ref() {
                find_vertex_match(
                    write_path,
                    &source_vertex_tid,
                    meta,
                    &edge_bindings,
                    &source_id,
                    anchor.props.as_slice(),
                    anchor.var.as_deref().unwrap_or("_anchor"),
                    schema,
                )
                .await?
                .map(|matched| matched.json)
            } else {
                None
            };
            if source_vertex_meta.is_some() && source_json.is_none() {
                continue;
            }

            let target_json = if let (Some(vertex_tid), Some(meta)) =
                (target_vertex_tid.as_ref(), target_vertex_meta.as_ref())
            {
                find_vertex_match(
                    write_path,
                    vertex_tid,
                    meta,
                    &edge_bindings,
                    &target_id,
                    hop.target_props.as_slice(),
                    hop.var.as_deref().unwrap_or("_hop"),
                    schema,
                )
                .await?
                .map(|matched| matched.json)
            } else {
                None
            };
            if target_vertex_meta.is_some() && target_json.is_none() {
                continue;
            }

            let mut bindings = HashMap::new();
            if let Some(anchor_var) = &anchor.var {
                bindings.insert(
                    anchor_var.clone(),
                    source_json
                        .unwrap_or_else(|| serde_json::Value::String(hex::encode(&source_id))),
                );
            }
            if let Some(target_var) = &hop.var {
                bindings.insert(
                    target_var.clone(),
                    target_json
                        .unwrap_or_else(|| serde_json::Value::String(hex::encode(&target_id))),
                );
            }
            if let Some(rel_var) = &hop.rel_var {
                bindings.insert(
                    rel_var.clone(),
                    edge_binding_json(
                        row,
                        Some(&edge_match),
                        hop.edge_label.as_deref(),
                        &partition.key,
                        &target_id,
                    ),
                );
            }

            push_state_with_fan_out_limit(
                &mut states,
                ExpandState {
                    current_key: DecoratedKey::new(PartitionKey::new(target_id.into_vec())),
                    bindings,
                },
                max_fan_out_per_hop,
            )?;
        }
    }

    Ok(Some(states))
}

/// Check whether an edge row passes all property filters.
///
/// Looks up the edge row in the given edge partition by matching the
fn edge_row_passes_filters(
    edge_match: Option<&MatchedTableRow>,
    prop_filters: &[(String, Expr)],
) -> bool {
    let Some(edge_match) = edge_match else {
        return false;
    };
    prop_map_passes("r", prop_filters, &edge_match.json).unwrap_or(false)
}

fn edge_binding_json(
    adjacency_row: &Row,
    edge_match: Option<&MatchedTableRow>,
    edge_label: Option<&str>,
    src_key: &DecoratedKey,
    neighbor_id: &[u8],
) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    map.insert(
        "_id".to_string(),
        serde_json::Value::String(format!(
            "{}:{}:{}",
            hex::encode(src_key.key.as_bytes()),
            edge_label.unwrap_or_default(),
            hex::encode(neighbor_id)
        )),
    );
    map.insert(
        "_src".to_string(),
        serde_json::Value::String(hex::encode(src_key.key.as_bytes())),
    );
    map.insert(
        "_dst".to_string(),
        serde_json::Value::String(hex::encode(neighbor_id)),
    );
    if let Some(label) = edge_label {
        map.insert(
            "_type".to_string(),
            serde_json::Value::String(label.split('#').next().unwrap_or(label).to_string()),
        );
    }

    if let Some(edge_match) = edge_match {
        map.insert(
            "__ferrosa_key".to_string(),
            serde_json::Value::String(hex::encode(edge_match.key.key.as_bytes())),
        );
        map.insert(
            "__ferrosa_clustering".to_string(),
            serde_json::Value::String(hex::encode(&edge_match.clustering)),
        );
        if let serde_json::Value::Object(obj) = &edge_match.json {
            map.extend(obj.clone());
        }
    } else {
        for (col_idx, cell) in &adjacency_row.cells {
            let value = match &cell.value {
                Some(bytes) => match std::str::from_utf8(bytes) {
                    Ok(s) => serde_json::Value::String(s.to_string()),
                    Err(_) => serde_json::Value::String(hex::encode(bytes)),
                },
                None => serde_json::Value::Null,
            };
            map.insert(format!("col_{col_idx}"), value);
        }
    }

    serde_json::Value::Object(map)
}

pub(super) fn table_metadata_for(
    schema: Option<&Schema>,
    keyspace: &str,
    table: &str,
) -> Option<ferrosa_schema::metadata::table::TableMetadata> {
    let schema = schema?;
    let snap = schema.snapshot();
    snap.tables
        .get(&(keyspace.to_string(), table.to_string()))
        .cloned()
}

pub(super) fn row_to_json(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    partition: &ferrosa_sstable::types::Partition,
    row: &Row,
) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    map.insert(
        "_id".to_string(),
        serde_json::Value::String(hex::encode(partition.key.key.as_bytes())),
    );

    map.insert(
        "__ferrosa_key".to_string(),
        serde_json::Value::String(hex::encode(partition.key.key.as_bytes())),
    );
    map.insert(
        "__ferrosa_clustering".to_string(),
        serde_json::Value::String(hex::encode(&row.clustering)),
    );

    // The vertex's label, so a Bolt driver receives a NODE (tag 0x4E, with labels
    // and properties) rather than a plain map that exposes the storage-internal keys
    // (t_e8dd505a). `graph.label` is the table's declared label; an edge table has
    // `graph.type = edge` and no vertex label.
    if meta
        .extensions
        .get("graph.type")
        .is_none_or(|ty| ty == "vertex")
    {
        if let Some(label) = meta.extensions.get("graph.label") {
            map.insert(
                "__ferrosa_labels".to_string(),
                serde_json::Value::Array(label.split(':').map(serde_json::Value::from).collect()),
            );
        }
    }

    if let Some(components) =
        decode_partition_components(partition.key.key.as_bytes(), meta.partition_key.len())
    {
        for (idx, name) in meta.partition_key.iter().enumerate() {
            if let (Some(bytes), Some(column)) = (components.get(idx), meta.columns.get(name)) {
                map.insert(
                    name.clone(),
                    decode_bytes_to_json(&column.column_type, bytes.as_slice()),
                );
            }
        }
    }

    if let Some(components) =
        decode_clustering_components(&row.clustering, meta.clustering_key.len())
    {
        for (idx, (name, _)) in meta.clustering_key.iter().enumerate() {
            if let (Some(bytes), Some(column)) = (components.get(idx), meta.columns.get(name)) {
                map.insert(
                    name.clone(),
                    decode_bytes_to_json(&column.column_type, bytes.as_slice()),
                );
            }
        }
    }

    for column in storage_cell_columns(meta) {
        match column.kind {
            ferrosa_schema::metadata::column::ColumnKind::Regular
            | ferrosa_schema::metadata::column::ColumnKind::Static => {
                let Some(cell_idx) = meta.storage_column_index(&column.name) else {
                    continue;
                };
                if is_text_list(&column.column_type) {
                    if let Some(list) = decode_text_list(row, cell_idx) {
                        map.insert(column.name.clone(), list);
                    }
                    continue;
                }
                if let Some((_, cell)) = row.cells.iter().find(|(idx, _)| *idx == cell_idx) {
                    let value = match &cell.value {
                        Some(bytes) => decode_bytes_to_json(&column.column_type, bytes),
                        None => serde_json::Value::Null,
                    };
                    map.insert(column.name.clone(), value);
                }
            }
            _ => {}
        }
    }

    serde_json::Value::Object(map)
}

fn decode_partition_components(key: &[u8], count: usize) -> Option<Vec<Vec<u8>>> {
    if count == 0 {
        return Some(vec![]);
    }
    if count == 1 {
        return Some(vec![key.to_vec()]);
    }

    let mut offset = 0usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if offset + 2 > key.len() {
            return None;
        }
        let len = u16::from_be_bytes([key[offset], key[offset + 1]]) as usize;
        offset += 2;
        if offset + len > key.len() {
            return None;
        }
        out.push(key[offset..offset + len].to_vec());
        offset += len;
        if offset >= key.len() {
            return None;
        }
        offset += 1;
    }
    Some(out)
}

fn decode_clustering_components(clustering: &[u8], count: usize) -> Option<Vec<Vec<u8>>> {
    if count == 0 {
        return Some(vec![]);
    }
    if count == 1 {
        return Some(vec![clustering.to_vec()]);
    }

    let mut offset = 0usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        if offset + 2 > clustering.len() {
            return None;
        }
        let len = u16::from_be_bytes([clustering[offset], clustering[offset + 1]]) as usize;
        offset += 2;
        if offset + len > clustering.len() {
            return None;
        }
        out.push(clustering[offset..offset + len].to_vec());
        offset += len;
    }
    Some(out)
}

fn decode_bytes_to_json(column_type: &str, bytes: &[u8]) -> serde_json::Value {
    match column_type {
        "text" | "varchar" | "ascii" => match std::str::from_utf8(bytes) {
            Ok(s) => serde_json::Value::String(s.to_string()),
            Err(_) => serde_json::Value::String(hex::encode(bytes)),
        },
        "uuid" => uuid::Uuid::from_slice(bytes)
            .map(|uuid| serde_json::Value::String(uuid.to_string()))
            .unwrap_or_else(|_| serde_json::Value::String(hex::encode(bytes))),
        "int" if bytes.len() == 4 => {
            serde_json::Value::Number(i32::from_be_bytes(bytes.try_into().unwrap()).into())
        }
        "bigint" | "counter" | "timestamp" if bytes.len() == 8 => {
            let raw = i64::from_be_bytes(bytes.try_into().unwrap());
            if column_type == "timestamp" {
                let value = ferrosa_common::temporal::DateTime::from_timestamp_millis(raw)
                    .map(|dt| dt.to_rfc3339())
                    .unwrap_or_else(|| raw.to_string());
                serde_json::Value::String(value)
            } else {
                serde_json::Value::Number(raw.into())
            }
        }
        "float" if bytes.len() == 4 => {
            serde_json::Number::from_f64(f32::from_be_bytes(bytes.try_into().unwrap()) as f64)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        "double" if bytes.len() == 8 => {
            serde_json::Number::from_f64(f64::from_be_bytes(bytes.try_into().unwrap()))
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        "boolean" if bytes.len() == 1 => serde_json::Value::Bool(bytes[0] != 0),
        _ => match std::str::from_utf8(bytes) {
            Ok(s) => serde_json::Value::String(s.to_string()),
            Err(_) => serde_json::Value::String(hex::encode(bytes)),
        },
    }
}

fn prop_map_passes(
    var_name: &str,
    props: &[(String, Expr)],
    row_json: &serde_json::Value,
) -> Result<bool> {
    if props.is_empty() {
        return Ok(true);
    }
    let mut bindings = HashMap::new();
    bindings.insert(var_name.to_string(), row_json.clone());
    for (name, expr) in props {
        let filter = Expr::Comparison {
            left: Box::new(Expr::Property {
                var: var_name.to_string(),
                name: name.clone(),
            }),
            op: CompareOp::Eq,
            right: Box::new(expr.clone()),
        };
        if !eval::filter_passes(&filter, &bindings)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The logical endpoint is distinct from the complete physical row key.
/// A single key component is unambiguous. For a multi-component clustering
/// key, only a unique UUID component supplies an unambiguous endpoint identity;
/// property order and tenant/partition names must never select it.
fn vertex_identity_column(meta: &ferrosa_schema::metadata::table::TableMetadata) -> Result<&str> {
    if meta.clustering_key.is_empty() && meta.partition_key.len() == 1 {
        return Ok(&meta.partition_key[0]);
    }
    if meta.clustering_key.len() == 1 {
        return Ok(&meta.clustering_key[0].0);
    }
    let mut ids = meta.clustering_key.iter().filter(|(name, _)| {
        meta.columns.get(name).is_some_and(|column| {
            let ty = column.column_type.to_ascii_lowercase();
            ty == "uuid" || ty == "timeuuid" || ty.ends_with("uuidtype")
        })
    });
    if let Some((name, _)) = ids.next() {
        if ids.next().is_none() {
            return Ok(name);
        }
    }
    Err(GraphError::Validation(format!(
        "vertex table {}.{} has no unambiguous logical endpoint key",
        meta.keyspace, meta.name
    )))
}

pub(super) fn graph_vertex_lookup_key(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    partition: &ferrosa_sstable::types::Partition,
    row: &Row,
    _props: &[(String, Expr)],
) -> Result<DecoratedKey> {
    let column = vertex_identity_column(meta)?;
    let bytes = extract_column_bytes_from_row(meta, partition.key.key.as_bytes(), row, column)
        .ok_or_else(|| {
            GraphError::Validation(format!(
                "vertex table {}.{} has an invalid endpoint key in column {column}",
                meta.keyspace, meta.name
            ))
        })?;
    Ok(DecoratedKey::new(PartitionKey::new(bytes.to_vec())))
}

pub(super) fn extract_column_bytes_from_row(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    partition_key: &[u8],
    row: &Row,
    column_name: &str,
) -> Option<ferrosa_common::CellBytes> {
    let column = meta.columns.get(column_name)?;
    match column.kind {
        ferrosa_schema::metadata::column::ColumnKind::PartitionKey => {
            let idx = meta
                .partition_key
                .iter()
                .position(|name| name == column_name)?;
            let components = decode_partition_components(partition_key, meta.partition_key.len())?;
            components.get(idx).cloned().map(Into::into)
        }
        ferrosa_schema::metadata::column::ColumnKind::Clustering => {
            let idx = meta
                .clustering_key
                .iter()
                .position(|(name, _)| name == column_name)?;
            let components =
                decode_clustering_components(&row.clustering, meta.clustering_key.len())?;
            components.get(idx).cloned().map(Into::into)
        }
        ferrosa_schema::metadata::column::ColumnKind::Regular
        | ferrosa_schema::metadata::column::ColumnKind::Static => {
            let cell_idx = meta.storage_column_index(column_name)?;
            row.cells
                .iter()
                .find(|(idx, _)| *idx == cell_idx)
                .and_then(|(_, cell)| cell.value.clone())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn find_edge_match(
    write_path: &dyn GraphWrite,
    table_id: &TableId,
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    bindings: &HashMap<String, serde_json::Value>,
    prop_filters: &[(String, Expr)],
    source_id: &[u8],
    target_id: &[u8],
    schema: Option<&Schema>,
) -> Result<Option<MatchedTableRow>> {
    let Some(source_col) = meta.extensions.get("graph.source") else {
        return Ok(None);
    };
    let Some(target_col) = meta.extensions.get("graph.target") else {
        return Ok(None);
    };

    let mut direct_components = HashMap::new();
    direct_components.insert(source_col.clone(), source_id.to_vec());
    direct_components.insert(target_col.clone(), target_id.to_vec());

    if let Some((key, clustering)) =
        build_direct_lookup_shape(meta, bindings, prop_filters, &direct_components)?
    {
        let strategy = graph_replication_strategy(schema, &table_id.keyspace)?;
        if let Some(partition) = write_path
            .pk_read(table_id, &key, ConsistencyLevel::One, &strategy)
            .await?
        {
            if let Some(row) = partition.rows.iter().find(|row| {
                row.clustering == clustering && !crate::adjacency::schema::row_is_deleted(row)
            }) {
                return Ok(Some(MatchedTableRow {
                    key: partition.key.clone(),
                    clustering: row.clustering.clone(),
                    json: row_to_json(meta, &partition, row),
                }));
            }
        }
        return Ok(None);
    }

    // STREAMED with an early return (t_bc5f0e6f): this wants the FIRST edge
    // matching (source, target), yet it drained the whole relationship table
    // into RAM before comparing the first row. Pulling one partition at a time
    // bounds memory AND stops the scan at the match, instead of after it.
    let mut partitions = write_path.range_read_stream_all(table_id, 0).await?;
    while let Some(partition) = partitions.next().await {
        let partition = partition?;
        for row in &partition.rows {
            if crate::adjacency::schema::row_is_deleted(row) {
                continue;
            }
            let row_source =
                extract_column_bytes_from_row(meta, partition.key.key.as_bytes(), row, source_col);
            let row_target =
                extract_column_bytes_from_row(meta, partition.key.key.as_bytes(), row, target_col);
            if row_source.as_deref() == Some(source_id) && row_target.as_deref() == Some(target_id)
            {
                return Ok(Some(MatchedTableRow {
                    key: partition.key.clone(),
                    clustering: row.clustering.clone(),
                    json: row_to_json(meta, &partition, row),
                }));
            }
        }
    }

    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn find_vertex_match(
    write_path: &dyn GraphWrite,
    table_id: &TableId,
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    bindings: &HashMap<String, serde_json::Value>,
    neighbor_id: &[u8],
    target_props: &[(String, Expr)],
    var_name: &str,
    schema: Option<&Schema>,
) -> Result<Option<MatchedTableRow>> {
    // A complete physical row key is already unique, so preserve the direct
    // lookup path. Incomplete composite keys fall through to scoped streaming.
    if let Some((key, clustering)) =
        build_neighbor_vertex_lookup_shape(meta, bindings, target_props, neighbor_id)?
    {
        let strategy = graph_replication_strategy(schema, &table_id.keyspace)?;
        if let Some(partition) = write_path
            .pk_read(table_id, &key, ConsistencyLevel::One, &strategy)
            .await?
        {
            if let Some(row) = partition.rows.iter().find(|row| {
                row.clustering == clustering && !crate::adjacency::schema::row_is_deleted(row)
            }) {
                let json = row_to_json(meta, &partition, row);
                if prop_map_passes(var_name, target_props, &json)?
                    && graph_vertex_lookup_key(meta, &partition, row, target_props)?
                        .key
                        .as_bytes()
                        == neighbor_id
                {
                    return Ok(Some(MatchedTableRow {
                        key: partition.key.clone(),
                        clustering: row.clustering.clone(),
                        json,
                    }));
                }
            }
        }
        return Ok(None);
    }
    // Resolve the available endpoint scope from the edge row, not an arbitrary
    // first UUID match. A fully specified partition needs only one keyed read.
    // Otherwise stream partitions and retain at most one matching physical row;
    // an ambiguous endpoint must fail before any mutation can be published.
    let mut scope = HashMap::new();
    for name in &meta.partition_key {
        if let Some(column) = meta.columns.get(name) {
            if let Some(bytes) =
                resolve_lookup_component(column, bindings, target_props, &HashMap::new())?
            {
                scope.insert(name.clone(), bytes);
            }
        }
    }
    let mut partitions: PartitionResultStream = if scope.len() == meta.partition_key.len() {
        let components = meta
            .partition_key
            .iter()
            .map(|name| scope[name].clone())
            .collect::<Vec<_>>();
        let key = DecoratedKey::new(PartitionKey::new(encode_partition_components(&components)));
        let strategy = graph_replication_strategy(schema, &table_id.keyspace)?;
        let hit = write_path
            .pk_read(table_id, &key, ConsistencyLevel::One, &strategy)
            .await?;
        Box::pin(futures::stream::iter(hit.into_iter().map(Ok)))
    } else {
        write_path.range_read_stream_all(table_id, 0).await?
    };
    let mut matched = None;
    while let Some(partition) = partitions.next().await {
        let partition = partition?;
        if is_partition_dead(&partition) {
            continue;
        }
        for row in &partition.rows {
            if crate::adjacency::schema::row_is_deleted(row) {
                continue;
            }
            if !scope.iter().all(|(name, bytes)| {
                extract_column_bytes_from_row(meta, partition.key.key.as_bytes(), row, name)
                    .is_some_and(|value| value.as_ref() == bytes.as_slice())
            }) {
                continue;
            }
            let row_json = row_to_json(meta, &partition, row);
            if !prop_map_passes(var_name, target_props, &row_json)? {
                continue;
            }
            let vertex_key = graph_vertex_lookup_key(meta, &partition, row, target_props)?;
            if vertex_key.key.as_bytes() == neighbor_id {
                if matched.is_some() {
                    return Err(GraphError::Validation(format!(
                        "ambiguous endpoint in {}.{}: relationship scope does not identify one physical vertex row",
                        meta.keyspace, meta.name
                    )));
                }
                matched = Some(MatchedTableRow {
                    key: partition.key.clone(),
                    clustering: row.clustering.clone(),
                    json: row_json,
                });
            }
        }
    }
    Ok(matched)
}

fn build_neighbor_vertex_lookup_shape(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    bindings: &HashMap<String, serde_json::Value>,
    target_props: &[(String, Expr)],
    neighbor_id: &[u8],
) -> Result<Option<(DecoratedKey, Vec<u8>)>> {
    let identity = vertex_identity_column(meta)?;
    let direct = HashMap::from([(identity.to_owned(), neighbor_id.to_vec())]);
    build_direct_lookup_shape(meta, bindings, target_props, &direct)
}

fn build_direct_lookup_shape(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    bindings: &HashMap<String, serde_json::Value>,
    props: &[(String, Expr)],
    direct_components: &HashMap<String, Vec<u8>>,
) -> Result<Option<(DecoratedKey, Vec<u8>)>> {
    let mut partition_components = Vec::with_capacity(meta.partition_key.len());
    for column_name in &meta.partition_key {
        let Some(column) = meta.columns.get(column_name) else {
            return Ok(None);
        };
        let Some(bytes) = resolve_lookup_component(column, bindings, props, direct_components)?
        else {
            return Ok(None);
        };
        partition_components.push(bytes);
    }

    let mut clustering_components = Vec::with_capacity(meta.clustering_key.len());
    for (column_name, _) in &meta.clustering_key {
        let Some(column) = meta.columns.get(column_name) else {
            return Ok(None);
        };
        let Some(bytes) = resolve_lookup_component(column, bindings, props, direct_components)?
        else {
            return Ok(None);
        };
        clustering_components.push(bytes);
    }

    Ok(Some((
        DecoratedKey::new(PartitionKey::new(encode_partition_components(
            &partition_components,
        ))),
        encode_clustering_components(&clustering_components),
    )))
}

fn resolve_lookup_component(
    column: &ferrosa_schema::metadata::column::ColumnMetadata,
    bindings: &HashMap<String, serde_json::Value>,
    props: &[(String, Expr)],
    direct_components: &HashMap<String, Vec<u8>>,
) -> Result<Option<Vec<u8>>> {
    if let Some(bytes) = direct_components.get(&column.name) {
        return Ok(Some(bytes.clone()));
    }

    if let Some((_, expr)) = props.iter().find(|(name, _)| name == &column.name) {
        return encode_expr_for_column_type(expr, &column.column_type).map(Some);
    }

    let mut resolved = None;
    for value in bindings.values() {
        let Some(field) = value.as_object().and_then(|map| map.get(&column.name)) else {
            continue;
        };
        if let Some(expr) = json_value_to_expr(field) {
            let bytes = encode_expr_for_column_type(&expr, &column.column_type)?;
            if resolved.as_ref().is_some_and(|prior| prior != &bytes) {
                return Err(GraphError::Validation(format!(
                    "conflicting endpoint scope for column {}",
                    column.name
                )));
            }
            resolved = Some(bytes);
        }
    }
    Ok(resolved)
}

async fn find_table_row_by_props(
    write_path: &dyn GraphWrite,
    table_id: &TableId,
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    props: &[(String, Expr)],
    var_name: &str,
) -> Result<Option<MatchedTableRow>> {
    if let Some((key, clustering)) =
        build_direct_lookup_shape(meta, &HashMap::new(), props, &HashMap::new())?
    {
        if let Some(partition) = write_path.read(table_id, &key).await? {
            if let Some(row) = partition.rows.iter().find(|row| {
                row.clustering == clustering && !crate::adjacency::schema::row_is_deleted(row)
            }) {
                let row_json = row_to_json(meta, &partition, row);
                if prop_map_passes(var_name, props, &row_json)? {
                    return Ok(Some(MatchedTableRow {
                        key: partition.key.clone(),
                        clustering: row.clustering.clone(),
                        json: row_json,
                    }));
                }
            }
        }

        // A complete primary-key shape is terminal: if that exact row is absent
        // or fails the property predicates, scanning the whole graph table cannot
        // produce the same identity and can overload live multi-tenant tables.
        return Ok(None);
    }

    // STREAMED with an early return (t_bc5f0e6f). The comment above already
    // called the whole-table scan out as something that "can overload live
    // multi-tenant tables" — it did so by materializing every partition before
    // testing the first row. It now pulls one partition at a time and stops at
    // the first match.
    let mut partitions = write_path.range_read_stream_all(table_id, 0).await?;
    while let Some(partition) = partitions.next().await {
        let partition = partition?;
        if is_partition_dead(&partition) {
            continue;
        }
        for row in &partition.rows {
            if crate::adjacency::schema::row_is_deleted(row) {
                continue;
            }
            let row_json = row_to_json(meta, &partition, row);
            if !prop_map_passes(var_name, props, &row_json)? {
                continue;
            }
            return Ok(Some(MatchedTableRow {
                key: partition.key.clone(),
                clustering: row.clustering.clone(),
                json: row_json,
            }));
        }
    }
    Ok(None)
}

fn json_value_to_expr(value: &serde_json::Value) -> Option<Expr> {
    match value {
        serde_json::Value::String(s) => Some(Expr::Literal(Literal::String(s.clone()))),
        serde_json::Value::Number(n) => n
            .as_i64()
            .map(|i| Expr::Literal(Literal::Integer(i)))
            .or_else(|| n.as_f64().map(|f| Expr::Literal(Literal::Float(f)))),
        serde_json::Value::Bool(b) => Some(Expr::Literal(Literal::Bool(*b))),
        serde_json::Value::Null => Some(Expr::Literal(Literal::Null)),
        _ => None,
    }
}

fn resolve_table_by_graph_label(
    schema: &Schema,
    keyspace: &str,
    label: &str,
) -> Option<ferrosa_schema::metadata::table::TableMetadata> {
    let snap = schema.snapshot();
    snap.tables.values().find_map(|meta| {
        (meta.keyspace == keyspace
            && meta
                .extensions
                .get("graph.label")
                .is_some_and(|graph_label| graph_label == label))
        .then(|| meta.clone())
    })
}

/// Label-agnostic expansion (t_8c506227): the MATCH pattern gave no edge label,
/// so recover the edge table this adjacency row came from. Each adjacency row
/// records its originating edge table in regular column 0 (`keyspace.table`).
/// Fails loud when that column is missing or names a table absent from the
/// schema rather than silently dropping the relationship's identity.
fn resolve_edge_from_adjacency_row(
    schema: Option<&Schema>,
    adjacency_row: &Row,
) -> Result<(
    crate::planner::ResolvedTable,
    ferrosa_schema::metadata::table::TableMetadata,
)> {
    let schema = schema.ok_or_else(|| {
        GraphError::Validation(
            "label-agnostic relationship expansion requires schema metadata".into(),
        )
    })?;
    let edge_table_str = adjacency_row
        .cells
        .iter()
        .find(|(idx, _)| *idx == 0)
        .and_then(|(_, cell)| cell.value.as_ref())
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .ok_or_else(|| {
            GraphError::Validation(
                "adjacency row is missing its edge_table column; cannot hydrate the \
                 relationship of a label-agnostic expansion"
                    .into(),
            )
        })?;
    let (edge_ks, edge_tbl) = edge_table_str.split_once('.').ok_or_else(|| {
        GraphError::Validation(format!(
            "adjacency edge_table '{edge_table_str}' is not in 'keyspace.table' form"
        ))
    })?;
    let edge_meta = table_metadata_for(Some(schema), edge_ks, edge_tbl).ok_or_else(|| {
        GraphError::Validation(format!(
            "edge table '{edge_table_str}' recorded in adjacency is not registered in the schema"
        ))
    })?;
    let edge_rt = crate::planner::ResolvedTable {
        keyspace: edge_ks.to_string(),
        table: edge_tbl.to_string(),
        graph_type: "edge".to_string(),
        label: edge_meta
            .extensions
            .get("graph.label")
            .cloned()
            .unwrap_or_default(),
    };
    Ok((edge_rt, edge_meta))
}

/// Resolve the OPPOSITE vertex table of an edge for a hop whose target node was
/// unlabeled (t_8c506227). The opposite endpoint is the edge's target vertex
/// for an outgoing traversal and its source vertex for an incoming one, named
/// by the edge's `graph.target_label` / `graph.source_label`. Fails loud when
/// the required endpoint label is absent or resolves to no vertex table, so a
/// mis-declared edge surfaces as a clear error rather than a null endpoint
/// (acceptance #4).
fn resolve_opposite_vertex(
    schema: Option<&Schema>,
    edge_meta: &ferrosa_schema::metadata::table::TableMetadata,
    neighbor_direction: u8,
) -> Result<(
    crate::planner::ResolvedTable,
    ferrosa_schema::metadata::table::TableMetadata,
)> {
    let schema = schema.ok_or_else(|| {
        GraphError::Validation(
            "label-agnostic relationship expansion requires schema metadata".into(),
        )
    })?;
    let edge_name = format!("{}.{}", edge_meta.keyspace, edge_meta.name);
    let (label_key, dir_word) = if neighbor_direction == DIRECTION_IN {
        ("graph.source_label", "incoming")
    } else {
        ("graph.target_label", "outgoing")
    };
    let vertex_label = edge_meta
        .extensions
        .get(label_key)
        .cloned()
        .ok_or_else(|| {
            GraphError::Validation(format!(
                "edge table '{edge_name}' lacks the '{label_key}' extension needed to hydrate the \
             {dir_word} endpoint of an unlabeled traversal; declare the edge's source/target \
             vertex labels"
            ))
        })?;
    let vertex_meta = resolve_table_by_graph_label(schema, &edge_meta.keyspace, &vertex_label)
        .ok_or_else(|| {
            GraphError::Validation(format!(
                "edge table '{edge_name}' declares {label_key}='{vertex_label}', but no vertex \
                 table with graph.label '{vertex_label}' exists in keyspace '{}'",
                edge_meta.keyspace
            ))
        })?;
    let vertex_rt = crate::planner::ResolvedTable {
        keyspace: vertex_meta.keyspace.clone(),
        table: vertex_meta.name.clone(),
        graph_type: "vertex".to_string(),
        label: vertex_label,
    };
    Ok((vertex_rt, vertex_meta))
}

/// Hydrate one hop neighbor: resolve the effective edge/vertex tables
/// (t_8c506227), match + filter the edge, hydrate the opposite vertex, and
/// build the resulting bindings. Returns `Ok(None)` when the candidate is
/// filtered out (edge property filter, or an unmatched target-node property).
/// All inputs are shared/immutable, so many neighbors can be hydrated
/// concurrently within a hop (t_0cc8d63e).
#[allow(clippy::too_many_arguments)]
async fn hydrate_hop_neighbor(
    write_path: &dyn GraphWrite,
    schema: Option<&Schema>,
    hop: &Hop,
    state: &ExpandState,
    vertex_key: &DecoratedKey,
    edge_meta: Option<&ferrosa_schema::metadata::table::TableMetadata>,
    vertex_meta: Option<&ferrosa_schema::metadata::table::TableMetadata>,
    row: &Row,
    neighbor_id: Vec<u8>,
) -> Result<Option<ExpandState>> {
    let neighbor_direction = match hop.direction {
        Direction::In => DIRECTION_IN,
        Direction::Out => DIRECTION_OUT,
        Direction::Both => row.clustering.get(2).copied().unwrap_or(DIRECTION_OUT),
    };
    // Cypher trails may revisit a vertex but cannot traverse one relationship twice.
    // Normalize incoming adjacency to storage direction. A colon prefix keeps
    // these spillable keys outside the grammar for user variables.
    let origin = vertex_key.key.as_bytes();
    let (src, dst) = if neighbor_direction == DIRECTION_IN {
        (neighbor_id.as_slice(), origin)
    } else {
        (origin, neighbor_id.as_slice())
    };
    let label_len = row
        .clustering
        .get(3..5)
        .map(|b| u16::from_be_bytes([b[0], b[1]]) as usize)
        .unwrap_or_default();
    let label = row.clustering.get(5..5 + label_len).unwrap_or_default();
    let edge_id = format!(
        ":trail:{}:{}:{}",
        hex::encode(src),
        hex::encode(label),
        hex::encode(dst)
    );
    if state.bindings.contains_key(&edge_id) {
        return Ok(None);
    }
    let need_edge =
        hop.rel_var.is_some() || !hop.prop_filters.is_empty() || hop.vertex_table.is_none();
    let resolved_edge = if hop.edge_table.is_none() && need_edge {
        Some(resolve_edge_from_adjacency_row(schema, row)?)
    } else {
        None
    };
    let eff_edge_table = hop
        .edge_table
        .as_ref()
        .or(resolved_edge.as_ref().map(|e| &e.0));
    let eff_edge_meta = edge_meta.or(resolved_edge.as_ref().map(|e| &e.1));
    let eff_edge_label = eff_edge_table
        .map(|e| e.label.as_str())
        .or(hop.edge_label.as_deref());
    let resolved_vertex = if hop.vertex_table.is_none() {
        match eff_edge_meta {
            Some(em) => Some(resolve_opposite_vertex(schema, em, neighbor_direction)?),
            None => None,
        }
    } else {
        None
    };
    let eff_vertex_table = hop
        .vertex_table
        .as_ref()
        .or(resolved_vertex.as_ref().map(|v| &v.0));
    let eff_vertex_meta = vertex_meta.or(resolved_vertex.as_ref().map(|v| &v.1));

    let edge_match = if !hop.prop_filters.is_empty() || hop.rel_var.is_some() {
        if let (Some(et), Some(meta)) = (eff_edge_table, eff_edge_meta) {
            let edge_tid = TableId::new(&et.keyspace, &et.table);
            find_edge_match(
                write_path,
                &edge_tid,
                meta,
                &state.bindings,
                &hop.prop_filters,
                src,
                dst,
                schema,
            )
            .await?
        } else {
            None
        }
    } else {
        None
    };

    if !hop.prop_filters.is_empty()
        && !edge_row_passes_filters(edge_match.as_ref(), &hop.prop_filters)
    {
        return Ok(None);
    }

    let mut bindings = state.bindings.clone();
    let neighbor_key = DecoratedKey::new(ferrosa_common::PartitionKey::new(neighbor_id.clone()));

    let mut target_bindings = HashMap::new();
    if let Some(var_name) = &hop.var {
        if let Some(value) = state.bindings.get(var_name) {
            target_bindings.insert(var_name.clone(), value.clone());
        }
    }
    if let Some(edge_match) = edge_match.as_ref() {
        target_bindings.insert("_edge".to_string(), edge_match.json.clone());
    }

    let neighbor_json = if let (Some(vertex_tid), Some(meta)) = (
        eff_vertex_table.map(|vt| TableId::new(&vt.keyspace, &vt.table)),
        eff_vertex_meta,
    ) {
        find_vertex_match(
            write_path,
            &vertex_tid,
            meta,
            &target_bindings,
            &neighbor_id,
            hop.target_props.as_slice(),
            hop.var.as_deref().unwrap_or("_hop"),
            schema,
        )
        .await?
        .map(|matched| matched.json)
    } else {
        None
    };

    if !hop.target_props.is_empty() && neighbor_json.is_none() {
        return Ok(None);
    }

    if let Some(var_name) = &hop.var {
        bindings.insert(
            var_name.clone(),
            neighbor_json.unwrap_or_else(|| serde_json::Value::String(hex::encode(&neighbor_id))),
        );
    }

    if let Some(rel_var) = &hop.rel_var {
        let mut edge_json = edge_binding_json(
            row,
            edge_match.as_ref(),
            eff_edge_label,
            if neighbor_direction == DIRECTION_IN {
                &neighbor_key
            } else {
                vertex_key
            },
            dst,
        );
        if let Some(meta) = eff_edge_meta {
            let endpoints: Vec<_> = ["graph.source", "graph.target"]
                .iter()
                .filter_map(|k| meta.extensions.get(*k))
                .collect();
            edge_json["__ferrosa_endpoints"] = serde_json::json!(endpoints);
            edge_json["_src"] = serde_json::json!(hex::encode(src));
            edge_json["_dst"] = serde_json::json!(hex::encode(dst));
        }
        bindings.insert(rel_var.clone(), edge_json);
    }

    bindings.insert(edge_id, serde_json::Value::Null);
    Ok(Some(ExpandState {
        current_key: neighbor_key,
        bindings,
    }))
}

/// Convert a `Literal` from the AST into raw bytes for storage.
fn literal_to_bytes(lit: &Literal) -> Vec<u8> {
    match lit {
        Literal::String(s) => s.as_bytes().to_vec(),
        Literal::Integer(i) => i.to_be_bytes().to_vec(),
        Literal::Float(f) => f.to_be_bytes().to_vec(),
        Literal::Bool(b) => vec![if *b { 1 } else { 0 }],
        Literal::Null => vec![],
    }
}

/// Convert an `Expr` to bytes, supporting only `Expr::Literal` for now.
fn expr_to_bytes(expr: &Expr) -> std::result::Result<Vec<u8>, GraphError> {
    match expr {
        Expr::Literal(lit) => Ok(literal_to_bytes(lit)),
        other => Err(GraphError::Validation(format!(
            "cannot convert expression to bytes: {other:?}"
        ))),
    }
}

fn expr_to_column_bytes(
    expr: &Expr,
    column_type: &str,
) -> std::result::Result<Vec<u8>, GraphError> {
    let Expr::Literal(lit) = expr else {
        return Err(GraphError::Validation(format!(
            "cannot convert expression to bytes: {expr:?}"
        )));
    };
    let ty = column_type.to_ascii_lowercase();
    match (lit, ty.as_str()) {
        // A `uuid` key column stores the 16 raw UUID bytes. This matches both the
        // synthesized-key path (a vertex CREATEd without an id) and the MERGE
        // path (`try_encode_expr_for_column_type`), so one logical vertex no
        // longer gets two different storage keys depending on whether CREATE or
        // MERGE wrote it — and a relationship whose uuid clustering column
        // requires 16 raw bytes can address it.
        (Literal::String(s), ty) if ty == "uuid" || ty.ends_with("uuidtype") => {
            let uuid = uuid::Uuid::parse_str(s).map_err(|e| {
                GraphError::Validation(format!("invalid UUID literal '{s}' for {column_type}: {e}"))
            })?;
            Ok(uuid.as_bytes().to_vec())
        }
        (Literal::String(s), _) => Ok(s.as_bytes().to_vec()),
        (Literal::Integer(i), "int" | "integer") => Ok((*i as i32).to_be_bytes().to_vec()),
        (Literal::Integer(i), _) => Ok(i.to_be_bytes().to_vec()),
        (Literal::Float(f), _) => Ok(f.to_be_bytes().to_vec()),
        (Literal::Bool(b), _) => Ok(vec![if *b { 1 } else { 0 }]),
        (Literal::Null, _) => Ok(vec![]),
    }
}

/// Encode properties positionally (no table metadata) into cells.
///
/// A non-literal value (map, list, computed expression) is a typed error, never
/// an empty cell: silently storing empty bytes is data loss (FM-50). Storing
/// maps and lists as jsonb is a later packet (D12).
/// Without a schema there is no column to give a property to, and numbering
/// the cells by their place in the statement would store them under whichever
/// columns happen to have those places.
fn refuse_properties_without_schema<'a>(
    table: &crate::planner::ResolvedTable,
    mut props: impl Iterator<Item = &'a (String, Expr)>,
) -> Result<()> {
    match props.next() {
        None => Ok(()),
        Some((name, _)) => Err(GraphError::Validation(format!(
            "table {}.{} has no schema here, so property {name:?} has no column to go to",
            table.keyspace, table.table
        ))),
    }
}

fn create_row_from_schema(
    op: &CreateOp,
    meta: Option<&ferrosa_schema::metadata::table::TableMetadata>,
    timestamp: i64,
) -> Result<(DecoratedKey, Row, String)> {
    let Some(meta) = meta else {
        let key_bytes = uuid::Uuid::new_v4().as_bytes().to_vec();
        let hex_key = hex::encode(&key_bytes);
        refuse_properties_without_schema(&op.table, op.props.iter())?;
        return Ok((
            DecoratedKey::new(PartitionKey::new(key_bytes)),
            Row {
                clustering: vec![],
                cells: vec![],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            },
            hex_key,
        ));
    };

    let prop = |name: &str| {
        op.props
            .iter()
            .find(|(prop_name, _)| prop_name == name)
            .map(|(_, expr)| expr)
    };

    let mut key_components = Vec::new();
    for pk_name in &meta.partition_key {
        let column = meta.columns.get(pk_name).ok_or_else(|| {
            GraphError::Validation(format!(
                "table {}.{} partition key column {pk_name} missing from metadata",
                meta.keyspace, meta.name
            ))
        })?;
        let key_bytes = if let Some(expr) = prop(pk_name) {
            expr_to_column_bytes(expr, &column.column_type)?
        } else {
            // Neo4j-style CREATE does not require applications to provide an
            // id property. For schema-backed Ferrosa vertex tables, synthesize
            // a primary key using the declared CQL type so the row can still be
            // materialized without treating the key as a regular property.
            match column.column_type.as_str() {
                "text" | "varchar" | "ascii" => uuid::Uuid::new_v4().to_string().into_bytes(),
                "uuid" => uuid::Uuid::new_v4().as_bytes().to_vec(),
                other => {
                    return Err(GraphError::Validation(format!(
                        "CREATE for label {} requires partition key property {pk_name} for unsupported generated key type {other}",
                        op.table.label
                    )))
                }
            }
        };
        key_components.push(key_bytes);
    }
    let key_bytes = if key_components.len() == 1 {
        key_components.remove(0)
    } else {
        encode_components(&key_components)
    };
    let hex_key = hex::encode(&key_bytes);

    let mut clustering_components = Vec::new();
    for (ck_name, _) in &meta.clustering_key {
        let column = meta.columns.get(ck_name).ok_or_else(|| {
            GraphError::Validation(format!(
                "table {}.{} clustering key column {ck_name} missing from metadata",
                meta.keyspace, meta.name
            ))
        })?;
        let expr = prop(ck_name).ok_or_else(|| {
            GraphError::Validation(format!(
                "CREATE for label {} requires clustering key property {ck_name}",
                op.table.label
            ))
        })?;
        clustering_components.push(expr_to_column_bytes(expr, &column.column_type)?);
    }
    let clustering = row_key(meta, clustering_components)?;

    let property_exprs = op
        .props
        .iter()
        .map(|(name, expr)| (name.clone(), expr.clone()))
        .collect();
    let cells = encode_storage_ordered_cells(meta, &property_exprs, timestamp)?;

    Ok((
        DecoratedKey::new(PartitionKey::new(key_bytes)),
        Row {
            clustering,
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
        },
        hex_key,
    ))
}

fn encode_components(components: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    for component in components {
        out.extend_from_slice(&(component.len() as u16).to_be_bytes());
        out.extend_from_slice(component);
    }
    out
}

/// Generate a current timestamp in microseconds since epoch.
fn now_micros() -> i64 {
    mutation_timestamp_at(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as i64,
    )
}

fn mutation_timestamp_at(wall_micros: i64) -> i64 {
    use std::sync::atomic::{AtomicI64, Ordering};
    // Allocate only during admitted execution, never while queued. Keep local
    // mutations ordered even when the clock repeats/regresses. Reserve +1 for
    // DELETE's adjacency repair. This is not a cross-process/CQL clock protocol.
    static LAST: AtomicI64 = AtomicI64::new(0);
    let next = |last: i64| wall_micros.max(last.checked_add(2).expect("graph timestamp overflow"));
    let previous = LAST
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
            Some(next(last))
        })
        .expect("timestamp update always supplies a value");
    next(previous)
}

#[test]
fn bolt_rmw_mutation_timestamps_advance_when_wall_clock_stalls_or_recedes() {
    let first = mutation_timestamp_at(100);
    let second = mutation_timestamp_at(100);
    let third = mutation_timestamp_at(99);
    // DELETE adjacency repair reserves timestamp + 1 as well.
    assert!(
        second > first + 1,
        "successor must outrank predecessor and repair"
    );
    assert!(
        third > second + 1,
        "wall clock regression cannot reorder admitted writes"
    );
}

/// Execute a CREATE plan: for each CreateOp, build a Row with cells from the
/// properties and write it to storage.
async fn execute_create(
    write_path: &dyn GraphWrite,
    creates: &[CreateOp],
    return_clause: Option<&crate::parser::ReturnClause>,
    _config: &GraphEngineConfig,
    start: Instant,
    schema: Option<&Schema>,
) -> Result<GraphResult> {
    let mut stats = QueryStats::default();
    let timestamp = now_micros();

    // Accumulate (var_name, hex_key) for each written node so that a RETURN
    // clause can project the created vertex IDs back to the caller.
    let mut var_keys: Vec<(Option<String>, String)> = Vec::with_capacity(creates.len());
    // The row each vertex was written AS, so a RETURN of a property reports the value
    // just written rather than null (t_743d269f). `row_to_json` is the one decoder, so
    // a projected property and a later MATCH agree.
    let mut var_rows: Vec<(Option<String>, serde_json::Value)> = Vec::with_capacity(creates.len());

    for op in creates {
        let table_id = TableId::new(&op.table.keyspace, &op.table.table);
        let strategy = graph_replication_strategy(schema, &op.table.keyspace)?;

        let meta = schema.and_then(|schema| {
            table_metadata_for(Some(schema), &op.table.keyspace, &op.table.table)
        });
        let (key, row, hex_key) = create_row_from_schema(op, meta.as_ref(), timestamp)?;
        // Shared with the RETURN projection below, so the row is not copied.
        let row = Arc::new(row);
        let columns = match meta.as_ref() {
            Some(meta) => ColumnLayout::for_table(meta)?,
            None => ColumnLayout::of_no_columns(),
        };
        let planned = PlannedRow::new(Arc::clone(&row), columns);

        let adjacency = explicit_adjacency_for(schema, &table_id, &key, &planned, timestamp);
        write_path
            .write(
                &table_id,
                &key,
                planned,
                timestamp,
                graph_write_consistency(),
                &strategy,
            )
            .await?;
        write_explicit_adjacency_entries(write_path, &table_id, adjacency, schema).await?;
        stats.vertices_written += 1;
        // Project from the row as WRITTEN: build a one-row partition view so the
        // existing decoder produces exactly what a read of this row would.
        let projected = match meta.as_ref() {
            Some(meta) => {
                let part = ferrosa_sstable::types::Partition {
                    key: key.clone(),
                    deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                    static_row: None,
                    rows: vec![Arc::clone(&row)],
                };
                row_to_json(meta, &part, &row)
            }
            None => serde_json::Value::Null,
        };
        var_rows.push((op.var.clone(), projected));
        var_keys.push((op.var.clone(), hex_key));
    }

    stats.execution_ms = start.elapsed().as_millis() as u64;

    // If a RETURN clause was provided, project from the rows as WRITTEN.
    if let Some(rc) = return_clause {
        let columns = build_columns(rc);
        // One output row per written vertex, each RETURN item resolved against that
        // vertex's own row: a bare variable is the node (its id), a property is the
        // value just written. Resolving only `Expr::Var` here is what made
        // `RETURN m.title` null (t_743d269f).
        let mut rows: Vec<Vec<serde_json::Value>> = Vec::with_capacity(var_rows.len());
        for (var, projected) in &var_rows {
            let row: Vec<serde_json::Value> = rc
                .items
                .iter()
                .map(|item| project_return_item(&item.expr, var.as_deref(), projected, &var_keys))
                .collect();
            rows.push(row);
        }
        return Ok(GraphResult {
            columns,
            rows,
            stats,
        });
    }

    // A write with no RETURN answers NO rows (t_04660ccf). The counts are in `stats`
    // already; a synthetic row would put them in a record the caller never asked for
    // and Neo4j never sends.
    Ok(GraphResult {
        columns: Vec::new(),
        rows: Vec::new(),
        stats,
    })
}

/// Resolve one RETURN item against the row a vertex was written as.
///
/// `Expr::Var(v)` is the node itself, reported as its key; `Expr::Property { var, name }`
/// is the property's value from the written row. Anything else is null, which is the
/// existing behaviour for an expression this path cannot evaluate.
fn project_return_item(
    expr: &crate::parser::Expr,
    writing_var: Option<&str>,
    projected: &serde_json::Value,
    var_keys: &[(Option<String>, String)],
) -> serde_json::Value {
    use crate::parser::Expr;
    match expr {
        Expr::Var(name) => var_keys
            .iter()
            .find(|(v, _)| v.as_deref() == Some(name.as_str()))
            .map(|(_, hex)| serde_json::Value::String(hex.clone()))
            .unwrap_or(serde_json::Value::Null),
        Expr::Property { var, name } => {
            // Only the vertex this row belongs to can answer a property.
            if writing_var != Some(var.as_str()) {
                return serde_json::Value::Null;
            }
            projected
                .get(name)
                .cloned()
                .unwrap_or(serde_json::Value::Null)
        }
        _ => serde_json::Value::Null,
    }
}

/// Derive a deterministic content-addressed partition key from match-property bytes.
///
/// Properties are sorted by key name to ensure two callers with the same logical
/// match properties always arrive at the same bytes regardless of insertion order.
/// This is the R1 mitigation: concurrent MERGE calls with identical match-props
/// will hash to the same partition key, so at-most-once write semantics hold
/// even without row-level locks (last-write-wins on the same key is idempotent).
///
/// Key layout: `blake3(key_name_0 || NUL || value_bytes_0 || NUL || key_name_1 || ...)`
/// sorted by `key_name`.
fn content_addressed_digest(match_props: &[(String, Expr)]) -> Result<blake3::Hash> {
    let mut sorted: Vec<&(String, Expr)> = match_props.iter().collect();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));

    let mut hasher = blake3::Hasher::new();
    for (name, expr) in &sorted {
        hasher.update(name.as_bytes());
        hasher.update(b"\x00");
        let val_bytes = expr_to_bytes(expr)?;
        hasher.update(&val_bytes);
        hasher.update(b"\x00");
    }
    Ok(hasher.finalize())
}

fn content_addressed_key(match_props: &[(String, Expr)]) -> Result<Vec<u8>> {
    Ok(content_addressed_digest(match_props)?.as_bytes().to_vec())
}

fn graph_write_consistency() -> ConsistencyLevel {
    ConsistencyLevel::Quorum
}

/// Preserve the declared identity width on both vertex creation and unresolved
/// edge endpoints. Bound keys and fully schema-derived shapes bypass this.
fn content_addressed_key_for_type(
    match_props: &[(String, Expr)],
    column_type: Option<&str>,
) -> Result<Vec<u8>> {
    if column_type.is_some_and(|ty| ty.eq_ignore_ascii_case("uuid")) {
        // Encode exactly one UUID's key bytes, allocating only the final width.
        let digest = content_addressed_digest(match_props)?;
        Ok(digest.as_bytes()[..16].to_vec())
    } else {
        content_addressed_key(match_props)
    }
}

fn fallback_merge_key_type(
    meta: Option<&ferrosa_schema::metadata::table::TableMetadata>,
    clustering: bool,
) -> Option<&str> {
    let meta = meta?;
    let name = if clustering {
        if meta.clustering_key.len() != 1 {
            return None;
        }
        &meta.clustering_key[0].0
    } else {
        if meta.partition_key.len() != 1 {
            return None;
        }
        &meta.partition_key[0]
    };
    meta.columns
        .get(name)
        .map(|column| column.column_type.as_str())
}

/// Execute a MERGE plan: match-or-create with content-addressed deterministic key.
///
/// For each MergeOp (in declaration order, preserving R2 binding dependency):
///   1. Derive the partition key via `content_addressed_key(match_props)`.
///   2. Attempt `write_path.read()` to check whether the row already exists.
///   3. If absent: call `write_path.write()` (same path as `execute_create`) so
///      that `AdjacencyIndexObserver` fires on the new row (R3 mitigation).
///   4. If present: skip create; proceed to SET phase.
///
/// After all merges, apply any trailing SET assignments.
async fn execute_merge(
    write_path: &dyn GraphWrite,
    merges: &[MergeOp],
    set_clause: &[crate::parser::Assignment],
    return_clause: Option<&crate::parser::ReturnClause>,
    _config: &GraphEngineConfig,
    start: Instant,
    schema: Option<&Schema>,
) -> Result<GraphResult> {
    let mut stats = QueryStats::default();
    let timestamp = now_micros();
    let strategy = graph_replication_strategy(
        schema,
        merges
            .first()
            .map(|op| op.table.keyspace.as_str())
            .unwrap_or_default(),
    )?;

    // var_name -> (table_id, key, clustering) so that SET can update the same row
    // that MERGE created or matched, including edge rows.
    let mut var_keys: HashMap<String, (TableId, DecoratedKey, Vec<u8>, bool)> = HashMap::new();
    let mut created = std::collections::HashSet::new();
    let mut var_rows: HashMap<String, serde_json::Value> = HashMap::new();

    for op in merges {
        // --- Precondition: table must be identified ---
        let table_id = TableId::new(&op.table.keyspace, &op.table.table);
        let op_set_props: Vec<(String, Expr)> = op
            .var
            .as_ref()
            .map(|var_name| {
                set_clause
                    .iter()
                    .filter(|a| &a.var == var_name && a.on_create.is_none())
                    .map(|a| (a.property.clone(), a.value.clone()))
                    .collect()
            })
            .unwrap_or_default();

        let mut shape = build_merge_write_shape(op, &op_set_props, schema, timestamp)?;
        if !shape.used_schema_layout {
            if let Some(schema_ref) = schema {
                if let Some(inferred) = infer_schema_aware_merge_shape(
                    write_path,
                    op,
                    &op_set_props,
                    schema_ref,
                    timestamp,
                    &var_rows,
                )
                .await?
                {
                    shape = inferred;
                } else if schema_merge_requires_hidden_key_resolution(op, &op_set_props, schema_ref)
                {
                    return Err(GraphError::Validation(format!(
                        "MERGE on '{}.{}' is missing required scoped key columns; match existing scoped vertices or set the missing key properties explicitly",
                        op.table.keyspace, op.table.table
                    )));
                }
            }
        }

        // An edge's storage key IS its endpoints' keys: the partition is the
        // source vertex's key and the clustering is the destination vertex's key
        // (see `execute_delete`, which reconstructs the edge key exactly this
        // way, and the hop read path). A MATCH-selected endpoint is not a
        // property expression — its own MergeOp above already resolved its real
        // storage key by reading it — so thread those raw key BYTES here instead
        // of hashing the endpoint's match properties. `content_addressed_key`
        // yields a 32-byte blake3 digest, which a 16-byte uuid clustering column
        // rejects with `expects 16 raw bytes but row provided 32`. Raw bytes also
        // keep every other key type (text, bigint, composite) byte-faithful,
        // where re-parsing a projected `_id` hex string would not.
        //
        // Only the schemaless fallback is rebound: when the schema-aware path
        // already derived the key columns (a scalar edge shape, or a composite
        // relationship table with more than one key component) it owns the
        // shape, and the raw source/target key bytes here would truncate a
        // composite key. The single-component check below is the exact shape the
        // read/DELETE paths reconstruct: graph.source is the sole partition
        // column and graph.target the sole clustering column.
        if op.table.graph_type == "edge" && !shape.used_schema_layout {
            let single_component_key = schema
                .and_then(|schema_ref| {
                    table_metadata_for(Some(schema_ref), &op.table.keyspace, &op.table.table)
                })
                .is_some_and(|meta| {
                    let src_is_partition = meta.extensions.get("graph.source").is_some_and(|src| {
                        meta.partition_key.len() == 1 && meta.partition_key[0] == *src
                    });
                    let dst_is_clustering =
                        meta.extensions.get("graph.target").is_some_and(|dst| {
                            meta.clustering_key.len() == 1 && meta.clustering_key[0].0 == *dst
                        });
                    src_is_partition && dst_is_clustering
                });
            if single_component_key {
                let src_key = op
                    .src_var
                    .as_ref()
                    .and_then(|var| var_keys.get(var))
                    .map(|(_, key, _, _)| key.key.as_bytes().to_vec());
                let dst_key = op
                    .dst_var
                    .as_ref()
                    .and_then(|var| var_keys.get(var))
                    .map(|(_, key, _, _)| key.key.as_bytes().to_vec());
                if let Some(src_bytes) = src_key {
                    shape.key = DecoratedKey::new(PartitionKey::new(src_bytes));
                }
                if let Some(dst_bytes) = dst_key {
                    shape.clustering = dst_bytes;
                }
            }
        }

        let key = shape.key.clone();
        let clustering = shape.clustering.clone();

        let skip_partition_read = return_clause.is_none()
            && !set_clause.iter().any(|a| a.on_create.is_some())
            && merge_can_bind_schema_key_only_vertex_without_read(op, &shape);

        // Step 2: read-before-write — check for existing row unless this is a
        // schema-aware key-only vertex MERGE. Scoped graph vertex tables can have
        // very large partitions (for example agent_memory.entity_store is keyed
        // by (tenant_id, session_id) and clustered by entity_id); materializing
        // the whole partition just to bind one primary-key row can OOM the graph
        // service. A key-only MERGE has all storage-key bytes already in `shape`
        // and no regular cells to preserve from an existing row, so it can bind
        // from the deterministic key shape and write an idempotent liveness row
        // without a partition read.
        //
        // Treat `skip_partition_read` as "no read, but still WRITE the liveness
        // row idempotently". The previous code set `row_exists = true` here,
        // which skipped the create arm entirely — leaving the entity_store
        // partition with no row at all and breaking every subsequent
        // `MATCH (a:Entity {entity_id})` (smoke "graph readback: KNOWN ISSUE
        // rows=[]"). Idempotent LWW means re-writing the same key with the same
        // empty-cells liveness row at a fresh timestamp is safe — it's
        // exactly the same shape we'd write on the first MERGE — and the read
        // path then finds the row via the normal anchor scan + clustering
        // match.
        let existing = if skip_partition_read {
            None
        } else {
            write_path.read(&table_id, &key).await.map_err(|e| {
                tracing::error!(
                    file = file!(),
                    line = line!(),
                    error = %e,
                    table = %op.table.table,
                    "execute_merge: read failed"
                );
                e
            })?
        };
        let row_exists = if skip_partition_read {
            false
        } else {
            existing.as_ref().is_some_and(|partition| {
                partition
                    .rows
                    .iter()
                    .any(|row| row.clustering == clustering)
            })
        };
        let existing_row_json = schema.and_then(|schema_ref| {
            let meta = table_metadata_for(Some(schema_ref), &op.table.keyspace, &op.table.table)?;
            let partition = existing.as_ref()?;
            let row = partition
                .rows
                .iter()
                .find(|row| row.clustering == clustering)?;
            Some(row_to_json(&meta, partition, row))
        });

        if !row_exists {
            // Step 3: create arm — use write_path.write() to fire adjacency observer (R3).
            let row = Row {
                clustering: clustering.clone(),
                cells: shape.create_cells.clone(),
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            };

            let row = PlannedRow::new(Arc::new(row), Arc::clone(&shape.columns));
            let adjacency = explicit_adjacency_for(schema, &table_id, &key, &row, timestamp);
            write_path
                .write(
                    &table_id,
                    &key,
                    row,
                    timestamp,
                    graph_write_consistency(),
                    &strategy,
                )
                .await
                .map_err(|e| {
                    tracing::error!(
                        file = file!(),
                        line = line!(),
                        error = %e,
                        table = %op.table.table,
                        "execute_merge: write failed on create arm"
                    );
                    e
                })?;
            write_explicit_adjacency_entries(write_path, &table_id, adjacency, schema).await?;
            stats.vertices_written += 1;
        }
        // Existing row: no create needed, count as read.
        stats.vertices_read += 1;

        if let Some(var_name) = &op.var {
            var_keys.insert(
                var_name.clone(),
                (table_id, key, clustering, shape.used_schema_layout),
            );
            if let Some(row_json) = existing_row_json.or_else(|| {
                let meta = table_metadata_for(schema, &op.table.keyspace, &op.table.table)?;
                let row = Row {
                    clustering: shape.clustering.clone(),
                    cells: shape.create_cells.clone(),
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                };
                let partition = ferrosa_sstable::types::Partition {
                    key: shape.key.clone(),
                    deletion: DeletionTime::LIVE,
                    static_row: None,
                    rows: vec![Arc::new(row.clone())],
                };
                Some(row_to_json(&meta, &partition, &row))
            }) {
                let mut row_json = row_json;
                if !row_exists {
                    created.insert(var_name.clone());
                }
                if op.table.graph_type == "edge" {
                    row_json["_type"] = serde_json::json!(op.table.label);
                }
                var_rows.insert(var_name.clone(), row_json);
            }
        }
    }

    // Step 4: apply trailing SET assignments.
    for assignment in set_clause {
        let (var, property, val_expr) = (&assignment.var, &assignment.property, &assignment.value);
        if assignment
            .on_create
            .is_some_and(|flag| flag != created.contains(var))
        {
            continue;
        }
        let Some((table_id, key, clustering, used_schema_layout)) = var_keys.get(var) else {
            return Err(GraphError::Validation(format!(
                "execute_merge: SET references variable '{}' which was not bound by any MERGE; \
                 check that the MERGE pattern declares a variable binding \
                 (file: {}, line: {})",
                var,
                file!(),
                line!()
            )));
        };

        let meta = table_metadata_for(schema, &table_id.keyspace, &table_id.table);
        let column = meta
            .as_ref()
            .and_then(|meta| Some((meta, meta.storage_column_index(property)?)));
        let Some((meta, column_idx)) = column else {
            if *used_schema_layout
                && matches!(
                    meta.as_ref().and_then(|meta| column_kind(meta, property)),
                    Some(
                        ferrosa_schema::metadata::column::ColumnKind::PartitionKey
                            | ferrosa_schema::metadata::column::ColumnKind::Clustering
                    )
                )
            {
                continue;
            }
            return Err(GraphError::Validation(format!(
                "execute_merge: SET references unknown property '{}' on table '{}.{}'",
                property, table_id.keyspace, table_id.table
            )));
        };
        let bytes = encode_property_value(meta, property, val_expr)?;

        let update_row = Row {
            clustering: clustering.clone(),
            cells: vec![(column_idx, CellValue::live(bytes, timestamp))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        };

        write_path
            .write(
                table_id,
                key,
                PlannedRow::new(Arc::new(update_row), ColumnLayout::for_table(meta)?),
                timestamp,
                graph_write_consistency(),
                &strategy,
            )
            .await
            .map_err(|e| {
                tracing::error!(
                    file = file!(),
                    line = line!(),
                    error = %e,
                    var = %var,
                    property = %property,
                    "execute_merge: SET write failed"
                );
                e
            })?;
        let value = eval::eval_expr(val_expr, &var_rows)?;
        if let Some(row) = var_rows.get_mut(var) {
            row[property] = value;
        }
        stats.vertices_written += 1;
    }

    stats.execution_ms = start.elapsed().as_millis() as u64;

    if let Some(rc) = return_clause {
        return Ok(GraphResult {
            columns: build_columns(rc),
            rows: vec![eval_return_items(&rc.items, &var_rows)?],
            stats,
        });
    }
    Ok(GraphResult {
        columns: vec!["status".to_string()],
        rows: vec![vec![serde_json::Value::String(format!(
            "merged {} vertices, {} properties updated",
            merges.len(),
            set_clause.len()
        ))]],
        stats,
    })
}

fn build_merge_write_shape(
    op: &MergeOp,
    set_props: &[(String, Expr)],
    schema: Option<&Schema>,
    timestamp: i64,
) -> Result<MergeWriteShape> {
    if let Some(shape) = build_schema_aware_merge_shape(op, set_props, schema, timestamp)? {
        return Ok(shape);
    }

    let fallback_meta = table_metadata_for(schema, &op.table.keyspace, &op.table.table);
    let key_bytes: Vec<u8> = if op.table.graph_type == "edge" {
        match &op.src_match_props {
            Some(src_props) => content_addressed_key_for_type(
                src_props,
                fallback_merge_key_type(fallback_meta.as_ref(), false),
            )?,
            None => {
                tracing::error!(
                    file = file!(),
                    line = line!(),
                    table = %op.table.table,
                    graph_type = %op.table.graph_type,
                    "execute_merge: edge MergeOp has no src_match_props — \
                     cannot derive partition key for adjacency index. \
                     The planner did not thread the source node's props \
                     into this MergeOp. This is a planner bug."
                );
                return Err(crate::error::GraphError::Validation(format!(
                    "execute_merge: edge MergeOp for table '{}' has no \
                     src_match_props; cannot derive partition key \
                     (file: {}, line: {})",
                    op.table.table,
                    file!(),
                    line!()
                )));
            }
        }
    } else {
        content_addressed_key_for_type(
            &op.match_props,
            fallback_merge_key_type(fallback_meta.as_ref(), false),
        )?
    };

    let clustering: Vec<u8> = if op.table.graph_type == "edge" {
        match &op.dst_match_props {
            Some(dst_props) => content_addressed_key_for_type(
                dst_props,
                fallback_merge_key_type(fallback_meta.as_ref(), true),
            )?,
            None => {
                tracing::error!(
                    file = file!(),
                    line = line!(),
                    table = %op.table.table,
                    graph_type = %op.table.graph_type,
                    "execute_merge: edge MergeOp has no dst_match_props — \
                     cannot derive clustering key for adjacency index. \
                     The planner did not thread the destination node's props \
                     into this MergeOp. This is a planner bug."
                );
                return Err(crate::error::GraphError::Validation(format!(
                    "execute_merge: edge MergeOp for table '{}' has no \
                     dst_match_props; cannot derive clustering key \
                     (file: {}, line: {})",
                    op.table.table,
                    file!(),
                    line!()
                )));
            }
        }
    } else {
        vec![]
    };

    let (create_cells, columns) = match &fallback_meta {
        Some(meta) => {
            let property_exprs: HashMap<String, Expr> = op
                .match_props
                .iter()
                .chain(op.create_props.iter())
                .chain(set_props.iter())
                .map(|(name, expr)| (name.clone(), expr.clone()))
                .collect();
            (
                encode_storage_ordered_cells(meta, &property_exprs, timestamp)?,
                ColumnLayout::for_table(meta)?,
            )
        }
        None => {
            refuse_properties_without_schema(
                &op.table,
                op.match_props.iter().chain(op.create_props.iter()),
            )?;
            (vec![], ColumnLayout::of_no_columns())
        }
    };

    Ok(MergeWriteShape {
        key: DecoratedKey::new(PartitionKey::new(key_bytes)),
        clustering,
        create_cells,
        columns,
        used_schema_layout: false,
    })
}

fn merge_can_bind_schema_key_only_vertex_without_read(
    op: &MergeOp,
    shape: &MergeWriteShape,
) -> bool {
    op.table.graph_type == "vertex"
        && shape.used_schema_layout
        && shape.create_cells.is_empty()
        && !shape.clustering.is_empty()
}

fn build_schema_aware_merge_shape(
    op: &MergeOp,
    set_props: &[(String, Expr)],
    schema: Option<&Schema>,
    timestamp: i64,
) -> Result<Option<MergeWriteShape>> {
    let Some(schema) = schema else {
        return Ok(None);
    };
    let snap = schema.snapshot();
    let Some(meta) = snap
        .tables
        .get(&(op.table.keyspace.clone(), op.table.table.clone()))
    else {
        return Ok(None);
    };

    let mut property_exprs: HashMap<String, Expr> = HashMap::new();
    for (name, expr) in op.match_props.iter().chain(op.create_props.iter()) {
        property_exprs.insert(name.clone(), expr.clone());
    }
    for (name, expr) in set_props {
        property_exprs.insert(name.clone(), expr.clone());
    }

    if op.table.graph_type == "edge" {
        if let Some(source_col) = meta.extensions.get("graph.source") {
            if !property_exprs.contains_key(source_col) {
                if let Some(source_type) = meta
                    .columns
                    .get(source_col)
                    .map(|col| col.column_type.as_str())
                {
                    if let Some(expr) = resolve_endpoint_property_expr(
                        op.src_match_props.as_deref(),
                        source_col,
                        source_type,
                    ) {
                        property_exprs.insert(source_col.clone(), expr);
                    }
                }
            }
        }
        if let Some(target_col) = meta.extensions.get("graph.target") {
            if !property_exprs.contains_key(target_col) {
                if let Some(target_type) = meta
                    .columns
                    .get(target_col)
                    .map(|col| col.column_type.as_str())
                {
                    if let Some(expr) = resolve_endpoint_property_expr(
                        op.dst_match_props.as_deref(),
                        target_col,
                        target_type,
                    ) {
                        property_exprs.insert(target_col.clone(), expr);
                    }
                }
            }
        }
    }

    let mut partition_components = Vec::with_capacity(meta.partition_key.len());
    for pk_name in &meta.partition_key {
        let Some(expr) = property_exprs.get(pk_name) else {
            return Ok(None);
        };
        let Some(column) = meta.columns.get(pk_name) else {
            return Ok(None);
        };
        let Ok(bytes) = try_encode_expr_for_column_type(expr, &column.column_type) else {
            return Ok(None);
        };
        partition_components.push(bytes);
    }

    let mut clustering_components = Vec::with_capacity(meta.clustering_key.len());
    for (ck_name, _) in &meta.clustering_key {
        let Some(expr) = property_exprs.get(ck_name) else {
            return Ok(None);
        };
        let Some(column) = meta.columns.get(ck_name) else {
            return Ok(None);
        };
        let Ok(bytes) = try_encode_expr_for_column_type(expr, &column.column_type) else {
            return Ok(None);
        };
        clustering_components.push(bytes);
    }

    let partition_key = encode_partition_components(&partition_components);
    let clustering = row_key(meta, clustering_components)?;
    let create_cells = encode_storage_ordered_cells(meta, &property_exprs, timestamp)?;

    Ok(Some(MergeWriteShape {
        key: DecoratedKey::new(PartitionKey::new(partition_key)),
        clustering,
        create_cells,
        columns: ColumnLayout::for_table(meta)?,
        used_schema_layout: true,
    }))
}

async fn infer_schema_aware_merge_shape(
    write_path: &dyn GraphWrite,
    op: &MergeOp,
    set_props: &[(String, Expr)],
    schema: &Schema,
    timestamp: i64,
    bound_rows: &HashMap<String, serde_json::Value>,
) -> Result<Option<MergeWriteShape>> {
    let snap = schema.snapshot();
    let Some(meta) = snap
        .tables
        .get(&(op.table.keyspace.clone(), op.table.table.clone()))
        .cloned()
    else {
        return Ok(None);
    };

    let mut property_exprs: HashMap<String, Expr> = HashMap::new();
    for (name, expr) in op.match_props.iter().chain(op.create_props.iter()) {
        property_exprs.insert(name.clone(), expr.clone());
    }
    for (name, expr) in set_props {
        property_exprs.insert(name.clone(), expr.clone());
    }

    if op.table.graph_type == "edge" {
        if let Some(source_col) = meta.extensions.get("graph.source") {
            if !property_exprs.contains_key(source_col) {
                if let Some(source_type) = meta
                    .columns
                    .get(source_col)
                    .map(|col| col.column_type.as_str())
                {
                    if let Some(expr) = resolve_endpoint_property_expr(
                        op.src_match_props.as_deref(),
                        source_col,
                        source_type,
                    ) {
                        property_exprs.insert(source_col.clone(), expr);
                    }
                }
            }
        }
        if let Some(target_col) = meta.extensions.get("graph.target") {
            if !property_exprs.contains_key(target_col) {
                if let Some(target_type) = meta
                    .columns
                    .get(target_col)
                    .map(|col| col.column_type.as_str())
                {
                    if let Some(expr) = resolve_endpoint_property_expr(
                        op.dst_match_props.as_deref(),
                        target_col,
                        target_type,
                    ) {
                        property_exprs.insert(target_col.clone(), expr);
                    }
                }
            }
        }

        let mut source_json = if let Some(var_name) = op.src_var.as_ref() {
            bound_rows.get(var_name).cloned()
        } else {
            None
        };
        if source_json.is_none() {
            if let (Some(source_label), Some(source_props)) = (
                meta.extensions.get("graph.source_label"),
                op.src_match_props.as_deref(),
            ) {
                if let Some(source_meta) =
                    resolve_table_by_graph_label(schema, &op.table.keyspace, source_label)
                {
                    let source_tid = TableId::new(&source_meta.keyspace, &source_meta.name);
                    source_json = find_table_row_by_props(
                        write_path,
                        &source_tid,
                        &source_meta,
                        source_props,
                        "src",
                    )
                    .await
                    .map(|row| row.map(|row| row.json))?;
                }
            }
        }
        let mut target_json = if let Some(var_name) = op.dst_var.as_ref() {
            bound_rows.get(var_name).cloned()
        } else {
            None
        };
        if target_json.is_none() {
            if let (Some(target_label), Some(target_props)) = (
                meta.extensions.get("graph.target_label"),
                op.dst_match_props.as_deref(),
            ) {
                if let Some(target_meta) =
                    resolve_table_by_graph_label(schema, &op.table.keyspace, target_label)
                {
                    let target_tid = TableId::new(&target_meta.keyspace, &target_meta.name);
                    target_json = find_table_row_by_props(
                        write_path,
                        &target_tid,
                        &target_meta,
                        target_props,
                        "dst",
                    )
                    .await
                    .map(|row| row.map(|row| row.json))?;
                }
            }
        }

        for key_name in meta
            .partition_key
            .iter()
            .chain(meta.clustering_key.iter().map(|(name, _)| name))
        {
            if property_exprs.contains_key(key_name) {
                continue;
            }

            let source_value = source_json
                .as_ref()
                .and_then(|row| row.get(key_name))
                .and_then(json_value_to_expr);
            let target_value = target_json
                .as_ref()
                .and_then(|row| row.get(key_name))
                .and_then(json_value_to_expr);

            let inferred = match (source_value, target_value) {
                (Some(src), Some(dst)) if src == dst => Some(src),
                (Some(src), None) => Some(src),
                (None, Some(dst)) => Some(dst),
                _ => None,
            };
            if let Some(expr) = inferred {
                property_exprs.insert(key_name.clone(), expr);
            }
        }
    } else {
        let table_tid = TableId::new(&meta.keyspace, &meta.name);
        if let Some(existing) =
            find_table_row_by_props(write_path, &table_tid, &meta, &op.match_props, "n").await?
        {
            return Ok(Some(MergeWriteShape {
                key: existing.key,
                clustering: existing.clustering,
                create_cells: vec![],
                columns: ColumnLayout::of_no_columns(),
                used_schema_layout: true,
            }));
        }
    }

    let mut partition_components = Vec::with_capacity(meta.partition_key.len());
    for pk_name in &meta.partition_key {
        let Some(expr) = property_exprs.get(pk_name) else {
            return Ok(None);
        };
        let Some(column) = meta.columns.get(pk_name) else {
            return Ok(None);
        };
        let Ok(bytes) = try_encode_expr_for_column_type(expr, &column.column_type) else {
            return Ok(None);
        };
        partition_components.push(bytes);
    }

    let mut clustering_components = Vec::with_capacity(meta.clustering_key.len());
    for (ck_name, _) in &meta.clustering_key {
        let Some(expr) = property_exprs.get(ck_name) else {
            return Ok(None);
        };
        let Some(column) = meta.columns.get(ck_name) else {
            return Ok(None);
        };
        let Ok(bytes) = try_encode_expr_for_column_type(expr, &column.column_type) else {
            return Ok(None);
        };
        clustering_components.push(bytes);
    }

    let partition_key = encode_partition_components(&partition_components);
    let clustering = row_key(&meta, clustering_components)?;
    let create_cells = encode_storage_ordered_cells(&meta, &property_exprs, timestamp)?;

    Ok(Some(MergeWriteShape {
        key: DecoratedKey::new(PartitionKey::new(partition_key)),
        clustering,
        create_cells,
        columns: ColumnLayout::for_table(&meta)?,
        used_schema_layout: true,
    }))
}

fn is_text_list(ty: &str) -> bool {
    ty.eq_ignore_ascii_case("list<text>") || ty.eq_ignore_ascii_case("list<varchar>")
}

/// Reconcile list entries using the same path, deletion and TTL rules as CQL.
fn decode_text_list(row: &Row, index: u16) -> Option<serde_json::Value> {
    use ferrosa_common::{CqlType, CqlValue};
    let cells: Vec<_> = row
        .cells
        .iter()
        .filter_map(|(idx, cell)| (*idx == index).then_some(cell))
        .collect();
    if cells.is_empty() {
        return None;
    }
    let ty = CqlType::List(Box::new(CqlType::Varchar));
    let now = i32::try_from(now_micros() / 1_000_000).unwrap_or(i32::MAX);
    let Ok(Some(CqlValue::List(items))) =
        ferrosa_row_bridge::assemble_column_cells(&ty, &cells, now)
    else {
        return None;
    };
    let values = items
        .into_iter()
        .map(|v| match v {
            CqlValue::Text(s) => Some(serde_json::Value::String(s.to_string())),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    Some(serde_json::Value::Array(values))
}

/// List cell paths reserve 14 bits for the element sequence. Reject an
/// unrepresentable list before it can overwrite an earlier element.
fn append_text_list(
    cells: &mut Vec<(u16, CellValue)>,
    index: u16,
    expr: &Expr,
    timestamp: i64,
) -> Result<()> {
    let Expr::List(items) = expr else {
        return Err(GraphError::Validation("list<text> requires a list".into()));
    };
    if items.is_empty() || items.len() > 1 << 14 {
        return Err(GraphError::Validation(
            "non-frozen text lists require 1 to 16384 elements".into(),
        ));
    }
    cells.reserve(items.len());
    for (seq, item) in items.iter().enumerate() {
        let Expr::Literal(Literal::String(value)) = item else {
            return Err(GraphError::Validation(
                "list<text> requires string elements".into(),
            ));
        };
        let path = ferrosa_row_bridge::list_cell_path(timestamp, seq as u16);
        let cell = CellValue::live(value.as_bytes().to_vec(), timestamp).with_path(path);
        cells.push((index, cell));
    }
    Ok(())
}

fn encode_storage_ordered_cells(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    property_exprs: &HashMap<String, Expr>,
    timestamp: i64,
) -> Result<Vec<(u16, CellValue)>> {
    let mut create_cells = Vec::new();
    for column in meta.columns.values() {
        match column.kind {
            ferrosa_schema::metadata::column::ColumnKind::Regular
            | ferrosa_schema::metadata::column::ColumnKind::Static => {
                if let Some(expr) = property_exprs.get(&column.name) {
                    let storage_idx = meta.storage_column_index(&column.name).ok_or_else(|| {
                        GraphError::Validation(format!(
                            "table '{}.{}' column '{}' has no storage column index",
                            meta.keyspace, meta.name, column.name
                        ))
                    })?;
                    if is_text_list(&column.column_type) {
                        append_text_list(&mut create_cells, storage_idx, expr, timestamp)?;
                        continue;
                    }
                    if matches!(expr, Expr::List(_)) {
                        return Err(GraphError::Validation(format!(
                            "column {} does not accept a text list",
                            column.name
                        )));
                    }
                    let bytes = encode_expr_for_column_type(expr, &column.column_type)?;
                    create_cells.push((storage_idx, CellValue::live(bytes, timestamp)));
                }
            }
            _ => {}
        }
    }
    create_cells.sort_by_key(|(idx, _)| *idx);
    Ok(create_cells)
}

fn storage_cell_columns(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
) -> Vec<&ferrosa_schema::metadata::column::ColumnMetadata> {
    let mut columns: Vec<_> = meta
        .columns
        .values()
        .filter(|column| {
            column.kind == ferrosa_schema::metadata::column::ColumnKind::Regular
                || column.kind == ferrosa_schema::metadata::column::ColumnKind::Static
        })
        .collect();
    columns.sort_by_key(|column| meta.storage_column_index(&column.name).unwrap_or(u16::MAX));
    columns
}

fn schema_merge_requires_hidden_key_resolution(
    op: &MergeOp,
    set_props: &[(String, Expr)],
    schema: &Schema,
) -> bool {
    let snap = schema.snapshot();
    let Some(meta) = snap
        .tables
        .get(&(op.table.keyspace.clone(), op.table.table.clone()))
    else {
        return false;
    };

    let mut property_names: std::collections::HashSet<String> = op
        .match_props
        .iter()
        .chain(op.create_props.iter())
        .map(|(name, _)| name.clone())
        .collect();
    property_names.extend(set_props.iter().map(|(name, _)| name.clone()));

    if op.table.graph_type == "edge" {
        if let Some(source_col) = meta.extensions.get("graph.source") {
            if let Some(source_type) = meta
                .columns
                .get(source_col)
                .map(|col| col.column_type.as_str())
            {
                if resolve_endpoint_property_expr(
                    op.src_match_props.as_deref(),
                    source_col,
                    source_type,
                )
                .is_some()
                {
                    property_names.insert(source_col.clone());
                }
            }
        }
        if let Some(target_col) = meta.extensions.get("graph.target") {
            if let Some(target_type) = meta
                .columns
                .get(target_col)
                .map(|col| col.column_type.as_str())
            {
                if resolve_endpoint_property_expr(
                    op.dst_match_props.as_deref(),
                    target_col,
                    target_type,
                )
                .is_some()
                {
                    property_names.insert(target_col.clone());
                }
            }
        }
    }

    let mut saw_present = false;
    let mut saw_missing = false;
    for name in meta
        .partition_key
        .iter()
        .chain(meta.clustering_key.iter().map(|(name, _)| name))
    {
        if property_names.contains(name) {
            saw_present = true;
        } else {
            saw_missing = true;
        }
    }

    saw_present && saw_missing
}

fn resolve_endpoint_property_expr(
    endpoint_props: Option<&[(String, Expr)]>,
    target_column: &str,
    target_column_type: &str,
) -> Option<Expr> {
    let props = endpoint_props?;

    if let Some((_, expr)) = props.iter().find(|(name, _)| name == target_column) {
        return Some(expr.clone());
    }

    let preferred_endpoint_ids: &[&str] = match target_column {
        "entity_a" | "entity_b" | "src_id" | "dst_id" => &["entity_id"],
        "source_fold_id" | "target_fold_id" | "fold_id" => &["fold_id"],
        "new_event_id" | "old_event_id" | "event_id" => &["event_id"],
        _ => &[],
    };
    for preferred in preferred_endpoint_ids {
        if let Some((_, expr)) = props.iter().find(|(name, expr)| {
            name == preferred && try_encode_expr_for_column_type(expr, target_column_type).is_ok()
        }) {
            return Some(expr.clone());
        }
    }

    if props.len() == 1 && try_encode_expr_for_column_type(&props[0].1, target_column_type).is_ok()
    {
        return Some(props[0].1.clone());
    }

    props
        .iter()
        .find(|(name, expr)| {
            name.ends_with("_id")
                && name.as_str() != "tenant_id"
                && name.as_str() != "session_id"
                && try_encode_expr_for_column_type(expr, target_column_type).is_ok()
        })
        .map(|(_, expr)| expr.clone())
}

fn encode_partition_components(components: &[Vec<u8>]) -> Vec<u8> {
    if components.len() == 1 {
        return components[0].clone();
    }

    let mut buf = Vec::new();
    for component in components {
        buf.extend_from_slice(&(component.len() as u16).to_be_bytes());
        buf.extend_from_slice(component);
        buf.push(0x00);
    }
    buf
}

/// The clustering bytes of the row whose clustering columns hold `components`.
/// A key that storage would read as the partition, or that does not fit its
/// length prefix, is refused naming the column (t_2f8f982c).
fn row_key(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    components: Vec<Vec<u8>>,
) -> Result<Vec<u8>> {
    let names = meta.clustering_key.iter().map(|(name, _)| name.as_str());
    ferrosa_row_bridge::RowKey::from_encoded(names, components)
        .map(ferrosa_row_bridge::RowKey::into_clustering)
        .map_err(|error| {
            GraphError::Validation(format!("{}.{}: {error}", meta.keyspace, meta.name))
        })
}

fn encode_clustering_components(components: &[Vec<u8>]) -> Vec<u8> {
    if components.len() == 1 {
        return components[0].clone();
    }

    let mut buf = Vec::new();
    for component in components {
        buf.extend_from_slice(&(component.len() as u16).to_be_bytes());
        buf.extend_from_slice(component);
    }
    buf
}

fn encode_property_value(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    property: &str,
    expr: &Expr,
) -> Result<Vec<u8>> {
    match meta.columns.get(property) {
        Some(column) => encode_expr_for_column_type(expr, &column.column_type),
        None => expr_to_bytes(expr),
    }
}

fn try_encode_expr_for_column_type(
    expr: &Expr,
    column_type: &str,
) -> std::result::Result<Vec<u8>, GraphError> {
    encode_expr_for_column_type(expr, column_type)
}

fn encode_expr_for_column_type(expr: &Expr, column_type: &str) -> Result<Vec<u8>> {
    let lower = column_type.to_ascii_lowercase();
    match expr {
        Expr::Literal(Literal::String(s)) if lower == "uuid" || lower.ends_with("uuidtype") => {
            let uuid = uuid::Uuid::parse_str(s).map_err(|e| {
                GraphError::Validation(format!("invalid UUID literal '{s}' for {column_type}: {e}"))
            })?;
            Ok(uuid.as_bytes().to_vec())
        }
        Expr::Literal(Literal::String(s))
            if lower == "text"
                || lower == "varchar"
                || lower.ends_with("utf8type")
                || lower.ends_with("asciitype") =>
        {
            Ok(s.as_bytes().to_vec())
        }
        Expr::Literal(Literal::String(s))
            if lower == "timestamp" || lower.ends_with("timestamptype") =>
        {
            let ms = match ferrosa_common::temporal::parse::rfc3339(s) {
                Ok(instant) => instant.timestamp_millis(),
                Err(e) => {
                    let reason = e.message();
                    return Err(GraphError::Validation(format!(
                        "invalid timestamp literal '{s}': {reason}"
                    )));
                }
            };
            Ok(ms.to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Integer(i))
            if lower == "timestamp" || lower.ends_with("timestamptype") =>
        {
            Ok(i.to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Float(f)) if lower == "double" || lower.ends_with("doubletype") => {
            Ok(f.to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Integer(i))
            if lower == "double" || lower.ends_with("doubletype") =>
        {
            Ok((*i as f64).to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Float(f)) if lower == "float" || lower.ends_with("floattype") => {
            Ok((*f as f32).to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Integer(i)) if lower == "float" || lower.ends_with("floattype") => {
            Ok((*i as f32).to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Integer(i)) if lower == "int" || lower.ends_with("int32type") => {
            let value = i32::try_from(*i).map_err(|_| {
                GraphError::Validation(format!("integer literal {i} does not fit in int"))
            })?;
            Ok(value.to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Integer(i))
            if lower == "bigint" || lower == "long" || lower.ends_with("longtype") =>
        {
            Ok(i.to_be_bytes().to_vec())
        }
        Expr::Literal(Literal::Bool(b)) if lower == "boolean" || lower.ends_with("booleantype") => {
            Ok(vec![u8::from(*b)])
        }
        _ => expr_to_bytes(expr),
    }
}

/// Where one matched row's write goes: its physical key, clustering and table,
/// decoded from the variable's projected binding. `None` when the row binds
/// nothing writable for this variable (no `_id`).
struct MatchedTarget<'v> {
    table_name: &'v str,
    table_id: TableId,
    key: DecoratedKey,
    clustering: Vec<u8>,
}

/// Decode the storage target of `col_name` in a matched row. A vertex binding
/// is a JSON object with `_id` (or a bare hex string from older projections);
/// an edge binding also carries its physical `__ferrosa_key` /
/// `__ferrosa_clustering`.
fn matched_target<'v>(
    keyspace: &str,
    schema: Option<&Schema>,
    variable_tables: &'v HashMap<String, String>,
    col_name: &'v str,
    value: Option<&serde_json::Value>,
) -> Result<Option<MatchedTarget<'v>>> {
    let hex_id = match value {
        Some(serde_json::Value::String(s)) => s.as_str(),
        Some(serde_json::Value::Object(_)) => match object_str(value, "_id") {
            Some(id) => id,
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    let table_name = match variable_tables.get(col_name) {
        Some(table) => table.as_str(),
        None => col_name,
    };
    let is_edge_table = is_edge_table(schema, keyspace, table_name);
    let key_hex = match object_str(value, "__ferrosa_key") {
        Some(physical) if is_edge_table => physical,
        _ => hex_id,
    };
    let key_bytes = decode_storage_hex(key_hex, "key")?;
    let clustering = match object_str(value, "__ferrosa_clustering") {
        Some(physical) if is_edge_table => decode_storage_hex(physical, "clustering")?,
        _ => Vec::new(),
    };
    Ok(Some(MatchedTarget {
        table_name,
        table_id: TableId::new(keyspace, table_name),
        key: DecoratedKey::new(PartitionKey::new(key_bytes)),
        clustering,
    }))
}

/// A string field of a JSON object binding; `None` for any other shape.
fn object_str<'a>(value: Option<&'a serde_json::Value>, field: &str) -> Option<&'a str> {
    let Some(serde_json::Value::Object(map)) = value else {
        return None;
    };
    match map.get(field) {
        Some(serde_json::Value::String(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Whether `table_name` is a graph edge table (`graph.type = 'edge'`).
fn is_edge_table(schema: Option<&Schema>, keyspace: &str, table_name: &str) -> bool {
    let Some(meta) = table_metadata_for(schema, keyspace, table_name) else {
        return false;
    };
    matches!(meta.extensions.get("graph.type"), Some(graph_type) if graph_type == "edge")
}

/// `hex::FromHexError`'s message, word for word as its `Display` writes it.
/// Spelled out here so the decode paths extract to Lean without `hex`'s
/// formatting instance, which the Lean backend cannot synthesize.
fn hex_error_text(e: &hex::FromHexError) -> String {
    match e {
        hex::FromHexError::InvalidHexCharacter { c, index } => {
            format!("Invalid character {c:?} at position {index}")
        }
        hex::FromHexError::OddLength => "Odd number of digits".to_string(),
        hex::FromHexError::InvalidStringLength => "Invalid string length".to_string(),
    }
}

/// Decode a hex storage key or clustering from a binding, failing loud on bad hex.
fn decode_storage_hex(hex_text: &str, what: &str) -> Result<Vec<u8>> {
    match hex::decode(hex_text) {
        Ok(bytes) => Ok(bytes),
        Err(e) => Err(GraphError::Internal(format!(
            "invalid hex storage {what}: {}",
            hex_error_text(&e)
        ))),
    }
}

/// Read the inner expand's WHOLE match set into a spill-backed run before the
/// caller writes anything, and hand it back for replay.
///
/// This is the read-then-write separation SET / REMOVE / DELETE rely on: a
/// write made while the match is still being pulled could change the rows the
/// same statement is still reading (the Halloween problem — an index-anchored
/// `SET n.x = n.x + 1` re-matching the row it just moved). The run spills past
/// `spill_threshold_bytes`, so a large match set costs disk, not memory.
async fn spill_match_set<'a>(
    expand: PhysicalPlan,
    ctx: ExpandCtx<'a>,
    label: &str,
) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
    let (columns, matched, stats) = Box::pin(execute_streaming(
        expand,
        ctx.write_path,
        ctx.keyspace,
        ctx.config,
        ctx.virtual_tables,
        ctx.schema,
    ))
    .await?;
    let run = crate::executor::spill::spill_run(&columns, matched, ctx.config, label).await?;
    Ok((columns, run, stats))
}

/// The per-statement inputs of a SET, shared by every matched row.
struct SetStatement<'a> {
    write_path: &'a dyn GraphWrite,
    keyspace: &'a str,
    assignments: &'a [(String, String, Expr)],
    variable_tables: &'a HashMap<String, String>,
    return_clause: Option<&'a ReturnClause>,
    schema: Option<&'a Schema>,
    timestamp: i64,
    strategy: ReplicationStrategy,
}

/// What one matched row contributed: how many property rows it wrote, and —
/// with a trailing RETURN — its projected post-SET row and the bindings it was
/// projected from (for ORDER BY keys that are not projected).
struct SetRowOutcome {
    written: usize,
    returned: Option<(Vec<serde_json::Value>, HashMap<String, serde_json::Value>)>,
}

/// Cells and the columns they are numbered by, from one look at the schema.
struct PlannedCells {
    cells: Vec<(u16, CellValue)>,
    columns: Arc<ColumnLayout>,
}

impl PlannedCells {
    /// `None` when there is nothing to write.
    fn new(
        cells: Vec<(u16, CellValue)>,
        meta: &ferrosa_schema::metadata::table::TableMetadata,
    ) -> Result<Option<Self>> {
        if cells.is_empty() {
            return Ok(None);
        }
        let columns = ColumnLayout::for_table(meta)?;
        Ok(Some(Self { cells, columns }))
    }
}

/// Encode one variable's evaluated assignments as live cells.
fn set_cells(
    statement: &SetStatement<'_>,
    col_name: &str,
    table_name: &str,
    row_assignments: &[(&str, serde_json::Value)],
) -> Result<Option<PlannedCells>> {
    let keyspace = statement.keyspace;
    let meta = required_table_metadata(statement.schema, keyspace, table_name)?;
    let mut cells = Vec::with_capacity(row_assignments.len());
    for (prop, value) in row_assignments {
        let Some(column_idx) = meta.storage_column_index(prop) else {
            if matches!(
                column_kind(&meta, prop),
                Some(
                    ferrosa_schema::metadata::column::ColumnKind::PartitionKey
                        | ferrosa_schema::metadata::column::ColumnKind::Clustering
                )
            ) {
                continue;
            }
            return Err(GraphError::Validation(format!(
                "execute_set: SET references unknown property '{}' on table '{}.{}'",
                prop, keyspace, table_name
            )));
        };
        let Some(value_expr) = json_value_to_expr(value) else {
            return Err(GraphError::Validation(format!(
                "execute_set: SET {col_name}.{prop} evaluated to {value}, which is \
                 not a scalar property value"
            )));
        };
        let bytes = encode_property_value(&meta, prop, &value_expr)?;
        cells.push((column_idx, CellValue::live(bytes, statement.timestamp)));
    }
    PlannedCells::new(cells, &meta)
}

/// Apply the SET to one row of the (already fully read) match set.
async fn set_matched_row(
    statement: &SetStatement<'_>,
    columns: &[String],
    row_values: Vec<serde_json::Value>,
) -> Result<SetRowOutcome> {
    // The matched row, by column name: every assignment RHS and the trailing
    // RETURN evaluate against this.
    let bindings: HashMap<String, serde_json::Value> = columns
        .iter()
        .zip(row_values.iter())
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();

    // Evaluate each assignment once, against the row as the MATCH selected
    // it, and only for variables this row actually binds. Evaluating the
    // whole list before writing any cell is what makes `SET n.a = 1,
    // n.b = n.a` read the old `n.a`.
    let mut assigned_values: HashMap<&str, Vec<(&str, serde_json::Value)>> = HashMap::new();
    for (var, property, value_expr) in statement.assignments {
        if !columns.iter().any(|name| name == var) {
            continue;
        }
        let value = eval::eval_expr(value_expr, &bindings)
            .map_err(|e| GraphError::Validation(format!("SET {var}.{property}: {e}")))?;
        assigned_values
            .entry(var.as_str())
            .or_default()
            .push((property.as_str(), value));
    }

    // The row's post-SET bindings, for the trailing RETURN. Only variables
    // whose cells were actually written are patched; a SET that resolved no
    // cell leaves the row exactly as the MATCH projected it.
    let mut post_set: HashMap<String, serde_json::Value> = HashMap::new();
    let mut written = 0;

    for (col_idx, col_name) in columns.iter().enumerate() {
        let Some(row_assignments) = assigned_values.get(col_name.as_str()) else {
            continue;
        };
        let Some(target) = matched_target(
            statement.keyspace,
            statement.schema,
            statement.variable_tables,
            col_name,
            row_values.get(col_idx),
        )?
        else {
            continue;
        };
        let Some(PlannedCells { cells, columns }) =
            set_cells(statement, col_name, target.table_name, row_assignments)?
        else {
            continue;
        };

        let update_row = Row {
            clustering: target.clustering,
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        };

        // Integration-test scheduling only: suspend after evaluating the
        // dependent read, without replacing any storage operation.
        #[cfg(debug_assertions)]
        crate::engine::before_property_write_for_test().await;

        statement
            .write_path
            .write(
                &target.table_id,
                &target.key,
                PlannedRow::new(Arc::new(update_row), columns),
                statement.timestamp,
                graph_write_consistency(),
                &statement.strategy,
            )
            .await?;
        written += 1;

        // Mirror the write into the row's bindings so the trailing RETURN
        // reports the value the statement just wrote.
        let mut patched = row_values
            .get(col_idx)
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        if let serde_json::Value::Object(map) = &mut patched {
            for (prop, value) in row_assignments {
                map.insert((*prop).to_string(), value.clone());
            }
        }
        post_set.insert(col_name.clone(), patched);
    }

    let returned = match statement.return_clause {
        Some(return_clause) => {
            let mut row_bindings = bindings;
            row_bindings.extend(post_set);
            let row = eval_return_items(&return_clause.items, &row_bindings)?;
            Some((row, row_bindings))
        }
        None => None,
    };
    Ok(SetRowOutcome { written, returned })
}

/// Execute a SET plan: read the inner expand's whole match set, apply the
/// assignments, and — when the statement carries a trailing RETURN — project
/// the selected rows with the assignments applied.
///
/// Assignment right-hand sides are **evaluated against the matched row**, so
/// `SET n.age = n.age + 1` reads the row it is updating (a raw, unevaluated
/// expression cannot be encoded as a cell). Every RHS in the list is evaluated
/// against the row *as the MATCH selected it*, before any property of that row is
/// written: `SET n.a = 1, n.b = n.a` reads the old `n.a`, matching openCypher.
///
/// # Read, then write
///
/// The match set is read COMPLETELY, into a spill-backed run, before the first
/// property is written (see [`spill_match_set`]), and the writes replay that
/// run. Neither the match set nor the RETURN rows are held in a `Vec`: both
/// spill past `spill_threshold_bytes`.
///
/// The optional trailing RETURN sees the **post-SET** state (`... SET n.age = 31
/// RETURN n.age` yields 31) and produces one row per matched row, so a SET that
/// matches nothing returns nothing. DISTINCT / ORDER BY / LIMIT are applied over
/// the projected rows, on the merged spill stream. Without a trailing RETURN the
/// statement keeps its `updated N vertices` status row.
#[allow(clippy::too_many_arguments)]
async fn execute_set(
    write_path: &dyn GraphWrite,
    expand: PhysicalPlan,
    keyspace: &str,
    assignments: &[(String, String, Expr)],
    variable_tables: &HashMap<String, String>,
    return_clause: Option<&ReturnClause>,
    config: &GraphEngineConfig,
    virtual_tables: Option<&VirtualTableRegistry>,
    start: Instant,
    schema: Option<&Schema>,
) -> StreamingPlanResult<'static> {
    use crate::executor::spill::{OrderSemantics, RowAcc};
    use futures::TryStreamExt as _;

    let ctx = ExpandCtx {
        write_path,
        keyspace,
        config,
        virtual_tables,
        schema,
        start,
    };
    let (columns, matched, expand_stats) = spill_match_set(expand, ctx, "graph_set_match").await?;
    let mut stats = QueryStats {
        vertices_read: expand_stats.vertices_read,
        edges_read: expand_stats.edges_read,
        ..Default::default()
    };

    let statement = SetStatement {
        write_path,
        keyspace,
        assignments,
        variable_tables,
        return_clause,
        schema,
        timestamp: now_micros(),
        strategy: graph_replication_strategy(schema, keyspace)?,
    };
    // `sort_rows` semantics (projected columns), as the in-memory tail used.
    let returned = return_clause
        .map(|rc| {
            RowAcc::new(
                &build_columns(rc),
                rc,
                config,
                "graph_set_return",
                OrderSemantics::ProjectedColumns,
            )
        })
        .transpose()?;

    // Replay the run: one write per matched row, its RETURN row (if any)
    // straight into the spill-backed result accumulator.
    let (returned, written) = matched
        .try_fold((returned, 0usize), |(mut returned, written), row_values| {
            let (statement, columns) = (&statement, &columns);
            async move {
                let outcome = set_matched_row(statement, columns, row_values).await?;
                if let (Some(acc), Some((row, bindings))) = (returned.as_mut(), outcome.returned) {
                    acc.push(row, &bindings)?;
                }
                Ok((returned, written + outcome.written))
            }
        })
        .await?;
    stats.vertices_written = written;
    stats.execution_ms = start.elapsed().as_millis() as u64;

    if let (Some(return_clause), Some(returned)) = (return_clause, returned) {
        return Ok((
            build_columns(return_clause),
            returned.into_stream(return_clause)?,
            stats,
        ));
    }

    Ok(produced(GraphResult {
        columns: vec!["status".to_string()],
        rows: vec![vec![serde_json::Value::String(format!(
            "updated {} vertices",
            stats.vertices_written
        ))]],
        stats,
    }))
}

/// Keep mutation RETURN rows in the same spill pipeline as SET.
fn mutation_returns(
    clause: Option<&ReturnClause>,
    config: &GraphEngineConfig,
    label: &str,
) -> Result<Option<crate::executor::spill::RowAcc>> {
    use crate::executor::spill::{OrderSemantics, RowAcc};
    clause
        .map(|rc| {
            RowAcc::new(
                &build_columns(rc),
                rc,
                config,
                label,
                OrderSemantics::Bindings,
            )
        })
        .transpose()
}

/// Evaluate against post-mutation bindings, retaining them only for sort keys.
fn project_mutation(
    sink: &mut crate::executor::spill::RowAcc,
    clause: &ReturnClause,
    bindings: &HashMap<String, serde_json::Value>,
) -> Result<()> {
    sink.push(eval_return_items(&clause.items, bindings)?, bindings)
}

/// Encode one variable's `REMOVE n.prop` items as cell tombstones.
fn remove_cells(
    keyspace: &str,
    schema: Option<&Schema>,
    table_name: &str,
    props: &[&str],
    timestamp: i64,
    local_deletion_time: i32,
) -> Result<Option<PlannedCells>> {
    let meta = required_table_metadata(schema, keyspace, table_name)?;
    let mut cells = Vec::with_capacity(props.len());
    for prop in props {
        let Some(column_idx) = meta.storage_column_index(prop) else {
            if matches!(
                column_kind(&meta, prop),
                Some(
                    ferrosa_schema::metadata::column::ColumnKind::PartitionKey
                        | ferrosa_schema::metadata::column::ColumnKind::Clustering
                )
            ) {
                return Err(GraphError::Validation(format!(
                    "execute_remove: REMOVE cannot unset key column '{}' on table '{}.{}'",
                    prop, keyspace, table_name
                )));
            }
            return Err(GraphError::Validation(format!(
                "execute_remove: REMOVE references unknown property '{}' on table '{}.{}'",
                prop, keyspace, table_name
            )));
        };
        cells.push((
            column_idx,
            CellValue::tombstone(timestamp, local_deletion_time),
        ));
    }
    PlannedCells::new(cells, &meta)
}

/// Execute a REMOVE plan: read the inner expand's whole match set, then for
/// each `REMOVE n.prop` write a cell-level tombstone so the property is unset
/// and invisible to subsequent reads (URS-QEC-D06 / T-QEC-D07).
///
/// Mirrors `execute_set`, including its read-then-write separation over a
/// spilled match set, but instead of writing a live cell it writes a
/// `CellValue::tombstone` at the property's column. `REMOVE n:Label` has no
/// representation in this label-as-table storage model, so it fails loud rather
/// than silently no-op (URS-QEC-X01).
#[allow(clippy::too_many_arguments)]
async fn execute_remove(
    projection: Option<&ReturnClause>,
    write_path: &dyn GraphWrite,
    expand: PhysicalPlan,
    keyspace: &str,
    items: &[RemoveItem],
    variable_tables: &HashMap<String, String>,
    config: &GraphEngineConfig,
    virtual_tables: Option<&VirtualTableRegistry>,
    start: Instant,
    schema: Option<&Schema>,
) -> StreamingPlanResult<'static> {
    // Fail loud on label removal: there is no storage representation for
    // dropping a label (label == table membership), so never fake success.
    for item in items {
        if let RemoveItem::Label { label, .. } = item {
            return Err(GraphError::Validation(format!(
                "execute_remove: REMOVE n:{label} (label removal) is not supported \
                 in the label-as-table storage model"
            )));
        }
    }

    let ctx = ExpandCtx {
        write_path,
        keyspace,
        config,
        virtual_tables,
        schema,
        start,
    };
    let (columns, mut matched, expand_stats) =
        spill_match_set(expand, ctx, "graph_remove_match").await?;
    let mut stats = QueryStats {
        vertices_read: expand_stats.vertices_read,
        edges_read: expand_stats.edges_read,
        ..Default::default()
    };

    let timestamp = now_micros();
    let local_deletion_time = timestamp.div_euclid(1_000_000).clamp(0, i32::MAX as i64) as i32;
    let strategy = graph_replication_strategy(schema, keyspace)?;

    let mut returned = mutation_returns(projection, config, "graph_remove_return")?;
    while let Some(row_values) = matched.next().await {
        let row_values = row_values?;
        for (col_idx, col_name) in columns.iter().enumerate() {
            let matching_props: Vec<&str> = items
                .iter()
                .filter_map(|item| match item {
                    RemoveItem::Property { var, property } if var == col_name => {
                        Some(property.as_str())
                    }
                    _ => None,
                })
                .collect();
            if matching_props.is_empty() {
                continue;
            }
            let Some(target) = matched_target(
                keyspace,
                schema,
                variable_tables,
                col_name,
                row_values.get(col_idx),
            )?
            else {
                continue;
            };
            let Some(PlannedCells { cells, columns }) = remove_cells(
                keyspace,
                schema,
                target.table_name,
                &matching_props,
                timestamp,
                local_deletion_time,
            )?
            else {
                continue;
            };

            let update_row = Row {
                clustering: target.clustering,
                cells,
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::NONE,
            };

            write_path
                .write(
                    &target.table_id,
                    &target.key,
                    PlannedRow::new(Arc::new(update_row), columns),
                    timestamp,
                    graph_write_consistency(),
                    &strategy,
                )
                .await?;
            stats.vertices_written += 1;
        }
        if let (Some(rc), Some(acc)) = (projection, returned.as_mut()) {
            let mut bindings: HashMap<_, _> = columns.iter().cloned().zip(row_values).collect();
            for item in items {
                if let RemoveItem::Property { var, property } = item {
                    if let Some(serde_json::Value::Object(map)) = bindings.get_mut(var) {
                        map.remove(property);
                    }
                }
            }
            project_mutation(acc, rc, &bindings)?;
        }
    }
    stats.execution_ms = start.elapsed().as_millis() as u64;
    if let (Some(rc), Some(acc)) = (projection, returned) {
        return Ok((build_columns(rc), acc.into_stream(rc)?, stats));
    }
    Ok(produced(GraphResult {
        columns: vec!["status".to_string()],
        rows: vec![vec![serde_json::Value::String(format!(
            "removed properties on {} vertices",
            stats.vertices_written
        ))]],
        stats,
    }))
}

/// Build a pure-tombstone [`Mutation`] for one row in `keyspace.table`.
/// `clustering = None` deletes the whole partition; `Some` deletes one row.
/// Mirrors `StorageEngine`'s `BatchOp::Tombstone` lowering so the
/// DETACH-DELETE cascade and the engine batch path agree on representation.
fn tombstone_mutation(
    keyspace: &str,
    table: &str,
    key: &DecoratedKey,
    clustering: Option<Vec<u8>>,
    timestamp: i64,
) -> Mutation {
    let local_deletion_time = timestamp.div_euclid(1_000_000).clamp(0, u32::MAX as i64) as u32;
    let row = Row {
        clustering: clustering.unwrap_or_default(),
        cells: vec![],
        deletion: DeletionTime::new(timestamp, local_deletion_time),
        primary_key_liveness: LivenessInfo::NONE,
    };
    Mutation::new(
        keyspace.to_string(),
        table.to_string(),
        key.clone(),
        vec![Arc::new(row)],
        timestamp,
    )
    .planned_under(&ColumnLayout::of_no_columns())
}

struct VertexDeleteTarget<'a> {
    table: &'a TableId,
    meta: &'a ferrosa_schema::metadata::table::TableMetadata,
    key: &'a DecoratedKey,
    clustering: &'a [u8],
    logical_key: &'a DecoratedKey,
}

/// Match the declared endpoint and its relationship scope back to one exact
/// physical vertex. An equal UUID in another tenant is not this vertex.
async fn edge_is_incident(
    write_path: &dyn GraphWrite,
    schema: &Schema,
    target: &VertexDeleteTarget<'_>,
    edge: &ferrosa_schema::metadata::table::TableMetadata,
    partition: &ferrosa_sstable::types::Partition,
    row: &Row,
) -> Result<bool> {
    for (endpoint, endpoint_label) in [
        ("graph.source", "graph.source_label"),
        ("graph.target", "graph.target_label"),
    ] {
        if edge.extensions.get(endpoint_label) != target.meta.extensions.get("graph.label") {
            continue;
        }
        let Some(column) = edge.extensions.get(endpoint) else {
            continue;
        };
        let Some(id) =
            extract_column_bytes_from_row(edge, partition.key.key.as_bytes(), row, column)
        else {
            continue;
        };
        if id.as_ref() != target.logical_key.key.as_bytes() {
            continue;
        }
        let bindings = HashMap::from([("_edge".to_string(), row_to_json(edge, partition, row))]);
        if let Some(found) = find_vertex_match(
            write_path,
            target.table,
            target.meta,
            &bindings,
            id.as_ref(),
            &[],
            "_vertex",
            Some(schema),
        )
        .await?
        {
            if found.key == *target.key && found.clustering == target.clustering {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn graph_edge_tables(
    schema: &Schema,
    keyspace: &str,
) -> Vec<ferrosa_schema::metadata::table::TableMetadata> {
    schema
        .snapshot()
        .tables
        .values()
        .filter(|table| {
            table.keyspace == keyspace
                && table
                    .extensions
                    .get("graph.type")
                    .is_some_and(|kind| kind == "edge")
        })
        .cloned()
        .collect()
}

/// Resolve an exact physical vertex row before using its logical endpoint.
async fn read_vertex_endpoint(
    write_path: &dyn GraphWrite,
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    table: &TableId,
    key: &DecoratedKey,
    clustering: &[u8],
) -> Result<Option<DecoratedKey>> {
    let Some(partition) = write_path.read(table, key).await? else {
        return Ok(None);
    };
    let Some(row) = partition
        .rows
        .iter()
        .find(|row| row.clustering == clustering && !crate::adjacency::schema::row_is_deleted(row))
    else {
        return Ok(None);
    };
    graph_vertex_lookup_key(meta, &partition, row, &[]).map(Some)
}

/// Adjacency is a fast candidate index, never proof that another tenant's row
/// belongs to this vertex. Point-check only layouts recoverable from endpoints.
async fn indexed_incident_edge_exists(
    write_path: &dyn GraphWrite,
    schema: &Schema,
    target: &VertexDeleteTarget<'_>,
) -> Result<bool> {
    let adjacency_keyspace = adjacency_keyspace_name(&target.table.keyspace);
    let adjacency = TableId::new(&adjacency_keyspace, "adjacency");
    let Some(partition) = write_path.read(&adjacency, target.logical_key).await? else {
        return Ok(false);
    };
    for row in &partition.rows {
        if crate::adjacency::schema::row_is_deleted(row) {
            continue;
        }
        let Some(neighbor) = extract_neighbor_id(&row.clustering, None) else {
            continue;
        };
        let (edge_table, meta) = resolve_edge_from_adjacency_row(Some(schema), row)?;
        let (Some(source), Some(destination)) = (
            meta.extensions.get("graph.source"),
            meta.extensions.get("graph.target"),
        ) else {
            continue;
        };
        let (src, dst) = match row.clustering.get(2) {
            Some(&DIRECTION_OUT) => (target.logical_key.key.as_bytes(), neighbor.as_slice()),
            Some(&DIRECTION_IN) => (neighbor.as_slice(), target.logical_key.key.as_bytes()),
            _ => continue,
        };
        let direct = HashMap::from([
            (source.clone(), src.to_vec()),
            (destination.clone(), dst.to_vec()),
        ]);
        let Some((key, clustering)) =
            build_direct_lookup_shape(&meta, &HashMap::new(), &[], &direct)?
        else {
            continue;
        };
        let table = TableId::new(&edge_table.keyspace, &edge_table.table);
        let strategy = graph_replication_strategy(Some(schema), &table.keyspace)?;
        let Some(partition) = write_path
            .pk_read(&table, &key, ConsistencyLevel::One, &strategy)
            .await?
        else {
            continue;
        };
        for row in &partition.rows {
            if row.clustering == clustering
                && !crate::adjacency::schema::row_is_deleted(row)
                && edge_is_incident(write_path, schema, target, &meta, &partition, row).await?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Read-only refusal check. Missing legacy index entries fall back to a stream
/// of declared physical edge rows, stopping at the first owned live endpoint.
async fn scoped_vertex_has_incident_edges(
    write_path: &dyn GraphWrite,
    schema: &Schema,
    target: &VertexDeleteTarget<'_>,
) -> Result<bool> {
    let edges = graph_edge_tables(schema, &target.table.keyspace);
    if edges.is_empty() {
        return Ok(false);
    }
    if indexed_incident_edge_exists(write_path, schema, target).await? {
        return Ok(true);
    }
    for edge in edges {
        let table = TableId::new(&edge.keyspace, &edge.name);
        let mut partitions = write_path.range_read_stream_all(&table, 0).await?;
        while let Some(partition) = partitions.next().await {
            let partition = partition?;
            if is_partition_dead(&partition) {
                continue;
            }
            for row in &partition.rows {
                if !crate::adjacency::schema::row_is_deleted(row)
                    && edge_is_incident(write_path, schema, target, &edge, &partition, row).await?
                {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// DETACH DELETE one vertex in one atomic batch: the single-vertex form of
/// [`detach_delete::DetachBatch`], kept for the executor's unit tests. Neither
/// legacy edges nor a clustered vertex may be reconstructed from a logical
/// UUID alone.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
async fn delete_with_adjacency(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    vertex_key: &DecoratedKey,
    vertex_clustering: &[u8],
    vertex_table: &TableId,
    timestamp: i64,
    strategy: &ReplicationStrategy,
    schema: Option<&Schema>,
    config: &GraphEngineConfig,
) -> Result<usize> {
    let schema = schema.ok_or_else(|| {
        GraphError::Validation("DETACH DELETE requires vertex and edge schema metadata".into())
    })?;
    let Some(target) = detach_delete::detach_target(
        write_path,
        schema,
        vertex_table,
        vertex_key.clone(),
        vertex_clustering.to_vec(),
    )
    .await?
    else {
        return Ok(0);
    };
    let mut batch =
        detach_delete::DetachBatch::new(write_path, schema, keyspace, timestamp, config)?;
    batch.add(target).await?;
    batch.commit(strategy).await
}

/// Probe the adjacency index for any **live** incident edge of `vertex_key`
/// (URS-QEC-D02). Returns `true` if the vertex still has at least one surviving
/// relationship in either direction. Read-only: performs no writes, so a plain
/// `DELETE n` can fail loud before tombstoning anything.
async fn vertex_has_incident_edges(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    vertex_key: &DecoratedKey,
) -> Result<bool> {
    let adj_ks = adjacency_keyspace_name(keyspace);
    let adj_table = TableId::new(&adj_ks, "adjacency");
    let Some(partition) = write_path.read(&adj_table, vertex_key).await? else {
        return Ok(false);
    };
    let has_live = partition.rows.iter().any(|row| {
        row.deletion.is_live()
            && row.clustering.len() >= 3
            && extract_neighbor_id(&row.clustering, None).is_some()
    });
    Ok(has_live)
}

/// Validate the plain-`DELETE n` constraint (URS-QEC-D02) for every matched
/// non-edge vertex BEFORE any tombstone is written: if any target node still
/// has surviving relationships, return a Neo4j-style constraint error so the
/// whole `DELETE` deletes nothing. Read-only.
async fn check_plain_delete_constraint(
    write_path: &dyn GraphWrite,
    columns: &[String],
    row_values: &[serde_json::Value],
    keyspace: &str,
    variables: &[String],
    schema: Option<&Schema>,
    variable_tables: &HashMap<String, String>,
) -> Result<()> {
    {
        for (col_idx, col_name) in columns.iter().enumerate() {
            if !variables.iter().any(|v| v == col_name) {
                continue;
            }
            let hex_id = match row_values.get(col_idx) {
                Some(serde_json::Value::String(s)) => Some(s.clone()),
                Some(serde_json::Value::Object(map)) => {
                    map.get("_id").and_then(|v| v.as_str()).map(String::from)
                }
                _ => None,
            };
            let Some(hex_id) = hex_id else { continue };
            let table_name = variable_tables
                .get(col_name)
                .map(String::as_str)
                .unwrap_or(col_name);
            // Edge tables have no adjacency partition keyed by the edge row;
            // the constraint only governs vertices.
            let table_meta = table_metadata_for(schema, keyspace, table_name);
            let is_edge_table = table_meta.as_ref().is_some_and(|meta| {
                meta.extensions
                    .get("graph.type")
                    .is_some_and(|kind| kind == "edge")
            });
            if is_edge_table {
                continue;
            }
            let key_bytes = hex::decode(&hex_id)
                .map_err(|e| GraphError::Internal(format!("invalid hex storage key: {e}")))?;
            let key = DecoratedKey::new(PartitionKey::new(key_bytes));
            let incident = if let (Some(schema), Some(meta)) = (schema, table_meta.as_ref()) {
                let table = TableId::new(keyspace, table_name);
                let clustering = row_values
                    .get(col_idx)
                    .and_then(|value| value.as_object())
                    .and_then(|map| map.get("__ferrosa_clustering"))
                    .and_then(|value| value.as_str())
                    .map(hex::decode)
                    .transpose()
                    .map_err(|error| {
                        GraphError::Validation(format!(
                            "invalid physical vertex clustering: {error}"
                        ))
                    })?;
                let clustering = match clustering {
                    Some(value) => value,
                    None if meta.clustering_key.is_empty() => Vec::new(),
                    None => {
                        return Err(GraphError::Validation(
                            "clustered vertex binding is missing its physical row key".into(),
                        ))
                    }
                };
                if let Some(logical_key) =
                    read_vertex_endpoint(write_path, meta, &table, &key, &clustering).await?
                {
                    let target = VertexDeleteTarget {
                        table: &table,
                        meta,
                        key: &key,
                        clustering: &clustering,
                        logical_key: &logical_key,
                    };
                    scoped_vertex_has_incident_edges(write_path, schema, &target).await?
                } else {
                    false
                }
            } else {
                vertex_has_incident_edges(write_path, keyspace, &key).await?
            };
            if incident {
                return Err(GraphError::ConstraintViolation(format!(
                    "Cannot delete node {hex_id}, because it still has relationships. \
                     To delete this node, you must first delete its relationships, \
                     or use DETACH DELETE."
                )));
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn execute_delete(
    projection: Option<&ReturnClause>,
    write_path: &dyn GraphWrite,
    expand: PhysicalPlan,
    keyspace: &str,
    variables: &[String],
    detach: bool,
    config: &GraphEngineConfig,
    virtual_tables: Option<&VirtualTableRegistry>,
    start: Instant,
    schema: Option<&Schema>,
    variable_tables: &HashMap<String, String>,
) -> Result<GraphResult> {
    use futures::{StreamExt as _, TryStreamExt as _};

    let (columns, matched, expand_stats) = Box::pin(execute_streaming(
        expand,
        write_path,
        keyspace,
        config,
        virtual_tables,
        schema,
    ))
    .await?;
    let mut stats = QueryStats {
        vertices_read: expand_stats.vertices_read,
        edges_read: expand_stats.edges_read,
        ..QueryStats::default()
    };

    let timestamp = now_micros();
    let local_deletion_time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as u32;
    let strategy = graph_replication_strategy(schema, keyspace)?;

    // URS-QEC-D02: for a plain `DELETE n` (no DETACH), validate the
    // no-surviving-relationships constraint across ALL matched vertices BEFORE
    // writing any tombstone, so a failure deletes NOTHING even when several
    // vertices match. Probing is read-only.
    //
    // The whole match set is read — and, for a plain DELETE, every row checked
    // — before the first tombstone: the check runs as the drain pulls each row,
    // and the drain completes before the write loop starts. The match set
    // SPILLS past `spill_threshold_bytes` instead of being held in a `Vec`.
    let checked: RowStream<'_> = if detach {
        matched
    } else {
        let columns = &columns;
        Box::pin(matched.and_then(move |row| async move {
            check_plain_delete_constraint(
                write_path,
                columns,
                &row,
                keyspace,
                variables,
                schema,
                variable_tables,
            )
            .await?;
            Ok(row)
        }))
    };
    let mut matched =
        crate::executor::spill::spill_run(&columns, checked, config, "graph_delete_match").await?;

    // Every DETACH DELETE vertex of the statement goes into ONE batch,
    // committed after the loop: all or nothing (t_94d9dc03).
    let mut detach_batch: Option<detach_delete::DetachBatch<'_>> = None;

    // For each matched vertex in the specified variables, write a tombstone.
    let mut count = 0_i64;
    let counted = if let Some(rc) = projection {
        let Some(Expr::Function { name, args }) = rc.items.first().map(|i| &i.expr) else {
            return Err(GraphError::Validation(
                "DELETE RETURN requires count(variable)".into(),
            ));
        };
        let [Expr::Var(v)] = args.as_slice() else {
            return Err(GraphError::Validation(
                "DELETE RETURN requires count(variable)".into(),
            ));
        };
        if rc.items.len() != 1
            || !name.eq_ignore_ascii_case("count")
            || (v != "*" && !variables.contains(v))
        {
            return Err(GraphError::Validation(
                "DELETE RETURN requires count of a deleted variable".into(),
            ));
        }
        columns.iter().position(|c| c == v)
    } else {
        None
    };
    while let Some(row_values) = matched.next().await {
        let row_values = row_values?;
        if counted.is_none_or(|idx| !row_values[idx].is_null()) {
            count += 1;
        }

        for (col_idx, col_name) in columns.iter().enumerate() {
            if !variables.iter().any(|v| v == col_name) {
                continue;
            }

            // Extract the hex-encoded vertex ID from the expand result.
            // The expand returns either:
            //   - a JSON object with an `_id` field (Expr::Var bindings), or
            //   - a plain hex string (legacy / property projection).
            let hex_id = match row_values.get(col_idx) {
                Some(serde_json::Value::String(s)) => Some(s.clone()),
                Some(serde_json::Value::Object(map)) => {
                    map.get("_id").and_then(|v| v.as_str()).map(String::from)
                }
                _ => None,
            };

            if let Some(hex_id) = hex_id {
                // Use the resolved table name (e.g. "Person") rather than
                // the Cypher variable name (e.g. "n") so the tombstone is
                // written to the same table that the vertex lives in.
                let table_name = variable_tables
                    .get(col_name)
                    .map(String::as_str)
                    .unwrap_or(col_name);
                let table_id = TableId::new(keyspace, table_name);
                let table_meta = table_metadata_for(schema, keyspace, table_name);
                let is_edge_table = table_meta.as_ref().is_some_and(|meta| {
                    meta.extensions
                        .get("graph.type")
                        .is_some_and(|graph_type| graph_type == "edge")
                });
                let key_hex = if is_edge_table {
                    row_values
                        .get(col_idx)
                        .and_then(|value| value.as_object())
                        .and_then(|map| map.get("__ferrosa_key"))
                        .and_then(|value| value.as_str())
                        .unwrap_or(hex_id.as_str())
                } else {
                    hex_id.as_str()
                };
                let key_bytes = hex::decode(key_hex)
                    .map_err(|e| GraphError::Internal(format!("invalid hex storage key: {e}")))?;
                let key = DecoratedKey::new(PartitionKey::new(key_bytes));
                let clustering = {
                    row_values
                        .get(col_idx)
                        .and_then(|value| value.as_object())
                        .and_then(|map| map.get("__ferrosa_clustering"))
                        .and_then(|value| value.as_str())
                        .map(hex::decode)
                        .transpose()
                        .map_err(|e| {
                            GraphError::Internal(format!("invalid hex storage clustering: {e}"))
                        })?
                        .unwrap_or_default()
                };
                // No clustering bytes on a clustered table is the partition, so
                // the tombstone below would delete every row of it. A vertex
                // reached through the adjacency index carries only its id.
                let clustered = table_meta
                    .as_ref()
                    .is_some_and(|meta| !meta.clustering_key.is_empty());
                if clustered && clustering.is_empty() {
                    return Err(GraphError::Validation(format!(
                        "DELETE of {col_name} in {keyspace}.{table_name}: the binding does not \
                         carry its row's clustering key, and deleting without it would delete \
                         the whole partition. MATCH the vertex by its label first"
                    )));
                }

                if detach && !is_edge_table {
                    // DETACH DELETE: every incident edge (both directions)
                    // and its adjacency entries go with the vertex, in the
                    // statement's one atomic batch (URS-QEC-D01/D03/D07).
                    let schema = schema.ok_or_else(|| {
                        GraphError::Validation(
                            "DETACH DELETE requires vertex and edge schema metadata".into(),
                        )
                    })?;
                    let target = detach_delete::detach_target(
                        write_path, schema, &table_id, key, clustering,
                    )
                    .await?;
                    if target.is_some() && detach_batch.is_none() {
                        detach_batch = Some(detach_delete::DetachBatch::new(
                            write_path, schema, keyspace, timestamp, config,
                        )?);
                    }
                    if let (Some(target), Some(batch)) = (target, detach_batch.as_mut()) {
                        batch.add(target).await?;
                    }
                    stats.vertices_deleted += 1;
                    continue;
                }

                // Plain `DELETE n` constraint (URS-QEC-D02) was already
                // validated for every matched vertex by the pre-pass above, so
                // by here the write is guaranteed safe.

                // Write a row-level tombstone.
                let tombstone_row = PlannedRow::without_cells(Row {
                    clustering,
                    cells: vec![],
                    deletion: DeletionTime::new(timestamp, local_deletion_time),
                    primary_key_liveness: LivenessInfo::NONE,
                });

                write_path
                    .write(
                        &table_id,
                        &key,
                        tombstone_row.clone(),
                        timestamp,
                        graph_write_consistency(),
                        &strategy,
                    )
                    .await?;
                if is_edge_table {
                    // The edge's OUT and IN adjacency entries go with it, as
                    // MERGE writes them explicitly; otherwise every hop over
                    // the adjacency index still finds the deleted edge.
                    let adjacency =
                        explicit_adjacency_for(schema, &table_id, &key, &tombstone_row, timestamp);
                    write_explicit_adjacency_entries(write_path, &table_id, adjacency, schema)
                        .await?;
                    restore_entries_shared_with_live_edges(
                        write_path,
                        &table_id,
                        &key,
                        &tombstone_row.row,
                        timestamp,
                        schema,
                    )
                    .await?;
                }
                stats.vertices_deleted += 1;
            }
        }
    }

    if let Some(batch) = detach_batch {
        stats.edges_deleted += batch.commit(&strategy).await?;
    }
    stats.execution_ms = start.elapsed().as_millis() as u64;

    if let Some(rc) = projection {
        return Ok(GraphResult {
            columns: build_columns(rc),
            rows: vec![vec![serde_json::json!(count)]],
            stats,
        });
    }
    Ok(GraphResult {
        columns: vec!["status".to_string()],
        rows: vec![vec![serde_json::Value::String(format!(
            "deleted {} vertices",
            stats.vertices_deleted
        ))]],
        stats,
    })
}

/// Recognize unfiltered counts of physical vertices. Counts of properties,
/// DISTINCT, traversal, WITH, virtual tables and filtered inputs keep the
/// general evaluator, including its null and multiplicity semantics.
fn metadata_node_count_anchor<'a>(
    inner: &'a PhysicalPlan,
    group_keys: &[usize],
    projections: &[AggregateProjection],
    result_clause: &ReturnClause,
    virtual_tables: Option<&VirtualTableRegistry>,
    schema: Option<&Schema>,
) -> Option<&'a Anchor> {
    if !group_keys.is_empty()
        || projections.is_empty()
        || result_clause.distinct
        || result_clause.skip > 0
        || result_clause.limit.is_some()
        || !result_clause.order_by.is_empty()
    {
        return None;
    }
    let PhysicalPlan::Expand {
        anchor,
        hops,
        optional_hops,
        post_filters,
        with_pipeline,
        return_clause,
    } = inner
    else {
        return None;
    };
    if !hops.is_empty()
        || !optional_hops.is_empty()
        || !post_filters.is_empty()
        || with_pipeline.is_some()
        || !anchor.props.is_empty()
        || !anchor.filters.is_empty()
        || return_clause.distinct
        || return_clause.limit.is_some()
        || !return_clause.order_by.is_empty()
    {
        return None;
    }
    if !projections.iter().all(|projection| match projection {
        AggregateProjection::AggregateFunc {
            name,
            arg: Expr::Var(var),
            distinct: false,
        } => name == "count" && (var == "*" || anchor.var.as_deref() == Some(var.as_str())),
        _ => false,
    }) {
        return None;
    }
    if virtual_tables.is_some_and(|vt| {
        vt.get(&anchor.table.keyspace, &anchor.table.table)
            .is_some()
    }) {
        return None;
    }
    let meta = table_metadata_for(schema, &anchor.table.keyspace, &anchor.table.table)?;
    if meta.extensions.get("graph.type").map(String::as_str) != Some("vertex")
        || meta
            .columns
            .values()
            .any(|column| column.kind == ferrosa_schema::ColumnKind::Static)
    {
        return None;
    }
    Some(anchor)
}

/// Execute an Aggregate plan.
///
/// 1. Executes the inner plan to get all rows.
/// 2. Groups rows by group key values.
/// 3. For each group, creates accumulators, feeds values, builds output rows.
/// 4. Enforces max group count (FMEA F7).
#[allow(clippy::too_many_arguments)]
async fn execute_aggregate(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    inner: PhysicalPlan,
    group_keys: &[usize],
    projections: &[AggregateProjection],
    return_clause: &ReturnClause,
    config: &GraphEngineConfig,
    start: Instant,
    virtual_tables: Option<&VirtualTableRegistry>,
    schema: Option<&Schema>,
) -> Result<GraphResult> {
    if config.max_groups > 0 {
        if let Some(anchor) = metadata_node_count_anchor(
            &inner,
            group_keys,
            projections,
            return_clause,
            virtual_tables,
            schema,
        ) {
            let table = TableId::new(&anchor.table.keyspace, &anchor.table.table);
            let strategy = graph_replication_strategy(schema, &anchor.table.keyspace)?;
            let count = write_path
                .count_range_with(&table, ConsistencyLevel::One, &strategy)
                .await?;
            check_timeout(start, config.query_timeout)?;
            return Ok(GraphResult {
                columns: build_columns(return_clause),
                rows: vec![vec![serde_json::Value::from(count); projections.len()]],
                stats: QueryStats {
                    execution_ms: start.elapsed().as_millis() as u64,
                    ..Default::default()
                },
            });
        }
    }
    // Step 1: stream the inner plan.
    //
    // This used to run the buffered `execute` and hold `inner_result.rows` for
    // the whole aggregation, then group them into
    // `BTreeMap<String, Vec<&Vec<Value>>>` — a reference to EVERY input row.
    // So `RETURN count(n)` over a billion rows held the billion to produce one
    // number: memory proportional to the INPUT for an output proportional to
    // the number of groups.
    //
    // Nothing required that. `Accumulator` is already incremental
    // (`accumulate(&mut self, value)`), and the only per-row state the output
    // needs is one row per group, for the GroupKey projections. So fold each
    // row as it arrives and keep the first row of each group, never the rest.
    //
    // Accumulator memory is proportional to the number of groups, bounded by
    // `config.max_groups` (FMEA F7). The inner plan can still materialize an
    // expansion frontier; the metadata-only count above bypasses that work.
    let (inner_columns, mut inner_rows, inner_stats) = Box::pin(execute_streaming(
        inner,
        write_path,
        keyspace,
        config,
        virtual_tables,
        schema,
    ))
    .await?;
    check_timeout(start, config.query_timeout)?;
    let inner_columns = &inner_columns;

    /// One group's running state: its accumulators and the single row the
    /// GroupKey projections read from.
    struct GroupState {
        first_row: Vec<serde_json::Value>,
        accumulators: Vec<Option<Box<dyn Accumulator>>>,
        seen_distinct: Vec<std::collections::HashSet<String>>,
    }

    let new_group_state = |first_row: Vec<serde_json::Value>| -> Result<GroupState> {
        Ok(GroupState {
            first_row,
            accumulators: projections
                .iter()
                .map(|proj| match proj {
                    AggregateProjection::GroupKey(_) => Ok(None),
                    AggregateProjection::AggregateFunc { name, arg, .. } => {
                        let count_star = name == "count" && matches!(arg, Expr::Var(v) if v == "*");
                        create_accumulator(name, count_star, config.max_collect_size).map(Some)
                    }
                })
                .collect::<Result<Vec<_>>>()?,
            seen_distinct: projections
                .iter()
                .map(|_| std::collections::HashSet::new())
                .collect(),
        })
    };

    // Step 2: fold each row into its group as it arrives.
    let mut groups: std::collections::BTreeMap<String, GroupState> =
        std::collections::BTreeMap::new();

    {
        use futures::StreamExt as _;
        while let Some(row) = inner_rows.next().await {
            let row = row?;
            check_timeout(start, config.query_timeout)?;

            let group_key_values: Vec<&serde_json::Value> = group_keys
                .iter()
                .map(|&idx| row.get(idx).unwrap_or(&serde_json::Value::Null))
                .collect();
            let group_key_str = serde_json::to_string(&group_key_values).unwrap_or_default();

            // Check group count limit (FMEA F7).
            if !groups.contains_key(&group_key_str) && groups.len() >= config.max_groups {
                return Err(GraphError::ResourceLimit(format!(
                    "aggregation group count limit exceeded: {} (limit: {})",
                    groups.len(),
                    config.max_groups
                )));
            }

            // A new group keeps its first row for the GroupKey projections. It
            // starts empty and receives the row by move once the accumulators
            // below have read it, so the row is never cloned.
            let (state, new_group) = match groups.entry(group_key_str) {
                std::collections::btree_map::Entry::Occupied(e) => (e.into_mut(), false),
                std::collections::btree_map::Entry::Vacant(v) => {
                    (v.insert(new_group_state(Vec::new())?), true)
                }
            };

            for (proj_idx, proj) in projections.iter().enumerate() {
                if let AggregateProjection::AggregateFunc { arg, distinct, .. } = proj {
                    if let Some(ref mut acc) = state.accumulators[proj_idx] {
                        let value = eval_aggregate_arg(arg, &row, inner_columns);
                        if *distinct {
                            let key = serde_json::to_string(&value).unwrap_or_default();
                            if !state.seen_distinct[proj_idx].insert(key) {
                                continue;
                            }
                        }
                        acc.accumulate(&value);
                    }
                }
            }
            if new_group {
                state.first_row = row;
            }
        }
    }

    // No group keys and no rows: one empty group, so `count(*)` returns 0
    // rather than no rows at all.
    if group_keys.is_empty() && groups.is_empty() {
        groups.insert(String::new(), new_group_state(Vec::new())?);
    }

    // Step 3: Build output rows. The accumulators were fed as rows arrived, so
    // there is nothing left to iterate but the groups themselves.
    let columns = build_columns(return_clause);
    let mut result_rows = Vec::new();

    for state in groups.values() {
        // Check collect size limit (FMEA F6).
        for acc in state.accumulators.iter().flatten() {
            if acc.name() == "collect" {
                let result = acc.finish();
                if let serde_json::Value::Array(arr) = &result {
                    if arr.len() >= config.max_collect_size {
                        return Err(GraphError::ResourceLimit(format!(
                            "collect() size limit exceeded: {} (limit: {})",
                            arr.len(),
                            config.max_collect_size,
                        )));
                    }
                }
            }
        }

        // Build the output row.
        let mut output_row = Vec::new();
        for (proj_idx, proj) in projections.iter().enumerate() {
            match proj {
                AggregateProjection::GroupKey(key_idx) => {
                    let col_idx = group_keys.get(*key_idx).copied().unwrap_or(0);
                    let value = state
                        .first_row
                        .get(col_idx)
                        .cloned()
                        .unwrap_or(serde_json::Value::Null);
                    output_row.push(value);
                }
                AggregateProjection::AggregateFunc { .. } => {
                    let value = state.accumulators[proj_idx]
                        .as_ref()
                        .map(|a| a.finish())
                        .unwrap_or(serde_json::Value::Null);
                    output_row.push(value);
                }
            }
        }

        result_rows.push(output_row);
    }
    sort_rows(&mut result_rows, &columns, &return_clause.order_by);
    result_rows.drain(..return_clause.skip.min(result_rows.len()));
    if let Some(limit) = return_clause.limit {
        result_rows.truncate(limit.max(0) as usize);
    }

    let stats = QueryStats {
        vertices_read: inner_stats.vertices_read,
        edges_read: inner_stats.edges_read,
        execution_ms: start.elapsed().as_millis() as u64,
        ..Default::default()
    };

    Ok(GraphResult {
        columns,
        rows: result_rows,
        stats,
    })
}

/// Evaluate an aggregate function's argument expression against a row.
///
/// For `Var("*")` (count star), returns a non-null sentinel.
/// For `Property { var, name }`, looks up the column in the inner result.
/// For `Var(v)`, looks up the variable column.
fn eval_aggregate_arg(
    arg: &Expr,
    row: &[serde_json::Value],
    columns: &[String],
) -> serde_json::Value {
    match arg {
        Expr::Var(v) if v == "*" => serde_json::json!(1), // sentinel for count(*)
        Expr::Var(v) => {
            let col_idx = columns.iter().position(|c| c == v);
            col_idx
                .and_then(|idx| row.get(idx))
                .cloned()
                .unwrap_or(serde_json::Value::Null)
        }
        Expr::Property { var, name } => {
            let col_name = format!("{var}.{name}");
            let col_idx = columns.iter().position(|c| c == &col_name);
            col_idx
                .and_then(|idx| row.get(idx))
                .cloned()
                .unwrap_or(serde_json::Value::Null)
        }
        Expr::Distinct(inner) => eval_aggregate_arg(inner, row, columns),
        Expr::Function { name, args } => {
            // Nested function calls: for now just return the inner result column
            let col_name = format!("{}({})", name, if args.is_empty() { "*" } else { "?" });
            let col_idx = columns.iter().position(|c| c == &col_name);
            col_idx
                .and_then(|idx| row.get(idx))
                .cloned()
                .unwrap_or(serde_json::Value::Null)
        }
        Expr::Literal(lit) => match lit {
            Literal::Integer(i) => serde_json::json!(i),
            Literal::Float(f) => serde_json::json!(f),
            Literal::String(s) => serde_json::json!(s),
            Literal::Bool(b) => serde_json::json!(b),
            Literal::Null => serde_json::Value::Null,
        },
        _ => serde_json::Value::Null,
    }
}

/// Sort rows by the specified ORDER BY columns.
pub fn sort_rows(
    rows: &mut [Vec<serde_json::Value>],
    columns: &[String],
    order_by: &[crate::parser::OrderItem],
) {
    rows.sort_by(|a, b| {
        for order_item in order_by {
            let col_name = expr_to_column_name(&order_item.expr);
            let col_idx = columns.iter().position(|c| c == &col_name);
            if let Some(idx) = col_idx {
                let cmp = compare_json_values(a.get(idx), b.get(idx));
                let cmp = match order_item.direction {
                    SortDir::Asc => cmp,
                    SortDir::Desc => cmp.reverse(),
                };
                if cmp != std::cmp::Ordering::Equal {
                    return cmp;
                }
            }
        }
        std::cmp::Ordering::Equal
    });
}

/// Compare two JSON values for sorting purposes.
pub(super) fn compare_json_values(
    a: Option<&serde_json::Value>,
    b: Option<&serde_json::Value>,
) -> std::cmp::Ordering {
    match (a, b) {
        (None, None) => std::cmp::Ordering::Equal,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (Some(_), None) => std::cmp::Ordering::Greater,
        (Some(serde_json::Value::Null), Some(serde_json::Value::Null)) => std::cmp::Ordering::Equal,
        (Some(serde_json::Value::Null), Some(_)) => std::cmp::Ordering::Less,
        (Some(_), Some(serde_json::Value::Null)) => std::cmp::Ordering::Greater,
        (Some(serde_json::Value::String(a)), Some(serde_json::Value::String(b))) => a.cmp(b),
        (Some(serde_json::Value::Number(a)), Some(serde_json::Value::Number(b))) => {
            let af = a.as_f64().unwrap_or(0.0);
            let bf = b.as_f64().unwrap_or(0.0);
            af.partial_cmp(&bf).unwrap_or(std::cmp::Ordering::Equal)
        }
        _ => std::cmp::Ordering::Equal,
    }
}

/// Execute an anchor lookup against a virtual table.
///
/// Virtual tables return `VirtualRow` instances with `CellValue` cells.
/// Each cell's byte value is converted to a JSON string for the graph result.
/// Virtual tables do not support hop traversal — they are leaf sources only.
fn execute_virtual_anchor(
    registry: &VirtualTableRegistry,
    anchor: &Anchor,
    return_clause: &ReturnClause,
    config: &GraphEngineConfig,
    start: Instant,
) -> Result<GraphResult> {
    let mut stats = QueryStats::default();

    let vtable = registry
        .get(&anchor.table.keyspace, &anchor.table.table)
        .ok_or_else(|| {
            GraphError::Internal(format!(
                "virtual table {}.{} disappeared from registry",
                anchor.table.keyspace, anchor.table.table
            ))
        })?;

    check_timeout(start, config.query_timeout)?;

    let vtable_columns = vtable.columns();
    let return_columns = build_columns(return_clause);

    // Build a JSON object for each virtual row so eval_expr can project.
    let anchor_var = anchor.var.as_deref().unwrap_or("_anon");

    // `visit_rows`, not `read(None)`, and no result cap.
    //
    // This read the whole virtual table into a `Vec` and then stopped
    // projecting at `config.max_result_rows` — a silent truncation with no
    // error and no flag, so a client could not tell a partial answer from a
    // complete one. It also saved nothing: the rows it declined to project were
    // already resident, because `read(None)` had materialised all of them
    // first. A bound on a RESULT, paid for with a wrong answer and buying
    // nothing.
    //
    // `visit_rows` exists for exactly this: its doc says "streaming or live
    // tables should override this method and emit one row at a time", so using
    // it lets a large or live virtual table avoid the intermediate `Vec`
    // entirely, while the default adapter keeps every existing table working.
    //
    // The visitor closure cannot return an error, and projection can fail (an
    // evaluation error is a query error, never a Null cell). The first failure
    // is captured, every later row is skipped, and the query returns it.
    let mut rows = Vec::new();
    let mut vertices_read = 0usize;
    let mut projection_error: Option<GraphError> = None;
    vtable.visit_rows(None, &mut |vrow| {
        if projection_error.is_some() {
            return;
        }
        vertices_read += 1;

        // Construct a JSON object from virtual row cells, keyed by column name.
        let mut obj = serde_json::Map::new();
        for (idx, col_def) in vtable_columns.iter().enumerate() {
            if idx < vrow.cells.len() {
                obj.insert(col_def.name.clone(), cell_value_to_json(&vrow.cells[idx]));
            }
        }
        let row_json = serde_json::Value::Object(obj);
        let mut bindings = HashMap::new();
        bindings.insert(anchor_var.to_string(), row_json);

        match eval_return_items(&return_clause.items, &bindings) {
            Ok(row) => rows.push(row),
            Err(err) => projection_error = Some(err),
        }
    });
    if let Some(err) = projection_error {
        return Err(err);
    }
    stats.vertices_read = vertices_read;

    stats.execution_ms = start.elapsed().as_millis() as u64;

    Ok(GraphResult {
        columns: return_columns,
        rows,
        stats,
    })
}

/// Convert a `CellValue` to a JSON value for graph result output.
///
/// Live cells with byte values are converted to UTF-8 strings if possible,
/// otherwise to hex-encoded strings. Tombstones become `null`.
fn cell_value_to_json(cell: &ferrosa_common::CellValue) -> serde_json::Value {
    match &cell.value {
        Some(bytes) => match std::str::from_utf8(bytes) {
            Ok(s) => serde_json::Value::String(s.to_string()),
            Err(_) => serde_json::Value::String(hex::encode(bytes)),
        },
        None => serde_json::Value::Null,
    }
}

/// Build column names from the return clause.
pub fn build_columns(return_clause: &ReturnClause) -> Vec<String> {
    return_clause
        .items
        .iter()
        .map(column_name_for_item)
        .collect()
}

/// Determine the column name for a return item.
fn column_name_for_item(item: &ReturnItem) -> String {
    if let Some(alias) = &item.alias {
        return alias.clone();
    }
    expr_to_column_name(&item.expr)
}

/// Convert an expression to a display-friendly column name.
pub(crate) fn expr_to_column_name(expr: &Expr) -> String {
    match expr {
        Expr::Property { var, name } => format!("{var}.{name}"),
        Expr::Var(v) => v.clone(),
        // `DISTINCT` is part of the name, as Neo4j reports it (t_682cddd9): a client
        // reads a record BY KEY, so `count(DISTINCT p)` must be addressable under
        // that key. Unwrapping the modifier here made the column `count(p)` and the
        // row unreachable by the name the query wrote.
        Expr::Distinct(inner) => format!("DISTINCT {}", expr_to_column_name(inner)),
        Expr::Function { name, args } => {
            let arg_str = if args.is_empty() {
                "*".to_string()
            } else {
                args.iter()
                    .map(expr_to_column_name)
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            format!("{name}({arg_str})")
        }
        _ => "?".to_string(),
    }
}

/// Look up regular column names for a table from the schema.
///
/// Returns the names of regular (non-key, non-static) columns in the order
/// they appear in storage column order. Falls back to an empty vec when the
/// schema or table is unavailable.
pub fn column_names_for_table(schema: Option<&Schema>, keyspace: &str, table: &str) -> Vec<String> {
    let schema = match schema {
        Some(s) => s,
        None => return vec![],
    };
    let snap = schema.snapshot();
    snap.tables
        .get(&(keyspace.to_string(), table.to_string()))
        .map(|meta| {
            storage_cell_columns(meta)
                .into_iter()
                .map(|col| col.name.clone())
                .collect()
        })
        .unwrap_or_default()
}

fn column_kind(
    meta: &ferrosa_schema::metadata::table::TableMetadata,
    property: &str,
) -> Option<ferrosa_schema::metadata::column::ColumnKind> {
    meta.columns.get(property).map(|column| column.kind)
}

fn required_table_metadata(
    schema: Option<&Schema>,
    keyspace: &str,
    table: &str,
) -> Result<ferrosa_schema::metadata::table::TableMetadata> {
    table_metadata_for(schema, keyspace, table).ok_or_else(|| {
        GraphError::Validation(format!("table '{keyspace}.{table}' is not in the schema"))
    })
}

fn adjacency_direction(clustering: &[u8]) -> Option<u8> {
    if clustering.len() < 3 {
        return None;
    }
    let dir_len = u16::from_be_bytes([clustering[0], clustering[1]]) as usize;
    if dir_len != 1 || clustering.len() < 3 {
        return None;
    }
    Some(clustering[2])
}

fn adjacency_row_matches_direction(clustering: &[u8], direction: Direction) -> bool {
    match direction {
        Direction::Out => adjacency_direction(clustering) == Some(0),
        Direction::In => adjacency_direction(clustering) == Some(1),
        Direction::Both => true,
    }
}

/// Extract the neighbor ID from an adjacency row's clustering key.
///
/// Clustering format (standard composite, per SSTable writer's multi-column
/// composite parser): each component is `[u16 BE length][bytes]`.
///   0: [u16 1][1 byte direction]
///   1: [u16 label_len][edge_label bytes]
///   2: [u16 id_len][neighbor_id bytes]
///
/// If `expected_label` is Some, only returns the neighbor ID if the edge
/// label matches (case-insensitive).
pub fn extract_neighbor_id(clustering: &[u8], expected_label: Option<&str>) -> Option<Vec<u8>> {
    extract_neighbor_id_for_direction(clustering, expected_label, None)
}

fn label_matches_alternative(actual: &str, expected: &str) -> bool {
    expected
        .split('|')
        .any(|candidate| actual.eq_ignore_ascii_case(candidate.trim()))
}

pub(crate) fn expected_adjacency_direction(direction: Direction) -> Option<u8> {
    match direction {
        Direction::Out => Some(DIRECTION_OUT),
        Direction::In => Some(DIRECTION_IN),
        Direction::Both => None,
    }
}

/// The neighbour a traversal may follow through adjacency `row`: `None` for
/// a deleted edge (its entries are row tombstones, which reads return), a
/// label mismatch, or the other direction.
pub(crate) fn traversable_neighbor_id(
    row: &Row,
    expected_label: Option<&str>,
    expected_direction: Option<u8>,
) -> Option<Vec<u8>> {
    if crate::adjacency::schema::row_is_deleted(row) {
        return None;
    }
    extract_neighbor_id_for_direction(&row.clustering, expected_label, expected_direction)
}

pub(crate) fn extract_neighbor_id_for_direction(
    clustering: &[u8],
    expected_label: Option<&str>,
    expected_direction: Option<u8>,
) -> Option<Vec<u8>> {
    // Minimum: 2+1 (direction component) + 2 (label_len) + 2 (id_len) = 7
    if clustering.len() < 7 {
        return None;
    }

    // Component 0: direction. Skip [u16 len][1 byte].
    let dir_len = u16::from_be_bytes([clustering[0], clustering[1]]) as usize;
    if dir_len != 1 || 2 + dir_len > clustering.len() {
        return None;
    }
    let direction = clustering[2];
    if expected_direction.is_some_and(|expected| direction != expected) {
        return None;
    }
    let mut pos = 2 + dir_len;
    if pos + 2 > clustering.len() {
        return None;
    }

    // Component 1: edge_label.
    let label_len = u16::from_be_bytes([clustering[pos], clustering[pos + 1]]) as usize;
    pos += 2;
    if pos + label_len > clustering.len() {
        return None;
    }
    let label_bytes = &clustering[pos..pos + label_len];
    pos += label_len;

    if let Some(expected) = expected_label {
        let label_str = std::str::from_utf8(label_bytes).ok()?;
        if !label_matches_alternative(label_str, expected) {
            return None;
        }
    }

    // Component 2: neighbor_id.
    if pos + 2 > clustering.len() {
        return None;
    }
    let id_len = u16::from_be_bytes([clustering[pos], clustering[pos + 1]]) as usize;
    pos += 2;
    if pos + id_len > clustering.len() {
        return None;
    }
    Some(clustering[pos..pos + id_len].to_vec())
}

/// Returns `true` if a partition has no live data — i.e., it is either
/// partition-level deleted or every row has been tombstoned (row-level
/// deletion with no surviving cells and no live static row). Such
/// partitions represent deleted vertices that have not yet been purged
/// by compaction and must be skipped during graph traversal.
/// Whether the partition has no static row, or one with no cells.
fn static_row_is_empty(partition: &ferrosa_sstable::types::Partition) -> bool {
    match &partition.static_row {
        Some(static_row) => static_row.cells.is_empty(),
        None => true,
    }
}

fn is_partition_dead(partition: &ferrosa_sstable::types::Partition) -> bool {
    // Partition-level deletion with no surviving rows.
    if !partition.deletion.is_live() && partition.rows.is_empty() {
        return static_row_is_empty(partition);
    }

    // If there are no rows at all and no static row, the partition is empty
    // (but not necessarily deleted — could be a key-only entry). Treat as dead.
    if partition.rows.is_empty() && partition.static_row.is_none() {
        return true;
    }

    // Check whether every row is tombstoned: the row has a deletion marker
    // and no surviving cells.
    for row in &partition.rows {
        if row.deletion.is_live() || !row.cells.is_empty() {
            return false;
        }
    }

    // If all rows are dead, also check the static row.
    static_row_is_empty(partition)
}

/// Check whether the query has exceeded its timeout.
pub fn check_timeout(start: Instant, timeout: Duration) -> Result<()> {
    if start.elapsed() > timeout {
        return Err(GraphError::Timeout);
    }
    Ok(())
}

#[cfg(test)]
mod tests {

    #[test]
    fn owned_projection_moves_selected_text_out_of_consumed_state() {
        let state = super::ExpandState {
            current_key: ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::from(
                &b"node"[..],
            )),
            bindings: std::collections::HashMap::from([(
                "n".to_string(),
                serde_json::json!({"payload": "x".repeat(1024 * 1024)}),
            )]),
        };
        let properties = vec![("n".to_string(), "payload".to_string(), true)];
        let (row, bytes) = crate::allocation_test_support::allocated_bytes(|| {
            super::project_owned_properties(state, &properties)
        });
        assert_eq!(row[0].as_str().unwrap().len(), 1024 * 1024);
        assert!(bytes < 1024, "moving one property allocated {bytes} bytes");
    }

    #[test]
    fn owned_property_projection_preserves_duplicates_nulls_and_fallback() {
        let expressions = [
            super::Expr::Property {
                var: "n".into(),
                name: "name".into(),
            },
            super::Expr::Property {
                var: "n".into(),
                name: "name".into(),
            },
            super::Expr::Property {
                var: "n".into(),
                name: "missing".into(),
            },
            super::Expr::Property {
                var: "absent".into(),
                name: "name".into(),
            },
            super::Expr::Property {
                var: "scalar".into(),
                name: "name".into(),
            },
        ];
        let layout = super::owned_property_layout(expressions.iter()).unwrap();
        assert!(!layout[0].2);
        assert!(layout[1].2);
        let state = super::ExpandState {
            current_key: ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::from(
                &b"node"[..],
            )),
            bindings: std::collections::HashMap::from([
                ("n".into(), serde_json::json!({"name": "Alice"})),
                ("scalar".into(), serde_json::json!(7)),
            ]),
        };
        assert_eq!(
            super::project_owned_properties(state, &layout),
            vec![
                serde_json::json!("Alice"),
                serde_json::json!("Alice"),
                serde_json::Value::Null,
                serde_json::Value::Null,
                serde_json::Value::Null
            ]
        );
        let mixed = [expressions[0].clone(), super::Expr::Var("n".into())];
        assert!(super::owned_property_layout(mixed.iter()).is_none());
        assert!(super::owned_property_layout([].iter()).is_none());
    }

    #[test]
    fn empty_property_map_does_not_allocate_for_the_node() {
        let node = serde_json::json!({"payload": "x".repeat(1024 * 1024)});
        let (result, bytes) = crate::allocation_test_support::allocated_bytes(|| {
            super::prop_map_passes("n", &[], &node)
        });
        assert!(result.unwrap());
        assert_eq!(bytes, 0, "empty predicates allocated {bytes} bytes");
    }

    #[test]
    fn adjacency_hop_does_not_collect_a_partition_sized_neighbor_vector() {
        let src = include_str!("expand.rs");
        let body = src
            .split("async fn expand_state_across_hop")
            .nth(1)
            .expect("the per-state hop expansion must exist");
        let body = &body[..body.find("\n}\n").expect("the hop body must end")];

        assert!(
            body.contains("write_path.read(adj_table_id, vertex_key)"),
            "an anchored vertex must read its adjacency partition by key"
        );
        assert!(
            !body.contains("range_read_stream_all(&adj_table_id"),
            "a bound start vertex must not enumerate the adjacency table"
        );
        assert!(
            !body.contains("let pairs: Vec<(&Row, Vec<u8>)>"),
            "neighbor IDs should be pulled from the partition rows, not copied into a second partition-sized vector"
        );
        assert!(
            body.contains("push_state_with_fan_out_limit"),
            "the frontier limit must stop state allocation as soon as it is reached"
        );
    }

    /// Aggregation must fold its input, not hold it.
    ///
    /// It used to run the buffered `execute` and group into
    /// `BTreeMap<String, Vec<&Vec<Value>>>` — a reference to every input row —
    /// so `RETURN count(n)` over a billion rows held the billion to produce one
    /// number. `Accumulator` was already incremental; only the grouping step
    /// stood in the way.
    ///
    /// Asserted on the source because the regression is invisible in results:
    /// collecting the rows first returns exactly the same aggregates, just with
    /// memory proportional to the input, and no output-shaped test can tell the
    /// difference without a data set larger than the machine.
    #[test]
    fn aggregation_folds_its_input_instead_of_collecting_it() {
        let src = include_str!("expand.rs");
        let body = src
            .split("async fn execute_aggregate")
            .nth(1)
            .expect("execute_aggregate must exist");
        let body = &body[..body
            .find("stats.execution_ms")
            .expect("the aggregate body must end with its stats")];

        assert!(
            body.contains("execute_streaming("),
            "the inner plan must be streamed; the buffered `execute` \
             materialises every input row before aggregation starts"
        );
        assert!(
            !body.contains("Vec<&Vec<serde_json::Value>>"),
            "groups must hold running state, not references to every input row"
        );
        assert!(
            body.contains("acc.accumulate(&value)") && body.contains("while let Some(row)"),
            "rows must be accumulated as they arrive"
        );
    }

    /// No executor path may truncate a result on `max_result_rows`.
    ///
    /// Every such site silently dropped answers: no error, no flag, and a
    /// client could not distinguish a partial result from a complete one. They
    /// have all been removed -- leapfrog's intersection cap, the ORDER BY bail,
    /// and the virtual-table projection break -- and this is what stops the
    /// next one being added, because a reintroduced cap produces plausible
    /// output and breaks nothing a result-shaped test would catch.
    ///
    /// Reading the source is deliberate: the property is "this comparison does
    /// not appear", which cannot be observed from behaviour without knowing the
    /// data set is larger than the cap.
    #[test]
    fn no_executor_path_truncates_on_max_result_rows() {
        let sources = [
            ("expand.rs", include_str!("expand.rs")),
            ("leapfrog.rs", include_str!("leapfrog.rs")),
            ("varpath.rs", include_str!("varpath.rs")),
            ("spill.rs", include_str!("spill.rs")),
            ("stream.rs", include_str!("stream.rs")),
        ];

        for (name, src) in sources {
            for (n, line) in src.lines().enumerate() {
                let code = line.split("//").next().unwrap_or("");
                if !code.contains("max_result_rows") {
                    continue;
                }
                // A declaration or a default is fine; a comparison is a cap.
                let is_cap = code.contains(">=")
                    || code.contains(" > ")
                    || code.contains("take(")
                    || code.contains("truncate(");
                assert!(
                    !is_cap,
                    "{name}:{} truncates on max_result_rows: {}",
                    n + 1,
                    code.trim()
                );
            }
        }
    }

    /// `ORDER BY` with `DISTINCT` must reach the spilling sorter.
    ///
    /// DISTINCT was excluded from this path because the buffered tail re-sorted
    /// by debug string afterwards, so streaming would have changed the observed
    /// order. That re-sort was the bug (it discarded the ORDER BY); with it
    /// gone, excluding DISTINCT only forces the whole result into memory for no
    /// behavioural reason.
    ///
    /// Asserted on the source because the regression is a routing one: putting
    /// the `!distinct` guard back still returns correct rows, merely
    /// materialised, so no result-shaped assertion would catch it.
    #[test]
    fn distinct_is_not_excluded_from_the_streaming_order_by_path() {
        let src = include_str!("expand.rs");
        let body = src
            .split("ORDER BY (with or without DISTINCT) is a pipeline breaker")
            .nth(1)
            .expect("the streaming ORDER BY arm must exist");
        let arm = &body[..body
            .find("return Ok((columns, sorted, stats));")
            .expect("the streaming ORDER BY arm must return the sorted stream")];

        assert!(
            !arm.contains("if !parts.return_clause.distinct"),
            "DISTINCT must not be routed away from the spilling sorter: the \
             buffered tail no longer reorders, so there is nothing left to \
             preserve by materialising"
        );
        assert!(
            arm.contains("order_states_stream"),
            "the streaming arm must go through the shared ordered tail, which \
             applies DISTINCT to the sorted stream"
        );
        assert!(
            !arm.contains("finish_expand_buffered"),
            "no ORDER BY may fall back to the buffered tail: a non-projected \
             term is a hidden sort key now, not a reason to sort in memory"
        );
        let tail = src
            .split("async fn order_states_stream")
            .nth(1)
            .expect("the shared ordered tail must exist");
        let tail = &tail[..tail.find("\n}\n").expect("end of order_states_stream")];
        assert!(
            tail.contains("distinct_then_limit") && tail.contains("finish_stream"),
            "the ordered tail must sort, then DISTINCT and LIMIT on the stream"
        );
    }

    // --- evaluation errors fail the query; only Cypher's own nulls are Null --

    /// `1 IN 2`: `IN` with a non-list right-hand side is an evaluation ERROR
    /// in `eval_expr`, not a Cypher null. Every projection site used
    /// `eval_expr(..).unwrap_or(Null)`, which turned it into a Null cell on a
    /// query that reported success.
    fn bad_in() -> Expr {
        Expr::In {
            value: Box::new(Expr::Literal(Literal::Integer(1))),
            list: Box::new(Expr::Literal(Literal::Integer(2))),
        }
    }

    fn missing_property() -> Expr {
        Expr::Property {
            var: "n".to_string(),
            name: "no_such_property".to_string(),
        }
    }

    fn items(exprs: &[Expr]) -> Vec<crate::parser::ReturnItem> {
        exprs
            .iter()
            .enumerate()
            .map(|(i, expr)| crate::parser::ReturnItem {
                expr: expr.clone(),
                alias: Some(format!("c{i}")),
            })
            .collect()
    }

    fn clause_of(exprs: &[Expr], order_by: Option<Expr>) -> ReturnClause {
        ReturnClause {
            distinct: false,
            items: items(exprs),
            order_by: order_by
                .into_iter()
                .map(|expr| crate::parser::OrderItem {
                    expr,
                    direction: SortDir::Asc,
                })
                .collect(),
            skip: 0,
            limit: None,
        }
    }

    fn assert_eval_error(result: Result<Vec<Vec<serde_json::Value>>>, site: &str) {
        match result {
            Err(GraphError::Validation(msg)) => assert!(
                msg.contains("IN expects a list"),
                "{site}: wrong error: {msg}"
            ),
            Err(other) => panic!("{site}: expected the evaluation error, got {other:?}"),
            Ok(rows) => panic!(
                "{site}: an evaluation error must fail the query, but it returned \
                 Ok({rows:?})"
            ),
        }
    }

    async fn drain_plan(plan: PhysicalPlan) -> Result<Vec<Vec<serde_json::Value>>> {
        let (_tmp, wp) = registered_empty_test_write_path();
        let config = GraphEngineConfig::default();
        let (_, rows, _) = execute_streaming(plan, &wp, "social", &config, None, None).await?;
        crate::executor::stream::collect_rows(rows).await
    }

    #[tokio::test]
    async fn return_only_projection_error_fails_the_query() {
        let plan = PhysicalPlan::ReturnOnly {
            return_clause: clause_of(&[bad_in()], None),
        };
        assert_eval_error(drain_plan(plan).await, "RETURN");
    }

    #[tokio::test]
    async fn unwind_projection_and_order_by_errors_fail_the_query() {
        let list = Expr::List(vec![
            Expr::Literal(Literal::Integer(2)),
            Expr::Literal(Literal::Integer(1)),
        ]);
        let x = Expr::Var("x".to_string());
        for (site, return_clause) in [
            ("UNWIND RETURN", clause_of(&[bad_in()], None)),
            (
                "UNWIND RETURN ... ORDER BY",
                clause_of(&[bad_in()], Some(x.clone())),
            ),
            (
                "UNWIND ORDER BY a failing key",
                clause_of(std::slice::from_ref(&x), Some(bad_in())),
            ),
        ] {
            let plan = PhysicalPlan::Unwind {
                expr: list.clone(),
                var: "x".to_string(),
                with_pipeline: None,
                return_clause,
            };
            assert_eval_error(drain_plan(plan).await, site);
        }
    }

    /// The binding-only `project_state` path (no pattern comprehension).
    #[tokio::test]
    async fn expand_projection_error_fails_the_query() {
        let (_tmp, wp) = registered_empty_test_write_path();
        let stream = project_states_stream(
            vec![projection_state("Alice")],
            projection_ctx(&wp, clause_of(&[bad_in()], None), false),
        );
        assert_eval_error(
            crate::executor::stream::collect_rows(stream).await,
            "Expand RETURN",
        );
    }

    /// The ordered Expand tail: a projection error, and an ORDER BY key that
    /// cannot be evaluated and is not a projected column — with and without
    /// a spill backend.
    #[tokio::test]
    async fn expand_order_by_errors_fail_the_query() {
        use crate::executor::spill::test_support::{spilling_config, TempDirReserver};
        let (_tmp, wp) = registered_empty_test_write_path();
        let spill_dir = tempfile::tempdir().unwrap();
        let spill = spilling_config(
            TempDirReserver::new(spill_dir.path()),
            GraphEngineConfig::default(),
        );
        let name = Expr::Property {
            var: "n".to_string(),
            name: "name".to_string(),
        };
        for (backend, config) in [
            ("spill", spill),
            ("in-memory", GraphEngineConfig::default()),
        ] {
            for (site, clause) in [
                ("RETURN", clause_of(&[bad_in()], Some(name.clone()))),
                (
                    "ORDER BY",
                    clause_of(std::slice::from_ref(&name), Some(bad_in())),
                ),
            ] {
                let proj = projection_ctx(&wp, clause, false);
                let result = match order_states_stream(
                    vec![projection_state("Alice"), projection_state("Bob")],
                    &proj,
                    &config,
                    Instant::now(),
                    "t",
                )
                .await
                {
                    Ok(stream) => crate::executor::stream::collect_rows(stream).await,
                    Err(e) => Err(e),
                };
                assert_eval_error(result, &format!("{backend} Expand {site}"));
            }
        }
    }

    #[test]
    fn with_pipeline_projection_and_order_by_errors_fail_the_query() {
        let name = Expr::Property {
            var: "n".to_string(),
            name: "name".to_string(),
        };
        for (site, clause) in [
            ("WITH", clause_of(&[bad_in()], None)),
            ("WITH ... ORDER BY", clause_of(&[name], Some(bad_in()))),
        ] {
            let pipeline = crate::parser::WithPipeline {
                clause,
                where_clause: None,
            };
            let result = apply_with_pipeline(
                vec![projection_state("Alice"), projection_state("Bob")],
                &pipeline,
            )
            .map(|states| states.into_iter().map(|_| Vec::new()).collect());
            assert_eval_error(result, site);
        }
    }

    #[tokio::test]
    async fn virtual_anchor_projection_error_fails_the_query() {
        let registry = VirtualTableRegistry::new();
        registry.register(Arc::new(TestVirtualTable {
            table_name: "connections".to_string(),
            ks: "system_observability".to_string(),
            cols: vec![VirtualColumnDef {
                name: "peer_address".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(b"10.0.0.1".to_vec(), 1000)],
            }],
        }));
        let mut plan = virtual_anchor_plan("system_observability", "connections", &[]);
        if let PhysicalPlan::Expand { return_clause, .. } = &mut plan {
            *return_clause = clause_of(&[bad_in()], None);
        }
        let (_tmp, wp) = registered_empty_test_write_path();
        let result = execute(
            plan,
            &wp,
            "system_observability",
            &GraphEngineConfig::default(),
            Some(&registry),
            None,
        )
        .await
        .map(|r| r.rows);
        assert_eval_error(result, "virtual-table RETURN");
    }

    /// The line this must not cross: a property that is simply absent is a
    /// Cypher null, and stays a Null cell with the query succeeding.
    #[tokio::test]
    async fn a_missing_property_is_still_null_not_an_error() {
        let (_tmp, wp) = registered_empty_test_write_path();
        let stream = project_states_stream(
            vec![projection_state("Alice")],
            projection_ctx(
                &wp,
                clause_of(
                    &[
                        missing_property(),
                        Expr::Arithmetic {
                            left: Box::new(missing_property()),
                            op: crate::parser::ArithOp::Add,
                            right: Box::new(Expr::Literal(Literal::Integer(1))),
                        },
                    ],
                    None,
                ),
                false,
            ),
        );
        assert_eq!(
            crate::executor::stream::collect_rows(stream).await.unwrap(),
            vec![vec![serde_json::Value::Null, serde_json::Value::Null]]
        );
    }

    /// `ExpandVarLength` must reach the transport as a stream, for the same
    /// reason as `WcoJoin` below: falling through to `other =>` still returns
    /// correct rows, but collected — and the spilled sort undone.
    #[test]
    fn var_length_is_routed_to_the_streaming_dispatch_not_the_buffered_fallback() {
        let src = include_str!("expand.rs");
        let dispatch = src
            .split("fn execute_streaming_inner")
            .nth(1)
            .expect("execute_streaming_inner must exist");
        let dispatch = &dispatch[..dispatch
            .find("// --- write and blocking operators")
            .expect("the write/blocking operator arms must exist")];
        assert!(dispatch.contains("PhysicalPlan::ExpandVarLength"));
        assert!(
            dispatch.contains("execute_var_length_streaming"),
            "the ExpandVarLength arm must call the streaming form, not the \
             collecting wrapper"
        );
    }

    /// Hidden-key spilling must order Expand rows EXACTLY as the in-memory
    /// bindings sort (`sort_projected_rows_by_bindings`) does, including on
    /// the values where its comparator is idiosyncratic — Null, booleans,
    /// mixed types — and for a term that is not projected.
    #[tokio::test]
    async fn spilled_expand_order_matches_the_in_memory_bindings_sort() {
        use crate::executor::spill::test_support::{spilling_config, TempDirReserver};
        use crate::parser::{Expr, OrderItem, ReturnClause, ReturnItem, SortDir};
        use serde_json::json;

        let values = [
            json!(3),
            json!("b"),
            serde_json::Value::Null,
            json!(true),
            json!(1.5),
            json!(false),
            json!("a"),
            json!([1, 2]),
            json!(-4),
        ];
        let states: Vec<ExpandState> = values
            .iter()
            .enumerate()
            .map(|(i, rank)| {
                let mut bindings = HashMap::new();
                bindings.insert(
                    "n".to_string(),
                    json!({ "name": format!("v{i}"), "rank": rank }),
                );
                ExpandState {
                    current_key: DecoratedKey::new(PartitionKey::new(vec![i as u8])),
                    bindings,
                }
            })
            .collect();
        let (_tmp, wp) = registered_empty_test_write_path();

        for direction in [SortDir::Asc, SortDir::Desc] {
            let return_clause = ReturnClause {
                distinct: false,
                items: vec![ReturnItem {
                    expr: Expr::Property {
                        var: "n".to_string(),
                        name: "name".to_string(),
                    },
                    alias: None,
                }],
                order_by: vec![OrderItem {
                    expr: Expr::Property {
                        var: "n".to_string(),
                        name: "rank".to_string(),
                    },
                    direction,
                }],
                skip: 0,
                limit: None,
            };

            // The reference: the in-memory bindings sort, as it always ran.
            let mut reference: Vec<Vec<serde_json::Value>> = states
                .iter()
                .map(|s| vec![s.bindings["n"]["name"].clone()])
                .collect();
            sort_projected_rows_by_bindings(&mut reference, &states, &return_clause).unwrap();

            let spill_dir = tempfile::tempdir().unwrap();
            let reserver = TempDirReserver::new(spill_dir.path());
            let config = spilling_config(reserver.clone(), GraphEngineConfig::default());
            let proj = projection_ctx(&wp, return_clause.clone(), false);
            let copies: Vec<ExpandState> = states
                .iter()
                .map(|s| ExpandState {
                    current_key: s.current_key.clone(),
                    bindings: s.bindings.clone(),
                })
                .collect();
            let sorted = order_states_stream(copies, &proj, &config, Instant::now(), "t")
                .await
                .unwrap();
            assert!(
                reserver.live_run_files() > 1,
                "the non-projected ORDER BY must have spilled"
            );
            let spilled = crate::executor::stream::collect_rows(sorted).await.unwrap();
            assert_eq!(spilled, reference, "{direction:?}");
        }
    }

    /// `WcoJoin` must reach the transport as a stream, not as a collected Vec.
    ///
    /// Its accumulator already spilled to disk while accumulating, and then
    /// `finish_rows()` pulled every row back into memory to build a
    /// `GraphResult` — so the spill was undone at the last step and a large
    /// result still landed in RAM. Routing the plan through the streaming
    /// dispatch is what keeps the spill alive to the consumer.
    ///
    /// This asserts the routing, which is the part that regresses silently: if
    /// `WcoJoin` falls back to `other =>` again it still returns correct rows,
    /// just materialised, and no result-shaped assertion would notice.
    #[test]
    fn wco_join_is_routed_to_the_streaming_dispatch_not_the_buffered_fallback() {
        let src = include_str!("expand.rs");
        let dispatch = src
            .split("fn execute_streaming_inner")
            .nth(1)
            .expect("execute_streaming_inner must exist");
        let dispatch = &dispatch[..dispatch
            .find("// --- write and blocking operators")
            .expect("the write/blocking operator arms must exist")];

        assert!(
            dispatch.contains("PhysicalPlan::WcoJoin"),
            "WcoJoin must be handled BEFORE the buffered fallback; falling \
             through to `other =>` collects the spilled result back into a Vec"
        );
        assert!(
            dispatch.contains("execute_wco_join_streaming"),
            "the WcoJoin arm must call the streaming form, not the collecting \
             wrapper"
        );
    }
    use super::*;

    use crate::adjacency::observer::make_adjacency_mutation;
    use crate::adjacency::schema::adjacency_table_metadata;
    use indexmap::IndexMap;
    use std::sync::Arc;

    use ferrosa_common::schema::TableSchema;
    use ferrosa_common::CellValue;
    use ferrosa_common::DataType;
    use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
    use ferrosa_schema::metadata::table::{TableFlag, TableMetadata, TableParams};
    use ferrosa_schema::virtual_table::{
        RowPredicate, SubscriptionMode, VirtualColumnDef, VirtualRow, VirtualTable,
    };
    use std::collections::{HashMap, HashSet};

    /// A test virtual table that returns a fixed set of rows.
    #[derive(Debug)]
    struct TestVirtualTable {
        table_name: String,
        ks: String,
        cols: Vec<VirtualColumnDef>,
        rows: Vec<VirtualRow>,
    }

    impl VirtualTable for TestVirtualTable {
        fn name(&self) -> &str {
            &self.table_name
        }
        fn keyspace(&self) -> &str {
            &self.ks
        }
        fn columns(&self) -> &[VirtualColumnDef] {
            &self.cols
        }
        fn primary_key_columns(&self) -> &[usize] {
            &[0]
        }
        fn visit_rows(&self, _predicate: Option<&RowPredicate>, visit: &mut dyn FnMut(VirtualRow)) {
            for row in &self.rows {
                visit(row.clone());
            }
        }
        fn subscription_mode(&self) -> SubscriptionMode {
            SubscriptionMode::Pollable
        }
    }

    #[test]
    fn endpoint_resolution_prefers_entity_id_over_scope_ids_for_entity_edges() {
        let tenant = Expr::Literal(Literal::String(
            "11111111-1111-1111-1111-111111111111".to_string(),
        ));
        let session = Expr::Literal(Literal::String(
            "22222222-2222-2222-2222-222222222222".to_string(),
        ));
        let entity = Expr::Literal(Literal::String(
            "33333333-3333-3333-3333-333333333333".to_string(),
        ));
        let endpoint_props = vec![
            ("tenant_id".to_string(), tenant),
            ("session_id".to_string(), session),
            ("entity_id".to_string(), entity.clone()),
        ];

        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "entity_a", "uuid"),
            Some(entity.clone())
        );
        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "src_id", "uuid"),
            Some(entity)
        );
    }

    #[test]
    fn endpoint_resolution_prefers_fold_and_event_aliases_over_scope_ids() {
        let tenant = Expr::Literal(Literal::String(
            "11111111-1111-1111-1111-111111111111".to_string(),
        ));
        let session = Expr::Literal(Literal::String(
            "22222222-2222-2222-2222-222222222222".to_string(),
        ));
        let entity = Expr::Literal(Literal::String(
            "33333333-3333-3333-3333-333333333333".to_string(),
        ));
        let fold = Expr::Literal(Literal::String(
            "44444444-4444-4444-4444-444444444444".to_string(),
        ));
        let event = Expr::Literal(Literal::String(
            "55555555-5555-5555-5555-555555555555".to_string(),
        ));
        let endpoint_props = vec![
            ("tenant_id".to_string(), tenant),
            ("session_id".to_string(), session),
            ("entity_id".to_string(), entity.clone()),
            ("fold_id".to_string(), fold.clone()),
            ("event_id".to_string(), event.clone()),
        ];

        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "source_fold_id", "uuid"),
            Some(fold.clone())
        );
        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "target_fold_id", "uuid"),
            Some(fold)
        );
        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "new_event_id", "uuid"),
            Some(event.clone())
        );
        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "old_event_id", "uuid"),
            Some(event)
        );
    }

    #[test]
    fn endpoint_resolution_rejects_scope_ids_and_invalid_generic_ids() {
        let tenant = Expr::Literal(Literal::String(
            "11111111-1111-1111-1111-111111111111".to_string(),
        ));
        let session = Expr::Literal(Literal::String(
            "22222222-2222-2222-2222-222222222222".to_string(),
        ));
        let invalid = Expr::Literal(Literal::String("not-a-uuid".to_string()));
        let endpoint_props = vec![
            ("tenant_id".to_string(), tenant),
            ("session_id".to_string(), session),
            ("foo_id".to_string(), invalid),
        ];

        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "src_id", "uuid"),
            None
        );
        assert_eq!(
            resolve_endpoint_property_expr(Some(&endpoint_props), "entity_a", "uuid"),
            None
        );
    }

    /// Build a plan whose anchor points at the given keyspace/table.
    fn virtual_anchor_plan(
        keyspace: &str,
        table: &str,
        return_properties: &[(&str, &str)],
    ) -> PhysicalPlan {
        use crate::parser::{Expr, ReturnClause, ReturnItem};
        use crate::planner::logical::ResolvedTable;
        use crate::planner::physical::Anchor;

        let items: Vec<ReturnItem> = return_properties
            .iter()
            .map(|(var, prop)| ReturnItem {
                expr: Expr::Property {
                    var: var.to_string(),
                    name: prop.to_string(),
                },
                alias: None,
            })
            .collect();

        PhysicalPlan::Expand {
            anchor: Anchor {
                var: Some("n".to_string()),
                table: ResolvedTable {
                    keyspace: keyspace.to_string(),
                    table: table.to_string(),
                    graph_type: "vertex".to_string(),
                    label: "Connections".to_string(),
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
                items,
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        }
    }

    fn test_column(
        name: &str,
        kind: ColumnKind,
        position: i32,
        column_type: &str,
        clustering_order: ClusteringOrder,
    ) -> ColumnMetadata {
        ColumnMetadata {
            name: name.to_string(),
            kind,
            position,
            column_type: column_type.to_string(),
            clustering_order,
            mask: None,
            char_width: None,
        }
    }

    fn scoped_entity_meta() -> TableMetadata {
        let mut columns = IndexMap::new();
        columns.insert(
            "tenant_id".to_string(),
            test_column(
                "tenant_id",
                ColumnKind::PartitionKey,
                0,
                "uuid",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "session_id".to_string(),
            test_column(
                "session_id",
                ColumnKind::PartitionKey,
                1,
                "uuid",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "entity_id".to_string(),
            test_column(
                "entity_id",
                ColumnKind::Clustering,
                0,
                "uuid",
                ClusteringOrder::Asc,
            ),
        );
        columns.insert(
            "name".to_string(),
            test_column(
                "name",
                ColumnKind::Regular,
                0,
                "text",
                ClusteringOrder::None,
            ),
        );
        TableMetadata {
            keyspace: "agent_memory".to_string(),
            name: "entity_store".to_string(),
            id: uuid::Uuid::new_v4(),
            columns,
            partition_key: vec!["tenant_id".to_string(), "session_id".to_string()],
            clustering_key: vec![("entity_id".to_string(), ClusteringOrder::Asc)],
            params: TableParams::default(),
            flags: HashSet::from([TableFlag::Compound]),
            extensions: HashMap::new(),
            is_system: false,
        }
    }

    fn scoped_typed_edge_meta() -> TableMetadata {
        let mut columns = IndexMap::new();
        columns.insert(
            "tenant_id".to_string(),
            test_column(
                "tenant_id",
                ColumnKind::PartitionKey,
                0,
                "uuid",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "session_id".to_string(),
            test_column(
                "session_id",
                ColumnKind::PartitionKey,
                1,
                "uuid",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "src_id".to_string(),
            test_column(
                "src_id",
                ColumnKind::Clustering,
                0,
                "uuid",
                ClusteringOrder::Asc,
            ),
        );
        columns.insert(
            "edge_type".to_string(),
            test_column(
                "edge_type",
                ColumnKind::Clustering,
                1,
                "text",
                ClusteringOrder::Asc,
            ),
        );
        columns.insert(
            "dst_id".to_string(),
            test_column(
                "dst_id",
                ColumnKind::Clustering,
                2,
                "uuid",
                ClusteringOrder::Asc,
            ),
        );
        columns.insert(
            "weight".to_string(),
            test_column(
                "weight",
                ColumnKind::Regular,
                0,
                "double",
                ClusteringOrder::None,
            ),
        );
        TableMetadata {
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
            extensions: HashMap::from([
                ("graph.source".to_string(), "src_id".to_string()),
                ("graph.target".to_string(), "dst_id".to_string()),
            ]),
            is_system: false,
        }
    }

    fn register_scoped_entity_storage_schema(storage: &ferrosa_storage::StorageEngine) {
        storage
            .register_table(TableSchema {
                keyspace: "agent_memory".to_string(),
                table: "entity_store".to_string(),
                key_type: "org.apache.cassandra.db.marshal.BytesType".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![],
                extensions: HashMap::new(),
            })
            .unwrap();
    }

    #[test]
    fn build_direct_lookup_shape_uses_scoped_bindings_for_vertex_rows() {
        let meta = scoped_entity_meta();
        let tenant_id = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let session_id = uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let entity_id = uuid::Uuid::parse_str("66666666-7777-8888-9999-aaaaaaaaaaaa").unwrap();

        let mut bindings = HashMap::new();
        bindings.insert(
            "a".to_string(),
            serde_json::json!({
                "tenant_id": tenant_id.to_string(),
                "session_id": session_id.to_string()
            }),
        );

        let props = vec![(
            "entity_id".to_string(),
            Expr::Literal(Literal::String(entity_id.to_string())),
        )];

        let (key, clustering) =
            build_direct_lookup_shape(&meta, &bindings, &props, &HashMap::new())
                .unwrap()
                .expect("scoped bindings should produce a direct vertex lookup");

        assert_eq!(
            key.key.as_bytes(),
            encode_partition_components(&[
                tenant_id.as_bytes().to_vec(),
                session_id.as_bytes().to_vec(),
            ])
        );
        assert_eq!(clustering, entity_id.as_bytes().to_vec());
    }

    #[test]
    fn build_neighbor_vertex_lookup_shape_uses_edge_scope_and_neighbor_id() {
        let meta = scoped_entity_meta();
        let tenant_id = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let session_id = uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let entity_id = uuid::Uuid::parse_str("66666666-7777-8888-9999-aaaaaaaaaaaa").unwrap();

        let mut bindings = HashMap::new();
        bindings.insert(
            "_edge".to_string(),
            serde_json::json!({
                "tenant_id": tenant_id.to_string(),
                "session_id": session_id.to_string()
            }),
        );

        let (key, clustering) =
            build_neighbor_vertex_lookup_shape(&meta, &bindings, &[], entity_id.as_bytes())
                .unwrap()
                .expect("edge scope plus neighbor id should produce a direct vertex lookup");

        assert_eq!(
            key.key.as_bytes(),
            encode_partition_components(&[
                tenant_id.as_bytes().to_vec(),
                session_id.as_bytes().to_vec(),
            ])
        );
        assert_eq!(clustering, entity_id.as_bytes().to_vec());
    }

    #[test]
    fn build_direct_lookup_shape_uses_scope_and_edge_components_for_edge_rows() {
        let meta = scoped_typed_edge_meta();
        let tenant_id = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let session_id = uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let src_id = uuid::Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        let dst_id = uuid::Uuid::parse_str("66666666-7777-8888-9999-aaaaaaaaaaaa").unwrap();

        let mut bindings = HashMap::new();
        bindings.insert(
            "a".to_string(),
            serde_json::json!({
                "tenant_id": tenant_id.to_string(),
                "session_id": session_id.to_string()
            }),
        );

        let props = vec![(
            "edge_type".to_string(),
            Expr::Literal(Literal::String("related_to".to_string())),
        )];
        let direct = HashMap::from([
            ("src_id".to_string(), src_id.as_bytes().to_vec()),
            ("dst_id".to_string(), dst_id.as_bytes().to_vec()),
        ]);

        let (key, clustering) = build_direct_lookup_shape(&meta, &bindings, &props, &direct)
            .unwrap()
            .expect("scoped bindings should produce a direct edge lookup");

        assert_eq!(
            key.key.as_bytes(),
            encode_partition_components(&[
                tenant_id.as_bytes().to_vec(),
                session_id.as_bytes().to_vec(),
            ])
        );
        assert_eq!(
            clustering,
            encode_clustering_components(&[
                src_id.as_bytes().to_vec(),
                b"related_to".to_vec(),
                dst_id.as_bytes().to_vec(),
            ])
        );
    }

    #[tokio::test]
    async fn infer_schema_aware_merge_shape_uses_bound_vertex_rows_for_scoped_edge_merges() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());
        register_scoped_entity_storage_schema(&storage);

        let schema = Arc::new(
            Schema::new(ferrosa_schema::SchemaConfig {
                hasher: ferrosa_schema::PasswordHasher::Bcrypt { cost: 4 },
                password_policy: ferrosa_schema::PasswordPolicy::permissive(),
                auth_method: ferrosa_schema::AuthMethod::Password,
                rate_limit: ferrosa_schema::RateLimitConfig::default(),
                audit_sink: Box::new(ferrosa_schema::TestAuditSink::new()),
                secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
                mode: ferrosa_schema::DeploymentMode::Development,
            })
            .unwrap(),
        );
        let auth = ferrosa_schema::auth::role::AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        };
        schema
            .create_keyspace(
                ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
                    name: "agent_memory".to_string(),
                    durable_writes: true,
                    replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: HashMap::from([(
                            "replication_factor".to_string(),
                            "1".to_string(),
                        )]),
                    },
                },
                &auth,
            )
            .unwrap();
        schema.create_table(scoped_entity_meta(), &auth).unwrap();
        schema
            .create_table(scoped_typed_edge_meta(), &auth)
            .unwrap();

        let tenant_id = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let session_id = uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let src_id = uuid::Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        let dst_id = uuid::Uuid::parse_str("66666666-7777-8888-9999-aaaaaaaaaaaa").unwrap();
        let write_path = ferrosa_cluster::write_path::WritePath::direct(storage);

        let op = MergeOp {
            var: Some("r".to_string()),
            table: crate::planner::ResolvedTable {
                keyspace: "agent_memory".to_string(),
                table: "typed_edges".to_string(),
                label: "TYPED_EDGE".to_string(),
                graph_type: "edge".to_string(),
            },
            match_props: vec![(
                "edge_type".to_string(),
                Expr::Literal(Literal::String("related_to".to_string())),
            )],
            create_props: vec![],
            src_match_props: Some(vec![(
                "entity_id".to_string(),
                Expr::Literal(Literal::String(src_id.to_string())),
            )]),
            src_var: Some("a".to_string()),
            dst_match_props: Some(vec![(
                "entity_id".to_string(),
                Expr::Literal(Literal::String(dst_id.to_string())),
            )]),
            dst_var: Some("b".to_string()),
        };

        let bound_rows = HashMap::from([
            (
                "a".to_string(),
                serde_json::json!({
                    "tenant_id": tenant_id.to_string(),
                    "session_id": session_id.to_string(),
                    "entity_id": src_id.to_string(),
                }),
            ),
            (
                "b".to_string(),
                serde_json::json!({
                    "tenant_id": tenant_id.to_string(),
                    "session_id": session_id.to_string(),
                    "entity_id": dst_id.to_string(),
                }),
            ),
        ]);

        let shape = infer_schema_aware_merge_shape(
            &write_path,
            &op,
            &[("weight".to_string(), Expr::Literal(Literal::Float(1.0)))],
            &schema,
            1000,
            &bound_rows,
        )
        .await
        .unwrap()
        .expect("bound node rows should infer the scoped typed edge shape");

        let partition_key = encode_partition_components(&[
            tenant_id.as_bytes().to_vec(),
            session_id.as_bytes().to_vec(),
        ]);
        assert!(
            shape.key.key.as_bytes() == partition_key,
            "inferred edge partition key should reuse tenant/session from bound vertices"
        );
        assert_eq!(
            shape.clustering,
            encode_clustering_components(&[
                src_id.as_bytes().to_vec(),
                b"related_to".to_vec(),
                dst_id.as_bytes().to_vec(),
            ]),
        );
    }

    /// A merged `(a:Entity)-[r:TYPED_EDGE]->(b:Entity)` on agent_memory, written
    /// through a direct write path with no adjacency observer registered.
    async fn merged_typed_edge_fixture() -> (
        tempfile::TempDir,
        Arc<ferrosa_schema::Schema>,
        ferrosa_cluster::write_path::WritePath,
        uuid::Uuid,
        uuid::Uuid,
    ) {
        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());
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
            .unwrap(),
        );
        let auth = ferrosa_schema::auth::role::AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        };
        let user_ks = ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
            name: "agent_memory".to_string(),
            durable_writes: true,
            replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
            },
        };
        schema.create_keyspace(user_ks.clone(), &auth).unwrap();
        schema
            .create_keyspace(
                ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
                    name: adjacency_keyspace_name("agent_memory"),
                    ..user_ks
                },
                &auth,
            )
            .unwrap();

        let mut entity_meta = scoped_entity_meta();
        entity_meta
            .extensions
            .insert("graph.type".to_string(), "vertex".to_string());
        entity_meta
            .extensions
            .insert("graph.label".to_string(), "Entity".to_string());
        let mut edge_meta = scoped_typed_edge_meta();
        edge_meta
            .extensions
            .insert("graph.type".to_string(), "edge".to_string());
        edge_meta
            .extensions
            .insert("graph.label".to_string(), "TYPED_EDGE".to_string());
        edge_meta
            .extensions
            .insert("graph.source_label".to_string(), "Entity".to_string());
        edge_meta
            .extensions
            .insert("graph.target_label".to_string(), "Entity".to_string());
        let adjacency_meta = adjacency_table_metadata("agent_memory");
        schema.create_table(entity_meta.clone(), &auth).unwrap();
        schema.create_table(edge_meta.clone(), &auth).unwrap();
        schema.create_table(adjacency_meta.clone(), &auth).unwrap();
        storage
            .register_table(entity_meta.to_storage_schema())
            .unwrap();
        storage
            .register_table(edge_meta.to_storage_schema())
            .unwrap();
        storage
            .register_table(adjacency_meta.to_storage_schema())
            .unwrap();

        let tenant_id = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let session_id = uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let src_id = uuid::Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        let dst_id = uuid::Uuid::parse_str("66666666-7777-8888-9999-aaaaaaaaaaaa").unwrap();

        let entity_tid = TableId::new("agent_memory", "entity_store");
        let partition_key = encode_partition_components(&[
            tenant_id.as_bytes().to_vec(),
            session_id.as_bytes().to_vec(),
        ]);
        let src_row = Row {
            clustering: encode_clustering_components(&[src_id.as_bytes().to_vec()]),
            cells: vec![(0, CellValue::live(b"src".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };
        let dst_row = Row {
            clustering: encode_clustering_components(&[dst_id.as_bytes().to_vec()]),
            cells: vec![(0, CellValue::live(b"dst".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };
        storage
            .write(
                &entity_tid,
                &DecoratedKey::new(PartitionKey::new(partition_key.clone())),
                Arc::new(src_row),
                1000,
            )
            .unwrap();
        storage
            .write(
                &entity_tid,
                &DecoratedKey::new(PartitionKey::new(partition_key)),
                Arc::new(dst_row),
                1000,
            )
            .unwrap();

        let merges = vec![
            MergeOp {
                var: Some("a".to_string()),
                table: crate::planner::ResolvedTable {
                    keyspace: "agent_memory".to_string(),
                    table: "entity_store".to_string(),
                    label: "Entity".to_string(),
                    graph_type: "vertex".to_string(),
                },
                match_props: vec![(
                    "entity_id".to_string(),
                    Expr::Literal(Literal::String(src_id.to_string())),
                )],
                create_props: vec![],
                src_match_props: None,
                src_var: None,
                dst_match_props: None,
                dst_var: None,
            },
            MergeOp {
                var: Some("b".to_string()),
                table: crate::planner::ResolvedTable {
                    keyspace: "agent_memory".to_string(),
                    table: "entity_store".to_string(),
                    label: "Entity".to_string(),
                    graph_type: "vertex".to_string(),
                },
                match_props: vec![(
                    "entity_id".to_string(),
                    Expr::Literal(Literal::String(dst_id.to_string())),
                )],
                create_props: vec![],
                src_match_props: None,
                src_var: None,
                dst_match_props: None,
                dst_var: None,
            },
            MergeOp {
                var: Some("r".to_string()),
                table: crate::planner::ResolvedTable {
                    keyspace: "agent_memory".to_string(),
                    table: "typed_edges".to_string(),
                    label: "TYPED_EDGE".to_string(),
                    graph_type: "edge".to_string(),
                },
                match_props: vec![(
                    "edge_type".to_string(),
                    Expr::Literal(Literal::String("implements".to_string())),
                )],
                create_props: vec![],
                src_match_props: Some(vec![(
                    "entity_id".to_string(),
                    Expr::Literal(Literal::String(src_id.to_string())),
                )]),
                src_var: Some("a".to_string()),
                dst_match_props: Some(vec![(
                    "entity_id".to_string(),
                    Expr::Literal(Literal::String(dst_id.to_string())),
                )]),
                dst_var: Some("b".to_string()),
            },
        ];

        let write_path = ferrosa_cluster::write_path::WritePath::direct(Arc::clone(&storage));
        execute_merge(
            &write_path,
            &merges,
            &[crate::parser::Assignment {
                var: "r".to_string(),
                property: "weight".to_string(),
                value: Expr::Literal(Literal::Float(1.0)),
                on_create: None,
            }],
            None,
            &GraphEngineConfig::default(),
            Instant::now(),
            Some(&schema),
        )
        .await
        .unwrap();

        (tmp, schema, write_path, src_id, dst_id)
    }

    /// CREATE/MERGE/DELETE derive an edge's adjacency entries from the row they
    /// write. They used to copy that row twice to do it: `row.clone()` into the
    /// base write so the row survived for the derive, and `vec![row.clone()]`
    /// inside the helper to build a Mutation it only read. Deriving from the
    /// borrowed row must produce exactly what the Mutation-based derive does,
    /// so the caller can derive first and move the row into its write.
    #[tokio::test]
    async fn adjacency_derived_from_a_borrowed_row_matches_the_mutation_derive() {
        let (_tmp, schema, write_path, src_id, dst_id) = merged_typed_edge_fixture().await;
        let edge_tid = TableId::new("agent_memory", "typed_edges");
        // typed_edges is partitioned by (tenant_id, session_id), as the fixture writes it.
        let edge_key = DecoratedKey::new(PartitionKey::new(encode_partition_components(&[
            uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001")
                .unwrap()
                .as_bytes()
                .to_vec(),
            uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111")
                .unwrap()
                .as_bytes()
                .to_vec(),
        ])));
        let edge = write_path
            .read(&edge_tid, &edge_key)
            .await
            .unwrap()
            .expect("the merged edge partition");
        let row = edge.rows.first().expect("the merged edge row");

        let meta = table_metadata_for(Some(&schema), "agent_memory", "typed_edges").unwrap();
        let planned = PlannedRow::new(row.clone(), ColumnLayout::for_table(&meta).unwrap());
        let borrowed = explicit_adjacency_for(Some(&schema), &edge_tid, &edge.key, &planned, 7);
        let via_mutation = derive_adjacency_mutations(
            &schema,
            &edge_tid,
            &Mutation::new(
                "agent_memory".into(),
                "typed_edges".into(),
                edge.key.clone(),
                vec![row.clone()],
                7,
            ),
        );

        let shape = |ms: &[Mutation]| {
            ms.iter()
                .map(|m| {
                    (
                        m.keyspace.clone(),
                        m.table.clone(),
                        m.key.clone(),
                        m.rows.clone(),
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(shape(&borrowed), shape(&via_mutation));
        let keys: Vec<Vec<u8>> = borrowed
            .iter()
            .map(|m| m.key.key.as_bytes().to_vec())
            .collect();
        assert!(
            keys.contains(&src_id.as_bytes().to_vec())
                && keys.contains(&dst_id.as_bytes().to_vec()),
            "an edge derives an OUT entry on its source and an IN entry on its target: {keys:?}"
        );
        assert!(
            explicit_adjacency_for(None, &edge_tid, &edge.key, &planned, 7).is_empty(),
            "no schema, no adjacency"
        );
    }

    #[tokio::test]
    async fn execute_merge_writes_adjacency_rows_without_registered_observer() {
        let (_tmp, _schema, write_path, src_id, dst_id) = merged_typed_edge_fixture().await;
        let adj_tid = TableId::new(adjacency_keyspace_name("agent_memory"), "adjacency");
        let src_adj = write_path
            .read(
                &adj_tid,
                &DecoratedKey::new(PartitionKey::new(src_id.as_bytes().to_vec())),
            )
            .await
            .unwrap()
            .expect("source adjacency partition should exist immediately after merge");
        let dst_adj = write_path
            .read(
                &adj_tid,
                &DecoratedKey::new(PartitionKey::new(dst_id.as_bytes().to_vec())),
            )
            .await
            .unwrap()
            .expect("target adjacency partition should exist immediately after merge");

        let expected_out = make_adjacency_mutation(
            &adjacency_keyspace_name("agent_memory"),
            src_id.as_bytes(),
            crate::adjacency::schema::DIRECTION_OUT,
            "TYPED_EDGE",
            dst_id.as_bytes(),
            "agent_memory.typed_edges",
            0,
        );
        let expected_in = make_adjacency_mutation(
            &adjacency_keyspace_name("agent_memory"),
            dst_id.as_bytes(),
            crate::adjacency::schema::DIRECTION_IN,
            "TYPED_EDGE",
            src_id.as_bytes(),
            "agent_memory.typed_edges",
            0,
        );

        assert!(
            src_adj
                .rows
                .iter()
                .any(|row| row.clustering == expected_out.rows[0].clustering),
            "source adjacency should contain OUT entry for merged edge"
        );
        assert!(
            dst_adj
                .rows
                .iter()
                .any(|row| row.clustering == expected_in.rows[0].clustering),
            "target adjacency should contain IN entry for merged edge"
        );
    }

    /// TDD regression for the 2026-05-17 smoke "graph readback: KNOWN
    /// ISSUE rows=[]" failure mode.
    ///
    /// `MERGE (a:Entity {tenant_id, session_id, entity_id})` on a
    /// scoped vertex table (PK = (tenant_id, session_id), CK =
    /// entity_id, no regular cells in the MERGE) was a NO-OP because
    /// `merge_can_bind_schema_key_only_vertex_without_read` returned
    /// true → `skip_partition_read = true` → `row_exists` was hard-
    /// coded to true → the create arm never ran → the entity row was
    /// never persisted to entity_store. The MERGE reported "merged 1
    /// vertices" but `vertices_written=0` and CQL readback returned
    /// nothing.
    ///
    /// Subsequent `MATCH (a:Entity {entity_id: ...})` then failed
    /// because the anchor scan over entity_store had no row to bind
    /// to — even though the typed_edges row + adjacency entries had
    /// been written successfully.
    ///
    /// This test asserts that a key-only vertex MERGE persists the
    /// liveness row to the scoped vertex table.
    #[tokio::test]
    async fn execute_merge_key_only_scoped_vertex_persists_liveness_row() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());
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
            .unwrap(),
        );
        let auth = ferrosa_schema::auth::role::AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        };
        let user_ks = ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
            name: "agent_memory".to_string(),
            durable_writes: true,
            replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: HashMap::from([("replication_factor".to_string(), "1".to_string())]),
            },
        };
        schema.create_keyspace(user_ks.clone(), &auth).unwrap();
        schema
            .create_keyspace(
                ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
                    name: adjacency_keyspace_name("agent_memory"),
                    ..user_ks
                },
                &auth,
            )
            .unwrap();

        let mut entity_meta = scoped_entity_meta();
        entity_meta
            .extensions
            .insert("graph.type".to_string(), "vertex".to_string());
        entity_meta
            .extensions
            .insert("graph.label".to_string(), "Entity".to_string());
        let adjacency_meta = adjacency_table_metadata("agent_memory");
        schema.create_table(entity_meta.clone(), &auth).unwrap();
        schema.create_table(adjacency_meta.clone(), &auth).unwrap();
        storage
            .register_table(entity_meta.to_storage_schema())
            .unwrap();
        storage
            .register_table(adjacency_meta.to_storage_schema())
            .unwrap();

        let tenant_id = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let session_id = uuid::Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let entity_id = uuid::Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();

        // Crucially: do NOT pre-write the entity row. The MERGE
        // should create it.
        let merges = vec![MergeOp {
            var: Some("a".to_string()),
            table: crate::planner::ResolvedTable {
                keyspace: "agent_memory".to_string(),
                table: "entity_store".to_string(),
                label: "Entity".to_string(),
                graph_type: "vertex".to_string(),
            },
            match_props: vec![
                (
                    "tenant_id".to_string(),
                    Expr::Literal(Literal::String(tenant_id.to_string())),
                ),
                (
                    "session_id".to_string(),
                    Expr::Literal(Literal::String(session_id.to_string())),
                ),
                (
                    "entity_id".to_string(),
                    Expr::Literal(Literal::String(entity_id.to_string())),
                ),
            ],
            create_props: vec![],
            src_match_props: None,
            src_var: None,
            dst_match_props: None,
            dst_var: None,
        }];

        let write_path = ferrosa_cluster::write_path::WritePath::direct(Arc::clone(&storage));
        execute_merge(
            &write_path,
            &merges,
            &[],
            None,
            &GraphEngineConfig::default(),
            Instant::now(),
            Some(&schema),
        )
        .await
        .unwrap();

        // The MERGE must persist a row in entity_store: PK =
        // (tenant_id, session_id), CK = entity_id. A subsequent
        // MATCH over entity_store needs to find this row by
        // scanning the partition and matching the clustering key.
        let entity_tid = TableId::new("agent_memory", "entity_store");
        let partition_key = encode_partition_components(&[
            tenant_id.as_bytes().to_vec(),
            session_id.as_bytes().to_vec(),
        ]);
        let expected_clustering = encode_clustering_components(&[entity_id.as_bytes().to_vec()]);

        let partition = write_path
            .read(
                &entity_tid,
                &DecoratedKey::new(PartitionKey::new(partition_key)),
            )
            .await
            .unwrap()
            .expect(
                "MERGE on key-only scoped vertex must persist the liveness row \
                 — without this, MATCH on a freshly-merged entity_id finds nothing",
            );

        let row = partition
            .rows
            .iter()
            .find(|row| row.clustering == expected_clustering)
            .expect(
                "merged row must exist with the requested clustering key \
                 (entity_id) — the create arm did not run",
            );

        // Liveness row: no cell payloads required, just the
        // primary_key_liveness marker.
        assert!(
            row.primary_key_liveness.timestamp > 0,
            "merged liveness row must have a non-zero timestamp"
        );
    }

    #[tokio::test]
    async fn execute_virtual_table_anchor_returns_rows() {
        let registry = VirtualTableRegistry::new();
        let vtable = Arc::new(TestVirtualTable {
            table_name: "connections".to_string(),
            ks: "system_observability".to_string(),
            cols: vec![
                VirtualColumnDef {
                    name: "peer_address".to_string(),
                    data_type: DataType::Text,
                },
                VirtualColumnDef {
                    name: "state".to_string(),
                    data_type: DataType::Text,
                },
            ],
            rows: vec![
                VirtualRow {
                    cells: vec![
                        CellValue::live(b"10.0.0.1".to_vec(), 1000),
                        CellValue::live(b"ready".to_vec(), 1000),
                    ],
                },
                VirtualRow {
                    cells: vec![
                        CellValue::live(b"10.0.0.2".to_vec(), 1000),
                        CellValue::live(b"startup".to_vec(), 1000),
                    ],
                },
            ],
        });
        registry.register(vtable);

        let plan = virtual_anchor_plan(
            "system_observability",
            "connections",
            &[("n", "peer_address"), ("n", "state")],
        );

        // Create a dummy storage engine for the call (won't be used).
        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());

        let config = GraphEngineConfig::default();
        let wp = WritePath::direct(storage);
        let result = execute(
            plan,
            &wp,
            "system_observability",
            &config,
            Some(&registry),
            None,
        )
        .await
        .unwrap();

        assert_eq!(result.columns, vec!["n.peer_address", "n.state"]);
        assert_eq!(result.rows.len(), 2);
        assert_eq!(
            result.rows[0],
            vec![
                serde_json::Value::String("10.0.0.1".to_string()),
                serde_json::Value::String("ready".to_string()),
            ]
        );
        assert_eq!(
            result.rows[1],
            vec![
                serde_json::Value::String("10.0.0.2".to_string()),
                serde_json::Value::String("startup".to_string()),
            ]
        );
        assert_eq!(result.stats.vertices_read, 2);
    }

    #[tokio::test]
    async fn execute_virtual_table_missing_column_returns_null() {
        let registry = VirtualTableRegistry::new();
        let vtable = Arc::new(TestVirtualTable {
            table_name: "connections".to_string(),
            ks: "system_observability".to_string(),
            cols: vec![VirtualColumnDef {
                name: "peer_address".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::live(b"10.0.0.1".to_vec(), 1000)],
            }],
        });
        registry.register(vtable);

        // Request a column that doesn't exist in the virtual table.
        let plan = virtual_anchor_plan(
            "system_observability",
            "connections",
            &[("n", "peer_address"), ("n", "nonexistent")],
        );

        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());

        let config = GraphEngineConfig::default();
        let wp = WritePath::direct(storage);
        let result = execute(
            plan,
            &wp,
            "system_observability",
            &config,
            Some(&registry),
            None,
        )
        .await
        .unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0][0],
            serde_json::Value::String("10.0.0.1".to_string())
        );
        assert_eq!(result.rows[0][1], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn execute_virtual_table_tombstone_returns_null() {
        let registry = VirtualTableRegistry::new();
        let vtable = Arc::new(TestVirtualTable {
            table_name: "test_table".to_string(),
            ks: "system_observability".to_string(),
            cols: vec![VirtualColumnDef {
                name: "val".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![VirtualRow {
                cells: vec![CellValue::tombstone(1000, 1700000000)],
            }],
        });
        registry.register(vtable);

        let plan = virtual_anchor_plan("system_observability", "test_table", &[("n", "val")]);

        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());

        let config = GraphEngineConfig::default();
        let wp = WritePath::direct(storage);
        let result = execute(
            plan,
            &wp,
            "system_observability",
            &config,
            Some(&registry),
            None,
        )
        .await
        .unwrap();

        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], serde_json::Value::Null);
    }

    #[tokio::test]
    async fn execute_virtual_table_empty_returns_no_rows() {
        let registry = VirtualTableRegistry::new();
        let vtable = Arc::new(TestVirtualTable {
            table_name: "empty_table".to_string(),
            ks: "system_observability".to_string(),
            cols: vec![VirtualColumnDef {
                name: "val".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![],
        });
        registry.register(vtable);

        let plan = virtual_anchor_plan("system_observability", "empty_table", &[("n", "val")]);

        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());

        let config = GraphEngineConfig::default();
        let wp = WritePath::direct(storage);
        let result = execute(
            plan,
            &wp,
            "system_observability",
            &config,
            Some(&registry),
            None,
        )
        .await
        .unwrap();

        assert!(result.rows.is_empty());
        assert_eq!(result.stats.vertices_read, 0);
    }

    #[tokio::test]
    async fn execute_unregistered_physical_table_propagates_storage_error() {
        let registry = VirtualTableRegistry::new();
        let plan = virtual_anchor_plan("social", "person_v", &[("n", "name")]);
        let tmp = tempfile::tempdir().unwrap();
        let wp = WritePath::direct(test_storage_engine(tmp.path()));
        let result = execute(
            plan,
            &wp,
            "social",
            &GraphEngineConfig::default(),
            Some(&registry),
            None,
        )
        .await;
        assert!(matches!(result, Err(crate::error::GraphError::Storage(_))));
    }

    #[tokio::test]
    async fn execute_non_virtual_table_falls_through_to_storage() {
        // When virtual tables registry exists but table is NOT registered,
        // execution should fall through to the normal storage path.
        let registry = VirtualTableRegistry::new();
        // Don't register any virtual tables.

        let plan = virtual_anchor_plan("social", "person_v", &[("n", "name")]);

        let (_tmp, wp) = registered_empty_test_write_path();

        let config = GraphEngineConfig::default();
        // The physical table exists; only the virtual registry entry is absent.
        let result = execute(plan, &wp, "social", &config, Some(&registry), None)
            .await
            .unwrap();
        assert!(result.rows.is_empty());
    }

    #[tokio::test]
    async fn execute_without_virtual_registry_falls_through() {
        // When no virtual table registry is provided, execute normally.
        let plan = virtual_anchor_plan("social", "person_v", &[("n", "name")]);

        let (_tmp, wp) = registered_empty_test_write_path();

        let config = GraphEngineConfig::default();
        let result = execute(plan, &wp, "social", &config, None, None)
            .await
            .unwrap();
        assert!(result.rows.is_empty());
    }
    /// Register social.person_v the way the catalog names it: the storage
    /// schema TableMetadata::to_storage_schema() emits for the fixture's
    /// person_v (id uuid partition key; regular age int and name text,
    /// which that function sorts by Cassandra's column-name comparator). The
    /// id/gc-grace extension keys are omitted: they do not affect a read.
    fn register_social_person_v(storage: &ferrosa_storage::StorageEngine) {
        use ferrosa_common::schema::ColumnDefinition;
        storage
            .register_table(TableSchema {
                keyspace: "social".to_string(),
                table: "person_v".to_string(),
                key_type: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![
                    ColumnDefinition {
                        name: "age".to_string(),
                        type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                    },
                    ColumnDefinition {
                        name: "name".to_string(),
                        type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                    },
                ],
                extensions: HashMap::new(),
            })
            .unwrap();
    }

    /// An anchor scan must propagate a missing-table error without
    /// implicitly registering the table. Once the empty table is registered,
    /// the same query must succeed with zero rows.

    #[tokio::test]
    async fn anchor_scan_of_social_person_v_fails_unregistered_and_succeeds_once_registered() {
        use ferrosa_common::Error;
        use ferrosa_storage::TableId;
        use futures::StreamExt as _;

        // The plan's table is not guessed here: Person (vertex) maps to
        // person_v through the same function production uses to name a
        // label's backing table.
        let derived = crate::planner::implicit::table_name_for_label(
            "Person",
            crate::planner::implicit::LabelKind::Vertex,
        )
        .expect("a valid label maps to a table name");
        assert_eq!(derived, "person_v", "label -> table derivation");

        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());
        let config = GraphEngineConfig::default();
        let table_id = TableId::new("social", derived.as_str());

        // (1) BEFORE: the catalog names this table; storage has never heard of
        //     it. Nothing in this fixture registers it.
        assert!(
            storage.table_schema(&table_id).is_none(),
            "precondition: nothing registered social.person_v"
        );

        // (2) The typed cause at the STORAGE boundary: table-absent is one
        //     Err item, never an empty stream.
        let mut engine_stream = storage.range_iter(&table_id, None, None);
        let first = engine_stream
            .next()
            .await
            .expect("the missing-table scan yields exactly one item");
        match first.map_err(Error::into_kind) {
            Err(ferrosa_common::ErrorKind::NoSuchTable { table }) => {
                assert_eq!(table, "social.person_v", "the error names the plan's table");
            }
            other => panic!("expected Error::NoSuchTable, got {other:?}"),
        }
        assert!(
            engine_stream.next().await.is_none(),
            "the missing-table stream ends after its single error item"
        );

        // (3) The same cause through the executor the failing test drives, and
        //     the exact payload GitHub CI reported. The graph bridge flattens
        //     the typed cause into InvalidData (ferrosa-graph/src/error.rs:69),
        //     which is why CI reads like a storage-data bug.
        let wp = WritePath::direct(Arc::clone(&storage));
        let err = execute(
            virtual_anchor_plan("social", "person_v", &[("n", "name")]),
            &wp,
            "social",
            &config,
            None,
            None,
        )
        .await
        .expect_err("an unregistered anchor table must fail the scan");
        match &err {
            crate::error::GraphError::Storage(storage_error) => match storage_error.kind() {
                ferrosa_common::ErrorKind::InvalidData(msg) => assert!(
                    msg.contains("storage: table not registered: social.person_v"),
                    "unexpected message: {msg}"
                ),
                other => panic!("expected InvalidData, got {other:?}"),
            },
            other => panic!("expected GraphError::Storage(InvalidData(..)), got {other:?}"),
        }

        // (4) A read must not repair the miss behind our back.
        assert!(
            storage.table_schema(&table_id).is_none(),
            "a scan must never register a table as a side effect"
        );

        // (5) AFTER: register that one table. Engine, plan, config and write
        //     path are all the same objects as above.
        register_social_person_v(&storage);
        assert!(
            storage.table_schema(&table_id).is_some(),
            "registration must be visible to the engine"
        );

        // (6) The IDENTICAL call now succeeds with zero rows, so registration
        //     is the only changed variable — it is the cause of (2) and (3).
        let result = execute(
            virtual_anchor_plan("social", "person_v", &[("n", "name")]),
            &wp,
            "social",
            &config,
            None,
            None,
        )
        .await
        .expect("a registered empty table scans as zero rows, not an error");
        assert!(
            result.rows.is_empty(),
            "an empty registered table must yield no rows, got {}",
            result.rows.len()
        );
    }

    #[tokio::test]
    async fn execute_virtual_table_returns_every_row() {
        let registry = VirtualTableRegistry::new();
        // Create a virtual table with many rows.
        let rows: Vec<VirtualRow> = (0..100)
            .map(|i| VirtualRow {
                cells: vec![CellValue::live(format!("row_{i}").into_bytes(), 1000)],
            })
            .collect();

        let vtable = Arc::new(TestVirtualTable {
            table_name: "big_table".to_string(),
            ks: "system_observability".to_string(),
            cols: vec![VirtualColumnDef {
                name: "val".to_string(),
                data_type: DataType::Text,
            }],
            rows,
        });
        registry.register(vtable);

        let plan = virtual_anchor_plan("system_observability", "big_table", &[("n", "val")]);

        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());

        // A low `max_result_rows` must NOT shorten the answer. It used to:
        // the projection loop broke at this value after `read(None)` had
        // already materialised every row, so it discarded answers without
        // saving anything.
        let config = GraphEngineConfig {
            max_result_rows: 5,
            ..Default::default()
        };

        let wp = WritePath::direct(storage);
        let result = execute(
            plan,
            &wp,
            "system_observability",
            &config,
            Some(&registry),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            result.rows.len(),
            100,
            "every row in the virtual table is an answer; `max_result_rows` \
             must not silently drop 95 of them"
        );
    }

    #[test]
    fn cell_value_to_json_utf8() {
        let cell = CellValue::live(b"hello".to_vec(), 1000);
        let json = cell_value_to_json(&cell);
        assert_eq!(json, serde_json::Value::String("hello".to_string()));
    }

    #[test]
    fn cell_value_to_json_non_utf8_hex() {
        let cell = CellValue::live(vec![0xFF, 0xFE], 1000);
        let json = cell_value_to_json(&cell);
        assert_eq!(json, serde_json::Value::String("fffe".to_string()));
    }

    #[test]
    fn cell_value_to_json_tombstone() {
        let cell = CellValue::tombstone(1000, 1700000000);
        let json = cell_value_to_json(&cell);
        assert_eq!(json, serde_json::Value::Null);
    }

    /// Helper to create a StorageEngine for tests using a temp directory.
    fn test_storage_engine(dir: &std::path::Path) -> Arc<ferrosa_storage::StorageEngine> {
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
        Arc::new(ferrosa_storage::StorageEngine::new(config, None).unwrap())
    }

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

    #[test]
    fn graph_replication_strategy_defaults_to_rf1_without_schema() {
        let strategy = graph_replication_strategy(None, "agent_memory").unwrap();
        match strategy {
            ReplicationStrategy::Simple { replication_factor } => {
                assert_eq!(replication_factor, 1);
            }
            other => panic!("expected SimpleStrategy fallback, got {other:?}"),
        }
    }

    #[test]
    fn graph_replication_strategy_uses_keyspace_replication() {
        use ferrosa_schema::metadata::keyspace::ReplicationParams;
        use ferrosa_schema::KeyspaceMetadata;

        let schema = test_schema();
        schema
            .create_keyspace_internal(KeyspaceMetadata {
                name: "agent_memory".into(),
                durable_writes: true,
                replication: ReplicationParams {
                    strategy: "SimpleStrategy".into(),
                    options: [("replication_factor".into(), "3".into())].into(),
                },
            })
            .unwrap();

        let strategy = graph_replication_strategy(Some(&schema), "agent_memory").unwrap();
        match strategy {
            ReplicationStrategy::Simple { replication_factor } => {
                assert_eq!(replication_factor, 3);
            }
            other => panic!("expected SimpleStrategy, got {other:?}"),
        }
    }

    #[test]
    fn extract_neighbor_id_basic() {
        // Build a clustering key: direction=0, label="KNOWS", neighbor_id=[1,2,3]
        let label = b"KNOWS";
        let neighbor = vec![1u8, 2, 3];
        let mut clustering = Vec::new();
        clustering.extend_from_slice(&1u16.to_be_bytes()); // direction component len
        clustering.push(0u8); // direction OUT
        clustering.extend_from_slice(&(label.len() as u16).to_be_bytes());
        clustering.extend_from_slice(label);
        clustering.extend_from_slice(&(neighbor.len() as u16).to_be_bytes());
        clustering.extend_from_slice(&neighbor);

        let result = extract_neighbor_id(&clustering, None);
        assert_eq!(result, Some(vec![1, 2, 3]));
    }

    #[test]
    fn extract_neighbor_id_with_matching_label() {
        let label = b"KNOWS";
        let neighbor = vec![4u8, 5, 6];
        let mut clustering = Vec::new();
        clustering.extend_from_slice(&1u16.to_be_bytes());
        clustering.push(0u8);
        clustering.extend_from_slice(&(label.len() as u16).to_be_bytes());
        clustering.extend_from_slice(label);
        clustering.extend_from_slice(&(neighbor.len() as u16).to_be_bytes());
        clustering.extend_from_slice(&neighbor);

        let result = extract_neighbor_id(&clustering, Some("KNOWS"));
        assert_eq!(result, Some(vec![4, 5, 6]));
    }

    #[test]
    fn extract_neighbor_id_case_insensitive_label() {
        let label = b"KNOWS";
        let neighbor = vec![7u8, 8];
        let mut clustering = Vec::new();
        clustering.extend_from_slice(&1u16.to_be_bytes());
        clustering.push(0u8);
        clustering.extend_from_slice(&(label.len() as u16).to_be_bytes());
        clustering.extend_from_slice(label);
        clustering.extend_from_slice(&(neighbor.len() as u16).to_be_bytes());
        clustering.extend_from_slice(&neighbor);

        let result = extract_neighbor_id(&clustering, Some("knows"));
        assert_eq!(result, Some(vec![7, 8]));
    }

    #[test]
    fn extract_neighbor_id_wrong_label_returns_none() {
        let label = b"KNOWS";
        let neighbor = vec![1u8];
        let mut clustering = Vec::new();
        clustering.extend_from_slice(&1u16.to_be_bytes());
        clustering.push(0u8);
        clustering.extend_from_slice(&(label.len() as u16).to_be_bytes());
        clustering.extend_from_slice(label);
        clustering.extend_from_slice(&(neighbor.len() as u16).to_be_bytes());
        clustering.extend_from_slice(&neighbor);

        let result = extract_neighbor_id(&clustering, Some("WORKS_AT"));
        assert_eq!(result, None);
    }

    #[test]
    fn extract_neighbor_id_too_short() {
        let result = extract_neighbor_id(&[0, 0], None);
        assert_eq!(result, None);
    }

    #[test]
    fn extract_neighbor_id_empty_label_and_id() {
        // [u16 1][1B direction=0][u16 0][u16 0]
        let clustering = vec![0u8, 1, 0, 0, 0, 0, 0];
        let result = extract_neighbor_id(&clustering, None);
        assert_eq!(result, Some(vec![]));
    }

    #[test]
    fn check_timeout_not_expired() {
        let start = Instant::now();
        let timeout = Duration::from_secs(10);
        assert!(check_timeout(start, timeout).is_ok());
    }

    #[test]
    fn check_timeout_expired() {
        // Use a zero timeout to ensure it's always expired.
        let start = Instant::now() - Duration::from_secs(1);
        let timeout = Duration::from_millis(0);
        let result = check_timeout(start, timeout);
        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), GraphError::Timeout));
    }

    #[test]
    fn expr_to_column_name_property() {
        let name = expr_to_column_name(&Expr::Property {
            var: "n".into(),
            name: "age".into(),
        });
        assert_eq!(name, "n.age");
    }

    #[test]
    fn expr_to_column_name_var() {
        let name = expr_to_column_name(&Expr::Var("n".into()));
        assert_eq!(name, "n");
    }

    #[test]
    fn expr_to_column_name_other() {
        let name = expr_to_column_name(&Expr::Literal(crate::parser::Literal::Integer(42)));
        assert_eq!(name, "?");
    }

    #[test]
    fn config_defaults() {
        let config = GraphEngineConfig::default();
        assert_eq!(config.query_timeout, Duration::from_secs(30));
        assert_eq!(config.max_result_rows, 10_000);
        assert_eq!(config.max_fan_out_per_hop, 10_000);
    }

    #[test]
    fn sort_rows_ascending() {
        let columns = vec!["name".to_string()];
        let order_by = vec![crate::parser::OrderItem {
            expr: Expr::Var("name".into()),
            direction: SortDir::Asc,
        }];

        let mut rows = vec![
            vec![serde_json::Value::String("Charlie".into())],
            vec![serde_json::Value::String("Alice".into())],
            vec![serde_json::Value::String("Bob".into())],
        ];

        sort_rows(&mut rows, &columns, &order_by);

        assert_eq!(rows[0][0], serde_json::Value::String("Alice".into()));
        assert_eq!(rows[1][0], serde_json::Value::String("Bob".into()));
        assert_eq!(rows[2][0], serde_json::Value::String("Charlie".into()));
    }

    #[test]
    fn sort_rows_descending() {
        let columns = vec!["name".to_string()];
        let order_by = vec![crate::parser::OrderItem {
            expr: Expr::Var("name".into()),
            direction: SortDir::Desc,
        }];

        let mut rows = vec![
            vec![serde_json::Value::String("Alice".into())],
            vec![serde_json::Value::String("Charlie".into())],
            vec![serde_json::Value::String("Bob".into())],
        ];

        sort_rows(&mut rows, &columns, &order_by);

        assert_eq!(rows[0][0], serde_json::Value::String("Charlie".into()));
        assert_eq!(rows[1][0], serde_json::Value::String("Bob".into()));
        assert_eq!(rows[2][0], serde_json::Value::String("Alice".into()));
    }

    #[test]
    fn hex_error_text_matches_hex_display_for_every_variant() {
        let errors = [
            hex::FromHexError::InvalidHexCharacter { c: 'g', index: 3 },
            hex::FromHexError::OddLength,
            hex::FromHexError::InvalidStringLength,
        ];
        for error in errors {
            assert_eq!(hex_error_text(&error), error.to_string());
        }
        // And the decode path really reports it.
        let Err(GraphError::Internal(msg)) = decode_storage_hex("abc", "key") else {
            panic!("odd-length hex must fail loud");
        };
        assert_eq!(msg, "invalid hex storage key: Odd number of digits");
    }

    #[test]
    fn compare_json_values_nulls_sort_first() {
        let result = compare_json_values(
            Some(&serde_json::Value::Null),
            Some(&serde_json::Value::String("a".into())),
        );
        assert_eq!(result, std::cmp::Ordering::Less);
    }

    #[test]
    fn compare_json_values_numbers() {
        let result =
            compare_json_values(Some(&serde_json::json!(10)), Some(&serde_json::json!(20)));
        assert_eq!(result, std::cmp::Ordering::Less);
    }

    /// UNWIND's unsorted path now projects through a `RowStream` and applies
    /// LIMIT as `take(k)` (t_4ce82a3e increment 2). This drives the real
    /// executor fn to prove the conversion preserves behavior: LIMIT yields
    /// exactly k rows, in list order, and the un-limited query returns all.
    #[tokio::test]
    async fn unwind_streaming_limit_yields_exactly_k_rows_in_order() {
        use crate::parser::{Expr, Literal, ReturnClause, ReturnItem};

        let list = Expr::List(
            (1..=5)
                .map(|i| Expr::Literal(Literal::Integer(i * 10)))
                .collect(),
        );
        let items = vec![ReturnItem {
            expr: Expr::Var("x".to_string()),
            alias: None,
        }];

        let limited = ReturnClause {
            items: items.clone(),
            distinct: false,
            order_by: Vec::new(),
            skip: 0,
            limit: Some(2),
        };
        let (_columns, rows, _stats) =
            execute_unwind(&list, "x", None, limited, Instant::now()).expect("unwind with limit");
        assert_eq!(
            crate::executor::stream::collect_rows(rows).await.unwrap(),
            vec![vec![serde_json::json!(10)], vec![serde_json::json!(20)]],
            "LIMIT 2 must yield the first two list elements, in order"
        );

        let unlimited = ReturnClause {
            items,
            distinct: false,
            order_by: Vec::new(),
            skip: 0,
            limit: None,
        };
        let (_columns, rows, _stats) = execute_unwind(&list, "x", None, unlimited, Instant::now())
            .expect("unwind without limit");
        assert_eq!(
            crate::executor::stream::collect_rows(rows)
                .await
                .unwrap()
                .len(),
            5,
            "no LIMIT must yield every element"
        );
    }

    #[test]
    fn limit_truncates_rows() {
        // Build a mock result with 5 rows and apply a limit of 3.
        let mut rows: Vec<Vec<serde_json::Value>> = (0..5)
            .map(|i| vec![serde_json::Value::String(format!("row_{i}"))])
            .collect();

        let limit: i64 = 3;
        rows.truncate(limit as usize);

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][0], serde_json::Value::String("row_0".into()));
        assert_eq!(rows[2][0], serde_json::Value::String("row_2".into()));
    }

    #[test]
    fn literal_to_bytes_string() {
        let bytes = literal_to_bytes(&crate::parser::Literal::String("hello".into()));
        assert_eq!(bytes, b"hello");
    }

    #[test]
    fn literal_to_bytes_integer() {
        let bytes = literal_to_bytes(&crate::parser::Literal::Integer(42));
        assert_eq!(bytes, 42_i64.to_be_bytes().to_vec());
    }

    #[test]
    fn literal_to_bytes_null() {
        let bytes = literal_to_bytes(&crate::parser::Literal::Null);
        assert!(bytes.is_empty());
    }

    #[tokio::test]
    async fn execute_aggregate_count() {
        // Test end-to-end aggregation: count over a virtual table.
        let registry = VirtualTableRegistry::new();
        let vtable = Arc::new(TestVirtualTable {
            table_name: "person_v".to_string(),
            ks: "social".to_string(),
            cols: vec![VirtualColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![
                VirtualRow {
                    cells: vec![CellValue::live(b"Alice".to_vec(), 1000)],
                },
                VirtualRow {
                    cells: vec![CellValue::live(b"Bob".to_vec(), 1000)],
                },
                VirtualRow {
                    cells: vec![CellValue::live(b"Charlie".to_vec(), 1000)],
                },
            ],
        });
        registry.register(vtable);

        use crate::planner::logical::ResolvedTable;
        use crate::planner::physical::{AggregateProjection, Anchor};

        // The outer return clause has count(*) — no specific column arg.
        let outer_return_clause = ReturnClause {
            distinct: false,
            items: vec![crate::parser::ReturnItem {
                expr: Expr::Function {
                    name: "count".to_string(),
                    args: vec![],
                },
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        };

        // The inner Expand uses Var("*") as a sentinel (the planner rewrites
        // count() with no args into Var("*")). We return the anchor variable
        // so each virtual table row produces one output row.
        let inner_return_clause = ReturnClause {
            distinct: false,
            items: vec![crate::parser::ReturnItem {
                expr: Expr::Var("*".to_string()),
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        };

        let inner_expand = PhysicalPlan::Expand {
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
            return_clause: inner_return_clause,
        };

        let agg_plan = PhysicalPlan::Aggregate {
            inner: Box::new(inner_expand),
            group_keys: vec![],
            projections: vec![AggregateProjection::AggregateFunc {
                name: "count".to_string(),
                arg: Expr::Var("*".to_string()),
                distinct: false,
            }],
            return_clause: outer_return_clause,
        };

        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());

        let config = GraphEngineConfig::default();
        let wp = WritePath::direct(storage);
        let result = execute(agg_plan, &wp, "social", &config, Some(&registry), None)
            .await
            .unwrap();

        assert_eq!(result.columns, vec!["count(*)"]);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], serde_json::json!(3u64));
    }

    #[test]
    fn graph_write_consistency_is_quorum() {
        assert_eq!(graph_write_consistency(), ConsistencyLevel::Quorum);
    }

    /// Mirrors the ferrosa-memory `co_occurs_with` schema after migrations
    /// 003 (create), 010 (add strength + last_reinforced), and 031 (add
    /// first_seen). All regular columns have position=0 because both CQL
    /// CREATE TABLE and ALTER TABLE ADD pin them to 0 in the live registry
    /// (router.rs:4300, router.rs:4572).
    fn co_occurs_with_meta_after_alters() -> TableMetadata {
        let mut columns = IndexMap::new();
        columns.insert(
            "entity_a".to_string(),
            test_column(
                "entity_a",
                ColumnKind::PartitionKey,
                0,
                "uuid",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "entity_b".to_string(),
            test_column(
                "entity_b",
                ColumnKind::Clustering,
                0,
                "uuid",
                ClusteringOrder::Asc,
            ),
        );
        columns.insert(
            "session_id".to_string(),
            test_column(
                "session_id",
                ColumnKind::Regular,
                0,
                "uuid",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "tenant_id".to_string(),
            test_column(
                "tenant_id",
                ColumnKind::Regular,
                0,
                "uuid",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "created_at".to_string(),
            test_column(
                "created_at",
                ColumnKind::Regular,
                0,
                "timestamp",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "strength".to_string(),
            test_column(
                "strength",
                ColumnKind::Regular,
                0,
                "float",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "last_reinforced".to_string(),
            test_column(
                "last_reinforced",
                ColumnKind::Regular,
                0,
                "timestamp",
                ClusteringOrder::None,
            ),
        );
        columns.insert(
            "first_seen".to_string(),
            test_column(
                "first_seen",
                ColumnKind::Regular,
                0,
                "timestamp",
                ClusteringOrder::None,
            ),
        );
        TableMetadata {
            keyspace: "agent_memory".to_string(),
            name: "co_occurs_with".to_string(),
            id: uuid::Uuid::new_v4(),
            columns,
            partition_key: vec!["entity_a".to_string()],
            clustering_key: vec![("entity_b".to_string(), ClusteringOrder::Asc)],
            params: TableParams::default(),
            flags: HashSet::from([TableFlag::Compound]),
            extensions: HashMap::from([
                ("graph.type".to_string(), "edge".to_string()),
                ("graph.label".to_string(), "CO_OCCURS_WITH".to_string()),
                ("graph.source".to_string(), "entity_a".to_string()),
                ("graph.target".to_string(), "entity_b".to_string()),
                ("graph.source_label".to_string(), "Entity".to_string()),
                ("graph.target_label".to_string(), "Entity".to_string()),
            ]),
            is_system: false,
        }
    }

    /// Repro for ferrosa-memory PR#4 cluster-int failure: when a partial SET
    /// (e.g. only `r.strength`) is encoded by `build_schema_aware_merge_shape`,
    /// every produced cell `(col_idx, bytes)` must be decodable by the
    /// receiver as `regular_columns[col_idx]` in the same TableMetadata's
    /// `to_storage_schema()`. Otherwise replicas reject the
    /// MutationForward with `expects N raw bytes but value provided M`.
    #[test]
    fn merge_write_shape_cell_indices_match_storage_schema_regular_columns() {
        use ferrosa_common::schema::{fixed_width_for_marshal_type, validate_cell_bytes};

        let meta = co_occurs_with_meta_after_alters();
        let storage_schema = meta.to_storage_schema();

        // Build a live Schema and register the keyspace + table so that
        // build_schema_aware_merge_shape can resolve it via Schema::snapshot.
        let schema = Schema::new(ferrosa_schema::SchemaConfig {
            hasher: ferrosa_schema::PasswordHasher::Bcrypt { cost: 4 },
            password_policy: ferrosa_schema::PasswordPolicy::permissive(),
            auth_method: ferrosa_schema::AuthMethod::Password,
            rate_limit: ferrosa_schema::RateLimitConfig::default(),
            audit_sink: Box::new(ferrosa_schema::TestAuditSink::new()),
            secrets: Box::new(ferrosa_schema::EnvSecretsProvider),
            mode: ferrosa_schema::DeploymentMode::Development,
        })
        .unwrap();
        let auth = ferrosa_schema::auth::role::AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        };
        schema
            .create_keyspace(
                ferrosa_schema::metadata::keyspace::KeyspaceMetadata {
                    name: meta.keyspace.clone(),
                    durable_writes: true,
                    replication: ferrosa_schema::metadata::keyspace::ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: HashMap::from([(
                            "replication_factor".to_string(),
                            "1".to_string(),
                        )]),
                    },
                },
                &auth,
            )
            .unwrap();
        // CO_OCCURS_WITH's graph.source_label points at "Entity"; the
        // validator requires the vertex label to already exist.
        let mut entity_meta = scoped_entity_meta();
        entity_meta
            .extensions
            .insert("graph.type".to_string(), "vertex".to_string());
        entity_meta
            .extensions
            .insert("graph.label".to_string(), "Entity".to_string());
        schema.create_table(entity_meta, &auth).unwrap();
        schema.create_table(meta.clone(), &auth).unwrap();

        // Mirror the warm-up probe query:
        //   MERGE (a)-[r:CO_OCCURS_WITH {tenant_id, session_id}]->(b)
        //   SET r.strength = 0.5 RETURN r
        let tenant = Expr::Literal(Literal::String(
            "00000000-0000-0000-0000-000000000001".to_string(),
        ));
        let session = Expr::Literal(Literal::String(
            "11111111-1111-1111-1111-111111111111".to_string(),
        ));
        let entity_a = Expr::Literal(Literal::String(
            "22222222-2222-2222-2222-222222222222".to_string(),
        ));
        let entity_b = Expr::Literal(Literal::String(
            "33333333-3333-3333-3333-333333333333".to_string(),
        ));

        let op = MergeOp {
            var: Some("r".to_string()),
            table: crate::planner::ResolvedTable {
                keyspace: meta.keyspace.clone(),
                table: meta.name.clone(),
                label: "CO_OCCURS_WITH".to_string(),
                graph_type: "edge".to_string(),
            },
            match_props: vec![
                ("tenant_id".to_string(), tenant.clone()),
                ("session_id".to_string(), session.clone()),
            ],
            create_props: vec![],
            src_match_props: Some(vec![("entity_a".to_string(), entity_a)]),
            src_var: Some("a".to_string()),
            dst_match_props: Some(vec![("entity_b".to_string(), entity_b)]),
            dst_var: Some("b".to_string()),
        };

        let set_props = vec![("strength".to_string(), Expr::Literal(Literal::Float(0.5)))];

        let shape = build_schema_aware_merge_shape(&op, &set_props, Some(&schema), 1000)
            .expect("build_schema_aware_merge_shape ok")
            .expect("schema-aware shape produced");

        // For each cell the encoder emits, the receiver maps col_idx → name
        // and runs validate_cell_bytes against the column's marshal type.
        // If our cell_idx and storage_schema.regular_columns ordering drift,
        // this is where the live cluster sees:
        //   "TimestampType expects 8 raw bytes but value provided 4".
        let static_count = storage_schema.static_columns.len();
        for (col_idx, cell) in &shape.create_cells {
            let Some(bytes) = &cell.value else { continue };
            let idx = *col_idx as usize;
            assert!(
                idx >= static_count,
                "encoder used static-column slot {idx} but co_occurs_with has no statics"
            );
            let regular_idx = idx - static_count;
            let column = storage_schema
                .regular_columns
                .get(regular_idx)
                .unwrap_or_else(|| {
                    panic!(
                        "cell col_idx={col_idx} out of range for {} regular columns",
                        storage_schema.regular_columns.len()
                    )
                });
            // The receiver only knows column.type_name, so any drift between
            // encoder ordering (IndexMap iteration) and storage ordering
            // (position-stable-sort in to_storage_schema) surfaces as
            // bytes.len() vs the type's fixed width.
            if let Err(reason) = validate_cell_bytes(&column.type_name, bytes) {
                let expected = fixed_width_for_marshal_type(&column.type_name)
                    .map(|n| n.to_string())
                    .unwrap_or_else(|| "variable".to_string());
                panic!(
                    "encoder produced cell col_idx={col_idx} with {} bytes for \
                     receiver-side column \"{}\" ({}, expects {} bytes): {}",
                    bytes.len(),
                    column.name,
                    column.type_name,
                    expected,
                    reason
                );
            }
            // Defensive: the cell at col_idx must be the column the encoder
            // intended (strength, in this case). If the receiver decodes
            // col_idx 3 as first_seen but the encoder meant strength, the
            // bytes/type check above already catches it — but assert the
            // identity here for clarity.
            if column.name == "strength" {
                assert_eq!(
                    bytes.len(),
                    4,
                    "strength must round-trip as f32 (4 bytes), got {}",
                    bytes.len()
                );
            }
        }

        // The encoder must populate strength somewhere — otherwise the SET
        // silently dropped the property and the test is moot.
        let mut strength_idx = None;
        for (col_idx, _) in &shape.create_cells {
            let regular_idx = *col_idx as usize - static_count;
            if let Some(c) = storage_schema.regular_columns.get(regular_idx) {
                if c.name == "strength" {
                    strength_idx = Some(*col_idx);
                    break;
                }
            }
        }
        strength_idx.expect(
            "SET r.strength must produce a cell whose col_idx maps to the strength column \
             on the receiver's TableSchema",
        );
    }

    // ---------------------------------------------------------------------
    // Streaming entry point (`execute_streaming`)
    //
    // Two obligations, one per test group:
    //   (1) a converted variant genuinely streams — see
    //       `union_all_streams_without_pulling_later_arms`;
    //   (2) EVERY variant — converted or fallback — reproduces the buffered
    //       `GraphResult` exactly, which is what `assert_streaming_matches`
    //       asserts field by field (`execution_ms` excluded: it is a wall-clock
    //       measurement, not a result value).
    // ---------------------------------------------------------------------

    fn registered_empty_test_write_path() -> (tempfile::TempDir, WritePath) {
        let tmp = tempfile::tempdir().unwrap();
        let storage = test_storage_engine(tmp.path());
        // Empty storage means a registered table with zero rows.
        // Missing-table behavior is covered by the diagnostic test.
        register_social_person_v(&storage);
        (tmp, WritePath::direct(storage))
    }

    fn return_one_plan(items: &[(&str, i64)], limit: Option<i64>) -> PhysicalPlan {
        use crate::parser::{Expr, Literal, ReturnClause, ReturnItem};
        PhysicalPlan::ReturnOnly {
            return_clause: ReturnClause {
                distinct: false,
                items: items
                    .iter()
                    .map(|(alias, value)| ReturnItem {
                        expr: Expr::Literal(Literal::Integer(*value)),
                        alias: Some((*alias).to_string()),
                    })
                    .collect(),
                order_by: vec![],
                skip: 0,
                limit,
            },
        }
    }

    /// Run `plan` through both entry points and assert the streaming one is
    /// indistinguishable from today's buffered one.
    async fn assert_streaming_matches(
        // `PhysicalPlan` is not `Clone`, and the plan is consumed by value, so
        // the caller supplies a factory that builds it once per entry point.
        build_plan: impl Fn() -> PhysicalPlan,
        keyspace: &str,
        registry: Option<&VirtualTableRegistry>,
    ) -> GraphResult {
        let (_tmp, wp) = registered_empty_test_write_path();
        let config = GraphEngineConfig::default();

        let buffered = execute(build_plan(), &wp, keyspace, &config, registry, None)
            .await
            .unwrap();

        let (columns, rows_stream, stats) =
            execute_streaming(build_plan(), &wp, keyspace, &config, registry, None)
                .await
                .unwrap();
        let rows = crate::executor::stream::collect_rows(rows_stream)
            .await
            .unwrap();

        assert_eq!(columns, buffered.columns, "columns must be identical");
        assert_eq!(rows, buffered.rows, "rows must be identical, in order");
        assert_eq!(stats.vertices_read, buffered.stats.vertices_read);
        assert_eq!(stats.edges_read, buffered.stats.edges_read);
        assert_eq!(stats.vertices_written, buffered.stats.vertices_written);
        assert_eq!(stats.vertices_deleted, buffered.stats.vertices_deleted);
        assert_eq!(stats.edges_deleted, buffered.stats.edges_deleted);

        GraphResult {
            columns,
            rows,
            stats,
        }
    }

    // --- owned-handle entry point (`execute_streaming_owned`) -------------
    //
    // The HTTP body outlives the handler frame, so it can only be fed by a
    // `RowStream<'static>`. These pin the three properties that makes possible:
    // same rows as the borrowed entry point, a stream that genuinely outlives
    // the scope that built its handles, and setup errors that still surface as
    // `Err` (so the transport can still pick an HTTP status before writing).

    fn owned_test_ctx(wp: Arc<WritePath>, keyspace: &str) -> OwnedExecCtx {
        OwnedExecCtx {
            write_path: wp,
            keyspace: keyspace.to_string(),
            config: Arc::new(GraphEngineConfig::default()),
            virtual_tables: None,
            schema: None,
        }
    }

    #[tokio::test]
    async fn owned_streaming_matches_the_borrowed_entry_point() {
        let (_tmp, wp) = registered_empty_test_write_path();
        let wp = Arc::new(wp);
        let config = GraphEngineConfig::default();
        let build = || PhysicalPlan::Union {
            arms: vec![
                return_one_plan(&[("a", 1)], None),
                return_one_plan(&[("a", 2)], None),
            ],
            all: true,
        };

        let (borrowed_cols, borrowed_stream, _) =
            execute_streaming(build(), &wp, "social", &config, None, None)
                .await
                .unwrap();
        let borrowed_rows = crate::executor::stream::collect_rows(borrowed_stream)
            .await
            .unwrap();

        let (owned_cols, owned_stream, _) =
            execute_streaming_owned(build(), owned_test_ctx(Arc::clone(&wp), "social"))
                .await
                .unwrap();
        let owned_rows = crate::executor::stream::collect_rows(owned_stream)
            .await
            .unwrap();

        assert_eq!(owned_cols, borrowed_cols);
        assert_eq!(owned_rows, borrowed_rows);
    }

    /// The whole point of the owned entry point: the returned stream is
    /// `'static`, so it can be handed to a response body that outlives the
    /// function that built the handles.
    ///
    /// The `RowStream<'static>` annotation is the real assertion — it does not
    /// compile if the stream borrows the write path, the keyspace, the config,
    /// or the schema. Draining it after the builder frame has returned proves
    /// the handles are genuinely kept alive by the stream.
    #[tokio::test]
    async fn owned_row_stream_is_static_and_outlives_its_builder() {
        async fn build_stream(wp: Arc<WritePath>) -> (Vec<String>, RowStream<'static>, QueryStats) {
            // Everything borrowed by the executor is created and dropped inside
            // this frame; only the stream escapes.
            execute_streaming_owned(
                return_one_plan(&[("a", 42)], None),
                OwnedExecCtx {
                    write_path: wp,
                    keyspace: "social".to_string(),
                    config: Arc::new(GraphEngineConfig::default()),
                    virtual_tables: None,
                    schema: None,
                },
            )
            .await
            .unwrap()
        }

        let (_tmp, wp) = registered_empty_test_write_path();
        let (columns, stream, _stats) = build_stream(Arc::new(wp)).await;
        let stream: RowStream<'static> = stream;
        assert_eq!(columns, vec!["a".to_string()]);
        assert_eq!(
            crate::executor::stream::collect_rows(stream).await.unwrap(),
            vec![vec![serde_json::json!(42)]]
        );
    }

    /// A setup failure must still come back as `Err` from the owned entry
    /// point, NOT as an error item on the stream. The transport picks its HTTP
    /// status here, before the first byte of the body is written — once the
    /// body starts there is no status left to choose.
    #[tokio::test]
    async fn owned_streaming_setup_error_surfaces_before_the_stream() {
        let (_tmp, wp) = registered_empty_test_write_path();
        let plan = PhysicalPlan::Union {
            arms: vec![
                return_one_plan(&[("a", 1)], None),
                return_one_plan(&[("b", 2)], None),
            ],
            all: true,
        };
        // `RowStream` is not `Debug`, so the Ok arm cannot be unwrapped.
        let err = match execute_streaming_owned(plan, owned_test_ctx(Arc::new(wp), "social")).await
        {
            Ok(_) => panic!("owned streaming must reject arms with mismatched columns"),
            Err(err) => err,
        };
        assert!(
            matches!(err, GraphError::Validation(ref m) if m.contains("identical columns")),
            "got {err:?}"
        );
    }

    /// Laziness survives the owned wrapper: a downstream `take(k)` still stops
    /// the chain. If the wrapper collected internally this would be the only
    /// visible symptom — the rows would be right, but every arm would run.
    #[tokio::test]
    async fn owned_streaming_take_still_short_circuits() {
        use futures::StreamExt as _;

        let (_tmp, wp) = registered_empty_test_write_path();
        let plan = PhysicalPlan::Union {
            arms: (0..64)
                .map(|i| return_one_plan(&[("a", i)], None))
                .collect(),
            all: true,
        };
        let (_columns, rows_stream, _stats) =
            execute_streaming_owned(plan, owned_test_ctx(Arc::new(wp), "social"))
                .await
                .unwrap();
        let limited: RowStream<'static> = Box::pin(rows_stream.take(2));
        assert_eq!(
            crate::executor::stream::collect_rows(limited)
                .await
                .unwrap(),
            vec![vec![serde_json::json!(0)], vec![serde_json::json!(1)]]
        );
    }

    /// An error raised MID-stream (after rows have already been yielded) must
    /// still reach the consumer as an `Err` item — never be swallowed into a
    /// short-but-successful result.
    #[tokio::test]
    async fn owned_streaming_propagates_a_mid_stream_error() {
        use futures::StreamExt as _;

        let (_tmp, wp) = registered_empty_test_write_path();
        let (_columns, rows_stream, _stats) = execute_streaming_owned(
            return_one_plan(&[("a", 1)], None),
            owned_test_ctx(Arc::new(wp), "social"),
        )
        .await
        .unwrap();

        // Splice a failure in after the real row, the way a lazily-hydrated hop
        // surfaces a storage error partway through the projection.
        let spliced: RowStream<'static> = Box::pin(rows_stream.chain(stream_error_once()));
        let mut rows = Vec::new();
        let mut seen_err = None;
        let mut spliced = spliced;
        while let Some(item) = futures::StreamExt::next(&mut spliced).await {
            match item {
                Ok(row) => rows.push(row),
                Err(e) => {
                    seen_err = Some(e);
                    break;
                }
            }
        }
        assert_eq!(rows, vec![vec![serde_json::json!(1)]]);
        assert!(
            matches!(seen_err, Some(GraphError::Internal(ref m)) if m == "mid-stream boom"),
            "the mid-stream error must reach the consumer"
        );
    }

    fn stream_error_once() -> RowStream<'static> {
        Box::pin(futures::stream::once(async {
            Err(GraphError::Internal("mid-stream boom".to_string()))
        }))
    }

    /// `UNION` (without ALL) must reach the consumer row by row: the client
    /// sees arm 1's row before arm 2 is ever projected. The second arm's
    /// projection fails, so a path that drains the union before returning
    /// (the old `collect_rows` + `retain`) fails at SETUP and the consumer
    /// never sees a row; a streamed union yields row 1 and then the error.
    #[tokio::test]
    async fn union_distinct_yields_first_row_before_later_arms_are_produced() {
        use crate::parser::{Expr, ReturnClause, ReturnItem};
        use futures::StreamExt as _;

        let (_tmp, wp) = registered_empty_test_write_path();
        let failing_arm = PhysicalPlan::ReturnOnly {
            return_clause: ReturnClause {
                distinct: false,
                items: vec![ReturnItem {
                    expr: Expr::Function {
                        name: "bogus".to_string(),
                        args: vec![],
                    },
                    alias: Some("a".to_string()),
                }],
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        };
        let plan = PhysicalPlan::Union {
            arms: vec![
                return_one_plan(&[("a", 1)], None),
                return_one_plan(&[("a", 1)], None),
                failing_arm,
            ],
            all: false,
        };
        let config = GraphEngineConfig::default();
        let (_columns, mut rows, _stats) =
            match execute_streaming(plan, &wp, "social", &config, None, None).await {
                Ok(started) => started,
                Err(e) => panic!("UNION must hand back a stream before producing arm 3: {e}"),
            };
        assert_eq!(
            rows.next().await.unwrap().unwrap(),
            vec![serde_json::json!(1)]
        );
        // The duplicate from arm 2 is dropped, so the next item is arm 3's
        // failure — surfaced, never swallowed.
        assert!(matches!(rows.next().await, Some(Err(_))));
    }

    // --- converted: ReturnOnly -------------------------------------------

    #[tokio::test]
    async fn return_only_streaming_matches_buffered() {
        let result = assert_streaming_matches(
            || return_one_plan(&[("a", 1), ("b", 2)], None),
            "social",
            None,
        )
        .await;
        assert_eq!(result.columns, vec!["a".to_string(), "b".to_string()]);
        assert_eq!(
            result.rows,
            vec![vec![serde_json::json!(1), serde_json::json!(2)]]
        );
    }

    /// `RETURN 1 LIMIT 0` truncated a materialized one-row Vec. Streaming, the
    /// `take(0)` means the projection is never even reached — and the result is
    /// still the same empty row set.
    #[tokio::test]
    async fn return_only_streaming_honors_limit_zero() {
        let result =
            assert_streaming_matches(|| return_one_plan(&[("a", 1)], Some(0)), "social", None)
                .await;
        assert!(result.rows.is_empty(), "LIMIT 0 yields no rows");
    }

    #[tokio::test]
    async fn return_only_streaming_honors_negative_limit() {
        // `limit.max(0)` in the buffered path: a negative LIMIT is a zero LIMIT.
        let result =
            assert_streaming_matches(|| return_one_plan(&[("a", 1)], Some(-5)), "social", None)
                .await;
        assert!(result.rows.is_empty());
    }

    // --- converted: Subscribe --------------------------------------------

    #[tokio::test]
    async fn subscribe_streaming_passes_through_to_inner() {
        let build = || PhysicalPlan::Subscribe {
            inner: Box::new(return_one_plan(&[("a", 7)], None)),
            interval: Duration::from_secs(1),
            delta: false,
            return_clause: crate::parser::ReturnClause {
                distinct: false,
                items: vec![],
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        };
        let result = assert_streaming_matches(build, "social", None).await;
        assert_eq!(result.columns, vec!["a".to_string()]);
        assert_eq!(result.rows, vec![vec![serde_json::json!(7)]]);
    }

    // --- converted: Union { all: true } ----------------------------------

    #[tokio::test]
    async fn union_all_streaming_matches_buffered() {
        let build = || PhysicalPlan::Union {
            arms: vec![
                return_one_plan(&[("a", 1)], None),
                return_one_plan(&[("a", 2)], None),
                // A duplicate row: UNION ALL keeps it.
                return_one_plan(&[("a", 1)], None),
            ],
            all: true,
        };
        let result = assert_streaming_matches(build, "social", None).await;
        assert_eq!(
            result.rows,
            vec![
                vec![serde_json::json!(1)],
                vec![serde_json::json!(2)],
                vec![serde_json::json!(1)]
            ],
            "UNION ALL is concatenation in arm order, duplicates kept"
        );
    }

    #[tokio::test]
    async fn union_all_streaming_with_no_arms_matches_buffered() {
        let build = || PhysicalPlan::Union {
            arms: vec![],
            all: true,
        };
        let result = assert_streaming_matches(build, "social", None).await;
        assert!(result.columns.is_empty());
        assert!(result.rows.is_empty());
    }

    /// Incrementality at the PLAN level: a downstream `take(k)` over a
    /// converted `UNION ALL` returns after the arm that supplies row `k` and
    /// drops the rest of the chain unpolled.
    ///
    /// The per-arm production counting lives in
    /// `stream::tests::chain_streams_does_not_pull_later_arms_early`, where the
    /// arms can be instrumented. Here the arms are `ReturnOnly` plans, whose
    /// projection has no observable side effect — so this test pins the
    /// row-level contract (which rows come back, and that the stream can be
    /// abandoned early without error), not the arm-execution schedule.
    #[tokio::test]
    async fn union_all_streams_without_pulling_later_arms() {
        let (_tmp, wp) = registered_empty_test_write_path();
        let config = GraphEngineConfig::default();
        let plan = PhysicalPlan::Union {
            arms: (0..64)
                .map(|i| return_one_plan(&[("a", i)], None))
                .collect(),
            all: true,
        };
        let (columns, rows_stream, _stats) =
            execute_streaming(plan, &wp, "social", &config, None, None)
                .await
                .unwrap();
        assert_eq!(columns, vec!["a".to_string()]);

        let limited: crate::executor::stream::RowStream<'_> = {
            use futures::StreamExt as _;
            Box::pin(rows_stream.take(2))
        };
        let rows = crate::executor::stream::collect_rows(limited)
            .await
            .unwrap();
        assert_eq!(
            rows,
            vec![vec![serde_json::json!(0)], vec![serde_json::json!(1)]],
            "take(2) over UNION ALL yields the first two arms' rows and stops"
        );
    }

    #[tokio::test]
    async fn union_streaming_column_mismatch_still_errors() {
        let (_tmp, wp) = registered_empty_test_write_path();
        let config = GraphEngineConfig::default();
        let build = || PhysicalPlan::Union {
            arms: vec![
                return_one_plan(&[("a", 1)], None),
                return_one_plan(&[("b", 2)], None),
            ],
            all: true,
        };
        // `RowStream` is not `Debug`, so the Ok arm cannot be unwrapped/printed.
        let err = match execute_streaming(build(), &wp, "social", &config, None, None).await {
            Ok(_) => panic!("streaming UNION must reject arms with mismatched columns"),
            Err(err) => err,
        };
        assert!(
            matches!(err, GraphError::Validation(ref m) if m.contains("identical columns")),
            "streaming UNION must reject mismatched arms exactly as the buffered path does, got {err:?}"
        );
        // ...and the buffered entry point still rejects it too.
        assert!(execute(build(), &wp, "social", &config, None, None)
            .await
            .is_err());
    }

    // --- fallback: Union { all: false } ----------------------------------

    /// `UNION` (no ALL) dedups over the WHOLE concatenation, so it must NOT be
    /// converted. Proving the fallback still dedups is the regression guard.
    #[tokio::test]
    async fn union_distinct_falls_back_and_still_dedups() {
        let build = || PhysicalPlan::Union {
            arms: vec![
                return_one_plan(&[("a", 1)], None),
                return_one_plan(&[("a", 2)], None),
                return_one_plan(&[("a", 1)], None),
            ],
            all: false,
        };
        let result = assert_streaming_matches(build, "social", None).await;
        assert_eq!(
            result.rows,
            vec![vec![serde_json::json!(1)], vec![serde_json::json!(2)]],
            "UNION without ALL must still dedup across all arms"
        );
    }

    // --- fallback: Expand (virtual table + storage) -----------------------

    #[tokio::test]
    async fn expand_falls_back_with_identical_result() {
        let registry = VirtualTableRegistry::new();
        registry.register(Arc::new(TestVirtualTable {
            table_name: "connections".to_string(),
            ks: "system_observability".to_string(),
            cols: vec![VirtualColumnDef {
                name: "peer_address".to_string(),
                data_type: DataType::Text,
            }],
            rows: vec![
                VirtualRow {
                    cells: vec![CellValue::live(b"10.0.0.1".to_vec(), 1000)],
                },
                VirtualRow {
                    cells: vec![CellValue::live(b"10.0.0.2".to_vec(), 1000)],
                },
            ],
        }));

        let build = || {
            virtual_anchor_plan(
                "system_observability",
                "connections",
                &[("n", "peer_address")],
            )
        };
        let result = assert_streaming_matches(build, "system_observability", Some(&registry)).await;
        assert_eq!(result.rows.len(), 2, "the fallback must still return rows");
    }

    #[tokio::test]
    async fn empty_storage_expand_falls_back_with_identical_result() {
        let build = || virtual_anchor_plan("social", "person_v", &[("n", "name")]);
        let result = assert_streaming_matches(build, "social", None).await;
        assert!(result.rows.is_empty());
    }

    // --- fallback: Unwind -------------------------------------------------

    #[tokio::test]
    async fn unwind_falls_back_with_identical_result() {
        use crate::parser::{Expr, Literal, ReturnClause, ReturnItem};
        let build = || PhysicalPlan::Unwind {
            expr: Expr::List(vec![
                Expr::Literal(Literal::Integer(3)),
                Expr::Literal(Literal::Integer(1)),
                Expr::Literal(Literal::Integer(2)),
            ]),
            var: "x".to_string(),
            with_pipeline: None,
            return_clause: ReturnClause {
                distinct: false,
                items: vec![ReturnItem {
                    expr: Expr::Var("x".to_string()),
                    alias: Some("x".to_string()),
                }],
                order_by: vec![],
                skip: 0,
                limit: None,
            },
        };
        let result = assert_streaming_matches(build, "social", None).await;
        assert_eq!(
            result.rows,
            vec![
                vec![serde_json::json!(3)],
                vec![serde_json::json!(1)],
                vec![serde_json::json!(2)]
            ]
        );
    }

    // ---------------------------------------------------------------------
    // Streaming Expand projection (`project_states_stream`)
    //
    // The states are still materialized by the hop loop (increments 3-4); what
    // streams here is the PROJECTION — one `project_state` call per pull, so a
    // downstream `take(k)` projects exactly k states.
    // ---------------------------------------------------------------------

    fn projection_state(name: &str) -> ExpandState {
        let mut bindings = HashMap::new();
        bindings.insert("n".to_string(), serde_json::json!({ "name": name }));
        ExpandState {
            current_key: DecoratedKey::new(PartitionKey::new(name.as_bytes().to_vec())),
            bindings,
        }
    }

    fn name_return_clause(distinct: bool, limit: Option<i64>) -> crate::parser::ReturnClause {
        use crate::parser::{Expr, ReturnClause, ReturnItem};
        ReturnClause {
            distinct,
            items: vec![ReturnItem {
                expr: Expr::Property {
                    var: "n".to_string(),
                    name: "name".to_string(),
                },
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit,
        }
    }

    fn projection_ctx<'a>(
        write_path: &'a dyn GraphWrite,
        return_clause: crate::parser::ReturnClause,
        needs_graph_projection: bool,
    ) -> ExpandProjection<'a> {
        ExpandProjection {
            return_clause,
            anchor_var: "n".to_string(),
            needs_graph_projection,
            write_path,
            keyspace: "social",
            schema: None,
        }
    }

    #[tokio::test]
    async fn project_states_stream_yields_one_row_per_state_in_order() {
        let (_tmp, wp) = registered_empty_test_write_path();
        let states = vec![
            projection_state("Cara"),
            projection_state("Alice"),
            projection_state("Bob"),
        ];
        let stream = project_states_stream(
            states,
            projection_ctx(&wp, name_return_clause(false, None), false),
        );
        assert_eq!(
            crate::executor::stream::collect_rows(stream).await.unwrap(),
            vec![
                vec![serde_json::json!("Cara")],
                vec![serde_json::json!("Alice")],
                vec![serde_json::json!("Bob")],
            ],
            "projection is 1:1 with the surviving states, in expansion order"
        );
    }

    /// The incrementality obligation for the Expand conversion: projection work
    /// happens ON PULL, not up front.
    ///
    /// Observed through an error. `project_state`'s graph-aware path propagates
    /// evaluation failures (`graph_eval_expr` uses `?`, unlike the binding-only
    /// path's `unwrap_or(Null)`), and `Expr::Parameter` is always an unbound-
    /// parameter error. So: draining the stream MUST fail (the projection ran),
    /// while `take(0)` MUST succeed (no state was ever projected). A
    /// materialize-then-return implementation cannot pass both halves.
    #[tokio::test]
    async fn project_states_stream_defers_projection_until_pulled() {
        use crate::parser::{Expr, ReturnClause, ReturnItem};
        let (_tmp, wp) = registered_empty_test_write_path();
        let erroring = ReturnClause {
            distinct: false,
            items: vec![ReturnItem {
                expr: Expr::Parameter("never_bound".to_string()),
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        };
        let states = || {
            vec![
                projection_state("Cara"),
                projection_state("Alice"),
                projection_state("Bob"),
            ]
        };

        let drained = crate::executor::stream::collect_rows(project_states_stream(
            states(),
            projection_ctx(&wp, erroring.clone(), true),
        ))
        .await;
        assert!(
            drained.is_err(),
            "draining must surface the projection error — otherwise the projection never ran \
             and this test proves nothing"
        );

        let untouched: crate::executor::stream::RowStream<'_> = {
            use futures::StreamExt as _;
            Box::pin(project_states_stream(states(), projection_ctx(&wp, erroring, true)).take(0))
        };
        assert_eq!(
            crate::executor::stream::collect_rows(untouched)
                .await
                .unwrap(),
            Vec::<Vec<serde_json::Value>>::new(),
            "take(0) must project NOTHING — no state may be projected before it is pulled"
        );
    }

    /// LIMIT over a streaming projection is `take(k)`: only k states are
    /// projected, proven by the same error observable.
    #[tokio::test]
    async fn project_states_stream_take_projects_only_the_pulled_prefix() {
        use crate::parser::{Expr, ReturnClause, ReturnItem};
        let (_tmp, wp) = registered_empty_test_write_path();
        // Item 1 always evaluates; a SECOND item is an unbound parameter, so
        // projecting ANY state fails. With `take(0)` nothing is projected.
        let clause = ReturnClause {
            distinct: false,
            items: vec![ReturnItem {
                expr: Expr::Parameter("never_bound".to_string()),
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        };
        let stream: crate::executor::stream::RowStream<'_> = {
            use futures::StreamExt as _;
            Box::pin(
                project_states_stream(
                    vec![projection_state("Cara"), projection_state("Alice")],
                    projection_ctx(&wp, clause, true),
                )
                .take(0),
            )
        };
        assert!(
            crate::executor::stream::collect_rows(stream).await.is_ok(),
            "a zero-row LIMIT must not project the first state"
        );
    }

    /// After an error the stream STOPS. Continuing would re-poll an operator
    /// that already failed and could report a partial result as complete.
    #[tokio::test]
    async fn project_states_stream_stops_after_a_projection_error() {
        use crate::parser::{Expr, ReturnClause, ReturnItem};
        use futures::StreamExt as _;
        let (_tmp, wp) = registered_empty_test_write_path();
        let clause = ReturnClause {
            distinct: false,
            items: vec![ReturnItem {
                expr: Expr::Parameter("never_bound".to_string()),
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        };
        let mut stream = project_states_stream(
            vec![projection_state("Cara"), projection_state("Alice")],
            projection_ctx(&wp, clause, true),
        );
        assert!(stream.next().await.expect("first item").is_err());
        assert!(
            stream.next().await.is_none(),
            "the stream must terminate after a projection error, not keep yielding"
        );
    }

    // --- T-012 / FM-50: non-literal property values fail loud ---------------

    fn non_literal_exprs() -> Vec<(&'static str, Expr)> {
        vec![
            (
                "map",
                Expr::Map(vec![(
                    "k".to_string(),
                    Expr::Literal(Literal::String("v".to_string())),
                )]),
            ),
            ("list", Expr::List(vec![Expr::Literal(Literal::Integer(1))])),
            ("var", Expr::Var("x".to_string())),
        ]
    }

    fn non_literal_table(graph_type: &str) -> crate::planner::ResolvedTable {
        crate::planner::ResolvedTable {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            label: "L".to_string(),
            graph_type: graph_type.to_string(),
        }
    }

    fn non_literal_merge_op(props: Vec<(String, Expr)>, create: Vec<(String, Expr)>) -> MergeOp {
        MergeOp {
            var: None,
            table: non_literal_table("vertex"),
            match_props: props,
            create_props: create,
            src_match_props: None,
            src_var: None,
            dst_match_props: None,
            dst_var: None,
        }
    }

    fn assert_typed_validation_error<T>(what: &str, result: std::result::Result<T, GraphError>) {
        match result {
            Err(GraphError::Validation(msg)) => {
                assert!(msg.contains("cannot convert"), "{what}: message was {msg}")
            }
            Err(other) => panic!("{what}: expected GraphError::Validation, got {other:?}"),
            Ok(_) => panic!("{what}: expected an error, got Ok (silent empty-bytes write)"),
        }
    }

    /// A property of a table with no schema has no column, whatever its value.
    fn assert_no_column_without_schema<T>(what: &str, result: std::result::Result<T, GraphError>) {
        match result {
            Err(GraphError::Validation(msg)) => {
                assert!(msg.contains("has no schema here"), "{what}: {msg}")
            }
            Err(other) => panic!("{what}: expected GraphError::Validation, got {other:?}"),
            Ok(_) => panic!("{what}: the property was numbered without a schema"),
        }
    }

    #[test]
    fn a_literal_property_without_a_schema_is_refused_not_numbered_by_place() {
        let props = vec![("p".to_string(), Expr::Literal(Literal::Integer(1)))];
        let create = CreateOp {
            var: None,
            table: non_literal_table("vertex"),
            props: props.clone(),
        };
        assert_no_column_without_schema("create", create_row_from_schema(&create, None, 1));
        let merge = non_literal_merge_op(props.clone(), props);
        assert_no_column_without_schema("merge", build_merge_write_shape(&merge, &[], None, 1));
    }

    #[test]
    fn graph_non_literal_property_is_typed_error_create_schemaless() {
        for (what, expr) in non_literal_exprs() {
            let op = CreateOp {
                var: None,
                table: non_literal_table("vertex"),
                props: vec![("p".to_string(), expr)],
            };
            assert_no_column_without_schema(what, create_row_from_schema(&op, None, 1));
        }
    }

    #[test]
    fn graph_non_literal_property_is_typed_error_content_key() {
        for (what, expr) in non_literal_exprs() {
            let props = vec![("p".to_string(), expr)];
            assert_typed_validation_error(what, content_addressed_key(&props));
        }
    }

    #[test]
    fn graph_non_literal_property_is_typed_error_merge_without_schema() {
        for (what, expr) in non_literal_exprs() {
            let ok = vec![("id".to_string(), Expr::Literal(Literal::Integer(1)))];
            let op = non_literal_merge_op(ok, vec![("p".to_string(), expr)]);
            assert_no_column_without_schema(what, build_merge_write_shape(&op, &[], None, 1));
        }
    }

    #[test]
    fn graph_non_literal_property_is_typed_error_merge_schema_without_table() {
        let schema = test_schema();
        for (what, expr) in non_literal_exprs() {
            let ok = vec![("id".to_string(), Expr::Literal(Literal::Integer(1)))];
            let op = non_literal_merge_op(ok, vec![("p".to_string(), expr)]);
            assert_no_column_without_schema(
                what,
                build_merge_write_shape(&op, &[], Some(&schema), 1),
            );
        }
    }

    #[test]
    fn graph_non_literal_property_is_typed_error_merge_match_prop() {
        for (what, expr) in non_literal_exprs() {
            let op = non_literal_merge_op(vec![("p".to_string(), expr)], vec![]);
            assert_typed_validation_error(what, build_merge_write_shape(&op, &[], None, 1));
        }
    }

    #[tokio::test]
    async fn graph_non_literal_property_is_typed_error_execute_create_writes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let wp = WritePath::direct(test_storage_engine(tmp.path()));
        let creates = vec![CreateOp {
            var: None,
            table: non_literal_table("vertex"),
            props: vec![("p".to_string(), non_literal_exprs().remove(0).1)],
        }];
        let result = execute_create(
            &wp,
            &creates,
            None,
            &GraphEngineConfig::default(),
            Instant::now(),
            None,
        )
        .await;
        assert_no_column_without_schema("execute_create", result);
    }

    /// A coordinator write timeout now crosses `WritePath` as the typed
    /// `ferrosa_common::ErrorKind::WriteTimeout` (t_43f70b3a), not as an "cluster: write timeout"
    /// message; the adjacency-write retry must still treat it as transient,
    /// and must still treat unavailability as final.
    #[test]
    fn a_typed_write_timeout_is_transient_replica_lag() {
        let timeout = ferrosa_common::Error::from(ferrosa_common::ErrorKind::WriteTimeout {
            consistency: "QUORUM".to_string(),
            received: 1,
            required: 2,
        });
        assert!(
            is_transient_replica_lag(&timeout),
            "a write timeout must be retried as replica schema lag"
        );
        let unavailable = ferrosa_common::Error::from(ferrosa_common::ErrorKind::Unavailable {
            consistency: "QUORUM".to_string(),
            required: 2,
            alive: 1,
        });
        assert!(
            !is_transient_replica_lag(&unavailable),
            "unavailability is final for this retry"
        );
    }

    // ---------------------------------------------------------------------
    // DETACH DELETE as one spilled, atomic batch (p0-oom-audit
    // stream-push-accumulation at collect_incident_edge_deletes)
    // ---------------------------------------------------------------------

    const DETACH_TENANT: u128 = 0x0000_0000_0000_0000_0000_0000_0000_0001;
    const DETACH_SESSION: u128 = 0x1111_1111_1111_1111_1111_1111_1111_1111;

    fn detach_scope_key() -> DecoratedKey {
        DecoratedKey::new(PartitionKey::new(encode_partition_components(&[
            uuid::Uuid::from_u128(DETACH_TENANT).as_bytes().to_vec(),
            uuid::Uuid::from_u128(DETACH_SESSION).as_bytes().to_vec(),
        ])))
    }

    /// One more `src -[TYPED_EDGE {edge_type}]-> dst`, through the real MERGE
    /// path so its adjacency entries are derived exactly as production does.
    async fn merge_typed_edge(
        write_path: &WritePath,
        schema: &ferrosa_schema::Schema,
        src: uuid::Uuid,
        dst: uuid::Uuid,
        edge_type: &str,
    ) {
        let entity = |var: &str, id: uuid::Uuid| MergeOp {
            var: Some(var.to_string()),
            table: crate::planner::logical::ResolvedTable {
                keyspace: "agent_memory".to_string(),
                table: "entity_store".to_string(),
                label: "Entity".to_string(),
                graph_type: "vertex".to_string(),
            },
            match_props: vec![(
                "entity_id".to_string(),
                Expr::Literal(Literal::String(id.to_string())),
            )],
            create_props: vec![],
            src_match_props: None,
            src_var: None,
            dst_match_props: None,
            dst_var: None,
        };
        let merges = vec![
            entity("a", src),
            entity("b", dst),
            MergeOp {
                var: Some("r".to_string()),
                table: crate::planner::logical::ResolvedTable {
                    keyspace: "agent_memory".to_string(),
                    table: "typed_edges".to_string(),
                    label: "TYPED_EDGE".to_string(),
                    graph_type: "edge".to_string(),
                },
                match_props: vec![(
                    "edge_type".to_string(),
                    Expr::Literal(Literal::String(edge_type.to_string())),
                )],
                create_props: vec![],
                src_match_props: Some(vec![(
                    "entity_id".to_string(),
                    Expr::Literal(Literal::String(src.to_string())),
                )]),
                src_var: Some("a".to_string()),
                dst_match_props: Some(vec![(
                    "entity_id".to_string(),
                    Expr::Literal(Literal::String(dst.to_string())),
                )]),
                dst_var: Some("b".to_string()),
            },
        ];
        execute_merge(
            write_path,
            &merges,
            &[],
            None,
            &GraphEngineConfig::default(),
            Instant::now(),
            Some(schema),
        )
        .await
        .unwrap();
    }

    /// The fixture's one edge plus `extra` parallel edges src -> dst: every one
    /// derives the same two adjacency entries, so the protect pass has real
    /// candidates to decide.
    async fn detach_fixture(
        extra: usize,
    ) -> (
        tempfile::TempDir,
        Arc<ferrosa_schema::Schema>,
        WritePath,
        uuid::Uuid,
        uuid::Uuid,
    ) {
        let (tmp, schema, write_path, src, dst) = merged_typed_edge_fixture().await;
        for i in 0..extra {
            merge_typed_edge(&write_path, &schema, src, dst, &format!("kind-{i:03}")).await;
        }
        (tmp, schema, write_path, src, dst)
    }

    /// DETACH DELETE `src` with `config`; returns the deleted-edge count.
    async fn detach_src(
        write_path: &dyn GraphWrite,
        schema: &ferrosa_schema::Schema,
        src: uuid::Uuid,
        config: &GraphEngineConfig,
    ) -> Result<usize> {
        let entity = TableId::new("agent_memory", "entity_store");
        let strategy = graph_replication_strategy(Some(schema), "agent_memory").unwrap();
        delete_with_adjacency(
            write_path,
            "agent_memory",
            &detach_scope_key(),
            &encode_clustering_components(&[src.as_bytes().to_vec()]),
            &entity,
            2_000_000_000_000_000,
            &strategy,
            Some(schema),
            config,
        )
        .await
    }

    /// Every row the delete can touch, as (table, partition, clustering, live).
    async fn detach_snapshot(
        write_path: &dyn GraphWrite,
        src: uuid::Uuid,
        dst: uuid::Uuid,
    ) -> Vec<(String, Vec<u8>, Vec<u8>, bool)> {
        let adjacency = TableId::new(adjacency_keyspace_name("agent_memory"), "adjacency");
        let reads = [
            (
                TableId::new("agent_memory", "entity_store"),
                detach_scope_key(),
            ),
            (
                TableId::new("agent_memory", "typed_edges"),
                detach_scope_key(),
            ),
            (
                adjacency.clone(),
                DecoratedKey::new(PartitionKey::new(src.as_bytes().to_vec())),
            ),
            (
                adjacency,
                DecoratedKey::new(PartitionKey::new(dst.as_bytes().to_vec())),
            ),
        ];
        let mut out = Vec::new();
        for (table, key) in reads {
            let Some(partition) = write_path.read(&table, &key).await.unwrap() else {
                continue;
            };
            for row in &partition.rows {
                out.push((
                    table.to_string(),
                    key.key.as_bytes().to_vec(),
                    row.clustering.clone(),
                    !is_partition_dead(&partition)
                        && !crate::adjacency::schema::row_is_deleted(row),
                ));
            }
        }
        out
    }

    /// RED for the stream-push-accumulation finding: a DETACH DELETE whose
    /// vertex degree exceeds the spill threshold stages its batch on disk,
    /// commits it as ONE batch, and ends in exactly the state the resident
    /// build produces.
    #[tokio::test]
    async fn a_detach_delete_past_the_spill_threshold_spills_and_matches_the_resident_build() {
        use crate::executor::spill::test_support::{spilling_config, TempDirReserver};
        const EXTRA: usize = 24;

        let (_tmp, schema, write_path, src, dst) = detach_fixture(EXTRA).await;
        let spill_dir = tempfile::tempdir().unwrap();
        let reserver = TempDirReserver::new(spill_dir.path());
        let spilling = spilling_config(Arc::clone(&reserver), GraphEngineConfig::default());
        let spilled_before = detach_delete::detach_delete_spilled_batches();
        let deleted = detach_src(&write_path, &schema, src, &spilling)
            .await
            .unwrap();
        assert_eq!(deleted, EXTRA + 1, "every parallel edge is deleted");
        assert!(
            detach_delete::detach_delete_spilled_batches() > spilled_before,
            "a batch past the spill threshold must be staged on disk"
        );
        assert!(
            !reserver.reserved_paths().is_empty(),
            "the spill backend was used"
        );
        let spilled = detach_snapshot(&write_path, src, dst).await;

        let (_tmp2, schema2, write_path2, src2, dst2) = detach_fixture(EXTRA).await;
        assert_eq!((src2, dst2), (src, dst), "the fixture ids are fixed");
        let resident = detach_src(&write_path2, &schema2, src, &GraphEngineConfig::default())
            .await
            .unwrap();
        assert_eq!(resident, deleted);
        assert_eq!(
            spilled,
            detach_snapshot(&write_path2, src, dst).await,
            "spilling must change memory, not the result"
        );
        assert!(
            spilled.iter().all(|(table, _, clustering, live)| {
                !*live
                    || (table.ends_with("entity_store")
                        && *clustering != encode_clustering_components(&[src.as_bytes().to_vec()]))
            }),
            "only the other vertex survives: {spilled:?}"
        );
    }

    /// Delegates reads to a real `WritePath`; every write fails the test except
    /// the one staged commit, which fails like a storage error would.
    struct RefusingCommit {
        inner: WritePath,
    }

    #[async_trait::async_trait]
    impl GraphWrite for RefusingCommit {
        async fn read(
            &self,
            table_id: &TableId,
            key: &DecoratedKey,
        ) -> ferrosa_common::Result<Option<ferrosa_sstable::types::Partition>> {
            GraphWrite::read(&self.inner, table_id, key).await
        }
        async fn pk_read(
            &self,
            table_id: &TableId,
            key: &DecoratedKey,
            cl: ConsistencyLevel,
            strategy: &ReplicationStrategy,
        ) -> ferrosa_common::Result<Option<ferrosa_sstable::types::Partition>> {
            GraphWrite::pk_read(&self.inner, table_id, key, cl, strategy).await
        }
        async fn range_read_stream_all(
            &self,
            table_id: &TableId,
            row_limit: usize,
        ) -> ferrosa_cluster::error::Result<PartitionResultStream> {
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
            _table_id: &TableId,
            _key: &DecoratedKey,
            _row: PlannedRow,
            _timestamp: i64,
            _cl: ConsistencyLevel,
            _strategy: &ReplicationStrategy,
        ) -> ferrosa_common::Result<()> {
            panic!("DETACH DELETE must write only through its one staged batch");
        }
        async fn write_batch(
            &self,
            _mutations: Vec<Mutation>,
            _cl: ConsistencyLevel,
            _rf: usize,
        ) -> ferrosa_common::Result<()> {
            panic!("DETACH DELETE must not build a resident batch");
        }
        async fn write_staged_batch(
            &self,
            _batch: ferrosa_storage::write_set_stage::StagedWriteSet,
            _cl: ConsistencyLevel,
            _rf: usize,
        ) -> ferrosa_common::Result<()> {
            Err(ferrosa_common::Error::InvalidData(
                "injected commit failure".to_string(),
            ))
        }
    }

    /// A DETACH DELETE whose commit fails leaves nothing applied: it writes
    /// nothing before its one atomic commit.
    #[tokio::test]
    async fn a_failed_detach_delete_commit_leaves_nothing_applied() {
        use crate::executor::spill::test_support::{spilling_config, TempDirReserver};
        let (_tmp, schema, write_path, src, dst) = detach_fixture(8).await;
        let before = detach_snapshot(&write_path, src, dst).await;
        assert!(
            before.iter().filter(|(_, _, _, live)| *live).count() > 4,
            "positive control: edges, entries and vertices are live: {before:?}"
        );
        let spill_dir = tempfile::tempdir().unwrap();
        let spilling = spilling_config(
            TempDirReserver::new(spill_dir.path()),
            GraphEngineConfig::default(),
        );
        let refusing = RefusingCommit { inner: write_path };
        let err = detach_src(&refusing, &schema, src, &spilling)
            .await
            .expect_err("the injected commit failure surfaces");
        assert!(err.to_string().contains("injected commit failure"), "{err}");
        assert_eq!(
            detach_snapshot(&refusing.inner, src, dst).await,
            before,
            "a failed commit must leave every row as it was"
        );
    }
}

#[cfg(test)]
mod distinct_column_name_tests {
    use super::*;

    /// t_682cddd9 — `count(DISTINCT p)` names its column `count(DISTINCT p)`.
    ///
    /// `expr_to_column_name` unwrapped `Expr::Distinct` before naming, so the column
    /// came out `count(p)`. Neo4j keeps the keyword in the name, and a driver reads a
    /// record BY KEY: a client asking for `count(DISTINCT p)` got nothing.
    ///
    /// RED as written: the first assertion holds only once `DISTINCT` survives naming.
    #[test]
    fn a_distinct_aggregate_keeps_the_keyword_in_its_column_name() {
        use crate::parser::ast::Statement;
        use crate::parser::parse;

        let named = |q: &str| -> String {
            let Statement::Match { return_clause, .. } = parse(q).expect("parse") else {
                panic!("expected a MATCH");
            };
            let item = &return_clause.items[0];
            column_name_for_item(item)
        };

        assert_eq!(
            named("MATCH (p:Person)-[:ACTED_IN]->() RETURN count(DISTINCT p)"),
            "count(DISTINCT p)",
            "the keyword is part of the name, as Neo4j reports it"
        );
        // The non-distinct form is unchanged.
        assert_eq!(
            named("MATCH (p:Person) RETURN count(p)"),
            "count(p)",
            "a plain count keeps its plain name"
        );
        // An alias still wins over both.
        assert_eq!(
            named("MATCH (p:Person) RETURN count(DISTINCT p) AS actors"),
            "actors"
        );
    }
}

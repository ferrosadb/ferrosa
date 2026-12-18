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

//! Variable-length path traversal executor.
//!
//! Executes `PhysicalPlan::ExpandVarLength` plans by performing BFS traversal
//! from an anchor through repeated hops within the specified min/max range.
//! Uses a visited set for cycle detection (FMEA F2) and a total vertex
//! budget for DoS protection (threat T13, FMEA F3).
//! Last revised: 2026-11-04
//! Last changed: ORDER BY rows go straight into the spilling sink with hidden
//!   sort keys, and the result is returned as a stream
//!   (`execute_var_length_streaming`) that the dispatch hands to the transport.

use crate::executor::io::GraphWrite;

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use futures::StreamExt;

#[cfg(test)]
use ferrosa_cluster::write_path::WritePath;
use ferrosa_common::{DecoratedKey, PartitionKey};
use ferrosa_schema::VirtualTableRegistry;
use ferrosa_storage::TableId;

use crate::adjacency::schema::adjacency_keyspace_name;
use crate::error::{GraphError, Result};
use crate::executor::eval;
use crate::executor::expand::{
    build_columns, check_timeout, expected_adjacency_direction, extract_column_bytes_from_row,
    graph_vertex_lookup_key, row_to_json, table_metadata_for, traversable_neighbor_id,
    GraphEngineConfig,
};
#[cfg(test)]
use crate::executor::result::GraphResult;
use crate::executor::result::QueryStats;
use crate::executor::spill::{OrderSemantics, RowAcc};
use crate::parser::Direction;
use crate::parser::ReturnClause;
use crate::planner::physical::{Anchor, Hop};

/// Admit one discovered neighbour into the next BFS frontier.
///
/// Cycle detection (FMEA F2) and the total-visited budget (FMEA F3, threat T13)
/// are applied AT DISCOVERY, so neither a hub vertex's adjacency list nor a
/// whole-edge-table fallback scan can build an unbounded neighbour Vec before
/// the budget is consulted (t_bc5f0e6f).
///
/// The budget is a WORK bound on traversal, not a cap on the answer: exceeding
/// it is a loud `ResourceLimit` error, never a silently truncated path set.
fn admit_neighbor(
    neighbor_id: Vec<u8>,
    visited: &mut HashSet<Vec<u8>>,
    next_frontier: &mut Vec<DecoratedKey>,
    max_visited: usize,
) -> Result<()> {
    if visited.contains(&neighbor_id) {
        return Ok(());
    }
    if visited.len() >= max_visited {
        return Err(GraphError::ResourceLimit(format!(
            "variable-length path visited vertex budget exceeded: {} (limit: {max_visited})",
            visited.len(),
        )));
    }
    visited.insert(neighbor_id.clone());
    next_frontier.push(DecoratedKey::new(PartitionKey::new(neighbor_id)));
    Ok(())
}

/// Execute a variable-length path expansion using BFS, buffering the result.
///
/// One implementation: this collects [`execute_var_length_streaming`] at the
/// buffered `GraphResult` boundary — the caller asked for a whole result —
/// rather than keeping a second tail that could drift from it.
#[allow(clippy::too_many_arguments)]
#[cfg(test)]
pub async fn execute_var_length(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    anchor: &Anchor,
    hop: &Hop,
    min_hops: u32,
    max_hops: u32,
    return_clause: &ReturnClause,
    config: &GraphEngineConfig,
    start: Instant,
    virtual_tables: Option<&VirtualTableRegistry>,
    schema: Option<&ferrosa_schema::Schema>,
) -> Result<GraphResult> {
    let (columns, rows, stats) = execute_var_length_streaming(
        write_path,
        keyspace,
        anchor,
        hop,
        min_hops,
        max_hops,
        return_clause,
        config,
        start,
        virtual_tables,
        schema,
    )
    .await?;
    // `usize::MAX`, deliberately NOT `config.max_result_rows`: a cap here
    // would be a silently truncated answer.
    crate::executor::collect_to_graph_result(columns, rows, stats, usize::MAX).await
}

/// Execute a variable-length path expansion using BFS, returning the rows as
/// a stream.
///
/// Traverses from anchor vertices through `min_hops..=max_hops` repetitions
/// of the given hop. Uses a visited set for cycle detection and a total
/// vertex budget for DoS protection (threat T13, FMEA F3).
///
/// Each projected row is pushed into a spilling sink as it is produced (no
/// interim `Vec`). With an ORDER BY every order term is carried as a hidden
/// key — so ordering by an expression that is not a projected column works,
/// and spills, instead of being skipped; without one, the hidden key is the
/// arrival number. The returned stream reads the merge on pull.
#[allow(clippy::too_many_arguments)]
pub async fn execute_var_length_streaming(
    write_path: &dyn GraphWrite,
    keyspace: &str,
    anchor: &Anchor,
    hop: &Hop,
    min_hops: u32,
    max_hops: u32,
    return_clause: &ReturnClause,
    config: &GraphEngineConfig,
    start: Instant,
    virtual_tables: Option<&VirtualTableRegistry>,
    schema: Option<&ferrosa_schema::Schema>,
) -> Result<(Vec<String>, crate::executor::RowStream<'static>, QueryStats)> {
    let mut stats = QueryStats::default();

    // Step 1: Anchor lookup — same as execute_expand.
    let is_virtual = virtual_tables
        .map(|vt| {
            vt.get(&anchor.table.keyspace, &anchor.table.table)
                .is_some()
        })
        .unwrap_or(false);

    let anchor_table_id = TableId::new(&anchor.table.keyspace, &anchor.table.table);

    // STREAMED anchor seed (t_bc5f0e6f): this used to drain the whole anchor
    // table into a `Vec<Partition>` before looking at the first vertex, so the
    // BFS seed cost as much RAM as the tenant's vertex data. Only the surviving
    // `DecoratedKey` outlives each iteration, and partitions are dropped as the
    // scan walks past them. The seed set itself is NOT capped — a var-length
    // path may legitimately start at every vertex, and truncating it would
    // silently return a wrong (short) answer instead of a slow one.
    let mut anchor_partitions = if is_virtual {
        // Virtual tables are not supported for variable-length paths yet.
        // Fall back to storage (which will return empty for virtual tables).
        None
    } else {
        Some(
            write_path
                .range_read_stream_all(&anchor_table_id, 0)
                .await?,
        )
    };
    check_timeout(start, config.query_timeout)?;

    // Apply WHERE filters to anchor partitions.
    let anchor_var = anchor.var.as_deref().unwrap_or("_anon");
    let mut seed_keys: Vec<DecoratedKey> = Vec::new();
    let anchor_meta = table_metadata_for(schema, &anchor.table.keyspace, &anchor.table.table);
    while let Some(partition) = match anchor_partitions.as_mut() {
        Some(stream) => stream.next().await,
        None => None,
    } {
        let partition = partition?;
        let partition = &partition;
        stats.vertices_read += 1;
        check_timeout(start, config.query_timeout)?;
        if let Some(meta) = anchor_meta.as_ref() {
            for row in &partition.rows {
                let row_json = row_to_json(meta, partition, row);
                let mut bindings = HashMap::new();
                bindings.insert(anchor_var.to_string(), row_json.clone());
                if !anchor.props.is_empty() {
                    let mut props_pass = true;
                    for (prop, expected) in &anchor.props {
                        let filter = crate::parser::Expr::Comparison {
                            left: Box::new(crate::parser::Expr::Property {
                                var: anchor_var.to_string(),
                                name: prop.clone(),
                            }),
                            op: crate::parser::CompareOp::Eq,
                            right: Box::new(expected.clone()),
                        };
                        if !eval::filter_passes(&filter, &bindings)? {
                            props_pass = false;
                            break;
                        }
                    }
                    if !props_pass {
                        continue;
                    }
                }

                let mut passes = true;
                for filter in &anchor.filters {
                    if !eval::filter_passes(filter, &bindings)? {
                        passes = false;
                        break;
                    }
                }
                if passes {
                    seed_keys.push(graph_vertex_lookup_key(
                        meta,
                        partition,
                        row,
                        &anchor.props,
                    )?);
                }
            }
        } else {
            let anchor_col_names = super::expand::column_names_for_table(
                schema,
                &anchor.table.keyspace,
                &anchor.table.table,
            );
            let hex_id = hex::encode(partition.key.key.as_bytes());
            let row_json = eval::partition_to_json(partition, &hex_id, &anchor_col_names);
            let mut bindings = HashMap::new();
            bindings.insert(anchor_var.to_string(), row_json);

            let mut passes = true;
            for filter in &anchor.filters {
                if !eval::filter_passes(filter, &bindings)? {
                    passes = false;
                    break;
                }
            }
            if passes {
                seed_keys.push(partition.key.clone());
            }
        }
    }

    // Step 2: BFS traversal.
    let adj_ks = adjacency_keyspace_name(keyspace);
    let adj_table_id = TableId::new(&adj_ks, "adjacency");
    let fallback_edge_table_id = hop
        .edge_table
        .as_ref()
        .map(|edge_table| TableId::new(&edge_table.keyspace, &edge_table.table));

    // A positive-length directed cycle can return its source once. Mark
    // that source on first traversal, not on seed insertion. Subsequent
    // discoveries remain bounded by the same visited set. For undirected
    // hops this would also admit an invalid immediate edge reversal.
    let mut visited: HashSet<Vec<u8>> = HashSet::new();
    let mut frontier: Vec<DecoratedKey> = seed_keys;
    if min_hops != 1 || frontier.len() != 1 || matches!(hop.direction, Direction::Both) {
        for key in &frontier {
            visited.insert(key.key.as_bytes().to_vec());
        }
    }

    // Collect result vertices: all vertices reachable at depths [min_hops, max_hops].
    let shortest=return_clause.items.iter().any(|item|matches!(&item.expr,crate::parser::Expr::Function{name,..} if name==" shortest_length"));
    let mut result_depths = Vec::new();
    let mut result_keys: Vec<DecoratedKey> = Vec::new();

    // If min_hops is 0, include the anchor vertices in the result.
    if min_hops == 0 {
        result_keys.extend(frontier.clone());
        if shortest {
            result_depths.resize(result_keys.len(), 0);
        }
    }

    for depth in 1..=max_hops {
        check_timeout(start, config.query_timeout)?;

        let mut next_frontier: Vec<DecoratedKey> = Vec::new();

        for vertex_key in &frontier {
            // Read adjacency entries for this vertex. If adjacency has not been
            // materialized yet (for example in tiny HTTP seam tests), fall back
            // to the edge table's source-partition rows.
            //
            // Neighbours are admitted into the next frontier AT DISCOVERY
            // (t_bc5f0e6f). They used to be collected into a `neighbor_ids`
            // Vec first and only then checked against the visited budget, so a
            // hub vertex allocated its whole neighbour list before the FMEA-F3
            // guard could fire. `neighbors_found` only counts, so the fallback
            // below still triggers on exactly the same condition as before
            // (adjacency yielded nothing for this vertex) — including when
            // every neighbour it yielded was already visited.
            let mut neighbors_found = 0usize;
            let adj_partition = write_path.read(&adj_table_id, vertex_key).await?;
            if let Some(partition) = adj_partition {
                stats.edges_read += partition.rows.len();
                for row in &partition.rows {
                    // Each edge has an OUT entry on its source and an IN entry
                    // on its target; reading both would walk `->` edges
                    // backwards. A deleted edge's entries are tombstones.
                    if let Some(neighbor_id) = traversable_neighbor_id(
                        row,
                        hop.edge_label.as_deref(),
                        expected_adjacency_direction(hop.direction),
                    ) {
                        neighbors_found += 1;
                        admit_neighbor(
                            neighbor_id,
                            &mut visited,
                            &mut next_frontier,
                            config.max_var_path_visited,
                        )?;
                    }
                }
            }

            if neighbors_found == 0 {
                if let (Some(edge_table_id), Some(edge_table)) =
                    (&fallback_edge_table_id, hop.edge_table.as_ref())
                {
                    if let Some(meta) =
                        table_metadata_for(schema, &edge_table.keyspace, &edge_table.table)
                    {
                        let Some(source_col) = meta.extensions.get("graph.source") else {
                            continue;
                        };
                        let Some(target_col) = meta.extensions.get("graph.target") else {
                            continue;
                        };
                        // STREAMED (t_bc5f0e6f): the adjacency-miss fallback
                        // scanned the entire edge table into RAM, ONCE PER
                        // FRONTIER VERTEX. Nothing is collected now — each
                        // matching neighbour is admitted as it is found, under
                        // the visited budget.
                        let mut edge_partitions =
                            write_path.range_read_stream_all(edge_table_id, 0).await?;
                        while let Some(partition) = edge_partitions.next().await {
                            let partition = partition?;
                            stats.edges_read += partition.rows.len();
                            for row in &partition.rows {
                                // The adjacency arm above skips a deleted edge via
                                // `traversable_neighbor_id`; this relationship-table
                                // fallback must too, or a deleted edge (a row
                                // tombstone that reads still return) is walked as
                                // if it were live. `neighbors_found == 0` is also
                                // true when adjacency exists but every entry is a
                                // tombstone, so the fallback is reached exactly
                                // after a delete.
                                if crate::adjacency::schema::row_is_deleted(row) {
                                    continue;
                                }
                                let source = extract_column_bytes_from_row(
                                    &meta,
                                    partition.key.key.as_bytes(),
                                    row,
                                    source_col,
                                );
                                let target = extract_column_bytes_from_row(
                                    &meta,
                                    partition.key.key.as_bytes(),
                                    row,
                                    target_col,
                                );
                                let current = vertex_key.key.as_bytes();
                                let mut admit = |id: ferrosa_common::CellBytes| -> Result<()> {
                                    admit_neighbor(
                                        id.into_vec(),
                                        &mut visited,
                                        &mut next_frontier,
                                        config.max_var_path_visited,
                                    )
                                };
                                match hop.direction {
                                    Direction::Out if source.as_deref() == Some(current) => {
                                        if let Some(target) = target {
                                            admit(target)?;
                                        }
                                    }
                                    Direction::In if target.as_deref() == Some(current) => {
                                        if let Some(source) = source {
                                            admit(source)?;
                                        }
                                    }
                                    Direction::Both => {
                                        if source.as_deref() == Some(current) {
                                            if let Some(target) = target.clone() {
                                                admit(target)?;
                                            }
                                        }
                                        if target.as_deref() == Some(current) {
                                            if let Some(source) = source {
                                                admit(source)?;
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        }

        stats.vertices_read += next_frontier.len();

        // Collect result vertices if we are at or past min_hops.
        if depth >= min_hops {
            result_keys.extend(next_frontier.clone());
            if shortest {
                result_depths.resize(result_keys.len(), depth);
            }
        }

        // If the frontier is empty, BFS is complete (no more vertices to explore).
        if next_frontier.is_empty() {
            break;
        }

        frontier = next_frontier;
    }

    // Step 3: Build result from return clause, projecting property values.
    let columns = build_columns(return_clause);

    // Determine which table to read full vertex data from. If the hop has a
    // vertex_table, use that; otherwise fall back to the anchor table.
    let proj_table_id = if let Some(ref vt) = hop.vertex_table {
        TableId::new(&vt.keyspace, &vt.table)
    } else {
        anchor_table_id
    };

    // Resolve column names for the projection table (may differ from anchor).
    let proj_col_names = if let Some(ref vt) = hop.vertex_table {
        super::expand::column_names_for_table(schema, &vt.keyspace, &vt.table)
    } else {
        super::expand::column_names_for_table(schema, &anchor.table.keyspace, &anchor.table.table)
    };

    // Determine the variable name for result binding.
    let result_var = hop.var.as_deref().unwrap_or(anchor_var);

    let result_meta = if let Some(vt) = &hop.vertex_table {
        table_metadata_for(schema, &vt.keyspace, &vt.table)
    } else {
        anchor_meta
    };
    // The BFS emits each reachable key once, so a distinct endpoint
    // count can use the frontier size without reading every vertex.
    use crate::parser::Expr;
    if hop.target_props.is_empty()
        && return_clause.items.len() == 1
        && return_clause.order_by.is_empty()
    {
        if let Expr::Function { name, args } = &return_clause.items[0].expr {
            if name.eq_ignore_ascii_case("count")
                && matches!(args.as_slice(),[Expr::Distinct(inner)] if matches!(inner.as_ref(),Expr::Var(v) if v==result_var))
            {
                let rows = if return_clause.limit == Some(0) {
                    vec![]
                } else {
                    vec![vec![serde_json::json!(result_keys.len())]]
                };
                stats.execution_ms = start.elapsed().as_millis() as u64;
                return Ok((
                    columns,
                    crate::executor::stream::stream_from_rows(rows),
                    stats,
                ));
            }
        }
    }
    // No `max_result_rows` break here: it SILENTLY TRUNCATED the result — no
    // error, no flag — so a client could not tell a partial answer from a
    // complete one. Removed with the same reasoning as the expand path
    // (t_4ce82a3e): an unbounded ORDER BY spills below instead of being capped.
    // Traversal is still bounded by `max_var_path_visited`, which limits WORK
    // (a DoS control), not the result buffer.
    //
    // Every row goes straight into a spilling sink: with an ORDER BY, keyed by
    // its order terms evaluated from the row's bindings; without one, keyed by
    // arrival number so the stream keeps production order. Only the BFS result
    // keys stay resident (bounded by `max_var_path_visited`), never the rows.
    let mut acc = RowAcc::new(
        &columns,
        return_clause,
        config,
        "graph_varpath_order_by",
        OrderSemantics::ProjectedColumns,
    )?;
    for (index, key) in result_keys.iter().enumerate() {
        let partition = write_path.read(&proj_table_id, key).await?;
        let hex_id = hex::encode(key.key.as_bytes());

        let row_json = if let Some(ref part) = partition {
            if let (Some(meta), Some(row)) = (result_meta.as_ref(), part.rows.first()) {
                row_to_json(meta, part, row)
            } else {
                eval::partition_to_json(part, &hex_id, &proj_col_names)
            }
        } else {
            serde_json::Value::String(hex_id.clone())
        };
        let mut bindings = HashMap::new();
        bindings.insert(result_var.to_string(), row_json.clone());
        if !hop.target_props.is_empty() {
            let mut target_passes = true;
            for (prop, expected) in &hop.target_props {
                let filter = crate::parser::Expr::Comparison {
                    left: Box::new(crate::parser::Expr::Property {
                        var: result_var.to_string(),
                        name: prop.clone(),
                    }),
                    op: crate::parser::CompareOp::Eq,
                    right: Box::new(expected.clone()),
                };
                if !eval::filter_passes(&filter, &bindings)? {
                    target_passes = false;
                    break;
                }
            }
            if !target_passes {
                continue;
            }
        }
        // Also bind the anchor var so expressions referencing it work.
        if result_var != anchor_var {
            bindings.insert(anchor_var.to_string(), row_json);
        }

        if shortest {
            bindings.insert(
                " path_depth".into(),
                serde_json::json!(result_depths[index]),
            );
            let row = return_clause
                .items
                .iter()
                .map(|item| match &item.expr {
                    Expr::Function { name, args }
                        if name == " shortest_length" && args.len() == 1 =>
                    {
                        eval::eval_expr(&args[0], &bindings)
                    }
                    e => eval::eval_expr(e, &bindings),
                })
                .collect::<Result<Vec<_>>>()?;
            acc.push(row, &bindings)?;
            break;
        }
        let row = super::expand::eval_return_items(&return_clause.items, &bindings)?;
        acc.push(row, &bindings)?;
    }

    // ORDER BY, then DISTINCT, then LIMIT — on the stream.
    //
    // DISTINCT dedups on a hash in first-seen order. It used to sort by debug
    // representation to make duplicates adjacent for `Vec::dedup`, AFTER the
    // ORDER BY sort, silently replacing the order the query asked for.
    let rows = acc.into_stream(return_clause)?;

    stats.execution_ms = start.elapsed().as_millis() as u64;

    Ok((columns, rows, stats))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::physical::Anchor;
    use ferrosa_common::schema::{ColumnDefinition, TableSchema};
    use ferrosa_common::PartitionKey;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_storage::{
        CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
    };
    use std::sync::Arc;
    use std::time::Duration;

    use crate::adjacency::schema::adjacency_keyspace_name;
    use crate::parser::{Direction, Expr, ReturnClause, ReturnItem};
    use crate::planner::logical::ResolvedTable;
    use crate::planner::physical::Hop;

    fn test_config() -> GraphEngineConfig {
        GraphEngineConfig {
            query_timeout: Duration::from_secs(5),
            max_result_rows: 1000,
            max_fan_out_per_hop: 1000,
            max_groups: 1000,
            max_collect_size: 1000,
            max_var_path_visited: 100,
            ..GraphEngineConfig::default()
        }
    }

    fn person_table() -> ResolvedTable {
        ResolvedTable {
            keyspace: "test_ks".to_string(),
            table: "person_v".to_string(),
            graph_type: "vertex".to_string(),
            label: "Person".to_string(),
        }
    }

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        let config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                segment_size: 4096,
                max_segment_age: Duration::from_secs(60),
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
        Arc::new(StorageEngine::new(config, None).unwrap())
    }

    fn make_vertex_schema(keyspace: &str, table: &str) -> TableSchema {
        // Vertex partitions have no clustering columns: the test's
        // `write_vertex` writes a partition-only row (clustering: vec![]).
        TableSchema {
            keyspace: keyspace.to_string(),
            table: table.to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![],
            extensions: Default::default(),
        }
    }

    fn make_adjacency_schema(keyspace: &str, table: &str) -> TableSchema {
        // Adjacency rows carry composite clustering: see `adjacency_clustering`.
        TableSchema {
            keyspace: keyspace.to_string(),
            table: table.to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![ColumnDefinition {
                name: "ck".to_string(),
                type_name: "org.apache.cassandra.db.marshal.BytesType".to_string(),
            }],
            static_columns: vec![],
            regular_columns: vec![],
            extensions: Default::default(),
        }
    }

    /// Create storage and register the vertex table and adjacency table.
    fn setup_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        let storage = test_storage(dir);
        // Register vertex table.
        storage
            .register_table(make_vertex_schema("test_ks", "person_v"))
            .unwrap();
        // Register adjacency table.
        let adj_ks = adjacency_keyspace_name("test_ks");
        storage
            .register_table(make_adjacency_schema(&adj_ks, "adjacency"))
            .unwrap();
        storage
    }

    /// Write a vertex partition for the given key.
    fn write_vertex(storage: &StorageEngine, keyspace: &str, table: &str, key_bytes: &[u8]) {
        let table_id = TableId::new(keyspace, table);
        let dk = DecoratedKey::new(PartitionKey::new(key_bytes.to_vec()));
        let row = Row {
            clustering: vec![],
            cells: vec![],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1),
        };
        storage.write(&table_id, &dk, Arc::new(row), 1).unwrap();
    }

    /// Build an adjacency row clustering key in standard composite layout:
    /// [u16 1][1B direction][u16 label_len][label][u16 id_len][id].
    fn adjacency_clustering(direction: u8, label: &str, neighbor_id: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&1u16.to_be_bytes()); // direction component len
        out.push(direction);
        let label_bytes = label.as_bytes();
        out.extend_from_slice(&(label_bytes.len() as u16).to_be_bytes());
        out.extend_from_slice(label_bytes);
        out.extend_from_slice(&(neighbor_id.len() as u16).to_be_bytes());
        out.extend_from_slice(neighbor_id);
        out
    }

    /// Write an edge `src -> dst` the way the adjacency observer does: an OUT
    /// entry on `src` and an IN entry on `dst`.
    fn write_adjacency(
        storage: &StorageEngine,
        keyspace: &str,
        src: &[u8],
        label: &str,
        dst: &[u8],
    ) {
        use crate::adjacency::schema::{DIRECTION_IN, DIRECTION_OUT};
        let adj_ks = adjacency_keyspace_name(keyspace);
        let adj_table_id = TableId::new(&adj_ks, "adjacency");
        for (owner, direction, other) in [(src, DIRECTION_OUT, dst), (dst, DIRECTION_IN, src)] {
            let dk = DecoratedKey::new(PartitionKey::new(owner.to_vec()));
            let row = Row {
                clustering: adjacency_clustering(direction, label, other),
                cells: vec![],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1),
            };
            storage.write(&adj_table_id, &dk, Arc::new(row), 1).unwrap();
        }
    }

    fn make_anchor(var: &str) -> Anchor {
        Anchor {
            var: Some(var.to_string()),
            table: person_table(),
            props: vec![],
            filters: vec![],
        }
    }

    fn make_hop(var: &str) -> Hop {
        Hop {
            source_var: None,
            var: Some(var.to_string()),
            rel_var: None,
            edge_label: Some("KNOWS".to_string()),
            direction: Direction::Out,
            edge_table: None,
            vertex_table: Some(person_table()),
            prop_filters: vec![],
            target_props: vec![],
        }
    }

    fn simple_return(var: &str) -> ReturnClause {
        ReturnClause {
            distinct: false,
            items: vec![ReturnItem {
                expr: Expr::Var(var.to_string()),
                alias: None,
            }],
            order_by: vec![],
            skip: 0,
            limit: None,
        }
    }

    /// `RETURN 1 IN 2` over a var-length path: an evaluation error must fail
    /// the query. The projection used `eval_expr(..).unwrap_or(Null)`, so it
    /// came back as `Ok` with a Null cell.
    #[tokio::test]
    async fn varpath_projection_error_fails_the_query() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = setup_storage(tmp.path());
        write_vertex(&storage, "test_ks", "person_v", b"A");
        write_adjacency(&storage, "test_ks", b"A", "KNOWS", b"B");
        let wp = WritePath::direct(storage);
        let mut return_clause = simple_return("b");
        return_clause.items[0].expr = Expr::In {
            value: Box::new(Expr::Literal(crate::parser::Literal::Integer(1))),
            list: Box::new(Expr::Literal(crate::parser::Literal::Integer(2))),
        };
        let result = execute_var_length(
            &wp,
            "test_ks",
            &make_anchor("a"),
            &make_hop("b"),
            1,
            1,
            &return_clause,
            &test_config(),
            Instant::now(),
            None,
            None,
        )
        .await;
        match result {
            Err(err) => assert!(err.to_string().contains("IN expects a list"), "{err}"),
            Ok(ok) => panic!(
                "an evaluation error must fail the query, but it returned Ok({:?})",
                ok.rows
            ),
        }
    }

    #[tokio::test]
    async fn varpath_single_hop() {
        // Graph: A -> B (only A is written to person_v; B is discovered via adjacency)
        let tmp = tempfile::tempdir().unwrap();
        let storage = setup_storage(tmp.path());

        // Only write vertex A to the anchor table so that A is the sole anchor.
        write_vertex(&storage, "test_ks", "person_v", b"A");
        write_adjacency(&storage, "test_ks", b"A", "KNOWS", b"B");

        let wp = WritePath::direct(storage);
        let result = execute_var_length(
            &wp,
            "test_ks",
            &make_anchor("a"),
            &make_hop("b"),
            1,
            1,
            &simple_return("b"),
            &test_config(),
            Instant::now(),
            None,
            None,
        )
        .await
        .unwrap();

        // Should find exactly B reachable from A in 1 hop.
        assert_eq!(result.rows.len(), 1);
    }

    /// Every edge has an OUT entry on its source and an IN entry on its target,
    /// so a directed var-length path must read only the entries of its own
    /// direction. Graph: Z -> A -> B; anchored at A.
    #[tokio::test]
    async fn varpath_follows_only_the_hop_direction() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = setup_storage(tmp.path());
        write_vertex(&storage, "test_ks", "person_v", b"A");
        write_adjacency(&storage, "test_ks", b"Z", "KNOWS", b"A");
        write_adjacency(&storage, "test_ks", b"A", "KNOWS", b"B");
        let wp = WritePath::direct(storage);

        for (direction, expected) in [
            (Direction::Out, 1),
            (Direction::In, 1),
            (Direction::Both, 2),
        ] {
            let hop = Hop {
                direction,
                ..make_hop("b")
            };
            let result = execute_var_length(
                &wp,
                "test_ks",
                &make_anchor("a"),
                &hop,
                1,
                2,
                &simple_return("b"),
                &test_config(),
                Instant::now(),
                None,
                None,
            )
            .await
            .unwrap();
            assert_eq!(
                result.rows.len(),
                expected,
                "{direction:?} from A over Z -> A -> B reaches {expected} vertices"
            );
        }
    }

    /// A deleted edge's adjacency entry is a row tombstone; traversal must not
    /// follow it. Graph: A -> B, then the A -> B entry deleted.
    #[tokio::test]
    async fn varpath_does_not_follow_a_deleted_edge() {
        let tmp = tempfile::tempdir().unwrap();
        let storage = setup_storage(tmp.path());
        write_vertex(&storage, "test_ks", "person_v", b"A");
        write_adjacency(&storage, "test_ks", b"A", "KNOWS", b"B");
        let adj_table_id = TableId::new(adjacency_keyspace_name("test_ks"), "adjacency");
        let dk = DecoratedKey::new(PartitionKey::new(b"A".to_vec()));
        let tombstone = Row {
            clustering: adjacency_clustering(
                crate::adjacency::schema::DIRECTION_OUT,
                "KNOWS",
                b"B",
            ),
            cells: vec![],
            // As `expand::tombstone_mutation` deletes an adjacency entry.
            deletion: DeletionTime::new(2, 0),
            primary_key_liveness: LivenessInfo::NONE,
        };
        storage
            .write(&adj_table_id, &dk, Arc::new(tombstone), 2)
            .unwrap();
        let wp = WritePath::direct(storage);

        let result = execute_var_length(
            &wp,
            "test_ks",
            &make_anchor("a"),
            &make_hop("b"),
            1,
            2,
            &simple_return("b"),
            &test_config(),
            Instant::now(),
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(result.rows.len(), 0, "a deleted edge was traversed");
    }

    #[tokio::test]
    async fn varpath_cycle_terminates() {
        // Graph: A -> B -> C -> A (cycle)
        // Only A is in the anchor table; B and C are discovered via BFS.
        let tmp = tempfile::tempdir().unwrap();
        let storage = setup_storage(tmp.path());

        write_vertex(&storage, "test_ks", "person_v", b"A");
        write_adjacency(&storage, "test_ks", b"A", "KNOWS", b"B");
        write_adjacency(&storage, "test_ks", b"B", "KNOWS", b"C");
        write_adjacency(&storage, "test_ks", b"C", "KNOWS", b"A");

        let wp = WritePath::direct(storage);
        let result = execute_var_length(
            &wp,
            "test_ks",
            &make_anchor("a"),
            &make_hop("b"),
            1,
            10,
            &simple_return("b"),
            &test_config(),
            Instant::now(),
            None,
            None,
        )
        .await
        .unwrap();

        // C->A closes a legal directed cycle. A appears once at depth 3.
        assert_eq!(result.rows.len(), 3);
    }

    /// `RETURN b AS who ORDER BY b DESC` over a var-length path.
    ///
    /// Two defects this pins. The rows were pushed into an interim `Vec` and
    /// then drained into the sorter by `spill_order_by`, which collected the
    /// merge back into a `Vec` (`finish_rows`) before the dispatch's buffered
    /// fallback handed it on — so the spill bounded the sort buffer and nothing
    /// else, and no run file outlived the call. And because `b` is not a
    /// projected column name (the column is `who`), the sink refused the query
    /// and `sort_rows` silently skipped the term: the rows came back in BFS
    /// order, not the order asked for.
    ///
    /// Now each row is pushed into the sink as it is produced, with `b` as a
    /// hidden key, and `ExpandVarLength` has a streaming dispatch entry, so the
    /// run files are still on disk while the transport pulls — and the sorter,
    /// spilling on every push, never held more than one row.
    #[tokio::test]
    async fn varpath_order_by_spills_incrementally_and_streams_in_order() {
        use crate::executor::spill::test_support::{spilling_config, TempDirReserver};

        let tmp = tempfile::tempdir().unwrap();
        let storage = setup_storage(tmp.path());
        write_vertex(&storage, "test_ks", "person_v", b"A");
        // Inserted out of order so BFS order is not the sorted order.
        let targets: [&[u8]; 5] = [b"B3", b"B1", b"B4", b"B0", b"B2"];
        for target in targets {
            write_adjacency(&storage, "test_ks", b"A", "KNOWS", target);
        }
        let wp = WritePath::direct(storage);

        let spill_dir = tempfile::tempdir().unwrap();
        let reserver = TempDirReserver::new(spill_dir.path());
        let config = spilling_config(reserver.clone(), test_config());

        let return_clause = ReturnClause {
            distinct: false,
            items: vec![ReturnItem {
                expr: Expr::Var("b".to_string()),
                alias: Some("who".to_string()),
            }],
            order_by: vec![crate::parser::OrderItem {
                expr: Expr::Var("b".to_string()),
                direction: crate::parser::SortDir::Desc,
            }],
            skip: 0,
            limit: None,
        };
        let plan = crate::planner::physical::PhysicalPlan::ExpandVarLength {
            anchor: make_anchor("a"),
            hop: make_hop("b"),
            min_hops: 1,
            max_hops: 1,
            return_clause,
        };

        let (columns, mut rows, _stats) =
            crate::executor::expand::execute_streaming(plan, &wp, "test_ks", &config, None, None)
                .await
                .unwrap();
        assert_eq!(columns, vec!["who".to_string()]);
        assert_eq!(
            reserver.reserved_paths().len(),
            1,
            "the var-length ORDER BY must sort through the spill backend"
        );
        assert!(
            reserver.live_run_files() > 1,
            "the sorted runs must still be on disk while the stream is pulled; \
             a collected result would already have removed them"
        );

        let mut got = Vec::new();
        while let Some(row) = rows.next().await {
            let row = row.unwrap();
            assert_eq!(row.len(), 1, "a hidden sort key leaked into {row:?}");
            got.push(row[0].as_str().unwrap().to_string());
        }
        let mut expected: Vec<String> = targets.iter().map(hex::encode).collect();
        expected.sort();
        expected.reverse();
        assert_eq!(got, expected, "rows must arrive in ORDER BY b DESC order");
    }

    #[tokio::test]
    async fn varpath_budget_exceeded() {
        // Create a chain of vertices that exceeds the visited budget.
        // Only V0000 is in the anchor table; rest are discovered via BFS.
        let tmp = tempfile::tempdir().unwrap();
        let storage = setup_storage(tmp.path());

        let mut config = test_config();
        config.max_var_path_visited = 5;

        // Write only the first vertex to the anchor table.
        write_vertex(&storage, "test_ks", "person_v", b"V0000");

        // Write adjacency chain: V0000->V0001->V0002->...->V0019
        for i in 0..20u32 {
            if i > 0 {
                let prev = format!("V{:04}", i - 1);
                let key = format!("V{i:04}");
                write_adjacency(
                    &storage,
                    "test_ks",
                    prev.as_bytes(),
                    "KNOWS",
                    key.as_bytes(),
                );
            }
        }

        let anchor = Anchor {
            var: Some("a".to_string()),
            table: person_table(),
            props: vec![],
            filters: vec![],
        };

        let wp = WritePath::direct(storage);
        let result = execute_var_length(
            &wp,
            "test_ks",
            &anchor,
            &make_hop("b"),
            1,
            10,
            &simple_return("b"),
            &config,
            Instant::now(),
            None,
            None,
        )
        .await;

        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            format!("{err}").contains("budget exceeded"),
            "expected budget exceeded error, got: {err}"
        );
    }
}

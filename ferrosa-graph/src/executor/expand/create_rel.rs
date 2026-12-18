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

//! CREATE of a relationship between two nodes a MATCH already bound.
//!
//! `MATCH (a ...), (b ...) CREATE (a)-[:R {..}]->(b)` writes one edge row per
//! matched row (t_80d4e74a). An edge row's key names its endpoints by their
//! logical ids (`graph.source` / `graph.target`), so each endpoint is resolved
//! from the exact physical vertex row the MATCH bound, never re-derived from
//! its properties: a re-derivation that encoded a key differently would write
//! an edge to a vertex that does not exist.
//!
//! An edge table stores at most one relationship of a type between two nodes
//! (its key is the endpoint pair). A CREATE that would add a second one fails
//! loud instead of overwriting the first.

use super::*;
use crate::parser::PropMap;
use crate::planner::logical::ResolvedTable;
use crate::planner::physical::RelCreate;

/// One endpoint as the MATCH bound it: its node binding and its vertex table.
pub(crate) struct BoundEndpoint<'a> {
    pub(crate) binding: &'a serde_json::Value,
    pub(crate) table: &'a ResolvedTable,
}

/// Resolve a bound node to the logical id its incident edges store.
async fn endpoint_logical_id(
    write_path: &dyn GraphWrite,
    schema: &Schema,
    endpoint: &BoundEndpoint<'_>,
) -> Result<(Vec<u8>, ferrosa_schema::metadata::table::TableMetadata)> {
    let table = endpoint.table;
    let meta =
        table_metadata_for(Some(schema), &table.keyspace, &table.table).ok_or_else(|| {
            GraphError::Validation(format!(
                "CREATE relationship: vertex table {}.{} has no metadata",
                table.keyspace, table.table
            ))
        })?;
    let value = Some(endpoint.binding);
    let id = object_str(value, "_id").ok_or_else(|| {
        GraphError::Validation(format!(
            "CREATE relationship: the matched '{}' binding is not a node",
            table.label
        ))
    })?;
    let key = DecoratedKey::new(PartitionKey::new(decode_storage_hex(id, "key")?));
    let clustering = match object_str(value, "__ferrosa_clustering") {
        Some(hex_text) => decode_storage_hex(hex_text, "clustering")?,
        None => Vec::new(),
    };
    let table_id = TableId::new(&table.keyspace, &table.table);
    let logical = read_vertex_endpoint(write_path, &meta, &table_id, &key, &clustering)
        .await?
        .ok_or_else(|| {
            GraphError::Validation(format!(
                "CREATE relationship: the matched '{}' node {id} no longer exists",
                table.label
            ))
        })?;
    Ok((logical.key.as_bytes().to_vec(), meta))
}

/// Refuse an endpoint whose label is not the one the edge table declares.
fn check_endpoint_label(
    edge: &ferrosa_schema::metadata::table::TableMetadata,
    declared: &str,
    vertex: &ferrosa_schema::metadata::table::TableMetadata,
) -> Result<()> {
    let (Some(expected), Some(actual)) = (
        edge.extensions.get(declared),
        vertex.extensions.get("graph.label"),
    ) else {
        return Ok(());
    };
    if expected.eq_ignore_ascii_case(actual) {
        return Ok(());
    }
    Err(GraphError::Validation(format!(
        "CREATE relationship {}: {declared} is '{expected}', but the node is a '{actual}'",
        edge.name
    )))
}

/// Write `src -[edge {props}]-> dst` and its adjacency entries. `props` are
/// already evaluated to literals.
pub(crate) async fn create_relationship(
    write_path: &dyn GraphWrite,
    schema: &Schema,
    edge: &ResolvedTable,
    src: BoundEndpoint<'_>,
    dst: BoundEndpoint<'_>,
    props: PropMap,
    timestamp: i64,
) -> Result<()> {
    let meta = table_metadata_for(Some(schema), &edge.keyspace, &edge.table).ok_or_else(|| {
        GraphError::Validation(format!(
            "CREATE relationship: edge table {}.{} has no metadata",
            edge.keyspace, edge.table
        ))
    })?;
    let (Some(source_col), Some(target_col)) = (
        meta.extensions.get("graph.source"),
        meta.extensions.get("graph.target"),
    ) else {
        return Err(GraphError::Validation(format!(
            "CREATE relationship: edge table {}.{} declares no graph.source / graph.target",
            edge.keyspace, edge.table
        )));
    };
    let (src_id, src_meta) = endpoint_logical_id(write_path, schema, &src).await?;
    let (dst_id, dst_meta) = endpoint_logical_id(write_path, schema, &dst).await?;
    check_endpoint_label(&meta, "graph.source_label", &src_meta)?;
    check_endpoint_label(&meta, "graph.target_label", &dst_meta)?;
    let direct = HashMap::from([(source_col.clone(), src_id), (target_col.clone(), dst_id)]);
    let (key, clustering) = build_direct_lookup_shape(&meta, &HashMap::new(), &props, &direct)?
        .ok_or_else(|| {
            GraphError::Validation(format!(
                "CREATE relationship: the key of {}.{} needs columns the endpoints and \
                 properties do not supply",
                edge.keyspace, edge.table
            ))
        })?;
    let table_id = TableId::new(&edge.keyspace, &edge.table);
    refuse_existing_edge(write_path, &table_id, &key, &clustering, &edge.label).await?;
    let property_exprs: HashMap<String, Expr> = props.into_iter().collect();
    let row = Row {
        clustering,
        cells: encode_storage_ordered_cells(&meta, &property_exprs, timestamp)?,
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
    };
    let row = PlannedRow::new(Arc::new(row), ColumnLayout::for_table(&meta)?);
    let strategy = graph_replication_strategy(Some(schema), &edge.keyspace)?;
    let adjacency = explicit_adjacency_for(Some(schema), &table_id, &key, &row, timestamp);
    write_path
        .write(
            &table_id,
            &key,
            row,
            timestamp,
            graph_write_consistency(),
            &strategy,
        )
        .await?;
    write_explicit_adjacency_entries(write_path, &table_id, adjacency, Some(schema)).await
}

/// An edge row is its endpoint pair: a second relationship of the same type
/// between the same nodes has nowhere to go, so refuse it by name.
async fn refuse_existing_edge(
    write_path: &dyn GraphWrite,
    table_id: &TableId,
    key: &DecoratedKey,
    clustering: &[u8],
    label: &str,
) -> Result<()> {
    let Some(partition) = write_path.read(table_id, key).await? else {
        return Ok(());
    };
    if is_partition_dead(&partition) {
        return Ok(());
    }
    let exists = partition
        .rows
        .iter()
        .any(|row| row.clustering == clustering && !crate::adjacency::schema::row_is_deleted(row));
    if exists {
        return Err(GraphError::ConstraintViolation(format!(
            "a :{label} relationship between these two nodes already exists, and {} stores \
             at most one relationship of a type between two nodes; use MERGE to reuse it",
            table_id
        )));
    }
    Ok(())
}

/// Every combination of the MATCH parts' rows, as one spill-backed run, read
/// completely before the first relationship is written. Part `k` runs once
/// per combined row of parts `0..k`; nothing is held in a `Vec`.
async fn match_product(
    parts: Vec<PhysicalPlan>,
    ctx: ExpandCtx<'_>,
) -> Result<(Vec<String>, RowStream<'static>, QueryStats)> {
    use futures::StreamExt as _;
    let mut stats = QueryStats::default();
    let mut columns: Vec<String> = Vec::new();
    let mut product =
        crate::executor::spill::RowRun::new(&columns, ctx.config, "graph_match_create")?;
    product.append(Vec::new())?;
    for part in parts {
        let mut rows = product.finish()?;
        let mut next: Option<crate::executor::spill::RowRun> = None;
        let mut next_columns = columns.clone();
        while let Some(prefix) = rows.next().await {
            let prefix = prefix?;
            let (part_columns, mut part_rows, part_stats) = Box::pin(execute_streaming(
                part.clone(),
                ctx.write_path,
                ctx.keyspace,
                ctx.config,
                ctx.virtual_tables,
                ctx.schema,
            ))
            .await?;
            stats.vertices_read += part_stats.vertices_read;
            stats.edges_read += part_stats.edges_read;
            if next.is_none() {
                next_columns = columns.iter().chain(&part_columns).cloned().collect();
                next = Some(crate::executor::spill::RowRun::new(
                    &next_columns,
                    ctx.config,
                    "graph_match_create",
                )?);
            }
            while let Some(row) = part_rows.next().await {
                let mut combined = prefix.clone();
                combined.extend(row?);
                if let Some(run) = next.as_mut() {
                    run.append(combined)?;
                }
            }
        }
        columns = next_columns;
        product = match next {
            Some(run) => run,
            // No prefix row: the product is empty whatever the later parts hold.
            None => {
                crate::executor::spill::RowRun::new(&columns, ctx.config, "graph_match_create")?
            }
        };
    }
    Ok((columns, product.finish()?, stats))
}

/// Whether the MATCH ... CREATE WHERE accepts a combined row. openCypher keeps
/// a row only when the predicate is `true`; `false` and `null` drop it.
fn where_accepts(
    filter: Option<&Expr>,
    bindings: &HashMap<String, serde_json::Value>,
) -> Result<bool> {
    let Some(filter) = filter else {
        return Ok(true);
    };
    match eval::eval_expr(filter, bindings)? {
        serde_json::Value::Bool(keep) => Ok(keep),
        serde_json::Value::Null => Ok(false),
        other => Err(GraphError::Validation(format!(
            "WHERE must evaluate to a boolean, got {other}"
        ))),
    }
}

/// Evaluate a relationship's property expressions against one matched row.
fn row_props(props: &PropMap, bindings: &HashMap<String, serde_json::Value>) -> Result<PropMap> {
    props
        .iter()
        .map(|(name, expr)| {
            let value = eval::eval_expr(expr, bindings)?;
            if let serde_json::Value::Array(items) = value {
                let values = items
                    .into_iter()
                    .map(|item| match item {
                        serde_json::Value::String(s) => Ok(Expr::Literal(Literal::String(s))),
                        _ => Err(GraphError::Validation(format!(
                            "relationship property '{name}' requires a list of strings"
                        ))),
                    })
                    .collect::<Result<Vec<_>>>()?;
                return Ok((name.clone(), Expr::List(values)));
            }
            let literal = json_value_to_expr(&value).ok_or_else(|| {
                GraphError::Validation(format!(
                    "CREATE relationship property '{name}' evaluated to {value}, which is \
                     not a scalar property value"
                ))
            })?;
            Ok((name.clone(), literal))
        })
        .collect()
}

/// The inputs of one MATCH ... CREATE statement, shared by every row.
pub(crate) struct MatchCreate<'a> {
    pub(crate) return_clause: Option<&'a ReturnClause>,
    pub(crate) filter: Option<&'a Expr>,
    pub(crate) rels: &'a [RelCreate],
    pub(crate) endpoint_tables: &'a HashMap<String, ResolvedTable>,
}

/// Write the statement's relationships for one combined matched row.
async fn create_row_relationships(
    ctx: ExpandCtx<'_>,
    schema: &Schema,
    statement: &MatchCreate<'_>,
    bindings: &HashMap<String, serde_json::Value>,
    timestamp: i64,
) -> Result<()> {
    let endpoint = |var: &String| -> Result<BoundEndpoint<'_>> {
        let (Some(binding), Some(table)) = (bindings.get(var), statement.endpoint_tables.get(var))
        else {
            return Err(GraphError::Internal(format!(
                "MATCH ... CREATE: the matched row does not bind '{var}'"
            )));
        };
        Ok(BoundEndpoint { binding, table })
    };
    for rel in statement.rels {
        let props = row_props(&rel.props, bindings)?;
        create_relationship(
            ctx.write_path,
            schema,
            &rel.edge,
            endpoint(&rel.src_var)?,
            endpoint(&rel.dst_var)?,
            props,
            timestamp,
        )
        .await?;
    }
    Ok(())
}

/// Execute `MATCH ... CREATE (a)-[:R]->(b)`: read the whole match set into a
/// spill-backed run first (a relationship written mid-read could change what
/// the same statement still matches), then write each row's relationships.
/// A MATCH that finds nothing writes nothing.
pub(crate) async fn execute_match_create(
    parts: Vec<PhysicalPlan>,
    statement: MatchCreate<'_>,
    ctx: ExpandCtx<'_>,
) -> StreamingPlanResult<'static> {
    use futures::StreamExt as _;
    let schema = ctx.schema.ok_or_else(|| {
        GraphError::Validation("CREATE relationship requires graph schema metadata".into())
    })?;
    let (columns, mut rows, mut stats) = match_product(parts, ctx).await?;
    let timestamp = now_micros();
    let mut returned = mutation_returns(
        statement.return_clause,
        ctx.config,
        "graph_create_rel_return",
    )?;
    while let Some(row) = rows.next().await {
        let bindings: HashMap<String, serde_json::Value> =
            columns.iter().cloned().zip(row?).collect();
        if !where_accepts(statement.filter, &bindings)? {
            continue;
        }
        create_row_relationships(ctx, schema, &statement, &bindings, timestamp).await?;
        if let (Some(rc), Some(acc)) = (statement.return_clause, returned.as_mut()) {
            let mut bindings = bindings;
            for rel in statement.rels {
                if let Some(var) = &rel.var {
                    let mut data = serde_json::json!({"_type":rel.edge.label});
                    for (key, expr) in &rel.props {
                        data[key] = eval::eval_expr(expr, &bindings)?;
                    }
                    bindings.insert(var.clone(), data);
                }
            }
            project_mutation(acc, rc, &bindings)?;
        }
    }
    stats.execution_ms = ctx.start.elapsed().as_millis() as u64;
    if let (Some(rc), Some(acc)) = (statement.return_clause, returned) {
        return Ok((build_columns(rc), acc.into_stream(rc)?, stats));
    }
    Ok(produced(GraphResult {
        columns: vec![],
        rows: vec![],
        stats,
    }))
}

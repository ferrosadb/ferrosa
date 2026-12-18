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

//! Module: `CREATE INDEX` / `DROP INDEX` (Oban's migrations).
//!
//! Ferrosa's secondary indexes (`ferrosa-index`, built through `DdlPath`) cover ONE column.
//! So:
//!
//! * a **single-column, non-partial `btree`/`hash` index in ascending order** is a real
//!   secondary index (`DdlExecutor::create_index`, which waits for backfill on a standalone
//!   node and is refused on pair/cluster until replica readiness exists — the existing
//!   `t_9fba4678` gap);
//! * a **composite, partial, `DESC` or `gin` index is accepted and recorded, but builds
//!   nothing and is never used for planning**: queries that would have used it scan. This is
//!   stated here and in the README rather than pretended otherwise. Its predicate must parse.
//!
//! vector index uses the physical vector catalog and the storage readiness check.
//! Every other index is recorded on its table as `pg.index.<name>` = a JSON description
//! (`""` once dropped). Index names are unique per schema (`42P07`); `IF NOT EXISTS` over an
//! existing name is a no-op. `DROP INDEX` of a recorded index removes the record (and the
//! physical index, if built); the indexes behind a primary or foreign key cannot be dropped
//! (`0A000`); a missing name is `42704` unless `IF EXISTS`. Both are transactional DDL.
//! `UNIQUE`, expression keys, `CONCURRENTLY` and other methods are refused at parse time.
//!
//! Last revised: 2026-11-08

use std::collections::HashMap;

use ferrosa_schema::{SchemaSnapshot, TableUpdates};
use ferrosa_sql::{CreateIndexStmt, DropIndexStmt};

use crate::ddl::{DdlEnv, DdlExecutor};
use crate::messages::BackendMessage;
use crate::query::error_response;

const INDEX_PREFIX: &str = "pg.index.";

fn record_key(name: &str) -> String {
    format!("{INDEX_PREFIX}{name}")
}

/// The table in `keyspace` that records index `name`, if any.
fn owner(view: &SchemaSnapshot, keyspace: &str, name: &str) -> Option<String> {
    let key = record_key(name);
    view.tables
        .iter()
        .find(|((ks, _), meta)| {
            ks == keyspace && meta.extensions.get(&key).is_some_and(|v| !v.is_empty())
        })
        .map(|((_, table), _)| table.clone()) // the owner's name outlives the snapshot borrow
}

fn physical(view: &SchemaSnapshot, keyspace: &str, name: &str) -> Option<String> {
    view.indexes
        .keys()
        .find(|(ks, _, idx)| ks == keyspace && idx == name)
        .map(|(_, table, _)| table.clone()) // as above
}

async fn record(
    executor: &dyn DdlExecutor,
    keyspace: &str,
    table: &str,
    name: &str,
    value: String,
) -> Result<(), BackendMessage> {
    let updates = TableUpdates {
        params: None,
        add_columns: Vec::new(),
        drop_columns: Vec::new(),
        extensions: Some(HashMap::from([(record_key(name), value)])),
    };
    executor
        .alter_table(keyspace, table, updates)
        .await
        .map_err(|e| error_response("58000", &format!("index DDL failed: {e}")))
}

fn done(tag: &str) -> Vec<BackendMessage> {
    vec![BackendMessage::CommandComplete {
        tag: tag.to_string(),
    }]
}

/// `CREATE INDEX`.
pub(crate) async fn execute_create_index(
    env: DdlEnv<'_>,
    executor: &dyn DdlExecutor,
    stmt: CreateIndexStmt,
) -> Vec<BackendMessage> {
    let keyspace = stmt.table.schema.as_deref().unwrap_or(env.default_schema);
    let Some(meta) = env
        .view
        .tables
        // The table map is keyed by an owned pair, so a lookup needs one.
        .get(&(keyspace.to_string(), stmt.table.table.clone()))
    else {
        return vec![error_response(
            "42P01",
            &format!("relation \"{}\" does not exist", stmt.table.table),
        )];
    };
    if let Some((missing, _)) = stmt
        .columns
        .iter()
        .find(|(c, _)| !meta.columns.contains_key(c))
    {
        return vec![error_response(
            "42703",
            &format!("column \"{missing}\" does not exist"),
        )];
    }
    let taken = owner(&env.view, keyspace, &stmt.name).is_some()
        || physical(&env.view, keyspace, &stmt.name).is_some()
        || env
            .view
            .tables
            // As above: an owned key for the lookup.
            .contains_key(&(keyspace.to_string(), stmt.name.clone()));
    if taken {
        if stmt.if_not_exists {
            return done("CREATE INDEX");
        }
        return vec![error_response(
            "42P07",
            &format!("relation \"{}\" already exists", stmt.name),
        )];
    }
    if matches!(stmt.method.as_str(), "hnsw" | "ivfflat") {
        return create_vector_index(executor, keyspace, meta, &stmt).await;
    }
    let builds = stmt.columns.len() == 1
        && !stmt.columns[0].1
        && stmt.predicate.is_none()
        && stmt.method != "gin";
    let description = serde_json::json!({
        "method": stmt.method,
        "columns": stmt.columns,
        "predicate": stmt.predicate,
        "physical": builds,
    })
    .to_string();
    let table = stmt.table.table;
    if let Err(e) = record(executor, keyspace, &table, &stmt.name, description).await {
        return vec![e];
    }
    if builds {
        let column = [stmt.columns[0].0.clone()]; // the executor takes a column slice
        if let Err(e) = executor
            .create_index(keyspace, &table, &stmt.name, &column)
            .await
        {
            return vec![error_response(
                "58000",
                &format!("the index was recorded but building it failed: {e}"),
            )];
        }
    }
    done("CREATE INDEX")
}

/// Physical metadata carries ownership and operator class so schema replay,
/// catalog visibility and DROP all consult the same record.
pub(crate) fn is_pg_vector_index(index: &ferrosa_schema::IndexMetadata) -> bool {
    index.index_type == ferrosa_index::IndexType::Vector && index.options.contains_key("pg_opclass")
}

async fn create_vector_index(
    executor: &dyn DdlExecutor,
    ks: &str,
    meta: &ferrosa_schema::TableMetadata,
    stmt: &CreateIndexStmt,
) -> Vec<BackendMessage> {
    use ferrosa_common::cql_type::CqlType;
    let [(column, false)] = stmt.columns.as_slice() else {
        return vec![error_response("0A000", "vector index requires one column")];
    };
    let col = &meta.columns[column];
    if col.kind != ferrosa_schema::ColumnKind::Regular
        || !matches!(ferrosa_row_bridge::parse_cql_type(&col.column_type),Ok(CqlType::Vector(element,1..=2000)) if *element==CqlType::Float)
    {
        return vec![error_response(
            "42804",
            "vector index requires a regular vector(float) column of dimension 1 to 2000",
        )];
    }
    let opclass = stmt.vector_opclass.as_deref().unwrap_or_default();
    let metric = match opclass {
        "vector_l2_ops" => "euclidean",
        "vector_cosine_ops" => "cosine",
        "vector_ip_ops" => "dot_product",
        _ => {
            return vec![error_response(
                "42704",
                "unknown vector index operator class",
            )]
        }
    };
    let mut options = HashMap::from([
        ("method".into(), stmt.method.clone()),
        ("similarity_function".into(), metric.into()),
        ("pg_opclass".into(), opclass.into()),
    ]);
    if stmt.method == "ivfflat" {
        options.insert("lists".into(), "1".into());
    } else {
        options.insert("m".into(), "16".into());
        options.insert("ef_construction".into(), "64".into());
    }
    let index = ferrosa_schema::IndexMetadata {
        keyspace: ks.into(),
        table: meta.name.clone(),
        name: stmt.name.clone(),
        index_type: ferrosa_index::IndexType::Vector,
        target_columns: vec![column.clone()],
        filter_predicate: None,
        options,
    };
    match executor.create_vector_index(index, meta.id).await {
        Ok(()) => done("CREATE INDEX"),
        Err(e) => vec![error_response(
            "58000",
            &format!("vector index build failed: {e}"),
        )],
    }
}

/// `DROP INDEX`.
pub(crate) async fn execute_drop_index(
    env: DdlEnv<'_>,
    executor: &dyn DdlExecutor,
    stmt: DropIndexStmt,
) -> Vec<BackendMessage> {
    for target in stmt.names {
        let keyspace = target.schema.as_deref().unwrap_or(env.default_schema);
        let name = target.table;
        if let Some(index) = env
            .view
            .indexes
            .values()
            .find(|idx| idx.keyspace == keyspace && idx.name == name && is_pg_vector_index(idx))
        {
            if let Err(e) = executor.drop_index(keyspace, &index.table, &name).await {
                return vec![error_response("58000", &format!("DROP INDEX failed: {e}"))];
            }
            continue;
        }
        let Some(table) = owner(&env.view, keyspace, &name) else {
            if physical(&env.view, keyspace, &name).is_some() {
                return vec![error_response(
                    "0A000",
                    &format!(
                        "index \"{name}\" backs a primary or foreign key and cannot be dropped"
                    ),
                )];
            }
            if stmt.if_exists {
                continue;
            }
            return vec![error_response(
                "42704",
                &format!("index \"{name}\" does not exist"),
            )];
        };
        if physical(&env.view, keyspace, &name).is_some() {
            if let Err(e) = executor.drop_index(keyspace, &table, &name).await {
                return vec![error_response("58000", &format!("DROP INDEX failed: {e}"))];
            }
        }
        if let Err(e) = record(executor, keyspace, &table, &name, String::new()).await {
            return vec![e];
        }
    }
    done("DROP INDEX")
}

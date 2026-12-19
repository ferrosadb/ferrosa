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

//! Module: Postgres DDL execution (T-132a): `CREATE TABLE [IF NOT EXISTS]`.
//!
//! Responsibility: turn a parsed `Statement::CreateTable` into a
//! `TableMetadata` and apply it through the SAME schema-change path CQL
//! `CREATE TABLE` uses (`ferrosa_cluster::ddl_path::DdlPath`: direct in
//! standalone mode, coordinator in pair mode, Raft-replicated in cluster mode).
//! There is no second path: [`ClusterDdl`] is a thin adapter over `DdlPath`.
//! Correctness: every refusal is a typed SQLSTATE naming the cause. A type with
//! no `pg_types` mapping is `42704`; `json`/`jsonb` create a CQL `jsonb` column
//! (T-161a; `json` is stored as jsonb, D11), checked by
//! `Schema::check_create_table_jsonb` (the T-154a placement rule only — the
//! T-300 jsonb DDL gate is REMOVED); nothing is stored under a guessed type.
//! Last revised: 2026-10-15
//! Last changed: the T-300 jsonb DDL gate was REMOVED, so the propose-side check
//! is placement-only (T-154a).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use async_trait::async_trait;
use ferrosa_cluster::ddl_path::DdlPath;
use ferrosa_cluster::pair::ddl::DdlOperation;
use ferrosa_common::cql_type::CqlType;
use ferrosa_common::timeuuid::{is_reserved_column_name, SYNTHETIC_KEY_COLUMN};
use ferrosa_schema::{
    ClusteringOrder, ColumnKind, ColumnMetadata, Schema, SchemaSnapshot, TableMetadata,
    TableParams, TableUpdates,
};
use ferrosa_sql::{
    AlterOperation, AlterTableStmt, ColumnDef, CreateTableStmt, DropTableStatement, PgType,
};
use indexmap::IndexMap;

use crate::messages::BackendMessage;
use crate::pg_types::{cql_type_for_pg_name, PgTypeError};
use crate::query::error_response;

/// The table extension holding a table's `COMMENT ON TABLE` text. An empty value is no
/// comment (PostgreSQL treats `IS ''` like `IS NULL`), which is also how a comment is
/// removed: table extensions can be set but not deleted.
pub(crate) const COMMENT_EXTENSION: &str = "pg.comment";

/// Applies schema changes for the Postgres front-end.
///
/// Implemented by [`ClusterDdl`] (the production path). A failure is reported
/// as a message string; the caller maps it to `58000` (system error).
#[async_trait]
pub trait DdlExecutor: Send + Sync {
    fn recovery_leader(&self) -> bool {
        false
    }
    async fn transactional_create(
        &self,
        _table: &TableMetadata,
        _phase: ferrosa_cluster::ddl_path::CreatePhase,
    ) -> Result<(), String> {
        Err("private CREATE requires Raft".into())
    }
    /// Register the built-in vector extension. False means already registered.
    async fn register_vector(
        &self,
        _entry: ferrosa_schema::registry::VectorRegistration,
    ) -> Result<bool, String> {
        Err("extension registration requires standalone DDL".into())
    }
    /// Create `table` through the deployment's schema-change path.
    async fn create_table(&self, table: TableMetadata) -> Result<(), String>;
    /// Drop `keyspace.table` through the same path. A missing table is the
    /// caller's concern (it checks existence first); this reports only apply
    /// failures.
    async fn drop_table(&self, keyspace: &str, table: &str) -> Result<(), String>;
    /// Apply `updates` to `keyspace.table` through the same path.
    async fn alter_table(
        &self,
        keyspace: &str,
        table: &str,
        updates: TableUpdates,
    ) -> Result<(), String>;
    /// Install physical vector index metadata and confirm coverage on this table generation.
    async fn create_vector_index(
        &self,
        _index: ferrosa_schema::IndexMetadata,
        _table_id: uuid::Uuid,
    ) -> Result<(), String> {
        Err("vector indexes require a vector-capable DDL executor".into())
    }
    /// Create an ordinary secondary index over `columns`.
    async fn create_index(
        &self,
        keyspace: &str,
        table: &str,
        name: &str,
        columns: &[String],
    ) -> Result<(), String>;
    /// Store a user function (D13: a PL/pgSQL function) through the same path a CQL
    /// `CREATE FUNCTION` uses, so it replicates the same way.
    async fn create_function(
        &self,
        _function: ferrosa_schema::UserFunctionMetadata,
    ) -> Result<(), String> {
        Err("this schema-change path cannot store functions".into())
    }
    /// Remove a user function overload through the same path.
    async fn drop_function(
        &self,
        _keyspace: &str,
        _name: &str,
        _arg_types: Vec<CqlType>,
    ) -> Result<(), String> {
        Err("this schema-change path cannot drop functions".into())
    }
    /// Drop the secondary index `name` on `keyspace.table` through the same path.
    ///
    /// The default refuses by name, so an executor that cannot drop an index says so
    /// rather than reporting a drop it did not perform.
    async fn drop_index(&self, keyspace: &str, table: &str, name: &str) -> Result<(), String> {
        Err(format!(
            "this schema-change executor cannot drop index {keyspace}.{table}.{name}"
        ))
    }
}

/// [`DdlExecutor`] over the shared, atomically swappable [`DdlPath`] that the
/// CQL router also holds, so Postgres DDL is replicated exactly as CQL DDL is.
/// Index creation additionally requires completed backfill before success.
/// Currently only Direct can establish that readiness; pair/cluster index
/// creation is refused until their replica readiness protocol is available.
pub struct ClusterDdl {
    path: Arc<ArcSwap<DdlPath>>,
}

/// The DDL path to run on, with cluster formation waited out (bounded).
///
/// A forming path can neither commit a DDL nor report truthfully what happened
/// to it, so DDL never runs on one (forge t_0cfbb511).
async fn settled(path: &ArcSwap<DdlPath>) -> Result<Arc<DdlPath>, String> {
    ferrosa_cluster::ddl_path::load_settled(path, ferrosa_cluster::ddl_path::FORMING_DDL_WAIT)
        .await
        .map_err(|e| e.to_string())
}

impl ClusterDdl {
    pub fn new(path: Arc<ArcSwap<DdlPath>>) -> Self {
        Self { path }
    }
}

#[async_trait]
impl DdlExecutor for ClusterDdl {
    fn recovery_leader(&self) -> bool {
        self.path.load().private_recovery_leader()
    }
    async fn transactional_create(
        &self,
        table: &TableMetadata,
        phase: ferrosa_cluster::ddl_path::CreatePhase,
    ) -> Result<(), String> {
        settled(&self.path)
            .await?
            .transactional_create(Box::new(table.clone()), phase)
            .await
    }
    async fn register_vector(
        &self,
        entry: ferrosa_schema::registry::VectorRegistration,
    ) -> Result<bool, String> {
        let path = settled(&self.path).await?;
        let DdlPath::Direct { schema, engine } = path.as_ref() else {
            return Err("extension registration requires standalone DDL".into());
        };
        crate::pg_extension::install(schema.clone(), engine.data_dir().to_path_buf(), entry).await
    }
    async fn create_table(&self, mut table: TableMetadata) -> Result<(), String> {
        let path = settled(&self.path).await?;
        for column in table.columns.keys() {
            // Existing and replicated BIGSERIAL tables retain their D15 generator.
            if matches!(path.as_ref(), DdlPath::Direct { .. })
                && crate::pg_default::is_bigserial(&table, column)
            {
                table.extensions.insert(
                    format!("pg.bigserial_sequence.{column}"),
                    uuid::Uuid::new_v4().to_string(),
                );
            }
            if let Some(id) = crate::serial_int4::sequence(&table, column)? {
                let DdlPath::Direct { engine, .. } = path.as_ref() else {
                    return Err("SERIAL requires standalone DDL".into());
                };
                crate::serial_int4::allocate(engine.data_dir().to_path_buf(), id, None).await?;
            }
        }
        path.execute(DdlOperation::CreateTable(Box::new(table)))
            .await
            .map_err(|e| e.to_string())
    }

    async fn drop_table(&self, keyspace: &str, table: &str) -> Result<(), String> {
        let path = settled(&self.path).await?;
        path.execute(DdlOperation::DropTable {
            keyspace: keyspace.to_string(),
            table: table.to_string(),
        })
        .await
        .map_err(|e| e.to_string())
    }

    async fn alter_table(
        &self,
        keyspace: &str,
        table: &str,
        updates: TableUpdates,
    ) -> Result<(), String> {
        let path = settled(&self.path).await?;
        path.execute(DdlOperation::AlterTable {
            keyspace: keyspace.to_string(),
            table: table.to_string(),
            updates: Box::new(updates),
        })
        .await
        .map_err(|e| e.to_string())
    }

    async fn create_function(
        &self,
        function: ferrosa_schema::UserFunctionMetadata,
    ) -> Result<(), String> {
        let path = settled(&self.path).await?;
        path.execute(DdlOperation::CreateFunction(function))
            .await
            .map_err(|e| e.to_string())
    }

    async fn drop_function(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: Vec<CqlType>,
    ) -> Result<(), String> {
        let path = settled(&self.path).await?;
        path.execute(DdlOperation::DropFunction {
            keyspace: keyspace.to_string(),
            name: name.to_string(),
            arg_types,
        })
        .await
        .map_err(|e| e.to_string())
    }

    async fn create_index(
        &self,
        keyspace: &str,
        table: &str,
        name: &str,
        columns: &[String],
    ) -> Result<(), String> {
        let path = settled(&self.path).await?;
        // Schema agreement is not replica build readiness. Until the pair /
        // cluster protocol supplies that evidence, refuse rather than vouch
        // for remote read sources using just this node's tracker.
        let DdlPath::Direct { schema, engine } = path.as_ref() else {
            return Err(format!(
                "PostgreSQL index DDL on {} requires replica index readiness; \
                 schema apply acknowledgement alone is insufficient",
                path.kind()
            ));
        };
        let table_key = (keyspace.to_string(), table.to_string());
        let table_uuid = schema
            .snapshot()
            .tables
            .get(&table_key)
            .ok_or_else(|| format!("index table {keyspace}.{table} does not exist"))?
            .id;
        let index = ferrosa_cluster::pair::ddl::secondary_index(keyspace, table, name, columns);
        path.execute(DdlOperation::CreateIndex(index))
            .await
            .map_err(|e| e.to_string())?;

        // Run only after apply has released its lifecycle/compaction guards.
        // No spawned waiter: dropping this future cancels the wait, while
        // already-applied DDL and background build jobs remain durable.
        let table_id = ferrosa_storage::TableId::new(keyspace, table);
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if !Arc::ptr_eq(&path, &self.path.load_full()) {
                    return Err(format!(
                        "DDL path changed while awaiting index {keyspace}.{table}.{name}"
                    ));
                }
                if index_ready(schema, engine, &table_id, table_uuid, name)? {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| {
            format!(
                "timed out after 30s waiting for index {keyspace}.{table}.{name}; \
                 backfill is still pending or deferred (schema was applied)"
            )
        })?
    }

    async fn create_vector_index(
        &self,
        index: ferrosa_schema::IndexMetadata,
        table_id: uuid::Uuid,
    ) -> Result<(), String> {
        let path = settled(&self.path).await?;
        let DdlPath::Direct { schema, engine } = path.as_ref() else {
            return Err("replicated vector index readiness is unavailable".into());
        };
        let key = (index.keyspace.clone(), index.table.clone());
        let idx_key = (
            index.keyspace.clone(),
            index.table.clone(),
            index.name.clone(),
        );
        let tid = ferrosa_storage::TableId::new(&index.keyspace, &index.table);
        let current = || {
            schema.snapshot().tables.get(&key).map(|m| m.id) == Some(table_id)
                && Arc::ptr_eq(&path, &self.path.load_full())
        };
        if !current() {
            return Err("vector index table generation or deployment changed".into());
        }
        if schema.snapshot().indexes.contains_key(&idx_key) {
            return Err("vector index already exists".into());
        }
        path.execute(DdlOperation::CreateIndex(index.clone()))
            .await
            .map_err(|e| e.to_string())?;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                {
                    let _lease = schema.lifecycle_read();
                    if !current() {
                        return Err("vector index table generation or deployment changed".into());
                    }
                    if !schema.snapshot().indexes.get(&idx_key).is_some_and(|i| {
                        i.index_type == index.index_type
                            && i.target_columns == index.target_columns
                            && i.options == index.options
                    }) {
                        return Err("vector index schema registration missing or changed".into());
                    }
                    // Poll only this index's in-memory generation set. An empty set
                    // also describes an absent index, so confirm registration and
                    // verify the artifacts once before acknowledging the DDL.
                    if engine
                        .vector_generations_pending(&tid, &index.name)
                        .map_err(|e| e.to_string())?
                        .is_empty()
                    {
                        let checks = engine
                            .check_vector_indexes(&tid, 0)
                            .map_err(|e| e.to_string())?;
                        let check = checks
                            .iter()
                            .find(|c| c.index_name == index.name)
                            .ok_or_else(|| {
                                "missing physical vector index registration".to_string()
                            })?;
                        if check.verify.pending != 0 {
                            return Err(
                                "vector index sidecars failed verification after backfill".into()
                            );
                        }
                        return Ok(());
                    }
                    // Registration can lose admission to a concurrent index
                    // build. Retry the pending work under the same engine cap.
                    engine.start_vector_repairs(&tid);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .map_err(|_| {
            "vector index registered but backfill remains incomplete after 30s".to_string()
        })?
    }

    async fn drop_index(&self, keyspace: &str, table: &str, name: &str) -> Result<(), String> {
        self.drop_index_now(keyspace, table, name).await
    }
}

impl ClusterDdl {
    async fn drop_index_now(&self, keyspace: &str, table: &str, name: &str) -> Result<(), String> {
        let path = settled(&self.path).await?;
        path.execute(DdlOperation::DropIndex {
            keyspace: keyspace.to_string(),
            table: table.to_string(),
            index: name.to_string(),
        })
        .await
        .map_err(|e| e.to_string())
    }
}

/// Observe current coverage, including compaction replacements, without
/// retaining any schema lease across an await or modifying the build tracker.
fn index_ready(
    schema: &Schema,
    engine: &ferrosa_storage::StorageEngine,
    table: &ferrosa_storage::TableId,
    table_uuid: uuid::Uuid,
    name: &str,
) -> Result<bool, String> {
    let _lease = schema.lifecycle_read();
    let key = (table.keyspace().to_string(), table.table().to_string());
    let target = format!("{}.{}.{name}", table.keyspace(), table.table());
    if schema.snapshot().tables.get(&key).map(|meta| meta.id) != Some(table_uuid) {
        return Err(format!(
            "table generation retired while awaiting index {target}"
        ));
    }
    if !engine.declares_index(table, name) {
        return Err(format!("index {target} is not registered in storage"));
    }
    let state = engine
        .index_tracker()
        .get_state(table.keyspace(), table.table(), name)
        .ok_or_else(|| format!("index {target} is not registered in the build tracker"))?;
    if let ferrosa_storage::index::IndexStatus::Failed { error, .. } = state.status {
        return Err(format!("index {target} build failed: {error}"));
    }
    Ok(engine.index_is_current(table, name))
}

/// What a DDL statement runs against: the schema registry, the *view* it plans against,
/// and the executor that applies (autocommit) or buffers (inside a transaction block,
/// [`crate::ddl_txn::Recorder`]) the change.
///
/// `view` is the committed schema in autocommit, and the committed schema with the
/// block's buffered DDL applied inside a transaction ([`crate::ddl_txn::DdlBatch::view`]),
/// so a statement sees the tables and columns earlier statements in its block created.
#[derive(Clone)]
pub(crate) struct DdlEnv<'a> {
    pub(crate) executor: Option<&'a dyn DdlExecutor>,
    pub(crate) schema: &'a Schema,
    pub(crate) view: Arc<SchemaSnapshot>,
    pub(crate) default_schema: &'a str,
    /// Reads existing rows for the validations some ALTERs need (`ddl_alter`).
    pub(crate) probe: Option<&'a dyn crate::ddl_alter::RowProbe>,
}

/// Execute one DDL statement. In autocommit (`txn` is `None`) the change is applied now,
/// through the deployment's schema-change path; inside a transaction block it is buffered
/// into the block's [`crate::ddl_txn::DdlBatch`] and planned against the block's view, to
/// be replayed at `COMMIT` (see [`crate::ddl_txn`]). The statement is moved in.
pub(crate) async fn execute_ddl_statement(
    executor: Option<&dyn DdlExecutor>,
    schema: &Schema,
    default_schema: &str,
    stmt: ferrosa_sql::Statement,
    txn: Option<&mut crate::txn_write_set::TxnWriteSet>,
    probe: Option<&dyn crate::ddl_alter::RowProbe>,
) -> Vec<BackendMessage> {
    let Some(set) = txn else {
        let env = DdlEnv {
            executor,
            schema,
            view: schema.snapshot(),
            default_schema,
            probe,
        };
        return dispatch_ddl(env, stmt).await;
    };
    let batch = set.ddl_batch_mut();
    let view = batch.view(schema);
    let recorder = crate::ddl_txn::Recorder::new(batch, schema);
    // No schema-change path means no DDL at all, buffered or not: COMMIT could not apply it.
    let executor = executor.map(|_| &recorder as &dyn DdlExecutor);
    let env = DdlEnv {
        executor,
        schema,
        view,
        default_schema,
        probe,
    };
    dispatch_ddl(env, stmt).await
}

async fn dispatch_ddl(env: DdlEnv<'_>, stmt: ferrosa_sql::Statement) -> Vec<BackendMessage> {
    use ferrosa_sql::Statement;
    match stmt {
        Statement::CreateTable(create) => execute_create_table(env, &create).await,
        Statement::DropTable(drop) => execute_drop_table(env, &drop).await,
        Statement::AlterTable(alter) => execute_alter_table(env, &alter).await,
        Statement::Comment(comment) => execute_comment(env, *comment).await,
        Statement::CreateType(create) => execute_create_type(env, *create).await,
        Statement::AlterType(alter) => execute_alter_type(env, *alter).await,
        Statement::CreateIndex(create) => match env.executor {
            Some(executor) => {
                crate::pg_index::execute_create_index(env.clone(), executor, *create).await
            }
            None => refuse(
                "0A000",
                "CREATE INDEX is not available: no schema-change path",
            ),
        },
        Statement::DropIndex(drop) => match env.executor {
            Some(executor) => {
                crate::pg_index::execute_drop_index(env.clone(), executor, *drop).await
            }
            None => refuse(
                "0A000",
                "DROP INDEX is not available: no schema-change path",
            ),
        },
        other => refuse(
            "XX000",
            &format!("internal: {other:?} is not a DDL statement"),
        ),
    }
}

/// `CREATE TYPE [schema.]name AS ENUM (...)`: create the keyspace's hidden metadata table
/// if this is its first enum, then record the type in it (see [`crate::pg_enum`]). Both are
/// schema changes through the executor, so the statement is transactional DDL.
async fn execute_create_type(
    env: DdlEnv<'_>,
    stmt: ferrosa_sql::CreateTypeStmt,
) -> Vec<BackendMessage> {
    let Some(executor) = env.executor else {
        return refuse(
            "0A000",
            "CREATE TYPE is not available: this server has no schema-change path",
        );
    };
    let keyspace = stmt.name.schema.as_deref().unwrap_or(env.default_schema);
    let name = stmt.name.table;
    if !env.view.keyspaces.contains_key(keyspace) {
        return refuse("3F000", &format!("schema \"{keyspace}\" does not exist"));
    }
    match crate::pg_enum::lookup(&env.view, keyspace, &name) {
        Ok(None) => {}
        Ok(Some(_)) => return refuse("42710", &format!("type \"{name}\" already exists")),
        Err(error) => return vec![error],
    }
    let ty = match crate::pg_enum::EnumType::create(stmt.labels) {
        Ok(ty) => ty,
        Err(error) => return vec![error],
    };
    let meta_key = (keyspace.to_string(), crate::pg_enum::META_TABLE.to_string());
    if !env.view.tables.contains_key(&meta_key) {
        if let Err(error) = executor
            .create_table(crate::pg_enum::meta_table(keyspace))
            .await
        {
            return refuse("58000", &format!("CREATE TYPE failed: {error}"));
        }
    }
    let extension = crate::pg_enum::definition_extension(&name, &ty);
    store_enum(executor, keyspace, extension, "CREATE TYPE").await
}

/// `ALTER TYPE [schema.]name ADD VALUE [IF NOT EXISTS] 'label'`.
async fn execute_alter_type(
    env: DdlEnv<'_>,
    stmt: ferrosa_sql::AlterTypeStmt,
) -> Vec<BackendMessage> {
    let Some(executor) = env.executor else {
        return refuse(
            "0A000",
            "ALTER TYPE is not available: this server has no schema-change path",
        );
    };
    let keyspace = stmt.name.schema.as_deref().unwrap_or(env.default_schema);
    let name = stmt.name.table;
    let ty = match crate::pg_enum::lookup(&env.view, keyspace, &name) {
        Ok(Some(ty)) => ty,
        Ok(None) => return refuse("42704", &format!("type \"{name}\" does not exist")),
        Err(error) => return vec![error],
    };
    if ty.contains(&stmt.value) {
        if stmt.if_not_exists {
            return complete_with("ALTER TYPE"); // idempotent: nothing to change
        }
        return refuse(
            "42710",
            &format!("enum label \"{}\" already exists", stmt.value),
        );
    }
    let extension = crate::pg_enum::add_value_extension(&name, &ty, stmt.value);
    store_enum(executor, keyspace, extension, "ALTER TYPE").await
}

async fn store_enum(
    executor: &dyn DdlExecutor,
    keyspace: &str,
    extension: HashMap<String, String>,
    tag: &str,
) -> Vec<BackendMessage> {
    let updates = TableUpdates {
        params: None,
        add_columns: Vec::new(),
        drop_columns: Vec::new(),
        extensions: Some(extension),
    };
    match executor
        .alter_table(keyspace, crate::pg_enum::META_TABLE, updates)
        .await
    {
        Ok(()) => complete_with(tag),
        Err(error) => refuse("58000", &format!("{tag} failed: {error}")),
    }
}

/// The enum-column extensions for the user-typed columns of `columns`, or `42704` naming a
/// type `view` does not define. Only enum types exist as user types.
pub(crate) fn user_type_extensions(
    view: &SchemaSnapshot,
    keyspace: &str,
    columns: &[ColumnDef],
) -> Result<HashMap<String, String>, BackendMessage> {
    let mut extensions = HashMap::new();
    for def in columns {
        let Some(user_type) = &def.user_type else {
            continue;
        };
        let type_keyspace = user_type.schema.as_deref().unwrap_or(keyspace);
        match crate::pg_enum::lookup(view, type_keyspace, &user_type.table)? {
            Some(_) => {
                let (key, value) =
                    crate::pg_enum::column_extension(&def.name, type_keyspace, &user_type.table);
                extensions.insert(key, value);
            }
            None => {
                return Err(error_response(
                    "42704",
                    &format!("type \"{}\" does not exist", user_type.table),
                ))
            }
        }
    }
    Ok(extensions)
}

/// `COMMENT ON TABLE t IS 'text' | NULL`: set (or clear) the table's comment extension,
/// through the schema-change path like any other table change — so it is transactional.
async fn execute_comment(env: DdlEnv<'_>, stmt: ferrosa_sql::CommentStmt) -> Vec<BackendMessage> {
    let Some(executor) = env.executor else {
        return refuse(
            "0A000",
            "COMMENT is not available: this server has no schema-change path",
        );
    };
    let keyspace = stmt.table.schema.as_deref().unwrap_or(env.default_schema);
    if !env
        .view
        .tables
        .contains_key(&(keyspace.to_string(), stmt.table.table.clone()))
    {
        return refuse(
            "42P01",
            &format!("relation \"{}\" does not exist", stmt.table.table),
        );
    }
    let updates = TableUpdates {
        params: None,
        add_columns: Vec::new(),
        drop_columns: Vec::new(),
        extensions: Some(HashMap::from([(
            COMMENT_EXTENSION.to_string(),
            stmt.comment.unwrap_or_default(),
        )])),
    };
    match executor
        .alter_table(keyspace, &stmt.table.table, updates)
        .await
    {
        Ok(()) => complete_with("COMMENT"),
        Err(error) => refuse("58000", &format!("COMMENT failed: {error}")),
    }
}

fn refuse(code: &str, message: &str) -> Vec<BackendMessage> {
    vec![error_response(code, message)]
}

fn complete() -> Vec<BackendMessage> {
    complete_with("CREATE TABLE")
}

/// The same, for a statement whose completion tag differs.
fn complete_with(tag: &str) -> Vec<BackendMessage> {
    vec![BackendMessage::CommandComplete {
        tag: tag.to_string(),
    }]
}

/// Execute `ALTER TABLE <table> <operation>`.
///
/// Four operations, and what each is for:
///
/// - **ADD PRIMARY KEY** records the *declared* key ([`crate::pg_key`]) so introspection reports
///   the key the user asked for rather than the synthetic `_sys_ck_` a PK-less table was given,
///   and builds a **secondary index** over it when that key is not the storage key — without
///   which a lookup by the declared key degrades to a full scan.
/// - **ADD FOREIGN KEY** records an *enforced* constraint ([`crate::pg_fk`]) and builds a
///   **secondary index** over the child's referencing column, so the parent-side check is a
///   lookup too. The referenced column must be the parent's key, which the child-side check
///   can also look up as a lookup.
/// - **ADD COLUMN** and **DROP COLUMN** map straight onto `TableUpdates`.
///
/// Everything else is refused by the parser, so nothing here has to guess. Each validation runs
/// before the first write, so a refused statement applies nothing.
pub(crate) async fn execute_alter_table(
    env: DdlEnv<'_>,
    stmt: &AlterTableStmt,
) -> Vec<BackendMessage> {
    let Some(executor) = env.executor else {
        return refuse(
            "0A000",
            "ALTER TABLE is not available: this server has no schema-change path",
        );
    };
    let keyspace = stmt.table.schema.as_deref().unwrap_or(env.default_schema);
    let key = (keyspace.to_string(), stmt.table.table.clone());
    // Owned: the view is a shared snapshot, and the ALTER paths below read `meta` while the
    // executor may replace that snapshot (a buffered step copies it on write).
    let Some(meta) = env.view.tables.get(&key).cloned() else {
        return refuse(
            "42P01",
            &format!("relation \"{}\" does not exist", stmt.table.table),
        );
    };

    match (&stmt.operation, stmt.rest.is_empty()) {
        (AlterOperation::AddPrimaryKey(columns), true) => {
            execute_add_primary_key(executor, keyspace, &meta, columns).await
        }
        (AlterOperation::AddForeignKey(fk), true) => {
            execute_add_foreign_key(executor, keyspace, &meta, fk, &env.view).await
        }
        _ => {
            let ops: Vec<AlterOperation> = std::iter::once(stmt.operation.clone())
                .chain(stmt.rest.iter().cloned())
                .collect(); // the planner owns its actions; the statement is borrowed
            crate::ddl_alter::execute_actions(&env, executor, keyspace, meta, ops).await
        }
    }
}

/// Record the declared key and, when it is not the storage key, index it.
///
/// The record is applied FIRST, so a failure to index still leaves the declared key correct
/// rather than losing it; `58000` names which step failed.
async fn execute_add_primary_key(
    executor: &dyn DdlExecutor,
    keyspace: &str,
    meta: &TableMetadata,
    columns: &[String],
) -> Vec<BackendMessage> {
    if columns.is_empty() {
        return refuse("42601", "a PRIMARY KEY must name at least one column");
    }
    for name in columns {
        if is_reserved_column_name(name) {
            return refuse(
                "42P16",
                &format!(
                    "column name \"{name}\" is reserved: the `_sys_` prefix belongs to ferrosa"
                ),
            );
        }
        if !meta.columns.contains_key(name) {
            return refuse(
                "42703",
                &format!("column \"{name}\" named in the PRIMARY KEY does not exist"),
            );
        }
    }

    let updates = TableUpdates {
        params: None,
        add_columns: Vec::new(),
        drop_columns: Vec::new(),
        extensions: Some(HashMap::from([(
            crate::pg_key::PRIMARY_KEY_EXTENSION.to_string(),
            crate::pg_key::encode(columns),
        )])),
    };
    if let Err(error) = executor.alter_table(keyspace, &meta.name, updates).await {
        return refuse("58000", &format!("ALTER TABLE failed: {error}"));
    }

    // Only when it ADDs something: a key that already is the storage key is served by the
    // primary structure, and indexing it again would be pure write overhead.
    if columns != crate::pg_key::storage_key_columns(meta) {
        let name = format!("{}_pkey", meta.name);
        if let Err(error) = executor
            .create_index(keyspace, &meta.name, &name, columns)
            .await
        {
            return refuse(
                "58000",
                &format!("the key was recorded but indexing it failed: {error}"),
            );
        }
    }

    complete_with("ALTER TABLE")
}

/// Record an enforced foreign key and index the child's referencing column.
///
/// The validation is deliberately strict, and every refusal NAMES the reason: an FK that is
/// recorded but only half-enforced would be a constraint the client believes is checked.
///
/// - a **multi-column** FK or referenced key is `0A000` — ferrosa's secondary indexes are
///   single-column, so the parent-side lookup those need cannot exist;
/// - the referenced column must be the parent's **key** (declared key, or storage key): that is
///   the only column the parent-side row can be point-read or index-looked-up by. Anything else
///   would need a scan per check;
/// - the child and parent columns must exist (`42703`) and the parent table must exist (`42P01`).
///
/// The durable record is applied BEFORE the index, as `ADD PRIMARY KEY` does, and `58000` names
/// which half failed so the client can retry the right thing.
async fn execute_add_foreign_key(
    executor: &dyn DdlExecutor,
    keyspace: &str,
    child: &TableMetadata,
    fk: &ferrosa_sql::ForeignKeyConstraint,
    view: &SchemaSnapshot,
) -> Vec<BackendMessage> {
    // ferrosa secondary indexes cover a single column (`build_replicated_index` uses
    // `target_columns.first()`), so a multi-column constraint cannot be enforced as a lookup.
    if fk.columns.len() != 1 {
        return refuse(
            "0A000",
            &format!(
                "a multi-column FOREIGN KEY ({} columns) is not supported: ferrosa secondary \
                 indexes cover a single column, so the constraint could not be checked as a lookup",
                fk.columns.len()
            ),
        );
    }
    let child_column = &fk.columns[0];
    if !child.columns.contains_key(child_column) {
        return refuse(
            "42703",
            &format!(
                "column \"{child_column}\" named in the FOREIGN KEY does not exist in relation \"{}\"",
                child.name
            ),
        );
    }

    // The parent is resolved in the child's keyspace unless the statement qualified it.
    let parent_keyspace = fk.parent.schema.as_deref().unwrap_or(keyspace);
    let parent_key = (parent_keyspace.to_string(), fk.parent.table.clone());
    let Some(parent) = view.tables.get(&parent_key) else {
        return refuse(
            "42P01",
            &format!("relation \"{}\" does not exist", fk.parent.table),
        );
    };

    // No referenced-column list defaults to the parent's primary key, exactly as PostgreSQL does.
    let parent_columns = match &fk.parent_columns {
        Some(columns) => columns.clone(),
        None => crate::pg_key::of(parent),
    };
    if parent_columns.is_empty() {
        return refuse(
            "42830",
            &format!(
                "there is no primary key for referenced relation \"{}\": the FOREIGN KEY has no \
                 column to reference",
                parent.name
            ),
        );
    }
    if parent_columns.len() != 1 {
        return refuse(
            "0A000",
            &format!(
                "a {}-column referenced key is not supported: ferrosa secondary indexes cover a \
                 single column",
                parent_columns.len()
            ),
        );
    }
    let parent_column = &parent_columns[0];
    if !parent.columns.contains_key(parent_column) {
        return refuse(
            "42703",
            &format!(
                "column \"{parent_column}\" referenced by the FOREIGN KEY does not exist in \
                 relation \"{}\"",
                parent.name
            ),
        );
    }
    // The referenced column must be the parent's key: a point read when it is the storage key,
    // otherwise the `<parent>_pkey` secondary index. A non-key column would need a per-check
    // scan, which is not a lookup and is refused by name rather than recorded.
    if crate::pg_key::of(parent) != parent_columns {
        return refuse(
            "0A000",
            &format!(
                "the referenced column \"{parent_column}\" is not the primary key of relation \
                 \"{}\": ferrosa can only look a parent row up by its key",
                parent.name
            ),
        );
    }

    let name = fk
        .name
        .clone()
        .unwrap_or_else(|| crate::pg_fk::default_name(&child.name, child_column));
    let constraint = crate::pg_fk::ForeignKey {
        name: name.clone(),
        child_column: child_column.clone(),
        keyspace: keyspace.to_string(),
        parent_table: parent.name.clone(),
        parent_column: parent_column.clone(),
    };
    let updates = TableUpdates {
        params: None,
        add_columns: Vec::new(),
        drop_columns: Vec::new(),
        extensions: Some(HashMap::from([(
            crate::pg_fk::extension_key(&name),
            crate::pg_fk::encode(&constraint),
        )])),
    };
    if let Err(error) = executor.alter_table(keyspace, &child.name, updates).await {
        return refuse("58000", &format!("ALTER TABLE failed: {error}"));
    }

    // Index the child's referencing column unless it already IS the child's storage key — the
    // primary structure already serves lookups by it, so a second index would be pure write
    // overhead. This is the index the parent-side check reads.
    if crate::pg_key::storage_key_columns(child) != vec![child_column.clone()] {
        if let Err(error) = executor
            .create_index(
                keyspace,
                &child.name,
                &constraint.child_index_name(),
                std::slice::from_ref(child_column),
            )
            .await
        {
            return refuse(
                "58000",
                &format!("the constraint was recorded but indexing its column failed: {error}"),
            );
        }
    }

    complete_with("ALTER TABLE")
}

/// Execute `CREATE TABLE [IF NOT EXISTS]` (FMEA PG-T132a-01..05).
///
/// Reply is `CREATE TABLE` on success and on `IF NOT EXISTS` over an existing
/// table (no NOTICE: this front-end has no `NoticeResponse`). Every refusal is
/// one `ErrorResponse` with a typed SQLSTATE.
pub(crate) async fn execute_create_table(
    env: DdlEnv<'_>,
    stmt: &CreateTableStmt,
) -> Vec<BackendMessage> {
    let Some(executor) = env.executor else {
        return refuse(
            "0A000",
            "CREATE TABLE is not available: this server has no schema-change path",
        );
    };
    // Authorization (CREATE on the keyspace) already ran at dispatch in
    // `authz::statement_permissions`, before this function is reached.
    let keyspace = stmt.name.schema.as_deref().unwrap_or(env.default_schema);
    if !env.view.keyspaces.contains_key(keyspace) {
        return refuse("3F000", &format!("schema \"{keyspace}\" does not exist"));
    }
    if let Some(reply) = existing_table_reply(&env.view, keyspace, stmt) {
        return reply;
    }
    if is_reserved_column_name(&stmt.name.table) {
        return refuse(
            "42939",
            &format!(
                "table name \"{}\" is reserved: the `_sys_` prefix belongs to ferrosa",
                stmt.name.table
            ),
        );
    }
    let enum_columns = match user_type_extensions(&env.view, keyspace, &stmt.columns) {
        Ok(extensions) => extensions,
        Err(refusal) => return vec![refusal],
    };
    let mut table = match plan_create_table(stmt, keyspace) {
        Ok(table) => table,
        Err(refusal) => return vec![refusal],
    };
    if stmt
        .columns
        .iter()
        .any(|c| c.serial && c.ty == PgType::Integer)
        && env.schema.deployment_mode()
            != ferrosa_common::deployment_mode::DeploymentMode::Standalone
    {
        return refuse("0A000", "SERIAL requires a standalone deployment");
    }
    table.extensions.extend(enum_columns);
    table.extensions.extend(
        stmt.columns
            .iter()
            .filter(|def| def.not_null && !def.primary_key)
            .map(|def| crate::pg_constraint::not_null_extension(&def.name)),
    );
    for def in &stmt.columns {
        let Some(sql) = &def.default else { continue };
        if let Err(refusal) = crate::ddl_alter::check_enum_default(&env, &table, &def.name, sql) {
            return vec![refusal];
        }
        let (key, value) = crate::pg_default::default_extension(&def.name, sql);
        table.extensions.insert(key, value);
    }
    table
        .extensions
        .extend(stmt.columns.iter().filter(|def| def.serial).map(|def| {
            if def.ty == PgType::Integer {
                crate::serial_int4::extension(&def.name)
            } else {
                crate::pg_default::serial_extension(&def.name)
            }
        }));
    match inline_check_extensions(stmt) {
        Ok(checks) => {
            for (key, value) in checks {
                table.extensions.insert(key, value);
            }
        }
        Err(refusal) => return vec![refusal],
    }
    if let Err(error) = env.schema.check_create_table_jsonb(&table) {
        return vec![schema_refusal(&error)];
    }
    let id = table.id;
    let Err(error) = executor.create_table(table).await else {
        return complete();
    };
    let now = env.schema.snapshot();
    let key = (keyspace.to_string(), stmt.name.table.clone());
    // The table this statement made is there, so the CREATE took effect even
    // though the schema-change path could not confirm it (t_3c5eef9f).
    if now.tables.get(&key).is_some_and(|table| table.id == id) {
        tracing::warn!(
            keyspace,
            table = %stmt.name.table,
            %error,
            "CREATE TABLE was reported as failed but this node has applied it; answering success"
        );
        return complete();
    }
    // A concurrent CREATE can win between the check above and the apply.
    existing_table_reply(&now, keyspace, stmt)
        .unwrap_or_else(|| refuse("58000", &format!("CREATE TABLE failed: {error}")))
}

/// Execute `DROP TABLE [IF EXISTS] a [, b, ...]` (pgbench -i's drop-all step).
///
/// Each named table is resolved in its schema (defaulting to `env.default_schema`)
/// and dropped through the SAME schema-change path `CREATE TABLE` uses. A table
/// that does not exist is an error (`42P01`) unless `IF EXISTS` was given, in
/// which case it is skipped — mirroring PostgreSQL. Reply is `DROP TABLE` on
/// success. Every refusal is one `ErrorResponse` with a typed SQLSTATE.
pub(crate) async fn execute_drop_table(
    env: DdlEnv<'_>,
    stmt: &DropTableStatement,
) -> Vec<BackendMessage> {
    let Some(executor) = env.executor else {
        return refuse(
            "0A000",
            "DROP TABLE is not available: this server has no schema-change path",
        );
    };
    // Drop in the order given. Existence is checked per table so the reply is
    // exact about which name failed; the executor reports only apply failures.
    for target in &stmt.tables {
        let keyspace = target.schema.as_deref().unwrap_or(env.default_schema);
        let key = (keyspace.to_string(), target.table.clone());
        if !env.view.tables.contains_key(&key) {
            if stmt.if_exists {
                continue; // PostgreSQL: missing table is a no-op under IF EXISTS.
            }
            return refuse(
                "42P01",
                &format!("relation \"{}\" does not exist", target.table),
            );
        }
        if let Err(error) = executor.drop_table(keyspace, &target.table).await {
            return refuse(
                "58000",
                &format!("DROP TABLE failed for \"{}\": {error}", target.table),
            );
        }
    }
    vec![BackendMessage::CommandComplete {
        tag: "DROP TABLE".to_string(),
    }]
}

/// `Some(reply)` when the table already exists: success under `IF NOT EXISTS`,
/// `42P07` otherwise.
fn existing_table_reply(
    view: &SchemaSnapshot,
    keyspace: &str,
    stmt: &CreateTableStmt,
) -> Option<Vec<BackendMessage>> {
    let key = (keyspace.to_string(), stmt.name.table.clone());
    if !view.tables.contains_key(&key) {
        return None;
    }
    Some(if stmt.if_not_exists {
        complete()
    } else {
        refuse(
            "42P07",
            &format!("relation \"{}\" already exists", stmt.name.table),
        )
    })
}

/// Build the `TableMetadata` for `stmt` in `keyspace`, or the refusal.
///
/// Inline `CHECK`s as the `pg.check.<name>` extensions `ALTER TABLE ... ADD CHECK`
/// writes, so one enforcement path covers both (pg-mbx-cache-sql item 4).
///
/// Unnamed constraints get PostgreSQL's names: `<table>_<column>_check` when the
/// expression reads exactly one column, else `<table>_check`, numbered `1`, `2`, ...
/// when taken. A duplicate explicit name is `42710`; an unknown column is `42703`.
fn inline_check_extensions(
    stmt: &CreateTableStmt,
) -> Result<Vec<(String, String)>, BackendMessage> {
    let table = &stmt.name.table;
    for check in &stmt.checks {
        if let Some(missing) = check
            .columns
            .iter()
            .find(|c| !stmt.columns.iter().any(|d| &d.name == *c))
        {
            return Err(error_response(
                "42703",
                &format!("column \"{missing}\" does not exist"),
            ));
        }
    }
    let mut taken: Vec<String> = Vec::with_capacity(stmt.checks.len());
    for name in stmt.checks.iter().filter_map(|c| c.name.as_ref()) {
        if taken.contains(name) {
            return Err(error_response(
                "42710",
                &format!("constraint \"{name}\" for relation \"{table}\" already exists"),
            ));
        }
        taken.push(name.clone());
    }
    let mut out = Vec::with_capacity(stmt.checks.len());
    for check in &stmt.checks {
        let name = match &check.name {
            Some(name) => name.clone(),
            None => {
                let base = match check.columns.as_slice() {
                    [only] => format!("{table}_{only}_check"),
                    _ => format!("{table}_check"),
                };
                // At most one candidate per constraint is taken, so this ends within
                // `checks.len() + 1` tries.
                let name = (0..=stmt.checks.len())
                    .map(|n| {
                        if n == 0 {
                            base.clone()
                        } else {
                            format!("{base}{n}")
                        }
                    })
                    .find(|candidate| !taken.contains(candidate))
                    .expect("a free name among checks.len() + 1 candidates");
                taken.push(name.clone());
                name
            }
        };
        out.push(crate::pg_constraint::check_extension(&name, &check.sql));
    }
    Ok(out)
}

/// The first primary-key column is the partition key and the rest are
/// clustering columns in declared order, ascending (D10). Columns keep their
/// declared order.
pub(crate) fn plan_create_table(
    stmt: &CreateTableStmt,
    keyspace: &str,
) -> Result<TableMetadata, BackendMessage> {
    // A table-level FOREIGN KEY in `CREATE TABLE` is refused BY NAME rather than accepted and
    // silently dropped: this front end cannot record it here (the referenced column defaults to
    // the parent's primary key, which needs the schema snapshot `CREATE TABLE` does not carry)
    // and an accepted-but-unenforced constraint is exactly the lie this feature exists to
    // remove. The enforced form is `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY`, which is
    // what `pgbench -i --foreign-keys` emits.
    if !stmt.foreign_keys.is_empty() {
        return Err(error_response(
            "0A000",
            "FOREIGN KEY in CREATE TABLE is not supported: a constraint added at CREATE time \
             would be accepted without being enforced. Add it with ALTER TABLE ... ADD \
             CONSTRAINT <name> FOREIGN KEY (<col>) REFERENCES <parent>, which is enforced",
        ));
    }
    // The `_sys_` prefix is ferrosa's own. The front end recognises it by name to filter
    // the column out of `SELECT *` and to give it a negative `attnum` in `pg_attribute`,
    // so accepting a user column in that namespace would make both those rules lie.
    for def in &stmt.columns {
        if is_reserved_column_name(&def.name) {
            return Err(error_response(
                "42P16",
                &format!(
                    "column name \"{}\" is reserved: the `_sys_` prefix belongs to ferrosa",
                    def.name
                ),
            ));
        }
    }

    // PostgreSQL allows a table with no PRIMARY KEY; ferrosa's storage needs a partition
    // key. Synthesize one on a fresh v1-TimeUUID column at position 0 rather than keying on
    // the user's first column: that assumed the first column is unique and silently lost
    // writes wherever it was not. A UUID key is unique by construction.
    //
    // Postgres has no separate timeuuid type, so the column is reported as `uuid` — the
    // same 16 bytes, and what a PG driver can actually decode.
    let mut declared_columns: Vec<ColumnDef> = stmt.columns.clone();
    let mut primary_key: Vec<String> = stmt.primary_key.clone();
    if primary_key.is_empty() {
        declared_columns.insert(
            0,
            ColumnDef {
                name: SYNTHETIC_KEY_COLUMN.to_string(),
                ty: PgType::Uuid,
                not_null: true,
                primary_key: true,
                user_type: None,
                default: None,
                array: false,
                serial: false,
            },
        );
        primary_key = vec![SYNTHETIC_KEY_COLUMN.to_string()];
    }

    let Some((partition, clustering)) = primary_key.split_first() else {
        // Unreachable: a table that declared no key just gained the synthetic one above.
        return Err(error_response(
            "XX000",
            "internal: CREATE TABLE planned with no key column",
        ));
    };
    refuse_jsonb_primary_key(&declared_columns, &primary_key)?;
    let mut columns = IndexMap::new();
    for def in &declared_columns {
        let column_type = cql_type_string(def)?;
        let (kind, position, clustering_order) = if def.name == *partition {
            (ColumnKind::PartitionKey, 0, ClusteringOrder::None)
        } else if let Some(i) = clustering.iter().position(|c| *c == def.name) {
            (ColumnKind::Clustering, i as i32, ClusteringOrder::Asc)
        } else {
            (ColumnKind::Regular, 0, ClusteringOrder::None)
        };
        columns.insert(
            def.name.clone(),
            ColumnMetadata {
                name: def.name.clone(),
                kind,
                position,
                column_type: column_type.to_string(),
                clustering_order,
                mask: None,
                char_width: pg_char_width(def.ty),
            },
        );
    }
    Ok(TableMetadata {
        keyspace: keyspace.to_string(),
        name: stmt.name.table.clone(),
        id: uuid::Uuid::new_v4(),
        columns,
        partition_key: vec![partition.clone()],
        clustering_key: clustering
            .iter()
            .map(|c| (c.clone(), ClusteringOrder::Asc))
            .collect(),
        params: TableParams::default(),
        flags: HashSet::new(),
        extensions: column_type_extensions(
            &stmt.columns,
            declared_key_extension(&stmt.primary_key),
        ),
        is_system: false,
    })
}

/// `extensions` plus the [`crate::pg_types::COLUMN_TYPE_PREFIX`] marker of every
/// `timestamptz` column in `columns`.
fn column_type_extensions(
    columns: &[ColumnDef],
    mut extensions: HashMap<String, String>,
) -> HashMap<String, String> {
    for def in columns {
        if let Some((key, value)) = column_type_extension(def) {
            extensions.insert(key, value);
        }
    }
    extensions
}

/// The [`crate::pg_types::COLUMN_TYPE_PREFIX`] marker a column definition needs: a
/// `timestamptz` column is stored as CQL `timestamp` and typed OID 1184 by this marker.
pub(crate) fn column_type_extension(def: &ColumnDef) -> Option<(String, String)> {
    if def.ty == PgType::TimestampTz {
        Some((
            crate::pg_types::column_type_key(&def.name),
            crate::pg_types::TIMESTAMPTZ_MARKER.to_string(),
        ))
    } else {
        None
    }
}

/// The primary key PostgreSQL should later report, recorded on the table as
/// [`crate::pg_key::PRIMARY_KEY_EXTENSION`].
///
/// Only a **declared** key is recorded. A synthesized `_sys_ck_` key is deliberately left
/// out: PostgreSQL would report no primary key for a table created without one, and showing
/// it ferrosa's internal column instead would be a lie a client cannot detect. `pg_key::of`
/// falls back to the storage key for tables that never came through the Postgres front end.
fn declared_key_extension(declared: &[String]) -> HashMap<String, String> {
    let mut extensions = HashMap::new();
    if !declared.is_empty() {
        extensions.insert(
            crate::pg_key::PRIMARY_KEY_EXTENSION.to_string(),
            crate::pg_key::encode(declared),
        );
    }
    extensions
}

/// D3 (PG-T154a-01): jsonb cannot be in a key. Postgres accepts
/// `doc jsonb PRIMARY KEY`; ferrosa keeps jsonb out of key bytes, so the plan
/// is refused with `42P16` naming the column, before the general jsonb refusal
/// (which lifts with T-300) can answer a less specific `0A000`.
fn refuse_jsonb_primary_key(
    columns: &[ColumnDef],
    primary_key: &[String],
) -> Result<(), BackendMessage> {
    let key_jsonb = columns.iter().find(|def| {
        matches!(def.ty, PgType::Json | PgType::Jsonb) && primary_key.contains(&def.name)
    });
    match key_jsonb {
        Some(def) => Err(error_response(
            "42P16",
            &format!(
                "column \"{}\" is jsonb and cannot be in the PRIMARY KEY: jsonb is allowed in non-key columns only",
                def.name
            ),
        )),
        None => Ok(()),
    }
}

/// Map a refusal from `Schema::check_create_table_jsonb` (the propose-side
/// jsonb PLACEMENT check, T-154a) to its SQLSTATE (t_57fa8a9e).
fn schema_refusal(error: &ferrosa_schema::SchemaError) -> BackendMessage {
    let code = match error.kind() {
        ferrosa_schema::error::SchemaErrorKind::JsonbInKey { .. } => "42P16",
        // A jsonb nesting that is never allowed: unsupported here.
        ferrosa_schema::error::SchemaErrorKind::JsonbNesting { .. } => "0A000",
        // A column type string we generated ourselves failed to parse.
        ferrosa_schema::error::SchemaErrorKind::InvalidSchema(_) => "XX000",
        // `SchemaError` is `#[non_exhaustive]`, so a wildcard is mandatory here
        // and a new variant cannot be caught at compile time. Nothing else is
        // produced by `check_create_table_jsonb`; reaching this arm is an
        // internal error, reported loudly as XX000, never as "unsupported".
        other => {
            tracing::error!(error = %other, "unexpected schema error from the jsonb DDL check");
            "XX000"
        }
    };
    error_response(code, &error.to_string())
}

/// The CQL type string stored for `def`, through the one PG-name map (D10).
/// The CQL type of a column definition: its scalar type, or for `T[]` a frozen list of it
/// (frozen, so the array is one cell and an empty array stays distinct from NULL).
pub(crate) fn cql_type_string(def: &ColumnDef) -> Result<String, BackendMessage> {
    if let PgType::Vector(dim) = def.ty {
        if def.array {
            return Err(error_response(
                "0A000",
                "arrays of vectors are not supported",
            ));
        }
        return Ok(format!("vector<float, {dim}>"));
    }
    let base = scalar_cql_type_string(def)?;
    Ok(if def.array {
        format!("frozen<list<{base}>>")
    } else {
        base.to_string()
    })
}

fn scalar_cql_type_string(def: &ColumnDef) -> Result<&'static str, BackendMessage> {
    // CQL has one timestamp cell type. A `timestamptz` column stores UTC instants in
    // it and is typed OID 1184 by its column-type marker (`column_type_extension`);
    // the D10 name map refuses `timestamptz` so no other path can drop the zone.
    if def.ty == PgType::TimestampTz {
        if def.array {
            return Err(error_response(
                "0A000",
                &format!(
                    "column \"{}\": timestamptz[] is not supported (no timestamptz array type)",
                    def.name
                ),
            ));
        }
        return Ok("timestamp");
    }
    let cql = cql_type_for_pg_name(pg_type_name(def.ty)).map_err(|e| match e {
        PgTypeError::UnknownPgTypeName(name) => error_response(
            "42704",
            &format!("type \"{name}\" does not exist (column \"{}\")", def.name),
        ),
        PgTypeError::UnresolvedCqlType {
            column_type,
            reason,
        } => error_response(
            "XX000",
            &format!("type map returned an unresolvable type {column_type}: {reason}"),
        ),
    })?;
    cql_type_name(&cql).ok_or_else(|| {
        error_response(
            "0A000",
            &format!(
                "column \"{}\": {cql:?} is not creatable from PG DDL",
                def.name
            ),
        )
    })
}

/// The declared fixed width of `char(n)` / `character(n)`, else `None`.
///
/// Bare `char` is `char(1)` in PostgreSQL, so it records width 1 rather than `None`;
/// the distinction between "no width" and "width 1" is exactly what makes a
/// `char` column pad and a `varchar`/`text` column not.
fn pg_char_width(ty: PgType) -> Option<u32> {
    match ty {
        PgType::Char(width) => Some(width.unwrap_or(1)),
        _ => None,
    }
}

/// The canonical Postgres `typname` of a parsed column type.
fn pg_type_name(ty: PgType) -> &'static str {
    match ty {
        PgType::SmallInt => "int2",
        PgType::Integer => "int4",
        PgType::BigInt => "int8",
        PgType::Real => "float4",
        PgType::Vector(_) => "vector",
        PgType::DoublePrecision => "float8",
        PgType::Numeric { .. } => "numeric",
        PgType::Boolean => "bool",
        PgType::Text => "text",
        PgType::Varchar(_) => "varchar",
        // `char(n)` keeps its own name so `cql_type_for_pg_name` resolves it to
        // text, exactly as `varchar` does; the WIDTH is carried separately, by
        // `pg_char_width`, because a type name cannot express it.
        PgType::Char(_) => "bpchar",
        PgType::Bytea => "bytea",
        PgType::Uuid => "uuid",
        PgType::Timestamp => "timestamp",
        PgType::TimestampTz => "timestamptz",
        PgType::Date => "date",
        PgType::Time => "time",
        PgType::Inet => "inet",
        PgType::Jsonb => "jsonb",
        PgType::Json => "json",
    }
}

/// The CQL type name stored in `ColumnMetadata::column_type`, for the scalar
/// types the PG-name map can produce. `None` for composites.
fn cql_type_name(ty: &CqlType) -> Option<&'static str> {
    match ty {
        CqlType::Ascii => Some("ascii"),
        CqlType::Bigint => Some("bigint"),
        CqlType::Blob => Some("blob"),
        CqlType::Boolean => Some("boolean"),
        CqlType::Counter => Some("counter"),
        CqlType::Decimal => Some("decimal"),
        CqlType::Double => Some("double"),
        CqlType::Float => Some("float"),
        CqlType::Int => Some("int"),
        CqlType::Timestamp => Some("timestamp"),
        CqlType::Uuid => Some("uuid"),
        CqlType::Varchar => Some("text"),
        CqlType::Varint => Some("varint"),
        CqlType::Timeuuid => Some("timeuuid"),
        CqlType::Inet => Some("inet"),
        CqlType::Date => Some("date"),
        CqlType::Time => Some("time"),
        CqlType::Smallint => Some("smallint"),
        CqlType::Tinyint => Some("tinyint"),
        CqlType::Duration => Some("duration"),
        CqlType::Jsonb => Some("jsonb"),
        CqlType::List(_)
        | CqlType::Map(_, _)
        | CqlType::Set(_)
        | CqlType::Tuple(_)
        | CqlType::Udt { .. }
        | CqlType::Vector(_, _) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::timeuuid::{is_reserved_column_name, SYNTHETIC_KEY_COLUMN};
    use ferrosa_sql::{parse_statement, Statement};

    fn plan(sql: &str) -> Result<TableMetadata, BackendMessage> {
        let Statement::CreateTable(stmt) = parse_statement(sql).expect("must parse") else {
            panic!("expected a CreateTable");
        };
        plan_create_table(&stmt, "public")
    }

    fn plan_err(sql: &str) -> String {
        format!("{:?}", plan(sql).expect_err("must be refused"))
    }

    /// A `timestamptz` column is a CQL `timestamp` cell with the column-type marker that
    /// types it OID 1184; a `timestamp` column has no marker (t_59df79e5).
    #[test]
    fn a_timestamptz_column_is_a_marked_timestamp_cell() {
        let meta = plan(
            "CREATE TABLE t (id bigint PRIMARY KEY, a timestamptz, \
             b timestamp with time zone, c timestamp)",
        )
        .expect("timestamptz DDL plans");
        for name in ["a", "b", "c"] {
            assert_eq!(meta.columns[name].column_type, "timestamp", "{name}");
        }
        assert!(crate::pg_types::is_timestamptz_column(&meta, "a"));
        assert!(crate::pg_types::is_timestamptz_column(&meta, "b"));
        assert!(!crate::pg_types::is_timestamptz_column(&meta, "c"));
        let base = crate::pg_types::for_column_type(ferrosa_sql::ColumnType::Timestamp);
        let typed = |c: &str| crate::pg_types::table_column_type(&meta, c, base).map(|p| p.oid);
        assert_eq!(typed("a"), Ok(1184));
        assert_eq!(typed("c"), Ok(1114));
        // A marker on a column whose cells are not timestamps is refused, not ignored.
        let int = crate::pg_types::for_column_type(ferrosa_sql::ColumnType::BigInt);
        assert!(crate::pg_types::table_column_type(&meta, "a", int).is_err());
        assert!(
            plan_err("CREATE TABLE t (id bigint PRIMARY KEY, a timestamptz[])").contains("0A000")
        );
    }

    /// PostgreSQL allows a table with no PRIMARY KEY. ferrosa's storage needs a partition
    /// key, so the table gets a synthetic `_sys_ck_` column as its key. pgbench's own
    /// `pgbench_accounts (aid, bid, abalance, filler char(84))` is exactly this shape, and
    /// refusing it is what stops `pgbench -i`.
    #[test]
    fn a_pk_less_create_table_gets_a_synthetic_key_column() {
        let meta =
            plan("CREATE TABLE pgbench_accounts (aid int, bid int, abalance int, filler char(84))")
                .expect("a PK-less CREATE TABLE must plan");

        assert_eq!(
            meta.partition_key,
            vec![SYNTHETIC_KEY_COLUMN.to_string()],
            "the synthetic column carries the key"
        );
        assert!(
            meta.clustering_key.is_empty(),
            "nothing was declared as a clustering key"
        );
        let key = meta
            .columns
            .get(SYNTHETIC_KEY_COLUMN)
            .expect("the synthetic column must exist");
        assert_eq!(key.kind, ColumnKind::PartitionKey);
        assert_eq!(
            key.column_type, "uuid",
            "the key is a v1 TimeUUID; Postgres has no separate timeuuid type so it is \
             stored and reported as uuid (same 16-byte layout)"
        );
        let names: Vec<&str> = meta.columns.keys().map(String::as_str).collect();
        assert_eq!(
            names,
            vec![SYNTHETIC_KEY_COLUMN, "aid", "bid", "abalance", "filler"],
            "the synthetic column goes first, then the declared columns in order"
        );
        for name in ["aid", "bid", "abalance", "filler"] {
            assert_eq!(
                meta.columns.get(name).map(|c| c.kind),
                Some(ColumnKind::Regular)
            );
        }
    }

    /// The declared key is recorded so introspection can report it. PostgreSQL would report
    /// no primary key for a table that declared none — so a *synthesized* key must not be
    /// recorded as one, or `\d` would advertise ferrosa's internal column as the table's key.
    #[test]
    fn the_declared_key_is_recorded_and_a_synthesized_one_is_not() {
        let declared =
            plan("CREATE TABLE t (a int, b int, PRIMARY KEY (a, b))").expect("must plan");
        assert_eq!(
            crate::pg_key::recorded(&declared),
            Some(vec!["a".to_string(), "b".to_string()]),
            "the declared key must be reported"
        );

        let synthesized = plan("CREATE TABLE t (aid int, bid int)").expect("must plan");
        assert_eq!(
            crate::pg_key::recorded(&synthesized),
            None,
            "a table that declared no key must report none, not the synthetic one"
        );
        assert!(
            crate::pg_key::of(&synthesized).is_empty(),
            "and the synthetic key must not surface through the derived path either"
        );
    }

    /// A declared key is honoured exactly, and nothing is synthesized.
    #[test]
    fn a_declared_primary_key_is_not_shadowed() {
        let meta = plan("CREATE TABLE t (a int PRIMARY KEY, b int)").expect("must plan");
        assert_eq!(meta.partition_key, vec!["a".to_string()]);
        assert!(
            !meta.columns.contains_key(SYNTHETIC_KEY_COLUMN),
            "a table that declared a key must not gain a synthetic one"
        );
    }

    /// The `_sys_` prefix is ferrosa's. A user who could declare a column in it would make
    /// the front-end rules that recognise the prefix by name lie — it is filtered from
    /// `SELECT *` and carries a negative `attnum` in `pg_attribute`.
    #[test]
    fn a_user_column_in_the_reserved_prefix_is_refused() {
        for sql in [
            "CREATE TABLE t (_sys_ck_ int, b int)",
            "CREATE TABLE t (b int, _SYS_anything int)",
            "CREATE TABLE t (_Sys_X int, b int, PRIMARY KEY (_Sys_X))",
        ] {
            let text = plan_err(sql);
            assert!(
                text.contains("reserved"),
                "{sql} must be refused as reserved: {text}"
            );
        }
        assert!(is_reserved_column_name(SYNTHETIC_KEY_COLUMN));
    }

    /// A `FOREIGN KEY` written inline in `CREATE TABLE` is refused BY NAME (`0A000`), never
    /// accepted-and-dropped: this front end cannot record it here, and an accepted constraint
    /// that is not enforced is exactly the lie the feature exists to remove. The enforced form
    /// is `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY`, which `pgbench -i --foreign-keys`
    /// emits.
    #[test]
    fn a_create_table_foreign_key_is_refused_by_name() {
        for sql in [
            "CREATE TABLE c (id int, bid int, FOREIGN KEY (bid) REFERENCES b)",
            "CREATE TABLE c (id int, bid int, CONSTRAINT c_bid_fkey FOREIGN KEY (bid) REFERENCES b)",
            "CREATE TABLE c (id int, bid int REFERENCES b)",
        ] {
            let text = plan_err(sql);
            assert!(
                text.contains("0A000"),
                "{sql} must be refused with 0A000: {text}"
            );
            assert!(
                text.contains("FOREIGN KEY in CREATE TABLE is not supported"),
                "{sql} must name the reason: {text}"
            );
        }
    }
}

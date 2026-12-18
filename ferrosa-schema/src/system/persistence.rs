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

//! System table persistence: column indices, TableSchema definitions,
//! and the `SystemTableMutation` type that bridges DDL mutations to storage writes.

// ---------------------------------------------------------------------------
// system_schema.keyspaces column indices
// ---------------------------------------------------------------------------
// Partition key: keyspace_name (text) -- encoded as partition key bytes, not a cell.
// Regular columns:

/// `durable_writes` boolean, stored as 1-byte (0x00 = false, 0x01 = true).
pub const KEYSPACES_COL_DURABLE_WRITES: u16 = 0;
/// `replication` map<text, text>, stored as JSON bytes.
pub const KEYSPACES_COL_REPLICATION: u16 = 1;

// ---------------------------------------------------------------------------
// system_schema.tables column indices
// ---------------------------------------------------------------------------
// Partition key: keyspace_name (text)
// Clustering key: table_name (text)
// Regular columns:

/// `id` uuid, stored as 16-byte UUID.
pub const TABLES_COL_ID: u16 = 0;

// ---------------------------------------------------------------------------
// system_schema.columns column indices
// ---------------------------------------------------------------------------
// Partition key: keyspace_name (text)
// Clustering key: table_name (text), column_name (text) -- composite
// Regular columns:

/// `kind` text ("partition_key", "clustering", "regular", "static").
pub const COLUMNS_COL_KIND: u16 = 0;
/// `position` int, stored as 4-byte big-endian i32.
pub const COLUMNS_COL_POSITION: u16 = 1;
/// `type` text (CQL type name).
pub const COLUMNS_COL_TYPE: u16 = 2;
/// `clustering_order` text ("asc", "desc", "none").
pub const COLUMNS_COL_CLUSTERING_ORDER: u16 = 3;

// ---------------------------------------------------------------------------
// system_auth.roles column indices
// ---------------------------------------------------------------------------
// Partition key: role (text)
// Regular columns:

/// `is_superuser` boolean.
pub const ROLES_COL_IS_SUPERUSER: u16 = 0;
/// `can_login` boolean.
pub const ROLES_COL_CAN_LOGIN: u16 = 1;
/// `salted_hash` text (nullable).
pub const ROLES_COL_SALTED_HASH: u16 = 2;
/// `scram` JSON-encoded SCRAM-SHA-256 verifier (nullable).
pub const ROLES_COL_SCRAM: u16 = 3;

// ---------------------------------------------------------------------------
// system_auth.role_members column indices
// ---------------------------------------------------------------------------
// Partition key: role (text)
// Clustering key: member (text)
// No regular columns -- existence of the row is the data.

// ---------------------------------------------------------------------------
// system_auth.role_permissions column indices
// ---------------------------------------------------------------------------
// Partition key: role (text)
// Clustering key: resource (text)
// Regular columns:

/// `permissions` `set<text>`, stored as JSON array bytes.
pub const PERMISSIONS_COL_PERMISSIONS: u16 = 0;

// ---------------------------------------------------------------------------
// system_schema.indexes column indices
// ---------------------------------------------------------------------------
// Partition key: keyspace_name (text)
// Clustering key: table_name (text), index_name (text) -- composite
// Regular columns:

/// `kind` text (index type kind, e.g. "btree", "phonetic").
pub const INDEXES_COL_KIND: u16 = 0;
/// `target` text (target columns joined with ", ").
pub const INDEXES_COL_TARGET: u16 = 1;
/// `options` text (index options stored as JSON bytes).
pub const INDEXES_COL_OPTIONS: u16 = 2;

// ---------------------------------------------------------------------------
// system_schema.types column indices
// ---------------------------------------------------------------------------
// Partition key: keyspace_name (text)
// Clustering key: type_name (text)
// Regular columns:

/// `field_names` `frozen<list<text>>`, stored as a JSON array of field names.
pub const TYPES_COL_FIELD_NAMES: u16 = 0;
/// `field_types` `frozen<list<text>>`, stored as a JSON array of the serde
/// representation of each field's `CqlType`, so reconstruction is lossless
/// (collections, UDT references, vectors all round-trip).
pub const TYPES_COL_FIELD_TYPES: u16 = 1;

// ---------------------------------------------------------------------------
// system_schema.functions column indices
// ---------------------------------------------------------------------------
// Partition key: keyspace_name (text)
// Clustering key: function_name (text), argument_types (text) -- composite,
//   where argument_types is the JSON array of each arg's serde `CqlType` so
//   overloads with different argument types are distinct rows (matching
//   Cassandra's `(function_name, argument_types frozen<list<text>>)` clustering).
// Regular columns:

/// `argument_names` `frozen<list<text>>`, stored as a JSON array of names.
pub const FUNCTIONS_COL_ARGUMENT_NAMES: u16 = 0;
/// `return_type` text, stored as the JSON of the serde `CqlType` so nested
/// collection / UDT return types round-trip losslessly.
pub const FUNCTIONS_COL_RETURN_TYPE: u16 = 1;
/// `called_on_null_input` boolean, stored as 1-byte (0x00 / 0x01).
pub const FUNCTIONS_COL_CALLED_ON_NULL: u16 = 2;
/// `language` text (e.g. "wasm").
pub const FUNCTIONS_COL_LANGUAGE: u16 = 3;
/// `body` text (hex-encoded WASM binary).
pub const FUNCTIONS_COL_BODY: u16 = 4;

// ---------------------------------------------------------------------------
// SystemTableMutation enum
// ---------------------------------------------------------------------------

use crate::auth::permission::{GrantEntry, Permission, Resource};
use crate::auth::role::RoleMetadata;
use crate::metadata::function::UserFunctionMetadata;
use crate::metadata::index::IndexMetadata;
use crate::metadata::keyspace::KeyspaceMetadata;
use crate::metadata::table::TableMetadata;
use crate::metadata::user_type::UserTypeMetadata;

/// A mutation to a system table, emitted by the Raft state machine after
/// applying a DDL or auth command. The `SystemTableWriter` converts these
/// into `StorageEngine::write()` calls.
#[derive(Debug, Clone)]
pub enum SystemTableMutation {
    // ---- system_schema.keyspaces ----
    /// A keyspace was created or altered (upsert row).
    KeyspaceCreated(KeyspaceMetadata),
    /// A keyspace was dropped (tombstone row).
    KeyspaceDropped(String),

    // ---- system_schema.tables + system_schema.columns ----
    /// A table was created or altered (upsert rows in both tables and columns).
    TableCreated(Box<TableMetadata>),
    /// A table was dropped (tombstone rows in both tables and columns).
    TableDropped { keyspace: String, table: String },

    // ---- system_auth.roles ----
    /// A role was created or altered (upsert row).
    RoleCreated(RoleMetadata),
    /// A role was dropped (tombstone row + clean up members/permissions).
    RoleDropped(String),

    // ---- system_auth.role_permissions ----
    /// A grant was added or modified (upsert row).
    GrantUpdated(GrantEntry),
    /// A permission was revoked. If all permissions removed, tombstone the row.
    PermissionRevoked {
        role: String,
        resource: Resource,
        permission: Permission,
    },

    // ---- system_schema.indexes ----
    /// A secondary index was created or altered (upsert row).
    IndexCreated(IndexMetadata),
    /// A secondary index was dropped (tombstone row).
    IndexDropped {
        /// Keyspace owning the indexed table.
        keyspace: String,
        /// Table the index was built on.
        table: String,
        /// Name of the dropped index.
        name: String,
    },

    // ---- system_schema.types ----
    /// A user-defined type was created or altered (upsert row).
    TypeCreated(UserTypeMetadata),
    /// A user-defined type was dropped (tombstone row).
    TypeDropped {
        /// Keyspace owning the type.
        keyspace: String,
        /// Name of the dropped type.
        name: String,
    },

    // ---- system_schema.functions ----
    /// A user-defined function was created or replaced (upsert row).
    FunctionCreated(UserFunctionMetadata),
    /// A user-defined function overload was dropped (tombstone row). The
    /// `arg_types` disambiguate the overload, matching the composite clustering.
    FunctionDropped {
        /// Keyspace owning the function.
        keyspace: String,
        /// Name of the dropped function.
        name: String,
        /// Argument types of the dropped overload.
        arg_types: Vec<ferrosa_common::CqlType>,
    },
}

// ---------------------------------------------------------------------------
// Encoding helpers
// ---------------------------------------------------------------------------

/// Encode a boolean as a 1-byte cell value.
pub fn encode_bool(val: bool) -> Vec<u8> {
    vec![if val { 0x01 } else { 0x00 }]
}

/// Encode an i32 as a 4-byte big-endian cell value.
pub fn encode_i32(val: i32) -> Vec<u8> {
    val.to_be_bytes().to_vec()
}

/// Encode a UUID as 16-byte cell value.
pub fn encode_uuid(val: &uuid::Uuid) -> Vec<u8> {
    val.as_bytes().to_vec()
}

// ---------------------------------------------------------------------------
// Row conversion functions
// ---------------------------------------------------------------------------

use std::time::{SystemTime, UNIX_EPOCH};

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

/// Returns the current timestamp in microseconds for cell timestamps.
fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
}

/// Convert a `KeyspaceMetadata` into a storage row for `system_schema.keyspaces`.
///
/// Returns (partition_key, row, timestamp).
pub fn keyspace_to_row(ks: &KeyspaceMetadata) -> (DecoratedKey, Row, i64) {
    let ts = now_micros();
    let key = DecoratedKey::new(PartitionKey::new(ks.name.as_bytes().to_vec()));

    let mut replication_map = ks.replication.options.clone();
    replication_map.insert("class".to_string(), ks.replication.strategy.clone());
    let replication_json = serde_json::to_vec(&replication_map).unwrap_or_default();

    let row = Row {
        clustering: vec![],
        cells: vec![
            (
                KEYSPACES_COL_DURABLE_WRITES,
                CellValue::live(encode_bool(ks.durable_writes), ts),
            ),
            (
                KEYSPACES_COL_REPLICATION,
                CellValue::live(replication_json, ts),
            ),
        ],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    };

    (key, row, ts)
}

/// Result of converting a `TableMetadata` to storage rows.
pub struct TableMutationRows {
    /// Row for `system_schema.tables`.
    pub table_row: SystemRow,
    /// Rows for `system_schema.columns` (one per column).
    pub column_rows: Vec<SystemRow>,
    /// Timestamp used for all cells.
    pub timestamp: i64,
}

/// A single row destined for a system table.
pub struct SystemRow {
    /// Partition key.
    pub key: DecoratedKey,
    /// Row data.
    pub row: Row,
}

/// Convert a `TableMetadata` into storage rows for `system_schema.tables`
/// and `system_schema.columns`.
pub fn table_to_rows(table: &TableMetadata) -> TableMutationRows {
    let ts = now_micros();
    let key = DecoratedKey::new(PartitionKey::new(table.keyspace.as_bytes().to_vec()));

    // system_schema.tables row: clustering = table_name, cell = id
    let table_row = SystemRow {
        key: key.clone(),
        row: Row {
            clustering: table.name.as_bytes().to_vec(),
            cells: vec![(TABLES_COL_ID, CellValue::live(encode_uuid(&table.id), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        },
    };

    // system_schema.columns rows: one per column
    let column_rows: Vec<SystemRow> = table
        .columns
        .values()
        .map(|col| {
            // Composite clustering: [u16 len][table_name][u16 len][column_name].
            // Pre-fix the second length prefix was missing — `col.name`
            // bytes were appended directly. The reader treated the first
            // bytes of `col.name` as a u16 length and consumed garbage,
            // which is the same malformed shape that was already
            // persisted to production system_schema.columns SSTables and
            // fired the writer's clustering-shape validator on flush
            // (see the timeuuid-flush-wedge recovery quarantine
            // records). With this fix, every NEW write is well-formed;
            // bad rows that already exist on disk are routed to the
            // quarantine path on read/replay (Layer 2/3).
            let mut clustering = Vec::new();
            clustering.extend_from_slice(&(table.name.len() as u16).to_be_bytes());
            clustering.extend_from_slice(table.name.as_bytes());
            clustering.extend_from_slice(&(col.name.len() as u16).to_be_bytes());
            clustering.extend_from_slice(col.name.as_bytes());

            let kind_str = match col.kind {
                crate::metadata::column::ColumnKind::PartitionKey => "partition_key",
                crate::metadata::column::ColumnKind::Clustering => "clustering",
                crate::metadata::column::ColumnKind::Regular => "regular",
                crate::metadata::column::ColumnKind::Static => "static",
            };
            let order_str = match col.clustering_order {
                crate::metadata::column::ClusteringOrder::Asc => "asc",
                crate::metadata::column::ClusteringOrder::Desc => "desc",
                crate::metadata::column::ClusteringOrder::None => "none",
            };

            SystemRow {
                key: key.clone(),
                row: Row {
                    clustering,
                    cells: vec![
                        (
                            COLUMNS_COL_KIND,
                            CellValue::live(kind_str.as_bytes().to_vec(), ts),
                        ),
                        (
                            COLUMNS_COL_POSITION,
                            CellValue::live(encode_i32(col.position), ts),
                        ),
                        (
                            COLUMNS_COL_TYPE,
                            CellValue::live(col.column_type.as_bytes().to_vec(), ts),
                        ),
                        (
                            COLUMNS_COL_CLUSTERING_ORDER,
                            CellValue::live(order_str.as_bytes().to_vec(), ts),
                        ),
                    ],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(ts),
                },
            }
        })
        .collect();

    TableMutationRows {
        table_row,
        column_rows,
        timestamp: ts,
    }
}

/// Convert a `RoleMetadata` into a storage row for `system_auth.roles`.
pub fn role_to_row(role: &RoleMetadata) -> (DecoratedKey, Row, i64) {
    let ts = now_micros();
    let key = DecoratedKey::new(PartitionKey::new(role.name.as_bytes().to_vec()));

    let hash_cell = match &role.salted_hash {
        Some(h) => CellValue::live(h.as_bytes().to_vec(), ts),
        None => CellValue::tombstone(ts, (ts / 1_000_000) as i32),
    };
    let scram_cell = match &role.scram {
        Some(scram) => CellValue::live(
            serde_json::to_vec(scram).expect("ScramCredential serialization is infallible"),
            ts,
        ),
        None => CellValue::tombstone(ts, (ts / 1_000_000) as i32),
    };

    let row = Row {
        clustering: vec![],
        cells: vec![
            (
                ROLES_COL_IS_SUPERUSER,
                CellValue::live(encode_bool(role.is_superuser), ts),
            ),
            (
                ROLES_COL_CAN_LOGIN,
                CellValue::live(encode_bool(role.can_login), ts),
            ),
            (ROLES_COL_SALTED_HASH, hash_cell),
            (ROLES_COL_SCRAM, scram_cell),
        ],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    };

    (key, row, ts)
}

/// Convert a `GrantEntry` into a storage row for `system_auth.role_permissions`.
pub fn grant_to_row(grant: &GrantEntry) -> (DecoratedKey, Row, i64) {
    let ts = now_micros();
    let key = DecoratedKey::new(PartitionKey::new(grant.role.as_bytes().to_vec()));

    let resource_str = grant.resource.to_string();
    let mut perms: Vec<String> = grant.permissions.iter().map(|p| p.to_string()).collect();
    perms.sort_unstable();
    let perms_json = serde_json::to_vec(&perms).unwrap_or_default();

    let row = Row {
        clustering: resource_str.as_bytes().to_vec(),
        cells: vec![(PERMISSIONS_COL_PERMISSIONS, CellValue::live(perms_json, ts))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(ts),
    };

    (key, row, ts)
}

/// Map an `IndexType` to its persisted `kind` string for `system_schema.indexes`.
pub fn index_type_kind(index_type: &ferrosa_index::IndexType) -> &'static str {
    use ferrosa_index::IndexType;
    match index_type {
        IndexType::BTree => "btree",
        IndexType::Hash => "hash",
        IndexType::Composite => "composite",
        IndexType::Phonetic => "phonetic",
        IndexType::Filtered => "filtered",
        IndexType::Vector => "vector",
        IndexType::FullText => "fulltext",
        IndexType::Geo => "geo",
    }
}

/// Map a persisted `kind` string back to its `IndexType`.
///
/// Inverse of [`index_type_kind`]. Returns `None` for an unrecognized kind
/// rather than silently defaulting, so startup reconstruction can surface a
/// corrupt `system_schema.indexes` row instead of registering a wrong type.
pub fn index_type_from_kind(kind: &str) -> Option<ferrosa_index::IndexType> {
    use ferrosa_index::IndexType;
    let ty = match kind {
        "btree" => IndexType::BTree,
        "hash" => IndexType::Hash,
        "composite" => IndexType::Composite,
        "phonetic" => IndexType::Phonetic,
        "filtered" => IndexType::Filtered,
        "vector" => IndexType::Vector,
        "fulltext" => IndexType::FullText,
        "geo" => IndexType::Geo,
        _ => return None,
    };
    Some(ty)
}

/// Convert an `IndexMetadata` into a storage row for `system_schema.indexes`.
///
/// Partition key = `keyspace_name`; composite clustering =
/// `[u16 len][table_name][u16 len][index_name]`; cells = kind, target, options.
pub fn index_to_rows(index: &IndexMetadata) -> SystemRow {
    let ts = now_micros();
    let key = DecoratedKey::new(PartitionKey::new(index.keyspace.as_bytes().to_vec()));

    // Composite clustering: [u16 len][table_name][u16 len][index_name].
    let mut clustering = Vec::new();
    clustering.extend_from_slice(&(index.table.len() as u16).to_be_bytes());
    clustering.extend_from_slice(index.table.as_bytes());
    clustering.extend_from_slice(&(index.name.len() as u16).to_be_bytes());
    clustering.extend_from_slice(index.name.as_bytes());

    let kind = index_type_kind(&index.index_type);
    let target = index.target_columns.join(", ");
    let options_json = serde_json::to_vec(&index.options).unwrap_or_default();

    SystemRow {
        key,
        row: Row {
            clustering,
            cells: vec![
                (
                    INDEXES_COL_KIND,
                    CellValue::live(kind.as_bytes().to_vec(), ts),
                ),
                (INDEXES_COL_TARGET, CellValue::live(target.into_bytes(), ts)),
                (INDEXES_COL_OPTIONS, CellValue::live(options_json, ts)),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        },
    }
}

/// Convert a `UserTypeMetadata` into a storage row for `system_schema.types`.
///
/// Partition key = `keyspace_name`; clustering = `type_name`; cells =
/// `field_names` (JSON array of names) and `field_types` (JSON array of each
/// field's `CqlType` serialized via serde — lossless, so reconstruction at
/// boot rebuilds the exact original type including nested collections / UDT
/// references).
pub fn type_to_row(udt: &UserTypeMetadata) -> SystemRow {
    let ts = now_micros();
    let key = DecoratedKey::new(PartitionKey::new(udt.keyspace.as_bytes().to_vec()));

    let field_names: Vec<&str> = udt.fields.iter().map(|(n, _)| n.as_str()).collect();
    let field_types: Vec<&ferrosa_common::CqlType> = udt.fields.iter().map(|(_, t)| t).collect();
    let names_json = serde_json::to_vec(&field_names).unwrap_or_default();
    let types_json = serde_json::to_vec(&field_types).unwrap_or_default();

    SystemRow {
        key,
        row: Row {
            clustering: udt.name.as_bytes().to_vec(),
            cells: vec![
                (TYPES_COL_FIELD_NAMES, CellValue::live(names_json, ts)),
                (TYPES_COL_FIELD_TYPES, CellValue::live(types_json, ts)),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        },
    }
}

/// Encode the composite clustering key for a `system_schema.functions` row:
/// `[u16 len][function_name][u16 len][argument_types_json]`.
///
/// `argument_types` is the JSON array of the serde `CqlType` for each argument,
/// so two overloads of the same function name with different argument types map
/// to distinct clustering keys (and distinct rows). Shared by the create
/// encoder and the drop tombstone path so a tombstone masks the matching row.
pub fn function_clustering(name: &str, arg_types: &[ferrosa_common::CqlType]) -> Vec<u8> {
    let arg_types_json = serde_json::to_vec(arg_types).unwrap_or_default();
    let mut clustering = Vec::new();
    clustering.extend_from_slice(&(name.len() as u16).to_be_bytes());
    clustering.extend_from_slice(name.as_bytes());
    clustering.extend_from_slice(&(arg_types_json.len() as u16).to_be_bytes());
    clustering.extend_from_slice(&arg_types_json);
    clustering
}

/// Convert a `UserFunctionMetadata` into a storage row for
/// `system_schema.functions`.
///
/// Partition key = `keyspace_name`; composite clustering =
/// `[u16 len][function_name][u16 len][argument_types_json]` (see
/// [`function_clustering`]); cells = `argument_names` (JSON array),
/// `return_type` (serde `CqlType` JSON), `called_on_null_input` (1-byte bool),
/// `language`, `body`. `return_type` is persisted as serde JSON so nested
/// collection / UDT return types reconstruct losslessly at boot.
pub fn function_to_row(func: &UserFunctionMetadata) -> SystemRow {
    let ts = now_micros();
    let key = DecoratedKey::new(PartitionKey::new(func.keyspace.as_bytes().to_vec()));

    let clustering = function_clustering(&func.name, &func.arg_types);
    let names_json = serde_json::to_vec(&func.arg_names).unwrap_or_default();
    let return_type_json = serde_json::to_vec(&func.return_type).unwrap_or_default();

    SystemRow {
        key,
        row: Row {
            clustering,
            cells: vec![
                (
                    FUNCTIONS_COL_ARGUMENT_NAMES,
                    CellValue::live(names_json, ts),
                ),
                (
                    FUNCTIONS_COL_RETURN_TYPE,
                    CellValue::live(return_type_json, ts),
                ),
                (
                    FUNCTIONS_COL_CALLED_ON_NULL,
                    CellValue::live(encode_bool(func.called_on_null), ts),
                ),
                (
                    FUNCTIONS_COL_LANGUAGE,
                    CellValue::live(func.language.as_bytes().to_vec(), ts),
                ),
                (
                    FUNCTIONS_COL_BODY,
                    CellValue::live(func.body.as_bytes().to_vec(), ts),
                ),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        },
    }
}

// ---------------------------------------------------------------------------
// System table TableSchema builders
// ---------------------------------------------------------------------------

use ferrosa_common::schema::{ColumnDefinition, TableSchema};

/// Returns `TableSchema` for `system_schema.keyspaces`.
pub fn keyspaces_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_schema".to_string(),
        table: "keyspaces".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![
            ColumnDefinition {
                name: "durable_writes".to_string(),
                type_name: "org.apache.cassandra.db.marshal.BooleanType".to_string(),
            },
            ColumnDefinition {
                name: "replication".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_schema.tables`.
pub fn tables_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_schema".to_string(),
        table: "tables".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![ColumnDefinition {
            name: "table_name".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "id".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
        }],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_schema.columns`.
pub fn columns_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_schema".to_string(),
        table: "columns".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![
            ColumnDefinition {
                name: "table_name".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "column_name".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        static_columns: vec![],
        regular_columns: vec![
            ColumnDefinition {
                name: "kind".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "position".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            },
            ColumnDefinition {
                name: "type".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "clustering_order".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_auth.roles`.
pub fn roles_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_auth".to_string(),
        table: "roles".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![],
        static_columns: vec![],
        regular_columns: vec![
            ColumnDefinition {
                name: "is_superuser".to_string(),
                type_name: "org.apache.cassandra.db.marshal.BooleanType".to_string(),
            },
            ColumnDefinition {
                name: "can_login".to_string(),
                type_name: "org.apache.cassandra.db.marshal.BooleanType".to_string(),
            },
            ColumnDefinition {
                name: "salted_hash".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "scram".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_auth.role_members`.
pub fn role_members_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_auth".to_string(),
        table: "role_members".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![ColumnDefinition {
            name: "member".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        static_columns: vec![],
        regular_columns: vec![],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_auth.role_permissions`.
pub fn role_permissions_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_auth".to_string(),
        table: "role_permissions".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![ColumnDefinition {
            name: "resource".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        static_columns: vec![],
        regular_columns: vec![ColumnDefinition {
            name: "permissions".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_schema.indexes`.
pub fn indexes_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_schema".to_string(),
        table: "indexes".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![
            ColumnDefinition {
                name: "table_name".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "index_name".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        static_columns: vec![],
        regular_columns: vec![
            ColumnDefinition {
                name: "kind".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "target".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "options".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_schema.types`.
///
/// Cassandra declares `field_names`/`field_types` as `frozen<list<text>>`;
/// ferrosa persists them as UTF8 cells holding JSON (the storage column type
/// is opaque text), while the CQL router advertises the `list<text>` wire
/// type to clients.
pub fn types_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_schema".to_string(),
        table: "types".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![ColumnDefinition {
            name: "type_name".to_string(),
            type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        }],
        static_columns: vec![],
        regular_columns: vec![
            ColumnDefinition {
                name: "field_names".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "field_types".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        extensions: Default::default(),
    }
}

/// Returns `TableSchema` for `system_schema.functions`.
///
/// Cassandra declares `argument_names`/`argument_types` as `frozen<list<text>>`
/// and clusters on `(function_name, argument_types)`. ferrosa persists the
/// cells as opaque UTF8 (JSON for the lists, serde for `return_type`, a 1-byte
/// bool for `called_on_null_input`); the CQL router advertises the Cassandra
/// wire types to clients so driver introspection type-checks pass.
pub fn functions_table_schema() -> TableSchema {
    TableSchema {
        keyspace: "system_schema".to_string(),
        table: "functions".to_string(),
        key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
        clustering_columns: vec![
            ColumnDefinition {
                name: "function_name".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "argument_types".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        static_columns: vec![],
        regular_columns: vec![
            ColumnDefinition {
                name: "argument_names".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "return_type".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "called_on_null_input".to_string(),
                type_name: "org.apache.cassandra.db.marshal.BooleanType".to_string(),
            },
            ColumnDefinition {
                name: "language".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "body".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
        ],
        extensions: Default::default(),
    }
}

/// Returns all system table schemas for registration at bootstrap.
pub fn all_system_table_schemas() -> Vec<TableSchema> {
    let mut schemas = vec![
        keyspaces_table_schema(),
        tables_table_schema(),
        columns_table_schema(),
        indexes_table_schema(),
        types_table_schema(),
        functions_table_schema(),
        roles_table_schema(),
        role_members_table_schema(),
        role_permissions_table_schema(),
    ];
    schemas.extend(super::observability::all_observability_table_schemas());
    schemas
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grant_permission_json_has_canonical_set_order() {
        let grant = GrantEntry {
            role: "canonical_json".into(),
            resource: Resource::Keyspace("ks".into()),
            permissions: [
                Permission::Create,
                Permission::Alter,
                Permission::Drop,
                Permission::Select,
                Permission::Modify,
                Permission::Authorize,
                Permission::Describe,
                Permission::Execute,
                Permission::Backup,
            ]
            .into_iter()
            .collect(),
        };
        let (_, row, _) = grant_to_row(&grant);
        assert_eq!(row.cells[0].1.value.as_deref(),
            Some(&br#"["ALTER","AUTHORIZE","BACKUP","CREATE","DESCRIBE","DROP","EXECUTE","MODIFY","SELECT"]"#[..]),
            "permission JSON bytes must depend on set membership, not HashSet iteration order");
    }

    #[test]
    fn keyspaces_column_indices_are_sequential() {
        assert_eq!(KEYSPACES_COL_DURABLE_WRITES, 0);
        assert_eq!(KEYSPACES_COL_REPLICATION, 1);
    }

    #[test]
    fn tables_column_indices_are_sequential() {
        assert_eq!(TABLES_COL_ID, 0);
    }

    #[test]
    fn columns_column_indices_are_sequential() {
        assert_eq!(COLUMNS_COL_KIND, 0);
        assert_eq!(COLUMNS_COL_POSITION, 1);
        assert_eq!(COLUMNS_COL_TYPE, 2);
        assert_eq!(COLUMNS_COL_CLUSTERING_ORDER, 3);
    }

    #[test]
    fn roles_column_indices_are_sequential() {
        assert_eq!(ROLES_COL_IS_SUPERUSER, 0);
        assert_eq!(ROLES_COL_CAN_LOGIN, 1);
        assert_eq!(ROLES_COL_SALTED_HASH, 2);
        assert_eq!(ROLES_COL_SCRAM, 3);
    }

    // -- Task 2: TableSchema builder tests --

    #[test]
    fn system_schema_keyspaces_table_schema() {
        let schema = keyspaces_table_schema();
        assert_eq!(schema.keyspace, "system_schema");
        assert_eq!(schema.table, "keyspaces");
        assert_eq!(schema.key_type, "org.apache.cassandra.db.marshal.UTF8Type");
        assert!(schema.clustering_columns.is_empty());
        assert_eq!(schema.regular_columns.len(), 2);
        assert_eq!(schema.regular_columns[0].name, "durable_writes");
        assert_eq!(schema.regular_columns[1].name, "replication");
    }

    #[test]
    fn tables_schema_has_clustering_key() {
        let schema = tables_table_schema();
        assert_eq!(schema.keyspace, "system_schema");
        assert_eq!(schema.table, "tables");
        assert_eq!(schema.clustering_columns.len(), 1);
        assert_eq!(schema.clustering_columns[0].name, "table_name");
        assert_eq!(schema.regular_columns.len(), 1);
    }

    #[test]
    fn columns_schema_has_composite_clustering() {
        let schema = columns_table_schema();
        assert_eq!(schema.clustering_columns.len(), 2);
        assert_eq!(schema.clustering_columns[0].name, "table_name");
        assert_eq!(schema.clustering_columns[1].name, "column_name");
        assert_eq!(schema.regular_columns.len(), 4);
    }

    #[test]
    fn roles_schema_layout() {
        let schema = roles_table_schema();
        assert_eq!(schema.keyspace, "system_auth");
        assert_eq!(schema.table, "roles");
        assert_eq!(schema.regular_columns.len(), 4);
    }

    #[test]
    fn role_members_schema_has_clustering() {
        let schema = role_members_table_schema();
        assert_eq!(schema.clustering_columns.len(), 1);
        assert_eq!(schema.clustering_columns[0].name, "member");
        assert!(schema.regular_columns.is_empty());
    }

    #[test]
    fn role_permissions_schema_layout() {
        let schema = role_permissions_table_schema();
        assert_eq!(schema.clustering_columns.len(), 1);
        assert_eq!(schema.clustering_columns[0].name, "resource");
        assert_eq!(schema.regular_columns.len(), 1);
    }

    #[test]
    fn all_system_table_schemas_returns_twelve() {
        let schemas = all_system_table_schemas();
        assert_eq!(schemas.len(), 12);
        let names: Vec<_> = schemas.iter().map(|s| (&s.keyspace, &s.table)).collect();
        assert!(names.contains(&(&"system_schema".to_string(), &"indexes".to_string())));
        assert!(names.contains(&(&"system_schema".to_string(), &"types".to_string())));
        assert!(names.contains(&(&"system_schema".to_string(), &"functions".to_string())));
        assert!(names.contains(&(&"system_schema".to_string(), &"keyspaces".to_string())));
        assert!(names.contains(&(&"system_schema".to_string(), &"tables".to_string())));
        assert!(names.contains(&(&"system_schema".to_string(), &"columns".to_string())));
        assert!(names.contains(&(&"system_auth".to_string(), &"roles".to_string())));
        assert!(names.contains(&(&"system_auth".to_string(), &"role_members".to_string())));
        assert!(names.contains(&(&"system_auth".to_string(), &"role_permissions".to_string())));
        assert!(names.contains(&(&"system_observability".to_string(), &"spans".to_string())));
        assert!(names.contains(&(&"system_observability".to_string(), &"metrics".to_string())));
        assert!(names.contains(&(
            &"system_observability".to_string(),
            &"slow_queries".to_string()
        )));
    }

    // -- Task 4: SystemTableMutation tests --

    #[test]
    fn system_table_mutation_keyspace_created() {
        use crate::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};
        let ks = KeyspaceMetadata {
            name: "my_ks".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: std::collections::HashMap::from([(
                    "replication_factor".to_string(),
                    "3".to_string(),
                )]),
            },
        };
        let mutation = SystemTableMutation::KeyspaceCreated(ks.clone());
        match &mutation {
            SystemTableMutation::KeyspaceCreated(k) => assert_eq!(k.name, "my_ks"),
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn system_table_mutation_role_created() {
        use crate::auth::role::RoleMetadata;
        let role = RoleMetadata {
            name: "admin".to_string(),
            is_superuser: true,
            can_login: true,
            salted_hash: Some("$2b$hash".to_string()),
            member_of: std::collections::HashSet::new(),
            scram: None,
        };
        let mutation = SystemTableMutation::RoleCreated(role);
        match &mutation {
            SystemTableMutation::RoleCreated(r) => assert_eq!(r.name, "admin"),
            _ => panic!("wrong variant"),
        }
    }

    // -- Task 5: Encoding helper tests --

    #[test]
    fn encode_bool_true() {
        assert_eq!(encode_bool(true), vec![0x01]);
    }

    #[test]
    fn encode_bool_false() {
        assert_eq!(encode_bool(false), vec![0x00]);
    }

    #[test]
    fn encode_i32_value() {
        assert_eq!(encode_i32(42), 42i32.to_be_bytes().to_vec());
    }

    // -- Task 6: keyspace_to_row tests --

    #[test]
    fn keyspace_mutation_produces_row() {
        use crate::metadata::keyspace::{KeyspaceMetadata, ReplicationParams};

        let ks = KeyspaceMetadata {
            name: "test_ks".to_string(),
            durable_writes: true,
            replication: ReplicationParams {
                strategy: "SimpleStrategy".to_string(),
                options: std::collections::HashMap::from([(
                    "replication_factor".to_string(),
                    "3".to_string(),
                )]),
            },
        };

        let (key, row, timestamp) = keyspace_to_row(&ks);

        // Partition key is the keyspace name.
        assert_eq!(key.key.as_bytes(), b"test_ks");

        // Row should have 2 cells.
        assert_eq!(row.cells.len(), 2);

        // Cell 0: durable_writes = true (0x01).
        let (idx, cell) = &row.cells[0];
        assert_eq!(*idx, KEYSPACES_COL_DURABLE_WRITES);
        assert_eq!(cell.value.as_deref(), Some(&[0x01][..]));

        // Cell 1: replication as JSON.
        let (idx, cell) = &row.cells[1];
        assert_eq!(*idx, KEYSPACES_COL_REPLICATION);
        assert!(cell.value.is_some());

        // Timestamp should be positive.
        assert!(timestamp > 0);
    }

    // -- Task 7: table_to_rows tests --

    #[test]
    fn table_mutation_produces_tables_and_columns_rows() {
        use crate::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
        use crate::metadata::table::TableParams;

        let mut table = TableMetadata {
            keyspace: "ks".to_string(),
            name: "users".to_string(),
            id: uuid::Uuid::nil(),
            columns: indexmap::IndexMap::new(),
            partition_key: vec!["id".to_string()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: std::collections::HashSet::new(),
            extensions: std::collections::HashMap::new(),
            is_system: false,
        };
        table.columns.insert(
            "id".to_string(),
            ColumnMetadata {
                name: "id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        table.columns.insert(
            "name".to_string(),
            ColumnMetadata {
                name: "name".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );

        let result = table_to_rows(&table);

        // table_row: written to system_schema.tables
        assert_eq!(result.table_row.key.key.as_bytes(), b"ks");
        assert_eq!(result.table_row.row.cells.len(), 1); // id column
                                                         // Clustering key should be the table name.
        assert_eq!(result.table_row.row.clustering, b"users");

        // column_rows: written to system_schema.columns
        assert_eq!(result.column_rows.len(), 2);
    }

    // -- Task 8: role_to_row tests --

    #[test]
    fn role_mutation_produces_row() {
        use crate::auth::role::RoleMetadata;

        let role = RoleMetadata {
            name: "analyst".to_string(),
            is_superuser: false,
            can_login: true,
            salted_hash: Some("$2b$hash".to_string()),
            member_of: std::collections::HashSet::new(),
            scram: None,
        };

        let (key, row, _ts) = role_to_row(&role);

        assert_eq!(key.key.as_bytes(), b"analyst");
        assert_eq!(row.cells.len(), 4);

        let (idx, cell) = &row.cells[0];
        assert_eq!(*idx, ROLES_COL_IS_SUPERUSER);
        assert_eq!(cell.value.as_deref(), Some(&[0x00][..])); // false

        let (idx, cell) = &row.cells[1];
        assert_eq!(*idx, ROLES_COL_CAN_LOGIN);
        assert_eq!(cell.value.as_deref(), Some(&[0x01][..])); // true

        let (idx, cell) = &row.cells[2];
        assert_eq!(*idx, ROLES_COL_SALTED_HASH);
        assert!(cell.value.is_some());
    }

    #[test]
    fn role_with_no_hash_produces_tombstone_cell() {
        use crate::auth::role::RoleMetadata;

        let role = RoleMetadata {
            name: "nohash".to_string(),
            is_superuser: false,
            can_login: false,
            salted_hash: None,
            member_of: std::collections::HashSet::new(),
            scram: None,
        };

        let (_key, row, _ts) = role_to_row(&role);
        let (idx, cell) = &row.cells[2];
        assert_eq!(*idx, ROLES_COL_SALTED_HASH);
        // Null value -> tombstone cell.
        assert!(cell.value.is_none());
    }

    // -- Task 9: grant_to_row tests --

    #[test]
    fn grant_mutation_produces_row() {
        use crate::auth::permission::{GrantEntry, Permission, Resource};

        let grant = GrantEntry {
            role: "reader".to_string(),
            resource: Resource::Table("ks".to_string(), "t".to_string()),
            permissions: [Permission::Select].into_iter().collect(),
        };

        let (key, row, _ts) = grant_to_row(&grant);

        assert_eq!(key.key.as_bytes(), b"reader");
        // Clustering key = resource string.
        assert!(!row.clustering.is_empty());
        // One cell: permissions as JSON.
        assert_eq!(row.cells.len(), 1);
        let (idx, _cell) = &row.cells[0];
        assert_eq!(*idx, PERMISSIONS_COL_PERMISSIONS);
    }

    // -- index column index tests --

    #[test]
    fn indexes_column_indices_are_sequential() {
        assert_eq!(INDEXES_COL_KIND, 0);
        assert_eq!(INDEXES_COL_TARGET, 1);
        assert_eq!(INDEXES_COL_OPTIONS, 2);
    }

    // -- index_to_rows tests --

    #[test]
    fn index_mutation_produces_row() {
        use crate::metadata::index::IndexMetadata;
        use ferrosa_index::IndexType;

        let mut opts = std::collections::HashMap::new();
        opts.insert("threshold".to_string(), "0.8".to_string());
        let idx = IndexMetadata {
            keyspace: "ks".to_string(),
            table: "people".to_string(),
            name: "idx_phonetic_lastname".to_string(),
            index_type: IndexType::Phonetic,
            target_columns: vec!["last_name".to_string()],
            filter_predicate: None,
            options: opts.clone(),
        };

        let row = index_to_rows(&idx);

        // Partition key = keyspace_name.
        assert_eq!(row.key.key.as_bytes(), b"ks");

        // Composite clustering: [u16 len][table][u16 len][index_name].
        let mut expected_clustering = Vec::new();
        expected_clustering.extend_from_slice(&("people".len() as u16).to_be_bytes());
        expected_clustering.extend_from_slice(b"people");
        expected_clustering
            .extend_from_slice(&("idx_phonetic_lastname".len() as u16).to_be_bytes());
        expected_clustering.extend_from_slice(b"idx_phonetic_lastname");
        assert_eq!(row.row.clustering, expected_clustering);

        // Three cells: kind, target, options.
        assert_eq!(row.row.cells.len(), 3);

        let (kind_idx, kind_cell) = &row.row.cells[0];
        assert_eq!(*kind_idx, INDEXES_COL_KIND);
        assert_eq!(kind_cell.value.as_deref(), Some(&b"phonetic"[..]));

        let (target_idx, target_cell) = &row.row.cells[1];
        assert_eq!(*target_idx, INDEXES_COL_TARGET);
        assert_eq!(target_cell.value.as_deref(), Some(&b"last_name"[..]));

        let (options_idx, options_cell) = &row.row.cells[2];
        assert_eq!(*options_idx, INDEXES_COL_OPTIONS);
        let stored: std::collections::HashMap<String, String> =
            serde_json::from_slice(options_cell.value.as_deref().unwrap()).unwrap();
        assert_eq!(stored, opts);

        // Row is live (not a tombstone).
        assert_eq!(row.row.deletion, DeletionTime::LIVE);
    }

    #[test]
    fn index_to_rows_joins_multiple_targets() {
        use crate::metadata::index::IndexMetadata;
        use ferrosa_index::IndexType;

        let idx = IndexMetadata {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            name: "idx_comp".to_string(),
            index_type: IndexType::Composite,
            target_columns: vec!["a".to_string(), "b".to_string()],
            filter_predicate: None,
            options: std::collections::HashMap::new(),
        };

        let row = index_to_rows(&idx);
        let (_, target_cell) = &row.row.cells[1];
        assert_eq!(target_cell.value.as_deref(), Some(&b"a, b"[..]));
    }

    #[test]
    fn indexes_table_schema_layout() {
        let schema = indexes_table_schema();
        assert_eq!(schema.keyspace, "system_schema");
        assert_eq!(schema.table, "indexes");
        assert_eq!(schema.clustering_columns.len(), 2);
        assert_eq!(schema.clustering_columns[0].name, "table_name");
        assert_eq!(schema.clustering_columns[1].name, "index_name");
        assert_eq!(schema.regular_columns.len(), 3);
        assert_eq!(schema.regular_columns[0].name, "kind");
        assert_eq!(schema.regular_columns[1].name, "target");
        assert_eq!(schema.regular_columns[2].name, "options");
    }

    #[test]
    fn index_type_kind_round_trips_through_from_kind() {
        use ferrosa_index::IndexType;
        for ty in [
            IndexType::BTree,
            IndexType::Hash,
            IndexType::Composite,
            IndexType::Phonetic,
            IndexType::Filtered,
            IndexType::Vector,
            IndexType::FullText,
            IndexType::Geo,
        ] {
            let kind = index_type_kind(&ty);
            assert_eq!(
                index_type_from_kind(kind),
                Some(ty),
                "kind {kind} must round-trip back to its IndexType"
            );
        }
        assert_eq!(index_type_from_kind("nonsense"), None);
    }

    #[test]
    fn all_system_table_schemas_includes_indexes() {
        let schemas = all_system_table_schemas();
        let names: Vec<_> = schemas.iter().map(|s| (&s.keyspace, &s.table)).collect();
        assert!(names.contains(&(&"system_schema".to_string(), &"indexes".to_string())));
    }

    // -- system_schema.types tests --

    #[test]
    fn types_column_indices_are_sequential() {
        assert_eq!(TYPES_COL_FIELD_NAMES, 0);
        assert_eq!(TYPES_COL_FIELD_TYPES, 1);
    }

    #[test]
    fn types_table_schema_layout() {
        let schema = types_table_schema();
        assert_eq!(schema.keyspace, "system_schema");
        assert_eq!(schema.table, "types");
        assert_eq!(schema.clustering_columns.len(), 1);
        assert_eq!(schema.clustering_columns[0].name, "type_name");
        assert_eq!(schema.regular_columns.len(), 2);
        assert_eq!(schema.regular_columns[0].name, "field_names");
        assert_eq!(schema.regular_columns[1].name, "field_types");
    }

    #[test]
    fn all_system_table_schemas_includes_types() {
        let schemas = all_system_table_schemas();
        let names: Vec<_> = schemas.iter().map(|s| (&s.keyspace, &s.table)).collect();
        assert!(names.contains(&(&"system_schema".to_string(), &"types".to_string())));
    }

    #[test]
    fn type_to_row_encodes_pk_clustering_and_cells() {
        use ferrosa_common::CqlType;

        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![
                ("street".to_string(), CqlType::Varchar),
                ("zip".to_string(), CqlType::Int),
            ],
        };

        let row = type_to_row(&udt);

        // Partition key = keyspace_name.
        assert_eq!(row.key.key.as_bytes(), b"ks");
        // Clustering = type_name (single text column, no length prefix).
        assert_eq!(row.row.clustering, b"address");

        // Two cells: field_names, field_types.
        assert_eq!(row.row.cells.len(), 2);

        let (names_idx, names_cell) = &row.row.cells[0];
        assert_eq!(*names_idx, TYPES_COL_FIELD_NAMES);
        let names: Vec<String> =
            serde_json::from_slice(names_cell.value.as_deref().unwrap()).unwrap();
        assert_eq!(names, vec!["street".to_string(), "zip".to_string()]);

        let (types_idx, types_cell) = &row.row.cells[1];
        assert_eq!(*types_idx, TYPES_COL_FIELD_TYPES);
        let types: Vec<CqlType> =
            serde_json::from_slice(types_cell.value.as_deref().unwrap()).unwrap();
        assert_eq!(types, vec![CqlType::Varchar, CqlType::Int]);

        // Row is live.
        assert_eq!(row.row.deletion, DeletionTime::LIVE);
    }

    #[test]
    fn type_to_row_round_trips_nested_collection_fields() {
        use ferrosa_common::CqlType;

        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "complex".to_string(),
            fields: vec![
                (
                    "tags".to_string(),
                    CqlType::List(Box::new(CqlType::Varchar)),
                ),
                (
                    "attrs".to_string(),
                    CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Int)),
                ),
            ],
        };

        let row = type_to_row(&udt);
        let (_, types_cell) = &row.row.cells[1];
        let decoded: Vec<CqlType> =
            serde_json::from_slice(types_cell.value.as_deref().unwrap()).unwrap();
        assert_eq!(
            decoded,
            vec![
                CqlType::List(Box::new(CqlType::Varchar)),
                CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Int)),
            ]
        );
    }

    #[test]
    fn type_to_row_empty_fields() {
        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "empty".to_string(),
            fields: vec![],
        };
        let row = type_to_row(&udt);
        let (_, names_cell) = &row.row.cells[0];
        let names: Vec<String> =
            serde_json::from_slice(names_cell.value.as_deref().unwrap()).unwrap();
        assert!(names.is_empty());
    }

    // -- system_schema.functions tests --

    #[test]
    fn functions_column_indices_are_sequential() {
        assert_eq!(FUNCTIONS_COL_ARGUMENT_NAMES, 0);
        assert_eq!(FUNCTIONS_COL_RETURN_TYPE, 1);
        assert_eq!(FUNCTIONS_COL_CALLED_ON_NULL, 2);
        assert_eq!(FUNCTIONS_COL_LANGUAGE, 3);
        assert_eq!(FUNCTIONS_COL_BODY, 4);
    }

    #[test]
    fn functions_table_schema_layout() {
        let schema = functions_table_schema();
        assert_eq!(schema.keyspace, "system_schema");
        assert_eq!(schema.table, "functions");
        assert_eq!(schema.clustering_columns.len(), 2);
        assert_eq!(schema.clustering_columns[0].name, "function_name");
        assert_eq!(schema.clustering_columns[1].name, "argument_types");
        assert_eq!(schema.regular_columns.len(), 5);
        assert_eq!(schema.regular_columns[0].name, "argument_names");
        assert_eq!(schema.regular_columns[1].name, "return_type");
        assert_eq!(schema.regular_columns[2].name, "called_on_null_input");
        assert_eq!(schema.regular_columns[3].name, "language");
        assert_eq!(schema.regular_columns[4].name, "body");
    }

    #[test]
    fn all_system_table_schemas_includes_functions() {
        let schemas = all_system_table_schemas();
        let names: Vec<_> = schemas.iter().map(|s| (&s.keyspace, &s.table)).collect();
        assert!(names.contains(&(&"system_schema".to_string(), &"functions".to_string())));
    }

    fn sample_function() -> UserFunctionMetadata {
        use ferrosa_common::CqlType;
        UserFunctionMetadata {
            keyspace: "ks".into(),
            name: "double_it".into(),
            arg_names: vec!["val".into()],
            arg_types: vec![CqlType::Int],
            return_type: CqlType::Int,
            called_on_null: true,
            language: "wasm".into(),
            body: "deadbeef".into(),
        }
    }

    #[test]
    fn function_to_row_encodes_pk_clustering_and_cells() {
        use ferrosa_common::CqlType;

        let func = sample_function();
        let row = function_to_row(&func);

        // Partition key = keyspace_name.
        assert_eq!(row.key.key.as_bytes(), b"ks");

        // Composite clustering: [u16 len][name][u16 len][arg_types_json].
        let expected = function_clustering("double_it", &[CqlType::Int]);
        assert_eq!(row.row.clustering, expected);

        // Five cells.
        assert_eq!(row.row.cells.len(), 5);

        let (names_idx, names_cell) = &row.row.cells[0];
        assert_eq!(*names_idx, FUNCTIONS_COL_ARGUMENT_NAMES);
        let names: Vec<String> =
            serde_json::from_slice(names_cell.value.as_deref().unwrap()).unwrap();
        assert_eq!(names, vec!["val".to_string()]);

        let (ret_idx, ret_cell) = &row.row.cells[1];
        assert_eq!(*ret_idx, FUNCTIONS_COL_RETURN_TYPE);
        let ret: CqlType = serde_json::from_slice(ret_cell.value.as_deref().unwrap()).unwrap();
        assert_eq!(ret, CqlType::Int);

        let (con_idx, con_cell) = &row.row.cells[2];
        assert_eq!(*con_idx, FUNCTIONS_COL_CALLED_ON_NULL);
        assert_eq!(con_cell.value.as_deref(), Some(&[0x01][..]));

        let (lang_idx, lang_cell) = &row.row.cells[3];
        assert_eq!(*lang_idx, FUNCTIONS_COL_LANGUAGE);
        assert_eq!(lang_cell.value.as_deref(), Some(&b"wasm"[..]));

        let (body_idx, body_cell) = &row.row.cells[4];
        assert_eq!(*body_idx, FUNCTIONS_COL_BODY);
        assert_eq!(body_cell.value.as_deref(), Some(&b"deadbeef"[..]));

        // Row is live.
        assert_eq!(row.row.deletion, DeletionTime::LIVE);
    }

    #[test]
    fn function_clustering_disambiguates_overloads() {
        use ferrosa_common::CqlType;
        let int_overload = function_clustering("normalize", &[CqlType::Int]);
        let text_overload = function_clustering("normalize", &[CqlType::Varchar]);
        assert_ne!(int_overload, text_overload);
        // Same name+args produce identical clustering (so a tombstone masks it).
        assert_eq!(
            int_overload,
            function_clustering("normalize", &[CqlType::Int])
        );
    }

    #[test]
    fn function_to_row_round_trips_nested_return_type() {
        use ferrosa_common::CqlType;
        let mut func = sample_function();
        func.return_type = CqlType::List(Box::new(CqlType::Varchar));
        let row = function_to_row(&func);
        let (_, ret_cell) = &row.row.cells[1];
        let ret: CqlType = serde_json::from_slice(ret_cell.value.as_deref().unwrap()).unwrap();
        assert_eq!(ret, CqlType::List(Box::new(CqlType::Varchar)));
    }

    #[test]
    fn function_to_row_empty_args() {
        use ferrosa_common::CqlType;
        let func = UserFunctionMetadata {
            keyspace: "ks".into(),
            name: "now_utc".into(),
            arg_names: vec![],
            arg_types: vec![],
            return_type: CqlType::Timestamp,
            called_on_null: false,
            language: "wasm".into(),
            body: "cafe".into(),
        };
        let row = function_to_row(&func);
        let (_, names_cell) = &row.row.cells[0];
        let names: Vec<String> =
            serde_json::from_slice(names_cell.value.as_deref().unwrap()).unwrap();
        assert!(names.is_empty());
        let (_, con_cell) = &row.row.cells[2];
        assert_eq!(con_cell.value.as_deref(), Some(&[0x00][..]));
    }

    #[test]
    fn function_mutation_variants_construct() {
        use ferrosa_common::CqlType;
        let func = sample_function();
        match SystemTableMutation::FunctionCreated(func.clone()) {
            SystemTableMutation::FunctionCreated(f) => assert_eq!(f.name, "double_it"),
            _ => panic!("wrong variant"),
        }
        match (SystemTableMutation::FunctionDropped {
            keyspace: "ks".into(),
            name: "double_it".into(),
            arg_types: vec![CqlType::Int],
        }) {
            SystemTableMutation::FunctionDropped {
                keyspace,
                name,
                arg_types,
            } => {
                assert_eq!(keyspace, "ks");
                assert_eq!(name, "double_it");
                assert_eq!(arg_types, vec![CqlType::Int]);
            }
            _ => panic!("wrong variant"),
        }
    }

    #[test]
    fn type_mutation_variants_construct() {
        use ferrosa_common::CqlType;

        let udt = UserTypeMetadata {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
            fields: vec![("street".to_string(), CqlType::Varchar)],
        };
        match SystemTableMutation::TypeCreated(udt.clone()) {
            SystemTableMutation::TypeCreated(u) => assert_eq!(u.name, "address"),
            _ => panic!("wrong variant"),
        }
        match (SystemTableMutation::TypeDropped {
            keyspace: "ks".to_string(),
            name: "address".to_string(),
        }) {
            SystemTableMutation::TypeDropped { keyspace, name } => {
                assert_eq!(keyspace, "ks");
                assert_eq!(name, "address");
            }
            _ => panic!("wrong variant"),
        }
    }
}

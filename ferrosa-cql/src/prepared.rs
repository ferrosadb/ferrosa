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

//! Prepared statement cache using moka W-TinyLFU eviction.
//! Correctness: storage layouts require the same immutable schema identity and
//! resolved table; cached layouts never contain rows or authorization decisions.
//! Last revised: 2026-12-05.
//! Last changed: share prepared SELECT storage mappings within the cache budget.

use crate::ast::Statement;
use crate::types::CqlType;
use ferrosa_schema::{ColumnKind, SchemaSnapshot, TableMetadata};
use ferrosa_storage::column_layout::ColumnLayout;
use md5::{Digest, Md5};
use moka::sync::Cache;
use std::sync::{Arc, Weak};

/// Immutable table-to-wire mappings. Weak identity avoids retaining old schemas.
///
/// Also carries the column types the prepared SELECT fast path needs, resolved
/// from their schema type names once per prepared statement and schema
/// version, so an EXECUTE parses no type name (t_8cac6a73).
#[derive(Debug)]
pub(crate) struct SelectStorageLayout {
    snapshot: Weak<SchemaSnapshot>,
    keyspace: String,
    table: String,
    pub(crate) full_names: Vec<String>,
    pub(crate) pk_indices: Vec<usize>,
    pub(crate) ck_indices: Vec<usize>,
    pub(crate) storage_to_table: Vec<usize>,
    /// Every table column's type, by table column index; `None` where the type
    /// name does not resolve, so a request needing it reports that error.
    pub(crate) column_types: Vec<Option<CqlType>>,
    /// The partition key's types, in key order.
    pub(crate) pk_types: Vec<CqlType>,
    /// Each WHERE clause's partition-key position and type, in clause order.
    pub(crate) where_keys: Vec<(i32, CqlType)>,
    /// The statement's result column names and types.
    pub(crate) result_names: Vec<String>,
    pub(crate) result_types: Vec<CqlType>,
    /// Table column indices of the projection, when every projected column
    /// can be emitted from its stored cell; `None` when one cannot.
    pub(crate) raw_projection: Option<Vec<usize>>,
}

impl SelectStorageLayout {
    pub(crate) fn new(snapshot: &Arc<SchemaSnapshot>, table: &TableMetadata) -> Self {
        let mut storage: Vec<_> = table
            .columns
            .iter()
            .enumerate()
            .filter(|(_, (_, col))| {
                matches!(
                    col.kind,
                    ferrosa_schema::ColumnKind::Regular | ferrosa_schema::ColumnKind::Static
                )
            })
            .filter_map(|(idx, (name, _))| table.storage_column_index(name).map(|id| (id, idx)))
            .collect();
        storage.sort_by_key(|(id, _)| *id);
        Self {
            snapshot: Arc::downgrade(snapshot),
            keyspace: table.keyspace.clone(),
            table: table.name.clone(),
            full_names: table.columns.keys().cloned().collect(),
            pk_indices: table
                .partition_key
                .iter()
                .filter_map(|name| table.columns.get_index_of(name))
                .collect(),
            ck_indices: table
                .clustering_key
                .iter()
                .filter_map(|(name, _)| table.columns.get_index_of(name))
                .collect(),
            storage_to_table: storage.into_iter().map(|(_, idx)| idx).collect(),
            column_types: Vec::new(),
            pk_types: Vec::new(),
            where_keys: Vec::new(),
            result_names: Vec::new(),
            result_types: Vec::new(),
            raw_projection: None,
        }
    }

    fn weight(&self) -> u32 {
        let bytes = std::mem::size_of::<Self>()
            + self.keyspace.capacity()
            + self.table.capacity()
            + self.full_names.capacity() * std::mem::size_of::<String>()
            + self.full_names.iter().map(String::capacity).sum::<usize>()
            + (self.pk_indices.capacity()
                + self.ck_indices.capacity()
                + self.storage_to_table.capacity()
                + self.raw_projection.as_ref().map_or(0, Vec::capacity))
                * std::mem::size_of::<usize>()
            + self.column_types.capacity() * std::mem::size_of::<Option<CqlType>>()
            + (self.pk_types.capacity() + self.result_types.capacity())
                * std::mem::size_of::<CqlType>()
            + self.where_keys.capacity() * std::mem::size_of::<(i32, CqlType)>()
            + self.result_names.capacity() * std::mem::size_of::<String>()
            + self
                .result_names
                .iter()
                .map(String::capacity)
                .sum::<usize>();
        u32::try_from(bytes).unwrap_or(u32::MAX)
    }
}

/// One column of a prepared INSERT, as the fast path writes it.
#[derive(Debug)]
pub(crate) struct InsertColumn {
    pub(crate) kind: ColumnKind,
    /// Position within the partition or clustering key (key columns only).
    pub(crate) position: i32,
    /// Storage column index (regular and static columns only).
    pub(crate) storage_index: Option<u16>,
    /// Whether the column is a non-frozen collection stored one cell per element.
    pub(crate) multicell: bool,
    pub(crate) cql_type: CqlType,
}

/// What a prepared INSERT's fast path derives from the schema: each column's
/// kind, key position, storage index and type, resolved once per prepared
/// statement and schema version instead of on every EXECUTE (t_8cac6a73).
#[derive(Debug)]
pub(crate) struct InsertLayout {
    snapshot: Weak<SchemaSnapshot>,
    pub(crate) key: (String, String),
    pub(crate) table_id: ferrosa_storage::TableId,
    pub(crate) transactional: bool,
    /// The statement's columns, in statement order.
    pub(crate) columns: Vec<InsertColumn>,
    /// The partition key's types, in key order.
    pub(crate) pk_types: Vec<CqlType>,
    /// The columns `storage_index` counts, for the write to carry.
    pub(crate) planned: Arc<ColumnLayout>,
    pub(crate) clustering_names: Vec<String>,
}

impl InsertLayout {
    pub(crate) fn new(
        snapshot: &Arc<SchemaSnapshot>,
        table: &TableMetadata,
        columns: Vec<InsertColumn>,
        pk_types: Vec<CqlType>,
        planned: Arc<ColumnLayout>,
    ) -> Self {
        Self {
            snapshot: Arc::downgrade(snapshot),
            key: (table.keyspace.clone(), table.name.clone()),
            table_id: ferrosa_storage::TableId::new(&table.keyspace, &table.name),
            transactional: ferrosa_common::schema::has_transaction_advisory(&table.extensions),
            columns,
            pk_types,
            clustering_names: table
                .clustering_key
                .iter()
                .map(|(name, _)| name.clone())
                .collect(),
            planned,
        }
    }

    fn weight(&self) -> u32 {
        let bytes = std::mem::size_of::<Self>()
            + self.key.0.capacity()
            + self.table_id.keyspace.capacity()
            + self.key.1.capacity()
            + self.table_id.table.capacity()
            + self.columns.capacity() * std::mem::size_of::<InsertColumn>()
            + self.pk_types.capacity() * std::mem::size_of::<CqlType>()
            + self.clustering_names.capacity() * std::mem::size_of::<String>()
            + self
                .clustering_names
                .iter()
                .map(String::capacity)
                .sum::<usize>()
            + self.planned.encoded().len();
        u32::try_from(bytes).unwrap_or(u32::MAX)
    }
}

/// A prepared statement's cached schema-derived layout. One prepared id is
/// one statement, so it has at most one of these.
#[derive(Debug, Clone)]
enum PlanLayout {
    Select(Arc<SelectStorageLayout>),
    Insert(Arc<InsertLayout>),
}

impl PlanLayout {
    fn weight(&self) -> u32 {
        match self {
            PlanLayout::Select(layout) => layout.weight(),
            PlanLayout::Insert(layout) => layout.weight(),
        }
    }
}

/// The identity a cached layout was built for: the schema snapshot it read,
/// and the table the request resolves to now.
fn layout_matches(
    snapshot: &Weak<SchemaSnapshot>,
    layout_ks: &str,
    layout_table: &str,
    current: &Arc<SchemaSnapshot>,
    keyspace: &str,
    table: &str,
) -> bool {
    snapshot.ptr_eq(&Arc::downgrade(current)) && layout_ks == keyspace && layout_table == table
}

/// A cached prepared statement plan.
#[derive(Debug, Clone)]
pub struct PreparedPlan {
    pub id: [u8; 16],
    pub query: String,
    pub statement: Statement,
    pub keyspace: Option<String>,
    pub result_columns: Vec<(String, CqlType)>,
    pub bound_columns: Vec<(String, CqlType)>,
    pub pk_indexes: Vec<u16>,
    pub table_keyspace: String,
    pub table_name: String,
}

/// Thread-safe prepared statement cache.
///
/// Uses moka's W-TinyLFU (Window Tiny Least Frequently Used) eviction policy
/// for lock-free reads on the EXECUTE hot path. Weight-based capacity
/// ensures memory stays bounded regardless of how many statements are cached.
///
/// Both caches hash their 16-byte id with `ahash`, as `param_cache` does: the
/// default SipHash cost a measurable share of every EXECUTE (t_8cac6a73).
pub struct PreparedCache {
    cache: Cache<[u8; 16], Arc<PreparedPlan>, ahash::RandomState>,
    layouts: Cache<[u8; 16], PlanLayout, ahash::RandomState>,
}

impl PreparedCache {
    /// Create a cache with the given combined approximate byte weight.
    /// Three quarters hold plans; one quarter holds immutable storage layouts.
    pub fn new(max_weight: u64) -> Self {
        let cache = Cache::builder()
            .weigher(|_key: &[u8; 16], value: &Arc<PreparedPlan>| -> u32 {
                // Approximate size: query string + fixed overhead
                (value.query.len() + std::mem::size_of::<PreparedPlan>() + 128) as u32
            })
            .max_capacity(max_weight - max_weight / 4)
            .build_with_hasher(ahash::RandomState::new());
        let layouts = Cache::builder()
            .weigher(|_: &[u8; 16], layout: &PlanLayout| layout.weight())
            .max_capacity(max_weight / 4)
            .build_with_hasher(ahash::RandomState::new());
        Self { cache, layouts }
    }

    /// Look up a prepared plan by its ID.
    pub fn get(&self, id: &[u8; 16]) -> Option<Arc<PreparedPlan>> {
        self.cache.get(id)
    }

    /// Insert a prepared plan into the cache.
    pub fn insert(&self, plan: PreparedPlan) {
        let id = plan.id;
        self.layouts.invalidate(&id);
        self.cache.insert(id, Arc::new(plan));
    }

    pub(crate) fn select_layout(
        &self,
        id: &[u8; 16],
        snapshot: &Arc<SchemaSnapshot>,
        keyspace: &str,
        table: &str,
    ) -> Option<Arc<SelectStorageLayout>> {
        match self.layouts.get(id)? {
            PlanLayout::Select(layout)
                if layout_matches(
                    &layout.snapshot,
                    &layout.keyspace,
                    &layout.table,
                    snapshot,
                    keyspace,
                    table,
                ) =>
            {
                Some(layout)
            }
            _ => None,
        }
    }

    pub(crate) fn cache_select_layout(&self, id: [u8; 16], layout: Arc<SelectStorageLayout>) {
        self.layouts.insert(id, PlanLayout::Select(layout));
    }

    /// The cached INSERT layout for `id`, if it was built for this schema
    /// snapshot and table.
    pub(crate) fn insert_layout(
        &self,
        id: &[u8; 16],
        snapshot: &Arc<SchemaSnapshot>,
        keyspace: &str,
        table: &str,
    ) -> Option<Arc<InsertLayout>> {
        match self.layouts.get(id)? {
            PlanLayout::Insert(layout)
                if layout_matches(
                    &layout.snapshot,
                    &layout.key.0,
                    &layout.key.1,
                    snapshot,
                    keyspace,
                    table,
                ) =>
            {
                Some(layout)
            }
            _ => None,
        }
    }

    pub(crate) fn cache_insert_layout(&self, id: [u8; 16], layout: Arc<InsertLayout>) {
        self.layouts.insert(id, PlanLayout::Insert(layout));
    }

    /// Invalidate all cached plans (e.g., after schema change).
    pub fn invalidate_all(&self) {
        self.cache.invalidate_all();
        self.layouts.invalidate_all();
    }

    /// Compute the MD5 ID for a query string (CQL protocol convention).
    pub fn compute_id(query: &str) -> [u8; 16] {
        let mut hasher = Md5::new();
        hasher.update(query.as_bytes());
        let result = hasher.finalize();
        let mut id = [0u8; 16];
        id.copy_from_slice(&result);
        id
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::*;

    fn test_plan(query: &str) -> PreparedPlan {
        PreparedPlan {
            id: PreparedCache::compute_id(query),
            query: query.to_string(),
            statement: Statement::Select(SelectStatement {
                partition_selection: None,
                json: false,
                keyspace: Some("ks".into()),
                table: "t".into(),
                columns: vec![SelectColumn::Star],
                distinct: false,
                where_clauses: vec![],
                order_by: vec![],
                limit: None,
                allow_filtering: false,
                ann_of: None,
                geo_nearest: None,
                geo_predicates: vec![],
            }),
            keyspace: Some("ks".into()),
            result_columns: vec![("id".into(), CqlType::Int)],
            bound_columns: vec![],
            pk_indexes: vec![],
            table_keyspace: "ks".into(),
            table_name: "t".into(),
        }
    }

    #[test]
    fn compute_id_deterministic() {
        let id1 = PreparedCache::compute_id("SELECT * FROM users");
        let id2 = PreparedCache::compute_id("SELECT * FROM users");
        assert_eq!(id1, id2);
    }

    #[test]
    fn compute_id_different_queries() {
        let id1 = PreparedCache::compute_id("SELECT * FROM users");
        let id2 = PreparedCache::compute_id("SELECT * FROM orders");
        assert_ne!(id1, id2);
    }

    #[test]
    fn insert_and_get() {
        let cache = PreparedCache::new(10 * 1024 * 1024);
        let plan = test_plan("SELECT * FROM t");
        let id = plan.id;
        cache.insert(plan);
        assert!(cache.get(&id).is_some());
    }

    #[test]
    fn get_missing_returns_none() {
        let cache = PreparedCache::new(10 * 1024 * 1024);
        assert!(cache.get(&[0u8; 16]).is_none());
    }

    /// Both caches hash ids with `ahash`, not the default SipHash. A type-level
    /// pin: RED while either cache was built with `std`'s `RandomState`.
    #[test]
    fn caches_hash_ids_with_ahash() {
        fn hasher<K, V, S: 'static>(_: &Cache<K, V, S>) -> std::any::TypeId {
            std::any::TypeId::of::<S>()
        }
        let cache = PreparedCache::new(1024 * 1024);
        let ahash = std::any::TypeId::of::<ahash::RandomState>();
        assert_eq!(hasher(&cache.cache), ahash, "plan cache hasher");
        assert_eq!(hasher(&cache.layouts), ahash, "layout cache hasher");
    }

    #[test]
    fn invalidate_all_clears() {
        let cache = PreparedCache::new(10 * 1024 * 1024);
        let plan = test_plan("SELECT * FROM t");
        let id = plan.id;
        cache.insert(plan);
        cache.invalidate_all();
        assert!(cache.get(&id).is_none());
    }
}

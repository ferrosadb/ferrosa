//! Prepared statement cache using moka W-TinyLFU eviction.
//! Correctness: storage layouts require the same immutable schema identity and
//! resolved table; cached layouts never contain rows or authorization decisions.
//! Last revised: 2026-12-05.
//! Last changed: share prepared SELECT storage mappings within the cache budget.

use crate::ast::Statement;
use crate::types::CqlType;
use ferrosa_schema::{SchemaSnapshot, TableMetadata};
use md5::{Digest, Md5};
use moka::sync::Cache;
use std::sync::{Arc, Weak};

/// Immutable table-to-wire mappings. Weak identity avoids retaining old schemas.
#[derive(Debug)]
pub(crate) struct SelectStorageLayout {
    snapshot: Weak<SchemaSnapshot>,
    keyspace: String,
    table: String,
    pub(crate) full_names: Vec<String>,
    pub(crate) pk_indices: Vec<usize>,
    pub(crate) ck_indices: Vec<usize>,
    pub(crate) storage_to_table: Vec<usize>,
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
                + self.storage_to_table.capacity())
                * std::mem::size_of::<usize>();
        u32::try_from(bytes).unwrap_or(u32::MAX)
    }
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
pub struct PreparedCache {
    cache: Cache<[u8; 16], Arc<PreparedPlan>>,
    select_layouts: Cache<[u8; 16], Arc<SelectStorageLayout>>,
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
            .build();
        let select_layouts = Cache::builder()
            .weigher(|_: &[u8; 16], layout: &Arc<SelectStorageLayout>| layout.weight())
            .max_capacity(max_weight / 4)
            .build();
        Self {
            cache,
            select_layouts,
        }
    }

    /// Look up a prepared plan by its ID.
    pub fn get(&self, id: &[u8; 16]) -> Option<Arc<PreparedPlan>> {
        self.cache.get(id)
    }

    /// Insert a prepared plan into the cache.
    pub fn insert(&self, plan: PreparedPlan) {
        let id = plan.id;
        self.select_layouts.invalidate(&id);
        self.cache.insert(id, Arc::new(plan));
    }

    pub(crate) fn select_layout(
        &self,
        id: &[u8; 16],
        snapshot: &Arc<SchemaSnapshot>,
        keyspace: &str,
        table: &str,
    ) -> Option<Arc<SelectStorageLayout>> {
        self.select_layouts.get(id).filter(|layout| {
            layout.snapshot.ptr_eq(&Arc::downgrade(snapshot))
                && layout.keyspace == keyspace
                && layout.table == table
        })
    }

    pub(crate) fn cache_select_layout(&self, id: [u8; 16], layout: Arc<SelectStorageLayout>) {
        self.select_layouts.insert(id, layout);
    }

    /// Invalidate all cached plans (e.g., after schema change).
    pub fn invalidate_all(&self) {
        self.cache.invalidate_all();
        self.select_layouts.invalidate_all();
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

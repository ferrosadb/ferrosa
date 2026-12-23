//! Row-addressable scoped vector indexes. Generation-local vector offsets
//! cannot be treated as clustering keys. Build the key map and the vector
//! positions together from the reconciled, visible row stream.
use super::{FlushTarget, StoreView, TableStore, VectorMemtableIndex};
use ferrosa_common::{key::DecoratedKey, Error, Result};
use ferrosa_index::vector::RowPosition;
use ferrosa_sstable::types::Partition;
use std::sync::{Arc, Weak};

const CACHE_BYTES: usize = 64 * 1024 * 1024;
const PAGE: usize = 1024;

use parking_lot::{Mutex, RwLock};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};

// Bound queued key memory and work under a sustained write burst.
const MAX_PENDING_BYTES: usize = 256 * 1024;
const MAX_SCOPES: usize = 256;

#[derive(Default)]
struct Changes {
    revision: u64,
    stale: bool,
    keys: BTreeSet<Vec<u8>>,
    bytes: usize,
}

pub(super) struct Scope {
    view: Weak<StoreView>,
    name: String,
    key: Arc<[u8]>,
    rows: RwLock<Rows>,
    changes: Mutex<Changes>,
    // Zero while a cold builder is filling the first pages.
    bytes: AtomicUsize,
}

impl Scope {
    fn current(&self, view: &Arc<StoreView>) -> bool {
        self.view.as_ptr() == Arc::as_ptr(view) && !self.changes.lock().stale
    }

    fn refresh<F: FlushTarget>(&self, store: &TableStore<F>, key: &DecoratedKey) -> Result<bool> {
        // Serialize refreshes for this partition only. Writers never wait on
        // this lock. Keep new edits queued while the point reads are in flight.
        let mut rows = self.rows.write();
        let keys = {
            let mut changes = self.changes.lock();
            if changes.stale {
                return Ok(false);
            }
            changes.bytes = 0;
            std::mem::take(&mut changes.keys)
        };
        if keys.is_empty() {
            return Ok(true);
        }
        let requests: Vec<_> = keys.into_iter().map(|ck| (key.clone(), ck)).collect();
        let pages = match store.read_clustering_rows_batch(&requests) {
            Ok(pages) if pages.len() == requests.len() => pages,
            result => {
                self.changes.lock().stale = true;
                return result.map(|_| false);
            }
        };
        let order = store.clustering_order();
        for ((_, ck), page) in requests.into_iter().zip(pages) {
            if !rows.update(ck, page.as_ref(), &order) {
                self.changes.lock().stale = true;
                return Ok(false);
            }
        }
        self.bytes.store(rows.bytes, Ordering::Release);
        drop(rows);
        store.trim_row_indexes();
        Ok(true)
    }
}

struct Rows {
    key: Arc<[u8]>,
    column: usize,
    dims: usize,
    vectors: VectorMemtableIndex,
    keys: Vec<Vec<u8>>,
    bytes: usize,
}

impl Rows {
    fn update(
        &mut self,
        ck: Vec<u8>,
        page: Option<&Partition>,
        order: &ferrosa_common::ClusteringComparator,
    ) -> bool {
        let cell = page
            .and_then(|p| p.rows.iter().find(|r| r.clustering == ck))
            .and_then(|r| r.cells.iter().find(|(n, _)| usize::from(*n) == self.column));
        let value = match cell {
            Some((_, c)) if c.ttl != 0 => return false,
            Some((_, c)) => c.value.as_ref(),
            None => None,
        };
        let vector = match value {
            Some(v) if v.len() == self.dims * 4 => {
                let Ok(v) = ferrosa_index::bytes_to_f32s::<Arc<[f32]>>(v) else {
                    return false;
                };
                Some(v)
            }
            Some(_) => return false,
            None => None,
        };
        let charge = self.dims * 4 + ck.len() + 160;
        let slot = self.keys.binary_search_by(|k| order.compare(k, &ck));
        match (slot, vector.is_some()) {
            (Err(i), true) => {
                self.bytes += charge;
                if self.bytes > CACHE_BYTES {
                    return false;
                }
                self.keys.insert(i, ck);
            }
            (Ok(i), false) => {
                self.bytes -= charge;
                self.keys.remove(i);
            }
            _ => {}
        }
        self.vectors
            .edit_dense_slot(slot.unwrap_or_else(|i| i), slot.is_ok(), vector, &self.key);
        true
    }

    fn append_page(&mut self, page: &Partition, column: usize, dims: usize) -> bool {
        for row in &page.rows {
            let Some((_, cell)) = row.cells.iter().find(|(n, _)| usize::from(*n) == column) else {
                continue;
            };
            if cell.ttl != 0 {
                return false;
            }
            let Some(value) = &cell.value else { continue };
            if value.len() != dims * 4 {
                return false;
            }
            self.bytes += value.len() + row.clustering.len() + 160;
            if self.bytes > CACHE_BYTES {
                return false;
            }
            let Ok(vector) = ferrosa_index::bytes_to_f32s::<Arc<[f32]>>(value) else {
                return false;
            };
            let pos = RowPosition::new(self.keys.len() as u64);
            self.keys.push(row.clustering.clone());
            self.vectors
                .insert_with_scope(pos, vector, Some(self.key.clone()));
        }
        true
    }
}

impl<F: FlushTarget> TableStore<F> {
    // Writers share the registry through publication and notification. A
    // final barrier prevents a reader from ranking a stale vector then
    // returning an updated row in the gap between those two operations.
    pub(super) fn publish_vector_write(
        &self,
        key: &DecoratedKey,
        ck: Option<&[u8]>,
        put: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let all = crate::table_tombstone::is_table_tombstone_key(key);
        let cache = self.row_indexes.read();
        let result = put();
        for scope in cache
            .iter()
            .filter(|i| all || &*i.key == key.key.as_bytes())
        {
            let mut changes = scope.changes.lock();
            changes.revision = changes.revision.wrapping_add(1);
            if all || ck.is_none() {
                changes.stale = true;
            } else if let Some(k) = ck {
                if !changes.stale && !changes.keys.contains(k) {
                    changes.bytes += k.len() + 64;
                    if changes.bytes > MAX_PENDING_BYTES || changes.keys.len() >= PAGE {
                        changes.stale = true;
                    } else {
                        changes.keys.insert(k.to_vec());
                    }
                }
            }
        }
        result
    }

    fn trim_row_indexes(&self) {
        let mut cache = self.row_indexes.write();
        let mut size = cache
            .iter()
            .map(|i| i.bytes.load(Ordering::Acquire))
            .sum::<usize>();
        while size > CACHE_BYTES || cache.len() > MAX_SCOPES {
            let Some(old) = cache.pop_front() else { break };
            // A detached scope cannot observe future writes.
            old.changes.lock().stale = true;
            size = size.saturating_sub(old.bytes.load(Ordering::Acquire));
        }
    }

    fn populate_scope(
        &self,
        idx: &mut Rows,
        key: &DecoratedKey,
        column: usize,
        dims: usize,
    ) -> Result<bool> {
        let mut after: Option<Vec<u8>> = None;
        loop {
            let page = match &after {
                None => self.read_limited_rows(key, PAGE)?,
                Some(cursor) => self.read_limited_rows_from(key, cursor, PAGE)?,
            };
            let Some(page) = page else { break };
            let Some(last) = page.rows.last() else { break };
            if after.as_ref() == Some(&last.clustering) {
                return Ok(false);
            }
            after = Some(last.clustering.clone());
            if !idx.append_page(&page, column, dims) {
                return Ok(false);
            }
            if page.rows.len() < PAGE {
                break;
            }
        }
        Ok(true)
    }

    fn row_index(
        &self,
        view: &Arc<StoreView>,
        key: &DecoratedKey,
        name: &str,
        dims: usize,
    ) -> Result<Option<Arc<Scope>>> {
        if !view.flushing.is_empty() {
            return Ok(None);
        }
        let Some(cfg) = view
            .indexes
            .catalog
            .vector_index_configs
            .iter()
            .find(|c| c.index_name == name)
        else {
            return Ok(None);
        };
        let scope = key.key.as_bytes();
        let cached = || {
            let mut cache = self.row_indexes.write();
            let now = self.view.load_full();
            cache.retain(|i| i.current(&now));
            cache
                .iter()
                .find(|i| {
                    i.bytes.load(Ordering::Acquire) != 0 && i.name == name && &*i.key == scope
                })
                .cloned()
        };
        if let Some(hit) = cached() {
            return Ok(Some(hit));
        }
        // Limit cold construction to one working set per table. A cache hit
        // does not wait for another partition's I/O.
        let _build = self.row_index_build.lock();
        if !Arc::ptr_eq(view, &self.view.load_full()) {
            return Ok(None);
        }
        if let Some(hit) = cached() {
            return Ok(Some(hit));
        }
        let idx = Arc::new(Scope {
            view: Arc::downgrade(view),
            name: name.into(),
            key: scope.into(),
            rows: RwLock::new(Rows {
                column: cfg.column_position,
                dims,
                key: scope.into(),
                vectors: VectorMemtableIndex::new(cfg.metric, cfg.m, cfg.ef_construction),
                keys: Vec::new(),
                bytes: 512 + scope.len(),
            }),
            changes: Default::default(),
            bytes: AtomicUsize::new(0),
        });
        // Register before reading so concurrent writes are tracked, including
        // an insert behind the pagination cursor.
        self.row_indexes.write().push_back(idx.clone());
        let mut rows = idx.rows.write();
        match self.populate_scope(&mut rows, key, cfg.column_position, dims) {
            Ok(true) if idx.current(&self.view.load_full()) => {}
            result => {
                idx.changes.lock().stale = true;
                return result.map(|_| None);
            }
        }
        idx.bytes.store(rows.bytes, Ordering::Release);
        drop(rows);
        self.trim_row_indexes();
        Ok(Some(idx))
    }
    pub(crate) fn scoped_rows(
        &self,
        key: &DecoratedKey,
        name: &str,
        query: &[f32],
        limit: usize,
    ) -> Result<Option<Vec<Partition>>> {
        self.require_vector_generations_ready(name)?;
        let view = self.view.load_full();
        let Some(index) = self.row_index(&view, key, name, query.len())? else {
            return Ok(None);
        };
        if !index.changes.lock().keys.is_empty() {
            let refreshed = index.refresh(self, key)?;
            if !refreshed {
                return Ok(None);
            }
        }
        let data = index.rows.read();
        let revision = {
            let changes = index.changes.lock();
            if changes.stale || !changes.keys.is_empty() || data.dims != query.len() {
                return Ok(None);
            }
            changes.revision
        };
        let hits = data
            .vectors
            .search_with_scope(query, limit, limit, &index.key)
            .map_err(|e| Error::InvalidData(e.to_string()))?;
        let mut requests = Vec::with_capacity(hits.len());
        for hit in hits {
            let ck = data
                .keys
                .get(hit.position.offset as usize)
                .ok_or_else(|| Error::InvalidData("invalid scoped vector position".into()))?;
            requests.push((key.clone(), ck.clone()));
        }
        drop(data);
        let rows = self.read_clustering_rows_batch(&requests)?;
        // No registry guard is held across scoring or point reads.
        drop(self.row_indexes.write());
        if !index.current(&self.view.load_full())
            || revision != index.changes.lock().revision
            || rows.iter().any(Option::is_none)
        {
            return Ok(None);
        }
        Ok(Some(rows.into_iter().flatten().collect()))
    }
}

//! Row-addressable scoped vector indexes. Generation-local vector offsets
//! cannot be treated as clustering keys. Build the key map and the vector
//! positions together from the reconciled, visible row stream.
use super::{FlushTarget, StoreView, TableStore};
use ferrosa_common::{key::DecoratedKey, Error, Result};
use ferrosa_sstable::projection::Projection;
use ferrosa_sstable::types::Partition;
use std::sync::{Arc, Weak};

const PAGE: usize = 1024;

use parking_lot::{Mutex, RwLock};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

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
    ready: AtomicBool,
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
        if rows.pending >= BLOCK {
            if let Err(error) = rows.compact(&order) {
                self.changes.lock().stale = true;
                return Err(error);
            }
        }
        Ok(true)
    }
}

// Each record is [key length LE][key][dims little-endian floats]. It never
// straddles a page. The scanner borrows both fields from one cache pin.
const BLOCK: usize = 256 * 1024;
struct Encoder {
    index: Projection,
    buffer: Vec<u8>,
}

impl Encoder {
    fn new() -> Result<Self> {
        Ok(Self {
            index: Projection::new()?,
            buffer: Vec::new(),
        })
    }

    fn record(&mut self, key: &[u8], bytes: &[u8]) -> Result<()> {
        if self.buffer.len() + 4 + key.len() + bytes.len() > BLOCK {
            self.flush()?;
        }
        let n = u32::try_from(key.len())
            .map_err(|_| Error::InvalidData("oversized clustering key".into()))?;
        self.buffer.extend_from_slice(&n.to_le_bytes());
        self.buffer.extend_from_slice(key);
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.index.append(&self.buffer)?;
        self.buffer.clear();
        Ok(())
    }
}

struct Edit {
    key: Vec<u8>,
    value: Option<Vec<u8>>,
}

struct Rows {
    column: usize,
    dims: usize,
    metric: ferrosa_index::DistanceMetric,
    base: Encoder,
    edits: Vec<Edit>,
    pending: usize,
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
        if value.is_some_and(|v| v.len() != self.dims * 4) {
            return false;
        }
        let edit = Edit {
            key: ck,
            value: value.map(|v| little_endian(v)),
        };
        self.pending += edit.key.len() + edit.value.as_ref().map_or(0, Vec::len) + 64;
        match self
            .edits
            .binary_search_by(|e| order.compare(&e.key, &edit.key))
        {
            Ok(i) => self.edits[i] = edit,
            Err(i) => self.edits.insert(i, edit),
        }
        true
    }

    fn append_page(&mut self, page: &Partition) -> Result<bool> {
        for row in &page.rows {
            let Some((_, cell)) = row
                .cells
                .iter()
                .find(|(n, _)| usize::from(*n) == self.column)
            else {
                continue;
            };
            if cell.ttl != 0 {
                return Ok(false);
            }
            let Some(value) = &cell.value else { continue };
            if value.len() != self.dims * 4 {
                return Ok(false);
            }
            self.base.record(&row.clustering, &little_endian(value))?;
        }
        Ok(true)
    }

    fn visit(
        &self,
        order: &ferrosa_common::ClusteringComparator,
        mut emit: impl FnMut(&[u8], &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut edits = self.edits.iter().peekable();
        self.base.index.visit(|mut bytes| {
            while !bytes.is_empty() {
                let invalid = || Error::InvalidData("malformed scoped vector page".into());
                let (len, tail) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
                let (key, rest) = tail
                    .split_at_checked(u32::from_le_bytes(*len) as usize)
                    .ok_or_else(invalid)?;
                let (vector, next) = rest.split_at_checked(self.dims * 4).ok_or_else(invalid)?;
                bytes = next;
                let mut replaced = false;
                while let Some(edit) = edits.next_if(|e| !order.compare(&e.key, key).is_gt()) {
                    if let Some(value) = &edit.value {
                        emit(&edit.key, value)?;
                    }
                    if order.compare(&edit.key, key).is_eq() {
                        replaced = true;
                        break;
                    }
                }
                if !replaced {
                    emit(key, vector)?;
                }
            }
            Ok(())
        })?;
        for edit in edits {
            if let Some(value) = &edit.value {
                emit(&edit.key, value)?;
            }
        }
        Ok(())
    }

    // Merge a bounded delta through one old and one new block, never back
    // through the table. Keys arrive in clustering order including edits.
    fn compact(&mut self, order: &ferrosa_common::ClusteringComparator) -> Result<()> {
        let mut next = Encoder::new()?;
        self.visit(order, |k, v| next.record(k, v))?;
        next.flush()?;
        next.buffer = Vec::new();
        self.base = next;
        self.edits.clear();
        self.pending = 0;
        Ok(())
    }

    fn winners(
        &self,
        order: &ferrosa_common::ClusteringComparator,
        query: &[f32],
        limit: usize,
    ) -> Result<Vec<Vec<u8>>> {
        let mut best = std::collections::BinaryHeap::<Winner>::new();
        let start = std::time::Instant::now();
        let mut ordinal = 0;
        self.visit(order, |key, v| {
            let score = ferrosa_index::vector::distance_le(&self.metric, v, query);
            if best.len() < limit
                || best
                    .peek()
                    .is_some_and(|w| score.total_cmp(&w.score).is_lt())
            {
                if best.len() == limit {
                    best.pop();
                }
                best.push(Winner {
                    score,
                    ordinal,
                    key: key.to_vec(),
                });
            }
            ordinal += 1;
            Ok(())
        })?;
        crate::metrics::record_scoped_ranking(ordinal as u64, start.elapsed());
        Ok(best.into_sorted_vec().into_iter().map(|w| w.key).collect())
    }
}

fn little_endian(value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(value.len());
    for word in value.as_chunks::<4>().0 {
        out.extend_from_slice(&u32::from_be_bytes(*word).to_le_bytes());
    }
    out
}

struct Winner {
    score: f32,
    ordinal: usize,
    key: Vec<u8>,
}
impl Ord for Winner {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.score
            .total_cmp(&other.score)
            .then(self.ordinal.cmp(&other.ordinal))
    }
}
impl PartialOrd for Winner {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Winner {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Winner {}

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
        while cache.len() > MAX_SCOPES {
            let Some(old) = cache.pop_front() else { break };
            old.changes.lock().stale = true;
        }
    }

    fn populate_scope(&self, idx: &mut Rows, key: &DecoratedKey) -> Result<bool> {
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
            if !idx.append_page(&page)? {
                return Ok(false);
            }
            if page.rows.len() < PAGE {
                break;
            }
        }
        idx.base.flush()?;
        idx.base.buffer = Vec::new();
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
                .find(|i| i.ready.load(Ordering::Acquire) && i.name == name && &*i.key == scope)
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
                metric: cfg.metric,
                base: Encoder::new()?,
                edits: Vec::new(),
                pending: 0,
            }),
            changes: Default::default(),
            ready: AtomicBool::new(false),
        });
        // Register before reading so concurrent writes are tracked, including
        // an insert behind the pagination cursor.
        self.row_indexes.write().push_back(idx.clone());
        let mut rows = idx.rows.write();
        match self.populate_scope(&mut rows, key) {
            Ok(true) if idx.current(&self.view.load_full()) => {}
            result => {
                idx.changes.lock().stale = true;
                return result.map(|_| None);
            }
        }
        idx.ready.store(true, Ordering::Release);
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
        let hits = match data.winners(&self.clustering_order(), query, limit) {
            Ok(hits) => hits,
            Err(error) => {
                index.changes.lock().stale = true;
                return Err(error);
            }
        };
        let requests: Vec<_> = hits.into_iter().map(|ck| (key.clone(), ck)).collect();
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

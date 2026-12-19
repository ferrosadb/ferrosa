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

//! Native commit-log and SSTable backing for the bounded search catalog.
//! One row per document or mapping. Stage changes until the deployment coordinator accepts the batch.

use super::*;
use ferrosa_common::CellValue;
use ferrosa_sstable::types::{DeletionTime, Row};
const LIMIT: usize = 10000;
const MAX_BYTES: usize = 64 * 1024 * 1024;

// Index the existing clustering bytes. The Arc keeps them alive for both maps.
struct RowKey(Arc<Row>);
impl AsRef<[u8]> for RowKey {
    fn as_ref(&self) -> &[u8] {
        &self.0.clustering
    }
}

pub type Pending = BTreeMap<Vec<u8>, BTreeMap<Bytes, Arc<Row>>>;

#[derive(Default)]
pub struct Store {
    pub pending: Pending,
    sizes: BTreeMap<Bytes, usize>,
    bytes: usize,
    last: i64,
}

impl Store {
    pub fn load(part: Option<ferrosa_sstable::types::Partition>) -> Result<Catalog> {
        let mut store = Self::default();
        let mut indexes = BTreeMap::<Arc<str>, Index>::new();
        if let Some(part) = part {
            store.include(part, None, |name, _, bytes| {
                indexes.entry(name.into()).or_default().meta =
                    serde_json::from_slice(bytes).map_err(internal)?;
                Ok(())
            })?;
        }
        if indexes.values().any(|i| i.meta.mapping.is_null()) {
            return Err(internal("missing index metadata"));
        }
        Ok(Catalog {
            indexes,
            store,
            services: Default::default(),
        })
    }

    pub fn include_documents(
        &mut self,
        name: &str,
        idx: &mut Index,
        part: ferrosa_sstable::types::Partition,
    ) -> Result<()> {
        self.include(part, Some(name), |_, id, bytes| {
            let doc: Doc = serde_json::from_slice(bytes).map_err(internal)?;
            idx.next = idx.next.max(doc.seq + 1);
            idx.docs.insert(id, doc);
            Ok(())
        })
    }

    pub(super) fn include(
        &mut self,
        part: ferrosa_sstable::types::Partition,
        expected: Option<&str>,
        mut apply: impl FnMut(String, String, &[u8]) -> Result<()>,
    ) -> Result<()> {
        for row in part.rows {
            let Some((_, cell)) = row.cells.first() else {
                continue;
            };
            self.last = self.last.max(cell.timestamp);
            let Some(bytes) = &cell.value else { continue };
            let key = &row.clustering;
            let (name, id): (String, String) = serde_json::from_slice(key).map_err(internal)?;
            if (!id.is_empty()).then_some(name.as_str()) != expected {
                return Err(internal("unexpected search record in partition"));
            }
            self.bytes += bytes.as_slice().len();
            if self.sizes.len() >= LIMIT || self.bytes > MAX_BYTES {
                return Err(internal("search catalog exceeds size limit"));
            }
            apply(name, id, bytes.as_slice())?;
            let len = bytes.as_slice().len();
            self.sizes.insert(Bytes::from_owner(RowKey(row)), len);
        }
        Ok(())
    }

    /// Keep the batch private until the coordinator commits it.
    pub fn save(&mut self, name: &str, changes: Vec<(&str, Option<Vec<u8>>)>) -> Result<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(internal)?
            .as_micros() as i64;
        let ts = now.max(self.last + 1);
        let mut rows = Vec::new();
        let mut bytes = self.bytes;
        let mut count = self.sizes.len();
        for (id, value) in changes {
            let key = serde_json::to_vec(&(name, id)).map_err(internal)?;
            if let Some(old) = self.sizes.get(key.as_slice()) {
                bytes -= old;
                count -= 1;
            }
            let size = value.as_ref().map(Vec::len);
            let cell = if let Some(data) = value {
                bytes += data.len();
                count += 1;
                CellValue::live(data, ts)
            } else {
                CellValue::tombstone(ts, (ts / 1000000) as i32)
            };
            rows.push((
                id.is_empty(),
                size,
                Arc::new(Row {
                    clustering: key,
                    cells: vec![(0, cell)],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: Default::default(),
                }),
            ));
        }
        if count > LIMIT || bytes > MAX_BYTES {
            return Err(error(
                413,
                "content_too_long_exception",
                "search request exceeds the catalog limit",
            ));
        }
        self.last = ts;
        for (metadata, size, row) in rows {
            let key = Bytes::from_owner(RowKey(Arc::clone(&row)));
            if let Some(n) = size {
                self.sizes.insert(key.slice(..), n);
            } else {
                self.sizes.remove(&key);
            }
            self.pending
                .entry(cluster::routing_key((!metadata).then_some(name)))
                .or_default()
                .insert(key, row);
        }
        self.bytes = bytes;
        Ok(())
    }
}

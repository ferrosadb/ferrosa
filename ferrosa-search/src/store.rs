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

pub type Pending = BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, Arc<Row>>>;

#[derive(Default)]
pub struct Store {
    pub pending: Pending,
    sizes: BTreeMap<Vec<u8>, usize>,
    bytes: usize,
    last: i64,
}

impl Store {
    pub fn load(part: Option<ferrosa_sstable::types::Partition>) -> Result<Catalog> {
        let mut store = Self::default();
        let mut indexes = BTreeMap::new();
        if let Some(part) = part {
            store.include(&mut indexes, part, None)?;
        }
        if indexes.values().any(|i| i.meta.mapping.is_null()) {
            return Err(internal("missing index metadata"));
        }
        Ok(Catalog { indexes, store })
    }

    pub fn include(
        &mut self,
        indexes: &mut BTreeMap<String, Index>,
        part: ferrosa_sstable::types::Partition,
        expected: Option<&str>,
    ) -> Result<()> {
        for row in &part.rows {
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
            let idx = indexes.entry(name).or_default();
            if id.is_empty() {
                idx.meta = serde_json::from_slice(bytes.as_slice()).map_err(internal)?;
            } else {
                let doc: Doc = serde_json::from_slice(bytes.as_slice()).map_err(internal)?;
                idx.next = idx.next.max(doc.seq + 1);
                idx.docs.insert(id, doc);
            }
            self.bytes += bytes.as_slice().len();
            self.sizes.insert(key.clone(), bytes.as_slice().len());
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
        let mut delta = Vec::new();
        let mut bytes = self.bytes;
        let mut count = self.sizes.len();
        for (id, value) in changes {
            let key = serde_json::to_vec(&(name, id)).map_err(internal)?;
            if let Some(old) = self.sizes.get(&key) {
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
            delta.push((key.clone(), size));
            rows.push(Arc::new(Row {
                clustering: key,
                cells: vec![(0, cell)],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: Default::default(),
            }));
        }
        if count > LIMIT || bytes > MAX_BYTES {
            return Err(error(
                413,
                "content_too_long_exception",
                "search request exceeds the catalog limit",
            ));
        }
        self.last = ts;
        for row in rows {
            let (_, id): (String, String) =
                serde_json::from_slice(&row.clustering).map_err(internal)?;
            let key = cluster::routing_key((!id.is_empty()).then_some(name));
            self.pending
                .entry(key)
                .or_default()
                .insert(row.clustering.clone(), row);
        }
        for (key, size) in delta {
            if let Some(n) = size {
                self.sizes.insert(key, n);
            } else {
                self.sizes.remove(&key);
            }
        }
        self.bytes = bytes;
        Ok(())
    }
}

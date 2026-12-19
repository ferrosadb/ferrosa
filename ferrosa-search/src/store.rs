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

//! Native commit-log and SSTable backing for search.
//! One row per document or mapping. Stage changes until the deployment coordinator accepts the batch.

use super::*;
use ferrosa_common::CellValue;
use ferrosa_sstable::types::{DeletionTime, Row};

// The pending map borrows clustering bytes through the same immutable row.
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
    pub buckets: BTreeMap<Arc<str>, String>,
    last: i64,
    pub writer: Option<cluster::Writer>,
    pub retired: Option<Retired>,
    pub staged: Option<Retired>,
    pub discard: bool,
    buffered: usize,
    payload: usize,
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
            apply(name, id, bytes.as_slice())?;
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
        for (id, value) in changes {
            let key = serde_json::to_vec(&(name, id)).map_err(internal)?;
            self.buffered += 1;
            let cell = if let Some(data) = value {
                self.payload += data.len();
                CellValue::live(data, ts)
            } else {
                CellValue::tombstone(ts, (ts / 1000000) as i32)
            };
            let row = Arc::new(Row {
                clustering: key,
                cells: vec![(0, cell)],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: Default::default(),
            });
            let key = Bytes::from_owner(RowKey(Arc::clone(&row)));
            let bucket = self.buckets.get(name).map_or(name, String::as_str);
            self.pending
                .entry(cluster::routing_key((!id.is_empty()).then_some(bucket)))
                .or_default()
                .insert(key, row);
        }
        self.last = ts;
        Ok(())
    }
}

pub(super) fn generation() -> String {
    format!("_generation_{}", uuid::Uuid::new_v4().simple())
}

pub(super) struct Retired {
    pub name: Arc<str>,
    pub bucket: String,
    pub source: Arc<scan::Reader>,
}

impl Retired {
    pub fn reclaim(self, writer: cluster::Writer) -> Result<()> {
        let mut store = Store::default();
        store.buckets.insert(Arc::clone(&self.name), self.bucket);
        for row in self.source.iter() {
            store.save(&self.name, vec![(row?.id(), None)])?;
            if store.buffered >= 256 {
                store.drain(&writer)?;
            }
        }
        store.drain(&writer)
    }
}
impl Store {
    fn drain(&mut self, writer: &cluster::Writer) -> Result<()> {
        writer.flush(std::mem::take(&mut self.pending))?;
        self.buffered = 0;
        self.payload = 0;
        Ok(())
    }
    pub fn begin_generation(&mut self, name: &str) -> Option<String> {
        let writer = self.writer.as_ref()?;
        let key = generation();
        let name: Arc<str> = name.into();
        self.staged = Some(writer.staged(Arc::clone(&name), &key));
        self.buckets.insert(name, key.to_owned());
        Some(key)
    }
    pub fn finish_generation(&mut self) -> Result<()> {
        if let Some(writer) = self.writer.as_ref() {
            writer.flush(std::mem::take(&mut self.pending))?;
            self.buffered = 0;
            self.payload = 0;
        }
        Ok(())
    }
    pub fn stage(&mut self, name: &str, id: &str, doc: Vec<u8>) -> Result<()> {
        self.save(name, vec![(id, Some(doc))])?;
        if self.buffered >= 256 || self.payload >= 1024 * 1024 {
            self.finish_generation()?;
        }
        Ok(())
    }
}

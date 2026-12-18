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

//! Native commit-log and SSTable backing for the bounded single-node catalog.
//! One row per document or mapping. A single-partition batch publishes changes together.

use super::*;
use ferrosa_common::{
    key::{DecoratedKey, PartitionKey},
    schema::{ColumnDefinition, TableSchema},
    CellValue,
};
use ferrosa_sstable::types::{DeletionTime, Row};
use ferrosa_storage::{commitlog::Mutation, TableId};

const KS: &str = "system_ferrosa_search";
const TABLE: &str = "records_v1";
const LIMIT: usize = 10000;
const MAX_BYTES: usize = 64 * 1024 * 1024;

pub fn register(engine: &StorageEngine) -> ferrosa_common::Result<()> {
    let bytes = "org.apache.cassandra.db.marshal.BytesType";
    let col = |name: &str| ColumnDefinition {
        name: name.into(),
        type_name: bytes.into(),
    };
    engine.register_table(TableSchema {
        keyspace: KS.into(),
        table: TABLE.into(),
        key_type: bytes.into(),
        clustering_columns: vec![col("key")],
        regular_columns: vec![col("payload")],
        static_columns: vec![],
        extensions: Default::default(),
    })
}

fn partition() -> DecoratedKey {
    DecoratedKey::new(PartitionKey::new(b"catalog".to_vec()))
}

pub struct Store {
    engine: Arc<StorageEngine>,
    sizes: BTreeMap<Vec<u8>, usize>,
    bytes: usize,
    last: i64,
}

impl Store {
    pub fn load(engine: Arc<StorageEngine>) -> Result<Catalog> {
        let mut store = Self {
            engine,
            sizes: BTreeMap::new(),
            bytes: 0,
            last: 0,
        };
        let mut indexes = BTreeMap::<String, Index>::new();
        if let Some(part) = store
            .engine
            .read(&TableId::new(KS, TABLE), &partition())
            .map_err(internal)?
        {
            for row in &part.rows {
                let Some((_, cell)) = row.cells.first() else {
                    continue;
                };
                store.last = store.last.max(cell.timestamp);
                let Some(bytes) = &cell.value else { continue };
                let key = &row.clustering;
                let (name, id): (String, String) = serde_json::from_slice(key).map_err(internal)?;
                let idx = indexes.entry(name).or_default();
                if id.is_empty() {
                    idx.meta = serde_json::from_slice(bytes.as_slice()).map_err(internal)?;
                } else {
                    let doc: Doc = serde_json::from_slice(bytes.as_slice()).map_err(internal)?;
                    idx.next = idx.next.max(doc.seq + 1);
                    idx.docs.insert(id, doc);
                }
                store.bytes += bytes.as_slice().len();
                store.sizes.insert(key.clone(), bytes.as_slice().len());
            }
        }
        if indexes.values().any(|i| i.meta.mapping.is_null()) {
            return Err(internal("missing index metadata"));
        }
        Ok(Catalog { indexes, store })
    }

    /// Publish only after the engine accepts the entire change.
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
                "single-node search catalog limit exceeded",
            ));
        }
        self.last = ts;
        let m = Mutation::new(KS.into(), TABLE.into(), partition(), rows, ts);
        self.engine.write_atomic_batch(vec![m]).map_err(internal)?;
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

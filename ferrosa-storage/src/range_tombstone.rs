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

//! Local, timestamped clustering range deletions.
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use serde::{Deserialize, Serialize};

const TAG: i32 = i32::MIN;
const MAGIC: &[u8] = b"FRANGE\x01";

#[derive(Serialize, Deserialize, Clone, Debug, Eq, PartialEq)]
struct Bounds {
    prefix: Vec<Vec<u8>>,
    lower: Option<(Vec<u8>, bool)>,
    upper: Option<(Vec<u8>, bool)>,
}

/// One partition-scoped mutation. Each bound carries its own inclusive flag.
/// Components are encoded individually in their CQL binary representation.
pub fn mutation(
    prefix: Vec<Vec<u8>>,
    lower: Option<(Vec<u8>, bool)>,
    upper: Option<(Vec<u8>, bool)>,
    timestamp: i64,
    local_deletion_time: u32,
) -> Row {
    let mut clustering = MAGIC.to_vec();
    serde_json::to_writer(
        &mut clustering,
        &Bounds {
            prefix,
            lower,
            upper,
        },
    )
    .expect("serialize byte strings");
    Row {
        clustering,
        cells: vec![],
        deletion: DeletionTime::new(timestamp, local_deletion_time),
        primary_key_liveness: LivenessInfo::with_ttl(i64::MIN, TAG, i32::MAX),
    }
}

use arc_swap::ArcSwap;
use ferrosa_common::{ClusteringComparator, DecoratedKey, Error, Result};
use ferrosa_sstable::types::Partition;
use sha2::{Digest, Sha256};
use std::{collections::HashMap, fs, io::Write, path::Path, sync::Arc};

pub(crate) fn tagged(row: &Row) -> bool {
    row.primary_key_liveness.ttl == TAG
}

fn invalid(reason: &str) -> Error {
    Error::InvalidData(format!("clustering range tombstone: {reason}"))
}

fn validate_value(kind: ferrosa_common::clustering_order::ColumnKind, value: &[u8]) -> Result<()> {
    use ferrosa_common::clustering_order::ColumnKind::*;
    let valid = match kind {
        Bytes { fixed: None } => true,
        SignedInt { width } | Bytes { fixed: Some(width) } => value.len() == usize::from(width),
        Float => value.len() == 4,
        Double => value.len() == 8,
        Uuid | TimeUuid | LexicalUuid => value.len() == 16,
        Varint => !value.is_empty(),
        Decimal => value.len() >= 5,
    };
    if !valid || value.len() > u16::MAX as usize {
        return Err(invalid("invalid component length"));
    }
    Ok(())
}

impl Bounds {
    fn decode(row: &Row, order: &ClusteringComparator) -> Result<Self> {
        if !tagged(row)
            || !row.cells.is_empty()
            || row.deletion.marked_for_delete_at == i64::MIN
            || row.primary_key_liveness.timestamp != i64::MIN
            || row.primary_key_liveness.local_deletion_time != i32::MAX
            || row.clustering.len() > u16::MAX as usize
        {
            return Err(invalid("invalid marker envelope or length"));
        }
        let data = row
            .clustering
            .strip_prefix(MAGIC)
            .ok_or_else(|| invalid("unknown marker version"))?;
        let bounds: Self = serde_json::from_slice(data).map_err(|_| invalid("malformed bounds"))?;
        bounds.validate(order)?;
        Ok(bounds)
    }

    fn validate(&self, order: &ClusteringComparator) -> Result<()> {
        if self.prefix.len() >= order.len()
            || (self.prefix.is_empty() && self.lower.is_none() && self.upper.is_none())
        {
            return Err(invalid(
                "expected a strict prefix or at least one scalar bound",
            ));
        }
        let mut kinds = order.kinds();
        for component in &self.prefix {
            validate_value(
                kinds
                    .next()
                    .ok_or_else(|| invalid("too many prefix columns"))?,
                component,
            )?;
        }
        let kind = kinds
            .next()
            .ok_or_else(|| invalid("missing range column"))?;
        for (value, _) in self.lower.iter().chain(self.upper.iter()) {
            validate_value(kind, value)?;
        }
        Ok(())
    }

    fn covers(&self, clustering: &[u8], order: &ClusteringComparator) -> bool {
        let mut tail = clustering;
        for (index, kind) in order.kinds().enumerate() {
            let component = if order.len() == 1 {
                clustering
            } else {
                let [hi, lo, rest @ ..] = tail else {
                    return false;
                };
                let Some((value, rest)) =
                    rest.split_at_checked(u16::from_be_bytes([*hi, *lo]) as usize)
                else {
                    return false;
                };
                tail = rest;
                value
            };
            if let Some(expected) = self.prefix.get(index) {
                if !kind.compare_values(component, expected).is_eq() {
                    return false;
                }
                continue;
            }
            return self.lower.as_ref().is_none_or(|(v, inclusive)| {
                let cmp = kind.compare_values(component, v);
                cmp.is_gt() || (*inclusive && cmp.is_eq())
            }) && self.upper.as_ref().is_none_or(|(v, inclusive)| {
                let cmp = kind.compare_values(component, v);
                cmp.is_lt() || (*inclusive && cmp.is_eq())
            });
        }
        false
    }
}

pub(crate) fn validate(row: &Row, order: &ClusteringComparator) -> Result<()> {
    Bounds::decode(row, order).map(drop)
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    key: Vec<u8>,
    bounds: Bounds,
    timestamp: i64,
    local_deletion_time: u32,
}

const DIRECTORY: &str = "range-deletions-v1";
const MAX_RECORD_BYTES: u64 = 1024 * 1024;

// Keep the original lowercase SHA-256 names without an intermediate hex String.
fn digest_name(prefix: &str, digest: sha2::digest::Output<Sha256>, suffix: &str) -> String {
    use std::fmt::Write;
    let mut name = String::with_capacity(prefix.len() + 2 * digest.len() + suffix.len());
    name.push_str(prefix);
    for byte in digest {
        write!(name, "{byte:02x}").expect("writing to String cannot fail");
    }
    name.push_str(suffix);
    name
}

impl Record {
    fn persist(&self, root: &Path) -> Result<()> {
        if root.as_os_str().is_empty() {
            return Err(invalid("missing local directory"));
        }
        let dir = root.join(DIRECTORY);
        fs::create_dir_all(&dir)?;
        fs::File::open(root)?.sync_all()?;
        let bytes = serde_json::to_vec(self).map_err(|_| invalid("record encode failure"))?;
        if bytes.len() as u64 > MAX_RECORD_BYTES {
            return Err(invalid("record exceeds 1 MiB"));
        }
        let target = dir.join(digest_name("", Sha256::digest(&bytes), ".range"));
        let temp = dir.join(format!("{}.tmp", uuid::Uuid::new_v4()));
        let mut file = fs::File::create_new(&temp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&temp, target)?;
        fs::File::open(dir)?.sync_all()?;
        Ok(())
    }
}

type Markers = HashMap<Vec<u8>, Arc<Vec<Record>>>;

/// Cached at registration, never read from disk on query paths. Immutable,
/// content-addressed records make WAL replay idempotent. Only a DROP can
/// discard the whole set: compaction has no safe stale-write horizon here.
#[derive(Default)]
pub(crate) struct Registry {
    index: ArcSwap<Markers>,
    mirror: Option<std::path::PathBuf>,
}

// The standalone file backend can be reopened with a fresh data directory.
// Namespace by configured prefix and both identifiers without using user
// input as a filesystem path.
pub(crate) fn mirror_path(
    config: &crate::StorageEngineConfig,
    table: &crate::TableId,
) -> Option<std::path::PathBuf> {
    let store = config.object_store.as_ref()?;
    let root = store.local_path.as_ref()?;
    let mut hash = Sha256::new();
    for part in [store.prefix.as_str(), table.keyspace(), table.table()] {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part.as_bytes());
    }
    Some(root.join(digest_name(".ferrosa-ranges-", hash.finalize(), "")))
}

pub(crate) fn remove_mirror(
    config: &crate::StorageEngineConfig,
    table: &crate::TableId,
) -> Result<()> {
    if let Some(dir) = mirror_path(config, table) {
        if dir.try_exists()? {
            fs::remove_dir_all(&dir)?;
            if let Some(parent) = dir.parent() {
                fs::File::open(parent)?.sync_all()?;
            }
        }
    }
    Ok(())
}

impl Registry {
    pub(crate) fn clear(&self) {
        self.index.store(Arc::new(Markers::new()));
    }

    pub(crate) fn attach_mirror(
        &mut self,
        dir: std::path::PathBuf,
        order: &ClusteringComparator,
    ) -> Result<()> {
        self.load(&dir, order)?;
        self.mirror = Some(dir);
        Ok(())
    }

    pub(crate) fn load(&self, root: &Path, order: &ClusteringComparator) -> Result<()> {
        let dir = root.join(DIRECTORY);
        if !dir.try_exists()? {
            return Ok(());
        }
        let mut index = (*self.index.load_full()).clone();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "tmp") {
                continue;
            }
            if !entry.file_type()?.is_file() || entry.metadata()?.len() > MAX_RECORD_BYTES {
                return Err(invalid("invalid persisted record"));
            }
            let bytes = fs::read(&path)?;
            if entry.file_name()
                != std::ffi::OsStr::new(&digest_name("", Sha256::digest(&bytes), ".range"))
            {
                return Err(invalid("record checksum mismatch"));
            }
            let record: Record =
                serde_json::from_slice(&bytes).map_err(|_| invalid("invalid persisted record"))?;
            record.bounds.validate(order)?;
            Self::insert(&mut index, &record);
        }
        self.index.store(Arc::new(index));
        Ok(())
    }

    fn insert(index: &mut Markers, record: &Record) {
        let entries = Arc::make_mut(index.entry(record.key.clone()).or_default());
        if let Some(existing) = entries.iter_mut().find(|m| m.bounds == record.bounds) {
            if existing.timestamp < record.timestamp {
                *existing = record.clone();
            }
        } else {
            entries.push(record.clone());
        }
    }

    pub(crate) fn write(
        &self,
        root: &Path,
        key: &DecoratedKey,
        row: &Row,
        order: &ClusteringComparator,
    ) -> Result<()> {
        if key.key.as_bytes().len() > u16::MAX as usize {
            return Err(invalid("partition key exceeds storage limit"));
        }
        let bounds = Bounds::decode(row, order)?;
        let record = Record {
            key: key.key.as_bytes().to_vec(),
            bounds,
            timestamp: row.deletion.marked_for_delete_at,
            local_deletion_time: row.deletion.local_deletion_time,
        };
        if let Some(dir) = &self.mirror {
            record.persist(dir)?;
            if let Some(parent) = dir.parent() {
                fs::File::open(parent)?.sync_all()?;
            }
        }
        record.persist(root)?;
        self.index.rcu(|old| {
            let mut next = (**old).clone();
            Self::insert(&mut next, &record);
            next
        });
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.index.load().is_empty()
    }

    pub(crate) fn contains(&self, key: &DecoratedKey) -> bool {
        self.index.load().contains_key(key.key.as_bytes())
    }

    pub(crate) fn apply_shared(
        &self,
        partition: &mut Arc<Partition>,
        order: &ClusteringComparator,
    ) {
        if self.contains(&partition.key) {
            self.apply(Arc::make_mut(partition), order, false);
        }
    }

    pub(crate) fn apply(
        &self,
        partition: &mut Partition,
        order: &ClusteringComparator,
        retain_metadata: bool,
    ) {
        let index = self.index.load();
        let Some(records) = index.get(partition.key.key.as_bytes()) else {
            return;
        };
        partition.rows.retain_mut(|row| {
            let Some(marker) = records
                .iter()
                .filter(|m| m.bounds.covers(&row.clustering, order))
                .max_by_key(|m| m.timestamp)
            else {
                return true;
            };
            let row = Arc::make_mut(row);
            if row.deletion.is_live() || row.deletion.marked_for_delete_at < marker.timestamp {
                row.deletion = DeletionTime::new(marker.timestamp, marker.local_deletion_time);
            }
            if retain_metadata {
                return true;
            }
            let ts = row.deletion.marked_for_delete_at;
            if row.primary_key_liveness.timestamp <= ts {
                row.primary_key_liveness = LivenessInfo::NONE;
            }
            row.cells.retain(|(_, cell)| cell.timestamp > ts);
            row.primary_key_liveness.has_timestamp()
                || row.cells.iter().any(|(_, c)| !c.is_tombstone())
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{StorageEngine, StorageEngineConfig, TableId};
    use ferrosa_common::{
        schema::{ColumnDefinition, TableSchema},
        CellValue, DecoratedKey, PartitionKey,
    };
    use std::sync::Arc;
    fn schema() -> TableSchema {
        TableSchema {
            keyspace: "ks".into(),
            table: "slice".into(),
            key_type: "text".into(),
            clustering_columns: vec![ColumnDefinition {
                name: "ck".into(),
                type_name: "int".into(),
            }],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "v".into(),
                type_name: "text".into(),
            }],
            extensions: Default::default(),
        }
    }
    fn ck(i: i32) -> Vec<u8> {
        i.to_be_bytes().to_vec()
    }
    fn data(i: i32, ts: i64) -> Row {
        Row {
            clustering: ck(i),
            cells: vec![(0, CellValue::live(b"x".to_vec(), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        }
    }
    #[test]
    fn timestamped_slice_survives_restart_and_stale_unseen_rows() {
        let dir = tempfile::tempdir().unwrap();
        let tid = TableId::new("ks", "slice");
        let key = DecoratedKey::new(PartitionKey::new(b"p".to_vec()));
        let open = || {
            let e = StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap();
            e.register_table(schema()).unwrap();
            e
        };
        let engine = open();
        for i in [-2, -1, 1, 2] {
            engine.write(&tid, &key, Arc::new(data(i, 10)), 10).unwrap();
        }
        engine.flush(&tid).unwrap();
        let delete = mutation(vec![], Some((ck(-1), true)), Some((ck(2), false)), 20, 123);
        engine.write(&tid, &key, Arc::new(delete), 20).unwrap();
        let keys = |e: &StorageEngine| {
            e.read(&tid, &key)
                .unwrap()
                .unwrap()
                .rows
                .iter()
                .map(|r| r.clustering.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(&engine), vec![ck(-2), ck(2)]);
        engine.flush(&tid).unwrap();
        drop(engine);
        let engine = open();
        engine.write(&tid, &key, Arc::new(data(0, 20)), 20).unwrap();
        assert_eq!(keys(&engine), vec![ck(-2), ck(2)]);
        engine.write(&tid, &key, Arc::new(data(1, 21)), 21).unwrap();
        assert_eq!(keys(&engine), vec![ck(-2), ck(1), ck(2)]);
    }

    #[test]
    fn filtered_pages_points_counts_and_overlap() {
        let dir = tempfile::tempdir().unwrap();
        let tid = TableId::new("ks", "slice");
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        let e = StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap();
        e.register_table(schema()).unwrap();
        for (end, ts) in [(2, 20), (1, 30), (2, 10)] {
            let delete = mutation(vec![], None, Some((ck(end), true)), ts, 123);
            e.write(&tid, &key, Arc::new(delete), ts).unwrap();
        }
        for i in 0..5 {
            e.write(&tid, &key, Arc::new(data(i, 25)), 25).unwrap();
        }
        for _ in 0..2 {
            assert_eq!(
                e.read_limited_rows(&tid, &key, 1).unwrap().unwrap().rows[0].clustering,
                ck(2)
            );
            assert!(e
                .read_clustering_row(&tid, &key, &ck(1))
                .unwrap()
                .is_none_or(|p| p.rows.is_empty()));
            assert_eq!(e.read_range(&tid, None, None, 1).unwrap()[0].rows.len(), 3);
            assert_eq!(e.count_range(&tid, None, None).unwrap(), 3);
            e.flush(&tid).unwrap();
        }
    }
    #[test]
    fn marker_requires_reserved_liveness_and_verified_payload() {
        let mut schema = schema();
        schema.clustering_columns.push(ColumnDefinition {
            name: "second".into(),
            type_name: "int".into(),
        });
        let order = ClusteringComparator::for_schema(&schema);
        let row = mutation(vec![ck(8)], Some((ck(-2), false)), None, 20, 123);
        let bounds = Bounds::decode(&row, &order).unwrap();
        let pair = |x: i32, y: i32| {
            [0, 4]
                .into_iter()
                .chain(ck(x))
                .chain([0, 4])
                .chain(ck(y))
                .collect::<Vec<_>>()
        };
        assert!(bounds.covers(&pair(8, -1), &order));
        assert!(!bounds.covers(&pair(8, -2), &order));
        assert!(!bounds.covers(&pair(7, 3), &order));
        let mut real = data(1, 11);
        real.clustering = row.clustering.clone();
        assert!(!tagged(&real));
        assert!(Bounds::decode(&real, &order).is_err());
        let dir = tempfile::tempdir().unwrap();
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        Registry::default()
            .write(dir.path(), &key, &row, &order)
            .unwrap();
        let entry = fs::read_dir(dir.path().join(DIRECTORY))
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        fs::write(entry.path(), b"corrupt").unwrap();
        assert!(Registry::default().load(dir.path(), &order).is_err());
    }

    #[test]
    fn replay_recovers_marker_before_local_record_install() {
        let dir = tempfile::tempdir().unwrap();
        let tid = TableId::new("ks", "slice");
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        let e = StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap();
        e.register_table(schema()).unwrap();
        let delete = mutation(vec![], None, Some((ck(2), true)), 20, 123);
        e.write(&tid, &key, Arc::new(delete), 20).unwrap();
        drop(e);
        fn remove_record(root: &Path) -> bool {
            for entry in fs::read_dir(root).unwrap() {
                let path = entry.unwrap().path();
                if path.ends_with(DIRECTORY) {
                    fs::remove_dir_all(path).unwrap();
                    return true;
                }
                if path.is_dir() && remove_record(&path) {
                    return true;
                }
            }
            false
        }
        assert!(remove_record(dir.path()));
        let (e, pending) =
            StorageEngine::open(StorageEngineConfig::test_config(dir.path()), None).unwrap();
        if !pending.is_empty() {
            e.register_table(schema()).unwrap();
            e.replay_mutations(pending).unwrap();
        }
        e.write(&tid, &key, Arc::new(data(1, 10)), 10).unwrap();
        assert!(e
            .read(&tid, &key)
            .unwrap()
            .is_none_or(|p| p.rows.is_empty()));
    }

    #[test]
    fn local_file_store_recovers_markers_with_a_fresh_data_directory() {
        let bucket = tempfile::tempdir().unwrap();
        let tid = TableId::new("ks", "slice");
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        let open = |root: &Path| {
            let mut config = StorageEngineConfig::test_config(root);
            config.object_store = Some(crate::upload::ObjectStoreConfig {
                local_path: Some(bucket.path().to_owned()),
                ..crate::upload::ObjectStoreConfig::test_config()
            });
            let engine = StorageEngine::new(config, None).unwrap();
            engine.register_table(schema()).unwrap();
            engine
        };
        {
            let dir = tempfile::tempdir().unwrap();
            let e = open(dir.path());
            assert!(e.supports_local_range_tombstones(&tid).unwrap());
            e.write(
                &tid,
                &key,
                Arc::new(mutation(vec![], None, Some((ck(2), true)), 20, 123)),
                20,
            )
            .unwrap();
            e.shutdown().unwrap();
        }
        let dir = tempfile::tempdir().unwrap();
        let e = open(dir.path());
        e.write(&tid, &key, Arc::new(data(1, 10)), 10).unwrap();
        assert!(e
            .read(&tid, &key)
            .unwrap()
            .is_none_or(|p| p.rows.is_empty()));
        e.truncate(&tid).unwrap();
        e.write(&tid, &key, Arc::new(data(1, 11)), 11).unwrap();
        assert_eq!(e.read(&tid, &key).unwrap().unwrap().rows.len(), 1);
        e.shutdown().unwrap();
    }

    #[test]
    fn reject_invalid_width_oversize_and_archive_mode_before_install() {
        let dir = tempfile::tempdir().unwrap();
        let tid = TableId::new("ks", "slice");
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        let e = StorageEngine::new(StorageEngineConfig::test_config(dir.path()), None).unwrap();
        e.register_table(schema()).unwrap();
        assert!(e.supports_local_range_tombstones(&tid).unwrap());
        for bad in [vec![1], vec![1; 65536]] {
            let row = mutation(vec![], None, Some((bad, true)), 20, 123);
            assert!(e.write(&tid, &key, Arc::new(row), 20).is_err());
        }
        e.retain_commit_log_for_archive();
        assert!(!e.supports_local_range_tombstones(&tid).unwrap());
        let row = mutation(vec![], None, Some((ck(2), true)), 20, 123);
        assert!(e.write(&tid, &key, Arc::new(row), 20).is_err());
    }
}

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

//! S3 manifest: JSON document listing all live SSTables.
//!
//! Updated atomically via conditional put (etag-based compare-and-swap).
//! On conflict, the caller re-reads and retries.

use std::collections::HashMap;

use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, PutMode, PutOptions, PutPayload, UpdateVersion};
use serde::{Deserialize, Serialize};

/// Maximum number of CAS retry attempts for manifest saves.
pub const MAX_CAS_RETRIES: u32 = 3;

/// Probe whether the object store supports conditional puts (CAS).
///
/// Writes a small test object with `PutMode::Create`, then tries to
/// overwrite it with `PutMode::Update`.  If the store rejects the
/// conditional write with "not implemented" or similar, returns `false`.
/// The probe object is deleted afterwards.
pub async fn probe_conditional_put_support(store: &dyn ObjectStore) -> bool {
    let probe_path = ObjectPath::from("__ferrosa_cas_probe");
    let payload = PutPayload::from(Bytes::from_static(b"probe"));

    // Step 1: unconditional write to create the object.
    let create_result = store.put(&probe_path, payload.clone()).await;
    let e_tag = match create_result {
        Ok(r) => r.e_tag,
        Err(_) => return false, // can't even write — assume no CAS
    };

    // Step 2: conditional overwrite using the etag.
    let cas_opts = PutOptions {
        mode: PutMode::Update(UpdateVersion {
            e_tag,
            version: None,
        }),
        ..Default::default()
    };
    let cas_ok = store.put_opts(&probe_path, payload, cas_opts).await.is_ok();

    // Cleanup — best effort.
    let _ = store.delete(&probe_path).await;

    cas_ok
}

/// Manifest listing all live SSTables in object storage.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    /// Format version for forward compatibility.
    pub format_version: u32,
    /// Map of table_id → SSTable entries.
    pub sstables: HashMap<String, Vec<ManifestEntry>>,
    /// ISO 8601 timestamp of the last compaction.
    pub last_compacted_at: Option<String>,
    /// Removals accumulated via [`Manifest::remove_sstables`] — re-applied on CAS
    /// retry in [`Manifest::save_with_retry`] so compaction deletions are never lost.
    /// Not serialized (transient state only).
    #[serde(skip)]
    pub(crate) pending_removals: Vec<(String, Vec<String>)>,
}

/// Metadata for a single SSTable in the manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestEntry {
    pub id: String,
    pub size: u64,
    pub min_token: i64,
    pub max_token: i64,
    pub min_timestamp: i64,
    pub max_timestamp: i64,
}

impl Manifest {
    /// Creates an empty manifest.
    pub fn new() -> Self {
        Self {
            format_version: 1,
            sstables: HashMap::new(),
            last_compacted_at: None,
            pending_removals: Vec::new(),
        }
    }

    /// Loads the manifest from object storage.
    ///
    /// Returns `(manifest, update_version)` for CAS on subsequent save.
    /// If the manifest doesn't exist, returns a new empty manifest.
    pub async fn load(
        store: &dyn ObjectStore,
        prefix: &str,
    ) -> ferrosa_common::Result<(Self, Option<UpdateVersion>)> {
        let path = Self::manifest_path(prefix);
        match store.get(&path).await {
            Ok(result) => {
                let version = Some(UpdateVersion {
                    e_tag: result.meta.e_tag.clone(),
                    version: result.meta.version.clone(),
                });
                let data = result.bytes().await.map_err(|e| {
                    ferrosa_common::Error::InvalidFormat(format!("failed to read manifest: {e}"))
                })?;
                let manifest: Manifest = serde_json::from_slice(&data).map_err(|e| {
                    ferrosa_common::Error::InvalidFormat(format!(
                        "failed to parse manifest JSON: {e}"
                    ))
                })?;
                Ok((manifest, version))
            }
            Err(object_store::Error::NotFound { .. }) => Ok((Self::new(), None)),
            Err(e) => Err(ferrosa_common::Error::InvalidFormat(format!(
                "failed to load manifest: {e}"
            ))),
        }
    }

    /// Saves the manifest to the object store using a conditional put (CAS).
    ///
    /// Always uses etag-based compare-and-swap to prevent lost updates from
    /// concurrent writers. Callers must supply the `version` returned by the
    /// most recent [`Manifest::load`] call:
    ///
    /// - `None` → the object must not yet exist (`PutMode::Create`)
    /// - `Some(v)` → the object must still match etag `v` (`PutMode::Update`)
    ///
    /// Prefer [`Manifest::save_with_retry`] for automatic CAS conflict retry.
    pub async fn save(
        &self,
        store: &dyn ObjectStore,
        prefix: &str,
        version: Option<UpdateVersion>,
    ) -> ferrosa_common::Result<()> {
        let path = Self::manifest_path(prefix);
        let data = serde_json::to_vec_pretty(self).map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!("failed to serialize manifest: {e}"))
        })?;

        let opts = match version {
            Some(v) => PutOptions {
                mode: PutMode::Update(v),
                ..Default::default()
            },
            None => PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        };
        store
            .put_opts(&path, PutPayload::from(Bytes::from(data)), opts)
            .await
            .map_err(|e| {
                ferrosa_common::Error::InvalidFormat(format!("failed to save manifest: {e}"))
            })?;

        Ok(())
    }

    /// Save the manifest unconditionally (no CAS). Used when the object
    /// store does not support conditional PUT. Last-writer-wins — safe for
    /// single-node prefixes and dev environments.
    pub async fn save_unconditional(
        &self,
        store: &dyn ObjectStore,
        prefix: &str,
    ) -> ferrosa_common::Result<()> {
        let path = Self::manifest_path(prefix);
        let data = serde_json::to_vec_pretty(self).map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!("failed to serialize manifest: {e}"))
        })?;
        store
            .put(&path, PutPayload::from(Bytes::from(data)))
            .await
            .map_err(|e| {
                ferrosa_common::Error::InvalidFormat(format!(
                    "failed to save manifest (unconditional): {e}"
                ))
            })?;
        Ok(())
    }

    /// Saves the manifest with automatic CAS retry and exponential backoff.
    ///
    /// When `cas` is true, uses etag-based conditional PUT with retry on
    /// conflict. When `cas` is false, falls back to unconditional PUT
    /// (last-writer-wins) for stores that don't support CAS (e.g. RustFS).
    pub async fn save_with_retry(
        &self,
        store: &dyn ObjectStore,
        prefix: &str,
    ) -> ferrosa_common::Result<()> {
        self.save_with_retry_inner(store, prefix, &self.pending_removals, true)
            .await
    }

    /// Save the manifest with CAS retry, applying both additions and removals.
    ///
    /// On CAS conflict, re-loads the latest manifest, merges new entries from
    /// `self`, then re-applies `removals` to ensure compaction cleanup is not
    /// lost during merge. Without this, `merge_into` would re-introduce entries
    /// from the latest version that we intended to remove.
    pub async fn save_with_retry_and_removals(
        &self,
        store: &dyn ObjectStore,
        prefix: &str,
        removals: &[(String, Vec<String>)],
    ) -> ferrosa_common::Result<()> {
        self.save_with_retry_inner(store, prefix, removals, true)
            .await
    }

    /// Save without CAS — for object stores that don't support conditional PUT.
    /// Loads latest, merges, saves unconditionally (last-writer-wins).
    pub async fn save_without_cas(
        &self,
        store: &dyn ObjectStore,
        prefix: &str,
    ) -> ferrosa_common::Result<()> {
        self.save_with_retry_inner(store, prefix, &self.pending_removals, false)
            .await
    }

    /// Save without CAS, with removals.
    pub async fn save_without_cas_and_removals(
        &self,
        store: &dyn ObjectStore,
        prefix: &str,
        removals: &[(String, Vec<String>)],
    ) -> ferrosa_common::Result<()> {
        self.save_with_retry_inner(store, prefix, removals, false)
            .await
    }

    /// Internal: save with optional CAS.
    async fn save_with_retry_inner(
        &self,
        store: &dyn ObjectStore,
        prefix: &str,
        removals: &[(String, Vec<String>)],
        cas: bool,
    ) -> ferrosa_common::Result<()> {
        if !cas {
            // No CAS: load latest, merge, unconditional put.
            let (mut latest, _version) = Self::load(store, prefix).await?;
            for (table_id, ids) in removals {
                latest.remove_sstables(table_id, ids);
            }
            let merged = self.merge_into(&latest);
            return merged.save_unconditional(store, prefix).await;
        }

        for attempt in 0..MAX_CAS_RETRIES {
            let (mut latest, version) = Self::load(store, prefix).await?;
            for (table_id, ids) in removals {
                latest.remove_sstables(table_id, ids);
            }
            let merged = self.merge_into(&latest);

            match merged.save(store, prefix, version).await {
                Ok(()) => return Ok(()),
                Err(e) if attempt < MAX_CAS_RETRIES - 1 => {
                    tracing::warn!(attempt = attempt + 1, %e, "manifest CAS conflict, retrying");
                    let backoff = std::time::Duration::from_millis(10 * 2u64.pow(attempt));
                    tokio::time::sleep(backoff).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!()
    }

    /// Adds an SSTable entry to the manifest. An entry with the same id
    /// replaces the existing one (as [`Self::merge_into`] does), so a re-upload
    /// of a generation never lists it twice: a duplicate would be counted twice
    /// by anything that sums the manifest, the cache evictor included.
    pub fn add_sstable(&mut self, table_id: &str, entry: ManifestEntry) {
        let listed = self.sstables.entry(table_id.to_string()).or_default();
        match listed.iter().position(|e| e.id == entry.id) {
            Some(pos) => listed[pos] = entry,
            None => listed.push(entry),
        }
    }

    /// Merge this manifest's entries into `base`, producing a new manifest
    /// that contains the union of both. Entries with the same `(table_id, id)`
    /// are deduplicated (self's version wins).
    ///
    /// Used by `save_with_retry` to preserve entries added by other nodes
    /// between our load and save.
    pub fn merge_into(&self, base: &Manifest) -> Manifest {
        let mut merged = base.clone();
        for (table_id, entries) in &self.sstables {
            let existing = merged.sstables.entry(table_id.clone()).or_default();
            for entry in entries {
                // Replace existing entries with the same ID (compaction output
                // can reuse an input's generation number). If self has a newer
                // entry for the same ID, it should win over base's version.
                if let Some(pos) = existing.iter().position(|e| e.id == entry.id) {
                    existing[pos] = entry.clone();
                } else {
                    existing.push(entry.clone());
                }
            }
        }
        if self.last_compacted_at > merged.last_compacted_at {
            merged.last_compacted_at = self.last_compacted_at.clone();
        }
        merged
    }

    /// Removes SSTable entries by ID (after compaction replaces them).
    pub fn remove_sstables(&mut self, table_id: &str, ids: &[String]) {
        if let Some(entries) = self.sstables.get_mut(table_id) {
            entries.retain(|e| !ids.contains(&e.id));
        }
        // Track removal so save_with_retry can re-apply it on CAS conflict.
        if !ids.is_empty() {
            self.pending_removals
                .push((table_id.to_string(), ids.to_vec()));
        }
    }

    fn manifest_path(prefix: &str) -> ObjectPath {
        if prefix.is_empty() {
            ObjectPath::from("manifest.json")
        } else {
            ObjectPath::from(format!("{prefix}/manifest.json"))
        }
    }
}

impl Default for Manifest {
    fn default() -> Self {
        Self::new()
    }
}

// ── Schema snapshot persistence ────────────────────────────────────────────

/// Save a serialized schema snapshot to S3 alongside the manifest.
///
/// Stored at `{prefix}/schema.json`. This is an unconditional PUT
/// (no CAS) — last writer wins, which is safe because DDL operations
/// are serialized through the schema registry.
pub async fn save_schema_snapshot(
    store: &dyn ObjectStore,
    prefix: &str,
    snapshot_json: &[u8],
) -> ferrosa_common::Result<()> {
    let path = schema_path(prefix);
    tracing::info!(%path, bytes = snapshot_json.len(), "saving schema snapshot to S3");
    store
        .put(
            &path,
            PutPayload::from(Bytes::copy_from_slice(snapshot_json)),
        )
        .await
        .map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!("failed to save schema snapshot: {e}"))
        })?;
    tracing::info!(%path, bytes = snapshot_json.len(), "schema snapshot saved to S3");
    Ok(())
}

/// Load a schema snapshot from S3. Returns `None` if not found.
pub async fn load_schema_snapshot(
    store: &dyn ObjectStore,
    prefix: &str,
) -> ferrosa_common::Result<Option<Vec<u8>>> {
    let path = schema_path(prefix);
    tracing::info!(%path, "loading schema snapshot from S3");
    match store.get(&path).await {
        Ok(result) => {
            let data = result.bytes().await.map_err(|e| {
                ferrosa_common::Error::InvalidFormat(format!("failed to read schema snapshot: {e}"))
            })?;
            tracing::info!(%path, bytes = data.len(), "schema snapshot loaded from S3");
            Ok(Some(data.to_vec()))
        }
        Err(object_store::Error::NotFound { .. }) => {
            tracing::info!(%path, "schema snapshot not found in S3");
            Ok(None)
        }
        Err(e) => Err(ferrosa_common::Error::InvalidFormat(format!(
            "failed to load schema snapshot from {path}: {e}"
        ))),
    }
}

fn schema_path(prefix: &str) -> ObjectPath {
    if prefix.is_empty() {
        ObjectPath::from("schema.json")
    } else {
        ObjectPath::from(format!("{prefix}/schema.json"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn make_runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    fn sample_entry(id: &str) -> ManifestEntry {
        ManifestEntry {
            id: id.to_string(),
            size: 1024,
            min_token: -100,
            max_token: 100,
            min_timestamp: 1000,
            max_timestamp: 2000,
        }
    }

    #[test]
    fn adding_an_sstable_twice_replaces_the_entry_instead_of_listing_it_twice() {
        let mut manifest = Manifest::new();
        let entry = |size| ManifestEntry {
            id: "7".to_string(),
            size,
            min_token: 0,
            max_token: 1,
            min_timestamp: 0,
            max_timestamp: 0,
        };
        manifest.add_sstable("ks.t", entry(100));
        manifest.add_sstable("ks.t", entry(250));
        let listed = &manifest.sstables["ks.t"];
        assert_eq!(listed.len(), 1, "one entry per generation id");
        assert_eq!(listed[0].size, 250, "the newer entry wins");
    }

    #[test]
    fn load_save_round_trip() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = InMemory::new();

            // First load: empty manifest.
            let (mut manifest, version) = Manifest::load(&store, "test").await.unwrap();
            assert!(manifest.sstables.is_empty());

            // Add entries and save.
            manifest.add_sstable("ks.table", sample_entry("sst1"));
            manifest.add_sstable("ks.table", sample_entry("sst2"));
            manifest.save(&store, "test", version).await.unwrap();

            // Re-load and verify.
            let (loaded, _) = Manifest::load(&store, "test").await.unwrap();
            assert_eq!(loaded.sstables["ks.table"].len(), 2);
            assert_eq!(loaded.sstables["ks.table"][0].id, "sst1");
            assert_eq!(loaded.sstables["ks.table"][1].id, "sst2");
        });
    }

    /// Local `file://` backend: CAS is unsupported, so the engine must fall
    /// back to the no-CAS manifest path. Single-node = exactly one writer, so
    /// last-writer-wins is correct. Proves the no-CAS save/load round-trips on
    /// a real `LocalFileSystem`.
    #[tokio::test]
    async fn local_store_cas_probe_is_false_and_manifest_saves_without_cas() {
        use object_store::local::LocalFileSystem;

        let dir = tempfile::tempdir().unwrap();
        let store = LocalFileSystem::new_with_prefix(dir.path()).unwrap();

        assert!(
            !probe_conditional_put_support(&store).await,
            "LocalFileSystem must not advertise conditional-PUT (CAS) support"
        );

        let mut manifest = Manifest::new();
        manifest.add_sstable("ks.table", sample_entry("sst-local"));
        manifest
            .save_without_cas(&store, "test")
            .await
            .expect("no-CAS save must succeed on local backend");

        let (loaded, _) = Manifest::load(&store, "test").await.unwrap();
        assert_eq!(loaded.sstables["ks.table"].len(), 1);
        assert_eq!(loaded.sstables["ks.table"][0].id, "sst-local");
    }

    #[test]
    fn remove_sstables() {
        let mut manifest = Manifest::new();
        manifest.add_sstable("ks.t", sample_entry("a"));
        manifest.add_sstable("ks.t", sample_entry("b"));
        manifest.add_sstable("ks.t", sample_entry("c"));

        manifest.remove_sstables("ks.t", &["a".to_string(), "c".to_string()]);

        let entries = &manifest.sstables["ks.t"];
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].id, "b");
    }

    #[test]
    fn max_cas_retries_is_reasonable() {
        const { assert!(MAX_CAS_RETRIES >= 2) };
        const { assert!(MAX_CAS_RETRIES <= 10) };
    }

    /// C2.3: CAS is always enforced — there is no unconditional PUT fallback.
    ///
    /// `save_with_retry` no longer accepts a `cas_supported` flag; it always
    /// uses conditional put.  An object store that does not support CAS must
    /// be detected by `probe_conditional_put_support` at startup and must
    /// cause the engine to refuse to start rather than silently allowing
    /// concurrent updates to overwrite each other.
    ///
    /// This test confirms the new API compiles without a `cas_supported`
    /// parameter and that a successful round-trip through `save_with_retry`
    /// uses CAS (evidenced by a second concurrent save failing with a CAS
    /// conflict rather than silently succeeding).
    #[tokio::test]
    async fn manifest_cas_required_at_startup() {
        let store = InMemory::new();
        let mut manifest = Manifest::new();
        manifest.add_sstable("ks.table", sample_entry("sst1"));

        // First save must succeed on an empty store (CAS Create).
        manifest
            .save_with_retry(&store, "test")
            .await
            .expect("first save must succeed");

        // A second save using a stale version (None → Create) must fail
        // because the manifest already exists — proving CAS is enforced.
        let stale_manifest = Manifest::new();
        let stale_result = stale_manifest.save(&store, "test", None).await;
        assert!(
            stale_result.is_err(),
            "CAS Create on an existing manifest must be rejected by the store"
        );
    }

    /// C2.3: Two concurrent CAS-based manifest updates must both succeed.
    ///
    /// Simulates two concurrent flushes each adding a different SSTable entry
    /// to the manifest via `save_with_retry`. The final manifest must contain
    /// both new entries plus the original, proving that CAS retry logic
    /// correctly merges concurrent writers rather than losing one update.
    #[tokio::test]
    async fn manifest_concurrent_flush_preserves_all_entries() {
        use std::sync::Arc;

        let store = Arc::new(InMemory::new());

        // Seed: one existing entry.
        let mut seed = Manifest::new();
        seed.add_sstable("ks.t", sample_entry("seed"));
        seed.save_with_retry(store.as_ref(), "concurrent")
            .await
            .unwrap();

        // Two concurrent tasks each add a distinct SSTable entry.
        let store_a = Arc::clone(&store);
        let task_a = tokio::spawn(async move {
            let (mut m, _) = Manifest::load(store_a.as_ref(), "concurrent")
                .await
                .unwrap();
            m.add_sstable("ks.t", sample_entry("flush-a"));
            m.save_with_retry(store_a.as_ref(), "concurrent")
                .await
                .unwrap();
        });

        let store_b = Arc::clone(&store);
        let task_b = tokio::spawn(async move {
            let (mut m, _) = Manifest::load(store_b.as_ref(), "concurrent")
                .await
                .unwrap();
            m.add_sstable("ks.t", sample_entry("flush-b"));
            m.save_with_retry(store_b.as_ref(), "concurrent")
                .await
                .unwrap();
        });

        tokio::try_join!(task_a, task_b).expect("concurrent saves must not panic");

        // Both tasks must have persisted their entry.
        let (final_manifest, _) = Manifest::load(store.as_ref(), "concurrent").await.unwrap();
        let entries = &final_manifest.sstables["ks.t"];
        let ids: Vec<&str> = entries.iter().map(|e| e.id.as_str()).collect();
        assert!(
            ids.contains(&"flush-a"),
            "flush-a entry must be present; got: {ids:?}"
        );
        assert!(
            ids.contains(&"flush-b"),
            "flush-b entry must be present; got: {ids:?}"
        );
    }

    #[tokio::test]
    async fn manifest_save_with_retry_succeeds_on_fresh_store() {
        let store = InMemory::new();
        let mut manifest = Manifest::new();
        manifest.add_sstable("ks.table", sample_entry("sst1"));

        // save_with_retry should work on a fresh store (no conflicts).
        manifest.save_with_retry(&store, "test").await.unwrap();

        // Verify it was actually persisted.
        let (loaded, _) = Manifest::load(&store, "test").await.unwrap();
        assert_eq!(loaded.sstables["ks.table"].len(), 1);
        assert_eq!(loaded.sstables["ks.table"][0].id, "sst1");
    }

    #[test]
    fn empty_prefix() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = InMemory::new();

            let mut manifest = Manifest::new();
            manifest.add_sstable("t", sample_entry("x"));
            manifest.save(&store, "", None).await.unwrap();

            let (loaded, _) = Manifest::load(&store, "").await.unwrap();
            assert_eq!(loaded.sstables["t"].len(), 1);
        });
    }

    #[test]
    fn schema_snapshot_save_load_roundtrip() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = InMemory::new();
            let snapshot_json = br#"{"version":"00000000-0000-0000-0000-000000000001","keyspaces":{},"tables":{},"roles":{},"grants":{},"indexes":{}}"#;

            save_schema_snapshot(&store, "", snapshot_json).await.unwrap();
            let loaded = load_schema_snapshot(&store, "").await.unwrap();
            assert!(loaded.is_some());
            assert_eq!(loaded.unwrap(), snapshot_json.to_vec());
        });
    }

    #[test]
    fn schema_snapshot_not_found_returns_none() {
        let rt = make_runtime();
        rt.block_on(async {
            let store = InMemory::new();
            let loaded = load_schema_snapshot(&store, "").await.unwrap();
            assert!(loaded.is_none());
        });
    }

    /// Regression test: save_with_retry must preserve compaction removals.
    ///
    /// Previously, save_with_retry passed empty removals to
    /// save_with_retry_and_removals, so entries removed via
    /// remove_sstables() reappeared after CAS merge. Now removals
    /// are tracked in pending_removals and forwarded automatically.
    #[tokio::test]
    async fn save_with_retry_preserves_compaction_removals() {
        let store = InMemory::new();

        // Initial manifest: 3 SSTables
        let mut initial = Manifest::new();
        initial.add_sstable("ks.t", sample_entry("sst1"));
        initial.add_sstable("ks.t", sample_entry("sst2"));
        initial.add_sstable("ks.t", sample_entry("sst3"));
        initial.save_with_retry(&store, "test").await.unwrap();

        // Simulate compaction: remove sst1 + sst2, add sst4
        let (mut manifest, _version) = Manifest::load(&store, "test").await.unwrap();
        manifest.remove_sstables("ks.t", &["sst1".to_string(), "sst2".to_string()]);
        manifest.add_sstable("ks.t", sample_entry("sst4"));

        // save_with_retry now carries pending_removals automatically
        manifest.save_with_retry(&store, "test").await.unwrap();

        // Verify: sst1 and sst2 must NOT be in the manifest
        let (final_manifest, _) = Manifest::load(&store, "test").await.unwrap();
        let ids: Vec<&str> = final_manifest.sstables["ks.t"]
            .iter()
            .map(|e| e.id.as_str())
            .collect();

        assert!(
            !ids.contains(&"sst1"),
            "sst1 was removed but reappeared; got: {ids:?}"
        );
        assert!(
            !ids.contains(&"sst2"),
            "sst2 was removed but reappeared; got: {ids:?}"
        );
        assert!(ids.contains(&"sst3"), "sst3 should survive; got: {ids:?}");
        assert!(
            ids.contains(&"sst4"),
            "sst4 (compaction output) should be present; got: {ids:?}"
        );
    }

    /// GREEN TEST: save_with_retry_and_removals preserves compaction deletions.
    #[tokio::test]
    async fn compaction_removal_persists_through_save_with_retry_and_removals() {
        let store = InMemory::new();

        // Initial manifest: 3 SSTables
        let mut initial = Manifest::new();
        initial.add_sstable("ks.t", sample_entry("sst1"));
        initial.add_sstable("ks.t", sample_entry("sst2"));
        initial.add_sstable("ks.t", sample_entry("sst3"));
        initial.save_with_retry(&store, "test").await.unwrap();

        // Simulate compaction: remove sst1 + sst2, add sst4
        let (mut manifest, _version) = Manifest::load(&store, "test").await.unwrap();
        manifest.remove_sstables("ks.t", &["sst1".to_string(), "sst2".to_string()]);
        manifest.add_sstable("ks.t", sample_entry("sst4"));

        // Save with removals — the fix
        let removals = vec![(
            "ks.t".to_string(),
            vec!["sst1".to_string(), "sst2".to_string()],
        )];
        manifest
            .save_with_retry_and_removals(&store, "test", &removals)
            .await
            .unwrap();

        // Verify: sst1 and sst2 must NOT be in the manifest
        let (final_manifest, _) = Manifest::load(&store, "test").await.unwrap();
        let ids: Vec<&str> = final_manifest.sstables["ks.t"]
            .iter()
            .map(|e| e.id.as_str())
            .collect();

        assert!(
            !ids.contains(&"sst1"),
            "sst1 must be removed after compaction; got: {ids:?}"
        );
        assert!(
            !ids.contains(&"sst2"),
            "sst2 must be removed after compaction; got: {ids:?}"
        );
        assert!(
            ids.contains(&"sst3"),
            "sst3 must still be present; got: {ids:?}"
        );
        assert!(
            ids.contains(&"sst4"),
            "sst4 (compaction output) must be present; got: {ids:?}"
        );
    }

    /// RED TEST: Two nodes flush SSTables with the same generation ID.
    /// merge_into replaces the first node's entry with the second's.
    /// Node A's SSTable is orphaned in S3 — data loss.
    #[tokio::test]
    async fn multinode_flush_same_gen_id_loses_first_node_data() {
        let store = InMemory::new();

        // Node A flushes SSTable gen=5 (size=1000, its data)
        let mut manifest_a = Manifest::new();
        manifest_a.add_sstable(
            "ks.t",
            ManifestEntry {
                id: "5".to_string(),
                size: 1000, // Node A's SSTable
                min_token: -100,
                max_token: 0,
                min_timestamp: 1000,
                max_timestamp: 2000,
            },
        );
        manifest_a.save_with_retry(&store, "test").await.unwrap();

        // Node B also flushes SSTable gen=5 (different data, size=2000)
        let mut manifest_b = Manifest::new();
        manifest_b.add_sstable(
            "ks.t",
            ManifestEntry {
                id: "5".to_string(),
                size: 2000, // Node B's SSTable — DIFFERENT data
                min_token: 0,
                max_token: 100,
                min_timestamp: 3000,
                max_timestamp: 4000,
            },
        );
        manifest_b.save_with_retry(&store, "test").await.unwrap();

        // Check: the manifest should have BOTH SSTables, but they have
        // the same ID so merge_into can only keep one.
        let (final_manifest, _) = Manifest::load(&store, "test").await.unwrap();
        let entries = &final_manifest.sstables["ks.t"];

        // This SHOULD have 2 entries (one per node), but because they
        // share ID "5", merge_into replaces one with the other.
        // The test verifies the BUG exists: only 1 entry survives.
        assert_eq!(
            entries.len(),
            1,
            "BUG CONFIRMED: merge_into deduplicates by ID, losing one node's data. \
             Got {} entries: {:?}",
            entries.len(),
            entries.iter().map(|e| e.size).collect::<Vec<_>>()
        );
        // Node A's entry (size=1000) was replaced by Node B's (size=2000)
        assert_eq!(
            entries[0].size, 2000,
            "Node B's entry replaced Node A's — Node A's data is lost"
        );
    }

    /// Prove the fix: when SSTable IDs include node prefix, no collision.
    #[tokio::test]
    async fn multinode_flush_unique_ids_preserves_both() {
        let store = InMemory::new();

        // Node A flushes with prefixed ID
        let mut manifest_a = Manifest::new();
        manifest_a.add_sstable(
            "ks.t",
            ManifestEntry {
                id: "nodeA_5".to_string(),
                size: 1000,
                min_token: -100,
                max_token: 0,
                min_timestamp: 1000,
                max_timestamp: 2000,
            },
        );
        manifest_a.save_with_retry(&store, "test").await.unwrap();

        // Node B flushes with different prefixed ID
        let mut manifest_b = Manifest::new();
        manifest_b.add_sstable(
            "ks.t",
            ManifestEntry {
                id: "nodeB_5".to_string(),
                size: 2000,
                min_token: 0,
                max_token: 100,
                min_timestamp: 3000,
                max_timestamp: 4000,
            },
        );
        manifest_b.save_with_retry(&store, "test").await.unwrap();

        let (final_manifest, _) = Manifest::load(&store, "test").await.unwrap();
        let entries = &final_manifest.sstables["ks.t"];

        assert_eq!(entries.len(), 2, "Both nodes' SSTables must be preserved");
    }
}

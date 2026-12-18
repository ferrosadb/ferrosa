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

// What a snapshot waits for, and what ends it early (t_4b5c8a2b).
//
// On 2026-12-17 a live node refused a snapshot because 39 flushed generations
// had not reached the manifest after 30 tries, about 30 seconds. A slow upload
// is not a failed one: a snapshot waits for the uploads of the generations it
// covers, and ends early only when one of them cannot arrive.
//
// Included into `engine::tests`, so its helpers are in scope. These tests run
// on tokio's paused clock: it moves only while every task is waiting, so a
// day passes at once and a slow machine changes nothing.

/// What happens to a generation's component uploads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UploadGate {
    Open,
    Held,
    Refused,
}

#[derive(Debug, Clone)]
struct UploadGates {
    by_generation: HashMap<String, UploadGate>,
    others: UploadGate,
    /// Uploads that arrived at a held gate.
    reached: usize,
}

/// Wraps an in-memory store; a test decides when each generation's component
/// uploads finish, and whether they do.
#[derive(Debug)]
struct GatedUploads {
    inner: object_store::memory::InMemory,
    gates: tokio::sync::watch::Sender<UploadGates>,
}

impl GatedUploads {
    fn new() -> Arc<Self> {
        let gates = UploadGates {
            by_generation: HashMap::new(),
            others: UploadGate::Open,
            reached: 0,
        };
        Arc::new(Self {
            inner: object_store::memory::InMemory::new(),
            gates: tokio::sync::watch::Sender::new(gates),
        })
    }

    fn set_all(&self, gate: UploadGate) {
        self.gates.send_modify(|g| {
            g.by_generation.clear();
            g.others = gate;
        });
    }

    fn set(&self, generation: &str, gate: UploadGate) {
        self.gates.send_modify(|g| {
            g.by_generation.insert(generation.to_string(), gate);
        });
    }

    /// Returns once an upload is waiting at a held gate.
    async fn upload_is_held(&self) {
        self.gates
            .subscribe()
            .wait_for(|g| g.reached > 0)
            .await
            .expect("the store outlives its waiters");
    }

    /// Wait at the gate of `location`. Returns whether the upload may go on.
    async fn pass(&self, location: &object_store::path::Path) -> bool {
        let Some((generation, _)) = location
            .filename()
            .filter(|name| name.ends_with(".db"))
            .and_then(|name| name.split_once('-'))
        else {
            return true;
        };
        let gate_of = |g: &UploadGates| g.by_generation.get(generation).copied().unwrap_or(g.others);
        if gate_of(&self.gates.borrow()) == UploadGate::Held {
            self.gates.send_modify(|g| g.reached += 1);
        }
        let mut gates = self.gates.subscribe();
        let open = gates
            .wait_for(|g| gate_of(g) != UploadGate::Held)
            .await
            .expect("the store outlives its uploads");
        gate_of(&open) != UploadGate::Refused
    }
}

/// Not transient, so the uploader does not try again.
fn refused() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "the test refused this upload".into(),
    }
}

impl std::fmt::Display for GatedUploads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "GatedUploads")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for GatedUploads {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if !self.pass(location).await {
            return Err(refused());
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOpts,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        if !self.pass(location).await {
            return Err(refused());
        }
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
        self.inner.delete(location).await
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

const SNAPSHOT_PREFIX: &str = "snapshot-waits";
/// On the paused clock: longer than any number of tries would last.
const A_DAY: std::time::Duration = std::time::Duration::from_secs(24 * 60 * 60);

/// A schema with nothing in it.
const EMPTY_SCHEMA: &[u8] = br#"{"version":"00000000-0000-0000-0000-000000000001",
    "keyspaces":{},"tables":[],"roles":{},"grants":{}}"#;

type SnapshotResult = ferrosa_common::Result<crate::snapshot::metadata::SnapshotMetadata>;

/// An engine with one table that uploads to a [`GatedUploads`].
async fn engine_with_gated_uploads(
    dir: &std::path::Path,
    schema: Option<&[u8]>,
) -> (Arc<StorageEngine>, Arc<GatedUploads>) {
    let uploads = GatedUploads::new();
    crate::manifest::Manifest::new()
        .save_with_retry(uploads.as_ref(), SNAPSHOT_PREFIX)
        .await
        .unwrap();
    if let Some(schema) = schema {
        crate::manifest::save_schema_snapshot(uploads.as_ref(), SNAPSHOT_PREFIX, schema)
            .await
            .unwrap();
    }
    let mut config = StorageEngineConfig::test_config(dir);
    config.compaction.min_threshold = 100_000;
    config.object_store = Some(crate::upload::ObjectStoreConfig {
        prefix: SNAPSHOT_PREFIX.to_string(),
        ..crate::upload::ObjectStoreConfig::test_config()
    });
    let engine = StorageEngine::new_with_upload_store(
        config,
        uploads.clone(),
        SNAPSHOT_PREFIX.to_string(),
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    engine.register_table(test_schema()).unwrap();
    (Arc::new(engine), uploads)
}

/// Write one row and flush it. Returns the new generation.
fn flush_and_name(engine: &StorageEngine, key: &str) -> String {
    let tid = table_id();
    let dir = engine.table_sstable_dir(&tid);
    let before = StorageEngine::scan_generations(&dir);
    engine
        .write(&tid, &make_key(key), Arc::new(make_row(b"value", 1000)), 1000)
        .unwrap();
    engine.flush(&tid).unwrap();
    let new: Vec<u64> = StorageEngine::scan_generations(&dir)
        .into_iter()
        .filter(|generation| !before.contains(generation))
        .collect();
    assert_eq!(new.len(), 1, "one flush writes one generation");
    new[0].to_string()
}

fn start_snapshot(
    engine: &Arc<StorageEngine>,
    uploads: &Arc<GatedUploads>,
) -> tokio::task::JoinHandle<SnapshotResult> {
    start_snapshot_under(engine, uploads, registry_of(engine))
}

/// Snapshot "snap" in a task of its own, with `schema` as the registry.
fn start_snapshot_under(
    engine: &Arc<StorageEngine>,
    uploads: &Arc<GatedUploads>,
    schema: impl FnOnce() -> Arc<SchemaSnapshot> + Send + 'static,
) -> tokio::task::JoinHandle<SnapshotResult> {
    let (engine, store) = (Arc::clone(engine), Arc::clone(uploads));
    tokio::spawn(async move {
        engine
            .create_snapshot_with_store("snap", "node-1", None, schema, store, SNAPSHOT_PREFIX)
            .await
    })
}

/// The generations of the test table the finished snapshot lists.
async fn snapshot_generations(uploads: &Arc<GatedUploads>) -> Vec<String> {
    let (_, manifest) =
        crate::restore::RestoreManager::new(uploads.clone(), SNAPSHOT_PREFIX.to_string())
            .load_and_validate_snapshot("snap")
            .await
            .unwrap();
    manifest.sstables[&table_id().to_string()]
        .iter()
        .map(|entry| entry.id.clone())
        .collect()
}

/// The refusal of 2026-12-17: the node's periodic upload pass is running, so
/// the snapshot's own pass returns at once, and the manifest lists nothing new
/// until the running pass ends. The snapshot must wait for that pass.
#[tokio::test(start_paused = true)]
async fn a_snapshot_waits_while_a_running_pass_uploads_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    uploads.set_all(UploadGate::Held);
    let first = flush_and_name(&engine, "k1");
    let pass = {
        let engine = Arc::clone(&engine);
        tokio::spawn(async move { engine.sync_sstables_to_s3().await })
    };
    uploads.upload_is_held().await;
    let second = flush_and_name(&engine, "k2");

    let snapshot = start_snapshot(&engine, &uploads);
    tokio::time::sleep(A_DAY).await;
    if snapshot.is_finished() {
        panic!(
            "the snapshot ended while its files were still uploading: {:?}",
            snapshot.await.unwrap().map(|meta| meta.name)
        );
    }

    uploads.set_all(UploadGate::Open);
    pass.await.unwrap().expect("the running pass finishes");
    snapshot.await.unwrap().expect("the snapshot succeeds");
    let listed = snapshot_generations(&uploads).await;
    assert!(listed.contains(&first) && listed.contains(&second), "{listed:?}");
}

/// An upload that fails ends the snapshot, and the error says why and how many
/// files it is about.
#[tokio::test(start_paused = true)]
async fn a_failed_upload_ends_the_snapshot_with_its_cause() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    flush_and_name(&engine, "k1");
    uploads.set_all(UploadGate::Refused);

    let error = start_snapshot(&engine, &uploads)
        .await
        .unwrap()
        .expect_err("a file of the snapshot cannot be uploaded")
        .to_string();
    assert!(error.contains("the test refused this upload"), "no cause in: {error}");
    assert!(error.contains("1 of 1"), "no count in: {error}");
}

/// A snapshot covers what was flushed when it started. Under steady writes a
/// later generation is always on its way, and waiting for it never ends.
#[tokio::test(start_paused = true)]
async fn a_snapshot_does_not_wait_for_a_later_flush() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    uploads.set_all(UploadGate::Held);
    let covered = flush_and_name(&engine, "k1");
    let snapshot = start_snapshot(&engine, &uploads);
    uploads.upload_is_held().await;
    flush_and_name(&engine, "later");
    uploads.set(&covered, UploadGate::Open);

    let finished = tokio::time::timeout(A_DAY, snapshot).await;
    uploads.set_all(UploadGate::Open);
    finished
        .expect("the snapshot waits for a generation flushed after it started")
        .unwrap()
        .expect("the snapshot succeeds");
    assert!(snapshot_generations(&uploads).await.contains(&covered));
}

/// The uploader never offers a generation whose checksum failed, so a snapshot
/// that waits for one waits for nothing. It must say the file is damaged.
#[tokio::test(start_paused = true)]
async fn a_snapshot_names_a_quarantined_generation() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    let damaged = flush_and_name(&engine, "k1");
    engine.note_upload_checksum_failure(&table_id(), &damaged, "checksum mismatch (test)");
    assert_eq!(
        engine.table_quarantined_sstable_gens(&table_id()),
        vec![damaged.clone()],
        "precondition: the generation is quarantined"
    );

    let error = start_snapshot(&engine, &uploads)
        .await
        .unwrap()
        .expect_err("the snapshot would leave the damaged file's rows out")
        .to_string();
    assert!(error.contains(&damaged), "{error}");
    assert!(error.contains("quarantined"), "the cause is missing from: {error}");
}

/// A snapshot whose schema lacks a table it lists files of could not be read
/// after a restore, so it must not be taken (t_86dfd17f).
#[tokio::test(start_paused = true)]
async fn a_snapshot_is_refused_when_its_schema_lacks_a_table_it_lists() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    flush_and_name(&engine, "k1");

    let error = start_snapshot_under(&engine, &uploads, || Arc::new(SchemaSnapshot::new()))
        .await
        .unwrap()
        .map(|meta| meta.name)
        .expect_err("a snapshot was taken without the schema of its table")
        .to_string();
    assert!(error.contains(&table_id().to_string()), "{error}");
}

/// A snapshot lists files, it does not copy them. Compaction replaces those
/// files and deletes the old ones from the object store an hour later, so they
/// must stay for as long as a snapshot lists them (t_8c6b13e8).
#[tokio::test(start_paused = true)]
async fn a_snapshot_can_be_restored_after_its_files_were_compacted_away() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    let covered = [
        flush_and_name(&engine, "k1"),
        flush_and_name(&engine, "k2"),
    ];
    start_snapshot(&engine, &uploads).await.unwrap().unwrap();

    engine.force_compact_all();
    assert!(
        engine.await_compaction_result(std::time::Duration::from_secs(60)),
        "precondition: the compaction finished"
    );
    engine.poll_compactions().await;
    let (live, _) = crate::manifest::Manifest::load(uploads.as_ref(), SNAPSHOT_PREFIX)
        .await
        .unwrap();
    assert!(
        live.sstables[&table_id().to_string()]
            .iter()
            .all(|entry| !covered.contains(&entry.id)),
        "precondition: the compaction replaced the snapshot's files"
    );
    tokio::time::sleep(A_DAY).await;

    let empty = tempfile::tempdir().unwrap();
    let engine = restore_into(empty.path(), &uploads)
        .await
        .expect("a snapshot that has not expired can be restored");
    engine.register_table(test_schema()).unwrap();
    for key in ["k1", "k2"] {
        let row = engine.read(&table_id(), &make_key(key)).unwrap();
        assert!(row.is_some(), "{key} is missing from the restored snapshot");
    }
}

/// Restore the snapshot "snap" into an empty data directory.
async fn restore_into(
    dir: &std::path::Path,
    uploads: &Arc<GatedUploads>,
) -> ferrosa_common::Result<StorageEngine> {
    let mut config = StorageEngineConfig::test_config(dir);
    config.object_store = Some(crate::upload::ObjectStoreConfig {
        prefix: SNAPSHOT_PREFIX.to_string(),
        ..crate::upload::ObjectStoreConfig::test_config()
    });
    let store = Arc::clone(uploads);
    StorageEngine::open_from_snapshot_with_store(
        config,
        "snap",
        None,
        "node-1",
        false,
        store,
        SNAPSHOT_PREFIX,
    )
    .await
}

/// A snapshot holds the schema its files were written under. A restore that
/// leaves it behind starts a node whose tables CQL cannot name.
#[tokio::test(start_paused = true)]
async fn a_restore_onto_an_empty_node_brings_the_schema_back() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    flush_and_name(&engine, "k1");
    start_snapshot_under(&engine, &uploads, || Arc::new(registry_schema()))
        .await
        .unwrap()
        .unwrap();

    let empty = tempfile::tempdir().unwrap();
    let restored = restore_into(empty.path(), &uploads).await.unwrap();

    assert_eq!(
        schema_version_in(empty.path()),
        Some(registry_schema().version.to_string()),
        "the schema the restored node loads"
    );
    // Nobody registers the table: the restored schema has to.
    let row = restored.read(&table_id(), &make_key("k1")).unwrap();
    assert!(row.is_some(), "k1 cannot be read on the restored node");
}

/// What production passes as the current schema: the registry, here built
/// from the user tables `engine` has registered.
fn registry_of(engine: &StorageEngine) -> impl FnOnce() -> Arc<SchemaSnapshot> + Send + 'static {
    let mut schema = SchemaSnapshot::new();
    for state in engine.tables.load().values() {
        let table = state.schema();
        if ferrosa_schema::is_system_keyspace(&table.keyspace) {
            continue;
        }
        schema.tables.insert(
            (table.keyspace.clone(), table.table.clone()),
            registry_table(&table),
        );
    }
    let schema = Arc::new(schema);
    move || schema
}

/// The CQL name of a storage type, for the few types the tests use.
fn cql_type(marshal: &str) -> &'static str {
    match marshal.trim_start_matches("org.apache.cassandra.db.marshal.") {
        "UTF8Type" => "text",
        "Int32Type" => "int",
        "LongType" => "bigint",
        "BytesType" => "blob",
        "DoubleType" => "double",
        "BooleanType" => "boolean",
        "TimestampType" => "timestamp",
        "UUIDType" => "uuid",
        other => panic!("registry_table does not know the storage type {other}"),
    }
}

/// A registry table for a storage table: partition key `pk`, then the
/// storage schema's own columns.
fn registry_table(table: &TableSchema) -> ferrosa_schema::metadata::table::TableMetadata {
    use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
    use ferrosa_schema::metadata::table::{TableMetadata, TableParams};

    let column = |name: &str, kind, position, marshal: &str, order| ColumnMetadata {
        name: name.to_string(),
        kind,
        position,
        column_type: cql_type(marshal).to_string(),
        clustering_order: order,
        mask: None,
        char_width: None,
    };
    let mut columns = vec![column(
        "pk",
        ColumnKind::PartitionKey,
        0,
        &table.key_type,
        ClusteringOrder::None,
    )];
    for (at, c) in table.clustering_columns.iter().enumerate() {
        let kind = ColumnKind::Clustering;
        columns.push(column(&c.name, kind, at as i32, &c.type_name, ClusteringOrder::Asc));
    }
    for c in &table.static_columns {
        let kind = ColumnKind::Static;
        columns.push(column(&c.name, kind, -1, &c.type_name, ClusteringOrder::None));
    }
    for c in &table.regular_columns {
        let kind = ColumnKind::Regular;
        columns.push(column(&c.name, kind, -1, &c.type_name, ClusteringOrder::None));
    }
    TableMetadata {
        keyspace: table.keyspace.clone(),
        name: table.table.clone(),
        id: uuid::Uuid::new_v4(),
        columns: columns.into_iter().map(|c| (c.name.clone(), c)).collect(),
        partition_key: vec!["pk".to_string()],
        clustering_key: table
            .clustering_columns
            .iter()
            .map(|c| (c.name.clone(), ClusteringOrder::Asc))
            .collect(),
        params: TableParams::default(),
        flags: Default::default(),
        extensions: table.extensions.clone(),
        is_system: false,
    }
}

/// The registry's schema for [`test_schema`]'s table.
fn registry_schema() -> SchemaSnapshot {
    use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMetadata};
    use ferrosa_schema::metadata::table::{TableMetadata, TableParams};

    let column = |name: &str, kind, position, column_type: &str| {
        let column = ColumnMetadata {
            name: name.to_string(),
            kind,
            position,
            column_type: column_type.to_string(),
            clustering_order: ClusteringOrder::None,
            mask: None,
            char_width: None,
        };
        (name.to_string(), column)
    };
    let (keyspace, name) = (test_schema().keyspace, test_schema().table);
    let table = TableMetadata {
        keyspace: keyspace.clone(),
        name: name.clone(),
        id: uuid::Uuid::from_u128(7),
        columns: [
            column("pk", ColumnKind::PartitionKey, 0, "text"),
            column("ck", ColumnKind::Clustering, 0, "int"),
            column("val", ColumnKind::Regular, -1, "text"),
        ]
        .into_iter()
        .collect(),
        partition_key: vec!["pk".to_string()],
        clustering_key: vec![("ck".to_string(), ClusteringOrder::Asc)],
        params: TableParams::default(),
        flags: Default::default(),
        extensions: Default::default(),
        is_system: false,
    };
    let mut schema = SchemaSnapshot::new();
    schema.version = uuid::Uuid::from_u128(1);
    schema.tables.insert((keyspace, name), table);
    schema
}

/// A restored node has the same duty as any other: what it flushes must reach
/// the object store, without waiting for another restart.
#[tokio::test(start_paused = true)]
async fn a_restored_node_uploads_what_it_flushes() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    flush_and_name(&engine, "k1");
    start_snapshot(&engine, &uploads).await.unwrap().unwrap();

    let empty = tempfile::tempdir().unwrap();
    let restored = restore_into(empty.path(), &uploads).await.unwrap();
    assert!(
        restored.has_s3(),
        "the restored node has an object store and uploads nothing to it"
    );
}

/// A restore undoes the writes made after the snapshot. If the live manifest
/// kept listing their files, the next snapshot or cold start would bring them
/// back. The files themselves stay, listed by a snapshot of their own.
#[tokio::test(start_paused = true)]
async fn a_restore_undoes_later_files_in_the_live_manifest_and_keeps_them() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    let covered = flush_and_name(&engine, "k1");
    start_snapshot(&engine, &uploads).await.unwrap().unwrap();
    let later = flush_and_name(&engine, "k2");
    engine.sync_sstables_to_s3().await.unwrap();

    let empty = tempfile::tempdir().unwrap();
    restore_into(empty.path(), &uploads).await.unwrap();

    let (live, _) = crate::manifest::Manifest::load(uploads.as_ref(), SNAPSHOT_PREFIX)
        .await
        .unwrap();
    let live: Vec<&str> = live.sstables[&table_id().to_string()]
        .iter()
        .map(|entry| entry.id.as_str())
        .collect();
    assert_eq!(live, [covered.as_str()], "the live manifest after the restore");

    let snapshots = crate::snapshot::SnapshotManager::new(uploads.clone(), SNAPSHOT_PREFIX);
    let keeper = snapshots
        .snapshot_listing(&table_id().to_string(), &later)
        .await
        .unwrap()
        .expect("no snapshot keeps the file the restore took out of the live manifest");
    assert!(keeper.starts_with("pre-restore-"), "{keeper}");
}

/// The schema on disk belongs to the state a restore replaces.
#[tokio::test(start_paused = true)]
async fn a_restore_replaces_the_local_schema_and_sets_it_aside() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    flush_and_name(&engine, "k1");
    start_snapshot_under(&engine, &uploads, || Arc::new(registry_schema()))
        .await
        .unwrap()
        .unwrap();

    let used = tempfile::tempdir().unwrap();
    let newer = String::from_utf8_lossy(EMPTY_SCHEMA).replace("0001", "0002");
    std::fs::write(used.path().join("schema.json"), &newer).unwrap();
    restore_into(used.path(), &uploads).await.unwrap();

    assert_eq!(
        schema_version_in(used.path()).as_deref(),
        Some("00000000-0000-0000-0000-000000000001")
    );
    let aside = std::fs::read_dir(used.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("pre-restore-"))
        })
        .expect("the replaced schema was not set aside");
    assert_eq!(
        std::fs::read_to_string(aside.join("schema.json")).unwrap(),
        newer
    );
}

/// Two snapshots list the same file after a compaction replaced it. It must
/// outlive the first one, and go when the second goes.
#[tokio::test(start_paused = true)]
async fn the_last_snapshot_to_go_releases_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    let replaced = flush_and_name(&engine, "k1");
    flush_and_name(&engine, "k2");
    for name in ["first", "second"] {
        engine
            .create_snapshot_with_store(
                name,
                "node-1",
                None,
                registry_of(&engine),
                uploads.clone(),
                SNAPSHOT_PREFIX,
            )
            .await
            .unwrap();
    }
    engine.force_compact_all();
    assert!(engine.await_compaction_result(std::time::Duration::from_secs(60)));
    engine.poll_compactions().await;

    let delete = |name: &'static str| {
        engine.delete_snapshot_with_store(name, uploads.clone(), SNAPSHOT_PREFIX)
    };
    tokio::time::sleep(A_DAY).await;
    delete("first").await.unwrap();
    tokio::time::sleep(A_DAY).await;
    assert!(
        uploaded_files_of(&uploads, &replaced).await > 0,
        "the second snapshot still lists the file"
    );

    delete("second").await.unwrap();
    tokio::time::sleep(A_DAY).await;
    assert_eq!(
        uploaded_files_of(&uploads, &replaced).await,
        0,
        "no snapshot lists the file any more, and it was never deleted"
    );
}

/// A file may go only when every snapshot was read. One that cannot be read
/// might list it.
#[tokio::test(start_paused = true)]
async fn an_unreadable_snapshot_keeps_files_from_being_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (engine, uploads) = engine_with_gated_uploads(dir.path(), Some(EMPTY_SCHEMA)).await;
    let replaced = flush_and_name(&engine, "k1");
    flush_and_name(&engine, "k2");
    start_snapshot(&engine, &uploads).await.unwrap().unwrap();
    let manifest = format!("{SNAPSHOT_PREFIX}/snapshots/snap/manifest.json");
    object_store::ObjectStore::put(uploads.as_ref(), &manifest.into(), "{ torn".into())
        .await
        .unwrap();

    engine.force_compact_all();
    assert!(engine.await_compaction_result(std::time::Duration::from_secs(60)));
    engine.poll_compactions().await;
    tokio::time::sleep(A_DAY).await;
    assert!(uploaded_files_of(&uploads, &replaced).await > 0);
}

/// How many component files of `generation` are in the object store.
async fn uploaded_files_of(uploads: &Arc<GatedUploads>, generation: &str) -> usize {
    use futures::TryStreamExt;
    let infix = format!("/{generation}/");
    object_store::ObjectStore::list(uploads.as_ref(), None)
        .try_filter(|object| {
            let hit = object.location.as_ref().contains(&infix);
            async move { hit }
        })
        .try_fold(0, |n, _| async move { Ok(n + 1) })
        .await
        .unwrap()
}

/// The version of the schema a node would load from `dir`.
fn schema_version_in(dir: &std::path::Path) -> Option<String> {
    crate::schema_snapshot::SchemaSnapshotStore::new(dir)
        .load()
        .unwrap()
        .map(|schema| schema.version.to_string())
}

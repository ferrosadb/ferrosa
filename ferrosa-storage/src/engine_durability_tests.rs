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

// Publication without a read-back: what holds the commit log and compaction
// inputs until the verified upload, the object store's degraded mode, and the
// background scrub.
//
// Included into `engine::tests`, so the engine test helpers (`test_schema`,
// `make_key`, `make_row`, `table_id`, `CapturedLogs`, ...) are in scope.

/// An in-memory object store a test can take down. While it is down every
/// operation fails, as an unreachable endpoint's would.
#[derive(Debug, Default)]
struct SwitchableStore {
    inner: object_store::memory::InMemory,
    down: std::sync::atomic::AtomicBool,
}

impl SwitchableStore {
    fn set_down(&self, down: bool) {
        self.down.store(down, std::sync::atomic::Ordering::SeqCst);
    }

    /// The error every operation fails with while the store is down.
    fn down_error(&self) -> Option<object_store::Error> {
        self.down
            .load(std::sync::atomic::Ordering::SeqCst)
            .then(|| object_store::Error::Generic {
                store: "switchable",
                source: "the object store is down (test)".into(),
            })
    }
}

impl std::fmt::Display for SwitchableStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SwitchableStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for SwitchableStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        if let Some(down) = self.down_error() {
            return Err(down);
        }
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOpts,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        if let Some(down) = self.down_error() {
            return Err(down);
        }
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if let Some(down) = self.down_error() {
            return Err(down);
        }
        self.inner.get_opts(location, options).await
    }
    async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
        if let Some(down) = self.down_error() {
            return Err(down);
        }
        self.inner.delete(location).await
    }
    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>> {
        use futures::StreamExt;
        match self.down_error() {
            None => self.inner.list(prefix),
            Some(down) => futures::stream::once(async move { Err(down) }).boxed(),
        }
    }
    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        if let Some(down) = self.down_error() {
            return Err(down);
        }
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        if let Some(down) = self.down_error() {
            return Err(down);
        }
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
    ) -> object_store::Result<()> {
        if let Some(down) = self.down_error() {
            return Err(down);
        }
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// One refill request: the table and the half-open token ranges.
type RefillCall = (TableId, Vec<(i64, i64)>);

/// Records every refill the engine asks for.
#[derive(Default)]
struct RecordingRepairTrigger {
    calls: parking_lot::Mutex<Vec<RefillCall>>,
}

impl crate::self_heal::RepairTrigger for RecordingRepairTrigger {
    fn request_refill(&self, table: &TableId, ranges: &[(i64, i64)]) {
        self.calls.lock().push((table.clone(), ranges.to_vec()));
    }
}

/// An engine over `store` whose compaction never merges on its own, with
/// `test_schema` registered.
fn upload_engine(dir: &std::path::Path, store: &Arc<SwitchableStore>, prefix: &str) -> StorageEngine {
    let mut config = StorageEngineConfig::test_config(dir);
    config.compaction.min_threshold = 100_000;
    config.object_store = Some(crate::upload::ObjectStoreConfig {
        prefix: prefix.to_string(),
        ..crate::upload::ObjectStoreConfig::test_config()
    });
    let engine = StorageEngine::new_with_upload_store(
        config,
        Arc::clone(store) as Arc<dyn object_store::ObjectStore>,
        prefix.to_string(),
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    engine.register_table(test_schema()).unwrap();
    engine
}

/// An engine with no object store, with `test_schema` registered.
fn local_only_engine(dir: &std::path::Path) -> StorageEngine {
    let mut config = StorageEngineConfig::test_config(dir);
    config.compaction.min_threshold = 100_000;
    let engine = StorageEngine::new(config, None).unwrap();
    engine.register_table(test_schema()).unwrap();
    engine
}

/// Write one row under `key` and flush it into its own SSTable.
fn flush_one_row(engine: &StorageEngine, key: &str, timestamp: i64) {
    engine
        .write(
            &table_id(),
            &make_key(key),
            Arc::new(make_row(key.as_bytes(), timestamp)),
            timestamp,
        )
        .unwrap();
    engine.flush(&table_id()).unwrap();
}

/// The commit-log position recorded as released for `test_schema`'s table.
fn released_position(dir: &std::path::Path) -> Option<crate::commitlog::CommitLogPosition> {
    let checkpoint_dir = StorageEngineConfig::test_config(dir)
        .commit_log
        .checkpoint_dir;
    crate::commitlog::checkpoint::CommitLogCheckpoint::load(&checkpoint_dir)
        .unwrap()
        .get(&table_id())
        .copied()
}

/// Flip one bit in the middle of `gen`'s `Data.db`, after it was written.
fn flip_stored_byte(location: &crate::store::SstableLocation) {
    use std::os::unix::fs::FileExt;
    let path = location.dir.join(format!("{}-Data.db", location.gen));
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let at = file.metadata().unwrap().len() / 2;
    let mut byte = [0_u8];
    file.read_exact_at(&mut byte, at).unwrap();
    byte[0] ^= 0x10;
    file.write_all_at(&byte, at).unwrap();
    file.sync_all().unwrap();
}

async fn manifest_lists(store: &SwitchableStore, prefix: &str, gen: &str) -> bool {
    let (manifest, _) = crate::manifest::Manifest::load(&store.inner, prefix)
        .await
        .unwrap();
    manifest
        .sstables
        .get(&table_id().to_string())
        .is_some_and(|entries| entries.iter().any(|entry| entry.id == gen))
}

/// Positive control for every "held" assertion below: with no object store
/// the flush itself releases the commit log, as it always has.
#[test]
fn without_an_object_store_a_flush_releases_the_commit_log_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let engine = local_only_engine(dir.path());
    assert_eq!(released_position(dir.path()), None, "nothing flushed yet");

    flush_one_row(&engine, "a", 1000);

    assert!(!engine.has_object_store());
    assert!(released_position(dir.path()).is_some());
    assert_eq!(engine.upload_pending_flushes(), 0);
    engine.shutdown().unwrap();
}

/// With a healthy object store the commit log is released by the sync pass
/// that uploaded (and so verified) the flushed SSTable, not by the flush.
#[tokio::test(flavor = "multi_thread")]
async fn with_an_object_store_the_commit_log_is_held_until_the_verified_upload() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SwitchableStore::default());
    let engine = upload_engine(dir.path(), &store, "held-until-upload");
    let verified_before = crate::metrics::upload_verified_sstables_total();

    flush_one_row(&engine, "a", 1000);
    let gen = engine.table_live_sstables(&table_id())[0].gen.clone();

    assert!(engine.has_object_store());
    assert_eq!(
        released_position(dir.path()),
        None,
        "a clean flush must not release its commit log before the upload"
    );
    assert_eq!(engine.upload_pending_flushes(), 1);
    assert!(!manifest_lists(&store, "held-until-upload", &gen).await);

    assert_eq!(engine.sync_sstables_to_s3().await.unwrap(), 1);

    assert!(manifest_lists(&store, "held-until-upload", &gen).await);
    assert!(
        released_position(dir.path()).is_some(),
        "the verified upload releases the commit log"
    );
    assert_eq!(engine.upload_pending_flushes(), 0);
    assert!(crate::metrics::upload_verified_sstables_total() > verified_before);
    assert!(!engine.object_store_degraded());
    assert_eq!(engine.durability_gauges(), DurabilityGauges::default());
    engine.shutdown().unwrap();
}

/// "Down" is three consecutive failed sync passes (the default). Two are not
/// enough. Once down the node behaves like one with no object store: what
/// was held is released, a new flush releases at once, and the scrub runs.
/// When the store returns the uploads drain and the node leaves the mode.
#[tokio::test(flavor = "multi_thread")]
async fn an_object_store_outage_degrades_the_node_and_recovery_drains_the_uploads() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SwitchableStore::default());
    let engine = upload_engine(dir.path(), &store, "outage");
    let scrub = crate::scrub::ScrubConfig::default();
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .finish();
    let _capture = tracing::subscriber::set_default(subscriber);

    store.set_down(true);
    flush_one_row(&engine, "a", 1000);
    assert_eq!(released_position(dir.path()), None);
    assert!(!scrub.runs(engine.has_object_store(), engine.object_store_degraded()));

    for pass in 1..=2 {
        engine
            .sync_sstables_to_s3()
            .await
            .expect_err("a sync against a down store fails");
        assert!(
            !engine.object_store_degraded(),
            "{pass} failed passes are not yet down"
        );
    }
    assert_eq!(released_position(dir.path()), None, "still held");

    engine.sync_sstables_to_s3().await.expect_err("third failure");
    assert!(engine.object_store_degraded());
    assert_eq!(engine.durability_gauges().degraded, 1);
    let after_outage = released_position(dir.path()).expect("degraded mode releases the commit log");
    assert!(
        scrub.runs(engine.has_object_store(), engine.object_store_degraded()),
        "a degraded node scrubs like a node with no object store"
    );
    let report = engine.scrub_pass(
        u64::MAX / 2,
        &crate::scrub::SystemScrubClock::default(),
        &AtomicBool::new(false),
    );
    assert_eq!((report.sstables_verified, report.mismatches), (1, 0));

    // A flush while degraded releases at once.
    flush_one_row(&engine, "b", 2000);
    let while_degraded = released_position(dir.path()).unwrap();
    assert!(while_degraded > after_outage);
    // More failed passes report no second edge.
    engine.sync_sstables_to_s3().await.expect_err("still down");

    store.set_down(false);
    assert_eq!(
        engine.sync_sstables_to_s3().await.unwrap(),
        2,
        "both SSTables flushed during the outage are uploaded"
    );
    assert!(!engine.object_store_degraded());
    assert_eq!(engine.durability_gauges(), DurabilityGauges::default());
    assert!(!scrub.runs(engine.has_object_store(), engine.object_store_degraded()));

    let text = logs.text();
    assert_eq!(text.matches("object store DEGRADED").count(), 1, "{text}");
    assert_eq!(text.matches("object store RECOVERED").count(), 1, "{text}");
    assert!(text.contains("3 consecutive sync passes"), "{text}");
    engine.shutdown().unwrap();
}

/// The store answers, but an SSTable has waited for its upload longer than
/// the retention cap: the node degrades on the cap alone.
#[tokio::test(flavor = "multi_thread")]
async fn uploads_behind_the_retention_cap_degrade_the_node() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SwitchableStore::default());
    let engine = upload_engine(dir.path(), &store, "cap");
    engine.set_retention_config(crate::upload_release::RetentionConfig {
        cap: std::time::Duration::from_secs(3600),
        down_after_failures: 3,
    });

    // The ledger's clock is the real one plus what the test adds, so the
    // steps leave ten minutes of slack either side of the cap for however
    // long the flushes take on a busy host.
    flush_one_row(&engine, "a", 1000);
    engine.advance_release_clock(std::time::Duration::from_secs(3000));
    flush_one_row(&engine, "b", 2000);
    assert!(!engine.object_store_degraded(), "50 min is inside the cap");
    assert_eq!(released_position(dir.path()), None);

    engine.advance_release_clock(std::time::Duration::from_secs(1200));
    flush_one_row(&engine, "c", 3000);

    assert!(engine.object_store_degraded(), "the oldest flush is 70 min old");
    assert!(released_position(dir.path()).is_some());
    let gauges = engine.durability_gauges();
    assert_eq!((gauges.degraded, gauges.pending_flushes), (1, 3));
    assert!(gauges.oldest_pending_secs >= 4200);

    assert_eq!(engine.sync_sstables_to_s3().await.unwrap(), 3);
    assert!(!engine.object_store_degraded(), "caught up");
    assert_eq!(engine.durability_gauges(), DurabilityGauges::default());
    engine.shutdown().unwrap();
}

/// A byte that changes on disk after the writer finished is caught by the
/// upload's read. The SSTable is quarantined and not uploaded, its commit log
/// is kept, and the repair trigger is asked for exactly its token range.
/// The store did nothing wrong, so this never counts towards "down".
#[tokio::test(flavor = "multi_thread")]
async fn a_byte_flipped_after_the_write_is_caught_by_the_upload_and_the_commit_log_kept() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SwitchableStore::default());
    let engine = upload_engine(dir.path(), &store, "flipped");
    let trigger = Arc::new(RecordingRepairTrigger::default());
    engine.set_repair_trigger(trigger.clone());

    flush_one_row(&engine, "a", 1000);
    let sstable = engine.table_live_sstables(&table_id())[0].clone();
    flip_stored_byte(&sstable);

    for _ in 0..4 {
        assert_eq!(engine.sync_sstables_to_s3().await.unwrap(), 0);
    }

    assert!(!manifest_lists(&store, "flipped", &sstable.gen).await);
    assert_eq!(
        engine.table_quarantined_sstable_gens(&table_id()),
        vec![sstable.gen.clone()]
    );
    assert_eq!(
        released_position(dir.path()),
        None,
        "the commit log can rebuild the corrupt SSTable: it is kept"
    );
    assert_eq!(
        *trigger.calls.lock(),
        vec![(
            table_id(),
            vec![(sstable.min_token, sstable.max_token.saturating_add(1))]
        )],
        "one request, for the SSTable's own range"
    );
    assert!(!engine.object_store_degraded());
    assert_eq!(engine.durability_gauges().held_for_corruption, 1);
    engine.shutdown().unwrap();
}

/// The scrub finds a byte flipped in a cold SSTable, quarantines that
/// generation only, and asks for a repair of exactly its range.
#[test]
fn the_scrub_finds_a_flipped_byte_quarantines_it_and_requests_its_range() {
    let dir = tempfile::tempdir().unwrap();
    let engine = local_only_engine(dir.path());
    let trigger = Arc::new(RecordingRepairTrigger::default());
    engine.set_repair_trigger(trigger.clone());
    flush_one_row(&engine, "a", 1000);
    flush_one_row(&engine, "b", 2000);
    let sstables = engine.table_live_sstables(&table_id());
    assert_eq!(sstables.len(), 2);
    let (bad, good) = (&sstables[0], &sstables[1]);
    let clock = crate::scrub::SystemScrubClock::default();
    let stop = AtomicBool::new(false);

    // Positive control: before the flip both verify.
    let clean = engine.scrub_pass(u64::MAX / 2, &clock, &stop);
    assert_eq!((clean.sstables_verified, clean.mismatches), (2, 0));
    assert!(clean.complete && clean.bytes > 0);

    flip_stored_byte(bad);
    let report = engine.scrub_pass(u64::MAX / 2, &clock, &stop);

    assert_eq!((report.sstables_verified, report.mismatches), (1, 1));
    assert_eq!(
        engine.table_quarantined_sstable_gens(&table_id()),
        vec![bad.gen.clone()]
    );
    assert_eq!(
        *trigger.calls.lock(),
        vec![(
            table_id(),
            vec![(bad.min_token, bad.max_token.saturating_add(1))]
        )]
    );

    // The next pass skips the quarantined generation: no second request.
    let again = engine.scrub_pass(u64::MAX / 2, &clock, &stop);
    assert_eq!((again.sstables_verified, again.mismatches), (1, 0));
    assert_eq!(trigger.calls.lock().len(), 1);
    assert!(std::path::Path::new(&good.dir).exists());
    engine.shutdown().unwrap();
}

/// With no trigger registered the quarantine still happens, and the missing
/// route is said loudly and counted.
#[test]
fn a_checksum_failure_with_no_repair_trigger_still_quarantines_and_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let engine = local_only_engine(dir.path());
    flush_one_row(&engine, "a", 1000);
    let sstable = engine.table_live_sstables(&table_id())[0].clone();
    flip_stored_byte(&sstable);
    let unrouted_before = crate::scrub::scrub_metrics().repairs_unrouted_total;
    let logs = CapturedLogs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(logs.clone())
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .finish();

    let report = tracing::subscriber::with_default(subscriber, || {
        engine.scrub_pass(
            u64::MAX / 2,
            &crate::scrub::SystemScrubClock::default(),
            &AtomicBool::new(false),
        )
    });

    assert_eq!(report.mismatches, 1);
    assert_eq!(
        engine.table_quarantined_sstable_gens(&table_id()),
        vec![sstable.gen]
    );
    assert!(crate::scrub::scrub_metrics().repairs_unrouted_total > unrouted_before);
    let text = logs.text();
    assert!(text.contains("NO REPAIR TRIGGER REGISTERED"), "{text}");
    engine.shutdown().unwrap();
}

/// A compaction's inputs stay on disk until the output's upload has verified
/// it, and are not themselves uploaded meanwhile. The sync pass that uploads
/// the output retires them.
#[tokio::test(flavor = "multi_thread")]
async fn compaction_inputs_are_kept_until_the_output_is_uploaded_and_verified() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SwitchableStore::default());
    let engine = upload_engine(dir.path(), &store, "inputs-held");
    flush_one_row(&engine, "a", 1000);
    flush_one_row(&engine, "b", 2000);
    // Neither input is uploaded yet: both flushes hold their commit log.
    let inputs = engine.table_live_sstables(&table_id());
    let input_data = |input: &crate::store::SstableLocation| {
        input.dir.join(format!("{}-Data.db", input.gen))
    };
    assert!(inputs.iter().all(|input| input_data(input).exists()));

    // The output's upload fails: the store is down while compaction finalizes.
    store.set_down(true);
    engine.force_compact_all();
    engine
        .drive_compactions_until_idle(&table_id(), std::time::Duration::from_secs(120))
        .await;
    let output = engine.table_live_sstables(&table_id());
    assert_eq!(output.len(), 1, "the swap happened");
    assert!(!inputs.iter().any(|input| input.gen == output[0].gen));

    assert_eq!(engine.held_compaction_input_sets(), 1);
    assert!(
        inputs.iter().all(|input| input_data(input).exists()),
        "inputs must stay until the output is uploaded and verified"
    );
    assert_eq!(released_position(dir.path()), None);

    store.set_down(false);
    assert_eq!(
        engine.sync_sstables_to_s3().await.unwrap(),
        1,
        "only the output is uploaded, never a held input"
    );

    assert!(manifest_lists(&store, "inputs-held", &output[0].gen).await);
    for input in &inputs {
        assert!(!manifest_lists(&store, "inputs-held", &input.gen).await);
    }
    assert!(
        released_position(dir.path()).is_some(),
        "the flushes that waited on the inputs are released by the output's upload"
    );
    assert_eq!(engine.held_compaction_input_sets(), 0);
    assert!(
        inputs.iter().all(|input| !input_data(input).exists()),
        "the verified upload releases the inputs"
    );
    assert!(!engine.object_store_degraded());
    engine.shutdown().unwrap();
}

/// Positive control for the test above: a degraded node, like one with no
/// object store, retires compaction inputs at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_degraded_node_retires_compaction_inputs_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SwitchableStore::default());
    let engine = upload_engine(dir.path(), &store, "inputs-degraded");
    flush_one_row(&engine, "a", 1000);
    flush_one_row(&engine, "b", 2000);
    let inputs = engine.table_live_sstables(&table_id());
    store.set_down(true);
    for _ in 0..3 {
        engine.sync_sstables_to_s3().await.expect_err("down");
    }
    assert!(engine.object_store_degraded());

    engine.force_compact_all();
    engine
        .drive_compactions_until_idle(&table_id(), std::time::Duration::from_secs(120))
        .await;

    assert_eq!(engine.table_live_sstables(&table_id()).len(), 1);
    assert_eq!(engine.held_compaction_input_sets(), 0);
    assert!(inputs
        .iter()
        .all(|input| !input.dir.join(format!("{}-Data.db", input.gen)).exists()));
    engine.shutdown().unwrap();
}

/// The gauge series the metrics endpoint serves.
#[test]
fn the_degraded_gauge_is_rendered() {
    let text = render_durability_gauges(&DurabilityGauges {
        degraded: 1,
        pending_flushes: 4,
        oldest_pending_secs: 1900,
        held_for_corruption: 2,
        held_compaction_inputs: 3,
    });
    for line in [
        "ferrosa_storage_object_store_degraded 1",
        "ferrosa_storage_upload_pending_flushes 4",
        "ferrosa_storage_upload_oldest_pending_seconds 1900",
        "ferrosa_storage_commit_log_held_for_corrupt_sstable 2",
        "ferrosa_storage_compaction_inputs_held_for_upload 3",
    ] {
        assert!(text.lines().any(|l| l == line), "missing {line:?} in:\n{text}");
    }
}

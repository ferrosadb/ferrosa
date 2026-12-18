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

// ST-114 recovery: `evicted_reconcile` moves aside the markers an old evictor
// wrote for generations compaction retired, and nothing else.
//
// Included into `engine::tests`, so `table_id`, `manifest_entry`,
// `STORE_PREFIX` and `store_holding` are in scope.

/// A table directory with a real evictor marker for `orphan` (no local
/// components) and local components for every generation in `listed`, plus a
/// store holding the manifest and the listed generations' objects.
async fn orphan_fixture(
    orphan: &str,
    listed: &[&str],
) -> (
    tempfile::TempDir,
    std::path::PathBuf,
    Arc<dyn object_store::ObjectStore>,
) {
    let dir = tempfile::tempdir().unwrap();
    let table_id = table_id().to_string();
    let table_dir = dir.path().join("sstables").join(&table_id);
    std::fs::create_dir_all(&table_dir).unwrap();
    let record = crate::eviction_marker::EvictionRecord::bare(
        crate::eviction_marker::Trigger::FreeSpace,
        crate::eviction_marker::SOURCE_EVICTOR,
    );
    crate::eviction_marker::write_marker(&table_dir, orphan, &record).unwrap();
    let mut manifest = crate::manifest::Manifest::new();
    for gen in listed {
        std::fs::write(table_dir.join(format!("{gen}-Data.db")), vec![1u8; 16]).unwrap();
        manifest.add_sstable(&table_id, manifest_entry(gen, 16));
    }
    let store = store_holding(dir.path(), &manifest).await;
    manifest
        .save_unconditional(&store, STORE_PREFIX)
        .await
        .unwrap();
    (dir, table_dir, Arc::new(store))
}

async fn startup_registration(
    dir: &std::path::Path,
    store: &Arc<dyn object_store::ObjectStore>,
) -> ferrosa_common::Result<usize> {
    StorageEngine::register_evicted_sstables_remote_in(
        dir,
        Some((Arc::clone(store), STORE_PREFIX.to_string())),
    )
    .await
}

/// Production 2026-11-28 (node2, ferrosa 0.36.1): six markers for
/// generations compaction had retired; the node refused to start. RED as
/// written against the stub: the plan finds nothing, so startup still refuses
/// on the VALUE assertion, not on a missing symbol.
#[tokio::test]
async fn startup_proceeds_after_reconciling_a_marker_compaction_retired() {
    let (dir, table_dir, store) = orphan_fixture("1", &["5"]).await;
    let refused = startup_registration(dir.path(), &store).await;
    assert!(
        refused.is_err(),
        "precondition: the orphan marker makes startup refuse"
    );

    let plan = crate::evicted_reconcile::plan(dir.path(), store.as_ref(), STORE_PREFIX)
        .await
        .unwrap();
    assert_eq!(
        plan.findings,
        vec![crate::evicted_reconcile::MarkerFinding {
            table: table_id().to_string(),
            generation: "1".to_string(),
            verdict: crate::evicted_reconcile::Verdict::Retired {
                superseded_by: "5".to_string()
            },
        }]
    );
    assert_eq!(crate::evicted_reconcile::apply(dir.path(), &plan).unwrap(), 1);

    assert!(!crate::eviction_marker::marker_path(&table_dir, "1").exists());
    let kept = crate::evicted_reconcile::moved_marker_path(&table_dir, "1");
    assert!(
        matches!(
            crate::eviction_marker::read_marker(&kept),
            crate::eviction_marker::MarkerState::Recorded(_)
        ),
        "the marker is moved intact, never deleted"
    );
    let audit = std::fs::read_to_string(dir.path().join("eviction-audit/reconcile.jsonl"))
        .expect("each move is audited");
    assert!(audit.contains("\"generation\":\"1\""), "{audit}");
    assert!(audit.contains("\"superseded_by\":\"5\""), "{audit}");

    assert_eq!(startup_registration(dir.path(), &store).await.unwrap(), 0);
}

/// Objects remain for an unlisted generation: the manifest lost a live
/// generation. Moving its marker aside would drop rows, so nothing moves.
#[tokio::test]
async fn an_unlisted_generation_with_objects_blocks_and_nothing_moves() {
    use object_store::ObjectStore as _;
    let (dir, table_dir, store) = orphan_fixture("1", &["5"]).await;
    let key = crate::upload::manager::sstable_object_key(
        STORE_PREFIX,
        &crate::upload::manager::hex_prefix_for("1"),
        table_id().to_string().as_str(),
        "1",
        "Data.db",
    );
    store.put(&key, vec![1u8; 16].into()).await.unwrap();

    let plan = crate::evicted_reconcile::plan(dir.path(), store.as_ref(), STORE_PREFIX)
        .await
        .unwrap();
    assert_eq!(
        plan.findings[0].verdict,
        crate::evicted_reconcile::Verdict::UnlistedButStored { objects: 1 }
    );
    let err = crate::evicted_reconcile::apply(dir.path(), &plan).unwrap_err();
    assert!(err.to_string().contains("1 marker"), "{err}");
    assert!(crate::eviction_marker::marker_path(&table_dir, "1").exists());
}

/// No newer generation could have absorbed the rows: possible loss. Blocks.
#[tokio::test]
async fn an_unlisted_generation_with_no_newer_generation_is_lost_and_blocks() {
    let (dir, table_dir, store) = orphan_fixture("7", &["5"]).await;
    let plan = crate::evicted_reconcile::plan(dir.path(), store.as_ref(), STORE_PREFIX)
        .await
        .unwrap();
    assert_eq!(
        plan.findings[0].verdict,
        crate::evicted_reconcile::Verdict::Lost
    );
    assert!(crate::evicted_reconcile::apply(dir.path(), &plan).is_err());
    assert!(crate::eviction_marker::marker_path(&table_dir, "7").exists());
}

/// Listed and local markers are startup's business; the reconcile leaves them.
#[tokio::test]
async fn listed_and_local_markers_are_left_in_place() {
    let (dir, table_dir, store) = orphan_fixture("5", &["5"]).await;
    // Generation 5 is evicted for real: uploaded and listed, not local.
    std::fs::remove_file(table_dir.join("5-Data.db")).unwrap();
    let record = crate::eviction_marker::EvictionRecord::bare(
        crate::eviction_marker::Trigger::FreeSpace,
        crate::eviction_marker::SOURCE_EVICTOR,
    );
    std::fs::write(table_dir.join("9-Data.db"), b"x").unwrap();
    crate::eviction_marker::write_marker(&table_dir, "9", &record).unwrap();

    let plan = crate::evicted_reconcile::plan(dir.path(), store.as_ref(), STORE_PREFIX)
        .await
        .unwrap();
    let verdicts: Vec<_> = plan
        .findings
        .iter()
        .map(|f| (f.generation.as_str(), f.verdict.clone()))
        .collect();
    assert_eq!(
        verdicts,
        vec![
            ("5", crate::evicted_reconcile::Verdict::Listed),
            ("9", crate::evicted_reconcile::Verdict::Local),
        ]
    );
    assert_eq!(crate::evicted_reconcile::apply(dir.path(), &plan).unwrap(), 0);
    assert!(crate::eviction_marker::marker_path(&table_dir, "5").exists());
    assert!(crate::eviction_marker::marker_path(&table_dir, "9").exists());
}

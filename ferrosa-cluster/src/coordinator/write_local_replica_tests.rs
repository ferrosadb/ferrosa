// Included into `write.rs`'s `mod tests`: the coordinator's own replica write
// runs inline when it cannot wait on the disk and on a blocking thread
// otherwise, with the same acknowledgment, error and admission behaviour.

use ferrosa_storage::SyncStrategyConfig;

fn periodic_sync() -> SyncStrategyConfig {
    SyncStrategyConfig::Periodic {
        sync_interval: std::time::Duration::from_millis(10),
    }
}

/// Both hand-off decisions: periodic sync writes inline, batch sync fsyncs per
/// write and must go to a blocking thread.
fn both_sync_strategies() -> [(&'static str, SyncStrategyConfig); 2] {
    [
        ("periodic", periodic_sync()),
        ("batch", SyncStrategyConfig::Batch),
    ]
}

fn test_storage_with_sync(dir: &std::path::Path, sync: SyncStrategyConfig) -> Arc<StorageEngine> {
    let mut config = StorageEngineConfig::test_config(dir);
    config.commit_log.sync_strategy = sync;
    // Roomy segments: these tests are not about commit-log rotation.
    config.commit_log.segment_size = 1024 * 1024;
    Arc::new(StorageEngine::new(config, None).unwrap())
}

fn test_table() -> TableId {
    TableId::new("test_ks", "test_tbl")
}

async fn settle(outcome: LocalReplicaWrite) -> ReplicaResult {
    match outcome {
        LocalReplicaWrite::Done(result) => result,
        LocalReplicaWrite::HandedOff(join) => join.await.expect("local write task"),
    }
}

/// A three-node ring, RF=3, whose two remote replicas refuse connections.
async fn coordinator_with_dead_remotes(
    dir: &std::path::Path,
    storage: Arc<StorageEngine>,
    cl: ConsistencyLevel,
) -> ClusterCoordinator {
    let local_node_id = 1u64;
    let pm = short_timeout_peer_manager();
    let mut ring = TokenRing::new();
    ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
    ring.assign_tokens(local_node_id, &[50]);
    for (node_id, addr, token) in [(2u64, "127.0.0.1:9", 100), (3u64, "127.0.0.1:10", 200)] {
        let node = make_node(addr);
        pm.add_peer_entry((node.host_id, addr.parse().unwrap()))
            .await;
        ring.add_node(node_id, node);
        ring.assign_tokens(node_id, &[token]);
    }
    make_coordinator(ring, pm, local_node_id, storage, 3, cl)
        .with_hint_store(make_hint_store(dir))
}

fn single_node_coordinator(storage: Arc<StorageEngine>) -> ClusterCoordinator {
    let local_node_id = 1u64;
    let mut ring = TokenRing::new();
    ring.add_node(local_node_id, make_node("10.0.0.1:7000"));
    ring.assign_tokens(local_node_id, &[0, 100, 200]);
    make_coordinator(
        ring,
        noop_peer_manager(),
        local_node_id,
        storage,
        1,
        ConsistencyLevel::One,
    )
}

#[tokio::test]
async fn local_replica_write_runs_inline_under_periodic_sync() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage_with_sync(dir.path(), periodic_sync());
    register_test_table(&storage);
    let key = test_key();

    let outcome = write_local_replica(
        &storage,
        &test_table(),
        &key,
        Arc::new(test_row()),
        1000,
        "test",
    );

    match outcome {
        LocalReplicaWrite::Done(ReplicaResult::Ack { host_id: None }) => {}
        LocalReplicaWrite::Done(_) => panic!("the inline local write must be acknowledged"),
        LocalReplicaWrite::HandedOff(_) => {
            panic!("a periodic-sync local write must not be handed to a blocking thread")
        }
    }
    // Nothing was awaited: the row is in storage when the call returns.
    assert!(storage.read(&test_table(), &key).unwrap().is_some());
}

/// Batch sync fsyncs inside `storage.write`. That must never run on the
/// runtime worker, so the write is handed off and only its handle returns.
#[tokio::test]
async fn local_replica_write_goes_to_a_blocking_thread_under_batch_sync() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage_with_sync(dir.path(), SyncStrategyConfig::Batch);
    register_test_table(&storage);
    let key = test_key();

    let outcome = write_local_replica(
        &storage,
        &test_table(),
        &key,
        Arc::new(test_row()),
        1000,
        "test",
    );

    let LocalReplicaWrite::HandedOff(join) = outcome else {
        panic!("a batch-sync local write waits for fsync and must not run inline");
    };
    assert!(matches!(
        join.await.expect("local write task"),
        ReplicaResult::Ack { host_id: None }
    ));
    assert!(storage.read(&test_table(), &key).unwrap().is_some());
}

#[tokio::test]
async fn failed_local_write_is_a_failed_replica_on_both_paths() {
    for (name, sync) in both_sync_strategies() {
        let dir = tempfile::tempdir().unwrap();
        // The table is never registered, so the storage write fails.
        let storage = test_storage_with_sync(dir.path(), sync);
        let key = test_key();

        let outcome = write_local_replica(
            &storage,
            &test_table(),
            &key,
            Arc::new(test_row()),
            1000,
            "test",
        );
        assert!(
            matches!(
                settle(outcome).await,
                ReplicaResult::Failure { host_id: None }
            ),
            "{name}: a failed local write must be a failed replica"
        );

        let result = single_node_coordinator(storage)
            .coordinate_write(&test_table(), &key, Arc::new(test_row()), 1000)
            .await;
        assert!(
            matches!(
                result,
                Err(ClusterError::WriteTimeout {
                    received: 0,
                    required: 1,
                    ..
                })
            ),
            "{name}: a failed local write must fail the client write, got {result:?}"
        );
    }
}

#[tokio::test]
async fn one_is_acknowledged_by_the_local_write_alone_on_both_paths() {
    for (name, sync) in both_sync_strategies() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage_with_sync(dir.path(), sync);
        register_test_table(&storage);
        let key = test_key();
        let coordinator =
            coordinator_with_dead_remotes(dir.path(), storage.clone(), ConsistencyLevel::One).await;

        coordinator
            .coordinate_write(&test_table(), &key, Arc::new(test_row()), 1000)
            .await
            .unwrap_or_else(|e| panic!("{name}: ONE needs only the local replica, got {e:?}"));

        assert!(
            storage.read(&test_table(), &key).unwrap().is_some(),
            "{name}: an acknowledged write must be in local storage"
        );
    }
}

#[tokio::test]
async fn quorum_is_not_acknowledged_by_the_local_write_alone_on_both_paths() {
    for (name, sync) in both_sync_strategies() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage_with_sync(dir.path(), sync);
        register_test_table(&storage);
        let coordinator =
            coordinator_with_dead_remotes(dir.path(), storage, ConsistencyLevel::Quorum).await;

        let result = coordinator
            .coordinate_write(&test_table(), &test_key(), Arc::new(test_row()), 1000)
            .await;

        assert!(
            matches!(
                result,
                Err(ClusterError::WriteTimeout {
                    received: 1,
                    required: 2,
                    ..
                })
            ),
            "{name}: the local ack counts once and is not a quorum, got {result:?}"
        );
    }
}

/// The blocking pool no longer bounds an inline local write; the coordinator
/// write semaphore does. A write without a permit must not reach storage.
#[tokio::test]
async fn write_semaphore_gates_the_inline_local_write() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage_with_sync(dir.path(), periodic_sync());
    register_test_table(&storage);
    let key = test_key();

    let mut coordinator = single_node_coordinator(storage.clone());
    coordinator.write_semaphore = Arc::new(tokio::sync::Semaphore::new(1));
    let coordinator = Arc::new(coordinator);
    let held = coordinator
        .write_semaphore
        .clone()
        .acquire_owned()
        .await
        .unwrap();

    let writer = {
        let coordinator = Arc::clone(&coordinator);
        let key = key.clone();
        tokio::spawn(async move {
            coordinator
                .coordinate_write(&test_table(), &key, Arc::new(test_row()), 1000)
                .await
        })
    };
    // Let the writer run as far as it can without a permit.
    for _ in 0..64 {
        tokio::task::yield_now().await;
    }
    assert!(!writer.is_finished(), "the write must wait for a permit");
    assert!(
        storage.read(&test_table(), &key).unwrap().is_none(),
        "a write without a permit must not reach storage"
    );

    drop(held);
    writer.await.unwrap().unwrap();
    assert!(storage.read(&test_table(), &key).unwrap().is_some());
}

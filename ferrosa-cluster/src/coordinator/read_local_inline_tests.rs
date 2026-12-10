// Included into `read.rs`'s `mod tests`: the coordinator's own replica read
// runs inline when every block it needs is in memory, and on a blocking thread
// otherwise, with the same result either way.

use ferrosa_common::read_scope::inline_reads_enabled_from;

fn inline_test_table() -> TableId {
    TableId::new("test_ks", "test_tbl")
}

fn current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// Poll the local read once. `Some` means it finished without reaching an
/// await, so nothing was handed to another thread.
fn poll_local_read_once(
    storage: &Arc<StorageEngine>,
    key: &DecoratedKey,
) -> Option<ferrosa_common::Result<Option<Partition>>> {
    current_thread_runtime().block_on(async {
        futures::FutureExt::now_or_never(read_local_partition(
            storage,
            inline_test_table(),
            key.clone(),
            0,
            None,
            None,
        ))
    })
}

#[test]
fn resident_local_read_completes_without_a_hand_off() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    register_test_table(&storage);
    let key = test_key();
    storage
        .write(&inline_test_table(), &key, Arc::new(test_row(1000)), 1000)
        .unwrap();

    let partition = poll_local_read_once(&storage, &key)
        .expect("a read served from the memtable must finish on its first poll")
        .unwrap()
        .expect("the written row");

    assert_eq!(partition.rows.len(), 1);
}

/// Counters are process-wide and other tests read concurrently, so these
/// tests assert that a counter moved, not its exact value.
fn handoffs(reason: ferrosa_common::read_scope::ReadRefusal) -> u64 {
    super::super::metrics::local_read_handoffs_total(reason)
}

#[test]
fn resident_sstable_read_completes_without_a_hand_off_and_is_counted() {
    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    register_test_table(&storage);
    let key = test_key();
    storage
        .write(&inline_test_table(), &key, Arc::new(test_row(1000)), 1000)
        .unwrap();
    storage.flush(&inline_test_table()).unwrap();
    // One blocking read loads the chunk; the reader was pooled by the flush.
    let expected = storage.read(&inline_test_table(), &key).unwrap();
    assert!(expected.is_some());
    let inline_before = super::super::metrics::local_reads_inline_total();

    let partition = poll_local_read_once(&storage, &key)
        .expect("a read of a pooled reader and a cached chunk must finish on its first poll")
        .unwrap();

    assert_eq!(format!("{partition:?}"), format!("{expected:?}"));
    assert!(super::super::metrics::local_reads_inline_total() > inline_before);
}

/// Negative control: the chunk was never read, so the read must leave the
/// runtime worker, be counted with its reason, and return the same row.
#[test]
fn non_resident_local_read_is_handed_off_with_its_reason() {
    use ferrosa_common::read_scope::ReadRefusal;

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    register_test_table(&storage);
    let key = test_key();
    storage
        .write(&inline_test_table(), &key, Arc::new(test_row(1000)), 1000)
        .unwrap();
    storage.flush(&inline_test_table()).unwrap();
    let before = handoffs(ReadRefusal::ChunkNotResident);

    assert!(
        poll_local_read_once(&storage, &key).is_none(),
        "a read that needs the disk must not finish on the runtime worker's first poll"
    );
    assert!(handoffs(ReadRefusal::ChunkNotResident) > before);

    let partition = current_thread_runtime()
        .block_on(read_local_partition(
            &storage,
            inline_test_table(),
            key.clone(),
            0,
            None,
            None,
        ))
        .unwrap()
        .expect("the flushed row");
    assert_eq!(partition.rows.len(), 1);
    assert!(
        storage
            .table_quarantined_sstable_gens(&inline_test_table())
            .is_empty(),
        "a refused inline read must not quarantine the SSTable"
    );
    assert_eq!(storage.sstable_read_errors(&inline_test_table()), 0);
}

#[test]
fn disabled_inline_reads_always_hand_off_and_say_so() {
    use ferrosa_common::read_scope::ReadRefusal;

    assert_eq!(inline_reads_enabled_from(None), Ok(true));
    assert_eq!(inline_reads_enabled_from(Some("1")), Ok(true));
    assert_eq!(inline_reads_enabled_from(Some("")), Ok(true));
    for off in ["0", "false", "OFF", " off "] {
        assert_eq!(inline_reads_enabled_from(Some(off)), Ok(false), "{off:?}");
    }
    assert!(inline_reads_enabled_from(Some("flase")).is_err());

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    register_test_table(&storage);
    let key = test_key();
    storage
        .write(&inline_test_table(), &key, Arc::new(test_row(1000)), 1000)
        .unwrap();
    let before = handoffs(ReadRefusal::Disabled);

    let partition = current_thread_runtime().block_on(async {
        let read =
            read_local_partition_with(false, &storage, inline_test_table(), key.clone(), 0, None, None);
        tokio::pin!(read);
        assert!(
            futures::poll!(read.as_mut()).is_pending(),
            "with inline reads off even a memtable read goes to the blocking pool"
        );
        read.await
    });

    assert_eq!(partition.unwrap().expect("the written row").rows.len(), 1);
    assert!(handoffs(ReadRefusal::Disabled) > before);
}

#[test]
fn local_read_metrics_list_every_hand_off_reason() {
    let text = super::super::metrics::render_prometheus();
    assert!(text.contains("ferrosa_coordinator_local_read_inline_total "));
    for reason in ferrosa_common::read_scope::ReadRefusal::ALL {
        let line = format!(
            "ferrosa_coordinator_local_read_handoffs_total{{reason=\"{}\"}} ",
            reason.name()
        );
        assert!(text.contains(&line), "missing {line}");
    }
    assert!(text.contains("ferrosa_read_scope_violations_total "));
}

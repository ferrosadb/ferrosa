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
    register_cold_test_table(&storage);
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
            read_local_partition_with(
                None,
                &storage,
                inline_test_table(),
                key.clone(),
                0,
                None,
                None,
            );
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

/// A storage engine whose one flushed `Data.db` is gone from disk and is served
/// by a range hook that blocks until `release` fires: every read of `key` that
/// needs the data file is stalled on "the device". Returns the count of reads
/// that reached the hook.
fn storage_with_stalled_data_file(
    dir: &std::path::Path,
    key: &DecoratedKey,
    release: Arc<std::sync::atomic::AtomicBool>,
) -> (Arc<StorageEngine>, Arc<std::sync::atomic::AtomicUsize>) {
    let storage = test_storage(dir);
    register_cold_test_table(&storage);
    storage
        .write(&inline_test_table(), key, Arc::new(test_row(1000)), 1000)
        .unwrap();
    storage.flush(&inline_test_table()).unwrap();
    let table_dir = dir.join("sstables").join(inline_test_table().to_string());
    let mut evicted = std::collections::HashMap::new();
    for entry in std::fs::read_dir(&table_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.to_string_lossy().ends_with("-Data.db") {
            evicted.insert(path.clone(), std::fs::read(&path).unwrap());
            std::fs::remove_file(&path).unwrap();
            ferrosa_sstable::io::evict_global_fd_for_test(&path);
        }
    }
    assert!(!evicted.is_empty(), "test setup: no Data.db to evict");
    let evicted = Arc::new(evicted);
    let entered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    {
        let evicted = Arc::clone(&evicted);
        let entered = Arc::clone(&entered);
        ferrosa_sstable::io::register_file_read_range_hook(Arc::new(move |path, offset, len| {
            let Some(bytes) = evicted.get(path) else {
                return Ok(None);
            };
            entered.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            // Bounded so a broken test cannot hang the suite.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while !release.load(std::sync::atomic::Ordering::Acquire) {
                if std::time::Instant::now() > deadline {
                    return Err(ferrosa_common::Error::Io(std::io::Error::other(
                        "stalled test read was never released",
                    )));
                }
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            let start = (offset as usize).min(bytes.len());
            let end = (start + len).min(bytes.len());
            Ok(Some(bytes[start..end].to_vec()))
        }));
    }
    {
        let evicted = Arc::clone(&evicted);
        ferrosa_sstable::io::register_file_read_len_hook(Arc::new(move |path| {
            Ok(evicted.get(path).map(|bytes| bytes.len() as u64))
        }));
    }
    (storage, entered)
}

/// t_2aa63e9e RED: "a read that needs IO can block, but it must not block
/// anything other than itself." Saturate every slot the I/O hand-off has with
/// reads stalled on a slow file, then a read refused for a CPU reason
/// (`budget_exceeded`) and a fully resident read must both finish promptly.
/// With one shared pool the budget read queues behind the stalled ones.
#[test]
fn reads_stalled_on_io_do_not_delay_cpu_refused_or_resident_reads() {
    use ferrosa_common::read_scope::{ReadBudget, ReadRefusal};
    use std::sync::atomic::Ordering;
    const STALLED: usize = 256;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let io_dir = tempfile::tempdir().unwrap();
    let cpu_dir = tempfile::tempdir().unwrap();
    let key = test_key();
    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (io_storage, entered) =
        storage_with_stalled_data_file(io_dir.path(), &key, Arc::clone(&release));
    let resident = test_storage(cpu_dir.path());
    register_test_table(&resident);
    resident
        .write(&inline_test_table(), &key, Arc::new(test_row(2000)), 2000)
        .unwrap();

    rt.block_on(async {
        let stalled: Vec<_> = (0..STALLED)
            .map(|_| {
                let storage = Arc::clone(&io_storage);
                let key = key.clone();
                tokio::spawn(async move {
                    read_local_partition(&storage, inline_test_table(), key, 0, None, None).await
                })
            })
            .collect();
        // Wait for the hand-off pool to fill: the count of reads in the hook
        // rises to the pool's capacity and stops there.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while entered.load(Ordering::Acquire) == 0 {
            assert!(std::time::Instant::now() < deadline, "no read reached the slow file");
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        let in_hook = entered.load(Ordering::Acquire);
        assert!(
            in_hook < STALLED,
            "control: the I/O hand-off must be saturated (bounded), but all {in_hook} reads entered"
        );

        let budget_before = handoffs(ReadRefusal::BudgetExceeded);
        let over_budget = ReadBudget {
            memtable_rows: 0,
            ..ReadBudget::default()
        };
        let cpu_read = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            read_local_partition_with(
                Some(over_budget),
                &resident,
                inline_test_table(),
                key.clone(),
                0,
                None,
                None,
            ),
        )
        .await;
        let resident_read = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            read_local_partition(&resident, inline_test_table(), key.clone(), 0, None, None),
        )
        .await;

        release.store(true, Ordering::Release);
        for read in stalled {
            let partition = read.await.unwrap().unwrap().expect("the flushed row");
            assert_eq!(partition.rows.len(), 1);
        }

        let cpu_read = cpu_read.expect(
            "a budget_exceeded read waited behind reads stalled on I/O (head-of-line blocking)",
        );
        assert_eq!(cpu_read.unwrap().expect("the written row").rows.len(), 1);
        assert!(handoffs(ReadRefusal::BudgetExceeded) > budget_before);
        let resident_read = resident_read.expect("a resident read waited behind stalled I/O");
        assert_eq!(resident_read.unwrap().expect("the written row").rows.len(), 1);
    });
}

/// A read refused for its budget whose chunk is not resident must not wait on
/// the disk while holding a CPU slot: it moves to the I/O pool, is counted,
/// and returns the same row as the blocking read.
#[test]
fn a_cpu_refused_read_that_needs_the_disk_moves_to_the_io_pool() {
    use ferrosa_common::read_scope::{ReadBudget, ReadRefusal};

    let dir = tempfile::tempdir().unwrap();
    let storage = test_storage(dir.path());
    register_cold_test_table(&storage);
    let key = test_key();
    storage
        .write(&inline_test_table(), &key, Arc::new(test_row(1000)), 1000)
        .unwrap();
    storage.flush(&inline_test_table()).unwrap();
    let before = super::super::metrics::local_read_cpu_to_io_total(ReadRefusal::ChunkNotResident);
    // One SSTable is over a zero-SSTable budget; its chunk was never read.
    let over_budget = ReadBudget {
        sstables: 0,
        ..ReadBudget::default()
    };
    let partition = current_thread_runtime()
        .block_on(read_local_partition_with(
            Some(over_budget),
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
    assert_eq!(
        format!("{:?}", Some(partition)),
        format!("{:?}", storage.read(&inline_test_table(), &key).unwrap())
    );
    assert!(
        super::super::metrics::local_read_cpu_to_io_total(ReadRefusal::ChunkNotResident) > before,
        "the CPU-pool read must have refused on the disk and moved to the I/O pool"
    );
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

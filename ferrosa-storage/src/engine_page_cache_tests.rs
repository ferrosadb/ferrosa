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

// Which caches a new SSTable goes through. Data arriving from clients (a
// flush) is written through the OS page cache and the resident chunk cache,
// so reads of what was just written, and the upload that follows the flush,
// are served from memory. Compaction output goes into neither, so cleanup
// cannot push hot data out.
//
// Included into `engine::tests`, so the engine test helpers (`test_schema`,
// `make_key`, `make_row`, `table_id`, ...) are in scope.

/// The fraction of `path`'s pages that are in the OS page cache, measured with
/// `mincore` over a read-only mapping. Mapping a file does not read it, so the
/// measurement does not change what it measures.
// This file is `include!`d into `#[cfg(test)] mod tests`, which
// `scripts/ci-gates/guard-unsafe.py` cannot follow. The redundant attribute
// lets it see that these `unsafe` calls are test-only.
#[cfg(test)]
fn page_cache_resident_fraction(path: &std::path::Path) -> f64 {
    let file = std::fs::File::open(path).unwrap();
    let len = file.metadata().unwrap().len() as usize;
    assert!(len > 0, "{} is empty", path.display());
    // SAFETY: the file is immutable once published and nothing truncates it
    // while this test holds the mapping.
    let map = unsafe { memmap2::Mmap::map(&file) }.unwrap();
    // SAFETY: sysconf has no preconditions.
    let page = usize::try_from(unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).unwrap();
    let mut vec = vec![0_u8; len.div_ceil(page)];
    // SAFETY: `map` covers `len` bytes from a page-aligned address, and `vec`
    // holds one byte per page of that range.
    let rc = unsafe { libc::mincore(map.as_ptr() as *mut _, len, vec.as_mut_ptr() as *mut _) };
    assert_eq!(rc, 0, "mincore: {}", std::io::Error::last_os_error());
    let resident = vec.iter().filter(|b| **b & 1 == 1).count();
    resident as f64 / vec.len() as f64
}

/// An engine with no object store whose memtable and commit-log segment hold a
/// whole test's writes, so each explicit flush writes one SSTable that spans
/// many pages. `write_verify` is off: its read-back of the new file would pull
/// it into the page cache whatever the write did, and the tests here are about
/// the write.
fn big_memtable_engine(dir: &std::path::Path) -> StorageEngine {
    let mut config = StorageEngineConfig::test_config(dir);
    config.compaction.min_threshold = 100_000;
    config.flush_threshold_bytes = 256 << 20;
    config.flush_max_age_secs = 3_600;
    config.commit_log.segment_size = 64 << 20;
    config.write_verify = false;
    let engine = StorageEngine::new(config, None).unwrap();
    engine.register_table(test_schema()).unwrap();
    engine
}

/// `count` rows of 4 KiB values that do not compress, so `Data.db` spans many
/// pages even for a few hundred rows.
fn write_rows(engine: &StorageEngine, prefix: &str, count: usize, timestamp: i64) {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ prefix.len() as u64;
    for i in 0..count {
        let key = format!("{prefix}-{i:06}");
        let value: Vec<u8> = (0..4096)
            .map(|_| {
                // xorshift: cheap bytes the block compressor cannot shrink.
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        engine
            .write(
                &table_id(),
                &make_key(&key),
                Arc::new(make_row(&value, timestamp)),
                timestamp,
            )
            .unwrap();
    }
}

fn data_db(location: &crate::store::SstableLocation) -> std::path::PathBuf {
    location.dir.join(format!("{}-Data.db", location.gen))
}

/// A flush writes what clients sent through the page cache: its `Data.db` is
/// in memory right after the flush, so the reads and the upload that follow
/// it do not go to the device. Warming is off here because the warm reads the
/// new file, and a buffered warm read would put it in the page cache whatever
/// the write did; this test is about the write.
#[test]
fn a_flushed_sstable_is_in_the_page_cache() {
    let dir = tempfile::tempdir().unwrap();
    let engine = big_memtable_engine(dir.path());
    engine.set_sstable_warm_enabled(&table_id(), false).unwrap();
    // The test memtable is small, so this flushes several SSTables on the way.
    write_rows(&engine, "flush", 300, 1000);
    engine.flush(&table_id()).unwrap();

    let live = engine.table_live_sstables(&table_id());
    assert!(!live.is_empty(), "the writes were flushed");
    for location in &live {
        let resident = page_cache_resident_fraction(&data_db(location));
        assert!(
            resident > 0.9,
            "a flushed Data.db must be in the page cache; {:.0}% of {}'s pages are",
            resident * 100.0,
            location.gen
        );
    }
    engine.shutdown().unwrap();
}

/// Mirror of the tests above: compaction is cleanup, not serving, so its output
/// goes into no cache. It bypasses the page cache and loads none of its chunks
/// into the chunk cache, so a compaction never pushes data reads are using out
/// of memory. Write-through is on, as in production. The output starts cold;
/// reads load the chunks they need.
///
/// RED before this change: the pre-publication warm loaded every chunk of the
/// output into the chunk cache (`resident == total`).
#[tokio::test(flavor = "multi_thread")]
async fn a_compaction_output_is_not_in_the_page_cache() {
    let dir = tempfile::tempdir().unwrap();
    let engine = big_memtable_engine(dir.path());
    write_rows(&engine, "a", 300, 1000);
    engine.flush(&table_id()).unwrap();
    write_rows(&engine, "b", 300, 2000);
    engine.flush(&table_id()).unwrap();
    let flushed: std::collections::HashSet<String> = engine
        .table_live_sstables(&table_id())
        .into_iter()
        .map(|location| location.gen)
        .collect();
    assert!(flushed.len() >= 2, "compaction has inputs to merge");

    engine.force_compact_all();
    engine
        .drive_compactions_until_idle(&table_id(), std::time::Duration::from_secs(120))
        .await;
    let outputs: Vec<_> = engine
        .table_live_sstables(&table_id())
        .into_iter()
        .filter(|location| !flushed.contains(&location.gen))
        .collect();
    assert!(!outputs.is_empty(), "the compaction wrote output");
    for location in &outputs {
        let resident = page_cache_resident_fraction(&data_db(location));
        assert!(
            resident < 0.1,
            "a compaction output must bypass the page cache; {:.0}% of {}'s pages are in it",
            resident * 100.0,
            location.gen
        );
        let (resident, total) = engine
            .with_table_store(&table_id(), |store| {
                store.resident_data_chunks_of(&location.gen)
            })
            .flatten()
            .expect("the output is in the view");
        assert!(total > 1, "{} needs several chunks, has {total}", location.gen);
        assert_eq!(
            resident, 0,
            "a compaction output must load nothing into the chunk cache; {resident} of {total} \
             chunks of {} are in it",
            location.gen
        );
    }
    engine.shutdown().unwrap();
}


/// A flush writes through the chunk cache: what a client just wrote is likely
/// to be read back, so every chunk of the new SSTable is admitted as the writer
/// produces it, and none is read back from `Data.db` to get there.
///
/// RED before write-through: the pre-publication warm filled the cache by
/// reading the whole file back, so `loaded_from_file == total`.
#[test]
fn a_flush_fills_the_chunk_cache_without_reading_its_file_back() {
    let dir = tempfile::tempdir().unwrap();
    let engine = big_memtable_engine(dir.path());
    write_rows(&engine, "hot", 300, 1000);
    engine.flush(&table_id()).unwrap();

    let live = engine.table_live_sstables(&table_id());
    assert!(!live.is_empty(), "the flush wrote an SSTable");
    for location in &live {
        let (resident, total, loaded) = engine
            .with_table_store(&table_id(), |store| {
                let (resident, total) = store.resident_data_chunks_of(&location.gen)?;
                let loaded = store.data_chunks_loaded_from_file_of(&location.gen)?;
                Some((resident, total, loaded))
            })
            .flatten()
            .expect("the flushed generation is in the view");
        assert!(total > 1, "{} needs several chunks, has {total}", location.gen);
        assert_eq!(
            loaded, 0,
            "{}: {loaded} of {total} chunks were read back from Data.db to fill the cache",
            location.gen
        );
        assert_eq!(
            resident, total,
            "{}: only {resident} of {total} chunks were written through",
            location.gen
        );
    }
    engine.shutdown().unwrap();
}

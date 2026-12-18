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

//! Resident-first compaction input. All mutable cursor state is task-owned.
//!
//! A BTI input is cut into fixed chunks; an `fnf` input into the slots of its
//! directory. Either way a unit is taken from the resident cache when a point
//! read has already verified it, and otherwise loaded through the task's cold
//! source, whose read-ahead window serves a sequential run of units.
use super::*;
use std::cell::RefCell;

use crate::scan::{CompactionInputCounters, ScanReadStats};

/// One verified chunk the cursor holds: borrowed from the resident cache, or
/// loaded from the cold source into `output`.
#[derive(Default)]
struct Slot {
    index: Option<usize>,
    resident: Option<ChunkBytes>,
    output: Vec<u8>,
}
impl Slot {
    fn bytes(&self) -> &[u8] {
        self.resident.as_deref().unwrap_or(&self.output)
    }
}

/// The cursor holds the current chunk and the one it held before. The
/// compaction merge reads a row's metadata ahead of its values, so at a chunk
/// boundary it steps back one chunk; that step swaps the two slots instead of
/// fetching the chunk from the cold source again.
struct State<R> {
    cold: Option<R>,
    current: Slot,
    previous: Slot,
    /// The chunk after the last one loaded from the cold source (chunk 0
    /// before any). A miss on exactly this chunk continues a sequential run.
    cold_next: usize,
    input: Vec<u8>,
}
impl<R> Default for State<R> {
    fn default() -> Self {
        Self {
            cold: None,
            current: Slot::default(),
            previous: Slot::default(),
            cold_next: 0,
            input: Vec::new(),
        }
    }
}

pub(super) struct CompactionData<'a, R: ReadAt> {
    reader: &'a SSTableReader<R>,
    len: u64,
    window: usize,
    open_cold: fn(&R, usize) -> Result<R>,
    cold_stats: fn(&R) -> Option<ScanReadStats>,
    counters: Arc<CompactionInputCounters>,
    state: RefCell<State<R>>,
}
impl<R: ReadAt> Drop for CompactionData<'_, R> {
    fn drop(&mut self) {
        let cold = self.state.get_mut().cold.as_ref();
        if let Some(fetch) = cold.and_then(self.cold_stats) {
            self.counters.add_cold_fetch(fetch);
        }
    }
}
impl<R: ReadAt> SSTableReader<R> {
    /// The cursor over an injected cold source, with its own counters.
    #[cfg(test)]
    fn compaction_scan_with(
        &self,
        window: usize,
        open_cold: fn(&R, usize) -> Result<R>,
    ) -> Result<PartitionIter<'_, R>> {
        self.compaction_scan_counted(
            window,
            open_cold,
            |_| None,
            Arc::new(CompactionInputCounters::default()),
        )
    }

    fn compaction_scan_counted(
        &self,
        window: usize,
        open_cold: fn(&R, usize) -> Result<R>,
        cold_stats: fn(&R) -> Option<ScanReadStats>,
        counters: Arc<CompactionInputCounters>,
    ) -> Result<PartitionIter<'_, R>> {
        if let Some(crc) = &self.crc_table {
            if crc.expected_chunk_count(self.data_len) != crc.crcs.len() as u64 {
                return Err(ferrosa_common::Error::InvalidData(
                    "CRC.db chunk count mismatch".into(),
                ));
            }
        }
        Ok(PartitionIter {
            sst: self,
            pos: 0,
            resorted: None,
            stored_order: false,
            source: ReadSource::Compaction(CompactionData {
                reader: self,
                len: match (&self.fnf, &self.compression_info) {
                    (Some(file), _) => file.directory.logical_len(),
                    (None, Some(ci)) => ci.data_length,
                    (None, None) => self.data_len,
                },
                window,
                open_cold,
                cold_stats,
                counters,
                state: RefCell::new(State::default()),
            }),
        })
    }
}
impl SSTableReader<crate::io::FileReadAt> {
    /// Reuse verified resident chunks without admitting misses or promoting
    /// eviction age. Cold chunks use task-owned, bounded direct-I/O buffers.
    /// The reader must originate from an immutable Data.db path or a scan input.
    pub fn compaction_scan_iter(
        &self,
        window: usize,
    ) -> Result<PartitionIter<'_, crate::io::FileReadAt>> {
        self.compaction_scan_iter_counted(window, Arc::new(CompactionInputCounters::default()))
    }

    /// [`Self::compaction_scan_iter`], adding what the cursor reads to
    /// `counters`: stored bytes taken from memory, stored bytes loaded from
    /// the cold direct source, and (when the cursor is dropped) what that
    /// source fetched from the file. A reader that is itself a scan input
    /// reports through [`crate::io::FileReadAt::scan_read_stats`] instead.
    pub fn compaction_scan_iter_counted(
        &self,
        window: usize,
        counters: Arc<CompactionInputCounters>,
    ) -> Result<PartitionIter<'_, crate::io::FileReadAt>> {
        if self.data.is_compaction_scan() {
            return self.scan_iter();
        }
        self.compaction_scan_counted(
            window,
            crate::io::FileReadAt::compaction_cold_source,
            crate::io::FileReadAt::scan_read_stats,
            counters,
        )
    }
}
impl<R: ReadAt> CompactionData<'_, R> {
    fn chunk_size(&self) -> Option<usize> {
        self.reader
            .compression_info
            .as_ref()
            .map(|ci| ci.chunk_length)
            .or_else(|| {
                self.reader
                    .crc_table
                    .as_ref()
                    .map(|crc| crc.chunk_size as usize)
            })
    }
    /// The unit holding stream position `pos`: its index, the stream
    /// position it starts at, and its decoded length. `None` when the input
    /// has no units and is read straight from the cold source.
    fn locate(&self, pos: u64) -> Result<Option<(usize, u64, usize)>> {
        if let Some(file) = &self.reader.fnf {
            let slot = file.directory.slot_of(pos);
            let (start, _) = file.directory.slot_range(slot);
            return Ok(Some((slot, start, file.directory.slot_len(slot)?)));
        }
        Ok(self.chunk_size().map(|chunk_size| {
            let index = (pos / chunk_size as u64) as usize;
            let start = index as u64 * chunk_size as u64;
            let len = self.len.saturating_sub(start).min(chunk_size as u64) as usize;
            (index, start, len)
        }))
    }
    fn peek(&self, index: usize) -> Option<ChunkBytes> {
        let cache = if self.reader.compression_info.is_some() || self.reader.fnf.is_some() {
            &self.reader.decompressed_chunks
        } else {
            &self.reader.verified_uncompressed_chunks
        };
        if let Some(native) = &cache.resident {
            native.peek_for_compaction(index).map(ChunkBytes::Native)
        } else {
            cache.get(&index).map(ChunkBytes::Legacy)
        }
    }
    fn ensure_cold<'s>(&self, state: &'s mut State<R>) -> Result<&'s R> {
        if state.cold.is_none() {
            state.cold = Some((self.open_cold)(&self.reader.data, self.window)?);
        }
        Ok(state.cold.as_ref().expect("initialized cold source"))
    }

    /// Stored bytes of chunk `index` in `Data.db`.
    fn stored_len(&self, index: usize, logical_len: usize) -> Result<u64> {
        if let Some(file) = &self.reader.fnf {
            return Ok(file.directory.slot_extent(index)?.1 as u64);
        }
        match &self.reader.compression_info {
            Some(ci) => compressed_chunk_extent(ci, self.reader.data_len, index)
                .map(|(_, extent)| extent as u64),
            None => Ok(logical_len as u64),
        }
    }

    /// Make chunk `index` the current slot: from the previous slot when the
    /// reader stepped back to it, from the resident cache when it is there,
    /// otherwise from the cold source.
    fn make_current(&self, state: &mut State<R>, index: usize, expected: usize) -> Result<()> {
        // Whatever happens next, the chunk held now becomes the previous one.
        std::mem::swap(&mut state.current, &mut state.previous);
        if state.current.index == Some(index) {
            return Ok(());
        }
        state.current.index = None;
        state.current.resident = self.peek(index);
        if state.current.resident.is_some() {
            self.counters
                .add_resident(self.stored_len(index, expected)?);
        } else {
            self.load_cold(state, index, expected)?;
        }
        if state.current.bytes().len() != expected {
            return Err(ferrosa_common::Error::InvalidData(
                "decompressed chunk length mismatch".into(),
            ));
        }
        state.current.index = Some(index);
        Ok(())
    }

    /// Load chunk `index` from the cold source into the current slot.
    fn load_cold(&self, state: &mut State<R>, index: usize, expected: usize) -> Result<()> {
        self.ensure_cold(state)?;
        // A miss that follows the last cold chunk continues a sequential run:
        // read it through the window so the next one is prefetched. Any other
        // miss sits after a resident gap or a seek; read only that chunk, so
        // the window does not prefetch bytes that are already in memory.
        let sequential = state.cold_next == index;
        let State {
            cold,
            current,
            input,
            ..
        } = &mut *state;
        let source = ScanChunkRead(cold.as_ref().expect("cold source"), !sequential);
        if let Some(file) = &self.reader.fnf {
            // The slot's frames are verified, chain included, as they decode.
            let (offset, stored) = file.directory.slot_extent(index)?;
            input.resize(stored, 0);
            source.read_exact_at(input, offset)?;
            current.output.resize(expected, 0);
            file.directory
                .decode_slot(file.codec, index, input, &mut current.output)?;
        } else if let Some(ci) = &self.reader.compression_info {
            read_compressed_chunk_into(
                &source,
                ci,
                self.reader.data_len,
                index,
                input,
                &mut current.output,
            )?;
        } else {
            current.output.resize(expected, 0);
            let start = self
                .chunk_size()
                .map_or(0, |size| index as u64 * size as u64);
            source.read_exact_at(&mut current.output, start)?;
            let stored = self
                .reader
                .crc_table
                .as_ref()
                .and_then(|crc| crc.crcs.get(index))
                .copied();
            if stored != Some(crc32fast::hash(&current.output)) {
                return Err(ferrosa_common::Error::InvalidData(
                    "CRC.db mismatch in compaction input".into(),
                ));
            }
        }
        state.cold_next = index + 1;
        self.counters.add_cold(self.stored_len(index, expected)?);
        Ok(())
    }
}
impl<R: ReadAt> ReadAt for CompactionData<'_, R> {
    fn len(&self) -> Result<u64> {
        Ok(self.len)
    }
    fn validate_range(&self, offset: u64, len: usize) -> Result<()> {
        let end = offset
            .checked_add(len as u64)
            .filter(|&end| end <= self.len)
            .ok_or_else(|| {
                ferrosa_common::Error::InvalidData("payload extends beyond data".into())
            })?;
        if self.locate(offset)?.is_none() {
            return self
                .ensure_cold(&mut self.state.borrow_mut())?
                .validate_range(offset, len);
        }
        let mut pos = offset;
        // Each pass moves to the start of the next unit, which is past `pos`.
        while pos < end {
            self.read_exact_at(&mut [0; 1], pos)?;
            let Some((_, start, unit_len)) = self.locate(pos)? else {
                return Err(ferrosa_common::Error::InvalidData(
                    "compaction input lost its unit layout mid-read".into(),
                ));
            };
            pos = start + unit_len.max(1) as u64;
        }
        Ok(())
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let available = self.len.saturating_sub(offset).min(buf.len() as u64) as usize;
        if available == 0 {
            return Ok(0);
        }
        let mut state = self.state.borrow_mut();
        if self.locate(offset)?.is_none() {
            return self
                .ensure_cold(&mut state)?
                .read_at(&mut buf[..available], offset);
        }
        let mut copied = 0;
        // Each pass copies at least one byte: no unit is empty.
        while copied < available {
            let pos = offset + copied as u64;
            let Some((index, start, expected)) = self.locate(pos)? else {
                return Err(ferrosa_common::Error::InvalidData(
                    "compaction input lost its unit layout mid-read".into(),
                ));
            };
            if state.current.index != Some(index) {
                self.make_current(&mut state, index, expected)?;
            }
            let bytes = state.current.bytes();
            let within = (pos - start) as usize;
            if within >= bytes.len() {
                return Err(ferrosa_common::Error::InvalidData(
                    "compaction input unit holds no bytes at a position it covers".into(),
                ));
            }
            let n = (bytes.len() - within).min(available - copied);
            buf[copied..copied + n].copy_from_slice(&bytes[within..within + n]);
            copied += n;
        }
        Ok(copied)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DeletionTime, LivenessInfo, Row};
    use crate::writer::{SSTableWriter, WriteOptions};
    use crate::{compression::Compression, resident_cache::ResidentCache};
    use ferrosa_common::{CellValue, PartitionKey};
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Clone)]
    struct CountingRead {
        bytes: Arc<Vec<u8>>,
        reads: Arc<AtomicU64>,
        sparse_reads: Arc<AtomicU64>,
        cold_opens: Arc<AtomicU64>,
    }
    impl CountingRead {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes: Arc::new(bytes),
                reads: Arc::new(AtomicU64::new(0)),
                sparse_reads: Arc::new(AtomicU64::new(0)),
                cold_opens: Arc::new(AtomicU64::new(0)),
            }
        }
        fn cold(&self, _: usize) -> Result<Self> {
            self.cold_opens.fetch_add(1, Ordering::Relaxed);
            Ok(self.clone())
        }
    }
    impl ReadAt for CountingRead {
        fn len(&self) -> Result<u64> {
            Ok(self.bytes.len() as u64)
        }
        fn read_at(&self, output: &mut [u8], offset: u64) -> Result<usize> {
            let n = self.bytes.as_ref().read_at(output, offset)?;
            self.reads.fetch_add(n as u64, Ordering::Relaxed);
            Ok(n)
        }
        fn read_at_sparse(&self, output: &mut [u8], offset: u64) -> Result<usize> {
            let n = self.read_at(output, offset)?;
            self.sparse_reads.fetch_add(n as u64, Ordering::Relaxed);
            Ok(n)
        }
    }

    /// The cursor's own byte source, so a test can drive the reads the
    /// compaction merge makes.
    fn cursor_data<'a>(scan: &'a PartitionIter<'_, CountingRead>) -> &'a dyn ReadAt {
        match &scan.source {
            ReadSource::Compaction(data) => data,
            _ => panic!("expected a compaction cursor"),
        }
    }

    /// The merge reads a row's metadata ahead of its values, so at every chunk
    /// boundary it reads the next chunk and then steps back to the one before.
    /// A cold cursor must hold that chunk, not fetch it from the file again.
    #[test]
    fn a_cold_cursor_steps_back_one_chunk_without_fetching_it_again() {
        const CHUNK: u64 = 1024;
        for compression in [None, Some(Compression::Lz4)] {
            let (reader, data, _native, _) = fixture_with(compression.clone());
            let scan = reader
                .compaction_scan_with(4096, CountingRead::cold)
                .unwrap();
            let source = cursor_data(&scan);
            let len = source.len().unwrap();
            let chunks = len.div_ceil(CHUNK);
            assert!(
                chunks >= 3,
                "fixture must span several chunks, has {chunks}"
            );
            let before = data.reads.load(Ordering::Relaxed);
            let mut byte = [0u8; 1];
            source.read_exact_at(&mut byte, 0).unwrap();
            for boundary in (1..chunks).map(|k| k * CHUNK) {
                source.read_exact_at(&mut byte, boundary).unwrap();
                source.read_exact_at(&mut byte, boundary - 1).unwrap();
                source.read_exact_at(&mut byte, boundary).unwrap();
            }
            let fetched = data.reads.load(Ordering::Relaxed) - before;
            let stored = data.bytes.len() as u64;
            // Positive control: the cursor did fetch the file.
            assert!(fetched > 0, "{compression:?}: nothing was fetched");
            assert!(
                fetched <= stored,
                "{compression:?}: fetched {fetched} bytes of a {stored}-byte file"
            );
        }
    }

    /// A run of cold chunks is one sequential read: only the first chunk of
    /// the run may bypass the read-ahead window.
    #[test]
    fn consecutive_cold_chunks_are_read_sequentially_not_one_by_one() {
        const CHUNK: u64 = 1024;
        let (reader, data, _native, _) = fixture_with(None);
        let mut scan = reader
            .compaction_scan_with(4096, CountingRead::cold)
            .unwrap();
        assert!(scan.next_partition().unwrap().is_some());
        let fetched = data.reads.load(Ordering::Relaxed);
        let sparse = data.sparse_reads.load(Ordering::Relaxed);
        assert!(fetched > 2 * CHUNK, "fixture must span several chunks");
        assert!(
            sparse <= CHUNK,
            "{sparse} of {fetched} fetched bytes bypassed the read-ahead window"
        );
    }
    fn fixture() -> (
        SSTableReader<CountingRead>,
        CountingRead,
        Arc<ResidentCache>,
        DecoratedKey,
    ) {
        fixture_with(Some(Compression::Lz4))
    }
    fn fixture_with(
        compression: Option<Compression>,
    ) -> (
        SSTableReader<CountingRead>,
        CountingRead,
        Arc<ResidentCache>,
        DecoratedKey,
    ) {
        reader_over(make_output(compression))
    }
    fn reader_over(
        (output, key): (crate::writer::SSTableOutput, DecoratedKey),
    ) -> (
        SSTableReader<CountingRead>,
        CountingRead,
        Arc<ResidentCache>,
        DecoratedKey,
    ) {
        let data = CountingRead::new(output.data);
        let mut reader = SSTableReader::open(SSTableComponents {
            data: data.clone(),
            partitions: CountingRead::new(output.partitions),
            rows: CountingRead::new(output.rows),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();
        if let Some(crc) = output.crc {
            reader.load_crc_table(&crc).unwrap();
        }
        let native = ResidentCache::new(1024 * 1024).unwrap();
        reader.decompressed_chunks = ChunkCache::new(ChunkCacheConfig {
            max_entries: 0,
            max_bytes: 0,
        });
        reader.decompressed_chunks.resident = Some(native.handle());
        reader.verified_uncompressed_chunks = ChunkCache::new(ChunkCacheConfig {
            max_entries: 0,
            max_bytes: 0,
        });
        reader.verified_uncompressed_chunks.resident = Some(native.handle());
        (reader, data, native, key)
    }
    fn make_output(
        compression: Option<Compression>,
    ) -> (crate::writer::SSTableOutput, DecoratedKey) {
        make_output_in(compression, Default::default(), 4)
    }
    fn make_output_in(
        compression: Option<Compression>,
        format: crate::fnf::SstableFormat,
        row_count: i32,
    ) -> (crate::writer::SSTableOutput, DecoratedKey) {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec!["org.apache.cassandra.db.marshal.Int32Type".into()],
            static_columns: vec![],
            regular_columns: vec![(
                b"val".to_vec(),
                "org.apache.cassandra.db.marshal.UTF8Type".into(),
            )],
        };
        let key = DecoratedKey::new(PartitionKey::from(b"compaction-cache".as_slice()));
        let rows = (0_i32..row_count)
            .map(|i| {
                Arc::new(Row {
                    clustering: i.to_be_bytes().to_vec(),
                    cells: vec![(0, CellValue::live(vec![0x51; 600], 1_000_000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1_000_000),
                })
            })
            .collect();
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression,
                bloom_fp_chance: 0.01,
                chunk_size: 1024,
                verify_output: false,
                format,
                output_cache: crate::writer::OutputCache::Plain,
            },
            header,
        );
        writer
            .add_partition(&Partition {
                key: key.clone(),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows,
            })
            .unwrap();
        (writer.finish().unwrap(), key)
    }

    #[test]
    fn compaction_reuses_warm_chunks_without_opening_or_reading_cold_source() {
        let (reader, data, native, key) = fixture();
        let expected = reader.get_partition(&key).unwrap().unwrap();
        let before_reads = data.reads.load(Ordering::Relaxed);
        let before_loads = native.stats().loads;
        assert!(
            before_reads > 0 && before_loads > 1,
            "warm several verified chunks"
        );
        let mut scan = reader
            .compaction_scan_with(4096, CountingRead::cold)
            .unwrap();
        assert_eq!(scan.next_partition().unwrap(), Some(expected));
        assert!(scan.next_partition().unwrap().is_none());
        assert_eq!(
            data.reads.load(Ordering::Relaxed),
            before_reads,
            "resident compaction input must not be read from its backing file again"
        );
        assert_eq!(data.cold_opens.load(Ordering::Relaxed), 0);
        assert_eq!(native.stats().loads, before_loads, "no scan admission");
    }
    #[test]
    fn compaction_cold_and_partial_scans_do_not_admit_chunks() {
        for compression in [None, Some(Compression::Lz4)] {
            for warm_first in [false, true] {
                let (reader, data, native, key) = fixture_with(compression.clone());
                let expected = reader
                    .scan_iter()
                    .unwrap()
                    .next_partition()
                    .unwrap()
                    .unwrap();
                if warm_first {
                    reader
                        .data_source()
                        .unwrap()
                        .read_exact_at(&mut [0; 1], 0)
                        .unwrap();
                }
                let before_reads = data.reads.load(Ordering::Relaxed);
                let before_loads = native.stats().loads;
                let mut scan = reader
                    .compaction_scan_with(4096, CountingRead::cold)
                    .unwrap();
                assert_eq!(scan.next_partition().unwrap(), Some(expected));
                assert!(scan.next_partition().unwrap().is_none());
                let read_bytes = data.reads.load(Ordering::Relaxed) - before_reads;
                assert!(read_bytes > 0);
                if warm_first {
                    assert!(read_bytes < data.bytes.len() as u64);
                }
                assert_eq!(data.cold_opens.load(Ordering::Relaxed), 1);
                assert_eq!(
                    native.stats().loads,
                    before_loads,
                    "scan misses must not enter shared cache"
                );
                assert_eq!(reader.get_partition(&key).unwrap().unwrap().rows.len(), 4);
            }
        }
    }

    #[test]
    fn uncompressed_verified_residents_need_no_backing_reads() {
        let (reader, data, native, key) = fixture_with(None);
        let expected = reader.get_partition(&key).unwrap().unwrap();
        let before = data.reads.load(Ordering::Relaxed);
        let loads = native.stats().loads;
        let mut scan = reader
            .compaction_scan_with(4096, CountingRead::cold)
            .unwrap();
        assert_eq!(scan.next_partition().unwrap(), Some(expected));
        assert!(scan.next_partition().unwrap().is_none());
        assert_eq!(data.reads.load(Ordering::Relaxed), before);
        assert_eq!(data.cold_opens.load(Ordering::Relaxed), 0);
        assert_eq!(native.stats().loads, loads);
    }

    #[test]
    fn cold_corruption_and_truncation_fail_loud() {
        for compression in [None, Some(Compression::Lz4)] {
            for truncate in [false, true] {
                let (mut reader, _, native, _) = fixture_with(compression.clone());
                let mut bytes = reader.data.bytes.as_ref().clone();
                if truncate {
                    bytes.truncate(bytes.len() / 2);
                } else {
                    bytes[0] ^= 0x80;
                }
                reader.data = CountingRead::new(bytes);
                let mut scan = reader
                    .compaction_scan_with(4096, CountingRead::cold)
                    .unwrap();
                assert!(scan.next_partition().is_err());
                assert_eq!(native.stats().loads, 0);
            }
        }
    }

    #[test]
    fn compaction_cache_identity_is_per_reader_generation() {
        let (first, _, _, key) = fixture();
        first.get_partition(&key).unwrap().unwrap();
        let (second, data, native, _) = fixture();
        assert!(second
            .compaction_scan_with(4096, CountingRead::cold)
            .unwrap()
            .next_partition()
            .unwrap()
            .is_some());
        assert!(data.reads.load(Ordering::Relaxed) > 0);
        assert_eq!(native.stats().loads, 0);
    }
    #[cfg(unix)]
    #[test]
    fn production_file_cursor_uses_residents_without_reopening_data() {
        let (output, key) = make_output(Some(Compression::Lz4));
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("g-Data.db");
        let partitions = dir.path().join("g-Partitions.db");
        let rows = dir.path().join("g-Rows.db");
        for (path, bytes) in [
            (&data, &output.data),
            (&partitions, &output.partitions),
            (&rows, &output.rows),
        ] {
            std::fs::write(path, bytes).unwrap();
        }
        let mut reader = SSTableReader::open(SSTableComponents {
            data: crate::io::FileReadAt::open(&data).unwrap(),
            partitions: crate::io::FileReadAt::open(partitions).unwrap(),
            rows: crate::io::FileReadAt::open(rows).unwrap(),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();
        let native = ResidentCache::new(1024 * 1024).unwrap();
        reader.decompressed_chunks.resident = Some(native.handle());
        let expected = reader.get_partition(&key).unwrap().unwrap();
        let before = native.stats().loads;
        // FileReadAt cold reopening must fail now; only verified resident bytes
        // can satisfy this production cursor. Executor component checks are separate.
        std::fs::remove_file(data).unwrap();
        let mut cursor = reader.compaction_scan_iter(4096).unwrap();
        assert_eq!(cursor.next_partition().unwrap(), Some(expected));
        assert!(cursor.next_partition().unwrap().is_none());
        assert_eq!(native.stats().loads, before);
    }

    /// An `fnf` table of one partition spanning several slots: 200 rows of
    /// 600 bytes against the default 32 KiB stride.
    fn fnf_fixture(
        compression: Option<Compression>,
    ) -> (
        SSTableReader<CountingRead>,
        CountingRead,
        Arc<ResidentCache>,
        DecoratedKey,
    ) {
        let (reader, data, native, key) = reader_over(make_output_in(
            compression,
            crate::fnf::SstableFormat::Fnf,
            200,
        ));
        let slots = reader.fnf.as_ref().expect("an fnf table").directory.slots();
        assert!(slots >= 3, "fixture must span several slots, has {slots}");
        (reader, data, native, key)
    }

    /// A cold `fnf` compaction input is read through the task's read-ahead
    /// source, as a BTI one is: one cold open, and only the first slot of the
    /// sequential run bypasses the window.
    #[test]
    fn a_cold_fnf_input_is_read_through_the_read_ahead_window() {
        for compression in [None, Some(Compression::Lz4)] {
            let (reader, data, _native, _) = fnf_fixture(compression.clone());
            let largest_slot = (0..reader.fnf.as_ref().unwrap().directory.slots())
                .map(|i| {
                    reader
                        .fnf
                        .as_ref()
                        .unwrap()
                        .directory
                        .slot_extent(i)
                        .unwrap()
                        .1
                })
                .max()
                .unwrap() as u64;
            let mut scan = reader
                .compaction_scan_with(4096, CountingRead::cold)
                .unwrap();
            assert!(scan.next_partition().unwrap().is_some());
            assert!(scan.next_partition().unwrap().is_none());
            let fetched = data.reads.load(Ordering::Relaxed);
            let sparse = data.sparse_reads.load(Ordering::Relaxed);
            assert!(
                fetched > 2 * largest_slot,
                "{compression:?}: fixture must span several slots"
            );
            assert_eq!(
                data.cold_opens.load(Ordering::Relaxed),
                1,
                "{compression:?}: the cold input must come from the read-ahead source"
            );
            assert!(
                sparse <= largest_slot,
                "{compression:?}: {sparse} of {fetched} fetched bytes bypassed the read-ahead window"
            );
        }
    }

    /// Slots a point read has already verified and cached are reused by the
    /// compaction cursor without reading the file again or admitting more.
    #[test]
    fn fnf_compaction_reuses_resident_slots_without_reading_the_file() {
        for compression in [None, Some(Compression::Lz4)] {
            let (reader, data, native, key) = fnf_fixture(compression.clone());
            let expected = reader.get_partition(&key).unwrap().unwrap();
            let before_reads = data.reads.load(Ordering::Relaxed);
            let before_loads = native.stats().loads;
            assert!(before_reads > 0 && before_loads > 1, "warm several slots");
            let mut scan = reader
                .compaction_scan_with(4096, CountingRead::cold)
                .unwrap();
            assert_eq!(scan.next_partition().unwrap(), Some(expected));
            assert!(scan.next_partition().unwrap().is_none());
            assert_eq!(
                data.reads.load(Ordering::Relaxed),
                before_reads,
                "{compression:?}: resident slots must not be read from the file again"
            );
            assert_eq!(data.cold_opens.load(Ordering::Relaxed), 0);
            assert_eq!(native.stats().loads, before_loads, "no scan admission");
        }
    }

    /// A damaged or cut `fnf` input fails the compaction cursor loudly.
    #[test]
    fn cold_fnf_corruption_and_truncation_fail_loud() {
        for truncate in [false, true] {
            let (mut reader, _, native, _) = fnf_fixture(Some(Compression::Lz4));
            let mut bytes = reader.data.bytes.as_ref().clone();
            let (offset, len) = reader
                .fnf
                .as_ref()
                .unwrap()
                .directory
                .slot_extent(1)
                .unwrap();
            if truncate {
                bytes.truncate(offset as usize + len / 2);
            } else {
                bytes[offset as usize + len / 2] ^= 0x80;
            }
            reader.data = CountingRead::new(bytes);
            let mut scan = reader
                .compaction_scan_with(4096, CountingRead::cold)
                .unwrap();
            assert!(scan.next_partition().is_err(), "truncate={truncate}");
            assert_eq!(native.stats().loads, 0);
        }
    }
}

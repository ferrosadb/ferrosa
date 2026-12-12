//! Resident-first compaction input. All mutable cursor state is task-owned.
use super::*;
use std::cell::RefCell;

struct State<R> {
    cold: Option<R>,
    index: Option<usize>,
    resident: Option<ChunkBytes>,
    input: Vec<u8>,
    output: Vec<u8>,
}
impl<R> Default for State<R> {
    fn default() -> Self {
        Self {
            cold: None,
            index: None,
            resident: None,
            input: Vec::new(),
            output: Vec::new(),
        }
    }
}

pub(super) struct CompactionData<'a, R: ReadAt> {
    reader: &'a SSTableReader<R>,
    len: u64,
    window: usize,
    open_cold: fn(&R, usize) -> Result<R>,
    state: RefCell<State<R>>,
}
impl<R: ReadAt> SSTableReader<R> {
    fn compaction_scan_with(
        &self,
        window: usize,
        open_cold: fn(&R, usize) -> Result<R>,
    ) -> Result<PartitionIter<'_, R>> {
        if self.fnf.is_some() {
            // An fnf scan owns its one decoded slot and shares nothing.
            return self.scan_iter();
        }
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
                len: self
                    .compression_info
                    .as_ref()
                    .map_or(self.data_len, |ci| ci.data_length),
                window,
                open_cold,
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
        if self.data.is_compaction_scan() {
            return self.scan_iter();
        }
        self.compaction_scan_with(window, crate::io::FileReadAt::compaction_cold_source)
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
    fn peek(&self, index: usize) -> Option<ChunkBytes> {
        let cache = if self.reader.compression_info.is_some() {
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
        let Some(chunk_size) = self.chunk_size() else {
            return self
                .ensure_cold(&mut self.state.borrow_mut())?
                .validate_range(offset, len);
        };
        let mut pos = offset;
        while pos < end {
            self.read_exact_at(&mut [0; 1], pos)?;
            pos = (pos / chunk_size as u64 + 1) * chunk_size as u64;
        }
        Ok(())
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        let available = self.len.saturating_sub(offset).min(buf.len() as u64) as usize;
        if available == 0 {
            return Ok(0);
        }
        let mut state = self.state.borrow_mut();
        let Some(chunk_size) = self.chunk_size() else {
            return self
                .ensure_cold(&mut state)?
                .read_at(&mut buf[..available], offset);
        };
        let mut copied = 0;
        while copied < available {
            let pos = offset + copied as u64;
            let index = (pos / chunk_size as u64) as usize;
            if state.index != Some(index) {
                state.index = None;
                state.resident = self.peek(index);
                let expected = self
                    .len
                    .saturating_sub(index as u64 * chunk_size as u64)
                    .min(chunk_size as u64) as usize;
                if state.resident.is_none() {
                    self.ensure_cold(&mut state)?;
                    let State {
                        cold,
                        input,
                        output,
                        ..
                    } = &mut *state;
                    // Do not prefetch an already cached prefix across resident gaps.
                    let source = ScanChunkRead(cold.as_ref().expect("cold source"), true);
                    if let Some(ci) = &self.reader.compression_info {
                        read_compressed_chunk_into(
                            &source,
                            ci,
                            self.reader.data_len,
                            index,
                            input,
                            output,
                        )?;
                    } else {
                        output.resize(expected, 0);
                        source.read_exact_at(output, index as u64 * chunk_size as u64)?;
                        if self
                            .reader
                            .crc_table
                            .as_ref()
                            .and_then(|crc| crc.crcs.get(index))
                            .copied()
                            != Some(crc32fast::hash(output))
                        {
                            return Err(ferrosa_common::Error::InvalidData(
                                "CRC.db mismatch in compaction input".into(),
                            ));
                        }
                    }
                }
                let bytes: &[u8] = state.resident.as_deref().unwrap_or(&state.output);
                if bytes.len() != expected {
                    return Err(ferrosa_common::Error::InvalidData(
                        "decompressed chunk length mismatch".into(),
                    ));
                }
                state.index = Some(index);
            }
            let bytes: &[u8] = state.resident.as_deref().unwrap_or(&state.output);
            let within = (pos % chunk_size as u64) as usize;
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
        cold_opens: Arc<AtomicU64>,
    }
    impl CountingRead {
        fn new(bytes: Vec<u8>) -> Self {
            Self {
                bytes: Arc::new(bytes),
                reads: Arc::new(AtomicU64::new(0)),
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
        let (output, key) = make_output(compression);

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
        let rows = (0_i32..4)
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
                format: Default::default(),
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
}

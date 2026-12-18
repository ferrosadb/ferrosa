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

//! Independent SSTable integrity verification with explicit policy and cancellation.
use super::*;

/// Structural validation required by the caller.
#[derive(Clone, Copy)]
pub enum VerificationMode {
    Framing,
    DecodeRows,
}
/// Cancellation boundaries matching the streamed compaction verifier.
pub enum VerificationEvent {
    Partition,
    Row,
}
/// Counts observed independently from the producer.
#[derive(Debug, Default)]
struct Counts {
    partitions: u64,
    rows: usize,
    /// Stored `Data.db` bytes this pass read and hashed.
    raw_bytes: u64,
}

/// Proof that this exact reader completed the independent verification gate.
/// The fields are private and the proof cannot outlive its owner.
///
/// ```compile_fail
/// use ferrosa_sstable::{SSTableReader, reader::verification::VerifiedData};
/// fn forge(reader: &SSTableReader<Vec<u8>>) {
///     let _ = VerifiedData { reader, counts: Default::default() };
/// }
/// ```
/// ```compile_fail
/// use ferrosa_sstable::{SSTableReader, reader::verification::VerificationMode};
/// fn release_while_certified(reader: SSTableReader<Vec<u8>>) {
///     let proof = reader.verify_integrity(VerificationMode::Framing, |_| Ok(())).unwrap();
///     drop(reader);
///     let _ = proof.rows();
/// }
/// ```
pub struct VerifiedData<'a, R: ReadAt> {
    reader: &'a SSTableReader<R>,
    counts: Counts,
}
impl<R: ReadAt> VerifiedData<'_, R> {
    /// Number of independently decoded partitions.
    pub fn partitions(&self) -> u64 {
        self.counts.partitions
    }
    /// Framing rows, or clustered rows when full decoding is requested.
    pub fn rows(&self) -> usize {
        self.counts.rows
    }
    /// Stored `Data.db` bytes the pass read from the backing file and hashed.
    /// A completed pass reads every stored byte exactly once, so this equals
    /// the file length; it is what a caller reports as read I/O.
    pub fn raw_bytes(&self) -> u64 {
        self.counts.raw_bytes
    }
    /// Bind publication to the reader that actually performed the checks.
    pub fn belongs_to(&self, reader: &SSTableReader<R>) -> bool {
        std::ptr::eq(self.reader, reader)
    }
}
impl<R: ReadAt> std::fmt::Debug for VerifiedData<'_, R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.counts.fmt(f)
    }
}
/// Preserve digest-first refusal classification independently of parser failures.
#[derive(Debug)]
pub enum VerificationError {
    Digest(ferrosa_common::Error),
    Readback(ferrosa_common::Error),
}
impl std::fmt::Display for VerificationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Digest(e) | Self::Readback(e) => e.fmt(f),
        }
    }
}
impl std::error::Error for VerificationError {}

use std::cell::RefCell;
const REWIND_BYTES: usize = 19;
const RAW_CHUNK_BYTES: usize = 64 * 1024;

/// The only raw input for a verification attempt. It never seeks backwards.
struct PhysicalStream<'a, R> {
    data: &'a R,
    len: u64,
    state: RefCell<PhysicalState>,
}
struct PhysicalState {
    pos: u64,
    digest: checksum::DigestCrc32,
    scratch: Vec<u8>,
}
impl<R: ReadAt> PhysicalStream<'_, R> {
    fn new(data: &R, len: u64) -> PhysicalStream<'_, R> {
        PhysicalStream {
            data,
            len,
            state: RefCell::new(PhysicalState {
                pos: 0,
                digest: checksum::DigestCrc32::new(),
                scratch: vec![0; RAW_CHUNK_BYTES],
            }),
        }
    }
    fn advance(&self, state: &mut PhysicalState, end: u64) -> Result<()> {
        while state.pos < end {
            let want = (end - state.pos).min(state.scratch.len() as u64) as usize;
            let n = read_retry(self.data, &mut state.scratch[..want], state.pos)?;
            if n == 0 {
                return Err(unexpected_eof());
            }
            state.digest.update(&state.scratch[..n]);
            state.pos += n as u64;
        }
        Ok(())
    }
    fn finish(&self, expected: u32) -> Result<()> {
        let mut state = self.state.borrow_mut();
        self.advance(&mut state, self.len)?;
        // Catch an appended tail without hashing a producer/cache copy.
        let mut tail = [0];
        if read_retry(self.data, &mut tail, self.len)? != 0 {
            return Err(ferrosa_common::Error::InvalidData(
                "Data.db grew during verification".into(),
            ));
        }
        let actual = state.digest.clone().finalize();
        if actual != expected {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "Digest.crc32 mismatch: expected {expected:#010x}, computed {actual:#010x}"
            )));
        }
        Ok(())
    }
}
fn read_retry<R: ReadAt>(data: &R, out: &mut [u8], offset: u64) -> Result<usize> {
    loop {
        match data.read_at(out, offset) {
            Err(ref err) if matches!(err.kind(), ferrosa_common::ErrorKind::Io(e) if e.kind() == std::io::ErrorKind::Interrupted) => {
                continue
            }
            result => return result,
        }
    }
}
fn unexpected_eof() -> ferrosa_common::Error {
    ferrosa_common::Error::Io(std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "Data.db ended during independent verification",
    ))
}
impl<R: ReadAt> ReadAt for PhysicalStream<'_, R> {
    fn len(&self) -> Result<u64> {
        Ok(self.len)
    }
    fn read_at(&self, out: &mut [u8], offset: u64) -> Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let mut state = self.state.borrow_mut();
        if offset < state.pos {
            return Err(ferrosa_common::Error::InvalidData(
                "verification attempted a raw reread".into(),
            ));
        }
        self.advance(&mut state, offset.min(self.len))?;
        let want = self.len.saturating_sub(offset).min(out.len() as u64) as usize;
        let mut done = 0;
        while done < want {
            let n = read_retry(self.data, &mut out[done..want], state.pos)?;
            if n == 0 {
                return Err(unexpected_eof());
            }
            state.digest.update(&out[done..done + n]);
            state.pos += n as u64;
            done += n;
        }
        Ok(done)
    }
}

/// Task-private decode buffers; shared payloads are never mutated or admitted here.
struct StreamState {
    index: usize,
    start: u64,
    input: Vec<u8>,
    output: Vec<u8>,
    history: [u8; REWIND_BYTES],
    history_len: usize,
}
impl StreamState {
    fn retain_tail(&mut self) {
        let n = self.output.len().min(REWIND_BYTES);
        let keep = self.history_len.min(REWIND_BYTES - n);
        self.history
            .copy_within(self.history_len - keep..self.history_len, 0);
        self.history[keep..keep + n].copy_from_slice(&self.output[self.output.len() - n..]);
        self.history_len = keep + n;
    }
}
struct VerificationSource<'a, R> {
    physical: PhysicalStream<'a, R>,
    compression: Option<&'a CompressionInfo>,
    crc: Option<&'a ChunkCrcTable>,
    len: u64,
    chunk_size: usize,
    state: RefCell<StreamState>,
}
impl<'a, R: ReadAt> VerificationSource<'a, R> {
    fn new(
        data: &'a R,
        file_len: u64,
        compression: Option<&'a CompressionInfo>,
        crc: Option<&'a ChunkCrcTable>,
    ) -> Result<Self> {
        let chunk_size = compression
            .map(|ci| ci.chunk_length)
            .or_else(|| crc.map(|table| table.chunk_size as usize))
            .unwrap_or(RAW_CHUNK_BYTES);
        // Match the writer's maximum working-unit bound, independent of file length.
        if chunk_size == 0 || chunk_size > 1024 * 1024 * 1024 {
            return Err(ferrosa_common::Error::InvalidData(
                "invalid verification chunk bound".into(),
            ));
        }
        if let Some(table) = crc {
            if table.expected_chunk_count(file_len) != table.crcs.len() as u64 {
                return Err(ferrosa_common::Error::InvalidData(
                    "CRC.db chunk count mismatch".into(),
                ));
            }
        }
        Ok(Self {
            physical: PhysicalStream::new(data, file_len),
            compression,
            crc,
            len: compression.map_or(file_len, |ci| ci.data_length),
            chunk_size,
            state: RefCell::new(StreamState {
                index: 0,
                start: 0,
                input: Vec::new(),
                output: Vec::new(),
                history: [0; REWIND_BYTES],
                history_len: 0,
            }),
        })
    }
    fn load_next(&self, state: &mut StreamState) -> Result<()> {
        state.retain_tail();
        state.start += state.output.len() as u64;
        if state.start >= self.len {
            return Err(unexpected_eof());
        }
        if let Some(ci) = self.compression {
            let (_, extent) = compressed_chunk_extent(ci, self.physical.len, state.index)?;
            let bound = ci
                .compression
                .compress_bound(ci.chunk_length)
                .checked_add(4)
                .ok_or_else(|| {
                    ferrosa_common::Error::InvalidData(
                        "compressed verification bound overflow".into(),
                    )
                })?;
            if extent > bound {
                return Err(ferrosa_common::Error::InvalidData(
                    "invalid compressed verification chunk bound".into(),
                ));
            }
            read_compressed_chunk_into(
                &self.physical,
                ci,
                self.physical.len,
                state.index,
                &mut state.input,
                &mut state.output,
            )?;
        } else {
            let want = (self.len - state.start).min(self.chunk_size as u64) as usize;
            state.output.resize(want, 0);
            self.physical
                .read_exact_at(&mut state.output, state.start)?;
            if let Some(table) = self.crc {
                if table.crcs.get(state.index).copied() != Some(crc32fast::hash(&state.output)) {
                    return Err(ferrosa_common::Error::InvalidData(
                        "CRC.db mismatch during verification".into(),
                    ));
                }
            }
        }
        let expected = (self.len - state.start).min(self.chunk_size as u64) as usize;
        if state.output.len() != expected {
            return Err(ferrosa_common::Error::InvalidData(
                "decompressed chunk length mismatch".into(),
            ));
        }
        state.index += 1;
        Ok(())
    }
}
impl<R: ReadAt> ReadAt for VerificationSource<'_, R> {
    fn len(&self) -> Result<u64> {
        Ok(self.len)
    }
    fn read_at(&self, out: &mut [u8], offset: u64) -> Result<usize> {
        let want = self.len.saturating_sub(offset).min(out.len() as u64) as usize;
        let mut state = self.state.borrow_mut();
        let mut done = 0;
        while done < want {
            let pos = offset + done as u64;
            if pos < state.start {
                let distance = state.start - pos;
                if distance > state.history_len as u64 {
                    return Err(ferrosa_common::Error::InvalidData(
                        "verification parser exceeded bounded rewind".into(),
                    ));
                }
                let n = (distance as usize).min(want - done);
                let begin = state.history_len - distance as usize;
                out[done..done + n].copy_from_slice(&state.history[begin..begin + n]);
                done += n;
            } else if pos >= state.start + state.output.len() as u64 {
                self.load_next(&mut state)?;
            } else {
                let within = (pos - state.start) as usize;
                let n = (state.output.len() - within).min(want - done);
                out[done..done + n].copy_from_slice(&state.output[within..within + n]);
                done += n;
            }
        }
        Ok(done)
    }
}

fn scan_framing<R: ReadAt>(
    parser: &mut DataReader<'_, R>,
    check: &mut impl FnMut(VerificationEvent) -> Result<()>,
) -> Result<Counts> {
    let mut counts = Counts::default();
    while let Some((_, rows)) = parser.read_partition_count()? {
        check(VerificationEvent::Partition)?;
        counts.partitions += 1;
        counts.rows += rows as usize;
    }
    Ok(counts)
}

fn scan_rows<R: ReadAt>(
    parser: &mut DataReader<'_, R>,
    check: &mut impl FnMut(VerificationEvent) -> Result<()>,
) -> Result<Counts> {
    let mut counts = Counts::default();
    let mut row = crate::types::Row {
        clustering: Vec::new(),
        cells: Vec::new(),
        deletion: crate::types::DeletionTime::LIVE,
        primary_key_liveness: crate::types::LivenessInfo::NONE,
    };
    while parser.read_partition_header_only()?.is_some() {
        check(VerificationEvent::Partition)?;
        counts.partitions += 1;
        while parser.read_next_clustered_row_into(&mut row)? {
            check(VerificationEvent::Row)?;
            counts.rows += 1;
        }
    }
    Ok(counts)
}

impl<R: ReadAt> SSTableReader<R> {
    /// Independently hash raw stored bytes and validate framing or full row decoding
    /// in a single forward pass. No shared chunk-cache entries satisfy this gate.
    pub fn verify_integrity(
        &self,
        mode: VerificationMode,
        mut check: impl FnMut(VerificationEvent) -> Result<()>,
    ) -> std::result::Result<VerifiedData<'_, R>, VerificationError> {
        let expected = self.digest.ok_or_else(|| {
            VerificationError::Digest(ferrosa_common::Error::InvalidData(
                "independent verification requires Digest.crc32".into(),
            ))
        })?;
        if let Some(file) = &self.fnf {
            return self.verify_fnf_integrity(file, expected, mode, check);
        }
        self.data
            .with_read_session(|data| {
                let source = match VerificationSource::new(
                    data,
                    self.data_len,
                    self.compression_info.as_ref(),
                    self.crc_table.as_ref(),
                ) {
                    Ok(source) => source,
                    Err(e) => {
                        return Ok((
                            Counts::default(),
                            PhysicalStream::new(data, self.data_len).finish(expected),
                            Err(e),
                        ))
                    }
                };
                let mut parser = DataReader::new(&source, &self.stored, 0);
                let parsed = match mode {
                    VerificationMode::Framing => scan_framing(&mut parser, &mut check),
                    VerificationMode::DecodeRows => scan_rows(&mut parser, &mut check),
                };
                let (counts, parsed) = match parsed {
                    Ok(counts) => (counts, Ok(())),
                    Err(error) => (Counts::default(), Err(error)),
                };
                // Preserve the former digest-before-framing failure priority.
                let digest = source.physical.finish(expected);
                let counts = Counts {
                    raw_bytes: source.physical.state.borrow().pos,
                    ..counts
                };
                Ok((counts, digest, parsed))
            })
            .map_err(VerificationError::Digest)
            .and_then(|(counts, digest, parsed)| {
                digest.map_err(VerificationError::Digest)?;
                parsed.map_err(VerificationError::Readback)?;
                Ok(VerifiedData {
                    reader: self,
                    counts,
                })
            })
    }
}

impl<R: ReadAt> SSTableReader<R> {
    /// The `fnf` form of [`Self::verify_integrity`]: one pass hashes the
    /// stored file against the digest, a second decodes every partition from
    /// frames whose CRC32C is checked as they are read. Two passes over the
    /// file, where BTI needs one.
    fn verify_fnf_integrity(
        &self,
        file: &fnf_source::FnfFile,
        expected: u32,
        mode: VerificationMode,
        mut check: impl FnMut(VerificationEvent) -> Result<()>,
    ) -> std::result::Result<VerifiedData<'_, R>, VerificationError> {
        self.data
            .with_read_session(|data| {
                let digest = PhysicalStream::new(data, file.physical_len).finish(expected);
                let source = fnf_source::FnfData::new(data, file, None);
                let mut parser = DataReader::new(&source, &self.stored, 0);
                let parsed = match mode {
                    VerificationMode::Framing => scan_framing(&mut parser, &mut check),
                    VerificationMode::DecodeRows => scan_rows(&mut parser, &mut check),
                };
                Ok((digest, parsed))
            })
            .map_err(VerificationError::Digest)
            .and_then(|(digest, parsed)| {
                digest.map_err(VerificationError::Digest)?;
                let counts = parsed.map_err(VerificationError::Readback)?;
                Ok(VerifiedData {
                    reader: self,
                    counts: Counts {
                        raw_bytes: file.physical_len,
                        ..counts
                    },
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct ShortReader {
        bytes: Vec<u8>,
        ranges: RefCell<Vec<std::ops::Range<u64>>>,
        interrupt: std::cell::Cell<bool>,
    }
    impl ReadAt for ShortReader {
        fn len(&self) -> Result<u64> {
            Ok(self.bytes.len() as u64)
        }
        fn read_at(&self, out: &mut [u8], offset: u64) -> Result<usize> {
            if self.interrupt.replace(false) {
                return Err(ferrosa_common::Error::Io(std::io::Error::from(
                    std::io::ErrorKind::Interrupted,
                )));
            }
            let want = out.len().min(7);
            let n = self.bytes.read_at(&mut out[..want], offset)?;
            if n > 0 {
                self.ranges.borrow_mut().push(offset..offset + n as u64);
            }
            Ok(n)
        }
    }
    #[test]
    fn short_reads_interruption_and_skips_cover_raw_bytes_exactly_once() {
        let data = ShortReader {
            bytes: (0..200_000).map(|i| (i % 251) as u8).collect(),
            ranges: RefCell::new(Vec::new()),
            interrupt: std::cell::Cell::new(true),
        };
        let source = VerificationSource::new(&data, data.len().unwrap(), None, None).unwrap();
        let mut got = [0; 19];
        source.read_exact_at(&mut got, 65540).unwrap();
        assert_eq!(&got, &data.bytes[65540..65559]);
        source.read_exact_at(&mut got, 65536 - 19).unwrap();
        assert_eq!(&got, &data.bytes[65536 - 19..65536]);
        assert!(
            source.read_exact_at(&mut [0], 0).is_err(),
            "out-of-window rewinds must not fall back to disk"
        );
        source
            .physical
            .finish(checksum::digest_bytes(&data.bytes))
            .unwrap();
        let mut frontier = 0;
        for range in data.ranges.borrow().iter() {
            assert_eq!(range.start, frontier);
            frontier = range.end;
        }
        assert_eq!(frontier, data.bytes.len() as u64);
    }
    #[test]
    fn malformed_legacy_probe_replays_maximum_nineteen_bytes_without_disk_reread() {
        let bytes = vec![
            0, 0, 0x80, 0x04, 0, 0xff, 0, 0, 0, 0, 0, 0, 0, 1, 0xff, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let table = ChunkCrcTable {
            chunk_size: 1,
            crcs: bytes.iter().map(|byte| crc32fast::hash(&[*byte])).collect(),
        };
        let data = ShortReader {
            bytes,
            ranges: RefCell::new(Vec::new()),
            interrupt: std::cell::Cell::new(false),
        };
        let source = VerificationSource::new(&data, 23, None, Some(&table)).unwrap();
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 0,
            min_local_deletion_time: 0,
            min_ttl: 0,
            max_timestamp: 0,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: Vec::new(),
            static_columns: Vec::new(),
            regular_columns: Vec::new(),
        };
        let mut parser = DataReader::new(&source, &header, 0);
        let (_, rows) = parser.read_partition_count().unwrap().unwrap();
        assert_eq!(rows, 1);
        assert_eq!(parser.position(), 15);
        assert!(
            parser.read_partition_count().is_err(),
            "remaining malformed framing must still fail"
        );
        source
            .physical
            .finish(checksum::digest_bytes(&data.bytes))
            .unwrap();
        let ranges = data.ranges.borrow();
        assert_eq!(ranges.len(), 23);
        for (i, range) in ranges.iter().enumerate() {
            assert_eq!(range, &(i as u64..i as u64 + 1));
        }
    }

    #[test]
    fn truncated_or_appended_source_cannot_finish_verified() {
        let source = ShortReader {
            bytes: vec![1; 10],
            ranges: RefCell::new(Vec::new()),
            interrupt: std::cell::Cell::new(false),
        };
        assert!(PhysicalStream::new(&source, 11).finish(0).is_err());
        assert!(PhysicalStream::new(&source, 9).finish(0).is_err());
    }
}

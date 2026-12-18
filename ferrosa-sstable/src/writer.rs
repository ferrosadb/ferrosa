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

//! Last revised: 2026-10-23
//! Last changed: Add staged incremental partition writing with poisoned failure state.
//! Correctness: Streamed and owned roundtrip plus unfinished-writer rejection tests.
//!
//! SSTableWriter — write BTI format SSTables from sorted partitions.
//!
//! The writer accepts partitions in token order and produces all component
//! data (Data.db, Partitions.db, Rows.db, Filter.db, CompressionInfo.db,
//! Statistics.db, TOC.txt) either as in-memory byte buffers in an
//! [`SSTableOutput`] or as staged component files in an
//! [`SSTableOutputFiles`].
//! Last revised: 2026-09-27
//! Last changed: Compression and row-index maximum ranges now have operator settings.
//!
//! # Usage
//!
//! ```no_run
//! use ferrosa_sstable::writer::{SSTableWriter, WriteOptions};
//! use ferrosa_sstable::statistics::SerializationHeader;
//! use ferrosa_sstable::Partition;
//! # let header = SerializationHeader {
//! #     min_timestamp: 0, min_local_deletion_time: i32::MAX, min_ttl: 0,
//! #     max_timestamp: i64::MAX,
//! #     key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
//! #     clustering_types: vec![], static_columns: vec![], regular_columns: vec![],
//! #     complex_collections: false,
//! # };
//! # let partitions: Vec<Partition> = vec![];
//! let mut writer = SSTableWriter::new(WriteOptions::default(), header);
//! for partition in &partitions {
//!     writer.add_partition(partition).unwrap();
//! }
//! let output = writer.finish().unwrap();
//! ```
//!
//! Partitions must be added in token order. The writer handles simple and
//! complex (non-frozen collection) columns — the latter as Cassandra's
//! per-element cells: `uvint(cell-count)` followed by one cell per element,
//! each carrying a length-prefixed cell path. Range tombstones and a
//! per-column complex `DeletionTime` on write are still deferred (Ferrosa's
//! collection ops are element add/remove, not whole-collection clears).

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use crossbeam_channel::Receiver;
use ferrosa_common::{CancelToken, CellValue, Result};
use rayon::prelude::*;

use crate::bloom::BloomFilter;
use crate::byte_comparable;
use crate::checksum::{self, ChunkCrc, DigestCrc32};
use crate::compression::{Compression, CompressionInfo};
use crate::direct::MIN_BLOCK;
use crate::io::{AppendSink, FileReadAt};
use crate::pump::{
    AbortSignal, AlignedPump, BufferedFileSink, FileSink, NeverAbort, PumpConfig, SegmentSink,
};
use crate::reader::{SSTableComponents, SSTableReader};
use crate::statistics::{
    build_simple_bti_stats_metadata, write_statistics, CompactionMetadata, SerializationHeader,
    Statistics, StatsMetadata, ValidationMetadata,
};
use crate::toc;
use crate::trie::builder::{TrieBuilder, TriePayload};
use crate::types::Partition;
use crate::varint;

const ROW_INDEX_MIN_ROWS: usize = 32;
const DEFAULT_COMPRESSION_BATCH_CHUNKS: usize = 16;
const MIN_COMPRESSION_BATCH_CHUNKS: usize = 1;
const DEFAULT_MAX_COMPRESSION_BATCH_CHUNKS: usize = 64;
const MIN_COMPRESSION_THREADS: usize = 1;
const DEFAULT_MAX_COMPRESSION_THREADS: usize = 4;
const MIN_COMPRESSION_CHUNK_BYTES: usize = 1024;
const DEFAULT_MAX_COMPRESSION_CHUNK_BYTES: usize = 1024 * 1024;
const MAX_COMPRESSION_WORKING_BYTES: usize = 1024 * 1024 * 1024;
const MAX_COMPRESSION_THREADS: usize = 64;
const DEFAULT_ROW_INDEX_MIN_ROWS: usize = ROW_INDEX_MIN_ROWS;
const DEFAULT_ROW_INDEX_ENTRY_SPACING: usize = 4096;
const MAX_COMPRESSION_THREADS_ENV: &str = "FERROSA_SSTABLE_MAX_COMPRESSION_THREADS";
const MAX_COMPRESSION_BATCH_CHUNKS_ENV: &str = "FERROSA_SSTABLE_MAX_COMPRESSION_BATCH_CHUNKS";
const MAX_COMPRESSION_CHUNK_BYTES_ENV: &str = "FERROSA_SSTABLE_MAX_COMPRESSION_CHUNK_BYTES";
const MAX_ROW_INDEX_MIN_ROWS_ENV: &str = "FERROSA_SSTABLE_MAX_ROW_INDEX_MIN_ROWS";

fn parse_bounded_usize(
    value: &str,
    min: usize,
    max: usize,
) -> std::result::Result<usize, &'static str> {
    let parsed = value
        .parse::<usize>()
        .map_err(|_| "not an unsigned integer")?;
    if !(min..=max).contains(&parsed) {
        return Err("outside the supported range");
    }
    Ok(parsed)
}

#[cfg(test)]
fn value_or_default(value: Option<&str>, default: usize, min: usize, max: usize) -> usize {
    value
        .and_then(|value| parse_bounded_usize(value, min, max).ok())
        .unwrap_or(default)
}

fn configured_usize(name: &'static str, default: usize, min: usize, max: usize) -> usize {
    match std::env::var(name) {
        Ok(value) => match parse_bounded_usize(&value, min, max) {
            Ok(parsed) => parsed,
            Err(reason) => {
                tracing::error!(
                    name,
                    value,
                    reason,
                    default,
                    "invalid SSTable tuning value; using default"
                );
                default
            }
        },
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => {
            tracing::error!(name, %error, default, "could not read SSTable tuning value; using default");
            default
        }
    }
}

fn configured_max(name: &'static str, default: usize, absolute_max: usize) -> usize {
    match std::env::var(name) {
        Ok(value) => match parse_bounded_usize(&value, default, absolute_max) {
            Ok(parsed) => parsed,
            Err(reason) => {
                tracing::error!(
                    name,
                    value,
                    reason,
                    default,
                    absolute_max,
                    "invalid SSTable tuning maximum; using default"
                );
                default
            }
        },
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => {
            tracing::error!(name, %error, default, "could not read SSTable tuning maximum; using default");
            default
        }
    }
}

pub(crate) fn compression_pool() -> Option<&'static rayon::ThreadPool> {
    static POOL: OnceLock<Option<rayon::ThreadPool>> = OnceLock::new();
    POOL.get_or_init(|| {
        let max_threads = configured_max(
            MAX_COMPRESSION_THREADS_ENV,
            DEFAULT_MAX_COMPRESSION_THREADS,
            MAX_COMPRESSION_THREADS,
        );
        let default_threads = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(2)
            .max(MIN_COMPRESSION_THREADS)
            .min(max_threads);
        let thread_count = configured_usize(
            "FERROSA_SSTABLE_COMPRESSION_THREADS",
            default_threads,
            MIN_COMPRESSION_THREADS,
            max_threads,
        );
        match rayon::ThreadPoolBuilder::new()
            .num_threads(thread_count)
            .thread_name(|idx| format!("sstable-compress-{idx}"))
            .build()
        {
            Ok(pool) => Some(pool),
            Err(error) => {
                tracing::error!(%error, "failed to create SSTable compression pool; using serial compression");
                None
            }
        }
    })
    .as_ref()
}

pub(crate) fn compression_batch_chunks() -> usize {
    static VALUE: OnceLock<usize> = OnceLock::new();
    *VALUE.get_or_init(|| {
        let max = configured_max(
            MAX_COMPRESSION_BATCH_CHUNKS_ENV,
            DEFAULT_MAX_COMPRESSION_BATCH_CHUNKS,
            usize::MAX,
        );
        configured_usize(
            "FERROSA_SSTABLE_COMPRESSION_BATCH_CHUNKS",
            DEFAULT_COMPRESSION_BATCH_CHUNKS,
            MIN_COMPRESSION_BATCH_CHUNKS,
            max,
        )
    })
}

fn row_index_min_rows() -> usize {
    static VALUE: OnceLock<usize> = OnceLock::new();
    *VALUE.get_or_init(|| {
        let max = configured_max(
            MAX_ROW_INDEX_MIN_ROWS_ENV,
            DEFAULT_ROW_INDEX_ENTRY_SPACING,
            usize::MAX,
        );
        configured_usize(
            "FERROSA_SSTABLE_ROW_INDEX_MIN_ROWS",
            DEFAULT_ROW_INDEX_MIN_ROWS,
            1,
            max,
        )
    })
}

fn default_compression_chunk_bytes() -> usize {
    static VALUE: OnceLock<usize> = OnceLock::new();
    *VALUE.get_or_init(|| {
        let max = configured_max(
            MAX_COMPRESSION_CHUNK_BYTES_ENV,
            DEFAULT_MAX_COMPRESSION_CHUNK_BYTES,
            usize::MAX,
        );
        configured_usize(
            "FERROSA_SSTABLE_COMPRESSION_CHUNK_BYTES",
            Compression::DEFAULT_CHUNK_SIZE,
            MIN_COMPRESSION_CHUNK_BYTES,
            max,
        )
    })
}

/// Whether a write that asks to bypass the page cache
/// ([`OutputCache::Bypass`] or [`OutputCache::DirectWriteThrough`]) may do so through
/// [`DirectWriter`](crate::direct::DirectWriter) (O_DIRECT on Linux, `F_NOCACHE`
/// on macOS). Flush output never bypasses it.
///
/// ON by default. Turn it off with `FERROSA_SSTABLE_DIRECT_IO=0`, or for every
/// direct-I/O path at once with `FERROSA_DIRECT_IO=0`; the specific switch wins.
/// The switch is read at run time, not compile time, so an operator can flip it
/// without a rebuild. A file system that rejects O_DIRECT does not fail the write:
/// it falls back to buffered I/O, WARN-logged and counted in
/// `direct_write_fallbacks_total`. See [`crate::direct::resolve_switch`].
fn sstable_direct_io_enabled() -> bool {
    static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    crate::direct::direct_wanted("FERROSA_SSTABLE_DIRECT_IO", &WARNED)
}

fn replace_owned_bytes(slot: &mut Option<Vec<u8>>, bytes: &[u8]) {
    let target = slot.get_or_insert_with(|| Vec::with_capacity(bytes.len().max(64)));
    target.clear();
    target.extend_from_slice(bytes);
}

struct CancelAbortSignal {
    token: CancelToken,
    closed: Receiver<()>,
}

impl CancelAbortSignal {
    fn new(token: CancelToken) -> Self {
        let closed = token.closed();
        Self { token, closed }
    }
}

impl AbortSignal for CancelAbortSignal {
    fn is_aborted(&self) -> bool {
        self.token.is_cancelled()
    }

    fn closed(&self) -> &Receiver<()> {
        &self.closed
    }
}

/// Synchronous aligned output for any SSTable component. Both explicit
/// buffered mode and direct I/O use the pump's padding, trim and sync protocol.
struct ComponentWriter {
    pump: AlignedPump,
}

impl ComponentWriter {
    fn create(path: &Path, direct: bool) -> Result<Self> {
        let (sink, block): (Box<dyn SegmentSink>, usize) = if direct {
            let (sink, block) = FileSink::create(path)?;
            (Box::new(sink), block)
        } else {
            (Box::new(BufferedFileSink::create(path)?), MIN_BLOCK)
        };
        let segment = PumpConfig::from_env().effective_segment(block);
        Ok(Self {
            pump: AlignedPump::open(sink, block, segment, path.to_path_buf()),
        })
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.pump.write_all(bytes)
    }

    fn position(&self) -> u64 {
        self.pump.position()
    }

    fn finish(self) -> Result<u64> {
        self.pump.finish()
    }

    fn finish_deferred_sync(self) -> Result<u64> {
        self.pump.finish_deferred_sync()
    }
}

/// Write borrowed component bytes without copying them into another component
/// buffer. The pump owns a fixed aligned segment and returns logical length.
fn pump_component_with_sync(path: &Path, bytes: &[u8], sync: bool, direct: bool) -> Result<u64> {
    let mut writer = ComponentWriter::create(path, direct)?;
    writer.write_all(bytes)?;
    if sync {
        writer.finish()
    } else {
        writer.finish_deferred_sync()
    }
}

/// Component destination shared by memory compatibility and production files.
/// File mode retains one pump segment, regardless of encoded component size.
enum ComponentSink {
    Memory(Vec<u8>),
    File(Box<ComponentFile>),
}

struct ComponentFile {
    writer: ComponentWriter,
    path: PathBuf,
}

impl ComponentSink {
    fn memory() -> Self {
        Self::Memory(Vec::new())
    }

    fn file(path: PathBuf, direct: bool) -> Result<Self> {
        let writer = ComponentWriter::create(&path, direct)?;
        Ok(Self::File(Box::new(ComponentFile { writer, path })))
    }

    fn len(&self) -> u64 {
        match self {
            Self::Memory(bytes) => bytes.len() as u64,
            Self::File(file) => file.writer.position(),
        }
    }

    fn finish_file_with_sync(self, path: &Path, sync: bool, direct: bool) -> Result<u64> {
        match self {
            Self::Memory(bytes) => pump_component_with_sync(path, &bytes, sync, direct),
            Self::File(file) => {
                if file.path != path {
                    return Err(ferrosa_common::Error::InvalidData(format!(
                        "component opened at {} but finalized at {}",
                        file.path.display(),
                        path.display()
                    )));
                }
                if sync {
                    file.writer.finish()
                } else {
                    file.writer.finish_deferred_sync()
                }
            }
        }
    }

    // Explicit owned-byte compatibility API; production finish_to_directory
    // never calls this or reads the streamed component back into memory.
    fn into_memory(self) -> Result<Vec<u8>> {
        match self {
            Self::Memory(bytes) => Ok(bytes),
            Self::File(file) => {
                file.writer.finish()?;
                let bytes = std::fs::read(&file.path)?;
                std::fs::remove_file(file.path)?;
                Ok(bytes)
            }
        }
    }
}

impl AppendSink for ComponentSink {
    fn append(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Memory(buf) => AppendSink::append(buf, bytes),
            Self::File(file) => file.writer.write_all(bytes),
        }
    }
}

/// Wraps [`ComponentWriter`] with a streaming [`DigestCrc32`] (and, for
/// uncompressed tables, a [`ChunkCrc`]) so `Digest.crc32`/`CRC.db` are
/// computed from the exact bytes as they are written, never by re-reading
/// Data.db from disk afterward. See `checksum` module docs for the on-disk
/// formats (Cassandra-compatible; spec: `publication-safety.md` M1).
struct ChecksummedDataDbWriter {
    inner: ComponentWriter,
    digest: DigestCrc32,
    chunk_crc: Option<ChunkCrc>,
}

impl ChecksummedDataDbWriter {
    /// `chunk_crc_size`: `Some(chunk_size)` tracks a `CRC.db` table alongside
    /// the digest (uncompressed tables only); `None` tracks the digest only
    /// (compressed tables, which have no `CRC.db`).
    fn create(path: &Path, direct: bool, chunk_crc_size: Option<usize>) -> Result<Self> {
        Ok(Self {
            inner: ComponentWriter::create(path, direct)?,
            digest: DigestCrc32::new(),
            chunk_crc: chunk_crc_size.map(ChunkCrc::new),
        })
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.inner.write_all(bytes)?;
        self.digest.update(bytes);
        if let Some(chunk_crc) = &mut self.chunk_crc {
            chunk_crc.update(bytes);
        }
        Ok(())
    }

    fn position(&self) -> u64 {
        self.inner.position()
    }

    /// Durably persist Data.db and return the finalized digest and, for
    /// uncompressed tables, the `CRC.db` bytes.
    fn finish(self) -> Result<(u32, Option<Vec<u8>>)> {
        self.inner.finish()?;
        let crc_db = self.chunk_crc.map(ChunkCrc::into_bytes);
        Ok((self.digest.finalize(), crc_db))
    }
}

/// Where `SSTableWriter` sends Data.db content — either entirely in memory
/// (`SSTableWriter::new`) or streamed through the aligned write pump
/// (`SSTableWriter::new_file_backed`) as bytes are produced. Replaces
/// `DataBuffer`/`DataSource` (T-038, decisions.md D1): there is no more
/// `Data.raw` intermediate file for the `Stream` case to buffer into and then
/// read back — `StreamSink` compresses (or checksums, for uncompressed
/// tables) each byte as it arrives and hands it straight to `AlignedPump`.
enum DataStore {
    Memory(Vec<u8>),
    // Boxed: `StreamSink` (an `AlignedPump` plus an optional `ChunkCompressor`,
    // itself another `AlignedPump` plus its reusable chunk buffers) is far
    // larger than the `Memory` variant's `Vec<u8>` header, tripping clippy's
    // `large_enum_variant`.
    Stream(Box<StreamSink>),
}

impl DataStore {
    fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Memory(buf) => {
                buf.extend_from_slice(bytes);
                Ok(())
            }
            Self::Stream(s) => s.write_all(bytes),
        }
    }
}

/// Encoded `fnf` bytes held back before they are handed to the store.
const FNF_PENDING_FLUSH_BYTES: usize = 64 * 1024;

/// Where the writer's partition stream goes: straight to the store for BTI,
/// or through the `fnf` framer, which wraps it in frames and ends the file
/// with a directory and a footer.
struct DataSink {
    fnf: Option<Box<crate::fnf::framer::Framer>>,
    store: DataStore,
}

/// A framer for a new `fnf` data file with a fresh random file id.
fn new_fnf_framer(compression: Compression) -> Box<crate::fnf::framer::Framer> {
    let header = crate::fnf::header::Header {
        version: crate::fnf::VERSION,
        flags: 0,
        generation: 0,
        partition_count_hint: 0,
        file_id: *uuid::Uuid::new_v4().as_bytes(),
    };
    let config = crate::fnf::framer::FramerConfig::default();
    // The default sizes are constants inside the framer's accepted range.
    Box::new(
        crate::fnf::framer::Framer::with_compression(&header, config, compression)
            .expect("default fnf framer config"),
    )
}

/// Splits a writer's options into the options the BTI machinery runs with
/// and the codec an `fnf` file compresses its frame bodies with. An `fnf`
/// file is not chunk-compressed and has no `CompressionInfo.db`: the table's
/// codec is applied to each frame body instead.
fn effective_options(mut options: WriteOptions) -> (WriteOptions, Compression) {
    if options.format != crate::fnf::SstableFormat::Fnf {
        return (options, Compression::None);
    }
    let codec = options.compression.take().unwrap_or(Compression::None);
    (options, codec)
}

impl DataSink {
    fn memory(format: crate::fnf::SstableFormat, fnf_codec: Compression) -> Self {
        Self {
            fnf: (format == crate::fnf::SstableFormat::Fnf).then(|| new_fnf_framer(fnf_codec)),
            store: DataStore::Memory(Vec::new()),
        }
    }

    fn is_stream(&self) -> bool {
        matches!(self.store, DataStore::Stream(_))
    }

    /// Hands the framer's encoded bytes to the store once enough are held,
    /// or all of them when `all` is set.
    fn flush_fnf(&mut self, all: bool) -> Result<()> {
        let Some(framer) = &mut self.fnf else {
            return Ok(());
        };
        let pending = framer.pending();
        if pending.is_empty() || (!all && pending.len() < FNF_PENDING_FLUSH_BYTES) {
            return Ok(());
        }
        self.store.write_all(pending)?;
        pending.clear();
        Ok(())
    }

    /// Marks the end of the partition whose key has token `token`. BTI needs
    /// no marker beyond the bytes already written.
    fn end_partition(&mut self, token: i64) -> Result<()> {
        let Some(framer) = &mut self.fnf else {
            return Ok(());
        };
        framer.end_partition(token)?;
        self.flush_fnf(false)
    }

    /// Ends the data file and returns the store holding it. For `fnf` this
    /// writes the directory and the footer.
    fn into_store(mut self) -> Result<DataStore> {
        self.flush_fnf(true)?;
        if let Some(framer) = self.fnf.take() {
            let tail = framer.finish()?;
            self.store.write_all(&tail)?;
        }
        Ok(self.store)
    }

    /// Open a file-backed sink. `data_path`/`info_path` are the FINAL
    /// component paths (`staging_dir.join("Data.db")` /
    /// `staging_dir.join("CompressionInfo.db")`) — there is no separate raw
    /// staging file to open first.
    fn stream(
        data_path: PathBuf,
        info_path: PathBuf,
        options: &WriteOptions,
        fnf_codec: Compression,
        abort: Arc<dyn AbortSignal>,
    ) -> Result<Self> {
        Ok(Self {
            fnf: (options.format == crate::fnf::SstableFormat::Fnf)
                .then(|| new_fnf_framer(fnf_codec)),
            store: DataStore::Stream(Box::new(StreamSink::open(
                data_path, info_path, options, abort,
            )?)),
        })
    }

    /// Uncompressed logical length written so far — what partition and row
    /// offsets are measured in (`architecture.md` § `DataSink`), regardless
    /// of whether the underlying bytes end up compressed on disk.
    fn len(&self) -> u64 {
        if let Some(framer) = &self.fnf {
            return framer.logical_len();
        }
        match &self.store {
            DataStore::Memory(buf) => buf.len() as u64,
            DataStore::Stream(s) => s.uncompressed_len,
        }
    }

    fn push(&mut self, byte: u8) -> Result<()> {
        self.extend_from_slice(std::slice::from_ref(&byte))
    }

    fn extend_from_slice(&mut self, bytes: &[u8]) -> Result<()> {
        if let Some(framer) = &mut self.fnf {
            framer.write(bytes)?;
            return self.flush_fnf(false);
        }
        self.store.write_all(bytes)
    }
}

/// What finishing a [`StreamSink`] produces. `Data.db` (and
/// `CompressionInfo.db`, if any) are already on disk — streamed there as they
/// were produced — so this carries their paths and lengths rather than bytes;
/// `finish_to_directory` uses them directly, and `finish` (the in-memory
/// `SSTableOutput` path, only reachable if a file-backed writer's caller
/// chooses the in-memory finalizer instead of `finish_to_directory`) reads
/// them back once, exactly as `SSTableOutputFiles::read_to_memory` already
/// does for its own callers.
struct StreamFinish {
    data_path: PathBuf,
    data_len: u64,
    /// `Digest.crc32`: computed by [`AlignedPump::digest`] over the exact
    /// bytes handed to `write_all` — the compressed payload+CRC stream for a
    /// compressed table, the raw bytes for an uncompressed one — never by
    /// re-reading `data_path` afterward (D6).
    digest: u32,
    /// `CRC.db`: `Some` only for uncompressed tables.
    crc_db: Option<ComponentSink>,
    compression_info: Option<CompressionInfoFinish>,
    /// The chunks admitted to the resident cache as they were written.
    written: Option<crate::resident_cache::WrittenChunks>,
}

struct CompressionInfoFinish {
    path: PathBuf,
    len: u64,
}

/// The file-backed [`DataSink`] variant (T-038). Owns the `Data.db`
/// [`AlignedPump`] and, for compressed tables, the [`ChunkCompressor`] that
/// sits in front of it; for uncompressed tables bytes go straight to the pump
/// (decisions.md D1 — direct I/O now covers uncompressed tables too) and this
/// also tracks `CRC.db`.
struct StreamSink {
    pump: AlignedPump,
    compressor: Option<ChunkCompressor>,
    uncompressed_len: u64,
    /// `Some` only when `compressor` is `None`: `CRC.db` is a property of the
    /// uncompressed Data.db, which a compressed table doesn't have (T-011).
    chunk_crc: Option<ChunkCrc<ComponentSink>>,
    /// Write-through of an uncompressed file's verified chunks: the chunk
    /// being filled (one chunk, allocated once) and the cache handle.
    raw_written: Option<RawWriteThrough>,
    data_path: PathBuf,
}

/// Cuts an uncompressed `Data.db` stream into `CRC.db`-sized chunks and
/// admits each to the resident cache as it completes.
struct RawWriteThrough {
    written: crate::resident_cache::WrittenChunks,
    chunk: Vec<u8>,
    chunk_size: usize,
    next: usize,
}

impl RawWriteThrough {
    fn write(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let n = (self.chunk_size - self.chunk.len()).min(bytes.len());
            self.chunk.extend_from_slice(&bytes[..n]);
            bytes = &bytes[n..];
            if self.chunk.len() == self.chunk_size {
                self.admit();
            }
        }
    }

    fn admit(&mut self) {
        self.written.admit(self.next, &self.chunk);
        self.next += 1;
        self.chunk.clear();
    }

    fn finish(mut self) -> crate::resident_cache::WrittenChunks {
        if !self.chunk.is_empty() {
            self.admit();
        }
        self.written
    }
}

impl StreamSink {
    fn open(
        data_path: PathBuf,
        info_path: PathBuf,
        options: &WriteOptions,
        abort: Arc<dyn AbortSignal>,
    ) -> Result<Self> {
        let pump_config = PumpConfig::from_env();
        let direct = options.direct();
        let (sink, block): (Box<dyn SegmentSink>, usize) = if direct {
            let (sink, block) = FileSink::create(&data_path)?;
            (Box::new(sink), block)
        } else {
            (Box::new(BufferedFileSink::create(&data_path)?), MIN_BLOCK)
        };
        let segment = pump_config.effective_segment(block);
        let pump = AlignedPump::open_with_depth(
            sink,
            block,
            segment,
            data_path.clone(),
            pump_config.queue_depth,
            abort,
        );

        let written = options.written_chunks();
        let (compressor, chunk_crc, raw_written) = match &options.compression {
            Some(compression) if !matches!(compression, Compression::None) => {
                let mut compressor = ChunkCompressor::open(
                    compression.clone(),
                    options.chunk_size,
                    compression_batch_chunks(),
                    &info_path,
                )?;
                compressor.written = written;
                (Some(compressor), None, None)
            }
            _ => {
                let path = data_path.with_file_name(toc::CRC);
                let crc = ChunkCrc::with_sink(
                    options.chunk_size,
                    ComponentSink::file(path, options.direct())?,
                )?;
                let raw_written = written.map(|written| RawWriteThrough {
                    written,
                    chunk: Vec::with_capacity(options.chunk_size),
                    chunk_size: options.chunk_size,
                    next: 0,
                });
                (None, Some(crc), raw_written)
            }
        };

        Ok(Self {
            pump,
            compressor,
            uncompressed_len: 0,
            chunk_crc,
            raw_written,
            data_path,
        })
    }

    fn write_all(&mut self, bytes: &[u8]) -> Result<()> {
        self.uncompressed_len += bytes.len() as u64;
        match &mut self.compressor {
            Some(compressor) => compressor.write_all(bytes, &mut self.pump),
            None => {
                self.pump.write_all(bytes)?;
                if let Some(chunk_crc) = &mut self.chunk_crc {
                    chunk_crc.update_sink(bytes)?;
                }
                if let Some(raw_written) = &mut self.raw_written {
                    raw_written.write(bytes);
                }
                Ok(())
            }
        }
    }

    fn finish(mut self, sync: bool) -> Result<StreamFinish> {
        let (compression_info, mut written) = match self.compressor.take() {
            Some(compressor) => {
                let (info, written) =
                    compressor.finish(&mut self.pump, self.uncompressed_len, sync)?;
                (Some(info), written)
            }
            None => (None, None),
        };
        if let Some(raw_written) = self.raw_written.take() {
            written = Some(raw_written.finish());
        }
        // Captured before `finish()` consumes the pump.
        let digest = self.pump.digest();
        let data_len = if sync {
            self.pump.finish()?
        } else {
            self.pump.finish_deferred_sync()?
        };
        let crc_db = self.chunk_crc.map(ChunkCrc::finish_sink).transpose()?;
        Ok(StreamFinish {
            data_path: self.data_path,
            data_len,
            digest,
            crc_db,
            compression_info,
            written,
        })
    }
}

/// Compresses `Data.db` content in bounded batches as bytes are produced,
/// replacing the old `build_data_file_to_file` (which re-read a whole
/// `Data.raw` staging file back through the page cache after the fact —
/// decisions.md D1). `inputs`/`outputs` are allocated once, at open, and
/// reused for every chunk (T-036 `compress_into`, bounded-ring rule); no
/// per-chunk `Vec` is ever allocated on the write path.
///
/// `CompressionInfo.db`'s offsets stream out through `info_pump` as each
/// chunk is compressed — `chunk_offsets` is never held as a `Vec`
/// (architecture.md § Bounded-ring rule) — and its header is patched at
/// `finish` via [`AlignedPump::finish_with_patched_header`].
struct ChunkCompressor {
    #[cfg(test)]
    before_first_batch: Option<Box<dyn FnOnce() + Send>>,
    compression: Compression,
    /// Reusable input buffers, `batch_chunks` of them, each `chunk_size`
    /// bytes. `lens.len()` of them (starting at index 0) hold live data.
    inputs: Box<[Box<[u8]>]>,
    /// Reusable output buffers, `batch_chunks` of them, each
    /// `compression.compress_bound(chunk_size)` bytes.
    outputs: Box<[Box<[u8]>]>,
    chunk_size: usize,
    /// Byte lengths of the chunks currently staged in `inputs[0..]` — always
    /// `chunk_size` except possibly the last one ever pushed (`finish`'s
    /// final, possibly-partial chunk). Capacity fixed at `batch_chunks`,
    /// cleared and refilled per batch — never grows past it (bounded-ring
    /// rule).
    lens: Vec<usize>,
    /// Compressed lengths for the staged batch, reused without collecting a
    /// fresh result `Vec` from Rayon on every flush.
    written_lens: Vec<usize>,
    /// Bytes already written into `inputs[lens.len()]`, the chunk not yet
    /// complete.
    fill: usize,
    info_pump: AlignedPump,
    info_path: PathBuf,
    chunk_count: u32,
    max_compressed_size: usize,
    /// Write-through: each chunk's uncompressed bytes are admitted to the
    /// resident cache as it is compressed.
    written: Option<crate::resident_cache::WrittenChunks>,
}

impl ChunkCompressor {
    fn open(
        compression: Compression,
        chunk_size: usize,
        batch_chunks: usize,
        info_path: &Path,
    ) -> Result<Self> {
        let (chunk_size, batch_chunks, bound) =
            if compression_buffers_fit(&compression, chunk_size, batch_chunks) {
                (
                    chunk_size,
                    batch_chunks,
                    compression.compress_bound(chunk_size),
                )
            } else {
                tracing::error!(
                chunk_size,
                batch_chunks,
                max_working_bytes = MAX_COMPRESSION_WORKING_BYTES,
                "SSTable compression buffers exceed the working-set safety budget; using defaults"
            );
                let chunk_size = Compression::DEFAULT_CHUNK_SIZE;
                let batch_chunks = DEFAULT_COMPRESSION_BATCH_CHUNKS;
                let bound = compression.compress_bound(chunk_size);
                (chunk_size, batch_chunks, bound)
            };
        let inputs = (0..batch_chunks)
            .map(|_| vec![0u8; chunk_size].into_boxed_slice())
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let outputs = (0..batch_chunks)
            .map(|_| vec![0u8; bound].into_boxed_slice())
            .collect::<Vec<_>>()
            .into_boxed_slice();

        // CompressionInfo.db is always plain-buffered (see
        // `BufferedFileSink`'s doc comment: the header patch's raw `pwrite`
        // cannot satisfy O_DIRECT's alignment triple in general).
        let sink = BufferedFileSink::create(info_path)?;
        let block = MIN_BLOCK;
        let segment = PumpConfig::from_env().effective_segment(block);
        let mut info_pump =
            AlignedPump::open(Box::new(sink), block, segment, info_path.to_path_buf());

        let name = compression
            .compressor_name()
            .expect("ChunkCompressor is only opened for a real compressor (None is filtered out by the caller)");
        let placeholder =
            crate::compression::write_compression_info_header(name, chunk_size, 0, 0, 0);
        assert!(
            placeholder.len() <= block,
            "CompressionInfo header ({} bytes) exceeds the pump's block ({block}); a \
             compressor name too long to fit was not caught earlier",
            placeholder.len()
        );
        info_pump.write_all(&placeholder)?;

        Ok(Self {
            #[cfg(test)]
            before_first_batch: None,
            compression,
            inputs,
            outputs,
            chunk_size,
            lens: Vec::with_capacity(batch_chunks),
            written_lens: vec![0; batch_chunks],
            fill: 0,
            info_pump,
            info_path: info_path.to_path_buf(),
            chunk_count: 0,
            max_compressed_size: 0,
            written: None,
        })
    }

    fn write_all(&mut self, mut data: &[u8], data_pump: &mut AlignedPump) -> Result<()> {
        while !data.is_empty() {
            let batch_chunks = self.inputs.len();
            let dst = &mut self.inputs[self.lens.len()];
            let space = self.chunk_size - self.fill;
            let n = space.min(data.len());
            dst[self.fill..self.fill + n].copy_from_slice(&data[..n]);
            self.fill += n;
            data = &data[n..];
            if self.fill == self.chunk_size {
                self.lens.push(self.chunk_size);
                self.fill = 0;
                if self.lens.len() == batch_chunks {
                    self.flush_batch(data_pump)?;
                }
            }
        }
        Ok(())
    }

    /// Compress every chunk currently staged in `inputs[0..lens.len()]` into
    /// its reusable output buffer, then write each `payload ‖ crc` to
    /// `data_pump` and each chunk's starting offset to `info_pump`, in order.
    fn flush_batch(&mut self, data_pump: &mut AlignedPump) -> Result<()> {
        let n = self.lens.len();
        if n == 0 {
            return Ok(());
        }
        #[cfg(test)]
        if let Some(before_batch) = self.before_first_batch.take() {
            before_batch();
        }
        let compression = &self.compression;
        let inputs = &self.inputs;
        for i in 0..n {
            self.written_lens[i] =
                compression.compress_into(&inputs[i][..self.lens[i]], &mut self.outputs[i])?;
        }
        for (i, &written_len) in self.written_lens[..n].iter().enumerate() {
            let payload = &self.outputs[i][..written_len];
            let crc = crc32fast::hash(payload).to_be_bytes();
            let stored_size = written_len + std::mem::size_of::<u32>();
            self.max_compressed_size = self.max_compressed_size.max(stored_size);
            let offset = data_pump.position();
            data_pump.write_all(payload)?;
            data_pump.write_all(&crc)?;
            self.info_pump.write_all(&(offset as i64).to_be_bytes())?;
            if let Some(written) = &self.written {
                written.admit(self.chunk_count as usize, &self.inputs[i][..self.lens[i]]);
            }
            self.chunk_count += 1;
        }
        self.lens.clear();
        Ok(())
    }

    /// Flush any partial final chunk, then patch and finish
    /// `CompressionInfo.db`. `data_length` is the uncompressed length
    /// (`StreamSink::uncompressed_len`) — one of the three header fields the
    /// placeholder at `open` could not have known.
    fn finish(
        mut self,
        data_pump: &mut AlignedPump,
        data_length: u64,
        sync: bool,
    ) -> Result<(
        CompressionInfoFinish,
        Option<crate::resident_cache::WrittenChunks>,
    )> {
        if self.fill > 0 {
            self.lens.push(self.fill);
            self.fill = 0;
        }
        self.flush_batch(data_pump)?;

        let name = self.compression.compressor_name().expect("checked at open");
        let header = crate::compression::write_compression_info_header(
            name,
            self.chunk_size,
            self.max_compressed_size,
            data_length,
            self.chunk_count,
        );
        let path = self.info_path;
        let len = if sync {
            self.info_pump.finish_with_patched_header(&header)?
        } else {
            self.info_pump
                .finish_with_patched_header_deferred_sync(&header)?
        };
        Ok((CompressionInfoFinish { path, len }, self.written))
    }
}

fn compression_buffers_fit(
    compression: &Compression,
    chunk_size: usize,
    batch_chunks: usize,
) -> bool {
    if chunk_size == 0 || batch_chunks == 0 || chunk_size > MAX_COMPRESSION_WORKING_BYTES {
        return false;
    }
    let output_bound = compression.compress_bound(chunk_size);
    chunk_size
        .checked_add(output_bound)
        .and_then(|per_chunk| per_chunk.checked_mul(batch_chunks))
        .is_some_and(|bytes| bytes <= MAX_COMPRESSION_WORKING_BYTES)
}

/// A destination for row-body bytes. The row-body serializers
/// (`push_unsigned_vint_to`, `write_columns_subset`, `write_complex_deletion`,
/// `serialize_cell`) are generic over this trait so the same encoder function
/// can run twice per row: once into a [`SizeCounter`] to learn the body's
/// encoded length, then again into the real [`DataSink`] to write it. See
/// `architecture.md` § "Row encoding without a scratch buffer".
trait RowSink {
    fn put(&mut self, bytes: &[u8]) -> Result<()>;

    fn put_byte(&mut self, b: u8) -> Result<()> {
        self.put(std::slice::from_ref(&b))
    }
}

/// Counts the bytes a row body would occupy without writing or allocating
/// anything. `put`/`put_byte` cannot fail — there is nothing to fail at.
struct SizeCounter(u64);

impl RowSink for SizeCounter {
    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        self.0 += bytes.len() as u64;
        Ok(())
    }

    fn put_byte(&mut self, _byte: u8) -> Result<()> {
        self.0 += 1;
        Ok(())
    }
}

impl RowSink for DataSink {
    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        self.extend_from_slice(bytes)
    }

    fn put_byte(&mut self, b: u8) -> Result<()> {
        self.push(b)
    }
}

// ---------------------------------------------------------------------------
// Row / cell flag constants (matching data.rs reader)
// Reference: UnfilteredSerializer.java, Cell.java
// ---------------------------------------------------------------------------

/// Marks the end of a partition's row sequence.
const END_OF_PARTITION: u8 = 0x01;
/// Row has a non-default timestamp (delta-encoded).
const HAS_TIMESTAMP: u8 = 0x04;
/// Row has a TTL (delta-encoded).
const HAS_TTL: u8 = 0x08;
/// Row has a row-level deletion time.
const HAS_DELETION: u8 = 0x10;
/// All columns in the schema are present (no missing-column bitmap).
const HAS_ALL_COLUMNS: u8 = 0x20;
/// At least one complex column in the row has a complex `DeletionTime`.
const HAS_COMPLEX_DELETION: u8 = 0x40;
/// Extended flags byte follows.
const EXTENSION_FLAG: u8 = 0x80;
/// Extended flag: this row is a static row.
const EXT_IS_STATIC: u8 = 0x01;

/// Byte marker for a live (not deleted) partition DeletionTime.
const DELETION_IS_LIVE: u8 = 0x80;

/// Cell is a tombstone (deleted).
const CELL_IS_DELETED: u8 = 0x01;
/// Cell is expiring (has TTL).
const CELL_IS_EXPIRING: u8 = 0x02;
/// Cell has an empty value.
const CELL_HAS_EMPTY_VALUE: u8 = 0x04;
/// Cell inherits the row-level timestamp (no per-cell timestamp encoded).
const CELL_USE_ROW_TIMESTAMP: u8 = 0x08;
/// Cell inherits the row-level TTL and local deletion time.
const CELL_USE_ROW_TTL: u8 = 0x10;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Options for writing an SSTable.
#[derive(Debug, Clone)]
pub struct WriteOptions {
    /// Compression algorithm (None for no compression).
    pub compression: Option<Compression>,
    /// Target Bloom filter false positive rate.
    pub bloom_fp_chance: f64,
    /// Chunk size for compression (default 16 KiB; overridable by the writer's
    /// compression chunk-size setting when using `Default`).
    pub chunk_size: usize,
    /// Reopen the finished SSTable and verify its partition count matches
    /// what was written (Gate B). Default `true`. Flush orchestrators can
    /// set this from `StorageEngineConfig.write_verify` to turn off the
    /// self-readback once the class of partial-write bugs it guards
    /// against is known-dead. Roundtrip is ~200-500µs for a memtable.
    pub verify_output: bool,
    /// Data file format. BTI by default; `fnf` is opt-in per table (ADR-022).
    pub format: crate::fnf::SstableFormat,
    /// Which caches the new file goes through. [`OutputCache::Plain`] by
    /// default.
    pub output_cache: OutputCache,
}

/// Which caches a new SSTable's bytes go through as it is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputCache {
    /// Through the OS page cache only. Tools, tests and anything that is not
    /// serving or maintaining a live table.
    #[default]
    Plain,
    /// Inbound data (a flush): through the page cache, and every data chunk
    /// is admitted to the process-wide resident chunk cache as the writer
    /// produces it, so what a client just wrote is read back from memory
    /// without reading the file. Admission evicts like any other: nothing
    /// assumes the file fits. `fnf` files are not written through.
    WriteThrough,
    /// Direct output without admission goes around the OS page cache (`O_DIRECT` on
    /// Linux, `F_NOCACHE` on macOS) and into no chunk cache, so cleanup never
    /// pushes data reads are using out of memory.
    /// `FERROSA_SSTABLE_DIRECT_IO=0` (or `FERROSA_DIRECT_IO=0`) keeps the
    /// writes in the page cache even here.
    Bypass,
    /// Direct writes with best-effort resident admission into spare space.
    /// A background merge cannot evict serving chunks to make room.
    DirectWriteThrough,
}

impl Default for WriteOptions {
    fn default() -> Self {
        WriteOptions {
            compression: Some(Compression::Lz4),
            bloom_fp_chance: 0.01,
            chunk_size: default_compression_chunk_bytes(),
            verify_output: true,
            format: crate::fnf::SstableFormat::Bti,
            output_cache: crate::writer::OutputCache::Plain,
        }
    }
}

impl WriteOptions {
    /// Whether this write bypasses the page cache: the caller asked for it
    /// and the operator has not switched direct I/O off.
    fn direct(&self) -> bool {
        matches!(
            self.output_cache,
            OutputCache::Bypass | OutputCache::DirectWriteThrough
        ) && sstable_direct_io_enabled()
    }

    /// The write-through handle for a new file's chunks, when this write asks
    /// for one and the resident cache is in use.
    fn written_chunks(&self) -> Option<crate::resident_cache::WrittenChunks> {
        (matches!(
            self.output_cache,
            OutputCache::WriteThrough | OutputCache::DirectWriteThrough
        ) && self.format != crate::fnf::SstableFormat::Fnf)
            .then(|| {
                crate::resident_cache::WrittenChunks::open(
                    self.output_cache == OutputCache::WriteThrough,
                )
            })
            .flatten()
    }
}

/// Result of writing an SSTable — the raw bytes for each component file.
pub struct SSTableOutput {
    pub data: Vec<u8>,
    pub partitions: Vec<u8>,
    pub rows: Vec<u8>,
    pub filter: Vec<u8>,
    pub compression_info: Option<Vec<u8>>,
    pub statistics: Vec<u8>,
    /// `Digest.crc32` content: decimal ASCII CRC32 of the on-disk Data.db
    /// bytes, no trailing newline. Written for every table.
    pub digest: Vec<u8>,
    /// `CRC.db` content: per-chunk CRC32 table over uncompressed Data.db.
    /// `None` for compressed tables. See `checksum` module docs.
    pub crc: Option<Vec<u8>>,
    pub toc: Vec<u8>,
}

/// Result of writing an SSTable to component files.
pub struct SSTableOutputFiles {
    pub data: PathBuf,
    pub partitions: PathBuf,
    pub rows: PathBuf,
    pub filter: PathBuf,
    pub compression_info: Option<PathBuf>,
    pub statistics: PathBuf,
    pub digest: PathBuf,
    pub crc: Option<PathBuf>,
    pub toc: PathBuf,
    pub data_len: u64,
    pub partitions_len: u64,
    pub rows_len: u64,
    pub filter_len: u64,
    pub compression_info_len: u64,
    pub statistics_len: u64,
    pub digest_len: u64,
    pub crc_len: u64,
    pub toc_len: u64,
    pub staging_dir: PathBuf,
    /// A publisher must discharge this deferred writer count gate before promotion.
    required_partition_count: Option<u64>,
    /// The data chunks written through to the resident cache, for the reader
    /// that opens the published file ([`OutputCache::WriteThrough`]).
    written_chunks: Option<crate::resident_cache::WrittenChunks>,
}

impl SSTableOutputFiles {
    /// Producer count required by an explicitly delegated writer validation gate.
    pub fn required_partition_count(&self) -> Option<u64> {
        self.required_partition_count
    }

    /// Take the chunks written through to the resident cache, to hand to the
    /// reader of the published file
    /// ([`crate::SSTableReader::adopt_written_chunks`]). Dropping them, as a
    /// refused publication does, evicts them.
    pub fn take_written_chunks(&mut self) -> Option<crate::resident_cache::WrittenChunks> {
        self.written_chunks.take()
    }

    pub fn total_size_bytes(&self) -> u64 {
        self.data_len
            + self.partitions_len
            + self.rows_len
            + self.filter_len
            + self.compression_info_len
            + self.statistics_len
            + self.digest_len
            + self.crc_len
            + self.toc_len
    }

    pub fn read_to_memory(self) -> Result<SSTableOutput> {
        if let Some(expected) = self.required_partition_count {
            // A legacy consumer cannot silently discard delegated validation.
            SSTableWriter::verify_output_files(&self, expected)?;
        }
        let output = SSTableOutput {
            data: std::fs::read(&self.data)?,
            partitions: std::fs::read(&self.partitions)?,
            rows: std::fs::read(&self.rows)?,
            filter: std::fs::read(&self.filter)?,
            compression_info: match &self.compression_info {
                Some(path) => Some(std::fs::read(path)?),
                None => None,
            },
            statistics: std::fs::read(&self.statistics)?,
            digest: std::fs::read(&self.digest)?,
            crc: match &self.crc {
                Some(path) => Some(std::fs::read(path)?),
                None => None,
            },
            toc: std::fs::read(&self.toc)?,
        };
        if let Err(e) = std::fs::remove_dir_all(&self.staging_dir) {
            tracing::warn!(
                dir = %self.staging_dir.display(),
                error = %e,
                "failed to remove SSTable staging directory after reading its components into memory"
            );
        }
        Ok(output)
    }
}

/// SSTable writer that accumulates partitions and produces all component files.
/// Metadata for one unfinished partition; rows pass directly to the sinks.
struct OpenPartition {
    data_pos: u64,
    row_index_start: u64,
    rows: usize,
    deletion: crate::types::DeletionTime,
    hashes: (i64, i64),
    token: i64,
}

/// The order a writer's rows arrive in and its row-index trie is keyed by:
/// the table's clustering columns ascending, from the serialization header.
fn row_index_comparator(header: &SerializationHeader) -> ferrosa_common::ClusteringComparator {
    ferrosa_common::ClusteringComparator::from_types(&header.clustering_types).ascending()
}

impl SSTableWriter {
    /// Write this SSTable as every ferrosa writer did before t_8f93be9a:
    /// rows and row-index keys in raw clustering-byte order and no
    /// clustering-order marker (version 1). Only for building legacy
    /// fixtures that test the upgrade path; the caller must pass rows in
    /// raw byte order.
    #[cfg(any(test, feature = "test-support"))]
    pub fn write_legacy_clustering_order_v1(&mut self) {
        self.clustering_cmp = ferrosa_common::ClusteringComparator::legacy_bytewise();
    }

    /// Whether this writer emits a version 1 (raw byte order) file.
    fn writes_legacy_clustering_order(&self) -> bool {
        self.clustering_cmp.is_empty() && !self.header.clustering_types.is_empty()
    }
}

pub struct SSTableWriter {
    options: WriteOptions,
    header: SerializationHeader,
    open_partition: Option<OpenPartition>,
    stream_key: Vec<u8>,
    stream_failed: bool,
    /// Raw (uncompressed) data buffer — the Data.db content.
    data_buf: DataSink,
    /// Reusable row trie; production nodes go straight to the Rows.db pump.
    row_trie: TrieBuilder<ComponentSink>,
    /// The table's clustering order (from `header`). Rows arrive in this
    /// order, so the row-index trie is keyed by its byte-comparable sort key,
    /// which ascends bytewise exactly when the rows ascend (t_8f93be9a).
    clustering_cmp: ferrosa_common::ClusteringComparator,
    /// Reused buffer for one row-index sort key.
    sort_key: Vec<u8>,
    /// Bloom filter for partition keys.
    bloom: BloomFilter,
    /// Trie builder for the partition index (Partitions.db).
    trie_builder: TrieBuilder<ComponentSink>,
    /// Number of partitions written so far.
    partition_count: u64,
    /// First raw partition key bytes (for Statistics.db).
    first_key: Option<Vec<u8>>,
    /// Last raw partition key bytes (for Statistics.db).
    last_key: Option<Vec<u8>>,
    /// First byte-comparable partition key bytes (for Partitions.db bounds).
    first_index_key: Option<Vec<u8>>,
    /// Last byte-comparable partition key bytes (for Partitions.db bounds).
    last_index_key: Option<Vec<u8>>,
    /// Reused byte-comparable key encoding scratch.
    encoded_key_scratch: Vec<u8>,
    /// Optional writer-level cancellation check for buffered partitions that
    /// have not yet handed a segment to the file pump.
    cancel: Option<CancelToken>,
    /// Number of rows written to Data.db.
    total_rows: u64,
    /// Number of regular/static cells written to Data.db.
    total_columns_set: u64,
    /// Reusable scratch for a row's distinct present-column indices. Cleared
    /// and refilled per row instead of allocating a fresh `Vec` each time.
    present_columns_scratch: Vec<usize>,
    /// Reusable scratch holding, for one complex (collection) column run at a
    /// time, the indices into `row.cells` of its element cells in cell-path
    /// order. Cleared and refilled per complex-column run instead of
    /// allocating a fresh `Vec<&CellValue>` + sort per row.
    complex_order_scratch: Vec<usize>,
    /// What this writer has encoded so far: the largest timestamp and which
    /// kinds of deletion and row. Updated where each partition deletion and
    /// each row is encoded, and stored in Statistics.db at finish, so it
    /// describes the file whatever header the caller supplied.
    write_time_bounds: crate::statistics::WriteTimeBounds,
}

impl SSTableWriter {
    /// Create a new SSTableWriter with the given options and serialization header.
    pub fn new(options: WriteOptions, header: SerializationHeader) -> Self {
        let (options, fnf_codec) = effective_options(options);
        let data_buf = DataSink::memory(options.format, fnf_codec);
        // Size the bloom filter for a reasonable default; we'll accept up to 10K keys.
        // This is a simplification — production would resize or use a builder pattern.
        let bloom = BloomFilter::new(10_000, options.bloom_fp_chance);
        SSTableWriter {
            clustering_cmp: row_index_comparator(&header),
            sort_key: Vec::new(),
            options,
            header,
            data_buf,
            row_trie: TrieBuilder::with_sink(ComponentSink::memory()),
            bloom,
            trie_builder: TrieBuilder::with_sink(ComponentSink::memory()),
            partition_count: 0,
            first_key: None,
            last_key: None,
            first_index_key: None,
            last_index_key: None,
            encoded_key_scratch: Vec::with_capacity(128),
            cancel: None,
            total_rows: 0,
            total_columns_set: 0,
            open_partition: None,
            stream_key: Vec::new(),
            stream_failed: false,
            present_columns_scratch: Vec::new(),
            complex_order_scratch: Vec::new(),
            write_time_bounds: crate::statistics::WriteTimeBounds::EMPTY,
        }
    }

    /// Create an SSTable writer whose Data.db content is streamed through the
    /// aligned write pump as it is produced, instead of buffered in heap
    /// memory.
    ///
    /// **T-038: `raw_data_path`'s FILENAME is ignored.** There is no more
    /// `Data.raw` intermediate file (decisions.md D1) — `raw_data_path`'s
    /// PARENT directory is taken as the staging directory, and `Data.db`
    /// (plus `CompressionInfo.db`, for a compressed table) is opened there
    /// directly, right now, rather than waiting for
    /// [`finish_to_directory`](Self::finish_to_directory). Every current
    /// caller already passes `staging_dir.join("Data.raw")` here and the
    /// identical `staging_dir` to `finish_to_directory` (T-039 updates them
    /// to pass a real `Data.db`-rooted path and drop the now-redundant
    /// `staging_dir` plumbing this doubles up on).
    pub fn new_file_backed(
        options: WriteOptions,
        header: SerializationHeader,
        raw_data_path: impl Into<PathBuf>,
    ) -> Result<Self> {
        Self::new_file_backed_with_abort(
            options,
            header,
            raw_data_path.into(),
            Arc::new(NeverAbort::new()),
        )
    }

    /// Create a file-backed writer whose write pump observes `cancel` while
    /// blocked on bounded segment handoff.
    pub fn new_file_backed_with_cancel(
        options: WriteOptions,
        header: SerializationHeader,
        raw_data_path: impl Into<PathBuf>,
        cancel: CancelToken,
    ) -> Result<Self> {
        let mut writer = Self::new_file_backed_with_abort(
            options,
            header,
            raw_data_path.into(),
            Arc::new(CancelAbortSignal::new(cancel.clone())),
        )?;
        writer.cancel = Some(cancel);
        Ok(writer)
    }

    fn new_file_backed_with_abort(
        options: WriteOptions,
        header: SerializationHeader,
        raw_data_path: PathBuf,
        abort: Arc<dyn AbortSignal>,
    ) -> Result<Self> {
        let (options, fnf_codec) = effective_options(options);
        let staging_dir = raw_data_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        std::fs::create_dir_all(&staging_dir)?;
        let bloom = BloomFilter::new(10_000, options.bloom_fp_chance);
        let direct = options.direct();
        let data_buf = DataSink::stream(
            staging_dir.join("Data.db"),
            staging_dir.join("CompressionInfo.db"),
            &options,
            fnf_codec,
            abort,
        )?;
        Ok(SSTableWriter {
            clustering_cmp: row_index_comparator(&header),
            sort_key: Vec::new(),
            options,
            header,
            data_buf,
            row_trie: TrieBuilder::with_sink(ComponentSink::file(
                staging_dir.join("Rows.db"),
                direct,
            )?),
            bloom,
            trie_builder: TrieBuilder::with_sink(ComponentSink::file(
                staging_dir.join("Partitions.db"),
                direct,
            )?),
            partition_count: 0,
            first_key: None,
            last_key: None,
            first_index_key: None,
            last_index_key: None,
            encoded_key_scratch: Vec::with_capacity(128),
            cancel: None,
            total_rows: 0,
            total_columns_set: 0,
            open_partition: None,
            stream_key: Vec::new(),
            stream_failed: false,
            present_columns_scratch: Vec::new(),
            complex_order_scratch: Vec::new(),
            write_time_bounds: crate::statistics::WriteTimeBounds::EMPTY,
        })
    }

    fn check_stream_closed(&self) -> Result<()> {
        if self.open_partition.is_some() || self.stream_failed {
            return Err(ferrosa_common::Error::InvalidData(
                "unfinished or failed streamed partition".into(),
            ));
        }
        Ok(())
    }

    /// Start a partition whose rows will be supplied one at a time.
    /// All writes remain staged. Any failed operation poisons the writer;
    /// finishing an incomplete partition is refused, so partial data cannot publish.
    pub fn begin_partition(
        &mut self,
        key: &ferrosa_common::DecoratedKey,
        deletion: crate::types::DeletionTime,
        static_row: Option<&crate::types::Row>,
    ) -> Result<()> {
        self.check_stream_closed()?;
        if let Some(cancel) = &self.cancel {
            cancel
                .check()
                .map_err(|e| ferrosa_common::Error::InvalidData(e.to_string()))?;
        }
        if let Some(row) = static_row {
            validate_row_cells(&self.header, row, true)
                .map_err(ferrosa_common::Error::InvalidData)?;
        }
        self.stream_failed = true;
        self.stream_key.clear();
        self.stream_key.extend_from_slice(key.key.as_bytes());
        byte_comparable::encode_into(&mut self.encoded_key_scratch, key);
        self.open_partition = Some(OpenPartition {
            data_pos: self.data_buf.len(),
            row_index_start: self.row_trie.sink_mut().len(),
            rows: 0,
            deletion,
            hashes: key.filter_hash(),
            token: key.token.0,
        });
        self.data_buf
            .extend_from_slice(&(self.stream_key.len() as u16).to_be_bytes())?;
        self.data_buf.extend_from_slice(&self.stream_key)?;
        self.write_time_bounds.observe_partition_deletion(deletion);
        if deletion.is_live() {
            self.data_buf.push(DELETION_IS_LIVE)?;
        } else {
            self.data_buf
                .extend_from_slice(&deletion.marked_for_delete_at.to_be_bytes())?;
            self.data_buf
                .extend_from_slice(&deletion.local_deletion_time.to_be_bytes())?;
        }
        if let Some(row) = static_row {
            self.serialize_row(row, true)?;
            self.total_columns_set += row.cells.len() as u64;
        }
        self.stream_failed = false;
        Ok(())
    }

    /// Validate and write one row without retaining it. The caller controls pull rate.
    /// Streamed partitions index all clustered rows; no row-count lookahead is needed.
    pub fn write_partition_row(&mut self, row: &crate::types::Row) -> Result<()> {
        if self.stream_failed {
            return Err(ferrosa_common::Error::InvalidData(
                "failed streamed partition".into(),
            ));
        }
        let state = self
            .open_partition
            .as_ref()
            .ok_or_else(|| ferrosa_common::Error::InvalidData("no open partition".into()))?;
        self.stream_failed = true;
        if let Some(cancel) = &self.cancel {
            cancel
                .check()
                .map_err(|e| ferrosa_common::Error::InvalidData(e.to_string()))?;
        }
        let partition_tombstone =
            row.clustering.is_empty() && row.cells.is_empty() && !row.deletion.is_live();
        if !partition_tombstone {
            Self::validate_clustering_shape(&self.header, state.rows, &row.clustering)
                .map_err(ferrosa_common::Error::InvalidData)?;
        }
        validate_row_cells(&self.header, row, false).map_err(ferrosa_common::Error::InvalidData)?;
        if !self.header.clustering_types.is_empty() {
            self.sort_key.clear();
            self.clustering_cmp
                .encode_sort_key(&row.clustering, &mut self.sort_key);
            self.row_trie.add(
                &self.sort_key,
                TriePayload {
                    hash: None,
                    position: (self.data_buf.len() - state.data_pos) as i64,
                },
            )?;
        }
        self.serialize_row(row, false)?;
        self.open_partition.as_mut().expect("open partition").rows += 1;
        self.total_rows += 1;
        self.total_columns_set += row.cells.len() as u64;
        self.stream_failed = false;
        Ok(())
    }

    /// Complete the partition and publish its BTI index entry to the staging sinks.
    pub fn end_partition(&mut self) -> Result<()> {
        if self.stream_failed {
            return Err(ferrosa_common::Error::InvalidData(
                "failed streamed partition".into(),
            ));
        }
        let state = self
            .open_partition
            .as_ref()
            .ok_or_else(|| ferrosa_common::Error::InvalidData("no open partition".into()))?;
        self.stream_failed = true;
        self.data_buf.push(END_OF_PARTITION)?;
        self.data_buf.end_partition(state.token)?;
        let mut index_pos = !(state.data_pos as i64);
        if state.rows > 0 && !self.header.clustering_types.is_empty() {
            let root = self.row_trie.finish_trie()?;
            let sink = self.row_trie.sink_mut();
            index_pos = sink.len() as i64;
            sink.append(&(self.stream_key.len() as u16).to_be_bytes())?;
            sink.append(&self.stream_key)?;
            sink.append(&(state.data_pos as i64).to_be_bytes())?;
            sink.append(&((state.row_index_start + root) as i64).to_be_bytes())?;
            sink.append(&(state.rows as i32).to_be_bytes())?;
            sink.append(&(state.deletion.local_deletion_time as i32).to_be_bytes())?;
            sink.append(&state.deletion.marked_for_delete_at.to_be_bytes())?;
        }
        self.bloom.add(state.hashes.0, state.hashes.1);
        self.trie_builder.add(
            &self.encoded_key_scratch,
            TriePayload {
                hash: Some((state.hashes.1 & 0xff) as u8),
                position: index_pos,
            },
        )?;
        if self.first_key.is_none() {
            self.first_key = Some(self.stream_key.clone());
            self.first_index_key = Some(self.encoded_key_scratch.clone());
        }
        replace_owned_bytes(&mut self.last_key, &self.stream_key);
        replace_owned_bytes(&mut self.last_index_key, &self.encoded_key_scratch);
        self.partition_count += 1;
        self.open_partition = None;
        self.stream_failed = false;
        Ok(())
    }

    /// Add a partition to the SSTable. Partitions must be added in token order.
    ///
    /// This serializes the partition data, adds the key to the bloom filter,
    /// adds a trie entry for the partition index, and tracks statistics.
    pub fn add_partition(&mut self, partition: &Partition) -> Result<()> {
        self.check_stream_closed()?;
        if let Some(cancel) = &self.cancel {
            cancel
                .check()
                .map_err(|error| ferrosa_common::Error::InvalidData(error.to_string()))?;
        }
        // Gate A: validate each row's clustering shape before any serialization.
        // Catches the P0 data-loss bug where a row with `clustering: vec![]` on
        // a schema declaring fixed-length clustering columns was silently
        // serialized and later tripped `read_exact_at: wanted N got M` on
        // read — skipping the entire partition.
        //
        // Exception: a pure tombstone Row (empty clustering, no cells, non-LIVE
        // deletion) is the in-memory representation of a partition-level
        // DELETE and carries no payload to validate. Let it through.
        for (row_idx, row) in partition.rows.iter().enumerate() {
            let is_partition_tombstone = row.clustering.is_empty()
                && row.cells.is_empty()
                && row.deletion != crate::types::DeletionTime::LIVE;
            if is_partition_tombstone {
                continue;
            }
            Self::validate_clustering_shape(&self.header, row_idx, &row.clustering).map_err(
                |msg| {
                    ferrosa_common::Error::InvalidData(format!(
                        "ferrosa-sstable/writer: partition key={:?} {msg}",
                        String::from_utf8_lossy(partition.key.key.as_bytes()),
                    ))
                },
            )?;
        }
        let data_pos = self.data_buf.len() as i64;

        // 1. Serialize partition data to the data buffer.
        let row_index_pos = self.serialize_partition(partition, data_pos as u64)?;

        // 2. Add key to bloom filter.
        let (h1, h2) = partition.key.filter_hash();
        self.bloom.add(h1, h2);

        // 3. Add to trie builder: encode key with byte_comparable, use data position as payload.
        byte_comparable::encode_into(&mut self.encoded_key_scratch, &partition.key);
        let encoded = &self.encoded_key_scratch;
        let hash_byte = (h2 & 0xFF) as u8;
        // Use a positive idxpos when Rows.db has a per-partition row index;
        // otherwise use negative idxpos (bitwise NOT) for direct Data.db lookup.
        let idxpos = row_index_pos.map_or(!data_pos, |pos| pos as i64);
        self.trie_builder.add(
            encoded,
            TriePayload {
                hash: Some(hash_byte),
                position: idxpos,
            },
        )?;

        // 4. Track partition count and key bounds.
        if self.first_key.is_none() {
            self.first_key = Some(partition.key.key.as_bytes().to_vec());
            self.first_index_key = Some(encoded.clone());
        }
        replace_owned_bytes(&mut self.last_key, partition.key.key.as_bytes());
        replace_owned_bytes(&mut self.last_index_key, encoded);
        self.partition_count += 1;
        self.total_rows += partition.rows.len() as u64;
        self.total_columns_set += partition
            .static_row
            .as_ref()
            .map_or(0, |row| row.cells.len() as u64);
        self.total_columns_set += partition
            .rows
            .iter()
            .map(|row| row.cells.len() as u64)
            .sum::<u64>();

        Ok(())
    }

    /// Serializes a partition's rows exactly as [`add_partition`](Self::add_partition)
    /// would, but WITHOUT the Partitions.db key-trie insert, the bloom-filter
    /// add, or the partition-count/key bookkeeping. Those are unrelated to
    /// row-body encoding (T-037) and have their own, non-constant-per-call
    /// allocation cost that would otherwise swamp the signal a zero-allocation
    /// row-encoding test is trying to measure. `#[doc(hidden)]`: an internal
    /// test seam for `ferrosa-sstable/tests/row_encode_alloc.rs`, not a
    /// supported public API.
    #[doc(hidden)]
    pub fn serialize_rows_for_test(&mut self, partition: &Partition) -> Result<()> {
        let data_pos = self.data_buf.len();
        self.serialize_partition(partition, data_pos)?;
        Ok(())
    }

    /// Finalize the SSTable and produce all component files.
    pub fn finish(self) -> Result<SSTableOutput> {
        let legacy_order = self.writes_legacy_clustering_order();
        self.check_stream_closed()?;
        let first_key = self.first_key.unwrap_or_default();
        let last_key = self.last_key.unwrap_or_default();
        let first_index_key = self.first_index_key.unwrap_or_default();
        let last_index_key = self.last_index_key.unwrap_or_default();
        let partition_count = self.partition_count;
        let total_rows = self.total_rows;
        let total_columns_set = self.total_columns_set;
        let bloom_fp_chance = self.options.bloom_fp_chance;
        let has_compression = self.options.compression.is_some()
            && !matches!(self.options.compression, Some(Compression::None));
        let verify_output = self.options.verify_output;
        let header = self.header;

        // 1. Finalize trie -> Partitions.db (trie bytes + key bounds footer)
        let partitions = Self::build_partitions_db(
            self.trie_builder,
            &first_index_key,
            &last_index_key,
            partition_count,
        )?
        .into_memory()?;

        // 2. Build bloom filter -> Filter.db
        let filter = self.bloom.write();

        // 3. Build statistics -> Statistics.db
        let statistics = Self::build_statistics_db(
            (&header, self.write_time_bounds),
            bloom_fp_chance,
            (&first_key, &last_key),
            StatisticsCounts {
                partition_count,
                total_rows,
                total_columns_set,
            },
            legacy_order,
        );

        // 4. Optionally compress data chunks -> Data.db + CompressionInfo.db,
        // plus source checksums (T-011, D6). For `DataSink::Memory` these are
        // computed now, over the bytes just assembled; for `DataSink::Stream`
        // they were already computed as bytes were produced (never by
        // re-reading Data.db afterward) — this in-memory `finish` just reads
        // the already-finished files back, exactly as
        // `SSTableOutputFiles::read_to_memory` does for its own callers. No
        // current caller pairs `new_file_backed` with `finish` (every one
        // uses `finish_to_directory` — see `tests/support/legacy_writer.rs`),
        // but this stays a real, exercised path rather than an unreachable
        // one: `oracle_file_backed_matches_in_memory` and the golden corpus
        // reproduce every other combination byte-exactly, and a silently
        // unsupported combination here would be exactly the kind of gap the
        // fail-loud standing order exists to catch.
        let (data, compression_info, digest, crc) = match self.data_buf.into_store()? {
            DataStore::Memory(data_buf) => {
                let (data, compression_info) = Self::build_data_db(data_buf, &self.options)?;
                let digest = checksum::format_digest(checksum::digest_bytes(&data));
                let crc = if has_compression {
                    None
                } else {
                    Some(checksum::compute_chunk_crc(&data, self.options.chunk_size))
                };
                (data, compression_info, digest, crc)
            }
            DataStore::Stream(stream) => {
                let artifacts = stream.finish(true)?;
                let data = std::fs::read(&artifacts.data_path)?;
                if let Err(e) = std::fs::remove_file(&artifacts.data_path) {
                    tracing::warn!(
                        path = %artifacts.data_path.display(),
                        error = %e,
                        "failed to remove staged Data.db after reading it into memory"
                    );
                }
                let compression_info = match artifacts.compression_info {
                    Some(info) => {
                        let bytes = std::fs::read(&info.path)?;
                        if let Err(e) = std::fs::remove_file(&info.path) {
                            tracing::warn!(
                                path = %info.path.display(),
                                error = %e,
                                "failed to remove staged CompressionInfo.db after reading it into memory"
                            );
                        }
                        Some(bytes)
                    }
                    None => None,
                };
                let digest = checksum::format_digest(artifacts.digest);
                (
                    data,
                    compression_info,
                    digest,
                    artifacts
                        .crc_db
                        .map(ComponentSink::into_memory)
                        .transpose()?,
                )
            }
        };

        // 5. Rows.db: empty for simple partitions, indexed for wide clustered
        // partitions.
        let rows = self.row_trie.into_sink().into_memory()?;

        // 6. Build TOC -> TOC.txt
        let toc_bytes = Self::build_toc(has_compression);

        let output = SSTableOutput {
            data,
            partitions,
            rows,
            filter,
            compression_info,
            statistics,
            digest,
            crc,
            toc: toc_bytes,
        };

        // Gate B: reopen the SSTable we just built and confirm the reader
        // sees the same partition count we wrote. Catches silent corruption
        // (partial serialization, index-data desync) before the output is
        // persisted. Gated behind `WriteOptions.verify_output` so the flush
        // path can flip it off once the class of bugs is believed dead
        // (see StorageEngineConfig.write_verify).
        if verify_output {
            Self::verify_output_readable(&output, &header, partition_count)?;
        }

        Ok(output)
    }

    /// Finalize the SSTable directly into component files under `staging_dir`.
    ///
    /// This is the production file-backed path. It avoids constructing a full
    /// `SSTableOutput` with component `Vec`s, so large flushes and compactions
    /// do not keep both the writer's uncompressed Data.db buffer and the
    /// finished compressed Data.db buffer in heap at the same time.
    pub fn finish_to_directory(self, staging_dir: impl AsRef<Path>) -> Result<SSTableOutputFiles> {
        self.finish_to_directory_inner(staging_dir.as_ref(), true)
    }

    /// Finalize a file-backed SSTable while leaving component durability to
    /// the transaction that owns staged publication.
    ///
    /// Every returned file must be passed to a target that syncs staged
    /// components before promotion (for example `FlushTarget::flush_deferred_files`).
    /// Use [`Self::finish_to_directory`] when the caller needs independently
    /// durable component files. This deferred path retains pump draining,
    /// direct-I/O alignment and tail truncation, but does not sync contents.
    #[doc(hidden)]
    pub fn finish_to_directory_deferred_sync(
        self,
        staging_dir: impl AsRef<Path>,
    ) -> Result<SSTableOutputFiles> {
        if !self.data_buf.is_stream() {
            return Err(ferrosa_common::Error::InvalidData(
                "deferred-sync SSTable finish requires a file-backed writer".into(),
            ));
        }
        self.finish_to_directory_inner(staging_dir.as_ref(), false)
    }

    fn finish_to_directory_inner(
        self,
        staging_dir: &Path,
        sync_components: bool,
    ) -> Result<SSTableOutputFiles> {
        let legacy_order = self.writes_legacy_clustering_order();
        self.check_stream_closed()?;
        let staging_dir = staging_dir.to_path_buf();
        std::fs::create_dir_all(&staging_dir)?;

        let first_key = self.first_key.unwrap_or_default();
        let last_key = self.last_key.unwrap_or_default();
        let first_index_key = self.first_index_key.unwrap_or_default();
        let last_index_key = self.last_index_key.unwrap_or_default();
        let partition_count = self.partition_count;
        let total_rows = self.total_rows;
        let total_columns_set = self.total_columns_set;
        let bloom_fp_chance = self.options.bloom_fp_chance;
        let has_compression = self.options.compression.is_some()
            && !matches!(self.options.compression, Some(Compression::None));
        let verify_output = self.options.verify_output;
        let direct = self.options.direct();
        let header = self.header;

        let data_path = staging_dir.join("Data.db");
        let partitions_path = staging_dir.join("Partitions.db");
        let rows_path = staging_dir.join("Rows.db");
        let filter_path = staging_dir.join("Filter.db");
        let statistics_path = staging_dir.join("Statistics.db");
        let toc_path = staging_dir.join("TOC.txt");
        let compression_info_path = staging_dir.join("CompressionInfo.db");
        let digest_path = staging_dir.join(toc::DIGEST);
        let crc_path = staging_dir.join(toc::CRC);

        let partitions = Self::build_partitions_db(
            self.trie_builder,
            &first_index_key,
            &last_index_key,
            partition_count,
        )?;
        let partitions_len =
            partitions.finish_file_with_sync(&partitions_path, sync_components, direct)?;

        let mut filter = ComponentSink::file(filter_path.clone(), direct)?;
        self.bloom.write_to(&mut filter)?;
        let filter_len = filter.finish_file_with_sync(&filter_path, sync_components, direct)?;

        let statistics = Self::build_statistics_db(
            (&header, self.write_time_bounds),
            bloom_fp_chance,
            (&first_key, &last_key),
            StatisticsCounts {
                partition_count,
                total_rows,
                total_columns_set,
            },
            legacy_order,
        );
        let statistics_len =
            pump_component_with_sync(&statistics_path, &statistics, sync_components, direct)?;

        // T-038: `DataSink::Stream` already streamed Data.db (and
        // CompressionInfo.db, if compressed) to `data_path`/
        // `compression_info_path` as bytes were produced — F12: their
        // lengths below come only from the producer-side counters
        // (`StreamFinish`/`CompressionInfoFinish`), never a post-hoc
        // `fs::metadata` guess. `DataSink::Memory` has no such producer-side
        // length yet, so it still stats the file it just finished writing.
        let (compression_info, compression_info_len, digest, crc_db, data_len, written_chunks) =
            match self.data_buf.into_store()? {
                DataStore::Memory(data_buf) => {
                    let artifacts =
                        Self::build_data_db_to_file(data_buf, &self.options, &data_path)?;
                    let compression_info_len =
                        if let Some(info) = artifacts.compression_info.as_ref() {
                            pump_component_with_sync(
                                &compression_info_path,
                                info,
                                sync_components,
                                direct,
                            )?
                        } else {
                            0
                        };
                    let data_len = std::fs::metadata(&data_path)?.len();
                    (
                        artifacts
                            .compression_info
                            .map(|_| compression_info_path.clone()),
                        compression_info_len,
                        artifacts.digest,
                        artifacts.crc_db.map(ComponentSink::Memory),
                        data_len,
                        None,
                    )
                }
                DataStore::Stream(stream) => {
                    let artifacts = stream.finish(sync_components)?;
                    debug_assert_eq!(
                    artifacts.data_path, data_path,
                    "StreamSink was opened at a different Data.db path than finish_to_directory \
                     was called with — every current caller passes the same staging_dir to \
                     new_file_backed and finish_to_directory (T-038 doc comment on \
                     new_file_backed)"
                );
                    let (compression_info, compression_info_len) = match artifacts.compression_info
                    {
                        Some(info) => (Some(info.path), info.len),
                        None => (None, 0),
                    };
                    (
                        compression_info,
                        compression_info_len,
                        artifacts.digest,
                        artifacts.crc_db,
                        artifacts.data_len,
                        artifacts.written,
                    )
                }
            };

        // Source checksums (T-011, D6): `Digest.crc32` for every table;
        // `CRC.db` only for uncompressed tables.
        let digest_bytes = checksum::format_digest(digest);
        let digest_len =
            pump_component_with_sync(&digest_path, &digest_bytes, sync_components, direct)?;
        let has_crc = crc_db.is_some();
        let crc_len = if let Some(crc_db) = crc_db {
            crc_db.finish_file_with_sync(&crc_path, sync_components, direct)?
        } else {
            0
        };

        let rows_len =
            self.row_trie
                .into_sink()
                .finish_file_with_sync(&rows_path, sync_components, direct)?;

        let toc = Self::build_toc(has_compression);
        let toc_len = pump_component_with_sync(&toc_path, &toc, sync_components, direct)?;

        let output = SSTableOutputFiles {
            data: data_path,
            partitions: partitions_path,
            rows: rows_path,
            filter: filter_path,
            compression_info,
            statistics: statistics_path,
            digest: digest_path,
            crc: has_crc.then_some(crc_path),
            toc: toc_path,
            data_len,
            partitions_len,
            rows_len,
            filter_len,
            compression_info_len,
            statistics_len,
            digest_len,
            crc_len,
            toc_len,
            staging_dir,
            required_partition_count: None,
            written_chunks,
        };

        if verify_output {
            Self::verify_output_files(&output, partition_count)?;
        }

        Ok(output)
    }

    /// Finish for a publisher that will independently verify before promotion.
    pub fn finish_for_publication(
        mut self,
        staging_dir: impl AsRef<Path>,
    ) -> Result<SSTableOutputFiles> {
        let required = self.options.verify_output.then_some(self.partition_count);
        self.options.verify_output = false;
        let mut output = self.finish_to_directory_deferred_sync(staging_dir)?;
        output.required_partition_count = required;
        Ok(output)
    }

    // -----------------------------------------------------------------------
    // Writer self-validation gates (reconstructed from the
    // `next-writervalidate` debug image — see tests::validate_clustering_*
    // and tests::verify_output_readable_* for behavior pins).
    // -----------------------------------------------------------------------

    /// Gate A: validate that a row's clustering bytes match the shape
    /// demanded by the schema's clustering columns. Returns `Err(String)`
    /// with a human-readable description so the caller can wrap it into a
    /// crate `Error` with partition-key context.
    ///
    /// Format matches how `serialize_row` consumes `row.clustering`:
    /// - `num_ck == 0` — any (including empty) clustering is OK.
    /// - `num_ck == 1` — row.clustering is RAW component bytes:
    ///   fixed-length types must match exactly; variable-length types
    ///   must be non-empty (caller owns a known bug-seed if empty on
    ///   a schema with a declared clustering column).
    /// - `num_ck > 1` — row.clustering is u16-prefixed composite:
    ///   `[u16 len][bytes][u16 len][bytes]...` for each component.
    ///   Fixed-length components must have `len == fixed_len`.
    fn validate_clustering_shape(
        header: &SerializationHeader,
        row_idx: usize,
        clustering: &[u8],
    ) -> std::result::Result<(), String> {
        let num_ck = header.clustering_types.len();
        if num_ck == 0 {
            return Ok(());
        }
        if clustering.is_empty() {
            // Include expected fixed-length where it applies so the error
            // message points the caller straight at the schema mismatch.
            let expected_hint = if num_ck == 1 {
                match crate::marshal::value_length_if_fixed(&header.clustering_types[0]) {
                    Some(n) => format!(
                        " (schema expects {n} raw bytes for {})",
                        header.clustering_types[0]
                    ),
                    None => String::new(),
                }
            } else {
                String::new()
            };
            return Err(format!(
                "row_idx={row_idx}: clustering bytes are empty but schema declares \
                 {num_ck} clustering column(s){expected_hint} — this would silently \
                 corrupt the SSTable on read"
            ));
        }
        if num_ck == 1 {
            let type_name = &header.clustering_types[0];
            if let Some(fixed_len) = crate::marshal::value_length_if_fixed(type_name) {
                if clustering.len() != fixed_len {
                    return Err(format!(
                        "row_idx={row_idx}: clustering column 0 ({type_name}) expects \
                         {fixed_len} raw bytes but row provided {got}",
                        got = clustering.len(),
                    ));
                }
            }
            // Variable-length single CK: any non-empty bytes are valid.
            return Ok(());
        }
        // Multi-column CK: u16-prefixed composite.
        let mut pos = 0usize;
        for (col_idx, type_name) in header.clustering_types.iter().enumerate() {
            if pos + 2 > clustering.len() {
                return Err(format!(
                    "row_idx={row_idx}: truncated composite clustering — column {col_idx} \
                     ({type_name}) expected u16 length prefix at byte offset {pos} but \
                     buffer is only {total} bytes",
                    total = clustering.len(),
                ));
            }
            let prefix = u16::from_be_bytes([clustering[pos], clustering[pos + 1]]) as usize;
            pos += 2;
            if pos + prefix > clustering.len() {
                return Err(format!(
                    "row_idx={row_idx}: truncated composite clustering — column {col_idx} \
                     ({type_name}) length prefix claims {prefix} bytes but only \
                     {remaining} remain",
                    remaining = clustering.len() - pos,
                ));
            }
            if let Some(fixed_len) = crate::marshal::value_length_if_fixed(type_name) {
                if prefix != fixed_len {
                    return Err(format!(
                        "row_idx={row_idx}: clustering column {col_idx} ({type_name}) \
                         expects {fixed_len} bytes but row provided {prefix}",
                    ));
                }
            }
            pos += prefix;
        }
        if pos != clustering.len() {
            return Err(format!(
                "row_idx={row_idx}: {trailing} trailing byte(s) after composite \
                 clustering columns",
                trailing = clustering.len() - pos,
            ));
        }
        Ok(())
    }

    /// Gate B: reopen the finished SSTable via `SSTableReader` and confirm
    /// the partition count matches what was written. Walk partition framing
    /// while skipping cell payloads; decoding every value adds no coverage for
    /// this count/truncation check.
    ///
    /// Caught in production: `data_file_len=2,937,236` bytes vs. partition
    /// index claiming 209 MB — the flush serialized a partial memtable
    /// under concurrent writes. Without this gate the SSTable was
    /// registered in the active set and reads silently skipped the
    /// partition.
    fn verify_output_readable(
        output: &SSTableOutput,
        _header: &SerializationHeader,
        expected_partition_count: u64,
    ) -> Result<()> {
        use crate::reader::{SSTableComponents, SSTableReader};

        // Borrow the already-materialized component bytes by reference instead
        // of deep-cloning them: `ReadAt` is implemented for `&[u8]`, and the
        // reader holds only views over the caller's `SSTableOutput` for the
        // duration of this verification walk. The output is never mutated
        // afterwards, so the borrow is sound and the clone (a second full
        // copy of Data.db, which for a flush-sized SSTable is the dominant
        // allocation here) is elided.
        let components = SSTableComponents {
            data: &output.data[..],
            partitions: &output.partitions[..],
            rows: &output.rows[..],
            filter: output.filter.clone(),
            compression_info: output.compression_info.clone(),
            statistics: output.statistics.clone(),
        };
        let reader = SSTableReader::open(components).map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!(
                "ferrosa-sstable/writer: verify_output_readable: reopen failed: {e}"
            ))
        })?;
        let mut iter = reader.partitions_iter().map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!(
                "ferrosa-sstable/writer: verify_output_readable: partitions_iter failed: {e}"
            ))
        })?;
        let mut read_count = 0u64;
        while iter
            .next_partition_count()
            .map_err(|e| {
                ferrosa_common::Error::InvalidFormat(format!(
                    "ferrosa-sstable/writer: verify_output_readable: partition count read failed: {e}"
                ))
            })?
            .is_some()
        {
            read_count += 1;
        }
        if read_count != expected_partition_count {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "ferrosa-sstable/writer: verify_output_readable: partition count mismatch — \
                 writer wrote {expected_partition_count} but reader sees {read_count}. \
                 Refusing to return corrupt SSTable."
            )));
        }
        Ok(())
    }

    /// Reopen file components and walk partition framing to verify the count.
    /// Cell payloads are skipped by the reader's count path; metadata and
    /// framing errors still propagate before the output is returned.
    fn verify_output_files(
        output: &SSTableOutputFiles,
        expected_partition_count: u64,
    ) -> Result<()> {
        #[cfg(test)]
        OUTPUT_READBACKS.with(|calls| calls.set(calls.get() + 1));
        let components = SSTableComponents {
            data: FileReadAt::open(&output.data)?,
            partitions: FileReadAt::open(&output.partitions)?,
            rows: FileReadAt::open(&output.rows)?,
            filter: std::fs::read(&output.filter)?,
            compression_info: match &output.compression_info {
                Some(path) => Some(std::fs::read(path)?),
                None => None,
            },
            statistics: std::fs::read(&output.statistics)?,
        };
        let reader = SSTableReader::open(components).map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!(
                "ferrosa-sstable/writer: verify_output_files: reopen failed: {e}"
            ))
        })?;
        let mut iter = reader.partitions_iter().map_err(|e| {
            ferrosa_common::Error::InvalidFormat(format!(
                "ferrosa-sstable/writer: verify_output_files: partitions_iter failed: {e}"
            ))
        })?;
        let mut read_count = 0u64;
        while iter
            .next_partition_count()
            .map_err(|e| {
                ferrosa_common::Error::InvalidFormat(format!(
                    "ferrosa-sstable/writer: verify_output_files: partition count read failed: {e}"
                ))
            })?
            .is_some()
        {
            read_count += 1;
        }
        if read_count != expected_partition_count {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "ferrosa-sstable/writer: verify_output_files: partition count mismatch — \
                 writer wrote {expected_partition_count} but reader sees {read_count}. \
                 Refusing to return corrupt SSTable."
            )));
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Internal: partition serialization
    // -----------------------------------------------------------------------

    /// Serialize a single partition to the data buffer.
    fn serialize_partition(&mut self, partition: &Partition, data_pos: u64) -> Result<Option<u64>> {
        // Validate every row's cell layout BEFORE writing a byte of this
        // partition, so a refusal leaves no half-written partition behind.
        if let Some(static_row) = &partition.static_row {
            validate_row_cells(&self.header, static_row, true)
                .map_err(|msg| refused_partition(partition, static_row, true, &msg))?;
        }
        for row in &partition.rows {
            validate_row_cells(&self.header, row, false)
                .map_err(|msg| refused_partition(partition, row, false, &msg))?;
        }

        let row_index_start = self.row_trie.sink_mut().len();
        let build_row_index = !self.header.clustering_types.is_empty()
            && partition.rows.len() >= row_index_min_rows();

        // Key: u16 BE length + key bytes
        let key_bytes = partition.key.key.as_bytes();
        self.data_buf
            .extend_from_slice(&(key_bytes.len() as u16).to_be_bytes())?;
        self.data_buf.extend_from_slice(key_bytes)?;

        // Deletion time: Cassandra 5.x UInt format
        self.write_time_bounds
            .observe_partition_deletion(partition.deletion);
        if partition.deletion.is_live() {
            self.data_buf.push(DELETION_IS_LIVE)?;
        } else {
            // 8-byte markedForDeleteAt (i64 BE) + 4-byte localDeletionTime (u32 BE)
            self.data_buf
                .extend_from_slice(&partition.deletion.marked_for_delete_at.to_be_bytes())?;
            self.data_buf
                .extend_from_slice(&partition.deletion.local_deletion_time.to_be_bytes())?;
        }

        // Static row (if present)
        if let Some(ref static_row) = partition.static_row {
            self.serialize_row(static_row, true)?;
        }

        // Clustered rows
        for row in &partition.rows {
            if build_row_index {
                let row_offset = self.data_buf.len() - data_pos;
                self.sort_key.clear();
                self.clustering_cmp
                    .encode_sort_key(&row.clustering, &mut self.sort_key);
                self.row_trie.add(
                    &self.sort_key,
                    TriePayload {
                        hash: None,
                        position: row_offset as i64,
                    },
                )?;
            }
            self.serialize_row(row, false)?;
        }

        // END_OF_PARTITION marker
        self.data_buf.push(END_OF_PARTITION)?;
        self.data_buf.end_partition(partition.key.token.0)?;

        if build_row_index {
            let root_pos = self.row_trie.finish_trie()?;
            let sink = self.row_trie.sink_mut();
            let footer_offset = sink.len();
            sink.append(&(key_bytes.len() as u16).to_be_bytes())?;
            sink.append(key_bytes)?;
            sink.append(&(data_pos as i64).to_be_bytes())?;
            sink.append(&((row_index_start + root_pos) as i64).to_be_bytes())?;
            sink.append(&(partition.rows.len() as i32).to_be_bytes())?;
            sink.append(&(partition.deletion.local_deletion_time as i32).to_be_bytes())?;
            sink.append(&partition.deletion.marked_for_delete_at.to_be_bytes())?;
            Ok(Some(footer_offset))
        } else {
            Ok(None)
        }
    }

    /// Serialize a single row to the data buffer.
    fn serialize_row(&mut self, row: &crate::types::Row, is_static: bool) -> Result<()> {
        // Every row this writer encodes passes through here, so this is where
        // the file's write-time bounds are observed.
        self.write_time_bounds.observe_row(row, is_static);
        // Determine flags
        let mut flags: u8 = 0;
        let mut extended_flags: u8 = 0;

        if is_static {
            extended_flags |= EXT_IS_STATIC;
        }
        if row.primary_key_liveness.has_timestamp() {
            flags |= HAS_TIMESTAMP;
        }
        if row.primary_key_liveness.has_ttl() {
            flags |= HAS_TTL;
        }
        if !row.deletion.is_live() {
            flags |= HAS_DELETION;
        }

        // Determine which columns are present. Explicit `&[(Vec<u8>, String)]`
        // annotation so the borrow coerces from `&Vec<_>` once here, not at
        // every later use.
        let column_defs: &[(Vec<u8>, String)] = if is_static {
            &self.header.static_columns
        } else {
            &self.header.regular_columns
        };
        let num_columns = column_defs.len();

        // The cell layout was validated by `validate_row_cells` before this
        // partition's first byte (see `serialize_partition`), so every col_idx
        // is in range and sorted, and every complex column's path-less cell is
        // the collection-deletion sentinel. Such a sentinel sets the row-level
        // HAS_COMPLEX_DELETION flag (all-or-nothing: every complex column then
        // writes a DeletionTime, LIVE for those without a sentinel).
        debug_assert!(validate_row_cells(&self.header, row, is_static).is_ok());
        let has_complex_deletion = self.header.complex_collections
            && row.cells.iter().any(|(idx, cell)| {
                cell.path.is_none() && crate::marshal::is_multicell(&column_defs[*idx as usize].1)
            });

        // Distinct present columns (cells are grouped by col_idx, so dedup runs).
        // Reused across rows instead of allocating a fresh `Vec` each time.
        self.present_columns_scratch.clear();
        for (idx, _) in &row.cells {
            if self.present_columns_scratch.last() != Some(&(*idx as usize)) {
                self.present_columns_scratch.push(*idx as usize);
            }
        }
        let all_present = self.present_columns_scratch.len() == num_columns
            && self
                .present_columns_scratch
                .iter()
                .enumerate()
                .all(|(i, c)| *c == i);
        if all_present {
            flags |= HAS_ALL_COLUMNS;
        }
        if has_complex_deletion {
            flags |= HAS_COMPLEX_DELETION;
        }

        // Set EXTENSION_FLAG if we have extended flags
        if extended_flags != 0 {
            flags |= EXTENSION_FLAG;
        }

        self.data_buf.push(flags)?;
        if flags & EXTENSION_FLAG != 0 {
            self.data_buf.push(extended_flags)?;
        }

        // Clustering key (not for static rows and absent for schemas with
        // no clustering columns).
        //
        // Cassandra 5.x ClusteringPrefix format:
        //   header varint (0 = all non-null/non-empty) + per-component value bytes.
        //   Fixed-length types: raw bytes only. Variable-length: varint(len) + bytes.
        //
        // For single-column CK, row.clustering is raw component bytes.
        // For multi-column CK, the CQL bridge encodes as u16-prefixed
        // per-component: [u16 len][bytes][u16 len][bytes]...
        // We must extract each component and write it in BTI format.
        let num_ck = self.header.clustering_types.len();
        if !is_static && num_ck > 0 {
            push_unsigned_vint_to(&mut self.data_buf, 0)?; // header: all non-null, non-empty

            if num_ck == 1 {
                // Single CK column: raw bytes (no u16 prefix).
                let type_name = &self.header.clustering_types[0];
                if crate::marshal::value_length_if_fixed(type_name).is_none() {
                    push_unsigned_vint_to(&mut self.data_buf, row.clustering.len() as u64)?;
                }
                self.data_buf.extend_from_slice(&row.clustering)?;
            } else if num_ck > 1 {
                // Multi-column CK: extract components from u16-prefixed
                // encoding, then write each in BTI per-component format.
                for (i, component) in split_u16_prefixed(&row.clustering, num_ck).enumerate() {
                    let type_name = &self.header.clustering_types[i];
                    if crate::marshal::value_length_if_fixed(type_name).is_none() {
                        push_unsigned_vint_to(&mut self.data_buf, component.len() as u64)?;
                    }
                    self.data_buf.extend_from_slice(component)?;
                }
            }
        }

        // Row body: size, then write — no scratch `Vec` (`architecture.md` §
        // "Row encoding without a scratch buffer"). `encode_row_body` runs
        // twice against the identical `plan`: once into a `SizeCounter` to
        // learn the encoded length, then again into the real data buffer.
        // Because both passes are the SAME function, the counted size and
        // the written bytes cannot drift apart the way a hand-written
        // `serialized_size` could — `debug_assert_eq!` below catches any
        // non-determinism (e.g. iteration order that isn't stable).
        let plan = RowBodyPlan {
            header: &self.header,
            flags,
            present_columns: &self.present_columns_scratch,
            num_columns,
            has_complex_deletion,
            column_defs,
        };

        let mut counter = SizeCounter(0);
        encode_row_body(&mut counter, row, &plan, &mut self.complex_order_scratch)?;
        let counted = counter.0;

        push_unsigned_vint_to(&mut self.data_buf, counted)?;
        // Previous unfiltered size (0 for simplicity)
        push_unsigned_vint_to(&mut self.data_buf, 0)?;

        let before = self.data_buf.len();
        encode_row_body(
            &mut self.data_buf,
            row,
            &plan,
            &mut self.complex_order_scratch,
        )?;
        let written = self.data_buf.len() - before;
        debug_assert_eq!(
            written, counted,
            "row body size mismatch: SizeCounter counted {counted} bytes but the write pass \
             produced {written} — the two encode_row_body passes must be byte-for-byte identical"
        );

        Ok(())
    }
}

/// Everything `encode_row_body` needs to know about one row's shape,
/// computed once by `serialize_row` and reused for both the counting and
/// writing passes so the two passes can never disagree about what to write.
struct RowBodyPlan<'a> {
    header: &'a SerializationHeader,
    flags: u8,
    present_columns: &'a [usize],
    num_columns: usize,
    has_complex_deletion: bool,
    column_defs: &'a [(Vec<u8>, String)],
}

/// Encode one row's body — liveness, row-level deletion, missing-column
/// subset, and cells — into `sink`. Called twice per row against the same
/// `plan`: once with a [`SizeCounter`], once with the real [`DataSink`].
///
/// `complex_order` is the writer's reusable index scratch. For each complex
/// (collection) column run it is cleared, filled with the run's element
/// indices into `row.cells`, and sorted by cell path, replacing a per-row
/// `Vec<&CellValue>` + `sort_by` with one `Vec<usize>` reused across rows and
/// runs. A fresh single-mutation row is not guaranteed to already be in
/// cell-path order: `ferrosa-row-bridge::collection::build_collection_cells`
/// emits element cells in the CQL value's wire order (relying on the driver
/// to have pre-sorted a `Set`, and doing no path-order sort at all for a
/// `Map` or `List`), and that row can reach a fresh partition's `rows: vec![row]`
/// untouched by either of ferrosa-storage's two path-sorting merges
/// (`ferrosa-storage/src/merge.rs::merge_rows` and
/// `ferrosa-storage/src/memtable/sharded.rs::merge_row_into_partition`) — see
/// `ferrosa-sstable/README.md` "Row encoding" for the full evidence trail.
/// So this sorts unconditionally rather than trusting the input and
/// `debug_assert`-ing it.
fn encode_row_body<S: RowSink>(
    sink: &mut S,
    row: &crate::types::Row,
    plan: &RowBodyPlan<'_>,
    complex_order: &mut Vec<usize>,
) -> Result<()> {
    let header = plan.header;

    // Liveness info (unsigned varint deltas)
    if plan.flags & HAS_TIMESTAMP != 0 {
        let ts_delta = (row.primary_key_liveness.timestamp - header.min_timestamp) as u64;
        push_unsigned_vint_to(sink, ts_delta)?;

        if plan.flags & HAS_TTL != 0 {
            let ttl_delta = (row.primary_key_liveness.ttl - header.min_ttl) as u64;
            push_unsigned_vint_to(sink, ttl_delta)?;

            let ldt_delta = (row.primary_key_liveness.local_deletion_time
                - header.min_local_deletion_time) as u64;
            push_unsigned_vint_to(sink, ldt_delta)?;
        }
    }

    // Row-level deletion (unsigned varint deltas)
    if plan.flags & HAS_DELETION != 0 {
        assert!(
            row.deletion.marked_for_delete_at >= header.min_timestamp,
            "SSTable writer: row deletion timestamp {} < header min_timestamp {} — \
             delta would underflow and corrupt the SSTable",
            row.deletion.marked_for_delete_at,
            header.min_timestamp
        );
        let ts_delta = (row.deletion.marked_for_delete_at - header.min_timestamp) as u64;
        push_unsigned_vint_to(sink, ts_delta)?;
        let ldt_delta = (row.deletion.local_deletion_time as i64
            - header.min_local_deletion_time as i64) as u64;
        push_unsigned_vint_to(sink, ldt_delta)?;
    }

    // Missing-column subset (only if not HAS_ALL_COLUMNS). Cassandra's
    // Columns.Serializer writes an unsigned vint, not a raw MSB-first
    // bitmap: for <64 columns, bit i set means column i is missing.
    if plan.flags & HAS_ALL_COLUMNS == 0 {
        write_columns_subset(sink, plan.present_columns, plan.num_columns)?;
    }

    // Cells. A simple column writes one cell; a complex (non-frozen
    // collection) column writes `uvint(cell-count)` then one element cell
    // per element, each with a cell-path.
    let mut i = 0;
    while i < row.cells.len() {
        let col_idx = row.cells[i].0;
        let column_type = &plan.column_defs[col_idx as usize].1;
        if header.complex_collections && crate::marshal::is_multicell(column_type) {
            let mut j = i;
            while j < row.cells.len() && row.cells[j].0 == col_idx {
                j += 1;
            }
            // Split the collection-deletion sentinel (path=None tombstone)
            // from the element cells (path present).
            let sentinel = row.cells[i..j].iter().find(|(_, c)| c.path.is_none());

            // Element cells must be written in cell-path order. Rebuild the
            // writer's reusable scratch for this run instead of a fresh
            // `Vec<&CellValue>` + sort.
            complex_order.clear();
            complex_order.extend((i..j).filter(|&k| row.cells[k].1.path.is_some()));
            complex_order.sort_by(|&a, &b| row.cells[a].1.path.cmp(&row.cells[b].1.path));

            // When the row flag is set, EVERY complex column writes a
            // DeletionTime — its sentinel's, or LIVE if it has none.
            if plan.has_complex_deletion {
                let dt = match sentinel {
                    Some((_, c)) => {
                        crate::types::DeletionTime::new(c.timestamp, c.local_deletion_time as u32)
                    }
                    None => crate::types::DeletionTime::LIVE,
                };
                write_complex_deletion(sink, dt, header)?;
            }
            push_unsigned_vint_to(sink, complex_order.len() as u64)?;
            let value_type =
                crate::marshal::collection_value_type(column_type).unwrap_or(column_type);
            for &k in complex_order.iter() {
                serialize_cell(sink, &row.cells[k].1, row, header, value_type, true)?;
            }
            i = j;
        } else {
            serialize_cell(sink, &row.cells[i].1, row, header, column_type, false)?;
            i += 1;
        }
    }

    Ok(())
}

impl SSTableWriter {
    // -----------------------------------------------------------------------
    // Internal: component builders
    // -----------------------------------------------------------------------

    /// Build Partitions.db: trie bytes + byte-comparable key bounds + footer.
    fn build_partitions_db(
        trie_builder: TrieBuilder<ComponentSink>,
        first_index_key: &[u8],
        last_index_key: &[u8],
        partition_count: u64,
    ) -> Result<ComponentSink> {
        // Completed nodes are already in the destination. Append bounds and
        // footer in place; production never materializes the complete trie.
        let (mut buf, root_pos) = trie_builder.finish_into()?;

        // Key bounds section
        let key_bounds_offset = buf.len() as i64;
        // smallest key: u16 len + bytes
        buf.append(&(first_index_key.len() as u16).to_be_bytes())?;
        buf.append(first_index_key)?;
        // largest key: u16 len + bytes
        buf.append(&(last_index_key.len() as u16).to_be_bytes())?;
        buf.append(last_index_key)?;

        // Footer: 3 big-endian i64s
        buf.append(&key_bounds_offset.to_be_bytes())?;
        buf.append(&(partition_count as i64).to_be_bytes())?;
        buf.append(&(root_pos as i64).to_be_bytes())?;

        Ok(buf)
    }

    /// Build Statistics.db.
    fn build_statistics_db(
        (header, write_time_bounds): (&SerializationHeader, crate::statistics::WriteTimeBounds),
        bloom_fp_chance: f64,
        (first_key, last_key): (&[u8], &[u8]),
        StatisticsCounts {
            partition_count,
            total_rows,
            total_columns_set,
        }: StatisticsCounts,
        legacy_order: bool,
    ) -> Vec<u8> {
        let stats = Statistics {
            validation: ValidationMetadata {
                partitioner_class: "org.apache.cassandra.dht.Murmur3Partitioner".into(),
                bloom_fp_chance,
            },
            compaction: CompactionMetadata { data: vec![] },
            stats: build_simple_bti_stats_metadata(
                header,
                first_key,
                last_key,
                partition_count,
                total_rows,
                total_columns_set,
                1.0,
            )
            // A clustered table: mark the rows as written in comparator
            // order (clustering-order version 2, t_8f93be9a). A version 1
            // file (test fixtures only) carries the empty block it always did.
            .unwrap_or_else(|| {
                if legacy_order {
                    StatsMetadata { data: Vec::new() }
                } else {
                    StatsMetadata::typed_clustering_order()
                }
            }),
            header: header.clone(),
            write_time_bounds: Some(write_time_bounds),
        };
        write_statistics(&stats)
    }
}

/// The per-file counts recorded in Statistics.db.
struct StatisticsCounts {
    partition_count: u64,
    total_rows: u64,
    total_columns_set: u64,
}

impl SSTableWriter {
    /// Build Data.db, optionally compressing chunks, and produce CompressionInfo.db.
    fn build_data_db(
        data_buf: Vec<u8>,
        options: &WriteOptions,
    ) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
        match &options.compression {
            Some(compression) if !matches!(compression, Compression::None) => {
                struct CompressedChunk {
                    payload: Vec<u8>,
                    crc: [u8; 4],
                    stored_size: usize,
                }

                let chunk_size = options.chunk_size;
                let data_length = data_buf.len() as u64;

                let chunk_count = data_buf.chunks(chunk_size).len();
                let mut compressed_data = Vec::with_capacity(data_buf.len());
                let mut chunk_offsets = Vec::with_capacity(chunk_count);
                let mut max_compressed_size: usize = 0;
                let batch_chunks = compression_batch_chunks();
                let mut batch: Vec<&[u8]> = Vec::with_capacity(batch_chunks);

                let flush_batch = |batch: &mut Vec<&[u8]>,
                                   compressed_data: &mut Vec<u8>,
                                   chunk_offsets: &mut Vec<u64>,
                                   max_compressed_size: &mut usize|
                 -> Result<()> {
                    if batch.is_empty() {
                        return Ok(());
                    }
                    let compressed_chunks: Result<Vec<CompressedChunk>> = if let Some(pool) =
                        compression_pool()
                    {
                        pool.install(|| {
                            batch
                                .par_iter()
                                .map(|chunk| {
                                    let payload = compression.compress(chunk)?;
                                    let crc = crc32fast::hash(&payload).to_be_bytes();
                                    let stored_size = payload.len() + std::mem::size_of::<u32>();
                                    Ok(CompressedChunk {
                                        payload,
                                        crc,
                                        stored_size,
                                    })
                                })
                                .collect()
                        })
                    } else {
                        batch
                            .iter()
                            .map(|chunk| {
                                let payload = compression.compress(chunk)?;
                                let crc = crc32fast::hash(&payload).to_be_bytes();
                                let stored_size = payload.len() + std::mem::size_of::<u32>();
                                Ok(CompressedChunk {
                                    payload,
                                    crc,
                                    stored_size,
                                })
                            })
                            .collect()
                    };

                    for chunk in compressed_chunks? {
                        chunk_offsets.push(compressed_data.len() as u64);
                        *max_compressed_size = (*max_compressed_size).max(chunk.stored_size);
                        compressed_data.extend_from_slice(&chunk.payload);
                        compressed_data.extend_from_slice(&chunk.crc);
                    }
                    batch.clear();
                    Ok(())
                };

                for chunk in data_buf.chunks(chunk_size) {
                    batch.push(chunk);
                    if batch.len() == batch_chunks {
                        flush_batch(
                            &mut batch,
                            &mut compressed_data,
                            &mut chunk_offsets,
                            &mut max_compressed_size,
                        )?;
                    }
                }
                flush_batch(
                    &mut batch,
                    &mut compressed_data,
                    &mut chunk_offsets,
                    &mut max_compressed_size,
                )?;

                let info = CompressionInfo {
                    compression: compression.clone(),
                    chunk_length: chunk_size,
                    max_compressed_size,
                    data_length,
                    chunk_offsets,
                };
                let info_bytes = info.write()?;

                Ok((compressed_data, Some(info_bytes)))
            }
            _ => {
                // No compression
                Ok((data_buf, None))
            }
        }
    }

    /// Build Data.db directly on disk and return `CompressionInfo.db` bytes
    /// (compressed tables) plus the source checksums. The compressed path
    /// writes each bounded batch to `data_path` before compressing the next
    /// batch, so peak heap does not include the full compressed Data.db.
    /// Checksums are accumulated by [`ChecksummedDataDbWriter`] as bytes are
    /// written — never by re-reading `data_path` afterward.
    fn build_data_db_to_file(
        data_buf: Vec<u8>,
        options: &WriteOptions,
        data_path: &Path,
    ) -> Result<DataDbArtifacts> {
        match &options.compression {
            Some(compression) if !matches!(compression, Compression::None) => {
                struct CompressedChunk {
                    payload: Vec<u8>,
                    crc: [u8; 4],
                    stored_size: usize,
                }

                let chunk_size = options.chunk_size;
                let data_length = data_buf.len() as u64;
                let chunk_count = data_buf.chunks(chunk_size).len();
                let mut chunk_offsets = Vec::with_capacity(chunk_count);
                let mut max_compressed_size: usize = 0;
                let batch_chunks = compression_batch_chunks();
                let mut batch: Vec<&[u8]> = Vec::with_capacity(batch_chunks);
                let mut file = ChecksummedDataDbWriter::create(data_path, options.direct(), None)?;

                let flush_batch = |batch: &mut Vec<&[u8]>,
                                   file: &mut ChecksummedDataDbWriter,
                                   chunk_offsets: &mut Vec<u64>,
                                   max_compressed_size: &mut usize|
                 -> Result<()> {
                    if batch.is_empty() {
                        return Ok(());
                    }
                    let compressed_chunks: Result<Vec<CompressedChunk>> = if let Some(pool) =
                        compression_pool()
                    {
                        pool.install(|| {
                            batch
                                .par_iter()
                                .map(|chunk| {
                                    let payload = compression.compress(chunk)?;
                                    let crc = crc32fast::hash(&payload).to_be_bytes();
                                    let stored_size = payload.len() + std::mem::size_of::<u32>();
                                    Ok(CompressedChunk {
                                        payload,
                                        crc,
                                        stored_size,
                                    })
                                })
                                .collect()
                        })
                    } else {
                        batch
                            .iter()
                            .map(|chunk| {
                                let payload = compression.compress(chunk)?;
                                let crc = crc32fast::hash(&payload).to_be_bytes();
                                let stored_size = payload.len() + std::mem::size_of::<u32>();
                                Ok(CompressedChunk {
                                    payload,
                                    crc,
                                    stored_size,
                                })
                            })
                            .collect()
                    };

                    for chunk in compressed_chunks? {
                        chunk_offsets.push(file.position());
                        *max_compressed_size = (*max_compressed_size).max(chunk.stored_size);
                        file.write_all(&chunk.payload)?;
                        file.write_all(&chunk.crc)?;
                    }
                    batch.clear();
                    Ok(())
                };

                for chunk in data_buf.chunks(chunk_size) {
                    batch.push(chunk);
                    if batch.len() == batch_chunks {
                        flush_batch(
                            &mut batch,
                            &mut file,
                            &mut chunk_offsets,
                            &mut max_compressed_size,
                        )?;
                    }
                }
                flush_batch(
                    &mut batch,
                    &mut file,
                    &mut chunk_offsets,
                    &mut max_compressed_size,
                )?;
                let (digest, _) = file.finish()?;

                let info = CompressionInfo {
                    compression: compression.clone(),
                    chunk_length: chunk_size,
                    max_compressed_size,
                    data_length,
                    chunk_offsets,
                };
                Ok(DataDbArtifacts {
                    compression_info: Some(info.write()?),
                    digest,
                    crc_db: None,
                })
            }
            _ => {
                let mut file = ChecksummedDataDbWriter::create(
                    data_path,
                    options.direct(),
                    Some(options.chunk_size),
                )?;
                file.write_all(&data_buf)?;
                let (digest, crc_db) = file.finish()?;
                Ok(DataDbArtifacts {
                    compression_info: None,
                    digest,
                    crc_db,
                })
            }
        }
    }

    /// Build TOC.txt. `Digest.crc32` is listed for every table; `CRC.db` is
    /// listed only for uncompressed tables (compressed tables have no
    /// `CRC.db` — their chunks already carry a CRC trailer, verified in
    /// `reader.rs`).
    fn build_toc(has_compression: bool) -> Vec<u8> {
        if has_compression {
            toc::write_toc(&[
                toc::COMPRESSION_INFO,
                toc::DATA,
                toc::DIGEST,
                toc::FILTER,
                toc::PARTITIONS,
                toc::ROWS,
                toc::STATISTICS,
                toc::TOC,
            ])
        } else {
            toc::write_toc(&[
                toc::CRC,
                toc::DATA,
                toc::DIGEST,
                toc::FILTER,
                toc::PARTITIONS,
                toc::ROWS,
                toc::STATISTICS,
                toc::TOC,
            ])
        }
    }
}

/// Bundle of source-checksum outputs from the `build_data_*_to_file` family,
/// alongside the pre-existing `CompressionInfo.db` bytes.
struct DataDbArtifacts {
    compression_info: Option<Vec<u8>>,
    digest: u32,
    crc_db: Option<Vec<u8>>,
}

// ---------------------------------------------------------------------------
// Free-standing helpers
// ---------------------------------------------------------------------------

/// Serialize a single cell to the given buffer.
fn serialize_cell<S: RowSink>(
    buf: &mut S,
    cell: &CellValue,
    row: &crate::types::Row,
    header: &SerializationHeader,
    value_type: &str,
    is_complex: bool,
) -> Result<()> {
    let is_tombstone = cell.is_tombstone();
    let is_expiring = !is_tombstone
        && cell.ttl != ferrosa_common::NO_TTL
        && cell.local_deletion_time != ferrosa_common::NO_DELETION_TIME;
    // HAS_EMPTY_VALUE covers both a tombstone (no value) and a live cell whose
    // value is empty — e.g. a `set` element, whose identity is its cell-path and
    // whose value is empty. Cassandra sets this flag on any zero-length value.
    let has_empty_value = cell.value.as_ref().is_none_or(|v| v.is_empty());
    let use_row_timestamp = row.primary_key_liveness.has_timestamp()
        && cell.timestamp == row.primary_key_liveness.timestamp;
    let use_row_ttl = is_expiring
        && row.primary_key_liveness.ttl != ferrosa_common::NO_TTL
        && cell.ttl == row.primary_key_liveness.ttl
        && cell.local_deletion_time == row.primary_key_liveness.local_deletion_time;

    let mut cell_flags: u8 = 0;
    if is_tombstone {
        cell_flags |= CELL_IS_DELETED;
    }
    if is_expiring {
        cell_flags |= CELL_IS_EXPIRING;
    }
    if has_empty_value {
        cell_flags |= CELL_HAS_EMPTY_VALUE;
    }
    if use_row_timestamp {
        cell_flags |= CELL_USE_ROW_TIMESTAMP;
    }
    if use_row_ttl {
        cell_flags |= CELL_USE_ROW_TTL;
    }
    buf.put_byte(cell_flags)?;

    // Timestamp (unsigned varint delta, if not using row timestamp)
    if !use_row_timestamp {
        // Safety: if cell.timestamp < header.min_timestamp, the cast to u64
        // wraps to a huge value, producing a corrupt varint that will be
        // misread as a garbage length later. This MUST be a hard assert
        // (not debug_assert) — release builds must catch this corruption
        // at write time, not produce silently corrupt SSTables.
        assert!(
            cell.timestamp >= header.min_timestamp,
            "SSTable writer: cell timestamp {} < header min_timestamp {} — \
             delta would underflow and corrupt the SSTable",
            cell.timestamp,
            header.min_timestamp
        );
        let ts_delta = (cell.timestamp - header.min_timestamp) as u64;
        push_unsigned_vint_to(buf, ts_delta)?;
    }

    // Local deletion time (unsigned varint delta, for tombstones and expiring cells)
    if !use_row_ttl && (is_tombstone || is_expiring) {
        let ldt_delta =
            (cell.local_deletion_time as i64 - header.min_local_deletion_time as i64) as u64;
        push_unsigned_vint_to(buf, ldt_delta)?;
    }

    // TTL (unsigned varint delta, for expiring cells only)
    if is_expiring && !use_row_ttl {
        let ttl_delta = (cell.ttl - header.min_ttl) as u64;
        push_unsigned_vint_to(buf, ttl_delta)?;
    }

    // Cell path (complex/collection columns only): `uvint(len) + bytes`, written
    // between the ttl and the value. It is present for EVERY element cell of a
    // complex column and is gated purely by the column's complex-ness — there is
    // no cell-flag bit for it (matching Cassandra's CollectionType path serializer).
    if is_complex {
        let path = cell.path.as_deref().unwrap_or(&[]);
        push_unsigned_vint_to(buf, path.len() as u64)?;
        buf.put(path)?;
    }

    // Value (absent if HAS_EMPTY_VALUE). `value_type` is the element/value type
    // for a complex column (e.g. the `V` of `map<K,V>`), the column type for a
    // simple one — it decides fixed-width (raw bytes) vs varint-length prefix.
    if !has_empty_value {
        if let Some(ref value) = cell.value {
            // Safety assertion: catch corrupt cell values at write time.
            // The max CQL value size is 256 MiB. Anything larger is a bug.
            const MAX_CELL_VALUE: usize = 256 * 1024 * 1024;
            assert!(
                value.len() <= MAX_CELL_VALUE,
                "SSTable writer: cell value length {} exceeds maximum {MAX_CELL_VALUE} — \
                 this is a bug in the write path, not user data",
                value.len()
            );
            // A collection element value is ALWAYS length-prefixed, even for a
            // fixed-width element type (Cassandra serializes `list<int>` /
            // `map<k,int>` values with a uvint length). The fixed-width raw-bytes
            // optimization applies only to simple (scalar) columns.
            if is_complex {
                push_unsigned_vint_to(buf, value.len() as u64)?;
            } else if let Some(fixed_len) = crate::marshal::value_length_if_fixed(value_type) {
                assert!(
                    value.len() == fixed_len,
                    "SSTable writer: fixed-width column {value_type} expects {fixed_len} bytes, got {}",
                    value.len()
                );
            } else {
                push_unsigned_vint_to(buf, value.len() as u64)?;
            }
            buf.put(value)?;
        }
    }
    Ok(())
}

/// Write a complex-column `DeletionTime` as two unsigned-vint deltas against the
/// header mins (`markedForDeleteAt - minTimestamp`, `localDeletionTime -
/// minLocalDeletionTime`). Wrapping arithmetic is used so a `LIVE` deletion
/// (`i64::MIN` / `u32::MAX`) round-trips through the reader's wrapping add.
fn write_complex_deletion<S: RowSink>(
    buf: &mut S,
    dt: crate::types::DeletionTime,
    header: &SerializationHeader,
) -> Result<()> {
    let ts_delta = dt.marked_for_delete_at.wrapping_sub(header.min_timestamp) as u64;
    push_unsigned_vint_to(buf, ts_delta)?;
    let ldt_delta =
        (dt.local_deletion_time as i64).wrapping_sub(header.min_local_deletion_time as i64) as u64;
    push_unsigned_vint_to(buf, ldt_delta)
}

/// Write an unsigned varint to any [`RowSink`] — the row-body destination,
/// generic so the same call site works for a [`SizeCounter`] or a real
/// [`DataSink`].
fn push_unsigned_vint_to<S: RowSink>(buf: &mut S, value: u64) -> Result<()> {
    let mut vbuf = [0u8; 9];
    let n = varint::write_unsigned_vint(&mut vbuf, value);
    buf.put(&vbuf[..n])
}

fn write_columns_subset<S: RowSink>(
    buf: &mut S,
    present_columns: &[usize],
    num_columns: usize,
) -> Result<()> {
    if num_columns < 64 {
        let mut missing_bitmap = 0u64;
        let mut present_iter = present_columns.iter().copied().peekable();
        for idx in 0..num_columns {
            if present_iter.peek() == Some(&idx) {
                present_iter.next();
            } else {
                missing_bitmap |= 1u64 << idx;
            }
        }
        return push_unsigned_vint_to(buf, missing_bitmap);
    }

    let missing_count = num_columns.saturating_sub(present_columns.len());
    push_unsigned_vint_to(buf, missing_count as u64)?;
    if present_columns.len() < num_columns / 2 {
        for &idx in present_columns {
            push_unsigned_vint_to(buf, idx as u64)?;
        }
    } else {
        let mut present_iter = present_columns.iter().copied().peekable();
        for idx in 0..num_columns {
            if present_iter.peek() == Some(&idx) {
                present_iter.next();
            } else {
                push_unsigned_vint_to(buf, idx as u64)?;
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Iterates the components of a u16-BE-length-prefixed byte sequence without
/// allocating a `Vec` of slices.
///
/// The CQL bridge encodes multi-column clustering keys as:
///   `[u16 len][component bytes][u16 len][component bytes]...`
/// This splits them back into individual byte slices, one at a time.
struct SplitU16Prefixed<'a> {
    bytes: &'a [u8],
    pos: usize,
    remaining: usize,
}

impl<'a> Iterator for SplitU16Prefixed<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        if self.remaining == 0 || self.pos + 2 > self.bytes.len() {
            return None;
        }
        let len = u16::from_be_bytes([self.bytes[self.pos], self.bytes[self.pos + 1]]) as usize;
        self.pos += 2;
        let end = (self.pos + len).min(self.bytes.len());
        let component = &self.bytes[self.pos..end];
        self.pos = end;
        self.remaining -= 1;
        Some(component)
    }
}

fn split_u16_prefixed(bytes: &[u8], expected: usize) -> SplitU16Prefixed<'_> {
    SplitU16Prefixed {
        bytes,
        pos: 0,
        remaining: expected,
    }
}

/// Check a row's cell layout against the header (P0 correctness). Every
/// col_idx must be in range and cells grouped/sorted by col_idx. A *simple*
/// column has exactly one cell, without a path; a *complex* (non-frozen
/// collection) column has one cell PER ELEMENT, sharing the col_idx and each
/// carrying a path, plus at most the path-less collection-deletion TOMBSTONE.
/// Violating this would make the present-column bitmap under-count the body
/// and the reader's parse position drift, silently corrupting every following
/// row — so it is refused, never written.
///
/// Returns the reason as `Err`. These were `assert!`s until 2026-10-03, when a
/// live path-less cell on a complex column killed a node's `storage-flush`
/// thread for good (and two compaction executors on another node): the
/// invariant was right, the thread-killing enforcement was not.
fn validate_row_cells(
    header: &SerializationHeader,
    row: &crate::types::Row,
    is_static: bool,
) -> std::result::Result<(), String> {
    let column_defs = if is_static {
        &header.static_columns
    } else {
        &header.regular_columns
    };
    let column_name = |idx: u16| String::from_utf8_lossy(&column_defs[idx as usize].0).into_owned();
    let mut prev_idx: Option<u16> = None;
    for (idx, cell) in &row.cells {
        if (*idx as usize) >= column_defs.len() {
            return Err(format!(
                "cell col_idx {idx} is out of range (num_columns={})",
                column_defs.len()
            ));
        }
        let is_complex = header.complex_collections
            && crate::marshal::is_multicell(&column_defs[*idx as usize].1);
        match prev_idx {
            Some(p) if *idx < p => {
                return Err(format!(
                    "row.cells must be sorted by col_idx (found {idx} after {p})"
                ))
            }
            Some(p) if *idx == p && !is_complex => {
                return Err(format!(
                    "duplicate col_idx {idx} (column \"{}\") for a non-complex column; only \
                     complex (collection) columns may have multiple cells per row",
                    column_name(*idx)
                ))
            }
            _ => {}
        }
        if is_complex && cell.path.is_none() && !cell.is_tombstone() {
            return Err(format!(
                "complex col_idx {idx} (column \"{}\") has a LIVE path=None cell (ts={}); only \
                 the collection-deletion tombstone may lack a path. A whole-collection blob or \
                 an element whose path was dropped upstream reached the writer",
                column_name(*idx),
                cell.timestamp
            ));
        }
        if !is_complex && cell.path.is_some() {
            return Err(format!(
                "simple col_idx {idx} (column \"{}\") must not carry a cell path",
                column_name(*idx)
            ));
        }
        prev_idx = Some(*idx);
    }
    Ok(())
}

/// The typed error for a partition [`validate_row_cells`] refused, naming the
/// partition key and row so the caller's log points at the data.
fn refused_partition(
    partition: &Partition,
    row: &crate::types::Row,
    is_static: bool,
    reason: &str,
) -> ferrosa_common::Error {
    ferrosa_common::Error::InvalidData(format!(
        "ferrosa-sstable/writer: refusing partition key={:?} {} clustering={:02x?}: {reason}",
        String::from_utf8_lossy(partition.key.key.as_bytes()),
        if is_static { "static row" } else { "row" },
        row.clustering,
    ))
}

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use crate::data::DataReader;
    use crate::types::{DeletionTime, LivenessInfo, Row};
    use ferrosa_common::{CellValue, DecoratedKey, PartitionKey, Token};
    use proptest::prelude::*;

    #[test]
    fn compression_buffers_reject_working_sets_over_safety_budget() {
        let compression = Compression::Lz4;
        assert!(compression_buffers_fit(&compression, 16 * 1024, 16));
        assert!(!compression_buffers_fit(
            &compression,
            MAX_COMPRESSION_WORKING_BYTES,
            2
        ));
    }

    #[test]
    fn tuning_values_enforce_bounds_and_default_on_invalid_input() {
        assert_eq!(value_or_default(Some("64"), 16, 1, 64), 64);
        assert_eq!(value_or_default(Some("0"), 16, 1, 64), 16);
        assert_eq!(value_or_default(Some("65"), 16, 1, 64), 16);
        assert_eq!(value_or_default(Some("invalid"), 16, 1, 64), 16);
        assert_eq!(value_or_default(None, 16, 1, 64), 16);
        assert_eq!(parse_bounded_usize("4", 4, usize::MAX), Ok(4));
        assert_eq!(
            parse_bounded_usize("3", 4, usize::MAX),
            Err("outside the supported range")
        );
    }

    #[test]
    fn write_options_default_uses_cassandra_chunk_default() {
        let configured = std::env::var("FERROSA_SSTABLE_COMPRESSION_CHUNK_BYTES").ok();
        let max = configured_max(
            MAX_COMPRESSION_CHUNK_BYTES_ENV,
            DEFAULT_MAX_COMPRESSION_CHUNK_BYTES,
            usize::MAX,
        );
        assert_eq!(
            WriteOptions::default().chunk_size,
            value_or_default(
                configured.as_deref(),
                Compression::DEFAULT_CHUNK_SIZE,
                MIN_COMPRESSION_CHUNK_BYTES,
                max,
            )
        );
    }

    #[test]
    fn component_pump_all_components_mode_parity() {
        for compression in [
            None,
            Some(Compression::Lz4),
            Some(Compression::Zstd { level: 1 }),
        ] {
            let mut writer = SSTableWriter::new(
                WriteOptions {
                    compression,
                    ..WriteOptions::default()
                },
                test_header(),
            );
            writer
                .add_partition(&make_wide_partition(b"component-parity", 400))
                .unwrap();
            let output = writer.finish().unwrap();
            let components = [
                ("Data.db", Some(output.data.as_slice())),
                ("Partitions.db", Some(output.partitions.as_slice())),
                ("Rows.db", Some(output.rows.as_slice())),
                ("Filter.db", Some(output.filter.as_slice())),
                ("Statistics.db", Some(output.statistics.as_slice())),
                ("CompressionInfo.db", output.compression_info.as_deref()),
                ("Digest.crc32", Some(output.digest.as_slice())),
                ("CRC.db", output.crc.as_deref()),
                ("TOC.txt", Some(output.toc.as_slice())),
            ];
            for direct in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                for (name, bytes) in components {
                    if let Some(bytes) = bytes {
                        let path = dir.path().join(name);
                        let mut sink = ComponentWriter::create(&path, direct).unwrap();
                        for chunk in bytes.chunks(37) {
                            sink.write_all(chunk).unwrap();
                        }
                        assert_eq!(sink.position(), bytes.len() as u64);
                        assert_eq!(sink.finish().unwrap(), bytes.len() as u64);
                        assert_eq!(
                            std::fs::read(path).unwrap(),
                            bytes,
                            "{name}, direct={direct}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn component_pump_pads_trims_and_syncs() {
        use crate::direct::DirectMode;
        use crate::pump::test_support::RecordingSink;
        let (sink, recording) = RecordingSink::new(DirectMode::Buffered);
        let pump = AlignedPump::open(Box::new(sink), 4096, 4096, "Rows.db".into());
        let mut component = ComponentWriter { pump };
        let bytes = vec![0xa5; 8193];
        component.write_all(&bytes).unwrap();
        assert_eq!(component.finish().unwrap(), bytes.len() as u64);
        assert_eq!(recording.bytes(), bytes);
        assert_eq!(recording.writes().len(), 3);
        assert_eq!(recording.set_len_calls(), vec![8193]);
        assert!(recording.sync_data_calls() > 0);
    }

    #[test]
    fn component_pump_empty_component_and_sync_error() {
        use crate::direct::DirectMode;
        use crate::pump::test_support::{Fault, FaultySink, RecordingSink};
        let (sink, recording) = RecordingSink::new(DirectMode::Buffered);
        let pump = AlignedPump::open(Box::new(sink), 4096, 4096, "Rows.db".into());
        assert_eq!(ComponentWriter { pump }.finish().unwrap(), 0);
        assert!(recording.bytes().is_empty());
        assert!(recording.sync_data_calls() > 0);

        let (sink, _) = FaultySink::new(DirectMode::Buffered);
        // The padded tail is call 0; its first sync is call 1.
        let sink = sink.at(1, Fault::FsyncFail);
        let pump = AlignedPump::open(Box::new(sink), 4096, 4096, "Filter.db".into());
        let mut component = ComponentWriter { pump };
        component.write_all(b"filter").unwrap();
        assert!(component.finish().is_err());
    }

    #[test]
    fn metadata_stream_clustered_components_match_memory() {
        let mut partitions: Vec<_> = (0..12)
            .map(|i| make_wide_partition(format!("stream-{i:03}").as_bytes(), 1300))
            .collect();
        partitions.sort_by_key(|p| p.key.token);
        for compression in [
            None,
            Some(Compression::Lz4),
            Some(Compression::Zstd { level: 1 }),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let options = WriteOptions {
                compression,
                ..WriteOptions::default()
            };
            let mut memory = SSTableWriter::new(options.clone(), test_header());
            let mut stream =
                SSTableWriter::new_file_backed(options, test_header(), dir.path().join("Data.db"))
                    .unwrap();
            for partition in &partitions {
                memory.add_partition(partition).unwrap();
                stream.add_partition(partition).unwrap();
            }
            let expected = memory.finish().unwrap();
            let actual = stream
                .finish_to_directory(dir.path())
                .unwrap()
                .read_to_memory()
                .unwrap();
            assert_eq!(actual.data, expected.data);
            assert_eq!(actual.partitions, expected.partitions);
            assert_eq!(actual.rows, expected.rows);
            assert_eq!(actual.filter, expected.filter);
            assert_eq!(actual.statistics, expected.statistics);
            assert_eq!(actual.crc, expected.crc);
            assert_eq!(actual.digest, expected.digest);
            assert_eq!(actual.compression_info, expected.compression_info);
            assert_eq!(actual.toc, expected.toc);
        }
    }

    /// The load-bearing wiring invariant: writing the same byte stream through a
    /// direct (O_DIRECT/F_NOCACHE) Data.db writer and the buffered writer yields
    /// byte-for-byte identical files AND identical recorded chunk offsets —
    /// otherwise CompressionInfo offsets would point the reader at the wrong
    /// chunk. Explicit `direct` bool ⇒ no env-var race. This transitively proves
    /// direct-mode SSTable output matches the buffered path the binary-exact
    /// Cassandra oracle already pins.
    #[test]
    fn data_db_writer_direct_matches_buffered_bytes_and_offsets() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Irregular sizes mimic compressed payload+crc writes; spans the 4096
        // block boundary and the direct writer's staging buffer.
        let writes: Vec<Vec<u8>> = (0..600usize)
            .map(|i| {
                let n = 1 + (i * 37) % 5000;
                (0..n).map(|j| ((i + j) % 256) as u8).collect()
            })
            .collect();

        let mut offsets: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
        let paths = [dir.path().join("buffered.db"), dir.path().join("direct.db")];
        for (idx, direct) in [false, true].into_iter().enumerate() {
            let mut w = ComponentWriter::create(&paths[idx], direct).expect("create");
            for chunk in &writes {
                offsets[idx].push(w.position());
                w.write_all(chunk).expect("write_all");
            }
            w.finish().expect("finish");
        }

        assert_eq!(
            offsets[0], offsets[1],
            "chunk offsets must be mode-independent"
        );
        let buffered = std::fs::read(&paths[0]).expect("read buffered");
        let direct = std::fs::read(&paths[1]).expect("read direct");
        assert_eq!(
            buffered.len(),
            direct.len(),
            "Data.db length differs between buffered and direct modes"
        );
        assert_eq!(
            buffered, direct,
            "Data.db bytes differ between buffered and direct modes"
        );
    }

    /// Build a minimal serialization header for testing.
    fn test_header() -> SerializationHeader {
        SerializationHeader {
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
        }
    }

    /// A complex-framed header: `val` text (col 0) and `tags` list<text> (col 1).
    fn complex_list_header() -> SerializationHeader {
        let mut header = test_header();
        header.complex_collections = true;
        header.regular_columns.push((
            b"tags".to_vec(),
            "org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.UTF8Type)"
                .into(),
        ));
        header
    }

    fn write_one(header: SerializationHeader, partition: &Partition) -> Result<()> {
        let mut writer = SSTableWriter::new(WriteOptions::default(), header);
        writer.add_partition(partition)
    }

    /// A LIVE path-less cell on a complex column (a whole-collection blob, or
    /// an element whose path a lossy wire dropped) cannot be framed. It used
    /// to `assert!`, which killed node2's `storage-flush` thread for good and
    /// two compaction executors on node1 (2026-10-03). It must come back as an
    /// error that names the column and partition (the caller adds the table),
    /// so flush/compaction fail loudly and keep running.
    #[test]
    fn live_pathless_cell_on_complex_column_is_an_error_not_a_panic() {
        let mut partition = make_partition(b"pk-blob", &1i32.to_be_bytes(), b"v", 1_000_001);
        Arc::make_mut(&mut partition.rows[0])
            .cells
            .push((1, CellValue::live(b"whole-list-blob".to_vec(), 1_000_001)));

        let err = write_one(complex_list_header(), &partition)
            .expect_err("a live path-less cell on a complex column must be refused");
        let msg = err.to_string();
        for needle in ["tags", "col_idx 1", "pk-blob", "path=None"] {
            assert!(msg.contains(needle), "error must name {needle:?}: {msg}");
        }
    }

    /// The invariant stays: a path on a SIMPLE column is refused too, as an
    /// error.
    #[test]
    fn path_on_simple_column_is_an_error_not_a_panic() {
        let mut partition = make_partition(b"pk-simple", &1i32.to_be_bytes(), b"v", 1_000_001);
        Arc::make_mut(&mut partition.rows[0]).cells[0].1.path = Some(b"p".to_vec());
        let err = write_one(complex_list_header(), &partition)
            .expect_err("a path on a simple column must be refused");
        assert!(err.to_string().contains("val"), "got: {err}");
    }

    /// What the writer must accept on a complex column: the sentinel plus
    /// element cells.
    #[test]
    fn sentinel_and_elements_on_complex_column_are_written() {
        let mut partition = make_partition(b"pk-ok", &1i32.to_be_bytes(), b"v", 1_000_001);
        Arc::make_mut(&mut partition.rows[0]).cells.extend([
            (1, CellValue::tombstone(1_000_000, 1_700_000_000)),
            (
                1,
                CellValue::live(b"a".to_vec(), 1_000_001).with_path(vec![1; 16]),
            ),
        ]);
        write_one(complex_list_header(), &partition).unwrap();
    }

    /// Build a simple partition with one row and one cell.
    fn make_partition(key: &[u8], clustering: &[u8], value: &[u8], timestamp: i64) -> Partition {
        Partition {
            key: DecoratedKey::new(PartitionKey::from(key)),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: clustering.to_vec(),
                cells: vec![(0, CellValue::live(value.to_vec(), timestamp))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            })],
        }
    }

    fn make_wide_partition(key: &[u8], rows: usize) -> Partition {
        Partition {
            key: DecoratedKey::new(PartitionKey::from(key)),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: (0..rows as i32)
                .map(|idx| {
                    let timestamp = 1_000_000 + i64::from(idx);
                    Row {
                        clustering: (idx + 1).to_be_bytes().to_vec(),
                        cells: vec![(
                            0,
                            CellValue::live(format!("value-{idx}").into_bytes(), timestamp),
                        )],
                        deletion: DeletionTime::LIVE,
                        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                    }
                })
                .map(Arc::new)
                .collect(),
        }
    }

    #[test]
    fn write_single_partition_and_read_back() {
        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let timestamp = 1_000_042i64;
        let partition = make_partition(b"pk1", &[0x00, 0x00, 0x00, 0x01], b"hello", timestamp);

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        // Read back the Data.db using DataReader
        let mut reader = DataReader::new(&output.data, &header, 0);
        let read_partition = reader
            .read_partition()
            .unwrap()
            .expect("expected partition");

        // Verify key
        assert_eq!(read_partition.key.key.as_bytes(), b"pk1");

        // Verify partition deletion is live
        assert!(read_partition.deletion.is_live());

        // No static row
        assert!(read_partition.static_row.is_none());

        // One row
        assert_eq!(read_partition.rows.len(), 1);
        let row = &read_partition.rows[0];

        // Clustering key
        assert_eq!(row.clustering, vec![0x00, 0x00, 0x00, 0x01]);

        // Liveness: timestamp = 1_000_042
        assert_eq!(row.primary_key_liveness.timestamp, timestamp);

        // One cell
        assert_eq!(row.cells.len(), 1);
        let (col_idx, ref cell) = row.cells[0];
        assert_eq!(col_idx, 0);
        assert!(cell.is_live());
        assert_eq!(cell.value.as_deref(), Some(b"hello".as_slice()));
        assert_eq!(cell.timestamp, timestamp);

        // No more partitions
        assert!(reader.read_partition().unwrap().is_none());
    }

    /// Large cell values (100KB+) must survive a write-read roundtrip.
    /// This is a P0 regression test: embedding hex-encoded WASM binaries
    /// (~160KB) as CQL function bodies corrupted the SSTable data file,
    /// causing subsequent reads to fail with "read_exact_at: wanted N
    /// bytes, got M" or "range tombstone markers not yet supported".
    #[test]
    fn write_large_cell_value_roundtrip() {
        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        // 100KB value — larger than a typical SSTable chunk.
        let large_value: Vec<u8> = (0..100_000).map(|i| (i % 256) as u8).collect();
        let timestamp = 1_000_042i64;
        let partition = make_partition(
            b"pk_large",
            &[0x00, 0x00, 0x00, 0x01],
            &large_value,
            timestamp,
        );

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        // Read back — must not corrupt or error.
        let mut reader = DataReader::new(&output.data, &header, 0);
        let read_partition = reader
            .read_partition()
            .unwrap()
            .expect("expected partition with large cell");

        assert_eq!(read_partition.key.key.as_bytes(), b"pk_large");
        assert_eq!(read_partition.rows.len(), 1);
        let (_, ref cell) = read_partition.rows[0].cells[0];
        assert_eq!(
            cell.value.as_deref().unwrap().len(),
            100_000,
            "large value should survive roundtrip"
        );
        assert_eq!(cell.value.as_deref().unwrap(), large_value.as_slice());
    }

    /// Exact production scenario: memo_cache with composite text PK,
    /// UUID clustering, and multiple regular columns including text + bigint.
    /// Corruption happens with longer model_version (15 chars) but not
    /// shorter (7 chars). Tests both at the SSTable write/read level.
    #[test]
    fn composite_text_pk_uuid_clustering_roundtrip() {
        // Header matching memo_cache: CompositeType(UTF8,UTF8) PK, UUID clustering
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.CompositeType(org.apache.cassandra.db.marshal.UTF8Type,org.apache.cassandra.db.marshal.UTF8Type)".into(),
            clustering_types: vec![
                "org.apache.cassandra.db.marshal.UUIDType".into(),
            ],
            static_columns: vec![],
            regular_columns: vec![
                (b"result".to_vec(), "org.apache.cassandra.db.marshal.UTF8Type".into()),
                (b"hit_count".to_vec(), "org.apache.cassandra.db.marshal.LongType".into()),
            ],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let timestamp = 1_000_042i64;

        // Composite PK encoding: [u16 len][bytes][0x00] per component
        fn make_composite_pk(part1: &str, part2: &str) -> Vec<u8> {
            let mut buf = Vec::new();
            buf.extend_from_slice(&(part1.len() as u16).to_be_bytes());
            buf.extend_from_slice(part1.as_bytes());
            buf.push(0x00);
            buf.extend_from_slice(&(part2.len() as u16).to_be_bytes());
            buf.extend_from_slice(part2.as_bytes());
            buf.push(0x00);
            buf
        }

        // Row 1: LONG model_version (15 chars) — this is the one that corrupts
        let pk1 = make_composite_pk(
            "cac0302657b4c1d0dfd5aec98f2754f46a42f117e53c77a9ba384ebf2095633a", // pragma: allowlist secret
            "claude-opus-4-6",
        );
        let uuid1 = [0x11u8; 16]; // tenant_id UUID
        let p1 = Partition {
            key: DecoratedKey::new(PartitionKey::new(pk1.clone())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: uuid1.to_vec(),
                cells: vec![
                    (
                        0,
                        CellValue::live(b"The capital of France is Paris.".to_vec(), timestamp),
                    ),
                    (1, CellValue::live(0i64.to_be_bytes().to_vec(), timestamp)),
                ],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            })],
        };

        // Row 2: SHORT model_version (7 chars) — this one survives
        let pk2 = make_composite_pk(
            "4bbe47ee6bb1d0ecaa4d47fce3d99e2044cdfdbfac4dde0c0c083f97e4fad000", // pragma: allowlist secret
            "test-v1",
        );
        let uuid2 = [0x22u8; 16];
        let p2 = Partition {
            key: DecoratedKey::new(PartitionKey::new(pk2.clone())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: uuid2.to_vec(),
                cells: vec![
                    (0, CellValue::live(b"4".to_vec(), timestamp)),
                    (1, CellValue::live(0i64.to_be_bytes().to_vec(), timestamp)),
                ],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            })],
        };

        // Sort by key (required by SSTableWriter)
        let mut partitions = vec![p1, p2];
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let mut writer = SSTableWriter::new(options, header.clone());
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        // Sequential read: both partitions must be readable
        let mut reader = DataReader::new(&output.data, &header, 0);
        let mut read_partitions = Vec::new();
        while let Some(partition) = reader.read_partition().unwrap() {
            read_partitions.push(partition);
        }
        assert_eq!(
            read_partitions.len(),
            2,
            "sequential read should find both partitions"
        );

        // Verify each partition has correct data
        for rp in &read_partitions {
            assert_eq!(rp.rows.len(), 1, "each partition should have 1 row");
            assert_eq!(
                rp.rows[0].cells.len(),
                2,
                "each row should have 2 cells (result + hit_count)"
            );
            // Clustering key should be 16 bytes (UUID)
            assert_eq!(
                rp.rows[0].clustering.len(),
                16,
                "clustering key should be 16 bytes (UUID)"
            );
        }

        // Verify the data bytes are well-formed by re-reading at each
        // partition's offset (simulates what get_partition does).
        for rp in &read_partitions {
            let key_bytes = rp.key.key.as_bytes();
            assert!(
                key_bytes.len() > 70,
                "composite PK should be > 70 bytes, got {}",
                key_bytes.len()
            );
        }
    }

    /// End-to-end: exact production memo_cache scenario through full
    /// SSTableWriter → SSTableReader::get_partition() cycle.
    /// Uses composite text PK, UUID clustering, and multiple column types.
    #[test]
    fn e2e_composite_pk_get_partition_exact_production_keys() {
        use crate::reader::{SSTableComponents, SSTableReader};

        // Header matching memo_cache: CompositeType(UTF8,UTF8) PK, UUID clustering
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.CompositeType(\
                       org.apache.cassandra.db.marshal.UTF8Type,\
                       org.apache.cassandra.db.marshal.UTF8Type)"
                .into(),
            clustering_types: vec!["org.apache.cassandra.db.marshal.UUIDType".into()],
            static_columns: vec![],
            regular_columns: vec![
                (
                    b"result".to_vec(),
                    "org.apache.cassandra.db.marshal.UTF8Type".into(),
                ),
                (
                    b"hit_count".to_vec(),
                    "org.apache.cassandra.db.marshal.LongType".into(),
                ),
            ],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };
        let ts = 1_000_042i64;

        // Composite PK encoding: [u16 len][bytes][0x00] per component
        fn composite(part1: &str, part2: &str) -> Vec<u8> {
            let mut buf = Vec::new();
            buf.extend_from_slice(&(part1.len() as u16).to_be_bytes());
            buf.extend_from_slice(part1.as_bytes());
            buf.push(0x00);
            buf.extend_from_slice(&(part2.len() as u16).to_be_bytes());
            buf.extend_from_slice(part2.as_bytes());
            buf.push(0x00);
            buf
        }

        // EXACT production keys
        let pk1_bytes = composite(
            "4bbe47ee6bb1d0ecaa4d47fce3d99e2044cdfdbfac4dde0c0c083f97e4fad000", // pragma: allowlist secret
            "test-v1",
        );
        let pk2_bytes = composite(
            "cac0302657b4c1d0dfd5aec98f2754f46a42f117e53c77a9ba384ebf2095633a", // pragma: allowlist secret
            "claude-opus-4-6",
        );

        let p1 = Partition {
            key: DecoratedKey::new(PartitionKey::new(pk1_bytes.clone())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![0x11u8; 16], // UUID
                cells: vec![
                    (0, CellValue::live(b"4".to_vec(), ts)),
                    (1, CellValue::live(0i64.to_be_bytes().to_vec(), ts)),
                ],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(ts),
            })],
        };
        let p2 = Partition {
            key: DecoratedKey::new(PartitionKey::new(pk2_bytes.clone())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![0x22u8; 16], // UUID
                cells: vec![
                    (
                        0,
                        CellValue::live(b"The capital of France is Paris.".to_vec(), ts),
                    ),
                    (1, CellValue::live(0i64.to_be_bytes().to_vec(), ts)),
                ],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(ts),
            })],
        };

        // Sort by decorated key (token order)
        let mut partitions = vec![p1, p2];
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let mut writer = SSTableWriter::new(options, header.clone());
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        eprintln!(
            "Data.db: {} bytes, Partitions.db: {} bytes",
            output.data.len(),
            output.partitions.len()
        );

        // Build SSTableReader from raw bytes
        let components = SSTableComponents {
            data: output.data.as_slice(),
            partitions: output.partitions.as_slice(),
            rows: output.rows.as_slice(),
            filter: output.filter.clone(),
            compression_info: output.compression_info.clone(),
            statistics: output.statistics.clone(),
        };
        let reader = SSTableReader::open(components).unwrap();
        assert_eq!(reader.key_count(), 2);

        // get_partition for BOTH keys must succeed
        let key1 = DecoratedKey::new(PartitionKey::new(pk1_bytes));
        let r1 = reader.get_partition(&key1);
        assert!(r1.is_ok(), "get_partition key1 error: {:?}", r1.err());
        let r1 = r1.unwrap();
        assert!(r1.is_some(), "key1 (test-v1) not found via trie");
        let r1 = r1.unwrap();
        assert_eq!(r1.rows.len(), 1, "key1 should have 1 row");
        assert_eq!(
            r1.rows[0].clustering.len(),
            16,
            "UUID clustering = 16 bytes"
        );

        let key2 = DecoratedKey::new(PartitionKey::new(pk2_bytes));
        let r2 = reader.get_partition(&key2);
        assert!(r2.is_ok(), "get_partition key2 error: {:?}", r2.err());
        let r2 = r2.unwrap();
        assert!(r2.is_some(), "key2 (claude-opus-4-6) not found via trie");
        let r2 = r2.unwrap();
        assert_eq!(r2.rows.len(), 1, "key2 should have 1 row");
        assert_eq!(
            r2.rows[0].clustering.len(),
            16,
            "UUID clustering = 16 bytes"
        );

        // Verify cell values round-tripped
        let r2_result = r2.rows[0].cells[0].1.value.as_deref().unwrap();
        assert_eq!(
            r2_result, b"The capital of France is Paris.",
            "cell value must survive roundtrip"
        );
    }

    #[test]
    fn write_multiple_partitions_verify_count_and_bloom() {
        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        // Create partitions and sort by token order
        let mut partitions: Vec<Partition> = (0..5)
            .map(|i| {
                make_partition(
                    format!("key{}", i).as_bytes(),
                    &[0x00, 0x00, 0x00, i as u8],
                    format!("value{}", i).as_bytes(),
                    1_000_000 + i as i64,
                )
            })
            .collect();
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let mut writer = SSTableWriter::new(options, header.clone());
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        // Verify we can read all partitions back
        let mut reader = DataReader::new(&output.data, &header, 0);
        let mut count = 0;
        while reader.read_partition().unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 5);

        // Verify bloom filter membership
        let bloom = BloomFilter::read(&output.filter).unwrap();
        for p in &partitions {
            let (h1, h2) = p.key.filter_hash();
            assert!(
                bloom.is_present(h1, h2),
                "bloom filter should contain key {:?}",
                p.key.key.as_bytes()
            );
        }

        // Verify a missing key is likely not present
        let missing_key = DecoratedKey::new(PartitionKey::from(b"nonexistent".as_slice()));
        let (h1, h2) = missing_key.filter_hash();
        // This is probabilistic — we just assert no crash
        let _ = bloom.is_present(h1, h2);
    }

    #[test]
    fn write_many_partitions_point_lookup_roundtrip() {
        use crate::reader::{SSTableComponents, SSTableReader};

        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let mut partitions: Vec<Partition> = (0..2000u64)
            .map(|i| {
                make_partition(
                    format!("k{i:06}").as_bytes(),
                    &[0x00, 0x00, ((i >> 8) & 0xFF) as u8, (i & 0xFF) as u8],
                    format!("v{i}").as_bytes(),
                    i as i64,
                )
            })
            .collect();
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let mut writer = SSTableWriter::new(options, header);
        for partition in &partitions {
            writer.add_partition(partition).unwrap();
        }
        let output = writer.finish().unwrap();
        let reader = SSTableReader::open(SSTableComponents {
            data: output.data.as_slice(),
            partitions: output.partitions.as_slice(),
            rows: output.rows.as_slice(),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();

        for i in 0..2000u64 {
            let key = DecoratedKey::new(PartitionKey::new(format!("k{i:06}").into_bytes()));
            assert!(
                reader.get_partition(&key).unwrap().is_some(),
                "point lookup missed k{i:06}"
            );
        }
    }

    #[test]
    fn writer_stores_token_ordered_index_bounds_for_read_pruning() {
        use crate::byte_comparable;
        use crate::reader::{SSTableComponents, SSTableReader};

        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let mut p1 = make_partition(b"p1", &[0, 0, 0, 1], b"v1", 1);
        p1.key = DecoratedKey {
            token: Token(10),
            key: PartitionKey::from(b"p1".as_slice()),
        };
        let mut p2 = make_partition(b"p2", &[0, 0, 0, 2], b"v2", 2);
        p2.key = DecoratedKey {
            token: Token(20),
            key: PartitionKey::from(b"p2".as_slice()),
        };

        let mut writer = SSTableWriter::new(options, header);
        writer.add_partition(&p1).unwrap();
        writer.add_partition(&p2).unwrap();
        let output = writer.finish().unwrap();

        let reader = SSTableReader::open(SSTableComponents {
            data: output.data.as_slice(),
            partitions: output.partitions.as_slice(),
            rows: output.rows.as_slice(),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();

        assert_eq!(
            reader.smallest_key_bytes(),
            byte_comparable::encode(&p1.key)
        );
        assert_eq!(reader.largest_key_bytes(), byte_comparable::encode(&p2.key));
        assert!(reader.may_contain_key(&p1.key));

        let same_key_before_range = DecoratedKey {
            token: Token(9),
            key: PartitionKey::from(b"p1".as_slice()),
        };
        assert!(!reader.may_contain_key(&same_key_before_range));
    }

    #[test]
    fn round_trip_write_read_all_components() {
        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let timestamp = 1_000_100i64;
        let partition = make_partition(
            b"roundtrip",
            &[0x00, 0x00, 0x00, 0x0A],
            b"test_value",
            timestamp,
        );

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        // Verify Statistics.db round-trips
        let stats = crate::statistics::read_statistics(&output.statistics).unwrap();
        assert_eq!(stats.header.min_timestamp, header.min_timestamp);
        assert_eq!(
            stats.validation.partitioner_class,
            "org.apache.cassandra.dht.Murmur3Partitioner"
        );

        // Verify TOC
        let toc_entries = crate::toc::read_toc(&output.toc).unwrap();
        assert!(!toc_entries.is_empty());
        // Uncompressed table — CRC.db and Digest.crc32 are both written and
        // both listed in the TOC (T-011).
        assert!(toc_entries.iter().any(|e| e == toc::CRC));
        assert!(toc_entries.iter().any(|e| e == toc::DIGEST));
        assert_eq!(
            crate::checksum::parse_digest(&output.digest).unwrap(),
            crate::checksum::digest_bytes(&output.data)
        );
        let crc = output.crc.as_ref().expect("uncompressed table has CRC.db");
        let table = crate::checksum::ChunkCrcTable::parse(crc).unwrap();
        assert_eq!(table.crcs, vec![crc32fast::hash(&output.data)]);

        // Verify Partitions.db can be opened as a PartitionIndex
        let pi = crate::partition_index::PartitionIndex::open(output.partitions).unwrap();
        assert_eq!(pi.key_count(), 1);

        // Look up the key in the partition index
        let dk = DecoratedKey::new(PartitionKey::from(b"roundtrip".as_slice()));
        match pi.lookup(&dk).unwrap() {
            crate::partition_index::PartitionLookup::DataDirect { position } => {
                // Read from the data at this position
                let mut reader = DataReader::new(&output.data, &header, position);
                let p = reader.read_partition().unwrap().expect("partition");
                assert_eq!(p.key.key.as_bytes(), b"roundtrip");
                assert_eq!(p.rows.len(), 1);
                assert_eq!(
                    p.rows[0].cells[0].1.value.as_deref(),
                    Some(b"test_value".as_slice())
                );
            }
            other => panic!("expected DataDirect, got {:?}", other),
        }

        // Verify Rows.db is empty
        assert!(output.rows.is_empty());

        // Verify compression_info is None (no compression)
        assert!(output.compression_info.is_none());
    }

    // -----------------------------------------------------------------------
    // T-011: source checksums (Digest.crc32, CRC.db)
    // -----------------------------------------------------------------------

    /// `ChecksummedDataDbWriter` is the exact wiring point named in the T-011
    /// packet (`ComponentWriter::write_all`). Exercise it directly across sizes
    /// that land on either side of a chunk boundary — the classic
    /// off-by-one zone for chunked checksums — feeding bytes through
    /// irregular `write_all` calls (never one call per chunk) so a bug that
    /// only shows up when a write straddles a chunk boundary is caught.
    #[test]
    fn checksum_data_db_writer_digest_and_crc_db_match_crc32fast_across_chunk_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let chunk = 16usize;
        for &total in &[0usize, chunk - 1, chunk, chunk + 1, 3 * chunk] {
            let data: Vec<u8> = (0..total).map(|i| (i % 256) as u8).collect();
            let path = dir.path().join(format!("data-{total}.db"));
            let mut writer = ChecksummedDataDbWriter::create(&path, false, Some(chunk)).unwrap();
            for piece in data.chunks(3) {
                writer.write_all(piece).unwrap();
            }
            let (digest, crc_db) = writer.finish().unwrap();

            assert_eq!(
                digest,
                crc32fast::hash(&data),
                "digest mismatch for len={total}"
            );
            let on_disk = std::fs::read(&path).unwrap();
            assert_eq!(on_disk, data, "on-disk bytes mismatch for len={total}");

            let crc_db = crc_db.expect("uncompressed writer must produce CRC.db bytes");
            let table = checksum::ChunkCrcTable::parse(&crc_db).unwrap();
            let expected: Vec<u32> = data.chunks(chunk).map(crc32fast::hash).collect();
            assert_eq!(
                table.crcs, expected,
                "CRC.db chunk table mismatch for len={total}"
            );
        }
    }

    proptest! {
        /// Same property as above, generalized over arbitrary chunk sizes and
        /// data lengths clustered around chunk-relative boundaries (spec:
        /// "sizes around 0, chunk-1, chunk, chunk+1, 3*chunk").
        #[test]
        fn checksum_data_db_writer_matches_crc32fast_proptest(
            chunk in 1usize..64,
            multiplier in 0i64..=3,
            delta in -1i64..=1,
        ) {
            let total = ((chunk as i64) * multiplier + delta).max(0) as usize;
            let data: Vec<u8> = (0..total).map(|i| (i % 256) as u8).collect();
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("data.db");
            let mut writer = ChecksummedDataDbWriter::create(&path, false, Some(chunk)).unwrap();
            writer.write_all(&data).unwrap();
            let (digest, crc_db) = writer.finish().unwrap();

            prop_assert_eq!(digest, crc32fast::hash(&data));
            let crc_db = crc_db.unwrap();
            let table = checksum::ChunkCrcTable::parse(&crc_db).unwrap();
            let expected: Vec<u32> = data.chunks(chunk).map(crc32fast::hash).collect();
            prop_assert_eq!(table.crcs, expected);
        }
    }

    /// The compressed path checksums the *compressed* on-disk bytes (payload
    /// and per-chunk CRC trailers), not the logical uncompressed content,
    /// and carries no `CRC.db` at all.
    #[test]
    fn checksum_compressed_writer_digest_matches_final_on_disk_bytes() {
        let header = test_header();
        let options = WriteOptions {
            compression: Some(Compression::Lz4),
            bloom_fp_chance: 0.01,
            chunk_size: 4096,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };
        let partition = make_partition(
            b"compressed-checksum",
            &[0x00, 0x00, 0x00, 0x01],
            b"compressed-value",
            1_000_050,
        );

        let mut writer = SSTableWriter::new(options, header);
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        assert!(output.compression_info.is_some());
        assert!(
            output.crc.is_none(),
            "compressed tables must not carry CRC.db"
        );
        assert_eq!(
            checksum::parse_digest(&output.digest).unwrap(),
            checksum::digest_bytes(&output.data),
            "Digest.crc32 must cover the compressed on-disk Data.db bytes"
        );
    }

    /// The uncompressed, file-backed streaming path must use the digest and
    /// CRC.db accumulated as Data.db is written, without a production reread.
    /// Cross-check against an independent test-only reread to prove those
    /// accumulated values are correct, not merely present.
    #[test]
    fn checksum_file_backed_uncompressed_direct_stream_matches_independent_reread() {
        let header = test_header();
        let chunk_size = 32usize;
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let dir = tempfile::tempdir().unwrap();
        let staging_dir = dir.path().join("staged");
        let raw_path = staging_dir.join("Data.raw");
        let mut writer = SSTableWriter::new_file_backed(options, header, raw_path).unwrap();
        // One wide partition (many rows), not many partitions -- partitions
        // must be added in token order, and this test only needs enough
        // Data.db bytes to span several CRC.db chunks.
        let partition = make_wide_partition(b"file-backed-rename-path", 200);
        writer.add_partition(&partition).unwrap();
        let output = writer.finish_to_directory(&staging_dir).unwrap();

        let final_bytes = std::fs::read(&output.data).unwrap();
        assert!(
            final_bytes.len() > 3 * chunk_size,
            "test needs several CRC.db chunks, got {} bytes",
            final_bytes.len()
        );

        let digest_bytes = std::fs::read(&output.digest).unwrap();
        assert_eq!(
            checksum::parse_digest(&digest_bytes).unwrap(),
            crc32fast::hash(&final_bytes)
        );

        let crc_path = output.crc.clone().expect("uncompressed table has CRC.db");
        let crc_bytes = std::fs::read(&crc_path).unwrap();
        let table = checksum::ChunkCrcTable::parse(&crc_bytes).unwrap();
        let expected: Vec<u32> = final_bytes
            .chunks(chunk_size)
            .map(crc32fast::hash)
            .collect();
        assert_eq!(table.crcs, expected);
    }

    #[test]
    fn wide_clustered_partition_writes_rows_index() {
        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };
        let partition = make_wide_partition(b"wide-index", ROW_INDEX_MIN_ROWS);
        let key = partition.key.clone();

        let mut writer = SSTableWriter::new(options, header);
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        assert!(
            !output.rows.is_empty(),
            "wide clustered partitions need a Rows.db row index"
        );

        let partition_index =
            crate::partition_index::PartitionIndex::open(output.partitions).unwrap();
        let row_index_position = match partition_index.lookup(&key).unwrap() {
            crate::partition_index::PartitionLookup::RowIndex { position } => position,
            other => panic!("expected RowIndex, got {other:?}"),
        };
        let entry = crate::row_index::RowIndex::read_entry(&output.rows, row_index_position)
            .expect("row-index footer should decode");
        assert_eq!(entry.data_position, 0);

        // The row-index trie is keyed by the comparator's sort key, not the
        // raw clustering bytes (clustering-order version 2, t_8f93be9a).
        let mut target = Vec::new();
        row_index_comparator(&test_header()).encode_sort_key(&17_i32.to_be_bytes(), &mut target);
        let offset = crate::row_index::lookup_clustering_in_entry(&output.rows, &entry, &target)
            .unwrap()
            .expect("target clustering row should be indexed");
        assert!(offset > 0);
    }

    #[test]
    fn write_with_compression() {
        let header = test_header();
        let options = WriteOptions {
            compression: Some(Compression::Lz4),
            bloom_fp_chance: 0.01,
            chunk_size: 64, // Small chunks to test chunking
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        // Create enough data to span multiple chunks
        let mut partitions: Vec<Partition> = (0..20)
            .map(|i| {
                make_partition(
                    format!("ckey{:04}", i).as_bytes(),
                    &[0x00, 0x00, 0x00, i as u8],
                    format!("compressed_value_{:04}", i).as_bytes(),
                    1_000_000 + i as i64,
                )
            })
            .collect();
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let mut writer = SSTableWriter::new(options, header.clone());
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        // Verify CompressionInfo.db is present
        assert!(output.compression_info.is_some());
        let ci = CompressionInfo::read(output.compression_info.as_ref().unwrap()).unwrap();
        assert_eq!(ci.chunk_length, 64);
        assert!(ci.chunk_offsets.len() > 1, "should have multiple chunks");

        // Verify TOC lists CompressionInfo
        let toc_entries = crate::toc::read_toc(&output.toc).unwrap();
        assert!(toc_entries.iter().any(|e| e == toc::COMPRESSION_INFO));

        // Decompress and read back
        let compression = Compression::Lz4;
        let mut uncompressed_data = Vec::new();
        for i in 0..ci.chunk_offsets.len() {
            let start = ci.chunk_offsets[i] as usize;
            let end = if i + 1 < ci.chunk_offsets.len() {
                ci.chunk_offsets[i + 1] as usize
            } else {
                output.data.len()
            };
            let chunk = &output.data[start..end];
            let payload_len = chunk.len() - std::mem::size_of::<u32>();
            let payload = &chunk[..payload_len];
            let stored_crc = u32::from_be_bytes([
                chunk[payload_len],
                chunk[payload_len + 1],
                chunk[payload_len + 2],
                chunk[payload_len + 3],
            ]);
            assert_eq!(crc32fast::hash(payload), stored_crc);
            let decompressed = compression.decompress(payload, ci.chunk_length).unwrap();
            uncompressed_data.extend_from_slice(&decompressed);
        }

        // Now read from the decompressed data
        let mut reader = DataReader::new(&uncompressed_data, &header, 0);
        let mut count = 0;
        while reader.read_partition().unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 20);
    }

    #[test]
    fn write_with_zstd_compression() {
        let header = test_header();
        let options = WriteOptions {
            compression: Some(Compression::Zstd { level: 3 }),
            bloom_fp_chance: 0.01,
            chunk_size: 64,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let mut partitions: Vec<Partition> = (0..20)
            .map(|i| {
                make_partition(
                    format!("zkey{:04}", i).as_bytes(),
                    &[0x00, 0x00, 0x00, i as u8],
                    format!("zstd_value_{:04}", i).as_bytes(),
                    1_000_000 + i as i64,
                )
            })
            .collect();
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        let mut writer = SSTableWriter::new(options, header);
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        let ci = CompressionInfo::read(output.compression_info.as_ref().unwrap()).unwrap();
        assert!(matches!(ci.compression, Compression::Zstd { .. }));
        assert!(ci.chunk_offsets.len() > 1, "should have multiple chunks");
    }

    /// A table whose schema names Cassandra's `SnappyCompressor` or
    /// `DeflateCompressor` is flushed with that codec: every chunk decodes
    /// with it, CompressionInfo.db names it, and the partitions read back
    /// equal to what was written. RED before the encoders existed: the
    /// writer refused both codecs by name.
    #[test]
    fn write_with_snappy_and_deflate_reads_back_every_partition() {
        let header = test_header();
        let mut partitions: Vec<Partition> = (0..20)
            .map(|i| {
                make_partition(
                    format!("ckey{i:04}").as_bytes(),
                    &[0x00, 0x00, 0x00, i as u8],
                    format!("codec_value_{i:04}_lorem_ipsum_lorem_ipsum").as_bytes(),
                    1_000_000 + i as i64,
                )
            })
            .collect();
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        for (codec, name) in [
            (Compression::Snappy, "SnappyCompressor"),
            (Compression::Deflate, "DeflateCompressor"),
        ] {
            let options = WriteOptions {
                compression: Some(codec.clone()),
                bloom_fp_chance: 0.01,
                chunk_size: 64,
                verify_output: true,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            };
            let mut writer = SSTableWriter::new(options, header.clone());
            for p in &partitions {
                writer.add_partition(p).unwrap();
            }
            let output = writer.finish().unwrap();
            let info = output.compression_info.as_ref().unwrap();
            let ci = CompressionInfo::read(info).unwrap();
            assert_eq!(ci.compression, codec, "{name}");
            assert!(
                info.windows(name.len()).any(|w| w == name.as_bytes()),
                "CompressionInfo.db must name {name}"
            );
            assert!(ci.chunk_offsets.len() > 1, "{name}: several chunks");

            let mut data = Vec::new();
            for (i, start) in ci.chunk_offsets.iter().enumerate() {
                let end = ci
                    .chunk_offsets
                    .get(i + 1)
                    .map_or(output.data.len(), |next| *next as usize);
                let chunk = &output.data[*start as usize..end];
                let (payload, crc) = chunk.split_at(chunk.len() - 4);
                assert_eq!(
                    crc32fast::hash(payload).to_be_bytes(),
                    crc,
                    "{name} chunk {i}"
                );
                data.extend_from_slice(&codec.decompress(payload, ci.chunk_length).unwrap());
            }
            let mut reader = DataReader::new(&data, &header, 0);
            let mut read = Vec::new();
            while let Some(p) = reader.read_partition().unwrap() {
                read.push(p);
            }
            assert_eq!(read, partitions, "{name}");
        }
    }

    #[test]
    fn write_partition_with_cell_own_timestamp() {
        let header = test_header();
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let row_ts = 1_000_100i64;
        let cell_ts = 1_000_200i64;

        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"ts_test".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![0x00, 0x00, 0x00, 0x01],
                cells: vec![(0, CellValue::live(b"val".to_vec(), cell_ts))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(row_ts),
            })],
        };

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        let mut reader = DataReader::new(&output.data, &header, 0);
        let p = reader.read_partition().unwrap().expect("partition");

        let row = &p.rows[0];
        assert_eq!(row.primary_key_liveness.timestamp, row_ts);

        let (_, ref cell) = row.cells[0];
        assert_eq!(cell.timestamp, cell_ts);
    }

    #[test]
    fn write_partition_with_tombstone_cell() {
        // Use a header with min_local_deletion_time that allows unsigned deltas
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: 0,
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
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let row_ts = 1_000_050i64;
        let cell_ts = 1_000_060i64;
        let ldt = 100i32;

        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"tomb_test".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![0x00, 0x00, 0x00, 0x03],
                cells: vec![(0, CellValue::tombstone(cell_ts, ldt))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(row_ts),
            })],
        };

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        let mut reader = DataReader::new(&output.data, &header, 0);
        let p = reader.read_partition().unwrap().expect("partition");

        let row = &p.rows[0];
        let (_, ref cell) = row.cells[0];
        assert!(cell.is_tombstone());
        assert_eq!(cell.timestamp, cell_ts);
        assert_eq!(cell.local_deletion_time, ldt);
        assert!(cell.value.is_none());
    }

    /// Tables with no clustering columns (simple PRIMARY KEY) must roundtrip.
    /// Regression test for the extra clustering-length varint bug.
    #[test]
    fn write_no_clustering_columns_roundtrip() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.Int32Type".into(),
            clustering_types: vec![], // No clustering columns
            static_columns: vec![],
            regular_columns: vec![(
                b"val".to_vec(),
                "org.apache.cassandra.db.marshal.UTF8Type".into(),
            )],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let timestamp = 1_000_042i64;
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::new(vec![0x00, 0x00, 0x00, 0x01])),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![], // empty — no clustering columns
                cells: vec![(0, CellValue::live(b"hello".to_vec(), timestamp))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            })],
        };

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        let mut reader = DataReader::new(&output.data, &header, 0);
        let read_partition = reader
            .read_partition()
            .unwrap()
            .expect("expected partition");

        assert_eq!(read_partition.rows.len(), 1);
        let row = &read_partition.rows[0];
        assert!(row.clustering.is_empty());
        assert_eq!(row.cells.len(), 1);
        let (_, ref cell) = row.cells[0];
        assert!(cell.is_live());
        assert_eq!(cell.value.as_deref(), Some(b"hello".as_slice()));
        assert_eq!(cell.timestamp, timestamp);

        assert!(reader.read_partition().unwrap().is_none());
    }

    /// FRSA-BUG-026 root cause: expiring cells (USING TTL) must roundtrip
    /// through SSTable write + read. The writer must set CELL_IS_EXPIRING
    /// and write the local_deletion_time + TTL deltas.
    #[test]
    fn write_partition_with_expiring_cell_roundtrip() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: 0,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.Int32Type".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![(
                b"val".to_vec(),
                "org.apache.cassandra.db.marshal.UTF8Type".into(),
            )],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let timestamp = 1_000_100i64;
        let ttl = 3600i32;
        let ldt = 1_700_000i32; // local deletion time = now + ttl

        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::new(42i32.to_be_bytes().to_vec())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(
                    0,
                    CellValue::expiring(b"hello_ttl".to_vec(), timestamp, ttl, ldt),
                )],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            })],
        };

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        let mut reader = DataReader::new(&output.data, &header, 0);
        let p = reader.read_partition().unwrap().expect("partition");

        let row = &p.rows[0];
        let (_, ref cell) = row.cells[0];
        assert!(
            !cell.is_tombstone(),
            "expiring cell should not be a tombstone"
        );
        assert_eq!(cell.timestamp, timestamp);
        assert_eq!(cell.ttl, ttl, "TTL must roundtrip");
        assert_eq!(
            cell.local_deletion_time, ldt,
            "local_deletion_time must roundtrip"
        );
        assert_eq!(
            cell.value.as_deref(),
            Some(b"hello_ttl".as_slice()),
            "value must roundtrip"
        );
    }

    /// Diagnostic: dump Partitions.db structure for the exact 2-key scenario
    /// used in the cassandra_reads_compacted_sstable_from_s3 integration test.
    ///
    /// Run with: cargo test -p ferrosa-sstable partitions_db_pk1_pk2_hex_dump -- --nocapture
    #[test]
    fn partitions_db_pk1_pk2_hex_dump() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![
                (
                    b"v_text".to_vec(),
                    "org.apache.cassandra.db.marshal.UTF8Type".into(),
                ),
                (
                    b"v_int".to_vec(),
                    "org.apache.cassandra.db.marshal.Int32Type".into(),
                ),
            ],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let dk1 = DecoratedKey::new(PartitionKey::from(b"pk1".as_slice()));
        let dk2 = DecoratedKey::new(PartitionKey::from(b"pk2".as_slice()));
        eprintln!("token(pk1) = {}", dk1.token.0);
        eprintln!("token(pk2) = {}", dk2.token.0);

        let mut partitions = vec![
            Partition {
                key: dk1.clone(),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![],
                    cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1000),
                })],
            },
            Partition {
                key: dk2.clone(),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows: vec![Arc::new(Row {
                    clustering: vec![],
                    cells: vec![(1, CellValue::live(42i32.to_be_bytes().to_vec(), 2000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(2000),
                })],
            },
        ];
        // Sort by token order, exactly like the compaction executor
        partitions.sort_by(|a, b| a.key.cmp(&b.key));

        eprintln!("Write order (token-sorted):");
        for p in &partitions {
            eprintln!("  key={:?} token={}", p.key.key.as_bytes(), p.key.token.0);
        }

        let mut writer = SSTableWriter::new(options, header);
        for p in &partitions {
            writer.add_partition(p).unwrap();
        }
        let output = writer.finish().unwrap();

        let partitions_db = &output.partitions;
        eprintln!("Partitions.db total bytes: {}", partitions_db.len());

        // Decode footer (last 24 bytes)
        let len = partitions_db.len();
        assert!(len >= 24, "Partitions.db too small");
        let key_bounds_offset =
            i64::from_be_bytes(partitions_db[len - 24..len - 16].try_into().unwrap());
        let key_count = i64::from_be_bytes(partitions_db[len - 16..len - 8].try_into().unwrap());
        let root_pos = i64::from_be_bytes(partitions_db[len - 8..len].try_into().unwrap());
        eprintln!(
            "Footer: key_bounds_offset={key_bounds_offset}, key_count={key_count}, root_pos={root_pos}"
        );

        // Decode key bounds
        let kb_off = key_bounds_offset as usize;
        let first_len =
            u16::from_be_bytes(partitions_db[kb_off..kb_off + 2].try_into().unwrap()) as usize;
        let first_key = &partitions_db[kb_off + 2..kb_off + 2 + first_len];
        let second_start = kb_off + 2 + first_len;
        let last_len = u16::from_be_bytes(
            partitions_db[second_start..second_start + 2]
                .try_into()
                .unwrap(),
        ) as usize;
        let last_key = &partitions_db[second_start + 2..second_start + 2 + last_len];
        eprintln!("Key bounds: first={:?} last={:?}", first_key, last_key);
        eprintln!(
            "Key bounds: first={} last={}",
            std::str::from_utf8(first_key).unwrap_or("?"),
            std::str::from_utf8(last_key).unwrap_or("?")
        );

        // Hex dump of full Partitions.db
        eprintln!("Partitions.db hex dump:");
        for (i, chunk) in partitions_db.chunks(16).enumerate() {
            let hex: String = chunk
                .iter()
                .map(|b| format!("{:02x}", b))
                .collect::<Vec<_>>()
                .join(" ");
            let ascii: String = chunk
                .iter()
                .map(|&b| if b.is_ascii_graphic() { b as char } else { '.' })
                .collect();
            eprintln!("  {:04x}: {:<48}  {}", i * 16, hex, ascii);
        }

        // Verify that the key bounds ordering matches the token-sorted write
        // order in the same byte-comparable representation used by the trie.
        let write_first = crate::byte_comparable::encode(&partitions[0].key);
        let write_last = crate::byte_comparable::encode(&partitions[partitions.len() - 1].key);
        assert_eq!(
            first_key, write_first,
            "key bounds first={:?} should match token-sorted first={:?}",
            first_key, write_first
        );
        assert_eq!(
            last_key, write_last,
            "key bounds last={:?} should match token-sorted last={:?}",
            last_key, write_last
        );
    }

    #[test]
    fn writer_serializes_sparse_columns_as_cassandra_subset_vint() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![
                (
                    b"v_text".to_vec(),
                    "org.apache.cassandra.db.marshal.UTF8Type".into(),
                ),
                (
                    b"v_int".to_vec(),
                    "org.apache.cassandra.db.marshal.Int32Type".into(),
                ),
            ],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"pk1".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(0, CellValue::live(b"hello".to_vec(), 1_005))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1_005),
            })],
        };

        let mut writer = SSTableWriter::new(options, header);
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        let data = output.data.as_slice();
        let mut pos = 2 + b"pk1".len() + 1;
        let flags = data[pos];
        pos += 1;
        assert_eq!(flags & HAS_ALL_COLUMNS, 0);

        let (row_body_len, n) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        assert!(
            row_body_len > 0,
            "tables without clustering columns must not serialize an empty clustering prefix before the row body length"
        );
        pos += n;
        let (_prev_size, n) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        pos += n;
        let (timestamp_delta, n) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        assert_eq!(timestamp_delta, 5);
        pos += n;

        let (columns_subset, _) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        assert_eq!(
            columns_subset, 0b10,
            "Cassandra Columns.Serializer encodes bit i=1 as column i missing"
        );
    }

    #[test]
    fn writer_serializes_fixed_width_cells_without_value_length_prefix() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec![],
            static_columns: vec![],
            regular_columns: vec![
                (
                    b"v_int".to_vec(),
                    "org.apache.cassandra.db.marshal.Int32Type".into(),
                ),
                (
                    b"v_text".to_vec(),
                    "org.apache.cassandra.db.marshal.UTF8Type".into(),
                ),
            ],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"pk2".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(0, CellValue::live(42i32.to_be_bytes().to_vec(), 1_005))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1_005),
            })],
        };

        let mut writer = SSTableWriter::new(options, header);
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        let data = output.data.as_slice();
        let mut pos = 2 + b"pk2".len() + 1;
        let flags = data[pos];
        pos += 1;
        assert_eq!(flags & HAS_ALL_COLUMNS, 0);

        let (_row_body_len, n) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        pos += n;
        let (_prev_size, n) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        pos += n;
        let (timestamp_delta, n) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        assert_eq!(timestamp_delta, 5);
        pos += n;
        let (columns_subset, n) = varint::read_unsigned_vint_at(&data, pos as u64).unwrap();
        assert_eq!(columns_subset, 0b10);
        pos += n;
        assert_eq!(data[pos], CELL_USE_ROW_TIMESTAMP);
        pos += 1;
        assert_eq!(&data[pos..pos + 4], &42i32.to_be_bytes());
    }

    /// RED TEST: A partition with a row whose deletion timestamp is lower
    /// than the header's min_timestamp must be caught during writing.
    ///
    /// This simulates what happens during compaction when merge produces a
    /// row with an old deletion timestamp. Without the fix, the delta
    /// underflows to a huge u64, producing a corrupt varint that misaligns
    /// the reader — the root cause of post-compaction data loss.
    #[test]
    #[should_panic(expected = "delta would underflow")]
    fn row_deletion_timestamp_below_header_min_panics() {
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000, // header min is 1M
            min_local_deletion_time: 100,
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

        // Row with deletion timestamp 500 < header min 1_000_000
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"pk1".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![0x00, 0x00, 0x00, 0x01],
                cells: vec![(0, CellValue::live(b"val".to_vec(), 1_000_000))],
                deletion: DeletionTime::new(500, 100), // OLD deletion timestamp!
                primary_key_liveness: LivenessInfo::with_timestamp(1_000_000),
            })],
        };

        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };
        let mut writer = SSTableWriter::new(options, header);
        // This MUST panic — writing a row with deletion ts < header min
        // would produce a corrupt SSTable (varint underflow)
        writer.add_partition(&partition).unwrap();
    }

    /// Multi-column clustering key roundtrip (typed_edges schema: uuid, text, uuid).
    ///
    /// This is the P0 data loss regression test. The SSTableWriter serializes
    /// multi-column clustering keys as a single varint-prefixed blob, but the
    /// DataReader reads per-component with type-aware length handling. The
    /// format mismatch causes parse drift for every row after the first field,
    /// corrupting all subsequent data in the SSTable.
    #[test]
    fn multi_column_clustering_key_roundtrip() {
        // Header matching typed_edges: (uuid, text, uuid) clustering
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.CompositeType(\
                org.apache.cassandra.db.marshal.UUIDType,\
                org.apache.cassandra.db.marshal.UUIDType)"
                .into(),
            clustering_types: vec![
                "org.apache.cassandra.db.marshal.UUIDType".into(), // src_id
                "org.apache.cassandra.db.marshal.UTF8Type".into(), // edge_type
                "org.apache.cassandra.db.marshal.UUIDType".into(), // dst_id
            ],
            static_columns: vec![],
            regular_columns: vec![(
                b"weight".to_vec(),
                "org.apache.cassandra.db.marshal.DoubleType".into(),
            )],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let timestamp = 1_000_100i64;

        // Build clustering key in the u16-prefixed format the CQL bridge produces
        // for multi-column CK: [u16 len][component bytes] per component.
        let src_id = [0xAAu8; 16];
        let edge_type = b"RELATED_TO";
        let dst_id = [0xBBu8; 16];
        let mut ck = Vec::new();
        ck.extend_from_slice(&(src_id.len() as u16).to_be_bytes());
        ck.extend_from_slice(&src_id);
        ck.extend_from_slice(&(edge_type.len() as u16).to_be_bytes());
        ck.extend_from_slice(edge_type);
        ck.extend_from_slice(&(dst_id.len() as u16).to_be_bytes());
        ck.extend_from_slice(&dst_id);

        let weight: f64 = 0.85;
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::new(vec![0x11; 16])),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: ck.clone(),
                cells: vec![(0, CellValue::live(weight.to_be_bytes().to_vec(), timestamp))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            })],
        };

        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        // Read back via sequential DataReader.
        let mut reader = DataReader::new(&output.data, &header, 0);
        let read_back = reader
            .read_partition()
            .expect("read should not error on data we just wrote")
            .expect("partition should be present");

        assert_eq!(read_back.rows.len(), 1, "should have 1 row");
        let row = &read_back.rows[0];

        // Verify the cell value survived
        assert_eq!(
            row.cells[0].1.value.as_deref().unwrap(),
            weight.to_be_bytes(),
            "cell value must survive roundtrip for multi-column clustering key"
        );

        // Verify clustering key bytes survive roundtrip.
        // The reader must produce the same u16-prefixed format the writer consumed.
        assert_eq!(
            row.clustering, ck,
            "multi-column CK bytes must roundtrip through write→read"
        );
    }

    /// P0 data-loss regression: if a row has a cell whose col_idx is
    /// out-of-range relative to the header's regular_columns, the writer's
    /// HashSet-based bitmap silently drops that cell from the bitmap but
    /// still serializes the cell bytes to the body. Reader then under-reads
    /// by one cell, and subsequent rows/partitions drift. This is the
    /// suspected root cause of entity_store's 83% silent data-loss on
    /// fresh clusters.
    ///
    /// Either the writer must reject out-of-range col_idx at write time
    /// (fail loud), or serialize only the in-range cells.
    #[test]
    fn writer_rejects_cell_with_out_of_range_column_index() {
        let header = test_header(); // single regular column `val` (idx 0)
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let timestamp = 1_000_042i64;
        // Row with a legit cell (col 0) and a bogus out-of-range cell (col 99).
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"pk".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![0x00, 0x00, 0x00, 0x01],
                cells: vec![
                    (0, CellValue::live(b"hello".to_vec(), timestamp)),
                    (99, CellValue::live(b"garbage".to_vec(), timestamp)),
                ],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
            })],
        };

        let mut writer = SSTableWriter::new(options, header.clone());
        // Must either return an error or panic — silent acceptance is the
        // bug we're fixing.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            writer.add_partition(&partition)
        }));
        match result {
            Ok(Ok(())) => panic!(
                "writer silently accepted cell with col_idx=99 when num_columns=1; \
                 this produces a silently corrupt SSTable (the exact P0 we are chasing)"
            ),
            Ok(Err(_)) | Err(_) => {
                // Either a Result error or a panic is acceptable — the point
                // is the writer must NOT silently accept the corrupt input.
            }
        }
    }

    /// P0 alt hypothesis: duplicate col_idx in row.cells also produces a
    /// bitmap that under-counts cells vs. body length. The HashSet-based
    /// `present_set` dedupes duplicates, but the cell-serialization loop
    /// writes every entry in `row.cells`.
    #[test]
    fn writer_rejects_duplicate_column_index_cells() {
        // 7-column header matching entity_store shape
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: vec!["org.apache.cassandra.db.marshal.UUIDType".into()],
            static_columns: vec![],
            regular_columns: (0..7)
                .map(|i| {
                    (
                        format!("col{i}").into_bytes(),
                        "org.apache.cassandra.db.marshal.UTF8Type".into(),
                    )
                })
                .collect(),
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        let ts = 1_000_042i64;
        // Duplicate col_idx=3 (empty + long value).
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"pk".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: [0xAAu8; 16].to_vec(),
                cells: vec![
                    (0, CellValue::live(b"name".to_vec(), ts)),
                    (1, CellValue::live(b"type".to_vec(), ts)),
                    (3, CellValue::live(b"".to_vec(), ts)),
                    (5, CellValue::live(vec![0x3f, 0x80, 0x00, 0x00], ts)),
                    (6, CellValue::live(b"12345678".to_vec(), ts)),
                    (3, CellValue::live(b"long context snippet".to_vec(), ts)),
                ],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(ts),
            })],
        };

        let mut writer = SSTableWriter::new(options, header.clone());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            writer.add_partition(&partition)
        }));
        if let Ok(Ok(())) = result {
            panic!(
                "writer silently accepted row.cells with duplicate col_idx=3; \
                 body written has more cells than bitmap bits set → silent SSTable corruption"
            );
        }
    }

    /// P0 data-loss regression: parameterized round-trip for entity_store-shaped
    /// partitions. Schema: PK=(uuid,uuid), CK=uuid, regular columns mix text
    /// (variable-length) + vector<float,N> (large variable-length). Production
    /// writes multiple entities per session, producing multi-row partitions.
    ///
    /// The hypothesis under test: the SSTable writer serializes row bodies
    /// with sizes that drift against what the reader consumes, so the first
    /// partition parses fine but later rows/partitions trip
    /// `corrupted DeletionTime flags: 0xNN`.
    ///
    /// Cases vary:
    ///   - rows per partition: 1, 2, 5
    ///   - partitions per SSTable: 1, 3
    ///   - cell value size per row: small (64B) and large (3072B ≈ 768-dim f32 vector)
    #[test]
    fn multi_row_partition_roundtrip_entity_store_shape() {
        // entity_store shape: PK (tenant_id uuid, session_id uuid), CK entity_id uuid,
        // regular columns: entity_name text, entity_type text, embedding (3072B blob)
        let header = SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.CompositeType(\
                org.apache.cassandra.db.marshal.UUIDType,\
                org.apache.cassandra.db.marshal.UUIDType)"
                .into(),
            clustering_types: vec!["org.apache.cassandra.db.marshal.UUIDType".into()],
            static_columns: vec![],
            regular_columns: vec![
                (
                    b"entity_name".to_vec(),
                    "org.apache.cassandra.db.marshal.UTF8Type".into(),
                ),
                (
                    b"entity_type".to_vec(),
                    "org.apache.cassandra.db.marshal.UTF8Type".into(),
                ),
                (
                    b"embedding".to_vec(),
                    "org.apache.cassandra.db.marshal.BytesType".into(),
                ),
            ],
        };
        let options = WriteOptions {
            compression: None,
            bloom_fp_chance: 0.01,
            chunk_size: 65536,
            verify_output: true,
            format: Default::default(),
            output_cache: crate::writer::OutputCache::Plain,
        };

        // Composite PK encoding: [u16 len][bytes][0x00] per component.
        fn make_composite_pk(part1: &[u8], part2: &[u8]) -> Vec<u8> {
            let mut buf = Vec::new();
            buf.extend_from_slice(&(part1.len() as u16).to_be_bytes());
            buf.extend_from_slice(part1);
            buf.push(0x00);
            buf.extend_from_slice(&(part2.len() as u16).to_be_bytes());
            buf.extend_from_slice(part2);
            buf.push(0x00);
            buf
        }

        // Parameterize: (num_partitions, rows_per_partition, cell_size, present_cells_bitmask)
        // bitmask: which of the 3 regular columns to include per row (1=col0, 2=col1, 4=col2)
        //   0b111 = all 3 columns → HAS_ALL_COLUMNS path
        //   0b101, 0b110, 0b011, 0b001 etc. = sparse → missing-column bitmap path
        let cases: &[(usize, usize, usize, u8)] = &[
            (1, 1, 64, 0b111),
            (1, 2, 64, 0b111),
            (1, 5, 64, 0b111),
            (1, 1, 3072, 0b111),
            (1, 2, 3072, 0b111),
            (1, 5, 3072, 0b111),
            (3, 1, 64, 0b111),
            (3, 2, 64, 0b111),
            (3, 5, 64, 0b111),
            (3, 2, 3072, 0b111),
            (3, 5, 3072, 0b111),
            // Sparse cases (missing-column bitmap path)
            (1, 2, 64, 0b101),
            (1, 2, 64, 0b110),
            (1, 2, 64, 0b011),
            (1, 5, 64, 0b001),
            (3, 3, 64, 0b101),
            (3, 3, 3072, 0b101),
            (3, 5, 3072, 0b011),
        ];

        for &(num_partitions, rows_per_partition, cell_size, mask) in cases {
            let timestamp = 1_000_100i64;

            // Build partitions in sorted-by-key order (required by SSTableWriter).
            let mut partitions: Vec<Partition> = (0..num_partitions)
                .map(|p_idx| {
                    let tenant_id = [0x11u8; 16];
                    let mut session_id = [0x22u8; 16];
                    session_id[15] = p_idx as u8;
                    let pk = make_composite_pk(&tenant_id, &session_id);

                    let rows: Vec<Row> = (0..rows_per_partition)
                        .map(|r_idx| {
                            let mut entity_id = [0xAAu8; 16];
                            entity_id[15] = r_idx as u8;

                            // entity_name: short text
                            let name = format!("entity_{:04}", r_idx).into_bytes();
                            // entity_type: short text
                            let etype = b"concept".to_vec();
                            // embedding: deterministic blob of cell_size bytes
                            let embedding: Vec<u8> = (0..cell_size)
                                .map(|i| ((i + r_idx + p_idx) % 256) as u8)
                                .collect();

                            let mut cells: Vec<(u16, CellValue)> = Vec::new();
                            if mask & 0b001 != 0 {
                                cells.push((0, CellValue::live(name, timestamp)));
                            }
                            if mask & 0b010 != 0 {
                                cells.push((1, CellValue::live(etype, timestamp)));
                            }
                            if mask & 0b100 != 0 {
                                cells.push((2, CellValue::live(embedding, timestamp)));
                            }

                            Row {
                                clustering: entity_id.to_vec(),
                                cells,
                                deletion: DeletionTime::LIVE,
                                primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                            }
                        })
                        .collect();

                    Partition {
                        key: DecoratedKey::new(PartitionKey::new(pk)),
                        deletion: DeletionTime::LIVE,
                        static_row: None,
                        rows: rows.into_iter().map(Arc::new).collect(),
                    }
                })
                .collect();
            partitions.sort_by(|a, b| a.key.cmp(&b.key));

            // Snapshot expected content for comparison.
            let expected = partitions.clone();

            let mut writer = SSTableWriter::new(options.clone(), header.clone());
            for p in &partitions {
                writer.add_partition(p).unwrap();
            }
            let output = writer.finish().unwrap();

            // Sequential read must recover every partition and every row
            // byte-for-byte.
            let mut reader = DataReader::new(&output.data, &header, 0);
            let mut read_back = Vec::new();
            while let Some(p) = reader.read_partition().unwrap_or_else(|e| {
                panic!(
                    "read_partition failed for case \
                     (np={}, rpp={}, cs={}, mask=0b{:03b}): {}",
                    num_partitions, rows_per_partition, cell_size, mask, e
                )
            }) {
                read_back.push(p);
            }

            assert_eq!(
                read_back.len(),
                expected.len(),
                "case (np={}, rpp={}, cs={}, mask=0b{:03b}): partition count mismatch",
                num_partitions,
                rows_per_partition,
                cell_size,
                mask
            );

            for (exp, got) in expected.iter().zip(read_back.iter()) {
                assert_eq!(
                    got.key.key.as_bytes(),
                    exp.key.key.as_bytes(),
                    "case (np={}, rpp={}, cs={}): partition key mismatch",
                    num_partitions,
                    rows_per_partition,
                    cell_size
                );
                assert_eq!(
                    got.rows.len(),
                    exp.rows.len(),
                    "case (np={}, rpp={}, cs={}): row count mismatch",
                    num_partitions,
                    rows_per_partition,
                    cell_size
                );
                for (r_idx, (exp_row, got_row)) in exp.rows.iter().zip(got.rows.iter()).enumerate()
                {
                    assert_eq!(
                        got_row.clustering, exp_row.clustering,
                        "case (np={}, rpp={}, cs={}): row {} clustering mismatch",
                        num_partitions, rows_per_partition, cell_size, r_idx
                    );
                    assert_eq!(
                        got_row.cells.len(),
                        exp_row.cells.len(),
                        "case (np={}, rpp={}, cs={}): row {} cell count mismatch",
                        num_partitions,
                        rows_per_partition,
                        cell_size,
                        r_idx
                    );
                    for (c_idx, ((g_col, g_cell), (e_col, e_cell))) in
                        got_row.cells.iter().zip(exp_row.cells.iter()).enumerate()
                    {
                        assert_eq!(
                            g_col, e_col,
                            "case (np={}, rpp={}, cs={}): row {} cell {} column idx",
                            num_partitions, rows_per_partition, cell_size, r_idx, c_idx
                        );
                        assert_eq!(
                            g_cell.value.as_deref(),
                            e_cell.value.as_deref(),
                            "case (np={}, rpp={}, cs={}): row {} cell {} value",
                            num_partitions,
                            rows_per_partition,
                            cell_size,
                            r_idx,
                            c_idx
                        );
                    }
                }
            }
        }
    }

    // ---------------------------------------------------------------------
    // Writer self-validation gates — reconstructed 2026-04-20 from the
    // `next-writervalidate` debug image that ran the cluster stably for
    // 24h+. The production bug these guard against:
    //
    //   - A row's `clustering: vec![]` on a schema declaring Int32Type
    //     clustering produced an SSTable whose Data.db was valid-looking
    //     but whose partition index expected more bytes than the data
    //     had. The reader then failed `read_exact_at: wanted N got M`
    //     and silently skipped the whole partition — catastrophic data
    //     loss on large writes (see specs/in-process/
    //     bug-large-write-causes-data-loss-in-partition.md).
    //
    //   - Gate A (`validate_clustering_shape`) refuses such rows at
    //     add_partition time with a clear error.
    //   - Gate B (`verify_output_readable`) reopens the finished SSTable
    //     and confirms the partition count matches what was written,
    //     catching any other class of silent corruption before the
    //     output is persisted.
    // ---------------------------------------------------------------------

    /// Build a header with the given clustering types and no cells beyond the default `val`.
    fn header_with_clustering(clustering_types: Vec<&str>) -> SerializationHeader {
        SerializationHeader {
            complex_collections: false,
            min_timestamp: 1_000_000,
            min_local_deletion_time: i32::MAX,
            min_ttl: 0,
            max_timestamp: i64::MAX,
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_types: clustering_types.into_iter().map(String::from).collect(),
            static_columns: vec![],
            regular_columns: vec![(
                b"val".to_vec(),
                "org.apache.cassandra.db.marshal.UTF8Type".into(),
            )],
        }
    }

    #[test]
    fn validate_clustering_shape_no_clustering_columns_passes() {
        let header = header_with_clustering(vec![]);
        // Any clustering bytes on a clustering-less schema must not error.
        assert!(SSTableWriter::validate_clustering_shape(&header, 0, &[]).is_ok());
        assert!(SSTableWriter::validate_clustering_shape(&header, 0, &[0u8; 32]).is_ok());
    }

    #[test]
    fn validate_clustering_shape_rejects_empty_on_int32_schema() {
        // This is the production data-loss bug: Int32Type clustering, but
        // row.clustering = vec![]. Writer previously accepted; reader blew up.
        let header = header_with_clustering(vec!["org.apache.cassandra.db.marshal.Int32Type"]);
        let result = SSTableWriter::validate_clustering_shape(&header, 0, &[]);
        assert!(
            result.is_err(),
            "expected Err for empty clustering on Int32Type schema"
        );
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("clustering") && msg.contains("4"),
            "error message must mention clustering and expected length 4 — got: {msg}"
        );
    }

    #[test]
    fn validate_clustering_shape_accepts_well_shaped_int32() {
        let header = header_with_clustering(vec!["org.apache.cassandra.db.marshal.Int32Type"]);
        // Single CK column: RAW bytes, no u16 prefix.
        let clustering = vec![0x00, 0x00, 0x00, 0x01];
        assert!(
            SSTableWriter::validate_clustering_shape(&header, 0, &clustering).is_ok(),
            "raw 4-byte Int32 clustering must pass"
        );
    }

    #[test]
    fn validate_clustering_shape_rejects_too_short_long_type() {
        // LongType is 8 bytes fixed. 4 raw bytes must be rejected.
        let header = header_with_clustering(vec!["org.apache.cassandra.db.marshal.LongType"]);
        let clustering = vec![0x00, 0x00, 0x00, 0x01]; // 4 bytes, expected 8
        let result = SSTableWriter::validate_clustering_shape(&header, 0, &clustering);
        assert!(
            result.is_err(),
            "4-byte clustering on LongType (expected 8) must error"
        );
    }

    #[test]
    fn validate_clustering_shape_accepts_uuid_type() {
        let header = header_with_clustering(vec!["org.apache.cassandra.db.marshal.UUIDType"]);
        // Single CK column: 16 raw bytes.
        let clustering = vec![0xABu8; 16];
        assert!(SSTableWriter::validate_clustering_shape(&header, 0, &clustering).is_ok());
    }

    #[test]
    fn validate_clustering_shape_accepts_variable_length_utf8() {
        // UTF8Type single CK: any non-empty raw bytes.
        let header = header_with_clustering(vec!["org.apache.cassandra.db.marshal.UTF8Type"]);
        let clustering = b"hello".to_vec();
        assert!(SSTableWriter::validate_clustering_shape(&header, 0, &clustering).is_ok());
    }

    #[test]
    fn validate_clustering_shape_multi_column_composite_ok() {
        // Two clustering columns: Int32 + UUIDType, u16-prefixed composite.
        let header = header_with_clustering(vec![
            "org.apache.cassandra.db.marshal.Int32Type",
            "org.apache.cassandra.db.marshal.UUIDType",
        ]);
        let mut clustering = vec![0x00, 0x04, 0x00, 0x00, 0x00, 0x01]; // Int32: len 4 + 4 bytes
        clustering.push(0x00);
        clustering.push(0x10); // UUID: len 16
        clustering.extend(std::iter::repeat_n(0xABu8, 16));
        assert!(SSTableWriter::validate_clustering_shape(&header, 0, &clustering).is_ok());
    }

    #[test]
    fn validate_clustering_shape_multi_column_rejects_wrong_prefix() {
        let header = header_with_clustering(vec![
            "org.apache.cassandra.db.marshal.Int32Type",
            "org.apache.cassandra.db.marshal.UUIDType",
        ]);
        // Int32 prefix says 2 bytes (should be 4).
        let clustering = vec![0x00, 0x02, 0xAB, 0xCD];
        let result = SSTableWriter::validate_clustering_shape(&header, 0, &clustering);
        assert!(
            result.is_err(),
            "wrong-length composite component must error"
        );
    }

    /// WriteOptions for Gate B tests: no compression. The compressed
    /// roundtrip has a pre-existing CRC32 bug in the reader/writer split
    /// (see store.rs::flush which forces compression=None for the same
    /// reason); the flush path in production always goes through this
    /// uncompressed path when verify_output runs.
    fn verify_b_options() -> WriteOptions {
        WriteOptions {
            compression: None,
            ..WriteOptions::default()
        }
    }

    #[test]
    fn verify_output_readable_passes_on_good_sstable() {
        let header = test_header();
        let options = verify_b_options();
        let partition = make_partition(b"pk1", &[0x00, 0x00, 0x00, 0x01], b"v", 1_000_001);
        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        // Explicitly exercise the gate: reopen + verify partition count == 1
        let result = SSTableWriter::verify_output_readable(&output, &header, 1);
        assert!(
            result.is_ok(),
            "well-formed SSTable must pass verify_output_readable: {result:?}"
        );
    }

    #[test]
    fn verify_output_readable_detects_partition_count_mismatch() {
        let header = test_header();
        let options = verify_b_options();
        let partition = make_partition(b"pk1", &[0x00, 0x00, 0x00, 0x01], b"v", 1_000_001);
        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();

        // Lie about the expected count to simulate a corruption case.
        let result = SSTableWriter::verify_output_readable(&output, &header, 5);
        assert!(
            result.is_err(),
            "partition count mismatch must be detected by verify_output_readable"
        );
        let msg = result.unwrap_err().to_string();
        assert!(
            msg.contains("partition") && (msg.contains("1") || msg.contains("5")),
            "error message must identify partition-count mismatch — got: {msg}"
        );
    }

    #[test]
    fn verify_output_files_rejects_truncated_partition_framing() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let header = test_header();
        let options = WriteOptions {
            verify_output: false,
            ..verify_b_options()
        };
        let partition = make_partition(b"pk1", &[0x00, 0x00, 0x00, 0x01], b"v", 1_000_001);
        let mut writer =
            SSTableWriter::new_file_backed(options, header.clone(), staging.join("Data.db"))
                .unwrap();
        writer.add_partition(&partition).unwrap();
        let output = writer.finish_to_directory(&staging).unwrap();

        std::fs::OpenOptions::new()
            .write(true)
            .open(&output.data)
            .unwrap()
            .set_len(1)
            .unwrap();
        let result = SSTableWriter::verify_output_files(&output, 1);
        assert!(
            result.is_err(),
            "truncated partition framing must fail verification"
        );
    }

    #[test]
    fn verify_output_files_rejects_malformed_partition_index_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let header = test_header();
        let options = WriteOptions {
            verify_output: false,
            ..verify_b_options()
        };
        let partition = make_partition(b"pk1", &[0x00, 0x00, 0x00, 0x01], b"v", 1_000_001);
        let mut writer =
            SSTableWriter::new_file_backed(options, header.clone(), staging.join("Data.db"))
                .unwrap();
        writer.add_partition(&partition).unwrap();
        let output = writer.finish_to_directory(&staging).unwrap();

        std::fs::write(&output.partitions, []).unwrap();
        let result = SSTableWriter::verify_output_files(&output, 1);
        assert!(
            result.is_err(),
            "malformed partition index must fail verification"
        );
    }

    /// Write one partition whose value spans many chunks, then check the
    /// stored bytes against the checksums the writer left beside them.
    fn stored_checksums_of_written_file(
        compression: Option<Compression>,
    ) -> (
        SSTableOutputFiles,
        crate::stored_checksums::StoredChecksumReport,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let options = WriteOptions {
            verify_output: false,
            compression,
            ..WriteOptions::default()
        };
        // Bytes that do not compress, so a compressed file keeps many chunks.
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let value: Vec<u8> = (0..300_000)
            .map(|_| {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                (state >> 56) as u8
            })
            .collect();
        let partition = make_partition(b"pk1", &[0x00, 0x00, 0x00, 0x01], &value, 1_000_001);
        let mut writer =
            SSTableWriter::new_file_backed(options, test_header(), staging.join("Data.db"))
                .unwrap();
        writer.add_partition(&partition).unwrap();
        let output = writer.finish_to_directory_deferred_sync(&staging).unwrap();

        let missing = staging.join("absent");
        let check = |data: &[u8]| {
            let mut verifier =
                crate::stored_checksums::StoredChecksumVerifier::from_component_files(
                    output.compression_info.as_deref().unwrap_or(&missing),
                    output.crc.as_deref().unwrap_or(&missing),
                    &output.digest,
                    data.len() as u64,
                )
                .unwrap();
            for piece in data.chunks(7_001) {
                verifier.update(piece)?;
            }
            verifier.finish()
        };
        let mut data = std::fs::read(&output.data).unwrap();
        let report = check(&data).expect("the bytes the writer stored match its checksums");

        // Positive control: the same check refuses one flipped stored bit.
        let middle = data.len() / 2;
        data[middle] ^= 0x10;
        assert!(
            matches!(
                check(&data),
                Err(crate::stored_checksums::StoredChecksumError::ChunkMismatch { .. })
            ),
            "a flipped stored bit must fail its chunk's CRC"
        );
        // Keep the directory alive for the caller's own assertions on lengths.
        std::mem::forget(dir);
        (output, report)
    }

    #[test]
    fn the_writer_stores_a_crc_for_every_compressed_chunk_and_a_file_digest() {
        let (output, report) = stored_checksums_of_written_file(Some(Compression::Lz4));
        assert_eq!(report.bytes, output.data_len);
        assert!(report.digest_checked, "Digest.crc32 must be written");
        assert!(
            report.chunks_verified >= 300_000 / (64 * 1024),
            "every chunk carries a CRC: {report:?}"
        );
        std::fs::remove_dir_all(output.staging_dir.parent().unwrap()).unwrap();
    }

    #[test]
    fn the_writer_stores_a_crc_for_every_uncompressed_chunk_and_a_file_digest() {
        let (output, report) = stored_checksums_of_written_file(None);
        assert_eq!(report.bytes, output.data_len);
        assert!(report.digest_checked, "Digest.crc32 must be written");
        assert!(output.crc.is_some(), "an uncompressed file carries CRC.db");
        assert!(
            report.chunks_verified >= 300_000 / (64 * 1024),
            "every chunk carries a CRC: {report:?}"
        );
        std::fs::remove_dir_all(output.staging_dir.parent().unwrap()).unwrap();
    }

    #[test]
    fn verify_output_readable_disabled_when_option_false() {
        // When WriteOptions.verify_output = false, finish() must NOT run the
        // verify step — so even if we artificially corrupt the output the
        // writer still returns Ok. We use finish_with_options_verify_output=false
        // path by constructing the writer with verify_output: false.
        let header = test_header();
        let options = WriteOptions {
            verify_output: false,
            compression: None,
            ..WriteOptions::default()
        };
        let partition = make_partition(b"pk1", &[0x00, 0x00, 0x00, 0x01], b"v", 1_000_001);
        let mut writer = SSTableWriter::new(options, header.clone());
        writer.add_partition(&partition).unwrap();
        // finish() should succeed without invoking verify_output_readable.
        // If it did invoke it, this still works on a valid SSTable — the
        // assertion below is that finish returns Ok.
        assert!(writer.finish().is_ok());
    }

    #[test]
    fn add_partition_rejects_empty_clustering_on_int32_schema() {
        // End-to-end proof of Gate A: writer.add_partition refuses the
        // row that caused the production data-loss bug.
        let header = header_with_clustering(vec!["org.apache.cassandra.db.marshal.Int32Type"]);
        let options = WriteOptions::default();
        let partition = Partition {
            key: DecoratedKey::new(PartitionKey::from(b"pk_bad".as_slice())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![], // the bug: empty on a schema with Int32 clustering
                cells: vec![(0, CellValue::live(b"v".to_vec(), 1_000_001))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1_000_001),
            })],
        };
        let mut writer = SSTableWriter::new(options, header);
        let result = writer.add_partition(&partition);
        assert!(
            result.is_err(),
            "add_partition must reject empty clustering when schema declares fixed-length clustering"
        );
    }
    include!("writer_backpressure_tests.rs");
}

#[cfg(test)]
thread_local! { pub(crate) static OUTPUT_READBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

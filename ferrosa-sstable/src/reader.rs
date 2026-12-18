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

//! Last revised: 2026-12-04
//! Last changed: Use component readers directly and borrow a descriptor per point read.
//! Correctness: Cached/scan parity, CRC, truncation and compaction tests.
//!
//! SSTableReader -- compose all components into a single read interface.
//!
//! Opens a BTI SSTable from component file handles and provides:
//! - Partition lookup by DecoratedKey
//! - Full partition iteration in token order
//!   Last revised: 2026-09-27
//!   Last changed: Bound chunk-cache residency by configured entry and byte budgets.

use ferrosa_common::{CellReadBuffer, DecoratedKey, Result};

use crate::bloom::BloomFilter;
use crate::checksum::{self, ChunkCrcTable};
use crate::compression::CompressionInfo;
use crate::data::DataReader;
use crate::io::{FixedLengthRead, ReadAt};
use crate::partition_index::{PartitionIndex, PartitionLookup};
use crate::row_index::{lookup_clustering_in_entry, read_entry_in, RowIndexFormat};
use crate::statistics::{read_statistics, ClusteringRowOrder, SerializationHeader};
use crate::types::Partition;
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
mod compaction_scan;
mod fnf_source;
mod range_read;
pub mod verification;

pub use range_read::{RangeSlice, RowDirection};

const DEFAULT_DECOMPRESSED_CHUNK_CACHE_ENTRIES: usize = 128;
const CHUNK_CACHE_ENTRY_OVERHEAD_BYTES: usize = 64;
const DEFAULT_CHUNK_CACHE_BUDGET_BYTES: usize =
    DEFAULT_DECOMPRESSED_CHUNK_CACHE_ENTRIES * (64 * 1024 + CHUNK_CACHE_ENTRY_OVERHEAD_BYTES);
/// Per-reader resident cache safety budget. The LRU does not preallocate, but
/// a configured budget can otherwise let it retain unbounded memory over time.
const MAX_CHUNK_CACHE_BUDGET_BYTES: usize = 1024 * 1024 * 1024;
static CHUNK_CACHE_ENTRIES_WARNED: AtomicBool = AtomicBool::new(false);
static CHUNK_CACHE_BYTES_WARNED: AtomicBool = AtomicBool::new(false);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChunkCacheConfig {
    max_entries: usize,
    max_bytes: usize,
}

impl ChunkCacheConfig {
    fn from_env() -> Self {
        Self {
            max_entries: configured_cache_value(
                "FERROSA_SSTABLE_CHUNK_CACHE_ENTRIES",
                DEFAULT_DECOMPRESSED_CHUNK_CACHE_ENTRIES,
                &CHUNK_CACHE_ENTRIES_WARNED,
            ),
            max_bytes: configured_cache_value(
                "FERROSA_SSTABLE_CHUNK_CACHE_BYTES",
                DEFAULT_CHUNK_CACHE_BUDGET_BYTES,
                &CHUNK_CACHE_BYTES_WARNED,
            ),
        }
    }
}

fn configured_cache_value(name: &'static str, default: usize, warned: &AtomicBool) -> usize {
    match std::env::var(name) {
        Ok(value) => {
            let max = if name == "FERROSA_SSTABLE_CHUNK_CACHE_BYTES" {
                MAX_CHUNK_CACHE_BUDGET_BYTES
            } else {
                usize::MAX
            };
            let (resolved, rejected) = resolve_cache_value(Some(&value), default, max);
            if rejected && !warned.swap(true, Ordering::Relaxed) {
                tracing::error!(
                    name,
                    value,
                    default,
                    "invalid SSTable chunk-cache setting; using default"
                );
            }
            resolved
        }
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => {
            if !warned.swap(true, Ordering::Relaxed) {
                tracing::error!(name, %error, default, "could not read SSTable chunk-cache setting; using default");
            }
            default
        }
    }
}

fn resolve_cache_value(value: Option<&str>, default: usize, max: usize) -> (usize, bool) {
    match value.map(str::trim).filter(|value| !value.is_empty()) {
        None => (default, false),
        Some(value) => match value.parse::<usize>() {
            Ok(parsed) if parsed > 0 && parsed <= max => (parsed, false),
            _ => (default, true),
        },
    }
}

/// Immutable while published. Each slot's allocation is reused only after
/// `Arc::get_mut` proves that no reader can still observe it.
struct ChunkEntry {
    key: usize,
    bytes: Option<Arc<Vec<u8>>>,
}

/// Bounded direct-mapped cache. Slots and entry headers are allocated at open;
/// hits share bytes, and admissions move ownership into an exclusively owned
/// header. Contended slots bypass admission rather than blocking a database read.
/// Collision replacement replaces global LRU; the OS cannot cache decompressed
/// bytes, so retain this bounded cache rather than repeating decompression.
struct ChunkCache {
    resident: Option<crate::resident_cache::chunks::CacheHandle>,
    slots: Box<[arc_swap::ArcSwapOption<ChunkEntry>]>,
    resident_bytes: std::sync::atomic::AtomicUsize,
    eviction_hand: std::sync::atomic::AtomicUsize,
    max_bytes: usize,
}

/// Whether readers use the legacy per-reader chunk cache instead of the
/// process-wide resident cache. Explicit legacy overrides retain their old
/// per-reader semantics; the process-wide override wins if both are set.
pub(crate) fn legacy_chunk_cache_configured() -> bool {
    std::env::var_os("FERROSA_STORAGE_CACHE_BYTES").is_none()
        && [
            "FERROSA_SSTABLE_CHUNK_CACHE_ENTRIES",
            "FERROSA_SSTABLE_CHUNK_CACHE_BYTES",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
}

impl ChunkCache {
    fn for_reader() -> Result<Self> {
        if legacy_chunk_cache_configured() {
            return Ok(Self::new(ChunkCacheConfig::from_env()));
        }
        let mut cache = Self::new(ChunkCacheConfig {
            max_entries: 0,
            max_bytes: 0,
        });
        cache.resident = Some(crate::resident_cache::global()?.handle());
        Ok(cache)
    }

    fn new(config: ChunkCacheConfig) -> Self {
        Self {
            resident: None,
            slots: (0..config
                .max_entries
                .min(config.max_bytes / CHUNK_CACHE_ENTRY_OVERHEAD_BYTES))
                .map(|_| {
                    arc_swap::ArcSwapOption::from(Some(Arc::new(ChunkEntry {
                        key: 0,
                        bytes: None,
                    })))
                })
                .collect(),
            resident_bytes: std::sync::atomic::AtomicUsize::new(0),
            eviction_hand: std::sync::atomic::AtomicUsize::new(0),
            max_bytes: config.max_bytes,
        }
    }

    fn get(&self, key: &usize) -> Option<Arc<Vec<u8>>> {
        let slot = self.slots.get(key.checked_rem(self.slots.len())?)?;
        let guard = slot.load();
        let entry = guard.as_ref()?;
        (entry.key == *key)
            .then(|| entry.bytes.as_ref().map(Arc::clone))
            .flatten()
    }

    fn release_bytes(&self, entry: &mut ChunkEntry) {
        if let Some(bytes) = entry.bytes.take() {
            self.resident_bytes
                .fetch_sub(chunk_cache_charge(bytes.len()), Ordering::AcqRel);
        }
    }

    fn evict(&self, index: usize) {
        let slot = &self.slots[index];
        let Some(mut entry) = slot.swap(None) else {
            return;
        };
        if let Some(owned) = Arc::get_mut(&mut entry) {
            self.release_bytes(owned);
        }
        slot.store(Some(entry));
    }

    fn reserve(&self, charge: usize) -> bool {
        self.resident_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |current| {
                current
                    .checked_add(charge)
                    .filter(|&next| next <= self.max_bytes)
            })
            .is_ok()
    }

    fn insert(&self, key: usize, chunk: Arc<Vec<u8>>) -> Arc<Vec<u8>> {
        let charge = chunk_cache_charge(chunk.len());
        if charge > self.max_bytes || self.slots.is_empty() {
            return chunk;
        }
        if let Some(existing) = self.get(&key) {
            return existing;
        }
        let index = key % self.slots.len();
        let slot = &self.slots[index];
        let Some(mut entry) = slot.swap(None) else {
            return chunk;
        };
        // A racing reader may retain the evicted header. Never mutate shared
        // data or allocate a replacement: restore it and skip this admission.
        if let Some(owned) = Arc::get_mut(&mut entry) {
            self.release_bytes(owned);
            let mut reserved = self.reserve(charge);
            for _ in 0..self.slots.len() {
                if reserved {
                    break;
                }
                let victim = self.eviction_hand.fetch_add(1, Ordering::Relaxed) % self.slots.len();
                self.evict(victim);
                reserved = self.reserve(charge);
            }
            if reserved {
                owned.key = key;
                owned.bytes = Some(Arc::clone(&chunk));
            }
        }
        slot.store(Some(entry));
        chunk
    }

    #[cfg(test)]
    fn entry_count(&self) -> usize {
        self.slots
            .iter()
            .filter(|slot| {
                slot.load()
                    .as_ref()
                    .is_some_and(|entry| entry.bytes.is_some())
            })
            .count()
    }
}

/// Development-only access to the actual chunk cache for allocation/criterion probes.
#[cfg(feature = "test-support")]
pub struct ChunkCacheProbe(ChunkCache);
#[cfg(feature = "test-support")]
impl ChunkCacheProbe {
    /// Construct the legacy per-reader cache for explicit legacy overrides.
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self(ChunkCache::new(ChunkCacheConfig {
            max_entries,
            max_bytes,
        }))
    }
    /// Move shared immutable bytes into the cache; never clone their contents.
    pub fn insert(&self, key: usize, bytes: Arc<Vec<u8>>) -> Arc<Vec<u8>> {
        self.0.insert(key, bytes)
    }
    /// Return shared immutable bytes, if resident.
    pub fn get(&self, key: usize) -> Option<Arc<Vec<u8>>> {
        self.0.get(&key)
    }
}

fn chunk_cache_charge(payload_bytes: usize) -> usize {
    payload_bytes.saturating_add(CHUNK_CACHE_ENTRY_OVERHEAD_BYTES)
}

fn read_compressed_chunk<R: ReadAt>(
    data: &R,
    ci: &CompressionInfo,
    compressed_file_len: u64,
    chunk_index: usize,
) -> Result<Vec<u8>> {
    let mut input = Vec::new();
    let mut output = Vec::new();
    read_compressed_chunk_into(
        data,
        ci,
        compressed_file_len,
        chunk_index,
        &mut input,
        &mut output,
    )?;
    Ok(output)
}

fn read_compressed_chunk_into<R: ReadAt>(
    data: &R,
    ci: &CompressionInfo,
    compressed_file_len: u64,
    chunk_index: usize,
    compressed: &mut Vec<u8>,
    chunk: &mut Vec<u8>,
) -> Result<()> {
    let (_, size) = compressed_chunk_extent(ci, compressed_file_len, chunk_index)?;
    compressed.resize(size, 0);
    chunk.resize(ci.chunk_length, 0);
    let written = read_compressed_chunk_to(
        data,
        ci,
        compressed_file_len,
        chunk_index,
        compressed,
        chunk,
    )?;
    chunk.truncate(written);
    Ok(())
}

fn compressed_chunk_extent(
    ci: &CompressionInfo,
    compressed_file_len: u64,
    chunk_index: usize,
) -> Result<(u64, usize)> {
    let Some(&chunk_offset) = ci.chunk_offsets.get(chunk_index) else {
        return Err(ferrosa_common::Error::InvalidData(format!(
            "compressed chunk index {chunk_index} out of bounds"
        )));
    };
    let next_offset = ci
        .chunk_offsets
        .get(chunk_index + 1)
        .copied()
        .unwrap_or(compressed_file_len);
    if chunk_offset > compressed_file_len || next_offset > compressed_file_len {
        return Err(ferrosa_common::Error::InvalidFormat(format!(
            "compressed chunk offset exceeds Data.db length at index {chunk_index}"
        )));
    }
    if next_offset < chunk_offset {
        return Err(ferrosa_common::Error::InvalidFormat(format!(
            "compressed chunk offsets are not monotonic at index {chunk_index}"
        )));
    }

    let chunk_size = usize::try_from(next_offset - chunk_offset).map_err(|_| {
        ferrosa_common::Error::InvalidFormat(format!(
            "compressed chunk length overflows address space at index {chunk_index}"
        ))
    })?;
    if chunk_size > ci.max_compressed_size {
        return Err(ferrosa_common::Error::InvalidFormat(format!(
            "compressed chunk length {chunk_size} exceeds declared maximum {} at index {chunk_index}",
            ci.max_compressed_size
        )));
    }
    if chunk_size < std::mem::size_of::<u32>() {
        return Err(ferrosa_common::Error::InvalidFormat(
            "compressed chunk shorter than CRC trailer".into(),
        ));
    }

    Ok((chunk_offset, chunk_size))
}

fn read_compressed_chunk_to<R: ReadAt>(
    data: &R,
    ci: &CompressionInfo,
    compressed_file_len: u64,
    chunk_index: usize,
    compressed: &mut [u8],
    chunk: &mut [u8],
) -> Result<usize> {
    let (chunk_offset, chunk_size) = compressed_chunk_extent(ci, compressed_file_len, chunk_index)?;
    if compressed.len() != chunk_size || chunk.len() != ci.chunk_length {
        return Err(ferrosa_common::Error::InvalidData(
            "chunk buffer length mismatch".into(),
        ));
    }
    data.read_exact_at(compressed, chunk_offset)?;
    decode_compressed_chunk(ci, chunk_index, chunk_offset, compressed, chunk)
}

/// Verify and decompress one chunk's stored bytes (`compressed`, read from
/// `chunk_offset`) into `chunk`. Shared by the single-chunk read and by
/// merged reads that fetched several chunks at once.
fn decode_compressed_chunk(
    ci: &CompressionInfo,
    chunk_index: usize,
    chunk_offset: u64,
    compressed: &[u8],
    chunk: &mut [u8],
) -> Result<usize> {
    let chunk_size = compressed.len();
    if chunk_size < std::mem::size_of::<u32>() || chunk.len() != ci.chunk_length {
        return Err(ferrosa_common::Error::InvalidData(
            "chunk buffer length mismatch".into(),
        ));
    }
    let payload_len = chunk_size - std::mem::size_of::<u32>();
    let payload = &compressed[..payload_len];
    if matches!(ci.compression, crate::compression::Compression::Lz4) {
        let prefix = payload.get(..4).ok_or_else(|| {
            ferrosa_common::Error::InvalidFormat(
                "compressed chunk shorter than LZ4 length prefix".into(),
            )
        })?;
        let declared_len =
            u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]) as usize;
        if declared_len > ci.chunk_length {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "LZ4 chunk declares {declared_len} uncompressed bytes, above chunk length {}",
                ci.chunk_length
            )));
        }
    }
    let stored_crc = u32::from_be_bytes([
        compressed[payload_len],
        compressed[payload_len + 1],
        compressed[payload_len + 2],
        compressed[payload_len + 3],
    ]);
    let actual_crc = crc32fast::hash(payload);
    if actual_crc != stored_crc {
        return Err(ferrosa_common::Error::InvalidData(format!(
            "compressed chunk CRC mismatch at offset {chunk_offset}: expected {stored_crc:#010x}, got {actual_crc:#010x}"
        )));
    }

    let written = ci.compression.decompress_into(payload, chunk)?;
    let chunk_start = u64::try_from(chunk_index)
        .ok()
        .and_then(|index| index.checked_mul(ci.chunk_length as u64))
        .ok_or_else(|| {
            ferrosa_common::Error::InvalidFormat(format!(
                "uncompressed chunk offset overflows at index {chunk_index}"
            ))
        })?;
    let max_len = ci.data_length.saturating_sub(chunk_start);
    if written as u64 > max_len.min(ci.chunk_length as u64) {
        return Err(ferrosa_common::Error::InvalidData(format!(
            "decompressed chunk {chunk_index} length {} exceeds expected bound",
            written
        )));
    }
    Ok(written)
}

/// Test seam for the offset-fuzz target. This is absent from normal builds and
/// delegates to the same chunk reader used by `SSTableReader`.
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub fn fuzz_read_compressed_chunk<R: ReadAt>(
    data: &R,
    ci: &CompressionInfo,
    compressed_file_len: u64,
    chunk_index: usize,
) -> Result<Vec<u8>> {
    read_compressed_chunk(data, ci, compressed_file_len, chunk_index)
}

#[derive(Clone)]
enum ChunkBytes {
    Native(crate::resident_cache::arena::ReadBuffer),
    Legacy(Arc<Vec<u8>>),
}
impl std::ops::Deref for ChunkBytes {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Self::Native(bytes) => bytes.as_ref(),
            Self::Legacy(bytes) => bytes.as_slice(),
        }
    }
}

// Operation-scoped ownership makes returned slices valid without extending a
// temporary cache lease's lifetime or copying into the scalar decoder scratch.
fn pinned_chunk_view(
    first: &std::sync::OnceLock<(usize, ChunkBytes)>,
    index: usize,
    start: usize,
    len: usize,
    load: impl FnOnce() -> Result<ChunkBytes>,
) -> Result<Option<&[u8]>> {
    if first.get().is_none() {
        let _ = first.set((index, load()?));
    }
    Ok(first
        .get()
        .filter(|(key, _)| *key == index)
        .and_then(|(_, bytes)| start.checked_add(len).and_then(|end| bytes.get(start..end))))
}

/// Bytes of chunk `index` for one piece of a `read_at`.
///
/// With `pin_first`, the first chunk a read session touches is resolved once
/// and kept in `first` for the session, exactly as [`pinned_chunk_view`] keeps
/// it for `read_exact_slice`; every later small read inside that chunk borrows
/// it instead of looking the cache up again. Any other chunk is resolved per
/// call through `load` and held in `unpinned` for the caller's copy.
fn session_chunk<'a>(
    first: &'a std::sync::OnceLock<(usize, ChunkBytes)>,
    pin_first: bool,
    index: usize,
    unpinned: &'a mut Option<ChunkBytes>,
    load: impl Fn() -> Result<ChunkBytes>,
) -> Result<&'a [u8]> {
    if pin_first && first.get().is_none() {
        let bytes = load()?;
        first.get_or_init(|| (index, bytes));
    }
    if let Some((_, bytes)) = first.get().filter(|(key, _)| *key == index) {
        return Ok(bytes);
    }
    let bytes: &'a ChunkBytes = unpinned.insert(load()?);
    Ok(bytes)
}

struct ChunkedCompressedData<'a, R: ReadAt> {
    data: &'a R,
    ci: &'a CompressionInfo,
    compressed_file_len: u64,
    cache: &'a ChunkCache,
    first: std::sync::OnceLock<(usize, ChunkBytes)>,
    /// Point reads only: `read_at` keeps the first chunk it resolves.
    pin_first_chunk: bool,
}

impl<'a, R: ReadAt> ChunkedCompressedData<'a, R> {
    fn with_length(
        data: &'a R,
        ci: &'a CompressionInfo,
        cache: &'a ChunkCache,
        compressed_file_len: u64,
    ) -> Result<Self> {
        if ci.chunk_length == 0 {
            return Err(ferrosa_common::Error::InvalidFormat(
                "compressed SSTable has zero chunk length".into(),
            ));
        }
        Ok(Self {
            data,
            ci,
            compressed_file_len,
            cache,
            first: std::sync::OnceLock::new(),
            pin_first_chunk: false,
        })
    }

    /// Keep the first chunk `read_at` resolves for this session's lifetime.
    fn pin_first_chunk(mut self, pin: bool) -> Self {
        self.pin_first_chunk = pin;
        self
    }

    fn chunk(&self, chunk_index: usize) -> Result<ChunkBytes> {
        if let Some((_, bytes)) = self.first.get().filter(|(key, _)| *key == chunk_index) {
            return Ok(bytes.clone());
        }
        // A resident-only read may resolve only so many chunks before it is
        // handed to a blocking thread. Free outside such a read.
        ferrosa_common::read_scope::charge_chunk(
            (self.cache as *const ChunkCache as usize).wrapping_add(chunk_index),
        )?;
        if let Some(cache) = &self.cache.resident {
            let source = CompressedSource { data: self, cache };
            let config = crate::resident_cache::coalesce_config().per_reader();
            if let Some(bytes) = cache.load_from(chunk_index, &source, config)? {
                return Ok(ChunkBytes::Native(bytes));
            }
        }
        if let Some(chunk) = self.cache.get(&chunk_index) {
            return Ok(ChunkBytes::Legacy(chunk));
        }

        let chunk = Arc::new(read_compressed_chunk(
            self.data,
            self.ci,
            self.compressed_file_len,
            chunk_index,
        )?);

        Ok(ChunkBytes::Legacy(self.cache.insert(chunk_index, chunk)))
    }
}

/// A compressed `Data.db` as the coalescing chunk loader sees it.
struct CompressedSource<'a, 'b, R: ReadAt> {
    data: &'a ChunkedCompressedData<'b, R>,
    cache: &'a crate::resident_cache::chunks::CacheHandle,
}

impl<R: ReadAt> crate::resident_cache::chunks::ChunkSource for CompressedSource<'_, '_, R> {
    fn chunk_count(&self) -> usize {
        self.data.ci.data_chunk_count()
    }
    fn decoded_len(&self, _chunk: usize) -> usize {
        self.data.ci.chunk_length
    }
    fn extent(&self, chunk: usize) -> Result<(u64, usize)> {
        compressed_chunk_extent(self.data.ci, self.data.compressed_file_len, chunk)
    }
    fn read_span(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.data.data.read_exact_at(buf, offset)
    }
    fn decode(&self, chunk: usize, raw: &[u8], out: &mut [u8]) -> Result<usize> {
        let (offset, _) = self.extent(chunk)?;
        decode_compressed_chunk(self.data.ci, chunk, offset, raw, out)
    }
    fn load_one(&self, chunk: usize, output: &mut [u8]) -> Result<usize> {
        let (_, size) = self.extent(chunk)?;
        let d = self.data;
        if let Ok(Some(mut input)) = self.cache.scratch(size) {
            read_compressed_chunk_to(
                d.data,
                d.ci,
                d.compressed_file_len,
                chunk,
                input.as_mut(),
                output,
            )
        } else {
            // A pinned/full pool still permits a bounded uncached read.
            let mut input = vec![0; size];
            read_compressed_chunk_to(
                d.data,
                d.ci,
                d.compressed_file_len,
                chunk,
                &mut input,
                output,
            )
        }
    }
}

impl<R: ReadAt> ReadAt for ChunkedCompressedData<'_, R> {
    fn read_exact_slice<'a>(&'a self, scratch: &'a mut [u8], offset: u64) -> Result<&'a [u8]> {
        if scratch.is_empty() {
            return Ok(scratch);
        }
        let size = self.ci.chunk_length;
        let index = (offset / size as u64) as usize;
        let start = (offset % size as u64) as usize;
        if let Some(view) = pinned_chunk_view(&self.first, index, start, scratch.len(), || {
            self.chunk(index)
        })? {
            return Ok(view);
        }
        self.read_exact_at(scratch, offset)?;
        Ok(scratch)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if buf.is_empty() || offset >= self.ci.data_length {
            return Ok(0);
        }

        let available = (self.ci.data_length - offset) as usize;
        let target = buf.len().min(available);
        let mut copied = 0usize;
        while copied < target {
            let pos = offset + copied as u64;
            let chunk_index = (pos / self.ci.chunk_length as u64) as usize;
            let chunk_offset = (pos % self.ci.chunk_length as u64) as usize;
            let mut unpinned = None;
            let chunk = session_chunk(
                &self.first,
                self.pin_first_chunk,
                chunk_index,
                &mut unpinned,
                || self.chunk(chunk_index),
            )?;
            if chunk_offset >= chunk.len() {
                break;
            }
            let n = (target - copied).min(chunk.len() - chunk_offset);
            buf[copied..copied + n].copy_from_slice(&chunk[chunk_offset..chunk_offset + n]);
            copied += n;
        }
        Ok(copied)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.ci.data_length)
    }
}

/// Wraps the raw (uncompressed) Data.db reader with per-chunk `CRC.db`
/// verification. Mirrors [`ChunkedCompressedData`]'s cache-on-miss shape,
/// but validates a chunk against its stored CRC32 instead of decompressing
/// it — a mismatch names the chunk's byte offset in Data.db (spec:
/// `publication-safety.md` M1; see `checksum` module docs for the layout).
struct ChunkedUncompressedData<'a, R: ReadAt> {
    data: &'a R,
    table: &'a ChunkCrcTable,
    data_len: u64,
    cache: &'a ChunkCache,
    first: std::sync::OnceLock<(usize, ChunkBytes)>,
    /// Point reads only: `read_at` keeps the first chunk it resolves.
    pin_first_chunk: bool,
}

impl<'a, R: ReadAt> ChunkedUncompressedData<'a, R> {
    #[cfg(test)]
    fn new(data: &'a R, table: &'a ChunkCrcTable, cache: &'a ChunkCache) -> Result<Self> {
        Self::with_length(data, table, cache, data.len()?)
    }
    fn with_length(
        data: &'a R,
        table: &'a ChunkCrcTable,
        cache: &'a ChunkCache,
        data_len: u64,
    ) -> Result<Self> {
        let expected = table.expected_chunk_count(data_len);
        if expected != table.crcs.len() as u64 {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "CRC.db chunk count {} does not match Data.db length {data_len} bytes \
                 (expected {expected} chunks of {} bytes)",
                table.crcs.len(),
                table.chunk_size
            )));
        }
        Ok(Self {
            data,
            table,
            data_len,
            cache,
            first: std::sync::OnceLock::new(),
            pin_first_chunk: false,
        })
    }

    /// Keep the first chunk `read_at` resolves for this session's lifetime.
    fn pin_first_chunk(mut self, pin: bool) -> Self {
        self.pin_first_chunk = pin;
        self
    }

    fn chunk(&self, chunk_index: usize) -> Result<ChunkBytes> {
        if let Some((_, bytes)) = self.first.get().filter(|(key, _)| *key == chunk_index) {
            return Ok(bytes.clone());
        }
        // A resident-only read may resolve only so many chunks before it is
        // handed to a blocking thread. Free outside such a read.
        ferrosa_common::read_scope::charge_chunk(
            (self.cache as *const ChunkCache as usize).wrapping_add(chunk_index),
        )?;
        if let Some(chunk) = self.cache.get(&chunk_index) {
            return Ok(ChunkBytes::Legacy(chunk));
        }

        let Some(&expected_crc) = self.table.crcs.get(chunk_index) else {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "uncompressed chunk index {chunk_index} out of bounds"
            )));
        };
        let chunk_size = self.table.chunk_size as u64;
        let chunk_offset = chunk_index as u64 * chunk_size;
        let this_chunk_len = (self.data_len - chunk_offset).min(chunk_size) as usize;
        if let Some(cache) = &self.cache.resident {
            let source = UncompressedSource { data: self };
            let config = crate::resident_cache::coalesce_config().per_reader();
            if let Some(bytes) = cache.load_from(chunk_index, &source, config)? {
                return Ok(ChunkBytes::Native(bytes));
            }
        }
        let mut bytes = vec![0u8; this_chunk_len];
        self.data.read_exact_at(&mut bytes, chunk_offset)?;
        let actual_crc = crc32fast::hash(&bytes);
        if actual_crc != expected_crc {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "CRC.db mismatch at Data.db chunk offset {chunk_offset}: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }

        let chunk = Arc::new(bytes);
        Ok(ChunkBytes::Legacy(self.cache.insert(chunk_index, chunk)))
    }
}

/// An uncompressed, CRC-checked `Data.db` as the coalescing loader sees it.
struct UncompressedSource<'a, 'b, R: ReadAt> {
    data: &'a ChunkedUncompressedData<'b, R>,
}

impl<R: ReadAt> UncompressedSource<'_, '_, R> {
    fn verify(&self, chunk: usize, bytes: &[u8]) -> Result<()> {
        let Some(&expected_crc) = self.data.table.crcs.get(chunk) else {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "uncompressed chunk index {chunk} out of bounds"
            )));
        };
        let actual_crc = crc32fast::hash(bytes);
        if actual_crc != expected_crc {
            let chunk_offset = chunk as u64 * self.data.table.chunk_size as u64;
            return Err(ferrosa_common::Error::InvalidData(format!(
                "CRC.db mismatch at Data.db chunk offset {chunk_offset}: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }
        Ok(())
    }
}

impl<R: ReadAt> crate::resident_cache::chunks::ChunkSource for UncompressedSource<'_, '_, R> {
    fn chunk_count(&self) -> usize {
        self.data.table.crcs.len()
    }
    fn decoded_len(&self, chunk: usize) -> usize {
        let size = self.data.table.chunk_size as u64;
        let offset = chunk as u64 * size;
        self.data.data_len.saturating_sub(offset).min(size) as usize
    }
    fn extent(&self, chunk: usize) -> Result<(u64, usize)> {
        if chunk >= self.chunk_count() {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "uncompressed chunk index {chunk} out of bounds"
            )));
        }
        Ok((
            chunk as u64 * self.data.table.chunk_size as u64,
            self.decoded_len(chunk),
        ))
    }
    fn read_span(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.data.data.read_exact_at(buf, offset)
    }
    fn decode(&self, chunk: usize, raw: &[u8], out: &mut [u8]) -> Result<usize> {
        self.verify(chunk, raw)?;
        let out = out.get_mut(..raw.len()).ok_or_else(|| {
            ferrosa_common::Error::InvalidData("uncompressed chunk exceeds its lease".into())
        })?;
        out.copy_from_slice(raw);
        Ok(raw.len())
    }
    fn load_one(&self, chunk: usize, output: &mut [u8]) -> Result<usize> {
        let (offset, _) = self.extent(chunk)?;
        self.data.data.read_exact_at(output, offset)?;
        self.verify(chunk, output)?;
        Ok(output.len())
    }
}

impl<R: ReadAt> ReadAt for ChunkedUncompressedData<'_, R> {
    fn read_exact_slice<'a>(&'a self, scratch: &'a mut [u8], offset: u64) -> Result<&'a [u8]> {
        if scratch.is_empty() {
            return Ok(scratch);
        }
        let size = self.table.chunk_size as usize;
        let index = (offset / size as u64) as usize;
        let start = (offset % size as u64) as usize;
        if let Some(view) = pinned_chunk_view(&self.first, index, start, scratch.len(), || {
            self.chunk(index)
        })? {
            return Ok(view);
        }
        self.read_exact_at(scratch, offset)?;
        Ok(scratch)
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if buf.is_empty() || offset >= self.data_len {
            return Ok(0);
        }
        let available = (self.data_len - offset) as usize;
        let target = buf.len().min(available);
        let mut copied = 0usize;
        while copied < target {
            let pos = offset + copied as u64;
            let chunk_index = (pos / self.table.chunk_size as u64) as usize;
            let chunk_offset = (pos % self.table.chunk_size as u64) as usize;
            let mut unpinned = None;
            let chunk = session_chunk(
                &self.first,
                self.pin_first_chunk,
                chunk_index,
                &mut unpinned,
                || self.chunk(chunk_index),
            )?;
            if chunk_offset >= chunk.len() {
                break;
            }
            let n = (target - copied).min(chunk.len() - chunk_offset);
            buf[copied..copied + n].copy_from_slice(&chunk[chunk_offset..chunk_offset + n]);
            copied += n;
        }
        Ok(copied)
    }

    fn len(&self) -> Result<u64> {
        Ok(self.data_len)
    }
}

/// Selects how [`SSTableReader`]/[`PartitionIter`] read Data.db bytes:
/// through per-chunk decompression (compressed tables), through per-chunk
/// `CRC.db` verification (uncompressed tables that carry the checksum
/// components), or directly (uncompressed tables without them — logged once
/// as "not checked", never an error). See [`SSTableReader::data_source`].
/// A sequential cursor owns its two chunk buffers. RefCell expresses local
/// mutation through ReadAt's shared-reference interface; no chunk-cache lock,
/// Arc allocation, or sharing with point readers occurs on this path.
struct ScanData<'a, R: ReadAt> {
    data: &'a R,
    compression: Option<&'a CompressionInfo>,
    crc: Option<&'a ChunkCrcTable>,
    file_len: u64,
    len: u64,
    buffers: std::cell::RefCell<ScanBuffers>,
}
#[derive(Default)]
struct ScanBuffers {
    index: Option<usize>,
    input: Vec<u8>,
    output: Vec<u8>,
    /// The verified chunk held before `output`, with its index. A merge reads
    /// a row's metadata one read ahead of its values: when the metadata ends
    /// in the next chunk, the value is back in this one. Keeping it means the
    /// step back costs neither a second fetch from the device (the read-ahead
    /// window has usually moved on) nor a second decompression.
    previous_index: Option<usize>,
    previous: Vec<u8>,
}

impl ScanBuffers {
    /// Make the held previous chunk current again, if it is chunk `index`.
    fn step_back_to(&mut self, index: usize) -> bool {
        if self.previous_index != Some(index) {
            return false;
        }
        std::mem::swap(&mut self.output, &mut self.previous);
        self.previous_index = self.index.replace(index);
        true
    }

    /// Keep the current chunk as the previous one before `output` is reloaded.
    fn retire_current(&mut self) {
        std::mem::swap(&mut self.output, &mut self.previous);
        self.previous_index = self.index.take();
    }
}

struct ScanChunkRead<'a, R>(&'a R, bool);
impl<R: ReadAt> ReadAt for ScanChunkRead<'_, R> {
    fn len(&self) -> Result<u64> {
        self.0.len()
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if self.1 {
            self.0.read_at_sparse(buf, offset)
        } else {
            self.0.read_at(buf, offset)
        }
    }
}
impl<R: ReadAt> ReadAt for ScanData<'_, R> {
    fn len(&self) -> Result<u64> {
        Ok(self.len)
    }
    fn validate_range(&self, offset: u64, len: usize) -> Result<()> {
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| ferrosa_common::Error::InvalidData("payload extent overflow".into()))?;
        if end > self.len {
            return Err(ferrosa_common::Error::InvalidData(
                "payload extends beyond data".into(),
            ));
        }
        if self.compression.is_none() && self.crc.is_none() {
            return self.data.validate_range(offset, len);
        }
        let chunk_size =
            self.compression
                .map(|c| c.chunk_length)
                .unwrap_or_else(|| self.crc.expect("CRC").chunk_size as usize) as u64;
        let mut pos = offset;
        let mut byte = [0u8; 1];
        while pos < end {
            self.read_exact_at(&mut byte, pos)?;
            pos = (pos / chunk_size + 1) * chunk_size;
        }
        Ok(())
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        if self.compression.is_none() && self.crc.is_none() {
            return self.data.read_at(buf, offset);
        }
        let chunk_size = self
            .compression
            .map(|c| c.chunk_length)
            .unwrap_or_else(|| self.crc.expect("CRC or compression").chunk_size as usize);
        let mut copied = 0;
        let available = self.len.saturating_sub(offset).min(buf.len() as u64) as usize;
        let mut buffers = self.buffers.borrow_mut();
        while copied < available {
            let pos = offset + copied as u64;
            let index = (pos / chunk_size as u64) as usize;
            if buffers.index != Some(index) && !buffers.step_back_to(index) {
                let sparse = buffers
                    .index
                    .is_some_and(|previous| previous.checked_add(1) != Some(index));
                let source = ScanChunkRead(self.data, sparse);
                // On an error below neither slot claims a chunk it does not hold:
                // `index` stays `None` and `output` is never served.
                buffers.retire_current();
                if let Some(ci) = self.compression {
                    let ScanBuffers { input, output, .. } = &mut *buffers;
                    read_compressed_chunk_into(&source, ci, self.file_len, index, input, output)?;
                } else {
                    let table = self.crc.expect("CRC table");
                    let start = index as u64 * chunk_size as u64;
                    let len = self.len.saturating_sub(start).min(chunk_size as u64) as usize;
                    buffers.output.resize(len, 0);
                    source.read_exact_at(&mut buffers.output, start)?;
                    if table.crcs.get(index).copied() != Some(crc32fast::hash(&buffers.output)) {
                        return Err(ferrosa_common::Error::InvalidData(format!(
                            "CRC.db mismatch at Data.db chunk offset {start}"
                        )));
                    }
                }
                let expected = self
                    .len
                    .saturating_sub(index as u64 * chunk_size as u64)
                    .min(chunk_size as u64) as usize;
                if buffers.output.len() != expected {
                    return Err(ferrosa_common::Error::InvalidData(
                        "decompressed chunk length mismatch".into(),
                    ));
                }
                buffers.index = Some(index);
            }
            let within = (pos % chunk_size as u64) as usize;
            let n = (buffers.output.len() - within).min(available - copied);
            buf[copied..copied + n].copy_from_slice(&buffers.output[within..within + n]);
            copied += n;
        }
        Ok(copied)
    }
}

enum ReadSource<'a, R: ReadAt> {
    Compaction(compaction_scan::CompactionData<'a, R>),
    Scan(ScanData<'a, R>),
    Compressed(ChunkedCompressedData<'a, R>),
    Verified(ChunkedUncompressedData<'a, R>),
    Raw(FixedLengthRead<'a, R>),
    /// An `fnf` data file, read as the partition stream its frames hold.
    Fnf(fnf_source::FnfData<'a, R>),
}

impl<R: ReadAt> ReadAt for ReadSource<'_, R> {
    fn read_exact_slice<'a>(&'a self, scratch: &'a mut [u8], offset: u64) -> Result<&'a [u8]> {
        match self {
            Self::Compaction(d) => d.read_exact_slice(scratch, offset),
            Self::Scan(d) => d.read_exact_slice(scratch, offset),
            Self::Compressed(d) => d.read_exact_slice(scratch, offset),
            Self::Verified(d) => d.read_exact_slice(scratch, offset),
            Self::Raw(d) => d.read_exact_slice(scratch, offset),
            Self::Fnf(d) => d.read_exact_slice(scratch, offset),
        }
    }

    fn validate_range(&self, offset: u64, len: usize) -> Result<()> {
        match self {
            Self::Compaction(d) => d.validate_range(offset, len),
            Self::Scan(d) => d.validate_range(offset, len),
            Self::Compressed(d) => d.validate_range(offset, len),
            Self::Verified(d) => d.validate_range(offset, len),
            Self::Raw(d) => d.validate_range(offset, len),
            Self::Fnf(d) => d.validate_range(offset, len),
        }
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
        match self {
            Self::Compaction(d) => d.read_at(buf, offset),
            Self::Scan(d) => d.read_at(buf, offset),
            Self::Compressed(d) => d.read_at(buf, offset),
            Self::Verified(d) => d.read_at(buf, offset),
            Self::Raw(d) => d.read_at(buf, offset),
            Self::Fnf(d) => d.read_at(buf, offset),
        }
    }

    fn len(&self) -> Result<u64> {
        match self {
            Self::Compaction(d) => d.len(),
            Self::Scan(d) => d.len(),
            Self::Compressed(d) => d.len(),
            Self::Verified(d) => d.len(),
            Self::Raw(d) => d.len(),
            Self::Fnf(d) => d.len(),
        }
    }
}

/// Handles to all component files for an SSTable.
pub struct SSTableComponents<R> {
    /// Data.db file handle.
    pub data: R,
    /// Partitions.db file handle.
    pub partitions: R,
    /// Rows.db file handle.
    pub rows: R,
    /// Bloom filter bytes (Filter.db, read fully into memory).
    pub filter: Vec<u8>,
    /// CompressionInfo.db bytes (`None` if uncompressed).
    pub compression_info: Option<Vec<u8>>,
    /// Statistics.db bytes.
    pub statistics: Vec<u8>,
}

/// Hard ceiling on resident `seek_to_token` summary entries per SSTable
/// reader. The summary is downsampled to at most this many `(token, offset)`
/// pairs (~16 B each → ~1 MB) regardless of partition count, so a reader's
/// memory does not scale with table size. Tables with fewer partitions keep a
/// full (stride-1) index. See `build_token_summary`.
const PARTITION_TOKEN_SUMMARY_MAX_ENTRIES: usize = 65_536;

/// One partition key prepared for a point read that probes many SSTables.
///
/// The key's filter hash (Murmur3) and its byte-comparable encoding depend on
/// the key alone, not on the SSTable, so a read computes each at most once and
/// every [`SSTableReader`] it probes reuses them. Both are computed on first
/// use: a read that prunes every SSTable by token never hashes, and one that
/// every bloom filter rejects never encodes.
pub struct PointKey<'a> {
    key: &'a DecoratedKey,
    filter_hash: std::cell::OnceCell<(i64, i64)>,
    encoded: std::cell::OnceCell<Vec<u8>>,
}

impl<'a> PointKey<'a> {
    /// Prepare `key`. Nothing is computed yet.
    pub fn new(key: &'a DecoratedKey) -> Self {
        Self {
            key,
            filter_hash: std::cell::OnceCell::new(),
            encoded: std::cell::OnceCell::new(),
        }
    }

    /// The key this was prepared from.
    pub fn key(&self) -> &'a DecoratedKey {
        self.key
    }

    fn filter_hash(&self) -> (i64, i64) {
        *self.filter_hash.get_or_init(|| self.key.filter_hash())
    }

    fn encoded(&self) -> &[u8] {
        self.encoded
            .get_or_init(|| crate::byte_comparable::encode(self.key))
    }
}

/// Composes all SSTable component readers into a single read interface.
pub struct SSTableReader<R: ReadAt> {
    partition_index: PartitionIndex<R>,
    index_bounds_are_byte_comparable: bool,
    bloom_filter: BloomFilter,
    compression_info: Option<CompressionInfo>,
    /// As stored: the delta base every [`DataReader`] decodes against.
    stored: SerializationHeader,
    /// `stored` with its timestamp bounds normalised (t_cf637b6e); what
    /// [`Self::header`] returns.
    header: SerializationHeader,
    data: R,
    /// Logical extent captured once for this immutable generation.
    data_len: u64,
    /// Bounded cache of decompressed compressed Data.db chunks. Point reads use
    /// this to avoid decompressing the whole SSTable for one partition/row.
    decompressed_chunks: ChunkCache,
    /// Parsed `CRC.db` (uncompressed tables only), loaded via
    /// [`Self::load_crc_table`]. `None` for compressed tables and for
    /// uncompressed tables whose `CRC.db` has not been (or cannot be)
    /// loaded — old SSTables predating T-011 keep working, "not checked".
    crc_table: Option<ChunkCrcTable>,
    /// Bounded cache of CRC-verified raw Data.db chunks, mirroring
    /// `decompressed_chunks` for the uncompressed+CRC.db path.
    verified_uncompressed_chunks: ChunkCache,
    /// Parsed `Digest.crc32`, loaded via [`Self::load_digest`]. `None` when
    /// not loaded — [`Self::verify_digest`] then logs once and returns `Ok`.
    digest: Option<u32>,
    /// Logs the "no CRC.db, chunk reads unchecked" warning once per
    /// generation rather than once per read.
    crc_missing_warned: AtomicBool,
    /// Logs the "no Digest.crc32, digest unchecked" warning once per
    /// generation rather than once per call to `verify_digest`.
    digest_missing_warned: AtomicBool,
    #[allow(dead_code)]
    rows: R,
    /// Lazily-populated sorted list of partition start offsets in
    /// `data`. Built by walking the data file once via
    /// `DataReader::read_partition_count` (no cell decode, only row
    /// header walking) on the first call to `partition_offsets`.
    /// Used by `PartitionIter::skip_to_next_partition` so the merger
    /// can advance past duplicate-key sources in O(log N) without
    /// decoding any partition body — the cold-cache dominant cost
    /// (see bug-streaming-range-read-perf-50x-floor).
    partition_offsets: std::sync::OnceLock<std::sync::Arc<Vec<u64>>>,
    /// Set when the walk that built `partition_offsets` stopped on a read
    /// error, so the list ends before the last partition. A skip past its
    /// last entry must then decode its way forward and meet that error,
    /// never treat the end of the list as the end of the file.
    partition_offsets_incomplete: AtomicBool,
    /// Lazily-populated `(token, byte-offset)` pairs in Data.db
    /// order (which is token-sorted). Built by walking the index
    /// with `peek_partition_key + skip_to_next_partition` once.
    /// Backs `PartitionIter::seek_to_token` so a token-bounded read
    /// can jump straight to the first matching partition instead of
    /// decoding every preceding partition — the difference between
    /// O(matches) and O(table_size) per repair session.
    partition_token_offsets: std::sync::OnceLock<std::sync::Arc<Vec<(i64, u64)>>>,
    /// Clustering-order version of this SSTable (t_8f93be9a).
    row_order: ClusteringRowOrder,
    /// Layout of this SSTable's Rows.db entries: ferrosa's or Cassandra's
    /// (t_de515fd2).
    row_index_format: RowIndexFormat,
    /// The table's clustering order, ascending, from the header.
    clustering_cmp: ferrosa_common::ClusteringComparator,
    /// The order rows and row-index keys are ACTUALLY stored in:
    /// `clustering_cmp` for version 2, raw bytes for a legacy version 1 file.
    stored_order: ferrosa_common::ClusteringComparator,
    /// What the writer of this file recorded about the write times in it, if
    /// it recorded them. See [`Self::write_time_bounds`].
    write_time_bounds: Option<crate::statistics::WriteTimeBounds>,
    /// Set when Data.db is an `fnf` file. `data_len` is then the length of
    /// the partition stream its frames hold, not of the file.
    fnf: Option<fnf_source::FnfFile>,
}

impl<R: ReadAt> SSTableReader<R> {
    /// Move component readers without reloading immutable parsed metadata.
    /// The mapping must preserve the bytes of each component (for example a rename).
    pub fn map_readers<T: ReadAt>(
        self,
        mut map: impl FnMut(R) -> Result<T>,
    ) -> Result<SSTableReader<T>> {
        Ok(SSTableReader {
            partition_index: self.partition_index.map_reader(&mut map)?,
            index_bounds_are_byte_comparable: self.index_bounds_are_byte_comparable,
            bloom_filter: self.bloom_filter,
            compression_info: self.compression_info,
            stored: self.stored,
            header: self.header,
            data: map(self.data)?,
            data_len: self.data_len,
            decompressed_chunks: self.decompressed_chunks,
            crc_table: self.crc_table,
            verified_uncompressed_chunks: self.verified_uncompressed_chunks,
            digest: self.digest,
            crc_missing_warned: self.crc_missing_warned,
            digest_missing_warned: self.digest_missing_warned,
            rows: map(self.rows)?,
            partition_offsets: self.partition_offsets,
            partition_offsets_incomplete: self.partition_offsets_incomplete,
            partition_token_offsets: self.partition_token_offsets,
            row_order: self.row_order,
            row_index_format: self.row_index_format,
            clustering_cmp: self.clustering_cmp,
            stored_order: self.stored_order,
            write_time_bounds: self.write_time_bounds,
            fnf: self.fnf,
        })
    }

    /// Open an SSTable from its component file handles.
    ///
    /// Parses the bloom filter, compression info, and statistics from their
    /// in-memory byte buffers, and opens the partition index from its reader.
    pub fn open(components: SSTableComponents<R>) -> Result<Self> {
        // Measured once: an immutable generation's extent does not change.
        let physical_len = components.data.len()?;
        let fnf = Self::open_fnf(&components, physical_len)?;
        let data_len = fnf
            .as_ref()
            .map_or(physical_len, |file| file.directory.logical_len());
        let bloom_filter = BloomFilter::read(&components.filter)?;

        let compression_info = match components.compression_info {
            Some(ref ci_bytes) => Some(CompressionInfo::read(ci_bytes)?),
            None => None,
        };

        let stats = read_statistics(&components.statistics)?;
        let row_order = stats.stats.clustering_row_order(&stats.header);
        let row_index_format = stats.stats.row_index_format();
        let write_time_bounds = stats.write_time_bounds;
        let header = stats.header;
        let clustering_cmp =
            ferrosa_common::ClusteringComparator::from_types(&header.clustering_types).ascending();
        let stored_order = match row_order {
            ClusteringRowOrder::Typed => clustering_cmp.clone(),
            ClusteringRowOrder::LegacyBytewise => {
                ferrosa_common::ClusteringComparator::legacy_bytewise()
            }
        };
        let mut normalised_header = header.clone();
        (
            normalised_header.min_timestamp,
            normalised_header.max_timestamp,
        ) = ferrosa_common::cell_ts::normalize_timestamp_bounds(
            header.min_timestamp,
            header.max_timestamp,
        );

        let partition_index = PartitionIndex::open(components.partitions)?;
        let index_bounds_are_byte_comparable =
            crate::byte_comparable::decode(partition_index.smallest_key()).is_ok()
                && crate::byte_comparable::decode(partition_index.largest_key()).is_ok();
        // Validate the immutable component at open, without a pass-through cache wrapper.
        components.rows.len()?;
        let rows = components.rows;
        // What opening read (footer, root) is the opener's, not a read's.
        partition_index.reader().opened();
        rows.opened();

        Ok(SSTableReader {
            partition_index,
            index_bounds_are_byte_comparable,
            bloom_filter,
            compression_info,
            stored: header,
            header: normalised_header,
            data: components.data,
            data_len,
            decompressed_chunks: ChunkCache::for_reader()?,
            crc_table: None,
            verified_uncompressed_chunks: ChunkCache::for_reader()?,
            digest: None,
            crc_missing_warned: AtomicBool::new(false),
            digest_missing_warned: AtomicBool::new(false),
            rows,
            partition_offsets: std::sync::OnceLock::new(),
            partition_offsets_incomplete: AtomicBool::new(false),
            partition_token_offsets: std::sync::OnceLock::new(),
            row_order,
            row_index_format,
            clustering_cmp,
            stored_order,
            write_time_bounds,
            fnf,
        })
    }

    /// Sniffs Data.db and, when it is an `fnf` file, opens its slot directory.
    /// `None` for a BTI file. `physical_len` is the stored length of Data.db.
    fn open_fnf(
        components: &SSTableComponents<R>,
        physical_len: u64,
    ) -> Result<Option<fnf_source::FnfFile>> {
        let mut magic = [0u8; 8];
        if physical_len < magic.len() as u64 {
            return Ok(None);
        }
        components.data.read_exact_at(&mut magic, 0)?;
        if crate::fnf::sniff_format(&magic) != crate::fnf::SstableFormat::Fnf {
            return Ok(None);
        }
        if components.compression_info.is_some() {
            return Err(ferrosa_common::Error::InvalidFormat(
                "an fnf Data.db cannot have a CompressionInfo.db".into(),
            ));
        }
        let opened = crate::fnf::directory::Directory::open_sized(&components.data, physical_len)?;
        // A published file always ends in a directory and a footer. One that
        // does not was cut or damaged: it is refused here, so the engine
        // excludes it and re-fetches it, as it does a cut BTI file. Walking
        // the frames (`Directory::rebuild`) is for a salvage tool, not for
        // serving reads.
        if opened.state != crate::fnf::scan::FileState::Complete {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "fnf Data.db has no valid footer and slot directory ({:?}): the file was cut or damaged",
                opened.state
            )));
        }
        let codec =
            crate::fnf::pack::FrameCodec::from_flags(opened.header.flags).ok_or_else(|| {
                ferrosa_common::Error::InvalidFormat("fnf header names an unknown codec".into())
            })?;
        Ok(Some(fnf_source::FnfFile {
            directory: opened.directory,
            codec,
            physical_len,
        }))
    }

    /// Whether Data.db is an `fnf` file.
    pub fn is_fnf(&self) -> bool {
        self.fnf.is_some()
    }

    /// What this file's writer recorded about the write times it stored: an
    /// upper bound on every timestamp in the file and which kinds of deletion
    /// and row it holds. `None` when the file carries no such record (written
    /// before it existed, or by Cassandra) or when its stored header shows
    /// legacy nanosecond timestamps, whose decoded values are in a different
    /// domain from the recorded bound. A caller that gets `None` must treat
    /// the file as possibly holding anything.
    pub fn write_time_bounds(&self) -> Option<crate::statistics::WriteTimeBounds> {
        if self.may_hold_legacy_ns_timestamps() {
            return None;
        }
        self.write_time_bounds
    }

    /// Clustering-order version of this SSTable (t_8f93be9a).
    pub fn clustering_row_order(&self) -> ClusteringRowOrder {
        self.row_order
    }

    /// The table's clustering order (ascending), from the serialization header.
    pub fn clustering_comparator(&self) -> &ferrosa_common::ClusteringComparator {
        &self.clustering_cmp
    }

    /// Whether this SSTable's partitions store rows in an order other than
    /// the table's clustering order: a clustering-order version 1 file whose
    /// key types do not happen to order the same bytewise. Its rows must be
    /// re-sorted before they are merged, and compaction rewrites it.
    pub fn rows_need_resort(&self) -> bool {
        self.row_order == ClusteringRowOrder::LegacyBytewise
            && !self.clustering_cmp.is_bytewise_compatible()
    }

    /// Load and parse `CRC.db` bytes, enabling per-chunk verification of
    /// uncompressed Data.db reads. A no-op capability until called — old
    /// SSTables (or callers that skip this) read unchecked, logged once.
    /// Errors if the table is compressed (no `CRC.db` should exist) or if
    /// the parsed chunk table doesn't match Data.db's length.
    pub fn load_crc_table(&mut self, bytes: &[u8]) -> Result<()> {
        if self.fnf.is_some() {
            // Every fnf frame carries its own CRC32C, checked on each read.
            // CRC.db covers the stored file in fixed chunks and is not used.
            return Ok(());
        }
        if self.compression_info.is_some() {
            return Err(ferrosa_common::Error::InvalidData(
                "CRC.db does not apply to a compressed SSTable".into(),
            ));
        }
        let table = ChunkCrcTable::parse(bytes)?;
        let data_len = self.data_len;
        let expected = table.expected_chunk_count(data_len);
        if expected != table.crcs.len() as u64 {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "CRC.db chunk count {} does not match Data.db length {data_len} bytes \
                 (expected {expected} chunks of {} bytes)",
                table.crcs.len(),
                table.chunk_size
            )));
        }
        self.crc_table = Some(table);
        Ok(())
    }

    /// Load and parse `Digest.crc32` bytes, enabling [`Self::verify_digest`].
    pub fn load_digest(&mut self, bytes: &[u8]) -> Result<()> {
        self.digest = Some(checksum::parse_digest(bytes)?);
        Ok(())
    }

    /// Whether `Digest.crc32` has been loaded via [`Self::load_digest`].
    ///
    /// Every production path that opens a file-backed reader is supposed to
    /// load checksums automatically when they exist on disk (T-012,
    /// `publication-safety.md` M1) — this is the accessor tests use to check
    /// that a given open path actually did, rather than merely compiling
    /// against the optional-loading API and silently never calling it.
    pub fn digest_loaded(&self) -> bool {
        self.digest.is_some()
    }

    /// Whether `CRC.db` has been loaded via [`Self::load_crc_table`],
    /// enabling per-chunk verification on uncompressed reads. See
    /// [`Self::digest_loaded`].
    pub fn crc_table_loaded(&self) -> bool {
        self.crc_table.is_some()
    }

    /// Verify the whole-file `Digest.crc32` against the on-disk Data.db
    /// bytes (re-read here — this is an occasional/whole-file check, not a
    /// per-read hot path). `Ok(())` if no digest was loaded ("not checked",
    /// logged once); `Err` naming the expected/actual CRC32 on mismatch.
    pub fn verify_digest(&self) -> Result<()> {
        let Some(expected) = self.digest else {
            if !self.digest_missing_warned.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    "SSTable has no Digest.crc32 loaded; verify_digest is not checked \
                     (old SSTable predating T-011, or Digest.crc32 not loaded)"
                );
            }
            return Ok(());
        };
        let len = self.data.len()?;
        let mut hasher = checksum::DigestCrc32::new();
        let mut buf = vec![0u8; 1 << 16];
        let mut offset = 0u64;
        while offset < len {
            let want = ((len - offset) as usize).min(buf.len());
            self.data.read_exact_at(&mut buf[..want], offset)?;
            hasher.update(&buf[..want]);
            offset += want as u64;
        }
        let actual = hasher.finalize();
        if actual != expected {
            return Err(ferrosa_common::Error::InvalidData(format!(
                "Digest.crc32 mismatch: expected {expected:#010x}, computed {actual:#010x}"
            )));
        }
        Ok(())
    }

    /// Take over the chunks its writer wrote through to the resident cache
    /// ([`crate::OutputCache::WriteThrough`]), so reads of what was just
    /// written are served from memory without reading `Data.db`. They belong
    /// to the cache this reader would otherwise start empty: the compressed
    /// file's decompressed chunks, or an uncompressed file's `CRC.db`-verified
    /// ones. A file whose chunks are not cached here (`fnf`, no `CRC.db`,
    /// legacy per-reader cache) drops them, which evicts them.
    pub fn adopt_written_chunks(&mut self, written: crate::resident_cache::WrittenChunks) {
        if self.fnf.is_some() {
            return;
        }
        let cache = if self.compression_info.is_some() {
            &mut self.decompressed_chunks
        } else if self.crc_table.is_some() {
            &mut self.verified_uncompressed_chunks
        } else {
            return;
        };
        if cache.resident.is_some() {
            cache.resident = Some(written.into_handle());
        }
    }

    /// How many of this SSTable's data chunks reached the resident cache by
    /// reading `Data.db` back, as opposed to being written through by the
    /// writer that produced it. `0` when its chunks are not cacheable.
    pub fn data_chunks_loaded_from_file(&self) -> u64 {
        self.resident_handle()
            .map_or(0, |cache| cache.file_loaded_chunks())
    }

    /// `(resident, total)` data chunks of this SSTable in the process-wide
    /// resident cache. `(0, 0)` when its chunks are not cacheable (no
    /// resident cache, or an uncompressed file without `CRC.db`).
    pub fn resident_data_chunks(&self) -> (usize, usize) {
        let (Some(cache), total) = (self.resident_handle(), self.data_chunk_count()) else {
            return (0, 0);
        };
        (cache.resident_count(total), total)
    }

    fn resident_handle(&self) -> Option<&crate::resident_cache::chunks::CacheHandle> {
        if self.compression_info.is_some() || self.fnf.is_some() {
            self.decompressed_chunks.resident.as_ref()
        } else if self.crc_table.is_some() {
            self.verified_uncompressed_chunks.resident.as_ref()
        } else {
            None
        }
    }

    fn data_chunk_count(&self) -> usize {
        if let Some(file) = &self.fnf {
            return file.directory.slots();
        }
        if let Some(ci) = &self.compression_info {
            ci.data_chunk_count()
        } else if let Some(table) = &self.crc_table {
            table.crcs.len()
        } else {
            0
        }
    }

    /// Select how to read Data.db for this call: chunked decompression for
    /// compressed tables, chunked `CRC.db` verification for uncompressed
    /// tables that have one loaded, or a direct (unchecked) read otherwise.
    /// The unchecked case logs once per generation, never errors — an old
    /// SSTable predating T-011, or one opened without
    /// [`Self::load_crc_table`], must keep working.
    fn data_source(&self) -> Result<ReadSource<'_, R>> {
        self.data_source_with(&self.data)
    }

    /// Preserve decompression and checksum caches while borrowing a session reader.
    fn data_source_with<'a, T: ReadAt>(&'a self, data: &'a T) -> Result<ReadSource<'a, T>> {
        self.data_source_sized(data, false)
    }

    /// A point read pins its first immutable chunk for the lifetime of this source.
    fn point_read_source<'a, T: ReadAt>(&'a self, data: &'a T) -> Result<ReadSource<'a, T>> {
        self.data_source_sized(data, true)
    }

    /// Build the source using the immutable extent captured at open.
    /// `pin_first_chunk` is set for
    /// point reads, whose decoder makes many small reads inside one chunk: the
    /// chunk is resolved once and held until the source is dropped. Scans and
    /// iterators pass `false` and resolve per read, holding nothing.
    fn data_source_sized<'a, T: ReadAt>(
        &'a self,
        data: &'a T,
        pin_first_chunk: bool,
    ) -> Result<ReadSource<'a, T>> {
        if let Some(file) = &self.fnf {
            return Ok(ReadSource::Fnf(fnf_source::FnfData::new(
                data,
                file,
                Some(&self.decompressed_chunks),
            )));
        }
        if let Some(ref ci) = self.compression_info {
            Ok(ReadSource::Compressed(
                ChunkedCompressedData::with_length(
                    data,
                    ci,
                    &self.decompressed_chunks,
                    self.data_len,
                )?
                .pin_first_chunk(pin_first_chunk),
            ))
        } else if let Some(ref table) = self.crc_table {
            Ok(ReadSource::Verified(
                ChunkedUncompressedData::with_length(
                    data,
                    table,
                    &self.verified_uncompressed_chunks,
                    self.data_len,
                )?
                .pin_first_chunk(pin_first_chunk),
            ))
        } else {
            if !self.crc_missing_warned.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    "SSTable has no CRC.db loaded; uncompressed chunk reads are not \
                     checksum-verified (old SSTable predating T-011, or CRC.db not loaded)"
                );
            }
            Ok(ReadSource::Raw(FixedLengthRead {
                data,
                len: self.data_len,
            }))
        }
    }

    /// Sorted list of partition start offsets in this SSTable's
    /// `Data.db`. Lazily built on first call by walking the data
    /// file with `read_partition_count` (no cell decode); cached for
    /// the SSTable's lifetime. Subsequent calls are O(1).
    ///
    /// Used by `PartitionIter::skip_to_next_partition` for the
    /// merger's duplicate-key dedup path — pre-decoded offsets
    /// reduce a "skip past this partition" call from `O(rows × cold
    /// page faults)` (the row-walking cost of
    /// `next_partition_metadata`) to one binary search + one pos
    /// assignment.
    ///
    /// A read error stops the walk: the list then holds only the partitions
    /// before the error (possibly none), the reader is marked incomplete and
    /// an error is logged once. `validate_data_extent` counts the list, and
    /// `skip_to_next_partition` falls back to body-decode advancement past
    /// its end, so the read error reaches the caller.
    pub fn partition_offsets(&self) -> std::sync::Arc<Vec<u64>> {
        self.partition_offsets
            .get_or_init(|| {
                let mut offsets: Vec<u64> = Vec::new();
                let mut iter = match self.partitions_iter() {
                    Ok(it) => it,
                    Err(e) => {
                        self.mark_partition_offsets_incomplete(0, &e);
                        return std::sync::Arc::new(offsets);
                    }
                };
                loop {
                    let pos_before = iter.pos;
                    match iter.next_partition_count() {
                        Ok(Some(_)) => offsets.push(pos_before),
                        Ok(None) => break,
                        Err(e) => {
                            self.mark_partition_offsets_incomplete(offsets.len(), &e);
                            break;
                        }
                    }
                }
                std::sync::Arc::new(offsets)
            })
            .clone()
    }

    /// Record, once per reader, that the partition-offsets walk hit `error`
    /// after `walked` partitions.
    fn mark_partition_offsets_incomplete(&self, walked: usize, error: &ferrosa_common::Error) {
        self.partition_offsets_incomplete
            .store(true, Ordering::Release);
        tracing::error!(
            walked,
            index_partitions = self.partition_index.key_count(),
            %error,
            "Data.db partition-offsets walk stopped on a read error; skips past the last \
             walked partition decode forward instead of using the offsets"
        );
    }

    /// Sorted `(token, byte-offset-in-Data.db)` pairs for every
    /// partition in this SSTable, in token order. Lazily built on
    /// first call by walking the file with `peek_partition_key +
    /// skip_to_next_partition` (key decode only — no row bodies).
    /// Cached for the SSTable's lifetime; subsequent calls are O(1).
    ///
    /// Used by `PartitionIter::seek_to_token` to turn anti-entropy
    /// repair's "give me the partitions in token range `[a, b)`"
    /// query from O(table_size) per session into O(log N + matches)
    /// per session — the structural fix that makes repair viable on
    /// a multi-GB table.
    ///
    /// On error the list is left empty and a warning is logged;
    /// callers can detect the empty cache and fall back to a
    /// linear scan from byte 0.
    pub fn partition_token_offsets(&self) -> std::sync::Arc<Vec<(i64, u64)>> {
        self.partition_token_offsets
            .get_or_init(|| self.build_token_summary(PARTITION_TOKEN_SUMMARY_MAX_ENTRIES))
            .clone()
    }

    /// Build a **bounded, downsampled** `(token, byte-offset)` summary for
    /// `seek_to_token`: at most `max_entries` samples, taken at an even
    /// stride derived from the on-disk partition count, so a reader's
    /// resident seek index is O(max_entries) rather than O(num_partitions).
    ///
    /// This is the fix for the recovery OOM where the old full index held
    /// one entry per partition (tens of millions → ~1 GB live during a
    /// repair Merkle scan — see
    /// `../ferrosa/specs/bug-recovery-oom-nonstreaming-snapshot.md`).
    ///
    /// Invariants the seek floor-scan relies on: samples are in token
    /// (== file) order, and the **first partition is always included** as
    /// the floor anchor. The walk advances with `next_partition_metadata`
    /// (the index-free advance) — NOT `skip_to_next_partition`, which would
    /// build the full `partition_offsets` index and reintroduce the OOM.
    ///
    /// On error the summary is left empty; callers fall back to a linear
    /// scan from byte 0 (same contract as before).
    pub(crate) fn build_token_summary(
        &self,
        max_entries: usize,
    ) -> std::sync::Arc<Vec<(i64, u64)>> {
        let mut out: Vec<(i64, u64)> = Vec::new();
        let mut iter = match self.partitions_iter() {
            Ok(it) => it,
            Err(error) => {
                tracing::error!(%error, "token summary not built: Data.db could not be opened for a walk");
                return std::sync::Arc::new(out);
            }
        };
        let n = self.partition_index.key_count() as usize;
        let max = max_entries.max(1);
        // Even downsample to a hard entry ceiling. stride == 1 for tables
        // with <= max partitions, so small tables keep a full index and
        // their seek behaviour is byte-identical to the old code.
        let stride = if n <= max { 1 } else { n.div_ceil(max) };
        let mut i = 0usize;
        loop {
            let pos = iter.pos;
            match iter.peek_partition_key() {
                Ok(Some(dk)) => {
                    if i.is_multiple_of(stride) {
                        out.push((dk.token.0, pos));
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    Self::log_token_summary_cut_short(i, &error);
                    break;
                }
            }
            i += 1;
            match iter.next_partition_metadata() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(error) => {
                    Self::log_token_summary_cut_short(i, &error);
                    break;
                }
            }
        }
        std::sync::Arc::new(out)
    }

    /// The token summary holds only the samples before `error`. A seek still
    /// anchors on an earlier sample and decodes forward, so it meets the same
    /// error; this line is what says the summary is short.
    fn log_token_summary_cut_short(walked: usize, error: &ferrosa_common::Error) {
        tracing::error!(
            walked,
            %error,
            "Data.db token-summary walk stopped on a read error; seeks past the last sample \
             decode forward from it"
        );
    }

    /// Look up a partition by its decorated key.
    ///
    /// 1. Checks the bloom filter; returns `None` immediately if the key is
    ///    definitely absent.
    /// 2. Looks up the key in the partition index trie.
    /// 3. Reads the partition from Data.db at the resolved position.
    pub fn get_partition(&self, key: &DecoratedKey) -> Result<Option<Partition>> {
        self.get_partition_limited_rows(key, 0)
    }

    /// Look up a partition by its decorated key, retaining at most
    /// `row_limit` clustered rows when the limit is non-zero.
    ///
    /// This is the point-read counterpart to the row-limited range read.
    /// CQL single-partition
    /// `LIMIT` queries use it so a wide partition can return its first
    /// requested rows without decoding the full row body first.
    pub fn get_partition_limited_rows(
        &self,
        key: &DecoratedKey,
        row_limit: usize,
    ) -> Result<Option<Partition>> {
        let key = PointKey::new(key);
        // Step 1: bloom filter check
        if !self.bloom_admits(&key) {
            return Ok(None);
        }
        self.read_admitted_partition(&key, row_limit)
    }

    fn bloom_admits(&self, key: &PointKey<'_>) -> bool {
        let (h1, h2) = key.filter_hash();
        self.bloom_filter.is_present(h1, h2)
    }

    /// Read the Rows.db entry a positive Partitions.db payload points at, in
    /// this SSTable's row-index layout (ferrosa's or Cassandra's).
    fn read_row_index_entry(
        &self,
        rows: &impl ReadAt,
        position: u64,
    ) -> Result<crate::row_index::RowIndexEntry> {
        read_entry_in(rows, position, self.row_index_format)
    }

    /// Partition-index lookup for a prepared key, reusing its encoding and
    /// filter hash.
    fn lookup_point_key(&self, key: &PointKey<'_>) -> Result<PartitionLookup> {
        self.partition_index
            .lookup_encoded(key.encoded(), || key.filter_hash().1)
    }

    /// [`Self::get_partition_limited_rows`] without the bloom filter check,
    /// for a caller that has already asked [`Self::may_contain_point_key`]
    /// about this key and was told `true`.
    ///
    /// The bloom filter only prunes: the partition index decides whether the
    /// key is present, so calling this for a key the filter would reject
    /// returns `Ok(None)` as well, after an index walk.
    pub fn read_admitted_partition(
        &self,
        key: &PointKey<'_>,
        row_limit: usize,
    ) -> Result<Option<Partition>> {
        // Step 2: partition index lookup
        let lookup = self.lookup_point_key(key)?;

        let data_position = match lookup {
            PartitionLookup::RowIndex { position } => {
                self.rows
                    .with_read_session(|reader| self.read_row_index_entry(reader, position))?
                    .data_position
            }
            PartitionLookup::DataDirect { position } => position,
            PartitionLookup::NotFound => return Ok(None),
        };

        // Step 3: read partition from Data.db. For compressed tables, expose
        // an uncompressed-offset view that decompresses only addressed
        // chunks; for uncompressed tables with a loaded CRC.db, verify each
        // chunk as it is read.
        self.data.with_read_session(|data| {
            let source = self.point_read_source(data)?;
            if self.rows_need_resort() {
                return self.read_resorted_partition(&source, data_position, None, row_limit);
            }
            let mut data_reader = DataReader::new(&source, &self.stored, data_position);
            if row_limit > 0 {
                data_reader.read_partition_prefix_rows(row_limit)
            } else {
                data_reader.read_partition_limited_rows(0)
            }
        })
    }

    /// Read a whole partition of a clustering-order version 1 file whose rows
    /// are stored bytewise, put its rows in the table's clustering order, and
    /// only then apply the exclusive `after` cursor and `row_limit`: on such a
    /// file the first rows ON DISK are not the first rows of the partition
    /// (t_8f93be9a). Designed cost, until compaction rewrites the file: the
    /// whole partition is decoded.
    fn read_resorted_partition(
        &self,
        source: &impl ReadAt,
        data_position: u64,
        after: Option<&[u8]>,
        row_limit: usize,
    ) -> Result<Option<Partition>> {
        let mut data_reader = DataReader::new(source, &self.stored, data_position);
        let Some(mut partition) = data_reader.read_partition_limited_rows(0)? else {
            return Ok(None);
        };
        self.resort_rows(&mut partition.rows);
        if let Some(start) = after {
            partition.rows.retain(|row| {
                self.clustering_cmp.compare(&row.clustering, start) == std::cmp::Ordering::Greater
            });
        }
        if row_limit > 0 {
            partition.rows.truncate(row_limit);
        }
        Ok(Some(partition))
    }

    /// Put one partition's rows, as decoded from this file, into the table's
    /// clustering order. A no-op unless [`Self::rows_need_resort`].
    pub fn resort_rows(&self, rows: &mut [Arc<crate::types::Row>]) {
        if self.rows_need_resort() {
            rows.sort_by(|a, b| self.clustering_cmp.compare(&a.clustering, &b.clustering));
        }
    }

    /// Point-read a bounded clustering suffix without retaining the prefix or
    /// decoding the tail after the requested rows are found.
    pub fn get_partition_limited_rows_from(
        &self,
        key: &DecoratedKey,
        start_clustering: &[u8],
        row_limit: usize,
    ) -> Result<Option<Partition>> {
        let key = PointKey::new(key);
        if !self.bloom_admits(&key) {
            return Ok(None);
        }
        self.read_admitted_partition_from(&key, start_clustering, row_limit)
    }

    /// [`Self::get_partition_limited_rows_from`] without the bloom filter
    /// check; see [`Self::read_admitted_partition`].
    pub fn read_admitted_partition_from(
        &self,
        key: &PointKey<'_>,
        start_clustering: &[u8],
        row_limit: usize,
    ) -> Result<Option<Partition>> {
        let data_position = match self.lookup_point_key(key)? {
            PartitionLookup::RowIndex { position } => {
                self.read_row_index_entry(&self.rows, position)?
                    .data_position
            }
            PartitionLookup::DataDirect { position } => position,
            PartitionLookup::NotFound => return Ok(None),
        };
        let source = self.point_read_source(&self.data)?;
        if self.rows_need_resort() {
            return self.read_resorted_partition(
                &source,
                data_position,
                Some(start_clustering),
                row_limit,
            );
        }
        let mut reader = DataReader::new(&source, &self.stored, data_position);
        reader.read_partition_suffix_rows(start_clustering, row_limit, &self.stored_order)
    }

    /// Return whether a point read should probe this SSTable for `key`.
    ///
    /// Bloom filters reject definitely-absent keys. New Ferrosa SSTables also
    /// store byte-comparable token-ordered key bounds in Partitions.db, which
    /// lets callers skip tables outside the key range before doing trie/index
    /// work. Older fixtures stored raw key bytes in that slot, so range pruning
    /// is enabled only when both bounds decode as byte-comparable keys.
    pub fn may_contain_key(&self, key: &DecoratedKey) -> bool {
        self.may_contain_point_key(&PointKey::new(key))
    }

    /// [`Self::may_contain_key`] for a key prepared once for the whole read,
    /// so its hash and encoding are shared by every SSTable the read probes
    /// and by the [`Self::read_admitted_partition`] that follows a `true`.
    pub fn may_contain_point_key(&self, key: &PointKey<'_>) -> bool {
        if !self.bloom_admits(key) {
            return false;
        }

        if self.index_bounds_are_byte_comparable {
            let encoded = key.encoded();
            if encoded < self.partition_index.smallest_key()
                || encoded > self.partition_index.largest_key()
            {
                return false;
            }
        }

        true
    }

    /// Look up a single clustered row by partition key and clustering bytes.
    ///
    /// New SSTables may carry a Rows.db entry for wide clustered partitions;
    /// in that case this jumps directly to the row offset. Legacy SSTables
    /// without Rows.db fall back to a streaming in-partition scan.
    pub fn get_clustering_row(
        &self,
        key: &DecoratedKey,
        clustering: &[u8],
    ) -> Result<Option<Partition>> {
        let (h1, h2) = key.filter_hash();
        if !self.bloom_filter.is_present(h1, h2) {
            return Ok(None);
        }

        let lookup = self.partition_index.lookup(key)?;
        let (data_position, row_index_position) = match lookup {
            // A Cassandra row-index trie maps block separators, not rows: an
            // exact lookup in it would miss rows that exist. Scan the
            // partition from its start instead (forge t_de515fd2).
            PartitionLookup::RowIndex { position }
                if self.row_index_format == RowIndexFormat::Cassandra =>
            {
                (
                    self.read_row_index_entry(&self.rows, position)?
                        .data_position,
                    None,
                )
            }
            PartitionLookup::RowIndex { position } => {
                let entry = self.read_row_index_entry(&self.rows, position)?;
                // The trie is keyed in the order the rows are stored in.
                let mut probe = Vec::with_capacity(clustering.len() + 8);
                self.stored_order.encode_sort_key(clustering, &mut probe);
                let Some(row_offset) = lookup_clustering_in_entry(&self.rows, &entry, &probe)?
                else {
                    return Ok(None);
                };
                (entry.data_position + row_offset, Some(entry))
            }
            PartitionLookup::DataDirect { position } => (position, None),
            PartitionLookup::NotFound => return Ok(None),
        };

        if let Some(entry) = row_index_position {
            let source = self.data_source()?;
            let mut header_reader = DataReader::new(&source, &self.stored, entry.data_position);
            let Some((partition_key, deletion, static_row)) =
                header_reader.read_partition_header_only()?
            else {
                return Ok(None);
            };
            let mut row_reader = DataReader::new(&source, &self.stored, data_position);
            let Some(row) = row_reader.read_next_clustered_row()? else {
                return Ok(None);
            };
            if row.clustering != clustering {
                return Ok(None);
            }
            return Ok(Some(Partition {
                key: partition_key,
                deletion,
                static_row,
                rows: vec![Arc::new(row)],
            }));
        }

        let source = self.data_source()?;
        self.get_clustering_row_by_scan(&source, data_position, clustering)
    }

    fn get_clustering_row_by_scan(
        &self,
        data: &impl ReadAt,
        data_position: u64,
        clustering: &[u8],
    ) -> Result<Option<Partition>> {
        let mut data_reader = DataReader::new(data, &self.stored, data_position);
        let Some((partition_key, deletion, static_row)) =
            data_reader.read_partition_header_only()?
        else {
            return Ok(None);
        };
        while let Some(row) = data_reader.read_next_clustered_row()? {
            match self.stored_order.compare(&row.clustering, clustering) {
                std::cmp::Ordering::Less => continue,
                std::cmp::Ordering::Equal => {
                    return Ok(Some(Partition {
                        key: partition_key,
                        deletion,
                        static_row,
                        rows: vec![Arc::new(row)],
                    }));
                }
                std::cmp::Ordering::Greater => return Ok(None),
            }
        }
        Ok(None)
    }

    /// Returns the number of partitions in this SSTable.
    pub fn key_count(&self) -> u64 {
        self.partition_index.key_count()
    }

    /// Returns a reference to the bloom filter.
    pub fn bloom_filter(&self) -> &BloomFilter {
        &self.bloom_filter
    }

    /// The serialization header with its timestamp bounds in the microsecond
    /// domain every decoded cell is in (see
    /// [`ferrosa_common::cell_ts::normalize_timestamp_bounds`]). Use this for
    /// anything that reasons about the cells: compaction output headers, purge,
    /// metadata.
    pub fn header(&self) -> &SerializationHeader {
        &self.header
    }

    /// The serialization header exactly as Statistics.db stores it. Its
    /// `min_timestamp` is the delta base of Data.db, so a [`DataReader`] must be
    /// built from this, never from [`Self::header`].
    pub fn stored_header(&self) -> &SerializationHeader {
        &self.stored
    }

    /// Whether this SSTable's stored bounds show legacy nanosecond timestamps
    /// (t_cf637b6e). A file with an unknown maximum may still hold some; its
    /// [`Self::header`] bounds are widened for that case.
    pub fn may_hold_legacy_ns_timestamps(&self) -> bool {
        let h = &self.stored;
        ferrosa_common::is_legacy_ns(h.min_timestamp)
            || ferrosa_common::is_legacy_ns(h.max_timestamp)
    }

    /// Returns a reference to the compression info, if present.
    pub fn compression_info(&self) -> Option<&CompressionInfo> {
        self.compression_info.as_ref()
    }

    /// The `Data.db` source this reader was opened over, for a caller that
    /// needs its I/O accounting. Reads go through the reader, not through this.
    pub fn data_source_file(&self) -> &R {
        &self.data
    }

    /// Returns the length of the Data.db file (or buffer) in bytes.
    pub fn data_file_length(&self) -> Result<u64> {
        Ok(self.data_len)
    }

    /// Number of partitions reachable by walking `Data.db` from byte 0, using
    /// the partition-count fast path (no cell decode). On a healthy SSTable this
    /// equals [`key_count`](Self::key_count). On a `Data.db` truncated mid-file
    /// the walk stops early and this is strictly less than `key_count`.
    ///
    /// Cheap: one streaming pass over partition headers (the same machinery the
    /// merger's dedup path already uses via `partition_offsets`).
    pub fn walkable_partition_count(&self) -> u64 {
        // `partition_offsets()` walks Data.db with `read_partition_count`,
        // pushing one offset per successfully decoded partition and stopping at
        // the first read error or clean EOF. Its length is the number of
        // partitions whose headers are fully present in Data.db.
        self.partition_offsets().len() as u64
    }

    /// Reject an SSTable whose `Data.db` is shorter than what its own partition
    /// index claims. Converts a silent query-time truncation (the P0
    /// crash-non-atomic-flush corruption) into a loud load-time error.
    ///
    /// Detection: the partition index footer records `key_count` (the number of
    /// partitions written). We walk `Data.db` and count how many partition
    /// headers are actually reachable. A truncated `Data.db` yields fewer
    /// reachable partitions than the index claims.
    ///
    /// Conservative by construction:
    /// - An empty index (`key_count == 0`) passes.
    /// - A zero-byte `Data.db` for a non-empty index is already caught by the
    ///   startup zero-byte critical-component check; here it would also fail
    ///   (0 reachable < key_count), which is correct.
    /// - It does NOT depend on offset arithmetic, Rows.db contents, or
    ///   byte-comparable key bounds, so it never false-positives on healthy
    ///   small-partition SSTables (the regression an offset-based check hit).
    pub fn validate_data_extent(&self) -> Result<()> {
        let expected = self.key_count();
        if expected == 0 {
            return Ok(());
        }
        let reachable = self.walkable_partition_count();
        if reachable < expected {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "Data.db truncated: index claims {expected} partitions but only {reachable} \
                 are reachable by walking Data.db (length {}); the SSTable's data was lost \
                 (likely a non-crash-atomic flush killed mid-write)",
                self.data_file_length().unwrap_or(0)
            )));
        }
        Ok(())
    }

    /// Returns the approximate total size of this SSTable in bytes.
    ///
    /// Sums the sizes of the data file and the partition index. For
    /// in-memory readers (tests), this is the byte count of the `Vec<u8>`
    /// buffers. For file-backed readers, it reflects the actual file sizes.
    pub fn total_size(&self) -> u64 {
        let data_len = self.data_len;
        let partitions_len = self.partition_index.file_size();
        data_len + partitions_len
    }

    /// Returns the smallest key stored in the partition index as raw
    /// byte-comparable encoded bytes. Decode with `byte_comparable::decode`.
    pub fn smallest_key_bytes(&self) -> &[u8] {
        self.partition_index.smallest_key()
    }

    /// Returns the largest key stored in the partition index as raw
    /// byte-comparable encoded bytes. Decode with `byte_comparable::decode`.
    pub fn largest_key_bytes(&self) -> &[u8] {
        self.partition_index.largest_key()
    }

    /// Stream partitions from this SSTable in storage (token) order, one at
    /// a time, without materializing the whole file into memory.
    ///
    /// The returned iterator borrows this `SSTableReader` for its lifetime
    /// and decompresses the Data.db once up-front (for compressed
    /// SSTables) or reads directly from the underlying [`ReadAt`] (for
    /// uncompressed). Each call to [`PartitionIter::next_partition`] yields
    /// at most one partition; the iterator returns `Ok(None)` at EOF.
    ///
    /// Memory: `O(decompressed_chunk_cache_entries * chunk_length)` for
    /// compressed SSTables via the bounded chunk LRU, `O(1)` for uncompressed.
    /// Independent of partition count.
    pub fn partitions_iter(&self) -> Result<PartitionIter<'_, R>> {
        PartitionIter::new(self)
    }

    /// Sequential, task-owned scan buffers bypass the shared chunk caches.
    /// The cursor is deliberately not Sync; each worker owns its decode state.
    pub fn scan_iter(&self) -> Result<PartitionIter<'_, R>> {
        if let Some(file) = &self.fnf {
            return Ok(PartitionIter {
                sst: self,
                pos: 0,
                resorted: None,
                stored_order: false,
                source: ReadSource::Fnf(fnf_source::FnfData::new(&self.data, file, None)),
            });
        }
        let file_len = self.data_len;
        if let Some(crc) = &self.crc_table {
            if crc.expected_chunk_count(file_len) != crc.crcs.len() as u64 {
                return Err(ferrosa_common::Error::InvalidData(
                    "CRC.db chunk count mismatch".into(),
                ));
            }
        }
        let len = self
            .compression_info
            .as_ref()
            .map_or(file_len, |ci| ci.data_length);
        Ok(PartitionIter {
            sst: self,
            pos: 0,
            resorted: None,
            stored_order: false,
            source: ReadSource::Scan(ScanData {
                data: &self.data,
                compression: self.compression_info.as_ref(),
                crc: self.crc_table.as_ref(),
                file_len,
                len,
                buffers: std::cell::RefCell::new(ScanBuffers::default()),
            }),
        })
    }

    /// How many legacy nanosecond timestamps (t_cf637b6e) Data.db holds,
    /// counted by decoding every partition once. Zero for a file written by a
    /// fixed build or rewritten by compaction. Memory is bounded to one
    /// partition.
    pub fn count_legacy_ns_timestamps(&self) -> Result<u64> {
        let source = self.data_source()?;
        let mut reader = crate::data::DataReader::new(&source, &self.stored, 0);
        while reader.read_partition()?.is_some() {}
        Ok(reader.legacy_ns_normalised())
    }

    /// Best-effort salvage of every partition, recovering each partition's
    /// header and leading rows even when a later row fails to decode.
    ///
    /// Streamed end to end. Partition starts come from a lazy walk of Data.db
    /// headers (the `next_partition_count` byte-skip walk, nothing cached), and
    /// each partition is then salvaged independently at its start, so an
    /// intra-partition parse drift (the writer-bitmap-under-count corruption
    /// signature) does NOT cascade into the next partition. Every recovered row
    /// is handed to `on_row(key, row, is_static)` from one reused buffer, so
    /// memory is one row whatever the partition or file size.
    ///
    /// The walk can only find a partition whose predecessors' headers decode;
    /// where it stops, and why, is reported in [`SalvageStats::walk_stopped`]
    /// rather than ending the pass silently (t_d34e5ffe tracks reaching the
    /// partitions after that point through the partition index).
    pub fn salvage<F>(&self, mut on_row: F) -> Result<SalvageStats>
    where
        F: FnMut(&ferrosa_common::key::DecoratedKey, &crate::types::Row, bool),
    {
        let mut stats = SalvageStats::default();
        let source = self.data_source()?;
        let mut walk = self.partitions_iter()?;
        let mut row = crate::types::Row {
            clustering: Vec::new(),
            cells: Vec::new(),
            deletion: crate::types::DeletionTime::LIVE,
            primary_key_liveness: crate::types::LivenessInfo::NONE,
        };
        loop {
            let start = walk.pos;
            match walk.next_partition_count() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => {
                    stats.walk_stopped = Some(format!(
                        "partition walk stopped at byte {start}: {e}; later partitions not attempted"
                    ));
                    break;
                }
            }
            Self::salvage_one(
                &source,
                &self.stored,
                start,
                &mut stats,
                &mut row,
                &mut on_row,
            );
        }
        // A Data.db cut on a partition boundary ends the walk at a clean EOF.
        // Only the index knows partitions are missing, so compare against it.
        let indexed = self.key_count();
        if stats.walk_stopped.is_none() && stats.partitions_total < indexed {
            stats.walk_stopped = Some(format!(
                "Data.db ended after {} of {indexed} indexed partitions (truncated)",
                stats.partitions_total
            ));
        }
        Ok(stats)
    }

    /// Salvage one partition at `offset`, updating `stats` with what it
    /// delivered and, for the first failure of each kind, why. Generic over the
    /// (possibly decompressed) data source so compressed and uncompressed
    /// SSTables share one path.
    fn salvage_one<D: ReadAt, F>(
        data: &D,
        header: &crate::statistics::SerializationHeader,
        offset: u64,
        stats: &mut SalvageStats,
        row: &mut crate::types::Row,
        on_row: &mut F,
    ) where
        F: FnMut(&ferrosa_common::key::DecoratedKey, &crate::types::Row, bool),
    {
        stats.partitions_total += 1;
        let mut reader = crate::data::DataReader::new(data, header, offset);
        match reader.salvage_partition(row, &mut *on_row) {
            Ok(Some(outcome)) => {
                if outcome.complete {
                    stats.partitions_complete += 1;
                } else {
                    stats.partitions_partial += 1;
                    if stats.first_partial.is_none() {
                        stats.first_partial = outcome
                            .stopped
                            .map(|why| format!("partition at byte {offset}: {why}"));
                    }
                }
                stats.rows_recovered += outcome.rows;
                stats.static_rows_recovered += outcome.static_rows;
            }
            Ok(None) => {}
            Err(e) => {
                stats.partitions_failed += 1;
                if stats.first_failure.is_none() {
                    stats.first_failure = Some(format!("partition header at byte {offset}: {e}"));
                }
            }
        }
    }
}

/// Load `Digest.crc32` and (for uncompressed tables) `CRC.db` into `reader`
/// from whatever paths the caller has already resolved for generation `gen`,
/// tolerating either being absent or unparseable the same way every other
/// genuinely-optional SSTable component is tolerated: a generation written
/// before T-011 has neither, and that must keep opening everywhere, logged
/// as "not checked" rather than failed (`publication-safety.md` M1).
///
/// This is the one place that implements "read the file, parse it, load it,
/// warn (never silently) on a parse failure" — centralised so every
/// production file-backed open path gets automatic checksum loading instead
/// of opting in ad hoc (T-012). Pass `crc_path: None` for compressed tables:
/// `CRC.db` never applies to them, and [`SSTableReader::load_crc_table`]
/// would otherwise report a spurious parse failure.
pub fn load_checksums_if_present<R: ReadAt>(
    reader: &mut SSTableReader<R>,
    gen: &str,
    digest_path: Option<&std::path::Path>,
    crc_path: Option<&std::path::Path>,
) {
    if let Some(digest) = digest_path.and_then(|path| read_checksum_component(gen, path)) {
        if let Err(e) = reader.load_digest(&digest) {
            tracing::warn!(
                gen, error = %e, path = ?digest_path,
                "failed to parse Digest.crc32; digest verification disabled for this generation"
            );
        }
    }
    if let Some(crc) = crc_path.and_then(|path| read_checksum_component(gen, path)) {
        if let Err(e) = reader.load_crc_table(&crc) {
            tracing::warn!(
                gen, error = %e, path = ?crc_path,
                "failed to parse CRC.db; chunk verification disabled for this generation"
            );
        }
    }
}

/// Read a checksum component. Absence is the designed pre-T-011 state and
/// returns `None` quietly. Any other read failure also returns `None` (the
/// generation still opens, unverified), but warns: an unreadable checksum file
/// must not disable verification without a trace.
fn read_checksum_component(gen: &str, path: &std::path::Path) -> Option<Vec<u8>> {
    match classify_checksum_read(std::fs::read(path)) {
        Ok(bytes) => bytes,
        Err(e) => {
            tracing::warn!(
                gen, error = %e, path = %path.display(),
                "cannot read checksum component; verification disabled on this generation"
            );
            None
        }
    }
}

/// `Ok(None)` only on `NotFound`; every other error is returned.
fn classify_checksum_read(read: std::io::Result<Vec<u8>>) -> std::io::Result<Option<Vec<u8>>> {
    match read {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Convenience wrapper of [`load_checksums_if_present`] for the common case:
/// `Digest.crc32`/`CRC.db` sit flat in `dir` as `{gen}-Digest.crc32` /
/// `{gen}-CRC.db`, exactly like every other component. Callers with a
/// non-flat layout (a nested per-generation subdirectory, live vs.
/// quarantine, `.tmp` staging names) resolve their own paths and call
/// [`load_checksums_if_present`] directly instead.
pub fn load_checksums_for_generation<R: ReadAt>(
    reader: &mut SSTableReader<R>,
    dir: &std::path::Path,
    gen: &str,
    is_compressed: bool,
) {
    let digest_path = dir.join(format!("{gen}-Digest.crc32"));
    let crc_path = dir.join(format!("{gen}-CRC.db"));
    load_checksums_if_present(
        reader,
        gen,
        Some(&digest_path),
        if is_compressed { None } else { Some(&crc_path) },
    );
}

/// Aggregate outcome of a [`SSTableReader::salvage`] pass.
#[derive(Debug, Clone, Default)]
pub struct SalvageStats {
    /// Partition starts attempted (from the Data.db header walk).
    pub partitions_total: u64,
    /// Partitions recovered fully (ended on `END_OF_PARTITION`).
    pub partitions_complete: u64,
    /// Partitions recovered partially (header + leading rows, then drift).
    pub partitions_partial: u64,
    /// Partitions whose header could not be read (nothing recovered).
    pub partitions_failed: u64,
    /// Total clustered rows recovered across all partitions.
    pub rows_recovered: u64,
    /// Total static rows recovered.
    pub static_rows_recovered: u64,
    /// Why the partition walk ended before EOF, when it did. Partitions after
    /// that point were not attempted.
    pub walk_stopped: Option<String>,
    /// Why the first partially recovered partition stopped.
    pub first_partial: Option<String>,
    /// Why the first unrecoverable partition header failed.
    pub first_failure: Option<String>,
}

/// Streaming partition iterator over an SSTable.
///
/// Returned by [`SSTableReader::partitions_iter`]. Yields partitions in
/// storage (token) order, one at a time. Compressed SSTables are read through a
/// bounded decompressed-chunk cache instead of inflating the entire Data.db.
///
/// Memory cost is constant in the number of partitions — only the
/// currently-yielded `Partition` is materialized.
pub struct PartitionIter<'a, R: ReadAt> {
    sst: &'a SSTableReader<R>,
    pos: u64,
    /// How this iterator reads Data.db — decompressed chunks (compressed
    /// tables), CRC-verified chunks (uncompressed tables with a loaded
    /// `CRC.db`), or directly (uncompressed, unchecked). Selected once at
    /// construction; see [`SSTableReader::data_source`].
    source: ReadSource<'a, R>,
    /// The current partition's rows in the table's clustering order, for a
    /// file whose rows are stored bytewise (clustering-order version 1,
    /// t_8f93be9a). `Some` between [`Self::next_partition_header_only`] and
    /// the row call that reports end-of-partition; `self.pos` is then already
    /// past the partition. Designed cost, documented: such a file is read a
    /// whole partition at a time until compaction rewrites it.
    resorted: Option<std::collections::VecDeque<crate::types::Row>>,
    /// Yield rows in STORED order even from a version 1 file (see
    /// [`Self::in_stored_order`]).
    stored_order: bool,
}

impl<'a, R: ReadAt> PartitionIter<'a, R> {
    fn new(sst: &'a SSTableReader<R>) -> Result<Self> {
        let source = sst.data_source()?;
        Ok(Self {
            sst,
            pos: 0,
            source,
            resorted: None,
            stored_order: false,
        })
    }

    /// Yield rows in the order they are stored even when the file is a
    /// clustering-order version 1 file. For a caller that re-sorts rows
    /// itself with bounded memory (compaction's external sort) instead of
    /// letting this iterator buffer each partition.
    pub fn in_stored_order(mut self) -> Self {
        self.stored_order = true;
        self
    }

    /// Whether this iterator re-sorts each partition of a version 1 file.
    fn resorts(&self) -> bool {
        !self.stored_order && self.sst.rows_need_resort()
    }

    /// Next buffered row of a re-sorted partition: `Some(row)` while rows
    /// remain, `Some(None)` once at end-of-partition, `None` when the
    /// current partition is not buffered.
    fn pop_resorted(&mut self) -> Option<Option<crate::types::Row>> {
        let buffer = self.resorted.as_mut()?;
        match buffer.pop_front() {
            Some(row) => Some(Some(row)),
            None => {
                self.resorted = None;
                Some(None)
            }
        }
    }

    /// Fail loudly where a stored-order-only API meets a re-sorted file:
    /// value spans point into Data.db in STORED order.
    fn refuse_spans_on_resorted(&self) -> Result<()> {
        if self.resorts() {
            return Err(ferrosa_common::Error::InvalidData(
                "row value spans are unavailable on a clustering-order version 1 SSTable \
                 (rows stored bytewise); read it a partition at a time (t_8f93be9a)"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Read metadata and bounds-checked pending spans. Before advancing or
    /// publishing, fetch selected spans and validate every unselected span.
    pub fn next_clustered_row_pending_into(
        &mut self,
        row: &mut crate::types::Row,
        spans: &mut Vec<crate::data::ValueSpan>,
    ) -> Result<bool> {
        self.refuse_spans_on_resorted()?;
        let mut reader = DataReader::new(&self.source, &self.sst.stored, self.pos);
        let present = reader.read_next_clustered_row_pending_into(row, spans)?;
        self.pos = reader.position();
        Ok(present)
    }

    /// Check an unselected pending value's complete extent and checksum chunks.
    pub fn validate_value_span(&self, span: crate::data::ValueSpan) -> Result<()> {
        if span.len > crate::data::MAX_VALUE_LEN {
            return Err(ferrosa_common::Error::InvalidData(
                "invalid pending value length".into(),
            ));
        }
        self.source.validate_range(span.offset, span.len)
    }

    /// Read identities/liveness into reusable storage and defer cell payloads.
    /// Values stay represented by logical offsets; skipped chunks remain verified.
    pub fn next_clustered_row_metadata_into(
        &mut self,
        row: &mut crate::types::Row,
        spans: &mut Vec<crate::data::ValueSpan>,
    ) -> Result<bool> {
        self.refuse_spans_on_resorted()?;
        let mut reader = DataReader::new(&self.source, &self.sst.stored, self.pos);
        let present = reader.read_next_clustered_row_metadata_into(row, spans)?;
        self.pos = reader.position();
        Ok(present)
    }

    /// Copy one previously validated opaque value into caller-owned storage.
    /// Scan sources support bounded refills when an earlier span is revisited.
    pub fn read_value_span(
        &self,
        span: crate::data::ValueSpan,
        buffer: &mut impl CellReadBuffer,
    ) -> Result<()> {
        let end = span
            .offset
            .checked_add(span.len as u64)
            .ok_or_else(|| ferrosa_common::Error::InvalidData("payload extent overflow".into()))?;
        if span.len > crate::data::MAX_VALUE_LEN || end > self.source.len()? {
            return Err(ferrosa_common::Error::InvalidData(
                "invalid deferred value extent".into(),
            ));
        }
        buffer.resize_for_read(span.len);
        self.source.read_exact_at(buffer.as_mut(), span.offset)
    }

    /// Yield the next partition in storage order. Returns `Ok(None)` when
    /// the iterator has reached EOF.
    /// Phase 1 of the row-streamed partition read: decode header
    /// (key + deletion + optional static row), park the iterator
    /// at the first clustered row. The follow-up call is
    /// [`Self::stream_clustered_rows`]. Together they let callers see
    /// the header **before** providing a row consumer — which is
    /// what the digest path needs (seed `PartitionDigestStream`
    /// with the header, then fold rows in).
    ///
    /// Returns `Ok(None)` at EOF.
    pub fn next_partition_header_only(
        &mut self,
    ) -> Result<
        Option<(
            ferrosa_common::DecoratedKey,
            crate::types::DeletionTime,
            Option<crate::types::Row>,
        )>,
    > {
        self.resorted = None;
        if self.resorts() {
            let Some(partition) = self.next_partition()? else {
                return Ok(None);
            };
            self.resorted = Some(
                partition
                    .rows
                    .into_iter()
                    .map(Arc::unwrap_or_clone)
                    .collect(),
            );
            return Ok(Some((
                partition.key,
                partition.deletion,
                partition.static_row,
            )));
        }
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let result = reader.read_partition_header_only()?;
        self.pos = reader.position();
        Ok(result)
    }

    /// One-row-at-a-time companion to [`Self::stream_clustered_rows`].
    /// After [`Self::next_partition_header_only`] has parked the iter
    /// at the first clustered row, repeatedly call this to pull
    /// rows in storage order. Returns `Ok(None)` at
    /// end-of-partition; the iterator is then ready for another
    /// `next_partition_header_only`.
    ///
    /// Used by `TableStore::walk_token_range_for_digest`'s
    /// multi-source path: each source's iter is advanced one
    /// row at a time so the cross-source k-way merge by
    /// clustering key controls the pull rate, holding at most
    /// one row per source in flight at any moment.
    pub fn next_clustered_row(&mut self) -> Result<Option<crate::types::Row>> {
        if let Some(buffered) = self.pop_resorted() {
            return Ok(buffered);
        }
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let result = reader.read_next_clustered_row()?;
        self.pos = reader.position();
        Ok(result)
    }

    /// Decode into a worker's reusable row storage instead of allocating a new row.
    pub fn next_clustered_row_into(&mut self, row: &mut crate::types::Row) -> Result<bool> {
        if let Some(buffered) = self.pop_resorted() {
            return Ok(match buffered {
                Some(next) => {
                    *row = next;
                    true
                }
                None => false,
            });
        }
        let mut reader = DataReader::new(&self.source, &self.sst.stored, self.pos);
        let present = reader.read_next_clustered_row_into(row)?;
        self.pos = reader.position();
        Ok(present)
    }

    /// Projection-aware companion to [`Self::next_clustered_row`].
    /// Decodes only the cells whose ordinals are in `wanted`,
    /// byte-skipping the rest (matching [`Self::next_partition_projected`]).
    /// Must be preceded by [`Self::next_partition_header_only`].
    pub fn next_clustered_row_projected(
        &mut self,
        wanted: &[u16],
    ) -> Result<Option<crate::types::Row>> {
        if let Some(buffered) = self.pop_resorted() {
            return Ok(buffered.map(|mut row| {
                row.elide_values_outside(wanted);
                row
            }));
        }
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let result = reader.read_next_clustered_row_projected(wanted)?;
        self.pos = reader.position();
        Ok(result)
    }

    /// Phase 2 of the row-streamed partition read: walk clustered
    /// rows until end-of-partition, invoking `on_row` once per row
    /// in storage order. Each row is decoded into a fresh `Row`,
    /// handed to the callback by reference, and dropped before
    /// the next is read.
    ///
    /// Must be preceded by [`Self::next_partition_header_only`] — calling
    /// it without phase 1 mis-aligns the data pointer.
    pub fn stream_clustered_rows<F>(&mut self, mut on_row: F) -> Result<()>
    where
        F: FnMut(&crate::types::Row) -> Result<()>,
    {
        if self.resorted.is_some() {
            while let Some(Some(row)) = self.pop_resorted() {
                on_row(&row)?;
            }
            return Ok(());
        }
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        reader.stream_clustered_rows(on_row)?;
        self.pos = reader.position();
        Ok(())
    }

    /// Yield the next partition's header (key, deletion, static
    /// row) and call `on_row` once per clustered row in storage
    /// order. Each row is decoded into a freshly-allocated `Row`,
    /// handed to the callback by reference, and dropped before the
    /// next row is read.
    ///
    /// Peak working set during the call is **one row** — used by
    /// anti-entropy repair to hash a multi-MB partition into a
    /// `PartitionDigestStream` without ever materialising a full
    /// `Partition` struct (which the bigger
    /// `next_partition`/`read_partition` paths do).
    pub fn next_partition_streaming<F>(
        &mut self,
        on_row: F,
    ) -> Result<
        Option<(
            ferrosa_common::DecoratedKey,
            crate::types::DeletionTime,
            Option<crate::types::Row>,
        )>,
    >
    where
        F: FnMut(&crate::types::Row) -> Result<()>,
    {
        if self.resorts() {
            let Some(header) = self.next_partition_header_only()? else {
                return Ok(None);
            };
            self.stream_clustered_rows(on_row)?;
            return Ok(Some(header));
        }
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let result = reader.read_partition_streaming(on_row)?;
        self.pos = reader.position();
        Ok(result)
    }

    pub fn next_partition(&mut self) -> Result<Option<crate::types::Partition>> {
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let mut result = reader.read_partition()?;
        self.pos = reader.position();
        if let (true, Some(partition)) = (self.resorts(), result.as_mut()) {
            self.sst.resort_rows(&mut partition.rows);
        }
        Ok(result)
    }

    /// Yield `(partition_key, row_count)` for the next partition without
    /// decoding any cell payloads. Cells are byte-skipped via
    /// `DataReader::read_partition_count`. Used by the COUNT(*) fast
    /// path so a full-table count never pays the per-cell decode cost.
    /// Returns `Ok(None)` at EOF.
    pub fn next_partition_count(
        &mut self,
    ) -> Result<Option<(ferrosa_common::key::DecoratedKey, u64)>> {
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let result = reader.read_partition_count()?;
        self.pos = reader.position();
        Ok(result)
    }

    /// Yield the next partition decoding only the cells whose
    /// ordinals are in `wanted`. Cells outside the projection keep their
    /// liveness metadata and have their value bytes skipped
    /// (`DataReader::read_cell_elided`, t_f78d3899) — saves one
    /// syscall, one heap alloc, and the value-byte memcpy per
    /// skipped cell. Used by the CQL projection fast path so a
    /// `SELECT a, b FROM t` on a wide table (especially with
    /// embedding columns) doesn't pay the read+decode cost for
    /// columns the caller doesn't want.
    ///
    /// An empty `wanted` slice yields rows with empty `cells` —
    /// useful when only clustering keys / metadata are needed
    /// (similar to `next_partition_metadata` but going through
    /// the per-cell skip path).
    pub fn next_partition_projected(
        &mut self,
        wanted: &[u16],
    ) -> Result<Option<crate::types::Partition>> {
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let mut result = reader.read_partition_projected(wanted)?;
        self.pos = reader.position();
        if let (true, Some(partition)) = (self.resorts(), result.as_mut()) {
            self.sst.resort_rows(&mut partition.rows);
        }
        Ok(result)
    }

    /// Whether this file's rows are stored out of the table's clustering
    /// order (a clustering-order version 1 file). The row-at-a-time methods
    /// yield rows in STORED order; callers that merge rows by clustering must
    /// read such a file a whole partition at a time ([`Self::next_partition`]
    /// re-sorts).
    pub fn rows_need_resort(&self) -> bool {
        self.sst.rows_need_resort()
    }

    /// Advance past the partition currently at `self.pos` WITHOUT
    /// decoding it. Returns `Ok(())` when there is a next partition
    /// (pos is moved to its start), `Ok(())` AT EOF too (pos is
    /// moved to file_len so subsequent peek/next yield None).
    ///
    /// Uses the SSTable's cached `partition_offsets` for O(log N)
    /// lookup of the next partition's start offset. The cache is
    /// built lazily on first call (one-time O(file) walk via
    /// `next_partition_count`).
    ///
    /// Used by the merger's duplicate-key dedup path: when we've
    /// already popped the partition for key K from one source, the
    /// OTHER sources holding key K need to advance past it but their
    /// decoded body is discarded — `skip_to_next_partition` does the
    /// advance without paying that wasted decode cost.
    /// Position the iterator at the first partition whose token is
    /// `>= target`. If no such partition exists the iterator is
    /// parked at EOF (subsequent `peek/next` yield `None`).
    ///
    /// Uses the SSTable's cached `partition_token_offsets` for an
    /// O(log N) lookup. On the first call per SSTable the cache is
    /// populated by a single token-only walk (no row-body decode);
    /// every subsequent `seek_to_token` is O(log N).
    ///
    /// This is the anti-entropy repair hot-path primitive: each of
    /// repair's `num_tokens × peers` sessions asks for partitions in
    /// a tiny token sub-range out of a multi-GB SSTable. Without a
    /// seek the streaming iterator pays O(table_size) per session;
    /// with one, it pays O(matches_in_range).
    ///
    /// If the cache is empty (build failed), this is a no-op and the
    /// iterator stays at its current position — callers fall back to
    /// the existing linear `next_partition + token-filter` shape.
    pub fn seek_to_token(&mut self, target: i64) -> Result<()> {
        let summary = self.sst.partition_token_offsets();
        self.seek_to_token_within(&summary, target)
    }

    /// Position the iterator at the first partition whose `token >= target`,
    /// driven by a BOUNDED downsampled `summary` (see
    /// [`SSTableReader::build_token_summary`]). Binary-search the summary for
    /// the floor sample (`token < target`), jump there, then forward-scan —
    /// bounded by the sample stride — to the exact landing.
    ///
    /// The scan advances with `next_partition_metadata` (index-free) so it
    /// never materializes the full `partition_offsets` index. For a stride-1
    /// summary (small tables) this lands on exactly the same partition as the
    /// old full-index seek, one metadata decode later.
    ///
    /// Empty summary (cache build failed) → no-op; callers fall back to a
    /// linear `next_partition + token-filter` scan, as before.
    pub(crate) fn seek_to_token_within(
        &mut self,
        summary: &[(i64, u64)],
        target: i64,
    ) -> Result<()> {
        if summary.is_empty() {
            return Ok(());
        }
        // Floor sample: last sample with `token < target`, or sample 0 when
        // target precedes everything. The exact partition is at/after it,
        // within one stride. `build_token_summary` guarantees sample 0 is the
        // first partition, so the anchor is always a valid scan start.
        let idx = summary.partition_point(|(t, _)| *t < target);
        let anchor = if idx == 0 { 0 } else { idx - 1 };
        self.pos = summary[anchor].1;
        loop {
            match self.peek_partition_key()? {
                Some(dk) if dk.token.0 < target => {
                    if self.next_partition_metadata()?.is_none() {
                        break; // EOF before any token >= target
                    }
                }
                _ => break, // token >= target, or EOF
            }
        }
        Ok(())
    }

    pub fn skip_to_next_partition(&mut self) -> Result<()> {
        if self.resorted.take().is_some() {
            // A buffered (re-sorted) partition already left `pos` at the
            // next partition's start.
            return Ok(());
        }
        let offsets = self.sst.partition_offsets();
        if offsets.is_empty() {
            // Cache build failed; fall back to body-decode advance.
            // (We can't return error here without changing the API;
            // caller should use next_partition* as a fallback.)
            let _ = self.next_partition_metadata()?;
            return Ok(());
        }
        // Find the first offset strictly greater than self.pos.
        let next_idx = match offsets.binary_search(&self.pos) {
            Ok(i) => i + 1, // self.pos sits AT a partition start; advance to next
            Err(i) => i,    // self.pos is inside a partition; i is the next start
        };
        self.pos = match offsets.get(next_idx) {
            Some(&p) => p,
            None if self
                .sst
                .partition_offsets_incomplete
                .load(Ordering::Acquire) =>
            {
                // The offsets end where their walk failed, not at the last
                // partition. Decode forward so that failure is returned here
                // or by the next read, and no partition is dropped.
                self.next_partition_metadata()?;
                return Ok(());
            }
            None => self.sst.data_len, // past last partition → EOF
        };
        Ok(())
    }

    /// Peek the next partition's key WITHOUT advancing iteration
    /// state. The following `next_partition*` call yields the same
    /// partition (decoded), at the same `self.pos`.
    ///
    /// Used by the range merger to populate its priming heap with
    /// `(key, source_id)` pairs cheaply: on cold cache the full
    /// per-source partition-body decode is the dominant cost of
    /// any range scan with `LIMIT N` (especially small N), so
    /// deferring body decode until the merger actually pops that
    /// source collapses the cold-cache wall from
    /// `O(num_sources × body_decode)` to
    /// `O(num_sources × header_read) + O(N × body_decode)`.
    ///
    /// Returns `Ok(None)` at EOF.
    pub fn peek_partition_key(&mut self) -> Result<Option<ferrosa_common::key::DecoratedKey>> {
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let result = reader.peek_partition_key()?;
        // peek does not advance pos
        self.pos = reader.position();
        Ok(result)
    }

    /// Yield the next partition with full row metadata (clustering
    /// keys, row-level deletion, liveness) but **no cell payloads**
    /// — `Partition.rows[*].cells` is always empty. Used by the
    /// COUNT(*) fast path where the storage layer needs row-level
    /// dedup via `merge::merge_partitions` but doesn't need cell
    /// data. Returns `Ok(None)` at EOF.
    pub fn next_partition_metadata(&mut self) -> Result<Option<crate::types::Partition>> {
        let header = &self.sst.stored;
        let mut reader = crate::data::DataReader::new(&self.source, header, self.pos);
        let result = reader.read_partition_metadata()?;
        self.pos = reader.position();
        Ok(result)
    }

    /// Bookmark within this pinned immutable source for an exceptional full read.
    pub fn partition_position(&self) -> u64 {
        self.pos
    }

    /// Schema of this pinned source for exceptional liveness reads.
    pub fn source_header(&self) -> &SerializationHeader {
        self.sst.header()
    }

    /// Read a bookmarked partition without advancing this iterator. This keeps
    /// a count's exceptional TTL/deletion reads on its original source view.
    pub fn read_partition_at(&self, position: u64) -> Result<Option<crate::types::Partition>> {
        DataReader::new(&self.source, &self.sst.stored, position).read_partition()
    }
}

#[cfg(test)]
mod tests {

    /// An absent checksum file is the designed pre-T-011 state; any other read
    /// failure must surface (and is warned about) instead of reading as absent.
    #[test]
    fn checksum_read_treats_only_absence_as_absent() {
        use std::io::{Error, ErrorKind};
        assert_eq!(
            classify_checksum_read(Err(Error::from(ErrorKind::NotFound))).unwrap(),
            None
        );
        assert_eq!(
            classify_checksum_read(Ok(vec![1, 2])).unwrap(),
            Some(vec![1, 2])
        );
        let err = classify_checksum_read(Err(Error::from(ErrorKind::PermissionDenied)))
            .expect_err("permission denied is not absence");
        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
    }
    use super::*;
    use crate::bloom::BloomFilter;
    use crate::statistics::{
        write_statistics, CompactionMetadata, SerializationHeader, Statistics, StatsMetadata,
        ValidationMetadata,
    };
    use crate::trie::builder::{TrieBuilder, TriePayload};
    use crate::{byte_comparable, varint};
    use ferrosa_common::PartitionKey;

    #[test]
    fn chunk_cache_settings_default_and_reject_non_positive_values() {
        assert_eq!(DEFAULT_CHUNK_CACHE_BUDGET_BYTES, 8_396_800);
        assert_eq!(resolve_cache_value(None, 128, usize::MAX), (128, false));
        assert_eq!(resolve_cache_value(Some(""), 128, usize::MAX), (128, false));
        assert_eq!(
            resolve_cache_value(Some("256"), 128, usize::MAX),
            (256, false)
        );
        assert_eq!(resolve_cache_value(Some("0"), 128, usize::MAX), (128, true));
        assert_eq!(
            resolve_cache_value(Some("-1"), 128, usize::MAX),
            (128, true)
        );
        assert_eq!(
            resolve_cache_value(Some("huge"), 128, usize::MAX),
            (128, true)
        );
        assert_eq!(
            resolve_cache_value(
                Some("1073741825"),
                DEFAULT_CHUNK_CACHE_BUDGET_BYTES,
                MAX_CHUNK_CACHE_BUDGET_BYTES
            ),
            (DEFAULT_CHUNK_CACHE_BUDGET_BYTES, true)
        );
    }

    #[test]
    fn verified_chunk_hit_does_not_wait_for_cache_writer() {
        let data = Arc::new(b"verified bytes".to_vec());
        let table = Arc::new(ChunkCrcTable {
            chunk_size: data.len() as u32,
            crcs: vec![crc32fast::hash(&data)],
        });
        let cache = Arc::new(ChunkCache::new(ChunkCacheConfig {
            max_entries: 2,
            max_bytes: 1024,
        }));
        let source = ChunkedUncompressedData::new(data.as_ref(), &table, &cache).unwrap();
        let mut initial = [0u8; 14];
        source.read_exact_at(&mut initial, 0).unwrap();
        assert_eq!(initial, *b"verified bytes");
        let writer = cache.slots[1].swap(None);
        let (tx, rx) = crossbeam_channel::bounded(1);
        let job = {
            let cache = cache.clone();
            std::thread::spawn(move || {
                let source = ChunkedUncompressedData::new(data.as_ref(), &table, &cache).unwrap();
                let mut actual = [0u8; 14];
                source.read_exact_at(&mut actual, 0).unwrap();
                tx.send(actual).unwrap();
            })
        };
        let actual = rx.recv_timeout(std::time::Duration::from_secs(1));
        cache.slots[1].store(writer);
        job.join().unwrap();
        assert_eq!(
            actual.expect("verified chunk hit waited for cache writer"),
            *b"verified bytes"
        );
    }

    #[test]
    fn default_chunk_cache_budget_retains_128_common_64k_chunks() {
        let cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: DEFAULT_DECOMPRESSED_CHUNK_CACHE_ENTRIES,
            max_bytes: DEFAULT_CHUNK_CACHE_BUDGET_BYTES,
        });
        for key in 0..DEFAULT_DECOMPRESSED_CHUNK_CACHE_ENTRIES {
            cache.insert(key, Arc::new(vec![0; 64 * 1024]));
        }
        assert_eq!(cache.entry_count(), 128);
        assert_eq!(
            cache.resident_bytes.load(Ordering::Acquire),
            DEFAULT_CHUNK_CACHE_BUDGET_BYTES
        );
    }

    #[test]
    fn chunk_cache_evicts_to_obey_entry_and_byte_budgets() {
        let cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: 8,
            max_bytes: 200,
        });
        cache.insert(1, Arc::new(vec![1; 80]));
        cache.insert(2, Arc::new(vec![2; 80]));
        assert_eq!(cache.entry_count(), 1);
        assert!(cache.get(&1).is_none());
        assert!(cache.get(&2).is_some());
        assert!(cache.resident_bytes.load(Ordering::Acquire) <= cache.max_bytes);

        let cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: 2,
            max_bytes: 10_000,
        });
        cache.insert(1, Arc::new(vec![1; 1]));
        cache.insert(2, Arc::new(vec![2; 1]));
        cache.insert(3, Arc::new(vec![3; 1]));
        assert_eq!(cache.entry_count(), 2);
        assert!(cache.get(&1).is_none());
        assert!(cache.get(&2).is_some());
        assert!(cache.get(&3).is_some());
    }

    #[test]
    fn chunk_cache_skips_single_chunks_larger_than_its_budget() {
        let cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: 4,
            max_bytes: 100,
        });
        let chunk = Arc::new(vec![0; 100]);
        assert!(Arc::ptr_eq(&cache.insert(1, Arc::clone(&chunk)), &chunk));
        assert_eq!(cache.entry_count(), 0);
        assert_eq!(cache.resident_bytes.load(Ordering::Acquire), 0);
    }

    #[test]
    fn chunk_cache_preallocation_is_bounded_by_the_byte_budget() {
        let cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: usize::MAX,
            max_bytes: 200,
        });
        assert_eq!(cache.slots.len(), 200 / CHUNK_CACHE_ENTRY_OVERHEAD_BYTES);
        let disabled = ChunkCache::new(ChunkCacheConfig {
            max_entries: 0,
            max_bytes: 1024,
        });
        assert!(disabled.get(&0).is_none());
        let bytes = Arc::new(vec![1]);
        assert!(Arc::ptr_eq(&disabled.insert(0, Arc::clone(&bytes)), &bytes));
    }

    #[test]
    fn chunk_cache_moves_shared_bytes_and_preserves_evicted_readers() {
        let cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: 1,
            max_bytes: 1024,
        });
        let first = Arc::new(vec![1; 80]);
        cache.insert(1, Arc::clone(&first));
        let held = cache.get(&1).unwrap();
        let replacement = Arc::new(vec![2; 80]);
        cache.insert(2, Arc::clone(&replacement));
        assert!(Arc::ptr_eq(&held, &first));
        assert_eq!(held.as_slice(), &[1; 80]);
        assert!(cache.get(&1).is_none());
        assert!(Arc::ptr_eq(&cache.get(&2).unwrap(), &replacement));
    }

    #[test]
    fn chunk_cache_never_mutates_a_header_borrowed_by_a_reader() {
        let cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: 1,
            max_bytes: 1024,
        });
        cache.insert(1, Arc::new(vec![1; 80]));
        let held = cache.slots[0].load_full().unwrap();
        cache.insert(2, Arc::new(vec![2; 80]));
        assert_eq!(held.key, 1);
        assert_eq!(held.bytes.as_ref().unwrap().as_slice(), &[1; 80]);
        assert!(
            cache.get(&2).is_none(),
            "contended admission must bypass, not allocate"
        );
        drop(held);
        cache.insert(2, Arc::new(vec![2; 80]));
        assert!(cache.get(&2).is_some());
    }

    #[test]
    fn chunk_cache_concurrent_admission_keeps_keys_bytes_and_budget_consistent() {
        let cache = Arc::new(ChunkCache::new(ChunkCacheConfig {
            max_entries: 16,
            max_bytes: 1024,
        }));
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let cache = Arc::clone(&cache);
                scope.spawn(move || {
                    for step in 0..2000 {
                        let key = (worker * 17 + step) % 64;
                        cache.insert(key, Arc::new(vec![key as u8; 64]));
                        if let Some(bytes) = cache.get(&key) {
                            assert_eq!(bytes.as_slice(), &[key as u8; 64]);
                        }
                        assert!(cache.resident_bytes.load(Ordering::Acquire) <= 1024);
                    }
                });
            }
        });
        let sum: usize = cache
            .slots
            .iter()
            .map(|slot| {
                slot.load()
                    .as_ref()
                    .and_then(|entry| entry.bytes.as_ref())
                    .map_or(0, |bytes| chunk_cache_charge(bytes.len()))
            })
            .sum();
        assert_eq!(sum, cache.resident_bytes.load(Ordering::Acquire));
        assert!(cache.entry_count() <= 16);
    }

    #[test]
    fn publication_handoff_defers_writer_readback_without_dropping_count_gate() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = crate::writer::SSTableWriter::new_file_backed(
            crate::writer::WriteOptions::default(),
            test_header(),
            dir.path().join("Data.db"),
        )
        .unwrap();
        writer
            .add_partition(&Partition {
                key: DecoratedKey::new(PartitionKey::from(b"handoff".as_slice())),
                deletion: crate::types::DeletionTime::LIVE,
                static_row: None,
                rows: Vec::new(),
            })
            .unwrap();
        crate::writer::OUTPUT_READBACKS.with(|calls| calls.set(0));
        let output = writer.finish_for_publication(dir.path()).unwrap();
        assert_eq!(output.required_partition_count(), Some(1));
        assert_eq!(
            crate::writer::OUTPUT_READBACKS.with(|calls| calls.get()),
            0,
            "publication must own the only independent file verification pass"
        );
    }

    /// A writer asked to write through ([`crate::OutputCache::WriteThrough`])
    /// admits every data chunk as it writes it, compressed or `CRC.db`-checked,
    /// and the reader that adopts them reads the partition back from memory:
    /// the bytes are the written bytes, and no chunk is read from `Data.db`.
    fn write_through_admits_every_chunk(compression: Option<crate::Compression>) {
        use crate::writer::{OutputCache, SSTableWriter, WriteOptions};
        let dir = tempfile::tempdir().unwrap();
        let options = WriteOptions {
            compression,
            chunk_size: 4096,
            verify_output: false,
            bloom_fp_chance: 0.01,
            format: Default::default(),
            output_cache: OutputCache::WriteThrough,
        };
        let mut writer =
            SSTableWriter::new_file_backed(options, test_header(), dir.path().join("Data.db"))
                .unwrap();
        let key = DecoratedKey::new(PartitionKey::from(b"hot".as_slice()));
        let value = |i: usize| -> Vec<u8> { (0..600).map(|b| (b * 7 + i) as u8).collect() };
        let rows: Vec<_> = (0..100)
            .map(|i| {
                Arc::new(crate::types::Row {
                    clustering: (i as i32).to_be_bytes().to_vec(),
                    cells: vec![(0, ferrosa_common::CellValue::live(value(i), 1_000_000))],
                    deletion: crate::types::DeletionTime::LIVE,
                    primary_key_liveness: crate::types::LivenessInfo::with_timestamp(1_000_000),
                })
            })
            .collect();
        writer
            .add_partition(&Partition {
                key: key.clone(),
                deletion: crate::types::DeletionTime::LIVE,
                static_row: None,
                rows,
            })
            .unwrap();
        let mut files = writer.finish_to_directory(dir.path()).unwrap();
        let written = files.take_written_chunks().expect("write-through is on");
        let output = files.read_to_memory().unwrap();
        let crc = output.crc.clone();
        let mut reader = SSTableReader::open(components_from(output)).unwrap();
        if let Some(crc) = crc {
            reader.load_crc_table(&crc).unwrap();
        }
        reader.adopt_written_chunks(written);

        let (resident, total) = reader.resident_data_chunks();
        assert!(total > 1, "the fixture spans several chunks, has {total}");
        assert_eq!(resident, total, "every chunk is written through");
        let partition = reader.get_partition(&key).unwrap().expect("partition");
        assert_eq!(partition.rows.len(), 100);
        for (i, row) in partition.rows.iter().enumerate() {
            assert_eq!(
                row.cells[0].1.value.as_deref(),
                Some(value(i).as_slice()),
                "row {i}"
            );
        }
        assert_eq!(
            reader.data_chunks_loaded_from_file(),
            0,
            "the read was served from the written-through chunks"
        );
    }

    #[test]
    fn write_through_admits_every_compressed_chunk() {
        write_through_admits_every_chunk(Some(crate::Compression::Lz4));
    }

    #[test]
    fn write_through_admits_every_crc_checked_chunk() {
        write_through_admits_every_chunk(None);
    }

    fn verification_fixture(
        compression: Option<crate::Compression>,
        chunk_size: usize,
    ) -> SSTableReader<CountingReadAt> {
        verification_fixture_rows(compression, chunk_size, 100)
    }
    fn verification_fixture_rows(
        compression: Option<crate::Compression>,
        chunk_size: usize,
        row_count: usize,
    ) -> SSTableReader<CountingReadAt> {
        use crate::writer::{SSTableWriter, WriteOptions};
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression,
                chunk_size,
                verify_output: false,
                bloom_fp_chance: 0.01,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            test_header(),
        );
        let key = DecoratedKey::new(PartitionKey::from(b"verify".as_slice()));
        let rows = (0..row_count)
            .map(|i| {
                Arc::new(crate::types::Row {
                    clustering: (i as i32).to_be_bytes().to_vec(),
                    cells: vec![(
                        0,
                        ferrosa_common::CellValue::live(vec![b'x'; 600], 1_000_000),
                    )],
                    deletion: crate::types::DeletionTime::LIVE,
                    primary_key_liveness: crate::types::LivenessInfo::with_timestamp(1_000_000),
                })
            })
            .collect();
        writer
            .add_partition(&Partition {
                key,
                deletion: crate::types::DeletionTime::LIVE,
                static_row: None,
                rows,
            })
            .unwrap();
        let output = writer.finish().unwrap();
        let digest = output.digest.clone();
        let crc = output.crc.clone();
        let mut reader = SSTableReader::open(components_from(output)).unwrap();
        reader.load_digest(&digest).unwrap();
        if let Some(crc) = crc {
            reader.load_crc_table(&crc).unwrap();
        }
        reader
    }

    #[test]
    fn file_backed_verification_io_before_after_report() {
        use std::cell::{Cell, RefCell};
        use std::rc::Rc;
        #[derive(Default)]
        struct Counters {
            reads: Cell<u64>,
            metadata: Cell<u64>,
            ranges: RefCell<Vec<std::ops::Range<u64>>>,
        }
        struct FileProbe {
            file: crate::io::FileReadAt,
            counters: Rc<Counters>,
            data: bool,
        }
        impl ReadAt for FileProbe {
            fn len(&self) -> Result<u64> {
                self.counters.metadata.set(self.counters.metadata.get() + 1);
                self.file.len()
            }
            fn read_at(&self, out: &mut [u8], offset: u64) -> Result<usize> {
                let n = self.file.read_at(out, offset)?;
                if self.data && n > 0 {
                    self.counters
                        .reads
                        .set(self.counters.reads.get() + n as u64);
                    self.counters
                        .ranges
                        .borrow_mut()
                        .push(offset..offset + n as u64);
                }
                Ok(n)
            }
        }
        let fixture = verification_fixture_rows(None, 65536, 1000);
        let dir = tempfile::tempdir().unwrap();
        let counters = Rc::new(Counters::default());
        let open = |name: &str, bytes: &[u8], data| {
            let path = dir.path().join(name);
            std::fs::write(&path, bytes).unwrap();
            FileProbe {
                file: crate::io::FileReadAt::open(path).unwrap(),
                counters: counters.clone(),
                data,
            }
        };
        let data_pointer = fixture.data.data.as_ptr();
        // Move the parsed generation into real file readers, retaining its header,
        // format version and checksum metadata without cloning row payloads.
        let reader = fixture
            .map_readers(|component| {
                let data = component.data.as_ptr() == data_pointer;
                let name = if data {
                    "1-Data.db"
                } else if component.data.is_empty() {
                    "1-Rows.db"
                } else {
                    "1-Partitions.db"
                };
                Ok(open(name, &component.data, data))
            })
            .unwrap();
        counters.reads.set(0);
        reader.verify_digest().unwrap();
        let mut legacy = reader.scan_iter().unwrap();
        while legacy.next_partition_count().unwrap().is_some() {}
        let legacy_bytes = counters.reads.get();
        counters.reads.set(0);
        counters.ranges.borrow_mut().clear();
        let proof = reader
            .verify_integrity(verification::VerificationMode::Framing, |_| Ok(()))
            .unwrap();
        assert_eq!((proof.partitions(), proof.rows()), (1, 1000));
        let fused_bytes = counters.reads.get();
        assert_eq!(legacy_bytes, 2 * reader.data_len);
        assert_eq!(fused_bytes, reader.data_len);
        let mut frontier = 0;
        for range in counters.ranges.borrow().iter() {
            assert_eq!(range.start, frontier);
            frontier = range.end;
        }
        assert_eq!(frontier, reader.data_len);
        let key = DecoratedKey::new(PartitionKey::from(b"verify".as_slice()));
        reader.get_partition_limited_rows(&key, 1).unwrap().unwrap();
        counters.reads.set(0);
        counters.metadata.set(0);
        for _ in 0..1000 {
            reader.get_partition_limited_rows(&key, 1).unwrap().unwrap();
        }
        assert_eq!(counters.reads.get(), 0);
        assert_eq!(counters.metadata.get(), 0);
        if let Some(path) = std::env::var_os("FERROSA_VERIFICATION_REPORT") {
            std::fs::write(path, format!("{{\"rows\":1000,\"value_bytes\":600,\"data_file_bytes\":{},\"legacy_verification_bytes\":{},\"fused_verification_bytes\":{},\"warm_reads\":1000,\"warm_backing_bytes\":0,\"warm_metadata_calls\":0}}\n", reader.data_len, legacy_bytes, fused_bytes)).unwrap();
        }
    }

    #[test]
    fn full_verification_preserves_static_rows_and_tombstone_count_semantics() {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;
        let mut header = test_header();
        header.min_local_deletion_time = 100;
        header.static_columns = vec![(
            b"s".to_vec(),
            "org.apache.cassandra.db.marshal.UTF8Type".into(),
        )];
        let mut partitions = vec![
            Partition {
                key: DecoratedKey::new(PartitionKey::from(b"static".as_slice())),
                deletion: DeletionTime::LIVE,
                static_row: Some(Row {
                    clustering: Vec::new(),
                    cells: vec![(0, CellValue::live(b"static-value".to_vec(), 1_000_001))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1_000_001),
                }),
                rows: vec![Arc::new(Row {
                    clustering: 1_i32.to_be_bytes().to_vec(),
                    cells: Vec::new(),
                    deletion: DeletionTime::new(1_000_002, 101),
                    primary_key_liveness: LivenessInfo::NONE,
                })],
            },
            Partition {
                key: DecoratedKey::new(PartitionKey::from(b"partition-delete".as_slice())),
                deletion: DeletionTime::new(1_000_003, 102),
                static_row: None,
                rows: Vec::new(),
            },
        ];
        partitions.sort_by(|a, b| a.key.cmp(&b.key));
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: None,
                verify_output: false,
                ..WriteOptions::default()
            },
            header,
        );
        for partition in &partitions {
            writer.add_partition(partition).unwrap();
        }
        let output = writer.finish().unwrap();
        let digest = output.digest.clone();
        let crc = output.crc.clone().unwrap();
        let mut reader = SSTableReader::open(components_from(output)).unwrap();
        reader.load_digest(&digest).unwrap();
        reader.load_crc_table(&crc).unwrap();
        let framing = reader
            .verify_integrity(verification::VerificationMode::Framing, |_| Ok(()))
            .unwrap();
        assert_eq!((framing.partitions(), framing.rows()), (2, 2));
        let full = reader
            .verify_integrity(verification::VerificationMode::DecodeRows, |_| Ok(()))
            .unwrap();
        assert_eq!((full.partitions(), full.rows()), (2, 1));
        let actual = reader
            .get_partition(
                &partitions
                    .iter()
                    .find(|p| p.static_row.is_some())
                    .unwrap()
                    .key,
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            actual.static_row.unwrap().cells[0]
                .1
                .value
                .as_deref()
                .unwrap(),
            b"static-value"
        );
        assert!(!actual.rows[0].deletion.is_live());
        let deleted = reader
            .get_partition(
                &partitions
                    .iter()
                    .find(|p| !p.deletion.is_live())
                    .unwrap()
                    .key,
            )
            .unwrap()
            .unwrap();
        assert_eq!(deleted.deletion, DeletionTime::new(1_000_003, 102));
    }

    #[test]
    fn independent_verifier_streams_all_codecs_and_cross_chunk_lookback() {
        use verification::VerificationMode;
        for compression in [
            None,
            Some(crate::Compression::Lz4),
            Some(crate::Compression::Zstd { level: 1 }),
        ] {
            for chunk_size in [1, 16, 65536] {
                for mode in [VerificationMode::Framing, VerificationMode::DecodeRows] {
                    let reader = verification_fixture(compression.clone(), chunk_size);
                    reader.data.bytes_read.store(0, Ordering::Relaxed);
                    let counts = reader.verify_integrity(mode, |_| Ok(())).unwrap();
                    assert_eq!((counts.partitions(), counts.rows()), (1, 100));
                    assert_eq!(reader.data.bytes_read(), reader.data_len);
                }
            }
        }
    }

    #[test]
    fn independent_verifier_detects_disk_corruption_behind_warm_cache() {
        for compression in [
            None,
            Some(crate::Compression::Lz4),
            Some(crate::Compression::Zstd { level: 1 }),
        ] {
            let mut reader = verification_fixture(compression, 64);
            let key = DecoratedKey::new(PartitionKey::from(b"verify".as_slice()));
            assert!(reader.get_partition(&key).unwrap().is_some());
            let middle = reader.data.data.len() / 2;
            reader.data.data[middle] ^= 1;
            let error = reader
                .verify_integrity(verification::VerificationMode::Framing, |_| Ok(()))
                .unwrap_err();
            assert!(
                matches!(error, verification::VerificationError::Digest(_)),
                "{error}"
            );
        }
    }

    #[test]
    fn independent_verifier_keeps_chunk_crc_check_when_digest_matches() {
        let mut reader = verification_fixture(Some(crate::Compression::Lz4), 64);
        reader.data.data[10] ^= 1;
        reader.digest = Some(crate::checksum::digest_bytes(&reader.data.data));
        let error = reader
            .verify_integrity(verification::VerificationMode::Framing, |_| Ok(()))
            .unwrap_err();
        assert!(
            matches!(error, verification::VerificationError::Readback(_)),
            "{error}"
        );
    }

    #[test]
    fn independent_verifier_cancellation_does_not_hide_bad_digest() {
        let mut reader = verification_fixture(None, 64);
        reader.digest = Some(0);
        let error = reader
            .verify_integrity(verification::VerificationMode::DecodeRows, |_| {
                Err(ferrosa_common::Error::InvalidData("cancelled".into()))
            })
            .unwrap_err();
        assert!(matches!(error, verification::VerificationError::Digest(_)));
        reader.digest = Some(crate::checksum::digest_bytes(&reader.data.data));
        let error = reader
            .verify_integrity(verification::VerificationMode::DecodeRows, |_| {
                Err(ferrosa_common::Error::InvalidData("cancelled".into()))
            })
            .unwrap_err();
        assert!(matches!(
            error,
            verification::VerificationError::Readback(_)
        ));
    }

    #[test]
    fn integrity_verification_reads_each_data_byte_once() {
        let (output, _) = build_multi_partition_output(10, 100);
        let digest = output.digest.clone();
        let crc = output.crc.clone().unwrap();
        let len = output.data.len() as u64;
        let mut reader = SSTableReader::open(components_from(output)).unwrap();
        reader.load_digest(&digest).unwrap();
        reader.load_crc_table(&crc).unwrap();
        reader.data.bytes_read.store(0, Ordering::Relaxed);
        let counts = reader
            .verify_integrity(verification::VerificationMode::Framing, |_| Ok(()))
            .unwrap();
        assert_eq!(counts.partitions(), 10);
        assert_eq!(
            reader.data.bytes_read(),
            len,
            "verification must not reread Data.db"
        );
    }

    #[test]
    fn warm_sstable_cache_reads_do_not_rediscover_data_extent() {
        use std::cell::Cell;
        struct Counted {
            bytes: Vec<u8>,
            calls: std::rc::Rc<Cell<usize>>,
        }
        impl ReadAt for Counted {
            fn read_at(&self, out: &mut [u8], offset: u64) -> Result<usize> {
                self.bytes.read_at(out, offset)
            }
            fn len(&self) -> Result<u64> {
                self.calls.set(self.calls.get() + 1);
                Ok(self.bytes.len() as u64)
            }
        }
        let key = DecoratedKey::new(ferrosa_common::PartitionKey::new(b"warm".to_vec()));
        let bytes = build_data_blob(b"warm");
        let calls = std::rc::Rc::new(Cell::new(0));
        let wrap = |bytes| Counted {
            bytes,
            calls: calls.clone(),
        };
        let filter = build_bloom_filter(&[&key]);
        let mut sst = SSTableReader::open(SSTableComponents {
            data: wrap(bytes.clone()),
            partitions: wrap(build_partition_index(&[(&key, 0)])),
            rows: wrap(Vec::new()),
            filter,
            statistics: build_statistics(test_header()),
            compression_info: None,
        })
        .unwrap();
        let mut crc = crate::checksum::ChunkCrc::new(4096);
        crc.update(&bytes);
        sst.load_crc_table(&crc.into_bytes()).unwrap();
        assert!(sst.get_partition(&key).unwrap().is_some());
        assert!(
            calls.get() > 0,
            "the metadata counter must observe cold discovery"
        );
        calls.set(0);
        for _ in 0..1000 {
            assert!(sst.get_partition(&key).unwrap().is_some());
        }
        assert_eq!(
            calls.get(),
            0,
            "immutable extent must be established once at open"
        );
    }

    // -----------------------------------------------------------------------
    // Test helpers
    // -----------------------------------------------------------------------

    /// Write an unsigned varint to a buffer.
    fn push_unsigned_vint(out: &mut Vec<u8>, value: u64) {
        let mut buf = [0u8; 9];
        let n = varint::write_unsigned_vint(&mut buf, value);
        out.extend_from_slice(&buf[..n]);
    }

    /// Build a test SerializationHeader with one regular column.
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

    /// Build a full Statistics.db blob from the given header.
    fn build_statistics(header: SerializationHeader) -> Vec<u8> {
        let stats = Statistics {
            validation: ValidationMetadata {
                partitioner_class: "org.apache.cassandra.dht.Murmur3Partitioner".into(),
                bloom_fp_chance: 0.01,
            },
            compaction: CompactionMetadata { data: vec![0x00] },
            stats: StatsMetadata { data: vec![0x00] },
            header,
            write_time_bounds: None,
        };
        write_statistics(&stats)
    }

    /// Row flags constants (mirrored from data.rs for test use).
    const HAS_TIMESTAMP: u8 = 0x04;
    const HAS_ALL_COLUMNS: u8 = 0x20;
    const CELL_USE_ROW_TIMESTAMP: u8 = 0x08;
    const END_OF_PARTITION: u8 = 0x01;
    const DELETION_IS_LIVE: u8 = 0x80;

    /// Build a Data.db blob for a single partition.
    ///
    /// Key is the raw partition key bytes. Produces one row with clustering
    /// key `[0,0,0,1]`, timestamp delta 42, and cell value `b"hello-0"`.
    fn build_data_blob(key: &[u8]) -> Vec<u8> {
        build_data_blob_with_rows(key, 1)
    }

    fn build_data_blob_with_rows(key: &[u8], rows: usize) -> Vec<u8> {
        let mut data = Vec::new();

        // Partition header: u16 BE key len + key bytes
        data.extend_from_slice(&(key.len() as u16).to_be_bytes());
        data.extend_from_slice(key);

        // Live deletion time (Cassandra 5.x: single byte 0x80)
        data.push(DELETION_IS_LIVE);

        for row_idx in 0..rows {
            // Row flags: HAS_TIMESTAMP | HAS_ALL_COLUMNS
            data.push(HAS_TIMESTAMP | HAS_ALL_COLUMNS);

            // Clustering key (ClusteringPrefix format, Int32Type = fixed-length)
            let clustering = (row_idx as i32 + 1).to_be_bytes();
            push_unsigned_vint(&mut data, 0); // clustering header: all non-null, non-empty
            data.extend_from_slice(&clustering);

            let value = format!("hello-{row_idx}");
            let mut row_body = Vec::new();
            push_unsigned_vint(&mut row_body, 42 + row_idx as u64);
            row_body.push(CELL_USE_ROW_TIMESTAMP);
            push_unsigned_vint(&mut row_body, value.len() as u64);
            row_body.extend_from_slice(value.as_bytes());

            // Row body size + prev unfiltered size + body
            push_unsigned_vint(&mut data, row_body.len() as u64);
            push_unsigned_vint(&mut data, 0);
            data.extend_from_slice(&row_body);
        }

        // End of partition
        data.push(END_OF_PARTITION);

        data
    }

    fn build_legacy_header_only_partition(key: &[u8]) -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(&(key.len() as u16).to_be_bytes());
        data.extend_from_slice(key);
        data.push(DELETION_IS_LIVE);
        data
    }

    /// Build a Partitions.db file from entries.
    ///
    /// Each entry is `(DecoratedKey, data_position)`. The position is encoded
    /// as a negative idxpos (DataDirect) via bitwise NOT.
    fn build_partition_index(entries: &[(&DecoratedKey, u64)]) -> Vec<u8> {
        let mut encoded_entries: Vec<(Vec<u8>, u8, i64)> = entries
            .iter()
            .map(|(dk, pos)| {
                let encoded = byte_comparable::encode(dk);
                let (_h1, h2) = dk.filter_hash();
                let hash = (h2 & 0xFF) as u8;
                // Negative idxpos -> DataDirect (bitwise NOT of position)
                let idxpos = !(*pos as i64);
                (encoded, hash, idxpos)
            })
            .collect();
        encoded_entries.sort_by(|a, b| a.0.cmp(&b.0));

        let mut builder = TrieBuilder::new();
        for (encoded, hash, idxpos) in &encoded_entries {
            builder
                .add(
                    encoded,
                    TriePayload {
                        hash: Some(*hash),
                        position: *idxpos,
                    },
                )
                .unwrap();
        }
        let (trie_data, root_pos) = builder.finish().unwrap();

        // Assemble: trie data + key bounds + footer
        let mut buf = Vec::new();
        buf.extend_from_slice(&trie_data);

        // Key bounds
        let key_bounds_offset = buf.len() as i64;
        // Use first and last partition keys as bounds
        let smallest = entries.first().map(|(dk, _)| dk.key.as_bytes()).unwrap();
        let largest = entries.last().map(|(dk, _)| dk.key.as_bytes()).unwrap();
        buf.extend_from_slice(&(smallest.len() as u16).to_be_bytes());
        buf.extend_from_slice(smallest);
        buf.extend_from_slice(&(largest.len() as u16).to_be_bytes());
        buf.extend_from_slice(largest);

        // Footer: key_bounds_offset, key_count, root_pos
        buf.extend_from_slice(&key_bounds_offset.to_be_bytes());
        buf.extend_from_slice(&(entries.len() as i64).to_be_bytes());
        buf.extend_from_slice(&(root_pos as i64).to_be_bytes());

        buf
    }

    /// Build a BloomFilter containing the given keys.
    fn build_bloom_filter(keys: &[&DecoratedKey]) -> Vec<u8> {
        let mut bf = BloomFilter::new(keys.len().max(10), 0.01);
        for dk in keys {
            let (h1, h2) = dk.filter_hash();
            bf.add(h1, h2);
        }
        bf.write()
    }

    // -----------------------------------------------------------------------
    // Tests
    // -----------------------------------------------------------------------

    #[test]
    fn open_and_read_single_partition() {
        let header = test_header();

        let dk = DecoratedKey::new(PartitionKey::from(b"pk1".as_slice()));

        // Build Data.db
        let data_bytes = build_data_blob(b"pk1");

        // Build Partitions.db pointing to position 0 in Data.db
        let partitions_bytes = build_partition_index(&[(&dk, 0)]);

        // Build Filter.db
        let filter_bytes = build_bloom_filter(&[&dk]);

        // Build Statistics.db
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };

        let reader = SSTableReader::open(components).unwrap();

        // Verify key count
        assert_eq!(reader.key_count(), 1);

        // Read the partition
        let partition = reader
            .get_partition(&dk)
            .unwrap()
            .expect("expected partition");

        assert_eq!(partition.key.key.as_bytes(), b"pk1");
        assert!(partition.deletion.is_live());
        assert_eq!(partition.rows.len(), 1);

        let row = &partition.rows[0];
        assert_eq!(row.clustering, vec![0x00, 0x00, 0x00, 0x01]);
        assert_eq!(row.primary_key_liveness.timestamp, 1_000_042);
        assert_eq!(row.cells.len(), 1);
        assert_eq!(row.cells[0].1.value.as_deref(), Some(b"hello-0".as_slice()));
    }

    #[test]
    fn validate_data_extent_passes_for_healthy_sstable() {
        let header = test_header();
        let dk1 = DecoratedKey::new(PartitionKey::from(b"k1".as_slice()));
        let dk2 = DecoratedKey::new(PartitionKey::from(b"k2".as_slice()));

        let mut data_bytes = Vec::new();
        let pos1 = data_bytes.len() as u64;
        data_bytes.extend_from_slice(&build_data_blob_with_rows(b"k1", 3));
        let pos2 = data_bytes.len() as u64;
        data_bytes.extend_from_slice(&build_data_blob_with_rows(b"k2", 2));

        let partitions_bytes = build_partition_index(&[(&dk1, pos1), (&dk2, pos2)]);
        let filter_bytes = build_bloom_filter(&[&dk1, &dk2]);
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();
        assert_eq!(reader.key_count(), 2);
        assert_eq!(
            reader.walkable_partition_count(),
            2,
            "all partitions must be reachable in a healthy Data.db"
        );
        reader
            .validate_data_extent()
            .expect("healthy SSTable must pass extent check");
    }

    #[test]
    fn validate_data_extent_rejects_truncated_data_db() {
        let header = test_header();
        let dk1 = DecoratedKey::new(PartitionKey::from(b"k1".as_slice()));
        let dk2 = DecoratedKey::new(PartitionKey::from(b"k2".as_slice()));

        let mut data_bytes = Vec::new();
        let pos1 = data_bytes.len() as u64;
        data_bytes.extend_from_slice(&build_data_blob_with_rows(b"k1", 3));
        let pos2 = data_bytes.len() as u64;
        data_bytes.extend_from_slice(&build_data_blob_with_rows(b"k2", 2));

        let partitions_bytes = build_partition_index(&[(&dk1, pos1), (&dk2, pos2)]);
        let filter_bytes = build_bloom_filter(&[&dk1, &dk2]);
        let stats_bytes = build_statistics(header);

        // Simulate a crash-truncated Data.db: drop the entire second partition
        // so only one of the two indexed partitions is reachable. Non-zero, but
        // missing data the index claims exists.
        let mut truncated = data_bytes.clone();
        truncated.truncate(pos2 as usize);
        assert!(!truncated.is_empty(), "fixture must be nonzero");

        let components = SSTableComponents {
            data: truncated,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        assert_eq!(reader.key_count(), 2, "index must claim 2 partitions");
        assert_eq!(
            reader.walkable_partition_count(),
            1,
            "only the first partition should be reachable after truncation"
        );

        let err = reader
            .validate_data_extent()
            .expect_err("truncated Data.db must be rejected");
        assert!(
            err.to_string().contains("truncated"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn bloom_filter_rejects_absent_key() {
        let header = test_header();

        let dk = DecoratedKey::new(PartitionKey::from(b"pk1".as_slice()));
        let missing = DecoratedKey::new(PartitionKey::from(b"nonexistent".as_slice()));

        // Build Data.db with just dk
        let data_bytes = build_data_blob(b"pk1");

        // Build Partitions.db with just dk
        let partitions_bytes = build_partition_index(&[(&dk, 0)]);

        // Build Filter.db with ONLY dk (missing key not added)
        let filter_bytes = build_bloom_filter(&[&dk]);

        // Build Statistics.db
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };

        let reader = SSTableReader::open(components).unwrap();

        // The missing key should not be present in the bloom filter.
        // Due to the probabilistic nature, we verify via the bloom_filter
        // accessor directly.
        let (h1, h2) = missing.filter_hash();
        if !reader.bloom_filter().is_present(h1, h2) {
            // Bloom filter correctly rejects -- get_partition should return None
            let result = reader.get_partition(&missing).unwrap();
            assert!(result.is_none(), "expected None for bloom-rejected key");
        }
        // If bloom filter has a false positive, the partition index lookup
        // will return NotFound, which is also correct behavior.
        let result = reader.get_partition(&missing).unwrap();
        assert!(result.is_none(), "expected None for absent key");
    }

    #[test]
    fn get_partition_limited_rows_returns_prefix_without_full_partition() {
        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"wide".as_slice()));

        let data_bytes = build_data_blob_with_rows(b"wide", 5);
        let partitions_bytes = build_partition_index(&[(&dk, 0)]);
        let filter_bytes = build_bloom_filter(&[&dk]);
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };

        let reader = SSTableReader::open(components).unwrap();
        let partition = reader
            .get_partition_limited_rows(&dk, 2)
            .unwrap()
            .expect("wide partition should exist");

        assert_eq!(partition.rows.len(), 2);
        assert_eq!(partition.rows[0].clustering, 1_i32.to_be_bytes());
        assert_eq!(partition.rows[1].clustering, 2_i32.to_be_bytes());
    }

    #[test]
    fn get_partition_limited_rows_from_returns_exclusive_bounded_suffix() {
        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"wide".as_slice()));
        let components = SSTableComponents {
            data: build_data_blob_with_rows(b"wide", 10),
            partitions: build_partition_index(&[(&dk, 0)]),
            rows: Vec::new(),
            filter: build_bloom_filter(&[&dk]),
            compression_info: None,
            statistics: build_statistics(header),
        };
        let partition = SSTableReader::open(components)
            .unwrap()
            .get_partition_limited_rows_from(&dk, &5_i32.to_be_bytes(), 2)
            .unwrap()
            .expect("wide partition should exist");
        assert_eq!(
            partition
                .rows
                .iter()
                .map(|row| row.clustering.clone())
                .collect::<Vec<_>>(),
            vec![6_i32.to_be_bytes().to_vec(), 7_i32.to_be_bytes().to_vec()]
        );
    }

    #[derive(Clone)]
    struct CountingReadAt {
        data: Vec<u8>,
        max_read_end: std::sync::Arc<std::sync::atomic::AtomicU64>,
        bytes_read: std::sync::Arc<std::sync::atomic::AtomicU64>,
        sessions: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    impl CountingReadAt {
        fn new(data: Vec<u8>) -> Self {
            Self {
                data,
                max_read_end: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
                bytes_read: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
                sessions: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            }
        }

        fn max_read_end(&self) -> u64 {
            self.max_read_end.load(std::sync::atomic::Ordering::Relaxed)
        }

        fn bytes_read(&self) -> u64 {
            self.bytes_read.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    impl crate::io::ReadAt for CountingReadAt {
        fn with_read_session<T>(&self, read: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
            self.sessions
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            read(self)
        }

        fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
            let n = self.data.read_at(buf, offset)?;
            self.bytes_read
                .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
            let end = offset.saturating_add(n as u64);
            let mut current = self.max_read_end.load(std::sync::atomic::Ordering::Relaxed);
            while end > current {
                match self.max_read_end.compare_exchange_weak(
                    current,
                    end,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(next) => current = next,
                }
            }
            Ok(n)
        }

        fn len(&self) -> Result<u64> {
            Ok(self.data.len() as u64)
        }
    }

    #[test]
    fn compressed_chunk_rejects_out_of_file_extent_before_reading() {
        let data = CountingReadAt::new(Vec::new());
        let info = CompressionInfo {
            compression: crate::compression::Compression::Lz4,
            chunk_length: 16,
            max_compressed_size: usize::MAX,
            data_length: 32,
            chunk_offsets: vec![0, u64::MAX],
        };

        assert!(read_compressed_chunk(&data, &info, 0, 0).is_err());
        assert_eq!(data.bytes_read(), 0);
    }

    #[test]
    fn compressed_chunk_rejects_oversized_lz4_length_before_decompression() {
        let payload = u32::MAX.to_le_bytes();
        let mut data = payload.to_vec();
        data.extend_from_slice(&crc32fast::hash(&payload).to_be_bytes());
        let data = CountingReadAt::new(data);
        let info = CompressionInfo {
            compression: crate::compression::Compression::Lz4,
            chunk_length: 4096,
            max_compressed_size: 8,
            data_length: 4096,
            chunk_offsets: vec![0],
        };

        assert!(read_compressed_chunk(&data, &info, 8, 0).is_err());
    }

    #[test]
    fn get_partition_limited_rows_does_not_drain_wide_partition_tail() {
        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"wide".as_slice()));

        let data_bytes = build_data_blob_with_rows(b"wide", 1_000);
        let data_len = data_bytes.len() as u64;
        let data = CountingReadAt::new(data_bytes);
        let data_probe = data.clone();
        let partitions = CountingReadAt::new(build_partition_index(&[(&dk, 0)]));
        let index_probe = partitions.clone();
        let rows = CountingReadAt::new(Vec::new());
        let filter = build_bloom_filter(&[&dk]);
        let stats = build_statistics(header);

        let components = SSTableComponents {
            data,
            partitions,
            rows,
            filter,
            compression_info: None,
            statistics: stats,
        };

        let reader = SSTableReader::open(components).unwrap();
        let partition = reader
            .get_partition_limited_rows(&dk, 1)
            .unwrap()
            .expect("wide partition should exist");

        assert_eq!(partition.rows.len(), 1);
        assert_eq!(
            data_probe
                .sessions
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert_eq!(
            index_probe
                .sessions
                .load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        assert!(
            data_probe.max_read_end() < data_len / 4,
            "point lookup LIMIT 1 must not walk the unreturned wide-partition tail; read_end={} data_len={}",
            data_probe.max_read_end(),
            data_len
        );
    }

    #[test]
    fn compressed_get_partition_limited_rows_reads_only_needed_chunks() {
        compressed_point_read_cache_case(false);
    }

    /// Data.db whose bytes a test can cut short and restore, counting `len`.
    #[derive(Clone)]
    struct MutableReadAt {
        data: Arc<std::sync::Mutex<Vec<u8>>>,
        len_calls: Arc<AtomicU64>,
    }

    impl crate::io::ReadAt for MutableReadAt {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<usize> {
            self.data.lock().unwrap().read_at(buf, offset)
        }

        fn len(&self) -> Result<u64> {
            self.len_calls.fetch_add(1, Ordering::Relaxed);
            Ok(self.data.lock().unwrap().len() as u64)
        }
    }

    /// A compressed two-row SSTable over a [`MutableReadAt`] Data.db, with the
    /// chunk caches off so every point read goes back to the bytes.
    fn mutable_compressed_reader() -> (SSTableReader<MutableReadAt>, MutableReadAt, DecoratedKey) {
        use crate::compression::Compression;
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let dk = DecoratedKey::new(PartitionKey::from(b"len-once".as_slice()));
        let rows = (0_i32..2)
            .map(|idx| {
                Arc::new(Row {
                    clustering: (idx + 1).to_be_bytes().to_vec(),
                    cells: vec![(0, CellValue::live(b"value".to_vec(), 1_000_000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(1_000_000),
                })
            })
            .collect();
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: Some(Compression::Lz4),
                bloom_fp_chance: 0.01,
                chunk_size: 512,
                verify_output: false,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            test_header(),
        );
        writer
            .add_partition(&Partition {
                key: dk.clone(),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows,
            })
            .unwrap();
        let output = writer.finish().unwrap();
        let data = MutableReadAt {
            data: Arc::new(std::sync::Mutex::new(output.data)),
            len_calls: Arc::new(AtomicU64::new(0)),
        };
        let fixed = |bytes: Vec<u8>| MutableReadAt {
            data: Arc::new(std::sync::Mutex::new(bytes)),
            len_calls: Arc::new(AtomicU64::new(0)),
        };
        let mut reader = SSTableReader::open(SSTableComponents {
            data: data.clone(),
            partitions: fixed(output.partitions),
            rows: fixed(output.rows),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();
        reader.decompressed_chunks = ChunkCache::new(ChunkCacheConfig {
            max_entries: 0,
            max_bytes: 0,
        });
        (reader, data, dk)
    }

    /// An uncompressed SSTable holding one two-row partition per key.
    fn written_reader(keys: &[&[u8]]) -> SSTableReader<Vec<u8>> {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let mut keys: Vec<DecoratedKey> = keys
            .iter()
            .map(|key| DecoratedKey::new(PartitionKey::from(*key)))
            .collect();
        keys.sort();
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: None,
                bloom_fp_chance: 0.01,
                chunk_size: 65_536,
                verify_output: false,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            test_header(),
        );
        for key in keys {
            let rows = (0_i32..2)
                .map(|idx| {
                    Arc::new(Row {
                        clustering: (idx + 1).to_be_bytes().to_vec(),
                        cells: vec![(0, CellValue::live(key.key.as_bytes().to_vec(), 1_000_000))],
                        deletion: DeletionTime::LIVE,
                        primary_key_liveness: LivenessInfo::with_timestamp(1_000_000),
                    })
                })
                .collect();
            writer
                .add_partition(&Partition {
                    key,
                    deletion: DeletionTime::LIVE,
                    static_row: None,
                    rows,
                })
                .unwrap();
        }
        let output = writer.finish().unwrap();
        SSTableReader::open(SSTableComponents {
            data: output.data,
            partitions: output.partitions,
            rows: output.rows,
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap()
    }

    /// A key prepared once gives, on every SSTable, exactly what the per-call
    /// lookups give: present, absent, and present in only one of the two.
    #[test]
    fn prepared_point_key_reads_match_per_sstable_lookups() {
        let older = written_reader(&[b"k1", b"k2", b"k4"]);
        let newer = written_reader(&[b"k2", b"k3", b"k4"]);
        let mut admitted = 0;
        for raw in [
            b"k1".as_slice(),
            b"k2",
            b"k3",
            b"k4",
            b"absent",
            b"",
            b"k0",
            b"zz",
        ] {
            let dk = DecoratedKey::new(PartitionKey::from(raw));
            let point = PointKey::new(&dk);
            for reader in [&older, &newer] {
                let may = reader.may_contain_key(&dk);
                assert_eq!(reader.may_contain_point_key(&point), may, "key {raw:?}");
                admitted += usize::from(may);
                // Also for a key the filter rejects: skipping the filter must
                // not change the answer, only the work.
                assert_eq!(
                    reader.read_admitted_partition(&point, 0).unwrap(),
                    reader.get_partition(&dk).unwrap(),
                    "key {raw:?}"
                );
                assert_eq!(
                    reader.read_admitted_partition(&point, 1).unwrap(),
                    reader.get_partition_limited_rows(&dk, 1).unwrap(),
                    "key {raw:?}"
                );
                assert_eq!(
                    reader
                        .read_admitted_partition_from(&point, &1_i32.to_be_bytes(), 1)
                        .unwrap(),
                    reader
                        .get_partition_limited_rows_from(&dk, &1_i32.to_be_bytes(), 1)
                        .unwrap(),
                    "key {raw:?}"
                );
            }
        }
        assert!(
            admitted >= 6,
            "the six present (key, SSTable) pairs are admitted"
        );
        let k1 = DecoratedKey::new(PartitionKey::from(b"k1".as_slice()));
        assert!(older.get_partition(&k1).unwrap().is_some());
        assert!(newer.get_partition(&k1).unwrap().is_none());
    }

    #[test]
    fn prepared_point_key_hashes_and_encodes_once_for_all_sstables() {
        let first = written_reader(&[b"k1", b"k2"]);
        let second = written_reader(&[b"k2", b"k3"]);
        let dk = DecoratedKey::new(PartitionKey::from(b"k2".as_slice()));
        let point = PointKey::new(&dk);
        assert!(point.filter_hash.get().is_none() && point.encoded.get().is_none());

        assert!(first.may_contain_point_key(&point));
        assert_eq!(point.filter_hash.get(), Some(&dk.filter_hash()));
        let encoded = point.encoded.get().expect("bounds check encodes").as_ptr();
        assert_eq!(point.encoded(), byte_comparable::encode(&dk).as_slice());

        assert!(first.read_admitted_partition(&point, 0).unwrap().is_some());
        assert!(second.may_contain_point_key(&point));
        assert!(second.read_admitted_partition(&point, 0).unwrap().is_some());
        assert_eq!(
            point.encoded.get().unwrap().as_ptr(),
            encoded,
            "the encoding made for the first SSTable serves the second"
        );
    }

    /// The decoder makes many small reads inside the partition's chunk; a
    /// point read resolves that chunk in the resident cache once, not once per
    /// small read.
    #[test]
    fn point_read_resolves_its_chunk_once() {
        let (mut reader, _data, dk) = mutable_compressed_reader();
        let native = crate::resident_cache::ResidentCache::new(256 * 1024).unwrap();
        reader.decompressed_chunks.resident = Some(native.handle());

        let first = reader.get_partition(&dk).unwrap().expect("row is present");
        let loaded = native.stats();
        assert_eq!(loaded.loads, 1, "the partition lives in one chunk");

        let second = reader.get_partition(&dk).unwrap().expect("row is present");
        assert_eq!(first, second);
        let after = native.stats();
        assert_eq!(after.loads, loaded.loads, "the chunk stays resident");
        assert_eq!(
            after.hits - loaded.hits,
            1,
            "one cache lookup for the whole partition decode"
        );

        // A resumed read builds a new session and resolves the chunk once too.
        let suffix = reader
            .get_partition_limited_rows_from(&dk, &1_i32.to_be_bytes(), 1)
            .unwrap()
            .expect("row is present");
        assert_eq!(suffix.rows.len(), 1);
        assert_eq!(native.stats().hits - after.hits, 1);
    }

    /// A Cassandra compaction output lists one empty trailing chunk after its
    /// 26 data chunks (`tests/fixtures/cassandra_lz4_compacted`). Residency
    /// counts data chunks only: that empty chunk is never read, so counting it
    /// would leave such a file short of fully resident forever.
    #[test]
    fn residency_of_a_cassandra_compaction_output_skips_its_empty_trailing_chunk() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/cassandra_lz4_compacted");
        let read = |name: &str| std::fs::read(dir.join(name)).unwrap();
        let mut reader = SSTableReader::open(SSTableComponents {
            data: read("Data.db"),
            partitions: read("Partitions.db"),
            rows: read("Rows.db"),
            filter: read("Filter.db"),
            compression_info: Some(read("CompressionInfo.db")),
            statistics: read("Statistics.db"),
        })
        .unwrap();
        let ci = reader.compression_info.as_ref().unwrap();
        assert_eq!(
            (ci.chunk_offsets.len(), ci.data_chunk_count()),
            (27, 26),
            "the fixture must carry the trailing empty chunk to test anything"
        );

        let native = crate::resident_cache::ResidentCache::new(4 * 1024 * 1024).unwrap();
        reader.decompressed_chunks.resident = Some(native.handle());
        // Every data chunk, read through the reader's own chunk path.
        let data = ChunkedCompressedData::with_length(
            &reader.data,
            reader.compression_info.as_ref().unwrap(),
            &reader.decompressed_chunks,
            ReadAt::len(&reader.data).unwrap(),
        )
        .unwrap();
        for chunk in 0..26 {
            data.chunk(chunk).unwrap();
        }
        assert_eq!(reader.resident_data_chunks(), (26, 26));
    }

    #[test]
    fn point_reads_measure_data_db_once() {
        let (reader, data, dk) = mutable_compressed_reader();
        for _ in 0..5 {
            let partition = reader.get_partition(&dk).unwrap().expect("row is present");
            assert_eq!(partition.rows.len(), 2);
            let suffix = reader
                .get_partition_limited_rows_from(&dk, &1_i32.to_be_bytes(), 1)
                .unwrap()
                .expect("row is present");
            assert_eq!(suffix.rows.len(), 1);
        }
        assert_eq!(
            data.len_calls.load(Ordering::Relaxed),
            1,
            "an immutable Data.db is measured once, not once per point read"
        );
    }

    /// A captured immutable extent must not hide a short backing read, and
    /// restoring the bytes must allow a fresh point-read source to recover.
    #[test]
    fn truncated_data_db_fails_point_reads_until_restored() {
        let (reader, data, dk) = mutable_compressed_reader();
        assert!(reader.get_partition(&dk).unwrap().is_some());
        let whole = data.data.lock().unwrap().clone();

        data.data.lock().unwrap().truncate(6);
        let first = reader.get_partition(&dk);
        assert!(first.is_err(), "a cut Data.db must fail, got {first:?}");
        let second = reader.get_partition(&dk);
        assert!(
            second.is_err(),
            "a repeated read must still report truncation"
        );
        assert_eq!(
            data.len_calls.load(Ordering::Relaxed),
            1,
            "failed reads retain the generation's immutable extent"
        );

        *data.data.lock().unwrap() = whole;
        let partition = reader
            .get_partition(&dk)
            .unwrap()
            .expect("restored file reads again");
        assert_eq!(partition.rows.len(), 2);
        assert_eq!(data.len_calls.load(Ordering::Relaxed), 1);
    }

    /// One two-row partition per key over a [`MutableReadAt`] Data.db, with
    /// the decompressed-chunk cache off. Returns the keys in file order.
    fn mutable_reader(
        keys: &[&[u8]],
        compression: Option<crate::compression::Compression>,
    ) -> (
        SSTableReader<MutableReadAt>,
        MutableReadAt,
        Vec<DecoratedKey>,
    ) {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let mut keys: Vec<DecoratedKey> = keys
            .iter()
            .map(|key| DecoratedKey::new(PartitionKey::from(*key)))
            .collect();
        keys.sort();
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression,
                bloom_fp_chance: 0.01,
                chunk_size: 512,
                verify_output: false,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            test_header(),
        );
        for key in &keys {
            let rows = (0_i32..2)
                .map(|idx| {
                    Arc::new(Row {
                        clustering: (idx + 1).to_be_bytes().to_vec(),
                        cells: vec![(0, CellValue::live(vec![0x5a; 300], 1_000_000))],
                        deletion: DeletionTime::LIVE,
                        primary_key_liveness: LivenessInfo::with_timestamp(1_000_000),
                    })
                })
                .collect();
            writer
                .add_partition(&Partition {
                    key: key.clone(),
                    deletion: DeletionTime::LIVE,
                    static_row: None,
                    rows,
                })
                .unwrap();
        }
        let output = writer.finish().unwrap();
        let mutable = |bytes: Vec<u8>| MutableReadAt {
            data: Arc::new(std::sync::Mutex::new(bytes)),
            len_calls: Arc::new(AtomicU64::new(0)),
        };
        let data = mutable(output.data);
        let mut reader = SSTableReader::open(SSTableComponents {
            data: data.clone(),
            partitions: mutable(output.partitions),
            rows: mutable(output.rows),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();
        reader.decompressed_chunks = ChunkCache::new(ChunkCacheConfig {
            max_entries: 0,
            max_bytes: 0,
        });
        (reader, data, keys)
    }

    /// Count the partitions an iterator yields, or its first error.
    fn drain_partitions<R: crate::io::ReadAt>(iter: Result<PartitionIter<'_, R>>) -> Result<usize> {
        let mut iter = iter?;
        let mut seen = 0;
        while iter.next_partition()?.is_some() {
            seen += 1;
        }
        Ok(seen)
    }

    const CUT_KEYS: [&[u8]; 3] = [b"cut-a", b"cut-b", b"cut-c"];

    /// Where the second partition starts in the uncompressed `CUT_KEYS` file.
    /// Cutting there leaves a file that ends on a partition boundary: the cut
    /// a length taken from the shortened file would mistake for a clean end.
    fn second_partition_offset() -> usize {
        let (probe, _, _) = mutable_reader(&CUT_KEYS, None);
        let offsets = probe.partition_offsets();
        assert_eq!(offsets.len(), 3);
        offsets[1] as usize
    }

    /// Scans, iterators and clustering reads use the extent captured at open.
    /// A Data.db cut short afterwards must fail them, never end them early.
    #[test]
    fn truncated_data_db_fails_scans_and_clustering_reads_until_restored() {
        use crate::compression::Compression;
        for compression in ["none", "lz4"] {
            let codec = (compression == "lz4").then_some(Compression::Lz4);
            let (reader, data, keys) = mutable_reader(&CUT_KEYS, codec);
            let last = keys.last().unwrap();
            let clustering = 1_i32.to_be_bytes();
            let whole = data.data.lock().unwrap().clone();
            let cut = if compression == "lz4" {
                6
            } else {
                second_partition_offset()
            };

            data.data.lock().unwrap().truncate(cut);
            let scan = drain_partitions(reader.scan_iter());
            assert!(scan.is_err(), "{compression:?}: scan gave {scan:?}");
            let iter = drain_partitions(reader.partitions_iter());
            assert!(iter.is_err(), "{compression:?}: iterator gave {iter:?}");
            let row = reader.get_clustering_row(last, &clustering);
            assert!(
                row.is_err(),
                "{compression:?}: clustering read gave {row:?}"
            );
            assert_eq!(data.len_calls.load(Ordering::Relaxed), 1);

            *data.data.lock().unwrap() = whole;
            assert_eq!(drain_partitions(reader.scan_iter()).unwrap(), 3);
            assert_eq!(drain_partitions(reader.partitions_iter()).unwrap(), 3);
            let row = reader.get_clustering_row(last, &clustering).unwrap();
            assert_eq!(row.expect("restored row").rows.len(), 1);
            assert_eq!(data.len_calls.load(Ordering::Relaxed), 1);
        }
    }

    /// `skip_to_next_partition` moves by the cached partition offsets. On a
    /// whole file it lands on the next partition and then on end of file.
    #[test]
    fn skip_to_next_partition_walks_a_whole_data_db() {
        let (reader, _, keys) = mutable_reader(&CUT_KEYS, None);
        let mut iter = reader.partitions_iter().unwrap();
        iter.skip_to_next_partition().unwrap();
        let second = iter.next_partition().unwrap().expect("second partition");
        assert_eq!(second.key, keys[1]);
        iter.skip_to_next_partition().unwrap();
        assert!(iter.next_partition().unwrap().is_none());
    }

    /// The offsets walk stops at the first read error. A skip past the last
    /// offset it reached must report that error, not jump to end of file and
    /// drop the partitions the walk never saw.
    #[test]
    fn skip_to_next_partition_reports_a_data_db_cut_after_open() {
        let cut = second_partition_offset();
        let (reader, data, _) = mutable_reader(&CUT_KEYS, None);
        data.data.lock().unwrap().truncate(cut);

        let mut iter = reader.partitions_iter().unwrap();
        let next = iter
            .skip_to_next_partition()
            .and_then(|()| iter.next_partition());
        assert!(
            next.is_err(),
            "two partitions were cut off; the skip reported {next:?}"
        );
    }

    /// Pinning the first chunk must never bypass validation of the next one.
    #[test]
    fn point_read_pinning_checks_second_chunk_corruption_and_truncation() {
        use crate::compression::{Compression, CompressionInfo};
        for compressed in [false, true] {
            for truncate in [false, true] {
                let first = vec![0x35; 4096];
                let second = vec![0x67; 4096];
                let mut bytes = Vec::new();
                let mut offsets = Vec::new();
                for raw in [&first, &second] {
                    offsets.push(bytes.len() as u64);
                    if compressed {
                        let payload = Compression::Lz4.compress(raw).unwrap();
                        bytes.extend_from_slice(&payload);
                        bytes.extend_from_slice(&crc32fast::hash(&payload).to_be_bytes());
                    } else {
                        bytes.extend_from_slice(raw);
                    }
                }
                let length = bytes.len() as u64;
                let data = MutableReadAt {
                    data: Arc::new(std::sync::Mutex::new(bytes)),
                    len_calls: Arc::new(AtomicU64::new(0)),
                };
                let cache = ChunkCache::new(ChunkCacheConfig {
                    max_entries: 0,
                    max_bytes: 0,
                });
                let ci = CompressionInfo {
                    compression: Compression::Lz4,
                    chunk_length: 4096,
                    max_compressed_size: usize::MAX,
                    data_length: 8192,
                    chunk_offsets: offsets.clone(),
                };
                let crc = ChunkCrcTable {
                    chunk_size: 4096,
                    crcs: vec![crc32fast::hash(&first), crc32fast::hash(&second)],
                };
                let source = if compressed {
                    ReadSource::Compressed(
                        ChunkedCompressedData::with_length(&data, &ci, &cache, length)
                            .unwrap()
                            .pin_first_chunk(true),
                    )
                } else {
                    ReadSource::Verified(
                        ChunkedUncompressedData::with_length(&data, &crc, &cache, length)
                            .unwrap()
                            .pin_first_chunk(true),
                    )
                };
                let mut scratch = [0; 8];
                source.read_exact_at(&mut scratch, 0).unwrap();
                assert_eq!(scratch, [0x35; 8]);
                {
                    let mut raw = data.data.lock().unwrap();
                    if truncate {
                        raw.truncate(offsets[1] as usize + 3);
                    } else {
                        let last = raw.len() - 1;
                        raw[last] ^= 0x80;
                    }
                }
                source.read_exact_at(&mut scratch, 16).unwrap();
                assert_eq!(scratch, [0x35; 8], "the first chunk remains pinned");
                assert!(
                    source.read_exact_at(&mut scratch, 4096).is_err(),
                    "second chunk validation: compressed={compressed}, truncate={truncate}"
                );
                assert!(
                    source.read_exact_at(&mut scratch, 4092).is_err(),
                    "a cross-chunk read must also reject the damaged second chunk"
                );
            }
        }
    }

    #[test]
    fn resident_verified_chunk_borrows_slices_without_copying_into_scratch() {
        let data = CountingReadAt::new(vec![0x52; 8192]);
        let table = ChunkCrcTable {
            chunk_size: 4096,
            crcs: vec![crc32fast::hash(&vec![0x52; 4096]); 2],
        };
        let native = crate::resident_cache::ResidentCache::new(256 * 1024).unwrap();
        let mut cache = ChunkCache::new(ChunkCacheConfig {
            max_entries: 0,
            max_bytes: 0,
        });
        cache.resident = Some(native.handle());
        let source = ChunkedUncompressedData::new(&data, &table, &cache).unwrap();
        let mut scratch = [0xcc; 8];
        let view = source.read_exact_slice(&mut scratch, 16).unwrap();
        let held = source.chunk(0).unwrap();
        assert_eq!(
            view.as_ptr(),
            held[16..].as_ptr(),
            "return a slice of the pinned immutable chunk"
        );
        assert_eq!(view, &[0x52; 8]);
        assert_eq!(
            scratch, [0xcc; 8],
            "native slice must leave caller scratch untouched"
        );
        let before = data.bytes_read();
        source.read_exact_slice(&mut scratch, 32).unwrap();
        assert_eq!(data.bytes_read(), before);
        source.read_exact_at(&mut scratch, 4092).unwrap();
        assert_eq!(scratch, [0x52; 8], "cross-chunk fallback remains correct");
    }

    /// t_2aa63e9e: a merged chunk read (here: a miss plus read-ahead) over
    /// real compressed and CRC-checked chunks yields each chunk's own bytes,
    /// and a corrupt chunk inside the run fails alone: it is not cached and
    /// reading it errors, while its neighbours stay correct.
    #[test]
    fn merged_chunk_reads_decode_each_chunk_exactly_and_isolate_a_corrupt_one() {
        use crate::compression::{Compression, CompressionInfo};
        use crate::resident_cache::chunks::Coalesce;
        const N: usize = 8;
        let raw: Vec<Vec<u8>> = (0..N)
            .map(|c| (0..4096).map(|i| ((c * 37 + i * 11) % 253) as u8).collect())
            .collect();
        let read_ahead = Coalesce {
            window: std::time::Duration::ZERO,
            max_span_bytes: 64 * 1024,
            max_gap_bytes: 0,
            read_ahead_chunks: N - 1,
        };
        for compressed in [false, true] {
            let mut bytes = Vec::new();
            let mut offsets = Vec::new();
            for chunk in &raw {
                offsets.push(bytes.len() as u64);
                if compressed {
                    let payload = Compression::Lz4.compress(chunk).unwrap();
                    bytes.extend_from_slice(&payload);
                    bytes.extend_from_slice(&crc32fast::hash(&payload).to_be_bytes());
                } else {
                    bytes.extend_from_slice(chunk);
                }
            }
            // Corrupt chunk 5's stored bytes.
            let corrupt_at = offsets[5] as usize + 1;
            bytes[corrupt_at] ^= 0x40;
            let length = bytes.len() as u64;
            let data = CountingReadAt::new(bytes);
            let native = crate::resident_cache::ResidentCache::new(4 * 1024 * 1024).unwrap();
            let mut cache = ChunkCache::new(ChunkCacheConfig {
                max_entries: 0,
                max_bytes: 0,
            });
            cache.resident = Some(native.handle());
            let handle = cache.resident.as_ref().unwrap();
            let ci = CompressionInfo {
                compression: Compression::Lz4,
                chunk_length: 4096,
                max_compressed_size: usize::MAX,
                data_length: (N * 4096) as u64,
                chunk_offsets: offsets,
            };
            let crc = ChunkCrcTable {
                chunk_size: 4096,
                crcs: raw.iter().map(|c| crc32fast::hash(c)).collect(),
            };
            let compressed_data = compressed
                .then(|| ChunkedCompressedData::with_length(&data, &ci, &cache, length).unwrap());
            let verified = (!compressed).then(|| {
                ChunkedUncompressedData::with_length(&data, &crc, &cache, length).unwrap()
            });
            let first = match (&compressed_data, &verified) {
                (Some(d), _) => handle.load_from(
                    0,
                    &CompressedSource {
                        data: d,
                        cache: handle,
                    },
                    read_ahead,
                ),
                (_, Some(d)) => handle.load_from(0, &UncompressedSource { data: d }, read_ahead),
                _ => unreachable!(),
            };
            let first = first.unwrap().expect("admitted");
            assert_eq!(first.as_ref(), raw[0].as_slice(), "compressed={compressed}");
            assert_eq!(
                data.bytes_read(),
                length,
                "one merged read of the whole run (compressed={compressed})"
            );
            for (c, expected) in raw.iter().enumerate().skip(1) {
                match handle.get(c) {
                    Some(bytes) => {
                        assert_ne!(c, 5, "a corrupt chunk was cached");
                        assert_eq!(bytes.as_ref(), expected.as_slice(), "chunk {c}");
                    }
                    None => assert_eq!(c, 5, "chunk {c} not read ahead"),
                }
            }
            let error = match (&compressed_data, &verified) {
                (Some(d), _) => d.chunk(5).err(),
                (_, Some(d)) => d.chunk(5).err(),
                _ => unreachable!(),
            };
            assert!(error.is_some(), "reading the corrupt chunk must fail");
        }
    }

    #[test]
    fn resident_compressed_point_read_uses_native_cache_and_avoids_backing_reads() {
        compressed_point_read_cache_case(true);
    }

    fn compressed_point_read_cache_case(native: bool) {
        use crate::compression::Compression;
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        for (name, compression) in [
            ("lz4", Compression::Lz4),
            ("zstd", Compression::Zstd { level: 3 }),
        ] {
            let header = test_header();
            let dk = DecoratedKey::new(PartitionKey::from(
                format!("wide-compressed-{name}").as_bytes(),
            ));
            let rows = (0_i32..2_000)
                .map(|idx| {
                    let timestamp = 1_000_000 + i64::from(idx);
                    Row {
                        clustering: (idx + 1).to_be_bytes().to_vec(),
                        cells: vec![(
                            0,
                            CellValue::live(
                                format!("compressed-value-{name}-{idx:04}").into_bytes(),
                                timestamp,
                            ),
                        )],
                        deletion: DeletionTime::LIVE,
                        primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                    }
                })
                .map(Arc::new)
                .collect();
            let partition = Partition {
                key: dk.clone(),
                deletion: DeletionTime::LIVE,
                static_row: None,
                rows,
            };

            let mut writer = SSTableWriter::new(
                WriteOptions {
                    compression: Some(compression),
                    bloom_fp_chance: 0.01,
                    chunk_size: 512,
                    verify_output: false,
                    format: Default::default(),
                    output_cache: crate::writer::OutputCache::Plain,
                },
                header,
            );
            writer.add_partition(&partition).unwrap();
            let output = writer.finish().unwrap();
            let compression_info = output.compression_info.clone().expect("compressed output");
            let ci = CompressionInfo::read(&compression_info).unwrap();
            assert!(
                ci.chunk_offsets.len() > 8,
                "{name} test must produce several compressed chunks"
            );

            let compressed_data_len = output.data.len() as u64;
            let data = CountingReadAt::new(output.data);
            let data_probe = data.clone();
            let components = SSTableComponents {
                data,
                partitions: CountingReadAt::new(output.partitions),
                rows: CountingReadAt::new(output.rows),
                filter: output.filter,
                compression_info: Some(compression_info),
                statistics: output.statistics,
            };

            let native_cache = crate::resident_cache::ResidentCache::new(256 * 1024).unwrap();
            let mut reader = SSTableReader::open(components).unwrap();
            if native {
                reader.decompressed_chunks.resident = Some(native_cache.handle());
            }
            let partition = reader
                .get_partition_limited_rows(&dk, 1)
                .unwrap()
                .expect("compressed partition should exist");

            assert_eq!(partition.rows.len(), 1);
            let bytes_after_first_read = data_probe.bytes_read();
            assert!(
                bytes_after_first_read < compressed_data_len / 4,
                "{name} LIMIT point read must not decompress the full Data.db; bytes_read={} compressed_len={}",
                bytes_after_first_read,
                compressed_data_len
            );

            let partition = reader
                .get_partition_limited_rows(&dk, 1)
                .unwrap()
                .expect("compressed partition should still exist");
            assert_eq!(partition.rows.len(), 1);
            assert_eq!(
                data_probe.bytes_read(),
                bytes_after_first_read,
                "{name} second read should hit the decompressed chunk cache"
            );
            if native {
                let stats = native_cache.stats();
                assert!(
                    stats.loads > 0,
                    "production decoder must load row bytes into native cache"
                );
                assert!(stats.hits > 0, "second read must use native cache");
                assert!(stats.mapped_bytes <= stats.capacity_bytes);
            }
        }
    }

    #[test]
    fn get_clustering_row_uses_rows_index_for_wide_partition() {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"wide-indexed".as_slice()));
        let rows = (0_i32..1_000)
            .map(|idx| {
                let timestamp = 1_000_000 + i64::from(idx);
                Row {
                    clustering: (idx + 1).to_be_bytes().to_vec(),
                    cells: vec![(
                        0,
                        CellValue::live(format!("hello-{idx}").into_bytes(), timestamp),
                    )],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                }
            })
            .map(Arc::new)
            .collect();
        let partition = Partition {
            key: dk.clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows,
        };

        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: None,
                bloom_fp_chance: 0.01,
                chunk_size: 65_536,
                verify_output: true,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            header,
        );
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();
        assert!(
            !output.rows.is_empty(),
            "wide clustered partitions must write a Rows.db row index"
        );

        let data_len = output.data.len() as u64;
        let data = CountingReadAt::new(output.data);
        let data_probe = data.clone();
        let components = SSTableComponents {
            data,
            partitions: CountingReadAt::new(output.partitions),
            rows: CountingReadAt::new(output.rows),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        };

        let reader = SSTableReader::open(components).unwrap();
        let target = 900_i32.to_be_bytes();
        let partition = reader
            .get_clustering_row(&dk, &target)
            .unwrap()
            .expect("target row should exist");

        assert_eq!(partition.rows.len(), 1);
        assert_eq!(partition.rows[0].clustering, target);
        assert!(
            data_probe.max_read_end() > data_len / 2,
            "test should request a row deep in the partition; read_end={} data_len={}",
            data_probe.max_read_end(),
            data_len
        );
        assert!(
            data_probe.bytes_read() < data_len / 8,
            "row-indexed exact lookup must not scan the wide partition; bytes_read={} data_len={}",
            data_probe.bytes_read(),
            data_len
        );
    }

    #[test]
    fn compressed_get_clustering_row_uses_rows_index() {
        use crate::compression::Compression;
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"wide-compressed-indexed".as_slice()));
        let rows = (0_i32..2_000)
            .map(|idx| {
                let timestamp = 1_000_000 + i64::from(idx);
                Row {
                    clustering: (idx + 1).to_be_bytes().to_vec(),
                    cells: vec![(
                        0,
                        CellValue::live(
                            format!("indexed-compressed-value-{idx:04}").into_bytes(),
                            timestamp,
                        ),
                    )],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                }
            })
            .map(Arc::new)
            .collect();
        let partition = Partition {
            key: dk.clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows,
        };

        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: Some(Compression::Lz4),
                bloom_fp_chance: 0.01,
                chunk_size: 512,
                verify_output: false,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            header,
        );
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();
        assert!(
            !output.rows.is_empty(),
            "wide clustered partitions must write a Rows.db row index"
        );
        let compression_info = output.compression_info.clone().expect("compressed output");
        let ci = CompressionInfo::read(&compression_info).unwrap();
        assert!(
            ci.chunk_offsets.len() > 8,
            "test must produce several compressed chunks"
        );

        let compressed_data_len = output.data.len() as u64;
        let data = CountingReadAt::new(output.data);
        let data_probe = data.clone();
        let components = SSTableComponents {
            data,
            partitions: CountingReadAt::new(output.partitions),
            rows: CountingReadAt::new(output.rows),
            filter: output.filter,
            compression_info: Some(compression_info),
            statistics: output.statistics,
        };

        let reader = SSTableReader::open(components).unwrap();
        let target = 1_800_i32.to_be_bytes();
        let partition = reader
            .get_clustering_row(&dk, &target)
            .unwrap()
            .expect("target row should exist");

        assert_eq!(partition.rows.len(), 1);
        assert_eq!(partition.rows[0].clustering, target);
        assert!(
            data_probe.bytes_read() < compressed_data_len / 4,
            "compressed exact-row lookup must not decompress the full Data.db; bytes_read={} compressed_len={}",
            data_probe.bytes_read(),
            compressed_data_len
        );
    }

    #[test]
    fn get_partition_limited_rows_uses_data_position_from_rows_index() {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"wide-indexed".as_slice()));
        let rows = (0_i32..64)
            .map(|idx| {
                let timestamp = 1_000_000 + i64::from(idx);
                Row {
                    clustering: (idx + 1).to_be_bytes().to_vec(),
                    cells: vec![(
                        0,
                        CellValue::live(format!("hello-{idx}").into_bytes(), timestamp),
                    )],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                }
            })
            .map(Arc::new)
            .collect();
        let partition = Partition {
            key: dk.clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows,
        };

        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: None,
                bloom_fp_chance: 0.01,
                chunk_size: 65_536,
                verify_output: true,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            header,
        );
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();
        assert!(
            !output.rows.is_empty(),
            "test must exercise a row-indexed partition"
        );

        let components = SSTableComponents {
            data: output.data,
            partitions: output.partitions,
            rows: output.rows,
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        };

        let reader = SSTableReader::open(components).unwrap();
        let partition = reader
            .get_partition_limited_rows(&dk, 5)
            .unwrap()
            .expect("row-indexed partition should be found");

        assert_eq!(partition.rows.len(), 5);
        assert_eq!(partition.rows[0].clustering, 1_i32.to_be_bytes());
        assert_eq!(partition.rows[4].clustering, 5_i32.to_be_bytes());
    }

    #[test]
    fn key_count_is_correct() {
        let header = test_header();

        let dk1 = DecoratedKey::new(PartitionKey::from(b"k1".as_slice()));
        let dk2 = DecoratedKey::new(PartitionKey::from(b"k2".as_slice()));
        let dk3 = DecoratedKey::new(PartitionKey::from(b"k3".as_slice()));

        // Build Data.db with three partitions concatenated
        let mut data_bytes = Vec::new();
        let pos1 = data_bytes.len() as u64;
        data_bytes.extend_from_slice(&build_data_blob(b"k1"));
        let pos2 = data_bytes.len() as u64;
        data_bytes.extend_from_slice(&build_data_blob(b"k2"));
        let pos3 = data_bytes.len() as u64;
        data_bytes.extend_from_slice(&build_data_blob(b"k3"));

        // Build Partitions.db
        let partitions_bytes = build_partition_index(&[(&dk1, pos1), (&dk2, pos2), (&dk3, pos3)]);

        // Build Filter.db
        let filter_bytes = build_bloom_filter(&[&dk1, &dk2, &dk3]);

        // Build Statistics.db
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };

        let reader = SSTableReader::open(components).unwrap();
        assert_eq!(reader.key_count(), 3);

        // Verify header accessor
        assert_eq!(
            reader.header().key_type,
            "org.apache.cassandra.db.marshal.UTF8Type"
        );

        // Verify each partition is readable
        for (dk, key_bytes) in [(&dk1, b"k1"), (&dk2, b"k2"), (&dk3, b"k3")] {
            let partition = reader
                .get_partition(dk)
                .unwrap()
                .expect("expected partition");
            assert_eq!(partition.key.key.as_bytes(), key_bytes.as_slice());
            assert_eq!(partition.rows.len(), 1);
        }

        // Verify compression_info is None
        assert!(reader.compression_info().is_none());
    }

    /// `partitions_iter()` yields every written partition, in file order, and
    /// stays at EOF. (The vector-returning read it was compared with is gone:
    /// the iterator is the reader's only scan.)
    #[test]
    fn partitions_iter_yields_every_written_partition_in_order() {
        let header = test_header();
        let dks: Vec<_> = (0..7u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        let mut streamed = Vec::new();
        let mut iter = reader.partitions_iter().expect("partitions_iter");
        while let Some(p) = iter.next_partition().expect("next") {
            streamed.push(p);
        }

        let keys: Vec<_> = streamed.iter().map(|p| p.key.clone()).collect();
        assert_eq!(keys, dks, "every partition, in the order it was written");
        // EOF stays at EOF
        assert!(iter.next_partition().unwrap().is_none());
        assert!(iter.next_partition().unwrap().is_none());
    }

    /// `seek_to_token(T)` must land the iterator at the first
    /// partition with token >= T, regardless of how many partitions
    /// come before it in the SSTable. This is what makes
    /// anti-entropy repair viable on a multi-GB table without
    /// linearly scanning all partitions for every (range, peer)
    /// session — repair runs O(#sessions × matches_per_range)
    /// instead of O(#sessions × table_size).
    #[test]
    fn seek_to_token_starts_at_or_after_target() {
        let header = test_header();
        let n = 20usize;
        let mut dks: Vec<_> = (0..n)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:03}").as_bytes())))
            .collect();
        dks.sort_by_key(|dk| dk.token.0);

        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Seek to the token of the 10th partition. After seek, the
        // iterator's NEXT decoded partition must be that one — every
        // partition before it must have been skipped without decode.
        let target = dks[n / 2].token.0;
        let mut iter = reader.partitions_iter().expect("partitions_iter");
        iter.seek_to_token(target).expect("seek_to_token");
        let first = iter
            .next_partition()
            .expect("next after seek")
            .expect("a partition exists at or after target");
        assert_eq!(
            first.key.token.0, target,
            "first decoded partition's token must equal the seek target"
        );
        // Note: `first.key` is a DecoratedKey; its `token` field name matches
        // the Partition struct convention.

        // After exhausting the rest, exactly half (10) partitions
        // should remain.
        let mut yielded_after_seek = 1usize;
        while iter.next_partition().expect("next").is_some() {
            yielded_after_seek += 1;
        }
        assert_eq!(yielded_after_seek, n - n / 2);

        // Seeking to a token greater than every partition's token
        // must put the iterator at EOF.
        let above_max = dks.last().unwrap().token.0.saturating_add(1);
        let mut iter = reader.partitions_iter().expect("partitions_iter");
        iter.seek_to_token(above_max).expect("seek above max");
        assert!(iter.next_partition().expect("next").is_none());
    }

    /// The seek index must be a BOUNDED, downsampled summary — not a
    /// full `(token, offset)` entry per partition — so a reader's
    /// resident memory does not scale with partition count. (Confirmed
    /// OOM source: ../ferrosa/specs/bug-recovery-oom-nonstreaming-snapshot.md.)
    /// Downsampling must preserve: token order, inclusion of the first
    /// partition (the floor-seek anchor), and exact `seek_to_token`
    /// landing via a bounded forward scan between samples.
    #[test]
    fn token_summary_is_downsampled_yet_seek_lands_exactly() {
        let header = test_header();
        let n = 64usize;
        let mut dks: Vec<_> = (0..n)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:04}").as_bytes())))
            .collect();
        dks.sort_by_key(|dk| dk.token.0);

        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);
        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Downsample target smaller than the partition count → the summary
        // must be bounded by `max`, not equal to `n`.
        let max = 8usize;
        let summary = reader.build_token_summary(max);
        assert!(
            !summary.is_empty() && summary.len() <= max,
            "summary len {} must be in 1..={}",
            summary.len(),
            max
        );
        // Token order preserved.
        for w in summary.windows(2) {
            assert!(w[0].0 <= w[1].0, "summary must be token-sorted");
        }
        // First partition is always anchored at offset 0 (floor-seek relies on it).
        assert_eq!(summary[0].1, 0, "summary must include the first partition");

        // seek_to_token, driven by the bounded summary + forward scan, must
        // still land at the first partition whose token >= target — for an
        // exact match, the floor anchor, and beyond-last (EOF).
        for probe in [dks[n / 2].token.0, dks[0].token.0, dks[n - 1].token.0] {
            let mut iter = reader.partitions_iter().unwrap();
            iter.seek_to_token_within(&summary, probe).unwrap();
            let first = iter
                .next_partition()
                .unwrap()
                .expect("a partition exists at or after target");
            assert_eq!(
                first.key.token.0, probe,
                "bounded-summary seek must land on the exact first token >= target"
            );
        }
        let above_max = dks.last().unwrap().token.0.saturating_add(1);
        let mut iter = reader.partitions_iter().unwrap();
        iter.seek_to_token_within(&summary, above_max).unwrap();
        assert!(
            iter.next_partition().unwrap().is_none(),
            "seek beyond last token parks at EOF"
        );
    }

    /// After `next_partition_header_only` parks the iterator at
    /// the first clustered row, `next_clustered_row` yields rows
    /// one at a time, returning `Ok(None)` at end-of-partition.
    /// Companion to `stream_clustered_rows` for callers that need
    /// fine-grained control over advancement — specifically the
    /// cross-source row merge in
    /// `TableStore::walk_token_range_for_digest`'s multi-source
    /// path, which pulls one row from each source's iterator and
    /// k-way merges by clustering key.
    ///
    /// Calling this on a `PartitionIter` not parked inside a
    /// partition's row section is undefined.
    #[test]
    fn next_clustered_row_yields_rows_one_at_a_time() {
        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"ncr_key".as_slice()));
        let data_bytes = build_data_blob_with_rows(dk.key.as_bytes(), 5);
        let partitions_bytes = build_partition_index(&[(&dk, 0)]);
        let filter_bytes = build_bloom_filter(&[&dk]);
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        let mut iter = reader.partitions_iter().unwrap();
        let (key, _deletion, static_row) = iter.next_partition_header_only().unwrap().unwrap();
        assert_eq!(key, dk);
        assert!(static_row.is_none());

        let mut got = Vec::new();
        while let Some(row) = iter.next_clustered_row().unwrap() {
            got.push(row);
        }
        assert_eq!(got.len(), 5, "should yield exactly the 5 clustered rows");
        // After exhaust, repeated calls should keep returning None
        // — and the iterator should be ready for the next
        // partition (or EOF).
        assert!(iter.next_clustered_row().unwrap().is_none());
    }

    /// `next_partition_header_only` reads the partition header
    /// (key, deletion, static row) and leaves the iterator parked
    /// at the first **clustered** row. `stream_clustered_rows` is
    /// the continuation that walks those rows one at a time. The
    /// two together let a caller process the header (e.g. seed a
    /// `PartitionDigestStream`) BEFORE the rows arrive — which is
    /// what `next_partition_streaming`'s one-shot
    /// `(header, on_row)` API doesn't support since the header
    /// can only be returned after the row callback has consumed
    /// everything.
    ///
    /// Calling `stream_clustered_rows` on a fresh `PartitionIter`
    /// (without a preceding `next_partition_header_only`) is
    /// undefined; the iterator must be parked at the start of a
    /// row sequence inside a partition.
    #[test]
    fn next_partition_header_only_then_stream_clustered_rows_matches_legacy() {
        let header = test_header();
        let dks: Vec<_> = (0..3u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("hsk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob_with_rows(dk.key.as_bytes(), 3));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Baseline via `next_partition`.
        let mut baseline = Vec::new();
        let mut iter = reader.partitions_iter().unwrap();
        while let Some(p) = iter.next_partition().unwrap() {
            baseline.push(p);
        }

        // 2-phase streaming.
        let mut streamed = Vec::new();
        let mut iter = reader.partitions_iter().unwrap();
        while let Some((key, deletion, static_row)) = iter.next_partition_header_only().unwrap() {
            let mut rows = Vec::new();
            iter.stream_clustered_rows(|row| {
                rows.push(row.clone());
                Ok(())
            })
            .unwrap();
            streamed.push((key, deletion, static_row, rows));
        }

        assert_eq!(baseline.len(), streamed.len());
        for (p, (key, deletion, static_row, rows)) in baseline.iter().zip(streamed.iter()) {
            assert_eq!(p.key, *key);
            assert_eq!(p.deletion, *deletion);
            assert_eq!(p.static_row, *static_row);
            assert_eq!(p.rows.len(), rows.len());
            for (a, b) in p.rows.iter().zip(rows.iter()) {
                assert_eq!(**a, *b);
            }
        }
    }

    /// `next_partition_header_only` followed by `next_clustered_row` until
    /// the end yields the SAME clustered rows, in the same order, as the
    /// whole-partition `next_partition` path. This is the intra-partition
    /// streaming primitive that reads a multi-million-row partition one row at
    /// a time, never the whole partition.
    #[test]
    fn header_then_clustered_rows_match_the_whole_partition() {
        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"wide".as_slice()));
        let mut data_bytes = Vec::new();
        let pos = data_bytes.len() as u64;
        // 7 rows so a limit of 3 forces batches of 3, 3, 1.
        data_bytes.extend_from_slice(&build_data_blob_with_rows(dk.key.as_bytes(), 7));
        let partitions_bytes = build_partition_index(&[(&dk, pos)]);
        let filter_bytes = build_bloom_filter(&[&dk]);
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Baseline: the whole partition in one shot.
        let whole = reader
            .partitions_iter()
            .unwrap()
            .next_partition()
            .unwrap()
            .unwrap();

        // Row by row: header_only, then next_clustered_row until the end.
        let mut iter = reader.partitions_iter().unwrap();
        let (key, deletion, static_row) = iter.next_partition_header_only().unwrap().unwrap();
        assert_eq!(key, whole.key);
        assert_eq!(deletion, whole.deletion);
        assert_eq!(static_row, whole.static_row);

        let mut streamed: Vec<crate::types::Row> = Vec::new();
        while let Some(row) = iter.next_clustered_row().unwrap() {
            streamed.push(row);
        }
        assert_eq!(streamed.len(), 7, "the fixture partition holds 7 rows");
        assert!(
            streamed.iter().eq(whole.rows.iter().map(|r| &**r)),
            "rows read one at a time must equal the whole-partition rows"
        );
    }

    /// `next_partition_streaming` yields the same partition
    /// header and same sequence of clustered rows as
    /// `next_partition`. This is the read-side primitive used by
    /// anti-entropy repair to hash a multi-MB partition without
    /// ever holding a full `Partition` in memory: peak working
    /// set during the call is one row at a time.
    #[test]
    fn next_partition_streaming_matches_next_partition() {
        let header = test_header();
        let dks: Vec<_> = (0..3u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("psk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            // build_data_blob_with_rows ensures multiple clustered
            // rows so the streaming callback fires more than once.
            data_bytes.extend_from_slice(&build_data_blob_with_rows(dk.key.as_bytes(), 4));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Baseline: collect via `next_partition`.
        let mut materialised = Vec::new();
        let mut iter = reader.partitions_iter().unwrap();
        while let Some(p) = iter.next_partition().unwrap() {
            materialised.push(p);
        }

        // Streaming: collect via `next_partition_streaming`.
        let mut streamed_headers = Vec::new();
        let mut streamed_rows: Vec<Vec<crate::types::Row>> = Vec::new();
        let mut iter = reader.partitions_iter().unwrap();
        loop {
            let mut my_rows = Vec::new();
            let result = iter
                .next_partition_streaming(|row| {
                    my_rows.push(row.clone());
                    Ok(())
                })
                .unwrap();
            match result {
                Some((key, deletion, static_row)) => {
                    streamed_headers.push((key, deletion, static_row));
                    streamed_rows.push(my_rows);
                }
                None => break,
            }
        }

        assert_eq!(materialised.len(), streamed_headers.len());
        for ((p, (key, deletion, static_row)), rows) in materialised
            .iter()
            .zip(streamed_headers.iter())
            .zip(streamed_rows.iter())
        {
            assert_eq!(p.key, *key);
            assert_eq!(p.deletion, *deletion);
            assert_eq!(p.static_row, *static_row);
            assert_eq!(p.rows.len(), rows.len());
            for (a, b) in p.rows.iter().zip(rows.iter()) {
                assert_eq!(**a, *b);
            }
        }
    }

    /// ADR-020 COUNT(*) fast path: next_partition_count yields the
    /// same partition keys as next_partition, with row_count
    /// matching `partition.rows.len()`. Crucially does NOT decode
    /// any cell payloads — `read_partition_count` advances by
    /// byte-skipping via `skip_row_body`.
    #[test]
    fn next_partition_count_matches_partition_rows_len() {
        let header = test_header();
        let dks: Vec<_> = (0..5u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Reference: full partition iteration with row counts.
        let mut iter_full = reader.partitions_iter().expect("partitions_iter");
        let mut expected: Vec<(_, u64)> = Vec::new();
        while let Some(p) = iter_full.next_partition().expect("next") {
            expected.push((p.key, p.rows.len() as u64));
        }

        // Under test: counts-only iteration.
        let mut iter_counts = reader.partitions_iter().expect("partitions_iter (counts)");
        let mut got: Vec<(_, u64)> = Vec::new();
        while let Some(pc) = iter_counts.next_partition_count().expect("next_count") {
            got.push(pc);
        }

        assert_eq!(got, expected, "count iterator must match full iter");
        // EOF stable.
        assert!(iter_counts.next_partition_count().unwrap().is_none());
        assert!(iter_counts.next_partition_count().unwrap().is_none());
    }

    /// `skip_to_next_partition` advances `pos` past the current
    /// partition WITHOUT decoding it. Combined with `peek_partition_key`
    /// it lets the merger advance duplicate-key sources without
    /// paying any cell decode cost — the cold-cache dominant cost
    /// (see bug-streaming-range-read-perf-50x-floor).
    ///
    /// Verifies:
    ///  - skip advances to the NEXT partition's key (matches what
    ///    a non-skip iteration would yield next).
    ///  - skip-then-skip-...-then-skip eventually reaches EOF cleanly.
    ///  - alternating peek+skip yields the same key sequence as
    ///    pure next_partition iteration.
    #[test]
    fn skip_to_next_partition_advances_without_decode() {
        let header = test_header();
        let dks: Vec<_> = (0..5u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Reference iteration: full next_partition over every partition.
        let mut iter_ref = reader.partitions_iter().unwrap();
        let mut ref_keys = Vec::new();
        while let Some(p) = iter_ref.next_partition().unwrap() {
            ref_keys.push(p.key);
        }
        assert_eq!(ref_keys, dks, "sanity: reference iteration yields all keys");

        // Skip-only iteration: peek+skip the whole file. Must yield
        // the same key sequence (peek before each skip).
        let mut iter = reader.partitions_iter().unwrap();
        let mut skip_keys = Vec::new();
        loop {
            let peeked = iter.peek_partition_key().unwrap();
            let Some(k) = peeked else { break };
            skip_keys.push(k);
            iter.skip_to_next_partition().unwrap();
        }
        assert_eq!(
            skip_keys, dks,
            "peek+skip yields the same key sequence as full iteration"
        );

        // EOF stable: extra peek + skip yields None / no-op.
        assert!(
            iter.peek_partition_key().unwrap().is_none(),
            "peek at EOF returns None"
        );
        iter.skip_to_next_partition()
            .expect("skip at EOF must be a no-op");
        assert!(
            iter.peek_partition_key().unwrap().is_none(),
            "peek at EOF stays None after redundant skip"
        );
    }

    /// `peek_partition_key` returns the same key as the subsequent
    /// `next_partition*` call WITHOUT advancing iterator state.
    /// Critical for the range-merger cold-cache fast-path: priming
    /// the heap with peeked keys is `O(num_sources × header_read)`,
    /// then bodies are decoded only on pop (`O(emitted)`).
    /// Verifies: peek does not advance, repeated peek is idempotent,
    /// peek-then-next yields the same key, and EOF is stable.
    #[test]
    fn peek_partition_key_does_not_advance_iterator() {
        let header = test_header();
        let dks: Vec<_> = (0..4u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        let mut iter = reader.partitions_iter().expect("partitions_iter");
        for expected in &dks {
            let pos_before = iter.pos;
            let peeked1 = iter
                .peek_partition_key()
                .expect("peek1")
                .expect("peek1 some");
            assert_eq!(&peeked1, expected, "peek yields next key");
            assert_eq!(iter.pos, pos_before, "peek must not advance pos");

            // Idempotent: a second peek returns the same key without advancing.
            let peeked2 = iter
                .peek_partition_key()
                .expect("peek2")
                .expect("peek2 some");
            assert_eq!(peeked2, peeked1, "repeated peek is stable");
            assert_eq!(iter.pos, pos_before, "repeated peek must not advance");

            // The full decode now consumes this partition and advances.
            let partition = iter.next_partition().expect("next").expect("partition");
            assert_eq!(&partition.key, expected, "next_partition yields peeked key");
            assert!(iter.pos > pos_before, "next_partition must advance pos");
        }
        // EOF: peek and next both yield None, repeatedly.
        assert!(iter.peek_partition_key().unwrap().is_none(), "peek at EOF");
        assert!(
            iter.peek_partition_key().unwrap().is_none(),
            "peek EOF stable"
        );
        assert!(iter.next_partition().unwrap().is_none(), "next at EOF");
    }

    /// ADR-020 fast COUNT(*) metadata path: next_partition_metadata
    /// yields partitions with the same key + same row count + same
    /// per-row clustering keys as the full path, but with empty
    /// `cells`. Verifies the body-end skip arithmetic stays aligned
    /// across rows.
    #[test]
    fn next_partition_metadata_matches_keys_drops_cells() {
        let header = test_header();
        let dks: Vec<_> = (0..5u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        let mut iter_full = reader.partitions_iter().expect("partitions_iter (full)");
        let mut full = Vec::new();
        while let Some(p) = iter_full.next_partition().expect("next full") {
            full.push(p);
        }

        let mut iter_meta = reader.partitions_iter().expect("partitions_iter (meta)");
        let mut meta = Vec::new();
        while let Some(p) = iter_meta.next_partition_metadata().expect("next meta") {
            meta.push(p);
        }

        assert_eq!(meta.len(), full.len(), "same partition count");
        for (f, m) in full.iter().zip(meta.iter()) {
            assert_eq!(m.key, f.key, "partition key matches");
            assert_eq!(m.rows.len(), f.rows.len(), "row count matches");
            for (fr, mr) in f.rows.iter().zip(m.rows.iter()) {
                assert_eq!(mr.clustering, fr.clustering, "clustering matches");
                assert!(
                    mr.cells.is_empty(),
                    "metadata path must NOT decode cells (got {} cells)",
                    mr.cells.len()
                );
            }
        }
        // EOF stable.
        assert!(iter_meta.next_partition_metadata().unwrap().is_none());
    }

    /// ADR-020 projection-aware decode: `next_partition_projected`
    /// returns the same partition keys + same row count + same
    /// clustering keys as the full path, and the same cells with every
    /// value outside `wanted` elided: liveness metadata is kept, the
    /// value bytes are never read.
    #[test]
    fn next_partition_projected_filters_cells_to_wanted_set() {
        let header = test_header();
        let dks: Vec<_> = (0..3u32)
            .map(|i| DecoratedKey::new(PartitionKey::from(format!("pk{i:02}").as_bytes())))
            .collect();
        let mut data_bytes = Vec::new();
        let mut positions = Vec::new();
        for dk in &dks {
            positions.push(data_bytes.len() as u64);
            data_bytes.extend_from_slice(&build_data_blob(dk.key.as_bytes()));
        }
        let dk_pos: Vec<_> = dks.iter().zip(positions.iter().copied()).collect();
        let partitions_bytes =
            build_partition_index(&dk_pos.iter().map(|(d, p)| (*d, *p)).collect::<Vec<_>>());
        let filter_bytes = build_bloom_filter(&dks.iter().collect::<Vec<_>>());
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();

        // Reference: full partition iteration.
        let mut iter_full = reader.partitions_iter().expect("partitions_iter (full)");
        let mut full = Vec::new();
        while let Some(p) = iter_full.next_partition().expect("next full") {
            full.push(p);
        }

        // Projection: wanted = {0} → only column 0's cell per row.
        let wanted: Vec<u16> = vec![0];
        let mut iter_proj = reader.partitions_iter().expect("partitions_iter (proj)");
        let mut proj = Vec::new();
        while let Some(p) = iter_proj
            .next_partition_projected(&wanted)
            .expect("next projected")
        {
            proj.push(p);
        }

        assert_eq!(proj.len(), full.len(), "same partition count");
        for (f, p) in full.iter().zip(proj.iter()) {
            assert_eq!(p.key, f.key, "key matches");
            assert_eq!(p.rows.len(), f.rows.len(), "row count matches");
            for (fr, pr) in f.rows.iter().zip(p.rows.iter()) {
                assert_eq!(pr.clustering, fr.clustering, "clustering matches");
                let mut expected = crate::types::Row::clone(fr);
                expected.elide_values_outside(&wanted);
                assert_eq!(**pr, expected, "projection elides values outside wanted");
            }
        }

        // Empty projection = every value elided, every cell kept.
        let mut iter_empty = reader.partitions_iter().expect("partitions_iter (empty)");
        let p = iter_empty
            .next_partition_projected(&[])
            .expect("next empty projection")
            .expect("first partition");
        for (r, fr) in p.rows.iter().zip(full[0].rows.iter()) {
            let mut expected = crate::types::Row::clone(fr);
            expected.elide_values_outside(&[]);
            assert_eq!(**r, expected, "empty projection elides every value");
        }
    }

    #[test]
    fn next_partition_projected_accepts_legacy_header_only_partition_at_eof() {
        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"pk-header-only".as_slice()));
        let data_bytes = build_legacy_header_only_partition(b"pk-header-only");
        let partitions_bytes = build_partition_index(&[(&dk, 0)]);
        let filter_bytes = build_bloom_filter(&[&dk]);
        let stats_bytes = build_statistics(header);

        let components = SSTableComponents {
            data: data_bytes,
            partitions: partitions_bytes,
            rows: Vec::new(),
            filter: filter_bytes,
            compression_info: None,
            statistics: stats_bytes,
        };
        let reader = SSTableReader::open(components).unwrap();
        let mut iter = reader.partitions_iter().unwrap();

        let partition = iter
            .next_partition_projected(&[])
            .expect("header-only legacy partition should not error")
            .expect("partition should be returned");

        assert_eq!(partition.key.key.as_bytes(), b"pk-header-only");
        assert!(partition.rows.is_empty());
        assert!(partition.static_row.is_none());
        assert!(iter.next_partition_projected(&[]).unwrap().is_none());
    }

    // ── salvage ──────────────────────────────────────────────────────────────

    /// Build an uncompressed SSTable with `n` partitions × `rows_each` rows.
    /// Returns the components-ready output and the total row count.
    fn build_multi_partition_output(
        n: usize,
        rows_each: usize,
    ) -> (crate::writer::SSTableOutput, usize) {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let mut keys: Vec<DecoratedKey> = (0..n)
            .map(|i| {
                DecoratedKey::new(PartitionKey::from(format!("pk{i}").into_bytes().as_slice()))
            })
            .collect();
        keys.sort_by_key(|k| k.token.0);

        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: None,
                bloom_fp_chance: 0.01,
                chunk_size: 65_536,
                verify_output: true,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            test_header(),
        );
        let mut total_rows = 0;
        for k in &keys {
            let rows: Vec<Row> = (0..rows_each)
                .map(|c| {
                    let ts = 1_000_000 + c as i64;
                    Row {
                        clustering: ((c as i32) + 1).to_be_bytes().to_vec(),
                        cells: vec![(0, CellValue::live(format!("v{c}").into_bytes(), ts))],
                        deletion: DeletionTime::LIVE,
                        primary_key_liveness: LivenessInfo::with_timestamp(ts),
                    }
                })
                .collect();
            total_rows += rows.len();
            writer
                .add_partition(&Partition {
                    key: k.clone(),
                    deletion: DeletionTime::LIVE,
                    static_row: None,
                    rows: rows.into_iter().map(Arc::new).collect(),
                })
                .unwrap();
        }
        (writer.finish().unwrap(), total_rows)
    }

    fn components_from(output: crate::writer::SSTableOutput) -> SSTableComponents<CountingReadAt> {
        SSTableComponents {
            data: CountingReadAt::new(output.data),
            partitions: CountingReadAt::new(output.partitions),
            rows: CountingReadAt::new(output.rows),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        }
    }

    #[test]
    fn salvage_recovers_all_rows_from_healthy_sstable() {
        let (output, total_rows) = build_multi_partition_output(3, 2);
        let reader = SSTableReader::open(components_from(output)).unwrap();

        let (mut rows, mut keys) = (0usize, std::collections::BTreeSet::new());
        let stats = reader
            .salvage(|key, _row, _is_static| {
                rows += 1;
                keys.insert(key.key.as_bytes().to_vec());
            })
            .unwrap();

        assert_eq!(stats.partitions_total, 3);
        assert_eq!(
            stats.partitions_complete, 3,
            "healthy: every partition complete"
        );
        assert_eq!(stats.partitions_partial, 0);
        assert_eq!(stats.partitions_failed, 0);
        assert_eq!(stats.rows_recovered, total_rows as u64);
        assert_eq!(rows, total_rows, "every row reaches the callback");
        assert_eq!(keys.len(), 3, "rows carry their own partition key");
        assert_eq!(stats.walk_stopped, None, "a healthy file is walked to EOF");
    }

    /// Salvage must never error or panic on a truncated Data.db, and must
    /// recover the partitions/rows that are intact before the cut.
    #[test]
    fn salvage_is_resilient_to_truncated_data() {
        let (output, total_rows) = build_multi_partition_output(4, 2);
        let mut data = output.data.clone();
        // Cut the Data.db in half — drops the tail partitions / mid-partition.
        data.truncate(data.len() / 2);
        let components = SSTableComponents {
            data: CountingReadAt::new(data),
            partitions: CountingReadAt::new(output.partitions),
            rows: CountingReadAt::new(output.rows),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        };
        let reader = SSTableReader::open(components).unwrap();

        let mut delivered = 0u64;
        // Must return Ok (never propagate a per-partition failure).
        let stats = reader
            .salvage(|_key, _row, _is_static| delivered += 1)
            .unwrap();

        assert!(stats.rows_recovered > 0, "leading partitions recover");
        assert!(
            stats.rows_recovered < total_rows as u64,
            "truncation loses tail rows: recovered {} of {}",
            stats.rows_recovered,
            total_rows
        );
        assert_eq!(
            stats.rows_recovered, delivered,
            "stats agree with delivered rows"
        );
        assert!(
            stats.walk_stopped.is_some() || stats.first_partial.is_some(),
            "a truncated file says where and why recovery stopped: {stats:?}"
        );
    }

    // -----------------------------------------------------------------------
    // T-011: source checksums (Digest.crc32, CRC.db)
    // -----------------------------------------------------------------------

    /// Build an uncompressed SSTable with one wide partition, wide enough
    /// (with a small `chunk_size`) to span several CRC.db chunks.
    fn build_wide_uncompressed_output(
        chunk_size: usize,
    ) -> (DecoratedKey, crate::writer::SSTableOutput) {
        use crate::types::{DeletionTime, LivenessInfo, Row};
        use crate::writer::{SSTableWriter, WriteOptions};
        use ferrosa_common::CellValue;

        let header = test_header();
        let dk = DecoratedKey::new(PartitionKey::from(b"checksum-target".as_slice()));
        let rows = (0_i32..200)
            .map(|idx| {
                let timestamp = 1_000_000 + i64::from(idx);
                Row {
                    clustering: (idx + 1).to_be_bytes().to_vec(),
                    cells: vec![(
                        0,
                        CellValue::live(format!("checksum-value-{idx:04}").into_bytes(), timestamp),
                    )],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(timestamp),
                }
            })
            .map(Arc::new)
            .collect();
        let partition = Partition {
            key: dk.clone(),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows,
        };
        let mut writer = SSTableWriter::new(
            WriteOptions {
                compression: None,
                bloom_fp_chance: 0.01,
                chunk_size,
                verify_output: true,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            header,
        );
        writer.add_partition(&partition).unwrap();
        let output = writer.finish().unwrap();
        (dk, output)
    }

    fn open_reader_from_output(output: crate::writer::SSTableOutput) -> SSTableReader<Vec<u8>> {
        let components = SSTableComponents {
            data: output.data,
            partitions: output.partitions,
            rows: output.rows,
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        };
        SSTableReader::open(components).unwrap()
    }

    #[test]
    fn checksum_verify_digest_ok_when_loaded_and_matching() {
        let (_dk, output) = build_wide_uncompressed_output(64);
        let digest_bytes = output.digest.clone();
        let mut reader = open_reader_from_output(output);
        reader.load_digest(&digest_bytes).unwrap();
        reader.verify_digest().unwrap();
    }

    #[test]
    fn checksum_verify_digest_ok_and_warns_once_when_not_loaded() {
        let (_dk, output) = build_wide_uncompressed_output(64);
        let reader = open_reader_from_output(output);
        assert!(!reader.digest_missing_warned.load(Ordering::Relaxed));
        reader.verify_digest().unwrap();
        assert!(reader.digest_missing_warned.load(Ordering::Relaxed));
        // A second call must still be Ok -- "not checked", never an error.
        reader.verify_digest().unwrap();
    }

    #[test]
    fn checksum_verify_digest_detects_mismatch() {
        let (_dk, output) = build_wide_uncompressed_output(64);
        let mut reader = open_reader_from_output(output);
        reader.load_digest(b"1").unwrap();
        let err = reader.verify_digest().unwrap_err();
        assert!(
            err.to_string().contains("Digest.crc32 mismatch"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn resident_uncompressed_point_read_avoids_backing_reads_after_verification() {
        let (dk, output) = build_wide_uncompressed_output(512);
        let crc = output.crc.clone().unwrap();
        let data = CountingReadAt::new(output.data);
        let probe = data.clone();
        let mut reader = SSTableReader::open(SSTableComponents {
            data,
            partitions: CountingReadAt::new(output.partitions),
            rows: CountingReadAt::new(output.rows),
            filter: output.filter,
            compression_info: output.compression_info,
            statistics: output.statistics,
        })
        .unwrap();
        reader.load_crc_table(&crc).unwrap();
        let native = crate::resident_cache::ResidentCache::new(256 * 1024).unwrap();
        reader.verified_uncompressed_chunks.resident = Some(native.handle());
        let first = reader.get_partition_limited_rows(&dk, 1).unwrap().unwrap();
        let before = probe.bytes_read();
        let next = reader.get_partition_limited_rows(&dk, 1).unwrap().unwrap();
        assert_eq!(first.rows[0].clustering, next.rows[0].clustering);
        assert_eq!(probe.bytes_read(), before);
        assert!(native.stats().loads > 0);
        assert!(native.stats().hits > 0);
    }

    #[test]
    fn checksum_read_verifies_uncompressed_chunks_when_crc_table_loaded() {
        let (dk, output) = build_wide_uncompressed_output(64);
        let crc_bytes = output.crc.clone().expect("uncompressed table has CRC.db");
        let mut reader = open_reader_from_output(output);
        reader.load_crc_table(&crc_bytes).unwrap();
        let partition = reader.get_partition(&dk).unwrap().expect("partition");
        assert_eq!(partition.rows.len(), 200);
    }

    #[test]
    fn checksum_flipped_bit_in_data_db_returns_chunk_offset_error() {
        let (dk, output) = build_wide_uncompressed_output(64);
        let crc_bytes = output.crc.clone().expect("uncompressed table has CRC.db");
        assert!(
            output.data.len() > 128,
            "test needs several CRC.db chunks, got {} bytes",
            output.data.len()
        );

        let flip_offset = 100usize;
        let mut flipped = output;
        flipped.data[flip_offset] ^= 0x01;

        let mut reader = open_reader_from_output(flipped);
        reader.load_crc_table(&crc_bytes).unwrap();

        let err = reader
            .get_partition(&dk)
            .expect_err("a flipped byte must fail CRC.db verification");
        let msg = err.to_string();
        let expected_chunk_offset = (flip_offset / 64) * 64;
        assert!(
            msg.contains(&format!("offset {expected_chunk_offset}:")),
            "error must name the failing chunk's byte offset ({expected_chunk_offset}): {msg}"
        );
    }

    #[test]
    fn checksum_missing_crc_table_reads_unchecked_and_warns_once() {
        let (dk, output) = build_wide_uncompressed_output(64);
        let reader = open_reader_from_output(output);
        assert!(!reader.crc_missing_warned.load(Ordering::Relaxed));
        let partition = reader
            .get_partition(&dk)
            .unwrap()
            .expect("old SSTable without CRC.db must still read");
        assert_eq!(partition.rows.len(), 200);
        assert!(reader.crc_missing_warned.load(Ordering::Relaxed));
        // A second read must stay Ok -- logged once, not once per read.
        reader.get_partition(&dk).unwrap();
    }

    #[test]
    fn checksum_load_crc_table_rejects_compressed_table() {
        use crate::compression::Compression;
        use crate::writer::{SSTableWriter, WriteOptions};

        let header = test_header();
        let writer = SSTableWriter::new(
            WriteOptions {
                compression: Some(Compression::Lz4),
                bloom_fp_chance: 0.01,
                chunk_size: 4096,
                verify_output: true,
                format: Default::default(),
                output_cache: crate::writer::OutputCache::Plain,
            },
            header,
        );
        let output = writer.finish().unwrap();
        assert!(output.crc.is_none(), "compressed tables have no CRC.db");
        let mut reader = open_reader_from_output(output);
        assert!(reader.load_crc_table(&[0, 0, 0, 1]).is_err());
    }
}

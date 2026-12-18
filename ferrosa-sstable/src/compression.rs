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

//! Last revised: 2026-12-15
//! Last changed: reads and writes Cassandra Snappy/Deflate chunks; accepts compaction's trailing empty chunk.
//! Correctness: Cursor parity, corruption, ordinal-remap and bounded-decode tests;
//! real Cassandra 5.0 Snappy, Deflate and compacted-LZ4 fixtures.

//!
//! Compression and CompressionInfo for SSTable data chunks.
//!
//! SSTable data is stored in compressed chunks (default 16KB uncompressed).
//! Chunks are position-based — every N uncompressed bytes, regardless of
//! partition boundaries.
//!
//! Supported algorithms:
//! - **LZ4** (`lz4_flex`): Default. Fast compression/decompression.
//! - **Zstd** (`zstd`): Better ratio, slightly slower.
//! - **None**: Uncompressed. Uses CRC.db instead of CompressionInfo.db.
//! - **Snappy** (`snap`) and **Deflate** (`flate2`): Cassandra's
//!   `SnappyCompressor` / `DeflateCompressor`, read and written in BTI files.
//!   `fnf` frames cannot name them.
//!
//! # CompressionInfo Format
//!
//! See `specs/sstable.md` § Compression Info for the full byte-level format.
//! Key fields: compressor name (Java UTF-8), chunk length, data length,
//! chunk offsets (i64 array).
//!
//! Reference: `org.apache.cassandra.io.compress.CompressionMetadata`

use std::cell::RefCell;

use ferrosa_common::{Error, Result};
use zstd::stream::raw::Operation;
use zstd::zstd_safe::{InBuffer, OutBuffer};

/// Compression algorithm selection.
#[derive(Debug, Clone, PartialEq)]
pub enum Compression {
    /// No compression. CRC.db written instead of CompressionInfo.db.
    None,
    /// LZ4 compression (default in Cassandra).
    Lz4,
    /// Zstd compression with configurable level.
    Zstd { level: i32 },
    /// Cassandra's `SnappyCompressor`: each chunk is one raw Snappy block
    /// (no framing). BTI only: no `fnf` frame header flag names it.
    Snappy,
    /// Cassandra's `DeflateCompressor`: each chunk is one zlib stream
    /// (`java.util.zip.Deflater` with its default header and level). BTI
    /// only, like [`Compression::Snappy`].
    Deflate,
}

thread_local! {
    static ZSTD_DCTX: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
    /// A per-thread, lazily-created zstd compression context, reused across
    /// `compress_into` calls at the same level.
    ///
    /// `compress_into` drives `zstd_safe::CCtx` directly through the same
    /// `compress_stream`/`end_stream` calls `zstd::encode_all` makes
    /// underneath its `Write`-based `Encoder` (see the comment in
    /// `compress_into` below for why the higher-level wrappers — both the
    /// streaming `Encoder` and the one-shot `bulk::Compressor` — don't fit).
    /// Reusing one `CCtx` per thread here, instead of creating one inside
    /// `compress_into`, is what makes the pump's chunk-compression loop
    /// allocation-free after its first call (T-036, bounded-ring rule): the
    /// `compression_pool()` rayon threads each warm their own slot once and
    /// reuse it for every later chunk. It is only rebuilt when the
    /// requested level changes, which does not happen mid-table.
    static ZSTD_CCTX: RefCell<Option<(i32, zstd::zstd_safe::CCtx<'static>)>> =
        const { RefCell::new(None) };

    /// Per-thread, lazily-created LZ4 match-finding hash tables, reused
    /// across `compress_into` calls (T-038, forge t_8b85877d).
    ///
    /// `lz4_flex` 0.11's public `block::compress_into` allocated a fresh
    /// boxed hash table (`HashTable4KU16` or `HashTable4K`) on every call —
    /// documented as an unavoidable-at-that-version cost in
    /// `tests/compress_into_alloc.rs`. 0.14 added
    /// `block::compress_into_with_table`, which takes a caller-owned
    /// `CompressTable` and only `clear()`s it (an in-place `fill(0)`, not a
    /// realloc) on each call. This crate now depends on 0.14 for exactly
    /// this API.
    ///
    /// Two tables are kept, not one, because which hash function `lz4_flex`
    /// uses is not just a performance choice: `Small` (`HashTable4KU16`,
    /// 16-bit entries) hashes 4 bytes at a time, `Large` (`HashTable4K`,
    /// 32-bit entries) hashes a full register's worth — different
    /// candidates, different matches, different compressed bytes for the
    /// same input, even though both decode correctly. `compress`/
    /// `compress_prepend_size` (what the frozen oracle in `tests/oracle.rs`
    /// exercises) pick between them **per call**, purely on
    /// `input.len() < u16::MAX`. `compress_into_with_table` instead
    /// transparently upgrades a `Small` table to `Large` the first time it
    /// sees a large input and never downgrades it back — fine for a single
    /// long-lived table, but wrong here: a compressed table's chunks are
    /// almost all `chunk_size` bytes with one shorter final chunk, and if
    /// `chunk_size >= 65535` the full chunks would permanently upgrade a
    /// single shared table to `Large`, so the final, shorter chunk would
    /// then hash with `Large` where the oracle's `compress` would have used
    /// `Small` for that specific call — a byte mismatch (P1) for exactly the
    /// one table shape (`chunk_size` at or above 64 KiB) most likely to
    /// matter, since Cassandra's own default chunk length is 65536.
    /// Keeping both tables and picking per call by the same
    /// `len < u16::MAX` test the oracle uses reproduces its choice exactly,
    /// call for call, while still allocating each table's backing `Box`
    /// only once.
    static LZ4_TABLES: RefCell<Option<Lz4Tables>> = const { RefCell::new(None) };

    /// Per-thread Snappy encoder, reused so its hash table is allocated once
    /// per compression thread rather than once per chunk.
    static SNAPPY_ENCODER: RefCell<Option<snap::raw::Encoder>> = const { RefCell::new(None) };

    /// Per-thread zlib stream at Cassandra's `Deflater` default level, `reset`
    /// before each chunk so each chunk is an independent stream.
    static DEFLATE_STREAM: RefCell<Option<flate2::Compress>> = const { RefCell::new(None) };
}

/// Upper bound on a zlib stream for `len` input bytes. zlib's own
/// `compressBound` is `len + len/4096 + len/16384 + len/2^25 + 13`, wrapper
/// included; the extra `5 * (len / 16383 + 1)` covers an encoder that falls
/// back to stored blocks of at most 16 KiB (5 header bytes each) plus the
/// 2-byte header and 4-byte Adler-32 trailer.
fn deflate_bound(len: usize) -> usize {
    len + (len >> 12) + (len >> 14) + (len >> 25) + 13 + 6 + 5 * (len / 16_383 + 1)
}

/// One zlib stream for `src` into `dst`; fails rather than truncating.
fn compress_deflate_into(src: &[u8], dst: &mut [u8]) -> Result<usize> {
    DEFLATE_STREAM.with(|cell| {
        let mut slot = cell.borrow_mut();
        let stream =
            slot.get_or_insert_with(|| flate2::Compress::new(flate2::Compression::default(), true));
        stream.reset();
        let status = stream
            .compress(src, dst, flate2::FlushCompress::Finish)
            .map_err(|e| Error::InvalidData(format!("Deflate compression failed: {e}")))?;
        if status != flate2::Status::StreamEnd || stream.total_in() != src.len() as u64 {
            return Err(Error::InvalidData(format!(
                "Deflate compression of {} bytes did not finish within {} output bytes",
                src.len(),
                dst.len()
            )));
        }
        Ok(stream.total_out() as usize)
    })
}

/// One raw Snappy block for `src` into `dst`.
fn compress_snappy_into(src: &[u8], dst: &mut [u8]) -> Result<usize> {
    SNAPPY_ENCODER.with(|cell| {
        let mut slot = cell.borrow_mut();
        slot.get_or_insert_with(snap::raw::Encoder::new)
            .compress(src, dst)
            .map_err(|e| Error::InvalidData(format!("Snappy compression failed: {e}")))
    })
}

/// The two reusable LZ4 hash tables described on [`LZ4_TABLES`]. `small` is
/// always the `CompressTable::Small` variant and `large` always `Large` —
/// each is fed only inputs on its own side of the `u16::MAX` threshold, so
/// neither ever hits `compress_into_with_table`'s internal auto-upgrade
/// branch (which would otherwise replace `small` with a freshly allocated
/// `Large` table the first time a big chunk arrived).
struct Lz4Tables {
    small: lz4_flex::block::CompressTable,
    large: lz4_flex::block::CompressTable,
}

impl Lz4Tables {
    fn new() -> Self {
        Self {
            small: lz4_flex::block::CompressTable::small(),
            large: lz4_flex::block::CompressTable::large(),
        }
    }

    /// The table matching `compress`/`compress_prepend_size`'s own per-call
    /// selection for an input of this length (no external dictionary, so the
    /// threshold is exactly `len < u16::MAX`).
    fn for_len(&mut self, len: usize) -> &mut lz4_flex::block::CompressTable {
        if len < u16::MAX as usize {
            &mut self.small
        } else {
            &mut self.large
        }
    }
}

/// Converts a `zstd_safe` error code into a `ferrosa_common::Error`.
fn zstd_error(code: usize) -> Error {
    Error::Io(std::io::Error::other(zstd::zstd_safe::get_error_name(code)))
}

impl Compression {
    /// Default chunk size matching Cassandra's DEFAULT_CHUNK_LENGTH.
    pub const DEFAULT_CHUNK_SIZE: usize = 16384;

    /// Worst-case number of bytes `compress_into` can write for `len` input
    /// bytes.
    ///
    /// Callers (the write pump's `ChunkCompressor`, T-038) preallocate `dst`
    /// at this size once, at open, and reuse it for every chunk — the bound
    /// must never depend on anything but `len`.
    pub fn compress_bound(&self, len: usize) -> usize {
        match self {
            Compression::None => len,
            Compression::Lz4 => {
                // `compress_into` below prepends a 4-byte little-endian
                // uncompressed length, matching `compress_prepend_size`'s
                // on-disk format (`lz4_flex::decompress_size_prepended`
                // expects exactly this layout).
                4 + lz4_flex::block::get_maximum_output_size(len)
            }
            Compression::Zstd { .. } => zstd::zstd_safe::compress_bound(len),
            Compression::Snappy => snap::raw::max_compress_len(len),
            Compression::Deflate => deflate_bound(len),
        }
    }

    /// Compress `src` into caller-owned `dst`, writing no more than
    /// `dst.len()` bytes, and returning the number of bytes written.
    ///
    /// `dst` must be at least `compress_bound(src.len())` bytes; if it is
    /// smaller this returns `Err` without writing anything into `dst` —
    /// never a truncated payload, and never a panic.
    ///
    /// The bytes written are byte-identical to `compress(src)` for every
    /// codec (proved by the `compress_into_matches_compress_*` tests), so a
    /// reader written against `decompress` cannot tell which path produced
    /// the file.
    pub fn compress_into(&self, src: &[u8], dst: &mut [u8]) -> Result<usize> {
        let bound = self.compress_bound(src.len());
        if dst.len() < bound {
            return Err(Error::InvalidData(format!(
                "compress_into: dst is {} bytes, need at least {bound} for {} input bytes",
                dst.len(),
                src.len()
            )));
        }
        match self {
            Compression::None => {
                dst[..src.len()].copy_from_slice(src);
                Ok(src.len())
            }
            Compression::Lz4 => {
                dst[..4].copy_from_slice(&(src.len() as u32).to_le_bytes());
                let written = LZ4_TABLES
                    .with(|cell| {
                        let mut slot = cell.borrow_mut();
                        let tables = slot.get_or_insert_with(Lz4Tables::new);
                        let table = tables.for_len(src.len());
                        lz4_flex::block::compress_into_with_table(src, &mut dst[4..], table)
                    })
                    .map_err(|e| Error::InvalidData(format!("LZ4 compression failed: {e}")))?;
                Ok(4 + written)
            }
            Compression::Zstd { level } => {
                // `zstd::bulk::Compressor::compress_to_buffer`
                // (`ZSTD_compress2`) looks like the obvious into-buffer API
                // here, but it always hands zstd the *whole* input in one
                // call with immediate `ZSTD_e_end`. zstd auto-pledges the
                // exact input length for that pattern and picks a
                // size-tuned frame header and window, which differs from
                // what `compress` (`zstd::encode_all`) produces: it streams
                // through an `io::Write`, so its `write`/`finish` calls
                // never hand zstd the full, known-length buffer in a single
                // `e_end` call, and it never pledges a size. The two paths
                // are not byte-identical (confirmed empirically: the bulk
                // API's frame header differs by input size). The streaming
                // `write::Encoder` wrapper does match `compress` exactly,
                // since it is what `compress` itself uses — but it owns a
                // 32 KiB `Vec` that it allocates fresh per encoder, with no
                // way to reclaim and reuse that allocation across calls.
                //
                // So: drive `zstd_safe::CCtx` with the same two calls
                // `encode_all` makes below it — `compress_stream`
                // (`ZSTD_e_continue`) until `src` is consumed, then
                // `end_stream` (`ZSTD_e_end`) until the frame is closed —
                // straight into the caller's `dst`. This is the same
                // sequence, on the same reused context, with no
                // intermediate buffer at all, so it is both allocation-free
                // after warm-up and byte-identical to `compress`
                // (`compress_into_matches_compress_zstd`).
                let level = *level;
                ZSTD_CCTX.with(|cell| {
                    let mut slot = cell.borrow_mut();
                    let needs_new = !matches!(&*slot, Some((cached, _)) if *cached == level);
                    if needs_new {
                        let mut cctx = zstd::zstd_safe::CCtx::create();
                        cctx.set_parameter(zstd::zstd_safe::CParameter::CompressionLevel(level))
                            .map_err(zstd_error)?;
                        *slot = Some((level, cctx));
                    }
                    let (_, cctx) = slot
                        .as_mut()
                        .expect("populated by the `needs_new` branch above");

                    let mut encoder = zstd::stream::raw::Encoder::with_context(cctx);
                    let mut input = InBuffer::around(src);
                    let mut output = OutBuffer::around(dst);

                    // `Operation::run` (`compress_stream`) is not required
                    // to consume all of `input` in one call even when
                    // `output` has room, so loop until it has.
                    while input.pos < input.src.len() {
                        encoder.run(&mut input, &mut output).map_err(Error::Io)?;
                    }
                    // `finish` (`end_stream`) returns how many bytes are
                    // still owed (footer/checksum); keep calling until 0.
                    loop {
                        let remaining = encoder.finish(&mut output, true).map_err(Error::Io)?;
                        if remaining == 0 {
                            break;
                        }
                    }

                    Ok(output.pos())
                })
            }
            Compression::Snappy => compress_snappy_into(src, dst),
            Compression::Deflate => compress_deflate_into(src, dst),
        }
    }

    /// Compress a block of data.
    pub fn compress(&self, data: &[u8]) -> Result<Vec<u8>> {
        match self {
            Compression::None => Ok(data.to_vec()),
            Compression::Lz4 => Ok(lz4_flex::compress_prepend_size(data)),
            Compression::Zstd { level } => zstd::encode_all(data, *level).map_err(Error::Io),
            Compression::Snappy | Compression::Deflate => {
                let mut out = vec![0u8; self.compress_bound(data.len())];
                let written = self.compress_into(data, &mut out)?;
                out.truncate(written);
                Ok(out)
            }
        }
    }

    /// Decompress a block of data.
    pub fn decompress(&self, data: &[u8], uncompressed_len: usize) -> Result<Vec<u8>> {
        let mut out = vec![0u8; uncompressed_len];
        let written = self.decompress_into(data, &mut out)?;
        out.truncate(written);
        Ok(out)
    }

    /// Decode into bounded caller-owned storage. Malformed or oversized frames
    /// fail instead of expanding a buffer from a wire-declared size.
    pub fn decompress_into(&self, data: &[u8], dst: &mut [u8]) -> Result<usize> {
        match self {
            Self::None => {
                if data.len() > dst.len() {
                    return Err(Error::InvalidData(
                        "decompression destination too small".into(),
                    ));
                }
                dst[..data.len()].copy_from_slice(data);
                Ok(data.len())
            }
            Self::Lz4 => {
                let prefix = data
                    .get(..4)
                    .ok_or_else(|| Error::InvalidData("truncated LZ4 prefix".into()))?;
                let len = u32::from_le_bytes(prefix.try_into().expect("four bytes")) as usize;
                if len > dst.len() {
                    return Err(Error::InvalidData(
                        "LZ4 declared length exceeds destination".into(),
                    ));
                }
                let n = lz4_flex::block::decompress_into(&data[4..], &mut dst[..len])
                    .map_err(|e| Error::InvalidData(format!("LZ4 decompression failed: {e}")))?;
                if n != len {
                    return Err(Error::InvalidData("LZ4 declared length mismatch".into()));
                }
                Ok(n)
            }
            Self::Zstd { .. } => ZSTD_DCTX.with(|slot| {
                let mut slot = slot.borrow_mut();
                if slot.is_none() {
                    *slot = Some(zstd::bulk::Decompressor::new()?);
                }
                slot.as_mut()
                    .expect("initialized decoder")
                    .decompress_to_buffer(data, dst)
                    .map_err(Error::Io)
            }),
            Self::Snappy => decompress_snappy_into(data, dst),
            Self::Deflate => decompress_deflate_into(data, dst),
        }
    }

    /// Returns the compressor name as stored in CompressionInfo.db.
    pub fn compressor_name(&self) -> Option<&str> {
        match self {
            Compression::None => None,
            Compression::Lz4 => Some("LZ4Compressor"),
            Compression::Zstd { .. } => Some("ZstdCompressor"),
            Compression::Snappy => Some("SnappyCompressor"),
            Compression::Deflate => Some("DeflateCompressor"),
        }
    }

    /// Parse a compressor name from CompressionInfo.db.
    pub fn from_compressor_name(name: &str) -> Result<Self> {
        match name {
            "LZ4Compressor" => Ok(Compression::Lz4),
            "ZstdCompressor" => Ok(Compression::Zstd { level: 3 }),
            "SnappyCompressor" => Ok(Compression::Snappy),
            "DeflateCompressor" => Ok(Compression::Deflate),
            other => Err(Error::UnsupportedCompression(other.into())),
        }
    }
}

/// Decode one raw Snappy block into `dst`. The block's declared length is
/// checked against `dst` before anything is written, so a corrupt or hostile
/// header cannot size a buffer.
fn decompress_snappy_into(data: &[u8], dst: &mut [u8]) -> Result<usize> {
    let declared = snap::raw::decompress_len(data)
        .map_err(|e| Error::InvalidData(format!("Snappy header unreadable: {e}")))?;
    if declared > dst.len() {
        return Err(Error::InvalidData(format!(
            "Snappy block declares {declared} bytes, destination holds {}",
            dst.len()
        )));
    }
    snap::raw::Decoder::new()
        .decompress(data, &mut dst[..declared])
        .map_err(|e| Error::InvalidData(format!("Snappy decompression failed: {e}")))
}

/// Decode one zlib stream (Cassandra's `DeflateCompressor` chunk) into `dst`.
/// The stream must end inside `dst`: one that still has output when `dst` is
/// full is refused rather than truncated.
fn decompress_deflate_into(data: &[u8], dst: &mut [u8]) -> Result<usize> {
    let mut inflater = flate2::Decompress::new(true);
    let status = inflater
        .decompress(data, dst, flate2::FlushDecompress::Finish)
        .map_err(|e| Error::InvalidData(format!("Deflate decompression failed: {e}")))?;
    if status != flate2::Status::StreamEnd {
        return Err(Error::InvalidData(format!(
            "Deflate stream did not end within {} bytes ({status:?})",
            dst.len()
        )));
    }
    usize::try_from(inflater.total_out())
        .map_err(|_| Error::InvalidData("Deflate output length overflows usize".into()))
}

/// Parsed CompressionInfo.db metadata.
#[derive(Debug, Clone)]
pub struct CompressionInfo {
    /// Compression algorithm.
    pub compression: Compression,
    /// Uncompressed chunk size in bytes.
    pub chunk_length: usize,
    /// Maximum compressed chunk size.
    pub max_compressed_size: usize,
    /// Total uncompressed data length.
    pub data_length: u64,
    /// File offset of each compressed chunk in Data.db.
    pub chunk_offsets: Vec<u64>,
}

impl CompressionInfo {
    /// Read CompressionInfo from a byte buffer.
    ///
    /// Counts and lengths are validated before conversion or allocation. In
    /// particular, the offset vector is allocated only after its encoded byte
    /// extent has been checked against the remaining input.
    pub fn read(data: &[u8]) -> Result<Self> {
        let mut pos = 0;

        // Compressor name: Java UTF-8 (u16 len + bytes)
        let name_len = usize::from(u16::from_be_bytes(take_array::<2>(
            data,
            &mut pos,
            "compressor name length",
        )?));
        let name_bytes = take_bytes(data, &mut pos, name_len, "compressor name")?;
        let name = std::str::from_utf8(name_bytes)
            .map_err(|e| Error::InvalidFormat(format!("invalid compressor name UTF-8: {e}")))?;
        let compression = Compression::from_compressor_name(name)?;

        // Option count: i32
        let option_count = i32::from_be_bytes(take_array::<4>(data, &mut pos, "option count")?);
        let option_count = usize::try_from(option_count)
            .map_err(|_| Error::InvalidFormat("negative compression option count".into()))?;
        let min_option_bytes = option_count.checked_mul(4).ok_or_else(|| {
            Error::InvalidFormat("compression option count overflows size".into())
        })?;
        if min_option_bytes > data.len().saturating_sub(pos) {
            return Err(Error::InvalidFormat(
                "compression option count exceeds remaining input".into(),
            ));
        }

        // Skip options (key-value pairs, each Java UTF-8)
        for _ in 0..option_count {
            for _ in 0..2 {
                let len = usize::from(u16::from_be_bytes(take_array::<2>(
                    data,
                    &mut pos,
                    "option length",
                )?));
                take_bytes(data, &mut pos, len, "option value")?;
            }
        }

        // Chunk length: i32
        let chunk_length = i32::from_be_bytes(take_array::<4>(data, &mut pos, "chunk length")?);
        let chunk_length = usize::try_from(chunk_length)
            .ok()
            .filter(|&length| length > 0)
            .ok_or_else(|| Error::InvalidFormat("chunk length must be positive".into()))?;

        // Max compressed size: i32
        let max_compressed_size =
            i32::from_be_bytes(take_array::<4>(data, &mut pos, "max compressed size")?);
        let max_compressed_size = usize::try_from(max_compressed_size)
            .map_err(|_| Error::InvalidFormat("negative max compressed size".into()))?;

        // Data length: i64
        let data_length = i64::from_be_bytes(take_array::<8>(data, &mut pos, "data length")?);
        let data_length = u64::try_from(data_length)
            .map_err(|_| Error::InvalidFormat("negative data length".into()))?;

        // Chunk count: i32
        let chunk_count = i32::from_be_bytes(take_array::<4>(data, &mut pos, "chunk count")?);
        let chunk_count = usize::try_from(chunk_count)
            .map_err(|_| Error::InvalidFormat("negative chunk count".into()))?;

        // Chunk offsets: i64[chunk_count]
        let offset_bytes = chunk_count
            .checked_mul(std::mem::size_of::<i64>())
            .ok_or_else(|| Error::InvalidFormat("chunk offset count overflows size".into()))?;
        if offset_bytes > data.len().saturating_sub(pos) {
            return Err(Error::InvalidFormat(
                "chunk offset count exceeds remaining input".into(),
            ));
        }
        let chunk_length_u64 = chunk_length as u64;
        let expected_chunk_count = data_length / chunk_length_u64
            + if data_length % chunk_length_u64 == 0 {
                0
            } else {
                1
            };
        // Cassandra's compaction writer ends with one extra, empty chunk (a
        // bare CRC32 of nothing); its own reader never addresses it, because
        // chunks are found by position. Accept exactly that one extra offset
        // and keep it, so the last data chunk's extent still ends where the
        // writer ended it. `data_chunk_count` excludes it.
        let data_chunks = usize::try_from(expected_chunk_count).ok();
        if data_chunks != Some(chunk_count) && data_chunks.map(|n| n + 1) != Some(chunk_count) {
            return Err(Error::InvalidFormat(
                "chunk count does not match data length and chunk length".into(),
            ));
        }

        let mut chunk_offsets = Vec::with_capacity(chunk_count);
        for _ in 0..chunk_count {
            let offset = i64::from_be_bytes(take_array::<8>(data, &mut pos, "chunk offset")?);
            let offset = u64::try_from(offset)
                .map_err(|_| Error::InvalidFormat("negative chunk offset".into()))?;
            chunk_offsets.push(offset);
        }
        if chunk_offsets.first().is_some_and(|&offset| offset != 0)
            || chunk_offsets.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(Error::InvalidFormat(
                "chunk offsets must start at zero and increase strictly".into(),
            ));
        }

        Ok(CompressionInfo {
            compression,
            chunk_length,
            max_compressed_size,
            data_length,
            chunk_offsets,
        })
    }

    /// Chunks that hold data: `data_length / chunk_length`, rounded up. Equal
    /// to `chunk_offsets.len()` except for a Cassandra compaction output,
    /// whose last offset starts an empty chunk no read addresses.
    pub fn data_chunk_count(&self) -> usize {
        let chunk_length = self.chunk_length.max(1) as u64;
        let chunks = self.data_length.div_ceil(chunk_length);
        usize::try_from(chunks)
            .unwrap_or(usize::MAX)
            .min(self.chunk_offsets.len())
    }

    /// Write CompressionInfo to a byte buffer.
    pub fn write(&self) -> Result<Vec<u8>> {
        let name = self.compression.compressor_name().ok_or_else(|| {
            Error::InvalidData("cannot write CompressionInfo for Compression::None".into())
        })?;
        let mut buf = write_compression_info_header(
            name,
            self.chunk_length,
            self.max_compressed_size,
            self.data_length,
            self.chunk_offsets.len() as u32,
        );
        for &offset in &self.chunk_offsets {
            buf.extend_from_slice(&(offset as i64).to_be_bytes());
        }
        Ok(buf)
    }
}

fn take_bytes<'a>(data: &'a [u8], pos: &mut usize, len: usize, field: &str) -> Result<&'a [u8]> {
    let end = (*pos)
        .checked_add(len)
        .ok_or_else(|| Error::InvalidFormat(format!("{field} length overflows size")))?;
    let bytes = data
        .get(*pos..end)
        .ok_or_else(|| Error::InvalidFormat(format!("truncated {field}")))?;
    *pos = end;
    Ok(bytes)
}

fn take_array<const N: usize>(data: &[u8], pos: &mut usize, field: &str) -> Result<[u8; N]> {
    take_bytes(data, pos, N, field)?
        .try_into()
        .map_err(|_| Error::InvalidFormat(format!("truncated {field}")))
}

/// Everything in `CompressionInfo.db` before the offset list: compressor
/// name, a zero option count, `chunk_length`, and the three fields
/// [`CompressionInfo::write`] fills in only once every chunk has been seen —
/// `max_compressed_size`, `data_length`, `chunk_count`.
///
/// Factored out of [`CompressionInfo::write`] so T-038's `ChunkCompressor`
/// (`writer.rs`) can build the exact same header bytes twice — once as an
/// all-zero placeholder at open (reserving the pump's held-back first block),
/// once patched with the real values at `finish` — using this one function
/// both times, so the two calls can never drift into different byte layouts
/// (architecture.md § Bounded-ring rule, "Chunk offsets stream out").
pub(crate) fn write_compression_info_header(
    compressor_name: &str,
    chunk_length: usize,
    max_compressed_size: usize,
    data_length: u64,
    chunk_count: u32,
) -> Vec<u8> {
    let mut buf = Vec::with_capacity(2 + compressor_name.len() + 4 + 4 + 4 + 8 + 4);
    buf.extend_from_slice(&(compressor_name.len() as u16).to_be_bytes());
    buf.extend_from_slice(compressor_name.as_bytes());
    buf.extend_from_slice(&0i32.to_be_bytes()); // option count
    buf.extend_from_slice(&(chunk_length as i32).to_be_bytes());
    buf.extend_from_slice(&(max_compressed_size as i32).to_be_bytes());
    buf.extend_from_slice(&(data_length as i64).to_be_bytes());
    buf.extend_from_slice(&(chunk_count as i32).to_be_bytes());
    buf
}

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;

    #[test]
    fn zstd_compress_into_discards_abandoned_stream() {
        let level = 3;
        ZSTD_CCTX.with(|cell| {
            let mut context = zstd::zstd_safe::CCtx::create();
            context
                .set_parameter(zstd::zstd_safe::CParameter::CompressionLevel(level))
                .unwrap();
            {
                let mut encoder = zstd::stream::raw::Encoder::with_context(&mut context);
                let mut input = InBuffer::around(b"previous request's private data");
                let mut buffer = [0; 1024];
                let mut output = OutBuffer::around(&mut buffer[..]);
                encoder.run(&mut input, &mut output).unwrap();
                assert_eq!(input.pos, input.src.len());
                // Drop without finish, as on an interrupted compression operation.
            }
            *cell.borrow_mut() = Some((level, context));
        });

        let compression = Compression::Zstd { level };
        let data = b"next request";
        let mut compressed = vec![0; compression.compress_bound(data.len())];
        let written = compression.compress_into(data, &mut compressed).unwrap();
        let decoded = compression
            .decompress(&compressed[..written], data.len())
            .unwrap();
        assert_eq!(decoded, data);
    }

    // --- Compression round-trip ---

    #[test]
    fn lz4_round_trip() {
        let data = b"hello world hello world hello world";
        let compression = Compression::Lz4;
        let compressed = compression.compress(data).unwrap();
        let decompressed = compression.decompress(&compressed, data.len()).unwrap();
        assert_eq!(decompressed, data);
    }

    // --- Bounded decompression: enforce caller-provided output limits ---

    /// decompress takes uncompressed_len and must treat it as a limit, not a hint:
    /// the same rule decompress_into documents ("Malformed or oversized frames fail
    /// instead of expanding a buffer from a wire-declared size") and the same check
    /// reader.rs performs by hand on the LZ4 prefix before it calls decompress_into.
    ///
    /// Mismatch is deliberately small (11 vs 4) so the failure cannot be an OOM: even a
    /// buggy decoder allocates 11 bytes here.
    #[test]
    fn decompress_refuses_a_payload_that_declares_more_than_the_caller_allowed() {
        let compression = Compression::Lz4;
        let data = b"hello world";
        let compressed = compression.compress(data).unwrap();

        // Prove the fixture is well formed: LZ4 prepends a little-endian u32 size, and it
        // really does declare 11. Without this a corrupt frame could look like a bound failure.
        assert_eq!(
            u32::from_le_bytes([compressed[0], compressed[1], compressed[2], compressed[3]]),
            11,
            "the LZ4 prefix must declare the 11-byte payload"
        );

        // Positive control: a truthful limit still decodes, so a pass below cannot be the
        // decoder being broken in general.
        let decoded = compression.decompress(&compressed, data.len()).unwrap();
        assert_eq!(
            decoded, data,
            "a limit equal to the real length must decode"
        );

        // The contract: 4 bytes of room may not yield 11 bytes of output — neither as a
        // successful over-long result nor as a silent truncation.
        match compression.decompress(&compressed, 4) {
            Ok(decoded) => panic!(
                "a payload declaring 11 bytes satisfied a 4-byte limit: returned {} byte(s): {:?}",
                decoded.len(),
                String::from_utf8_lossy(&decoded)
            ),
            Err(ref err_k) if matches!(err_k.kind(), ferrosa_common::ErrorKind::InvalidData(_)) => {
            } // the behaviour the fix must produce
            Err(other) => panic!("expected InvalidData, got {other:?}"),
        }
    }

    #[test]
    fn decompress_none_refuses_more_than_the_caller_allowed() {
        let compression = Compression::None;
        let data = b"hello world";
        let compressed = compression.compress(data).unwrap();

        // A valid output limit succeeds.
        let decoded = compression.decompress(&compressed, data.len()).unwrap();
        assert_eq!(decoded, data);

        // Eleven bytes must not fit into a four-byte limit.
        match compression.decompress(&compressed, 4) {
            Ok(decoded) => panic!(
                "uncompressed payload exceeded limit: returned {} bytes",
                decoded.len()
            ),
            Err(ref err_k) if matches!(err_k.kind(), ferrosa_common::ErrorKind::InvalidData(_)) => {
            }
            Err(other) => panic!("expected InvalidData, got {other:?}"),
        }
    }

    #[test]
    fn decompress_zstd_refuses_more_than_the_caller_allowed() {
        let compression = Compression::Zstd { level: 3 };
        let data = b"hello world";
        let compressed = compression.compress(data).unwrap();

        // A valid output limit succeeds.
        let decoded = compression.decompress(&compressed, data.len()).unwrap();
        assert_eq!(decoded, data);

        // An oversized result must be rejected.
        match compression.decompress(&compressed, 4) {
            Ok(decoded) => panic!(
                "zstd payload exceeded limit: returned {} bytes",
                decoded.len()
            ),
            Err(ref err_k)
                if matches!(
                    err_k.kind(),
                    ferrosa_common::ErrorKind::InvalidData(_) | ferrosa_common::ErrorKind::Io(_)
                ) => {}
            Err(other) => panic!("expected bounded-decode error, got {other:?}"),
        }
    }

    #[test]
    fn zstd_round_trip() {
        let data = b"hello world hello world hello world";
        let compression = Compression::Zstd { level: 3 };
        let compressed = compression.compress(data).unwrap();
        let decompressed = compression.decompress(&compressed, data.len()).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn none_round_trip() {
        let data = b"hello world";
        let compression = Compression::None;
        let compressed = compression.compress(data).unwrap();
        let decompressed = compression.decompress(&compressed, data.len()).unwrap();
        assert_eq!(decompressed, data);
    }

    #[test]
    fn compressor_names() {
        assert_eq!(Compression::Lz4.compressor_name(), Some("LZ4Compressor"));
        assert_eq!(
            Compression::Zstd { level: 3 }.compressor_name(),
            Some("ZstdCompressor")
        );
        assert_eq!(Compression::None.compressor_name(), None);
    }

    #[test]
    fn from_compressor_name() {
        assert!(matches!(
            Compression::from_compressor_name("LZ4Compressor").unwrap(),
            Compression::Lz4
        ));
        assert!(matches!(
            Compression::from_compressor_name("ZstdCompressor").unwrap(),
            Compression::Zstd { .. }
        ));
        assert_eq!(
            Compression::from_compressor_name("SnappyCompressor").unwrap(),
            Compression::Snappy
        );
        assert_eq!(
            Compression::from_compressor_name("DeflateCompressor").unwrap(),
            Compression::Deflate
        );
        assert!(Compression::from_compressor_name("Unknown").is_err());
        for codec in [Compression::Snappy, Compression::Deflate] {
            let name = codec.compressor_name().unwrap();
            assert_eq!(Compression::from_compressor_name(name).unwrap(), codec);
        }
    }

    /// Snappy and Deflate encode in the layout Cassandra's compressors write
    /// (a raw Snappy block; a zlib stream), so the decoders and an
    /// independent decoder both read them back. `compress_into` writes the
    /// same bytes as `compress`, refuses a destination below
    /// `compress_bound`, and the bound holds for incompressible input.
    #[test]
    fn snappy_and_deflate_encode_what_cassandra_reads() {
        use std::io::Read;
        let text = b"lorem ipsum dolor sit amet ".repeat(40);
        let noise: Vec<u8> = (0..4096u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for codec in [Compression::Snappy, Compression::Deflate] {
            for raw in [&b""[..], &text[..], &noise[..]] {
                let compressed = codec.compress(raw).unwrap();
                let independent = match codec {
                    Compression::Snappy => snap::raw::Decoder::new()
                        .decompress_vec(&compressed)
                        .unwrap(),
                    _ => {
                        let mut out = Vec::new();
                        flate2::read::ZlibDecoder::new(&compressed[..])
                            .read_to_end(&mut out)
                            .unwrap();
                        out
                    }
                };
                assert_eq!(independent, raw, "{codec:?}");
                assert_eq!(codec.decompress(&compressed, raw.len()).unwrap(), raw);

                let bound = codec.compress_bound(raw.len());
                let mut dst = vec![0u8; bound];
                let n = codec.compress_into(raw, &mut dst).unwrap();
                assert_eq!(&dst[..n], &compressed[..], "{codec:?} into == compress");
                let mut small = vec![0u8; bound - 1];
                assert!(codec.compress_into(raw, &mut small).is_err());
            }
        }
    }

    #[test]
    fn snappy_decodes_a_raw_block_and_refuses_one_larger_than_the_chunk() {
        let raw = b"lorem ipsum dolor sit amet lorem ipsum dolor sit amet".repeat(4);
        let block = snap::raw::Encoder::new().compress_vec(&raw).unwrap();

        let mut out = vec![0u8; raw.len()];
        assert_eq!(
            Compression::Snappy
                .decompress_into(&block, &mut out)
                .unwrap(),
            raw.len()
        );
        assert_eq!(out, raw);

        let mut short = vec![0u8; raw.len() - 1];
        assert!(Compression::Snappy
            .decompress_into(&block, &mut short)
            .is_err());
        assert!(Compression::Snappy
            .decompress_into(&block[..block.len() / 2], &mut out)
            .is_err());
        assert!(Compression::Snappy.decompress_into(&[], &mut out).is_err());
    }

    #[test]
    fn deflate_decodes_a_zlib_stream_and_refuses_one_that_does_not_end() {
        use std::io::Write;
        let raw = b"lorem ipsum dolor sit amet lorem ipsum dolor sit amet".repeat(4);
        let mut encoder =
            flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(&raw).unwrap();
        let stream = encoder.finish().unwrap();

        let mut out = vec![0u8; raw.len()];
        assert_eq!(
            Compression::Deflate
                .decompress_into(&stream, &mut out)
                .unwrap(),
            raw.len()
        );
        assert_eq!(out, raw);

        let mut short = vec![0u8; raw.len() - 1];
        assert!(Compression::Deflate
            .decompress_into(&stream, &mut short)
            .is_err());
        assert!(Compression::Deflate
            .decompress_into(&stream[..stream.len() / 2], &mut out)
            .is_err());
        assert!(Compression::Deflate.decompress_into(&[], &mut out).is_err());
    }

    // --- CompressionInfo round-trip ---

    #[test]
    fn compression_info_round_trip() {
        let info = CompressionInfo {
            compression: Compression::Lz4,
            chunk_length: 16384,
            max_compressed_size: 16393,
            data_length: 65536,
            chunk_offsets: vec![0, 4096, 8192, 12000],
        };

        let written = info.write().unwrap();
        let parsed = CompressionInfo::read(&written).unwrap();

        assert!(matches!(parsed.compression, Compression::Lz4));
        assert_eq!(parsed.chunk_length, 16384);
        assert_eq!(parsed.max_compressed_size, 16393);
        assert_eq!(parsed.data_length, 65536);
        assert_eq!(parsed.chunk_offsets, vec![0, 4096, 8192, 12000]);
    }

    #[test]
    fn compression_info_rejects_negative_lengths_and_counts() {
        let valid = CompressionInfo {
            compression: Compression::Lz4,
            chunk_length: 16,
            max_compressed_size: 20,
            data_length: 32,
            chunk_offsets: vec![0, 24],
        }
        .write()
        .unwrap();
        let fields = compression_info_field_offsets(&valid);

        for (offset, value) in [
            (fields.option_count, -1_i32),
            (fields.chunk_length, -1),
            (fields.max_compressed_size, -1),
            (fields.data_length, -1),
            (fields.chunk_count, -1),
        ] {
            let mut malformed = valid.clone();
            malformed[offset..offset + 4].copy_from_slice(&value.to_be_bytes());
            assert!(CompressionInfo::read(&malformed).is_err());
        }
    }

    /// Cassandra's compaction writer lists one more chunk offset than its
    /// data needs: a trailing empty chunk (observed in the committed
    /// `cassandra_lz4_compacted` and `cassandra_deflate` fixtures). One extra
    /// is accepted and kept as the end of the last data chunk; it is never a
    /// data chunk. Two extra, or one missing, is still malformed.
    #[test]
    fn compression_info_accepts_compactions_trailing_empty_chunk_only() {
        let with_offsets = |offsets: Vec<u64>| {
            CompressionInfo {
                compression: Compression::Lz4,
                chunk_length: 16,
                max_compressed_size: 20,
                data_length: 32,
                chunk_offsets: offsets,
            }
            .write()
            .unwrap()
        };

        let compacted = CompressionInfo::read(&with_offsets(vec![0, 24, 48])).unwrap();
        assert_eq!(compacted.chunk_offsets, vec![0, 24, 48]);
        assert_eq!(compacted.data_chunk_count(), 2);

        let flushed = CompressionInfo::read(&with_offsets(vec![0, 24])).unwrap();
        assert_eq!(flushed.data_chunk_count(), 2);

        assert!(CompressionInfo::read(&with_offsets(vec![0, 24, 48, 52])).is_err());
        assert!(CompressionInfo::read(&with_offsets(vec![0])).is_err());
    }

    #[test]
    fn compression_info_checks_counts_before_allocating_offsets() {
        let valid = CompressionInfo {
            compression: Compression::Lz4,
            chunk_length: 16,
            max_compressed_size: 20,
            data_length: 32,
            chunk_offsets: vec![0, 24],
        }
        .write()
        .unwrap();
        let fields = compression_info_field_offsets(&valid);

        let mut too_many_options = valid.clone();
        too_many_options[fields.option_count..fields.option_count + 4]
            .copy_from_slice(&i32::MAX.to_be_bytes());
        assert!(CompressionInfo::read(&too_many_options).is_err());

        let mut too_many_offsets = valid;
        too_many_offsets[fields.chunk_count..fields.chunk_count + 4]
            .copy_from_slice(&i32::MAX.to_be_bytes());
        assert!(CompressionInfo::read(&too_many_offsets).is_err());
    }

    #[test]
    fn compression_info_rejects_negative_and_non_monotonic_offsets() {
        let valid = CompressionInfo {
            compression: Compression::Lz4,
            chunk_length: 16,
            max_compressed_size: 20,
            data_length: 32,
            chunk_offsets: vec![0, 24],
        }
        .write()
        .unwrap();
        let fields = compression_info_field_offsets(&valid);

        let mut negative = valid.clone();
        negative[fields.offsets..fields.offsets + 8].copy_from_slice(&(-1_i64).to_be_bytes());
        assert!(CompressionInfo::read(&negative).is_err());

        let mut nonzero_start = valid.clone();
        nonzero_start[fields.offsets..fields.offsets + 8].copy_from_slice(&1_i64.to_be_bytes());
        assert!(CompressionInfo::read(&nonzero_start).is_err());

        let mut duplicate = valid;
        duplicate[fields.offsets + 8..fields.offsets + 16].copy_from_slice(&0_i64.to_be_bytes());
        assert!(CompressionInfo::read(&duplicate).is_err());
    }

    struct CompressionInfoFieldOffsets {
        option_count: usize,
        chunk_length: usize,
        max_compressed_size: usize,
        data_length: usize,
        chunk_count: usize,
        offsets: usize,
    }

    fn compression_info_field_offsets(bytes: &[u8]) -> CompressionInfoFieldOffsets {
        let name_length = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
        let option_count = 2 + name_length;
        let chunk_length = option_count + 4;
        let max_compressed_size = chunk_length + 4;
        let data_length = max_compressed_size + 4;
        let chunk_count = data_length + 8;
        let offsets = chunk_count + 4;
        CompressionInfoFieldOffsets {
            option_count,
            chunk_length,
            max_compressed_size,
            data_length,
            chunk_count,
            offsets,
        }
    }

    #[test]
    fn compression_info_write_none_errors() {
        let info = CompressionInfo {
            compression: Compression::None,
            chunk_length: 16384,
            max_compressed_size: 0,
            data_length: 0,
            chunk_offsets: vec![],
        };
        assert!(info.write().is_err());
    }

    // --- Empty and large data ---

    #[test]
    fn lz4_empty_data() {
        let compression = Compression::Lz4;
        let compressed = compression.compress(b"").unwrap();
        let decompressed = compression.decompress(&compressed, 0).unwrap();
        assert!(decompressed.is_empty());
    }

    #[test]
    fn zstd_large_data() {
        let data: Vec<u8> = (0..100_000).map(|i| (i % 256) as u8).collect();
        let compression = Compression::Zstd { level: 3 };
        let compressed = compression.compress(&data).unwrap();
        assert!(compressed.len() < data.len()); // should compress well
        let decompressed = compression.decompress(&compressed, data.len()).unwrap();
        assert_eq!(decompressed, data);
    }

    // --- T-036: compress_into ---

    use proptest::prelude::*;

    /// Deterministic, dependency-free "random" bytes: a xorshift64 stream
    /// keyed by `seed`, not a real PRNG's worth of randomness but enough to
    /// avoid compressing trivially to nothing.
    fn pseudo_random_bytes(len: usize, seed: u64) -> Vec<u8> {
        let mut state = seed | 1;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state & 0xff) as u8
            })
            .collect()
    }

    /// 64 KiB of alternating 4 KiB runs of pseudo-random bytes and zeros —
    /// the "mixed" fixed case the packet's test list calls for.
    fn mixed_64kib() -> Vec<u8> {
        let mut buf = pseudo_random_bytes(64 * 1024, 0xF00D);
        for chunk in buf.chunks_mut(4096).step_by(2) {
            chunk.fill(0);
        }
        buf
    }

    fn fixed_cases() -> Vec<Vec<u8>> {
        vec![
            Vec::new(),
            vec![0x42],
            pseudo_random_bytes(16 * 1024, 0xC0FFEE),
            vec![0u8; 16 * 1024],
            mixed_64kib(),
        ]
    }

    /// `compress_into` must write exactly what `compress` returns, into a
    /// `compress_bound`-sized buffer, and the result must still decompress
    /// to the original input.
    fn assert_compress_into_matches_compress(compression: &Compression, data: &[u8]) {
        let via_compress = compression
            .compress(data)
            .unwrap_or_else(|e| panic!("{compression:?}: compress failed: {e:?}"));

        let bound = compression.compress_bound(data.len());
        assert!(
            bound >= via_compress.len(),
            "{compression:?}: compress_bound({}) = {bound} must cover compress()'s {} bytes",
            data.len(),
            via_compress.len()
        );

        let mut dst = vec![0u8; bound];
        let written = compression
            .compress_into(data, &mut dst)
            .unwrap_or_else(|e| panic!("{compression:?}: compress_into failed: {e:?}"));

        assert_eq!(
            &dst[..written],
            &via_compress[..],
            "{compression:?}: compress_into must produce byte-identical output to compress"
        );

        let decompressed = compression
            .decompress(&dst[..written], data.len())
            .unwrap_or_else(|e| panic!("{compression:?}: decompress failed: {e:?}"));
        assert_eq!(
            decompressed, data,
            "{compression:?}: decompress(compress_into(x)) must equal x"
        );
    }

    #[test]
    fn compress_into_matches_compress_none() {
        for data in fixed_cases() {
            assert_compress_into_matches_compress(&Compression::None, &data);
        }
    }

    #[test]
    fn compress_into_matches_compress_lz4() {
        for data in fixed_cases() {
            assert_compress_into_matches_compress(&Compression::Lz4, &data);
        }
    }

    #[test]
    fn compress_into_matches_compress_zstd() {
        for data in fixed_cases() {
            assert_compress_into_matches_compress(&Compression::Zstd { level: 3 }, &data);
        }
    }

    #[test]
    fn compress_into_dst_too_small_errs() {
        let data = pseudo_random_bytes(4096, 0xABCD);
        for compression in [
            Compression::None,
            Compression::Lz4,
            Compression::Zstd { level: 3 },
        ] {
            let bound = compression.compress_bound(data.len());
            let mut dst = vec![0u8; bound - 1];
            let result = compression.compress_into(&data, &mut dst);
            assert!(
                result.is_err(),
                "{compression:?}: dst one byte short of compress_bound must error, not truncate"
            );
            // Never a truncated payload: on error the destination must be
            // left exactly as it was passed in (all zeros here), never
            // partially written.
            assert!(
                dst.iter().all(|&b| b == 0),
                "{compression:?}: a failed compress_into must not have written into dst"
            );
        }
    }

    /// LZ4's `u16::MAX` small/large table threshold, exact boundary values.
    /// `compress_into` must match `compress()`'s per-call table choice even
    /// though it holds both tables across calls (see `LZ4_TABLES`'s doc
    /// comment): this pins the three sizes straddling the threshold.
    #[test]
    fn compress_into_matches_compress_lz4_at_u16_max_boundary() {
        for len in [
            u16::MAX as usize - 1,
            u16::MAX as usize,
            u16::MAX as usize + 1,
        ] {
            let data = pseudo_random_bytes(len, len as u64);
            assert_compress_into_matches_compress(&Compression::Lz4, &data);
        }
    }

    /// A `ChunkCompressor` with `chunk_size >= u16::MAX` (Cassandra's default
    /// chunk length, 65536, is exactly this) compresses many full-size
    /// (large-table) chunks followed by one shorter (small-table) final
    /// chunk, all in `compression_pool`'s same worker thread. Reproduces that
    /// call order directly: without the two-table split in `LZ4_TABLES`, a
    /// single auto-upgrading table would still be `Large` for the final
    /// short chunk, diverging from what `compress()` — and therefore the
    /// legacy-writer oracle (P1) — would produce for it.
    #[test]
    fn compress_into_lz4_final_short_chunk_after_large_chunks_matches_compress() {
        let large_chunk = pseudo_random_bytes(70_000, 0xA11CE);
        let short_final_chunk = pseudo_random_bytes(1_234, 0xF00D);

        for _ in 0..5 {
            assert_compress_into_matches_compress(&Compression::Lz4, &large_chunk);
        }
        assert_compress_into_matches_compress(&Compression::Lz4, &short_final_chunk);
    }

    proptest! {
        #[test]
        fn compress_into_matches_compress_prop_none(len in 0usize..=65536) {
            let data = pseudo_random_bytes(len, (len as u64) ^ 0x51);
            assert_compress_into_matches_compress(&Compression::None, &data);
        }

        #[test]
        fn compress_into_matches_compress_prop_lz4(len in 0usize..=65536) {
            let data = pseudo_random_bytes(len, (len as u64) ^ 0x52);
            assert_compress_into_matches_compress(&Compression::Lz4, &data);
        }

        #[test]
        fn compress_into_matches_compress_prop_zstd(len in 0usize..=65536) {
            let data = pseudo_random_bytes(len, (len as u64) ^ 0x53);
            assert_compress_into_matches_compress(&Compression::Zstd { level: 3 }, &data);
        }
    }
}

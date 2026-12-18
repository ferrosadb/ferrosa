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

//! Check a `Data.db`'s stored checksums as its bytes stream past.
//!
//! [`StoredChecksumVerifier`] is a push-style state machine: a caller that is
//! already reading `Data.db` front to back (an upload, a background scrub)
//! feeds it every byte in order and learns, with no second read, whether each
//! chunk matches its CRC32 and whether the whole file matches `Digest.crc32`.
//! It never decompresses: a compressed chunk's CRC32 trailer covers the
//! compressed payload, and `CRC.db` covers the raw bytes of an uncompressed
//! file.
//!
//! The verifier does no I/O, so an I/O failure can never be mistaken for a
//! checksum mismatch: every error it returns says the stored bytes disagree
//! with their checksums or with the layout that describes them.

use crate::checksum::{ChunkCrcTable, DigestCrc32};

const TRAILER_BYTES: usize = std::mem::size_of::<u32>();

/// How a `Data.db`'s stored bytes are divided into checksummed chunks.
#[derive(Debug, Clone)]
pub enum StoredChunkLayout {
    /// A compressed file: chunk `i` starts at `chunk_offsets[i]` and ends at
    /// the next offset (or the end of the file). Its last four bytes are the
    /// big-endian CRC32 of the bytes before them.
    Compressed { chunk_offsets: Vec<u64> },
    /// An uncompressed file with `CRC.db`: fixed-size chunks, one CRC32 each.
    Uncompressed(ChunkCrcTable),
    /// No per-chunk checksums (an SSTable written before `CRC.db` existed).
    /// Only the whole-file digest, if any, is checked.
    Unchunked,
}

/// Why the stored bytes were refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredChecksumError {
    /// A chunk's bytes do not match its CRC32.
    ChunkMismatch {
        chunk_index: usize,
        chunk_offset: u64,
        expected: u32,
        actual: u32,
    },
    /// Every chunk matched but the whole file does not match `Digest.crc32`.
    DigestMismatch { expected: u32, actual: u32 },
    /// The stream held a different number of bytes than the file length the
    /// layout was built for.
    Length { expected: u64, actual: u64 },
    /// The chunk layout does not describe a file of this length.
    Layout(String),
}

impl std::fmt::Display for StoredChecksumError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChunkMismatch {
                chunk_index,
                chunk_offset,
                expected,
                actual,
            } => write!(
                f,
                "chunk {chunk_index} at offset {chunk_offset} has CRC32 {actual:#010x}, \
                 stored {expected:#010x}"
            ),
            Self::DigestMismatch { expected, actual } => write!(
                f,
                "Digest.crc32 mismatch: expected {expected:#010x}, computed {actual:#010x}"
            ),
            Self::Length { expected, actual } => write!(
                f,
                "Data.db stream held {actual} bytes, its layout describes {expected}"
            ),
            Self::Layout(detail) => write!(f, "chunk layout is invalid: {detail}"),
        }
    }
}

impl std::error::Error for StoredChecksumError {}

/// What a completed pass checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredChecksumReport {
    /// Stored bytes fed through the verifier; equals the file length.
    pub bytes: u64,
    /// Chunks whose CRC32 was compared and matched.
    pub chunks_verified: u64,
    /// Whether the whole-file digest was compared (it matched if so).
    pub digest_checked: bool,
}

impl StoredChecksumReport {
    /// Whether any stored checksum covered the bytes. `false` means the file
    /// carries neither chunk CRCs nor a digest: it was read, not verified.
    pub fn verified_anything(&self) -> bool {
        self.digest_checked || self.chunks_verified > 0 || self.bytes == 0
    }
}

/// Streaming check of every chunk CRC32 and the whole-file digest.
#[derive(Debug)]
pub struct StoredChecksumVerifier {
    layout: StoredChunkLayout,
    file_len: u64,
    expected_digest: Option<u32>,
    pos: u64,
    chunk_index: usize,
    hasher: crc32fast::Hasher,
    trailer: [u8; TRAILER_BYTES],
    digest: DigestCrc32,
    chunks_verified: u64,
    failed: Option<StoredChecksumError>,
}

impl StoredChecksumVerifier {
    /// A verifier for a file of `file_len` stored bytes.
    ///
    /// # Errors
    /// [`StoredChecksumError::Layout`] when `layout` cannot describe a file of
    /// that length: offsets out of order or past the end, a compressed chunk
    /// shorter than its CRC trailer, or a `CRC.db` with the wrong entry count.
    pub fn new(
        layout: StoredChunkLayout,
        file_len: u64,
        expected_digest: Option<u32>,
    ) -> Result<Self, StoredChecksumError> {
        validate_layout(&layout, file_len)?;
        Ok(Self {
            layout,
            file_len,
            expected_digest,
            pos: 0,
            chunk_index: 0,
            hasher: crc32fast::Hasher::new(),
            trailer: [0; TRAILER_BYTES],
            digest: DigestCrc32::new(),
            chunks_verified: 0,
            failed: None,
        })
    }

    /// A verifier built from an SSTable's own checksum components.
    ///
    /// `compression_info`, `crc` and `digest` are the paths of
    /// `CompressionInfo.db`, `CRC.db` and `Digest.crc32`. A component that
    /// does not exist is treated as not written: with neither
    /// `CompressionInfo.db` nor `CRC.db` the file has no chunk checksums, and
    /// the report of a completed pass says what was and was not checked.
    ///
    /// # Errors
    /// A component that exists but cannot be read or parsed, or a layout that
    /// does not describe a `data_len`-byte file. Neither is reported as
    /// "nothing to check".
    pub fn from_component_files(
        compression_info: &std::path::Path,
        crc: &std::path::Path,
        digest: &std::path::Path,
        data_len: u64,
    ) -> ferrosa_common::Result<Self> {
        let layout = match read_if_present(compression_info)? {
            Some(bytes) => StoredChunkLayout::Compressed {
                chunk_offsets: crate::compression::CompressionInfo::read(&bytes)?.chunk_offsets,
            },
            None => match read_if_present(crc)? {
                Some(bytes) => StoredChunkLayout::Uncompressed(ChunkCrcTable::parse(&bytes)?),
                None => StoredChunkLayout::Unchunked,
            },
        };
        let expected_digest = match read_if_present(digest)? {
            Some(bytes) => Some(crate::checksum::parse_digest(&bytes)?),
            None => None,
        };
        Self::new(layout, data_len, expected_digest)
            .map_err(|e| ferrosa_common::Error::InvalidData(e.to_string()))
    }

    /// [`Self::from_component_files`] for generation `gen` stored in `dir`
    /// under the `{gen}-Component` names.
    pub fn for_generation(
        dir: &std::path::Path,
        gen: &str,
        data_len: u64,
    ) -> ferrosa_common::Result<Self> {
        Self::from_component_files(
            &dir.join(format!("{gen}-CompressionInfo.db")),
            &dir.join(format!("{gen}-CRC.db")),
            &dir.join(format!("{gen}-Digest.crc32")),
            data_len,
        )
    }

    /// Stored bytes consumed so far.
    pub fn position(&self) -> u64 {
        self.pos
    }

    /// Feed the next stored bytes, in file order.
    ///
    /// # Errors
    /// The first mismatch found. It is sticky: every later call returns it
    /// again, so a caller cannot read past a refused chunk by accident.
    pub fn update(&mut self, bytes: &[u8]) -> Result<(), StoredChecksumError> {
        if let Some(error) = &self.failed {
            return Err(error.clone());
        }
        let result = self.consume(bytes);
        if let Err(error) = &result {
            self.failed = Some(error.clone());
        }
        result
    }

    fn consume(&mut self, mut bytes: &[u8]) -> Result<(), StoredChecksumError> {
        while !bytes.is_empty() {
            if self.pos >= self.file_len {
                return Err(StoredChecksumError::Length {
                    expected: self.file_len,
                    actual: self.pos + bytes.len() as u64,
                });
            }
            let (start, end) = self.current_chunk();
            let take = (end - self.pos).min(bytes.len() as u64) as usize;
            let (piece, rest) = bytes.split_at(take);
            self.absorb(piece, start, end);
            self.digest.update(piece);
            self.pos += take as u64;
            bytes = rest;
            if self.pos == end {
                self.close_chunk(start)?;
            }
        }
        Ok(())
    }

    /// `[start, end)` of the chunk holding `self.pos`.
    fn current_chunk(&self) -> (u64, u64) {
        match &self.layout {
            StoredChunkLayout::Compressed { chunk_offsets } => {
                let start = chunk_offsets[self.chunk_index];
                let end = chunk_offsets
                    .get(self.chunk_index + 1)
                    .copied()
                    .unwrap_or(self.file_len);
                (start, end)
            }
            StoredChunkLayout::Uncompressed(table) => {
                let size = u64::from(table.chunk_size);
                let start = self.chunk_index as u64 * size;
                (start, (start + size).min(self.file_len))
            }
            StoredChunkLayout::Unchunked => (0, self.file_len),
        }
    }

    /// Hash `piece`, holding a compressed chunk's trailer aside.
    fn absorb(&mut self, piece: &[u8], _start: u64, end: u64) {
        if !matches!(self.layout, StoredChunkLayout::Compressed { .. }) {
            if matches!(self.layout, StoredChunkLayout::Uncompressed(_)) {
                self.hasher.update(piece);
            }
            return;
        }
        let payload_end = end - TRAILER_BYTES as u64;
        let payload_take = payload_end.saturating_sub(self.pos).min(piece.len() as u64) as usize;
        self.hasher.update(&piece[..payload_take]);
        let trailer_piece = &piece[payload_take..];
        if !trailer_piece.is_empty() {
            let at = (self.pos + payload_take as u64 - payload_end) as usize;
            self.trailer[at..at + trailer_piece.len()].copy_from_slice(trailer_piece);
        }
    }

    fn close_chunk(&mut self, start: u64) -> Result<(), StoredChecksumError> {
        let actual = std::mem::replace(&mut self.hasher, crc32fast::Hasher::new()).finalize();
        let expected = match &self.layout {
            StoredChunkLayout::Compressed { .. } => u32::from_be_bytes(self.trailer),
            StoredChunkLayout::Uncompressed(table) => table.crcs[self.chunk_index],
            StoredChunkLayout::Unchunked => return Ok(()),
        };
        if actual != expected {
            return Err(StoredChecksumError::ChunkMismatch {
                chunk_index: self.chunk_index,
                chunk_offset: start,
                expected,
                actual,
            });
        }
        self.chunk_index += 1;
        self.chunks_verified += 1;
        Ok(())
    }

    /// Declare the stream complete.
    ///
    /// # Errors
    /// An earlier mismatch, a stream shorter than the file, or a whole-file
    /// digest that does not match.
    pub fn finish(self) -> Result<StoredChecksumReport, StoredChecksumError> {
        if let Some(error) = self.failed {
            return Err(error);
        }
        if self.pos != self.file_len {
            return Err(StoredChecksumError::Length {
                expected: self.file_len,
                actual: self.pos,
            });
        }
        if let Some(expected) = self.expected_digest {
            let actual = self.digest.finalize();
            if actual != expected {
                return Err(StoredChecksumError::DigestMismatch { expected, actual });
            }
        }
        Ok(StoredChecksumReport {
            bytes: self.pos,
            chunks_verified: self.chunks_verified,
            digest_checked: self.expected_digest.is_some(),
        })
    }
}

/// The component's bytes, or `None` when the file does not exist. Any other
/// failure is an error: an unreadable checksum file is not an absent one.
fn read_if_present(path: &std::path::Path) -> ferrosa_common::Result<Option<Vec<u8>>> {
    match std::fs::read(path) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(ferrosa_common::Error::Io(e)),
    }
}

fn validate_layout(layout: &StoredChunkLayout, file_len: u64) -> Result<(), StoredChecksumError> {
    match layout {
        StoredChunkLayout::Compressed { chunk_offsets } => {
            validate_compressed_offsets(chunk_offsets, file_len)
        }
        StoredChunkLayout::Uncompressed(table) => {
            let expected = table.expected_chunk_count(file_len);
            if expected != table.crcs.len() as u64 {
                return Err(StoredChecksumError::Layout(format!(
                    "CRC.db holds {} chunk CRCs, a {file_len}-byte Data.db has {expected} chunks",
                    table.crcs.len()
                )));
            }
            Ok(())
        }
        StoredChunkLayout::Unchunked => Ok(()),
    }
}

fn validate_compressed_offsets(offsets: &[u64], file_len: u64) -> Result<(), StoredChecksumError> {
    let Some(&first) = offsets.first() else {
        if file_len == 0 {
            return Ok(());
        }
        return Err(StoredChecksumError::Layout(format!(
            "no chunk offsets for a {file_len}-byte compressed Data.db"
        )));
    };
    if first != 0 {
        return Err(StoredChecksumError::Layout(format!(
            "first compressed chunk starts at {first}, not 0"
        )));
    }
    let ends = offsets.iter().skip(1).copied().chain([file_len]);
    for (index, (&start, end)) in offsets.iter().zip(ends).enumerate() {
        if end < start || end > file_len || end - start < TRAILER_BYTES as u64 {
            return Err(StoredChecksumError::Layout(format!(
                "compressed chunk {index} spans {start}..{end} in a {file_len}-byte Data.db"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    // test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
    #![allow(clippy::result_large_err)]
    use super::*;
    use crate::checksum::{compute_chunk_crc, digest_bytes};
    use proptest::prelude::*;

    /// A compressed-layout file: each payload followed by its CRC32 trailer.
    fn compressed_file(payloads: &[&[u8]]) -> (Vec<u8>, Vec<u64>) {
        let mut file = Vec::new();
        let mut offsets = Vec::new();
        for payload in payloads {
            offsets.push(file.len() as u64);
            file.extend_from_slice(payload);
            file.extend_from_slice(&crc32fast::hash(payload).to_be_bytes());
        }
        (file, offsets)
    }

    fn run(
        layout: StoredChunkLayout,
        file: &[u8],
        digest: Option<u32>,
        piece: usize,
    ) -> Result<StoredChecksumReport, StoredChecksumError> {
        let mut verifier = StoredChecksumVerifier::new(layout, file.len() as u64, digest)?;
        for part in file.chunks(piece.max(1)) {
            verifier.update(part)?;
        }
        verifier.finish()
    }

    #[test]
    fn a_clean_compressed_file_verifies_every_chunk_and_the_digest() {
        let (file, chunk_offsets) = compressed_file(&[b"alpha-payload", b"b", b"", b"gamma"]);
        let report = run(
            StoredChunkLayout::Compressed { chunk_offsets },
            &file,
            Some(digest_bytes(&file)),
            5,
        )
        .expect("clean file");
        assert_eq!(
            report,
            StoredChecksumReport {
                bytes: file.len() as u64,
                chunks_verified: 4,
                digest_checked: true,
            }
        );
        assert!(report.verified_anything());
    }

    #[test]
    fn a_flipped_payload_byte_names_its_chunk() {
        let (mut file, chunk_offsets) = compressed_file(&[b"alpha-payload", b"beta-payload"]);
        let second = chunk_offsets[1];
        file[second as usize + 2] ^= 0x01;
        let error = run(
            StoredChunkLayout::Compressed { chunk_offsets },
            &file,
            None,
            3,
        )
        .expect_err("a flipped byte must be refused");
        match error {
            StoredChecksumError::ChunkMismatch {
                chunk_index,
                chunk_offset,
                expected,
                actual,
            } => {
                assert_eq!((chunk_index, chunk_offset), (1, second));
                assert_eq!(expected, crc32fast::hash(b"beta-payload"));
                assert_ne!(actual, expected);
            }
            other => panic!("expected a chunk mismatch, got {other:?}"),
        }
    }

    #[test]
    fn a_flipped_trailer_byte_is_a_chunk_mismatch() {
        let (mut file, chunk_offsets) = compressed_file(&[b"alpha-payload"]);
        let last = file.len() - 1;
        file[last] ^= 0x80;
        let error = run(
            StoredChunkLayout::Compressed { chunk_offsets },
            &file,
            None,
            1,
        )
        .expect_err("a flipped trailer must be refused");
        assert!(
            matches!(
                error,
                StoredChecksumError::ChunkMismatch { chunk_index: 0, .. }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn an_uncompressed_file_is_checked_against_crc_db() {
        let file: Vec<u8> = (0u8..=200).collect();
        let table = ChunkCrcTable::parse(&compute_chunk_crc(&file, 64)).unwrap();
        let report = run(
            StoredChunkLayout::Uncompressed(table.clone()),
            &file,
            Some(digest_bytes(&file)),
            7,
        )
        .expect("clean file");
        assert_eq!(report.chunks_verified, 4);

        let mut corrupt = file.clone();
        corrupt[130] ^= 0x10;
        let error = run(StoredChunkLayout::Uncompressed(table), &corrupt, None, 7)
            .expect_err("a flipped byte must be refused");
        assert!(
            matches!(
                error,
                StoredChecksumError::ChunkMismatch {
                    chunk_index: 2,
                    chunk_offset: 128,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn the_digest_catches_what_no_chunk_crc_covers() {
        let file = b"no chunk checksums here".to_vec();
        let report = run(
            StoredChunkLayout::Unchunked,
            &file,
            Some(digest_bytes(&file)),
            4,
        )
        .expect("clean file");
        assert_eq!(report.chunks_verified, 0);
        assert!(report.digest_checked && report.verified_anything());

        let mut corrupt = file.clone();
        corrupt[3] ^= 0x04;
        let error = run(
            StoredChunkLayout::Unchunked,
            &corrupt,
            Some(digest_bytes(&file)),
            4,
        )
        .expect_err("digest must refuse");
        assert!(
            matches!(error, StoredChecksumError::DigestMismatch { .. }),
            "{error:?}"
        );
    }

    #[test]
    fn a_file_with_no_checksums_reports_that_nothing_was_verified() {
        let report = run(StoredChunkLayout::Unchunked, b"bytes", None, 2).expect("readable");
        assert_eq!(report.bytes, 5);
        assert!(!report.verified_anything());
    }

    #[test]
    fn a_short_or_long_stream_is_refused() {
        let (file, chunk_offsets) = compressed_file(&[b"alpha-payload", b"beta"]);
        let layout = StoredChunkLayout::Compressed { chunk_offsets };
        let mut short =
            StoredChecksumVerifier::new(layout.clone(), file.len() as u64, None).unwrap();
        short.update(&file[..file.len() - 1]).unwrap();
        assert_eq!(
            short.finish(),
            Err(StoredChecksumError::Length {
                expected: file.len() as u64,
                actual: file.len() as u64 - 1,
            })
        );

        let mut long = StoredChecksumVerifier::new(layout, file.len() as u64, None).unwrap();
        long.update(&file).unwrap();
        assert!(matches!(
            long.update(b"x"),
            Err(StoredChecksumError::Length { .. })
        ));
    }

    #[test]
    fn a_mismatch_is_sticky() {
        let (mut file, chunk_offsets) = compressed_file(&[b"alpha", b"beta"]);
        file[0] ^= 0x01;
        let mut verifier = StoredChecksumVerifier::new(
            StoredChunkLayout::Compressed { chunk_offsets },
            file.len() as u64,
            None,
        )
        .unwrap();
        let first = verifier.update(&file[..9]).expect_err("chunk 0 is corrupt");
        assert_eq!(verifier.update(&file[9..]), Err(first.clone()));
        assert_eq!(verifier.finish(), Err(first));
    }

    #[test]
    fn a_layout_that_cannot_describe_the_file_is_refused() {
        let cases: Vec<(StoredChunkLayout, u64)> = vec![
            (
                StoredChunkLayout::Compressed {
                    chunk_offsets: vec![0, 30],
                },
                20,
            ),
            (
                StoredChunkLayout::Compressed {
                    chunk_offsets: vec![0, 10, 5],
                },
                20,
            ),
            (
                StoredChunkLayout::Compressed {
                    chunk_offsets: vec![0, 2],
                },
                20,
            ),
            (
                StoredChunkLayout::Compressed {
                    chunk_offsets: vec![4],
                },
                20,
            ),
            (
                StoredChunkLayout::Compressed {
                    chunk_offsets: vec![],
                },
                20,
            ),
            (
                StoredChunkLayout::Uncompressed(ChunkCrcTable {
                    chunk_size: 8,
                    crcs: vec![1, 2],
                }),
                20,
            ),
        ];
        for (layout, len) in cases {
            let error = StoredChecksumVerifier::new(layout.clone(), len, None)
                .expect_err("layout must be refused");
            assert!(
                matches!(error, StoredChecksumError::Layout(_)),
                "{layout:?}: {error:?}"
            );
        }
        // Positive control: an empty compressed file has no chunks.
        let empty = StoredChecksumVerifier::new(
            StoredChunkLayout::Compressed {
                chunk_offsets: vec![],
            },
            0,
            None,
        )
        .unwrap();
        assert_eq!(empty.finish().unwrap().bytes, 0);
    }

    proptest! {
        /// Any single flipped bit is refused, however the stream is split.
        #[test]
        fn any_single_bit_flip_is_refused(
            payloads in proptest::collection::vec(
                proptest::collection::vec(any::<u8>(), 0..40), 1..6),
            piece in 1usize..17,
            flip in any::<proptest::sample::Index>(),
            bit in 0u8..8,
        ) {
            let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
            let (file, chunk_offsets) = compressed_file(&refs);
            let layout = StoredChunkLayout::Compressed { chunk_offsets };
            let clean = run(layout.clone(), &file, Some(digest_bytes(&file)), piece);
            prop_assert_eq!(clean.map(|r| r.chunks_verified), Ok(payloads.len() as u64));

            let mut corrupt = file.clone();
            let at = flip.index(corrupt.len());
            corrupt[at] ^= 1 << bit;
            let refused = run(layout, &corrupt, None, piece);
            prop_assert!(
                matches!(refused, Err(StoredChecksumError::ChunkMismatch { .. })),
                "flip at {} gave {:?}", at, refused
            );
        }
    }
}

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

//! Module: Compression of `fnf` frame bodies with the table's codec.
//! Correctness: A packed body decodes to exactly the length it declares, bounded by the reader's limit, or is refused.
//! Last revised: 2026-12-15
//! Last changed: A packer refuses Snappy/Deflate, which no fnf header flag names.
//!
//! The file header names one codec for the whole file. A frame whose body was
//! compressed carries the `PACKED` flag and stores
//! `[raw_len: u32 LE][codec output]`; a frame whose body did not shrink is
//! stored as written, without the flag. The frame's CRC32C covers the stored
//! bytes, so `raw_len` is verified before it is used, and it is still bounded
//! by the reader's frame limit before it sizes anything.

use super::FnfError;
use crate::compression::Compression;

/// Bytes a packed body spends on its length.
pub const PACK_PREFIX_LEN: usize = 4;

/// The codec a file's frames are compressed with. Stored in the header flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FrameCodec {
    /// Bodies are stored as written.
    #[default]
    None,
    /// LZ4 block.
    Lz4,
    /// Zstandard.
    Zstd,
}

impl FrameCodec {
    /// The codec a header's flags name, or `None` for flags this code does
    /// not know.
    pub fn from_flags(flags: u16) -> Option<Self> {
        match flags {
            0 => Some(Self::None),
            1 => Some(Self::Lz4),
            2 => Some(Self::Zstd),
            _ => None,
        }
    }

    /// The header flags that name this codec.
    pub fn flags(self) -> u16 {
        match self {
            Self::None => 0,
            Self::Lz4 => 1,
            Self::Zstd => 2,
        }
    }

    /// The codec a writer configured with `compression` uses, or `None` for
    /// a codec ferrosa only reads (Snappy, Deflate), which no header names.
    pub fn of(compression: &Compression) -> Option<Self> {
        match compression {
            Compression::None => Some(Self::None),
            Compression::Lz4 => Some(Self::Lz4),
            Compression::Zstd { .. } => Some(Self::Zstd),
            Compression::Snappy | Compression::Deflate => None,
        }
    }

    fn decoder(self) -> Compression {
        match self {
            Self::None => Compression::None,
            Self::Lz4 => Compression::Lz4,
            // The level is a writer setting; decoding does not use it.
            Self::Zstd => Compression::Zstd { level: 0 },
        }
    }

    /// The length a packed body declares for its contents.
    pub fn packed_len(stored: &[u8], offset: u64, limit: usize) -> Result<usize, FnfError> {
        let Some((prefix, _)) = stored.split_first_chunk::<PACK_PREFIX_LEN>() else {
            return Err(FnfError::FrameShape {
                offset,
                why: "a packed frame is shorter than its length prefix",
            });
        };
        let raw_len = u32::from_le_bytes(*prefix) as usize;
        if raw_len == 0 || raw_len > limit {
            return Err(FnfError::FrameShape {
                offset,
                why: "a packed frame declares a length outside the reader's limit",
            });
        }
        Ok(raw_len)
    }

    /// Writes the contents of a packed body, stored at file offset `offset`,
    /// to the front of `out` and returns their length. `limit` is the largest
    /// body the reader accepts; a body longer than `out` is refused.
    pub fn unpack(
        self,
        stored: &[u8],
        offset: u64,
        limit: usize,
        out: &mut [u8],
    ) -> Result<usize, FnfError> {
        if self == Self::None {
            return Err(FnfError::FrameShape {
                offset,
                why: "a packed frame in a file whose header names no codec",
            });
        }
        let raw_len = Self::packed_len(stored, offset, limit.min(out.len()))?;
        let written = self
            .decoder()
            .decompress_into(&stored[PACK_PREFIX_LEN..], &mut out[..raw_len]);
        if !matches!(written, Ok(n) if n == raw_len) {
            return Err(FnfError::FrameShape {
                offset,
                why: "a packed frame does not decode to the length it declares",
            });
        }
        Ok(raw_len)
    }
}

/// Compresses frame bodies for one file.
#[derive(Debug)]
pub struct Packer {
    compression: Compression,
    codec: FrameCodec,
}

impl Packer {
    /// A packer for `compression`. Refuses a codec no `fnf` header can name.
    pub fn new(compression: Compression) -> Result<Self, FnfError> {
        let codec = FrameCodec::of(&compression).ok_or(FnfError::ChainMisuse {
            why: "fnf frames are compressed with LZ4, Zstd or nothing",
        })?;
        Ok(Self { compression, codec })
    }

    /// The codec recorded in the file header.
    pub fn codec(&self) -> FrameCodec {
        self.codec
    }

    /// The packed form of `body` in a buffer of its own, or `None` when
    /// storing it as written is no larger (always, for a file with no codec).
    /// Takes `&self`, so many bodies can be packed at once from several
    /// threads; one allocation per body.
    pub fn pack_owned(&self, body: &[u8]) -> Result<Option<Vec<u8>>, FnfError> {
        #[cfg(test)]
        if let Some(&tag) = body.first_chunk::<8>() {
            note_packed(u64::from_le_bytes(tag));
        }
        if self.compression == Compression::None || body.is_empty() {
            return Ok(None);
        }
        let Ok(raw_len) = u32::try_from(body.len()) else {
            return Ok(None);
        };
        let mut out = vec![0u8; PACK_PREFIX_LEN + self.compression.compress_bound(body.len())];
        out[..PACK_PREFIX_LEN].copy_from_slice(&raw_len.to_le_bytes());
        let written = self
            .compression
            .compress_into(body, &mut out[PACK_PREFIX_LEN..])
            .map_err(|_| FnfError::ChainMisuse {
                why: "the codec could not compress a frame body",
            })?;
        let total = PACK_PREFIX_LEN + written;
        if total >= body.len() {
            return Ok(None);
        }
        out.truncate(total);
        Ok(Some(out))
    }
}

/// Threads that packed a frame body, so a test can see where compression ran.
#[cfg(test)]
pub(crate) static PACKED_ON: std::sync::Mutex<Vec<(u64, std::thread::ThreadId)>> =
    std::sync::Mutex::new(Vec::new());

/// Records that the body tagged `tag` was packed on this thread.
#[cfg(test)]
pub(crate) fn note_packed(tag: u64) {
    PACKED_ON
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push((tag, std::thread::current().id()));
}

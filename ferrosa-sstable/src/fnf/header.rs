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

//! Module: The 48-byte `fnf` file header.
//! Correctness: A header decodes only if its magic, version and CRC32C all hold.
//! Last revised: 2026-12-11
//! Last changed: First version, with a random file id in what ADR-022 first left as padding.
//!
//! ```text
//! [0..8)    magic "FRSSTB01"
//! [8..10)   version: u16
//! [10..12)  flags: u16                 (the codec of the frame bodies: 0 none, 1 LZ4, 2 Zstd)
//! [12..20)  generation: u64
//! [20..28)  partition_count_hint: u64
//! [28..44)  file_id: [u8; 16]          (random; unique across nodes, unlike generation)
//! [44..48)  crc32c of [0..44): u32
//! ```
//!
//! The file id exists because generation numbers collide across nodes
//! (`specs/proposed/fnf-format/fmea.md`, FM-22). Cache keys, index binding and
//! key binding use it.

use super::{le_u16, le_u32, le_u64, FnfError, HEADER_MAGIC, VERSION};

/// Size of the header in bytes.
pub const HEADER_LEN: usize = 48;

const CRC_AT: usize = 44;

/// The decoded header of an `fnf` data file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    /// Format version. Only [`VERSION`] decodes.
    pub version: u16,
    /// The codec the frame bodies are compressed with (`fnf::pack::FrameCodec`).
    pub flags: u16,
    /// SSTable generation, as in the file name. Not unique across nodes.
    pub generation: u64,
    /// The writer's estimate of the partition count. A hint, never trusted for correctness.
    pub partition_count_hint: u64,
    /// Random identity of this file.
    pub file_id: [u8; 16],
}

impl Header {
    /// Encodes the header, including its checksum.
    pub fn encode(&self) -> [u8; HEADER_LEN] {
        let mut out = [0u8; HEADER_LEN];
        out[0..8].copy_from_slice(&HEADER_MAGIC);
        out[8..10].copy_from_slice(&self.version.to_le_bytes());
        out[10..12].copy_from_slice(&self.flags.to_le_bytes());
        out[12..20].copy_from_slice(&self.generation.to_le_bytes());
        out[20..28].copy_from_slice(&self.partition_count_hint.to_le_bytes());
        out[28..44].copy_from_slice(&self.file_id);
        let crc = crc32c::crc32c(&out[..CRC_AT]);
        out[CRC_AT..].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes and verifies a header from the first [`HEADER_LEN`] bytes of `buf`.
    ///
    /// The checksum is verified before the version or flags are looked at, so a
    /// damaged header is reported as damage and not as an unknown version.
    pub fn decode(buf: &[u8]) -> Result<Self, FnfError> {
        let Some(bytes) = buf.get(..HEADER_LEN) else {
            return Err(FnfError::Truncated {
                need: HEADER_LEN as u64,
                have: buf.len() as u64,
            });
        };
        if bytes[0..8] != HEADER_MAGIC {
            return Err(FnfError::BadMagic);
        }
        let stored = le_u32(bytes, CRC_AT);
        let computed = crc32c::crc32c(&bytes[..CRC_AT]);
        if stored != computed {
            return Err(FnfError::ChecksumMismatch {
                what: "header",
                stored,
                computed,
            });
        }
        let version = le_u16(bytes, 8);
        if version != VERSION {
            return Err(FnfError::UnsupportedVersion(version));
        }
        let flags = le_u16(bytes, 10);
        if super::pack::FrameCodec::from_flags(flags).is_none() {
            return Err(FnfError::ReservedNotZero { what: "header" });
        }
        let mut file_id = [0u8; 16];
        file_id.copy_from_slice(&bytes[28..44]);
        Ok(Self {
            version,
            flags,
            generation: le_u64(bytes, 12),
            partition_count_hint: le_u64(bytes, 20),
            file_id,
        })
    }
}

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

//! Module: The 64-byte `fnf` file footer.
//! Correctness: A footer decodes only if its magic and CRC32C hold; its count is never trusted alone.
//! Last revised: 2026-12-11
//! Last changed: First version. 64 bytes: the fields ADR-022 lists need 60, not the 48 it states.
//!
//! ```text
//! [0..8)    magic "FRSSTF01"
//! [8..16)   partition_count: u64
//! [16..24)  min_token: i64
//! [24..32)  max_token: i64
//! [32..36)  data_crc32c: u32           (rolling CRC32C of the data region)
//! [36..44)  index_off: u64
//! [44..52)  index_len: u64
//! [52..56)  index_crc32c: u32
//! [56..60)  reserved: u32              (must be zero)
//! [60..64)  crc32c of [0..60): u32
//! ```
//!
//! The footer is written last and fsynced before the file is published. A file
//! with no valid footer is not a failed file: see [`super::scan::state_of`].

use super::{le_u32, le_u64, FnfError, FOOTER_MAGIC};

/// Size of the footer in bytes.
pub const FOOTER_LEN: usize = 64;

const RESERVED_AT: usize = 56;
const CRC_AT: usize = 60;

/// The decoded footer of an `fnf` data file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Footer {
    /// Partitions the writer finished. Compared against what a scan verifies.
    pub partition_count: u64,
    /// Smallest partition token in the file.
    pub min_token: i64,
    /// Largest partition token in the file.
    pub max_token: i64,
    /// Rolling CRC32C of the data region.
    pub data_crc32c: u32,
    /// Offset of the trie index.
    pub index_off: u64,
    /// Length of the trie index.
    pub index_len: u64,
    /// CRC32C of the trie index.
    pub index_crc32c: u32,
}

impl Footer {
    /// Encodes the footer, including its checksum.
    pub fn encode(&self) -> [u8; FOOTER_LEN] {
        let mut out = [0u8; FOOTER_LEN];
        out[0..8].copy_from_slice(&FOOTER_MAGIC);
        out[8..16].copy_from_slice(&self.partition_count.to_le_bytes());
        out[16..24].copy_from_slice(&self.min_token.to_le_bytes());
        out[24..32].copy_from_slice(&self.max_token.to_le_bytes());
        out[32..36].copy_from_slice(&self.data_crc32c.to_le_bytes());
        out[36..44].copy_from_slice(&self.index_off.to_le_bytes());
        out[44..52].copy_from_slice(&self.index_len.to_le_bytes());
        out[52..56].copy_from_slice(&self.index_crc32c.to_le_bytes());
        let crc = crc32c::crc32c(&out[..CRC_AT]);
        out[CRC_AT..].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes and verifies a footer from the first [`FOOTER_LEN`] bytes of `buf`.
    pub fn decode(buf: &[u8]) -> Result<Self, FnfError> {
        let Some(bytes) = buf.get(..FOOTER_LEN) else {
            return Err(FnfError::Truncated {
                need: FOOTER_LEN as u64,
                have: buf.len() as u64,
            });
        };
        if bytes[0..8] != FOOTER_MAGIC {
            return Err(FnfError::BadMagic);
        }
        let stored = le_u32(bytes, CRC_AT);
        let computed = crc32c::crc32c(&bytes[..CRC_AT]);
        if stored != computed {
            return Err(FnfError::ChecksumMismatch {
                what: "footer",
                stored,
                computed,
            });
        }
        if le_u32(bytes, RESERVED_AT) != 0 {
            return Err(FnfError::ReservedNotZero { what: "footer" });
        }
        Ok(Self {
            partition_count: le_u64(bytes, 8),
            min_token: le_u64(bytes, 16) as i64,
            max_token: le_u64(bytes, 24) as i64,
            data_crc32c: le_u32(bytes, 32),
            index_off: le_u64(bytes, 36),
            index_len: le_u64(bytes, 44),
            index_crc32c: le_u32(bytes, 52),
        })
    }
}

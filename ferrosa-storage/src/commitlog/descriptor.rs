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

//! Segment descriptor: the 17-byte header at the start of every segment file.
//!
//! # Binary Format
//!
//! ```text
//! version:      u8    (1 byte)  — format version, currently 1
//! segment_id:   u64   (8 bytes) — monotonic segment identifier
//! config_flags: u32   (4 bytes) — reserved for future use (compression, encryption)
//! header_crc:   u32   (4 bytes) — CRC32 of [version || segment_id || config_flags]
//! ```
//!
//! Total: 17 bytes. All multi-byte integers are big-endian.

// Items are used by the segment module (Task 5) and reader (Task 7); suppress
// dead-code warnings until those modules exist.
#![allow(dead_code)]

use ferrosa_common::Result;

/// The legacy format version: big-endian entries, 8-byte section heads.
pub const FORMAT_VERSION: u8 = 1;

/// The v2 format version: fnf-framed sections (`super::v2_codec`).
pub const FORMAT_VERSION_V2: u8 = 2;

/// The newest version this reader understands.
pub const MAX_FORMAT_VERSION: u8 = FORMAT_VERSION_V2;

/// Partitioner id a v2 descriptor carries in the low byte of
/// `config_flags`. Murmur3 is the only partitioner; replay recomputes tokens
/// with it and refuses a segment that names any other.
pub const PARTITIONER_MURMUR3: u32 = 1;

/// The bits of `config_flags` that hold the partitioner id.
pub const PARTITIONER_MASK: u32 = 0xFF;

/// Where a v2 descriptor's revision of the v2 layout sits in `config_flags` (bits 8..16).
pub const V2_REVISION_SHIFT: u32 = 8;

/// The bits of `config_flags` that hold the v2 revision.
pub const V2_REVISION_MASK: u32 = 0xFF << V2_REVISION_SHIFT;

/// The v2 revision this build writes and the only one it reads: 1 is the trailer with the
/// mutation-id prefix list (decision D8). Revision 0 segments were written by pre-D8 builds
/// whose trailers end after the table list; they are refused, never misread.
pub const V2_REVISION: u32 = 1;

/// Size of the segment header in bytes.
pub const HEADER_SIZE: usize = 17;

/// Segment descriptor read from or written to a segment file header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentDescriptor {
    pub version: u8,
    pub segment_id: u64,
    pub config_flags: u32,
}

impl SegmentDescriptor {
    /// Create a new descriptor for the current format version.
    pub fn new(segment_id: u64) -> Self {
        Self {
            version: FORMAT_VERSION,
            segment_id,
            config_flags: 0,
        }
    }

    /// A version-2 descriptor naming the Murmur3 partitioner and this build's v2 revision.
    pub fn v2(segment_id: u64) -> Self {
        Self {
            version: FORMAT_VERSION_V2,
            segment_id,
            config_flags: PARTITIONER_MURMUR3 | (V2_REVISION << V2_REVISION_SHIFT),
        }
    }

    /// The partitioner id of a v2 descriptor.
    pub fn partitioner(&self) -> u32 {
        self.config_flags & PARTITIONER_MASK
    }

    /// The v2 layout revision of a v2 descriptor.
    pub fn v2_revision(&self) -> u32 {
        (self.config_flags & V2_REVISION_MASK) >> V2_REVISION_SHIFT
    }

    /// Refuses a v2 segment this build cannot read correctly: one written under another
    /// partitioner (its tokens would be recomputed wrongly, FMEA CF-2), or under another v2
    /// revision (a pre-D8 trailer would be misread, FMEA CF-18).
    pub fn check_v2(&self) -> Result<()> {
        if self.version < FORMAT_VERSION_V2 {
            return Ok(());
        }
        if self.partitioner() != PARTITIONER_MURMUR3 {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "commit-log segment {} names partitioner id {}, but this node uses Murmur3 \
                 (id {PARTITIONER_MURMUR3}); refusing to replay it",
                self.segment_id,
                self.partitioner()
            )));
        }
        if self.v2_revision() != V2_REVISION {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "commit-log segment {} is v2 revision {}, but this build reads only revision \
                 {V2_REVISION} (mutation-id prefix trailers, decision D8); refusing to replay \
                 it. Replay it with the build that wrote it, then restart on this one",
                self.segment_id,
                self.v2_revision()
            )));
        }
        Ok(())
    }

    /// Serialize the descriptor into a 17-byte buffer.
    pub fn write_to(&self, buf: &mut [u8]) {
        assert!(buf.len() >= HEADER_SIZE, "buffer too small for header");
        buf[0] = self.version;
        buf[1..9].copy_from_slice(&self.segment_id.to_be_bytes());
        buf[9..13].copy_from_slice(&self.config_flags.to_be_bytes());
        let crc = crc32fast::hash(&buf[..13]);
        buf[13..17].copy_from_slice(&crc.to_be_bytes());
    }

    /// Deserialize a descriptor from a 17-byte buffer, validating the CRC.
    pub fn read_from(buf: &[u8]) -> Result<Self> {
        if buf.len() < HEADER_SIZE {
            return Err(ferrosa_common::Error::InvalidFormat(format!(
                "segment header too short: {} bytes (need {})",
                buf.len(),
                HEADER_SIZE
            )));
        }

        let expected_crc = crc32fast::hash(&buf[..13]);
        let stored_crc = u32::from_be_bytes([buf[13], buf[14], buf[15], buf[16]]);

        if expected_crc != stored_crc {
            return Err(ferrosa_common::Error::from(
                ferrosa_common::ErrorKind::ChecksumMismatch {
                    expected: expected_crc,
                    actual: stored_crc,
                },
            ));
        }

        let version = buf[0];
        let segment_id = u64::from_be_bytes([
            buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7], buf[8],
        ]);
        let config_flags = u32::from_be_bytes([buf[9], buf[10], buf[11], buf[12]]);

        Ok(Self {
            version,
            segment_id,
            config_flags,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_read_round_trip() {
        let desc = SegmentDescriptor::new(42);
        let mut buf = [0u8; HEADER_SIZE];
        desc.write_to(&mut buf);

        let read_back = SegmentDescriptor::read_from(&buf).unwrap();
        assert_eq!(read_back, desc);
    }

    #[test]
    fn crc_catches_corruption() {
        let desc = SegmentDescriptor::new(42);
        let mut buf = [0u8; HEADER_SIZE];
        desc.write_to(&mut buf);

        // Corrupt the segment_id
        buf[4] ^= 0xFF;

        let result = SegmentDescriptor::read_from(&buf);
        assert!(result.is_err());
        assert!(matches!(
            result.unwrap_err().kind(),
            ferrosa_common::ErrorKind::ChecksumMismatch { .. }
        ));
    }

    #[test]
    fn version_byte_preserved() {
        let desc = SegmentDescriptor {
            version: 2, // future version
            segment_id: 100,
            config_flags: 0,
        };
        let mut buf = [0u8; HEADER_SIZE];
        desc.write_to(&mut buf);

        let read_back = SegmentDescriptor::read_from(&buf).unwrap();
        assert_eq!(read_back.version, 2);
    }

    #[test]
    fn buffer_too_short() {
        let buf = [0u8; 10]; // less than 17
        let result = SegmentDescriptor::read_from(&buf);
        assert!(result.is_err());
    }

    #[test]
    fn config_flags_preserved() {
        let desc = SegmentDescriptor {
            version: FORMAT_VERSION,
            segment_id: 1,
            config_flags: 0xDEAD_BEEF,
        };
        let mut buf = [0u8; HEADER_SIZE];
        desc.write_to(&mut buf);

        let read_back = SegmentDescriptor::read_from(&buf).unwrap();
        assert_eq!(read_back.config_flags, 0xDEAD_BEEF);
    }

    #[test]
    fn a_v2_descriptor_names_murmur3_and_a_foreign_partitioner_is_refused() {
        let desc = SegmentDescriptor::v2(7);
        let mut buf = [0u8; HEADER_SIZE];
        desc.write_to(&mut buf);
        let read_back = SegmentDescriptor::read_from(&buf).unwrap();
        assert_eq!(read_back.version, FORMAT_VERSION_V2);
        assert_eq!(read_back.partitioner(), PARTITIONER_MURMUR3);
        assert_eq!(read_back.v2_revision(), V2_REVISION);
        read_back.check_v2().unwrap();

        let foreign = SegmentDescriptor {
            config_flags: 2 | (V2_REVISION << V2_REVISION_SHIFT),
            ..desc
        };
        let err = foreign.check_v2().unwrap_err().to_string();
        assert!(err.contains("partitioner id 2"), "{err}");
        // A v1 segment carries no partitioner and is never refused for it.
        let legacy = SegmentDescriptor {
            version: FORMAT_VERSION,
            config_flags: 2,
            ..desc
        };
        legacy.check_v2().unwrap();
    }

    /// FMEA CF-18: a segment a pre-D8 build wrote (revision 0: its trailers end after the
    /// table list) is refused loudly, never read with the new trailer layout.
    #[test]
    fn a_pre_d8_v2_segment_is_refused_by_revision() {
        let pre_d8 = SegmentDescriptor {
            version: FORMAT_VERSION_V2,
            segment_id: 9,
            config_flags: PARTITIONER_MURMUR3,
        };
        let err = pre_d8.check_v2().unwrap_err().to_string();
        assert!(err.contains("revision 0"), "{err}");
        let later = SegmentDescriptor {
            config_flags: PARTITIONER_MURMUR3 | (2 << V2_REVISION_SHIFT),
            ..pre_d8
        };
        assert!(later
            .check_v2()
            .unwrap_err()
            .to_string()
            .contains("revision 2"));
    }

    #[test]
    fn header_is_exactly_17_bytes() {
        assert_eq!(HEADER_SIZE, 17);
        assert_eq!(
            1 + 8 + 4 + 4, // version + segment_id + config_flags + crc
            HEADER_SIZE
        );
    }
}

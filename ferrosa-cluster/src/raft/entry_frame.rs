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

//! The frame header of a persisted Raft log entry, and the dispatch on it.
//!
//! A log entry on disk is either a bare bincode `Entry` (pre-Sprint-1 builds)
//! or `FRE1` + one format byte + a bincode `Entry`. The format byte names the
//! binary layout of the body, so the reader never has to guess:
//!
//! | byte | written by | body layout |
//! |------|------------|-------------|
//! | `1`  | v0.41.4 and earlier; this build whenever no column carries `char_width` | `ColumnMetadata` without `char_width` |
//! | `2`  | this build, for an entry with a `char(n)` column | `ColumnMetadata` with `char_width` |
//! | else | nothing yet | refused by name, never read as another layout |
//!
//! This module is plain code over bytes on purpose: it is extracted to Lean
//! (`specs/lean4-rust`, module `RaftFrame`) and the dispatch is proved total
//! there. Keep it free of generics, traits and allocation.

/// Magic prefix of a tagged entry (W1.19c). See `SledLogStore` for why a bare
/// entry cannot start with it.
pub(crate) const ENTRY_MAGIC: [u8; 4] = *b"FRE1";

/// Format byte of the layout without `ColumnMetadata::char_width`.
pub(crate) const FORMAT_PRE_CHAR_WIDTH: u8 = 1;

/// Format byte of the layout with `ColumnMetadata::char_width`.
pub(crate) const FORMAT_CHAR_WIDTH: u8 = 2;

/// Length of `ENTRY_MAGIC` plus the format byte.
pub(crate) const TAGGED_HEADER_LEN: usize = 5;

/// What the first bytes of a stored entry say about the rest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EntryFrame {
    /// No magic: a bare bincode `Entry`, from before the frame existed.
    Bare,
    /// `FRE1` + [`FORMAT_PRE_CHAR_WIDTH`].
    PreCharWidth,
    /// `FRE1` + [`FORMAT_CHAR_WIDTH`].
    CharWidth,
    /// `FRE1` + a format byte this build does not know.
    Unsupported(u8),
}

/// Classify a stored entry by its header. Total: every byte string maps to
/// exactly one frame, and only the two known format bytes map to a layout.
pub(crate) fn classify(bytes: &[u8]) -> EntryFrame {
    if bytes.len() < TAGGED_HEADER_LEN
        || bytes[0] != ENTRY_MAGIC[0]
        || bytes[1] != ENTRY_MAGIC[1]
        || bytes[2] != ENTRY_MAGIC[2]
        || bytes[3] != ENTRY_MAGIC[3]
    {
        return EntryFrame::Bare;
    }
    format_frame(bytes[4])
}

/// The frame a tagged entry's format byte names.
pub(crate) fn format_frame(format: u8) -> EntryFrame {
    if format == FORMAT_PRE_CHAR_WIDTH {
        EntryFrame::PreCharWidth
    } else if format == FORMAT_CHAR_WIDTH {
        EntryFrame::CharWidth
    } else {
        EntryFrame::Unsupported(format)
    }
}

/// The format byte to write for a body encoded with (`true`) or without
/// (`false`) `char_width`. Inverse of [`format_frame`] on the known bytes.
pub(crate) fn format_byte(carries_char_width: bool) -> u8 {
    if carries_char_width {
        FORMAT_CHAR_WIDTH
    } else {
        FORMAT_PRE_CHAR_WIDTH
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The format bytes are a shipped contract: v0.41.4 writes and reads `1`.
    #[test]
    fn format_bytes_are_pinned() {
        assert_eq!(ENTRY_MAGIC, *b"FRE1");
        assert_eq!(FORMAT_PRE_CHAR_WIDTH, 1);
        assert_eq!(FORMAT_CHAR_WIDTH, 2);
    }

    #[test]
    fn every_format_byte_maps_to_exactly_one_frame() {
        for byte in 0..=u8::MAX {
            let frame = classify(&[b'F', b'R', b'E', b'1', byte, 0]);
            match byte {
                1 => assert_eq!(frame, EntryFrame::PreCharWidth),
                2 => assert_eq!(frame, EntryFrame::CharWidth),
                other => assert_eq!(frame, EntryFrame::Unsupported(other)),
            }
        }
    }

    #[test]
    fn a_short_or_unmagicked_entry_is_bare() {
        assert_eq!(classify(b""), EntryFrame::Bare);
        assert_eq!(classify(b"FRE1"), EntryFrame::Bare);
        assert_eq!(classify(b"FRE2\x01"), EntryFrame::Bare);
        assert_eq!(classify(&[3, 0, 0, 0, 0, 0, 0, 0]), EntryFrame::Bare);
    }

    #[test]
    fn the_written_byte_classifies_back_to_its_layout() {
        assert_eq!(format_frame(format_byte(false)), EntryFrame::PreCharWidth);
        assert_eq!(format_frame(format_byte(true)), EntryFrame::CharWidth);
    }
}

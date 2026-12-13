//! Module: The `fnf` data file writer: turns the partition stream into frames, a directory and a footer.
//! Correctness: Every partition ends in a frame marked last, and the footer is written only after all of them.
//! Last revised: 2026-12-13
//! Last changed: The directory records each slot's starting chain state.
//!
//! The caller feeds the bytes of each partition with [`Framer::write`] and
//! marks its end with [`Framer::end_partition`]. The framer holds one frame
//! body at a time and hands encoded bytes back through [`Framer::pending`],
//! so its memory does not grow with the partition or the file, apart from the
//! directory (`DIRECTORY_ENTRY_LEN` bytes per slot).
//!
//! File layout: header, frames, directory, footer.

use super::chain::ChainWriter;
use super::directory::{Directory, MAX_FRAME_BODY};
use super::footer::Footer;
use super::frame::FRAME_HEAD_LEN;
use super::header::{Header, HEADER_LEN};
use super::pack::Packer;
use super::FnfError;

/// Default frame body size.
pub const DEFAULT_FRAME_BODY: u32 = 32 * 1024;
/// Default distance between directory entries, in partition stream bytes.
pub const DEFAULT_STRIDE: u32 = 32 * 1024;

/// Sizes a writer records in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FramerConfig {
    /// Largest frame body, in bytes. A partition longer than this is split.
    pub frame_body: u32,
    /// A directory entry is written at the first frame that starts at least
    /// this many stream bytes after the previous entry.
    pub stride: u32,
}

impl Default for FramerConfig {
    fn default() -> Self {
        Self {
            frame_body: DEFAULT_FRAME_BODY,
            stride: DEFAULT_STRIDE,
        }
    }
}

/// Writes one `fnf` data file.
#[derive(Debug)]
pub struct Framer {
    frame_body: usize,
    chain: ChainWriter,
    body: Vec<u8>,
    packer: Packer,
    out: Vec<u8>,
    directory: Directory,
    data_crc: u32,
    partitions: u64,
    tokens: Option<(i64, i64)>,
}

impl Framer {
    /// Starts a file whose frame bodies are stored as written. The encoded
    /// header is the first pending output.
    pub fn new(header: &Header, config: FramerConfig) -> Result<Self, FnfError> {
        Self::with_compression(header, config, crate::compression::Compression::None)
    }

    /// Starts a file whose frame bodies are compressed with `compression`.
    /// The header's flags are set to name the codec.
    pub fn with_compression(
        header: &Header,
        config: FramerConfig,
        compression: crate::compression::Compression,
    ) -> Result<Self, FnfError> {
        let packer = Packer::new(compression);
        let header = &Header {
            flags: packer.codec().flags(),
            ..*header
        };
        if config.frame_body == 0 || config.frame_body > MAX_FRAME_BODY || config.stride == 0 {
            return Err(FnfError::ChainMisuse {
                why: "frame body size or directory stride is out of range",
            });
        }
        let max_frame_len = config.frame_body + FRAME_HEAD_LEN as u32;
        let mut out = Vec::with_capacity(HEADER_LEN + config.frame_body as usize + 64);
        out.extend_from_slice(&header.encode());
        Ok(Self {
            frame_body: config.frame_body as usize,
            chain: ChainWriter::new(HEADER_LEN as u64, max_frame_len)?,
            body: Vec::with_capacity(config.frame_body as usize),
            packer,
            out,
            directory: Directory::new(max_frame_len, config.stride),
            data_crc: 0,
            partitions: 0,
            tokens: None,
        })
    }

    /// Partition stream bytes accepted so far, framed or not.
    pub fn logical_len(&self) -> u64 {
        self.directory.logical_len() + self.body.len() as u64
    }

    /// Encoded file bytes not yet taken. The caller writes them out in order
    /// and clears the buffer.
    pub fn pending(&mut self) -> &mut Vec<u8> {
        &mut self.out
    }

    /// Appends bytes of the open partition, opening one if none is.
    pub fn write(&mut self, mut bytes: &[u8]) -> Result<(), FnfError> {
        while !bytes.is_empty() {
            // A full body is emitted only once more bytes arrive, so the
            // frame that ends a partition is never empty.
            if self.body.len() == self.frame_body {
                self.emit(false)?;
            }
            let take = (self.frame_body - self.body.len()).min(bytes.len());
            self.body.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
        }
        Ok(())
    }

    /// Ends the open partition, whose key has token `token`.
    pub fn end_partition(&mut self, token: i64) -> Result<(), FnfError> {
        if self.body.is_empty() {
            return Err(FnfError::ChainMisuse {
                why: "a partition was ended with no bytes written",
            });
        }
        self.emit(true)?;
        self.partitions += 1;
        self.tokens = Some(match self.tokens {
            None => (token, token),
            Some((min, max)) => (min.min(token), max.max(token)),
        });
        Ok(())
    }

    /// Encodes the held body as one frame.
    fn emit(&mut self, last: bool) -> Result<(), FnfError> {
        let before = self.out.len();
        let state = self.chain.state();
        let (file, packed) = match self.packer.pack(&self.body)? {
            Some(packed) => (
                self.chain
                    .append_stored(packed, true, last, &mut self.out)?,
                true,
            ),
            None => (self.chain.append(&self.body, last, &mut self.out)?, false),
        };
        self.data_crc = crc32c::crc32c_append(self.data_crc, &self.out[before..]);
        self.directory.note_frame(
            file,
            self.chain.offset(),
            self.body.len() as u64,
            &state.next_head(last, packed),
        )?;
        self.body.clear();
        Ok(())
    }

    /// Ends the file: returns the bytes still pending followed by the
    /// directory and the footer. Refused while a partition is open.
    pub fn finish(mut self) -> Result<Vec<u8>, FnfError> {
        if !self.body.is_empty() || self.chain.in_partition() {
            return Err(FnfError::ChainMisuse {
                why: "the file was finished inside a partition",
            });
        }
        let index = self.directory.encode();
        let (min_token, max_token) = self.tokens.unwrap_or((0, 0));
        let footer = Footer {
            partition_count: self.partitions,
            min_token,
            max_token,
            data_crc32c: self.data_crc,
            index_off: self.directory.frames_end(),
            index_len: index.len() as u64,
            index_crc32c: crc32c::crc32c(&index),
        };
        self.out.extend_from_slice(&index);
        self.out.extend_from_slice(&footer.encode());
        Ok(self.out)
    }
}

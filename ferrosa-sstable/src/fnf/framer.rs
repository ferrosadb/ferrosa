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

//! Module: The `fnf` data file writer: turns the partition stream into frames, a directory and a footer.
//! Correctness: Every partition ends in a frame marked last, and the footer is written only after all of them.
//! Last revised: 2026-12-13
//! Last changed: Frame bodies are compressed a bounded batch at a time on the SSTable compression pool.
//!
//! The caller feeds the bytes of each partition with [`Framer::write`] and
//! marks its end with [`Framer::end_partition`]. Full frame bodies wait in a
//! batch of at most the SSTable compression batch size; a full batch is
//! compressed in parallel on the shared SSTable compression pool (the one BTI
//! chunks use), then framed one body at a time in the order written, because
//! each frame's offset depends on the stored size of every frame before it.
//! Encoded bytes come back through [`Framer::pending`]. Memory is bounded by
//! the batch, not the partition or the file, apart from the directory
//! (`DIRECTORY_ENTRY_LEN` bytes per slot).
//!
//! File layout: header, frames, directory, footer.

use super::chain::ChainWriter;
use super::directory::{Directory, MAX_FRAME_BODY};
use super::footer::Footer;
use super::frame::FRAME_HEAD_LEN;
use super::header::{Header, HEADER_LEN};
use super::pack::{FrameCodec, Packer};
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
    /// Full bodies waiting to be compressed and framed, with their LAST flag.
    queued: Vec<(Vec<u8>, bool)>,
    /// Partition stream bytes in `queued`.
    queued_len: u64,
    /// Emptied body buffers, reused so a steady stream allocates none.
    spare: Vec<Vec<u8>>,
    /// Bodies per batch.
    batch: usize,
    /// Where a batch is compressed; `None` compresses on the writer thread.
    parallel: Option<&'static rayon::ThreadPool>,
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
        let packer = Packer::new(compression)?;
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
            queued: Vec::new(),
            queued_len: 0,
            spare: Vec::new(),
            batch: crate::writer::compression_batch_chunks().max(1),
            parallel: crate::writer::compression_pool(),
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
        self.directory.logical_len() + self.queued_len + self.body.len() as u64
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
                self.queue(false)?;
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
        self.queue(true)?;
        self.partitions += 1;
        self.tokens = Some(match self.tokens {
            None => (token, token),
            Some((min, max)) => (min.min(token), max.max(token)),
        });
        Ok(())
    }

    /// Moves the held body into the batch, framing the batch when it is full.
    fn queue(&mut self, last: bool) -> Result<(), FnfError> {
        let fresh = self
            .spare
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(self.frame_body));
        let body = std::mem::replace(&mut self.body, fresh);
        self.queued_len += body.len() as u64;
        self.queued.push((body, last));
        if self.queued.len() >= self.batch {
            self.flush()?;
        }
        Ok(())
    }

    /// Compresses the batch, in parallel when a pool exists and the codec
    /// does something, then frames each body in the order it was written.
    fn flush(&mut self) -> Result<(), FnfError> {
        if self.queued.is_empty() {
            return Ok(());
        }
        let parallel = self
            .parallel
            .filter(|_| self.packer.codec() != FrameCodec::None && self.queued.len() > 1);
        let packer = &self.packer;
        let pack = |(body, _): &(Vec<u8>, bool)| packer.pack_owned(body);
        let packed: Vec<Option<Vec<u8>>> = match parallel {
            Some(pool) => {
                use rayon::prelude::*;
                pool.install(|| self.queued.par_iter().map(pack).collect::<Result<_, _>>())?
            }
            None => self.queued.iter().map(pack).collect::<Result<_, _>>()?,
        };
        let queued = std::mem::take(&mut self.queued);
        for ((mut body, last), stored) in queued.into_iter().zip(packed) {
            self.emit(&body, stored.as_deref(), last)?;
            body.clear();
            self.spare.push(body);
        }
        self.queued_len = 0;
        Ok(())
    }

    /// Encodes `body` as one frame, stored as `packed` when that is given.
    fn emit(&mut self, body: &[u8], packed: Option<&[u8]>, last: bool) -> Result<(), FnfError> {
        let before = self.out.len();
        let state = self.chain.state();
        let file = match packed {
            Some(stored) => self
                .chain
                .append_stored(stored, true, last, &mut self.out)?,
            None => self.chain.append(body, last, &mut self.out)?,
        };
        self.data_crc = crc32c::crc32c_append(self.data_crc, &self.out[before..]);
        self.directory.note_frame(
            file,
            self.chain.offset(),
            body.len() as u64,
            &state.next_head(last, packed.is_some()),
        )?;
        Ok(())
    }

    /// Ends the file: returns the bytes still pending followed by the
    /// directory and the footer. Refused while a partition is open.
    pub fn finish(mut self) -> Result<Vec<u8>, FnfError> {
        self.flush()?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::Compression;

    fn header() -> Header {
        Header {
            version: super::super::VERSION,
            flags: 0,
            generation: 1,
            partition_count_hint: 0,
            file_id: [3; 16],
        }
    }

    /// A compressible stream of `frames` frame bodies of `body` bytes, each
    /// starting with `tag` so the pack record can be told apart from other
    /// tests' frames.
    fn stream(tag: u64, frames: usize, body: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(frames * body);
        for i in 0..frames {
            let mut frame = vec![(i % 7) as u8; body];
            frame[..8].copy_from_slice(&tag.to_le_bytes());
            bytes.extend_from_slice(&frame);
        }
        bytes
    }

    fn write_file(mut framer: Framer, bytes: &[u8], partition: usize) -> Vec<u8> {
        let mut file = Vec::new();
        for (i, part) in bytes.chunks(partition).enumerate() {
            framer.write(part).unwrap();
            file.append(framer.pending());
            framer.end_partition(i as i64).unwrap();
            file.append(framer.pending());
        }
        file.extend_from_slice(&framer.finish().unwrap());
        file
    }

    /// No `fnf` header flag names Snappy or Deflate (ferrosa only reads those
    /// in Cassandra's BTI files), so a framer configured with either is
    /// refused before it writes a header.
    #[test]
    fn a_framer_refuses_codecs_no_header_can_name() {
        let config = FramerConfig {
            frame_body: 1024,
            stride: 4096,
        };
        for codec in [Compression::Snappy, Compression::Deflate] {
            assert!(
                matches!(
                    Framer::with_compression(&header(), config, codec.clone()),
                    Err(FnfError::ChainMisuse { .. })
                ),
                "{codec:?} must be refused"
            );
        }
    }

    /// Frame bodies are compressed on the SSTable compression pool, as BTI
    /// chunks are, not on the thread that writes the table.
    #[test]
    fn frame_bodies_are_compressed_off_the_writer_thread() {
        let tag = 0x5041_434b_5f4f_4646;
        let config = FramerConfig {
            frame_body: 1024,
            stride: 4096,
        };
        let framer = Framer::with_compression(&header(), config, Compression::Lz4).unwrap();
        write_file(framer, &stream(tag, 256, 1024), 16 * 1024);
        let here = std::thread::current().id();
        let ours: Vec<_> = super::super::pack::PACKED_ON
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(t, _)| *t == tag)
            .copied()
            .collect();
        assert_eq!(ours.len(), 256, "every frame body was packed once");
        let on_writer = ours.iter().filter(|(_, thread)| *thread == here).count();
        assert_eq!(
            on_writer, 0,
            "{on_writer} of 256 frame bodies were compressed on the writer thread"
        );
    }

    /// Batching and parallel compression change nothing in the file: it is
    /// byte for byte what one frame at a time produces, and it reads back.
    #[test]
    fn a_batched_file_is_the_file_one_frame_at_a_time_writes() {
        for (frames, partition) in [(1usize, 1024usize), (3, 1000), (300, 5000), (300, 1 << 20)] {
            let bytes = stream(7, frames, 1024);
            let config = FramerConfig {
                frame_body: 1024,
                stride: 4096,
            };
            let batched = Framer::with_compression(&header(), config, Compression::Lz4).unwrap();
            let mut serial = Framer::with_compression(&header(), config, Compression::Lz4).unwrap();
            serial.parallel = None;
            let a = write_file(batched, &bytes, partition);
            let b = write_file(serial, &bytes, partition);
            assert_eq!(a, b, "frames={frames} partition={partition}");
            let opened = super::super::directory::Directory::open(&a).unwrap();
            assert_eq!(opened.directory.logical_len(), bytes.len() as u64);
        }
    }
}

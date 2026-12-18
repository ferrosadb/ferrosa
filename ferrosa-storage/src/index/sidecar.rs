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

//! Per-SSTable scalar index sidecar files, read through a memory map.
//!
//! Correctness: correct when a key's postings come back in row order —
//! `(partition key, clustering)` — exactly once each, a corrupt file is
//! refused at open rather than half-read, and a reader's heap does not grow
//! with the file.
//! Last revised: 2026-12-03
//! Last changed: v3 format — the v2 layout with postings in TYPED order
//! ([`PostingOrder`]: partition key bytes, then the table's clustering
//! comparator) instead of raw clustering bytes, which put `-1` after `1`.
//! A v2 file is converted at open, like v1, unless the table's clustering
//! order is bytewise compatible, in which case its order already is the
//! typed order and it is read as it is (t_81752c74).
//!
//! ## Why a map
//!
//! The store view holds a reader for every SSTable's every index for as long
//! as the SSTable lives. v1 readers `std::fs::read` the whole file and
//! deserialize it into owned entries, so index memory was O(every posting on
//! the node), resident. A v2 reader maps the file: its heap is a handful of
//! words, entries are decoded in place from the mapping, and the mapped pages
//! are clean and file-backed — the kernel reclaims them under memory pressure
//! (and a cgroup reclaims them before an OOM kill) and faults them back in on
//! the next read. Random access is a binary search over the offset table.
//!
//! Mapping is only safe because a sidecar file is immutable once published:
//! every writer writes a temp file, fsyncs it and renames it into place, so a
//! mapped file is never truncated underneath a reader (truncation is what
//! turns a mapped read into SIGBUS). Deleting a mapped file is safe; the
//! mapping keeps the inode alive.
//!
//! ## File format (v3)
//!
//! ```text
//! +------- Header (17 bytes) --------+
//! | magic:       b"FXSI" (4 bytes)   |
//! | version:     u8 = 3  (1 byte)    |
//! | entry_count: u64 LE  (8 bytes)   |
//! | header_crc:  u32 LE  (4 bytes)   |  <- CRC32 of the first 13 bytes
//! +----------------------------------+
//! | entries, sorted by (key bytes, partition key bytes, clustering key by
//! | the table's ClusteringComparator), unique:
//! |   key_len u32 | key | pk_len u32 | pk | ck_len u32 | ck
//! +----------------------------------+
//! | offsets: entry_count x u64 LE — file offset of each entry
//! +------- Footer (16 bytes) --------+
//! | offsets_start: u64 LE            |
//! | body_crc:      u32 LE            |  <- CRC32 of entries + offsets
//! | footer_magic:  b"FXSE"           |
//! +----------------------------------+
//! ```
//!
//! v2 is the same layout with the clustering key compared as raw bytes. The
//! table's clustering types are not in the file (a sidecar is per index, the
//! schema is the table's), so the reader is handed the table's
//! [`PostingOrder`] at open; schema evolution cannot change clustering
//! types, so the order a file was written in never changes under it.
//!
//! v1 (the same header with version 1, then entries sorted by index key only,
//! no offsets, no footer) cannot be binary-searched in place and its
//! within-key order is arrival order.
//!
//! [`SidecarReader::open`] converts a v1 file, and a v2 file whose table
//! order is not bytewise compatible, to v3 — streamed through
//! [`crate::external_sort::ExternalSorter`], so the conversion's memory is
//! bounded by the spill threshold — rewrites it atomically, logs it, and maps
//! the result. A v2 file of a bytewise-compatible table is mapped as it is:
//! byte order IS its typed order, so rewriting it would change nothing.

// index sidecars are written and merged by flush and compaction (background), not on the request path.
#![allow(clippy::result_large_err)]

use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use ferrosa_index::{IndexError, IndexKey, IndexResult, RowPosition};

use super::PostingOrder;

/// Magic bytes identifying a sidecar index file.
const SIDECAR_MAGIC: &[u8; 4] = b"FXSI";

/// The legacy format: entries sorted by key only, no offsets, no footer.
const SIDECAR_VERSION_V1: u8 = 1;

/// The v3 layout with clustering keys in raw byte order.
const SIDECAR_VERSION_V2: u8 = 2;

/// Current sidecar format version: postings in typed [`PostingOrder`].
const SIDECAR_VERSION: u8 = 3;

/// Header size: magic(4) + version(1) + entry_count(8) + crc(4) = 17.
const HEADER_SIZE: usize = 17;

/// Bytes before the CRC field: magic(4) + version(1) + entry_count(8) = 13.
const CRC_INPUT_SIZE: usize = 13;

/// Footer magic, closing a v2 file.
const FOOTER_MAGIC: &[u8; 4] = b"FXSE";

/// Footer size: offsets_start(8) + body_crc(4) + magic(4) = 16.
const FOOTER_SIZE: usize = 16;

/// Width of one offset-table slot.
const OFFSET_SIZE: usize = 8;

// ── Borrowed postings ────────────────────────────────────────────────────────

/// A row position borrowed from a sidecar mapping (or a memtable posting
/// list). Like [`RowPosition`] it is not `Ord`: postings are ordered by
/// [`PostingOrder`], which compares clustering keys by
/// the table's column types (t_81752c74).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowPositionRef<'a> {
    pub partition_key: &'a [u8],
    pub clustering_key: &'a [u8],
}

impl RowPositionRef<'_> {
    /// An owned copy.
    pub fn to_owned_position(&self) -> RowPosition {
        RowPosition {
            partition_key: self.partition_key.to_vec(),
            clustering_key: self.clustering_key.to_vec(),
        }
    }
}

impl<'a> From<&'a RowPosition> for RowPositionRef<'a> {
    fn from(position: &'a RowPosition) -> Self {
        Self {
            partition_key: &position.partition_key,
            clustering_key: &position.clustering_key,
        }
    }
}

/// One decoded entry, borrowed from the sidecar bytes.
#[derive(Debug, Clone, Copy)]
struct EntryRef<'a> {
    key: &'a [u8],
    position: RowPositionRef<'a>,
    /// Encoded length, for walking the body sequentially.
    len: usize,
}

// ── Writer ───────────────────────────────────────────────────────────────────

/// Somewhere postings already live, able to hand them over in `(key, row)`
/// order without first copying them into a `Vec`.
///
/// This is the flush path's half of the streaming contract. A memtable index
/// already holds its postings sorted — in-order traversal yields exactly
/// `posting_order` — so the sidecar can be written straight out of the tree,
/// one borrowed entry at a time. Handing the writer a `Vec` instead cost three
/// full copies of the index: the traversal built one, the flatten cloned the
/// key once per posting, and the writer took its own `to_vec` to sort.
///
/// `visit` stops at the first `Err` the visitor returns, and returns it.
pub trait SidecarSource {
    /// Offer every posting, in `(key, row)` order.
    fn visit(
        &self,
        visitor: &mut dyn FnMut(&IndexKey, &RowPosition) -> IndexResult<()>,
    ) -> IndexResult<()>;

    /// Whether the source holds no postings at all, answered without walking.
    ///
    /// An index with nothing in it gets no sidecar file: a directory listing
    /// feeds both the SSTable manifest and the S3 upload set, so a file that
    /// exists only to say "empty" is a file every one of those has to carry.
    /// The flush needs the answer BEFORE it opens anything, which is why this
    /// is on the source rather than inferred from a write that returned zero.
    fn is_empty(&self) -> bool;
}

/// Writes a sidecar index file with CRC32-validated header.
pub struct SidecarWriter;

impl SidecarWriter {
    /// Write a sidecar index file. Entries are sorted by index key, then row
    /// position in `order`, and deduplicated before writing.
    pub fn write(
        path: &Path,
        entries: &[(IndexKey, RowPosition)],
        order: &PostingOrder,
    ) -> IndexResult<()> {
        let sorted = sorted_unique(entries.to_vec(), order);
        Self::write_sorted(path, sorted.into_iter().map(Ok), order)?;
        Ok(())
    }

    /// Stream entries already in `(key, row)` `order` into a v3 sidecar at
    /// `path`, returning the number written. Adjacent duplicates are dropped;
    /// an entry out of order is refused (the reader's binary search and the
    /// store's ordered merge both depend on the order).
    ///
    /// Memory is one entry plus two write buffers: the body and the offset
    /// table stream to separate temp files, which are joined, fsynced and
    /// renamed into place — so a published sidecar is never truncated or
    /// rewritten under a reader that has it mapped.
    pub fn write_sorted<I>(path: &Path, entries: I, order: &PostingOrder) -> IndexResult<u64>
    where
        I: IntoIterator<Item = IndexResult<(IndexKey, RowPosition)>>,
    {
        Self::write_streaming(path, order, |sink| {
            for entry in entries {
                let (key, position) = entry?;
                sink.push(&key.0, RowPositionRef::from(&position))?;
            }
            Ok(())
        })
    }

    /// Stream a [`SidecarSource`]'s postings into a v3 sidecar at `path`,
    /// returning the number written. The source must yield them in `order`.
    ///
    /// The same guarantees as [`write_sorted`](Self::write_sorted), without
    /// the source having to own its entries in a `Vec` first: this is what
    /// lets a flush write a memtable index's sidecar in memory that does not
    /// grow with the index.
    pub fn write_from_source(
        path: &Path,
        source: &dyn SidecarSource,
        order: &PostingOrder,
    ) -> IndexResult<u64> {
        Self::write_streaming(path, order, |sink| {
            source.visit(&mut |key, position| sink.push(&key.0, RowPositionRef::from(position)))
        })
    }

    /// The temp-file, fsync and rename dance both streaming writers share.
    fn write_streaming(
        path: &Path,
        order: &PostingOrder,
        fill: impl FnOnce(&mut Sink) -> IndexResult<()>,
    ) -> IndexResult<u64> {
        let body_path = temp_sibling(path, "body");
        let offsets_path = temp_sibling(path, "offsets");
        let result = (|| {
            let mut sink = Sink::create(&body_path, &offsets_path, order.clone())?;
            fill(&mut sink)?;
            sink.finish(&offsets_path)
        })();
        if let Err(error) = std::fs::remove_file(&offsets_path) {
            if error.kind() != std::io::ErrorKind::NotFound {
                tracing::warn!(%error, path = %offsets_path.display(), "sidecar: could not remove the offset-table temp file");
            }
        }
        let count = match result {
            Ok(count) => count,
            Err(error) => {
                if let Err(cleanup) = std::fs::remove_file(&body_path) {
                    tracing::warn!(%cleanup, path = %body_path.display(), "sidecar: could not remove a failed write's temp file");
                }
                return Err(error);
            }
        };
        std::fs::rename(&body_path, path)?;
        sync_parent_dir(path)?;
        Ok(count)
    }
}

/// `entries` sorted by index key, then row position in `order`, with exact
/// repeats dropped. Row-ordered postings let an index read merge the
/// memtable's and every sidecar's postings, and resume after a row, holding
/// only one cursor per source (t_50c8bc7d).
fn sorted_unique(
    mut entries: Vec<(IndexKey, RowPosition)>,
    order: &PostingOrder,
) -> Vec<(IndexKey, RowPosition)> {
    entries.sort_by(|a, b| {
        order.entries(
            (&a.0 .0, RowPositionRef::from(&a.1)),
            (&b.0 .0, RowPositionRef::from(&b.1)),
        )
    });
    entries.dedup();
    entries
}

/// A temp path beside `path` — same directory, so the final rename is atomic.
fn temp_sibling(path: &Path, role: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    let name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    path.with_file_name(format!(".{name}.{role}.{}.{nanos}.tmp", std::process::id()))
}

/// fsync the directory holding `path`, so a completed rename survives a crash.
fn sync_parent_dir(path: &Path) -> IndexResult<()> {
    let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) else {
        return Ok(());
    };
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

/// Write the body to `body_path` and the offset table to `offsets_path`, then
/// append the table and footer to the body and fill in the header.
/// The streaming half of the v3 writer: everything that can be done knowing
/// only the entry in hand.
///
/// It exists so a caller that holds its postings somewhere already — a
/// memtable index, a merge of sidecars — can hand them over one borrowed
/// entry at a time instead of building a `Vec` for the writer to copy. Its
/// buffers are reused, so a push allocates nothing after the first few.
struct Sink {
    body: BufWriter<std::fs::File>,
    offsets: BufWriter<std::fs::File>,
    crc: crc32fast::Hasher,
    position: u64,
    count: u64,
    encoded: Vec<u8>,
    previous: Option<(Vec<u8>, RowPosition)>,
    order: PostingOrder,
}

impl Sink {
    fn create(body_path: &Path, offsets_path: &Path, order: PostingOrder) -> IndexResult<Self> {
        let mut body = BufWriter::new(std::fs::File::create(body_path)?);
        let offsets = BufWriter::new(std::fs::File::create(offsets_path)?);
        body.write_all(&[0u8; HEADER_SIZE])?;
        Ok(Self {
            body,
            offsets,
            crc: crc32fast::Hasher::new(),
            position: HEADER_SIZE as u64,
            count: 0,
            encoded: Vec::new(),
            previous: None,
            order,
        })
    }

    /// Append one entry, which must not sort before the last one written.
    /// A repeat is dropped (the reader's binary search and the store's
    /// ordered merge both assume unique, ascending entries).
    fn push(&mut self, key: &[u8], position: RowPositionRef<'_>) -> IndexResult<()> {
        if let Some((prev_key, prev_position)) = &self.previous {
            match self.order.entries(
                (prev_key.as_slice(), RowPositionRef::from(prev_position)),
                (key, position),
            ) {
                std::cmp::Ordering::Equal => return Ok(()),
                std::cmp::Ordering::Greater => {
                    return Err(IndexError::Corrupt(
                        "sidecar writer: entries out of (key, row) order".into(),
                    ))
                }
                std::cmp::Ordering::Less => {}
            }
        }
        self.encoded.clear();
        encode_entry_into(&mut self.encoded, key, position);
        self.body.write_all(&self.encoded)?;
        self.crc.update(&self.encoded);
        self.offsets.write_all(&self.position.to_le_bytes())?;
        self.position += self.encoded.len() as u64;
        self.count += 1;
        match &mut self.previous {
            // Reuse the buffers rather than allocating a new owned entry per
            // push: the writer holds exactly one entry, whatever it is fed.
            Some((prev_key, prev_position)) => {
                prev_key.clear();
                prev_key.extend_from_slice(key);
                prev_position.partition_key.clear();
                prev_position
                    .partition_key
                    .extend_from_slice(position.partition_key);
                prev_position.clustering_key.clear();
                prev_position
                    .clustering_key
                    .extend_from_slice(position.clustering_key);
            }
            slot @ None => *slot = Some((key.to_vec(), position.to_owned_position())),
        }
        Ok(())
    }

    fn finish(self, offsets_path: &Path) -> IndexResult<u64> {
        let Self {
            mut body,
            mut offsets,
            mut crc,
            position,
            count,
            ..
        } = self;
        offsets.flush()?;
        drop(offsets);

        let offsets_start = position;
        let mut table = std::io::BufReader::new(std::fs::File::open(offsets_path)?);
        let mut chunk = [0u8; 64 * 1024];
        loop {
            let read = table.read(&mut chunk)?;
            if read == 0 {
                break;
            }
            body.write_all(&chunk[..read])?;
            crc.update(&chunk[..read]);
        }
        body.write_all(&offsets_start.to_le_bytes())?;
        body.write_all(&crc.finalize().to_le_bytes())?;
        body.write_all(FOOTER_MAGIC)?;
        let mut file = body.into_inner().map_err(|error| error.into_error())?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&header_bytes(SIDECAR_VERSION, count))?;
        file.sync_all()?;
        Ok(count)
    }
}

/// The 17-byte header for `version` and `count`.
fn header_bytes(version: u8, count: u64) -> [u8; HEADER_SIZE] {
    let mut header = [0u8; HEADER_SIZE];
    header[..4].copy_from_slice(SIDECAR_MAGIC);
    header[4] = version;
    header[5..CRC_INPUT_SIZE].copy_from_slice(&count.to_le_bytes());
    let crc = crc32fast::hash(&header[..CRC_INPUT_SIZE]);
    header[CRC_INPUT_SIZE..].copy_from_slice(&crc.to_le_bytes());
    header
}

/// One entry in the wire encoding shared by v1 and v2.
fn encode_entry(key: &IndexKey, position: &RowPosition) -> Vec<u8> {
    let mut buf = Vec::with_capacity(
        12 + key.0.len() + position.partition_key.len() + position.clustering_key.len(),
    );
    encode_entry_into(&mut buf, &key.0, RowPositionRef::from(position));
    buf
}

/// `encode_entry` into a caller-owned buffer, so a streaming writer can reuse
/// one buffer for every entry instead of allocating per posting.
fn encode_entry_into(buf: &mut Vec<u8>, key: &[u8], position: RowPositionRef<'_>) {
    for field in [key, position.partition_key, position.clustering_key] {
        buf.extend_from_slice(&(field.len() as u32).to_le_bytes());
        buf.extend_from_slice(field);
    }
}

/// Serialize sorted, unique entries into a complete v3 image in memory — for
/// in-memory flush targets, which have no file to map.
fn encode_v2_in_memory(sorted: &[(IndexKey, RowPosition)]) -> Vec<u8> {
    let mut image = header_bytes(SIDECAR_VERSION, sorted.len() as u64).to_vec();
    let mut offsets = Vec::with_capacity(sorted.len() * OFFSET_SIZE);
    for (key, position) in sorted {
        offsets.extend_from_slice(&(image.len() as u64).to_le_bytes());
        image.extend_from_slice(&encode_entry(key, position));
    }
    let offsets_start = image.len() as u64;
    image.extend_from_slice(&offsets);
    let crc = crc32fast::hash(&image[HEADER_SIZE..]);
    image.extend_from_slice(&offsets_start.to_le_bytes());
    image.extend_from_slice(&crc.to_le_bytes());
    image.extend_from_slice(FOOTER_MAGIC);
    image
}

// ── Reader ───────────────────────────────────────────────────────────────────

/// A memory-mapped sidecar, counted in the `index_sidecar_mapped_*` gauges
/// for exactly the life of the mapping.
struct MappedSidecar {
    map: memmap2::Mmap,
}

impl MappedSidecar {
    fn new(map: memmap2::Mmap) -> Self {
        crate::metrics::index_sidecar_mapped(map.len() as u64);
        Self { map }
    }
}

impl Drop for MappedSidecar {
    fn drop(&mut self) {
        crate::metrics::index_sidecar_unmapped(self.map.len() as u64);
    }
}

/// The bytes a reader decodes from.
#[derive(Clone)]
enum SidecarBytes {
    /// A published file, memory-mapped: reclaimable page cache, not heap.
    Mapped(Arc<MappedSidecar>),
    /// An in-memory image, for flush targets with no file (in-memory stores).
    Heap(Arc<[u8]>),
    /// A file with no entries.
    Empty,
}

impl SidecarBytes {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Mapped(mapped) => &mapped.map,
            Self::Heap(bytes) => bytes,
            Self::Empty => &[],
        }
    }
}

/// Reads a v3 sidecar (or a v2 one whose byte order is its typed order):
/// header and footer validated, the whole body checked once at open, then
/// entries decoded in place from the mapping. Cloning is cheap — clones
/// share the mapping.
#[derive(Clone)]
pub struct SidecarReader {
    bytes: SidecarBytes,
    entry_count: u64,
    offsets_start: usize,
    /// The order the entries are in, which every seek searches by.
    order: PostingOrder,
}

impl std::fmt::Debug for SidecarReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let backing = match &self.bytes {
            SidecarBytes::Mapped(_) => "mapped",
            SidecarBytes::Heap(_) => "heap",
            SidecarBytes::Empty => "empty",
        };
        f.debug_struct("SidecarReader")
            .field("backing", &backing)
            .field("entry_count", &self.entry_count)
            .field("bytes", &self.bytes.as_slice().len())
            .finish()
    }
}

impl SidecarReader {
    /// Construct a reader over an in-memory image of `entries` (no disk I/O).
    /// Used by flush targets that have no file to map; a store backed by
    /// files maps the published sidecar instead.
    pub fn from_entries(entries: Vec<(IndexKey, RowPosition)>, order: &PostingOrder) -> Self {
        let sorted = sorted_unique(entries, order);
        let image = encode_v2_in_memory(&sorted);
        Self::from_bytes(SidecarBytes::Heap(Arc::from(image)), order)
            .expect("an image this module encoded is a valid v3 sidecar")
    }

    /// Open, validate and map the sidecar file of a table whose postings are
    /// ordered by `order`. A v1 file, and a v2 file whose byte order is not
    /// `order`, is first converted to v3 in place (bounded memory, atomic
    /// rename, logged). Returns `IndexError::Corrupt` for a bad magic, CRC,
    /// footer, entry or order.
    pub fn open(path: &Path, order: &PostingOrder) -> IndexResult<Self> {
        Self::open_bounded(path, order, 0)
    }

    /// [`Self::open`], re-entered at most once after a conversion.
    fn open_bounded(path: &Path, order: &PostingOrder, conversions: u8) -> IndexResult<Self> {
        let file = std::fs::File::open(path)?;
        let len = file.metadata()?.len();
        if (len as usize) < HEADER_SIZE {
            return Err(IndexError::Corrupt(
                "sidecar file too short for header".into(),
            ));
        }
        // SAFETY: sidecar files are immutable once published — every writer
        // renames a complete temp file into place and nothing truncates or
        // rewrites a published file — so the mapping's bytes cannot change
        // or shrink while this reader holds it.
        let map = unsafe { memmap2::Mmap::map(&file)? };
        drop(file);
        let version = validate_header(&map)?.0;
        if needs_conversion(version, order) {
            if conversions > 0 {
                return Err(IndexError::Corrupt(format!(
                    "sidecar {} is still version {version} after converting it",
                    path.display()
                )));
            }
            convert_file(path, &map, version, order)?;
            drop(map);
            return Self::open_bounded(path, order, conversions + 1);
        }
        #[cfg(unix)]
        if let Err(error) = map.advise(memmap2::Advice::Random) {
            // A readahead hint only; lookups are correct without it.
            tracing::debug!(%error, path = %path.display(), "sidecar: madvise(RANDOM) refused");
        }
        Self::from_bytes(
            SidecarBytes::Mapped(Arc::new(MappedSidecar::new(map))),
            order,
        )
    }

    /// Validate a v3 image (or a v2 image already in `order`) and build a
    /// reader over it.
    fn from_bytes(bytes: SidecarBytes, order: &PostingOrder) -> IndexResult<Self> {
        let data = bytes.as_slice();
        let (version, entry_count) = validate_header(data)?;
        if version != SIDECAR_VERSION && needs_conversion(version, order) {
            return Err(IndexError::Corrupt(format!(
                "sidecar version {version} is not in this table's posting order; \
                 it must be converted at open"
            )));
        }
        let offsets_start = validate_v2_body(data, entry_count, order)?;
        let bytes = if entry_count == 0 {
            SidecarBytes::Empty
        } else {
            bytes
        };
        Ok(Self {
            bytes,
            entry_count,
            offsets_start,
            order: order.clone(),
        })
    }

    /// The order this reader's entries are in.
    pub fn order(&self) -> &PostingOrder {
        &self.order
    }

    /// Number of entries in the sidecar index.
    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    /// Bytes this reader maps (or holds, for an in-memory image).
    pub fn byte_len(&self) -> usize {
        self.bytes.as_slice().len()
    }

    /// Whether the reader decodes from a memory map (not the heap).
    pub fn is_mapped(&self) -> bool {
        matches!(self.bytes, SidecarBytes::Mapped(_) | SidecarBytes::Empty)
    }

    /// Entry `index`, decoded in place. The body was checked entry by entry
    /// at open and the bytes are immutable, so decoding cannot fail here.
    fn entry(&self, index: u64) -> EntryRef<'_> {
        let data = self.bytes.as_slice();
        let slot = self.offsets_start + index as usize * OFFSET_SIZE;
        let offset = u64::from_le_bytes(
            data[slot..slot + OFFSET_SIZE]
                .try_into()
                .expect("offset slot is 8 bytes"),
        ) as usize;
        decode_entry(data, offset, self.offsets_start)
            .expect("sidecar entries were validated when the reader was opened")
    }

    /// The first entry index for which `before` is false; `before` must be
    /// true for a prefix of the entries and false after it.
    fn partition_point(&self, mut before: impl FnMut(&EntryRef<'_>) -> bool) -> u64 {
        let (mut low, mut high) = (0u64, self.entry_count);
        while low < high {
            let mid = low + (high - low) / 2;
            if before(&self.entry(mid)) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        low
    }

    /// Entries from index `start` while they carry `key`.
    fn key_run<'a>(&'a self, start: u64, key: &'a [u8]) -> impl Iterator<Item = EntryRef<'a>> + 'a {
        (start..self.entry_count)
            .map(move |index| self.entry(index))
            .take_while(move |entry| entry.key == key)
    }

    /// Every entry as `(key, position)`, in `(key, row)` order, borrowed from
    /// the mapping — one entry decoded at a time.
    pub fn entries_in_order(&self) -> impl Iterator<Item = (&[u8], RowPositionRef<'_>)> + '_ {
        (0..self.entry_count).map(move |index| {
            let entry = self.entry(index);
            (entry.key, entry.position)
        })
    }

    /// Returns all entries as `(IndexKey, RowPosition)` pairs. Materializes
    /// the file — for tests and offline tools, not the read path.
    pub fn all_entries(&self) -> Vec<(IndexKey, RowPosition)> {
        (0..self.entry_count)
            .map(|index| {
                let entry = self.entry(index);
                (
                    IndexKey(entry.key.to_vec()),
                    entry.position.to_owned_position(),
                )
            })
            .collect()
    }

    /// Point lookup: returns all `RowPosition`s whose key exactly matches.
    pub fn lookup(&self, key: &IndexKey) -> IndexResult<Vec<RowPosition>> {
        let start = self.partition_point(|entry| entry.key < key.0.as_slice());
        Ok(self
            .key_run(start, &key.0)
            .map(|entry| entry.position.to_owned_position())
            .collect())
    }

    /// The key's postings at or after `from` (all of them when `None`), in
    /// row order, borrowed from the mapping — a binary search to the start,
    /// then a walk that ends at the first entry of another key.
    pub fn postings_from<'a>(
        &'a self,
        key: &'a IndexKey,
        from: Option<&RowPosition>,
    ) -> impl Iterator<Item = RowPositionRef<'a>> + 'a {
        let start = self.partition_point(|entry| match entry.key.cmp(key.0.as_slice()) {
            std::cmp::Ordering::Less => true,
            std::cmp::Ordering::Equal => from.is_some_and(|start| {
                self.order.rows(entry.position, RowPositionRef::from(start))
                    == std::cmp::Ordering::Less
            }),
            std::cmp::Ordering::Greater => false,
        });
        self.key_run(start, &key.0).map(|entry| entry.position)
    }

    /// Visit exact-key postings in place without allocating a result vector.
    /// The visitor may stop the scan after a page has been filled.
    pub fn visit(
        &self,
        key: &IndexKey,
        visitor: &mut dyn FnMut(RowPosition) -> ControlFlow<()>,
    ) -> IndexResult<()> {
        let start = self.partition_point(|entry| entry.key < key.0.as_slice());
        for entry in self.key_run(start, &key.0) {
            if visitor(entry.position.to_owned_position()).is_break() {
                break;
            }
        }
        Ok(())
    }

    /// The entries whose key lies in `[start, end]` (inclusive), in
    /// `(key, row)` order, borrowed from the mapping: a binary search to the
    /// first key at or after `start`, then a walk that decodes one entry at a
    /// time and ends at the first key past `end`. Nothing is collected, so a
    /// consumer that stops early pays only for what it read.
    pub fn entries_in_range<'a>(
        &'a self,
        start: &[u8],
        end: &'a [u8],
    ) -> impl Iterator<Item = (&'a [u8], RowPositionRef<'a>)> + 'a {
        let first = self.partition_point(|entry| entry.key < start);
        (first..self.entry_count)
            .map(move |index| self.entry(index))
            .take_while(move |entry| entry.key <= end)
            .map(|entry| (entry.key, entry.position))
    }

    /// Range query: returns all `RowPosition`s for keys in `[start, end]`
    /// inclusive.
    pub fn range(&self, start: &IndexKey, end: &IndexKey) -> IndexResult<Vec<RowPosition>> {
        let first = self.partition_point(|entry| entry.key < start.0.as_slice());
        Ok((first..self.entry_count)
            .map(|index| self.entry(index))
            .take_while(|entry| entry.key <= end.0.as_slice())
            .map(|entry| entry.position.to_owned_position())
            .collect())
    }
}

// ── Validation and decoding ──────────────────────────────────────────────────

/// Check magic and header CRC; return `(version, entry_count)`.
fn validate_header(data: &[u8]) -> IndexResult<(u8, u64)> {
    if data.len() < HEADER_SIZE {
        return Err(IndexError::Corrupt(
            "sidecar file too short for header".into(),
        ));
    }
    if &data[..4] != SIDECAR_MAGIC {
        return Err(IndexError::Corrupt("invalid sidecar magic bytes".into()));
    }
    let computed_crc = crc32fast::hash(&data[..CRC_INPUT_SIZE]);
    let stored_crc = u32::from_le_bytes(
        data[CRC_INPUT_SIZE..HEADER_SIZE]
            .try_into()
            .expect("4-byte slice"),
    );
    if computed_crc != stored_crc {
        return Err(IndexError::Corrupt(format!(
            "sidecar CRC mismatch: stored={stored_crc:#x}, computed={computed_crc:#x}"
        )));
    }
    let version = data[4];
    if !matches!(
        version,
        SIDECAR_VERSION | SIDECAR_VERSION_V2 | SIDECAR_VERSION_V1
    ) {
        return Err(IndexError::Corrupt(format!(
            "unsupported sidecar version: {version}"
        )));
    }
    let entry_count = u64::from_le_bytes(data[5..CRC_INPUT_SIZE].try_into().expect("8-byte slice"));
    Ok((version, entry_count))
}

/// Whether a file of `version` must be rewritten before a table with posting
/// `order` can binary-search it: v1 always; v2 unless its raw byte order
/// already is `order`.
fn needs_conversion(version: u8, order: &PostingOrder) -> bool {
    match version {
        SIDECAR_VERSION_V1 => true,
        SIDECAR_VERSION_V2 => !order.is_bytewise_compatible(),
        _ => false,
    }
}

/// Validate a v2/v3 body in one pass over the bytes — footer, CRC, every
/// offset, every entry's bounds, and strictly increasing `(key, row)` `order`
/// — holding only the previous entry's borrowed slices. Returns the offset
/// table start.
fn validate_v2_body(data: &[u8], entry_count: u64, order: &PostingOrder) -> IndexResult<usize> {
    if data.len() < HEADER_SIZE + FOOTER_SIZE {
        return Err(IndexError::Corrupt(
            "sidecar file too short for footer".into(),
        ));
    }
    let footer = &data[data.len() - FOOTER_SIZE..];
    if &footer[12..] != FOOTER_MAGIC {
        return Err(IndexError::Corrupt("sidecar footer magic missing".into()));
    }
    let offsets_start = u64::from_le_bytes(footer[..8].try_into().expect("8-byte slice")) as usize;
    let stored_crc = u32::from_le_bytes(footer[8..12].try_into().expect("4-byte slice"));
    let table_len = (entry_count as usize)
        .checked_mul(OFFSET_SIZE)
        .ok_or_else(|| IndexError::Corrupt("sidecar entry count overflows".into()))?;
    if offsets_start < HEADER_SIZE || offsets_start + table_len + FOOTER_SIZE != data.len() {
        return Err(IndexError::Corrupt(
            "sidecar offset table does not match the file length".into(),
        ));
    }
    let computed_crc = crc32fast::hash(&data[HEADER_SIZE..offsets_start + table_len]);
    if computed_crc != stored_crc {
        return Err(IndexError::Corrupt(format!(
            "sidecar body CRC mismatch: stored={stored_crc:#x}, computed={computed_crc:#x}"
        )));
    }
    let mut expected_offset = HEADER_SIZE;
    let mut previous: Option<EntryRef<'_>> = None;
    for index in 0..entry_count as usize {
        let slot = offsets_start + index * OFFSET_SIZE;
        let offset = u64::from_le_bytes(
            data[slot..slot + OFFSET_SIZE]
                .try_into()
                .expect("8-byte slice"),
        ) as usize;
        if offset != expected_offset {
            return Err(IndexError::Corrupt(format!(
                "sidecar entry {index} offset {offset} is not contiguous (expected {expected_offset})"
            )));
        }
        let entry = decode_entry(data, offset, offsets_start)?;
        if let Some(prev) = previous {
            if order.entries((prev.key, prev.position), (entry.key, entry.position))
                != std::cmp::Ordering::Less
            {
                return Err(IndexError::Corrupt(format!(
                    "sidecar entry {index} is out of (key, row) order"
                )));
            }
        }
        expected_offset = offset + entry.len;
        previous = Some(entry);
    }
    if expected_offset != offsets_start {
        return Err(IndexError::Corrupt(
            "sidecar body length does not match its entries".into(),
        ));
    }
    Ok(offsets_start)
}

/// Decode the entry at `offset`, which must end by `limit`.
fn decode_entry(data: &[u8], offset: usize, limit: usize) -> IndexResult<EntryRef<'_>> {
    let mut cursor = offset;
    let key = read_field(data, &mut cursor, limit)?;
    let partition_key = read_field(data, &mut cursor, limit)?;
    let clustering_key = read_field(data, &mut cursor, limit)?;
    Ok(EntryRef {
        key,
        position: RowPositionRef {
            partition_key,
            clustering_key,
        },
        len: cursor - offset,
    })
}

/// Read a `u32 LE` length and that many bytes, borrowed, ending by `limit`.
fn read_field<'a>(data: &'a [u8], cursor: &mut usize, limit: usize) -> IndexResult<&'a [u8]> {
    if *cursor + 4 > limit {
        return Err(IndexError::Corrupt(format!(
            "unexpected EOF at offset {cursor} reading length"
        )));
    }
    let len =
        u32::from_le_bytes(data[*cursor..*cursor + 4].try_into().expect("4-byte slice")) as usize;
    *cursor += 4;
    if *cursor + len > limit {
        return Err(IndexError::Corrupt(format!(
            "unexpected EOF at offset {cursor} reading {len} bytes"
        )));
    }
    let field = &data[*cursor..*cursor + len];
    *cursor += len;
    Ok(field)
}

// ── v1 / v2 conversion ───────────────────────────────────────────────────────

/// One posting as the spilling sort carries it.
#[derive(serde::Serialize, serde::Deserialize)]
struct SpillPosting {
    key: Vec<u8>,
    partition_key: Vec<u8>,
    clustering_key: Vec<u8>,
}

impl crate::external_sort::SpillRow for SpillPosting {
    /// The struct (three `Vec` headers) plus each key buffer's capacity.
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.key.capacity()
            + self.partition_key.capacity()
            + self.clustering_key.capacity()
    }
}

/// `(key, row)` [`PostingOrder`] for [`SpillPosting`].
#[derive(Clone)]
struct SpillPostingOrder(PostingOrder);

impl crate::external_sort::SpillOrder<SpillPosting> for SpillPostingOrder {
    fn compare(&self, a: &SpillPosting, b: &SpillPosting) -> std::cmp::Ordering {
        self.0.entries(a.entry(), b.entry())
    }
}

impl SpillPosting {
    fn entry(&self) -> (&[u8], RowPositionRef<'_>) {
        (
            &self.key,
            RowPositionRef {
                partition_key: &self.partition_key,
                clustering_key: &self.clustering_key,
            },
        )
    }
}

/// Rewrite a v1 or v2 sidecar at `path` as v3 in `order`: stream its entries
/// off the mapping into a spilling sort (memory bounded by the spill
/// threshold), then stream the sorted, deduplicated result through the
/// atomic v3 writer.
fn convert_file(path: &Path, old: &[u8], version: u8, order: &PostingOrder) -> IndexResult<()> {
    let (_, entry_count) = validate_header(old)?;
    // Where the entries end: a v1 body runs to the end of the file; a v2 body
    // is checked whole (footer, CRC, its own byte order) before any of it is
    // trusted, and ends at its offset table.
    let body_end = match version {
        SIDECAR_VERSION_V1 => old.len(),
        SIDECAR_VERSION_V2 => validate_v2_body(old, entry_count, &PostingOrder::raw_bytes())?,
        other => {
            return Err(IndexError::Corrupt(format!(
                "sidecar version {other} has no conversion"
            )))
        }
    };
    let spill_dir = temp_sibling(path, "convert");
    std::fs::create_dir_all(&spill_dir)?;
    let converted = convert_through(&spill_dir, path, &old[..body_end], entry_count, order);
    if let Err(error) = std::fs::remove_dir_all(&spill_dir) {
        tracing::warn!(%error, dir = %spill_dir.display(), "sidecar: could not remove the conversion spill directory");
    }
    let written = converted?;
    tracing::info!(
        path = %path.display(),
        from_version = version,
        to_version = SIDECAR_VERSION,
        entries = entry_count,
        written,
        "sidecar: converted a sidecar to the typed-order v3 format"
    );
    Ok(())
}

/// Sort the `entry_count` entries of `body` (header included, entries
/// contiguous after it) into `order` and write them to `path` as v3.
fn convert_through(
    spill_dir: &Path,
    path: &Path,
    body: &[u8],
    entry_count: u64,
    order: &PostingOrder,
) -> IndexResult<u64> {
    let spill_error =
        |error: ferrosa_common::Error| IndexError::Corrupt(format!("sidecar conversion: {error}"));
    let mut sorter = crate::external_sort::ExternalSorter::new(
        spill_dir,
        SpillPostingOrder(order.clone()),
        crate::spill_budget::process_spill_threshold_bytes(),
    );
    let mut cursor = HEADER_SIZE;
    for _ in 0..entry_count {
        let entry = decode_entry(body, cursor, body.len())?;
        cursor += entry.len;
        sorter
            .push(SpillPosting {
                key: entry.key.to_vec(),
                partition_key: entry.position.partition_key.to_vec(),
                clustering_key: entry.position.clustering_key.to_vec(),
            })
            .map_err(spill_error)?;
    }
    let sorted = sorter.finish().map_err(spill_error)?;
    SidecarWriter::write_sorted(
        path,
        sorted.map(|posting| {
            posting.map_err(spill_error).map(|posting| {
                (
                    IndexKey(posting.key),
                    RowPosition {
                        partition_key: posting.partition_key,
                        clustering_key: posting.clustering_key,
                    },
                )
            })
        }),
        order,
    )
}

/// Encode `entries` in the v2 layout, in the order given (a v2 writer gave
/// raw byte order). Test support for the v2 → v3 upgrade.
#[cfg(test)]
pub(crate) fn encode_v2_for_test(entries: &[(IndexKey, RowPosition)]) -> Vec<u8> {
    let mut image = encode_v2_in_memory(entries);
    image[..HEADER_SIZE].copy_from_slice(&header_bytes(SIDECAR_VERSION_V2, entries.len() as u64));
    image
}

/// Encode `entries` in the v1 layout (header, then entries in the order
/// given). Test support for the conversion path.
#[cfg(test)]
fn encode_v1_for_test(entries: &[(IndexKey, RowPosition)]) -> Vec<u8> {
    let mut image = header_bytes(SIDECAR_VERSION_V1, entries.len() as u64).to_vec();
    for (key, position) in entries {
        image.extend_from_slice(&encode_entry(key, position));
    }
    image
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_index::{IndexKey, RowPosition};
    use tempfile::tempdir;

    fn row(pk: &[u8], ck: &[u8]) -> RowPosition {
        RowPosition {
            partition_key: pk.to_vec(),
            clustering_key: ck.to_vec(),
        }
    }

    /// The tests below use opaque byte keys: a `blob` clustering column.
    fn blob() -> PostingOrder {
        PostingOrder::opaque_bytes()
    }

    fn test_write(path: &Path, entries: &[(IndexKey, RowPosition)]) -> IndexResult<()> {
        SidecarWriter::write(path, entries, &blob())
    }

    fn test_open(path: &Path) -> IndexResult<SidecarReader> {
        SidecarReader::open(path, &blob())
    }

    fn int_order() -> PostingOrder {
        PostingOrder::new(&ferrosa_common::ClusteringComparator::from_types(["int"]))
    }

    fn int(v: i32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }

    /// Signed `int` postings in two partitions, plus another key's posting.
    fn signed_entries() -> Vec<(IndexKey, RowPosition)> {
        let k = IndexKey(b"k".to_vec());
        let mut entries = Vec::new();
        for (pk, ck) in [
            (b"p0", 300),
            (b"p0", -1),
            (b"p1", 2),
            (b"p0", 0),
            (b"p1", -7),
        ] {
            entries.push((k.clone(), row(pk, &int(ck))));
        }
        for (pk, ck) in [(b"p0", -5), (b"p1", -300), (b"p0", 1), (b"p1", 70)] {
            entries.push((k.clone(), row(pk, &int(ck))));
        }
        entries.push((IndexKey(b"j".to_vec()), row(b"p9", &int(-9))));
        entries
    }

    /// `(pk, ck)` in the order a reader walks key `k`.
    fn walked(reader: &SidecarReader) -> Vec<(Vec<u8>, i32)> {
        visit_all(reader, &IndexKey(b"k".to_vec()))
            .into_iter()
            .map(|p| {
                let ck = i32::from_be_bytes(p.clustering_key.as_slice().try_into().unwrap());
                (p.partition_key, ck)
            })
            .collect()
    }

    fn typed_walk() -> Vec<(Vec<u8>, i32)> {
        [
            (b"p0", -5),
            (b"p0", -1),
            (b"p0", 0),
            (b"p0", 1),
            (b"p0", 300),
        ]
        .into_iter()
        .chain([(b"p1", -300), (b"p1", -7), (b"p1", 2), (b"p1", 70)])
        .map(|(pk, ck)| (pk.to_vec(), ck))
        .collect()
    }

    /// A v3 sidecar walks signed clustering keys in type order, and a seek
    /// from a negative row lands on it (the binary search uses the order).
    #[test]
    fn v3_sidecar_walks_and_seeks_signed_clustering_in_type_order() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("signed.sidecar");
        SidecarWriter::write(&path, &signed_entries(), &int_order()).unwrap();
        assert_eq!(std::fs::read(&path).unwrap()[4], SIDECAR_VERSION);
        let reader = SidecarReader::open(&path, &int_order()).unwrap();
        assert_eq!(walked(&reader), typed_walk());

        let key = IndexKey(b"k".to_vec());
        let from = row(b"p0", &int(-1));
        let sought: Vec<i32> = reader
            .postings_from(&key, Some(&from))
            .take(3)
            .map(|p| i32::from_be_bytes(p.clustering_key.try_into().unwrap()))
            .collect();
        assert_eq!(sought, [-1, 0, 1]);

        // Negative control: the same postings in raw byte order walk `-1`
        // after `300`, which is the bug the typed order fixes.
        let bytewise = SidecarReader::from_entries(signed_entries(), &PostingOrder::raw_bytes());
        assert_ne!(walked(&bytewise), typed_walk());
    }

    /// The upgrade: a version 2 file, written in raw byte order by the
    /// previous build, is converted at open to v3 in the table's typed order,
    /// stays v3 on the next open (the restart), and reads the same rows.
    #[test]
    fn a_v2_sidecar_is_upgraded_to_v3_typed_order_at_open_and_stays_upgraded() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("7-idx.sidecar");
        let old_order = sorted_unique(signed_entries(), &PostingOrder::raw_bytes());
        std::fs::write(&path, encode_v2_for_test(&old_order)).unwrap();
        assert_eq!(std::fs::read(&path).unwrap()[4], SIDECAR_VERSION_V2);
        // The previous build's reader saw byte order.
        let as_written = SidecarReader::from_bytes(
            SidecarBytes::Heap(Arc::from(encode_v2_for_test(&old_order))),
            &PostingOrder::raw_bytes(),
        )
        .unwrap();
        assert_ne!(walked(&as_written), typed_walk(), "v2 is in byte order");

        let upgraded = SidecarReader::open(&path, &int_order()).unwrap();
        assert_eq!(walked(&upgraded), typed_walk());
        assert!(upgraded.is_mapped());
        assert_eq!(
            std::fs::read(&path).unwrap()[4],
            SIDECAR_VERSION,
            "the v2 file was rewritten as v3"
        );
        assert_eq!(upgraded.entry_count(), signed_entries().len() as u64);

        // Restart: the rewritten file opens as v3 without converting again.
        let before = std::fs::read(&path).unwrap();
        let reopened = SidecarReader::open(&path, &int_order()).unwrap();
        assert_eq!(walked(&reopened), typed_walk());
        assert_eq!(std::fs::read(&path).unwrap(), before, "no second rewrite");
    }

    /// A v2 file of a table whose order is bytewise compatible is already in
    /// typed order: it is read as it is, never rewritten.
    #[test]
    fn a_v2_sidecar_of_a_bytewise_compatible_table_is_read_in_place() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("text.sidecar");
        let k = IndexKey(b"k".to_vec());
        let entries = sorted_unique(
            vec![
                (k.clone(), row(b"p", b"b")),
                (k.clone(), row(b"p", b"a")),
                (k.clone(), row(b"p", b"")),
            ],
            &PostingOrder::raw_bytes(),
        );
        let image = encode_v2_for_test(&entries);
        std::fs::write(&path, &image).unwrap();
        let text = PostingOrder::new(&ferrosa_common::ClusteringComparator::from_types(["text"]));
        let reader = SidecarReader::open(&path, &text).unwrap();
        assert_eq!(
            visit_all(&reader, &k),
            vec![row(b"p", b""), row(b"p", b"a"), row(b"p", b"b")]
        );
        assert_eq!(std::fs::read(&path).unwrap(), image, "not rewritten");
    }

    /// A v3 file whose entries are out of the table's order is refused, not
    /// half-read: its binary search would silently miss rows.
    #[test]
    fn a_sidecar_out_of_typed_order_is_refused() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bad.sidecar");
        let bytewise = sorted_unique(signed_entries(), &PostingOrder::raw_bytes());
        let mut image = encode_v2_for_test(&bytewise);
        image[..HEADER_SIZE].copy_from_slice(&header_bytes(SIDECAR_VERSION, bytewise.len() as u64));
        std::fs::write(&path, &image).unwrap();
        let error = SidecarReader::open(&path, &int_order()).unwrap_err();
        assert!(format!("{error}").contains("order"), "{error}");
    }

    fn visit_all(reader: &SidecarReader, key: &IndexKey) -> Vec<RowPosition> {
        let mut visited = Vec::new();
        reader
            .visit(key, &mut |position| {
                visited.push(position);
                ControlFlow::Continue(())
            })
            .unwrap();
        visited
    }

    /// The lazy range walk yields exactly what `range` collects, with each
    /// entry's key, and stops at the first key past `end`.
    #[test]
    fn entries_in_range_matches_range_lazily() {
        let mut entries = Vec::new();
        for key in 0u8..32 {
            for pk in 0u8..2 {
                entries.push((IndexKey(vec![key]), row(&[pk], b"")));
            }
        }
        let dir = tempdir().unwrap();
        let path = dir.path().join("range.sidecar");
        test_write(&path, &entries).unwrap();
        let reader = test_open(&path).unwrap();
        for (start, end) in [(0u8, 31u8), (4, 9), (9, 9), (31, 31), (20, 3)] {
            let (start, end) = (IndexKey(vec![start]), IndexKey(vec![end]));
            let lazy: Vec<(Vec<u8>, RowPosition)> = reader
                .entries_in_range(&start.0, &end.0)
                .map(|(key, position)| (key.to_vec(), position.to_owned_position()))
                .collect();
            assert!(lazy.iter().all(|(key, _)| *key >= start.0 && *key <= end.0));
            let positions: Vec<RowPosition> = lazy.into_iter().map(|(_, p)| p).collect();
            assert_eq!(positions, reader.range(&start, &end).unwrap());
        }
    }

    /// A key's postings are visited in row order — (partition key,
    /// clustering) — whether the sidecar was written now or by the previous
    /// writer, which sorted by index key only and left each key's postings in
    /// arrival order. Ordered postings let an index read merge sources and
    /// resume from a cursor without holding the result (t_50c8bc7d).
    #[test]
    fn a_keys_postings_are_visited_in_row_order_new_and_legacy() {
        let tenant = IndexKey(b"tenant-a".to_vec());
        let arrival = vec![
            (tenant.clone(), row(b"pk3", b"")),
            (tenant.clone(), row(b"pk1", b"ck2")),
            (IndexKey(b"other".to_vec()), row(b"pk0", b"")),
            (tenant.clone(), row(b"pk1", b"ck1")),
        ];
        let expected = vec![row(b"pk1", b"ck1"), row(b"pk1", b"ck2"), row(b"pk3", b"")];

        let dir = tempdir().unwrap();
        let fresh = dir.path().join("fresh.sidecar");
        test_write(&fresh, &arrival).unwrap();
        assert_eq!(visit_all(&test_open(&fresh).unwrap(), &tenant), expected);

        // The previous writer's layout: v1, sorted by index key only. Opening
        // it converts it to the mapped v3 format in place.
        let mut legacy_order = arrival.clone();
        legacy_order.sort_by(|a, b| a.0.cmp(&b.0));
        let legacy_path = dir.path().join("legacy.sidecar");
        std::fs::write(&legacy_path, encode_v1_for_test(&legacy_order)).unwrap();
        let legacy = test_open(&legacy_path).unwrap();
        assert_eq!(visit_all(&legacy, &tenant), expected);
        assert!(
            legacy.is_mapped(),
            "a converted v1 sidecar is read through a map"
        );
        assert_eq!(
            std::fs::read(&legacy_path).unwrap()[4],
            SIDECAR_VERSION,
            "the v1 file was rewritten as v3"
        );

        assert_eq!(
            visit_all(&SidecarReader::from_entries(arrival, &blob()), &tenant),
            expected
        );
    }

    /// A reader holding a mapping keeps reading correctly when the sidecar is
    /// rewritten: writers publish by rename, never by truncating the file in
    /// place (a truncated mapped file faults with SIGBUS).
    #[test]
    fn rewriting_a_sidecar_leaves_a_mapped_reader_intact() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("7-idx.sidecar");
        let key = IndexKey(b"k".to_vec());
        let before: Vec<_> = (0..500)
            .map(|i| (key.clone(), row(format!("pk{i:04}").as_bytes(), b"")))
            .collect();
        test_write(&path, &before).unwrap();
        let mapped = test_open(&path).unwrap();
        assert!(mapped.is_mapped());

        test_write(&path, &[(key.clone(), row(b"only", b""))]).unwrap();

        assert_eq!(
            visit_all(&mapped, &key).len(),
            500,
            "the old mapping is untouched"
        );
        assert_eq!(
            visit_all(&test_open(&path).unwrap(), &key),
            vec![row(b"only", b"")],
            "a new reader sees the new file"
        );
        let leftovers: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|entry| entry.ok())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".tmp"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "no temp files left behind: {leftovers:?}"
        );
    }

    /// Mapped sidecars are counted: bytes and files are exported as gauges,
    /// held for exactly the life of the mapping. Lower bounds only — other
    /// tests map sidecars concurrently.
    #[test]
    fn mapped_sidecars_are_counted_for_the_life_of_the_mapping() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("7-idx.sidecar");
        test_write(&path, &sample_entries()).unwrap();
        let reader = test_open(&path).unwrap();
        let clone = reader.clone();
        assert!(crate::metrics::index_sidecar_mapped_files() >= 1);
        assert!(crate::metrics::index_sidecar_mapped_bytes() >= reader.byte_len() as i64);
        drop(reader);
        assert!(
            crate::metrics::index_sidecar_mapped_files() >= 1,
            "a clone shares the mapping, so it is still counted"
        );
        drop(clone);

        let rendered = crate::metrics::render_prometheus();
        assert!(rendered.contains("ferrosa_storage_index_sidecar_mapped_bytes"));
        assert!(rendered.contains("ferrosa_storage_index_sidecar_mapped_files"));
    }

    fn sample_entries() -> Vec<(IndexKey, RowPosition)> {
        vec![
            (
                IndexKey(b"alice".to_vec()),
                RowPosition {
                    partition_key: b"pk1".to_vec(),
                    clustering_key: b"ck1".to_vec(),
                },
            ),
            (
                IndexKey(b"bob".to_vec()),
                RowPosition {
                    partition_key: b"pk2".to_vec(),
                    clustering_key: b"ck2".to_vec(),
                },
            ),
            (
                IndexKey(b"charlie".to_vec()),
                RowPosition {
                    partition_key: b"pk3".to_vec(),
                    clustering_key: vec![],
                },
            ),
        ]
    }

    // ── Task 3: Sidecar file format tests ─────────────────────────────────────

    #[test]
    fn write_read_roundtrip() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("test.sidecar");

        let entries = sample_entries();
        test_write(&path, &entries).unwrap();

        let reader = test_open(&path).unwrap();
        assert_eq!(reader.entry_count(), 3);

        let results = reader.lookup(&IndexKey(b"bob".to_vec())).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].partition_key, b"pk2");
        assert_eq!(results[0].clustering_key, b"ck2");
    }

    #[test]
    fn empty_sidecar_roundtrip() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("empty.sidecar");

        test_write(&path, &[]).unwrap();

        let reader = test_open(&path).unwrap();
        assert_eq!(reader.entry_count(), 0);
        let results = reader.lookup(&IndexKey(b"anything".to_vec())).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn corrupt_magic_detected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("corrupt_magic.sidecar");

        test_write(&path, &sample_entries()).unwrap();

        // Corrupt the magic bytes
        let mut data = std::fs::read(&path).unwrap();
        data[0] = 0xFF;
        std::fs::write(&path, &data).unwrap();

        let result = test_open(&path);
        assert!(result.is_err());
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("corrupt") || err_msg.contains("magic"),
            "expected corruption error, got: {err_msg}"
        );
    }

    #[test]
    fn corrupt_crc_detected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("corrupt_crc.sidecar");

        test_write(&path, &sample_entries()).unwrap();

        // Corrupt the entry_count field (byte 5-12) to trigger CRC mismatch
        let mut data = std::fs::read(&path).unwrap();
        data[6] ^= 0xFF;
        std::fs::write(&path, &data).unwrap();

        let result = test_open(&path);
        assert!(result.is_err());
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("corrupt") || err_msg.contains("CRC"),
            "expected CRC error, got: {err_msg}"
        );
    }

    #[test]
    fn file_too_short_rejected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("short.sidecar");
        std::fs::write(&path, [0u8; 10]).unwrap();

        let result = test_open(&path);
        assert!(result.is_err());
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("too short"),
            "expected too-short error, got: {err_msg}"
        );
    }

    #[test]
    fn unsorted_entries_are_sorted_on_write() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("unsorted.sidecar");

        // Provide entries in reverse order
        let entries = vec![
            (
                IndexKey(b"zzz".to_vec()),
                RowPosition {
                    partition_key: b"pk3".to_vec(),
                    clustering_key: vec![],
                },
            ),
            (
                IndexKey(b"aaa".to_vec()),
                RowPosition {
                    partition_key: b"pk1".to_vec(),
                    clustering_key: vec![],
                },
            ),
            (
                IndexKey(b"mmm".to_vec()),
                RowPosition {
                    partition_key: b"pk2".to_vec(),
                    clustering_key: vec![],
                },
            ),
        ];

        test_write(&path, &entries).unwrap();
        let reader = test_open(&path).unwrap();

        // Range query should work correctly since entries are sorted
        let results = reader
            .range(&IndexKey(b"aaa".to_vec()), &IndexKey(b"mmm".to_vec()))
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].partition_key, b"pk1");
        assert_eq!(results[1].partition_key, b"pk2");
    }

    // ── Task 4: BTree adapter + range query tests ─────────────────────────────

    #[test]
    fn build_sidecar_from_btree_entries_and_lookup() {
        let dir = tempdir().unwrap();
        let sidecar_path = dir.path().join("from_btree.sidecar");

        // Build entries using the same row data that BTreeBuilder would process
        let entries = vec![
            (
                IndexKey(b"alpha".to_vec()),
                RowPosition {
                    partition_key: b"pk1".to_vec(),
                    clustering_key: b"ck1".to_vec(),
                },
            ),
            (
                IndexKey(b"beta".to_vec()),
                RowPosition {
                    partition_key: b"pk2".to_vec(),
                    clustering_key: b"ck2".to_vec(),
                },
            ),
            (
                IndexKey(b"gamma".to_vec()),
                RowPosition {
                    partition_key: b"pk3".to_vec(),
                    clustering_key: vec![],
                },
            ),
        ];

        test_write(&sidecar_path, &entries).unwrap();
        let reader = test_open(&sidecar_path).unwrap();

        // Point lookup
        let results = reader.lookup(&IndexKey(b"beta".to_vec())).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].partition_key, b"pk2");

        // Missing key
        let results = reader.lookup(&IndexKey(b"missing".to_vec())).unwrap();
        assert!(results.is_empty());
    }

    #[test]
    fn sidecar_range_query() {
        let dir = tempdir().unwrap();
        let sidecar_path = dir.path().join("range.sidecar");

        let entries = vec![
            (
                IndexKey(b"aaa".to_vec()),
                RowPosition {
                    partition_key: b"pk1".to_vec(),
                    clustering_key: vec![],
                },
            ),
            (
                IndexKey(b"bbb".to_vec()),
                RowPosition {
                    partition_key: b"pk2".to_vec(),
                    clustering_key: vec![],
                },
            ),
            (
                IndexKey(b"ccc".to_vec()),
                RowPosition {
                    partition_key: b"pk3".to_vec(),
                    clustering_key: vec![],
                },
            ),
            (
                IndexKey(b"ddd".to_vec()),
                RowPosition {
                    partition_key: b"pk4".to_vec(),
                    clustering_key: vec![],
                },
            ),
        ];

        test_write(&sidecar_path, &entries).unwrap();
        let reader = test_open(&sidecar_path).unwrap();

        let results = reader
            .range(&IndexKey(b"bbb".to_vec()), &IndexKey(b"ccc".to_vec()))
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].partition_key, b"pk2");
        assert_eq!(results[1].partition_key, b"pk3");
    }

    #[test]
    fn sidecar_range_query_full_range() {
        let dir = tempdir().unwrap();
        let sidecar_path = dir.path().join("full_range.sidecar");

        let entries = vec![
            (
                IndexKey(b"aaa".to_vec()),
                RowPosition {
                    partition_key: b"pk1".to_vec(),
                    clustering_key: vec![],
                },
            ),
            (
                IndexKey(b"zzz".to_vec()),
                RowPosition {
                    partition_key: b"pk2".to_vec(),
                    clustering_key: vec![],
                },
            ),
        ];

        test_write(&sidecar_path, &entries).unwrap();
        let reader = test_open(&sidecar_path).unwrap();

        let results = reader
            .range(&IndexKey(b"aaa".to_vec()), &IndexKey(b"zzz".to_vec()))
            .unwrap();
        assert_eq!(results.len(), 2);
    }

    // ── Task 4.4: CRC32 validation tests ─────────────────────────────────────

    #[test]
    fn single_bit_flip_in_header_detected() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("bitflip.sidecar");
        test_write(&path, &sample_entries()).unwrap();
        let mut data = std::fs::read(&path).unwrap();
        data[7] ^= 0x01; // flip one bit in entry_count
        std::fs::write(&path, &data).unwrap();
        assert!(test_open(&path).is_err());
    }

    #[test]
    fn valid_sidecar_opens_without_error() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("valid.sidecar");
        test_write(&path, &sample_entries()).unwrap();
        assert!(test_open(&path).is_ok());
    }

    #[test]
    fn multiple_rows_same_key_lookup() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("dupes.sidecar");

        let entries = vec![
            (
                IndexKey(b"same".to_vec()),
                RowPosition {
                    partition_key: b"pk1".to_vec(),
                    clustering_key: b"ck1".to_vec(),
                },
            ),
            (
                IndexKey(b"same".to_vec()),
                RowPosition {
                    partition_key: b"pk2".to_vec(),
                    clustering_key: b"ck2".to_vec(),
                },
            ),
            (
                IndexKey(b"other".to_vec()),
                RowPosition {
                    partition_key: b"pk3".to_vec(),
                    clustering_key: vec![],
                },
            ),
        ];

        test_write(&path, &entries).unwrap();
        let reader = test_open(&path).unwrap();

        let results = reader.lookup(&IndexKey(b"same".to_vec())).unwrap();
        assert_eq!(results.len(), 2);
        let pks: Vec<&[u8]> = results.iter().map(|r| r.partition_key.as_slice()).collect();
        assert!(pks.contains(&b"pk1".as_slice()));
        assert!(pks.contains(&b"pk2".as_slice()));
    }
}

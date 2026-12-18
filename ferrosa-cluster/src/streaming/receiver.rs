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

//! Inbound streaming: stages chunks and applies mutations to storage.
//!
//! # Protocol
//!
//! The receiver is called sequentially as protocol messages arrive:
//!
//! 1. The caller passes a decoded `StreamStartPayload` to `StreamReceiver::begin`.
//! 2. Each decoded `StreamChunkPayload` is passed to `session.apply_chunk`.
//! 3. The decoded `StreamEndPayload` is passed to `session.finish`, which
//!    validates the CRC32 and replays staged mutations to storage.
//!
//! # Checksum validation
//!
//! The receiver recomputes the CRC32 as chunks arrive and compares against the
//! value in `StreamEnd`. A mismatch returns
//! `crate::error::ClusterErrorKind::Internal` and mutations are **not** applied.
//!
//! # Apply strategy
//!
//! Mutations are applied using `StorageEngine::write` — the same path used by
//! normal writes. This means the commit log and memtable both receive each
//! mutation, providing the same durability guarantees.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};

/// Resident staging-buffer size (bytes) for a row-stream session, externalized
/// via `FERROSA_STREAM_RESIDENT_BUFFER_BYTES` so it is a tunable, not a constant.
///
/// This is a STREAMING BUFFER, not a cap. Encoded `(len, mutation)` records
/// accumulate in memory up to this size and then SPILL to the session's staging
/// file; a record larger than the buffer is written straight through. Exceeding
/// it never refuses the stream and never truncates it. `0` means "hold nothing
/// resident": every record is spilled immediately.
pub const STREAM_RESIDENT_BUFFER_ENV: &str = "FERROSA_STREAM_RESIDENT_BUFFER_BYTES";

/// Default resident staging buffer: 4 MiB. Not a bound on how much a session may
/// carry — a session of any size spills to disk (its staging file) and keeps
/// streaming; the file's size is bounded by the disk, not by a refusal.
pub const DEFAULT_STREAM_RESIDENT_BUFFER_BYTES: usize = 4 * 1024 * 1024;

/// Resolve the resident staging-buffer size from a raw env value.
///
/// An absent or unparseable value keeps the default (and is logged). No value
/// makes the session refuse data: the knob only decides how much is held
/// resident before spilling.
pub(crate) fn resolve_stream_resident_buffer(raw: Option<&str>) -> usize {
    match raw {
        None => DEFAULT_STREAM_RESIDENT_BUFFER_BYTES,
        Some(value) => match value.trim().parse::<usize>() {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(
                    variable = STREAM_RESIDENT_BUFFER_ENV,
                    value,
                    %error,
                    default_bytes = DEFAULT_STREAM_RESIDENT_BUFFER_BYTES,
                    "invalid resident stream buffer size; keeping the default"
                );
                DEFAULT_STREAM_RESIDENT_BUFFER_BYTES
            }
        },
    }
}

use ferrosa_common::key::DecoratedKey;
use ferrosa_common::PartitionKey;
use ferrosa_storage::column_layout::{ColumnLayout, LayoutMapping, UnknownColumn};
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::TableId;

use crate::error::{ClusterError, Result};

use super::{
    sstable_transfer::SSTableAssembler, SstableStreamChunkPayload, SstableStreamEndPayload,
    SstableStreamStartPayload, StreamChunkPayload, StreamEndPayload, StreamStartPayload,
    StreamedMutation,
};

// ---------------------------------------------------------------------------
// StreamResult
// ---------------------------------------------------------------------------

/// Summary produced when a streaming session completes successfully.
#[derive(Debug)]
pub struct StreamResult {
    pub session_id: u64,
    /// Total number of mutations applied to storage.
    pub applied: u64,
}

// ---------------------------------------------------------------------------
// StreamSession — mutable per-session state
// ---------------------------------------------------------------------------

/// In-progress streaming session staging mutations from chunks.
pub struct StreamSession {
    pub(crate) start: StreamStartPayload,
    pub(crate) staging_path: PathBuf,
    pub(crate) staging_file: Option<std::fs::File>,
    pub(crate) staging_error: Option<String>,
    pub(crate) checksum: crc32fast::Hasher,
    pub(crate) received_mutations: u64,
    pub(crate) received_bytes: u64,
    /// The table of the first mutation.
    pub(crate) table: Option<TableId>,
    /// Whether a later mutation named another table.
    pub(crate) several_tables: bool,
    /// The columns the sender numbered its cells by; `None` from an older
    /// build, whose cells can only be stored by position.
    pub(crate) sender_layout: Option<ColumnLayout>,
    /// Resident staging buffer: encoded `(len, mutation)` records held in memory
    /// before they SPILL to `staging_file`. Sized by `resident_buffer_bytes`.
    pub(crate) spill_buf: Vec<u8>,
    /// Tunable resident-buffer size (bytes); `0` holds nothing resident. A
    /// streaming buffer, never a cap: exceeding it spills, it never refuses.
    pub(crate) resident_buffer_bytes: usize,
}

impl StreamSession {
    /// Accept the mutations from one `StreamChunk`.
    ///
    /// There is no budget on how much a session may receive: every mutation is
    /// staged — held in memory up to the resident buffer, then spilled to the
    /// staging file. Exceeding the buffer spills; it never refuses the stream and
    /// never truncates it.
    pub fn apply_chunk(&mut self, chunk: StreamChunkPayload) -> Result<()> {
        if let Some(error) = self.staging_error.as_deref() {
            return Err(ClusterError::Internal(format!(
                "stream: staging unavailable: {error}"
            )));
        }

        if chunk.session_id != self.start.session_id {
            return Err(ClusterError::Internal(format!(
                "stream: session_id mismatch in chunk: expected {}, got {}",
                self.start.session_id, chunk.session_id
            )));
        }

        for mutation in &chunk.mutations {
            match &self.table {
                None => self.table = Some(TableId::new(&mutation.keyspace, &mutation.table)),
                Some(first) => {
                    self.several_tables |=
                        first.keyspace != mutation.keyspace || first.table != mutation.table;
                }
            }
            let encoded = bincode::serialize(mutation).map_err(|e| {
                ClusterError::Internal(format!("stream: failed to serialize mutation: {e}"))
            })?;
            let len = encoded.len() as u64;
            self.checksum.update(&encoded);
            self.stage_record(&encoded, len)?;
            self.received_mutations += 1;
            self.received_bytes += len;
        }
        Ok(())
    }

    /// Stage one encoded mutation as a `(len, bytes)` record, spilling the
    /// resident buffer to the staging file when it fills.
    ///
    /// Never refuses and never truncates: a record larger than
    /// `resident_buffer_bytes` is written straight through.
    fn stage_record(&mut self, encoded: &[u8], len: u64) -> Result<()> {
        const LEN_PREFIX: usize = 8;
        let record_len = LEN_PREFIX + encoded.len();

        // Spill the resident buffer first when this record would not fit and the
        // buffer already holds something.
        if !self.spill_buf.is_empty()
            && self.spill_buf.len() + record_len > self.resident_buffer_bytes
        {
            self.flush_spill_buf()?;
        }

        self.spill_buf.extend_from_slice(&len.to_le_bytes());
        self.spill_buf.extend_from_slice(encoded);

        // Keep the resident buffer bounded: once what we just staged reaches the
        // tunable size (or buffering is disabled), spill it now rather than
        // holding it until the next record arrives.
        if self.spill_buf.len() >= self.resident_buffer_bytes {
            self.flush_spill_buf()?;
        }
        Ok(())
    }

    /// Spill the resident buffer to the staging file and clear it.
    fn flush_spill_buf(&mut self) -> Result<()> {
        if self.spill_buf.is_empty() {
            return Ok(());
        }
        let Some(file) = self.staging_file.as_mut() else {
            return Err(ClusterError::Internal(
                "stream: staging file is not open".to_string(),
            ));
        };
        file.write_all(&self.spill_buf).map_err(|e| {
            ClusterError::Internal(format!("stream: failed to spill staged mutations: {e}"))
        })?;
        self.spill_buf.clear();
        Ok(())
    }

    /// From the sender's columns to this node's, and this node's. The latter go
    /// with every row to storage: an `ALTER` can land while the session is
    /// being applied.
    fn column_mapping(&self, storage: &StorageEngine) -> Result<SessionColumns> {
        let Some(table) = &self.table else {
            return Ok(SessionColumns {
                mapping: LayoutMapping::identity(),
                own: None,
            });
        };
        if self.sender_layout.is_some() && self.several_tables {
            return Err(ClusterError::Internal(
                "stream: one column layout was sent for rows of several tables".into(),
            ));
        }
        let own = storage
            .column_layout(table)
            .map_err(|e| ClusterError::Internal(format!("stream: the columns of {table}: {e}")))?;
        // Without a sender layout the session may hold rows of several tables,
        // and `own` describes only the first.
        Ok(SessionColumns {
            mapping: crate::row_layout::mapping(self.sender_layout.as_ref(), Some(&own)),
            own: (!self.several_tables).then_some(own),
        })
    }

    /// Validate `StreamEnd` and apply all accumulated mutations to `storage`.
    ///
    /// On checksum failure the mutations are discarded and an error is returned.
    pub fn finish(
        mut self,
        end: StreamEndPayload,
        storage: &StorageEngine,
    ) -> Result<StreamResult> {
        if let Some(error) = self.staging_error.as_deref() {
            return Err(ClusterError::Internal(format!(
                "stream: staging unavailable: {error}"
            )));
        }

        if end.session_id != self.start.session_id {
            return Err(ClusterError::Internal(format!(
                "stream: session_id mismatch in StreamEnd: expected {}, got {}",
                self.start.session_id, end.session_id
            )));
        }

        // Validate checksum before touching storage.
        if self.received_mutations != end.total_mutations {
            return Err(ClusterError::Internal(format!(
                "stream: mutation count mismatch: accumulated {}, StreamEnd says {}",
                self.received_mutations, end.total_mutations
            )));
        }

        let computed_checksum = self.checksum.clone().finalize();
        if computed_checksum != end.checksum {
            return Err(ClusterError::Internal(format!(
                "stream: checksum mismatch: computed {:#010x}, StreamEnd says {:#010x}",
                computed_checksum, end.checksum
            )));
        }

        let columns = self.column_mapping(storage)?;

        // Spill anything still resident before sealing the staging file, so the
        // replay below sees every accepted mutation.
        self.flush_spill_buf()?;
        if let Some(mut file) = self.staging_file.take() {
            file.flush().map_err(|e| {
                ClusterError::Internal(format!("stream: failed to flush staged mutations: {e}"))
            })?;
            file.sync_all().map_err(|e| {
                ClusterError::Internal(format!("stream: failed to sync staged mutations: {e}"))
            })?;
        }

        let mut applied = 0u64;
        // Mutations whose partition carried nothing at all (no rows, no
        // static row, LIVE deletion); counted so the session log shows it
        // rather than reporting the mutation as applied data.
        let mut empty_row_payloads = 0u64;
        // A corrupt staging file could carry a bogus length prefix; bound each
        // read by the file's own size (a record cannot exceed the whole file) so a
        // bad length fails loud instead of allocating an enormous buffer. This is a
        // corrupt-input guard, not a cap on how much a session may carry.
        let staged_file_len = std::fs::metadata(&self.staging_path)
            .map(|m| m.len())
            .unwrap_or(0);
        let mut staged = std::fs::File::open(&self.staging_path).map_err(|e| {
            ClusterError::Internal(format!(
                "stream: failed to open staged mutations {}: {e}",
                self.staging_path.display()
            ))
        })?;
        while applied < self.received_mutations {
            let mut len_buf = [0u8; 8];
            staged.read_exact(&mut len_buf).map_err(|e| {
                ClusterError::Internal(format!(
                    "stream: failed to read staged mutation length: {e}"
                ))
            })?;
            let len = u64::from_le_bytes(len_buf);
            if len > staged_file_len {
                return Err(ClusterError::Internal(format!(
                    "stream: staged mutation length {len} exceeds the {staged_file_len}-byte \
                     staging file (corrupt staging)"
                )));
            }
            let mut encoded = vec![0u8; len as usize];
            staged.read_exact(&mut encoded).map_err(|e| {
                ClusterError::Internal(format!("stream: failed to read staged mutation: {e}"))
            })?;
            let mutation: StreamedMutation = bincode::deserialize(&encoded).map_err(|e| {
                ClusterError::Internal(format!("stream: failed to decode staged mutation: {e}"))
            })?;
            // Decode BEFORE writing anything for this partition, so an
            // undecodable payload fails the session instead of being stored.
            let streamed = decode_partition_payload(&mutation)?;
            let table_id = TableId::new(&mutation.keyspace, &mutation.table);
            // Decorate with the key's real Murmur3 token. `DecoratedKey`
            // orders by token first, so a placeholder token files the
            // partition where no read at its real token will look.
            let key = DecoratedKey::new(PartitionKey::new(mutation.key));
            // The whole partition: deletion, static row and rows, the rows
            // pulled one at a time from the decoded payload. Writing `rows`
            // alone resurrected what the source had deleted (P0-3).
            let written = store_partition(storage, &table_id, &key, streamed, &columns)?;
            // A payload that carried nothing writes nothing; count it so the
            // session log shows it rather than reporting it as applied data.
            if written == 0 {
                empty_row_payloads += 1;
            }
            applied += 1;
        }

        tracing::info!(
            session_id = self.start.session_id,
            applied,
            empty_row_payloads,
            "stream: session applied to storage"
        );

        Ok(StreamResult {
            session_id: self.start.session_id,
            applied,
        })
    }
}

/// How a session's cells are numbered by its sender and by this node.
struct SessionColumns {
    mapping: LayoutMapping,
    /// `None` when the session does not name one table.
    own: Option<std::sync::Arc<ColumnLayout>>,
}

/// Write one streamed partition, its cells renumbered by `columns`. Refused,
/// with nothing written, when a cell has no place in this node's columns.
fn store_partition(
    storage: &StorageEngine,
    table_id: &TableId,
    key: &DecoratedKey,
    streamed: super::StreamedPartition,
    columns: &SessionColumns,
) -> Result<usize> {
    let SessionColumns { mapping, own } = columns;
    let super::StreamedPartition {
        deletion,
        mut static_row,
        rows,
    } = streamed;
    let written = if mapping.is_identity() {
        storage.apply_partition_parts(table_id, key, deletion, static_row, rows, own.as_ref())
    } else {
        let refused = |e| {
            crate::row_layout::note_refused();
            ClusterError::Internal(format!("stream: refusing a partition of {table_id}: {e}"))
        };
        if let Some(row) = &mut static_row {
            mapping
                .map_cells(&mut row.cells, UnknownColumn::Refuse)
                .map_err(refused)?;
        }
        let mut rows: Vec<_> = rows.collect();
        mapping
            .map_rows(&mut rows, UnknownColumn::Refuse)
            .map_err(refused)?;
        storage.apply_partition_parts(table_id, key, deletion, static_row, rows, own.as_ref())
    };
    written.map_err(|e| ClusterError::Internal(format!("stream: storage write failed: {e}")))
}

/// Decode a streamed partition (legacy `Vec<RowWire>` or the versioned
/// envelope, see [`super::decode_partition_envelope`]). Its clustered rows are
/// yielded one at a time, never collected into a second vector.
///
/// Bytes that do not decode are refused: this used to store the raw bytes as
/// a single live cell in column 0 ("backwards compat with pre-RowWire
/// streams"), so a corrupt or truncated payload -- or a sender's
/// `unwrap_or_default()` empty encoding -- became a plausible-looking row.
fn decode_partition_payload(mutation: &StreamedMutation) -> Result<super::StreamedPartition> {
    super::decode_partition_envelope(&mutation.row).map_err(|e| {
        ClusterError::Internal(format!(
            "stream: rows for {}.{} partition {:02x?} ({} bytes) {e}; refusing to store them",
            mutation.keyspace,
            mutation.table,
            &mutation.key[..mutation.key.len().min(16)],
            mutation.row.len()
        ))
    })
}

impl Drop for StreamSession {
    fn drop(&mut self) {
        if let Some(mut file) = self.staging_file.take() {
            let _ = file.flush();
        }
        if self.staging_path.exists() {
            let _ = std::fs::remove_file(&self.staging_path);
        }
    }
}

// ---------------------------------------------------------------------------
// StreamReceiver — stateless namespace + helpers
// ---------------------------------------------------------------------------

/// Stateless namespace for inbound streaming operations.
pub struct StreamReceiver;

impl StreamReceiver {
    /// Begin a new streaming session from a `StreamStart` payload.
    pub fn begin(start: StreamStartPayload) -> StreamSession {
        tracing::info!(
            session_id = start.session_id,
            source_node = start.source_node,
            token_range_start = start.token_range_start,
            token_range_end = start.token_range_end,
            estimated_bytes = start.estimated_bytes,
            "stream: session started"
        );
        let staging_path = std::env::temp_dir().join(format!(
            "ferrosa-row-stream-{}-{}-{}.bin",
            std::process::id(),
            start.source_node,
            start.session_id
        ));
        let _ = std::fs::remove_file(&staging_path);
        let (staging_file, staging_error) = match std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&staging_path)
        {
            Ok(file) => (Some(file), None),
            Err(error) => (None, Some(error.to_string())),
        };
        StreamSession {
            start,
            checksum: crc32fast::Hasher::new(),
            staging_path,
            staging_file,
            staging_error,
            table: None,
            several_tables: false,
            sender_layout: None,
            received_mutations: 0,
            received_bytes: 0,
            spill_buf: Vec::new(),
            resident_buffer_bytes: resolve_stream_resident_buffer(
                std::env::var(STREAM_RESIDENT_BUFFER_ENV).ok().as_deref(),
            ),
        }
    }

    /// Convenience method: accumulate chunks and finish in one call.
    ///
    /// This is the synchronous entry point used when all chunks are already
    /// available in memory (e.g. in unit tests or after buffering from a
    /// channel).
    pub async fn receive_and_apply(
        storage: &StorageEngine,
        start: StreamStartPayload,
        chunks: Vec<StreamChunkPayload>,
        end: StreamEndPayload,
    ) -> Result<StreamResult> {
        let mut session = Self::begin(start);
        for chunk in chunks {
            session.apply_chunk(chunk)?;
        }
        session.finish(end, storage)
    }

    /// Validate a `StreamEnd` against the accumulated mutations.
    ///
    /// Returns `crate::error::ClusterErrorKind::Internal` if the checksum or count does not match.
    ///
    /// This is `pub(crate)` so that `mod.rs` tests can call it directly.
    #[cfg(test)]
    pub(crate) fn validate_end(
        mutations: &[StreamedMutation],
        end: &StreamEndPayload,
    ) -> Result<()> {
        // Count check.
        if mutations.len() as u64 != end.total_mutations {
            return Err(ClusterError::Internal(format!(
                "stream: mutation count mismatch: accumulated {}, StreamEnd says {}",
                mutations.len(),
                end.total_mutations
            )));
        }

        // Checksum check.
        let computed = super::compute_checksum(mutations);
        if computed != end.checksum {
            return Err(ClusterError::Internal(format!(
                "stream: checksum mismatch: computed {:#010x}, StreamEnd says {:#010x}",
                computed, end.checksum
            )));
        }

        Ok(())
    }
}

// ---------------------------------------------------------------------------
// SSTable file-based streaming receiver
// ---------------------------------------------------------------------------

/// Summary produced when an SSTable streaming session completes.
#[derive(Debug)]
pub struct SstableStreamResult {
    pub session_id: u64,
    /// Paths of all component files written to disk.
    pub written_files: Vec<PathBuf>,
    /// Total bytes received and written.
    pub total_bytes: u64,
}

/// In-progress SSTable streaming session.
pub struct SstableStreamSession {
    pub(crate) start: SstableStreamStartPayload,
    pub(crate) assembler: SSTableAssembler,
    /// Staging directory used while bytes are being received.
    /// Files are moved to `final_dir` only after checksum/size verification.
    pub(crate) staging_dir: PathBuf,
    pub(crate) final_dir: PathBuf,
    /// Running CRC32 hasher — fed chunk data in receive order.
    pub(crate) hasher: crc32fast::Hasher,
    /// Running count of bytes received.
    pub(crate) bytes_received: u64,
}

fn staging_dir_for_session(dest_dir: &Path, source_node: u64, session_id: u64) -> PathBuf {
    let final_name = dest_dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("sstable");
    let parent = dest_dir.parent().unwrap_or_else(|| Path::new("."));
    parent.join(format!(
        ".{final_name}.node-{source_node}.session-{session_id}.staging"
    ))
}

impl SstableStreamSession {
    /// Accept one `SstableStreamChunk`.
    pub fn apply_chunk(&mut self, chunk: SstableStreamChunkPayload) -> Result<()> {
        if chunk.session_id != self.start.session_id {
            return Err(ClusterError::Internal(format!(
                "sstable_stream: session_id mismatch: expected {}, got {}",
                self.start.session_id, chunk.session_id
            )));
        }

        self.hasher.update(&chunk.data);
        self.bytes_received += chunk.data.len() as u64;

        self.assembler
            .add_chunk(super::sstable_transfer::FileChunk {
                component_name: chunk.component,
                offset: chunk.offset,
                data: chunk.data,
            })
            .map_err(|e| ClusterError::Internal(format!("sstable_stream: write chunk: {e}")))?;

        Ok(())
    }

    /// Validate `SstableStreamEnd` and write all component files to disk.
    pub fn finish(mut self, end: SstableStreamEndPayload) -> Result<SstableStreamResult> {
        if end.session_id != self.start.session_id {
            return Err(ClusterError::Internal(format!(
                "sstable_stream: session_id mismatch in end: expected {}, got {}",
                self.start.session_id, end.session_id
            )));
        }

        // Validate total bytes.
        if self.bytes_received != end.total_bytes {
            let err = ClusterError::Internal(format!(
                "sstable_stream: byte count mismatch: received {}, end says {}",
                self.bytes_received, end.total_bytes
            ));
            self.cleanup_staging()?;
            return Err(err);
        }

        // Validate checksum.
        let computed = self.hasher.clone().finalize();
        if computed != end.checksum {
            let err = ClusterError::Internal(format!(
                "sstable_stream: checksum mismatch: computed {:#010x}, end says {:#010x}",
                computed, end.checksum
            ));
            self.cleanup_staging()?;
            return Err(err);
        }

        if let Some(existing_files) = self.matching_existing_component_paths(end.checksum)? {
            self.cleanup_staging()?;
            tracing::info!(
                session_id = self.start.session_id,
                files = existing_files.len(),
                bytes = self.bytes_received,
                "sstable_stream: existing SSTable matches stream; treating retry as complete"
            );
            return Ok(SstableStreamResult {
                session_id: self.start.session_id,
                written_files: existing_files,
                total_bytes: self.bytes_received,
            });
        }

        // A zero-byte component (e.g. `Rows.db` for a generation with no clustered

        // rows) sends no chunks, so it is absent from staging unless we materialise
        // it from the manifest here. Without this the promoted generation silently
        // loses that component and becomes corrupt/unopenable on this replica while
        // the source keeps it — the byte-sum and CRC32 checks both pass, because an
        // absent empty file contributes 0. See `sstable_transfer.rs`.
        let materialised = self
            .assembler
            .ensure_declared_empty_components(&self.start.components)
            .map_err(|e| {
                ClusterError::Internal(format!(
                    "sstable_stream: could not materialise declared zero-byte components: {e}"
                ))
            })?;
        if !materialised.is_empty() {
            tracing::info!(
                session_id = self.start.session_id,
                components = ?materialised,
                "sstable_stream: materialised zero-byte components declared by the manifest"
            );
        }

        // Write files to staging, then promote atomically.
        let written_files = self
            .assembler
            .write_all()
            .map_err(|e| ClusterError::Internal(format!("sstable_stream: write files: {e}")))?;
        let promoted_files = self.promote_staged(written_files)?;

        tracing::info!(
            session_id = self.start.session_id,
            files = promoted_files.len(),
            bytes = self.bytes_received,
            "sstable_stream: session promoted to live SSTable directory"
        );

        Ok(SstableStreamResult {
            session_id: self.start.session_id,
            written_files: promoted_files,
            total_bytes: self.bytes_received,
        })
    }

    fn matching_existing_component_paths(&self, checksum: u32) -> Result<Option<Vec<PathBuf>>> {
        if self.final_dir.exists() {
            return self.validate_existing_component_set(&self.final_dir, checksum, true);
        }

        if let Some(parent) = self.final_dir.parent() {
            let flat = self.validate_existing_component_set(parent, checksum, false)?;
            if flat.is_some() {
                return Ok(flat);
            }
        }

        Ok(None)
    }

    fn validate_existing_component_set(
        &self,
        dir: &Path,
        checksum: u32,
        require_complete: bool,
    ) -> Result<Option<Vec<PathBuf>>> {
        let mut paths = Vec::with_capacity(self.start.components.len());
        let mut saw_any = false;
        let mut total_bytes = 0u64;
        let mut hasher = crc32fast::Hasher::new();

        for component in &self.start.components {
            let path = dir.join(&component.name);
            if !path.exists() {
                if saw_any || require_complete {
                    return Err(ClusterError::Internal(format!(
                        "sstable_stream: existing destination is incomplete: missing {}",
                        path.display()
                    )));
                }
                return Ok(None);
            }
            saw_any = true;

            let metadata = std::fs::metadata(&path).map_err(|e| {
                ClusterError::Internal(format!(
                    "sstable_stream: existing component metadata {} failed: {e}",
                    path.display()
                ))
            })?;
            if !metadata.is_file() || metadata.len() != component.size {
                return Err(ClusterError::Internal(format!(
                    "sstable_stream: existing component mismatch: {} expected {} bytes, got {}",
                    path.display(),
                    component.size,
                    metadata.len()
                )));
            }

            let mut file = std::fs::File::open(&path).map_err(|e| {
                ClusterError::Internal(format!(
                    "sstable_stream: existing component open {} failed: {e}",
                    path.display()
                ))
            })?;
            let mut buf = [0u8; 64 * 1024];
            loop {
                let read = file.read(&mut buf).map_err(|e| {
                    ClusterError::Internal(format!(
                        "sstable_stream: existing component read {} failed: {e}",
                        path.display()
                    ))
                })?;
                if read == 0 {
                    break;
                }
                hasher.update(&buf[..read]);
            }

            total_bytes = total_bytes.saturating_add(metadata.len());
            paths.push(path);
        }

        if !saw_any {
            return Ok(None);
        }
        if total_bytes != self.start.total_bytes || total_bytes != self.bytes_received {
            return Err(ClusterError::Internal(format!(
                "sstable_stream: existing component byte total mismatch: existing={}, start={}, received={}",
                total_bytes, self.start.total_bytes, self.bytes_received
            )));
        }
        let existing_checksum = hasher.finalize();
        if existing_checksum != checksum {
            return Err(ClusterError::Internal(format!(
                "sstable_stream: existing component checksum mismatch: existing {:#010x}, stream {:#010x}",
                existing_checksum, checksum
            )));
        }

        Ok(Some(paths))
    }

    fn promote_staged(&self, written_files: Vec<PathBuf>) -> Result<Vec<PathBuf>> {
        if let Some(parent) = self.final_dir.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                ClusterError::Internal(format!(
                    "sstable_stream: create final parent {} failed: {e}",
                    parent.display()
                ))
            })?;
        }

        if self.final_dir.exists() {
            self.cleanup_staging()?;
            return Err(ClusterError::Internal(format!(
                "sstable_stream: destination already exists: {}",
                self.final_dir.display()
            )));
        }

        std::fs::rename(&self.staging_dir, &self.final_dir).map_err(|e| {
            let _ = self.cleanup_staging();
            ClusterError::Internal(format!(
                "sstable_stream: promote staging directory {} -> {} failed: {e}",
                self.staging_dir.display(),
                self.final_dir.display()
            ))
        })?;

        let mut promoted_files = Vec::with_capacity(written_files.len());
        for file in written_files {
            let component_name = file.file_name().ok_or_else(|| {
                ClusterError::Internal(
                    "sstable_stream: staged component missing file name".to_string(),
                )
            })?;
            promoted_files.push(self.final_dir.join(component_name));
        }

        Ok(promoted_files)
    }

    fn cleanup_staging(&self) -> Result<()> {
        if self.staging_dir.exists() {
            std::fs::remove_dir_all(&self.staging_dir).map_err(|e| {
                ClusterError::Internal(format!(
                    "sstable_stream: cleanup {} failed: {e}",
                    self.staging_dir.display()
                ))
            })?;
        }
        Ok(())
    }
}

impl Drop for SstableStreamSession {
    fn drop(&mut self) {
        if self.staging_dir.exists() {
            if let Err(e) = self.cleanup_staging() {
                tracing::warn!("sstable_stream: failed to cleanup staging directory: {e}");
            }
        }
    }
}

/// Stateless namespace for inbound SSTable streaming.
pub struct SstableStreamReceiver;

impl SstableStreamReceiver {
    /// Begin a new SSTable streaming session.
    ///
    /// `dest_dir` is the directory where SSTable component files will be
    /// written. Typically `{data_dir}/sstables/{keyspace}.{table}/{sstable_id}`.
    pub fn begin(start: SstableStreamStartPayload, dest_dir: PathBuf) -> SstableStreamSession {
        let staging_dir = staging_dir_for_session(&dest_dir, start.source_node, start.session_id);
        tracing::info!(
            session_id = start.session_id,
            source_node = start.source_node,
            keyspace = %start.keyspace,
            table = %start.table,
            sstable_id = %start.sstable_id,
            components = start.components.len(),
            total_bytes = start.total_bytes,
            "sstable_stream: session started"
        );
        SstableStreamSession {
            start,
            assembler: SSTableAssembler::new(staging_dir.clone()),
            staging_dir: staging_dir.clone(),
            final_dir: dest_dir,
            hasher: crc32fast::Hasher::new(),
            bytes_received: 0,
        }
    }

    /// Convenience: accumulate all chunks, verify integrity, and promote on success.
    pub fn receive_and_write(
        start: SstableStreamStartPayload,
        chunks: Vec<SstableStreamChunkPayload>,
        end: SstableStreamEndPayload,
        dest_dir: PathBuf,
    ) -> Result<SstableStreamResult> {
        let mut session = Self::begin(start, dest_dir);
        for chunk in chunks {
            session.apply_chunk(chunk)?;
        }
        session.finish(end)
    }

    /// Validate an `SstableStreamEnd` payload against expected values.
    #[allow(dead_code)]
    pub(crate) fn validate_end(
        bytes_received: u64,
        computed_checksum: u32,
        end: &SstableStreamEndPayload,
    ) -> Result<()> {
        if bytes_received != end.total_bytes {
            return Err(ClusterError::Internal(format!(
                "sstable_stream: byte count mismatch: received {bytes_received}, end says {}",
                end.total_bytes
            )));
        }
        if computed_checksum != end.checksum {
            return Err(ClusterError::Internal(format!(
                "sstable_stream: checksum mismatch: computed {computed_checksum:#010x}, end says {:#010x}",
                end.checksum
            )));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::streaming::{compute_checksum, StreamChunkPayload, StreamConfig, StreamedMutation};

    /// A streamed mutation in the format every sender emits: `Vec<RowWire>`.
    fn make_mutation(i: usize) -> StreamedMutation {
        use crate::raft::handlers::RowWire;
        use ferrosa_common::CellValue;
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
        let row = Row {
            clustering: vec![],
            cells: vec![(
                0,
                CellValue::live(format!("row_{i}").into_bytes(), i as i64),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(i as i64),
        };
        StreamedMutation {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key: (i as u64).to_be_bytes().to_vec(),
            row: bincode::serialize(&vec![RowWire::from(row)]).unwrap(),
            timestamp: i as i64,
        }
    }

    /// Run one single-mutation session through `receive_and_apply`.
    /// `session_id` must be unique per test: the staging file is keyed by
    /// (pid, source node, session), so parallel tests would share one.
    async fn apply_one(
        storage: &Arc<StorageEngine>,
        session_id: u64,
        mutation: StreamedMutation,
    ) -> Result<StreamResult> {
        let checksum = compute_checksum(std::slice::from_ref(&mutation));
        let start = StreamStartPayload {
            session_id,
            source_node: 1,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let chunks = vec![StreamChunkPayload {
            session_id,
            mutations: vec![mutation],
        }];
        let end = StreamEndPayload {
            session_id,
            total_mutations: 1,
            checksum,
        };
        StreamReceiver::receive_and_apply(storage, start, chunks, end).await
    }

    /// Row bytes that do not decode as `Vec<RowWire>` must fail the session,
    /// not be stored as a single live cell holding the raw bytes.
    #[tokio::test]
    async fn undecodable_streamed_rows_are_refused_not_stored() {
        use ferrosa_common::{DecoratedKey, PartitionKey};
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        let mut mutation = make_mutation(1);
        mutation.row = b"\xff\xff\xff\xff\xff\xff\xff\xffnot rowwire".to_vec();
        let checksum = compute_checksum(std::slice::from_ref(&mutation));
        let start = StreamStartPayload {
            session_id: 43,
            source_node: 10,
            token_range_start: i64::MIN,
            token_range_end: i64::MAX,
            estimated_bytes: 0,
        };
        let chunks = vec![StreamChunkPayload {
            session_id: 43,
            mutations: vec![mutation.clone()],
        }];
        let end = StreamEndPayload {
            session_id: 43,
            total_mutations: 1,
            checksum,
        };
        let err = StreamReceiver::receive_and_apply(&storage, start, chunks, end)
            .await
            .expect_err("undecodable rows must fail the session");
        assert!(err.to_string().contains("RowWire"), "{err}");
        let stored = storage
            .read(
                &TableId::new("ks", "tbl"),
                &DecoratedKey::new(PartitionKey::new(mutation.key)),
            )
            .unwrap();
        assert!(stored.is_none(), "nothing may be stored: {stored:?}");
    }

    /// One layout cannot number the rows of two tables, so nothing is stored.
    #[test]
    fn one_layout_sent_for_two_tables_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");
        register_table(&storage, "ks", "other");
        let mut second = make_mutation(2);
        second.table = "other".to_string();
        let mutations = vec![make_mutation(1), second];
        let checksum = compute_checksum(&mutations);
        let session_id = 9141;
        let mut session = StreamReceiver::begin(StreamStartPayload {
            session_id,
            source_node: 14,
            token_range_start: i64::MIN,
            token_range_end: i64::MAX,
            estimated_bytes: 0,
        });
        session
            .apply_chunk(StreamChunkPayload {
                session_id,
                mutations,
            })
            .unwrap();
        let table = TableId::new("ks", "tbl");
        session.sender_layout = Some((*storage.column_layout(&table).unwrap()).clone());
        let end = StreamEndPayload {
            session_id,
            total_mutations: 2,
            checksum,
        };
        let refused = session.finish(end, &storage).expect_err("two tables");
        assert!(refused.to_string().contains("several tables"), "{refused}");
        let key = DecoratedKey::new(PartitionKey::new(make_mutation(1).key));
        assert!(storage.read(&table, &key).unwrap().is_none());
    }

    /// Bootstrap/decommission/rebalance streaming must deliver a non-frozen
    /// collection's element cells with their paths intact.
    #[tokio::test]
    async fn receive_preserves_complex_cell_paths() {
        use crate::raft::handlers::RowWire;
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        use ferrosa_common::CellValue;
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        storage
            .register_table(TableSchema {
                keyspace: "ks".to_string(),
                table: "lists".to_string(),
                key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                clustering_columns: vec![],
                static_columns: vec![],
                regular_columns: vec![ColumnDefinition {
                    name: "l".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.ListType(\
                                org.apache.cassandra.db.marshal.UTF8Type)"
                        .to_string(),
                }],
                extensions: Default::default(),
            })
            .unwrap();

        let cells = vec![
            (0, CellValue::tombstone(99, 1_700_000_000)),
            (
                0,
                CellValue::live(b"a".to_vec(), 100).with_path(b"p1".to_vec()),
            ),
            (
                0,
                CellValue::live(b"b".to_vec(), 100).with_path(b"p2".to_vec()),
            ),
        ];
        let row = Row {
            clustering: vec![],
            cells: cells.clone(),
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(100),
        };
        let mutation = StreamedMutation {
            keyspace: "ks".to_string(),
            table: "lists".to_string(),
            key: b"k".to_vec(),
            row: bincode::serialize(&vec![RowWire::from(row)]).unwrap(),
            timestamp: 100,
        };
        apply_one(&storage, 772, mutation).await.unwrap();

        // Stored under the key's real Murmur3 token (see receive_and_apply).
        let key = ferrosa_common::key::DecoratedKey::new(ferrosa_common::PartitionKey::new(
            b"k".to_vec(),
        ));
        let stored = storage
            .read(&ferrosa_storage::TableId::new("ks", "lists"), &key)
            .unwrap()
            .expect("partition stored");
        assert_eq!(stored.rows[0].cells, cells);
    }

    /// P0-3: bootstrap/decommission/rebalance stream a partition's static row
    /// and partition deletion, not just its clustered rows. Without the
    /// deletion, rows the source deleted resurrect on the receiver.
    #[tokio::test]
    async fn streamed_partition_carries_static_row_and_partition_deletion() {
        use crate::partition_state_fixture as fx;
        let dir = tempfile::tempdir().unwrap();
        let storage = fx::storage(dir.path());
        fx::seed_stale_row(&storage);

        let mutation =
            StreamedMutation::from_partition(fx::KEYSPACE, fx::TABLE, &fx::source_partition())
                .unwrap();
        apply_one(&storage, 9301, mutation).await.unwrap();

        fx::assert_receiver_matches_source(&storage, "row streaming");
    }

    /// The streamed static row and partition deletion live in the memtable
    /// first; they must also survive the flush to an SSTable. (Clustered rows
    /// are left out: on a table with statics the memtable numbers regular
    /// cells after the statics while the SSTable writer numbers them from 0,
    /// a separate pre-existing defect tracked on the board.)
    #[tokio::test]
    async fn streamed_static_row_and_deletion_survive_flush() {
        use crate::partition_state_fixture as fx;
        let dir = tempfile::tempdir().unwrap();
        let storage = fx::storage(dir.path());
        let mut source = fx::source_partition();
        source.rows.clear();

        let mutation = StreamedMutation::from_partition(fx::KEYSPACE, fx::TABLE, &source).unwrap();
        apply_one(&storage, 9302, mutation).await.unwrap();
        storage.flush(&fx::table_id()).unwrap();

        let got = storage
            .read(&fx::table_id(), &fx::key())
            .unwrap()
            .expect("partition after flush");
        assert_eq!(got.deletion, source.deletion, "deletion lost in flush");
        assert_eq!(
            got.static_row, source.static_row,
            "static row lost in flush"
        );
    }

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngineConfig};
        let config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                log_dir: dir.to_path_buf(),
                checkpoint_dir: dir.to_path_buf(),
                archive: None,
                ..CommitLogConfig::default()
            },
            compaction: CompactionConfig::from_env(dir.join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            write_verify: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
        };
        Arc::new(StorageEngine::new(config, None).unwrap())
    }

    fn register_table(storage: &StorageEngine, keyspace: &str, table: &str) {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        let schema = TableSchema {
            keyspace: keyspace.to_string(),
            table: table.to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };
        storage.register_table(schema).unwrap();
    }

    // -----------------------------------------------------------------------
    // 1. Good checksum + count → session completes successfully
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn receive_and_apply_succeeds_with_correct_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        let mutations: Vec<StreamedMutation> = (0..5).map(make_mutation).collect();
        let checksum = compute_checksum(&mutations);

        let start = StreamStartPayload {
            session_id: 1,
            source_node: 10,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let chunks = vec![StreamChunkPayload {
            session_id: 1,
            mutations: mutations.clone(),
        }];
        let end = StreamEndPayload {
            session_id: 1,
            total_mutations: 5,
            checksum,
        };

        let result = StreamReceiver::receive_and_apply(&storage, start, chunks, end)
            .await
            .unwrap();

        assert_eq!(result.applied, 5);
        assert_eq!(result.session_id, 1);
    }

    /// A streamed row must be readable afterwards by its partition key. The
    /// receiver decorated every key with `Token(0)` ("the storage engine uses
    /// the key bytes for lookup, not the token"), but `DecoratedKey` orders by
    /// token first, so the partition landed at token 0 and a read at the
    /// key's real Murmur3 token did not find it.
    #[tokio::test]
    async fn a_streamed_row_is_readable_by_its_partition_key() {
        use crate::raft::handlers::RowWire;
        use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        let key = b"streamed-partition".to_vec();
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"v".to_vec(), 7))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(7),
        };
        let mutation = StreamedMutation {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key: key.clone(),
            row: bincode::serialize(&vec![RowWire::from(row)]).unwrap(),
            timestamp: 7,
        };
        let checksum = compute_checksum(std::slice::from_ref(&mutation));
        let start = StreamStartPayload {
            session_id: 41,
            source_node: 10,
            token_range_start: i64::MIN,
            token_range_end: i64::MAX,
            estimated_bytes: 0,
        };
        let chunks = vec![StreamChunkPayload {
            session_id: 41,
            mutations: vec![mutation],
        }];
        let end = StreamEndPayload {
            session_id: 41,
            total_mutations: 1,
            checksum,
        };
        StreamReceiver::receive_and_apply(&storage, start, chunks, end)
            .await
            .unwrap();

        let table_id = TableId::new("ks", "tbl");
        let read = storage
            .read(&table_id, &DecoratedKey::new(PartitionKey::new(key)))
            .unwrap();
        assert!(
            read.is_some_and(|p| !p.rows.is_empty()),
            "a bootstrap-streamed partition must be readable at its real token"
        );
    }

    // -----------------------------------------------------------------------
    // 2. Bad checksum → error, storage not corrupted
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn receive_and_apply_rejects_bad_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        let mutations: Vec<StreamedMutation> = (0..3).map(make_mutation).collect();
        let good_checksum = compute_checksum(&mutations);

        let start = StreamStartPayload {
            session_id: 2,
            source_node: 10,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let chunks = vec![StreamChunkPayload {
            session_id: 2,
            mutations: mutations.clone(),
        }];
        let end = StreamEndPayload {
            session_id: 2,
            total_mutations: 3,
            checksum: good_checksum.wrapping_add(1), // intentionally wrong
        };

        let result = StreamReceiver::receive_and_apply(&storage, start, chunks, end).await;

        assert!(
            matches!(
                result.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::Internal(_))
            ),
            "expected ClusterError::Internal for bad checksum"
        );
    }

    // -----------------------------------------------------------------------
    // 3. Count mismatch → error
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn receive_and_apply_rejects_count_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        let mutations: Vec<StreamedMutation> = (0..4).map(make_mutation).collect();
        let checksum = compute_checksum(&mutations);

        let start = StreamStartPayload {
            session_id: 3,
            source_node: 10,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let chunks = vec![StreamChunkPayload {
            session_id: 3,
            mutations,
        }];
        let end = StreamEndPayload {
            session_id: 3,
            total_mutations: 99, // wrong count
            checksum,
        };

        let result = StreamReceiver::receive_and_apply(&storage, start, chunks, end).await;

        assert!(
            matches!(
                result.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::Internal(_))
            ),
            "expected ClusterError::Internal for count mismatch"
        );
    }

    // -----------------------------------------------------------------------
    // 4. Multiple chunks are accumulated before validation
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn receive_accumulates_multiple_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        let all_mutations: Vec<StreamedMutation> = (0..9).map(make_mutation).collect();
        let checksum = compute_checksum(&all_mutations);

        let start = StreamStartPayload {
            session_id: 4,
            source_node: 10,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };

        // Split into 3 chunks of 3.
        let chunks: Vec<StreamChunkPayload> = all_mutations
            .chunks(3)
            .map(|c| StreamChunkPayload {
                session_id: 4,
                mutations: c.to_vec(),
            })
            .collect();

        let end = StreamEndPayload {
            session_id: 4,
            total_mutations: 9,
            checksum,
        };

        let result = StreamReceiver::receive_and_apply(&storage, start, chunks, end)
            .await
            .unwrap();

        assert_eq!(result.applied, 9);
    }

    // -----------------------------------------------------------------------
    // 4b. No hard bound on incoming data. The former mutation/byte budgets were
    // DATA-PATH REFUSALS on an inbound stream (a cap, not a buffer): exceeding
    // them errored. They are gone. A session now SPILLS to its staging file and
    // streams; it never refuses and it never truncates.
    // -----------------------------------------------------------------------

    /// A stream larger than the former `DEFAULT_STREAM_MAX_MUTATIONS` (50_000)
    /// budget must be accepted and staged in full. RED before the fix:
    /// `apply_chunk` returned "stream: mutation budget exceeded: limit 50000 …".
    #[test]
    fn apply_chunk_accepts_a_stream_larger_than_the_former_mutation_budget() {
        let start = StreamStartPayload {
            session_id: 5,
            source_node: 10,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let mut session = StreamReceiver::begin(start);

        let total: u64 = 50_001; // one past the former DEFAULT_STREAM_MAX_MUTATIONS
        for i in 0..total {
            session
                .apply_chunk(StreamChunkPayload {
                    session_id: 5,
                    mutations: vec![make_mutation(i as usize)],
                })
                .expect("an incoming stream must never be refused by a mutation budget");
        }

        assert_eq!(
            session.received_mutations, total,
            "every mutation must be staged; none dropped or truncated"
        );
    }

    /// A single mutation larger than the former `DEFAULT_STREAM_MAX_BYTES`
    /// (128 MiB) budget must be accepted and staged in full. RED before the fix:
    /// "stream: byte budget exceeded: limit 134217728 …".
    #[test]
    fn apply_chunk_accepts_a_record_larger_than_the_former_byte_budget() {
        let start = StreamStartPayload {
            session_id: 6,
            source_node: 10,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let mut session = StreamReceiver::begin(start);

        let oversized = vec![0u8; 128 * 1024 * 1024 + 1]; // one past the former cap
        let mutation = StreamedMutation {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key: vec![0],
            row: oversized,
            timestamp: 0,
        };
        // `received_bytes` counts each mutation's bincode encoding (the bytes the
        // session stages); measure it without a second full buffer.
        let expected = bincode::serialized_size(&mutation).unwrap();
        assert!(
            expected > 128 * 1024 * 1024,
            "precondition: the encoded record must exceed the former budget"
        );
        let chunk = StreamChunkPayload {
            session_id: 6,
            mutations: vec![mutation],
        };

        session
            .apply_chunk(chunk)
            .expect("an incoming record must never be refused by a byte budget");
        assert_eq!(
            session.received_bytes, expected,
            "the whole record must be counted and staged; none truncated"
        );
    }

    /// The resident-buffer knob is externalized and never refuses data: an
    /// absent value keeps the default, a valid value is honored (including `0`,
    /// which holds nothing resident), and a garbage value falls back to the
    /// default rather than erroring.
    #[test]
    fn resident_buffer_knob_is_tunable_and_never_refuses_data() {
        assert_eq!(
            resolve_stream_resident_buffer(None),
            DEFAULT_STREAM_RESIDENT_BUFFER_BYTES
        );
        assert_eq!(resolve_stream_resident_buffer(Some("8192")), 8192);
        assert_eq!(resolve_stream_resident_buffer(Some(" 65536 ")), 65536);
        assert_eq!(resolve_stream_resident_buffer(Some("0")), 0);
        assert_eq!(
            resolve_stream_resident_buffer(Some("not-a-number")),
            DEFAULT_STREAM_RESIDENT_BUFFER_BYTES
        );
    }

    /// A session whose data far exceeds a tiny resident buffer still stages and
    /// applies EVERY mutation: exceeding the buffer SPILLS to the staging file,
    /// it never refuses and never truncates. With the buffer forced to `0`, every
    /// record spills, so this drives the real `apply_chunk` → `finish` path.
    #[tokio::test]
    async fn spilling_to_the_staging_file_applies_every_mutation() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        let total = 2_000u64;
        let mutations: Vec<StreamedMutation> = (0..total as usize).map(make_mutation).collect();
        let checksum = compute_checksum(&mutations);

        let start = StreamStartPayload {
            session_id: 61,
            source_node: 10,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let mut session = StreamReceiver::begin(start);
        session.resident_buffer_bytes = 0; // hold nothing resident: spill every record

        for chunk in mutations.chunks(64) {
            session
                .apply_chunk(StreamChunkPayload {
                    session_id: 61,
                    mutations: chunk.to_vec(),
                })
                .unwrap();
        }
        assert_eq!(session.received_mutations, total);

        let end = StreamEndPayload {
            session_id: 61,
            total_mutations: total,
            checksum,
        };
        let result = session.finish(end, &storage).unwrap();
        assert_eq!(
            result.applied, total,
            "every spilled mutation must be applied, none dropped"
        );

        // The last-staged mutation must be readable — a spill must not lose the tail.
        let last_key = ferrosa_common::key::DecoratedKey::new(ferrosa_common::PartitionKey::new(
            (total - 1).to_be_bytes().to_vec(),
        ));
        let read = storage.read(&TableId::new("ks", "tbl"), &last_key).unwrap();
        assert!(
            read.is_some_and(|p| !p.rows.is_empty()),
            "the last spilled mutation must be present after replay"
        );
    }

    #[test]
    fn row_stream_session_does_not_materialize_all_mutations() {
        let source = include_str!("receiver.rs");
        let session_start = source
            .find("pub struct StreamSession")
            .expect("StreamSession must exist");
        let session_tail = &source[session_start..];
        let session_end = session_tail
            .find("// ---------------------------------------------------------------------------\n// StreamReceiver")
            .unwrap_or(session_tail.len());
        let session_source = &session_tail[..session_end];

        assert!(
            !session_source.contains("Vec<StreamedMutation>"),
            "row streaming sessions must stage and replay mutations instead of accumulating them in memory"
        );
        assert!(
            !session_source.contains("self.mutations"),
            "row streaming sessions must not append chunks to a session-wide mutation Vec"
        );
        assert!(
            session_source.contains("staging_path") && session_source.contains("staging_file"),
            "row streaming sessions should use a staging file between chunks and storage replay"
        );
        assert!(
            !session_source.contains("Vec::with_capacity(chunk.mutations.len())"),
            "row streaming must not duplicate a whole chunk into an encoded Vec before staging"
        );
    }

    // -----------------------------------------------------------------------
    // 5. session_id mismatch in chunk → error
    // -----------------------------------------------------------------------
    #[test]
    fn apply_chunk_rejects_wrong_session_id() {
        let start = StreamStartPayload {
            session_id: 100,
            source_node: 1,
            token_range_start: 0,
            token_range_end: 10,
            estimated_bytes: 0,
        };
        let mut session = StreamReceiver::begin(start);

        let chunk = StreamChunkPayload {
            session_id: 999, // wrong id
            mutations: vec![make_mutation(0)],
        };

        let result = session.apply_chunk(chunk);
        assert!(
            matches!(
                result.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::Internal(_))
            ),
            "mismatched session_id must be rejected"
        );
    }

    // -----------------------------------------------------------------------
    // 6. Chunk batching size limit — verify end-to-end with StreamConfig
    // -----------------------------------------------------------------------
    #[test]
    fn chunk_batching_size_limit_end_to_end() {
        use crate::streaming::batch_mutations;

        // 5 MB total: 50 mutations * 100 KB each
        let row = vec![0u8; 100 * 1024];
        let mutations: Vec<StreamedMutation> = (0..50)
            .map(|i| StreamedMutation {
                keyspace: "ks".to_string(),
                table: "tbl".to_string(),
                key: (i as u64).to_be_bytes().to_vec(),
                row: row.clone(),
                timestamp: i,
            })
            .collect();

        let config = StreamConfig {
            chunk_size_bytes: 1024 * 1024, // 1 MB
        };

        let chunks = batch_mutations(mutations, &config);
        assert!(
            chunks.len() >= 5,
            "expected ≥5 chunks; got {}",
            chunks.len()
        );
    }

    // -----------------------------------------------------------------------
    // 7. Full Row round-trip via RowWire encoding
    // -----------------------------------------------------------------------

    /// Verifies that a mutation carrying bincode-encoded Vec<RowWire> is
    /// correctly decoded back into full Rows with clustering keys and
    /// multiple cells — not the single-cell placeholder.
    #[tokio::test]
    async fn receive_decodes_full_row_wire() {
        use crate::raft::handlers::RowWire;
        use ferrosa_common::CellValue;
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_table(&storage, "ks", "tbl");

        // Build a Row with clustering keys and multiple cells.
        let row = Row {
            clustering: vec![0, 1, 2, 3],
            cells: vec![
                (0, CellValue::live(b"cell_0".to_vec(), 100)),
                (1, CellValue::live(b"cell_1".to_vec(), 100)),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(100),
        };
        let wire: Vec<RowWire> = vec![RowWire::from(row.clone())];
        let row_bytes = bincode::serialize(&wire).unwrap();

        let mutation = StreamedMutation {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key: 42u64.to_be_bytes().to_vec(),
            row: row_bytes,
            timestamp: 100,
        };

        let checksum = compute_checksum(std::slice::from_ref(&mutation));
        let start = StreamStartPayload {
            session_id: 10,
            source_node: 1,
            token_range_start: 0,
            token_range_end: 100,
            estimated_bytes: 0,
        };
        let chunks = vec![StreamChunkPayload {
            session_id: 10,
            mutations: vec![mutation],
        }];
        let end = StreamEndPayload {
            session_id: 10,
            total_mutations: 1,
            checksum,
        };

        let result = StreamReceiver::receive_and_apply(&storage, start, chunks, end)
            .await
            .unwrap();

        assert_eq!(result.applied, 1);

        // Read back from storage and verify the full row was applied.
        let table_id = ferrosa_storage::TableId::new("ks", "tbl");
        // At the key's REAL token: this test used to read back at `Token(0)`,
        // which pinned the placeholder-token bug instead of catching it.
        let key = ferrosa_common::key::DecoratedKey::new(ferrosa_common::PartitionKey::new(
            42u64.to_be_bytes().to_vec(),
        ));
        let partition = storage.read(&table_id, &key).unwrap();
        assert!(partition.is_some(), "should find stored partition");
        let partition = partition.unwrap();
        assert!(!partition.rows.is_empty(), "should have rows");
        let stored_row = &partition.rows[0];
        assert_eq!(
            stored_row.clustering,
            vec![0, 1, 2, 3],
            "clustering keys must be preserved"
        );
        assert_eq!(stored_row.cells.len(), 2, "both cells must be preserved");
    }

    // =======================================================================
    // SSTable file-based streaming tests
    // =======================================================================

    // -----------------------------------------------------------------------
    // 8. SSTable stream roundtrip: write files, stream, reassemble
    // -----------------------------------------------------------------------
    #[test]
    fn sstable_stream_roundtrip_writes_files() {
        use super::{
            SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
        };
        use crate::streaming::sstable_transfer::SSTableComponent;

        let src_dir = tempfile::tempdir().unwrap();
        let dst_dir = tempfile::tempdir().unwrap();
        let dest_path = dst_dir.path().join("received-sstable");

        // Create fake SSTable component files on the "sender" side.
        let data_content = vec![0xDE, 0xAD, 0xBE, 0xEF, 0xCA, 0xFE];
        let index_content = vec![0x01, 0x02, 0x03];
        std::fs::write(src_dir.path().join("Data.db"), &data_content).unwrap();
        std::fs::write(src_dir.path().join("Index.db"), &index_content).unwrap();

        // Build the start payload (simulating what the sender would create).
        let start = SstableStreamStartPayload {
            session_id: 100,
            source_node: 1,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-001".to_string(),
            components: vec![
                SSTableComponent {
                    name: "Data.db".to_string(),
                    size: data_content.len() as u64,
                },
                SSTableComponent {
                    name: "Index.db".to_string(),
                    size: index_content.len() as u64,
                },
            ],
            total_bytes: (data_content.len() + index_content.len()) as u64,
        };

        // Build chunks (split Data.db into two chunks of 3 bytes each).
        let mut hasher = crc32fast::Hasher::new();
        let mut chunks = Vec::new();

        // Data.db chunk 1
        hasher.update(&data_content[..3]);
        chunks.push(SstableStreamChunkPayload {
            session_id: 100,
            component: "Data.db".to_string(),
            offset: 0,
            data: data_content[..3].to_vec(),
        });
        // Data.db chunk 2
        hasher.update(&data_content[3..]);
        chunks.push(SstableStreamChunkPayload {
            session_id: 100,
            component: "Data.db".to_string(),
            offset: 3,
            data: data_content[3..].to_vec(),
        });
        // Index.db single chunk
        hasher.update(&index_content);
        chunks.push(SstableStreamChunkPayload {
            session_id: 100,
            component: "Index.db".to_string(),
            offset: 0,
            data: index_content.clone(),
        });

        let checksum = hasher.finalize();
        let end = SstableStreamEndPayload {
            session_id: 100,
            total_bytes: (data_content.len() + index_content.len()) as u64,
            checksum,
        };

        // Receive and write.
        let result =
            SstableStreamReceiver::receive_and_write(start, chunks, end, dest_path.clone())
                .unwrap();

        assert_eq!(result.session_id, 100);
        assert_eq!(result.written_files.len(), 2);
        assert_eq!(result.total_bytes, 9);

        // Verify file contents on disk.
        let written_data = std::fs::read(dest_path.join("Data.db")).unwrap();
        assert_eq!(written_data, data_content);

        let written_index = std::fs::read(dest_path.join("Index.db")).unwrap();
        assert_eq!(written_index, index_content);
    }

    // -----------------------------------------------------------------------
    // 8b. SSTable stream must materialise a declared ZERO-BYTE component
    // -----------------------------------------------------------------------
    /// A zero-byte component (e.g. `Rows.db` for a generation with no clustered
    /// rows) produces no chunks on the wire, so before this fix the receiver
    /// promoted a generation missing it — silently, because an absent empty file
    /// contributes 0 to both the byte-sum and the CRC32. That is how a replicated
    /// generation ended up with every component EXCEPT `Rows.db` on the peer while
    /// the source kept it: corruption on one replica only. This is the regression.
    #[test]
    fn sstable_stream_materialises_a_declared_zero_byte_component() {
        use super::{
            SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
        };
        use crate::streaming::sstable_transfer::SSTableComponent;

        let dst_dir = tempfile::tempdir().unwrap();
        let dest_path = dst_dir.path().join("received-sstable");

        let data_content = vec![0xDE, 0xAD, 0xBE, 0xEF];
        // `Rows.db` is declared, and is legitimately EMPTY (size 0).
        let components = vec![
            SSTableComponent {
                name: "Data.db".to_string(),
                size: data_content.len() as u64,
            },
            SSTableComponent {
                name: "Rows.db".to_string(),
                size: 0,
            },
        ];
        let start = SstableStreamStartPayload {
            session_id: 200,
            source_node: 1,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-002".to_string(),
            components: components.clone(),
            total_bytes: data_content.len() as u64,
        };

        // Only Data.db has bytes, so only Data.db produces a chunk.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&data_content);
        let chunks = vec![SstableStreamChunkPayload {
            session_id: 200,
            component: "Data.db".to_string(),
            offset: 0,
            data: data_content.clone(),
        }];
        let end = SstableStreamEndPayload {
            session_id: 200,
            total_bytes: data_content.len() as u64,
            checksum: hasher.finalize(),
        };

        let result =
            SstableStreamReceiver::receive_and_write(start, chunks, end, dest_path.clone())
                .unwrap();

        // THEN the empty Rows.db must exist on the receiving replica, byte-for-byte
        // empty — not be silently absent.
        let rows = dest_path.join("Rows.db");
        assert!(
            rows.exists(),
            "a declared zero-byte component must be materialised, not dropped: {:?}",
            std::fs::read_dir(&dest_path)
                .map(|d| d.flatten().map(|e| e.file_name()).collect::<Vec<_>>())
        );
        assert_eq!(
            std::fs::metadata(&rows).unwrap().len(),
            0,
            "the materialised Rows.db must be empty"
        );
        assert_eq!(result.written_files.len(), components.len());
    }

    // -----------------------------------------------------------------------
    // 9. SSTable stream rejects bad checksum
    // -----------------------------------------------------------------------
    #[test]
    fn sstable_stream_rejects_bad_checksum() {
        use super::{
            SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
        };
        use crate::streaming::sstable_transfer::SSTableComponent;

        let dst_dir = tempfile::tempdir().unwrap();
        let dest_path = dst_dir.path().join("bad-checksum");

        let start = SstableStreamStartPayload {
            session_id: 200,
            source_node: 1,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-002".to_string(),
            components: vec![SSTableComponent {
                name: "Data.db".to_string(),
                size: 4,
            }],
            total_bytes: 4,
        };

        let chunks = vec![SstableStreamChunkPayload {
            session_id: 200,
            component: "Data.db".to_string(),
            offset: 0,
            data: vec![1, 2, 3, 4],
        }];

        let end = SstableStreamEndPayload {
            session_id: 200,
            total_bytes: 4,
            checksum: 0xBAD_BEEF, // intentionally wrong
        };

        let result = SstableStreamReceiver::receive_and_write(start, chunks, end, dest_path);
        assert!(
            matches!(result.as_ref().map_err(ClusterError::kind), Err(crate::error::ClusterErrorKind::Internal(ref msg)) if msg.contains("checksum")),
            "bad checksum must produce ClusterError::Internal with checksum message"
        );
    }

    // -----------------------------------------------------------------------
    // 9b. Bad checksum leaves no live/staged SSTable files
    // -----------------------------------------------------------------------
    #[test]
    fn sstable_stream_bad_checksum_cleans_staging_and_does_not_promote() {
        use super::{
            SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
        };
        use crate::streaming::sstable_transfer::SSTableComponent;

        let dst_dir = tempfile::tempdir().unwrap();
        let dest_path = dst_dir.path().join("bad-checksum-cleanup");

        let start = SstableStreamStartPayload {
            session_id: 201,
            source_node: 7,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-002".to_string(),
            components: vec![SSTableComponent {
                name: "Data.db".to_string(),
                size: 4,
            }],
            total_bytes: 4,
        };

        let mut session = SstableStreamReceiver::begin(start.clone(), dest_path.clone());
        let staging_path = session.staging_dir.clone();

        let chunks = vec![SstableStreamChunkPayload {
            session_id: 201,
            component: "Data.db".to_string(),
            offset: 0,
            data: vec![1, 2, 3, 4],
        }];
        for chunk in chunks {
            session.apply_chunk(chunk).unwrap();
        }

        let end = SstableStreamEndPayload {
            session_id: 201,
            total_bytes: 4,
            checksum: 0xBAD_BEEF, // intentionally wrong
        };

        let result = session.finish(end);
        assert!(
            matches!(result.as_ref().map_err(ClusterError::kind), Err(crate::error::ClusterErrorKind::Internal(ref msg)) if msg.contains("checksum")),
            "bad checksum must produce ClusterError::Internal with checksum message"
        );
        assert!(
            !dest_path.join("Data.db").exists(),
            "bad checksum should not promote component files into final location"
        );
        assert!(
            !staging_path.exists(),
            "bad checksum should remove staging directory"
        );
    }

    #[test]
    fn sstable_stream_existing_destination_is_not_deleted() {
        use super::{
            SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
        };
        use crate::streaming::sstable_transfer::SSTableComponent;

        let dst_dir = tempfile::tempdir().unwrap();
        let dest_path = dst_dir.path().join("existing-sstable");
        std::fs::create_dir_all(&dest_path).unwrap();
        let existing_component = dest_path.join("Data.db");
        std::fs::write(&existing_component, b"live").unwrap();

        let start = SstableStreamStartPayload {
            session_id: 202,
            source_node: 7,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-003".to_string(),
            components: vec![SSTableComponent {
                name: "Data.db".to_string(),
                size: 4,
            }],
            total_bytes: 4,
        };

        let mut session = SstableStreamReceiver::begin(start, dest_path.clone());
        let staging_path = session.staging_dir.clone();
        session
            .apply_chunk(SstableStreamChunkPayload {
                session_id: 202,
                component: "Data.db".to_string(),
                offset: 0,
                data: b"new!".to_vec(),
            })
            .unwrap();

        let checksum = {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(b"new!");
            hasher.finalize()
        };
        let result = session.finish(SstableStreamEndPayload {
            session_id: 202,
            total_bytes: 4,
            checksum,
        });

        assert!(
            matches!(result.as_ref().map_err(ClusterError::kind), Err(crate::error::ClusterErrorKind::Internal(ref msg)) if msg.contains("existing component checksum mismatch")),
            "mismatched existing destinations should fail closed instead of being replaced"
        );
        assert_eq!(
            std::fs::read(&existing_component).unwrap(),
            b"live",
            "failed stream promotion must not delete or replace existing live data"
        );
        assert!(
            !staging_path.exists(),
            "failed stream promotion should remove staging"
        );
    }

    #[test]
    fn sstable_stream_matching_existing_flat_destination_is_idempotent() {
        use super::{
            SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
        };
        use crate::streaming::sstable_transfer::SSTableComponent;

        let dst_dir = tempfile::tempdir().unwrap();
        let table_dir = dst_dir.path().join("ks.tbl");
        std::fs::create_dir_all(&table_dir).unwrap();
        let flat_component = table_dir.join("42-Data.db");
        std::fs::write(&flat_component, b"same").unwrap();
        let dest_path = table_dir.join("42");

        let start = SstableStreamStartPayload {
            session_id: 203,
            source_node: 7,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "42".to_string(),
            components: vec![SSTableComponent {
                name: "42-Data.db".to_string(),
                size: 4,
            }],
            total_bytes: 4,
        };

        let mut session = SstableStreamReceiver::begin(start, dest_path.clone());
        let staging_path = session.staging_dir.clone();
        session
            .apply_chunk(SstableStreamChunkPayload {
                session_id: 203,
                component: "42-Data.db".to_string(),
                offset: 0,
                data: b"same".to_vec(),
            })
            .unwrap();

        let checksum = {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(b"same");
            hasher.finalize()
        };
        let result = session
            .finish(SstableStreamEndPayload {
                session_id: 203,
                total_bytes: 4,
                checksum,
            })
            .unwrap();

        assert_eq!(result.written_files, vec![flat_component]);
        assert!(
            !dest_path.exists(),
            "idempotent flat retry should not create a duplicate generation directory"
        );
        assert!(
            !staging_path.exists(),
            "idempotent retry should remove staging"
        );
    }

    // -----------------------------------------------------------------------
    // 10. SSTable stream rejects byte count mismatch
    // -----------------------------------------------------------------------
    #[test]
    fn sstable_stream_rejects_byte_count_mismatch() {
        use super::{
            SstableStreamChunkPayload, SstableStreamEndPayload, SstableStreamStartPayload,
        };
        use crate::streaming::sstable_transfer::SSTableComponent;

        let dst_dir = tempfile::tempdir().unwrap();
        let dest_path = dst_dir.path().join("count-mismatch");

        let start = SstableStreamStartPayload {
            session_id: 300,
            source_node: 1,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-003".to_string(),
            components: vec![SSTableComponent {
                name: "Data.db".to_string(),
                size: 4,
            }],
            total_bytes: 4,
        };

        let data = vec![1, 2, 3, 4];
        let mut h = crc32fast::Hasher::new();
        h.update(&data);
        let checksum = h.finalize();

        let chunks = vec![SstableStreamChunkPayload {
            session_id: 300,
            component: "Data.db".to_string(),
            offset: 0,
            data,
        }];

        let end = SstableStreamEndPayload {
            session_id: 300,
            total_bytes: 999, // wrong
            checksum,
        };

        let result = SstableStreamReceiver::receive_and_write(start, chunks, end, dest_path);
        assert!(
            matches!(result.as_ref().map_err(ClusterError::kind), Err(crate::error::ClusterErrorKind::Internal(ref msg)) if msg.contains("byte count")),
            "byte count mismatch must produce ClusterError::Internal"
        );
    }

    // -----------------------------------------------------------------------
    // 11. SSTable stream rejects session_id mismatch in chunk
    // -----------------------------------------------------------------------
    #[test]
    fn sstable_stream_rejects_session_id_mismatch_in_chunk() {
        use super::{SstableStreamChunkPayload, SstableStreamStartPayload};
        use crate::streaming::sstable_transfer::SSTableComponent;

        let dst_dir = tempfile::tempdir().unwrap();
        let dest_path = dst_dir.path().join("session-mismatch");

        let start = SstableStreamStartPayload {
            session_id: 400,
            source_node: 1,
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            sstable_id: "mc-004".to_string(),
            components: vec![SSTableComponent {
                name: "Data.db".to_string(),
                size: 4,
            }],
            total_bytes: 4,
        };

        let mut session = SstableStreamReceiver::begin(start, dest_path);

        let chunk = SstableStreamChunkPayload {
            session_id: 999, // wrong
            component: "Data.db".to_string(),
            offset: 0,
            data: vec![1, 2, 3, 4],
        };

        let result = session.apply_chunk(chunk);
        assert!(
            matches!(
                result.as_ref().map_err(ClusterError::kind),
                Err(crate::error::ClusterErrorKind::Internal(_))
            ),
            "session_id mismatch in chunk must be rejected"
        );
    }
}

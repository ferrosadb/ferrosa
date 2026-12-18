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

//! Neutral storage-row bridge shared by `ferrosa-cql` and `ferrosa-postgres`.
//!
//! This crate holds the storage-row decode/codec and `Partition` -> row
//! decomposition logic that *both* front-ends must agree on byte-for-byte.
//! Originally these functions lived in `ferrosa-cql` (`bridge.rs` / `types.rs`).
//! The Postgres front-end reuses the *exact same* decomposition so that its
//! column ordering matches the CQL read path — duplicating the logic would risk
//! silently-divergent row ordering (the top FMEA risk for the SQL front-end).
//!
//! To let `ferrosa-postgres` reuse it **without** depending on the ~54k-LOC
//! `ferrosa-cql` crate (decision D10), the closure was extracted here. This
//! crate depends only on `ferrosa-common`, `ferrosa-sstable`, `ferrosa-schema`,
//! `num-bigint`, `uuid`, and `tracing` — never on `ferrosa-cql`.
//!
//! `ferrosa-cql` re-exports these functions at their original public paths
//! (`ferrosa_cql::types::{encode_value, decode_value}`,
//! `ferrosa_cql::bridge::{partition_to_rows_with_storage_mapping, ...}`), so its
//! internal callers are unaffected.
//!
//! ## Modules
//! - [`codec`] — CQL wire-format `encode_value` / `decode_value` plus the CQL
//!   type-name parser (`parse_cql_type` / `parse_cql_type_in_keyspace`).
//! - [`row`] — `Partition` -> row decomposition
//!   (`partition_to_rows_with_storage_mapping` and friends) and the partition /
//!   clustering key decoders.

#![forbid(unsafe_code)]

pub mod codec;
pub mod collection;
pub mod row;

/// Error returned by the fallible row-bridge functions (`decode_value`,
/// `parse_cql_type`, `parse_cql_type_in_keyspace`).
///
/// The original code returned `ferrosa_cql::error::CqlError::Invalid(String)`;
/// every failure path in the moved closure used exactly that single variant.
/// This crate carries a minimal stand-in so it does not depend on `ferrosa-cql`.
/// `ferrosa-cql` provides `impl From<RowBridgeError> for CqlError` at its
/// re-export boundary, mapping it back to `CqlError::Invalid` so callers see the
/// identical error.
///
/// The payload is boxed so the error is one pointer: row decoding runs per
/// cell on every read, and a `Result<CqlValue, RowBridgeError>` should not grow
/// by the message and jsonb fault it rarely carries (forge task t_6e068600).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowBridgeError(Box<RowBridgeErrorInner>);

#[derive(Debug, Clone, PartialEq, Eq)]
struct RowBridgeErrorInner {
    message: String,
    jsonb: Option<JsonbFault>,
}

/// Why a stored jsonb cell was refused on read (T-151, FM-07, FM-90). The two
/// variants are distinct on purpose: an unknown envelope byte is most likely a
/// newer codec version than this node understands (mixed-version cluster), not
/// bit rot, and an operator responds to it differently. Both fail the read;
/// neither is ever presented as NULL, text or a blob.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonbFault {
    /// The cell is malformed or not canonical. `reason` is the validator's
    /// message and `len` the cell length in bytes.
    CorruptJsonb { reason: String, len: usize },
    /// The first byte is not a known envelope version.
    UnknownEnvelope { byte: u8, len: usize },
}

impl std::fmt::Display for JsonbFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JsonbFault::CorruptJsonb { reason, len } => {
                write!(f, "corrupt jsonb cell ({len} bytes): {reason}")
            }
            JsonbFault::UnknownEnvelope { byte, len } => write!(
                f,
                "jsonb cell ({len} bytes) has unknown envelope byte {byte:#04x}: \
                 written by a newer codec version?"
            ),
        }
    }
}

/// An error that may carry a typed jsonb fault, so a caller that wraps it in a
/// [`RowDecodeError`] can keep the fault instead of flattening it to text.
pub trait HasJsonbFault {
    /// The typed fault, if a jsonb cell caused the error.
    fn fault(&self) -> Option<&JsonbFault>;
}

impl HasJsonbFault for RowBridgeError {
    fn fault(&self) -> Option<&JsonbFault> {
        self.jsonb_fault()
    }
}

impl HasJsonbFault for collection::AssembleError {
    fn fault(&self) -> Option<&JsonbFault> {
        self.jsonb.as_ref()
    }
}

static CORRUPT_JSONB_TOTAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Total jsonb cells refused on read since process start (M10). Monotonic;
/// intended for a metrics exporter.
pub fn corrupt_jsonb_count() -> u64 {
    CORRUPT_JSONB_TOTAL.load(std::sync::atomic::Ordering::Relaxed)
}

impl RowBridgeError {
    /// Construct an invalid-input error with the given message. Mirrors the
    /// `CqlError::Invalid(msg)` construction in the original code.
    pub fn invalid(msg: impl Into<String>) -> Self {
        RowBridgeError(Box::new(RowBridgeErrorInner {
            message: msg.into(),
            jsonb: None,
        }))
    }

    /// A refused jsonb cell. Counts the refusal (M10) and logs it, since the
    /// read that hits it fails.
    pub fn jsonb(fault: JsonbFault) -> Self {
        CORRUPT_JSONB_TOTAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::error!(%fault, "refusing jsonb cell");
        RowBridgeError(Box::new(RowBridgeErrorInner {
            message: fault.to_string(),
            jsonb: Some(fault),
        }))
    }

    /// The typed jsonb fault, when this error came from a jsonb cell.
    pub fn jsonb_fault(&self) -> Option<&JsonbFault> {
        self.0.jsonb.as_ref()
    }

    /// The error message.
    pub fn message(&self) -> &str {
        &self.0.message
    }

    /// Take the error message by value.
    pub fn into_message(self) -> String {
        self.0.message
    }
}

impl std::fmt::Display for RowBridgeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.message)
    }
}

impl std::error::Error for RowBridgeError {}

/// A stored cell (partition key, clustering key, or column cell) that cannot be
/// decoded. Reads fail with this error rather than presenting the value as NULL
/// (FM `RB-Tcf7ca2cc`): a corrupt value handed to a client as "missing" is
/// silent data loss.
///
/// The bridge knows the column and partition key; the caller knows the table
/// and attaches it with [`RowDecodeError::in_table`].
///
/// One pointer wide: the fields live behind a `Box`, so every per-row
/// `Result<_, RowDecodeError>` on the read path stays small (it was 104 bytes
/// inline). The `row_decode_error_is_small` test guards the size.
#[derive(Clone, PartialEq, Eq)]
pub struct RowDecodeError(Box<RowDecodeErrorFields>);

#[derive(Clone, PartialEq, Eq)]
struct RowDecodeErrorFields {
    table: Option<String>,
    column: String,
    partition_key: Vec<u8>,
    reason: String,
    jsonb: Option<Box<JsonbFault>>,
}

/// Prints as the struct did before its fields were boxed.
impl std::fmt::Debug for RowDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowDecodeError")
            .field("table", &self.0.table)
            .field("column", &self.0.column)
            .field("partition_key", &self.0.partition_key)
            .field("reason", &self.0.reason)
            .field("jsonb", &self.0.jsonb)
            .finish()
    }
}

impl RowDecodeError {
    /// Build an error for `column` in the partition identified by `partition_key`.
    pub fn new(column: impl Into<String>, partition_key: &[u8], reason: impl Into<String>) -> Self {
        Self(Box::new(RowDecodeErrorFields {
            table: None,
            column: column.into(),
            partition_key: partition_key.to_vec(),
            reason: reason.into(),
            jsonb: None,
        }))
    }

    /// Attach the typed jsonb fault behind this error (`None` leaves it unset).
    #[must_use]
    pub fn with_jsonb_fault(mut self, fault: Option<JsonbFault>) -> Self {
        self.0.jsonb = fault.map(Box::new);
        self
    }

    /// The typed jsonb fault, when the failing cell was jsonb (T-151).
    pub fn jsonb_fault(&self) -> Option<&JsonbFault> {
        self.0.jsonb.as_deref()
    }

    /// Attach the table name (`keyspace.table`) if none is set yet. The
    /// innermost caller that knows the table wins.
    #[must_use]
    pub fn in_table(mut self, table: impl Into<String>) -> Self {
        if self.0.table.is_none() {
            self.0.table = Some(table.into());
        }
        self
    }

    /// The table this error was raised in, if a caller attached it.
    pub fn table(&self) -> Option<&str> {
        self.0.table.as_deref()
    }

    /// The column whose stored value could not be decoded.
    pub fn column(&self) -> &str {
        &self.0.column
    }

    /// Raw partition key bytes of the affected partition.
    pub fn partition_key(&self) -> &[u8] {
        &self.0.partition_key
    }

    /// Why decoding failed.
    pub fn reason(&self) -> &str {
        &self.0.reason
    }
}

impl std::fmt::Display for RowDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "corrupt cell")?;
        if let Some(table) = &self.0.table {
            write!(f, " in table {table}")?;
        }
        write!(f, ", column {}, partition key 0x", self.0.column)?;
        for b in &self.0.partition_key {
            write!(f, "{b:02x}")?;
        }
        write!(f, ": {}", self.0.reason)
    }
}

impl std::error::Error for RowDecodeError {}

pub use codec::{decode_value, encode_value, parse_cql_type, parse_cql_type_in_keyspace};
pub use row::{
    build_decorated_key, build_decorated_key_owned, build_delete_row, build_row, column_projection,
    consume_partition_rows_with_clustering, decode_clustering, decode_pk, encode_clustering,
    into_partition_rows_with_storage_mapping, partition_to_rows, partition_to_rows_with_clustering,
    partition_to_rows_with_storage_mapping, projected_column_raw_encodable,
    projected_storage_to_table, visit_partition_rows_with_clustering,
    write_partition_raw_rows_projected, write_partition_raw_rows_with_storage_mapping,
    OwnedPartitionRows, RowKey,
};

// Liveness helpers are re-exported for `ferrosa-cql`'s remaining metadata
// decomposition variants, which still live in `ferrosa-cql` but reuse these.
pub use row::{cell_is_live, ldt_is_expired, overlay_static_cells, ttl_local_deletion_time};

// Collection (CRDT per-element) cell encoding/assembly. Lives here (not in
// `ferrosa-cql`) because both the write builder and the read assembly use this
// crate's `encode_value`/`decode_value` codecs and `ferrosa_common::reconcile`,
// and the primary SELECT read path (`row::decode_output_row`) must call the
// assembly directly. `ferrosa-cql::collection_cells` re-exports these.
pub use collection::{
    assemble_collection, assemble_column_cells, build_collection_cells, corrupt_element_count,
    list_cell_path, timeuuid_time, AssembleError, CollectionOp, UnsupportedCollectionOp,
};

#[cfg(test)]
mod row_decode_error_tests {
    use super::RowDecodeError;

    /// Size guard: every per-row decode returns `Result<_, RowDecodeError>`.
    /// Keep the error one pointer wide.
    #[test]
    fn row_decode_error_is_small() {
        assert_eq!(std::mem::size_of::<RowDecodeError>(), 8);
        assert_eq!(std::mem::size_of::<Result<(), RowDecodeError>>(), 8);
    }

    /// Golden: Display and accessors read the same after the fields moved
    /// behind a `Box`.
    #[test]
    fn display_and_accessors_golden() {
        let err = RowDecodeError::new("v", &[0xab, 0x01], "truncated").in_table("ks.t");
        assert_eq!(
            err.to_string(),
            "corrupt cell in table ks.t, column v, partition key 0xab01: truncated"
        );
        assert_eq!(err.table(), Some("ks.t"));
        assert_eq!(err.column(), "v");
        assert_eq!(err.partition_key(), &[0xab, 0x01]);
        assert_eq!(err.reason(), "truncated");
        assert!(err.jsonb_fault().is_none());
        // The innermost table wins.
        assert_eq!(err.in_table("other").table(), Some("ks.t"));
    }
}

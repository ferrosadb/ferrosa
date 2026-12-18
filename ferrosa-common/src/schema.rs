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

//! Table schema definitions shared across storage and schema crates.
//!
//! `TableSchema` describes a table's column structure: partition key type,
//! clustering columns, static columns, and regular columns. It does NOT
//! depend on ferrosa-sstable — conversion to `SerializationHeader` lives
//! in ferrosa-storage::flush to avoid circular dependencies.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

/// A single column definition within a table schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDefinition {
    /// Column name.
    pub name: String,
    /// Cassandra type class name (e.g., `org.apache.cassandra.db.marshal.UTF8Type`).
    pub type_name: String,
}

/// The table extension that marks a table as involved in CQL transactions:
/// the "transactional table" advisory (ADR-025 point 10, FMEA CL-90).
///
/// On a table carrying it, every coordinator refuses a plain write below
/// QUORUM (LOCAL_QUORUM too when the keyspace spans data centres), and every
/// node floors the table's row watermarks at its clock when it registers the
/// table (at boot, or when it applies the advisory). It is carried in the
/// schema, so a cluster replicates it through Raft. It is sticky: `ALTER
/// TABLE … WITH extensions` merges keys and never removes one.
pub const TRANSACTION_ADVISORY_EXTENSION: &str = "transaction.advisory";

/// Whether `extensions` carry the "transactional table" advisory
/// ([`TRANSACTION_ADVISORY_EXTENSION`] set to `true`, case-insensitively).
#[must_use]
pub fn has_transaction_advisory(extensions: &HashMap<String, String>) -> bool {
    extensions
        .get(TRANSACTION_ADVISORY_EXTENSION)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// The table extension a node sets, through Raft, once it has APPLIED the
/// table's advisory: `transaction.advisory.applied.<host id>` = `true`
/// (t_2ad8bdb5). The transaction fence reads one per ring member, so it knows
/// no coordinator still admits a write below QUORUM. Carried in the schema,
/// it survives restarts and reaches a member that joins later.
pub const TRANSACTION_ADVISORY_APPLIED_PREFIX: &str = "transaction.advisory.applied.";

/// The table extension that opens the transaction fence on a cluster:
/// `transaction.fence` = [`TRANSACTION_FENCE_OPEN`] (t_2ad8bdb5, t_c57e6b0f).
///
/// Proposed only after every ring member applied the advisory AND a repair
/// left every write on a quorum
/// (`Ferrosa.Accord.CommitValidationCluster.repair_then_fence_strictly_serializable`).
/// Until a coordinator has applied it, a cluster transaction that reads the
/// table refuses. Sticky like the advisory.
pub const TRANSACTION_FENCE_EXTENSION: &str = "transaction.fence";

/// The value of [`TRANSACTION_FENCE_EXTENSION`] once the fence is open.
pub const TRANSACTION_FENCE_OPEN: &str = "open";

/// The extension key recording that the node `host_id` applied the advisory.
#[must_use]
pub fn advisory_applied_key(host_id: &uuid::Uuid) -> String {
    format!("{TRANSACTION_ADVISORY_APPLIED_PREFIX}{host_id}")
}

/// Whether `extensions` record that node `host_id` applied the advisory.
#[must_use]
pub fn advisory_applied_by(extensions: &HashMap<String, String>, host_id: &uuid::Uuid) -> bool {
    extensions
        .get(&advisory_applied_key(host_id))
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// Whether the transaction fence is open on a table with these `extensions`.
#[must_use]
pub fn has_open_transaction_fence(extensions: &HashMap<String, String>) -> bool {
    extensions
        .get(TRANSACTION_FENCE_EXTENSION)
        .is_some_and(|value| value.eq_ignore_ascii_case(TRANSACTION_FENCE_OPEN))
}

/// Whether `key` is an extension only the server may set: the fence marker
/// and the per-node advisory acknowledgements. A client that set one would
/// open the fence without the repair it stands for.
#[must_use]
pub fn is_server_only_transaction_extension(key: &str) -> bool {
    key.eq_ignore_ascii_case(TRANSACTION_FENCE_EXTENSION)
        || key
            .to_ascii_lowercase()
            .starts_with(TRANSACTION_ADVISORY_APPLIED_PREFIX)
}

/// NVMe-pinning configuration derived from table extensions.
///
/// When a table is created with `extensions = {'storage.pin': 'nvme'}`,
/// its SSTables are kept on local NVMe storage only — never uploaded to S3
/// and never evicted from `LocalCache`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PinConfig {
    /// True when the table's `storage.pin` extension is `"nvme"`.
    pub nvme: bool,
}

impl PinConfig {
    /// Returns true if the table is pinned to NVMe (must stay local, skip S3).
    pub fn is_pinned(&self) -> bool {
        self.nvme
    }

    /// Build a `PinConfig` from a raw extensions map (e.g. from `WITH extensions`).
    pub fn from_extensions(extensions: &HashMap<String, String>) -> Self {
        Self {
            nvme: extensions
                .get("storage.pin")
                .map(|v| v == "nvme")
                .unwrap_or(false),
        }
    }
}

/// Describes a table's column structure.
///
/// Column ordering: static columns first (by position in `static_columns`),
/// then regular columns (by position in `regular_columns`). This matches
/// Cassandra's internal column index assignment.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TableSchema {
    pub keyspace: String,
    pub table: String,
    /// Cassandra type class name for the partition key.
    pub key_type: String,
    pub clustering_columns: Vec<ColumnDefinition>,
    pub static_columns: Vec<ColumnDefinition>,
    /// Regular columns, ordered by column index.
    pub regular_columns: Vec<ColumnDefinition>,
    /// Optional table-level extension key/value pairs.
    ///
    /// Set via `WITH extensions = {'key': 'value'}` in CQL. Used to carry
    /// storage hints such as `storage.pin = nvme`.
    #[serde(default)]
    pub extensions: HashMap<String, String>,
}

/// Returns the fixed-width byte count for a Cassandra marshal type, or
/// `None` if the type is variable-width.
///
/// Used as a fail-loud guard against malformed cells reaching the SSTable
/// writer. The ferrosa-cql `now()` builtin previously returned an 8-byte
/// Timestamp for TimeUUID columns; the bad cell flowed through the write
/// path, the commit log, and the memtable, then wedged every flush
/// because the writer rejected the 8-byte payload for a 16-byte type. See
/// specs/in-process/bug-memtable-flush-wedge-truncated-timeuuid-from-now-
/// function.md.
///
/// Variable-width types (Inet — 4 or 16 bytes — text, blob, decimal,
/// varint, list/set/map/tuple/UDT) return `None` and are not validated
/// at this layer; their lengths are checked at decode time downstream.
/// The declared dimension of a vector column, from either spelling of its
/// type, or `None` if it is not a dimensioned vector.
///
/// A column reaches this function spelled one of two ways depending on which
/// side is asking, and both are the same type:
///
/// | side | spelling |
/// |---|---|
/// | CQL / `TableMetadata::columns` | `vector<float, 3>` |
/// | storage / `ColumnDefinition::type_name` | `org.apache.cassandra.db.marshal.VectorType(FloatType,3)` |
///
/// This existed as a private CQL-form-only parser in `ferrosa-cql`'s router
/// while the engine held the marshal form. Nothing crossed that line yet, so
/// nothing was broken — but the two are one `type_name` apart, and the failure
/// it was set up for is silent: `None` means "not a vector", which is
/// indistinguishable from "I could not read this spelling", so a vector index
/// would decline to build without saying why. One parser for both spellings is
/// what stops that, so the caller's `None` means what it says.
pub fn vector_dimension(type_name: &str) -> Option<usize> {
    let trimmed = type_name.trim();

    // Marshal form: `[org.apache.cassandra.db.marshal.]VectorType(<elem>,<dim>)`,
    // where `<elem>` may itself be fully qualified. The class prefix is
    // stripped up to `VectorType(`, never at the last `.`: that dot can sit
    // inside the arguments (t_ad6d3122). Matched before lowercasing so the
    // element type keeps its own case.
    let marshal = match trimmed.find("VectorType(") {
        Some(start) if trimmed[..start].is_empty() || trimmed[..start].ends_with('.') => {
            &trimmed[start..]
        }
        _ => trimmed,
    };
    if let Some(args) = marshal
        .strip_prefix("VectorType(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        return args
            .rsplit_once(',')
            .and_then(|(_, dim)| dim.trim().parse::<usize>().ok());
    }

    // CQL form: `vector<<elem>, <dim>>`.
    let lower = trimmed.to_ascii_lowercase();
    let args = lower.strip_prefix("vector<")?.strip_suffix('>')?;
    args.rsplit_once(',')
        .and_then(|(_, dim)| dim.trim().parse::<usize>().ok())
}

pub fn fixed_width_for_marshal_type(type_name: &str) -> Option<usize> {
    match type_name {
        "org.apache.cassandra.db.marshal.TimeUUIDType"
        | "org.apache.cassandra.db.marshal.UUIDType"
        | "org.apache.cassandra.db.marshal.LexicalUUIDType" => Some(16),
        "org.apache.cassandra.db.marshal.Int32Type" => Some(4),
        "org.apache.cassandra.db.marshal.LongType"
        | "org.apache.cassandra.db.marshal.TimestampType"
        | "org.apache.cassandra.db.marshal.DateType"
        | "org.apache.cassandra.db.marshal.TimeType"
        | "org.apache.cassandra.db.marshal.CounterColumnType" => Some(8),
        "org.apache.cassandra.db.marshal.FloatType" => Some(4),
        "org.apache.cassandra.db.marshal.DoubleType" => Some(8),
        "org.apache.cassandra.db.marshal.BooleanType"
        | "org.apache.cassandra.db.marshal.ByteType" => Some(1),
        "org.apache.cassandra.db.marshal.ShortType" => Some(2),
        "org.apache.cassandra.db.marshal.SimpleDateType" => Some(4),
        _ => None,
    }
}

/// Validate that an encoded cell's byte length matches the column's
/// declared fixed-width type. Returns `Err(reason)` on mismatch with a
/// message including the expected and actual lengths.
///
/// Empty bytes are always allowed (NULL cell or tombstone tracking).
/// Variable-width types pass through unchecked.
pub fn validate_cell_bytes(type_name: &str, bytes: &[u8]) -> Result<(), String> {
    if bytes.is_empty() {
        return Ok(());
    }
    if let Some(expected) = fixed_width_for_marshal_type(type_name) {
        if bytes.len() != expected {
            return Err(format!(
                "{} expects {} raw bytes but value provided {}",
                type_name,
                expected,
                bytes.len()
            ));
        }
    }
    Ok(())
}

/// Validate that a row's `clustering` bytes match the shape demanded by
/// `clustering_columns`. Returns `Err(reason)` on mismatch.
///
/// Mirrors `ferrosa_sstable::writer::validate_clustering_shape` so the
/// fail-loud guard fires at the storage boundary (Memtable::put) AND the
/// flush-time quarantine path can route bad clustering bytes to the
/// JSONL file instead of letting the SSTable writer panic the flush.
///
/// Format (matches how `ferrosa_cql::bridge::encode_clustering`
/// produces and how `serialize_row` consumes the bytes):
/// - 0 clustering columns: any (including empty) is OK.
/// - 1 clustering column: row.clustering is RAW component bytes;
///   fixed-length types must match exactly.
/// - 2+ clustering columns: row.clustering is a u16-prefixed composite
///   `[u16 len][bytes]...` per component; each component is validated
///   against its declared type.
///
/// See specs/in-process/bug-memtable-flush-wedge-truncated-timeuuid-from-
/// now-function.md.
pub fn validate_clustering_shape(
    clustering_columns: &[ColumnDefinition],
    clustering: &[u8],
) -> Result<(), String> {
    let num_ck = clustering_columns.len();
    if num_ck == 0 {
        return Ok(());
    }
    if clustering.is_empty() {
        let expected_hint = if num_ck == 1 {
            match fixed_width_for_marshal_type(&clustering_columns[0].type_name) {
                Some(n) => format!(
                    " (schema expects {n} raw bytes for {})",
                    clustering_columns[0].type_name
                ),
                None => String::new(),
            }
        } else {
            String::new()
        };
        return Err(format!(
            "clustering bytes are empty but schema declares {num_ck} clustering column(s){expected_hint}"
        ));
    }
    if num_ck == 1 {
        let type_name = &clustering_columns[0].type_name;
        if let Some(fixed_len) = fixed_width_for_marshal_type(type_name) {
            if clustering.len() != fixed_len {
                return Err(format!(
                    "clustering column 0 ({type_name}) expects {fixed_len} raw bytes but row provided {got}",
                    got = clustering.len(),
                ));
            }
        }
        return Ok(());
    }
    // Multi-column composite: u16-prefixed.
    let mut pos = 0usize;
    for (col_idx, column) in clustering_columns.iter().enumerate() {
        if pos + 2 > clustering.len() {
            return Err(format!(
                "truncated composite clustering — column {col_idx} ({}) expected u16 length prefix at byte offset {pos} but buffer is only {total} bytes",
                column.type_name,
                total = clustering.len(),
            ));
        }
        let prefix = u16::from_be_bytes([clustering[pos], clustering[pos + 1]]) as usize;
        pos += 2;
        if pos + prefix > clustering.len() {
            return Err(format!(
                "truncated composite clustering — column {col_idx} ({}) length prefix claims {prefix} bytes but only {remaining} remain",
                column.type_name,
                remaining = clustering.len() - pos,
            ));
        }
        if let Some(fixed_len) = fixed_width_for_marshal_type(&column.type_name) {
            if prefix != fixed_len {
                return Err(format!(
                    "clustering column {col_idx} ({}) expects {fixed_len} bytes but row provided {prefix}",
                    column.type_name,
                ));
            }
        }
        pos += prefix;
    }
    if pos != clustering.len() {
        return Err(format!(
            "{trailing} trailing byte(s) after composite clustering columns",
            trailing = clustering.len() - pos,
        ));
    }
    Ok(())
}

/// `TableSchema::extensions` key holding the table's data file format,
/// `bti` or `fnf`. Absent means the node's default (ADR-022).
pub const SSTABLE_FORMAT_EXTENSION: &str = "sstable_format";

/// `TableSchema::extensions` key holding the table's `gc_grace_seconds`.
pub const GC_GRACE_EXTENSION: &str = "gc_grace_seconds";

impl TableSchema {
    /// Derives the `PinConfig` for this table from its extensions.
    pub fn pin_config(&self) -> PinConfig {
        PinConfig::from_extensions(&self.extensions)
    }

    /// The table's `gc_grace_seconds`, carried in `extensions` under
    /// [`GC_GRACE_EXTENSION`]. `Ok(None)` when the schema does not carry one (an
    /// older schema, or a test fixture): callers must treat that as "do not purge
    /// tombstones", never as zero. An unparseable value is an error, not a default.
    pub fn gc_grace_seconds(&self) -> Result<Option<u32>, String> {
        let Some(raw) = self.extensions.get(GC_GRACE_EXTENSION) else {
            return Ok(None);
        };
        raw.trim().parse::<u32>().map(Some).map_err(|e| {
            format!(
                "{}.{}: invalid {GC_GRACE_EXTENSION} {raw:?}: {e}",
                self.keyspace, self.table
            )
        })
    }

    /// Returns the type names of all clustering columns, in order.
    pub fn clustering_types(&self) -> Vec<String> {
        self.clustering_columns
            .iter()
            .map(|c| c.type_name.clone())
            .collect()
    }

    /// Look up a column's index by name.
    ///
    /// Static columns are indexed first (0..static_columns.len()),
    /// then regular columns (static_columns.len()..).
    pub fn column_index(&self, name: &str) -> Option<u16> {
        for (i, col) in self.static_columns.iter().enumerate() {
            if col.name == name {
                return Some(i as u16);
            }
        }
        let offset = self.static_columns.len();
        for (i, col) in self.regular_columns.iter().enumerate() {
            if col.name == name {
                return Some((offset + i) as u16);
            }
        }
        None
    }

    /// The inverse of [`Self::column_index`]: the column a cell ordinal refers
    /// to. Statics occupy `0..static_columns.len()`, regulars follow. Returns
    /// `None` for an ordinal past the last regular column.
    ///
    /// Every consumer that maps a row-cell ordinal back to a column must use
    /// this, so no two paths can disagree about the static offset.
    pub fn column_at_ordinal(&self, ordinal: u16) -> Option<&ColumnDefinition> {
        let idx = usize::from(ordinal);
        let static_count = self.static_columns.len();
        match idx.checked_sub(static_count) {
            None => self.static_columns.get(idx),
            Some(regular_idx) => self.regular_columns.get(regular_idx),
        }
    }

    /// Returns a startup warning for schemas whose stored static/regular
    /// column order does not match Cassandra's column-name comparator.
    ///
    /// Ferrosa preserves the stored schema order when reading existing
    /// SSTables, because reordering the schema without remapping row-cell
    /// ordinals would corrupt old data. New schema creation should use the
    /// canonical order so exported/imported SSTables match Cassandra.
    pub fn legacy_storage_column_order_warning(&self) -> Option<String> {
        fn names(cols: &[ColumnDefinition]) -> Vec<&str> {
            cols.iter().map(|c| c.name.as_str()).collect()
        }

        fn sorted_names(cols: &[ColumnDefinition]) -> Vec<&str> {
            let mut sorted = names(cols);
            sorted.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            sorted
        }

        let mut mismatches = Vec::new();
        let static_names = names(&self.static_columns);
        let sorted_static_names = sorted_names(&self.static_columns);
        if static_names != sorted_static_names {
            mismatches.push(format!(
                "static_columns stored=[{}] canonical=[{}]",
                static_names.join(","),
                sorted_static_names.join(",")
            ));
        }

        let regular_names = names(&self.regular_columns);
        let sorted_regular_names = sorted_names(&self.regular_columns);
        if regular_names != sorted_regular_names {
            mismatches.push(format!(
                "regular_columns stored=[{}] canonical=[{}]",
                regular_names.join(","),
                sorted_regular_names.join(",")
            ));
        }

        if mismatches.is_empty() {
            None
        } else {
            Some(format!(
                "table {}.{} has legacy non-canonical storage column order: {}; existing SSTables may not be Cassandra-import compatible. Do not reorder this schema without remapping row cell ordinals.",
                self.keyspace,
                self.table,
                mismatches.join("; ")
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema_with_extensions(pairs: &[(&str, &str)]) -> TableSchema {
        TableSchema {
            keyspace: "ks".into(),
            table: "t".into(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".into(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![],
            extensions: pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    #[test]
    fn gc_grace_is_absent_valid_or_an_error_never_a_silent_default() {
        assert_eq!(schema_with_extensions(&[]).gc_grace_seconds(), Ok(None));
        assert_eq!(
            schema_with_extensions(&[(GC_GRACE_EXTENSION, "864000")]).gc_grace_seconds(),
            Ok(Some(864_000))
        );
        assert_eq!(
            schema_with_extensions(&[(GC_GRACE_EXTENSION, "0")]).gc_grace_seconds(),
            Ok(Some(0)),
            "zero is a real setting: purge as soon as it is safe"
        );
        for bad in ["abc", "-1", "", "1.5", "99999999999"] {
            assert!(
                schema_with_extensions(&[(GC_GRACE_EXTENSION, bad)])
                    .gc_grace_seconds()
                    .is_err(),
                "{bad:?} must be rejected"
            );
        }
    }

    /// The same column is spelled two ways depending on which side asks, and
    /// one parser must answer for both.
    ///
    /// `route_create_index` reads the CQL spelling out of `TableMetadata`;
    /// the storage engine's `TableSchema` carries the marshal spelling
    /// (`ColumnDefinition::type_name`). A parser that understands only one
    /// returns `None` for the other — and `None` here means "not a vector",
    /// which is indistinguishable from "I could not read this", so a vector
    /// index silently declines to build rather than failing.
    #[test]
    fn a_vector_dimension_is_read_from_either_spelling_of_the_type() {
        for spelling in [
            "vector<float, 3>",
            "vector<float,3>",
            "VECTOR<Float, 3>",
            "  vector<float, 3>  ",
            "org.apache.cassandra.db.marshal.VectorType(FloatType,3)",
            "org.apache.cassandra.db.marshal.VectorType(FloatType, 3)",
            "VectorType(FloatType,3)",
            // Cassandra's own spelling qualifies the element class too; the
            // last `.` then sits inside the arguments (t_ad6d3122).
            "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FloatType,3)",
            "VectorType(org.apache.cassandra.db.marshal.FloatType, 3)",
        ] {
            assert_eq!(
                vector_dimension(spelling),
                Some(3),
                "both sides spell this column the same type: {spelling:?}"
            );
        }
    }

    #[test]
    fn a_non_vector_type_has_no_vector_dimension() {
        for spelling in [
            "org.apache.cassandra.db.marshal.UTF8Type",
            "text",
            "list<float>",
            "vector<float>",
            "vector<float, notanumber>",
            "VectorType(FloatType)",
            "",
        ] {
            assert_eq!(
                vector_dimension(spelling),
                None,
                "not a dimensioned vector: {spelling:?}"
            );
        }
    }

    #[test]
    fn fixed_width_known_types() {
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.TimeUUIDType"),
            Some(16)
        );
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.UUIDType"),
            Some(16)
        );
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.Int32Type"),
            Some(4)
        );
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.LongType"),
            Some(8)
        );
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.BooleanType"),
            Some(1)
        );
    }

    #[test]
    fn fixed_width_variable_types_return_none() {
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.UTF8Type"),
            None
        );
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.BytesType"),
            None
        );
        // Inet is 4 (v4) or 16 (v6), so we don't pin it at this layer.
        assert_eq!(
            fixed_width_for_marshal_type("org.apache.cassandra.db.marshal.InetAddressType"),
            None
        );
    }

    /// Regression test for the memtable-flush wedge: an 8-byte cell
    /// (the millisecond Timestamp the buggy `now()` produced) bound
    /// to a TimeUUID column must be rejected by the validator.
    #[test]
    fn validate_rejects_8_byte_value_in_timeuuid_column() {
        let bad = vec![0u8; 8];
        let err = validate_cell_bytes("org.apache.cassandra.db.marshal.TimeUUIDType", &bad)
            .expect_err("8-byte cell in TimeUUID column must be rejected");
        assert!(
            err.contains("16"),
            "error message should cite 16 bytes: {err}"
        );
        assert!(
            err.contains("8"),
            "error message should cite actual 8 bytes: {err}"
        );
    }

    #[test]
    fn validate_accepts_correct_widths() {
        assert!(
            validate_cell_bytes("org.apache.cassandra.db.marshal.TimeUUIDType", &[0u8; 16]).is_ok()
        );
        assert!(
            validate_cell_bytes("org.apache.cassandra.db.marshal.Int32Type", &[0u8; 4]).is_ok()
        );
        assert!(validate_cell_bytes("org.apache.cassandra.db.marshal.LongType", &[0u8; 8]).is_ok());
    }

    #[test]
    fn validate_passes_through_variable_width_types() {
        // Anything goes through for UTF8/Bytes/etc.
        assert!(validate_cell_bytes(
            "org.apache.cassandra.db.marshal.UTF8Type",
            "hello world".as_bytes()
        )
        .is_ok());
        assert!(
            validate_cell_bytes("org.apache.cassandra.db.marshal.BytesType", &[0u8; 999]).is_ok()
        );
    }

    #[test]
    fn validate_empty_bytes_always_ok() {
        // Empty cells (null markers) should not trip the length check.
        assert!(validate_cell_bytes("org.apache.cassandra.db.marshal.TimeUUIDType", &[]).is_ok());
    }

    /// Production-observed wedge shape: the bug's malformed bytes are
    /// in `row.clustering` (8 bytes) on a TimeUUID-clustered table
    /// where the schema demands 16. The per-cell validator missed
    /// this; this test pins the clustering-validator's behaviour.
    #[test]
    fn validate_clustering_rejects_8_bytes_in_timeuuid_column() {
        let cols = vec![ColumnDefinition {
            name: "call_id".to_string(),
            type_name: "org.apache.cassandra.db.marshal.TimeUUIDType".to_string(),
        }];
        let err = validate_clustering_shape(&cols, &[0u8; 8])
            .expect_err("8-byte clustering on TimeUUID column must be rejected");
        assert!(err.contains("16"), "error must cite 16 expected: {err}");
        assert!(err.contains("8"), "error must cite 8 actual: {err}");
    }

    #[test]
    fn validate_clustering_accepts_16_bytes_in_timeuuid_column() {
        let cols = vec![ColumnDefinition {
            name: "call_id".to_string(),
            type_name: "org.apache.cassandra.db.marshal.TimeUUIDType".to_string(),
        }];
        assert!(validate_clustering_shape(&cols, &[0u8; 16]).is_ok());
    }

    #[test]
    fn validate_clustering_no_columns_accepts_anything() {
        assert!(validate_clustering_shape(&[], &[]).is_ok());
        assert!(validate_clustering_shape(&[], &[1, 2, 3]).is_ok());
    }

    #[test]
    fn validate_clustering_empty_with_columns_rejected() {
        let cols = vec![ColumnDefinition {
            name: "ck".to_string(),
            type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
        }];
        let err = validate_clustering_shape(&cols, &[])
            .expect_err("empty clustering on schema with 1 clustering column must be rejected");
        assert!(
            err.contains("4"),
            "error should cite expected 4 bytes: {err}"
        );
    }

    #[test]
    fn validate_clustering_multi_column_composite_ok() {
        let cols = vec![
            ColumnDefinition {
                name: "a".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            },
            ColumnDefinition {
                name: "b".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            },
        ];
        // [u16 len=3]"abc"[u16 len=4][int 1]
        let composite = [0u8, 3, b'a', b'b', b'c', 0u8, 4, 0u8, 0u8, 0u8, 1u8];
        assert!(validate_clustering_shape(&cols, &composite).is_ok());
    }

    #[test]
    fn column_definition_stores_name_and_type() {
        let col = ColumnDefinition {
            name: "age".to_string(),
            type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
        };
        assert_eq!(col.name, "age");
        assert_eq!(col.type_name, "org.apache.cassandra.db.marshal.Int32Type");
    }

    #[test]
    fn table_schema_construction() {
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "users".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![ColumnDefinition {
                name: "id".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            static_columns: vec![],
            regular_columns: vec![
                ColumnDefinition {
                    name: "name".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
                ColumnDefinition {
                    name: "age".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                },
            ],
            extensions: Default::default(),
        };
        assert_eq!(schema.keyspace, "ks");
        assert_eq!(schema.table, "users");
        assert_eq!(schema.regular_columns.len(), 2);
    }

    #[test]
    fn clustering_types_returns_type_names() {
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![
                ColumnDefinition {
                    name: "c1".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                },
                ColumnDefinition {
                    name: "c2".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
            ],
            static_columns: vec![],
            regular_columns: vec![],
            extensions: Default::default(),
        };
        assert_eq!(
            schema.clustering_types(),
            vec![
                "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            ]
        );
    }

    #[test]
    fn column_index_finds_regular_columns() {
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![ColumnDefinition {
                name: "s1".to_string(),
                type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
            }],
            regular_columns: vec![
                ColumnDefinition {
                    name: "name".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
                ColumnDefinition {
                    name: "age".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                },
            ],
            extensions: Default::default(),
        };
        // Static columns are indexed first, then regular columns
        assert_eq!(schema.column_index("s1"), Some(0));
        assert_eq!(schema.column_index("name"), Some(1));
        assert_eq!(schema.column_index("age"), Some(2));
        assert_eq!(schema.column_index("nonexistent"), None);

        // column_at_ordinal is the exact inverse, and nothing exists past the end.
        for name in ["s1", "name", "age"] {
            let ordinal = schema.column_index(name).unwrap();
            assert_eq!(schema.column_at_ordinal(ordinal).unwrap().name, name);
        }
        assert!(schema.column_at_ordinal(3).is_none());
    }

    #[test]
    fn column_index_no_static_columns() {
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "t".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![
                ColumnDefinition {
                    name: "a".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
                ColumnDefinition {
                    name: "b".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
            ],
            extensions: Default::default(),
        };
        assert_eq!(schema.column_index("a"), Some(0));
        assert_eq!(schema.column_index("b"), Some(1));
    }

    #[test]
    fn warns_when_storage_columns_are_not_cassandra_name_ordered() {
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "legacy".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![
                ColumnDefinition {
                    name: "v_text".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
                ColumnDefinition {
                    name: "v_int".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                },
            ],
            extensions: Default::default(),
        };

        let warning = schema
            .legacy_storage_column_order_warning()
            .expect("declaration-order v_text/v_int should be detected as legacy");
        assert!(warning.contains("ks.legacy"));
        assert!(warning.contains("regular_columns"));
        assert!(warning.contains("v_text,v_int"));
        assert!(warning.contains("v_int,v_text"));
    }

    #[test]
    fn no_warning_when_storage_columns_are_cassandra_name_ordered() {
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "canonical".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![
                ColumnDefinition {
                    name: "v_int".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.Int32Type".to_string(),
                },
                ColumnDefinition {
                    name: "v_text".to_string(),
                    type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
                },
            ],
            extensions: Default::default(),
        };

        assert!(schema.legacy_storage_column_order_warning().is_none());
    }
}

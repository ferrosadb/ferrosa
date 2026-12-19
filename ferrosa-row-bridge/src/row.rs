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

//! `Partition` -> row decomposition and partition/clustering key decoders.
//!
//! Moved verbatim (behaviour-identical) from `ferrosa-cql::bridge` so the CQL
//! and Postgres front-ends share one column-ordering / tombstone-skipping path.
//! Duplicating this logic would risk silently-divergent row ordering — the top
//! FMEA risk for the SQL front-end — so it lives here once.

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use ferrosa_common::{CellValue, CqlType, CqlValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};

use crate::codec::{decode_value, encode_value};
use crate::{RowBridgeError, RowDecodeError};

/// A decoded row paired with its raw clustering-key bytes.
pub type ClusteredRow = (Vec<u8>, Vec<Option<CqlValue>>);

/// Convert a storage `Partition` back to result rows for CQL RESULT encoding.
///
/// Each returned row is a `Vec<Option<CqlValue>>` with one entry per column
/// in `column_names`. Tombstone rows and cells are represented as `None`.
///
/// # Errors
/// [`RowDecodeError`] when a stored key or cell cannot be decoded. A corrupt
/// value is never returned as `None`.
pub fn partition_to_rows(
    partition: &ferrosa_sstable::types::Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
) -> Result<Vec<Vec<Option<CqlValue>>>, RowDecodeError> {
    let pk_set: std::collections::HashSet<usize> = pk_columns.iter().copied().collect();
    let ck_set: std::collections::HashSet<usize> = ck_columns.iter().copied().collect();
    let storage_to_table: Vec<usize> = (0..column_names.len())
        .filter(|i| !pk_set.contains(i) && !ck_set.contains(i))
        .collect();

    partition_to_rows_with_storage_mapping(
        partition,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        &storage_to_table,
    )
}

/// True if a `local_deletion_time` (seconds since epoch) has passed.
/// `i32::MAX` is the "no expiry" sentinel and never expires.
pub fn ldt_is_expired(local_deletion_time: i32, now_secs: i32) -> bool {
    // i32::MAX is the "no expiry" sentinel (NO_DELETION_TIME).
    local_deletion_time != i32::MAX && now_secs >= local_deletion_time
}

/// True if a cell still holds a live value at `now_secs` — neither a tombstone
/// nor an expired TTL cell.
pub fn cell_is_live(cell: &CellValue, now_secs: i32) -> bool {
    !(cell.is_tombstone()
        || cell.is_expiring() && ldt_is_expired(cell.local_deletion_time, now_secs))
}

/// Convert a storage `Partition` using an explicit storage-index to table-index
/// map. New schemas use Cassandra column-name order for storage cells, which can
/// differ from original CQL declaration order.
pub fn partition_to_rows_with_storage_mapping(
    partition: &ferrosa_sstable::types::Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
) -> Result<Vec<Vec<Option<CqlValue>>>, RowDecodeError> {
    let mut result = Vec::new();
    visit_partition_rows_with_clustering(
        partition,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        storage_to_table,
        |_clustering, row| {
            result.push(row);
            ControlFlow::Continue(())
        },
    )?;
    Ok(result)
}

/// Like [`partition_to_rows_with_storage_mapping`] but pairs each produced
/// output row with the raw clustering-key bytes of the source row.
///
/// The coordinator-side paging cursor needs the clustering bytes of the last
/// row emitted on a page to resume mid-partition without skipping or
/// duplicating rows. Tombstone/TTL skipping logic lives here once so the
/// paired and unpaired variants stay byte-identical.
pub fn partition_to_rows_with_clustering(
    partition: &ferrosa_sstable::types::Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
) -> Result<Vec<ClusteredRow>, RowDecodeError> {
    let mut result = Vec::new();
    visit_partition_rows_with_clustering(
        partition,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        storage_to_table,
        |clustering, row| {
            result.push((clustering.to_vec(), row));
            ControlFlow::Continue(())
        },
    )?;
    Ok(result)
}

/// Visit surviving rows in a partition one at a time, paired with borrowed
/// clustering-key bytes.
///
/// Callers that page or filter streams can move each decoded row directly to
/// the next stage and stop early at a page boundary. The returned row owns its
/// decoded CQL values, but the clustering bytes are borrowed from the source
/// row so callers only copy them if they must persist an owned cursor.
pub fn visit_partition_rows_with_clustering<F>(
    partition: &ferrosa_sstable::types::Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
    mut visit: F,
) -> Result<(), RowDecodeError>
where
    F: FnMut(&[u8], Vec<Option<CqlValue>>) -> ControlFlow<()>,
{
    visit_partition_source_rows(
        partition,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        storage_to_table,
        |row, decoded| visit(row.clustering.as_slice(), decoded),
    )
}

/// Borrow the physical source alongside each visible decoded row. This lets
/// consumers project metadata without decoding twice or losing alignment
/// when the visibility check drops a tombstoned or expired row.
pub fn visit_partition_source_rows<F>(
    partition: &ferrosa_sstable::types::Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
    mut visit: F,
) -> Result<(), RowDecodeError>
where
    F: FnMut(&Row, Vec<Option<CqlValue>>) -> ControlFlow<()>,
{
    let now_secs = read_now_secs();
    let pk_values = decode_pk(&partition.key, pk_columns.len());
    let decode_context = RowDecodeContext {
        pk_values: &pk_values,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        storage_to_table,
        now_secs,
        partition_key: partition.key.key.as_bytes(),
        static_row: partition.static_row.as_ref(),
    };

    for row in &partition.rows {
        if !row_is_visible(row, now_secs) {
            continue;
        }

        let output_row = decode_output_row(row, &decode_context)?;
        if let ControlFlow::Break(()) = visit(row, output_row) {
            break;
        }
    }
    Ok(())
}

/// Consume surviving rows in a partition one at a time, moving clustering-key
/// bytes into the visitor.
///
/// Streaming read paths use this variant for page cursors: the output row is
/// moved to the page buffer, and the clustering key of the accepted cursor row
/// is moved rather than cloned from the source row. The returned partition key
/// is the original owned key allocation from the consumed partition, so callers
/// that need an owned paging cursor can move it without copying.
pub fn consume_partition_rows_with_clustering<F>(
    partition: Partition,
    column_names: &[String],
    column_types: &[CqlType],
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
    mut visit: F,
) -> Result<Vec<u8>, RowDecodeError>
where
    F: FnMut(&[u8], Vec<u8>, Vec<Option<CqlValue>>) -> ControlFlow<()>,
{
    let Partition {
        key,
        rows,
        static_row,
        ..
    } = partition;
    let now_secs = read_now_secs();
    let pk_values = decode_pk(&key, pk_columns.len());
    let decode_context = RowDecodeContext {
        pk_values: &pk_values,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        storage_to_table,
        now_secs,
        partition_key: key.key.as_bytes(),
        static_row: static_row.as_ref(),
    };

    {
        let pk_bytes = key.key.as_bytes();
        for row in rows {
            if !row_is_visible(&row, now_secs) {
                continue;
            }

            let (clustering, output_row) = match Arc::try_unwrap(row) {
                Ok(row) => decode_output_row_owned(row, &decode_context)?,
                Err(shared) => decode_output_row_borrowed(&shared, &decode_context)?,
            };
            if let ControlFlow::Break(()) = visit(pk_bytes, clustering, output_row) {
                break;
            }
        }
    }

    Ok(key.key.into_bytes())
}

/// The storage-to-table column mapping for rows of a projected scan.
///
/// A projected scan (`range_iter_projected*`, `range_read_projected_stream_*`)
/// returns every cell of a row so visibility is decided on the whole row, but
/// only the cells whose ordinal is in `wanted` carry their value; the others
/// hold an elided (empty) value. Decoding those as data would present an
/// empty value, or fail on a fixed-width type. This mapping keeps only the
/// `wanted` ordinals; every other ordinal maps past the end of the table's
/// columns, which every decoder here skips.
pub fn projected_storage_to_table(storage_to_table: &[usize], wanted: &[u16]) -> Vec<usize> {
    storage_to_table
        .iter()
        .enumerate()
        .map(|(storage_idx, &table_idx)| {
            let wanted_here = u16::try_from(storage_idx).is_ok_and(|idx| wanted.contains(&idx));
            if wanted_here {
                table_idx
            } else {
                usize::MAX
            }
        })
        .collect()
}

fn read_now_secs() -> i32 {
    i32::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
    )
    .unwrap_or(i32::MAX)
}

fn row_is_visible(row: &Row, now_secs: i32) -> bool {
    row.is_visible_at(now_secs)
}

struct RowDecodeContext<'a> {
    pk_values: &'a [Vec<u8>],
    column_names: &'a [String],
    column_types: &'a [CqlType],
    pk_columns: &'a [usize],
    ck_columns: &'a [usize],
    storage_to_table: &'a [usize],
    now_secs: i32,
    partition_key: &'a [u8],
    /// The partition's static row. Its cells (static ordinals) are part of
    /// every clustered row a reader sees (Cassandra semantics); a flush moves
    /// static cells here from the clustered rows they were written with.
    static_row: Option<&'a Row>,
}

impl RowDecodeContext<'_> {
    fn column_name(&self, idx: usize) -> &str {
        self.column_names
            .get(idx)
            .map(String::as_str)
            .unwrap_or("?")
    }

    fn corrupt(&self, idx: usize, reason: impl std::fmt::Display) -> RowDecodeError {
        RowDecodeError::new(
            self.column_name(idx),
            self.partition_key,
            reason.to_string(),
        )
    }
}

/// Decode a primary-key or clustering value into `output_row[col_idx]`.
/// A stored key component that does not decode is corruption, not NULL.
fn decode_key_component(
    context: &RowDecodeContext<'_>,
    col_idx: usize,
    bytes: Option<&[u8]>,
    output_row: &mut [Option<CqlValue>],
) -> Result<(), RowDecodeError> {
    let (Some(ty), Some(bytes)) = (context.column_types.get(col_idx), bytes) else {
        return Ok(());
    };
    let val = decode_value(ty, bytes).map_err(|e| {
        context
            .corrupt(col_idx, &e)
            .with_jsonb_fault(e.jsonb_fault().cloned())
    })?;
    output_row[col_idx] = Some(val);
    Ok(())
}

/// An owned partition decoder that produces one live row per pull.
/// Source rows and static cells stay owned until consumed or dropped; decoded
/// rows are never accumulated in a second partition-sized buffer.
pub struct OwnedPartitionRows<'a> {
    rows: std::vec::IntoIter<Arc<Row>>,
    partition_key: Vec<u8>,
    pk_values: Vec<Vec<u8>>,
    static_row: Option<Row>,
    column_names: &'a [String],
    column_types: &'a [CqlType],
    pk_columns: &'a [usize],
    ck_columns: &'a [usize],
    storage_to_table: &'a [usize],
    now_secs: i32,
    failed: bool,
}

/// Decode owned rows lazily while retaining immutable scalar backing.
pub fn into_partition_rows_with_storage_mapping<'a>(
    partition: Partition,
    column_names: &'a [String],
    column_types: &'a [CqlType],
    pk_columns: &'a [usize],
    ck_columns: &'a [usize],
    storage_to_table: &'a [usize],
) -> OwnedPartitionRows<'a> {
    let pk_values = decode_pk(&partition.key, pk_columns.len());
    OwnedPartitionRows {
        rows: partition.rows.into_iter(),
        partition_key: partition.key.key.into_bytes(),
        pk_values,
        static_row: partition.static_row,
        column_names,
        column_types,
        pk_columns,
        ck_columns,
        storage_to_table,
        now_secs: read_now_secs(),
        failed: false,
    }
}

impl Iterator for OwnedPartitionRows<'_> {
    type Item = Result<(Vec<u8>, Vec<Option<CqlValue>>), RowDecodeError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        for row in self.rows.by_ref() {
            if !row_is_visible(&row, self.now_secs) {
                continue;
            }
            let context = RowDecodeContext {
                pk_values: &self.pk_values,
                column_names: self.column_names,
                column_types: self.column_types,
                pk_columns: self.pk_columns,
                ck_columns: self.ck_columns,
                storage_to_table: self.storage_to_table,
                now_secs: self.now_secs,
                partition_key: &self.partition_key,
                static_row: self.static_row.as_ref(),
            };
            let decoded = match Arc::try_unwrap(row) {
                Ok(row) => decode_output_row_owned(row, &context),
                Err(shared) => decode_output_row_borrowed(&shared, &context),
            };
            self.failed = decoded.is_err();
            return Some(decoded);
        }
        None
    }
}

impl std::iter::FusedIterator for OwnedPartitionRows<'_> {}

fn decode_output_keys(
    row: &Row,
    context: &RowDecodeContext<'_>,
) -> Result<Vec<Option<CqlValue>>, RowDecodeError> {
    let mut output_row: Vec<Option<CqlValue>> = vec![None; context.column_names.len()];

    // Fill PK columns.
    for (i, &col_idx) in context.pk_columns.iter().enumerate() {
        decode_key_component(
            context,
            col_idx,
            context.pk_values.get(i).map(Vec::as_slice),
            &mut output_row,
        )?;
    }

    // Fill CK columns.
    let mut ck_values = clustering_components(&row.clustering, context.ck_columns.len());
    for &col_idx in context.ck_columns {
        decode_key_component(context, col_idx, ck_values.next(), &mut output_row)?;
    }

    Ok(output_row)
}

/// Consume simple rows without grouping scalar cells or copying unique payloads.
/// Decode a stored row still shared with the memtable or another reader by
/// reference: it is never copied into an owned `Row` first. A row this decoder
/// holds alone goes through [`decode_output_row_owned`] instead and gives up
/// its cells and clustering by move.
fn decode_output_row_borrowed(
    shared: &Row,
    context: &RowDecodeContext<'_>,
) -> Result<(Vec<u8>, Vec<Option<CqlValue>>), RowDecodeError> {
    let output = decode_output_row(shared, context)?;
    Ok((shared.clustering.as_slice().to_vec(), output))
}

fn decode_output_row_owned(
    row: Row,
    context: &RowDecodeContext<'_>,
) -> Result<(Vec<u8>, Vec<Option<CqlValue>>), RowDecodeError> {
    let simple = context.static_row.is_none_or(|row| row.cells.is_empty())
        && row.cells.iter().all(|(_, cell)| cell.path.is_none())
        && row.cells.windows(2).all(|pair| pair[0].0 < pair[1].0);
    if !simple {
        let output = decode_output_row(&row, context)?;
        return Ok((row.clustering, output));
    }
    let mut output = decode_output_keys(&row, context)?;
    for (index, cell) in row.cells {
        let Some(&table_index) = context.storage_to_table.get(index as usize) else {
            continue;
        };
        let Some(ty) = context.column_types.get(table_index) else {
            continue;
        };
        output[table_index] = crate::collection::assemble_owned_simple_cell(ty, cell, context.now_secs)
            .map_err(|error| {
                tracing::error!(column = context.column_name(table_index), error = %error, "corrupt cell: failing the read");
                context.corrupt(table_index, &error).with_jsonb_fault(error.jsonb.clone())
            })?;
    }
    Ok((row.clustering, output))
}

fn decode_output_row(
    row: &Row,
    context: &RowDecodeContext<'_>,
) -> Result<Vec<Option<CqlValue>>, RowDecodeError> {
    let mut output_row = decode_output_keys(row, context)?;

    // Fill regular/static columns from cells. Cell indices are in storage
    // column space (0-based within static+regular columns); translate to
    // full-table column index via the mapping built above.
    //
    // Group cells by table column: a simple (scalar) column has one cell
    // (path = None); a complex (collection) column has many cells sharing one
    // storage index, distinguished by a per-element path (set element / map key
    // / list TimeUUID). Complex columns are reconciled per path (CRDT LWW so a
    // removed element cannot resurrect) and assembled back into the whole
    // collection value — not decoded cell-by-cell as if each were the column.
    let mut cells_by_col: std::collections::BTreeMap<usize, Vec<&CellValue>> =
        std::collections::BTreeMap::new();
    let overlaid;
    let cells: &mut dyn Iterator<Item = (&u16, &CellValue)> = match context.static_row {
        Some(static_row) if !static_row.cells.is_empty() => {
            overlaid = overlay_static_cells(static_row, row);
            &mut overlaid.iter().map(|((idx, _), cell)| (idx, *cell))
        }
        _ => &mut row.cells.iter().map(|(idx, cell)| (idx, cell)),
    };
    for (col_index, cell) in cells {
        let storage_idx = *col_index as usize;
        let table_idx = match context.storage_to_table.get(storage_idx) {
            Some(&idx) => idx,
            None => continue,
        };
        if table_idx < context.column_types.len() {
            cells_by_col.entry(table_idx).or_default().push(cell);
        }
    }

    for (table_idx, cells) in cells_by_col {
        // A cell that cannot be assembled fails the read (RB-Tcf7ca2cc); it is
        // never presented to the client as NULL.
        output_row[table_idx] = crate::collection::assemble_column_cells(
            &context.column_types[table_idx],
            &cells,
            context.now_secs,
        )
        .map_err(|e| {
            tracing::error!(
                column = context.column_name(table_idx),
                error = %e,
                "corrupt cell: failing the read",
            );
            context
                .corrupt(table_idx, &e)
                .with_jsonb_fault(e.jsonb.clone())
        })?;
    }

    Ok(output_row)
}

/// `row`'s cells overlaid on the partition's static cells, keyed by
/// `(ordinal, path)`: where both hold the same cell, the storage engine's
/// last-write-wins picks it. Borrows every cell; nothing is copied.
pub fn overlay_static_cells<'a>(
    static_row: &'a Row,
    row: &'a Row,
) -> std::collections::BTreeMap<(u16, Option<&'a [u8]>), &'a CellValue> {
    let mut cells: std::collections::BTreeMap<(u16, Option<&'a [u8]>), &'a CellValue> =
        std::collections::BTreeMap::new();
    for (idx, cell) in static_row.cells.iter().chain(row.cells.iter()) {
        let key = (*idx, cell.path.as_deref());
        let winner = match cells.get(&key) {
            Some(existing) => ferrosa_common::reconcile_ref(existing, cell),
            None => cell,
        };
        cells.insert(key, winner);
    }
    cells
}

/// Decompose a storage `Partition` into raw per-column byte slices, invoking
/// `emit` once per surviving row. Same tombstone/TTL skipping as
/// [`partition_to_rows_with_clustering`], but yields borrowed bytes rather than
/// decoded `CqlValue`s (zero-copy re-ingest / salvage path).
pub fn write_partition_raw_rows_with_storage_mapping<F>(
    partition: &ferrosa_sstable::types::Partition,
    column_count: usize,
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
    mut emit: F,
) where
    F: FnMut(&[Option<&[u8]>]),
{
    let now_secs = i32::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0),
    )
    .unwrap_or(i32::MAX);

    for row in &partition.rows {
        let pkl = &row.primary_key_liveness;
        let liveness_expired = pkl.has_ttl() && ldt_is_expired(pkl.local_deletion_time, now_secs);
        if liveness_expired {
            let any_live_cell = row.cells.iter().any(|(_, c)| cell_is_live(c, now_secs));
            if !any_live_cell {
                continue;
            }
        }

        if !row.deletion.is_live() {
            let del_ts = row.deletion.marked_for_delete_at;
            let liveness_supersedes = row.primary_key_liveness.timestamp > del_ts;
            let any_cell_supersedes = row.cells.iter().any(|(_, cell)| cell.timestamp > del_ts);
            if !liveness_supersedes && !any_cell_supersedes {
                continue;
            }
        }

        let mut ck_values = clustering_components(&row.clustering, ck_columns.len());
        let mut output_row: Vec<Option<&[u8]>> = vec![None; column_count];

        // Borrowed from the key; a column past the key's components stays None.
        let pk_values = pk_components(&partition.key, pk_columns.len());
        for (&col_idx, value) in pk_columns.iter().zip(pk_values) {
            if col_idx < column_count {
                output_row[col_idx] = Some(value);
            }
        }

        for &col_idx in ck_columns {
            let part = ck_values.next();
            if col_idx < column_count {
                output_row[col_idx] = part;
            }
        }

        for (col_index, cell) in &row.cells {
            let storage_idx = *col_index as usize;
            let table_idx = match storage_to_table.get(storage_idx) {
                Some(&idx) => idx,
                None => continue,
            };
            if table_idx >= column_count {
                continue;
            }
            if !cell_is_live(cell, now_secs) {
                output_row[table_idx] = None;
            } else {
                output_row[table_idx] = cell.value.as_deref();
            }
        }

        emit(&output_row);
    }
}

/// True when a projected column's stored bytes may be emitted to the client
/// **verbatim** — i.e. the column is a plain scalar (or key) whose single stored
/// cell already is its CQL wire encoding.
///
/// A collection, tuple, UDT or vector column is **not** raw-emittable: its value
/// is assembled from many per-element cells (CRDT last-write-wins per path), so
/// emitting one stored cell as if it were the column would be wrong. Such a
/// column is a projection barrier — the caller must fall back to the decoding
/// path for the whole query rather than mix raw and assembled columns.
pub fn projected_column_raw_encodable(ty: &CqlType) -> bool {
    !matches!(
        ty,
        CqlType::List(_)
            | CqlType::Map(_, _)
            | CqlType::Set(_)
            | CqlType::Tuple(_)
            | CqlType::Udt { .. }
            | CqlType::Vector(_, _)
    )
}

/// Map each projected result column to its index in `column_names` (the full
/// table column order), or `None` for a function call (`writetime(c)`, `ttl(c)`,
/// `count(*)`, …) that no stored column supplies.
///
/// Mirrors the index mapping `select_columns` builds, so a caller may use it to
/// emit the projected columns directly instead of materializing every column and
/// copying the projection back out.
pub fn column_projection(column_names: &[String], selected: &[String]) -> Vec<Option<usize>> {
    selected
        .iter()
        .map(|name| column_names.iter().position(|n| n == name))
        .collect()
}

/// Decompose a storage `Partition` into the requested columns' raw byte slices,
/// invoking `emit` once per surviving row.
///
/// Same tombstone/TTL (and static-row) skipping as
/// [`write_partition_raw_rows_with_storage_mapping`], but each emitted row holds
/// only the columns listed in `projected` (indices into the full table column
/// order), in that order. Every index in `projected` must be a raw-encodable
/// column (see [`projected_column_raw_encodable`]); the caller is responsible for
/// rejecting a projection that contains a function call or an assembled
/// (collection/UDT) column before calling.
///
/// This is the projection-aware form of the raw path: a query that selects a
/// strict subset of a wide table emits only those columns' stored wire bytes,
/// rather than decoding every column into `CqlValue` and copying the projection
/// back out.
pub fn write_partition_raw_rows_projected<F>(
    partition: &ferrosa_sstable::types::Partition,
    column_count: usize,
    pk_columns: &[usize],
    ck_columns: &[usize],
    storage_to_table: &[usize],
    projected: &[usize],
    mut emit: F,
) where
    F: FnMut(&[Option<&[u8]>]),
{
    let now_secs = read_now_secs();
    // Each emitted row is a projection of the row's stored cells. `full` is a
    // scratch view of the current row's columns (borrowed slices only — the cell
    // bytes are never copied); `out` is the projected view handed to `emit`. Both
    // are rebuilt per row so they can borrow that row's clustering-key bytes.
    for row in &partition.rows {
        if !row_is_visible(row, now_secs) {
            continue;
        }

        let mut ck_values = clustering_components(&row.clustering, ck_columns.len());
        let mut full: Vec<Option<&[u8]>> = vec![None; column_count];

        // Borrowed from the key; a column past the key's components stays None.
        let pk_values = pk_components(&partition.key, pk_columns.len());
        for (&col_idx, value) in pk_columns.iter().zip(pk_values) {
            if col_idx < column_count {
                full[col_idx] = Some(value);
            }
        }

        for &col_idx in ck_columns {
            let part = ck_values.next();
            if col_idx < column_count {
                full[col_idx] = part;
            }
        }

        for (col_index, cell) in &row.cells {
            let storage_idx = *col_index as usize;
            let table_idx = match storage_to_table.get(storage_idx) {
                Some(&idx) => idx,
                None => continue,
            };
            if table_idx >= column_count {
                continue;
            }
            full[table_idx] = if cell_is_live(cell, now_secs) {
                cell.value.as_deref()
            } else {
                None
            };
        }

        let out: Vec<Option<&[u8]>> = projected.iter().map(|&table_idx| full[table_idx]).collect();
        emit(&out);
    }
}

/// Decode partition-key bytes into component byte slices.
///
/// Single PK: the whole key is the single component.
/// Composite: `[2-byte len][value bytes][0x00]` per component.
pub fn decode_pk(dk: &DecoratedKey, num_components: usize) -> Vec<Vec<u8>> {
    pk_components(dk, num_components)
        .map(<[u8]>::to_vec)
        .collect()
}

/// The partition key's components as slices borrowed from the key: the same
/// split as [`decode_pk`], without copying a component. A read path that only
/// emits the key's bytes borrows them; copying them was one key allocation
/// per partition read (t_7a1e2cc3).
pub fn pk_components(dk: &DecoratedKey, num_components: usize) -> PkComponents<'_> {
    PkComponents {
        bytes: dk.key.as_bytes(),
        pos: 0,
        remaining: num_components.max(1),
        single: num_components <= 1,
        separator: true,
    }
}

/// Borrow clustering components directly. Unlike partition keys these have
/// no trailing separators, and an empty input means no clustering columns.
pub fn clustering_components(bytes: &[u8], count: usize) -> KeyComponents<'_> {
    KeyComponents {
        bytes,
        pos: 0,
        remaining: if bytes.is_empty() { 0 } else { count },
        single: count == 1,
        separator: false,
    }
}

/// Backwards-compatible partition iterator name.
pub type PkComponents<'a> = KeyComponents<'a>;

/// Iterator over the original key bytes.
pub struct KeyComponents<'a> {
    bytes: &'a [u8],
    pos: usize,
    remaining: usize,
    single: bool,
    separator: bool,
}

impl<'a> Iterator for KeyComponents<'a> {
    type Item = &'a [u8];

    fn next(&mut self) -> Option<&'a [u8]> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        if self.single {
            // Single PK: the whole key is the one component.
            return Some(self.bytes);
        }
        // Composite: [2-byte len][value bytes][0x00] per component.
        let bytes = self.bytes;
        let pos = self.pos;
        if pos + 2 > bytes.len() {
            self.remaining = 0;
            return None;
        }
        let start = pos + 2;
        let end = start + u16::from_be_bytes([bytes[pos], bytes[pos + 1]]) as usize;
        if end > bytes.len() {
            self.remaining = 0;
            return None;
        }
        // Skip the 0x00 separator.
        self.pos = if self.separator && end < bytes.len() && bytes[end] == 0x00 {
            end + 1
        } else {
            end
        };
        Some(&bytes[start..end])
    }
}

/// Decode clustering key bytes into component byte slices.
///
/// Single CK: the whole byte slice is the single component.
/// Multiple: `[2-byte len][value bytes]` per component.
///
/// Public so offline tooling (e.g. ferrosa-ctl salvage re-ingest) can split a
/// stored clustering key back into the per-column values for a prepared INSERT.
pub fn decode_clustering(bytes: &[u8], num_components: usize) -> Vec<Vec<u8>> {
    clustering_components(bytes, num_components)
        .map(<[u8]>::to_vec)
        .collect()
}

// ---------------------------------------------------------------------------
// Write-direction row assembly — the single canonical encoder shared by the
// CQL front-end (ferrosa-cql re-exports these) and the Postgres front-end.
// ---------------------------------------------------------------------------

/// Build a partition's [`DecoratedKey`] from its partition-key column values: a
/// single component encoded bare, a composite as `[2-byte len][bytes][0x00]`
/// per component (the engine's key format). `pk_types` is accepted for
/// signature stability; encoding is value-driven.
pub fn build_decorated_key(
    pk_values: &[CqlValue],
    _pk_types: &[CqlType],
) -> Result<DecoratedKey, RowBridgeError> {
    if pk_values.is_empty() {
        return Err(RowBridgeError::invalid(
            "partition key must have at least one column".to_string(),
        ));
    }
    if let [single] = pk_values {
        if let Some((buf, len)) = fixed_width_encoding(single) {
            // One allocation, the key's own, instead of a Vec plus the key.
            return Ok(DecoratedKey::new(PartitionKey::from(&buf[..len])));
        }
    }
    let bytes = if pk_values.len() == 1 {
        encode_value(&pk_values[0])
    } else {
        let mut buf = Vec::new();
        for val in pk_values {
            let encoded = encode_value(val);
            let len = u16::try_from(encoded.len())
                .map_err(|_| RowBridgeError::invalid("partition key component too large"))?;
            buf.extend_from_slice(&len.to_be_bytes());
            buf.extend_from_slice(&encoded);
            buf.push(0x00);
        }
        buf
    };
    Ok(DecoratedKey::new(PartitionKey::new(bytes)))
}

/// The CQL encoding of a fixed-width scalar, on the stack: byte-identical to
/// [`encode_value`] for these types. `None` for every variable-width type.
fn fixed_width_encoding(value: &CqlValue) -> Option<([u8; 16], usize)> {
    let mut buf = [0u8; 16];
    let mut put = |bytes: &[u8]| {
        buf[..bytes.len()].copy_from_slice(bytes);
        bytes.len()
    };
    let len = match value {
        CqlValue::Bigint(n) | CqlValue::Counter(n) | CqlValue::Timestamp(n) => {
            put(&n.to_be_bytes())
        }
        CqlValue::Int(n) => put(&n.to_be_bytes()),
        CqlValue::Uuid(u) | CqlValue::Timeuuid(u) => put(u.as_bytes()),
        CqlValue::Double(bits) => put(&bits.to_be_bytes()),
        CqlValue::Float(bits) => put(&bits.to_be_bytes()),
        CqlValue::Date(d) => put(&d.to_be_bytes()),
        CqlValue::Time(t) => put(&t.to_be_bytes()),
        CqlValue::Smallint(n) => put(&n.to_be_bytes()),
        CqlValue::Tinyint(n) => put(&n.to_be_bytes()),
        CqlValue::Boolean(b) => put(&[u8::from(*b)]),
        _ => return None,
    };
    Some((buf, len))
}

/// [`build_decorated_key`] for values the caller owns: a single blob component
/// already is the key's bytes, so its buffer moves into the key instead of
/// being copied. A prepared request's partition key is decoded once and never
/// copied after that (t_7a1e2cc3). Every other shape encodes exactly as
/// [`build_decorated_key`] does.
pub fn build_decorated_key_owned(
    mut pk_values: Vec<CqlValue>,
    pk_types: &[CqlType],
) -> Result<DecoratedKey, RowBridgeError> {
    if pk_values.len() == 1 {
        if let Some(CqlValue::Blob(bytes)) = pk_values.pop_if(|v| matches!(v, CqlValue::Blob(_))) {
            return Ok(DecoratedKey::new(PartitionKey::new(bytes.into_vec())));
        }
    }
    build_decorated_key(&pk_values, pk_types)
}

/// Encode clustering-column values into the engine's clustering-key bytes: a
/// single value bare, multiple length-prefixed and concatenated.
pub fn encode_clustering(values: &[CqlValue]) -> Vec<u8> {
    if values.is_empty() {
        return vec![];
    }
    if values.len() == 1 {
        return encode_value(&values[0]);
    }
    let mut buf = Vec::new();
    for val in values {
        let encoded = encode_value(val);
        let len = (encoded.len() as u16).to_be_bytes();
        buf.extend_from_slice(&len);
        buf.extend_from_slice(&encoded);
    }
    buf
}

/// What a write or a tombstone applies to: one row, or the whole partition.
///
/// Storage keeps both in one field, the clustering bytes: none means the
/// partition (its static row, or every row for a tombstone). A lone clustering
/// value of `''` encodes to none too, so a DELETE of that row deleted the
/// partition (t_2f8f982c). Building a row takes this type, so a caller says
/// which one it means and a row key that would read as the partition is an
/// error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowKey(Vec<u8>);

impl RowKey {
    /// The partition itself, not a row in it.
    pub fn partition() -> Self {
        Self(Vec::new())
    }

    /// The row at `values`, one for each of the table's clustering columns
    /// `names`. A table without clustering columns has one row per partition.
    ///
    /// # Errors
    /// Names the clustering column that has no value, is null, is longer than
    /// 65535 bytes in a compound key, or is empty when it is the only one.
    pub fn row<'n>(
        names: impl ExactSizeIterator<Item = &'n str>,
        values: &[CqlValue],
    ) -> Result<Self, RowBridgeError> {
        let refuse = |name: &str, why: &str| {
            Err(RowBridgeError::invalid(format!(
                "clustering column '{name}' {why}"
            )))
        };
        let columns = names.len();
        if values.len() > columns {
            return Err(RowBridgeError::invalid(format!(
                "{} clustering values for {columns} clustering columns",
                values.len(),
            )));
        }
        let mut clustering = Vec::new();
        for (position, name) in names.enumerate() {
            let Some(value) = values.get(position) else {
                return refuse(name, "has no value");
            };
            if matches!(value, CqlValue::Null) {
                return refuse(name, "cannot be null");
            }
            let encoded = encode_value(value);
            if columns == 1 {
                if encoded.is_empty() {
                    return refuse(
                        name,
                        "is empty, which is not supported when it is the only clustering column",
                    );
                }
                return Ok(Self(encoded));
            }
            let Ok(len) = u16::try_from(encoded.len()) else {
                return refuse(name, "is longer than 65535 bytes");
            };
            clustering.extend_from_slice(&len.to_be_bytes());
            clustering.extend_from_slice(&encoded);
        }
        Ok(Self(clustering))
    }

    /// [`Self::row`] for values already encoded, one per clustering column
    /// `names`, as the graph front-end produces them.
    ///
    /// # Errors
    /// As [`Self::row`], except that encoded bytes cannot be null.
    pub fn from_encoded<'n>(
        names: impl ExactSizeIterator<Item = &'n str>,
        mut components: Vec<Vec<u8>>,
    ) -> Result<Self, RowBridgeError> {
        let refuse = |name: &str, why: &str| {
            Err(RowBridgeError::invalid(format!(
                "clustering column '{name}' {why}"
            )))
        };
        let columns = names.len();
        if components.len() > columns {
            return Err(RowBridgeError::invalid(format!(
                "{} clustering values for {columns} clustering columns",
                components.len(),
            )));
        }
        if columns == 1 {
            let only = names.into_iter().next().unwrap_or_default();
            return match components.pop() {
                None => refuse(only, "has no value"),
                Some(encoded) if encoded.is_empty() => refuse(
                    only,
                    "is empty, which is not supported when it is the only clustering column",
                ),
                Some(encoded) => Ok(Self(encoded)),
            };
        }
        let mut clustering = Vec::new();
        for (position, name) in names.enumerate() {
            let Some(encoded) = components.get(position) else {
                return refuse(name, "has no value");
            };
            let Ok(len) = u16::try_from(encoded.len()) else {
                return refuse(name, "is longer than 65535 bytes");
            };
            clustering.extend_from_slice(&len.to_be_bytes());
            clustering.extend_from_slice(encoded);
        }
        Ok(Self(clustering))
    }

    /// The clustering bytes storage keeps.
    pub fn into_clustering(self) -> Vec<u8> {
        self.0
    }
}

/// The stored local deletion time for a TTL write: the write's wall-clock second
/// plus one, plus the TTL.
///
/// The field is whole seconds and readers expire at `now_secs >=
/// local_deletion_time`, so flooring it lets a `USING TTL 1` write at `X.999` be
/// deleted at `X + 1`, a millisecond of life. That is how the go driver smoke
/// test lost its row between the INSERT and the SELECT. Counting from the next
/// whole second serves `(ttl, ttl + 1]` seconds: never shorter than the caller
/// asked for. `TTL(col)` is computed from the write timestamp and the stored TTL,
/// so it still reports at most the requested TTL.
///
/// Only `duration_since`, `unwrap` and `as_secs` are used, so the Aeneas
/// extraction gains no new opaque standard-library declarations (the Lean gap
/// ratchet counts each one).
///
/// # Panics
///
/// When the system clock reads earlier than the Unix epoch.
pub fn ttl_local_deletion_time(ttl_secs: i32) -> i32 {
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .saturating_add(1);
    i32::try_from(now_secs.saturating_add(ttl_secs as u64)).unwrap_or(i32::MAX)
}

fn encode_cell_reusing(
    val: &CqlValue,
    previous: Option<&ferrosa_common::cell_bytes::CellBytes>,
) -> ferrosa_common::cell_bytes::CellBytes {
    if let CqlValue::Blob(bytes) = val {
        return bytes.clone();
    }
    if let Some((buf, len)) = fixed_width_encoding(val) {
        if let Some(hit) = previous.filter(|old| old.as_slice() == &buf[..len]) {
            return hit.clone();
        }
        let mut bytes = ferrosa_common::cell_bytes::CellBytesMut::default();
        bytes.resize(len, 0);
        bytes.as_mut().copy_from_slice(&buf[..len]);
        return bytes.freeze();
    }
    if let CqlValue::Ascii(text) | CqlValue::Text(text) = val {
        if let Some(hit) = previous.filter(|old| old.as_slice() == text.as_bytes()) {
            return hit.clone();
        }
        return text.to_cell();
    }
    encode_value(val).into()
}

/// Build a storage [`Row`] from non-key column values and its key.
///
/// - `column_values`: `(storage_column_index, value)` for non-key columns.
/// - `key`: the row, or the partition for a row of static cells.
/// - `timestamp`: write timestamp (microseconds); `ttl`: optional seconds.
///
/// An explicit `Null` emits a cell tombstone (Cassandra delete semantics), not a
/// live empty cell. Cells are sorted by column index — the SSTable reader reads
/// them in index order, so out-of-order cells corrupt reads.
pub fn build_row(
    column_values: &[(u16, CqlValue)],
    key: RowKey,
    timestamp: i64,
    ttl: Option<i32>,
) -> Row {
    build_row_reusing(column_values, key, timestamp, ttl, None)
}

/// Borrow the prior row in a batch to share identical immutable payloads.
/// Compare the actual encoded bytes at the same column only. Always rebuild
/// liveness and tombstones, even when the bytes are shared.
pub fn build_row_reusing(
    column_values: &[(u16, CqlValue)],
    key: RowKey,
    timestamp: i64,
    ttl: Option<i32>,
    prior: Option<&Row>,
) -> Row {
    let clustering = key.into_clustering();
    let mut cells: Vec<(u16, CellValue)> = column_values
        .iter()
        .enumerate()
        .map(|(pos, (idx, val))| {
            if matches!(val, CqlValue::Null) {
                let now_secs = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                let local_deletion_time = i32::try_from(now_secs).unwrap_or(i32::MAX);
                return (*idx, CellValue::tombstone(timestamp, local_deletion_time));
            }
            let previous = prior
                .and_then(|r| {
                    // The caller's column order may differ from storage order.
                    // Most rows are dense, so try the ordinal before searching.
                    r.cells
                        .get(pos)
                        .filter(|(column, _)| column == idx)
                        .or_else(|| {
                            r.cells
                                .get(usize::from(*idx))
                                .filter(|(column, _)| column == idx)
                        })
                        .or_else(|| {
                            r.cells
                                .binary_search_by_key(idx, |(column, _)| *column)
                                .ok()
                                .map(|i| &r.cells[i])
                        })
                })
                .and_then(|(_, cell)| cell.value.as_ref());
            let encoded = encode_cell_reusing(val, previous);
            let cell = match ttl {
                Some(ttl_secs) => CellValue::expiring_bytes(
                    encoded,
                    timestamp,
                    ttl_secs,
                    ttl_local_deletion_time(ttl_secs),
                ),
                None => CellValue::live_bytes(encoded, timestamp),
            };
            (*idx, cell)
        })
        .collect();
    cells.sort_by_key(|(idx, _)| *idx);

    let primary_key_liveness = match ttl {
        Some(ttl_secs) => {
            LivenessInfo::with_ttl(timestamp, ttl_secs, ttl_local_deletion_time(ttl_secs))
        }
        None => LivenessInfo::with_timestamp(timestamp),
    };

    Row {
        clustering,
        cells,
        deletion: DeletionTime::LIVE,
        primary_key_liveness,
    }
}

/// Build a storage [`Row`] representing a deletion. Empty `delete_columns` is a
/// row-level deletion (a partition/row tombstone); a non-empty list tombstones
/// each named column. `key` is what is deleted; `timestamp` is micros.
pub fn build_delete_row(delete_columns: &[u16], key: RowKey, timestamp: i64) -> Row {
    let clustering = key.into_clustering();

    // System clock: the one allowed unwrap.
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as u32;

    if delete_columns.is_empty() {
        Row {
            clustering,
            cells: vec![],
            deletion: DeletionTime::new(timestamp, now_secs),
            primary_key_liveness: LivenessInfo::NONE,
        }
    } else {
        // Column-level deletion: tombstone each specified column. Cells MUST be
        // sorted by column index — same requirement as build_row.
        let mut cells: Vec<(u16, CellValue)> = delete_columns
            .iter()
            .map(|&idx| {
                let ldt = i32::try_from(now_secs).unwrap_or(i32::MAX);
                (idx, CellValue::tombstone(timestamp, ldt))
            })
            .collect();
        cells.sort_by_key(|(idx, _)| *idx);

        Row {
            clustering,
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::encode_value;
    use crate::collection::{build_collection_cells, CollectionOp};

    #[test]
    fn distinct_text_reuses_owned_bytes_and_survives_scratch_reuse() {
        let text = ferrosa_common::SharedText::from("unique text field");
        let value = CqlValue::Text(text.clone());
        let cell = encode_cell_reusing(&value, None);
        assert_eq!(cell.as_ptr(), text.as_bytes().as_ptr());
        let decoded = ferrosa_common::SharedText::from_cell(cell.clone()).unwrap();
        assert_eq!(decoded.as_bytes().as_ptr(), text.as_bytes().as_ptr());
        let mut scratch = cell.into_scratch();
        scratch.resize(10, 0);
        scratch.as_mut().fill(1);
        assert_eq!(decoded.as_str(), "unique text field");
    }

    /// The stack encoding a single-column key uses must be byte-identical to
    /// `encode_value`, or the same key would land on a different token.
    #[test]
    fn fixed_width_key_encoding_matches_encode_value() {
        let u = uuid::Uuid::from_u128(0x0123_4567_89ab_cdef_0011_2233_4455_6677);
        let values = [
            CqlValue::Bigint(-2),
            CqlValue::Counter(7),
            CqlValue::Timestamp(1_700_000_000_000),
            CqlValue::Int(-42),
            CqlValue::Uuid(u),
            CqlValue::Timeuuid(u),
            CqlValue::Double(1.5f64.to_bits()),
            CqlValue::Float(2.5f32.to_bits()),
            CqlValue::Date(0x8000_0001),
            CqlValue::Time(86_399_999_999_999),
            CqlValue::Smallint(-3),
            CqlValue::Tinyint(4),
            CqlValue::Boolean(true),
            CqlValue::Boolean(false),
        ];
        for value in &values {
            let (buf, len) = fixed_width_encoding(value).expect("fixed width");
            assert_eq!(&buf[..len], encode_value(value).as_slice(), "{value:?}");
            let key = build_decorated_key(std::slice::from_ref(value), &[]).unwrap();
            assert_eq!(key.key.as_bytes(), encode_value(value).as_slice());
        }
        assert!(fixed_width_encoding(&CqlValue::Blob(vec![1].into())).is_none());
    }

    #[test]
    fn owned_blob_key_moves_its_buffer() {
        let data = vec![9u8; 64];
        let address = data.as_ptr();
        let key = build_decorated_key_owned(vec![CqlValue::Blob(data.into())], &[]).unwrap();
        assert_eq!(
            key.key.as_bytes().as_ptr(),
            address,
            "the blob moved into the key"
        );
        assert_eq!(key.key.as_bytes(), &[9u8; 64]);
    }

    #[test]
    fn clustering_borrows_without_consuming_a_length_byte_as_a_separator() {
        let bytes = [0, 1, 42, 0, 2, 0, 7, 0, 5, 9];
        let mut parts = clustering_components(&bytes, 3);
        let first = parts.next().unwrap();
        assert_eq!(first.as_ptr(), bytes[2..].as_ptr());
        assert_eq!(parts.next(), Some(&bytes[5..7]));
        assert!(parts.next().is_none());
        assert_eq!(decode_clustering(&bytes, 3), vec![vec![42], vec![0, 7]]);
        assert_eq!(
            clustering_components(&bytes, 1).next(),
            Some(bytes.as_slice())
        );
        assert!(clustering_components(&[], 1).next().is_none());
        assert!(clustering_components(&bytes, 0).next().is_none());
    }

    #[test]
    fn pk_components_match_decode_pk() {
        let single = DecoratedKey::new(PartitionKey::new(vec![1, 2, 3]));
        let mut composite_bytes = Vec::new();
        for part in [&b"ab"[..], &b""[..], &b"xyz"[..]] {
            composite_bytes.extend_from_slice(&(part.len() as u16).to_be_bytes());
            composite_bytes.extend_from_slice(part);
            composite_bytes.push(0);
        }
        let composite = DecoratedKey::new(PartitionKey::new(composite_bytes.clone()));
        let truncated = DecoratedKey::new(PartitionKey::new(composite_bytes[..6].to_vec()));
        let all: Vec<&[u8]> = vec![b"ab", b"", b"xyz"];
        let cases: [(&DecoratedKey, usize, Vec<&[u8]>); 6] = [
            (&single, 0, vec![&[1, 2, 3]]),
            (&single, 1, vec![&[1, 2, 3]]),
            (&composite, 3, all.clone()),
            (&composite, 2, all[..2].to_vec()),
            (&composite, 5, all.clone()),
            (&truncated, 3, vec![b"ab"]),
        ];
        for (dk, n, expected) in cases {
            let borrowed: Vec<&[u8]> = pk_components(dk, n).collect();
            assert_eq!(borrowed, expected, "n={n}");
            let copied: Vec<Vec<u8>> = expected.iter().map(|c| c.to_vec()).collect();
            assert_eq!(decode_pk(dk, n), copied, "n={n}");
        }
    }

    /// The write second must never be the deletion second: a `USING TTL 1` write
    /// that lands at `X.999` still has to be readable at `X+1.001`.
    #[test]
    fn ttl_is_never_served_shorter_than_requested() {
        let ldt = ttl_local_deletion_time(1);
        let one_second_on = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 1) as i32;
        assert!(!ldt_is_expired(ldt, one_second_on));
    }

    fn single_row_partition(cells: Vec<(u16, CellValue)>) -> Partition {
        let dk = DecoratedKey::new(PartitionKey::new(encode_value(&CqlValue::Int(1))));
        let row = Row {
            clustering: vec![],
            cells,
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };
        Partition {
            key: dk,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(row)],
        }
    }

    /// A projected scan's unwanted cells carry an elided (empty) value. With
    /// the full mapping an elided int fails the read; the projected mapping
    /// skips it and still decodes the wanted column.
    #[test]
    fn the_projected_mapping_skips_value_elided_cells() {
        let mut elided = CellValue::live(encode_value(&CqlValue::Int(7)), 1000);
        elided.elide_value();
        let wanted = CellValue::live(encode_value(&CqlValue::Int(9)), 1000);
        let partition = single_row_partition(vec![(0, wanted), (1, elided)]);
        let names: Vec<String> = ["k", "a", "b"].map(String::from).to_vec();
        let types = [CqlType::Int, CqlType::Int, CqlType::Int];
        let full = [1, 2];
        assert!(
            partition_to_rows_with_storage_mapping(&partition, &names, &types, &[0], &[], &full)
                .is_err(),
            "an elided int is not data"
        );
        let projected = projected_storage_to_table(&full, &[0]);
        assert_eq!(projected, vec![1, usize::MAX]);
        let rows = partition_to_rows_with_storage_mapping(
            &partition,
            &names,
            &types,
            &[0],
            &[],
            &projected,
        )
        .expect("projected decode");
        assert_eq!(
            rows,
            vec![vec![Some(CqlValue::Int(1)), Some(CqlValue::Int(9)), None]]
        );
    }

    #[test]
    fn scan_consumed_unique_scalar_cells_keep_payload_allocations() {
        for ty in [CqlType::Varchar, CqlType::Blob] {
            let cell = CellValue::live(vec![b'x'; 4096], 1000);
            let original = cell.value.as_ref().unwrap().as_ref().as_ptr();
            let partition = single_row_partition(vec![(0, cell)]);
            let mut received = None;
            consume_partition_rows_with_clustering(
                partition,
                &["pk".into(), "value".into()],
                &[CqlType::Int, ty],
                &[0],
                &[],
                &[1],
                |_, _, row| {
                    received = Some(row);
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
            let row = received.unwrap();
            let bytes = match row[1].as_ref().unwrap() {
                CqlValue::Text(text) => text.as_bytes(),
                CqlValue::Blob(bytes) => bytes.as_slice(),
                other => panic!("unexpected scalar {other:?}"),
            };
            assert_eq!(bytes, vec![b'x'; 4096]);
            assert_eq!(
                bytes.as_ptr(),
                original,
                "unique cell payload copied during decoding"
            );
        }
    }

    #[test]
    fn scan_consumed_shared_scalar_cells_keep_original_payload_backing() {
        for ty in [CqlType::Varchar, CqlType::Blob] {
            let cell = CellValue::live(vec![b'x'; 4096], 1000);
            let sibling = cell.value.as_ref().unwrap().clone();
            let original = sibling.as_ref().as_ptr();
            let partition = single_row_partition(vec![(0, cell)]);
            let mut received = None;
            consume_partition_rows_with_clustering(
                partition,
                &["pk".into(), "value".into()],
                &[CqlType::Int, ty],
                &[0],
                &[],
                &[1],
                |_, _, row| {
                    received = Some(row);
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
            let row = received.unwrap();
            let bytes: &[u8] = match row[1].as_ref().unwrap() {
                CqlValue::Text(text) => text.as_bytes(),
                CqlValue::Blob(bytes) => bytes.as_ref(),
                other => panic!("unexpected scalar {other:?}"),
            };
            assert_eq!(
                bytes.as_ptr(),
                original,
                "shared immutable cell copied during decoding"
            );
            assert_eq!(sibling.as_ref(), bytes);
            drop(row);
            assert_eq!(sibling.as_ref(), vec![b'x'; 4096]);
        }
    }

    #[test]
    fn borrowed_scalar_decode_retains_shared_payload() {
        let cell = CellValue::live(vec![b'x'; 4096], 1000);
        let sibling = cell.value.as_ref().unwrap().clone();
        let partition = single_row_partition(vec![(0, cell)]);
        let rows = partition_to_rows_with_storage_mapping(
            &partition,
            &["pk".into(), "value".into()],
            &[CqlType::Int, CqlType::Varchar],
            &[0],
            &[],
            &[1],
        )
        .unwrap();
        let Some(CqlValue::Text(text)) = &rows[0][1] else {
            panic!("text")
        };
        assert_eq!(
            text.as_bytes().as_ptr(),
            sibling.as_ref().as_ptr(),
            "borrowed row decode copied shared immutable bytes"
        );
    }

    #[test]
    fn consuming_invalid_utf8_keeps_column_key_context_and_emits_nothing() {
        let partition = single_row_partition(vec![(0, CellValue::live(vec![0xff], 1000))]);
        let mut visited = false;
        let error = consume_partition_rows_with_clustering(
            partition,
            &["pk".into(), "value".into()],
            &[CqlType::Int, CqlType::Varchar],
            &[0],
            &[],
            &[1],
            |_, _, _| {
                visited = true;
                ControlFlow::Continue(())
            },
        )
        .unwrap_err();
        assert!(!visited);
        assert_eq!(error.column(), "value");
        assert_eq!(error.partition_key(), 1i32.to_be_bytes());
        assert!(error.reason().contains("invalid UTF-8"));
    }

    #[test]
    fn consuming_and_borrowed_decodes_agree_on_visibility_and_assembly() {
        let cases = vec![
            single_row_partition(vec![]),
            single_row_partition(vec![(
                0,
                CellValue::expiring(b"expired".to_vec(), 1000, 1, 1),
            )]),
            single_row_partition(vec![(0, CellValue::tombstone(2000, 1))]),
            single_row_partition(vec![
                (0, CellValue::live(b"old".to_vec(), 1000)),
                (0, CellValue::live(b"new".to_vec(), 2000)),
            ]),
            {
                let mut partition =
                    single_row_partition(vec![(0, CellValue::live(b"old".to_vec(), 1000))]);
                partition.static_row = Some(Row {
                    clustering: vec![],
                    cells: vec![(0, CellValue::live(b"static".to_vec(), 2000))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::NONE,
                });
                partition
            },
        ];
        let collection = single_row_partition(
            build_collection_cells(
                CollectionOp::Add,
                &CqlValue::Set(vec![CqlValue::Text("a".into()), CqlValue::Text("b".into())]),
                1000,
            )
            .unwrap()
            .into_iter()
            .map(|cell| (0, cell))
            .collect(),
        );
        // The scalar cases deliberately include empty/duplicate cell ordinals;
        // collection and static rows must use the established assembly path.
        for (index, partition) in cases
            .into_iter()
            .chain(std::iter::once(collection))
            .enumerate()
        {
            let ty = if index == 5 {
                CqlType::Set(Box::new(CqlType::Varchar))
            } else {
                CqlType::Varchar
            };
            let names = vec!["pk".into(), "value".into()];
            let types = vec![CqlType::Int, ty];
            let expected =
                partition_to_rows_with_storage_mapping(&partition, &names, &types, &[0], &[], &[1])
                    .unwrap();
            let mut actual = Vec::new();
            consume_partition_rows_with_clustering(
                partition,
                &names,
                &types,
                &[0],
                &[],
                &[1],
                |_, _, row| {
                    actual.push(row);
                    ControlFlow::Continue(())
                },
            )
            .unwrap();
            assert_eq!(actual, expected, "case {index}");
        }
    }

    #[test]
    fn owned_row_iterator_emits_prefix_then_contextual_error_and_fuses() {
        let mut partition =
            single_row_partition(vec![(0, CellValue::live(b"valid".to_vec(), 1000))]);
        Arc::make_mut(&mut partition.rows[0]).clustering = 1i32.to_be_bytes().to_vec();
        let clustering_ptr = partition.rows[0].clustering.as_ptr();
        partition.rows.push(Arc::new(Row {
            clustering: 2i32.to_be_bytes().to_vec(),
            cells: vec![(0, CellValue::live(vec![0xff], 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        }));
        let names = vec!["pk".into(), "ck".into(), "value".into()];
        let types = vec![CqlType::Int, CqlType::Int, CqlType::Varchar];
        let mut rows =
            into_partition_rows_with_storage_mapping(partition, &names, &types, &[0], &[1], &[2]);
        let (clustering, first) = rows.next().unwrap().unwrap();
        assert_eq!(
            clustering.as_ptr(),
            clustering_ptr,
            "raw cursor bytes must move"
        );
        assert_eq!(
            first,
            vec![
                Some(CqlValue::Int(1)),
                Some(CqlValue::Int(1)),
                Some(CqlValue::Text("valid".into()))
            ]
        );
        let error = rows.next().unwrap().unwrap_err();
        assert_eq!(error.column(), "value");
        assert_eq!(error.partition_key(), 1i32.to_be_bytes());
        assert!(rows.next().is_none());
        assert!(rows.next().is_none());
    }

    /// A partition's static row is part of every clustered row a reader sees;
    /// where a row also holds the static cell, the newer one wins.
    #[test]
    fn static_row_cells_are_overlaid_on_every_row() {
        let mut partition = single_row_partition(vec![(1, CellValue::live(b"a1".to_vec(), 10))]);
        let mut second = Row::clone(&partition.rows[0]);
        second.clustering = vec![1];
        second.cells = vec![
            (0, CellValue::live(b"row-old".to_vec(), 5)),
            (1, CellValue::live(b"a2".to_vec(), 10)),
        ];
        Arc::make_mut(&mut partition.rows[0]).clustering = vec![0];
        partition.rows.push(Arc::new(second));
        partition.static_row = Some(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"static".to_vec(), 20))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        });
        let rows = partition_to_rows(
            &partition,
            &["id".into(), "s".into(), "a".into()],
            &[CqlType::Int, CqlType::Blob, CqlType::Blob],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(rows.len(), 2);
        for row in &rows {
            assert_eq!(
                row[1],
                Some(CqlValue::Blob(b"static".to_vec().into())),
                "{rows:?}"
            );
        }
        assert_eq!(rows[0][2], Some(CqlValue::Blob(b"a1".to_vec().into())));
        assert_eq!(rows[1][2], Some(CqlValue::Blob(b"a2".to_vec().into())));
    }

    /// The primary SELECT read path assembles a complex `list` column from its
    /// per-element cells (many cells at one storage index, each path-keyed) in
    /// append order — rather than decoding each element cell as the whole column.
    #[test]
    fn primary_read_path_assembles_complex_list_in_append_order() {
        let mut cells: Vec<(u16, CellValue)> = Vec::new();
        for c in build_collection_cells(
            CollectionOp::Add,
            &CqlValue::List(vec![CqlValue::Int(10)]),
            100,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        for c in build_collection_cells(
            CollectionOp::Add,
            &CqlValue::List(vec![CqlValue::Int(20)]),
            200,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        let partition = single_row_partition(cells);
        let rows = partition_to_rows(
            &partition,
            &["id".into(), "v".into()],
            &[CqlType::Int, CqlType::List(Box::new(CqlType::Int))],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(
            rows[0][1],
            Some(CqlValue::List(vec![CqlValue::Int(10), CqlValue::Int(20)])),
        );
    }

    /// A set with a removal tombstone: the read path reconciles per path (LWW),
    /// so the removed element does not resurrect. Cells reaching the read path
    /// are already one-per-path (the merge reconciled `a`'s live+tombstone into a
    /// tombstone), so the input here is `b` live + `a` tombstoned.
    #[test]
    fn primary_read_path_reconciles_set_removal() {
        let mut cells: Vec<(u16, CellValue)> = Vec::new();
        for c in build_collection_cells(
            CollectionOp::Add,
            &CqlValue::Set(vec![CqlValue::Text("b".into())]),
            100,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        for c in build_collection_cells(
            CollectionOp::Sub,
            &CqlValue::Set(vec![CqlValue::Text("a".into())]),
            200,
        )
        .unwrap()
        {
            cells.push((0, c));
        }
        let partition = single_row_partition(cells);
        let rows = partition_to_rows(
            &partition,
            &["id".into(), "v".into()],
            &[CqlType::Int, CqlType::Set(Box::new(CqlType::Varchar))],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(
            rows[0][1],
            Some(CqlValue::Set(vec![CqlValue::Text("b".into())]))
        );
    }

    /// Backward compatibility: a legacy single-cell whole-value collection
    /// (path = None) still decodes as the whole value.
    #[test]
    fn primary_read_path_legacy_whole_value_collection() {
        let whole = encode_value(&CqlValue::List(vec![CqlValue::Int(7), CqlValue::Int(8)]));
        let partition = single_row_partition(vec![(0, CellValue::live(whole, 100))]);
        let rows = partition_to_rows(
            &partition,
            &["id".into(), "v".into()],
            &[CqlType::Int, CqlType::List(Box::new(CqlType::Int))],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(
            rows[0][1],
            Some(CqlValue::List(vec![CqlValue::Int(7), CqlValue::Int(8)])),
        );
    }

    /// FM RB-Tcf7ca2cc: a corrupt simple cell fails the read with a typed error
    /// naming the column and partition key. It is never returned as NULL.
    #[test]
    fn corrupt_simple_cell_fails_the_read() {
        // An INT cell must be 4 bytes; 2 bytes is corrupt.
        let partition = single_row_partition(vec![(0, CellValue::live(vec![0, 1], 100))]);
        let err = partition_to_rows(
            &partition,
            &["id".into(), "v".into()],
            &[CqlType::Int, CqlType::Int],
            &[0],
            &[],
        )
        .unwrap_err();
        assert_eq!(err.column(), "v");
        assert_eq!(
            err.partition_key(),
            encode_value(&CqlValue::Int(1)).as_slice()
        );
        assert!(err.to_string().contains("column v"), "{err}");
        assert_eq!(err.in_table("ks.t").table(), Some("ks.t"));
    }

    /// RB-T151-04: a corrupt jsonb cell (simple, or inside a collection) fails
    /// the read carrying the typed fault and the column; never NULL.
    #[test]
    fn corrupt_jsonb_cells_fail_the_read_with_the_typed_fault() {
        let bad = vec![0xf2u8, 1, 2];
        let mut list = 1i32.to_be_bytes().to_vec();
        list.extend_from_slice(&(bad.len() as i32).to_be_bytes());
        list.extend_from_slice(&bad);
        let cases = [
            (CqlType::Jsonb, bad.clone()),
            (CqlType::List(Box::new(CqlType::Jsonb)), list),
        ];
        for (ty, bytes) in cases {
            let partition = single_row_partition(vec![(0, CellValue::live(bytes, 100))]);
            let err = partition_to_rows(
                &partition,
                &["id".into(), "v".into()],
                &[CqlType::Int, ty.clone()],
                &[0],
                &[],
            )
            .unwrap_err();
            assert_eq!(err.column(), "v", "{ty:?}");
            assert!(
                matches!(
                    err.jsonb_fault(),
                    Some(crate::JsonbFault::UnknownEnvelope { byte: 0xf2, .. })
                ),
                "{ty:?}: {err}"
            );
        }
    }

    /// The streaming visitor stops at the corrupt row and reports the error.
    #[test]
    fn corrupt_simple_cell_fails_the_streaming_visitor() {
        let partition = single_row_partition(vec![(0, CellValue::live(vec![0, 1], 100))]);
        let mut visited = 0;
        let result = visit_partition_rows_with_clustering(
            &partition,
            &["id".into(), "v".into()],
            &[CqlType::Int, CqlType::Int],
            &[0],
            &[],
            &[1],
            |_, _| {
                visited += 1;
                ControlFlow::Continue(())
            },
        );
        assert!(result.is_err());
        assert_eq!(visited, 0, "a corrupt row must not reach the visitor");
    }

    /// The consuming variant reports the same error.
    #[test]
    fn corrupt_simple_cell_fails_the_consuming_visitor() {
        let partition = single_row_partition(vec![(0, CellValue::live(vec![0, 1], 100))]);
        let result = consume_partition_rows_with_clustering(
            partition,
            &["id".into(), "v".into()],
            &[CqlType::Int, CqlType::Int],
            &[0],
            &[],
            &[1],
            |_, _, _| ControlFlow::Continue(()),
        );
        assert_eq!(result.unwrap_err().column(), "v");
    }

    /// An uncorrupted read is unchanged.
    #[test]
    fn uncorrupted_simple_cell_reads_unchanged() {
        let partition = single_row_partition(vec![(
            0,
            CellValue::live(encode_value(&CqlValue::Int(9)), 100),
        )]);
        let rows = partition_to_rows(
            &partition,
            &["id".into(), "v".into()],
            &[CqlType::Int, CqlType::Int],
            &[0],
            &[],
        )
        .unwrap();
        assert_eq!(
            rows,
            vec![vec![Some(CqlValue::Int(1)), Some(CqlValue::Int(9))]]
        );
    }

    /// The projection fast path emits only the requested columns' stored bytes,
    /// in the requested order, and a tombstoned cell reads back as NULL.
    #[test]
    fn projected_raw_rows_emit_only_the_projection_in_order() {
        let partition = single_row_partition(vec![
            (0, CellValue::live(encode_value(&CqlValue::Int(11)), 100)),
            (1, CellValue::tombstone(200, i32::MAX)),
        ]);
        // Full table order is ["id", "a", "b"]; the partition key is "id" (index
        // 0), so storage cells 0 and 1 map to table columns 1 and 2.
        let mut rows: Vec<Vec<Option<Vec<u8>>>> = Vec::new();
        write_partition_raw_rows_projected(
            &partition,
            3,
            &[0],
            &[],
            &[1usize, 2],
            &[2, 1],
            |row| rows.push(row.iter().map(|c| c.map(<[u8]>::to_vec)).collect()),
        );
        assert_eq!(rows.len(), 1);
        // Requested order [b, a]: b is tombstoned (NULL), a is live.
        assert_eq!(rows[0][0], None, "{rows:?}");
        assert_eq!(
            rows[0][1],
            Some(encode_value(&CqlValue::Int(11))),
            "{rows:?}"
        );
    }

    /// A one-column projection emits a one-cell row, not the full table width.
    #[test]
    fn projected_raw_rows_emit_a_narrower_row_than_the_table() {
        let partition = single_row_partition(vec![
            (0, CellValue::live(encode_value(&CqlValue::Int(11)), 100)),
            (1, CellValue::live(encode_value(&CqlValue::Int(22)), 100)),
        ]);
        let mut width = None;
        write_partition_raw_rows_projected(&partition, 3, &[0], &[], &[1usize, 2], &[2], |row| {
            width = Some(row.len())
        });
        assert_eq!(width, Some(1), "a one-column projection must emit one cell");
    }

    /// An assembled (collection / UDT / vector / tuple) column is a projection
    /// barrier: its value is not the bytes of a single stored cell.
    #[test]
    fn assembled_column_types_are_not_raw_encodable() {
        assert!(projected_column_raw_encodable(&CqlType::Int));
        assert!(projected_column_raw_encodable(&CqlType::Varchar));
        assert!(projected_column_raw_encodable(&CqlType::Timestamp));
        assert!(projected_column_raw_encodable(&CqlType::Blob));
        assert!(!projected_column_raw_encodable(&CqlType::List(Box::new(
            CqlType::Int
        ))));
        assert!(!projected_column_raw_encodable(&CqlType::Set(Box::new(
            CqlType::Int
        ))));
        assert!(!projected_column_raw_encodable(&CqlType::Map(
            Box::new(CqlType::Varchar),
            Box::new(CqlType::Int)
        )));
        assert!(!projected_column_raw_encodable(&CqlType::Tuple(vec![
            CqlType::Int
        ])));
        assert!(!projected_column_raw_encodable(&CqlType::Vector(
            Box::new(CqlType::Float),
            3
        )));
        assert!(!projected_column_raw_encodable(&CqlType::Udt {
            keyspace: "ks".into(),
            name: "t".into(),
            fields: vec![],
        }));
    }

    /// `column_projection` maps each projected name to its table column index and
    /// leaves a function-call column (`count`, `writetime`) unmapped.
    #[test]
    fn column_projection_maps_names_and_leaves_function_calls_unmapped() {
        let all: Vec<String> = ["id", "a", "b"].iter().map(|s| s.to_string()).collect();
        let selected: Vec<String> = ["b", "count", "id"].iter().map(|s| s.to_string()).collect();
        assert_eq!(
            column_projection(&all, &selected),
            vec![Some(2), None, Some(0)]
        );
    }
}

#[cfg(test)]
mod row_key_tests {
    use super::*;

    fn key(names: &[&str], values: &[CqlValue]) -> Result<Vec<u8>, String> {
        RowKey::row(names.iter().copied(), values)
            .map(RowKey::into_clustering)
            .map_err(RowBridgeError::into_message)
    }

    fn text(value: &str) -> CqlValue {
        CqlValue::Text(value.into())
    }

    #[test]
    fn a_row_key_is_what_a_read_of_the_row_looks_for() {
        for values in [
            vec![],
            vec![text("a")],
            vec![text(""), text("")],
            vec![text("a"), CqlValue::Int(1)],
        ] {
            let names = ["a", "b"];
            assert_eq!(
                key(&names[..values.len()], &values),
                Ok(encode_clustering(&values))
            );
        }
    }

    #[test]
    fn a_key_that_would_read_as_another_one_is_refused_by_name() {
        let long = text(&"x".repeat(1 << 16));
        for (names, values) in [
            (vec!["ck"], vec![text("")]),
            (vec!["ck"], vec![CqlValue::Null]),
            (vec!["ck"], vec![]),
            (vec!["a", "ck"], vec![text("a"), CqlValue::Null]),
            (vec!["a", "ck"], vec![text("a")]),
            (vec!["a", "ck"], vec![text("a"), long]),
        ] {
            let refused = key(&names, &values).unwrap_err();
            assert!(refused.contains("'ck'"), "{refused}");
        }
        assert!(key(&["a"], &[text("a"), text("b")]).is_err());
    }

    #[test]
    fn encoded_components_make_the_same_key_as_their_values() {
        let encoded = |names: &[&str], parts: &[&[u8]]| {
            let parts = parts.iter().map(|p| p.to_vec()).collect();
            RowKey::from_encoded(names.iter().copied(), parts)
                .map(RowKey::into_clustering)
                .map_err(RowBridgeError::into_message)
        };
        assert_eq!(encoded(&["a"], &[b"x"]), key(&["a"], &[text("x")]));
        assert_eq!(
            encoded(&["a", "b"], &[b"", b"y"]),
            key(&["a", "b"], &[text(""), text("y")])
        );
        assert_eq!(encoded(&[], &[]), Ok(Vec::new()));
        let long = vec![0u8; 1 << 16];
        for (names, parts) in [
            (&["ck"][..], &[&b""[..]][..]),
            (&["ck"][..], &[][..]),
            (&["a", "ck"][..], &[&b"a"[..]][..]),
            (&["a", "ck"][..], &[&b"a"[..], &long[..]][..]),
        ] {
            let refused = encoded(names, parts).unwrap_err();
            assert!(refused.contains("'ck'"), "{refused}");
        }
    }
}

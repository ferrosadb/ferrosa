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

//! Bounded-memory external merge sort for CQL result rows.
//!
//! An unbounded `ORDER BY` (no `LIMIT`) over an arbitrary column cannot be
//! computed in O(1) streaming state: every row must be seen before the first
//! output row is known. Materializing the whole table for an in-memory
//! `Vec::sort` is an OOM risk, which is why the query router previously
//! fail-loud-refused this shape past a row cap.
//!
//! This module replaces that cap with a classic **external merge sort**:
//!
//! 1. Rows are pushed into an in-memory buffer.
//! 2. When the buffer's retained bytes ([`SpillRow::retained_bytes`]) cross
//!    the **spill threshold** (see [`crate::spill_budget`]), or the node-wide
//!    [`crate::spill_pool`] asks this sorter to yield, the buffer is sorted and
//!    written to a **run file** on disk, then cleared. Peak in-memory rows are
//!    thus bounded by the threshold, independent of the total result size.
//! 3. [`ExternalSorter::finish`] performs a **bounded k-way merge** of all run
//!    files (plus the final in-memory buffer, spilled if any runs exist) using a
//!    min-heap that holds at most one row per run. The merge streams rows in
//!    fully sorted order.
//!
//! # Correctness
//!
//! Correctness is the whole point. The merge is a stable k-way merge: it emits
//! rows in exactly the order defined by [`RowOrder`], loses no row (every pushed
//! row lands in a run or the final buffer, and every run row is drained), and
//! duplicates none (each row is moved exactly once; a heap entry is popped
//! before its successor from the same run is read). See the property test
//! `order_by_spills_and_stays_correct` in `ferrosa-cql`.
//!
//! # Failure philosophy
//!
//! Every spill/merge I/O error is propagated (`Result`) — a spilled run is never
//! silently dropped, because dropping a run would silently lose rows, which is
//! strictly worse than the old fail-loud cap.

use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use ferrosa_common::{CqlValue, Error, Result};

use crate::spill_pool::{Admission, SpillCharge, SpillPool, DEFAULT_FLOOR_BYTES};

/// A single result row: one optional value per output column.
pub type Row = Vec<Option<CqlValue>>;

/// The ORDER BY key: a list of `(column_index, ascending)` pairs, applied
/// left-to-right (the first unequal column decides the order).
///
/// Semantics mirror the CQL router's in-memory comparator exactly:
/// - `NULL` (`None`) sorts **before** any present value in ascending order;
/// - `ascending == false` reverses the per-column comparison.
#[derive(Debug, Clone)]
pub struct RowOrder {
    specs: Vec<(usize, bool)>,
}

impl RowOrder {
    /// Build an order from `(column_index, ascending)` specs.
    pub fn new(specs: Vec<(usize, bool)>) -> Self {
        Self { specs }
    }

    /// Compare two rows under this order.
    pub fn compare(&self, a: &Row, b: &Row) -> Ordering {
        for &(idx, ascending) in &self.specs {
            let cmp = match (
                a.get(idx).and_then(|v| v.as_ref()),
                b.get(idx).and_then(|v| v.as_ref()),
            ) {
                (Some(va), Some(vb)) => va.cmp(vb),
                (None, Some(_)) => Ordering::Less,
                (Some(_), None) => Ordering::Greater,
                (None, None) => Ordering::Equal,
            };
            let cmp = if ascending { cmp } else { cmp.reverse() };
            if cmp != Ordering::Equal {
                return cmp;
            }
        }
        Ordering::Equal
    }
}

/// Retained bytes of a CQL row: the row's `Vec` header, its slot capacity, and
/// each value's heap buffers (see [`SpillRow::retained_bytes`]).
fn row_retained_bytes(row: &Row) -> usize {
    std::mem::size_of::<Row>()
        + row.capacity() * std::mem::size_of::<Option<CqlValue>>()
        + row
            .iter()
            .flatten()
            .map(cql_value_heap_bytes)
            .sum::<usize>()
}

/// Heap bytes a `CqlValue` keeps alive beyond its fixed enum size: the
/// CAPACITY of each vector and collection buffer (spare capacity is resident
/// too), the whole backing buffer a text or blob slice retains (a short value
/// sliced from a large storage page keeps that page alive), and recursively the
/// same for nested values.
fn cql_value_heap_bytes(v: &CqlValue) -> usize {
    match v {
        CqlValue::Text(s) | CqlValue::Ascii(s) => s.retained_capacity().max(s.len()),
        CqlValue::Blob(b) => b.retained_heap_bytes().max(b.len()),
        CqlValue::Vector(items) => items.capacity() * std::mem::size_of::<u32>(),
        CqlValue::List(items) | CqlValue::Set(items) => {
            items.iter().map(cql_value_heap_bytes).sum::<usize>()
                + items.capacity() * std::mem::size_of::<CqlValue>()
        }
        CqlValue::Map(entries) => {
            entries
                .iter()
                .map(|(k, val)| cql_value_heap_bytes(k) + cql_value_heap_bytes(val))
                .sum::<usize>()
                + entries.capacity() * 2 * std::mem::size_of::<CqlValue>()
        }
        CqlValue::Tuple(items) => {
            items
                .iter()
                .flatten()
                .map(cql_value_heap_bytes)
                .sum::<usize>()
                + items.capacity() * std::mem::size_of::<Option<CqlValue>>()
        }
        // Fixed-size variants own no heap payload beyond the enum itself.
        CqlValue::Null
        | CqlValue::Bigint(_)
        | CqlValue::Boolean(_)
        | CqlValue::Counter(_)
        | CqlValue::Double(_)
        | CqlValue::Float(_)
        | CqlValue::Int(_)
        | CqlValue::Timestamp(_)
        | CqlValue::Uuid(_)
        | CqlValue::Timeuuid(_)
        | CqlValue::Inet(_)
        | CqlValue::Date(_)
        | CqlValue::Time(_)
        | CqlValue::Smallint(_)
        | CqlValue::Tinyint(_)
        | CqlValue::Duration { .. } => 0,
        // The canonical cell bytes are the heap payload (jsonb is document-sized,
        // so it must never account as 0: ST-T150-01).
        CqlValue::Jsonb(j) => j.as_bytes().len(),
        // A UDT owns its field names and values; counting it as 0 let rows of
        // large UDTs accumulate past the spill threshold unaccounted.
        CqlValue::Udt(fields) => {
            fields.capacity() * std::mem::size_of::<(String, Option<CqlValue>)>()
                + fields
                    .iter()
                    .map(|(name, value)| {
                        name.capacity() + value.as_ref().map_or(0, cql_value_heap_bytes)
                    })
                    .sum::<usize>()
        }
        // Arbitrary precision: the digit buffer grows with the magnitude.
        CqlValue::Varint(n) | CqlValue::Decimal { unscaled: n, .. } => {
            usize::try_from(n.bits().div_ceil(8)).unwrap_or(usize::MAX)
        }
    }
}

/// A row this sorter can spill: serializable (runs are length-prefixed CBOR) and
/// able to report the memory it retains while buffered.
///
/// Implemented for the CQL result [`Row`]; other engines (e.g. the graph
/// executor's `Vec<serde_json::Value>` rows, t_4ce82a3e) implement it to reuse
/// this spill/merge machinery with their own row type.
pub trait SpillRow: serde::Serialize + serde::de::DeserializeOwned {
    /// Bytes this row keeps allocated while it sits in a spill buffer: its own
    /// fixed size and value slots, plus the CAPACITY of every heap buffer it
    /// owns or retains (spare capacity, and the whole backing of a shared
    /// slice, are resident too).
    ///
    /// Computed from the row, not measured from the allocator: it leaves out
    /// allocator size-class rounding and per-node overhead of tree maps, so
    /// real resident memory is somewhat higher. This is the unit of every
    /// [`crate::SpillPool`] charge and every spill threshold.
    fn retained_bytes(&self) -> usize;
}

impl SpillRow for Row {
    fn retained_bytes(&self) -> usize {
        row_retained_bytes(self)
    }
}

/// The ordering strategy for a [`SpillRow`].
///
/// Kept as a trait rather than a closure so it can be cloned into each heap
/// entry, and so a caller supplies its OWN comparator — the graph executor must
/// preserve its `compare_json_values` semantics (mixed types and complex values
/// compare Equal), which differ from `CqlValue`'s `Ord`.
pub trait SpillOrder<T>: Clone {
    fn compare(&self, a: &T, b: &T) -> Ordering;
}

impl SpillOrder<Row> for RowOrder {
    fn compare(&self, a: &Row, b: &Row) -> Ordering {
        RowOrder::compare(self, a, b)
    }
}

/// Wrap a contextual message as an `ferrosa_common::ErrorKind::Io` (the `Io` variant carries a
/// `std::io::Error`, so string context is threaded through one).
fn io_error(msg: String) -> Error {
    Error::Io(std::io::Error::other(msg))
}

/// The largest spill record a reader accepts and a writer produces.
///
/// A record is one row. The bound exists so a corrupt length prefix is refused
/// before anything is allocated for it: the prefix is read from disk and is not
/// trusted. A row this large is refused when it is written, so a reader never
/// meets a valid record it must refuse.
pub const MAX_SPILL_RECORD_BYTES: usize = 1 << 30;

/// Serialize one row to `w` as a length-prefixed record: `[u32 LE len][CBOR]`.
fn write_row<W: Write, T: SpillRow>(w: &mut W, row: &T) -> Result<()> {
    write_spill_record(w, row).map_err(|e| Error::InvalidFormat(format!("external sort: {e}")))
}

/// Read the next length-prefixed row from `r`, or `Ok(None)` at clean EOF.
///
/// A truncated record (EOF mid-row) is a corrupt run and fails loud — it is
/// never treated as a clean end, because that would silently drop rows.
fn read_row<R: Read, T: SpillRow>(r: &mut R) -> Result<Option<T>> {
    read_spill_record(r).map_err(|e| io_error(format!("external sort: {e}")))
}

/// Write one length-prefixed spill record. Shared by every spilling operator
/// (this sorter and ferrosa-sql's replay buffers), so one format and one bound
/// hold everywhere.
///
/// # Errors
///
/// An encode failure, a record above [`MAX_SPILL_RECORD_BYTES`], or an I/O
/// error, as text naming which.
pub fn write_spill_record<W: Write, T: serde::Serialize>(
    w: &mut W,
    row: &T,
) -> std::result::Result<(), String> {
    let bytes = encode_spill_body(row)?;
    if bytes.len() > MAX_SPILL_RECORD_BYTES {
        return Err(format!(
            "row of {} bytes exceeds the largest spill record ({MAX_SPILL_RECORD_BYTES} bytes)",
            bytes.len()
        ));
    }
    let len = u32::try_from(bytes.len()).map_err(|_| "row exceeds 4 GiB".to_string())?;
    w.write_all(&len.to_le_bytes())
        .map_err(|e| format!("write run len: {e}"))?;
    w.write_all(&bytes)
        .map_err(|e| format!("write run row: {e}"))
}

/// Read the next spill record, or `Ok(None)` at a clean end.
///
/// The length prefix is untrusted: one above [`MAX_SPILL_RECORD_BYTES`] is
/// refused before any allocation, and the payload buffer grows only with the
/// bytes actually read, so a prefix larger than the rest of the file costs no
/// more than the file. A short payload is a truncated run and fails loud.
///
/// # Errors
///
/// A refused length, a truncated record, an undecodable body, or an I/O
/// error, as text naming which.
pub fn read_spill_record<R: Read, T: serde::de::DeserializeOwned>(
    r: &mut R,
) -> std::result::Result<Option<T>, String> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(format!("read run len: {e}")),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_SPILL_RECORD_BYTES {
        return Err(format!(
            "corrupt run: record length {len} exceeds the largest spill record \
             ({MAX_SPILL_RECORD_BYTES} bytes)"
        ));
    }
    let mut buf = Vec::new();
    let read = r
        .by_ref()
        .take(len as u64)
        .read_to_end(&mut buf)
        .map_err(|e| format!("read run row: {e}"))?;
    if read != len {
        return Err(format!(
            "truncated run record (want {len} bytes, read {read})"
        ));
    }
    decode_spill_body(&buf).map(Some)
}

/// A record body is CBOR. It was JSON, which writes NaN and both infinities as
/// `null` and then cannot read them back as floats, so a sort or DISTINCT that
/// spilled a NaN failed (t_ea719739). CBOR is self-describing like JSON, so
/// row types that deserialize through `deserialize_any` (the graph executor's
/// `serde_json::Value` rows) still decode, and it keeps every float exactly,
/// -0.0 included.
fn encode_spill_body<T: serde::Serialize>(row: &T) -> std::result::Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    ciborium::into_writer(row, &mut bytes).map_err(|e| format!("encode row: {e}"))?;
    Ok(bytes)
}

fn decode_spill_body<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> std::result::Result<T, String> {
    ciborium::from_reader(bytes).map_err(|e| format!("decode run row: {e}"))
}

/// A bounded-memory external sorter for CQL rows.
///
/// Push every row, then call [`ExternalSorter::finish`] to obtain the sorted
/// stream. Run files are written under the caller-provided directory (typically
/// a [`crate::TempSortTableReservation`] whose `Drop` removes them).
pub struct ExternalSorter<T = Row, C = RowOrder> {
    dir: PathBuf,
    order: C,
    threshold_bytes: usize,
    buffer: Vec<T>,
    buffer_bytes: usize,
    runs: Vec<PathBuf>,
    /// Whether at least one spill to disk occurred (observability + tests).
    spilled: bool,
    /// This sorter's share of the node-wide spill pool: always equal to
    /// `buffer_bytes`. The pool, not `threshold_bytes`, is what bounds the
    /// process — `threshold_bytes` only caps one operator.
    charge: SpillCharge,
}

impl<T: SpillRow, C: SpillOrder<T>> ExternalSorter<T, C> {
    /// Create a sorter that spills into `dir` once the in-memory buffer's
    /// retained bytes reach `threshold_bytes`, or earlier when the node-wide
    /// [`SpillPool::global`] is exhausted (see [`ExternalSorter::push`]).
    pub fn new(dir: impl Into<PathBuf>, order: C, threshold_bytes: u64) -> Self {
        Self::with_pool(dir, order, threshold_bytes, Arc::clone(SpillPool::global()))
    }

    /// [`ExternalSorter::new`] charging `pool` instead of the global pool.
    pub fn with_pool(
        dir: impl Into<PathBuf>,
        order: C,
        threshold_bytes: u64,
        pool: Arc<SpillPool>,
    ) -> Self {
        // At least 1 so a zero/absurd threshold still makes progress.
        let threshold_bytes = threshold_bytes.max(1);
        Self {
            dir: dir.into(),
            order,
            threshold_bytes: usize::try_from(threshold_bytes).unwrap_or(usize::MAX),
            buffer: Vec::new(),
            buffer_bytes: 0,
            runs: Vec::new(),
            spilled: false,
            // The floor never exceeds the sorter's own threshold: a sorter
            // spills there anyway.
            charge: pool.charge_with_floor(DEFAULT_FLOOR_BYTES.min(threshold_bytes)),
        }
    }

    /// Replace the pool floor (default `min(1 MiB, threshold)`).
    pub fn with_floor(mut self, floor_bytes: u64) -> Self {
        let pool = Arc::clone(self.charge.pool());
        self.charge = pool.charge_with_floor(floor_bytes);
        self
    }

    /// Retained bytes currently buffered in memory (not yet in a run).
    pub fn buffered_bytes(&self) -> u64 {
        self.buffer_bytes as u64
    }

    /// Whether any run has been spilled to disk. Used by tests/metrics to
    /// confirm the spill path actually engaged.
    pub fn spilled(&self) -> bool {
        self.spilled
    }

    /// Number of run files spilled so far.
    pub fn run_count(&self) -> usize {
        self.runs.len()
    }

    /// Push one row (moved, never cloned).
    ///
    /// Before buffering, the row's retained bytes are admitted by the pool
    /// (see [`crate::spill_pool`]). A refused sorter keeps buffering up to its
    /// floor; at its floor it spills what it holds and is admitted again. After
    /// buffering it spills when it reaches its own threshold, or when the pool
    /// is exhausted and it holds more than its fair share.
    pub fn push(&mut self, row: T) -> Result<()> {
        let bytes = row.retained_bytes();
        if self.charge.admit(bytes as u64) == Admission::SpillFirst {
            self.spill_buffer()?;
            let again = self.charge.admit(bytes as u64);
            assert_ne!(
                again,
                Admission::SpillFirst,
                "an empty charge is always admitted within its floor"
            );
        }
        self.buffer_bytes += bytes;
        self.buffer.push(row);
        if self.buffer_bytes >= self.threshold_bytes || self.charge.over_fair_share() {
            self.spill_buffer()?;
        }
        Ok(())
    }

    /// Sort the current buffer and write it to a new run file, then clear it.
    fn spill_buffer(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        self.buffer.sort_by(|a, b| self.order.compare(a, b));
        let path = self.dir.join(format!("run-{:08}.bin", self.runs.len()));
        let file = File::create(&path)
            .map_err(|e| io_error(format!("external sort: create run {}: {e}", path.display())))?;
        let mut w = BufWriter::new(file);
        // Drain the buffer so rows move out (no clone) into the writer.
        for row in self.buffer.drain(..) {
            write_row(&mut w, &row)?;
        }
        w.flush()
            .map_err(|e| io_error(format!("external sort: flush run {}: {e}", path.display())))?;
        self.buffer_bytes = 0;
        self.charge.release_all();
        self.runs.push(path);
        self.spilled = true;
        Ok(())
    }

    /// Finish sorting and return the fully ordered rows.
    ///
    /// - **No spill occurred**: the buffer is sorted in place and returned — the
    ///   pure in-memory fast path (bounded, since it never crossed threshold).
    /// - **Spills occurred**: the final buffer is spilled too, then the runs are
    ///   **cascade-merged down to at most `MERGE_FANIN` runs** before the final
    ///   k-way merge. This caps peak open readers (and heap size) at `MERGE_FANIN`
    ///   regardless of how many runs (i.e. how large the result) — so the sort's
    ///   working set is bounded independent of the row count.
    pub fn finish(mut self) -> Result<SortedRows<T, C>> {
        if self.runs.is_empty() {
            self.buffer.sort_by(|a, b| self.order.compare(a, b));
            let rows = std::mem::take(&mut self.buffer);
            // The rows stay resident while a consumer reads them, so the
            // charge travels with them.
            let empty = self.charge.pool().charge();
            let charge = std::mem::replace(&mut self.charge, empty);
            return Ok(SortedRows::InMemory {
                rows: rows.into_iter(),
                _charge: charge,
            });
        }
        // Spill whatever remains so the merge reads uniformly from run files.
        self.spill_buffer()?;
        // Cascade-merge until at most MERGE_FANIN runs remain, bounding the final
        // merge's open readers/heap at MERGE_FANIN.
        self.reduce_runs_to_fanin()?;
        let merger = KWayMerge::open(&self.runs, self.order.clone())?;
        Ok(SortedRows::Merged(merger))
    }

    /// Repeatedly merge groups of at most `MERGE_FANIN` runs into single larger
    /// runs until the total run count is `<= MERGE_FANIN`. Each pass opens at
    /// most `MERGE_FANIN` readers at once, so peak memory during reduction is
    /// `O(MERGE_FANIN)`, not `O(runs)`.
    fn reduce_runs_to_fanin(&mut self) -> Result<()> {
        let mut next_gen = 0usize;
        while self.runs.len() > MERGE_FANIN {
            let mut merged: Vec<PathBuf> = Vec::new();
            // Consume the current runs in fixed-size groups.
            let current = std::mem::take(&mut self.runs);
            for group in current.chunks(MERGE_FANIN) {
                if group.len() == 1 {
                    // A lone leftover run passes through unchanged.
                    merged.push(group[0].clone());
                    continue;
                }
                let out = self
                    .dir
                    .join(format!("merge-{next_gen:04}-{:08}.bin", merged.len()));
                merge_runs_into(group, &self.order, &out)?;
                // The input runs are now subsumed by `out`; remove them to keep
                // disk bounded. Failure to unlink is logged, not fatal (the
                // reservation dir is cleaned up wholesale on drop).
                for r in group {
                    if let Err(e) = std::fs::remove_file(r) {
                        tracing::debug!(path = %r.display(), %e, "external sort: could not remove merged run");
                    }
                }
                merged.push(out);
            }
            self.runs = merged;
            next_gen += 1;
        }
        Ok(())
    }
}

/// Maximum number of runs merged at once (peak open readers / heap size). Chosen
/// so the merge working set is a small constant independent of the result size;
/// larger fan-in means fewer passes but more concurrent readers.
const MERGE_FANIN: usize = 64;

/// Merge the sorted run files in `inputs` into one sorted run at `out` via a
/// bounded k-way merge, then return. Rows move through one at a time — the
/// output run is written streaming, so this holds `<= inputs.len()` rows.
fn merge_runs_into<T: SpillRow, C: SpillOrder<T>>(
    inputs: &[PathBuf],
    order: &C,
    out: &std::path::Path,
) -> Result<()> {
    let mut merger = KWayMerge::open(inputs, order.clone())?;
    let file = File::create(out).map_err(|e| {
        io_error(format!(
            "external sort: create merge {}: {e}",
            out.display()
        ))
    })?;
    let mut w = BufWriter::new(file);
    while let Some(row) = merger.next_row()? {
        write_row(&mut w, &row)?;
    }
    w.flush()
        .map_err(|e| io_error(format!("external sort: flush merge {}: {e}", out.display())))?;
    Ok(())
}

/// The sorted output of an [`ExternalSorter`]. Iterating yields rows in order.
///
/// Each item is a `Result<Row>`: the merge does real I/O, so a read error on a
/// spilled run surfaces here rather than being swallowed.
pub enum SortedRows<T = Row, C = RowOrder> {
    /// Fast path: everything fit in memory; already-sorted rows. The charge
    /// holds their bytes against the spill pool until the result is parked on
    /// disk or dropped (conservatively, including rows already yielded).
    InMemory {
        rows: std::vec::IntoIter<T>,
        _charge: SpillCharge,
    },
    /// Spilled path: a bounded k-way merge over run files.
    Merged(KWayMerge<T, C>),
}

impl<T: SpillRow, C: SpillOrder<T>> SortedRows<T, C> {
    /// Whether the remaining rows are read from run files (`true`) or held in
    /// memory (`false`).
    pub fn is_disk_backed(&self) -> bool {
        matches!(self, SortedRows::Merged(_))
    }

    /// Move whatever an in-memory result still holds onto disk, so the value
    /// can be kept between requests without pinning up to a spill threshold of
    /// rows on the heap. A result already read from runs is returned as is.
    ///
    /// A server-side result cursor parks a [`SortedRows`] between pages for as
    /// long as its client takes to ask for the next one. An un-spilled result
    /// can hold up to the spill threshold (half the process budget by default),
    /// so a handful of idle clients could pin the node's memory. On disk, a
    /// parked result costs one buffered reader and one head row.
    ///
    /// `dir` must be the directory this result's runs live in (it is removed
    /// with them); the run is created with `create_new`, so a second call into
    /// the same directory fails loud rather than overwriting rows.
    pub fn into_disk_backed(self, dir: &std::path::Path, order: C) -> Result<Self> {
        // `_charge` drops at the end of this function, once the rows it
        // accounts for are on disk.
        let (rows, _charge) = match self {
            SortedRows::Merged(merger) => return Ok(SortedRows::Merged(merger)),
            SortedRows::InMemory { rows, _charge } => (rows, _charge),
        };
        let path = dir.join("parked-run.bin");
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| io_error(format!("external sort: create {}: {e}", path.display())))?;
        let mut w = BufWriter::new(file);
        for row in rows {
            write_row(&mut w, &row)?;
        }
        w.flush()
            .map_err(|e| io_error(format!("external sort: flush {}: {e}", path.display())))?;
        Ok(SortedRows::Merged(KWayMerge::open(&[path], order)?))
    }
}

impl<T: SpillRow, C: SpillOrder<T>> Iterator for SortedRows<T, C> {
    type Item = Result<T>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            SortedRows::InMemory { rows, .. } => rows.next().map(Ok),
            SortedRows::Merged(merger) => merger.next_row().transpose(),
        }
    }
}

/// One run file's reader. Its head row lives in the merge heap; the reader is
/// pulled to refill the heap slot after each pop.
struct RunCursor {
    reader: BufReader<File>,
}

/// A heap entry ordering run heads by the sort key. The `run_idx` breaks ties
/// deterministically so the merge is stable and total.
struct HeapEntry<T, C> {
    row: T,
    run_idx: usize,
    order: C,
}

impl<T: SpillRow, C: SpillOrder<T>> PartialEq for HeapEntry<T, C> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl<T: SpillRow, C: SpillOrder<T>> Eq for HeapEntry<T, C> {}
impl<T: SpillRow, C: SpillOrder<T>> PartialOrd for HeapEntry<T, C> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<T: SpillRow, C: SpillOrder<T>> Ord for HeapEntry<T, C> {
    fn cmp(&self, other: &Self) -> Ordering {
        // `BinaryHeap` is a max-heap; we want the SMALLEST key on top, so invert
        // the key comparison. Ties fall back to run_idx (also inverted) so the
        // total order is deterministic and stable across runs.
        self.order
            .compare(&self.row, &other.row)
            .then(self.run_idx.cmp(&other.run_idx))
            .reverse()
    }
}

/// Bounded k-way merge of sorted run files.
///
/// The heap holds at most one entry per run, so peak memory is
/// O(number_of_runs), independent of the total number of rows.
pub struct KWayMerge<T = Row, C = RowOrder> {
    cursors: Vec<RunCursor>,
    heap: BinaryHeap<HeapEntry<T, C>>,
    order: C,
}

impl<T: SpillRow, C: SpillOrder<T>> KWayMerge<T, C> {
    fn open(runs: &[PathBuf], order: C) -> Result<Self> {
        let mut cursors = Vec::with_capacity(runs.len());
        let mut heap = BinaryHeap::with_capacity(runs.len());
        for (run_idx, path) in runs.iter().enumerate() {
            let file = File::open(path).map_err(|e| {
                io_error(format!("external sort: open run {}: {e}", path.display()))
            })?;
            let mut reader = BufReader::new(file);
            if let Some(row) = read_row(&mut reader)? {
                heap.push(HeapEntry {
                    row,
                    run_idx,
                    order: order.clone(),
                });
            }
            // Keep a cursor slot per run for index alignment. An empty run's
            // slot is simply never refilled (nothing was pushed for it).
            cursors.push(RunCursor { reader });
        }
        Ok(Self {
            cursors,
            heap,
            order,
        })
    }

    /// Emit the next row in sorted order, or `Ok(None)` when all runs drain.
    fn next_row(&mut self) -> Result<Option<T>> {
        let Some(top) = self.heap.pop() else {
            return Ok(None);
        };
        let run_idx = top.run_idx;
        // Refill this run's slot with its next row before returning `top.row`,
        // so exactly one in-flight row per run is held.
        let cursor = &mut self.cursors[run_idx];
        if let Some(next) = read_row(&mut cursor.reader)? {
            self.heap.push(HeapEntry {
                row: next,
                run_idx,
                order: self.order.clone(),
            });
        }
        Ok(Some(top.row))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jsonb_payload_counts_its_cell_bytes() {
        use ferrosa_jsonb::{parse_text, JsonbValue, Limits, LimitsConfig};
        let limits = Limits::from_config_with_env(&LimitsConfig::default(), &|_| None, 64 << 20)
            .expect("default limits");
        let text = format!("[\"{}\"]", "x".repeat(1000));
        let enc = parse_text(text.as_bytes(), &limits).expect("valid json");
        let j = JsonbValue::from_encoded(enc).expect("valid cell");
        let len = j.as_bytes().len();
        let v = CqlValue::Jsonb(j);
        assert!(len > 1000);
        assert_eq!(cql_value_heap_bytes(&v), len);
        let row: Row = vec![Some(v)];
        assert!(row_retained_bytes(&row) > 1000);
    }

    /// A UDT owns its fields' payloads. Counting it as 0 let an ORDER BY over
    /// rows of large UDTs accumulate without ever reaching the spill
    /// threshold — the unbounded in-memory sort this module exists to prevent.
    #[test]
    fn udt_payload_counts_its_fields() {
        let big = "x".repeat(10_000);
        let udt = CqlValue::Udt(vec![
            ("name".to_string(), Some(CqlValue::Text(big.into()))),
            (
                "tags".to_string(),
                Some(CqlValue::Blob(vec![0; 5_000].into())),
            ),
            ("gone".to_string(), None),
        ]);
        let bytes = cql_value_heap_bytes(&udt);
        assert!(
            bytes >= 15_000,
            "a UDT holding 15,000 payload bytes accounted as {bytes}"
        );
        // Nested: a list of UDTs accounts each element's fields.
        let list = CqlValue::List(vec![udt.clone(), udt]);
        assert!(cql_value_heap_bytes(&list) >= 30_000);
    }

    /// Arbitrary-precision numbers own a heap buffer proportional to their
    /// magnitude; a 10,000-digit varint is several KiB, not 0.
    #[test]
    fn varint_and_decimal_payload_counts_their_magnitude() {
        let huge: num_bigint::BigInt = "9".repeat(10_000).parse().expect("decimal digits");
        let varint = cql_value_heap_bytes(&CqlValue::Varint(huge.clone()));
        assert!(
            varint >= 4_000,
            "a 10,000-digit varint accounted as {varint}"
        );
        let decimal = cql_value_heap_bytes(&CqlValue::Decimal {
            scale: 2,
            unscaled: huge,
        });
        assert!(
            decimal >= 4_000,
            "a 10,000-digit decimal accounted as {decimal}"
        );
    }

    /// `retained_bytes` counts what a buffered row keeps allocated, not its
    /// logical length: spare collection capacity and the slot capacity of the
    /// row itself are resident while the row waits in a spill buffer.
    #[test]
    fn retained_bytes_counts_spare_capacity_not_just_length() {
        let mut items = Vec::with_capacity(1_000);
        items.push(CqlValue::Int(1));
        let list = CqlValue::List(items);
        assert!(
            cql_value_heap_bytes(&list) >= 1_000 * std::mem::size_of::<CqlValue>(),
            "a one-element list with room for 1,000 retains 1,000 slots"
        );
        let mut row: Row = Vec::with_capacity(64);
        row.push(Some(CqlValue::Int(1)));
        assert!(row_retained_bytes(&row) >= 64 * std::mem::size_of::<Option<CqlValue>>());
    }

    #[test]
    fn no_wildcard_default_for_new_variant() {
        // Variable-length payloads are counted; a large document-like value
        // must never account as 0 bytes (jsonb hazard H3, FM-18).
        assert_eq!(cql_value_heap_bytes(&CqlValue::Text("abcd".into())), 4);
        assert_eq!(cql_value_heap_bytes(&CqlValue::Ascii("ab".into())), 2);
        assert!(cql_value_heap_bytes(&CqlValue::Blob(vec![0; 9].into())) >= 9);
        assert_eq!(cql_value_heap_bytes(&CqlValue::Vector(vec![0; 3])), 12);
        assert!(cql_value_heap_bytes(&CqlValue::List(vec![CqlValue::Text("x".into())])) > 1);
        assert!(cql_value_heap_bytes(&CqlValue::Set(vec![CqlValue::Int(1)])) > 0);
        assert!(
            cql_value_heap_bytes(&CqlValue::Map(vec![(CqlValue::Int(1), CqlValue::Int(2))])) > 0
        );
        assert!(cql_value_heap_bytes(&CqlValue::Tuple(vec![Some(CqlValue::Int(1))])) > 0);
        // Fixed-size variants own no heap payload.
        assert_eq!(cql_value_heap_bytes(&CqlValue::Int(1)), 0);
        assert_eq!(cql_value_heap_bytes(&CqlValue::Null), 0);
    }

    fn irow(v: i64) -> Row {
        vec![Some(CqlValue::Bigint(v))]
    }

    fn ival(r: &Row) -> i64 {
        match r[0] {
            Some(CqlValue::Bigint(n)) => n,
            _ => panic!("expected bigint row"),
        }
    }

    #[test]
    fn in_memory_when_under_threshold() {
        let dir = tempfile::tempdir().unwrap();
        let order = RowOrder::new(vec![(0, true)]);
        // Huge threshold → never spills.
        let mut s = ExternalSorter::new(dir.path(), order, u64::MAX);
        for v in [5i64, 1, 3, 2, 4] {
            s.push(irow(v)).unwrap();
        }
        assert!(!s.spilled());
        let out: Vec<i64> = s.finish().unwrap().map(|r| ival(&r.unwrap())).collect();
        assert_eq!(out, vec![1, 2, 3, 4, 5]);
    }

    /// PR #651 review: with a one-row floor, a sorter starved by another that
    /// holds the pool spilled a one-row run on EVERY push. It now buffers up to
    /// its floor first.
    #[test]
    fn a_sorter_starved_by_another_does_not_write_a_run_per_row() {
        let row_bytes = row_retained_bytes(&irow(0)) as u64;
        let pool = SpillPool::new("test", row_bytes * 10);
        let order = RowOrder::new(vec![(0, true)]);
        let (hog_dir, starved_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut hog =
            ExternalSorter::with_pool(hog_dir.path(), order.clone(), 1 << 30, Arc::clone(&pool));
        let mut v = 0;
        while pool.used() < pool.limit() {
            hog.push(irow(v)).unwrap();
            v += 1;
        }
        let mut starved =
            ExternalSorter::with_pool(starved_dir.path(), order, 1 << 30, Arc::clone(&pool));
        for v in (0..100).rev() {
            starved.push(irow(v)).unwrap();
        }
        assert_eq!(
            starved.run_count(),
            0,
            "100 small rows fit the starved sorter's floor; it wrote {} runs",
            starved.run_count()
        );
        let out: Vec<i64> = starved
            .finish()
            .unwrap()
            .map(|r| ival(&r.unwrap()))
            .collect();
        assert_eq!(out, (0..100).collect::<Vec<_>>());
    }

    /// Streaming audit, `Streaming.per_operator_thresholds_multiply`: every
    /// operator used to receive the whole process threshold, so three of them
    /// held three thresholds. Each sorter here is handed the full pool size as
    /// its OWN threshold — exactly the shipped shape — and together they must
    /// still stay within one pool plus each operator's floor and one row.
    #[test]
    fn concurrent_sorters_share_one_pool_instead_of_one_threshold_each() {
        let row_bytes = row_retained_bytes(&irow(0)) as u64;
        let limit = row_bytes * 10;
        let pool = SpillPool::new("test", limit);
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let order = RowOrder::new(vec![(0, true)]);
        let mut sorters: Vec<_> = dirs
            .iter()
            .map(|d| {
                ExternalSorter::with_pool(d.path(), order.clone(), limit, Arc::clone(&pool))
                    .with_floor(row_bytes)
            })
            .collect();
        let mut peak = 0;
        for v in 0..30i64 {
            for i in 0..sorters.len() {
                sorters[i].push(irow(29 - v)).unwrap();
                // What the sorters really hold, not what they claim to the pool.
                let resident: u64 = sorters.iter().map(|s| s.buffered_bytes()).sum();
                peak = peak.max(resident);
                assert_eq!(pool.used(), resident, "the pool charge is the resident set");
            }
        }
        // The documented bound: limit + live operators × (floor + one row).
        assert!(
            peak <= limit + 3 * (row_bytes + row_bytes),
            "three sorters held {peak} bytes against a {limit}-byte pool"
        );
        assert!(
            sorters.iter().any(|s| s.spilled()),
            "the shared pool must force a spill before any single threshold is reached"
        );
        for s in sorters {
            let out: Vec<i64> = s.finish().unwrap().map(|r| ival(&r.unwrap())).collect();
            assert_eq!(out, (0..30).collect::<Vec<_>>());
        }
        assert_eq!(
            pool.used(),
            0,
            "every charge is returned once the results drop"
        );
    }

    /// An un-spilled result still holds its rows while a consumer reads it, so
    /// its charge must live as long as the rows do — and parking it on disk
    /// returns the charge.
    #[test]
    fn an_in_memory_result_keeps_its_charge_until_parked_or_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let pool = SpillPool::new("test", u64::MAX / 2);
        let order = RowOrder::new(vec![(0, true)]);
        let mut s =
            ExternalSorter::with_pool(dir.path(), order.clone(), u64::MAX, Arc::clone(&pool));
        for v in [3i64, 1, 2] {
            s.push(irow(v)).unwrap();
        }
        let held = pool.used();
        assert!(held > 0);
        let rows = s.finish().unwrap();
        assert_eq!(
            pool.used(),
            held,
            "finishing in memory must not return the charge early"
        );
        let rows = rows.into_disk_backed(dir.path(), order).unwrap();
        assert_eq!(pool.used(), 0, "a parked result holds no pool bytes");
        drop(rows);
    }

    /// Parking an in-memory result moves its REMAINING rows to disk, in order,
    /// and keeps nothing on the heap but the merge head.
    #[test]
    fn into_disk_backed_keeps_the_remaining_rows_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let order = RowOrder::new(vec![(0, true)]);
        let mut s = ExternalSorter::new(dir.path(), order.clone(), u64::MAX);
        for v in [5i64, 1, 3, 2, 4] {
            s.push(irow(v)).unwrap();
        }
        let mut rows = s.finish().unwrap();
        assert!(!rows.is_disk_backed());
        assert_eq!(ival(&rows.next().unwrap().unwrap()), 1);
        let rows = rows.into_disk_backed(dir.path(), order.clone()).unwrap();
        assert!(rows.is_disk_backed());
        let out: Vec<i64> = rows.map(|r| ival(&r.unwrap())).collect();
        assert_eq!(out, vec![2, 3, 4, 5]);
        // A second park into the same directory must not overwrite the first.
        let mut again = ExternalSorter::new(dir.path(), order.clone(), u64::MAX);
        again.push(irow(1)).unwrap();
        assert!(again
            .finish()
            .unwrap()
            .into_disk_backed(dir.path(), order)
            .is_err());
    }

    #[test]
    fn spills_and_merges_ascending() {
        let dir = tempfile::tempdir().unwrap();
        let order = RowOrder::new(vec![(0, true)]);
        // Tiny threshold forces a spill roughly every row.
        let mut s = ExternalSorter::new(dir.path(), order, 1);
        let input = [9i64, 3, 7, 1, 8, 2, 6, 0, 5, 4];
        for v in input {
            s.push(irow(v)).unwrap();
        }
        assert!(s.spilled(), "tiny threshold must spill");
        assert!(s.run_count() >= 2, "expected multiple runs");
        let out: Vec<i64> = s.finish().unwrap().map(|r| ival(&r.unwrap())).collect();
        assert_eq!(out, vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    }

    #[test]
    fn spills_and_merges_descending() {
        let dir = tempfile::tempdir().unwrap();
        let order = RowOrder::new(vec![(0, false)]);
        let mut s = ExternalSorter::new(dir.path(), order, 1);
        for v in [3i64, 1, 4, 1, 5, 9, 2, 6] {
            s.push(irow(v)).unwrap();
        }
        assert!(s.spilled());
        let out: Vec<i64> = s.finish().unwrap().map(|r| ival(&r.unwrap())).collect();
        assert_eq!(out, vec![9, 6, 5, 4, 3, 2, 1, 1]);
    }

    /// The point of the generic-ification (t_4ce82a3e): a FOREIGN row type with
    /// its OWN comparator reuses the spill/merge machinery and gets that
    /// comparator's ordering — not `CqlValue`'s. Models the graph executor's
    /// `Vec<serde_json::Value>` rows and its `compare_json_values` semantics,
    /// where mixed types compare Equal (which `CqlValue::Ord` would not do).
    #[test]
    fn foreign_row_type_spills_and_merges_with_its_own_comparator() {
        type JsonRow = Vec<serde_json::Value>;

        impl SpillRow for JsonRow {
            fn retained_bytes(&self) -> usize {
                self.capacity() * std::mem::size_of::<serde_json::Value>()
            }
        }

        #[derive(Clone)]
        struct JsonAsc;
        impl SpillOrder<JsonRow> for JsonAsc {
            fn compare(&self, a: &JsonRow, b: &JsonRow) -> Ordering {
                match (a.first(), b.first()) {
                    (Some(serde_json::Value::Number(x)), Some(serde_json::Value::Number(y))) => x
                        .as_f64()
                        .unwrap_or(0.0)
                        .partial_cmp(&y.as_f64().unwrap_or(0.0))
                        .unwrap_or(Ordering::Equal),
                    // Graph semantics: anything else is Equal.
                    _ => Ordering::Equal,
                }
            }
        }

        let dir = tempfile::tempdir().unwrap();
        // Threshold of 1 byte forces a spill on every push, so the merge path
        // (not the in-memory fast path) is what is exercised.
        let mut sorter: ExternalSorter<JsonRow, JsonAsc> =
            ExternalSorter::new(dir.path(), JsonAsc, 1);
        for n in [5i64, 1, 4, 2, 3] {
            sorter.push(vec![serde_json::json!(n)]).unwrap();
        }
        assert!(sorter.spilled(), "threshold 1 must force spilling");

        let sorted: Vec<JsonRow> = sorter.finish().unwrap().collect::<Result<_>>().unwrap();
        let got: Vec<i64> = sorted
            .iter()
            .map(|r| r[0].as_i64().expect("number"))
            .collect();
        assert_eq!(
            got,
            vec![1, 2, 3, 4, 5],
            "foreign comparator must order the merge"
        );
    }

    #[test]
    fn nulls_sort_first_ascending() {
        let dir = tempfile::tempdir().unwrap();
        let order = RowOrder::new(vec![(0, true)]);
        let mut s = ExternalSorter::new(dir.path(), order, 1);
        s.push(vec![Some(CqlValue::Bigint(2))]).unwrap();
        s.push(vec![None]).unwrap();
        s.push(vec![Some(CqlValue::Bigint(1))]).unwrap();
        let out: Vec<Option<i64>> = s
            .finish()
            .unwrap()
            .map(|r| {
                r.unwrap()[0].as_ref().map(|v| match v {
                    CqlValue::Bigint(n) => *n,
                    _ => panic!(),
                })
            })
            .collect();
        assert_eq!(out, vec![None, Some(1), Some(2)]);
    }

    #[test]
    fn multi_column_order() {
        let dir = tempfile::tempdir().unwrap();
        // Sort by col0 asc, then col1 desc.
        let order = RowOrder::new(vec![(0, true), (1, false)]);
        let mk = |a: i64, b: i64| vec![Some(CqlValue::Bigint(a)), Some(CqlValue::Bigint(b))];
        let mut s = ExternalSorter::new(dir.path(), order, 1);
        for (a, b) in [(1, 1), (1, 3), (2, 5), (1, 2), (2, 4)] {
            s.push(mk(a, b)).unwrap();
        }
        let out: Vec<(i64, i64)> = s
            .finish()
            .unwrap()
            .map(|r| {
                let row = r.unwrap();
                let g = |i: usize| match row[i] {
                    Some(CqlValue::Bigint(n)) => n,
                    _ => panic!(),
                };
                (g(0), g(1))
            })
            .collect();
        assert_eq!(out, vec![(1, 3), (1, 2), (1, 1), (2, 5), (2, 4)]);
    }

    #[test]
    fn empty_input_yields_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let order = RowOrder::new(vec![(0, true)]);
        let s = ExternalSorter::new(dir.path(), order, 1);
        let out: Vec<Row> = s.finish().unwrap().map(|r| r.unwrap()).collect();
        assert!(out.is_empty());
    }

    #[test]
    fn truncated_run_fails_loud() {
        // A run file cut off mid-record must error, not silently stop early.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run-00000000.bin");
        // Claim 100 bytes but write only 3 → truncated.
        let mut f = File::create(&path).unwrap();
        f.write_all(&100u32.to_le_bytes()).unwrap();
        f.write_all(&[1, 2, 3]).unwrap();
        drop(f);
        let mut r = BufReader::new(File::open(&path).unwrap());
        // `read_row` is generic over the row type now; this test exercises the
        // CQL row, so name it explicitly.
        let err = read_row::<_, Row>(&mut r).unwrap_err();
        assert!(
            format!("{err}").contains("truncated"),
            "expected truncated-run error, got {err}"
        );
    }

    /// A run whose length prefix is corrupt must be refused before its claimed
    /// length is allocated: `u32::MAX` would otherwise reserve 4 GiB for a record
    /// that is three bytes long.
    #[test]
    fn a_corrupt_length_prefix_is_refused_without_allocating_it() {
        let mut encoded = u32::MAX.to_le_bytes().to_vec();
        encoded.extend_from_slice(&[1, 2, 3]);
        let err = read_row::<_, Row>(&mut encoded.as_slice()).unwrap_err();
        assert!(
            format!("{err}").contains("exceeds the largest spill record"),
            "expected the length to be refused, got {err}"
        );
    }

    /// Slow tests: excluded from PR CI (`--skip ::slow::`), compiled under
    /// `--all-features` but only run by `nightly-slow-tests.yml`. See the
    /// `slow-tests` feature in Cargo.toml.
    #[cfg(feature = "slow-tests")]
    mod slow {
        use super::*;

        /// Sort `rows` fully in memory (used as the reference for the
        /// randomized spill/merge comparison below).
        fn sort_in_memory(mut rows: Vec<Row>, order: &RowOrder) -> Vec<Row> {
            rows.sort_by(|a, b| order.compare(a, b));
            rows
        }

        /// Tiny deterministic LCG so this unit test needs no `rand` dependency.
        /// (The full property test with `rand`/`proptest` lives in `ferrosa-cql`.)
        struct Lcg(u64);
        impl Lcg {
            fn next_u64(&mut self) -> u64 {
                self.0 = self
                    .0
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                self.0
            }
            fn range(&mut self, lo: i64, hi: i64) -> i64 {
                let span = (hi - lo) as u64;
                lo + (self.next_u64() % span) as i64
            }
        }

        #[test]
        fn spilled_result_equals_in_memory_reference_randomized() {
            let mut rng = Lcg(0xF355_0A5A);
            let order = RowOrder::new(vec![(0, true)]);
            for trial in 0..20 {
                let n = rng.range(0, 2_000) as usize;
                let rows: Vec<Row> = (0..n).map(|_| irow(rng.range(-1_000, 1_000))).collect();

                let reference = sort_in_memory(rows.clone(), &order);

                let dir = tempfile::tempdir().unwrap();
                let mut s = ExternalSorter::new(dir.path(), order.clone(), 64);
                for r in rows {
                    s.push(r).unwrap();
                }
                let got: Vec<Row> = s.finish().unwrap().map(|r| r.unwrap()).collect();

                assert_eq!(
                    got.len(),
                    reference.len(),
                    "trial {trial}: length differs (n={n})"
                );
                let got_vals: Vec<i64> = got.iter().map(ival).collect();
                let ref_vals: Vec<i64> = reference.iter().map(ival).collect();
                assert_eq!(
                    got_vals, ref_vals,
                    "trial {trial}: spilled order != in-memory reference (n={n})"
                );
            }
        }

        #[test]
        fn cascade_merge_over_many_runs_stays_correct() {
            // Force FAR more than MERGE_FANIN runs (threshold=1 → ~1 run per row) so
            // finish() must cascade-merge across multiple passes. The result must
            // still be a total, correct order with no loss/dup.
            let dir = tempfile::tempdir().unwrap();
            let order = RowOrder::new(vec![(0, true)]);
            let mut s = ExternalSorter::new(dir.path(), order.clone(), 1);
            let mut rng = Lcg(0xABCD_1234);
            let n = 5_000; // >> MERGE_FANIN (64) → guaranteed multi-pass cascade
            let mut expected: Vec<i64> = Vec::with_capacity(n);
            for _ in 0..n {
                let v = rng.range(-50_000, 50_000);
                expected.push(v);
                s.push(irow(v)).unwrap();
            }
            assert!(s.run_count() > MERGE_FANIN, "must exceed the merge fan-in");
            expected.sort_unstable();
            let got: Vec<i64> = s.finish().unwrap().map(|r| ival(&r.unwrap())).collect();
            assert_eq!(got.len(), expected.len(), "no rows lost or duplicated");
            assert_eq!(
                got, expected,
                "cascade merge must be totally correctly ordered"
            );
        }
    }
}

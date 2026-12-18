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

//! Module: name the columns that a row's cell ordinals stand for, so a row can
//! be read by a holder of a different version of the table's schema.
//! Correctness: a cell is only ever renumbered to a column with the same name,
//! kind (static or regular) and type; every other outcome is reported to the
//! caller, never guessed. Equal layouts encode to equal bytes.
//! Last revised: 2026-12-16
//! Last changed: Added for rows that cross nodes (t_91e466cd).
//!
//! Cells use the flat ordinal space of [`crate::ordinal_space`]. `ALTER TABLE`
//! re-sorts columns, so an ordinal means nothing without the schema it was
//! taken from. [`ColumnLayout`] is the part of the schema that gives it
//! meaning. Design: `ferrosa-cluster/specs/row-column-layout.md`.
//!
//! # Trailer format
//!
//! ```text
//! magic:[u8;8] | body_len:u32 | static_count:u16 | regular_count:u16
//!   | (name_len:u16 | name | type_hash:u64)*
//! ```
//!
//! Big-endian. It follows a complete message body, whose decoder says where
//! the trailer starts. Never look for the magic from the end of a message: a
//! user value may hold the same bytes.

use std::sync::Arc;

use bytes::Bytes;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};
use ferrosa_common::CellValue;
use ferrosa_sstable::types::{Partition, Row};

const MAGIC: [u8; 8] = *b"\xF5FRCLAY\x01";
const HEADER_LEN: usize = MAGIC.len() + 4;
/// Every type name carries this prefix or none does, depending on where the
/// schema came from; it says nothing about the type.
const MARSHAL_PREFIX: &str = "org.apache.cassandra.db.marshal.";

/// Why a layout could not be read, or a cell could not be renumbered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LayoutError {
    /// The bytes after a message body are not exactly one layout.
    Malformed(&'static str),
    /// The schema has more columns, or a longer column name, than fits.
    TooLarge(&'static str),
    /// A cell's ordinal is not in the layout it was said to use.
    OutOfRange { ordinal: u16, columns: usize },
    /// The receiving layout has no such column.
    UnknownColumn(Arc<str>),
    /// The receiving layout has the name with another type or kind.
    Conflict(Arc<str>),
}

impl std::fmt::Display for LayoutError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Malformed(why) => write!(f, "malformed column layout: {why}"),
            Self::TooLarge(why) => write!(f, "the columns do not fit a column layout: {why}"),
            Self::OutOfRange { ordinal, columns } => write!(
                f,
                "cell ordinal {ordinal} is outside its own layout of {columns} column(s)"
            ),
            Self::UnknownColumn(name) => {
                write!(f, "column {name:?} is not in the receiving schema")
            }
            Self::Conflict(name) => write!(
                f,
                "column {name:?} has another type or kind in the receiving schema"
            ),
        }
    }
}

impl std::error::Error for LayoutError {}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LayoutColumn {
    name: Arc<str>,
    type_hash: u64,
}

/// A table's columns in flat-ordinal order.
#[derive(Debug, Clone)]
pub struct ColumnLayout {
    /// Local planning metadata for hints. Excluded from column equivalence
    /// and the network layout trailer. A decoded trailer has no trusted id.
    pub table_uuid: Option<uuid::Uuid>,
    columns: Box<[LayoutColumn]>,
    static_count: usize,
    encoded: Bytes,
}

impl PartialEq for ColumnLayout {
    fn eq(&self, other: &Self) -> bool {
        self.encoded == other.encoded
    }
}
impl Eq for ColumnLayout {}

/// A row and the columns its cells are numbered by. A write carries both from
/// the planner to storage: a row alone does not say which columns it means once
/// an `ALTER` has run.
#[derive(Debug, Clone)]
pub struct PlannedRow {
    pub row: Arc<Row>,
    pub columns: Arc<ColumnLayout>,
}

impl PlannedRow {
    pub fn new(row: Arc<Row>, columns: Arc<ColumnLayout>) -> Self {
        Self { row, columns }
    }

    /// A row tombstone, or any other row without cells.
    pub fn without_cells(row: Row) -> Self {
        debug_assert!(row.cells.is_empty(), "a cell needs its column layout");
        Self::new(Arc::new(row), ColumnLayout::of_no_columns())
    }
}

/// A partition read from storage and the columns its cells are numbered by.
/// The schema registry changes before storage does, so a reader that decodes by
/// the registry's columns asks for them by name.
#[derive(Debug, Clone)]
pub struct ReadPartition {
    pub partition: Partition,
    pub columns: Arc<ColumnLayout>,
}

impl ReadPartition {
    /// The partition with its cells numbered by `wanted`. A cell of a column
    /// `wanted` lacks is left out: the reader's schema has no such column.
    pub fn numbered_by(self, wanted: &ColumnLayout) -> ferrosa_common::Result<Partition> {
        let mut partition = self.partition;
        self.columns
            .mapping_to(wanted)
            .map_partition(&mut partition, UnknownColumn::Omit)
            .map_err(|e| ferrosa_common::Error::InvalidData(format!("a stored row: {e}")))?;
        Ok(partition)
    }
}

/// What to do with a cell whose column the receiving layout does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnknownColumn {
    /// Fail: the caller must not lose the cell.
    Refuse,
    /// Leave the cell out and count it: the receiver never asked for it.
    Omit,
}

impl ColumnLayout {
    pub fn from_schema(schema: &TableSchema) -> Result<Self, LayoutError> {
        let mut layout = Self::from_columns(&schema.static_columns, &schema.regular_columns)?;
        layout.table_uuid = schema
            .extensions
            .get(ferrosa_schema::TABLE_ID_EXTENSION)
            .and_then(|value| value.parse().ok());
        Ok(layout)
    }

    /// The columns a statement planned from `table` numbers its cells by. Take
    /// it from the same snapshot as the ordinals.
    pub fn for_table(
        table: &ferrosa_schema::metadata::table::TableMetadata,
    ) -> ferrosa_common::Result<Arc<Self>> {
        let (statics, regulars) = table.storage_columns();
        Self::from_columns(&statics, &regulars)
            .map(|mut layout| {
                layout.table_uuid = Some(table.id);
                Arc::new(layout)
            })
            .map_err(|e| {
                ferrosa_common::Error::InvalidData(format!(
                    "{}.{}: {e}",
                    table.keyspace, table.name
                ))
            })
    }

    /// The layout of a row without cells, such as a row tombstone: there is no
    /// ordinal to explain, so it fits every version of every table.
    pub fn of_no_columns() -> Arc<Self> {
        static NONE: std::sync::LazyLock<Arc<ColumnLayout>> = std::sync::LazyLock::new(|| {
            let none = ColumnLayout::from_columns(&[], &[]);
            Arc::new(none.expect("no columns fit a layout"))
        });
        Arc::clone(&NONE)
    }

    /// The ordinal of `name` in this layout.
    pub fn ordinal(&self, name: &str) -> Option<u16> {
        let at = self.columns.iter().position(|c| &*c.name == name)?;
        u16::try_from(at).ok()
    }

    pub(crate) fn from_columns(
        statics: &[ColumnDefinition],
        regulars: &[ColumnDefinition],
    ) -> Result<Self, LayoutError> {
        let column = |c: &ColumnDefinition| LayoutColumn {
            name: Arc::from(c.name.as_str()),
            type_hash: type_hash(&c.type_name),
        };
        let columns: Box<[LayoutColumn]> = statics.iter().chain(regulars).map(column).collect();
        let encoded = encode(&columns, statics.len())?;
        Ok(Self {
            table_uuid: None,
            columns,
            static_count: statics.len(),
            encoded,
        })
    }

    /// The trailer bytes. Cloning them copies nothing.
    pub fn encoded(&self) -> &Bytes {
        &self.encoded
    }

    pub fn len(&self) -> usize {
        self.columns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    /// Read what follows a message body: nothing (`None`, an older sender), or
    /// exactly one layout.
    pub fn from_trailer(rest: &[u8]) -> Result<Option<Self>, LayoutError> {
        if rest.is_empty() {
            return Ok(None);
        }
        decode(rest).map(Some)
    }

    /// How cells numbered by `self` are numbered in `target`.
    pub fn mapping_to(&self, target: &ColumnLayout) -> LayoutMapping {
        if self == target {
            return LayoutMapping { targets: None };
        }
        let by_name: std::collections::HashMap<&str, (usize, &LayoutColumn)> = target
            .columns
            .iter()
            .enumerate()
            .map(|(at, column)| (&*column.name, (at, column)))
            .collect();
        let targets = self
            .columns
            .iter()
            .enumerate()
            .map(|(at, column)| match by_name.get(&*column.name) {
                None => Target::Unknown(Arc::clone(&column.name)),
                Some((to, found))
                    if found.type_hash == column.type_hash
                        && (*to < target.static_count) == (at < self.static_count) =>
                {
                    // `encode` refused a layout with more than `u16::MAX` columns.
                    Target::Ordinal(*to as u16)
                }
                Some(_) => Target::Conflict(Arc::clone(&column.name)),
            })
            .collect();
        LayoutMapping {
            targets: Some(targets),
        }
    }
}

#[derive(Debug, Clone)]
enum Target {
    Ordinal(u16),
    Unknown(Arc<str>),
    Conflict(Arc<str>),
}

/// The renumbering from one layout to another. Built once per request or
/// message, then applied to every row.
#[derive(Debug, Clone)]
pub struct LayoutMapping {
    /// `None` when the layouts are equal.
    targets: Option<Box<[Target]>>,
}

impl LayoutMapping {
    /// Keep every ordinal: both sides number their columns alike.
    pub const fn identity() -> Self {
        Self { targets: None }
    }

    pub fn is_identity(&self) -> bool {
        self.targets.is_none()
    }

    /// Whether every column of the sending layout has a place in the target.
    pub fn knows_every_column(&self) -> bool {
        self.targets
            .iter()
            .flatten()
            .all(|target| matches!(target, Target::Ordinal(_)))
    }

    /// Whether every cell keeps its ordinal, as it does when an `ALTER` added
    /// a column after it. A row without cells always does.
    pub fn keeps_every_ordinal(&self, cells: &[(u16, CellValue)]) -> bool {
        cells.iter().all(|(ordinal, _)| {
            matches!(self.target(*ordinal, UnknownColumn::Refuse), Ok(Some(to)) if to == *ordinal)
        })
    }

    /// The target ordinal, or `None` for a cell to leave out.
    fn target(&self, ordinal: u16, unknown: UnknownColumn) -> Result<Option<u16>, LayoutError> {
        let Some(targets) = &self.targets else {
            return Ok(Some(ordinal));
        };
        match targets.get(usize::from(ordinal)) {
            Some(Target::Ordinal(to)) => Ok(Some(*to)),
            Some(Target::Conflict(name)) => Err(LayoutError::Conflict(Arc::clone(name))),
            Some(Target::Unknown(name)) => match unknown {
                UnknownColumn::Refuse => Err(LayoutError::UnknownColumn(Arc::clone(name))),
                UnknownColumn::Omit => Ok(None),
            },
            None => Err(LayoutError::OutOfRange {
                ordinal,
                columns: targets.len(),
            }),
        }
    }

    fn check(&self, cells: &[(u16, CellValue)], unknown: UnknownColumn) -> Result<(), LayoutError> {
        for (ordinal, _) in cells {
            self.target(*ordinal, unknown)?;
        }
        Ok(())
    }

    /// Renumber cells that passed [`Self::check`].
    fn apply(&self, cells: &mut Vec<(u16, CellValue)>, unknown: UnknownColumn) -> usize {
        let before = cells.len();
        cells.retain_mut(|(ordinal, _)| match self.target(*ordinal, unknown) {
            Ok(Some(to)) => {
                *ordinal = to;
                true
            }
            // `check` returned every error before any cell changed.
            Ok(None) | Err(_) => false,
        });
        // Stable: the cells of one complex column keep their path order.
        cells.sort_by_key(|(ordinal, _)| *ordinal);
        before - cells.len()
    }

    /// Renumber `cells`, keeping them sorted by ordinal. Returns how many were
    /// left out. On error `cells` is unchanged.
    pub fn map_cells(
        &self,
        cells: &mut Vec<(u16, CellValue)>,
        unknown: UnknownColumn,
    ) -> Result<usize, LayoutError> {
        if self.is_identity() {
            return Ok(0);
        }
        self.check(cells, unknown)?;
        Ok(self.apply(cells, unknown))
    }

    /// [`Self::map_cells`] of every row, returning the cells left out. On
    /// error no row is changed. A row with a moved cell is copied if another
    /// holder shares it; every other row stays shared.
    pub fn map_rows(
        &self,
        rows: &mut [Arc<Row>],
        unknown: UnknownColumn,
    ) -> Result<usize, LayoutError> {
        if self.is_identity() {
            return Ok(0);
        }
        for row in rows.iter() {
            self.check(&row.cells, unknown)?;
        }
        let mut omitted = 0;
        for row in rows
            .iter_mut()
            .filter(|row| !self.keeps_every_ordinal(&row.cells))
        {
            omitted += self.apply(&mut Arc::make_mut(row).cells, unknown);
        }
        Ok(omitted)
    }

    /// [`Self::map_cells`] of a partition's static row and rows. On error the
    /// partition is unchanged.
    pub fn map_partition(
        &self,
        partition: &mut Partition,
        unknown: UnknownColumn,
    ) -> Result<usize, LayoutError> {
        if self.is_identity() {
            return Ok(0);
        }
        self.check_partition(partition, unknown)?;
        let mut omitted = match &mut partition.static_row {
            Some(row) => self.apply(&mut row.cells, unknown),
            None => 0,
        };
        omitted += self.map_rows(&mut partition.rows, unknown)?;
        Ok(omitted)
    }

    /// Whether [`Self::map_partition`] would succeed.
    pub fn check_partition(
        &self,
        partition: &Partition,
        unknown: UnknownColumn,
    ) -> Result<(), LayoutError> {
        if self.is_identity() {
            return Ok(());
        }
        let rows = partition.rows.iter().map(|row| &**row);
        for row in partition.static_row.iter().chain(rows) {
            self.check(&row.cells, unknown)?;
        }
        Ok(())
    }

    /// Renumber a projection. A column the target lacks is left out: it holds
    /// no cell there. A conflict is an error.
    pub fn map_projection(&self, wanted: &[u16]) -> Result<Vec<u16>, LayoutError> {
        let mut mapped = Vec::with_capacity(wanted.len());
        for ordinal in wanted {
            mapped.extend(self.target(*ordinal, UnknownColumn::Omit)?);
        }
        mapped.sort_unstable();
        Ok(mapped)
    }
}

fn type_hash(type_name: &str) -> u64 {
    let bare = type_name.replace(MARSHAL_PREFIX, "");
    ferrosa_common::murmur3::hash3_x64_128(bare.as_bytes(), 0).0 as u64
}

fn encode(columns: &[LayoutColumn], static_count: usize) -> Result<Bytes, LayoutError> {
    const TOO_MANY: LayoutError = LayoutError::TooLarge("more than 65535 columns");
    u16::try_from(columns.len()).map_err(|_| TOO_MANY)?;
    let statics = u16::try_from(static_count).map_err(|_| TOO_MANY)?;
    let regulars = u16::try_from(columns.len() - static_count).map_err(|_| TOO_MANY)?;
    let body: usize = 4 + columns.iter().map(|c| 10 + c.name.len()).sum::<usize>();
    let body_len = u32::try_from(body).map_err(|_| LayoutError::TooLarge("over 4 GiB"))?;
    let mut out = Vec::with_capacity(HEADER_LEN + body);
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&body_len.to_be_bytes());
    out.extend_from_slice(&statics.to_be_bytes());
    out.extend_from_slice(&regulars.to_be_bytes());
    for column in columns {
        let len = u16::try_from(column.name.len())
            .map_err(|_| LayoutError::TooLarge("a column name over 65535 bytes"))?;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(column.name.as_bytes());
        out.extend_from_slice(&column.type_hash.to_be_bytes());
    }
    Ok(Bytes::from(out))
}

/// Take `N` bytes off the front of `rest`.
fn take<const N: usize>(rest: &mut &[u8]) -> Result<[u8; N], LayoutError> {
    let (head, tail) = rest
        .split_first_chunk::<N>()
        .ok_or(LayoutError::Malformed("truncated"))?;
    *rest = tail;
    Ok(*head)
}

fn decode(bytes: &[u8]) -> Result<ColumnLayout, LayoutError> {
    let mut rest = bytes;
    if take::<8>(&mut rest)? != MAGIC {
        return Err(LayoutError::Malformed("unknown bytes after the message"));
    }
    if u32::from_be_bytes(take(&mut rest)?) as usize != rest.len() {
        return Err(LayoutError::Malformed("length does not match"));
    }
    let static_count = usize::from(u16::from_be_bytes(take(&mut rest)?));
    let regular_count = usize::from(u16::from_be_bytes(take(&mut rest)?));
    let count = static_count + regular_count;
    if count > usize::from(u16::MAX) {
        return Err(LayoutError::Malformed("too many columns"));
    }
    // A column takes at least ten bytes, so a forged count reserves no more
    // than the message itself could fill.
    let mut columns = Vec::with_capacity(count.min(rest.len() / 10));
    for _ in 0..count {
        let len = usize::from(u16::from_be_bytes(take(&mut rest)?));
        let (name, tail) = rest
            .split_at_checked(len)
            .ok_or(LayoutError::Malformed("truncated"))?;
        rest = tail;
        let name = std::str::from_utf8(name)
            .map_err(|_| LayoutError::Malformed("column name is not UTF-8"))?;
        columns.push(LayoutColumn {
            name: Arc::from(name),
            type_hash: u64::from_be_bytes(take(&mut rest)?),
        });
    }
    if !rest.is_empty() {
        return Err(LayoutError::Malformed("bytes after the last column"));
    }
    Ok(ColumnLayout {
        table_uuid: None,
        columns: columns.into_boxed_slice(),
        static_count,
        encoded: Bytes::copy_from_slice(bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(statics: &[(&str, &str)], regulars: &[(&str, &str)]) -> ColumnLayout {
        let columns = |list: &[(&str, &str)]| {
            list.iter()
                .map(|(name, type_name)| ColumnDefinition {
                    name: (*name).into(),
                    type_name: (*type_name).into(),
                })
                .collect()
        };
        ColumnLayout::from_schema(&TableSchema {
            keyspace: "ks".into(),
            table: "t".into(),
            key_type: "UTF8Type".into(),
            clustering_columns: vec![],
            static_columns: columns(statics),
            regular_columns: columns(regulars),
            extensions: Default::default(),
        })
        .unwrap()
    }

    fn cells(list: &[(u16, &str)]) -> Vec<(u16, CellValue)> {
        list.iter()
            .map(|(ordinal, v)| (*ordinal, CellValue::live(v.as_bytes().to_vec(), 1)))
            .collect()
    }

    #[test]
    fn a_layout_round_trips_and_equal_layouts_have_equal_bytes() {
        let one = layout(
            &[("s", "UTF8Type")],
            &[("a", "Int32Type"), ("b", "UTF8Type")],
        );
        let read = ColumnLayout::from_trailer(one.encoded()).unwrap().unwrap();
        assert_eq!(read, one);
        assert_eq!(read.columns, one.columns);
        assert!(read.mapping_to(&one).is_identity());
        assert_eq!(ColumnLayout::from_trailer(&[]).unwrap(), None);
    }

    #[test]
    fn the_marshal_prefix_does_not_make_a_type_different() {
        let long = format!("{MARSHAL_PREFIX}ListType({MARSHAL_PREFIX}UTF8Type)");
        assert_eq!(
            layout(&[], &[("a", &long)]),
            layout(&[], &[("a", "ListType(UTF8Type)")])
        );
    }

    #[test]
    fn every_truncation_and_any_extra_byte_is_refused() {
        let whole = layout(&[("s", "UTF8Type")], &[("a", "Int32Type")]);
        let bytes = whole.encoded();
        for end in 1..bytes.len() {
            assert!(ColumnLayout::from_trailer(&bytes[..end]).is_err(), "{end}");
        }
        let mut longer = bytes.to_vec();
        longer.push(0);
        assert!(ColumnLayout::from_trailer(&longer).is_err());
    }

    #[test]
    fn cells_follow_their_column_name_and_stay_sorted() {
        let from = layout(
            &[("s", "UTF8Type")],
            &[("b", "UTF8Type"), ("d", "UTF8Type")],
        );
        let to = layout(
            &[("r", "UTF8Type"), ("s", "UTF8Type")],
            &[
                ("a", "UTF8Type"),
                ("b", "UTF8Type"),
                ("c", "UTF8Type"),
                ("d", "UTF8Type"),
            ],
        );
        let mut row = cells(&[(0, "s"), (1, "b"), (2, "d")]);
        let omitted = from
            .mapping_to(&to)
            .map_cells(&mut row, UnknownColumn::Refuse)
            .unwrap();
        assert_eq!((omitted, row), (0, cells(&[(1, "s"), (3, "b"), (5, "d")])));
    }

    #[test]
    fn an_unknown_column_is_refused_or_omitted_and_counted() {
        let from = layout(&[], &[("a", "UTF8Type"), ("b", "UTF8Type")]);
        let mapping = from.mapping_to(&layout(&[], &[("b", "UTF8Type")]));
        let mut row = cells(&[(0, "a"), (1, "b")]);
        assert_eq!(
            mapping.map_cells(&mut row, UnknownColumn::Refuse),
            Err(LayoutError::UnknownColumn("a".into()))
        );
        assert_eq!(row, cells(&[(0, "a"), (1, "b")]), "unchanged on error");
        assert_eq!(mapping.map_cells(&mut row, UnknownColumn::Omit), Ok(1));
        assert_eq!(row, cells(&[(0, "b")]));
        // A row without the unknown column needs no match for it.
        let mut row = cells(&[(1, "b")]);
        assert_eq!(mapping.map_cells(&mut row, UnknownColumn::Refuse), Ok(0));
        assert_eq!(mapping.map_projection(&[0, 1]), Ok(vec![0]));
    }

    #[test]
    fn another_type_or_kind_is_a_conflict_under_either_policy() {
        let from = layout(&[], &[("a", "UTF8Type")]);
        for to in [
            layout(&[], &[("a", "Int32Type")]),
            layout(&[("a", "UTF8Type")], &[]),
        ] {
            for unknown in [UnknownColumn::Refuse, UnknownColumn::Omit] {
                assert_eq!(
                    from.mapping_to(&to)
                        .map_cells(&mut cells(&[(0, "x")]), unknown),
                    Err(LayoutError::Conflict("a".into()))
                );
            }
        }
    }

    #[test]
    fn an_ordinal_outside_its_own_layout_is_refused() {
        let from = layout(&[], &[("a", "UTF8Type")]);
        let to = layout(&[], &[("a", "UTF8Type"), ("b", "UTF8Type")]);
        assert_eq!(
            from.mapping_to(&to)
                .map_cells(&mut cells(&[(1, "x")]), UnknownColumn::Omit),
            Err(LayoutError::OutOfRange {
                ordinal: 1,
                columns: 1
            })
        );
    }
}

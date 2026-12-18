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

//! The one clustering-key comparator (t_8f93be9a).
//!
//! Every place that orders a partition's rows — memtable insert, flush, the
//! SSTable row index, the read merge, compaction, page resume, the replica
//! merge and repair — must order clustering keys exactly as Cassandra does:
//! by the CQL type of each clustering column, not by the raw encoded bytes.
//! Before this module storage compared raw bytes, so an `int` key `-1`
//! (`ff ff ff ff`) sorted after `1`, floats and pre-1970 timestamps likewise,
//! and a multi-column key compared the u16 length prefix of a text component
//! before its value (`'b'` before `'aa'`).
//!
//! **This is the only module allowed to order clustering keys.** The CI guard
//! `scripts/check-clustering-compare.sh` fails on a raw byte comparison of
//! clustering keys anywhere else. Call sites build one
//! [`ClusteringComparator`] from the table's clustering column types (the
//! storage `TableSchema`, or an SSTable's serialization header) and call
//! [`ClusteringComparator::compare`]; none of them interpret bytes per type.
//!
//! # Encoding the comparator reads
//!
//! The stored encoding is unchanged: with one clustering column the key is the
//! column's raw CQL value bytes; with several it is `[u16 len][bytes]` per
//! component (a shorter key is a prefix and sorts before every key it
//! prefixes).
//!
//! # Order, per CQL type (Cassandra semantics)
//!
//! | type | order |
//! |---|---|
//! | `tinyint` `smallint` `int` `bigint` `timestamp` `time` `counter` | signed big-endian integer |
//! | `varint` | signed arbitrary-precision integer (two's complement) |
//! | `decimal` | numeric value (`1.5 < 12.5`; `-0.25 < 0`) |
//! | `float` `double` | Java `Float.compare`: `-0.0 < 0.0`, NaN greatest, all NaN equal |
//! | `uuid` | Cassandra `UUIDType`: version, then time (v1) or msb, then lsb unsigned |
//! | `timeuuid` | Cassandra `TimeUUIDType`: time, then lsb as signed bytes |
//! | `text` `ascii` `blob` `inet` `boolean` `date` and anything else | unsigned bytes of the VALUE |
//!
//! An empty value sorts before every non-empty value (Cassandra's rule). A
//! component that is not a valid encoding of its type (a fixed-width type of
//! the wrong width, a decimal shorter than its 4-byte scale) sorts after every
//! valid value, bytewise among its kind, and is counted in
//! [`malformed_components_total`] with a log line at each power of two. The
//! writers validate shapes before data reaches storage, so this is a designed,
//! observable fallback for corrupt input, never a normal path.
//!
//! **Equality is byte equality.** Values the type considers equal but encodes
//! differently (`decimal` `1.0` and `1.00`, a NaN with a different payload, a
//! varint with redundant sign bytes) are ordered by their bytes after the
//! typed comparison. Every existing row stays a distinct row — no legacy row is
//! merged into another by switching comparators — and the order is a strict
//! total order consistent with `==` on the bytes, which binary search and every
//! hash map keyed by clustering bytes require.
//!
//! # Byte-comparable sort keys
//!
//! The SSTable row-index trie needs its keys in ascending BYTE order.
//! [`ClusteringComparator::encode_sort_key`] maps a clustering key to bytes
//! whose bytewise order is exactly [`ClusteringComparator::compare`] (a
//! property test proves it), so rows written in comparator order index in
//! byte order.
//!
//! # Cost
//!
//! [`ClusteringComparator::compare`] does not allocate except for a `decimal`
//! whose unscaled value needs more than 16 bytes (beyond ±1.7e38), where it
//! converts both values to decimal digits on the heap.

use std::cmp::Ordering;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

/// How one clustering column's values are ordered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    /// Unsigned bytes of the value (text, ascii, blob, inet, boolean, date,
    /// and any type without a dedicated order). `fixed` is the type's width
    /// when it has one.
    Bytes { fixed: Option<u8> },
    /// Signed big-endian integer of exactly `width` bytes.
    SignedInt { width: u8 },
    /// Two's complement arbitrary-precision integer (`varint`).
    Varint,
    /// `[i32 scale][varint unscaled]` (`decimal`).
    Decimal,
    /// IEEE 754 binary32 (`float`).
    Float,
    /// IEEE 754 binary64 (`double`).
    Double,
    /// Cassandra `UUIDType`.
    Uuid,
    /// Cassandra `TimeUUIDType`.
    TimeUuid,
    /// Cassandra `LexicalUUIDType`: msb then lsb as signed longs.
    LexicalUuid,
}

const MARSHAL_PREFIX: &str = "org.apache.cassandra.db.marshal.";

impl ColumnKind {
    /// The order for a type spelled either as a Cassandra marshal class
    /// (`org.apache.cassandra.db.marshal.Int32Type`, `ReversedType(...)`,
    /// `FrozenType(...)`) or as a CQL type name (`int`, `frozen<...>`).
    /// Returns the kind and whether the spelling declares it reversed.
    pub fn parse(type_name: &str) -> (ColumnKind, bool) {
        let mut name = type_name.trim();
        let mut reversed = false;
        loop {
            let bare = name.strip_prefix(MARSHAL_PREFIX).unwrap_or(name);
            if let Some(inner) = strip_wrapper(bare, "ReversedType") {
                reversed = !reversed;
                name = inner;
                continue;
            }
            if let Some(inner) = strip_wrapper(bare, "FrozenType") {
                name = inner;
                continue;
            }
            return (Self::parse_bare(bare), reversed);
        }
    }

    /// Case-insensitive, without allocating: comparators are built per write.
    fn parse_bare(bare: &str) -> ColumnKind {
        const NAMES: &[(&[&str], ColumnKind)] = &[
            (&["ByteType", "tinyint"], ColumnKind::SignedInt { width: 1 }),
            (
                &["ShortType", "smallint"],
                ColumnKind::SignedInt { width: 2 },
            ),
            (&["Int32Type", "int"], ColumnKind::SignedInt { width: 4 }),
            (
                &[
                    "LongType",
                    "bigint",
                    "TimestampType",
                    "DateType",
                    "timestamp",
                    "TimeType",
                    "time",
                    "CounterColumnType",
                    "counter",
                ],
                ColumnKind::SignedInt { width: 8 },
            ),
            (&["IntegerType", "varint"], ColumnKind::Varint),
            (&["DecimalType", "decimal"], ColumnKind::Decimal),
            (&["FloatType", "float"], ColumnKind::Float),
            (&["DoubleType", "double"], ColumnKind::Double),
            (&["UUIDType", "uuid"], ColumnKind::Uuid),
            (&["TimeUUIDType", "timeuuid"], ColumnKind::TimeUuid),
            (&["LexicalUUIDType"], ColumnKind::LexicalUuid),
            (
                &["BooleanType", "boolean"],
                ColumnKind::Bytes { fixed: Some(1) },
            ),
            (
                &["SimpleDateType", "date"],
                ColumnKind::Bytes { fixed: Some(4) },
            ),
        ];
        NAMES
            .iter()
            .find(|(names, _)| names.iter().any(|n| n.eq_ignore_ascii_case(bare)))
            .map_or(ColumnKind::Bytes { fixed: None }, |(_, kind)| *kind)
    }

    /// Order two encoded VALUES of this type, for a predicate on a regular
    /// column. Unlike [`ClusteringComparator::compare`], values the type
    /// considers equal (`decimal` `1.5` and `1.50`) compare `Equal`: this is
    /// not an order for clustering keys, whose equality is byte equality.
    pub fn compare_values(self, a: &[u8], b: &[u8]) -> Ordering {
        match (classify(self, a), classify(self, b)) {
            (Class::Valid, Class::Valid) => compare_valid(self, a, b),
            _ => compare_ascending(self, a, b),
        }
    }

    /// The exact width a valid non-empty value of this kind has, if fixed.
    fn fixed_width(self) -> Option<usize> {
        match self {
            ColumnKind::Bytes { fixed } => fixed.map(usize::from),
            ColumnKind::SignedInt { width } => Some(usize::from(width)),
            ColumnKind::Float => Some(4),
            ColumnKind::Double => Some(8),
            ColumnKind::Uuid | ColumnKind::TimeUuid | ColumnKind::LexicalUuid => Some(16),
            ColumnKind::Varint | ColumnKind::Decimal => None,
        }
    }
}

fn strip_wrapper<'a>(name: &'a str, wrapper: &str) -> Option<&'a str> {
    name.strip_prefix(wrapper)?
        .strip_prefix('(')?
        .strip_suffix(')')
}

/// One clustering column: how it orders, and in which direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Column {
    kind: ColumnKind,
    descending: bool,
}

const INLINE_COLUMNS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Columns {
    Inline {
        cols: [Column; INLINE_COLUMNS],
        len: u8,
    },
    Heap(Box<[Column]>),
}

/// The order of a table's clustering keys. Build it once per table, query,
/// sort or merge from the clustering column types and reuse it: comparing
/// never allocates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusteringComparator {
    columns: Columns,
}

impl ClusteringComparator {
    /// Ascending order for clustering columns of `types` (marshal or CQL
    /// spellings). A `ReversedType(...)` spelling is descending.
    pub fn from_types<I, S>(types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self::from_columns(types.into_iter().map(|t| {
            let (kind, descending) = ColumnKind::parse(t.as_ref());
            Column { kind, descending }
        }))
    }

    /// Order for clustering columns of `types`, with column `i` descending
    /// when `descending[i]` is true. Extra directions are ignored; missing
    /// ones are ascending.
    pub fn with_directions<I, S, D>(types: I, descending: D) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
        D: IntoIterator<Item = bool>,
    {
        let mut directions = descending.into_iter();
        Self::from_columns(types.into_iter().map(|t| {
            let (kind, reversed) = ColumnKind::parse(t.as_ref());
            let desc = directions.next().unwrap_or(false);
            Column {
                kind,
                descending: reversed != desc,
            }
        }))
    }

    /// The raw-byte order every ferrosa writer used before t_8f93be9a. Only
    /// for reading SSTables of clustering-order version 1, whose rows and
    /// row-index keys are in this order; never for ordering new data.
    pub fn legacy_bytewise() -> Self {
        Self::from_columns(std::iter::empty())
    }

    /// The storage order of a table: its clustering columns ascending.
    pub fn for_schema(schema: &crate::schema::TableSchema) -> Self {
        Self::with_directions(
            schema
                .clustering_columns
                .iter()
                .map(|c| c.type_name.as_str()),
            // Cancel any `ReversedType(...)` spelling: storage keeps every
            // column ascending and `DESC` is applied when rows are read.
            schema
                .clustering_columns
                .iter()
                .map(|c| ColumnKind::parse(&c.type_name).1),
        )
    }

    /// The same columns, every one ascending: the order storage keeps.
    pub fn ascending(&self) -> Self {
        Self::from_columns(self.cols().iter().map(|c| Column {
            descending: false,
            ..*c
        }))
    }

    fn from_columns(iter: impl Iterator<Item = Column>) -> Self {
        let mut cols = [Column {
            kind: ColumnKind::Bytes { fixed: None },
            descending: false,
        }; INLINE_COLUMNS];
        let mut len = 0usize;
        let mut overflow: Vec<Column> = Vec::new();
        for col in iter {
            if len < INLINE_COLUMNS {
                cols[len] = col;
                len += 1;
            } else {
                if overflow.is_empty() {
                    overflow.extend_from_slice(&cols);
                }
                overflow.push(col);
            }
        }
        let columns = if overflow.is_empty() {
            Columns::Inline {
                cols,
                len: len as u8,
            }
        } else {
            Columns::Heap(overflow.into_boxed_slice())
        };
        Self { columns }
    }

    fn cols(&self) -> &[Column] {
        match &self.columns {
            Columns::Inline { cols, len } => &cols[..usize::from(*len)],
            Columns::Heap(cols) => cols,
        }
    }

    /// Number of clustering columns.
    pub fn len(&self) -> usize {
        self.cols().len()
    }

    /// Whether the table has no clustering columns.
    pub fn is_empty(&self) -> bool {
        self.cols().is_empty()
    }

    /// Whether every column is ascending (the order storage keeps).
    pub fn is_ascending(&self) -> bool {
        self.cols().iter().all(|c| !c.descending)
    }

    /// The column kinds, in key order.
    pub fn kinds(&self) -> impl Iterator<Item = ColumnKind> + '_ {
        self.cols().iter().map(|c| c.kind)
    }

    /// Whether raw-byte order of the stored encoding already equals this
    /// order for every valid key, so data written in byte order before
    /// t_8f93be9a is already correctly ordered. True for an ascending table
    /// whose single clustering column orders by bytes (text, blob, ...), or
    /// whose several columns all order by bytes AND are fixed-width (a
    /// variable-width component compares its length prefix first in bytes).
    pub fn is_bytewise_compatible(&self) -> bool {
        let cols = self.cols();
        if !self.is_ascending() {
            return false;
        }
        match cols {
            [] => true,
            [only] => matches!(only.kind, ColumnKind::Bytes { .. }),
            many => many
                .iter()
                .all(|c| matches!(c.kind, ColumnKind::Bytes { fixed: Some(_) })),
        }
    }

    /// Compare two encoded clustering keys.
    pub fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        let cols = self.cols();
        match cols {
            [] => a.cmp(b),
            [only] => compare_column(*only, a, b),
            _ => compare_composite(cols, a, b),
        }
    }

    /// Compare `key` with a clustering prefix: `Equal` when `key` starts with
    /// every component of `prefix`. For a table with one clustering column the
    /// prefix is the whole key.
    pub fn compare_to_prefix(&self, key: &[u8], prefix: &[u8]) -> Ordering {
        let cols = self.cols();
        if cols.len() < 2 {
            return self.compare(key, prefix);
        }
        let mut left = Components::new(key);
        let mut right = Components::new(prefix);
        let mut idx = 0usize;
        loop {
            let col = cols.get(idx).copied().unwrap_or(BYTES_ASC);
            idx += 1;
            let ordering = match (left.next(), right.next()) {
                (_, None) => return Ordering::Equal,
                (None, Some(_)) => return Ordering::Less,
                (Some(Component::Value(x)), Some(Component::Value(y))) => compare_column(col, x, y),
                (Some(x), Some(y)) => compare_malformed_parts(x, y),
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
    }

    /// Append to `out` the bytes that the sort key ([`Self::encode_sort_key`])
    /// of every clustering key starting with `prefix`, and of no other, starts
    /// with.
    pub fn encode_sort_key_prefix(&self, prefix: &[u8], out: &mut Vec<u8>) {
        self.encode_sort_key(prefix, out);
        if self.cols().len() > 1 {
            // Drop the end-of-key mark: these keys go on.
            let mark = out.pop();
            debug_assert_eq!(mark, Some(0x00), "a composite sort key ends in its mark");
        }
    }

    /// Append to `out` a byte string whose bytewise order equals
    /// [`Self::compare`] on `clustering`, prefix-free per component.
    pub fn encode_sort_key(&self, clustering: &[u8], out: &mut Vec<u8>) {
        let cols = self.cols();
        match cols {
            [] => out.extend_from_slice(clustering),
            [only] => encode_column(*only, clustering, out),
            _ => {
                let mut parts = Components::new(clustering);
                let mut idx = 0usize;
                while let Some(part) = parts.next() {
                    let col = cols.get(idx).copied().unwrap_or(BYTES_ASC);
                    idx += 1;
                    match part {
                        Component::Value(v) => encode_column(col, v, out),
                        Component::Malformed(rest) => {
                            report_malformed();
                            out.push(0xFF);
                            escape_into(rest, out);
                        }
                    }
                }
                // End of key: sorts before any further component (0x01..).
                out.push(0x00);
            }
        }
    }
}

const BYTES_ASC: Column = Column {
    kind: ColumnKind::Bytes { fixed: None },
    descending: false,
};

// ---------------------------------------------------------------------------
// Composite keys
// ---------------------------------------------------------------------------

enum Component<'a> {
    Value(&'a [u8]),
    /// The rest of the key could not be split (a truncated length prefix).
    Malformed(&'a [u8]),
}

struct Components<'a> {
    rest: &'a [u8],
}

impl<'a> Components<'a> {
    fn new(key: &'a [u8]) -> Self {
        Self { rest: key }
    }

    fn next(&mut self) -> Option<Component<'a>> {
        if self.rest.is_empty() {
            return None;
        }
        if self.rest.len() < 2 {
            let bad = std::mem::take(&mut self.rest);
            return Some(Component::Malformed(bad));
        }
        let len = usize::from(u16::from_be_bytes([self.rest[0], self.rest[1]]));
        if 2 + len > self.rest.len() {
            let bad = std::mem::take(&mut self.rest);
            return Some(Component::Malformed(bad));
        }
        let (value, rest) = self.rest[2..].split_at(len);
        self.rest = rest;
        Some(Component::Value(value))
    }
}

fn compare_composite(cols: &[Column], a: &[u8], b: &[u8]) -> Ordering {
    let mut left = Components::new(a);
    let mut right = Components::new(b);
    let mut idx = 0usize;
    loop {
        let col = cols.get(idx).copied().unwrap_or(BYTES_ASC);
        idx += 1;
        let ordering = match (left.next(), right.next()) {
            (None, None) => return Ordering::Equal,
            // A clustering prefix sorts before every key it prefixes.
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
            (Some(Component::Value(x)), Some(Component::Value(y))) => compare_column(col, x, y),
            (Some(x), Some(y)) => compare_malformed_parts(x, y),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
}

/// A component that could not be split sorts after a valid one; two such
/// tails compare bytewise.
fn compare_malformed_parts(x: Component<'_>, y: Component<'_>) -> Ordering {
    report_malformed();
    match (x, y) {
        (Component::Malformed(p), Component::Malformed(q)) => p.cmp(q),
        (Component::Malformed(_), Component::Value(_)) => Ordering::Greater,
        (Component::Value(_), Component::Malformed(_)) => Ordering::Less,
        (Component::Value(p), Component::Value(q)) => p.cmp(q),
    }
}

// ---------------------------------------------------------------------------
// One column
// ---------------------------------------------------------------------------

/// Validity class of one component value: empty < valid < malformed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Class {
    Empty,
    Valid,
    Malformed,
}

fn classify(kind: ColumnKind, v: &[u8]) -> Class {
    if v.is_empty() {
        return Class::Empty;
    }
    let valid = match kind.fixed_width() {
        Some(width) => v.len() == width,
        None => kind != ColumnKind::Decimal || v.len() >= 5,
    };
    if valid {
        Class::Valid
    } else {
        Class::Malformed
    }
}

fn compare_column(col: Column, a: &[u8], b: &[u8]) -> Ordering {
    let ordering = compare_ascending(col.kind, a, b);
    if col.descending {
        ordering.reverse()
    } else {
        ordering
    }
}

fn compare_ascending(kind: ColumnKind, a: &[u8], b: &[u8]) -> Ordering {
    let (ca, cb) = (classify(kind, a), classify(kind, b));
    if ca != cb {
        if ca == Class::Malformed || cb == Class::Malformed {
            report_malformed();
        }
        return ca.cmp(&cb);
    }
    match ca {
        Class::Empty => Ordering::Equal,
        Class::Malformed => {
            report_malformed();
            a.cmp(b)
        }
        // Typed order, then bytes: equality stays byte equality.
        Class::Valid => compare_valid(kind, a, b).then_with(|| a.cmp(b)),
    }
}

fn compare_valid(kind: ColumnKind, a: &[u8], b: &[u8]) -> Ordering {
    match kind {
        ColumnKind::Bytes { .. } => a.cmp(b),
        ColumnKind::SignedInt { .. } => {
            // Same width (validated): flipping the sign bit makes bytes order.
            (a[0] ^ 0x80)
                .cmp(&(b[0] ^ 0x80))
                .then_with(|| a[1..].cmp(&b[1..]))
        }
        ColumnKind::Varint => compare_varint(a, b),
        ColumnKind::Decimal => compare_decimal(a, b),
        ColumnKind::Float => compare_f32(be_f32(a), be_f32(b)),
        ColumnKind::Double => compare_f64(be_f64(a), be_f64(b)),
        ColumnKind::Uuid => uuid_key(a).cmp(&uuid_key(b)),
        ColumnKind::TimeUuid => timeuuid_key(a).cmp(&timeuuid_key(b)),
        ColumnKind::LexicalUuid => {
            let (am, al) = uuid_halves(a);
            let (bm, bl) = uuid_halves(b);
            (am as i64, al as i64).cmp(&(bm as i64, bl as i64))
        }
    }
}

// ---------------------------------------------------------------------------
// Floats: Java Float.compare / Double.compare
// ---------------------------------------------------------------------------

fn be_f32(v: &[u8]) -> f32 {
    f32::from_be_bytes([v[0], v[1], v[2], v[3]])
}

fn be_f64(v: &[u8]) -> f64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(v);
    f64::from_be_bytes(b)
}

fn compare_f32(a: f32, b: f32) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.total_cmp(&b),
    }
}

fn compare_f64(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.total_cmp(&b),
    }
}

/// Order-preserving u32 for a non-NaN-canonicalised float (NaN → canonical).
fn f32_sort_bits(v: f32) -> u32 {
    let bits = if v.is_nan() {
        f32::NAN.to_bits()
    } else {
        v.to_bits()
    };
    if bits & 0x8000_0000 != 0 {
        !bits
    } else {
        bits ^ 0x8000_0000
    }
}

fn f64_sort_bits(v: f64) -> u64 {
    let bits = if v.is_nan() {
        f64::NAN.to_bits()
    } else {
        v.to_bits()
    };
    if bits & 0x8000_0000_0000_0000 != 0 {
        !bits
    } else {
        bits ^ 0x8000_0000_0000_0000
    }
}

// ---------------------------------------------------------------------------
// UUIDs
// ---------------------------------------------------------------------------

fn uuid_halves(v: &[u8]) -> (u64, u64) {
    let mut msb = [0u8; 8];
    let mut lsb = [0u8; 8];
    msb.copy_from_slice(&v[..8]);
    lsb.copy_from_slice(&v[8..16]);
    (u64::from_be_bytes(msb), u64::from_be_bytes(lsb))
}

/// Cassandra `TimeUUIDType.reorderTimestampBytes`: time_hi, time_mid, time_low.
fn reorder_timestamp(msb: u64) -> u64 {
    (msb << 48) | ((msb << 16) & 0xFFFF_0000_0000) | (msb >> 32)
}

/// `UUIDType`: version nibble, then the v1 timestamp (or the raw msb,
/// unsigned), then the lsb unsigned.
fn uuid_key(v: &[u8]) -> (u8, u64, u64) {
    let version = (v[6] >> 4) & 0x0F;
    let (msb, lsb) = uuid_halves(v);
    let high = if version == 1 {
        reorder_timestamp(msb)
    } else {
        msb
    };
    (version, high, lsb)
}

/// `TimeUUIDType`: the reordered timestamp, then the lsb compared as signed
/// bytes (flip every byte's sign bit and compare unsigned).
fn timeuuid_key(v: &[u8]) -> (u64, u64) {
    let (msb, lsb) = uuid_halves(v);
    (reorder_timestamp(msb), lsb ^ 0x8080_8080_8080_8080)
}

// ---------------------------------------------------------------------------
// varint
// ---------------------------------------------------------------------------

/// Strip redundant sign-extension bytes from a two's complement value.
fn normalize_varint(v: &[u8]) -> &[u8] {
    let mut i = 0usize;
    while i + 1 < v.len()
        && ((v[i] == 0x00 && v[i + 1] & 0x80 == 0) || (v[i] == 0xFF && v[i + 1] & 0x80 != 0))
    {
        i += 1;
    }
    &v[i..]
}

fn compare_varint(a: &[u8], b: &[u8]) -> Ordering {
    let (a, b) = (normalize_varint(a), normalize_varint(b));
    let (neg_a, neg_b) = (a[0] & 0x80 != 0, b[0] & 0x80 != 0);
    match (neg_a, neg_b) {
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
        _ => {
            // Same sign: a longer normalized value has the larger magnitude.
            let by_len = a.len().cmp(&b.len());
            let by_len = if neg_a { by_len.reverse() } else { by_len };
            by_len.then_with(|| a.cmp(b))
        }
    }
}

// ---------------------------------------------------------------------------
// decimal
// ---------------------------------------------------------------------------

/// Decimal digits of a magnitude, most significant first, no leading or
/// trailing zeros. Values up to 16 bytes stay on the stack.
enum Digits {
    Stack { buf: [u8; 40], len: u8 },
    Heap(Vec<u8>),
}

impl Digits {
    fn as_slice(&self) -> &[u8] {
        match self {
            Digits::Stack { buf, len } => &buf[..usize::from(*len)],
            Digits::Heap(v) => v,
        }
    }
}

/// `(sign, adjusted exponent, significant digits)` of a decimal value. The
/// value is `0.d1d2d3... × 10^(adjusted + 1)`; sign is -1, 0 or 1.
struct DecimalParts {
    sign: i8,
    adjusted: i64,
    digits: Digits,
}

fn decimal_parts(v: &[u8]) -> DecimalParts {
    let scale = i32::from_be_bytes([v[0], v[1], v[2], v[3]]);
    let unscaled = normalize_varint(&v[4..]);
    let negative = unscaled[0] & 0x80 != 0;
    let mut digits = if unscaled.len() <= 16 {
        let mut wide = if negative { [0xFFu8; 16] } else { [0u8; 16] };
        wide[16 - unscaled.len()..].copy_from_slice(unscaled);
        u128_digits(i128::from_be_bytes(wide).unsigned_abs())
    } else {
        big_digits(unscaled, negative)
    };
    let all = digits.as_slice();
    if all.is_empty() {
        return DecimalParts {
            sign: 0,
            adjusted: 0,
            digits,
        };
    }
    let ndigits = all.len() as i64;
    let significant = all.len() - all.iter().rev().take_while(|d| **d == 0).count();
    match &mut digits {
        Digits::Stack { len, .. } => *len = significant as u8,
        Digits::Heap(v) => v.truncate(significant),
    }
    DecimalParts {
        sign: if negative { -1 } else { 1 },
        adjusted: ndigits - 1 - i64::from(scale),
        digits,
    }
}

fn u128_digits(mut m: u128) -> Digits {
    let mut rev = [0u8; 40];
    let mut n = 0usize;
    while m > 0 {
        rev[n] = (m % 10) as u8;
        m /= 10;
        n += 1;
    }
    let mut buf = [0u8; 40];
    for i in 0..n {
        buf[i] = rev[n - 1 - i];
    }
    Digits::Stack { buf, len: n as u8 }
}

/// Decimal digits of a two's complement magnitude longer than 16 bytes.
/// Allocates; reached only for |unscaled| ≥ 2^127.
fn big_digits(unscaled: &[u8], negative: bool) -> Digits {
    let mut mag: Vec<u8> = unscaled.to_vec();
    if negative {
        // Two's complement negate: invert, add one.
        for byte in mag.iter_mut() {
            *byte = !*byte;
        }
        for byte in mag.iter_mut().rev() {
            let (sum, carry) = byte.overflowing_add(1);
            *byte = sum;
            if !carry {
                break;
            }
        }
    }
    let mut rev: Vec<u8> = Vec::with_capacity(mag.len() * 3);
    let mut start = 0usize;
    while start < mag.len() {
        if mag[start] == 0 {
            start += 1;
            continue;
        }
        let mut rem: u32 = 0;
        for byte in mag[start..].iter_mut() {
            let cur = (rem << 8) | u32::from(*byte);
            *byte = (cur / 10) as u8;
            rem = cur % 10;
        }
        rev.push(rem as u8);
    }
    rev.reverse();
    Digits::Heap(rev)
}

fn compare_decimal(a: &[u8], b: &[u8]) -> Ordering {
    let (pa, pb) = (decimal_parts(a), decimal_parts(b));
    let by_sign = pa.sign.cmp(&pb.sign);
    if by_sign != Ordering::Equal || pa.sign == 0 {
        return by_sign;
    }
    let magnitude = pa
        .adjusted
        .cmp(&pb.adjusted)
        .then_with(|| pa.digits.as_slice().cmp(pb.digits.as_slice()));
    if pa.sign < 0 {
        magnitude.reverse()
    } else {
        magnitude
    }
}

// ---------------------------------------------------------------------------
// Byte-comparable encoding
// ---------------------------------------------------------------------------

/// Escape `v` so it is prefix-free and order-preserving: `0x00` becomes
/// `0x00 0xFF`, and the value ends with `0x00 0x00`.
fn escape_into(v: &[u8], out: &mut Vec<u8>) {
    for &byte in v {
        out.push(byte);
        if byte == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0x00, 0x00]);
}

fn encode_column(col: Column, v: &[u8], out: &mut Vec<u8>) {
    let start = out.len();
    encode_ascending(col.kind, v, out);
    if col.descending {
        for byte in &mut out[start..] {
            *byte = !*byte;
        }
    }
}

/// Class marker then the typed key. Class markers start at 0x01 so the
/// composite end-of-key byte 0x00 sorts before any further component.
fn encode_ascending(kind: ColumnKind, v: &[u8], out: &mut Vec<u8>) {
    match classify(kind, v) {
        Class::Empty => out.push(0x01),
        Class::Malformed => {
            report_malformed();
            out.push(0x03);
            escape_into(v, out);
        }
        Class::Valid => {
            out.push(0x02);
            encode_valid(kind, v, out);
        }
    }
}

fn encode_valid(kind: ColumnKind, v: &[u8], out: &mut Vec<u8>) {
    match kind {
        ColumnKind::Bytes { .. } => escape_into(v, out),
        ColumnKind::SignedInt { .. } => {
            out.push(v[0] ^ 0x80);
            out.extend_from_slice(&v[1..]);
        }
        ColumnKind::Float => {
            let x = be_f32(v);
            out.extend_from_slice(&f32_sort_bits(x).to_be_bytes());
            if x.is_nan() {
                // NaN payloads compare equal, then by bytes.
                out.extend_from_slice(v);
            }
        }
        ColumnKind::Double => {
            let x = be_f64(v);
            out.extend_from_slice(&f64_sort_bits(x).to_be_bytes());
            if x.is_nan() {
                out.extend_from_slice(v);
            }
        }
        ColumnKind::Uuid => {
            let (version, high, lsb) = uuid_key(v);
            out.push(version);
            out.extend_from_slice(&high.to_be_bytes());
            out.extend_from_slice(&lsb.to_be_bytes());
        }
        ColumnKind::TimeUuid => {
            let (high, lsb) = timeuuid_key(v);
            out.extend_from_slice(&high.to_be_bytes());
            out.extend_from_slice(&lsb.to_be_bytes());
        }
        ColumnKind::LexicalUuid => {
            let (msb, lsb) = uuid_halves(v);
            out.extend_from_slice(&(msb ^ (1 << 63)).to_be_bytes());
            out.extend_from_slice(&(lsb ^ (1 << 63)).to_be_bytes());
        }
        ColumnKind::Varint => {
            encode_varint(v, out);
            escape_into(v, out);
        }
        ColumnKind::Decimal => {
            encode_decimal(v, out);
            escape_into(v, out);
        }
    }
}

fn encode_varint(v: &[u8], out: &mut Vec<u8>) {
    let n = normalize_varint(v);
    let len = n.len() as u32;
    if n[0] & 0x80 != 0 {
        out.push(0x00);
        out.extend_from_slice(&(!len).to_be_bytes());
    } else {
        out.push(0x01);
        out.extend_from_slice(&len.to_be_bytes());
    }
    out.extend_from_slice(n);
}

fn encode_decimal(v: &[u8], out: &mut Vec<u8>) {
    let parts = decimal_parts(v);
    match parts.sign {
        0 => out.push(0x01),
        sign => {
            let start = out.len();
            out.push(if sign > 0 { 0x02 } else { 0x00 });
            let body = out.len();
            out.extend_from_slice(&((parts.adjusted as u64) ^ (1 << 63)).to_be_bytes());
            // Digits 0..9 as 1..10, terminated by 0: a shorter digit string
            // (the same value with fewer significant digits) sorts first.
            out.extend(parts.digits.as_slice().iter().map(|d| d + 1));
            out.push(0x00);
            if sign < 0 {
                for byte in &mut out[body..] {
                    *byte = !*byte;
                }
            }
            debug_assert!(out.len() > start);
        }
    }
}

// ---------------------------------------------------------------------------
// Observability
// ---------------------------------------------------------------------------

static MALFORMED_COMPONENTS: AtomicU64 = AtomicU64::new(0);

/// How many malformed clustering components the comparator has ordered by
/// its fallback rule since start.
pub fn malformed_components_total() -> u64 {
    MALFORMED_COMPONENTS.load(AtomicOrdering::Relaxed)
}

fn report_malformed() {
    let seen = MALFORMED_COMPONENTS.fetch_add(1, AtomicOrdering::Relaxed) + 1;
    if seen.is_power_of_two() {
        tracing::warn!(
            malformed_total = seen,
            "clustering comparator ordered a malformed clustering component \
             after every valid value (bytewise among malformed values); the \
             row's clustering bytes do not match its column type"
        );
    }
}

#[cfg(test)]
#[path = "clustering_order_tests.rs"]
mod tests;

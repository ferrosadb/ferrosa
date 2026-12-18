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

//! Storage bridge: CQL type conversion and TableMetadata → TableSchema.
//!
//! Maps CQL type names to Cassandra marshal type class names and converts
//! `TableMetadata` into `ferrosa_common::schema::TableSchema`.

use ferrosa_common::cql_type::names;
use ferrosa_common::schema::{ColumnDefinition, TableSchema};

use crate::metadata::column::ColumnKind;
use crate::metadata::table::TableMetadata;

/// Convert a CQL type name to its Cassandra marshal type class name.
///
/// Handles scalar types, collection types (`set<T>`, `list<T>`, `map<K,V>`,
/// `frozen<T>`), and returns unknown types as-is for forward compatibility.
pub fn cql_to_marshal_type(cql_type: &str) -> String {
    let trimmed = cql_type.trim();

    // Handle collection/wrapper types
    if let Some(inner) = strip_wrapper(trimmed, "frozen") {
        let inner_marshal = cql_to_marshal_type(inner);
        return format!(
            "org.apache.cassandra.db.marshal.FrozenType({})",
            inner_marshal
        );
    }
    if let Some(inner) = strip_wrapper(trimmed, "set") {
        let inner_marshal = cql_to_marshal_type(inner);
        return format!("org.apache.cassandra.db.marshal.SetType({})", inner_marshal);
    }
    if let Some(inner) = strip_wrapper(trimmed, "list") {
        let inner_marshal = cql_to_marshal_type(inner);
        return format!(
            "org.apache.cassandra.db.marshal.ListType({})",
            inner_marshal
        );
    }
    if let Some(rest) = strip_prefix_ci(trimmed, "map<") {
        if let Some(inner) = rest.strip_suffix('>') {
            if let Some((k, v)) = split_map_types(inner) {
                let k_marshal = cql_to_marshal_type(k);
                let v_marshal = cql_to_marshal_type(v);
                return format!(
                    "org.apache.cassandra.db.marshal.MapType({},{})",
                    k_marshal, v_marshal
                );
            }
        }
    }

    // Scalar types. A name that is not a scalar (a UDT name, `tuple<..>`,
    // `vector<..>`) is returned as-is: it is not a marshal class this
    // function can name, so the caller sees the original text.
    match names::scalar_from_name(trimmed)
        .as_ref()
        .and_then(names::scalar_marshal_class)
    {
        Some(class) => class.to_string(),
        None => trimmed.to_string(),
    }
}

/// Strip a wrapper type prefix like `set<...>` and return the inner type.
///
/// Compares `prefix` case-insensitively and requires a literal `<` after it,
/// **without** building an intermediate `String`. The previous form used
/// `format!("{prefix}<")` per call, and `cql_to_marshal_type` is invoked once
/// per column per request on the CQL insert fast path
/// (`router::storage_column_is_multicell`), so that allocation showed up as a
/// flat leaf in the profile. `str::get` keeps this panic-free for a
/// non-boundary byte index.
fn strip_wrapper<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let n = prefix.len();
    if s.as_bytes().get(n) != Some(&b'<') {
        return None;
    }
    if !s.get(..n)?.eq_ignore_ascii_case(prefix) {
        return None;
    }
    s.get(n + 1..)?.strip_suffix('>')
}

/// Case-insensitive prefix stripping.
fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

/// Split `map<K, V>` inner types on the top-level comma.
///
/// Handles nested generics by tracking angle bracket depth.
fn split_map_types(s: &str) -> Option<(&str, &str)> {
    let mut depth = 0;
    for (i, c) in s.char_indices() {
        match c {
            '<' => depth += 1,
            '>' => depth -= 1,
            ',' if depth == 0 => {
                let key = s[..i].trim();
                let val = s[i + 1..].trim();
                return Some((key, val));
            }
            _ => {}
        }
    }
    None
}

/// Storage-schema extension carrying the authoritative table incarnation UUID.
/// Written by `to_storage_schema`; caller-provided values are overwritten.
pub const TABLE_ID_EXTENSION: &str = "ferrosa.table_id";

/// Internal storage metadata, separate from the declared CQL name.
pub const UDT_LAYOUT_PREFIX: &str = "ferrosa.udt.layout.";

/// Match both column and declared type so dropping the column and reusing its
/// name for another type never gives that type a complex layout. Borrow keys
/// to avoid allocating on prepared writes.
pub fn udt_layout<'a>(table: &'a TableMetadata, column: &crate::ColumnMetadata) -> Option<&'a str> {
    table.extensions.iter().find_map(|(key, value)| {
        if key.strip_prefix(UDT_LAYOUT_PREFIX)? != column.name {
            return None;
        }
        value.strip_prefix(&column.column_type)?.strip_prefix(':')
    })
}

impl TableMetadata {
    /// Convert this table metadata to a `TableSchema` suitable for the storage layer.
    ///
    /// Maps partition key columns to a single `key_type` (or `CompositeType` for
    /// compound keys), keeps clustering columns in clustering-key position,
    /// and orders static/regular cells by Cassandra's column-name comparator.
    /// Compute the storage-layer column index for a given column name.
    ///
    /// Storage column indices are 0-based within `[static_columns... regular_columns...]`,
    /// matching the SSTable format. PK and CK columns are NOT included in this
    /// index space — they are encoded separately in the partition key and
    /// clustering key, respectively.
    ///
    /// Returns `None` if the column is not found, or is a PK/CK column.
    pub fn storage_column_index(&self, col_name: &str) -> Option<u16> {
        let col = self.columns.get(col_name)?;
        match col.kind {
            ColumnKind::PartitionKey | ColumnKind::Clustering => None,
            ColumnKind::Static => {
                // Static columns are indexed first and sorted by Cassandra's
                // column-name comparator.
                let mut static_cols: Vec<_> = self
                    .columns
                    .values()
                    .filter(|c| c.kind == ColumnKind::Static)
                    .collect();
                static_cols.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
                static_cols
                    .iter()
                    .position(|c| c.name == col_name)
                    .map(|p| p as u16)
            }
            ColumnKind::Regular => {
                // Regular columns follow static columns and are sorted by
                // Cassandra's column-name comparator.
                let num_statics = self
                    .columns
                    .values()
                    .filter(|c| c.kind == ColumnKind::Static)
                    .count();
                let mut regulars: Vec<_> = self
                    .columns
                    .values()
                    .filter(|c| c.kind == ColumnKind::Regular)
                    .collect();
                regulars.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
                regulars
                    .iter()
                    .position(|c| c.name == col_name)
                    .map(|p| (num_statics + p) as u16)
            }
        }
    }

    /// The static and the regular columns as the storage layer numbers them:
    /// statics then regulars, each in Cassandra's column-name order. The
    /// numbers [`Self::storage_column_index`] hands out are positions here.
    pub fn storage_columns(&self) -> (Vec<ColumnDefinition>, Vec<ColumnDefinition>) {
        let of_kind = |kind: ColumnKind| {
            let mut columns: Vec<_> = self.columns.values().filter(|c| c.kind == kind).collect();
            columns.sort_by(|a, b| a.name.as_bytes().cmp(b.name.as_bytes()));
            columns
                .into_iter()
                .map(|c| ColumnDefinition {
                    name: c.name.clone(),
                    type_name: udt_layout(self, c)
                        .map(str::to_owned)
                        .unwrap_or_else(|| cql_to_marshal_type(&c.column_type)),
                })
                .collect()
        };
        (of_kind(ColumnKind::Static), of_kind(ColumnKind::Regular))
    }

    /// Convert this table metadata to a `TableSchema` suitable for the storage layer.
    ///
    /// Maps partition key columns to a single `key_type` (or `CompositeType` for
    /// compound keys), keeps clustering columns in clustering-key position,
    /// and orders static/regular cells by Cassandra's column-name comparator.
    pub fn to_storage_schema(&self) -> TableSchema {
        // Build key_type
        let key_type = if self.partition_key.len() == 1 {
            // Single partition key column
            self.columns
                .get(&self.partition_key[0])
                .map(|c| cql_to_marshal_type(&c.column_type))
                .unwrap_or_default()
        } else {
            // Composite partition key
            let inner: Vec<String> = self
                .partition_key
                .iter()
                .filter_map(|name| self.columns.get(name))
                .map(|c| cql_to_marshal_type(&c.column_type))
                .collect();
            format!(
                "org.apache.cassandra.db.marshal.CompositeType({})",
                inner.join(",")
            )
        };

        // Collect and sort clustering columns by position
        let mut clustering: Vec<_> = self
            .columns
            .values()
            .filter(|c| c.kind == ColumnKind::Clustering)
            .collect();
        clustering.sort_by_key(|c| c.position);
        let clustering_columns: Vec<ColumnDefinition> = clustering
            .iter()
            .map(|c| ColumnDefinition {
                name: c.name.clone(),
                type_name: cql_to_marshal_type(&c.column_type),
            })
            .collect();

        let (static_columns, regular_columns) = self.storage_columns();

        // Merge table options into extensions so the storage layer can
        // configure components without depending on schema metadata types.
        let mut extensions = self.extensions.clone();
        extensions.insert(TABLE_ID_EXTENSION.to_owned(), self.id.to_string());
        for (k, v) in &self.params.compaction {
            extensions.insert(format!("compaction.{k}"), v.clone());
        }
        for (k, v) in &self.params.compression {
            extensions.insert(format!("compression.{k}"), v.clone());
        }
        // gc_grace_seconds lets compaction purge expired tombstones. A negative
        // value is meaningless and is NOT carried: the storage layer reads an
        // absent value as "do not purge", the safe direction (carrying it as 0
        // would purge immediately).
        if self.params.gc_grace_seconds >= 0 {
            extensions.insert(
                ferrosa_common::schema::GC_GRACE_EXTENSION.to_string(),
                self.params.gc_grace_seconds.to_string(),
            );
        } else {
            tracing::warn!(
                keyspace = %self.keyspace,
                table = %self.name,
                gc_grace_seconds = self.params.gc_grace_seconds,
                "negative gc_grace_seconds ignored; tombstones for this table will not be purged"
            );
        }

        TableSchema {
            keyspace: self.keyspace.clone(),
            table: self.name.clone(),
            key_type,
            clustering_columns,
            static_columns,
            regular_columns,
            extensions,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::column::{ClusteringOrder, ColumnMetadata};
    use crate::metadata::table::TableParams;
    use ferrosa_common::cql_type::names::{scalar_from_name, scalar_marshal_class};
    use ferrosa_common::cql_type::CqlType;
    use indexmap::IndexMap;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn cql_text_to_utf8type() {
        assert_eq!(
            cql_to_marshal_type("text"),
            "org.apache.cassandra.db.marshal.UTF8Type"
        );
    }

    #[test]
    fn cql_varchar_to_utf8type() {
        assert_eq!(
            cql_to_marshal_type("varchar"),
            "org.apache.cassandra.db.marshal.UTF8Type"
        );
    }

    #[test]
    fn cql_int_to_int32type() {
        assert_eq!(
            cql_to_marshal_type("int"),
            "org.apache.cassandra.db.marshal.Int32Type"
        );
    }

    #[test]
    fn cql_bigint_to_longtype() {
        assert_eq!(
            cql_to_marshal_type("bigint"),
            "org.apache.cassandra.db.marshal.LongType"
        );
    }

    #[test]
    fn cql_boolean_to_booleantype() {
        assert_eq!(
            cql_to_marshal_type("boolean"),
            "org.apache.cassandra.db.marshal.BooleanType"
        );
    }

    #[test]
    fn cql_uuid_to_uuidtype() {
        assert_eq!(
            cql_to_marshal_type("uuid"),
            "org.apache.cassandra.db.marshal.UUIDType"
        );
    }

    #[test]
    fn cql_timestamp_to_timestamptype() {
        assert_eq!(
            cql_to_marshal_type("timestamp"),
            "org.apache.cassandra.db.marshal.TimestampType"
        );
    }

    #[test]
    fn cql_counter_to_countertype() {
        assert_eq!(
            cql_to_marshal_type("counter"),
            "org.apache.cassandra.db.marshal.CounterColumnType"
        );
    }

    #[test]
    fn no_wildcard_default_for_new_variant() {
        // Every scalar name maps to a class; every non-scalar CqlType has no
        // scalar class (never a silent default).
        for name in [
            "text",
            "varchar",
            "int",
            "bigint",
            "boolean",
            "float",
            "double",
            "blob",
            "timestamp",
            "uuid",
            "timeuuid",
            "inet",
            "counter",
            "ascii",
            "decimal",
            "varint",
            "smallint",
            "tinyint",
            "date",
            "time",
            "duration",
        ] {
            let t = scalar_from_name(name).expect("scalar name parses");
            let class = scalar_marshal_class(&t).expect("scalar has a class");
            assert_eq!(cql_to_marshal_type(name), class);
        }
        let non_scalars = [
            CqlType::List(Box::new(CqlType::Int)),
            CqlType::Tuple(vec![CqlType::Int]),
            CqlType::Vector(Box::new(CqlType::Float), 3),
        ];
        for t in &non_scalars {
            assert_eq!(scalar_marshal_class(t), None);
        }
        assert_eq!(scalar_from_name("my_udt"), None);
    }

    #[test]
    fn cql_unknown_passthrough() {
        assert_eq!(cql_to_marshal_type("my_udt"), "my_udt");
    }

    #[test]
    fn cql_set_collection() {
        assert_eq!(
            cql_to_marshal_type("set<text>"),
            "org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.UTF8Type)"
        );
    }

    #[test]
    fn cql_list_collection() {
        assert_eq!(
            cql_to_marshal_type("list<int>"),
            "org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type)"
        );
    }

    #[test]
    fn cql_map_collection() {
        assert_eq!(
            cql_to_marshal_type("map<text, int>"),
            "org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.UTF8Type,org.apache.cassandra.db.marshal.Int32Type)"
        );
    }

    #[test]
    fn cql_frozen_type() {
        assert_eq!(
            cql_to_marshal_type("frozen<set<text>>"),
            "org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.UTF8Type))"
        );
    }

    /// The CQL insert fast path asks "is this column a non-frozen collection?"
    /// from the column's CQL type name instead of building the marshal class
    /// name with `cql_to_marshal_type` (one `String` per column per insert).
    /// This pins the two answers together: a divergence would either expand a
    /// frozen value or emit a path-less whole-value cell on a complex column,
    /// which the SSTable writer rejects.
    #[test]
    fn cql_name_multicell_agrees_with_marshal_class() {
        let cases = [
            "text",
            "varchar",
            "int",
            "bigint",
            "boolean",
            "uuid",
            "timestamp",
            "my_udt",
            "list<int>",
            "set<text>",
            "map<text, int>",
            "frozen<set<text>>",
            "frozen<map<text, int>>",
            "frozen<list<int>>",
            "FROZEN<SET<TEXT>>",
            "  list<int>  ",
            "frozen< frozen<list<int>> >",
            "tuple<int, text>",
            "vector<float, 3>",
            "<int>",
            "",
        ];
        for name in cases {
            let expected =
                ferrosa_sstable::marshal::is_multicell_collection(&cql_to_marshal_type(name));
            let got = ferrosa_sstable::marshal::cql_name_is_multicell_collection(name);
            assert_eq!(
                got, expected,
                "multicell classification diverged for {name:?}"
            );
        }
    }

    #[test]
    fn to_storage_schema_basic() {
        let mut columns = IndexMap::new();
        columns.insert(
            "id".to_string(),
            ColumnMetadata {
                name: "id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "name".to_string(),
            ColumnMetadata {
                name: "name".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );

        let table = TableMetadata {
            keyspace: "ks1".to_string(),
            name: "users".to_string(),
            id: uuid::Uuid::new_v4(),
            columns,
            partition_key: vec!["id".to_string()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        };

        let schema = table.to_storage_schema();
        assert_eq!(schema.keyspace, "ks1");
        assert_eq!(schema.table, "users");
        assert_eq!(schema.key_type, "org.apache.cassandra.db.marshal.UUIDType");
        assert_eq!(schema.regular_columns.len(), 1);
        assert_eq!(schema.regular_columns[0].name, "name");
        assert_eq!(
            schema.regular_columns[0].type_name,
            "org.apache.cassandra.db.marshal.UTF8Type"
        );
        assert!(schema.clustering_columns.is_empty());
        assert!(schema.static_columns.is_empty());
    }

    #[test]
    fn to_storage_schema_copies_compression_params() {
        let mut columns = IndexMap::new();
        columns.insert(
            "id".to_string(),
            ColumnMetadata {
                name: "id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );

        let mut params = TableParams::default();
        params.compression.insert(
            "class".to_string(),
            "org.apache.cassandra.io.compress.ZstdCompressor".to_string(),
        );
        params
            .compression
            .insert("compression_level".to_string(), "5".to_string());
        params
            .compression
            .insert("chunk_length_kb".to_string(), "32".to_string());

        let table = TableMetadata {
            keyspace: "ks1".to_string(),
            name: "compressed".to_string(),
            id: uuid::Uuid::new_v4(),
            columns,
            partition_key: vec!["id".to_string()],
            clustering_key: vec![],
            params,
            flags: HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        };

        let schema = table.to_storage_schema();
        assert_eq!(
            schema.extensions.get("compression.class"),
            Some(&"org.apache.cassandra.io.compress.ZstdCompressor".to_string())
        );
        assert_eq!(
            schema.extensions.get("compression.compression_level"),
            Some(&"5".to_string())
        );
        assert_eq!(
            schema.extensions.get("compression.chunk_length_kb"),
            Some(&"32".to_string())
        );
    }

    fn table_with_gc_grace(gc_grace_seconds: i32) -> TableMetadata {
        let mut columns = IndexMap::new();
        columns.insert(
            "id".to_string(),
            ColumnMetadata {
                name: "id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        let params = TableParams {
            gc_grace_seconds,
            ..TableParams::default()
        };
        TableMetadata {
            keyspace: "ks1".to_string(),
            name: "gc".to_string(),
            id: uuid::Uuid::new_v4(),
            columns,
            partition_key: vec!["id".to_string()],
            clustering_key: vec![],
            params,
            flags: HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        }
    }

    #[test]
    fn storage_schema_carries_authoritative_table_incarnation() {
        let mut table = table_with_gc_grace(60);
        table
            .extensions
            .insert("ferrosa.table_id".into(), uuid::Uuid::new_v4().to_string());
        assert_eq!(
            table.to_storage_schema().extensions.get("ferrosa.table_id"),
            Some(&table.id.to_string()),
            "storage provenance must use the authoritative UUID, not a caller-supplied extension"
        );
    }

    #[test]
    fn to_storage_schema_carries_gc_grace_seconds() {
        let schema = table_with_gc_grace(3_600).to_storage_schema();
        assert_eq!(schema.gc_grace_seconds(), Ok(Some(3_600)));
        let default = TableParams::default().gc_grace_seconds;
        let schema = table_with_gc_grace(default).to_storage_schema();
        assert_eq!(schema.gc_grace_seconds(), Ok(Some(default as u32)));
    }

    #[test]
    fn a_negative_gc_grace_is_not_carried_so_nothing_is_purged() {
        // A negative value is meaningless; carrying it as 0 would purge tombstones
        // immediately, the unsafe direction. Absent means "do not purge".
        let schema = table_with_gc_grace(-5).to_storage_schema();
        assert_eq!(schema.gc_grace_seconds(), Ok(None));
    }

    #[test]
    fn regular_and_static_storage_ordinals_follow_cassandra_column_name_order() {
        let mut columns = IndexMap::new();
        columns.insert(
            "pk".to_string(),
            ColumnMetadata {
                name: "pk".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "z_static".to_string(),
            ColumnMetadata {
                name: "z_static".to_string(),
                kind: ColumnKind::Static,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "a_static".to_string(),
            ColumnMetadata {
                name: "a_static".to_string(),
                kind: ColumnKind::Static,
                position: 1,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "v_text".to_string(),
            ColumnMetadata {
                name: "v_text".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "v_int".to_string(),
            ColumnMetadata {
                name: "v_int".to_string(),
                kind: ColumnKind::Regular,
                position: 1,
                column_type: "int".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );

        let table = TableMetadata {
            keyspace: "ks".to_string(),
            name: "mixed_cells".to_string(),
            id: uuid::Uuid::new_v4(),
            columns,
            partition_key: vec!["pk".to_string()],
            clustering_key: vec![],
            params: TableParams::default(),
            flags: HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        };

        let schema = table.to_storage_schema();
        assert_eq!(schema.static_columns[0].name, "a_static");
        assert_eq!(schema.static_columns[1].name, "z_static");
        assert_eq!(schema.regular_columns[0].name, "v_int");
        assert_eq!(schema.regular_columns[1].name, "v_text");
        assert_eq!(table.storage_column_index("a_static"), Some(0));
        assert_eq!(table.storage_column_index("z_static"), Some(1));
        assert_eq!(table.storage_column_index("v_int"), Some(2));
        assert_eq!(table.storage_column_index("v_text"), Some(3));
    }

    #[test]
    fn to_storage_schema_composite_key() {
        let mut columns = IndexMap::new();
        columns.insert(
            "tenant".to_string(),
            ColumnMetadata {
                name: "tenant".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "user_id".to_string(),
            ColumnMetadata {
                name: "user_id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 1,
                column_type: "uuid".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
        );
        columns.insert(
            "ts".to_string(),
            ColumnMetadata {
                name: "ts".to_string(),
                kind: ColumnKind::Clustering,
                position: 0,
                column_type: "timestamp".to_string(),
                clustering_order: ClusteringOrder::Desc,
                mask: None,
                char_width: None,
            },
        );

        let table = TableMetadata {
            keyspace: "ks".to_string(),
            name: "events".to_string(),
            id: uuid::Uuid::new_v4(),
            columns,
            partition_key: vec!["tenant".to_string(), "user_id".to_string()],
            clustering_key: vec![("ts".to_string(), ClusteringOrder::Desc)],
            params: TableParams::default(),
            flags: HashSet::new(),
            extensions: HashMap::new(),
            is_system: false,
        };

        let schema = table.to_storage_schema();
        assert!(schema
            .key_type
            .starts_with("org.apache.cassandra.db.marshal.CompositeType("));
        assert!(schema.key_type.contains("UTF8Type"));
        assert!(schema.key_type.contains("UUIDType"));
        assert_eq!(schema.clustering_columns.len(), 1);
        assert_eq!(schema.clustering_columns[0].name, "ts");
        assert_eq!(
            schema.clustering_columns[0].type_name,
            "org.apache.cassandra.db.marshal.TimestampType"
        );
    }
}

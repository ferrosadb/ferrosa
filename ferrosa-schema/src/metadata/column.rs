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

//! Column metadata types.

use serde::{Deserialize, Serialize};

/// Metadata for a single column within a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMetadata {
    /// Column name.
    pub name: String,
    /// Column kind (partition key, clustering, regular, static).
    pub kind: ColumnKind,
    /// Position within its kind group (e.g., 0 for first partition key column).
    pub position: i32,
    /// CQL type name (e.g., "text", "int", "frozen<map<text, text>>").
    pub column_type: String,
    /// Clustering order for clustering columns; `None` for non-clustering columns.
    pub clustering_order: ClusteringOrder,
    /// Optional dynamic data masking configuration.
    pub mask: Option<ColumnMask>,
    /// Declared fixed width for PostgreSQL's `char(n)` / `character(n)`.
    ///
    /// `None` for every other type, and for a table created before this field
    /// existed — `#[serde(default)]` makes an absent value deserialize to `None`,
    /// so an old persisted schema loads unchanged and does not need a migration.
    /// A value here means the column is blank-padded to this many characters on
    /// write AND on read, so a stored value and a returned value agree and
    /// `'ab'` compares equal to `'ab  '`.
    ///
    /// Binary encodings (Raft log entries, snapshots, Raft RPCs) are bincode,
    /// which is positional and ignores `#[serde(default)]`, so this field has
    /// two binary layouts; see [`char_width_wire`]. Human-readable formats
    /// (JSON) always carry it.
    #[serde(default, with = "char_width_wire")]
    pub char_width: Option<u32>,
}

/// The two binary layouts of [`ColumnMetadata`], and the switch between them.
///
/// v0.41.4 and every earlier release encode `ColumnMetadata` without
/// `char_width`. Bincode has no field names, so a reader that expects the
/// field misreads every byte after it, and a reader that does not expect it
/// misreads a record that has it. A binary record is therefore in exactly one
/// of two layouts:
///
/// - [`ColumnLayout::PreCharWidth`](char_width_wire::ColumnLayout::PreCharWidth) -- v0.41.4's bytes: the field is absent
///   and reads back as `None`. Only a value whose every column has
///   `char_width: None` can be written this way.
/// - [`ColumnLayout::CharWidth`](char_width_wire::ColumnLayout::CharWidth) -- the field is present, as a bincode
///   `Option<u32>`.
///
/// Nothing in the bytes says which; the container does (the Raft log entry's
/// format byte), or the reader tries the layouts in a fixed order. The layout
/// is a thread-local switch because the field sits several levels inside the
/// values that carry it (`RaftOp` -> `TableMetadata` -> `ColumnMetadata`),
/// and duplicating those types per layout would fork the whole schema.
/// Encode and decode are synchronous, so the switch cannot leak across an
/// `await`. Writers use [`encode_lossless_pre_char_width_first`](char_width_wire::encode_lossless_pre_char_width_first): the old
/// layout whenever it loses nothing, so a peer or rolled-back node on v0.41.4
/// still reads what this build writes.
pub mod char_width_wire {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::cell::Cell;

    /// The binary layout of a [`super::ColumnMetadata`].
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum ColumnLayout {
        /// v0.41.4 and earlier: no `char_width` on the wire.
        PreCharWidth,
        /// `char_width` encoded as a bincode `Option<u32>`.
        CharWidth,
    }

    thread_local! {
        static READ: Cell<ColumnLayout> = const { Cell::new(ColumnLayout::CharWidth) };
        static WRITE: Cell<ColumnLayout> = const { Cell::new(ColumnLayout::CharWidth) };
        static REFUSED: Cell<bool> = const { Cell::new(false) };
    }

    /// Restores a layout switch on drop, even if the closure panics.
    struct Restore {
        cell: &'static std::thread::LocalKey<Cell<ColumnLayout>>,
        previous: ColumnLayout,
    }

    impl Drop for Restore {
        fn drop(&mut self) {
            self.cell.with(|c| c.set(self.previous));
        }
    }

    fn with_layout<R>(
        cell: &'static std::thread::LocalKey<Cell<ColumnLayout>>,
        layout: ColumnLayout,
        f: impl FnOnce() -> R,
    ) -> R {
        let _restore = Restore {
            cell,
            previous: cell.with(|c| c.replace(layout)),
        };
        f()
    }

    /// Run `decode` reading every binary `ColumnMetadata` in `layout`.
    pub fn read_in<R>(layout: ColumnLayout, decode: impl FnOnce() -> R) -> R {
        with_layout(&READ, layout, decode)
    }

    /// Encode with `encode` in [`ColumnLayout::PreCharWidth`] when that loses
    /// nothing, else in [`ColumnLayout::CharWidth`]; returns the bytes and the
    /// layout they are in.
    ///
    /// The old layout cannot express a width, so a column with
    /// `char_width: Some(_)` refuses it, and the value is encoded again in the
    /// current layout. Any other encoding error is returned as it is.
    pub fn encode_lossless_pre_char_width_first<T, E>(
        encode: impl Fn() -> Result<T, E>,
    ) -> Result<(T, ColumnLayout), E> {
        REFUSED.with(|r| r.set(false));
        let first = with_layout(&WRITE, ColumnLayout::PreCharWidth, &encode);
        let refused = REFUSED.with(|r| r.replace(false));
        match first {
            Ok(bytes) => Ok((bytes, ColumnLayout::PreCharWidth)),
            Err(_) if refused => {
                let bytes = with_layout(&WRITE, ColumnLayout::CharWidth, encode)?;
                Ok((bytes, ColumnLayout::CharWidth))
            }
            Err(error) => Err(error),
        }
    }

    /// Serde adapter for [`super::ColumnMetadata::char_width`].
    pub fn serialize<S: Serializer>(value: &Option<u32>, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() || WRITE.with(Cell::get) == ColumnLayout::CharWidth {
            return value.serialize(serializer);
        }
        match value {
            // Unit is zero bytes in bincode: exactly v0.41.4's layout.
            None => serializer.serialize_unit(),
            Some(width) => {
                REFUSED.with(|r| r.set(true));
                Err(serde::ser::Error::custom(format!(
                    "char_width {width} cannot be written in the pre-char_width column layout"
                )))
            }
        }
    }

    /// Serde adapter for [`super::ColumnMetadata::char_width`].
    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<u32>, D::Error> {
        if deserializer.is_human_readable() || READ.with(Cell::get) == ColumnLayout::CharWidth {
            return Option::<u32>::deserialize(deserializer);
        }
        <()>::deserialize(deserializer)?;
        Ok(None)
    }
}

/// The kind of a column within a table's schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnKind {
    /// Part of the partition key.
    PartitionKey,
    /// A clustering column that determines row ordering within a partition.
    Clustering,
    /// A regular (non-key, non-static) column.
    Regular,
    /// A static column shared across all rows in a partition.
    Static,
}

/// Clustering order for a clustering column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ClusteringOrder {
    /// Ascending order (default).
    Asc,
    /// Descending order.
    Desc,
    /// Not a clustering column.
    None,
}

/// Dynamic data masking configuration for a column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMask {
    /// Masking function name (e.g., "mask_default", "mask_replace").
    pub function_name: String,
    /// Arguments passed to the masking function.
    pub arguments: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_metadata_construction() {
        let col = ColumnMetadata {
            name: "user_id".to_string(),
            kind: ColumnKind::PartitionKey,
            position: 0,
            column_type: "uuid".to_string(),
            clustering_order: ClusteringOrder::None,
            mask: None,
            char_width: None,
        };

        assert_eq!(col.name, "user_id");
        assert_eq!(col.kind, ColumnKind::PartitionKey);
        assert_eq!(col.position, 0);
        assert_eq!(col.column_type, "uuid");
        assert_eq!(col.clustering_order, ClusteringOrder::None);
        assert!(col.mask.is_none());
    }

    #[test]
    fn column_metadata_with_mask() {
        let col = ColumnMetadata {
            name: "email".to_string(),
            kind: ColumnKind::Regular,
            position: 0,
            column_type: "text".to_string(),
            clustering_order: ClusteringOrder::None,
            mask: Some(ColumnMask {
                function_name: "mask_default".to_string(),
                arguments: vec![],
            }),
            char_width: None,
        };

        assert!(col.mask.is_some());
        let mask = col.mask.as_ref().unwrap();
        assert_eq!(mask.function_name, "mask_default");
        assert!(mask.arguments.is_empty());
    }

    #[test]
    fn column_mask_with_arguments() {
        let mask = ColumnMask {
            function_name: "mask_replace".to_string(),
            arguments: vec!["***".to_string(), "text".to_string()],
        };

        assert_eq!(mask.function_name, "mask_replace");
        assert_eq!(mask.arguments.len(), 2);
        assert_eq!(mask.arguments[0], "***");
    }

    #[test]
    fn column_kind_all_variants() {
        let kinds = [
            ColumnKind::PartitionKey,
            ColumnKind::Clustering,
            ColumnKind::Regular,
            ColumnKind::Static,
        ];
        // Verify all variants are distinct
        for (i, a) in kinds.iter().enumerate() {
            for (j, b) in kinds.iter().enumerate() {
                if i == j {
                    assert_eq!(a, b);
                } else {
                    assert_ne!(a, b);
                }
            }
        }
    }

    #[test]
    fn clustering_order_all_variants() {
        let orders = [
            ClusteringOrder::Asc,
            ClusteringOrder::Desc,
            ClusteringOrder::None,
        ];
        for (i, a) in orders.iter().enumerate() {
            for (j, b) in orders.iter().enumerate() {
                if i == j {
                    assert_eq!(a, b);
                } else {
                    assert_ne!(a, b);
                }
            }
        }
    }

    #[test]
    fn column_metadata_serde_roundtrip() {
        let col = ColumnMetadata {
            name: "ts".to_string(),
            kind: ColumnKind::Clustering,
            position: 0,
            column_type: "timestamp".to_string(),
            clustering_order: ClusteringOrder::Desc,
            mask: Some(ColumnMask {
                function_name: "mask_default".to_string(),
                arguments: vec![],
            }),
            char_width: None,
        };

        let json = serde_json::to_string(&col).expect("serialize");
        let deserialized: ColumnMetadata = serde_json::from_str(&json).expect("deserialize");

        assert_eq!(col, deserialized);
    }

    /// A table's columns travel in Raft log entries, which are bincode. Bincode
    /// has no field names, so a field skipped when empty shifts every byte
    /// after it, and the entry no longer decodes: CI saw "raft log entry 3 is
    /// unreadable" on the first CreateTable after `char_width` was added with
    /// `skip_serializing_if`.
    #[test]
    fn column_metadata_bincode_roundtrip_with_and_without_char_width() {
        let columns = vec![
            ColumnMetadata {
                name: "id".to_string(),
                kind: ColumnKind::PartitionKey,
                position: 0,
                column_type: "int".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: None,
            },
            ColumnMetadata {
                name: "code".to_string(),
                kind: ColumnKind::Regular,
                position: 0,
                column_type: "text".to_string(),
                clustering_order: ClusteringOrder::None,
                mask: None,
                char_width: Some(4),
            },
        ];

        let bytes = bincode::serialize(&columns).expect("serialize");
        let decoded: Vec<ColumnMetadata> = bincode::deserialize(&bytes).expect("deserialize");

        assert_eq!(columns, decoded);
    }

    /// v0.41.4's `ColumnMetadata`, frozen field for field (654dde26c).
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct ColumnMetadataV0_41_4 {
        name: String,
        kind: ColumnKind,
        position: i32,
        column_type: String,
        clustering_order: ClusteringOrder,
        mask: Option<ColumnMask>,
    }

    fn masked_column(char_width: Option<u32>) -> ColumnMetadata {
        ColumnMetadata {
            name: "ssn".to_string(),
            kind: ColumnKind::Regular,
            position: 2,
            column_type: "text".to_string(),
            clustering_order: ClusteringOrder::None,
            mask: Some(ColumnMask {
                function_name: "mask_default".to_string(),
                arguments: vec!["x".to_string()],
            }),
            char_width,
        }
    }

    fn v0_41_4_bytes() -> Vec<u8> {
        bincode::serialize(&ColumnMetadataV0_41_4 {
            name: "ssn".to_string(),
            kind: ColumnKind::Regular,
            position: 2,
            column_type: "text".to_string(),
            clustering_order: ClusteringOrder::None,
            mask: Some(ColumnMask {
                function_name: "mask_default".to_string(),
                arguments: vec!["x".to_string()],
            }),
        })
        .unwrap()
    }

    #[test]
    fn a_column_without_char_width_is_written_in_the_v0_41_4_layout() {
        use char_width_wire::{encode_lossless_pre_char_width_first, ColumnLayout};
        let column = masked_column(None);
        let (bytes, layout) =
            encode_lossless_pre_char_width_first(|| bincode::serialize(&column)).unwrap();
        assert_eq!(layout, ColumnLayout::PreCharWidth);
        assert_eq!(bytes, v0_41_4_bytes());
    }

    #[test]
    fn a_column_with_char_width_falls_back_to_the_current_layout() {
        use char_width_wire::{encode_lossless_pre_char_width_first, read_in, ColumnLayout};
        let column = masked_column(Some(4));
        let (bytes, layout) =
            encode_lossless_pre_char_width_first(|| bincode::serialize(&column)).unwrap();
        assert_eq!(layout, ColumnLayout::CharWidth);
        assert_eq!(bytes, bincode::serialize(&column).unwrap());
        let back: ColumnMetadata =
            read_in(ColumnLayout::CharWidth, || bincode::deserialize(&bytes)).unwrap();
        assert_eq!(back, column);
    }

    #[test]
    fn v0_41_4_bytes_read_back_with_char_width_none() {
        use char_width_wire::{read_in, ColumnLayout};
        let back: ColumnMetadata = read_in(ColumnLayout::PreCharWidth, || {
            bincode::deserialize(&v0_41_4_bytes())
        })
        .unwrap();
        assert_eq!(back, masked_column(None));
    }

    /// The layout switch is scoped: it is restored after the closure, so a
    /// later decode on the same thread reads the current layout again.
    #[test]
    fn the_read_layout_is_restored_after_the_closure() {
        use char_width_wire::{read_in, ColumnLayout};
        let current = bincode::serialize(&masked_column(Some(7))).unwrap();
        let _ignored: Result<ColumnMetadata, _> = read_in(ColumnLayout::PreCharWidth, || {
            bincode::deserialize(&current)
        });
        let back: ColumnMetadata = bincode::deserialize(&current).unwrap();
        assert_eq!(back.char_width, Some(7));
    }

    /// JSON names its fields, so it always carries `char_width`, and a
    /// document from before the field reads it as `None`.
    #[test]
    fn json_always_carries_char_width_and_defaults_it() {
        let json = serde_json::to_value(masked_column(Some(4))).unwrap();
        assert_eq!(json["char_width"], 4);
        let mut old = serde_json::to_value(masked_column(None)).unwrap();
        old.as_object_mut().unwrap().remove("char_width");
        let back: ColumnMetadata = serde_json::from_value(old).unwrap();
        assert_eq!(back.char_width, None);
    }

    #[test]
    fn column_kind_serde_roundtrip() {
        for kind in &[
            ColumnKind::PartitionKey,
            ColumnKind::Clustering,
            ColumnKind::Regular,
            ColumnKind::Static,
        ] {
            let json = serde_json::to_string(kind).expect("serialize");
            let deserialized: ColumnKind = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(*kind, deserialized);
        }
    }

    #[test]
    fn clustering_order_serde_roundtrip() {
        for order in &[
            ClusteringOrder::Asc,
            ClusteringOrder::Desc,
            ClusteringOrder::None,
        ] {
            let json = serde_json::to_string(order).expect("serialize");
            let deserialized: ClusteringOrder = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(*order, deserialized);
        }
    }

    #[test]
    fn column_metadata_clone_eq() {
        let col = ColumnMetadata {
            name: "val".to_string(),
            kind: ColumnKind::Regular,
            position: 2,
            column_type: "int".to_string(),
            clustering_order: ClusteringOrder::None,
            mask: None,
            char_width: None,
        };

        let cloned = col.clone();
        assert_eq!(col, cloned);
    }

    #[test]
    fn column_kind_is_hashable() {
        use std::collections::HashSet;
        let mut set = HashSet::new();
        set.insert(ColumnKind::PartitionKey);
        set.insert(ColumnKind::Clustering);
        set.insert(ColumnKind::Regular);
        set.insert(ColumnKind::Static);
        assert_eq!(set.len(), 4);
    }
}

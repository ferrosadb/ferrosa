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

//! Index metadata for secondary indexes.

use ferrosa_index::{FilterPredicate, IndexType};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Metadata describing a secondary index on a table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMetadata {
    /// Keyspace the indexed table belongs to.
    pub keyspace: String,
    /// Table the index is built on.
    pub table: String,
    /// Name of the index.
    pub name: String,
    /// Type of index (BTree, Hash, Composite, etc.).
    pub index_type: IndexType,
    /// Columns targeted by this index.
    pub target_columns: Vec<String>,
    /// Optional filter predicate for partial indexes.
    pub filter_predicate: Option<FilterPredicate>,
    /// Additional index options (implementation-specific).
    pub options: HashMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_index::FilterOp;

    fn make_index(name: &str, index_type: IndexType, columns: Vec<&str>) -> IndexMetadata {
        IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: name.into(),
            index_type,
            target_columns: columns.into_iter().map(String::from).collect(),
            filter_predicate: None,
            options: HashMap::new(),
        }
    }

    #[test]
    fn index_metadata_serde_roundtrip() {
        let meta = IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_email".into(),
            index_type: IndexType::BTree,
            target_columns: vec!["email".into()],
            filter_predicate: None,
            options: HashMap::new(),
        };
        let json = serde_json::to_string(&meta).unwrap();
        let back: IndexMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(meta.name, back.name);
        assert_eq!(meta.target_columns, back.target_columns);
    }

    #[test]
    fn index_metadata_with_filter() {
        let meta = IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_active".into(),
            index_type: IndexType::Filtered,
            target_columns: vec!["email".into()],
            filter_predicate: Some(FilterPredicate::single(2, FilterOp::Eq, b"active".to_vec())),
            options: HashMap::new(),
        };
        let json = serde_json::to_string(&meta).unwrap();
        let back: IndexMetadata = serde_json::from_str(&json).unwrap();
        assert!(back.filter_predicate.is_some());
    }

    #[test]
    fn index_metadata_hash_roundtrip_all_fields() {
        let mut opts = HashMap::new();
        opts.insert("capacity".into(), "1024".into());
        let meta = IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_hash".into(),
            index_type: IndexType::Hash,
            target_columns: vec!["user_id".into()],
            filter_predicate: None,
            options: opts,
        };
        let json = serde_json::to_string(&meta).unwrap();
        let back: IndexMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(back.keyspace, "ks");
        assert_eq!(back.table, "tbl");
        assert_eq!(back.name, "idx_hash");
        assert!(matches!(back.index_type, IndexType::Hash));
        assert_eq!(back.target_columns, vec!["user_id"]);
        assert!(back.filter_predicate.is_none());
        assert_eq!(
            back.options.get("capacity").map(String::as_str),
            Some("1024")
        );
    }

    #[test]
    fn index_metadata_composite_roundtrip_all_fields() {
        let meta = make_index("idx_comp", IndexType::Composite, vec!["a", "b", "c"]);
        let json = serde_json::to_string(&meta).unwrap();
        let back: IndexMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(back.keyspace, "ks");
        assert_eq!(back.table, "tbl");
        assert_eq!(back.name, "idx_comp");
        assert!(matches!(back.index_type, IndexType::Composite));
        assert_eq!(back.target_columns, vec!["a", "b", "c"]);
        assert!(back.filter_predicate.is_none());
        assert!(back.options.is_empty());
    }

    #[test]
    fn index_metadata_phonetic_roundtrip_all_fields() {
        let meta = make_index("idx_phonetic", IndexType::Phonetic, vec!["last_name"]);
        let json = serde_json::to_string(&meta).unwrap();
        let back: IndexMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(back.keyspace, "ks");
        assert_eq!(back.table, "tbl");
        assert_eq!(back.name, "idx_phonetic");
        assert!(matches!(back.index_type, IndexType::Phonetic));
        assert_eq!(back.target_columns, vec!["last_name"]);
        assert!(back.filter_predicate.is_none());
        assert!(back.options.is_empty());
    }

    #[test]
    fn index_metadata_filtered_roundtrip_all_fields() {
        let meta = IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_filtered".into(),
            index_type: IndexType::Filtered,
            target_columns: vec!["status".into()],
            filter_predicate: Some(FilterPredicate::single(0, FilterOp::Eq, b"active".to_vec())),
            options: HashMap::new(),
        };
        let json = serde_json::to_string(&meta).unwrap();
        let back: IndexMetadata = serde_json::from_str(&json).unwrap();
        assert_eq!(back.keyspace, "ks");
        assert_eq!(back.table, "tbl");
        assert_eq!(back.name, "idx_filtered");
        assert!(matches!(back.index_type, IndexType::Filtered));
        assert_eq!(back.target_columns, vec!["status"]);
        let pred = back.filter_predicate.unwrap();
        assert_eq!(pred.clauses().len(), 1);
        let clause = &pred.clauses()[0];
        assert_eq!(clause.column_position, 0);
        assert!(matches!(clause.op, FilterOp::Eq));
        assert_eq!(clause.value, b"active");
    }

    /// A persisted index metadata row carrying a multi-column conjunction
    /// predicate round-trips through serde (the shape stored in
    /// `system_schema.indexes`).
    #[test]
    fn index_metadata_conjunction_roundtrip() {
        use ferrosa_index::FilterClause;
        let meta = IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_conj".into(),
            index_type: IndexType::Filtered,
            target_columns: vec!["name".into()],
            filter_predicate: Some(FilterPredicate::conjunction(vec![
                FilterClause::new(1, FilterOp::Gt, vec![0, 0, 0, 21]),
                FilterClause::new(2, FilterOp::Eq, b"eng".to_vec()),
            ])),
            options: HashMap::new(),
        };
        let json = serde_json::to_string(&meta).unwrap();
        let back: IndexMetadata = serde_json::from_str(&json).unwrap();
        let pred = back.filter_predicate.unwrap();
        assert_eq!(pred.clauses().len(), 2);
        assert_eq!(pred.clauses()[0].column_position, 1);
        assert!(matches!(pred.clauses()[0].op, FilterOp::Gt));
        assert_eq!(pred.clauses()[1].column_position, 2);
        assert_eq!(pred.clauses()[1].value, b"eng");
    }

    /// Backward-compatible decode: a legacy single-clause flat JSON row (the
    /// exact shape the old `FilterPredicate` serialized) still deserializes into
    /// an `IndexMetadata` with a one-clause conjunction.
    #[test]
    fn index_metadata_legacy_single_clause_predicate_decodes() {
        let legacy = r#"{
            "keyspace":"ks","table":"tbl","name":"idx_legacy",
            "index_type":"Filtered","target_columns":["status"],
            "filter_predicate":{"column_position":3,"op":"Eq","value":[97,99,116,105,118,101]},
            "options":{}
        }"#;
        let back: IndexMetadata = serde_json::from_str(legacy).unwrap();
        let pred = back.filter_predicate.unwrap();
        assert_eq!(pred.clauses().len(), 1);
        assert_eq!(pred.clauses()[0].column_position, 3);
        assert!(matches!(pred.clauses()[0].op, FilterOp::Eq));
        assert_eq!(pred.clauses()[0].value, b"active");
    }

    #[test]
    fn bincode_roundtrip_index_metadata_with_predicate() {
        let meta = IndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_partial".into(),
            index_type: IndexType::Filtered,
            target_columns: vec!["status".into()],
            filter_predicate: Some(FilterPredicate::single(0, FilterOp::Eq, b"active".to_vec())),
            options: std::collections::HashMap::new(),
        };
        let encoded = bincode::serialize(&meta).expect("bincode serialize");
        let decoded: IndexMetadata = bincode::deserialize(&encoded).expect("bincode deserialize");
        assert_eq!(decoded.name, meta.name);
        let pred = decoded.filter_predicate.unwrap();
        assert_eq!(pred.clauses().len(), 1);
        assert_eq!(pred.clauses()[0].column_position, 0);
        assert!(matches!(pred.clauses()[0].op, FilterOp::Eq));
        assert_eq!(pred.clauses()[0].value, b"active");
    }

    #[test]
    fn bincode_decodes_legacy_flat_predicate_via_index_metadata() {
        use ferrosa_index::FilterOp as FO;

        #[derive(serde::Serialize, serde::Deserialize)]
        struct OldFilterPredicate {
            column_position: usize,
            op: FO,
            value: Vec<u8>,
        }
        #[derive(serde::Serialize)]
        struct OldIndexMetadata {
            keyspace: String,
            table: String,
            name: String,
            index_type: IndexType,
            target_columns: Vec<String>,
            filter_predicate: Option<OldFilterPredicate>,
            options: std::collections::HashMap<String, String>,
        }

        let old_meta = OldIndexMetadata {
            keyspace: "ks".into(),
            table: "tbl".into(),
            name: "idx_legacy".into(),
            index_type: IndexType::Filtered,
            target_columns: vec!["status".into()],
            filter_predicate: Some(OldFilterPredicate {
                column_position: 5,
                op: FO::Gt,
                value: vec![0, 0, 0, 10],
            }),
            options: std::collections::HashMap::new(),
        };

        let legacy_bytes = bincode::serialize(&old_meta).expect("serialize legacy IndexMetadata");
        let decoded: IndexMetadata = bincode::deserialize(&legacy_bytes)
            .expect("deserialize legacy IndexMetadata into new type");
        let pred = decoded.filter_predicate.expect("predicate present");
        assert_eq!(pred.clauses().len(), 1);
        assert_eq!(pred.clauses()[0].column_position, 5);
        assert!(matches!(pred.clauses()[0].op, FilterOp::Gt));
        assert_eq!(pred.clauses()[0].value, vec![0, 0, 0, 10]);
    }
}

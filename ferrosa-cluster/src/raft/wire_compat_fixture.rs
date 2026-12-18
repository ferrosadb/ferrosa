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

//! The schema values behind the v0.41.4 golden bytes in `testdata/v0_41_4/`.
//!
//! Those files were produced by running v0.41.4's own encoders (commit
//! 654dde26c: `SledLogStore::serialize_entry`, `encode_snapshot`,
//! `bincode::serialize` of an `AppendEntriesRequest`, and
//! `encode_forwarded_command(_, false)`) over exactly these values, built there
//! with a `ColumnMetadata` that had no `char_width`. The builders here must
//! stay field-for-field identical to that capture: the only difference allowed
//! is `char_width`, which a v0.41.4 value cannot carry and so reads back as
//! `None`.

use std::collections::{HashMap, HashSet};

use ferrosa_schema::metadata::column::{ClusteringOrder, ColumnKind, ColumnMask, ColumnMetadata};
use ferrosa_schema::metadata::table::{TableFlag, TableMetadata, TableParams, TableUpdates};
use openraft::raft::AppendEntriesRequest;
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, Vote};
use uuid::Uuid;

use super::{FerrosRaftConfig, RaftCommand, RaftOp};

/// v0.41.4 `SledLogStore::serialize_entry` of [`entries`]`[0]` (CreateTable).
pub(crate) const V0_41_4_LOG_ENTRY_CREATE_TABLE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/log_entry_create_table_v0_41_4.bin"
));
/// v0.41.4 `SledLogStore::serialize_entry` of [`entries`]`[1]` (AlterTable).
pub(crate) const V0_41_4_LOG_ENTRY_ALTER_TABLE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/log_entry_alter_table_v0_41_4.bin"
));
/// v0.41.4 `encode_snapshot` of a `RaftState::default()` holding [`table`] at
/// `("ks", "golden")`, `last_applied` = [`log_id`]`(8)`, default membership.
pub(crate) const V0_41_4_SNAPSHOT: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/snapshot_payload_with_table_v0_41_4.bin"
));
/// v0.41.4 `bincode::serialize` of [`append_entries`].
pub(crate) const V0_41_4_APPEND_ENTRIES: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/append_entries_v0_41_4.bin"
));
/// v0.41.4 `encode_forwarded_command(_, false)` of the CreateTable command.
pub(crate) const V0_41_4_FORWARDED_CREATE_TABLE: &[u8] = include_bytes!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/forwarded_create_table_v0_41_4.bin"
));

pub(crate) fn column(
    name: &str,
    kind: ColumnKind,
    ty: &str,
    order: ClusteringOrder,
    masked: bool,
) -> ColumnMetadata {
    ColumnMetadata {
        name: name.to_string(),
        kind,
        position: 0,
        column_type: ty.to_string(),
        clustering_order: order,
        mask: masked.then(|| ColumnMask {
            function_name: "mask_default".to_string(),
            arguments: vec!["x".to_string()],
        }),
        char_width: None,
    }
}

/// The captured table: a one-character column name (`k`) on purpose, because
/// its length byte is `1`, which is a valid `Option` tag -- the case where a
/// misaligned read does not fail on its first byte.
pub(crate) fn table() -> TableMetadata {
    let mut columns = indexmap::IndexMap::new();
    for c in [
        column(
            "k",
            ColumnKind::PartitionKey,
            "int",
            ClusteringOrder::None,
            false,
        ),
        column(
            "ssn",
            ColumnKind::Regular,
            "text",
            ClusteringOrder::None,
            true,
        ),
        column(
            "ck",
            ColumnKind::Clustering,
            "timestamp",
            ClusteringOrder::Desc,
            false,
        ),
    ] {
        columns.insert(c.name.clone(), c);
    }
    TableMetadata {
        keyspace: "ks".to_string(),
        name: "golden".to_string(),
        id: Uuid::from_u128(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef),
        columns,
        partition_key: vec!["k".to_string()],
        clustering_key: vec![("ck".to_string(), ClusteringOrder::Desc)],
        params: TableParams::default(),
        flags: HashSet::from([TableFlag::Compound]),
        extensions: HashMap::new(),
        is_system: false,
    }
}

pub(crate) fn log_id(index: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(3, 1), index)
}

/// `[CreateTable @7, AlterTable(add v) @8]`.
pub(crate) fn entries() -> Vec<Entry<FerrosRaftConfig>> {
    let schema_version = Uuid::from_u128(0xfeed_face_cafe_beef_0000_0000_0000_0001);
    vec![
        Entry {
            log_id: log_id(7),
            payload: EntryPayload::Normal(RaftCommand {
                op: RaftOp::CreateTable(Box::new(table())),
                schema_version,
            }),
        },
        Entry {
            log_id: log_id(8),
            payload: EntryPayload::Normal(RaftCommand {
                op: RaftOp::AlterTable {
                    keyspace: "ks".to_string(),
                    table: "golden".to_string(),
                    updates: Box::new(TableUpdates {
                        params: None,
                        add_columns: vec![column(
                            "v",
                            ColumnKind::Regular,
                            "text",
                            ClusteringOrder::None,
                            false,
                        )],
                        drop_columns: vec![],
                        extensions: None,
                    }),
                },
                schema_version,
            }),
        },
    ]
}

pub(crate) fn append_entries() -> AppendEntriesRequest<FerrosRaftConfig> {
    AppendEntriesRequest {
        vote: Vote::new_committed(3, 1),
        prev_log_id: Some(log_id(6)),
        entries: entries(),
        leader_commit: Some(log_id(6)),
    }
}

/// [`entries`] with a `char(4)` column, the value only the current layout can
/// carry.
pub(crate) fn entries_with_char_width() -> Vec<Entry<FerrosRaftConfig>> {
    let mut entries = entries();
    if let EntryPayload::Normal(RaftCommand {
        op: RaftOp::CreateTable(table),
        ..
    }) = &mut entries[0].payload
    {
        let ssn = table.columns.get_mut("ssn").expect("fixture has ssn");
        ssn.column_type = "text".to_string();
        ssn.char_width = Some(4);
    } else {
        panic!("fixture entry 0 must be CreateTable");
    }
    entries
}

/// Structural equality for values whose types do not implement `PartialEq`
/// (`TableMetadata`): compare their JSON trees, which ignore `HashMap`
/// iteration order and include every field.
pub(crate) fn json<T: serde::Serialize>(value: &T) -> serde_json::Value {
    serde_json::to_value(value).expect("fixture value serializes to JSON")
}

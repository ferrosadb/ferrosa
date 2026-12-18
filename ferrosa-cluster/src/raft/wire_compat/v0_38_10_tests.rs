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

//! Golden bytes from the ferrosa that ferrosa-installer 0.8.5 ships
//! (v2026.12.04.0602, commit 9204ae8ab, `0.38.10-nightly`), the oldest build
//! an in-place upgrade to this one starts from.
//!
//! They were captured by running 9204ae8ab's own encoders over the values in
//! `crate::raft::wire_compat_fixture` (built there field for field, with no
//! `char_width`, which 0.38.10's `ColumnMetadata` does not have):
//! `SledLogStore::serialize_entry`, `encode_snapshot`, `bincode::serialize` of
//! an `AppendEntriesRequest`, `encode_forwarded_command` in both encodings,
//! and `DdlOperation::CreateTable(..).to_bytes()` (the JSON a follower sends
//! its leader as `PairDdlForward`).
//!
//! Every binary Raft surface came out byte-identical to the v0.41.4 capture,
//! so the v0.41.4 golden tests (`char_width_*_tests.rs`, `snapshot_tests.rs`)
//! hold for 0.38.10 too. The first test pins that: if a future capture ever
//! diverges, it fails here and 0.38.10 needs its own decode tests. The JSON
//! `PairDdlForward` body has no v0.41.4 twin and is decoded here.

use crate::pair::ddl::DdlOperation;
use crate::raft::wire_compat_fixture::{json, table};

macro_rules! fixture {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/",
            $name
        ))
        .as_slice()
    };
}

/// `(0.38.10 capture, v0.41.4 fixture)` for every binary Raft surface.
const SAME_AS_V0_41_4: &[(&str, &[u8], &[u8])] = &[
    (
        "log entry CreateTable",
        fixture!("log_entry_create_table_v0_38_10.bin"),
        fixture!("log_entry_create_table_v0_41_4.bin"),
    ),
    (
        "log entry AlterTable",
        fixture!("log_entry_alter_table_v0_38_10.bin"),
        fixture!("log_entry_alter_table_v0_41_4.bin"),
    ),
    (
        "snapshot payload",
        fixture!("snapshot_payload_with_table_v0_38_10.bin"),
        fixture!("snapshot_payload_with_table_v0_41_4.bin"),
    ),
    (
        "AppendEntries",
        fixture!("append_entries_v0_38_10.bin"),
        fixture!("append_entries_v0_41_4.bin"),
    ),
    (
        "forwarded CreateTable (bincode)",
        fixture!("forwarded_create_table_v0_38_10.bin"),
        fixture!("forwarded_create_table_v0_41_4.bin"),
    ),
    (
        "forwarded CreateTable (Cap'n Proto)",
        fixture!("forwarded_create_table_capnp_v0_38_10.bin"),
        fixture!("forwarded_create_table_capnp_v0_41_4.bin"),
    ),
];

const PAIR_DDL_FORWARD_CREATE_TABLE: &[u8] =
    fixture!("pair_ddl_forward_create_table_v0_38_10.json");

#[test]
fn every_binary_raft_surface_written_by_0_38_10_matches_the_v0_41_4_golden_bytes() {
    for (what, v0_38_10, v0_41_4) in SAME_AS_V0_41_4 {
        assert!(!v0_38_10.is_empty(), "{what}: the 0.38.10 capture is empty");
        assert_eq!(
            v0_38_10, v0_41_4,
            "{what}: 0.38.10 wrote different bytes from v0.41.4, so the v0.41.4 golden \
             tests no longer stand in for 0.38.10; give it its own decode tests"
        );
    }
}

#[test]
fn a_pair_ddl_forward_create_table_from_0_38_10_decodes_to_the_same_table() {
    let decoded = DdlOperation::from_bytes(PAIR_DDL_FORWARD_CREATE_TABLE)
        .unwrap_or_else(|e| panic!("a 0.38.10 PairDdlForward body no longer decodes: {e}"));
    let DdlOperation::CreateTable(got) = decoded else {
        panic!("a 0.38.10 CreateTable forward decoded as another operation: {decoded:?}");
    };
    assert_eq!(
        json(&*got),
        json(&table()),
        "every field of the 0.38.10 table survives"
    );
    assert!(
        got.columns.values().all(|c| c.char_width.is_none()),
        "a 0.38.10 column has no char_width and must read back as None"
    );
}

/// Remove every `char_width` key, at any depth: the one field 0.38.10 does
/// not have.
fn without_char_width(value: &mut serde_json::Value) -> usize {
    match value {
        serde_json::Value::Object(map) => {
            let mut removed = usize::from(map.remove("char_width").is_some());
            for v in map.values_mut() {
                removed += without_char_width(v);
            }
            removed
        }
        serde_json::Value::Array(items) => items.iter_mut().map(without_char_width).sum(),
        _ => 0,
    }
}

/// The reverse direction: a table with no `char_width` is sent to a 0.38.10
/// leader as the JSON 0.38.10 itself writes, plus `char_width` keys and
/// nothing else. (0.38.10's serde ignores an unknown key: measured, a 0.38.10
/// leader commits such a body. That is why a width must never be sent to it:
/// CL-102.) JSON is compared as values, since map key order is not stable.
#[test]
fn a_create_table_without_char_width_is_forwarded_as_the_json_0_38_10_writes_plus_null_widths() {
    let ours = DdlOperation::CreateTable(Box::new(table()))
        .to_bytes()
        .expect("encode");
    let mut ours: serde_json::Value = serde_json::from_slice(&ours).expect("our JSON parses");
    let theirs: serde_json::Value =
        serde_json::from_slice(PAIR_DDL_FORWARD_CREATE_TABLE).expect("0.38.10 JSON parses");
    let removed = without_char_width(&mut ours);
    assert_eq!(
        removed,
        table().columns.len(),
        "one char_width key per column, all of them null here"
    );
    assert_eq!(
        ours, theirs,
        "apart from char_width, this build's PairDdlForward JSON must be 0.38.10's"
    );
}

/// Negative control: a damaged body is refused, not read as some table.
#[test]
fn a_truncated_pair_ddl_forward_body_is_refused() {
    let half = &PAIR_DDL_FORWARD_CREATE_TABLE[..PAIR_DDL_FORWARD_CREATE_TABLE.len() / 2];
    assert!(DdlOperation::from_bytes(half).is_err());
}

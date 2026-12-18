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

//! Raft log entries carrying `ColumnMetadata` across the `char_width` change.
//!
//! `ColumnMetadata::char_width` was added after v0.41.4. Bincode is positional
//! and ignores `#[serde(default)]`, so without a layout switch every
//! CreateTable/AlterTable entry v0.41.4 left in a node's log stops decoding on
//! upgrade ("raft log entry N is unreadable") and OpenRaft refuses to start.
//! The fixtures were written by v0.41.4's own `serialize_entry` (654dde26c);
//! see `wire_compat_fixture` for the values behind them. Regenerating them
//! defeats their purpose.

use super::*;
use crate::raft::wire_compat_fixture::{self as golden, json};
use openraft::{EntryPayload, RaftLogReader};

/// The format byte a v0.41.4 entry carries, and the one this build writes
/// whenever no column has a `char_width`. Pinned as a literal: it is a wire
/// contract, not a name.
const PRE_CHAR_WIDTH_TAG: u8 = 1;
/// The format byte of an entry whose columns carry `char_width`.
const CHAR_WIDTH_TAG: u8 = 2;

fn store_with_raw_log(raw: &[(u64, &[u8])]) -> (tempfile::TempDir, SledLogStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = SledLogStore::new(dir.path()).unwrap();
    for (index, bytes) in raw {
        store
            .log
            .insert(SledLogStore::index_key(*index), *bytes)
            .unwrap();
    }
    (dir, store)
}

/// RED before the fix: the read failed with "raft log entry 7 is unreadable".
#[tokio::test]
async fn table_entries_written_by_0_41_4_read_back_through_the_log_reader() {
    let (_dir, mut store) = store_with_raw_log(&[
        (7, golden::V0_41_4_LOG_ENTRY_CREATE_TABLE),
        (8, golden::V0_41_4_LOG_ENTRY_ALTER_TABLE),
    ]);

    let read = store
        .try_get_log_entries(7..=8)
        .await
        .unwrap_or_else(|e| panic!("v0.41.4 table entries no longer decode: {e}"));

    assert_eq!(
        json(&read),
        json(&golden::entries()),
        "every field must read back unchanged, with char_width = None"
    );
}

/// The legacy layout is chosen per entry: a CreateTable with no `char(n)`
/// column is written exactly as v0.41.4 writes it, so a node rolled back to
/// v0.41.4, or reading it over the wire, still can.
#[test]
fn an_entry_without_char_width_is_written_byte_identical_to_0_41_4() {
    let entries = golden::entries();
    assert_eq!(
        SledLogStore::serialize_entry(&entries[0]).unwrap(),
        golden::V0_41_4_LOG_ENTRY_CREATE_TABLE,
        "a CreateTable without char(n) must be byte-identical to v0.41.4's"
    );
    assert_eq!(
        SledLogStore::serialize_entry(&entries[1]).unwrap(),
        golden::V0_41_4_LOG_ENTRY_ALTER_TABLE,
        "an AlterTable without char(n) must be byte-identical to v0.41.4's"
    );
}

#[test]
fn an_entry_with_char_width_is_tagged_current_and_round_trips() {
    let entries = golden::entries_with_char_width();
    let bytes = SledLogStore::serialize_entry(&entries[0]).unwrap();

    assert_eq!(&bytes[..4], &SledLogStore::ENTRY_MAGIC);
    assert_eq!(
        bytes[4], CHAR_WIDTH_TAG,
        "an entry carrying char_width must not claim the v0.41.4 layout"
    );
    let decoded = SledLogStore::deserialize_entry(&bytes).unwrap();
    assert_eq!(json(&decoded), json(&entries[0]));
    match decoded.payload {
        EntryPayload::Normal(RaftCommand {
            op: RaftOp::CreateTable(table),
            ..
        }) => assert_eq!(table.columns["ssn"].char_width, Some(4)),
        other => panic!("expected CreateTable, got {other:?}"),
    }
}

/// Negative control: a damaged v0.41.4 entry is not rescued by some other
/// layout. It fails, and the reader names the index.
#[tokio::test]
async fn a_truncated_0_41_4_entry_fails_loud_with_its_index() {
    let cut =
        &golden::V0_41_4_LOG_ENTRY_CREATE_TABLE[..golden::V0_41_4_LOG_ENTRY_CREATE_TABLE.len() - 9];
    let (_dir, mut store) = store_with_raw_log(&[(7, cut)]);

    let err = store
        .try_get_log_entries(7..=7)
        .await
        .expect_err("a truncated entry must not decode");
    let msg = err.to_string();
    assert!(
        msg.contains("raft log entry 7 is unreadable"),
        "the error must name the entry: {msg}"
    );
}

/// Negative control: the format byte decides the layout, never a guess. A
/// v0.41.4 body relabelled as the char_width layout is refused, not misread.
#[test]
fn a_0_41_4_body_under_the_char_width_tag_is_refused() {
    let mut relabelled = golden::V0_41_4_LOG_ENTRY_CREATE_TABLE.to_vec();
    assert_eq!(relabelled[4], PRE_CHAR_WIDTH_TAG, "fixture is a v1 entry");
    relabelled[4] = CHAR_WIDTH_TAG;

    assert!(
        SledLogStore::deserialize_entry(&relabelled).is_err(),
        "a v0.41.4 body must not decode in the char_width layout"
    );
}

#[test]
fn an_entry_format_byte_past_the_known_ones_is_refused_by_name() {
    let mut future = golden::V0_41_4_LOG_ENTRY_CREATE_TABLE.to_vec();
    future[4] = 3;
    let msg = SledLogStore::deserialize_entry(&future)
        .expect_err("format 3 does not exist")
        .to_string();
    assert!(
        msg.contains("unsupported entry format version 3"),
        "unexpected error: {msg}"
    );
}

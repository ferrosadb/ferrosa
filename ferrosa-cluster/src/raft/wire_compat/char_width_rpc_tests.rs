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

//! Mixed-version Raft traffic across the `ColumnMetadata::char_width` change.
//!
//! During a rolling upgrade a v0.41.4 node and this build exchange
//! `AppendEntries` (bincode, no format tag) and forwarded DDL commands. The
//! fixtures are v0.41.4's own encoder output (654dde26c) over the values in
//! `wire_compat_fixture`.
//!
//! Both directions are pinned: old bytes decode here (with `char_width` =
//! `None`), and what this build sends a peer is byte-identical to what v0.41.4
//! sends whenever no column carries `char_width` -- so a v0.41.4 peer reads it.
//! A message that does carry `char_width` cannot be expressed in v0.41.4's
//! layout; it goes out in the current one and a v0.41.4 peer refuses it.

use super::*;
use crate::raft::handlers::decode_raft_rpc_request;
use crate::raft::wire_compat_fixture::{self as golden, json};
use crate::raft::RaftCommand;
use crate::raft_forward_codec::{decode_forwarded_command, encode_forwarded_command};
use openraft::EntryPayload;

fn create_table_command(entries: &[openraft::Entry<FerrosRaftConfig>]) -> RaftCommand {
    match &entries[0].payload {
        EntryPayload::Normal(cmd) => cmd.clone(),
        other => panic!("fixture entry 0 must be a command, got {other:?}"),
    }
}

/// RED before the fix: "RaftAppendEntries: ... invalid value".
#[test]
fn append_entries_sent_by_0_41_4_decode() {
    let req: AppendEntriesRequest<FerrosRaftConfig> =
        decode_raft_rpc_request("RaftAppendEntries", golden::V0_41_4_APPEND_ENTRIES)
            .unwrap_or_else(|e| panic!("v0.41.4 AppendEntries no longer decode: {e}"));
    assert_eq!(json(&req), json(&golden::append_entries()));
}

#[test]
fn append_entries_without_char_width_are_sent_byte_identical_to_0_41_4() {
    let sent = encode(&golden::append_entries()).unwrap();
    assert_eq!(
        &sent[..],
        golden::V0_41_4_APPEND_ENTRIES,
        "a v0.41.4 follower must be able to read this leader's AppendEntries"
    );
}

#[test]
fn append_entries_with_char_width_round_trip() {
    let mut req = golden::append_entries();
    req.entries = golden::entries_with_char_width();
    let sent = encode(&req).unwrap();
    let back: AppendEntriesRequest<FerrosRaftConfig> =
        decode_raft_rpc_request("RaftAppendEntries", &sent).unwrap();
    assert_eq!(json(&back), json(&req));
}

/// The reverse direction for a message v0.41.4 cannot express: read with
/// v0.41.4's column layout (what a v0.41.4 follower does), the request is
/// refused, not misread. This pins the fixture; it is not a proof for every
/// value (FMEA CL-100 residual).
#[test]
fn append_entries_with_char_width_are_refused_by_a_v0_41_4_shaped_reader() {
    use crate::config::cluster_config_wire::{deserialize_bounded, RecordLayout};
    let mut req = golden::append_entries();
    req.entries = golden::entries_with_char_width();
    let sent = encode(&req).unwrap();
    for layout in [RecordLayout::PreCharWidth, RecordLayout::V035] {
        let read: bincode::Result<AppendEntriesRequest<FerrosRaftConfig>> =
            layout.read(|| deserialize_bounded(&sent));
        assert!(
            read.is_err(),
            "{layout:?} must refuse a request whose columns carry char_width"
        );
    }
}

/// Negative control: a damaged v0.41.4 request fails, it is not rescued.
#[test]
fn truncated_0_41_4_append_entries_fail_loud() {
    let cut = &golden::V0_41_4_APPEND_ENTRIES[..golden::V0_41_4_APPEND_ENTRIES.len() - 40];
    assert!(
        decode_raft_rpc_request::<AppendEntriesRequest<FerrosRaftConfig>>("RaftAppendEntries", cut)
            .is_err()
    );
}

/// RED before the fix: the bincode body of a forwarded CreateTable from a
/// v0.41.4 follower that did not negotiate the Cap'n Proto frame.
#[test]
fn a_create_table_forwarded_by_0_41_4_as_bincode_decodes() {
    let cmd = decode_forwarded_command(golden::V0_41_4_FORWARDED_CREATE_TABLE)
        .unwrap_or_else(|e| panic!("a v0.41.4 forwarded CreateTable no longer decodes: {e}"));
    assert_eq!(json(&cmd), json(&create_table_command(&golden::entries())));
}

#[test]
fn a_forwarded_create_table_without_char_width_is_sent_byte_identical_to_0_41_4() {
    let sent = encode_forwarded_command(&create_table_command(&golden::entries()), false).unwrap();
    assert_eq!(&sent[..], golden::V0_41_4_FORWARDED_CREATE_TABLE);
}

#[test]
fn a_forwarded_create_table_with_char_width_round_trips_as_bincode() {
    let cmd = create_table_command(&golden::entries_with_char_width());
    let sent = encode_forwarded_command(&cmd, false).unwrap();
    assert_eq!(json(&decode_forwarded_command(&sent).unwrap()), json(&cmd));
}

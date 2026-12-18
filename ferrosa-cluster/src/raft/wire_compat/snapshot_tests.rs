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

//! A released build's persisted state-machine snapshot must restore under
//! every later build.
//!
//! 2026-11-06: 0.35.1 inserted `ClusterConfig::pair_quorum_strict` in the
//! middle of the struct with `#[serde(default)]`. Bincode is positional and
//! ignores `serde(default)`, so every 0.30.7 snapshot misread from that field
//! on ("tag for enum is not valid, found 44") and Raft refused to start on
//! every upgraded node. The fixtures here were written by the 0.30.7 and
//! 0.35.1 sources themselves; regenerating them defeats their purpose.

use super::*;

fn fixture(name: &str) -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

fn restore(name: &str) -> FerrosStateMachine {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state-machine.snapshot.bin");
    std::fs::copy(fixture(name), &path).unwrap();
    let mut sm = FerrosStateMachine::with_snapshot_path(path);
    let restored = sm
        .recover_from_persisted_snapshot()
        .unwrap_or_else(|e| panic!("{name} no longer restores: {e}"));
    assert!(restored, "{name} must be loaded, not skipped");
    drop(dir);
    sm
}

fn assert_golden_state(sm: &FerrosStateMachine) {
    let state = sm.state();
    assert_eq!(state.config.cluster_name, "golden");
    assert_eq!(state.config.expected_cluster_size, 3);
    assert_eq!(state.config.raft_heartbeat_ms, 250);
    assert!(state.keyspaces.contains_key("golden_ks"));
}

#[test]
fn a_snapshot_written_by_0_30_7_restores() {
    assert_golden_state(&restore("state_machine_snapshot_v0_30_7.bin"));
}

#[test]
fn a_snapshot_written_by_0_35_1_restores() {
    assert_golden_state(&restore("state_machine_snapshot_v0_35_1.bin"));
}

// ---------------------------------------------------------------------------
// `ColumnMetadata::char_width` (added after v0.41.4). The payload fixture is
// v0.41.4's own `encode_snapshot` output over `wire_compat_fixture::table()`.
// ---------------------------------------------------------------------------

use crate::raft::wire_compat_fixture::{self as golden, json};

/// The state's tables as a JSON-able list (its map keys are tuples, which
/// JSON cannot key by).
fn tables(state: &RaftState) -> Vec<(&(String, String), &TableMetadata)> {
    state.tables.iter().collect()
}

fn golden_snapshot_data(table: TableMetadata) -> SnapshotData {
    let mut state = RaftState::default();
    state
        .tables
        .insert(("ks".to_string(), "golden".to_string()), table);
    SnapshotData {
        state,
        last_applied: Some(golden::log_id(8)),
        last_membership: Default::default(),
    }
}

/// RED before the fix: the restore failed decoding the table's columns.
#[test]
fn a_snapshot_holding_a_table_written_by_0_41_4_restores_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state-machine.snapshot.bin");
    let persisted = PersistedSnapshot {
        meta: SnapshotMeta {
            last_log_id: Some(golden::log_id(8)),
            last_membership: Default::default(),
            snapshot_id: "v0.41.4-golden".to_string(),
        },
        bytes: golden::V0_41_4_SNAPSHOT.to_vec(),
    };
    std::fs::write(&path, bincode::serialize(&persisted).unwrap()).unwrap();

    let mut sm = FerrosStateMachine::with_snapshot_path(path);
    let restored = sm
        .recover_from_persisted_snapshot()
        .unwrap_or_else(|e| panic!("a v0.41.4 snapshot holding a table no longer restores: {e}"));
    assert!(restored, "the snapshot must be loaded, not skipped");

    let table = sm
        .state()
        .tables
        .get(&("ks".to_string(), "golden".to_string()))
        .expect("the restored state holds the table");
    assert_eq!(json(table), json(&golden::table()));
    assert!(table.columns.values().all(|c| c.char_width.is_none()));
}

/// The install path (a leader's `InstallSnapshot`, the repair snapshot) reads
/// the same payload through `decode_snapshot`.
#[test]
fn a_snapshot_payload_written_by_0_41_4_decodes_for_install() {
    let data = decode_snapshot(golden::V0_41_4_SNAPSHOT)
        .unwrap_or_else(|e| panic!("a v0.41.4 snapshot payload no longer decodes: {e}"));
    assert_eq!(
        json(&tables(&data.state)),
        json(&tables(&golden_snapshot_data(golden::table()).state))
    );
    assert_eq!(data.last_applied, Some(golden::log_id(8)));
}

/// A follower or rolled-back node on v0.41.4 reads this build's snapshot as
/// long as no column carries `char_width`.
#[test]
fn a_snapshot_without_char_width_is_written_byte_identical_to_0_41_4() {
    let written = encode_snapshot(&golden_snapshot_data(golden::table())).unwrap();
    assert_eq!(
        written,
        golden::V0_41_4_SNAPSHOT,
        "a snapshot without char(n) columns must be byte-identical to v0.41.4's"
    );
}

#[test]
fn a_snapshot_with_char_width_round_trips() {
    let mut table = golden::table();
    table.columns.get_mut("ssn").unwrap().char_width = Some(4);
    let data = golden_snapshot_data(table);

    let decoded = decode_snapshot(&encode_snapshot(&data).unwrap()).unwrap();
    assert_eq!(json(&tables(&decoded.state)), json(&tables(&data.state)));
    assert_eq!(
        decoded.state.tables[&("ks".to_string(), "golden".to_string())].columns["ssn"].char_width,
        Some(4)
    );
}

/// Negative control: a damaged v0.41.4 payload is refused, not rescued by a
/// different layout.
#[test]
fn a_truncated_0_41_4_snapshot_payload_fails_loud() {
    let cut = &golden::V0_41_4_SNAPSHOT[..golden::V0_41_4_SNAPSHOT.len() / 2];
    assert!(decode_snapshot(cut).is_err());
}

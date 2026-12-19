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

//! The staged v2 append (t_30f20075): an entry is sized, encoded and
//! checksummed once into a per-thread buffer, then copied into its
//! reservation; one over `STAGE_MAX` is sized and encoded in place instead.
//! Both must write exactly the bytes the two-pass encoder writes.

use std::sync::Arc;

use ferrosa_common::mutation_id::next_mutation_id;
use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

use super::v2_codec::{encode_entry, entry_size, stage_entry, Staged, STAGE_MAX};
use super::v2_entry::{EntryAt, MutationParts};
use super::v2_integration_tests::{fingerprint, v2_config};
use super::{CommitLog, Mutation};

const BASE: i64 = 1_765_500_000_000_000;

fn mutation_with_value(n: u32, value_len: usize) -> Mutation {
    let ts = BASE + i64::from(n);
    let value: Vec<u8> = (0..value_len).map(|i| (i as u32 ^ n) as u8).collect();
    Mutation {
        layout: None,
        mutation_id: next_mutation_id(),
        keyspace: "ks".into(),
        table: "t".into(),
        key: DecoratedKey::new(PartitionKey::new(format!("key{n}").into_bytes())),
        rows: smallvec::smallvec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(value, ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        })],
        timestamp: ts,
    }
}

/// What the two-pass encoder writes for `m` at `at`.
fn two_pass_bytes(m: &Mutation, at: EntryAt) -> Vec<u8> {
    let parts = MutationParts::of(m);
    let head = parts.head(at);
    let size = entry_size(&head, BASE, &m.rows).unwrap();
    let mut out = vec![0u8; size.total];
    encode_entry(&mut out, size, &head, BASE, &m.rows);
    out
}

/// Staging writes the two-pass encoder's bytes and CRC on both sides of the
/// stage cap, and an entry over the cap is reported at the two-pass size.
#[test]
fn staging_writes_the_two_pass_bytes_on_both_sides_of_the_cap() {
    let mut stage = Vec::new();
    let (mut staged, mut too_large) = (0, 0);
    for value_len in [
        0,
        1,
        150,
        4096,
        STAGE_MAX - 64,
        STAGE_MAX - 20,
        STAGE_MAX,
        STAGE_MAX * 3,
    ] {
        let m = mutation_with_value(7, value_len);
        let at = EntryAt::inline(3);
        let expected = two_pass_bytes(&m, at);
        let parts = MutationParts::of(&m);
        let head = parts.head(at);
        match stage_entry(&mut stage, &head, BASE, &m.rows).unwrap() {
            Staged::Entry { start, crc } => {
                staged += 1;
                assert_eq!(&stage[start..], &expected[..], "value {value_len}");
                assert_eq!(crc.len as usize, expected.len());
                assert_eq!(crc.crc, crc32c::crc32c(&expected), "value {value_len}");
            }
            Staged::TooLarge(size) => {
                too_large += 1;
                assert_eq!(size.total, expected.len(), "value {value_len}");
                // The body plus the head room did not fit the cap.
                assert!(size.body + 6 > STAGE_MAX, "value {value_len}");
            }
        }
    }
    assert!(
        staged >= 5 && too_large >= 2,
        "{staged} staged, {too_large} too large"
    );
}

/// A refusal is still a refusal: staging validates first, as sizing does.
#[test]
fn staging_refuses_what_sizing_refuses() {
    let m = mutation_with_value(1, 10);
    let mut at = EntryAt::inline(0);
    at.id_dict = Some(super::v2_codec::IdDict { index: 0, delta: 0 });
    let mut foreign = m.clone();
    foreign.mutation_id = [0x5A; 16];
    let parts = MutationParts::of(&foreign);
    let head = parts.head(at);
    let sized = entry_size(&head, BASE, &foreign.rows).unwrap_err();
    let staged = stage_entry(&mut Vec::new(), &head, BASE, &foreign.rows).unwrap_err();
    assert_eq!(sized, staged);
}

/// Keyed appends (the engine's: the table placed by its dense key) land in
/// their own tables across rotations and several tables, interleaved with
/// appends by name, and replay exactly.
#[test]
fn keyed_appends_replay_to_their_own_tables() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), 1 << 20);
    let log = CommitLog::new(config.clone()).unwrap();
    let tables: Vec<super::TableId> = (0..5)
        .map(|t| super::TableId::new("ks", format!("t{t}")))
        .collect();
    // Keys taken in an order unlike the registration order in any segment.
    let keys: Vec<super::TableKey> = tables.iter().rev().map(|t| log.table_key(t)).collect();
    assert_eq!(log.table_key(&tables[4]), keys[0], "a key is stable");
    let mut written = Vec::new();
    for n in 0..2000u32 {
        let t = (n as usize * 7) % tables.len();
        let mut m = mutation_with_value(n, (n as usize * 13) % 600);
        m.table = tables[t].table.as_str().into();
        if n % 3 == 0 {
            log.append(&m).unwrap();
        } else {
            let key = Some(keys[tables.len() - 1 - t]);
            log.append_keyed_row(&tables[t], key, &m.key, &m.rows[0], m.timestamp)
                .unwrap();
        }
        written.push(without_id(&m));
    }
    log.shutdown().unwrap();
    let (log, replayed) = CommitLog::open_and_replay(config).expect("replay");
    log.shutdown().unwrap();
    let got: Vec<String> = replayed.iter().map(without_id).collect();
    assert_eq!(got.len(), written.len());
    assert_eq!(got, written);
}

fn without_id(m: &Mutation) -> String {
    format!(
        "{}.{} {:?} {} {:?}",
        m.keyspace, m.table, m.key, m.timestamp, m.rows
    )
}

/// The key path places an entry exactly where the name path does, so the
/// bytes are the same.
#[test]
fn placement_by_key_matches_placement_by_name() {
    let registry = super::segment_v2::TableRegistry::new(64 * 1024);
    let id = next_mutation_id();
    for (key, name) in [(3u32, "a"), (0, "b"), (9, "c")] {
        let super::segment_v2::Lookup::Index(index) = registry.index_of(1, "ks", name) else {
            panic!("fits");
        };
        assert_eq!(registry.placed_by_key(key, &id), None, "unbound key");
        registry.bind_key(key, index);
        registry.bind_key(key, index);
    }
    assert!(registry.id_dict(1, &id).is_some());
    for (key, name) in [(3u32, "a"), (0, "b"), (9, "c")] {
        let by_name = registry.placed("ks", name, &id);
        assert!(by_name.is_some());
        assert_eq!(registry.placed_by_key(key, &id), by_name, "{name}");
    }
    assert_eq!(registry.placed_by_key(4, &id), None, "a gap stays unbound");
}

/// A key bound to one table and then offered for another is a caller bug
/// that would log entries under the wrong table: it panics.
#[test]
#[should_panic(expected = "is bound to table")]
fn binding_a_key_to_a_second_table_panics() {
    let registry = super::segment_v2::TableRegistry::new(64 * 1024);
    for name in ["a", "b"] {
        let super::segment_v2::Lookup::Index(index) = registry.index_of(1, "ks", name) else {
            panic!("fits");
        };
        registry.bind_key(0, index);
    }
}

/// Through the real writer and reader, with rotations: entries on both sides
/// of the cap (staged and in place), interleaved, replay exactly.
#[test]
fn staged_appends_replay_exactly() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), 1 << 20);
    let log = CommitLog::new(config.clone()).unwrap();
    let mut written = Vec::new();
    for n in 0..200u32 {
        let value_len = if n % 50 == 7 {
            STAGE_MAX + 100
        } else {
            (n as usize * 37) % 400
        };
        let m = mutation_with_value(n, value_len);
        log.append(&m).unwrap();
        written.push(fingerprint(&m));
    }
    log.shutdown().unwrap();
    let (log, replayed) = CommitLog::open_and_replay(config).expect("replay");
    log.shutdown().unwrap();
    let got: Vec<String> = replayed.iter().map(fingerprint).collect();
    assert_eq!(got, written);
}

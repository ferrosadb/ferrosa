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

//! Size baseline for commit-log entries (commit log on fnf framing, step P0).
//!
//! Pins what one lab KeyValue write costs in the legacy (v1) encoding, byte for
//! byte, so the v2 codec's saving is measured against the real encoder rather
//! than the estimate in `specs/commitlog-fnf/architecture.md`.
//!
//! The lab row shape: one partition key of 10 bytes, one text value of 100
//! bytes, no clustering, the write timestamp on the row liveness and the cell,
//! and a fresh (non-zero) `mutation_id`. Keyspace and table are the lab's
//! `baselines.keyvalue`.

use std::sync::Arc;

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

use super::mutation::Mutation;
use super::segment::{Segment, ENTRY_OVERHEAD};

/// Write timestamp of the fixture, microseconds since the epoch.
pub(crate) const LAB_TS: i64 = 1_765_500_000_123_456;
/// Partition key of the fixture: 10 bytes.
pub(crate) const LAB_KEY: &[u8; 10] = b"key0004242";
/// Fixed, non-zero id: the fixture must not depend on the entropy source.
pub(crate) const LAB_ID: [u8; 16] = [
    0x5e, 0x1f, 0x2a, 0x3b, 0x4c, 0x5d, 0x46, 0x7f, 0x88, 0x91, 0xa2, 0xb3, 0xc4, 0xd5, 0xe6, 0xf7,
];

/// The 100-byte text value of the fixture.
pub(crate) fn lab_value() -> Vec<u8> {
    (0..100u8).map(|i| b'a' + i % 26).collect()
}

/// One lab KeyValue write as the write path builds it.
pub(crate) fn lab_keyvalue_mutation() -> Mutation {
    Mutation {
        layout: None,
        mutation_id: LAB_ID,
        keyspace: "baselines".into(),
        table: "keyvalue".into(),
        key: DecoratedKey::new(PartitionKey::new(LAB_KEY.to_vec())),
        rows: smallvec::smallvec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(lab_value(), LAB_TS))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(LAB_TS),
        })],
        timestamp: LAB_TS,
    }
}

/// Measured legacy size of one lab KeyValue entry, framing included.
///
/// 12 B framing + 67 B mutation header (16 id, 11 keyspace, 10 table, 12 key,
/// 8 token, 8 timestamp, 2 row count) + 154 B row (2 clustering, 12 deletion,
/// 16 liveness, 2 cell count, 22 cell header, 100 value).
pub(crate) const LEGACY_KEYVALUE_ENTRY_BYTES: usize = 233;

#[test]
fn legacy_entry_total_size_for_the_lab_keyvalue_row_is_pinned() {
    let m = lab_keyvalue_mutation();
    assert_eq!(ENTRY_OVERHEAD, 12, "legacy framing per entry");
    assert_eq!(
        Segment::entry_total_size(&m),
        LEGACY_KEYVALUE_ENTRY_BYTES,
        "legacy KeyValue entry size changed; the v2 saving is measured against it"
    );
    let row = &m.rows[0];
    assert_eq!(
        Segment::entry_total_size_single_row(&m.keyspace, &m.table, &m.key, row),
        LEGACY_KEYVALUE_ENTRY_BYTES,
        "the single-row write path must size the entry the same way"
    );
}

/// The legacy entry, built field by field from the documented layout
/// (`segment.rs` entry format, `mutation.rs` binary layout), independently of
/// the encoder.
fn legacy_entry_by_hand(m: &Mutation) -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(&m.mutation_id);
    for s in [
        m.keyspace.as_bytes(),
        m.table.as_bytes(),
        m.key.key.as_bytes(),
    ] {
        payload.extend_from_slice(&(s.len() as u16).to_be_bytes());
        payload.extend_from_slice(s);
    }
    payload.extend_from_slice(&m.key.token.0.to_be_bytes());
    payload.extend_from_slice(&m.timestamp.to_be_bytes());
    payload.extend_from_slice(&1u16.to_be_bytes());
    let row = &m.rows[0];
    payload.extend_from_slice(&0u16.to_be_bytes()); // empty clustering
    payload.extend_from_slice(&i64::MIN.to_be_bytes());
    payload.extend_from_slice(&u32::MAX.to_be_bytes());
    payload.extend_from_slice(&LAB_TS.to_be_bytes());
    payload.extend_from_slice(&row.primary_key_liveness.ttl.to_be_bytes());
    payload.extend_from_slice(&row.primary_key_liveness.local_deletion_time.to_be_bytes());
    payload.extend_from_slice(&1u16.to_be_bytes());
    let (col, cell) = &row.cells[0];
    payload.extend_from_slice(&col.to_be_bytes());
    payload.extend_from_slice(&cell.timestamp.to_be_bytes());
    payload.extend_from_slice(&cell.ttl.to_be_bytes());
    payload.extend_from_slice(&cell.local_deletion_time.to_be_bytes());
    let value = lab_value();
    payload.extend_from_slice(&(value.len() as i32).to_be_bytes());
    payload.extend_from_slice(&value);

    let size = (payload.len() as u32).to_be_bytes();
    let mut entry = Vec::new();
    entry.extend_from_slice(&size);
    entry.extend_from_slice(&crc32fast::hash(&size).to_be_bytes());
    entry.extend_from_slice(&payload);
    entry.extend_from_slice(&crc32fast::hash(&payload).to_be_bytes());
    entry
}

/// Golden: the legacy entry for the lab row, byte for byte, as the segment
/// writer lays it into the buffer.
#[test]
fn legacy_keyvalue_entry_encoding_is_pinned_byte_for_byte() {
    let m = lab_keyvalue_mutation();
    let dir = tempfile::tempdir().expect("tempdir");
    let segment = Segment::new(7, 64 * 1024, dir.path());
    let size = Segment::entry_total_size(&m);
    let offset = segment.allocate_and_begin_write(size).expect("room");
    segment.write_entry(offset, &m);
    segment.writer_done();
    segment.flush_to_disk().expect("flush");

    let file = std::fs::read(segment.path()).expect("read segment");
    let start = offset as usize;
    let written = &file[start..start + size];

    let expected = legacy_entry_by_hand(&m);
    assert_eq!(expected.len(), LEGACY_KEYVALUE_ENTRY_BYTES);
    assert_eq!(
        hex::encode(written),
        hex::encode(&expected),
        "legacy entry bytes changed; segments written by earlier builds would no longer replay"
    );
    assert_eq!(
        hex::encode(written),
        LEGACY_KEYVALUE_ENTRY_HEX,
        "legacy entry bytes changed; do not regenerate this literal, restore the encoding"
    );
}

/// Partition key of the lab-mean row: 9 bytes. The lab writes `"test"` plus a
/// decimal id, 8.82 B on average.
pub(crate) const LAB_MEAN_KEY: &[u8; 9] = b"test12345";
/// Value length of the lab-mean row. The lab writes A-Z of uniform length
/// 100..=199, 149.5 B on average. At 128 B and above the v2 length varint
/// takes two bytes.
pub(crate) const LAB_MEAN_VALUE_LEN: usize = 150;

/// The lab-mean value: A-Z, [`LAB_MEAN_VALUE_LEN`] bytes.
pub(crate) fn lab_mean_value() -> Vec<u8> {
    (0..LAB_MEAN_VALUE_LEN as u8)
        .map(|i| b'A' + i % 26)
        .collect()
}

/// One lab KeyValue write at the lab's mean key and value sizes (159 B of
/// payload against the P0 fixture's 110 B).
pub(crate) fn lab_mean_keyvalue_mutation() -> Mutation {
    let value = lab_mean_value();
    let mut m = lab_keyvalue_mutation();
    m.key = DecoratedKey::new(PartitionKey::new(LAB_MEAN_KEY.to_vec()));
    m.rows = smallvec::smallvec![Arc::new(Row {
        clustering: vec![],
        cells: vec![(0, CellValue::live(value, LAB_TS))],
        deletion: DeletionTime::LIVE,
        primary_key_liveness: LivenessInfo::with_timestamp(LAB_TS),
    })];
    m
}

/// Measured legacy size of the lab-mean entry: the P0 fixture's 233 B, one
/// key byte fewer and 50 value bytes more.
pub(crate) const LEGACY_LAB_MEAN_ENTRY_BYTES: usize = 282;

#[test]
fn legacy_entry_size_at_the_lab_mean_row_is_pinned() {
    let m = lab_mean_keyvalue_mutation();
    assert_eq!(Segment::entry_total_size(&m), LEGACY_LAB_MEAN_ENTRY_BYTES);
    assert_eq!(
        Segment::entry_total_size_single_row(&m.keyspace, &m.table, &m.key, &m.rows[0]),
        LEGACY_LAB_MEAN_ENTRY_BYTES,
        "the single-row write path must size the entry the same way"
    );
    assert_eq!(
        legacy_entry_by_hand_with(&m, &lab_mean_value()).len(),
        LEGACY_LAB_MEAN_ENTRY_BYTES,
        "the documented layout disagrees with the encoder"
    );
}

/// [`legacy_entry_by_hand`] for any single-cell row.
fn legacy_entry_by_hand_with(m: &Mutation, value: &[u8]) -> Vec<u8> {
    let fixture = legacy_entry_by_hand(m);
    // Everything but the 100 B fixture value and its trailing CRC is the
    // same layout; swap the value and recompute both CRCs.
    let payload_end = fixture.len() - 4;
    let mut payload = fixture[8..payload_end - lab_value().len()].to_vec();
    let len_at = payload.len() - 4;
    payload[len_at..].copy_from_slice(&(value.len() as i32).to_be_bytes());
    payload.extend_from_slice(value);
    let size = (payload.len() as u32).to_be_bytes();
    let mut entry = Vec::new();
    entry.extend_from_slice(&size);
    entry.extend_from_slice(&crc32fast::hash(&size).to_be_bytes());
    entry.extend_from_slice(&payload);
    entry.extend_from_slice(&crc32fast::hash(&payload).to_be_bytes());
    entry
}

/// The lab row's legacy entry as hex (233 bytes).
const LEGACY_KEYVALUE_ENTRY_HEX: &str = concat!(
    "000000ddd92671755e1f2a3b4c5d467f8891a2b3c4d5e6f70009626173656c696e657300086b657976616c75",
    "65000a6b65793030303432343272b9224c71a2abc9000645b6805bba40000100008000000000000000ffffff",
    "ff000645b6805bba40000000007fffffff00010000000645b6805bba40000000007fffffff00000064616263",
    "6465666768696a6b6c6d6e6f707172737475767778797a6162636465666768696a6b6c6d6e6f707172737475",
    "767778797a6162636465666768696a6b6c6d6e6f707172737475767778797a6162636465666768696a6b6c6d",
    "6e6f7071727374757607823fd6",
);

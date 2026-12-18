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

//! Decision D8 through the real writer and reader: structured mutation ids stored through the
//! section's prefix dictionary (`ferrosa-suite/specs/commitlog-fnf/decisions.md`).

// proptest's TestCaseError is larger than the lint threshold; test-only.
#![allow(clippy::result_large_err)]

use ferrosa_common::mutation_id::{compose, next_mutation_id};
use proptest::prelude::*;

use super::config::{CommitLogFormat, TableId};
use super::descriptor::{SegmentDescriptor, HEADER_SIZE, PARTITIONER_MURMUR3};
use super::entry_size_tests::lab_mean_keyvalue_mutation;
use super::segment::Segment;
use super::segment_v2::TableRegistry;
use super::v2_codec::{
    decode_entry, decode_entry_in, decode_frame, encode_section, CodecError, IdDict, PrefixDict,
    TrailerPrefix,
};
use super::v2_entry::{encode_into, encoded_size, EntryAt, MutationParts};
use super::v2_integration_tests::{fingerprint, mutation, segment_files, v2_config, SEGMENT};
use super::CommitLog;

/// Bytes a generated id saves at the start of a segment: 16 inline against a one-byte prefix
/// index and a one-byte counter delta.
const D8_SAVING_AT_SEGMENT_START: usize = 14;

fn v2_segment(dir: &std::path::Path) -> Segment {
    Segment::with_format(1, SEGMENT, dir, Default::default(), CommitLogFormat::Fnf)
}

fn append(segment: &Segment, id: [u8; 16]) -> usize {
    let mut m = lab_mean_keyvalue_mutation();
    m.mutation_id = id;
    let (_, total) = segment
        .append_v2(
            &TableId::new("baselines", "keyvalue"),
            &MutationParts::of(&m),
        )
        .unwrap()
        .expect("room in a fresh segment");
    segment.writer_done();
    total
}

/// The red of D8 at the writer's entry point: the same lab-mean row costs 14 B less with an
/// id this process issued than with a foreign id, which is stored whole.
#[test]
fn a_generated_id_is_stored_through_the_prefix_dictionary_by_append_v2() {
    let dir = tempfile::tempdir().unwrap();
    let segment = v2_segment(dir.path());
    let inline = append(&segment, uuid::Uuid::new_v4().into_bytes());
    for _ in 0..2 {
        assert_eq!(
            append(&segment, next_mutation_id()),
            inline - D8_SAVING_AT_SEGMENT_START,
            "a generated id must be stored as a prefix index and a counter delta"
        );
    }
}

/// Generated, foreign (UUIDv4) and second-process ids, over several sections and segment
/// rotations, replay to exactly the ids written.
#[test]
fn mixed_ids_replay_exactly_across_sections_and_rotations() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), SEGMENT);
    let log = CommitLog::new(config.clone()).unwrap();
    let mut written = Vec::new();
    for n in 0..3000u32 {
        let mut m = mutation("t", n);
        m.mutation_id = match n % 3 {
            0 => next_mutation_id(),
            1 => uuid::Uuid::new_v4().into_bytes(),
            // A second "process": another prefix, counter far below the first's.
            _ => compose(0x0012_3456_789A_BCDE, u64::from(n)),
        };
        log.append(&m).unwrap();
        written.push(fingerprint(&m));
        if n % 250 == 0 {
            log.force_sync().unwrap();
        }
    }
    log.shutdown().unwrap();
    assert!(segment_files(dir.path()).len() > 1, "the test must rotate");

    let (log, replayed) = CommitLog::open_and_replay(config).expect("replay");
    log.shutdown().unwrap();
    let got: Vec<String> = replayed.iter().map(fingerprint).collect();
    assert_eq!(got, written);
}

/// FMEA CF-18: a segment a pre-D8 build wrote (v2 revision 0) is refused on replay and kept.
#[test]
fn replay_refuses_a_pre_d8_segment_and_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), SEGMENT);
    let log = CommitLog::new(config.clone()).unwrap();
    log.append(&mutation("t", 1)).unwrap();
    log.shutdown().unwrap();

    let path = &segment_files(dir.path())[0];
    let mut bytes = std::fs::read(path).unwrap();
    let mut descriptor = SegmentDescriptor::read_from(&bytes[..HEADER_SIZE]).unwrap();
    descriptor.config_flags = PARTITIONER_MURMUR3;
    descriptor.write_to(&mut bytes[..HEADER_SIZE]);
    std::fs::write(path, &bytes).unwrap();

    let err = CommitLog::open_and_replay(config)
        .err()
        .expect("a pre-D8 segment must refuse replay")
        .to_string();
    assert!(err.contains("revision 0"), "{err}");
    assert!(path.exists(), "the refused segment must not be deleted");
}

fn encoded(m: &super::Mutation, at: EntryAt) -> Vec<u8> {
    let size = encoded_size(m, at, m.timestamp).unwrap();
    let mut bytes = vec![0u8; size.total];
    encode_into(&mut bytes, size, m, at, m.timestamp);
    bytes
}

/// FMEA CF-14: a dictionary id whose record the section does not list is refused, never
/// guessed; without any dictionary (`decode_entry`) likewise.
#[test]
fn a_dictionary_id_with_no_record_is_refused() {
    let mut m = mutation("t", 1);
    m.mutation_id = compose(9, 1000);
    let at = EntryAt {
        table: 0,
        id_dict: Some(IdDict { index: 3, delta: 0 }),
    };
    let bytes = encoded(&m, at);
    assert_eq!(
        decode_entry(&bytes, m.timestamp).unwrap_err(),
        CodecError::UnknownIdPrefix { index: 3 }
    );
    let other = PrefixDict::from_records(vec![TrailerPrefix {
        index: 0,
        prefix: 9,
        base: 0,
    }])
    .unwrap();
    assert_eq!(
        decode_entry_in(&bytes, m.timestamp, &other).unwrap_err(),
        CodecError::UnknownIdPrefix { index: 3 }
    );
}

/// FMEA CF-15: a delta that lands outside the 64-bit counter field is refused, not wrapped.
#[test]
fn a_delta_outside_the_counter_field_is_refused() {
    let dict = PrefixDict::from_records(vec![TrailerPrefix {
        index: 0,
        prefix: 1,
        base: u64::MAX - 1,
    }])
    .unwrap();
    assert_eq!(
        dict.resolve(IdDict { index: 0, delta: 2 }),
        Err(CodecError::IdDeltaOutOfRange { index: 0 })
    );
    assert!(dict.resolve(IdDict { index: 0, delta: 1 }).is_ok());
}

/// The encoder refuses to write a foreign id as a dictionary id: it could not resolve back.
#[test]
fn the_encoder_refuses_a_foreign_id_in_dictionary_form() {
    let mut m = mutation("t", 1);
    m.mutation_id = uuid::Uuid::new_v4().into_bytes();
    let at = EntryAt {
        table: 0,
        id_dict: Some(IdDict { index: 0, delta: 0 }),
    };
    assert!(matches!(
        encoded_size(&m, at, m.timestamp),
        Err(super::v2_entry::V2EncodeError::Codec(
            CodecError::ForeignIdInDictionary
        ))
    ));
}

/// A trailer that lists one prefix index twice is refused.
#[test]
fn a_trailer_listing_a_prefix_index_twice_is_refused() {
    let rec = TrailerPrefix {
        index: 0,
        prefix: 1,
        base: 0,
    };
    let frame = encode_section((0, 5, 0), &[(0, b"ks", b"t")], &[rec, rec], &[]).unwrap();
    assert!(decode_frame(&frame, 5, u32::MAX).is_err());
}

/// One id for the proptests: `(prefix, counter)`, or `None` for a UUIDv4.
fn arb_id() -> impl Strategy<Value = Option<(u64, u64)>> {
    prop_oneof![
        1 => Just(None),
        4 => (1u64..12, 0u64..(1 << 62)).prop_map(Some),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Through the segment registry, the codec and the section frame: every id, of any
    /// prefix, comes back exactly; ids whose prefix fits under the cap are stored in
    /// dictionary form, the rest whole. Lean: `CommitLogFrame.id_round_trip`.
    #[test]
    fn ids_round_trip_through_the_registry_and_overflow_falls_back_to_inline(
        ids in proptest::collection::vec(arb_id(), 1..60),
        cap in 1usize..8,
    ) {
        let reg = TableRegistry::with_max_id_prefixes(usize::MAX, cap);
        let base_ts = 1_765_500_000_000_000i64;
        let mut entries = Vec::new();
        let mut wanted = Vec::new();
        let mut dict_count = 0usize;
        for (n, choice) in ids.iter().enumerate() {
            let id = match choice {
                Some((p, c)) => compose(*p, *c),
                None => uuid::Uuid::new_v4().into_bytes(),
            };
            let mut m = mutation("t", n as u32);
            m.mutation_id = id;
            let at = EntryAt { table: 0, id_dict: reg.id_dict(1, &id) };
            dict_count += usize::from(at.id_dict.is_some());
            if choice.is_none() {
                prop_assert!(at.id_dict.is_none(), "a foreign id is never a dictionary id");
            }
            let size = encoded_size(&m, at, base_ts).unwrap();
            let mut bytes = vec![0u8; size.total];
            encode_into(&mut bytes, size, &m, at, base_ts);
            entries.push(bytes);
            wanted.push(id);
        }
        let snap = reg.freeze().1;
        prop_assert!(snap.prefix_count() <= cap);
        let dict = PrefixDict::from_records(snap.prefix_records().to_vec()).unwrap();
        let decoded: Vec<_> = entries
            .iter()
            .map(|b| decode_entry_in(b, base_ts, &dict).unwrap().0)
            .collect();
        prop_assert_eq!(
            decoded.iter().filter(|e| e.id_dict.is_some()).count(),
            dict_count
        );
        let frame = encode_section(
            (0, 1, base_ts),
            &[(0, b"ks", b"t")],
            snap.prefix_records(),
            &decoded,
        )
        .unwrap();
        let (section, _) = decode_frame(&frame, 1, u32::MAX).unwrap();
        let back: Vec<[u8; 16]> = section.entries.iter().map(|(_, e)| e.mutation_id).collect();
        prop_assert_eq!(back, wanted);
    }
}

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

//! Module: Tests for the `fnf` framing layer (header, footer, frame chain, scan).
//! Correctness: Each test names the ADR-022 property or Lean theorem it holds the code to.
//! Last revised: 2026-12-11
//! Last changed: First tests for the fnf framing layer.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

use ferrosa_sstable::fnf::chain::{reassemble, ChainWriter};
use ferrosa_sstable::fnf::footer::{Footer, FOOTER_LEN};
use ferrosa_sstable::fnf::frame::{
    decode_frame, encode_frame, FrameHead, FrameKind, FRAME_OVERHEAD, SYNC,
};
use ferrosa_sstable::fnf::header::{Header, HEADER_LEN};
use ferrosa_sstable::fnf::scan::{scan_data, state_of, FileState, ScanEvent, Scanner};
use ferrosa_sstable::fnf::{sniff_format, FnfError, SstableFormat};
use proptest::prelude::*;

const LIMIT: u32 = 1 << 20;

fn header() -> Header {
    Header {
        version: 1,
        flags: 0,
        generation: 42,
        partition_count_hint: 1000,
        file_id: [7u8; 16],
    }
}

fn footer() -> Footer {
    Footer {
        partition_count: 3,
        min_token: -5,
        max_token: 99,
        data_crc32c: 0xDEAD_BEEF,
        index_off: 4096,
        index_len: 512,
        index_crc32c: 0x1234_5678,
    }
}

/// Writes each partition as a chain of frames, one frame per body.
/// Returns the bytes and the end offset of each partition.
fn write_partitions(partitions: &[Vec<Vec<u8>>]) -> (Vec<u8>, Vec<u64>) {
    let mut out = Vec::new();
    let mut ends = Vec::new();
    let mut writer = ChainWriter::new(0, LIMIT).expect("valid ceiling");
    for bodies in partitions {
        for (i, body) in bodies.iter().enumerate() {
            let last = i + 1 == bodies.len();
            writer
                .append(body, last, &mut out)
                .expect("frame fits the ceiling");
        }
        ends.push(writer.offset());
    }
    (out, ends)
}

fn three_partitions() -> Vec<Vec<Vec<u8>>> {
    vec![
        vec![b"alpha".to_vec()],
        vec![
            b"bravo-1".to_vec(),
            b"bravo-2".to_vec(),
            b"bravo-3".to_vec(),
        ],
        vec![b"charlie".to_vec(), b"charlie-2".to_vec()],
    ]
}

fn partition_events(data: &[u8]) -> Vec<(u64, u64, u32)> {
    Scanner::new(data, 0, LIMIT)
        .filter_map(|e| match e {
            ScanEvent::Partition(p) => Some((p.head_off, p.end_off, p.frames)),
            _ => None,
        })
        .collect()
}

// ---------------------------------------------------------------- header ---

#[test]
fn header_round_trips_in_48_bytes() {
    let bytes = header().encode();
    assert_eq!(bytes.len(), HEADER_LEN);
    assert_eq!(HEADER_LEN, 48);
    assert_eq!(Header::decode(&bytes).expect("decodes"), header());
}

#[test]
fn header_with_a_flipped_byte_is_refused() {
    let clean = header().encode();
    for i in 8..HEADER_LEN {
        let mut bytes = clean;
        bytes[i] ^= 0x01;
        assert!(
            Header::decode(&bytes).is_err(),
            "flip at byte {i} was accepted"
        );
    }
}

#[test]
fn header_with_wrong_magic_is_refused_as_not_fnf() {
    let mut bytes = header().encode();
    bytes[0] ^= 0xFF;
    assert!(matches!(Header::decode(&bytes), Err(FnfError::BadMagic)));
}

#[test]
fn header_shorter_than_48_bytes_is_refused() {
    let bytes = header().encode();
    assert!(matches!(
        Header::decode(&bytes[..HEADER_LEN - 1]),
        Err(FnfError::Truncated { .. })
    ));
}

#[test]
fn header_of_an_unknown_version_is_refused_by_name() {
    let mut h = header();
    h.version = 2;
    let bytes = h.encode();
    assert!(matches!(
        Header::decode(&bytes),
        Err(FnfError::UnsupportedVersion(2))
    ));
}

#[test]
fn magic_sniff_tells_the_formats_apart() {
    assert_eq!(sniff_format(&header().encode()), SstableFormat::Fnf);
    assert_eq!(sniff_format(&[0u8; 48]), SstableFormat::Bti);
    assert_eq!(sniff_format(b"FRS"), SstableFormat::Bti);
}

// ---------------------------------------------------------------- footer ---

#[test]
fn footer_round_trips() {
    let bytes = footer().encode();
    assert_eq!(bytes.len(), FOOTER_LEN);
    assert_eq!(Footer::decode(&bytes).expect("decodes"), footer());
}

#[test]
fn footer_with_a_flipped_byte_is_refused() {
    let clean = footer().encode();
    for i in 0..FOOTER_LEN {
        let mut bytes = clean;
        bytes[i] ^= 0x80;
        assert!(
            Footer::decode(&bytes).is_err(),
            "flip at byte {i} was accepted"
        );
    }
}

#[test]
fn a_header_is_not_a_footer() {
    let mut bytes = [0u8; FOOTER_LEN];
    bytes[..HEADER_LEN].copy_from_slice(&header().encode());
    assert!(matches!(Footer::decode(&bytes), Err(FnfError::BadMagic)));
}

// ----------------------------------------------------------------- frame ---

fn head_frame(last: bool) -> FrameHead {
    FrameHead {
        kind: FrameKind::Head,
        last,
        packed: false,
        seq: 0,
        head_off: 0,
    }
}

#[test]
fn frame_round_trips() {
    let mut out = Vec::new();
    encode_frame(&head_frame(true), b"payload", LIMIT, &mut out).expect("encodes");
    assert_eq!(out.len(), FRAME_OVERHEAD + 7);
    let f = decode_frame(&out, 0, LIMIT).expect("decodes");
    assert_eq!(f.head, head_frame(true));
    assert_eq!(f.body, b"payload");
    assert_eq!(f.total_len, out.len());
}

/// `Format.corrupt_record_is_not_verified`.
#[test]
fn a_frame_with_any_flipped_byte_is_refused() {
    let mut clean = Vec::new();
    encode_frame(&head_frame(true), b"payload-bytes", LIMIT, &mut clean).expect("encodes");
    for i in 0..clean.len() {
        let mut bytes = clean.clone();
        bytes[i] ^= 0x04;
        assert!(
            decode_frame(&bytes, 0, LIMIT).is_err(),
            "flip at byte {i} was accepted"
        );
    }
}

/// `Format.short_record_is_not_verified`.
#[test]
fn a_short_frame_is_refused() {
    let mut out = Vec::new();
    encode_frame(&head_frame(true), b"payload", LIMIT, &mut out).expect("encodes");
    for cut in 0..out.len() {
        assert!(
            matches!(
                decode_frame(&out[..cut], 0, LIMIT),
                Err(FnfError::Truncated { .. })
            ),
            "cut at {cut} was not reported as truncated"
        );
    }
}

/// Threat T-13: the reader's limit, not a length read from the file, bounds a frame.
#[test]
fn a_declared_length_over_the_readers_limit_is_refused_before_the_body_is_touched() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&SYNC.to_le_bytes());
    bytes.extend_from_slice(&u32::MAX.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    assert!(matches!(
        decode_frame(&bytes, 0, LIMIT),
        Err(FnfError::FrameLength { .. })
    ));
}

#[test]
fn a_body_over_the_ceiling_is_refused_at_write() {
    let mut out = Vec::new();
    let body = vec![0u8; 100];
    let err = encode_frame(&head_frame(true), &body, 64, &mut out);
    assert!(matches!(err, Err(FnfError::FrameLength { .. })));
    assert!(out.is_empty(), "a refused frame wrote bytes");
}

#[test]
fn a_head_frame_that_is_not_first_in_its_chain_is_refused() {
    let bad = FrameHead {
        kind: FrameKind::Head,
        last: true,
        packed: false,
        seq: 3,
        head_off: 0,
    };
    let mut out = Vec::new();
    assert!(matches!(
        encode_frame(&bad, b"x", LIMIT, &mut out),
        Err(FnfError::FrameShape { .. })
    ));
}

// ----------------------------------------------------------------- chain ---

/// `ObjectFormat.a_chain_reads_back_as_the_partition`.
#[test]
fn a_chain_reads_back_as_the_partition() {
    let bodies: Vec<Vec<u8>> = (0..5u8).map(|i| vec![i; 10 + i as usize]).collect();
    let (data, _) = write_partitions(std::slice::from_ref(&bodies));
    let frames: Vec<_> = frames_of(&data);
    assert_eq!(frames.len(), 5);
    let parts = reassemble(&frames).expect("whole chain");
    let got: Vec<u8> = parts.concat();
    assert_eq!(got, bodies.concat());
}

fn frames_of(data: &[u8]) -> Vec<ferrosa_sstable::fnf::frame::FrameRef<'_>> {
    let mut frames = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        let f = decode_frame(&data[pos..], pos as u64, LIMIT).expect("clean data decodes");
        pos += f.total_len;
        frames.push(f);
    }
    frames
}

/// `ObjectFormat.a_gap_in_a_chain_is_refused`.
#[test]
fn a_chain_with_a_frame_missing_is_refused() {
    let bodies: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 8]).collect();
    let (data, _) = write_partitions(&[bodies]);
    let mut frames = frames_of(&data);
    frames.remove(2);
    assert!(matches!(
        reassemble(&frames),
        Err(FnfError::ChainGap {
            expected: 2,
            found: 3
        })
    ));
}

/// `ObjectFormat.a_chain_with_no_last_frame_is_refused`.
#[test]
fn a_chain_cut_before_its_last_frame_is_refused() {
    let bodies: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 8]).collect();
    let (data, _) = write_partitions(&[bodies]);
    let mut frames = frames_of(&data);
    frames.pop();
    assert!(matches!(reassemble(&frames), Err(FnfError::ChainNoLast)));
}

/// `ObjectFormat.a_chain_missing_its_first_frame_is_refused`.
#[test]
fn a_chain_missing_its_first_frame_is_refused() {
    let bodies: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 8]).collect();
    let (data, _) = write_partitions(&[bodies]);
    let mut frames = frames_of(&data);
    frames.remove(0);
    assert!(matches!(reassemble(&frames), Err(FnfError::ChainNotAtHead)));
}

#[test]
fn frames_after_the_last_one_are_refused() {
    let (data, _) = write_partitions(&three_partitions());
    let frames = frames_of(&data);
    // First partition is one frame; handing the reader two partitions' frames is a caller bug.
    assert!(matches!(
        reassemble(&frames[..2]),
        Err(FnfError::ChainPastLast)
    ));
}

#[test]
fn continuation_frames_point_back_at_their_head() {
    let (data, _) = write_partitions(&three_partitions());
    let frames = frames_of(&data);
    let second_head = frames[1].offset;
    assert_eq!(frames[1].head.kind, FrameKind::Head);
    assert_eq!(frames[2].head.kind, FrameKind::Cont);
    assert_eq!(frames[2].head.head_off, second_head);
    assert_eq!(frames[3].head.head_off, second_head);
    assert!(frames[3].head.last);
}

// ------------------------------------------------------------------ scan ---

/// `Format.scan_finds_every_verified_frame`.
#[test]
fn a_clean_file_scans_to_every_partition() {
    let (data, ends) = write_partitions(&three_partitions());
    let got = partition_events(&data);
    assert_eq!(got.len(), 3);
    assert_eq!(got[0], (0, ends[0], 1));
    assert_eq!(got[1], (ends[0], ends[1], 3));
    assert_eq!(got[2], (ends[1], ends[2], 2));
    let report = scan_data(&data, 0, LIMIT);
    assert_eq!(report.partitions, 3);
    assert_eq!(report.prefix_partitions, 3);
    assert_eq!(report.verified_end, data.len() as u64);
    assert_eq!(report.damaged_regions, 0);
    assert_eq!(report.unfinished_tail, None);
}

/// `Format.scan_is_a_prefix`: a torn tail leaves the partitions before it servable.
#[test]
fn a_torn_tail_leaves_the_verified_prefix() {
    let (data, ends) = write_partitions(&three_partitions());
    let cut = ends[1] as usize + 5;
    let report = scan_data(&data[..cut], 0, LIMIT);
    assert_eq!(report.prefix_partitions, 2);
    assert_eq!(report.partitions, 2);
    assert_eq!(report.verified_end, ends[1]);
}

/// ADR-022 "Frame chain": an unfinished chain at the tail is named, not served as a partition.
#[test]
fn an_unfinished_chain_at_the_tail_is_not_a_partition() {
    let (data, ends) = write_partitions(&three_partitions());
    let frames = frames_of(&data);
    // Cut exactly after the first frame of the third partition.
    let cut = (frames[4].offset as usize) + frames[4].total_len;
    let report = scan_data(&data[..cut], 0, LIMIT);
    assert_eq!(report.partitions, 2);
    assert_eq!(report.verified_end, ends[1]);
    assert_eq!(report.unfinished_tail, Some(ends[1]));
}

/// `Format.resync_loses_less_than_stopping`: damage costs the partition it is in.
#[test]
fn damage_in_one_partition_costs_only_that_partition() {
    let mut parts = three_partitions();
    parts.push(vec![b"delta".to_vec()]);
    parts.push(vec![b"echo".to_vec()]);
    let (mut data, ends) = write_partitions(&parts);
    // Flip a byte in the middle frame of the second partition.
    let frames = frames_of(&data);
    let victim = frames[2].offset as usize + FRAME_OVERHEAD + 1;
    data[victim] ^= 0xFF;
    let got = partition_events(&data);
    let heads: Vec<u64> = got.iter().map(|p| p.0).collect();
    assert_eq!(heads, vec![0, ends[1], ends[2], ends[3]]);
    let report = scan_data(&data, 0, LIMIT);
    assert_eq!(report.partitions, 4);
    assert_eq!(report.prefix_partitions, 1);
    assert_eq!(report.verified_end, ends[0]);
    assert_eq!(report.damaged_regions, 1);
    assert_eq!(report.damaged_bytes, ends[1] - ends[0]);
}

/// `Format.a_payload_can_contain_the_sync_word`: a sync word inside a body is not a boundary.
#[test]
fn a_sync_word_inside_a_body_does_not_fool_the_resync() {
    let mut tricky = Vec::new();
    tricky.extend_from_slice(b"xx");
    tricky.extend_from_slice(&SYNC.to_le_bytes());
    tricky.extend_from_slice(&8u32.to_le_bytes());
    tricky.extend_from_slice(&[0u8; 16]);
    let parts = vec![
        vec![b"first".to_vec()],
        vec![tricky.clone()],
        vec![b"third".to_vec()],
        vec![b"fourth".to_vec()],
    ];
    let (mut data, ends) = write_partitions(&parts);
    // Damage the length field of the tricky partition's frame, so the scan has to
    // resynchronise by walking through the body that holds a sync word and a plausible length.
    data[ends[0] as usize + 4] ^= 0xFF;
    let got = partition_events(&data);
    let heads: Vec<u64> = got.iter().map(|p| p.0).collect();
    assert_eq!(heads, vec![0, ends[1], ends[2]]);
}

/// `Format.resyncConfident` needs two accepted candidates, so a lone frame after damage is
/// not trusted.
#[test]
fn a_single_frame_after_damage_is_not_trusted() {
    let parts = vec![
        vec![b"first".to_vec()],
        vec![b"second".to_vec()],
        vec![b"third".to_vec()],
    ];
    let (mut data, ends) = write_partitions(&parts);
    data[ends[0] as usize + FRAME_OVERHEAD] ^= 0xFF;
    let report = scan_data(&data, 0, LIMIT);
    assert_eq!(report.partitions, 1);
    assert_eq!(report.damaged_bytes, ends[2] - ends[0]);
}

#[test]
fn a_continuation_with_no_chain_open_is_damage_not_a_partition() {
    let (data, _) = write_partitions(&three_partitions());
    let frames = frames_of(&data);
    // Start the scan at a continuation frame of the second partition.
    let start = frames[2].offset as usize;
    let got: Vec<ScanEvent> = Scanner::new(&data[start..], start as u64, LIMIT).collect();
    assert!(matches!(got[0], ScanEvent::Damaged { .. }));
    let partitions = got
        .iter()
        .filter(|e| matches!(e, ScanEvent::Partition(_)))
        .count();
    assert_eq!(partitions, 1, "only the third partition is whole");
}

/// `ObjectFormat.a_gap_in_a_chain_is_refused`, at the scan: a chain whose middle frame was
/// cleanly removed is damage, not a shorter partition.
#[test]
fn the_scan_does_not_report_a_chain_with_a_frame_cut_out() {
    let parts = vec![
        vec![b"a0".to_vec(), b"a1".to_vec(), b"a2".to_vec()],
        vec![b"second".to_vec()],
        vec![b"third".to_vec()],
    ];
    let (data, ends) = write_partitions(&parts);
    let frames = frames_of(&data);
    let cut_from = frames[1].offset as usize;
    let cut_to = cut_from + frames[1].total_len;
    let mut spliced = data[..cut_from].to_vec();
    spliced.extend_from_slice(&data[cut_to..]);

    let events: Vec<ScanEvent> = Scanner::new(&spliced, 0, LIMIT).collect();
    assert!(
        matches!(events[0], ScanEvent::Damaged { start: 0, .. }),
        "the cut chain was not reported as damage: {:?}",
        events[0]
    );
    let report = scan_data(&spliced, 0, LIMIT);
    assert_eq!(report.prefix_partitions, 0);
    assert_eq!(report.partitions, 2);
    assert_eq!(report.damaged_bytes, ends[0] - frames[1].total_len as u64);
}

/// A verified continuation frame that belongs to another partition does not complete a chain.
#[test]
fn the_scan_does_not_join_a_frame_from_another_partition() {
    let parts = vec![
        vec![b"a0".to_vec(), b"a1".to_vec()],
        vec![b"b0".to_vec(), b"b1".to_vec()],
        vec![b"third".to_vec()],
        vec![b"fourth".to_vec()],
    ];
    let (mut data, ends) = write_partitions(&parts);
    let frames = frames_of(&data);
    // Overwrite the second partition's continuation with the first partition's. It still
    // verifies, is at position 1 and is marked last, but it points at the first head.
    let (src_off, src_len) = (frames[1].offset as usize, frames[1].total_len);
    let (dst_off, dst_len) = (frames[3].offset as usize, frames[3].total_len);
    assert_eq!(src_len, dst_len);
    data.copy_within(src_off..src_off + src_len, dst_off);

    let heads: Vec<u64> = partition_events(&data).iter().map(|p| p.0).collect();
    assert_eq!(heads, vec![0, ends[1], ends[2]]);
    let report = scan_data(&data, 0, LIMIT);
    assert_eq!(report.damaged_bytes, ends[1] - ends[0]);
}

// ----------------------------------------------------------- file state ---

/// `Format.absent_footer_is_recoverable`, `Format.count_mismatch_downgrades_to_recoverable`,
/// `Format.torn_is_not_servable`.
#[test]
fn file_state_follows_the_model() {
    let f = |count| Footer {
        partition_count: count,
        ..footer()
    };
    assert_eq!(
        state_of(true, None, 7),
        FileState::Recoverable { partitions: 7 }
    );
    assert_eq!(
        state_of(true, Some(&f(100)), 60),
        FileState::Recoverable { partitions: 60 }
    );
    assert_eq!(state_of(true, Some(&f(60)), 60), FileState::Complete);
    assert_eq!(state_of(false, Some(&f(60)), 60), FileState::Torn);
    assert!(FileState::Complete.servable());
    assert!(FileState::Recoverable { partitions: 0 }.servable());
    assert!(!FileState::Torn.servable());
}

// ------------------------------------------------------------ properties ---

fn arb_partitions() -> impl Strategy<Value = Vec<Vec<Vec<u8>>>> {
    let body = proptest::collection::vec(any::<u8>(), 0..64);
    let partition = proptest::collection::vec(body, 1..5);
    proptest::collection::vec(partition, 1..12)
}

proptest! {
    /// Cutting a file anywhere leaves exactly the partitions that were completely written.
    #[test]
    fn any_cut_leaves_exactly_the_completed_partitions(
        parts in arb_partitions(),
        cut_seed in any::<u64>(),
    ) {
        let (data, ends) = write_partitions(&parts);
        let cut = (cut_seed % (data.len() as u64 + 1)) as usize;
        let report = scan_data(&data[..cut], 0, LIMIT);
        let expected = ends.iter().filter(|e| **e as usize <= cut).count() as u64;
        prop_assert_eq!(report.prefix_partitions, expected);
        prop_assert!(report.verified_end as usize <= cut);
    }

    /// Whatever one byte is damaged, every partition the scan reports is byte-for-byte one that
    /// was written. Damage can cost partitions; it cannot produce one.
    #[test]
    fn damage_never_produces_a_partition_that_was_not_written(
        parts in arb_partitions(),
        at_seed in any::<u64>(),
        flip in 1u8..=255,
    ) {
        let (clean, ends) = write_partitions(&parts);
        let mut data = clean.clone();
        let at = (at_seed % data.len() as u64) as usize;
        data[at] ^= flip;
        let mut starts = vec![0u64];
        starts.extend_from_slice(&ends[..ends.len() - 1]);
        for (head, end, _) in partition_events(&data) {
            let idx = starts.iter().position(|s| *s == head);
            prop_assert!(idx.is_some(), "reported a partition at {} that was never written", head);
            prop_assert_eq!(end, ends[idx.unwrap()]);
            let (h, e) = (head as usize, end as usize);
            prop_assert_eq!(&data[h..e], &clean[h..e]);
        }
    }
}

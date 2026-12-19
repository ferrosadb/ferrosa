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

//! Review finding 3: the v2 reader holds at most one section, whatever the
//! segment size; it refuses an oversized entry before decoding it; and its
//! section-at-a-time walk resyncs and quarantines exactly as the whole-file
//! [`scan`] does. The writer keeps every section within the max section.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

use super::config::{CommitLogFormat, TableId};
use super::descriptor::HEADER_SIZE;
use super::reader::{quarantine_path, SegmentEntryRead, SegmentReader};
use super::segment::Segment;
use super::v2_codec::{scan, Piece};
use super::v2_entry::MutationParts;
use super::v2_integration_tests::{mutation, SEGMENT};
use super::Mutation;

/// The reader's scan window and its sync-word overlap.
const WINDOW_BYTES: usize = 64 * 1024 + 3;

fn big_mutation(n: u32, value_len: usize) -> Mutation {
    let ts = 1_765_500_000_000_000 + i64::from(n);
    Mutation {
        layout: None,
        mutation_id: {
            let mut id = [0xA5u8; 16];
            id[..4].copy_from_slice(&(n + 1).to_le_bytes());
            id
        },
        keyspace: "ks".into(),
        table: "t".into(),
        key: DecoratedKey::new(PartitionKey::new(format!("key{n}").into_bytes())),
        rows: smallvec::smallvec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(vec![0x42; value_len], ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        })],
        timestamp: ts,
    }
}

fn append(segment: &Segment, m: &Mutation) {
    let table = TableId::new(m.keyspace.as_str(), m.table.as_str());
    segment
        .append_v2(&table, &MutationParts::of(m))
        .unwrap()
        .expect("room in the segment");
    segment.writer_done();
}

/// A v2 segment of `size` bytes holding one flushed section per group.
fn segment_with(dir: &Path, size: usize, sections: &[Vec<Mutation>]) -> PathBuf {
    let segment = Segment::with_format(1, size, dir, Default::default(), CommitLogFormat::Fnf);
    for section in sections {
        for m in section {
            append(&segment, m);
        }
        segment.flush_to_disk().unwrap();
    }
    segment.path().to_path_buf()
}

fn small_sections(groups: u32, per: u32) -> Vec<Vec<Mutation>> {
    (0..groups)
        .map(|g| (0..per).map(|i| mutation("t", g * per + i)).collect())
        .collect()
}

/// A 1 GiB segment (sparse: a few sections, then unwritten space) reads
/// every entry while holding at most one max section and one scan window.
#[test]
fn a_gigabyte_sparse_segment_reads_with_at_most_one_section_buffered() {
    const MAX_SECTION: usize = 128 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let path = segment_with(dir.path(), SEGMENT, &small_sections(3, 50));
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(1 << 30).unwrap();
    drop(file);

    let mut reader = SegmentReader::open_with_max_section(&path, MAX_SECTION).unwrap();
    let got = reader.read_all().unwrap();
    assert_eq!(got.len(), 150);
    assert!(
        !reader.rejected_records(),
        "an unwritten tail is not damage"
    );
    let peak = reader.buffered_file_bytes();
    assert!(
        peak <= MAX_SECTION + WINDOW_BYTES,
        "the reader held {peak} bytes of a 1 GiB segment; the bound is one {MAX_SECTION}-byte \
         section plus a {WINDOW_BYTES}-byte window"
    );
}

/// The writer closes a section before an entry would grow it past the max
/// section, so the reader's bound never quarantines a valid section.
#[test]
fn the_writer_keeps_every_section_within_the_max_section() {
    const MAX_SECTION: usize = 96 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let segment = Segment::with_format(
        1,
        4 << 20,
        dir.path(),
        Default::default(),
        CommitLogFormat::Fnf,
    );
    segment.set_v2_max_section_for_test(MAX_SECTION);
    for n in 0..400 {
        append(&segment, &big_mutation(n, 1000));
    }
    segment.flush_to_disk().unwrap();

    let bytes = std::fs::read(segment.path()).unwrap();
    let mut frames = 0;
    let mut entries = 0;
    for piece in scan(&bytes[HEADER_SIZE..], 1, u32::MAX) {
        match piece {
            Piece::Frame { len, section, .. } => {
                assert!(len <= MAX_SECTION, "a {len}-byte section was written");
                frames += 1;
                entries += section.entries.len();
            }
            Piece::Unwritten { .. } => {}
            other => panic!("the writer left a damaged run: {other:?}"),
        }
    }
    assert_eq!(entries, 400);
    assert!(
        frames >= 10,
        "expected the writer to close sections, got {frames}"
    );
}

/// The payload limit applies as each entry is decoded: an entry over it is
/// reported without being decoded (its bytes are never copied out of the
/// section buffer) and is not consumed, so a retry sees it again.
#[test]
fn an_oversized_entry_is_refused_before_it_is_decoded_and_is_not_consumed() {
    const BIG: usize = 100 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let path = segment_with(
        dir.path(),
        SEGMENT,
        &[vec![
            mutation("t", 1),
            big_mutation(2, BIG),
            mutation("t", 3),
        ]],
    );
    let mut reader = SegmentReader::open(&path).unwrap();
    let key = |read: Option<SegmentEntryRead>| match read {
        Some(SegmentEntryRead::Mutation(_, m)) => m.key.key.as_bytes().to_vec(),
        other => panic!("expected a mutation, got {:?}", other.map(|_| "a refusal")),
    };
    assert_eq!(key(reader.next_entry_bounded(4096).unwrap()), b"key1");

    let refused = |read| match read {
        Some(SegmentEntryRead::PayloadTooLarge { position, bytes }) => (position, bytes),
        _ => panic!("the oversized entry was not refused"),
    };
    let (position, bytes) = refused(reader.next_entry_bounded(4096).unwrap());
    assert!(bytes > BIG, "{bytes}");
    assert!(
        reader.v2_decoded_bytes() < BIG as u64,
        "the oversized entry was decoded ({} bytes) before it was refused",
        reader.v2_decoded_bytes()
    );
    assert_eq!(
        refused(reader.next_entry_bounded(4096).unwrap()),
        (position, bytes),
        "a refused entry must stay unconsumed"
    );

    assert_eq!(key(reader.next_entry_bounded(usize::MAX).unwrap()), b"key2");
    assert_eq!(key(reader.next_entry_bounded(4096).unwrap()), b"key3");
    assert!(reader.next_entry_bounded(4096).unwrap().is_none());
}

/// Review finding 6: a section close reuses the registry's serialized
/// trailer; only a registration (a new snapshot) serializes it again.
#[test]
fn a_section_close_serializes_the_trailer_only_when_the_registry_changed() {
    let dir = tempfile::tempdir().unwrap();
    let segment = Segment::with_format(
        1,
        4 << 20,
        dir.path(),
        Default::default(),
        CommitLogFormat::Fnf,
    );
    let in_table = |table: &str, n: u32| Mutation {
        table: table.into(),
        ..mutation("t", n)
    };
    for t in 0..64 {
        append(&segment, &in_table(&format!("t{t}"), t));
    }
    segment.flush_to_disk().unwrap();

    let before = super::segment_v2::trailer_builds();
    for n in 0..20 {
        append(&segment, &in_table("t3", 100 + n));
        segment.flush_to_disk().unwrap();
    }
    let builds = super::segment_v2::trailer_builds() - before;
    assert!(
        builds <= 1,
        "20 closes over an unchanged 64-table registry serialized the trailer {builds} times"
    );

    append(&segment, &in_table("new_table", 500));
    segment.flush_to_disk().unwrap();
    assert_eq!(
        super::segment_v2::trailer_builds() - before - builds,
        1,
        "a registration must serialize the new trailer once"
    );
    let replayed = SegmentReader::open(segment.path())
        .unwrap()
        .read_all()
        .unwrap();
    assert_eq!(replayed.len(), 85);
    assert_eq!(replayed[84].1.table, "new_table");
}

/// Deterministic byte flips (SplitMix64), so a failure names its seed.
fn flips(seed: u64, len: usize, n: usize) -> Vec<usize> {
    let mut state = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    (0..n)
        .map(|_| {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            ((z ^ (z >> 31)) % len as u64) as usize
        })
        .collect()
}

/// Section-at-a-time and whole-file walks agree on every damaged segment:
/// the same entries apply, the same runs are quarantined byte for byte, and
/// a torn tail is reported, not quarantined. A 200 KiB junk run spans
/// several scan windows, and the reader still holds one section at most.
#[test]
fn the_bounded_reader_matches_the_whole_file_scan_under_damage() {
    const MAX_SECTION: usize = 128 * 1024;
    let limit = (MAX_SECTION - 12) as u32;
    let dir = tempfile::tempdir().unwrap();
    let path = segment_with(dir.path(), 1 << 20, &small_sections(4, 30));
    let clean = std::fs::read(&path).unwrap();
    let pieces = scan(&clean[HEADER_SIZE..], 1, limit);
    let first_end = HEADER_SIZE + pieces[0].range().end;
    let second = HEADER_SIZE + pieces[1].range().start;

    let mut damaged = clean[..first_end].to_vec();
    damaged.extend(std::iter::repeat_n(0xAB, 200 * 1024));
    damaged.extend_from_slice(&clean[first_end..]);
    damaged.extend_from_slice(&clean[second..second + 20]);

    for seed in 0..24u64 {
        let mut bytes = damaged.clone();
        for at in flips(seed, bytes.len() - HEADER_SIZE, (seed % 3) as usize) {
            bytes[HEADER_SIZE + at] ^= 0x5A;
        }
        let case = tempfile::tempdir().unwrap();
        let file = case.path().join(path.file_name().unwrap());
        std::fs::write(&file, &bytes).unwrap();

        let mut want_positions = Vec::new();
        let mut want_junk = Vec::new();
        let mut want_tail = false;
        for piece in scan(&bytes[HEADER_SIZE..], 1, limit) {
            let start = (HEADER_SIZE + piece.range().start) as u64;
            match piece {
                Piece::Frame { section, .. } => want_positions.extend(
                    section
                        .entries
                        .iter()
                        .map(|(off, _)| start + u64::from(*off)),
                ),
                Piece::Junk { .. } => {
                    want_junk.push(start..(HEADER_SIZE + piece.range().end) as u64)
                }
                Piece::IncompleteTail { .. } => want_tail = true,
                Piece::Unwritten { .. } => {}
            }
        }

        let mut reader = SegmentReader::open_with_max_section(&file, MAX_SECTION).unwrap();
        let got: Vec<u64> = reader
            .read_all()
            .unwrap()
            .iter()
            .map(|(p, _)| p.offset)
            .collect();
        assert_eq!(got, want_positions, "seed {seed}: applied entries differ");
        for run in &want_junk {
            let copied = std::fs::read(quarantine_path(&file, run.start))
                .unwrap_or_else(|e| panic!("seed {seed}: run {run:?} not quarantined: {e}"));
            assert_eq!(
                copied,
                bytes[run.start as usize..run.end as usize],
                "seed {seed}: quarantine of {run:?} is not byte for byte"
            );
        }
        let quarantined = std::fs::read_dir(case.path())
            .unwrap()
            .filter(|e| {
                let name = e.as_ref().unwrap().file_name();
                let name = name.to_string_lossy();
                name.contains(".quarantine.") && !name.ends_with(".report")
            })
            .count();
        assert_eq!(
            quarantined,
            want_junk.len(),
            "seed {seed}: extra quarantine files"
        );
        assert_eq!(
            reader.rejected_records(),
            want_tail || !want_junk.is_empty(),
            "seed {seed}"
        );
        assert!(
            reader.buffered_file_bytes() <= MAX_SECTION + WINDOW_BYTES,
            "seed {seed}: {} bytes buffered",
            reader.buffered_file_bytes()
        );
    }
}

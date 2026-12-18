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

//! A table written in the `fnf` format reads back through the ordinary reader.
//!
//! The oracle is the BTI writer with compression off: for the same input the
//! `fnf` writer must produce the same index, row index, filter and statistics
//! components (so every stored position means the same thing), and the reader
//! must return the same partitions from the `fnf` data file as from the BTI
//! one. Damage tests then check that a bad frame is refused, not served.

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]

mod support;

use std::sync::Arc;

use proptest::prelude::*;

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::compression::Compression;
use ferrosa_sstable::fnf::directory::{Directory, DIRECTORY_ENTRY_LEN, DIRECTORY_HEAD_LEN};
use ferrosa_sstable::fnf::footer::FOOTER_LEN;
use ferrosa_sstable::fnf::framer::{Framer, FramerConfig};
use ferrosa_sstable::fnf::header::{Header, HEADER_LEN};
use ferrosa_sstable::fnf::scan::FileState;
use ferrosa_sstable::fnf::{sniff_format, SstableFormat};
use ferrosa_sstable::io::FileReadAt;
use ferrosa_sstable::reader::verification::VerificationMode;
use ferrosa_sstable::reader::{SSTableComponents, SSTableReader};
use ferrosa_sstable::statistics::SerializationHeader;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_sstable::writer::{SSTableWriter, WriteOptions};

use support::generators::{arb_case, ColumnKind, Schema, SizeProfile};
use support::legacy_writer::{legacy_write, legacy_write_file_backed, ComponentBytes};

fn fnf_options() -> WriteOptions {
    WriteOptions {
        compression: None,
        format: SstableFormat::Fnf,
        ..WriteOptions::default()
    }
}

fn bti_options() -> WriteOptions {
    WriteOptions {
        compression: None,
        ..WriteOptions::default()
    }
}

fn clustered_schema() -> Schema {
    Schema {
        clustering: vec![ColumnKind::Int32],
        static_columns: vec![],
        regular_columns: vec![ColumnKind::Bytes],
        complex_collections: false,
        min_timestamp: 0,
    }
}

fn partition(key: &[u8], rows: i32, value_len: usize) -> Partition {
    let rows = (0..rows)
        .map(|i| {
            Arc::new(Row {
                clustering: i.to_be_bytes().to_vec(),
                cells: vec![(
                    0,
                    CellValue::live(vec![(i % 251) as u8; value_len], i64::from(i) + 1),
                )],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(i64::from(i) + 1),
            })
        })
        .collect();
    Partition {
        key: DecoratedKey::new(PartitionKey::new(key.to_vec())),
        deletion: DeletionTime::LIVE,
        static_row: None,
        rows,
    }
}

/// `n` partitions in token order, each with `rows` rows of `value_len` bytes.
fn partitions(n: usize, rows: i32, value_len: usize) -> Vec<Partition> {
    let mut all: Vec<Partition> = (0..n)
        .map(|i| partition(format!("key-{i:06}").as_bytes(), rows, value_len))
        .collect();
    all.sort_by(|a, b| a.key.cmp(&b.key));
    all
}

fn try_open(bytes: &ComponentBytes) -> ferrosa_common::Result<SSTableReader<Vec<u8>>> {
    SSTableReader::open(SSTableComponents {
        data: bytes.data.clone(),
        partitions: bytes.partitions.clone(),
        rows: bytes.rows.clone(),
        filter: bytes.filter.clone(),
        compression_info: bytes.compression_info.clone(),
        statistics: bytes.statistics.clone(),
    })
}

fn open(bytes: &ComponentBytes) -> SSTableReader<Vec<u8>> {
    try_open(bytes).expect("open")
}

fn read_all(reader: &SSTableReader<Vec<u8>>) -> Vec<Partition> {
    let mut iter = reader.partitions_iter().expect("partitions_iter");
    let mut out = Vec::new();
    while let Some(p) = iter.next_partition().expect("next_partition") {
        out.push(p);
    }
    out
}

fn scan_all(reader: &SSTableReader<Vec<u8>>) -> Vec<Partition> {
    let mut iter = reader.scan_iter().expect("scan_iter");
    let mut out = Vec::new();
    while let Some(p) = iter.next_partition().expect("next_partition") {
        out.push(p);
    }
    out
}

/// Whether a full scan of `reader` ends in an error.
fn scan_fails(reader: &SSTableReader<Vec<u8>>) -> bool {
    let Ok(mut iter) = reader.scan_iter() else {
        return true;
    };
    // Bounded: every pass yields a partition or ends the scan.
    loop {
        match iter.next_partition() {
            Ok(Some(_)) => {}
            Ok(None) => return false,
            Err(_) => return true,
        }
    }
}

/// Asserts the components that hold positions are the same in both formats.
fn assert_same_index_components(bti: &ComponentBytes, fnf: &ComponentBytes) {
    assert_eq!(bti.partitions, fnf.partitions, "Partitions.db differs");
    assert_eq!(bti.rows, fnf.rows, "Rows.db differs");
    assert_eq!(bti.filter, fnf.filter, "Filter.db differs");
    assert_eq!(bti.statistics, fnf.statistics, "Statistics.db differs");
}

#[test]
fn the_default_format_is_bti() {
    assert_eq!(WriteOptions::default().format, SstableFormat::Bti);
    let header = clustered_schema().header();
    let out = legacy_write(&partitions(3, 2, 8), &header, bti_options()).unwrap();
    assert_eq!(sniff_format(&out.data), SstableFormat::Bti);
    assert!(!open(&out).is_fnf());
}

#[test]
fn an_fnf_table_starts_with_the_magic_and_reads_back() {
    let header = clustered_schema().header();
    let input = partitions(50, 4, 64);
    let bti = legacy_write(&input, &header, bti_options()).unwrap();
    let fnf = legacy_write(&input, &header, fnf_options()).unwrap();

    assert_eq!(sniff_format(&fnf.data), SstableFormat::Fnf);
    assert!(fnf.compression_info.is_none());
    assert_same_index_components(&bti, &fnf);

    let reader = open(&fnf);
    assert!(reader.is_fnf());
    assert_eq!(reader.key_count(), 50);
    assert_eq!(read_all(&reader), read_all(&open(&bti)));
    assert_eq!(scan_all(&reader), input);
    for p in &input {
        let got = reader.get_partition(&p.key).unwrap().expect("point read");
        assert_eq!(&got, p);
    }
    reader.validate_data_extent().unwrap();
}

#[test]
fn the_data_length_the_reader_reports_is_the_partition_stream() {
    let header = clustered_schema().header();
    let input = partitions(20, 3, 100);
    let bti = legacy_write(&input, &header, bti_options()).unwrap();
    let fnf = legacy_write(&input, &header, fnf_options()).unwrap();
    assert_eq!(
        open(&fnf).data_file_length().unwrap(),
        bti.data.len() as u64,
        "positions in the index are positions in the BTI partition stream"
    );
    assert!(fnf.data.len() > bti.data.len(), "frames add bytes");
}

#[test]
fn a_partition_longer_than_a_frame_reads_back_by_key_and_by_row() {
    let header = clustered_schema().header();
    // 600 rows of 1 KiB: about 600 KiB, so about 19 frames of 32 KiB.
    let mut input = vec![
        partition(b"small-a", 1, 10),
        partition(b"wide", 600, 1024),
        partition(b"small-b", 1, 10),
    ];
    input.sort_by(|a, b| a.key.cmp(&b.key));
    let bti = legacy_write(&input, &header, bti_options()).unwrap();
    let fnf = legacy_write(&input, &header, fnf_options()).unwrap();
    assert_same_index_components(&bti, &fnf);

    let reader = open(&fnf);
    assert_eq!(read_all(&reader), input);
    let wide = input.iter().find(|p| p.rows.len() == 600).unwrap();
    assert_eq!(&reader.get_partition(&wide.key).unwrap().unwrap(), wide);
    for i in [0i32, 1, 31, 32, 299, 598, 599] {
        let row = reader
            .get_clustering_row(&wide.key, &i.to_be_bytes())
            .unwrap()
            .expect("row by clustering key");
        assert_eq!(row.rows.len(), 1);
        assert_eq!(row.rows[0], wide.rows[i as usize]);
    }
}

#[test]
fn an_empty_fnf_table_opens_with_no_partitions() {
    let header = clustered_schema().header();
    let fnf = legacy_write(&[], &header, fnf_options()).unwrap();
    assert_eq!(sniff_format(&fnf.data), SstableFormat::Fnf);
    let reader = open(&fnf);
    assert!(reader.is_fnf());
    assert_eq!(read_all(&reader), vec![]);
    assert_eq!(reader.data_file_length().unwrap(), 0);
}

fn fnf_with(compression: Compression) -> WriteOptions {
    WriteOptions {
        compression: Some(compression),
        format: SstableFormat::Fnf,
        ..WriteOptions::default()
    }
}

/// Values no codec can shrink.
fn noisy_partitions(n: usize) -> Vec<Partition> {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut all: Vec<Partition> = (0..n)
        .map(|i| {
            let mut p = partition(format!("noise-{i:05}").as_bytes(), 3, 1);
            for row in &mut p.rows {
                let bytes: Vec<u8> = (0..700)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        (state >> 24) as u8
                    })
                    .collect();
                Arc::make_mut(row).cells[0].1 = CellValue::live(bytes, 1);
            }
            p
        })
        .collect();
    all.sort_by(|a, b| a.key.cmp(&b.key));
    all
}

#[test]
fn the_table_codec_compresses_an_fnf_file_and_changes_nothing_else() {
    let header = clustered_schema().header();
    let input = partitions(200, 6, 400);
    let plain = legacy_write(&input, &header, fnf_options()).unwrap();
    for codec in [Compression::Lz4, Compression::Zstd { level: 3 }] {
        let packed = legacy_write(&input, &header, fnf_with(codec.clone())).unwrap();
        assert!(packed.compression_info.is_none(), "no CompressionInfo.db");
        assert!(
            packed.data.len() * 4 < plain.data.len(),
            "{codec:?}: {} bytes compressed, {} stored as written",
            packed.data.len(),
            plain.data.len()
        );
        // Positions are positions in the partition stream, so the index
        // components do not depend on the codec.
        assert_eq!(packed.partitions, plain.partitions, "{codec:?}");
        assert_eq!(packed.rows, plain.rows, "{codec:?}");
        assert_eq!(packed.filter, plain.filter, "{codec:?}");
        let reader = open(&packed);
        assert!(reader.is_fnf());
        assert_eq!(read_all(&reader), input, "{codec:?}");
        for p in input.iter().step_by(17) {
            assert_eq!(
                reader.get_partition(&p.key).unwrap().as_ref(),
                Some(p),
                "{codec:?}: point read"
            );
        }
    }
}

#[test]
fn a_frame_that_does_not_shrink_is_stored_as_written() {
    let header = clustered_schema().header();
    let input = noisy_partitions(120);
    let plain = legacy_write(&input, &header, fnf_options()).unwrap();
    let packed = legacy_write(&input, &header, fnf_with(Compression::Lz4)).unwrap();
    assert_eq!(
        packed.data.len(),
        plain.data.len(),
        "incompressible bodies are not stored larger than they are"
    );
    assert_ne!(packed.data, plain.data, "the header names the codec");
    assert_eq!(read_all(&open(&packed)), input);
}

#[test]
fn a_compressed_file_refuses_damage_and_a_codec_it_was_not_written_with() {
    let header = clustered_schema().header();
    let input = partitions(60, 6, 400);
    let packed = legacy_write(&input, &header, fnf_with(Compression::Lz4)).unwrap();
    let frames_end = Directory::open(&packed.data)
        .unwrap()
        .directory
        .frames_end() as usize;

    // Any flipped byte inside the frames fails the read of its slot.
    for at in [
        HEADER_LEN + 13,
        HEADER_LEN + 30,
        frames_end / 2,
        frames_end - 1,
    ] {
        let mut damaged = clone_components(&packed);
        flip(&mut damaged.data, at);
        let reader = open(&damaged);
        assert!(scan_fails(&reader), "a flipped byte at {at} went unnoticed");
    }

    // A header that names another codec, with its checksum made valid: the
    // packed frames do not decode, and nothing is returned in their place.
    let opened = Directory::open(&packed.data).unwrap();
    for flags in [0u16, 2] {
        let mut other = clone_components(&packed);
        let forged = Header {
            flags,
            ..opened.header
        };
        other.data[..HEADER_LEN].copy_from_slice(&forged.encode());
        let reader = open(&other);
        assert!(
            scan_fails(&reader),
            "flags {flags}: frames decoded with the wrong codec"
        );
    }

    // Flags no reader knows are refused at open.
    let mut unknown = clone_components(&packed);
    let forged = Header {
        flags: 9,
        ..opened.header
    };
    unknown.data[..HEADER_LEN].copy_from_slice(&forged.encode());
    assert!(try_open(&unknown).is_err());
}

#[test]
fn the_file_backed_writer_produces_the_same_fnf_table_and_it_verifies() {
    for options in [
        fnf_options(),
        fnf_with(Compression::Lz4),
        fnf_with(Compression::Zstd { level: 3 }),
    ] {
        file_backed_fnf_table_verifies(options);
    }
}

fn file_backed_fnf_table_verifies(options: WriteOptions) {
    let header = clustered_schema().header();
    let input = partitions(300, 6, 300);
    let dir = tempfile::tempdir().unwrap();
    let staging = dir.path().join("staging");
    let mut writer =
        SSTableWriter::new_file_backed(options.clone(), header.clone(), staging.join("Data.raw"))
            .unwrap();
    for p in &input {
        writer.add_partition(p).unwrap();
    }
    let files = writer.finish_to_directory(&staging).unwrap();
    assert!(files.compression_info.is_none());

    let mut reader = SSTableReader::open(SSTableComponents {
        data: FileReadAt::open(&files.data).unwrap(),
        partitions: FileReadAt::open(&files.partitions).unwrap(),
        rows: FileReadAt::open(&files.rows).unwrap(),
        filter: std::fs::read(&files.filter).unwrap(),
        compression_info: None,
        statistics: std::fs::read(&files.statistics).unwrap(),
    })
    .unwrap();
    assert!(reader.is_fnf());
    reader
        .load_digest(&std::fs::read(&files.digest).unwrap())
        .unwrap();
    if let Some(crc) = &files.crc {
        reader.load_crc_table(&std::fs::read(crc).unwrap()).unwrap();
    }
    reader.verify_digest().unwrap();
    let proof = reader
        .verify_integrity(VerificationMode::DecodeRows, |_| Ok(()))
        .expect("verify_integrity");
    assert_eq!(proof.partitions(), 300);
    assert_eq!(proof.rows(), 300 * 6);
    assert_eq!(proof.raw_bytes(), files.data_len);

    let mut scan = reader.compaction_scan_iter(1 << 20).unwrap();
    let mut scanned = Vec::new();
    while let Some(p) = scan.next_partition().unwrap() {
        scanned.push(p);
    }
    assert_eq!(scanned, input);
    for p in input.iter().step_by(37) {
        assert_eq!(&reader.get_partition(&p.key).unwrap().unwrap(), p);
    }

    // The streamed rows path (begin/row/end) frames the same way.
    let in_memory = legacy_write(&input, &header, options).unwrap();
    assert_eq!(read_all(&open(&in_memory)), input);
}

#[test]
fn a_streamed_partition_reads_back() {
    let header = clustered_schema().header();
    let input = partitions(5, 2000, 40);
    let mut writer = SSTableWriter::new(fnf_options(), header.clone());
    for p in &input {
        writer.begin_partition(&p.key, p.deletion, None).unwrap();
        for row in &p.rows {
            writer.write_partition_row(row).unwrap();
        }
        writer.end_partition().unwrap();
    }
    let out: ComponentBytes = writer.finish().unwrap().into();
    assert_eq!(read_all(&open(&out)), input);
}

/// Flips one bit of the byte at `at`.
fn flip(data: &mut [u8], at: usize) {
    data[at] ^= 0x40;
}

#[test]
fn a_damaged_frame_is_refused_and_other_slots_still_read() {
    let header = clustered_schema().header();
    // Each partition is about 50 KiB, so each gets a slot of its own.
    let input = partitions(8, 50, 1000);
    let mut fnf = legacy_write(&input, &header, fnf_options()).unwrap();

    // Damage one byte in the middle of the frames.
    let opened = Directory::open(&fnf.data).unwrap();
    let mid = (HEADER_LEN as u64 + opened.directory.frames_end()) / 2;
    flip(&mut fnf.data, mid as usize);

    let reader = open(&fnf);
    let mut ok = 0;
    let mut refused = 0;
    for p in &input {
        match reader.get_partition(&p.key) {
            Ok(Some(got)) => {
                assert_eq!(&got, p, "a partition that reads must read correctly");
                ok += 1;
            }
            Ok(None) => panic!("a present partition was reported absent"),
            Err(_) => refused += 1,
        }
    }
    assert!(
        refused >= 1,
        "the partition holding the damaged byte is refused"
    );
    assert!(ok >= 6, "partitions in other slots still read, got {ok}");
    let mut iter = reader.scan_iter().unwrap();
    let mut scan_failed = false;
    for _ in 0..input.len() + 1 {
        match iter.next_partition() {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {
                scan_failed = true;
                break;
            }
        }
    }
    assert!(scan_failed, "a full scan reports the damage");
}

#[test]
fn a_file_with_no_footer_is_refused_by_the_reader_and_walkable_by_a_tool() {
    let header = clustered_schema().header();
    let input = partitions(40, 5, 500);
    let whole = legacy_write(&input, &header, fnf_options()).unwrap();
    let opened = Directory::open(&whole.data).unwrap();
    assert_eq!(opened.state, FileState::Complete);
    assert_eq!(opened.footer.unwrap().partition_count, 40);

    // Cut the footer off, then the directory too.
    for cut_to in [
        whole.data.len() - FOOTER_LEN,
        whole.data.len() - 1,
        opened.directory.frames_end() as usize,
    ] {
        let mut cut = ComponentBytes {
            data: whole.data[..cut_to].to_vec(),
            ..clone_components(&whole)
        };
        let reopened = Directory::open(&cut.data).unwrap();
        assert_eq!(reopened.state, FileState::Recoverable { partitions: 40 });
        assert_eq!(
            reopened.directory.logical_len(),
            opened.directory.logical_len()
        );
        // Every partition is still in the frames (a salvage tool can walk
        // them), but the reader does not serve a file with no footer.
        assert!(try_open(&cut).is_err(), "cut to {cut_to}");
        // A damaged footer byte is handled the same way.
        if cut_to == whole.data.len() - 1 {
            cut.data = whole.data.clone();
            let last = cut.data.len() - 1;
            flip(&mut cut.data, last);
            assert!(try_open(&cut).is_err());
        }
    }
}

#[test]
fn a_file_cut_inside_a_partition_keeps_only_whole_partitions() {
    let header = clustered_schema().header();
    let input = partitions(6, 100, 1000);
    let whole = legacy_write(&input, &header, fnf_options()).unwrap();
    let frames_end = Directory::open(&whole.data).unwrap().directory.frames_end() as usize;
    // Cut 10 bytes before the end of the last frame.
    let (rebuilt, kept) = Directory::rebuild(
        &whole.data[..frames_end - 10].to_vec(),
        (frames_end - 10) as u64,
    )
    .unwrap();
    assert_eq!(kept, 5, "the cut partition is not counted");
    // Exactly the first five partitions: none of the cut partition's frames.
    let first_five = legacy_write(&input[..5], &header, fnf_options()).unwrap();
    let expected = Directory::open(&first_five.data).unwrap().directory;
    assert_eq!(rebuilt.logical_len(), expected.logical_len());
    assert_eq!(rebuilt.frames_end(), expected.frames_end());
}

#[test]
fn a_damaged_stored_directory_is_not_trusted() {
    let header = clustered_schema().header();
    let input = partitions(8, 50, 1000);
    let whole = legacy_write(&input, &header, fnf_options()).unwrap();
    let opened = Directory::open(&whole.data).unwrap();
    assert!(opened.directory.slots() >= 3);
    // Move the file offset in the second entry by one byte. The entry stays
    // in order, so only the directory's checksum can tell.
    let mut damaged = clone_components(&whole);
    let entry_file_off =
        opened.directory.frames_end() as usize + DIRECTORY_HEAD_LEN + DIRECTORY_ENTRY_LEN + 8;
    damaged.data[entry_file_off] = damaged.data[entry_file_off].wrapping_add(1);
    let reopened = Directory::open(&damaged.data).unwrap();
    assert_eq!(
        reopened.state,
        FileState::Recoverable { partitions: 8 },
        "the stored directory is dropped and rebuilt from the frames"
    );
    assert!(reopened.footer.is_none());
    assert!(
        try_open(&damaged).is_err(),
        "the reader refuses a file whose stored directory does not verify"
    );
}

fn clone_components(c: &ComponentBytes) -> ComponentBytes {
    ComponentBytes {
        data: c.data.clone(),
        partitions: c.partitions.clone(),
        rows: c.rows.clone(),
        filter: c.filter.clone(),
        compression_info: c.compression_info.clone(),
        statistics: c.statistics.clone(),
        digest: c.digest.clone(),
        crc: c.crc.clone(),
        toc: c.toc.clone(),
    }
}

#[test]
fn a_bti_header_cannot_be_given_compression_info_with_an_fnf_data_file() {
    let header = clustered_schema().header();
    let fnf = legacy_write(&partitions(3, 1, 8), &header, fnf_options()).unwrap();
    let lz4 = legacy_write(
        &partitions(3, 1, 8),
        &header,
        WriteOptions {
            compression: Some(Compression::Lz4),
            ..WriteOptions::default()
        },
    )
    .unwrap();
    let result = SSTableReader::open(SSTableComponents {
        data: fnf.data.clone(),
        partitions: fnf.partitions.clone(),
        rows: fnf.rows.clone(),
        filter: fnf.filter.clone(),
        compression_info: lz4.compression_info.clone(),
        statistics: fnf.statistics.clone(),
    });
    assert!(result.is_err());
}

// --- The framer and the directory on their own -----------------------------

fn test_header() -> Header {
    Header {
        version: ferrosa_sstable::fnf::VERSION,
        flags: 0,
        generation: 7,
        partition_count_hint: 0,
        file_id: [9; 16],
    }
}

/// Frames `parts` with the given sizes and returns the file and the stream.
fn frame(parts: &[Vec<u8>], config: FramerConfig, write_size: usize) -> (Vec<u8>, Vec<u8>) {
    let mut framer = Framer::new(&test_header(), config).unwrap();
    let mut file = Vec::new();
    let mut stream = Vec::new();
    for (i, part) in parts.iter().enumerate() {
        for piece in part.chunks(write_size.max(1)) {
            framer.write(piece).unwrap();
            file.extend_from_slice(framer.pending());
            framer.pending().clear();
        }
        framer.end_partition(i as i64).unwrap();
        stream.extend_from_slice(part);
    }
    assert_eq!(framer.logical_len(), stream.len() as u64);
    file.extend_from_slice(&framer.finish().unwrap());
    (file, stream)
}

fn read_stream(file: &Vec<u8>) -> Vec<u8> {
    let opened = Directory::open(file).unwrap();
    let (mut raw, mut slot, mut all) = (Vec::new(), Vec::new(), Vec::new());
    for i in 0..opened.directory.slots() {
        opened
            .directory
            .read_slot(file, i, &mut raw, &mut slot)
            .unwrap();
        let (start, end) = opened.directory.slot_range(i);
        assert_eq!(start, all.len() as u64);
        assert_eq!(end - start, slot.len() as u64);
        all.extend_from_slice(&slot);
    }
    assert_eq!(opened.directory.logical_len(), all.len() as u64);
    all
}

#[test]
fn a_partition_that_exactly_fills_frames_ends_in_a_full_last_frame() {
    let config = FramerConfig {
        frame_body: 16,
        stride: 16,
    };
    let (file, stream) = frame(&[vec![1; 32], vec![2; 16], vec![3; 1]], config, 5);
    assert_eq!(read_stream(&file), stream);
    let opened = Directory::open(&file).unwrap();
    assert_eq!(opened.footer.unwrap().partition_count, 3);
    assert_eq!(opened.footer.unwrap().min_token, 0);
    assert_eq!(opened.footer.unwrap().max_token, 2);
    // 32 bytes is two frames, 16 is one, 1 is one: four frames, four slots.
    assert_eq!(opened.directory.slots(), 4);
}

#[test]
fn the_framer_refuses_misuse() {
    let mut framer = Framer::new(&test_header(), FramerConfig::default()).unwrap();
    assert!(framer.end_partition(0).is_err(), "an empty partition");
    framer.write(b"abc").unwrap();
    assert!(
        Framer::new(&test_header(), FramerConfig::default())
            .map(|mut f| {
                f.write(b"abc").unwrap();
                f.finish()
            })
            .unwrap()
            .is_err(),
        "finishing inside a partition"
    );
    for bad in [
        FramerConfig {
            frame_body: 0,
            stride: 1,
        },
        FramerConfig {
            frame_body: 1,
            stride: 0,
        },
        FramerConfig {
            frame_body: u32::MAX,
            stride: 1,
        },
    ] {
        assert!(Framer::new(&test_header(), bad).is_err());
    }
}

#[test]
fn a_directory_that_does_not_describe_a_file_is_refused() {
    let config = FramerConfig {
        frame_body: 8,
        stride: 8,
    };
    let (file, _) = frame(&[vec![1; 40], vec![2; 40]], config, 40);
    let opened = Directory::open(&file).unwrap();
    let good = opened.directory.encode();
    assert_eq!(Directory::decode(&good).unwrap(), opened.directory);

    // Every single-byte change to the stored directory is caught by the
    // footer checksum; decode alone catches the structural ones.
    let mut wrong_count = good.clone();
    wrong_count[8] ^= 1;
    assert!(Directory::decode(&wrong_count).is_err());
    let mut wrong_magic = good.clone();
    wrong_magic[0] ^= 1;
    assert!(Directory::decode(&wrong_magic).is_err());
    // Swap the second and third entries: the first stays valid, the order does not.
    let mut unordered = good.clone();
    let e = DIRECTORY_ENTRY_LEN;
    let (a, b) = (DIRECTORY_HEAD_LEN + e, DIRECTORY_HEAD_LEN + 2 * e);
    let first: Vec<u8> = unordered[a..a + e].to_vec();
    let second: Vec<u8> = unordered[b..b + e].to_vec();
    unordered[a..a + e].copy_from_slice(&second);
    unordered[b..b + e].copy_from_slice(&first);
    assert!(Directory::decode(&unordered).is_err());
    assert!(Directory::decode(&good[..good.len() - 1]).is_err());
    assert!(Directory::decode(&good[..10]).is_err());
}

#[test]
fn a_slot_pointing_at_the_wrong_frame_is_refused() {
    let config = FramerConfig {
        frame_body: 8,
        stride: 8,
    };
    let (file, _) = frame(&[vec![1; 8], vec![2; 8], vec![3; 8]], config, 8);
    let opened = Directory::open(&file).unwrap();
    assert_eq!(opened.directory.slots(), 3);
    // Move the start of slot 2 by one stream byte: slot 1 then claims nine
    // bytes and holds eight, slot 2 claims seven and holds eight.
    let mut bytes = opened.directory.encode();
    let at = DIRECTORY_HEAD_LEN + 2 * DIRECTORY_ENTRY_LEN;
    let logical_of_slot_2 = bytes[at..at + 8].to_vec();
    let mut bumped = u64::from_le_bytes(logical_of_slot_2.try_into().unwrap());
    bumped += 1;
    bytes[at..at + 8].copy_from_slice(&bumped.to_le_bytes());
    let forged = Directory::decode(&bytes).unwrap();
    let (mut raw, mut out) = (Vec::new(), Vec::new());
    assert!(forged.read_slot(&file, 0, &mut raw, &mut out).is_ok());
    assert!(forged.read_slot(&file, 1, &mut raw, &mut out).is_err());
    assert!(forged.read_slot(&file, 2, &mut raw, &mut out).is_err());
    assert!(forged.read_slot(&file, 9, &mut raw, &mut out).is_err());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    /// Whatever the partition sizes, frame size, stride and write sizes, the
    /// slots read back as the partition stream, and a rebuilt directory
    /// agrees with the stored one on that stream.
    #[test]
    fn framed_partitions_read_back_as_the_stream(
        parts in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..300), 0..40),
        frame_body in 1u32..128,
        stride in 1u32..256,
        write_size in 1usize..64,
    ) {
        let (file, stream) = frame(&parts, FramerConfig { frame_body, stride }, write_size);
        prop_assert_eq!(read_stream(&file), stream.clone());

        let frames_end = Directory::open(&file).unwrap().directory.frames_end();
        let (rebuilt, kept) = Directory::rebuild(&file, frames_end).unwrap();
        prop_assert_eq!(kept, parts.len() as u64);
        prop_assert_eq!(rebuilt.logical_len(), stream.len() as u64);
        let (mut raw, mut slot, mut all) = (Vec::new(), Vec::new(), Vec::new());
        for i in 0..rebuilt.slots() {
            rebuilt.read_slot(&file, i, &mut raw, &mut slot).unwrap();
            all.extend_from_slice(&slot);
        }
        prop_assert_eq!(all, stream);
    }

    /// Any single flipped bit in the frames is refused when its slot is read.
    #[test]
    fn a_flipped_bit_in_the_frames_is_never_served(
        parts in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..200), 1..12),
        at in any::<prop::sample::Index>(),
        bit in 0u8..8,
    ) {
        let config = FramerConfig { frame_body: 64, stride: 64 };
        let (mut file, stream) = frame(&parts, config, 50);
        let opened = Directory::open(&file).unwrap();
        let span = opened.directory.frames_end() as usize - HEADER_LEN;
        let pos = HEADER_LEN + at.index(span);
        file[pos] ^= 1 << bit;
        let (mut raw, mut slot, mut all) = (Vec::new(), Vec::new(), Vec::new());
        let mut refused = false;
        for i in 0..opened.directory.slots() {
            match opened.directory.read_slot(&file, i, &mut raw, &mut slot) {
                Ok(()) => all.extend_from_slice(&slot),
                Err(_) => { refused = true; all.extend(std::iter::repeat_n(0u8, slot_len(&opened.directory, i))); }
            }
        }
        prop_assert!(refused, "the damaged slot must be refused");
        // Every slot that did read holds exactly the stream's bytes.
        let mut off = 0usize;
        for i in 0..opened.directory.slots() {
            let n = slot_len(&opened.directory, i);
            if opened.directory.read_slot(&file, i, &mut raw, &mut slot).is_ok() {
                prop_assert_eq!(&slot[..], &stream[off..off + n]);
            }
            off += n;
        }
    }

    /// For any generated table, `fnf` holds the same index components as
    /// uncompressed BTI and returns the same partitions, in memory and
    /// file-backed.
    #[test]
    fn fnf_reads_back_what_bti_reads_back(case in arb_case(SizeProfile::property())) {
        let header: SerializationHeader = case.schema.header();
        let bti = legacy_write(&case.partitions, &header, bti_options()).unwrap();
        let fnf = legacy_write(&case.partitions, &header, fnf_options()).unwrap();
        prop_assert_eq!(&bti.partitions, &fnf.partitions);
        prop_assert_eq!(&bti.rows, &fnf.rows);
        prop_assert_eq!(&bti.filter, &fnf.filter);
        prop_assert_eq!(&bti.statistics, &fnf.statistics);
        let expected = read_all(&open(&bti));
        prop_assert_eq!(&read_all(&open(&fnf)), &expected);
        prop_assert_eq!(&scan_all(&open(&fnf)), &expected);

        let dir = tempfile::tempdir().unwrap();
        let staging = dir.path().join("staging");
        let file_backed = legacy_write_file_backed(
            &case.partitions, &header, fnf_options(), &staging, staging.join("Data.raw"),
        ).unwrap();
        // The file id is random, so compare what the files hold, not their bytes.
        prop_assert_eq!(&file_backed.partitions, &fnf.partitions);
        prop_assert_eq!(&read_all(&open(&file_backed)), &expected);
    }
}

fn slot_len(directory: &Directory, slot: usize) -> usize {
    let (start, end) = directory.slot_range(slot);
    (end - start) as usize
}

// ---------------------------------------------------------------------------
// Chain validation across a slot (review finding P1, 2026-12-13): every frame
// below passes its own CRC32C, so only a check of the chain's transitions can
// refuse it. Each forged frame keeps its length, so no byte count catches it.
// ---------------------------------------------------------------------------

use ferrosa_sstable::fnf::frame::{decode_frame, encode_frame, FrameHead, FrameKind};

/// File offsets of every frame between the header and the directory.
fn frame_offsets(file: &[u8]) -> Vec<u64> {
    let frames_end = Directory::open(&file.to_vec())
        .unwrap()
        .directory
        .frames_end();
    let mut offs = Vec::new();
    let mut off = HEADER_LEN as u64;
    while off < frames_end {
        let frame = decode_frame(&file[off as usize..], off, u32::MAX).unwrap();
        offs.push(off);
        off += frame.total_len as u64;
    }
    offs
}

/// Re-encodes the frame at `off` with `edit` applied to its head. The body is
/// kept, so the frame keeps its length and its new CRC32C verifies.
fn forge(file: &mut [u8], off: u64, edit: impl FnOnce(&mut FrameHead)) {
    let frame = decode_frame(&file[off as usize..], off, u32::MAX).unwrap();
    let (mut head, body, len) = (frame.head, frame.body.to_vec(), frame.total_len);
    edit(&mut head);
    let mut out = Vec::new();
    encode_frame(&head, &body, u32::MAX, &mut out).unwrap();
    assert_eq!(out.len(), len, "a forged frame keeps its length");
    file[off as usize..off as usize + len].copy_from_slice(&out);
}

/// Whether each slot of `file` reads, through its stored directory.
fn read_every_slot(file: &Vec<u8>) -> Vec<bool> {
    let opened = Directory::open(file).unwrap();
    assert_eq!(
        opened.state,
        FileState::Complete,
        "the stored directory is used"
    );
    let (mut raw, mut out) = (Vec::new(), Vec::new());
    (0..opened.directory.slots())
        .map(|i| {
            opened
                .directory
                .read_slot(file, i, &mut raw, &mut out)
                .is_ok()
        })
        .collect()
}

fn one_slot() -> FramerConfig {
    FramerConfig {
        frame_body: 8,
        stride: 1 << 20,
    }
}

fn slot_per_frame() -> FramerConfig {
    FramerConfig {
        frame_body: 8,
        stride: 8,
    }
}

#[test]
fn unforged_files_read_in_every_slot() {
    // Positive control for every forgery below: the same shapes, untouched.
    for config in [one_slot(), slot_per_frame()] {
        let (file, _) = frame(&[vec![1; 24], vec![2; 16], vec![3; 8]], config, 8);
        assert!(read_every_slot(&file).iter().all(|ok| *ok));
    }
}

#[test]
fn a_sequence_gap_inside_a_slot_is_refused() {
    let (mut file, _) = frame(&[vec![1; 24]], one_slot(), 8);
    let offs = frame_offsets(&file);
    assert_eq!(offs.len(), 3);
    forge(&mut file, offs[1], |h| h.seq = 2);
    assert_eq!(read_every_slot(&file), vec![false]);
}

#[test]
fn a_back_pointer_to_another_partition_inside_a_slot_is_refused() {
    let (mut file, _) = frame(&[vec![1; 16], vec![2; 16]], one_slot(), 8);
    let offs = frame_offsets(&file);
    assert_eq!(offs.len(), 4);
    // The second partition's continuation claims the first partition's head.
    forge(&mut file, offs[3], |h| h.head_off = offs[0]);
    assert_eq!(read_every_slot(&file), vec![false]);
}

#[test]
fn a_head_frame_inside_an_open_chain_is_refused() {
    let (mut file, _) = frame(&[vec![1; 16], vec![2; 8]], one_slot(), 8);
    let offs = frame_offsets(&file);
    // The first partition's last frame loses its LAST flag, so the second
    // partition's head arrives while the first chain is still open.
    forge(&mut file, offs[1], |h| h.last = false);
    assert_eq!(read_every_slot(&file), vec![false]);
}

#[test]
fn a_sequence_gap_at_a_slot_boundary_is_refused() {
    let (mut file, _) = frame(&[vec![1; 24]], slot_per_frame(), 8);
    let offs = frame_offsets(&file);
    assert_eq!(Directory::open(&file).unwrap().directory.slots(), 3);
    // Slot 1 is one continuation frame; read alone, its seq is the only clue.
    forge(&mut file, offs[1], |h| h.seq = 2);
    assert!(!read_every_slot(&file)[1]);
}

#[test]
fn a_chain_left_open_at_a_slot_boundary_is_refused() {
    let (mut file, _) = frame(&[vec![1; 16], vec![2; 8]], slot_per_frame(), 8);
    let offs = frame_offsets(&file);
    // Slot 1 ends the first partition; drop its LAST flag. Read alone, slot 1
    // then ends inside a chain that slot 2 (a new head) never continues.
    forge(&mut file, offs[1], |h| h.last = false);
    assert!(!read_every_slot(&file)[1]);
}

#[test]
fn a_continuation_opening_a_slot_after_a_closed_chain_is_refused() {
    let (mut file, _) = frame(&[vec![1; 8], vec![2; 16]], slot_per_frame(), 8);
    let offs = frame_offsets(&file);
    // Slot 1 starts the second partition. Recast its head as a continuation
    // of the first partition, whose chain already ended in slot 0.
    forge(&mut file, offs[1], |h| {
        h.kind = FrameKind::Cont;
        h.seq = 1;
        h.head_off = offs[0];
    });
    assert!(!read_every_slot(&file)[1]);
}

#[test]
fn rebuilding_a_directory_stops_at_a_broken_chain() {
    let (mut file, _) = frame(&[vec![1; 8], vec![2; 24]], one_slot(), 8);
    let offs = frame_offsets(&file);
    let frames_end = Directory::open(&file).unwrap().directory.frames_end();
    forge(&mut file, offs[2], |h| h.seq = 5);
    let (_, partitions) = Directory::rebuild(&file, frames_end).unwrap();
    assert_eq!(partitions, 1, "only the partition before the break is kept");
}

mod rebuild_cost {
    mod slow {
        use super::super::*;

        /// Rebuild time per partition for `n` partitions of 64 bytes. A
        /// rebuild uses the default 32 KiB stride, so the directory gains a
        /// slot every 512 partitions and grows with `n`.
        fn rebuild_nanos_per_partition(n: usize) -> f64 {
            let parts: Vec<Vec<u8>> = (0..n).map(|i| vec![(i % 251) as u8; 64]).collect();
            let config = FramerConfig {
                frame_body: 64,
                stride: 64,
            };
            let (file, _) = frame(&parts, config, 64);
            let frames_end = Directory::open(&file).unwrap().directory.frames_end();
            let started = std::time::Instant::now();
            let (rebuilt, partitions) = Directory::rebuild(&file, frames_end).unwrap();
            let nanos = started.elapsed().as_nanos() as f64;
            assert_eq!(partitions, n as u64);
            assert_eq!(rebuilt.slots(), (n * 64).div_ceil(32 * 1024));
            nanos / n as f64
        }

        /// Rebuilding a directory costs the same per partition however many
        /// partitions the file holds.
        ///
        /// Calibration (debug build, 2026-12-13): with the directory cloned
        /// after every partition, ns per partition was 466 / 541 / 713 / 976
        /// at 250k / 500k / 1M / 2M partitions, so the 2M:250k ratio was
        /// 2.09. With one truncation at the end it was 0.97 / 0.99 / 1.07
        /// over three runs. The bound of 1.5 sits between the two.
        #[test]
        fn rebuild_cost_per_partition_does_not_grow_with_the_file() {
            let small = rebuild_nanos_per_partition(250_000);
            let large = rebuild_nanos_per_partition(2_000_000);
            let ratio = large / small;
            assert!(
                ratio < 1.5,
                "rebuild cost per partition grew {ratio:.2}x from 250k to 2M partitions \
                 ({small:.0} ns -> {large:.0} ns)"
            );
        }
    }
}

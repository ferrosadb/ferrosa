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

//! Commit log v2 (fnf framing) through the real writer, flusher, reader and
//! replay: step P3 of `ferrosa-suite/specs/commitlog-fnf/project-plan.md`.

use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};

use super::config::{CommitLogConfig, CommitLogFormat, TableId};
use super::descriptor::{SegmentDescriptor, FORMAT_VERSION_V2, HEADER_SIZE};
use super::reader::{quarantine_path, SegmentReader};
use super::segment::Segment;
use super::v2_codec::{scan, Piece};
use super::{CommitLog, Mutation, CELL_REBIND_LIST_PATH_FLAG};

/// Big enough for the 64 KiB default trailer reserve plus a few sections.
pub(super) const SEGMENT: usize = 256 * 1024;

pub(super) fn v2_config(dir: &Path, segment_size: usize) -> CommitLogConfig {
    let mut config = CommitLogConfig::test_config(dir);
    config.segment_size = segment_size;
    config.batch.format = CommitLogFormat::Fnf;
    config
}

pub(super) fn mutation(table: &str, n: u32) -> Mutation {
    let ts = 1_765_500_000_000_000 + i64::from(n);
    Mutation {
        layout: None,
        mutation_id: {
            let mut id = [0x5Au8; 16];
            id[..4].copy_from_slice(&n.to_le_bytes());
            id
        },
        keyspace: "ks".into(),
        table: table.into(),
        key: DecoratedKey::new(PartitionKey::new(format!("key{n}").into_bytes())),
        rows: smallvec::smallvec![Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(format!("value-{n}").into_bytes(), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        })],
        timestamp: ts,
    }
}

/// Everything replay must hand back, as text: `Mutation` has no `PartialEq`.
pub(super) fn fingerprint(m: &Mutation) -> String {
    format!(
        "{:?} {} {} {:?} {} {:?}",
        m.mutation_id, m.keyspace, m.table, m.key, m.timestamp, m.rows
    )
}

pub(super) fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("commitlog-") && n.ends_with(".log"))
        })
        .collect();
    files.sort();
    files
}

fn replay(config: CommitLogConfig) -> Vec<Mutation> {
    let (log, replayed) = CommitLog::open_and_replay(config).expect("replay");
    log.shutdown().expect("shutdown");
    replayed
}

#[test]
fn v2_appends_replay_exactly_across_sections_and_paths() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), SEGMENT);
    let log = CommitLog::new(config.clone()).unwrap();
    let mut written = Vec::new();
    for n in 0..20 {
        let m = mutation("t", n);
        log.append(&m).unwrap();
        written.push(fingerprint(&m));
        if n % 7 == 0 {
            log.force_sync().unwrap();
        }
    }
    let single = mutation("single", 99);
    let table = TableId::new(single.keyspace.as_str(), single.table.as_str());
    log.append_single_row(&table, &single.key, &single.rows[0], single.timestamp)
        .unwrap();
    log.shutdown().unwrap();

    let files = segment_files(dir.path());
    let header = std::fs::read(&files[0]).unwrap();
    let descriptor = SegmentDescriptor::read_from(&header[..HEADER_SIZE]).unwrap();
    assert_eq!(descriptor.version, FORMAT_VERSION_V2);

    let replayed = replay(config);
    assert_eq!(replayed.len(), 21);
    let got: Vec<String> = replayed[..20].iter().map(fingerprint).collect();
    assert_eq!(got, written);
    let last = &replayed[20];
    assert_eq!(
        (last.table.as_str(), last.timestamp),
        ("single", single.timestamp)
    );
    assert_eq!(format!("{:?}", last.rows), format!("{:?}", single.rows));
}

/// D7: a writer parked between its allocation and its encode holds the
/// flush until its slot is filled; the section is never framed without it.
#[test]
fn v2_concurrent_flush_never_quarantines_acked_writes() {
    let dir = tempfile::tempdir().unwrap();
    let segment = Arc::new(Segment::with_format(
        1,
        SEGMENT,
        dir.path(),
        Default::default(),
        CommitLogFormat::Fnf,
    ));
    let early = mutation("t", 1);
    let table = TableId::new("ks", "t");
    let (pos, _) = segment
        .append_v2(&table, &super::v2_entry::MutationParts::of(&early))
        .unwrap()
        .unwrap();
    segment.writer_done();
    assert!(pos.offset > 0);

    let (parked_tx, parked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    segment.set_after_v2_allocate_hook(move || {
        parked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    let writer = {
        let segment = Arc::clone(&segment);
        std::thread::spawn(move || {
            let late = mutation("t", 2);
            let table = TableId::new("ks", "t");
            segment
                .append_v2(&table, &super::v2_entry::MutationParts::of(&late))
                .unwrap()
                .unwrap();
            segment.writer_done();
        })
    };
    parked_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    let (flushed_tx, flushed_rx) = mpsc::channel();
    let flusher = {
        let segment = Arc::clone(&segment);
        std::thread::spawn(move || {
            segment.flush_to_disk().unwrap();
            flushed_tx.send(()).unwrap();
        })
    };
    assert!(
        flushed_rx.recv_timeout(Duration::from_millis(200)).is_err(),
        "the flush finished while a writer of its section had not encoded"
    );
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    flushed_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    flusher.join().unwrap();

    let mut reader = SegmentReader::open(segment.path()).unwrap();
    let entries = reader.read_all().unwrap();
    assert_eq!(entries.len(), 2);
    assert!(!reader.rejected_records());
    assert!(!quarantine_path(segment.path(), HEADER_SIZE as u64).exists());
}

#[test]
fn v2_replay_refuses_a_foreign_partitioner() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), SEGMENT);
    let log = CommitLog::new(config.clone()).unwrap();
    log.append(&mutation("t", 1)).unwrap();
    log.shutdown().unwrap();

    let path = &segment_files(dir.path())[0];
    let mut bytes = std::fs::read(path).unwrap();
    let mut descriptor = SegmentDescriptor::read_from(&bytes[..HEADER_SIZE]).unwrap();
    descriptor.config_flags = 2;
    descriptor.write_to(&mut bytes[..HEADER_SIZE]);
    std::fs::write(path, &bytes).unwrap();

    let err = CommitLog::open_and_replay(config)
        .err()
        .expect("a foreign partitioner must refuse replay")
        .to_string();
    assert!(err.contains("partitioner id 2"), "{err}");
    assert!(path.exists(), "the refused segment must not be deleted");
}

#[test]
fn v2_append_refuses_a_list_append_without_id() {
    let dir = tempfile::tempdir().unwrap();
    let log = CommitLog::new(v2_config(dir.path(), SEGMENT)).unwrap();
    let mut m = mutation("t", 1);
    m.mutation_id = [0; 16];
    let mut row = (*m.rows[0]).clone();
    row.cells[0].0 |= CELL_REBIND_LIST_PATH_FLAG;
    m.rows = smallvec::smallvec![Arc::new(row)];
    let err = log.append(&m).unwrap_err().to_string();
    assert!(err.contains("mutation_id"), "{err}");
    log.shutdown().unwrap();
}

#[test]
fn v2_trailer_lists_every_used_table() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), SEGMENT);
    let log = CommitLog::new(config).unwrap();
    for (n, table) in ["a", "b", "c", "a", "c"].into_iter().enumerate() {
        log.append(&mutation(table, n as u32)).unwrap();
        if n == 1 {
            log.force_sync().unwrap();
        }
    }
    log.shutdown().unwrap();

    let path = &segment_files(dir.path())[0];
    let bytes = std::fs::read(path).unwrap();
    let pieces = scan(&bytes[HEADER_SIZE..], 1, u32::MAX);
    let mut frames = 0;
    for piece in pieces {
        let Piece::Frame { section, .. } = piece else {
            panic!("a clean v2 segment held a non-frame piece: {piece:?}");
        };
        frames += 1;
        for (_, entry) in &section.entries {
            let listed = section
                .table(entry.table)
                .unwrap_or_else(|| panic!("table {} missing from its trailer", entry.table));
            assert_eq!(listed.keyspace, b"ks");
        }
    }
    assert!(frames >= 2, "expected at least two sections, got {frames}");
}

/// Three sections on disk (the test config's batch sync closes one per
/// append: key1, key2, key3); returns the segment path and the byte range of
/// the first section's frame.
fn two_section_segment(dir: &Path) -> (PathBuf, std::ops::Range<usize>) {
    let log = CommitLog::new(v2_config(dir, SEGMENT)).unwrap();
    log.append(&mutation("t", 1)).unwrap();
    log.append(&mutation("t", 2)).unwrap();
    log.force_sync().unwrap();
    log.append(&mutation("t", 3)).unwrap();
    log.shutdown().unwrap();
    let path = segment_files(dir)[0].clone();
    let bytes = std::fs::read(&path).unwrap();
    let first = scan(&bytes[HEADER_SIZE..], 1, u32::MAX)
        .into_iter()
        .next()
        .expect("a first piece");
    let range = first.range();
    (path, HEADER_SIZE + range.start..HEADER_SIZE + range.end)
}

#[test]
fn v2_quarantine_keeps_every_byte() {
    let dir = tempfile::tempdir().unwrap();
    let (path, first) = two_section_segment(dir.path());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[first.start + 40] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let mut reader = SegmentReader::open(&path).unwrap();
    let entries = reader.read_all().unwrap();
    assert!(reader.rejected_records());
    let keys: Vec<&[u8]> = entries.iter().map(|(_, m)| m.key.key.as_bytes()).collect();
    assert_eq!(
        keys,
        vec![b"key2".as_slice(), b"key3".as_slice()],
        "only the intact sections apply"
    );

    let quarantined = std::fs::read(quarantine_path(&path, first.start as u64)).unwrap();
    assert_eq!(
        quarantined,
        bytes[first.clone()],
        "quarantine must hold every byte"
    );
    let mut report = quarantine_path(&path, first.start as u64).into_os_string();
    report.push(".report");
    let report = std::fs::read_to_string(report).unwrap();
    assert!(report.contains("never applied"), "{report}");
}

/// The engine replays through `open_and_replay_streaming_with_rejections`:
/// a damaged section is quarantined, the rest replays, startup continues and
/// the segment is retained.
#[test]
fn the_engine_quarantines_a_failed_section_instead_of_stopping() {
    let dir = tempfile::tempdir().unwrap();
    let (path, first) = two_section_segment(dir.path());
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[first.start + 40] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();

    let mut delivered = Vec::new();
    let mut rejected = 0;
    let log = CommitLog::open_and_replay_streaming_with_rejections(
        v2_config(dir.path(), SEGMENT),
        |m, relog| {
            relog.retain(&m)?;
            delivered.push(m.key.key.as_bytes().to_vec());
            Ok(())
        },
        || Ok(()),
        || {
            rejected += 1;
            Ok(())
        },
        None,
    )
    .expect("replay must not stop on a quarantined section");
    log.shutdown().unwrap();
    assert_eq!(delivered, vec![b"key2".to_vec(), b"key3".to_vec()]);
    assert_eq!(rejected, 1);
    assert!(
        path.exists(),
        "a segment with a quarantined section is retained"
    );
    assert!(quarantine_path(&path, first.start as u64).exists());
}

#[test]
fn v2_rotation_seals_each_segment_and_replays_all_in_order() {
    let dir = tempfile::tempdir().unwrap();
    // Room for only a handful of entries past the trailer reserve.
    let config = v2_config(dir.path(), 64 * 1024 + 1024);
    let log = CommitLog::new(config.clone()).unwrap();
    let mut written = Vec::new();
    for n in 0..60 {
        let m = mutation("t", n);
        log.append(&m).unwrap();
        written.push(fingerprint(&m));
    }
    log.shutdown().unwrap();
    let files = segment_files(dir.path());
    assert!(
        files.len() > 2,
        "expected rotations, got {} segments",
        files.len()
    );
    for file in &files {
        let mut reader = SegmentReader::open(file).unwrap();
        reader.read_all().unwrap();
        assert!(
            !reader.rejected_records(),
            "{} rejected bytes",
            file.display()
        );
    }
    let got: Vec<String> = replay(config).iter().map(fingerprint).collect();
    assert_eq!(got, written);
}

#[test]
fn v2_sealed_segment_takes_no_append_after_its_final_trailer() {
    let dir = tempfile::tempdir().unwrap();
    let segment = Segment::with_format(
        1,
        SEGMENT,
        dir.path(),
        Default::default(),
        CommitLogFormat::Fnf,
    );
    let table = TableId::new("ks", "t");
    let m = mutation("t", 1);
    segment
        .append_v2(&table, &super::v2_entry::MutationParts::of(&m))
        .unwrap()
        .unwrap();
    segment.writer_done();
    segment.seal_writes();
    segment.flush_to_disk().unwrap();
    assert!(segment
        .append_v2(&table, &super::v2_entry::MutationParts::of(&m))
        .unwrap()
        .is_none());
    let mut reader = SegmentReader::open(segment.path()).unwrap();
    assert_eq!(reader.read_all().unwrap().len(), 1);
    assert!(!reader.rejected_records());
}

/// Many writers over several tables, a background sync closing sections
/// under them, and rotations: every append replays and nothing is rejected.
#[test]
fn v2_concurrent_writers_with_background_syncs_replay_every_append() {
    const THREADS: u32 = 8;
    const PER_THREAD: u32 = 150;
    let dir = tempfile::tempdir().unwrap();
    let mut config = v2_config(dir.path(), 128 * 1024);
    config.sync_strategy = super::config::SyncStrategyConfig::Periodic {
        sync_interval: Duration::from_millis(1),
    };
    let log = Arc::new(CommitLog::new(config.clone()).unwrap());
    let writers: Vec<_> = (0..THREADS)
        .map(|t| {
            let log = Arc::clone(&log);
            std::thread::spawn(move || {
                for i in 0..PER_THREAD {
                    let n = t * PER_THREAD + i;
                    let table = ["a", "b", "c"][(n % 3) as usize];
                    log.append(&mutation(table, n)).unwrap();
                }
            })
        })
        .collect();
    for w in writers {
        w.join().unwrap();
    }
    Arc::try_unwrap(log)
        .ok()
        .expect("writers joined")
        .shutdown()
        .unwrap();
    for file in segment_files(dir.path()) {
        let mut reader = SegmentReader::open(&file).unwrap();
        reader.read_all().unwrap();
        assert!(
            !reader.rejected_records(),
            "{} rejected bytes",
            file.display()
        );
    }
    let mut got: Vec<String> = replay(config).iter().map(fingerprint).collect();
    let mut want: Vec<String> = (0..THREADS * PER_THREAD)
        .map(|n| fingerprint(&mutation(["a", "b", "c"][(n % 3) as usize], n)))
        .collect();
    got.sort();
    want.sort();
    assert_eq!(got, want);
}

#[test]
fn the_default_format_still_writes_legacy_segments() {
    let dir = tempfile::tempdir().unwrap();
    let log = CommitLog::new(CommitLogConfig::test_config(dir.path())).unwrap();
    log.append(&mutation("t", 1)).unwrap();
    log.shutdown().unwrap();
    let bytes = std::fs::read(&segment_files(dir.path())[0]).unwrap();
    let descriptor = SegmentDescriptor::read_from(&bytes[..HEADER_SIZE]).unwrap();
    assert_eq!(descriptor.version, super::descriptor::FORMAT_VERSION);
}

fn is_not_durable(e: ferrosa_common::Error) -> bool {
    matches!(
        e.into_kind(),
        ferrosa_common::ErrorKind::CommitLogNotDurable { .. }
    )
}

/// Finding 1 (fail-stop): a writer parked between its allocation and its
/// encode past the slot deadline fails the flush of its section, nothing in
/// that section is acknowledged, and the commit log refuses every later
/// write instead of acknowledging through a log that cannot seal sections.
#[test]
fn v2_a_writer_parked_past_the_deadline_fails_the_flush_and_fences_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let config = v2_config(dir.path(), SEGMENT);
    let log = Arc::new(CommitLog::new(config.clone()).unwrap());
    let segment = log.active.load_full();
    segment.set_v2_slot_wait_for_test(Duration::from_millis(100));
    let failures_before = super::segment_v2::section_seal_failures_total();

    let (parked_tx, parked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    segment.set_after_v2_allocate_hook(move || {
        parked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    let parked = {
        let log = Arc::clone(&log);
        std::thread::spawn(move || log.append(&mutation("t", 1)).map(|_| ()))
    };
    parked_rx.recv_timeout(Duration::from_secs(10)).unwrap();

    let (done_tx, done_rx) = mpsc::channel();
    {
        let log = Arc::clone(&log);
        std::thread::spawn(move || {
            done_tx
                .send(log.append(&mutation("t", 2)).map(|_| ()))
                .unwrap()
        });
    }
    let second = done_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the flush must give up at its deadline, not wait forever");
    let err = second.expect_err("a write in an unsealable section was acknowledged");
    assert!(is_not_durable(err));
    assert!(super::segment_v2::section_seal_failures_total() > failures_before);

    let third = log
        .append(&mutation("t", 3))
        .expect_err("a fenced commit log acknowledged a write");
    assert!(is_not_durable(third));

    release_tx.send(()).unwrap();
    let first = parked.join().unwrap();
    assert!(
        first.is_err(),
        "the parked write must not be acknowledged either"
    );
    drop(log);
    drop(segment);
    let keys: Vec<Vec<u8>> = replay(config)
        .iter()
        .map(|m| m.key.key.as_bytes().to_vec())
        .collect();
    assert!(
        keys.is_empty(),
        "replay applied unacknowledged writes: {keys:?}"
    );
}

/// Finding 1: a writer that panics between its allocation and its publish
/// leaves a poisoned slot, not a silent hole. The flush fails at once (well
/// inside the deadline), the dead writer does not hold rotation, and no byte
/// of the section is ever read back as an entry.
#[test]
fn v2_a_writer_that_panics_after_allocating_fails_the_flush_without_a_hang() {
    let dir = tempfile::tempdir().unwrap();
    let segment = Arc::new(Segment::with_format(
        1,
        SEGMENT,
        dir.path(),
        Default::default(),
        CommitLogFormat::Fnf,
    ));
    segment.set_v2_slot_wait_for_test(Duration::from_secs(600));
    segment.set_after_v2_allocate_hook(|| panic!("writer dies between allocate and publish"));
    let died = {
        let segment = Arc::clone(&segment);
        std::thread::spawn(move || {
            let m = mutation("t", 1);
            let table = TableId::new("ks", "t");
            segment
                .append_v2(&table, &super::v2_entry::MutationParts::of(&m))
                .map(|_| ())
        })
        .join()
    };
    assert!(died.is_err(), "the hook should have panicked the writer");
    assert_eq!(
        segment.writers_in_flight_for_test(),
        0,
        "a dead writer must not hold rotation forever"
    );

    let (tx, rx) = mpsc::channel();
    {
        let segment = Arc::clone(&segment);
        std::thread::spawn(move || tx.send(segment.flush_to_disk()).unwrap());
    }
    let flushed = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("the flush must see the dead writer's slot at once, not wait");
    assert!(is_not_durable(flushed.unwrap_err()));
    assert!(
        segment.flush_to_disk().is_err(),
        "a later flush must not frame past the hole"
    );

    // The file is created by the first successful flush; there was none.
    match SegmentReader::open(segment.path()) {
        Ok(mut reader) => assert!(reader.read_all().unwrap().is_empty()),
        Err(e) => assert!(!segment.path().exists(), "{e}"),
    }
}

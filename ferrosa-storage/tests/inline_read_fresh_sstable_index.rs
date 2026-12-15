//! Inline point reads of an SSTable this node just wrote, whose index is a
//! demand-paged mapping (forced here with a buffer limit of 0; in production an
//! index over the 16 MiB buffer limit).
//!
//! t_bdad08a4: after #743 about 2% of local reads were still handed off as
//! `index_mapped` with no page-lock refusal behind them. These tests pin two
//! things:
//!
//! 1. Every inline read refused as `index_mapped` says why, in
//!    `ferrosa_sstable_index_mapped_refusals_total{cause}`.
//! 2. A generation published by flush (or compaction) has its index pages locked
//!    before any read can reach it, so its first inline reads are not handed off.
//!
//! Its own process: the buffer limit is a process-wide setting, and the cause
//! counters are process-wide, so the tests here run one at a time.

use std::sync::{Arc, Mutex};

use ferrosa_common::cell::CellValue;
use ferrosa_common::key::{DecoratedKey, PartitionKey};
use ferrosa_common::read_scope::ReadRefusal;
use ferrosa_common::schema::{ColumnDefinition, TableSchema, SSTABLE_FORMAT_EXTENSION};
use ferrosa_common::Token;
use ferrosa_sstable::fnf::SstableFormat;
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
use ferrosa_storage::engine::{InlineRead, PointRead};
use ferrosa_storage::{StorageEngine, StorageEngineConfig, TableId};

const INDEX_BUFFER_MAX_ENV: &str = "FERROSA_SSTABLE_INDEX_BUFFER_MAX_BYTES";

/// Enough partitions, with long enough keys, that the partition index spans
/// many OS pages (16 KiB on Apple silicon, 4 KiB on Linux), so the first and
/// last key's leaves are on different pages.
const PARTITIONS: u32 = 5_000;

const SHAPE: PointRead<'static> = PointRead::Prefix { row_limit: 0 };

/// The cause counters and the environment are process-wide.
static SERIAL: Mutex<()> = Mutex::new(());

fn setup() -> std::sync::MutexGuard<'static, ()> {
    let guard = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // Same value from every test, set before any SSTable is opened.
    std::env::set_var(INDEX_BUFFER_MAX_ENV, "0");
    guard
}

fn table() -> TableId {
    TableId::new("ks", "tbl")
}

fn key(n: u32) -> DecoratedKey {
    DecoratedKey {
        token: Token(i64::from(n) * 1_000_003),
        key: PartitionKey::new(format!("partition-{n:08}-{}", "k".repeat(48)).into_bytes()),
    }
}

fn engine(dir: &std::path::Path) -> StorageEngine {
    engine_writing(dir, SstableFormat::Bti)
}

/// An engine whose table names its data file format, so the test does not
/// depend on the node default or the cluster's fnf gate.
fn engine_writing(dir: &std::path::Path, format: SstableFormat) -> StorageEngine {
    let name = match format {
        SstableFormat::Bti => "bti",
        SstableFormat::Fnf => "fnf",
    };
    let engine = StorageEngine::new(StorageEngineConfig::test_config(dir), None).expect("engine");
    engine
        .register_table(TableSchema {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: [(SSTABLE_FORMAT_EXTENSION.to_string(), name.to_string())]
                .into_iter()
                .collect(),
        })
        .expect("register table");
    engine
}

fn write_and_flush(engine: &StorageEngine) {
    for n in 0..PARTITIONS {
        let ts = 1_000;
        let row = Arc::new(Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(format!("v{n}").into_bytes(), ts))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(ts),
        });
        engine.write(&table(), &key(n), row, ts).expect("write");
    }
    engine.flush(&table()).expect("flush");
}

/// `ferrosa_sstable_index_mapped_refusals_total{cause="<cause>"}` as exported.
fn refusals(cause: &str) -> u64 {
    let mut text = String::new();
    ferrosa_sstable::index_residency::render_prometheus(&mut text);
    let prefix = format!("ferrosa_sstable_index_mapped_refusals_total{{cause=\"{cause}\"}} ");
    let line = text
        .lines()
        .find(|line| line.starts_with(&prefix))
        .unwrap_or_else(|| panic!("no `{prefix}` line in the exported metrics:\n{text}"));
    line[prefix.len()..].parse().expect("a counter value")
}

const CAUSES: [&str; 6] = [
    "lock_disabled",
    "lock_refused",
    "unlocked",
    "refused_before",
    "cold_mapping",
    "first_touch",
];

/// The causes counted while `read` runs, as `(cause, count)` for each that moved.
fn counted_during(read: impl FnOnce()) -> Vec<(&'static str, u64)> {
    let before: Vec<u64> = CAUSES.into_iter().map(refusals).collect();
    read();
    CAUSES
        .into_iter()
        .zip(before)
        .map(|(cause, was)| (cause, refusals(cause) - was))
        .filter(|(_, moved)| *moved != 0)
        .collect()
}

fn refused_reason(engine: &StorageEngine, n: u32) -> Option<ReadRefusal> {
    match engine
        .try_read_inline(&table(), &key(n), SHAPE)
        .expect("inline read")
    {
        InlineRead::Done(_) => None,
        InlineRead::NeedsBlockingThread { reason } => Some(reason),
    }
}

/// With pre-publication warming off, a just-flushed generation's index is cold.
/// Its first inline read is refused because no read has locked a page of the
/// mapping yet (opening it locked the footer and root, which does not count);
/// refused again with no blocking read between, it is a repeat; after the
/// hand-off's blocking read, the index no longer refuses it. (`first_touch`,
/// `unlocked` and the lock causes are pinned in ferrosa-sstable's
/// `index_residency::lock_ahead_tests`: a flush here is split into one
/// SSTable per core, so which file a second key lands in is host-dependent.)
///
/// RED as written against the unmodified engine: the refusal happens
/// (`index_mapped`), but no metric names its cause, so `refusals` panics on
/// the missing line. It fails on the export's behaviour, not on a missing symbol.
#[test]
fn every_index_mapped_refusal_names_its_cause() {
    let _serial = setup();
    let dir = tempfile::tempdir().unwrap();
    let engine = engine(dir.path());
    engine.set_sstable_warm_enabled(&table(), false).unwrap();
    write_and_flush(&engine);
    // Not the last key: its leaf shares its file's last page with the root and
    // footer, which opening locked.
    let middle = PARTITIONS / 2;
    let refused_index = || {
        assert_eq!(
            refused_reason(&engine, middle),
            Some(ReadRefusal::IndexMapped)
        );
    };
    assert_eq!(
        counted_during(refused_index),
        [("cold_mapping", 1)],
        "no read has locked a page"
    );
    assert_eq!(
        counted_during(refused_index),
        [("refused_before", 1)],
        "the same page refused again with nothing locking it in between"
    );

    // The hand-off's blocking read locks what the inline read needed; with
    // warming off, the data chunk may still be cold, which is not this refusal.
    assert!(engine
        .read_point(&table(), &key(middle), SHAPE)
        .unwrap()
        .is_some());
    assert_eq!(
        counted_during(|| {
            assert_ne!(
                refused_reason(&engine, middle),
                Some(ReadRefusal::IndexMapped),
                "after the blocking read, the index pages are locked"
            );
        }),
        []
    );
}

/// A generation this node just wrote is read inline from its first read: the
/// flush locks its index pages, within the index budget, before it publishes
/// the generation. Counted over every partition of the SSTable, read once each
/// and before any blocking read.
///
/// RED as written against an engine that does not lock on publish: every read
/// is refused `index_mapped` (cause `cold_mapping`, then `first_touch` /
/// `refused_before`), since nothing has locked a page yet. It fails on the
/// count of refusals, not on a missing symbol.
#[test]
fn the_first_reads_of_a_just_flushed_sstable_run_inline() {
    first_reads_of_a_just_flushed_sstable_run_inline(SstableFormat::Bti);
}

/// The same for a table written as fnf. fnf changes only Data.db; the
/// partition and row indexes are the same mapped files, so publishing locks
/// them the same way.
///
/// RED with the flush's lock-ahead removed (store.rs at b958ce2e2^): every
/// read is handed off `index_mapped`, as for BTI.
#[test]
fn the_first_reads_of_a_just_flushed_fnf_sstable_run_inline() {
    first_reads_of_a_just_flushed_sstable_run_inline(SstableFormat::Fnf);
}

/// The format of every Data.db under `dir`, sniffed from its first bytes.
fn data_file_formats(dir: &std::path::Path) -> Vec<SstableFormat> {
    let mut formats = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in std::fs::read_dir(&next).expect("read dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                pending.push(path);
            } else if path.to_string_lossy().ends_with("Data.db") {
                let bytes = std::fs::read(&path).expect("read Data.db");
                formats.push(ferrosa_sstable::fnf::sniff_format(&bytes));
            }
        }
    }
    formats
}

fn first_reads_of_a_just_flushed_sstable_run_inline(format: SstableFormat) {
    let _serial = setup();
    let dir = tempfile::tempdir().unwrap();
    let engine = engine_writing(dir.path(), format);
    write_and_flush(&engine);
    let formats = data_file_formats(dir.path());
    assert!(
        !formats.is_empty() && formats.iter().all(|f| *f == format),
        "the flush must write {format:?} data files; found {formats:?}"
    );

    let mut handed_off = std::collections::BTreeMap::<&str, u32>::new();
    let mut inline = Vec::new();
    let by_cause = counted_during(|| {
        for n in 0..PARTITIONS {
            match engine
                .try_read_inline(&table(), &key(n), SHAPE)
                .expect("inline read")
            {
                InlineRead::Done(partition) => inline.push((n, partition)),
                InlineRead::NeedsBlockingThread { reason } => {
                    *handed_off.entry(reason.name()).or_default() += 1;
                }
            }
        }
    });
    assert!(
        handed_off.is_empty() && by_cause.is_empty(),
        "{PARTITIONS} first reads of a just-flushed SSTable: handed off {handed_off:?}, \
         index_mapped causes counted {by_cause:?}"
    );
    // The inline answers are the blocking path's answers.
    for (n, partition) in inline {
        let blocking = engine.read_point(&table(), &key(n), SHAPE).unwrap();
        assert_eq!(format!("{partition:?}"), format!("{blocking:?}"), "key {n}");
    }
}

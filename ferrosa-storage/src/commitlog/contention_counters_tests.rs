//! t_89479eb6: the counters that attribute a multi-writer append gap
//! (inline section closes, slot waits, allocation CAS retries, rotations)
//! count what they name and reach the Prometheus rendering.
//!
//! The counters are process-wide and tests run in parallel, so each test
//! asserts a lower bound on its own delta.

use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use super::config::{CommitLogFormat, TableId};
use super::segment::Segment;
use super::v2_entry::MutationParts;
use super::v2_integration_tests::{mutation, SEGMENT};
use super::{contention_counters, render_prometheus};

fn append(segment: &Segment, n: u32) {
    let m = mutation("t", n);
    let table = TableId::new(&m.keyspace, &m.table);
    segment
        .append_v2(&table, &MutationParts::of(&m))
        .unwrap()
        .expect("room in the segment");
    segment.writer_done();
}

/// A writer that finds its section full closes it inline; each such close
/// is counted.
#[test]
fn an_inline_section_close_is_counted() {
    let dir = tempfile::tempdir().unwrap();
    let segment = Segment::with_format(
        1,
        4 << 20,
        dir.path(),
        Default::default(),
        CommitLogFormat::Fnf,
    );
    // The floor: trailer reserve + prefix + 4 KiB of entries.
    segment.set_v2_max_section_for_test(64 * 1024 + 4096 + 64);
    let before = contention_counters();
    for n in 0..1000 {
        append(&segment, n);
    }
    let closes = contention_counters().v2_inline_section_closes - before.v2_inline_section_closes;
    assert!(
        closes >= 5,
        "1000 entries into ~4 KiB sections closed {closes} sections inline"
    );
}

/// A flusher that reaches a slot its writer has not yet published waits for
/// it; the wait is counted.
#[test]
fn a_flusher_waiting_on_an_unpublished_slot_is_counted() {
    let dir = tempfile::tempdir().unwrap();
    let segment = Arc::new(Segment::with_format(
        1,
        SEGMENT,
        dir.path(),
        Default::default(),
        CommitLogFormat::Fnf,
    ));
    append(&segment, 1);
    let (parked_tx, parked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    segment.set_after_v2_allocate_hook(move || {
        parked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    let writer = {
        let segment = Arc::clone(&segment);
        std::thread::spawn(move || append(&segment, 2))
    };
    parked_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    let before = contention_counters();
    let flusher = {
        let segment = Arc::clone(&segment);
        std::thread::spawn(move || segment.flush_to_disk().unwrap())
    };
    std::thread::sleep(Duration::from_millis(50));
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    flusher.join().unwrap();
    let waits = contention_counters().v2_slot_waits - before.v2_slot_waits;
    assert!(waits >= 1, "the flusher waited on a slot; counted {waits}");
}

#[test]
fn the_contention_counters_are_rendered() {
    let text = render_prometheus();
    for name in [
        "ferrosa_commitlog_append_cas_retries_total",
        "ferrosa_commitlog_v2_inline_section_closes_total",
        "ferrosa_commitlog_v2_slot_waits_total",
    ] {
        assert!(
            text.contains(&format!("# TYPE {name} counter")),
            "{name} is not rendered"
        );
    }
}

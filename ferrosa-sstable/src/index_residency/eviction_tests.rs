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

//! Locked pages must have a way back: when the shared budget is full, the coldest locked pages
//! are released so another mapping's pages can be locked, and never while an inline reader that
//! saw them locked is still in its read scope.
//!
//! RED for the first test, taken against the lock-only code: the second mapping's lock was
//! refused for `budget` on every read, so its inline read was refused with `IndexMapped`:
//! "with the budget full of cold pages, a new mapping's read must lock and run inline;
//! left: None, right: Some([178, ...])".

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use crossbeam_channel as mpsc;
use std::time::{Duration, Instant};

use ferrosa_common::read_scope::{resident_only, ReadBudget};

use super::page_size;
use super::{page_unlock_drain_timeouts_total, PageLocking};
use crate::index_memory::IndexBufferBudget;
use crate::io::{FileReadAt, ReadAt};

fn mapping_with(
    dir: &std::path::Path,
    name: &str,
    bytes: Vec<u8>,
    budget: &Arc<IndexBufferBudget>,
    drain_timeout: Duration,
) -> FileReadAt {
    let path = dir.join(name);
    std::fs::write(&path, bytes).expect("write index");
    let locking = PageLocking {
        enabled: true,
        budget: Arc::clone(budget),
        drain_timeout,
    };
    FileReadAt::open_index_with_locking(&path, u64::MAX, 0, locking).expect("open mapping")
}

fn mapping(
    dir: &std::path::Path,
    name: &str,
    pages: usize,
    fill: u8,
    budget: &Arc<IndexBufferBudget>,
) -> FileReadAt {
    let bytes = vec![fill; pages * page_size()];
    mapping_with(dir, name, bytes, budget, Duration::from_secs(30))
}

fn blocking_read(reader: &FileReadAt, offset: u64) -> Vec<u8> {
    let mut buf = vec![0u8; 16];
    reader
        .read_exact_at(&mut buf, offset)
        .expect("blocking read");
    buf
}

fn inline_read(reader: &FileReadAt, offset: u64) -> Option<Vec<u8>> {
    let (read, refused) = resident_only(ReadBudget::default(), || {
        let mut buf = vec![0u8; 16];
        reader.read_exact_at(&mut buf, offset).map(|()| buf)
    });
    match refused {
        None => Some(read.expect("an unrefused inline read succeeds")),
        Some(_) => None,
    }
}

/// The drain waits for every thread in a read scope, and two tests here park a reader inside one
/// on purpose. Run these tests one at a time so one test's parked reader does not stall another's
/// eviction (production scopes never park).
fn serial() -> std::sync::MutexGuard<'static, ()> {
    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn unlocked_pages(reader: &FileReadAt) -> u64 {
    reader
        .mapped_index()
        .expect("a mapped index")
        .resident
        .unlocked_pages()
}

#[test]
fn a_full_budget_releases_cold_pages_so_a_new_mapping_reads_inline() {
    let _serial = serial();
    let page = page_size() as u64;
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(2 * page));

    // The first mapping fills the budget with two locked pages, then goes cold.
    let cold = mapping(dir.path(), "4-Partitions.db", 4, 0xA1, &budget);
    blocking_read(&cold, 0);
    blocking_read(&cold, page);
    assert_eq!(budget.used(), 2 * page, "fixture: the budget is full");
    assert_eq!(inline_read(&cold, 0), Some(vec![0xA1; 16]));

    // A second mapping is read on the blocking path, then inline.
    let hot = mapping(dir.path(), "5-Partitions.db", 2, 0xB2, &budget);
    for _ in 0..3 {
        assert_eq!(blocking_read(&hot, 0), vec![0xB2; 16]);
    }
    assert_eq!(
        inline_read(&hot, 0),
        Some(vec![0xB2; 16]),
        "with the budget full of cold pages, a new mapping's read must lock and run inline"
    );
    assert!(budget.used() <= 2 * page, "the budget is never exceeded");
    // The page read inline since it was locked (page 0) was spared; page 1 went.
    assert_eq!(unlocked_pages(&cold), 1);
    assert_eq!(inline_read(&cold, 0), Some(vec![0xA1; 16]));
    assert_eq!(
        inline_read(&cold, page),
        None,
        "an unlocked page hops again"
    );
    assert_eq!(blocking_read(&cold, page), vec![0xA1; 16]);
}

/// Start a thread that reads `offset` of `reader` inline, checks the bytes, says so, and stays
/// inside its read scope until told to leave.
fn reader_parked_in_scope(
    reader: Arc<FileReadAt>,
    offset: u64,
    expect: Vec<u8>,
) -> (mpsc::Sender<()>, std::thread::JoinHandle<()>) {
    let (entered_tx, entered_rx) = mpsc::unbounded();
    let (leave_tx, leave_rx) = mpsc::unbounded::<()>();
    let thread = std::thread::spawn(move || {
        let (read, refused) = resident_only(ReadBudget::default(), || {
            let mut buf = vec![0u8; 16];
            let read = reader.read_exact_at(&mut buf, offset).map(|()| buf);
            entered_tx.send(()).expect("signal entry");
            leave_rx.recv().expect("wait for leave");
            read
        });
        assert_eq!(refused, None, "fixture: the parked reader ran inline");
        assert_eq!(read.expect("inline read"), expect);
    });
    entered_rx.recv().expect("reader entered");
    (leave_tx, thread)
}

/// The ordering pin. A reader reads the only locked page inline and stays in its scope; another
/// mapping then needs the budget. Eviction picks exactly that page (its access bit buys it one
/// pass, not two) and must not `munlock` it until the reader has left.
///
/// Mutation controls, each run by hand and red: `munlock` before the bit clear, and no drain
/// (the `quiesce` call removed). Both unlock while the reader is still in its scope.
#[test]
fn eviction_waits_for_an_inline_reader_that_saw_the_page_before_unlocking_it() {
    let _serial = serial();
    let page = page_size() as u64;
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(page));
    let cold = Arc::new(mapping(dir.path(), "6-Partitions.db", 2, 0xC3, &budget));
    blocking_read(&cold, 0);
    assert_eq!(budget.used(), page, "fixture: the budget is full");
    let hot = Arc::new(mapping(dir.path(), "7-Partitions.db", 1, 0xD4, &budget));

    let (leave, reader) = reader_parked_in_scope(Arc::clone(&cold), 0, vec![0xC3; 16]);
    let (done_tx, done_rx) = mpsc::unbounded();
    let evictor = {
        let hot = Arc::clone(&hot);
        std::thread::spawn(move || {
            let bytes = blocking_read(&hot, 0);
            done_tx.send(()).expect("report");
            bytes
        })
    };
    let watch = Instant::now();
    while watch.elapsed() < Duration::from_millis(400) {
        assert_eq!(
            unlocked_pages(&cold),
            0,
            "a page was unlocked while an inline reader that saw it locked was in its scope"
        );
        assert!(
            done_rx.recv_timeout(Duration::from_millis(2)).is_err(),
            "the lock that needed eviction finished while the reader was in its scope"
        );
    }
    leave.send(()).expect("release reader");
    reader.join().expect("reader");
    done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("eviction finishes once the reader left");
    assert_eq!(evictor.join().expect("evictor"), vec![0xD4; 16]);
    assert_eq!(unlocked_pages(&cold), 1);
    assert_eq!(inline_read(&cold, 0), None, "the evicted page hops again");
    assert_eq!(inline_read(&hot, 0), Some(vec![0xD4; 16]));
    assert_eq!(budget.used(), page);
}

/// A reader that never leaves its scope bounds the wait: the unlock is abandoned, counted, and
/// the page stays locked and inline-readable; the new lock is refused for budget.
#[test]
fn a_reader_stuck_in_its_scope_abandons_the_unlock_and_keeps_the_page_locked() {
    let _serial = serial();
    let page = page_size() as u64;
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(page));
    let cold = Arc::new(mapping(dir.path(), "8-Partitions.db", 1, 0xE5, &budget));
    blocking_read(&cold, 0);
    let hot = mapping_with(
        dir.path(),
        "9-Partitions.db",
        vec![0xF6; page_size()],
        &budget,
        Duration::from_millis(50),
    );
    let timeouts = page_unlock_drain_timeouts_total();

    let (leave, reader) = reader_parked_in_scope(Arc::clone(&cold), 0, vec![0xE5; 16]);
    assert_eq!(blocking_read(&hot, 0), vec![0xF6; 16]);
    assert!(page_unlock_drain_timeouts_total() > timeouts);
    assert_eq!(unlocked_pages(&cold), 0);
    assert_eq!(
        inline_read(&cold, 0),
        Some(vec![0xE5; 16]),
        "bits set again"
    );
    assert_eq!(inline_read(&hot, 0), None, "the new lock was refused");
    assert_eq!(budget.used(), page);
    leave.send(()).expect("release reader");
    reader.join().expect("reader");
}

/// Inline readers hammer a mapping twice the budget while their own blocking reads keep
/// evicting and relocking its pages. Every inline read returns the right bytes, and the
/// budget is never exceeded.
#[test]
fn inline_readers_racing_eviction_always_read_correct_bytes() {
    let _serial = serial();
    let page = page_size();
    let pages = 4usize;
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(2 * page as u64));
    let bytes: Vec<u8> = (0..pages * page).map(|i| (i % 251) as u8).collect();
    let expected = Arc::new(bytes.clone());
    let reader = Arc::new(mapping_with(
        dir.path(),
        "10-Partitions.db",
        bytes,
        &budget,
        Duration::from_secs(30),
    ));
    let stop = Arc::new(AtomicBool::new(false));
    let inline_hits = Arc::new(AtomicU64::new(0));
    let threads: Vec<_> = (0..4)
        .map(|t| {
            let (reader, expected, stop, hits, budget) = (
                Arc::clone(&reader),
                Arc::clone(&expected),
                Arc::clone(&stop),
                Arc::clone(&inline_hits),
                Arc::clone(&budget),
            );
            std::thread::spawn(move || {
                for i in 0..200_000usize {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let offset = ((i + t) % pages) * page + (i % (page - 16));
                    let want = &expected[offset..offset + 16];
                    match inline_read(&reader, offset as u64) {
                        Some(got) => {
                            assert_eq!(got, want, "inline bytes at {offset}");
                            hits.fetch_add(1, Ordering::Relaxed);
                        }
                        None => assert_eq!(blocking_read(&reader, offset as u64), want),
                    }
                    assert!(budget.used() <= 2 * page as u64, "budget exceeded");
                }
            })
        })
        .collect();
    mpsc::after(Duration::from_millis(500))
        .recv()
        .expect("hammer timer");
    stop.store(true, Ordering::Relaxed);
    for thread in threads {
        thread.join().expect("hammer thread");
    }
    assert!(
        inline_hits.load(Ordering::Relaxed) > 0,
        "some reads ran inline"
    );
    assert!(
        unlocked_pages(&reader) > 0,
        "eviction ran during the hammer"
    );
}

//! Naming the cause of an `index_mapped` refusal, and locking a just-written generation's
//! mapped index ahead of its reads (t_bdad08a4).
//!
//! Each test has its own budget, so its accounting is private; the cause is read from the
//! mapping (`refusal_cause`), not from the process-wide counters other tests also move.

use std::sync::Arc;
use std::time::Duration;

use ferrosa_common::read_scope::{resident_only, ReadBudget, ReadRefusal};

use super::{page_size, LockAhead, MappedRefusalCause, PageLocking};
use crate::index_memory::IndexBufferBudget;
use crate::io::{FileReadAt, ReadAt};

const PAGES: usize = 4;

fn open(
    dir: &std::path::Path,
    name: &str,
    budget: &Arc<IndexBufferBudget>,
    enabled: bool,
) -> FileReadAt {
    let path = dir.join(name);
    let bytes: Vec<u8> = (0..PAGES * page_size()).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, bytes).expect("write index");
    let locking = PageLocking {
        enabled,
        budget: Arc::clone(budget),
        drain_timeout: Duration::from_secs(30),
    };
    FileReadAt::open_index_with_locking(&path, u64::MAX, 0, locking).expect("open mapping")
}

fn page(n: usize) -> u64 {
    (n * page_size()) as u64
}

fn blocking_read(reader: &FileReadAt, offset: u64) {
    let mut buf = [0u8; 16];
    reader
        .read_exact_at(&mut buf, offset)
        .expect("blocking read");
}

/// The refusal an inline read of 16 bytes at `offset` meets, if any.
fn inline_refusal(reader: &FileReadAt, offset: u64) -> Option<ReadRefusal> {
    let (_, refused) = resident_only(ReadBudget::default(), || {
        let mut buf = [0u8; 16];
        reader.read_exact_at(&mut buf, offset)
    });
    refused
}

fn cause(reader: &FileReadAt, offset: u64) -> MappedRefusalCause {
    reader
        .mapped_index()
        .expect("a mapped index")
        .resident
        .refusal_cause(offset, 16)
}

fn lock_ahead(reader: &FileReadAt) -> LockAhead {
    reader.lock_ahead().expect("a mapped index locks ahead")
}

#[test]
fn a_refusal_is_named_by_the_history_of_the_pages_it_needed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(u64::MAX));
    let reader = open(dir.path(), "1-Partitions.db", &budget, true);

    // The opener read the last page (a footer); that is not a read using the generation.
    blocking_read(&reader, page(PAGES - 1));
    reader.opened();
    assert_eq!(
        inline_refusal(&reader, page(0)),
        Some(ReadRefusal::IndexMapped)
    );
    assert_eq!(cause(&reader, page(1)), MappedRefusalCause::ColdMapping);

    blocking_read(&reader, page(2));
    assert_eq!(cause(&reader, page(1)), MappedRefusalCause::FirstTouch);
    // Page 0 was refused before and nothing has locked it since.
    assert_eq!(cause(&reader, page(0)), MappedRefusalCause::RefusedBefore);

    // Locking it forgets the refusal.
    blocking_read(&reader, page(0));
    assert_eq!(inline_refusal(&reader, page(0)), None);
}

#[test]
fn a_refused_lock_and_a_disabled_lock_name_their_refusals() {
    let dir = tempfile::tempdir().expect("tempdir");
    let empty = Arc::new(IndexBufferBudget::new(0));
    let starved = open(dir.path(), "2-Partitions.db", &empty, true);
    blocking_read(&starved, page(0)); // Refused for budget: nothing cold to evict.
    assert_eq!(
        inline_refusal(&starved, page(0)),
        Some(ReadRefusal::IndexMapped)
    );
    assert_eq!(cause(&starved, page(0)), MappedRefusalCause::LockRefused);

    let budget = Arc::new(IndexBufferBudget::new(u64::MAX));
    let off = open(dir.path(), "3-Partitions.db", &budget, false);
    blocking_read(&off, page(0));
    assert_eq!(cause(&off, page(0)), MappedRefusalCause::LockDisabled);
}

#[test]
fn locking_ahead_lets_the_first_inline_reads_of_every_page_run() {
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(u64::MAX));
    let reader = open(dir.path(), "4-Partitions.db", &budget, true);
    reader.opened();

    let whole = page(PAGES);
    assert_eq!(lock_ahead(&reader), LockAhead::Locked { bytes: whole });
    assert_eq!(
        budget.used(),
        whole,
        "the locked bytes come from the index budget"
    );
    for n in 0..PAGES {
        assert_eq!(inline_refusal(&reader, page(n) + 8), None, "page {n}");
    }
    // Locked already: nothing more to reserve.
    assert_eq!(lock_ahead(&reader), LockAhead::Locked { bytes: 0 });
    assert_eq!(budget.used(), whole);
}

/// Negative control: a budget short of the whole mapping locks nothing, evicts nothing, and
/// the first inline reads keep the hop, exactly as without lock-ahead.
#[test]
fn a_short_budget_locks_nothing_ahead_evicts_nothing_and_keeps_the_hop() {
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(page(PAGES)));
    // Another mapping holds one page of the budget, cold (never read inline).
    let other = open(dir.path(), "5-Partitions.db", &budget, true);
    blocking_read(&other, page(0));
    assert_eq!(budget.used(), page(1), "fixture: one page held");

    let fresh = open(dir.path(), "6-Partitions.db", &budget, true);
    fresh.opened();
    assert_eq!(lock_ahead(&fresh), LockAhead::Budget { bytes: page(PAGES) });
    assert_eq!(budget.used(), page(1), "nothing reserved, nothing released");
    assert_eq!(
        inline_refusal(&other, page(0)),
        None,
        "the other mapping stays locked"
    );
    // Named before the read: the refusal itself marks the page `refused_before`.
    assert_eq!(cause(&fresh, page(0)), MappedRefusalCause::ColdMapping);
    assert_eq!(
        inline_refusal(&fresh, page(0)),
        Some(ReadRefusal::IndexMapped)
    );
}

#[test]
fn locking_ahead_is_off_with_page_locking() {
    let dir = tempfile::tempdir().expect("tempdir");
    let budget = Arc::new(IndexBufferBudget::new(u64::MAX));
    let reader = open(dir.path(), "7-Partitions.db", &budget, false);
    assert_eq!(lock_ahead(&reader), LockAhead::Disabled);
    assert_eq!(budget.used(), 0);
    assert_eq!(
        inline_refusal(&reader, page(0)),
        Some(ReadRefusal::IndexMapped)
    );
}

#[test]
fn readers_that_are_not_mappings_do_not_lock_ahead() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("8-Partitions.db");
    std::fs::write(&path, vec![7u8; 64]).expect("write index");
    let budget = Arc::new(IndexBufferBudget::new(u64::MAX));
    let locking = PageLocking {
        enabled: true,
        budget: Arc::clone(&budget),
        drain_timeout: Duration::from_secs(30),
    };
    // Under the buffer limit: a heap buffer, always resident.
    let buffered =
        FileReadAt::open_index_with_locking(&path, u64::MAX, u64::MAX, locking).expect("open");
    assert!(buffered.mapped_index().is_none(), "fixture: buffered");
    assert_eq!(buffered.lock_ahead(), None);
    assert_eq!(vec![0u8; 4].lock_ahead(), None);
}

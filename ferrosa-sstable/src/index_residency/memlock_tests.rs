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

//! The `memlock_limit` and `permission` page-lock refusals, driven for real: a
//! child process lowers its own `RLIMIT_MEMLOCK` with `setrlimit` and the
//! kernel refuses `mlock`. No errno is faked.
//!
//! Each test re-executes this test binary, filtered to itself, with
//! [`CHILD_ENV`] naming the mode. In the child the same test function runs the
//! scenario; in the parent it spawns the child and requires it to pass. The
//! limit, the process-wide refusal counters and the edge state are then all
//! fresh and private to the child.
//!
//! What each platform returns (probed on macOS 26 with a Python ctypes probe,
//! 16 KiB pages, uid 501; Linux from mlock(2)):
//!
//! | soft limit | Linux, unprivileged | macOS |
//! |---|---|---|
//! | 1 page, 2 pages requested | `ENOMEM` → `memlock_limit` | `EAGAIN` → `memlock_limit` |
//! | 0 | `EPERM` → `permission` (Linux 2.6.9+) | `EAGAIN` → `memlock_limit` |
//!
//! So `permission` is produced honestly only on Linux, where CI runs this
//! test; macOS has no `mlock` errno for "not permitted", and the zero-limit
//! test asserts what macOS really returns there. A process holding
//! `CAP_IPC_LOCK` (root) ignores the limit; the child then fails loudly on
//! the first assertion rather than passing.

use std::sync::{Arc, Mutex};

use ferrosa_common::read_scope::{resident_only, ReadBudget, ReadRefusal};

use super::{locked_bytes, page_lock_refused_total, page_size, PageLockRefusal, PageLocking};
use crate::index_memory::IndexBufferBudget;
use crate::io::{FileReadAt, ReadAt};

const CHILD_ENV: &str = "FERROSA_TEST_MEMLOCK_CHILD";
const CHILD_PASSED: &str = "memlock child passed";

/// Every event the child logs, as `(level, rendered fields)`.
type Events = Arc<Mutex<Vec<(tracing::Level, String)>>>;

struct Recorder(Events);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        write!(self.0, "{}={:?} ", field.name(), value).expect("write to a String");
    }
}

impl tracing::Subscriber for Recorder {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0
            .lock()
            .expect("event recorder poisoned")
            .push((*event.metadata().level(), fields.0));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

fn warnings_containing(events: &Events, needle: &str) -> usize {
    events
        .lock()
        .expect("event recorder poisoned")
        .iter()
        .filter(|(level, text)| *level == tracing::Level::WARN && text.contains(needle))
        .count()
}

fn memlock_limit() -> libc::rlimit {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: sound because `limit` is a valid, writable rlimit owned by this frame for the
    // duration of the call; the return code is checked before it is read.
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut limit) };
    assert_eq!(rc, 0, "getrlimit: {}", std::io::Error::last_os_error());
    limit
}

fn set_memlock_soft_limit(soft: libc::rlim_t) {
    let limit = libc::rlimit {
        rlim_cur: soft,
        rlim_max: memlock_limit().rlim_max,
    };
    // SAFETY: sound because `limit` is a valid rlimit borrowed for the call; the return
    // code is checked.
    let rc = unsafe { libc::setrlimit(libc::RLIMIT_MEMLOCK, &limit) };
    assert_eq!(rc, 0, "setrlimit: {}", std::io::Error::last_os_error());
}

/// In the parent: run this test again in a child with `CHILD_ENV=mode`, and
/// require it to pass and to say so.
fn run_in_child(test: &str, mode: &str) {
    let output = std::process::Command::new(std::env::current_exe().expect("test binary path"))
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, mode)
        .output()
        .expect("spawn the test binary as a child");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success() && stdout.contains(CHILD_PASSED),
        "memlock child ({mode}) failed: {}\n--- stdout\n{stdout}\n--- stderr\n{stderr}",
        output.status
    );
}

/// The child: with the soft limit at `limit_pages` pages, a blocking read of a
/// range spanning two pages is refused `expected`, five times, and then
/// recovers when the limit is restored.
fn refused_then_recovers(limit_pages: libc::rlim_t, expected: PageLockRefusal) {
    let events: Events = Arc::default();
    tracing::subscriber::set_global_default(Recorder(Arc::clone(&events)))
        .expect("the child installs the only subscriber");

    let page = page_size();
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("3-Partitions.db");
    let bytes: Vec<u8> = (0..4 * page).map(|i| (i % 249) as u8).collect();
    std::fs::write(&path, &bytes).expect("write index");
    let budget = Arc::new(IndexBufferBudget::new(u64::MAX));
    let locking = PageLocking {
        enabled: true,
        budget: Arc::clone(&budget),
        drain_timeout: std::time::Duration::from_secs(5),
    };
    let reader =
        FileReadAt::open_index_with_locking(&path, u64::MAX, 0, locking).expect("open mapping");
    let original = memlock_limit().rlim_cur;
    set_memlock_soft_limit(limit_pages * page as libc::rlim_t);

    // A range across the page boundary needs two pages locked.
    let offset = (page - 32) as u64;
    let expect_bytes = &bytes[page - 32..page + 32];
    let inline = |reader: &FileReadAt| {
        resident_only(ReadBudget::default(), || {
            let mut buf = vec![0u8; 64];
            reader.read_exact_at(&mut buf, offset).map(|()| buf)
        })
    };
    for _ in 0..5 {
        let mut buf = vec![0u8; 64];
        reader
            .read_exact_at(&mut buf, offset)
            .expect("blocking read");
        assert_eq!(buf, expect_bytes, "the blocking read itself is unaffected");
    }
    for reason in PageLockRefusal::ALL {
        let want = if reason == expected { 5 } else { 0 };
        assert_eq!(
            page_lock_refused_total(reason),
            want,
            "refusals counted as {} with the limit at {limit_pages} page(s)",
            reason.name()
        );
    }
    assert_eq!(budget.used(), 0, "a refused lock holds no budget");
    assert_eq!(locked_bytes(), 0);
    let (read, refused) = inline(&reader);
    assert!(read.is_err());
    assert_eq!(refused, Some(ReadRefusal::IndexMapped));
    assert_eq!(
        warnings_containing(&events, "LimitMEMLOCK"),
        1,
        "one WARN for the episode, naming LimitMEMLOCK, not one per read"
    );

    // Recovery: the same reader, the limit restored.
    set_memlock_soft_limit(original);
    let mut buf = vec![0u8; 64];
    reader
        .read_exact_at(&mut buf, offset)
        .expect("blocking read");
    assert_eq!(
        warnings_containing(&events, "being locked again"),
        1,
        "the recovered edge is logged once"
    );
    assert_eq!(budget.used(), 2 * page as u64);
    let (read, refused) = inline(&reader);
    assert_eq!(refused, None, "after recovery the range is read inline");
    assert_eq!(read.expect("inline read"), expect_bytes);
    println!("{CHILD_PASSED}");
}

/// RLIMIT_MEMLOCK below the range: `ENOMEM` on Linux, `EAGAIN` on macOS, both
/// `memlock_limit`.
#[test]
fn a_page_lock_over_rlimit_memlock_is_refused_counted_warned_once_and_recovers() {
    match std::env::var(CHILD_ENV) {
        Ok(_) => refused_then_recovers(1, PageLockRefusal::MemlockLimit),
        Err(_) => run_in_child(
            "index_residency::memlock_tests::\
             a_page_lock_over_rlimit_memlock_is_refused_counted_warned_once_and_recovers",
            "limit",
        ),
    }
}

/// RLIMIT_MEMLOCK of zero: Linux refuses an unprivileged caller with `EPERM`
/// (`permission`); macOS returns `EAGAIN` (`memlock_limit`), so there the
/// test pins the reason macOS really gives (see the module table).
#[test]
fn a_page_lock_with_rlimit_memlock_zero_is_refused_as_the_platform_reports() {
    #[cfg(target_os = "linux")]
    let expected = PageLockRefusal::Permission;
    #[cfg(not(target_os = "linux"))]
    let expected = PageLockRefusal::MemlockLimit;
    match std::env::var(CHILD_ENV) {
        Ok(_) => refused_then_recovers(0, expected),
        Err(_) => run_in_child(
            "index_residency::memlock_tests::\
             a_page_lock_with_rlimit_memlock_zero_is_refused_as_the_platform_reports",
            "zero",
        ),
    }
}

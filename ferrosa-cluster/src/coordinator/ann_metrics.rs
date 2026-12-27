//! Fixed-cardinality labels only. Never export keys, queries or user index names.
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub enum Path {
    Local,
    Quorum,
    NoIndex,
    Unsupported,
    NonOwner,
    LocalUnavailable,
    InsufficientReplies,
    Mismatch,
    Timeout,
    Bounds,
}

const PATHS: [(Path, &str); 10] = [
    (Path::Local, "local"),
    (Path::Quorum, "quorum"),
    (Path::NoIndex, "no_index"),
    (Path::Unsupported, "unsupported"),
    (Path::NonOwner, "non_owner"),
    (Path::LocalUnavailable, "local_unavailable"),
    (Path::InsufficientReplies, "insufficient_replies"),
    (Path::Mismatch, "mismatch"),
    (Path::Timeout, "timeout"),
    (Path::Bounds, "bounds"),
];
static COUNTS: [AtomicU64; PATHS.len()] = [const { AtomicU64::new(0) }; PATHS.len()];
static REPLICA_US: AtomicU64 = AtomicU64::new(0);
static REPLIES: AtomicU64 = AtomicU64::new(0);
static PAGE_ROWS: AtomicU64 = AtomicU64::new(0);
static PAGE_US: AtomicU64 = AtomicU64::new(0);

pub fn record(path: Path) {
    COUNTS[path as usize].fetch_add(1, Relaxed);
}

pub(crate) fn replica(elapsed: Duration) {
    REPLICA_US.fetch_add(elapsed.as_micros() as u64, Relaxed);
    REPLIES.fetch_add(1, Relaxed);
}

pub fn page(rows: usize, elapsed: Duration) {
    PAGE_ROWS.fetch_add(rows as u64, Relaxed);
    PAGE_US.fetch_add(elapsed.as_micros() as u64, Relaxed);
}

pub(super) fn render() -> String {
    use std::fmt::Write;
    let mut out = String::from("# TYPE ferrosa_ann_path_total counter\n");
    for (path, label) in PATHS {
        let _ = writeln!(
            out,
            "ferrosa_ann_path_total{{outcome=\"{label}\"}} {}",
            COUNTS[path as usize].load(Relaxed)
        );
    }
    for (key, value) in [
        ("replica_microseconds", &REPLICA_US),
        ("replica_replies", &REPLIES),
        ("paged_rows", &PAGE_ROWS),
        ("paged_ranking_microseconds", &PAGE_US),
    ] {
        let _ = writeln!(
            out,
            "# TYPE ferrosa_ann_{key}_total counter\nferrosa_ann_{key}_total {}",
            value.load(Relaxed)
        );
    }
    out
}

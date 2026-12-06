//! Module: Detect index memory limits and bound immutable buffered-index ownership.
//! Correctness: Resident bytes stay within the configured budget until their final owner drops.
//! Last revised: 2026-12-04
//! Last changed: Add cgroup-aware half-memory defaults and allocation-free byte reservations.

#[cfg(any(target_os = "linux", test))]
use std::io::Read;
#[cfg(any(target_os = "linux", test))]
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

const BUFFER_BUDGET_ENV: &str = "FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES";
#[cfg(any(target_os = "linux", test))]
const CONTROL_FILE_BUFFER_BYTES: u64 = 64 * 1024;

/// An OS control file, not a data stream. Bound even malformed control text.
#[cfg(any(target_os = "linux", test))]
fn control_text(path: &Path) -> Option<String> {
    let mut text = String::new();
    std::fs::File::open(path)
        .ok()?
        .take(CONTROL_FILE_BUFFER_BYTES)
        .read_to_string(&mut text)
        .ok()?;
    Some(text)
}

#[cfg(any(target_os = "linux", test))]
fn parsed_limit(text: &str) -> Option<u64> {
    text.trim().parse::<u64>().ok().filter(|n| *n < (1 << 62))
}

fn smallest_limit(physical: Option<u64>, limits: impl Iterator<Item = u64>) -> Option<u64> {
    physical.filter(|n| *n > 0).into_iter().chain(limits).min()
}

#[cfg(target_os = "linux")]
fn physical_memory_bytes() -> Option<u64> {
    control_text(Path::new("/proc/meminfo"))?
        .lines()
        .find_map(|line| {
            line.strip_prefix("MemTotal:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()?
                .checked_mul(1024)
        })
}

#[cfg(target_os = "macos")]
fn physical_memory_bytes() -> Option<u64> {
    // One startup control query, memoized below; never spawned from a lookup.
    let output = std::process::Command::new("/usr/sbin/sysctl")
        .args(["-n", "hw.memsize"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    std::str::from_utf8(&output.stdout)
        .ok()?
        .trim()
        .parse()
        .ok()
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn physical_memory_bytes() -> Option<u64> {
    None
}

#[cfg(any(target_os = "linux", test))]
fn collect_ancestor_limits(root: &Path, relative: &str, name: &str, limits: &mut Vec<u64>) {
    let mut path = root.join(relative.trim_start_matches('/'));
    while path.starts_with(root) {
        if let Some(limit) = control_text(&path.join(name)).and_then(|s| parsed_limit(&s)) {
            limits.push(limit);
        }
        if path == root || !path.pop() {
            break;
        }
    }
}

fn detect_memory_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    let mut limits = Vec::new();
    #[cfg(not(target_os = "linux"))]
    let limits = Vec::new();
    #[cfg(target_os = "linux")]
    {
        collect_ancestor_limits(Path::new("/sys/fs/cgroup"), "", "memory.max", &mut limits);
        collect_ancestor_limits(
            Path::new("/sys/fs/cgroup/memory"),
            "",
            "memory.limit_in_bytes",
            &mut limits,
        );
        if let Some(membership) = control_text(Path::new("/proc/self/cgroup")) {
            for line in membership.lines() {
                let mut fields = line.splitn(3, ':');
                let (Some(_), Some(controllers), Some(path)) =
                    (fields.next(), fields.next(), fields.next())
                else {
                    continue;
                };
                if controllers.is_empty() {
                    collect_ancestor_limits(
                        Path::new("/sys/fs/cgroup"),
                        path,
                        "memory.max",
                        &mut limits,
                    );
                } else if controllers.split(',').any(|name| name == "memory") {
                    collect_ancestor_limits(
                        Path::new("/sys/fs/cgroup/memory"),
                        path,
                        "memory.limit_in_bytes",
                        &mut limits,
                    );
                }
            }
        }
    }
    smallest_limit(physical_memory_bytes(), limits.into_iter())
}

pub(super) fn effective_memory_bytes() -> u64 {
    static MEMORY: OnceLock<u64> = OnceLock::new();
    *MEMORY.get_or_init(|| {
        detect_memory_bytes().unwrap_or_else(|| {
            tracing::warn!("index memory limit unavailable; using positional I/O unless an explicit index limit is configured");
            0
        })
    })
}

pub(super) struct IndexBufferBudget {
    capacity: u64,
    used: AtomicU64,
}

impl IndexBufferBudget {
    pub(super) fn new(capacity: u64) -> Self {
        Self {
            capacity,
            used: AtomicU64::new(0),
        }
    }

    pub(super) fn reserve(self: &Arc<Self>, bytes: u64) -> Option<IndexBufferReservation> {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= self.capacity)
            })
            .ok()?;
        Some(IndexBufferReservation {
            budget: Arc::clone(self),
            bytes,
        })
    }
}

pub(super) struct IndexBufferReservation {
    budget: Arc<IndexBufferBudget>,
    bytes: u64,
}

impl Drop for IndexBufferReservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::Release);
    }
}

/// `bytes` drops before the reservation releases its accounting. Moving this
/// buffer into an Arc never duplicates the file bytes.
pub(super) struct BufferedIndex {
    pub(super) bytes: Vec<u8>,
    pub(super) _reservation: IndexBufferReservation,
}

pub(super) fn buffer_budget() -> &'static Arc<IndexBufferBudget> {
    static BUDGET: OnceLock<Arc<IndexBufferBudget>> = OnceLock::new();
    BUDGET.get_or_init(|| {
        let bytes = std::env::var(BUFFER_BUDGET_ENV)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or_else(|| effective_memory_bytes() / 2);
        Arc::new(IndexBufferBudget::new(bytes))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_budget_uses_the_smallest_physical_or_cgroup_limit() {
        assert_eq!(
            smallest_limit(Some(1024), [512, 256].into_iter()),
            Some(256)
        );
        assert_eq!(smallest_limit(Some(128), [512].into_iter()), Some(128));
        assert_eq!(smallest_limit(Some(1024), [0].into_iter()), Some(0));
        assert_eq!(smallest_limit(None, [].into_iter()), None);
        assert_eq!(parsed_limit("max"), None);
        assert_eq!(parsed_limit(&u64::MAX.to_string()), None);
    }

    #[test]
    fn resident_budget_is_released_only_after_the_last_shared_buffer_owner() {
        let budget = Arc::new(IndexBufferBudget::new(16));
        let buffer = Arc::new(BufferedIndex {
            bytes: vec![7; 16],
            _reservation: budget.reserve(16).unwrap(),
        });
        let retained = Arc::clone(&buffer);
        assert!(budget.reserve(1).is_none());
        drop(buffer);
        assert!(budget.reserve(1).is_none());
        assert_eq!(retained.bytes.len(), 16);
        drop(retained);
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
        assert!(budget.reserve(16).is_some());
    }

    #[test]
    fn concurrent_reservations_cannot_overcommit_the_resident_budget() {
        let budget = Arc::new(IndexBufferBudget::new(128));
        let barrier = Arc::new(std::sync::Barrier::new(5));
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let budget = Arc::clone(&budget);
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    let reservation = budget.reserve(64);
                    barrier.wait();
                    barrier.wait();
                    drop(reservation);
                });
            }
            barrier.wait();
            assert_eq!(budget.used.load(Ordering::Acquire), 128);
            barrier.wait();
        });
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn nested_cgroup_limit_and_parent_limit_are_both_consulted() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("service/child")).unwrap();
        std::fs::write(root.path().join("memory.max"), "1024").unwrap();
        std::fs::write(root.path().join("service/memory.max"), "256").unwrap();
        std::fs::write(root.path().join("service/child/memory.max"), "512").unwrap();
        let mut limits = Vec::new();
        collect_ancestor_limits(root.path(), "service/child", "memory.max", &mut limits);
        assert_eq!(smallest_limit(Some(2048), limits.into_iter()), Some(256));
    }
}

//! Module: Detect index memory limits and bound immutable buffered-index ownership.
//! Correctness: Resident bytes stay within the configured budget until their final owner drops.
//! Last revised: 2026-12-08
//! Last changed: Parse control text byte by byte and keep closures to one call, so the module
//! extracts to Lean (specs/lean/gaps) without the `str` and iterator library surface.

#[cfg(any(target_os = "linux", test))]
use std::io::Read;
#[cfg(any(target_os = "linux", test))]
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

const BUFFER_BUDGET_ENV: &str = "FERROSA_SSTABLE_INDEX_BUFFER_BUDGET_BYTES";
#[cfg(any(target_os = "linux", test))]
const CONTROL_FILE_BUFFER_BYTES: u64 = 64 * 1024;

/// `bytes` as an unsigned decimal, exactly as `str::parse::<u64>` reads it: one optional
/// leading `+`, then at least one ASCII digit, and nothing else; overflow is `None`.
///
/// Written over bytes rather than calling `parse`, so the Lean extraction sees slice
/// indexing and checked arithmetic instead of the `FromStr` machinery it has no model for.
fn parse_decimal_u64(bytes: &[u8]) -> Option<u64> {
    let mut i = 0;
    if bytes.len() > 1 && bytes[0] == b'+' {
        i = 1;
    }
    if i >= bytes.len() {
        return None;
    }
    let mut value: u64 = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if !byte.is_ascii_digit() {
            return None;
        }
        let digit = (byte - b'0') as u64;
        // value * 10 + digit <= u64::MAX, tested without overflowing.
        if value > (u64::MAX - digit) / 10 {
            return None;
        }
        value = value * 10 + digit;
        i += 1;
    }
    Some(value)
}

/// `text.trim().parse::<u64>().ok()`, for operator-supplied values.
pub(super) fn parse_u64_trimmed(text: &str) -> Option<u64> {
    parse_decimal_u64(text.trim().as_bytes())
}

/// An OS control file, not a data stream. Bound even malformed control text.
#[cfg(any(target_os = "linux", test))]
fn control_text(path: &Path) -> Option<String> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(_) => return None,
    };
    let mut text = String::new();
    match file
        .take(CONTROL_FILE_BUFFER_BYTES)
        .read_to_string(&mut text)
    {
        Ok(_) => Some(text),
        Err(_) => None,
    }
}

#[cfg(any(target_os = "linux", test))]
fn parsed_limit(text: &str) -> Option<u64> {
    match parse_u64_trimmed(text) {
        Some(limit) if limit < (1 << 62) => Some(limit),
        _ => None,
    }
}

/// The smallest of a positive physical size and every cgroup limit.
fn smallest_limit(physical: Option<u64>, limits: &[u64]) -> Option<u64> {
    let mut smallest = match physical {
        Some(bytes) if bytes > 0 => Some(bytes),
        _ => None,
    };
    let mut i = 0;
    while i < limits.len() {
        let limit = limits[i];
        smallest = match smallest {
            Some(current) if current <= limit => Some(current),
            _ => Some(limit),
        };
        i += 1;
    }
    smallest
}

#[cfg(any(target_os = "linux", test))]
fn is_ascii_space(byte: u8) -> bool {
    byte == b' ' || byte == b'\t' || byte == b'\n' || byte == b'\r' || byte == 0x0b || byte == 0x0c
}

/// The end of the line starting at `start`: the index of its `\n`, or `bytes.len()`.
#[cfg(any(target_os = "linux", test))]
fn line_end(bytes: &[u8], start: usize) -> usize {
    let mut end = start;
    while end < bytes.len() && bytes[end] != b'\n' {
        end += 1;
    }
    end
}

/// `MemTotal` from `/proc/meminfo` text, in bytes: the first `MemTotal:` line whose first
/// field parses. The kernel writes this file in ASCII, so fields split on ASCII whitespace.
#[cfg(any(target_os = "linux", test))]
fn mem_total_bytes(text: &str) -> Option<u64> {
    const PREFIX: &[u8] = b"MemTotal:";
    let bytes = text.as_bytes();
    let mut start = 0;
    while start < bytes.len() {
        let end = line_end(bytes, start);
        if end - start >= PREFIX.len() && &bytes[start..start + PREFIX.len()] == PREFIX {
            let mut first = start + PREFIX.len();
            while first < end && is_ascii_space(bytes[first]) {
                first += 1;
            }
            let mut last = first;
            while last < end && !is_ascii_space(bytes[last]) {
                last += 1;
            }
            if last > first {
                if let Some(kib) = parse_decimal_u64(&bytes[first..last]) {
                    if let Some(total) = kib.checked_mul(1024) {
                        return Some(total);
                    }
                }
            }
        }
        start = end + 1;
    }
    None
}

#[cfg(target_os = "linux")]
fn physical_memory_bytes() -> Option<u64> {
    match control_text(Path::new("/proc/meminfo")) {
        Some(text) => mem_total_bytes(&text),
        None => None,
    }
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

/// Which hierarchy a `/proc/self/cgroup` line names a memory controller in.
#[cfg(any(target_os = "linux", test))]
#[derive(Debug, PartialEq, Eq)]
enum MemoryHierarchy {
    /// cgroup v2: the line's controller list is empty.
    Unified,
    /// cgroup v1: the controller list includes `memory`.
    V1,
}

/// Whether a comma-separated controller list names `memory`.
#[cfg(any(target_os = "linux", test))]
fn names_memory_controller(controllers: &[u8]) -> bool {
    let mut start = 0;
    while start <= controllers.len() {
        let mut end = start;
        while end < controllers.len() && controllers[end] != b',' {
            end += 1;
        }
        if &controllers[start..end] == b"memory" {
            return true;
        }
        start = end + 1;
    }
    false
}

/// The memory-controller cgroup paths in `/proc/self/cgroup` text. Each line is
/// `id:controllers:path`; the path keeps any further `:`, and a line without two `:` is
/// skipped. A trailing `\r` is not part of the path, as with `str::lines`.
#[cfg(any(target_os = "linux", test))]
fn memory_cgroup_paths(membership: &str) -> Vec<(MemoryHierarchy, &str)> {
    let bytes = membership.as_bytes();
    let mut found = Vec::new();
    let mut start = 0;
    while start < bytes.len() {
        let end = line_end(bytes, start);
        let mut content_end = end;
        if content_end > start && bytes[content_end - 1] == b'\r' {
            content_end -= 1;
        }
        let mut first = start;
        while first < content_end && bytes[first] != b':' {
            first += 1;
        }
        let mut second = first + 1;
        while second < content_end && bytes[second] != b':' {
            second += 1;
        }
        if second < content_end {
            let path = &membership[second + 1..content_end];
            let controllers = &bytes[first + 1..second];
            if controllers.is_empty() {
                found.push((MemoryHierarchy::Unified, path));
            } else if names_memory_controller(controllers) {
                found.push((MemoryHierarchy::V1, path));
            }
        }
        start = end + 1;
    }
    found
}

/// `relative` without its leading `/`s.
#[cfg(any(target_os = "linux", test))]
fn without_leading_slashes(relative: &str) -> &str {
    let bytes = relative.as_bytes();
    let mut start = 0;
    while start < bytes.len() && bytes[start] == b'/' {
        start += 1;
    }
    &relative[start..]
}

#[cfg(any(target_os = "linux", test))]
fn collect_ancestor_limits(root: &Path, relative: &str, name: &str, limits: &mut Vec<u64>) {
    let mut path = root.join(without_leading_slashes(relative));
    while path.starts_with(root) {
        if let Some(text) = control_text(&path.join(name)) {
            if let Some(limit) = parsed_limit(&text) {
                limits.push(limit);
            }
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
    let limits: Vec<u64> = Vec::new();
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
            for (hierarchy, path) in memory_cgroup_paths(&membership) {
                match hierarchy {
                    MemoryHierarchy::Unified => collect_ancestor_limits(
                        Path::new("/sys/fs/cgroup"),
                        path,
                        "memory.max",
                        &mut limits,
                    ),
                    MemoryHierarchy::V1 => collect_ancestor_limits(
                        Path::new("/sys/fs/cgroup/memory"),
                        path,
                        "memory.limit_in_bytes",
                        &mut limits,
                    ),
                }
            }
        }
    }
    smallest_limit(physical_memory_bytes(), &limits)
}

pub(super) fn effective_memory_bytes() -> u64 {
    static MEMORY: OnceLock<u64> = OnceLock::new();
    *MEMORY.get_or_init(|| detected_or_warn(detect_memory_bytes()))
}

/// The detected limit, or 0 with a warning, which is the explicit-configuration fallback
/// the module documents. A named function rather than an `unwrap_or_else` closure, so the
/// `get_or_init` closure is one call.
fn detected_or_warn(detected: Option<u64>) -> u64 {
    match detected {
        Some(bytes) => bytes,
        None => {
            tracing::warn!("index memory limit unavailable; using positional I/O unless an explicit index limit is configured");
            0
        }
    }
}

pub(super) struct IndexBufferBudget {
    capacity: u64,
    used: AtomicU64,
}

/// The used total after reserving `bytes`, or `None` when it would pass `capacity`.
fn reserved_total(used: u64, bytes: u64, capacity: u64) -> Option<u64> {
    match used.checked_add(bytes) {
        Some(next) if next <= capacity => Some(next),
        _ => None,
    }
}

impl IndexBufferBudget {
    pub(super) fn new(capacity: u64) -> Self {
        Self {
            capacity,
            used: AtomicU64::new(0),
        }
    }

    pub(super) fn reserve(self: &Arc<Self>, bytes: u64) -> Option<IndexBufferReservation> {
        let capacity = self.capacity;
        let updated = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                reserved_total(used, bytes, capacity)
            });
        match updated {
            Ok(_) => Some(IndexBufferReservation {
                budget: Arc::clone(self),
                bytes,
            }),
            Err(_) => None,
        }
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

/// The configured budget, or half of effective memory. Memory is only detected when the
/// variable is absent or unparsable, as before.
fn configured_buffer_budget() -> u64 {
    if let Ok(text) = std::env::var(BUFFER_BUDGET_ENV) {
        if let Some(bytes) = parse_u64_trimmed(&text) {
            return bytes;
        }
    }
    effective_memory_bytes() / 2
}

pub(super) fn buffer_budget() -> &'static Arc<IndexBufferBudget> {
    static BUDGET: OnceLock<Arc<IndexBufferBudget>> = OnceLock::new();
    BUDGET.get_or_init(|| Arc::new(IndexBufferBudget::new(configured_buffer_budget())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_budget_uses_the_smallest_physical_or_cgroup_limit() {
        assert_eq!(smallest_limit(Some(1024), &[512, 256]), Some(256));
        assert_eq!(smallest_limit(Some(128), &[512]), Some(128));
        assert_eq!(smallest_limit(Some(1024), &[0]), Some(0));
        assert_eq!(smallest_limit(None, &[]), None);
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
        assert_eq!(smallest_limit(Some(2048), &limits), Some(256));
    }

    /// The byte parser must agree with `str::parse::<u64>` after `trim`, for every input.
    fn reference_parse(text: &str) -> Option<u64> {
        text.trim().parse::<u64>().ok()
    }

    #[test]
    fn decimal_parser_matches_std_on_edge_cases() {
        let cases = [
            "",
            " ",
            "+",
            "-",
            "-0",
            "-1",
            "+0",
            "+12",
            "++1",
            "0",
            "007",
            "1 2",
            " 42 ",
            "\t9\n",
            "\u{a0}5\u{a0}",
            "18446744073709551615",
            "18446744073709551616",
            "99999999999999999999",
            "1e3",
            "0x10",
            "max",
            "١٢",
            "12\u{0}",
            "\u{b}7\u{c}",
        ];
        for case in cases {
            assert_eq!(parse_u64_trimmed(case), reference_parse(case), "{case:?}");
        }
    }

    proptest::proptest! {
        #[test]
        fn decimal_parser_matches_std(text in "[ \t+\\-0-9a-z\u{a0}]{0,24}") {
            proptest::prop_assert_eq!(parse_u64_trimmed(&text), reference_parse(&text));
        }

        #[test]
        fn smallest_limit_matches_the_iterator_form(
            physical in proptest::option::of(0u64..1 << 40),
            limits in proptest::collection::vec(0u64..1 << 40, 0..6),
        ) {
            let reference = physical.filter(|n| *n > 0).into_iter().chain(limits.iter().copied()).min();
            proptest::prop_assert_eq!(smallest_limit(physical, &limits), reference);
        }

        #[test]
        fn mem_total_matches_the_line_scan(text in "(MemTotal:[ \t]{0,3}[0-9]{0,22}( kB)?\r?\n|MemFree: [0-9]{1,5} kB\n|[a-z:]{0,6}\n){0,5}") {
            let reference = text.lines().find_map(|line| {
                line.strip_prefix("MemTotal:")?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()?
                    .checked_mul(1024)
            });
            proptest::prop_assert_eq!(mem_total_bytes(&text), reference);
        }

        #[test]
        fn cgroup_paths_match_the_splitn_form(text in "([0-9]{0,2}(:[a-z,]{0,14}(:[/a-z:.]{0,10})?)?\r?\n){0,5}") {
            let mut reference = Vec::new();
            for line in text.lines() {
                let mut fields = line.splitn(3, ':');
                let (Some(_), Some(controllers), Some(path)) = (fields.next(), fields.next(), fields.next())
                else {
                    continue;
                };
                if controllers.is_empty() {
                    reference.push((MemoryHierarchy::Unified, path));
                } else if controllers.split(',').any(|name| name == "memory") {
                    reference.push((MemoryHierarchy::V1, path));
                }
            }
            proptest::prop_assert_eq!(memory_cgroup_paths(&text), reference);
        }
    }

    #[test]
    fn meminfo_and_cgroup_samples() {
        let meminfo = "MemTotal:       32768000 kB\nMemFree:  1 kB\n";
        assert_eq!(mem_total_bytes(meminfo), Some(32_768_000 * 1024));
        assert_eq!(
            mem_total_bytes("MemTotal: x kB\nMemTotal: 2 kB\n"),
            Some(2048)
        );
        let membership = "0::/user.slice/x.scope\n4:memory,cpu:/a:b\n5:cpu:/c\r\n";
        assert_eq!(
            memory_cgroup_paths(membership),
            vec![
                (MemoryHierarchy::Unified, "/user.slice/x.scope"),
                (MemoryHierarchy::V1, "/a:b"),
            ]
        );
        assert_eq!(without_leading_slashes("//a/b"), "a/b");
        assert_eq!(reserved_total(u64::MAX, 1, u64::MAX), None);
        assert_eq!(reserved_total(3, 4, 7), Some(7));
        assert_eq!(reserved_total(3, 5, 7), None);
    }
}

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

//! Background scrub: read every local SSTable and check its stored bytes
//! against the checksums the writer computed.
//!
//! An SSTable is published without being read back (`flush::PUBLISH_READBACK_ENV`),
//! so a byte that changed between the writer's memory and the disk, or one
//! that rots later, is found by whichever pass next reads the whole file. On
//! a node with an object store that pass is the upload. On a node without
//! one, and on a node whose object store is unreachable, it is this scrub.
//!
//! The scrub reads through [`DirectReadFile`], which bypasses the page cache,
//! so it does not evict pages queries are using. It is paced to a configured
//! byte rate. A mismatch quarantines the generation (reads over its token
//! range fail with the typed corrupt-SSTable error and the coordinator fails
//! over) and asks the registered [`RepairTrigger`] to refill exactly that
//! token range from a healthy replica.
//!
//! [`RepairTrigger`]: crate::self_heal::RepairTrigger

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ferrosa_sstable::direct::DirectReadFile;
use ferrosa_sstable::io::ReadAt;
use ferrosa_sstable::stored_checksums::{StoredChecksumError, StoredChecksumVerifier};

use crate::engine::StorageEngine;
use crate::TableId;

/// `[storage] scrub_rate_bytes_per_sec`: stored bytes the scrub may read per
/// second. `0` turns the scrub off.
pub const SCRUB_RATE_ENV: &str = "FERROSA_SCRUB_RATE_BYTES_PER_SEC";
/// `[storage] scrub_interval_secs`: time from the start of one full pass to
/// the start of the next. A pass that takes longer than this is followed
/// immediately by the next one.
pub const SCRUB_INTERVAL_ENV: &str = "FERROSA_SCRUB_INTERVAL_SECS";
/// `[storage] scrub_with_object_store`: also scrub while a healthy object
/// store is configured. Off by default: there the upload verifies every
/// SSTable once, and a later local fault is recovered from the object store.
pub const SCRUB_WITH_OBJECT_STORE_ENV: &str = "FERROSA_SCRUB_WITH_OBJECT_STORE";

/// Default pace: 16 MiB of stored bytes per second.
pub const DEFAULT_SCRUB_RATE_BYTES_PER_SEC: u64 = 16 * 1024 * 1024;
/// Default interval between full passes: seven days.
pub const DEFAULT_SCRUB_INTERVAL: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const MAX_SCRUB_RATE_BYTES_PER_SEC: u64 = 64 * 1024 * 1024 * 1024;
const MAX_SCRUB_INTERVAL_SECS: u64 = 366 * 24 * 60 * 60;

/// Stored bytes read, checked and paced as one step.
pub const SCRUB_READ_BYTES: usize = 256 * 1024;
/// Longest single sleep between checks of the stop flag.
const MAX_PAUSE_SLICE: Duration = Duration::from_secs(1);

/// The scrub's settings. All three come from `ferrosa.toml`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrubConfig {
    /// Stored bytes per second; `0` disables the scrub.
    pub rate_bytes_per_sec: u64,
    /// Start-to-start time between full passes.
    pub interval: Duration,
    /// Scrub even while a healthy object store is configured.
    pub with_object_store: bool,
}

impl Default for ScrubConfig {
    fn default() -> Self {
        Self {
            rate_bytes_per_sec: DEFAULT_SCRUB_RATE_BYTES_PER_SEC,
            interval: DEFAULT_SCRUB_INTERVAL,
            with_object_store: false,
        }
    }
}

impl ScrubConfig {
    /// The settings from their raw text; unset values take the defaults.
    ///
    /// # Errors
    /// A value that does not parse or is out of range. A malformed setting
    /// never falls back to a default.
    pub fn resolve(
        rate: Option<&str>,
        interval_secs: Option<&str>,
        with_object_store: Option<&str>,
    ) -> Result<Self, String> {
        let rate_bytes_per_sec = ferrosa_common::tunable::resolve_num_in(
            SCRUB_RATE_ENV,
            rate,
            DEFAULT_SCRUB_RATE_BYTES_PER_SEC,
            0,
            MAX_SCRUB_RATE_BYTES_PER_SEC,
        )?;
        let interval_secs = ferrosa_common::tunable::resolve_num_in(
            SCRUB_INTERVAL_ENV,
            interval_secs,
            DEFAULT_SCRUB_INTERVAL.as_secs(),
            1,
            MAX_SCRUB_INTERVAL_SECS,
        )?;
        let with_object_store = ferrosa_common::tunable::resolve_bool(
            SCRUB_WITH_OBJECT_STORE_ENV,
            with_object_store,
            false,
        )?;
        Ok(Self {
            rate_bytes_per_sec,
            interval: Duration::from_secs(interval_secs),
            with_object_store,
        })
    }

    /// The settings from the process environment (bridged from `ferrosa.toml`).
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn from_env() -> Result<Self, String> {
        use ferrosa_common::tunable::env_text;
        Self::resolve(
            env_text(SCRUB_RATE_ENV)?.as_deref(),
            env_text(SCRUB_INTERVAL_ENV)?.as_deref(),
            env_text(SCRUB_WITH_OBJECT_STORE_ENV)?.as_deref(),
        )
    }

    /// Whether the scrub should run now.
    ///
    /// It runs on a node with no object store, and on a node whose object
    /// store is degraded (unreachable, or behind by more than the retention
    /// cap): both rely on local disks alone. With a healthy object store it
    /// runs only when `with_object_store` asks for it.
    pub fn runs(&self, has_object_store: bool, object_store_degraded: bool) -> bool {
        self.rate_bytes_per_sec > 0
            && (!has_object_store || object_store_degraded || self.with_object_store)
    }
}

/// Time source and sleep for the pacer, injectable so a test can measure the
/// pace without waiting.
pub trait ScrubClock: Send + Sync {
    /// Monotonic time since an arbitrary origin.
    fn now(&self) -> Duration;
    /// Block for `duration`.
    fn sleep(&self, duration: Duration);
}

/// The real clock: `Instant` and `thread::sleep`.
pub struct SystemScrubClock {
    origin: std::time::Instant,
}

impl Default for SystemScrubClock {
    fn default() -> Self {
        Self {
            origin: std::time::Instant::now(),
        }
    }
}

impl ScrubClock for SystemScrubClock {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }
    fn sleep(&self, duration: Duration) {
        std::thread::sleep(duration);
    }
}

/// Holds a pass to `rate` stored bytes per second.
///
/// After each step the pacer reports how long to wait so that the bytes read
/// since the pass began never run ahead of `rate * elapsed`. Time spent
/// reading counts, so a slow disk is not slowed further.
#[derive(Debug)]
pub struct ScrubPacer {
    rate_bytes_per_sec: u64,
    started: Duration,
    bytes: u64,
}

impl ScrubPacer {
    /// A pacer for a pass starting at `now`. `rate_bytes_per_sec` must be
    /// positive: a disabled scrub does not build a pacer.
    pub fn new(rate_bytes_per_sec: u64, now: Duration) -> Self {
        assert!(rate_bytes_per_sec > 0, "a scrub pace of 0 means disabled");
        Self {
            rate_bytes_per_sec,
            started: now,
            bytes: 0,
        }
    }

    /// Record `bytes` just read at `now`; returns how long to wait before
    /// reading more.
    pub fn pause_after(&mut self, bytes: u64, now: Duration) -> Duration {
        self.bytes = self.bytes.saturating_add(bytes);
        let due_nanos =
            u128::from(self.bytes) * 1_000_000_000 / u128::from(self.rate_bytes_per_sec);
        let due = Duration::from_nanos(u64::try_from(due_nanos).unwrap_or(u64::MAX));
        due.saturating_sub(now.saturating_sub(self.started))
    }
}

/// What scrubbing one SSTable found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScrubVerdict {
    /// Every stored chunk matched its CRC and the file matched its digest.
    Verified { bytes: u64, chunks: u64 },
    /// The file was read but carries no checksums to compare with.
    Unverifiable { bytes: u64 },
    /// Stored bytes disagree with their checksums.
    Mismatch {
        bytes_read: u64,
        error: StoredChecksumError,
    },
    /// The SSTable left the disk before or during the read (compacted away).
    Gone,
    /// The pass was asked to stop before the file was finished.
    Stopped { bytes_read: u64 },
}

/// Read generation `gen` in `dir` front to back, bypassing the page cache,
/// and check every stored chunk.
///
/// # Errors
/// An I/O failure, or checksum components that exist but cannot be parsed.
/// Neither is reported as a mismatch or as a clean file.
pub fn scrub_sstable(
    dir: &Path,
    gen: &str,
    pacer: &mut ScrubPacer,
    clock: &dyn ScrubClock,
    stop: &AtomicBool,
) -> ferrosa_common::Result<ScrubVerdict> {
    let data_path = dir.join(format!("{gen}-Data.db"));
    let file = match DirectReadFile::open(&data_path) {
        Ok(file) => file,
        Err(e) if is_not_found(&e) => return Ok(ScrubVerdict::Gone),
        Err(e) => return Err(e),
    };
    let len = file.len()?;
    let mut verifier = match StoredChecksumVerifier::for_generation(dir, gen, len) {
        Ok(verifier) => verifier,
        // The components went away with the file: a compaction retired it.
        Err(_) if !data_path.exists() => return Ok(ScrubVerdict::Gone),
        Err(e) => return Err(e),
    };
    let mut buf = vec![0_u8; SCRUB_READ_BYTES];
    let mut pos = 0_u64;
    while pos < len {
        if stop.load(Ordering::Acquire) {
            return Ok(ScrubVerdict::Stopped { bytes_read: pos });
        }
        let want = (len - pos).min(buf.len() as u64) as usize;
        let got = file.read_at(&mut buf[..want], pos)?;
        if got == 0 {
            return Err(ferrosa_common::Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!("scrub: {} ended at {pos} of {len}", data_path.display()),
            )));
        }
        note_bytes(got as u64);
        pos += got as u64;
        if let Err(error) = verifier.update(&buf[..got]) {
            return Ok(ScrubVerdict::Mismatch {
                bytes_read: pos,
                error,
            });
        }
        // Sleep in slices so a stop request (node shutdown) is honoured
        // within a second even at a very low configured rate.
        let mut pause = pacer.pause_after(got as u64, clock.now());
        while !pause.is_zero() {
            if stop.load(Ordering::Acquire) {
                return Ok(ScrubVerdict::Stopped { bytes_read: pos });
            }
            let slice = pause.min(MAX_PAUSE_SLICE);
            clock.sleep(slice);
            pause -= slice;
        }
    }
    match verifier.finish() {
        Ok(report) if report.verified_anything() => Ok(ScrubVerdict::Verified {
            bytes: report.bytes,
            chunks: report.chunks_verified,
        }),
        Ok(report) => Ok(ScrubVerdict::Unverifiable {
            bytes: report.bytes,
        }),
        Err(error) => Ok(ScrubVerdict::Mismatch {
            bytes_read: pos,
            error,
        }),
    }
}

fn is_not_found(error: &ferrosa_common::Error) -> bool {
    matches!(error.kind(), ferrosa_common::ErrorKind::Io(e) if e.kind() == std::io::ErrorKind::NotFound)
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

static BYTES_SCRUBBED: AtomicU64 = AtomicU64::new(0);
static SSTABLES_VERIFIED: AtomicU64 = AtomicU64::new(0);
static SSTABLES_UNVERIFIABLE: AtomicU64 = AtomicU64::new(0);
static MISMATCHES: AtomicU64 = AtomicU64::new(0);
static READ_ERRORS: AtomicU64 = AtomicU64::new(0);
static FULL_PASSES: AtomicU64 = AtomicU64::new(0);
static REPAIRS_REQUESTED: AtomicU64 = AtomicU64::new(0);
static REPAIRS_UNROUTED: AtomicU64 = AtomicU64::new(0);
/// Unix milliseconds of the last completed full pass; 0 before the first.
static LAST_FULL_PASS_UNIX_MS: AtomicU64 = AtomicU64::new(0);
/// Unix milliseconds at which the scrub first became active in this process.
static ACTIVE_SINCE_UNIX_MS: AtomicU64 = AtomicU64::new(0);
static ACTIVE: AtomicBool = AtomicBool::new(false);

fn note_bytes(bytes: u64) {
    BYTES_SCRUBBED.fetch_add(bytes, Ordering::Relaxed);
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// A point-in-time copy of the scrub counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScrubMetrics {
    pub bytes_scrubbed_total: u64,
    pub sstables_verified_total: u64,
    pub sstables_unverifiable_total: u64,
    pub mismatches_total: u64,
    pub read_errors_total: u64,
    pub full_passes_total: u64,
    pub repairs_requested_total: u64,
    pub repairs_unrouted_total: u64,
    pub active: bool,
}

/// The scrub counters now.
pub fn scrub_metrics() -> ScrubMetrics {
    ScrubMetrics {
        bytes_scrubbed_total: BYTES_SCRUBBED.load(Ordering::Relaxed),
        sstables_verified_total: SSTABLES_VERIFIED.load(Ordering::Relaxed),
        sstables_unverifiable_total: SSTABLES_UNVERIFIABLE.load(Ordering::Relaxed),
        mismatches_total: MISMATCHES.load(Ordering::Relaxed),
        read_errors_total: READ_ERRORS.load(Ordering::Relaxed),
        full_passes_total: FULL_PASSES.load(Ordering::Relaxed),
        repairs_requested_total: REPAIRS_REQUESTED.load(Ordering::Relaxed),
        repairs_unrouted_total: REPAIRS_UNROUTED.load(Ordering::Relaxed),
        active: ACTIVE.load(Ordering::Relaxed),
    }
}

/// Seconds since the last completed full pass, measured from when the scrub
/// first became active if no pass has completed yet. `None` while the scrub
/// has never been active in this process.
pub fn seconds_since_last_full_pass() -> Option<u64> {
    let last = LAST_FULL_PASS_UNIX_MS.load(Ordering::Relaxed);
    let from = if last > 0 {
        last
    } else {
        ACTIVE_SINCE_UNIX_MS.load(Ordering::Relaxed)
    };
    (from > 0).then(|| unix_ms().saturating_sub(from) / 1000)
}

/// Record whether the scrub is running passes. Logs the edge only.
pub(crate) fn set_active(active: bool, reason: &str) {
    if ACTIVE.swap(active, Ordering::AcqRel) == active {
        return;
    }
    if active {
        let _ = ACTIVE_SINCE_UNIX_MS.compare_exchange(
            0,
            unix_ms(),
            Ordering::AcqRel,
            Ordering::Relaxed,
        );
        tracing::info!(
            reason,
            "scrub: active; local SSTables are checked in the background"
        );
    } else {
        tracing::info!(reason, "scrub: idle; no background checksum passes run");
    }
}

/// The `ferrosa_storage_scrub_*` series in Prometheus text format.
pub fn render_prometheus() -> String {
    use std::fmt::Write as _;
    let m = scrub_metrics();
    let mut out = String::new();
    let mut series = |name: &str, kind: &str, help: &str, value: u64| {
        // Writing to a String cannot fail.
        let _ = writeln!(
            out,
            "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
        );
    };
    series(
        "ferrosa_storage_scrub_bytes_total",
        "counter",
        "Stored SSTable bytes the background scrub read and checked.",
        m.bytes_scrubbed_total,
    );
    series(
        "ferrosa_storage_scrub_sstables_verified_total",
        "counter",
        "SSTables whose every stored chunk matched its checksum in a scrub.",
        m.sstables_verified_total,
    );
    series(
        "ferrosa_storage_scrub_sstables_unverifiable_total",
        "counter",
        "SSTables the scrub read that carry no checksums to compare with.",
        m.sstables_unverifiable_total,
    );
    series(
        "ferrosa_storage_scrub_mismatches_total",
        "counter",
        "SSTables the scrub quarantined because stored bytes failed a checksum.",
        m.mismatches_total,
    );
    series(
        "ferrosa_storage_scrub_read_errors_total",
        "counter",
        "SSTables the scrub could not read or whose checksum files it could not parse.",
        m.read_errors_total,
    );
    series(
        "ferrosa_storage_scrub_full_passes_total",
        "counter",
        "Completed scrub passes over every local SSTable.",
        m.full_passes_total,
    );
    series(
        "ferrosa_storage_scrub_repairs_requested_total",
        "counter",
        "Token-range repairs requested for SSTables that failed a checksum.",
        m.repairs_requested_total,
    );
    series(
        "ferrosa_storage_scrub_repairs_unrouted_total",
        "counter",
        "Checksum failures with no repair trigger registered to refill the range.",
        m.repairs_unrouted_total,
    );
    series(
        "ferrosa_storage_scrub_active",
        "gauge",
        "1 while the background scrub runs passes, 0 while it is idle or disabled.",
        u64::from(m.active),
    );
    if let Some(age) = seconds_since_last_full_pass() {
        series(
            "ferrosa_storage_scrub_seconds_since_last_full_pass",
            "gauge",
            "Seconds since the last completed full scrub pass (since the scrub became active if none has completed).",
            age,
        );
    }
    out
}

// ---------------------------------------------------------------------------
// Engine pass
// ---------------------------------------------------------------------------

/// What one pass over every table did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScrubPassReport {
    pub sstables_verified: u64,
    pub sstables_unverifiable: u64,
    pub mismatches: u64,
    pub read_errors: u64,
    pub gone: u64,
    pub bytes: u64,
    /// `false` when the pass was stopped before it reached every SSTable.
    pub complete: bool,
}

impl StorageEngine {
    /// Scrub every local SSTable of every table once, paced to
    /// `rate_bytes_per_sec`.
    ///
    /// A generation that fails a checksum is quarantined and its token range
    /// is handed to the registered repair trigger. A generation that cannot
    /// be read is counted and logged; the pass goes on to the next one.
    pub fn scrub_pass(
        &self,
        rate_bytes_per_sec: u64,
        clock: &dyn ScrubClock,
        stop: &AtomicBool,
    ) -> ScrubPassReport {
        let mut pacer = ScrubPacer::new(rate_bytes_per_sec, clock.now());
        let mut report = ScrubPassReport {
            complete: true,
            ..ScrubPassReport::default()
        };
        for table_id in self.registered_table_ids() {
            for sstable in self.table_live_sstables(&table_id) {
                if stop.load(Ordering::Acquire) {
                    report.complete = false;
                    return report;
                }
                if self
                    .table_quarantined_sstable_gens(&table_id)
                    .contains(&sstable.gen)
                {
                    continue;
                }
                let verdict = scrub_sstable(&sstable.dir, &sstable.gen, &mut pacer, clock, stop);
                self.apply_scrub_verdict(&table_id, &sstable, verdict, &mut report);
            }
        }
        if report.complete {
            FULL_PASSES.fetch_add(1, Ordering::Relaxed);
            LAST_FULL_PASS_UNIX_MS.store(unix_ms(), Ordering::Relaxed);
        }
        report
    }

    fn apply_scrub_verdict(
        &self,
        table_id: &TableId,
        sstable: &crate::store::SstableLocation,
        verdict: ferrosa_common::Result<ScrubVerdict>,
        report: &mut ScrubPassReport,
    ) {
        match verdict {
            Ok(ScrubVerdict::Verified { bytes, .. }) => {
                SSTABLES_VERIFIED.fetch_add(1, Ordering::Relaxed);
                report.sstables_verified += 1;
                report.bytes += bytes;
            }
            Ok(ScrubVerdict::Unverifiable { bytes }) => {
                SSTABLES_UNVERIFIABLE.fetch_add(1, Ordering::Relaxed);
                report.sstables_unverifiable += 1;
                report.bytes += bytes;
                tracing::warn!(
                    %table_id,
                    gen = %sstable.gen,
                    "scrub: SSTable has no chunk checksums and no digest; it was read but \
                     nothing could be verified"
                );
            }
            Ok(ScrubVerdict::Mismatch { bytes_read, error }) => {
                MISMATCHES.fetch_add(1, Ordering::Relaxed);
                report.mismatches += 1;
                report.bytes += bytes_read;
                self.quarantine_and_request_repair(table_id, &sstable.gen, "scrub", &error);
            }
            Ok(ScrubVerdict::Gone) => report.gone += 1,
            Ok(ScrubVerdict::Stopped { bytes_read }) => {
                report.bytes += bytes_read;
                report.complete = false;
            }
            Err(e) => {
                READ_ERRORS.fetch_add(1, Ordering::Relaxed);
                report.read_errors += 1;
                tracing::error!(
                    %table_id,
                    gen = %sstable.gen,
                    %e,
                    "scrub: SSTable could not be read or its checksum files could not be \
                     parsed; it is NOT verified and is retried on the next pass"
                );
            }
        }
    }

    /// Quarantine generation `gen` of `table_id`, whose stored bytes failed a
    /// checksum in `found_by` (the scrub or the upload), and ask the
    /// registered repair trigger to refill its token range.
    ///
    /// The range requested is the SSTable's own, as the port's half-open
    /// `[start, end)`: `[min_token, max_token + 1)`, so the partition at
    /// `max_token` is refilled too and a single-partition SSTable is not an
    /// empty range. At `max_token == i64::MAX` the end cannot be raised;
    /// the port's full-ring form `(i64::MIN, i64::MAX)` has the same limit.
    ///
    /// Returns the range handed to the trigger, or `None` when the
    /// generation is no longer in the table's view (a compaction retired it;
    /// its bytes were already merged, so the merge output is what is checked
    /// next).
    pub fn quarantine_and_request_repair(
        &self,
        table_id: &TableId,
        gen: &str,
        found_by: &'static str,
        detail: &dyn std::fmt::Display,
    ) -> Option<(i64, i64)> {
        let Some((min_token, max_token)) = self.quarantine_table_sstable(table_id, gen) else {
            tracing::error!(
                %table_id,
                gen,
                found_by,
                %detail,
                "stored bytes of an SSTable failed a checksum, but the generation is no longer \
                 in the table's view; nothing was quarantined"
            );
            return None;
        };
        let range = (min_token, max_token.saturating_add(1));
        tracing::error!(
            %table_id,
            gen,
            found_by,
            %detail,
            range_start = range.0,
            range_end = range.1,
            "stored bytes of an SSTable failed a checksum: quarantined; reads over its token \
             range fail with the corrupt-SSTable error until repair refills it"
        );
        match self.repair_trigger() {
            Some(trigger) => {
                REPAIRS_REQUESTED.fetch_add(1, Ordering::Relaxed);
                trigger.request_refill(table_id, &[range]);
            }
            None => {
                REPAIRS_UNROUTED.fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    %table_id,
                    gen,
                    range_start = range.0,
                    range_end = range.1,
                    "NO REPAIR TRIGGER REGISTERED: the quarantined range is not being refilled. \
                     The periodic repair cycle is the only backstop."
                );
            }
        }
        Some(range)
    }
}

// ---------------------------------------------------------------------------
// Controller
// ---------------------------------------------------------------------------

/// Runs scrub passes for the life of the process.
pub struct ScrubController;

impl ScrubController {
    /// Start the scrub loop on the current tokio runtime.
    ///
    /// Returns `None` (and says so) when the rate is 0. Otherwise the loop
    /// wakes every `poll` and runs a pass when one is due and
    /// [`ScrubConfig::runs`] holds for the engine's current object-store
    /// state, so a node whose object store goes down starts scrubbing without
    /// a restart.
    pub fn spawn(engine: Arc<StorageEngine>, config: ScrubConfig) -> Option<ScrubHandle> {
        if config.rate_bytes_per_sec == 0 {
            tracing::warn!(
                "scrub: disabled ({SCRUB_RATE_ENV}=0); local SSTables are not checked in the \
                 background"
            );
            return None;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let handle_stop = Arc::clone(&stop);
        tracing::info!(
            rate_bytes_per_sec = config.rate_bytes_per_sec,
            interval_secs = config.interval.as_secs(),
            with_object_store = config.with_object_store,
            "scrub: controller starting"
        );
        let task = tokio::spawn(async move {
            const POLL: Duration = Duration::from_secs(5);
            let mut next_pass = tokio::time::Instant::now();
            loop {
                tokio::time::sleep(POLL).await;
                if stop.load(Ordering::Acquire) {
                    return;
                }
                let has_store = engine.has_object_store();
                let degraded = engine.object_store_degraded();
                let runs = config.runs(has_store, degraded);
                set_active(
                    runs,
                    if !has_store {
                        "no object store"
                    } else if degraded {
                        "object store degraded"
                    } else {
                        "object store healthy"
                    },
                );
                if !runs || tokio::time::Instant::now() < next_pass {
                    continue;
                }
                next_pass = tokio::time::Instant::now() + config.interval;
                let pass_engine = Arc::clone(&engine);
                let pass_stop = Arc::clone(&stop);
                let rate = config.rate_bytes_per_sec;
                let joined = tokio::task::spawn_blocking(move || {
                    pass_engine.scrub_pass(rate, &SystemScrubClock::default(), &pass_stop)
                })
                .await;
                match joined {
                    Ok(report) => tracing::info!(?report, "scrub: pass finished"),
                    Err(e) => tracing::error!(
                        %e,
                        "scrub: a pass panicked; the next pass starts after the interval"
                    ),
                }
            }
        });
        Some(ScrubHandle {
            stop: handle_stop,
            task,
        })
    }
}

/// Stops the scrub loop.
pub struct ScrubHandle {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl ScrubHandle {
    /// Ask the loop, and any pass in progress, to stop.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
        self.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    /// A clock the test moves. Each `now()` after the first charges
    /// `read_cost`, standing in for the time the read before it took.
    #[derive(Default)]
    struct ManualClock {
        now: Mutex<Duration>,
        sleeps: Mutex<Vec<Duration>>,
        read_cost: Duration,
        started: AtomicBool,
    }

    impl ManualClock {
        fn with_read_cost(read_cost: Duration) -> Self {
            Self {
                read_cost,
                ..Self::default()
            }
        }
        fn elapsed(&self) -> Duration {
            *self.now.lock()
        }
        fn slept(&self) -> Duration {
            self.sleeps.lock().iter().sum()
        }
    }

    impl ScrubClock for ManualClock {
        fn now(&self) -> Duration {
            let mut now = self.now.lock();
            if self.started.swap(true, Ordering::AcqRel) {
                *now += self.read_cost;
            }
            *now
        }
        fn sleep(&self, duration: Duration) {
            *self.now.lock() += duration;
            self.sleeps.lock().push(duration);
        }
    }

    const MIB: u64 = 1024 * 1024;

    fn noise(len: usize) -> Vec<u8> {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    /// An uncompressed generation with the `CRC.db` and `Digest.crc32` the
    /// writer leaves beside `Data.db`.
    fn write_generation(dir: &Path, gen: &str, len: usize) {
        let data = noise(len);
        std::fs::write(
            dir.join(format!("{gen}-CRC.db")),
            ferrosa_sstable::checksum::compute_chunk_crc(&data, 64 * 1024),
        )
        .unwrap();
        std::fs::write(
            dir.join(format!("{gen}-Digest.crc32")),
            ferrosa_sstable::checksum::format_digest(ferrosa_sstable::checksum::digest_bytes(
                &data,
            )),
        )
        .unwrap();
        std::fs::write(dir.join(format!("{gen}-Data.db")), data).unwrap();
    }

    fn flip_byte(path: &Path, at: u64) {
        use std::os::unix::fs::FileExt;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let mut byte = [0_u8];
        file.read_exact_at(&mut byte, at).unwrap();
        byte[0] ^= 0x01;
        file.write_all_at(&byte, at).unwrap();
    }

    fn scrub_unpaced(dir: &Path, gen: &str) -> ScrubVerdict {
        let clock = ManualClock::default();
        let mut pacer = ScrubPacer::new(u64::MAX / 2, clock.now());
        scrub_sstable(dir, gen, &mut pacer, &clock, &AtomicBool::new(false)).unwrap()
    }

    #[test]
    fn defaults_are_16_mib_a_second_weekly_and_off_with_an_object_store() {
        let config = ScrubConfig::resolve(None, None, None).unwrap();
        assert_eq!(config.rate_bytes_per_sec, 16 * MIB);
        assert_eq!(config.interval, Duration::from_secs(7 * 24 * 3600));
        assert!(!config.with_object_store);
        assert_eq!(config, ScrubConfig::default());
    }

    #[test]
    fn settings_are_read_and_a_malformed_value_fails_loud() {
        let config = ScrubConfig::resolve(Some("1048576"), Some("3600"), Some("true")).unwrap();
        assert_eq!(
            (
                config.rate_bytes_per_sec,
                config.interval,
                config.with_object_store
            ),
            (MIB, Duration::from_secs(3600), true)
        );
        assert_eq!(
            ScrubConfig::resolve(Some("0"), None, None)
                .unwrap()
                .rate_bytes_per_sec,
            0,
            "0 is the documented way to turn the scrub off"
        );
        for (rate, interval, with_store, name) in [
            (Some("fast"), None, None, SCRUB_RATE_ENV),
            (Some("-1"), None, None, SCRUB_RATE_ENV),
            (None, Some("0"), None, SCRUB_INTERVAL_ENV),
            (None, Some("weekly"), None, SCRUB_INTERVAL_ENV),
            (None, None, Some("maybe"), SCRUB_WITH_OBJECT_STORE_ENV),
        ] {
            let error = ScrubConfig::resolve(rate, interval, with_store).unwrap_err();
            assert!(error.contains(name), "{error} must name {name}");
        }
    }

    #[test]
    fn the_scrub_runs_without_a_store_when_degraded_or_when_asked() {
        let default = ScrubConfig::default();
        assert!(default.runs(false, false), "no object store");
        assert!(default.runs(true, true), "object store degraded");
        assert!(
            !default.runs(true, false),
            "healthy object store: off by default"
        );
        let opted_in = ScrubConfig {
            with_object_store: true,
            ..default
        };
        assert!(opted_in.runs(true, false));
        let disabled = ScrubConfig {
            rate_bytes_per_sec: 0,
            ..opted_in
        };
        assert!(!disabled.runs(false, false) && !disabled.runs(true, true));
    }

    #[test]
    fn a_clean_sstable_verifies_every_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let len = 5 * 64 * 1024 + 123;
        write_generation(dir.path(), "7", len);
        assert_eq!(
            scrub_unpaced(dir.path(), "7"),
            ScrubVerdict::Verified {
                bytes: len as u64,
                chunks: 6
            }
        );
    }

    #[test]
    fn a_flipped_byte_is_a_mismatch_naming_its_chunk() {
        let dir = tempfile::tempdir().unwrap();
        write_generation(dir.path(), "7", 5 * 64 * 1024);
        flip_byte(&dir.path().join("7-Data.db"), 3 * 64 * 1024 + 17);
        match scrub_unpaced(dir.path(), "7") {
            ScrubVerdict::Mismatch { error, .. } => {
                assert!(error.to_string().contains("chunk 3"), "{error}");
            }
            other => panic!("expected a mismatch, got {other:?}"),
        }
    }

    #[test]
    fn a_file_without_checksums_is_unverifiable_not_clean() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("7-Data.db"), noise(100_000)).unwrap();
        assert_eq!(
            scrub_unpaced(dir.path(), "7"),
            ScrubVerdict::Unverifiable { bytes: 100_000 }
        );
    }

    #[test]
    fn a_generation_that_left_the_disk_is_gone_and_a_bad_checksum_file_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(scrub_unpaced(dir.path(), "7"), ScrubVerdict::Gone);

        write_generation(dir.path(), "8", 100_000);
        std::fs::write(dir.path().join("8-Digest.crc32"), b"not-a-number").unwrap();
        let clock = ManualClock::default();
        let mut pacer = ScrubPacer::new(u64::MAX / 2, clock.now());
        let error = scrub_sstable(dir.path(), "8", &mut pacer, &clock, &AtomicBool::new(false))
            .expect_err("an unparseable checksum file is neither clean nor a mismatch");
        assert!(error.to_string().contains("Digest.crc32"), "{error}");
    }

    #[test]
    fn a_stop_request_ends_the_file_early() {
        let dir = tempfile::tempdir().unwrap();
        write_generation(dir.path(), "7", 100_000);
        let clock = ManualClock::default();
        let mut pacer = ScrubPacer::new(u64::MAX / 2, clock.now());
        let verdict =
            scrub_sstable(dir.path(), "7", &mut pacer, &clock, &AtomicBool::new(true)).unwrap();
        assert_eq!(verdict, ScrubVerdict::Stopped { bytes_read: 0 });
    }

    /// The bound the pacer holds: measured from the start of a pass, the
    /// bytes read never exceed `rate * elapsed` by more than one read step,
    /// whatever the reads cost.
    #[test]
    fn the_pacer_never_runs_more_than_one_step_ahead_of_the_rate() {
        let rate = MIB;
        let step = SCRUB_READ_BYTES as u64;
        for read_cost_ms in [0_u64, 100, 250, 400] {
            let mut now = Duration::ZERO;
            let mut pacer = ScrubPacer::new(rate, now);
            let mut bytes = 0_u64;
            for _ in 0..64 {
                now += Duration::from_millis(read_cost_ms);
                bytes += step;
                now += pacer.pause_after(step, now);
                let allowed = rate * now.as_millis() as u64 / 1000;
                assert!(
                    bytes <= allowed + step,
                    "read_cost={read_cost_ms}ms: {bytes} bytes at {now:?} exceeds {allowed}+{step}"
                );
            }
            if read_cost_ms <= 250 {
                // Reads no slower than the rate: the pass takes bytes/rate.
                assert_eq!(now, Duration::from_secs(16), "read_cost={read_cost_ms}ms");
            } else {
                // A disk slower than the rate is never slowed further.
                assert_eq!(now, Duration::from_millis(64 * read_cost_ms));
            }
        }
    }

    /// The same through the real read loop: 4 MiB at 1 MiB/s takes 4 s of
    /// clock time on a fast disk, all of it slept.
    #[test]
    fn a_scrub_of_4_mib_at_1_mib_a_second_takes_4_seconds() {
        let dir = tempfile::tempdir().unwrap();
        write_generation(dir.path(), "7", 4 * MIB as usize);
        let clock = ManualClock::default();
        let mut pacer = ScrubPacer::new(MIB, clock.now());

        let verdict =
            scrub_sstable(dir.path(), "7", &mut pacer, &clock, &AtomicBool::new(false)).unwrap();

        assert!(matches!(verdict, ScrubVerdict::Verified { bytes, .. } if bytes == 4 * MIB));
        assert_eq!(clock.elapsed(), Duration::from_secs(4));
        assert_eq!(clock.slept(), Duration::from_secs(4));
        assert_eq!(clock.sleeps.lock().len(), 16, "one pause per 256 KiB step");
    }

    /// A disk slower than the configured rate: the scrub adds no pause.
    #[test]
    fn a_slow_disk_is_not_paused() {
        let dir = tempfile::tempdir().unwrap();
        write_generation(dir.path(), "7", 4 * MIB as usize);
        let clock = ManualClock::with_read_cost(Duration::from_millis(300));
        let mut pacer = ScrubPacer::new(MIB, clock.now());

        scrub_sstable(dir.path(), "7", &mut pacer, &clock, &AtomicBool::new(false)).unwrap();

        assert_eq!(clock.slept(), Duration::ZERO);
        assert_eq!(clock.elapsed(), Duration::from_millis(16 * 300));
    }
}

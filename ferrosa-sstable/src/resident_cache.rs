//! Application-owned immutable SSTable bytes, separate from the OS page cache.
//! Correctness: leased bytes remain immutable and charged until ownership ends.
//! Last revised: 2026-12-05.
//! Last changed: Start TDD for the shared resident byte budget and configuration.

#[cfg(test)]
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub(crate) mod arena;
pub(crate) mod chunks;
pub(crate) use chunks::ResidentCache;

mod aligned;
mod budget;
mod directory;
pub mod flight;
use budget::Budget;

/// The primitives the production flight table is built on. Always `std`:
/// enabling the `loom` feature (as `--all-features` does) must not change
/// what the cache runs on, or every caller outside a loom model panics.
mod flight_sync {
    pub(super) use std::sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Condvar, Mutex,
    };
}

/// A second build of the same flight-table source on `loom::sync`, for the
/// loom model in `tests/coalesce_loom.rs` only. Nothing in the crate uses it.
#[cfg(feature = "loom")]
#[doc(hidden)]
#[path = "resident_cache"] // nested paths resolve beside flight.rs
pub mod loom_model {
    mod flight_sync {
        pub(super) use loom::sync::{
            atomic::{AtomicBool, AtomicU64, Ordering},
            Arc, Condvar, Mutex,
        };
    }

    // Loading flight.rs a second time is the point: the same source, built
    // on loom primitives, so the model checks the code the cache runs.
    #[allow(clippy::duplicate_mod)]
    #[path = "flight.rs"]
    pub mod flight;
}
use budget::Reservation;

/// Microseconds a leading chunk miss waits for adjacent misses to join it.
pub const READ_COALESCE_WINDOW_MICROS_ENV: &str = "FERROSA_READ_COALESCE_WINDOW_MICROS";
/// Largest merged chunk read, bytes.
pub const READ_COALESCE_MAX_SPAN_BYTES_ENV: &str = "FERROSA_READ_COALESCE_MAX_SPAN_BYTES";
/// Largest run of unrequested bytes inside one merged read.
pub const READ_COALESCE_MAX_GAP_BYTES_ENV: &str = "FERROSA_READ_COALESCE_MAX_GAP_BYTES";
/// Most callers that may wait on one in-flight chunk load.
pub const READ_COALESCE_MAX_WAITERS_ENV: &str = "FERROSA_READ_COALESCE_MAX_WAITERS";
/// Chunks after a missed chunk that are loaded with it.
pub const READ_AHEAD_CHUNKS_ENV: &str = "FERROSA_READ_AHEAD_CHUNKS";

/// Process-wide chunk-load coalescing settings (t_2aa63e9e).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoalesceConfig {
    /// Default 0: a leading miss never waits, so a lone cold read is no
    /// slower; misses that arrive while it is being set up still merge.
    pub window_micros: u64,
    /// The merged-read buffer cap (memory bound). Default 0: no merging.
    /// Measured on the Mac (16 concurrent misses on adjacent 16 KiB chunks,
    /// 200 us device): merging at 256 KiB cut device reads per burst from 16
    /// to 13.2 but raised p99 from 409 us to 978 us, because the leader
    /// decodes and publishes the whole run before its last follower wakes.
    /// Single-flight (one load per chunk) is always on.
    pub max_span_bytes: usize,
    /// Unrequested bytes one merged read may cover between two requested
    /// chunks; they are published, never fetched twice. Default 0.
    pub max_gap_bytes: usize,
    /// Default 1024 callers per load; more read uncached, counted and logged.
    pub max_waiters: usize,
    /// Default 0 until measured; see the read-ahead evaluation.
    pub read_ahead_chunks: usize,
}

impl CoalesceConfig {
    pub const DEFAULT: Self = Self {
        window_micros: 0,
        max_span_bytes: 0,
        max_gap_bytes: 0,
        max_waiters: 1024,
        read_ahead_chunks: 0,
    };

    /// The settings from five optional values (`None` or blank: default).
    ///
    /// # Errors
    /// A value is set but malformed or out of range; the message names it.
    pub fn resolve(
        window: Option<&str>,
        span: Option<&str>,
        gap: Option<&str>,
        waiters: Option<&str>,
        read_ahead: Option<&str>,
    ) -> std::result::Result<Self, String> {
        use ferrosa_common::tunable::resolve_num_in;
        let d = Self::DEFAULT;
        let config = Self {
            window_micros: resolve_num_in(
                READ_COALESCE_WINDOW_MICROS_ENV,
                window,
                d.window_micros,
                0,
                10_000,
            )?,
            max_span_bytes: resolve_num_in(
                READ_COALESCE_MAX_SPAN_BYTES_ENV,
                span,
                d.max_span_bytes,
                0,
                64 * 1024 * 1024,
            )?,
            max_gap_bytes: resolve_num_in(
                READ_COALESCE_MAX_GAP_BYTES_ENV,
                gap,
                d.max_gap_bytes,
                0,
                64 * 1024 * 1024,
            )?,
            max_waiters: resolve_num_in(
                READ_COALESCE_MAX_WAITERS_ENV,
                waiters,
                d.max_waiters,
                1,
                1_000_000,
            )?,
            read_ahead_chunks: resolve_num_in(
                READ_AHEAD_CHUNKS_ENV,
                read_ahead,
                d.read_ahead_chunks,
                0,
                1024,
            )?,
        };
        if config.max_gap_bytes > config.max_span_bytes {
            return Err(format!(
                "{READ_COALESCE_MAX_GAP_BYTES_ENV} ({}) exceeds {READ_COALESCE_MAX_SPAN_BYTES_ENV} ({})",
                config.max_gap_bytes, config.max_span_bytes
            ));
        }
        Ok(config)
    }

    /// The settings from the process environment.
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn try_from_env() -> std::result::Result<Self, String> {
        use ferrosa_common::tunable::env_text;
        Self::resolve(
            env_text(READ_COALESCE_WINDOW_MICROS_ENV)?.as_deref(),
            env_text(READ_COALESCE_MAX_SPAN_BYTES_ENV)?.as_deref(),
            env_text(READ_COALESCE_MAX_GAP_BYTES_ENV)?.as_deref(),
            env_text(READ_COALESCE_MAX_WAITERS_ENV)?.as_deref(),
            env_text(READ_AHEAD_CHUNKS_ENV)?.as_deref(),
        )
    }

    pub(crate) fn per_reader(&self) -> chunks::Coalesce {
        chunks::Coalesce {
            window: std::time::Duration::from_micros(self.window_micros),
            max_span_bytes: self.max_span_bytes,
            max_gap_bytes: self.max_gap_bytes,
            read_ahead_chunks: self.read_ahead_chunks,
            warm: false,
        }
    }
}

/// The process-wide coalescing settings, read once.
///
/// # Panics
/// A setting is malformed and [`validate_coalesce_env`] was not checked at
/// startup; the message names it.
pub(crate) fn coalesce_config() -> CoalesceConfig {
    static CONFIG: std::sync::OnceLock<CoalesceConfig> = std::sync::OnceLock::new();
    *CONFIG.get_or_init(|| ferrosa_common::tunable::or_die(CoalesceConfig::try_from_env()))
}

/// Check the coalescing settings in the environment, once at startup.
///
/// # Errors
/// A setting is malformed; the message names it.
pub fn validate_coalesce_env() -> std::result::Result<(), String> {
    CoalesceConfig::try_from_env().map(|_| ())
}

/// Warm a newly written SSTable's data chunks before it serves reads.
pub const SSTABLE_WARM_ENV: &str = "FERROSA_SSTABLE_WARM";
/// Warming I/O cap, decoded MB/s.
pub const SSTABLE_WARM_RATE_MB_S_ENV: &str = "FERROSA_SSTABLE_WARM_RATE_MB_S";
/// Largest SSTable (decoded data bytes) that is warmed.
pub const SSTABLE_WARM_MAX_BYTES_ENV: &str = "FERROSA_SSTABLE_WARM_MAX_BYTES";
/// Longest one SSTable's warming may delay its publication.
pub const SSTABLE_WARM_MAX_MILLIS_ENV: &str = "FERROSA_SSTABLE_WARM_MAX_MILLIS";

/// Pre-publication warming of new SSTables (t_2aa63e9e step 4).
///
/// Chosen by measurement (`examples/read_ahead_eval.rs`, lab shape: 14 x
/// 128 MiB files, uniform 16 KiB chunk reads at 20k/s, page cache bypassed):
/// on the Linux lab host, warming at an 800 MB/s cap made a cold data set
/// fully resident in 3.4 s with miss p99 569 us, where point reads alone left
/// it 92.6% resident after 15 s and K-chunk read-ahead raised miss p99 to
/// 1.0-2.5 ms. Warming before publication goes further: the new file takes
/// no foreground misses at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WarmConfig {
    /// Default true.
    pub enabled: bool,
    /// Default 400 MB/s of decoded bytes; warming also pauses whenever a
    /// foreground miss is loading, so it never competes with reads.
    pub rate_bytes_per_sec: u64,
    /// Default 4 GiB. A bigger SSTable, or one bigger than the cache's free
    /// room, is not warmed (counted and logged), so warming never evicts.
    pub max_bytes: u64,
    /// Default 10 s: past it the SSTable is published partly warm (counted
    /// and logged).
    pub max_duration: std::time::Duration,
    /// One device read per run of this many bytes (1 MiB).
    pub span_bytes: usize,
}

impl WarmConfig {
    pub const DEFAULT: Self = Self {
        enabled: true,
        rate_bytes_per_sec: 400 * 1_000_000,
        max_bytes: 4 << 30,
        max_duration: std::time::Duration::from_secs(10),
        span_bytes: 1 << 20,
    };

    /// The settings from four optional values (`None` or blank: default).
    ///
    /// # Errors
    /// A value is set but malformed or out of range; the message names it.
    pub fn resolve(
        enabled: Option<&str>,
        rate_mb_s: Option<&str>,
        max_bytes: Option<&str>,
        max_millis: Option<&str>,
    ) -> std::result::Result<Self, String> {
        use ferrosa_common::tunable::{resolve_bool, resolve_num_in};
        let d = Self::DEFAULT;
        let rate_mb_s: u64 = resolve_num_in(
            SSTABLE_WARM_RATE_MB_S_ENV,
            rate_mb_s,
            d.rate_bytes_per_sec / 1_000_000,
            1,
            100_000,
        )?;
        let max_millis: u64 = resolve_num_in(
            SSTABLE_WARM_MAX_MILLIS_ENV,
            max_millis,
            d.max_duration.as_millis() as u64,
            1,
            600_000,
        )?;
        Ok(Self {
            enabled: resolve_bool(SSTABLE_WARM_ENV, enabled, d.enabled)?,
            rate_bytes_per_sec: rate_mb_s * 1_000_000,
            max_bytes: resolve_num_in(
                SSTABLE_WARM_MAX_BYTES_ENV,
                max_bytes,
                d.max_bytes,
                0,
                1 << 50,
            )?,
            max_duration: std::time::Duration::from_millis(max_millis),
            span_bytes: d.span_bytes,
        })
    }

    /// The settings from the process environment.
    ///
    /// # Errors
    /// See [`Self::resolve`].
    pub fn try_from_env() -> std::result::Result<Self, String> {
        use ferrosa_common::tunable::env_text;
        Self::resolve(
            env_text(SSTABLE_WARM_ENV)?.as_deref(),
            env_text(SSTABLE_WARM_RATE_MB_S_ENV)?.as_deref(),
            env_text(SSTABLE_WARM_MAX_BYTES_ENV)?.as_deref(),
            env_text(SSTABLE_WARM_MAX_MILLIS_ENV)?.as_deref(),
        )
    }
}

/// The process-wide warming settings, read once.
///
/// # Panics
/// A setting is malformed and [`validate_warm_env`] was not checked at
/// startup; the message names it.
pub fn warm_config() -> WarmConfig {
    static CONFIG: std::sync::OnceLock<WarmConfig> = std::sync::OnceLock::new();
    *CONFIG.get_or_init(|| ferrosa_common::tunable::or_die(WarmConfig::try_from_env()))
}

/// Check the warming settings in the environment, once at startup.
///
/// # Errors
/// A setting is malformed; the message names it.
pub fn validate_warm_env() -> std::result::Result<(), String> {
    WarmConfig::try_from_env().map(|_| ())
}

/// How one SSTable's warming ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WarmOutcome {
    /// Every chunk is resident.
    Complete,
    /// Warming is off, or the cache has no budget.
    Disabled,
    /// This file's chunks are not cached (no `CRC.db`, legacy cache mode).
    NotCacheable,
    /// Bigger than `max_bytes`: not warmed.
    TooLarge,
    /// Bigger than the cache's free room: not warmed, so nothing is evicted.
    NoRoom,
    /// `max_duration` passed: published partly warm.
    Deadline,
    /// The cache refused an admission mid-way.
    CacheFull,
    /// A read failed (the read path will report it again on use).
    Failed(String),
}

/// What one SSTable's warming did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WarmReport {
    pub chunks: usize,
    pub warmed_chunks: usize,
    pub bytes: u64,
    pub elapsed: std::time::Duration,
    pub outcome: WarmOutcome,
}

impl WarmReport {
    /// A report for warming that did not start.
    pub fn skipped(outcome: WarmOutcome) -> Self {
        Self {
            chunks: 0,
            warmed_chunks: 0,
            bytes: 0,
            elapsed: std::time::Duration::ZERO,
            outcome,
        }
    }
}

/// One process-wide payload budget, resolved against effective host/cgroup RAM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CacheConfig {
    pub(crate) bytes: u64,
}

impl CacheConfig {
    fn from_value(value: Option<&str>, effective_memory: u64) -> Result<Self, &'static str> {
        let bytes = match value {
            None => effective_memory / 2,
            Some(value) => value.parse::<u64>().map_err(|_| "expected a byte count")?,
        };
        if effective_memory > 0 && bytes > effective_memory {
            return Err("cache budget exceeds effective memory");
        }
        Ok(Self { bytes })
    }
}

static GLOBAL: std::sync::OnceLock<Result<Arc<ResidentCache>, String>> = std::sync::OnceLock::new();

pub(crate) fn global() -> ferrosa_common::Result<&'static Arc<ResidentCache>> {
    GLOBAL
        .get_or_init(|| {
            let value = match std::env::var("FERROSA_STORAGE_CACHE_BYTES") {
                Ok(value) => Some(value),
                Err(std::env::VarError::NotPresent) => None,
                Err(error) => return Err(error.to_string()),
            };
            let config = CacheConfig::from_value(
                value.as_deref(),
                crate::index_memory::effective_memory_bytes(),
            )
            .map_err(str::to_owned)?;
            let cache = ResidentCache::new(config.bytes).map_err(|error| error.to_string())?;
            tracing::info!(
                bytes = config.bytes,
                "immutable SSTable native data cache initialized"
            );
            Ok(cache)
        })
        .as_ref()
        .map_err(|error| {
            ferrosa_common::Error::InvalidFormat(format!("FERROSA_STORAGE_CACHE_BYTES: {error}"))
        })
}

/// Append process-wide native data-cache counters to the Prometheus scrape.
/// No cache or native arena is allocated by scraping an uninitialized cache.
pub fn render_data_cache_metrics(out: &mut String) {
    use std::fmt::Write;
    let Some(Ok(cache)) = GLOBAL.get() else {
        return;
    };
    let stats = cache.stats();
    for (name, value) in [
        ("capacity_bytes", stats.capacity_bytes),
        ("mapped_bytes", stats.mapped_bytes),
        ("used_bytes", stats.used_bytes),
        ("metadata_bytes", stats.metadata_bytes),
        ("cached_bytes", stats.cached_bytes),
        ("hits_total", stats.hits),
        ("compaction_hits_total", stats.compaction_hits),
        ("compaction_misses_total", stats.compaction_misses),
        (
            "compaction_hit_logical_bytes_total",
            stats.compaction_hit_bytes,
        ),
        ("misses_total", stats.misses),
        ("loads_total", stats.loads),
        ("loaded_bytes_total", stats.loaded_bytes),
        ("duplicate_loads_total", stats.duplicate_loads),
        ("duplicate_loaded_bytes_total", stats.duplicate_loaded_bytes),
        ("used_loaded_bytes_total", stats.used_loaded_bytes),
        ("unused_dropped_bytes_total", stats.unused_dropped_bytes),
        ("device_reads_total", stats.device_reads),
        ("coalesced_waits_total", stats.coalesced_waits),
        ("merged_reads_total", stats.merged_reads),
        ("merged_chunks_total", stats.merged_chunks),
        ("read_ahead_chunks_total", stats.read_ahead_chunks),
        ("waiter_overflows_total", stats.waiter_overflows),
        ("warmed_chunks_total", stats.warmed_chunks),
        ("warm_skipped_total", stats.warm_skipped),
        ("warm_incomplete_total", stats.warm_incomplete),
        ("evictions_total", stats.evictions),
        ("admission_refusals_total", stats.admission_refusals),
    ] {
        let kind = if name.ends_with("_total") {
            "counter"
        } else {
            "gauge"
        };
        let _=writeln!(out,"# TYPE ferrosa_sstable_data_cache_{name} {kind}\nferrosa_sstable_data_cache_{name} {value}");
    }
    let _ = writeln!(
        out,
        "# TYPE ferrosa_sstable_data_cache_load_seconds_total counter\n\
         ferrosa_sstable_data_cache_load_seconds_total {}",
        stats.load_nanos_total as f64 / 1e9
    );
}

/// Development probe of the process-wide cache implementation using an isolated budget.
#[cfg(feature = "test-support")]
pub struct ResidentCacheProbe {
    cache: Arc<ResidentCache>,
    handle: chunks::CacheHandle,
}
#[cfg(feature = "test-support")]
impl ResidentCacheProbe {
    /// Create an isolated native cache with the production admission policy.
    pub fn new(bytes: u64) -> std::io::Result<Self> {
        let cache = ResidentCache::new(bytes)?;
        let handle = cache.handle();
        Ok(Self { cache, handle })
    }
    /// Load a deterministic pattern directly into a native lease.
    pub fn load_pattern(
        &self,
        index: usize,
        len: usize,
        value: u8,
    ) -> ferrosa_common::Result<bool> {
        Ok(self
            .handle
            .load(index, len, |bytes| {
                bytes.fill(value);
                Ok(bytes.len())
            })?
            .is_some())
    }
    /// Load a chunk through the reader's coalescing path (`load_from`) with
    /// the configured coalescing, from a device that answers instantly.
    pub fn load_from_source(&self, index: usize, len: usize) -> ferrosa_common::Result<bool> {
        let source = probe::SleepSource::new(len, std::time::Duration::ZERO);
        Ok(self
            .handle
            .load_from(index, &source, coalesce_config().per_reader())?
            .is_some())
    }
    /// Inspect immutable bytes while the production read pin remains alive.
    pub fn with_hit(&self, index: usize, inspect: impl FnOnce(&[u8])) -> bool {
        match self.handle.get(index) {
            Some(bytes) => {
                inspect(bytes.as_ref());
                true
            }
            None => false,
        }
    }
    /// Native mapping charge includes retained reader pins and reusable slots.
    pub fn mapped_bytes(&self) -> u64 {
        self.cache.stats().mapped_bytes
    }
    /// One thread per entry of `keys` misses at once through the closure
    /// load path; each device read sleeps `device`. Returns the device reads
    /// and every caller's latency.
    pub fn concurrent_misses(
        &self,
        keys: &[usize],
        len: usize,
        device: std::time::Duration,
    ) -> (u64, Vec<std::time::Duration>) {
        let reads = std::sync::atomic::AtomicU64::new(0);
        let barrier = std::sync::Barrier::new(keys.len());
        let latencies = std::thread::scope(|scope| {
            let joins: Vec<_> = keys
                .iter()
                .map(|&key| {
                    let (reads, barrier, handle) = (&reads, &barrier, &self.handle);
                    scope.spawn(move || {
                        barrier.wait();
                        let start = std::time::Instant::now();
                        let loaded = handle
                            .load(key, len, |bytes| {
                                reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                // Simulated device latency (bench probe only).
                                #[allow(clippy::disallowed_methods)]
                                std::thread::sleep(device);
                                bytes.fill(key as u8);
                                Ok(bytes.len())
                            })
                            .expect("probe load");
                        assert!(loaded.is_some(), "probe load refused admission");
                        start.elapsed()
                    })
                })
                .collect();
            joins
                .into_iter()
                .map(|j| j.join().expect("probe thread"))
                .collect()
        });
        (reads.into_inner(), latencies)
    }
    /// As [`Self::concurrent_misses`], through the coalescing path a reader
    /// uses (`load_from`), with merging of adjacent misses inside `window`.
    pub fn concurrent_misses_coalesced(
        &self,
        keys: &[usize],
        len: usize,
        device: std::time::Duration,
        window: std::time::Duration,
    ) -> (u64, Vec<std::time::Duration>) {
        let source = probe::SleepSource::new(len, device);
        let coalesce = chunks::Coalesce {
            window,
            max_span_bytes: 16 * len,
            max_gap_bytes: 2 * len,
            read_ahead_chunks: 0,
            warm: false,
        };
        let barrier = std::sync::Barrier::new(keys.len());
        let latencies = std::thread::scope(|scope| {
            let joins: Vec<_> = keys
                .iter()
                .map(|&key| {
                    let (source, barrier, handle) = (&source, &barrier, &self.handle);
                    scope.spawn(move || {
                        barrier.wait();
                        let start = std::time::Instant::now();
                        let loaded = handle.load_from(key, source, coalesce).expect("probe load");
                        assert!(loaded.is_some(), "probe load refused admission");
                        start.elapsed()
                    })
                })
                .collect();
            joins
                .into_iter()
                .map(|j| j.join().expect("probe thread"))
                .collect()
        });
        (source.reads(), latencies)
    }
}

#[cfg(feature = "test-support")]
mod probe {
    use super::chunks::ChunkSource;
    use ferrosa_common::Result;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    /// A "device" of unbounded fixed-size chunks whose every read sleeps.
    pub(super) struct SleepSource {
        len: usize,
        device: Duration,
        reads: AtomicU64,
    }
    impl SleepSource {
        pub(super) fn new(len: usize, device: Duration) -> Self {
            Self {
                len,
                device,
                reads: AtomicU64::new(0),
            }
        }
        pub(super) fn reads(&self) -> u64 {
            self.reads.load(Ordering::Relaxed)
        }
    }
    impl ChunkSource for SleepSource {
        fn chunk_count(&self) -> usize {
            usize::MAX / self.len
        }
        fn decoded_len(&self, _chunk: usize) -> usize {
            self.len
        }
        fn extent(&self, chunk: usize) -> Result<(u64, usize)> {
            Ok(((chunk * self.len) as u64, self.len))
        }
        fn read_span(&self, offset: u64, buf: &mut [u8]) -> Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            // Simulated device latency (bench probe only).
            #[allow(clippy::disallowed_methods)]
            std::thread::sleep(self.device);
            buf.fill((offset / self.len as u64) as u8);
            Ok(())
        }
        fn decode(&self, _chunk: usize, raw: &[u8], out: &mut [u8]) -> Result<usize> {
            out[..raw.len()].copy_from_slice(raw);
            Ok(raw.len())
        }
        fn load_one(&self, chunk: usize, out: &mut [u8]) -> Result<usize> {
            self.read_span((chunk * self.len) as u64, out)?;
            Ok(out.len())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesce_settings_default_to_single_flight_and_refuse_bad_values() {
        let d = CoalesceConfig::resolve(None, None, None, None, None).unwrap();
        assert_eq!(d, CoalesceConfig::DEFAULT);
        assert_eq!(d.per_reader().limits_for_test(16 * 1024).max_span_chunks, 1);
        let set = CoalesceConfig::resolve(
            Some("50"),
            Some("131072"),
            Some("16384"),
            Some("8"),
            Some("4"),
        )
        .unwrap();
        assert_eq!(
            set,
            CoalesceConfig {
                window_micros: 50,
                max_span_bytes: 131_072,
                max_gap_bytes: 16_384,
                max_waiters: 8,
                read_ahead_chunks: 4,
            }
        );
        for (args, name) in [
            (
                [Some("x"), None, None, None, None],
                READ_COALESCE_WINDOW_MICROS_ENV,
            ),
            (
                [Some("10001"), None, None, None, None],
                READ_COALESCE_WINDOW_MICROS_ENV,
            ),
            (
                [None, Some("-1"), None, None, None],
                READ_COALESCE_MAX_SPAN_BYTES_ENV,
            ),
            (
                [None, None, Some("4096"), None, None],
                READ_COALESCE_MAX_GAP_BYTES_ENV,
            ),
            (
                [None, None, None, Some("0"), None],
                READ_COALESCE_MAX_WAITERS_ENV,
            ),
            (
                [None, None, None, None, Some("1025")],
                READ_AHEAD_CHUNKS_ENV,
            ),
        ] {
            let error = CoalesceConfig::resolve(args[0], args[1], args[2], args[3], args[4])
                .expect_err("malformed coalescing setting accepted");
            assert!(error.contains(name), "{error} does not name {name}");
        }
    }

    #[test]
    fn resident_budget_charges_until_the_owner_releases() {
        let budget = Budget::new(16);
        let held = budget.reserve(16).expect("initial bounded reservation");
        assert_eq!(budget.used.load(Ordering::Acquire), 16);
        assert!(budget.reserve(1).is_none());
        drop(held);
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
        assert!(budget.reserve(16).is_some());
    }

    #[test]
    fn resident_budget_concurrent_admission_never_overcommits() {
        let budget = Budget::new(128);
        let barrier = std::sync::Barrier::new(5);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                let budget = Arc::clone(&budget);
                let barrier = &barrier;
                scope.spawn(move || {
                    let reservation = budget.reserve(64);
                    barrier.wait();
                    barrier.wait();
                    drop(reservation);
                });
            }
            barrier.wait();
            let reserved = budget.used.load(Ordering::Acquire);
            barrier.wait(); // Release workers even when the RED assertion fails.
            assert_eq!(reserved, 128);
        });
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
    }

    #[test]
    fn resident_budget_rejects_oversize_without_overflow() {
        let budget = Budget::new(16);
        assert!(budget.reserve(17).is_none());
        assert!(budget.reserve(u64::MAX).is_none());
        assert_eq!(budget.used.load(Ordering::Acquire), 0);
        assert!(Budget::new(0).reserve(1).is_none());
    }

    #[test]
    fn resident_cache_defaults_to_half_effective_memory() {
        assert_eq!(CacheConfig::from_value(None, 1024).unwrap().bytes, 512);
        assert_eq!(CacheConfig::from_value(None, 1025).unwrap().bytes, 512);
        assert_eq!(CacheConfig::from_value(None, 0).unwrap().bytes, 0);
    }

    #[test]
    fn resident_cache_explicit_byte_override_and_disable() {
        assert_eq!(
            CacheConfig::from_value(Some("768"), 1024).unwrap().bytes,
            768
        );
        assert_eq!(CacheConfig::from_value(Some("0"), 1024).unwrap().bytes, 0);
    }

    #[test]
    fn resident_cache_rejects_invalid_or_impossible_override() {
        for value in ["", "-1", "2GiB", "18446744073709551616", "1025"] {
            assert!(
                CacheConfig::from_value(Some(value), 1024).is_err(),
                "{value}"
            );
        }
    }
}

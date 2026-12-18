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

//! Bounded process-wide runtime tuning for storage flush and compaction work.
//!
//! Values are parsed once, on first use. Every setting has a finite supported
//! range so raising a throughput limit cannot silently create unbounded queues,
//! thread pools, or compaction fan-in. Invalid and non-Unicode values are logged
//! at ERROR and fall back to the documented default.

//! Last revised: 2026-12-05. Last changed: Retain verified pages and prefer buffered compaction through a tunable shared OS cache.
use std::env;
use std::sync::OnceLock;

const DEFAULT_MAX_AUTOMATIC_FLUSHES_PER_POLL: usize = 8;
const DEFAULT_MAX_COMPACTION_INPUTS_PER_TASK: usize = 64;
const DEFAULT_MAX_SCHEDULED_TABLES_PER_POLL: usize = 8;
const DEFAULT_MAINTENANCE_DRAIN_BATCH: usize = 8;
const DEFAULT_MAX_AGE_FLUSH_FLOOR_BYTES: u64 = 16 * 1024 * 1024;
const DEFAULT_PER_COMPACTION_MEM_BUDGET_BYTES: u64 = 256 * 1024 * 1024;
const DEFAULT_MAX_AUTO_COMPACTION_PARALLELISM: usize = 8;
const DEFAULT_MAX_FLUSH_PARALLELISM: usize = 64;
const DEFAULT_DIGEST_READ_CHUNK_BYTES: usize = 1 << 20;
const DEFAULT_TASK_QUEUE_CAPACITY_PER_WORKER: usize = 1;
const DEFAULT_RESULT_QUEUE_CAPACITY_PER_WORKER: usize = 2;

/// Pipeline saturation (in-flight tasks / merge capacity) at which the planner
/// stops starting new planning rounds. `1.0` means "only when the pipeline is
/// completely full", which is the safe default: an idle or lightly loaded node
/// is never gated. Lowering it defers planning earlier, trading compaction
/// aggressiveness for a short maintenance tick. `0.0` disables the gate.
const DEFAULT_COMPACTION_BACKPRESSURE_PRESSURE: f64 = 1.0;
/// Upper bound is exactly `1.0`: a value above it could never be reached and
/// would silently disable compaction planning altogether.
const MAX_COMPACTION_BACKPRESSURE_PRESSURE: f64 = 1.0;

// Practical upper bounds keep accepted operator overrides away from channel
// allocation failure, pathological maintenance batches, and excessive worker
// creation. They remain substantially above the defaults for larger hosts.
const MAX_AUTOMATIC_FLUSHES_PER_POLL: usize = 1024;
const MAX_COMPACTION_INPUTS_PER_TASK: usize = 256;
const MAX_SCHEDULED_TABLES_PER_POLL: usize = 1024;
const MAX_MAINTENANCE_DRAIN_BATCH: usize = 1024;
const MAX_AGE_FLUSH_FLOOR_BYTES: u64 = 1 << 40; // 1 TiB
const MAX_PER_COMPACTION_MEM_BUDGET_BYTES: u64 = 1 << 40; // 1 TiB
const MAX_AUTO_COMPACTION_PARALLELISM: usize = 64;
const MAX_FLUSH_PARALLELISM: usize = 256;
const MAX_DIGEST_READ_CHUNK_BYTES: usize = 64 * 1024 * 1024; // 64 MiB
const MAX_TASK_QUEUE_CAPACITY_PER_WORKER: usize = 32;
const MAX_RESULT_QUEUE_CAPACITY_PER_WORKER: usize = 32;

/// SSTable compression codec applied when a table schema does not select one
/// and `FERROSA_SSTABLE_COMPRESSION` is unset. Historical behaviour: LZ4.
const DEFAULT_SSTABLE_COMPRESSION_KIND: SstableCompressionKind = SstableCompressionKind::Lz4;
/// Zstd level used when zstd is selected and no level is configured. Matches
/// the level `compression_from_schema` previously hardcoded.
const DEFAULT_SSTABLE_ZSTD_LEVEL: i32 = 3;
/// Zstd's own supported level range (`ZSTD_minCLevel`..`ZSTD_maxCLevel`). Values
/// outside it are rejected rather than clamped, so an operator typo cannot
/// silently pick a different ratio.
const MIN_SSTABLE_ZSTD_LEVEL: i32 = -7;
const MAX_SSTABLE_ZSTD_LEVEL: i32 = 22;

/// Validated knobs that affect flush/compaction throughput and bounded memory.
#[derive(Debug, Clone)]
pub(crate) struct StorageRuntimeTuning {
    pub max_automatic_flushes_per_poll: usize,
    pub max_compaction_inputs_per_task: usize,
    pub max_scheduled_tables_per_poll: usize,
    pub max_results_per_maintenance_poll: usize,
    pub max_age_flush_floor_bytes: u64,
    pub per_compaction_mem_budget_bytes: u64,
    pub max_auto_compaction_parallelism: usize,
    pub max_flush_parallelism: usize,
    pub digest_read_chunk_bytes: usize,
    /// Keep verified SSTable pages available to buffered readers.
    pub page_cache_enabled: bool,
    /// Compaction pipeline depth and the planner backpressure threshold.
    pub compaction_pipeline: CompactionPipelineTuning,
    /// SSTable compression codec/level applied when a table schema does not
    /// select one. External knob for a host whose CPU/IOPS balance differs from
    /// the built-in LZ4 default — compress harder where CPU is plentiful and
    /// bandwidth is not (`FERROSA_SSTABLE_COMPRESSION`, `FERROSA_SSTABLE_ZSTD_LEVEL`).
    pub sstable_compression: SstableCompressionTuning,
    /// Data file format for a table whose schema does not name one
    /// (`FERROSA_SSTABLE_FORMAT`, `[storage] sstable_format`): `bti`, the
    /// default, or `fnf`.
    pub sstable_format: ferrosa_sstable::fnf::SstableFormat,
    /// Build each new skiplist memtable with the hash point index
    /// ([`MEMTABLE_POINT_INDEX_ENV`], `[storage] memtable_point_index`).
    /// Read when a memtable is created, so a live memtable never changes mode.
    pub memtable_point_index: bool,
    /// Clustered rows a memtable partition holds as a sorted `Vec` before it
    /// converts to the row trie ([`MEMTABLE_SMALL_PARTITION_ROWS_ENV`],
    /// `[storage] memtable_small_partition_rows`). Read when a memtable is
    /// created.
    pub memtable_small_partition_rows: usize,
}

/// `FERROSA_MEMTABLE_SMALL_PARTITION_ROWS` (TOML `[storage]
/// memtable_small_partition_rows`): clustered rows a memtable partition holds
/// as a sorted `Vec`, whose whole-partition reads share the stored partition,
/// before it converts to the row trie, whose writes cost the same at any size
/// (`memtable::mem_partition`). Default
/// [`crate::memtable::DEFAULT_SMALL_PARTITION_ROWS`]; `0` keeps every
/// partition in the trie; the accepted values are
/// [`crate::memtable::SMALL_PARTITION_ROWS_RANGE`].
/// A malformed or out-of-range value is an error naming the variable.
pub(crate) const MEMTABLE_SMALL_PARTITION_ROWS_ENV: &str = "FERROSA_MEMTABLE_SMALL_PARTITION_ROWS";

/// `FERROSA_MEMTABLE_POINT_INDEX` (TOML `[storage] memtable_point_index`):
/// build each new skiplist memtable with the token-keyed point index beside
/// the skiplist (`memtable::point_index`). Off by default: it speeds point
/// writes to existing partitions and point reads, and slows new-partition
/// writes and scans (measured in `benches/memtable_put.rs`, see the crate
/// README).
pub(crate) const MEMTABLE_POINT_INDEX_ENV: &str = "FERROSA_MEMTABLE_POINT_INDEX";

/// Resolve [`MEMTABLE_POINT_INDEX_ENV`]: unset or blank is off;
/// `1/true/on/yes` and `0/false/off/no` are accepted; anything else is an
/// error naming the variable.
///
/// # Errors
/// The value is not a recognised boolean.
pub(crate) fn resolve_memtable_point_index(raw: Option<&str>) -> Result<bool, String> {
    ferrosa_common::tunable::resolve_bool(MEMTABLE_POINT_INDEX_ENV, raw, false)
}

/// SSTable compression defaults applied when a table schema does not select a
/// codec or a zstd level.
///
/// This small value is copied when applying the codec settings to a new writer;
/// the containing runtime configuration is shared by reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SstableCompressionTuning {
    pub kind: SstableCompressionKind,
    pub zstd_level: i32,
}

/// Codec selected by `FERROSA_SSTABLE_COMPRESSION` when a table schema does not
/// name one.
///
/// Deliberately carries **no** level: the zstd level comes from
/// [`SstableCompressionTuning::zstd_level`], so one setting cannot embed a level
/// the other setting cannot override.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SstableCompressionKind {
    None,
    Lz4,
    Zstd,
}

/// Compaction pipeline queue depths and the planner backpressure threshold.
///
/// This small value carries the worker-pool settings together; the containing
/// runtime configuration is shared by reference.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CompactionPipelineTuning {
    pub task_queue_capacity_per_worker: usize,
    pub result_queue_capacity_per_worker: usize,
    /// Planner backpressure threshold in `0.0..=1.0`; see the DEFAULT const.
    pub backpressure_pressure: f64,
}

static TUNING: OnceLock<StorageRuntimeTuning> = OnceLock::new();

fn parse_page_cache_value(value: Option<&str>) -> Result<bool, &'static str> {
    match value {
        None | Some("1" | "true" | "on" | "yes") => Ok(true),
        Some("0" | "false" | "off" | "no") => Ok(false),
        Some(_) => Err("expected 1/true/on/yes or 0/false/off/no"),
    }
}

impl StorageRuntimeTuning {
    /// The settings from the environment. A flush or compaction knob that is
    /// set but malformed is an error naming the variable; the page-cache and
    /// compression selectors keep their documented log-and-default handling.
    pub(crate) fn try_from_env() -> Result<Self, String> {
        let defaults = Self::default();
        Ok(Self {
            page_cache_enabled: match env::var("FERROSA_STORAGE_PAGE_CACHE") {
                Ok(value) => parse_page_cache_value(Some(&value)),
                Err(env::VarError::NotPresent) => parse_page_cache_value(None),
                Err(env::VarError::NotUnicode(_)) => Err("value is not Unicode"),
            }
            .unwrap_or_else(|error| {
                tracing::error!(error, "invalid FERROSA_STORAGE_PAGE_CACHE; using default");
                defaults.page_cache_enabled
            }),
            max_automatic_flushes_per_poll: read_usize(
                "FERROSA_MAX_AUTOMATIC_FLUSHES_PER_POLL",
                defaults.max_automatic_flushes_per_poll,
                1,
                MAX_AUTOMATIC_FLUSHES_PER_POLL,
            )?,
            max_compaction_inputs_per_task: read_usize(
                "FERROSA_MAX_COMPACTION_INPUTS_PER_TASK",
                defaults.max_compaction_inputs_per_task,
                2,
                MAX_COMPACTION_INPUTS_PER_TASK,
            )?,
            max_scheduled_tables_per_poll: read_usize(
                "FERROSA_MAX_SCHEDULED_TABLES_PER_POLL",
                defaults.max_scheduled_tables_per_poll,
                1,
                MAX_SCHEDULED_TABLES_PER_POLL,
            )?,
            max_results_per_maintenance_poll: read_usize(
                "FERROSA_MAX_RESULTS_PER_MAINTENANCE_POLL",
                defaults.max_results_per_maintenance_poll,
                1,
                MAX_MAINTENANCE_DRAIN_BATCH,
            )?,
            max_age_flush_floor_bytes: read_u64(
                "FERROSA_MAX_AGE_FLUSH_FLOOR_BYTES",
                defaults.max_age_flush_floor_bytes,
                1,
                MAX_AGE_FLUSH_FLOOR_BYTES,
            )?,
            per_compaction_mem_budget_bytes: read_u64(
                "FERROSA_PER_COMPACTION_MEM_BUDGET_BYTES",
                defaults.per_compaction_mem_budget_bytes,
                1,
                MAX_PER_COMPACTION_MEM_BUDGET_BYTES,
            )?,
            max_auto_compaction_parallelism: read_usize(
                "FERROSA_MAX_AUTO_COMPACTION_PARALLELISM",
                defaults.max_auto_compaction_parallelism,
                1,
                MAX_AUTO_COMPACTION_PARALLELISM,
            )?,
            max_flush_parallelism: read_usize(
                "FERROSA_MAX_FLUSH_PARALLELISM",
                defaults.max_flush_parallelism,
                1,
                MAX_FLUSH_PARALLELISM,
            )?,
            digest_read_chunk_bytes: read_usize(
                "FERROSA_DIGEST_READ_CHUNK_BYTES",
                defaults.digest_read_chunk_bytes,
                1,
                MAX_DIGEST_READ_CHUNK_BYTES,
            )?,
            compaction_pipeline: CompactionPipelineTuning {
                task_queue_capacity_per_worker: read_usize(
                    "FERROSA_COMPACTION_TASK_QUEUE_CAPACITY_PER_WORKER",
                    defaults.compaction_pipeline.task_queue_capacity_per_worker,
                    1,
                    MAX_TASK_QUEUE_CAPACITY_PER_WORKER,
                )?,
                result_queue_capacity_per_worker: read_usize(
                    "FERROSA_COMPACTION_RESULT_QUEUE_CAPACITY_PER_WORKER",
                    defaults
                        .compaction_pipeline
                        .result_queue_capacity_per_worker,
                    1,
                    MAX_RESULT_QUEUE_CAPACITY_PER_WORKER,
                )?,
                backpressure_pressure: read_f64(
                    "FERROSA_COMPACTION_BACKPRESSURE_PRESSURE",
                    defaults.compaction_pipeline.backpressure_pressure,
                    0.0,
                    MAX_COMPACTION_BACKPRESSURE_PRESSURE,
                )?,
            },
            sstable_compression: SstableCompressionTuning {
                kind: parse_sstable_compression_env(
                    "FERROSA_SSTABLE_COMPRESSION",
                    env::var("FERROSA_SSTABLE_COMPRESSION"),
                    defaults.sstable_compression.kind,
                ),
                zstd_level: parse_i32_env(
                    "FERROSA_SSTABLE_ZSTD_LEVEL",
                    env::var("FERROSA_SSTABLE_ZSTD_LEVEL"),
                    defaults.sstable_compression.zstd_level,
                    MIN_SSTABLE_ZSTD_LEVEL,
                    MAX_SSTABLE_ZSTD_LEVEL,
                ),
            },
            sstable_format: parse_sstable_format_env(
                "FERROSA_SSTABLE_FORMAT",
                env::var("FERROSA_SSTABLE_FORMAT"),
                defaults.sstable_format,
            )?,
            memtable_point_index: resolve_memtable_point_index(
                ferrosa_common::tunable::env_text(MEMTABLE_POINT_INDEX_ENV)?.as_deref(),
            )?,
            memtable_small_partition_rows: read_usize(
                MEMTABLE_SMALL_PARTITION_ROWS_ENV,
                defaults.memtable_small_partition_rows,
                *crate::memtable::SMALL_PARTITION_ROWS_RANGE.start(),
                *crate::memtable::SMALL_PARTITION_ROWS_RANGE.end(),
            )?,
        })
    }
}

impl Default for StorageRuntimeTuning {
    fn default() -> Self {
        Self {
            page_cache_enabled: true,
            max_automatic_flushes_per_poll: DEFAULT_MAX_AUTOMATIC_FLUSHES_PER_POLL,
            max_compaction_inputs_per_task: DEFAULT_MAX_COMPACTION_INPUTS_PER_TASK,
            max_scheduled_tables_per_poll: DEFAULT_MAX_SCHEDULED_TABLES_PER_POLL,
            max_results_per_maintenance_poll: DEFAULT_MAINTENANCE_DRAIN_BATCH,
            max_age_flush_floor_bytes: DEFAULT_MAX_AGE_FLUSH_FLOOR_BYTES,
            per_compaction_mem_budget_bytes: DEFAULT_PER_COMPACTION_MEM_BUDGET_BYTES,
            max_auto_compaction_parallelism: DEFAULT_MAX_AUTO_COMPACTION_PARALLELISM,
            max_flush_parallelism: DEFAULT_MAX_FLUSH_PARALLELISM,
            digest_read_chunk_bytes: DEFAULT_DIGEST_READ_CHUNK_BYTES,
            compaction_pipeline: CompactionPipelineTuning {
                task_queue_capacity_per_worker: DEFAULT_TASK_QUEUE_CAPACITY_PER_WORKER,
                result_queue_capacity_per_worker: DEFAULT_RESULT_QUEUE_CAPACITY_PER_WORKER,
                backpressure_pressure: DEFAULT_COMPACTION_BACKPRESSURE_PRESSURE,
            },
            sstable_compression: SstableCompressionTuning {
                kind: DEFAULT_SSTABLE_COMPRESSION_KIND,
                zstd_level: DEFAULT_SSTABLE_ZSTD_LEVEL,
            },
            sstable_format: ferrosa_sstable::fnf::SstableFormat::Bti,
            memtable_point_index: false,
            memtable_small_partition_rows: crate::memtable::DEFAULT_SMALL_PARTITION_ROWS,
        }
    }
}

/// Return the process-wide settings, parsing the environment only once.
pub(crate) fn storage_runtime_tuning() -> &'static StorageRuntimeTuning {
    TUNING.get_or_init(|| ferrosa_common::tunable::or_die(StorageRuntimeTuning::try_from_env()))
}

/// Check every flush and compaction setting in the environment. Called once at
/// startup so a typo is a clean error rather than a panic on first use.
///
/// # Errors
/// A variable is malformed or out of range; the message names it.
pub fn validate_env() -> Result<(), String> {
    let tuning = StorageRuntimeTuning::try_from_env()?;
    let cap = tuning.max_auto_compaction_parallelism;
    for name in [
        "FERROSA_COMPACTION_WORKERS",
        "FERROSA_MAX_CONCURRENT_COMPACTIONS",
    ] {
        read_usize(name, 1, 1, cap)?;
    }
    crate::compaction::strategy::CompactionConfig::try_from_env(std::path::PathBuf::new())
        .map(|_| ())?;
    crate::commitlog::config::CommitLogFormat::from_env()?;
    crate::commitlog::segment_v2::V2Tunables::try_from_env()?;
    ferrosa_common::tunable::read_num_in("FERROSA_FLUSH_THRESHOLD_BYTES", 0u64, 0, u64::MAX)?;
    ferrosa_common::tunable::read_num_in("FERROSA_FLUSH_MAX_AGE_SECS", 0u64, 0, u64::MAX)?;
    let host = std::thread::available_parallelism().map_or(4, |n| n.get());
    parse_usize_env(
        "FERROSA_FLUSH_PARALLELISM",
        env::var("FERROSA_FLUSH_PARALLELISM"),
        host,
        1,
        MAX_FLUSH_PARALLELISM,
    )?;
    // Publication, scrub and upload-retention settings: a malformed value
    // stops the node here rather than at the first flush or sync.
    let readback = crate::flush::resolve_publish_readback(
        ferrosa_common::tunable::env_text(crate::flush::PUBLISH_READBACK_ENV)?.as_deref(),
    )?;
    // The compaction output decode runs inside the read-back pass. Asking
    // for it while read-back is off does nothing, so say so once at startup.
    let decode_asked = ferrosa_common::tunable::env_text("FERROSA_COMPACTION_VERIFY_OUTPUT")?
        .is_some_and(|raw| {
            matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "on" | "yes"
            )
        });
    if decode_asked && !readback {
        tracing::warn!(
            "FERROSA_COMPACTION_VERIFY_OUTPUT is set but {} is off: compaction outputs are \
             published without a read-back, so the output decode does not run",
            crate::flush::PUBLISH_READBACK_ENV
        );
    }
    crate::scrub::ScrubConfig::from_env()?;
    crate::upload_release::RetentionConfig::from_env()?;
    Ok(())
}

/// Read a bounded count. A set-but-malformed or out-of-range value is an
/// error naming the variable, never the default; unset or blank is the default.
pub(crate) fn read_usize(
    name: &str,
    default: usize,
    min: usize,
    max: usize,
) -> Result<usize, String> {
    parse_usize_env(name, env::var(name), default, min, max)
}

fn read_u64(name: &str, default: u64, min: u64, max: u64) -> Result<u64, String> {
    parse_u64_env(name, env::var(name), default, min, max)
}

/// Resolve one environment read into a number in `min..=max`.
fn parse_bounded_env<T>(
    name: &str,
    value: Result<String, env::VarError>,
    default: T,
    min: T,
    max: T,
) -> Result<T, String>
where
    T: std::str::FromStr + PartialOrd + std::fmt::Display + Copy,
    T::Err: std::fmt::Display,
{
    match value {
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid Unicode")),
        Ok(raw) => ferrosa_common::tunable::resolve_num_in(name, Some(&raw), default, min, max),
    }
}

pub(crate) fn parse_usize_env(
    name: &str,
    value: Result<String, env::VarError>,
    default: usize,
    min: usize,
    max: usize,
) -> Result<usize, String> {
    parse_bounded_env(name, value, default, min, max)
}

fn parse_u64_env(
    name: &str,
    value: Result<String, env::VarError>,
    default: u64,
    min: u64,
    max: u64,
) -> Result<u64, String> {
    parse_bounded_env(name, value, default, min, max)
}

fn read_f64(name: &str, default: f64, min: f64, max: f64) -> Result<f64, String> {
    parse_f64_env(name, env::var(name), default, min, max)
}

fn parse_f64_env(
    name: &str,
    value: Result<String, env::VarError>,
    default: f64,
    min: f64,
    max: f64,
) -> Result<f64, String> {
    let parsed = parse_bounded_env(name, value, default, min, max)?;
    // `parse::<f64>` accepts `NaN`, which would compare false against every
    // threshold and silently disable the gate; reject non-finite values.
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        Err(format!("{name} = {parsed} is not a finite number"))
    }
}

fn parse_i32_env(
    name: &str,
    value: Result<String, env::VarError>,
    default: i32,
    min: i32,
    max: i32,
) -> i32 {
    match value {
        Err(env::VarError::NotPresent) => default,
        Err(error @ env::VarError::NotUnicode(_)) => {
            tracing::error!(setting = name, %error, default, "invalid storage runtime setting; using default");
            default
        }
        Ok(raw) => match raw.trim().parse::<i32>() {
            Ok(parsed) if (min..=max).contains(&parsed) => parsed,
            _ => {
                tracing::error!(setting = name, value = %raw, min, max, default, "invalid storage runtime setting; using default");
                default
            }
        },
    }
}

/// Parse the default SSTable codec selector.
///
/// The data file format a setting names. Unset or empty keeps `default`; a
/// value that is neither `bti` nor `fnf` is an error naming the setting, so a
/// typo cannot leave a node writing a format its operator did not choose.
fn parse_sstable_format_env(
    name: &str,
    value: Result<String, env::VarError>,
    default: ferrosa_sstable::fnf::SstableFormat,
) -> Result<ferrosa_sstable::fnf::SstableFormat, String> {
    match value {
        Err(env::VarError::NotPresent) => Ok(default),
        Err(env::VarError::NotUnicode(_)) => Err(format!("{name} is not valid Unicode")),
        Ok(raw) if raw.trim().is_empty() => Ok(default),
        Ok(raw) => ferrosa_sstable::fnf::SstableFormat::parse(&raw).ok_or_else(|| {
            format!("{name}={raw:?} is not a data file format; expected bti or fnf")
        }),
    }
}

/// A value that is *set but empty* is treated as unset and falls back to
/// `default`: `fly machine update --env KEY=` is the only way to clear a Fly
/// variable, so rejecting the empty string would make the knob impossible to
/// remove once set. Only genuinely unrecognized values are rejected loudly.
fn parse_sstable_compression_env(
    name: &str,
    value: Result<String, env::VarError>,
    default: SstableCompressionKind,
) -> SstableCompressionKind {
    match value {
        Err(env::VarError::NotPresent) => default,
        Err(error @ env::VarError::NotUnicode(_)) => {
            tracing::error!(setting = name, %error, "invalid storage runtime setting; using default");
            default
        }
        Ok(raw) => {
            let raw = raw.trim();
            if raw.is_empty() {
                return default;
            }
            match raw.to_ascii_lowercase().as_str() {
                "lz4" => SstableCompressionKind::Lz4,
                "zstd" => SstableCompressionKind::Zstd,
                "none" | "off" | "uncompressed" => SstableCompressionKind::None,
                _ => {
                    tracing::error!(
                        setting = name,
                        value = %raw,
                        "invalid storage runtime setting; expected lz4|zstd|none; using default"
                    );
                    default
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn page_cache_defaults_retain_verified_pages() {
        assert!(super::StorageRuntimeTuning::default().page_cache_enabled);
    }

    #[test]
    fn page_cache_configuration_supports_explicit_opt_out_and_rejects_typos() {
        for value in [None, Some("1"), Some("true"), Some("on"), Some("yes")] {
            assert_eq!(super::parse_page_cache_value(value), Ok(true));
        }
        for value in ["0", "false", "off", "no"] {
            assert_eq!(super::parse_page_cache_value(Some(value)), Ok(false));
        }
        assert!(super::parse_page_cache_value(Some("tru")).is_err());
        assert!(super::parse_page_cache_value(Some("")).is_err());
    }
    use super::*;
    use std::ffi::OsString;

    #[test]
    fn usize_settings_use_defaults_when_absent_and_accept_bounded_overrides() {
        assert_eq!(
            parse_usize_env("TEST", Err(env::VarError::NotPresent), 8, 1, 64),
            Ok(8)
        );
        assert_eq!(parse_usize_env("TEST", Ok(" 32 ".into()), 8, 1, 64), Ok(32));
        assert_eq!(parse_usize_env("TEST", Ok("".into()), 8, 1, 64), Ok(8));
    }

    #[test]
    fn usize_settings_reject_invalid_and_too_low_values_naming_the_variable() {
        for raw in ["nope", "0", "18446744073709551616"] {
            let err =
                parse_usize_env("FERROSA_TEST", Ok(raw.into()), 8, 1, usize::MAX).unwrap_err();
            assert!(err.contains("FERROSA_TEST"), "{raw}: {err}");
        }
    }

    #[test]
    fn integer_settings_refuse_an_unreadable_environment_value() {
        let error = env::VarError::NotUnicode(OsString::from("unreadable"));
        let err = parse_u64_env("FERROSA_TEST", Err(error), 16, 1, 100).unwrap_err();
        assert!(err.contains("FERROSA_TEST"), "{err}");
    }

    #[test]
    fn byte_settings_accept_valid_overrides_and_reject_too_low_values() {
        assert_eq!(
            parse_u64_env("TEST", Ok("67108864".into()), 16, 1, u64::MAX,),
            Ok(64 * 1024 * 1024)
        );
        assert!(parse_u64_env("TEST", Ok("0".into()), 16, 1, u64::MAX).is_err());
        assert!(
            parse_u64_env("TEST", Ok("18446744073709551616".into()), 16, 1, u64::MAX,).is_err()
        );
    }

    #[test]
    fn fractional_settings_refuse_nan_and_out_of_range_values() {
        assert_eq!(parse_f64_env("T", Ok("0.5".into()), 1.0, 0.0, 1.0), Ok(0.5));
        for raw in ["NaN", "inf", "1.5", "-0.1", "x"] {
            let err = parse_f64_env("FERROSA_TEST", Ok(raw.into()), 1.0, 0.0, 1.0).unwrap_err();
            assert!(err.contains("FERROSA_TEST"), "{raw}: {err}");
        }
    }

    #[test]
    fn all_runtime_settings_keep_historical_defaults() {
        let tuning = StorageRuntimeTuning::default();
        assert_eq!(
            tuning.max_automatic_flushes_per_poll,
            DEFAULT_MAX_AUTOMATIC_FLUSHES_PER_POLL
        );
        assert_eq!(
            tuning.max_compaction_inputs_per_task,
            DEFAULT_MAX_COMPACTION_INPUTS_PER_TASK
        );
        assert_eq!(
            tuning.max_scheduled_tables_per_poll,
            DEFAULT_MAX_SCHEDULED_TABLES_PER_POLL
        );
        assert_eq!(
            tuning.max_results_per_maintenance_poll,
            DEFAULT_MAINTENANCE_DRAIN_BATCH
        );
        assert_eq!(
            tuning.max_age_flush_floor_bytes,
            DEFAULT_MAX_AGE_FLUSH_FLOOR_BYTES
        );
        assert_eq!(
            tuning.per_compaction_mem_budget_bytes,
            DEFAULT_PER_COMPACTION_MEM_BUDGET_BYTES
        );
        assert_eq!(
            tuning.max_auto_compaction_parallelism,
            DEFAULT_MAX_AUTO_COMPACTION_PARALLELISM
        );
        assert_eq!(tuning.max_flush_parallelism, DEFAULT_MAX_FLUSH_PARALLELISM);
        assert_eq!(
            tuning.digest_read_chunk_bytes,
            DEFAULT_DIGEST_READ_CHUNK_BYTES
        );
        assert_eq!(
            tuning.compaction_pipeline.task_queue_capacity_per_worker,
            DEFAULT_TASK_QUEUE_CAPACITY_PER_WORKER
        );
        assert_eq!(
            tuning.compaction_pipeline.result_queue_capacity_per_worker,
            DEFAULT_RESULT_QUEUE_CAPACITY_PER_WORKER
        );
        assert_eq!(
            tuning.sstable_compression.kind,
            DEFAULT_SSTABLE_COMPRESSION_KIND
        );
        assert_eq!(
            tuning.sstable_compression.zstd_level,
            DEFAULT_SSTABLE_ZSTD_LEVEL
        );
        assert_eq!(
            tuning.sstable_format,
            ferrosa_sstable::fnf::SstableFormat::Bti,
            "BTI stays the default data file format"
        );
    }

    #[test]
    fn sstable_format_setting_names_bti_or_fnf_and_refuses_anything_else() {
        use ferrosa_sstable::fnf::SstableFormat::{Bti, Fnf};
        let parse = |raw: &str| parse_sstable_format_env("TEST", Ok(raw.into()), Bti);
        assert_eq!(
            parse_sstable_format_env("TEST", Err(env::VarError::NotPresent), Bti),
            Ok(Bti)
        );
        assert_eq!(parse(""), Ok(Bti));
        assert_eq!(parse("  "), Ok(Bti));
        assert_eq!(parse("fnf"), Ok(Fnf));
        assert_eq!(parse(" FNF "), Ok(Fnf));
        assert_eq!(parse("bti"), Ok(Bti));
        assert_eq!(
            parse_sstable_format_env("TEST", Ok("".into()), Fnf),
            Ok(Fnf)
        );
        for bad in ["big", "fnf2", "native", "true"] {
            let err = parse(bad).unwrap_err();
            assert!(err.contains("TEST") && err.contains(bad), "{err}");
        }
    }

    #[test]
    fn sstable_compression_kind_parses_case_insensitively_and_treats_empty_as_unset() {
        use SstableCompressionKind::*;
        let def = Lz4;
        assert_eq!(
            parse_sstable_compression_env("TEST", Err(env::VarError::NotPresent), def),
            def
        );
        // Empty is "unset", not an error: `fly machine update --env KEY=` is
        // the only way to clear a Fly variable, so empty must fall back.
        for raw in ["", "   "] {
            assert_eq!(
                parse_sstable_compression_env("TEST", Ok(raw.into()), def),
                def
            );
        }
        assert_eq!(
            parse_sstable_compression_env("TEST", Ok("LZ4".into()), def),
            Lz4
        );
        assert_eq!(
            parse_sstable_compression_env("TEST", Ok(" Zstd ".into()), def),
            Zstd
        );
        assert_eq!(
            parse_sstable_compression_env("TEST", Ok("NONE".into()), def),
            SstableCompressionKind::None
        );
        assert_eq!(
            parse_sstable_compression_env("TEST", Ok("off".into()), def),
            SstableCompressionKind::None
        );
    }

    #[test]
    fn sstable_compression_kind_rejects_unknown_values() {
        // An unrecognized codec must not silently become LZ4.
        for raw in ["snappy", "true", "lz4:9"] {
            assert_eq!(
                parse_sstable_compression_env("TEST", Ok(raw.into()), SstableCompressionKind::Zstd),
                SstableCompressionKind::Zstd,
                "{raw} is not a codec name; expected the default"
            );
        }
    }

    #[test]
    fn zstd_level_accepts_the_supported_range_and_rejects_outside_it() {
        assert_eq!(
            parse_i32_env("TEST", Err(env::VarError::NotPresent), 3, -7, 22),
            3
        );
        assert_eq!(parse_i32_env("TEST", Ok(" 9 ".into()), 3, -7, 22), 9);
        assert_eq!(parse_i32_env("TEST", Ok("-7".into()), 3, -7, 22), -7);
        assert_eq!(parse_i32_env("TEST", Ok("22".into()), 3, -7, 22), 22);
        for raw in ["23", "-8", "999", "fast", "", "3.5"] {
            assert_eq!(
                parse_i32_env("TEST", Ok(raw.into()), 3, -7, 22),
                3,
                "{raw} is outside the zstd range and must fall back"
            );
        }
    }

    #[test]
    fn usize_settings_reject_values_above_practical_limits() {
        for (max, raw) in [
            (MAX_AUTOMATIC_FLUSHES_PER_POLL, "1025"),
            (MAX_COMPACTION_INPUTS_PER_TASK, "257"),
            (MAX_SCHEDULED_TABLES_PER_POLL, "1025"),
            (MAX_MAINTENANCE_DRAIN_BATCH, "1025"),
            (MAX_AUTO_COMPACTION_PARALLELISM, "65"),
            (MAX_FLUSH_PARALLELISM, "257"),
            (MAX_DIGEST_READ_CHUNK_BYTES, "67108865"),
            (MAX_TASK_QUEUE_CAPACITY_PER_WORKER, "33"),
            (MAX_RESULT_QUEUE_CAPACITY_PER_WORKER, "33"),
        ] {
            assert!(
                parse_usize_env("TEST", Ok(raw.into()), 1, 1, max).is_err(),
                "{raw} must be rejected above {max}"
            );
            assert_eq!(
                parse_usize_env("TEST", Ok(max.to_string()), 1, 1, max),
                Ok(max)
            );
        }
    }

    /// t_c79b0200: the small-partition threshold accepts `0..=MAX`, defaults
    /// to the trie's leaf size, and refuses anything else naming the variable.
    #[test]
    fn small_partition_rows_is_bounded_and_fails_loud() {
        use crate::memtable::{DEFAULT_SMALL_PARTITION_ROWS, SMALL_PARTITION_ROWS_RANGE};
        let max = *SMALL_PARTITION_ROWS_RANGE.end();
        let parse = |raw: &str| {
            parse_usize_env(
                MEMTABLE_SMALL_PARTITION_ROWS_ENV,
                Ok(raw.into()),
                DEFAULT_SMALL_PARTITION_ROWS,
                0,
                max,
            )
        };
        assert_eq!(
            StorageRuntimeTuning::default().memtable_small_partition_rows,
            128
        );
        assert_eq!(parse("0"), Ok(0));
        assert_eq!(parse(" 64 "), Ok(64));
        assert_eq!(parse(""), Ok(DEFAULT_SMALL_PARTITION_ROWS));
        assert_eq!(parse(&max.to_string()), Ok(max));
        for bad in ["4097", "-1", "lots", "1.5"] {
            let err = parse(bad).unwrap_err();
            assert!(
                err.contains(MEMTABLE_SMALL_PARTITION_ROWS_ENV),
                "{bad}: {err}"
            );
        }
    }

    #[test]
    fn u64_settings_reject_values_above_practical_limits() {
        for max in [
            MAX_AGE_FLUSH_FLOOR_BYTES,
            MAX_PER_COMPACTION_MEM_BUDGET_BYTES,
        ] {
            assert!(parse_u64_env("TEST", Ok((max + 1).to_string()), 1, 1, max).is_err());
            assert_eq!(
                parse_u64_env("TEST", Ok(max.to_string()), 1, 1, max),
                Ok(max)
            );
        }
    }
}

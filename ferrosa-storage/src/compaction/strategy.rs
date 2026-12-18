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

//! Module: Select and configure SSTable compaction work.
//! Correctness: Correct when strategy inputs stay bounded and retry settings normalize into safe ranges.
//! Last revised: 2026-12-10
//! Last changed: Trigger on overlapping versions per token, not on the file count of a chained run of flush shards.
//!
//! Compaction strategy trait and Size-Tiered implementation.
//!
//! The [`CompactionStrategy`] trait defines how to select SSTables for
//! compaction. [`SizeTieredStrategy`] groups SSTables by similar size
//! (within a configurable ratio of the bucket median) and triggers
//! compaction when an overlapping token run in a bucket holds `min_threshold`
//! versions of some token.

use std::path::{Path, PathBuf};

use ferrosa_common::schema::TableSchema;

use super::metadata::{CompactionTask, SSTableMetadata};
use crate::TableId;

/// Selects which SSTables should be compacted together.
pub trait CompactionStrategy: Send + Sync {
    /// Given the current set of SSTables, return compaction tasks (if any).
    fn select(
        &self,
        sstables: &[SSTableMetadata],
        schema: &TableSchema,
        table_id: &TableId,
    ) -> Vec<CompactionTask>;
}

/// Configuration for STCS, populated from `FERROSA_COMPACTION_*` env vars.
#[derive(Debug, Clone)]
pub struct CompactionConfig {
    /// Minimum SSTables per bucket to trigger compaction.
    pub min_threshold: usize,
    /// Maximum SSTables per compaction task.
    pub max_threshold: usize,
    /// Maximum bytes of SSTable input selected for one compaction task.
    ///
    /// This caps memory pressure for large fan-in compactions independently of
    /// the input-file count cap.
    pub max_compaction_bytes: u64,
    /// Lower bound of the size ratio for bucket membership.
    pub bucket_low: f64,
    /// Upper bound of the size ratio for bucket membership.
    pub bucket_high: f64,
    /// Directory for compaction output.
    pub output_dir: PathBuf,
    /// Initial delay before retrying a digest or verification failure.
    pub retry_backoff_initial: std::time::Duration,
    /// Maximum delay between digest or verification retries.
    pub retry_backoff_max: std::time::Duration,
    /// Consecutive digest or verification failures that pause table compaction.
    pub retry_digest_failure_limit: u32,
}

impl CompactionConfig {
    /// Reads compaction config from `FERROSA_COMPACTION_*` environment variables.
    ///
    /// # Panics
    /// A variable is set but malformed (the message names it). Startup calls
    /// [`Self::try_from_env`] first, so a server reports it as a clean error.
    pub fn from_env(output_dir: PathBuf) -> Self {
        ferrosa_common::tunable::or_die(Self::try_from_env(output_dir))
    }

    /// [`Self::from_env`] that returns a malformed variable as an error.
    ///
    /// # Errors
    /// A variable is set but is not a number in range; the message names it.
    pub fn try_from_env(output_dir: PathBuf) -> Result<Self, String> {
        Self::resolve(output_dir, &ferrosa_common::tunable::env_text)
    }

    /// Resolve from a lookup of variable name to its text. Pure.
    ///
    /// # Errors
    /// See [`Self::try_from_env`].
    pub fn resolve(
        output_dir: PathBuf,
        get: &dyn Fn(&str) -> Result<Option<String>, String>,
    ) -> Result<Self, String> {
        use ferrosa_common::tunable::resolve_num_in;
        let min_threshold = resolve_num_in(
            "FERROSA_COMPACTION_MIN_THRESHOLD",
            get("FERROSA_COMPACTION_MIN_THRESHOLD")?.as_deref(),
            4,
            1,
            1024,
        )?;
        let max_threshold = resolve_num_in(
            "FERROSA_COMPACTION_MAX_THRESHOLD",
            get("FERROSA_COMPACTION_MAX_THRESHOLD")?.as_deref(),
            32,
            1,
            1024,
        )?;
        let max_compaction_bytes = resolve_num_in(
            "FERROSA_COMPACTION_MAX_BYTES",
            get("FERROSA_COMPACTION_MAX_BYTES")?.as_deref(),
            512 * 1024 * 1024,
            1,
            u64::MAX,
        )?;
        let bucket_low = finite_ratio(
            "FERROSA_COMPACTION_BUCKET_LOW",
            get("FERROSA_COMPACTION_BUCKET_LOW")?.as_deref(),
            0.5,
        )?;
        let bucket_high = finite_ratio(
            "FERROSA_COMPACTION_BUCKET_HIGH",
            get("FERROSA_COMPACTION_BUCKET_HIGH")?.as_deref(),
            1.5,
        )?;
        let retry_backoff_initial = duration_from_value(
            "FERROSA_COMPACTION_RETRY_BACKOFF_INITIAL_MS",
            get("FERROSA_COMPACTION_RETRY_BACKOFF_INITIAL_MS")?.as_deref(),
            1_000,
            1,
            60_000,
        )?;
        let retry_backoff_max = duration_from_value(
            "FERROSA_COMPACTION_RETRY_BACKOFF_MAX_MS",
            get("FERROSA_COMPACTION_RETRY_BACKOFF_MAX_MS")?.as_deref(),
            60_000,
            1,
            600_000,
        )?;
        let retry_backoff_max = if retry_backoff_max < retry_backoff_initial {
            tracing::warn!(
                initial_ms = retry_backoff_initial.as_millis(),
                max_ms = retry_backoff_max.as_millis(),
                "compaction retry max backoff is below initial backoff; normalizing max to initial"
            );
            retry_backoff_initial
        } else {
            retry_backoff_max
        };
        let retry_digest_failure_limit = positive_u32_from_value(
            "FERROSA_COMPACTION_DIGEST_FAILURE_LIMIT",
            get("FERROSA_COMPACTION_DIGEST_FAILURE_LIMIT")?.as_deref(),
            3,
            1,
            100,
        )?;

        Ok(Self {
            min_threshold,
            max_threshold,
            max_compaction_bytes,
            bucket_low,
            bucket_high,
            output_dir,
            retry_backoff_initial,
            retry_backoff_max,
            retry_digest_failure_limit,
        })
    }
}

/// A finite, non-negative ratio; `default` when unset or blank.
fn finite_ratio(name: &str, value: Option<&str>, default: f64) -> Result<f64, String> {
    let parsed = ferrosa_common::tunable::resolve_num_in(name, value, default, 0.0, f64::MAX)?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        Err(format!("{name} = {parsed} is not a finite number"))
    }
}

/// A millisecond count clamped into `min_ms..=max_ms` (the clamp is logged);
/// `default_ms` when unset or blank. A malformed value is an error.
fn duration_from_value(
    name: &str,
    value: Option<&str>,
    default_ms: u64,
    min_ms: u64,
    max_ms: u64,
) -> Result<std::time::Duration, String> {
    let parsed = ferrosa_common::tunable::resolve_num_in(name, value, default_ms, 0, u64::MAX)?;
    let normalized = parsed.clamp(min_ms, max_ms);
    if normalized != parsed {
        tracing::warn!(
            variable = name,
            configured_ms = parsed,
            normalized_ms = normalized,
            "compaction retry configuration was outside its supported range"
        );
    }
    Ok(std::time::Duration::from_millis(normalized))
}

/// A count clamped into `min..=max` (the clamp is logged); `default` when
/// unset or blank. A malformed value is an error.
fn positive_u32_from_value(
    name: &str,
    value: Option<&str>,
    default: u32,
    min: u32,
    max: u32,
) -> Result<u32, String> {
    let parsed = ferrosa_common::tunable::resolve_num_in(name, value, default, 0, u32::MAX)?;
    let normalized = parsed.clamp(min, max);
    if normalized != parsed {
        tracing::warn!(
            variable = name,
            configured = parsed,
            normalized,
            "compaction retry configuration was outside its supported range"
        );
    }
    Ok(normalized)
}

/// A strategy for a table whose storage is already ordered.
///
/// RRD-segmented tables (`rrd.segment_window`) keep one immutable segment per
/// time window, and the segments never overlap in time, so row order across
/// segments is already the read order. There is nothing to merge; selecting a
/// task anyway would rewrite whole segments and destroy the property the
/// extension exists for (retention by unlink, write amplification 1.0).
pub struct NoCompactionStrategy;

impl CompactionStrategy for NoCompactionStrategy {
    fn select(
        &self,
        _sstables: &[SSTableMetadata],
        _schema: &TableSchema,
        _table_id: &TableId,
    ) -> Vec<CompactionTask> {
        Vec::new()
    }
}

/// Size-Tiered Compaction Strategy.
///
/// Groups SSTables into buckets by similar size. A bucket is formed when
/// all SSTables in it have sizes within `[bucket_low, bucket_high]` of the
/// bucket's median size. When a bucket has at least `min_threshold` SSTables,
/// a compaction task is emitted.
pub struct SizeTieredStrategy {
    config: CompactionConfig,
}

impl SizeTieredStrategy {
    pub fn new(config: CompactionConfig) -> Self {
        Self { config }
    }

    /// Groups SSTables into size-based buckets.
    ///
    /// Algorithm:
    /// 1. Sort by size ascending.
    /// 2. For each SSTable, check if it fits in the current bucket (within
    ///    `[bucket_low, bucket_high]` of the bucket median).
    /// 3. If not, start a new bucket.
    fn bucket_sstables<'a>(
        &self,
        sstables: &'a [SSTableMetadata],
    ) -> Vec<Vec<&'a SSTableMetadata>> {
        if sstables.is_empty() {
            return Vec::new();
        }

        let mut sorted: Vec<&SSTableMetadata> = sstables.iter().collect();
        sorted.sort_by_key(|s| s.size_bytes);

        let mut buckets: Vec<Vec<&SSTableMetadata>> = Vec::new();
        let mut current_bucket: Vec<&SSTableMetadata> = vec![sorted[0]];

        for sst in &sorted[1..] {
            // `sorted` is ascending and every bucket is a contiguous run of it,
            // so `current_bucket` is itself in ascending size order. Its median
            // is therefore an O(1) index lookup; recomputing it by re-sorting
            // the bucket on every element made a single planning round quadratic.
            let median = median_of_sorted_run(&current_bucket);
            // When median is 0 (size not yet tracked), group all zero-size SSTables
            // together — they are homogeneous and should compact as one bucket.
            let in_bucket = if median == 0.0 {
                sst.size_bytes == 0
            } else {
                let ratio = sst.size_bytes as f64 / median;
                ratio >= self.config.bucket_low && ratio <= self.config.bucket_high
            };

            if in_bucket {
                current_bucket.push(sst);
            } else {
                buckets.push(std::mem::take(&mut current_bucket));
                current_bucket.push(sst);
            }
        }

        if !current_bucket.is_empty() {
            buckets.push(current_bucket);
        }

        buckets
    }
}

impl CompactionStrategy for SizeTieredStrategy {
    fn select(
        &self,
        sstables: &[SSTableMetadata],
        schema: &TableSchema,
        table_id: &TableId,
    ) -> Vec<CompactionTask> {
        let buckets = self.bucket_sstables(sstables);
        let mut tasks = Vec::new();

        for mut bucket in buckets {
            // A sharded flush already wrote disjoint token ranges. Size alone
            // would immediately merge those shards back together, repeating
            // encoding/verification and replacing their newly warmed readers.
            // Sort references in place and only compact connected overlap runs
            // that hold `min_threshold` versions of some token. The length of
            // a run is not its version count: shards of successive flushes
            // split at different keys and chain into one run, so counting
            // files compacted every second flush of a sharded table. No row
            // data is materialized; the depth sweep keeps one token per
            // SSTable open at the sweep point.
            bucket.sort_unstable_by(|left, right| {
                conservative_token_bounds(left)
                    .cmp(&conservative_token_bounds(right))
                    .then_with(|| left.size_bytes.cmp(&right.size_bytes))
                    .then_with(|| left.id.cmp(&right.id))
            });
            let mut remaining = bucket.as_slice();
            while !remaining.is_empty() {
                let (run, rest) = remaining.split_at(overlapping_run_end(remaining));
                remaining = rest;
                if run.len() < self.config.min_threshold
                    || max_overlap_depth(run) < self.config.min_threshold
                {
                    continue;
                }
                let mut input_bytes = 0_u64;
                let mut inputs = Vec::new();
                for &sstable in run {
                    let next_bytes = input_bytes.saturating_add(sstable.size_bytes);
                    if !inputs.is_empty() && next_bytes > self.config.max_compaction_bytes {
                        if inputs.len() >= self.config.min_threshold {
                            tasks.push(CompactionTask {
                                inputs: std::mem::take(&mut inputs),
                                output_dir: self.config.output_dir.join(table_id.to_string()),
                                schema: schema.clone(),
                                table_id: table_id.clone(),
                                purge: None,
                            });
                        } else {
                            inputs.clear();
                        }
                        input_bytes = 0;
                    }

                    input_bytes = input_bytes.saturating_add(sstable.size_bytes);
                    inputs.push(sstable.clone());

                    if inputs.len() >= self.config.max_threshold {
                        tasks.push(CompactionTask {
                            inputs: std::mem::take(&mut inputs),
                            output_dir: self.config.output_dir.join(table_id.to_string()),
                            schema: schema.clone(),
                            table_id: table_id.clone(),
                            purge: None,
                        });
                        input_bytes = 0;
                    }
                }

                if inputs.len() >= self.config.min_threshold {
                    tasks.push(CompactionTask {
                        inputs,
                        output_dir: self.config.output_dir.join(table_id.to_string()),
                        schema: schema.clone(),
                        table_id: table_id.clone(),
                        purge: None,
                    });
                }
            }
        }

        tasks
    }
}

/// Unknown/wrapped bounds must not be mistaken for a disjoint file. The
/// conservative full-ring interval keeps them eligible for ordinary compaction.
fn conservative_token_bounds(sstable: &SSTableMetadata) -> (i64, i64) {
    if sstable.min_token <= sstable.max_token {
        (sstable.min_token, sstable.max_token)
    } else {
        (i64::MIN, i64::MAX)
    }
}

/// End of the first connected overlap run in a start-token-sorted slice.
/// Track the whole run's maximum, rather than only the preceding interval:
/// an outer range can overlap several mutually disjoint nested ranges. Bounds
/// are inclusive because distinct partition keys can share a token.
fn overlapping_run_end(sorted: &[&SSTableMetadata]) -> usize {
    let Some(first) = sorted.first() else {
        return 0;
    };
    let (_, mut end) = conservative_token_bounds(first);
    for (index, sstable) in sorted.iter().enumerate().skip(1) {
        let (next_start, next_end) = conservative_token_bounds(sstable);
        if next_start > end {
            return index;
        }
        end = end.max(next_end);
    }
    sorted.len()
}

/// The largest number of SSTables in a start-token-sorted slice whose token
/// ranges contain one common token: the most versions of a partition a read of
/// that slice can have to merge.
///
/// A connected overlap run is not that number. One sharded flush writes
/// disjoint ranges, and the next flush of the same token space splits at
/// different keys, so two flushes of four shards chain into a single run of
/// eight files that holds two versions of any token.
///
/// Bounds are inclusive, as in [`overlapping_run_end`]. The heap holds at most
/// one entry per SSTable still open at the sweep point.
fn max_overlap_depth(sorted: &[&SSTableMetadata]) -> usize {
    let mut open_ends = std::collections::BinaryHeap::new();
    let mut depth = 0;
    for sstable in sorted {
        let (start, end) = conservative_token_bounds(sstable);
        while open_ends
            .peek()
            .is_some_and(|std::cmp::Reverse(open_end)| *open_end < start)
        {
            open_ends.pop();
        }
        open_ends.push(std::cmp::Reverse(end));
        depth = depth.max(open_ends.len());
    }
    depth
}

/// Rewrite tasks for legacy-format SSTables, independent of the size-tier
/// strategy (t_a0f922a3).
///
/// A legacy Cassandra-format SSTable (`legacy_format == true`: key bounds do
/// not decode as byte-comparable) stores a wide partition's rows in an order
/// the streaming fragment read path mis-handles — the paged scan silently
/// under-delivers. Size-tiered/UCS bucketing groups by SIZE, so a lone legacy
/// file sits in its own tier and is NEVER selected, leaving the mis-sorted data
/// on disk indefinitely. This selects every legacy-format file for a rewrite
/// regardless of tier: compaction runs `merge::ensure_partition_rows_sorted` on
/// every output partition, so even a single-input rewrite re-sorts each
/// partition and writes byte-comparable, monotonic output.
///
/// Chunked by the SAME bounds as the size-tiered strategy (`max_threshold`
/// files, `max_compaction_bytes` bytes) so a repair never builds one unbounded
/// mega-task, and each chunk is a SEPARATE task so an input-overlap skip in the
/// executor drops only that chunk — never the whole repair set. A single legacy
/// file larger than `max_compaction_bytes` still gets its own task (we never
/// drop a legacy file). Self-terminating: once rewritten, no legacy files
/// remain and no further task is produced.
pub fn legacy_rewrite_tasks(
    sstables: &[SSTableMetadata],
    schema: &TableSchema,
    table_id: &TableId,
    output_dir: &Path,
    max_threshold: usize,
    max_compaction_bytes: u64,
) -> Vec<CompactionTask> {
    let legacy: Vec<&SSTableMetadata> = sstables.iter().filter(|s| s.legacy_format).collect();
    if legacy.is_empty() {
        return Vec::new();
    }
    let file_cap = max_threshold.max(1);
    let mut tasks = Vec::new();
    let mut inputs: Vec<SSTableMetadata> = Vec::new();
    let mut chunk_bytes: u64 = 0;
    let mk = |inputs: Vec<SSTableMetadata>| CompactionTask {
        inputs,
        output_dir: output_dir.join(table_id.to_string()),
        schema: schema.clone(),
        table_id: table_id.clone(),
        purge: None,
    };
    for sst in legacy {
        // Close the current chunk before it would exceed either bound — but
        // only when it already holds a file, so a single oversized legacy file
        // still gets its own (1-input) rewrite rather than being dropped.
        let would_exceed = inputs.len() >= file_cap
            || chunk_bytes.saturating_add(sst.size_bytes) > max_compaction_bytes;
        if !inputs.is_empty() && would_exceed {
            tasks.push(mk(std::mem::take(&mut inputs)));
            chunk_bytes = 0;
        }
        chunk_bytes = chunk_bytes.saturating_add(sst.size_bytes);
        inputs.push((*sst).clone());
    }
    if !inputs.is_empty() {
        tasks.push(mk(inputs));
    }
    tasks
}

/// Computes the median size of a bucket of SSTables.
///
/// The bucket must be in ascending `size_bytes` order, which `bucket_sstables`
/// guarantees: it pushes elements in ascending order and only ever starts a new
/// run. The median is then the middle element (or the mean of the two middle
/// elements) at an O(1) index cost, so a full planning pass stays O(n log n)
/// for the initial sort. The earlier implementation allocated a `Vec<u64>` and
/// `sort_unstable`ed it on every call; because it was called once per element it
/// made a single `select()` quadratic, and `maybe_compact` runs per flush and on
/// the 10 s maintenance tick.
fn median_of_sorted_run(bucket: &[&SSTableMetadata]) -> f64 {
    if bucket.is_empty() {
        return 0.0;
    }
    let mid = bucket.len() / 2;
    if bucket.len().is_multiple_of(2) {
        (bucket[mid - 1].size_bytes + bucket[mid].size_bytes) as f64 / 2.0
    } else {
        bucket[mid].size_bytes as f64
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use ferrosa_common::schema::TableSchema;
    use std::path::PathBuf;

    fn make_metadata(id: &str, size: u64) -> SSTableMetadata {
        SSTableMetadata {
            id: id.to_string(),
            path: PathBuf::from(format!("/tmp/{id}")),
            size_bytes: size,
            min_token: -100,
            max_token: 100,
            min_timestamp: 1000,
            max_timestamp: 2000,
            partition_count: 10,
            legacy_format: false,
        }
    }

    fn test_config() -> CompactionConfig {
        CompactionConfig {
            min_threshold: 4,
            max_threshold: 32,
            max_compaction_bytes: 512 * 1024 * 1024,
            bucket_low: 0.5,
            bucket_high: 1.5,
            output_dir: PathBuf::from("/tmp/compaction"),
            retry_backoff_initial: std::time::Duration::from_secs(1),
            retry_backoff_max: std::time::Duration::from_secs(60),
            retry_digest_failure_limit: 3,
        }
    }

    fn test_table_schema() -> TableSchema {
        TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_table".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![],
            extensions: Default::default(),
        }
    }

    fn test_table_id() -> crate::TableId {
        crate::TableId::new("test_ks", "test_table")
    }

    fn metadata_in_range(id: &str, min_token: i64, max_token: i64) -> SSTableMetadata {
        SSTableMetadata {
            min_token,
            max_token,
            ..make_metadata(id, 1000)
        }
    }

    #[test]
    fn disjoint_flush_shards_are_not_immediately_recompacted() {
        let shards: Vec<_> = (0..4)
            .map(|shard| {
                metadata_in_range(&format!("flush-{shard}"), shard * 100, shard * 100 + 99)
            })
            .collect();
        let strategy = SizeTieredStrategy::new(test_config());

        assert!(
            strategy
                .select(&shards, &test_table_schema(), &test_table_id())
                .is_empty(),
            "a flush already wrote disjoint token ranges; immediately merging them adds no overlap reduction"
        );
    }

    /// One sharded flush as the engine writes it: `shards` disjoint token
    /// ranges. A flush splits the memtable's partitions by count, so the shard
    /// boundaries of two flushes of the same token space never line up; each
    /// generation is shifted to model that.
    fn staggered_flush(generation: i64, shards: i64) -> Vec<SSTableMetadata> {
        let shift = generation * 7;
        (0..shards)
            .map(|shard| {
                metadata_in_range(
                    &format!("{generation}-{shard}"),
                    shard * 100 + shift,
                    shard * 100 + 99 + shift,
                )
            })
            .collect()
    }

    fn select_after_flushes(flushes: i64, shards: i64) -> (usize, Vec<CompactionTask>) {
        let sstables: Vec<SSTableMetadata> = (0..flushes)
            .flat_map(|generation| staggered_flush(generation, shards))
            .collect();
        let tasks = SizeTieredStrategy::new(test_config()).select(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
        );
        (sstables.len(), tasks)
    }

    #[test]
    fn staggered_flush_shards_wait_for_min_threshold_overlapping_versions() {
        // min_threshold is 4. Two or three flushes put at most three versions
        // of any token on disk, however many files their shards chain into.
        for flushes in 1..4 {
            let (files, tasks) = select_after_flushes(flushes, 4);
            assert_eq!(files, (flushes * 4) as usize);
            let selected: Vec<usize> = tasks.iter().map(|task| task.inputs.len()).collect();
            assert_eq!(
                selected,
                Vec::<usize>::new(),
                "{flushes} flushes of 4 shards hold at most {flushes} versions per token; \
                 selected input counts {selected:?}"
            );
        }
    }

    #[test]
    fn staggered_flush_shards_compact_once_min_threshold_versions_overlap() {
        // Control through the same path: the fourth flush makes four versions.
        let (files, tasks) = select_after_flushes(4, 4);
        assert_eq!(files, 16);
        assert_eq!(tasks.len(), 1, "one connected token run, under both caps");
        let mut selected: Vec<&str> = tasks[0].inputs.iter().map(|s| s.id.as_str()).collect();
        selected.sort_unstable();
        selected.dedup();
        assert_eq!(
            selected.len(),
            16,
            "every shard of every flush is merged once"
        );
    }

    #[test]
    fn overlap_depth_counts_versions_not_files() {
        let refs = |sstables: &[SSTableMetadata]| -> usize {
            let mut sorted: Vec<&SSTableMetadata> = sstables.iter().collect();
            sorted.sort_unstable_by_key(|s| conservative_token_bounds(s));
            max_overlap_depth(&sorted)
        };
        assert_eq!(refs(&[]), 0);
        assert_eq!(refs(&staggered_flush(0, 4)), 1);
        let two: Vec<_> = (0..2).flat_map(|g| staggered_flush(g, 4)).collect();
        assert_eq!(refs(&two), 2);
        // Inclusive bounds: two keys can share the boundary token.
        assert_eq!(
            refs(&[
                metadata_in_range("l", 0, 100),
                metadata_in_range("r", 100, 200)
            ]),
            2
        );
        // A wrapped or unknown range counts against every token.
        assert_eq!(
            refs(&[
                metadata_in_range("wrapped", 50, -50),
                metadata_in_range("a", 0, 10),
                metadata_in_range("b", 20, 30),
            ]),
            2
        );
    }

    #[test]
    fn overlapping_versions_across_flushes_still_compact_per_token_run() {
        let mut sstables = Vec::new();
        for generation in 0..4 {
            for shard in 0..4 {
                sstables.push(metadata_in_range(
                    &format!("{generation}-{shard}"),
                    shard * 100,
                    shard * 100 + 99,
                ));
            }
        }
        let tasks = SizeTieredStrategy::new(test_config()).select(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
        );

        assert_eq!(tasks.len(), 4, "each range has four overlapping versions");
        let mut selected = std::collections::HashSet::new();
        for task in &tasks {
            assert_eq!(task.inputs.len(), 4);
            let token = task.inputs[0].min_token;
            for input in &task.inputs {
                assert_eq!(input.min_token, token);
                assert!(selected.insert(&input.id), "an input belongs to one task");
            }
        }
        assert_eq!(selected.len(), sstables.len());
    }

    #[test]
    fn nested_token_bounds_keep_the_whole_overlapping_run() {
        // The outer range holds two versions of each inner range, so the
        // threshold is two: this pins that the run is not cut at the first
        // inner range, not how many versions trigger.
        let mut config = test_config();
        config.min_threshold = 2;
        let sstables = vec![
            metadata_in_range("outer", 0, 100),
            metadata_in_range("inner-a", 10, 20),
            metadata_in_range("inner-b", 30, 40),
            metadata_in_range("inner-c", 50, 60),
        ];
        let tasks = SizeTieredStrategy::new(config).select(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
        );
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].inputs.len(), 4);
    }

    #[test]
    fn equal_boundary_tokens_are_conservatively_overlapping() {
        let mut config = test_config();
        config.min_threshold = 2;
        let sstables = vec![
            metadata_in_range("left", 0, 100),
            metadata_in_range("right", 100, 200),
        ];
        let tasks = SizeTieredStrategy::new(config).select(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
        );
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].inputs.len(), 2);
    }

    #[test]
    fn overlap_planning_preserves_both_input_count_and_byte_bounds() {
        let mut config = test_config();
        config.min_threshold = 2;
        config.max_threshold = 3;
        config.max_compaction_bytes = 2000;
        let mut sstables = Vec::new();
        for group in 0..2 {
            for version in 0..4 {
                sstables.push(metadata_in_range(
                    &format!("{group}-{version}"),
                    group * 100,
                    group * 100 + 99,
                ));
            }
        }
        let tasks = SizeTieredStrategy::new(config).select(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
        );
        let mut selected = std::collections::HashSet::new();
        for task in &tasks {
            assert!((2..=3).contains(&task.inputs.len()));
            assert!(task.inputs.iter().map(|s| s.size_bytes).sum::<u64>() <= 2000);
            let token = task.inputs[0].min_token;
            for input in &task.inputs {
                assert_eq!(input.min_token, token);
                assert!(selected.insert(&input.id));
            }
        }
        assert_eq!(selected.len(), sstables.len());
    }

    fn make_legacy(id: &str, size: u64) -> SSTableMetadata {
        SSTableMetadata {
            legacy_format: true,
            ..make_metadata(id, size)
        }
    }

    /// A lone legacy-format SSTable sits in its own size tier, so the size-tiered
    /// strategy never selects it — but it MUST still be scheduled for a rewrite,
    /// or its mis-sorted rows silently break paged reads forever (t_a0f922a3).
    #[test]
    fn lone_legacy_sstable_scheduled_for_rewrite_regardless_of_tier() {
        let strategy = SizeTieredStrategy::new(test_config());
        // One legacy file at a unique size, plus a healthy same-size bucket that
        // does NOT include it. STCS emits a task for the healthy bucket only.
        let sstables = vec![
            make_legacy("legacy", 830_000),
            make_metadata("a", 1000),
            make_metadata("b", 1100),
            make_metadata("c", 900),
            make_metadata("d", 1050),
        ];
        let stcs = strategy.select(&sstables, &test_table_schema(), &test_table_id());
        assert!(
            stcs.iter()
                .all(|t| t.inputs.iter().all(|i| i.id != "legacy")),
            "size-tiered strategy must NOT pull the lone legacy file into a size bucket"
        );

        let rewrite = legacy_rewrite_tasks(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
            &PathBuf::from("/tmp/compaction"),
            32,
            512 * 1024 * 1024,
        );
        assert_eq!(rewrite.len(), 1, "one rewrite task for the legacy file");
        assert_eq!(rewrite[0].inputs.len(), 1);
        assert_eq!(rewrite[0].inputs[0].id, "legacy");
    }

    #[test]
    fn no_legacy_files_produce_no_rewrite_task() {
        let sstables = vec![make_metadata("a", 1000), make_metadata("b", 2000)];
        let rewrite = legacy_rewrite_tasks(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
            &PathBuf::from("/tmp/compaction"),
            32,
            512 * 1024 * 1024,
        );
        assert!(rewrite.is_empty(), "no legacy files → no rewrite task");
    }

    #[test]
    fn multiple_legacy_files_within_bounds_share_one_task() {
        let sstables = vec![
            make_legacy("l1", 800_000),
            make_metadata("healthy", 1000),
            make_legacy("l2", 300_000),
        ];
        let rewrite = legacy_rewrite_tasks(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
            &PathBuf::from("/tmp/compaction"),
            32,
            512 * 1024 * 1024,
        );
        assert_eq!(rewrite.len(), 1);
        let mut ids: Vec<&str> = rewrite[0].inputs.iter().map(|i| i.id.as_str()).collect();
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec!["l1", "l2"],
            "only legacy inputs, healthy excluded"
        );
    }

    /// Finding 2: legacy rewrites must respect max_threshold / max_compaction_bytes
    /// and split into SEPARATE tasks, so a repair is never one unbounded mega-task
    /// and an executor input-overlap skip drops only one chunk.
    #[test]
    fn legacy_rewrites_chunk_by_count_and_size_bounds() {
        // Count bound: max_threshold=2 over 5 legacy files → 3 tasks (2,2,1).
        let five: Vec<SSTableMetadata> = (0..5)
            .map(|i| make_legacy(&format!("l{i}"), 1000))
            .collect();
        let by_count = legacy_rewrite_tasks(
            &five,
            &test_table_schema(),
            &test_table_id(),
            &PathBuf::from("/tmp/compaction"),
            2,
            512 * 1024 * 1024,
        );
        assert_eq!(by_count.len(), 3, "5 files / cap 2 → 3 tasks");
        assert_eq!(
            by_count.iter().map(|t| t.inputs.len()).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );

        // Byte bound: each file 400 bytes, cap 1000 → 2 files/chunk.
        let four: Vec<SSTableMetadata> =
            (0..4).map(|i| make_legacy(&format!("b{i}"), 400)).collect();
        let by_bytes = legacy_rewrite_tasks(
            &four,
            &test_table_schema(),
            &test_table_id(),
            &PathBuf::from("/tmp/compaction"),
            32,
            1000,
        );
        assert_eq!(by_bytes.len(), 2, "4×400B / 1000B cap → 2 tasks of 2");
        assert!(by_bytes.iter().all(|t| t.inputs.len() == 2));
    }

    /// A single legacy file larger than max_compaction_bytes is never dropped —
    /// it still gets its own 1-input rewrite task.
    #[test]
    fn oversized_lone_legacy_file_still_gets_its_own_task() {
        let sstables = vec![make_legacy("huge", 2 * 1024 * 1024 * 1024)];
        let rewrite = legacy_rewrite_tasks(
            &sstables,
            &test_table_schema(),
            &test_table_id(),
            &PathBuf::from("/tmp/compaction"),
            32,
            512 * 1024 * 1024,
        );
        assert_eq!(rewrite.len(), 1);
        assert_eq!(rewrite[0].inputs[0].id, "huge");
    }

    #[test]
    fn four_similar_sizes_trigger_compaction() {
        let strategy = SizeTieredStrategy::new(test_config());
        let sstables = vec![
            make_metadata("a", 1000),
            make_metadata("b", 1100),
            make_metadata("c", 900),
            make_metadata("d", 1050),
        ];

        let tasks = strategy.select(&sstables, &test_table_schema(), &test_table_id());
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].inputs.len(), 4);
    }

    /// Regression: one planning round must not recompute the bucket median by
    /// re-sorting the bucket for every element.
    ///
    /// `bucket_sstables` walks the size-sorted SSTables once, so the bucket it
    /// is building is always in ascending size order and its median is an O(1)
    /// index lookup. The previous implementation collected the bucket's sizes
    /// into a fresh `Vec<u64>` and `sort_unstable`ed it on *every* iteration,
    /// making a single round quadratic. Measured in a debug build: 5k SSTables
    /// 110 ms, 10k 429 ms, 20k 1 707 ms, 40k 7 152 ms — 4x per doubling. A table
    /// in the husk state (see `engine.rs` retire comment) reaches tens of
    /// thousands of SSTables, and `maybe_compact` runs after every flush and on
    /// the 10 s maintenance tick, so the planner burns its slice on the thread
    /// that would otherwise submit work.
    #[test]
    fn bucket_sstables_does_not_resort_per_element() {
        let strategy = SizeTieredStrategy::new(test_config());
        const N: usize = 20_000;
        // Sizes within bucket_low..=bucket_high of one another form a single
        // bucket: the worst case for a per-element median recomputation.
        let sstables: Vec<SSTableMetadata> = (0..N)
            .map(|i| make_metadata(&format!("s{i:05}"), 1000 + (i as u64 % 10)))
            .collect();

        let start = std::time::Instant::now();
        let buckets = strategy.bucket_sstables(&sstables);
        let elapsed = start.elapsed();

        assert_eq!(buckets.len(), 1, "similar sizes must form a single bucket");
        assert_eq!(buckets[0].len(), N);
        assert!(
            elapsed < std::time::Duration::from_millis(300),
            "bucket_sstables took {elapsed:?} for {N} SSTables; the bucket median \
             must not be recomputed by re-sorting the bucket for every element"
        );
    }

    /// The linear median lookup must partition exactly as the original
    /// sort-per-element algorithm did, including the zero-size grouping branch
    /// and inputs that straddle several tiers.
    #[test]
    fn bucket_partitioning_matches_reference_algorithm() {
        let config = test_config();
        let strategy = SizeTieredStrategy::new(config.clone());
        let mut rng = 0x2545_F491_4F6C_DD1D_u64;
        let mut multi_bucket_cases = 0;

        for case in 0..200 {
            let count = 1 + (next_rand(&mut rng) % 64) as usize;
            let sstables: Vec<SSTableMetadata> = (0..count)
                .map(|i| {
                    // ~1 in 8 is empty (exercises the median == 0.0 branch);
                    // the rest spread over five decades so buckets split often.
                    let size = if next_rand(&mut rng).is_multiple_of(8) {
                        0
                    } else {
                        let magnitude = next_rand(&mut rng) % 5;
                        10u64.pow(magnitude as u32) * (10 + next_rand(&mut rng) % 90)
                    };
                    make_metadata(&format!("s{i}"), size)
                })
                .collect();

            let got: Vec<Vec<String>> = strategy
                .bucket_sstables(&sstables)
                .into_iter()
                .map(|bucket| bucket.into_iter().map(|s| s.id.clone()).collect())
                .collect();
            let want = reference_bucket_sstables(&config, &sstables);
            if want.len() > 1 {
                multi_bucket_cases += 1;
            }
            assert_eq!(
                got, want,
                "bucketing diverged from the reference in case {case}"
            );
        }

        assert!(
            multi_bucket_cases > 50,
            "the oracle must actually exercise multi-bucket splits, got {multi_bucket_cases}"
        );
    }

    /// Test oracle only: the original algorithm, which sorted the buckets it
    /// built by *size* and recomputed the median from scratch per element.
    fn reference_bucket_sstables(
        config: &CompactionConfig,
        sstables: &[SSTableMetadata],
    ) -> Vec<Vec<String>> {
        if sstables.is_empty() {
            return Vec::new();
        }
        let mut sorted: Vec<&SSTableMetadata> = sstables.iter().collect();
        sorted.sort_by_key(|s| s.size_bytes);
        let mut buckets: Vec<Vec<String>> = Vec::new();
        let mut current: Vec<&SSTableMetadata> = vec![sorted[0]];
        for sst in &sorted[1..] {
            let mut sizes: Vec<u64> = current.iter().map(|s| s.size_bytes).collect();
            sizes.sort_unstable();
            let median = if sizes.is_empty() {
                0.0
            } else {
                let mid = sizes.len() / 2;
                if sizes.len().is_multiple_of(2) {
                    (sizes[mid - 1] + sizes[mid]) as f64 / 2.0
                } else {
                    sizes[mid] as f64
                }
            };
            let in_bucket = if median == 0.0 {
                sst.size_bytes == 0
            } else {
                let ratio = sst.size_bytes as f64 / median;
                ratio >= config.bucket_low && ratio <= config.bucket_high
            };
            if in_bucket {
                current.push(sst);
            } else {
                buckets.push(current.iter().map(|s| s.id.clone()).collect());
                current = vec![sst];
            }
        }
        buckets.push(current.iter().map(|s| s.id.clone()).collect());
        buckets
    }

    fn next_rand(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    #[test]
    fn two_size_groups_two_tasks() {
        let strategy = SizeTieredStrategy::new(test_config());
        let sstables = vec![
            // Small group
            make_metadata("s1", 100),
            make_metadata("s2", 110),
            make_metadata("s3", 90),
            make_metadata("s4", 105),
            // Large group
            make_metadata("l1", 10000),
            make_metadata("l2", 11000),
            make_metadata("l3", 9000),
            make_metadata("l4", 10500),
        ];

        let tasks = strategy.select(&sstables, &test_table_schema(), &test_table_id());
        assert_eq!(tasks.len(), 2);
    }

    #[test]
    fn below_threshold_no_tasks() {
        let strategy = SizeTieredStrategy::new(test_config());
        let sstables = vec![
            make_metadata("a", 1000),
            make_metadata("b", 1100),
            make_metadata("c", 900),
        ];

        let tasks = strategy.select(&sstables, &test_table_schema(), &test_table_id());
        assert!(tasks.is_empty());
    }

    #[test]
    fn max_threshold_caps_inputs() {
        let config = CompactionConfig {
            min_threshold: 2,
            max_threshold: 3,
            ..test_config()
        };
        let strategy = SizeTieredStrategy::new(config);
        let sstables = vec![
            make_metadata("a", 1000),
            make_metadata("b", 1100),
            make_metadata("c", 900),
            make_metadata("d", 1050),
            make_metadata("e", 950),
        ];

        let tasks = strategy.select(&sstables, &test_table_schema(), &test_table_id());
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].inputs.len(), 3); // capped at max_threshold
        assert_eq!(tasks[1].inputs.len(), 2); // remaining non-overlapping inputs compact too
    }

    #[test]
    fn large_bucket_is_capped_by_default_compaction_bytes() {
        let strategy = SizeTieredStrategy::new(test_config());
        let sstable_size = 64 * 1024 * 1024;
        let sstables: Vec<_> = (0..20)
            .map(|idx| make_metadata(&format!("sst-{idx}"), sstable_size))
            .collect();

        let tasks = strategy.select(&sstables, &test_table_schema(), &test_table_id());

        assert!(tasks.len() > 1);
        for task in &tasks {
            let input_bytes: u64 = task.inputs.iter().map(|input| input.size_bytes).sum();
            assert!(
                input_bytes <= 512 * 1024 * 1024,
                "selected {} bytes across {} inputs; compaction must stay below the per-task byte cap to avoid container OOM",
                input_bytes,
                task.inputs.len()
            );
        }
    }

    #[test]
    fn large_bucket_emits_non_overlapping_parallel_tasks() {
        let config = CompactionConfig {
            min_threshold: 2,
            max_threshold: 4,
            ..test_config()
        };
        let strategy = SizeTieredStrategy::new(config);
        let sstables: Vec<_> = (0..8)
            .map(|idx| make_metadata(&format!("sst-{idx}"), 1000 + idx))
            .collect();

        let tasks = strategy.select(&sstables, &test_table_schema(), &test_table_id());

        assert_eq!(tasks.len(), 2);
        let mut seen = std::collections::HashSet::new();
        for input in tasks.iter().flat_map(|task| task.inputs.iter()) {
            assert!(
                seen.insert(input.id.clone()),
                "input scheduled twice: {}",
                input.id
            );
        }
        assert_eq!(seen.len(), 8);
    }

    #[test]
    fn empty_input_no_tasks() {
        let strategy = SizeTieredStrategy::new(test_config());
        let tasks = strategy.select(&[], &test_table_schema(), &test_table_id());
        assert!(tasks.is_empty());
    }

    #[test]
    fn deterministic_selection() {
        let strategy = SizeTieredStrategy::new(test_config());
        let sstables = vec![
            make_metadata("a", 1000),
            make_metadata("b", 1100),
            make_metadata("c", 900),
            make_metadata("d", 1050),
            make_metadata("e", 5000),
            make_metadata("f", 5500),
        ];

        let tasks1 = strategy.select(&sstables, &test_table_schema(), &test_table_id());
        let tasks2 = strategy.select(&sstables, &test_table_schema(), &test_table_id());

        assert_eq!(tasks1.len(), tasks2.len());
        for (t1, t2) in tasks1.iter().zip(tasks2.iter()) {
            let ids1: Vec<&str> = t1.inputs.iter().map(|i| i.id.as_str()).collect();
            let ids2: Vec<&str> = t2.inputs.iter().map(|i| i.id.as_str()).collect();
            assert_eq!(ids1, ids2);
        }
    }

    #[test]
    fn compaction_backoff_config_invalid_values_are_errors_naming_the_variable() {
        let err =
            duration_from_value("FERROSA_X_MS", Some("broken"), 1_000, 1, 60_000).unwrap_err();
        assert!(err.contains("FERROSA_X_MS"), "{err}");
        let err = positive_u32_from_value("FERROSA_X_N", Some("broken"), 3, 1, 100).unwrap_err();
        assert!(err.contains("FERROSA_X_N"), "{err}");
        assert_eq!(
            duration_from_value("X", None, 1_000, 1, 60_000),
            Ok(std::time::Duration::from_millis(1_000))
        );
        assert_eq!(positive_u32_from_value("X", Some(""), 3, 1, 100), Ok(3));
    }

    #[test]
    fn compaction_backoff_config_normalizes_out_of_range_values() {
        assert_eq!(
            duration_from_value("test", Some("0"), 1_000, 10, 60_000),
            Ok(std::time::Duration::from_millis(10))
        );
        assert_eq!(positive_u32_from_value("test", Some("0"), 3, 1, 100), Ok(1));
        assert_eq!(
            positive_u32_from_value("test", Some("200"), 3, 1, 100),
            Ok(100)
        );
    }

    fn resolve_compaction(pairs: &[(&str, &str)]) -> Result<CompactionConfig, String> {
        let map: std::collections::HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        CompactionConfig::resolve(PathBuf::from("/tmp/x"), &|name| Ok(map.get(name).cloned()))
    }

    #[test]
    fn compaction_config_keeps_its_defaults_when_nothing_is_set() {
        let c = resolve_compaction(&[]).unwrap();
        assert_eq!((c.min_threshold, c.max_threshold), (4, 32));
        assert_eq!(c.max_compaction_bytes, 512 * 1024 * 1024);
        assert_eq!((c.bucket_low, c.bucket_high), (0.5, 1.5));
        assert_eq!(c.retry_backoff_initial, std::time::Duration::from_secs(1));
        assert_eq!(c.retry_backoff_max, std::time::Duration::from_secs(60));
        assert_eq!(c.retry_digest_failure_limit, 3);
    }

    #[test]
    fn compaction_config_takes_each_variable() {
        let c = resolve_compaction(&[
            ("FERROSA_COMPACTION_MIN_THRESHOLD", "6"),
            ("FERROSA_COMPACTION_MAX_THRESHOLD", "20"),
            ("FERROSA_COMPACTION_MAX_BYTES", "4096"),
            ("FERROSA_COMPACTION_BUCKET_LOW", "0.25"),
            ("FERROSA_COMPACTION_BUCKET_HIGH", "2.5"),
        ])
        .unwrap();
        assert_eq!((c.min_threshold, c.max_threshold), (6, 20));
        assert_eq!(c.max_compaction_bytes, 4096);
        assert_eq!((c.bucket_low, c.bucket_high), (0.25, 2.5));
    }

    #[test]
    fn a_malformed_compaction_variable_is_an_error_not_the_default() {
        for name in [
            "FERROSA_COMPACTION_MIN_THRESHOLD",
            "FERROSA_COMPACTION_MAX_THRESHOLD",
            "FERROSA_COMPACTION_MAX_BYTES",
            "FERROSA_COMPACTION_BUCKET_LOW",
            "FERROSA_COMPACTION_BUCKET_HIGH",
            "FERROSA_COMPACTION_RETRY_BACKOFF_INITIAL_MS",
            "FERROSA_COMPACTION_RETRY_BACKOFF_MAX_MS",
            "FERROSA_COMPACTION_DIGEST_FAILURE_LIMIT",
        ] {
            for bad in ["lots", "-1", "NaN"] {
                let err = resolve_compaction(&[(name, bad)]).unwrap_err();
                assert!(err.contains(name), "{name}={bad}: {err}");
            }
        }
    }
}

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

//! Single-node storage engine for Ferrosa.
//!
//! # Components
//!
//! - **Memtable**: in-memory write buffer (Part A)
//! - **Flush**: memtable → SSTable (Part A)
//! - **Merge**: read-path merge across sources (Part A)
//! - **TableStore**: lock-free per-table composition (Part A)
//! - **CommitLog**: write-ahead log for durability (Part B)
//! - **Compaction**: size-tiered compaction strategy (Part C)
//! - **Upload**: async S3-compatible upload via `object_store` (Part C)
//! - **Manifest**: S3 manifest with etag-based CAS (Part C)
//! - **Cache**: local disk cache with LRU eviction (Part C)
//! - **Engine**: top-level `StorageEngine` composing all components (Part C)
//! - **Accord**: per-shard conflict detection for Accord transactions

pub mod accord;
#[cfg(test)]
mod alter_flush_schema_tests;
pub mod batchlog;
pub mod cache;
pub mod column_layout;
pub mod commitlog;
pub mod compaction;
pub mod count;
pub mod engine;
pub(crate) mod evicted_read;
pub mod evicted_reconcile;
pub mod eviction_audit;
pub mod eviction_marker;
pub(crate) mod eviction_plan;
pub mod external_sort;
pub mod flush;
pub(crate) mod flush_executor;
pub mod fnf_gate;
pub mod fulltext_observability;
pub mod fulltext_scratch;
pub(crate) mod generation_guard;
pub mod index;
#[cfg(test)]
mod legacy_ns_compat_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod legacy_ns_fixtures;
pub(crate) mod lockfree;
pub mod maintenance_jitter;
pub mod manifest;
pub mod memtable;
pub mod merge;
pub mod metrics;
pub mod observer;
pub mod ordinal_space;
pub mod partition_apply;
pub mod pin_config;
pub mod quantized_range_cache;
pub mod quarantine;
pub mod range_merger;
pub mod range_page;
#[cfg(test)]
mod read_span_level_tests;
pub mod reader_pool;
#[cfg(test)]
mod replay_dedup_tests;
pub mod replay_set_aside;
pub mod restore;
#[cfg(test)]
mod result_size_ratchets;
pub mod row_watermark;
pub mod rrd;
pub(crate) mod runtime_tuning;
pub use runtime_tuning::validate_env as validate_tunable_env;
pub mod range_tombstone;
pub mod schema_snapshot;
pub mod scrub;
pub mod self_heal;
pub mod size_units;
pub mod snapshot;
pub mod spill_budget;
pub mod spill_pool;
pub mod spilling_dedup;
pub(crate) mod sstable_health;
pub(crate) mod staged_pages;
#[cfg(test)]
mod static_column_flush_tests;
pub mod store;
pub mod subscription_observer;
pub mod table_drops;
pub mod table_tombstone;
#[cfg(feature = "test-generators")]
pub mod test_support;
pub mod timeseries;
pub mod upload;
pub mod upload_release;
pub mod virtual_tables;
pub mod write_set_spill;
pub mod write_set_stage;

pub use batchlog::{BatchlogConfig, BatchlogEntry, BatchlogManager};
pub use cache::LocalCache;
pub use commitlog::cdc::CdcReader;
pub use commitlog::{
    CommitLog, CommitLogBatchConfig, CommitLogConfig, CommitLogPosition, Mutation, MutationError,
    SyncStrategyConfig, TableId, CELL_REBIND_LIST_PATH_FLAG,
};
pub use compaction::{
    CompactionConfig, CompactionExecutor, CompactionStrategy, SizeTieredStrategy,
};
pub use engine::{
    BatchOp, BatchTxn, IncrementalCompactionSchedule, IndexReloadOutcome, InlineRead, InlineWrite,
    InlineWriteRefusal, PendingObserverDispatch, PersistedIndexRow, PointRead, StorageEngine,
    StorageEngineConfig, TempSortTableReservation, TimeSeriesWasmAggregateExecutor,
    TimeSeriesWasmAggregateInvocation, FILTER_PREDICATE_OPTION_KEY,
};
pub use external_sort::{ExternalSorter, RowOrder, SortedRows};
pub use flush::{FileFlushTarget, FlushTarget, InMemoryFlushTarget};
pub use manifest::{load_schema_snapshot, save_schema_snapshot, Manifest};
pub use memtable::eager_index::{EagerIndexBuilder, FlushCompleteEvent};
pub use memtable::sharded::ShardedBTreeMemtable;
#[cfg(feature = "skiplist-memtable")]
pub use memtable::skiplist::SkipListMemtable;
pub use memtable::Memtable;
pub use merge::merge_partitions;
pub use observer::{ObserverConfig, ObserverMode, WriteObserver};
pub use spill_budget::{process_spill_threshold_bytes, spill_threshold_bytes};
pub use spill_pool::{Admission, SpillCharge, SpillPool, DEFAULT_FLOOR_BYTES};
pub use store::{range_scan_resumes_total, TableStore, VectorIndexMethod};
pub use subscription_observer::{
    SubscriptionConfig, SubscriptionFilter, SubscriptionId, SubscriptionObserver,
};
pub use upload::{ObjectStoreConfig, UploadManager};
pub use write_set_spill::{WriteSetSpill, WriteSetSpillBuilder, WRITE_SET_SPILL_FLOOR_BYTES};

/// Process-global span collector for tracing tests.
///
/// Installed once via `set_global_default` so tracing callsites are always
/// interned with an active subscriber. Eliminates callsite-caching flakiness
/// where a parallel test could intern a callsite as disabled before a
/// thread-local subscriber was installed.
#[cfg(test)]
pub(crate) mod test_span_collector {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};

    static NAMES: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    static INSTALLED: OnceLock<()> = OnceLock::new();

    struct GlobalSpanCollector {
        next_id: AtomicU64,
    }

    impl tracing::Subscriber for GlobalSpanCollector {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            names()
                .lock()
                .unwrap()
                .push(span.metadata().name().to_string());
            let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
            tracing::span::Id::from_u64(id)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, _: &tracing::Event<'_>) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn names() -> &'static Mutex<Vec<String>> {
        NAMES.get_or_init(|| Mutex::new(Vec::new()))
    }

    /// Ensure the global collector is installed. Idempotent.
    pub fn ensure_installed() {
        INSTALLED.get_or_init(|| {
            let collector = GlobalSpanCollector {
                next_id: AtomicU64::new(0),
            };
            let _ = tracing::subscriber::set_global_default(collector);
        });
    }

    /// Drain all recorded span names since the last call.
    pub fn drain_names() -> Vec<String> {
        names().lock().unwrap().drain(..).collect()
    }
}

/// Verified fresh-root physical checkpoint staging; not live engine activation.
pub mod recovery_checkpoint;

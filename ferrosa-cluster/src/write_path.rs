//! Write path abstraction for runtime mode transitions.
//!
//! The CQL router calls `WritePath::write()` for all DML mutations. The
//! active implementation is swapped atomically via `ArcSwap` when the
//! deployment mode changes (standalone → pair → cluster).
//!
//! - `WritePath::Direct` — standalone mode, writes directly to `StorageEngine`.
//! - `WritePath::Pair` — pair mode, delegates to `PairCoordinator::coordinate_write()`.

use std::pin::Pin;
use std::sync::Arc;

use ferrosa_common::key::DecoratedKey;
use ferrosa_sstable::types::{Partition, Row};
use ferrosa_storage::column_layout::PlannedRow;
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::{Mutation, TableId};
use futures::{Stream, StreamExt};

use crate::consistency::ConsistencyLevel;
use crate::coordinator::range_read_stream::ClusterPartitionStream;
use crate::coordinator::ClusterCoordinator;
use crate::error::ClusterError;
use crate::pair::coordinator::PairCoordinator;
use crate::ring::strategy::ReplicationStrategy;
use ferrosa_net::task_pool::TaskPool;
mod index_read;
mod write;

/// Per-replica scan window for the LEGACY single-shot range RPC.
///
/// This is a **resource** bound, not a result bound: the legacy
/// `RangeReadRequest` RPC ships one replica's whole slice in a single message,
/// so a per-replica window is what keeps that one message finite. It is used
/// only by the documented degraded mixed-version opt-out
/// (`FERROSA_BULK_STREAMING_RANGE_READ=0`); the streaming path every query uses
/// by default is uncapped and bounds memory instead, not result count.
///
/// It is **never** applied as a server-side result cap on a query path: not on
/// `range_read_limited_rows` (a user/page bound), nor on the streaming
/// `*_stream_all_*` scans. `DEFAULT_RANGE_READ_LIMIT` — the old 10_000-row
/// *result* cap — is gone; the value survives under this name only as the
/// legacy replica window and as the historical reference the regression tests
/// compare against.
pub const LEGACY_RANGE_READ_REPLICA_WINDOW: usize = 10_000;

pub type PartitionResultStream =
    Pin<Box<dyn Stream<Item = crate::error::Result<Partition>> + Send>>;

/// Resume position for a paged streaming scan (t_a0f922a3).
///
/// `key` is the partition the previous page stopped in (INCLUSIVE lower
/// bound). `clustering`, when `Some`, is the raw clustering bytes of the last
/// row already delivered in that partition: every producer (local iterator
/// wrapper and each remote replica) drops rows of `key`'s partition whose
/// clustering is `<=` it, so a resumed page of a WIDE partition re-streams
/// neither over the wire nor into the merge. The CQL paging collector still
/// applies the same skip on top (idempotent — both sides compare the same raw
/// clustering bytes), so an off-by-one can never drop or duplicate rows.
#[derive(Debug, Clone)]
pub struct ScanResume {
    pub key: DecoratedKey,
    pub clustering: Option<Vec<u8>>,
}

/// Apply the within-partition resume filter to one streamed fragment: drop
/// every row of the resume partition whose clustering bytes are `<=` the
/// resume clustering. Fragments of other partitions pass through untouched.
/// Returns `None` when the filtered fragment carries neither rows nor header
/// state (nothing left to deliver).
pub fn filter_resumed_fragment(
    mut partition: Partition,
    resume_key: &[u8],
    resume_clustering: &[u8],
    order: &ferrosa_common::ClusteringComparator,
) -> Option<Partition> {
    if partition.key.key.as_bytes() != resume_key {
        return Some(partition);
    }
    partition
        .rows
        .retain(|row| order.compare(&row.clustering, resume_clustering).is_gt());
    let carries_header = partition.static_row.is_some()
        || partition.deletion != ferrosa_sstable::types::DeletionTime::LIVE;
    if partition.rows.is_empty() && !carries_header {
        return None;
    }
    Some(partition)
}

/// Wrap a fragmented partition stream with the within-partition resume skip
/// (see [`filter_resumed_fragment`]). No-op when the resume carries no
/// clustering position.
///
/// FAIL LOUD (t_a0f922a3): the resume skip drops rows `<= resume_ck` as the
/// already-delivered prefix. That is correct ONLY if the fragment stream is
/// monotonically ascending in raw clustering. A legacy/corrupt or mis-sorted
/// SSTable emits a wide partition as two concatenated ascending runs; the
/// second run restarts BELOW `resume_ck`, so this filter would SILENTLY drop
/// every one of its rows — the paged scan under-delivers ~half the partition
/// with no error (the exact typed_edges symptom). The storage-side guard in
/// `range_merger::emit_fragment` only fires on a full read that reaches the
/// inversion; a paged scan terminates before reaching it, so the drop stays
/// silent. We therefore detect the non-monotonic delivery HERE, where the drop
/// happens, and surface it as a loud error (compact the table to fix the
/// on-disk order) instead of returning a silent partial. Monotonic streams
/// never trip this, so it is inert in steady state.
pub(crate) fn resume_filtered_stream(
    stream: PartitionResultStream,
    resume: Option<&ScanResume>,
    order: ferrosa_common::ClusteringComparator,
) -> PartitionResultStream {
    let Some(resume) = resume else { return stream };
    let Some(clustering) = resume.clustering.clone() else {
        return stream;
    };
    let key = resume.key.key.as_bytes().to_vec();
    // Last raw clustering seen for the resume partition across fragments; used
    // to detect a regression (non-monotonic delivery) before the resume filter
    // silently drops the regressed run.
    let mut last_clustering: Option<Vec<u8>> = None;
    let checked = stream.map(move |item| {
        let p = item?;
        if p.key.key.as_bytes() == key {
            for row in &p.rows {
                if let Some(ref last) = last_clustering {
                    if order.compare(&row.clustering, last).is_lt() {
                        let hx = |b: &[u8]| crate::hex::lower_prefix(b, 24);
                        return Err(ClusterError::Storage(ferrosa_common::Error::InvalidData(
                            format!(
                                "resumed range scan received a non-monotonic fragment for the \
                                 resume partition (prev={} > next={}). The SSTable stores this \
                                 partition's rows out of clustering order (legacy or corrupt \
                                 file); the resume filter would silently drop the regressed run \
                                 and under-deliver the page. Compact this table to rewrite the \
                                 SSTable in sorted order.",
                                hx(last),
                                hx(&row.clustering),
                            ),
                        )));
                    }
                }
                last_clustering = Some(row.clustering.clone());
            }
        }
        Ok(filter_resumed_fragment(p, &key, &clustering, &order))
    });
    Box::pin(checked.filter_map(|res| async move {
        match res {
            Ok(Some(p)) => Some(Ok(p)),
            Ok(None) => None,
            Err(e) => Some(Err(e)),
        }
    }))
}

fn local_range_stream(
    engine: Arc<StorageEngine>,
    table_id: &TableId,
    row_limit: usize,
) -> PartitionResultStream {
    let stream = engine.range_iter(table_id, None, None).map(move |item| {
        let mut partition = item
            .map_err(crate::error::ClusterError::Storage)
            .map(Arc::unwrap_or_clone)?;
        if row_limit > 0 {
            partition.rows.truncate(row_limit);
        }
        Ok(partition)
    });
    Box::pin(stream)
}

/// The clustering order of `table_id` as the local engine serves it
/// (t_8f93be9a). Rows of a partition are resumed, merged and checked for
/// monotonicity in this order; an unknown table fails loudly.
pub(crate) fn table_clustering_order(
    engine: &StorageEngine,
    table_id: &TableId,
) -> crate::error::Result<ferrosa_common::ClusteringComparator> {
    engine.clustering_order(table_id).ok_or_else(|| {
        crate::error::ClusterError::Internal(format!(
            "no local schema for {table_id}: cannot order its clustering keys"
        ))
    })
}

/// Fragmented (intra-partition streaming) range stream with an optional
/// resume position. Used by the coordinator-side paging cursor to resume an
/// unbounded `SELECT *` scan at the last partition key (and, for a wide
/// partition, the last delivered clustering position) without materializing
/// the whole table. `row_limit == 0` (the unbounded scan shape) is the only
/// caller, so wide partitions stream as bounded fragments.
fn local_range_stream_from(
    engine: Arc<StorageEngine>,
    table_id: &TableId,
    resume: Option<&ScanResume>,
) -> PartitionResultStream {
    let stream = engine
        .range_iter_fragmented(table_id, resume.map(|r| &r.key), None)
        .map(|item| {
            item.map_err(crate::error::ClusterError::Storage)
                .map(Arc::unwrap_or_clone)
        });
    match table_clustering_order(&engine, table_id) {
        Ok(order) => resume_filtered_stream(Box::pin(stream), resume, order),
        Err(e) => Box::pin(futures::stream::once(async move { Err(e) })),
    }
}

fn local_projected_range_stream_from(
    engine: Arc<StorageEngine>,
    table_id: &TableId,
    wanted: Vec<u16>,
    resume: Option<&ScanResume>,
) -> PartitionResultStream {
    let stream = engine
        .range_iter_projected_fragmented(table_id, wanted, resume.map(|r| &r.key), None)
        .map(|item| {
            item.map_err(crate::error::ClusterError::Storage)
                .map(Arc::unwrap_or_clone)
        });
    match table_clustering_order(&engine, table_id) {
        Ok(order) => resume_filtered_stream(Box::pin(stream), resume, order),
        Err(e) => Box::pin(futures::stream::once(async move { Err(e) })),
    }
}

fn local_projected_range_stream(
    engine: Arc<StorageEngine>,
    table_id: &TableId,
    wanted: Vec<u16>,
    partition_limit: Option<usize>,
) -> PartitionResultStream {
    let stream = engine
        .range_iter_projected(table_id, wanted, partition_limit, None, None)
        .map(|item| {
            item.map_err(crate::error::ClusterError::Storage)
                .map(Arc::unwrap_or_clone)
        });
    Box::pin(stream)
}

// ── Partition-count bounding for cluster-wide projected scans ─────────────
//
// INVARIANTS this must preserve (an innocuous "simplification" here silently
// truncates a user's result set):
//
//   I1. COMPLETE PARTITIONS. A bound of `N` yields at most `N` DISTINCT
//       partition keys, and every row belonging to those keys. Fragments of one
//       key arrive consecutively in the merge output, so a key that is NOT the
//       last emitted one is provably complete (a later key's arrival proves the
//       previous one ended). Folding a fragment into the last emitted key is
//       therefore ALWAYS allowed — including at the bound. Stopping on a key
//       CHANGE is what guarantees no partition is cut mid-way, and it is why
//       nothing is dropped that a materialized read would have returned.
//
//   I2. NO PARTIAL FAN-OUT. The bound applies on top of the existing
//       consistency checks; `N >= remote_count_for_cl(...)` is the caller's
//       responsibility (see `range_read_projected_stream_all_with`) so the
//       first page cannot be served from fewer replicas than the CL demands.
//
//   I3. ERRORS SURFACE. A failing fragment is forwarded, never swallowed as an
//       early end — a bound must not turn a replica failure into a short page.
//
//   I4. BOUNDED MEMORY. The pass holds one `current` partition plus the
//       lookahead fragment that proved the key change: `O(one partition + one
//       fragment)`, independent of table size and in-flight partitions.

/// Whether the partition bound has been reached and the scan must stop.
///
/// Pure so the bound arithmetic is testable without a cluster. `emitted` counts
/// distinct keys already produced.
fn partition_bound_reached(emitted: usize, bound: usize) -> bool {
    emitted >= bound
}

/// Wrap a cluster partition stream so it yields at most `limit` whole
/// partitions.
///
/// Same streaming stage shape as the per-partition row cap
/// (`apply_per_partition_row_limit`): an `mpsc` stage driven by a task, so the
/// consumer never holds more than the channel buffer plus one partition.
fn bounded_partition_stream(
    mut inner: ClusterPartitionStream,
    limit: usize,
) -> PartitionResultStream {
    let (tx, rx) = tokio::sync::mpsc::channel(1024);
    TaskPool::current("range-read-projected-partition-cap").spawn(async move {
        use futures::StreamExt as _;
        // A zero bound is meaningless for a bounded read; floor at 1 the way
        // `range_read_limited` does rather than emitting nothing.
        let limit = limit.max(1);
        let mut emitted: usize = 0;
        let mut current: Option<Partition> = None;
        while let Some(item) = inner.next().await {
            let fragment = match item {
                Ok(f) => f,
                // I3: a failing fragment is surfaced, never swallowed as an
                // early end — a bound must not turn a replica failure into a
                // short page.
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    return;
                }
            };
            match current.as_mut() {
                // I1: same key — always fold, even at the bound, so the last
                // emitted partition is complete.
                Some(held) if held.key == fragment.key => held.rows.extend(fragment.rows),
                _ => {
                    if let Some(done) = current.take() {
                        emitted += 1;
                        if tx.send(Ok(done)).await.is_err() {
                            return;
                        }
                    }
                    if partition_bound_reached(emitted, limit) {
                        return;
                    }
                    current = Some(fragment);
                }
            }
        }
        if let Some(done) = current {
            let _ = tx.send(Ok(done)).await;
        }
    });
    let stream = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    });
    Box::pin(stream)
}

/// A failed pair batch. A refused schema keeps its kind, so the client is told
/// to retry.
fn pair_error_to_common(err: ClusterError) -> ferrosa_common::Error {
    match err.into_kind() {
        crate::error::ClusterErrorKind::Storage(error)
            if matches!(
                error.kind(),
                ferrosa_common::ErrorKind::SchemaChanged { .. }
            ) =>
        {
            error
        }
        other => ferrosa_common::Error::InvalidData(format!("pair: {other}")),
    }
}

/// Carry a coordinator error across the storage-typed `WritePath` boundary.
///
/// Read/write timeouts and unavailability stay typed: flattened into a message
/// they reached CQL clients as ServerError ("storage error: invalid data:
/// cluster: read timeout ..."), so neither drivers' retry policies nor
/// ferrosa-memory's transient-error classifier recognised them (outage
/// 2026-10-10, t_43f70b3a). Everything else keeps its message form.
fn cluster_error_to_common(err: ClusterError) -> ferrosa_common::Error {
    match err.into_kind() {
        crate::error::ClusterErrorKind::ReadTimeout {
            consistency,
            received,
            required,
            data_present,
        } => ferrosa_common::Error::from(ferrosa_common::ErrorKind::ReadTimeout {
            consistency,
            received,
            required,
            data_present,
        }),
        crate::error::ClusterErrorKind::WriteTimeout {
            consistency,
            received,
            required,
        } => ferrosa_common::Error::from(ferrosa_common::ErrorKind::WriteTimeout {
            consistency,
            received,
            required,
        }),
        crate::error::ClusterErrorKind::Unavailable {
            consistency,
            required,
            alive,
        } => ferrosa_common::Error::from(ferrosa_common::ErrorKind::Unavailable {
            consistency,
            required,
            alive,
        }),
        crate::error::ClusterErrorKind::Overloaded(msg) => {
            ferrosa_common::Error::InvalidData(format!("overloaded: {msg}"))
        }
        // The caller must be able to tell "retry, nothing was written".
        crate::error::ClusterErrorKind::Storage(error)
            if matches!(
                error.kind(),
                ferrosa_common::ErrorKind::SchemaChanged { .. }
            ) =>
        {
            error
        }
        other => ferrosa_common::Error::InvalidData(format!("cluster: {other}")),
    }
}

/// Staged write-sets decoded into the resident cluster batchlog (see
/// [`WritePath::write_staged_batch`]).
static STAGED_BATCHES_DECODED_FOR_BATCHLOG: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// How many staged write-sets the cluster write path had to decode into its
/// resident logged-batch protocol (observability for the one resident step).
pub fn staged_batches_decoded_for_batchlog() -> u64 {
    STAGED_BATCHES_DECODED_FOR_BATCHLOG.load(std::sync::atomic::Ordering::Relaxed)
}

/// Decode entry `index` of a staged write-set; a frame that does not decode
/// is an error, never an empty mutation.
fn decode_staged(
    batch: &ferrosa_storage::write_set_stage::StagedWriteSet,
    index: usize,
) -> ferrosa_common::Result<Mutation> {
    Mutation::deserialize_planned(batch.entry(index)?).map_err(|e| {
        ferrosa_common::Error::InvalidData(format!(
            "staged write-set entry {index} is not a decodable mutation frame: {e}"
        ))
    })
}

/// Build a `CommittedToCluster` CDC event for a regular-CL write, if the
/// engine's shared CDC bus has a committed-stream subscriber.
///
/// Coordinator-side: a regular-CL write reaches "committed to cluster" when the
/// coordinator achieves its consistency level (the caller publishes only after
/// the write returns `Ok`). Ordered by the write `timestamp` — there is no
/// Accord timestamp for non-Accord writes (decision O-8). Returns the bus +
/// event so the row is cloned only when a subscriber is actually listening; the
/// caller publishes after success. `None` (no allocation) otherwise.
fn committed_cdc_event(
    storage: &StorageEngine,
    table_id: &TableId,
    key: &DecoratedKey,
    rows: &[Arc<Row>],
    timestamp: i64,
) -> Option<(Arc<ferrosa_cdc::CdcBus>, ferrosa_cdc::CdcEvent)> {
    let bus = storage.cdc_bus()?;
    if !bus.has_subscribers(ferrosa_cdc::CdcStream::CommittedToCluster) {
        return None;
    }
    let event = ferrosa_cdc::CdcEvent {
        stream: ferrosa_cdc::CdcStream::CommittedToCluster,
        keyspace: table_id.keyspace.clone(),
        table: table_id.table.clone(),
        key: key.clone(),
        rows: rows.to_vec(),
        timestamp,
        accord_ts: None,
        mutation_id: ferrosa_common::mutation_id::next_mutation_id(),
    };
    Some((bus, event))
}

/// Run a node-local full-text index scan on a blocking thread.
///
/// [`StorageEngine::fulltext_search`] is synchronous and blocking (directory
/// enumeration + sequential sidecar walks + whole-file reads). Invoking it
/// inline on an async worker starves that worker's other futures — raft
/// heartbeats and CQL keepalives — which was a co-cause of the Bulk-lane
/// timeout → retry storm during the OOM cascade (t_8fc24ce2; same class as the
/// PR #131 range-read offload). Offloading it keeps the async runtime
/// responsive while the scan runs.
async fn offloaded_fulltext_search_scored(
    engine: Arc<StorageEngine>,
    table_id: &TableId,
    index_name: &str,
    query: &str,
    limit: Option<usize>,
) -> crate::error::Result<Vec<(Vec<u8>, f64)>> {
    let table_id = table_id.clone();
    let index_name = index_name.to_string();
    let query = query.to_string();
    tokio::task::spawn_blocking(move || {
        engine.fulltext_search_scored(&table_id, &index_name, &query, limit)
    })
    .await
    .map_err(|e| {
        crate::error::ClusterError::Internal(format!("scored fulltext_search task join: {e}"))
    })?
    .map_err(crate::error::ClusterError::Storage)
}

/// Node-local streaming fulltext walk for Direct/Pair modes: the blocking
/// `fulltext_search_each` walk feeds bounded key batches into the returned
/// channel; the walk's own working set is O(1) (t_4ae47a9f layer 2b), so
/// resident memory is O(channel + one batch) regardless of match count.
/// Dropping the receiver stops the walk on its next key (Break).
fn local_fulltext_key_stream(
    engine: Arc<StorageEngine>,
    table_id: &TableId,
    index_name: &str,
    query: &str,
) -> tokio::sync::mpsc::Receiver<crate::error::Result<Vec<Vec<u8>>>> {
    const BATCH_KEYS: usize = 4_096;
    let (tx, rx) = tokio::sync::mpsc::channel::<crate::error::Result<Vec<Vec<u8>>>>(8);
    let table_id = table_id.clone();
    let index_name = index_name.to_string();
    let query = query.to_string();
    tokio::task::spawn_blocking(move || {
        let mut batch: Vec<Vec<u8>> = Vec::with_capacity(BATCH_KEYS);
        let result = engine.fulltext_search_each(&table_id, &index_name, &query, &mut |key| {
            batch.push(key);
            if batch.len() >= BATCH_KEYS {
                let full = std::mem::take(&mut batch);
                if tx.blocking_send(Ok(full)).is_err() {
                    return std::ops::ControlFlow::Break(());
                }
            }
            std::ops::ControlFlow::Continue(())
        });
        match result {
            Ok(()) => {
                if !batch.is_empty() {
                    let _ = tx.blocking_send(Ok(batch));
                }
            }
            Err(e) => {
                let _ = tx.blocking_send(Err(crate::error::ClusterError::Storage(e)));
            }
        }
    });
    rx
}

/// The active write path. Swapped atomically via `ArcSwap` when the
/// deployment mode changes (standalone → pair → cluster).
///
/// Uses enum dispatch instead of trait objects so that `ArcSwap` works
/// (trait objects are `!Sized` and `ArcSwap` requires `Sized`).
#[derive(Clone)]
pub enum WritePath {
    /// Standalone mode: writes directly to StorageEngine.
    Direct(Arc<StorageEngine>),
    /// Pair mode: delegates to PairCoordinator.
    Pair(Arc<PairCoordinator>),
    /// Cluster mode: delegates to ClusterCoordinator with CL enforcement.
    Cluster(Arc<ClusterCoordinator>),
    /// Degraded pair: peer lost, writes rejected, **local reads preserved**.
    ///
    /// The `PairCoordinator` is retained so `local_storage()` can serve
    /// stale reads of replicated data while writes remain rejected until
    /// an operator promotes the node.
    DegradedPair(Arc<PairCoordinator>),
    /// Fully unavailable (used in tests / edge cases).
    Unavailable,
}

impl WritePath {
    fn admission_storage(&self) -> Option<&StorageEngine> {
        match self {
            Self::Direct(engine) => Some(engine.as_ref()),
            Self::Pair(coordinator) => Some(coordinator.local_storage()),
            Self::Cluster(coordinator) => Some(coordinator.storage.as_ref()),
            Self::DegradedPair(_) | Self::Unavailable => None,
        }
    }

    /// The engine on this node, whether or not it may take writes now.
    pub(crate) fn local_engine(&self) -> Option<&StorageEngine> {
        match self {
            Self::DegradedPair(coordinator) => Some(coordinator.local_storage()),
            other => other.admission_storage(),
        }
    }

    async fn await_write_admission(&self, table_id: &TableId) -> ferrosa_common::Result<()> {
        if let Some(storage) = self.admission_storage() {
            storage.await_write_admission(table_id).await?;
        }
        Ok(())
    }

    /// Create a standalone write path.
    pub fn direct(engine: Arc<StorageEngine>) -> Self {
        Self::Direct(engine)
    }

    /// Create a pair mode write path.
    pub fn pair(coordinator: Arc<PairCoordinator>) -> Self {
        Self::Pair(coordinator)
    }

    /// Create a degraded pair write path.
    pub fn degraded_pair(coordinator: Arc<PairCoordinator>) -> Self {
        Self::DegradedPair(coordinator)
    }

    /// Create a cluster mode write path.
    pub fn cluster(coordinator: Arc<ClusterCoordinator>) -> Self {
        Self::Cluster(coordinator)
    }

    /// Create an unavailable write path (degraded pair mode).
    pub fn unavailable() -> Self {
        Self::Unavailable
    }

    /// Write a logged batch atomically. In standalone mode this goes
    /// through `StorageEngine::write_atomic_batch()`. In pair mode each node
    /// applies the whole batch atomically with one commit-log sync, and the
    /// primary sends it to the secondary as one `PairBatchForward`
    /// (`PairCoordinator::coordinate_batch_returning`). In cluster mode the
    /// `ClusterCoordinator` handles the 3-phase batchlog protocol.
    pub async fn write_batch(
        &self,
        mutations: Vec<Mutation>,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> ferrosa_common::Result<()> {
        for mutation in &mutations {
            crate::row_layout::planned_columns(mutation).map_err(cluster_error_to_common)?;
        }
        if let Some(storage) = self.admission_storage() {
            for mutation in &mutations {
                let table_id = TableId::new(&mutation.keyspace, &mutation.table);
                storage.await_write_admission(&table_id).await?;
            }
        }
        match self {
            Self::Direct(engine) => engine.write_atomic_batch(mutations),
            Self::Unavailable => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, writes rejected until operator promotes".into(),
            )),
            Self::DegradedPair(_) => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, writes rejected until operator promotes".into(),
            )),
            Self::Pair(coordinator) => {
                let committed = coordinator
                    .coordinate_batch_returning(mutations, uuid::Uuid::new_v4(), cl, rf)
                    .await
                    .map_err(pair_error_to_common)?;
                for mutation in &committed {
                    if let Some((bus, event)) = committed_cdc_event(
                        coordinator.local_storage(),
                        &TableId::new(&mutation.keyspace, &mutation.table),
                        &mutation.key,
                        &mutation.rows,
                        mutation.timestamp,
                    ) {
                        bus.publish(event);
                    }
                }
                Ok(())
            }
            Self::Cluster(coordinator) => {
                // Capture committed-CDC events before `mutations` is moved into
                // the batch (clones only when a committed subscriber exists).
                let pending: Vec<_> = mutations
                    .iter()
                    .filter_map(|m| {
                        committed_cdc_event(
                            &coordinator.storage,
                            &TableId::new(&m.keyspace, &m.table),
                            &m.key,
                            &m.rows,
                            m.timestamp,
                        )
                    })
                    .collect();
                let res = coordinator
                    .coordinate_logged_batch(mutations)
                    .await
                    .map_err(cluster_error_to_common);
                if res.is_ok() {
                    for (bus, ev) in pending {
                        bus.publish(ev);
                    }
                }
                res
            }
        }
    }

    /// Commit a STAGED write-set (see
    /// [`ferrosa_storage::write_set_stage::WriteSetStage`]) as one logged batch,
    /// decoding one mutation at a time out of the stage instead of holding the
    /// batch as a `Vec<Mutation>`.
    ///
    /// - `Direct`: [`StorageEngine::write_atomic_batch`] over the staged set:
    ///   all-or-nothing, and the set is never resident.
    /// - `Pair`: each mutation is forwarded in turn, exactly as
    ///   [`Self::write_batch`] does (atomicity comes from the batchlog).
    /// - `Cluster`: the batchlog protocol (`coordinate_logged_batch`) holds
    ///   its entry resident by design (an in-memory batchlog map plus one
    ///   serialized entry per replica), so the staged set is decoded into it.
    ///   This is the one resident step left; it is logged at WARN once and
    ///   counted by [`staged_batches_decoded_for_batchlog`], never silent.
    pub async fn write_staged_batch(
        &self,
        batch: ferrosa_storage::write_set_stage::StagedWriteSet,
        cl: ConsistencyLevel,
        rf: usize,
    ) -> ferrosa_common::Result<()> {
        use ferrosa_storage::write_set_stage::WriteSetSource as _;
        if let Some(storage) = self.admission_storage() {
            // One admission wait per target table; a batch names few tables.
            let mut tables: Vec<(String, String)> = Vec::new();
            batch.for_each_mutation(&mut |m| {
                if !tables
                    .iter()
                    .any(|(keyspace, table)| *keyspace == m.keyspace && *table == m.table)
                {
                    tables.push((m.keyspace.clone(), m.table.clone()));
                }
                Ok(())
            })?;
            for (keyspace, table) in &tables {
                storage
                    .await_write_admission(&TableId::new(keyspace, table))
                    .await?;
            }
        }
        match self {
            Self::Direct(engine) => engine.write_atomic_batch(batch),
            Self::Unavailable | Self::DegradedPair(_) => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, writes rejected until operator promotes".into(),
            )),
            Self::Pair(coordinator) => {
                for index in 0..batch.len() {
                    let mutation = decode_staged(&batch, index)?;
                    coordinator
                        .coordinate_write_with(&mutation, cl, rf)
                        .await
                        .map_err(pair_error_to_common)?;
                    if let Some((bus, event)) = committed_cdc_event(
                        coordinator.local_storage(),
                        &TableId::new(&mutation.keyspace, &mutation.table),
                        &mutation.key,
                        &mutation.rows,
                        mutation.timestamp,
                    ) {
                        bus.publish(event);
                    }
                }
                Ok(())
            }
            Self::Cluster(_) => {
                let prior = STAGED_BATCHES_DECODED_FOR_BATCHLOG
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if prior == 0 {
                    tracing::warn!(
                        entries = batch.len(),
                        "a staged write-set is being decoded into the resident cluster \
                         batchlog: the logged-batch protocol holds its entry in memory. \
                         Further occurrences are counted by \
                         staged_batches_decoded_for_batchlog()"
                    );
                }
                let mut mutations = Vec::with_capacity(batch.len());
                batch.for_each_owned_mutation(&mut |m| {
                    mutations.push(m);
                    Ok(())
                })?;
                drop(batch);
                self.write_batch(mutations, cl, rf).await
            }
        }
    }

    /// Read a single partition by key with CL enforcement.
    ///
    /// - `Direct` / `Pair`: reads from local storage (single-node case).
    /// - `Cluster`: routes through ClusterCoordinator with digest protocol.
    /// - `Unavailable`: returns an error.
    pub async fn pk_read(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> ferrosa_common::Result<Option<Partition>> {
        self.pk_read_limited_rows(table_id, key, cl, strategy, 0)
            .await
    }

    /// Read a single partition by key with CL enforcement, optionally
    /// retaining only the first `row_limit` clustered rows.
    pub async fn pk_read_limited_rows(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
        row_limit: usize,
    ) -> ferrosa_common::Result<Option<Partition>> {
        match self {
            Self::Direct(engine) => engine.read_limited_rows(table_id, key, row_limit),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .read_limited_rows(table_id, key, row_limit),
            Self::Cluster(coordinator) => {
                let rows_opt = match strategy {
                    ReplicationStrategy::Simple { replication_factor } => {
                        coordinator
                            .coordinate_read_with_limited_rows(
                                table_id,
                                key,
                                cl,
                                *replication_factor,
                                row_limit,
                            )
                            .await
                    }
                    ReplicationStrategy::NetworkTopology { .. } => {
                        coordinator
                            .coordinate_read_nts_limited_rows(
                                table_id, key, cl, strategy, row_limit,
                            )
                            .await
                    }
                };
                match rows_opt {
                    Ok(Some(rows)) if !rows.is_empty() => Ok(Some(Partition {
                        key: key.clone(),
                        deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                        static_row: None,
                        rows,
                    })),
                    Ok(_) => Ok(None),
                    Err(e) => Err(cluster_error_to_common(e)),
                }
            }
            Self::Unavailable => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, reads rejected until operator promotes".into(),
            )),
        }
    }

    /// Read at most `row_limit` rows from one partition strictly after an
    /// exclusive clustering cursor. Cluster mode uses the same token replica
    /// and consistency-level path as an ordinary partition-key read; it never
    /// widens into a global range scan.
    pub async fn pk_read_limited_rows_from(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        start_clustering: &[u8],
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
        row_limit: usize,
    ) -> ferrosa_common::Result<Option<Partition>> {
        let rows_opt = match self {
            Self::Direct(engine) => {
                return engine.read_limited_rows_from(table_id, key, start_clustering, row_limit);
            }
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => {
                return coordinator.local_storage().read_limited_rows_from(
                    table_id,
                    key,
                    start_clustering,
                    row_limit,
                );
            }
            Self::Cluster(coordinator) => match strategy {
                ReplicationStrategy::Simple { replication_factor } => {
                    coordinator
                        .coordinate_read_with_limited_rows_from(
                            table_id,
                            key,
                            cl,
                            *replication_factor,
                            row_limit,
                            start_clustering,
                        )
                        .await
                }
                ReplicationStrategy::NetworkTopology { .. } => {
                    coordinator
                        .coordinate_read_nts_limited_rows_from(
                            table_id,
                            key,
                            cl,
                            strategy,
                            row_limit,
                            start_clustering,
                        )
                        .await
                }
            },
            Self::Unavailable => {
                return Err(ferrosa_common::Error::InvalidData(
                    "pair mode: primary unavailable, reads rejected until operator promotes".into(),
                ));
            }
        };

        match rows_opt {
            Ok(Some(rows)) if !rows.is_empty() => Ok(Some(Partition {
                key: key.clone(),
                deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                static_row: None,
                rows,
            })),
            Ok(_) => Ok(None),
            Err(e) => Err(cluster_error_to_common(e)),
        }
    }

    /// Read exactly one clustered row by full primary key with CL enforcement.
    pub async fn pk_read_clustering_row(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
        clustering: &[u8],
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> ferrosa_common::Result<Option<Partition>> {
        match self {
            Self::Direct(engine) => engine.read_clustering_row(table_id, key, clustering),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .read_clustering_row(table_id, key, clustering),
            Self::Cluster(coordinator) => {
                let rows_opt = match strategy {
                    ReplicationStrategy::Simple { replication_factor } => {
                        coordinator
                            .coordinate_read_clustering_row(
                                table_id,
                                key,
                                clustering,
                                cl,
                                *replication_factor,
                            )
                            .await
                    }
                    ReplicationStrategy::NetworkTopology { .. } => {
                        coordinator
                            .coordinate_read_nts_clustering_row(
                                table_id, key, clustering, cl, strategy,
                            )
                            .await
                    }
                };
                match rows_opt {
                    Ok(Some(rows)) if !rows.is_empty() => Ok(Some(Partition {
                        key: key.clone(),
                        deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                        static_row: None,
                        rows,
                    })),
                    Ok(_) => Ok(None),
                    Err(e) => Err(cluster_error_to_common(e)),
                }
            }
            Self::Unavailable => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, reads rejected until operator promotes".into(),
            )),
        }
    }

    /// Read a single partition by key, routing to the correct replica.
    ///
    /// - `Direct` / `Pair`: reads from local storage (single-node).
    /// - `Cluster`: routes through ClusterCoordinator to the correct replica.
    /// - `Unavailable`: returns None.
    pub async fn read(
        &self,
        table_id: &TableId,
        key: &DecoratedKey,
    ) -> ferrosa_common::Result<Option<Partition>> {
        match self {
            Self::Direct(engine) => engine.read(table_id, key),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => {
                coordinator.local_storage().read(table_id, key)
            }
            Self::Cluster(coordinator) => match coordinator.coordinate_read(table_id, key).await {
                Ok(Some(rows)) => Ok(Some(Partition {
                    key: key.clone(),
                    deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                    static_row: None,
                    rows,
                })),
                Ok(None) => Ok(None),
                Err(e) => Err(cluster_error_to_common(e)),
            },
            Self::Unavailable => Ok(None),
        }
    }

    /// Scatter a full-table range read to all nodes that hold data for
    /// `table_id` and return the deduplicated union of all partitions.
    ///
    /// - `Direct` / `Pair`: reads from local storage only (single-node case).
    /// - `Cluster`: fans out to every ring node and merges results.
    /// - `Unavailable`: returns error (degraded mode).
    ///
    /// Errors are propagated — callers MUST handle them. Silently returning
    /// empty results on failure causes data loss (see BUG: large-write-causes-
    /// data-loss-in-partition).
    pub async fn range_read(&self, table_id: &TableId) -> crate::error::Result<Vec<Partition>> {
        self.range_read_with(
            table_id,
            ConsistencyLevel::One,
            &ReplicationStrategy::Simple {
                replication_factor: 1,
            },
        )
        .await
    }

    /// Scatter a full-table range read with caller consistency and keyspace
    /// replication strategy, then collect the streamed partitions.
    pub async fn range_read_with(
        &self,
        table_id: &TableId,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> crate::error::Result<Vec<Partition>> {
        let mut stream = self
            .range_read_stream_all_with(table_id, 0, cl, strategy)
            .await?;
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            out.push(item?);
        }
        Ok(out)
    }

    /// Whether this node serves range scans through the ADR-020 streaming
    /// path. Always true off-cluster; in cluster mode it is the coordinator's
    /// decision from [`crate::bulk_streaming::RANGE_READ_ENV`]. When false,
    /// every `range_read_*stream*` entry point refuses rather than return a
    /// partial scan, so a caller that must pick a scan path asks here instead
    /// of parsing the variable itself.
    pub fn streaming_range_reads(&self) -> bool {
        match self {
            Self::Cluster(coordinator) => coordinator.streaming_range_reads,
            Self::Direct(_) | Self::Pair(_) | Self::DegradedPair(_) | Self::Unavailable => true,
        }
    }

    /// Stream every partition for full-scan consumers.
    ///
    /// This is the unbounded counterpart to `range_read_limited_rows`: callers
    /// pull one partition at a time and can cancel once protocol LIMIT/page
    /// semantics are satisfied. Cluster mode currently supports only local-only
    /// unbounded scans; if the configured CL/RF would require remote duplicate
    /// merge, it fails loudly instead of materializing the entire result.
    pub async fn range_read_stream_all(
        &self,
        table_id: &TableId,
        row_limit: usize,
    ) -> crate::error::Result<PartitionResultStream> {
        self.range_read_stream_all_with(
            table_id,
            row_limit,
            ConsistencyLevel::One,
            &ReplicationStrategy::Simple {
                replication_factor: 1,
            },
        )
        .await
    }

    /// Stream every partition with the caller's requested consistency and
    /// table/keyspace replication strategy.
    pub async fn range_read_stream_all_with(
        &self,
        table_id: &TableId,
        row_limit: usize,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> crate::error::Result<PartitionResultStream> {
        match self {
            Self::Direct(engine) => Ok(local_range_stream(engine.clone(), table_id, row_limit)),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => Ok(local_range_stream(
                coordinator.local_storage().clone(),
                table_id,
                row_limit,
            )),
            Self::Cluster(coordinator) => {
                if coordinator.streaming_range_reads {
                    coordinator
                        .coordinate_range_read_stream_all_with(table_id, row_limit, cl, strategy)
                        .await
                } else {
                    Err(legacy_range_reads_refuse_streams())
                }
            }
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "range read unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// Stream every partition starting at a resume position, using the
    /// fragmented (intra-partition streaming) iterators.
    ///
    /// This backs the coordinator-side paging cursor for unbounded `SELECT *`
    /// scans: the previous page's continuation token is decoded into a
    /// [`ScanResume`] — the last partition key (inclusive) plus the last
    /// delivered clustering position within it — the scan resumes there, and
    /// every producer drops the already-emitted prefix of that partition.
    /// `resume == None` is the first page.
    ///
    /// In cluster mode the local-only fan-out (CL=ONE with the keyspace RF
    /// spanning the ring) streams the local fragmented iterator directly; a
    /// multi-replica shape fans out a resume-bounded fragment stream to each
    /// CL-selected replica and merges them with the local stream through the
    /// coordinator's token-aware N-way fragment merge. The resume position is
    /// shipped to every replica so a resumed page never re-streams the
    /// already-emitted prefix over the wire — including mid-wide-partition.
    pub async fn range_read_stream_all_from(
        &self,
        table_id: &TableId,
        resume: Option<&ScanResume>,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> crate::error::Result<PartitionResultStream> {
        match self {
            Self::Direct(engine) => Ok(local_range_stream_from(engine.clone(), table_id, resume)),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => Ok(
                local_range_stream_from(coordinator.local_storage().clone(), table_id, resume),
            ),
            Self::Cluster(coordinator) => {
                if !coordinator.streaming_range_reads {
                    return Err(legacy_range_reads_refuse_streams());
                }
                coordinator
                    .coordinate_range_read_stream_from(table_id, resume, cl, strategy)
                    .await
            }
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "range read unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// Projection-aware resume-capable streaming range read. Mirrors
    /// [`Self::range_read_stream_all_from`] for the `SELECT col1, col2 FROM t`
    /// (no WHERE) paged scan shape, byte-skipping unprojected cells in the
    /// SSTable layer.
    pub async fn range_read_projected_stream_all_from(
        &self,
        table_id: &TableId,
        wanted: Vec<u16>,
        resume: Option<&ScanResume>,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> crate::error::Result<PartitionResultStream> {
        match self {
            Self::Direct(engine) => Ok(local_projected_range_stream_from(
                engine.clone(),
                table_id,
                wanted,
                resume,
            )),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => {
                Ok(local_projected_range_stream_from(
                    coordinator.local_storage().clone(),
                    table_id,
                    wanted,
                    resume,
                ))
            }
            Self::Cluster(coordinator) => {
                if !coordinator.streaming_range_reads {
                    return Err(legacy_range_reads_refuse_streams());
                }
                coordinator
                    .coordinate_range_read_projected_stream_from(
                        table_id,
                        wanted,
                        resume,
                        cl,
                        strategy,
                    )
                    .await
            }
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "coordinate_range_read_projected_stream_from unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// COUNT(*) fast path. Returns the total row count for
    /// `table_id` without materializing any partition into a Vec
    /// and without decoding any cell payloads. Uses
    /// `StorageEngine::count_range` which drives the metadata-only
    /// k-way merger across memtable + flushing memtable + per-SSTable
    /// streaming readers. Per-replica view (LOCAL consistency).
    pub async fn count_range(&self, table_id: &TableId) -> crate::error::Result<u64> {
        match self {
            Self::Direct(engine) => engine
                .count_range(table_id, None, None)
                .map_err(crate::error::ClusterError::Storage),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .count_range(table_id, None, None)
                .map_err(crate::error::ClusterError::Storage),
            Self::Cluster(coordinator) => coordinator.coordinate_range_count(table_id).await,
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "count_range unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// COUNT(*) at an EXPLICIT consistency level.
    ///
    /// The CQL layer must call this and pass `ctx.consistency`: the ADR-020
    /// COUNT(*) fast path otherwise answers at the node's default CL while
    /// the full `SELECT` on the same table answers at the client's, and the
    /// mismatch under-reports silently.
    ///
    /// Only the clustered arm can honour a CL — the direct and pair arms are
    /// a single local replica by construction, so they keep their local view
    /// exactly as `count_range` does.
    pub async fn count_range_with(
        &self,
        table_id: &TableId,
        cl: crate::consistency::ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> crate::error::Result<u64> {
        self.count_range_matching_with(table_id, cl, strategy, &|_| true)
            .await
    }

    /// `count_range_with`, counting only partitions whose key satisfies
    /// `matches` — the metadata fast path for a COUNT with a partition-key
    /// equality.
    pub async fn count_range_matching_with(
        &self,
        table_id: &TableId,
        cl: crate::consistency::ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
        matches: &(dyn Fn(&ferrosa_common::key::DecoratedKey) -> bool + Sync),
    ) -> crate::error::Result<u64> {
        match self {
            Self::Cluster(coordinator) => {
                coordinator
                    .coordinate_range_count_matching(table_id, cl, strategy, matches)
                    .await
            }
            Self::Direct(engine) => engine
                .count_range_matching(table_id, None, None, matches)
                .map_err(crate::error::ClusterError::Storage),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .count_range_matching(table_id, None, None, matches)
                .map_err(crate::error::ClusterError::Storage),
            Self::Unavailable => self.count_range(table_id).await,
        }
    }

    /// Visibility-correct count for non-clustered single-row tables. Remote
    /// responses are merged at the requested consistency before reconciliation.
    pub async fn count_live_single_row_matching_with(
        &self,
        table_id: &TableId,
        cl: crate::consistency::ConsistencyLevel,
        strategy: &crate::ring::strategy::ReplicationStrategy,
        matches: &(dyn Fn(&ferrosa_common::key::DecoratedKey) -> bool + Sync),
    ) -> crate::error::Result<u64> {
        match self {
            Self::Cluster(coordinator) => {
                coordinator
                    .coordinate_live_single_row_count_matching(table_id, cl, strategy, matches)
                    .await
            }
            Self::Direct(engine) => engine
                .count_live_single_row_range_matching(table_id, None, None, matches)
                .map_err(crate::error::ClusterError::Storage),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .count_live_single_row_range_matching(table_id, None, None, matches)
                .map_err(crate::error::ClusterError::Storage),
            Self::Unavailable => self.count_range(table_id).await,
        }
    }

    /// Projection-aware streaming range read for query shapes that only need a
    /// subset of regular cells to evaluate predicates. This keeps COUNT(*) with
    /// ALLOW FILTERING on wide tables out of the Vec-returning materialization
    /// path while preserving fail-closed consistency semantics.
    pub async fn range_read_projected_stream_all_with(
        &self,
        table_id: &TableId,
        wanted: Vec<u16>,
        partition_limit: Option<usize>,
        cl: ConsistencyLevel,
        strategy: &ReplicationStrategy,
    ) -> crate::error::Result<PartitionResultStream> {
        match self {
            Self::Direct(engine) => Ok(local_projected_range_stream(
                engine.clone(),
                table_id,
                wanted,
                partition_limit,
            )),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => {
                Ok(local_projected_range_stream(
                    coordinator.local_storage().clone(),
                    table_id,
                    wanted,
                    partition_limit,
                ))
            }
            Self::Cluster(coordinator) => {
                if !coordinator.streaming_range_reads {
                    return Err(legacy_range_reads_refuse_streams());
                }
                let stream = coordinator
                    .coordinate_range_read_projected_stream_all_with(
                        table_id,
                        wanted.clone(),
                        cl,
                        strategy,
                    )
                    .await?;
                match partition_limit {
                    Some(limit) => {
                        // `LIMIT N` on a projected cluster scan. The local paths
                        // push the bound into the engine scan; the cluster path
                        // has no such parameter (`range_iter_projected` takes one,
                        // the coordinator fan-out does not), so bound the merged
                        // output here instead of refusing the query.
                        //
                        // The refusal this replaces was an outage for a shape the
                        // engine can answer: `SELECT chunk_id … LIMIT 10` failed
                        // cluster-wide while `COUNT(*)` succeeded, because only the
                        // projected+limited combination was unimplemented.
                        //
                        // No extra consistency guard is added here: the coordinator
                        // already refuses a fan-out shorter than the CL demands
                        // (`partial fan-out — refusing to serve below the requested
                        // consistency level`) before any fragment reaches this
                        // bound, so a short page cannot silently read below CL.
                        Ok(bounded_partition_stream(stream, limit.max(1)))
                    }
                    None => {
                        // Unbounded projected scan: forward the merged stream
                        // directly, exactly as before.
                        Ok(Box::pin(stream))
                    }
                }
            }
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "coordinate_range_read_projected_stream_all_with unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// Read up to `limit` partitions for unordered full-scan consumers.
    ///
    /// This lets CQL `LIMIT` and protocol page-size produce the first page
    /// promptly instead of materializing the full default scan window before
    /// applying row-level bounds. `limit` is the caller's OWN bound and is
    /// never re-clamped to a server-side cap; the storage layer's
    /// Vec-materialization OOM guard fail-louds if a caller asks this
    /// `Vec`-returning API for more than it can safely materialize, so large
    /// user `LIMIT`s route through the streaming scan instead.
    pub async fn range_read_limited(
        &self,
        table_id: &TableId,
        limit: usize,
    ) -> crate::error::Result<Vec<Partition>> {
        self.range_read_limited_rows(table_id, limit, 0).await
    }

    /// Read up to `limit` partitions and, when `row_limit > 0`, include at most
    /// `row_limit` rows from each returned partition. The row cap is intended
    /// for safe query shapes where predicates are partition-key-only and any row
    /// from a matching partition satisfies the filter.
    pub async fn range_read_limited_rows(
        &self,
        table_id: &TableId,
        limit: usize,
        row_limit: usize,
    ) -> crate::error::Result<Vec<Partition>> {
        // The `limit` here is the caller's OWN bound — a user `LIMIT N` or the
        // protocol page size — so it must NOT be re-clamped to a server-side
        // result cap. A user asking for `LIMIT 20000` must receive up to 20000
        // rows; memory is bounded by the caller's chosen `limit`, not a magic
        // 10_000. `limit == 0` is meaningless for a bounded read, so floor it
        // at 1.
        let limit = limit.max(1);
        self.range_read_partitions_inner(table_id, limit, row_limit)
            .await
    }

    /// Shared range-read dispatch with an explicit partition `limit` and no
    /// hard-cap clamping. Callers are responsible for bounding `limit`.
    async fn range_read_partitions_inner(
        &self,
        table_id: &TableId,
        limit: usize,
        row_limit: usize,
    ) -> crate::error::Result<Vec<Partition>> {
        match self {
            Self::Direct(engine) => engine
                .read_range_limited_rows(table_id, None, None, limit, row_limit)
                .map_err(crate::error::ClusterError::Storage),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .read_range_limited_rows(table_id, None, None, limit, row_limit)
                .map_err(crate::error::ClusterError::Storage),
            Self::Cluster(coordinator) => {
                coordinator
                    .coordinate_range_read_limited_rows(table_id, limit, row_limit)
                    .await
            }
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "range read unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// Truncation-aware variant of [`Self::range_read_limited_rows`].
    ///
    /// Reads up to `limit + 1` partitions internally and returns at most the
    /// first `limit`, plus a `truncated` flag that is `true` when more than
    /// `limit` partitions existed (i.e. the bound clipped the result). Retained
    /// for callers that need an explicit truncation signal on an
    /// intentionally-bounded read.
    ///
    /// No query path uses this any more. Every full-scan shape is served by
    /// streaming (and, where it must buffer, spilling) rather than by refusing
    /// a query: a refusal is not a correctness guarantee, it is an outage for a
    /// query the engine can answer. Kept as a bounded reader for callers that
    /// genuinely want `limit` partitions and a truncation flag.
    ///
    /// The internal probe of `limit + 1` is bounded only by `limit` itself.
    pub async fn range_read_limited_rows_checked(
        &self,
        table_id: &TableId,
        limit: usize,
        row_limit: usize,
    ) -> crate::error::Result<(Vec<Partition>, bool)> {
        let effective_limit = limit.max(1);
        let probe_limit = effective_limit.saturating_add(1);
        let mut partitions = self
            .range_read_partitions_inner(table_id, probe_limit, row_limit)
            .await?;
        let truncated = partitions.len() > effective_limit;
        if truncated {
            partitions.truncate(effective_limit);
        }
        Ok((partitions, truncated))
    }

    /// Whether THIS node's engine declares `index_name` on `table_id`.
    ///
    /// [`index_read_stream`](Self::index_read_stream) refuses an index a node
    /// does not declare instead of answering it with zero rows, so a caller
    /// that can fall back to a scan asks here first. In cluster mode the local
    /// declaration stands in for the cluster's (schema is replicated); a
    /// remote node that disagrees still fails the read loudly.
    pub fn declares_index_locally(&self, table_id: &TableId, index_name: &str) -> bool {
        match self {
            Self::Direct(engine) => engine.declares_index(table_id, index_name),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .declares_index(table_id, index_name),
            Self::Cluster(coordinator) => coordinator.storage.declares_index(table_id, index_name),
            Self::Unavailable => false,
        }
    }

    /// Whether THIS node's engine has FINISHED building `index_name` on
    /// `table_id`.
    ///
    /// [`declares_index_locally`](Self::declares_index_locally) answers a
    /// question about the schema; this one answers a question about the data. A
    /// declared index whose backfill is still pending — or has failed — refuses
    /// reads ([`StorageEngine::read_by_index_each_after`]), because it holds a
    /// fraction of the table and a fraction reported as the whole answer is
    /// worse than a slow one.
    ///
    /// A caller that can fall back to a scan therefore asks BOTH: the index is
    /// usable only while it is declared and current. Asking only the first
    /// turns the window between a declaration and its completed build into a
    /// failed read, where the scan below would have returned the right rows.
    ///
    /// Resolved, in `Direct` and `Pair`/`DegradedPair` mode, from the same
    /// handle [`declares_index_locally`](Self::declares_index_locally) and
    /// [`index_read_stream`](Self::index_read_stream) use, so the three cannot
    /// disagree about which engine's index this is.
    ///
    /// That identity does NOT hold in `Cluster` mode, and the difference is
    /// real rather than cosmetic: both predicates resolve THIS node's engine
    /// (`coordinator.storage`) while [`index_read_stream`](Self::index_read_stream)
    /// fans the read out to every replica. A cluster-wide object-bound read can
    /// therefore pass this gate on a current coordinator index and still meet
    /// the loud not-current refusal from a replica whose backfill is unfinished.
    /// The gate is a LOCAL pre-check, not a cluster-wide guarantee; a caller
    /// that needs the latter has to ask the replicas.
    pub fn index_is_current(&self, table_id: &TableId, index_name: &str) -> bool {
        match self {
            Self::Direct(engine) => engine.index_is_current(table_id, index_name),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => coordinator
                .local_storage()
                .index_is_current(table_id, index_name),
            Self::Cluster(coordinator) => {
                coordinator.storage.index_is_current(table_id, index_name)
            }
            Self::Unavailable => false,
        }
    }

    /// Full-text (`fts_match`) index lookup, returning matching partition keys.
    ///
    /// In standalone/pair mode this hits local storage. In cluster mode the
    /// coordinator fans out to every node and unions the matching keys, because
    /// `fts_match` carries no partition key and its hits span all token ranges —
    /// a coordinator-local lookup made the result non-deterministic (BUG-F-007).
    ///
    /// `limit` is the query-derived `LIMIT k` pushed down to every replica so
    /// each holds a bounded top-k working set instead of every matching doc
    /// key (t_ee98faa0 layer 2). `None` = complete match set (no-LIMIT
    /// statement) — never a server-side cap.
    pub async fn fulltext_search(
        &self,
        table_id: &TableId,
        index_name: &str,
        query: &str,
        limit: Option<usize>,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> crate::error::Result<Vec<Vec<u8>>> {
        Ok(self
            .fulltext_search_scored(table_id, index_name, query, limit, strategy)
            .await?
            .into_iter()
            .map(|(key, _score)| key)
            .collect())
    }

    /// Scored form of [`Self::fulltext_search`]. Returns `(doc_key, BM25 score)`
    /// pairs ordered by score descending with a deterministic doc-key
    /// tie-break. Cluster mode requires every peer to advertise
    /// `CAP_FULLTEXT_SCORED`; older peers fail cleanly rather than receiving an
    /// unknown message type.
    pub async fn fulltext_search_scored(
        &self,
        table_id: &TableId,
        index_name: &str,
        query: &str,
        limit: Option<usize>,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> crate::error::Result<Vec<(Vec<u8>, f64)>> {
        match self {
            Self::Direct(engine) => {
                offloaded_fulltext_search_scored(engine.clone(), table_id, index_name, query, limit)
                    .await
            }
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => {
                offloaded_fulltext_search_scored(
                    coordinator.local_storage().clone(),
                    table_id,
                    index_name,
                    query,
                    limit,
                )
                .await
            }
            Self::Cluster(coordinator) => {
                coordinator
                    .coordinate_fulltext_search_scored(table_id, index_name, query, limit, strategy)
                    .await
            }
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "fulltext search unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// Streaming fulltext search for the no-`LIMIT` / escalated shape
    /// (t_4ae47a9f): yields batches of matching doc keys through a bounded
    /// channel instead of one O(matches) `Vec` — the materialized union of a
    /// broad `fts_match` is what OOM-killed replicas (t_8fc24ce2).
    ///
    /// Batch contract: cluster mode dedups across replicas at the
    /// coordinator; Direct/Pair batches may contain cross-source duplicates
    /// (memtable vs sidecar) — the caller dedups, exactly as it must for the
    /// cluster path's cross-page keys. An `Err` item fails the whole search
    /// (no silent partial match set); dropping the receiver cancels all
    /// in-flight work.
    ///
    /// `FERROSA_BULK_STREAMING_FULLTEXT=0` (mixed-version rolling upgrades)
    /// falls back to the legacy materializing union delivered as one batch —
    /// degraded to the old memory profile, loudly logged at startup.
    pub async fn fulltext_search_stream(
        &self,
        table_id: &TableId,
        index_name: &str,
        query: &str,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> crate::error::Result<tokio::sync::mpsc::Receiver<crate::error::Result<Vec<Vec<u8>>>>> {
        match self {
            Self::Direct(engine) => Ok(local_fulltext_key_stream(
                engine.clone(),
                table_id,
                index_name,
                query,
            )),
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => {
                Ok(local_fulltext_key_stream(
                    coordinator.local_storage().clone(),
                    table_id,
                    index_name,
                    query,
                ))
            }
            Self::Cluster(coordinator) => {
                if coordinator.streaming_fulltext {
                    coordinator
                        .coordinate_fulltext_search_stream(table_id, index_name, query)
                        .await
                } else {
                    // Legacy fallback: materialize the union (old memory
                    // profile) and deliver it as a single batch.
                    let keys = coordinator
                        .coordinate_fulltext_search(table_id, index_name, query, None, strategy)
                        .await?;
                    let (tx, rx) = tokio::sync::mpsc::channel(1);
                    let _ = tx.send(Ok(keys)).await;
                    Ok(rx)
                }
            }
            Self::Unavailable => Err(crate::error::ClusterError::Internal(
                "fulltext search unavailable: write path is in degraded mode".into(),
            )),
        }
    }

    /// Resolve a partition `token`'s replica **host ids** under the keyspace
    /// `strategy`, for an Accord transaction's participant set (ADR-021).
    ///
    /// `Some(..)` only in **cluster** mode — replica placement is the ring's
    /// concern and lives behind this boundary so the CQL/Postgres front-ends
    /// never touch the ring/partitioner. Returns `None` in standalone/pair/
    /// degraded modes, where the caller uses the local node (Accord transactions
    /// are a cluster feature; a single-node deployment is one trivial replica).
    pub fn replicas_for_key(
        &self,
        token: crate::raft::Token,
        strategy: &crate::ring::strategy::ReplicationStrategy,
    ) -> Option<Vec<uuid::Uuid>> {
        match self {
            Self::Cluster(coordinator) => Some(coordinator.replica_host_ids_for(token, strategy)),
            Self::Direct(_) | Self::Pair(_) | Self::DegradedPair(_) | Self::Unavailable => None,
        }
    }

    /// Resolve the Accord participant replica **host ids** that own a partition
    /// `key` under the keyspace `replication`, computing the key's token and
    /// parsing the strategy here so the CQL/Postgres front-ends pass raw key
    /// bytes + keyspace metadata and never touch the partitioner or ring
    /// (ADR-021).
    ///
    /// - `Ok(Some(replicas))` in **cluster** mode — the RF replicas owning the
    ///   key's token (a proper subset of the cluster when RF < node count).
    /// - `Ok(None)` outside cluster mode (no ring) — the caller falls back to
    ///   its local/all-live-peers participant set.
    /// - `Err(_)` if `replication` cannot be parsed into a strategy — fail loud
    ///   rather than silently resolving to an empty/default set.
    pub fn accord_replicas_for_key(
        &self,
        key: &[u8],
        replication: &ferrosa_schema::metadata::keyspace::ReplicationParams,
    ) -> Result<Option<Vec<uuid::Uuid>>, crate::ring::strategy::StrategyParseError> {
        let strategy = crate::ring::strategy::ReplicationStrategy::try_from(replication)?;
        let token = ferrosa_common::Token::from_key(key).0;
        Ok(self.replicas_for_key(token, &strategy))
    }

    /// Every host id that can serve `keyspace` — the **whole ring** in cluster
    /// mode, or the local node(s) outside it.
    ///
    /// A table-level tombstone (`TRUNCATE`) is stored under ONE reserved
    /// partition key, which the ordinary write path routes to that key's **RF
    /// replica set** — a proper subset of the ring whenever the replication
    /// factor is below the node count. The nodes outside it never learn of the
    /// truncate and keep serving the truncated rows. So the tombstone is instead
    /// fanned out to every id this returns, at `ConsistencyLevel::All`: the
    /// serving set IS the scope of the truncate, and it must be the whole
    /// cluster, never the reserved key's replica set.
    ///
    /// - `Some(ids)` in **cluster** mode — every ring member's host id.
    /// - `None` outside cluster mode (no ring): the caller writes locally, which
    ///   is already table-wide.
    pub fn all_serving_host_ids(&self) -> Option<Vec<uuid::Uuid>> {
        let Self::Cluster(coordinator) = self else {
            return None;
        };
        let ring = coordinator.ring.load();
        let mut ids: Vec<uuid::Uuid> = ring
            .node_ids()
            .into_iter()
            .filter_map(|node_id| ring.get_node(node_id).map(|info| info.host_id))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        Some(ids)
    }

    /// Replicate a table-level tombstone marker under `key` to **every node that
    /// can serve `table_id`**, requiring all of them to acknowledge
    /// (`ConsistencyLevel::All`).
    ///
    /// This is the all-node half of the truncate's replication: it is the reason
    /// the marker reaches nodes outside the reserved key's RF replica set. It
    /// fails loud if any serving node does not acknowledge — an unconfirmed
    /// truncate is a lie, so there is no quorum degrade and no hint fallback.
    pub async fn write_all_serving_nodes(&self, marker: Mutation) -> ferrosa_common::Result<()> {
        let columns = crate::row_layout::planned_columns(&marker)
            .map_err(cluster_error_to_common)?
            .clone();
        let table_id = &TableId::new(&marker.keyspace, &marker.table);
        let (key, rows, timestamp) = (&marker.key, marker.rows, marker.timestamp);
        match self {
            Self::Direct(engine) => {
                for row in rows {
                    engine.write_planned(table_id, key, row, timestamp, &columns)?;
                }
                Ok(())
            }
            Self::Pair(coordinator) | Self::DegradedPair(coordinator) => {
                let engine = coordinator.local_storage();
                for row in rows {
                    engine.write_planned(table_id, key, row, timestamp, &columns)?;
                }
                Ok(())
            }
            Self::Cluster(coordinator) => {
                for row in rows {
                    coordinator
                        .coordinate_all_serving_write(
                            table_id,
                            key,
                            PlannedRow::new(row, Arc::clone(&columns)),
                            timestamp,
                            ConsistencyLevel::All,
                        )
                        .await
                        .map_err(cluster_error_to_common)?;
                }
                Ok(())
            }
            Self::Unavailable => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, writes rejected until operator promotes".into(),
            )),
        }
    }

    /// Truncate a table. In standalone/pair mode this truncates local storage.
    /// In cluster mode the coordinator fans out to all nodes.
    pub async fn truncate(&self, table_id: &TableId) -> ferrosa_common::Result<()> {
        match self {
            Self::Direct(engine) => engine.truncate_and_wait(table_id).await,
            Self::Pair(coordinator) => {
                coordinator
                    .local_storage()
                    .truncate_and_wait(table_id)
                    .await
            }
            Self::Cluster(coordinator) => coordinator
                .coordinate_truncate(table_id)
                .await
                .map_err(|e| ferrosa_common::Error::InvalidData(format!("cluster truncate: {e}"))),
            Self::DegradedPair(_) => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, writes rejected until operator promotes".into(),
            )),
            Self::Unavailable => Err(ferrosa_common::Error::InvalidData(
                "pair mode: primary unavailable, truncate rejected until operator promotes".into(),
            )),
        }
    }
}

/// [`AllServingMarkerWriter`](crate::accord::AllServingMarkerWriter) over the
/// live [`WritePath`].
///
/// Decodes a table-level tombstone marker and replicates it to every node that
/// serves the table, at `ConsistencyLevel::All`. Wired into the PostgreSQL
/// transaction committer ([`crate::accord::AccordTransactionCommitter`]) so a
/// `TRUNCATE`'s commit reaches every serving node, not just the reserved key's
/// RF replica set.
pub struct WritePathAllServingMarkerWriter {
    write_path: Arc<arc_swap::ArcSwap<WritePath>>,
}

impl WritePathAllServingMarkerWriter {
    /// Wrap the node's live, swappable write path.
    pub fn new(write_path: Arc<arc_swap::ArcSwap<WritePath>>) -> Self {
        Self { write_path }
    }
}

/// Resolves a keyspace's replication strategy, `None` for a keyspace this
/// node does not know.
pub type StrategyResolver = Arc<dyn Fn(&str) -> Option<ReplicationStrategy> + Send + Sync>;

/// The production [`ReplicaRowReader`](crate::accord::ReplicaRowReader): reads
/// a transaction's read row at QUORUM through the node's live write path (the
/// coordinator's digest read, `WritePath::pk_read`), then keeps the row state
/// as of the transaction's snapshot with the encoder the local reader uses
/// (CL-92(b)). A keyspace whose replication cannot be resolved refuses.
pub struct WritePathReplicaRowReader {
    write_path: Arc<arc_swap::ArcSwap<WritePath>>,
    strategy_of: StrategyResolver,
}

impl WritePathReplicaRowReader {
    /// Read through `write_path`, resolving each keyspace's replication with
    /// `strategy_of` (`None` for a keyspace this node does not know).
    pub fn new(
        write_path: Arc<arc_swap::ArcSwap<WritePath>>,
        strategy_of: StrategyResolver,
    ) -> Self {
        Self {
            write_path,
            strategy_of,
        }
    }
}

#[async_trait::async_trait]
impl crate::accord::ReplicaRowReader for WritePathReplicaRowReader {
    async fn read_row_at_quorum(
        &self,
        read: &ferrosa_storage::accord::TransactionRead,
        at: ferrosa_common::accord::Timestamp,
    ) -> Result<Option<Vec<u8>>, crate::accord::apply::RowReadError> {
        let strategy = (self.strategy_of)(&read.keyspace).ok_or_else(|| {
            crate::accord::apply::RowReadError {
                reason: format!(
                    "keyspace {} has no replication this node can resolve",
                    read.keyspace
                ),
            }
        })?;
        let table_id = TableId::new(&read.keyspace, &read.table);
        let key = DecoratedKey::new(ferrosa_common::PartitionKey::new(read.key.clone()));
        let write_path = self.write_path.load_full();
        let engine =
            write_path
                .local_engine()
                .ok_or_else(|| crate::accord::apply::RowReadError {
                    reason: format!("QUORUM read of {table_id} failed: this node has no storage"),
                })?;
        let (partition, columns) = engine
            .read_with_layout_async(&table_id, || {
                write_path.pk_read(&table_id, &key, ConsistencyLevel::Quorum, &strategy)
            })
            .await
            .map_err(
                |error: ferrosa_common::Error| crate::accord::apply::RowReadError {
                    reason: format!("QUORUM read of {table_id} failed: {error}"),
                },
            )?;
        Ok(partition.and_then(|partition| {
            crate::accord::apply::encode_partition_at(
                &read.keyspace,
                &read.table,
                key,
                partition,
                None,
                Some(&columns),
                at,
            )
        }))
    }
}

#[async_trait::async_trait]
impl crate::accord::AllServingMarkerWriter for WritePathAllServingMarkerWriter {
    async fn write_marker_to_all_serving_nodes(&self, mutation_bytes: &[u8]) -> Result<(), String> {
        // Fail loud on garbage: a marker we cannot decode cannot be replicated,
        // and reporting success would truncate nothing while claiming to.
        let (mut mutation, sender) =
            Mutation::deserialize_with_layout(mutation_bytes, None).map_err(|e| e.to_string())?;
        let write_path = self.write_path.load_full();
        let storage = write_path
            .local_engine()
            .ok_or("this node has no storage to number the marker's columns by")?;
        crate::row_layout::map_to_local(storage, &mut mutation, sender.as_ref())
            .map_err(|e| e.to_string())?;
        write_path
            .write_all_serving_nodes(mutation)
            .await
            .map_err(|error| error.to_string())
    }
}

/// The refusal every streaming range-read entry point returns when
/// `FERROSA_BULK_STREAMING_RANGE_READ=0` selected the legacy capped RPC: an
/// uncapped scan cannot be served by it, and a partial scan is never returned.
fn legacy_range_reads_refuse_streams() -> crate::error::ClusterError {
    crate::error::ClusterError::Internal(format!(
        "uncapped range_read is unavailable because {}=0 selected the legacy capped range RPC; \
         refusing to return a partial scan",
        crate::bulk_streaming::RANGE_READ_ENV
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring::strategy::ReplicationStrategy;
    use ferrosa_common::{CellValue, PartitionKey, Token};
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo};

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        use ferrosa_storage::{
            CommitLogBatchConfig, CommitLogConfig, CompactionConfig, StorageEngineConfig,
            SyncStrategyConfig,
        };
        let config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                segment_size: 4096,
                max_segment_age: std::time::Duration::from_secs(60),
                sync_strategy: SyncStrategyConfig::Batch,
                batch: CommitLogBatchConfig::default(),
                log_dir: dir.to_path_buf(),
                checkpoint_dir: dir.to_path_buf(),
                archive: None,
            },
            compaction: CompactionConfig::from_env(dir.join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            write_verify: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
        };
        Arc::new(StorageEngine::new(config, None).unwrap())
    }

    #[tokio::test]
    async fn direct_write_path_delegates_to_storage() {
        assert_eq!(
            LEGACY_RANGE_READ_REPLICA_WINDOW, 10_000,
            "cluster range reads must not use the historical 1M materialization window"
        );

        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        // Register a table
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };
        storage.register_table(schema).unwrap();

        let wp = WritePath::direct(storage.clone());
        let table_id = TableId::new("ks", "tbl");
        let key = DecoratedKey {
            token: Token(42),
            key: PartitionKey::new(vec![1, 2, 3]),
        };
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"hello".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };

        let strategy = ReplicationStrategy::Simple {
            replication_factor: 1,
        };
        WritePath::write(
            &wp,
            &table_id,
            &key,
            crate::row_layout::planned_now(&storage, &table_id, Arc::new(row)),
            1000,
            ConsistencyLevel::One,
            &strategy,
        )
        .await
        .unwrap();

        // Verify data was written
        let result = storage.read(&table_id, &key).unwrap();
        assert!(result.is_some(), "DirectWritePath should write to storage");
    }

    #[test]
    fn replicas_for_key_is_none_outside_cluster_mode() {
        // Standalone/pair/degraded modes have no ring, so the caller falls back
        // to the local node. Cluster-mode resolution is covered by the ring's
        // `replica_host_ids_for_strategy` test.
        let strategy = ReplicationStrategy::Simple {
            replication_factor: 3,
        };
        assert_eq!(
            WritePath::unavailable().replicas_for_key(0, &strategy),
            None
        );
    }

    #[test]
    fn committed_cdc_event_only_when_subscribed() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let bus = ferrosa_cdc::CdcBus::new(16);
        storage.set_cdc_bus(bus.clone());

        let table_id = TableId::new("ks", "t");
        let key = DecoratedKey {
            token: Token(1),
            key: PartitionKey::new(vec![1]),
        };
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"v".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };

        // No committed-stream subscriber → no event built (no allocation).
        assert!(
            committed_cdc_event(&storage, &table_id, &key, &[Arc::new(row.clone())], 1000)
                .is_none()
        );

        // With a subscriber → event built with the right fields, accord_ts None.
        let _sub = bus.subscribe(ferrosa_cdc::CdcStream::CommittedToCluster);
        let (_bus, ev) =
            committed_cdc_event(&storage, &table_id, &key, &[Arc::new(row.clone())], 1000)
                .expect("committed CDC event built when subscribed");
        assert_eq!(ev.stream, ferrosa_cdc::CdcStream::CommittedToCluster);
        assert_eq!(ev.keyspace, "ks");
        assert_eq!(ev.table, "t");
        assert_eq!(ev.rows, vec![Arc::new(row)]);
        assert!(ev.accord_ts.is_none());
    }

    #[tokio::test]
    async fn direct_index_read_returns_matching_rows() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        let schema = TableSchema {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "label".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };
        storage
            .register_table_with_indexes(schema, vec![("label_idx".to_string(), 0)])
            .unwrap();

        let table_id = TableId::new("ks", "tbl");

        // Insert 4 rows all with the same indexed value.
        for i in 0..4u8 {
            let pk = format!("user{i}");
            let key = DecoratedKey::new(PartitionKey::new(pk.into_bytes()));
            let row = Row {
                clustering: vec![],
                cells: vec![(0, CellValue::live(b"shared".to_vec(), 1000))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000),
            };
            storage.write(&table_id, &key, Arc::new(row), 1000).unwrap();
        }

        // Verify base data is readable.
        let key0 = DecoratedKey::new(PartitionKey::new(b"user0".to_vec()));
        let base = storage.read(&table_id, &key0).unwrap();
        assert!(base.is_some(), "base partition should be readable for key0");

        // Verify the streaming index read returns all rows.
        let index_key = ferrosa_index::IndexKey(b"shared".to_vec());
        let mut direct = Vec::new();
        storage
            .read_by_index_each(&table_id, "label_idx", &index_key, &mut |partition| {
                direct.push(partition);
                std::ops::ControlFlow::Continue(())
            })
            .unwrap();
        assert_eq!(
            direct.len(),
            4,
            "engine.read_by_index_each must return all 4 rows (direct check)"
        );

        let wp = WritePath::direct(storage);
        let mut stream = wp
            .index_read_stream(&table_id, "label_idx", &index_key, None)
            .await
            .unwrap();
        let mut partitions = Vec::new();
        while let Some(partition) = stream.next().await {
            partitions.push(partition.unwrap());
        }
        assert_eq!(
            partitions.len(),
            4,
            "index_read must return all 4 rows with label='shared'"
        );
    }

    /// Timeouts and unavailability cross the `WritePath` boundary typed, with
    /// every field, so the CQL layer can send the protocol's own errors
    /// (t_43f70b3a). `tests/cluster_error_frames.rs` in ferrosa-cql pins the
    /// read case end to end; this pins the write and unavailable mappings.
    #[test]
    fn cluster_timeouts_and_unavailability_stay_typed_across_the_boundary() {
        match cluster_error_to_common(ClusterError::from(
            crate::error::ClusterErrorKind::WriteTimeout {
                consistency: "QUORUM".into(),
                received: 1,
                required: 2,
            },
        ))
        .into_kind()
        {
            ferrosa_common::ErrorKind::WriteTimeout {
                consistency,
                received,
                required,
            } => assert_eq!((consistency.as_str(), received, required), ("QUORUM", 1, 2)),
            other => panic!("a write timeout must stay typed; got {other:?}"),
        }
        match cluster_error_to_common(ClusterError::from(
            crate::error::ClusterErrorKind::Unavailable {
                consistency: "LOCAL_QUORUM".into(),
                required: 2,
                alive: 1,
            },
        ))
        .into_kind()
        {
            ferrosa_common::ErrorKind::Unavailable {
                consistency,
                required,
                alive,
            } => assert_eq!(
                (consistency.as_str(), required, alive),
                ("LOCAL_QUORUM", 2, 1)
            ),
            other => panic!("unavailability must stay typed; got {other:?}"),
        }
        match cluster_error_to_common(ClusterError::from(
            crate::error::ClusterErrorKind::ReadTimeout {
                consistency: "LOCAL_QUORUM".into(),
                received: 1,
                required: 2,
                data_present: false,
            },
        ))
        .into_kind()
        {
            ferrosa_common::ErrorKind::ReadTimeout {
                consistency,
                received,
                required,
                data_present,
            } => assert_eq!(
                (consistency.as_str(), received, required, data_present),
                ("LOCAL_QUORUM", 1, 2, false)
            ),
            other => panic!("a read timeout must stay typed; got {other:?}"),
        }
    }

    #[test]
    fn unbounded_write_path_range_read_must_not_collect_local_streams() {
        let source = include_str!("write_path.rs")
            .split("#[cfg(test)]")
            .next()
            .expect("production write_path source must be present");
        assert!(
            !source.contains("async fn collect_uncapped_local_range"),
            "unbounded local range reads must be exposed as streams, not collected into Vec<Partition>"
        );
        let range_read_body = source
            .split("pub async fn range_read(&self, table_id: &TableId)")
            .nth(1)
            .and_then(|rest| rest.split("pub async fn read").next())
            .expect("range_read body must be present");
        assert!(
            !range_read_body.contains("coordinate_range_read_stream_all(table_id, 0)"),
            "cluster range_read must not call the Vec-returning unbounded streaming coordinator"
        );
        let stream_all_with_body = source
            .split("pub async fn range_read_stream_all_with(")
            .nth(1)
            .and_then(|rest| rest.split("\n    pub ").next())
            .expect("range_read_stream_all_with body must be present");
        assert!(
            stream_all_with_body
                .contains("coordinate_range_read_stream_all_with(table_id, row_limit, cl, strategy)"),
            "cluster streaming full scans must carry caller consistency and keyspace replication into the coordinator"
        );
        assert!(
            source.contains("pub async fn range_read_with")
                && source.contains(".range_read_stream_all_with(table_id, 0, cl, strategy)"),
            "materializing range reads must collect from the per-query streaming boundary"
        );
        let projected_body = source
            .split("pub async fn range_read_projected_stream_all_with")
            .nth(1)
            .and_then(|rest| rest.split("/// Read up to `limit` partitions").next())
            .expect("projected streaming range-read body must be present");
        assert!(
            projected_body.contains("local_projected_range_stream")
                && projected_body.contains("coordinate_range_read_projected_stream_all_with"),
            "projected scans must expose a stream and fail clearly when cluster semantics would under-read"
        );
    }

    // ── Accord per-key replica resolution (ADR-021) ───────────────────────────
    // The write path owns replica placement; the CQL/PG front-ends ask it for a
    // key's Accord participant set rather than resolving the ring themselves.

    fn simple_replication(rf: usize) -> ferrosa_schema::metadata::keyspace::ReplicationParams {
        ferrosa_schema::metadata::keyspace::ReplicationParams {
            strategy: "SimpleStrategy".to_string(),
            options: std::collections::HashMap::from([(
                "replication_factor".to_string(),
                rf.to_string(),
            )]),
        }
    }

    fn ring_node(addr: &str) -> crate::raft::NodeInfo {
        crate::raft::NodeInfo {
            host_id: uuid::Uuid::new_v4(),
            addr: addr.to_string(),
            data_center: "dc1".to_string(),
            rack: "rack1".to_string(),
            state: crate::raft::NodeState::Normal,
            cql_broadcast: None,
        }
    }

    #[test]
    fn accord_replicas_for_key_is_none_outside_cluster_mode() {
        // Standalone/pair/degraded modes have no ring, so the resolver yields
        // None and the caller falls back to its local/all-live-peers set rather
        // than guessing a placement.
        let params = simple_replication(3);
        assert_eq!(
            WritePath::unavailable()
                .accord_replicas_for_key(b"some-partition-key", &params)
                .expect("a valid strategy parses"),
            None
        );
    }

    /// The serving set of a table tombstone is the **whole ring**, not the
    /// reserved key's RF replica set. `all_serving_host_ids` returns every ring
    /// member's host id, so a `TRUNCATE` fanned out over it reaches nodes the
    /// key's RF subset would miss — the exact resurrection case. Only a cluster
    /// has a ring; other modes return `None` and write locally.
    #[test]
    fn all_serving_host_ids_returns_the_whole_ring_not_the_rf_subset() {
        use ferrosa_net::peer::{PeerEventListener, PeerManager};
        use ferrosa_net::rpc::handler::PeerId;

        struct NoopListener;
        impl PeerEventListener for NoopListener {
            fn on_peer_connected(&self, _: PeerId) {}
            fn on_peer_disconnected(&self, _: PeerId) {}
            fn on_peer_suspected(&self, _: PeerId) {}
            fn on_peer_recovered(&self, _: uuid::Uuid) {}
            fn on_peer_failed(&self, _: uuid::Uuid) {}
        }

        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let mut ring = crate::ring::TokenRing::new();
        let mut host_ids = Vec::new();
        for (id, addr, token) in [
            (1u64, "10.0.0.1:7000", -3_000_000_000_000_000_000i64),
            (2, "10.0.0.2:7000", 0),
            (3, "10.0.0.3:7000", 3_000_000_000_000_000_000),
        ] {
            let host_id = uuid::Uuid::from_u128(id as u128);
            host_ids.push(host_id);
            ring.add_node(
                id,
                crate::raft::NodeInfo {
                    host_id,
                    addr: addr.to_string(),
                    data_center: "dc1".to_string(),
                    rack: "rack1".to_string(),
                    state: crate::raft::NodeState::Normal,
                    cql_broadcast: None,
                },
            );
            ring.assign_tokens(id, &[token]);
        }

        let coordinator = ClusterCoordinator::new(
            std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(ring)),
            std::sync::Arc::new(PeerManager::new(
                std::sync::Arc::new(ferrosa_net::config::NetConfig::default()),
                uuid::Uuid::new_v4(),
                std::sync::Arc::new(NoopListener),
            )),
            1,
            storage,
            3,
            ConsistencyLevel::One,
        );
        let write_path = WritePath::cluster(std::sync::Arc::new(coordinator));

        // All three ring members, regardless of the reserved key's RF (which for
        // RF < node count is a proper subset and would miss a node).
        let mut got = write_path
            .all_serving_host_ids()
            .expect("cluster has a ring");
        got.sort_unstable();
        let mut expected = host_ids;
        expected.sort_unstable();
        assert_eq!(
            got, expected,
            "the serving set must be the WHOLE ring, not the reserved key's RF subset"
        );

        // Only a cluster ring can enumerate the serving set; other modes write
        // locally (already table-wide).
        assert_eq!(WritePath::unavailable().all_serving_host_ids(), None);
    }

    #[test]
    fn accord_replicas_for_key_fails_loud_on_bad_strategy() {
        // An unparseable replication strategy must surface an error, never
        // silently resolve to an empty/default replica set (fail loud).
        let params = ferrosa_schema::metadata::keyspace::ReplicationParams {
            strategy: "NoSuchStrategy".to_string(),
            options: std::collections::HashMap::new(),
        };
        assert!(
            WritePath::unavailable()
                .accord_replicas_for_key(b"k", &params)
                .is_err(),
            "unknown replication strategy must fail loud"
        );
    }

    #[test]
    fn accord_replicas_for_key_resolves_rf_subset_in_cluster_mode() {
        // Token-aware: over a 3-node ring with RF=2, a key resolves to exactly
        // its two owning replicas — a proper subset of the cluster, not "all
        // live peers". This is what makes the live Accord path RF-correct.
        use ferrosa_net::peer::{PeerEventListener, PeerManager};
        use ferrosa_net::rpc::handler::PeerId;

        struct NoopListener;
        impl PeerEventListener for NoopListener {
            fn on_peer_connected(&self, _: PeerId) {}
            fn on_peer_disconnected(&self, _: PeerId) {}
            fn on_peer_suspected(&self, _: PeerId) {}
            fn on_peer_recovered(&self, _: uuid::Uuid) {}
            fn on_peer_failed(&self, _: uuid::Uuid) {}
        }

        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());

        let mut ring = crate::ring::TokenRing::new();
        let n1 = ring_node("10.0.0.1:7000");
        let n2 = ring_node("10.0.0.2:7000");
        let n3 = ring_node("10.0.0.3:7000");
        let members = [n1.host_id, n2.host_id, n3.host_id];
        ring.add_node(1, n1);
        ring.add_node(2, n2);
        ring.add_node(3, n3);
        ring.assign_tokens(1, &[-3_000_000_000_000_000_000]);
        ring.assign_tokens(2, &[0]);
        ring.assign_tokens(3, &[3_000_000_000_000_000_000]);

        let coordinator = ClusterCoordinator::new(
            std::sync::Arc::new(arc_swap::ArcSwap::from_pointee(ring)),
            std::sync::Arc::new(PeerManager::new(
                std::sync::Arc::new(ferrosa_net::config::NetConfig::default()),
                uuid::Uuid::new_v4(),
                std::sync::Arc::new(NoopListener),
            )),
            1,
            storage,
            2,
            ConsistencyLevel::One,
        );
        let write_path = WritePath::cluster(std::sync::Arc::new(coordinator));

        let params = simple_replication(2);
        let replicas = write_path
            .accord_replicas_for_key(b"some-partition-key", &params)
            .expect("a valid strategy parses")
            .expect("cluster mode resolves a concrete replica set");

        assert_eq!(replicas.len(), 2, "RF=2 → exactly two owning replicas");
        assert!(
            replicas.iter().all(|r| members.contains(r)),
            "every resolved replica must be a ring member"
        );
    }

    // ---- resume-filter fail-loud on non-monotonic delivery (t_a0f922a3) ----

    fn resume_row(clustering: &[u8]) -> Row {
        Row {
            clustering: clustering.to_vec(),
            cells: vec![(0, CellValue::live(b"v".to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        }
    }

    fn resume_partition(key: &[u8], clusterings: &[&[u8]]) -> Partition {
        Partition {
            key: DecoratedKey::new(PartitionKey::new(key.to_vec())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: clusterings
                .iter()
                .map(|c| resume_row(c))
                .map(Arc::new)
                .collect(),
        }
    }

    /// A mis-sorted SSTable delivers a wide partition as two concatenated
    /// ascending runs. On a resumed page the second run restarts BELOW the
    /// resume clustering; the resume filter would silently drop it and
    /// under-deliver the page. The stream MUST fail loud instead.
    #[tokio::test]
    async fn resume_filtered_stream_fails_loud_on_non_monotonic_resume_partition() {
        let key = b"P";
        // run 1: 0x10,0x20,0x30 (all > resume_ck 0x05, kept); then run 2 restarts
        // at 0x01 (< resume_ck, would be silently dropped) — a regression.
        let frag1 = resume_partition(key, &[&[0x10], &[0x20], &[0x30]]);
        let frag2 = resume_partition(key, &[&[0x01], &[0x02]]);
        let items: Vec<crate::error::Result<Partition>> = vec![Ok(frag1), Ok(frag2)];
        let stream: PartitionResultStream = Box::pin(futures::stream::iter(items));
        let resume = ScanResume {
            key: DecoratedKey::new(PartitionKey::new(key.to_vec())),
            clustering: Some(vec![0x05]),
        };
        let mut out = resume_filtered_stream(
            stream,
            Some(&resume),
            ferrosa_common::ClusteringComparator::from_types(["blob"]),
        );
        let mut saw_err = false;
        while let Some(item) = out.next().await {
            if let Err(e) = item {
                let msg = format!("{e}");
                assert!(msg.contains("non-monotonic"), "unexpected error: {e}");
                // The hex previews in the message are the operator's only clue
                // about which clusterings regressed: lowercase, two digits per
                // byte, straight from the bytes (T6 replaced the per-byte
                // `format!` with a table-driven encoder).
                assert!(
                    msg.contains("prev=30 > next=01"),
                    "hex preview changed: {e}"
                );
                saw_err = true;
                break;
            }
        }
        assert!(
            saw_err,
            "resume_filtered_stream MUST fail loud on a non-monotonic resume partition, \
             not silently drop the regressed run"
        );
    }

    /// The common case: a monotonic stream whose prefix (`<= resume_ck`) is the
    /// already-delivered rows. The filter drops the prefix and delivers the
    /// tail with NO error — the guard is inert in steady state.
    #[tokio::test]
    async fn resume_filtered_stream_passes_monotonic_prefix_drop() {
        let key = b"P";
        // ascending: 0x01,0x05 are the already-delivered prefix (<= 0x05, dropped);
        // 0x06,0x07 are new (> 0x05, kept). Strictly monotonic across fragments.
        let frag1 = resume_partition(key, &[&[0x01], &[0x05]]);
        let frag2 = resume_partition(key, &[&[0x06], &[0x07]]);
        let items: Vec<crate::error::Result<Partition>> = vec![Ok(frag1), Ok(frag2)];
        let stream: PartitionResultStream = Box::pin(futures::stream::iter(items));
        let resume = ScanResume {
            key: DecoratedKey::new(PartitionKey::new(key.to_vec())),
            clustering: Some(vec![0x05]),
        };
        let mut out = resume_filtered_stream(
            stream,
            Some(&resume),
            ferrosa_common::ClusteringComparator::from_types(["blob"]),
        );
        let mut delivered: Vec<u8> = Vec::new();
        while let Some(item) = out.next().await {
            let p = item.expect("monotonic prefix drop must not error");
            for r in &p.rows {
                delivered.push(r.clustering[0]);
            }
        }
        assert_eq!(
            delivered,
            vec![0x06, 0x07],
            "only rows strictly greater than the resume clustering survive"
        );
    }

    // ── Bounded projected cluster scan (partition_limit on the cluster path) ──

    fn frag(key_byte: u8, row_count: usize) -> Partition {
        let key = DecoratedKey::new(PartitionKey::new(vec![key_byte]));
        let rows: Vec<ferrosa_sstable::types::Row> = (0..row_count)
            .map(|i| ferrosa_sstable::types::Row {
                clustering: vec![i as u8],
                cells: vec![],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1),
            })
            .collect();
        Partition {
            key,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: rows.into_iter().map(Arc::new).collect(),
        }
    }

    /// A bound of `N` yields AT MOST `N` distinct partition keys. This is the
    /// property `LIMIT` needs: without it the cluster path refused the query.
    #[tokio::test]
    async fn bounded_projected_stream_yields_at_most_the_bound() {
        let inner: ClusterPartitionStream = Box::pin(futures::stream::iter(vec![
            Ok(frag(1, 1)),
            Ok(frag(2, 1)),
            Ok(frag(3, 1)),
            Ok(frag(4, 1)),
        ]));
        let out: Vec<_> = bounded_partition_stream(inner, 2)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("no error"))
            .collect();
        assert_eq!(out.len(), 2, "a bound of 2 must yield 2 partitions");
        assert_eq!(out[0].key, frag(1, 1).key);
        assert_eq!(out[1].key, frag(2, 1).key);
    }

    /// A bound of `1` still yields ONE WHOLE partition — never a partial one.
    /// This is the invariant that stops the bound corrupting a result: fragments
    /// of a key arrive consecutively, so folding them is always allowed.
    #[tokio::test]
    async fn bounded_projected_stream_folds_whole_partitions() {
        // Partition 1 arrives as three fragments (1 row + 2 rows + 1 row = 4);
        // partition 2 must not be started.
        let inner: ClusterPartitionStream = Box::pin(futures::stream::iter(vec![
            Ok(frag(1, 1)),
            Ok(frag(1, 2)),
            Ok(frag(1, 1)),
            Ok(frag(2, 5)),
        ]));
        let out: Vec<_> = bounded_partition_stream(inner, 1)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("no error"))
            .collect();
        assert_eq!(out.len(), 1, "bound of 1 yields exactly one partition");
        assert_eq!(
            out[0].rows.len(),
            4,
            "every row of the bounded partition must survive the fold"
        );
        assert_eq!(out[0].key, frag(1, 1).key);
    }

    /// Fewer partitions than the bound: everything is returned, and the last
    /// partition is flushed after the stream ends (the `current` tail).
    #[tokio::test]
    async fn bounded_projected_stream_returns_everything_under_the_bound() {
        let inner: ClusterPartitionStream =
            Box::pin(futures::stream::iter(vec![Ok(frag(1, 1)), Ok(frag(2, 1))]));
        let out: Vec<_> = bounded_partition_stream(inner, 10)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("no error"))
            .collect();
        assert_eq!(out.len(), 2, "under the bound, nothing is dropped");
    }

    /// A failing fragment is SURFACED. A bound must never turn a replica failure
    /// into a silently short page.
    #[tokio::test]
    async fn bounded_projected_stream_surfaces_fragment_errors() {
        let inner: ClusterPartitionStream = Box::pin(futures::stream::iter(vec![
            Ok(frag(1, 1)),
            Err(ClusterError::Internal("replica dropped mid-stream".into())),
            Ok(frag(2, 1)),
        ]));
        let items: Vec<_> = bounded_partition_stream(inner, 10).collect().await;
        assert!(
            items.iter().any(|r| r.is_err()),
            "the failure must reach the caller, not be swallowed as an early end"
        );
    }

    /// A zero bound must not mean "return nothing" — it floors at 1, matching
    /// `range_read_limited`.
    #[tokio::test]
    async fn bounded_projected_stream_floors_a_zero_bound_at_one() {
        let inner: ClusterPartitionStream =
            Box::pin(futures::stream::iter(vec![Ok(frag(1, 1)), Ok(frag(2, 1))]));
        let out: Vec<_> = bounded_partition_stream(inner, 0)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("no error"))
            .collect();
        assert_eq!(out.len(), 1, "a zero bound floors at one partition");
    }

    #[test]
    fn partition_bound_reached_is_the_emitted_versus_bound_rule() {
        assert!(!partition_bound_reached(0, 1));
        assert!(partition_bound_reached(1, 1));
        assert!(partition_bound_reached(2, 1));
        assert!(!partition_bound_reached(9, 10));
        assert!(partition_bound_reached(10, 10));
    }
}

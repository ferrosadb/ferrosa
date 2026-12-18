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

//! Server-side inbound dispatch for `RangeReadStreamRequest`.
//!
//! Registered with [`HandlerRegistry`] on every node so an inbound
//! request from a coordinator triggers a streaming response. The
//! [`RpcHandler::handle`] entry point decodes the request, spawns a
//! tokio task to do the actual storage read + frame emission via
//! [`super::stream_producer::stream_range_response`], and returns
//! `None` immediately — the streaming response goes out through the
//! [`ChunkSink`] (production: `PeerManager::fire` on `Lane::Bulk`).
//!
//! Decode failures and storage errors emit a `RangeReadStreamDone`
//! with `truncated = true` and stop the stream. The coordinator treats
//! that terminator as an error for the overall read, so corrupt SSTable
//! data cannot be silently converted into a successful partial result.
//!
//! [`HandlerRegistry`]: ferrosa_net::rpc::handler::HandlerRegistry

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use dashmap::DashMap;
use futures::stream::{Stream, StreamExt};
use tokio_util::sync::CancellationToken;

use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;
use ferrosa_net::rpc::handler::{PeerId, RpcHandler};
use ferrosa_net::task_pool::TaskPool;
use ferrosa_sstable::types::Partition;
use ferrosa_storage::column_layout::{ColumnLayout, LayoutMapping, UnknownColumn};
use ferrosa_storage::TableId;

use super::stream_producer::ChunkSink;
use crate::raft::handlers::{
    IndexReadInPartitionStreamRequestPayload, RangeReadStreamCancelPayload,
    RangeReadStreamDonePayload, RangeReadStreamHeartbeatPayload, RangeReadStreamRequestPayload,
};

/// How often to emit a `RangeReadStreamHeartbeat` while a slow
/// storage read blocks. Picked smaller than the coordinator's idle
/// timeout (10s) with margin for tokio scheduling jitter and wire
/// transit; a producer that misses three intervals indicates a real
/// stall.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);

/// Longest a responder waits for ONE outbound frame (chunk, heartbeat or Done)
/// to be accepted by its sink before abandoning the request.
///
/// Chunk sends are fire-and-forget, so the lane's request deadline does not
/// apply to them: `fire` can wait in the lane's pending queue, or on a full
/// socket, for as long as the requesting node is stuck. While the handler
/// waits it is not pulling its local storage stream, so the storage producer
/// stays parked in `blocking_send` -- holding its slot and, for an index walk,
/// the engine's `tables` read guard, which stalls every writer and then every
/// reader on the node. Matches the coordinator's idle budget
/// (`STREAMING_IDLE_TIMEOUT`, 30 s): by then the requester has given up on
/// this stream anyway.
pub(super) const STREAM_SINK_SEND_DEADLINE: Duration = Duration::from_secs(30);

/// Default ceiling on the number of clustered rows packed into one stream
/// chunk frame. Matches `ferrosa_storage::range_merger`'s default fragment
/// cap so a single full fragment flushes as one chunk. Env-tunable through
/// the same `FERROSA_RANGE_READ_ROWS_PER_FRAGMENT` knob that bounds the
/// producer, keeping the wire frame and the producer fragment aligned.
pub(crate) fn stream_chunk_row_cap() -> usize {
    // Delegates to `ferrosa_storage`'s resolver so the wire frame cap and the
    // producer fragment cap cannot drift: they are the SAME knob
    // (`FERROSA_RANGE_READ_ROWS_PER_FRAGMENT`) and a frame must be able to
    // carry one full fragment. Two independent `env::var` reads could disagree
    // the moment only one of them was overridden.
    ferrosa_storage::range_merger::rows_per_fragment()
}

/// Type alias for the per-partition async stream returned by
/// [`StreamRangeReader::range_iter`]. Each item is either a
/// successfully-decoded partition or a (recoverable) per-partition
/// error; producer-fatal errors come back as `Err` from the
/// `range_iter` call itself.
pub type PartitionStream<'a> =
    Pin<Box<dyn Stream<Item = ferrosa_common::Result<Partition>> + Send + 'a>>;

/// Storage surface the request handler pulls from. ADR-020 contract:
/// the reader yields partitions one at a time through an async
/// `Stream`, so the handler's resident memory is bounded by
/// `chunk_size` regardless of total table size. There is no
/// Vec-returning method; materializing the whole partition list at
/// any layer above the per-source iterator is the very antipattern
/// this trait exists to prevent.
pub trait StreamRangeReader: Send + Sync {
    /// Open a lazy stream of every partition in `table_id`,
    /// in token order. Returns `Err` for synchronous open-time
    /// failures (table not found, etc.); per-partition decode
    /// failures surface inside the stream and fail the overall scan
    /// through a truncated Done frame.
    fn range_iter<'a>(
        &'a self,
        table_id: &TableId,
        projected_regular_ordinals: Option<&'a [u16]>,
        start: Option<&'a ferrosa_common::key::DecoratedKey>,
    ) -> ferrosa_common::Result<PartitionStream<'a>>;

    /// Open a lazy stream over one secondary-index key, in row order —
    /// `(partition key, clustering)` — strictly after `after` when given (the
    /// last row the previous page delivered). Implementations must visit
    /// postings incrementally; returning a materialized result vector defeats
    /// the purpose of the stream protocol.
    fn index_iter<'a>(
        &'a self,
        _table_id: &TableId,
        _index_name: &str,
        _index_key: &[u8],
        _after: Option<&ferrosa_index::RowPosition>,
    ) -> ferrosa_common::Result<PartitionStream<'a>> {
        Err(ferrosa_common::Error::InvalidData(
            "streaming index reads are not supported by this reader".into(),
        ))
    }

    /// Open a lazy stream over the rows of ONE partition matching a
    /// secondary-index key, in clustering order, strictly after the
    /// clustering `after` when given. Same contract as
    /// [`Self::index_iter`]: postings are visited incrementally, never
    /// collected.
    fn index_partition_iter<'a>(
        &'a self,
        _table_id: &TableId,
        _index_name: &str,
        _index_key: &[u8],
        _partition_key: &[u8],
        _after: Option<&[u8]>,
    ) -> ferrosa_common::Result<PartitionStream<'a>> {
        Err(ferrosa_common::Error::InvalidData(
            "streaming keyed index reads are not supported by this reader".into(),
        ))
    }

    /// Monotonic I/O progress behind this reader's walks (bytes downloaded by
    /// rehydration, for the engine). A walk that yields no rows while this
    /// advances is waiting on I/O, not stuck, and may still heartbeat.
    /// Readers with no I/O of their own report a constant.
    fn io_progress(&self) -> u64 {
        0
    }

    /// The clustering order of `table_id`'s rows (t_8f93be9a). A resumed
    /// range read drops the already-delivered rows `<=` the resume
    /// clustering in this order. A reader that cannot say refuses resumed
    /// reads rather than guess an order.
    fn clustering_order(
        &self,
        table_id: &TableId,
    ) -> ferrosa_common::Result<ferrosa_common::ClusteringComparator> {
        Err(ferrosa_common::Error::InvalidData(format!(
            "this reader does not know the clustering order of {table_id}"
        )))
    }

    /// The columns this reader's cell ordinals stand for now. Opening a range
    /// fixes the layout of the whole stream; an index walk reads each row
    /// under the layout of that moment. A reader that cannot say refuses a
    /// request that names the requester's layout.
    fn column_layout(&self, table_id: &TableId) -> ferrosa_common::Result<Arc<ColumnLayout>> {
        Err(ferrosa_common::Error::InvalidData(format!(
            "this reader does not know the column layout of {table_id}"
        )))
    }
}

impl StreamRangeReader for Arc<ferrosa_storage::StorageEngine> {
    fn clustering_order(
        &self,
        table_id: &TableId,
    ) -> ferrosa_common::Result<ferrosa_common::ClusteringComparator> {
        ferrosa_storage::StorageEngine::clustering_order(self.as_ref(), table_id).ok_or_else(|| {
            ferrosa_common::Error::InvalidData(format!(
                "no local schema for {table_id}: cannot order its clustering keys"
            ))
        })
    }

    fn column_layout(&self, table_id: &TableId) -> ferrosa_common::Result<Arc<ColumnLayout>> {
        ferrosa_storage::StorageEngine::column_layout(self.as_ref(), table_id)
    }

    fn range_iter<'a>(
        &'a self,
        table_id: &TableId,
        projected_regular_ordinals: Option<&'a [u16]>,
        start: Option<&'a ferrosa_common::key::DecoratedKey>,
    ) -> ferrosa_common::Result<PartitionStream<'a>> {
        // ADR-020 Phase 2 backing: the FRAGMENTED range iterators back the
        // replica stream. They k-way merge across memtable + flushing
        // memtable + per-SSTable iterators AND, crucially, stream a single
        // wide partition's rows in bounded fragments (<= K rows each), so
        // resident memory is `O(num_sources + K)` rows regardless of
        // partition width — not `O(widest_partition_rows)`. A single
        // multi-million-row inverted-index partition (one hot term) is what
        // OOM-killed replicas on a full-table `SELECT *`; this is the fix.
        // The fragments carry the partition header only on the first
        // fragment, so the coordinator's per-partition row bridge reproduces
        // the merged partition byte-for-byte.
        if let Some(wanted) = projected_regular_ordinals {
            Ok(
                ferrosa_storage::StorageEngine::range_iter_projected_fragmented(
                    self.as_ref(),
                    table_id,
                    wanted.to_vec(),
                    start,
                    None,
                )
                .map(|r| r.map(Arc::unwrap_or_clone))
                .boxed(),
            )
        } else {
            Ok(ferrosa_storage::StorageEngine::range_iter_fragmented(
                self.as_ref(),
                table_id,
                start,
                None,
            )
            .map(|r| r.map(Arc::unwrap_or_clone))
            .boxed())
        }
    }

    fn index_iter<'a>(
        &'a self,
        table_id: &TableId,
        index_name: &str,
        index_key: &[u8],
        after: Option<&ferrosa_index::RowPosition>,
    ) -> ferrosa_common::Result<PartitionStream<'a>> {
        let key = ferrosa_index::IndexKey(index_key.to_vec());
        Ok(self.read_by_index_stream_after(table_id, index_name, &key, after.cloned()))
    }

    fn index_partition_iter<'a>(
        &'a self,
        table_id: &TableId,
        index_name: &str,
        index_key: &[u8],
        partition_key: &[u8],
        after: Option<&[u8]>,
    ) -> ferrosa_common::Result<PartitionStream<'a>> {
        let key = ferrosa_index::IndexKey(index_key.to_vec());
        Ok(self.read_by_index_in_partition_stream_after(
            table_id,
            index_name,
            &key,
            partition_key,
            after.map(<[u8]>::to_vec),
        ))
    }

    fn io_progress(&self) -> u64 {
        ferrosa_storage::metrics::object_store_download_progress()
    }
}

/// Pure request handler — separated from the `RpcHandler` impl so
/// tests can drive it with an in-memory sink + reader.
///
/// On storage error: emits a single `RangeReadStreamDone` with
/// `truncated = true` and `total_chunks = 0` so the coordinator
/// gets a clean terminator and marks the replica's contribution as
/// partial.
pub async fn handle_stream_request<R, S>(
    req: RangeReadStreamRequestPayload,
    reader: Arc<R>,
    sink: &S,
    chunk_size: usize,
) where
    R: StreamRangeReader + 'static,
    S: ChunkSink,
{
    handle_stream_request_with_cancel(req, reader, sink, chunk_size, CancellationToken::new())
        .await;
}

pub async fn handle_stream_request_with_cancel<R, S>(
    req: RangeReadStreamRequestPayload,
    reader: Arc<R>,
    sink: &S,
    chunk_size: usize,
    cancel: CancellationToken,
) where
    R: StreamRangeReader + 'static,
    S: ChunkSink,
{
    pump_stream_request(
        req,
        None,
        RequesterRowOrder::Typed.into(),
        reader,
        sink,
        chunk_size,
        cancel,
    )
    .await;
}

/// The clustering order a range-read requester merges replica rows in, which
/// is the order its replicas must stream each partition in (t_f8252859).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequesterRowOrder {
    /// The table's typed order (clustering-order version 2, this build).
    Typed,
    /// Raw clustering bytes: a requester that did not advertise
    /// [`ferrosa_net::handshake::CAP_CLUSTERING_ORDER_V2`], such as 0.38.10.
    RawBytes,
}

impl RequesterRowOrder {
    /// The order to stream to a requester that advertised `capabilities`.
    /// Unknown counts as an old build: raw bytes are what such a requester
    /// pairs correctly, and a typed-order requester re-orders any fragment it
    /// receives (`TokenRowPuller::load_fragment`), so the safe side is bytes.
    pub fn from_capabilities(capabilities: Option<u32>) -> Self {
        let bit = ferrosa_net::handshake::CAP_CLUSTERING_ORDER_V2;
        match capabilities {
            Some(capabilities) if capabilities & bit == bit => Self::Typed,
            _ => Self::RawBytes,
        }
    }
}

/// How a requester reads the rows it is sent.
pub struct StreamRequester {
    pub row_order: RequesterRowOrder,
    /// The columns its ordinals stand for, in the request's projection and in
    /// the rows it receives. `None`: a build that does not say, which is sent
    /// this node's ordinals (t_91e466cd).
    pub layout: Option<ColumnLayout>,
}

impl From<RequesterRowOrder> for StreamRequester {
    fn from(row_order: RequesterRowOrder) -> Self {
        Self {
            row_order,
            layout: None,
        }
    }
}

/// [`handle_stream_request_with_cancel`] for a requester that merges in its
/// own row order. A range read for a [`RequesterRowOrder::RawBytes`] requester
/// streams each partition in raw byte order, resumes by raw bytes, and ends
/// with a truncated `Done` (the requester fails the read) when a partition
/// spans fragments out of byte order, rather than hand it rows it would
/// duplicate. Index walks stream as they are (t_b81c9e34).
pub async fn handle_stream_request_for_requester<R, S>(
    req: RangeReadStreamRequestPayload,
    requester: impl Into<StreamRequester>,
    reader: Arc<R>,
    sink: &S,
    chunk_size: usize,
    cancel: CancellationToken,
) where
    R: StreamRangeReader + 'static,
    S: ChunkSink,
{
    pump_stream_request(
        req,
        None,
        requester.into(),
        reader,
        sink,
        chunk_size,
        cancel,
    )
    .await;
}

/// Put one fragment's rows in raw byte order for a requester that merges in
/// that order, and refuse a fragment that starts at or below the previous
/// fragment's last row of the same partition: re-sorting across fragments
/// would mean holding the whole partition, and sending it would make the
/// requester duplicate or misorder rows. `last_pos` is the producer's position
/// after the last row it emitted.
fn order_fragment_as_raw_bytes(
    partition: &mut Partition,
    bytes: &ferrosa_common::ClusteringComparator,
    last_pos: Option<&(Vec<u8>, Vec<u8>)>,
) -> Result<(), String> {
    ferrosa_storage::merge::ensure_rows_strictly_ordered(&mut partition.rows, bytes);
    let (Some((pk, last_ck)), Some(first)) = (last_pos, partition.rows.first()) else {
        return Ok(());
    };
    let continues = pk.as_slice() == partition.key.key.as_bytes();
    if continues && !last_ck.is_empty() && !bytes.compare(&first.clustering, last_ck).is_gt() {
        return Err(format!(
            "partition {} spans fragments out of raw byte order; a requester without \
             CAP_CLUSTERING_ORDER_V2 (such as 0.38.10) would duplicate or misorder its rows \
             (t_f8252859, t_b96e9ac8)",
            hex_prefix(pk)
        ));
    }
    Ok(())
}

/// The first bytes of a key, hex, for a log line.
fn hex_prefix(bytes: &[u8]) -> String {
    let shown = &bytes[..bytes.len().min(16)];
    shown.iter().map(|b| format!("{b:02x}")).collect()
}

/// Serve a streaming KEYED index read (`IndexReadInPartitionStreamRequest`)
/// through the same producer as a range or global index stream: bounded
/// chunk frames, progress-gated heartbeats, a `max_chunks` window ended by a
/// `Done` carrying the resume position, and cancellation. The partition's
/// matches stream from [`StreamRangeReader::index_partition_iter`]; a
/// continuation's `after_clustering` resumes strictly after the last row the
/// previous window delivered.
pub async fn handle_keyed_index_stream_request_with_cancel<R, S>(
    keyed: IndexReadInPartitionStreamRequestPayload,
    layout: Option<ColumnLayout>,
    reader: Arc<R>,
    sink: &S,
    chunk_size: usize,
    cancel: CancellationToken,
) where
    R: StreamRangeReader + 'static,
    S: ChunkSink,
{
    let IndexReadInPartitionStreamRequestPayload {
        request_id,
        keyspace,
        table,
        index_name,
        index_key,
        partition_key,
        after_clustering,
        max_chunks,
    } = keyed;
    // The framing is the range stream's; its resume fields carry the cursor
    // so the shared within-partition filter and the Done resume position
    // apply unchanged.
    let req = RangeReadStreamRequestPayload {
        request_id,
        keyspace,
        table,
        index_name: Some(index_name),
        index_key: Some(index_key),
        projected_regular_ordinals: None,
        start_key: after_clustering.as_ref().map(|_| partition_key.clone()),
        start_clustering: after_clustering,
        max_chunks,
    };
    if max_chunks == 0 {
        // An unbounded window fire-hoses the coordinator's bounded route;
        // refuse it loudly rather than serve it.
        tracing::warn!(
            request_id,
            "keyed index stream request without a window (max_chunks = 0); refusing"
        );
        send_truncated_done(&req, sink, &cancel).await;
        return;
    }
    pump_stream_request(
        req,
        Some(partition_key),
        StreamRequester {
            row_order: RequesterRowOrder::Typed,
            layout,
        },
        reader,
        sink,
        chunk_size,
        cancel,
    )
    .await;
}

/// How one attempt to serve a stream numbers its columns.
struct StreamLayout {
    /// This node's layout when the attempt began; `None` when the requester
    /// named none and nothing is renumbered.
    own: Option<Arc<ColumnLayout>>,
    /// The projection, in this node's ordinals.
    projection: Option<Vec<u16>>,
    /// From this node's ordinals to the requester's.
    rows: LayoutMapping,
}

impl StreamLayout {
    fn plan<R: StreamRangeReader>(
        reader: &R,
        table_id: &TableId,
        req: &RangeReadStreamRequestPayload,
        requester: Option<&ColumnLayout>,
    ) -> Result<Self, String> {
        let Some(theirs) = requester else {
            return Ok(Self {
                own: None,
                projection: req.projected_regular_ordinals.clone(),
                rows: crate::row_layout::mapping(None, None),
            });
        };
        let own = reader.column_layout(table_id).map_err(|e| e.to_string())?;
        let projection = match &req.projected_regular_ordinals {
            Some(wanted) => Some(
                theirs
                    .mapping_to(&own)
                    .map_projection(wanted)
                    .map_err(|e| format!("projection: {e}"))?,
            ),
            None => None,
        };
        Ok(Self {
            projection,
            rows: crate::row_layout::mapping(Some(&own), Some(theirs)),
            own: Some(own),
        })
    }

    /// Whether this node still numbers its columns as it did at the start.
    fn is_current<R: StreamRangeReader>(&self, reader: &R, table_id: &TableId) -> bool {
        self.own.as_ref().is_none_or(|own| {
            reader
                .column_layout(table_id)
                .is_ok_and(|now| Arc::ptr_eq(&now, own) || now == *own)
        })
    }
}

/// How one attempt to serve a stream ended.
#[derive(PartialEq, Eq)]
enum Pumped {
    /// The request was answered, refused or abandoned.
    Ended,
    /// This node's columns changed before any row was sent: start over.
    LayoutChanged,
}

/// Attempts before a stream whose table keeps being altered is refused.
const LAYOUT_ATTEMPTS: usize = 5;

/// The producer behind every stream request. Starts over, up to
/// [`LAYOUT_ATTEMPTS`] times, when an ALTER on this node changes what its
/// ordinals mean before the first row goes out.
async fn pump_stream_request<R, S>(
    req: RangeReadStreamRequestPayload,
    keyed_partition: Option<Vec<u8>>,
    requester: StreamRequester,
    reader: Arc<R>,
    sink: &S,
    chunk_size: usize,
    cancel: CancellationToken,
) where
    R: StreamRangeReader + 'static,
    S: ChunkSink,
{
    for _ in 0..LAYOUT_ATTEMPTS {
        let pumped = pump_stream_once(
            &req,
            keyed_partition.as_deref(),
            &requester,
            &reader,
            sink,
            chunk_size,
            &cancel,
        )
        .await;
        if pumped == Pumped::Ended {
            return;
        }
    }
    tracing::warn!(
        request_id = req.request_id,
        keyspace = req.keyspace,
        table = req.table,
        "stream request: refused: the table's columns changed during each of \
         {LAYOUT_ATTEMPTS} attempts"
    );
    send_truncated_done(&req, sink, &cancel).await;
}

/// Open the source `req` names — scoped to `keyed_partition` for a keyed index
/// read — and pump it out in bounded, windowed chunk frames.
async fn pump_stream_once<R, S>(
    req: &RangeReadStreamRequestPayload,
    keyed_partition: Option<&[u8]>,
    requester: &StreamRequester,
    reader: &Arc<R>,
    sink: &S,
    chunk_size: usize,
    cancel: &CancellationToken,
) -> Pumped
where
    R: StreamRangeReader + 'static,
    S: ChunkSink,
{
    assert!(chunk_size >= 1, "chunk_size must be >= 1");

    // A range read for a requester that merges in raw byte order gets each
    // partition in that order (t_f8252859); index walks are left as they are.
    let raw_bytes = (requester.row_order == RequesterRowOrder::RawBytes
        && req.index_name.is_none())
    .then(|| ferrosa_common::ClusteringComparator::from_types(["blob"]));

    let table_id = TableId::new(&req.keyspace, &req.table);

    // Inclusive lower-bound key for a resumed page (`None` on the first page).
    // Rebuild the DecoratedKey from the raw partition-key bytes so the remote
    // replica starts its fragmented iterator at the same token+key the
    // coordinator's resume cursor encodes.
    let start_key = req.start_key.as_ref().map(|bytes| {
        ferrosa_common::key::DecoratedKey::new(ferrosa_common::key::PartitionKey::from(
            bytes.as_slice(),
        ))
    });

    // An index read resumes strictly AFTER the last row the previous page
    // delivered, carried as its partition key + clustering (empty for a table
    // without clustering columns). Unlike a range read's inclusive start key,
    // both halves are the cursor, so an index request with only one is refused.
    let index_after = match (&req.start_key, &req.start_clustering) {
        (Some(partition_key), Some(clustering_key)) => Some(ferrosa_index::RowPosition {
            partition_key: partition_key.clone(),
            clustering_key: clustering_key.clone(),
        }),
        _ => None,
    };

    let layout =
        match StreamLayout::plan(reader.as_ref(), &table_id, req, requester.layout.as_ref()) {
            Ok(layout) => layout,
            Err(why) => {
                crate::row_layout::note_refused();
                tracing::warn!(
                    request_id = req.request_id,
                    keyspace = req.keyspace,
                    table = req.table,
                    "stream request: cannot answer in the requester's columns: {why}"
                );
                send_truncated_done(req, sink, cancel).await;
                return Pumped::Ended;
            }
        };

    // Open the lazy partition stream. Errors here are open-time
    // (table not found, etc.) — emit a truncated Done and bail.
    let stream_result = match (&req.index_name, &req.index_key, keyed_partition) {
        (Some(index_name), Some(index_key), Some(partition_key)) => reader.index_partition_iter(
            &table_id,
            index_name,
            index_key,
            partition_key,
            req.start_clustering.as_deref(),
        ),
        (Some(index_name), Some(index_key), None) => {
            reader.index_iter(&table_id, index_name, index_key, index_after.as_ref())
        }
        (None, None, None) => {
            reader.range_iter(&table_id, layout.projection.as_deref(), start_key.as_ref())
        }
        _ => Err(ferrosa_common::Error::InvalidData(
            "streaming index request must include both index_name and index_key".into(),
        )),
    };
    // A resumed range read filters by clustering order; resolve it up front
    // so an unknown order fails the request instead of mis-filtering rows.
    // A raw-bytes requester's resume clustering is its own last row in byte
    // order, so it is filtered by bytes.
    let resume_order = match (&req.start_clustering, &req.index_name) {
        (Some(_), None) if raw_bytes.is_some() => raw_bytes.clone(),
        (Some(_), None) => match reader.clustering_order(&table_id) {
            Ok(order) => Some(order),
            Err(e) => {
                tracing::warn!(
                    request_id = req.request_id,
                    keyspace = req.keyspace,
                    table = req.table,
                    "stream request: resume refused: {e}"
                );
                send_truncated_done(req, sink, cancel).await;
                return Pumped::Ended;
            }
        },
        _ => None,
    };
    let mut stream = match stream_result {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(
                request_id = req.request_id,
                keyspace = req.keyspace,
                table = req.table,
                "stream request: open failed: {e}"
            );
            send_truncated_done(req, sink, cancel).await;
            return Pumped::Ended;
        }
    };
    if !layout.is_current(reader.as_ref(), &table_id) {
        return Pumped::LayoutChanged;
    }
    // An index walk reads each row when it reaches it, so its layout can change
    // under the walk; a range was fixed when it opened.
    let recheck_layout = req.index_name.is_some();

    // Heartbeat ticker. Each tick that fires when the partition
    // stream is slow to yield emits a RangeReadStreamHeartbeat so
    // the coordinator's IdleTimeoutWatchdog sees activity. The
    // first tick is discarded — no point heartbeating before we've
    // even started waiting.
    let mut ticker = tokio::time::interval(HEARTBEAT_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    ticker.tick().await;

    // Bound each emitted chunk by TOTAL ROWS, not just partition/fragment
    // count. The fragmented range iterator already splits a wide partition
    // into `<= K`-row items, but `chunk_size` of them would still be
    // `chunk_size * K` rows in one wire frame. Flushing on a row threshold
    // keeps each chunk frame inside the Bulk lane envelope regardless of how
    // the fragments fall. The threshold is the per-fragment cap K (mirrored
    // from storage's default) so a single full fragment flushes promptly.
    let row_chunk_cap: usize = stream_chunk_row_cap();
    let mut heartbeat_seq: u32 = 0;
    let mut chunk_seq: u32 = 0;
    let mut batch: Vec<Partition> = Vec::with_capacity(chunk_size);
    let mut batch_rows: usize = 0;
    let mut total_chunks_emitted: u32 = 0;
    let mut stream_failed = false;
    // Position after the last emitted row: (partition key, clustering of the
    // last row in that partition emitted so far). Reported in `Done.resume`
    // when the producer stops at its `max_chunks` window so the coordinator
    // can continue the stream exactly one row past the boundary.
    let mut last_pos: Option<(Vec<u8>, Vec<u8>)> = None;
    // Flow-control window (t_a0f922a3 mode 2): `0` = unbounded.
    let max_chunks = req.max_chunks;
    let mut window_exhausted = false;
    // Heartbeat gate: a heartbeat means "this walk progressed since the last
    // one", never merely "this task is alive". `progress` is the items pulled
    // from the walk plus the reader's I/O progress (rehydrate bytes). A walk
    // stuck behind a lock moves neither, goes quiet, and the coordinator's
    // idle watchdog releases its merge -- including the coordinator's own
    // local walker, which the merge holds parked inside `tables.read()`.
    let mut items_pulled: u64 = 0;
    let mut last_heartbeat_progress = (items_pulled, reader.io_progress());
    let mut withholding = false;

    'pull: loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                tracing::debug!(
                    request_id = req.request_id,
                    total_chunks_emitted,
                    "stream request: cancelled"
                );
                return Pumped::Ended;
            }
            next = stream.next() => match next {
                Some(Ok(partition)) => {
                    items_pulled = items_pulled.saturating_add(1);
                    if recheck_layout && !layout.is_current(reader.as_ref(), &table_id) {
                        if last_pos.is_none() {
                            return Pumped::LayoutChanged;
                        }
                        // Which columns this row uses is unknown. Drop it and
                        // end the window after the last good one: the
                        // requester's next window reads it again.
                        stream_failed = max_chunks == 0;
                        window_exhausted = !stream_failed;
                        tracing::info!(
                            request_id = req.request_id,
                            keyspace = req.keyspace,
                            table = req.table,
                            resumable = window_exhausted,
                            "stream request: the columns changed during an index walk"
                        );
                        break 'pull;
                    }
                    let mut partition = match resume_filter_rows(partition, &start_key, req, resume_order.as_ref()) {
                        Some(p) => p,
                        None => continue,
                    };
                    match layout.rows.map_partition(&mut partition, UnknownColumn::Omit) {
                        Ok(omitted) => crate::row_layout::note_omitted(omitted),
                        Err(why) => {
                            crate::row_layout::note_refused();
                            tracing::warn!(
                                request_id = req.request_id,
                                keyspace = req.keyspace,
                                table = req.table,
                                "stream request: cannot answer in the requester's columns: {why}"
                            );
                            batch.clear();
                            total_chunks_emitted = 0;
                            stream_failed = true;
                            break 'pull;
                        }
                    }
                    if let Some(bytes) = raw_bytes.as_ref() {
                        if let Err(why) = order_fragment_as_raw_bytes(&mut partition, bytes, last_pos.as_ref()) {
                            tracing::warn!(
                                request_id = req.request_id,
                                keyspace = req.keyspace,
                                table = req.table,
                                "stream request: refused: {why}"
                            );
                            batch.clear();
                            total_chunks_emitted = 0;
                            stream_failed = true;
                            break 'pull;
                        }
                    }
                    batch_rows = batch_rows.saturating_add(partition.rows.len());
                    let pk_bytes = partition.key.key.as_bytes();
                    match partition.rows.last() {
                        Some(last_row) => {
                            last_pos = Some((pk_bytes.to_vec(), last_row.clustering.clone()));
                        }
                        None => {
                            // Row-less fragment (header-only / fully suppressed):
                            // keep the previous row position if it is in the same
                            // partition; otherwise advance to (pk, []) so a window
                            // continuation cannot rewind before this partition.
                            if last_pos.as_ref().is_none_or(|(pk, _)| pk != pk_bytes) {
                                last_pos = Some((pk_bytes.to_vec(), Vec::new()));
                            }
                        }
                    }
                    batch.push(partition);
                    if batch.len() >= chunk_size || batch_rows >= row_chunk_cap {
                        // A send that is not accepted ends the request here:
                        // returning drops `stream`, which unparks the producer.
                        if !emit_chunk(req, &mut batch, chunk_seq, sink, cancel).await {
                            return Pumped::Ended;
                        }
                        batch_rows = 0;
                        chunk_seq = chunk_seq.saturating_add(1);
                        total_chunks_emitted = total_chunks_emitted.saturating_add(1);
                        if max_chunks > 0 && total_chunks_emitted >= max_chunks {
                            // Window filled: stop scanning and report the resume
                            // position. The coordinator fires a continuation
                            // request once its consumer drains this window, so
                            // un-drained frames per stream never exceed
                            // `max_chunks` + 1 (Done) at the receiver.
                            window_exhausted = true;
                            break 'pull;
                        }
                    }
                }
                Some(Err(e)) => {
                    tracing::warn!(
                        request_id = req.request_id,
                        "stream request: per-partition decode error: {e}"
                    );
                    batch.clear();
                    total_chunks_emitted = 0;
                    stream_failed = true;
                    break 'pull;
                }
                None => break 'pull, // stream exhausted
            },
            _ = ticker.tick() => {
                let progress = (items_pulled, reader.io_progress());
                if progress == last_heartbeat_progress {
                    // Edge-logged: once when the walk stops progressing.
                    if !withholding {
                        withholding = true;
                        tracing::warn!(
                            request_id = req.request_id,
                            keyspace = req.keyspace,
                            table = req.table,
                            items_pulled,
                            "stream request: walk made no progress since the last heartbeat; \
                             withholding heartbeats so the requester's idle timeout can fire"
                        );
                    }
                    continue;
                }
                if withholding {
                    withholding = false;
                    tracing::info!(
                        request_id = req.request_id,
                        items_pulled,
                        "stream request: walk progressing again; heartbeats resumed"
                    );
                }
                last_heartbeat_progress = progress;
                let hb = RangeReadStreamHeartbeatPayload {
                    request_id: req.request_id,
                    seq: heartbeat_seq,
                };
                heartbeat_seq = heartbeat_seq.saturating_add(1);
                let bytes = bincode::serialize(&hb)
                    .expect("RangeReadStreamHeartbeatPayload serialization is infallible");
                let heartbeat = Message::RangeReadStreamHeartbeat(Bytes::from(bytes));
                if !send_bounded(sink, heartbeat, req.request_id, "range read", cancel).await {
                    return Pumped::Ended;
                }
            }
        }
    }
    // The scan is over; release the producer before the final sends, so a
    // slow terminator cannot keep it parked either.
    drop(stream);

    // Flush any final partial batch.
    if !stream_failed && !batch.is_empty() {
        if !emit_chunk(req, &mut batch, chunk_seq, sink, cancel).await {
            return Pumped::Ended;
        }
        total_chunks_emitted = total_chunks_emitted.saturating_add(1);
    }

    // Terminator. `resume` is set only when the window stopped the scan with
    // (potentially) more data remaining; a continuation that finds nothing
    // more terminates with `resume: None` on its own Done.
    let resume = if window_exhausted {
        let (partition_key, clustering) = last_pos.unwrap_or_default();
        Some(crate::raft::handlers::StreamResumePositionWire {
            partition_key,
            clustering,
        })
    } else {
        None
    };
    let done = RangeReadStreamDonePayload {
        request_id: req.request_id,
        total_chunks: total_chunks_emitted,
        truncated: stream_failed,
        resume,
    };
    let bytes =
        bincode::serialize(&done).expect("RangeReadStreamDonePayload serialization is infallible");
    // The last frame: a failure is already logged and nothing remains to release.
    send_bounded(
        sink,
        Message::RangeReadStreamDone(Bytes::from(bytes)),
        req.request_id,
        "range read",
        cancel,
    )
    .await;
    Pumped::Ended
}

/// Apply the within-partition resume filter (t_a0f922a3 mode 1): when the
/// request carries `start_key` + `start_clustering`, drop every row of the
/// start partition whose clustering bytes are `<=` the resume clustering —
/// those rows were already delivered before the resume point. Fragments of
/// other partitions pass through untouched. Returns `None` when the filtered
/// fragment carries neither rows nor header state (nothing to ship).
fn resume_filter_rows(
    partition: Partition,
    start_key: &Option<ferrosa_common::key::DecoratedKey>,
    req: &RangeReadStreamRequestPayload,
    order: Option<&ferrosa_common::ClusteringComparator>,
) -> Option<Partition> {
    let (Some(resume_ck), Some(start), Some(order)) =
        (req.start_clustering.as_deref(), start_key.as_ref(), order)
    else {
        return Some(partition);
    };
    crate::write_path::filter_resumed_fragment(partition, start.key.as_bytes(), resume_ck, order)
}

/// Hand one frame of a streamed response to `sink`, bounded by
/// [`STREAM_SINK_SEND_DEADLINE`] and by `cancel`. Returns `false` when the
/// frame was not accepted; the caller must then abandon the request so its
/// local storage stream is dropped and the producer behind it unparks. Logged
/// here, once per request (callers return on the first failure). Shared by
/// every responder that feeds a sink from a local storage walk.
pub(super) async fn send_bounded<S: ChunkSink + ?Sized>(
    sink: &S,
    msg: Message,
    request_id: u32,
    what: &'static str,
    cancel: &CancellationToken,
) -> bool {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            tracing::debug!(request_id, what, "cancelled while a frame send was blocked");
            false
        }
        sent = tokio::time::timeout(STREAM_SINK_SEND_DEADLINE, sink.send(msg)) => match sent {
            Ok(()) => true,
            Err(_elapsed) => {
                tracing::error!(
                    request_id,
                    what,
                    deadline_secs = STREAM_SINK_SEND_DEADLINE.as_secs(),
                    "an outbound stream frame was not accepted within the deadline; abandoning \
                     the request and releasing the local storage walk"
                );
                false
            }
        },
    }
}

/// Build a `RangeReadStreamChunk` from `batch`, send it via `sink`,
/// and clear `batch` so its backing allocation is reused for the
/// next chunk. The partitions are moved out of the batch — no
/// clone — so memory peaks at `chunk_size` partitions held by the
/// builder, not 2×.
async fn emit_chunk<S: ChunkSink>(
    req: &RangeReadStreamRequestPayload,
    batch: &mut Vec<Partition>,
    seq: u32,
    sink: &S,
    cancel: &CancellationToken,
) -> bool {
    // Drain into a wire-shaped Vec without cloning. After this
    // function returns, both the original Partition Vec and the
    // wire Vec are dropped.
    use crate::raft::handlers::partition_to_wire;
    let wire: Vec<_> = batch.drain(..).map(partition_to_wire).collect();
    let payload = crate::raft::handlers::RangeReadStreamChunkPayload {
        request_id: req.request_id,
        seq,
        partitions: wire,
    };
    let bytes = bincode::serialize(&payload)
        .expect("RangeReadStreamChunkPayload serialization is infallible");
    send_bounded(
        sink,
        Message::RangeReadStreamChunk(Bytes::from(bytes)),
        req.request_id,
        "range read",
        cancel,
    )
    .await
}

async fn send_truncated_done<S: ChunkSink>(
    req: &RangeReadStreamRequestPayload,
    sink: &S,
    cancel: &CancellationToken,
) {
    let done = RangeReadStreamDonePayload {
        request_id: req.request_id,
        total_chunks: 0,
        truncated: true,
        resume: None,
    };
    let bytes =
        bincode::serialize(&done).expect("RangeReadStreamDonePayload serialization is infallible");
    // Nothing is held open on this path; a failed send is already logged.
    send_bounded(
        sink,
        Message::RangeReadStreamDone(Bytes::from(bytes)),
        req.request_id,
        "range read",
        cancel,
    )
    .await;
}

/// `RpcHandler` shell. Decodes the request, spawns the streaming
/// task on the tokio runtime, returns `None`. The spawned task
/// pushes chunks via a `ChunkSink` provided by the caller.
///
/// Production wiring lives outside this module — it builds a sink
/// that forwards to the right peer (via `PeerManager`) and supplies
/// the storage engine.
pub struct RangeReadStreamRequestHandler<R, F>
where
    R: StreamRangeReader + 'static,
    F: SinkFactory + 'static,
{
    reader: Arc<R>,
    sink_factory: Arc<F>,
    chunk_size: usize,
    cancellations: Arc<DashMap<u32, CancellationToken>>,
}

/// Builds a per-request `ChunkSink` targeting the originating peer.
/// Production: `PeerManagerSinkFactory` that fires on `Lane::Bulk`.
/// Tests: factory that returns a captured `VecSink`.
#[async_trait]
pub trait SinkFactory: Send + Sync {
    type Sink: ChunkSink + 'static;
    fn for_peer(&self, from: PeerId, request_id: u32) -> Self::Sink;
    /// The clustering order the requesting peer merges replica rows in, from
    /// the capabilities it advertised (t_f8252859).
    async fn requester_row_order(&self, from: PeerId) -> RequesterRowOrder;
}

/// How long a frame waits for a lane that is reconnecting before it is given
/// up. A peer that restarted is reachable again in about a second; the
/// coordinator's idle timeout is 30 s, so the wait must end well inside it.
const FRAME_RECONNECT_BUDGET: Duration = Duration::from_secs(10);

/// Pause between attempts while the lane reconnects.
const FRAME_RECONNECT_BACKOFF: Duration = Duration::from_millis(25);

/// Runs `fire` until it succeeds, retrying only while the lane reports that it
/// is reconnecting, for at most `budget`.
///
/// A coordinator that has just restarted asks its replicas for a range before
/// their outbound lanes to it are back. Without the wait the first chunk is
/// dropped and the coordinator sits out its idle timeout (t_5615f746). Any
/// other error is returned at once: waiting does not cure it.
async fn fire_through_reconnect<F, Fut>(
    mut fire: F,
    budget: Duration,
    backoff: Duration,
) -> ferrosa_net::error::Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ferrosa_net::error::Result<()>>,
{
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let error = match fire().await {
            Ok(()) => return Ok(()),
            Err(error) => error,
        };
        let reconnecting = matches!(error.kind(), ferrosa_net::error::NetErrorKind::Reconnecting);
        if !reconnecting || tokio::time::Instant::now() >= deadline {
            return Err(error);
        }
        tokio::time::sleep(backoff).await;
    }
}

/// Whether a stream may still send. It closes at the first lost frame and
/// never reopens: frames are not retransmitted, so anything sent after a loss
/// would follow a hole.
#[derive(Default)]
struct FrameGate {
    closed: std::sync::atomic::AtomicBool,
}

impl FrameGate {
    fn open(&self) -> bool {
        !self.closed.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Closes the gate. True for the call that closed it, which is the one
    /// that reports the loss.
    fn close(&self) -> bool {
        !self.closed.swap(true, std::sync::atomic::Ordering::AcqRel)
    }
}

/// Production sink: fires every chunk back to the originating peer
/// via `PeerManager::fire` on `Lane::Bulk`. A frame fired while the lane is
/// reconnecting waits for it (`fire_through_reconnect`). A frame that is
/// lost all the same is reported once and ends the stream: nothing is sent
/// after it, and the coordinator's `IdleTimeoutWatchdog` fails the read.
///
/// A request whose originator is this node cannot be answered over the
/// network: `PeerManager` never holds an entry for the local host_id, so every
/// chunk would fail with a bare "unknown peer". That state means a connection
/// pooled under some other host_id actually looped back here (t_b78e8e9a; the
/// dialer-side guard is `PeerManager::ensure_peer`'s identity check). The sink
/// refuses to send and reports it once per request, naming the real cause.
pub struct PeerFireSink {
    peers: Arc<PeerManager>,
    target: uuid::Uuid,
    request_id: u32,
    self_target_reported: std::sync::atomic::AtomicBool,
    gate: FrameGate,
}

impl PeerFireSink {
    pub fn new(peers: Arc<PeerManager>, target: uuid::Uuid, request_id: u32) -> Self {
        Self {
            peers,
            target,
            request_id,
            self_target_reported: std::sync::atomic::AtomicBool::new(false),
            gate: FrameGate::default(),
        }
    }

    /// True once this sink has refused to stream to the local node.
    pub fn refused_self_target(&self) -> bool {
        self.self_target_reported
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

#[async_trait]
impl ChunkSink for PeerFireSink {
    async fn send(&self, msg: Message) {
        if self.target == self.peers.local_host_id() {
            // Edge-report: one error per request, not one per chunk.
            if !self
                .self_target_reported
                .swap(true, std::sync::atomic::Ordering::AcqRel)
            {
                tracing::error!(
                    request_id = self.request_id,
                    target = %self.target,
                    "range stream request originated from this node itself; refusing to stream \
                     to the local host_id. A peer connection was pooled under another host_id \
                     but reached this node (stale/looped-back peer address)"
                );
            }
            return;
        }
        if !self.gate.open() {
            return;
        }
        let sent = fire_through_reconnect(
            || self.peers.fire(self.target, msg.clone(), Lane::Bulk),
            FRAME_RECONNECT_BUDGET,
            FRAME_RECONNECT_BACKOFF,
        )
        .await;
        if let Err(e) = sent {
            if self.gate.close() {
                tracing::error!(
                    request_id = self.request_id,
                    target = %self.target,
                    "range stream frame lost: {e}; nothing more is sent on this stream, and \
                     the coordinator fails the read at its idle timeout"
                );
            }
        }
    }
}

/// Production `SinkFactory` that builds a `PeerFireSink` per
/// (peer, request_id). Registered on every node so the request
/// handler can ship chunks back to the originating coordinator.
pub struct PeerManagerSinkFactory {
    peers: Arc<PeerManager>,
}

impl PeerManagerSinkFactory {
    pub fn new(peers: Arc<PeerManager>) -> Self {
        Self { peers }
    }
}

#[async_trait]
impl SinkFactory for PeerManagerSinkFactory {
    type Sink = PeerFireSink;

    fn for_peer(&self, from: PeerId, request_id: u32) -> PeerFireSink {
        let (host_id, _addr) = from;
        PeerFireSink::new(self.peers.clone(), host_id, request_id)
    }

    async fn requester_row_order(&self, from: PeerId) -> RequesterRowOrder {
        let (host_id, _addr) = from;
        let capabilities = self.peers.peer_capabilities(host_id).await;
        if capabilities.is_none() {
            tracing::warn!(
                peer = %host_id,
                "range stream request from a peer with no recorded capabilities; streaming \
                 raw clustering byte order, as to a build before clustering-order version 2"
            );
        }
        RequesterRowOrder::from_capabilities(capabilities)
    }
}

impl<R, F> RangeReadStreamRequestHandler<R, F>
where
    R: StreamRangeReader + 'static,
    F: SinkFactory + 'static,
{
    pub fn new(reader: Arc<R>, sink_factory: Arc<F>, chunk_size: usize) -> Self {
        Self {
            reader,
            sink_factory,
            chunk_size,
            cancellations: Arc::new(DashMap::new()),
        }
    }

    /// Start the producer for one window of a streaming keyed index read.
    /// It shares this handler's cancellation map, so the coordinator's
    /// `RangeReadStreamCancel` for the request stops it like any stream.
    fn spawn_keyed_index_stream(&self, from: PeerId, bytes: &Bytes) {
        let (keyed, layout): (IndexReadInPartitionStreamRequestPayload, _) =
            match crate::row_layout::decode_with_layout(bytes) {
                Ok(decoded) => decoded,
                Err(e) => {
                    // No request id to answer under: the requester's idle
                    // watchdog fails its read.
                    tracing::warn!(
                        "RangeReadStreamRequestHandler: keyed index request decode failed: {e}"
                    );
                    return;
                }
            };
        let sink = self.sink_factory.for_peer(from, keyed.request_id);
        let reader = self.reader.clone();
        let chunk_size = self.chunk_size;
        let token = CancellationToken::new();
        self.cancellations.insert(keyed.request_id, token.clone());
        let cancellations = self.cancellations.clone();
        TaskPool::current("keyed-index-stream-request").spawn(async move {
            let request_id = keyed.request_id;
            handle_keyed_index_stream_request_with_cancel(
                keyed, layout, reader, &sink, chunk_size, token,
            )
            .await;
            cancellations.remove(&request_id);
        });
    }
}

#[async_trait]
impl<R, F> RpcHandler for RangeReadStreamRequestHandler<R, F>
where
    R: StreamRangeReader + 'static,
    F: SinkFactory + 'static,
{
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        let bytes = match msg {
            Message::RangeReadStreamRequest(b) => b,
            Message::IndexReadInPartitionStreamRequest(b) => {
                self.spawn_keyed_index_stream(from, &b);
                return None;
            }
            Message::RangeReadStreamCancel(b) => {
                let cancel: RangeReadStreamCancelPayload = match bincode::deserialize(&b) {
                    Ok(cancel) => cancel,
                    Err(e) => {
                        tracing::warn!("RangeReadStreamRequestHandler: cancel decode failed: {e}");
                        return None;
                    }
                };
                if let Some((_request_id, token)) = self.cancellations.remove(&cancel.request_id) {
                    token.cancel();
                }
                return None;
            }
            _ => return None,
        };

        let (req, layout): (RangeReadStreamRequestPayload, _) =
            match crate::row_layout::decode_with_layout(&bytes) {
                Ok(decoded) => decoded,
                Err(e) => {
                    tracing::warn!("RangeReadStreamRequestHandler: decode failed: {e}");
                    return None;
                }
            };

        let sink = self.sink_factory.for_peer(from, req.request_id);
        let requester = StreamRequester {
            row_order: self.sink_factory.requester_row_order(from).await,
            layout,
        };
        let reader = self.reader.clone();
        let chunk_size = self.chunk_size;
        let token = CancellationToken::new();
        self.cancellations.insert(req.request_id, token.clone());
        let cancellations = self.cancellations.clone();

        TaskPool::current("range-stream-request").spawn(async move {
            let request_id = req.request_id;
            handle_stream_request_for_requester(req, requester, reader, &sink, chunk_size, token)
                .await;
            cancellations.remove(&request_id);
        });

        // Streaming responses ride on fire-and-forget chunks; no
        // synchronous reply.
        None
    }
}

#[cfg(test)]
mod reconnect_tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    const BACKOFF: Duration = Duration::from_millis(1);

    /// A lane to a peer that restarted is `Reconnecting` for about a second.
    /// A frame fired in that window must be sent once the lane is back, not
    /// dropped: a dropped chunk leaves the coordinator waiting out its idle
    /// timeout for a stream that will never finish.
    #[tokio::test]
    async fn a_frame_fired_while_the_lane_reconnects_is_sent_once_it_is_back() {
        let calls = AtomicU32::new(0);
        let sent = fire_through_reconnect(
            || async {
                match calls.fetch_add(1, Ordering::SeqCst) {
                    0 | 1 => Err(ferrosa_net::error::NetError::reconnecting()),
                    _ => Ok(()),
                }
            },
            Duration::from_secs(5),
            BACKOFF,
        )
        .await;
        assert!(sent.is_ok(), "{sent:?}");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_lane_that_never_comes_back_fails_the_frame_within_the_budget() {
        let calls = AtomicU32::new(0);
        let started = std::time::Instant::now();
        let sent = fire_through_reconnect(
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(ferrosa_net::error::NetError::reconnecting())
            },
            Duration::from_millis(40),
            BACKOFF,
        )
        .await;
        let error = sent.expect_err("the lane never reconnected");
        assert!(matches!(
            error.kind(),
            ferrosa_net::error::NetErrorKind::Reconnecting
        ));
        assert!(calls.load(Ordering::SeqCst) > 1, "it retried");
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn an_error_that_waiting_cannot_cure_is_not_retried() {
        let calls = AtomicU32::new(0);
        let sent = fire_through_reconnect(
            || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(ferrosa_net::error::NetError::lane_shutdown())
            },
            Duration::from_secs(5),
            BACKOFF,
        )
        .await;
        assert!(sent.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// Chunks carry no retransmission. Once one is lost, a later frame (above
    /// all the `Done`) must not follow it, or the coordinator could read a
    /// stream with a hole in it as complete.
    #[test]
    fn nothing_is_sent_after_a_lost_frame() {
        let gate = FrameGate::default();
        assert!(gate.open());
        assert!(gate.close(), "the first loss is the one to report");
        assert!(!gate.open());
        assert!(!gate.close(), "later losses are not reported again");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Mutex;

    use ferrosa_common::key::DecoratedKey;
    use ferrosa_common::PartitionKey;
    use ferrosa_sstable::types::{DeletionTime, Partition};
    use futures::StreamExt;
    use uuid::Uuid;

    use crate::raft::handlers::{RangeReadStreamChunkPayload, RangeReadStreamDonePayload};

    #[tokio::test]
    async fn peer_fire_sink_refuses_to_stream_to_local_host() {
        use ferrosa_net::config::NetConfig;
        use ferrosa_net::peer::{PeerEventListener, PeerManager};
        use ferrosa_net::rpc::handler::PeerId;

        struct NoopListener;
        impl PeerEventListener for NoopListener {
            fn on_peer_connected(&self, _: PeerId) {}
            fn on_peer_disconnected(&self, _: PeerId) {}
            fn on_peer_suspected(&self, _: PeerId) {}
            fn on_peer_recovered(&self, _: Uuid) {}
            fn on_peer_failed(&self, _: Uuid) {}
        }

        let local = Uuid::new_v4();
        let peers = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            local,
            Arc::new(NoopListener),
        ));
        let sink = PeerFireSink::new(peers, local, 7);
        assert!(!sink.refused_self_target());
        sink.send(Message::RangeReadStreamCancel(Vec::new().into()))
            .await;
        assert!(sink.refused_self_target());
    }

    fn make_partition(tag: u8) -> Partition {
        let key = DecoratedKey::new(PartitionKey::new(vec![tag]));
        Partition {
            key,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![],
        }
    }

    fn req(id: u32) -> RangeReadStreamRequestPayload {
        RangeReadStreamRequestPayload {
            request_id: id,
            keyspace: "ks".into(),
            table: "tbl".into(),
            index_name: None,
            index_key: None,
            projected_regular_ordinals: None,
            start_key: None,
            start_clustering: None,
            max_chunks: 0,
        }
    }

    /// Test reader that yields a fixed list of partitions lazily,
    /// one at a time through the new `range_iter` async stream.
    struct StaticReader {
        partitions: Vec<Partition>,
    }
    impl StreamRangeReader for StaticReader {
        /// The fixtures' clustering keys are opaque blobs.
        fn clustering_order(
            &self,
            _table_id: &TableId,
        ) -> ferrosa_common::Result<ferrosa_common::ClusteringComparator> {
            Ok(ferrosa_common::ClusteringComparator::from_types(["blob"]))
        }
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            let items: Vec<ferrosa_common::Result<Partition>> =
                self.partitions.iter().cloned().map(Ok).collect();
            Ok(Box::pin(futures::stream::iter(items)))
        }
    }

    struct SyntheticIndexReader {
        rows: usize,
    }

    impl StreamRangeReader for SyntheticIndexReader {
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            Ok(Box::pin(futures::stream::empty()))
        }

        fn index_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _index_name: &str,
            _index_key: &[u8],
            _after: Option<&ferrosa_index::RowPosition>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            Ok(Box::pin(
                futures::stream::iter(0..self.rows).map(|i| Ok(make_partition((i % 251) as u8))),
            ))
        }
    }

    #[tokio::test]
    async fn index_request_streams_large_result_in_bounded_chunks() {
        let mut request = req(123);
        request.index_name = Some("tenant_idx".into());
        request.index_key = Some(b"tenant-a".to_vec());
        let sink = VecSink::new();

        handle_stream_request(
            request,
            Arc::new(SyntheticIndexReader { rows: 10_001 }),
            &sink,
            128,
        )
        .await;

        let frames = sink.take();
        let mut rows = 0;
        let mut chunks = 0;
        for frame in &frames {
            if let Message::RangeReadStreamChunk(bytes) = frame {
                let chunk: RangeReadStreamChunkPayload = bincode::deserialize(bytes).unwrap();
                assert!(chunk.partitions.len() <= 128);
                rows += chunk.partitions.len();
                chunks += 1;
            }
        }
        assert_eq!(rows, 10_001);
        assert!(chunks > 1, "large index results must be chunked");
        assert!(frames
            .iter()
            .any(|frame| matches!(frame, Message::RangeReadStreamDone(_))));
    }

    /// Test reader that records the `start` key passed to `range_iter`, so the
    /// handler's `start_key` → `DecoratedKey` plumbing can be asserted.
    struct StartCapturingReader {
        captured: Arc<Mutex<Option<Option<Vec<u8>>>>>,
    }
    impl StreamRangeReader for StartCapturingReader {
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            *self.captured.lock().unwrap() = Some(start.map(|k| k.key.as_bytes().to_vec()));
            Ok(Box::pin(futures::stream::empty()))
        }
    }

    /// The wire `start_key` must reach the storage reader as the inclusive
    /// `DecoratedKey` lower bound, so a resumed multi-replica page does not
    /// re-stream the already-emitted prefix at each replica.
    #[tokio::test]
    async fn handler_forwards_start_key_to_reader() {
        let captured = Arc::new(Mutex::new(None));
        let reader = Arc::new(StartCapturingReader {
            captured: captured.clone(),
        });
        let sink = VecSink::new();
        let mut request = req(99);
        request.start_key = Some(b"resume-key".to_vec());

        handle_stream_request(request, reader, &sink, 4).await;

        let seen = captured.lock().unwrap().clone();
        assert_eq!(
            seen,
            Some(Some(b"resume-key".to_vec())),
            "handler must forward the wire start_key to the reader as the range lower bound"
        );
    }

    fn clustered_row(ck: &[u8]) -> ferrosa_sstable::types::Row {
        ferrosa_sstable::types::Row {
            clustering: ck.to_vec(),
            cells: vec![],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(1),
        }
    }

    fn clustered_partition(pk: &[u8], cks: &[&[u8]]) -> Partition {
        Partition {
            key: DecoratedKey::new(PartitionKey::new(pk.to_vec())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: cks
                .iter()
                .map(|ck| clustered_row(ck))
                .map(Arc::new)
                .collect(),
        }
    }

    fn decode_chunk(frame: &Message) -> RangeReadStreamChunkPayload {
        let Message::RangeReadStreamChunk(b) = frame else {
            panic!("expected chunk frame, got {frame:?}");
        };
        bincode::deserialize(b).unwrap()
    }

    fn decode_done(frame: &Message) -> RangeReadStreamDonePayload {
        let Message::RangeReadStreamDone(b) = frame else {
            panic!("expected Done frame, got {frame:?}");
        };
        bincode::deserialize(b).unwrap()
    }

    /// t_a0f922a3 mode 2: `max_chunks` caps the frames one request may emit.
    /// 10 single-row partitions at chunk_size=1 with a window of 3 must emit
    /// EXACTLY 3 chunks and a non-truncated Done whose `resume` carries the
    /// position after the last emitted row — the producer must never
    /// fire-hose the remaining 7 partitions into the coordinator's bounded
    /// route buffer.
    #[tokio::test]
    async fn window_stops_after_max_chunks_and_reports_resume() {
        let partitions: Vec<Partition> = (1u8..=10)
            .map(|tag| clustered_partition(&[tag], &[b"ck-x"]))
            .collect();
        let reader = StaticReader { partitions };
        let sink = VecSink::new();
        let mut request = req(21);
        request.max_chunks = 3;

        handle_stream_request(request, Arc::new(reader), &sink, 1).await;

        let frames = sink.take();
        assert_eq!(
            frames.len(),
            4,
            "3 window chunks + 1 Done — the window must stop the scan"
        );
        let done = decode_done(&frames[3]);
        assert_eq!(done.total_chunks, 3);
        assert!(!done.truncated, "a window stop is not a failure");
        let resume = done
            .resume
            .expect("window stop with data remaining must report a resume position");
        assert_eq!(resume.partition_key, vec![3u8]);
        assert_eq!(resume.clustering, b"ck-x".to_vec());
    }

    /// A scan that finishes WITHIN its window terminates with `resume: None`
    /// — the continuation loop must stop, not spin.
    #[tokio::test]
    async fn window_larger_than_scan_completes_without_resume() {
        let partitions: Vec<Partition> = (1u8..=2)
            .map(|tag| clustered_partition(&[tag], &[b"ck"]))
            .collect();
        let reader = StaticReader { partitions };
        let sink = VecSink::new();
        let mut request = req(22);
        request.max_chunks = 16;

        handle_stream_request(request, Arc::new(reader), &sink, 1).await;

        let frames = sink.take();
        let done = decode_done(frames.last().expect("terminator"));
        assert!(
            done.resume.is_none(),
            "a completed scan must not report a resume position"
        );
    }

    /// t_a0f922a3 mode 1: `start_clustering` resumes WITHIN the start
    /// partition — rows with clustering `<=` the resume position must not be
    /// re-streamed, rows after it must all arrive, and other partitions are
    /// untouched.
    #[tokio::test]
    async fn start_clustering_skips_delivered_prefix_of_start_partition() {
        let reader = StaticReader {
            partitions: vec![
                clustered_partition(b"A", &[b"ck-1", b"ck-2", b"ck-3", b"ck-4"]),
                clustered_partition(b"B", &[b"ck-1"]),
            ],
        };
        let sink = VecSink::new();
        let mut request = req(23);
        request.start_key = Some(b"A".to_vec());
        request.start_clustering = Some(b"ck-2".to_vec());

        handle_stream_request(request, Arc::new(reader), &sink, 8).await;

        let frames = sink.take();
        let chunk = decode_chunk(&frames[0]);
        let rows_by_partition: Vec<(Vec<u8>, Vec<Vec<u8>>)> = chunk
            .partitions
            .iter()
            .map(|p| {
                (
                    p.key_bytes.clone(),
                    p.rows.iter().map(|r| r.clustering.clone()).collect(),
                )
            })
            .collect();
        assert_eq!(
            rows_by_partition,
            vec![
                (b"A".to_vec(), vec![b"ck-3".to_vec(), b"ck-4".to_vec()]),
                (b"B".to_vec(), vec![b"ck-1".to_vec()]),
            ],
            "the start partition must resume strictly after the delivered \
             prefix; later partitions must stream whole"
        );
        let done = decode_done(frames.last().expect("terminator"));
        assert!(!done.truncated);
        assert!(done.resume.is_none());
    }

    /// A signed `int` clustering key as the storage layer encodes it.
    fn int_ck(v: i32) -> Vec<u8> {
        v.to_be_bytes().to_vec()
    }

    /// Every chunk's rows, flattened to (partition key, clustering) in order.
    fn streamed_rows(frames: &[Message]) -> Vec<(Vec<u8>, Vec<u8>)> {
        frames
            .iter()
            .filter(|f| matches!(f, Message::RangeReadStreamChunk(_)))
            .flat_map(|f| {
                decode_chunk(f).partitions.into_iter().flat_map(|p| {
                    let pk = p.key_bytes.clone();
                    p.rows.into_iter().map(move |r| (pk.clone(), r.clustering))
                })
            })
            .collect()
    }

    /// t_f8252859, the old-coordinator half: a 0.38.10 coordinator merges its
    /// replicas in RAW BYTE order, so this build must stream a partition it
    /// stores in typed order (-2, -1, 0, 1) to such a requester as bytes
    /// (0, 1, -2, -1). A typed requester gets the stored order unchanged.
    #[tokio::test]
    async fn a_requester_without_clustering_order_v2_gets_raw_byte_order() {
        let cks: Vec<Vec<u8>> = [-2, -1, 0, 1].into_iter().map(int_ck).collect();
        let ck_refs: Vec<&[u8]> = cks.iter().map(Vec::as_slice).collect();
        let partition = clustered_partition(b"P", &ck_refs);
        let reader = Arc::new(StaticReader {
            partitions: vec![partition],
        });

        let old = VecSink::new();
        handle_stream_request_for_requester(
            req(31),
            RequesterRowOrder::RawBytes,
            reader.clone(),
            &old,
            8,
            CancellationToken::new(),
        )
        .await;
        let bytes_order: Vec<Vec<u8>> = [0, 1, -2, -1].into_iter().map(int_ck).collect();
        assert_eq!(
            streamed_rows(&old.take())
                .into_iter()
                .map(|r| r.1)
                .collect::<Vec<_>>(),
            bytes_order,
            "a raw-byte-order requester must receive the partition in byte order"
        );

        let new = VecSink::new();
        handle_stream_request_for_requester(
            req(32),
            RequesterRowOrder::Typed,
            reader,
            &new,
            8,
            CancellationToken::new(),
        )
        .await;
        assert_eq!(
            streamed_rows(&new.take())
                .into_iter()
                .map(|r| r.1)
                .collect::<Vec<_>>(),
            cks,
            "a typed requester gets the stored order"
        );
    }

    /// A partition split across fragments whose typed and byte orders differ
    /// cannot be put in byte order without holding all of it, so the stream
    /// ends with a TRUNCATED Done (the requester fails the read) instead of
    /// rows the old coordinator would duplicate.
    #[tokio::test]
    async fn a_wide_partition_out_of_byte_order_across_fragments_is_refused() {
        let neg = int_ck(-1);
        let pos = int_ck(5);
        let reader = Arc::new(StaticReader {
            partitions: vec![
                clustered_partition(b"P", &[neg.as_slice()]),
                clustered_partition(b"P", &[pos.as_slice()]),
            ],
        });
        let sink = VecSink::new();
        handle_stream_request_for_requester(
            req(33),
            RequesterRowOrder::RawBytes,
            reader,
            &sink,
            1,
            CancellationToken::new(),
        )
        .await;
        let frames = sink.take();
        let done = decode_done(frames.last().expect("terminator"));
        assert!(
            done.truncated,
            "a partition out of byte order across fragments must be refused, got {} chunk(s)",
            done.total_chunks
        );
    }

    /// A table whose clustering column is a signed `int`, so its typed order
    /// and raw byte order differ.
    struct IntClusteredReader {
        partitions: Vec<Partition>,
    }
    impl StreamRangeReader for IntClusteredReader {
        fn clustering_order(
            &self,
            _table_id: &TableId,
        ) -> ferrosa_common::Result<ferrosa_common::ClusteringComparator> {
            Ok(ferrosa_common::ClusteringComparator::from_types(["int"]))
        }
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            let items: Vec<ferrosa_common::Result<Partition>> =
                self.partitions.iter().cloned().map(Ok).collect();
            Ok(Box::pin(futures::stream::iter(items)))
        }
    }

    /// A raw-byte-order requester resumes after its own last row in BYTE
    /// order, so the resume filter must compare bytes even though the table's
    /// order is `int`: resuming after `1` (bytes 00000001) must still deliver
    /// -2 and -1 (bytes ff...), which the typed order would drop.
    #[tokio::test]
    async fn a_raw_byte_order_resume_filters_by_bytes() {
        let cks: Vec<Vec<u8>> = [-2, -1, 0, 1].into_iter().map(int_ck).collect();
        let ck_refs: Vec<&[u8]> = cks.iter().map(Vec::as_slice).collect();
        let reader = Arc::new(IntClusteredReader {
            partitions: vec![clustered_partition(b"P", &ck_refs)],
        });
        let sink = VecSink::new();
        let mut request = req(34);
        request.start_key = Some(b"P".to_vec());
        request.start_clustering = Some(int_ck(1));
        handle_stream_request_for_requester(
            request,
            RequesterRowOrder::RawBytes,
            reader,
            &sink,
            8,
            CancellationToken::new(),
        )
        .await;
        let expect: Vec<Vec<u8>> = [-2, -1].into_iter().map(int_ck).collect();
        assert_eq!(
            streamed_rows(&sink.take())
                .into_iter()
                .map(|r| r.1)
                .collect::<Vec<_>>(),
            expect
        );
    }

    /// Only a requester that advertised the bit gets typed order; an old
    /// build's bits (0.38.10 tops out at bit 11) and an unknown peer get bytes.
    #[test]
    fn the_requester_order_follows_the_clustering_order_v2_bit() {
        use ferrosa_net::handshake::{CAP_CLUSTERING_ORDER_V2, CAP_RAFT_REPAIR_SNAPSHOT};
        assert_eq!(
            RequesterRowOrder::from_capabilities(None),
            RequesterRowOrder::RawBytes
        );
        let v0_38_10 = (CAP_RAFT_REPAIR_SNAPSHOT << 1) - 1;
        assert_eq!(
            RequesterRowOrder::from_capabilities(Some(v0_38_10)),
            RequesterRowOrder::RawBytes
        );
        assert_eq!(
            RequesterRowOrder::from_capabilities(Some(CAP_CLUSTERING_ORDER_V2)),
            RequesterRowOrder::Typed
        );
        assert_eq!(
            RequesterRowOrder::from_capabilities(Some(ferrosa_net::handshake::LOCAL_CAPABILITIES)),
            RequesterRowOrder::Typed
        );
    }

    /// Test reader that always fails at open time — exercises the
    /// open-error → truncated-Done path.
    struct FailingReader;
    impl StreamRangeReader for FailingReader {
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            Err(ferrosa_common::Error::InvalidData("simulated".into()))
        }
    }

    struct ErrorAfterReader;
    impl StreamRangeReader for ErrorAfterReader {
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            let items = vec![
                Ok(make_partition(1)),
                Ok(make_partition(2)),
                Err(ferrosa_common::Error::InvalidData(
                    "corrupt partition".into(),
                )),
                Ok(make_partition(3)),
            ];
            Ok(Box::pin(futures::stream::iter(items)))
        }
    }

    /// In-memory sink that captures every emitted frame.
    struct VecSink {
        sent: Mutex<Vec<Message>>,
    }
    impl VecSink {
        fn new() -> Self {
            Self {
                sent: Mutex::new(Vec::new()),
            }
        }
        fn take(&self) -> Vec<Message> {
            std::mem::take(&mut self.sent.lock().unwrap())
        }
    }
    #[async_trait]
    impl ChunkSink for VecSink {
        async fn send(&self, msg: Message) {
            self.sent.lock().unwrap().push(msg);
        }
    }

    /// A sink whose send never completes: the coordinator node stopped reading,
    /// its lane queue is saturated, or its socket is full.
    struct StuckSink {
        attempts: std::sync::atomic::AtomicUsize,
    }
    #[async_trait]
    impl ChunkSink for StuckSink {
        async fn send(&self, _msg: Message) {
            self.attempts
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            futures::future::pending::<()>().await;
        }
    }

    /// A reader whose stream records being dropped. On a real node the stream
    /// is the storage producer's receiver: until it is dropped the producer
    /// stays parked in `blocking_send`, holding its slot and (for an index
    /// read) the engine's `tables` read guard.
    struct DropTrackingReader {
        dropped: Arc<std::sync::atomic::AtomicBool>,
    }
    struct DropFlag(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
    impl StreamRangeReader for DropTrackingReader {
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            let flag = DropFlag(Arc::clone(&self.dropped));
            let items = (0u8..=255).map(|tag| Ok(make_partition(tag)));
            Ok(Box::pin(futures::stream::iter(items).map(move |item| {
                let _keep = &flag;
                item
            })))
        }
    }

    /// INVARIANT: a responder whose outbound send never completes releases its
    /// local storage stream within a deadline. Without one, the handler parks
    /// in `sink.send` forever, never observes cancel (the select only wraps the
    /// pull), and keeps the producer parked behind it: the lane deadline bounds
    /// the REQUESTER's wait for a reply, not the responder's chunk sends.
    #[tokio::test(start_paused = true)]
    async fn a_stuck_outbound_send_releases_the_local_stream() {
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = Arc::new(DropTrackingReader {
            dropped: Arc::clone(&dropped),
        });
        let sink = Arc::new(StuckSink {
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        let task_sink = Arc::clone(&sink);
        let handler = tokio::spawn(async move {
            handle_stream_request(req(21), reader, task_sink.as_ref(), 2).await;
        });

        tokio::time::sleep(STREAM_SINK_SEND_DEADLINE + Duration::from_secs(5)).await;
        assert!(
            sink.attempts.load(std::sync::atomic::Ordering::SeqCst) >= 1,
            "the handler must have reached the stuck send"
        );
        assert!(
            dropped.load(std::sync::atomic::Ordering::SeqCst),
            "the local stream is still held {}s after its send stalled",
            (STREAM_SINK_SEND_DEADLINE + Duration::from_secs(5)).as_secs()
        );
        assert!(handler.is_finished(), "the handler must have returned");
    }

    /// A cancel arriving while a send is blocked ends the handler at once.
    #[tokio::test(start_paused = true)]
    async fn cancel_during_a_stuck_send_releases_the_local_stream() {
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = Arc::new(DropTrackingReader {
            dropped: Arc::clone(&dropped),
        });
        let sink = Arc::new(StuckSink {
            attempts: std::sync::atomic::AtomicUsize::new(0),
        });
        let cancel = CancellationToken::new();
        let (task_sink, task_cancel) = (Arc::clone(&sink), cancel.clone());
        let handler = tokio::spawn(async move {
            handle_stream_request_with_cancel(req(22), reader, task_sink.as_ref(), 2, task_cancel)
                .await;
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(sink.attempts.load(std::sync::atomic::Ordering::SeqCst), 1);

        cancel.cancel();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            dropped.load(std::sync::atomic::Ordering::SeqCst) && handler.is_finished(),
            "a cancel during a blocked send must release the local stream"
        );
    }

    /// A reader whose walk never yields (stuck behind a lock, or a dead
    /// rehydrate). `io` stands in for the node's I/O progress counter.
    struct StuckWalkReader {
        io: Arc<std::sync::atomic::AtomicU64>,
    }
    impl StreamRangeReader for StuckWalkReader {
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            Ok(Box::pin(futures::stream::pending()))
        }

        fn io_progress(&self) -> u64 {
            self.io.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn heartbeats(sink: &VecSink) -> usize {
        sink.take()
            .iter()
            .filter(|m| matches!(m, Message::RangeReadStreamHeartbeat(_)))
            .count()
    }

    /// INVARIANT: a heartbeat proves PROGRESS, not that the handler task is
    /// alive. A walk that yields nothing and moves no I/O sends no heartbeat,
    /// so the coordinator's idle watchdog can fire and release its merge.
    /// Unconditional heartbeats kept a stuck replica's stream "alive" forever
    /// and pinned the coordinator's local walker inside `tables.read()`.
    #[tokio::test(start_paused = true)]
    async fn a_stuck_walk_sends_no_heartbeats() {
        let reader = Arc::new(StuckWalkReader {
            io: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        });
        let sink = Arc::new(VecSink::new());
        let task_sink = Arc::clone(&sink);
        let handler = tokio::spawn(async move {
            handle_stream_request(req(41), reader, task_sink.as_ref(), 2).await;
        });
        tokio::time::sleep(HEARTBEAT_INTERVAL * 10).await;
        handler.abort();
        assert_eq!(
            heartbeats(&sink),
            0,
            "a walk that made no progress must not heartbeat"
        );
    }

    /// The other side of the gate: a walk that yields no ROWS but whose I/O
    /// moves (an R2 rehydrate in flight) keeps heartbeating, so a slow but
    /// progressing walk is not killed by the idle watchdog.
    #[tokio::test(start_paused = true)]
    async fn a_walk_with_io_progress_keeps_heartbeating() {
        let io = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let reader = Arc::new(StuckWalkReader {
            io: Arc::clone(&io),
        });
        let sink = Arc::new(VecSink::new());
        let task_sink = Arc::clone(&sink);
        let handler = tokio::spawn(async move {
            handle_stream_request(req(42), reader, task_sink.as_ref(), 2).await;
        });
        for _ in 0..10 {
            io.fetch_add(16 * 1024 * 1024, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(HEARTBEAT_INTERVAL).await;
        }
        handler.abort();
        assert!(
            heartbeats(&sink) >= 8,
            "a walk whose I/O progressed every interval must heartbeat each one"
        );
    }

    /// A walk that yields rows too slowly to fill a chunk is progressing and
    /// must heartbeat, even though no chunk frame goes out.
    #[tokio::test(start_paused = true)]
    async fn a_walk_yielding_rows_below_a_chunk_keeps_heartbeating() {
        struct SlowRows;
        impl StreamRangeReader for SlowRows {
            fn range_iter<'a>(
                &'a self,
                _table_id: &TableId,
                _projected_regular_ordinals: Option<&'a [u16]>,
                _start: Option<&'a ferrosa_common::key::DecoratedKey>,
            ) -> ferrosa_common::Result<PartitionStream<'a>> {
                Ok(Box::pin(futures::stream::unfold(0u8, |tag| async move {
                    tokio::time::sleep(HEARTBEAT_INTERVAL / 2).await;
                    Some((Ok(make_partition(tag)), tag.wrapping_add(1)))
                })))
            }
        }
        let sink = Arc::new(VecSink::new());
        let task_sink = Arc::clone(&sink);
        let handler = tokio::spawn(async move {
            // chunk_size far above what arrives, so no chunk is emitted.
            handle_stream_request(req(43), Arc::new(SlowRows), task_sink.as_ref(), 10_000).await;
        });
        tokio::time::sleep(HEARTBEAT_INTERVAL * 10).await;
        handler.abort();
        assert!(
            heartbeats(&sink) >= 8,
            "row progress must keep heartbeats flowing"
        );
    }

    /// Happy path: reader returns 5 partitions, chunk_size=2 →
    /// 3 chunk frames (2+2+1) + 1 Done with total_chunks=3.
    #[tokio::test]
    async fn happy_path_emits_chunks_then_done() {
        let reader = StaticReader {
            partitions: (1u8..=5).map(make_partition).collect(),
        };
        let sink = VecSink::new();

        handle_stream_request(req(11), Arc::new(reader), &sink, 2).await;

        let frames = sink.take();
        assert_eq!(frames.len(), 4);
        assert!(matches!(frames[0], Message::RangeReadStreamChunk(_)));
        assert!(matches!(frames[1], Message::RangeReadStreamChunk(_)));
        assert!(matches!(frames[2], Message::RangeReadStreamChunk(_)));
        let Message::RangeReadStreamDone(b) = &frames[3] else {
            panic!("last frame must be Done");
        };
        let done: RangeReadStreamDonePayload = bincode::deserialize(b).unwrap();
        assert_eq!(done.total_chunks, 3);
        assert!(!done.truncated);
    }

    /// Empty table: reader returns []. Coordinator still expects a
    /// terminator per replica → exactly one Done with total=0.
    #[tokio::test]
    async fn empty_table_emits_only_done() {
        let reader = StaticReader { partitions: vec![] };
        let sink = VecSink::new();

        handle_stream_request(req(12), Arc::new(reader), &sink, 4).await;

        let frames = sink.take();
        assert_eq!(frames.len(), 1);
        let Message::RangeReadStreamDone(b) = &frames[0] else {
            panic!("must be Done");
        };
        let done: RangeReadStreamDonePayload = bincode::deserialize(b).unwrap();
        assert_eq!(done.total_chunks, 0);
        assert!(!done.truncated);
    }

    /// Storage error: emit truncated Done so coordinator finishes
    /// without waiting for the idle-timeout watchdog. total_chunks
    /// must be 0 — no partial chunks were sent.
    #[tokio::test]
    async fn storage_error_emits_truncated_done_only() {
        let reader = FailingReader;
        let sink = VecSink::new();

        handle_stream_request(req(13), Arc::new(reader), &sink, 4).await;

        let frames = sink.take();
        assert_eq!(frames.len(), 1);
        let Message::RangeReadStreamDone(b) = &frames[0] else {
            panic!("must be Done");
        };
        let done: RangeReadStreamDonePayload = bincode::deserialize(b).unwrap();
        assert_eq!(done.total_chunks, 0);
        assert!(done.truncated, "truncated=true signals partial replica");
    }

    #[tokio::test]
    async fn partition_decode_error_emits_truncated_done_without_partial_chunks() {
        let reader = ErrorAfterReader;
        let sink = VecSink::new();

        handle_stream_request(req(14), Arc::new(reader), &sink, 4).await;

        let frames = sink.take();
        assert_eq!(
            frames.len(),
            1,
            "decode errors must not emit partial data from a corrupt stream"
        );
        let Message::RangeReadStreamDone(b) = &frames[0] else {
            panic!("only frame must be Done");
        };
        let done: RangeReadStreamDonePayload = bincode::deserialize(b).unwrap();
        assert_eq!(done.total_chunks, 0);
        assert!(
            done.truncated,
            "decode error must fail closed at coordinator"
        );
    }

    /// request_id propagates onto every emitted frame.
    #[tokio::test]
    async fn request_id_appears_on_every_frame() {
        let reader = StaticReader {
            partitions: vec![make_partition(1), make_partition(2), make_partition(3)],
        };
        let sink = VecSink::new();

        handle_stream_request(req(0xDEAD_BEEF), Arc::new(reader), &sink, 1).await;

        let frames = sink.take();
        for frame in &frames {
            let id = match frame {
                Message::RangeReadStreamChunk(b) => {
                    bincode::deserialize::<RangeReadStreamChunkPayload>(b)
                        .unwrap()
                        .request_id
                }
                Message::RangeReadStreamDone(b) => {
                    bincode::deserialize::<RangeReadStreamDonePayload>(b)
                        .unwrap()
                        .request_id
                }
                other => panic!("unexpected: {other:?}"),
            };
            assert_eq!(id, 0xDEAD_BEEF);
        }
    }

    /// RpcHandler shell: non-request messages are pass-through (None
    /// reply, nothing emitted via the sink).
    #[tokio::test]
    async fn rpc_handler_ignores_non_request_messages() {
        struct StaticFactory;
        #[async_trait]
        impl SinkFactory for StaticFactory {
            type Sink = VecSink;
            fn for_peer(&self, _from: PeerId, _request_id: u32) -> VecSink {
                VecSink::new()
            }
            async fn requester_row_order(&self, _from: PeerId) -> RequesterRowOrder {
                RequesterRowOrder::Typed
            }
        }
        let handler = RangeReadStreamRequestHandler::new(
            Arc::new(StaticReader { partitions: vec![] }),
            Arc::new(StaticFactory),
            4,
        );

        let from = (Uuid::nil(), "127.0.0.1:7000".parse().unwrap());
        let reply = handler
            .handle(
                from,
                Message::Ping {
                    nonce: 0,
                    sent_at: 0,
                },
            )
            .await;
        assert!(reply.is_none());
    }

    // -----------------------------------------------------------------------
    // ADR-020 lazy-iterator contract (memory boundedness)
    // -----------------------------------------------------------------------

    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    /// Reader that increments `partitions_yielded` every time
    /// `next()` on its stream produces a partition. A correctly
    /// lazy handler pulls chunk_size partitions, emits a chunk,
    /// drops it, and only THEN pulls the next chunk_size — so the
    /// counter at the moment the first chunk frame lands at the
    /// sink is ≤ chunk_size. A handler that materializes the whole
    /// list before emitting would have already pulled EVERY
    /// partition past the counter before the first emit.
    struct LazyContractReader {
        partitions: Mutex<Option<Vec<Partition>>>,
        partitions_yielded: Arc<AtomicUsize>,
    }
    impl LazyContractReader {
        fn new(partitions: Vec<Partition>, counter: Arc<AtomicUsize>) -> Self {
            Self {
                partitions: Mutex::new(Some(partitions)),
                partitions_yielded: counter,
            }
        }
    }
    impl StreamRangeReader for LazyContractReader {
        fn range_iter<'a>(
            &'a self,
            _table_id: &TableId,
            _projected_regular_ordinals: Option<&'a [u16]>,
            _start: Option<&'a ferrosa_common::key::DecoratedKey>,
        ) -> ferrosa_common::Result<PartitionStream<'a>> {
            let ps = self.partitions.lock().unwrap().take().unwrap_or_default();
            let counter = self.partitions_yielded.clone();
            // Yield Ok(partition) one at a time, bumping the
            // counter on each successful pull. The handler's
            // emission rate vs the counter rate is what proves
            // bounded memory.
            let stream = futures::stream::iter(ps).map(move |p| {
                counter.fetch_add(1, AtomicOrdering::Relaxed);
                Ok::<_, ferrosa_common::Error>(p)
            });
            Ok(Box::pin(stream))
        }
    }

    /// Sink that snapshots the yield counter the FIRST time a
    /// Chunk frame is emitted. Lazy handler: counter == chunk_size.
    /// Materializing handler: counter == total partition count.
    struct YieldWatermarkSink {
        watermark_at_first_chunk: Mutex<Option<usize>>,
        yield_counter: Arc<AtomicUsize>,
        frames: Mutex<Vec<Message>>,
    }
    impl YieldWatermarkSink {
        fn new(counter: Arc<AtomicUsize>) -> Self {
            Self {
                watermark_at_first_chunk: Mutex::new(None),
                yield_counter: counter,
                frames: Mutex::new(Vec::new()),
            }
        }
    }
    #[async_trait]
    impl ChunkSink for YieldWatermarkSink {
        async fn send(&self, msg: Message) {
            if matches!(msg, Message::RangeReadStreamChunk(_)) {
                let mut wm = self.watermark_at_first_chunk.lock().unwrap();
                if wm.is_none() {
                    *wm = Some(self.yield_counter.load(AtomicOrdering::Relaxed));
                }
            }
            self.frames.lock().unwrap().push(msg);
        }
    }

    /// ADR-020 memory boundedness — the handler MUST pull from a
    /// lazy iterator, never materialize the whole partition list
    /// before emitting. With chunk_size = 16 and 1000 partitions,
    /// the yield-counter at the moment the first chunk is emitted
    /// must be ≤ chunk_size (plus iterator-internal slack). The
    /// current trait's Vec-returning shape makes this impossible —
    /// this test will RED until `read_range` is replaced with a
    /// per-partition lazy iterator and the handler is rewired to
    /// pull from it.
    #[tokio::test]
    async fn handler_holds_at_most_chunk_size_partitions_before_first_emit() {
        const TOTAL: usize = 1000;
        const CHUNK: usize = 16;

        let partitions: Vec<Partition> = (0u8..=255)
            .cycle()
            .take(TOTAL)
            .map(make_partition)
            .collect();
        let counter = Arc::new(AtomicUsize::new(0));
        let reader = Arc::new(LazyContractReader::new(partitions, counter.clone()));
        let sink = YieldWatermarkSink::new(counter.clone());

        handle_stream_request(req(1), reader, &sink, CHUNK).await;

        let watermark = sink
            .watermark_at_first_chunk
            .lock()
            .unwrap()
            .expect("at least one chunk frame must have been emitted");
        assert!(
            watermark <= CHUNK,
            "handler materialized {watermark} partitions before emitting the first chunk; \
             ADR-020 requires lazy iteration (chunk_size={CHUNK})"
        );
    }

    struct CancelAfterFirstChunkSink {
        cancel: tokio_util::sync::CancellationToken,
        frames: Mutex<Vec<Message>>,
    }

    #[async_trait]
    impl ChunkSink for CancelAfterFirstChunkSink {
        async fn send(&self, msg: Message) {
            if matches!(msg, Message::RangeReadStreamChunk(_)) {
                self.cancel.cancel();
            }
            self.frames.lock().unwrap().push(msg);
        }
    }

    #[tokio::test]
    async fn stream_request_cancel_stops_reader_within_one_batch() {
        const CHUNK: usize = 4;
        let yielded = Arc::new(AtomicUsize::new(0));
        let partitions: Vec<Partition> =
            (0u8..=255).cycle().take(100).map(make_partition).collect();
        let reader = Arc::new(LazyContractReader::new(partitions, yielded.clone()));
        let cancel = tokio_util::sync::CancellationToken::new();
        let sink = CancelAfterFirstChunkSink {
            cancel: cancel.clone(),
            frames: Mutex::new(Vec::new()),
        };

        handle_stream_request_with_cancel(req(2), reader, &sink, CHUNK, cancel).await;

        let frames = sink.frames.lock().unwrap();
        let chunks = frames
            .iter()
            .filter(|msg| matches!(msg, Message::RangeReadStreamChunk(_)))
            .count();
        assert_eq!(chunks, 1, "producer must stop after observing cancel");
        assert!(
            !frames
                .iter()
                .any(|msg| matches!(msg, Message::RangeReadStreamDone(_))),
            "cancelled streams must stop without sending a successful Done terminator"
        );
        assert!(
            yielded.load(AtomicOrdering::Relaxed) <= CHUNK * 2,
            "producer pulled too far after cancel; yielded={}",
            yielded.load(AtomicOrdering::Relaxed)
        );
    }

    /// RpcHandler shell: malformed RangeReadStreamRequest payload
    /// returns None (no spawned task, coordinator times out).
    #[tokio::test]
    async fn rpc_handler_drops_undecodable_request() {
        struct StaticFactory;
        #[async_trait]
        impl SinkFactory for StaticFactory {
            type Sink = VecSink;
            fn for_peer(&self, _from: PeerId, _request_id: u32) -> VecSink {
                VecSink::new()
            }
            async fn requester_row_order(&self, _from: PeerId) -> RequesterRowOrder {
                RequesterRowOrder::Typed
            }
        }
        let handler = RangeReadStreamRequestHandler::new(
            Arc::new(StaticReader { partitions: vec![] }),
            Arc::new(StaticFactory),
            4,
        );

        let from = (Uuid::nil(), "127.0.0.1:7000".parse().unwrap());
        // Garbage bytes that won't deserialize.
        let reply = handler
            .handle(
                from,
                Message::RangeReadStreamRequest(Bytes::from_static(&[0xFF; 2])),
            )
            .await;
        assert!(reply.is_none());
    }
}

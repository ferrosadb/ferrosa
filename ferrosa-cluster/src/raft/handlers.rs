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

//! RPC handlers that bridge ferrosa-net messages to openraft API calls and
//! local storage reads.
//!
//! Each handler implements [`RpcHandler`] and is registered in the
//! `HandlerRegistry` during cluster initialization (Task 2).  The handlers
//! are the inbound counterparts of the outbound serialization done in
//! [`super::network`].
//!
//! # Handler Map
//!
//! | Message variant            | Handler              | Response variant          |
//! |----------------------------|----------------------|---------------------------|
//! | `RaftAppendEntries(bytes)` | [`RaftAppendHandler`]| `RaftAppendResponse(bytes)`|
//! | `RaftVote(bytes)`          | [`RaftVoteHandler`]  | `RaftVoteResponse(bytes)` |
//! | `RaftPreVote(bytes)`       | [`RaftPreVoteHandler`] | `RaftPreVoteResponse(bytes)` |
//! | `RaftInstallSnapshot(bytes)`| [`RaftSnapshotHandler`]| `RaftAppendResponse(bytes)`|
//! | `ReadRequest(bytes)`       | [`ReadRequestHandler`]| `ReadResponse(bytes)`    |
//! | `PartitionSuffixReadRequest(bytes)` | [`ReadRequestHandler`] | `ReadResponse(bytes)` |
//! | `PurgedReadRequest(bytes)` | [`ReadRequestHandler`] | `ReadResponse(bytes)` |
//!
//! # Serialization of Partition Data
//!
//! [`ferrosa_sstable::types::Partition`] and its sub-types do not implement
//! `serde::Serialize`/`Deserialize` (those crates have no serde dependency).
//! `ReadResponsePayload` therefore carries a [`PartitionWire`] type that
//! mirrors the partition structure using only owned primitives and can be
//! serialized with bincode.  The conversion helpers [`partition_to_wire`] and
//! [`partition_from_wire`] convert between the two representations.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use openraft::raft::{
    AppendEntriesRequest, InstallSnapshotRequest, InstallSnapshotResponse, PreVoteRequest,
    PreVoteResponse, VoteRequest, VoteResponse,
};
use serde::{Deserialize, Serialize};

use ferrosa_common::{CellBytes, CellValue, DecoratedKey, PartitionKey, Token};
use ferrosa_index::IndexKey;
use ferrosa_net::message::Message;
use ferrosa_net::rpc::error_reply::RemoteFailureKind;
use ferrosa_net::rpc::handler::{HandlerOutcome, PeerId, RpcHandler};
use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
use ferrosa_storage::column_layout::{ColumnLayout, UnknownColumn};
use ferrosa_storage::engine::StorageEngine;
use ferrosa_storage::TableId;

use super::FerrosRaftConfig;

// ---------------------------------------------------------------------------
// Replying
// ---------------------------------------------------------------------------

/// The body every Raft RPC handler shares: wait for Raft, decode the request,
/// run it, encode the response.
///
/// Each failure becomes a typed [`HandlerOutcome::Fail`] (outage 2026-10-10,
/// D2). These handlers used to return no reply at all, so the sender held its
/// stream slot until its own deadline and retried blind — on the
/// install-snapshot path that was one full timeout per refused chunk. The
/// server now logs and counts the failure and, for a peer that understands
/// error replies, answers at once.
async fn raft_rpc<Req, Resp, E, F, Fut>(
    handler: &'static str,
    lazy: &LazyRaft,
    bytes: &[u8],
    call: F,
    wrap: fn(Bytes) -> Message,
) -> HandlerOutcome
where
    Req: serde::de::DeserializeOwned + Send,
    Resp: Serialize,
    E: std::fmt::Display,
    F: FnOnce(Arc<super::FerrosRaft>, Req) -> Fut + Send,
    Fut: std::future::Future<Output = Result<Resp, E>> + Send,
{
    let Some(raft) = lazy.get().await else {
        return HandlerOutcome::fail(
            RemoteFailureKind::NotReady,
            format!("{handler}: Raft is not ready on this node (not initialised)"),
        );
    };
    let req: Req = match decode_raft_rpc_request(handler, bytes) {
        Ok(req) => req,
        Err(e) => {
            return HandlerOutcome::fail(
                RemoteFailureKind::RequestDecodeFailed,
                format!("{handler}: request failed to deserialize: {e}"),
            )
        }
    };
    let resp = match call(raft, req).await {
        Ok(resp) => resp,
        Err(e) => {
            return HandlerOutcome::fail(
                RemoteFailureKind::HandlerFailed,
                format!("{handler}: {e}"),
            )
        }
    };
    match bincode::serialize(&resp) {
        Ok(encoded) => HandlerOutcome::Reply(wrap(Bytes::from(encoded))),
        Err(e) => HandlerOutcome::fail(
            RemoteFailureKind::ResponseEncodeFailed,
            format!("{handler}: response failed to serialize: {e}"),
        ),
    }
}

/// Decode a Raft RPC request body (`AppendEntries`, `InstallSnapshot`, `Vote`)
/// in any layout a peer may still send: a 0.35.x peer encodes `ClusterConfig`
/// with an extra byte.
pub(crate) fn decode_raft_rpc_request<Req: serde::de::DeserializeOwned>(
    handler: &str,
    bytes: &[u8],
) -> bincode::Result<Req> {
    crate::config::cluster_config_wire::decode_with_legacy_fallback(handler, || {
        crate::config::cluster_config_wire::deserialize_bounded(bytes)
    })
}

/// Decode a data-path request body, or the typed failure that answers it.
pub(crate) fn decode_request<T: serde::de::DeserializeOwned>(
    handler: &'static str,
    bytes: &[u8],
) -> Result<T, Box<HandlerOutcome>> {
    bincode::deserialize(bytes).map_err(|e| {
        Box::new(HandlerOutcome::fail(
            RemoteFailureKind::RequestDecodeFailed,
            format!("{handler}: request failed to deserialize: {e}"),
        ))
    })
}

/// [`decode_request`] of a read, and the column layout its answer must use.
pub(crate) fn decode_row_request<T: Serialize + serde::de::DeserializeOwned>(
    handler: &'static str,
    bytes: &[u8],
) -> Result<(T, Option<ColumnLayout>), Box<HandlerOutcome>> {
    crate::row_layout::decode_with_layout(bytes).map_err(|e| {
        Box::new(HandlerOutcome::fail(
            RemoteFailureKind::RequestDecodeFailed,
            format!("{handler}: request failed to deserialize: {e}"),
        ))
    })
}

/// Renumber what this node read under `own` to the requester's columns.
/// Columns the requester does not know are left out: it did not ask for them.
/// A column it knows with another type fails the read.
fn answer_in_layout(
    handler: &'static str,
    own: &ColumnLayout,
    requester: Option<&ColumnLayout>,
    partition: &mut Partition,
) -> Result<(), Box<HandlerOutcome>> {
    match crate::row_layout::mapping(Some(own), requester)
        .map_partition(partition, UnknownColumn::Omit)
    {
        Ok(omitted) => {
            crate::row_layout::note_omitted(omitted);
            Ok(())
        }
        Err(e) => {
            crate::row_layout::note_refused();
            Err(Box::new(storage_failure(handler, "column mapping", e)))
        }
    }
}

/// Encode a data-path reply, or the typed failure that answers instead.
///
/// Never an EMPTY payload in place of a failure: an empty reply is
/// indistinguishable from a replica that legitimately matched nothing, so the
/// coordinator would serve a short answer as a complete one.
pub(crate) fn reply_outcome<T: Serialize>(
    handler: &'static str,
    payload: &T,
    wrap: fn(Bytes) -> Message,
) -> HandlerOutcome {
    match bincode::serialize(payload) {
        Ok(encoded) => HandlerOutcome::Reply(wrap(Bytes::from(encoded))),
        Err(e) => HandlerOutcome::fail(
            RemoteFailureKind::ResponseEncodeFailed,
            format!("{handler}: response failed to serialize: {e}"),
        ),
    }
}

/// A replica's local storage could not serve the request. Answered as a typed
/// failure naming the storage error (outage 2026-10-10, t_9113289f): a replica
/// that stays silent costs the coordinator its whole lane deadline (10 s per
/// read in the outage) before it tries another replica, and one that answers
/// "nothing here" is a confident wrong answer.
pub(crate) fn storage_failure(
    handler: &'static str,
    operation: &str,
    error: impl std::fmt::Display,
) -> HandlerOutcome {
    HandlerOutcome::fail(
        RemoteFailureKind::HandlerFailed,
        format!("{handler}: {operation} failed: {error}"),
    )
}

/// A replica's local search failed. A backpressure refusal (its index is being
/// built) ran nothing and clears by itself, so it is answered `NotReady`, which
/// the coordinator passes on as retryable. Anything else is
/// [`storage_failure`].
fn search_failure(
    handler: &'static str,
    operation: &str,
    error: ferrosa_common::Error,
) -> HandlerOutcome {
    if error.is_backpressure() {
        return HandlerOutcome::fail(
            RemoteFailureKind::NotReady,
            format!("{handler}: {operation} refused: {error}"),
        );
    }
    storage_failure(handler, operation, error)
}

/// A Raft handler was routed a message type it does not handle: a
/// registration bug, answered rather than left to the sender's deadline.
pub(crate) fn unexpected_message(handler: &'static str, msg: &Message) -> HandlerOutcome {
    HandlerOutcome::fail(
        RemoteFailureKind::HandlerFailed,
        format!("{handler}: unexpected message type {:?}", msg.msg_type()),
    )
}

// ---------------------------------------------------------------------------
// Wire types (serde-capable mirrors for sstable types)
// ---------------------------------------------------------------------------

/// Serializable mirror of [`DeletionTime`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DeletionTimeWire {
    pub marked_for_delete_at: i64,
    pub local_deletion_time: u32,
}

impl From<DeletionTime> for DeletionTimeWire {
    fn from(d: DeletionTime) -> Self {
        Self {
            marked_for_delete_at: d.marked_for_delete_at,
            local_deletion_time: d.local_deletion_time,
        }
    }
}

impl From<DeletionTimeWire> for DeletionTime {
    fn from(w: DeletionTimeWire) -> Self {
        DeletionTime {
            marked_for_delete_at: w.marked_for_delete_at,
            local_deletion_time: w.local_deletion_time,
        }
    }
}

/// Serializable mirror of [`LivenessInfo`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LivenessInfoWire {
    pub timestamp: i64,
    pub ttl: i32,
    pub local_deletion_time: i32,
}

impl From<LivenessInfo> for LivenessInfoWire {
    fn from(l: LivenessInfo) -> Self {
        Self {
            timestamp: l.timestamp,
            ttl: l.ttl,
            local_deletion_time: l.local_deletion_time,
        }
    }
}

impl From<LivenessInfoWire> for LivenessInfo {
    fn from(w: LivenessInfoWire) -> Self {
        LivenessInfo {
            timestamp: w.timestamp,
            ttl: w.ttl,
            local_deletion_time: w.local_deletion_time,
        }
    }
}

/// Serializable mirror of [`CellValue`], including a complex (non-frozen
/// collection) cell's [`path`](CellValue::path).
///
/// # Wire format (bincode, positional)
///
/// - **Simple cell** (`path == None`): the original layout, byte for byte —
///   `value: Option<Vec<u8>>` (bincode Option tag `0`/`1`), `timestamp`,
///   `ttl`, `local_deletion_time`. Old and new nodes exchange (and digest)
///   simple data identically.
/// - **Complex cell** (`path == Some`): [`COMPLEX_CELL_TAG`] (`2`) in the byte
///   where the Option tag sits, then `value: Option<Vec<u8>>`, `path: Vec<u8>`,
///   `timestamp`, `ttl`, `local_deletion_time`.
///
/// bincode rejects any Option tag other than `0`/`1`, so a node built before
/// this format fails the whole message with the typed
/// `bincode::ErrorKind::InvalidTagEncoding(2)` rather than reading an element
/// as a path-less cell (`legacy_decoder_rejects_complex_cells_with_a_decode_error`).
/// What the old node then does is up to its call site: reads count the replica
/// as failed and range streams fail, but the old row-stream receiver stored an
/// undecodable payload as a raw live cell, so topology changes (bootstrap,
/// decommission, rebalance) must not stream from a new node to an old one.
/// Before this format the sender asserted and the receiver dropped every path.
#[derive(Debug, Clone, PartialEq)]
pub struct CellValueWire {
    pub value: Option<CellBytes>,
    pub timestamp: i64,
    pub ttl: i32,
    pub local_deletion_time: i32,
    pub path: Option<Vec<u8>>,
}

/// Leading byte of a complex cell on the wire. Occupies the slot of the simple
/// layout's Option tag (`0` = None, `1` = Some), so it must never be `0` or `1`.
pub const COMPLEX_CELL_TAG: u8 = 2;

/// Emit one cell in [`CellValueWire`]'s layout from borrowed parts. The single
/// encoder behind the owned `Serialize` impl and the borrowed partition
/// serializers, so the three cannot drift apart.
fn serialize_cell_wire_into<W: std::io::Write>(
    writer: &mut W,
    cell: &CellValue,
) -> Result<(), bincode::Error> {
    match &cell.path {
        None => bincode::serialize_into(&mut *writer, &cell.value)?,
        Some(path) => {
            bincode::serialize_into(&mut *writer, &COMPLEX_CELL_TAG)?;
            bincode::serialize_into(&mut *writer, &cell.value)?;
            bincode::serialize_into(&mut *writer, path)?;
        }
    }
    bincode::serialize_into(&mut *writer, &cell.timestamp)?;
    bincode::serialize_into(&mut *writer, &cell.ttl)?;
    bincode::serialize_into(&mut *writer, &cell.local_deletion_time)?;
    Ok(())
}

impl Serialize for CellValueWire {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeTuple;
        // A bincode tuple is its elements concatenated — the same bytes the
        // derived struct impl produced for the simple layout.
        match &self.path {
            None => {
                let mut t = s.serialize_tuple(4)?;
                t.serialize_element(&self.value)?;
                t.serialize_element(&self.timestamp)?;
                t.serialize_element(&self.ttl)?;
                t.serialize_element(&self.local_deletion_time)?;
                t.end()
            }
            Some(path) => {
                let mut t = s.serialize_tuple(6)?;
                t.serialize_element(&COMPLEX_CELL_TAG)?;
                t.serialize_element(&self.value)?;
                t.serialize_element(path)?;
                t.serialize_element(&self.timestamp)?;
                t.serialize_element(&self.ttl)?;
                t.serialize_element(&self.local_deletion_time)?;
                t.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for CellValueWire {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        // The longest layout (complex) has six elements; the simple one stops
        // after four. bincode does not encode a tuple length, so the visitor
        // reads exactly the elements the leading tag says are there.
        d.deserialize_tuple(6, CellValueWireVisitor)
    }
}

struct CellValueWireVisitor;

impl<'de> serde::de::Visitor<'de> for CellValueWireVisitor {
    type Value = CellValueWire;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a CellValueWire (simple or complex layout)")
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        use serde::de::Error as _;
        fn next<'de, T: Deserialize<'de>, A: serde::de::SeqAccess<'de>>(
            seq: &mut A,
            field: &'static str,
        ) -> Result<T, A::Error> {
            seq.next_element()?
                .ok_or_else(|| A::Error::custom(format!("CellValueWire: missing {field}")))
        }

        let tag: u8 = next(&mut seq, "leading tag")?;
        let (value, path) = match tag {
            0 => (None, None),
            1 => (Some(next::<CellBytes, _>(&mut seq, "value")?), None),
            COMPLEX_CELL_TAG => {
                let value: Option<CellBytes> = next(&mut seq, "complex value")?;
                let path: Vec<u8> = next(&mut seq, "complex path")?;
                (value, Some(path))
            }
            other => {
                return Err(A::Error::custom(format!(
                    "CellValueWire: unknown leading tag {other} (0/1 = simple cell, \
                     {COMPLEX_CELL_TAG} = complex cell); sent by a newer node?"
                )))
            }
        };
        Ok(CellValueWire {
            value,
            timestamp: next(&mut seq, "timestamp")?,
            ttl: next(&mut seq, "ttl")?,
            local_deletion_time: next(&mut seq, "local_deletion_time")?,
            path,
        })
    }
}

impl From<CellValue> for CellValueWire {
    fn from(c: CellValue) -> Self {
        Self {
            value: c.value,
            timestamp: c.timestamp,
            ttl: c.ttl,
            local_deletion_time: c.local_deletion_time,
            path: c.path,
        }
    }
}

impl From<CellValueWire> for CellValue {
    fn from(w: CellValueWire) -> Self {
        CellValue {
            value: w.value,
            timestamp: w.timestamp,
            ttl: w.ttl,
            local_deletion_time: w.local_deletion_time,
            path: w.path,
        }
    }
}

/// Serializable mirror of [`Row`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RowWire {
    pub clustering: Vec<u8>,
    pub cells: Vec<(u16, CellValueWire)>,
    pub deletion: DeletionTimeWire,
    pub primary_key_liveness: LivenessInfoWire,
}

impl From<Row> for RowWire {
    fn from(r: Row) -> Self {
        Self {
            clustering: r.clustering,
            cells: r.cells.into_iter().map(|(i, c)| (i, c.into())).collect(),
            deletion: r.deletion.into(),
            primary_key_liveness: r.primary_key_liveness.into(),
        }
    }
}

/// Encode a borrowed row. The wire form owns its fields, but a cell's payload
/// is a [`CellBytes`], whose clone shares the bytes (one refcount), so a row
/// still shared with the memtable or a reader is encoded without copying any
/// cell payload; only the clustering key and a complex cell's path are owned
/// copies.
impl From<&Row> for RowWire {
    fn from(r: &Row) -> Self {
        Self {
            clustering: r.clustering.as_slice().to_vec(),
            cells: r
                .cells
                .iter()
                .map(|(i, c)| (*i, shared_cell_wire(c)))
                .collect(),
            deletion: r.deletion.into(),
            primary_key_liveness: r.primary_key_liveness.into(),
        }
    }
}

/// The wire form of a borrowed cell, sharing its payload bytes.
fn shared_cell_wire(cell: &CellValue) -> CellValueWire {
    CellValueWire {
        value: cell.value.clone(),
        timestamp: cell.timestamp,
        ttl: cell.ttl,
        local_deletion_time: cell.local_deletion_time,
        path: cell.path.as_deref().map(<[u8]>::to_vec),
    }
}

/// Encode a shared row: moved when this is the last handle, borrowed otherwise.
impl From<Arc<Row>> for RowWire {
    fn from(r: Arc<Row>) -> Self {
        match Arc::try_unwrap(r) {
            Ok(owned) => Self::from(owned),
            Err(shared) => Self::from(&*shared),
        }
    }
}

/// Decode into a fresh shared row.
impl From<RowWire> for Arc<Row> {
    fn from(w: RowWire) -> Self {
        Arc::new(Row::from(w))
    }
}

impl From<RowWire> for Row {
    fn from(w: RowWire) -> Self {
        Row {
            clustering: w.clustering,
            cells: w.cells.into_iter().map(|(i, c)| (i, c.into())).collect(),
            deletion: w.deletion.into(),
            primary_key_liveness: w.primary_key_liveness.into(),
        }
    }
}

/// Serializable mirror of [`Partition`].
///
/// Carries all partition fields as owned primitives so that bincode can
/// serialize the full partition over the wire.  The decorated key is split
/// into `token` (i64) and `key_bytes` (raw bytes of the partition key).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PartitionWire {
    pub token: i64,
    pub key_bytes: Vec<u8>,
    pub deletion: DeletionTimeWire,
    pub static_row: Option<RowWire>,
    pub rows: Vec<RowWire>,
}

/// Emit the bincode wire bytes for `p` (as if it had been
/// converted with [`partition_to_wire`] then `bincode::serialize`d)
/// **without cloning the partition or any of its rows or cells**.
///
/// Each `Option<Vec<u8>>` cell value is serialised by reference;
/// the per-row conversion to `RowWire` is inlined into the writer
/// rather than building a `Vec<RowWire>` intermediate. Per-call
/// transient allocation is whatever bincode's small scratch state
/// uses, independent of partition row count or cell-value size.
///
/// Used by the streaming range-read producer and the chunked
/// repair Apply send path to avoid the
/// `chunk.iter().cloned().map(partition_to_wire).collect::<Vec<_>>()`
/// allocation that scales with chunk size × partition size.
///
/// Output is byte-identical to
/// `bincode::serialize(&partition_to_wire(p.clone()))` — pinned
/// by `serialize_partition_to_wire_borrowed_matches_legacy`.
pub fn serialize_partition_to_wire_borrowed<W: std::io::Write>(
    writer: &mut W,
    p: &Partition,
) -> Result<(), bincode::Error> {
    // PartitionWire field order: token, key_bytes, deletion,
    // static_row, rows.
    bincode::serialize_into(&mut *writer, &p.key.token.0)?;
    bincode::serialize_into(&mut *writer, p.key.key.as_bytes())?;
    serialize_deletion_time_borrowed(
        &mut *writer,
        p.deletion.marked_for_delete_at,
        p.deletion.local_deletion_time,
    )?;
    // Option<RowWire>: bincode tag (default u8) + inline payload.
    // The zero-or-one static-row clone is a one-time cost per
    // partition — negligible next to the row stream below.
    let static_wire = p.static_row.clone().map(RowWire::from);
    bincode::serialize_into(&mut *writer, &static_wire)?;
    drop(static_wire);
    // Vec<RowWire>: bincode emits length (u64) + items inline.
    // Emit length then iterate, serialising each row from its
    // owning slot — no intermediate Vec<RowWire>.
    let n = p.rows.len() as u64;
    bincode::serialize_into(&mut *writer, &n)?;
    for row in &p.rows {
        serialize_row_to_wire_borrowed(&mut *writer, row)?;
    }
    Ok(())
}

/// Inlined `RowWire` bincode emission from a borrowed `Row`. Each
/// cell's `value: Option<Vec<u8>>` is serialised by reference —
/// no clone. The cell tuple `(u16, CellValueWire)` is emitted
/// field-by-field to match the wire layout exactly.
fn serialize_row_to_wire_borrowed<W: std::io::Write>(
    writer: &mut W,
    row: &Row,
) -> Result<(), bincode::Error> {
    // RowWire: clustering, cells, deletion, primary_key_liveness.
    bincode::serialize_into(&mut *writer, &row.clustering)?;
    // Vec<(u16, CellValueWire)>: length + items.
    let n_cells = row.cells.len() as u64;
    bincode::serialize_into(&mut *writer, &n_cells)?;
    for (idx, cell) in &row.cells {
        bincode::serialize_into(&mut *writer, idx)?;
        // The shared CellValueWire encoder, so a complex cell's path is
        // carried here exactly as the owned path carries it.
        serialize_cell_wire_into(&mut *writer, cell)?;
    }
    serialize_deletion_time_borrowed(
        &mut *writer,
        row.deletion.marked_for_delete_at,
        row.deletion.local_deletion_time,
    )?;
    // LivenessInfoWire field order: timestamp, ttl,
    // local_deletion_time.
    bincode::serialize_into(&mut *writer, &row.primary_key_liveness.timestamp)?;
    bincode::serialize_into(&mut *writer, &row.primary_key_liveness.ttl)?;
    bincode::serialize_into(&mut *writer, &row.primary_key_liveness.local_deletion_time)?;
    Ok(())
}

fn serialize_deletion_time_borrowed<W: std::io::Write>(
    writer: &mut W,
    marked_for_delete_at: i64,
    local_deletion_time: u32,
) -> Result<(), bincode::Error> {
    bincode::serialize_into(&mut *writer, &marked_for_delete_at)?;
    bincode::serialize_into(&mut *writer, &local_deletion_time)?;
    Ok(())
}

/// Convert a [`Partition`] into its wire representation.
pub fn partition_to_wire(p: Partition) -> PartitionWire {
    PartitionWire {
        token: p.key.token.0,
        key_bytes: p.key.key.as_bytes().to_vec(),
        deletion: p.deletion.into(),
        static_row: p.static_row.map(Into::into),
        rows: p.rows.into_iter().map(Into::into).collect(),
    }
}

/// Reconstruct a [`Partition`] from its wire representation.
///
/// The token is taken from the wire; the [`DecoratedKey`] is rebuilt by
/// constructing the key from raw bytes and keeping the transmitted token
/// rather than recomputing it (avoids hashing on the receiver side and
/// preserves the sender's view of the token exactly).
pub fn partition_from_wire(w: PartitionWire) -> Partition {
    let key = PartitionKey::new(w.key_bytes);
    let decorated = DecoratedKey {
        token: Token(w.token),
        key,
    };
    Partition {
        key: decorated,
        deletion: w.deletion.into(),
        static_row: w.static_row.map(Into::into),
        rows: w.rows.into_iter().map(Into::into).collect(),
    }
}

// ---------------------------------------------------------------------------
// Payload types
// ---------------------------------------------------------------------------

/// Payload for a remote read request.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadRequestPayload {
    /// Keyspace name.
    pub keyspace: String,
    /// Table name.
    pub table: String,
    /// Raw partition key bytes.
    pub key: Vec<u8>,
    /// If true, return only the CRC32 digest, not the full partition data.
    pub digest_only: bool,
    /// Maximum number of rows to return per response page.
    /// 0 means unlimited (backwards-compatible default).
    #[serde(default)]
    pub page_size: u32,
    /// Opaque page state from a previous response. Empty = start from beginning.
    #[serde(default)]
    pub page_state: Vec<u8>,
    /// Exact clustering key bytes for full primary-key reads. Empty means
    /// return partition rows according to page_size/page_state.
    #[serde(default)]
    pub clustering: Vec<u8>,
}

/// Additive wire payload for a bounded partition suffix read.
///
/// This deliberately uses a distinct internode message type rather than
/// appending a positional bincode field to [`ReadRequestPayload`]. A new node
/// therefore continues to decode legacy requests byte-for-byte, while an old
/// node rejects this unknown operation instead of silently dropping the suffix
/// bound and returning a prefix.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartitionSuffixReadRequestPayload {
    /// Wire-schema version. The only supported value is 1.
    pub version: u8,
    /// Unchanged legacy request fields used for table, key, digest, and limit.
    pub request: ReadRequestPayload,
    /// Exclusive clustering-key lower bound. Must be non-empty.
    pub start_clustering: Vec<u8>,
}

/// Payload of a `PurgedReadRequest`: a whole-partition full read whose answer
/// leaves out what the replica's own compaction would drop (CL-82).
///
/// A distinct message type, sent only to a peer advertising
/// `ferrosa_net::handshake::CAP_PURGED_READ`, so a build that predates it is
/// never asked. Only an unsliced read qualifies: dropping a whole row from a
/// page would move the caller's resume point and its end-of-partition test.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgedReadRequestPayload {
    /// Wire-schema version. The only supported value is 1.
    pub version: u8,
    /// A whole-partition full read: `digest_only` false, no page, no clustering.
    pub request: ReadRequestPayload,
}

/// Reply to a `PurgedReadRequest`, carried in a `ReadResponse` frame.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PurgedReadResponsePayload {
    /// The read, its `partition` without what this replica's compaction would
    /// drop: what is past grace and below its own guard
    /// (`compaction::purge::repair_guard`). `digest` is over the read before
    /// that, the digest a digest-only read from this replica returns.
    pub response: ReadResponsePayload,
    /// The newest timestamp of anything left out, `None` when nothing was.
    pub newest_left_out: Option<i64>,
}

/// Payload for a remote read response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadResponsePayload {
    /// True if the partition was found.
    pub found: bool,
    /// Partition data, or `None` if `digest_only` was set or the key was not found.
    pub partition: Option<PartitionWire>,
    /// Newest row timestamp in the partition (microseconds since epoch).
    /// `i64::MIN` if not found.
    pub timestamp: i64,
    /// CRC32 digest of the serialized partition.  `None` if not found.
    pub digest: Option<u32>,
    /// If true, more pages are available. Send another ReadRequest with
    /// `page_state` set to `next_page_state` to get the next chunk.
    #[serde(default)]
    pub has_more: bool,
    /// Opaque state for fetching the next page.
    #[serde(default)]
    pub next_page_state: Vec<u8>,
}

// ---------------------------------------------------------------------------
// Digest helper
// ---------------------------------------------------------------------------

/// Compute a CRC32 digest of a partition by hashing its wire encoding.
///
/// Uses `crc32fast` for speed.  The digest is over the bincode-serialized
/// [`PartitionWire`] so that it is byte-for-byte identical on every node that
/// holds the same partition.
///
/// Returns an error if the partition cannot be serialized to bincode.
pub fn compute_partition_digest(partition: &Partition) -> Result<u32, bincode::Error> {
    // Format: token || key_bytes || deletion || static_row ||
    // rows... || row_count.
    //
    // Row count is emitted LAST so the streaming SSTable walker
    // (see `PartitionDigestStream`) can hash rows as they're
    // decoded without knowing the total in advance. This function
    // exists as the reference impl and matches the streaming
    // variants exactly — pinned by
    // `partition_digest_streaming_matches_legacy`.
    let mut stream = PartitionDigestStream::new(
        partition.key.token.0,
        partition.key.key.as_bytes(),
        partition.deletion,
        partition.static_row.as_ref(),
    )?;
    for row in &partition.rows {
        stream.update_row(row)?;
    }
    stream.finalize()
}

/// Bridges `bincode`'s `serialize_into(W: std::io::Write, _)` into the
/// `crc32fast::Hasher::update(&[u8])` API. Lets the serialiser stream
/// its bytes straight into the hasher without ever holding the full
/// serialised partition in a `Vec<u8>` — which is the difference
/// between a Merkle build that fits in the 2 GiB cgroup and one that
/// doesn't.
struct CrcHashWriter<'a> {
    hasher: &'a mut crc32fast::Hasher,
}

impl<'a> std::io::Write for CrcHashWriter<'a> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.hasher.update(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Byte-identical to [`compute_partition_digest`] but **never
/// clones the partition's rows or cells**. Walks
/// `partition.rows` row-by-row, converts one row at a time into
/// its `RowWire` form, serialises it directly into the CRC hasher,
/// and drops it before touching the next row. Peak transient
/// allocation during a hash is the bytes of a **single row** plus
/// bincode's small scratch state — independent of how many rows
/// the partition has or how big each cell value is.
///
/// On the fmem entity_store this drops anon-RSS growth during a
/// Merkle build from ~80 MB/s of churn (one full partition clone
/// plus one same-sized bincode buffer per hash, freed but holding
/// pages back from the OS) to a small steady-state value, so the
/// concurrent builds a single repair triggers on a 1 GB-class
/// replica fit comfortably inside the 2 GiB cgroup that the
/// legacy shape OOM-killed.
///
/// Wire-format equivalence with [`compute_partition_digest`] is
/// pinned by `partition_digest_streaming_matches_legacy` in the
/// test module — bincode default options encode `Vec<T>` as
/// `u64-LE length || items`, so emitting the length and then each
/// row individually produces the same byte stream as serialising
/// `Vec<RowWire>` in one shot.
pub fn compute_partition_digest_streaming(partition: &Partition) -> Result<u32, bincode::Error> {
    // Same shape as [`compute_partition_digest`] — both go through
    // `PartitionDigestStream`. Kept under its own name for callers
    // that already discovered it; the only difference from the
    // legacy entry point is that this one is the "streamy" name.
    compute_partition_digest(partition)
}

/// The digest a QUORUM read compares between replicas: over `partition` without
/// the data compaction may already have dropped on some replica
/// ([`StorageEngine::read_purge_horizon`]). Two replicas that purged at different
/// times hold the same visible data, and a raw digest called that a divergence,
/// so read repair wrote the purged rows back on every read until both had
/// compacted. A partition with nothing purgeable hashes exactly as
/// [`compute_partition_digest`] does, so a node running this agrees with an older
/// node on every such partition.
pub fn read_digest(
    storage: &StorageEngine,
    table_id: &TableId,
    partition: &Partition,
) -> Result<u32, bincode::Error> {
    match storage.read_purge_horizon(table_id) {
        Some(gc_before) => purged_partition_digest(partition, gc_before),
        None => compute_partition_digest(partition),
    }
}

/// [`compute_partition_digest`] of `partition` as a purge at horizon
/// `gc_before` with an open overlap guard would leave it, computed without
/// copying the partition.
pub fn purged_partition_digest(
    partition: &Partition,
    gc_before: i64,
) -> Result<u32, bincode::Error> {
    use ferrosa_storage::compaction::purge::{
        purged_partition_deletion, read_view_policy, PurgedRow,
    };
    // Hash the purged form one borrowed row at a time: no row data is copied, so
    // the digest's working set stays one row whatever the partition's size.
    let policy = read_view_policy(gc_before);
    let static_view = partition
        .static_row
        .as_ref()
        .map(|row| PurgedRow::new(row, &policy))
        .filter(|view| !view.removes_static_row());
    let mut stream = PartitionDigestStream::new_with_static_view(
        partition.key.token.0,
        partition.key.key.as_bytes(),
        purged_partition_deletion(partition.deletion, &policy),
        static_view.as_ref(),
    )?;
    for row in &partition.rows {
        let view = PurgedRow::new(row, &policy);
        if !view.removes_row() {
            stream.update_purged_row(&view)?;
        }
    }
    stream.finalize()
}

/// [`serialize_row_borrowed`] over a purged view: the same byte layout, so a row
/// with nothing purgeable hashes identically either way.
fn serialize_purged_row<W: std::io::Write>(
    writer: &mut W,
    row: &ferrosa_storage::compaction::purge::PurgedRow<'_>,
) -> Result<(), bincode::Error> {
    bincode::serialize_into(&mut *writer, row.clustering())?;
    let n_cells = row.cells().count() as u64;
    bincode::serialize_into(&mut *writer, &n_cells)?;
    for (idx, cell) in row.cells() {
        bincode::serialize_into(&mut *writer, idx)?;
        serialize_cell_wire_into(&mut *writer, cell)?;
    }
    let deletion = row.deletion();
    serialize_deletion_time(
        &mut *writer,
        deletion.marked_for_delete_at,
        deletion.local_deletion_time,
    )?;
    let liveness = row.liveness();
    bincode::serialize_into(&mut *writer, &liveness.timestamp)?;
    bincode::serialize_into(&mut *writer, &liveness.ttl)?;
    bincode::serialize_into(&mut *writer, &liveness.local_deletion_time)?;
    Ok(())
}

/// Emit a `Row` in `RowWire`'s on-wire byte layout without cloning
/// any of its cell contents. `bincode::serialize_into(&mut writer,
/// &row.clustering)` already passes the bytes of `row.clustering`
/// by reference, and the same is true for each cell's
/// `Option<Vec<u8>>` value — serde walks the Option tag, then if
/// Some it writes the length followed by the borrowed bytes.
fn serialize_row_borrowed<W: std::io::Write>(
    writer: &mut W,
    row: &ferrosa_sstable::types::Row,
) -> Result<(), bincode::Error> {
    // clustering: Vec<u8>
    bincode::serialize_into(&mut *writer, &row.clustering)?;
    // cells: Vec<(u16, CellValueWire)> — emit len then each pair
    let n_cells = row.cells.len() as u64;
    bincode::serialize_into(&mut *writer, &n_cells)?;
    for (idx, cell) in &row.cells {
        bincode::serialize_into(&mut *writer, idx)?;
        // Same encoder as the wire, so the digest covers a complex cell's
        // path: replicas whose collections differ only by path must not agree.
        serialize_cell_wire_into(&mut *writer, cell)?;
    }
    // deletion: DeletionTimeWire
    serialize_deletion_time(
        &mut *writer,
        row.deletion.marked_for_delete_at,
        row.deletion.local_deletion_time,
    )?;
    // primary_key_liveness: LivenessInfoWire — fields in order
    bincode::serialize_into(&mut *writer, &row.primary_key_liveness.timestamp)?;
    bincode::serialize_into(&mut *writer, &row.primary_key_liveness.ttl)?;
    bincode::serialize_into(&mut *writer, &row.primary_key_liveness.local_deletion_time)?;
    Ok(())
}

/// Row-by-row streaming variant of [`compute_partition_digest`].
///
/// Caller seeds the digest with the partition header (token, key
/// bytes, partition-level deletion, optional static row, and the
/// **exact** number of clustered rows that will be fed), then calls
/// [`PartitionDigestStream::update_row`] once per clustered row in
/// the same order they appear in the partition, and finally
/// [`PartitionDigestStream::finalize`] to get the CRC.
///
/// This lets the SSTable walker hash a multi-MB partition without
/// ever materialising a `Partition` struct — peak transient
/// allocation per row is the bincode scratch state, and each row's
/// cell payloads are serialised by reference. Combined with the
/// `walk_token_range` streaming merge, the per-session working set
/// during a Merkle build no longer scales with partition size.
///
/// The output is byte-identical to
/// `compute_partition_digest(&partition)` when the same header +
/// rows are provided in declaration order — pinned by
/// `partition_digest_stream_matches_legacy_with_multiple_rows`.
pub struct PartitionDigestStream {
    hasher: crc32fast::Hasher,
    rows_so_far: u64,
}

impl PartitionDigestStream {
    /// Initialise the digest with the partition header. **Row count
    /// is not required at this point** — the streaming format puts
    /// it at the end so the SSTable walker can feed rows as they're
    /// decoded without knowing the total in advance.
    pub fn new(
        token: i64,
        key_bytes: &[u8],
        deletion: ferrosa_sstable::types::DeletionTime,
        static_row: Option<&ferrosa_sstable::types::Row>,
    ) -> Result<Self, bincode::Error> {
        let mut hasher = crc32fast::Hasher::new();
        {
            let mut writer = CrcHashWriter {
                hasher: &mut hasher,
            };
            bincode::serialize_into(&mut writer, &token)?;
            bincode::serialize_into(&mut writer, key_bytes)?;
            serialize_deletion_time(
                &mut writer,
                deletion.marked_for_delete_at,
                deletion.local_deletion_time,
            )?;
            // Zero-or-one static-row clone — negligible per partition.
            let static_wire = static_row.cloned().map(RowWire::from);
            bincode::serialize_into(&mut writer, &static_wire)?;
        }
        Ok(Self {
            hasher,
            rows_so_far: 0,
        })
    }

    /// [`Self::new`] with the static row given as a purged view
    /// ([`read_digest`]). Byte-identical to `new` with the row the view
    /// describes; the static row is serialised by reference, not cloned.
    pub fn new_with_static_view(
        token: i64,
        key_bytes: &[u8],
        deletion: ferrosa_sstable::types::DeletionTime,
        static_row: Option<&ferrosa_storage::compaction::purge::PurgedRow<'_>>,
    ) -> Result<Self, bincode::Error> {
        let mut hasher = crc32fast::Hasher::new();
        {
            let mut writer = CrcHashWriter {
                hasher: &mut hasher,
            };
            bincode::serialize_into(&mut writer, &token)?;
            bincode::serialize_into(&mut writer, key_bytes)?;
            serialize_deletion_time(
                &mut writer,
                deletion.marked_for_delete_at,
                deletion.local_deletion_time,
            )?;
            // bincode encodes `Option<T>` as a one-byte tag, then `T` when Some.
            match static_row {
                None => bincode::serialize_into(&mut writer, &0u8)?,
                Some(view) => {
                    bincode::serialize_into(&mut writer, &1u8)?;
                    serialize_purged_row(&mut writer, view)?;
                }
            }
        }
        Ok(Self {
            hasher,
            rows_so_far: 0,
        })
    }

    /// [`Self::update_row`] over a purged view of the row.
    pub fn update_purged_row(
        &mut self,
        row: &ferrosa_storage::compaction::purge::PurgedRow<'_>,
    ) -> Result<(), bincode::Error> {
        let mut writer = CrcHashWriter {
            hasher: &mut self.hasher,
        };
        serialize_purged_row(&mut writer, row)?;
        self.rows_so_far += 1;
        Ok(())
    }

    /// Fold a single clustered row into the running digest. Cells
    /// are serialised by reference — `row` is never cloned.
    pub fn update_row(&mut self, row: &ferrosa_sstable::types::Row) -> Result<(), bincode::Error> {
        let mut writer = CrcHashWriter {
            hasher: &mut self.hasher,
        };
        serialize_row_borrowed(&mut writer, row)?;
        self.rows_so_far += 1;
        Ok(())
    }

    /// Emit the row count last and return the final CRC. Putting
    /// the count at the end is what lets the streaming SSTable
    /// walker hash a partition without knowing how many rows it
    /// has up front.
    pub fn finalize(self) -> Result<u32, bincode::Error> {
        let Self {
            mut hasher,
            rows_so_far,
        } = self;
        {
            let mut writer = CrcHashWriter {
                hasher: &mut hasher,
            };
            bincode::serialize_into(&mut writer, &rows_so_far)?;
        }
        Ok(hasher.finalize())
    }
}

fn serialize_deletion_time<W: std::io::Write>(
    writer: &mut W,
    marked_for_delete_at: i64,
    local_deletion_time: u32,
) -> Result<(), bincode::Error> {
    bincode::serialize_into(&mut *writer, &marked_for_delete_at)?;
    bincode::serialize_into(&mut *writer, &local_deletion_time)?;
    Ok(())
}

/// Newest timestamp anywhere in the partition — rows, static row, row and
/// partition deletions — or `i64::MIN` if it holds nothing. The read
/// coordinator compares this against its own full read with the same
/// definition, so a replica holding a newer partition deletion is "newer".
fn newest_timestamp(partition: &Partition) -> i64 {
    ferrosa_storage::partition_apply::partition_write_timestamp(partition)
}

// ---------------------------------------------------------------------------
// LazyRaft — waits for the Raft instance to be initialized
// ---------------------------------------------------------------------------

/// A lazy reference to the Raft instance that becomes available after async
/// initialization completes. Handlers are registered immediately (before
/// `FerrosRaft::new()` returns) and use this to wait for the instance.
#[derive(Clone)]
pub struct LazyRaft {
    rx: tokio::sync::watch::Receiver<Option<Arc<super::FerrosRaft>>>,
}

impl LazyRaft {
    /// Create a new lazy Raft reference and the sender to publish the instance.
    pub fn channel() -> (
        tokio::sync::watch::Sender<Option<Arc<super::FerrosRaft>>>,
        Self,
    ) {
        let (tx, rx) = tokio::sync::watch::channel(None);
        (tx, Self { rx })
    }

    /// The Raft instance if it is already running, without waiting.
    pub(crate) fn current(&self) -> Option<Arc<super::FerrosRaft>> {
        self.rx.borrow().clone()
    }

    /// Wait for the Raft instance to be initialized, retrying with backoff.
    ///
    /// Makes up to 3 attempts with 5-second backoff between retries (total
    /// ~20 seconds worst case). Returns `None` only after all retries are
    /// exhausted.
    pub(crate) async fn get(&self) -> Option<Arc<super::FerrosRaft>> {
        // If already available, return immediately.
        // Scope the borrow so the RwLockReadGuard is dropped before any await.
        let cached = { self.rx.borrow().clone() };
        if cached.is_some() {
            return cached;
        }

        for attempt in 1..=3u32 {
            // Try a single wait attempt. The helper maps away the non-Send
            // watch::Ref so the extracted result is Send-safe.
            let extracted = Self::try_wait(&self.rx, std::time::Duration::from_secs(5)).await;
            match extracted {
                Ok(value) => return value,
                Err(true) => {
                    // Channel closed.
                    tracing::warn!(
                        attempt,
                        "LazyRaft: channel closed before Raft initialization"
                    );
                    return None;
                }
                Err(false) => {
                    // Timeout.
                    if attempt < 3 {
                        tracing::warn!(
                            attempt,
                            "LazyRaft: timed out waiting for Raft initialization, retrying"
                        );
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                }
            }
        }

        tracing::warn!("LazyRaft: all 3 attempts exhausted waiting for Raft initialization");
        None
    }

    /// Single wait attempt that maps the non-Send `watch::Ref` into an owned
    /// value before returning. Returns:
    /// - `Ok(value)` if the watch fires with a value
    /// - `Err(true)` if the channel is closed
    /// - `Err(false)` if the timeout expired
    async fn try_wait(
        rx: &tokio::sync::watch::Receiver<Option<Arc<super::FerrosRaft>>>,
        timeout: std::time::Duration,
    ) -> Result<Option<Arc<super::FerrosRaft>>, bool> {
        let mut rx = rx.clone();
        let result = tokio::time::timeout(timeout, rx.wait_for(|v| v.is_some())).await;
        match result {
            Ok(Ok(guard)) => Ok(guard.clone()),
            Ok(Err(_)) => Err(true),
            Err(_) => Err(false),
        }
    }
}

// ---------------------------------------------------------------------------
// RaftAppendHandler
// ---------------------------------------------------------------------------

/// Handles inbound `RaftAppendEntries` RPCs.
///
/// Deserializes the request with bincode, forwards it to the local Raft
/// instance, and returns the serialized response as `RaftAppendResponse`.
/// Every request this node accepts is recorded in `contact`, which readiness
/// reads as evidence that the leader is live.
pub struct RaftAppendHandler {
    raft: LazyRaft,
    contact: Arc<super::leader_contact::LeaderContact>,
}

impl RaftAppendHandler {
    pub fn new(raft: LazyRaft, contact: Arc<super::leader_contact::LeaderContact>) -> Self {
        Self { raft, contact }
    }
}

#[async_trait]
impl RpcHandler for RaftAppendHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        let bytes = match msg {
            Message::RaftAppendEntries(b) => b,
            other => return unexpected_message("RaftAppendHandler", &other),
        };
        let contact = self.contact.clone();
        raft_rpc(
            "RaftAppendHandler",
            &self.raft,
            &bytes,
            |raft, req: AppendEntriesRequest<FerrosRaftConfig>| async move {
                let vote = req.vote;
                let resp = raft
                    .append_entries(req)
                    .await
                    .map_err(|e| format!("append_entries failed: {e}"))?;
                if let Some((leader, term)) = super::leader_contact::accepted_append(&vote, &resp) {
                    contact.record(leader, term, std::time::Instant::now());
                }
                Ok::<_, String>(resp)
            },
            Message::RaftAppendResponse,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// RaftVoteHandler
// ---------------------------------------------------------------------------

/// Handles inbound `RaftVote` RPCs.
///
/// Deserializes the vote request, forwards it to the local Raft instance, and
/// returns the serialized vote response.
pub struct RaftVoteHandler {
    raft: LazyRaft,
}

impl RaftVoteHandler {
    pub fn new(raft: LazyRaft) -> Self {
        Self { raft }
    }
}

#[async_trait]
impl RpcHandler for RaftVoteHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        let bytes = match msg {
            Message::RaftVote(b) => b,
            other => return unexpected_message("RaftVoteHandler", &other),
        };
        raft_rpc(
            "RaftVoteHandler",
            &self.raft,
            &bytes,
            |raft, req: VoteRequest<u64>| async move {
                raft.vote(req)
                    .await
                    .map(|resp: VoteResponse<u64>| resp)
                    .map_err(|e| format!("vote failed: {e}"))
            },
            Message::RaftVoteResponse,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// RaftPreVoteHandler
// ---------------------------------------------------------------------------

/// Handles inbound `RaftPreVote` RPCs (Ongaro §9.6, ADR-012).
///
/// A PreVote is a **non-mutating** probe: it asks "would you grant me a vote at
/// the next term?" without the sender having advanced its own term. The
/// receiver answers from current state and, critically, advances nothing of its
/// own either. That is what stops a partitioned node from inflating the
/// cluster's term when it rejoins — the failure mode that left this cluster at
/// term 1868.
///
/// Deliberately mirrors [`RaftVoteHandler`] rather than sharing code with it:
/// the two must not become interchangeable, because a real vote advances
/// persistent term state and a pre-vote must never do so.
pub struct RaftPreVoteHandler {
    raft: LazyRaft,
}

impl RaftPreVoteHandler {
    pub fn new(raft: LazyRaft) -> Self {
        Self { raft }
    }
}

#[async_trait]
impl RpcHandler for RaftPreVoteHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        let bytes = match msg {
            Message::RaftPreVote(b) => b,
            other => return unexpected_message("RaftPreVoteHandler", &other),
        };
        raft_rpc(
            "RaftPreVoteHandler",
            &self.raft,
            &bytes,
            |raft, req: PreVoteRequest<u64>| async move {
                raft.pre_vote(req)
                    .await
                    .map(|resp: PreVoteResponse<u64>| resp)
                    .map_err(|e| format!("pre_vote failed: {e}"))
            },
            Message::RaftPreVoteResponse,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// RaftSnapshotHandler
// ---------------------------------------------------------------------------

/// Handles inbound `RaftInstallSnapshot` RPCs.
///
/// Deserializes the snapshot request, forwards it to the local Raft instance,
/// and returns the serialized response as `RaftAppendResponse` (matching the
/// convention used in [`super::network`]).
pub struct RaftSnapshotHandler {
    raft: LazyRaft,
}

impl RaftSnapshotHandler {
    pub fn new(raft: LazyRaft) -> Self {
        Self { raft }
    }
}

#[async_trait]
impl RpcHandler for RaftSnapshotHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        let bytes = match msg {
            Message::RaftInstallSnapshot(b) => b,
            other => return unexpected_message("RaftSnapshotHandler", &other),
        };
        // The ack reuses `RaftAppendResponse` as its wire type, matching the
        // decode side in `FerrosRaftNetwork::install_snapshot`.
        raft_rpc(
            "RaftSnapshotHandler",
            &self.raft,
            &bytes,
            |raft, req: InstallSnapshotRequest<FerrosRaftConfig>| async move {
                raft.install_snapshot(req)
                    .await
                    .map(|resp: InstallSnapshotResponse<u64>| resp)
                    .map_err(|e| format!("install_snapshot failed: {e}"))
            },
            Message::RaftAppendResponse,
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// ReadRequestHandler
// ---------------------------------------------------------------------------

/// Handles inbound `ReadRequest` RPCs from remote coordinators.
///
/// Deserializes a [`ReadRequestPayload`], reads the partition from the local
/// [`StorageEngine`], and returns a [`ReadResponsePayload`] encoded as
/// `ReadResponse`.
///
/// If `digest_only` is set the partition data is omitted from the response;
/// only the CRC32 digest and newest timestamp are returned.  This supports
/// the digest-first read repair protocol.
pub struct ReadRequestHandler {
    storage: Arc<StorageEngine>,
}

impl ReadRequestHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }

    /// Serve a [`PurgedReadRequestPayload`]: read the whole partition, take
    /// the digest a digest-only read would report, then leave out what this
    /// replica's own compaction would drop and report the newest timestamp left
    /// out. Whether the coordinator may merge the stripped answer depends on
    /// the other replicas, so that decision is the coordinator's (Lean:
    /// `Tombstone.a_stripped_version_below_every_other_guard_leaves_the_read_unchanged`).
    fn purged_full_read(
        &self,
        purged: PurgedReadRequestPayload,
        requester: Option<&ColumnLayout>,
    ) -> HandlerOutcome {
        const HANDLER: &str = "ReadRequestHandler";
        let req = purged.request;
        if purged.version != 1
            || req.digest_only
            || req.page_size != 0
            || !req.page_state.is_empty()
            || !req.clustering.is_empty()
        {
            return HandlerOutcome::fail(
                RemoteFailureKind::RequestDecodeFailed,
                format!(
                    "{HANDLER}: a purged read must be a whole-partition full read (version {})",
                    purged.version
                ),
            );
        }
        let table_id = TableId::new(&req.keyspace, &req.table);
        let key = DecoratedKey::new(PartitionKey::new(req.key));
        let read = self
            .storage
            .read_with_layout(&table_id, || self.storage.read(&table_id, &key));
        let payload = match read {
            Ok((Some(mut partition), own)) => {
                if let Err(failed) = answer_in_layout(HANDLER, &own, requester, &mut partition) {
                    return *failed;
                }
                let timestamp = newest_timestamp(&partition);
                let digest = match read_digest(&self.storage, &table_id, &partition) {
                    Ok(d) => Some(d),
                    Err(e) => {
                        tracing::warn!("{HANDLER}: digest computation failed: {e}");
                        None
                    }
                };
                let newest_left_out = match self.storage.read_purge_horizon(&table_id) {
                    Some(gc_before) => {
                        use ferrosa_storage::compaction::purge::{
                            purge_partition, repair_guard, PurgePolicy,
                        };
                        let policy = PurgePolicy {
                            gc_before,
                            max_purgeable_timestamp: repair_guard(&partition, gc_before),
                            table_delete: ferrosa_sstable::types::DeletionTime::LIVE,
                        };
                        purge_partition(&mut partition, &policy).newest_dropped
                    }
                    None => None,
                };
                PurgedReadResponsePayload {
                    response: ReadResponsePayload {
                        found: true,
                        partition: Some(partition_to_wire(partition)),
                        timestamp,
                        digest,
                        has_more: false,
                        next_page_state: vec![],
                    },
                    newest_left_out,
                }
            }
            Ok((None, _)) => PurgedReadResponsePayload {
                response: ReadResponsePayload {
                    found: false,
                    partition: None,
                    timestamp: i64::MIN,
                    digest: None,
                    has_more: false,
                    next_page_state: vec![],
                },
                newest_left_out: None,
            },
            Err(e) => return storage_failure(HANDLER, "storage read", e),
        };
        reply_outcome(HANDLER, &payload, Message::ReadResponse)
    }
}

#[async_trait]
impl RpcHandler for ReadRequestHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        const HANDLER: &str = "ReadRequestHandler";
        let (req, start_clustering, requester) = match msg {
            Message::PurgedReadRequest(bytes) => {
                return match decode_row_request::<PurgedReadRequestPayload>(HANDLER, &bytes) {
                    Ok((purged, requester)) => self.purged_full_read(purged, requester.as_ref()),
                    Err(failed) => *failed,
                };
            }
            Message::ReadRequest(bytes) => {
                match decode_row_request::<ReadRequestPayload>(HANDLER, &bytes) {
                    Ok((req, requester)) => (req, None, requester),
                    Err(failed) => return *failed,
                }
            }
            Message::PartitionSuffixReadRequest(bytes) => {
                let (suffix, requester) = match decode_row_request::<
                    PartitionSuffixReadRequestPayload,
                >(HANDLER, &bytes)
                {
                    Ok(decoded) => decoded,
                    Err(failed) => return *failed,
                };
                if suffix.version != 1
                    || suffix.start_clustering.is_empty()
                    || !suffix.request.clustering.is_empty()
                    || !suffix.request.page_state.is_empty()
                {
                    return HandlerOutcome::fail(
                        RemoteFailureKind::RequestDecodeFailed,
                        format!(
                            "{HANDLER}: malformed suffix read request (version {})",
                            suffix.version
                        ),
                    );
                }
                (suffix.request, Some(suffix.start_clustering), requester)
            }
            other => return unexpected_message(HANDLER, &other),
        };

        let table_id = TableId::new(&req.keyspace, &req.table);
        let key = DecoratedKey::new(PartitionKey::new(req.key));

        // MUST use read_local — this handler is the RECEIVING end of a
        // remote ReadRequest. Using read() would route through the coordinator
        // which sends another ReadRequest → infinite recursion → stack overflow.
        let page_size = req.page_size as usize;
        let page_offset: usize = if req.page_state.len() >= 8 {
            u64::from_le_bytes(req.page_state[..8].try_into().unwrap_or([0; 8])) as usize
        } else {
            0
        };
        let read = || {
            if !req.clustering.is_empty() {
                self.storage
                    .read_clustering_row(&table_id, &key, &req.clustering)
            } else if let Some(start_clustering) = start_clustering.as_deref() {
                self.storage
                    .read_limited_rows_from(&table_id, &key, start_clustering, page_size)
            } else if page_size > 0 && page_offset == 0 {
                // First page: over-read by one row so the paging logic below can
                // tell whether a tail exists past this page.
                //
                // `read_limited_rows(key, page_size)` truncates to EXACTLY
                // `page_size` rows, which destroys the `rows.len() > page_size`
                // signal used to set `has_more`. A partition with more than
                // `page_size` rows then looks "complete" after the first page and
                // the coordinator stops paging — silently dropping every row past
                // the first page (count(*) under-count / data loss, FRSA-BUG:
                // first-page cap hides partition tail). Reading `page_size + 1`
                // lets the slice logic detect the tail and emit `next_page_state`.
                // `page_size` is a `u32` widened to `usize`, so `+ 1` cannot
                // overflow on any supported target.
                self.storage
                    .read_limited_rows(&table_id, &key, page_size + 1)
            } else {
                self.storage.read(&table_id, &key)
            }
        };

        let payload = match self.storage.read_with_layout(&table_id, read) {
            Ok((Some(mut partition), own)) => {
                if let Err(failed) =
                    answer_in_layout(HANDLER, &own, requester.as_ref(), &mut partition)
                {
                    return *failed;
                }
                // Paging: if page_size > 0, return only a page of rows.
                let (has_more, next_page_state) = if page_size > 0
                    && !req.digest_only
                    && partition.rows.len() > page_offset + page_size
                {
                    // Truncate to this page
                    let end = (page_offset + page_size).min(partition.rows.len());
                    partition.rows = partition.rows[page_offset..end].to_vec();
                    let next_offset = end as u64;
                    (true, next_offset.to_le_bytes().to_vec())
                } else if page_size > 0 && !req.digest_only && page_offset > 0 {
                    // Last page: slice from offset to end
                    partition.rows = partition.rows[page_offset..].to_vec();
                    (false, vec![])
                } else {
                    (false, vec![])
                };

                let ts = newest_timestamp(&partition);
                let digest = match read_digest(&self.storage, &table_id, &partition) {
                    Ok(d) => Some(d),
                    Err(e) => {
                        tracing::warn!("ReadRequestHandler: digest computation failed: {e}");
                        None
                    }
                };

                let wire_partition = if req.digest_only {
                    None
                } else {
                    Some(partition_to_wire(partition))
                };
                ReadResponsePayload {
                    found: true,
                    partition: wire_partition,
                    timestamp: ts,
                    digest,
                    has_more,
                    next_page_state,
                }
            }
            Ok((None, _)) => ReadResponsePayload {
                found: false,
                partition: None,
                timestamp: i64::MIN,
                digest: None,
                has_more: false,
                next_page_state: vec![],
            },
            // The server logs and counts this and answers the requester at
            // once (t_9113289f).
            Err(e) => return storage_failure(HANDLER, "storage read", e),
        };

        reply_outcome(HANDLER, &payload, Message::ReadResponse)
    }
}

// ---------------------------------------------------------------------------
// RangeReadHandler
// ---------------------------------------------------------------------------

/// Payload for a remote range-read request (full-table scan on one node).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangeReadRequestPayload {
    /// Keyspace name.
    pub keyspace: String,
    /// Table name.
    pub table: String,
    /// Maximum partitions to return from this node.
    #[serde(default = "default_range_read_limit")]
    pub limit: usize,
    /// Maximum rows to include from each returned partition.
    /// 0 means unlimited (backwards-compatible default).
    #[serde(default)]
    pub row_limit: usize,
}

fn default_range_read_limit() -> usize {
    crate::write_path::LEGACY_RANGE_READ_REPLICA_WINDOW
}

/// Payload for a remote range-read response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangeReadResponsePayload {
    /// All partitions held locally for this table, in token order.
    pub partitions: Vec<PartitionWire>,
    /// `true` when the result set hit the 1M partition cap and may be incomplete.
    #[serde(default)]
    pub truncated: bool,
}

/// Handles inbound `RangeReadRequest` RPCs from remote coordinators.
///
/// Returns all partitions stored locally for the requested table.  The
/// coordinator that sent the request collects responses from all nodes,
/// deduplicates, and aggregates — enabling correct `SELECT COUNT(*)` and
/// other full-table operations on distributed data.
pub struct RangeReadHandler {
    storage: Arc<StorageEngine>,
}

impl RangeReadHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait]
impl RpcHandler for RangeReadHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        const HANDLER: &str = "RangeReadHandler";
        let bytes = match msg {
            Message::RangeReadRequest(b) => b,
            other => return unexpected_message(HANDLER, &other),
        };
        let (req, requester) = match decode_row_request::<RangeReadRequestPayload>(HANDLER, &bytes)
        {
            Ok(decoded) => decoded,
            Err(failed) => return *failed,
        };

        let table_id = ferrosa_storage::TableId::new(&req.keyspace, &req.table);

        let range_read_limit = req
            .limit
            .clamp(1, crate::write_path::LEGACY_RANGE_READ_REPLICA_WINDOW);
        let row_limit = req.row_limit;
        let read = || {
            self.storage
                .read_range_limited_rows(&table_id, None, None, range_read_limit, row_limit)
        };
        let (mut partitions, own) = match self.storage.read_with_layout(&table_id, read) {
            Ok(read) => read,
            // Not an empty reply: that reads as "this replica holds nothing"
            // and the coordinator serves a short scan as complete. Not silence
            // either: that costs the coordinator its lane deadline. A typed
            // error reply fails the read at once (t_9113289f).
            Err(e) => return storage_failure(HANDLER, "range read", e),
        };

        for partition in &mut partitions {
            if let Err(failed) = answer_in_layout(HANDLER, &own, requester.as_ref(), partition) {
                return *failed;
            }
        }

        let truncated = partitions.len() >= range_read_limit;
        let wire_partitions = partitions.into_iter().map(partition_to_wire).collect();
        let payload = RangeReadResponsePayload {
            partitions: wire_partitions,
            truncated,
        };
        reply_outcome(HANDLER, &payload, Message::RangeReadResponse)
    }
}

// ---------------------------------------------------------------------------
// ADR-020 streaming range-read payloads
// ---------------------------------------------------------------------------
//
// Each of the five new `Message::RangeReadStream*` variants in
// ferrosa-net carries an opaque `Bytes` body. These structs are the
// bincoded shapes that the handler emits and the coordinator decodes.
// The `request_id` field is the first u32 in every payload — the
// dispatch leaf (`ferrosa_net::stream_router::StreamRouter`) uses it
// to route each inbound frame to the right per-request consumer.

/// Coordinator → handler: open a streaming range read on a table.
///
/// Unlike the legacy [`RangeReadRequestPayload`], there is no
/// `limit` field — the consumer controls how many partitions it
/// wants via back-pressure (the bounded mpsc backing the
/// coordinator's receiver) and via an explicit
/// [`RangeReadStreamCancelPayload`] when it has enough.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeReadStreamRequestPayload {
    /// Per-coordinator-call correlation id. Returned in every chunk,
    /// heartbeat, done, and cancel frame for this stream so the
    /// StreamRouter can dispatch frames to the right consumer.
    pub request_id: u32,
    pub keyspace: String,
    pub table: String,
    /// Optional secondary-index source. When both fields are present the
    /// stream walks matching index postings instead of the full table range.
    /// The same bounded framing/back-pressure contract is used for both
    /// sources, so a high-cardinality edge lookup never falls back to a
    /// materialized `Vec` response.
    #[serde(default)]
    pub index_name: Option<String>,
    #[serde(default)]
    pub index_key: Option<Vec<u8>>,
    /// Optional current-schema regular-column ordinals to decode. `None`
    /// streams full partitions; `Some` uses the projected SSTable reader so
    /// wide cells not needed by the query are byte-skipped on remote replicas.
    #[serde(default)]
    pub projected_regular_ordinals: Option<Vec<u16>>,
    /// Optional inclusive lower-bound partition-key bytes for a paged
    /// (resume-capable) scan. `None` streams the whole range from the start;
    /// `Some(bytes)` makes the remote replica start its fragmented iterator at
    /// `DecoratedKey::new(PartitionKey::from(bytes))`, so a resumed page does
    /// not re-stream the already-emitted prefix. The coordinator's k-way merge
    /// and the CQL paging collector still apply the exact skip-≤-last semantics
    /// on top, so an off-by-one at the bound can never drop or duplicate rows.
    ///
    /// `#[serde(default)]` keeps the frame wire-compatible with peers that
    /// predate this field (they decode it as `None`).
    #[serde(default)]
    pub start_key: Option<Vec<u8>>,
    /// Within-partition resume position, paired with `start_key`: when
    /// `Some(ck)`, the handler starts the scan AT `start_key` (inclusive) but
    /// drops every row in that partition whose clustering bytes are `<= ck`,
    /// so a resumed page of a WIDE partition does not re-stream the
    /// already-delivered prefix over the wire (t_a0f922a3 mode 1). Ignored
    /// when `start_key` is `None`.
    ///
    /// **bincode wire change** — upgrade all nodes together (same contract as
    /// `FulltextSearchRequestPayload.limit`); a mixed-version peer fails the
    /// decode loudly (truncated Done), never silently misreads.
    #[serde(default)]
    pub start_clustering: Option<Vec<u8>>,
    /// Producer flow-control window (t_a0f922a3 mode 2). `0` = unbounded
    /// (legacy behavior). When `> 0`, the handler stops after emitting this
    /// many chunk frames and terminates with a `Done` whose
    /// [`RangeReadStreamDonePayload::resume`] carries the position after the
    /// last emitted row; the coordinator re-requests from there once its
    /// consumer has drained the window. This bounds the number of un-drained
    /// frames per stream at the coordinator to `max_chunks` (+1 Done), which
    /// MUST be ≤ the coordinator's route buffer — without it the producer
    /// fire-hoses the whole scan, overflows the bounded route, and the
    /// fail-loud route close surfaces as a retryable ReadTimeout that live
    /// drivers retry forever (the observed >14 min paged-scan stall).
    #[serde(default)]
    pub max_chunks: u32,
}

/// Position after the last row a windowed stream emitted: the partition key
/// plus the raw clustering bytes of the last emitted row in it. A
/// continuation request sets `start_key = partition_key` and
/// `start_clustering = clustering` so the producer resumes exactly one row
/// past the window boundary — no re-emit, no skip, even mid-wide-partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamResumePositionWire {
    pub partition_key: Vec<u8>,
    pub clustering: Vec<u8>,
}

/// Handler → coordinator: one batch of partitions belonging to a
/// streaming range read.
///
/// The chunk size is bounded at the handler by a runtime-configurable
/// target (NetConfig.bulk_stream_chunk_partitions, future work), not
/// by a hardcoded constant — so PB-scale tables stream naturally at
/// O(chunk_size) memory regardless of total table size.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RangeReadStreamChunkPayload {
    pub request_id: u32,
    /// Monotonic 0-based chunk sequence within this stream. Lets the
    /// coordinator detect dropped or reordered frames (TCP excludes
    /// reorders today, but seq is cheap insurance against future
    /// lane changes).
    pub seq: u32,
    pub partitions: Vec<PartitionWire>,
}

/// Handler → coordinator: keep-alive emitted when the next chunk is
/// slow to produce (e.g. S3 fetch, compaction back-pressure).
///
/// The coordinator's `IdleTimeoutWatchdog` treats heartbeats as
/// activity and resets its per-message deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeReadStreamHeartbeatPayload {
    pub request_id: u32,
    /// Sequence number of the next chunk the handler is working on
    /// (i.e. one past the seq of the last delivered chunk). Useful
    /// for debugging stuck streams.
    pub seq: u32,
}

/// Handler → coordinator: terminator for a streaming range read.
///
/// After receiving Done, the coordinator unregisters from the
/// StreamRouter and resolves the user query. `total_chunks` is the
/// count of `RangeReadStreamChunkPayload` messages emitted (for
/// validation); `truncated` is reserved for future use when the
/// handler bounds its iteration externally.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeReadStreamDonePayload {
    pub request_id: u32,
    pub total_chunks: u32,
    pub truncated: bool,
    /// `Some` when the producer stopped at its
    /// [`RangeReadStreamRequestPayload::max_chunks`] window with data still
    /// remaining: the coordinator continues the logical stream by firing a
    /// fresh request resuming after this position. `None` means the scan is
    /// complete (or `truncated` reports a failure). **bincode wire change** —
    /// upgrade all nodes together.
    #[serde(default)]
    pub resume: Option<StreamResumePositionWire>,
}

/// Coordinator → handler: abort a stream in-flight.
///
/// Used when the CQL client disconnects, when read-quorum is already
/// satisfied by other replicas, or when the user issues `KILL`. The
/// handler observes the cancel between batches and stops iterating;
/// any partial chunks already in flight on the wire are discarded by
/// the coordinator (the route has been unregistered before sending
/// the cancel).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeReadStreamCancelPayload {
    pub request_id: u32,
}

// ---------------------------------------------------------------------------
// Streaming fulltext search (t_4ae47a9f) — the fts_match twin of the ADR-020
// streaming range read. Matching doc KEYS flow back in bounded chunks instead
// of one O(matches) FulltextSearchResponse frame; the producer's walk is
// consumer-paced (bounded internal channel + Cancel), so no node materializes
// the match set (the t_8fc24ce2 OOM shape).
// ---------------------------------------------------------------------------

/// Coordinator → handler: open a streaming fulltext search against one
/// node's local FTI. There is deliberately no `limit` field: the streaming
/// path exists for the no-`LIMIT` / escalated shape, and the consumer stops
/// the stream via back-pressure + [`FulltextSearchStreamCancelPayload`] when
/// it has enough. LIMIT-k queries keep using the bounded legacy
/// [`FulltextSearchRequestPayload`] path (O(k) per replica already).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FulltextSearchStreamRequestPayload {
    /// Per-coordinator-call correlation id, echoed in every frame of this
    /// stream so the StreamRouter can dispatch to the right consumer.
    pub request_id: u32,
    pub keyspace: String,
    pub table: String,
    pub index_name: String,
    pub query: String,
}

/// Handler → coordinator: one bounded batch of matching doc keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FulltextSearchStreamChunkPayload {
    pub request_id: u32,
    /// Monotonic 0-based chunk sequence within this stream.
    pub seq: u32,
    /// Raw doc keys (fulltext doc-key encoding, same bytes the legacy
    /// `FulltextSearchResponsePayload.matching_keys` carries). Unordered;
    /// may repeat across a node's sources — the coordinator dedups.
    pub keys: Vec<Vec<u8>>,
}

/// Handler → coordinator: keep-alive while the FTI walk is slow to yield
/// the next chunk. Resets the coordinator's idle-timeout watchdog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FulltextSearchStreamHeartbeatPayload {
    pub request_id: u32,
    /// Sequence number of the next chunk the handler is working on.
    pub seq: u32,
}

/// Handler → coordinator: terminator for a streaming fulltext search.
/// `truncated = true` reports a walk failure (bad query, storage error) —
/// the coordinator fails the whole search rather than serving a silent
/// partial match set (fail loud, never fake).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FulltextSearchStreamDonePayload {
    pub request_id: u32,
    pub total_chunks: u32,
    pub truncated: bool,
}

/// Coordinator → handler: abort a fulltext stream in-flight. The producer's
/// walk observes the cancellation as a `ControlFlow::Break` between keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FulltextSearchStreamCancelPayload {
    pub request_id: u32,
}

/// Payload for a remote KEYED index-read request (t_430c4188): a secondary
/// index lookup restricted to one partition, sent only to that partition's
/// replicas — never a global scatter-gather.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexReadInPartitionRequestPayload {
    pub keyspace: String,
    pub table: String,
    pub index_name: String,
    pub index_key: Vec<u8>,
    /// Raw partition key bytes the postings are restricted to.
    pub partition_key: Vec<u8>,
}

/// Payload for a STREAMING keyed index read
/// (`Message::IndexReadInPartitionStreamRequest`): the same consult as
/// [`IndexReadInPartitionRequestPayload`], answered with ADR-020
/// `RangeReadStream*` frames under `request_id` — bounded windows of
/// `max_chunks`, each ended by a `Done` whose resume position the coordinator
/// re-requests from — instead of one reply holding every match. A new type
/// rather than new fields, so the legacy request keeps its bincode layout and
/// a mixed-version cluster keeps working.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexReadInPartitionStreamRequestPayload {
    /// Correlation id carried by every response frame of this window.
    pub request_id: u32,
    pub keyspace: String,
    pub table: String,
    pub index_name: String,
    pub index_key: Vec<u8>,
    /// Raw partition key bytes the postings are restricted to.
    pub partition_key: Vec<u8>,
    /// Resume strictly after this clustering (a window continuation);
    /// `None` reads the partition's matches from the start.
    pub after_clustering: Option<Vec<u8>>,
    /// Producer flow-control window in chunk frames; must be > 0.
    pub max_chunks: u32,
}

/// Response shared by keyed index-read replicas.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexReadResponsePayload {
    pub partitions: Vec<PartitionWire>,
}

/// Handles inbound `IndexReadInPartitionRequest` RPCs from remote coordinators.
///
/// Runs `read_by_index_in_partition` on local storage and returns the matching
/// rows (as single-row partitions) for the requested partition only.
pub struct IndexReadInPartitionHandler {
    storage: Arc<StorageEngine>,
}

impl IndexReadInPartitionHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait]
impl RpcHandler for IndexReadInPartitionHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        const HANDLER: &str = "IndexReadInPartitionHandler";
        let bytes = match msg {
            Message::IndexReadInPartitionRequest(b) => b,
            other => return unexpected_message(HANDLER, &other),
        };
        let (req, requester) =
            match decode_row_request::<IndexReadInPartitionRequestPayload>(HANDLER, &bytes) {
                Ok(decoded) => decoded,
                Err(failed) => return *failed,
            };

        let table_id = ferrosa_storage::TableId::new(&req.keyspace, &req.table);
        let index_key = IndexKey(req.index_key);

        // The legacy reply is one message, so it holds every match; the walk
        // that fills it streams with no cap, and each row moves straight into
        // its wire form. A coordinator that wants back-pressure sends
        // `IndexReadInPartitionStreamRequest` instead.
        let read = || {
            let mut partitions = Vec::new();
            self.storage.read_by_index_in_partition_each_after(
                &table_id,
                &req.index_name,
                &index_key,
                &req.partition_key,
                None,
                &mut |partition| {
                    partitions.push(partition);
                    std::ops::ControlFlow::Continue(())
                },
            )?;
            Ok(partitions)
        };
        let (mut partitions, own) = match self.storage.read_with_layout(&table_id, read) {
            Ok(read) => read,
            // An empty reply would read as "no row matches" (t_9113289f).
            Err(e) => return storage_failure(HANDLER, "index read", e),
        };
        for partition in &mut partitions {
            if let Err(failed) = answer_in_layout(HANDLER, &own, requester.as_ref(), partition) {
                return *failed;
            }
        }
        let payload = IndexReadResponsePayload {
            partitions: partitions.into_iter().map(partition_to_wire).collect(),
        };
        reply_outcome(HANDLER, &payload, Message::IndexReadInPartitionResponse)
    }
}

/// Payload for a remote full-text search request (fts_match lookup on one node).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FulltextSearchRequestPayload {
    pub keyspace: String,
    pub table: String,
    pub index_name: String,
    pub query: String,
    /// Query-derived `LIMIT k` pushed down to the replica so its search holds
    /// a bounded top-k working set instead of every matching doc key
    /// (t_ee98faa0 layer 2). `None` = the statement had no LIMIT and the
    /// complete match set is required — never a server-side cap.
    pub limit: Option<u64>,
}

/// Payload for a remote full-text search response: the matching partition keys
/// (raw `PartitionKey` bytes) found in this node's local FTI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FulltextSearchResponsePayload {
    pub matching_keys: Vec<Vec<u8>>,
}

/// Scored variant of [`FulltextSearchResponsePayload`]. Each entry is a
/// `(doc_key, BM25 score)` pair; the producer orders by score descending and
/// doc key ascending, and the coordinator merges/sorts globally.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FulltextSearchScoredResponsePayload {
    pub matches: Vec<(Vec<u8>, f64)>,
}

/// Handles inbound `FulltextSearchRequest` RPCs from remote coordinators.
///
/// Runs `fulltext_search` on local storage and returns the matching partition
/// keys. `fts_match` has no partition key, so the coordinator fans this out to
/// every node and unions the results — fixing the coordinator-local lookup that
/// made `fts_match` non-deterministic on a cluster (BUG-F-007).
/// A full-text search slower than this is worth a warning. Chosen well under
/// the caller's deadline so a search trending slow is visible before it starts
/// failing.
const FULLTEXT_SLOW_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

/// The caller's timeout for a remote full-text request (`Lane::Bulk`). A search
/// that runs past this produced an answer nobody was waiting for.
const FULLTEXT_CALLER_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

pub struct FulltextSearchHandler {
    storage: Arc<StorageEngine>,
}

impl FulltextSearchHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait]
impl RpcHandler for FulltextSearchHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        const HANDLER: &str = "FulltextSearchHandler";
        let bytes = match msg {
            Message::FulltextSearchRequest(b) => b,
            other => return unexpected_message(HANDLER, &other),
        };
        let req: FulltextSearchRequestPayload = match decode_request(HANDLER, &bytes) {
            Ok(req) => req,
            Err(failed) => return *failed,
        };

        let table_id = ferrosa_storage::TableId::new(&req.keyspace, &req.table);

        // Offload the blocking FTI scan (read_dir + sequential sidecar walks +
        // whole-file reads) onto a blocking thread so it cannot starve raft
        // heartbeats / CQL keepalives on this node's async runtime. Running it
        // inline on the RPC worker was a co-cause of the Bulk-timeout → retry
        // storm that multiplied buffers during the OOM cascade (t_8fc24ce2;
        // same class as the PR #131 range-read offload).
        let storage = self.storage.clone();
        let index_name = req.index_name;
        let query = req.query;
        let limit = req.limit.map(|k| k as usize);

        // Which plan this query will take, decided BEFORE running it so the
        // report below can say whether the cost scaled with the index or with
        // the answer. Only a bare single-term query streams; everything else
        // reads the whole sidecar. Parsing here is cheap and independent of the
        // search itself; an unparseable query simply has no plan to report and
        // fails inside `fulltext_search` as before.
        let plan = ferrosa_index::fulltext::query::parse_fts_query(&query)
            .ok()
            .map(|parsed| ferrosa_storage::fulltext_observability::plan_for_query(&parsed));

        let started = std::time::Instant::now();
        let outcome = tokio::task::spawn_blocking(move || {
            storage.fulltext_search(&table_id, &index_name, &query, limit)
        })
        .await;
        let elapsed = started.elapsed();

        // A replica that misses the caller's deadline used to leave no trace at
        // all: the coordinator reported `Bulk lane timeout` and this side said
        // nothing, so "slow handler" and "delayed in transport" were
        // indistinguishable. Report the edges — ordinary searches stay at debug
        // so they cannot bury the one that mattered.
        {
            use ferrosa_storage::fulltext_observability::{classify_search_duration, SearchReport};
            let elapsed_ms = elapsed.as_millis();
            let plan = plan.as_ref().map_or("unparseable", |p| p.label());
            match classify_search_duration(elapsed, FULLTEXT_SLOW_AFTER, FULLTEXT_CALLER_DEADLINE) {
                SearchReport::Quiet => {
                    tracing::debug!(elapsed_ms, plan, "FulltextSearchHandler: search complete")
                }
                SearchReport::Slow => tracing::warn!(
                    elapsed_ms,
                    plan,
                    "FulltextSearchHandler: slow full-text search; `plan` says whether the \
                     cost scaled with the index (ReadWholeSidecar) or with the answer"
                ),
                SearchReport::TooLate => tracing::error!(
                    elapsed_ms,
                    plan,
                    deadline_ms = FULLTEXT_CALLER_DEADLINE.as_millis(),
                    "FulltextSearchHandler: full-text search finished AFTER the caller's \
                     deadline — the coordinator has already failed this search and the work \
                     was wasted"
                ),
            }
        }

        let matching_keys = match outcome {
            Ok(Ok(keys)) => keys,
            // Fail loud: serving `vec![]` here reports a storage failure as
            // "no matches", and the coordinator cannot tell the difference;
            // answering nothing costs it the Bulk lane deadline (t_9113289f).
            Ok(Err(e)) => return search_failure(HANDLER, "fulltext search", e),
            Err(join_err) => return storage_failure(HANDLER, "fulltext search task", join_err),
        };

        let payload = FulltextSearchResponsePayload { matching_keys };
        reply_outcome(HANDLER, &payload, Message::FulltextSearchResponse)
    }
}

/// Scored counterpart of [`FulltextSearchHandler`]. Serves
/// `FulltextSearchScoredRequest` with `(doc_key, BM25 score)` pairs so the
/// coordinator can merge relevance order across replicas.
pub struct FulltextSearchScoredHandler {
    storage: Arc<StorageEngine>,
}

impl FulltextSearchScoredHandler {
    pub fn new(storage: Arc<StorageEngine>) -> Self {
        Self { storage }
    }
}

#[async_trait]
impl RpcHandler for FulltextSearchScoredHandler {
    async fn handle(&self, from: PeerId, msg: Message) -> Option<Message> {
        self.handle_outcome(from, msg).await.into_reply()
    }

    async fn handle_outcome(&self, _from: PeerId, msg: Message) -> HandlerOutcome {
        const HANDLER: &str = "FulltextSearchScoredHandler";
        let bytes = match msg {
            Message::FulltextSearchScoredRequest(b) => b,
            other => return unexpected_message(HANDLER, &other),
        };
        let req: FulltextSearchRequestPayload = match decode_request(HANDLER, &bytes) {
            Ok(req) => req,
            Err(failed) => return *failed,
        };
        let table_id = ferrosa_storage::TableId::new(&req.keyspace, &req.table);
        let storage = self.storage.clone();
        let index_name = req.index_name;
        let query = req.query;
        let limit = req.limit.map(|k| k as usize);
        let outcome = tokio::task::spawn_blocking(move || {
            storage.fulltext_search_scored(&table_id, &index_name, &query, limit)
        })
        .await;
        let matches = match outcome {
            Ok(Ok(matches)) => matches,
            Ok(Err(e)) => return search_failure(HANDLER, "scored fulltext search", e),
            Err(join_err) => {
                return storage_failure(HANDLER, "scored fulltext search task", join_err)
            }
        };
        let payload = FulltextSearchScoredResponsePayload { matches };
        reply_outcome(HANDLER, &payload, Message::FulltextSearchScoredResponse)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use ferrosa_common::CellValue;
    use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Partition, Row};
    use ferrosa_storage::{CommitLogConfig, CompactionConfig, StorageEngineConfig};

    use ferrosa_common::schema::{ColumnDefinition, TableSchema};

    /// Sharing rows must not change the internode wire: a partition whose rows
    /// are still shared with the memtable encodes to the same bincode frame as
    /// one whose rows are owned outright, and decodes into fresh `Arc`s.
    #[test]
    fn a_partition_frame_is_byte_identical_whether_its_rows_are_shared_or_owned() {
        let row = || Row {
            clustering: vec![1, 2],
            cells: vec![(0, CellValue::live(b"payload".to_vec(), 9))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(9),
        };
        let partition = |rows| Partition {
            key: DecoratedKey::new(PartitionKey::new(b"pk".to_vec())),
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows,
        };
        let shared = Arc::new(row());
        let held = Arc::clone(&shared);
        let shared_frame = bincode::serialize(&partition_to_wire(partition(vec![shared]))).unwrap();
        let owned_frame =
            bincode::serialize(&partition_to_wire(partition(vec![Arc::new(row())]))).unwrap();
        assert_eq!(
            shared_frame, owned_frame,
            "the wire frame depends on sharing"
        );
        assert_eq!(Arc::strong_count(&held), 1, "encoding released its handle");

        let wire: PartitionWire = bincode::deserialize(&shared_frame).unwrap();
        let decoded = partition_from_wire(wire);
        assert_eq!(*decoded.rows[0], *held);
        assert_eq!(Arc::strong_count(&decoded.rows[0]), 1);
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    // ---- PreVote transport (Ongaro §9.6, ADR-012) -------------------------

    fn prevote_req(term: u64, node: u64) -> PreVoteRequest<u64> {
        PreVoteRequest::new(openraft::Vote::new(term, node), None)
    }

    /// The wire payload a PreVote carries must survive the same bincode round
    /// trip the real vote does. Until 2026-09-21 `FerrosRaftNetwork` had no
    /// `pre_vote` at all, so the trait default returned an "unimplemented"
    /// NetworkError that `run_pre_vote_round` counted as a NO — making a
    /// pre-vote quorum structurally impossible and forcing
    /// `raft_enable_pre_vote` to stay off.
    #[test]
    fn prevote_request_survives_the_wire_roundtrip() {
        let req = prevote_req(1869, 2459565876494606882);
        let bytes = bincode::serialize(&req).unwrap();
        let back: PreVoteRequest<u64> = bincode::deserialize(&bytes).unwrap();
        assert_eq!(back.vote, req.vote);
        assert_eq!(back.last_log_id, req.last_log_id);
    }

    #[test]
    fn prevote_response_survives_the_wire_roundtrip() {
        for granted in [true, false] {
            let resp = PreVoteResponse::<u64> {
                vote: openraft::Vote::new(1869, 1),
                vote_granted: granted,
                last_log_id: None,
            };
            let bytes = bincode::serialize(&resp).unwrap();
            let back: PreVoteResponse<u64> = bincode::deserialize(&bytes).unwrap();
            assert_eq!(back.vote_granted, granted);
            assert_eq!(back.vote, resp.vote);
        }
    }

    /// A PreVote must travel under its own message variant. If it were sent as
    /// `RaftVote`, a peer would answer it through the real vote path — which
    /// advances persistent term state. That is precisely the term inflation
    /// PreVote exists to prevent, so the two must never be interchangeable.
    #[test]
    fn prevote_uses_its_own_message_variant_not_raftvote() {
        let payload = Bytes::from(bincode::serialize(&prevote_req(1869, 1)).unwrap());

        let msg = Message::RaftPreVote(payload.clone());
        assert_eq!(msg.msg_type(), ferrosa_net::codec::MsgType::RaftPreVote);
        assert_ne!(msg.msg_type(), ferrosa_net::codec::MsgType::RaftVote);

        let resp = Message::RaftPreVoteResponse(payload);
        assert_eq!(
            resp.msg_type(),
            ferrosa_net::codec::MsgType::RaftPreVoteResponse
        );
        assert_ne!(
            resp.msg_type(),
            ferrosa_net::codec::MsgType::RaftVoteResponse
        );
    }

    /// The handler must refuse a message that is not a PreVote rather than
    /// coercing it, so a mis-registered handler fails loudly instead of
    /// answering vote traffic on the pre-vote path.
    #[tokio::test]
    async fn prevote_handler_rejects_a_non_prevote_message() {
        let (_tx, lazy) = LazyRaft::channel();
        let handler = RaftPreVoteHandler::new(lazy);

        let wrong = Message::RaftVote(Bytes::from_static(b"not a prevote"));
        let out = handler.handle(make_peer_id(), wrong).await;

        assert!(
            out.is_none(),
            "a non-PreVote message must not be answered on the pre-vote path"
        );
    }

    fn make_peer_id() -> PeerId {
        (uuid::Uuid::new_v4(), "127.0.0.1:7000".parse().unwrap())
    }

    fn test_storage(dir: &std::path::Path) -> Arc<StorageEngine> {
        let config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                log_dir: dir.to_path_buf(),
                checkpoint_dir: dir.to_path_buf(),
                archive: None,
                ..CommitLogConfig::default()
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

    fn register_test_table(storage: &StorageEngine) {
        let schema = TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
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
    }

    /// Build a simple partition with one row containing one live cell.
    fn make_partition(key_bytes: &[u8], ts: i64) -> Partition {
        let key = DecoratedKey::new(PartitionKey::new(key_bytes.to_vec()));
        Partition {
            key,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![Arc::new(Row {
                clustering: vec![],
                cells: vec![(0, CellValue::live(b"value".to_vec(), ts))],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(ts),
            })],
        }
    }

    // -----------------------------------------------------------------------
    // Wire round-trip tests
    // -----------------------------------------------------------------------

    #[test]
    fn partition_wire_roundtrip() {
        let original = make_partition(b"mykey", 1_000_000);
        let wire = partition_to_wire(original.clone());
        let reconstructed = partition_from_wire(wire);
        assert_eq!(reconstructed.key.token, original.key.token);
        assert_eq!(
            reconstructed.key.key.as_bytes(),
            original.key.key.as_bytes()
        );
        assert_eq!(reconstructed.rows.len(), 1);
        assert_eq!(
            reconstructed.rows[0].cells[0].1.value,
            original.rows[0].cells[0].1.value
        );
    }

    /// The borrow-based partition serializer must emit byte-for-byte
    /// the same bincode output as
    /// `bincode::serialize(&partition_to_wire(p.clone()))`.
    ///
    /// Without byte-equivalence, callers that decode on the wire
    /// (RangeReadStreamChunk consumers, repair Apply receivers,
    /// CL read responders) would see corrupted partitions —
    /// the savings from skipping the clone aren't worth a
    /// silent decoding bug.
    ///
    /// The streaming range-read producer
    /// (`stream_range_response` in `coordinator::stream_producer`)
    /// uses this helper to emit each chunk's partitions without
    /// the per-partition `.clone()` + `Vec<PartitionWire>::collect()`
    /// allocations that scale with chunk size.
    #[test]
    fn serialize_partition_to_wire_borrowed_matches_legacy() {
        // Multi-row, multi-cell partition to exercise every layer
        // of the wire encoding (DeletionTime, LivenessInfo,
        // CellValue, Vec<(u16, _)>).
        let mut original = make_partition(b"borrowed-eq", 12_345);
        for i in 1..5 {
            original.rows.push(Arc::new(Row {
                clustering: vec![i as u8, 0, 0, 0],
                cells: vec![(
                    0,
                    CellValue::live(format!("v-{i}").into_bytes(), 12_345 + i as i64),
                )],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(12_345 + i as i64),
            }));
        }

        let legacy_wire = partition_to_wire(original.clone());
        let legacy_bytes = bincode::serialize(&legacy_wire).expect("legacy serialize must succeed");

        let mut borrowed_bytes: Vec<u8> = Vec::new();
        super::serialize_partition_to_wire_borrowed(&mut borrowed_bytes, &original)
            .expect("borrowed serialize must succeed");

        assert_eq!(
            legacy_bytes, borrowed_bytes,
            "borrowed partition serializer must emit byte-identical \
             output to the clone-then-bincode path"
        );
    }

    // -----------------------------------------------------------------------
    // Complex (non-frozen collection) cells on the RowWire (t_83c4f093)
    // -----------------------------------------------------------------------

    /// A partition holding a non-frozen collection in every shape the wire must
    /// carry: a scalar beside it, the collection-deletion sentinel (a `path =
    /// None` tombstone), an element whose path is EMPTY (a `set<text>` holding
    /// `""`), a live element, a removed element, and a static collection.
    /// Cells are in (col_idx, path) order, as storage keeps them.
    fn make_complex_partition(element_path: &[u8]) -> Partition {
        let mut p = make_partition(b"complex", 5_000);
        Arc::make_mut(&mut p.rows[0]).cells = vec![
            (0, CellValue::live(b"scalar".to_vec(), 5_000)),
            (1, CellValue::tombstone(4_999, 1_700_000_000)),
            (1, CellValue::live(Vec::new(), 5_000).with_path(Vec::new())),
            (
                1,
                CellValue::live(b"a".to_vec(), 5_000).with_path(element_path.to_vec()),
            ),
            (
                1,
                CellValue::tombstone(5_001, 1_700_000_001).with_path(b"zz".to_vec()),
            ),
        ];
        p.static_row = Some(Row {
            clustering: vec![],
            cells: vec![(
                0,
                CellValue::live(b"s".to_vec(), 5_000).with_path(b"k".to_vec()),
            )],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(5_000),
        });
        p
    }

    /// The wire shape every build before t_83c4f093 decodes. Kept verbatim so
    /// the compatibility tests below measure against what is actually deployed,
    /// not against whatever `CellValueWire` happens to be today.
    mod legacy {
        use serde::{Deserialize, Serialize};

        #[derive(Debug, Serialize, Deserialize)]
        pub struct CellValueWire {
            pub value: Option<Vec<u8>>,
            pub timestamp: i64,
            pub ttl: i32,
            pub local_deletion_time: i32,
        }
        #[derive(Debug, Serialize, Deserialize)]
        pub struct DeletionTimeWire {
            pub marked_for_delete_at: i64,
            pub local_deletion_time: u32,
        }
        #[derive(Debug, Serialize, Deserialize)]
        pub struct LivenessInfoWire {
            pub timestamp: i64,
            pub ttl: i32,
            pub local_deletion_time: i32,
        }
        #[derive(Debug, Serialize, Deserialize)]
        pub struct RowWire {
            pub clustering: Vec<u8>,
            pub cells: Vec<(u16, CellValueWire)>,
            pub deletion: DeletionTimeWire,
            pub primary_key_liveness: LivenessInfoWire,
        }
        #[derive(Debug, Serialize, Deserialize)]
        pub struct PartitionWire {
            pub token: i64,
            pub key_bytes: Vec<u8>,
            pub deletion: DeletionTimeWire,
            pub static_row: Option<RowWire>,
            pub rows: Vec<RowWire>,
        }
    }

    /// Every cell, path included, must survive `partition_to_wire` → bincode →
    /// `partition_from_wire`. Before the fix the sender asserted (21 panics on
    /// node1's `data-rt`, 2026-10-03) and the receiver set every path to None.
    #[test]
    fn row_wire_round_trips_complex_cell_paths() {
        let original = make_complex_partition(b"pA");
        let bytes = bincode::serialize(&partition_to_wire(original.clone())).unwrap();
        let wire: PartitionWire = bincode::deserialize(&bytes).unwrap();
        assert_eq!(partition_from_wire(wire), original);
    }

    /// The borrowed serializer must emit the same bytes as the owned path for
    /// complex cells too. It used to skip the path without a word, which would
    /// hand a receiver each list element as a LIVE path-less cell. Its only
    /// caller today is `stream_range_response`, which only tests reach
    /// (production range streaming uses `partition_to_wire`), so this was not
    /// the source of the 2026-10-03 writer refusals; the defect is real all
    /// the same.
    #[test]
    fn borrowed_serializer_carries_complex_cell_paths() {
        let original = make_complex_partition(b"pA");
        let mut borrowed = Vec::new();
        serialize_partition_to_wire_borrowed(&mut borrowed, &original).unwrap();
        let wire: PartitionWire = bincode::deserialize(&borrowed).unwrap();
        assert_eq!(partition_from_wire(wire), original);
        assert_eq!(
            borrowed,
            bincode::serialize(&partition_to_wire(original)).unwrap(),
            "borrowed and owned encoders must stay byte-identical"
        );
    }

    /// Mixed-version cluster, new → old: a node that predates complex cells
    /// must REFUSE a partition carrying one with a decode error. Decoding it
    /// "successfully" would hand the old node path-less element cells, which
    /// is the silent drop this format exists to prevent.
    #[test]
    fn legacy_decoder_rejects_complex_cells_with_a_decode_error() {
        let partition = make_complex_partition(b"pA");
        let expect_tag_error = |err: bincode::Error, what: &str| {
            assert!(
                matches!(*err, bincode::ErrorKind::InvalidTagEncoding(2)),
                "{what}: expected the typed InvalidTagEncoding(2) error, got: {err:?}"
            );
        };

        // Coordinator reads, repair Fetch/Apply and range streams carry
        // `PartitionWire`; the complex cell sits after a simple one, so the
        // old decoder reads the scalar fine and then hits the tag.
        let bytes = bincode::serialize(&partition_to_wire(partition.clone())).unwrap();
        expect_tag_error(
            bincode::deserialize::<legacy::PartitionWire>(&bytes)
                .expect_err("an old node must not decode a complex cell as a simple one"),
            "PartitionWire",
        );

        // Bootstrap/decommission/rebalance carry `Vec<RowWire>` per partition.
        let rows: Vec<RowWire> = partition.rows.iter().cloned().map(RowWire::from).collect();
        let bytes = bincode::serialize(&rows).unwrap();
        expect_tag_error(
            bincode::deserialize::<Vec<legacy::RowWire>>(&bytes)
                .expect_err("an old node must not decode streamed complex rows"),
            "Vec<RowWire>",
        );
    }

    /// Mixed-version cluster, both directions: a partition with no complex
    /// cells must keep the exact pre-t_83c4f093 byte layout, so old and new
    /// nodes keep exchanging (and digesting) simple data unchanged.
    #[test]
    fn simple_partitions_keep_the_legacy_byte_layout() {
        let p = make_partition(b"simple", 77);
        let new_bytes = bincode::serialize(&partition_to_wire(p.clone())).unwrap();
        let row = &p.rows[0];
        let legacy = legacy::PartitionWire {
            token: p.key.token.0,
            key_bytes: p.key.key.as_bytes().to_vec(),
            deletion: legacy::DeletionTimeWire {
                marked_for_delete_at: p.deletion.marked_for_delete_at,
                local_deletion_time: p.deletion.local_deletion_time,
            },
            static_row: None,
            rows: vec![legacy::RowWire {
                clustering: row.clustering.clone(),
                cells: vec![(
                    0,
                    legacy::CellValueWire {
                        value: row.cells[0].1.value.as_ref().map(|value| value.to_vec()),
                        timestamp: row.cells[0].1.timestamp,
                        ttl: row.cells[0].1.ttl,
                        local_deletion_time: row.cells[0].1.local_deletion_time,
                    },
                )],
                deletion: legacy::DeletionTimeWire {
                    marked_for_delete_at: row.deletion.marked_for_delete_at,
                    local_deletion_time: row.deletion.local_deletion_time,
                },
                primary_key_liveness: legacy::LivenessInfoWire {
                    timestamp: row.primary_key_liveness.timestamp,
                    ttl: row.primary_key_liveness.ttl,
                    local_deletion_time: row.primary_key_liveness.local_deletion_time,
                },
            }],
        };
        assert_eq!(new_bytes, bincode::serialize(&legacy).unwrap());
        // ...and an old node's bytes decode on a new node.
        let back: PartitionWire = bincode::deserialize(&new_bytes).unwrap();
        assert_eq!(partition_from_wire(back), p);
    }

    /// Two replicas whose collections differ only in an element's path hold
    /// different data, so their digests must differ — otherwise anti-entropy
    /// repair reads the divergence as agreement and never fixes it.
    #[test]
    fn digest_distinguishes_complex_cell_paths() {
        let a = compute_partition_digest(&make_complex_partition(b"pA")).unwrap();
        let b = compute_partition_digest(&make_complex_partition(b"pB")).unwrap();
        assert_ne!(a, b, "a path-only difference must change the digest");
    }

    #[test]
    fn read_request_payload_serde_roundtrip() {
        let req = ReadRequestPayload {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key: b"the_key".to_vec(),
            digest_only: false,
            page_size: 0,
            page_state: vec![],
            clustering: vec![],
        };
        let bytes = bincode::serialize(&req).expect("serialize");
        let decoded: ReadRequestPayload = bincode::deserialize(&bytes).expect("deserialize");
        assert_eq!(decoded.keyspace, req.keyspace);
        assert_eq!(decoded.table, req.table);
        assert_eq!(decoded.key, req.key);
        assert_eq!(decoded.digest_only, req.digest_only);
    }

    #[test]
    fn legacy_read_request_payload_decodes_on_new_node() {
        #[derive(Serialize)]
        struct LegacyReadRequestPayload {
            keyspace: String,
            table: String,
            key: Vec<u8>,
            digest_only: bool,
            page_size: u32,
            page_state: Vec<u8>,
            clustering: Vec<u8>,
        }

        let legacy = LegacyReadRequestPayload {
            keyspace: "ks".to_string(),
            table: "tbl".to_string(),
            key: b"the_key".to_vec(),
            digest_only: false,
            page_size: 17,
            page_state: vec![],
            clustering: vec![],
        };
        let bytes = bincode::serialize(&legacy).expect("serialize legacy payload");
        let decoded: ReadRequestPayload = bincode::deserialize(&bytes)
            .expect("a new node must accept the unchanged legacy ReadRequest payload");
        assert_eq!(decoded.page_size, 17);
    }

    #[test]
    fn read_response_payload_serde_roundtrip() {
        let partition = make_partition(b"k", 42);
        let resp = ReadResponsePayload {
            found: true,
            partition: Some(partition_to_wire(partition)),
            timestamp: 42,
            digest: Some(0xDEAD_BEEF),
            has_more: false,
            next_page_state: vec![],
        };
        let bytes = bincode::serialize(&resp).expect("serialize");
        let decoded: ReadResponsePayload = bincode::deserialize(&bytes).expect("deserialize");
        assert!(decoded.found);
        assert_eq!(decoded.timestamp, 42);
        assert_eq!(decoded.digest, Some(0xDEAD_BEEF));
        assert!(decoded.partition.is_some());
    }

    // -----------------------------------------------------------------------
    // Digest tests
    // -----------------------------------------------------------------------

    #[test]
    fn partition_digest_is_deterministic() {
        let p = make_partition(b"abc", 999);
        let d1 = compute_partition_digest(&p).unwrap();
        let d2 = compute_partition_digest(&p).unwrap();
        assert_eq!(d1, d2, "same partition must produce the same digest");
    }

    /// `compute_partition_digest` clones every row + cell into a
    /// `PartitionWire` and bincode-allocates a Vec<u8> the size of
    /// the serialised partition before CRC. On a multi-GB local
    /// replica that allocation churn dominates anti-entropy repair
    /// memory — observed to grow node1's anon RSS by ~80 MB/s and
    /// OOM the 2 GiB cgroup mid-Merkle-build, even though no
    /// in-flight partition exceeded a few MB.
    ///
    /// The streaming variant must produce **byte-identical** CRC
    /// output (otherwise two replicas hashing the same partition
    /// land on different Merkle leaves and repair turns a no-op
    /// into a spurious mismatch). This test pins the equivalence
    /// for a representative partition.
    #[test]
    fn partition_digest_streaming_matches_legacy() {
        let p = make_partition(b"abc", 999);
        let legacy = compute_partition_digest(&p).unwrap();
        let streaming = super::compute_partition_digest_streaming(&p).unwrap();
        assert_eq!(
            legacy, streaming,
            "streaming digest MUST match the legacy bytes-then-hash result for replica compatibility"
        );
    }

    /// `PartitionDigestStream` is the **row-by-row** digest path:
    /// the SSTable iter feeds rows into the hasher one at a time
    /// without ever building a full `Partition` struct. It must
    /// produce the same CRC as the legacy function so two replicas
    /// — one hashing in-memory partitions, one hashing via the
    /// streaming SSTable walker — see each other on the wire.
    ///
    /// Verified for a partition with multiple rows: the streaming
    /// API takes the header (token / key / deletion / static_row /
    /// row_count) and `update_row` per clustered row, then
    /// `finalize` returns the same u32 as
    /// `compute_partition_digest(&partition)`.
    #[test]
    fn partition_digest_stream_matches_legacy_with_multiple_rows() {
        let mut p = make_partition(b"multi-row-key", 12_345);
        // make_partition builds a single-row partition; extend it
        // so the streaming row-iteration path is exercised.
        for i in 1..5 {
            p.rows.push(Arc::new(Row {
                clustering: vec![i as u8],
                cells: vec![(
                    0,
                    CellValue::live(format!("val-{i}").into_bytes(), 12_345 + i as i64),
                )],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(12_345 + i as i64),
            }));
        }
        let legacy = compute_partition_digest(&p).unwrap();
        let mut stream = super::PartitionDigestStream::new(
            p.key.token.0,
            p.key.key.as_bytes(),
            p.deletion,
            p.static_row.as_ref(),
        )
        .unwrap();
        for row in &p.rows {
            stream.update_row(row).unwrap();
        }
        let streaming = stream.finalize().unwrap();
        assert_eq!(
            legacy, streaming,
            "PartitionDigestStream MUST match the legacy digest for replica compatibility"
        );
    }

    /// A partition holding expired TTL rows, a dead static cell and an old
    /// partition deletion, all past `gc_before`, beside live rows.
    fn partition_with_purgeable_data(gc_before: i64) -> Partition {
        let old_ldt = (gc_before - 100) as i32;
        let mut p = make_partition(b"purge-view", 5_000);
        p.deletion = DeletionTime {
            marked_for_delete_at: 10,
            local_deletion_time: old_ldt as u32,
        };
        p.static_row = Some(Row {
            clustering: Vec::new(),
            cells: vec![(1, CellValue::tombstone(20, old_ldt))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        });
        for i in 1..4u8 {
            p.rows.push(Arc::new(Row {
                clustering: vec![i],
                cells: vec![(
                    0,
                    CellValue::expiring(b"offer".to_vec(), 4_000, 60, old_ldt),
                )],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_ttl(4_000, 60, old_ldt),
            }));
        }
        p.rows.push(Arc::new(Row {
            clustering: vec![9],
            cells: vec![
                (0, CellValue::live(b"keep".to_vec(), 5_000)),
                (1, CellValue::tombstone(30, old_ldt)),
            ],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(5_000),
        }));
        p
    }

    #[test]
    fn purged_digest_equals_the_raw_digest_when_nothing_is_purgeable() {
        let mut p = make_partition(b"nothing-purgeable", 12_345);
        p.static_row = Some(Row {
            clustering: Vec::new(),
            cells: vec![(1, CellValue::live(b"s".to_vec(), 12_000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::NONE,
        });
        assert_eq!(
            super::purged_partition_digest(&p, 1_000).unwrap(),
            compute_partition_digest(&p).unwrap(),
            "a node on this build must agree with an older node on unpurgeable partitions"
        );
    }

    #[test]
    fn purged_digest_equals_the_digest_of_the_purged_partition() {
        let gc_before = 1_000_000;
        let p = partition_with_purgeable_data(gc_before);
        let mut purged = p.clone();
        ferrosa_storage::compaction::purge::purge_partition(
            &mut purged,
            &ferrosa_storage::compaction::purge::read_view_policy(gc_before),
        );
        assert_eq!(purged.rows.len(), 2, "fixture: three expired rows go");
        assert!(
            purged.static_row.is_none(),
            "fixture: the static tombstone goes"
        );
        assert_eq!(
            super::purged_partition_digest(&p, gc_before).unwrap(),
            compute_partition_digest(&purged).unwrap(),
        );
        assert_ne!(
            super::purged_partition_digest(&p, gc_before).unwrap(),
            compute_partition_digest(&p).unwrap(),
            "fixture must hold purgeable data"
        );
    }

    #[test]
    fn partition_digest_detects_value_difference() {
        let p1 = make_partition(b"abc", 999);
        let mut p2 = make_partition(b"abc", 999);
        // Change the cell value
        Arc::make_mut(&mut p2.rows[0]).cells[0].1.value = Some(b"different".to_vec().into());

        let d1 = compute_partition_digest(&p1).unwrap();
        let d2 = compute_partition_digest(&p2).unwrap();
        assert_ne!(
            d1, d2,
            "different partition data must produce different digest"
        );
    }

    #[test]
    fn partition_digest_detects_key_difference() {
        let p1 = make_partition(b"key1", 100);
        let p2 = make_partition(b"key2", 100);
        assert_ne!(
            compute_partition_digest(&p1).unwrap(),
            compute_partition_digest(&p2).unwrap(),
            "different keys must produce different digest"
        );
    }

    #[test]
    fn partition_digest_detects_row_count_difference() {
        let mut p1 = make_partition(b"abc", 500);
        let mut p2 = make_partition(b"abc", 500);

        // Add a second row to p2 so it has more rows than p1.
        p2.rows.push(Arc::new(Row {
            clustering: vec![1],
            cells: vec![(0, CellValue::live(b"extra".to_vec(), 500))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(500),
        }));

        // Sanity: the same partition is equal to itself.
        assert_eq!(
            compute_partition_digest(&p1).unwrap(),
            compute_partition_digest(&p1).unwrap(),
            "same partition must be equal to itself"
        );

        // Make sure row counts differ.
        assert_ne!(p1.rows.len(), p2.rows.len());

        // Different row counts must produce different digests.
        assert_ne!(
            compute_partition_digest(&p1).unwrap(),
            compute_partition_digest(&p2).unwrap(),
            "different row counts must produce different digest"
        );

        // Conversely, adding the same row to p1 must make the digests agree.
        p1.rows.push(Arc::new(Row {
            clustering: vec![1],
            cells: vec![(0, CellValue::live(b"extra".to_vec(), 500))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(500),
        }));
        assert_eq!(
            compute_partition_digest(&p1).unwrap(),
            compute_partition_digest(&p2).unwrap(),
            "identical row counts and content must produce the same digest"
        );
    }

    // -----------------------------------------------------------------------
    // ReadRequestHandler tests
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn read_request_handler_reads_existing_key() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        // Write a partition directly to storage.
        let table_id = TableId::new("test_ks", "test_tbl");
        let key_bytes = b"my_key".as_slice();
        let dk = DecoratedKey::new(PartitionKey::new(key_bytes.to_vec()));
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"hello".to_vec(), 5000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(5000),
        };
        storage.write(&table_id, &dk, Arc::new(row), 5000).unwrap();

        let handler = ReadRequestHandler::new(storage);
        let req = ReadRequestPayload {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            key: key_bytes.to_vec(),
            digest_only: false,
            page_size: 0,
            page_state: vec![],
            clustering: vec![],
        };
        let req_bytes = bincode::serialize(&req).unwrap();
        let msg = Message::ReadRequest(Bytes::from(req_bytes));

        let response = handler.handle(make_peer_id(), msg).await;
        assert!(response.is_some(), "should return a ReadResponse");

        let Message::ReadResponse(resp_bytes) = response.unwrap() else {
            panic!("expected ReadResponse");
        };
        let resp: ReadResponsePayload = bincode::deserialize(&resp_bytes).unwrap();

        assert!(resp.found, "partition should be found");
        assert!(resp.partition.is_some(), "full partition data expected");
        assert_eq!(resp.timestamp, 5000);
        assert!(resp.digest.is_some(), "digest should be populated");
    }

    /// Regression for the cluster `count(*)` under-count / data-loss bug.
    ///
    /// A partition with MORE rows than the coordinator's remote read page size
    /// must page out every row. The historical bug read EXACTLY `page_size`
    /// rows on the first page (`read_limited_rows(key, page_size)`), which
    /// erased the `rows.len() > page_size` signal the handler uses to set
    /// `has_more`. The coordinator therefore stopped after one page and the
    /// partition tail (rows `page_size..`) vanished from scans/`count(*)` while
    /// still being individually retrievable by point read — the exact symptom
    /// in `tests/cluster/test_data_loss_reproduction.py` (5100 rows written,
    /// `count(*)` == 5000, all 100 canaries survive point reads).
    ///
    /// This drives `ReadRequestHandler` through the same page loop the
    /// coordinator runs and asserts no row is lost.
    #[tokio::test]
    async fn read_request_handler_pages_full_partition_tail() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let table_id = TableId::new("test_ks", "test_tbl");
        let key_bytes = b"wide_partition".as_slice();
        let dk = DecoratedKey::new(PartitionKey::new(key_bytes.to_vec()));

        // Write more rows than a single page holds. Distinct clustering keys
        // keep them as separate rows in one partition (cell-merge does not
        // collapse them). 25 rows with page_size 10 => 3 pages (10/10/5).
        const TOTAL_ROWS: usize = 25;
        const PAGE_SIZE: u32 = 10;
        for i in 0..TOTAL_ROWS {
            let row = Row {
                clustering: (i as u32).to_be_bytes().to_vec(),
                cells: vec![(
                    0,
                    CellValue::live(format!("v{i}").into_bytes(), 1000 + i as i64),
                )],
                deletion: DeletionTime::LIVE,
                primary_key_liveness: LivenessInfo::with_timestamp(1000 + i as i64),
            };
            storage
                .write(&table_id, &dk, Arc::new(row), 1000 + i as i64)
                .unwrap();
        }

        let handler = ReadRequestHandler::new(storage);

        // Mirror the coordinator's `read_one_replica_limited_rows` page loop.
        let mut collected = 0usize;
        let mut page_state: Vec<u8> = vec![];
        let mut pages = 0usize;
        loop {
            let req = ReadRequestPayload {
                keyspace: "test_ks".to_string(),
                table: "test_tbl".to_string(),
                key: key_bytes.to_vec(),
                digest_only: false,
                page_size: PAGE_SIZE,
                page_state: page_state.clone(),
                clustering: vec![],
            };
            let req_bytes = bincode::serialize(&req).unwrap();
            let msg = Message::ReadRequest(Bytes::from(req_bytes));
            let response = handler
                .handle(make_peer_id(), msg)
                .await
                .expect("handler responds");
            let Message::ReadResponse(resp_bytes) = response else {
                panic!("expected ReadResponse");
            };
            let resp: ReadResponsePayload = bincode::deserialize(&resp_bytes).unwrap();
            assert!(resp.found, "partition must be found on every page");
            let part = partition_from_wire(resp.partition.expect("page carries rows"));
            collected += part.rows.len();
            pages += 1;
            assert!(pages <= 8, "paging must terminate, not loop forever");
            if resp.has_more && !resp.next_page_state.is_empty() {
                page_state = resp.next_page_state;
                continue;
            }
            break;
        }

        assert_eq!(
            collected, TOTAL_ROWS,
            "every row in a partition larger than one page must be paged out; \
             losing the tail is the cluster count(*) data-loss bug"
        );
    }

    #[tokio::test]
    async fn read_request_handler_bounds_partition_suffix_from_clustering_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let table_id = TableId::new("test_ks", "test_tbl");
        let key_bytes = b"cursor_partition".as_slice();
        let dk = DecoratedKey::new(PartitionKey::new(key_bytes.to_vec()));
        for i in 0..25u32 {
            storage
                .write(
                    &table_id,
                    &dk,
                    Arc::new(Row {
                        clustering: i.to_be_bytes().to_vec(),
                        cells: vec![(0, CellValue::live(vec![i as u8], 1000 + i as i64))],
                        deletion: DeletionTime::LIVE,
                        primary_key_liveness: LivenessInfo::with_timestamp(1000 + i as i64),
                    }),
                    1000 + i as i64,
                )
                .unwrap();
        }

        let handler = ReadRequestHandler::new(storage);
        let req = PartitionSuffixReadRequestPayload {
            version: 1,
            request: ReadRequestPayload {
                keyspace: "test_ks".to_string(),
                table: "test_tbl".to_string(),
                key: key_bytes.to_vec(),
                digest_only: false,
                page_size: 3,
                page_state: vec![],
                clustering: vec![],
            },
            start_clustering: 19u32.to_be_bytes().to_vec(),
        };
        let response = handler
            .handle(
                make_peer_id(),
                Message::PartitionSuffixReadRequest(Bytes::from(bincode::serialize(&req).unwrap())),
            )
            .await
            .expect("handler responds");
        let Message::ReadResponse(bytes) = response else {
            panic!("expected ReadResponse");
        };
        let response: ReadResponsePayload = bincode::deserialize(&bytes).unwrap();
        let partition = partition_from_wire(response.partition.expect("suffix rows"));
        assert_eq!(
            partition
                .rows
                .iter()
                .map(|row| u32::from_be_bytes(row.clustering.as_slice().try_into().unwrap()))
                .collect::<Vec<_>>(),
            vec![20, 21, 22]
        );
        assert!(!response.has_more, "CQL cursor owns suffix continuation");
    }

    #[tokio::test]
    async fn read_request_handler_returns_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let handler = ReadRequestHandler::new(storage);
        let req = ReadRequestPayload {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            key: b"nonexistent".to_vec(),
            digest_only: false,
            page_size: 0,
            page_state: vec![],
            clustering: vec![],
        };
        let req_bytes = bincode::serialize(&req).unwrap();
        let msg = Message::ReadRequest(Bytes::from(req_bytes));

        let response = handler.handle(make_peer_id(), msg).await;
        assert!(response.is_some(), "handler should always respond");

        let Message::ReadResponse(resp_bytes) = response.unwrap() else {
            panic!("expected ReadResponse");
        };
        let resp: ReadResponsePayload = bincode::deserialize(&resp_bytes).unwrap();

        assert!(!resp.found, "key should not be found");
        assert!(resp.partition.is_none());
        assert_eq!(resp.timestamp, i64::MIN);
        assert!(resp.digest.is_none());
    }

    #[tokio::test]
    async fn read_request_handler_digest_only_mode() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);

        let table_id = TableId::new("test_ks", "test_tbl");
        let key_bytes = b"dk".as_slice();
        let dk = DecoratedKey::new(PartitionKey::new(key_bytes.to_vec()));
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(b"data".to_vec(), 9000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(9000),
        };
        storage.write(&table_id, &dk, Arc::new(row), 9000).unwrap();

        let handler = ReadRequestHandler::new(storage);
        let req = ReadRequestPayload {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            key: key_bytes.to_vec(),
            digest_only: true,
            page_size: 0,
            page_state: vec![],
            clustering: vec![],
        };
        let req_bytes = bincode::serialize(&req).unwrap();
        let msg = Message::ReadRequest(Bytes::from(req_bytes));

        let response = handler.handle(make_peer_id(), msg).await;
        let Message::ReadResponse(resp_bytes) = response.unwrap() else {
            panic!("expected ReadResponse");
        };
        let resp: ReadResponsePayload = bincode::deserialize(&resp_bytes).unwrap();

        assert!(resp.found);
        assert!(
            resp.partition.is_none(),
            "digest_only: partition data must be omitted"
        );
        assert!(resp.digest.is_some(), "digest must be present");
        assert_eq!(resp.timestamp, 9000);
    }

    #[tokio::test]
    async fn read_request_handler_ignores_wrong_message_type() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let handler = ReadRequestHandler::new(storage);

        let response = handler
            .handle(
                make_peer_id(),
                Message::Ping {
                    nonce: 1,
                    sent_at: 0,
                },
            )
            .await;
        assert!(
            response.is_none(),
            "should return None for non-ReadRequest messages"
        );
    }

    // -----------------------------------------------------------------------
    // Data-path handlers answer a storage failure with a typed error reply
    // (outage 2026-10-10, t_9113289f): never silence (the requester waits out
    // its lane deadline) and never an empty answer (read as "nothing here").
    // -----------------------------------------------------------------------

    fn assert_handler_failed(outcome: HandlerOutcome, handler: &str, what: &str) {
        match outcome {
            HandlerOutcome::Fail {
                kind: RemoteFailureKind::HandlerFailed,
                detail,
            } => assert!(
                detail.starts_with(handler) && detail.contains(what),
                "the failure must name {handler} and {what:?}; got {detail:?}"
            ),
            other => panic!(
                "{handler}: a storage failure must be a HandlerFailed error reply, \
                 not silence or an empty answer; got {other:?}"
            ),
        }
    }

    /// A purged read drops whole rows, which would move a paged caller's resume
    /// point and its end-of-partition test, so the handler serves only a
    /// whole-partition read and refuses a page by name.
    #[tokio::test]
    async fn a_purged_read_of_a_page_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let handler = ReadRequestHandler::new(test_storage(dir.path()));
        let req = PurgedReadRequestPayload {
            version: 1,
            request: ReadRequestPayload {
                keyspace: "test_ks".to_string(),
                table: "test_tbl".to_string(),
                key: b"k".to_vec(),
                digest_only: false,
                page_size: 5,
                page_state: vec![],
                clustering: vec![],
            },
        };
        let outcome = handler
            .handle_outcome(
                make_peer_id(),
                Message::PurgedReadRequest(Bytes::from(bincode::serialize(&req).unwrap())),
            )
            .await;
        assert!(
            matches!(
                outcome,
                HandlerOutcome::Fail {
                    kind: RemoteFailureKind::RequestDecodeFailed,
                    ..
                }
            ),
            "a paged purged read must be refused; got {outcome:?}"
        );
    }

    #[tokio::test]
    async fn read_request_handler_answers_an_undecodable_request_with_an_error_reply() {
        let dir = tempfile::tempdir().unwrap();
        let handler = ReadRequestHandler::new(test_storage(dir.path()));
        let outcome = handler
            .handle_outcome(
                make_peer_id(),
                Message::ReadRequest(Bytes::from_static(&[0xff])),
            )
            .await;
        assert!(
            matches!(
                outcome,
                HandlerOutcome::Fail {
                    kind: RemoteFailureKind::RequestDecodeFailed,
                    ..
                }
            ),
            "an undecodable read must be answered RequestDecodeFailed; got {outcome:?}"
        );
    }

    /// Write one row under `pk` with value `val`, flush it, then truncate every
    /// `Data.db` of the table so the only copy cannot be read. The storage
    /// engine reports that as an error (an unreadable SSTable never reads as
    /// "absent" on first contact).
    fn unreadable_row(dir: &std::path::Path, storage: &StorageEngine, pk: &[u8], val: &[u8]) {
        let table_id = TableId::new("test_ks", "test_tbl");
        let row = Row {
            clustering: vec![],
            cells: vec![(0, CellValue::live(val.to_vec(), 1000))],
            deletion: DeletionTime::LIVE,
            primary_key_liveness: LivenessInfo::with_timestamp(1000),
        };
        let dk = DecoratedKey::new(PartitionKey::new(pk.to_vec()));
        // Keep the flushed generation out of the resident cache: a warm
        // cache would serve the bytes as written without reading the
        // damaged file.
        storage.set_sstable_warm_enabled(&table_id, false).unwrap();
        storage.write(&table_id, &dk, Arc::new(row), 1000).unwrap();
        storage.flush(&table_id).unwrap();
        let mut damaged = 0usize;
        let mut pending = vec![dir.join("sstables").join(table_id.to_string())];
        for _ in 0..64 {
            let Some(next) = pending.pop() else { break };
            for entry in std::fs::read_dir(&next).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else if path.to_string_lossy().ends_with("-Data.db") {
                    std::fs::write(&path, [0u8]).unwrap();
                    damaged += 1;
                }
            }
        }
        assert!(damaged > 0, "test setup: no flushed Data.db to damage");
    }

    #[tokio::test]
    async fn range_read_handler_answers_a_storage_failure_with_an_error_reply() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);
        unreadable_row(dir.path(), &storage, b"pk", b"v");
        let handler = RangeReadHandler::new(storage);
        let req = RangeReadRequestPayload {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            limit: 10,
            row_limit: 0,
        };
        let msg = Message::RangeReadRequest(Bytes::from(bincode::serialize(&req).unwrap()));
        let outcome = handler.handle_outcome(make_peer_id(), msg).await;
        assert_handler_failed(outcome, "RangeReadHandler", "range read failed");
    }

    #[tokio::test]
    async fn index_read_in_partition_handler_answers_a_storage_failure_with_an_error_reply() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        let schema = TableSchema {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "val".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        };
        storage
            .register_table_with_indexes(schema, vec![("val_idx".to_string(), 0_usize)])
            .unwrap();
        unreadable_row(dir.path(), &storage, b"pk", b"v");
        let handler = IndexReadInPartitionHandler::new(storage);
        let req = IndexReadInPartitionRequestPayload {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            index_name: "val_idx".to_string(),
            index_key: b"v".to_vec(),
            partition_key: b"pk".to_vec(),
        };
        let msg =
            Message::IndexReadInPartitionRequest(Bytes::from(bincode::serialize(&req).unwrap()));
        let outcome = handler.handle_outcome(make_peer_id(), msg).await;
        assert_handler_failed(outcome, "IndexReadInPartitionHandler", "index read failed");
    }

    #[tokio::test]
    async fn fulltext_search_handler_answers_a_storage_failure_with_an_error_reply() {
        let dir = tempfile::tempdir().unwrap();
        let storage = test_storage(dir.path());
        register_test_table(&storage);
        let table_id = TableId::new("test_ks", "test_tbl");
        storage.add_fulltext_index(&table_id, "val_fti", 0).unwrap();
        // A query the full-text parser rejects: the search fails in storage.
        const BAD_QUERY: &str = "\"unterminated";
        assert!(
            storage
                .fulltext_search(&table_id, "val_fti", BAD_QUERY, None)
                .is_err(),
            "test setup: an unparseable full-text query must fail in storage"
        );
        let handler = FulltextSearchHandler::new(storage);
        let req = FulltextSearchRequestPayload {
            keyspace: "test_ks".to_string(),
            table: "test_tbl".to_string(),
            index_name: "val_fti".to_string(),
            query: BAD_QUERY.to_string(),
            limit: None,
        };
        let msg = Message::FulltextSearchRequest(Bytes::from(bincode::serialize(&req).unwrap()));
        let outcome = handler.handle_outcome(make_peer_id(), msg).await;
        assert_handler_failed(outcome, "FulltextSearchHandler", "fulltext search failed");
    }

    /// A replica building the index it lacks must answer as retryable, not as
    /// a failure the client has to give up on.
    #[test]
    fn a_search_refused_while_its_index_builds_is_answered_not_ready() {
        let building = ferrosa_common::Error::from(ferrosa_common::ErrorKind::Overloaded {
            reason: "index 'val_fti' is being built".to_string(),
            table: "test_ks.test_tbl".to_string(),
        });
        match search_failure("FulltextSearchHandler", "fulltext search", building) {
            HandlerOutcome::Fail {
                kind: RemoteFailureKind::NotReady,
                detail,
            } => assert!(detail.contains("val_fti"), "{detail}"),
            other => panic!("expected NotReady, got {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // Vote serialization round-trip (tests serde codec without live Raft)
    // -----------------------------------------------------------------------

    #[test]
    fn raft_vote_request_serde_roundtrip() {
        use openraft::{CommittedLeaderId, LogId, Vote};

        let req = VoteRequest {
            vote: Vote::new(3, 7),
            last_log_id: Some(LogId::new(CommittedLeaderId::new(3, 0), 12)),
        };

        let bytes = bincode::serialize(&req).expect("serialize VoteRequest");
        let decoded: VoteRequest<u64> =
            bincode::deserialize(&bytes).expect("deserialize VoteRequest");

        assert_eq!(decoded.vote, req.vote);
        assert_eq!(decoded.last_log_id, req.last_log_id);
    }

    #[test]
    fn raft_vote_response_serde_roundtrip() {
        use openraft::Vote;

        let resp = VoteResponse {
            vote: Vote::new(3, 7),
            vote_granted: true,
            last_log_id: None,
        };

        let bytes = bincode::serialize(&resp).expect("serialize VoteResponse");
        let decoded: VoteResponse<u64> =
            bincode::deserialize(&bytes).expect("deserialize VoteResponse");

        assert_eq!(decoded.vote, resp.vote);
        assert_eq!(decoded.vote_granted, resp.vote_granted);
    }

    // -----------------------------------------------------------------------
    // Newest timestamp helper
    // -----------------------------------------------------------------------

    #[test]
    fn newest_timestamp_from_cells() {
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        let partition = Partition {
            key,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![
                Arc::new(Row {
                    clustering: vec![],
                    cells: vec![
                        (0, CellValue::live(b"a".to_vec(), 100)),
                        (1, CellValue::live(b"b".to_vec(), 500)),
                    ],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(200),
                }),
                Arc::new(Row {
                    clustering: vec![1],
                    cells: vec![(0, CellValue::live(b"c".to_vec(), 300))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(300),
                }),
            ],
        };

        assert_eq!(newest_timestamp(&partition), 500);
    }

    #[test]
    fn newest_timestamp_empty_partition() {
        let key = DecoratedKey::new(PartitionKey::new(b"k".to_vec()));
        let partition = Partition {
            key,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![],
        };
        assert_eq!(newest_timestamp(&partition), i64::MIN);
    }

    // -----------------------------------------------------------------------
    // ADR-020 streaming range-read payloads
    // -----------------------------------------------------------------------

    /// All five streaming-RPC payload types must round-trip through
    /// bincode unchanged. These are the structured shapes carried in
    /// the opaque `Bytes` of the matching `Message::RangeReadStream*`
    /// variants from ferrosa-net.
    #[test]
    fn streaming_range_read_payloads_round_trip_through_bincode() {
        let req = RangeReadStreamRequestPayload {
            request_id: 7,
            keyspace: "agent_memory".into(),
            table: "entity_store".into(),
            index_name: None,
            index_key: None,
            projected_regular_ordinals: None,
            start_key: Some(b"resume-here".to_vec()),
            start_clustering: Some(b"resume-ck".to_vec()),
            max_chunks: 16,
        };
        let encoded = bincode::serialize(&req).expect("encode request");
        let decoded: RangeReadStreamRequestPayload =
            bincode::deserialize(&encoded).expect("decode request");
        assert_eq!(decoded, req);

        let key = DecoratedKey::new(PartitionKey::new(b"pk".to_vec()));
        let part = Partition {
            key,
            deletion: DeletionTime::LIVE,
            static_row: None,
            rows: vec![],
        };
        let chunk = RangeReadStreamChunkPayload {
            request_id: 7,
            seq: 3,
            partitions: vec![partition_to_wire(part)],
        };
        let encoded = bincode::serialize(&chunk).expect("encode chunk");
        let decoded: RangeReadStreamChunkPayload =
            bincode::deserialize(&encoded).expect("decode chunk");
        assert_eq!(decoded.request_id, chunk.request_id);
        assert_eq!(decoded.seq, chunk.seq);
        assert_eq!(decoded.partitions.len(), 1);

        let hb = RangeReadStreamHeartbeatPayload {
            request_id: 7,
            seq: 4,
        };
        let encoded = bincode::serialize(&hb).expect("encode heartbeat");
        let decoded: RangeReadStreamHeartbeatPayload =
            bincode::deserialize(&encoded).expect("decode heartbeat");
        assert_eq!(decoded, hb);

        let done = RangeReadStreamDonePayload {
            request_id: 7,
            total_chunks: 12,
            truncated: false,
            resume: Some(StreamResumePositionWire {
                partition_key: b"pk".to_vec(),
                clustering: b"ck".to_vec(),
            }),
        };
        let encoded = bincode::serialize(&done).expect("encode done");
        let decoded: RangeReadStreamDonePayload =
            bincode::deserialize(&encoded).expect("decode done");
        assert_eq!(decoded, done);

        let cancel = RangeReadStreamCancelPayload { request_id: 7 };
        let encoded = bincode::serialize(&cancel).expect("encode cancel");
        let decoded: RangeReadStreamCancelPayload =
            bincode::deserialize(&encoded).expect("decode cancel");
        assert_eq!(decoded, cancel);
    }

    /// Every payload shape carries the `request_id` so the coordinator's
    /// StreamRouter can dispatch the chunk back to the right per-request
    /// receiver. The router decodes the first 4 bytes as a `u32` and
    /// looks up the registration — this test pins the bincode prefix.
    #[test]
    fn streaming_chunk_payload_starts_with_request_id_for_router_dispatch() {
        let chunk = RangeReadStreamChunkPayload {
            request_id: 0xDEAD_BEEF,
            seq: 0,
            partitions: vec![],
        };
        let encoded = bincode::serialize(&chunk).expect("encode");
        // bincode default little-endian fixint: u32 occupies bytes 0..4.
        assert_eq!(&encoded[..4], &0xDEAD_BEEFu32.to_le_bytes());
    }

    // ---- reply_outcome ---------------------------------------------------

    /// A payload that cannot be encoded.
    ///
    /// bincode will not fail on the real reply types, so the failure is
    /// produced at the serde layer. What is under test is the DECISION taken
    /// when encoding fails, not bincode's behaviour.
    struct Unencodable;

    impl serde::Serialize for Unencodable {
        fn serialize<S: serde::Serializer>(&self, _s: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("this payload cannot be encoded"))
        }
    }

    #[test]
    fn an_encodable_reply_is_sent_verbatim() {
        let payload = FulltextSearchResponsePayload {
            matching_keys: vec![b"doc-1".to_vec(), b"doc-2".to_vec()],
        };
        let HandlerOutcome::Reply(Message::FulltextSearchResponse(bytes)) =
            reply_outcome("TestHandler", &payload, Message::FulltextSearchResponse)
        else {
            panic!("an encodable reply must be sent as the handler's message");
        };
        let decoded: FulltextSearchResponsePayload =
            bincode::deserialize(&bytes).expect("reply must round-trip");
        assert_eq!(decoded.matching_keys, payload.matching_keys);
    }

    /// The defect. Three handlers answered an encode failure with a
    /// successfully-encoded EMPTY payload, which the coordinator cannot tell
    /// apart from a replica that genuinely matched nothing.
    #[test]
    fn a_reply_that_cannot_be_encoded_is_refused_rather_than_faked() {
        let outcome = reply_outcome("TestHandler", &Unencodable, Message::FulltextSearchResponse);
        assert!(
            matches!(
                outcome,
                HandlerOutcome::Fail {
                    kind: RemoteFailureKind::ResponseEncodeFailed,
                    ..
                }
            ),
            "an encode failure must be a typed error reply — an empty one reports \
             the failure as an empty ANSWER, which is a silent wrong result; got \
             {outcome:?}"
        );
    }

    /// Regression guard: a new handler must not reintroduce the pattern.
    ///
    /// Every one of the three original sites ended in the same call, used to
    /// turn "I could not even encode the empty fallback" into zero bytes. None
    /// remain, so any reappearance is this defect coming back.
    ///
    /// The needle is assembled rather than written out, because this test reads
    /// the very file it lives in — spelling it literally would match itself.
    #[test]
    fn no_handler_fakes_an_empty_reply_when_encoding_fails() {
        let needle = concat!("unwrap_or", "_default()");
        let source = include_str!("handlers.rs");
        assert!(
            !source.contains(needle),
            "a handler is falling back to a default-encoded reply on a \
             serialization failure; use `reply_outcome`, which answers with a \
             typed error reply instead"
        );
    }
}

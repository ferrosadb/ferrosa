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

//! Module: Per-connection CQL native-protocol handler.
//! Correctness: Correct when protocol state transitions, prepared metadata, and bound-value
//! substitution preserve the CQL wire contract, and bounded admission can pause input while responses drain.
//! Last revised: 2026-12-11
//! Last changed: A response batch steps aside once for its worker's queued handlers before flushing, while other requests are in flight.
//!
//! Per-connection CQL protocol handler.
//!
//! Implements the CQL v5 connection lifecycle:
//!
//! 1. **AwaitingStartup** — only STARTUP and OPTIONS are accepted.
//! 2. **Authenticating** — only AUTH_RESPONSE is accepted; max 3 attempts.
//! 3. **Ready** — QUERY, PREPARE, EXECUTE, BATCH, REGISTER accepted.
//!
//! Security mitigations:
//! - **M7**: State machine enforcement — wrong-phase opcodes return ERROR(Protocol).
//! - **M11**: Idle timeout of 300 seconds via `tokio::time::timeout()`.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures::StreamExt;
use tokio::time::timeout;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn, Instrument, Level, Span};

use crate::ast::{
    AggregateKind, Assignment, DeleteTarget, IfCondition, InsertStatement, Limit, SelectColumn,
    SelectStatement, Statement, Term, UpdateStatement, WhereClause,
};
use crate::auth::{
    encode_auth_success, encode_authenticate_response, parse_sasl_plain, MAX_AUTH_ATTEMPTS,
};
use crate::bridge;
use crate::error::CqlError;
use crate::event::CqlEvent;
use crate::frame::{
    Compression, CqlCodec, CqlFrame, FrameHeader, Opcode, VERSION_REQUEST, VERSION_RESPONSE,
};
use crate::parser;
use crate::prepared::{PreparedCache, PreparedPlan};
use crate::request_metrics::{self, RequestKind};
use crate::result;
use crate::router::{RequestContext, RouteResult, SharedState};
use crate::subscribe::SubscriptionState;
use crate::types::{decode_value, encode_value, CqlType, CqlValue};
use crate::virtual_tables::connections::{ConnectionInfo, ConnectionTracker};

use ferrosa_net::task_pool::TaskPool;
use ferrosa_schema::AuthContext;

use futures::SinkExt;

#[cfg(test)]
#[path = "request_task_size_tests.rs"]
mod request_task_size_tests;

/// Idle timeout: drop connection if no complete frame arrives within this duration (M11).
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// Most responses encoded into the write buffer before it is flushed.
///
/// Responses from concurrently dispatched requests reach the connection loop
/// on a channel. The loop encodes every response already queued there and
/// flushes once, so responses that are ready together cost one socket write
/// instead of one each. It never waits for a response that is not queued.
///
/// The bound keeps one batch from holding the loop: after it the loop goes
/// back to its `select!`, which also reads client frames and events. 64 is
/// half of the default 128 requests in flight per connection, so a full
/// connection drains in two writes while input is still polled between them.
pub(crate) const MAX_COALESCED_RESPONSES: usize = 64;

/// Most response bytes held in the write buffer before it is flushed.
///
/// 64 KiB is about one socket send buffer; a larger batch would be split by
/// the kernel into several writes anyway. A response is always encoded
/// whole, so the buffer can pass this by one response; the next response
/// then waits for the flush. `Framed` enforces it as its backpressure
/// boundary (its default, 8 KiB, would split a batch of small responses).
pub(crate) const MAX_COALESCED_RESPONSE_BYTES: usize = 64 * 1024;

/// Times one response batch steps aside for the tasks queued on its worker
/// before it is flushed, while other requests on the connection are in
/// flight.
///
/// The loop and its request handlers share the `cql` runtime. A handler that
/// finishes wakes the loop into its worker's LIFO slot, so the loop runs
/// before the handlers queued behind it and, with only `try_recv`, writes one
/// response per socket write (16 pipelined requests took 16 writes; see
/// `connection_write_coalescing_tests`). One step aside requeues the loop at
/// the back of the worker's run queue: the handlers already queued run, their
/// responses join the batch, and the batch is written once. No timer is
/// involved, and a connection with no other request in flight flushes at
/// once. `0` restores the previous behaviour.
pub(crate) const COALESCE_YIELDS: usize = 1;

/// Requeue the current task at the back of its worker's run queue, once.
///
/// Unlike `tokio::task::yield_now`, which defers the wake-up until the worker
/// next parks or does maintenance (up to a whole scheduler tick under load),
/// a task that wakes itself is rescheduled behind the tasks already queued.
struct StepAside(bool);

impl std::future::Future for StepAside {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        if self.0 {
            return std::task::Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        std::task::Poll::Pending
    }
}

const CONSENSUS_UNAVAILABLE_MESSAGE: &str =
    "node unavailable: consensus runtime failed; retry another node";

fn consensus_gate_error(consensus_healthy: bool, opcode: Opcode) -> Option<CqlError> {
    if consensus_healthy
        || !matches!(
            opcode,
            Opcode::Query | Opcode::Prepare | Opcode::Execute | Opcode::Batch
        )
    {
        return None;
    }
    Some(CqlError::Overloaded(CONSENSUS_UNAVAILABLE_MESSAGE.into()))
}

/// Account for a request the server refused instead of executing.
///
/// Shedding load is legitimate, but it is a *failure* from the client's side and
/// it never passes through a `RequestTimer`, because there is no work to time.
/// Recording it here is the only way the exported `outcome="error"` series can
/// reflect it — and a node that refuses tens of thousands of requests while
/// reporting zero errors is worse than one that reports them, because the
/// operator reads a healthy node.
///
/// Control opcodes (OPTIONS, STARTUP, AUTH_RESPONSE) have no request kind and are
/// never admitted against this limit, so they are not counted.
fn note_shed_request(opcode: Opcode, peer: std::net::SocketAddr) {
    match RequestKind::from_opcode(opcode) {
        Some(kind) => {
            tracing::debug!(
                %peer,
                kind = kind.label(),
                "in-flight limit reached; rejecting request as ERROR(Overloaded)"
            );
            request_metrics::record_rejection(kind);
        }
        None => tracing::debug!(%peer, "in-flight limit reached for a control opcode"),
    }
}

fn build_event_frame(event: CqlEvent, response_version: u8) -> CqlFrame {
    let protocol_version = response_version & 0x7F;
    let body = event.encode_body(protocol_version).freeze();
    CqlFrame {
        header: FrameHeader {
            version: response_version,
            flags: 0,
            stream_id: -1,
            opcode: Opcode::Event,
            length: body.len() as u32,
        },
        body,
    }
}

fn spawn_schema_event_forwarder(
    state: Arc<SharedState>,
    event_tx: tokio::sync::mpsc::Sender<CqlFrame>,
    response_version: u8,
    cancel: CancellationToken,
) {
    let mut events = state.event_sender.subscribe();
    let watch_rx = state.last_schema_event.subscribe();
    tokio::spawn(async move {
        // Check for a recently-emitted schema-change event that was missed
        // while the old control connection was closing and the new one was
        // opening. Only deliver if it happened within the last 3 seconds.
        let missed_event = watch_rx.borrow().as_ref().and_then(|(event, ts)| {
            if ts.elapsed() < std::time::Duration::from_secs(10) {
                Some(event.clone())
            } else {
                None
            }
        });
        if let Some(event) = missed_event {
            if event_tx
                .send(build_event_frame(event, response_version))
                .await
                .is_err()
            {
                return;
            }
        }
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                recv = events.recv() => {
                    match recv {
                        Ok(event) if matches!(event, CqlEvent::SchemaChange { .. }) => {
                            if event_tx.send(build_event_frame(event, response_version)).await.is_err() {
                                break;
                            }
                        }
                        Ok(_) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                            warn!("schema event forwarder lagged, skipped {skipped} events");
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
    });
}

fn cql_request_span(opcode: Opcode, peer: SocketAddr) -> Span {
    if tracing::enabled!(Level::DEBUG) {
        tracing::debug_span!(
            "cql.request",
            cql.opcode = ?opcode,
            client.address = %peer,
        )
    } else {
        Span::none()
    }
}

fn error_extra_min_len(error_code: u32) -> Option<usize> {
    match error_code {
        0x1000 => Some(10), // consistency + required + alive
        0x1100 => Some(12), // consistency + received + required + write_type string
        0x1200 => Some(11), // consistency + received + required + data_present
        _ => None,
    }
}

fn body_prefix_hex(body: &[u8], max: usize) -> String {
    let mut out = String::with_capacity(max.saturating_mul(2));
    for byte in body.iter().take(max) {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn log_error_reply_body(
    context: &'static str,
    peer: SocketAddr,
    stream_id: i16,
    response_version: u8,
    body: &[u8],
) {
    if body.len() < 6 {
        warn!(
            cql.error.context = context,
            client.address = %peer,
            cql.stream_id = stream_id,
            cql.response_version = response_version,
            cql.error.body_len = body.len(),
            cql.error.body_prefix = %body_prefix_hex(body, 32),
            "CQL ERROR response body too short for code/message header"
        );
        return;
    }

    let error_code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    let msg_len = u16::from_be_bytes([body[4], body[5]]) as usize;
    let msg_start = 6;
    let msg_end = msg_start + msg_len;
    let (message, extra_len) = if msg_end <= body.len() {
        (
            String::from_utf8_lossy(&body[msg_start..msg_end]).into_owned(),
            body.len() - msg_end,
        )
    } else {
        ("<truncated message>".to_string(), 0)
    };
    let expected_extra_min = error_extra_min_len(error_code);
    let malformed = expected_extra_min.is_some_and(|min| extra_len < min);

    if malformed {
        warn!(
            cql.error.context = context,
            client.address = %peer,
            cql.stream_id = stream_id,
            cql.response_version = response_version,
            cql.error.code = format_args!("0x{error_code:04x}"),
            cql.error.message_len = msg_len,
            cql.error.extra_len = extra_len,
            cql.error.expected_extra_min = expected_extra_min.unwrap_or_default(),
            cql.error.body_len = body.len(),
            cql.error.body_prefix = %body_prefix_hex(body, 64),
            cql.error.message = %message,
            "malformed CQL ERROR response body before framing"
        );
    } else {
        debug!(
            cql.error.context = context,
            client.address = %peer,
            cql.stream_id = stream_id,
            cql.response_version = response_version,
            cql.error.code = format_args!("0x{error_code:04x}"),
            cql.error.message_len = msg_len,
            cql.error.extra_len = extra_len,
            cql.error.body_len = body.len(),
            cql.error.message = %message,
            "sending CQL ERROR response"
        );
    }
}

/// Authenticate on the blocking pool so bcrypt (`cost=12` ≈ 200 ms per call on
/// commodity hardware) does not block the async worker that runs this
/// connection's handler. Without offloading, a burst of concurrent auth
/// attempts pins every async worker thread in CPU-bound `bcrypt::verify`
/// for hundreds of milliseconds at a time, starving the accept loop and
/// every other connection on the same runtime.
///
/// The `JoinError` path (task panicked) is mapped to `AuthenticationFailed`
/// so panics in the auth path become auth failures rather than dropped
/// futures.
#[cfg(test)]
pub(crate) async fn authenticate_off_runtime(
    schema: Arc<ferrosa_schema::Schema>,
    username: String,
    password: String,
) -> ferrosa_schema::Result<ferrosa_schema::AuthContext> {
    authenticate_off_runtime_on_pool(schema, username, password, TaskPool::current("cql-auth"))
        .await
}

pub(crate) async fn authenticate_off_runtime_on_pool(
    schema: Arc<ferrosa_schema::Schema>,
    username: String,
    password: String,
    task_pool: TaskPool,
) -> ferrosa_schema::Result<ferrosa_schema::AuthContext> {
    authenticate_off_runtime_observed(schema, username, password, task_pool, || {}).await
}

async fn authenticate_off_runtime_observed<F>(
    schema: Arc<ferrosa_schema::Schema>,
    username: String,
    password: String,
    task_pool: TaskPool,
    on_blocking_start: F,
) -> ferrosa_schema::Result<ferrosa_schema::AuthContext>
where
    F: FnOnce() + Send + 'static,
{
    task_pool
        .spawn_blocking(move || {
            on_blocking_start();
            schema.authenticate(&username, &password)
        })
        .await
        .await
        .unwrap_or_else(|join_error| {
            // The blocking auth job did not finish (panicked or was dropped).
            // The client sees bad credentials; the cause is logged here.
            tracing::error!(error = ?join_error, "authentication job failed to complete");
            Err(ferrosa_schema::SchemaError::authentication_failed())
        })
}

/// Connection phase state machine (M7).
#[derive(Debug)]
enum ConnectionPhase {
    /// Initial phase — only STARTUP and OPTIONS are allowed.
    AwaitingStartup,
    /// After STARTUP when auth is enabled — only AUTH_RESPONSE is allowed.
    Authenticating { attempts: u32 },
    /// After successful auth (or STARTUP with auth disabled) — queries allowed.
    Ready,
}

/// Per-connection settings committed by a successful STARTUP. Compression is
/// installed on the codec after READY; overload policy remains fixed for the
/// connection. Pausing reads is the default; clients can opt into rejection.
#[derive(Debug, Default)]
struct NegotiatedOptions {
    cancel_reads: bool,
    native_vector_metadata: bool,
    pending_compression: Option<Compression>,
    throw_on_overload: bool,
}

tokio::task_local! {
    // Scoped to a single request, including concurrent EXECUTE requests.
    // Internal callers and old clients default to blob compatibility.
    pub(crate) static NATIVE_VECTOR_METADATA: bool;
}

/// RAII guard that deregisters a connection from the tracker on drop.
///
/// This ensures the connection is always removed from the tracker, even if
/// the handler panics or returns early due to an error.
pub(crate) struct ConnectionGuard {
    tracker: Arc<ConnectionTracker>,
    peer: SocketAddr,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.tracker.deregister(&self.peer);
    }
}

/// Deletes the result cursors a connection parked when the connection ends.
/// The owner key is the peer address, which `RequestContext::client_address`
/// carries into the router.
pub(crate) struct ResultCursorOwnerGuard {
    registry: Arc<crate::result_cursor::ResultCursorRegistry>,
    owner: String,
}

impl Drop for ResultCursorOwnerGuard {
    fn drop(&mut self) {
        self.registry.close_owner(&self.owner);
    }
}

/// Handle a single CQL connection.
///
/// This function owns the TCP connection and processes frames until the client
/// disconnects, an error occurs, or the idle timeout fires.
///
/// In-flight request limiting: a semaphore bounds the number of concurrent
/// requests being processed. At capacity, the default is to stop polling socket
/// input while still draining responses. STARTUP THROW_ON_OVERLOAD=1 (or true)
/// opts into ERROR(Overloaded) without consuming a permit.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn handle_connection<S>(
    stream: S,
    peer: SocketAddr,
    max_frame_size: u32,
    max_in_flight: usize,
    auth_disabled: bool,
    state: Arc<SharedState>,
    mut ip_slot: Option<crate::server::IpSlotGuard>,
    task_pool: TaskPool,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    debug!("new connection from {peer}");

    // Register this connection with the tracker and create a drop guard.
    state.connection_tracker.register(
        peer,
        ConnectionInfo {
            peer_address: peer.ip().to_string(),
            peer_port: peer.port(),
            state: "startup".to_owned(),
            username: None,
            connected_at: Instant::now(),
            requests_served: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
            protocol_version: 5,
        },
    );
    let _guard = ConnectionGuard {
        tracker: state.connection_tracker.clone(),
        peer,
    };
    // Result cursors this connection parks are deleted when it closes,
    // however it closes: nothing will ask for their next pages.
    let _cursor_guard = ResultCursorOwnerGuard {
        registry: state.result_cursors.clone(),
        owner: peer.to_string(),
    };

    let codec = CqlCodec::new(max_frame_size);
    let mut framed = Framed::new(stream, codec);
    // See `MAX_COALESCED_RESPONSE_BYTES`: the write buffer is flushed by the
    // response batch below, or by `Framed` itself at this size.
    framed.set_backpressure_boundary(crate::tunables::cql_tunables().write_batch_max_bytes);
    let mut phase = ConnectionPhase::AwaitingStartup;
    let mut auth_context: Option<Arc<AuthContext>> = None;
    let mut current_keyspace: Option<String> = None;
    let mut subscription_state = SubscriptionState::new(8);
    // Per-connection BEGIN/COMMIT transaction buffer (shared across this
    // connection's concurrent in-flight requests; transactions are serialized).
    let conn_txn = std::sync::Arc::new(ConnTxnShim::from_env());
    let mut negotiated = NegotiatedOptions::default();
    let connection_cancel = CancellationToken::new();
    let _disconnect = connection_cancel.clone().drop_guard();
    let mut reads = std::collections::HashMap::<i16, CancellationToken>::new();
    let mut client_protocol_version: u8 = 4; // default; updated from STARTUP frame
    let mut response_version: u8 = VERSION_RESPONSE; // default v4 until negotiated

    let (sub_tx, mut sub_rx) = tokio::sync::mpsc::channel::<crate::subscribe::SubscriptionPush>(64);
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel::<CqlFrame>(64);
    let mut event_forwarder_cancel: Option<CancellationToken> = None;

    // In-flight request limiter: bounds concurrent requests on this connection.
    // `Arc<Semaphore>` so spawned per-request tasks can hold owned permits;
    // see the `dispatch_concurrent` path below.
    let in_flight = Arc::new(tokio::sync::Semaphore::new(max_in_flight));

    // Channel for responses produced by spawned request handlers (Query /
    // Execute / Batch) back to this main loop, which owns `framed`. Without
    // this, every request had to be fully processed before the loop could
    // even read the next frame — turning CQL's stream-id-multiplexed protocol
    // into a strictly-serial one-at-a-time channel and capping throughput
    // at `1 / per_request_latency` per connection regardless of how many
    // in-flight permits we advertised.
    // Allocate only on observed concurrency. Each idle worker was returned by
    // a response under an admission permit, so the pool cannot exceed the cap.
    let mut idle_workers = Vec::new();
    let (resp_tx, mut resp_rx) =
        tokio::sync::mpsc::channel::<SpawnedResponse>(max_in_flight.max(64));

    loop {
        // Use select to handle client frames, subscription pushes, and
        // responses from spawned request handlers.
        //
        // Do not use a biased select here. Under sustained EXECUTE load the
        // response channel can remain continuously ready; always preferring it
        // starves reads of new client frames, including PREPARE cache misses
        // that drivers issue during workload ramp-up.
        // Only this loop acquires request permits. Disabling input before
        // polling the codec prevents an extra request or waiting handler from
        // being materialized at capacity. Response/event handling stays live:
        // responses own the permits that release this pause.
        // Negotiated cancellation needs the reader even at capacity.
        // Like THROW_ON_OVERLOAD, reject excess work without queuing it.
        let can_read_input = !matches!(phase, ConnectionPhase::Ready)
            || negotiated.cancel_reads
            || negotiated.throw_on_overload
            || in_flight.available_permits() > 0;
        let frame_or_push = tokio::select! {
            Some(resp) = resp_rx.recv() => FrameOrPush::Response(resp),
            // A cancelled/panicked handler can return its permit without
            // sending a response. This stack-owned waiter makes that release
            // wake the reader too; it never reserves a waiting request.
            capacity = in_flight.acquire(), if !can_read_input => {
                match capacity {
                    Ok(permit) => {
                        drop(permit);
                        FrameOrPush::CapacityAvailable
                    }
                    Err(_) => break,
                }
            }
            // M11: idle timeout — drop connection if no frame arrives within IDLE_TIMEOUT.
            result = timeout(IDLE_TIMEOUT, framed.next()), if can_read_input => {
                match result.map(|next| next.map(|decoded| decoded.map_err(CqlError::into_kind))) {
                    Ok(Some(Ok(frame))) => FrameOrPush::ClientFrame(frame),
                    Ok(Some(Err(crate::error::CqlErrorKind::ProtocolVersionMismatch { requested, supported }))) => {
                        warn!(
                            "protocol version mismatch from {peer}: \
                             requested v{requested}, max supported v{supported}"
                        );
                        // Send an ERROR response using v4 framing so the
                        // driver knows to fall back to a lower version.
                        let err = CqlError::from(crate::error::CqlErrorKind::ProtocolVersionMismatch { requested, supported });
                        let body = err.encode_body();
                        let resp = CqlFrame {
                            header: FrameHeader {
                                version: response_version,
                                flags: 0,
                                stream_id: 0,
                                opcode: Opcode::Error,
                                length: body.len() as u32,
                            },
                            body: body.freeze(),
                        };
                        if let Err(e) = framed.send(resp).await {
                            debug!("could not send the version-mismatch error to {peer}: {e}");
                        }
                        break;
                    }
                    Ok(Some(Err(e))) => {
                        warn!("frame decode error from {peer}: {e}");
                        break;
                    }
                    Ok(None) => {
                        debug!("connection from {peer} closed (EOF)");
                        break;
                    }
                    Err(_) => {
                        debug!("idle timeout for {peer}, closing connection");
                        break;
                    }
                }
            }
            Some(push) = sub_rx.recv() => {
                FrameOrPush::SubscriptionPush(push)
            }
            Some(frame) = event_rx.recv() => {
                FrameOrPush::Event(frame)
            }
        };

        match frame_or_push {
            FrameOrPush::CapacityAvailable => continue,
            FrameOrPush::Response(first) => {
                // Encode this response and every response already queued
                // behind it, then flush once: responses that are ready
                // together share one socket write. `try_recv` never waits, so
                // a lone response is flushed at once. Responses keep their
                // queue order. See `MAX_COALESCED_RESPONSES` and
                // `COALESCE_YIELDS`.
                let tunables = crate::tunables::cql_tunables();
                let mut keep_open = true;
                let mut batched = 0usize;
                let mut steps_left = tunables.write_batch_yields;
                let mut steps_taken = 0usize;
                let mut next = Some(first);
                loop {
                    while let Some(resp) = next.take() {
                        reads.remove(&resp.stream_id);
                        idle_workers.push(resp.worker);
                        // Apply any keyspace mutation that the spawned handler
                        // observed (e.g. a `USE` statement). Mutations land here in
                        // spawn-completion order, not request-arrival order — same
                        // semantics as Cassandra under concurrent USE issuance.
                        if let Some(ks) = resp.keyspace_after {
                            current_keyspace = ks;
                        }
                        if resp.bump_request_counter {
                            state.connection_tracker.increment_requests(&peer);
                        }
                        keep_open = apply_handle_result(
                            resp.result,
                            resp.stream_id,
                            resp.response_version,
                            &mut framed,
                            &state,
                            peer,
                            &auth_context,
                            &current_keyspace,
                            &sub_tx,
                            &mut subscription_state,
                        )
                        .await;
                        batched += 1;
                        if !keep_open || batched >= tunables.write_batch_max_responses {
                            break;
                        }
                        // `Err` is not a failure: `Empty` means nothing else is
                        // ready. The channel cannot disconnect while this loop
                        // holds `resp_tx`.
                        next = resp_rx.try_recv().ok();
                    }
                    // Nothing else is queued. If other requests on this
                    // connection are still in flight, let the tasks queued on
                    // this worker run once and take what they produced; see
                    // `COALESCE_YIELDS`. Consumed responses have released their
                    // permits, so a lone request never steps aside.
                    let others_in_flight = in_flight.available_permits() < max_in_flight;
                    if !keep_open
                        || batched >= tunables.write_batch_max_responses
                        || steps_left == 0
                        || !others_in_flight
                    {
                        break;
                    }
                    steps_left -= 1;
                    steps_taken += 1;
                    StepAside(false).await;
                    next = resp_rx.try_recv().ok();
                    if next.is_none() {
                        break;
                    }
                }
                crate::request_metrics::record_response_flush(batched, steps_taken);
                // The loop does not read another request until this returns,
                // so a client that stops reading still stops the reader.
                if let Err(e) = framed.flush().await {
                    debug!("response write to {peer} failed, closing connection: {e}");
                    break;
                }
                if !keep_open {
                    break;
                }
            }
            FrameOrPush::SubscriptionPush(push) => {
                // Send streaming result frame from a subscription task.
                let frame = CqlFrame {
                    header: FrameHeader::streaming_response(push.stream_id, Opcode::Result),
                    body: push.body,
                };
                if framed.send(frame).await.is_err() {
                    break;
                }
            }
            FrameOrPush::Event(frame) => {
                if framed.send(frame).await.is_err() {
                    break;
                }
            }
            FrameOrPush::ClientFrame(maybe_frame) => {
                let stream_id = maybe_frame.header.stream_id;
                // Negotiated one-way OPTIONS extension. The original request
                // still returns its terminal response and releases its permit.
                if negotiated.cancel_reads
                    && matches!(phase, ConnectionPhase::Ready)
                    && stream_id == -2
                    && maybe_frame.header.opcode == Opcode::Options
                    && maybe_frame.body.len() == 2
                {
                    if let Some(token) = reads.get(&i16::from_be_bytes([
                        maybe_frame.body[0],
                        maybe_frame.body[1],
                    ])) {
                        token.cancel();
                    }
                    continue;
                }

                if matches!(phase, ConnectionPhase::Ready) {
                    if let Some(err) = consensus_gate_error(
                        state.mode_controller.consensus_is_healthy(),
                        maybe_frame.header.opcode,
                    ) {
                        // Same accounting as the in-flight-limit arm: a refusal
                        // is a finished request with a failed outcome.
                        note_shed_request(maybe_frame.header.opcode, peer);
                        let frame = CqlFrame {
                            header: FrameHeader {
                                version: response_version,
                                flags: 0,
                                stream_id,
                                opcode: Opcode::Error,
                                length: 0,
                            },
                            body: err.encode_body().freeze(),
                        };
                        if framed.send(frame).await.is_err() {
                            break;
                        }
                        continue;
                    }
                }

                // Check in-flight limit for request opcodes.
                // The permit lifetime is tied to the request: held inline
                // (in `_permit`) for the rare opcodes still handled inline,
                // and *moved into the spawned task* for Ready-phase requests
                // via the concurrent dispatch path.
                let is_request = is_request_opcode(maybe_frame.header.opcode);
                let acquired_permit: Option<tokio::sync::OwnedSemaphorePermit> = if is_request {
                    match in_flight.clone().try_acquire_owned() {
                        Ok(permit) => Some(permit),
                        Err(_) => {
                            note_shed_request(maybe_frame.header.opcode, peer);
                            let err = CqlError::Overloaded("request backpressure".into());
                            let body = err.encode_body().freeze();
                            let frame = CqlFrame {
                                header: FrameHeader {
                                    version: response_version,
                                    flags: 0,
                                    stream_id,
                                    opcode: Opcode::Error,
                                    length: 0,
                                },
                                body,
                            };
                            if framed.send(frame).await.is_err() {
                                break;
                            }
                            continue;
                        }
                    }
                } else {
                    None
                };

                // Track the client's protocol version from the STARTUP frame.
                if matches!(phase, ConnectionPhase::AwaitingStartup) {
                    client_protocol_version = maybe_frame.header.version;
                    response_version = client_protocol_version | 0x80;
                }
                let was_awaiting_startup = matches!(phase, ConnectionPhase::AwaitingStartup);
                let was_ready = matches!(phase, ConnectionPhase::Ready);

                // Start the schema-event forwarder as soon as the client registers
                // for events on a Ready connection. This is independent of whether
                // REGISTER is handled inline or concurrently; we do it here because
                // REGISTER is an inline opcode and we have the negotiated response
                // version available.
                if maybe_frame.header.opcode == Opcode::Register && event_forwarder_cancel.is_none()
                {
                    let cancel = CancellationToken::new();
                    debug!("starting schema event forwarder for {peer}");
                    spawn_schema_event_forwarder(
                        state.clone(),
                        event_tx.clone(),
                        response_version,
                        cancel.clone(),
                    );
                    event_forwarder_cancel = Some(cancel);
                }

                // Concurrent dispatch path: in `Ready` phase, run common
                // request opcodes on spawned tasks so the main loop can
                // immediately read the next frame. This is what turns a
                // per-connection serial channel into a real stream-id-
                // multiplexed one (matching CQL native protocol semantics).
                // Keep ordered QUERY (notably USE and transaction control)
                // inline. Only independent SELECTs need a concurrent reader.
                let select = negotiated.cancel_reads
                    && maybe_frame.header.opcode == Opcode::Query
                    && !conn_txn.active()
                    && starts_select(&maybe_frame.body);
                if was_ready && (select || dispatches_concurrently(maybe_frame.header.opcode)) {
                    let permit = acquired_permit.expect("permit acquired above for request opcode");
                    let read_cancel = (negotiated.cancel_reads
                        && (select || maybe_frame.header.opcode == Opcode::Execute))
                        .then(|| {
                            let token = connection_cancel.child_token();
                            reads.insert(stream_id, token.clone());
                            token
                        });
                    let request = ConcurrentRequest {
                        read_cancel,
                        opcode: maybe_frame.header.opcode,
                        stream_id,
                        proto_version: client_protocol_version,
                        // Snapshot the negotiated response version for the task.
                        response_version,
                        body: maybe_frame.body.clone(),
                        state: state.clone(),
                        resp_tx: resp_tx.clone(),
                        keyspace: current_keyspace.clone(),
                        auth_context: auth_context.clone(),
                        peer,
                        conn_txn: conn_txn.clone(),
                        permit,
                    };
                    if let Some(worker) = idle_workers.pop() {
                        worker.dispatch(request);
                        continue;
                    }
                    let request = concurrent_request(request);
                    if negotiated.native_vector_metadata {
                        task_pool.spawn(NATIVE_VECTOR_METADATA.scope(true, request));
                    } else {
                        task_pool.spawn(request);
                    }
                    continue;
                }

                // Inline path: handshake phases and rare Ready opcodes
                // (Prepare, Register, Options). Keeps mutable connection
                // state (`phase`, `auth_context`, `negotiated`)
                // owned by the main loop.
                let _permit = acquired_permit;

                debug!(
                    "received {:?} from {peer} stream={} phase={:?}",
                    maybe_frame.header.opcode, stream_id, phase
                );

                let request_span = cql_request_span(maybe_frame.header.opcode, peer);

                // Time data requests on this path (QUERY runs here; handshake and
                // control opcodes have no kind and are not counted).
                let request_timer =
                    RequestKind::from_opcode(maybe_frame.header.opcode).map(request_metrics::start);
                let handled = NATIVE_VECTOR_METADATA
                    .scope(negotiated.native_vector_metadata, async {
                        handle_frame(
                            &mut phase,
                            &mut auth_context,
                            &mut current_keyspace,
                            &state,
                            auth_disabled,
                            &maybe_frame,
                            &mut negotiated,
                            peer,
                            task_pool.clone(),
                            &conn_txn,
                        )
                        .await
                    })
                    .instrument(request_span)
                    .await;
                if let Some(timer) = request_timer {
                    timer.finish(request_outcome(&handled));
                }
                match handled {
                    HandleResult::Reply(opcode, body) => {
                        debug!(
                            "replying {:?} to {peer} stream={} phase={:?}",
                            opcode, stream_id, phase
                        );
                        if was_awaiting_startup
                            && matches!(phase, ConnectionPhase::Authenticating { .. })
                        {
                            state
                                .connection_tracker
                                .update_state(&peer, "authenticating");
                        } else if !was_ready && matches!(phase, ConnectionPhase::Ready) {
                            state.connection_tracker.update_state(&peer, "ready");
                            if let Some(ctx) = auth_context.as_ref() {
                                state.connection_tracker.update_username(&peer, &ctx.role);
                            }
                            // F3: drop the per-IP rate-limit slot the instant
                            // the connection reaches Ready. The per-IP cap is a
                            // defence against unauthenticated connection storms;
                            // once a client has completed the handshake (and auth,
                            // if enabled), it should not be counted toward that
                            // cap — otherwise a burst from one IP holds slots
                            // for the full IDLE_TIMEOUT even after all clients
                            // succeed, rejecting legitimate follow-up traffic.
                            ip_slot.take();
                        }
                        if was_ready {
                            state.connection_tracker.increment_requests(&peer);
                        }

                        let body_bytes = body.freeze();
                        if opcode == Opcode::Error {
                            log_error_reply_body(
                                "inline-reply",
                                peer,
                                stream_id,
                                response_version,
                                &body_bytes,
                            );
                        }
                        let frame = CqlFrame {
                            header: FrameHeader {
                                version: response_version,
                                flags: 0,
                                stream_id,
                                opcode,
                                length: 0,
                            },
                            body: body_bytes.clone(),
                        };
                        if framed.send(frame).await.is_err() {
                            break;
                        }

                        // V5 framing begins immediately after the response to
                        // STARTUP: READY when auth is disabled, AUTHENTICATE
                        // when auth is enabled. AUTH_RESPONSE and AUTH_SUCCESS
                        // therefore already travel inside checksummed frames.
                        if matches!(
                            opcode,
                            Opcode::Ready | Opcode::Authenticate | Opcode::AuthSuccess
                        ) {
                            if let Some(compression) = negotiated.pending_compression.take() {
                                debug!(
                                    "enabling {} compression for {peer}",
                                    compression.protocol_name()
                                );
                                framed.codec_mut().set_compression(compression);
                            }
                            // STARTUP and its direct response use legacy
                            // envelopes. Every later v5 message uses modern
                            // framing, including the authentication exchange.
                            if client_protocol_version == VERSION_REQUEST {
                                debug!("enabling v5 modern framing for {peer}");
                                framed.codec_mut().enable_v5_framing();
                            }
                        }
                    }
                    HandleResult::StartSubscription {
                        inner,
                        interval,
                        delta,
                        streams,
                    } => {
                        // Snapshot mode requires EVERY <interval>; event-driven CDC
                        // mode (ON LOCAL|COMMITTED) needs no interval.
                        let snapshot_interval = match streams {
                            crate::ast::SubscribeStreams::Cdc { .. } => None,
                            crate::ast::SubscribeStreams::Snapshot => match interval {
                                Some(d) => Some(d),
                                None => {
                                    let err = CqlError::Invalid(
                                        "SUBSCRIBE without EVERY not yet supported; \
                                         use SUBSCRIBE ... EVERY <interval>"
                                            .into(),
                                    );
                                    let body = err.encode_body().freeze();
                                    let frame = CqlFrame {
                                        header: FrameHeader {
                                            version: response_version,
                                            flags: 0,
                                            stream_id,
                                            opcode: Opcode::Error,
                                            length: 0,
                                        },
                                        body,
                                    };
                                    if framed.send(frame).await.is_err() {
                                        break;
                                    }
                                    continue;
                                }
                            },
                        };

                        // Create a cancellation token and register the subscription.
                        let cancel = tokio_util::sync::CancellationToken::new();
                        let handle = crate::subscribe::SubscriptionHandle {
                            stream_id: stream_id as u16,
                            cancel: cancel.clone(),
                        };
                        if let Err(msg) = subscription_state.add(handle) {
                            let err = CqlError::Invalid(msg.to_string());
                            let body = err.encode_body().freeze();
                            let frame = CqlFrame {
                                header: FrameHeader {
                                    version: response_version,
                                    flags: 0,
                                    stream_id,
                                    opcode: Opcode::Error,
                                    length: 0,
                                },
                                body,
                            };
                            if framed.send(frame).await.is_err() {
                                break;
                            }
                            continue;
                        }

                        // Send void ACK to confirm subscription.
                        let ack_body = crate::result::encode_void().freeze();
                        let frame = CqlFrame {
                            header: FrameHeader {
                                version: response_version,
                                flags: 0,
                                stream_id,
                                opcode: Opcode::Result,
                                length: 0,
                            },
                            body: ack_body,
                        };
                        if framed.send(frame).await.is_err() {
                            break;
                        }

                        // Build owned auth context for the subscription task.
                        let auth = auth_context.as_deref().cloned().unwrap_or(AuthContext {
                            role: "cassandra".to_string(),
                            is_superuser: true,
                            must_change_password: false,
                        });

                        match streams {
                            crate::ast::SubscribeStreams::Cdc { local, committed } => {
                                crate::subscribe::spawn_cdc_subscription(
                                    stream_id,
                                    state.clone(),
                                    auth,
                                    current_keyspace.clone(),
                                    *inner,
                                    sub_tx.clone(),
                                    cancel,
                                    local,
                                    committed,
                                    task_pool.clone(),
                                );
                            }
                            crate::ast::SubscribeStreams::Snapshot => {
                                crate::subscribe::spawn_subscription_poll(
                                    stream_id,
                                    snapshot_interval
                                        .expect("snapshot mode resolves an interval above"),
                                    state.clone(),
                                    auth,
                                    current_keyspace.clone(),
                                    *inner,
                                    sub_tx.clone(),
                                    cancel,
                                    delta,
                                    task_pool.clone(),
                                );
                            }
                        }

                        debug!("subscription started for {peer} stream={stream_id}");
                    }
                    HandleResult::CancelSubscription { stream_id: sub_id } => {
                        subscription_state.cancel(sub_id);
                        let body = crate::result::encode_void().freeze();
                        let frame = CqlFrame {
                            header: FrameHeader {
                                version: response_version,
                                flags: 0,
                                stream_id,
                                opcode: Opcode::Result,
                                length: 0,
                            },
                            body,
                        };
                        if framed.send(frame).await.is_err() {
                            break;
                        }
                    }
                    HandleResult::Close(opcode, body) => {
                        let body_bytes = body.freeze();
                        let frame = CqlFrame {
                            header: FrameHeader {
                                version: response_version,
                                flags: 0,
                                stream_id,
                                opcode,
                                length: 0,
                            },
                            body: body_bytes,
                        };
                        if let Err(e) = framed.send(frame).await {
                            debug!("could not send the closing frame to {peer}: {e}");
                        }
                        break;
                    }
                    HandleResult::CloseNow => {
                        break;
                    }
                }
            }
        }
    }

    // Cancel all active subscriptions and schema event forwarding on disconnect.
    subscription_state.cancel_all();
    if let Some(cancel) = event_forwarder_cancel {
        cancel.cancel();
    }

    debug!("connection handler for {peer} finished");
}

fn is_request_opcode(opcode: Opcode) -> bool {
    matches!(
        opcode,
        Opcode::Query | Opcode::Prepare | Opcode::Execute | Opcode::Batch
    )
}

fn dispatches_concurrently(opcode: Opcode) -> bool {
    matches!(opcode, Opcode::Prepare | Opcode::Execute | Opcode::Batch)
}

/// Apply a `HandleResult` from a spawned post-Ready handler to the
/// connection's outbound side: writes the appropriate frame on `framed`,
/// kicks off / cancels subscriptions if requested. Returns `false` if the
/// caller should break out of the connection loop (e.g. socket send
/// failure or `HandleResult::Close*`).
///
/// A plain `Reply` is only encoded into the write buffer. The caller must
/// flush `framed` after its batch of results; every other arm flushes
/// itself (and with it anything buffered before it).
///
/// Only handles cases reachable from `Query` / `Execute` / `Batch` —
/// handshake-driven codec changes (compression, v5-framing) stay on the
/// inline path because they only fire for `Opcode::Ready` /
/// `Opcode::AuthSuccess` and the inline match has the same logic.
#[allow(clippy::too_many_arguments)]
async fn apply_handle_result<S>(
    result: HandleResult,
    stream_id: i16,
    response_version: u8,
    framed: &mut Framed<S, CqlCodec>,
    state: &Arc<SharedState>,
    peer: SocketAddr,
    auth_context: &Option<Arc<AuthContext>>,
    current_keyspace: &Option<String>,
    sub_tx: &tokio::sync::mpsc::Sender<crate::subscribe::SubscriptionPush>,
    subscription_state: &mut SubscriptionState,
) -> bool
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    match result {
        HandleResult::Reply(opcode, body) => {
            let body = body.freeze();
            if opcode == Opcode::Error {
                log_error_reply_body("spawned-reply", peer, stream_id, response_version, &body);
            }
            let frame = CqlFrame {
                header: FrameHeader {
                    version: response_version,
                    flags: 0,
                    stream_id,
                    opcode,
                    length: 0,
                },
                body,
            };
            // Buffered, not flushed: the caller flushes once for the whole
            // batch of ready responses.
            match framed.feed(frame).await {
                Ok(()) => true,
                Err(e) => {
                    debug!("response write to {peer} failed, closing connection: {e}");
                    false
                }
            }
        }
        HandleResult::StartSubscription {
            inner,
            interval,
            delta,
            streams,
        } => {
            use crate::ast::SubscribeStreams;
            // Snapshot mode (no ON clause) requires EVERY <interval>; event-driven
            // CDC mode (ON LOCAL|COMMITTED) needs no interval.
            let snapshot_interval = match streams {
                SubscribeStreams::Cdc { .. } => None,
                SubscribeStreams::Snapshot => match interval {
                    Some(d) => Some(d),
                    None => {
                        let err = CqlError::Invalid(
                            "SUBSCRIBE without EVERY not yet supported; use SUBSCRIBE ... EVERY <interval>"
                                .into(),
                        );
                        let frame = CqlFrame {
                            header: FrameHeader {
                                version: response_version,
                                flags: 0,
                                stream_id,
                                opcode: Opcode::Error,
                                length: 0,
                            },
                            body: err.encode_body().freeze(),
                        };
                        return framed.send(frame).await.is_ok();
                    }
                },
            };
            let cancel = tokio_util::sync::CancellationToken::new();
            let handle = crate::subscribe::SubscriptionHandle {
                stream_id: stream_id as u16,
                cancel: cancel.clone(),
            };
            if let Err(msg) = subscription_state.add(handle) {
                let err = CqlError::Invalid(msg.to_string());
                let frame = CqlFrame {
                    header: FrameHeader {
                        version: response_version,
                        flags: 0,
                        stream_id,
                        opcode: Opcode::Error,
                        length: 0,
                    },
                    body: err.encode_body().freeze(),
                };
                return framed.send(frame).await.is_ok();
            }
            let ack_body = crate::result::encode_void().freeze();
            let frame = CqlFrame {
                header: FrameHeader {
                    version: response_version,
                    flags: 0,
                    stream_id,
                    opcode: Opcode::Result,
                    length: 0,
                },
                body: ack_body,
            };
            if framed.send(frame).await.is_err() {
                return false;
            }
            let auth = auth_context.as_deref().cloned().unwrap_or(AuthContext {
                role: "cassandra".to_string(),
                is_superuser: true,
                must_change_password: false,
            });
            match streams {
                SubscribeStreams::Cdc { local, committed } => {
                    crate::subscribe::spawn_cdc_subscription(
                        stream_id,
                        state.clone(),
                        auth,
                        current_keyspace.clone(),
                        *inner,
                        sub_tx.clone(),
                        cancel,
                        local,
                        committed,
                        TaskPool::current("cql-cdc-subscription"),
                    );
                }
                SubscribeStreams::Snapshot => {
                    crate::subscribe::spawn_subscription_poll(
                        stream_id,
                        snapshot_interval.expect("snapshot mode resolves an interval above"),
                        state.clone(),
                        auth,
                        current_keyspace.clone(),
                        *inner,
                        sub_tx.clone(),
                        cancel,
                        delta,
                        TaskPool::current("cql-subscription"),
                    );
                }
            }
            true
        }
        HandleResult::CancelSubscription { stream_id: sub_id } => {
            subscription_state.cancel(sub_id);
            let frame = CqlFrame {
                header: FrameHeader {
                    version: response_version,
                    flags: 0,
                    stream_id,
                    opcode: Opcode::Result,
                    length: 0,
                },
                body: crate::result::encode_void().freeze(),
            };
            framed.send(frame).await.is_ok()
        }
        HandleResult::Close(opcode, body) => {
            let frame = CqlFrame {
                header: FrameHeader {
                    version: response_version,
                    flags: 0,
                    stream_id,
                    opcode,
                    length: 0,
                },
                body: body.freeze(),
            };
            if let Err(e) = framed.send(frame).await {
                debug!("could not send the closing frame to {peer}: {e}");
            }
            false
        }
        HandleResult::CloseNow => false,
    }
}

/// Internal enum for the select! loop — either a client frame, a subscription
/// push, or a response from a spawned request handler.
enum FrameOrPush {
    CapacityAvailable,
    ClientFrame(CqlFrame),
    SubscriptionPush(crate::subscribe::SubscriptionPush),
    Event(CqlFrame),
    Response(SpawnedResponse),
}

/// Response produced by a spawned request handler, carrying back to the
/// main loop everything it needs to (1) update connection-local state and
/// (2) write the response frame.
pub(crate) struct SpawnedResponse {
    worker: IdleWorker,
    /// Stream id of the original request frame — echoed in the response
    /// so the client can correlate.
    stream_id: i16,
    /// Whatever the handler produced; the main loop matches on this just
    /// like the inline path.
    result: HandleResult,
    /// Response frame version (`0x84` for v4, `0x85` for v5). Captured at
    /// dispatch time because `client_protocol_version` is per-connection
    /// state owned by the main loop.
    response_version: u8,
    /// New keyspace value if the handler observed a `USE` statement.
    /// `None` means unchanged; `Some(x)` is the new value.
    keyspace_after: Option<Option<String>>,
    /// `true` for spawned post-Ready requests so the main loop bumps the
    /// per-connection request counter — matching the inline path's
    /// `was_ready` bookkeeping.
    bump_request_counter: bool,
    /// Held until the handler responds so the in-flight permit is only
    /// released after the response is buffered on the channel.
    _permit: tokio::sync::OwnedSemaphorePermit,
}

/// Everything one concurrently dispatched request (QUERY, PREPARE, EXECUTE,
/// BATCH on a Ready connection) takes from the connection loop.
pub(crate) struct ConcurrentRequest {
    read_cancel: Option<CancellationToken>,
    opcode: Opcode,
    stream_id: i16,
    proto_version: u8,
    response_version: u8,
    body: Bytes,
    state: Arc<SharedState>,
    resp_tx: tokio::sync::mpsc::Sender<SpawnedResponse>,
    keyspace: Option<String>,
    auth_context: Option<Arc<AuthContext>>,
    peer: SocketAddr,
    conn_txn: Arc<ConnTxnShim>,
    permit: tokio::sync::OwnedSemaphorePermit,
}

/// The only sender is carried back in the response. The connection can
/// therefore never enqueue a second request behind a slow one.
struct Mailbox {
    slot: crossbeam_queue::ArrayQueue<ConcurrentRequest>,
    ready: tokio::sync::Notify,
}

struct IdleWorker(Arc<Mailbox>);

impl IdleWorker {
    fn dispatch(self, request: ConcurrentRequest) {
        // Consuming the sole ticket wakes the worker through Drop. No other
        // sender exists until this request produces its own response.
        assert!(
            self.0.slot.push(request).is_ok(),
            "busy CQL worker returned twice"
        );
    }
}

impl Drop for IdleWorker {
    fn drop(&mut self) {
        // notify_one stores a permit even when the worker has not parked yet.
        // An empty slot means the response or idle connection was dropped.
        self.0.ready.notify_one();
    }
}

/// Each worker belongs to one connection and its negotiated protocol scope.
/// Keep request data, tracing and admission strictly inside one iteration.
pub(crate) async fn concurrent_request(mut request: ConcurrentRequest) {
    let inbox = Arc::new(Mailbox {
        slot: crossbeam_queue::ArrayQueue::new(1),
        ready: tokio::sync::Notify::new(),
    });
    loop {
        run_request(request, IdleWorker(Arc::clone(&inbox))).await;
        inbox.ready.notified().await;
        let Some(next) = inbox.slot.pop() else { return };
        request = next;
    }
}

#[cfg(test)]
thread_local! {
    // Installed only on the dedicated single-threaded coalescing test pool.
    pub(crate) static RESPONSE_QUEUED: std::cell::OnceCell<std::sync::mpsc::Sender<i16>> =
        const { std::cell::OnceCell::new() };
}

tokio::task_local! {
    static READ_CANCEL: Option<CancellationToken>;
}

fn starts_select(body: &[u8]) -> bool {
    let Some(prefix) = body.get(..4) else {
        return false;
    };
    let len = u32::from_be_bytes(prefix.try_into().unwrap()) as usize;
    body[4..]
        .get(..len)
        .and_then(|q| std::str::from_utf8(q).ok())
        .and_then(|q| q.split_whitespace().next())
        .is_some_and(|word| word.eq_ignore_ascii_case("SELECT"))
}

// Only race a parsed non-transactional SELECT. An EXECUTE can just as
// easily be a write, which must run to completion even after client loss.
async fn read_or_cancel<T>(
    read: bool,
    operation: impl std::future::Future<Output = T>,
) -> Result<T, CqlError> {
    if let Some(token) = read
        .then(|| READ_CANCEL.try_with(Clone::clone).ok().flatten())
        .flatten()
    {
        tokio::pin!(operation);
        tokio::select! {
            biased;
            _ = Box::pin(token.cancelled()) => Err(CqlError::ServerError("read cancelled".into())),
            result = operation => Ok(result),
        }
    } else {
        Ok(operation.await)
    }
}

async fn run_request(req: ConcurrentRequest, worker: IdleWorker) {
    let ConcurrentRequest {
        read_cancel,
        opcode,
        stream_id,
        proto_version,
        response_version,
        body,
        state,
        resp_tx,
        keyspace: ks_at_spawn,
        auth_context: mut auth_for_handler,
        peer,
        conn_txn,
        permit,
    } = req;
    let mut ks_for_handler = ks_at_spawn.clone();
    let request_span = cql_request_span(opcode, peer);
    // Dropped before `finish` (the task is aborted, the client goes away)
    // it records the request as cancelled.
    let request_timer = RequestKind::from_opcode(opcode).map(request_metrics::start);
    let result = READ_CANCEL
        .scope(read_cancel, async {
            match opcode {
                // QUERY and BATCH parse and route through the general router,
                // whose future is several KiB; boxed, they do not size the task
                // spawned for every EXECUTE (t_7cba4b23;
                // `spawned_request_task_stays_small`).
                Opcode::Query => {
                    Box::pin(handle_query(
                        &mut auth_for_handler,
                        &mut ks_for_handler,
                        &state,
                        &body,
                        peer,
                        proto_version,
                        &conn_txn,
                    ))
                    .await
                }
                Opcode::Prepare => {
                    handle_prepare(
                        &mut auth_for_handler,
                        &mut ks_for_handler,
                        &state,
                        &body,
                        proto_version,
                    )
                    .await
                }
                Opcode::Execute => {
                    handle_execute(
                        &mut auth_for_handler,
                        &mut ks_for_handler,
                        &state,
                        &body,
                        peer,
                        proto_version,
                        &conn_txn,
                    )
                    .await
                }
                Opcode::Batch => {
                    Box::pin(handle_batch(
                        &mut auth_for_handler,
                        &mut ks_for_handler,
                        &state,
                        &body,
                        peer,
                        proto_version,
                    ))
                    .await
                }
                _ => unreachable!("concurrent dispatch only entered for ready request opcodes"),
            }
        })
        .instrument(request_span)
        .await;
    if let Some(timer) = request_timer {
        timer.finish(request_outcome(&result));
    }
    let delivered = resp_tx
        .send(SpawnedResponse {
            worker,
            result,
            stream_id,
            response_version,
            keyspace_after: if ks_for_handler != ks_at_spawn {
                Some(ks_for_handler)
            } else {
                None
            },
            bump_request_counter: true,
            _permit: permit,
        })
        .await;
    #[cfg(test)]
    if delivered.is_ok() {
        RESPONSE_QUEUED.with(|probe| {
            if let Some(tx) = probe.get() {
                let _ = tx.send(stream_id);
            }
        });
    }
    if delivered.is_err() {
        // The connection loop has ended (client gone or a write failed);
        // the request ran, its response has nowhere to go.
        debug!(
            "response for stream {stream_id} dropped: \
                 connection from {peer} already closed"
        );
    }
}

/// Outcome of processing a single frame.
pub(crate) enum HandleResult {
    /// Send a response and continue reading.
    Reply(Opcode, BytesMut),
    /// Send a response and then close the connection.
    Close(Opcode, BytesMut),
    /// Close immediately without sending anything (reserved for future use).
    #[allow(dead_code)]
    CloseNow,
    /// Subscription accepted — send void ACK, then spawn the delivery task
    /// (snapshot poll, or an event-driven CDC subscriber per `streams`).
    StartSubscription {
        inner: Box<crate::ast::Statement>,
        interval: Option<Duration>,
        delta: bool,
        streams: crate::ast::SubscribeStreams,
    },
    /// Unsubscribe — cancel one or all subscriptions.
    CancelSubscription { stream_id: Option<u16> },
}

/// How a handled request ended, for the request metrics: a reply that carries an
/// ERROR opcode is an error, anything else answered the client.
fn request_outcome(result: &HandleResult) -> request_metrics::Outcome {
    match result {
        HandleResult::Reply(Opcode::Error, _) | HandleResult::Close(Opcode::Error, _) => {
            request_metrics::Outcome::Error
        }
        _ => request_metrics::Outcome::Ok,
    }
}

/// Dispatch a single frame based on the current connection phase.
#[allow(clippy::too_many_arguments)]
async fn handle_frame(
    phase: &mut ConnectionPhase,
    auth_context: &mut Option<Arc<AuthContext>>,
    current_keyspace: &mut Option<String>,
    state: &SharedState,
    auth_disabled: bool,
    frame: &CqlFrame,
    negotiated: &mut NegotiatedOptions,
    peer: SocketAddr,
    task_pool: TaskPool,
    conn_txn: &ConnTxnShim,
) -> HandleResult {
    match phase {
        ConnectionPhase::AwaitingStartup => match frame.header.opcode {
            Opcode::Startup => handle_startup(
                phase,
                auth_disabled,
                frame.header.version,
                &frame.body,
                negotiated,
            ),
            Opcode::Options => handle_options(),
            _ => {
                let err = CqlError::Protocol(format!(
                    "unexpected opcode {:?} before STARTUP",
                    frame.header.opcode
                ));
                HandleResult::Reply(Opcode::Error, err.encode_body())
            }
        },
        ConnectionPhase::Authenticating { .. } => match frame.header.opcode {
            Opcode::AuthResponse => {
                handle_auth_response(phase, auth_context, state, &frame.body, task_pool).await
            }
            _ => {
                // Any opcode other than AUTH_RESPONSE before authentication is
                // complete is an unauthorized access attempt — return 0x2100, not
                // a Protocol error (0x000A).  This matches the intent of the CQL
                // spec: the client is not authenticated, so they are unauthorized.
                let err = CqlError::Unauthorized(format!(
                    "authentication required before sending {:?}",
                    frame.header.opcode
                ));
                HandleResult::Reply(Opcode::Error, err.encode_body())
            }
        },
        ConnectionPhase::Ready => match frame.header.opcode {
            Opcode::Query => {
                handle_query(
                    auth_context,
                    current_keyspace,
                    state,
                    &frame.body,
                    peer,
                    frame.header.version,
                    conn_txn,
                )
                .await
            }
            Opcode::Prepare => {
                handle_prepare(
                    auth_context,
                    current_keyspace,
                    state,
                    &frame.body,
                    frame.header.version,
                )
                .await
            }
            Opcode::Execute => {
                handle_execute(
                    auth_context,
                    current_keyspace,
                    state,
                    &frame.body,
                    peer,
                    frame.header.version,
                    conn_txn,
                )
                .await
            }
            Opcode::Batch => {
                handle_batch(
                    auth_context,
                    current_keyspace,
                    state,
                    &frame.body,
                    peer,
                    frame.header.version,
                )
                .await
            }
            Opcode::Register => handle_register(),
            Opcode::Options => handle_options(),
            _ => {
                let err = CqlError::Protocol(format!(
                    "unexpected opcode {:?} in Ready phase",
                    frame.header.opcode
                ));
                HandleResult::Reply(Opcode::Error, err.encode_body())
            }
        },
    }
}

// ── STARTUP ─────────────────────────────────────────────────────────────

fn handle_startup(
    phase: &mut ConnectionPhase,
    auth_disabled: bool,
    protocol_version: u8,
    body: &Bytes,
    negotiated: &mut NegotiatedOptions,
) -> HandleResult {
    // Parse the string map from the STARTUP body.
    if body.len() < 2 {
        let err = CqlError::Protocol("STARTUP body too short".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    let mut cursor = &body[..];
    let n_pairs = cursor.get_u16() as usize;

    let mut cql_version: Option<String> = None;
    let mut compression_name: Option<String> = None;
    let mut scylla_rust = false;
    let mut supports_vector = false;
    let mut throw_on_overload = false;
    for _ in 0..n_pairs {
        if cursor.remaining() < 2 {
            let err = CqlError::Protocol("STARTUP body truncated".into());
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
        let key_len = cursor.get_u16() as usize;
        if cursor.remaining() < key_len {
            let err = CqlError::Protocol("STARTUP body truncated".into());
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
        let key = std::str::from_utf8(&cursor[..key_len]).unwrap_or("");
        cursor.advance(key_len);

        if cursor.remaining() < 2 {
            let err = CqlError::Protocol("STARTUP body truncated".into());
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
        let val_len = cursor.get_u16() as usize;
        if cursor.remaining() < val_len {
            let err = CqlError::Protocol("STARTUP body truncated".into());
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
        let val = std::str::from_utf8(&cursor[..val_len]).unwrap_or("");
        cursor.advance(val_len);

        match key {
            "FERROSA_CANCEL_READ" => negotiated.cancel_reads = val == "1",
            "DRIVER_NAME" => scylla_rust = val == "ScyllaDB Rust Driver",
            "DRIVER_VERSION" => {
                let mut parts = val.split('.');
                let mut number = || parts.next().and_then(|s| s.parse::<u32>().ok());
                supports_vector = matches!(
                    (number(), number(), number()),
                    (Some(1), Some(10..), Some(_)) | (Some(2..), Some(_), Some(_))
                );
            }
            "CQL_VERSION" => cql_version = Some(val.to_string()),
            "COMPRESSION" => compression_name = Some(val.to_string()),
            key if key.eq_ignore_ascii_case("THROW_ON_OVERLOAD") => {
                // Cassandra's canonical wire spelling is "1". Also accept
                // the explicit boolean spelling without allocating.
                throw_on_overload = val == "1" || val.eq_ignore_ascii_case("true");
            }
            _ => {} // Ignore unknown keys per CQL spec.
        }
    }

    if cql_version.is_none() {
        let err = CqlError::Protocol("STARTUP missing CQL_VERSION".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    debug!(
        "startup options: cql_version={:?} compression={:?} auth_disabled={}",
        cql_version, compression_name, auth_disabled
    );

    // Validate and store the requested compression algorithm.
    if let Some(name) = compression_name {
        match Compression::from_protocol_name(&name) {
            // v5 segments define LZ4 only, and the reference refuses Snappy
            // here (Cassandra `StartupMessage.execute`; native_protocol_v5.spec
            // §2.3.1). Nothing is committed: the phase stays AwaitingStartup.
            Some(Compression::Snappy) if protocol_version >= VERSION_REQUEST => {
                let err =
                    CqlError::Protocol("Snappy compression is not supported in protocol V5".into());
                return HandleResult::Reply(Opcode::Error, err.encode_body());
            }
            Some(algo) => negotiated.pending_compression = Some(algo),
            None => {
                let err = CqlError::Protocol(format!("unsupported compression algorithm: {name}"));
                return HandleResult::Reply(Opcode::Error, err.encode_body());
            }
        }
    }

    // Malformed/unsupported STARTUP attempts never commit the overload policy.
    negotiated.native_vector_metadata = scylla_rust && supports_vector;
    negotiated.throw_on_overload = throw_on_overload;
    if auth_disabled {
        *phase = ConnectionPhase::Ready;
        // Return READY (empty body).
        HandleResult::Reply(Opcode::Ready, BytesMut::new())
    } else {
        *phase = ConnectionPhase::Authenticating { attempts: 0 };
        // Return AUTHENTICATE with the authenticator class name.
        let body = BytesMut::from(&encode_authenticate_response()[..]);
        HandleResult::Reply(Opcode::Authenticate, body)
    }
}

// ── OPTIONS ──────────────────────────────────────────────────────────────

fn handle_options() -> HandleResult {
    // Encode a SUPPORTED string-multimap.
    // Format: [short n_keys]([short key_len][bytes key][short n_values]([short val_len][bytes val])*)*
    let mut body = BytesMut::new();
    body.put_u16(4); // 4 keys

    // CQL_VERSION
    let key = b"CQL_VERSION";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    body.put_u16(1); // 1 value
    let val = b"3.0.0";
    body.put_u16(val.len() as u16);
    body.put_slice(val);

    // COMPRESSION
    let key = b"COMPRESSION";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    body.put_u16(2); // 2 values
    let val1 = b"lz4";
    body.put_u16(val1.len() as u16);
    body.put_slice(val1);
    let val2 = b"snappy";
    body.put_u16(val2.len() as u16);
    body.put_slice(val2);

    // PROTOCOL_VERSIONS
    // Native protocol v3/v4/v5 are accepted. v5 modern framing is now
    // compatible with the DataStax Java driver / native-protocol library.
    let key = b"PROTOCOL_VERSIONS";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    body.put_u16(3); // 3 values: v3, v4, v5
    let val1 = b"3/v3";
    body.put_u16(val1.len() as u16);
    body.put_slice(val1);
    let val2 = b"4/v4";
    body.put_u16(val2.len() as u16);
    body.put_slice(val2);
    let val3 = b"5/v5";
    body.put_u16(val3.len() as u16);
    body.put_slice(val3);

    let key = b"FERROSA_CANCEL_READ";
    body.put_u16(key.len() as u16);
    body.put_slice(key);
    body.put_u16(1);
    body.put_u16(1);
    body.put_u8(b'1');
    HandleResult::Reply(Opcode::Supported, body)
}

// ── AUTH_RESPONSE ─────────────────────────────────────────────────────────

async fn handle_auth_response(
    phase: &mut ConnectionPhase,
    auth_context: &mut Option<Arc<AuthContext>>,
    state: &SharedState,
    body: &Bytes,
    task_pool: TaskPool,
) -> HandleResult {
    // Parse the SASL payload: [int length][bytes payload]
    if body.len() < 4 {
        let err = CqlError::Protocol("AUTH_RESPONSE body too short".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    let mut cursor = &body[..];
    let payload_len = cursor.get_i32();
    if payload_len < 0 || cursor.remaining() < payload_len as usize {
        let err = CqlError::bad_credentials();
        return increment_auth_attempts_and_reply(phase, err);
    }

    let payload = &cursor[..payload_len as usize];

    let (username, password) = match parse_sasl_plain(payload) {
        Ok(creds) => creds,
        Err(_) => {
            let err = CqlError::bad_credentials();
            return increment_auth_attempts_and_reply(phase, err);
        }
    };

    // Offload bcrypt to the blocking pool — see `authenticate_off_runtime`.
    let result = authenticate_off_runtime_on_pool(
        state.schema.clone(),
        username.to_string(),
        password.to_string(),
        task_pool,
    )
    .await;

    match result {
        Ok(ctx) => {
            *auth_context = Some(Arc::new(ctx));
            *phase = ConnectionPhase::Ready;
            let body = BytesMut::from(&encode_auth_success()[..]);
            HandleResult::Reply(Opcode::AuthSuccess, body)
        }
        Err(error) => increment_auth_attempts_and_reply(phase, login_refusal(&error)),
    }
}

/// The wire error for a refused login. A throttled role is reported as
/// throttled: folding it into "bad credentials" made a lockout look like a
/// wrong password, so an installer that had just set the right one reported
/// the ALTER as not applied (DT-101). Every other refusal stays "bad
/// credentials", which names neither the role's existence nor its hash.
fn login_refusal(error: &ferrosa_schema::SchemaError) -> CqlError {
    match error.kind() {
        ferrosa_schema::error::SchemaErrorKind::AuthenticationThrottled => {
            CqlError::authentication_throttled()
        }
        _ => CqlError::bad_credentials(),
    }
}

/// Increment auth attempts, and close connection if MAX_AUTH_ATTEMPTS reached.
fn increment_auth_attempts_and_reply(phase: &mut ConnectionPhase, err: CqlError) -> HandleResult {
    if let ConnectionPhase::Authenticating { attempts } = phase {
        *attempts += 1;
        if *attempts >= MAX_AUTH_ATTEMPTS {
            return HandleResult::Close(Opcode::Error, err.encode_body());
        }
    }
    HandleResult::Reply(Opcode::Error, err.encode_body())
}

/// Redact password literals from a CQL string before it is placed in a log
/// line or error message (threat-model T5: keep `PASSWORD`/`HASHED PASSWORD`
/// secrets out of logs). Replaces the single-quoted string literal that follows
/// a `PASSWORD` keyword — covering `PASSWORD = '…'`, `PASSWORD '…'`, and
/// `HASHED PASSWORD …` — with `'<redacted>'`. Handles `''`-escaped quotes and
/// is a no-op for queries without a password.
fn redact_cql_secrets(query: &str) -> String {
    let mut out = String::with_capacity(query.len());
    let mut rest = query;
    while !rest.is_empty() {
        let at_word_boundary = out
            .chars()
            .last()
            .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
        let is_password_kw = rest.len() >= 8
            && rest[..8].eq_ignore_ascii_case("password")
            && rest[8..]
                .chars()
                .next()
                .is_none_or(|c| !(c.is_ascii_alphanumeric() || c == '_'));
        if at_word_boundary && is_password_kw {
            out.push_str(&rest[..8]);
            rest = &rest[8..];
            // Copy surrounding whitespace and an optional '='.
            while let Some(c) = rest.chars().next().filter(|c| c.is_whitespace()) {
                out.push(c);
                rest = &rest[c.len_utf8()..];
            }
            if let Some(stripped) = rest.strip_prefix('=') {
                out.push('=');
                rest = stripped;
                while let Some(c) = rest.chars().next().filter(|c| c.is_whitespace()) {
                    out.push(c);
                    rest = &rest[c.len_utf8()..];
                }
            }
            // Redact a following single-quoted literal (handle '' escapes).
            if rest.starts_with('\'') {
                let b = rest.as_bytes();
                let mut j = 1;
                while j < b.len() {
                    if b[j] == b'\'' {
                        if j + 1 < b.len() && b[j + 1] == b'\'' {
                            j += 2;
                            continue;
                        }
                        j += 1;
                        break;
                    }
                    j += 1;
                }
                out.push_str("'<redacted>'");
                rest = &rest[j..];
            }
        } else {
            let c = rest.chars().next().unwrap();
            out.push(c);
            rest = &rest[c.len_utf8()..];
        }
    }
    out
}

// ── QUERY ────────────────────────────────────────────────────────────────

/// Fast, lock-free view of a connection's compat-shim transaction.
///
/// The compat shim binds a bare `BEGIN` (which returns an id) to the
/// connection so a later bare `COMMIT`/`ROLLBACK` resolves to it. The
/// overwhelming majority of connections never open one, yet the per-statement
/// path used to take an async mutex just to read the slot. `active` publishes
/// that fact with a single atomic load so the mutex is only touched when a
/// transaction is actually in flight (or for transaction-control statements).
struct ConnTxnShim {
    inner: tokio::sync::Mutex<Option<crate::txn_registry::CqlTxnId>>,
    active: AtomicBool,
    /// When false the fast path is disabled and every statement takes the
    /// mutex — the escape hatch below.
    fast: bool,
}

impl ConnTxnShim {
    /// `FERROSA_CQL_TXN_SHIM_FASTPATH=0|false|off|no` forces the always-lock
    /// behaviour; anything else (including unset) keeps the lock-free fast
    /// path. The switch changes no semantics, only whether the atomic hint is
    /// consulted.
    fn from_env() -> Self {
        let fast = std::env::var("FERROSA_CQL_TXN_SHIM_FASTPATH")
            .map(|v| !matches!(v.trim(), "0" | "false" | "off" | "no"))
            .unwrap_or(true);
        Self {
            inner: tokio::sync::Mutex::new(None),
            active: AtomicBool::new(false),
            fast,
        }
    }

    /// Whether a shim transaction may be open. Lock-free on the fast path.
    fn active(&self) -> bool {
        !self.fast || self.active.load(Ordering::Acquire)
    }

    /// Acquire the underlying slot. The caller MUST call [`refresh`] with the
    /// guard once it has finished mutating it, because the mirror cannot be
    /// updated here (the value can change between acquire and release).
    ///
    /// [`refresh`]: ConnTxnShim::refresh
    async fn lock(&self) -> tokio::sync::MutexGuard<'_, Option<crate::txn_registry::CqlTxnId>> {
        self.inner.lock().await
    }

    /// Publish the post-mutation state of the slot into the lock-free mirror.
    fn refresh(&self, shim: &Option<crate::txn_registry::CqlTxnId>) {
        self.active.store(shim.is_some(), Ordering::Release);
    }
}

/// Transaction control that `route_transactional` must see even when no shim
/// transaction is open. Anything else with no open shim resolves to `None`.
fn is_txn_control_stmt(stmt: &Statement) -> bool {
    matches!(
        stmt,
        Statement::BeginTransaction { .. }
            | Statement::TransactionBlock { .. }
            | Statement::Commit { .. }
            | Statement::Rollback { .. }
            | Statement::InTransaction { .. }
    )
}

async fn handle_query(
    auth_context: &mut Option<Arc<AuthContext>>,
    current_keyspace: &mut Option<String>,
    state: &SharedState,
    body: &Bytes,
    peer: SocketAddr,
    protocol_version: u8,
    conn_txn: &ConnTxnShim,
) -> HandleResult {
    // Parse the query string: [int length][bytes query][short consistency][byte flags]...
    if body.len() < 4 {
        let err = CqlError::Protocol("QUERY body too short".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    let mut cursor = &body[..];
    let query_len = cursor.get_i32();
    if query_len < 0 || cursor.remaining() < query_len as usize {
        let err = CqlError::Protocol("QUERY body truncated".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }
    let query_bytes = &cursor[..query_len as usize];
    let query = match std::str::from_utf8(query_bytes) {
        Ok(q) => q,
        Err(e) => {
            let err = CqlError::Protocol(format!("QUERY: invalid UTF-8: {e}"));
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
    };
    cursor.advance(query_len as usize);

    // Parse consistency level from protocol frame: [short consistency]
    let cl = if cursor.remaining() >= 2 {
        let wire_cl = cursor.get_u16();
        ferrosa_cluster::consistency::ConsistencyLevel::from_wire(wire_cl)
            .unwrap_or(ferrosa_cluster::consistency::ConsistencyLevel::One)
    } else {
        ferrosa_cluster::consistency::ConsistencyLevel::One
    };

    // Parse the CQL statement. Disabled by default => a straight `parser::parse`
    // with zero cache machinery. When the transparent param cache is enabled, a
    // repeated inline-literal INSERT shape resolves to a cached skeleton +
    // decoded values instead of a full lex+parse (see `param_cache`); both arms
    // produce `stmt` (or a fast-path early return) and share the flow below.
    let mut stmt = match &state.param_cache {
        None => match parser::parse(query) {
            Ok(s) => s,
            Err(e) => return HandleResult::Reply(Opcode::Error, e.encode_body()),
        },
        // Cache HIT on a verified INSERT. When the frame carries no query-
        // parameters (pure inline literals — no bound values, no paging) AND the
        // connection is not mid-transaction, execute through the router's
        // BORROWED fast-insert path with the decoded values — no owned Statement
        // materialization, no clone but an Arc refcount. This is the same path a
        // prepared EXECUTE takes. Any other case falls back to materializing the
        // full statement and continuing the normal flow (bound-terms, txn,
        // route) below, so semantics never change.
        Some(cache) => match cache.resolve(query, parser::parse).0 {
            crate::param_cache::Resolved::FastInsert { skeleton, values } => {
                let eligible = cursor.remaining() == 0 && !conn_txn.active();
                if eligible {
                    let ctx = build_request_context(
                        auth_context,
                        current_keyspace,
                        cl,
                        peer,
                        protocol_version,
                        crate::paging::PagingParams::default(),
                    );
                    if let Some(result) =
                        crate::router::route_prepared_insert_fast(state, &ctx, &skeleton, &values)
                            .await
                    {
                        return match result {
                            Ok(RouteResult::Result(body)) => {
                                HandleResult::Reply(Opcode::Result, body)
                            }
                            Ok(_) => {
                                HandleResult::Reply(Opcode::Result, crate::result::encode_void())
                            }
                            Err(e) => HandleResult::Reply(Opcode::Error, e.encode_body()),
                        };
                    }
                }
                // Fast path unavailable or the router declined (e.g. IF NOT
                // EXISTS / LWT): materialize the full INSERT and continue below.
                let mut ins = (*skeleton).clone();
                ins.values = values;
                crate::ast::Statement::Insert(ins)
            }
            crate::param_cache::Resolved::Full(boxed) => match *boxed {
                Ok(s) => s,
                Err(e) => return HandleResult::Reply(Opcode::Error, e.encode_body()),
            },
        },
    };

    // Parse the QUERY frame's <query_parameters> section: bound values AND the
    // pagination controls (page_size / paging_state). cdrs-tokio sends
    // query_with_values which includes values in the QUERY frame alongside bind
    // markers in the query text; the python/gocql drivers send fetch_size +
    // paging_state here for a paged SELECT. t_a0f922a3 (LIVE): this section used
    // to decode ONLY values and drop page_size/paging_state, so a paged scan
    // re-served page 1 forever and ignored the client's fetch_size.
    let mut paging = crate::paging::PagingParams::default();
    if cursor.remaining() > 0 {
        let (table_ks, table_name) = extract_keyspace_table(&stmt, current_keyspace);
        let (bound_columns, _result_columns) =
            analyze_prepared_columns(&stmt, &table_ks, &table_name, state);
        // Build a temporary plan for substitution.
        let temp_plan = PreparedPlan {
            id: [0u8; 16],
            query: query.to_string(),
            statement: stmt,
            keyspace: current_keyspace.clone(),
            result_columns: Vec::new(),
            bound_columns,
            pk_indexes: Vec::new(),
            table_keyspace: table_ks,
            table_name,
        };
        let (bound_terms, parsed_paging) =
            match decode_query_params(&temp_plan, cursor, protocol_version) {
                Ok(parsed) => parsed,
                Err(e) => {
                    return HandleResult::Reply(Opcode::Error, e.encode_body());
                }
            };
        paging = parsed_paging;
        stmt = match substitute_bound_terms(&temp_plan, bound_terms.as_deref()) {
            Ok(stmt) => stmt,
            Err(error) => return HandleResult::Reply(Opcode::Error, error.encode_body()),
        };
    }

    // Build an auth context for routing (use a default if auth was disabled).
    let ctx = build_request_context(
        auth_context,
        current_keyspace,
        cl,
        peer,
        protocol_version,
        paging,
    );

    // Transaction control + in-transaction DML buffering (BEGIN/COMMIT over
    // Accord). The per-connection buffer is locked only for the duration of the
    // check/commit (transactions on a connection are inherently serial), then
    // released before normal routing; `None` falls through.
    // A plain DML/DDL/SELECT with no shim transaction open cannot be handled
    // by `route_transactional` (every arm needs an open txn or is transaction
    // control), so the connection mutex is skipped entirely; transaction-control
    // statements still take it.
    let txn_result = if conn_txn.active() || is_txn_control_stmt(&stmt) {
        let mut shim = conn_txn.lock().await;
        // Boxed: only BEGIN/COMMIT and statements inside a transaction get
        // here, and the transactional router's future would otherwise size
        // every QUERY task (t_7cba4b23; `spawned_request_task_stays_small`).
        let result = Box::pin(crate::router::route_transactional(
            state,
            &ctx,
            &stmt,
            &mut shim,
            std::time::Instant::now(),
        ))
        .await;
        // `route_transactional` may have opened/closed the shim; publish the
        // post-call state before the guard drops.
        conn_txn.refresh(&shim);
        result
    } else {
        None
    };
    if let Some(result) = txn_result {
        return match result {
            Ok(RouteResult::Result(body)) => HandleResult::Reply(Opcode::Result, body),
            Ok(_) => HandleResult::Reply(Opcode::Result, crate::result::encode_void()),
            Err(e) => HandleResult::Reply(Opcode::Error, e.encode_body()),
        };
    }

    match read_or_cancel(
        matches!(&stmt, crate::ast::Statement::Select(_)),
        crate::router::route(state, &ctx, stmt),
    )
    .await
    .and_then(std::convert::identity)
    {
        Ok(RouteResult::Result(body)) => HandleResult::Reply(Opcode::Result, body),
        Ok(RouteResult::SetKeyspace(ks, body)) => {
            *current_keyspace = Some(ks);
            HandleResult::Reply(Opcode::Result, body)
        }
        Ok(RouteResult::Subscribe {
            inner,
            interval,
            delta,
            streams,
        }) => HandleResult::StartSubscription {
            inner,
            interval,
            delta,
            streams,
        },
        Ok(RouteResult::Unsubscribe { stream_id }) => {
            HandleResult::CancelSubscription { stream_id }
        }
        Err(e) => HandleResult::Reply(Opcode::Error, e.encode_body()),
    }
}

// ── PREPARE ──────────────────────────────────────────────────────────────

const PREPARE_SCHEMA_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
const PREPARE_SCHEMA_WAIT_INTERVAL: std::time::Duration = std::time::Duration::from_millis(20);

pub(crate) async fn handle_prepare(
    _auth_context: &mut Option<Arc<AuthContext>>,
    current_keyspace: &mut Option<String>,
    state: &SharedState,
    body: &Bytes,
    protocol_version: u8,
) -> HandleResult {
    // Parse the query string: [int length][bytes query]
    if body.len() < 4 {
        let err = CqlError::Protocol("PREPARE body too short".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    let mut cursor = &body[..];
    let query_len = cursor.get_i32();
    if query_len < 0 || cursor.remaining() < query_len as usize {
        let err = CqlError::Protocol("PREPARE body truncated".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }
    let query_bytes = &cursor[..query_len as usize];
    let query = match std::str::from_utf8(query_bytes) {
        Ok(q) => q,
        Err(e) => {
            let err = CqlError::Protocol(format!("PREPARE: invalid UTF-8: {e}"));
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
    };

    let id = PreparedCache::compute_id(query);
    if let Some(plan) = state.prepared_cache.get(&id) {
        if plan.query == query && plan.keyspace.as_ref() == current_keyspace.as_ref() {
            return HandleResult::Reply(
                Opcode::Result,
                encode_prepared_plan(&plan, protocol_version),
            );
        }
    }

    let stmt = match parser::parse(query) {
        Ok(s) => s,
        Err(e) => {
            return HandleResult::Reply(Opcode::Error, e.encode_body());
        }
    };

    // Determine keyspace and table from the statement for the prepared metadata.
    let (table_ks, table_name) = extract_keyspace_table(&stmt, current_keyspace);

    // Count bind markers in the AST before touching the schema.  This count is
    // the ground truth for how many col_specs the PREPARE response must carry.
    // Strict external CQL drivers (scylla, gocql, DataStax Java/C#) reject
    // `execute_unpaged` when the driver's cached col_count from the PREPARE
    // response does not match the number of Rust values in the call:
    //   WrongColumnCount { rust_cols: N, cql_cols: <what we reported> }
    let expected_bind_count = count_bind_markers(&stmt);

    // Build bound_columns and result_columns from the statement + schema metadata.
    //
    // Cluster DDL is committed through Raft, but a driver may immediately send
    // PREPARE to a follower whose local state machine has not applied the
    // committed schema entry yet. Treat a partial bind-column resolution as a
    // short local schema-apply wait before returning the protocol error.
    let deadline = tokio::time::Instant::now() + PREPARE_SCHEMA_WAIT_TIMEOUT;
    let (bound_columns, result_columns) = loop {
        let columns = analyze_prepared_columns(&stmt, &table_ks, &table_name, state);
        if columns.0.len() == expected_bind_count
            || expected_bind_count == 0
            || tokio::time::Instant::now() >= deadline
        {
            break columns;
        }
        tokio::time::sleep(PREPARE_SCHEMA_WAIT_INTERVAL).await;
    };

    // Guard: if the schema lookup returned fewer bound columns than the
    // statement has bind markers, something is wrong with this node's local
    // schema snapshot.  The most common cause is Raft replication lag: the
    // CREATE TABLE entry has been committed on the leader and returned to the
    // client, but has not yet been applied to this follower's state machine.
    //
    // Returning a PREPARED response with col_count=0 (or any count ≠ N) would
    // be a silent protocol violation that only strict drivers catch — and they
    // catch it as a non-retriable execute error, not as a PREPARE error.
    //
    // The correct behavior is to return an error here so the driver retries
    // PREPARE (potentially on a different node where the schema is current).
    // Per the CQL native protocol spec, an `Invalid` error on PREPARE is
    // retriable.  Real Cassandra returns 0x2200 (Invalid) when the table is
    // not found during PREPARE.
    if bound_columns.len() != expected_bind_count {
        let redacted_query = redact_cql_secrets(query);
        let err = CqlError::Invalid(format!(
            "PREPARE failed for '{redacted_query}': \
             expected {expected_bind_count} bind-marker column spec(s) \
             but resolved only {}. \
             Table '{table_ks}.{table_name}' may not yet be visible on this node \
             (schema replication lag). Retry in a moment.",
            bound_columns.len()
        ));
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    let plan = PreparedPlan {
        id,
        query: query.to_string(),
        statement: stmt,
        keyspace: current_keyspace.clone(),
        result_columns: result_columns.clone(),
        bound_columns: bound_columns.clone(),
        pk_indexes: compute_pk_indexes(&table_ks, &table_name, &bound_columns, state),
        table_keyspace: table_ks.clone(),
        table_name: table_name.clone(),
    };

    let result_body = encode_prepared_plan(&plan, protocol_version);
    state.prepared_cache.insert(plan);
    HandleResult::Reply(Opcode::Result, result_body)
}

fn compute_pk_indexes(
    table_ks: &str,
    table_name: &str,
    bound_columns: &[(String, CqlType)],
    state: &SharedState,
) -> Vec<u16> {
    if table_ks.is_empty() || table_name.is_empty() {
        return Vec::new();
    }
    let snap = state.schema.snapshot();
    let Some(table_meta) = snap
        .tables
        .get(&(table_ks.to_string(), table_name.to_string()))
    else {
        return Vec::new();
    };
    let mut pk_indexes = Vec::new();
    for pk_col in &table_meta.partition_key {
        if let Some(pos) = bound_columns.iter().position(|(name, _)| name == pk_col) {
            pk_indexes.push(pos as u16);
        }
    }
    pk_indexes
}

fn encode_prepared_plan(plan: &PreparedPlan, protocol_version: u8) -> BytesMut {
    let bound_names: Vec<String> = plan.bound_columns.iter().map(|(n, _)| n.clone()).collect();
    let bound_types: Vec<CqlType> = plan.bound_columns.iter().map(|(_, t)| t.clone()).collect();
    let result_names: Vec<String> = plan.result_columns.iter().map(|(n, _)| n.clone()).collect();
    let result_types: Vec<CqlType> = plan.result_columns.iter().map(|(_, t)| t.clone()).collect();

    result::encode_prepared(
        &plan.id,
        &bound_names,
        &bound_types,
        &result_names,
        &result_types,
        &plan.table_keyspace,
        &plan.table_name,
        &plan.pk_indexes,
        protocol_version,
    )
}

// ── EXECUTE ──────────────────────────────────────────────────────────────

async fn handle_execute(
    auth_context: &mut Option<Arc<AuthContext>>,
    current_keyspace: &mut Option<String>,
    state: &SharedState,
    body: &Bytes,
    peer: SocketAddr,
    protocol_version: u8,
    conn_txn: &ConnTxnShim,
) -> HandleResult {
    // Parse the prepared ID: [short id_len][bytes id]
    if body.len() < 2 {
        let err = CqlError::Protocol("EXECUTE body too short".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    let mut cursor = &body[..];
    let id_len = cursor.get_u16() as usize;
    if id_len != 16 || cursor.remaining() < 16 {
        let err = CqlError::Protocol("EXECUTE: invalid prepared ID length".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }
    let mut id = [0u8; 16];
    id.copy_from_slice(&cursor[..16]);
    cursor.advance(16);

    // CQL v5 EXECUTE carries [short bytes result_metadata_id] between the
    // prepared id and query parameters. v3/v4 do not include this field.
    if protocol_version >= 0x05 {
        if cursor.remaining() < 2 {
            let err = CqlError::Protocol("EXECUTE: truncated result metadata id length".into());
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
        let metadata_id_len = cursor.get_u16() as usize;
        if cursor.remaining() < metadata_id_len {
            let err = CqlError::Protocol("EXECUTE: truncated result metadata id".into());
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
        cursor.advance(metadata_id_len);
    }

    // Parse consistency level: [short consistency]
    let cl = if cursor.remaining() >= 2 {
        let wire_cl = cursor.get_u16();
        ferrosa_cluster::consistency::ConsistencyLevel::from_wire(wire_cl)
            .unwrap_or(ferrosa_cluster::consistency::ConsistencyLevel::One)
    } else {
        ferrosa_cluster::consistency::ConsistencyLevel::One
    };

    // Look up the prepared plan.
    let plan = match state.prepared_cache.get(&id) {
        Some(p) => p,
        None => {
            let err = CqlError::Unprepared(id);
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
    };

    // Parse bound values AND pagination controls from the EXECUTE frame. Common
    // prepared INSERTs can route directly from the cached plan and bound terms;
    // complex statements fall back to the generic AST substitution path.
    // t_a0f922a3 (LIVE): a paged prepared SELECT sends fetch_size / paging_state
    // in this same section — decoding only values dropped them, wedging paging.
    let (mut bound_terms, paging) = match decode_query_params(&plan, cursor, protocol_version) {
        Ok(parsed) => parsed,
        Err(e) => {
            return HandleResult::Reply(Opcode::Error, e.encode_body());
        }
    };

    let ctx = build_request_context(
        auth_context,
        current_keyspace,
        cl,
        peer,
        protocol_version,
        paging,
    );

    // The borrowed fast paths route straight to storage, so they are offered
    // only when no compat-shim transaction is open on this connection: a bare
    // prepared INSERT inside `BEGIN ... COMMIT` must stage, not apply. QUERY's
    // param-cache fast path has the same guard.
    // They take the bind values (a blob key moves into the partition key, not
    // a copy), and leave them untouched whenever they decline with `None`.
    //
    // A bound "not set" value takes the generic path, where
    // `apply_unset_values` drops the write it names (t_55203bf0); the fast
    // paths bind every value as given. So the fast path is taken only when no
    // value is UNSET AND the statement is not inside a transaction. The two
    // guards are independent: `as_mut()` is what lets a fast path move a blob
    // key into the partition key instead of copying it, and `has_unset` is what
    // keeps an UNSET from being written as a null.
    let has_unset = bound_terms
        .as_ref()
        .is_some_and(|terms| terms.contains(&Term::Unset));
    if let (Some(bound_terms), false, false) = (bound_terms.as_mut(), conn_txn.active(), has_unset)
    {
        let fast_result = match &plan.statement {
            Statement::Select(select) => read_or_cancel(
                true,
                std::pin::pin!(crate::router::route_prepared_select_fast_cached_taking(
                    state,
                    &ctx,
                    select,
                    bound_terms,
                    &id,
                )),
            )
            .await
            .unwrap_or_else(|err| Some(Err(err))),
            Statement::Insert(insert) => {
                crate::router::route_prepared_insert_fast_taking(
                    state,
                    &ctx,
                    insert,
                    bound_terms,
                    Some(&id),
                )
                .await
            }
            _ => None,
        };
        if let Some(result) = fast_result {
            return match result {
                Ok(RouteResult::Result(body)) => HandleResult::Reply(Opcode::Result, body),
                Ok(RouteResult::SetKeyspace(ks, body)) => {
                    *current_keyspace = Some(ks);
                    HandleResult::Reply(Opcode::Result, body)
                }
                Ok(RouteResult::Subscribe { .. } | RouteResult::Unsubscribe { .. }) => {
                    let err = CqlError::Invalid("SUBSCRIBE via EXECUTE not supported".into());
                    HandleResult::Reply(Opcode::Error, err.encode_body())
                }
                Err(e) => HandleResult::Reply(Opcode::Error, e.encode_body()),
            };
        }
    }

    let stmt = match substitute_bound_terms(&plan, bound_terms.as_deref()) {
        Ok(stmt) => stmt,
        Err(error) => return HandleResult::Reply(Opcode::Error, error.encode_body()),
    };

    // A prepared plan is routed exactly as the same text sent by QUERY:
    // transaction control and `... IN TRANSACTION <id>` go to
    // `route_transactional` first. EXECUTE used to call `route` directly, so a
    // scoped statement was refused there as an internal error and a prepared
    // COMMIT/BEGIN answered a bare void without committing or opening anything
    // (t_3560e6bf).
    let txn_result = if conn_txn.active() || is_txn_control_stmt(&stmt) {
        let mut shim = conn_txn.lock().await;
        let result = Box::pin(crate::router::route_transactional(
            state,
            &ctx,
            &stmt,
            &mut shim,
            std::time::Instant::now(),
        ))
        .await;
        conn_txn.refresh(&shim);
        result
    } else {
        None
    };
    if let Some(result) = txn_result {
        return match result {
            Ok(RouteResult::Result(body)) => HandleResult::Reply(Opcode::Result, body),
            Ok(_) => HandleResult::Reply(Opcode::Result, crate::result::encode_void()),
            Err(e) => HandleResult::Reply(Opcode::Error, e.encode_body()),
        };
    }

    // Boxed: the prepared fast paths above serve the hot EXECUTEs, and the
    // general router's future (8.5 KiB) inline would size the task spawned
    // for every EXECUTE (t_7cba4b23; `spawned_request_task_stays_small`).
    match read_or_cancel(
        matches!(&stmt, crate::ast::Statement::Select(_)),
        Box::pin(crate::router::route(state, &ctx, stmt)),
    )
    .await
    .and_then(std::convert::identity)
    {
        Ok(RouteResult::Result(body)) => HandleResult::Reply(Opcode::Result, body),
        Ok(RouteResult::SetKeyspace(ks, body)) => {
            *current_keyspace = Some(ks);
            HandleResult::Reply(Opcode::Result, body)
        }
        Ok(RouteResult::Subscribe { .. } | RouteResult::Unsubscribe { .. }) => {
            // SUBSCRIBE/UNSUBSCRIBE via EXECUTE is not supported — use QUERY.
            let err = CqlError::Invalid("SUBSCRIBE via EXECUTE not supported".into());
            HandleResult::Reply(Opcode::Error, err.encode_body())
        }
        Err(e) => HandleResult::Reply(Opcode::Error, e.encode_body()),
    }
}

// ── BATCH ────────────────────────────────────────────────────────────────

async fn handle_batch(
    auth_context: &mut Option<Arc<AuthContext>>,
    current_keyspace: &mut Option<String>,
    state: &SharedState,
    body: &Bytes,
    peer: SocketAddr,
    protocol_version: u8,
) -> HandleResult {
    // Parse batch: [byte batch_type][short n_statements]
    if body.len() < 3 {
        let err = CqlError::Protocol("BATCH body too short".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    let mut cursor = &body[..];
    let batch_type = match batch_type_from_wire(cursor.get_u8()) {
        Some(t) => t,
        None => {
            let err = CqlError::Protocol(format!(
                "BATCH: unknown batch type byte {:#04x}; expected 0 (LOGGED), 1 (UNLOGGED) \
                 or 2 (COUNTER)",
                body[0]
            ));
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
    };
    let n_statements = cursor.get_u16() as usize;

    if n_statements > 500 {
        let err = CqlError::Protocol("BATCH: too many statements (max 500)".into());
        return HandleResult::Reply(Opcode::Error, err.encode_body());
    }

    // Collect all statements first, then route them.
    let mut statements = Vec::with_capacity(n_statements);

    for _ in 0..n_statements {
        if cursor.remaining() < 1 {
            let err = CqlError::Protocol("BATCH body truncated".into());
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        }
        let kind = cursor.get_u8();

        // Parse the statement, then substitute its bound values. BATCH carries
        // per-statement values (`[short n_values]([int len][bytes])*`) right
        // after each statement — they must be bound into the bind markers, not
        // skipped, or route() rejects the leftover markers.
        let stmt = if kind == 0 {
            // Inline query string: [int len][bytes query]
            if cursor.remaining() < 4 {
                let err = CqlError::Protocol("BATCH body truncated".into());
                return HandleResult::Reply(Opcode::Error, err.encode_body());
            }
            let query_len = cursor.get_i32();
            if query_len < 0 || cursor.remaining() < query_len as usize {
                let err = CqlError::Protocol("BATCH body truncated".into());
                return HandleResult::Reply(Opcode::Error, err.encode_body());
            }
            let query = match std::str::from_utf8(&cursor[..query_len as usize]) {
                Ok(q) => q.to_string(),
                Err(e) => {
                    let err = CqlError::Protocol(format!("BATCH: invalid UTF-8: {e}"));
                    return HandleResult::Reply(Opcode::Error, err.encode_body());
                }
            };
            cursor.advance(query_len as usize);

            let parsed = match parser::parse(&query) {
                Ok(s) => s,
                Err(e) => {
                    return HandleResult::Reply(Opcode::Error, e.encode_body());
                }
            };

            // Resolve bind-marker types from the schema (same as the
            // unprepared QUERY-with-values path) so values decode correctly.
            let (table_ks, table_name) = extract_keyspace_table(&parsed, current_keyspace);
            let (bound_columns, _) =
                analyze_prepared_columns(&parsed, &table_ks, &table_name, state);
            let temp_plan = PreparedPlan {
                id: [0u8; 16],
                query,
                statement: parsed,
                keyspace: current_keyspace.clone(),
                result_columns: Vec::new(),
                bound_columns,
                pk_indexes: Vec::new(),
                table_keyspace: table_ks,
                table_name,
            };
            match substitute_batch_values(&temp_plan, &mut cursor) {
                Ok(s) => s,
                Err(e) => return HandleResult::Reply(Opcode::Error, e.encode_body()),
            }
        } else if kind == 1 {
            // Prepared ID: [short id_len][bytes id]
            if cursor.remaining() < 2 {
                let err = CqlError::Protocol("BATCH body truncated".into());
                return HandleResult::Reply(Opcode::Error, err.encode_body());
            }
            let id_len = cursor.get_u16() as usize;
            if id_len != 16 || cursor.remaining() < 16 {
                let err = CqlError::Protocol("BATCH: invalid prepared ID".into());
                return HandleResult::Reply(Opcode::Error, err.encode_body());
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&cursor[..16]);
            cursor.advance(16);

            match state.prepared_cache.get(&id) {
                Some(p) => match substitute_batch_values(&p, &mut cursor) {
                    Ok(s) => s,
                    Err(e) => return HandleResult::Reply(Opcode::Error, e.encode_body()),
                },
                None => {
                    let err = CqlError::Unprepared(id);
                    return HandleResult::Reply(Opcode::Error, err.encode_body());
                }
            }
        } else {
            let err = CqlError::Protocol(format!("BATCH: invalid statement kind {kind}"));
            return HandleResult::Reply(Opcode::Error, err.encode_body());
        };

        statements.push(stmt);
    }

    // Parse consistency level: [short consistency] after all statements.
    let cl = if cursor.remaining() >= 2 {
        let wire_cl = cursor.get_u16();
        ferrosa_cluster::consistency::ConsistencyLevel::from_wire(wire_cl)
            .unwrap_or(ferrosa_cluster::consistency::ConsistencyLevel::One)
    } else {
        ferrosa_cluster::consistency::ConsistencyLevel::One
    };

    // Route the batch as ONE statement, through the same `route_batch` the TEXT
    // form (`BEGIN BATCH … APPLY BATCH`) uses. Routing each member through
    // `router::route` individually — the previous shape — was a fail-silent write
    // path (t_70b83093):
    //
    //   * a conditional member never reached `route_batch`'s refusal, so a driver
    //     BATCH carrying `IF` applied its unconditional members and answered void
    //     success, with the condition never evaluated even when it was true;
    //   * the batch type was read and discarded, so a LOGGED batch was not atomic:
    //     members applied one by one, and a later failure left the earlier ones
    //     written behind an error reply.
    //
    // Both are the same defect — one batch, two code paths — so there is now one
    // path. `route_batch` owns the size cap, the per-member conditional
    // authorization (Unavailable/Unauthorized take precedence), the conditional
    // refusal and the atomic apply. A member that is not INSERT/UPDATE/DELETE is
    // refused there too. BATCH stays write-only: no pagination applies.
    let ctx = build_request_context(
        auth_context,
        current_keyspace,
        cl,
        peer,
        protocol_version,
        crate::paging::PagingParams::default(),
    );
    let batch = crate::ast::BatchStatement {
        batch_type,
        statements,
        using_timestamp: None,
        using_deadline: None,
    };
    match crate::router::route(state, &ctx, crate::ast::Statement::Batch(batch)).await {
        Ok(RouteResult::SetKeyspace(ks, _)) => {
            *current_keyspace = Some(ks);
            HandleResult::Reply(Opcode::Result, result::encode_void())
        }
        Ok(RouteResult::Result(body)) => HandleResult::Reply(Opcode::Result, body),
        Ok(_) => {
            // SUBSCRIBE/UNSUBSCRIBE are not reachable from a batch member; refuse
            // rather than answer a void success of unknown meaning.
            let err = CqlError::Invalid("BATCH cannot carry a SUBSCRIBE statement".into());
            HandleResult::Reply(Opcode::Error, err.encode_body())
        }
        Err(e) => HandleResult::Reply(Opcode::Error, e.encode_body()),
    }
}

/// Map the BATCH body's `[byte] <type>` onto the AST's [`BatchType`].
///
/// The wire values are Cassandra's: 0 LOGGED, 1 UNLOGGED, 2 COUNTER. An
/// unrecognized byte returns `None` so the caller refuses it — reading the byte
/// and treating anything else as LOGGED is how the batch type came to be
/// discarded in the first place.
fn batch_type_from_wire(code: u8) -> Option<crate::ast::BatchType> {
    match code {
        0 => Some(crate::ast::BatchType::Logged),
        1 => Some(crate::ast::BatchType::Unlogged),
        2 => Some(crate::ast::BatchType::Counter),
        _ => None,
    }
}

// ── REGISTER ─────────────────────────────────────────────────────────────

fn handle_register() -> HandleResult {
    // Accept registration and return READY. Event push is deferred.
    HandleResult::Reply(Opcode::Ready, BytesMut::new())
}

// ── Helpers ──────────────────────────────────────────────────────────────

/// Build a `RequestContext` from the current auth context and keyspace.
fn build_request_context<'a>(
    auth_context: &'a mut Option<Arc<AuthContext>>,
    current_keyspace: &'a Option<String>,
    consistency: ferrosa_cluster::consistency::ConsistencyLevel,
    peer: std::net::SocketAddr,
    protocol_version: u8,
    paging: crate::paging::PagingParams,
) -> RequestContext<'a> {
    // If auth was disabled, we need a default auth context.
    if auth_context.is_none() {
        *auth_context = Some(Arc::new(AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        }));
    }
    // Reserve the whole socket address up front, including a possible IPv6 scope.
    let mut client_address = String::with_capacity(if peer.is_ipv4() { 21 } else { 64 });
    use std::fmt::Write as _;
    write!(client_address, "{peer}").expect("formatting into a String is infallible");
    RequestContext {
        auth: auth_context.as_deref().unwrap(),
        current_keyspace,
        consistency,
        // A CQL client requests a linearizable operation by issuing it at a regular
        // consistency of SERIAL / LOCAL_SERIAL (there is no separate serial-read
        // verb). Surface that as the serial-consistency signal so `route_decision`
        // sends the statement through Accord. Without this a SERIAL SELECT fell
        // through to a tunable-CL read (default ONE) and could return a state older
        // than an already-committed Accord write (the read-visibility bug).
        serial_consistency: crate::accord_router::effective_serial_consistency(consistency, None),
        paging,
        client_address,
        protocol_version,
    }
}

// ── Bound value analysis and substitution ────────────────────────────────

/// Column spec: ordered list of (column_name, CqlType).
type ColumnSpec = Vec<(String, CqlType)>;

/// Analyze a prepared statement AST to find columns that have `BindMarker`
/// values, and resolve their types from the schema. Also builds result
/// columns for SELECT statements.
///
/// Returns `(bound_columns, result_columns)` as ordered lists of
/// `(column_name, CqlType)`. Falls back to empty vectors if schema
/// lookup fails (the statement might target a table that doesn't exist yet).
/// The statement a `... IN TRANSACTION <id>` wrapper scopes, or `stmt` itself.
///
/// Bind metadata, marker counts, value substitution and table resolution all
/// describe the SELECT/DML the client wrote; the wrapper only says which
/// transaction it joins. Every bind helper reads through this so the wrapper
/// cannot hide the inner statement's markers (t_3560e6bf: PREPARE of
/// `... WHERE k = ? IN TRANSACTION <id>` reported 0 markers, and its values
/// were never bound). The parser wraps only SELECT/INSERT/UPDATE/DELETE and
/// never nests the wrapper, so one level is the whole depth.
fn transaction_scoped_inner(stmt: &Statement) -> &Statement {
    match stmt {
        Statement::InTransaction { inner, .. } => inner,
        other => other,
    }
}

pub(crate) fn analyze_prepared_columns(
    stmt: &Statement,
    table_ks: &str,
    table_name: &str,
    state: &SharedState,
) -> (ColumnSpec, ColumnSpec) {
    // If keyspace or table is empty, we can't look up metadata.
    if table_ks.is_empty() || table_name.is_empty() {
        return (Vec::new(), Vec::new());
    }

    let snap = state.schema.snapshot();
    let table_meta = snap
        .tables
        .get(&(table_ks.to_string(), table_name.to_string()));

    let resolve = |col_name: &str| -> Option<CqlType> {
        table_meta
            .and_then(|table_meta| table_meta.columns.get(col_name))
            .and_then(|col| {
                bridge::parse_cql_type_in_keyspace(&col.column_type, table_ks, &state.schema).ok()
            })
            .or_else(|| system_schema_column_type(table_ks, table_name, col_name))
    };

    let mut bound_columns = Vec::new();

    match transaction_scoped_inner(stmt) {
        Statement::Select(s) => {
            // Bind markers in SELECT clauses, preserving statement bind order:
            // WHERE predicates first, then ANN vector term, then LIMIT.
            for col_name in select_bind_marker_columns(s) {
                if let Some(cql_type) = resolve(col_name) {
                    bound_columns.push((col_name.to_string(), cql_type));
                }
            }
            // `LIMIT ?` is an integer bind variable, not a table column. Its
            // metadata therefore uses Cassandra's synthetic `[limit]` name.
            if matches!(
                s.limit,
                Some(crate::ast::Limit::BindMarker | crate::ast::Limit::NamedBindMarker(_))
            ) {
                bound_columns.push(("[limit]".into(), CqlType::Int));
            }

            // Build result columns from the SELECT column list
            let result_columns = if s.json {
                vec![("[json]".into(), CqlType::Varchar)]
            } else {
                build_result_columns(&s.columns, table_meta, table_ks, table_name, state)
            };
            return (bound_columns, result_columns);
        }
        Statement::Insert(i) => {
            // Bind markers in VALUES, paired with column names
            for (idx, val) in i.values.iter().enumerate() {
                if matches!(val, Term::BindMarker(_)) {
                    if let Some(col_name) = i.columns.get(idx) {
                        if let Some(cql_type) = resolve(col_name) {
                            bound_columns.push((col_name.clone(), cql_type));
                        }
                    }
                }
            }
            // USING TIMESTAMP ? / USING TTL ?  — Gap 10.  CQL syntactic
            // order: VALUES first, then USING.
            if matches!(i.using_timestamp, Some(Term::BindMarker(_))) {
                bound_columns.push(("[timestamp]".into(), CqlType::Bigint));
            }
            if matches!(i.using_ttl, Some(Term::BindMarker(_))) {
                bound_columns.push(("[ttl]".into(), CqlType::Int));
            }
            push_deadline_spec(&i.using_deadline, &mut bound_columns);
        }
        Statement::Update(u) => {
            // UPDATE syntactic order: USING TIMESTAMP/TTL, then SET, then WHERE, then IF.
            if matches!(u.using_timestamp, Some(Term::BindMarker(_))) {
                bound_columns.push(("[timestamp]".into(), CqlType::Bigint));
            }
            if matches!(u.using_ttl, Some(Term::BindMarker(_))) {
                bound_columns.push(("[ttl]".into(), CqlType::Int));
            }
            push_deadline_spec(&u.using_deadline, &mut bound_columns);
            // Bind markers in SET assignments
            for assignment in &u.assignments {
                match assignment {
                    Assignment::Field {
                        column,
                        field,
                        value: Term::BindMarker(_),
                    } => {
                        if let Some(CqlType::Udt { fields, .. }) = resolve(column) {
                            if let Some((_, ty)) = fields.into_iter().find(|(n, _)| n == field) {
                                bound_columns.push((format!("{column}.{field}"), ty));
                            }
                        }
                    }
                    Assignment::Simple {
                        column,
                        value: Term::BindMarker(_),
                    } => {
                        if let Some(cql_type) = resolve(column) {
                            bound_columns.push((column.clone(), cql_type));
                        }
                    }
                    Assignment::Prepend {
                        column,
                        value: Term::BindMarker(_),
                    }
                    | Assignment::Add {
                        column,
                        value: Term::BindMarker(_),
                        ..
                    } => {
                        if let Some(cql_type) = resolve(column) {
                            bound_columns.push((column.clone(), cql_type));
                        }
                    }
                    Assignment::Sub {
                        column,
                        value: Term::BindMarker(_),
                        ..
                    } => {
                        if let Some(cql_type) = resolve(column) {
                            bound_columns.push((column.clone(), cql_type));
                        }
                    }
                    _ => {}
                }
            }
            // Bind markers in WHERE clauses
            for wc in &u.where_clauses {
                if matches!(wc.value, Term::BindMarker(_)) {
                    if let Some(cql_type) = resolve(&wc.column) {
                        bound_columns.push((wc.column.clone(), cql_type));
                    }
                }
            }
            // Bind markers in IF conditions (LWT)
            for cond in &u.if_conditions {
                if matches!(cond.value, Term::BindMarker(_)) {
                    if let Some(cql_type) = resolve(&cond.column) {
                        bound_columns.push((cond.column.clone(), cql_type));
                    }
                }
            }
        }
        Statement::Delete(d) => {
            // DELETE syntactic order: selection (`m[?]`), USING TIMESTAMP,
            // then WHERE, then IF.
            for target in &d.columns {
                if let DeleteTarget::MapElement {
                    column,
                    key: Term::BindMarker(_),
                } = target
                {
                    if let Some(cql_type) = resolve(column) {
                        bound_columns.push(delete_element_bind_spec(column, cql_type));
                    }
                }
            }
            if matches!(d.using_timestamp, Some(Term::BindMarker(_))) {
                bound_columns.push(("[timestamp]".into(), CqlType::Bigint));
            }
            push_deadline_spec(&d.using_deadline, &mut bound_columns);
            // Bind markers in WHERE clauses
            for wc in &d.where_clauses {
                if matches!(wc.value, Term::BindMarker(_)) {
                    if let Some(cql_type) = resolve(&wc.column) {
                        bound_columns.push((wc.column.clone(), cql_type));
                    }
                }
            }
            // Bind markers in IF conditions (LWT)
            for cond in &d.if_conditions {
                if matches!(cond.value, Term::BindMarker(_)) {
                    if let Some(cql_type) = resolve(&cond.column) {
                        bound_columns.push((cond.column.clone(), cql_type));
                    }
                }
            }
        }
        Statement::Batch(b) => {
            // The batch's own clause first, then each member in its own order.
            // Every member is on this one table (see `extract_keyspace_table`).
            if matches!(b.using_timestamp, Some(Term::BindMarker(_))) {
                bound_columns.push(("[timestamp]".into(), CqlType::Bigint));
            }
            push_deadline_spec(&b.using_deadline, &mut bound_columns);
            for member in &b.statements {
                bound_columns
                    .extend(analyze_prepared_columns(member, table_ks, table_name, state).0);
            }
        }
        _ => {}
    }

    (bound_columns, Vec::new())
}

/// `USING DEADLINE ?` binds epoch milliseconds under a synthetic name.
fn push_deadline_spec(deadline: &Option<Term>, bound_columns: &mut ColumnSpec) {
    if matches!(deadline, Some(Term::BindMarker(_))) {
        bound_columns.push(("[deadline]".into(), CqlType::Bigint));
    }
}

/// Return SELECT column names whose terms are bind markers, in the same order
/// drivers bind values for PREPARE/EXECUTE metadata.
///
/// `ORDER BY <vector_col> ANN OF ?` binds a query vector against the vector
/// column, so PREPARE metadata must include `<vector_col>` after ordinary
/// WHERE bind markers. Without this, `count_bind_markers()` sees the ANN
/// placeholder but `analyze_prepared_columns()` resolves one fewer column spec,
/// causing strict drivers to reject the prepared statement.
fn select_bind_marker_columns(s: &SelectStatement) -> Vec<&str> {
    let mut columns = Vec::new();

    for wc in &s.where_clauses {
        if let Term::TupleRestriction {
            columns: tuple_columns,
            values,
        } = &wc.value
        {
            for (column, value) in tuple_columns.iter().zip(values) {
                if matches!(value, Term::BindMarker(_)) {
                    columns.push(column.as_str());
                }
            }
        } else if matches!(wc.value, Term::BindMarker(_)) {
            columns.push(wc.column.as_str());
        }
    }

    if let Some((ann_column, Term::BindMarker(_))) = &s.ann_of {
        columns.push(ann_column.as_str());
    }

    columns
}

fn system_schema_column_type(table_ks: &str, table_name: &str, col_name: &str) -> Option<CqlType> {
    system_schema_column_specs(table_ks, table_name)
        .into_iter()
        .find(|(name, _)| name == col_name)
        .map(|(_, ty)| ty)
}

fn system_schema_column_specs(table_ks: &str, table_name: &str) -> Vec<(String, CqlType)> {
    let text = || CqlType::Varchar;
    let text_map = || CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Varchar));
    let text_list = || CqlType::List(Box::new(CqlType::Varchar));
    let text_set = || CqlType::Set(Box::new(CqlType::Varchar));

    // `system` keyspace topology tables. These must mirror the column shape
    // emitted by the system.local / system.peers handlers in router.rs so that
    // a prepared `SELECT col, ... FROM system.local` advertises non-empty,
    // correctly-typed result metadata. Strict drivers (gocql, DataStax Java)
    // unmarshal EXECUTE rows using this prepared metadata — an empty column
    // list makes them fail with "not enough columns to scan into".
    if table_ks == "system" {
        let specs: Vec<(&str, CqlType)> = match table_name {
            "local" => vec![
                ("key", text()),
                ("cluster_name", text()),
                ("data_center", text()),
                ("rack", text()),
                ("host_id", CqlType::Uuid),
                ("partitioner", text()),
                ("native_protocol_version", text()),
                ("cql_version", text()),
                ("release_version", text()),
                ("schema_version", CqlType::Uuid),
                ("rpc_port", CqlType::Int),
                ("listen_address", CqlType::Inet),
                ("broadcast_address", CqlType::Inet),
                ("rpc_address", CqlType::Inet),
                ("bootstrapped", text()),
                ("tokens", text_set()),
            ],
            "peers" => vec![
                ("peer", CqlType::Inet),
                ("peer_port", CqlType::Int),
                ("data_center", text()),
                ("rack", text()),
                ("host_id", CqlType::Uuid),
                ("native_address", CqlType::Inet),
                ("native_port", CqlType::Int),
                ("rpc_address", CqlType::Inet),
                ("schema_version", CqlType::Uuid),
                ("release_version", text()),
                ("tokens", text_set()),
            ],
            "peers_v2" => vec![
                ("peer", CqlType::Inet),
                ("peer_port", CqlType::Int),
                ("data_center", text()),
                ("rack", text()),
                ("host_id", CqlType::Uuid),
                ("native_address", CqlType::Inet),
                ("native_port", CqlType::Int),
                ("schema_version", CqlType::Uuid),
                ("release_version", text()),
                ("tokens", text_set()),
            ],
            _ => Vec::new(),
        };
        return specs
            .into_iter()
            .map(|(name, ty)| (name.to_string(), ty))
            .collect();
    }

    if table_ks != "system_schema" {
        return Vec::new();
    }

    let specs: Vec<(&str, CqlType)> = match table_name {
        "keyspaces" => vec![
            ("keyspace_name", text()),
            ("durable_writes", CqlType::Boolean),
            ("replication", text_map()),
        ],
        "tables" => vec![
            ("keyspace_name", text()),
            ("table_name", text()),
            ("id", CqlType::Uuid),
            ("cdc", CqlType::Boolean),
            ("allow_auto_snapshot", CqlType::Boolean),
            ("incremental_backups", CqlType::Boolean),
        ],
        "columns" => vec![
            ("keyspace_name", text()),
            ("table_name", text()),
            ("column_name", text()),
            ("kind", text()),
            ("position", CqlType::Int),
            ("type", text()),
            ("clustering_order", text()),
        ],
        "types" => vec![
            ("keyspace_name", text()),
            ("type_name", text()),
            ("field_names", text_list()),
            ("field_types", text_list()),
        ],
        "indexes" => vec![
            ("keyspace_name", text()),
            ("table_name", text()),
            ("index_name", text()),
            ("kind", text()),
            ("options", text_map()),
        ],
        "views" => vec![
            ("keyspace_name", text()),
            ("view_name", text()),
            ("base_table_id", CqlType::Uuid),
            ("base_table_name", text()),
            ("cdc", CqlType::Boolean),
            ("include_all_columns", CqlType::Boolean),
            ("allow_auto_snapshot", CqlType::Boolean),
            ("incremental_backups", CqlType::Boolean),
            ("id", CqlType::Uuid),
            ("where_clause", text()),
        ],
        "functions" => vec![
            ("keyspace_name", text()),
            ("function_name", text()),
            ("argument_types", text_list()),
            ("argument_names", text_list()),
            ("body", text()),
            ("called_on_null_input", CqlType::Boolean),
            ("language", text()),
            ("return_type", text()),
        ],
        "aggregates" => vec![
            ("keyspace_name", text()),
            ("aggregate_name", text()),
            ("argument_types", text_list()),
            ("final_func", text()),
            ("initcond", text()),
            ("return_type", text()),
            ("state_func", text()),
            ("state_type", text()),
        ],
        "triggers" => vec![
            ("keyspace_name", text()),
            ("table_name", text()),
            ("trigger_name", text()),
            ("options", text_map()),
        ],
        _ => Vec::new(),
    };

    specs
        .into_iter()
        .map(|(name, ty)| (name.to_string(), ty))
        .collect()
}

/// Count the number of `?` (positional) and `:name` (named) bind markers in
/// a parsed statement, purely from the AST — no schema lookup needed.
///
/// This count is used as a guard in `handle_prepare`: if the schema lookup
/// succeeds but `bound_columns.len()` is less than the bind-marker count, it
/// indicates that one or more columns could not be resolved (e.g., because the
/// table schema has not yet propagated to this node via Raft replication).
/// Returning `col_count = 0` (or a partial count) in the PREPARE response
/// causes strict CQL drivers (scylla, gocql, DataStax) to reject every
/// subsequent execute call with:
///   WrongColumnCount { rust_cols: N, cql_cols: 0 }
///
/// When the counts diverge, `handle_prepare` returns an `Invalid` error so
/// the driver retries on a different node where the schema is current.
/// The bound-column spec of a `DELETE column[?]` selection marker: the map's
/// key type, or an `int` index for a list. Any other column type is refused at
/// execution (`router::map_element_tombstones`); its spec is the column itself
/// so the marker count and the specs stay equal (t_9f4fed77).
fn delete_element_bind_spec(column: &str, cql_type: CqlType) -> (String, CqlType) {
    match cql_type {
        CqlType::Map(key, _) => (format!("key({column})"), *key),
        CqlType::List(_) => (format!("idx({column})"), CqlType::Int),
        other => (column.to_string(), other),
    }
}

fn count_bind_markers(stmt: &Statement) -> usize {
    let is_bind = |t: &Term| matches!(t, Term::BindMarker(_));
    let clause = |t: &Option<Term>| usize::from(t.as_ref().is_some_and(is_bind));
    match transaction_scoped_inner(stmt) {
        Statement::Select(s) => {
            let where_count = s
                .where_clauses
                .iter()
                .map(|wc| match &wc.value {
                    Term::BindMarker(_) => 1,
                    Term::TupleRestriction { values, .. } => {
                        values.iter().filter(|value| is_bind(value)).count()
                    }
                    _ => 0,
                })
                .sum::<usize>();
            let ann_count = s
                .ann_of
                .as_ref()
                .map_or(0, |(_, term)| usize::from(is_bind(term)));
            let limit_count = match &s.limit {
                Some(crate::ast::Limit::BindMarker)
                | Some(crate::ast::Limit::NamedBindMarker(_)) => 1,
                _ => 0,
            };
            where_count + ann_count + limit_count
        }
        Statement::Insert(i) => {
            let values = i.values.iter().filter(|v| is_bind(v)).count();
            let ts = i
                .using_timestamp
                .as_ref()
                .filter(|t| is_bind(t))
                .map_or(0, |_| 1);
            let ttl = i.using_ttl.as_ref().filter(|t| is_bind(t)).map_or(0, |_| 1);
            values + ts + ttl + clause(&i.using_deadline)
        }
        Statement::Update(u) => {
            // UPDATE syntactic order: USING TIMESTAMP/TTL, then SET, then WHERE, then IF.
            let ts = u
                .using_timestamp
                .as_ref()
                .filter(|t| is_bind(t))
                .map_or(0, |_| 1);
            let ttl = u.using_ttl.as_ref().filter(|t| is_bind(t)).map_or(0, |_| 1);
            let set_count = u
                .assignments
                .iter()
                .filter(|a| match a {
                    Assignment::Field { value, .. }
                    | Assignment::Simple { value, .. }
                    | Assignment::Prepend { value, .. }
                    | Assignment::Add { value, .. }
                    | Assignment::Sub { value, .. } => is_bind(value),
                    Assignment::Element { key, value, .. } => is_bind(key) || is_bind(value),
                })
                .count();
            let where_count = u
                .where_clauses
                .iter()
                .filter(|wc| is_bind(&wc.value))
                .count();
            let if_count = u.if_conditions.iter().filter(|c| is_bind(&c.value)).count();
            ts + ttl + clause(&u.using_deadline) + set_count + where_count + if_count
        }
        Statement::Delete(d) => {
            // DELETE syntactic order: selection (`m[?]`), USING TIMESTAMP,
            // then WHERE, then IF.
            let selection = d
                .columns
                .iter()
                .filter(|t| matches!(t, DeleteTarget::MapElement { key, .. } if is_bind(key)))
                .count();
            let ts = d
                .using_timestamp
                .as_ref()
                .filter(|t| is_bind(t))
                .map_or(0, |_| 1);
            let where_count = d
                .where_clauses
                .iter()
                .filter(|wc| is_bind(&wc.value))
                .count();
            let if_count = d.if_conditions.iter().filter(|c| is_bind(&c.value)).count();
            selection + ts + clause(&d.using_deadline) + where_count + if_count
        }
        Statement::Batch(b) => {
            let members: usize = b.statements.iter().map(count_bind_markers).sum();
            clause(&b.using_timestamp) + clause(&b.using_deadline) + members
        }
        _ => 0,
    }
}

/// Build result column metadata for SELECT statements.
fn build_result_columns(
    select_columns: &[SelectColumn],
    table_meta: Option<&ferrosa_schema::TableMetadata>,
    table_ks: &str,
    table_name: &str,
    state: &SharedState,
) -> Vec<(String, CqlType)> {
    let resolve = |col_name: &str| -> Option<CqlType> {
        table_meta
            .and_then(|table_meta| table_meta.columns.get(col_name))
            .and_then(|col| {
                bridge::parse_cql_type_in_keyspace(&col.column_type, table_ks, &state.schema).ok()
            })
            .or_else(|| system_schema_column_type(table_ks, table_name, col_name))
    };

    let has_star = select_columns
        .iter()
        .any(|c| matches!(c, SelectColumn::Star));

    if has_star {
        if let Some(table_meta) = table_meta {
            return table_meta
                .columns
                .iter()
                .filter_map(|(name, col)| {
                    bridge::parse_cql_type_in_keyspace(&col.column_type, table_ks, &state.schema)
                        .ok()
                        .map(|t| (name.clone(), t))
                })
                .collect();
        }
        return system_schema_column_specs(table_ks, table_name);
    }

    let mut result = Vec::new();
    for sc in select_columns {
        match sc {
            SelectColumn::Star => unreachable!(),
            // Aggregate node: the same result column the FunctionCall arm below
            // reports, typed from the node instead of a lowercased name. The
            // PREPARE metadata a strict driver unmarshals with must not change.
            SelectColumn::Aggregate(call) => {
                let cql_type = match (call.kind, table_meta) {
                    (AggregateKind::Count, _) => CqlType::Bigint,
                    (_, Some(table_meta)) => crate::router::resolve_aggregate_argument_type(
                        call,
                        table_meta,
                        table_ks,
                        &state.schema,
                    )
                    .unwrap_or(CqlType::Varchar),
                    (_, None) => match call.argument.column_name() {
                        Some(name) => resolve(name)
                            .map(|t| crate::router::builtin_aggregate_result_type(&t))
                            .unwrap_or(CqlType::Varchar),
                        None => CqlType::Double,
                    },
                };
                result.push((call.result_name(), cql_type));
            }
            SelectColumn::Column(name) => {
                if let Some(cql_type) = resolve(name) {
                    result.push((name.clone(), cql_type));
                }
            }
            SelectColumn::FunctionCall {
                alias,
                name,
                args,
                keyspace,
            } => {
                if crate::scalar_projection::handles(keyspace.as_deref(), name) {
                    if let Ok(plan) = crate::scalar_projection::resolve(name, args, &resolve) {
                        result.push((alias.clone().unwrap_or(plan.label), plan.ty));
                    }
                    continue;
                }
                // Type built-in functions so prepared-statement result metadata
                // matches what EXECUTE returns. Strict drivers (gocql, DataStax
                // Java) unmarshal using the PREPARE metadata, so a wrong type
                // (e.g. COUNT(*) as varchar) fails with "can not unmarshal
                // varchar into *int". Mirror build_column_info()'s typing.
                let fn_lower = name.to_lowercase();
                let display = alias
                    .clone()
                    .unwrap_or_else(|| crate::router::builtin_call_column_name(&fn_lower, args));
                let cql_type = match fn_lower.as_str() {
                    "count" | "writetime" | "token" => CqlType::Bigint,
                    "similarity_cosine" | "similarity_euclidean" => CqlType::Float,
                    "ttl" => CqlType::Int,
                    "now" | "totimestamp" | "todate" | "currenttimestamp" => CqlType::Timestamp,
                    "uuid" | "timeuuid" => CqlType::Uuid,
                    // The type the executed value is encoded as (t_c8e4a581).
                    "avg" | "min" | "max" | "sum" => args
                        .first()
                        .and_then(|a| crate::router::extract_column_name(a).ok())
                        .and_then(|c| resolve(&c))
                        .map(|t| crate::router::builtin_aggregate_result_type(&t))
                        .unwrap_or(CqlType::Double),
                    _ => CqlType::Varchar,
                };
                result.push((display, cql_type));
            }
        }
    }
    result
}

/// [`cql_value_to_term`] for a value the caller owns: a blob moves its decoded
/// buffer into the term instead of copying it. A bind value's bytes were just
/// decoded from the frame; for a partition key they become the key, so a copy
/// here was one key allocation per request (t_7a1e2cc3).
fn cql_value_into_term(v: CqlValue) -> Term {
    match v {
        CqlValue::Blob(b) => Term::BlobLiteral(b.into_vec()),
        other => cql_value_to_term(&other),
    }
}

/// Convert a decoded `CqlValue` back into a parser-level `Term` for AST substitution.
///
/// This is the reverse of `bridge::term_to_cql_value`. We only need to cover the
/// scalar types that appear as bind-variable values; collections and UDTs are
/// passed through as blob literals (the router will re-decode them).
fn cql_value_to_term(v: &CqlValue) -> Term {
    match v {
        CqlValue::Null => Term::Null,
        CqlValue::Int(n) => Term::IntegerLiteral(*n as i64),
        CqlValue::Bigint(n) | CqlValue::Counter(n) | CqlValue::Timestamp(n) => {
            Term::IntegerLiteral(*n)
        }
        CqlValue::Smallint(n) => Term::IntegerLiteral(*n as i64),
        CqlValue::Tinyint(n) => Term::IntegerLiteral(*n as i64),
        CqlValue::Float(bits) => Term::FloatLiteral(f32::from_bits(*bits) as f64),
        CqlValue::Double(bits) => Term::FloatLiteral(f64::from_bits(*bits)),
        CqlValue::Text(s) | CqlValue::Ascii(s) => Term::StringLiteral(s.to_string()),
        CqlValue::Boolean(b) => Term::BoolLiteral(*b),
        CqlValue::Uuid(u) | CqlValue::Timeuuid(u) => Term::UuidLiteral(*u),
        CqlValue::Blob(b) => Term::BlobLiteral(b.to_vec()),
        CqlValue::Inet(addr) => Term::StringLiteral(addr.to_string()),
        // These types do not have parser literals that can represent every wire
        // value without loss. Keep their exact CQL encoding and let
        // `term_to_cql_value` decode it against the prepared column type.
        CqlValue::Date(_)
        | CqlValue::Time(_)
        | CqlValue::Varint(_)
        | CqlValue::Decimal { .. }
        | CqlValue::Duration { .. } => Term::BlobLiteral(encode_value(v)),
        // Collections: encode back to blob bytes so the router re-decodes them.
        CqlValue::List(items) => Term::ListLiteral(items.iter().map(cql_value_to_term).collect()),
        CqlValue::Set(items) => Term::SetLiteral(items.iter().map(cql_value_to_term).collect()),
        CqlValue::Map(pairs) => Term::MapLiteral(
            pairs
                .iter()
                .map(|(k, v)| (cql_value_to_term(k), cql_value_to_term(v)))
                .collect(),
        ),
        CqlValue::Tuple(elems) => Term::TupleLiteral(
            elems
                .iter()
                .map(|e| match e {
                    Some(v) => cql_value_to_term(v),
                    None => Term::Null,
                })
                .collect(),
        ),
        // jsonb travels as its exact canonical bytes; `term_to_cql_value` refuses
        // it as a target until the CQL jsonb binding lands (T-170/T-171).
        CqlValue::Vector(_) | CqlValue::Udt(_) | CqlValue::Jsonb(_) => {
            // Opaque typed values must preserve their exact wire payload across
            // bind substitution. Re-rendering them as debug strings makes later
            // INSERT/UPDATE execution re-parse the value through the wrong type.
            Term::BlobLiteral(encode_value(v))
        }
    }
}

/// Convert raw CQL wire-format bytes for a bind value into a parser-level [`Term`].
///
/// For scalar types, parses the bytes to the appropriate typed `Term`.
/// For collection types (`Map`, `List`, `Set`), the bytes are passed through
/// as a [`Term::BlobLiteral`] so that they are stored verbatim in the SSTable
/// cell. The storage layer and read path both use the CQL wire format for
/// collections, so parsing them into structured Terms and re-serializing would
/// risk format drift (BUG-025 / BUG-026).
fn raw_bytes_to_term(cql_type: &CqlType, bytes: &[u8]) -> Term {
    match cql_type {
        // Collection types: pass bytes through unchanged for storage fidelity.
        CqlType::Blob
        | CqlType::Map(_, _)
        | CqlType::List(_)
        | CqlType::Set(_)
        | CqlType::Vector(_, _)
        | CqlType::Jsonb => Term::BlobLiteral(bytes.to_vec()),
        // All other types: decode to a typed CqlValue, then convert to Term.
        CqlType::Ascii
        | CqlType::Bigint
        | CqlType::Boolean
        | CqlType::Counter
        | CqlType::Decimal
        | CqlType::Double
        | CqlType::Float
        | CqlType::Int
        | CqlType::Timestamp
        | CqlType::Uuid
        | CqlType::Varchar
        | CqlType::Varint
        | CqlType::Timeuuid
        | CqlType::Inet
        | CqlType::Date
        | CqlType::Time
        | CqlType::Smallint
        | CqlType::Tinyint
        | CqlType::Duration
        | CqlType::Tuple(_)
        | CqlType::Udt { .. } => match decode_value(cql_type, bytes) {
            Ok(cql_value) => cql_value_into_term(cql_value),
            Err(_) => Term::BlobLiteral(bytes.to_vec()),
        },
    }
}

/// Parse bound values from the EXECUTE frame cursor and substitute them
/// into the prepared statement AST, replacing `BindMarker` nodes with
/// literal `Term` values.
///
/// The cursor should be positioned after the consistency level bytes.
/// CQL v5 EXECUTE frame layout after consistency:
///   `[int flags][short n_values]([int len][bytes value])*`
///
/// Test-only: the live QUERY/EXECUTE handlers use [`decode_query_params`], which
/// also decodes the pagination controls. This helper isolates value
/// substitution for the value-binding regression tests below.
#[cfg(test)]
fn substitute_bound_values(
    plan: &PreparedPlan,
    cursor: &[u8],
    protocol_version: u8,
) -> Result<Statement, CqlError> {
    let bound_terms = decode_bound_values(plan, cursor, protocol_version)?;
    substitute_bound_terms(plan, bound_terms.as_deref())
}

pub(crate) fn substitute_bound_terms(
    plan: &PreparedPlan,
    bound_terms: Option<&[Term]>,
) -> Result<Statement, CqlError> {
    let bound_terms = bound_terms.unwrap_or_default();
    let mut substitution_idx = 0usize;
    let mut statement =
        substitute_in_statement(&plan.statement, bound_terms, &mut substitution_idx);

    let target = match &mut statement {
        Statement::InTransaction { inner, .. } => inner.as_mut(),
        other => other,
    };
    if let Statement::Select(select) = target {
        // SELECT marker order is WHERE, ANN OF, LIMIT. This must remain aligned
        // with count_bind_markers() and analyze_prepared_columns(). The generic
        // path previously stopped after WHERE, so a range predicate declined
        // the exact-key fast path and left LIMIT ? looking like no limit at all.
        if let Some((_, ann_term)) = &mut select.ann_of {
            substitute_in_term(ann_term, bound_terms, &mut substitution_idx);
        }
        substitute_select_limit(&mut select.limit, bound_terms, &mut substitution_idx)?;
    }

    apply_unset_values(statement)
}

/// Resolve a prepared SELECT LIMIT marker to a positive literal.
///
/// Invariant: an unresolved, missing, NULL, malformed, zero, or negative LIMIT
/// never reaches the router, because the router treats a non-literal limit as
/// absent and absence is an intentionally unbounded query.
fn substitute_select_limit(
    limit: &mut Option<Limit>,
    terms: &[Term],
    idx: &mut usize,
) -> Result<(), CqlError> {
    let Some(Limit::BindMarker | Limit::NamedBindMarker(_)) = limit else {
        return Ok(());
    };

    let term = terms
        .get(*idx)
        .ok_or_else(|| CqlError::Invalid("missing prepared SELECT LIMIT value".into()))?;
    *idx += 1;

    let value = match term {
        Term::IntegerLiteral(value) => i32::try_from(*value).map_err(|_| {
            CqlError::Invalid(format!(
                "prepared SELECT LIMIT value {value} is out of range"
            ))
        })?,
        other => {
            return Err(CqlError::Invalid(format!(
                "prepared SELECT LIMIT must be an integer, got {other:?}"
            )))
        }
    };
    if value <= 0 {
        return Err(CqlError::Invalid(format!(
            "prepared SELECT LIMIT must be positive, got {value}"
        )));
    }

    *limit = Some(Limit::Literal(value));
    Ok(())
}

#[cfg(test)]
fn decode_bound_values(
    plan: &PreparedPlan,
    mut cursor: &[u8],
    protocol_version: u8,
) -> Result<Option<BoundValues>, CqlError> {
    // Query/EXECUTE parameter flags. CQL native protocol v5 (§4.1.4) widened
    // this field from a 1-byte `[byte]` to a 4-byte `[int]`. Reading the wrong
    // width misaligns the values section, so bind markers never get
    // substituted (driver sends `?` + values, server still sees the marker and
    // rejects it). Bit 0x01 = Values present.
    let flags = if protocol_version >= 0x05 {
        if cursor.remaining() < 4 {
            return Ok(None);
        }
        cursor.get_u32()
    } else {
        if cursor.remaining() < 1 {
            return Ok(None);
        }
        cursor.get_u8() as u32
    };
    let has_values = (flags & 0x01) != 0;

    if !has_values {
        return Ok(None);
    }

    // Parse [short n_values]([int len][bytes])*.
    // Per CQL v4 spec 4.1.4, values come first after flags, before
    // optional fields (page_size, paging_state, etc.).
    Ok(Some(decode_values_section(plan, &mut cursor)?))
}

/// CQL native-protocol query-parameters flag bits (§4.1.4). Shared by QUERY and
/// EXECUTE. Only the ones we act on are named.
const QP_FLAG_VALUES: u32 = 0x0001;
const QP_FLAG_PAGE_SIZE: u32 = 0x0004;
const QP_FLAG_WITH_PAGING_STATE: u32 = 0x0008;
const QP_FLAG_WITH_SERIAL_CONSISTENCY: u32 = 0x0010;
const QP_FLAG_WITH_DEFAULT_TIMESTAMP: u32 = 0x0020;

/// Decode the full QUERY/EXECUTE `<query_parameters>` section (§4.1.4),
/// returning both the bound values (if the VALUES flag is set) and the
/// pagination controls (`page_size` from flag 0x04, `paging_state` from flag
/// 0x08).
///
/// t_a0f922a3 (LIVE): the previous wire handlers only decoded VALUES and built
/// `PagingParams::default()`, so a driver's `fetch_size` / echoed cursor never
/// reached the router — the paged scan re-served page 1 forever and applied the
/// server default page instead of the client's `fetch_size`. The optional
/// fields are laid out in a FIXED order after the values section (page_size,
/// paging_state, serial_consistency, default_timestamp, keyspace, now_in_secs);
/// each is present only if its flag bit is set, so we must walk them in order
/// even for the fields we ignore, or a trailing field misaligns the read.
pub(crate) fn decode_query_params(
    plan: &PreparedPlan,
    cursor: &[u8],
    protocol_version: u8,
) -> Result<(Option<BoundValues>, crate::paging::PagingParams), CqlError> {
    let mut c = cursor;

    // <flags>: [int] in v5+, [byte] in v3/v4.
    let flags = if protocol_version >= 0x05 {
        if c.remaining() < 4 {
            return Ok((None, crate::paging::PagingParams::default()));
        }
        c.get_u32()
    } else {
        if c.remaining() < 1 {
            return Ok((None, crate::paging::PagingParams::default()));
        }
        c.get_u8() as u32
    };

    // <values>: consumed first so the optional fields that follow stay aligned.
    let bound_terms = if (flags & QP_FLAG_VALUES) != 0 {
        Some(decode_values_section(plan, &mut c)?)
    } else {
        None
    };

    // <page_size>: [int].
    let page_size = if (flags & QP_FLAG_PAGE_SIZE) != 0 {
        if c.remaining() < 4 {
            return Err(CqlError::Protocol(
                "query parameters: truncated page_size".into(),
            ));
        }
        Some(c.get_i32())
    } else {
        None
    };

    // <paging_state>: [bytes] — [int len] then `len` bytes (len < 0 = null).
    let paging_state = if (flags & QP_FLAG_WITH_PAGING_STATE) != 0 {
        if c.remaining() < 4 {
            return Err(CqlError::Protocol(
                "query parameters: truncated paging_state length".into(),
            ));
        }
        let len = c.get_i32();
        if len < 0 {
            None
        } else {
            let len = len as usize;
            if c.remaining() < len {
                return Err(CqlError::Protocol(
                    "query parameters: truncated paging_state bytes".into(),
                ));
            }
            let bytes = c[..len].to_vec();
            c.advance(len);
            Some(bytes)
        }
    } else {
        None
    };

    // We do not consume serial_consistency / default_timestamp here — they are
    // the LAST optional fields we could touch and nothing after them is read,
    // so ignoring their trailing bytes is safe. Named only to document the wire
    // order for a future reader who adds a field after paging_state.
    let _ = (
        QP_FLAG_WITH_SERIAL_CONSISTENCY,
        QP_FLAG_WITH_DEFAULT_TIMESTAMP,
    );

    Ok((
        bound_terms,
        crate::paging::PagingParams {
            page_size,
            paging_state,
        },
    ))
}

/// Decode ONLY the pagination controls (`page_size` / `paging_state`) from a
/// QUERY `<query_parameters>` section for a statement with no bind values (the
/// paged-`SELECT` scan shape). Shares [`decode_query_params`] so the live wire
/// decode and the paged-scan round-trip tests exercise the exact same parser —
/// closing the fidelity gap where prior fixes populated `PagingParams` by hand
/// and so never caught that the wire path dropped it (t_a0f922a3).
///
/// Test-only: the live handlers call [`decode_query_params`] directly (they
/// already hold a `PreparedPlan`); this convenience wrapper exists for the
/// paged-scan round-trip tests, which have no plan.
#[cfg(test)]
pub(crate) fn decode_query_paging(
    cursor: &[u8],
    protocol_version: u8,
) -> Result<crate::paging::PagingParams, CqlError> {
    // An empty plan is sufficient: a paged SELECT scan carries no bind values,
    // so the VALUES branch (the only consumer of `plan`) is never taken.
    let empty_plan = PreparedPlan {
        id: [0u8; 16],
        query: String::new(),
        statement: crate::parser::parse("SELECT * FROM s.t").expect("static parse"),
        keyspace: None,
        result_columns: Vec::new(),
        bound_columns: Vec::new(),
        pk_indexes: Vec::new(),
        table_keyspace: String::new(),
        table_name: String::new(),
    };
    let (_bound, paging) = decode_query_params(&empty_plan, cursor, protocol_version)?;
    Ok(paging)
}

// Keep two scalar binds inline and spill wider statements without a limit.
type BoundValues = smallvec::SmallVec<[Term; 2]>;

/// Decode the `<values>` sub-section (`[short n]([int len][bytes])*`) starting
/// at `cursor` (which is positioned right after the flags/VALUES bit). Advances
/// `cursor` past the consumed bytes so the caller can read the fields that
/// follow (page_size, paging_state, ...). Shared by the value-binding tests and
/// [`decode_query_params`].
fn decode_values_section(plan: &PreparedPlan, cursor: &mut &[u8]) -> Result<BoundValues, CqlError> {
    if cursor.remaining() < 2 {
        return Err(CqlError::Protocol("EXECUTE: truncated values count".into()));
    }
    let n_values = cursor.get_u16() as usize;

    let mut bound_terms = BoundValues::with_capacity(n_values);
    for i in 0..n_values {
        if cursor.remaining() < 4 {
            return Err(CqlError::Protocol("EXECUTE: truncated value length".into()));
        }
        let val_len = cursor.get_i32();
        if let Some(absent) = absent_value(val_len, "EXECUTE")? {
            bound_terms.push(absent);
        } else {
            let val_len = val_len as usize;
            if cursor.remaining() < val_len {
                return Err(CqlError::Protocol("EXECUTE: truncated value bytes".into()));
            }
            let val_bytes = &cursor[..val_len];
            cursor.advance(val_len);

            let cql_type = if i < plan.bound_columns.len() {
                &plan.bound_columns[i].1
            } else {
                &CqlType::Blob
            };
            bound_terms.push(raw_bytes_to_term(cql_type, val_bytes));
        }
    }
    Ok(bound_terms)
}

/// Substitute bound values for a single statement inside a BATCH.
///
/// BATCH per-statement values use a *different* framing than QUERY/EXECUTE:
/// there is **no leading flags byte** — the section is just
/// `[short n_values]([int len][bytes value])*` (CQL v4/v5 §4.1.7). The cursor
/// is advanced past the consumed values so the caller can continue parsing the
/// next statement (or the trailing consistency level).
fn substitute_batch_values(plan: &PreparedPlan, cursor: &mut &[u8]) -> Result<Statement, CqlError> {
    if cursor.remaining() < 2 {
        return Ok(plan.statement.clone());
    }
    let n_values = cursor.get_u16() as usize;

    let mut bound_terms: Vec<Term> = Vec::with_capacity(n_values);
    for i in 0..n_values {
        if cursor.remaining() < 4 {
            return Err(CqlError::Protocol("BATCH: truncated value length".into()));
        }
        let val_len = cursor.get_i32();
        if let Some(absent) = absent_value(val_len, "BATCH")? {
            bound_terms.push(absent);
        } else {
            let val_len = val_len as usize;
            if cursor.remaining() < val_len {
                return Err(CqlError::Protocol("BATCH: truncated value bytes".into()));
            }
            let val_bytes = &cursor[..val_len];
            cursor.advance(val_len);

            let cql_type = if i < plan.bound_columns.len() {
                &plan.bound_columns[i].1
            } else {
                &CqlType::Blob
            };
            bound_terms.push(raw_bytes_to_term(cql_type, val_bytes));
        }
    }

    let mut substitution_idx = 0usize;
    apply_unset_values(substitute_in_statement(
        &plan.statement,
        &bound_terms,
        &mut substitution_idx,
    ))
}

/// The `[value]` lengths that carry no bytes (native protocol v4 §3): -1 is
/// null and -2 is "not set". Returns `None` for a length that carries bytes.
/// Any other negative length is malformed and refused: reading it as null
/// would write a null the client never sent.
fn absent_value(len: i32, frame: &str) -> Result<Option<Term>, CqlError> {
    match len {
        -1 => Ok(Some(Term::Null)),
        -2 => Ok(Some(Term::Unset)),
        len if len < 0 => Err(CqlError::Protocol(format!(
            "{frame}: invalid value length {len} (only -1 null and -2 unset are defined)"
        ))),
        _ => Ok(None),
    }
}

/// Give bound "not set" values their meaning (t_55203bf0).
///
/// An unset INSERT value or SET assignment is not a write: it is dropped, so
/// the stored cell is left as it was (Cassandra 5.0 behaviour). An unset
/// `USING TIMESTAMP`/`TTL` means the clause is absent. An unset `USING DEADLINE`
/// stays in the statement and is refused when it is routed. Anywhere else (a key
/// or other WHERE restriction, an IF condition, a map key, a SELECT) "not
/// set" has no meaning and the statement is refused naming the column.
///
/// Before this, the decoder read length -2 as null, so a driver skipping a
/// column with UNSET deleted the stored value.
pub(crate) fn apply_unset_values(statement: Statement) -> Result<Statement, CqlError> {
    match statement {
        Statement::Insert(insert) => unset_in_insert(insert).map(Statement::Insert),
        Statement::Update(update) => unset_in_update(update).map(Statement::Update),
        Statement::InTransaction { txn_id, inner } => Ok(Statement::InTransaction {
            txn_id,
            inner: Box::new(apply_unset_values(*inner)?),
        }),
        Statement::Batch(mut batch) => {
            clear_unset_clause(&mut batch.using_timestamp);
            batch.statements = std::mem::take(&mut batch.statements)
                .into_iter()
                .map(apply_unset_values)
                .collect::<Result<_, _>>()?;
            Ok(Statement::Batch(batch))
        }
        other => {
            refuse_unset_in(&other)?;
            Ok(other)
        }
    }
}

fn unset_in_insert(mut insert: InsertStatement) -> Result<InsertStatement, CqlError> {
    let (columns, values): (Vec<String>, Vec<Term>) = std::mem::take(&mut insert.columns)
        .into_iter()
        .zip(std::mem::take(&mut insert.values))
        .filter(|(_, value)| *value != Term::Unset)
        .unzip();
    insert.columns = columns;
    insert.values = values;
    clear_unset_clause(&mut insert.using_timestamp);
    clear_unset_clause(&mut insert.using_ttl);
    Ok(insert)
}

fn unset_in_update(mut update: UpdateStatement) -> Result<UpdateStatement, CqlError> {
    let mut kept = Vec::with_capacity(update.assignments.len());
    for assignment in std::mem::take(&mut update.assignments) {
        match &assignment {
            Assignment::Field { value, .. }
            | Assignment::Simple { value, .. }
            | Assignment::Prepend { value, .. }
            | Assignment::Add { value, .. }
            | Assignment::Sub { value, .. }
            | Assignment::Element { value, .. }
                if *value == Term::Unset => {}
            Assignment::Element { column, key, .. } if *key == Term::Unset => {
                return Err(unset_refusal(column, "a collection element key"));
            }
            _ => kept.push(assignment),
        }
    }
    update.assignments = kept;
    clear_unset_clause(&mut update.using_timestamp);
    clear_unset_clause(&mut update.using_ttl);
    refuse_unset_restrictions(&update.where_clauses, &update.if_conditions)?;
    Ok(update)
}

fn clear_unset_clause(clause: &mut Option<Term>) {
    if clause.as_ref() == Some(&Term::Unset) {
        *clause = None;
    }
}

/// Refuse an unset value in a statement where none can be dropped.
fn refuse_unset_in(statement: &Statement) -> Result<(), CqlError> {
    match statement {
        Statement::Select(select) => refuse_unset_restrictions(&select.where_clauses, &[]),
        Statement::Delete(delete) => {
            if delete.using_timestamp.as_ref() == Some(&Term::Unset) {
                return Err(unset_refusal("USING TIMESTAMP", "a DELETE timestamp"));
            }
            refuse_unset_restrictions(&delete.where_clauses, &delete.if_conditions)
        }
        _ => Ok(()),
    }
}

fn refuse_unset_restrictions(
    where_clauses: &[WhereClause],
    if_conditions: &[IfCondition],
) -> Result<(), CqlError> {
    if let Some(wc) = where_clauses.iter().find(|wc| wc.value == Term::Unset) {
        return Err(unset_refusal(&wc.column, "a WHERE restriction"));
    }
    if let Some(cond) = if_conditions.iter().find(|c| c.value == Term::Unset) {
        return Err(unset_refusal(&cond.column, "an IF condition"));
    }
    Ok(())
}

fn unset_refusal(column: &str, role: &str) -> CqlError {
    CqlError::Invalid(format!(
        "Invalid unset value for column {column}: an unset value cannot be {role}"
    ))
}

/// Recursively walk a statement and replace `Term::BindMarker` with bound terms.
pub(crate) fn substitute_in_statement(
    stmt: &Statement,
    terms: &[Term],
    idx: &mut usize,
) -> Statement {
    match stmt {
        Statement::Select(s) => {
            let mut s = s.clone();
            for wc in &mut s.where_clauses {
                substitute_in_term(&mut wc.value, terms, idx);
            }
            Statement::Select(s)
        }
        Statement::Insert(i) => {
            let mut i = i.clone();
            // VALUES first, then USING TIMESTAMP/TTL — must match
            // `count_bind_markers` and `analyze_prepared_columns` order.
            for val in &mut i.values {
                substitute_in_term(val, terms, idx);
            }
            if let Some(t) = i.using_timestamp.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            if let Some(t) = i.using_ttl.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            if let Some(t) = i.using_deadline.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            Statement::Insert(i)
        }
        Statement::Update(u) => {
            let mut u = u.clone();
            // UPDATE syntactic order: USING TIMESTAMP/TTL, then SET, then WHERE, then IF.
            if let Some(t) = u.using_timestamp.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            if let Some(t) = u.using_ttl.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            if let Some(t) = u.using_deadline.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            for assignment in &mut u.assignments {
                match assignment {
                    Assignment::Field { value, .. } | Assignment::Simple { value, .. } => {
                        substitute_in_term(value, terms, idx)
                    }
                    Assignment::Prepend { value, .. } | Assignment::Add { value, .. } => {
                        substitute_in_term(value, terms, idx)
                    }
                    Assignment::Sub { value, .. } => substitute_in_term(value, terms, idx),
                    Assignment::Element { key, value, .. } => {
                        substitute_in_term(key, terms, idx);
                        substitute_in_term(value, terms, idx);
                    }
                }
            }
            for wc in &mut u.where_clauses {
                substitute_in_term(&mut wc.value, terms, idx);
            }
            for cond in &mut u.if_conditions {
                substitute_in_term(&mut cond.value, terms, idx);
            }
            Statement::Update(u)
        }
        Statement::Delete(d) => {
            let mut d = d.clone();
            // DELETE syntactic order: selection (`m[?]`), USING TIMESTAMP,
            // then WHERE, then IF. Must match `count_bind_markers` and
            // `analyze_prepared_columns` (t_9f4fed77).
            for target in &mut d.columns {
                if let DeleteTarget::MapElement { key, .. } = target {
                    substitute_in_term(key, terms, idx);
                }
            }
            if let Some(t) = d.using_timestamp.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            if let Some(t) = d.using_deadline.as_mut() {
                substitute_in_term(t, terms, idx);
            }
            for wc in &mut d.where_clauses {
                substitute_in_term(&mut wc.value, terms, idx);
            }
            for cond in &mut d.if_conditions {
                substitute_in_term(&mut cond.value, terms, idx);
            }
            Statement::Delete(d)
        }
        // The batch's own clause first, then each member in its own order.
        Statement::Batch(b) => {
            let mut using_timestamp = b.using_timestamp.clone();
            let mut using_deadline = b.using_deadline.clone();
            for t in [&mut using_timestamp, &mut using_deadline]
                .into_iter()
                .flatten()
            {
                substitute_in_term(t, terms, idx);
            }
            Statement::Batch(crate::ast::BatchStatement {
                batch_type: b.batch_type,
                statements: b
                    .statements
                    .iter()
                    .map(|member| substitute_in_statement(member, terms, idx))
                    .collect(),
                using_timestamp,
                using_deadline,
            })
        }
        // The wrapper carries no markers of its own (the id is a literal), so
        // the values bind into the scoped statement in its own marker order.
        Statement::InTransaction { txn_id, inner } => Statement::InTransaction {
            txn_id: txn_id.clone(),
            inner: Box::new(substitute_in_statement(inner, terms, idx)),
        },
        // For other statement types, return as-is.
        other => other.clone(),
    }
}

/// Replace a `Term::BindMarker` with the next bound term from the list.
/// Recurses into nested terms (lists, maps, sets, tuples).
fn substitute_in_term(term: &mut Term, terms: &[Term], idx: &mut usize) {
    match term {
        Term::BindMarker(_) if *idx < terms.len() => {
            *term = terms[*idx].clone();
            *idx += 1;
        }
        Term::InList(items)
        | Term::ListLiteral(items)
        | Term::SetLiteral(items)
        | Term::TupleLiteral(items) => {
            for item in items.iter_mut() {
                substitute_in_term(item, terms, idx);
            }
        }
        Term::TupleRestriction { values, .. } => {
            for value in values.iter_mut() {
                substitute_in_term(value, terms, idx);
            }
        }
        Term::MapLiteral(entries) => {
            for (k, v) in entries.iter_mut() {
                substitute_in_term(k, terms, idx);
                substitute_in_term(v, terms, idx);
            }
        }
        Term::FunctionCall { args, .. } => {
            for arg in args.iter_mut() {
                substitute_in_term(arg, terms, idx);
            }
        }
        // Literal values — nothing to substitute.
        _ => {}
    }
}

/// Extract keyspace and table name from a statement for prepared metadata.
fn extract_keyspace_table(
    stmt: &crate::ast::Statement,
    current_keyspace: &Option<String>,
) -> (String, String) {
    use crate::ast::Statement;
    let default_ks = current_keyspace.clone().unwrap_or_default();

    match transaction_scoped_inner(stmt) {
        Statement::Select(s) => (
            s.keyspace.clone().unwrap_or_else(|| default_ks.clone()),
            s.table.clone(),
        ),
        Statement::Insert(i) => (
            i.keyspace.clone().unwrap_or_else(|| default_ks.clone()),
            i.table.clone(),
        ),
        Statement::Update(u) => (
            u.keyspace.clone().unwrap_or_else(|| default_ks.clone()),
            u.table.clone(),
        ),
        Statement::Delete(d) => (
            d.keyspace.clone().unwrap_or_else(|| default_ks.clone()),
            d.table.clone(),
        ),
        // PREPARE reports one table. A batch over several has none to report,
        // so its markers stay unresolved and PREPARE refuses it.
        Statement::Batch(b) => {
            let mut tables = b
                .statements
                .iter()
                .map(|member| extract_keyspace_table(member, current_keyspace));
            match tables.next() {
                Some(first) if tables.all(|other| other == first) => first,
                _ => (default_ks, String::new()),
            }
        }
        _ => (default_ks, String::new()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A request the connection sheds at the in-flight limit must appear in the
    /// exported error series. Before this, the server replied
    /// ERROR(Overloaded("request backpressure")) and counted nothing, so a node
    /// refusing tens of thousands of requests reported
    /// `ferrosa_cql_requests_total{outcome="error"} 0` — an operator saw a
    /// healthy node while every client saw failures.
    ///
    /// This drives the real accounting function, so it fails if the recording is
    /// removed from the shedding path rather than merely being absent from this
    /// test.
    #[test]
    fn a_request_shed_at_the_in_flight_limit_is_counted_as_an_error() {
        let peer: std::net::SocketAddr = "127.0.0.1:9042".parse().expect("valid socket addr");
        let before =
            request_total("ferrosa_cql_requests_total{kind=\"execute\",outcome=\"error\"}");

        note_shed_request(Opcode::Execute, peer);

        let after = request_total("ferrosa_cql_requests_total{kind=\"execute\",outcome=\"error\"}");
        assert_eq!(
            after,
            before + 1.0,
            "a shed request must increment the exported error series"
        );
    }

    /// The converse: control opcodes are never admitted against the request
    /// limit, so shedding one must not pollute the data-request error series.
    #[test]
    fn shedding_a_control_opcode_does_not_count_as_a_request_error() {
        let peer: std::net::SocketAddr = "127.0.0.1:9042".parse().expect("valid socket addr");
        let before = request_total("ferrosa_cql_requests_total{kind=\"query\",outcome=\"error\"}");

        note_shed_request(Opcode::Options, peer);

        let after = request_total("ferrosa_cql_requests_total{kind=\"query\",outcome=\"error\"}");
        assert_eq!(after, before, "OPTIONS is not a data request");
    }

    /// Read one exported series from the process-wide metric registry.
    fn request_total(series: &str) -> f64 {
        let mut out = String::new();
        request_metrics::render_prometheus(&mut out);
        out.lines()
            .find_map(|line| {
                line.strip_prefix(series)?
                    .strip_prefix(' ')?
                    .trim()
                    .parse()
                    .ok()
            })
            .unwrap_or(0.0)
    }

    #[test]
    fn a_reply_carrying_an_error_opcode_is_an_error_outcome_and_anything_else_is_ok() {
        use request_metrics::Outcome;
        let empty = || BytesMut::new();
        assert_eq!(
            request_outcome(&HandleResult::Reply(Opcode::Error, empty())),
            Outcome::Error
        );
        assert_eq!(
            request_outcome(&HandleResult::Close(Opcode::Error, empty())),
            Outcome::Error
        );
        assert_eq!(
            request_outcome(&HandleResult::Reply(Opcode::Result, empty())),
            Outcome::Ok
        );
        assert_eq!(request_outcome(&HandleResult::CloseNow), Outcome::Ok);
    }

    #[test]
    fn consensus_failure_gates_data_opcodes_but_keeps_protocol_responsive() {
        for opcode in [
            Opcode::Query,
            Opcode::Prepare,
            Opcode::Execute,
            Opcode::Batch,
        ] {
            let err = consensus_gate_error(false, opcode)
                .unwrap_or_else(|| panic!("{opcode:?} must fail after consensus stops"));
            assert!(matches!(
                err.kind(),
                crate::error::CqlErrorKind::Overloaded(_)
            ));
        }

        assert!(consensus_gate_error(false, Opcode::Options).is_none());
        assert!(consensus_gate_error(false, Opcode::Register).is_none());
        assert!(consensus_gate_error(true, Opcode::Query).is_none());
    }

    #[test]
    fn ready_prepare_uses_concurrent_request_path() {
        assert!(is_request_opcode(Opcode::Prepare));
        assert!(dispatches_concurrently(Opcode::Prepare));
    }

    /// t_a0f922a3 LIVE bug — the exact fidelity gap that made 3 prior fixes
    /// pass locally and fail live: the router's paged-scan arm was correct, but
    /// the wire QUERY/EXECUTE handler NEVER decoded the `page_size` (flag 0x04)
    /// or `paging_state` (flag 0x08) query-parameters fields — it built
    /// `PagingParams::default()`. So the python driver's `fetch_size=2000`
    /// resolved to the 5000-row default page, and the client-echoed cursor was
    /// silently dropped: page 2 re-served page 1 forever (has_more stuck True).
    ///
    /// This asserts the wire decoder now surfaces BOTH fields from a real
    /// v5 query-parameters payload. Revert-to-confirm: with the decode reverted
    /// to `PagingParams::default()`, both assertions fail (page_size None,
    /// paging_state None) — the live signature.
    #[test]
    fn query_params_decode_extracts_page_size_and_paging_state_v5() {
        // v5 query parameters (§4.1.4):
        //   [int flags][... values ...][int page_size][bytes paging_state]
        // flags = 0x04 (page_size) | 0x08 (paging_state), no values.
        let cursor_state = vec![0xDEu8, 0xAD, 0xBE, 0xEF]; // opaque prior cursor bytes
        let mut payload = Vec::new();
        payload.extend_from_slice(&(0x04u32 | 0x08u32).to_be_bytes()); // 4-byte flags
        payload.extend_from_slice(&2000i32.to_be_bytes()); // page_size = fetch_size
        payload.extend_from_slice(&(cursor_state.len() as i32).to_be_bytes()); // [bytes] len
        payload.extend_from_slice(&cursor_state); // paging_state bytes

        let plan = make_plan("SELECT pk, ck FROM ks.t", vec![]);
        let (bound, paging) = decode_query_params(&plan, &payload, 5).unwrap();

        assert!(bound.is_none(), "no VALUES flag set");
        assert_eq!(
            paging.page_size,
            Some(2000),
            "fetch_size must survive the wire; a None here is the live 5000-default bug"
        );
        assert_eq!(
            paging.paging_state.as_deref(),
            Some(cursor_state.as_slice()),
            "the client-echoed cursor must survive the wire; None here re-serves page 1 forever"
        );
    }

    /// v4 form uses a 1-byte flags field; the same fields must still decode.
    #[test]
    fn query_params_decode_extracts_page_size_and_paging_state_v4() {
        let cursor_state = vec![1u8, 2, 3];
        let mut payload = Vec::new();
        payload.push(0x04 | 0x08); // 1-byte flags: page_size + paging_state
        payload.extend_from_slice(&500i32.to_be_bytes());
        payload.extend_from_slice(&(cursor_state.len() as i32).to_be_bytes());
        payload.extend_from_slice(&cursor_state);

        let plan = make_plan("SELECT pk, ck FROM ks.t", vec![]);
        let (bound, paging) = decode_query_params(&plan, &payload, 4).unwrap();
        assert!(bound.is_none());
        assert_eq!(paging.page_size, Some(500));
        assert_eq!(
            paging.paging_state.as_deref(),
            Some(cursor_state.as_slice())
        );
    }

    /// Values + page_size together: the values section is consumed first, then
    /// page_size — proving cursor alignment across both optional fields.
    #[test]
    fn query_params_decode_values_then_page_size() {
        let plan = make_plan(
            "INSERT INTO ks.t (id, name) VALUES (?, ?)",
            vec![("id", CqlType::Int), ("name", CqlType::Varchar)],
        );
        let mut payload = Vec::new();
        payload.extend_from_slice(&(0x01u32 | 0x04u32).to_be_bytes()); // VALUES | PAGE_SIZE
        payload.extend_from_slice(&2u16.to_be_bytes()); // n_values
        payload.extend_from_slice(&4i32.to_be_bytes());
        payload.extend_from_slice(&7i32.to_be_bytes());
        let name = b"alice";
        payload.extend_from_slice(&(name.len() as i32).to_be_bytes());
        payload.extend_from_slice(name);
        payload.extend_from_slice(&123i32.to_be_bytes()); // page_size

        let (bound, paging) = decode_query_params(&plan, &payload, 5).unwrap();
        assert!(bound.is_some(), "VALUES flag set");
        assert_eq!(paging.page_size, Some(123));
        assert!(paging.paging_state.is_none());
    }

    /// No paging flags → empty PagingParams (the un-paged SELECT default-page
    /// path in the router still applies its own bound).
    #[test]
    fn query_params_decode_no_paging_flags() {
        let plan = make_plan("SELECT * FROM ks.t", vec![]);
        let mut payload = Vec::new();
        payload.extend_from_slice(&0u32.to_be_bytes()); // no flags
        let (bound, paging) = decode_query_params(&plan, &payload, 5).unwrap();
        assert!(bound.is_none());
        assert!(paging.page_size.is_none());
        assert!(paging.paging_state.is_none());
    }

    #[test]
    fn ready_query_stays_on_ordered_connection_path() {
        assert!(is_request_opcode(Opcode::Query));
        assert!(!dispatches_concurrently(Opcode::Query));
    }

    #[test]
    fn redact_cql_secrets_removes_password_literals() {
        // PASSWORD = '...'  (ROLE form)
        let r = redact_cql_secrets("CREATE ROLE x WITH PASSWORD = 'sup3rSecret' AND LOGIN = true");
        assert!(!r.contains("sup3rSecret"), "secret leaked: {r}");
        assert!(r.contains("'<redacted>'"));
        assert!(r.contains("LOGIN = true"));

        // PASSWORD '...'  (legacy USER form, no '=') + trailing keyword.
        let r2 = redact_cql_secrets("CREATE USER y WITH PASSWORD 'pw1' SUPERUSER");
        assert!(!r2.contains("pw1"), "secret leaked: {r2}");
        assert!(r2.ends_with("SUPERUSER"));

        // HASHED PASSWORD hash.
        let r3 = redact_cql_secrets("ALTER ROLE z WITH HASHED PASSWORD = '$2a$10$abcXYZ'");
        assert!(!r3.contains("$2a$10$abcXYZ"), "hash leaked: {r3}");

        // Embedded '' escape inside the literal.
        let r4 = redact_cql_secrets("CREATE ROLE q WITH PASSWORD = 'a''b' AND LOGIN = true");
        assert!(!r4.contains("a''b"), "escaped-quote secret leaked: {r4}");
        assert!(r4.contains("LOGIN = true"));

        // No password — unchanged.
        let q = "SELECT * FROM t WHERE id = 1";
        assert_eq!(redact_cql_secrets(q), q);
        // 'password' as a substring of an identifier must not trigger redaction.
        let q2 = "SELECT password_changed FROM t";
        assert_eq!(redact_cql_secrets(q2), q2);
    }

    fn build_minimal_schema_for_test() -> Arc<ferrosa_schema::Schema> {
        use ferrosa_schema::audit::TestAuditSink;
        use ferrosa_schema::{
            AuthMethod, DeploymentMode, EnvSecretsProvider, PasswordHasher, PasswordPolicy,
            RateLimitConfig, Schema, SchemaConfig,
        };
        let schema = Schema::new(SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        })
        .unwrap();
        ferrosa_schema::auth::bootstrap::seed_default_roles(&schema).unwrap();
        Arc::new(schema)
    }

    fn shared_state_for_prepare_tests() -> (SharedState, tempfile::TempDir) {
        use arc_swap::ArcSwap;
        use ferrosa_cluster::{DdlPath, ModeController, WritePath};
        use ferrosa_schema::audit::TestAuditSink;
        use ferrosa_schema::{
            AuthMethod, DeploymentMode, EnvSecretsProvider, NodeConfig, PasswordHasher,
            PasswordPolicy, RateLimitConfig, Schema, SchemaConfig,
        };
        use ferrosa_storage::{
            CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig,
            SyncStrategyConfig,
        };

        let dir = tempfile::TempDir::new().unwrap();
        let engine_config = StorageEngineConfig {
            commit_log: CommitLogConfig {
                segment_size: 4096,
                max_segment_age: std::time::Duration::from_secs(60),
                sync_strategy: SyncStrategyConfig::Batch,
                batch: Default::default(),
                log_dir: dir.path().join("commitlog"),
                checkpoint_dir: dir.path().join("commitlog"),
                archive: None,
            },
            compaction: CompactionConfig::from_env(dir.path().join("compaction")),
            object_store: None,
            local_cache_max_bytes: 1024 * 1024,
            local_disk_free_reserve_bytes: 0,
            flush_threshold_bytes: 4096,
            memtable_backpressure_bytes: u64::MAX,
            flush_max_age_secs: 5,
            data_dir: dir.path().to_path_buf(),
            index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
            auth_enabled: false,
            auth_warn: false,
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
            write_verify: false,
        };
        let engine = Arc::new(StorageEngine::new(engine_config, None).unwrap());
        let schema = Arc::new(
            Schema::new(SchemaConfig {
                hasher: PasswordHasher::Bcrypt { cost: 4 },
                password_policy: PasswordPolicy::permissive(),
                auth_method: AuthMethod::Password,
                rate_limit: RateLimitConfig::default(),
                audit_sink: Box::new(TestAuditSink::new()),
                secrets: Box::new(EnvSecretsProvider),
                mode: DeploymentMode::Development,
            })
            .unwrap(),
        );
        let node_config = Arc::new(NodeConfig {
            cluster_name: "test".into(),
            data_center: "datacenter1".into(),
            rack: "rack1".into(),
            rpc_port: 9042,
            host_id: uuid::Uuid::new_v4(),
            listen_address: "127.0.0.1".parse().unwrap(),
            listen_port: 7000,
            broadcast_address: "127.0.0.1".parse().unwrap(),
            broadcast_port: 7000,
            rpc_address: "127.0.0.1".parse().unwrap(),
            internal_rpc_address: "127.0.0.1".parse().unwrap(),
            internal_rpc_port: 9042,
            tokens: vec![],
        });
        let mode_controller = ModeController::standalone_for_test(schema.clone(), engine.clone());
        let udf_executor =
            Arc::new(ferrosa_udf::UdfExecutor::new(ferrosa_udf::SandboxConfig::default()).unwrap());

        (
            SharedState {
                core: Arc::new(ferrosa_session::SessionCore {
                    engine: engine.clone(),
                    schema: schema.clone(),
                    node_config,
                    cluster_state: Arc::new(ArcSwap::from_pointee(
                        ferrosa_cluster::ClusterStateHolder::Standalone,
                    )),
                    write_path: Arc::new(ArcSwap::from_pointee(WritePath::direct(engine.clone()))),
                    ddl_path: Arc::new(ArcSwap::from_pointee(DdlPath::Direct { schema, engine })),
                    udf_executor,
                    mode_controller,
                    auth_warn: false,
                    peer_manager: None,
                    accord_clock: None,
                    accord_state: ferrosa_cluster::accord::empty_accord_state_slot(),
                }),
                prepared_cache: Arc::new(PreparedCache::new(1024 * 1024)),
                param_cache: None,
                connection_tracker: Arc::new(ConnectionTracker::new()),
                query_tracker: Arc::new(crate::virtual_tables::QueryTracker::new()),
                full_scan_tracker: Arc::new(crate::virtual_tables::FullScanTracker::new()),
                index_usage_tracker: Arc::new(crate::virtual_tables::IndexUsageTracker::new()),
                table_access_tracker: std::sync::Arc::new(
                    crate::virtual_tables::TableAccessTracker::new(),
                ),
                event_sender: tokio::sync::broadcast::channel(64).0,
                last_schema_event: tokio::sync::watch::channel(None).0,
                cql_metrics: Arc::new(crate::observability::CqlMetrics::new()),
                topology_policy: crate::topology::ClientTopologyPolicy::default(),
                txn_registry: std::sync::Arc::new(parking_lot::Mutex::new(
                    crate::txn_registry::TransactionRegistry::default(),
                )),
                result_cursors: Default::default(),
            },
            dir,
        )
    }

    #[test]
    fn json_dml_prepare_describes_one_text_column() {
        let (state, _dir) = shared_state_for_prepare_tests();
        let stmt = parser::parse("SELECT JSON a, b FROM ks.items WHERE id = ?").unwrap();
        let (_, columns) = analyze_prepared_columns(&stmt, "ks", "items", &state);
        assert_eq!(columns, vec![("[json]".to_string(), CqlType::Varchar)]);
    }

    #[test]
    fn prepare_metadata_resolves_system_schema_keyspace_bind_marker() {
        let (state, _dir) = shared_state_for_prepare_tests();
        let stmt = parser::parse(
            "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?",
        )
        .unwrap();

        let (bound_columns, result_columns) =
            analyze_prepared_columns(&stmt, "system_schema", "keyspaces", &state);

        assert_eq!(
            bound_columns,
            vec![("keyspace_name".to_string(), CqlType::Varchar)]
        );
        assert_eq!(
            result_columns,
            vec![("keyspace_name".to_string(), CqlType::Varchar)]
        );
    }

    #[tokio::test]
    async fn prepare_returns_cached_plan_without_reparsing() {
        let (state, _dir) = shared_state_for_prepare_tests();
        let query = "not valid cql but already cached";
        let id = PreparedCache::compute_id(query);
        let cached_stmt = parser::parse("SELECT keyspace_name FROM system_schema.keyspaces")
            .expect("cached statement");
        state.prepared_cache.insert(PreparedPlan {
            id,
            query: query.to_string(),
            statement: cached_stmt,
            keyspace: None,
            result_columns: vec![("keyspace_name".to_string(), CqlType::Varchar)],
            bound_columns: Vec::new(),
            pk_indexes: Vec::new(),
            table_keyspace: "system_schema".to_string(),
            table_name: "keyspaces".to_string(),
        });

        let mut body = BytesMut::new();
        body.put_i32(query.len() as i32);
        body.put_slice(query.as_bytes());

        let result = handle_prepare(&mut None, &mut None, &state, &body.freeze(), 4).await;
        match result {
            HandleResult::Reply(Opcode::Result, body) => {
                assert_eq!(&body[0..4], &0x0004i32.to_be_bytes());
                let id_len = u16::from_be_bytes(body[4..6].try_into().unwrap()) as usize;
                assert_eq!(id_len, 16);
                assert_eq!(&body[6..22], &id);
            }
            _ => panic!("expected cached PREPARE result"),
        }
    }

    #[tokio::test]
    async fn execute_v5_consumes_result_metadata_id_short_bytes_before_query_params() {
        let (state, _dir) = shared_state_for_prepare_tests();
        let query = "SELECT keyspace_name FROM system_schema.keyspaces";
        let id = PreparedCache::compute_id(query);
        state.prepared_cache.insert(PreparedPlan {
            id,
            query: query.to_string(),
            statement: parser::parse(query).expect("select parses"),
            keyspace: None,
            result_columns: vec![("keyspace_name".to_string(), CqlType::Varchar)],
            bound_columns: Vec::new(),
            pk_indexes: Vec::new(),
            table_keyspace: "system_schema".to_string(),
            table_name: "keyspaces".to_string(),
        });

        let mut body = BytesMut::new();
        body.put_u16(16);
        body.put_slice(&id);
        body.put_u16(4); // v5 [short bytes] result_metadata_id length
        body.put_slice(&[0, 0, 0, 1]); // would be misread as v5 flags if not skipped
        body.put_u16(0x0001); // consistency ONE
        body.put_u32(0); // v5 query flags: no values

        let result = handle_execute(
            &mut None,
            &mut None,
            &state,
            &body.freeze(),
            "127.0.0.1:9042".parse().unwrap(),
            5,
            &ConnTxnShim::from_env(),
        )
        .await;

        match result {
            HandleResult::Reply(Opcode::Result, _) => {}
            HandleResult::Reply(Opcode::Error, body) => {
                panic!("v5 execute result_metadata_id was misparsed as an error: {body:?}");
            }
            _ => panic!("expected EXECUTE result reply"),
        }
    }

    #[tokio::test]
    async fn registered_connection_schema_event_forwarder_emits_event_frame() {
        let (state, _dir) = shared_state_for_prepare_tests();
        let state = Arc::new(state);
        let (event_tx, mut event_rx) = tokio::sync::mpsc::channel(1);
        let cancel = CancellationToken::new();
        spawn_schema_event_forwarder(state.clone(), event_tx, 0x85, cancel.clone());

        state
            .event_sender
            .send(CqlEvent::SchemaChange {
                change_type: crate::event::SchemaChangeType::Created,
                target: crate::event::SchemaTarget::Table,
                keyspace: "ks".to_string(),
                name: Some("tbl".to_string()),
            })
            .expect("event broadcast should have a subscriber");

        let frame = tokio::time::timeout(std::time::Duration::from_secs(1), event_rx.recv())
            .await
            .expect("event frame should arrive")
            .expect("event channel should remain open");
        cancel.cancel();

        assert_eq!(frame.header.version, 0x85);
        assert_eq!(frame.header.opcode, Opcode::Event);
        assert_eq!(frame.header.stream_id, -1);
        assert!(frame
            .body
            .windows("SCHEMA_CHANGE".len())
            .any(|w| w == b"SCHEMA_CHANGE"));
    }

    #[tokio::test]
    async fn authenticate_off_runtime_does_not_serialize_on_async_thread() {
        // Pre-fix: `authenticate` ran synchronously on the async worker. On a
        // single-threaded runtime (which `#[tokio::test]` uses), concurrent
        // cost-4 bcrypts serialised through the one worker thread. The old
        // regression assertion used elapsed wall-clock time, which became
        // brittle when the full workspace test runner competed for CPU.
        //
        // The invariant we actually need is deterministic: bcrypt must run on
        // Tokio's blocking pool, not on the async worker thread.
        let schema = build_minimal_schema_for_test();
        let async_worker_thread = std::thread::current().id();
        let (thread_tx, thread_rx) = std::sync::mpsc::channel();

        let mut handles = Vec::new();
        for _ in 0..10 {
            let s = schema.clone();
            let tx = thread_tx.clone();
            handles.push(tokio::spawn(async move {
                authenticate_off_runtime_observed(
                    s,
                    "ferrosa_admin".into(),
                    "ferrosa_admin".into(),
                    TaskPool::current("test-auth"),
                    move || tx.send(std::thread::current().id()).unwrap(),
                )
                .await
            }));
        }
        drop(thread_tx);

        for h in handles {
            let res = h.await.unwrap();
            assert!(
                res.is_ok(),
                "auth should succeed against the seeded Ferrosa administrator: {res:?}"
            );
        }

        let blocking_threads: Vec<_> = thread_rx.into_iter().collect();
        assert_eq!(
            blocking_threads.len(),
            10,
            "every auth attempt should enter the blocking closure"
        );
        assert!(
            blocking_threads
                .into_iter()
                .all(|thread_id| thread_id != async_worker_thread),
            "bcrypt auth ran on the async worker thread instead of Tokio's blocking pool"
        );
    }

    #[tokio::test]
    async fn authenticate_off_runtime_returns_failure_for_bad_password() {
        let schema = build_minimal_schema_for_test();
        let result =
            authenticate_off_runtime(schema, "ferrosa_admin".into(), "wrong-password".into()).await;
        assert!(matches!(
            result.as_ref().map_err(ferrosa_schema::SchemaError::kind),
            Err(ferrosa_schema::error::SchemaErrorKind::AuthenticationFailed)
        ));
    }

    #[test]
    fn connection_guard_deregisters_on_drop() {
        let tracker = Arc::new(ConnectionTracker::new());
        let addr: SocketAddr = "127.0.0.1:9042".parse().unwrap();
        tracker.register(
            addr,
            ConnectionInfo {
                peer_address: "127.0.0.1".to_owned(),
                peer_port: 9042,
                state: "startup".to_owned(),
                username: None,
                connected_at: Instant::now(),
                requests_served: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
                protocol_version: 5,
            },
        );
        assert_eq!(tracker.active_count(), 1);
        {
            let _guard = ConnectionGuard {
                tracker: tracker.clone(),
                peer: addr,
            };
        }
        assert_eq!(tracker.active_count(), 0);
    }

    #[test]
    fn connection_guard_deregisters_on_panic_unwind() {
        let tracker = Arc::new(ConnectionTracker::new());
        let addr: SocketAddr = "127.0.0.1:12345".parse().unwrap();
        tracker.register(
            addr,
            ConnectionInfo {
                peer_address: "127.0.0.1".to_owned(),
                peer_port: 12345,
                state: "startup".to_owned(),
                username: None,
                connected_at: Instant::now(),
                requests_served: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
                protocol_version: 5,
            },
        );
        assert_eq!(tracker.active_count(), 1);

        let tracker_clone = tracker.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = ConnectionGuard {
                tracker: tracker_clone,
                peer: addr,
            };
            panic!("simulated panic");
        }));
        assert!(result.is_err());
        assert_eq!(tracker.active_count(), 0);
    }

    #[test]
    fn handle_options_advertises_compression_and_protocol_versions() {
        let result = handle_options();
        match result {
            HandleResult::Reply(opcode, body) => {
                assert_eq!(opcode, Opcode::Supported);
                // Parse the string-multimap to verify keys and values.
                let mut cursor = &body[..];
                let n_keys = cursor.get_u16();
                assert_eq!(n_keys, 4);

                // First key: CQL_VERSION
                let key_len = cursor.get_u16() as usize;
                let key = std::str::from_utf8(&cursor[..key_len]).unwrap();
                cursor.advance(key_len);
                assert_eq!(key, "CQL_VERSION");
                let n_vals = cursor.get_u16();
                assert_eq!(n_vals, 1);
                let val_len = cursor.get_u16() as usize;
                cursor.advance(val_len); // skip value

                // Second key: COMPRESSION
                let key_len = cursor.get_u16() as usize;
                let key = std::str::from_utf8(&cursor[..key_len]).unwrap();
                cursor.advance(key_len);
                assert_eq!(key, "COMPRESSION");
                let n_vals = cursor.get_u16();
                assert_eq!(n_vals, 2);
                let val_len = cursor.get_u16() as usize;
                let val1 = std::str::from_utf8(&cursor[..val_len]).unwrap();
                cursor.advance(val_len);
                let val_len = cursor.get_u16() as usize;
                let val2 = std::str::from_utf8(&cursor[..val_len]).unwrap();
                cursor.advance(val_len);
                assert_eq!(val1, "lz4");
                assert_eq!(val2, "snappy");

                // Third key: PROTOCOL_VERSIONS
                let key_len = cursor.get_u16() as usize;
                let key = std::str::from_utf8(&cursor[..key_len]).unwrap();
                cursor.advance(key_len);
                assert_eq!(key, "PROTOCOL_VERSIONS");
                let n_vals = cursor.get_u16();
                assert_eq!(n_vals, 3);
                let val_len = cursor.get_u16() as usize;
                let val1 = std::str::from_utf8(&cursor[..val_len]).unwrap();
                cursor.advance(val_len);
                let val_len = cursor.get_u16() as usize;
                let val2 = std::str::from_utf8(&cursor[..val_len]).unwrap();
                cursor.advance(val_len);
                let val_len = cursor.get_u16() as usize;
                let val3 = std::str::from_utf8(&cursor[..val_len]).unwrap();
                cursor.advance(val_len);
                assert_eq!(val1, "3/v3");
                assert_eq!(val2, "4/v4");
                assert_eq!(val3, "5/v5");
                assert_eq!(cursor, b"\x00\x13FERROSA_CANCEL_READ\x00\x01\x00\x011");
            }
            _ => panic!("expected Reply"),
        }
    }

    #[test]
    fn vector_metadata_is_negotiated_per_connection() {
        for (name, version, native) in [
            ("ScyllaDB Rust Driver", "0.15.1", false),
            ("ScyllaDB Rust Driver", "1.10.0", true),
            ("ScyllaDB Rust Driver", "invalid", false),
            ("other", "1.10.0", false),
        ] {
            let mut body = BytesMut::new();
            body.put_u16(3);
            for item in [
                "DRIVER_VERSION",
                version,
                "CQL_VERSION",
                "3.0.0",
                "DRIVER_NAME",
                name,
            ] {
                body.put_u16(item.len() as u16);
                body.put_slice(item.as_bytes());
            }
            let mut options = NegotiatedOptions::default();
            let mut phase = ConnectionPhase::AwaitingStartup;
            let reply = handle_startup(
                &mut phase,
                true,
                VERSION_REQUEST,
                &body.freeze(),
                &mut options,
            );
            assert!(matches!(reply, HandleResult::Reply(Opcode::Ready, _)));
            assert_eq!(options.native_vector_metadata, native);
        }
    }

    #[test]
    fn handle_startup_with_compression() {
        // Build a STARTUP body with CQL_VERSION and COMPRESSION keys.
        let mut body = BytesMut::new();
        body.put_u16(2); // 2 key-value pairs

        let key = b"CQL_VERSION";
        body.put_u16(key.len() as u16);
        body.put_slice(key);
        let val = b"3.0.0";
        body.put_u16(val.len() as u16);
        body.put_slice(val);

        let key = b"COMPRESSION";
        body.put_u16(key.len() as u16);
        body.put_slice(key);
        let val = b"lz4";
        body.put_u16(val.len() as u16);
        body.put_slice(val);

        let mut phase = ConnectionPhase::AwaitingStartup;
        let mut pending = NegotiatedOptions::default();
        let result = handle_startup(
            &mut phase,
            true,
            VERSION_REQUEST,
            &body.freeze(),
            &mut pending,
        );
        assert!(matches!(result, HandleResult::Reply(Opcode::Ready, _)));
        assert_eq!(pending.pending_compression, Some(Compression::Lz4));
    }

    #[test]
    fn handle_startup_with_invalid_compression() {
        let mut body = BytesMut::new();
        body.put_u16(2);

        let key = b"CQL_VERSION";
        body.put_u16(key.len() as u16);
        body.put_slice(key);
        let val = b"3.0.0";
        body.put_u16(val.len() as u16);
        body.put_slice(val);

        let key = b"COMPRESSION";
        body.put_u16(key.len() as u16);
        body.put_slice(key);
        let val = b"zstd";
        body.put_u16(val.len() as u16);
        body.put_slice(val);

        let mut phase = ConnectionPhase::AwaitingStartup;
        let mut pending = NegotiatedOptions::default();
        let result = handle_startup(
            &mut phase,
            true,
            VERSION_REQUEST,
            &body.freeze(),
            &mut pending,
        );
        assert!(matches!(result, HandleResult::Reply(Opcode::Error, _)));
        assert!(pending.pending_compression.is_none());
    }

    fn startup_body_with_compression(name: &str) -> Bytes {
        let mut body = BytesMut::new();
        body.put_u16(2);
        for (key, val) in [("CQL_VERSION", "3.0.0"), ("COMPRESSION", name)] {
            body.put_u16(key.len() as u16);
            body.put_slice(key.as_bytes());
            body.put_u16(val.len() as u16);
            body.put_slice(val.as_bytes());
        }
        body.freeze()
    }

    /// A refused v5 Snappy STARTUP commits nothing: no pending compression and
    /// the connection still awaits STARTUP (CQL-36).
    #[test]
    fn v5_snappy_startup_is_refused_and_commits_nothing() {
        let mut phase = ConnectionPhase::AwaitingStartup;
        let mut pending = NegotiatedOptions::default();
        let body = startup_body_with_compression("snappy");
        let result = handle_startup(&mut phase, true, VERSION_REQUEST, &body, &mut pending);
        let HandleResult::Reply(Opcode::Error, err) = result else {
            panic!("expected an ERROR reply");
        };
        assert_eq!(&err[..4], &0x000Au32.to_be_bytes(), "protocol error code");
        assert!(pending.pending_compression.is_none());
        assert!(matches!(phase, ConnectionPhase::AwaitingStartup));
    }

    /// v4 keeps per-envelope Snappy.
    #[test]
    fn v4_snappy_startup_is_accepted() {
        let mut phase = ConnectionPhase::AwaitingStartup;
        let mut pending = NegotiatedOptions::default();
        let body = startup_body_with_compression("snappy");
        let result = handle_startup(&mut phase, true, 0x04, &body, &mut pending);
        assert!(matches!(result, HandleResult::Reply(Opcode::Ready, _)));
        assert_eq!(pending.pending_compression, Some(Compression::Snappy));
    }

    // -----------------------------------------------------------------------
    // substitute_bound_values tests
    // -----------------------------------------------------------------------

    fn make_plan(query: &str, bound_cols: Vec<(&str, CqlType)>) -> PreparedPlan {
        let stmt = parser::parse(query).unwrap();
        let (table_ks, table_name) = match &stmt {
            Statement::Select(s) => (s.keyspace.clone().unwrap_or_default(), s.table.clone()),
            Statement::Insert(i) => (i.keyspace.clone().unwrap_or_default(), i.table.clone()),
            _ => (String::new(), String::new()),
        };
        PreparedPlan {
            id: [0u8; 16],
            query: query.to_string(),
            statement: stmt,
            keyspace: None,
            result_columns: Vec::new(),
            bound_columns: bound_cols
                .into_iter()
                .map(|(n, t)| (n.to_string(), t))
                .collect(),
            pk_indexes: Vec::new(),
            table_keyspace: table_ks,
            table_name,
        }
    }

    /// Build a V4 EXECUTE-style value payload: [byte flags][short n_values][values...]
    fn encode_values(values: &[&[u8]]) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.push(0x01); // flags: Values present
        buf.extend_from_slice(&(values.len() as u16).to_be_bytes()); // n_values
        for val in values {
            buf.extend_from_slice(&(val.len() as i32).to_be_bytes()); // value length
            buf.extend_from_slice(val); // value bytes
        }
        buf
    }

    #[test]
    fn substitute_uuid_values_in_select() {
        // Given: a SELECT with 2 UUID bind markers
        let plan = make_plan(
            "SELECT entity_id FROM ks.t WHERE tenant_id = ? AND session_id = ?",
            vec![("tenant_id", CqlType::Uuid), ("session_id", CqlType::Uuid)],
        );

        // When: we substitute 2 UUID values
        let uuid1 = uuid::Uuid::parse_str("00000000-0000-0000-0000-000000000001").unwrap();
        let uuid2 = uuid::Uuid::parse_str("86da7931-7c87-54fe-8a49-eabc21c025aa").unwrap();
        let payload = encode_values(&[uuid1.as_bytes(), uuid2.as_bytes()]);
        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        // Then: the WHERE clause values should be UuidLiterals, not BindMarkers
        if let Statement::Select(s) = &result {
            assert_eq!(s.where_clauses.len(), 2);
            assert!(
                matches!(&s.where_clauses[0].value, Term::UuidLiteral(u) if *u == uuid1),
                "first WHERE value should be UUID1, got {:?}",
                s.where_clauses[0].value
            );
            assert!(
                matches!(&s.where_clauses[1].value, Term::UuidLiteral(u) if *u == uuid2),
                "second WHERE value should be UUID2, got {:?}",
                s.where_clauses[1].value
            );
        } else {
            panic!("expected Select statement");
        }
    }

    #[test]
    fn prepared_select_bound_limit_is_substituted_after_where() {
        let plan = make_plan(
            "SELECT cursor FROM ks.events WHERE tenant = ? AND cursor > ? LIMIT ?",
            vec![
                ("tenant", CqlType::Varchar),
                ("cursor", CqlType::Bigint),
                ("[limit]", CqlType::Int),
            ],
        );
        let after = 10i64.to_be_bytes();
        let limit = 2i32.to_be_bytes();
        let payload = encode_values(&[b"tenant-a", &after, &limit]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();
        let Statement::Select(select) = result else {
            panic!("expected SELECT");
        };
        assert_eq!(select.limit, Some(crate::ast::Limit::Literal(2)));
    }

    #[test]
    fn prepared_select_bound_limit_rejects_missing_value() {
        let plan = make_plan(
            "SELECT cursor FROM ks.events WHERE tenant = ? LIMIT ?",
            vec![("tenant", CqlType::Varchar), ("[limit]", CqlType::Int)],
        );
        let payload = encode_values(&[b"tenant-a"]);

        let error = substitute_bound_values(&plan, &payload, 4).unwrap_err();
        assert!(
            matches!(error.kind(), crate::error::CqlErrorKind::Invalid(ref message) if message.contains("missing prepared SELECT LIMIT")),
            "missing LIMIT must fail before routing, got {error:?}"
        );
    }

    #[test]
    fn prepared_select_bound_limit_rejects_null() {
        let plan = make_plan(
            "SELECT cursor FROM ks.events WHERE tenant = ? LIMIT ?",
            vec![("tenant", CqlType::Varchar), ("[limit]", CqlType::Int)],
        );
        let mut payload = encode_values(&[b"tenant-a"]);
        payload[1..3].copy_from_slice(&2u16.to_be_bytes());
        payload.extend_from_slice(&(-1i32).to_be_bytes());

        let error = substitute_bound_values(&plan, &payload, 4).unwrap_err();
        assert!(
            matches!(error.kind(), crate::error::CqlErrorKind::Invalid(ref message) if message.contains("must be an integer")),
            "NULL LIMIT must fail before routing, got {error:?}"
        );
    }

    #[test]
    fn prepared_select_bound_limit_rejects_non_positive_value() {
        let plan = make_plan(
            "SELECT cursor FROM ks.events WHERE tenant = ? LIMIT ?",
            vec![("tenant", CqlType::Varchar), ("[limit]", CqlType::Int)],
        );
        let zero = 0i32.to_be_bytes();
        let payload = encode_values(&[b"tenant-a", &zero]);

        let error = substitute_bound_values(&plan, &payload, 4).unwrap_err();
        assert!(
            matches!(error.kind(), crate::error::CqlErrorKind::Invalid(ref message) if message.contains("must be positive")),
            "zero LIMIT must fail before routing, got {error:?}"
        );
    }

    #[test]
    fn prepared_select_bound_limit_rejects_malformed_int() {
        let plan = make_plan(
            "SELECT cursor FROM ks.events WHERE tenant = ? LIMIT ?",
            vec![("tenant", CqlType::Varchar), ("[limit]", CqlType::Int)],
        );
        let payload = encode_values(&[b"tenant-a", b"not-an-int"]);

        let error = substitute_bound_values(&plan, &payload, 4).unwrap_err();
        assert!(
            matches!(error.kind(), crate::error::CqlErrorKind::Invalid(ref message) if message.contains("must be an integer")),
            "malformed LIMIT must fail before routing, got {error:?}"
        );
    }

    #[test]
    fn substitute_batch_values_replaces_bind_markers() {
        // BATCH per-statement values have NO flags byte — just
        // [short n_values]([int len][bytes])*. Regression: handle_batch used to
        // skip these bytes, leaving BindMarkers that route() then rejected.
        let plan = make_plan(
            "INSERT INTO ks.t (id, name) VALUES (?, ?)",
            vec![("id", CqlType::Int), ("name", CqlType::Varchar)],
        );

        let mut payload = Vec::new();
        payload.extend_from_slice(&2u16.to_be_bytes()); // n_values
        payload.extend_from_slice(&4i32.to_be_bytes()); // id len
        payload.extend_from_slice(&7i32.to_be_bytes()); // id = 7
        let name = b"alice";
        payload.extend_from_slice(&(name.len() as i32).to_be_bytes());
        payload.extend_from_slice(name);

        let mut cursor = &payload[..];
        let result = substitute_batch_values(&plan, &mut cursor).unwrap();

        if let Statement::Insert(i) = &result {
            assert!(
                matches!(&i.values[0], Term::IntegerLiteral(7)),
                "first value should be 7, got {:?}",
                i.values[0]
            );
            assert!(
                matches!(&i.values[1], Term::StringLiteral(s) if s == "alice"),
                "second value should be 'alice', got {:?}",
                i.values[1]
            );
            assert!(cursor.is_empty(), "cursor should be fully consumed");
        } else {
            panic!("expected Insert");
        }
    }

    #[test]
    fn substitute_batch_values_handles_null() {
        // A negative length is a NULL bound value → Term::Null (which
        // build_row now writes as a tombstone).
        let plan = make_plan(
            "INSERT INTO ks.t (id, name) VALUES (?, ?)",
            vec![("id", CqlType::Int), ("name", CqlType::Varchar)],
        );
        let mut payload = Vec::new();
        payload.extend_from_slice(&2u16.to_be_bytes());
        payload.extend_from_slice(&4i32.to_be_bytes());
        payload.extend_from_slice(&7i32.to_be_bytes());
        payload.extend_from_slice(&(-1i32).to_be_bytes()); // NULL

        let mut cursor = &payload[..];
        let result = substitute_batch_values(&plan, &mut cursor).unwrap();
        if let Statement::Insert(i) = &result {
            assert!(matches!(&i.values[1], Term::Null), "got {:?}", i.values[1]);
        } else {
            panic!("expected Insert");
        }
    }

    #[test]
    fn substitute_v5_four_byte_flags_replaces_bind_markers() {
        // CQL v5 (§4.1.4) widened the query-parameters <flags> field from a
        // 1-byte [byte] to a 4-byte [int]. gocql and the DataStax Java driver
        // send unprepared queries this way; reading 1 byte misaligns the values
        // section so the bind marker survives and route() rejects it.
        let plan = make_plan(
            "INSERT INTO ks.t (id, name) VALUES (?, ?)",
            vec![("id", CqlType::Int), ("name", CqlType::Varchar)],
        );

        // v5 params: [int flags=0x01][short n_values=2][int len][bytes]...
        let mut payload = Vec::new();
        payload.extend_from_slice(&1u32.to_be_bytes()); // 4-byte flags: VALUES
        payload.extend_from_slice(&2u16.to_be_bytes()); // n_values
        payload.extend_from_slice(&4i32.to_be_bytes());
        payload.extend_from_slice(&7i32.to_be_bytes()); // id = 7
        let name = b"alice";
        payload.extend_from_slice(&(name.len() as i32).to_be_bytes());
        payload.extend_from_slice(name);

        let result = substitute_bound_values(&plan, &payload, 5).unwrap();
        if let Statement::Insert(i) = &result {
            assert!(
                matches!(&i.values[0], Term::IntegerLiteral(7)),
                "got {:?}",
                i.values[0]
            );
            assert!(
                matches!(&i.values[1], Term::StringLiteral(s) if s == "alice"),
                "got {:?}",
                i.values[1]
            );
        } else {
            panic!("expected Insert");
        }

        // The SAME payload read as v4 (1-byte flags) must NOT substitute — proof
        // the width matters and we are not accidentally version-agnostic.
        let v4 = substitute_bound_values(&plan, &payload, 4).unwrap();
        if let Statement::Insert(i) = &v4 {
            assert!(
                matches!(&i.values[0], Term::BindMarker(_)),
                "v4 misread should leave the marker, got {:?}",
                i.values[0]
            );
        }
    }

    #[test]
    fn system_table_column_specs_are_typed_for_prepare() {
        // A prepared `SELECT cluster_name, data_center FROM system.local` must
        // advertise non-empty, correctly-typed result metadata, or strict
        // drivers (gocql, DataStax Java) fail with "not enough columns to scan
        // into: have N want 0".
        let local = system_schema_column_specs("system", "local");
        assert!(!local.is_empty(), "system.local must expose column specs");
        let by_name: std::collections::HashMap<String, CqlType> = local.into_iter().collect();
        assert_eq!(by_name.get("cluster_name"), Some(&CqlType::Varchar));
        assert_eq!(by_name.get("data_center"), Some(&CqlType::Varchar));
        assert_eq!(by_name.get("host_id"), Some(&CqlType::Uuid));
        assert_eq!(by_name.get("rpc_port"), Some(&CqlType::Int));

        assert!(!system_schema_column_specs("system", "peers").is_empty());
        assert!(!system_schema_column_specs("system", "peers_v2").is_empty());
        // Unrelated keyspaces still resolve to nothing.
        assert!(system_schema_column_specs("system", "bogus").is_empty());
        assert!(system_schema_column_specs("myks", "local").is_empty());
    }

    #[test]
    fn substitute_no_values_flag_returns_unchanged() {
        // Given: a SELECT with bind markers
        let plan = make_plan(
            "SELECT id FROM ks.t WHERE pk = ?",
            vec![("pk", CqlType::Int)],
        );

        // When: the frame has no values (flags = 0)
        let payload = vec![0x00u8]; // flags: no values
        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        // Then: bind markers remain
        if let Statement::Select(s) = &result {
            assert!(matches!(&s.where_clauses[0].value, Term::BindMarker(_)));
        } else {
            panic!("expected Select");
        }
    }

    #[test]
    fn substitute_null_value_becomes_term_null() {
        let plan = make_plan(
            "SELECT id FROM ks.t WHERE pk = ?",
            vec![("pk", CqlType::Int)],
        );

        // Null value: length = -1
        let mut payload = Vec::new();
        payload.push(0x01); // flags: Values
        payload.extend_from_slice(&1u16.to_be_bytes()); // 1 value
        payload.extend_from_slice(&(-1i32).to_be_bytes()); // null

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();
        if let Statement::Select(s) = &result {
            assert!(
                matches!(&s.where_clauses[0].value, Term::Null),
                "null value should become Term::Null"
            );
        } else {
            panic!("expected Select");
        }
    }

    #[test]
    fn substitute_insert_with_mixed_types() {
        let plan = make_plan(
            "INSERT INTO ks.t (id, name, score) VALUES (?, ?, ?)",
            vec![
                ("id", CqlType::Uuid),
                ("name", CqlType::Varchar),
                ("score", CqlType::Int),
            ],
        );

        let uuid = uuid::Uuid::new_v4();
        let name = b"test_entity";
        let score = 42i32.to_be_bytes();
        let payload = encode_values(&[uuid.as_bytes(), name, &score]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();
        if let Statement::Insert(i) = &result {
            assert_eq!(i.values.len(), 3);
            assert!(matches!(&i.values[0], Term::UuidLiteral(_)));
            assert!(matches!(&i.values[1], Term::StringLiteral(s) if s == "test_entity"));
            assert!(matches!(&i.values[2], Term::IntegerLiteral(42)));
        } else {
            panic!("expected Insert");
        }
    }

    #[test]
    fn prepared_scalar_values_preserve_their_wire_types() {
        let types = vec![
            CqlType::Date,
            CqlType::Time,
            CqlType::Duration,
            CqlType::Decimal,
            CqlType::Varint,
        ];
        let values = vec![
            CqlValue::Date((1u32 << 31) + 19_981),
            CqlValue::Time(45_296_123_456_789),
            CqlValue::Duration {
                months: 14,
                days: 3,
                nanos: 4_005_006_007,
            },
            CqlValue::Decimal {
                scale: 9,
                unscaled: num_bigint::BigInt::from(123_456_789_012_345_678i64),
            },
            CqlValue::Varint(
                num_bigint::BigInt::parse_bytes(b"123456789012345678901234567890", 10).unwrap(),
            ),
        ];
        let plan = make_plan(
            "INSERT INTO ks.t (d, t, dur, dec, vi) VALUES (?, ?, ?, ?, ?)",
            vec![
                ("d", CqlType::Date),
                ("t", CqlType::Time),
                ("dur", CqlType::Duration),
                ("dec", CqlType::Decimal),
                ("vi", CqlType::Varint),
            ],
        );
        let encoded: Vec<Vec<u8>> = values.iter().map(encode_value).collect();
        let encoded_refs: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();

        let statement = substitute_bound_values(&plan, &encode_values(&encoded_refs), 4).unwrap();
        let Statement::Insert(insert) = statement else {
            panic!("expected INSERT");
        };

        for ((term, cql_type), expected) in insert.values.iter().zip(&types).zip(&values) {
            let actual = bridge::term_to_cql_value(term, cql_type).unwrap();
            assert_eq!(
                &actual, expected,
                "prepared {cql_type:?} changed type or value"
            );
        }
    }

    #[test]
    fn substitute_empty_cursor_returns_unchanged() {
        let plan = make_plan(
            "SELECT id FROM ks.t WHERE pk = ?",
            vec![("pk", CqlType::Int)],
        );

        let result = substitute_bound_values(&plan, &[], 4).unwrap();
        if let Statement::Select(s) = &result {
            assert!(matches!(&s.where_clauses[0].value, Term::BindMarker(_)));
        } else {
            panic!("expected Select");
        }
    }

    #[test]
    fn substitute_more_values_than_bound_cols_uses_blob() {
        // Only 1 bound column known, but 2 values sent
        let plan = make_plan(
            "SELECT id FROM ks.t WHERE pk = ? AND extra = ?",
            vec![("pk", CqlType::Int)],
        );

        let v1 = 42i32.to_be_bytes();
        let v2 = b"unknown";
        let payload = encode_values(&[&v1, v2]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();
        if let Statement::Select(s) = &result {
            assert!(
                matches!(&s.where_clauses[0].value, Term::IntegerLiteral(42)),
                "first value should be Int"
            );
            assert!(
                matches!(&s.where_clauses[1].value, Term::BlobLiteral(_)),
                "second value should fall back to Blob, got {:?}",
                s.where_clauses[1].value
            );
        } else {
            panic!("expected Select");
        }
    }

    // -----------------------------------------------------------------------
    // raw_bytes_to_term tests (BUG-025 / BUG-026)
    // -----------------------------------------------------------------------

    /// Build CQL v4+ wire-format bytes for a map<text,int> with one entry.
    ///
    /// Format: [4-byte BE count][4-byte BE key_len][key_bytes][4-byte BE val_len][val_bytes]
    fn encode_cql_map(entries: &[(&[u8], &[u8])]) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(entries.len() as i32).to_be_bytes());
        for (k, v) in entries {
            buf.extend_from_slice(&(k.len() as i32).to_be_bytes());
            buf.extend_from_slice(k);
            buf.extend_from_slice(&(v.len() as i32).to_be_bytes());
            buf.extend_from_slice(v);
        }
        buf
    }

    #[test]
    fn map_bind_value_roundtrip() {
        // Given: map<text,int> type and wire bytes for {'key': 42}
        let map_type = CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Int));
        let key_bytes = b"key";
        let val_bytes = 42i32.to_be_bytes();
        let wire_bytes = encode_cql_map(&[(key_bytes, &val_bytes)]);

        // When: we call raw_bytes_to_term
        let term = raw_bytes_to_term(&map_type, &wire_bytes);

        // Then: the result must be a BlobLiteral that preserves all wire bytes,
        // NOT a truncated blob of 4 bytes (what the old fallthrough would produce).
        match &term {
            Term::BlobLiteral(b) => {
                assert_eq!(
                    b.as_slice(),
                    wire_bytes.as_slice(),
                    "map bind value must roundtrip as opaque wire bytes, got {} bytes expected {}",
                    b.len(),
                    wire_bytes.len()
                );
            }
            other => panic!(
                "map bind value should be BlobLiteral for storage passthrough, got {:?}",
                other
            ),
        }
    }

    // -----------------------------------------------------------------------
    // BUG-021 regression tests — bind values in QUERY frames must not be
    // silently ignored. Each test exercises substitute_bound_values() for one
    // DML statement type so any future regression is caught immediately.
    // -----------------------------------------------------------------------

    /// BUG-021 / bind_values_select: a SELECT with WHERE pk = ? and a VARCHAR
    /// bind value must produce a StringLiteral in the WHERE clause, not a
    /// BindMarker.
    #[test]
    fn bind_values_select() {
        let plan = make_plan(
            "SELECT v FROM ks.t WHERE pk = ?",
            vec![("pk", CqlType::Varchar)],
        );

        let pk_val = b"partition-key-1";
        let payload = encode_values(&[pk_val]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        if let Statement::Select(s) = &result {
            assert_eq!(s.where_clauses.len(), 1, "expected one WHERE clause");
            assert!(
                matches!(&s.where_clauses[0].value, Term::StringLiteral(v) if v == "partition-key-1"),
                "BUG-021: WHERE value should be StringLiteral(\"partition-key-1\"), got {:?}",
                s.where_clauses[0].value
            );
        } else {
            panic!("expected Select statement");
        }
    }

    /// BUG-021 / bind_values_insert: an INSERT with VALUES (?, ?) and two bind
    /// values must substitute both placeholders. A BindMarker in the result
    /// means the values were silently ignored.
    #[test]
    fn bind_values_insert() {
        let plan = make_plan(
            "INSERT INTO ks.t (pk, v) VALUES (?, ?)",
            vec![("pk", CqlType::Int), ("v", CqlType::Varchar)],
        );

        let pk_val = 7i32.to_be_bytes();
        let v_val = b"hello";
        let payload = encode_values(&[&pk_val, v_val]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        if let Statement::Insert(i) = &result {
            assert_eq!(i.values.len(), 2, "expected two INSERT values");
            assert!(
                matches!(&i.values[0], Term::IntegerLiteral(7)),
                "BUG-021: first value should be IntegerLiteral(7), got {:?}",
                i.values[0]
            );
            assert!(
                matches!(&i.values[1], Term::StringLiteral(s) if s == "hello"),
                "BUG-021: second value should be StringLiteral(\"hello\"), got {:?}",
                i.values[1]
            );
        } else {
            panic!("expected Insert statement");
        }
    }

    /// BUG-021 / bind_values_update: an UPDATE with SET v = ? WHERE pk = ? and
    /// two bind values must substitute both — the assignment and the WHERE
    /// predicate.
    #[test]
    fn bind_values_update() {
        let plan = make_plan(
            "UPDATE ks.t SET v = ? WHERE pk = ?",
            vec![("v", CqlType::Varchar), ("pk", CqlType::Int)],
        );

        let v_val = b"updated";
        let pk_val = 42i32.to_be_bytes();
        let payload = encode_values(&[v_val, &pk_val]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        if let Statement::Update(u) = &result {
            assert_eq!(u.assignments.len(), 1, "expected one assignment");
            assert_eq!(u.where_clauses.len(), 1, "expected one WHERE clause");

            // Assignment value must be substituted.
            if let Assignment::Simple { value, .. } = &u.assignments[0] {
                assert!(
                    matches!(value, Term::StringLiteral(s) if s == "updated"),
                    "BUG-021: assignment value should be StringLiteral(\"updated\"), got {:?}",
                    value
                );
            } else {
                panic!("expected Simple assignment");
            }

            // WHERE clause value must be substituted.
            assert!(
                matches!(&u.where_clauses[0].value, Term::IntegerLiteral(42)),
                "BUG-021: WHERE value should be IntegerLiteral(42), got {:?}",
                u.where_clauses[0].value
            );
        } else {
            panic!("expected Update statement");
        }
    }

    /// Existing-entity regression: a prepared UPDATE that binds a vector value
    /// must preserve the raw vector payload so the router can decode it back
    /// into the storage cell format. Converting it to a debug string makes the
    /// later UPDATE path reject or mis-handle the embedding.
    #[test]
    fn bind_values_update_preserves_vector_payload() {
        let plan = make_plan(
            "UPDATE ks.entity_store SET entity_embedding = ? WHERE tenant_id = ? AND session_id = ? AND entity_id = ?",
            vec![
                ("entity_embedding", CqlType::Vector(Box::new(CqlType::Float), 3)),
                ("tenant_id", CqlType::Uuid),
                ("session_id", CqlType::Uuid),
                ("entity_id", CqlType::Uuid),
            ],
        );

        let embedding = ferrosa_index::vec_f32_to_bytes(&[1.0, 2.0, 3.0]);
        let tenant_id = uuid::Uuid::from_bytes([0x11; 16]);
        let session_id = uuid::Uuid::from_bytes([0x22; 16]);
        let entity_id = uuid::Uuid::from_bytes([0x33; 16]);
        let payload = encode_values(&[
            &embedding,
            tenant_id.as_bytes(),
            session_id.as_bytes(),
            entity_id.as_bytes(),
        ]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        if let Statement::Update(u) = &result {
            assert_eq!(u.assignments.len(), 1, "expected one assignment");
            if let Assignment::Simple { value, .. } = &u.assignments[0] {
                assert!(
                    matches!(value, Term::BlobLiteral(bytes) if *bytes == embedding),
                    "vector bind value should remain BlobLiteral(raw-bytes), got {:?}",
                    value
                );
            } else {
                panic!("expected Simple assignment");
            }
        } else {
            panic!("expected Update statement");
        }
    }

    /// BUG-021 / bind_values_delete: a DELETE with WHERE pk = ? and a bind
    /// value must substitute the placeholder so the delete targets the correct
    /// partition.
    #[test]
    fn bind_values_delete() {
        let plan = make_plan("DELETE FROM ks.t WHERE pk = ?", vec![("pk", CqlType::Int)]);

        let pk_val = 99i32.to_be_bytes();
        let payload = encode_values(&[&pk_val]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        if let Statement::Delete(d) = &result {
            assert_eq!(d.where_clauses.len(), 1, "expected one WHERE clause");
            assert!(
                matches!(&d.where_clauses[0].value, Term::IntegerLiteral(99)),
                "BUG-021: WHERE value should be IntegerLiteral(99), got {:?}",
                d.where_clauses[0].value
            );
        } else {
            panic!("expected Delete statement");
        }
    }

    /// Exercise all 10 CQL scalar types as bind values in a single INSERT.
    ///
    /// Each of the 10 columns maps to one wire-format encoding:
    /// text → UTF-8, int → 4B BE, bigint → 8B BE, boolean → 1B,
    /// uuid → 16B, timestamp → 8B BE, float → 4B BE, double → 8B BE,
    /// blob → raw bytes, inet → 4B IPv4.
    #[test]
    fn bind_values_ten_types() {
        let plan = make_plan(
            "INSERT INTO ks.t (c_text, c_int, c_bigint, c_bool, c_uuid, \
             c_ts, c_float, c_double, c_blob, c_inet) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            vec![
                ("c_text", CqlType::Varchar),
                ("c_int", CqlType::Int),
                ("c_bigint", CqlType::Bigint),
                ("c_bool", CqlType::Boolean),
                ("c_uuid", CqlType::Uuid),
                ("c_ts", CqlType::Timestamp),
                ("c_float", CqlType::Float),
                ("c_double", CqlType::Double),
                ("c_blob", CqlType::Blob),
                ("c_inet", CqlType::Inet),
            ],
        );

        let text_val = b"hello";
        let int_val = 42i32.to_be_bytes();
        let bigint_val = 9_000_000_000i64.to_be_bytes();
        let bool_val = [1u8];
        let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
        let test_uuid = uuid::Uuid::parse_str(uuid_str).unwrap();
        let uuid_val = *test_uuid.as_bytes();
        let ts_val = 1_700_000_000_000i64.to_be_bytes();
        let float_val = 3.25f32.to_bits().to_be_bytes();
        let double_val = 2.75f64.to_bits().to_be_bytes();
        let blob_val = [0xDE, 0xAD, 0xBE, 0xEF];
        let inet_val = [192u8, 168, 1, 1];

        let payload = encode_values(&[
            text_val,
            &int_val,
            &bigint_val,
            &bool_val,
            &uuid_val,
            &ts_val,
            &float_val,
            &double_val,
            &blob_val,
            &inet_val,
        ]);

        let result = substitute_bound_values(&plan, &payload, 4).unwrap();

        if let Statement::Insert(i) = &result {
            assert_eq!(i.values.len(), 10, "expected 10 INSERT values");

            assert!(
                matches!(&i.values[0], Term::StringLiteral(s) if s == "hello"),
                "c_text should be StringLiteral(\"hello\"), got {:?}",
                i.values[0]
            );
            assert!(
                matches!(&i.values[1], Term::IntegerLiteral(42)),
                "c_int should be IntegerLiteral(42), got {:?}",
                i.values[1]
            );
            assert!(
                matches!(&i.values[2], Term::IntegerLiteral(9_000_000_000)),
                "c_bigint should be IntegerLiteral(9000000000), got {:?}",
                i.values[2]
            );
            assert!(
                matches!(&i.values[3], Term::BoolLiteral(true)),
                "c_bool should be BoolLiteral(true), got {:?}",
                i.values[3]
            );
            assert!(
                matches!(&i.values[4], Term::UuidLiteral(u) if *u == test_uuid),
                "c_uuid should be UuidLiteral({uuid_str}), got {:?}",
                i.values[4]
            );
            assert!(
                matches!(&i.values[5], Term::IntegerLiteral(1_700_000_000_000)),
                "c_ts should be IntegerLiteral(1700000000000), got {:?}",
                i.values[5]
            );
            // Float decodes to f64 via f32::from_bits → as f64
            let expected_float = 3.25f32 as f64;
            assert!(
                matches!(&i.values[6], Term::FloatLiteral(f) if (*f - expected_float).abs() < 1e-6),
                "c_float should be FloatLiteral(~3.25), got {:?}",
                i.values[6]
            );
            let expected_double = 2.75f64;
            assert!(
                matches!(&i.values[7], Term::FloatLiteral(f) if (*f - expected_double).abs() < 1e-9),
                "c_double should be FloatLiteral(~2.75), got {:?}",
                i.values[7]
            );
            assert!(
                matches!(&i.values[8], Term::BlobLiteral(b) if b.as_slice() == [0xDE, 0xAD, 0xBE, 0xEF]),
                "c_blob should be BlobLiteral([DE AD BE EF]), got {:?}",
                i.values[8]
            );
            // Inet 192.168.1.1 → StringLiteral("192.168.1.1")
            assert!(
                matches!(&i.values[9], Term::StringLiteral(s) if s == "192.168.1.1"),
                "c_inet should be StringLiteral(\"192.168.1.1\"), got {:?}",
                i.values[9]
            );
        } else {
            panic!("expected Insert statement");
        }
    }

    /// A 4-byte blob value bound to a map<text,bigint> column must NOT be
    /// misinterpreted as a partial map — it must round-trip as a BlobLiteral
    /// containing all 4 bytes.
    ///
    /// This is the Cassandra-compat case: the driver has already encoded the map
    /// in wire format; we must store it verbatim for the storage layer to decode.
    #[test]
    fn map_bind_value_cassandra_compat() {
        // Given: map<text,bigint> type and a tiny 4-byte blob that could be
        // misread as a 4-byte "count" field if the code mistakenly parses it.
        let map_type = CqlType::Map(Box::new(CqlType::Varchar), Box::new(CqlType::Bigint));
        let tiny_blob: &[u8] = &[0x00, 0x00, 0x00, 0x01];

        // When: we call raw_bytes_to_term with the Map type annotation
        let term = raw_bytes_to_term(&map_type, tiny_blob);

        // Then: the result must be a BlobLiteral containing ALL 4 bytes, not a
        // truncated blob or an error — map bytes are passed through unchanged.
        match &term {
            Term::BlobLiteral(b) => {
                assert_eq!(
                    b.as_slice(),
                    tiny_blob,
                    "4-byte map bind value must be preserved as-is, \
                     got {} bytes: {:?}",
                    b.len(),
                    b
                );
            }
            other => panic!(
                "map<text,bigint> bind value should be BlobLiteral, got {:?}",
                other
            ),
        }
    }

    // ── P0-22: count_bind_markers unit tests ─────────────────────────────────
    //
    // Pure AST tests — no schema, no network.  Verify that count_bind_markers
    // returns the exact number of `?` placeholders in each statement type.

    #[test]
    fn count_bind_markers_insert_three_placeholders() {
        let stmt = crate::parser::parse("INSERT INTO ks.t (a, b, c) VALUES (?, ?, ?)").unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            3,
            "INSERT with 3 ? placeholders must count as 3"
        );
    }

    #[test]
    fn count_bind_markers_insert_eight_placeholders() {
        // Mirrors the fmem entity_store INSERT that triggered p0-22.
        let stmt = crate::parser::parse(
            "INSERT INTO agent_memory.entity_store \
             (tenant_id, session_id, entity_id, entity_name, entity_type, \
              context_snippet, confidence, created_at) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            8,
            "INSERT with 8 ? placeholders must count as 8"
        );
    }

    /// Gap 10: `INSERT ... USING TIMESTAMP ?` must register the timestamp
    /// placeholder so the driver and server agree on bind count.  Without
    /// this fix, ferrosa silently dropped the `USING TIMESTAMP ?` marker
    /// and the DataStax driver got `Too many variables (expected N, got
    /// N+1)` at execute time — see
    /// `ferrosa-nosqlbench/docs/initial-gaps-found.md`.
    #[test]
    fn count_bind_markers_insert_with_using_timestamp_bind() {
        let stmt = crate::parser::parse(
            "INSERT INTO ks.iot (machine_id, sensor_name, time, sensor_value, station_id, data) \
             VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
        )
        .unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            7,
            "6 value markers + 1 USING TIMESTAMP marker = 7"
        );
    }

    #[test]
    fn count_bind_markers_insert_with_using_timestamp_and_ttl_bind() {
        let stmt = crate::parser::parse(
            "INSERT INTO ks.t (a, b) VALUES (?, ?) USING TIMESTAMP ? AND TTL ?",
        )
        .unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            4,
            "2 value markers + USING TIMESTAMP ? + USING TTL ? = 4"
        );
    }

    #[test]
    fn count_bind_markers_insert_with_literal_using_does_not_add_placeholder() {
        let stmt = crate::parser::parse(
            "INSERT INTO ks.t (a, b) VALUES (?, ?) USING TIMESTAMP 12345 AND TTL 60",
        )
        .unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            2,
            "literal USING clauses must NOT count as placeholders"
        );
    }

    #[test]
    fn count_bind_markers_select_one_where_placeholder() {
        let stmt = crate::parser::parse("SELECT * FROM ks.t WHERE a = ?").unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            1,
            "SELECT with 1 WHERE ? must count as 1"
        );
    }

    #[test]
    fn count_bind_markers_select_ann_of_placeholder() {
        let stmt = crate::parser::parse(
            "SELECT fold_id FROM agent_memory.trajectory_folds \
             WHERE session_id = ? AND tenant_id = ? \
             ORDER BY fold_embedding ANN OF ? LIMIT 5",
        )
        .unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            3,
            "SELECT with 2 WHERE ? plus ANN OF ? must count as 3"
        );
    }

    #[test]
    fn select_bind_marker_columns_includes_ann_of_bind_marker() {
        let stmt = crate::parser::parse(
            "SELECT fold_id FROM agent_memory.trajectory_folds \
             WHERE session_id = ? AND tenant_id = ? \
             ORDER BY fold_embedding ANN OF ? LIMIT 5",
        )
        .unwrap();

        let Statement::Select(select) = &stmt else {
            panic!("expected SELECT statement");
        };

        assert_eq!(
            select_bind_marker_columns(select),
            vec!["session_id", "tenant_id", "fold_embedding"],
            "PREPARE metadata must include the ANN OF bind marker column after WHERE bind markers"
        );
    }

    #[test]
    fn select_bind_marker_columns_expands_compound_tuple_in_order() {
        let stmt = crate::parser::parse(
            "SELECT * FROM ks.events WHERE tenant_id = ? \
             AND (recorded_at, entity_id) < (?, ?)",
        )
        .unwrap();
        let Statement::Select(select) = &stmt else {
            panic!("expected SELECT statement");
        };

        assert_eq!(
            select_bind_marker_columns(select),
            vec!["tenant_id", "recorded_at", "entity_id"],
            "PREPARE metadata must expose one typed marker per tuple component"
        );
        assert_eq!(count_bind_markers(&stmt), 3);
    }

    #[test]
    fn count_bind_markers_select_no_placeholders() {
        let stmt = crate::parser::parse("SELECT * FROM ks.t").unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            0,
            "SELECT with no ? must count as 0"
        );
    }

    #[test]
    fn count_bind_markers_update_set_and_where() {
        // 2 SET + 3 WHERE = 5 total
        let stmt =
            crate::parser::parse("UPDATE ks.t SET a = ?, b = ? WHERE c = ? AND d = ? AND e = ?")
                .unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            5,
            "UPDATE with 2 SET + 3 WHERE ? must count as 5"
        );
    }

    #[test]
    fn count_bind_markers_update_with_if_condition() {
        // 2 SET + 2 WHERE + 1 IF = 5 total
        let stmt = crate::parser::parse(
            "UPDATE ks.meta SET data = ?, version = ? \
             WHERE p = ? AND name = ? IF version = ?",
        )
        .unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            5,
            "UPDATE...IF with 5 total ? must count as 5"
        );
    }

    #[test]
    fn count_bind_markers_delete_where() {
        let stmt = crate::parser::parse("DELETE FROM ks.t WHERE a = ? AND b = ?").unwrap();
        assert_eq!(
            count_bind_markers(&stmt),
            2,
            "DELETE with 2 WHERE ? must count as 2"
        );
    }
}

#[cfg(test)]
mod login_refusal_tests {
    use super::*;

    /// DT-101: a throttled login is reported as throttled on the wire, with the
    /// authentication error code drivers already handle.
    #[test]
    fn a_throttled_login_is_not_reported_as_bad_credentials() {
        let err = login_refusal(&ferrosa_schema::SchemaError::authentication_throttled());
        assert_eq!(err.error_code(), 0x0100);
        let text = err.to_string();
        assert!(text.contains("throttled"), "{text}");
        assert!(!text.contains("bad credentials"), "{text}");
    }

    /// Negative control: a wrong password stays "bad credentials".
    #[test]
    fn a_wrong_password_is_still_bad_credentials() {
        let err = login_refusal(&ferrosa_schema::SchemaError::authentication_failed());
        assert_eq!(err.to_string(), "bad credentials");
    }
}

#[tokio::test]
async fn negotiated_cancel_read_drops_pending_operation_and_spares_writes() {
    let token = CancellationToken::new();
    READ_CANCEL
        .scope(Some(token.clone()), async {
            let (held, dropped) = tokio::sync::oneshot::channel::<()>();
            let mut pending = Box::pin(read_or_cancel(true, async move {
                let _guard = held;
                std::future::pending::<()>().await
            }));
            assert!(futures::poll!(&mut pending).is_pending());
            token.cancel();
            assert!(pending.await.is_err());
            assert!(dropped.await.is_err());
            assert_eq!(read_or_cancel(false, async { 42 }).await.unwrap(), 42);
        })
        .await;
}

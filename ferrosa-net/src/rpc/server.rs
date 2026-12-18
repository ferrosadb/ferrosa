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

use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use futures::stream::SplitSink;
use futures::{FutureExt, SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_rustls::TlsAcceptor;
use tokio_util::codec::Framed;
use tokio_util::sync::CancellationToken;

use crate::codec::{
    Frame, FrameHeader, InternodeCodec, Lane, MsgType, FLAG_FIRE_AND_FORGET, FLAG_RPC_ERROR,
};
use crate::config::NetConfig;
use crate::error::NetError;
use crate::handshake::{accept_handshake, CAP_RPC_ERROR_REPLY};
use crate::message::Message;
use crate::metrics;
use crate::rpc::error_reply::{RemoteFailureKind, RpcErrorReply};
use crate::rpc::handler::{HandlerOutcome, HandlerRegistry, PeerId};
use crate::rpc::write_batch::{split_coalescing, write_ready_frames};
use crate::task_pool::TaskPool;

/// Callback invoked when the server accepts an inbound peer connection.
pub trait InboundPeerCallback: Send + Sync {
    /// `capabilities` are the bits the peer advertised on the inbound
    /// handshake (`handshake::CAP_*`); `0` for a peer whose build predates
    /// them. The callback records them so a peer that restarted with a newer
    /// build is visible to capability-gated features without the observer
    /// restarting (t_d853fa2a).
    ///
    /// `data_center`/`rack` are the inbound peer's advertised topology, if it
    /// announced any (`None` = an older peer or none configured; the callee
    /// must treat that as "same DC as local", exactly as before this carried
    /// a payload).
    fn on_inbound_peer(
        &self,
        peer_id: PeerId,
        cql_broadcast: Option<String>,
        internode_broadcast: Option<String>,
        capabilities: u32,
        data_center: Option<String>,
        rack: Option<String>,
    );
}

/// Whether the server's listening socket is open. `shutdown` waits for
/// `Closed`, so the port is free when it returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ListenerState {
    NotStarted,
    Listening,
    Closed,
}

/// The bound listening socket, owned by the accept loop. Dropping it closes
/// the socket and THEN marks the listener `Closed`, whether the accept loop
/// exited or its task was dropped unpolled (a runtime shutting down), so
/// `shutdown` never waits on a listener that is already gone.
struct BoundListener {
    listener: Option<TcpListener>,
    state: Arc<tokio::sync::watch::Sender<ListenerState>>,
}

impl BoundListener {
    fn new(listener: TcpListener, state: Arc<tokio::sync::watch::Sender<ListenerState>>) -> Self {
        state.send_replace(ListenerState::Listening);
        Self {
            listener: Some(listener),
            state,
        }
    }

    fn get(&self) -> &TcpListener {
        self.listener
            .as_ref()
            .expect("the listener is only taken in drop")
    }
}

impl Drop for BoundListener {
    fn drop(&mut self) {
        drop(self.listener.take());
        self.state.send_replace(ListenerState::Closed);
    }
}

pub struct RpcServer {
    config: Arc<NetConfig>,
    local_host_id: uuid::Uuid,
    registry: Arc<HandlerRegistry>,
    active_connections: Arc<AtomicUsize>,
    cancel: CancellationToken,
    listener_state: Arc<tokio::sync::watch::Sender<ListenerState>>,
    bound_addr: tokio::sync::watch::Sender<Option<std::net::SocketAddr>>,
    #[allow(dead_code)]
    bound_addr_rx: tokio::sync::watch::Receiver<Option<std::net::SocketAddr>>,
    inbound_callback: Option<Arc<dyn InboundPeerCallback>>,
    /// Aggregate bandwidth counters across all inbound connections.
    pub bandwidth: Arc<super::client::BandwidthMetrics>,
    /// Dedicated runtime for non-Raft connections (data, bulk, bootstrap).
    data_runtime: Option<Arc<tokio::runtime::Runtime>>,
    /// Dedicated runtime for Raft RPC handlers.
    raft_runtime: Option<Arc<tokio::runtime::Runtime>>,
}

impl RpcServer {
    pub fn new(
        config: NetConfig,
        local_host_id: uuid::Uuid,
        registry: Arc<HandlerRegistry>,
    ) -> Self {
        let (bound_addr, bound_addr_rx) = tokio::sync::watch::channel(None);
        Self {
            config: Arc::new(config),
            local_host_id,
            registry,
            active_connections: Arc::new(AtomicUsize::new(0)),
            cancel: CancellationToken::new(),
            listener_state: Arc::new(tokio::sync::watch::channel(ListenerState::NotStarted).0),
            bound_addr,
            bound_addr_rx,
            inbound_callback: None,
            bandwidth: Arc::new(super::client::BandwidthMetrics::new()),
            data_runtime: None,
            raft_runtime: None,
        }
    }

    /// Set a dedicated runtime for non-Raft connections (data, bulk, bootstrap).
    pub fn with_data_runtime(mut self, rt: Arc<tokio::runtime::Runtime>) -> Self {
        self.data_runtime = Some(rt);
        self
    }

    /// Set a dedicated runtime for Raft RPC handlers.
    pub fn with_raft_runtime(mut self, rt: Arc<tokio::runtime::Runtime>) -> Self {
        self.raft_runtime = Some(rt);
        self
    }

    /// Set a callback for inbound peer connections. Called after handshake succeeds.
    pub fn with_inbound_callback(mut self, cb: Arc<dyn InboundPeerCallback>) -> Self {
        self.inbound_callback = Some(cb);
        self
    }

    fn data_task_pool(&self) -> TaskPool {
        TaskPool::from_optional_runtime("internode-data", self.data_runtime.clone())
    }

    fn raft_task_pool(&self) -> TaskPool {
        TaskPool::from_optional_runtime("internode-raft", self.raft_runtime.clone())
    }

    /// Stop accepting, wait for the listening socket to close, then wait for
    /// in-flight connections to drain, all within `drain_timeout`. When this
    /// returns without a warning the port is free and no connection is being
    /// served. Connections still active at the deadline are abandoned (the OS
    /// closes their sockets), and that is logged with how many there were.
    ///
    /// # Cancel Safety
    ///
    /// Cancel-safe. Shutdown is signalled via `CancellationToken::cancel`, an
    /// instantaneous, idempotent operation. In-flight connections run to
    /// completion within the drain window whether or not this future is dropped.
    pub async fn shutdown(&self, drain_timeout: Duration) {
        self.cancel.cancel();
        let mut listener = self.listener_state.subscribe();
        let drained = tokio::time::timeout(drain_timeout, async {
            // The sender lives in `self`, so this cannot see a closed channel.
            let _ = listener
                .wait_for(|state| *state != ListenerState::Listening)
                .await;
            self.wait_for_connections().await;
        })
        .await;
        if drained.is_err() {
            tracing::warn!(
                listener = ?*self.listener_state.borrow(),
                active_connections = self.active_connections.load(Ordering::Acquire),
                ?drain_timeout,
                "RpcServer shutdown: drain deadline passed; abandoning what is left"
            );
        }
    }

    /// Busy-poll until no active connections remain.
    async fn wait_for_connections(&self) {
        loop {
            if self.active_connections.load(Ordering::Acquire) == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Build TLS acceptor and store it, then start listening.
    pub async fn start_and_get_addr(
        self: &Arc<Self>,
    ) -> crate::error::Result<std::net::SocketAddr> {
        // Build TLS acceptor if configured (must happen before spawning)
        let tls_acceptor = crate::tls::build_tls_acceptor(&self.config)?;

        // Create the TCP listener on the Data runtime (if available) so ALL
        // connection handlers and their frame readers run there — not on the
        // main runtime where they'd compete with CQL/bootstrap work.
        let bind_addr = self.config.bind_addr;
        let server = self.clone();
        let data_task_pool = self.data_task_pool();

        if self.data_runtime.is_some() {
            let bound_addr_tx = self.bound_addr.clone();
            data_task_pool.spawn(async move {
                match TcpListener::bind(bind_addr).await {
                    Ok(listener) => {
                        let addr = match listener.local_addr() {
                            Ok(addr) => addr,
                            Err(e) => {
                                tracing::error!(%e, "failed to read local_addr after bind");
                                // Best-effort signal — the parent's rx.changed()
                                // will return Err and surface as StartupFailed.
                                if bound_addr_tx.send(None).is_err() {
                                    tracing::error!(
                                        "bound_addr receiver dropped before failure could be reported"
                                    );
                                }
                                return;
                            }
                        };
                        let listener = BoundListener::new(listener, Arc::clone(&server.listener_state));
                        if let Err(e) = bound_addr_tx.send(Some(addr)) {
                            // Receiver gone — parent gave up before bind completed.
                            // Continue serving anyway (some other peer may still
                            // connect), but loudly record the lost notification
                            // so a confused parent caller is observable.
                            tracing::error!(
                                %addr,
                                error = %e,
                                "bound_addr receiver dropped; caller will see StartupFailed"
                            );
                        }
                        tracing::info!(%addr, "internode server listening (data runtime)");
                        server.accept_loop(listener, tls_acceptor).await;
                    }
                    Err(e) => {
                        // Surface BUG-001-style guidance: a port-7000 EADDRINUSE
                        // on macOS is almost certainly ControlCenter, not user
                        // contention. The diagnostic prints the actionable fix.
                        let diag = crate::error::bind_failure_diagnostic(&bind_addr, &e);
                        tracing::error!(diag = %diag, %e, "failed to bind internode server");
                        // Notify the waiting caller so it doesn't hang forever.
                        if bound_addr_tx.send(None).is_err() {
                            tracing::error!(
                                "bound_addr receiver dropped before bind error could be reported"
                            );
                        }
                    }
                }
            });
            // Wait for the bind to complete (either Some(addr) or None on failure).
            let mut rx = self.bound_addr_rx.clone();
            rx.changed().await.map_err(|_| {
                NetError::StartupFailed("bound_addr channel closed before bind completed".into())
            })?;
            let bound = *rx.borrow_and_update();
            match bound {
                Some(addr) => Ok(addr),
                None => Err(NetError::StartupFailed(
                    "internode server failed to bind (see logs)".into(),
                )),
            }
        } else {
            let listener = match TcpListener::bind(bind_addr).await {
                Ok(l) => l,
                Err(e) => {
                    let diag = crate::error::bind_failure_diagnostic(&bind_addr, &e);
                    tracing::error!(diag = %diag, %e, "failed to bind internode server");
                    return Err(NetError::Io(e));
                }
            };
            let addr = listener.local_addr()?;
            // No external waiter on this branch — bound_addr is updated for any
            // future subscribers and to keep the watch state coherent. If the
            // send fails it means no subscribers existed yet, which is benign
            // here (Ok(addr) is returned synchronously below). Log so the
            // event is still observable.
            if let Err(e) = self.bound_addr.send(Some(addr)) {
                tracing::debug!(
                    %addr,
                    error = %e,
                    "bound_addr update had no subscribers (synchronous start path)"
                );
            }
            // Marked listening before `start` returns, so a `shutdown` right
            // after it waits on this socket even if the loop has not run yet.
            let listener = BoundListener::new(listener, Arc::clone(&self.listener_state));
            tracing::info!(%addr, "internode server listening");
            data_task_pool.spawn(async move { server.accept_loop(listener, tls_acceptor).await });
            Ok(addr)
        }
    }

    async fn accept_loop(
        self: Arc<Self>,
        listener: BoundListener,
        tls_acceptor: Option<TlsAcceptor>,
    ) {
        loop {
            // Biased: once shutdown is signalled no further connection is
            // accepted, even one already waiting in the backlog.
            let (stream, peer_addr) = tokio::select! {
                biased;
                _ = self.cancel.cancelled() => {
                    tracing::info!("RpcServer: stopping accept loop");
                    break;
                }
                result = listener.get().accept() => {
                    match result {
                        Ok(conn) => conn,
                        Err(e) => {
                            tracing::error!(error = %e, "accept error");
                            continue;
                        }
                    }
                }
            };

            let current = self.active_connections.load(Ordering::Relaxed);
            // Disable Nagle, as the client-facing front ends do. A peer reply is
            // written in several small messages, and each segment after the first
            // otherwise waits for the peer's delayed ACK (~40ms) on a real
            // network — the same defect measured on the PostgreSQL front end.
            if let Err(error) = stream.set_nodelay(true) {
                tracing::debug!(%peer_addr, %error, "could not set TCP_NODELAY on RPC socket");
            }
            // The accepting side has no health probe of its own: without these
            // timers a peer that vanishes without closing leaks this socket
            // and its tasks (see `liveness`).
            if let Err(error) = super::liveness::arm_dead_peer_detection(&stream) {
                tracing::warn!(
                    %peer_addr,
                    %error,
                    "could not arm dead-peer detection on the accepted internode socket; \
                     if this peer vanishes without closing, the connection is never reclaimed"
                );
            }
            if current >= self.config.max_connections {
                tracing::warn!(%peer_addr, "rejecting: max connections reached");
                let config = self.config.clone();
                let host_id = self.local_host_id;
                self.data_task_pool().spawn(async move {
                    let mut framed =
                        Framed::new(stream, InternodeCodec::new(config.max_frame_body_size));
                    if let Some(Ok(_frame)) = framed.next().await {
                        let ack = Message::HandshakeAck {
                            host_id,
                            protocol_version: crate::handshake::PROTOCOL_VERSION,
                            chosen_compression: 0,
                            accepted: false,
                            reason: "overloaded".to_string(),
                            cql_broadcast: None,
                            internode_broadcast: None,
                            capabilities: config.advertised_capabilities,
                            // A refused handshake advertises no topology: the
                            // peer is not admitted, so telling it where we live
                            // would be information it cannot use.
                            data_center: None,
                            rack: None,
                        };
                        let mut body = bytes::BytesMut::new();
                        if let Err(e) = ack.encode(&mut body) {
                            tracing::error!(%peer_addr, %e, "overload rejection ack failed to encode");
                            return;
                        }
                        let body_len = u32::try_from(body.len())
                            .expect("a HandshakeAck body is a few hundred bytes");
                        let frame = Frame {
                            header: FrameHeader::new(
                                MsgType::HandshakeAck,
                                Lane::Raft,
                                0,
                                body_len,
                            ),
                            body: body.freeze(),
                        };
                        if let Err(e) = framed.send(frame).await {
                            tracing::warn!(%peer_addr, %e, "overload rejection ack was not delivered");
                        }
                    }
                });
                continue;
            }

            self.active_connections.fetch_add(1, Ordering::Relaxed);
            let server = self.clone();
            let tls_acceptor = tls_acceptor.clone();
            self.data_task_pool().spawn(async move {
                let result = if let Some(acceptor) = tls_acceptor {
                    match tokio::time::timeout(Duration::from_secs(10), acceptor.accept(stream))
                        .await
                    {
                        Ok(Ok(tls_stream)) => server.handle_connection(tls_stream, peer_addr).await,
                        Ok(Err(e)) => {
                            tracing::warn!(%peer_addr, "TLS handshake failed: {e}");
                            Err(NetError::Protocol(format!("TLS handshake failed: {e}")))
                        }
                        Err(_) => {
                            tracing::warn!(%peer_addr, "TLS handshake timeout");
                            Err(NetError::Timeout("TLS handshake".into()))
                        }
                    }
                } else {
                    server.handle_connection(stream, peer_addr).await
                };
                if let Err(e) = result {
                    tracing::error!(%peer_addr, error = %e, "connection error");
                }
                server.active_connections.fetch_sub(1, Ordering::Relaxed);
            });
        }
    }

    async fn handle_connection<S>(
        &self,
        stream: S,
        peer_addr: std::net::SocketAddr,
    ) -> crate::error::Result<()>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let mut framed = Framed::new(stream, InternodeCodec::new(self.config.max_frame_body_size));

        // Handshake with timeout (T5)
        let peer = tokio::time::timeout(
            self.config.handshake_timeout,
            accept_handshake(&mut framed, &self.config, self.local_host_id),
        )
        .await
        .map_err(|_| NetError::Timeout("handshake".into()))??;

        let peer_id = (peer.host_id, peer_addr);
        tracing::info!(?peer_id, "peer connected (inbound)");

        // Notify callback about inbound peer
        if let Some(cb) = &self.inbound_callback {
            cb.on_inbound_peer(
                peer_id,
                peer.cql_broadcast,
                peer.internode_broadcast,
                peer.capabilities,
                peer.data_center,
                peer.rack,
            );
        }

        let error_replies = peer.capabilities & CAP_RPC_ERROR_REPLY != 0;

        // Concurrent frame handling: split read/write, dispatch handlers
        // to the Data runtime so they don't block frame reading.
        let (sink, mut stream) = split_coalescing(framed);
        let registry = self.registry.clone();
        let bandwidth = self.bandwidth.clone();

        // Frame reading stays on the main runtime (tokio I/O handles can't
        // move between runtimes). Handlers are dispatched to dedicated runtimes.
        let (resp_tx, resp_rx) = tokio::sync::mpsc::channel::<Frame>(64);
        let write_task =
            self.data_task_pool()
                .spawn(write_responses(sink, resp_rx, bandwidth.clone(), peer_id));

        while let Some(frame_result) = stream.next().await {
            let frame = match frame_result {
                Ok(f) => f,
                Err(e) => {
                    tracing::error!(?peer_id, %e, "frame read error");
                    break;
                }
            };
            bandwidth.bytes_received.fetch_add(
                frame.body.len() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            let msg_type = frame.header.msg_type;
            let route = ReplyRoute {
                peer_id,
                msg_type,
                lane: frame.header.lane,
                stream_id: frame.header.stream_id,
                fire_and_forget: frame.header.flags & FLAG_FIRE_AND_FORGET != 0,
                error_replies,
                max_frame_body_size: self.config.max_frame_body_size,
                resp_tx: resp_tx.clone(),
            };
            let msg = match Message::decode(msg_type, &mut frame.body.clone()) {
                Ok(m) => m,
                Err(e) => {
                    route
                        .fail(RemoteFailureKind::RequestDecodeFailed, &e.to_string())
                        .await;
                    continue;
                }
            };

            // Dispatch handlers to the appropriate runtime.
            // Raft handlers → Raft runtime (isolated from data-path load).
            // Data/Bulk handlers → Data runtime (isolated from main runtime).
            // Fallback → main runtime.
            let handler = run_handler(registry.clone(), route, msg);

            if msg_type.is_ordered_stream_response() {
                // Frames of one streaming range-read response (chunk /
                // heartbeat / done) form a single ordered, per-request
                // stream. The coordinator's StreamFrameRouter enforces a
                // strict, contiguous chunk `seq` and closes the route on
                // the first gap — so spawning one task per frame here lets
                // chunk seq=N+1 overtake seq=N under tokio scheduling and
                // trips that check mid-stream (ChannelClosedBeforeDone),
                // which a wide-partition scan reliably hits once the
                // response spans many row-capped chunks. Run the handler
                // inline to preserve wire order. It is non-blocking
                // (decode + StreamRouter::route via try_send), so it
                // cannot stall frame reading the way the producer-side
                // RangeReadStreamRequest storage read would. `run_handler`
                // catches a panic, so one cannot unwind through this loop and
                // take the whole connection down.
                handler.await;
            } else if msg_type.is_raft() {
                self.raft_task_pool().spawn(handler);
            } else if msg_type.completes_inline() {
                // A replica write normally finishes on its first poll, so
                // spawning a task for it costs a spawn and a cross-thread wake
                // for nothing. Poll it once here; only a handler still pending
                // (schema-arrival wait, a full response queue) moves to a task,
                // so a waiting handler never stalls this connection. Every
                // resource it polled re-registers its waker when the task
                // polls it again.
                let mut handler = Box::pin(handler);
                let pending = {
                    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                    std::future::Future::poll(handler.as_mut(), &mut cx).is_pending()
                };
                if pending {
                    self.data_task_pool().spawn(handler);
                }
            } else {
                self.data_task_pool().spawn(handler);
            }
        }

        drop(resp_tx);
        if let Err(e) = write_task.await {
            tracing::error!(?peer_id, %e, "internode response writer task failed");
        }

        tracing::info!(?peer_id, "peer disconnected");
        Ok(())
    }
}

/// Drain one connection's response frames onto its socket.
pub(super) async fn write_responses<S>(
    mut sink: SplitSink<Framed<S, InternodeCodec>, Frame>,
    mut resp_rx: mpsc::Receiver<Frame>,
    bandwidth: Arc<super::client::BandwidthMetrics>,
    peer_id: PeerId,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    // Responses that are ready together share one socket write; a response
    // never waits for one that is not queued yet (see `write_batch`).
    while let Some(first) = resp_rx.recv().await {
        let written = write_ready_frames(&mut sink, &mut resp_rx, first, |frame| {
            bandwidth
                .bytes_sent
                .fetch_add(frame.body.len() as u64, Ordering::Relaxed);
        })
        .await;
        if let Err(e) = written {
            // Handlers still running for this connection see their send fail
            // and log it; the requester sees the connection close.
            tracing::warn!(?peer_id, %e, "internode response write failed; closing the writer");
            break;
        }
    }
}

/// Where and how to answer one inbound request frame.
struct ReplyRoute {
    peer_id: PeerId,
    msg_type: MsgType,
    lane: Lane,
    stream_id: u32,
    /// The requester expects no answer, so a failure can only be logged.
    fire_and_forget: bool,
    /// The requester advertised [`CAP_RPC_ERROR_REPLY`].
    error_replies: bool,
    max_frame_body_size: u32,
    resp_tx: mpsc::Sender<Frame>,
}

impl ReplyRoute {
    /// Send the handler's response, or an error reply if it cannot be framed.
    async fn respond(&self, response: Message) {
        let response_type = response.msg_type();
        let mut body = BytesMut::new();
        if let Err(e) = response.encode(&mut body) {
            let detail = format!("{response_type:?} response failed to encode: {e}");
            self.fail(RemoteFailureKind::ResponseEncodeFailed, &detail)
                .await;
            return;
        }
        let framable = u32::try_from(body.len())
            .ok()
            .filter(|len| *len <= self.max_frame_body_size);
        let Some(body_len) = framable else {
            let detail = format!(
                "{response_type:?} response is {} bytes; the frame limit is {}",
                body.len(),
                self.max_frame_body_size
            );
            self.fail(RemoteFailureKind::ResponseTooLarge, &detail)
                .await;
            return;
        };
        let header = FrameHeader::new(response_type, self.lane, self.stream_id, body_len);
        self.send(Frame {
            header,
            body: body.freeze(),
        })
        .await;
    }

    /// Log and count a request that will get no response, then tell the
    /// requester so it releases its stream slot now rather than at its lane
    /// timeout. Fire-and-forget requests and peers that predate error replies
    /// get the log line only.
    async fn fail(&self, kind: RemoteFailureKind, detail: &str) {
        metrics::record_rpc_handler_failure(kind);
        let reply_sent = !self.fire_and_forget && self.error_replies;
        let requester_outcome = if self.fire_and_forget {
            "none: fire-and-forget"
        } else if reply_sent {
            "error reply sent"
        } else {
            "none: peer predates error replies and fails at its lane timeout"
        };
        tracing::error!(
            peer = ?self.peer_id,
            msg_type = ?self.msg_type,
            stream_id = self.stream_id,
            %kind,
            detail,
            requester_outcome,
            "internode RPC request failed"
        );
        if !reply_sent {
            return;
        }
        let reply = RpcErrorReply::new(kind, detail);
        let mut body = BytesMut::new();
        if let Err(e) = reply.encode(&mut body) {
            tracing::error!(
                peer = ?self.peer_id,
                stream_id = self.stream_id,
                %e,
                "error reply failed to encode; the requester fails at its lane timeout"
            );
            return;
        }
        let body_len = u32::try_from(body.len())
            .expect("an error reply body is bounded by MAX_DETAIL_BYTES plus 3 bytes");
        let mut header = FrameHeader::new(self.msg_type, self.lane, self.stream_id, body_len);
        header.flags |= FLAG_RPC_ERROR;
        self.send(Frame {
            header,
            body: body.freeze(),
        })
        .await;
    }

    async fn send(&self, frame: Frame) {
        if self.resp_tx.send(frame).await.is_err() {
            tracing::warn!(
                peer = ?self.peer_id,
                msg_type = ?self.msg_type,
                stream_id = self.stream_id,
                "internode reply dropped: the connection's writer has exited; the \
                 requester fails when it sees the connection close"
            );
        }
    }
}

/// Run one request's handler and answer it, whatever the handler does.
///
/// A panic is caught here, at the dispatch boundary, instead of unwinding
/// into the spawned task (which dropped the reply and left the requester's
/// slot held until its lane timeout) or into the connection reader (which, on
/// the inline ordered-stream path, closed the whole connection). It stays
/// loud: an ERROR line with the panic message, the panic hook's own output,
/// and `ferrosa_net_rpc_handler_panics_total{msg_type}`.
async fn run_handler(registry: Arc<HandlerRegistry>, route: ReplyRoute, msg: Message) {
    // AssertUnwindSafe: after a panic nothing here touches the handler's
    // state again; we only report it. Shared state the handler left
    // half-updated is no less exposed than it was when tokio caught the same
    // panic at the task boundary.
    let dispatched =
        AssertUnwindSafe(registry.dispatch_outcome(route.peer_id, route.msg_type, msg))
            .catch_unwind()
            .await;
    match dispatched {
        Ok(HandlerOutcome::Reply(response)) => route.respond(response).await,
        Ok(HandlerOutcome::NoReply) => {}
        Ok(HandlerOutcome::Fail { kind, detail }) => route.fail(kind, &detail).await,
        Err(payload) => {
            metrics::record_rpc_handler_panic(route.msg_type);
            let detail = panic_message(payload.as_ref());
            route
                .fail(RemoteFailureKind::HandlerPanicked, &detail)
                .await;
        }
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "panic payload is not a string".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{Lane, MsgType};
    use crate::config::NetConfig;
    use crate::error::NetErrorKind;
    use crate::handshake::initiate_handshake;
    use crate::message::Message;
    use crate::rpc::handler::{HandlerRegistry, PeerId, RpcHandler};
    use bytes::BytesMut;
    use std::sync::Arc;
    use tokio::net::TcpStream;
    use tokio_util::codec::Framed;

    /// t_7cba4b23: the task spawned per inbound internode request is
    /// `run_handler`'s future; report its size next to the CQL-side probes.
    #[tokio::test]
    async fn report_inbound_rpc_task_size() {
        let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(1);
        let route = ReplyRoute {
            peer_id: (uuid::Uuid::nil(), "127.0.0.1:7000".parse().unwrap()),
            msg_type: MsgType::Ping,
            lane: Lane::Data,
            stream_id: 1,
            fire_and_forget: false,
            error_replies: true,
            max_frame_body_size: 1024,
            resp_tx,
        };
        let task = run_handler(
            Arc::new(HandlerRegistry::new()),
            route,
            Message::Ping {
                nonce: 1,
                sent_at: 0,
            },
        );
        eprintln!(
            "future size: {:<36} {:>7} bytes",
            "run_handler (spawned)",
            std::mem::size_of_val(&task)
        );
    }

    struct EchoPingHandler;

    #[async_trait::async_trait]
    impl RpcHandler for EchoPingHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            match msg {
                Message::Ping { nonce, .. } => Some(Message::Pong {
                    nonce,
                    ping_recv_at: 0,
                    sent_at: 0,
                }),
                _ => None,
            }
        }
    }

    #[tokio::test]
    async fn server_accepts_connection_and_completes_handshake() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = uuid::Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        let server = Arc::new(RpcServer::new(config.clone(), server_id, registry));

        let addr = server.start_and_get_addr().await.unwrap();
        let client_id = uuid::Uuid::new_v4();
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut framed = Framed::new(stream, InternodeCodec::new(config.max_frame_body_size));
        let peer = initiate_handshake(&mut framed, &config, client_id)
            .await
            .unwrap();
        assert_eq!(peer.host_id, server_id);
    }

    #[tokio::test]
    async fn server_rejects_when_max_connections_reached() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            max_connections: 1,
            ..NetConfig::default()
        };
        let server_id = uuid::Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        let server = Arc::new(RpcServer::new(config.clone(), server_id, registry));

        let addr = server.start_and_get_addr().await.unwrap();

        // First connection succeeds
        let stream1 = TcpStream::connect(addr).await.unwrap();
        let mut framed1 = Framed::new(stream1, InternodeCodec::new(config.max_frame_body_size));
        initiate_handshake(&mut framed1, &config, uuid::Uuid::new_v4())
            .await
            .unwrap();

        // Second connection: should be rejected with HandshakeFailed
        let stream2 = TcpStream::connect(addr).await.unwrap();
        let mut framed2 = Framed::new(stream2, InternodeCodec::new(config.max_frame_body_size));
        let result = initiate_handshake(&mut framed2, &config, uuid::Uuid::new_v4()).await;
        assert!(
            matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::HandshakeFailed(_)))
        );
    }

    #[tokio::test]
    async fn server_dispatches_message_to_handler() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = uuid::Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(MsgType::Ping, Arc::new(EchoPingHandler));
        let server = Arc::new(RpcServer::new(config.clone(), server_id, registry));

        let addr = server.start_and_get_addr().await.unwrap();
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut framed = Framed::new(stream, InternodeCodec::new(config.max_frame_body_size));
        initiate_handshake(&mut framed, &config, uuid::Uuid::new_v4())
            .await
            .unwrap();

        // Send Ping
        use futures::{SinkExt, StreamExt};
        let ping = Message::Ping {
            nonce: 42,
            sent_at: 0,
        };
        let mut body = BytesMut::new();
        ping.encode(&mut body).unwrap();
        let frame = Frame {
            header: FrameHeader::new(
                MsgType::Ping,
                Lane::Raft,
                1,
                u32::try_from(body.len()).unwrap(),
            ),
            body: body.freeze(),
        };
        framed.send(frame).await.unwrap();

        // Receive Pong
        let resp_frame = framed.next().await.unwrap().unwrap();
        let resp =
            Message::decode(resp_frame.header.msg_type, &mut resp_frame.body.clone()).unwrap();
        assert!(matches!(resp, Message::Pong { nonce: 42, .. }));
    }

    /// When `shutdown` returns, the listening socket is closed: the address can
    /// be bound again at once, which is what a restarting node does. Before the
    /// fix `shutdown` only signalled the accept loop, so the listener outlived
    /// it and a connect landed in its backlog (t_68b0a1df).
    #[tokio::test]
    async fn the_listener_is_closed_when_shutdown_returns() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let registry = Arc::new(HandlerRegistry::new());
        let server = Arc::new(RpcServer::new(config, uuid::Uuid::new_v4(), registry));
        let addr = server.start_and_get_addr().await.unwrap();

        server.shutdown(Duration::from_millis(200)).await;

        let rebound = std::net::TcpListener::bind(addr);
        assert!(
            rebound.is_ok(),
            "the server's listener was still open after shutdown returned: {rebound:?}"
        );
    }

    /// After shutdown(), the listener should stop accepting new connections.
    #[tokio::test]
    async fn shutdown_stops_accepting_connections() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = uuid::Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        let server = Arc::new(RpcServer::new(config.clone(), server_id, registry));

        let addr = server.start_and_get_addr().await.unwrap();

        // Confirm the server is up: a connection + handshake should succeed.
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut framed = Framed::new(stream, InternodeCodec::new(config.max_frame_body_size));
        initiate_handshake(&mut framed, &config, uuid::Uuid::new_v4())
            .await
            .unwrap();
        // Drop the framed connection so the server-side handler exits and the
        // active_connections counter returns to zero before we call shutdown.
        drop(framed);

        // Give the connection handler a moment to decrement the counter.
        tokio::time::sleep(Duration::from_millis(20)).await;

        // Shut down with a generous drain timeout.
        server.shutdown(Duration::from_millis(200)).await;

        // After shutdown the accept loop has exited, so the listener is dropped.
        // New connection attempts should be refused at the OS level (connection
        // refused) or at least the server will not process them.
        let connect_result =
            tokio::time::timeout(Duration::from_millis(200), TcpStream::connect(addr)).await;

        match connect_result {
            // Connection refused — OS already closed the port.
            Ok(Err(_)) => {}
            // Timeout — the listen socket is gone but the OS hasn't recycled the port yet.
            Err(_) => {}
            // Connected — verify the server no longer performs a handshake by reading EOF.
            Ok(Ok(stream)) => {
                let mut framed2 =
                    Framed::new(stream, InternodeCodec::new(config.max_frame_body_size));
                // The accept loop is not running, so no handshake frame will arrive.
                // framed.next() should return None (EOF) quickly.
                let frame = tokio::time::timeout(Duration::from_millis(200), framed2.next()).await;
                // Either timeout or EOF — either way, no new connection is served.
                assert!(
                    frame.is_err() || frame.unwrap().is_none(),
                    "server must not serve connections after shutdown"
                );
            }
        }
    }

    /// A slow handler that blocks for a configurable duration, used to hold a
    /// connection open while shutdown drains.
    struct SlowHandler {
        delay: Duration,
    }

    #[async_trait::async_trait]
    impl RpcHandler for SlowHandler {
        async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
            tokio::time::sleep(self.delay).await;
            match msg {
                Message::Ping { nonce, .. } => Some(Message::Pong {
                    nonce,
                    ping_recv_at: 0,
                    sent_at: 0,
                }),
                _ => None,
            }
        }
    }

    /// shutdown() should wait for an in-flight handler to complete before returning
    /// when the drain timeout is long enough.
    #[tokio::test]
    async fn shutdown_waits_for_inflight() {
        let handler_delay = Duration::from_millis(80);
        let drain_timeout = Duration::from_millis(500);

        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = uuid::Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(
            MsgType::Ping,
            Arc::new(SlowHandler {
                delay: handler_delay,
            }),
        );
        let server = Arc::new(RpcServer::new(config.clone(), server_id, registry));

        let addr = server.start_and_get_addr().await.unwrap();

        // Connect and complete handshake so an active connection is counted.
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut framed = Framed::new(stream, InternodeCodec::new(config.max_frame_body_size));
        initiate_handshake(&mut framed, &config, uuid::Uuid::new_v4())
            .await
            .unwrap();

        // Send a Ping which will be processed slowly by SlowHandler.
        use futures::SinkExt;
        let ping = Message::Ping {
            nonce: 99,
            sent_at: 0,
        };
        let mut body = BytesMut::new();
        ping.encode(&mut body).unwrap();
        let frame = Frame {
            header: FrameHeader::new(
                MsgType::Ping,
                Lane::Raft,
                1,
                u32::try_from(body.len()).unwrap(),
            ),
            body: body.freeze(),
        };
        framed.send(frame).await.unwrap();

        // Kick off shutdown concurrently. The drain window is long enough that
        // the slow handler should finish inside it.
        let server_clone = server.clone();
        let shutdown_handle = tokio::spawn(async move {
            server_clone.shutdown(drain_timeout).await;
        });

        // Receive the Pong — proves the handler ran to completion.
        let resp_frame = tokio::time::timeout(drain_timeout, framed.next())
            .await
            .expect("expected pong before drain timeout")
            .expect("stream should not be closed")
            .expect("expected valid frame");
        let resp =
            Message::decode(resp_frame.header.msg_type, &mut resp_frame.body.clone()).unwrap();
        assert!(
            matches!(resp, Message::Pong { nonce: 99, .. }),
            "expected Pong nonce=99"
        );

        // Drop our end so the server-side connection task exits and the counter
        // goes to zero, letting shutdown() complete.
        drop(framed);
        shutdown_handle.await.unwrap();

        // After shutdown the active connection counter must be zero.
        assert_eq!(server.active_connections.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn bandwidth_metrics_track_bytes() {
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = uuid::Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(MsgType::Ping, Arc::new(EchoPingHandler));
        let server = Arc::new(RpcServer::new(config.clone(), server_id, registry));

        let addr = server.start_and_get_addr().await.unwrap();

        let client =
            crate::rpc::client::RpcClient::connect(Arc::new(config), uuid::Uuid::new_v4(), addr)
                .await
                .unwrap();

        let _resp = client
            .send(
                Message::Ping {
                    nonce: 7,
                    sent_at: 0,
                },
                Lane::Raft,
            )
            .await
            .unwrap();

        // Client should have tracked bytes sent > 0.
        let sent = client
            .bandwidth
            .bytes_sent
            .load(std::sync::atomic::Ordering::Relaxed);
        assert!(sent > 0, "client bytes_sent should be > 0, got {sent}");

        // Client should have tracked bytes received > 0.
        let received = client
            .bandwidth
            .bytes_received
            .load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            received > 0,
            "client bytes_received should be > 0, got {received}"
        );

        // Server-side bandwidth counters may need a small delay for the
        // dispatch loop to process; check that the server has the counters
        // available (non-zero after processing at least one request).
        tokio::time::sleep(Duration::from_millis(50)).await;
        let server_recv = server
            .bandwidth
            .bytes_received
            .load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            server_recv > 0,
            "server bytes_received should be > 0, got {server_recv}"
        );
    }

    /// P0-07: bind on an unavailable port returns NetErrorKind::StartupFailed,
    /// not a hang or a Protocol error. The synchronous start branch
    /// (no data_runtime) surfaces the I/O error directly via `?`.
    #[tokio::test]
    async fn bind_failure_returns_startup_or_io_error_sync_path() {
        // Hold a listener on a real port, then try to bind to the same port.
        let blocker = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let blocked_addr = blocker.local_addr().unwrap();

        let registry = Arc::new(HandlerRegistry::new());
        let config = NetConfig {
            bind_addr: blocked_addr,
            ..NetConfig::default()
        };
        let server = Arc::new(RpcServer::new(config, uuid::Uuid::new_v4(), registry));

        let res = server.start_and_get_addr().await;
        assert!(
            res.is_err(),
            "binding to an in-use port should fail, got: {res:?}"
        );
        // Sync path: I/O error from TcpListener::bind propagates as NetErrorKind::Io.
        match res.as_ref().map_err(NetError::kind) {
            Err(NetErrorKind::Io(_)) | Err(NetErrorKind::StartupFailed(_)) => {}
            other => panic!("expected Io or StartupFailed, got {other:?}"),
        }
        drop(blocker);
    }

    /// P0-07: end-to-end check that two nodes can connect over the new code
    /// path — minimum multinode (pair) coverage so the bind-notification +
    /// alive-channel changes are exercised against a live peer.
    #[tokio::test]
    async fn pair_nodes_handshake_and_round_trip() {
        struct EchoPing;
        #[async_trait::async_trait]
        impl RpcHandler for EchoPing {
            async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                match msg {
                    Message::Ping { nonce, .. } => Some(Message::Pong {
                        nonce,
                        ping_recv_at: 0,
                        sent_at: 0,
                    }),
                    _ => None,
                }
            }
        }

        // Node A and Node B both run the new bind path.
        let node_a_id = uuid::Uuid::new_v4();
        let node_b_id = uuid::Uuid::new_v4();

        let mk_server = |node_id| {
            let registry = Arc::new(HandlerRegistry::new());
            registry.register(MsgType::Ping, Arc::new(EchoPing));
            let config = NetConfig {
                bind_addr: "127.0.0.1:0".parse().unwrap(),
                ..NetConfig::default()
            };
            (
                Arc::new(RpcServer::new(config.clone(), node_id, registry)),
                Arc::new(config),
            )
        };

        let (server_a, config_a) = mk_server(node_a_id);
        let (server_b, _config_b) = mk_server(node_b_id);

        let addr_a = server_a.start_and_get_addr().await.unwrap();
        let addr_b = server_b.start_and_get_addr().await.unwrap();
        assert_ne!(addr_a, addr_b);

        // A → B
        let client_ab = crate::rpc::client::RpcClient::connect(config_a.clone(), node_a_id, addr_b)
            .await
            .unwrap();
        let resp = client_ab
            .send(
                Message::Ping {
                    nonce: 1,
                    sent_at: 0,
                },
                crate::codec::Lane::Data,
            )
            .await
            .unwrap();
        assert!(matches!(resp, Message::Pong { nonce: 1, .. }));

        // B → A (proves the bind-notification path on both sides delivered).
        let client_ba = crate::rpc::client::RpcClient::connect(config_a, node_b_id, addr_a)
            .await
            .unwrap();
        let resp = client_ba
            .send(
                Message::Ping {
                    nonce: 2,
                    sent_at: 0,
                },
                crate::codec::Lane::Data,
            )
            .await
            .unwrap();
        assert!(matches!(resp, Message::Pong { nonce: 2, .. }));
    }

    /// Regression (range-stream chunk reorder closes route): frames of a
    /// single streaming range-read response must be dispatched in wire
    /// order. The coordinator's `StreamFrameRouter` enforces a strict,
    /// contiguous chunk `seq` and closes the route on the first gap, so a
    /// reorder here surfaces downstream as `ChannelClosedBeforeDone` — the
    /// fault a wide-partition scan (many row-capped chunks) reliably hits.
    ///
    /// This handler sleeps LONGER for earlier markers. Under the old
    /// one-task-per-frame dispatch the later (shorter-sleep) frames finish
    /// first, recording `[2, 1, 0]`. In-order inline dispatch makes the
    /// reader await each stream-response handler before reading the next
    /// frame, so the recorded order is exactly the wire order `[0, 1, 2]`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stream_response_frames_dispatch_in_wire_order() {
        use futures::SinkExt;

        struct OrderRecorder {
            order: Arc<std::sync::Mutex<Vec<u8>>>,
        }
        #[async_trait::async_trait]
        impl RpcHandler for OrderRecorder {
            async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                if let Message::RangeReadStreamChunk(body) = msg {
                    let marker = body.first().copied().unwrap_or(0);
                    // Earlier markers sleep longer: any concurrency would
                    // let later frames record ahead of earlier ones.
                    tokio::time::sleep(Duration::from_millis(50 * (3 - marker as u64))).await;
                    self.order.lock().unwrap().push(marker);
                }
                None
            }
        }

        let order = Arc::new(std::sync::Mutex::new(Vec::new()));
        let config = NetConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            ..NetConfig::default()
        };
        let server_id = uuid::Uuid::new_v4();
        let registry = Arc::new(HandlerRegistry::new());
        registry.register(
            MsgType::RangeReadStreamChunk,
            Arc::new(OrderRecorder {
                order: order.clone(),
            }),
        );
        let server = Arc::new(RpcServer::new(config.clone(), server_id, registry));

        let addr = server.start_and_get_addr().await.unwrap();
        let stream = TcpStream::connect(addr).await.unwrap();
        let mut framed = Framed::new(stream, InternodeCodec::new(config.max_frame_body_size));
        initiate_handshake(&mut framed, &config, uuid::Uuid::new_v4())
            .await
            .unwrap();

        // Three chunk frames, markers 0,1,2, sent back-to-back in order.
        for marker in 0u8..3 {
            let body = bytes::Bytes::copy_from_slice(&[marker]);
            let frame = Frame {
                header: FrameHeader::new(
                    MsgType::RangeReadStreamChunk,
                    Lane::Bulk,
                    1,
                    u32::try_from(body.len()).unwrap(),
                ),
                body,
            };
            framed.send(frame).await.unwrap();
        }

        // Wait until all three frames have been recorded (bounded).
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if order.lock().unwrap().len() == 3 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "handler did not observe all three chunk frames within the deadline"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(
            *order.lock().unwrap(),
            vec![0, 1, 2],
            "stream-response frames must be dispatched in wire order; a reorder \
             closes the StreamFrameRouter route mid-stream (ChannelClosedBeforeDone)"
        );
    }

    /// A replica write (`MutationForward`) completes on its first poll in the
    /// normal case: the handler's storage write is synchronous. Spawning a task
    /// per frame for it only added a spawn and a cross-thread wake per replica
    /// write (t_f19500d6). The server polls it once in the read loop and spawns
    /// only if it is still pending, so a handler that waits never stalls the
    /// connection.
    mod inline_dispatch {
        use super::failure_replies::{connected_client, registry_with};
        use super::*;
        use crate::rpc::client::RpcClient;
        use std::sync::Mutex;

        /// Records the tokio task each request ran in. A request whose
        /// body is `b"wait"` waits until `release` is notified.
        struct TaskRecorder {
            tasks: Mutex<Vec<Option<tokio::task::Id>>>,
            release: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl RpcHandler for TaskRecorder {
            async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                self.tasks.lock().unwrap().push(tokio::task::try_id());
                if let Message::MutationForward(body) = &msg {
                    if body.as_ref() == b"wait" {
                        self.release.notified().await;
                    }
                }
                Some(Message::MutationAck(bytes::Bytes::new()))
            }
        }

        fn recorder() -> Arc<TaskRecorder> {
            Arc::new(TaskRecorder {
                tasks: Mutex::new(Vec::new()),
                release: tokio::sync::Notify::new(),
            })
        }

        async fn forward(client: &RpcClient, body: &'static [u8]) -> crate::error::Result<Message> {
            client
                .send_with_timeout(
                    Message::MutationForward(bytes::Bytes::from_static(body)),
                    Lane::Data,
                    Lane::Data.timeout(),
                )
                .await
        }

        /// RED before the change: every frame got its own spawned task, so the
        /// two writes recorded two different task ids.
        #[tokio::test(start_paused = true)]
        async fn replica_writes_that_complete_at_once_run_in_the_read_loop_not_a_task_each() {
            let handler = recorder();
            let client =
                connected_client(registry_with(MsgType::MutationForward, handler.clone())).await;

            let first = forward(&client, b"a").await.unwrap();
            let second = forward(&client, b"b").await.unwrap();
            assert!(matches!(first, Message::MutationAck(_)), "got {first:?}");
            assert!(matches!(second, Message::MutationAck(_)), "got {second:?}");

            let tasks = handler.tasks.lock().unwrap().clone();
            assert_eq!(tasks.len(), 2, "both writes reached the handler: {tasks:?}");
            assert!(tasks[0].is_some(), "the handler ran inside a tokio task");
            assert_eq!(
                tasks[0], tasks[1],
                "both writes must run in the connection's read loop, not a spawned task each"
            );
        }

        /// The control: a write whose handler waits must not hold up the next
        /// write on the same connection. It is moved to a task of its own.
        #[tokio::test(start_paused = true)]
        async fn a_replica_write_that_waits_does_not_stall_the_next_one() {
            let handler = recorder();
            let client = Arc::new(
                connected_client(registry_with(MsgType::MutationForward, handler.clone())).await,
            );

            let waiting = {
                let client = client.clone();
                tokio::spawn(async move { forward(&client, b"wait").await })
            };
            // Let the first write reach its handler and start waiting.
            while handler.tasks.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }

            let next = forward(&client, b"b").await.unwrap();
            assert!(matches!(next, Message::MutationAck(_)), "got {next:?}");
            assert!(!waiting.is_finished(), "the waiting write is still waiting");

            handler.release.notify_one();
            let released = waiting.await.unwrap().unwrap();
            assert!(
                matches!(released, Message::MutationAck(_)),
                "got {released:?}"
            );
        }

        /// Other data-lane messages keep a task each: a remote read can be real
        /// CPU work, and running it in the read loop would serialize a peer's
        /// reads on one thread.
        #[tokio::test(start_paused = true)]
        async fn other_data_messages_still_get_a_task_each() {
            struct PingTasks(Mutex<Vec<Option<tokio::task::Id>>>);
            #[async_trait::async_trait]
            impl RpcHandler for PingTasks {
                async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                    self.0.lock().unwrap().push(tokio::task::try_id());
                    match msg {
                        Message::Ping { nonce, .. } => Some(Message::Pong {
                            nonce,
                            ping_recv_at: 0,
                            sent_at: 0,
                        }),
                        _ => None,
                    }
                }
            }
            let handler = Arc::new(PingTasks(Mutex::new(Vec::new())));
            let client = connected_client(registry_with(MsgType::Ping, handler.clone())).await;
            for nonce in 1..=2 {
                client
                    .send_with_timeout(
                        Message::Ping { nonce, sent_at: 0 },
                        Lane::Data,
                        Lane::Data.timeout(),
                    )
                    .await
                    .unwrap();
            }
            let tasks = handler.0.lock().unwrap().clone();
            assert_eq!(tasks.len(), 2);
            assert_ne!(tasks[0], tasks[1], "each Ping ran in a task of its own");
        }
    }

    /// A data-lane request used to reach the client only through the lane
    /// actor: the caller sent it to the actor over a channel, and the reply came
    /// back through the actor and a second oneshot, a cross-runtime hop each way
    /// (t_f19500d6). The caller now sends on the client itself when the lane is
    /// connected, nothing is queued in the actor and a stream slot is free. The
    /// window, queue order and run-to-end guarantees stay as they were.
    mod direct_send {
        use super::failure_replies::{connected_client, peer_addr, ping, registry_with};
        use super::*;
        use crate::lane_actor::{
            spawn_lane_actor, spawn_lane_actor_on_pool_with_timeout, ActorReconnectContext,
            LaneHandle,
        };
        use crate::reconnect::LaneState;
        use crate::task_pool::TaskPool;
        use std::sync::atomic::AtomicU64;

        /// Answers every Ping with a Pong. A Ping with nonce 7 first waits
        /// until `release` is notified. Counts the requests it saw.
        #[derive(Default)]
        struct GatedPong {
            seen: AtomicU64,
            release: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl RpcHandler for GatedPong {
            async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                self.seen.fetch_add(1, Ordering::SeqCst);
                let Message::Ping { nonce, .. } = msg else {
                    return None;
                };
                if nonce == 7 {
                    self.release.notified().await;
                }
                Some(Message::Pong {
                    nonce,
                    ping_recv_at: 0,
                    sent_at: 0,
                })
            }
        }

        fn ctx_for(
            h: LaneHandle,
            lane: Lane,
            max_streams: usize,
            task_pool: TaskPool,
        ) -> ActorReconnectContext {
            ActorReconnectContext {
                lane,
                config: Arc::new(NetConfig {
                    max_streams_per_lane: max_streams,
                    ..NetConfig::default()
                }),
                local_host_id: uuid::Uuid::new_v4(),
                peer_host: peer_addr().to_string(),
                tls_connector: None,
                cancelled: h.cancel_token(),
                handle: h,
                task_pool,
            }
        }

        async fn gated_lane(max_streams: usize) -> (Arc<GatedPong>, LaneHandle) {
            let handler = Arc::new(GatedPong::default());
            let client = connected_client(registry_with(MsgType::Ping, handler.clone())).await;
            let lane = Lane::Data;
            let handle = spawn_lane_actor(lane, LaneState::Connected(Box::new(client)), |h| {
                ctx_for(h, lane, max_streams, TaskPool::current("test-lane"))
            });
            (handler, handle)
        }

        async fn until_seen(handler: &GatedPong, count: u64) {
            while handler.seen.load(Ordering::SeqCst) < count {
                tokio::task::yield_now().await;
            }
        }

        /// RED before the change: every request went through the actor, so
        /// with the actor unable to run the request was never sent and the
        /// caller waited out the bound below.
        #[tokio::test(start_paused = true)]
        async fn a_data_request_completes_while_the_lane_actor_cannot_run() {
            let client =
                connected_client(registry_with(MsgType::Ping, Arc::new(GatedPong::default())))
                    .await;
            // A current-thread runtime that nothing drives: a task spawned on
            // it is never polled, so the actor never runs.
            let idle = Arc::new(
                tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap(),
            );
            let lane = Lane::Data;
            let handle = spawn_lane_actor_on_pool_with_timeout(
                lane,
                LaneState::Connected(Box::new(client)),
                lane.timeout(),
                TaskPool::runtime("idle-actor", idle.clone()),
                |h| ctx_for(h, lane, 8, TaskPool::runtime("idle-actor", idle.clone())),
            );

            let reply = tokio::time::timeout(lane.timeout() * 2, handle.send(ping(1), None)).await;
            assert!(
                matches!(reply, Ok(Ok(Message::Pong { nonce: 1, .. }))),
                "a data request must not need the lane actor to run, got {reply:?}"
            );
        }

        /// A request queued in the actor because the window was full is sent
        /// as soon as a slot frees, also when the slot was held by a request
        /// that bypassed the actor. Regression guard for the nudge: without
        /// it the queued request waits out its whole budget.
        #[tokio::test(start_paused = true)]
        async fn a_request_queued_behind_a_full_window_is_sent_when_the_slot_frees() {
            let (handler, handle) = gated_lane(1).await;
            let first = {
                let handle = handle.clone();
                tokio::spawn(async move { handle.send(ping(7), None).await })
            };
            until_seen(&handler, 1).await;

            let started = tokio::time::Instant::now();
            let second = {
                let handle = handle.clone();
                tokio::spawn(async move { handle.send(ping(1), None).await })
            };
            for _ in 0..50 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                handler.seen.load(Ordering::SeqCst),
                1,
                "a one-stream window holds the second request back"
            );
            assert!(!second.is_finished());

            handler.release.notify_one();
            // Bounded: a queued request with no slot ever freed for it has
            // no timer of its own and would wait forever, not fail.
            let bound = Lane::Data.timeout() * 2;
            let first = tokio::time::timeout(bound, first).await.unwrap().unwrap();
            let second = tokio::time::timeout(bound, second)
                .await
                .expect("the queued request was never sent")
                .unwrap();
            assert!(
                matches!(first, Ok(Message::Pong { nonce: 7, .. })),
                "got {first:?}"
            );
            assert!(
                matches!(second, Ok(Message::Pong { nonce: 1, .. })),
                "got {second:?}"
            );
            assert!(
                started.elapsed() < Duration::from_secs(1),
                "the queued request was sent when the slot freed, not after a timeout: {:?}",
                started.elapsed()
            );
        }

        /// A caller that stops waiting does not cancel a request already
        /// sent: it runs to its end and keeps its stream slot until then, as
        /// it did when the actor drove every request. Regression guard.
        #[tokio::test(start_paused = true)]
        async fn a_dropped_request_keeps_its_slot_until_it_ends() {
            let (handler, handle) = gated_lane(1).await;
            {
                let mut first = Box::pin(handle.send(ping(7), None));
                // Poll until the request reaches the peer, then drop it.
                while handler.seen.load(Ordering::SeqCst) == 0 {
                    let polled = futures::poll!(first.as_mut());
                    assert!(polled.is_pending(), "the gated request cannot finish yet");
                    tokio::task::yield_now().await;
                }
            }

            let second = {
                let handle = handle.clone();
                tokio::spawn(async move { handle.send(ping(1), None).await })
            };
            for _ in 0..50 {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                handler.seen.load(Ordering::SeqCst),
                1,
                "the dropped request still holds the only slot"
            );

            handler.release.notify_one();
            let second = tokio::time::timeout(Lane::Data.timeout() * 2, second)
                .await
                .expect("the slot was never released")
                .unwrap();
            assert!(
                matches!(second, Ok(Message::Pong { nonce: 1, .. })),
                "got {second:?}"
            );
        }
    }

    /// 2026-10-03: inbound handlers panicked and the requester got no frame at
    /// all, so each request held its stream slot until the lane timeout and
    /// node1's lanes sat pinned at their in-flight cap. These tests run over an
    /// in-memory duplex on tokio's paused clock: a request that is never
    /// answered surfaces as a lane timeout after the clock auto-advances, so a
    /// missing reply fails the test instead of hanging it, with no wall-clock
    /// waiting.
    mod failure_replies {
        use super::*;
        use crate::codec::{FLAG_FIRE_AND_FORGET, FLAG_RPC_ERROR};
        use crate::lane_actor::{spawn_lane_actor, ActorReconnectContext};
        use crate::metrics;
        use crate::reconnect::LaneState;
        use crate::rpc::client::RpcClient;
        use crate::rpc::error_reply::{RemoteFailureKind, RpcErrorReply};
        use crate::task_pool::TaskPool;
        use futures::{SinkExt, StreamExt};
        use tokio::io::DuplexStream;

        /// Bound for "no frame arrives": far beyond every lane timeout, and
        /// free on the paused clock.
        const SILENCE: Duration = Duration::from_secs(600);

        pub(super) fn peer_addr() -> std::net::SocketAddr {
            "127.0.0.1:7999".parse().unwrap()
        }

        pub(super) fn ping(nonce: u64) -> Message {
            Message::Ping { nonce, sent_at: 0 }
        }

        /// Answers a Ping with a Pong, except nonce 0. Panics on nonce 0 and on
        /// every other message type.
        struct PanicOnZero;

        #[async_trait::async_trait]
        impl RpcHandler for PanicOnZero {
            async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                match msg {
                    Message::Ping { nonce: 0, .. } => panic!("handler exploded on nonce 0"),
                    Message::Ping { nonce, .. } => Some(Message::Pong {
                        nonce,
                        ping_recv_at: 0,
                        sent_at: 0,
                    }),
                    other => panic!("handler exploded on {:?}", other.msg_type()),
                }
            }
        }

        /// Returns a response whose `reason` exceeds the u16 string limit, so
        /// `Message::encode` fails.
        struct UnencodableResponse;

        #[async_trait::async_trait]
        impl RpcHandler for UnencodableResponse {
            async fn handle(&self, _from: PeerId, _msg: Message) -> Option<Message> {
                Some(Message::HandshakeAck {
                    host_id: uuid::Uuid::nil(),
                    protocol_version: 1,
                    chosen_compression: 0,
                    accepted: true,
                    reason: "x".repeat(70_000),
                    cql_broadcast: None,
                    internode_broadcast: None,
                    capabilities: 0,
                    data_center: None,
                    rack: None,
                })
            }
        }

        /// Never completes: models a peer that will not answer.
        struct NeverAnswers;

        #[async_trait::async_trait]
        impl RpcHandler for NeverAnswers {
            async fn handle(&self, _from: PeerId, _msg: Message) -> Option<Message> {
                futures::future::pending::<()>().await;
                None
            }
        }

        /// Serve one inbound connection with `registry`; return the client end.
        fn serve(registry: Arc<HandlerRegistry>) -> DuplexStream {
            let server = Arc::new(RpcServer::new(
                NetConfig::default(),
                uuid::Uuid::new_v4(),
                registry,
            ));
            let (client_io, server_io) = tokio::io::duplex(1 << 20);
            tokio::spawn(async move {
                if let Err(e) = server.handle_connection(server_io, peer_addr()).await {
                    tracing::error!(%e, "test server connection ended with an error");
                }
            });
            client_io
        }

        pub(super) async fn connected_client(registry: Arc<HandlerRegistry>) -> RpcClient {
            RpcClient::connect_over_stream(
                Arc::new(NetConfig::default()),
                uuid::Uuid::new_v4(),
                peer_addr(),
                serve(registry),
            )
            .await
            .unwrap()
        }

        pub(super) fn registry_with(
            msg_type: MsgType,
            handler: Arc<dyn RpcHandler>,
        ) -> Arc<HandlerRegistry> {
            let registry = Arc::new(HandlerRegistry::new());
            registry.register(msg_type, handler);
            registry
        }

        fn lane_with(
            client: RpcClient,
            lane: Lane,
            max_streams: usize,
        ) -> crate::lane_actor::LaneHandle {
            let config = Arc::new(NetConfig {
                max_streams_per_lane: max_streams,
                ..NetConfig::default()
            });
            spawn_lane_actor(lane, LaneState::Connected(Box::new(client)), |h| {
                ActorReconnectContext {
                    lane,
                    config,
                    local_host_id: uuid::Uuid::new_v4(),
                    peer_host: peer_addr().to_string(),
                    tls_connector: None,
                    cancelled: h.cancel_token(),
                    handle: h,
                    task_pool: TaskPool::current("test-lane"),
                }
            })
        }

        fn raw_frame(msg_type: MsgType, stream_id: u32, flags: u8, body: bytes::Bytes) -> Frame {
            let mut header = FrameHeader::new(
                msg_type,
                Lane::Data,
                stream_id,
                u32::try_from(body.len()).unwrap(),
            );
            header.flags |= flags;
            Frame { header, body }
        }

        fn assert_remote_failure(
            result: &crate::error::Result<Message>,
            want_type: MsgType,
            want_kind: RemoteFailureKind,
        ) -> String {
            match result.as_ref().map_err(NetError::kind) {
                Err(NetErrorKind::RemoteHandlerFailed {
                    msg_type,
                    kind,
                    detail,
                }) if *msg_type == want_type && *kind == want_kind => detail.clone(),
                other => panic!(
                    "expected RemoteHandlerFailed({want_type:?}, {want_kind:?}), got {other:?}"
                ),
            }
        }

        /// (a) A panicking handler answers with a typed error for that
        /// stream_id, the requester's slot is released at once (not at the
        /// lane timeout), the panic is counted, and the connection keeps
        /// serving.
        #[tokio::test(start_paused = true)]
        async fn handler_panic_replies_with_typed_error_and_releases_slot() {
            let client =
                connected_client(registry_with(MsgType::Ping, Arc::new(PanicOnZero))).await;
            let panics_before = metrics::rpc_handler_panics(MsgType::Ping);
            let in_flight_before = client.in_flight.load(Ordering::Relaxed);
            let started = tokio::time::Instant::now();

            let result = client
                .send_with_timeout(ping(0), Lane::Data, Lane::Data.timeout())
                .await;

            let detail =
                assert_remote_failure(&result, MsgType::Ping, RemoteFailureKind::HandlerPanicked);
            assert!(
                detail.contains("handler exploded on nonce 0"),
                "detail: {detail}"
            );
            assert!(
                started.elapsed() < Lane::Data.timeout(),
                "the slot must be released by the error reply, not the lane timeout"
            );
            assert_eq!(client.in_flight.load(Ordering::Relaxed), in_flight_before);
            assert_eq!(client.pending_len(), 0, "stream slot leaked");
            assert!(metrics::rpc_handler_panics(MsgType::Ping) > panics_before);

            let pong = client
                .send_with_timeout(ping(1), Lane::Data, Lane::Data.timeout())
                .await
                .unwrap();
            assert!(
                matches!(pong, Message::Pong { nonce: 1, .. }),
                "got {pong:?}"
            );
        }

        /// The client counts reply bytes as they arrive on the wire, for every
        /// reply frame: an error reply crossed the wire too, and a normal reply
        /// adds exactly its body length. Counting at the read loop also means no
        /// request re-encodes its decoded reply only to measure it (t_f19500d6).
        ///
        /// RED before the change: bytes were counted after `result?`, so an
        /// error reply left `bytes_received` at 0.
        #[tokio::test(start_paused = true)]
        async fn reply_bytes_are_counted_as_received_including_error_replies() {
            let client =
                connected_client(registry_with(MsgType::Ping, Arc::new(PanicOnZero))).await;
            let received = || client.bandwidth.bytes_received.load(Ordering::Relaxed);
            assert_eq!(received(), 0);

            let failed = client
                .send_with_timeout(ping(0), Lane::Data, Lane::Data.timeout())
                .await;
            assert_remote_failure(&failed, MsgType::Ping, RemoteFailureKind::HandlerPanicked);
            let after_error = received();
            assert!(
                after_error > 0,
                "an error reply crossed the wire and must be counted, got {after_error}"
            );

            let pong = client
                .send_with_timeout(ping(1), Lane::Data, Lane::Data.timeout())
                .await
                .unwrap();
            let mut body = bytes::BytesMut::new();
            pong.encode(&mut body).unwrap();
            assert_eq!(
                received() - after_error,
                body.len() as u64,
                "a reply adds exactly its body length"
            );
        }

        /// (a, lane level) With a one-stream window, a panicked request must
        /// hand the window to the next request immediately.
        #[tokio::test(start_paused = true)]
        async fn handler_panic_releases_lane_stream_window() {
            let client =
                connected_client(registry_with(MsgType::Ping, Arc::new(PanicOnZero))).await;
            let lane = lane_with(client, Lane::Data, 1);
            let started = tokio::time::Instant::now();

            let first = lane.send(ping(0), None).await;
            assert_remote_failure(&first, MsgType::Ping, RemoteFailureKind::HandlerPanicked);
            let second = lane.send(ping(2), None).await.unwrap();

            assert!(
                matches!(second, Message::Pong { nonce: 2, .. }),
                "got {second:?}"
            );
            assert!(
                started.elapsed() < Lane::Data.timeout(),
                "the one-stream window was held until the lane timeout"
            );
            lane.shutdown().await;
        }

        /// (b) A response that fails to encode answers with a typed error.
        #[tokio::test(start_paused = true)]
        async fn response_encode_failure_replies_with_typed_error() {
            let client =
                connected_client(registry_with(MsgType::Ping, Arc::new(UnencodableResponse))).await;
            let started = tokio::time::Instant::now();

            let result = client
                .send_with_timeout(ping(5), Lane::Data, Lane::Data.timeout())
                .await;

            assert_remote_failure(
                &result,
                MsgType::Ping,
                RemoteFailureKind::ResponseEncodeFailed,
            );
            assert!(started.elapsed() < Lane::Data.timeout());
            assert_eq!(client.pending_len(), 0, "stream slot leaked");
            assert_eq!(client.in_flight.load(Ordering::Relaxed), 0);
        }

        /// A request body that fails to decode answers with a typed error for
        /// that stream_id instead of being skipped.
        #[tokio::test(start_paused = true)]
        async fn request_decode_failure_replies_with_typed_error() {
            let io = serve(registry_with(MsgType::Ping, Arc::new(EchoPingHandler)));
            let config = NetConfig::default();
            let mut framed = Framed::new(io, InternodeCodec::new(config.max_frame_body_size));
            initiate_handshake(&mut framed, &config, uuid::Uuid::new_v4())
                .await
                .unwrap();

            let truncated = bytes::Bytes::from_static(&[1, 2, 3]);
            framed
                .send(raw_frame(MsgType::Ping, 7, 0, truncated))
                .await
                .unwrap();

            let reply = tokio::time::timeout(SILENCE, framed.next())
                .await
                .expect("no reply to an undecodable request")
                .expect("connection closed")
                .expect("frame error");
            assert_ne!(reply.header.flags & FLAG_RPC_ERROR, 0, "not an error reply");
            assert_eq!(reply.header.stream_id, 7);
            assert_eq!(reply.header.msg_type, MsgType::Ping);
            let body = RpcErrorReply::decode(&mut reply.body.clone()).unwrap();
            assert_eq!(body.kind, RemoteFailureKind::RequestDecodeFailed);
        }

        /// (c) Deadline characterization: requests DO have a deadline. A peer
        /// that never answers is failed with `Timeout` at the lane's default
        /// timeout (Data = 10 s) and its stream slot is released.
        #[tokio::test(start_paused = true)]
        async fn unanswered_request_times_out_at_lane_deadline_and_releases_slot() {
            let client =
                connected_client(registry_with(MsgType::Ping, Arc::new(NeverAnswers))).await;
            let lane = lane_with(client.clone(), Lane::Data, 1);
            let started = tokio::time::Instant::now();

            let result = lane.send(ping(3), None).await;

            assert!(
                matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_))),
                "got {result:?}"
            );
            let waited = started.elapsed();
            assert!(
                waited >= Lane::Data.timeout()
                    && waited < Lane::Data.timeout() + Duration::from_secs(1),
                "expected the 10 s Data-lane deadline, waited {waited:?}"
            );
            assert_eq!(client.pending_len(), 0, "stream slot leaked after timeout");
            assert_eq!(client.in_flight.load(Ordering::Relaxed), 0);
            lane.shutdown().await;
        }

        /// The ordered-stream frames run inline on the connection's reader. A
        /// panic there must not kill the reader: later requests on the same
        /// connection are still served.
        #[tokio::test(start_paused = true)]
        async fn ordered_stream_handler_panic_keeps_connection_serving() {
            let registry = registry_with(MsgType::RangeReadStreamChunk, Arc::new(PanicOnZero));
            registry.register(MsgType::Ping, Arc::new(PanicOnZero));
            let client = connected_client(registry).await;
            let panics_before = metrics::rpc_handler_panics(MsgType::RangeReadStreamChunk);

            client
                .fire(
                    Message::RangeReadStreamChunk(bytes::Bytes::from_static(b"chunk")),
                    Lane::Bulk,
                )
                .await
                .unwrap();
            let pong = client
                .send_with_timeout(ping(4), Lane::Data, Lane::Data.timeout())
                .await;

            assert!(
                matches!(pong, Ok(Message::Pong { nonce: 4, .. })),
                "the connection reader died with the inline handler: {pong:?}"
            );
            assert!(metrics::rpc_handler_panics(MsgType::RangeReadStreamChunk) > panics_before);
        }

        /// A fire-and-forget frame has no requester waiting, so a failed
        /// handler sends nothing back.
        #[tokio::test(start_paused = true)]
        async fn fire_and_forget_failure_sends_no_reply() {
            let io = serve(registry_with(
                MsgType::RangeReadStreamChunk,
                Arc::new(PanicOnZero),
            ));
            let config = NetConfig::default();
            let mut framed = Framed::new(io, InternodeCodec::new(config.max_frame_body_size));
            initiate_handshake(&mut framed, &config, uuid::Uuid::new_v4())
                .await
                .unwrap();

            let body = bytes::Bytes::from_static(b"chunk");
            framed
                .send(raw_frame(
                    MsgType::RangeReadStreamChunk,
                    9,
                    FLAG_FIRE_AND_FORGET,
                    body,
                ))
                .await
                .unwrap();

            let next = tokio::time::timeout(SILENCE, framed.next()).await;
            assert!(
                next.is_err(),
                "unexpected frame for a fire-and-forget request: {next:?}"
            );
        }

        /// A Handshake body exactly as a build before the capability field
        /// wrote it: the current encoding minus its 4 trailing bytes.
        fn pre_capability_handshake(config: &NetConfig) -> bytes::Bytes {
            let handshake = Message::Handshake {
                cluster_name: config.cluster_name.clone(),
                host_id: uuid::Uuid::new_v4(),
                protocol_version: crate::handshake::PROTOCOL_VERSION,
                supported_compression: vec![0],
                auth_token: vec![],
                cql_broadcast: None,
                internode_broadcast: None,
                capabilities: 0,
                data_center: None,
                rack: None,
            };
            let mut body = BytesMut::new();
            handshake.encode(&mut body).unwrap();
            // Layout is [..][capability u32][dc marker][rack marker]; both
            // topology markers are the 1-byte "absent" form here, so the
            // pre-capability body ends where the capability u32 starts.
            let topology_markers = 2;
            let caps_start = body.len() - topology_markers - 4;
            assert_eq!(
                &body[caps_start..caps_start + 4],
                &[0, 0, 0, 0],
                "capabilities keep their offset ahead of the topology markers"
            );
            body.truncate(caps_start);
            body.freeze()
        }

        fn encoded(msg: &Message) -> bytes::Bytes {
            let mut body = BytesMut::new();
            msg.encode(&mut body).unwrap();
            body.freeze()
        }

        /// Rolling restart, old client → new server: a peer on the previous
        /// build (its Handshake has no capability field at all) is accepted,
        /// is served normally, and is never sent an error reply it could not
        /// parse — it keeps the old behaviour of failing at its lane timeout.
        #[tokio::test(start_paused = true)]
        async fn peer_without_error_reply_capability_gets_no_error_frame() {
            let io = serve(registry_with(MsgType::Ping, Arc::new(PanicOnZero)));
            let config = NetConfig::default();
            let mut framed = Framed::new(io, InternodeCodec::new(config.max_frame_body_size));
            framed
                .send(raw_frame(
                    MsgType::Handshake,
                    0,
                    0,
                    pre_capability_handshake(&config),
                ))
                .await
                .unwrap();
            let ack = framed.next().await.unwrap().unwrap();
            let ack = Message::decode(ack.header.msg_type, &mut ack.body.clone()).unwrap();
            assert!(
                matches!(ack, Message::HandshakeAck { accepted: true, .. }),
                "old peer rejected: {ack:?}"
            );

            framed
                .send(raw_frame(MsgType::Ping, 3, 0, encoded(&ping(0))))
                .await
                .unwrap();
            let next = tokio::time::timeout(SILENCE, framed.next()).await;
            assert!(
                next.is_err(),
                "pre-capability peer was sent a frame: {next:?}"
            );

            framed
                .send(raw_frame(MsgType::Ping, 4, 0, encoded(&ping(1))))
                .await
                .unwrap();
            let reply = framed.next().await.unwrap().unwrap();
            assert_eq!(reply.header.flags & FLAG_RPC_ERROR, 0);
            assert_eq!(reply.header.stream_id, 4);
            let reply = Message::decode(reply.header.msg_type, &mut reply.body.clone()).unwrap();
            assert!(
                matches!(reply, Message::Pong { nonce: 1, .. }),
                "got {reply:?}"
            );
        }

        /// Rolling restart, new client → old server. The old server's decoder
        /// stops after `internode_broadcast` and never checks for leftover
        /// bytes (origin/main `Message::decode` and `accept_handshake`), so it
        /// reads exactly the fields of the pre-capability prefix and ignores
        /// the trailing u32. It answers with the unchanged HandshakeAck, serves
        /// requests normally, and sends nothing for a failed one: the new
        /// client then falls back to its lane deadline, the pre-fix behaviour.
        #[tokio::test(start_paused = true)]
        async fn new_client_against_pre_capability_server() {
            let (client_io, server_io) = tokio::io::duplex(1 << 20);
            tokio::spawn(async move {
                let config = NetConfig::default();
                let mut framed =
                    Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));
                let hs = framed.next().await.unwrap().unwrap();
                // What an old decoder sees: the same fields as the prefix.
                let full = Message::decode(MsgType::Handshake, &mut hs.body.clone()).unwrap();
                // The pre-capability body ends before the capability u32, which
                // is followed by the data_center and rack fields (one 0 marker
                // byte each when absent). Cutting only the last 4 bytes left the
                // capability's high bytes behind, which decoded only while they
                // were zero, until CAP_CLUSTERING_ORDER_V2 (1<<16) set one.
                let Message::Handshake {
                    data_center: None,
                    rack: None,
                    ..
                } = &full
                else {
                    panic!("the client must send no data_center/rack here: {full:?}");
                };
                let prefix = hs.body.slice(..hs.body.len() - 4 - 2);
                let old_view = Message::decode(MsgType::Handshake, &mut prefix.clone()).unwrap();
                let (
                    Message::Handshake {
                        host_id: a,
                        cluster_name: ca,
                        capabilities,
                        ..
                    },
                    Message::Handshake {
                        host_id: b,
                        cluster_name: cb,
                        ..
                    },
                ) = (&full, &old_view)
                else {
                    panic!("not a handshake: {full:?}");
                };
                assert_eq!((a, ca), (b, cb));
                assert_eq!(*capabilities, crate::handshake::LOCAL_CAPABILITIES);
                let ack = Message::HandshakeAck {
                    host_id: uuid::Uuid::new_v4(),
                    protocol_version: crate::handshake::PROTOCOL_VERSION,
                    chosen_compression: 0,
                    accepted: true,
                    reason: String::new(),
                    cql_broadcast: None,
                    internode_broadcast: None,
                    // An old server advertises no capabilities and no topology.
                    capabilities: 0,
                    data_center: None,
                    rack: None,
                };
                framed
                    .send(raw_frame(MsgType::HandshakeAck, 0, 0, encoded(&ack)))
                    .await
                    .unwrap();
                // Old server: answer nonce != 0, send nothing when the
                // handler "fails" on nonce 0.
                while let Some(Ok(frame)) = framed.next().await {
                    let msg =
                        Message::decode(frame.header.msg_type, &mut frame.body.clone()).unwrap();
                    if let Message::Ping { nonce, .. } = msg {
                        if nonce != 0 {
                            let pong = Message::Pong {
                                nonce,
                                ping_recv_at: 0,
                                sent_at: 0,
                            };
                            let mut reply =
                                raw_frame(MsgType::Pong, frame.header.stream_id, 0, encoded(&pong));
                            reply.header.lane = frame.header.lane;
                            framed.send(reply).await.unwrap();
                        }
                    }
                }
            });
            let client = RpcClient::connect_over_stream(
                Arc::new(NetConfig::default()),
                uuid::Uuid::new_v4(),
                peer_addr(),
                client_io,
            )
            .await
            .unwrap();

            let pong = client
                .send_with_timeout(ping(7), Lane::Data, Lane::Data.timeout())
                .await
                .unwrap();
            assert!(
                matches!(pong, Message::Pong { nonce: 7, .. }),
                "got {pong:?}"
            );

            let started = tokio::time::Instant::now();
            let failed = client
                .send_with_timeout(ping(0), Lane::Data, Lane::Data.timeout())
                .await;
            assert!(
                matches!(failed, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_))),
                "got {failed:?}"
            );
            assert_eq!(started.elapsed(), Lane::Data.timeout());
            assert_eq!(client.pending_len(), 0, "stream slot leaked");
        }

        /// The connection closes at the very instant the requests' deadline
        /// fires. Each request still resolves exactly once (timeout or
        /// connection-closed), the slot map empties, and the in-flight gauge
        /// returns to zero rather than going negative: the timeout path, the
        /// close drain and a reply race only for the one oneshot sender
        /// (`DashMap::remove` hands it to exactly one of them).
        #[tokio::test(start_paused = true)]
        async fn close_racing_the_deadline_releases_each_request_once() {
            let (client_io, server_io) = tokio::io::duplex(1 << 20);
            tokio::spawn(async move {
                let config = NetConfig::default();
                let mut framed =
                    Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));
                accept_handshake(&mut framed, &config, uuid::Uuid::new_v4())
                    .await
                    .unwrap();
                for _ in 0..3 {
                    let request = framed.next().await;
                    assert!(
                        matches!(request, Some(Ok(_))),
                        "missing request: {request:?}"
                    );
                }
                tokio::time::sleep(Lane::Data.timeout()).await;
                // Drop exactly as the client deadlines fire.
            });
            let client = RpcClient::connect_over_stream(
                Arc::new(NetConfig::default()),
                uuid::Uuid::new_v4(),
                peer_addr(),
                client_io,
            )
            .await
            .unwrap();

            let send =
                |nonce| client.send_with_timeout(ping(nonce), Lane::Data, Lane::Data.timeout());
            let results = tokio::join!(send(1), send(2), send(3));

            for result in [results.0, results.1, results.2] {
                assert!(
                    matches!(&result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_)))
                        || matches!(&result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Protocol(m) if m.contains("connection closed"))),
                    "got {result:?}"
                );
            }
            assert_eq!(client.pending_len(), 0, "stream slot leaked");
            assert_eq!(client.in_flight.load(Ordering::Relaxed), 0);

            // The dead connection refuses new work at once instead of
            // stranding it until a deadline.
            let after = client
                .send_with_timeout(ping(4), Lane::Data, Lane::Data.timeout())
                .await;
            assert!(
                matches!(&after, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Protocol(m) if m.contains("connection closed"))),
                "got {after:?}"
            );
            assert_eq!(client.pending_len(), 0);
        }

        /// A connection that closes fails every request still waiting on it
        /// at once, instead of leaving each to its lane timeout.
        #[tokio::test(start_paused = true)]
        async fn connection_close_fails_pending_requests_promptly() {
            let (client_io, server_io) = tokio::io::duplex(1 << 20);
            tokio::spawn(async move {
                let config = NetConfig::default();
                let mut framed =
                    Framed::new(server_io, InternodeCodec::new(config.max_frame_body_size));
                accept_handshake(&mut framed, &config, uuid::Uuid::new_v4())
                    .await
                    .unwrap();
                let request = framed.next().await;
                assert!(
                    matches!(request, Some(Ok(_))),
                    "no request arrived: {request:?}"
                );
                // Drop the connection without answering.
            });
            let client = RpcClient::connect_over_stream(
                Arc::new(NetConfig::default()),
                uuid::Uuid::new_v4(),
                peer_addr(),
                client_io,
            )
            .await
            .unwrap();
            let started = tokio::time::Instant::now();

            let result = client
                .send_with_timeout(ping(6), Lane::Data, Lane::Data.timeout())
                .await;

            assert!(
                matches!(&result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Protocol(m) if m.contains("connection closed"))),
                "got {result:?}"
            );
            assert!(started.elapsed() < Lane::Data.timeout());
            assert_eq!(client.pending_len(), 0, "stream slot leaked");
        }

        /// Outage 2026-10-10 (F2, decision D2): what a lane does with a request
        /// that waited in its queue. The snapshot sender's 200 ms deadline
        /// started only at dispatch, and a request whose caller had already
        /// given up was still written to the peer, so a backed-up Bulk lane
        /// kept delivering snapshot chunks nobody was waiting for.
        mod queued_lane_requests {
            use super::*;
            use std::collections::BTreeSet;
            use std::sync::Mutex as StdMutex;

            /// Records every Ping nonce it receives, in arrival order. Gated
            /// nonces wait for one `gate` permit; silent nonces never answer.
            struct Recording {
                seen: Arc<StdMutex<Vec<u64>>>,
                gate: Arc<tokio::sync::Semaphore>,
                gated: BTreeSet<u64>,
                silent: BTreeSet<u64>,
            }

            #[async_trait::async_trait]
            impl RpcHandler for Recording {
                async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                    let Message::Ping { nonce, .. } = msg else {
                        panic!("Recording handles Ping only");
                    };
                    self.seen.lock().unwrap().push(nonce);
                    if self.gated.contains(&nonce) {
                        self.gate
                            .acquire()
                            .await
                            .expect("gate semaphore closed")
                            .forget();
                    }
                    if self.silent.contains(&nonce) {
                        futures::future::pending::<()>().await;
                    }
                    Some(Message::Pong {
                        nonce,
                        ping_recv_at: 0,
                        sent_at: 0,
                    })
                }
            }

            struct Peer {
                seen: Arc<StdMutex<Vec<u64>>>,
                gate: Arc<tokio::sync::Semaphore>,
                lane: crate::lane_actor::LaneHandle,
            }

            /// A one-stream lane to a recording peer.
            async fn one_stream_lane(gated: &[u64], silent: &[u64]) -> Peer {
                let seen = Arc::new(StdMutex::new(Vec::new()));
                let gate = Arc::new(tokio::sync::Semaphore::new(0));
                let handler = Recording {
                    seen: Arc::clone(&seen),
                    gate: Arc::clone(&gate),
                    gated: gated.iter().copied().collect(),
                    silent: silent.iter().copied().collect(),
                };
                let client =
                    connected_client(registry_with(MsgType::Ping, Arc::new(handler))).await;
                Peer {
                    seen,
                    gate,
                    lane: lane_with(client, Lane::Bulk, 1),
                }
            }

            async fn wait_until_seen(seen: &Arc<StdMutex<Vec<u64>>>, nonce: u64) {
                for _ in 0..1000 {
                    if seen.lock().unwrap().contains(&nonce) {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                panic!("peer never received nonce {nonce}");
            }

            /// T-F2-1. Every stream slot is busy, a send is queued behind it,
            /// and its caller gives up (drops the reply receiver). When the
            /// slot frees, nothing is written to the peer for that request.
            #[tokio::test(start_paused = true)]
            async fn lane_drops_queued_send_whose_caller_gave_up() {
                let peer = one_stream_lane(&[0], &[]).await;
                let lane = peer.lane.clone();
                let holder = tokio::spawn(async move { lane.send(ping(0), None).await });
                wait_until_seen(&peer.seen, 0).await;

                // Queued behind nonce 0; the caller abandons it after 10 ms.
                let abandoned =
                    tokio::time::timeout(Duration::from_millis(10), peer.lane.send(ping(1), None))
                        .await;
                assert!(
                    abandoned.is_err(),
                    "nonce 1 must still be queued: {abandoned:?}"
                );

                peer.gate.add_permits(1);
                let first = holder.await.unwrap().unwrap();
                assert!(matches!(first, Message::Pong { nonce: 0, .. }), "{first:?}");
                // A later request on the same single stream proves the queue
                // drained past the abandoned one.
                let later = peer.lane.send(ping(2), None).await.unwrap();
                assert!(matches!(later, Message::Pong { nonce: 2, .. }), "{later:?}");

                assert_eq!(
                    *peer.seen.lock().unwrap(),
                    vec![0, 2],
                    "the abandoned request (nonce 1) was written to the peer"
                );
                assert!(
                    metrics::lane_abandoned_unsent(Lane::Bulk) >= 1,
                    "a discarded request must be counted"
                );
                peer.lane.shutdown().await;
            }

            /// T-F2-2. A 200 ms request that spent 150 ms queued has at most
            /// 50 ms left when it dispatches; one that spent 250 ms queued is
            /// answered `Timeout` without being sent.
            #[tokio::test(start_paused = true)]
            async fn lane_timeout_counts_queue_wait_from_enqueue() {
                let budget = Duration::from_millis(200);
                let peer = one_stream_lane(&[0, 10], &[1, 11]).await;

                // 150 ms queued: dispatched with the remaining 50 ms.
                let lane = peer.lane.clone();
                let holder =
                    tokio::spawn(
                        async move { lane.send(ping(0), Some(Duration::from_secs(30))).await },
                    );
                wait_until_seen(&peer.seen, 0).await;
                let lane = peer.lane.clone();
                let enqueued = tokio::time::Instant::now();
                let queued = tokio::spawn(async move {
                    let result = lane.send(ping(1), Some(budget)).await;
                    (result, enqueued.elapsed())
                });
                tokio::time::sleep(Duration::from_millis(150)).await;
                peer.gate.add_permits(1);
                holder.await.unwrap().unwrap();
                let (result, total) = queued.await.unwrap();
                assert!(
                    matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_))),
                    "{result:?}"
                );
                assert!(
                    total <= budget + Duration::from_millis(5),
                    "a 200 ms request took {total:?} end to end: its deadline restarted at \
                     dispatch instead of counting the 150 ms it spent queued"
                );
                assert!(
                    peer.seen.lock().unwrap().contains(&1),
                    "nonce 1 had 50 ms left and must be sent"
                );

                // 250 ms queued: exhausted before dispatch, never sent.
                let lane = peer.lane.clone();
                let holder = tokio::spawn(async move {
                    lane.send(ping(10), Some(Duration::from_secs(30))).await
                });
                wait_until_seen(&peer.seen, 10).await;
                let lane = peer.lane.clone();
                let enqueued = tokio::time::Instant::now();
                let expired = tokio::spawn(async move {
                    let result = lane.send(ping(11), Some(budget)).await;
                    (result, enqueued.elapsed())
                });
                tokio::time::sleep(Duration::from_millis(250)).await;
                peer.gate.add_permits(1);
                holder.await.unwrap().unwrap();
                let (result, total) = expired.await.unwrap();
                assert!(
                    matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_))),
                    "{result:?}"
                );
                assert!(
                    total < Duration::from_millis(260),
                    "an exhausted request must be answered at dispatch, took {total:?}"
                );
                let pong = peer.lane.send(ping(12), None).await.unwrap();
                assert!(matches!(pong, Message::Pong { nonce: 12, .. }), "{pong:?}");
                assert!(
                    !peer.seen.lock().unwrap().contains(&11),
                    "nonce 11 exhausted its budget in the queue but was sent: {:?}",
                    peer.seen.lock().unwrap()
                );
                assert!(
                    metrics::lane_expired_in_queue(Lane::Bulk) >= 1,
                    "a request that expired in the queue must be counted"
                );
                peer.lane.shutdown().await;
            }
        }
    }

    /// t_0a6633c5: a peer that keeps its TCP connection open but stops
    /// READING. Nothing closes, so the alive watcher never fires; the only
    /// evidence is that writes stop draining. These tests drive the real
    /// client (and lane actor) over an in-memory relay that forwards the
    /// client's bytes until told to stop, then never reads again, on tokio's
    /// paused clock: a send that is never bounded hangs the test until
    /// `SILENCE`, so a missing deadline fails instead of passing by luck.
    mod stalled_peer {
        use super::*;
        use crate::lane_actor::{spawn_lane_actor, ActorReconnectContext, LaneStatusReport};
        use crate::reconnect::LaneState;
        use crate::rpc::client::RpcClient;
        use crate::task_pool::TaskPool;
        use std::sync::atomic::AtomicBool;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        const SILENCE: Duration = Duration::from_secs(600);
        /// Far more frames than the client's write queue (256) plus what a
        /// 4 KiB pipe holds, so some sends must wait for the writer.
        const FLOOD: u64 = 1024;

        fn peer_addr() -> std::net::SocketAddr {
            "127.0.0.1:7998".parse().unwrap()
        }

        fn ping(nonce: u64) -> Message {
            Message::Ping { nonce, sent_at: 0 }
        }

        struct Pong;

        #[async_trait::async_trait]
        impl RpcHandler for Pong {
            async fn handle(&self, _from: PeerId, msg: Message) -> Option<Message> {
                match msg {
                    Message::Ping { nonce, .. } => Some(Message::Pong {
                        nonce,
                        ping_recv_at: 0,
                        sent_at: 0,
                    }),
                    _ => None,
                }
            }
        }

        /// Serve one connection whose client-to-server bytes pass through a
        /// relay that stops reading for good once `stop` is set. The relay
        /// keeps both halves open, so the client sees no close, only a pipe
        /// that no longer drains.
        fn serve_until_stopped(stop: Arc<AtomicBool>) -> tokio::io::DuplexStream {
            let registry = Arc::new(HandlerRegistry::new());
            registry.register(MsgType::Ping, Arc::new(Pong));
            let server = Arc::new(RpcServer::new(
                NetConfig::default(),
                uuid::Uuid::new_v4(),
                registry,
            ));
            let (relay_server_end, server_io) = tokio::io::duplex(1 << 20);
            tokio::spawn(async move {
                if let Err(e) = server.handle_connection(server_io, peer_addr()).await {
                    tracing::error!(%e, "stalled-peer test server ended with an error");
                }
            });
            let (client_io, relay_client_end) = tokio::io::duplex(4096);
            let (mut from_client, mut to_client) = tokio::io::split(relay_client_end);
            let (mut from_server, mut to_server) = tokio::io::split(relay_server_end);
            tokio::spawn(async move {
                let mut chunk = [0u8; 512];
                loop {
                    if stop.load(Ordering::SeqCst) {
                        // Hold every half open and never read again.
                        let _open = (&mut from_client, &mut to_server);
                        futures::future::pending::<()>().await;
                    }
                    let n = match from_client.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    // A read already pending when `stop` flipped is dropped,
                    // not forwarded: from then on the peer delivers nothing.
                    if stop.load(Ordering::SeqCst) {
                        continue;
                    }
                    if to_server.write_all(&chunk[..n]).await.is_err() {
                        return;
                    }
                }
            });
            tokio::spawn(async move {
                if let Err(e) = tokio::io::copy(&mut from_server, &mut to_client).await {
                    tracing::debug!(%e, "stalled-peer relay server->client copy ended");
                }
            });
            client_io
        }

        async fn stalled_client() -> (RpcClient, Arc<AtomicBool>) {
            let stop = Arc::new(AtomicBool::new(false));
            let client = RpcClient::connect_over_stream(
                Arc::new(NetConfig::default()),
                uuid::Uuid::new_v4(),
                peer_addr(),
                serve_until_stopped(Arc::clone(&stop)),
            )
            .await
            .unwrap();
            (client, stop)
        }

        /// RED before the fix: the response timeout started only AFTER the
        /// frame was queued for the writer, and the writer had no deadline,
        /// so once the pipe and the 256-frame queue filled every further
        /// send waited forever in `tx.send` and the join below hit SILENCE.
        #[tokio::test(start_paused = true)]
        async fn a_send_to_a_peer_that_stopped_reading_fails_within_its_budget() {
            let (client, stop) = stalled_client().await;
            let pong = client
                .send_with_timeout(ping(0), Lane::Data, Duration::from_secs(5))
                .await
                .unwrap();
            assert!(
                matches!(pong, Message::Pong { nonce: 0, .. }),
                "positive control: the peer answers while it reads, got {pong:?}"
            );

            stop.store(true, Ordering::SeqCst);
            let stalls_before = crate::metrics::rpc_write_stalls(Lane::Data);
            let budget = Duration::from_millis(500);
            let started = tokio::time::Instant::now();
            let sends =
                (1..=FLOOD).map(|nonce| client.send_with_timeout(ping(nonce), Lane::Data, budget));
            let results = tokio::time::timeout(SILENCE, futures::future::join_all(sends))
                .await
                .expect("a send to a peer that stopped reading outlived its own budget");

            let elapsed = started.elapsed();
            assert!(
                elapsed <= budget + Duration::from_millis(50),
                "every send must end within its budget, took {elapsed:?}"
            );
            for (nonce, result) in (1..=FLOOD).zip(&results) {
                assert!(
                    matches!(result, Err(ref err_k) if matches!(err_k.kind(), NetErrorKind::Timeout(_))),
                    "nonce {nonce}: expected a timeout, got {result:?}"
                );
            }
            assert_eq!(
                client.pending_len(),
                0,
                "a timed-out send leaked its stream slot"
            );
            assert!(
                crate::metrics::rpc_write_stalls(Lane::Data) > stalls_before,
                "a send that never reached the wire must be counted as a write stall"
            );
        }

        /// Lane-level REGRESSION GUARD, not the red: measured green before
        /// the client fix too. The lane's own stream window keeps fewer
        /// frames in flight than the client's write queue holds, so the probe
        /// still reaches the queue, times out, and condemns the lane. It pins
        /// the end-to-end contract (a stalled peer is condemned and redialed
        /// with no restart) and that every request on it completes.
        #[tokio::test(start_paused = true)]
        async fn a_lane_whose_peer_stopped_reading_is_condemned_without_a_restart() {
            let (client, stop) = stalled_client().await;
            let lane = spawn_lane_actor(Lane::Data, LaneState::Connected(Box::new(client)), |h| {
                ActorReconnectContext {
                    lane: Lane::Data,
                    config: Arc::new(NetConfig::default()),
                    local_host_id: uuid::Uuid::new_v4(),
                    peer_host: peer_addr().to_string(),
                    tls_connector: None,
                    cancelled: h.cancel_token(),
                    handle: h,
                    task_pool: TaskPool::current("test-stalled-lane"),
                }
            });
            let pong = lane.send(ping(0), None).await.unwrap();
            assert!(matches!(pong, Message::Pong { nonce: 0, .. }), "{pong:?}");

            stop.store(true, Ordering::SeqCst);
            let flood: Vec<_> = (1..=FLOOD)
                .map(|nonce| {
                    let lane = lane.clone();
                    tokio::spawn(async move {
                        lane.send(ping(nonce), Some(Duration::from_millis(500)))
                            .await
                    })
                })
                .collect();

            let deadline = tokio::time::Instant::now() + SILENCE;
            loop {
                let status = lane.query_status().await.unwrap();
                if status != LaneStatusReport::Connected {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the lane stayed Connected to a peer that stopped reading"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            for request in flood {
                let result = tokio::time::timeout(SILENCE, request)
                    .await
                    .expect("a request on the condemned lane never completed")
                    .unwrap();
                assert!(
                    result.is_err(),
                    "nothing can succeed on a stalled peer: {result:?}"
                );
            }
            lane.shutdown().await;
        }
    }
}

#[cfg(test)]
#[path = "read_buffering_tests.rs"]
pub(crate) mod read_buffering_tests;

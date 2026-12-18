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

//! Bolt v5 TCP server for Neo4j driver compatibility.
//!
//! Accepts connections on a configurable port (default 7687), performs the Bolt
//! handshake, authenticates via the schema, and dispatches Cypher queries to the
//! [`GraphEngine`].

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

use ferrosa_schema::auth::bootstrap::NO_ROLES_REFUSAL;
use ferrosa_schema::auth::role::AuthContext;
use ferrosa_schema::Schema;

use crate::bolt::codec::{self, ChunkDecoder, PackValue};
use crate::bolt::handshake::{negotiate_version, rejection_response, version_response, BOLT_MAGIC};
use crate::bolt::message::BoltMessage;
use crate::engine::GraphEngine;
use crate::error::GraphError;

#[cfg(test)]
#[path = "auto_index_tests.rs"]
mod auto_index_tests;

/// Say ONCE, at startup, that this listener cannot authenticate anyone when
/// the node has no login role (ADR-024), as the PostgreSQL listener does. The
/// per-connection refusal at HELLO names the cause to the client.
fn log_unowned_posture(schema: &Schema, bind: SocketAddr) {
    if !schema.login_roles_configured() {
        tracing::warn!(
            %bind,
            "Bolt listener is bound and cannot authenticate anyone: {NO_ROLES_REFUSAL}"
        );
    }
}

/// Configuration for the Bolt server.
#[derive(Debug, Clone)]
pub struct BoltConfig {
    /// Address to bind to (default: 127.0.0.1:7687).
    pub bind_addr: SocketAddr,
    /// Maximum message size in bytes.
    pub max_message_size: usize,
    /// Maximum concurrent connections.
    pub max_connections: usize,
    /// When true, skip credential validation and authenticate as a superuser.
    pub auth_disabled: bool,
    /// TLS (`bolt+s://`): when set, every connection is wrapped in TLS before
    /// the Bolt handshake. Built by `ferrosa_net::tls` (t_d5d122ba).
    pub tls: Option<Arc<rustls::ServerConfig>>,
    /// Refuse to start without `tls` (`[graph] require_tls`).
    pub require_tls: bool,
}

impl Default for BoltConfig {
    fn default() -> Self {
        Self {
            bind_addr: "127.0.0.1:7687".parse().unwrap(),
            max_message_size: 16 * 1024 * 1024, // 16MB
            max_connections: 256,
            auth_disabled: false,
            tls: None,
            require_tls: false,
        }
    }
}

/// Upper bound on the server-side TLS handshake, as for CQL.
const TLS_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Mutable state tracked per connection.
struct ConnectionState {
    transaction: Option<Arc<crate::transaction::LocalTransaction>>,
    failed: bool,
    timed_out: bool,
    /// Whether the client has authenticated.
    authenticated: bool,
    /// Current keyspace / graph database.
    keyspace: String,
    /// Pending result from the last RUN.
    /// The unconsumed remainder of the running query, as a stream.
    ///
    /// Held as a stream rather than a `GraphResult` so the server does not keep
    /// the whole result in memory between PULLs. The client already paged
    /// correctly; the server did not.
    pending_result: Option<PendingRows>,
    /// Auth context for permission checks (set after HELLO/LOGON).
    auth_context: Option<AuthContext>,
}

impl ConnectionState {
    fn new() -> Self {
        Self {
            transaction: None,
            failed: false,
            timed_out: false,
            authenticated: false,
            keyspace: String::new(),
            pending_result: None,
            auth_context: None,
        }
    }
}

/// Start the Bolt TCP server.
///
/// Binds a `TcpListener` on `config.bind_addr` and accepts connections in a
/// loop. Each connection is handed to a spawned tokio task. The server respects
/// the `shutdown` watch channel and stops accepting new connections when the
/// signal fires. Active connections are dropped when the spawned tasks complete.
pub async fn start_bolt_server(
    engine: Arc<GraphEngine>,
    schema: Arc<Schema>,
    config: BoltConfig,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> std::io::Result<()> {
    if config.require_tls && config.tls.is_none() {
        return Err(std::io::Error::other(
            "Bolt: require_tls is true but no TLS certificate/key is configured \
             ([graph] tls_cert / tls_key)",
        ));
    }
    let tls_acceptor = config.tls.clone().map(tokio_rustls::TlsAcceptor::from);
    let listener = TcpListener::bind(config.bind_addr).await?;
    tracing::info!(
        addr = %config.bind_addr,
        tls = tls_acceptor.is_some(),
        "Bolt server listening"
    );
    log_unowned_posture(&schema, config.bind_addr);

    let active_connections = Arc::new(AtomicUsize::new(0));

    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, peer_addr) = match result {
                    Ok(conn) => conn,
                    Err(e) => {
                        tracing::warn!(%e, "failed to accept Bolt connection");
                        continue;
                    }
                };

                let current = active_connections.load(Ordering::Relaxed);
                // Disable Nagle, as the PostgreSQL and CQL front ends do: a Bolt
                // reply is several small messages (RECORDs, then the PULL
                // summary), so each segment after the first otherwise waits for
                // the peer's delayed ACK (~40ms) on a real network.
                if let Err(error) = stream.set_nodelay(true) {
                    tracing::debug!(%peer_addr, %error, "could not set TCP_NODELAY on Bolt socket");
                }
                if current >= config.max_connections {
                    tracing::warn!(
                        %peer_addr,
                        current_connections = current,
                        max = config.max_connections,
                        "rejecting Bolt connection: at capacity"
                    );
                    // Drop the stream — the client sees a connection reset.
                    drop(stream);
                    continue;
                }

                active_connections.fetch_add(1, Ordering::Relaxed);
                let counter = active_connections.clone();
                let engine = engine.clone();
                let schema = schema.clone();
                let cfg = config.clone();
                let tls_acceptor = tls_acceptor.clone();

                // The connection future is boxed: one allocation per connection.
                // It nests the whole streaming executor, and inline, its layout
                // exceeds rustc's query depth limit under `--all-features`.
                tokio::spawn(async move {
                    tracing::debug!(%peer_addr, "Bolt connection accepted");
                    let result = match tls_acceptor {
                        None => Box::pin(handle_connection(stream, engine, schema, cfg)).await,
                        Some(acceptor) => {
                            match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream))
                                .await
                            {
                                Ok(Ok(tls_stream)) => {
                                    Box::pin(handle_connection(tls_stream, engine, schema, cfg))
                                        .await
                                }
                                Ok(Err(e)) => {
                                    tracing::warn!(%peer_addr, %e, "Bolt TLS handshake failed");
                                    Ok(())
                                }
                                Err(_) => {
                                    tracing::warn!(%peer_addr, "Bolt TLS handshake timed out");
                                    Ok(())
                                }
                            }
                        }
                    };
                    if let Err(e) = result {
                        tracing::debug!(%peer_addr, %e, "Bolt connection ended with error");
                    }
                    counter.fetch_sub(1, Ordering::Relaxed);
                    tracing::debug!(%peer_addr, "Bolt connection closed");
                });
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    tracing::info!("Bolt server shutting down");
                    break;
                }
            }
        }
    }

    Ok(())
}

/// Handle a single Bolt connection from handshake through message loop.
async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    engine: Arc<GraphEngine>,
    schema: Arc<Schema>,
    config: BoltConfig,
) -> Result<(), GraphError> {
    // ── 1. Handshake ───────────────────────────────────────────────────
    let mut handshake_buf = [0u8; 20];
    stream
        .read_exact(&mut handshake_buf)
        .await
        .map_err(|e| GraphError::Internal(format!("handshake read: {e}")))?;

    // Verify magic preamble.
    let magic = &handshake_buf[..4];
    if magic != BOLT_MAGIC {
        tracing::debug!(?magic, "invalid Bolt magic preamble");
        return Err(GraphError::Internal("invalid Bolt magic preamble".into()));
    }

    // Negotiate protocol version from the 4 proposals (bytes 4..20).
    match negotiate_version(&handshake_buf) {
        Some(version) => {
            let resp = version_response(version);
            stream
                .write_all(&resp)
                .await
                .map_err(|e| GraphError::Internal(format!("handshake write: {e}")))?;
        }
        None => {
            let resp = rejection_response();
            // Best effort: the connection is refused either way, but say when
            // the client could not even be told why.
            if let Err(e) = stream.write_all(&resp).await {
                tracing::debug!(%e, "could not send Bolt version rejection");
            }
            return Err(GraphError::Internal("no supported Bolt version".into()));
        }
    }

    // ── 2. HELLO / authentication ──────────────────────────────────────
    let mut state = ConnectionState::new();
    let mut decoder = ChunkDecoder::new();

    let hello_data = read_message(&mut stream, &mut decoder, config.max_message_size).await?;
    let hello = BoltMessage::decode(&hello_data)
        .map_err(|e| GraphError::Internal(format!("HELLO decode: {e}")))?;

    match hello {
        BoltMessage::Hello { extra } => {
            // ADR-024: a node with no login role refuses every login by name,
            // at HELLO, with or without credentials. Never a password-less
            // session, and never a later write refusal.
            if !schema.login_roles_configured() {
                tracing::info!("Bolt login refused: the node has no login role (ADR-024)");
                send_message(&mut stream, &auth_failure_message(NO_ROLES_REFUSAL)).await?;
                return Ok(());
            }
            // Extract optional keyspace / database selection. Bolt 5 official
            // drivers send authentication in a subsequent LOGON message, not
            // necessarily in HELLO.
            if let Some(db) = find_string_field(&extra, "db") {
                state.keyspace = db;
            }

            // Backward-compatible path for older clients that still include
            // credentials in HELLO.
            if find_string_field(&extra, "principal").is_some()
                || find_string_field(&extra, "credentials").is_some()
            {
                if let Err(e) =
                    authenticate_bolt_fields(&extra, &schema, config.auth_disabled, &mut state)
                        .await
                {
                    tracing::debug!(%e, "Bolt HELLO authentication failed");
                    send_message(&mut stream, &auth_failure_message("authentication failed"))
                        .await?;
                    return Ok(());
                }
            }

            let success = BoltMessage::Success {
                metadata: vec![
                    ("server".into(), PackValue::String("Ferrosa/0.1.0".into())),
                    ("connection_id".into(), PackValue::String("bolt-1".into())),
                ],
            };
            send_message(&mut stream, &success).await?;
        }
        _ => {
            return Err(GraphError::Internal(
                "expected HELLO as first message".into(),
            ));
        }
    }

    // Handle optional LOGON message (Bolt 5+). If the next message is not
    // LOGON, process it as a regular message; clients that authenticated via
    // HELLO can start RUN/PULL immediately.
    let logon_data = read_message(&mut stream, &mut decoder, config.max_message_size).await?;
    let logon_msg = BoltMessage::decode(&logon_data)
        .map_err(|e| GraphError::Internal(format!("LOGON decode: {e}")))?;

    match logon_msg {
        BoltMessage::Logon { auth } => {
            if let Err(e) =
                authenticate_bolt_fields(&auth, &schema, config.auth_disabled, &mut state).await
            {
                tracing::debug!(%e, "Bolt LOGON authentication failed");
                send_message(&mut stream, &auth_failure_message("authentication failed")).await?;
                return Ok(());
            }
            let success = BoltMessage::Success { metadata: vec![] };
            send_message(&mut stream, &success).await?;
        }
        other => {
            let reply = process_message(other, &engine, &schema, &mut state).await?;
            send_replies(&mut stream, &reply).await?;
        }
    }

    // ── 3. Message loop ────────────────────────────────────────────────
    loop {
        let read = read_message(&mut stream, &mut decoder, config.max_message_size);
        let received = if let Some(transaction) = &state.transaction {
            let remaining = transaction
                .deadline
                .saturating_duration_since(std::time::Instant::now());
            tokio::pin!(read);
            tokio::select! {
                received = &mut read => received,
                _ = tokio::time::sleep(remaining) => {
                    // Free pending memory even when the client remains idle.
                    // Keep polling the SAME frame read: read_exact can already
                    // have consumed part of its header/body when the timer fires.
                    state.transaction = None;
                    state.pending_result = None;
                    state.timed_out = true;
                    read.await
                }
            }
        } else {
            read.await
        };
        let msg_data = match received {
            Ok(data) => data,
            Err(GraphError::Internal(msg)) if msg.contains("eof") || msg.contains("EOF") => {
                // Client closed the connection.
                break;
            }
            Err(e) => return Err(e),
        };

        let msg = match BoltMessage::decode(&msg_data) {
            Ok(m) => m,
            Err(e) => {
                tracing::debug!(%e, "failed to decode Bolt message");
                state.transaction = None;
                state.pending_result = None;
                state.failed = true;
                let failure = BoltMessage::Failure {
                    metadata: vec![
                        (
                            "code".into(),
                            PackValue::String("Neo.ClientError.Request.Invalid".into()),
                        ),
                        (
                            "neo4j_code".into(),
                            PackValue::String("Neo.ClientError.Request.Invalid".into()),
                        ),
                        (
                            "message".into(),
                            PackValue::String(format!("message decode error: {e}")),
                        ),
                    ],
                };
                send_message(&mut stream, &failure).await?;
                // A nesting-depth violation is a hostile or broken client, not
                // a typo: reply FAILURE once, then close so the peer cannot
                // keep sending them (one log line per connection).
                if matches!(e, codec::CodecError::NestingTooDeep(_)) {
                    tracing::warn!(%e, "closing Bolt connection: PackStream nesting limit exceeded");
                    return Ok(());
                }
                continue;
            }
        };

        match msg {
            BoltMessage::Goodbye => {
                tracing::debug!("client sent GOODBYE");
                break;
            }
            other => {
                let replies = process_message(other, &engine, &schema, &mut state).await?;
                send_replies(&mut stream, &replies).await?;
            }
        }
    }

    Ok(())
}

fn failure(code: &str, message: impl Into<String>) -> BoltMessage {
    BoltMessage::Failure {
        metadata: vec![
            ("code".into(), PackValue::String(code.into())),
            ("neo4j_code".into(), PackValue::String(code.into())),
            ("message".into(), PackValue::String(message.into())),
        ],
    }
}

/// Failure aborts all pending mutations; further messages are IGNORED until
/// RESET, so a later RUN cannot accidentally escape into auto-commit mode.
async fn process_message(
    msg: BoltMessage,
    engine: &Arc<GraphEngine>,
    schema: &Arc<Schema>,
    state: &mut ConnectionState,
) -> Result<Vec<BoltMessage>, GraphError> {
    if state.failed && !matches!(msg, BoltMessage::Reset | BoltMessage::Goodbye) {
        return Ok(vec![BoltMessage::Ignored]);
    }
    let expired = state.timed_out
        || state
            .transaction
            .as_ref()
            .is_some_and(|tx| tx.check_deadline().is_err());
    let result = if expired
        && !matches!(
            msg,
            BoltMessage::Reset | BoltMessage::Rollback | BoltMessage::Goodbye
        ) {
        Ok(vec![failure(
            "Neo.ClientError.Transaction.TransactionTimedOut",
            "transaction timeout expired",
        )])
    } else {
        process_message_inner(msg, engine, schema, state).await
    };
    let replies = match result {
        Ok(replies) => replies,
        Err(error) => {
            let code = if error.to_string().contains("transaction timeout") {
                "Neo.ClientError.Transaction.TransactionTimedOut"
            } else {
                error_code(&error)
            };
            vec![failure(code, error.to_string())]
        }
    };
    if replies
        .iter()
        .any(|reply| matches!(reply, BoltMessage::Failure { .. }))
    {
        state.transaction = None;
        state.pending_result = None;
        state.timed_out = false;
        state.failed = true;
    }
    Ok(replies)
}

/// Process a single message and produce response messages.
async fn process_message_inner(
    msg: BoltMessage,
    engine: &Arc<GraphEngine>,
    _schema: &Arc<Schema>,
    state: &mut ConnectionState,
) -> Result<Vec<BoltMessage>, GraphError> {
    match msg {
        BoltMessage::Begin { extra } => {
            if !state.authenticated {
                return Ok(vec![auth_failure_message("authentication failed")]);
            }
            if state.transaction.is_some() || state.pending_result.is_some() {
                return Ok(vec![failure(
                    "Neo.ClientError.Transaction.TransactionStartFailed",
                    "BEGIN requires no open transaction or result",
                )]);
            }
            let keyspace =
                find_string_field(&extra, "db").unwrap_or_else(|| state.keyspace.clone());
            let timeout = match extra
                .iter()
                .find(|(key, _)| key == "tx_timeout")
                .map(|(_, value)| value)
            {
                None | Some(PackValue::Int(0)) => std::time::Duration::from_secs(60),
                Some(PackValue::Int(ms)) if *ms > 0 => std::time::Duration::from_millis(*ms as u64),
                _ => {
                    return Ok(vec![failure(
                        "Neo.ClientError.Request.Invalid",
                        "tx_timeout must be a non-negative integer in milliseconds",
                    )])
                }
            };
            state.transaction = Some(engine.begin_transaction(keyspace.clone(), timeout).await?);
            state.keyspace = keyspace;
            Ok(vec![BoltMessage::Success { metadata: vec![] }])
        }
        BoltMessage::Commit => {
            state.pending_result = None;
            let Some(transaction) = state.transaction.take() else {
                return Ok(vec![failure(
                    "Neo.ClientError.Transaction.TransactionNotFound",
                    "COMMIT received with no open transaction",
                )]);
            };
            engine.commit_transaction(&transaction).await?;
            Ok(vec![BoltMessage::Success { metadata: vec![] }])
        }
        BoltMessage::Rollback => {
            state.pending_result = None;
            if state.transaction.take().is_none() && !state.timed_out {
                return Ok(vec![failure(
                    "Neo.ClientError.Transaction.TransactionNotFound",
                    "ROLLBACK received with no open transaction",
                )]);
            }
            state.timed_out = false;
            Ok(vec![BoltMessage::Success { metadata: vec![] }])
        }

        BoltMessage::Run {
            query,
            params,
            extra,
        } => {
            // RUN replaces the previous result. Drop it before executing the
            // replacement, since an undrained autocommit stream owns admission.
            // Otherwise this connection waits on its own writer until timeout.
            state.pending_result = None;
            let auth = state.auth_context.as_ref().cloned().unwrap_or(AuthContext {
                role: "anonymous".to_string(),
                is_superuser: false,
                must_change_password: false,
            });

            // Allow override of keyspace via extra params.
            let keyspace = find_string_field(&extra, "db")
                .or_else(|| find_string_field(&params, "db"))
                .unwrap_or_else(|| state.keyspace.clone());

            let params = pack_params_to_json(params);

            let result = if let Some(transaction) = &state.transaction {
                if keyspace != transaction.keyspace {
                    return Ok(vec![failure(
                        "Neo.ClientError.Request.Invalid",
                        "RUN cannot change the database selected by BEGIN",
                    )]);
                }
                engine
                    .execute_transaction(transaction.clone(), &query, &auth, &params)
                    .await
                    .map(|result| {
                        (
                            result.columns,
                            crate::executor::stream::stream_from_rows(result.rows),
                            result.stats,
                        )
                    })
            } else {
                engine
                    .execute_bolt_stream_with_params(&query, &keyspace, &auth, &params)
                    .await
            };
            match result {
                Ok((columns, rows, stats)) => {
                    let fields: Vec<PackValue> = columns
                        .iter()
                        .map(|c| PackValue::String(c.clone()))
                        .collect();
                    let success = BoltMessage::Success {
                        metadata: vec![
                            ("fields".into(), PackValue::List(fields)),
                            ("t_first".into(), PackValue::Int(stats.execution_ms as i64)),
                            ("qid".into(), PackValue::Int(0)),
                        ],
                    };
                    state.pending_result = Some(PendingRows {
                        stats,
                        rows,
                        peeked: None,
                    });
                    Ok(vec![success])
                }
                Err(e) => Err(e),
            }
        }

        BoltMessage::Pull { extra } => {
            if let Some(mut result) = state.pending_result.take() {
                let mut replies = Vec::new();

                // Honor the protocol's `n`: PULL {n} must deliver AT MOST n
                // records and signal `has_more` when the result is not
                // exhausted, so a client can page a large result instead of
                // receiving all of it in one batch. `n` absent or negative
                // (canonically -1) means "fetch all" (t_4ce82a3e).
                //
                // Previously `extra` was discarded and every row was sent with
                // has_more hardcoded false, so a client asking for 10 rows got
                // the entire result — a protocol violation, and unbounded
                // client-side memory for a large query.
                //
                // The remainder is now a stream, so the SERVER no longer holds
                // every undelivered row either: this pulls `n` from the query
                // and looks one past them to answer `has_more`.
                let (batch, has_more) = result.take_batch(requested_batch_size(&extra)).await?;

                // Send a RECORD for each row in this batch.
                for row in batch {
                    let values: Vec<PackValue> = row.into_iter().map(json_to_pack_value).collect();
                    replies.push(BoltMessage::Record { values });
                }

                // Keep the rest for the next PULL. Stats travel with the FINAL
                // batch, matching Bolt's summary semantics.
                if has_more {
                    // The stream is positioned at the next undelivered row, so
                    // this is a move of a cursor, not of the remaining rows.
                    state.pending_result = Some(result);
                    replies.push(BoltMessage::Success {
                        metadata: vec![("has_more".into(), PackValue::Bool(true))],
                    });
                    return Ok(replies);
                }

                // Send summary SUCCESS.
                let success = BoltMessage::Success {
                    metadata: vec![
                        ("type".into(), PackValue::String("r".into())),
                        (
                            "t_last".into(),
                            PackValue::Int(result.stats.execution_ms as i64),
                        ),
                        (
                            "stats".into(),
                            PackValue::Map(vec![
                                (
                                    "vertices_read".into(),
                                    PackValue::Int(result.stats.vertices_read as i64),
                                ),
                                (
                                    "edges_read".into(),
                                    PackValue::Int(result.stats.edges_read as i64),
                                ),
                                (
                                    "vertices_written".into(),
                                    PackValue::Int(result.stats.vertices_written as i64),
                                ),
                                (
                                    "vertices_deleted".into(),
                                    PackValue::Int(result.stats.vertices_deleted as i64),
                                ),
                            ]),
                        ),
                        ("has_more".into(), PackValue::Bool(false)),
                    ],
                };
                replies.push(success);
                Ok(replies)
            } else {
                // No pending result — send SUCCESS with has_more=false.
                Ok(vec![BoltMessage::Success {
                    metadata: vec![("has_more".into(), PackValue::Bool(false))],
                }])
            }
        }

        BoltMessage::Discard { extra } => {
            // DISCARD {n} discards AT MOST n records, exactly mirroring PULL {n}
            // — it is not "throw the whole result away". Previously `extra` was
            // discarded and the entire pending result was dropped, so a client
            // discarding one record lost the rest with no way to reach it.
            // `n` absent or negative means discard everything (t_4ce82a3e).
            match state.pending_result.take() {
                Some(mut result) => {
                    // DISCARD {n} drops n records and keeps the rest; it is
                    // not "throw the whole result away". Pulling them from the
                    // stream discards without materialising them.
                    let (_dropped, has_more) =
                        result.take_batch(requested_batch_size(&extra)).await?;
                    if has_more {
                        state.pending_result = Some(result);
                        return Ok(vec![BoltMessage::Success {
                            metadata: vec![("has_more".into(), PackValue::Bool(true))],
                        }]);
                    }
                    Ok(vec![BoltMessage::Success { metadata: vec![] }])
                }
                None => Ok(vec![BoltMessage::Success { metadata: vec![] }]),
            }
        }

        BoltMessage::Reset => {
            state.transaction = None;
            state.failed = false;
            state.timed_out = false;
            state.pending_result = None;
            // Keep auth context — RESET doesn't log out.
            Ok(vec![BoltMessage::Success { metadata: vec![] }])
        }

        BoltMessage::Goodbye => {
            // Handled in caller, but just in case.
            Ok(vec![])
        }

        // HELLO arriving after handshake — protocol error.
        BoltMessage::Hello { .. } | BoltMessage::Logon { .. } | BoltMessage::Logoff => {
            Ok(vec![BoltMessage::Failure {
                metadata: vec![
                    (
                        "code".into(),
                        PackValue::String("Neo.ClientError.Request.Invalid".into()),
                    ),
                    (
                        "message".into(),
                        PackValue::String("unexpected HELLO/LOGON after handshake".into()),
                    ),
                ],
            }])
        }

        // Server-to-client messages should never be received from the client.
        BoltMessage::Success { .. }
        | BoltMessage::Failure { .. }
        | BoltMessage::Record { .. }
        | BoltMessage::Ignored => Ok(vec![BoltMessage::Failure {
            metadata: vec![
                (
                    "code".into(),
                    PackValue::String("Neo.ClientError.Request.Invalid".into()),
                ),
                (
                    "message".into(),
                    PackValue::String("unexpected server message from client".into()),
                ),
            ],
        }]),
    }
}

/// A Bolt `FAILURE` for an authentication error. Sending this (rather than just
/// dropping the connection) is what makes a Bolt driver raise an auth error
/// instead of a generic `SessionExpired` / `ServiceUnavailable`.
fn auth_failure_message(message: &str) -> BoltMessage {
    BoltMessage::Failure {
        metadata: vec![
            (
                "code".into(),
                PackValue::String("Neo.ClientError.Security.Unauthorized".into()),
            ),
            (
                "neo4j_code".into(),
                PackValue::String("Neo.ClientError.Security.Unauthorized".into()),
            ),
            ("message".into(), PackValue::String(message.into())),
        ],
    }
}

async fn authenticate_bolt_fields(
    fields: &[(String, PackValue)],
    schema: &Arc<Schema>,
    auth_disabled: bool,
    state: &mut ConnectionState,
) -> Result<(), GraphError> {
    let username =
        find_string_field(fields, "principal").unwrap_or_else(|| "anonymous".to_string());
    let password = find_string_field(fields, "credentials").unwrap_or_default();

    let auth_ctx = if auth_disabled {
        AuthContext {
            role: username,
            is_superuser: true,
            must_change_password: false,
        }
    } else {
        match schema.authenticate(&username, &password) {
            Ok(auth_ctx) => auth_ctx,
            Err(_) => {
                return Err(GraphError::PermissionDenied(
                    "authentication failed".to_string(),
                ));
            }
        }
    };

    state.authenticated = true;
    state.auth_context = Some(auth_ctx);
    Ok(())
}

/// Read a single chunked Bolt message from the stream.
async fn read_message<S: AsyncRead + Unpin>(
    stream: &mut S,
    _decoder: &mut ChunkDecoder,
    max_message_size: usize,
) -> Result<Vec<u8>, GraphError> {
    let mut message = Vec::new();
    loop {
        // Read chunk header (2 bytes big-endian length).
        let mut hdr = [0u8; 2];
        stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| GraphError::Internal(format!("read chunk header eof: {e}")))?;
        let chunk_len = u16::from_be_bytes(hdr) as usize;

        if chunk_len == 0 {
            // End-of-message marker.
            return Ok(message);
        }

        if message.len() + chunk_len > max_message_size {
            return Err(GraphError::Internal(format!(
                "message exceeds max size: {} > {max_message_size}",
                message.len() + chunk_len
            )));
        }

        let mut chunk = vec![0u8; chunk_len];
        stream
            .read_exact(&mut chunk)
            .await
            .map_err(|e| GraphError::Internal(format!("read chunk body: {e}")))?;

        // Move the chunk body straight into the message buffer. `read_exact`
        // fills `chunk` then `extend_from_slice(&chunk)` copied every byte a
        // second time; `message.append(&mut chunk)` MOVES the bytes out of
        // `chunk` (a memcpy into `message` that reuses `message`'s own spare
        // capacity — no per-chunk deep copy of a Vec element). `message` is the
        // per-connection frame buffer; each chunk's contents are unchanged.
        message.append(&mut chunk);
    }
}

/// Encode and write a Bolt message to the stream using chunked framing.
async fn send_message<S: AsyncWrite + Unpin>(
    stream: &mut S,
    msg: &BoltMessage,
) -> Result<(), GraphError> {
    let encoded = msg.encode();
    let chunks = codec::chunk_encode(&encoded, codec::DEFAULT_MAX_CHUNK_SIZE);
    stream
        .write_all(&chunks)
        .await
        .map_err(|e| GraphError::Internal(format!("write message: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| GraphError::Internal(format!("flush: {e}")))?;
    Ok(())
}

/// Send multiple reply messages.
async fn send_replies<S: AsyncWrite + Unpin>(
    stream: &mut S,
    messages: &[BoltMessage],
) -> Result<(), GraphError> {
    for msg in messages {
        send_message(stream, msg).await?;
    }
    Ok(())
}

/// Extract a string value from a PackValue map by key.
fn find_string_field(map: &[(String, PackValue)], key: &str) -> Option<String> {
    map.iter().find_map(|(k, v)| {
        if k == key {
            match v {
                PackValue::String(s) => Some(s.clone()),
                _ => None,
            }
        } else {
            None
        }
    })
}

/// Convert Bolt RUN parameter values to JSON values consumed by the Cypher engine.
fn pack_params_to_json(
    params: Vec<(String, PackValue)>,
) -> std::collections::HashMap<String, serde_json::Value> {
    params
        .into_iter()
        .filter(|(name, _)| name != "db")
        .map(|(name, value)| (name, pack_to_json_value(&value)))
        .collect()
}

fn pack_to_json_value(v: &PackValue) -> serde_json::Value {
    match v {
        PackValue::Null => serde_json::Value::Null,
        PackValue::Bool(b) => serde_json::Value::Bool(*b),
        PackValue::Int(i) => serde_json::Value::Number((*i).into()),
        PackValue::Float(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        PackValue::Bytes(bytes) => serde_json::Value::Array(
            bytes
                .iter()
                .map(|b| serde_json::Value::Number((*b as u64).into()))
                .collect(),
        ),
        PackValue::String(s) => serde_json::Value::String(s.clone()),
        PackValue::List(values) => {
            serde_json::Value::Array(values.iter().map(pack_to_json_value).collect())
        }
        PackValue::Map(entries) => serde_json::Value::Object(
            entries
                .iter()
                .map(|(k, v)| (k.clone(), pack_to_json_value(v)))
                .collect(),
        ),
        PackValue::Structure { .. } => serde_json::Value::Null,
    }
}

/// Convert a `serde_json::Value` to a `PackValue`.
/// How many records this `PULL` may deliver: `Some(n)` for a bounded batch,
/// `None` for "fetch all".
///
/// Pure (takes the decoded `extra` map, does no I/O) so the protocol rule is
/// unit-testable without a socket or a session — the risky part of PULL paging
/// is this parse, not the row copying.
///
/// Bolt semantics: `n` absent, negative (canonically `-1`), or non-integer means
/// fetch everything. `n >= 0` bounds the batch; `n == 0` legitimately yields an
/// empty batch with `has_more` still set.
fn requested_batch_size(extra: &[(String, PackValue)]) -> Option<usize> {
    match extra.iter().find(|(k, _)| k == "n").map(|(_, v)| v) {
        Some(PackValue::Int(n)) if *n >= 0 => Some(*n as usize),
        _ => None,
    }
}

/// Decide one PULL batch: `(rows_to_send, has_more)` for a `requested` batch
/// size (`None` = fetch all) against `total` buffered rows.
///
/// Pure so the paging arithmetic — the part with the off-by-one and
/// saturation edges — is unit-testable without a GraphEngine or a socket.
/// Consume at most `requested` records from `rows`, returning the consumed
/// batch and whether any records remain.
///
/// PULL and DISCARD share this contract exactly and differ only in what they do
/// with the batch — PULL serializes it into RECORDs, DISCARD drops it — so the
/// consumption lives here rather than being written twice and drifting.
/// A query whose rows have not all been delivered yet.
///
/// Bolt's PULL is inherently incremental — the client asks for `n` records at a
/// time — so the natural shape for the remainder is a stream, not a `Vec`. It
/// used to be a `GraphResult`: the client paged, and the server held every row
/// of every open result until the last PULL.
///
/// Holding the stream also keeps the ORDER BY spill alive for exactly as long
/// as it can still be pulled from. `SpillSortSink::finish_stream` moves the
/// temp-dir reservation into the stream, so the spilled runs are removed when
/// this is dropped — a client that disconnects mid-result cleans up with it.
struct PendingRows {
    stats: crate::executor::result::QueryStats,
    rows: crate::executor::RowStream<'static>,
    /// One row pulled ahead to answer `has_more` without consuming it.
    ///
    /// A stream cannot say whether it is empty without being polled, and Bolt
    /// must report `has_more` in the same SUCCESS as the batch. Pulling one
    /// extra and holding it costs a single row.
    peeked: Option<Vec<serde_json::Value>>,
}

impl PendingRows {
    /// Take up to `requested` rows, reporting whether any remain.
    ///
    /// `None` means "fetch all" (Bolt's canonical `n = -1`).
    async fn take_batch(
        &mut self,
        requested: Option<usize>,
    ) -> Result<(Vec<Vec<serde_json::Value>>, bool), GraphError> {
        use futures::StreamExt as _;

        let mut batch = Vec::new();
        let wanted = requested.unwrap_or(usize::MAX);

        while batch.len() < wanted {
            let next = match self.peeked.take() {
                Some(row) => Some(row),
                None => match self.rows.next().await {
                    Some(row) => Some(row?),
                    None => None,
                },
            };
            match next {
                Some(row) => batch.push(row),
                None => return Ok((batch, false)),
            }
        }

        // Look one past the batch so `has_more` is accurate without delivering
        // a row the client did not ask for.
        let has_more = match self.rows.next().await {
            Some(row) => {
                self.peeked = Some(row?);
                true
            }
            None => false,
        };
        Ok((batch, has_more))
    }
}

/// Bolt structure tag for a Node (Neo4j's `Node` signature).
const BOLT_NODE_TAG: u8 = 0x4E;

/// Bolt 4 uses signed integer identities. Use the same stable mapping for
/// a vertex and for the endpoints of projected relationships.
fn bolt_entity_id(key: &str) -> PackValue {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&blake3::hash(key.as_bytes()).as_bytes()[..8]);
    PackValue::Int(i64::from_be_bytes(bytes) & i64::MAX)
}

/// Bolt paths carry unique nodes, unbound relationships and a signed
/// relationship index followed by the next node index for every step.
fn pack_path(value: &serde_json::Value) -> Option<PackValue> {
    let nodes = value["nodes"].as_array()?;
    let rels = value["relationships"].as_array()?;
    if nodes.len() != rels.len() + 1 {
        return None;
    }
    let mut unique = Vec::new();
    let mut indices = std::collections::HashMap::new();
    let mut relationships = Vec::new();
    let mut steps = Vec::new();
    for (i, node) in nodes.iter().enumerate() {
        let id = node["_id"].as_str()?;
        let index = *indices.entry(id).or_insert_with(|| {
            unique.push(json_to_pack_value(node.clone()));
            (unique.len() - 1) as i64
        });
        if i == 0 {
            continue;
        }
        let edge = &rels[i - 1];
        let PackValue::Structure {
            tag: 0x52,
            mut fields,
        } = json_to_pack_value(edge.clone())
        else {
            return None;
        };
        fields.drain(1..3);
        relationships.push(PackValue::Structure { tag: 0x72, fields });
        let forward = edge["_src"] == nodes[i - 1]["_id"];
        steps.push(PackValue::Int(if forward { i as i64 } else { -(i as i64) }));
        steps.push(PackValue::Int(index));
    }
    Some(PackValue::Structure {
        tag: 0x50,
        fields: vec![
            PackValue::List(unique),
            PackValue::List(relationships),
            PackValue::List(steps),
        ],
    })
}

fn json_to_pack_value(v: serde_json::Value) -> PackValue {
    // A projected vertex carries `__ferrosa_labels` (from `row_to_json`, where the
    // relation's declared label is known). Send it as a Bolt NODE — id, labels,
    // properties — so a driver can use it as a node, and so the storage-internal keys
    // are not exposed as properties (t_e8dd505a).
    if let serde_json::Value::Object(obj) = &v {
        if let Some(kind) = obj.get("__ferrosa_value").and_then(|v| v.as_str()) {
            if kind == "path" {
                if let Some(path) = pack_path(&v) {
                    return path;
                }
            }
            let fields = |names: &[&str]| {
                names
                    .iter()
                    .map(|k| {
                        obj.get(*k)
                            .cloned()
                            .map(json_to_pack_value)
                            .unwrap_or(PackValue::Null)
                    })
                    .collect::<Vec<_>>()
            };
            let typed = match kind {
                "date" => Some((0x44, fields(&["epochDays"]))),
                "localtime" => Some((0x74, fields(&["nanos"]))),
                "point" => Some((0x58, fields(&["srid", "x", "y"]))),
                "duration" => Some((0x45, {
                    let mut parts = fields(&["months", "days"]);
                    parts.extend([PackValue::Int(0), PackValue::Int(0)]);
                    parts
                })),
                "datetime" => Some((0x46, {
                    let mut parts = fields(&["epochSeconds", "nanosecond", "offsetSeconds"]);
                    if let [PackValue::Int(seconds), _, PackValue::Int(offset)] =
                        parts.as_mut_slice()
                    {
                        *seconds = seconds.saturating_add(*offset);
                    }
                    parts
                })),
                _ => None,
            };
            if let Some((tag, fields)) = typed {
                return PackValue::Structure { tag, fields };
            }
        }
        if let (Some(endpoints), Some(src), Some(dst), Some(kind)) = (
            obj.get("__ferrosa_endpoints").and_then(|v| v.as_array()),
            obj.get("_src").and_then(|v| v.as_str()),
            obj.get("_dst").and_then(|v| v.as_str()),
            obj.get("_type").and_then(|v| v.as_str()),
        ) {
            let props = obj
                .iter()
                .filter(|(key, _)| {
                    !key.starts_with("__ferrosa")
                        && !matches!(key.as_str(), "_src" | "_dst" | "_type" | "_id")
                        && !endpoints.iter().any(|v| v.as_str() == Some(key.as_str()))
                })
                .map(|(k, v)| (k.clone(), json_to_pack_value(v.clone())))
                .collect();
            return PackValue::Structure {
                tag: 0x52,
                fields: vec![
                    bolt_entity_id(&format!("{src}:{kind}:{dst}")),
                    bolt_entity_id(src),
                    bolt_entity_id(dst),
                    PackValue::String(kind.into()),
                    PackValue::Map(props),
                ],
            };
        }
        if let Some(serde_json::Value::Array(_)) = obj.get("__ferrosa_labels") {
            let labels = obj
                .get("__ferrosa_labels")
                .and_then(|v| v.as_array())
                .map(|a| a.iter().cloned().map(json_to_pack_value).collect())
                .unwrap_or_default();
            // Properties: everything that is not a storage-internal key.
            let props: Vec<(String, PackValue)> = obj
                .iter()
                .filter(|(k, _)| {
                    !k.starts_with("__ferrosa") && !matches!(k.as_str(), "_id" | "_type")
                })
                .map(|(k, v)| (k.clone(), json_to_pack_value(v.clone())))
                .collect();
            return PackValue::Structure {
                tag: BOLT_NODE_TAG,
                fields: vec![
                    obj.get("_id")
                        .and_then(|id| id.as_str())
                        .map(bolt_entity_id)
                        .unwrap_or(PackValue::Int(0)),
                    PackValue::List(labels),
                    PackValue::Map(props),
                ],
            };
        }
    }
    match v {
        serde_json::Value::Null => PackValue::Null,
        serde_json::Value::Bool(b) => PackValue::Bool(b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                PackValue::Int(i)
            } else if let Some(f) = n.as_f64() {
                PackValue::Float(f)
            } else {
                PackValue::Null
            }
        }
        serde_json::Value::String(s) => PackValue::String(s),
        serde_json::Value::Array(arr) => {
            PackValue::List(arr.into_iter().map(json_to_pack_value).collect())
        }
        serde_json::Value::Object(obj) => PackValue::Map(
            obj.into_iter()
                .map(|(k, v)| (k, json_to_pack_value(v)))
                .collect(),
        ),
    }
}

/// Map a `GraphError` to a Neo4j-style error code string.
fn error_code(err: &GraphError) -> &'static str {
    if err.schema_changed().is_some() {
        // Drivers retry the transient class by themselves.
        return "Neo.TransientError.Transaction.Outdated";
    }
    match err {
        GraphError::Parse(_) => "Neo.ClientError.Statement.SyntaxError",
        GraphError::Validation(_) => "Neo.ClientError.Statement.SemanticError",
        GraphError::PermissionDenied(_) => "Neo.ClientError.Security.Forbidden",
        GraphError::ResourceLimit(_) => "Neo.TransientError.General.OutOfMemoryError",
        GraphError::ConstraintViolation(_) => "Neo.ClientError.Schema.ConstraintValidationFailed",
        GraphError::Timeout => "Neo.TransientError.Transaction.LockClientStopped",
        GraphError::Unavailable(_) => "Neo.TransientError.General.DatabaseUnavailable",
        GraphError::Storage(_) | GraphError::Schema(_) | GraphError::Internal(_) => {
            "Neo.DatabaseError.General.UnknownError"
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_statement_an_alter_refused_has_a_code_drivers_retry() {
        let refused = ferrosa_common::Error::from(ferrosa_common::ErrorKind::SchemaChanged {
            table: "ks.person".to_string(),
            detail: "an ALTER".to_string(),
        });
        assert_eq!(
            error_code(&GraphError::Storage(refused)),
            "Neo.TransientError.Transaction.Outdated"
        );
    }

    #[test]
    fn projected_path_uses_unbound_relationships_and_signed_indices() {
        let value = serde_json::json!({"__ferrosa_value":"path","nodes":[{"_id":"a","__ferrosa_labels":["P"]},{"_id":"b","__ferrosa_labels":["P"]}],
        "relationships":[{"_src":"b","_dst":"a","_type":"K","__ferrosa_endpoints":[]}]});
        let PackValue::Structure { tag: 0x50, fields } = json_to_pack_value(value) else {
            panic!("expected path")
        };
        assert_eq!(
            fields[2],
            PackValue::List(vec![PackValue::Int(-1), PackValue::Int(1)])
        );
        assert!(
            matches!(&fields[1],PackValue::List(edges) if matches!(edges[0],PackValue::Structure{tag:0x72,..}))
        );
    }
    #[test]
    fn native_temporal_and_spatial_tags() {
        for (value, expected) in [
            (
                serde_json::json!({"__ferrosa_value":"date","epochDays":19782}),
                0x44,
            ),
            (
                serde_json::json!({"__ferrosa_value":"localtime","nanos":10}),
                0x74,
            ),
            (
                serde_json::json!({"__ferrosa_value":"point","srid":4326,"x":10.0,"y":20.0}),
                0x58,
            ),
        ] {
            assert!(
                matches!(json_to_pack_value(value),PackValue::Structure{tag,..} if tag==expected)
            );
        }
    }
    #[test]
    fn projected_relationship_is_a_bolt_relationship() {
        let value = serde_json::json!({"_src":"aa","_dst":"bb","_type":"KNOWS","_id":"aa","__ferrosa_key":"aa","__ferrosa_endpoints":["src_id","dst_id"],"src_id":"a","dst_id":"b","weight":2});
        let PackValue::Structure { tag, fields } = json_to_pack_value(value) else {
            panic!("missing relationship tag")
        };
        assert_eq!(tag, 0x52);
        assert_eq!(fields.len(), 5);
        assert_eq!(fields[3], PackValue::String("KNOWS".to_string()));
        assert_eq!(
            fields[4],
            PackValue::Map(vec![("weight".to_string(), PackValue::Int(2))])
        );
    }

    /// PULL and DISCARD share one contract: consume at most `n` records from
    /// the pending result and report whether any remain. They differ only in
    /// what they do with the consumed batch (serialize it vs drop it), so the
    /// consumption itself lives in one tested function — a second copy in the
    /// DISCARD arm is how the two drift apart.
    #[tokio::test]
    async fn take_batch_consumes_at_most_n_and_leaves_the_remainder() {
        fn pending(n: i64) -> PendingRows {
            PendingRows {
                stats: Default::default(),
                rows: crate::executor::stream::stream_from_rows(
                    (1..=n).map(|i| vec![serde_json::json!(i)]).collect(),
                ),
                peeked: None,
            }
        }

        // Partial: batch is the first n, the rest stay reachable.
        let mut r = pending(5);
        let (batch, has_more) = r.take_batch(Some(2)).await.unwrap();
        assert_eq!(
            batch,
            vec![vec![serde_json::json!(1)], vec![serde_json::json!(2)]]
        );
        assert!(has_more, "3 rows remain");
        let (rest, has_more) = r.take_batch(None).await.unwrap();
        assert_eq!(
            rest,
            vec![
                vec![serde_json::json!(3)],
                vec![serde_json::json!(4)],
                vec![serde_json::json!(5)],
            ],
            "the peeked row must be delivered, not dropped"
        );
        assert!(!has_more);

        // n == len: an exact drain must NOT report more, or the client loops
        // forever asking for rows that do not exist.
        let mut r = pending(5);
        let (batch, has_more) = r.take_batch(Some(5)).await.unwrap();
        assert_eq!(batch.len(), 5);
        assert!(!has_more);

        // Fetch-all (n absent / negative) drains everything.
        let mut r = pending(5);
        let (batch, has_more) = r.take_batch(None).await.unwrap();
        assert_eq!(batch.len(), 5);
        assert!(!has_more);

        // n == 0 consumes nothing but must still report more, else the
        // remaining rows become unreachable.
        let mut r = pending(5);
        let (batch, has_more) = r.take_batch(Some(0)).await.unwrap();
        assert!(batch.is_empty());
        assert!(has_more);
        let (rest, _) = r.take_batch(None).await.unwrap();
        assert_eq!(rest.len(), 5, "nothing was consumed by the zero-batch");

        // Empty result: no panic, nothing more.
        let mut r = pending(0);
        let (batch, has_more) = r.take_batch(Some(3)).await.unwrap();
        assert!(batch.is_empty());
        assert!(!has_more);
    }

    /// Bolt PULL {n} must deliver AT MOST n records. `n` absent/negative means
    /// "fetch all". Before this parse existed the whole `extra` map was
    /// discarded, so EVERY row was sent regardless of `n` — a protocol
    /// violation and unbounded client-side memory (t_4ce82a3e inc 7). These
    /// cases are exactly what the old `Pull { .. }` could not express.
    #[test]
    fn requested_batch_size_honors_the_protocol_n() {
        use crate::bolt::codec::PackValue;

        // Bounded batch.
        assert_eq!(
            requested_batch_size(&[("n".to_string(), PackValue::Int(10))]),
            Some(10)
        );
        // n = 0 is legal: an empty batch, has_more still decides continuation.
        assert_eq!(
            requested_batch_size(&[("n".to_string(), PackValue::Int(0))]),
            Some(0)
        );
        // -1 is the canonical "fetch all".
        assert_eq!(
            requested_batch_size(&[("n".to_string(), PackValue::Int(-1))]),
            None
        );
        // Any other negative also means fetch-all rather than panicking on the
        // `as usize` cast.
        assert_eq!(
            requested_batch_size(&[("n".to_string(), PackValue::Int(-99))]),
            None
        );
        // Absent -> fetch all (what every pre-existing client sends).
        assert_eq!(requested_batch_size(&[]), None);
        // Wrong type -> fetch all rather than failing the pull.
        assert_eq!(
            requested_batch_size(&[("n".to_string(), PackValue::String("10".into()))]),
            None
        );
        // Unrelated keys (qid etc.) are ignored.
        assert_eq!(
            requested_batch_size(&[
                ("qid".to_string(), PackValue::Int(1)),
                ("n".to_string(), PackValue::Int(3)),
            ]),
            Some(3)
        );
    }
    use super::*;

    #[test]
    fn bolt_config_default() {
        let config = BoltConfig::default();
        assert_eq!(
            config.bind_addr,
            "127.0.0.1:7687".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(config.max_message_size, 16 * 1024 * 1024);
        assert_eq!(config.max_connections, 256);
        assert!(!config.auth_disabled);
    }

    #[test]
    fn connection_state_initial() {
        let state = ConnectionState::new();
        assert!(!state.authenticated);
        assert!(state.keyspace.is_empty());
        assert!(state.pending_result.is_none());
        assert!(state.auth_context.is_none());
    }

    #[test]
    fn error_code_mapping() {
        assert_eq!(
            error_code(&GraphError::Timeout),
            "Neo.TransientError.Transaction.LockClientStopped"
        );
        assert_eq!(
            error_code(&GraphError::Validation("x".into())),
            "Neo.ClientError.Statement.SemanticError"
        );
        assert_eq!(
            error_code(&GraphError::PermissionDenied("x".into())),
            "Neo.ClientError.Security.Forbidden"
        );
        assert_eq!(
            error_code(&GraphError::Internal("x".into())),
            "Neo.DatabaseError.General.UnknownError"
        );
    }

    #[test]
    fn json_to_pack_value_primitives() {
        assert_eq!(json_to_pack_value(serde_json::Value::Null), PackValue::Null);
        assert_eq!(
            json_to_pack_value(serde_json::Value::Bool(true)),
            PackValue::Bool(true)
        );
        assert_eq!(
            json_to_pack_value(serde_json::json!(42)),
            PackValue::Int(42)
        );
        assert_eq!(
            json_to_pack_value(serde_json::json!(1.23)),
            PackValue::Float(1.23)
        );
        assert_eq!(
            json_to_pack_value(serde_json::json!("hello")),
            PackValue::String("hello".into())
        );
    }

    #[test]
    fn owned_bolt_string_moves_into_packstream_without_a_payload_copy() {
        let input = serde_json::Value::String("x".repeat(1024 * 1024));
        let (packed, bytes) =
            crate::allocation_test_support::allocated_bytes(|| json_to_pack_value(input));
        let PackValue::String(text) = packed else {
            panic!("expected PackStream string");
        };
        assert_eq!(text.len(), 1024 * 1024);
        assert_eq!(
            bytes, 0,
            "owned Bolt string conversion allocated {bytes} bytes"
        );
    }

    #[test]
    fn json_to_pack_value_compound() {
        let arr = serde_json::json!([1, "two", null]);
        let packed = json_to_pack_value(arr);
        match packed {
            PackValue::List(items) => {
                assert_eq!(items.len(), 3);
                assert_eq!(items[0], PackValue::Int(1));
                assert_eq!(items[1], PackValue::String("two".into()));
                assert_eq!(items[2], PackValue::Null);
            }
            _ => panic!("expected List"),
        }
    }

    #[test]
    fn find_string_field_found() {
        let map = vec![
            ("name".into(), PackValue::String("Alice".into())),
            ("age".into(), PackValue::Int(30)),
        ];
        assert_eq!(find_string_field(&map, "name"), Some("Alice".into()));
        assert_eq!(find_string_field(&map, "age"), None); // Not a string
        assert_eq!(find_string_field(&map, "missing"), None);
    }

    #[test]
    fn transaction_failure_carries_driver_error_fields() {
        let BoltMessage::Failure { metadata } = failure(
            "Neo.ClientError.Transaction.TransactionNotFound",
            "no open transaction",
        ) else {
            panic!("failure response")
        };
        assert_eq!(
            find_string_field(&metadata, "code"),
            find_string_field(&metadata, "neo4j_code")
        );
        assert_eq!(
            find_string_field(&metadata, "message").as_deref(),
            Some("no open transaction")
        );
    }
}

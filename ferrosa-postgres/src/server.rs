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

//! Tokio TCP front-end that drives the sans-IO [`Connection`] over a socket.
//!
//! This is the thin I/O wrapper: read bytes → `Connection::on_bytes` → write
//! bytes through the handshake, then a post-auth **query loop** that frames
//! simple queries and runs them against the relational engine over live storage.
//! All protocol logic lives in the sans-IO layers (`connection`, `codec`,
//! `query`), so this module stays small and is exercised end-to-end by a real
//! driver in the integration tests.

use std::sync::Arc;

use base64::{engine::general_purpose::STANDARD_NO_PAD, Engine as _};
use bytes::BytesMut;
use ferrosa_schema::Schema;
use ferrosa_storage::StorageEngine;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::authz;
use crate::codec::{self, CodecError};
use crate::connection::{ConnError, Connection, TlsPolicy};
use crate::extended::{self, PortalRun, PreparedKind, Session};
use crate::handshake::{HandshakeError, VerifierStore};
use crate::messages::{BackendMessage, FrontendMessage};
use crate::mvcc::{MvccCommitError, MvccManager};
use crate::query::{self, ReplySink};
use crate::result_stream::{PumpEnd, ResultStream};
use crate::AccordAccess;

/// Shared context for the post-auth query phase: the storage engine and schema
/// to resolve and scan tables, plus the default schema (Postgres `search_path`
/// head) bare table names resolve under.
pub struct QueryContext {
    pub engine: Arc<StorageEngine>,
    pub schema: Arc<Schema>,
    pub default_schema: String,
    /// PostgreSQL-owned snapshot and serializability state. CQL transactions
    /// continue to use Accord through the CQL session path.
    pub mvcc: Arc<MvccManager>,
    /// Distributed commit coordination for PostgreSQL transactions. PostgreSQL
    /// owns snapshot/version validation; Accord supplies the cluster commit
    /// order and atomic write apply. CQL's transaction path is unchanged.
    ///
    /// The committer is resolved **per statement** (see
    /// [`AccordAccess::committer`]) rather than captured here, because this
    /// listener is built before the node has formed a cluster.
    pub accord: AccordAccess,
    /// Schema-change path for PostgreSQL DDL (`CREATE TABLE`). `None` means the
    /// front-end has no DDL authority (unit-test contexts): DDL is then refused
    /// with `0A000` rather than reported as done.
    pub ddl: Option<Arc<dyn crate::ddl::DdlExecutor>>,
    /// Tunable jsonb ingest limits (D14b), resolved once at startup by the
    /// binary from `[jsonb]` / env and passed in here. There is no default:
    /// every constructor must supply the resolved value. They gate INSERT and
    /// UPDATE input only; reads use the codec's fixed hard ceilings.
    pub jsonb_limits: ferrosa_jsonb::Limits,
    /// Node-wide accounting and limits for portals suspended by `max_rows`:
    /// per connection, per node, and an idle timeout. Shared by every
    /// connection on this listener.
    pub portals: Arc<crate::SuspendedPortals>,
    /// The cluster range-read path a `SELECT` consults so it reads the ring
    /// rather than only this node's local `TableStore`. Resolved **per
    /// statement** (see [`crate::ClusterRead::reader`]), for the same reason the
    /// committer is: this listener is built before the node has formed a
    /// cluster. `ClusterRead::disabled()` keeps the local-only path for
    /// standalone nodes and unit tests, where local storage IS complete.
    pub cluster_read: crate::ClusterRead,
    /// Node-wide procedural state (D13): the LISTEN/NOTIFY hub shared by every session.
    pub procedural: Arc<crate::procedural::Procedural>,
}

/// An unpredictable, printable SCRAM server nonce (base64, so no comma — the one
/// character RFC 5802 forbids in a nonce).
///
/// The bytes come straight from the OS source through `getrandom`, not through
/// `rand`'s thread RNG: a nonce needs nothing more, and `rand`'s RNG and
/// distribution traits are a large surface for the Lean extraction to carry.
/// An OS source that cannot produce entropy is unrecoverable for
/// authentication, so it panics loudly here, as `rand::rng()` did.
fn random_server_nonce() -> String {
    let mut bytes = [0u8; 18];
    getrandom::fill(&mut bytes)
        .unwrap_or_else(|e| panic!("OS random source failed while generating a SCRAM nonce: {e}"));
    STANDARD_NO_PAD.encode(bytes)
}

/// Operator-facing text for the unowned-node posture: a node with no role that
/// can authenticate refuses every login with this message (ADR-024). Defined
/// once in `ferrosa-schema` so this listener, Bolt and the startup logs cannot
/// drift apart.
pub use ferrosa_schema::auth::bootstrap::NO_ROLES_REFUSAL;

/// SQLSTATE to report for a fatal connection error (fail loud to the client).
fn sqlstate(err: &ConnError) -> &'static str {
    match err {
        ConnError::Handshake(HandshakeError::Scram(_))
        | ConnError::Handshake(HandshakeError::UnknownRole) => "28P01", // invalid_password
        // Includes `NoRolesConfigured`: the node refuses every login because it
        // has no role at all. That is an authorization-configuration failure
        // (28000), not a wrong password (28P01).
        ConnError::Handshake(_) | ConnError::TlsRequired => "28000", // invalid_authorization
        ConnError::Codec(_) | ConnError::Unexpected(_) => "08P01",   // protocol_violation
    }
}

/// Operator-facing text for a fatal connection error. Refusals name their
/// reason so a client log says why the connection was closed.
fn fatal_message(err: &ConnError) -> String {
    match err {
        ConnError::Handshake(HandshakeError::NoRolesConfigured) => NO_ROLES_REFUSAL.to_string(),
        ConnError::Handshake(HandshakeError::Throttled(reason)) => {
            format!("login throttled for this role (failed-login limiter): {reason}")
        }
        ConnError::Handshake(HandshakeError::LoginRefused(reason)) => {
            format!("login refused: {reason}")
        }
        ConnError::TlsRequired => "TLS is required: this server refuses unencrypted \
             connections ([postgres] require_tls = true); connect with sslmode=require"
            .to_string(),
        other => format!("{other:?}"),
    }
}

/// TLS for the PostgreSQL listener: an acceptor when a certificate is
/// configured, and whether a client must negotiate TLS before its
/// StartupMessage.
///
/// Built through `ferrosa_net::tls`, the same machinery (and the single crypto
/// provider) the CQL and internode listeners use.
#[derive(Clone)]
pub struct PgTls {
    acceptor: Option<tokio_rustls::TlsAcceptor>,
    require: bool,
}

impl PgTls {
    /// Plaintext listener: `SSLRequest` is declined with `N`.
    pub fn plaintext() -> Self {
        Self {
            acceptor: None,
            require: false,
        }
    }

    /// Build from `[postgres] tls_cert` / `tls_key` / `require_tls`.
    ///
    /// `require` without a certificate, or only one of cert/key, is an error —
    /// never a silent fall back to plaintext.
    pub fn from_pem(
        cert_path: Option<&str>,
        key_path: Option<&str>,
        require: bool,
    ) -> Result<Self, String> {
        let config =
            ferrosa_net::tls::optional_server_config("postgres", cert_path, key_path, require, &[])
                .map_err(|e| e.to_string())?;
        Ok(Self {
            acceptor: config.map(tokio_rustls::TlsAcceptor::from),
            require,
        })
    }

    /// Whether TLS is offered to clients (a certificate is configured).
    pub fn offers_tls(&self) -> bool {
        self.acceptor.is_some()
    }

    /// Whether clients must negotiate TLS.
    pub fn requires_tls(&self) -> bool {
        self.require
    }

    fn policy(&self) -> TlsPolicy {
        TlsPolicy {
            offer: self.acceptor.is_some(),
            require: self.require,
        }
    }
}

/// How the startup phase ended.
enum StartupOutcome {
    /// Authenticated; the session is at `ReadyForQuery`.
    Ready,
    /// `S` was sent; the caller must run the TLS handshake.
    TlsUpgrade,
    /// The client left or a fatal error was already reported to it.
    Closed,
}

/// Upper bound on the server-side TLS handshake, as for CQL.
const TLS_HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Drive `conn` over `stream` through startup (+ SCRAM) until it is ready,
/// asks for a TLS upgrade, or closes.
async fn drive_startup<St, S>(
    stream: &mut St,
    conn: &mut Connection<'_, S>,
    buf: &mut [u8],
) -> std::io::Result<StartupOutcome>
where
    St: AsyncRead + AsyncWrite + Unpin,
    S: VerifierStore,
{
    loop {
        let n = stream.read(buf).await?;
        if n == 0 {
            return Ok(StartupOutcome::Closed); // client closed before authenticating
        }
        match conn.on_bytes(&buf[..n]) {
            Ok(out) => {
                if !out.is_empty() {
                    stream.write_all(&out).await?;
                }
                if conn.is_closed() {
                    return Ok(StartupOutcome::Closed);
                }
                if conn.tls_upgrade_pending() {
                    return Ok(StartupOutcome::TlsUpgrade);
                }
                if conn.is_ready() {
                    return Ok(StartupOutcome::Ready);
                }
            }
            Err(e) => {
                tracing::info!(error = ?e, "PostgreSQL connection refused during startup");
                if let Err(write_error) =
                    write_fatal(stream, sqlstate(&e), &fatal_message(&e)).await
                {
                    tracing::debug!(%write_error, "could not send PostgreSQL startup error response");
                }
                return Ok(StartupOutcome::Closed);
            }
        }
    }
}

/// Encode and write one fatal `ErrorResponse`, then return.
async fn write_fatal<St>(stream: &mut St, code: &str, message: &str) -> std::io::Result<()>
where
    St: AsyncWrite + Unpin,
{
    let mut eb = BytesMut::new();
    BackendMessage::ErrorResponse {
        fields: vec![
            (b'S', "FATAL".to_string()),
            (b'C', code.to_string()),
            (b'M', message.to_string()),
        ],
    }
    .encode(&mut eb);
    stream.write_all(&eb).await
}

/// Drive one connection to completion over `stream`: the SCRAM handshake to
/// `ReadyForQuery`, then the post-auth query loop. Returns on clean close, EOF,
/// or after sending a fatal `ErrorResponse`.
pub async fn handle_connection<St, S>(
    mut stream: St,
    store: Arc<S>,
    ctx: Arc<QueryContext>,
    tls: &PgTls,
) -> std::io::Result<()>
where
    St: AsyncRead + AsyncWrite + Unpin,
    S: VerifierStore,
{
    let mut conn = Connection::new(&*store, random_server_nonce(), tls.policy());
    let mut buf = [0u8; 8192];

    // ── Phase 1: startup (+ optional TLS upgrade) + SCRAM until ReadyForQuery ─
    match drive_startup(&mut stream, &mut conn, &mut buf).await? {
        StartupOutcome::Closed => Ok(()),
        StartupOutcome::Ready => serve_authenticated(stream, conn, &ctx, &mut buf).await,
        StartupOutcome::TlsUpgrade => {
            let Some(acceptor) = &tls.acceptor else {
                // The policy only offers TLS when an acceptor exists, so this
                // is a wiring bug, not a client error.
                return Err(std::io::Error::other(
                    "PostgreSQL connection asked for a TLS upgrade with no acceptor configured",
                ));
            };
            let mut tls_stream =
                match tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                    Ok(Ok(tls_stream)) => tls_stream,
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "PostgreSQL TLS handshake failed");
                        return Ok(());
                    }
                    Err(_) => {
                        tracing::warn!("PostgreSQL TLS handshake timed out");
                        return Ok(());
                    }
                };
            if let Err(error) = conn.on_tls_established() {
                return Err(std::io::Error::other(format!(
                    "PostgreSQL TLS state machine out of step: {error:?}"
                )));
            }
            match drive_startup(&mut tls_stream, &mut conn, &mut buf).await? {
                StartupOutcome::Closed => Ok(()),
                StartupOutcome::Ready => {
                    serve_authenticated(tls_stream, conn, &ctx, &mut buf).await
                }
                // The connection refuses a second SSLRequest itself, so a
                // second upgrade request cannot get here.
                StartupOutcome::TlsUpgrade => Err(std::io::Error::other(
                    "PostgreSQL connection asked for a second TLS upgrade",
                )),
            }
        }
    }
}

/// Phase 2: the post-auth query loop, run as the authenticated role.
async fn serve_authenticated<St, S>(
    mut stream: St,
    mut conn: Connection<'_, S>,
    ctx: &QueryContext,
    buf: &mut [u8],
) -> std::io::Result<()>
where
    St: AsyncRead + AsyncWrite + Unpin,
    S: VerifierStore,
{
    let Some(auth) = conn.auth_context().cloned() else {
        // Ready without an authenticated role would run queries unauthorized.
        return Err(std::io::Error::other(
            "PostgreSQL session reached ReadyForQuery without an authenticated role",
        ));
    };
    // Seed the frame buffer with any bytes the client pipelined in the same
    // segment as the SASL final response (so a pipelined first query is not lost).
    let mut frames = conn.take_inbuf();
    let mut session = Session::new(auth);
    session.settings = crate::settings::Settings::new(conn.application_name);
    query_loop(&mut stream, &mut frames, ctx, session, buf).await
}

enum Request {
    Bound,
    Message(FrontendMessage),
}

// Decode Bind inline while its frame is alive. Parse malformed frames even
// during error recovery, but suppress portal changes and replies until Sync.
fn next_request(
    frames: &mut BytesMut,
    session: &mut Session,
    out: &mut BytesMut,
    limits: &ferrosa_jsonb::Limits,
) -> Result<Option<Request>, CodecError> {
    let Some((tag, mut frame)) = codec::take_frame(frames)? else {
        return Ok(None);
    };
    if tag != b'B' {
        return Ok(codec::parse_frame(tag, frame)?.map(Request::Message));
    }
    let bind = codec::bind_view(&mut frame)?;
    if !session.is_error_pending() {
        session
            .bind_values(
                bind.portal,
                bind.stmt_name,
                &bind.param_formats,
                &bind.param_values,
                bind.result_formats,
                limits,
            )
            .encode(out);
    }
    Ok(Some(Request::Bound))
}

/// Frame and serve queries — both the **simple** (`Q`) and **extended**
/// (`Parse`/`Bind`/`Describe`/`Execute`/`Sync`/`Close`) protocols — until the
/// client terminates or the socket closes. `frames` is seeded with any
/// already-buffered post-auth bytes. A per-connection [`Session`] holds the
/// prepared statements and portals; an error mid-extended-sequence sets a skip
/// flag so subsequent messages are ignored until `Sync`.
async fn query_loop<St>(
    stream: &mut St,
    frames: &mut BytesMut,
    ctx: &QueryContext,
    mut session: Session,
    read_buf: &mut [u8],
) -> std::io::Result<()>
where
    St: AsyncRead + AsyncWrite + Unpin,
{
    let mut output = BytesMut::with_capacity(RESPONSE_BUFFER_BYTES);
    let idle_timeout = ctx.portals.limits().idle_timeout;
    loop {
        if session.is_advisory_fenced() {
            return terminate_fenced(stream, &mut output).await;
        }
        match next_request(frames, &mut session, &mut output, &ctx.jsonb_limits) {
            Ok(Some(Request::Bound)) => {
                if output.len() >= RESPONSE_BUFFER_BYTES {
                    flush_output(stream, &mut output).await?;
                }
            }
            Ok(Some(Request::Message(msg))) => {
                // `COPY ... FROM STDIN` is the one statement that cannot be answered in a single
                // step: the client sends the payload only AFTER `CopyInResponse`. So it is driven
                // here, where the frame buffer, the stream and the read buffer are in scope,
                // rather than from `handle_frontend`.
                if let FrontendMessage::Query(sql) = &msg {
                    // A leading `COPY` is the ONLY shape that can need this path, and the check is
                    // a byte compare rather than a parse: every ordinary statement must not pay for
                    // a second parse here (`execute_simple_to` parses it once, below).
                    let head = sql.trim_start();
                    if !session.is_error_pending()
                        && head.len() >= 4
                        && head.as_bytes()[..4].eq_ignore_ascii_case(b"copy")
                    {
                        if let Ok(ferrosa_sql::Statement::CopyFromStdin(copy)) =
                            ferrosa_sql::parse_statement(sql)
                        {
                            flush_output(stream, &mut output).await?;
                            crate::copy_stdin::drive(
                                stream,
                                frames,
                                read_buf,
                                ctx,
                                &mut session,
                                &copy,
                            )
                            .await?;
                            continue;
                        }
                    }
                }
                // The extended-protocol form: `Execute` of a portal bound to a prepared
                // `COPY ... FROM STDIN` (what a driver's `copy_in` sends).
                if let FrontendMessage::Execute { portal, .. } = &msg {
                    if !session.is_error_pending() {
                        if let Some(copy) = session.portal_copy(portal) {
                            flush_output(stream, &mut output).await?;
                            session.start_statement();
                            crate::copy_stdin::drive_extended(
                                stream,
                                frames,
                                read_buf,
                                ctx,
                                &mut session,
                                &copy,
                            )
                            .await?;
                            continue;
                        }
                    }
                }
                let flush = matches!(&msg, FrontendMessage::Query(_) | FrontendMessage::Sync)
                    || matches!(&msg, FrontendMessage::Unknown { tag: b'H', body } if body.is_empty());
                // An `Execute` whose `Sync` is already buffered is a one-statement
                // implicit transaction, which may be re-executed (`autocommit_retry`).
                let sync_follows = sync_is_next(frames);
                if handle_frontend_buffered(
                    stream,
                    ctx,
                    &mut session,
                    msg,
                    &mut output,
                    sync_follows,
                )
                .await?
                {
                    return Ok(()); // Terminate
                }
                if flush || output.len() >= RESPONSE_BUFFER_BYTES {
                    flush_output(stream, &mut output).await?;
                }
            }
            Ok(None) => {
                // Need more bytes for a complete frame. A client that sends
                // nothing must not keep its suspended portals forever, so the
                // wait ends early when the longest-idle one expires.
                let portal_deadline = session.next_expiry(idle_timeout);
                let lifetime = session.idle_transaction_lifetime();
                // D13: an idle session receives committed notifications as they arrive.
                // PostgreSQL delivers only outside a transaction block.
                let deliver = session.txn_status() == crate::messages::TransactionStatus::Idle;
                if deliver && deliver_notifications(&mut session, &mut output) {
                    flush_output(stream, &mut output).await?;
                }
                let fence = session.advisory_fence();
                let n = tokio::select! {
                    biased;
                    () = wait_fenced(fence) => {
                        return terminate_fenced(stream, &mut output).await;
                    }
                    note = async {
                        match session.listener_mut() {
                            Some(listener) if deliver => listener.next().await,
                            _ => std::future::pending().await,
                        }
                    } => {
                        if let Some(note) = note {
                            note.to_message().encode(&mut output);
                            deliver_notifications(&mut session, &mut output);
                            flush_output(stream, &mut output).await?;
                        }
                        continue;
                    }
                    () = async {
                        match lifetime {
                            Some(lifetime) => lifetime.until_expired().await,
                            None => std::future::pending().await,
                        }
                    } => {
                        session.expire_idle_transaction();
                        continue;
                    }
                    () = async {
                        match portal_deadline {
                            Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                            None => std::future::pending().await,
                        }
                    } => {
                        let closed = session.expire_idle(std::time::Instant::now(), idle_timeout);
                        ctx.portals.record_expiries(closed);
                        continue;
                    }
                    read = stream.read(read_buf) => read?,
                };
                if n == 0 {
                    return Ok(()); // EOF: client closed
                }
                frames.extend_from_slice(&read_buf[..n]);
            }
            Err(e) => {
                // Fail loud on a protocol violation, then close.
                flush_output(stream, &mut output).await?;
                if let Err(write_error) =
                    write_fatal(stream, codec_sqlstate(&e), &e.to_string()).await
                {
                    tracing::debug!(%write_error, "could not send PostgreSQL protocol error response");
                }
                return Ok(());
            }
        }
    }
}

/// Resolves when `fence` turns `true`; never without one. A closed channel means the
/// node is gone, which is not a fence.
async fn wait_fenced(fence: Option<tokio::sync::watch::Receiver<bool>>) {
    if let Some(mut fence) = fence {
        if fence.wait_for(|f| *f).await.is_ok() {
            return;
        }
    }
    std::future::pending::<()>().await;
}

/// The session's cluster advisory node fenced: its locks may now be taken by another
/// node, so the connection is closed (`57P01`) rather than left running unaware.
async fn terminate_fenced<St>(stream: &mut St, output: &mut BytesMut) -> std::io::Result<()>
where
    St: AsyncRead + AsyncWrite + Unpin,
{
    flush_output(stream, output).await?;
    let error = crate::advisory::AdvisoryError::Fenced;
    if let Err(write_error) = write_fatal(stream, error.sqlstate(), &error.message()).await {
        tracing::debug!(%write_error, "could not send the advisory fence termination");
    }
    Ok(())
}

/// The most notifications encoded per wake-up before the output is flushed.
const NOTIFICATION_BATCH: usize = 256;

/// Encode the session's queued notifications (at most [`NOTIFICATION_BATCH`]); `true` when any
/// were encoded.
fn deliver_notifications(session: &mut Session, output: &mut BytesMut) -> bool {
    let Some(listener) = session.listener_mut() else {
        return false;
    };
    let mut any = false;
    for _ in 0..NOTIFICATION_BATCH {
        let Some(note) = listener.try_next() else {
            break;
        };
        note.to_message().encode(output);
        any = true;
    }
    any
}

/// Handle one framed frontend message. Returns `Ok(true)` when the client asked
/// to terminate. Encodes any backend replies and writes them to `stream`.
///
/// Extended-protocol error skipping: while `session.is_error_pending()`, every
/// message except `Sync` is ignored (Postgres semantics — the backend discards
/// messages until the next Sync after an error).
async fn handle_frontend_buffered<St>(
    stream: &mut St,
    ctx: &QueryContext,
    session: &mut Session,
    msg: FrontendMessage,
    out: &mut BytesMut,
    sync_follows: bool,
) -> std::io::Result<bool>
where
    St: AsyncRead + AsyncWrite + Unpin,
{
    // While an error is pending, skip everything until Sync (which re-readies).
    if session.is_error_pending() && !matches!(msg, FrontendMessage::Sync) {
        return Ok(false);
    }

    match msg {
        FrontendMessage::Query(sql) => {
            let msgs = execute_query_message(
                ctx,
                session,
                &sql,
                &mut SocketSink {
                    stream: &mut *stream,
                    output: out,
                },
            )
            .await?;
            for m in &msgs {
                m.encode(out);
            }
            BackendMessage::ReadyForQuery(session.txn_status()).encode(out);
        }
        FrontendMessage::Parse {
            stmt_name,
            query,
            param_types,
        } => {
            session.on_parse(stmt_name, &query, param_types).encode(out);
        }
        FrontendMessage::Bind {
            portal,
            stmt_name,
            param_formats,
            param_values,
            result_formats,
        } => {
            session
                .on_bind(
                    portal,
                    stmt_name,
                    &param_formats,
                    &param_values,
                    result_formats,
                    &ctx.jsonb_limits,
                )
                .encode(out);
        }
        FrontendMessage::Describe { kind, name } => {
            for m in describe(ctx, session, kind, &name).await {
                m.encode(out);
            }
        }
        FrontendMessage::Execute { portal, max_rows } => {
            // A pipeline is one implicit transaction until Sync, including on
            // a standalone node. Do not commit each Execute independently.
            session.start_statement();
            // ... unless the pipeline IS this one Execute: its Sync is already
            // buffered and no transaction is open. Then it commits here, and is
            // re-executed if that commit loses a serialization race.
            if sync_follows
                && !session.in_txn()
                && !session.in_failed_txn()
                && portal_writes_rows(session, &portal)
            {
                for m in execute_portal_autocommit(ctx, session, &portal, max_rows).await? {
                    m.encode(out);
                }
                return Ok(false);
            }
            if !session.in_txn() && !session.in_failed_txn() {
                if let Err(error) = begin_implicit_transaction(ctx, session).await {
                    session.fail(error).encode(out);
                    return Ok(false);
                }
                session.mark_extended_implicit();
            }
            let tail = execute_portal_to(
                ctx,
                session,
                &portal,
                max_rows,
                &mut SocketSink {
                    stream: &mut *stream,
                    output: out,
                },
            )
            .await?;
            for m in &tail {
                m.encode(out);
            }
        }
        FrontendMessage::Close { kind, name } => {
            session.on_close(kind, &name).encode(out);
        }
        FrontendMessage::Sync => {
            finish_extended_pipeline(ctx, session, out).await;
        }
        FrontendMessage::Terminate => return Ok(true),
        // COPY data with no COPY in progress. The wire layer understands these frames so a COPY
        // can be implemented, but the server does not open one yet — so any of them arriving here
        // means the client and we disagree about what is in flight. That is reported rather than
        // ignored: swallowing the payload would let a client's data be reinterpreted as SQL.
        FrontendMessage::CopyData { .. }
        | FrontendMessage::CopyDone
        | FrontendMessage::CopyFail { .. } => {
            crate::query::error_response("08P01", "COPY data received outside a COPY operation")
                .encode(out);
        }
        // SASL after auth, or any other unexpected message: ignore.
        FrontendMessage::SaslResponse { .. } | FrontendMessage::Unknown { .. } => {}
    }

    Ok(false)
}

#[cfg(test)]
async fn handle_frontend<St: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut St,
    ctx: &QueryContext,
    session: &mut Session,
    msg: FrontendMessage,
) -> std::io::Result<bool> {
    let mut output = BytesMut::with_capacity(RESPONSE_BUFFER_BYTES);
    let end = handle_frontend_buffered(stream, ctx, session, msg, &mut output, false).await?;
    flush_output(stream, &mut output).await?;
    Ok(end)
}

/// Whether the next buffered frontend frame is a complete `Sync` (`'S'`, length 4).
fn sync_is_next(frames: &BytesMut) -> bool {
    frames.len() >= 5 && frames[0] == b'S' && frames[1..5] == [0, 0, 0, 4]
}

/// Whether `portal` is bound to a statement that writes rows (and so may be
/// re-executed as an autocommit statement); a `SELECT` streams and never is.
fn portal_writes_rows(session: &Session, portal: &str) -> bool {
    session
        .portal(portal)
        .and_then(|portal| session.statement(&portal.stmt_name))
        .is_some_and(|stmt| {
            matches!(
                &stmt.parsed,
                PreparedKind::Insert(_)
                    | PreparedKind::Update(_)
                    | PreparedKind::Delete(_)
                    | PreparedKind::Dml(_)
            )
        })
}

/// Run a one-Execute pipeline's row-writing portal as its own implicit transaction and
/// commit it before replying, re-executing it on a fresh snapshot while the commit loses
/// a serialization race ([`crate::autocommit_retry`]). Only the committed attempt's
/// replies are returned. The following `Sync` finds no open transaction and only
/// re-readies. A final failure leaves the error pending until that `Sync`.
async fn execute_portal_autocommit(
    ctx: &QueryContext,
    session: &mut Session,
    portal: &str,
    max_rows: i32,
) -> std::io::Result<Vec<BackendMessage>> {
    let mut retry = crate::autocommit_retry::AutocommitRetry::new();
    loop {
        debug_assert!(
            !session.in_txn(),
            "each attempt is a fresh implicit transaction"
        );
        if let Err(error) = begin_implicit_transaction(ctx, session).await {
            return Ok(vec![session.fail(error)]);
        }
        session.mark_extended_implicit();
        let mut held: Vec<BackendMessage> = Vec::new();
        let tail = execute_portal_to(ctx, session, portal, max_rows, &mut held).await?;
        held.extend(tail);
        if held
            .iter()
            .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
        {
            // Only buffered writes exist yet: a lost race is discarded and re-run.
            // Any other failure stays pending, and Sync ends the transaction.
            if retry.should_retry(&held, &format!("extended portal {portal:?}")) {
                session.discard_failed_attempt();
                retry.backoff().await;
                continue;
            }
            return Ok(held);
        }
        let commit = commit_txn(ctx, session).await;
        match commit.first() {
            Some(BackendMessage::CommandComplete { tag }) if tag == "COMMIT" => {
                retry.committed();
                return Ok(held);
            }
            Some(BackendMessage::ErrorResponse { .. }) => {
                if !retry.should_retry(&commit, &format!("extended portal {portal:?}")) {
                    session.mark_error();
                    return Ok(commit);
                }
                retry.backoff().await;
            }
            _ => {
                session.mark_error();
                return Ok(vec![query::error_response(
                    "58000",
                    "implicit PostgreSQL transaction did not commit",
                )]);
            }
        }
    }
}

/// Finish the implicit extended-protocol group before ReadyForQuery.
/// Explicit BEGIN blocks retain their caller-controlled commit boundary.
async fn finish_extended_pipeline(ctx: &QueryContext, session: &mut Session, out: &mut BytesMut) {
    if session.is_extended_implicit() {
        if session.is_error_pending() || session.in_failed_txn() {
            session.end_txn();
        } else {
            for message in commit_txn(ctx, session).await {
                // Sync has no COMMIT command tag; commit errors precede
                // ReadyForQuery, exactly as the wire protocol requires.
                if matches!(
                    message,
                    BackendMessage::ErrorResponse { .. } | BackendMessage::ParameterStatus { .. }
                ) {
                    message.encode(out);
                }
            }
        }
    }
    session.on_sync();
    BackendMessage::ReadyForQuery(session.txn_status()).encode(out);
}

/// A cluster member cannot silently fall back to local MVCC while the
/// Accord write path is unavailable. Keep a single decision per boundary.
fn transaction_committer(
    ctx: &QueryContext,
) -> Result<Option<Arc<dyn ferrosa_storage::accord::TransactionCommitter>>, BackendMessage> {
    let committer = ctx.accord.committer();
    if committer.is_none()
        && matches!(
            ctx.schema.deployment_mode(),
            ferrosa_common::deployment_mode::DeploymentMode::Cluster
                | ferrosa_common::deployment_mode::DeploymentMode::DegradedCluster
                | ferrosa_common::deployment_mode::DeploymentMode::Forming
        )
    {
        return Err(query::error_response(
            "40001",
            "cluster transaction requires Accord",
        ));
    }
    Ok(committer)
}

pub(crate) async fn begin_implicit_transaction(
    ctx: &QueryContext,
    session: &mut Session,
) -> Result<(), BackendMessage> {
    // Per statement: this node may have become a cluster (or lost its write
    // path) since the listener was built.
    let Some(committer) = transaction_committer(ctx)? else {
        session.begin_txn(
            Some(ferrosa_sql::IsolationLevel::ReadCommitted),
            ctx.mvcc.snapshot(),
        );
        session.txn_writes_mut().read_committed = true;
        session.mark_implicit_txn();
        return Ok(());
    };
    // Held across the barrier: keeps the history its snapshot will need
    // (`MvccManager::reserve_cluster_snapshot_floor`).
    let floor = ctx.mvcc.reserve_cluster_snapshot_floor();
    let cluster_ts = committer
        .begin_postgres_snapshot(&ctx.default_schema)
        .await
        .map_err(|error| {
            query::error_response(
                "58000",
                &format!("could not establish PostgreSQL transaction snapshot: {error}"),
            )
        })?;
    session.begin_txn(
        Some(ferrosa_sql::IsolationLevel::Serializable),
        ctx.mvcc.snapshot_with_cluster_ts(cluster_ts),
    );
    drop(floor);
    session.mark_implicit_txn();
    Ok(())
}

/// Flush at protocol boundaries and in bounded chunks during streaming.
const RESPONSE_BUFFER_BYTES: usize = 8192;

async fn flush_output<St: AsyncWrite + Unpin>(
    stream: &mut St,
    output: &mut BytesMut,
) -> std::io::Result<()> {
    if !output.is_empty() {
        stream.write_all(output).await?;
        output.clear();
    }
    Ok(())
}

/// Encodes directly into a reusable connection buffer; never gathers a result.
struct SocketSink<'a, St> {
    stream: &'a mut St,
    output: &'a mut BytesMut,
}

impl<St: AsyncWrite + Unpin> ReplySink for SocketSink<'_, St> {
    async fn send(&mut self, messages: Vec<BackendMessage>) -> std::io::Result<()> {
        for message in &messages {
            message.encode(self.output);
            if self.output.len() >= RESPONSE_BUFFER_BYTES {
                flush_output(self.stream, self.output).await?;
            }
        }
        Ok(())
    }

    async fn send_rows<I: Iterator<Item = ferrosa_sql::Row>>(
        &mut self,
        rows: I,
        types: &[ferrosa_sql::ColumnType],
        formats: &[i16],
    ) -> std::io::Result<(usize, Option<BackendMessage>)> {
        let mut count = 0;
        for row in rows {
            let result = query::encode_data_row_into(&row, types, formats, self.output);
            drop(row);
            if let Err(error) = result {
                return Ok((count, Some(query::encode_error_response(&error))));
            }
            count += 1;
            if self.output.len() >= RESPONSE_BUFFER_BYTES {
                flush_output(self.stream, self.output).await?;
            }
        }
        Ok((count, None))
    }
}

/// Drop-safe statement execution: a cancelled future cannot leave buffered
/// effects or writer ownership in a reusable session.
struct StatementScope<'a> {
    session: &'a mut Session,
    explicit: bool,
    extended: bool,
    finished: bool,
}
impl<'a> StatementScope<'a> {
    fn new(session: &'a mut Session, extended: bool) -> Self {
        let explicit = session.in_txn() && !session.is_extended_implicit();
        Self {
            session,
            explicit,
            extended,
            finished: false,
        }
    }
}
impl Drop for StatementScope<'_> {
    fn drop(&mut self) {
        if !self.finished {
            if self.explicit {
                self.session.mark_txn_failed();
            } else {
                self.session.end_txn();
            }
            if self.extended {
                self.session.mark_error();
            }
        }
    }
}

/// Treat standalone data statements as implicit transactions: local writer
/// ownership on Direct nodes, and Accord ordering in cluster mode.
///
/// A `SELECT`'s rows are written to `out` as they are produced; the returned
/// A simple `Query` message: one statement, or several separated by `;`.
///
/// Several statements outside a transaction block run in ONE implicit transaction,
/// as PostgreSQL runs them: an error rolls back the statements before it and the
/// rest do not run. A message that itself holds transaction control (`BEGIN`,
/// `COMMIT`, ...) runs its statements in order instead, stopping at the first error.
async fn execute_query_message<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    sql: &str,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    let pieces = crate::simple_split::split_statements(sql);
    if pieces.len() <= 1 {
        return execute_simple_to(ctx, session, sql, out).await;
    }
    let implicit = !session.in_txn()
        && !session.in_failed_txn()
        && !pieces.iter().any(|p| is_transaction_control(p));
    if implicit {
        if let Err(error) = begin_implicit_transaction(ctx, session).await {
            return Ok(vec![error]);
        }
    }
    let mut messages = Vec::new();
    for piece in pieces {
        let reply = execute_simple_to(ctx, session, piece, out).await?;
        let failed = reply
            .iter()
            .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }));
        messages.extend(reply);
        if failed {
            if implicit {
                session.end_txn();
            }
            return Ok(messages);
        }
    }
    if implicit {
        let commit = commit_txn(ctx, session).await;
        messages.extend(commit.into_iter().filter(|message| {
            matches!(
                message,
                BackendMessage::ErrorResponse { .. } | BackendMessage::ParameterStatus { .. }
            )
        }));
    }
    Ok(messages)
}

/// Whether a statement starts or ends a transaction block.
fn is_transaction_control(statement: &str) -> bool {
    let word = statement
        .split(|c: char| c.is_whitespace() || c == ';')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    matches!(
        word.as_str(),
        "BEGIN"
            | "START"
            | "COMMIT"
            | "END"
            | "ROLLBACK"
            | "ABORT"
            | "SAVEPOINT"
            | "RELEASE"
            | "PREPARE"
    )
}

/// messages are the tail still to send (its `CommandComplete`, or the
/// `ErrorResponse` that ended it).
///
/// `pub(crate)` so the `COPY ... FROM STDIN` tests can drive `BEGIN`/`COMMIT`
/// through the SAME transaction path a connection uses, rather than
/// re-implementing it: a COPY's transactionality is only proven by committing
/// and rolling back through this seam.
pub(crate) async fn execute_simple_to<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    sql: &str,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    let mut scope = StatementScope::new(session, false);
    let result = execute_simple_scoped(ctx, scope.session, sql, out).await;
    scope.finished = result.is_ok();
    result
}

async fn execute_simple_scoped<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    sql: &str,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    session.start_statement();
    let parsed = crate::catalog::parse_pg(sql);
    let is_data_statement = matches!(
        parsed,
        Ok(ferrosa_sql::Statement::Select(_)
            | ferrosa_sql::Statement::Insert(_)
            | ferrosa_sql::Statement::Update(_)
            | ferrosa_sql::Statement::Delete(_)
            | ferrosa_sql::Statement::Dml(_)
            // TRUNCATE is a replicated WRITE too. It MUST take this path, or an
            // autocommit TRUNCATE would bypass Accord entirely and write to LOCAL
            // storage only — a scope hole worse than the reserved key's RF subset.
            // Wrapping it in an implicit transaction routes the tombstone through
            // the cluster commit (and, there, to every serving node at CL=ALL).
            | ferrosa_sql::Statement::Truncate(_))
    );
    if session.in_txn() || session.in_failed_txn() || !is_data_statement {
        return execute_simple_inner(ctx, session, sql, parsed, false, out).await;
    }
    // A row-writing statement is re-executed when its commit loses a serialization
    // race (`autocommit_retry`); its replies are held until the attempt that commits.
    // A SELECT streams to the client and is never re-executed.
    let rewritable = matches!(
        parsed,
        Ok(ferrosa_sql::Statement::Insert(_)
            | ferrosa_sql::Statement::Update(_)
            | ferrosa_sql::Statement::Delete(_)
            | ferrosa_sql::Statement::Dml(_))
    );
    if rewritable {
        return execute_simple_autocommit(ctx, session, sql, parsed, out).await;
    }
    if let Err(error) = begin_implicit_transaction(ctx, session).await {
        return Ok(vec![error]);
    }

    let messages = execute_simple_inner(ctx, session, sql, parsed, true, out).await?;
    if messages
        .iter()
        .any(|message| matches!(message, BackendMessage::ErrorResponse { .. }))
    {
        session.end_txn();
        return Ok(messages);
    }

    let commit_messages = commit_txn(ctx, session).await;
    Ok(match commit_messages.first() {
        Some(BackendMessage::CommandComplete { tag }) if tag == "COMMIT" => messages,
        Some(BackendMessage::ErrorResponse { .. }) => commit_messages,
        _ => vec![query::error_response(
            "58000",
            "implicit PostgreSQL transaction did not commit",
        )],
    })
}

/// One row-writing simple-query statement as its own implicit transaction, re-executed
/// on a fresh snapshot while its COMMIT loses a serialization race
/// ([`crate::autocommit_retry`]). The replies of an attempt are held back and only the
/// committed attempt's reach `out`, so the client sees its tag and `RETURNING` rows.
async fn execute_simple_autocommit<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    sql: &str,
    parsed: Result<ferrosa_sql::Statement, ferrosa_sql::ParseError>,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    let mut first = Some(parsed);
    let mut retry = crate::autocommit_retry::AutocommitRetry::new();
    loop {
        debug_assert!(
            !session.in_txn(),
            "each attempt is a fresh implicit transaction"
        );
        if let Err(error) = begin_implicit_transaction(ctx, session).await {
            return Ok(vec![error]);
        }
        let mut held: Vec<BackendMessage> = Vec::new();
        // Move the parsed tree through authorization and execution. Only retries need a new tree.
        let parsed = first
            .take()
            .unwrap_or_else(|| crate::catalog::parse_pg(sql));
        let messages = execute_simple_inner(ctx, session, sql, parsed, true, &mut held).await?;
        if messages
            .iter()
            .any(|message| matches!(message, BackendMessage::ErrorResponse { .. }))
        {
            // Only buffered writes exist yet: a lost race is discarded and re-run.
            session.end_txn();
            if retry.should_retry(&messages, sql) {
                retry.backoff().await;
                continue;
            }
            out.send(held).await?;
            return Ok(messages);
        }
        let commit_messages = commit_txn(ctx, session).await;
        match commit_messages.first() {
            Some(BackendMessage::CommandComplete { tag }) if tag == "COMMIT" => {
                retry.committed();
                out.send(held).await?;
                return Ok(messages);
            }
            Some(BackendMessage::ErrorResponse { .. }) => {
                if !retry.should_retry(&commit_messages, sql) {
                    return Ok(commit_messages);
                }
                retry.backoff().await;
            }
            _ => {
                return Ok(vec![query::error_response(
                    "58000",
                    "implicit PostgreSQL transaction did not commit",
                )])
            }
        }
    }
}

/// Execute one simple-query string with transaction-state awareness.
///
/// `BEGIN`/`COMMIT`/`ROLLBACK` drive the session's protocol transaction state
/// (reported in the following `ReadyForQuery`). PostgreSQL DML buffers in the
/// session and commits through the PostgreSQL MVCC manager. All other statements delegate to the
/// stateless executor; an error inside a transaction aborts it (`T` → `E`), and
/// while aborted only `COMMIT`/`ROLLBACK` are accepted (PG `25P02`).
async fn execute_simple_inner<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    sql: &str,
    parsed: Result<ferrosa_sql::Statement, ferrosa_sql::ParseError>,
    fresh_implicit: bool,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    // D13: DO, PL/pgSQL functions and triggers, LISTEN/NOTIFY are recognised before the SQL
    // engine sees the statement.
    if let Some(parsed) = ferrosa_plpgsql::utility::parse_utility(sql) {
        return Ok(match parsed {
            Ok(statement) => {
                crate::procedural::execute(
                    ctx,
                    session,
                    statement,
                    &[],
                    crate::procedural::Protocol::Simple,
                )
                .await
            }
            Err(error) => {
                session.mark_txn_failed();
                vec![query::error_response(error.sqlstate, &error.message)]
            }
        });
    }
    let stmt = match parsed {
        Ok(s) => s,
        Err(e) => {
            session.mark_txn_failed();
            return Ok(vec![query::error_response(
                query::parse_error_sqlstate(&e),
                &e.to_string(),
            )]);
        }
    };

    if session.in_failed_txn()
        && !matches!(
            stmt,
            ferrosa_sql::Statement::Commit | ferrosa_sql::Statement::Rollback
        )
    {
        return Ok(vec![query::error_response(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        )]);
    }

    // t_e1c819ad: authorize against the role before anything touches storage.
    if let Err(denied) = authz::authorize(
        &ctx.schema,
        session.auth(),
        &authz::statement_permissions(&stmt, &ctx.default_schema),
    ) {
        session.mark_txn_failed();
        return Ok(vec![denied]);
    }

    if let Some(messages) = crate::settings::execute(session, &stmt, true) {
        return Ok(messages);
    }
    match stmt {
        ferrosa_sql::Statement::CreateExtension { if_not_exists } => {
            let messages = crate::pg_extension::execute(ctx, session, if_not_exists).await;
            if messages
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
            {
                session.mark_txn_failed();
            }
            Ok(messages)
        }
        ferrosa_sql::Statement::Begin { isolation } => {
            Ok(begin_block(ctx, session, isolation).await)
        }
        ferrosa_sql::Statement::Commit => Ok(commit_txn(ctx, session).await),
        ferrosa_sql::Statement::Rollback => {
            // ROLLBACK discards the buffered write-set — those writes were never
            // applied — and leaves the transaction block.
            session.end_txn();
            Ok(vec![BackendMessage::CommandComplete {
                tag: "ROLLBACK".to_string(),
            }])
        }
        // DEALLOCATE is session state: it drops prepared statements from this
        // connection's registry, so no storage or permission check applies. A
        // missing name is an error that aborts the transaction block, exactly
        // as it would in PostgreSQL.
        ferrosa_sql::Statement::Deallocate { name } => {
            let message = session.on_deallocate(name.as_deref());
            if matches!(message, BackendMessage::ErrorResponse { .. }) {
                session.mark_txn_failed();
            }
            Ok(vec![message])
        }
        // Advisory locks belong to the session, not the transaction.
        ferrosa_sql::Statement::AdvisoryLock(call) => {
            let msgs = crate::advisory::execute(ctx, session, &call, &[], &[], true).await;
            if msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
            {
                session.mark_txn_failed();
            }
            Ok(msgs)
        }
        // LOCK needs the session: it takes ownership held by the transaction.
        ferrosa_sql::Statement::Lock(lock) => {
            let msgs = crate::lock::lock_tables(ctx, session, &lock).await;
            if msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
            {
                session.mark_txn_failed();
            }
            Ok(msgs)
        }
        // Data statements: delegate to the stateless executor. (It
        // re-parses; cheap, and keeps the executor self-contained.) In an open
        // transaction, DML is BUFFERED into the session write-set instead of
        // applied; autocommit (no open txn) applies immediately.
        other => run_data_statement(ctx, session, fresh_implicit, other, out).await,
    }
}

/// `BEGIN`: take the transaction's snapshot and open the block.
async fn begin_block(
    ctx: &QueryContext,
    session: &mut Session,
    isolation: Option<ferrosa_sql::IsolationLevel>,
) -> Vec<BackendMessage> {
    let committer = match transaction_committer(ctx) {
        Ok(value) => value,
        Err(error) => return vec![error],
    };
    if isolation.is_some_and(|level| {
        !matches!(
            level,
            ferrosa_sql::IsolationLevel::Serializable | ferrosa_sql::IsolationLevel::ReadCommitted
        )
    }) || (committer.is_some() && isolation == Some(ferrosa_sql::IsolationLevel::ReadCommitted))
    {
        return vec![query::error_response(
            "0A000",
            "requested isolation requires a PostgreSQL implementation for this execution mode",
        )];
    }
    let snapshot = if let Some(committer) = &committer {
        // Held across the barrier: keeps the history its snapshot will need.
        let _floor = ctx.mvcc.reserve_cluster_snapshot_floor();
        match committer.begin_postgres_snapshot(&ctx.default_schema).await {
            Ok(cluster_ts) => ctx.mvcc.snapshot_with_cluster_ts(cluster_ts),
            Err(error) => {
                return vec![query::error_response(
                    "58000",
                    &format!("could not establish PostgreSQL transaction snapshot: {error}"),
                )];
            }
        }
    } else {
        ctx.mvcc.snapshot()
    };
    session.begin_txn(isolation, snapshot);
    if committer.is_none() {
        session.txn_writes_mut().read_committed =
            session.txn_isolation() != Some(ferrosa_sql::IsolationLevel::Serializable);
    }
    vec![BackendMessage::CommandComplete {
        tag: "BEGIN".to_string(),
    }]
}

/// Record a `SELECT`'s tables in the open serializable transaction's read set,
/// so commit can detect a phantom or write-skew against them.
///
/// A read of a single row BY ITS PARTITION KEY (`WHERE pk = <literal>`) is a
/// POINT read: it is recorded as that ROW, not as the table, so two
/// transactions touching disjoint keys of one table do not collide on table
/// identity (RT-2). A scan keeps the table-level guard, which is what still
/// catches a predicate phantom.
fn track_select_reads(
    ctx: &QueryContext,
    session: &mut Session,
    select: &ferrosa_sql::SelectStmt,
) -> Result<(), BackendMessage> {
    if !(session.in_txn()
        && session.txn_isolation() == Some(ferrosa_sql::IsolationLevel::Serializable))
    {
        return Ok(());
    }
    // An IMPLICIT transaction (no `BEGIN`) keeps PostgreSQL's READ COMMITTED contract:
    // its commit is judged only by the rows it WRITES (a concurrent writer of one of
    // them refuses it, and an autocommit statement is then re-executed on a fresh
    // snapshot). A row merely read, or a row another session inserts into a table it
    // scanned, never refuses it, as in PostgreSQL, where neither `UPDATE t … FROM
    // UNNEST(…)` nor a `SELECT` fails on a concurrent INSERT. Only an explicit block
    // records reads for serializable validation.
    if session.is_implicit_txn() {
        return Ok(());
    }
    if let Some(row) = point_read_row_key(ctx, select) {
        if let Some(snapshot) = session.txn_snapshot() {
            ctx.mvcc
                .bind_relation(snapshot, &row.table, row.table_id)
                .map_err(|_| {
                    query::error_response("40001", "table incarnation changed during transaction")
                })?;
            ctx.mvcc.record_point_read(snapshot, row);
        }
        // HYBRID read granularity: this read RESOLVED to a key, so the DISTRIBUTED commit
        // carries the ROW it resolved to, not the table. Encode it into the SAME partition-key
        // bytes a writer of that row registers, through the front-end's canonical encoder, so a
        // concurrent writer of the row conflicts while two readers of DISJOINT rows do not. The
        // set is STAGED (bounded resident prefix + spill), never a resident row set.
        let bytes = point_read_key_bytes(ctx, select).ok_or_else(|| {
            query::error_response(
                "58000",
                "transaction read set: the resolved row key could not be encoded",
            )
        })?;
        session
            .txn_read_rows_mut()
            .record(&bytes)
            .map_err(|error| {
                query::error_response(
                    "58000",
                    &format!("transaction read set could not be staged: {error}"),
                )
            })?;
        return Ok(());
    }
    // Every relation the statement reads (joins, subqueries, CTE bodies) is in
    // the read set; a conflict on any of them must abort the transaction.
    let read_tables = session.txn_read_tables_mut();
    for table in select.tables() {
        read_tables.insert(format!(
            "{}.{}",
            table.schema.as_deref().unwrap_or(&ctx.default_schema),
            table.table
        ));
    }
    Ok(())
}

/// The partition-key BYTES of the point read `select` names, or `None` when the resolved key
/// has no encodable form.
///
/// It REUSES [`point_read_row_key`]'s judgement rather than re-deciding resolvability, then
/// encodes the resolved row through the SAME canonical front-end encoder the DML write path
/// uses ([`ferrosa_row_bridge::build_decorated_key`]). That is what makes a reader's
/// registration land on the same partition key a writer of that row registers — a second,
/// divergent key derivation would register a key no writer ever touches, and the conflict would
/// be lost silently.
fn point_read_key_bytes(ctx: &QueryContext, select: &ferrosa_sql::SelectStmt) -> Option<Vec<u8>> {
    let row = point_read_row_key(ctx, select)?;
    let keyspace = select.from.schema.as_deref().unwrap_or(&ctx.default_schema);
    let snapshot = ctx.schema.snapshot();
    let meta = snapshot
        .tables
        .get(&(keyspace.to_string(), select.from.table.clone()))?;
    // `point_read_row_key` guarantees the filter's column is a partition-key column, and the
    // `RowKey` it built carries that table's partition-key values in key order.
    if meta.partition_key.len() != row.key.len() {
        return None;
    }
    let mut pk_values: Vec<ferrosa_common::CqlValue> = Vec::with_capacity(row.key.len());
    for (name, value) in meta.partition_key.iter().zip(row.key.iter()) {
        let column = meta.columns.get(name)?;
        let ty = ferrosa_row_bridge::parse_cql_type_in_keyspace(
            &column.column_type,
            keyspace,
            &ctx.schema,
        )
        .ok()?;
        pk_values.push(crate::query::value_to_cql(value, &ty, &ctx.jsonb_limits).ok()?);
    }
    let key = ferrosa_row_bridge::build_decorated_key(&pk_values, &[]).ok()?;
    Some(key.key.as_bytes().to_vec())
}

/// The [`crate::mvcc::RowKey`] a `SELECT` names exactly, when its filter is a
/// single `<partition-key> = <literal>` equality on the read table. Returns
/// `None` for any other filter, join, or column: those are scans, and stay
/// table-granular. The key is the predicate's literal value, keyed by the same
/// `keyspace.table` string the version maps use.
fn point_read_row_key(
    ctx: &QueryContext,
    select: &ferrosa_sql::SelectStmt,
) -> Option<crate::mvcc::RowKey> {
    // A point read names one row of ONE relation; anything that reads another
    // relation (a join, a subquery, a CTE) stays table-granular.
    if select.tables().len() != 1 {
        return None;
    }
    let ferrosa_sql::Expr::Compare { left, op, value } = select.filter.as_ref()? else {
        return None;
    };
    if *op != ferrosa_sql::CmpOp::Eq {
        return None;
    }
    let ferrosa_sql::Operand::Column(column) = left else {
        return None;
    };
    let ferrosa_sql::Term::Literal(column_value) = value else {
        return None;
    };
    let keyspace = select.from.schema.as_deref().unwrap_or(&ctx.default_schema);
    let snapshot = ctx.schema.snapshot();
    let table = snapshot
        .tables
        .get(&(keyspace.to_string(), select.from.table.clone()))?;
    if !table.partition_key.contains(&column.name) {
        return None;
    }
    Some(crate::mvcc::RowKey {
        table: format!("{keyspace}.{}", select.from.table).into(),
        table_id: table.id,
        key: vec![column_value.clone()].into(),
    })
}

/// The environment a read runs against under `snapshot`.
fn read_env<'a>(
    ctx: &'a QueryContext,
    snapshot: &'a crate::mvcc::MvccSnapshot,
) -> query::ReadEnv<'a> {
    query::ReadEnv {
        timestamp_micros: query::wall_clock_micros(),
        engine: &ctx.engine,
        schema: &ctx.schema,
        default_schema: &ctx.default_schema,
        mvcc: Some(&ctx.mvcc),
        snapshot: Some(snapshot),
        ddl: ctx.ddl.as_deref(),
        jsonb_limits: &ctx.jsonb_limits,
        cluster_read: &ctx.cluster_read,
    }
}

/// The storage and limits context for one extended-protocol DML statement.
pub(crate) fn dml_context<'a>(
    ctx: &'a QueryContext,
    txn: Option<&'a mut crate::TxnWriteSet>,
) -> query::DmlContext<'a> {
    query::DmlContext {
        timestamp_micros: query::wall_clock_micros(),
        engine: &ctx.engine,
        mvcc: Some(&ctx.mvcc),
        schema: &ctx.schema,
        default_schema: &ctx.default_schema,
        txn,
        jsonb_limits: &ctx.jsonb_limits,
        row_events: None,
        cluster_read: ctx.cluster_read.reader(),
    }
}

/// The context for a no-`FROM` expression select: storage over the session's
/// current snapshot (so a scalar subquery can run), plus the session's pending
/// writes so the inner query sees the caller's uncommitted rows.
fn scalar_read_ctx<'a>(
    ctx: &'a QueryContext,
    snapshot: &'a crate::mvcc::MvccSnapshot,
    pending: &'a [crate::PgWrite],
) -> query::ScalarReadCtx<'a> {
    query::ScalarReadCtx::new(read_env(ctx, snapshot), Some(pending))
}

/// The snapshot a read runs at: the transaction's own under serializable
/// isolation, otherwise the current one.
fn read_snapshot(ctx: &QueryContext, session: &Session) -> crate::mvcc::MvccSnapshot {
    if session.in_txn()
        && session.txn_isolation() == Some(ferrosa_sql::IsolationLevel::Serializable)
    {
        session
            .txn_snapshot()
            .cloned()
            .unwrap_or_else(|| ctx.mvcc.snapshot())
    } else {
        ctx.mvcc.snapshot()
    }
}

/// Run a data or session statement from the simple-query path.
async fn run_data_statement<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    fresh_implicit: bool,
    stmt: ferrosa_sql::Statement,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    if let Some(error) = expired_transaction_error(ctx, session) {
        session.mark_txn_failed();
        return Ok(vec![error]);
    }
    let read = match &stmt {
        ferrosa_sql::Statement::Select(select) => Some(std::borrow::Cow::Borrowed(&**select)),
        // A general UPDATE/DELETE reads every relation its read half reads.
        ferrosa_sql::Statement::Dml(dml) => Some(std::borrow::Cow::Owned(dml.read_select())),
        _ => None,
    };
    if let Some(read) = read {
        if let Err(error) = track_select_reads(ctx, session, &read) {
            session.mark_txn_failed();
            return Ok(vec![error]);
        }
    }
    if let (true, ferrosa_sql::Statement::Dml(dml)) = (writes_triggered_table(ctx, &stmt), &stmt) {
        let msgs = execute_general_dml_firing(
            ctx,
            session,
            dml,
            Vec::new(),
            query::ReturningOpts::simple(),
            out,
            0,
        )
        .await?;
        if session.in_txn()
            && msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
        {
            session.mark_txn_failed();
        }
        return Ok(msgs);
    }
    if writes_triggered_table(ctx, &stmt) {
        let msgs =
            execute_dml_firing(ctx, session, &stmt, &[], query::ReturningOpts::simple(), 0).await;
        if session.in_txn()
            && msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
        {
            session.mark_txn_failed();
        }
        return Ok(msgs);
    }
    // A single implicit SELECT already owns its statement snapshot. Later
    // statements in an open read-committed transaction must still refresh.
    let snapshot = if fresh_implicit && matches!(stmt, ferrosa_sql::Statement::Select(_)) {
        session
            .txn_snapshot()
            .cloned()
            .unwrap_or_else(|| read_snapshot(ctx, session))
    } else {
        read_snapshot(ctx, session)
    };
    let in_txn = session.in_txn();
    let mut env = read_env(ctx, &snapshot);
    env.timestamp_micros = session.timestamp_micros();
    let msgs = query::execute_parsed_streaming(
        env,
        stmt,
        if in_txn {
            Some(session.txn_writes_mut())
        } else {
            None
        },
        out,
    )
    .await?;
    if in_txn
        && msgs
            .iter()
            .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
    {
        // A statement that fails inside a transaction POISONS it (`T` →
        // `E`): the next COMMIT is rejected (PG `25P02`) rather than
        // committing a partial buffered write-set.
        session.mark_txn_failed();
    }
    Ok(msgs)
}

/// The pre-statement liveness probe for a serializable transaction: does its
/// snapshot still exist? Only EXPIRY aborts a later statement — a read-set
/// conflict is a COMMIT-time decision, so a live snapshot keeps serving reads
/// from its BEGIN snapshot even after another session commits.
fn expired_transaction_error(ctx: &QueryContext, session: &Session) -> Option<BackendMessage> {
    let snapshot = session.txn_snapshot()?;
    if ctx.mvcc.snapshot_is_active(snapshot) {
        return None;
    }
    Some(query::error_response(
        "40001",
        crate::autocommit_retry::SNAPSHOT_EXPIRED,
    ))
}

/// Validate PostgreSQL snapshot conflicts and commit the buffered write-set.
/// In cluster mode, Accord establishes the distributed order and atomic apply;
/// in standalone mode, the MVCC manager applies the batch locally. CQL
/// transaction behavior remains in its separate session path.
///
/// In every case the transaction is ended and the buffer dropped, so the server
/// never acks a transaction it did not commit.
pub(crate) async fn commit_txn(ctx: &QueryContext, session: &mut Session) -> Vec<BackendMessage> {
    // Notifications and LISTENs queued by this transaction are taken before the commit ends
    // it: published (under the hub's lock, so in commit order) only if it commits.
    let notes = session.take_txn_notes();
    let pending = session.settings.pending.take();
    if notes.is_empty() {
        let mut messages = commit_txn_core(ctx, session).await;
        session.settings.finish(pending, &mut messages);
        return messages;
    }
    let publication = match crate::procedural::prepare_publication(ctx, session, notes).await {
        Ok(publication) => publication,
        Err(error) => {
            session.end_txn();
            return vec![error];
        }
    };
    let mut messages = commit_txn_core(ctx, session).await;
    publication.finish(session, &messages);
    session.settings.finish(pending, &mut messages);
    messages
}

async fn commit_txn_core(ctx: &QueryContext, session: &mut Session) -> Vec<BackendMessage> {
    // A COMMIT on an aborted (poisoned) transaction never commits the partial
    // buffer — Postgres treats it as a ROLLBACK. Drop the buffer and report
    // ROLLBACK rather than committing an incomplete write-set.
    if session.in_failed_txn() {
        session.end_txn();
        return vec![BackendMessage::CommandComplete {
            tag: "ROLLBACK".to_string(),
        }];
    }

    let committer = match transaction_committer(ctx) {
        Ok(value) => value,
        Err(error) => {
            session.end_txn();
            return vec![error];
        }
    };
    let distributed = session
        .txn_snapshot()
        .is_some_and(|s| s.cluster_timestamp().is_some());
    if distributed != committer.is_some() {
        session.end_txn();
        return vec![query::error_response(
            "40001",
            "transaction ordering changed since BEGIN",
        )];
    }
    let batch = session.txn_writes_mut().take_ddl_batch();
    if (distributed && batch.contains_create())
        || (!batch.is_empty() && !session.txn_writes().is_empty())
    {
        return commit_private_create(ctx, session, committer, batch).await;
    }
    let messages = commit_row_writes(ctx, session, committer, None).await;
    if batch.is_empty()
        || !matches!(messages.as_slice(), [BackendMessage::CommandComplete { tag }] if tag == "COMMIT")
    {
        return messages;
    }
    let Some(executor) = ctx.ddl.as_deref() else {
        return vec![query::error_response(
            "0A000",
            "DDL is not available: this server has no schema-change path",
        )];
    };
    match crate::ddl_txn::commit_batch(executor, &ctx.schema, batch).await {
        Ok(_) => messages,
        Err(error) => vec![error],
    }
}

/// Only one new relation can have a single, atomic publication point.
/// Never release a reservation on an unknown Accord outcome: a late apply
/// must not write into another incarnation of the same relation.
async fn commit_private_create(
    ctx: &QueryContext,
    session: &mut Session,
    committer: Option<Arc<dyn ferrosa_storage::accord::TransactionCommitter>>,
    batch: crate::ddl_txn::DdlBatch,
) -> Vec<BackendMessage> {
    use ferrosa_cluster::ddl_path::CreatePhase;
    let steps = batch.into_steps();
    let [crate::ddl_txn::DdlStep::CreateTable(table)] = steps.as_slice() else {
        session.end_txn();
        return vec![query::error_response(
            "0A000",
            "transactional CREATE requires a single new table and no other DDL",
        )];
    };
    if (!session.txn_writes().is_empty() && !session.txn_writes().writes_only(table))
        || ctx.ddl.is_none()
    {
        session.end_txn();
        return vec![query::error_response(
            "0A000",
            "transaction writes must target only the newly created table",
        )];
    }
    if let Err(error) = crate::ddl_txn::preflight(&ctx.schema, &steps) {
        session.end_txn();
        return vec![error];
    }
    let Some(crate::ddl_txn::DdlStep::CreateTable(definition)) = steps.into_iter().next() else {
        unreachable!()
    };
    let table: Arc<ferrosa_schema::TableMetadata> = Arc::from(definition);
    let Some(committer) = committer else {
        if ctx.schema.deployment_mode()
            != ferrosa_common::deployment_mode::DeploymentMode::Standalone
        {
            session.end_txn();
            return vec![query::error_response(
                "40001",
                "transactional CREATE requires Accord",
            )];
        }
        return commit_row_writes(ctx, session, None, Some(table)).await;
    };
    let executor = ctx.ddl.as_deref().expect("checked executor");
    if let Err(error) = executor
        .transactional_create(&table, CreatePhase::Prepare)
        .await
    {
        session.end_txn();
        // No rows have been submitted. A lost ACK may nevertheless have
        // left a reservation in the log. Abort only this exact UUID.
        if let Err(cleanup) = executor
            .transactional_create(&table, CreatePhase::Abort)
            .await
        {
            tracing::warn!(%cleanup, id=%table.id,"private CREATE reservation cleanup unconfirmed");
        }
        return vec![query::error_response(
            "40001",
            &format!("private table {} was not confirmed: {error}", table.id),
        )];
    }
    crate::create_recovery::checkpoint("prepared").await;
    let empty = session.txn_writes().is_empty();
    let messages = commit_row_writes(ctx, session, Some(committer), Some(table.clone())).await;
    if matches!(messages.as_slice(),[BackendMessage::CommandComplete{tag}] if tag=="COMMIT") {
        if empty {
            if let Err(e) = executor
                .transactional_create(&table, CreatePhase::Record("empty".into()))
                .await
            {
                return vec![query::error_response("40003", &e)];
            }
        }
        crate::create_recovery::checkpoint("applied").await;
        if let Err(error) = executor
            .transactional_create(&table, CreatePhase::Publish)
            .await
        {
            return vec![query::error_response(
                "40003",
                &format!("publication of table {} is unconfirmed: {error}", table.id),
            )];
        }
        crate::create_recovery::checkpoint("published").await;
    } else if matches!(messages.as_slice(),[BackendMessage::ErrorResponse{fields}] if fields.iter().any(|(kind,text)|*kind==b'C' && text!="40003"))
    {
        if let Err(error) = executor
            .transactional_create(&table, CreatePhase::Abort)
            .await
        {
            tracing::error!(%error,id=%table.id,"private CREATE cleanup unconfirmed");
        }
    }
    messages
}

fn install_local_create(
    ctx: &QueryContext,
    table: &ferrosa_schema::TableMetadata,
    staged: crate::txn_write_set::PgStagedWriteSet,
) -> Result<u64, MvccCommitError> {
    let _guard = ctx.schema.lifecycle_write();
    let id = ferrosa_storage::TableId::new(&table.keyspace, &table.name);
    if ctx.engine.table_schema(&id).is_some()
        || ctx
            .schema
            .snapshot()
            .tables
            .contains_key(&(table.keyspace.clone(), table.name.clone()))
    {
        return Err(MvccCommitError::SerializationFailure);
    }
    ctx.engine
        .register_table(table.to_storage_schema())
        .map_err(MvccCommitError::Storage)?;
    if let Err(error) = ctx.engine.write_atomic_batch(staged) {
        ctx.engine
            .unregister_table(&id)
            .map_err(MvccCommitError::Storage)?;
        return Err(MvccCommitError::Storage(error));
    }
    ferrosa_cluster::ddl_path::apply_direct(
        &ferrosa_cluster::pair::ddl::DdlOperation::CreateTable(Box::new(table.clone())),
        &ctx.schema,
        &ctx.engine,
    )
    .map_err(|e| MvccCommitError::Storage(ferrosa_common::Error::InvalidData(e.to_string())))?;
    Ok(ctx.mvcc.current_commit_seq())
}

/// Validate and commit the buffered row writes (the commit path before transactional DDL).
async fn commit_row_writes(
    ctx: &QueryContext,
    session: &mut Session,
    committer: Option<Arc<dyn ferrosa_storage::accord::TransactionCommitter>>,
    private: Option<Arc<ferrosa_schema::TableMetadata>>,
) -> Vec<BackendMessage> {
    // The tables this transaction WROTE contribute a per-table WRITE WATERMARK to
    // the distributed commit, so a transaction that SCANNED one of them sees that
    // write even when the writer never read the table itself (FMEA CL-72). Read
    // BEFORE the staging is consumed; it is one entry per TABLE, never per row.
    let written_tables = session.txn_writes_mut().written_tables();
    let read_committed = session.txn_writes_mut().read_committed;
    let mut staged = match session.take_txn_stage() {
        Ok(staged) => staged,
        Err(error) => {
            session.end_txn();
            return vec![query::error_response(
                "58000",
                &format!("transaction commit failed: {error}"),
            )];
        }
    };
    staged.private = private.clone();
    let read_tables = session.take_txn_read_tables();
    // The ROW-level half of the read set: the keyed reads, streamed (never materialized) out of
    // the staged set into the distributed commit. Read before the staging is consumed.
    let read_rows = match session.take_txn_read_rows() {
        Ok(rows) => rows,
        Err(error) => {
            session.end_txn();
            return vec![query::error_response(
                "58000",
                &format!("transaction commit failed: {error}"),
            )];
        }
    };
    let snapshot = session
        .txn_snapshot()
        .cloned()
        .unwrap_or_else(|| ctx.mvcc.snapshot());

    let incarnation_validation = {
        let _lifecycle = ctx.schema.lifecycle_read();
        crate::txn_write_set::PgWriteSource::validate_incarnations(&staged, &ctx.schema)
            .and_then(|()| ctx.mvcc.validate_relations(&ctx.schema, &snapshot))
    };
    if incarnation_validation.is_err() {
        session.end_txn();
        return vec![query::error_response(
            "40001",
            "table incarnation changed during transaction",
        )];
    }

    if committer.is_none() && private.is_none() && !staged.is_empty() {
        if let Err(error) = staged.acquire_writers(&ctx.mvcc, &snapshot).await {
            session.end_txn();
            return vec![error];
        }
    }
    // Physical apply consumes the staged source. Keep ownership in this outer
    // scope until MVCC has published and the entire commit has returned.
    let _writers = std::mem::take(&mut staged.writers);
    // The original lease still fences expiry and table incarnation. RC writers
    // own their partitions from evaluation through publication; only their commit
    // validation view advances. Serializable transactions retain their BEGIN view.
    if !ctx.mvcc.snapshot_is_active(&snapshot) {
        session.end_txn();
        return vec![query::error_response(
            "40001",
            crate::autocommit_retry::SNAPSHOT_EXPIRED,
        )];
    }
    // An empty write-set (`BEGIN; COMMIT;` with no DML, or only reads) is a
    // no-op that commits cleanly — there is nothing to apply, so no atomicity to
    // honor. This is NOT a fake success: zero writes means zero state change.
    if staged.is_empty() && session.is_implicit_txn() {
        // A read-only IMPLICIT transaction read one consistent snapshot and recorded no
        // read set: there is nothing to validate, and PostgreSQL never aborts it. No
        // Accord round trip either.
        session.end_txn();
        return vec![BackendMessage::CommandComplete {
            tag: "COMMIT".to_string(),
        }];
    }
    let snapshot = if read_committed {
        let mut refreshed = ctx.mvcc.snapshot();
        // Only visibility advances. Even synchronous preparation before the
        // apply reservation must still validate the original BEGIN lifetime.
        refreshed.lifetime = snapshot.lifetime.clone();
        refreshed
    } else {
        snapshot
    };

    if staged.is_empty() {
        if let Err(error) = ctx.mvcc.validate_commit(&snapshot, &read_tables) {
            session.end_txn();
            return match error {
                MvccCommitError::SerializationFailure | MvccCommitError::SnapshotExpired => {
                    vec![query::error_response(
                        "40001",
                        crate::autocommit_retry::SERIALIZATION_FAILURE,
                    )]
                }
                MvccCommitError::Storage(error) if error.is_backpressure() => {
                    vec![query::error_response(
                        "53000",
                        &format!("transaction refused: {error}"),
                    )]
                }
                MvccCommitError::Storage(error) => vec![query::error_response(
                    "58000",
                    &format!("transaction commit failed: {error}"),
                )],
            };
        }
        if let Some(committer) = committer {
            let Some(cluster_snapshot) = snapshot.cluster_timestamp() else {
                session.end_txn();
                return vec![query::error_response(
                    "58000",
                    "cluster PostgreSQL transaction has no Accord snapshot timestamp",
                )];
            };
            let outcome = committer
                .validate_postgres_snapshot(&ctx.default_schema, cluster_snapshot)
                .await;
            session.end_txn();
            return match outcome {
                Ok(true) => {
                    vec![BackendMessage::CommandComplete {
                        tag: "COMMIT".to_string(),
                    }]
                }
                Ok(false) => {
                    vec![query::error_response(
                        "40001",
                        crate::autocommit_retry::SERIALIZATION_FAILURE,
                    )]
                }
                Err(error) => vec![query::error_response(
                    "58000",
                    &format!("transaction commit failed: {error}"),
                )],
            };
        }
        session.end_txn();
        return vec![BackendMessage::CommandComplete {
            tag: "COMMIT".to_string(),
        }];
    }

    // The SCANNED tables (a `SELECT` that read a table it could not enumerate)
    // are the only ones judged at table granularity. A table this transaction
    // merely WROTE is judged by the rows it wrote, not by table identity: two
    // transactions on disjoint keys of one table are independent (RT-2). The same
    // scanned set is what the Accord commit carries as its READ-set: a write table
    // registered as a conflict key would re-serialize every disjoint-key writer of
    // that table, so only the tables the transaction actually READ participate.
    let scanned_tables = read_tables.clone();
    // Per-phase attribution for the COMMIT (see `MvccProfile`). Zero-valued and
    // unused unless `FERROSA_PG_COMMIT_PROFILE` is set.
    let commit_started = std::time::Instant::now();
    let mut prepare_nanos: u64 = 0;
    let mut accord_nanos: u64 = 0;
    // Residency attribution: `FERROSA_PG_COMMIT_PROFILE=1` on an `alloc-probe`
    // build logs the live heap at each COMMIT phase boundary, so a peak is
    // attributed to the phase that caused it rather than guessed at.
    let residency_profile = std::env::var_os("FERROSA_PG_COMMIT_PROFILE").is_some()
        && ferrosa_common::mem_probe::installed();
    if residency_profile {
        tracing::info!(
            phase = "commit_start",
            live_mib = ferrosa_common::mem_probe::live_mib(),
            "pg commit residency"
        );
    }
    let outcome = if let Some(committer) = committer {
        if let Err(error) = ctx.mvcc.validate_commit(&snapshot, &scanned_tables) {
            Err(error)
        } else {
            // One streaming pass builds the Accord write-set: each partition's
            // row-version metadata is produced, encoded and handed off as the
            // mutation is visited, so no whole-table row-image map and no
            // per-partition re-grouping map exist at the COMMIT peak. `mutations`
            // is consumed here; the raw whole-table write-set is therefore gone by
            // the time Accord runs, instead of staying resident alongside
            // `accord_writes` for the whole PreAccept/Commit/Apply sequence.
            let prepare_started = std::time::Instant::now();
            if residency_profile {
                tracing::info!(
                    phase = "accord_build.entry",
                    staged = staged.len(),
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    "pg commit residency"
                );
            }
            // Stream the staged write-set STRAIGHT into a bounded, disk-backed Accord
            // write-set builder. The former shape deep-cloned every staged frame into a
            // resident `Vec<Mutation>` (the `mutations_cloned` phase, ~690 MB at 1.1M rows)
            // AND returned a materialized `Vec<TransactionWrite>`; now the builder consumes
            // the source one OWNED mutation at a time, and each encoded write leaves through
            // the sink into `StagedAccordWriteSetBuilder`, which keeps only the per-key
            // routing index resident and streams the payload bulk past a bounded, tunable
            // buffer. `staged` is BORROWED, not consumed — the non-Accord commit path below
            // still needs it.
            let mut staged_writes = ferrosa_storage::accord::StagedAccordWriteSetBuilder::new();
            let mut row_keys =
                ferrosa_storage::accord::conflict_index::PostgresRowConflictKeys::default();
            let prepare_result = query::prepare_accord_writes_streaming_with_row_keys(
                &ctx.engine,
                &ctx.schema,
                &staged,
                &mut |write| staged_writes.accept(write),
                &mut row_keys,
            );
            staged_writes.set_row_conflict_keys(row_keys.into_keys());
            let accord_write_count = match prepare_result {
                Ok(count) => count,
                Err(error) => {
                    session.end_txn();
                    return vec![query::error_response(
                        "58000",
                        &format!("transaction commit failed: {error:?}"),
                    )];
                }
            };
            let mut accord_writes = match staged_writes.finish() {
                Ok(set) => set,
                Err(error) => {
                    session.end_txn();
                    return vec![query::error_response(
                        "58000",
                        &format!("transaction commit failed: {error:?}"),
                    )];
                }
            };
            if residency_profile {
                tracing::info!(
                    phase = "accord_writes_built",
                    writes = accord_write_count,
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    "pg commit residency"
                );
            }
            prepare_nanos = u64::try_from(prepare_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            let Some(cluster_snapshot) = snapshot.cluster_timestamp() else {
                session.end_txn();
                return vec![query::error_response(
                    "58000",
                    "cluster PostgreSQL transaction has no Accord snapshot timestamp",
                )];
            };
            // The HYBRID read set: the wide scans that could not be resolved to keys stay
            // TABLE-granular; the keyed reads are ROW-granular and stream out of the staged set.
            let reads = ferrosa_storage::accord::PgReadSet::with_row_keys(
                scanned_tables.iter().cloned().collect(),
                read_rows,
            );
            let written = written_tables.clone();
            let accord_started = std::time::Instant::now();
            if let Some(table) = &private {
                accord_writes.private_create = Some(Arc::new(crate::create_recovery::Journal {
                    ddl: ctx.ddl.clone().expect("checked executor"),
                    table: table.clone(),
                    committer: committer.clone(),
                }));
            }
            let accord_result = match committer
                .commit_postgres(
                    &ctx.default_schema,
                    accord_writes,
                    reads,
                    written,
                    cluster_snapshot,
                )
                .await
            {
                Ok(ferrosa_storage::accord::CommitOutcome::Committed) => {
                    Ok(ctx.mvcc.current_commit_seq())
                }
                Ok(ferrosa_storage::accord::CommitOutcome::Aborted { .. }) => {
                    Err(MvccCommitError::SerializationFailure)
                }
                Err(error) if private.is_some() => {
                    session.end_txn();
                    return vec![query::error_response(
                        "40003",
                        &format!(
                            "Accord outcome unconfirmed for private CREATE: {}",
                            error.reason
                        ),
                    )];
                }
                // Accord's `CommitError` is itself only a `reason: String`,
                // so the typed error is already gone by the time it
                // reaches here — a THIRD erasure, in the committer trait,
                // too deep to widen in this change. Wrapping the reason in
                // `InvalidData` at least reaches `is_backpressure()`'s
                // documented string branch (`starts_with("overloaded:")`),
                // which matches `ferrosa_common::ErrorKind::Overloaded`'s Display, so a
                // distributed commit refused for pressure can still be
                // classified. Best-effort by construction, not by accident.
                Err(error) => Err(MvccCommitError::Storage(
                    ferrosa_common::Error::InvalidData(error.reason),
                )),
            };
            accord_nanos = u64::try_from(accord_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            if residency_profile {
                tracing::info!(
                    phase = "after_accord",
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    peak_mib = ferrosa_common::mem_probe::peak_mib(),
                    "pg commit residency"
                );
            }
            accord_result
        }
    } else if let Some(table) = private {
        ctx.mvcc
            .validate_commit(&snapshot, &scanned_tables)
            .and_then(|()| install_local_create(ctx, &table, staged))
    } else {
        query::commit_mutations(
            &ctx.engine,
            &ctx.schema,
            &ctx.mvcc,
            &snapshot,
            &scanned_tables,
            staged,
        )
    };
    session.end_txn();
    if std::env::var_os("FERROSA_PG_COMMIT_PROFILE").is_some() {
        // Attribution line for a large transaction's commit: how the wall time
        // splits between building the Accord write-set (row decode + encode),
        // driving Accord (registration + apply fan-out), and the rest; and how
        // much resident MVCC history the transaction left behind.
        let stats = ctx.mvcc.history_stats();
        let total_ms = commit_started.elapsed().as_secs_f64() * 1_000.0;
        tracing::info!(
            total_ms,
            prepare_ms = prepare_nanos as f64 / 1_000_000.0,
            accord_ms = accord_nanos as f64 / 1_000_000.0,
            decoded_rows = ctx.mvcc.profile_decoded(),
            versions_inserted = ctx.mvcc.profile_versions_inserted(),
            history_keys = stats.total_keys(),
            history_versions = stats.total_versions(),
            history_kib = stats.total_bytes() / 1024,
            dist_keys = stats.distributed_keys,
            dist_versions = stats.distributed_versions,
            dist_kib = stats.distributed_bytes / 1024,
            applied_accord = stats.applied_accord_txns,
            "pg commit phase attribution"
        );
        for (label, calls, nanos) in ctx.mvcc.profile_report() {
            if calls > 0 {
                tracing::info!(
                    phase = label,
                    calls,
                    total_ms = nanos as f64 / 1_000_000.0,
                    per_call_us = nanos as f64 / 1_000.0 / calls as f64,
                    "pg commit phase attribution: mvcc"
                );
            }
        }
    }
    match outcome {
        Ok(_) => vec![BackendMessage::CommandComplete {
            tag: "COMMIT".to_string(),
        }],
        Err(MvccCommitError::SerializationFailure) => vec![query::error_response(
            "40001",
            crate::autocommit_retry::SERIALIZATION_FAILURE,
        )],
        Err(MvccCommitError::SnapshotExpired) => vec![query::error_response(
            "40001",
            crate::autocommit_retry::SNAPSHOT_EXPIRED,
        )],
        // The final outcome arm, which every non-empty explicit transaction
        // lands on. Backpressure is retryable (53000); a real fault is not
        // (58000). This arm answered 58000 unconditionally, so a transactional
        // client was told its commit hit a system fault when the server was
        // only refusing the pace.
        Err(MvccCommitError::Storage(error)) if error.is_backpressure() => {
            vec![query::error_response(
                "53000",
                &format!("transaction refused: {error}"),
            )]
        }
        // An abandoned transaction — the operator-configured dependency-wait
        // bound expired and the transaction was rolled back — is NOT committed
        // and is safe to retry. Report it as a retryable serialization failure
        // (40001), never as an opaque 58000 fault: the client must be able to
        // tell "retry me" from "something is broken". Classified by the
        // `abandoned:` prefix for the same reason `is_backpressure()` above is.
        Err(MvccCommitError::Storage(error)) if matches!(error.kind(), ferrosa_common::ErrorKind::InvalidData(msg) if msg.contains("abandoned:")) =>
        {
            vec![query::error_response(
                "40001",
                &format!("transaction was abandoned and NOT committed: {error}"),
            )]
        }
        Err(e @ MvccCommitError::Storage(_)) => vec![query::error_response(
            "58000",
            &format!("transaction commit failed: {e:?}"),
        )],
    }
}

/// Handle `Describe`: for a statement (`S`), reply `ParameterDescription` then a
/// `RowDescription`/`NoData`; for a portal (`P`), reply a `RowDescription`/
/// `NoData` under the portal's result formats. On any error, set the skip flag
/// and reply a single `ErrorResponse`.
pub(crate) async fn describe(
    ctx: &QueryContext,
    session: &mut Session,
    kind: u8,
    name: &str,
) -> Vec<BackendMessage> {
    match kind {
        b'S' => {
            let Some(stmt) = session.statement(name) else {
                return vec![session.fail(query::error_response(
                    "26000",
                    &format!("prepared statement \"{name}\" does not exist"),
                ))];
            };
            let parsed = stmt.parsed.clone();
            let declared = stmt.param_oids.clone();
            // Describe resolves the referenced tables' columns; a role that may
            // not run the statement learns nothing about those tables either.
            if let Err(denied) = authz::authorize(
                &ctx.schema,
                session.auth(),
                &authz::prepared_permissions(&parsed, &ctx.default_schema),
            ) {
                return vec![session.fail(denied)];
            }
            match parsed {
                PreparedKind::Dml(dml) => {
                    match crate::dml_general::describe(ctx, &dml, &declared).await {
                        Ok((param_oids, returning)) => {
                            session.set_param_oids(name, param_oids.clone());
                            vec![
                                extended::parameter_description(&param_oids),
                                match returning {
                                    Some(columns) => extended::describe_statement_rows(&columns),
                                    None => BackendMessage::NoData,
                                },
                            ]
                        }
                        Err(err) => vec![session.fail(err)],
                    }
                }
                PreparedKind::Select(select) => {
                    // ParameterDescription: a driver (e.g. tokio-postgres) relies
                    // on this to serialize bound parameters. Use the
                    // client-declared OID where given (non-zero), else infer the
                    // parameter's type from the column it is compared against.
                    let param_oids = match infer_param_oids(ctx, session, &select, &declared).await
                    {
                        Ok(oids) => oids,
                        Err(err) => return vec![err],
                    };
                    // Persist the resolved OIDs so a later Bind decodes binary
                    // params against the types the driver was told to serialize.
                    session.set_param_oids(name, param_oids.clone());
                    let mut msgs = vec![extended::parameter_description(&param_oids)];
                    match describe_columns(ctx, session, &select).await {
                        Ok(columns) => msgs.push(extended::describe_statement_rows(&columns)),
                        Err(err) => return vec![err], // describe_columns set the flag
                    }
                    msgs
                }
                // No-FROM expression select: no parameters (rejected at parse),
                // so an empty ParameterDescription + columns from the scalars.
                PreparedKind::Exprs(items) => {
                    let snapshot = read_snapshot(ctx, session);
                    let pending = match session.materialized_txn_writes() {
                        Ok(pending) => pending,
                        Err(err) => return vec![session.fail(err)],
                    };
                    let mut scalar_ctx = scalar_read_ctx(ctx, &snapshot, &pending);
                    scalar_ctx.timestamp_micros = session.timestamp_micros();
                    match query::execute_scalar_select(&items, scalar_ctx).await {
                        Ok(result) => vec![
                            extended::parameter_description(&[]),
                            extended::describe_statement_rows(&result.columns),
                        ],
                        Err(err) => vec![session.fail(err)],
                    }
                }
                // Parameterized DML: advertise one OID per `$N` placeholder so a
                // driver that does NOT pre-declare OIDs (tokio-postgres) learns
                // the count. Each OID is the client-declared type where given,
                // else `0` (unspecified ⇒ lenient Bind decode). We persist these
                // so the subsequent Bind decodes against the same OIDs. The
                // result shape is a RowDescription for INSERT RETURNING, else
                // NoData (UPDATE/DELETE never return rows here).
                PreparedKind::Insert(ins) => {
                    let param_oids = match query::infer_insert_param_oids(
                        &ctx.schema,
                        &ins,
                        &ctx.default_schema,
                        &declared,
                    ) {
                        Ok(oids) => oids,
                        Err(err) => return vec![session.fail(err)],
                    };
                    session.set_param_oids(name, param_oids.clone());
                    match query::describe_insert_returning(&ctx.schema, &ins, &ctx.default_schema) {
                        Ok(Some(columns)) => vec![
                            extended::parameter_description(&param_oids),
                            extended::describe_statement_rows(&columns),
                        ],
                        Ok(None) => vec![
                            extended::parameter_description(&param_oids),
                            BackendMessage::NoData,
                        ],
                        Err(err) => vec![session.fail(err)],
                    }
                }
                PreparedKind::Update(upd) => {
                    let param_oids = match query::infer_update_param_oids(
                        &ctx.schema,
                        &upd,
                        &ctx.default_schema,
                        &declared,
                    ) {
                        Ok(oids) => oids,
                        Err(err) => return vec![session.fail(err)],
                    };
                    session.set_param_oids(name, param_oids.clone());
                    vec![
                        extended::parameter_description(&param_oids),
                        BackendMessage::NoData,
                    ]
                }
                PreparedKind::Delete(del) => {
                    let param_oids = match query::infer_delete_param_oids(
                        &ctx.schema,
                        &del,
                        &ctx.default_schema,
                        &declared,
                    ) {
                        Ok(oids) => oids,
                        Err(err) => return vec![session.fail(err)],
                    };
                    session.set_param_oids(name, param_oids.clone());
                    vec![
                        extended::parameter_description(&param_oids),
                        BackendMessage::NoData,
                    ]
                }
                PreparedKind::Advisory(call) => {
                    let param_oids = crate::advisory::param_oids(&call, &declared);
                    session.set_param_oids(name, param_oids.clone());
                    vec![
                        extended::parameter_description(&param_oids),
                        crate::advisory::describe(&call, &[]),
                    ]
                }
                PreparedKind::Procedural(statement) => {
                    let param_oids = crate::procedural::param_oids(&statement, &declared);
                    // Stored on the statement and also described to the client.
                    session.set_param_oids(name, param_oids.clone());
                    vec![
                        extended::parameter_description(&param_oids),
                        crate::procedural::describe(&statement),
                    ]
                }
                PreparedKind::Utility(stmt) => {
                    vec![
                        extended::parameter_description(&[]),
                        crate::settings::describe(&stmt, &[]),
                    ]
                }
            }
        }
        b'P' => {
            let Some(portal) = session.portal(name) else {
                return vec![session.fail(query::error_response(
                    "34000",
                    &format!("portal \"{name}\" does not exist"),
                ))];
            };
            let stmt_name = portal.stmt_name.clone();
            let result_formats = portal.result_formats.clone();
            let Some(stmt) = session.statement(&stmt_name) else {
                return vec![session.fail(query::error_response(
                    "26000",
                    &format!("prepared statement \"{stmt_name}\" does not exist"),
                ))];
            };
            let parsed = stmt.parsed.clone();
            if let Err(denied) = authz::authorize(
                &ctx.schema,
                session.auth(),
                &authz::prepared_permissions(&parsed, &ctx.default_schema),
            ) {
                return vec![session.fail(denied)];
            }
            match parsed {
                PreparedKind::Dml(dml) => {
                    match crate::dml_general::describe(ctx, &dml, &[]).await {
                        Ok((_, Some(columns))) => {
                            vec![extended::describe_portal_rows(&columns, &result_formats)]
                        }
                        Ok((_, None)) => vec![BackendMessage::NoData],
                        Err(err) => vec![session.fail(err)],
                    }
                }
                PreparedKind::Select(select) => {
                    match describe_columns(ctx, session, &select).await {
                        Ok(columns) => {
                            vec![extended::describe_portal_rows(&columns, &result_formats)]
                        }
                        Err(err) => vec![err],
                    }
                }
                PreparedKind::Exprs(items) => {
                    let snapshot = read_snapshot(ctx, session);
                    let pending = match session.materialized_txn_writes() {
                        Ok(pending) => pending,
                        Err(err) => return vec![session.fail(err)],
                    };
                    let mut scalar_ctx = scalar_read_ctx(ctx, &snapshot, &pending);
                    scalar_ctx.timestamp_micros = session.timestamp_micros();
                    match query::execute_scalar_select(&items, scalar_ctx).await {
                        Ok(result) => {
                            vec![extended::describe_portal_rows(
                                &result.columns,
                                &result_formats,
                            )]
                        }
                        Err(err) => vec![session.fail(err)],
                    }
                }
                // DML portal: a RowDescription for INSERT RETURNING (under the
                // portal's result formats), else NoData. UPDATE/DELETE: NoData.
                PreparedKind::Insert(ins) => {
                    match query::describe_insert_returning(&ctx.schema, &ins, &ctx.default_schema) {
                        Ok(Some(columns)) => {
                            vec![extended::describe_portal_rows(&columns, &result_formats)]
                        }
                        Ok(None) => vec![BackendMessage::NoData],
                        Err(err) => vec![session.fail(err)],
                    }
                }
                PreparedKind::Utility(stmt) => {
                    vec![crate::settings::describe(&stmt, &result_formats)]
                }
                PreparedKind::Update(_) | PreparedKind::Delete(_) => {
                    vec![BackendMessage::NoData]
                }
                PreparedKind::Procedural(statement) => {
                    vec![crate::procedural::describe(&statement)]
                }
                PreparedKind::Advisory(call) => {
                    vec![crate::advisory::describe(&call, &result_formats)]
                }
            }
        }
        _ => vec![session.fail(query::error_response(
            "08P01",
            "Describe kind must be 'S' or 'P'",
        ))],
    }
}

/// Resolve the parameter type OIDs to advertise in `ParameterDescription`. For
/// each `$N`, prefer the client-declared OID when it is non-zero; otherwise
/// infer the type from the column the parameter is compared against (loading the
/// referenced tables to type-resolve). On failure, set the skip flag and return
/// the `ErrorResponse`.
async fn infer_param_oids(
    ctx: &QueryContext,
    session: &mut Session,
    stmt: &ferrosa_sql::SelectStmt,
    declared: &[i32],
) -> Result<Vec<i32>, BackendMessage> {
    // Type inference reads only the catalog's schemas, never its rows, so the
    // streaming providers opened here never touch storage.
    let (catalog, _scans) =
        match query::load_catalog(&ctx.engine, &ctx.schema, stmt, &ctx.default_schema).await {
            Ok(loaded) => loaded,
            Err(err) => return Err(session.fail(err)),
        };
    let inferred = match ferrosa_sql::infer_param_types(stmt, &catalog, &ctx.default_schema) {
        Ok(types) => types,
        Err(e) => return Err(session.fail(extended::describe_exec_error(&e))),
    };
    Ok(inferred
        .iter()
        .enumerate()
        .map(|(i, ty)| match declared.get(i).copied() {
            Some(oid) if oid != 0 => oid,
            _ => query::column_type_oid(*ty),
        })
        .collect())
}

/// Resolve a statement's output columns: load its tables, then call
/// `ferrosa_sql::describe` (no operators / no params). On failure, set the skip
/// flag and return the `ErrorResponse`.
async fn describe_columns(
    ctx: &QueryContext,
    session: &mut Session,
    stmt: &ferrosa_sql::SelectStmt,
) -> Result<Vec<ferrosa_sql::Column>, BackendMessage> {
    // Describe resolves columns from the catalog's schemas alone; no scan runs,
    // so no rows are read to answer it.
    let (catalog, _scans) =
        match query::load_catalog(&ctx.engine, &ctx.schema, stmt, &ctx.default_schema).await {
            Ok(loaded) => loaded,
            Err(err) => return Err(session.fail(err)),
        };
    match ferrosa_sql::describe(stmt, &catalog, &ctx.default_schema) {
        Ok(columns) => Ok(columns),
        Err(e) => Err(session.fail(extended::describe_exec_error(&e))),
    }
}

/// Handle `Execute`: run the bound query and emit its rows encoded per the
/// portal's result formats. A `SELECT` streams its `DataRow`s to `out` as the
/// executor yields them and stops at `max_rows` (0 = no limit) with
/// `PortalSuspended`, keeping the running query on the portal so the next
/// `Execute` continues where this one stopped. The returned messages are the
/// tail still to send (`CommandComplete`, `PortalSuspended`, or the
/// `ErrorResponse` that ended a failed query). On any error, set the skip flag.
/// (Does NOT emit `ReadyForQuery` — that follows `Sync`.)
pub(crate) async fn execute_portal_to<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    portal_name: &str,
    max_rows: i32,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    let mut scope = StatementScope::new(session, true);
    let result = execute_portal_scoped(ctx, scope.session, portal_name, max_rows, out).await;
    scope.finished = result.is_ok();
    result
}

async fn execute_portal_scoped<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    portal_name: &str,
    max_rows: i32,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    session.start_statement();
    if session.in_failed_txn() {
        return Ok(vec![session.fail(query::error_response(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        ))]);
    }
    let is_data_statement = session
        .portal(portal_name)
        .and_then(|portal| session.statement(&portal.stmt_name))
        .is_some_and(|stmt| {
            matches!(
                &stmt.parsed,
                PreparedKind::Select(_)
                    | PreparedKind::Exprs(_)
                    | PreparedKind::Insert(_)
                    | PreparedKind::Update(_)
                    | PreparedKind::Delete(_)
                    | PreparedKind::Dml(_)
            )
        });
    if session.in_txn() || !is_data_statement {
        return execute_portal_body(ctx, session, portal_name, max_rows, out).await;
    }
    let committer = match transaction_committer(ctx) {
        Ok(value) => value,
        Err(error) => return Ok(vec![session.fail(error)]),
    };
    if committer.is_none() {
        return execute_portal_body(ctx, session, portal_name, max_rows, out).await;
    }
    if let Err(error) = begin_implicit_transaction(ctx, session).await {
        return Ok(vec![session.fail(error)]);
    }

    let messages = execute_portal_body(ctx, session, portal_name, max_rows, out).await?;
    if messages
        .iter()
        .any(|message| matches!(message, BackendMessage::ErrorResponse { .. }))
    {
        session.end_txn();
        return Ok(messages);
    }

    let commit_messages = commit_txn(ctx, session).await;
    Ok(match commit_messages.first() {
        Some(BackendMessage::CommandComplete { tag }) if tag == "COMMIT" => messages,
        Some(BackendMessage::ErrorResponse { .. }) => {
            session.mark_error();
            commit_messages
        }
        _ => {
            session.mark_error();
            vec![query::error_response(
                "58000",
                "implicit PostgreSQL transaction did not commit",
            )]
        }
    })
}

/// Route a portal to the streaming `SELECT` path or the bounded-reply path.
async fn execute_portal_body<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    portal_name: &str,
    max_rows: i32,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    // PostgreSQL answers a portal already run to its end with its completion
    // tag and nothing else. Re-running it would return a query's rows again,
    // or apply a DML statement a second time.
    if let Some(tag) = session.finished_tag(portal_name) {
        return Ok(vec![BackendMessage::CommandComplete {
            tag: tag.to_string(),
        }]);
    }
    let is_select = session
        .portal(portal_name)
        .and_then(|portal| session.statement(&portal.stmt_name))
        .is_some_and(|stmt| matches!(&stmt.parsed, PreparedKind::Select(_)));
    if is_select {
        return execute_select_portal(ctx, session, portal_name, max_rows, out).await;
    }
    let general_dml = session
        .portal(portal_name)
        .and_then(|portal| session.statement(&portal.stmt_name))
        .is_some_and(|stmt| matches!(&stmt.parsed, PreparedKind::Dml(_)));
    let messages = if general_dml {
        execute_dml_portal(ctx, session, portal_name, out).await?
    } else {
        execute_portal_inner(ctx, session, portal_name).await
    };
    let succeeded = !messages
        .iter()
        .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }));
    let tag = messages.iter().rev().find_map(|m| match m {
        BackendMessage::CommandComplete { tag } => Some(tag.clone()),
        _ => None,
    });
    if let (true, Some(tag)) = (succeeded, tag) {
        session.finish(portal_name.to_string(), tag);
    }
    Ok(messages)
}

/// Execute a portal bound to a general `UPDATE`/`DELETE`: record its reads,
/// then run it against the session's transaction. `RETURNING` rows stream to
/// `out` after every write succeeded.
async fn execute_dml_portal<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    portal_name: &str,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    let Some(portal) = session.portal(portal_name) else {
        return Ok(vec![session.fail(query::error_response(
            "34000",
            &format!("portal \"{portal_name}\" does not exist"),
        ))]);
    };
    let (params, result_formats) = (portal.params.clone(), portal.result_formats.clone());
    let parsed = session
        .statement(&portal.stmt_name)
        .map(|s| s.parsed.clone());
    let Some(PreparedKind::Dml(dml)) = parsed else {
        return Ok(vec![session.fail(query::error_response(
            "26000",
            "the portal's prepared statement is not a general UPDATE/DELETE",
        ))]);
    };
    if let Err(denied) = authz::authorize(
        &ctx.schema,
        session.auth(),
        &authz::prepared_permissions(&PreparedKind::Dml(dml.clone()), &ctx.default_schema),
    ) {
        session.mark_txn_failed();
        return Ok(vec![session.fail(denied)]);
    }
    if let Some(error) = expired_transaction_error(ctx, session) {
        session.mark_txn_failed();
        return Ok(vec![session.fail(error)]);
    }
    if let Err(error) = track_select_reads(ctx, session, &dml.read_select()) {
        session.mark_txn_failed();
        return Ok(vec![session.fail(error)]);
    }
    let returning = query::ReturningOpts {
        with_row_description: false,
        result_formats: &result_formats,
    };
    let msgs = execute_general_dml_firing(ctx, session, &dml, params, returning, out, 0).await?;
    Ok(execute_dml(session, msgs))
}

/// Run a general `UPDATE`/`DELETE` in the session's transaction, then fire the AFTER ROW
/// triggers of the rows it updated (D13), before returning.
pub(crate) async fn execute_general_dml_firing<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    dml: &ferrosa_sql::DmlStmt,
    params: Vec<ferrosa_sql::Value>,
    returning: query::ReturningOpts<'_>,
    out: &mut O,
    depth: usize,
) -> std::io::Result<Vec<BackendMessage>> {
    let events = std::sync::Mutex::new(crate::procedural::triggers::RowEvents::default());
    let snapshot = read_snapshot(ctx, session);
    let mut env = read_env(ctx, &snapshot);
    env.timestamp_micros = session.timestamp_micros();
    let run = crate::dml_general::DmlRun {
        env,
        params,
        returning,
        row_events: Some(&events),
    };
    let txn = if session.in_txn() {
        Some(session.txn_writes_mut())
    } else {
        None
    };
    let msgs = crate::dml_general::execute_general_dml(run, dml, txn, out).await?;
    if msgs
        .iter()
        .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
    {
        return Ok(msgs);
    }
    let Ok(events) = events.into_inner() else {
        return Ok(vec![query::error_response(
            "XX000",
            "trigger event queue lock poisoned",
        )]);
    };
    Ok(
        match crate::procedural::triggers::fire(ctx, session, events, depth).await {
            Ok(()) => msgs,
            Err(error) => vec![error],
        },
    )
}

/// The `SELECT` a portal is bound to, with its bound parameters.
fn portal_select(
    session: &Session,
    portal_name: &str,
) -> Option<(Box<ferrosa_sql::SelectStmt>, Vec<ferrosa_sql::Value>)> {
    let portal = session.portal(portal_name)?;
    let stmt = session.statement(&portal.stmt_name)?;
    match &stmt.parsed {
        PreparedKind::Select(select) => Some((select.clone(), portal.params.clone())),
        PreparedKind::Exprs(_)
        | PreparedKind::Insert(_)
        | PreparedKind::Update(_)
        | PreparedKind::Delete(_)
        | PreparedKind::Dml(_)
        | PreparedKind::Utility(_)
        | PreparedKind::Procedural(_)
        | PreparedKind::Advisory(_) => None,
    }
}

/// Start a portal's `SELECT`: check the snapshot, record the read, load the
/// tables and launch the executor.
async fn open_portal_stream(
    ctx: &QueryContext,
    session: &mut Session,
    portal_name: &str,
) -> Result<ResultStream, BackendMessage> {
    let Some((select, params)) = portal_select(session, portal_name) else {
        return Err(query::error_response(
            "34000",
            &format!("portal \"{portal_name}\" does not exist"),
        ));
    };
    if let Some(error) = expired_transaction_error(ctx, session) {
        session.mark_txn_failed();
        return Err(error);
    }
    if let Err(error) = track_select_reads(ctx, session, &select) {
        session.mark_txn_failed();
        return Err(error);
    }
    // Read-your-own-writes: a portal SELECT inside the open transaction must see
    // its own uncommitted rows, so decode the staged write-set into resident
    // writes the stream reader folds into the scan. The COMMIT path does NOT do
    // this — it consumes the staging as a stream.
    let pending = match session.materialized_txn_writes() {
        Ok(pending) => pending,
        Err(error) => {
            session.mark_txn_failed();
            return Err(error);
        }
    };
    let snapshot = read_snapshot(ctx, session);
    query::open_select_stream(
        read_env(ctx, &snapshot),
        *select,
        Some(pending.as_slice()),
        params,
        Some(session.txn_writes().ddl_batch()),
    )
    .await
}

/// Start a `SELECT` inside the session's transaction, as a portal does (snapshot liveness,
/// read-set tracking, read-your-own-writes), with `params` bound. The PL/pgSQL host's `query`.
pub(crate) async fn open_session_select(
    ctx: &QueryContext,
    session: &mut Session,
    select: ferrosa_sql::SelectStmt,
    params: Vec<ferrosa_sql::Value>,
) -> Result<ResultStream, BackendMessage> {
    if let Some(error) = expired_transaction_error(ctx, session) {
        session.mark_txn_failed();
        return Err(error);
    }
    if let Err(error) = track_select_reads(ctx, session, &select) {
        session.mark_txn_failed();
        return Err(error);
    }
    let pending = session.materialized_txn_writes()?;
    let snapshot = read_snapshot(ctx, session);
    query::open_select_stream(
        read_env(ctx, &snapshot),
        select,
        Some(pending.as_slice()),
        params,
        Some(session.txn_writes().ddl_batch()),
    )
    .await
}

/// Evaluate a no-`FROM` expression select in the session (its snapshot and own writes).
pub(crate) async fn scalar_select(
    ctx: &QueryContext,
    session: &mut Session,
    items: &[ferrosa_sql::ScalarItem],
) -> Result<ferrosa_sql::QueryResult, BackendMessage> {
    let snapshot = read_snapshot(ctx, session);
    let pending = session.materialized_txn_writes()?;
    let mut scalar_ctx = scalar_read_ctx(ctx, &snapshot, &pending);
    scalar_ctx.timestamp_micros = session.timestamp_micros();
    query::execute_scalar_select(items, scalar_ctx).await
}

/// Run a statement for its effect inside the session's open transaction, with `params` bound:
/// the PL/pgSQL host's `execute`. DML takes its parameters as a portal's would; any other
/// statement goes through the simple-query dispatch (so DDL meets the same rules it meets
/// from a client).
pub(crate) async fn execute_in_session(
    ctx: &QueryContext,
    session: &mut Session,
    statement: ferrosa_sql::Statement,
    params: Vec<ferrosa_sql::Value>,
    depth: usize,
) -> Vec<BackendMessage> {
    use ferrosa_sql::Statement;
    if let Some(error) = expired_transaction_error(ctx, session) {
        session.mark_txn_failed();
        return vec![error];
    }
    match statement {
        Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) => {
            let opts = query::ReturningOpts {
                with_row_description: false,
                result_formats: &[],
            };
            execute_dml_firing(ctx, session, &statement, &params, opts, depth).await
        }
        Statement::Dml(dml) => {
            let opts = query::ReturningOpts {
                with_row_description: false,
                result_formats: &[],
            };
            let mut sink: Vec<BackendMessage> = Vec::new();
            match execute_general_dml_firing(ctx, session, &dml, params, opts, &mut sink, depth)
                .await
            {
                Ok(mut tail) => {
                    sink.append(&mut tail);
                    sink
                }
                Err(error) => vec![query::error_response(
                    "58000",
                    &format!("in-memory reply sink failed: {error}"),
                )],
            }
        }
        other if params.is_empty() => {
            let mut sink: Vec<BackendMessage> = Vec::new();
            match run_data_statement(ctx, session, false, other, &mut sink).await {
                Ok(mut tail) => {
                    sink.append(&mut tail);
                    sink
                }
                Err(error) => vec![query::error_response(
                    "58000",
                    &format!("in-memory reply sink failed: {error}"),
                )],
            }
        }
        _ => vec![query::error_response(
            "0A000",
            "parameters are bound only into SELECT, INSERT, UPDATE and DELETE",
        )],
    }
}

/// Whether a DML statement writes a table that has triggers (D13).
pub(crate) fn writes_triggered_table(
    ctx: &QueryContext,
    statement: &ferrosa_sql::Statement,
) -> bool {
    let table = match statement {
        ferrosa_sql::Statement::Insert(ins) => &ins.table,
        ferrosa_sql::Statement::Update(upd) => &upd.table,
        ferrosa_sql::Statement::Dml(dml) => &dml.target,
        _ => return false,
    };
    let keyspace = table.schema.as_deref().unwrap_or(&ctx.default_schema);
    ctx.schema
        .snapshot()
        .tables
        // The schema map is keyed by owned names.
        .get(&(keyspace.to_string(), table.table.clone()))
        .is_some_and(crate::procedural::triggers::has_triggers)
}

/// Run INSERT/UPDATE/DELETE in the session's transaction, then fire the AFTER ROW triggers of
/// the rows it wrote (D13), before returning. A trigger failure fails the statement.
pub(crate) async fn execute_dml_firing(
    ctx: &QueryContext,
    session: &mut Session,
    statement: &ferrosa_sql::Statement,
    params: &[ferrosa_sql::Value],
    opts: query::ReturningOpts<'_>,
    depth: usize,
) -> Vec<BackendMessage> {
    let events = std::sync::Mutex::new(crate::procedural::triggers::RowEvents::default());
    let timestamp_micros = session.timestamp_micros();
    let txn = if session.in_txn() {
        Some(session.txn_writes_mut())
    } else {
        None
    };
    let context = query::DmlContext {
        timestamp_micros,
        row_events: Some(&events),
        ..dml_context(ctx, txn)
    };
    let messages = match statement {
        ferrosa_sql::Statement::Insert(ins) => {
            query::execute_insert(context, ins, params, opts).await
        }
        ferrosa_sql::Statement::Update(upd) => query::execute_update(context, upd, params).await,
        ferrosa_sql::Statement::Delete(del) => query::execute_delete(context, del, params).await,
        _ => vec![query::error_response(
            "XX000",
            "internal error: a non-DML statement reached the trigger path",
        )],
    };
    if messages
        .iter()
        .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
    {
        return messages;
    }
    let events = match events.into_inner() {
        Ok(events) => events,
        Err(_) => {
            return vec![query::error_response(
                "XX000",
                "trigger event queue lock poisoned",
            )]
        }
    };
    match crate::procedural::triggers::fire(ctx, session, events, depth).await {
        Ok(()) => messages,
        Err(error) => vec![error],
    }
}

/// Execute a portal bound to a `SELECT`, resuming its suspended query if it has
/// one and starting it otherwise.
async fn execute_select_portal<O: ReplySink>(
    ctx: &QueryContext,
    session: &mut Session,
    portal_name: &str,
    max_rows: i32,
    out: &mut O,
) -> std::io::Result<Vec<BackendMessage>> {
    let (mut stream, slot) = match session.take_run(portal_name) {
        Some(PortalRun::Suspended(query)) => (query.stream, Some(query.slot)),
        Some(PortalRun::Finished(tag)) => {
            // Answered in `execute_portal_body`; kept for the exhaustive match.
            session.finish(portal_name.to_string(), tag.clone());
            return Ok(vec![BackendMessage::CommandComplete { tag }]);
        }
        Some(PortalRun::Closed(error)) => {
            session.close_run(portal_name.to_string(), error.clone());
            return Ok(vec![session.fail(error)]);
        }
        None => {
            // A portal that may suspend (`max_rows` set) takes its place
            // under the connection and node limits BEFORE it runs, so a
            // refusal reaches the client before any `DataRow`, as PostgreSQL
            // refuses a resource limit before output. If it completes
            // without suspending, the place is given back.
            let slot = if max_rows > 0 {
                match session.admit_suspension(&ctx.portals) {
                    Ok(slot) => Some(slot),
                    Err(refusal) => {
                        session.close_run(portal_name.to_string(), refusal.clone());
                        return Ok(vec![session.fail(refusal)]);
                    }
                }
            } else {
                None
            };
            match open_portal_stream(ctx, session, portal_name).await {
                Ok(stream) => (stream, slot),
                Err(error) => return Ok(vec![session.fail(error)]),
            }
        }
    };
    let result_formats = session
        .portal(portal_name)
        .map(|portal| portal.result_formats.clone())
        .unwrap_or_default();
    if result_formats.len() > 1 && result_formats.len() != stream.columns().len() {
        return Ok(vec![session.fail(query::error_response(
            "08P01",
            "Bind result format count must be zero, one, or match the result column count",
        ))]);
    }
    let limit = usize::try_from(max_rows).ok().filter(|n| *n > 0);
    let end = stream.pump(limit, &result_formats, out).await?;
    match &end {
        PumpEnd::Suspended => {
            // Only an Execute with `max_rows` suspends, and every such
            // Execute holds its place (taken above, or kept from before).
            let Some(slot) = slot else {
                unreachable!("a portal suspended without max_rows");
            };
            session.park(
                portal_name.to_string(),
                stream,
                slot,
                std::time::Instant::now(),
            );
        }
        // Skip the rest of the sequence until Sync (PostgreSQL semantics).
        PumpEnd::Failed(_) => session.mark_error(),
        // A further Execute returns no rows: "SELECT 0".
        PumpEnd::Complete { .. } => session.finish(portal_name.to_string(), "SELECT 0".into()),
    }
    Ok(end.into_messages())
}

async fn execute_portal_inner(
    ctx: &QueryContext,
    session: &mut Session,
    portal_name: &str,
) -> Vec<BackendMessage> {
    let Some(portal) = session.portal_for_execution(portal_name) else {
        return vec![session.fail(query::error_response(
            "34000",
            &format!("portal \"{portal_name}\" does not exist"),
        ))];
    };
    let stmt_name = &portal.stmt_name;
    let params = &portal.params;
    let result_formats = &portal.result_formats;

    let Some(stmt) = session.statement(stmt_name) else {
        return vec![session.fail(query::error_response(
            "26000",
            &format!("prepared statement \"{stmt_name}\" does not exist"),
        ))];
    };
    let parsed = stmt.parsed.clone();

    // t_e1c819ad: authorize the portal's statement before it executes.
    if let Err(denied) = authz::authorize(
        &ctx.schema,
        session.auth(),
        &authz::prepared_permissions(&parsed, &ctx.default_schema),
    ) {
        session.mark_txn_failed();
        return vec![session.fail(denied)];
    }

    if let Some(error) = expired_transaction_error(ctx, session) {
        session.mark_txn_failed();
        return vec![session.fail(error)];
    }

    let timestamp_micros = session.timestamp_micros();
    match parsed {
        // Routed to `execute_dml_portal` before this point.
        PreparedKind::Dml(_) => vec![session.fail(query::error_response(
            "XX000",
            "internal error: a general UPDATE/DELETE portal reached the bounded path",
        ))],
        // Routed to `execute_select_portal` before this point.
        PreparedKind::Select(_) => vec![session.fail(query::error_response(
            "XX000",
            "internal error: a SELECT portal reached the non-streaming path",
        ))],
        // No-FROM expression select: no tables, no params. Evaluate and render.
        PreparedKind::Exprs(items) => {
            let snapshot = read_snapshot(ctx, session);
            let pending = match session.materialized_txn_writes() {
                Ok(pending) => pending,
                Err(err) => return vec![session.fail(err)],
            };
            let mut scalar_ctx = scalar_read_ctx(ctx, &snapshot, &pending);
            scalar_ctx.timestamp_micros = session.timestamp_micros();
            match query::execute_scalar_select(&items, scalar_ctx).await {
                Ok(result) => {
                    let msgs = query::render_execute_result(Ok(result), result_formats);
                    if matches!(msgs.first(), Some(BackendMessage::ErrorResponse { .. })) {
                        session.mark_error();
                    }
                    msgs
                }
                Err(msg) => vec![session.fail(msg)],
            }
        }
        // Parameterized DML over the extended protocol. The bound params drive
        // `$N` substitution; the Execute path omits the leading RowDescription
        // for INSERT RETURNING (the client learned columns from Describe). In an
        // open transaction the write is BUFFERED into the session write-set
        // (`Some(txn_writes_mut())`) and committed atomically via PostgreSQL
        // MVCC at COMMIT; autocommit (no open txn) applies immediately. A failed DML
        // poisons the transaction (`execute_dml`).
        PreparedKind::Insert(ins) => {
            // Extended Execute: no leading RowDescription for RETURNING (sent at
            // Describe time); rows honor the portal's result formats. AFTER ROW
            // triggers (D13) fire before the result returns.
            let returning_opts = query::ReturningOpts {
                with_row_description: false,
                result_formats,
            };
            let statement = ferrosa_sql::Statement::Insert(ins);
            let msgs =
                execute_dml_firing(ctx, session, &statement, params, returning_opts, 0).await;
            execute_dml(session, msgs)
        }
        PreparedKind::Update(upd) => {
            let returning_opts = query::ReturningOpts {
                with_row_description: false,
                result_formats,
            };
            let statement = ferrosa_sql::Statement::Update(upd);
            let msgs =
                execute_dml_firing(ctx, session, &statement, params, returning_opts, 0).await;
            execute_dml(session, msgs)
        }
        PreparedKind::Advisory(call) => {
            let msgs =
                crate::advisory::execute(ctx, session, &call, params, result_formats, false).await;
            if msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
            {
                session.mark_txn_failed();
                session.mark_error();
            }
            msgs
        }
        PreparedKind::Procedural(statement) => {
            let msgs = crate::procedural::execute(
                ctx,
                session,
                *statement,
                params,
                crate::procedural::Protocol::Extended,
            )
            .await;
            if msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
            {
                session.mark_error();
            }
            msgs
        }
        PreparedKind::Delete(del) => {
            let txn = if session.in_txn() {
                Some(session.txn_writes_mut())
            } else {
                None
            };
            let msgs = query::execute_delete(
                query::DmlContext {
                    timestamp_micros,
                    ..dml_context(ctx, txn)
                },
                &del,
                params,
            )
            .await;
            execute_dml(session, msgs)
        }
        // DDL over the extended protocol: the simple-query executor, inside the open
        // transaction when there is one. A failure poisons the transaction like DML's.
        PreparedKind::Utility(stmt) => {
            if let Some(messages) = crate::settings::execute(session, &stmt, false) {
                return execute_dml(session, messages);
            }
            if let ferrosa_sql::Statement::CreateExtension { if_not_exists } = stmt.as_ref() {
                let msgs = crate::pg_extension::execute(ctx, session, *if_not_exists).await;
                return execute_dml(session, msgs);
            }
            if let ferrosa_sql::Statement::Lock(lock) = stmt.as_ref() {
                let msgs = crate::lock::lock_tables(ctx, session, lock).await;
                return execute_dml(session, msgs);
            }
            let snapshot = read_snapshot(ctx, session);
            let mut env = read_env(ctx, &snapshot);
            env.timestamp_micros = timestamp_micros;
            // Inside any transaction — an explicit block or the pipeline's implicit one — the
            // DDL is buffered and replayed at COMMIT / Sync (`ddl_txn`).
            let txn = if session.in_txn() {
                Some(session.txn_writes_mut())
            } else {
                None
            };
            let msgs = query::execute_utility(env, *stmt, txn).await;
            execute_dml(session, msgs)
        }
    }
}

/// Post-process a DML executor's messages for the extended Execute path: if it
/// produced an `ErrorResponse`, set the skip-until-Sync flag AND poison the
/// transaction (so a failed statement inside a `BEGIN` block can never be
/// committed — the same fail-loud rule the simple-query path applies). Returns
/// the messages unchanged.
fn execute_dml(session: &mut Session, msgs: Vec<BackendMessage>) -> Vec<BackendMessage> {
    if msgs
        .iter()
        .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
    {
        session.mark_error();
        session.mark_txn_failed();
    }
    msgs
}

/// SQLSTATE for a codec-level framing error (always a protocol violation).
fn codec_sqlstate(_err: &CodecError) -> &'static str {
    "08P01" // protocol_violation
}

/// Accept loop: serve Postgres connections from `listener`, one spawned task per
/// connection, until the listener errors. Each connection shares the auth
/// `store` and the query `ctx` (storage + schema).
pub async fn serve<S>(
    listener: TcpListener,
    store: Arc<S>,
    ctx: Arc<QueryContext>,
    tls: PgTls,
) -> std::io::Result<()>
where
    S: VerifierStore + Send + Sync + 'static,
{
    tracing::info!(
        offers_tls = tls.offers_tls(),
        requires_tls = tls.requires_tls(),
        "PostgreSQL listener TLS posture"
    );
    let tls = Arc::new(tls);
    crate::pg_extension::recover(&ctx).await?;
    ctx.mvcc.attach_schema(ctx.schema.clone());
    let _snapshot_reaper = crate::mvcc::MvccManager::spawn_snapshot_reaper(ctx.mvcc.clone());
    // Install the MVCC observer before any connection can run, and via the
    // node's Accord-state slot rather than a committer: at this point the node
    // has not formed a cluster yet, and the observer must be present when it
    // does.
    ctx.accord
        .register_observer(ctx.mvcc.clone())
        .map_err(std::io::Error::other)?;
    crate::create_recovery::start(Arc::downgrade(&ctx));
    loop {
        let (stream, peer) = listener.accept().await?;
        // Disable Nagle. A PostgreSQL front end answers one statement with
        // several small batches (RowDescription, DataRow, CommandComplete,
        // ReadyForQuery), and each batch is its own write. With Nagle on, the
        // second and later segments wait for the peer's delayed ACK (~40ms on
        // Linux), so every statement pays a fixed penalty on a real network.
        // Measured: ~46ms per statement over Fly 6PN, including `SELECT 1`,
        // while the same binary on loopback answers `SELECT 1` in ~70us and
        // real PostgreSQL (which sets TCP_NODELAY) answers it over the same
        // path in ~0.4ms.
        if let Err(error) = stream.set_nodelay(true) {
            tracing::debug!(%peer, %error, "could not set TCP_NODELAY on PostgreSQL socket");
        }
        let store = Arc::clone(&store);
        let ctx = Arc::clone(&ctx);
        let tls = Arc::clone(&tls);
        tokio::spawn(async move {
            if let Err(error) = handle_connection(stream, store, ctx, &tls).await {
                tracing::warn!(%peer, %error, "PostgreSQL connection ended with an I/O error");
            }
        });
    }
}

/// PostgreSQL MVCC transaction behavior (FMEA PG-1): a `BEGIN`/`COMMIT` block
/// buffers its DML and commits through the local MVCC manager. ROLLBACK discards
/// the buffer. These tests do not establish cluster-wide commit ordering.
#[cfg(test)]
pub(crate) mod txn_atomicity_tests {
    use super::*;
    use crate::extended::Session;
    use ferrosa_common::timeuuid::SYNTHETIC_KEY_COLUMN;
    use ferrosa_schema::{
        AuthContext, AuthMethod, ClusteringOrder, ColumnKind, ColumnMetadata, DeploymentMode,
        EnvSecretsProvider, KeyspaceMetadata, PasswordHasher, PasswordPolicy, RateLimitConfig,
        ReplicationParams, SchemaConfig, TableMetadata, TableParams, TestAuditSink,
    };
    use ferrosa_storage::{
        CommitLogConfig, CompactionConfig, StorageEngineConfig, SyncStrategyConfig,
    };
    use indexmap::IndexMap;
    use std::collections::{HashMap, HashSet};
    use std::path::Path;
    use std::time::Duration;
    use uuid::Uuid;

    /// The whole reply of a simple query as one value: streamed messages, then
    /// the tail. These tests read small results and want them collected.
    async fn execute_simple(
        ctx: &QueryContext,
        session: &mut Session,
        sql: &str,
    ) -> Vec<BackendMessage> {
        let mut messages: Vec<BackendMessage> = Vec::new();
        let tail = execute_simple_to(ctx, session, sql, &mut messages)
            .await
            .expect("an in-memory sink cannot fail");
        messages.extend(tail);
        messages
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn held_local_sync_keeps_the_sql_worker_available_without_acknowledging() {
        let (_dir, ctx) = make_ctx().await;
        let hold = ctx.engine.commit_log_sync_faults_for_test().hold_next();
        let writer = tokio::spawn(async move {
            let mut session = Session::new(superuser());
            execute_simple(&ctx, &mut session, "INSERT INTO kv (k,v) VALUES ('p','v')").await
        });
        // The runtime's only worker is inside the synchronous commit. A second
        // connection must still be schedulable while the device is stalled.
        let started = hold.wait_entered(Duration::from_secs(10));
        let (tx, rx) = std::sync::mpsc::channel();
        tokio::spawn(async move {
            let _ = tx.send(());
        });
        let progressed = rx.recv_timeout(Duration::from_secs(3)).is_ok();
        let early = writer.is_finished();
        hold.release();
        let reply = writer.await.unwrap();
        assert!(started && !early, "commit must wait for the device");
        assert!(progressed, "local fsync monopolized the runtime worker");
        assert!(
            reply
                .iter()
                .any(|m| matches!(m, BackendMessage::CommandComplete { .. })),
            "{reply:?}"
        );
    }

    #[tokio::test]
    async fn sql_mix_cost_simple_point_select() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "INSERT INTO kv (k,v) VALUES ('p','v')").await;
        crate::mvcc::PUBLICATIONS.set(0);
        crate::catalog::PG_PARSES.set(0);
        let result = execute_simple(&ctx, &mut session, "SELECT v FROM kv WHERE k = 'p'").await;
        assert!(
            result
                .iter()
                .any(|msg| matches!(msg, BackendMessage::DataRow { .. })),
            "{result:?}"
        );
        let counts = (
            crate::catalog::PG_PARSES.get(),
            crate::mvcc::PUBLICATIONS.get(),
        );
        assert!(
            counts.0 == 1 && counts.1 <= 3,
            "parses and MVCC publications: {counts:?}"
        );
    }

    /// The whole reply of an unlimited `Execute`, collected.
    async fn execute_portal(
        ctx: &QueryContext,
        session: &mut Session,
        portal_name: &str,
    ) -> Vec<BackendMessage> {
        let mut messages: Vec<BackendMessage> = Vec::new();
        let tail = execute_portal_to(ctx, session, portal_name, 0, &mut messages)
            .await
            .expect("an in-memory sink cannot fail");
        messages.extend(tail);
        messages
    }

    fn schema_config() -> SchemaConfig {
        SchemaConfig {
            hasher: PasswordHasher::Bcrypt { cost: 4 },
            password_policy: PasswordPolicy::permissive(),
            auth_method: AuthMethod::Password,
            rate_limit: RateLimitConfig::default(),
            audit_sink: Box::new(TestAuditSink::new()),
            secrets: Box::new(EnvSecretsProvider),
            mode: DeploymentMode::Development,
        }
    }

    pub(crate) fn superuser() -> AuthContext {
        AuthContext {
            role: "cassandra".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    fn column(name: &str, kind: ColumnKind, ty: &str) -> ColumnMetadata {
        ColumnMetadata {
            name: name.to_string(),
            kind,
            position: 0,
            column_type: ty.to_string(),
            clustering_order: ClusteringOrder::None,
            mask: None,
            char_width: None,
        }
    }

    fn schema_with_kv() -> Schema {
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        let auth = superuser();
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &auth,
            )
            .expect("create keyspace public");
        let mut cols = IndexMap::new();
        cols.insert(
            "k".to_string(),
            column("k", ColumnKind::PartitionKey, "text"),
        );
        cols.insert("v".to_string(), column("v", ColumnKind::Regular, "text"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "kv".to_string(),
                    id: Uuid::new_v4(),
                    columns: cols,
                    partition_key: vec!["k".to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .expect("create table kv");
        schema
    }

    fn engine_config(dir: &Path) -> StorageEngineConfig {
        StorageEngineConfig {
            commit_log: CommitLogConfig {
                segment_size: 256 * 1024,
                max_segment_age: Duration::from_secs(60),
                sync_strategy: SyncStrategyConfig::Batch,
                batch: Default::default(),
                log_dir: dir.join("commitlog"),
                checkpoint_dir: dir.join("commitlog"),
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
            max_pending_replay_mutations_without_schema: 1024,
            memtable_num_shards: 64,
            cache_hot_window_secs: 900,
            write_verify: false,
        }
    }

    fn kv_storage_schema() -> ferrosa_common::schema::TableSchema {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        TableSchema {
            keyspace: "public".to_string(),
            table: "kv".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "v".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        }
    }

    pub(crate) fn ctx_with(engine: Arc<StorageEngine>, schema: Arc<Schema>) -> QueryContext {
        QueryContext {
            procedural: Default::default(),
            cluster_read: Default::default(),
            engine,
            schema,
            default_schema: "public".to_string(),
            mvcc: Arc::new(MvccManager::default()),
            accord: AccordAccess::disabled(),
            ddl: None,
            jsonb_limits: crate::jsonb_wire::test_limits(),
            portals: Default::default(),
        }
    }

    pub(crate) async fn make_ctx() -> (tempfile::TempDir, QueryContext) {
        let dir = tempfile::tempdir().unwrap();
        let engine = StorageEngine::new(engine_config(dir.path()), None).unwrap();
        engine.register_table(kv_storage_schema()).unwrap();
        let ctx = ctx_with(Arc::new(engine), Arc::new(schema_with_kv()));
        (dir, ctx)
    }

    // A load probe must not inherit the tiny segments and flush limits
    // that exercise rollover in the protocol tests.
    pub(crate) async fn make_load_ctx() -> (tempfile::TempDir, QueryContext) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = engine_config(dir.path());
        config.commit_log.segment_size = CommitLogConfig::default().segment_size;
        config.flush_threshold_bytes = ferrosa_storage::engine::DEFAULT_FLUSH_THRESHOLD_BYTES;
        let engine = StorageEngine::new(config, None).unwrap();
        engine.register_table(kv_storage_schema()).unwrap();
        let ctx = ctx_with(Arc::new(engine), Arc::new(schema_with_kv()));
        (dir, ctx)
    }

    /// `make_ctx` for a table whose partition key is the synthetic `_sys_ck_` column —
    /// the shape `ddl::plan_create_table` produces for a `CREATE TABLE` with no
    /// `PRIMARY KEY`. `public.sk(_sys_ck_ uuid, v text)`, keyed on `_sys_ck_`. The key
    /// column is invisible to the client, so every INSERT/COPY row must have one minted.
    pub(crate) async fn make_ctx_synthetic_key() -> (tempfile::TempDir, QueryContext) {
        let dir = tempfile::tempdir().unwrap();
        let engine = StorageEngine::new(engine_config(dir.path()), None).unwrap();
        engine
            .register_table(synthetic_key_storage_schema())
            .unwrap();
        let ctx = ctx_with(Arc::new(engine), Arc::new(schema_with_synthetic_key()));
        (dir, ctx)
    }

    fn synthetic_key_storage_schema() -> ferrosa_common::schema::TableSchema {
        use ferrosa_common::schema::{ColumnDefinition, TableSchema};
        TableSchema {
            keyspace: "public".to_string(),
            table: "sk".to_string(),
            key_type: "org.apache.cassandra.db.marshal.UUIDType".to_string(),
            clustering_columns: vec![],
            static_columns: vec![],
            regular_columns: vec![ColumnDefinition {
                name: "v".to_string(),
                type_name: "org.apache.cassandra.db.marshal.UTF8Type".to_string(),
            }],
            extensions: Default::default(),
        }
    }

    /// `public.sk`, whose partition key is the synthetic `_sys_ck_` column of type `uuid`
    /// — the shape `plan_create_table` produces for a PK-less table.
    fn schema_with_synthetic_key() -> Schema {
        let schema = Schema::new(schema_config()).expect("schema bootstraps");
        let auth = superuser();
        schema
            .create_keyspace(
                KeyspaceMetadata {
                    name: "public".to_string(),
                    durable_writes: true,
                    replication: ReplicationParams {
                        strategy: "SimpleStrategy".to_string(),
                        options: {
                            let mut o = HashMap::new();
                            o.insert("replication_factor".to_string(), "1".to_string());
                            o
                        },
                    },
                },
                &auth,
            )
            .expect("create keyspace public");
        let mut cols = IndexMap::new();
        cols.insert(
            SYNTHETIC_KEY_COLUMN.to_string(),
            column(SYNTHETIC_KEY_COLUMN, ColumnKind::PartitionKey, "uuid"),
        );
        cols.insert("v".to_string(), column("v", ColumnKind::Regular, "text"));
        schema
            .create_table(
                TableMetadata {
                    keyspace: "public".to_string(),
                    name: "sk".to_string(),
                    id: Uuid::new_v4(),
                    columns: cols,
                    partition_key: vec![SYNTHETIC_KEY_COLUMN.to_string()],
                    clustering_key: vec![],
                    params: TableParams::default(),
                    flags: HashSet::new(),
                    extensions: HashMap::new(),
                    is_system: false,
                },
                &auth,
            )
            .expect("create table sk");
        schema
    }

    /// Every DISTINCT synthetic key visible through `SELECT _sys_ck_ FROM sk`, as its
    /// 16 raw bytes. The synthetic key is invisible to `SELECT *`; naming it returns it.
    pub(crate) async fn synthetic_keys(ctx: &QueryContext) -> Vec<Vec<u8>> {
        let msgs = query::execute_query(
            &ctx.engine,
            &ctx.schema,
            "SELECT _sys_ck_ FROM sk",
            &ctx.default_schema,
            &ctx.jsonb_limits,
            None,
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "SELECT _sys_ck_ failed: {msgs:?}"
        );
        msgs.iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some(columns[0].clone().unwrap_or_default()),
                _ => None,
            })
            .collect()
    }

    /// The `v` values visible through `SELECT v FROM sk`, in read order.
    pub(crate) async fn synthetic_values(ctx: &QueryContext) -> Vec<String> {
        let msgs = query::execute_query(
            &ctx.engine,
            &ctx.schema,
            "SELECT v FROM sk",
            &ctx.default_schema,
            &ctx.jsonb_limits,
            None,
        )
        .await;
        msgs.iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => Some(
                    String::from_utf8_lossy(columns[0].as_deref().unwrap_or_default()).into_owned(),
                ),
                _ => None,
            })
            .collect()
    }

    /// `make_ctx` with hard write admission enabled, so a client can fill the
    /// buffer and be refused. The flush threshold is raised out of the way so a
    /// background flush cannot drain the memtable mid-test.
    async fn make_ctx_with_write_admission(
        backpressure_bytes: u64,
    ) -> (tempfile::TempDir, QueryContext) {
        let dir = tempfile::tempdir().unwrap();
        let mut config = engine_config(dir.path());
        config.memtable_backpressure_bytes = backpressure_bytes;
        config.flush_threshold_bytes = 1 << 30;
        let engine = StorageEngine::new(config, None).unwrap();
        engine.register_table(kv_storage_schema()).unwrap();
        let ctx = ctx_with(Arc::new(engine), Arc::new(schema_with_kv()));
        (dir, ctx)
    }

    /// Rows visible for key `k`, read back through the `execute_query` SELECT
    /// path with no transaction buffer.
    pub(crate) async fn row_count(ctx: &QueryContext, key: &str) -> usize {
        let msgs = query::execute_query(
            &ctx.engine,
            &ctx.schema,
            &format!("SELECT k FROM kv WHERE k = '{key}'"),
            &ctx.default_schema,
            &ctx.jsonb_limits,
            None,
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "read-back SELECT failed: {msgs:?}"
        );
        msgs.iter()
            .filter(|m| matches!(m, BackendMessage::DataRow { .. }))
            .count()
    }

    /// The `(k, v)` CELL VALUES of every `kv` row with key `key`, read back through the
    /// `execute_query` SELECT path. Asserts VALUES, not the count (a count passes a
    /// write that landed only its first row).
    async fn read_kv_values(
        ctx: &QueryContext,
        key: &str,
    ) -> Vec<(Option<String>, Option<String>)> {
        let msgs = query::execute_query(
            &ctx.engine,
            &ctx.schema,
            &format!("SELECT k, v FROM kv WHERE k = '{key}'"),
            &ctx.default_schema,
            &ctx.jsonb_limits,
            None,
        )
        .await;
        assert!(
            !msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "read-back SELECT for {key} failed: {msgs:?}"
        );
        let decode = |cell: Option<&Option<Vec<u8>>>| {
            cell.and_then(|c| c.as_ref())
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        };
        msgs.iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns } => {
                    Some((decode(columns.first()), decode(columns.get(1))))
                }
                _ => None,
            })
            .collect()
    }

    async fn pipeline_insert_frame<St>(
        stream: &mut St,
        ctx: &QueryContext,
        session: &mut Session,
        key: &str,
        value: &str,
    ) where
        St: AsyncRead + AsyncWrite + Unpin,
    {
        if session.statement("pipeline_insert").is_none() {
            handle_frontend(
                stream,
                ctx,
                session,
                FrontendMessage::Parse {
                    stmt_name: "pipeline_insert".into(),
                    query: "INSERT INTO kv (k,v) VALUES ($1,$2)".into(),
                    param_types: vec![25, 25],
                },
            )
            .await
            .unwrap();
            assert!(!session.is_error_pending(), "valid Parse was refused");
        }
        for frame in [
            FrontendMessage::Bind {
                portal: "".into(),
                stmt_name: "pipeline_insert".into(),
                param_formats: vec![0],
                param_values: vec![
                    Some(key.as_bytes().to_vec()),
                    Some(value.as_bytes().to_vec()),
                ],
                result_formats: vec![],
            },
            FrontendMessage::Execute {
                portal: "".into(),
                max_rows: 0,
            },
        ] {
            handle_frontend(stream, ctx, session, frame).await.unwrap();
            assert!(
                !session.is_error_pending(),
                "valid pipeline frame was refused"
            );
        }
    }

    #[tokio::test]
    async fn extended_pipeline_sync_publishes_one_atomic_batch() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let (mut stream, _client) = tokio::io::duplex(64 * 1024);
        let before = ctx.mvcc.current_commit_seq();
        pipeline_insert_frame(&mut stream, &ctx, &mut session, "pipe_a", "first").await;
        pipeline_insert_frame(&mut stream, &ctx, &mut session, "pipe_b", "second").await;
        assert_eq!(
            read_kv_values(&ctx, "pipe_a").await,
            Vec::new(),
            "Execute must not publish before Sync"
        );
        assert_eq!(read_kv_values(&ctx, "pipe_b").await, Vec::new());
        assert_eq!(
            ctx.mvcc.current_commit_seq(),
            before,
            "no per-Execute commit"
        );
        handle_frontend(&mut stream, &ctx, &mut session, FrontendMessage::Sync)
            .await
            .unwrap();
        assert_eq!(
            read_kv_values(&ctx, "pipe_a").await,
            vec![(Some("pipe_a".into()), Some("first".into()))]
        );
        assert_eq!(
            read_kv_values(&ctx, "pipe_b").await,
            vec![(Some("pipe_b".into()), Some("second".into()))]
        );
        assert_eq!(
            ctx.mvcc.current_commit_seq(),
            before + 1,
            "one Sync is one committed batch"
        );
        assert!(!session.in_txn());
    }

    #[tokio::test]
    async fn extended_pipeline_error_rolls_back_all_pre_sync_writes() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let (mut stream, _client) = tokio::io::duplex(64 * 1024);
        pipeline_insert_frame(
            &mut stream,
            &ctx,
            &mut session,
            "pipe_rollback",
            "must_not_survive",
        )
        .await;
        for frame in [
            FrontendMessage::Parse {
                stmt_name: "bad_pipeline".into(),
                query: "INSERT INTO missing_pipeline_table (k,v) VALUES ('bad','bad')".into(),
                param_types: vec![],
            },
            FrontendMessage::Bind {
                portal: "".into(),
                stmt_name: "bad_pipeline".into(),
                param_formats: vec![],
                param_values: vec![],
                result_formats: vec![],
            },
            FrontendMessage::Execute {
                portal: "".into(),
                max_rows: 0,
            },
        ] {
            handle_frontend(&mut stream, &ctx, &mut session, frame)
                .await
                .unwrap();
        }
        assert!(session.is_error_pending(), "missing table must fail");
        handle_frontend(&mut stream, &ctx, &mut session, FrontendMessage::Sync)
            .await
            .unwrap();
        assert_eq!(
            read_kv_values(&ctx, "pipe_rollback").await,
            Vec::new(),
            "failed pipeline must roll back its earlier successful Execute"
        );
        assert!(!session.in_txn());
        assert!(!session.is_error_pending());
    }

    #[tokio::test]
    async fn extended_pipeline_sync_preserves_an_explicit_transaction() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "BEGIN").await;
        let (mut stream, _client) = tokio::io::duplex(64 * 1024);
        pipeline_insert_frame(&mut stream, &ctx, &mut session, "explicit_pipe", "held").await;
        handle_frontend(&mut stream, &ctx, &mut session, FrontendMessage::Sync)
            .await
            .unwrap();
        assert!(session.in_txn(), "Sync must not commit an explicit BEGIN");
        assert!(read_kv_values(&ctx, "explicit_pipe").await.is_empty());
        let messages = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert!(
            !messages
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "{messages:?}"
        );
        assert_eq!(
            read_kv_values(&ctx, "explicit_pipe").await,
            vec![(Some("explicit_pipe".into()), Some("held".into()))]
        );
    }

    #[tokio::test]
    async fn extended_pipeline_disconnect_discards_uncommitted_writes() {
        let (_dir, ctx) = make_ctx().await;
        let (mut stream, _client) = tokio::io::duplex(64 * 1024);
        let mut session = Session::new(superuser());
        pipeline_insert_frame(
            &mut stream,
            &ctx,
            &mut session,
            "disconnected_pipe",
            "discard",
        )
        .await;
        drop(session);
        assert!(read_kv_values(&ctx, "disconnected_pipe").await.is_empty());
        assert_eq!(
            ctx.mvcc.active_snapshot_count(),
            0,
            "disconnect must release its snapshot"
        );
    }

    #[tokio::test]
    async fn serializable_pipeline_sync_reports_a_commit_conflict_and_returns_idle() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let (mut stream, mut client) = tokio::io::duplex(64 * 1024);
        session.begin_txn(
            Some(ferrosa_sql::IsolationLevel::Serializable),
            ctx.mvcc.snapshot(),
        );
        session.mark_extended_implicit();
        pipeline_insert_frame(&mut stream, &ctx, &mut session, "sync_conflict", "loser").await;
        let mut other = Session::new(superuser());
        let messages = execute_simple(
            &ctx,
            &mut other,
            "INSERT INTO kv (k,v) VALUES ('sync_conflict','winner')",
        )
        .await;
        assert!(
            !messages
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "{messages:?}"
        );
        handle_frontend(&mut stream, &ctx, &mut session, FrontendMessage::Sync)
            .await
            .unwrap();
        drop(stream);
        let mut bytes = Vec::new();
        client.read_to_end(&mut bytes).await.unwrap();
        assert!(
            bytes.windows(7).any(|w| w == b"C40001\0"),
            "Sync must report the refused commit, not acknowledge it"
        );
        assert!(
            bytes.ends_with(b"Z\0\0\0\x05I"),
            "failed implicit commit must return ReadyForQuery Idle"
        );
        assert_eq!(
            read_kv_values(&ctx, "sync_conflict").await,
            vec![(Some("sync_conflict".into()), Some("winner".into()))]
        );
        assert!(!session.in_txn());
    }

    /// INVARIANT (transactionality): a multi-row INSERT buffered inside an explicit
    /// transaction commits EVERY row, each with its own values — ONE statement, ONE
    /// commit.
    ///
    /// This is how the server reaches a multi-row INSERT (`Some(txn_writes_mut())`),
    /// buffered as a write-set and applied atomically at COMMIT. The rows must be
    /// invisible until COMMIT, then ALL readable with their own values.
    #[tokio::test]
    async fn a_multi_row_insert_in_a_committed_transaction_writes_every_row() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());

        execute_simple(&ctx, &mut session, "BEGIN").await;
        let m = execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('t1', 'one'), ('t2', 'two'), ('t3', 'three')",
        )
        .await;
        assert_eq!(
            command_tag(&m).as_deref(),
            Some("INSERT 0 3"),
            "a buffered multi-row INSERT acks the STATEMENT count: {m:?}"
        );
        for key in ["t1", "t2", "t3"] {
            assert!(
                read_kv_values(&ctx, key).await.is_empty(),
                "row {key} must NOT be in storage before COMMIT"
            );
        }

        let m = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert_eq!(command_tag(&m).as_deref(), Some("COMMIT"), "{m:?}");
        for (key, val) in [("t1", "one"), ("t2", "two"), ("t3", "three")] {
            assert_eq!(
                read_kv_values(&ctx, key).await,
                vec![(Some(key.to_string()), Some(val.to_string()))],
                "row {key} must carry its own value {val} after COMMIT"
            );
        }

        ctx.engine.shutdown().unwrap();
    }

    /// INVARIANT (transactionality + atomicity): a multi-row INSERT inside a transaction
    /// that ROLLS BACK leaves NO row behind — the WHOLE statement is discarded, not one
    /// row of it.
    #[tokio::test]
    async fn a_multi_row_insert_in_a_rolled_back_transaction_writes_nothing() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());

        execute_simple(&ctx, &mut session, "BEGIN").await;
        let m = execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('r1', 'one'), ('r2', 'two')",
        )
        .await;
        assert_eq!(command_tag(&m).as_deref(), Some("INSERT 0 2"), "{m:?}");

        let m = execute_simple(&ctx, &mut session, "ROLLBACK").await;
        assert_eq!(command_tag(&m).as_deref(), Some("ROLLBACK"), "{m:?}");
        for key in ["r1", "r2"] {
            assert!(
                read_kv_values(&ctx, key).await.is_empty(),
                "ROLLBACK must discard the whole statement — row {key} must be gone"
            );
        }

        ctx.engine.shutdown().unwrap();
    }

    /// The SQLSTATE of the sole `ErrorResponse` in a reply, if any.
    fn error_sqlstate(messages: &[BackendMessage]) -> Option<String> {
        messages.iter().find_map(|m| match m {
            BackendMessage::ErrorResponse { fields } => fields
                .iter()
                .find(|(k, _)| *k == b'C')
                .map(|(_, v)| v.to_string()),
            _ => None,
        })
    }

    fn command_tag(messages: &[BackendMessage]) -> Option<String> {
        messages.iter().find_map(|m| match m {
            BackendMessage::CommandComplete { tag } => Some(tag.clone()),
            _ => None,
        })
    }

    /// `TRUNCATE` is a normal replicated WRITE of a table-level tombstone: the
    /// row disappears immediately, and the mechanism is a tombstone written into
    /// the table's own store — NOT a node-local `StorageEngine::truncate`, which
    /// would leave no marker (and would empty only this replica).
    #[tokio::test]
    async fn truncate_writes_a_table_tombstone_not_a_local_truncate() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('k1', 'v')",
        )
        .await;
        assert_eq!(row_count(&ctx, "k1").await, 1);

        let messages = execute_simple(&ctx, &mut session, "TRUNCATE TABLE kv").await;
        assert_eq!(command_tag(&messages).as_deref(), Some("TRUNCATE TABLE"));
        // Logically immediate: the row is gone at once.
        assert_eq!(row_count(&ctx, "k1").await, 0);

        // The mechanism is a write: the reserved table-tombstone partition is
        // present in the table's store with a non-LIVE deletion. A node-local
        // `StorageEngine::truncate` empties the store and would leave no marker.
        let table_id = ferrosa_storage::TableId::new("public", "kv");
        let marker = ctx
            .engine
            .read_limited_rows(
                &table_id,
                &ferrosa_storage::table_tombstone::table_tombstone_key(),
                0,
            )
            .expect("read the tombstone partition")
            .expect("the table tombstone must have been written");
        assert!(
            !marker.deletion.is_live(),
            "TRUNCATE must write a table tombstone, not empty a replica"
        );

        // A stale copy of the pre-truncate row, re-inserted at its ORIGINAL older
        // timestamp (what a repair from a stale replica would do), stays invisible.
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('k1', 'v')",
        )
        .await;
        // The re-insert is newer than the tombstone, so it is NOT the stale-copy
        // case; the storage-level no-resurrection test covers the older copy. Here
        // we only pin that the newly written row is visible (property 4).
        assert_eq!(row_count(&ctx, "k1").await, 1);
    }

    /// A table that does not exist is `42P01`, and the truncate applies nothing.
    #[tokio::test]
    async fn truncate_of_a_missing_table_is_refused_42p01() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let messages = execute_simple(&ctx, &mut session, "TRUNCATE TABLE nope").await;
        assert_eq!(error_sqlstate(&messages).as_deref(), Some("42P01"));
    }

    #[tokio::test]
    async fn surface_create_never_publishes_after_missing_ack_or_accord_rejection() {
        use ferrosa_cluster::ddl_path::CreatePhase;
        use ferrosa_storage::accord::{CommitOutcome, MockTransactionCommitter};
        struct Probe {
            missing: bool,
            engine: Arc<StorageEngine>,
            phases: std::sync::Mutex<Vec<CreatePhase>>,
        }
        #[async_trait::async_trait]
        impl crate::ddl::DdlExecutor for Probe {
            async fn transactional_create(
                &self,
                table: &ferrosa_schema::TableMetadata,
                phase: CreatePhase,
            ) -> Result<(), String> {
                self.phases.lock().unwrap().push(phase.clone());
                if self.missing && matches!(phase, CreatePhase::Prepare) {
                    return Err("missing ACK".into());
                }
                match phase {
                    CreatePhase::Prepare => self
                        .engine
                        .register_table(table.to_storage_schema())
                        .map_err(|e| e.to_string()),
                    CreatePhase::Abort if !self.missing => self
                        .engine
                        .unregister_table(&ferrosa_storage::TableId::new(
                            &table.keyspace,
                            &table.name,
                        ))
                        .map_err(|e| e.to_string()),
                    _ => Ok(()),
                }
            }
            async fn create_table(&self, _: ferrosa_schema::TableMetadata) -> Result<(), String> {
                panic!("early publication")
            }
            async fn drop_table(&self, _: &str, _: &str) -> Result<(), String> {
                panic!("public drop")
            }
            async fn alter_table(
                &self,
                _: &str,
                _: &str,
                _: ferrosa_schema::TableUpdates,
            ) -> Result<(), String> {
                unreachable!()
            }
            async fn create_index(
                &self,
                _: &str,
                _: &str,
                _: &str,
                _: &[String],
            ) -> Result<(), String> {
                unreachable!()
            }
        }
        for missing in [true, false] {
            let (_dir, mut ctx) = make_ctx().await;
            let mut session = Session::new(superuser());
            let probe = Arc::new(Probe {
                missing,
                engine: ctx.engine.clone(),
                phases: Default::default(),
            });
            ctx.ddl = Some(probe.clone());
            let committer = Arc::new(MockTransactionCommitter::with_result(Ok(
                CommitOutcome::Aborted {
                    reason: "snapshot stale".into(),
                },
            )));
            ctx.accord = AccordAccess::fixed(committer.clone());
            for stmt in [
                "BEGIN",
                "CREATE TABLE new_relation (a int)",
                "INSERT INTO new_relation VALUES (17)",
            ] {
                let r = execute_simple(&ctx, &mut session, stmt).await;
                assert!(error_sqlstate(&r).is_none(), "{stmt}: {r:?}");
            }
            let r = execute_simple(&ctx, &mut session, "COMMIT").await;
            assert_eq!(error_sqlstate(&r).as_deref(), Some("40001"), "{r:?}");
            assert_eq!(committer.committed().len(), usize::from(!missing));
            let phases = probe.phases.lock().unwrap();
            assert!(matches!(phases.first(), Some(CreatePhase::Prepare)));
            assert!(!phases
                .iter()
                .any(|phase| matches!(phase, CreatePhase::Publish)));
            if !missing {
                assert!(matches!(phases.last(), Some(CreatePhase::Abort)));
            }
            assert!(!ctx
                .schema
                .snapshot()
                .tables
                .contains_key(&("public".into(), "new_relation".into())));
        }
    }

    #[tokio::test]
    async fn surface_lost_accord_never_commits_to_local_storage() {
        let (_dir, mut ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let committer = Arc::new(ferrosa_storage::accord::MockTransactionCommitter::new());
        ctx.accord = AccordAccess::fixed(committer);
        let begin = execute_simple(&ctx, &mut session, "BEGIN").await;
        assert_eq!(command_tag(&begin).as_deref(), Some("BEGIN"));
        let insert = execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k,v) VALUES ('lost','value')",
        )
        .await;
        assert_eq!(command_tag(&insert).as_deref(), Some("INSERT 0 1"));
        ctx.accord = AccordAccess::disabled();
        let result = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert!(read_kv_values(&ctx, "lost").await.is_empty());
        assert_eq!(error_sqlstate(&result).as_deref(), Some("40001"));
        assert!(!session.in_txn());
    }

    #[tokio::test]
    async fn surface_cluster_without_accord_refuses_transaction_start() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        ctx.schema
            .set_deployment_mode(ferrosa_common::deployment_mode::DeploymentMode::Cluster);
        let begin = execute_simple(&ctx, &mut session, "BEGIN").await;
        assert_eq!(error_sqlstate(&begin).as_deref(), Some("40001"));
        assert!(!session.in_txn());
        assert!(begin_implicit_transaction(&ctx, &mut session)
            .await
            .is_err());
        assert!(!session.in_txn());
    }

    /// In CLUSTER mode an autocommit `TRUNCATE` must be routed through the cluster
    /// commit path — NOT applied to local storage directly.
    ///
    /// `TRUNCATE` is a replicated write; if it were omitted from the "data
    /// statement" set it would never enter the implicit-transaction/Accord path
    /// and the marker would be written locally only, so no cluster replication (and
    /// no `ConsistencyLevel::All` commit) could ever govern it. This pins the
    /// routing by asserting the tombstone reaches the committer, and that the
    /// front-end did not write the marker to its own storage.
    #[tokio::test]
    async fn cluster_autocommit_truncate_is_routed_through_the_cluster_not_local_only() {
        let (_dir, mut ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('k1', 'v')",
        )
        .await;

        let committer =
            std::sync::Arc::new(ferrosa_storage::accord::MockTransactionCommitter::new());
        ctx.accord = AccordAccess::fixed(committer.clone());

        let messages = execute_simple(&ctx, &mut session, "TRUNCATE TABLE kv").await;
        assert_eq!(command_tag(&messages).as_deref(), Some("TRUNCATE TABLE"));

        // The tombstone reached the cluster committer: an autocommit TRUNCATE is
        // wrapped in an implicit transaction and committed via the cluster path.
        let tombstone_key = ferrosa_storage::table_tombstone::table_tombstone_key()
            .key
            .as_bytes()
            .to_vec();
        let routed = committer
            .committed()
            .iter()
            .flatten()
            .any(|w| w.key == tombstone_key);
        assert!(
            routed,
            "an autocommit TRUNCATE on a cluster must commit through the cluster \
             (its tombstone must reach the committer), not write local-only"
        );

        // And the front-end did NOT apply the marker to its own storage — the
        // write is the cluster's to replicate and apply.
        let table_id = ferrosa_storage::TableId::new("public", "kv");
        let local_marker = ctx
            .engine
            .read_limited_rows(
                &table_id,
                &ferrosa_storage::table_tombstone::table_tombstone_key(),
                0,
            )
            .expect("read the tombstone partition");
        assert!(
            local_marker.is_none(),
            "with a committer present the front-end must not apply the truncate \
             marker locally; that would bypass cluster replication"
        );
    }

    /// TRUNCATE is transactional: inside a transaction it is accepted (no `25001`),
    /// applies on COMMIT, and is discarded by ROLLBACK.
    #[tokio::test]
    async fn truncate_applies_on_commit_and_is_discarded_by_rollback() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('k1', 'v')",
        )
        .await;
        assert_eq!(row_count(&ctx, "k1").await, 1);

        // Inside a transaction TRUNCATE is accepted.
        execute_simple(&ctx, &mut session, "BEGIN").await;
        let messages = execute_simple(&ctx, &mut session, "TRUNCATE TABLE kv").await;
        assert_eq!(
            error_sqlstate(&messages),
            None,
            "TRUNCATE must be accepted inside a transaction now: {messages:?}"
        );
        // Buffered, not applied yet.
        assert_eq!(row_count(&ctx, "k1").await, 1);
        // ROLLBACK discards it.
        execute_simple(&ctx, &mut session, "ROLLBACK").await;
        assert_eq!(
            row_count(&ctx, "k1").await,
            1,
            "ROLLBACK must discard the buffered truncate"
        );

        // COMMIT applies it.
        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(&ctx, &mut session, "TRUNCATE TABLE kv").await;
        execute_simple(&ctx, &mut session, "COMMIT").await;
        assert_eq!(
            row_count(&ctx, "k1").await,
            0,
            "COMMIT must apply the buffered truncate"
        );
    }

    /// A PK-less table keys on the invisible synthetic `_sys_ck_` uuid. `TRUNCATE`
    /// buffers a table-level tombstone under a RESERVED partition key — a
    /// partition-tombstone MARKER, not a row — and building a transaction's row
    /// images must skip it. Before the fix, COMMIT decoded the marker's magic bytes
    /// as `_sys_ck_` (a uuid) and failed loud (`build transaction row image failed:
    /// uuid requires 16 bytes`), losing the whole transaction. This is the exact
    /// shape `pgbench -i` hits: it runs `TRUNCATE` INSIDE the load transaction, so
    /// the deployed load died at COMMIT even though every row had landed. The `kv`
    /// test above could not see this because a `text` key accepts any bytes.
    #[tokio::test]
    async fn truncate_inside_a_transaction_commits_on_a_pkless_table() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "INSERT INTO sk (v) VALUES ('a')").await;
        execute_simple(&ctx, &mut session, "INSERT INTO sk (v) VALUES ('b')").await;
        assert_eq!(synthetic_values(&ctx).await.len(), 2);

        execute_simple(&ctx, &mut session, "BEGIN").await;
        let messages = execute_simple(&ctx, &mut session, "TRUNCATE TABLE sk").await;
        assert_eq!(
            error_sqlstate(&messages),
            None,
            "TRUNCATE is accepted inside a transaction: {messages:?}"
        );
        let messages = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert_eq!(
            error_sqlstate(&messages),
            None,
            "COMMIT must build row images for the transaction's ROWS, never for the \
             reserved table-tombstone key: {messages:?}"
        );
        assert_eq!(command_tag(&messages).as_deref(), Some("COMMIT"));
        assert!(
            synthetic_values(&ctx).await.is_empty(),
            "the buffered truncate must apply on COMMIT"
        );
    }

    /// The same reserved tombstone key reaches the open transaction's READ overlay:
    /// a SELECT in the transaction that buffered the TRUNCATE must not decode it as a
    /// data row either. Before the fix this failed loud (`transaction overlay failed:
    /// uuid requires 16 bytes`).
    #[tokio::test]
    async fn reading_inside_a_transaction_after_a_truncate_does_not_decode_the_tombstone() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "INSERT INTO sk (v) VALUES ('a')").await;

        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(&ctx, &mut session, "TRUNCATE TABLE sk").await;
        let messages = execute_simple(&ctx, &mut session, "SELECT v FROM sk").await;
        assert_eq!(
            error_sqlstate(&messages),
            None,
            "the transaction overlay must skip the reserved tombstone key: {messages:?}"
        );
        execute_simple(&ctx, &mut session, "COMMIT").await;
    }

    /// An autocommit `TRUNCATE` on a PK-less table is an implicit transaction and
    /// takes the same row-image path; it must commit too. Before the fix it failed
    /// with `write failed: invalid data: build transaction row image failed: uuid
    /// requires 16 bytes`.
    #[tokio::test]
    async fn autocommit_truncate_on_a_pkless_table_commits() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "INSERT INTO sk (v) VALUES ('a')").await;

        let messages = execute_simple(&ctx, &mut session, "TRUNCATE TABLE sk").await;
        assert_eq!(
            error_sqlstate(&messages),
            None,
            "an autocommit TRUNCATE on a PK-less table must commit: {messages:?}"
        );
        assert_eq!(command_tag(&messages).as_deref(), Some("TRUNCATE TABLE"));
        assert!(
            synthetic_values(&ctx).await.is_empty(),
            "the truncate applied"
        );
    }

    /// A `TRUNCATE` inside a transaction must also commit when a table tombstone
    /// already exists in storage (from an earlier commit): the BEFORE-image read the
    /// commit performs must skip the reserved marker key too, not only the after-image
    /// build. Otherwise a second truncate of the same PK-less table fails loud
    /// (`read before image failed: uuid requires 16 bytes`).
    #[tokio::test]
    async fn truncate_inside_a_transaction_commits_when_a_tombstone_already_exists() {
        let (_dir, ctx) = make_ctx_synthetic_key().await;
        let mut session = Session::new(superuser());
        // Autocommit: the marker lands in storage.
        let messages = execute_simple(&ctx, &mut session, "TRUNCATE TABLE sk").await;
        assert_eq!(
            error_sqlstate(&messages),
            None,
            "first truncate: {messages:?}"
        );

        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(&ctx, &mut session, "TRUNCATE TABLE sk").await;
        let messages = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert_eq!(
            error_sqlstate(&messages),
            None,
            "a second truncate of the same PK-less table must commit: {messages:?}"
        );
    }

    /// VACUUM / VACUUM FULL / VACUUM ANALYZE are accepted and answered with the tag a client
    /// expects; the rows survive, because flushing and compacting is not destructive. ANALYZE
    /// really is a no-op: no statistics are collected, and that is stated in the dispatch arm
    /// rather than being hidden here.
    #[tokio::test]
    async fn vacuum_flushes_and_submits_compaction_without_touching_rows() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('k1', 'v')",
        )
        .await;
        for (sql, tag) in [
            ("VACUUM", "VACUUM"),
            ("VACUUM FULL", "VACUUM"),
            ("VACUUM FULL ANALYZE", "VACUUM"),
            ("VACUUM ANALYZE kv", "VACUUM"),
            ("ANALYZE kv", "ANALYZE"),
        ] {
            let messages = execute_simple(&ctx, &mut session, sql).await;
            assert_eq!(
                error_sqlstate(&messages),
                None,
                "`{sql}` must succeed, got {messages:?}"
            );
            assert_eq!(command_tag(&messages).as_deref(), Some(tag), "`{sql}` tag");
        }
        assert_eq!(
            row_count(&ctx, "k1").await,
            1,
            "VACUUM flushes and compacts; it must not drop a live row"
        );
    }

    /// VACUUM resolves the table it names. Accept-and-report ignored the table entirely, so a
    /// `VACUUM` against a relation that does not exist used to succeed; now it is refused, which
    /// is the assertion that the statement executes rather than only answering.
    #[tokio::test]
    async fn vacuum_on_a_missing_table_is_refused() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let messages = execute_simple(&ctx, &mut session, "VACUUM nope").await;
        assert!(
            format!("{messages:?}").contains("42P01"),
            "VACUUM must resolve the relation it names; got {messages:?}"
        );
    }

    /// At the suspended-portal limit, a fresh portal executed with `max_rows`
    /// is refused BEFORE any `DataRow`, as PostgreSQL refuses a resource limit
    /// before output: the client never sees partial rows followed by 53000.
    #[tokio::test]
    async fn a_portal_over_the_suspension_limit_is_refused_before_any_row() {
        let (_dir, mut ctx) = make_ctx().await;
        ctx.portals = Arc::new(crate::SuspendedPortals::new(crate::PortalLimits {
            per_connection: 1,
            per_node: 100,
            idle_timeout: Duration::from_secs(600),
        }));
        let mut writer = Session::new(superuser());
        for k in ["a", "b", "c", "d"] {
            execute_simple(
                &ctx,
                &mut writer,
                &format!("INSERT INTO kv (k, v) VALUES ('{k}', 'v')"),
            )
            .await;
        }
        let mut s = Session::new(superuser());
        execute_simple(&ctx, &mut s, "BEGIN").await;
        s.on_parse("st".into(), "SELECT k FROM kv", vec![]);
        for portal in ["p1", "p2"] {
            s.on_bind(
                portal.into(),
                "st".into(),
                &[],
                &[],
                vec![],
                &crate::jsonb_wire::test_limits(),
            );
        }
        async fn execute(ctx: &QueryContext, s: &mut Session, portal: &str) -> Vec<BackendMessage> {
            let mut messages: Vec<BackendMessage> = Vec::new();
            let tail = execute_portal_to(ctx, s, portal, 1, &mut messages)
                .await
                .expect("an in-memory sink cannot fail");
            messages.extend(tail);
            messages
        }
        let first = execute(&ctx, &mut s, "p1").await;
        assert!(
            matches!(first.last(), Some(BackendMessage::PortalSuspended)),
            "the first portal suspends: {first:?}"
        );
        let second = execute(&ctx, &mut s, "p2").await;
        assert!(is_error(&second, "53000"), "refused with 53000: {second:?}");
        assert!(
            !second
                .iter()
                .any(|m| matches!(m, BackendMessage::DataRow { .. })),
            "a refused portal sent rows before its error: {second:?}"
        );
        assert_eq!(ctx.portals.suspended(), 1);
        ctx.engine.shutdown().unwrap();
    }

    /// A DML portal that has run to completion is never applied twice: as in
    /// PostgreSQL, a second `Execute` returns its completion tag and does not
    /// re-run the statement. An INSERT here is an upsert, so the row count
    /// alone cannot show a second apply (it would still silently overwrite a
    /// concurrent writer); inside a transaction every apply is buffered, so
    /// the write-set shows it.
    #[tokio::test]
    async fn a_completed_dml_portal_is_not_applied_twice() {
        let (_dir, ctx) = make_ctx().await;
        let mut s = Session::new(superuser());
        execute_simple(&ctx, &mut s, "BEGIN").await;
        s.on_parse(
            "ins".into(),
            "INSERT INTO kv (k, v) VALUES ($1, 'v')",
            vec![25],
        );
        s.on_bind(
            "p".into(),
            "ins".into(),
            &[0],
            &[Some(b"once".to_vec())],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        let first = execute_portal(&ctx, &mut s, "p").await;
        let second = execute_portal(&ctx, &mut s, "p").await;
        assert_eq!(
            s.txn_writes().len(),
            1,
            "the second Execute applied the INSERT again"
        );
        execute_simple(&ctx, &mut s, "COMMIT").await;
        assert_eq!(row_count(&ctx, "once").await, 1, "inserted exactly once");
        let tag = |msgs: &[BackendMessage]| -> Option<String> {
            msgs.iter().find_map(|m| match m {
                BackendMessage::CommandComplete { tag } => Some(tag.clone()),
                _ => None,
            })
        };
        assert!(
            tag(&first).is_some(),
            "the first Execute completes: {first:?}"
        );
        assert_eq!(
            second,
            vec![BackendMessage::CommandComplete {
                tag: tag(&first).expect("a tag")
            }],
            "the second Execute only repeats the completion"
        );
        ctx.engine.shutdown().unwrap();
    }

    fn is_error(msgs: &[BackendMessage], code: &str) -> bool {
        msgs.iter().any(|m| {
            matches!(m, BackendMessage::ErrorResponse { fields }
                if fields.iter().any(|f| *f == (b'C', code.to_string())))
        })
    }

    /// Records how many messages each `send` carried.
    #[derive(Default)]
    struct BatchRecorder {
        sends: Vec<usize>,
        data_rows: usize,
    }

    impl ReplySink for BatchRecorder {
        async fn send(&mut self, messages: Vec<BackendMessage>) -> std::io::Result<()> {
            self.sends.push(messages.len());
            self.data_rows += messages
                .iter()
                .filter(|m| matches!(m, BackendMessage::DataRow { .. }))
                .count();
            Ok(())
        }
    }

    /// The simple protocol streams: a `SELECT` reaches the sink as several
    /// bounded batches, never as one message list holding the whole result.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simple_select_streams_rows_in_bounded_batches() {
        const TOTAL: usize = 200;
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        for i in 0..TOTAL {
            let sql = format!("INSERT INTO kv (k, v) VALUES ('k{i:04}', 'v')");
            let reply = execute_simple(&ctx, &mut session, &sql).await;
            assert!(
                !reply
                    .iter()
                    .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
                "insert {i} failed: {reply:?}"
            );
        }

        let mut sink = BatchRecorder::default();
        let tail = execute_simple_to(&ctx, &mut session, "SELECT k, v FROM kv", &mut sink)
            .await
            .expect("in-memory sink cannot fail");

        assert_eq!(sink.data_rows, TOTAL, "every row is streamed");
        assert!(
            matches!(&tail[..], [BackendMessage::CommandComplete { tag }] if tag == &format!("SELECT {TOTAL}")),
            "the tail is the completion, not the rows: {tail:?}"
        );
        let largest = sink.sends.iter().copied().max().unwrap_or(0);
        assert!(
            largest <= crate::result_stream::RESULT_BATCH_ROWS,
            "a single send carried {largest} messages; batches are bounded"
        );
        assert!(sink.sends.len() > TOTAL / crate::result_stream::RESULT_BATCH_ROWS);
    }

    #[tokio::test]
    async fn rollback_discards_buffered_writes() {
        // BEGIN; INSERT (buffered); ROLLBACK ⇒ the row was never applied.
        // Contrast: an autocommit INSERT IS applied.
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());

        let m = execute_simple(&ctx, &mut session, "BEGIN").await;
        assert!(matches!(&m[..], [BackendMessage::CommandComplete { tag }] if tag == "BEGIN"));
        assert!(session.in_txn());

        let m = execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('r', 'rolledback')",
        )
        .await;
        assert!(
            matches!(&m[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "buffered INSERT still acks: {m:?}"
        );
        assert_eq!(
            row_count(&ctx, "r").await,
            0,
            "a write buffered inside a txn is NOT yet in storage"
        );

        let m = execute_simple(&ctx, &mut session, "ROLLBACK").await;
        assert!(matches!(&m[..], [BackendMessage::CommandComplete { tag }] if tag == "ROLLBACK"));
        assert!(!session.in_txn());
        assert_eq!(
            row_count(&ctx, "r").await,
            0,
            "ROLLBACK discards the buffer — the write is NEVER applied (FMEA PG-1)"
        );

        // Autocommit contrast: this DML applies immediately.
        let m = execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('a', 'auto')",
        )
        .await;
        assert!(matches!(&m[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"));
        assert_eq!(
            row_count(&ctx, "a").await,
            1,
            "an autocommit INSERT IS applied immediately"
        );

        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn commit_uses_postgres_mvcc_without_accord() {
        // PostgreSQL owns its MVCC commit path in standalone and cluster modes.
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());

        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('x', 'never')",
        )
        .await;
        assert_eq!(row_count(&ctx, "x").await, 0, "still buffered, not applied");

        let m = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert!(
            matches!(&m[..], [BackendMessage::CommandComplete { tag }] if tag == "COMMIT"),
            "PostgreSQL MVCC commit must not require the Cassandra Accord committer: {m:?}"
        );
        assert!(
            !session.in_txn(),
            "the transaction is ended even on failure"
        );
        assert_eq!(
            row_count(&ctx, "x").await,
            1,
            "the PostgreSQL MVCC commit applies the buffered row"
        );

        ctx.engine.shutdown().unwrap();
    }

    /// An explicit `BEGIN; INSERT; COMMIT` refused for write pressure must say
    /// `53000`, like every other refusal.
    ///
    /// Found by review: the autocommit paths were fixed first, but the FINAL
    /// outcome arm of `commit_txn` — the one every non-empty explicit
    /// transaction lands on — still answered `58000 system_error`
    /// unconditionally. A transactional client was therefore told its commit
    /// hit a system fault when the server was simply refusing the pace, and
    /// would not retry. The two autocommit tests could not catch it because
    /// they never open a transaction.
    #[tokio::test]
    async fn a_refused_explicit_commit_says_insufficient_resources() {
        const BACKPRESSURE_BYTES: u64 = 64 * 1024;
        let (_dir, ctx) = make_ctx_with_write_admission(BACKPRESSURE_BYTES).await;
        let mut session = Session::new(superuser());

        // Fill the memtable with autocommit writes first. The transaction's own
        // write-set no longer refuses for size (a large one SPILLS), so the pressure
        // is built outside the transaction, then the COMMIT's write is what crosses
        // the admission threshold.
        let payload = "x".repeat(1024);
        let mut filled = false;
        for seq in 0..4096u32 {
            let sql = format!("INSERT INTO kv (k, v) VALUES ('fill-{seq}', '{payload}')");
            let msgs = execute_simple(&ctx, &mut session, &sql).await;
            if msgs
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. }))
            {
                filled = true;
                break;
            }
        }
        assert!(
            filled,
            "the memtable must reach its admission threshold before the transaction"
        );

        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(
            &ctx,
            &mut session,
            &format!("INSERT INTO kv (k, v) VALUES ('txn-row', '{payload}')"),
        )
        .await;
        let msgs = execute_simple(&ctx, &mut session, "COMMIT").await;

        let code = msgs
            .iter()
            .find_map(|m| match m {
                BackendMessage::ErrorResponse { fields } => Some(fields[1].1.clone()),
                _ => None,
            })
            .expect("the COMMIT must be refused while the buffer is full");
        assert_eq!(
            code, "53000",
            "a commit refused for backpressure must be retryable insufficient_resources, \
             not 58000 system_error: {msgs:?}"
        );

        ctx.engine.shutdown().unwrap();
    }

    /// The invariant RT-2 breaks: two transactions touching DISJOINT keys of the same table are
    /// independent, so BOTH must commit. PostgreSQL raises a serialization failure on read-set /
    /// write-set OVERLAP, never on table identity alone.
    ///
    /// RED as written: `validate_snapshot` (`ferrosa-postgres/src/mvcc.rs:725`) compares the TABLE's
    /// epoch against the snapshot's `read_ts`, so any concurrent write to a table the transaction
    /// read from refuses it, however unrelated the rows. The second COMMIT dies with 40001 while the
    /// two rows share nothing. It fails on the commit path's BEHAVIOUR, not on a missing symbol.
    #[tokio::test]
    async fn transactions_on_disjoint_keys_do_not_conflict() {
        let (_dir, ctx) = make_ctx().await;
        let read_value = |messages: &[BackendMessage]| {
            messages.iter().find_map(|message| match message {
                BackendMessage::DataRow { columns } => columns
                    .first()
                    .and_then(Option::as_ref)
                    .and_then(|bytes| String::from_utf8(bytes.clone()).ok()),
                _ => None,
            })
        };
        let mut seed = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('d1', 'one')",
        )
        .await;
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('d2', 'two')",
        )
        .await;
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('same', 'orig')",
        )
        .await;

        // NEGATIVE CONTROL, run FIRST so it cannot be skipped: two transactions writing the SAME key
        // ARE dependent and exactly one of them MUST be refused. Without this, a "fix" that simply
        // never reports a conflict would turn the case below green while breaking the invariant.
        {
            // This fixture has no Accord committer. Use real local snapshots.
            let mut c = Session::new(superuser());
            let mut d = Session::new(superuser());
            c.begin_txn(
                Some(ferrosa_sql::IsolationLevel::Serializable),
                ctx.mvcc.snapshot(),
            );
            d.begin_txn(
                Some(ferrosa_sql::IsolationLevel::Serializable),
                ctx.mvcc.snapshot(),
            );
            execute_simple(&ctx, &mut c, "SELECT v FROM kv WHERE k = 'same'").await;
            execute_simple(&ctx, &mut d, "SELECT v FROM kv WHERE k = 'same'").await;
            execute_simple(&ctx, &mut c, "UPDATE kv SET v = 'c' WHERE k = 'same'").await;
            execute_simple(&ctx, &mut d, "UPDATE kv SET v = 'd' WHERE k = 'same'").await;
            let mc = execute_simple(&ctx, &mut c, "COMMIT").await;
            let md = execute_simple(&ctx, &mut d, "COMMIT").await;
            let refused = |m: &[BackendMessage]| {
                m.iter().any(|x| match x {
                    BackendMessage::ErrorResponse { fields } => {
                        fields.iter().any(|(_, v)| v == "40001")
                    }
                    _ => false,
                })
            };
            assert!(
                refused(&mc) ^ refused(&md),
                "same-key writers are dependent: EXACTLY ONE must be refused (C={mc:?} D={md:?})"
            );
        }
        execute_simple(&ctx, &mut seed, "UPDATE kv SET v = 'orig' WHERE k = 'same'").await;

        // Two transactions from overlapping snapshots, each READING the table (which is what puts
        // it in the read-set) and writing its OWN key.
        let mut a = Session::new(superuser());
        let mut b = Session::new(superuser());
        a.begin_txn(
            Some(ferrosa_sql::IsolationLevel::Serializable),
            ctx.mvcc.snapshot(),
        );
        b.begin_txn(
            Some(ferrosa_sql::IsolationLevel::Serializable),
            ctx.mvcc.snapshot(),
        );
        execute_simple(&ctx, &mut a, "SELECT v FROM kv WHERE k = 'd1'").await;
        execute_simple(&ctx, &mut b, "SELECT v FROM kv WHERE k = 'd2'").await;
        execute_simple(
            &ctx,
            &mut a,
            "UPDATE kv SET v = 'one-updated' WHERE k = 'd1'",
        )
        .await;
        execute_simple(
            &ctx,
            &mut b,
            "UPDATE kv SET v = 'two-updated' WHERE k = 'd2'",
        )
        .await;

        let ma = execute_simple(&ctx, &mut a, "COMMIT").await;
        assert!(
            matches!(&ma[..], [BackendMessage::CommandComplete { tag }] if tag == "COMMIT"),
            "A writes d1 only and must commit: {ma:?}"
        );
        let mb = execute_simple(&ctx, &mut b, "COMMIT").await;
        assert!(
            matches!(&mb[..], [BackendMessage::CommandComplete { tag }] if tag == "COMMIT"),
            "B writes d2 only - a DISJOINT key - so refusing it is the false conflict: {mb:?}"
        );

        // VALUES, not counts: both writes must be readable afterwards.
        let mut reader = Session::new(superuser());
        let v1 = execute_simple(&ctx, &mut reader, "SELECT v FROM kv WHERE k = 'd1'").await;
        let v2 = execute_simple(&ctx, &mut reader, "SELECT v FROM kv WHERE k = 'd2'").await;
        assert_eq!(
            read_value(&v1).as_deref(),
            Some("one-updated"),
            "A's write took effect"
        );
        assert_eq!(
            read_value(&v2).as_deref(),
            Some("two-updated"),
            "B's write took effect"
        );

        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn commit_applies_postgres_write_set() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());

        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('y', 'committed')",
        )
        .await;
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('y2', 'committed-too')",
        )
        .await;
        let m = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert!(
            matches!(&m[..], [BackendMessage::CommandComplete { tag }] if tag == "COMMIT"),
            "COMMIT acks via the PostgreSQL MVCC path: {m:?}"
        );
        assert!(!session.in_txn());
        assert_eq!(row_count(&ctx, "y").await, 1);
        assert_eq!(row_count(&ctx, "y2").await, 1);

        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn multi_row_snapshots_hide_partial_replica_apply() {
        let (_dir, ctx) = make_ctx().await;
        let mut seed = Session::new(superuser());
        for (key, value) in [("row-a", "before-a"), ("row-b", "before-b")] {
            let insert = format!("INSERT INTO kv (k, v) VALUES ('{key}', '{value}')");
            execute_simple(&ctx, &mut seed, &insert).await;
        }

        let before_ts = ferrosa_common::accord::Timestamp::synthetic(19);
        let commit_ts = ferrosa_common::accord::Timestamp::synthetic(20);
        let mut writer = Session::new(superuser());
        writer.begin_txn(
            Some(ferrosa_sql::IsolationLevel::Serializable),
            ctx.mvcc.snapshot_with_cluster_ts(before_ts),
        );
        execute_simple(
            &ctx,
            &mut writer,
            "UPDATE kv SET v = 'after-a' WHERE k = 'row-a'",
        )
        .await;
        execute_simple(
            &ctx,
            &mut writer,
            "UPDATE kv SET v = 'after-b' WHERE k = 'row-b'",
        )
        .await;
        let mutations: Vec<_> = writer
            .take_txn_writes()
            .expect("drain the staged write-set")
            .into_iter()
            .map(|write| write.0)
            .collect();
        assert_eq!(mutations.len(), 2);

        let changes =
            query::prepare_row_changes_from_source(&ctx.engine, &ctx.schema, &mutations).unwrap();
        let metadata = crate::row_change_codec::encode_partition(&changes).unwrap();
        let txn_id =
            ferrosa_common::accord::TxnId::new(1, ferrosa_common::accord::Timestamp::synthetic(21));
        let metadata_batch = [metadata];
        <MvccManager as ferrosa_storage::accord::PostgresMvccApplyObserver>::prepare_postgres_apply(
            &ctx.mvcc,
            txn_id,
            commit_ts,
            &metadata_batch,
        )
        .unwrap();

        // Pause at the replica's storage seam after the complete MVCC row-image
        // set is staged but only the first partition has reached storage.
        ctx.engine
            .write_atomic_batch(vec![mutations[0].clone()])
            .unwrap();

        let old_snapshot = ctx.mvcc.snapshot_with_cluster_ts(before_ts);
        let committed_snapshot = ctx.mvcc.snapshot_with_cluster_ts(commit_ts);
        let rows_for = |messages: &[BackendMessage]| {
            messages
                .iter()
                .filter_map(|message| match message {
                    BackendMessage::DataRow { columns } if columns.len() == 2 => {
                        let key = columns[0].as_ref()?.clone();
                        let value = columns[1].as_ref()?.clone();
                        Some((String::from_utf8(key).ok()?, String::from_utf8(value).ok()?))
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        async fn read_at(
            ctx: &QueryContext,
            snapshot: &crate::mvcc::MvccSnapshot,
        ) -> Vec<BackendMessage> {
            query::execute_query_with_mvcc(
                read_env(ctx, snapshot),
                "SELECT k, v FROM kv ORDER BY k",
                None,
            )
            .await
        }

        let old_rows = read_at(&ctx, &old_snapshot).await;
        assert_eq!(
            rows_for(&old_rows),
            vec![
                ("row-a".into(), "before-a".into()),
                ("row-b".into(), "before-b".into())
            ]
        );
        let committed_rows = read_at(&ctx, &committed_snapshot).await;
        assert_eq!(
            rows_for(&committed_rows),
            vec![
                ("row-a".into(), "after-a".into()),
                ("row-b".into(), "after-b".into())
            ]
        );

        ctx.engine
            .write_atomic_batch(vec![mutations[1].clone()])
            .unwrap();
        <MvccManager as ferrosa_storage::accord::PostgresMvccApplyObserver>::on_postgres_apply(
            &ctx.mvcc,
            txn_id,
            commit_ts,
            &metadata_batch,
        )
        .unwrap();
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn small_accord_write_does_not_reserve_a_full_prefetch_chunk() {
        let (_dir, ctx) = make_ctx().await;
        let mut writer = Session::new(superuser());
        execute_simple(&ctx, &mut writer, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(&ctx, &mut writer, "INSERT INTO kv (k, v) VALUES ('k', 'v')").await;
        let mutations: Vec<_> = writer
            .take_txn_writes()
            .unwrap()
            .into_iter()
            .map(|w| w.0)
            .collect();
        assert_eq!(mutations.len(), 1);
        let mut emitted = 0;
        let (calls, bytes) = crate::mvcc::tests::allocation_probe::measure(|| {
            let count = query::prepare_accord_writes_streaming(
                &ctx.engine,
                &ctx.schema,
                &mutations,
                &mut |write| {
                    assert_eq!(write.key, b"k");
                    emitted += 1;
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(count, 1);
        });
        assert_eq!(emitted, 1);
        eprintln!("accord single write calls={calls} bytes={bytes}");
        assert!(bytes < 256 * 1024, "small batch reserved {bytes} bytes");
    }

    /// The cluster COMMIT now builds its Accord write-set in ONE streaming pass
    /// (`prepare_accord_writes`) instead of a whole-table `Vec<RowChange>` plus a
    /// `changes_by_partition` re-grouping. The output must be **identical** to the
    /// old path, partition by partition: same write order, same storage bytes, and
    /// the same JSON row-version metadata attached to each partition.
    #[tokio::test]
    async fn streaming_accord_writes_match_prepare_row_changes_per_partition() {
        let (_dir, ctx) = make_ctx().await;
        let mut writer = Session::new(superuser());
        execute_simple(&ctx, &mut writer, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        for i in 0..8 {
            execute_simple(
                &ctx,
                &mut writer,
                &format!("INSERT INTO kv (k, v) VALUES ('stream-{i}', 'v-{i}')"),
            )
            .await;
        }
        let mutations: Vec<_> = writer
            .take_txn_writes()
            .expect("drain the staged write-set")
            .into_iter()
            .map(|write| write.0)
            .collect();
        assert_eq!(mutations.len(), 8);

        // Old path: whole-table row images, then grouped by partition bytes.
        let changes =
            query::prepare_row_changes_from_source(&ctx.engine, &ctx.schema, &mutations).unwrap();
        let mut by_partition: std::collections::HashMap<Vec<u8>, Vec<crate::mvcc::RowChange>> =
            std::collections::HashMap::new();
        for change in changes {
            by_partition
                .entry(change.partition_key.clone())
                .or_default()
                .push(change);
        }

        // New path: one streaming pass, no whole-table map. The streamed writes are
        // collected by the TEST sink only — production streams them straight into the
        // disk-backed staged set, never a resident Vec.
        let mut writes = Vec::new();
        let count = query::prepare_accord_writes_streaming(
            &ctx.engine,
            &ctx.schema,
            &mutations,
            &mut |writes_here| {
                writes.push(writes_here);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            count,
            mutations.len(),
            "one Accord write per buffered mutation, in order"
        );

        for (write, mutation) in writes.iter().zip(&mutations) {
            let partition_key = mutation.key.key.as_bytes().to_vec();
            assert_eq!(
                write.key, partition_key,
                "write order must follow mutation order"
            );
            let expected = by_partition
                .get(&partition_key)
                .expect("every buffered partition has a row-version entry");

            let (storage, metadata) =
                ferrosa_storage::accord::decode_postgres_mvcc_mutation(&write.mutation)
                    .expect("the streaming path must emit a valid MVCC envelope");
            let metadata = metadata.expect("a data row partition carries row-version metadata");
            let got = crate::row_change_codec::decode_partition(metadata).unwrap();
            assert_eq!(
                &got, expected,
                "per-partition row-version metadata must match the whole-table path"
            );

            let mut bytes = Vec::new();
            let columns = ctx
                .engine
                .column_layout(&ferrosa_storage::TableId::new(
                    mutation.keyspace.as_str(),
                    mutation.table.as_str(),
                ))
                .unwrap();
            mutation.serialize_with_layout_into(&columns, &mut bytes);
            assert_eq!(
                storage,
                bytes.as_slice(),
                "the storage mutation must survive the streaming path unchanged"
            );
        }
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn committed_transaction_survives_restart_and_uncommitted_buffer_does_not() {
        let (dir, ctx) = make_ctx().await;
        let mut committed = Session::new(superuser());
        execute_simple(&ctx, &mut committed, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(
            &ctx,
            &mut committed,
            "INSERT INTO kv (k, v) VALUES ('restart-committed', 'durable')",
        )
        .await;
        let commit = execute_simple(&ctx, &mut committed, "COMMIT").await;
        assert!(
            matches!(&commit[..], [BackendMessage::CommandComplete { tag }] if tag == "COMMIT"),
            "the transaction must commit before restart: {commit:?}"
        );

        let mut abandoned = Session::new(superuser());
        execute_simple(&ctx, &mut abandoned, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(
            &ctx,
            &mut abandoned,
            "INSERT INTO kv (k, v) VALUES ('restart-uncommitted', 'must-not-appear')",
        )
        .await;
        drop(abandoned);

        ctx.engine.shutdown().unwrap();
        let recovered_engine =
            Arc::new(StorageEngine::new(engine_config(dir.path()), None).unwrap());
        recovered_engine
            .register_table(kv_storage_schema())
            .unwrap();
        let recovered_ctx = ctx_with(recovered_engine, ctx.schema.clone());

        assert_eq!(row_count(&recovered_ctx, "restart-committed").await, 1);
        assert_eq!(row_count(&recovered_ctx, "restart-uncommitted").await, 0);
        recovered_ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn failed_local_sync_does_not_publish_or_acknowledge_the_transaction() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        ctx.engine
            .commit_log_sync_faults_for_test()
            .push(ferrosa_storage::commitlog::SyncFault {
                delay: Duration::ZERO,
                fail: true,
            });
        let reply = execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k,v) VALUES ('unsynced','v')",
        )
        .await;
        assert!(is_error(&reply, "58000"), "{reply:?}");
        assert!(!reply
            .iter()
            .any(|m| matches!(m, BackendMessage::CommandComplete { .. })));
        assert!(!session.in_txn());
        assert_eq!(row_count(&ctx, "unsynced").await, 0);
    }

    #[tokio::test]
    async fn failed_storage_preflight_rejects_the_entire_postgres_write_set() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('atomic-good', 'must-not-commit-alone')",
        )
        .await;

        let oversized_value = "x".repeat(300 * 1024);
        let oversized_insert =
            format!("INSERT INTO kv (k, v) VALUES ('atomic-oversized', '{oversized_value}')");
        let staged = execute_simple(&ctx, &mut session, &oversized_insert).await;
        assert!(
            matches!(&staged[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "the oversized row remains buffered until COMMIT: {staged:?}"
        );

        let commit = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert!(
            is_error(&commit, "58000"),
            "storage preflight failure must fail the commit: {commit:?}"
        );
        assert!(!session.in_txn());
        assert_eq!(row_count(&ctx, "atomic-good").await, 0);
        assert_eq!(row_count(&ctx, "atomic-oversized").await, 0);

        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn failed_txn_commit_does_not_apply() {
        // A statement that errors inside a txn poisons it; subsequent DML hits
        // 25P02; COMMIT is treated as ROLLBACK and nothing is applied.
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());

        execute_simple(&ctx, &mut session, "BEGIN").await;
        // A bad INSERT (missing PK column) errors and poisons the txn.
        let m = execute_simple(&ctx, &mut session, "INSERT INTO kv (v) VALUES ('no-pk')").await;
        assert!(
            m.iter()
                .any(|x| matches!(x, BackendMessage::ErrorResponse { .. })),
            "the bad INSERT fails loud: {m:?}"
        );
        assert!(session.in_failed_txn(), "the txn is now poisoned (T → E)");

        // Further DML is rejected with 25P02 until the block ends.
        let m = execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('z', 'x')",
        )
        .await;
        assert!(is_error(&m, "25P02"), "aborted txn rejects DML: {m:?}");

        // COMMIT on a poisoned txn behaves like ROLLBACK; nothing applied.
        let m = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert!(
            matches!(&m[..], [BackendMessage::CommandComplete { tag }] if tag == "ROLLBACK"),
            "COMMIT on an aborted txn reports ROLLBACK: {m:?}"
        );
        assert!(!session.in_txn() && !session.in_failed_txn());
        assert_eq!(row_count(&ctx, "z").await, 0);

        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn cancelled_rc_statement_releases_ownership_and_aborts_transaction() {
        let (_dir, ctx) = make_ctx().await;
        let mut first = Session::new(superuser());
        let mut second = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut first,
            "INSERT INTO kv (k, v) VALUES ('one', '0'), ('two', '0')",
        )
        .await;
        execute_simple(&ctx, &mut first, "BEGIN").await;
        execute_simple(&ctx, &mut second, "BEGIN").await;
        execute_simple(&ctx, &mut first, "UPDATE kv SET v = '1' WHERE k = 'one'").await;
        execute_simple(&ctx, &mut second, "UPDATE kv SET v = '2' WHERE k = 'two'").await;
        let cancelled = tokio::time::timeout(
            Duration::from_millis(50),
            execute_simple(&ctx, &mut first, "UPDATE kv SET v = '1' WHERE k = 'two'"),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "the test must cancel a pending ownership wait"
        );
        assert!(
            first.in_failed_txn(),
            "a cancelled statement must poison its transaction"
        );
        let changed =
            execute_simple(&ctx, &mut second, "UPDATE kv SET v = '2' WHERE k = 'one'").await;
        assert_eq!(command_tag(&changed).as_deref(), Some("UPDATE 1"));
        assert_eq!(
            command_tag(&execute_simple(&ctx, &mut first, "COMMIT").await).as_deref(),
            Some("ROLLBACK")
        );
        execute_simple(&ctx, &mut second, "ROLLBACK").await;
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn rc_writer_ownership_survives_physical_apply_until_publication() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('owned', 'before')",
        )
        .await;
        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(
            &ctx,
            &mut session,
            "UPDATE kv SET v = 'after' WHERE k = 'owned'",
        )
        .await;
        let id = ctx.schema.snapshot().tables[&(ctx.default_schema.clone(), "kv".into())].id;
        let key = ferrosa_row_bridge::build_decorated_key(
            &[ferrosa_common::CqlValue::Text("owned".into())],
            &[],
        )
        .unwrap();
        let slot = crate::mvcc::writer_ownership::stripe(key.key.as_bytes());
        let locks = ctx.mvcc.writers.clone();
        crate::mvcc::AFTER_APPLY.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                assert!(
                    locks.is_owned_for_test(id, slot),
                    "ownership ended before MVCC publication"
                );
            }))
        });
        assert_eq!(
            command_tag(&execute_simple(&ctx, &mut session, "COMMIT").await),
            Some("COMMIT".into())
        );
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn writer_identity_and_staged_writes_survive_repeated_begin() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('same', 'before')",
        )
        .await;
        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(
            &ctx,
            &mut session,
            "UPDATE kv SET v = 'after' WHERE k = 'same'",
        )
        .await;
        let original = ctx.mvcc.deadline_for_test(session.txn_snapshot().unwrap());
        execute_simple(&ctx, &mut session, "BEGIN").await;
        assert_eq!(
            session.txn_write_count(),
            1,
            "BEGIN within a transaction must not release its staged writes/ownership"
        );
        assert_eq!(
            ctx.mvcc.deadline_for_test(session.txn_snapshot().unwrap()),
            original
        );
        assert_eq!(
            command_tag(&execute_simple(&ctx, &mut session, "COMMIT").await).as_deref(),
            Some("COMMIT")
        );
        let rows = execute_simple(&ctx, &mut session, "SELECT v FROM kv WHERE k = 'same'").await;
        assert!(rows.iter().any(|m| matches!(m, BackendMessage::DataRow { columns } if columns == &vec![Some(b"after".to_vec())])));
        ctx.engine.shutdown().unwrap();
    }

    async fn writer_commit_expiry_boundary(after_apply: bool) {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('boundary', 'before')",
        )
        .await;
        execute_simple(&ctx, &mut session, "BEGIN").await;
        execute_simple(
            &ctx,
            &mut session,
            "UPDATE kv SET v = 'after' WHERE k = 'boundary'",
        )
        .await;
        if after_apply {
            let manager = ctx.mvcc.clone();
            let id = ctx.schema.snapshot().tables[&(ctx.default_schema.clone(), "kv".into())].id;
            let key = ferrosa_row_bridge::build_decorated_key(
                &[ferrosa_common::CqlValue::Text("boundary".into())],
                &[],
            )
            .unwrap();
            let slot = crate::mvcc::writer_ownership::stripe(key.key.as_bytes());
            crate::mvcc::AFTER_APPLY.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    assert!(manager.expire_all_snapshots_for_test() > 0);
                    assert!(
                        manager.writers.is_owned_for_test(id, slot),
                        "expiry must not steal durable commit ownership"
                    );
                }))
            });
        } else {
            crate::mvcc::MvccManager::expire_after_liveness_for_test(ctx.mvcc.clone());
        }
        let result = execute_simple(&ctx, &mut session, "COMMIT").await;
        if after_apply {
            assert_eq!(command_tag(&result).as_deref(), Some("COMMIT"));
        } else {
            assert!(
                is_error(&result, "40001"),
                "RC refresh must not reset original lifetime: {result:?}"
            );
        }
        let rows =
            execute_simple(&ctx, &mut session, "SELECT v FROM kv WHERE k = 'boundary'").await;
        let expected = if after_apply {
            b"after".to_vec()
        } else {
            b"before".to_vec()
        };
        assert_eq!(
            rows.iter()
                .filter_map(|m| match m {
                    BackendMessage::DataRow { columns } => Some(columns.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            vec![vec![Some(expected)]]
        );
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn writer_lifetime_expiring_before_apply_rolls_back() {
        writer_commit_expiry_boundary(false).await;
    }

    #[tokio::test]
    async fn writer_lifetime_expiring_after_apply_finishes_coherent_publication() {
        writer_commit_expiry_boundary(true).await;
    }

    #[tokio::test]
    async fn writer_resource_exhaustion_rolls_back_prior_staged_writes() {
        let (_dir, mut ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('one', 'before'), ('two', 'before')",
        )
        .await;
        Arc::get_mut(&mut ctx.mvcc).unwrap().writers =
            crate::mvcc::writer_ownership::WriterLocks::with_limits_for_test(2, 1);
        execute_simple(&ctx, &mut session, "BEGIN").await;
        assert_eq!(
            command_tag(
                &execute_simple(
                    &ctx,
                    &mut session,
                    "UPDATE kv SET v = 'after' WHERE k = 'one'"
                )
                .await
            )
            .as_deref(),
            Some("UPDATE 1")
        );
        let failure = execute_simple(
            &ctx,
            &mut session,
            "UPDATE kv SET v = 'after' WHERE k = 'two'",
        )
        .await;
        assert!(is_error(&failure, "53200"));
        assert!(session.in_failed_txn());
        assert_eq!(session.txn_write_count(), 0);
        assert_eq!(
            command_tag(&execute_simple(&ctx, &mut session, "COMMIT").await).as_deref(),
            Some("ROLLBACK")
        );
        for key in ["one", "two"] {
            let rows = execute_simple(
                &ctx,
                &mut session,
                &format!("SELECT v FROM kv WHERE k = '{key}'"),
            )
            .await;
            assert_eq!(
                rows.iter()
                    .filter_map(|m| match m {
                        BackendMessage::DataRow { columns } => Some(columns.clone()),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
                vec![vec![Some(b"before".to_vec())]]
            );
            execute_simple(&ctx, &mut session, "BEGIN").await;
            assert_eq!(
                command_tag(
                    &execute_simple(
                        &ctx,
                        &mut session,
                        &format!("UPDATE kv SET v = 'probe' WHERE k = '{key}'")
                    )
                    .await
                )
                .as_deref(),
                Some("UPDATE 1")
            );
            execute_simple(&ctx, &mut session, "ROLLBACK").await;
        }
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn writer_commit_resource_exhaustion_releases_partial_acquisition() {
        let (_dir, mut ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('one', 'before'), ('two', 'before')",
        )
        .await;
        Arc::get_mut(&mut ctx.mvcc).unwrap().writers =
            crate::mvcc::writer_ownership::WriterLocks::with_limits_for_test(2, 1);
        execute_simple(&ctx, &mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        for key in ["one", "two"] {
            assert_eq!(
                command_tag(
                    &execute_simple(
                        &ctx,
                        &mut session,
                        &format!("UPDATE kv SET v = 'after' WHERE k = '{key}'")
                    )
                    .await
                )
                .as_deref(),
                Some("UPDATE 1")
            );
        }
        assert!(is_error(
            &execute_simple(&ctx, &mut session, "COMMIT").await,
            "53200"
        ));
        for key in ["one", "two"] {
            let rows = execute_simple(
                &ctx,
                &mut session,
                &format!("SELECT v FROM kv WHERE k = '{key}'"),
            )
            .await;
            assert_eq!(
                rows.iter()
                    .filter_map(|m| match m {
                        BackendMessage::DataRow { columns } => Some(columns.clone()),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
                vec![vec![Some(b"before".to_vec())]]
            );
            execute_simple(&ctx, &mut session, "BEGIN").await;
            assert_eq!(
                command_tag(
                    &execute_simple(
                        &ctx,
                        &mut session,
                        &format!("UPDATE kv SET v = 'probe' WHERE k = '{key}'")
                    )
                    .await
                )
                .as_deref(),
                Some("UPDATE 1")
            );
            execute_simple(&ctx, &mut session, "ROLLBACK").await;
        }
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn writer_lifetime_is_original_begin_across_rc_refresh() {
        let (_dir, mut ctx) = make_ctx().await;
        ctx.mvcc = Arc::new(crate::mvcc::MvccManager::with_max_age_for_test(
            Duration::from_secs(1),
        ));
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "BEGIN").await;
        let original = ctx.mvcc.deadline_for_test(session.txn_snapshot().unwrap());
        for _ in 0..3 {
            let refreshed = read_snapshot(&ctx, &session);
            assert!(ctx.mvcc.deadline_for_test(&refreshed) >= original);
            assert_eq!(
                ctx.mvcc.deadline_for_test(session.txn_snapshot().unwrap()),
                original
            );
            assert!(!is_error(
                &execute_simple(&ctx, &mut session, "SELECT 1").await,
                "40001"
            ));
        }
        tokio::time::sleep_until(original.into()).await;
        assert!(
            is_error(
                &execute_simple(&ctx, &mut session, "SELECT 1").await,
                "40001"
            ),
            "original BEGIN age expires without waiting for a periodic reaper"
        );
        assert!(session.in_failed_txn());
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn writer_lifetime_expiry_wakes_waiter_and_releases_preowned_rows() {
        use std::future::Future;
        let (_dir, ctx) = make_ctx().await;
        let mut owner = Session::new(superuser());
        let mut waiter = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut owner,
            "INSERT INTO kv (k, v) VALUES ('one', '0'), ('two', '0')",
        )
        .await;
        execute_simple(&ctx, &mut owner, "BEGIN").await;
        execute_simple(&ctx, &mut waiter, "BEGIN").await;
        execute_simple(
            &ctx,
            &mut owner,
            "UPDATE kv SET v = 'owner' WHERE k = 'one'",
        )
        .await;
        execute_simple(
            &ctx,
            &mut waiter,
            "UPDATE kv SET v = 'waiter' WHERE k = 'two'",
        )
        .await;
        let mut waiting = Box::pin(execute_simple(
            &ctx,
            &mut waiter,
            "UPDATE kv SET v = 'waiter' WHERE k = 'one'",
        ));
        std::future::poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            if ctx.mvcc.writers.has_waiters_for_test() {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await;
        assert!(ctx.mvcc.expire_all_snapshots_for_test() >= 2);
        let messages = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("expired waiter must wake while owner still holds its lease");
        assert!(is_error(&messages, "40001"));
        assert!(waiter.in_failed_txn());
        assert_eq!(waiter.txn_write_count(), 0);
        drop(owner);
        let mut fresh = Session::new(superuser());
        let messages = execute_simple(
            &ctx,
            &mut fresh,
            "UPDATE kv SET v = 'clean' WHERE k = 'two'",
        )
        .await;
        assert_eq!(command_tag(&messages).as_deref(), Some("UPDATE 1"));
        ctx.engine.shutdown().unwrap();
    }

    async fn read_ready_for_writer_test(client: &mut tokio::io::DuplexStream) -> Vec<u8> {
        let mut result = Vec::new();
        loop {
            let mut header = [0; 5];
            client.read_exact(&mut header).await.unwrap();
            let len = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
            let mut body = vec![0; len - 4];
            client.read_exact(&mut body).await.unwrap();
            result.extend_from_slice(&header);
            result.extend_from_slice(&body);
            if header[0] == b'Z' {
                return result;
            }
        }
    }

    #[tokio::test]
    async fn writer_lifetime_expiry_releases_idle_owner_without_client_input() {
        let (_dir, ctx) = make_ctx().await;
        let mut seed = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('idle', 'before')",
        )
        .await;
        let id = ctx.schema.snapshot().tables[&(ctx.default_schema.clone(), "kv".into())].id;
        let key = ferrosa_row_bridge::build_decorated_key(
            &[ferrosa_common::CqlValue::Text("idle".into())],
            &[],
        )
        .unwrap();
        let slot = crate::mvcc::writer_ownership::stripe(key.key.as_bytes());
        let (mut client, mut socket) = tokio::io::duplex(4096);
        let mut frames = BytesMut::new();
        frames.extend_from_slice(&pg_query("BEGIN"));
        frames.extend_from_slice(&pg_query(
            "UPDATE kv SET v = 'uncommitted' WHERE k = 'idle'",
        ));
        let serving = async {
            query_loop(
                &mut socket,
                &mut frames,
                &ctx,
                Session::new(superuser()),
                &mut [0; 1024],
            )
            .await
            .unwrap();
        };
        let driving = async {
            read_ready_for_writer_test(&mut client).await;
            let updated = read_ready_for_writer_test(&mut client).await;
            assert!(String::from_utf8_lossy(&updated).contains("UPDATE 1"));
            assert!(ctx.mvcc.writers.is_owned_for_test(id, slot));
            assert_eq!(ctx.mvcc.expire_all_snapshots_for_test(), 1);
            let mut probe = crate::mvcc::writer_ownership::WriterLease::default();
            tokio::time::timeout(
                Duration::from_secs(1),
                probe.acquire(&ctx.mvcc.writers, id, slot),
            )
            .await
            .expect("idle expired owner must release without another frame")
            .unwrap();
            drop(probe);
            client.write_all(&pg_query("SELECT 1")).await.unwrap();
            let expired = read_ready_for_writer_test(&mut client).await;
            assert!(String::from_utf8_lossy(&expired).contains("40001"));
            client.write_all(&pg_query("COMMIT")).await.unwrap();
            let rollback = read_ready_for_writer_test(&mut client).await;
            assert!(String::from_utf8_lossy(&rollback).contains("ROLLBACK"));
            client.write_all(&pg_frame(b'X', &[])).await.unwrap();
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(serving, driving);
        })
        .await
        .unwrap();
        let rows = execute_simple(&ctx, &mut seed, "SELECT v FROM kv WHERE k = 'idle'").await;
        assert_eq!(
            rows.iter()
                .filter_map(|m| match m {
                    BackendMessage::DataRow { columns } => Some(columns.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            vec![vec![Some(b"before".to_vec())]]
        );
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn select_inside_txn_still_works() {
        // A read inside a transaction is served normally (it does not buffer).
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "BEGIN").await;
        let m = execute_simple(&ctx, &mut session, "SELECT 1").await;
        assert!(
            m.iter()
                .any(|x| matches!(x, BackendMessage::DataRow { .. })),
            "SELECT 1 inside a txn returns a row: {m:?}"
        );
        assert!(!is_error(&m, "0A000"));
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn transaction_reads_keep_the_begin_snapshot_after_a_concurrent_commit() {
        let (_dir, ctx) = make_ctx().await;
        let mut reader = Session::new(superuser());
        let mut writer = Session::new(superuser());

        let inserted = execute_simple(
            &ctx,
            &mut writer,
            "INSERT INTO kv (k, v) VALUES ('snapshot-row', 'before')",
        )
        .await;
        assert!(
            matches!(&inserted[..], [BackendMessage::CommandComplete { tag }] if tag == "INSERT 0 1"),
            "fixture insert must succeed: {inserted:?}"
        );

        let begin = execute_simple(&ctx, &mut reader, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        assert!(
            matches!(&begin[..], [BackendMessage::CommandComplete { tag }] if tag == "BEGIN"),
            "serializable transaction must start: {begin:?}"
        );
        let read_value = |messages: &[BackendMessage]| {
            messages.iter().find_map(|message| match message {
                BackendMessage::DataRow { columns } => columns
                    .first()
                    .and_then(Option::as_ref)
                    .and_then(|bytes| String::from_utf8(bytes.clone()).ok()),
                _ => None,
            })
        };
        let before = execute_simple(
            &ctx,
            &mut reader,
            "SELECT v FROM kv WHERE k = 'snapshot-row'",
        )
        .await;
        assert_eq!(read_value(&before).as_deref(), Some("before"));

        let updated = execute_simple(
            &ctx,
            &mut writer,
            "UPDATE kv SET v = 'after' WHERE k = 'snapshot-row'",
        )
        .await;
        assert!(
            matches!(&updated[..], [BackendMessage::CommandComplete { tag }] if tag == "UPDATE 1"),
            "concurrent update must commit: {updated:?}"
        );

        let after = execute_simple(
            &ctx,
            &mut reader,
            "SELECT v FROM kv WHERE k = 'snapshot-row'",
        )
        .await;
        assert_eq!(
            read_value(&after).as_deref(),
            Some("before"),
            "a transaction must read from its BEGIN snapshot after another session commits"
        );

        execute_simple(&ctx, &mut reader, "ROLLBACK").await;
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn expired_transaction_rejects_followup_read_instead_of_using_current_rows() {
        let (_dir, ctx) = make_ctx().await;
        let mut reader = Session::new(superuser());
        let mut writer = Session::new(superuser());

        execute_simple(
            &ctx,
            &mut writer,
            "INSERT INTO kv (k, v) VALUES ('expired-read', 'before')",
        )
        .await;
        execute_simple(&ctx, &mut reader, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(
            &ctx,
            &mut writer,
            "UPDATE kv SET v = 'after' WHERE k = 'expired-read'",
        )
        .await;

        assert_eq!(ctx.mvcc.expire_all_snapshots_for_test(), 1);
        let messages = execute_simple(
            &ctx,
            &mut reader,
            "SELECT v FROM kv WHERE k = 'expired-read'",
        )
        .await;
        assert!(
            is_error(&messages, "40001"),
            "an expired transaction must fail instead of reading the newer row: {messages:?}"
        );
        assert!(reader.in_failed_txn());

        execute_simple(&ctx, &mut reader, "ROLLBACK").await;
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn expired_read_only_transaction_cannot_commit_successfully() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        assert_eq!(ctx.mvcc.expire_all_snapshots_for_test(), 1);

        let messages = execute_simple(&ctx, &mut session, "COMMIT").await;
        assert!(
            is_error(&messages, "40001"),
            "expired read-only transactions must fail serialization validation: {messages:?}"
        );
        assert!(!session.in_txn(), "the failed transaction is ended");

        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn expired_transaction_rejects_extended_protocol_dml_before_buffering() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        assert_eq!(ctx.mvcc.expire_all_snapshots_for_test(), 1);

        assert!(matches!(
            session.on_parse(
                "insert".to_string(),
                "INSERT INTO kv (k, v) VALUES ($1, 'late-write')",
                vec![25],
            ),
            BackendMessage::ParseComplete
        ));
        assert!(matches!(
            session.on_bind(
                "expired-portal".to_string(),
                "insert".to_string(),
                &[],
                &[Some(b"expired-write".to_vec())],
                vec![],
                &crate::jsonb_wire::test_limits()
            ),
            BackendMessage::BindComplete
        ));

        let messages = execute_portal_inner(&ctx, &mut session, "expired-portal").await;
        assert!(
            is_error(&messages, "40001"),
            "expired extended DML must fail before it is acknowledged: {messages:?}"
        );
        assert!(session.in_failed_txn());
        assert_eq!(session.txn_writes().len(), 0);

        execute_simple(&ctx, &mut session, "ROLLBACK").await;
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn serializable_transaction_reads_its_own_buffered_insert() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        execute_simple(&ctx, &mut session, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(
            &ctx,
            &mut session,
            "INSERT INTO kv (k, v) VALUES ('own-write', 'visible')",
        )
        .await;

        let result =
            execute_simple(&ctx, &mut session, "SELECT v FROM kv WHERE k = 'own-write'").await;
        let value = result.iter().find_map(|message| match message {
            BackendMessage::DataRow { columns } => columns
                .first()
                .and_then(Option::as_ref)
                .and_then(|bytes| String::from_utf8(bytes.clone()).ok()),
            _ => None,
        });
        assert_eq!(value.as_deref(), Some("visible"));
        execute_simple(&ctx, &mut session, "ROLLBACK").await;
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn transaction_reads_its_own_update_and_delete_but_rollback_hides_them() {
        let (_dir, ctx) = make_ctx().await;
        let mut seed = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('own-update', 'old')",
        )
        .await;
        let mut writer = Session::new(superuser());
        let mut observer = Session::new(superuser());
        execute_simple(&ctx, &mut writer, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(
            &ctx,
            &mut writer,
            "UPDATE kv SET v = 'new' WHERE k = 'own-update'",
        )
        .await;
        let updated =
            execute_simple(&ctx, &mut writer, "SELECT v FROM kv WHERE k = 'own-update'").await;
        assert_eq!(read_first_text_column(&updated).as_deref(), Some("new"));

        execute_simple(&ctx, &mut writer, "DELETE FROM kv WHERE k = 'own-update'").await;
        let deleted =
            execute_simple(&ctx, &mut writer, "SELECT v FROM kv WHERE k = 'own-update'").await;
        assert_eq!(read_first_text_column(&deleted), None);
        assert_eq!(
            row_count(&ctx, "own-update").await,
            1,
            "uncommitted writes stay invisible to other sessions"
        );

        execute_simple(&ctx, &mut writer, "ROLLBACK").await;
        let after_rollback = execute_simple(
            &ctx,
            &mut observer,
            "SELECT v FROM kv WHERE k = 'own-update'",
        )
        .await;
        assert_eq!(
            read_first_text_column(&after_rollback).as_deref(),
            Some("old")
        );
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn serializable_read_write_skew_is_rejected_at_commit() {
        let (_dir, ctx) = make_ctx().await;
        let mut seed = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('left', '0')",
        )
        .await;
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('right', '0')",
        )
        .await;

        let mut first = Session::new(superuser());
        let mut second = Session::new(superuser());
        execute_simple(&ctx, &mut first, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(&ctx, &mut second, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(&ctx, &mut first, "SELECT v FROM kv WHERE k = 'right'").await;
        execute_simple(&ctx, &mut second, "SELECT v FROM kv WHERE k = 'left'").await;
        execute_simple(&ctx, &mut first, "UPDATE kv SET v = '1' WHERE k = 'left'").await;
        execute_simple(&ctx, &mut second, "UPDATE kv SET v = '1' WHERE k = 'right'").await;

        let first_commit = execute_simple(&ctx, &mut first, "COMMIT").await;
        assert!(
            matches!(&first_commit[..], [BackendMessage::CommandComplete { tag }] if tag == "COMMIT")
        );
        let second_commit = execute_simple(&ctx, &mut second, "COMMIT").await;
        assert!(
            is_error(&second_commit, "40001"),
            "stale serializable write must abort: {second_commit:?}"
        );
        let unchanged =
            execute_simple(&ctx, &mut first, "SELECT v FROM kv WHERE k = 'right'").await;
        assert_eq!(read_first_text_column(&unchanged).as_deref(), Some("0"));

        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn serializable_predicate_read_detects_a_phantom_insert() {
        let (_dir, ctx) = make_ctx().await;
        let mut seed = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut seed,
            "INSERT INTO kv (k, v) VALUES ('anchor', '0')",
        )
        .await;

        let mut reader = Session::new(superuser());
        let mut inserter = Session::new(superuser());
        execute_simple(&ctx, &mut reader, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(&ctx, &mut reader, "SELECT v FROM kv WHERE k = 'missing'").await;
        execute_simple(&ctx, &mut inserter, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        execute_simple(
            &ctx,
            &mut inserter,
            "INSERT INTO kv (k, v) VALUES ('missing', 'phantom')",
        )
        .await;
        assert!(
            matches!(&execute_simple(&ctx, &mut inserter, "COMMIT").await[..], [BackendMessage::CommandComplete { tag }] if tag == "COMMIT")
        );

        execute_simple(
            &ctx,
            &mut reader,
            "UPDATE kv SET v = '1' WHERE k = 'anchor'",
        )
        .await;
        let commit = execute_simple(&ctx, &mut reader, "COMMIT").await;
        assert!(
            is_error(&commit, "40001"),
            "predicate phantom must abort: {commit:?}"
        );
        ctx.engine.shutdown().unwrap();
    }

    #[tokio::test]
    async fn extended_protocol_select_uses_serializable_snapshot() {
        let (_dir, ctx) = make_ctx().await;
        let mut writer = Session::new(superuser());
        execute_simple(
            &ctx,
            &mut writer,
            "INSERT INTO kv (k, v) VALUES ('extended-snapshot', 'before')",
        )
        .await;

        let mut reader = Session::new(superuser());
        execute_simple(&ctx, &mut reader, "BEGIN ISOLATION LEVEL SERIALIZABLE").await;
        reader.on_parse(
            "read".to_string(),
            "SELECT v FROM kv WHERE k = 'extended-snapshot'",
            vec![],
        );
        reader.on_bind(
            "portal".to_string(),
            "read".to_string(),
            &[],
            &[],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        let first = execute_portal(&ctx, &mut reader, "portal").await;
        assert_eq!(read_first_text_column(&first).as_deref(), Some("before"));

        execute_simple(
            &ctx,
            &mut writer,
            "UPDATE kv SET v = 'after' WHERE k = 'extended-snapshot'",
        )
        .await;
        // A portal run to its end returns no more rows (PostgreSQL), so read
        // again through a fresh bind of the same statement.
        reader.on_bind(
            "portal".to_string(),
            "read".to_string(),
            &[],
            &[],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        let second = execute_portal(&ctx, &mut reader, "portal").await;
        assert_eq!(read_first_text_column(&second).as_deref(), Some("before"));
        execute_simple(&ctx, &mut reader, "ROLLBACK").await;
        ctx.engine.shutdown().unwrap();
    }

    // ---- `::` cast: pgbench's object-existence check (`$1::pg_catalog.regclass`) ----

    /// pgbench -i's object-existence check, the exact statement and the exact
    /// protocol (Parse → Bind → Execute) the server runs:
    ///
    /// ```text
    /// SELECT relkind FROM pg_catalog.pg_class WHERE oid=$1::pg_catalog.regclass
    /// ```
    ///
    /// with `$1` bound to a real relation name. Before `::` existed the lexer
    /// refused the `:` with `bad token: :`. The cast must now resolve the name to
    /// the relation's real `pg_class.oid` — the SAME OID `pg_class` projects — so the
    /// `oid =` comparison matches and the query returns that relation's actual
    /// `relkind` ('r' for an ordinary table), not merely "no error".
    #[tokio::test]
    async fn the_pgbench_object_existence_check_returns_the_real_relkind() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        assert!(matches!(
            session.on_parse(
                "exists".to_string(),
                "SELECT relkind FROM pg_catalog.pg_class WHERE oid=$1::pg_catalog.regclass",
                vec![],
            ),
            BackendMessage::ParseComplete
        ));
        assert!(matches!(
            session.on_bind(
                "p".to_string(),
                "exists".to_string(),
                &[],
                &[Some(b"kv".to_vec())],
                vec![],
                &crate::jsonb_wire::test_limits(),
            ),
            BackendMessage::BindComplete
        ));

        let messages = execute_portal(&ctx, &mut session, "p").await;
        assert!(
            !messages
                .iter()
                .any(|m| matches!(m, BackendMessage::ErrorResponse { .. })),
            "the object-existence check must not error: {messages:?}"
        );
        assert_eq!(
            read_first_text_column(&messages).as_deref(),
            Some("r"),
            "the cast resolved `kv` to its real oid, so pg_class returned its relkind"
        );
        ctx.engine.shutdown().unwrap();
    }

    /// Negative control for the case above: an unresolvable relation name is an
    /// ERROR (PostgreSQL `42P01`), never an empty result that a client would read
    /// as "the object does not exist".
    #[tokio::test]
    async fn the_pgbench_object_existence_check_errors_on_an_unknown_relation() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        session.on_parse(
            "exists".to_string(),
            "SELECT relkind FROM pg_catalog.pg_class WHERE oid=$1::pg_catalog.regclass",
            vec![],
        );
        session.on_bind(
            "p".to_string(),
            "exists".to_string(),
            &[],
            &[Some(b"no_such_relation".to_vec())],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );

        let messages = execute_portal(&ctx, &mut session, "p").await;
        assert!(
            is_error(&messages, "42P01"),
            "an unresolvable relation name must be undefined_table: {messages:?}"
        );
        assert!(
            !messages
                .iter()
                .any(|m| matches!(m, BackendMessage::DataRow { .. })),
            "and must not be an empty result that looks like success: {messages:?}"
        );
        ctx.engine.shutdown().unwrap();
    }

    /// The `pg_catalog.pg_class` projection is served to the query path (the cast
    /// test above depends on it): a plain simple query reads a relation's relkind
    /// with no cast involved.
    #[tokio::test]
    async fn pg_catalog_pg_class_is_queryable_and_reports_relkind() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let messages = execute_simple(
            &ctx,
            &mut session,
            "SELECT relkind FROM pg_catalog.pg_class WHERE relname = 'kv'",
        )
        .await;
        assert_eq!(read_first_text_column(&messages).as_deref(), Some("r"));
        ctx.engine.shutdown().unwrap();
    }

    /// A select-list `::regclass` resolves the same way the WHERE one does:
    /// `'kv'::regclass` yields the relation's `pg_class.oid` (as an integer).
    #[tokio::test]
    async fn a_scalar_regclass_cast_yields_the_relations_oid() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let messages = execute_simple(&ctx, &mut session, "SELECT 'kv'::regclass").await;
        let expected = crate::catalog::resolve_regclass(&ctx.schema, "public", "kv")
            .expect("kv resolves to its oid")
            .to_string();
        assert_eq!(
            read_first_text_column(&messages).as_deref(),
            Some(expected.as_str()),
            "the scalar cast must resolve to the real oid, not be dropped"
        );
        ctx.engine.shutdown().unwrap();
    }

    /// A cast to a type ferrosa does not implement is refused BY NAME when the
    /// statement is prepared (never accepted and ignored): the type as written is
    /// in the message. (`::text` is a real cast now; `::nowhere` is not.)
    #[tokio::test]
    async fn a_cast_to_an_unsupported_type_is_refused_by_name() {
        let (_dir, ctx) = make_ctx().await;
        let mut session = Session::new(superuser());
        let response = session.on_parse(
            "bad".to_string(),
            "SELECT relkind FROM pg_catalog.pg_class WHERE oid = $1::nowhere",
            vec![],
        );
        match response {
            BackendMessage::ErrorResponse { fields } => {
                assert_eq!(fields[1], (b'C', "0A000".to_string()));
                assert!(
                    fields[2].1.contains("nowhere"),
                    "the refusal names the type: {fields:?}"
                );
            }
            other => panic!("expected ErrorResponse, got {other:?}"),
        }
        ctx.engine.shutdown().unwrap();
    }

    fn read_first_text_column(messages: &[BackendMessage]) -> Option<String> {
        messages.iter().find_map(|message| match message {
            BackendMessage::DataRow { columns } => columns
                .first()
                .and_then(Option::as_ref)
                .and_then(|bytes| String::from_utf8(bytes.clone()).ok()),
            _ => None,
        })
    }

    /// Frame one frontend message exactly as a client would: a tag byte, a big-endian length
    /// that includes the length word itself, then the body.
    fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + body.len());
        out.push(tag);
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    /// A simple-query (`Q`) message carrying one NUL-terminated SQL string.
    fn pg_query(sql: &str) -> Vec<u8> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        pg_frame(b'Q', &body)
    }

    /// A `CopyData` (`d`) frame.
    fn pg_copy_data(data: &[u8]) -> Vec<u8> {
        pg_frame(b'd', data)
    }

    /// Drive a whole client byte stream through the REAL connection loop (`query_loop`) and
    /// return everything the server wrote back, as text.
    ///
    /// This is the seam the `COPY` tests in `copy_stdin.rs` do NOT cross: they call
    /// `copy_stdin::drive` directly. Only `query_loop` holds the fast-path gate that decides
    /// whether a `COPY` statement is handed to `drive` at all, so only a test that runs through
    /// here can prove the handshake actually happens.
    async fn run_wire(ctx: &QueryContext, wire: &[u8]) -> String {
        String::from_utf8_lossy(&run_wire_bytes(ctx, wire).await).into_owned()
    }

    /// [`run_wire`], returning the reply's raw bytes (binary result columns intact).
    async fn run_wire_bytes(ctx: &QueryContext, wire: &[u8]) -> Vec<u8> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        // The pipe must hold the whole request plus the server's reply without a reader running.
        client.write_all(wire).await.unwrap();

        let mut frames = bytes::BytesMut::new();
        let mut read_buf = vec![0u8; 1 << 16];
        let auth = superuser();
        query_loop(
            &mut server,
            &mut frames,
            ctx,
            Session::new(auth),
            &mut read_buf,
        )
        .await
        .expect("query_loop returns on Terminate or EOF");
        // Close our end so the read below reaches EOF instead of blocking forever.
        drop(server);

        let mut reply = Vec::new();
        let mut buf = vec![0u8; 1 << 16];
        loop {
            match tokio::time::timeout(std::time::Duration::from_millis(500), client.read(&mut buf))
                .await
            {
                Ok(Ok(0)) | Ok(Err(_)) | Err(_) => break,
                Ok(Ok(n)) => reply.extend_from_slice(&buf[..n]),
            }
        }
        reply
    }

    /// Count the `CopyInResponse` frames in a server reply — the 8-byte ack `G`, length `7`,
    /// format `0`, column count `0`. Counting the FRAME rather than the letter `G` is deliberate:
    /// a payload line or a command tag may legitimately contain a `G`.
    ///
    /// The ack is the one and only cue for the client to start streaming, so a second one — a
    /// stale copy carried into the tail write — re-cues a real client into copy mode.
    fn copy_in_responses(text: &str) -> usize {
        const FRAME: [u8; 8] = [b'G', 0, 0, 0, 7, 0, 0, 0];
        text.as_bytes()
            .windows(FRAME.len())
            .filter(|window| *window == FRAME)
            .count()
    }

    /// `pgbench -i` (client-side data generation) speaks the LEGACY libpq copy protocol: it sends
    /// the copy rows, then the in-band end-of-data marker `\.` as a `CopyData` line, and only then
    /// calls `PQendcopy`, which sends a `CopyDone`. A server that does not honor `\.` decodes it as
    /// a bad payload (a lone `\` before `.` is an unknown escape) and the whole load fails.
    ///
    /// This drives the exact byte stream through `query_loop` and asserts the rows LAND.
    #[tokio::test]
    async fn pgbench_legacy_copy_end_marker_lands_rows() {
        let (_dir, ctx) = make_ctx().await;
        let mut wire = Vec::new();
        wire.extend(pg_query("copy kv from stdin with (freeze on)"));
        wire.extend(pg_copy_data(b"a\tb\n"));
        // pgbench's `PQputline(con, "\\.\n")`.
        wire.extend(pg_copy_data(b"\\.\n"));
        // `PQendcopy` sends `CopyDone`.
        wire.extend(pg_frame(b'c', &[]));
        wire.extend(pg_frame(b'X', &[])); // Terminate

        let text = run_wire(&ctx, &wire).await;

        assert!(
            text.starts_with('G'),
            "the COPY must be acknowledged with CopyInResponse first: {text:?}"
        );
        assert!(
            text.contains("COPY 1"),
            "the row before the `\\.` marker must be reported as loaded: {text:?}"
        );
        assert!(
            !text.contains("22P04"),
            "the `\\.` marker must not be decoded as a payload error: {text:?}"
        );
        assert!(
            !text.contains("08P01"),
            "the trailing CopyDone from PQendcopy must not be a protocol violation: {text:?}"
        );
        assert_eq!(
            copy_in_responses(&text),
            1,
            "pgbench's legacy COPY is acknowledged exactly once: {text:?}"
        );
        assert_eq!(
            row_count(&ctx, "a").await,
            1,
            "the row must have landed, not merely been acknowledged"
        );
    }

    /// The fast-path gate in `query_loop` and the ordinary parser must agree on what a COPY
    /// statement is. psql appends the statement terminator, so the wire text carries a trailing
    /// `;`; the gate must still route it to `copy_stdin::drive`.
    #[tokio::test]
    async fn a_copy_statement_with_a_trailing_semicolon_still_enters_copy_mode() {
        let (_dir, ctx) = make_ctx().await;
        let mut wire = Vec::new();
        wire.extend(pg_query("copy kv from stdin;"));
        wire.extend(pg_copy_data(b"z\tq\n"));
        wire.extend(pg_frame(b'c', &[]));
        wire.extend(pg_frame(b'X', &[]));

        let text = run_wire(&ctx, &wire).await;

        assert!(
            text.starts_with('G'),
            "a trailing `;` must still open COPY mode: {text:?}"
        );
        assert!(text.contains("COPY 1"), "the row is counted: {text:?}");
        assert_eq!(row_count(&ctx, "z").await, 1, "the row must have landed");
    }

    /// `pgbench -i` wraps its whole data load in `begin` → 3× `COPY` → `commit`. The
    /// SAME `COPY ... FROM STDIN` that works in autocommit must therefore also enter
    /// COPY mode when a transaction block is open. The gate that decides this lives in
    /// `query_loop` (the fast-path `COPY` check), NOT in `copy_stdin::drive`, so this
    /// test drives the whole `BEGIN`/`Query(copy)`/`CopyData`/`CopyDone`/`COMMIT` byte
    /// stream through `query_loop` — the seam the existing transactional COPY tests
    /// (`run_copy_in`) bypass by calling `drive()` directly. That bypass is why a green
    /// suite coexisted with a live `PQendcopy failed`.
    ///
    /// RED first: before the fix, the COPY's `Query` never reaches `drive`, the client's
    /// payload arrives as stray frames, and the server answers `08P01` instead of
    /// `CopyInResponse`. Asserting the rows LAND (read back) is the point: an
    /// acknowledgement that drops the payload would also "not error".
    #[tokio::test]
    async fn copy_inside_a_transaction_over_the_wire_enters_copy_mode_and_lands_rows() {
        let (_dir, ctx) = make_ctx().await;
        let mut wire = Vec::new();
        wire.extend(pg_query("BEGIN"));
        wire.extend(pg_query("copy kv from stdin"));
        wire.extend(pg_copy_data(b"a\tb\n"));
        wire.extend(pg_frame(b'c', &[])); // CopyDone
        wire.extend(pg_query("COMMIT"));
        wire.extend(pg_frame(b'X', &[])); // Terminate

        let text = run_wire(&ctx, &wire).await;

        assert!(
            text.contains('G'),
            "a COPY inside a transaction must still be acknowledged with \
             CopyInResponse: {text:?}"
        );
        assert!(
            !text.contains("08P01"),
            "the payload must not be rejected as stray frames outside a COPY: {text:?}"
        );
        assert!(
            text.contains("COPY 1"),
            "the COPY still reports its own row count: {text:?}"
        );
        assert_eq!(
            copy_in_responses(&text),
            1,
            "the COPY is acknowledged exactly once: {text:?}"
        );
        assert_eq!(
            row_count(&ctx, "a").await,
            1,
            "the row must land after COMMIT — the whole point of the fix"
        );
    }

    /// The ACID half, through the same `query_loop` seam: a COPY inside a transaction
    /// whose `ROLLBACK` follows must leave NO rows. Without this, "it entered COPY mode"
    /// could still mean a COPY that writes regardless of the block's outcome.
    #[tokio::test]
    async fn copy_inside_a_rolled_back_transaction_over_the_wire_leaves_no_rows() {
        let (_dir, ctx) = make_ctx().await;
        let mut wire = Vec::new();
        wire.extend(pg_query("BEGIN"));
        wire.extend(pg_query("copy kv from stdin"));
        wire.extend(pg_copy_data(b"a\tb\n"));
        wire.extend(pg_frame(b'c', &[]));
        wire.extend(pg_query("ROLLBACK"));
        wire.extend(pg_frame(b'X', &[]));

        let text = run_wire(&ctx, &wire).await;

        assert!(
            text.contains("COPY 1"),
            "the COPY itself succeeds inside the block: {text:?}"
        );
        assert!(
            !text.contains("08P01"),
            "no stray-frame rejection: {text:?}"
        );
        assert_eq!(
            copy_in_responses(&text),
            1,
            "the COPY is acknowledged exactly once: {text:?}"
        );
        assert_eq!(
            row_count(&ctx, "a").await,
            0,
            "ROLLBACK must discard the buffered COPY rows"
        );
    }

    /// The legacy `\.` end-of-data marker must keep working when the COPY runs inside a
    /// transaction too — `pgbench -i` sends it in exactly that shape.
    #[tokio::test]
    async fn copy_inside_a_transaction_honors_the_legacy_marker() {
        let (_dir, ctx) = make_ctx().await;
        let mut wire = Vec::new();
        wire.extend(pg_query("BEGIN"));
        wire.extend(pg_query("copy kv from stdin with (freeze on)"));
        wire.extend(pg_copy_data(b"a\tb\n"));
        wire.extend(pg_copy_data(b"\\.\n"));
        wire.extend(pg_frame(b'c', &[]));
        wire.extend(pg_query("COMMIT"));
        wire.extend(pg_frame(b'X', &[]));

        let text = run_wire(&ctx, &wire).await;

        assert!(
            text.contains('G'),
            "COPY mode must open inside the transaction: {text:?}"
        );
        assert!(
            !text.contains("22P04"),
            "the `\\.` marker must not be decoded as a payload error: {text:?}"
        );
        assert!(text.contains("COPY 1"), "the row is counted: {text:?}");
        assert_eq!(
            copy_in_responses(&text),
            1,
            "the COPY is acknowledged exactly once, marker and all: {text:?}"
        );
        assert_eq!(
            row_count(&ctx, "a").await,
            1,
            "the row before the marker must land on COMMIT"
        );
    }
    #[derive(Default)]
    struct RecordedWire {
        bytes: Vec<u8>,
        writes: usize,
    }

    impl tokio::io::AsyncRead for RecordedWire {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            _: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    impl tokio::io::AsyncWrite for RecordedWire {
        fn poll_write(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            bytes: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            self.writes += 1;
            self.bytes.extend_from_slice(bytes);
            std::task::Poll::Ready(Ok(bytes.len()))
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn extended_point_reply_is_batched_at_sync() {
        let (_dir, ctx) = point_lookup_fixture().await;
        let mut frames = BytesMut::new();
        frames.extend_from_slice(&pg_frame(
            b'P',
            b"\0SELECT v FROM kv WHERE k = 'good'\0\0\0",
        ));
        frames.extend_from_slice(&pg_frame(b'B', &[0; 8]));
        frames.extend_from_slice(&pg_frame(b'D', b"P\0"));
        frames.extend_from_slice(&pg_frame(b'E', &[0; 5]));
        frames.extend_from_slice(&pg_frame(b'S', &[]));
        frames.extend_from_slice(&pg_frame(b'X', &[]));
        let mut wire = RecordedWire::default();
        query_loop(
            &mut wire,
            &mut frames,
            &ctx,
            Session::new(superuser()),
            &mut [0; 4096],
        )
        .await
        .unwrap();
        let mut tags = Vec::new();
        let mut rest = wire.bytes.as_slice();
        while !rest.is_empty() {
            tags.push(rest[0]);
            let len = i32::from_be_bytes(rest[1..5].try_into().unwrap()) as usize;
            if rest[0] == b'D' {
                assert_eq!(&rest[11..1 + len], b"expected");
            }
            rest = &rest[1 + len..];
        }
        assert_eq!(tags, b"12TDCZ");
        assert_eq!(
            wire.writes, 1,
            "all replies for the bounded point read flush at Sync"
        );
    }

    #[tokio::test]
    async fn explicit_flush_delivers_parse_and_pending_error_before_sync() {
        let (_dir, ctx) = make_ctx().await;
        for query in ["SELECT 1", "SELECT FROM"] {
            let (mut client, mut server) = tokio::io::duplex(4096);
            let mut frames = BytesMut::new();
            let mut parse = vec![0];
            parse.extend_from_slice(query.as_bytes());
            parse.extend_from_slice(&[0, 0, 0]);
            frames.extend_from_slice(&pg_frame(b'P', &parse));
            frames.extend_from_slice(&pg_frame(b'H', &[]));
            let serving = async {
                query_loop(
                    &mut server,
                    &mut frames,
                    &ctx,
                    Session::new(superuser()),
                    &mut [0; 1024],
                )
                .await
                .unwrap();
            };
            let receiving = async {
                let mut response = [0; 5];
                tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    client.read_exact(&mut response),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(response[0], if query == "SELECT 1" { b'1' } else { b'E' });
                client.write_all(&pg_frame(b'S', &[])).await.unwrap();
                client.write_all(&pg_frame(b'X', &[])).await.unwrap();
            };
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(serving, receiving);
            })
            .await
            .expect("wire fixture completes");
        }
    }

    #[tokio::test]
    async fn socket_sink_streams_bounded_rows_and_preserves_error_prefix() {
        use ferrosa_sql::{ColumnType, Row, Value};
        let mut wire = RecordedWire::default();
        let mut output = BytesMut::with_capacity(RESPONSE_BUFFER_BYTES);
        let rows = (0..100).map(|_| Row(vec![Value::Text("x".repeat(1024).into())]));
        let mut sink = SocketSink {
            stream: &mut wire,
            output: &mut output,
        };
        assert_eq!(
            sink.send_rows(rows, &[ColumnType::Text], &[0])
                .await
                .unwrap(),
            (100, None)
        );
        assert!(sink.stream.writes > 1);
        assert!(sink.output.len() < RESPONSE_BUFFER_BYTES);
        let prefix = sink.output.clone();
        let (sent, error) = sink
            .send_rows(
                std::iter::once(Row(vec![
                    Value::Text("partial".into()),
                    Value::Int(i64::MAX),
                ])),
                &[ColumnType::Text, ColumnType::Int],
                &[1],
            )
            .await
            .unwrap();
        assert_eq!(sent, 0);
        assert!(error.is_some());
        assert_eq!(sink.output.as_ref(), prefix.as_ref());
        flush_output(sink.stream, sink.output).await.unwrap();
        assert_eq!(
            wire.bytes.iter().filter(|b| **b == b'x').count(),
            100 * 1024
        );
    }

    #[tokio::test]
    async fn point_read_valid_mvcc_image_still_reports_corrupt_physical_payload() {
        let (_dir, ctx) = point_lookup_fixture().await;
        let key =
            ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(b"good".to_vec()));
        let row = ferrosa_sstable::types::Row {
            clustering: vec![],
            cells: vec![(0, ferrosa_common::CellValue::live(vec![0xff], i64::MAX - 1))],
            deletion: ferrosa_sstable::types::DeletionTime::LIVE,
            primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(
                i64::MAX - 1,
            ),
        };
        ctx.engine
            .write(
                &ferrosa_storage::TableId::new("public", "kv"),
                &key,
                Arc::new(row),
                i64::MAX - 1,
            )
            .unwrap();
        let mut reader = Session::new(superuser());
        let replies = execute_simple(&ctx, &mut reader, "SELECT v FROM kv WHERE k = 'good'").await;
        assert_eq!(error_sqlstate(&replies).as_deref(), Some("58000"));
        assert!(!replies
            .iter()
            .any(|m| matches!(m, BackendMessage::DataRow { .. })));
    }

    /// A keyed SELECT must not decode unrelated partitions. The deliberately
    /// corrupt UTF-8 value is readable only through a scan, never through k=good.
    async fn point_lookup_fixture() -> (tempfile::TempDir, QueryContext) {
        let (dir, ctx) = make_ctx().await;
        let mut writer = Session::new(superuser());
        let result = execute_simple(
            &ctx,
            &mut writer,
            "INSERT INTO kv (k, v) VALUES ('good', 'expected')",
        )
        .await;
        assert_eq!(error_sqlstate(&result), None);
        let key = ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(
            b"corrupt".to_vec(),
        ));
        let row = ferrosa_sstable::types::Row {
            clustering: vec![],
            cells: vec![(0, ferrosa_common::CellValue::live(vec![0xff], 9000))],
            deletion: ferrosa_sstable::types::DeletionTime::LIVE,
            primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(9000),
        };
        ctx.engine
            .write(
                &ferrosa_storage::TableId::new("public", "kv"),
                &key,
                Arc::new(row),
                9000,
            )
            .unwrap();
        (dir, ctx)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn point_lookup_skips_unrelated_partition_decode() {
        let (_dir, ctx) = point_lookup_fixture().await;
        let mut reader = Session::new(superuser());
        let result = execute_simple(&ctx, &mut reader, "SELECT v FROM kv WHERE k = 'good'").await;
        assert_eq!(
            error_sqlstate(&result),
            None,
            "point read touched unrelated corrupt row: {result:?}"
        );
        let rows: Vec<_> = result
            .iter()
            .filter_map(|m| match m {
                BackendMessage::DataRow { columns: cells } => Some(cells),
                _ => None,
            })
            .collect();
        assert_eq!(rows, vec![&vec![Some(b"expected".to_vec())]]);
        let missing =
            execute_simple(&ctx, &mut reader, "SELECT v FROM kv WHERE k = 'missing'").await;
        assert_eq!(
            error_sqlstate(&missing),
            None,
            "missing point read scanned table: {missing:?}"
        );
        assert!(!missing
            .iter()
            .any(|m| matches!(m, BackendMessage::DataRow { .. })));
        let scan = execute_simple(&ctx, &mut reader, "SELECT v FROM kv").await;
        assert_eq!(error_sqlstate(&scan).as_deref(), Some("58000"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn point_lookup_bound_parameter_skips_unrelated_partition_decode() {
        let (_dir, ctx) = point_lookup_fixture().await;
        let mut reader = Session::new(superuser());
        reader.on_parse("point".into(), "SELECT v FROM kv WHERE k = $1", vec![25]);
        reader.on_bind(
            "point".into(),
            "point".into(),
            &[],
            &[Some(b"good".to_vec())],
            vec![],
            &ctx.jsonb_limits,
        );
        let result = execute_portal(&ctx, &mut reader, "point").await;
        assert_eq!(
            error_sqlstate(&result),
            None,
            "bound point read touched unrelated row: {result:?}"
        );
        assert!(result
            .iter()
            .any(|m| matches!(m, BackendMessage::DataRow { columns: cells }
            if cells == &vec![Some(b"expected".to_vec())])));
    }

    /// The read adapter must request the exact key at the configured cluster
    /// consistency. A full scan fails even if it would filter before decoding.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn point_lookup_uses_cluster_key_operation_and_propagates_errors() {
        use crate::cluster_read::{PartitionStream, RangeRead};
        use ferrosa_cluster::{consistency::ConsistencyLevel, ring::strategy::ReplicationStrategy};
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct KeyRead {
            calls: AtomicUsize,
        }
        #[async_trait::async_trait]
        impl RangeRead for KeyRead {
            async fn stream_all(
                &self,
                _: &ferrosa_storage::TableId,
                _: ConsistencyLevel,
                _: &ReplicationStrategy,
            ) -> Result<PartitionStream, String> {
                Err("point SELECT opened a full scan".into())
            }
            async fn stream_key(
                &self,
                table: &ferrosa_storage::TableId,
                key: &ferrosa_common::DecoratedKey,
                cl: ConsistencyLevel,
                strategy: &ReplicationStrategy,
            ) -> Result<PartitionStream, String> {
                assert_eq!(table, &ferrosa_storage::TableId::new("public", "kv"));
                assert_eq!(key.key.as_bytes(), b"good");
                assert_eq!(cl, crate::cluster_read::read_consistency().unwrap());
                assert_eq!(strategy.replication_factor(), 1);
                self.calls.fetch_add(1, Ordering::SeqCst);
                Err("required replica unavailable".into())
            }
        }
        let (_dir, mut ctx) = make_ctx().await;
        let adapter = Arc::new(KeyRead {
            calls: AtomicUsize::new(0),
        });
        let reader = adapter.clone();
        ctx.cluster_read = crate::ClusterRead::live(move || Some(reader.clone()));
        let mut session = Session::new(superuser());
        let result = execute_simple(&ctx, &mut session, "SELECT v FROM kv WHERE k='good'").await;
        assert_eq!(
            adapter.calls.load(Ordering::SeqCst),
            1,
            "must request key, not scan"
        );
        assert_eq!(error_sqlstate(&result).as_deref(), Some("58000"));
        assert!(format!("{result:?}").contains("required replica unavailable"));
    }

    /// A catalog opened before the first MVCC touch must restore a subsequently
    /// deleted key without enumerating historical keys or reading current data.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn point_lookup_catalog_keeps_late_delete_before_image() {
        use ferrosa_sql::Catalog;
        let (_dir, ctx) = make_ctx().await;
        let key =
            ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(b"good".to_vec()));
        ctx.engine
            .write(
                &ferrosa_storage::TableId::new("public", "kv"),
                &key,
                Arc::new(ferrosa_sstable::types::Row {
                    clustering: vec![],
                    cells: vec![(0, ferrosa_common::CellValue::live(b"before".to_vec(), 9000))],
                    deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                    primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(
                        9000,
                    ),
                }),
                9000,
            )
            .unwrap();
        let snapshot = ctx.mvcc.snapshot();
        let ferrosa_sql::Statement::Select(select) =
            ferrosa_sql::parse_statement("SELECT * FROM kv WHERE k='good'").unwrap()
        else {
            panic!("select");
        };
        let (catalog, failure) = crate::query::load_catalog_with_mvcc(
            &ctx.engine,
            &ctx.schema,
            &select,
            "public",
            Some(&ctx.mvcc),
            Some(&snapshot),
            None,
            None,
            Some((&[], &ctx.jsonb_limits)),
            None,
        )
        .await
        .unwrap();
        let mut writer = Session::new(superuser());
        let deleted = execute_simple(&ctx, &mut writer, "DELETE FROM kv WHERE k='good'").await;
        assert_eq!(error_sqlstate(&deleted), None, "{deleted:?}");
        let table = catalog.resolve("public", "kv").unwrap();
        let rows: Vec<_> = tokio::task::spawn_blocking(move || table.scan().collect::<Vec<_>>())
            .await
            .unwrap();
        assert!(failure.take().is_none());
        assert_eq!(
            rows,
            vec![ferrosa_sql::Row::new(vec![
                ferrosa_sql::Value::Text("good".into()),
                ferrosa_sql::Value::Text("before".into())
            ])]
        );
        let mut own = Session::new(superuser());
        execute_simple(&ctx, &mut own, "BEGIN").await;
        execute_simple(&ctx, &mut own, "INSERT INTO kv (k,v) VALUES ('good','own')").await;
        let visible = execute_simple(&ctx, &mut own, "SELECT v FROM kv WHERE k='good'").await;
        assert_eq!(error_sqlstate(&visible), None);
        assert!(visible
            .iter()
            .any(|m| matches!(m, BackendMessage::DataRow { columns }
            if columns == &vec![Some(b"own".to_vec())])));
    }
    /// SQL equates signed zero but Cassandra floating partition keys preserve
    /// its sign bit. Such keys must retain the scan path to avoid a false miss.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn point_lookup_float_signed_zero_keeps_sql_equality() {
        let (_dir, ctx) = make_ctx().await;
        let mut meta = ctx
            .schema
            .snapshot()
            .tables
            .get(&("public".into(), "kv".into()))
            .unwrap()
            .clone();
        meta.name = "float_keys".into();
        meta.id = Uuid::new_v4();
        meta.columns.get_mut("k").unwrap().column_type = "float".into();
        ctx.schema.create_table(meta, &superuser()).unwrap();
        let mut storage = kv_storage_schema();
        storage.table = "float_keys".into();
        storage.key_type = "org.apache.cassandra.db.marshal.FloatType".into();
        ctx.engine.register_table(storage).unwrap();
        let key = ferrosa_common::DecoratedKey::new(ferrosa_common::PartitionKey::new(
            (-0.0_f32).to_be_bytes().to_vec(),
        ));
        ctx.engine
            .write(
                &ferrosa_storage::TableId::new("public", "float_keys"),
                &key,
                Arc::new(ferrosa_sstable::types::Row {
                    clustering: vec![],
                    cells: vec![(
                        0,
                        ferrosa_common::CellValue::live(b"negative zero".to_vec(), 9000),
                    )],
                    deletion: ferrosa_sstable::types::DeletionTime::LIVE,
                    primary_key_liveness: ferrosa_sstable::types::LivenessInfo::with_timestamp(
                        9000,
                    ),
                }),
                9000,
            )
            .unwrap();
        let mut reader = Session::new(superuser());
        let result =
            execute_simple(&ctx, &mut reader, "SELECT v FROM float_keys WHERE k=0.0").await;
        assert_eq!(error_sqlstate(&result), None, "{result:?}");
        assert!(
            result
                .iter()
                .any(|m| matches!(m, BackendMessage::DataRow { columns }
            if columns == &vec![Some(b"negative zero".to_vec())])),
            "SQL signed-zero equality lost a key: {result:?}"
        );
    }

    // ── Extended-protocol divergences found by a PostgreSQL client harness ──

    fn cstr(s: &str) -> Vec<u8> {
        let mut out = s.as_bytes().to_vec();
        out.push(0);
        out
    }

    /// `Parse` of an unnamed statement with the given parameter type OIDs.
    fn pg_parse(sql: &str, param_oids: &[i32]) -> Vec<u8> {
        let mut body = cstr("");
        body.extend(cstr(sql));
        body.extend((param_oids.len() as i16).to_be_bytes());
        for oid in param_oids {
            body.extend(oid.to_be_bytes());
        }
        pg_frame(b'P', &body)
    }

    /// `Bind` of the unnamed portal: TEXT parameters, one result format for every column.
    fn pg_bind(params: &[&str], result_format: i16) -> Vec<u8> {
        let mut body = cstr("");
        body.extend(cstr(""));
        body.extend(0i16.to_be_bytes());
        body.extend((params.len() as i16).to_be_bytes());
        for p in params {
            body.extend((p.len() as i32).to_be_bytes());
            body.extend(p.as_bytes());
        }
        body.extend(1i16.to_be_bytes());
        body.extend(result_format.to_be_bytes());
        pg_frame(b'B', &body)
    }

    fn pg_execute() -> Vec<u8> {
        let mut body = cstr("");
        body.extend(0i32.to_be_bytes());
        pg_frame(b'E', &body)
    }

    fn pg_describe_statement() -> Vec<u8> {
        let mut body = vec![b'S'];
        body.extend(cstr(""));
        pg_frame(b'D', &body)
    }

    fn pg_sync() -> Vec<u8> {
        pg_frame(b'S', &[])
    }

    // One prepared statement per connection. Keep the client, input buffer and
    // reply validation outside thread-local allocator accounting.
    fn measure_prepared_requests(n: usize, size: usize, execute: bool) -> (f64, f64) {
        use tokio::io::AsyncReadExt;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (_dir, ctx) = runtime.block_on(make_ctx());
        let mut frames = BytesMut::new();
        frames.extend_from_slice(&pg_parse("INSERT INTO kv (k,v) VALUES ($1,$2)", &[25, 25]));
        let value = "v".repeat(size);
        for i in 0..n {
            frames.extend_from_slice(&pg_bind(&[&i.to_string(), &value], 0));
            if execute {
                frames.extend_from_slice(&pg_execute());
                frames.extend_from_slice(&pg_sync());
            }
        }
        if !execute {
            frames.extend_from_slice(&pg_sync());
        }
        frames.extend_from_slice(&pg_frame(b'X', &[]));
        let (mut client, mut server) = tokio::io::duplex(1 << 20);
        let session = Session::new(superuser());
        let start = std::time::Instant::now();
        let (calls, bytes) = crate::mvcc::tests::allocation_probe::measure(|| {
            runtime
                .block_on(query_loop(
                    &mut server,
                    &mut frames,
                    &ctx,
                    session,
                    &mut [0; 4096],
                ))
                .unwrap();
        });
        let elapsed = start.elapsed();
        drop(server);
        let mut reply = Vec::new();
        runtime.block_on(client.read_to_end(&mut reply)).unwrap();
        let tags: Vec<_> = backend_frames(&reply)
            .into_iter()
            .map(|(tag, _)| tag)
            .collect();
        let expected = if execute {
            format!("1{}", "2CZ".repeat(n))
        } else {
            format!("1{}Z", "2".repeat(n))
        };
        assert_eq!(
            tags,
            expected.as_bytes(),
            "{}",
            String::from_utf8_lossy(&reply)
        );
        let per = (calls as f64 / n as f64, bytes as f64 / n as f64);
        eprintln!(
            "execute={execute} n={n} payload={size} calls/op={:.3} bytes/op={:.2} ns/op={}",
            per.0,
            per.1,
            elapsed.as_nanos() / n as u128
        );
        per
    }

    #[test]
    fn bind_only_owns_one_text_payload() {
        let small = measure_prepared_requests(128, 16, false);
        let large = measure_prepared_requests(128, 4096, false);
        assert!(
            large.1 - small.1 <= 4096.0,
            "extra payload copy: {small:?} {large:?}"
        );
    }

    #[test]
    fn prepared_request_cost() {
        for execute in [false, true] {
            for n in [1, 1000] {
                measure_prepared_requests(n, 600, execute);
            }
        }
    }

    /// The backend frames of a reply, as (tag, body).
    fn backend_frames(reply: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let mut frames = Vec::new();
        let mut at = 0;
        while at + 5 <= reply.len() {
            let len = i32::from_be_bytes(reply[at + 1..at + 5].try_into().unwrap()) as usize;
            frames.push((reply[at], reply[at + 5..at + 1 + len].to_vec()));
            at += 1 + len;
        }
        assert_eq!(at, reply.len(), "the reply ends on a frame boundary");
        frames
    }

    /// t_9fa8d05e: a client library's `copy_in` prepares `COPY ... FROM STDIN` with
    /// Parse/Describe/Sync, then sends Bind/Execute/Sync and, once acknowledged, the payload
    /// with CopyDone and a second Sync. PostgreSQL accepts it, ignores the Sync that arrives
    /// during copy-in, and answers the trailing one with ReadyForQuery.
    #[tokio::test]
    async fn copy_from_stdin_runs_over_the_extended_protocol() {
        let (_dir, ctx) = make_ctx().await;
        let mut wire = Vec::new();
        wire.extend(pg_parse("COPY kv (k, v) FROM STDIN", &[]));
        wire.extend(pg_describe_statement());
        wire.extend(pg_sync());
        wire.extend(pg_bind(&[], 0));
        wire.extend(pg_execute());
        wire.extend(pg_sync());
        wire.extend(pg_copy_data(b"ext\tone\n"));
        wire.extend(pg_frame(b'c', &[]));
        wire.extend(pg_sync());
        wire.extend(pg_frame(b'X', &[]));

        let raw = run_wire_bytes(&ctx, &wire).await;
        let reply = String::from_utf8_lossy(&raw);
        let tags: Vec<u8> = backend_frames(&raw).iter().map(|(tag, _)| *tag).collect();
        assert_eq!(
            String::from_utf8_lossy(&tags),
            "1tnZ2GCZ",
            "ParseComplete, ParameterDescription, NoData, ReadyForQuery, BindComplete, \
             CopyInResponse, CommandComplete, ReadyForQuery: {reply:?}"
        );
        assert!(reply.contains("COPY 1"), "{reply:?}");
        assert_eq!(row_count(&ctx, "ext").await, 1, "the row must have landed");
    }

    /// A COPY refused at plan time over the extended protocol reports the error once and
    /// then skips to Sync, as any failed extended-protocol statement does.
    #[tokio::test]
    async fn an_extended_copy_into_a_missing_table_fails_once_and_resyncs() {
        let (_dir, ctx) = make_ctx().await;
        let mut wire = Vec::new();
        wire.extend(pg_parse("COPY nowhere FROM STDIN", &[]));
        wire.extend(pg_bind(&[], 0));
        wire.extend(pg_execute());
        wire.extend(pg_sync());
        wire.extend(pg_frame(b'X', &[]));

        let raw = run_wire_bytes(&ctx, &wire).await;
        let reply = String::from_utf8_lossy(&raw);
        let tags: Vec<u8> = backend_frames(&raw).iter().map(|(tag, _)| *tag).collect();
        assert_eq!(String::from_utf8_lossy(&tags), "12EZ", "{reply:?}");
        assert!(reply.contains("42P01"), "{reply:?}");
    }
}

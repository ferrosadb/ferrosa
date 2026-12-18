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

//! CQL protocol error types.
//!
//! Each variant maps to a CQL error code from the native protocol spec.
//! `encode_body()` produces the wire-format error response body.

use bytes::{BufMut, BytesMut};
use ferrosa_cluster::consistency::ConsistencyLevel;

/// A CQL protocol error.
///
/// The payload is boxed, so `CqlError` is one pointer and a
/// `Result<(), CqlError>` comes back in a register on the request path.
/// Match on [`CqlError::kind`] or [`CqlError::into_kind`].
#[derive(Clone)]
pub struct CqlError(Box<CqlErrorKind>);

/// What went wrong, with structured data for each CQL error code: the
/// payload of a [`CqlError`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum CqlErrorKind {
    /// 0x0000 — unexpected internal failure.
    ServerError(String),
    /// 0x000A — malformed frame, wrong version, bad opcode.
    Protocol(String),
    /// 0x0100 — authentication rejected.
    BadCredentials,
    /// 0x0100 — the login was not checked: the role is throttled after
    /// repeated failures. Same code as `BadCredentials` (drivers treat it as
    /// an authentication error), a different message, so "wrong password" and
    /// "locked out" are not indistinguishable (DT-101).
    AuthenticationThrottled,
    /// 0x1000 — not enough replicas.
    Unavailable {
        consistency: ConsistencyLevel,
        required: usize,
        alive: usize,
    },
    /// 0x1000 — a DDL proposal reached a Raft leader that could not get it
    /// committed within the DDL agreement bound.
    ///
    /// Shares the *unavailable* code so drivers retry it: their default policy
    /// retries `Unavailable` once on another node, and does **not** retry
    /// `Write_timeout` for a non-idempotent statement (DDL is not idempotent
    /// here). The message names the DDL, the bound and the wait, since the
    /// proposal is unconfirmed — nothing is known about whether any node
    /// applied it (forge t_e8abe81a).
    DdlProposalNotAgreed(Box<DdlProposalNotAgreedInfo>),
    /// 0x1000 — the peer this request was forwarded to refused it as not
    /// ready to serve (no Raft leader known during an election, Raft not
    /// started), before proposing or applying anything (t_f2e3905a).
    ///
    /// Shares the *unavailable* code, like [`Self::DdlProposalNotAgreed`], so
    /// a driver retries it on another node even for a non-idempotent
    /// statement. It used to leave as a 0x0000 server error, which drivers do
    /// not retry. The message is the peer's own reason.
    PeerNotReady(String),
    /// 0x1100 — replicas alive but not enough acknowledged the write.
    WriteTimeout(Box<WriteTimeoutInfo>),
    /// 0x1200 — replicas alive but not enough responded to the read.
    ReadTimeout {
        consistency: ConsistencyLevel,
        received: usize,
        required: usize,
        data_present: bool,
    },
    /// 0x1001 — server backpressure.
    Overloaded(String),
    /// 0x2000 — CQL syntax error.
    SyntaxError(String),
    /// 0x2100 — insufficient permissions.
    Unauthorized(String),
    /// 0x2200 — valid syntax but semantic error.
    Invalid(String),
    /// 0x2200 — a read-set conflict: a row this transaction read changed before
    /// it committed, so the transaction was refused unapplied and is safe to
    /// retry (t_45a5ff18).
    ///
    /// 0x2200 rather than 0x0000 on purpose. A driver does not retry an
    /// internal server error, and this IS retryable: nothing was applied and a
    /// fresh read of the row resolves it. `TrustStore::commit` turns it into
    /// `Conflict { current }`, which is the whole reason the distinction
    /// exists.
    ReadConflict(String),
    /// 0x2300 — invalid DDL configuration.
    ConfigError(String),
    /// 0x2400 — object already exists.
    AlreadyExists(Box<AlreadyExistsInfo>),
    /// 0x2500 — unknown prepared statement ID.
    Unprepared([u8; 16]),
    /// Client requested a protocol version we don't support (e.g., v5).
    /// The connection handler should reply with an ERROR frame using the
    /// supported version so the driver falls back.
    ProtocolVersionMismatch { requested: u8, supported: u8 },
    /// An explicit transaction exceeded its configured timeout and was aborted
    /// (URS-QEC-B03). Reported as a write-timeout class error so drivers
    /// classify it as a transient timeout; the message carries the budget and
    /// the elapsed time. The transaction is aborted: nothing was persisted.
    TransactionTimeout { timeout_ms: u64, elapsed_ms: u64 },
    /// 0x2200 — a conditional statement (`IF <cond>`, `IF EXISTS`,
    /// `IF NOT EXISTS`) appeared in a context that cannot evaluate its
    /// condition atomically yet. `scope` names the context (for example
    /// `"a BEGIN TRANSACTION block"`). The statement is rejected and nothing is
    /// written: a condition is never dropped and the write never applied
    /// unconditionally.
    ConditionalUnsupported { scope: &'static str },
    /// 0x2200 — a cluster transaction read a table whose transaction fence is
    /// not open on this node yet (ADR-025 point 10; t_2ad8bdb5, t_c57e6b0f).
    /// The fence opens once every ring member applied the table's advisory and
    /// a repair left every pre-advisory write on a quorum; before that a read
    /// could miss a write acknowledged at ONE. Nothing was applied, and a retry
    /// succeeds once the fence opens. `reason` names the condition not met.
    TransactionFenceClosed(Box<TransactionFenceClosedInfo>),
    /// 0x0000 — a stored cell could not be decoded. The read fails; the value
    /// is never returned as NULL (FM CQL-Tcf7ca2cc). Carries table, column and
    /// partition-key context.
    CorruptCell(ferrosa_row_bridge::RowDecodeError),
}

// `CqlError` boxes the whole kind, so it is 8 bytes (it was 104, then 32).
// Variants whose payload is larger than a `String` carry it boxed again
// inside the kind, which keeps the heap allocation behind each error at 32
// bytes. The `cql_error_is_small` test guards both sizes.

/// Payload of [`CqlError::DdlProposalNotAgreed`].
#[derive(Debug, Clone)]
pub struct DdlProposalNotAgreedInfo {
    pub operation: String,
    pub required: usize,
    pub alive: usize,
}

/// Payload of [`CqlError::WriteTimeout`].
#[derive(Debug, Clone)]
pub struct WriteTimeoutInfo {
    pub consistency: ConsistencyLevel,
    pub received: usize,
    pub required: usize,
    pub write_type: &'static str,
}

/// Payload of [`CqlError::AlreadyExists`]. An empty `table` means the
/// keyspace itself already exists.
#[derive(Debug, Clone)]
pub struct AlreadyExistsInfo {
    pub keyspace: String,
    pub table: String,
}

/// Payload of [`CqlError::TransactionFenceClosed`].
#[derive(Debug, Clone)]
pub struct TransactionFenceClosedInfo {
    pub keyspace: String,
    pub table: String,
    pub reason: String,
}

impl CqlError {
    /// The error's payload, for matching.
    pub fn kind(&self) -> &CqlErrorKind {
        &self.0
    }

    /// Take the payload by value.
    pub fn into_kind(self) -> CqlErrorKind {
        *self.0
    }

    /// [`CqlErrorKind::BadCredentials`].
    pub fn bad_credentials() -> Self {
        CqlErrorKind::BadCredentials.into()
    }

    /// [`CqlErrorKind::AuthenticationThrottled`].
    pub fn authentication_throttled() -> Self {
        CqlErrorKind::AuthenticationThrottled.into()
    }
}

impl From<CqlErrorKind> for CqlError {
    fn from(kind: CqlErrorKind) -> Self {
        Self(Box::new(kind))
    }
}

impl std::fmt::Debug for CqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(self.kind(), f)
    }
}

/// Constructors named after the variant they build, so the call sites that
/// built a tuple variant (`CqlError::Invalid(msg)`, or
/// `.map_err(CqlError::ServerError)`) read the same after the payload was
/// boxed. CamelCase on purpose: each one stands in for an enum variant.
#[allow(non_snake_case)]
impl CqlError {
    /// [`CqlErrorKind::ServerError`].
    pub fn ServerError(message: String) -> Self {
        CqlErrorKind::ServerError(message).into()
    }

    /// [`CqlErrorKind::Protocol`].
    pub fn Protocol(message: String) -> Self {
        CqlErrorKind::Protocol(message).into()
    }

    /// [`CqlErrorKind::DdlProposalNotAgreed`].
    pub fn DdlProposalNotAgreed(info: Box<DdlProposalNotAgreedInfo>) -> Self {
        CqlErrorKind::DdlProposalNotAgreed(info).into()
    }

    /// [`CqlErrorKind::WriteTimeout`].
    pub fn WriteTimeout(info: Box<WriteTimeoutInfo>) -> Self {
        CqlErrorKind::WriteTimeout(info).into()
    }

    /// [`CqlErrorKind::Overloaded`].
    pub fn Overloaded(message: String) -> Self {
        CqlErrorKind::Overloaded(message).into()
    }

    /// [`CqlErrorKind::SyntaxError`].
    pub fn SyntaxError(message: String) -> Self {
        CqlErrorKind::SyntaxError(message).into()
    }

    /// [`CqlErrorKind::Unauthorized`].
    pub fn Unauthorized(message: String) -> Self {
        CqlErrorKind::Unauthorized(message).into()
    }

    /// [`CqlErrorKind::Invalid`].
    pub fn Invalid(message: String) -> Self {
        CqlErrorKind::Invalid(message).into()
    }

    /// [`CqlErrorKind::ReadConflict`].
    pub fn ReadConflict(message: String) -> Self {
        CqlErrorKind::ReadConflict(message).into()
    }

    /// [`CqlErrorKind::ConfigError`].
    pub fn ConfigError(message: String) -> Self {
        CqlErrorKind::ConfigError(message).into()
    }

    /// [`CqlErrorKind::AlreadyExists`].
    pub fn AlreadyExists(info: Box<AlreadyExistsInfo>) -> Self {
        CqlErrorKind::AlreadyExists(info).into()
    }

    /// [`CqlErrorKind::Unprepared`].
    pub fn Unprepared(id: [u8; 16]) -> Self {
        CqlErrorKind::Unprepared(id).into()
    }

    /// [`CqlErrorKind::TransactionFenceClosed`].
    pub fn TransactionFenceClosed(info: Box<TransactionFenceClosedInfo>) -> Self {
        CqlErrorKind::TransactionFenceClosed(info).into()
    }

    /// [`CqlErrorKind::CorruptCell`].
    pub fn CorruptCell(error: ferrosa_row_bridge::RowDecodeError) -> Self {
        CqlErrorKind::CorruptCell(error).into()
    }
}

impl CqlError {
    /// Build a [`CqlError::DdlProposalNotAgreed`].
    pub fn ddl_proposal_not_agreed(operation: String, required: usize, alive: usize) -> Self {
        Self::DdlProposalNotAgreed(Box::new(DdlProposalNotAgreedInfo {
            operation,
            required,
            alive,
        }))
    }

    /// Build a [`CqlError::WriteTimeout`].
    pub fn write_timeout(
        consistency: ConsistencyLevel,
        received: usize,
        required: usize,
        write_type: &'static str,
    ) -> Self {
        Self::WriteTimeout(Box::new(WriteTimeoutInfo {
            consistency,
            received,
            required,
            write_type,
        }))
    }

    /// Build a [`CqlError::AlreadyExists`]; an empty `table` names the keyspace.
    pub fn already_exists(keyspace: String, table: String) -> Self {
        Self::AlreadyExists(Box::new(AlreadyExistsInfo { keyspace, table }))
    }

    /// Build a [`CqlError::TransactionFenceClosed`].
    pub fn transaction_fence_closed(keyspace: String, table: String, reason: String) -> Self {
        Self::TransactionFenceClosed(Box::new(TransactionFenceClosedInfo {
            keyspace,
            table,
            reason,
        }))
    }
}

impl CqlError {
    /// Returns the CQL error code for this error.
    pub fn error_code(&self) -> u32 {
        match self.kind() {
            CqlErrorKind::ServerError(_) | CqlErrorKind::CorruptCell(_) => 0x0000,
            CqlErrorKind::Protocol(_) | CqlErrorKind::ProtocolVersionMismatch { .. } => 0x000A,
            CqlErrorKind::BadCredentials | CqlErrorKind::AuthenticationThrottled => 0x0100,
            CqlErrorKind::Unavailable { .. }
            | CqlErrorKind::DdlProposalNotAgreed { .. }
            | CqlErrorKind::PeerNotReady(_) => 0x1000,
            CqlErrorKind::Overloaded(_) => 0x1001,
            CqlErrorKind::WriteTimeout { .. } | CqlErrorKind::TransactionTimeout { .. } => 0x1100,
            CqlErrorKind::ReadTimeout { .. } => 0x1200,
            CqlErrorKind::SyntaxError(_) => 0x2000,
            CqlErrorKind::Unauthorized(_) => 0x2100,
            CqlErrorKind::Invalid(_)
            | CqlErrorKind::ConditionalUnsupported { .. }
            | CqlErrorKind::ReadConflict(_)
            | CqlErrorKind::TransactionFenceClosed { .. } => 0x2200,
            CqlErrorKind::ConfigError(_) => 0x2300,
            CqlErrorKind::AlreadyExists { .. } => 0x2400,
            CqlErrorKind::Unprepared(_) => 0x2500,
        }
    }

    /// Encode the error body for a CQL ERROR response frame.
    ///
    /// Format: `[int error_code][string message][extra fields...]`
    pub fn encode_body(&self) -> BytesMut {
        let mut buf = BytesMut::new();
        buf.put_u32(self.error_code());

        let msg = self.to_string();
        buf.put_u16(msg.len() as u16);
        buf.put_slice(msg.as_bytes());

        // Extra fields for specific error types.
        match self.kind() {
            CqlErrorKind::Unavailable {
                consistency,
                required,
                alive,
            } => {
                put_consistency(&mut buf, *consistency);
                buf.put_i32(saturating_i32(*required));
                buf.put_i32(saturating_i32(*alive));
            }
            CqlErrorKind::WriteTimeout(info) => {
                put_consistency(&mut buf, info.consistency);
                buf.put_i32(saturating_i32(info.received));
                buf.put_i32(saturating_i32(info.required));
                put_string(&mut buf, info.write_type);
            }
            CqlErrorKind::ReadTimeout {
                consistency,
                received,
                required,
                data_present,
            } => {
                put_consistency(&mut buf, *consistency);
                buf.put_i32(saturating_i32(*received));
                buf.put_i32(saturating_i32(*required));
                buf.put_u8(u8::from(*data_present));
            }
            CqlErrorKind::TransactionTimeout { .. } => {
                // Shares the Write_timeout code (0x1100), so it MUST carry the
                // Write_timeout trailer — without it the driver reads past the
                // buffer ("Malformed error field CONSISTENCY … failed to fill
                // whole buffer"). A transaction timeout carries no CL/counts, so
                // report the paxos/transaction shape: serial consistency, zero
                // acknowledged writes (the transaction aborted; nothing
                // persisted), and Cassandra's `CAS` write type.
                put_consistency(&mut buf, ConsistencyLevel::Serial);
                buf.put_i32(0); // received
                buf.put_i32(0); // blockfor
                put_string(&mut buf, "CAS");
            }
            CqlErrorKind::DdlProposalNotAgreed(info) => {
                // Shares the Unavailable code (0x1000), so it MUST carry the
                // Unavailable trailer (`[consistency][required][alive]`) or the
                // driver reads past the buffer. The DDL went through Raft
                // agreement rather than a CL read/write, but the shape the
                // driver parses is the same: the quorum this coordinator needed
                // and what it could confirm.
                put_consistency(&mut buf, ConsistencyLevel::Quorum);
                buf.put_i32(saturating_i32(info.required));
                buf.put_i32(saturating_i32(info.alive));
            }
            CqlErrorKind::PeerNotReady(_) => {
                // The Unavailable trailer, exact (see DdlProposalNotAgreed):
                // one node had to serve it and none could yet.
                put_consistency(&mut buf, ConsistencyLevel::Quorum);
                buf.put_i32(1);
                buf.put_i32(0);
            }
            CqlErrorKind::AlreadyExists(info) => {
                buf.put_u16(info.keyspace.len() as u16);
                buf.put_slice(info.keyspace.as_bytes());
                buf.put_u16(info.table.len() as u16);
                buf.put_slice(info.table.as_bytes());
            }
            CqlErrorKind::Unprepared(id) => {
                buf.put_u16(16);
                buf.put_slice(id);
            }
            _ => {}
        }

        buf
    }
}

fn put_consistency(buf: &mut BytesMut, consistency: ConsistencyLevel) {
    buf.put_u16(consistency.to_wire());
}

fn put_string(buf: &mut BytesMut, value: &str) {
    buf.put_u16(value.len() as u16);
    buf.put_slice(value.as_bytes());
}

fn saturating_i32(value: usize) -> i32 {
    value.min(i32::MAX as usize) as i32
}

fn parse_consistency(value: &str) -> ConsistencyLevel {
    ConsistencyLevel::from_str(value).unwrap_or(ConsistencyLevel::One)
}

impl std::fmt::Display for CqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self.kind(), f)
    }
}

impl std::fmt::Display for CqlErrorKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ServerError(msg) => write!(f, "server error: {msg}"),
            Self::CorruptCell(err) => write!(f, "server error: {err}"),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
            Self::BadCredentials => write!(f, "bad credentials"),
            Self::AuthenticationThrottled => write!(
                f,
                "authentication throttled: too many failed logins for this role, so this \
                 attempt was not checked; retry after the lockout expires, or change the \
                 role's password, which clears it"
            ),
            Self::Unavailable {
                consistency,
                required,
                alive,
            } => write!(
                f,
                "unavailable: CL={consistency}, required={required}, alive={alive}"
            ),
            Self::PeerNotReady(reason) => write!(
                f,
                "unavailable: the node serving this request is not ready and did not \
                 run it; retry: {reason}"
            ),
            Self::DdlProposalNotAgreed(info) => {
                let DdlProposalNotAgreedInfo {
                    operation,
                    required,
                    alive,
                } = &**info;
                write!(
                    f,
                    "DDL proposal not agreed: {operation} was not committed: the Raft leader \
                     reaches {alive} of the {required} voters a commit needs, so it did not \
                     propose it; retry it"
                )
            }
            Self::WriteTimeout(info) => {
                let WriteTimeoutInfo {
                    consistency,
                    received,
                    required,
                    ..
                } = &**info;
                write!(
                    f,
                    "write timeout: CL={consistency}, received={received}, required={required}"
                )
            }
            Self::ReadTimeout {
                consistency,
                received,
                required,
                data_present,
            } => write!(
                f,
                "read timeout: CL={consistency}, received={received}, required={required}, data_present={data_present}"
            ),
            Self::Overloaded(msg) => write!(f, "{msg}"),
            Self::SyntaxError(msg) => write!(f, "{msg}"),
            Self::Unauthorized(msg) => write!(f, "unauthorized: {msg}"),
            Self::Invalid(msg) | Self::ReadConflict(msg) => write!(f, "{msg}"),
            Self::ConfigError(msg) => write!(f, "config error: {msg}"),
            Self::AlreadyExists(info) => {
                let AlreadyExistsInfo { keyspace, table } = &**info;
                if table.is_empty() {
                    write!(f, "keyspace already exists: {keyspace}")
                } else {
                    write!(f, "table already exists: {keyspace}.{table}")
                }
            }
            Self::Unprepared(id) => {
                write!(f, "unprepared: ")?;
                for b in id {
                    write!(f, "{b:02x}")?;
                }
                Ok(())
            }
            Self::ProtocolVersionMismatch {
                requested,
                supported,
            } => write!(
                f,
                "Invalid or unsupported protocol version ({requested}); \
                 the lowest supported version is 3 and the greatest is {supported}"
            ),
            Self::TransactionTimeout {
                timeout_ms,
                elapsed_ms,
            } => write!(
                f,
                "transaction timed out and was aborted: budget={timeout_ms}ms, \
                 elapsed={elapsed_ms}ms; nothing was persisted"
            ),
            Self::ConditionalUnsupported { scope } => write!(
                f,
                "IF conditions are not supported in {scope}: the statement was \
                 rejected and nothing was written (issue the conditional \
                 statement on its own instead)"
            ),
            Self::TransactionFenceClosed(info) => {
                let TransactionFenceClosedInfo {
                    keyspace,
                    table,
                    reason,
                } = &**info;
                write!(
                    f,
                    "transaction fence closed on {keyspace}.{table}: {reason}. A cluster \
                     transaction may read the table once every node applied its \
                     transaction advisory and a repair placed every earlier write on a \
                     quorum; nothing was applied, retry"
                )
            }
        }
    }
}

impl CqlError {
    /// `true` if this is a transaction-timeout error (URS-QEC-B03). Lets a
    /// transport map a timed-out, aborted transaction to its own FAILURE class.
    pub fn is_transaction_timeout(&self) -> bool {
        matches!(self.kind(), CqlErrorKind::TransactionTimeout { .. })
    }
}

impl std::error::Error for CqlError {}

impl From<ferrosa_schema::SchemaError> for CqlError {
    fn from(err: ferrosa_schema::SchemaError) -> Self {
        match err.into_kind() {
            ferrosa_schema::error::SchemaErrorKind::KeyspaceExists(ks) => {
                Self::already_exists(ks, String::new())
            }
            ferrosa_schema::error::SchemaErrorKind::TableExists(ks, t) => {
                Self::already_exists(ks, t)
            }
            ferrosa_schema::error::SchemaErrorKind::KeyspaceNotFound(ks) => {
                Self::Invalid(format!("keyspace not found: {ks}"))
            }
            ferrosa_schema::error::SchemaErrorKind::TableNotFound(ks, t) => {
                Self::Invalid(format!("table not found: {ks}.{t}"))
            }
            ferrosa_schema::error::SchemaErrorKind::RoleExists(r) => {
                Self::Invalid(format!("role already exists: {r}"))
            }
            ferrosa_schema::error::SchemaErrorKind::RoleNotFound(r) => {
                Self::Invalid(format!("role not found: {r}"))
            }
            ferrosa_schema::error::SchemaErrorKind::AuthenticationFailed => Self::bad_credentials(),
            ferrosa_schema::error::SchemaErrorKind::AuthenticationThrottled => {
                Self::authentication_throttled()
            }
            ferrosa_schema::error::SchemaErrorKind::PermissionDenied {
                role,
                permission,
                resource,
            } => Self::Unauthorized(format!("{role} lacks {permission} on {resource}")),
            ferrosa_schema::error::SchemaErrorKind::SystemKeyspaceProtected(ks) => {
                Self::Invalid(format!("cannot modify system keyspace: {ks}"))
            }
            ferrosa_schema::error::SchemaErrorKind::PasswordTooWeak { violations } => {
                Self::Invalid(format!("password too weak: {}", violations.join(", ")))
            }
            ferrosa_schema::error::SchemaErrorKind::RoleCycleDetected(r) => {
                Self::Invalid(format!("role cycle detected involving: {r}"))
            }
            ferrosa_schema::error::SchemaErrorKind::InvalidSchema(msg) => Self::ConfigError(msg),
            // T-154a: a jsonb placement refusal is InvalidRequest (0x2200),
            // naming the column and the rule in the message.
            e @ (ferrosa_schema::error::SchemaErrorKind::JsonbInKey { .. }
            | ferrosa_schema::error::SchemaErrorKind::JsonbNesting { .. }) => {
                Self::Invalid(e.to_string())
            }
            other => {
                tracing::warn!("unmapped schema error variant: {other}");
                Self::ServerError(format!("schema error: {other}"))
            }
        }
    }
}

impl From<ferrosa_common::Error> for CqlError {
    fn from(err: ferrosa_common::Error) -> Self {
        match err.kind() {
            ferrosa_common::ErrorKind::Overloaded { reason, table } => {
                return Self::Overloaded(format!("table={table} reason={reason}"));
            }
            // Nothing was written and the same statement, planned again, will
            // fit. Overloaded is the protocol's "retry" answer; Invalid would
            // tell the driver to give up.
            ferrosa_common::ErrorKind::SchemaChanged { .. } => {
                return Self::Overloaded(err.to_string());
            }
            // A coordinator's timeouts and unavailability arrive typed through
            // `WritePath` and leave as the protocol's own errors, so drivers
            // classify them (outage 2026-10-10, t_43f70b3a).
            ferrosa_common::ErrorKind::ReadTimeout {
                consistency,
                received,
                required,
                data_present,
            } => {
                return Self::from(CqlErrorKind::ReadTimeout {
                    consistency: parse_consistency(consistency),
                    received: *received,
                    required: *required,
                    data_present: *data_present,
                });
            }
            ferrosa_common::ErrorKind::WriteTimeout {
                consistency,
                received,
                required,
            } => {
                return Self::write_timeout(
                    parse_consistency(consistency),
                    *received,
                    *required,
                    "SIMPLE",
                );
            }
            ferrosa_common::ErrorKind::Unavailable {
                consistency,
                required,
                alive,
            } => {
                return Self::from(CqlErrorKind::Unavailable {
                    consistency: parse_consistency(consistency),
                    required: *required,
                    alive: *alive,
                });
            }
            _ => {}
        }
        if err.is_backpressure() {
            tracing::warn!(error = %err, "legacy string-matched storage backpressure error");
            Self::Overloaded(format!("storage backpressure: {err}"))
        } else {
            Self::ServerError(format!("storage error: {err}"))
        }
    }
}

/// The storage-row codec / type-name parser lives in `ferrosa-row-bridge`
/// (decoupled so `ferrosa-postgres` can reuse it without depending on this
/// crate). Every failure path in the moved closure used `CqlError::Invalid`, so
/// `RowBridgeError` maps straight back to it — callers see the identical error.
impl From<ferrosa_row_bridge::RowBridgeError> for CqlError {
    fn from(err: ferrosa_row_bridge::RowBridgeError) -> Self {
        Self::Invalid(err.into_message())
    }
}

/// `CqlError` reaches `corrupt_cell` only from key-component decodes, where the
/// error has already been flattened to `Invalid`; it keeps no typed jsonb fault.
/// Jsonb key columns are meant to be rejected by the schema rules (not enforced
/// by T-151), so this path should not see one.
impl ferrosa_row_bridge::HasJsonbFault for CqlError {
    fn fault(&self) -> Option<&ferrosa_row_bridge::JsonbFault> {
        None
    }
}

/// A corrupt stored cell is a server-side data fault, not a client mistake:
/// it maps to a server error (0x0000), never to a row with a NULL.
impl From<ferrosa_row_bridge::RowDecodeError> for CqlError {
    fn from(err: ferrosa_row_bridge::RowDecodeError) -> Self {
        Self::CorruptCell(err)
    }
}

impl CqlError {
    /// Name the table on a [`CqlError::CorruptCell`]; every other error passes
    /// through unchanged. Applied at the level that knows the table.
    #[must_use]
    pub fn in_table(mut self, table: &str) -> Self {
        if let CqlErrorKind::CorruptCell(err) = &mut *self.0 {
            *err = err.clone().in_table(table);
        }
        self
    }
}

impl From<std::io::Error> for CqlError {
    fn from(err: std::io::Error) -> Self {
        Self::ServerError(format!("I/O error: {err}"))
    }
}

impl From<ferrosa_cluster::ClusterError> for CqlError {
    fn from(err: ferrosa_cluster::ClusterError) -> Self {
        match err.into_kind() {
            ferrosa_cluster::error::ClusterErrorKind::Unavailable {
                consistency,
                required,
                alive,
            } => Self::from(CqlErrorKind::Unavailable {
                consistency: parse_consistency(&consistency),
                required,
                alive,
            }),
            ferrosa_cluster::error::ClusterErrorKind::WriteTimeout {
                consistency,
                received,
                required,
            } => Self::write_timeout(
                parse_consistency(&consistency),
                received,
                required,
                "SIMPLE",
            ),
            ferrosa_cluster::error::ClusterErrorKind::DdlProposalNotAgreed {
                operation,
                required,
                alive,
            } => Self::ddl_proposal_not_agreed(operation, required, alive),
            ferrosa_cluster::error::ClusterErrorKind::ReadTimeout {
                consistency,
                received,
                required,
                data_present,
            } => Self::from(CqlErrorKind::ReadTimeout {
                consistency: parse_consistency(&consistency),
                received,
                required,
                data_present,
            }),
            ferrosa_cluster::error::ClusterErrorKind::Overloaded(msg) => Self::Overloaded(msg),
            // A peer that refused as not ready ran nothing (every `NotReady`
            // reply is sent before a proposal or an apply), so the client may
            // retry it elsewhere (t_f2e3905a).
            ferrosa_cluster::error::ClusterErrorKind::Net(e)
                if matches!(
                    e.kind(),
                    ferrosa_net::error::NetErrorKind::RemoteHandlerFailed {
                        kind: ferrosa_net::rpc::error_reply::RemoteFailureKind::NotReady,
                        ..
                    }
                ) =>
            {
                Self::from(CqlErrorKind::PeerNotReady(e.to_string()))
            }
            // Typed storage refusals map exactly as `From<ferrosa_common::Error>`
            // maps them (Overloaded keeps its `table=.. reason=..` text).
            ferrosa_cluster::error::ClusterErrorKind::Storage(e)
                if matches!(
                    e.kind(),
                    ferrosa_common::ErrorKind::Overloaded { .. }
                        | ferrosa_common::ErrorKind::SchemaChanged { .. }
                        | ferrosa_common::ErrorKind::ReadTimeout { .. }
                        | ferrosa_common::ErrorKind::WriteTimeout { .. }
                        | ferrosa_common::ErrorKind::Unavailable { .. }
                ) =>
            {
                Self::from(e)
            }
            ferrosa_cluster::error::ClusterErrorKind::Storage(e) if e.is_backpressure() => {
                tracing::warn!(error = %e, "legacy string-matched cluster storage backpressure error");
                Self::Overloaded(format!("storage backpressure: {e}"))
            }
            // A DDL the cluster cannot yet represent (CL-102): the statement is
            // refused as invalid, like the `sstable_format = 'fnf'` gate, so a
            // client does not retry it as if a node were merely down.
            ferrosa_cluster::error::ClusterErrorKind::DdlNeedsUpgradedMembers(why) => {
                Self::Invalid(why)
            }
            other => Self::ServerError(format!("cluster error: {other}")),
        }
    }
}

impl From<ferrosa_udf::UdfError> for CqlError {
    fn from(err: ferrosa_udf::UdfError) -> Self {
        use ferrosa_udf::UdfError;
        match err {
            UdfError::CompilationFailed(msg) => {
                Self::Invalid(format!("UDF compilation failed: {msg}"))
            }
            UdfError::NotFound { keyspace, name } => {
                Self::Invalid(format!("function not found: {keyspace}.{name}"))
            }
            UdfError::BinaryTooLarge { size, max } => Self::Invalid(format!(
                "WASM binary too large: {size} bytes exceeds {max} byte limit"
            )),
            UdfError::TypeMismatch(msg) => Self::Invalid(format!("UDF type mismatch: {msg}")),
            UdfError::ResourceExhausted(msg) => {
                Self::Invalid(format!("UDF resource exhausted: {msg}"))
            }
            UdfError::ExecutionFailed(msg) => Self::Invalid(format!("UDF execution failed: {msg}")),
            UdfError::KeyInvalid => Self::Invalid("UDF function key is invalid or expired".into()),
            err @ UdfError::MemoryLimitExceeded { .. } => {
                Self::Invalid(format!("UDF resource exhausted: {err}"))
            }
            UdfError::InvalidConfig(msg) => {
                Self::Invalid(format!("UDF sandbox misconfigured: {msg}"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_code_values() {
        assert_eq!(CqlError::ServerError("".into()).error_code(), 0x0000);
        assert_eq!(CqlError::Protocol("".into()).error_code(), 0x000A);
        assert_eq!(CqlError::bad_credentials().error_code(), 0x0100);
        assert_eq!(CqlError::authentication_throttled().error_code(), 0x0100);
        assert_eq!(
            CqlError::from(crate::error::CqlErrorKind::Unavailable {
                consistency: ConsistencyLevel::Quorum,
                required: 2,
                alive: 1,
            })
            .error_code(),
            0x1000
        );
        assert_eq!(
            CqlError::ddl_proposal_not_agreed("DropTable ks.tbl".into(), 2, 1).error_code(),
            0x1000
        );
        assert_eq!(CqlError::Overloaded("test".into()).error_code(), 0x1001);
        assert_eq!(
            CqlError::write_timeout(ConsistencyLevel::LocalQuorum, 1, 2, "SIMPLE").error_code(),
            0x1100
        );
        assert_eq!(
            CqlError::from(crate::error::CqlErrorKind::ReadTimeout {
                consistency: ConsistencyLevel::LocalQuorum,
                received: 1,
                required: 2,
                data_present: false,
            })
            .error_code(),
            0x1200
        );
        assert_eq!(CqlError::SyntaxError("".into()).error_code(), 0x2000);
        assert_eq!(CqlError::Unauthorized("".into()).error_code(), 0x2100);
        assert_eq!(CqlError::Invalid("".into()).error_code(), 0x2200);
        assert_eq!(CqlError::ConfigError("".into()).error_code(), 0x2300);
        assert_eq!(
            CqlError::already_exists("ks".into(), "t".into()).error_code(),
            0x2400
        );
        assert_eq!(CqlError::Unprepared([0u8; 16]).error_code(), 0x2500);
    }

    #[test]
    fn encode_error_frame_body() {
        let err = CqlError::SyntaxError("bad query".into());
        let body = err.encode_body();
        // 4-byte error code + 2-byte string length + "bad query" (9 bytes)
        assert_eq!(&body[..4], &0x2000u32.to_be_bytes());
        let str_len = u16::from_be_bytes([body[4], body[5]]) as usize;
        let msg = std::str::from_utf8(&body[6..6 + str_len]).unwrap();
        assert_eq!(msg, "bad query");
    }

    #[test]
    fn encode_write_timeout_includes_write_type() {
        let err = CqlError::write_timeout(ConsistencyLevel::LocalQuorum, 1, 2, "SIMPLE");
        let body = err.encode_body();

        assert_eq!(&body[..4], &0x1100u32.to_be_bytes());
        let msg_len = u16::from_be_bytes([body[4], body[5]]) as usize;
        let mut offset = 6 + msg_len;
        assert_eq!(
            u16::from_be_bytes([body[offset], body[offset + 1]]),
            ConsistencyLevel::LocalQuorum.to_wire()
        );
        offset += 2;
        assert_eq!(
            i32::from_be_bytes([
                body[offset],
                body[offset + 1],
                body[offset + 2],
                body[offset + 3],
            ]),
            1
        );
        offset += 4;
        assert_eq!(
            i32::from_be_bytes([
                body[offset],
                body[offset + 1],
                body[offset + 2],
                body[offset + 3],
            ]),
            2
        );
        offset += 4;
        let write_type_len = u16::from_be_bytes([body[offset], body[offset + 1]]) as usize;
        offset += 2;
        assert_eq!(&body[offset..offset + write_type_len], b"SIMPLE");
        assert_eq!(offset + write_type_len, body.len());
    }

    #[test]
    fn encode_transaction_timeout_has_complete_write_timeout_trailer() {
        // A transaction timeout is sent as Write_timeout (0x1100) so drivers
        // classify it as transient. The trailer MUST be present and exact, or
        // the driver fails to deserialize the frame ("Malformed error field
        // CONSISTENCY … failed to fill whole buffer"), as seen against Accord
        // commit timeouts in the nemesis certification (t_03c8b79b).
        let err = CqlError::from(crate::error::CqlErrorKind::TransactionTimeout {
            timeout_ms: 1000,
            elapsed_ms: 1200,
        });
        let body = err.encode_body();

        assert_eq!(&body[..4], &0x1100u32.to_be_bytes());
        let msg_len = u16::from_be_bytes([body[4], body[5]]) as usize;
        let mut offset = 6 + msg_len;
        // [short consistency] — serial (transactions use serial consistency)
        assert_eq!(
            u16::from_be_bytes([body[offset], body[offset + 1]]),
            ConsistencyLevel::Serial.to_wire()
        );
        offset += 2;
        // [int received] + [int blockfor]
        offset += 8;
        // [string writeType] = "CAS" (Cassandra's paxos/transaction write type)
        let wt_len = u16::from_be_bytes([body[offset], body[offset + 1]]) as usize;
        offset += 2;
        assert_eq!(&body[offset..offset + wt_len], b"CAS");
        // Exact length: the frame is precisely code+message+trailer, so the
        // driver's buffer fills exactly — no under-run, no trailing garbage.
        assert_eq!(offset + wt_len, body.len());
    }

    #[test]
    fn encode_ddl_proposal_not_agreed_has_complete_unavailable_trailer() {
        // Sent as Unavailable (0x1000) so the driver retries on another node.
        // The trailer MUST be present and exact, or the driver fails to
        // deserialize the frame ("Malformed error field CONSISTENCY … failed to
        // fill whole buffer"), as the TransactionTimeout variant learned against
        // Accord commit timeouts (t_03c8b79b).
        let err = CqlError::ddl_proposal_not_agreed("DropTable ks.tbl".into(), 2, 1);
        let body = err.encode_body();

        assert_eq!(&body[..4], &0x1000u32.to_be_bytes());
        let msg_len = u16::from_be_bytes([body[4], body[5]]) as usize;
        let mut offset = 6 + msg_len;
        // [short consistency]
        assert_eq!(
            u16::from_be_bytes([body[offset], body[offset + 1]]),
            ConsistencyLevel::Quorum.to_wire()
        );
        offset += 2;
        // [int required] — the Raft quorum this coordinator needed.
        assert_eq!(
            i32::from_be_bytes([
                body[offset],
                body[offset + 1],
                body[offset + 2],
                body[offset + 3],
            ]),
            2
        );
        offset += 4;
        // [int alive] — what it could confirm.
        assert_eq!(
            i32::from_be_bytes([
                body[offset],
                body[offset + 1],
                body[offset + 2],
                body[offset + 3],
            ]),
            1
        );
        offset += 4;
        // Exact length: code + message + trailer, nothing trailing.
        assert_eq!(offset, body.len());
    }

    #[test]
    fn ddl_proposal_not_agreed_names_the_operation_and_survives_the_mapping() {
        let cluster_err = ferrosa_cluster::ClusterError::from(
            ferrosa_cluster::error::ClusterErrorKind::DdlProposalNotAgreed {
                operation: "DropTable ks.tbl".into(),
                required: 2,
                alive: 1,
            },
        );

        let cql_err: CqlError = cluster_err.into();
        assert_eq!(cql_err.error_code(), 0x1000);
        let message = cql_err.to_string();
        assert!(
            message.contains("DropTable ks.tbl"),
            "the client must be told which DDL was not committed, got: {message}"
        );
        assert!(
            message.contains("not committed") && message.contains("retry"),
            "the client must be told it may retry, got: {message}"
        );
    }

    /// t_3c5eef9f: a DDL whose fate is unknown must not reach the client as
    /// `Unavailable`, which drivers retry on their own, and its message must
    /// say the change may still take effect.
    #[test]
    fn a_ddl_outcome_unknown_is_not_retried_by_the_driver_and_says_so() {
        let cluster_err = ferrosa_cluster::ClusterError::from(
            ferrosa_cluster::error::ClusterErrorKind::DdlOutcomeUnknown {
                operation: "CreateTable ks.tbl".into(),
                reason: "only 1 of the 2 voters a commit needs are reachable".into(),
            },
        );
        let cql_err: CqlError = cluster_err.into();
        assert_eq!(
            cql_err.error_code(),
            0x0000,
            "a server error, not Unavailable"
        );
        let message = cql_err.to_string();
        assert!(message.contains("CreateTable ks.tbl"), "got: {message}");
        assert!(message.contains("may still take effect"), "got: {message}");
        assert!(!message.contains("not committed"), "got: {message}");
    }

    /// The cluster error a forwarded DDL meets when the peer it reached
    /// refused it as not-ready (`RemoteFailureKind::NotReady`), with the
    /// detail the live refusal carried on 2026-12-14 (t_f2e3905a).
    fn forwarded_ddl_refused(
        kind: ferrosa_net::rpc::error_reply::RemoteFailureKind,
    ) -> ferrosa_cluster::ClusterError {
        ferrosa_cluster::ClusterError::Net(
            ferrosa_net::error::NetErrorKind::RemoteHandlerFailed {
                msg_type: ferrosa_net::codec::MsgType::PairDdlForward,
                kind,
                detail: "GRANT SELECT ON KEYSPACE agent_memory: refused during a Raft leader \
                         election; nothing was proposed, retry: not Raft leader; leader unknown"
                    .into(),
            }
            .into(),
        )
    }

    /// t_f2e3905a. Every `NotReady` refusal is sent before anything is
    /// proposed or applied, so it is retryable. It reached the client as
    /// ServerError (0x0000, "This indicates a server-side bug"), which no
    /// driver retries. It must leave as Unavailable (0x1000) with the exact
    /// Unavailable trailer, the code a driver's default policy retries on
    /// another node even for a non-idempotent statement, keeping the detail.
    #[test]
    fn a_peer_not_ready_refusal_is_a_retryable_unavailable_not_a_server_error() {
        let cql_err: CqlError =
            forwarded_ddl_refused(ferrosa_net::rpc::error_reply::RemoteFailureKind::NotReady)
                .into();

        assert_eq!(cql_err.error_code(), 0x1000, "got {cql_err:?}");
        let message = cql_err.to_string();
        assert!(
            message.contains("refused during a Raft leader election")
                && message.contains("nothing was proposed"),
            "the client must still see why it was refused, got: {message}"
        );
        let body = cql_err.encode_body();
        assert_eq!(&body[..4], &0x1000u32.to_be_bytes());
        let msg_len = u16::from_be_bytes([body[4], body[5]]) as usize;
        let mut offset = 6 + msg_len;
        assert_eq!(
            u16::from_be_bytes([body[offset], body[offset + 1]]),
            ConsistencyLevel::Quorum.to_wire()
        );
        offset += 2;
        let int_at =
            |o: usize| i32::from_be_bytes([body[o], body[o + 1], body[o + 2], body[o + 3]]);
        assert_eq!(
            int_at(offset),
            1,
            "required: the one node that must serve it"
        );
        assert_eq!(int_at(offset + 4), 0, "alive: none could serve it yet");
        assert_eq!(
            offset + 8,
            body.len(),
            "code + message + trailer, nothing more"
        );
    }

    /// The control: a peer whose handler RAN and failed, or panicked, may have
    /// had side effects, so those stay server errors and are not retried.
    #[test]
    fn a_peer_handler_failure_is_still_a_server_error() {
        use ferrosa_net::rpc::error_reply::RemoteFailureKind;
        for kind in [
            RemoteFailureKind::HandlerFailed,
            RemoteFailureKind::HandlerPanicked,
        ] {
            let cql_err: CqlError = forwarded_ddl_refused(kind).into();
            assert_eq!(cql_err.error_code(), 0x0000, "{kind:?} -> {cql_err:?}");
        }
    }

    #[test]
    fn from_schema_error_keyspace_exists() {
        let schema_err = ferrosa_schema::SchemaError::KeyspaceExists("ks1".into());
        let cql_err: CqlError = schema_err.into();
        assert_eq!(cql_err.error_code(), 0x2400);
    }

    #[test]
    fn from_schema_error_permission_denied() {
        let schema_err = ferrosa_schema::SchemaError::from(
            ferrosa_schema::error::SchemaErrorKind::PermissionDenied {
                role: "user".into(),
                permission: ferrosa_schema::Permission::Select,
                resource: Box::new(ferrosa_schema::Resource::AllKeyspaces),
            },
        );
        let cql_err: CqlError = schema_err.into();
        assert_eq!(cql_err.error_code(), 0x2100);
    }

    #[test]
    fn typed_storage_overload_maps_to_cql_overloaded() {
        let error = ferrosa_common::Error::from(ferrosa_common::ErrorKind::Overloaded {
            reason: "hard memtable pressure".into(),
            table: "ks.tbl".into(),
        });
        let cql_error: CqlError = error.into();
        assert_eq!(cql_error.error_code(), 0x1001);
        assert!(
            matches!(cql_error.kind(), crate::error::CqlErrorKind::Overloaded(message) if message.contains("ks.tbl"))
        );
    }

    /// Hot-path size guard: every CQL request's `Result` carries a `CqlError`,
    /// moved through async state machines on each request. The error is one
    /// pointer, so small results come back in registers (forge task
    /// t_6e068600). The kind stays at a `String` payload plus the tag: a
    /// variant whose payload is larger carries it boxed.
    #[test]
    fn cql_error_is_small() {
        use std::mem::size_of;
        assert_eq!(size_of::<CqlError>(), 8);
        assert_eq!(size_of::<Result<(), CqlError>>(), 8);
        assert!(size_of::<Result<u64, CqlError>>() <= 16);
        assert!(size_of::<Result<std::sync::Arc<()>, CqlError>>() <= 16);
        assert!(size_of::<Result<bool, CqlError>>() <= 16);
        assert!(
            size_of::<CqlErrorKind>() <= 32,
            "CqlErrorKind is {} bytes",
            size_of::<CqlErrorKind>()
        );
    }

    #[test]
    fn error_is_send_and_sync() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        assert_send::<CqlError>();
        assert_sync::<CqlError>();
    }
}

#[cfg(test)]
mod read_conflict_tests {
    //! t_45a5ff18: a stale read set is a conflict the caller retries, not a
    //! server error it reports.

    use super::CqlError;

    #[test]
    fn a_read_conflict_is_a_semantic_conflict_code() {
        let error = CqlError::ReadConflict("a row this transaction read changed".into());
        assert_eq!(
            error.error_code(),
            0x2200,
            "0x0000 tells a driver the server broke; this is retryable, and a \
             driver does not retry an internal error"
        );
    }

    #[test]
    fn a_read_conflict_is_retryable_and_an_internal_error_is_not() {
        // The DISTINCTION is the contract: if both mapped the same way the
        // caller could not choose between "retry" and "report".
        assert_ne!(
            CqlError::ReadConflict("x".into()).error_code(),
            CqlError::ServerError("x".into()).error_code(),
            "a retryable conflict must be distinguishable from an internal error"
        );
    }

    #[test]
    fn the_message_says_nothing_was_applied() {
        // A caller that retries deserves to know the retry is safe.
        let rendered = format!(
            "{}",
            CqlError::ReadConflict(
                "a row this transaction read changed before it committed; nothing was \
             applied, retry"
                    .into()
            )
        );
        assert!(rendered.contains("nothing was applied"), "{rendered}");
    }
}

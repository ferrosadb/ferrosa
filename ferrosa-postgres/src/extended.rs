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

//! Per-connection extended-query session state: prepared statements + portals.
//!
//! The Postgres extended-query protocol (the path `tokio-postgres::query` and
//! every parameterized driver call uses) is a multi-message dance:
//!
//! ```text
//! Parse  ('P')  → prepare a named (or unnamed) statement from a SQL string
//! Bind   ('B')  → create a portal: a prepared statement + bound parameter values
//! Describe('D') → ask for the parameter / result-column shapes
//! Execute('E')  → run a portal, streaming DataRows
//! Sync   ('S')  → end the sequence; the server replies ReadyForQuery
//! Close  ('C')  → drop a named statement or portal
//! ```
//!
//! This module owns the per-connection [`Session`] store and the *pure* handlers
//! (Parse / Bind / Close / Describe-shape) that need no I/O. The async parts
//! (loading tables, executing a portal) live in the server's query loop, which
//! reads from this store. The empty-string name is the unnamed statement/portal.
//!
//! ## Error skipping (Postgres semantics)
//!
//! After any error inside an extended-query sequence, the backend ignores every
//! subsequent message until the next `Sync`, then emits `ReadyForQuery`. The
//! the `Session::error_pending` flag implements that skip; `Sync` clears it.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ferrosa_sql::{
    DeleteStmt, InsertStmt, ScalarItem, SelectStmt, Statement, UpdateStmt, Value as SqlValue,
};

use crate::messages::{BackendMessage, TransactionStatus};
use crate::mvcc::{MvccSnapshot, PgWrite};
use crate::portal_limits::{expired_portal_error, PortalSlot, SuspendedPortals};
use crate::query::{
    decode_param_checked, error_response, exec_error_response, row_description_fields,
};
use crate::result_stream::ResultStream;
use crate::txn_write_set::TxnWriteSet;
use ferrosa_storage::accord::row_read_set::{RowReadSet, StagedRowReads};

/// What a prepared statement parses to: a table query, a no-`FROM` expression
/// query (`SELECT version()`, `SELECT 1`), or parameterized DML (`INSERT` /
/// `UPDATE` / `DELETE`). Transaction-control statements are handled
/// on the simple-query path, not prepared here. The statement variants are boxed
/// — `SelectStmt` (and, for size parity, the DML statements) are far larger than
/// the `Exprs` variant.
#[derive(Debug, Clone)]
pub enum PreparedKind {
    Select(Box<SelectStmt>),
    Exprs(Vec<ScalarItem>),
    Insert(Box<InsertStmt>),
    Update(Box<UpdateStmt>),
    Delete(Box<DeleteStmt>),
    /// A general `UPDATE`/`DELETE` (`FROM`, `WITH`, a general `WHERE`, `RETURNING`).
    Dml(Box<ferrosa_sql::DmlStmt>),
    /// A parameterless utility statement (DDL or settings). SHOW returns one row. Ecto sends every
    /// migration statement as an unnamed prepared statement, so DDL has to be preparable;
    /// executing DDL runs the same executor the simple-query path uses
    /// (`query::execute_utility`). Which statements qualify is `query::is_utility`.
    Utility(Box<Statement>),
    /// A statement of the procedural lane (D13): `DO`, PL/pgSQL function and trigger DDL,
    /// `LISTEN`/`UNLISTEN`/`NOTIFY`, `SELECT pg_notify(…)`. Ecto sends these through the
    /// extended protocol, so they must prepare like any other statement.
    Procedural(Box<ferrosa_plpgsql::utility::Utility>),
    /// `SELECT pg_[try_]advisory_lock($1)` / `pg_advisory_unlock($1)` (`crate::advisory`).
    Advisory(ferrosa_sql::AdvisoryCall),
}

/// A prepared statement: the parsed query plus the client-declared parameter
/// type OIDs (used to decode bound values and to answer `Describe` for the
/// `ParameterDescription`). A `0` OID means "unspecified" (decode leniently).
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    pub parsed: PreparedKind,
    pub param_oids: Vec<i32>,
}

/// A bound portal: which statement it executes, the decoded parameter values,
/// and the result-column format codes the client requested.
#[derive(Debug, Clone)]
pub struct Portal {
    pub stmt_name: String,
    pub params: Vec<SqlValue>,
    pub result_formats: Vec<i16>,
}

/// Per-connection extended-query store.
pub struct Session {
    /// The authenticated role every statement on this connection is authorized
    /// against (t_e1c819ad). Set once at login; never defaulted.
    auth: ferrosa_schema::AuthContext,
    pub(crate) settings: crate::settings::Settings,
    statements: HashMap<String, PreparedStatement>,
    portals: HashMap<String, Arc<Portal>>,
    /// Set when an error occurs mid-sequence; skip messages until `Sync`.
    error_pending: bool,
    /// Protocol-level transaction state, reported in every `ReadyForQuery`
    /// (`I`/`T`/`E`). Entering a `T` block starts PostgreSQL MVCC transaction
    /// state; Cassandra CQL transactions remain on Accord.
    txn: TransactionStatus,
    /// Wall clock captured at statement dispatch, never at Parse/Describe.
    statement_timestamp_micros: i64,
    txn_timestamp_micros: Option<i64>,
    /// Extended protocol work commits or rolls back only at Sync.
    extended_implicit: bool,
    /// The open transaction is IMPLICIT (no `BEGIN`): PostgreSQL runs it at READ
    /// COMMITTED, so it records no read set and a read-only one validates nothing.
    implicit_txn: bool,
    /// Explicit isolation mode for the current transaction. `None` means the
    /// session default.
    txn_isolation: Option<ferrosa_sql::IsolationLevel>,
    txn_snapshot: Option<MvccSnapshot>,
    txn_expiry_cleaned: bool,
    txn_read_tables: HashSet<String>,
    /// The open transaction's ROW-level read set: the keyed reads, resolved to the ROW
    /// keys they visited, staged through the SAME threshold-bounded write-set spill as
    /// [`Self::txn_writes`] so residency never tracks the rows read (FMEA PG-12's sibling).
    /// A read that could not be resolved to keys stays in [`Self::txn_read_tables`], which is
    /// bounded by the schema. Read at COMMIT into a [`ferrosa_storage::accord::PgReadSet`] and
    /// streamed into the distributed commit.
    ///
    /// A resident `HashSet<RowKey>` here is FORBIDDEN: it grows with the rows read, and the
    /// OOM gate (`tests/pg_full_scan_memory_bound.rs`) is the detector.
    txn_read_rows: RowReadSet,
    /// Buffered DML write-set for the open `BEGIN`/`COMMIT` block. DML inside a
    /// transaction is BUFFERED here instead of applied; `COMMIT` drives the whole
    /// set through the PostgreSQL MVCC manager atomically; `ROLLBACK`/`end_txn` clears it
    /// so a discarded transaction never touches storage (FMEA PG-1).
    ///
    /// It is a [`TxnWriteSet`], NOT a `Vec<PgWrite>`: each row is staged into a
    /// threshold-bounded, spilling structure, so a `COPY ... FROM STDIN` inside
    /// `BEGIN` never grows front-end memory with the row count (FMEA PG-12).
    txn_writes: TxnWriteSet,
    /// What each executed `SELECT` portal's query is doing, keyed by portal
    /// name: suspended (`Execute` with `max_rows` stopped short), finished, or
    /// closed by the server. A portal absent here has not started. Dropping a
    /// suspended entry stops its executor and gives back its node slot.
    runs: HashMap<String, PortalRun>,
    /// The open transaction's queued notifications and LISTEN actions (D13): published or
    /// applied only when it commits, and dropped by every path that ends it otherwise.
    txn_notes: crate::notify::TxnNotes,
    /// This session's subscription, created by its first committed LISTEN.
    listener: Option<crate::notify::Listener>,
    /// The process id this session's notifications carry, allocated on first use.
    notify_pid: Option<i32>,
    /// This session's advisory locks, created by its first advisory call; dropping the
    /// session (disconnect) releases them.
    advisory: Option<crate::advisory::AdvisorySession>,
    /// This session's cluster-wide advisory locks (`crate::advisory_cluster`).
    cluster_advisory: Option<crate::advisory_cluster::ClusterSession>,
}

/// A query suspended by `max_rows`, waiting for the next `Execute`.
pub(crate) struct SuspendedQuery {
    pub(crate) stream: ResultStream,
    /// Its place under the node-wide limit; released on drop.
    pub(crate) slot: PortalSlot,
    /// When an `Execute` last touched it, for the idle timeout.
    pub(crate) idle_since: Instant,
}

/// The state of an executed portal.
pub(crate) enum PortalRun {
    Suspended(SuspendedQuery),
    /// It ran to its end. Executing it again answers this completion tag and
    /// nothing else, as in PostgreSQL; it never re-runs the statement, so a
    /// DML portal is never applied twice. (`SELECT 0` for a query.)
    Finished(String),
    /// The server closed it (idle timeout, or refused suspension). Executing
    /// it again answers this error rather than silently starting over.
    Closed(BackendMessage),
}

/// The format code (0 text / 1 binary) for parameter `i` under the Bind fan-out
/// rule: empty ⇒ all text; single ⇒ applies to all; else per-parameter.
fn param_format_for(formats: &[i16], i: usize) -> i16 {
    match formats.len() {
        0 => 0,
        1 => formats[0],
        _ => formats.get(i).copied().unwrap_or(0),
    }
}

impl Session {
    /// A fresh session for the authenticated role `auth`.
    pub fn new(auth: ferrosa_schema::AuthContext) -> Self {
        Self {
            auth,
            settings: Default::default(),
            statements: HashMap::new(),
            portals: HashMap::new(),
            error_pending: false,
            txn: TransactionStatus::default(),
            statement_timestamp_micros: crate::query::wall_clock_micros(),
            txn_timestamp_micros: None,
            extended_implicit: false,
            implicit_txn: false,
            txn_isolation: None,
            txn_snapshot: None,
            txn_expiry_cleaned: false,
            txn_read_tables: HashSet::new(),
            txn_read_rows: RowReadSet::default(),
            txn_writes: TxnWriteSet::default(),
            runs: HashMap::new(),
            txn_notes: crate::notify::TxnNotes::default(),
            listener: None,
            notify_pid: None,
            advisory: None,
            cluster_advisory: None,
        }
    }

    /// The role this session's statements are authorized against.
    pub fn auth(&self) -> &ferrosa_schema::AuthContext {
        &self.auth
    }

    /// Whether the session is currently skipping messages until the next `Sync`
    /// (an error occurred earlier in this extended sequence).
    pub fn is_error_pending(&self) -> bool {
        self.error_pending
    }

    /// Look up a portal by name (for the async Execute / Describe-portal paths).
    pub fn portal(&self, name: &str) -> Option<&Portal> {
        self.portals.get(name).map(Arc::as_ref)
    }

    pub(crate) fn portal_for_execution(&self, name: &str) -> Option<Arc<Portal>> {
        self.portals.get(name).map(Arc::clone)
    }

    /// Look up a prepared statement by name.
    /// The `COPY ... FROM STDIN` a portal executes, if it is one.
    pub(crate) fn portal_copy(&self, portal: &str) -> Option<ferrosa_sql::CopyFromStdinStmt> {
        let stmt = self.statement(&self.portal(portal)?.stmt_name)?;
        match &stmt.parsed {
            PreparedKind::Utility(boxed) => match boxed.as_ref() {
                Statement::CopyFromStdin(copy) => Some(copy.as_ref().clone()),
                _ => None,
            },
            _ => None,
        }
    }

    pub fn statement(&self, name: &str) -> Option<&PreparedStatement> {
        self.statements.get(name)
    }

    /// Overwrite a prepared statement's parameter type OIDs with the resolved
    /// (inferred) values. Called after `Describe('S')` so a subsequent `Bind`
    /// decodes binary parameters against the same OIDs the driver was told to
    /// serialize with. No-op if the statement is absent.
    pub fn set_param_oids(&mut self, name: &str, oids: Vec<i32>) {
        if let Some(stmt) = self.statements.get_mut(name) {
            stmt.param_oids = oids;
        }
    }

    pub(crate) fn mark_extended_implicit(&mut self) {
        self.extended_implicit = true;
    }

    pub(crate) fn is_extended_implicit(&self) -> bool {
        self.extended_implicit
    }

    /// Mark the open transaction as implicit (opened by the front end, not `BEGIN`).
    pub(crate) fn mark_implicit_txn(&mut self) {
        debug_assert!(self.in_txn(), "only an open transaction is marked implicit");
        self.implicit_txn = true;
    }

    /// Whether the open transaction is implicit (no `BEGIN`).
    pub(crate) fn is_implicit_txn(&self) -> bool {
        self.implicit_txn
    }

    /// Abandon a failed implicit-transaction attempt that the front end is about to
    /// re-execute (`autocommit_retry`): end its transaction and clear the error-skip
    /// flag its failure set, as if the attempt never ran.
    pub(crate) fn discard_failed_attempt(&mut self) {
        self.end_txn();
        self.error_pending = false;
    }

    /// Handle `Sync`: clear the error-skip flag. The caller then emits
    /// `ReadyForQuery`.
    ///
    /// Outside a transaction block the unit of work ends here, so suspended
    /// portals are released with it (PostgreSQL destroys them at the implicit
    /// commit). Inside a block they live until `Close`, a rebind of the same
    /// name, or the end of the session.
    pub fn on_sync(&mut self) {
        self.error_pending = false;
        if matches!(self.txn, TransactionStatus::Idle) {
            self.runs.clear();
        }
    }

    /// Take a portal's query state, to continue it. A suspended query must be
    /// handed back with [`Session::park`] if it suspends once more.
    pub(crate) fn take_run(&mut self, portal: &str) -> Option<PortalRun> {
        self.runs.remove(portal)
    }

    /// Admit a newly suspended query against the connection and node limits.
    ///
    /// # Errors
    ///
    /// The SQLSTATE 53000 `ErrorResponse` when either limit is reached.
    pub(crate) fn admit_suspension(
        &self,
        portals: &Arc<SuspendedPortals>,
    ) -> Result<PortalSlot, BackendMessage> {
        portals.admit(self.suspended_portals())
    }

    /// Park a suspended query so the next `Execute` resumes it.
    pub(crate) fn park(
        &mut self,
        portal: String,
        stream: ResultStream,
        slot: PortalSlot,
        now: Instant,
    ) {
        let parked = SuspendedQuery {
            stream,
            slot,
            idle_since: now,
        };
        self.runs.insert(portal, PortalRun::Suspended(parked));
    }

    /// Record that a portal's query ran to its end.
    /// The completion tag of a portal that has run to its end, if it has.
    pub(crate) fn finished_tag(&self, portal: &str) -> Option<&str> {
        match self.runs.get(portal)? {
            PortalRun::Finished(tag) => Some(tag),
            PortalRun::Suspended(_) | PortalRun::Closed(_) => None,
        }
    }

    pub(crate) fn finish(&mut self, portal: String, tag: String) {
        self.runs.insert(portal, PortalRun::Finished(tag));
    }

    /// Close a portal's query on the server's side; a later `Execute` gets
    /// `error`.
    pub(crate) fn close_run(&mut self, portal: String, error: BackendMessage) {
        self.runs.insert(portal, PortalRun::Closed(error));
    }

    /// How many portals currently hold a running, suspended query.
    pub fn suspended_portals(&self) -> usize {
        self.runs
            .values()
            .filter(|run| matches!(run, PortalRun::Suspended(_)))
            .count()
    }

    /// When the longest-idle suspended portal reaches `timeout`, if any is
    /// suspended.
    pub(crate) fn next_expiry(&self, timeout: Duration) -> Option<Instant> {
        self.runs
            .values()
            .filter_map(|run| match run {
                PortalRun::Suspended(query) => Some(query.idle_since + timeout),
                PortalRun::Finished(_) | PortalRun::Closed(_) => None,
            })
            .min()
    }

    /// Close every suspended portal idle for `timeout` or longer at `now`,
    /// freeing its query, scans, spill files and node slot. A later `Execute`
    /// on one gets an error saying it expired. Returns how many closed.
    pub(crate) fn expire_idle(&mut self, now: Instant, timeout: Duration) -> usize {
        let expired: Vec<String> = self
            .runs
            .iter()
            .filter_map(|(name, run)| match run {
                PortalRun::Suspended(query)
                    if now.saturating_duration_since(query.idle_since) >= timeout =>
                {
                    Some(name.clone())
                }
                _ => None,
            })
            .collect();
        for name in &expired {
            tracing::info!(
                portal = %name,
                idle_ms = timeout.as_millis() as u64,
                "closing a PostgreSQL portal left suspended past the idle timeout"
            );
            let error = expired_portal_error(name, timeout);
            self.runs.insert(name.clone(), PortalRun::Closed(error));
        }
        expired.len()
    }

    /// The protocol transaction status to report in `ReadyForQuery`.
    pub fn txn_status(&self) -> TransactionStatus {
        self.txn
    }

    /// Whether the session is inside an open (non-failed) transaction block.
    pub fn in_txn(&self) -> bool {
        matches!(self.txn, TransactionStatus::InTransaction)
    }

    /// Whether the session is inside an aborted transaction block (only
    /// `COMMIT`/`ROLLBACK` are accepted until it ends — PG `25P02`).
    /// This session's advisory lock handle on `hub`, created on first use.
    pub(crate) fn advisory(
        &mut self,
        hub: &std::sync::Arc<crate::advisory::AdvisoryHub>,
    ) -> &mut crate::advisory::AdvisorySession {
        self.advisory.get_or_insert_with(|| hub.session())
    }

    /// This session's cluster lock handle, if it has used one.
    pub(crate) fn cluster_advisory_mut(
        &mut self,
    ) -> &mut Option<crate::advisory_cluster::ClusterSession> {
        &mut self.cluster_advisory
    }

    /// A receiver that turns `true` when this session's cluster advisory node fences.
    pub(crate) fn advisory_fence(&self) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.cluster_advisory.as_ref().map(|c| c.fenced())
    }

    /// Whether this session's cluster advisory node has fenced.
    pub(crate) fn is_advisory_fenced(&self) -> bool {
        self.cluster_advisory
            .as_ref()
            .is_some_and(|c| *c.fenced().borrow())
    }

    pub fn in_failed_txn(&self) -> bool {
        matches!(self.txn, TransactionStatus::Failed)
    }

    /// `BEGIN`: enter a transaction block and start a fresh empty write-set. A
    /// `BEGIN` while already in one keeps the session in-transaction (PG warns
    /// but stays `T`) and preserves its identity, ownership and staged writes.
    pub(crate) fn begin_txn(
        &mut self,
        isolation: Option<ferrosa_sql::IsolationLevel>,
        snapshot: MvccSnapshot,
    ) {
        if !matches!(self.txn, TransactionStatus::Idle) {
            return;
        }
        self.txn_writes = TxnWriteSet::default();
        self.txn_read_tables.clear();
        self.txn_read_rows = RowReadSet::default();
        if matches!(self.txn, TransactionStatus::Idle) {
            self.txn_timestamp_micros = Some(self.statement_timestamp_micros);
            self.txn = TransactionStatus::InTransaction;
            self.txn_isolation = isolation;
            self.txn_snapshot = Some(snapshot);
            self.txn_expiry_cleaned = false;
        }
        self.txn_writes.writers.lifetime = self.txn_snapshot.as_ref().map(|s| s.lifetime.clone());
    }

    /// Idle cleanup preserves the expired snapshot so the next command reports
    /// the established 40001 contract before the transaction enters failed state.
    pub(crate) fn expire_idle_transaction(&mut self) {
        self.txn_expiry_cleaned = true;
        self.txn_writes = TxnWriteSet::default();
        self.txn_read_tables.clear();
        self.txn_read_rows = RowReadSet::default();
        self.runs.clear();
    }

    pub(crate) fn idle_transaction_lifetime(
        &self,
    ) -> Option<std::sync::Arc<crate::mvcc::TransactionLifetime>> {
        if !self.in_txn() || self.txn_expiry_cleaned {
            return None;
        }
        self.txn_snapshot.as_ref().map(|s| s.lifetime.clone())
    }

    /// `COMMIT`/`ROLLBACK`: leave the transaction block, back to idle, and drop
    /// the buffered write-set. After `end_txn` no buffered write survives, so a
    /// rolled-back (or committed) transaction never re-applies on the next one.
    pub fn end_txn(&mut self) {
        self.settings.pending = None;
        self.extended_implicit = false;
        self.implicit_txn = false;
        // PostgreSQL destroys a transaction's portals when it ends; their
        // queries and node slots go with them.
        self.runs.clear();
        self.txn_timestamp_micros = None;
        self.txn = TransactionStatus::Idle;
        self.txn_isolation = None;
        self.txn_snapshot = None;
        self.txn_expiry_cleaned = false;
        self.txn_read_tables.clear();
        self.txn_read_rows = RowReadSet::default();
        // Drop the whole staged write-set (resident prefix and spill) so a
        // committed or rolled-back transaction leaves nothing behind.
        self.txn_writes = TxnWriteSet::default();
        // A transaction that ends without its notifications having been taken for
        // publication (rollback, failure, cancellation) notifies nobody.
        self.txn_notes = crate::notify::TxnNotes::default();
    }

    /// The open transaction's queued notifications and LISTEN actions.
    pub(crate) fn txn_notes_mut(&mut self) -> &mut crate::notify::TxnNotes {
        &mut self.txn_notes
    }

    /// Take the queued notifications for publication at commit.
    pub(crate) fn take_txn_notes(&mut self) -> crate::notify::TxnNotes {
        std::mem::take(&mut self.txn_notes)
    }

    /// This session's subscription, if it has one.
    pub(crate) fn listener_mut(&mut self) -> &mut Option<crate::notify::Listener> {
        &mut self.listener
    }

    /// The process id this session's notifications carry.
    pub(crate) fn notify_pid(&mut self, hub: &crate::notify::NotifyHub) -> i32 {
        *self.notify_pid.get_or_insert_with(|| hub.allocate_pid())
    }

    pub(crate) fn start_statement(&mut self) {
        self.statement_timestamp_micros = crate::query::wall_clock_micros();
    }

    pub(crate) fn timestamp_micros(&self) -> i64 {
        self.txn_timestamp_micros
            .unwrap_or(self.statement_timestamp_micros)
    }

    pub fn txn_isolation(&self) -> Option<ferrosa_sql::IsolationLevel> {
        self.txn_isolation
    }

    /// Mutable handle to the open transaction's staged write-set, for the DML and
    /// COPY paths to push a PostgreSQL write into while in a `T` block.
    pub(crate) fn txn_writes_mut(&mut self) -> &mut TxnWriteSet {
        &mut self.txn_writes
    }

    /// The open transaction's staged write-set.
    #[cfg(test)]
    pub(crate) fn txn_writes(&self) -> &TxnWriteSet {
        &self.txn_writes
    }

    /// How many writes the open transaction has staged.
    #[cfg(test)]
    pub(crate) fn txn_write_count(&self) -> usize {
        self.txn_writes.len()
    }

    /// Staging payload bytes still resident. Bounded by the staging buffer, and
    /// independent of [`Self::txn_write_count`] once anything has spilled.
    #[cfg(test)]
    pub(crate) fn txn_writes_resident_bytes(&self) -> u64 {
        self.txn_writes.resident_bytes()
    }

    /// The staging buffer size the write-set was configured with.
    #[cfg(test)]
    pub(crate) fn txn_writes_threshold_bytes(&self) -> u64 {
        self.txn_writes.threshold_bytes()
    }

    /// Whether the open transaction's write-set has spilled to disk.
    #[cfg(test)]
    pub(crate) fn txn_writes_spilled(&self) -> bool {
        self.txn_writes.spilled_to_disk()
    }

    /// Decode the staged write-set for READ-YOUR-OWN-WRITES: a `SELECT` inside the
    /// transaction must see its own uncommitted rows. The commit path does NOT
    /// use this — it consumes the staging as a stream.
    pub(crate) fn materialized_txn_writes(&mut self) -> Result<Vec<PgWrite>, BackendMessage> {
        self.txn_writes.pending_writes().map_err(|error| {
            error_response(
                "58000",
                &format!("transaction write-set could not be read back: {error}"),
            )
        })
    }

    pub(crate) fn txn_snapshot(&self) -> Option<&MvccSnapshot> {
        self.txn_snapshot.as_ref()
    }

    pub(crate) fn txn_read_tables_mut(&mut self) -> &mut HashSet<String> {
        &mut self.txn_read_tables
    }

    pub(crate) fn take_txn_read_tables(&mut self) -> HashSet<String> {
        std::mem::take(&mut self.txn_read_tables)
    }

    /// Mutable handle to the open transaction's staged ROW-level read set, for a KEYED read
    /// (`WHERE <partition-key> = <literal>`) to record the row it resolved to.
    pub(crate) fn txn_read_rows_mut(&mut self) -> &mut RowReadSet {
        &mut self.txn_read_rows
    }

    /// Drain the staged row-level read set for COMMIT, memory-mapping any spilled region.
    ///
    /// # Errors
    ///
    /// A staging flush or map failure is surfaced, never swallowed — a read set that could
    /// not be read back would silently lose the conflicts it must carry.
    pub(crate) fn take_txn_read_rows(&mut self) -> Result<StagedRowReads, ferrosa_common::Error> {
        std::mem::take(&mut self.txn_read_rows).finish()
    }

    /// Drain the staged write-set as a repeatable streaming source, leaving the
    /// session empty. Used by `COMMIT` to hand the whole set to the commit path,
    /// which reads it as a STREAM rather than a resident `Vec<PgWrite>`.
    pub(crate) fn take_txn_stage(
        &mut self,
    ) -> Result<crate::txn_write_set::PgStagedWriteSet, ferrosa_common::Error> {
        let staged = std::mem::take(&mut self.txn_writes);
        staged.into_staged()
    }

    /// Drain the staged write-set into a resident `Vec<PgWrite>`, leaving the
    /// session empty. A test convenience for the paths that still need an owned
    /// vector; `COMMIT` uses [`Self::take_txn_stage`] instead.
    #[cfg(test)]
    pub(crate) fn take_txn_writes(&mut self) -> Result<Vec<PgWrite>, ferrosa_common::Error> {
        let mut staged = std::mem::take(&mut self.txn_writes);
        staged.pending_writes()
    }

    /// An error while executing a statement inside a transaction aborts it
    /// (`T` → `E`); a no-op outside a transaction.
    pub fn mark_txn_failed(&mut self) {
        if matches!(self.txn, TransactionStatus::InTransaction) {
            self.txn = TransactionStatus::Failed;
            self.txn_writes = TxnWriteSet::default();
            self.txn_read_tables.clear();
            self.txn_read_rows = RowReadSet::default();
        }
    }

    /// Handle `Parse`: parse the SQL and store the prepared statement. On a
    /// parse error, set `error_pending` and return an `ErrorResponse` (42601) —
    /// no `ParseComplete`. On success return `ParseComplete`.
    pub fn on_parse(
        &mut self,
        stmt_name: String,
        query: &str,
        param_types: Vec<i32>,
    ) -> BackendMessage {
        if let Some(utility) = ferrosa_plpgsql::utility::parse_utility(query) {
            let parsed = match utility {
                Ok(statement) => PreparedKind::Procedural(Box::new(statement)),
                Err(error) => {
                    self.mark_error();
                    return error_response(error.sqlstate, &error.message);
                }
            };
            self.statements.insert(
                stmt_name,
                PreparedStatement {
                    parsed,
                    param_oids: param_types,
                },
            );
            return BackendMessage::ParseComplete;
        }
        let parsed = match crate::catalog::parse_pg(query) {
            Ok(Statement::Select(select)) => PreparedKind::Select(select),
            Ok(Statement::SelectExprs(items)) => {
                // Parameterized expression selects need $N type inference with no
                // column to infer from — not supported via the extended protocol
                // yet. Fail loud rather than guess. The check walks a `||`
                // concatenation, which can carry a `$N` below its top level.
                if items.iter().any(|it| it.value.references_param()) {
                    self.mark_error();
                    return error_response(
                        "0A000",
                        "$N parameters in expression selects are not supported via the \
                         extended-query protocol yet",
                    );
                }
                PreparedKind::Exprs(items)
            }
            // Parameterized DML: prepare the statement as-is. Bound `$N` values
            // are substituted at Execute (the declared `param_types` OIDs drive
            // the Bind-time decode; an unspecified OID decodes leniently). No
            // column-from-comparison inference like SELECT — Ecto declares the
            // param OIDs in Parse, which we honor.
            Ok(Statement::Insert(ins)) => PreparedKind::Insert(ins),
            Ok(Statement::Update(upd)) => PreparedKind::Update(upd),
            Ok(Statement::Delete(del)) => PreparedKind::Delete(del),
            Ok(Statement::Dml(d)) => PreparedKind::Dml(d),
            Ok(Statement::AdvisoryLock(call)) => PreparedKind::Advisory(call),
            Ok(stmt) if crate::query::is_utility(&stmt) => PreparedKind::Utility(Box::new(stmt)),
            // `COPY ... FROM STDIN` prepares like a utility (no parameters, no
            // result rows: `Describe` answers `NoData`). Its `Execute` is driven by
            // the connection loop, which owns the stream the payload arrives on
            // (`copy_stdin::drive`, t_9fa8d05e).
            Ok(stmt @ Statement::CopyFromStdin(_)) => PreparedKind::Utility(Box::new(stmt)),
            Ok(_) => {
                // BEGIN/COMMIT/ROLLBACK/SET reach the backend via simple Query.
                self.mark_error();
                return error_response(
                    "0A000",
                    "only SELECT, INSERT/UPDATE/DELETE and DDL statements can be prepared via \
                     the extended-query protocol; transaction control goes through a simple Query",
                );
            }
            Err(e) => {
                self.mark_error();
                // Same SQLSTATE as the simple-query path: a refused clause, key or
                // CAST type is `0A000` (feature_not_supported), not the generic
                // `42601` — a client must not read an unsupported feature as a typo.
                return error_response(crate::query::parse_error_sqlstate(&e), &e.to_string());
            }
        };
        self.statements.insert(
            stmt_name,
            PreparedStatement {
                parsed,
                param_oids: param_types,
            },
        );
        BackendMessage::ParseComplete
    }

    /// Handle `Bind`: decode each parameter value against the prepared
    /// statement's declared OIDs (jsonb parameters are parsed under
    /// `jsonb_limits`, D14b) and store the portal. A missing prepared
    /// statement is a fail-loud error (26000, invalid_sql_statement_name); on
    /// success return `BindComplete`.
    #[allow(clippy::too_many_arguments)]
    pub fn on_bind(
        &mut self,
        portal: String,
        stmt_name: String,
        param_formats: &[i16],
        param_values: &[Option<Vec<u8>>],
        result_formats: Vec<i16>,
        jsonb_limits: &ferrosa_jsonb::Limits,
    ) -> BackendMessage {
        self.bind_values(
            portal,
            stmt_name,
            param_formats,
            param_values,
            result_formats,
            jsonb_limits,
        )
    }

    pub(crate) fn bind_values<T: AsRef<[u8]>>(
        &mut self,
        portal: String,
        stmt_name: String,
        param_formats: &[i16],
        param_values: &[Option<T>],
        result_formats: Vec<i16>,
        jsonb_limits: &ferrosa_jsonb::Limits,
    ) -> BackendMessage {
        let Some(stmt) = self.statements.get(&stmt_name) else {
            self.mark_error();
            return error_response(
                "26000",
                &format!("prepared statement \"{stmt_name}\" does not exist"),
            );
        };

        if param_formats.len() > 1 && param_formats.len() != param_values.len() {
            self.mark_error();
            return error_response(
                "08P01",
                "Bind parameter format count must be zero, one, or match the parameter count",
            );
        }
        if param_formats.iter().any(|format| !matches!(format, 0 | 1))
            || result_formats.iter().any(|format| !matches!(format, 0 | 1))
        {
            self.mark_error();
            return error_response("08P01", "Bind format code must be 0 (text) or 1 (binary)");
        }

        let params: Result<Vec<SqlValue>, _> = param_values
            .iter()
            .enumerate()
            .map(|(i, bytes)| {
                let format = param_format_for(param_formats, i);
                // A declared OID is matched positionally; unspecified ⇒ 0.
                let oid = stmt.param_oids.get(i).copied().unwrap_or(0);
                decode_param_checked(format, oid, bytes.as_ref().map(AsRef::as_ref), jsonb_limits)
            })
            .collect();
        let params = match params {
            Ok(params) => params,
            Err(err) => {
                self.mark_error();
                return error_response(err.sqlstate, &err.message);
            }
        };

        // Rebinding a name replaces the portal, and with it any suspended query.
        self.runs.remove(&portal);
        let bound = Portal {
            stmt_name,
            params,
            result_formats,
        };
        // Reuse the allocation when no execution retains the previous binding.
        if let Some(slot) = self.portals.get_mut(&portal).and_then(Arc::get_mut) {
            *slot = bound;
        } else {
            self.portals.insert(portal, Arc::new(bound));
        }
        BackendMessage::BindComplete
    }

    /// Handle `Close`: drop the named statement (`S`) or portal (`P`). Always
    /// succeeds (closing an absent name is a no-op in Postgres) ⇒ `CloseComplete`.
    pub fn on_close(&mut self, kind: u8, name: &str) -> BackendMessage {
        match kind {
            b'S' => {
                self.statements.remove(name);
            }
            b'P' => {
                self.portals.remove(name);
                // Releases the running query of a suspended portal.
                self.runs.remove(name);
            }
            _ => {}
        }
        BackendMessage::CloseComplete
    }

    /// Handle `DEALLOCATE [PREPARE] { <name> | ALL }`: drop one prepared
    /// statement, or all of them, from this session's registry.
    ///
    /// PostgreSQL's semantics, verified against a real server:
    ///
    /// - the completion tag is `DEALLOCATE` for one name and `DEALLOCATE ALL`
    ///   for the keyword form;
    /// - a name that is not registered is `26000`
    ///   (`invalid_sql_statement_name`), never a silent success;
    /// - it is allowed inside a transaction block and is not undone by a
    ///   `ROLLBACK`, because prepared statements are session state.
    ///
    /// It does NOT clear `error_pending`: the statement arrives on the SIMPLE
    /// query path (drivers close prepared statements with a plain `Query`
    /// frame), where no `Sync` follows to clear the flag — setting it would
    /// make the backend skip every later message on the connection.
    ///
    /// Portals are left alone: PostgreSQL gives a portal its own plan, so
    /// deallocating a statement does not close a portal already bound from it.
    pub fn on_deallocate(&mut self, name: Option<&str>) -> BackendMessage {
        let Some(name) = name else {
            self.statements.clear();
            return BackendMessage::CommandComplete {
                tag: "DEALLOCATE ALL".to_string(),
            };
        };
        if self.statements.remove(name).is_none() {
            return error_response(
                "26000",
                &format!("prepared statement \"{name}\" does not exist"),
            );
        }
        BackendMessage::CommandComplete {
            tag: "DEALLOCATE".to_string(),
        }
    }

    /// Record that an error occurred mid-sequence (skip until `Sync`) and return
    /// the given `ErrorResponse`. Used by the async handlers in the server loop.
    pub fn fail(&mut self, err: BackendMessage) -> BackendMessage {
        self.mark_txn_failed();
        self.error_pending = true;
        err
    }

    /// Mark that an error occurred mid-sequence (skip until `Sync`) without
    /// constructing a response — for when the error message was produced
    /// elsewhere (e.g. by the shared result renderer).
    pub fn mark_error(&mut self) {
        self.mark_txn_failed();
        self.error_pending = true;
    }
}

/// Build the `Describe('S')` reply for a prepared statement's result columns:
/// either a `RowDescription` (text-format here, the pre-Bind default) or
/// `NoData`. `columns` empty ⇒ `NoData`. Pure helper shared by the server loop.
pub fn describe_statement_rows(columns: &[ferrosa_sql::Column]) -> BackendMessage {
    if columns.is_empty() {
        BackendMessage::NoData
    } else {
        // Pre-Bind Describe reports text format (the portal's chosen result
        // formats aren't known until Bind).
        BackendMessage::RowDescription {
            fields: row_description_fields(columns, &[]),
        }
    }
}

/// Build the `Describe('P')` reply for a portal's result columns under its
/// chosen result formats: a `RowDescription`, or `NoData` if there are none.
pub fn describe_portal_rows(
    columns: &[ferrosa_sql::Column],
    result_formats: &[i16],
) -> BackendMessage {
    if columns.is_empty() {
        BackendMessage::NoData
    } else {
        BackendMessage::RowDescription {
            fields: row_description_fields(columns, result_formats),
        }
    }
}

/// Map a [`ferrosa_sql::ExecError`] from `describe` to a fail-loud error response
/// (re-exported convenience so the server loop need not reach into `query`).
pub fn describe_exec_error(err: &ferrosa_sql::ExecError) -> BackendMessage {
    exec_error_response(err)
}

/// Build a `ParameterDescription` from a prepared statement's declared OIDs.
pub fn parameter_description(param_oids: &[i32]) -> BackendMessage {
    BackendMessage::ParameterDescription {
        type_oids: param_oids.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_auth() -> ferrosa_schema::AuthContext {
        ferrosa_schema::AuthContext {
            role: "tester".to_string(),
            is_superuser: true,
            must_change_password: false,
        }
    }

    #[test]
    fn parse_stores_statement_and_acks() {
        let mut s = Session::new(test_auth());
        let ack = s.on_parse("st".into(), "SELECT id FROM users WHERE id = $1", vec![23]);
        assert!(matches!(ack, BackendMessage::ParseComplete));
        assert!(s.statement("st").is_some());
        assert_eq!(s.statement("st").unwrap().param_oids, vec![23]);
        assert!(!s.is_error_pending());
    }

    #[test]
    fn parse_error_sets_error_pending_and_no_parse_complete() {
        let mut s = Session::new(test_auth());
        let resp = s.on_parse("bad".into(), "SELCT garbage", vec![]);
        match resp {
            BackendMessage::ErrorResponse { fields } => {
                assert_eq!(fields[1], (b'C', "42601".to_string()));
            }
            other => panic!("expected ErrorResponse, got {other:?}"),
        }
        assert!(s.is_error_pending());
        assert!(s.statement("bad").is_none());
    }

    #[test]
    fn bind_decodes_binary_int_param_and_stores_portal() {
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users WHERE id = $1", vec![23]);
        let ack = s.on_bind(
            String::new(), // unnamed portal
            "st".into(),   // statement
            &[1],          // binary param format
            &[Some(7i32.to_be_bytes().to_vec())],
            vec![1], // binary result format
            &crate::jsonb_wire::test_limits(),
        );
        assert!(matches!(ack, BackendMessage::BindComplete));
        let portal = s.portal("").expect("portal stored");
        assert_eq!(portal.stmt_name, "st");
        assert_eq!(portal.params, vec![SqlValue::Int(7)]);
        assert_eq!(portal.result_formats, vec![1]);
    }

    #[test]
    fn portal_execution_shares_parameters_across_rebind_and_close() {
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users WHERE id = $1", vec![25]);
        let bind = |s: &mut Session, value: u8| {
            let ack = s.on_bind(
                "p".into(),
                "st".into(),
                &[],
                &[Some(vec![value; 4096])],
                vec![1],
                &crate::jsonb_wire::test_limits(),
            );
            assert!(matches!(ack, BackendMessage::BindComplete));
        };
        bind(&mut s, b'a');
        let mut held = None;
        let cost = crate::mvcc::tests::allocation_probe::measure(|| {
            held = s.portal_for_execution("p");
        });
        let held = held.unwrap();
        bind(&mut s, b'b');
        assert_eq!(
            s.portal("p").unwrap().params,
            vec![SqlValue::Text("b".repeat(4096).into())]
        );
        s.on_close(b'P', "p");
        assert!(s.portal("p").is_none());
        assert_eq!(held.params, vec![SqlValue::Text("a".repeat(4096).into())]);
        assert_eq!(cost, (0, 0));
    }

    #[test]
    fn bind_missing_statement_fails_loud() {
        let mut s = Session::new(test_auth());
        let resp = s.on_bind(
            "".into(),
            "ghost".into(),
            &[],
            &[],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        assert!(matches!(
            resp,
            BackendMessage::ErrorResponse { ref fields } if fields[1] == (b'C', "26000".to_string())
        ));
        assert!(s.is_error_pending());
    }

    #[test]
    fn bind_rejects_malformed_value_instead_of_binding_null() {
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users WHERE id = $1", vec![23]);

        let response = s.on_bind(
            "p".into(),
            "st".into(),
            &[0],
            &[Some(b"not-an-integer".to_vec())],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );

        assert!(matches!(
            response,
            BackendMessage::ErrorResponse { ref fields }
                if fields[1] == (b'C', "22P02".to_string())
        ));
        assert!(s.is_error_pending());
        assert!(
            s.portal("p").is_none(),
            "invalid values must not create a portal"
        );
    }

    /// Bind one parameter and return the ErrorResponse SQLSTATE, asserting the
    /// portal was not created and the session is in the error state.
    fn bind_error_code(oid: i32, format: i16, value: &[u8]) -> String {
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users WHERE id = $1", vec![oid]);
        let response = s.on_bind(
            "p".into(),
            "st".into(),
            &[format],
            &[Some(value.to_vec())],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        assert!(s.is_error_pending(), "oid {oid} format {format}");
        assert!(s.portal("p").is_none(), "oid {oid} format {format}");
        match response {
            BackendMessage::ErrorResponse { fields } => fields[1].1.clone(),
            other => panic!("expected ErrorResponse, got {other:?}"),
        }
    }

    #[test]
    fn pg_param_parse_failure_is_22p02_not_null() {
        // Text format: int, uuid, timestamp (and the rest) are 22P02.
        assert_eq!(bind_error_code(23, 0, b"12x"), "22P02");
        assert_eq!(bind_error_code(2950, 0, b"not-a-uuid"), "22P02");
        assert_eq!(bind_error_code(1114, 0, b"2024-99-99 25:00:00"), "22P02");
        assert_eq!(bind_error_code(16, 0, b"maybe"), "22P02");
        assert_eq!(bind_error_code(25, 0, &[0xff, 0xfe]), "22P02");
        // Binary format: PG's invalid_binary_representation.
        assert_eq!(bind_error_code(23, 1, &[1, 2]), "22P03");
        assert_eq!(bind_error_code(2950, 1, &[0; 3]), "22P03");
        assert_eq!(bind_error_code(1114, 1, &[0; 4]), "22P03");
        // jsonb / json are mapped since T-161a: bad JSON is 22P02 (text and
        // binary), a bad version byte is XX000 (PostgreSQL's own code).
        assert_eq!(bind_error_code(3802, 0, b"{"), "22P02");
        assert_eq!(bind_error_code(3802, 1, b"\x01{"), "22P02");
        assert_eq!(bind_error_code(3802, 1, b"\x02{}"), "XX000");
        assert_eq!(bind_error_code(114, 1, b"{"), "22P02");
        // An unmapped OID is refused at Bind, in both formats.
        assert_eq!(bind_error_code(4072, 0, b"$"), "42704");
        assert_eq!(bind_error_code(999_999, 1, b"{}"), "42704");
        assert_eq!(bind_error_code(1184, 1, b"{}"), "22P03");
    }

    #[test]
    fn bind_rejects_malformed_binary_value_with_binary_sqlstate() {
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users WHERE id = $1", vec![23]);

        let response = s.on_bind(
            "p".into(),
            "st".into(),
            &[1],
            &[Some(vec![1])],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );

        assert!(matches!(
            response,
            BackendMessage::ErrorResponse { ref fields }
                if fields[1] == (b'C', "22P03".to_string())
        ));
        assert!(s.portal("p").is_none());
    }

    #[test]
    fn bind_rejects_parameter_format_count_mismatch() {
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users WHERE id = $1", vec![23]);

        let response = s.on_bind(
            "p".into(),
            "st".into(),
            &[0, 1],
            &[Some(b"7".to_vec())],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );

        assert!(matches!(
            response,
            BackendMessage::ErrorResponse { ref fields }
                if fields[1] == (b'C', "08P01".to_string())
        ));
        assert!(s.portal("p").is_none());
    }

    #[test]
    fn close_removes_statement_and_portal() {
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users", vec![]);
        s.on_bind(
            "p".into(),
            "st".into(),
            &[],
            &[],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        assert!(matches!(
            s.on_close(b'P', "p"),
            BackendMessage::CloseComplete
        ));
        assert!(s.portal("p").is_none());
        assert!(matches!(
            s.on_close(b'S', "st"),
            BackendMessage::CloseComplete
        ));
        assert!(s.statement("st").is_none());
    }

    /// A running query for a portal, over a table far larger than the channel.
    async fn running_query() -> crate::result_stream::ResultStream {
        use ferrosa_sql::{Column, ColumnType, InMemoryTable, MapCatalog, RelSchema, Row};
        let schema = RelSchema::new(vec![Column::new("id", ColumnType::Int)]);
        let rows = (0..1_000)
            .map(|i| Row::new(vec![SqlValue::Int(i)]))
            .collect();
        let catalog = MapCatalog::new().with_table(
            "public",
            "t",
            std::sync::Arc::new(InMemoryTable::new(schema, rows)),
        );
        let Ok(Statement::Select(select)) = ferrosa_sql::parse_statement("SELECT id FROM t") else {
            panic!("fixture query must parse to a SELECT");
        };
        crate::result_stream::open_stream(
            *select,
            catalog,
            crate::storage_provider::ScanFailure::default(),
            "public".to_string(),
            Vec::new(),
        )
        .await
        .expect("query starts")
    }

    /// Suspend a running query on portal `name`, admitted under `portals`.
    async fn suspend(s: &mut Session, portals: &Arc<SuspendedPortals>, name: &str, now: Instant) {
        let slot = s.admit_suspension(portals).expect("under the limits");
        s.park(name.into(), running_query().await, slot, now);
    }

    fn error_code(message: &BackendMessage) -> String {
        match message {
            BackendMessage::ErrorResponse { fields } => fields[1].1.clone(),
            other => panic!("expected ErrorResponse, got {other:?}"),
        }
    }

    /// `DEALLOCATE <name>` drops exactly that prepared statement; a missing name
    /// is 26000 (never a silent success) and does NOT set the skip-until-Sync
    /// flag — the statement arrives on the simple-query path, where no Sync
    /// follows to clear it.
    #[test]
    fn deallocate_drops_the_named_statement_only() {
        let mut s = Session::new(test_auth());
        s.on_parse("prep_1".into(), "SELECT id FROM users", vec![]);
        s.on_parse("prep_2".into(), "SELECT id FROM users", vec![]);

        assert!(matches!(
            s.on_deallocate(Some("prep_1")),
            BackendMessage::CommandComplete { ref tag } if tag == "DEALLOCATE"
        ));
        assert!(s.statement("prep_1").is_none());
        assert!(
            s.statement("prep_2").is_some(),
            "deallocating one statement must leave the others alone"
        );

        let missing = s.on_deallocate(Some("prep_missing"));
        assert_eq!(error_code(&missing), "26000");
        assert_eq!(
            match &missing {
                BackendMessage::ErrorResponse { fields } => fields[2].1.clone(),
                other => panic!("expected ErrorResponse, got {other:?}"),
            },
            "prepared statement \"prep_missing\" does not exist"
        );
        assert!(
            !s.is_error_pending(),
            "the simple-query path has no Sync to clear the skip flag"
        );
        assert!(s.statement("prep_2").is_some());
    }

    /// `DEALLOCATE ALL` empties the registry and answers PostgreSQL's tag.
    #[test]
    fn deallocate_all_clears_every_statement() {
        let mut s = Session::new(test_auth());
        s.on_parse("prep_1".into(), "SELECT id FROM users", vec![]);
        s.on_parse("prep_2".into(), "SELECT id FROM users", vec![]);
        assert!(matches!(
            s.on_deallocate(None),
            BackendMessage::CommandComplete { ref tag } if tag == "DEALLOCATE ALL"
        ));
        assert!(s.statement("prep_1").is_none() && s.statement("prep_2").is_none());
        // A second ALL on an empty registry still succeeds, as in PostgreSQL.
        assert!(matches!(
            s.on_deallocate(None),
            BackendMessage::CommandComplete { ref tag } if tag == "DEALLOCATE ALL"
        ));
    }

    /// `Close` on a portal releases its suspended query and its node slot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_releases_a_suspended_portals_query() {
        let portals = Arc::new(SuspendedPortals::default());
        let mut s = Session::new(test_auth());
        suspend(&mut s, &portals, "p", Instant::now()).await;
        assert_eq!(s.suspended_portals(), 1);
        assert_eq!(portals.suspended(), 1);
        s.on_close(b'P', "p");
        assert_eq!(s.suspended_portals(), 0);
        assert_eq!(portals.suspended(), 0, "the node slot came back");
        assert!(s.take_run("p").is_none());
    }

    /// The (limit+1)th suspended portal on a connection is refused with
    /// 53000; closing one frees a place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_connection_limit_refuses_one_more_suspended_portal() {
        let portals = Arc::new(SuspendedPortals::new(crate::PortalLimits {
            per_connection: 2,
            per_node: 100,
            idle_timeout: Duration::from_secs(60),
        }));
        let mut s = Session::new(test_auth());
        suspend(&mut s, &portals, "a", Instant::now()).await;
        suspend(&mut s, &portals, "b", Instant::now()).await;
        let refusal = s
            .admit_suspension(&portals)
            .expect_err("a third is refused");
        assert_eq!(error_code(&refusal), "53000");
        s.on_close(b'P', "a");
        suspend(&mut s, &portals, "c", Instant::now()).await;
        assert_eq!(s.suspended_portals(), 2);
    }

    /// A portal left suspended past the idle timeout is closed: its query and
    /// node slot are freed, and a later `Execute` finds an error, not a fresh
    /// run of the query. One touched more recently survives.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_idle_suspended_portal_expires_and_answers_an_error() {
        let timeout = Duration::from_secs(60);
        let portals = Arc::new(SuspendedPortals::default());
        let mut s = Session::new(test_auth());
        let start = Instant::now();
        suspend(&mut s, &portals, "old", start).await;
        suspend(&mut s, &portals, "new", start + Duration::from_secs(30)).await;
        assert_eq!(s.next_expiry(timeout), Some(start + timeout));

        assert_eq!(
            s.expire_idle(start + timeout - Duration::from_millis(1), timeout),
            0
        );
        assert_eq!(s.expire_idle(start + timeout, timeout), 1);
        assert_eq!(s.suspended_portals(), 1);
        assert_eq!(
            portals.suspended(),
            1,
            "the expired portal's slot came back"
        );
        match s.take_run("old") {
            Some(PortalRun::Closed(error)) => assert_eq!(error_code(&error), "57014"),
            _ => panic!("an expired portal must answer an error"),
        }
        assert_eq!(
            s.next_expiry(timeout),
            Some(start + Duration::from_secs(30) + timeout)
        );
    }

    /// Rebinding a portal name replaces it, and its suspended query with it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rebind_releases_a_suspended_portals_query() {
        let portals = Arc::new(SuspendedPortals::default());
        let mut s = Session::new(test_auth());
        s.on_parse("st".into(), "SELECT id FROM users", vec![]);
        s.on_bind(
            "p".into(),
            "st".into(),
            &[],
            &[],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        suspend(&mut s, &portals, "p", Instant::now()).await;
        s.on_bind(
            "p".into(),
            "st".into(),
            &[],
            &[],
            vec![],
            &crate::jsonb_wire::test_limits(),
        );
        assert_eq!(s.suspended_portals(), 0);
        assert_eq!(portals.suspended(), 0, "the node slot came back");
    }

    /// Outside a transaction block `Sync` ends the unit of work and releases
    /// suspended portals; inside one they survive until closed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sync_releases_suspended_portals_only_outside_a_transaction() {
        let portals = Arc::new(SuspendedPortals::default());
        let mut s = Session::new(test_auth());
        suspend(&mut s, &portals, "p", Instant::now()).await;
        s.begin_txn(None, crate::mvcc::MvccManager::default().snapshot());
        s.on_sync();
        assert_eq!(s.suspended_portals(), 1, "a transaction keeps its portals");
        s.end_txn();
        s.on_sync();
        assert_eq!(
            s.suspended_portals(),
            0,
            "Sync outside a block releases them"
        );
    }

    #[test]
    fn sync_clears_error_pending() {
        let mut s = Session::new(test_auth());
        s.on_parse("bad".into(), "SELCT x", vec![]);
        assert!(s.is_error_pending());
        s.on_sync();
        assert!(!s.is_error_pending());
    }

    #[test]
    fn describe_statement_rows_nodata_when_empty() {
        assert!(matches!(
            describe_statement_rows(&[]),
            BackendMessage::NoData
        ));
        let cols = vec![ferrosa_sql::Column::new("id", ferrosa_sql::ColumnType::Int)];
        assert!(matches!(
            describe_statement_rows(&cols),
            BackendMessage::RowDescription { .. }
        ));
    }

    #[test]
    fn transaction_state_machine() {
        let mut s = Session::new(test_auth());
        // Starts idle.
        assert_eq!(s.txn_status(), TransactionStatus::Idle);
        assert!(!s.in_txn() && !s.in_failed_txn());

        // BEGIN -> in transaction.
        s.begin_txn(None, crate::mvcc::MvccManager::default().snapshot());
        assert_eq!(s.txn_status(), TransactionStatus::InTransaction);
        assert!(s.in_txn());

        // An error inside the txn aborts it (T -> E).
        s.mark_txn_failed();
        assert_eq!(s.txn_status(), TransactionStatus::Failed);
        assert!(s.in_failed_txn() && !s.in_txn());

        // ROLLBACK/COMMIT clears it back to idle.
        s.end_txn();
        assert_eq!(s.txn_status(), TransactionStatus::Idle);

        // mark_txn_failed is a no-op outside a transaction.
        s.mark_txn_failed();
        assert_eq!(s.txn_status(), TransactionStatus::Idle);

        // BEGIN while already in a transaction stays in-transaction.
        s.begin_txn(
            Some(ferrosa_sql::IsolationLevel::Serializable),
            crate::mvcc::MvccManager::default().snapshot(),
        );
        s.begin_txn(None, crate::mvcc::MvccManager::default().snapshot());
        assert_eq!(s.txn_status(), TransactionStatus::InTransaction);
        assert_eq!(
            s.txn_isolation(),
            Some(ferrosa_sql::IsolationLevel::Serializable)
        );
    }
}

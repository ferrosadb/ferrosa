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

//! Module: Connection-independent, txn-id-keyed CQL transaction registry.
//!
//! Replaces the per-connection `Arc<Mutex<CqlTransaction>>` (connection.rs) with a
//! server-side map keyed by an opaque 128-bit transaction id. The id rides the CQL
//! surface (`BEGIN TRANSACTION` returns it as a result row; `... IN TRANSACTION
//! <id>` on DML), so BEGIN/UPDATE/COMMIT are no longer pinned to one TCP
//! connection — deleting the connection-affinity desync bug class (the ~24%
//! `:info` in the Elle list-append cert: "COMMIT outside of a transaction" /
//! "nested transactions" from statements landing on different tasks).
//!
//! Correctness: an entry records its authenticated owner (a statement on a
//! non-owned id FAILS LOUD — FMEA F1 hijack); the registry count is bounded (F2
//! OOM) and fails loud at capacity; every open transaction carries an absolute
//! deadline, enforced both lazily (on the next stage/commit) and actively (by the
//! background reaper via [`TransactionRegistry::reap_expired`], constraint 8 /
//! A1b, default 10s). Time is injected (`now: Instant`) so the deadline logic is
//! deterministically testable with no wall-clock dependence.
//!
//! Last revised: 2026-09-26
//! Last changed: Added startup overrides with error logging and full-default fallback.

use std::collections::HashMap;
use std::env;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use uuid::Uuid;

use crate::error::CqlError;
use crate::session::CqlTransaction;
use ferrosa_storage::accord::TransactionWrite;

/// Server-wide (per-node) shared registry handle. `parking_lot::Mutex` (not the
/// async mutex) is deliberate: every registry operation is synchronous — `commit`
/// takes the owned [`CqlTransaction`] OUT via [`TransactionRegistry::take_for_commit`]
/// and drives the async Accord commit WITHOUT holding this lock, so one node's
/// transactions never serialize on the registry lock across an await.
pub type SharedTransactionRegistry = Arc<Mutex<TransactionRegistry>>;

/// How often the background reaper sweeps for past-deadline transactions (A1b).
/// Short relative to the 10 s default timeout so an abandoned transaction is
/// reclaimed within ~one interval of its deadline.
pub const REAPER_SWEEP_INTERVAL: Duration = Duration::from_secs(1);

/// Default open-transaction timeout (constraint 8 / A1b). A transaction idle past
/// this budget is aborted by the reaper without any client statement — which also
/// bounds MVCC version retention to ~one window in later phases.
pub const DEFAULT_OPEN_TIMEOUT: Duration = Duration::from_secs(10);

/// Hard cluster maximum a `BEGIN ... USING TIMEOUT` override may request. An
/// override above this FAILS LOUD rather than being silently clamped.
pub const MAX_OPEN_TIMEOUT: Duration = Duration::from_secs(600);

/// Maximum concurrent open transactions the registry will hold (F2 OOM bound,
/// Power-of-10 Rule 3: every server-side dynamic collection has a hard cap). A
/// `BEGIN` past this FAILS LOUD.
pub const DEFAULT_MAX_ENTRIES: usize = 10_000;

/// Environment variable names for the CQL transaction registry bounds.
pub const MAX_OPEN_TRANSACTIONS_ENV: &str = "FERROSA_CQL_TRANSACTION_MAX_OPEN";
pub const MAX_TRANSACTION_STATEMENTS_ENV: &str = "FERROSA_CQL_TRANSACTION_MAX_STATEMENTS";
pub const DEFAULT_OPEN_TIMEOUT_MS_ENV: &str = "FERROSA_CQL_TRANSACTION_DEFAULT_TIMEOUT_MS";
pub const MAX_OPEN_TIMEOUT_MS_ENV: &str = "FERROSA_CQL_TRANSACTION_MAX_TIMEOUT_MS";
pub const REAPER_SWEEP_INTERVAL_MS_ENV: &str = "FERROSA_CQL_TRANSACTION_REAPER_INTERVAL_MS";

/// Validated runtime settings for the connection-independent CQL transaction
/// registry. Values default to the established limits and may be overridden by
/// the environment without rebuilding the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionRegistryConfig {
    max_entries: usize,
    max_transaction_statements: usize,
    default_timeout: Duration,
    max_timeout: Duration,
    reaper_sweep_interval: Duration,
}

/// Invalid transaction registry settings discovered while parsing overrides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransactionRegistryConfigError(String);

impl fmt::Display for TransactionRegistryConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for TransactionRegistryConfigError {}

impl Default for TransactionRegistryConfig {
    fn default() -> Self {
        Self {
            max_entries: DEFAULT_MAX_ENTRIES,
            max_transaction_statements: crate::session::DEFAULT_MAX_TXN_STATEMENTS,
            default_timeout: DEFAULT_OPEN_TIMEOUT,
            max_timeout: MAX_OPEN_TIMEOUT,
            reaper_sweep_interval: REAPER_SWEEP_INTERVAL,
        }
    }
}

impl TransactionRegistryConfig {
    /// Parse optional environment values. This pure entry point keeps tests
    /// deterministic; production uses [`Self::from_env`].
    pub fn from_overrides(
        max_entries: Option<&str>,
        max_transaction_statements: Option<&str>,
        default_timeout_ms: Option<&str>,
        max_timeout_ms: Option<&str>,
        reaper_sweep_interval_ms: Option<&str>,
    ) -> Result<Self, TransactionRegistryConfigError> {
        let defaults = Self::default();
        let max_entries =
            parse_positive_usize(MAX_OPEN_TRANSACTIONS_ENV, max_entries, defaults.max_entries)?;
        let max_transaction_statements = parse_positive_usize(
            MAX_TRANSACTION_STATEMENTS_ENV,
            max_transaction_statements,
            defaults.max_transaction_statements,
        )?;
        let default_timeout = parse_positive_duration(
            DEFAULT_OPEN_TIMEOUT_MS_ENV,
            default_timeout_ms,
            defaults.default_timeout,
        )?;
        let max_timeout = parse_positive_duration(
            MAX_OPEN_TIMEOUT_MS_ENV,
            max_timeout_ms,
            defaults.max_timeout,
        )?;
        let reaper_sweep_interval = parse_positive_duration(
            REAPER_SWEEP_INTERVAL_MS_ENV,
            reaper_sweep_interval_ms,
            defaults.reaper_sweep_interval,
        )?;

        if default_timeout > max_timeout {
            return Err(TransactionRegistryConfigError(format!(
                "{DEFAULT_OPEN_TIMEOUT_MS_ENV} ({}) must not exceed {MAX_OPEN_TIMEOUT_MS_ENV} ({})",
                default_timeout.as_millis(),
                max_timeout.as_millis()
            )));
        }

        Ok(Self {
            max_entries,
            max_transaction_statements,
            default_timeout,
            max_timeout,
            reaper_sweep_interval,
        })
    }

    /// Load registry bounds from environment variables. If any supplied value
    /// is malformed or inconsistent, log the error and use the full defaults.
    pub fn from_env() -> Self {
        fn read(name: &str) -> Result<Option<String>, TransactionRegistryConfigError> {
            match env::var(name) {
                Ok(value) => Ok(Some(value)),
                Err(env::VarError::NotPresent) => Ok(None),
                Err(error) => Err(TransactionRegistryConfigError(format!(
                    "could not read {name}: {error}"
                ))),
            }
        }

        let config = (|| {
            let max_entries = read(MAX_OPEN_TRANSACTIONS_ENV)?;
            let max_transaction_statements = read(MAX_TRANSACTION_STATEMENTS_ENV)?;
            let default_timeout_ms = read(DEFAULT_OPEN_TIMEOUT_MS_ENV)?;
            let max_timeout_ms = read(MAX_OPEN_TIMEOUT_MS_ENV)?;
            let reaper_sweep_interval_ms = read(REAPER_SWEEP_INTERVAL_MS_ENV)?;
            Self::from_overrides(
                max_entries.as_deref(),
                max_transaction_statements.as_deref(),
                default_timeout_ms.as_deref(),
                max_timeout_ms.as_deref(),
                reaper_sweep_interval_ms.as_deref(),
            )
        })();
        match config {
            Ok(config) => config,
            Err(error) => {
                tracing::error!(%error, "invalid CQL transaction registry configuration; using defaults");
                Self::default()
            }
        }
    }
}

fn parse_positive_usize(
    name: &str,
    value: Option<&str>,
    default: usize,
) -> Result<usize, TransactionRegistryConfigError> {
    let Some(value) = value else {
        return Ok(default);
    };
    let parsed = value.parse::<usize>().map_err(|error| {
        TransactionRegistryConfigError(format!("invalid {name} value {value:?}: {error}"))
    })?;
    if parsed == 0 {
        return Err(TransactionRegistryConfigError(format!(
            "{name} must be greater than zero"
        )));
    }
    Ok(parsed)
}

fn parse_positive_duration(
    name: &str,
    value: Option<&str>,
    default: Duration,
) -> Result<Duration, TransactionRegistryConfigError> {
    let Some(value) = value else {
        return Ok(default);
    };
    let millis = value.parse::<u64>().map_err(|error| {
        TransactionRegistryConfigError(format!("invalid {name} value {value:?}: {error}"))
    })?;
    if millis == 0 {
        return Err(TransactionRegistryConfigError(format!(
            "{name} must be greater than zero"
        )));
    }
    Ok(Duration::from_millis(millis))
}

/// Bounded retries when minting a fresh id, so id generation cannot loop forever
/// on the (astronomically unreachable) event of a 128-bit collision.
const ID_MINT_ATTEMPTS: usize = 8;

/// An opaque 128-bit CQL transaction id. Rendered/parsed as canonical UUID text so
/// it rides a standard CQL string on the wire (stock Cassandra drivers unmodified)
/// and is unguessable (FMEA F1) with negligible collision odds (F9).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct CqlTxnId(Uuid);

impl CqlTxnId {
    /// Mint a fresh random (v4) transaction id.
    pub fn generate() -> Self {
        Self(Uuid::new_v4())
    }

    /// Parse an id from its canonical UUID text (the `<id>` in `IN TRANSACTION
    /// <id>`). FAILS LOUD on malformed text so a client typo cannot alias an id.
    pub fn parse(text: &str) -> Result<Self, CqlError> {
        Uuid::parse_str(text.trim())
            .map(Self)
            .map_err(|_| CqlError::Invalid(format!("malformed transaction id: {text:?}")))
    }
}

impl std::fmt::Display for CqlTxnId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// One open transaction's server-side state: its staging buffer plus the metadata
/// needed to authorize and expire it. In-RAM metadata only (Phase A stages the
/// write-set in the `CqlTransaction` buffer; the NVMe temp-table staging store
/// lands in Phase D).
struct TransactionEntry {
    /// The real staging buffer + commit machine (reused unchanged from session.rs).
    txn: CqlTransaction,
    /// Authenticated principal that opened this transaction (F1 auth scope).
    owner: String,
    /// Absolute abort deadline; `now >= deadline` means expired.
    deadline: Instant,
    /// The timeout budget this transaction was opened with (for the timeout error).
    timeout: Duration,
}

/// Connection-independent transaction registry: `txn-id -> TransactionEntry`.
///
/// Lifecycle: [`begin`](Self::begin) -> [`stage`](Self::stage)* ->
/// [`take_for_commit`](Self::take_for_commit) | [`abort`](Self::abort). The
/// background reaper calls [`reap_expired`](Self::reap_expired) to actively evict
/// transactions past their deadline.
pub struct TransactionRegistry {
    entries: HashMap<CqlTxnId, TransactionEntry>,
    max_entries: usize,
    max_transaction_statements: usize,
    default_timeout: Duration,
    max_timeout: Duration,
    reaper_sweep_interval: Duration,
    /// Standalone commit history; see [`Self::local_commit_state`].
    local_commit: Arc<ferrosa_cluster::accord::local_commit::LocalCommitState>,
}

/// The node's standalone commit history, keeping marks for as long as the
/// longest transaction this registry admits may stay open (ADR-025). A mark
/// older than that can concern no live transaction: the reaper ended it.
fn local_commit_history(
    max_timeout: Duration,
) -> Arc<ferrosa_cluster::accord::local_commit::LocalCommitState> {
    Arc::new(ferrosa_cluster::accord::local_commit::LocalCommitState::new(0, max_timeout))
}

impl Default for TransactionRegistry {
    fn default() -> Self {
        Self::with_config(TransactionRegistryConfig::default())
    }
}

impl TransactionRegistry {
    /// Construct a registry with explicit bounds. Prefer [`Default`] for the
    /// production defaults (10 000 entries, 10 s default / 600 s max timeout).
    pub fn new(max_entries: usize, default_timeout: Duration, max_timeout: Duration) -> Self {
        Self {
            entries: HashMap::new(),
            max_entries,
            max_transaction_statements: crate::session::DEFAULT_MAX_TXN_STATEMENTS,
            default_timeout,
            max_timeout,
            reaper_sweep_interval: REAPER_SWEEP_INTERVAL,
            local_commit: local_commit_history(max_timeout),
        }
    }

    /// Construct a registry with validated runtime settings.
    pub fn with_config(config: TransactionRegistryConfig) -> Self {
        Self {
            entries: HashMap::new(),
            max_entries: config.max_entries,
            max_transaction_statements: config.max_transaction_statements,
            default_timeout: config.default_timeout,
            max_timeout: config.max_timeout,
            reaper_sweep_interval: config.reaper_sweep_interval,
            local_commit: local_commit_history(config.max_timeout),
        }
    }

    /// This node's ONE standalone commit history (ADR-025). The registry is
    /// already the node-wide home of CQL transaction state, so every standalone
    /// COMMIT on this node validates against the same marks.
    pub fn local_commit_state(
        &self,
    ) -> Arc<ferrosa_cluster::accord::local_commit::LocalCommitState> {
        Arc::clone(&self.local_commit)
    }

    /// Build a shared (Arc + Mutex) registry with the production defaults —
    /// convenience for front-end wiring so callers need not name `parking_lot`.
    pub fn shared_default() -> SharedTransactionRegistry {
        Arc::new(Mutex::new(Self::default()))
    }

    /// Build a shared registry from values loaded at server startup.
    pub fn shared_with_config(config: TransactionRegistryConfig) -> SharedTransactionRegistry {
        Arc::new(Mutex::new(Self::with_config(config)))
    }

    fn reaper_sweep_interval(&self) -> Duration {
        self.reaper_sweep_interval
    }

    /// Number of currently open transactions.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` when no transactions are open.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// `true` if `id` names a currently open transaction (inspection/tests).
    pub fn contains(&self, id: CqlTxnId) -> bool {
        self.entries.contains_key(&id)
    }

    /// The registry's default open-transaction timeout (for a `BEGIN` without an
    /// explicit `USING TIMEOUT`).
    pub fn default_timeout(&self) -> Duration {
        self.default_timeout
    }

    /// `BEGIN [TRANSACTION] [USING TIMEOUT <ms>]`: open a transaction owned by
    /// `owner`, deadlined at `now + timeout`, and return its fresh id.
    ///
    /// FAILS LOUD when the registry is at capacity (F2) or when `timeout_override`
    /// exceeds the hard cluster max (never silently clamp — silent degradation is
    /// a bug). `timeout_override = None` uses the configured default.
    pub fn begin(
        &mut self,
        owner: &str,
        now: Instant,
        timeout_override: Option<Duration>,
    ) -> Result<CqlTxnId, CqlError> {
        if self.entries.len() >= self.max_entries {
            return Err(CqlError::Overloaded(format!(
                "transaction registry at capacity ({} open); retry after in-flight \
                 transactions commit or time out",
                self.max_entries
            )));
        }
        let timeout = self.resolve_timeout(timeout_override)?;
        let id = self.fresh_id()?;
        let mut txn = CqlTransaction::with_write_limit(self.max_transaction_statements);
        // A registry entry only ever holds an OPEN transaction; opening a fresh
        // machine cannot fail (assertion — Power-of-10 Rule 5).
        txn.begin()
            .expect("a fresh CqlTransaction always opens on begin()");
        self.entries.insert(
            id,
            TransactionEntry {
                txn,
                owner: owner.to_string(),
                deadline: now + timeout,
                timeout,
            },
        );
        Ok(id)
    }

    /// Record the snapshot an owned, open transaction's reads are taken at.
    ///
    /// # Errors
    /// FAILS LOUD on an unknown id, or one owned by a different connection (F1).
    pub fn take_snapshot(
        &mut self,
        id: CqlTxnId,
        owner: &str,
        snapshot: ferrosa_common::accord::Timestamp,
        origin: crate::session::SnapshotOrigin,
    ) -> Result<(), CqlError> {
        let entry = self
            .entries
            .get_mut(&id)
            .ok_or_else(|| CqlError::Invalid(format!("unknown transaction {id}")))?;
        if entry.owner != owner {
            return Err(CqlError::Invalid(format!(
                "transaction {id} belongs to another connection"
            )));
        }
        entry.txn.take_snapshot(snapshot, origin);
        Ok(())
    }

    /// The snapshot an owned transaction took at BEGIN, and the history it
    /// belongs to. `None` for an unknown id, another owner, or no snapshot.
    pub fn snapshot_of(
        &self,
        id: CqlTxnId,
        owner: &str,
    ) -> Option<(
        ferrosa_common::accord::Timestamp,
        crate::session::SnapshotOrigin,
    )> {
        let entry = self.entries.get(&id).filter(|entry| entry.owner == owner)?;
        Some((entry.txn.snapshot()?, entry.txn.snapshot_origin()?))
    }

    /// Stage one DML write under an owned, open, not-yet-expired transaction.
    ///
    /// FAILS LOUD on unknown id, wrong owner (F1), or an elapsed deadline (the
    /// entry is evicted and nothing is staged — never persist past the budget).
    pub fn stage(
        &mut self,
        id: CqlTxnId,
        owner: &str,
        now: Instant,
        write: TransactionWrite,
    ) -> Result<(), CqlError> {
        self.authorize(id, owner, now)?;
        // `authorize` proved the entry is present and left it in place on success.
        let entry = self
            .entries
            .get_mut(&id)
            .expect("entry present after a successful authorize");
        entry.txn.stage(write)
    }

    /// The timestamp the next statement of an owned, open, not-yet-expired
    /// transaction writes at (see [`CqlTransaction::claim_write_timestamp`]).
    /// FAILS LOUD exactly like [`Self::stage`].
    pub fn claim_write_timestamp(
        &mut self,
        id: CqlTxnId,
        owner: &str,
        now: Instant,
        now_micros: i64,
    ) -> Result<i64, CqlError> {
        self.authorize(id, owner, now)?;
        let entry = self
            .entries
            .get_mut(&id)
            .expect("entry present after a successful authorize");
        Ok(entry.txn.claim_write_timestamp(now_micros))
    }

    /// Poison an owned, open transaction after a statement failed inside it, so the
    /// next `COMMIT` fails loud rather than committing a partial write-set. Unknown
    /// or unowned ids are ignored (best-effort marking; the failing statement has
    /// already surfaced its own error).
    pub fn poison(&mut self, id: CqlTxnId, owner: &str) {
        if let Some(entry) = self.entries.get_mut(&id) {
            if entry.owner == owner {
                entry.txn.poison();
            }
        }
    }

    /// `COMMIT TRANSACTION <id>`: remove the entry and return its owned staging
    /// machine so the caller can drive the (async) Accord commit WITHOUT holding
    /// the registry lock across the await (avoids serializing every transaction on
    /// one node). FAILS LOUD on unknown id, wrong owner (F1), or elapsed deadline.
    pub fn take_for_commit(
        &mut self,
        id: CqlTxnId,
        owner: &str,
        now: Instant,
    ) -> Result<CqlTransaction, CqlError> {
        self.authorize(id, owner, now)?;
        let entry = self
            .entries
            .remove(&id)
            .expect("entry present after a successful authorize");
        Ok(entry.txn)
    }

    /// Verify `id` is an owned, open, not-yet-expired transaction WITHOUT staging
    /// anything — used to scope a `SELECT ... IN TRANSACTION <id>` (Phase A reads
    /// committed state; MVCC snapshot isolation lands in Phase D). An expired entry
    /// is evicted and surfaced as a timeout, exactly like a stage/commit.
    pub fn ensure_active(
        &mut self,
        id: CqlTxnId,
        owner: &str,
        now: Instant,
    ) -> Result<(), CqlError> {
        self.authorize(id, owner, now)
    }

    /// Record that the transaction read something whose key set cannot be
    /// expressed (a scan, `ALLOW FILTERING`, a system table). Refused at COMMIT
    /// only when the transaction also wrote.
    pub fn mark_unvalidated_read(&mut self, id: CqlTxnId, owner: &str) {
        if let Some(entry) = self.entries.get_mut(&id) {
            if entry.owner == owner {
                entry.txn.mark_unvalidated_read();
            }
        }
    }

    /// Stage one `SELECT` read under an owned, open, not-yet-expired
    /// transaction, so `COMMIT` can validate that the row it read is unchanged.
    ///
    /// This is the missing half of `t_362e2e8b`: the CQL front end read rows
    /// inside a block without recording them, so the committer's refusal never
    /// fired and a concurrent write was lost silently. FAILS LOUD on an unknown
    /// id, a wrong owner, or an elapsed deadline, exactly like [`Self::stage`],
    /// and POISONS the transaction if the read cannot be buffered.
    pub fn stage_read(
        &mut self,
        id: CqlTxnId,
        owner: &str,
        now: Instant,
        read: ferrosa_storage::accord::TransactionRead,
    ) -> Result<(), CqlError> {
        self.authorize(id, owner, now)?;
        let entry = self
            .entries
            .get_mut(&id)
            .expect("entry present after a successful authorize");
        entry.txn.stage_read(read)
    }

    /// `ROLLBACK TRANSACTION <id>`: drop an owned transaction, discarding its
    /// buffer. No deadline check — rollback of an expired transaction is still a
    /// clean no-op abort. FAILS LOUD on unknown id or wrong owner (F1).
    pub fn abort(&mut self, id: CqlTxnId, owner: &str) -> Result<(), CqlError> {
        match self.entries.get(&id) {
            None => Err(Self::unknown(id)),
            Some(entry) if entry.owner != owner => Err(Self::forbidden(id)),
            Some(_) => {
                self.entries.remove(&id);
                Ok(())
            }
        }
    }

    /// Actively evict every transaction whose deadline has elapsed (the reaper
    /// sweep, A1b). Returns the ids that were aborted so the caller can log/meter
    /// them. Live transactions are untouched.
    pub fn reap_expired(&mut self, now: Instant) -> Vec<CqlTxnId> {
        let expired: Vec<CqlTxnId> = self
            .entries
            .iter()
            .filter(|(_, e)| now >= e.deadline)
            .map(|(id, _)| *id)
            .collect();
        for id in &expired {
            self.entries.remove(id);
        }
        expired
    }

    /// Authorize an operation on `id` by `owner` at `now`: the id must exist, be
    /// owned by `owner` (F1), and not be past its deadline. An expired entry is
    /// EVICTED here and surfaced as a timeout — the single shared enforcement point
    /// for `stage`/`take_for_commit`.
    fn authorize(&mut self, id: CqlTxnId, owner: &str, now: Instant) -> Result<(), CqlError> {
        let entry = match self.entries.get(&id) {
            None => return Err(Self::unknown(id)),
            Some(e) => e,
        };
        if entry.owner != owner {
            return Err(Self::forbidden(id));
        }
        if now >= entry.deadline {
            let elapsed = now.duration_since(entry.deadline) + entry.timeout;
            let timeout_ms = entry.timeout.as_millis() as u64;
            let elapsed_ms = elapsed.as_millis() as u64;
            self.entries.remove(&id);
            return Err(CqlError::from(
                crate::error::CqlErrorKind::TransactionTimeout {
                    timeout_ms,
                    elapsed_ms,
                },
            ));
        }
        Ok(())
    }

    /// Resolve the effective timeout for a new transaction: an override (bounded by
    /// the hard cluster max — an override above it FAILS LOUD rather than being
    /// silently clamped) or the configured default.
    fn resolve_timeout(&self, timeout_override: Option<Duration>) -> Result<Duration, CqlError> {
        match timeout_override {
            Some(t) if t > self.max_timeout => Err(CqlError::Invalid(format!(
                "requested transaction timeout {}ms exceeds the cluster maximum {}ms",
                t.as_millis(),
                self.max_timeout.as_millis()
            ))),
            Some(t) => Ok(t),
            None => Ok(self.default_timeout),
        }
    }

    /// Mint a fresh id not already in use. Bounded retries (Power-of-10 Rule 2);
    /// exhausting them FAILS LOUD rather than looping forever.
    fn fresh_id(&self) -> Result<CqlTxnId, CqlError> {
        for _ in 0..ID_MINT_ATTEMPTS {
            let id = CqlTxnId::generate();
            if !self.entries.contains_key(&id) {
                return Ok(id);
            }
        }
        Err(CqlError::ServerError(
            "could not mint a unique transaction id".to_string(),
        ))
    }

    fn unknown(id: CqlTxnId) -> CqlError {
        CqlError::Invalid(format!(
            "unknown transaction {id} (already committed, rolled back, or timed out)"
        ))
    }

    fn forbidden(id: CqlTxnId) -> CqlError {
        CqlError::Unauthorized(format!("transaction {id} is owned by another principal"))
    }
}

/// Spawn the background open-transaction reaper (A1b). Every
/// [`REAPER_SWEEP_INTERVAL`] it actively aborts and evicts every transaction past
/// its deadline, so an abandoned transaction is reclaimed without any client
/// statement (bounding both RAM — F2 — and, in later phases, MVCC version
/// retention). The sweep decision ([`TransactionRegistry::reap_expired`]) is a
/// pure, unit-tested function; this loop only clocks it. Runs for the lifetime of
/// the node.
pub fn spawn_transaction_reaper(
    registry: SharedTransactionRegistry,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let sweep_interval = registry.lock().reaper_sweep_interval();
        let mut ticker = tokio::time::interval(sweep_interval);
        loop {
            ticker.tick().await;
            let reaped = registry.lock().reap_expired(Instant::now());
            if !reaped.is_empty() {
                tracing::warn!(
                    count = reaped.len(),
                    "reaped past-deadline transaction(s) (open-transaction timeout)"
                );
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tw(key: &[u8]) -> TransactionWrite {
        TransactionWrite {
            keyspace: "ks".to_string(),
            key: key.to_vec(),
            mutation: b"m".to_vec(),
        }
    }

    fn registry() -> TransactionRegistry {
        TransactionRegistry::default()
    }

    #[test]
    fn begin_returns_a_fresh_open_id() {
        let mut reg = registry();
        let now = Instant::now();
        let id = reg.begin("alice", now, None).unwrap();
        assert!(
            reg.contains(id),
            "the returned id names an open transaction"
        );
        assert_eq!(reg.len(), 1);
    }

    #[test]
    fn two_begins_yield_distinct_ids() {
        let mut reg = registry();
        let now = Instant::now();
        let a = reg.begin("alice", now, None).unwrap();
        let b = reg.begin("alice", now, None).unwrap();
        assert_ne!(a, b, "each BEGIN mints a distinct id (F9 uniqueness)");
        assert_eq!(reg.len(), 2);
    }

    #[test]
    fn stage_buffers_writes_on_an_owned_open_id() {
        let mut reg = registry();
        let now = Instant::now();
        let id = reg.begin("alice", now, None).unwrap();
        reg.stage(id, "alice", now, tw(b"a")).unwrap();
        reg.stage(id, "alice", now, tw(b"b")).unwrap();
        // Draining for commit yields the buffered write-set in order.
        let txn = reg.take_for_commit(id, "alice", now).unwrap();
        assert_eq!(txn.staged_len(), 2);
    }

    #[test]
    fn operations_on_an_unknown_id_fail_loud() {
        let mut reg = registry();
        let now = Instant::now();
        let ghost = CqlTxnId::generate();
        assert!(reg.stage(ghost, "alice", now, tw(b"a")).is_err());
        assert!(reg.take_for_commit(ghost, "alice", now).is_err());
        assert!(reg.abort(ghost, "alice").is_err());
    }

    #[test]
    fn a_second_principal_is_rejected_f1_hijack() {
        let mut reg = registry();
        let now = Instant::now();
        let id = reg.begin("alice", now, None).unwrap();

        let staged = reg.stage(id, "mallory", now, tw(b"a"));
        assert!(matches!(
            staged.as_ref().map_err(CqlError::kind),
            Err(crate::error::CqlErrorKind::Unauthorized(_))
        ));
        let committed = reg.take_for_commit(id, "mallory", now);
        assert!(matches!(
            committed.as_ref().map_err(CqlError::kind),
            Err(crate::error::CqlErrorKind::Unauthorized(_))
        ));
        assert!(matches!(
            reg.abort(id, "mallory").map_err(CqlError::into_kind),
            Err(crate::error::CqlErrorKind::Unauthorized(_))
        ));

        // Alice's transaction is untouched by Mallory's rejected attempts.
        assert!(reg.contains(id));
        reg.abort(id, "alice").unwrap();
    }

    #[test]
    fn take_for_commit_removes_the_entry() {
        let mut reg = registry();
        let now = Instant::now();
        let id = reg.begin("alice", now, None).unwrap();
        let _txn = reg.take_for_commit(id, "alice", now).unwrap();
        assert!(!reg.contains(id), "committing removes the entry");
        assert_eq!(reg.len(), 0);
    }

    #[test]
    fn abort_removes_the_entry() {
        let mut reg = registry();
        let now = Instant::now();
        let id = reg.begin("alice", now, None).unwrap();
        reg.abort(id, "alice").unwrap();
        assert!(!reg.contains(id));
    }

    #[test]
    fn begin_past_capacity_fails_loud_f2() {
        let mut reg = TransactionRegistry::new(2, DEFAULT_OPEN_TIMEOUT, MAX_OPEN_TIMEOUT);
        let now = Instant::now();
        reg.begin("alice", now, None).unwrap();
        reg.begin("alice", now, None).unwrap();
        let over = reg.begin("alice", now, None);
        assert!(
            matches!(
                over.as_ref().map_err(CqlError::kind),
                Err(crate::error::CqlErrorKind::Overloaded(_))
            ),
            "a BEGIN past the registry cap must fail loud (F2 OOM bound)"
        );
    }

    #[test]
    fn timeout_override_above_max_is_rejected() {
        let mut reg = registry();
        let now = Instant::now();
        let over = reg.begin(
            "alice",
            now,
            Some(MAX_OPEN_TIMEOUT + Duration::from_secs(1)),
        );
        assert!(
            matches!(
                over.as_ref().map_err(CqlError::kind),
                Err(crate::error::CqlErrorKind::Invalid(_))
            ),
            "an override above the hard max fails loud (never silently clamp)"
        );
    }

    #[test]
    fn timeout_override_within_max_is_honored() {
        let mut reg = registry();
        let base = Instant::now();
        // A 5s override: at base+4s it is still live, at base+6s it is expired.
        let id = reg
            .begin("alice", base, Some(Duration::from_secs(5)))
            .unwrap();
        reg.stage(id, "alice", base + Duration::from_secs(4), tw(b"a"))
            .unwrap();
        let expired = reg.stage(id, "alice", base + Duration::from_secs(6), tw(b"b"));
        assert!(matches!(
            expired.as_ref().map_err(CqlError::kind),
            Err(crate::error::CqlErrorKind::TransactionTimeout { .. })
        ));
    }

    #[test]
    fn reap_expired_evicts_past_deadline_and_keeps_live_a1b() {
        let mut reg = TransactionRegistry::new(
            DEFAULT_MAX_ENTRIES,
            Duration::from_secs(10),
            MAX_OPEN_TIMEOUT,
        );
        let base = Instant::now();
        let short = reg
            .begin("alice", base, Some(Duration::from_secs(1)))
            .unwrap();
        let long = reg
            .begin("alice", base, Some(Duration::from_secs(60)))
            .unwrap();

        // Sweep at base+2s: the 1s transaction is past deadline, the 60s is live.
        let reaped = reg.reap_expired(base + Duration::from_secs(2));
        assert_eq!(
            reaped,
            vec![short],
            "only the expired transaction is reaped"
        );
        assert!(!reg.contains(short));
        assert!(
            reg.contains(long),
            "the live transaction survives the sweep"
        );
    }

    #[test]
    fn lazy_timeout_evicts_on_operation_of_an_expired_id() {
        let mut reg = registry();
        let base = Instant::now();
        let id = reg
            .begin("alice", base, Some(Duration::from_secs(1)))
            .unwrap();
        // No reaper ran; a stage past the deadline must itself fail loud + evict.
        let staged = reg.stage(id, "alice", base + Duration::from_secs(2), tw(b"a"));
        assert!(matches!(
            staged.as_ref().map_err(CqlError::kind),
            Err(crate::error::CqlErrorKind::TransactionTimeout { .. })
        ));
        assert!(!reg.contains(id), "the expired entry is evicted on access");
    }

    #[test]
    fn id_round_trips_through_text() {
        let id = CqlTxnId::generate();
        let text = id.to_string();
        let parsed = CqlTxnId::parse(&text).unwrap();
        assert_eq!(id, parsed, "an id survives Display -> parse round trip");
        assert!(CqlTxnId::parse("not-a-uuid").is_err());
    }

    #[test]
    fn transaction_registry_config_defaults_preserve_existing_bounds() {
        let config =
            TransactionRegistryConfig::from_overrides(None, None, None, None, None).unwrap();

        assert_eq!(config.max_entries, DEFAULT_MAX_ENTRIES);
        assert_eq!(
            config.max_transaction_statements,
            crate::session::DEFAULT_MAX_TXN_STATEMENTS
        );
        assert_eq!(config.default_timeout, DEFAULT_OPEN_TIMEOUT);
        assert_eq!(config.max_timeout, MAX_OPEN_TIMEOUT);
        assert_eq!(config.reaper_sweep_interval, REAPER_SWEEP_INTERVAL);
    }

    /// ADR-025: the standalone commit history keeps marks for exactly the
    /// CONFIGURED maximum transaction lifetime, not a duplicated constant, on
    /// both construction paths.
    #[tokio::test]
    async fn local_commit_history_retains_marks_for_the_configured_max_timeout() {
        let config = TransactionRegistryConfig::from_overrides(
            None,
            None,
            Some("20000"),
            Some("90000"),
            None,
        )
        .unwrap();
        let configured = TransactionRegistry::with_config(config);
        assert_eq!(
            configured.local_commit_state().retention().await,
            Duration::from_millis(90_000)
        );
        let explicit = TransactionRegistry::new(4, DEFAULT_OPEN_TIMEOUT, Duration::from_secs(42));
        assert_eq!(
            explicit.local_commit_state().retention().await,
            Duration::from_secs(42)
        );
        assert_eq!(
            TransactionRegistry::default()
                .local_commit_state()
                .retention()
                .await,
            MAX_OPEN_TIMEOUT
        );
    }

    #[test]
    fn transaction_registry_config_accepts_runtime_overrides() {
        let config = TransactionRegistryConfig::from_overrides(
            Some("2500"),
            Some("200"),
            Some("20000"),
            Some("90000"),
            Some("250"),
        )
        .unwrap();

        assert_eq!(config.max_entries, 2500);
        assert_eq!(config.max_transaction_statements, 200);
        assert_eq!(config.default_timeout, Duration::from_secs(20));
        assert_eq!(config.max_timeout, Duration::from_secs(90));
        assert_eq!(config.reaper_sweep_interval, Duration::from_millis(250));

        let mut registry = TransactionRegistry::with_config(config);
        assert_eq!(registry.default_timeout(), Duration::from_secs(20));
        assert!(registry
            .begin("alice", Instant::now(), Some(Duration::from_secs(90)))
            .is_ok());
        assert!(registry
            .begin(
                "alice",
                Instant::now(),
                Some(Duration::from_secs(90) + Duration::from_millis(1)),
            )
            .is_err());

        let mut capped = TransactionRegistry::with_config(
            TransactionRegistryConfig::from_overrides(Some("1"), None, None, None, None).unwrap(),
        );
        let now = Instant::now();
        capped.begin("alice", now, None).unwrap();
        assert!(matches!(
            capped
                .begin("alice", now, None)
                .map_err(CqlError::into_kind),
            Err(crate::error::CqlErrorKind::Overloaded(_))
        ));

        let mut write_limited = TransactionRegistry::with_config(
            TransactionRegistryConfig::from_overrides(None, Some("2"), None, None, None).unwrap(),
        );
        let id = write_limited.begin("alice", now, None).unwrap();
        write_limited.stage(id, "alice", now, tw(b"a")).unwrap();
        write_limited.stage(id, "alice", now, tw(b"b")).unwrap();
        assert!(write_limited.stage(id, "alice", now, tw(b"c")).is_err());
    }

    #[test]
    fn transaction_registry_config_rejects_invalid_bounds() {
        for (max_entries, max_statements, default_timeout_ms, max_timeout_ms, reaper_ms) in [
            (Some("0"), None, None, None, None),
            (None, Some("0"), None, None, None),
            (None, None, Some("0"), None, None),
            (None, None, None, Some("0"), None),
            (None, None, None, None, Some("0")),
            (None, None, Some("10001"), Some("10000"), None),
            (Some("nope"), None, None, None, None),
        ] {
            assert!(
                TransactionRegistryConfig::from_overrides(
                    max_entries,
                    max_statements,
                    default_timeout_ms,
                    max_timeout_ms,
                    reaper_ms,
                )
                .is_err(),
                "invalid transaction registry settings must fail loudly"
            );
        }
    }
}

#[cfg(test)]
mod read_set_tests {
    //! `t_362e2e8b`: the front end must stage what an in-transaction SELECT
    //! read, so COMMIT can validate it, and must refuse a read it cannot
    //! validate rather than commit a lost update.

    use super::*;
    use std::time::Instant;

    fn registry() -> TransactionRegistry {
        TransactionRegistry::default()
    }

    #[test]
    fn a_staged_read_reaches_the_transactions_read_set() {
        let mut r = registry();
        let now = Instant::now();
        let id = r.begin("owner", now, None).unwrap();
        r.stage_read(
            id,
            "owner",
            now,
            ferrosa_storage::accord::TransactionRead {
                keyspace: "ks".into(),
                table: "t".into(),
                key: b"a".to_vec(),
            },
        )
        .unwrap();
        let txn = r.take_for_commit(id, "owner", now).unwrap();
        assert_eq!(
            txn.staged_reads_len(),
            1,
            "the read is on the transaction, so COMMIT can validate it"
        );
    }

    #[test]
    fn staging_a_read_for_another_owner_is_refused() {
        let mut r = registry();
        let now = Instant::now();
        let id = r.begin("owner", now, None).unwrap();
        let refused = r.stage_read(
            id,
            "someone-else",
            now,
            ferrosa_storage::accord::TransactionRead {
                keyspace: "ks".into(),
                table: "t".into(),
                key: b"a".to_vec(),
            },
        );
        assert!(
            refused.is_err(),
            "a read staged by a non-owner must fail loud"
        );
    }
}

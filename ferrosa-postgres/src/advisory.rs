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

//! Session-level advisory locks: `pg_advisory_lock`, `pg_try_advisory_lock`,
//! `pg_advisory_unlock` (`specs/lean4/Ferrosa/Sql/AdvisoryLock.lean`).
//!
//! One [`AdvisoryHub`] per node holds `key → (owner session, count)`. Each connection
//! owns an [`AdvisorySession`]; its holds are re-entrant (a key taken n times needs n
//! unlocks) and its `Drop` releases every key it still holds, so a disconnect frees its
//! locks exactly as PostgreSQL does.
//!
//! A blocking `lock` waits for the key, and refuses with `40P01` instead of waiting when
//! the wait would close a cycle in the wait-for graph (PostgreSQL's deadlock detector
//! does the same for advisory locks). A session may hold a bounded number of distinct
//! keys (`53200` beyond), PostgreSQL's "out of shared memory" for its bounded lock
//! table. The bound is the operator's setting [`LOCKS_PER_SESSION_ENV`]
//! (`FERROSA_PG_ADVISORY_LOCKS_PER_SESSION`, default [`DEFAULT_LOCKS_PER_SESSION`]),
//! as PostgreSQL's is `max_locks_per_transaction`.
//!
//! Scope: one node. Sessions on different nodes would not exclude each other, so a
//! cluster node refuses `pg_advisory_lock`/`pg_try_advisory_lock` with `0A000` (as it
//! refuses `LISTEN`) rather than hand out a lock that excludes only locally;
//! `pg_advisory_unlock` there holds nothing and answers `false`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Notify;

/// The setting naming how many distinct keys one session may hold at once.
pub const LOCKS_PER_SESSION_ENV: &str = "FERROSA_PG_ADVISORY_LOCKS_PER_SESSION";

/// Distinct keys one session may hold at once when [`LOCKS_PER_SESSION_ENV`] is unset.
pub const DEFAULT_LOCKS_PER_SESSION: usize = 4096;

/// Resolve [`LOCKS_PER_SESSION_ENV`] from its raw value: unset or blank is
/// [`DEFAULT_LOCKS_PER_SESSION`], a positive whole number is itself, and anything else
/// is an `Err` naming the value (never a silent fallback to the default).
pub fn locks_per_session_from(value: Option<&str>) -> Result<usize, String> {
    let raw = match value {
        None => return Ok(DEFAULT_LOCKS_PER_SESSION),
        Some(raw) if raw.trim().is_empty() => return Ok(DEFAULT_LOCKS_PER_SESSION),
        Some(raw) => raw,
    };
    // Parsed as i64 (whose parser the crate already uses) and range-checked, so a
    // negative count is named as such rather than as a parse failure.
    match raw.trim().parse::<i64>() {
        Ok(n) if n > 0 => Ok(n as usize),
        _ => Err(format!(
            "{LOCKS_PER_SESSION_ENV}={raw:?} must be a positive whole number of advisory locks"
        )),
    }
}

/// Why an advisory call was refused, with its SQLSTATE.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdvisoryError {
    /// `40P01`: waiting would deadlock (the holder is, transitively, waiting for us).
    Deadlock { key: i64 },
    /// `53200`: the session holds too many distinct keys (`limit` is the configured
    /// bound), or one key too many times.
    TooManyLocks { limit: usize },
    /// `58000`: the cluster lock store could not be reached.
    Unavailable(String),
    /// `57P01`: this node fenced (it lost contact with the cluster lock store long
    /// enough that another node may take its keys); the session's locks are gone.
    Fenced,
}

impl AdvisoryError {
    pub fn sqlstate(&self) -> &'static str {
        match self {
            AdvisoryError::Deadlock { .. } => "40P01",
            AdvisoryError::TooManyLocks { .. } => "53200",
            AdvisoryError::Unavailable(_) => "58000",
            AdvisoryError::Fenced => "57P01",
        }
    }

    pub fn message(&self) -> String {
        match self {
            AdvisoryError::Deadlock { key } => {
                format!("deadlock detected waiting for advisory lock {key}")
            }
            AdvisoryError::TooManyLocks { limit } => format!(
                "out of shared memory: a session may hold at most {limit} advisory locks \
                 ({LOCKS_PER_SESSION_ENV})"
            ),
            AdvisoryError::Unavailable(why) => {
                format!("advisory lock unavailable: {why}")
            }
            AdvisoryError::Fenced => "terminating connection: this node lost contact with \
                 the cluster advisory lock table, so its advisory locks were released"
                .to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Hold {
    owner: u64,
    count: u32,
}

#[derive(Default)]
struct Table {
    holds: HashMap<i64, Hold>,
    /// Which key each blocked session is waiting for (the wait-for graph's edges).
    waiting: HashMap<u64, i64>,
}

/// The node's advisory lock table, shared by every PostgreSQL session on it.
pub struct AdvisoryHub {
    table: Mutex<Table>,
    freed: Notify,
    next_session: AtomicU64,
    /// Distinct keys one session may hold at once.
    limit: usize,
}

/// A hub with [`DEFAULT_LOCKS_PER_SESSION`].
impl Default for AdvisoryHub {
    fn default() -> Self {
        Self::with_limit(DEFAULT_LOCKS_PER_SESSION)
    }
}

impl AdvisoryHub {
    /// A hub whose sessions may each hold `limit` distinct keys.
    pub fn with_limit(limit: usize) -> Self {
        Self {
            table: Mutex::new(Table::default()),
            freed: Notify::new(),
            next_session: AtomicU64::new(0),
            limit,
        }
    }

    /// Distinct keys one session may hold at once.
    pub fn limit(&self) -> usize {
        self.limit
    }

    /// A handle for one connection. Dropping it releases everything it holds.
    pub fn session(self: &Arc<Self>) -> AdvisorySession {
        AdvisorySession {
            hub: Arc::clone(self),
            id: self.next_session.fetch_add(1, Ordering::Relaxed),
        }
    }

    fn table(&self) -> MutexGuard<'_, Table> {
        // Every mutation below leaves the table consistent before it can panic, so a
        // poisoned guard still holds a valid table; refusing it would wedge every
        // session's lock calls on the node.
        match self.table.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                tracing::error!("advisory lock table was poisoned; recovering it");
                poisoned.into_inner()
            }
        }
    }
}

/// One connection's view of the hub.
pub struct AdvisorySession {
    hub: Arc<AdvisoryHub>,
    id: u64,
}

/// What a try against the table found.
enum Attempt {
    Taken,
    HeldBy(u64),
}

impl AdvisorySession {
    /// `pg_try_advisory_lock(key)`: `true` and the key taken (again), or `false` and
    /// nothing changed.
    pub fn try_lock(&mut self, key: i64) -> Result<bool, AdvisoryError> {
        let mut table = self.hub.table();
        Ok(matches!(self.attempt(&mut table, key)?, Attempt::Taken))
    }

    /// `pg_advisory_lock(key)`: wait until the key is free or ours, then take it.
    pub async fn lock(&mut self, key: i64) -> Result<(), AdvisoryError> {
        loop {
            // Register for the wake-up before looking, so a release between the look
            // and the wait is not missed.
            let freed = self.hub.freed.notified();
            tokio::pin!(freed);
            freed.as_mut().enable();
            {
                let mut table = self.hub.table();
                match self.attempt(&mut table, key)? {
                    Attempt::Taken => {
                        table.waiting.remove(&self.id);
                        return Ok(());
                    }
                    Attempt::HeldBy(holder) => {
                        if closes_cycle(&table, holder, self.id) {
                            table.waiting.remove(&self.id);
                            return Err(AdvisoryError::Deadlock { key });
                        }
                        table.waiting.insert(self.id, key);
                    }
                }
            }
            freed.await;
        }
    }

    /// `pg_advisory_unlock(key)`: release one hold; `false` if this session holds none.
    pub fn unlock(&mut self, key: i64) -> bool {
        let mut table = self.hub.table();
        let Some(hold) = table.holds.get_mut(&key) else {
            return false;
        };
        if hold.owner != self.id {
            return false;
        }
        if hold.count > 1 {
            hold.count -= 1;
            return true;
        }
        table.holds.remove(&key);
        drop(table);
        self.hub.freed.notify_waiters();
        true
    }

    fn attempt(&self, table: &mut Table, key: i64) -> Result<Attempt, AdvisoryError> {
        if let Some(hold) = table.holds.get_mut(&key) {
            if hold.owner != self.id {
                return Ok(Attempt::HeldBy(hold.owner));
            }
            hold.count = hold
                .count
                .checked_add(1)
                .ok_or(AdvisoryError::TooManyLocks {
                    limit: self.hub.limit,
                })?;
            return Ok(Attempt::Taken);
        }
        let mine = table.holds.values().filter(|h| h.owner == self.id).count();
        if mine >= self.hub.limit {
            return Err(AdvisoryError::TooManyLocks {
                limit: self.hub.limit,
            });
        }
        table.holds.insert(
            key,
            Hold {
                owner: self.id,
                count: 1,
            },
        );
        Ok(Attempt::Taken)
    }
}

/// Whether `waiter` waiting for a key held by `holder` closes a wait-for cycle: follow
/// holder → the key it waits for → that key's holder, until the chain ends or returns
/// to `waiter`. Each session waits for at most one key, so the walk is bounded by the
/// number of waiting sessions.
fn closes_cycle(table: &Table, holder: u64, waiter: u64) -> bool {
    let mut current = holder;
    for _ in 0..=table.waiting.len() {
        if current == waiter {
            return true;
        }
        let Some(key) = table.waiting.get(&current) else {
            return false;
        };
        let Some(next) = table.holds.get(key) else {
            return false;
        };
        current = next.owner;
    }
    false
}

impl Drop for AdvisorySession {
    fn drop(&mut self) {
        let mut table = self.hub.table();
        let before = table.holds.len();
        table.holds.retain(|_, hold| hold.owner != self.id);
        table.waiting.remove(&self.id);
        let released = before != table.holds.len();
        drop(table);
        if released {
            self.hub.freed.notify_waiters();
        }
    }
}

// ---- the front end: one advisory call as wire messages ---------------------------

use crate::messages::{BackendMessage, FieldDescription};
use crate::query::error_response;
use crate::server::QueryContext;
use ferrosa_sql::{AdvisoryCall, AdvisoryKey, AdvisoryOp, Value as SqlValue};

/// PostgreSQL's `bool` and `void` type OIDs (`pg_type`).
const BOOL_OID: i32 = 16;
const VOID_OID: i32 = 2278;
/// `int8`, the key's type.
const INT8_OID: i32 = 20;

/// The parameter OIDs a prepared call advertises: `int8` for its `$N` unless the client
/// declared one.
pub(crate) fn param_oids(call: &AdvisoryCall, declared: &[i32]) -> Vec<i32> {
    match call.key {
        AdvisoryKey::Literal(_) => Vec::new(),
        AdvisoryKey::Param(n) => (0..n)
            .map(|i| match declared.get(i) {
                Some(&oid) if oid != 0 => oid,
                _ => INT8_OID,
            })
            .collect(),
    }
}

/// The one result column, named and typed as PostgreSQL does: `void` for
/// `pg_advisory_lock`, `bool` for the try and the unlock.
pub(crate) fn describe(call: &AdvisoryCall, result_formats: &[i16]) -> BackendMessage {
    let (default_name, type_oid, type_size) = match call.op {
        AdvisoryOp::Lock => ("pg_advisory_lock", VOID_OID, 4),
        AdvisoryOp::TryLock => ("pg_try_advisory_lock", BOOL_OID, 1),
        AdvisoryOp::Unlock => ("pg_advisory_unlock", BOOL_OID, 1),
    };
    BackendMessage::RowDescription {
        fields: vec![FieldDescription {
            name: call
                .alias
                .clone()
                .unwrap_or_else(|| default_name.to_string()),
            type_oid,
            type_size,
            format_code: result_format(result_formats),
        }],
    }
}

fn result_format(result_formats: &[i16]) -> i16 {
    result_formats.first().copied().unwrap_or(0)
}

/// Run one call. `params` are the bound values (empty on the simple path); the
/// simple path also sends the `RowDescription` (`with_description`).
pub(crate) async fn execute(
    ctx: &QueryContext,
    session: &mut crate::extended::Session,
    call: &AdvisoryCall,
    params: &[SqlValue],
    result_formats: &[i16],
    with_description: bool,
) -> Vec<BackendMessage> {
    if session.in_failed_txn() {
        return vec![error_response(
            "25P02",
            "current transaction is aborted, commands ignored until end of transaction block",
        )];
    }
    let key = match resolve_key(call.key, params) {
        Ok(key) => key,
        Err(error) => return vec![error],
    };
    let cluster = ctx.accord.committer().is_some();
    if cluster {
        if let Some(locks) = &ctx.procedural.cluster_advisory {
            let value = match key {
                None => None,
                Some(key) => match run_cluster(session, locks, call.op, key).await {
                    Ok(outcome) => Some(encode(outcome, result_format(result_formats) == 1)),
                    Err(error) => return vec![error_response(error.sqlstate(), &error.message())],
                },
            };
            return rows(call, result_formats, with_description, value);
        }
        if call.op != AdvisoryOp::Unlock {
            return vec![error_response(
                "0A000",
                "advisory locks are not supported on this cluster node: no cluster-wide lock \
                 table is configured, and a per-node table would not exclude sessions on \
                 other nodes",
            )];
        }
    }
    let binary = result_format(result_formats) == 1;
    let value = match key {
        // The functions are strict: a NULL key takes nothing and returns NULL.
        None => None,
        Some(key) => {
            let handle = session.advisory(&ctx.procedural.advisory);
            match run(handle, call.op, key).await {
                Ok(outcome) => Some(encode(outcome, binary)),
                Err(error) => return vec![error_response(error.sqlstate(), &error.message())],
            }
        }
    };
    rows(call, result_formats, with_description, value)
}

/// The one-row result of a call.
fn rows(
    call: &AdvisoryCall,
    result_formats: &[i16],
    with_description: bool,
    value: Option<Vec<u8>>,
) -> Vec<BackendMessage> {
    let mut msgs = Vec::with_capacity(3);
    if with_description {
        msgs.push(describe(call, result_formats));
    }
    msgs.push(BackendMessage::DataRow {
        columns: vec![value],
    });
    msgs.push(BackendMessage::CommandComplete {
        tag: "SELECT 1".to_string(),
    });
    msgs
}

/// Run one call against the cluster-wide table.
async fn run_cluster(
    session: &mut crate::extended::Session,
    locks: &crate::advisory_cluster::ClusterLocks,
    op: AdvisoryOp,
    key: i64,
) -> Result<Outcome, AdvisoryError> {
    let slot = session.cluster_advisory_mut();
    if slot.is_none() {
        *slot = Some(locks.session().await?);
    }
    let Some(handle) = slot.as_mut() else {
        return Err(AdvisoryError::Unavailable("no cluster session".into()));
    };
    match op {
        AdvisoryOp::Lock => handle.lock(key).await.map(|()| Outcome::Void),
        AdvisoryOp::TryLock => handle.try_lock(key).await.map(Outcome::Bool),
        AdvisoryOp::Unlock => {
            let released = handle.unlock(key).await?;
            if !released {
                tracing::warn!(
                    key,
                    "pg_advisory_unlock: this session does not hold the lock"
                );
            }
            Ok(Outcome::Bool(released))
        }
    }
}

/// What a call returned: `void` (the blocking lock) or a boolean.
enum Outcome {
    Void,
    Bool(bool),
}

async fn run(
    handle: &mut AdvisorySession,
    op: AdvisoryOp,
    key: i64,
) -> Result<Outcome, AdvisoryError> {
    match op {
        AdvisoryOp::Lock => handle.lock(key).await.map(|()| Outcome::Void),
        AdvisoryOp::TryLock => handle.try_lock(key).map(Outcome::Bool),
        AdvisoryOp::Unlock => {
            let released = handle.unlock(key);
            if !released {
                // PostgreSQL also sends a WARNING here; this front end has no notice
                // channel, so it is logged instead.
                tracing::warn!(
                    key,
                    "pg_advisory_unlock: this session does not hold the lock"
                );
            }
            Ok(Outcome::Bool(released))
        }
    }
}

fn encode(outcome: Outcome, binary: bool) -> Vec<u8> {
    match (outcome, binary) {
        // `void` sends no bytes in either format.
        (Outcome::Void, _) => Vec::new(),
        (Outcome::Bool(b), true) => vec![u8::from(b)],
        (Outcome::Bool(true), false) => b"t".to_vec(),
        (Outcome::Bool(false), false) => b"f".to_vec(),
    }
}

/// The key as `i64`, or `None` for SQL NULL. A bound value of another type is refused.
fn resolve_key(key: AdvisoryKey, params: &[SqlValue]) -> Result<Option<i64>, BackendMessage> {
    match key {
        AdvisoryKey::Literal(k) => Ok(Some(k)),
        AdvisoryKey::Param(n) => match params.get(n.wrapping_sub(1)) {
            Some(SqlValue::Int(k)) => Ok(Some(*k)),
            Some(SqlValue::Null) => Ok(None),
            Some(other) => Err(error_response(
                "42804",
                &format!("advisory lock key ${n} must be a bigint, got {other:?}"),
            )),
            None => Err(error_response(
                "08P01",
                &format!("advisory lock key ${n} was not bound"),
            )),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn hub() -> Arc<AdvisoryHub> {
        Arc::new(AdvisoryHub::default())
    }

    #[test]
    fn a_free_key_is_taken_and_then_excludes_another_session() {
        let hub = hub();
        let (mut a, mut b) = (hub.session(), hub.session());
        assert_eq!(a.try_lock(7), Ok(true));
        assert_eq!(b.try_lock(7), Ok(false));
        assert_eq!(b.try_lock(8), Ok(true), "a different key is independent");
    }

    #[test]
    fn a_key_taken_twice_needs_two_unlocks() {
        let hub = hub();
        let (mut a, mut b) = (hub.session(), hub.session());
        assert_eq!(a.try_lock(1), Ok(true));
        assert_eq!(a.try_lock(1), Ok(true), "re-entrant");
        assert!(a.unlock(1));
        assert_eq!(b.try_lock(1), Ok(false), "one hold remains");
        assert!(a.unlock(1));
        assert_eq!(b.try_lock(1), Ok(true));
    }

    #[test]
    fn unlocking_a_key_not_held_is_false_and_frees_nothing() {
        let hub = hub();
        let (mut a, mut b) = (hub.session(), hub.session());
        assert!(!a.unlock(3), "never taken");
        assert_eq!(a.try_lock(3), Ok(true));
        assert!(!b.unlock(3), "held by someone else");
        assert_eq!(
            b.try_lock(3),
            Ok(false),
            "b's unlock must not have freed a's hold"
        );
    }

    #[test]
    fn dropping_a_session_releases_every_key_it_holds() {
        let hub = hub();
        let mut a = hub.session();
        let mut b = hub.session();
        assert_eq!(a.try_lock(1), Ok(true));
        assert_eq!(a.try_lock(1), Ok(true));
        assert_eq!(a.try_lock(2), Ok(true));
        drop(a);
        assert_eq!(b.try_lock(1), Ok(true));
        assert_eq!(b.try_lock(2), Ok(true));
    }

    #[tokio::test]
    async fn a_blocking_lock_waits_for_the_holder_to_release() {
        let hub = hub();
        let mut a = hub.session();
        assert_eq!(a.try_lock(5), Ok(true));
        let mut b = hub.session();
        let waiter = tokio::spawn(async move {
            b.lock(5).await?;
            Ok::<_, AdvisoryError>(b)
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "b must wait while a holds the key");
        assert!(a.unlock(5));
        let mut b = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("b was not woken by the release")
            .expect("waiter task panicked")
            .expect("b's lock failed");
        assert_eq!(a.try_lock(5), Ok(false), "b now holds it");
        assert!(b.unlock(5));
    }

    #[tokio::test]
    async fn a_wait_that_would_deadlock_is_refused_with_40p01() {
        let hub = hub();
        let mut a = hub.session();
        let mut b = hub.session();
        assert_eq!(a.try_lock(1), Ok(true));
        assert_eq!(b.try_lock(2), Ok(true));
        let waiter = tokio::spawn(async move {
            let r = a.lock(2).await;
            (a, r)
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiter.is_finished(), "a waits for b's key");
        let err = b
            .lock(1)
            .await
            .expect_err("b waiting for a's key closes a cycle");
        assert_eq!(err.sqlstate(), "40P01");
        drop(b);
        let (_a, r) = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("a was not woken when b disconnected")
            .expect("waiter task panicked");
        assert_eq!(r, Ok(()), "a gets key 2 once b is gone");
    }

    #[test]
    fn a_session_is_capped_at_the_default_limit() {
        let hub = hub();
        let mut a = hub.session();
        for key in 0..DEFAULT_LOCKS_PER_SESSION as i64 {
            assert_eq!(a.try_lock(key), Ok(true));
        }
        let err = a
            .try_lock(DEFAULT_LOCKS_PER_SESSION as i64)
            .expect_err("one key past the limit");
        assert_eq!(err.sqlstate(), "53200");
        assert_eq!(
            a.try_lock(0),
            Ok(true),
            "re-taking a held key is not a new key"
        );
    }

    #[test]
    fn a_configured_limit_replaces_the_default() {
        let hub = Arc::new(AdvisoryHub::with_limit(2));
        let mut a = hub.session();
        assert_eq!(a.try_lock(1), Ok(true));
        assert_eq!(a.try_lock(2), Ok(true));
        let err = a.try_lock(3).expect_err("a third key is past a limit of 2");
        assert_eq!(err, AdvisoryError::TooManyLocks { limit: 2 });
        assert!(
            err.message().contains("at most 2 advisory locks"),
            "{}",
            err.message()
        );
        let mut b = hub.session();
        assert_eq!(b.try_lock(3), Ok(true), "the limit is per session");
    }

    #[test]
    fn the_limit_setting_defaults_when_unset_or_blank() {
        assert_eq!(locks_per_session_from(None), Ok(DEFAULT_LOCKS_PER_SESSION));
        assert_eq!(
            locks_per_session_from(Some("  ")),
            Ok(DEFAULT_LOCKS_PER_SESSION)
        );
        assert_eq!(locks_per_session_from(Some(" 64 ")), Ok(64));
    }

    #[test]
    fn the_limit_setting_refuses_anything_but_a_positive_count() {
        for bad in ["0", "-1", "lots", "1.5"] {
            let err = locks_per_session_from(Some(bad)).expect_err(bad);
            assert!(err.contains(LOCKS_PER_SESSION_ENV), "{err}");
        }
    }
}

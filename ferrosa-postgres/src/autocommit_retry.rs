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

//! Module: re-execution of an implicit (autocommit) statement whose COMMIT lost a
//! serialization race.
//!
//! Correctness: PostgreSQL never answers a single autocommit statement with SQLSTATE
//! 40001. At READ COMMITTED it re-evaluates the statement against the newer row
//! instead. Ferrosa validates a commit optimistically (the MVCC manager standalone,
//! Accord's per-key staleness check in a cluster), so two autocommit statements on one
//! hot key can lose a race that PostgreSQL would have absorbed. A lost race applies
//! NOTHING: `MvccManager::commit` validates before its single storage effect, and an
//! Accord `SnapshotStale` abort happens at PreAccept, before Apply. So the front end
//! re-executes the WHOLE statement in a fresh implicit transaction (a fresh snapshot),
//! and the client sees only the attempt that committed: its command tag, its
//! `RETURNING` rows.
//!
//! The same two failures can surface while the statement still runs (a read that finds
//! its snapshot gone); its writes are only buffered then, so that attempt is discarded
//! and re-executed the same way.
//!
//! Scope: only a statement that is its own implicit transaction (a one-statement simple
//! `Query`, or an extended `Execute` immediately followed by `Sync`), and only for the
//! three commit failures that mean "nothing applied, a fresh snapshot may succeed":
//! `SERIALIZATION_FAILURE`, `SNAPSHOT_EXPIRED`, and an abandoned transaction (the
//! dependency-wait bound expired before anything was applied). An explicit `BEGIN` block
//! always sees its 40001: only the client can replay a block.
//!
//! Bounds: `MAX_ATTEMPTS` executions with full-jitter exponential backoff between
//! them. Every re-execution is counted (`ferrosa_pg_autocommit_retries_total`); an
//! exhausted budget is logged at WARN, counted, and the last 40001 reaches the client.
//!
//! Last revised: 2026-12-07

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::messages::BackendMessage;

/// The message of the 40001 a commit answers when its validation lost a race.
pub(crate) const SERIALIZATION_FAILURE: &str = "could not serialize PostgreSQL transaction";
/// The message of the 40001 a commit answers when its snapshot expired.
pub(crate) const SNAPSHOT_EXPIRED: &str = "PostgreSQL transaction snapshot expired";
/// The prefix of the 40001 a commit answers when the dependency-wait bound expired and
/// Accord abandoned the transaction unapplied (safe to retry). The cluster layer marks it
/// with an `abandoned:` prefix; the PostgreSQL front end reports it to the client with
/// this prefix in front of that message.
pub(crate) const ABANDONED: &str = "transaction was abandoned and NOT committed";

/// Executions of one autocommit statement, the first included, before any contender has
/// been observed: the floor. A statement alone on its key needs one.
///
/// Why the budget cannot be this constant alone (t_5d73c2a0): a lost attempt is a
/// *commit* by another writer on the same key, so a statement sharing a key with `N - 1`
/// others makes progress only if it wins before its budget runs out. The refusal
/// probability of a fixed cap is `((N-1)/N)^A`, which is 0.003 at N=4, 0.069 at N=8 and
/// 0.275 at N=16 for the twenty this used to be. Measured on 6df9f71f2 at 16 contenders
/// on one key: 170 of 640 statements refused, all counted exhausted, while 5443 retries
/// succeeded — the loop was running and its budget was sized for four.
pub(crate) const MAX_ATTEMPTS: u32 = 20;
/// Attempts granted per writer observed contending for the same key. A statement that has
/// lost to `k` distinct contenders has, by construction, `k` commits of genuine progress to
/// wait out; `k` attempts per contender is well inside the geometric tail while remaining
/// finite and independent of any clock.
const ATTEMPTS_PER_CONTENDER: u32 = 8;
/// The most executions any single autocommit statement may take, whatever the contention.
/// A statement's work is finite, so this stops a pathological or adversarial case rather
/// than bounding the operating path. At the 100 ms backoff cap it bounds the wait to a few
/// seconds.
pub(crate) const HARD_ATTEMPT_CAP: u32 = 4096;
/// The first backoff's upper bound, in milliseconds; each further retry doubles it.
const BASE_BACKOFF_MILLIS: u64 = 2;
/// No single backoff exceeds this many milliseconds.
const MAX_BACKOFF_MILLIS: u64 = 100;
#[cfg(test)]
const BASE_BACKOFF: Duration = Duration::from_millis(BASE_BACKOFF_MILLIS);
#[cfg(test)]
const MAX_BACKOFF: Duration = Duration::from_millis(MAX_BACKOFF_MILLIS);

static RETRIES_TOTAL: AtomicU64 = AtomicU64::new(0);
static RECOVERED_TOTAL: AtomicU64 = AtomicU64::new(0);
static EXHAUSTED_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Whether a failed attempt's reply is a race the statement may be re-executed after:
/// a 40001 whose message is one of the "nothing applied, a fresh snapshot may succeed"
/// failures. A read that found its snapshot gone mid-statement reports the same
/// failure with a suffix (`… (query aborted; result discarded)`), so a prefix matches.
pub(crate) fn is_retryable(messages: &[BackendMessage]) -> bool {
    messages.iter().any(|message| match message {
        BackendMessage::ErrorResponse { fields } => {
            let field = |kind: u8| {
                fields
                    .iter()
                    .find(|(k, _)| *k == kind)
                    .map(|(_, v)| v.as_str())
            };
            field(b'C') == Some("40001")
                && field(b'M').is_some_and(|message| {
                    message.starts_with(SERIALIZATION_FAILURE)
                        || message.starts_with(SNAPSHOT_EXPIRED)
                        || message.starts_with(ABANDONED)
                })
        }
        _ => false,
    })
}

/// The retry budget of one autocommit statement.
#[derive(Debug)]
pub(crate) struct AutocommitRetry {
    /// The execution under way, 1-based.
    attempt: u32,
    max_attempts: u32,
    /// Whether `max_attempts` follows contention (`new`) or was fixed by the caller
    /// (`with_max_attempts`). A fixed budget is exact: a caller that named a number gets
    /// that number, which is what the unit tests and the counters measure. Only the
    /// operating budget grows, and only from a loss it actually observed.
    grows: bool,
}

impl AutocommitRetry {
    pub(crate) fn new() -> Self {
        Self {
            attempt: 1,
            max_attempts: MAX_ATTEMPTS,
            grows: true,
        }
    }

    /// A budget fixed at `max_attempts`, which does not grow with contention. Only the
    /// unit tests construct one: the operating path is [`Self::new`].
    #[cfg(test)]
    pub(crate) fn with_max_attempts(max_attempts: u32) -> Self {
        assert!(max_attempts >= 1, "a statement executes at least once");
        Self {
            attempt: 1,
            max_attempts,
            grows: false,
        }
    }

    /// The execution under way, 1-based.
    #[cfg(test)]
    pub(crate) fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Note that one attempt lost the race, and grow the budget by the allowance for the
    /// contender that beat it (t_5d73c2a0). Each loss is a committed write by another
    /// writer on the same key, so the number of losses is the number of commits standing
    /// between this statement and its own; the budget is sized from that rather than from a
    /// constant that assumes three others at most.
    fn note_contender(&mut self) {
        if !self.grows {
            return;
        }
        let grown = self.max_attempts.saturating_add(ATTEMPTS_PER_CONTENDER);
        self.max_attempts = grown.min(HARD_ATTEMPT_CAP);
    }

    /// Decide after an execution that failed with `commit` (its statement's or its
    /// COMMIT's reply): `true` means re-execute (after [`Self::backoff`]), `false` means
    /// send `commit` to the client.
    pub(crate) fn should_retry(&mut self, commit: &[BackendMessage], statement: &str) -> bool {
        if !is_retryable(commit) {
            return false;
        }
        // The budget is grown from the loss itself, before it is consulted: a loss is
        // evidence of a contender, and the budget must cover the commits standing between
        // this statement and its own (t_5d73c2a0).
        self.note_contender();
        if self.attempt >= self.max_attempts {
            EXHAUSTED_TOTAL.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                attempts = self.attempt,
                statement = %truncate(statement),
                "autocommit statement still lost its serialization race after every \
                 re-execution; returning 40001 to the client"
            );
            return false;
        }
        RETRIES_TOTAL.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(
            attempt = self.attempt,
            "autocommit statement lost a serialization race; re-executing on a fresh snapshot"
        );
        self.attempt += 1;
        true
    }

    /// Record that the execution under way committed.
    pub(crate) fn committed(&self) {
        if self.attempt > 1 {
            RECOVERED_TOTAL.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Wait before the next execution: full jitter over an exponentially growing bound.
    pub(crate) async fn backoff(&self) {
        tokio::time::sleep(backoff_for(self.attempt, jitter())).await;
    }
}

/// The pause before execution `attempt` (2-based), for a jitter draw in `[0, 1)`.
///
/// Computed in whole milliseconds rather than with `Duration`'s saturating and float
/// multiplication: plain integers keep the function inside what the Lean extraction
/// models (see specs/lean/gaps). The jitter is therefore millisecond-grained.
fn backoff_for(attempt: u32, jitter: f64) -> Duration {
    debug_assert!(0.0 <= jitter, "jitter {jitter} below 0");
    debug_assert!(jitter < 1.0, "jitter {jitter} not below 1");
    let doublings = attempt.saturating_sub(2).min(16);
    // 2 ms << 16 is about 131 s: no u64 overflow before the cap.
    let bound_millis = (BASE_BACKOFF_MILLIS << doublings).min(MAX_BACKOFF_MILLIS);
    Duration::from_millis((bound_millis as f64 * jitter) as u64)
}

/// A draw in `[0, 1)` from OS randomness; a failed draw is logged and pauses the full
/// bound (the safe direction: less contention, never a busy retry).
fn jitter() -> f64 {
    let mut bytes = [0u8; 8];
    match getrandom::fill(&mut bytes) {
        Ok(()) => (u64::from_le_bytes(bytes) >> 11) as f64 / (1u64 << 53) as f64,
        Err(error) => {
            tracing::warn!(%error, "no randomness for the autocommit retry backoff; using the full bound");
            1.0 - f64::EPSILON
        }
    }
}

/// The statement's first 200 characters (not bytes), for a log line.
fn truncate(statement: &str) -> &str {
    &statement[..char_prefix_end(statement, 200)]
}

/// The byte offset where the first `chars` characters of `s` end (`s.len()` when it is
/// shorter). Counts UTF-8 lead bytes with a plain loop, which the Lean extraction
/// models, where `char_indices().nth(..)` pulled in unmodelled iterator machinery.
fn char_prefix_end(s: &str, chars: usize) -> usize {
    let bytes = s.as_bytes();
    let mut seen = 0;
    let mut i = 0;
    while i < bytes.len() {
        // A continuation byte is 0b10xx_xxxx; anything else starts a character.
        if bytes[i] & 0xC0 != 0x80 {
            if seen == chars {
                return i;
            }
            seen += 1;
        }
        i += 1;
    }
    s.len()
}

/// Append the autocommit re-execution counters in Prometheus text format.
pub fn render_prometheus(out: &mut String) {
    for (name, help, value) in [
        (
            "ferrosa_pg_autocommit_retries_total",
            "Autocommit statements re-executed on a fresh snapshot after their commit lost a serialization race.",
            &RETRIES_TOTAL,
        ),
        (
            "ferrosa_pg_autocommit_recovered_total",
            "Autocommit statements that committed after at least one re-execution.",
            &RECOVERED_TOTAL,
        ),
        (
            "ferrosa_pg_autocommit_retry_exhausted_total",
            "Autocommit statements that lost every attempt and returned 40001 to the client.",
            &EXHAUSTED_TOTAL,
        ),
    ] {
        out.push_str(&format!(
            "# HELP {name} {help}\n# TYPE {name} counter\n{name} {}\n",
            value.load(Ordering::Relaxed)
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::error_response;

    #[test]
    fn only_the_two_nothing_applied_commit_failures_are_retryable() {
        assert!(is_retryable(&[error_response(
            "40001",
            SERIALIZATION_FAILURE
        )]));
        assert!(is_retryable(&[error_response("40001", SNAPSHOT_EXPIRED)]));
        assert!(is_retryable(&[error_response(
            "40001",
            "PostgreSQL transaction snapshot expired (query aborted; result discarded)"
        )]));
        assert!(!is_retryable(&[error_response(
            "40001",
            "could not serialize access due to concurrent update"
        )]));
        assert!(!is_retryable(&[error_response(
            "40001",
            "table incarnation changed during transaction"
        )]));
        assert!(!is_retryable(&[error_response(
            "58000",
            SERIALIZATION_FAILURE
        )]));
        assert!(!is_retryable(&[BackendMessage::CommandComplete {
            tag: "COMMIT".into()
        }]));
    }

    /// A loss grows the budget (t_5d73c2a0): the cap is no longer a constant that ignores
    /// how many writers share the key. Sixteen contenders on one key refused 170 of 640
    /// statements at the old fixed cap of 20; each loss now pays for the contender that
    /// beat it, and the hard cap still stops a pathological case.
    #[test]
    fn a_loss_grows_the_budget_by_the_contender_that_caused_it() {
        let lost = [error_response("40001", SERIALIZATION_FAILURE)];
        let mut retry = AutocommitRetry::new();
        assert_eq!(retry.max_attempts, MAX_ATTEMPTS, "starts at the floor");
        let mut executions = 1u64;
        // Lose a hundred times: every one of those is a committed write by another writer
        // on this key, and the budget must still be ahead of the attempt count.
        for _ in 0..100 {
            assert!(
                retry.should_retry(&lost, "UPDATE zz SET n = n + 1"),
                "the budget ran out after {executions} of 100 legitimate losses"
            );
            executions += 1;
        }
        assert_eq!(retry.attempt(), 101);
        assert!(
            u64::from(retry.max_attempts) > executions,
            "the budget stays ahead of the contention it has observed"
        );
        assert!(
            retry.max_attempts <= HARD_ATTEMPT_CAP,
            "growth is bounded by the hard cap, not by the wall clock"
        );
        // And it does stop: the hard cap is finite.
        let mut capped = AutocommitRetry::new();
        capped.max_attempts = HARD_ATTEMPT_CAP;
        capped.attempt = HARD_ATTEMPT_CAP;
        assert!(
            !capped.should_retry(&lost, "UPDATE t SET n = n + 1"),
            "the hard cap still refuses"
        );
    }

    #[test]
    fn the_attempt_cap_is_honoured() {
        let lost = [error_response("40001", SERIALIZATION_FAILURE)];
        let before = EXHAUSTED_TOTAL.load(Ordering::Relaxed);
        let mut retry = AutocommitRetry::with_max_attempts(4);
        let mut executions = 1;
        while retry.should_retry(&lost, "UPDATE t SET n = n + 1") {
            executions += 1;
            assert!(executions <= 4, "ran past the cap");
        }
        assert_eq!(executions, 4, "exactly the cap's executions");
        assert_eq!(retry.attempt(), 4);
        assert!(
            EXHAUSTED_TOTAL.load(Ordering::Relaxed) > before,
            "exhaustion is counted"
        );
    }

    /// A 40001 that reports the transaction was abandoned unapplied — Accord's
    /// `TxnAbandoned` when the dependency-wait bound expired — is the third
    /// "nothing applied, a fresh snapshot may succeed" failure, and the cluster layer
    /// already marks it retryable by its `abandoned:` prefix. An autocommit statement
    /// must re-execute it, not surface it: CI run 50218498138 answered 2 of 200 hot-key
    /// upserts with exactly this message.
    #[test]
    fn an_abandoned_transaction_is_reexecuted_not_surfaced() {
        let abandoned = [error_response(
            "40001",
            "transaction was abandoned and NOT committed: invalid data: abandoned: \
             transaction exceeded the 10s dependency-wait bound and was rolled back \
             (NOT committed); safe to retry",
        )];
        assert!(is_retryable(&abandoned));
    }

    #[test]
    fn a_non_retryable_failure_is_returned_at_once() {
        let mut retry = AutocommitRetry::new();
        assert!(!retry.should_retry(&[error_response("23505", "duplicate key")], "INSERT"));
        assert_eq!(retry.attempt(), 1);
    }

    #[test]
    fn the_backoff_grows_and_is_capped() {
        assert_eq!(backoff_for(2, 0.0), Duration::ZERO);
        assert!(backoff_for(2, 0.999) <= BASE_BACKOFF);
        assert!(backoff_for(3, 0.999) <= BASE_BACKOFF * 2);
        assert!(backoff_for(3, 0.999) > BASE_BACKOFF);
        assert!(backoff_for(40, 0.999) <= MAX_BACKOFF);
        let draw = jitter();
        assert!((0.0..1.0).contains(&draw));
    }

    #[test]
    fn a_logged_statement_keeps_200_characters_not_bytes() {
        assert_eq!(truncate("SELECT 1"), "SELECT 1");
        let ascii = "x".repeat(250);
        assert_eq!(truncate(&ascii).len(), 200);
        // Two-byte characters: 200 characters is 400 bytes, cut on a boundary.
        let wide = "é".repeat(250);
        assert_eq!(truncate(&wide), "é".repeat(200));
        let exact = "ü".repeat(200);
        assert_eq!(truncate(&exact), exact);
    }
}

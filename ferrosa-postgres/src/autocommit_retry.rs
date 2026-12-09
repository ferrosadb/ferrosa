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
//! two commit failures that mean "nothing applied, a fresh snapshot may succeed":
//! `SERIALIZATION_FAILURE` and `SNAPSHOT_EXPIRED`. An explicit `BEGIN` block always
//! sees its 40001: only the client can replay a block.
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

/// Executions of one autocommit statement, the first included. Sized from the
/// in-process 3-node cluster: four sessions incrementing ONE key needed up to nine
/// executions; twenty keeps the tail far from the cap while bounding the worst case to
/// about two seconds of backoff.
pub(crate) const MAX_ATTEMPTS: u32 = 20;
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
/// a 40001 whose message is one of the two "nothing applied, a fresh snapshot may
/// succeed" failures. A read that found its snapshot gone mid-statement reports the same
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
}

impl AutocommitRetry {
    pub(crate) fn new() -> Self {
        Self::with_max_attempts(MAX_ATTEMPTS)
    }

    pub(crate) fn with_max_attempts(max_attempts: u32) -> Self {
        assert!(max_attempts >= 1, "a statement executes at least once");
        Self {
            attempt: 1,
            max_attempts,
        }
    }

    /// The execution under way, 1-based.
    #[cfg(test)]
    pub(crate) fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Decide after an execution that failed with `commit` (its statement's or its
    /// COMMIT's reply): `true` means re-execute (after [`Self::backoff`]), `false` means
    /// send `commit` to the client.
    pub(crate) fn should_retry(&mut self, commit: &[BackendMessage], statement: &str) -> bool {
        if !is_retryable(commit) {
            return false;
        }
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

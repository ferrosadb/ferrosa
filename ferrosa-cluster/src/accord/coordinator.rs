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

//! AccordCoordinator: fast-path and slow-path transaction coordination.
//!
//! The Accord coordinator drives a transaction through the consensus protocol:
//!
//! - **Fast path (1 RTT):** If a fast quorum of replicas all agree on the
//!   proposed timestamp `t0` (i.e., every `PreAcceptOK` has `t == t0` and
//!   identical deps), the coordinator can commit directly — no Accept phase.
//!   When the coordinator is the leaseholder (owns the token range), this
//!   completes in 1 round-trip time.
//!
//! - **Slow path (2 RTT):** If any replica proposes a different timestamp or
//!   different deps, the coordinator falls back to the Accept phase, requiring
//!   a second round-trip before Commit.
//!
//! # Quorum formulas
//!
//! - **Fast quorum:** `floor((3f+1)/2) + 1` where `f = RF - quorum(RF)` and
//!   `quorum(RF) = RF/2 + 1`. This is the minimum number of replicas that
//!   must unanimously agree for the fast path.
//!
//! - **Slow (classic) quorum:** `RF/2 + 1` — a simple majority.
//!
//! # Leaseholder optimization
//!
//! If the coordinator node owns the token range for the transaction's key,
//! it acts as a "leaseholder" — it counts as an implicit PreAccept vote,
//! reducing the number of remote round-trips needed.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;

use crate::accord::deadline::DeadlineClock;
use crate::accord::transport::AccordTransport;
use crate::accord::wire::{DeadlinePayload, DeadlineStep};
use bytes::Bytes;
use ferrosa_common::accord::{
    BallotNumber, HybridLogicalClock, Timestamp, TxnId, TxnPhase, WriteDeadline,
};
use ferrosa_net::codec::Lane;
use ferrosa_net::message::Message;
use ferrosa_net::peer::PeerManager;

const PREACCEPT_FAST_PATH_TIMEOUT_ENV: &str = "FERROSA_ACCORD_PREACCEPT_FAST_PATH_TIMEOUT_MS";
const DEFAULT_PREACCEPT_FAST_PATH_TIMEOUT_MS: u64 = 1_000;

/// How many per-replica Apply frames the coordinator may have in flight at once.
///
/// The Apply fan-out used to await each replica's ApplyOK before building the
/// next replica's frame, so a 3-node cluster paid the SUM of the replicas' apply
/// latencies instead of the MAX. The window lets every replica's apply overlap
/// (a real cluster has a handful of replicas) while still bounding how many
/// serialized frames — each up to the replica's share of the write-set — are
/// resident at once. Bounds memory the same way the one-at-a-time loop did, with
/// an explicit ceiling rather than a serialization side effect.
const APPLY_FANOUT_WINDOW: usize = 4;

/// One write-set entry's borrowed bytes as `(key, mutation)` — sliced straight out
/// of the resident write-set, or out of the spill's mmap, so an entry can be written
/// into a wire frame without an intermediate owned copy.
pub(crate) type BorrowedWriteSetEntries<'a> = Vec<(&'a [u8], &'a [u8])>;

/// Whether the per-phase commit attribution (`FERROSA_PG_COMMIT_PROFILE`) is on.
///
/// Every probe is gated on this so the path is zero-cost when unset — no
/// `Instant::now()` is taken and no counter is touched.
fn txn_profile_enabled() -> bool {
    std::env::var_os("FERROSA_PG_COMMIT_PROFILE").is_some()
}

fn parse_preaccept_fast_path_timeout(value: Option<&str>) -> Result<std::time::Duration, String> {
    let Some(value) = value else {
        return Ok(std::time::Duration::from_millis(
            DEFAULT_PREACCEPT_FAST_PATH_TIMEOUT_MS,
        ));
    };
    let millis = value
        .parse::<u64>()
        .map_err(|error| format!("expected positive milliseconds: {error}"))?;
    if millis == 0 {
        return Err("value must be greater than zero".into());
    }
    let timeout = std::time::Duration::from_millis(millis);
    if tokio::time::Instant::now().checked_add(timeout).is_none() {
        return Err("value exceeds the supported timer range".into());
    }
    Ok(timeout)
}

fn configured_preaccept_fast_path_timeout() -> std::time::Duration {
    static CONFIG: OnceLock<std::time::Duration> = OnceLock::new();
    *CONFIG.get_or_init(|| {
        let value = match std::env::var(PREACCEPT_FAST_PATH_TIMEOUT_ENV) {
            Ok(value) => Some(value),
            Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(value)) => {
                tracing::error!(
                    variable = PREACCEPT_FAST_PATH_TIMEOUT_ENV,
                    value = %value.to_string_lossy(),
                    default_ms = DEFAULT_PREACCEPT_FAST_PATH_TIMEOUT_MS,
                    "invalid non-UTF-8 Accord PreAccept fast-path timeout; using the default"
                );
                return std::time::Duration::from_millis(DEFAULT_PREACCEPT_FAST_PATH_TIMEOUT_MS);
            }
        };
        match parse_preaccept_fast_path_timeout(value.as_deref()) {
            Ok(timeout) => timeout,
            Err(error) => {
                tracing::error!(
                    variable = PREACCEPT_FAST_PATH_TIMEOUT_ENV,
                    value = value.as_deref().unwrap_or_default(),
                    %error,
                    default_ms = DEFAULT_PREACCEPT_FAST_PATH_TIMEOUT_MS,
                    "invalid Accord PreAccept fast-path timeout; using the default"
                );
                std::time::Duration::from_millis(DEFAULT_PREACCEPT_FAST_PATH_TIMEOUT_MS)
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Quorum computation
// ---------------------------------------------------------------------------

/// Compute the classic (slow-path) quorum size: `RF/2 + 1`.
///
/// # Panics
///
/// Panics if `rf` is 0.
pub fn slow_quorum_size(rf: usize) -> usize {
    assert!(rf > 0, "replication factor must be positive");
    rf / 2 + 1
}

/// Compute the fast-path quorum size.
///
/// Formula: `floor((3f + 1) / 2) + 1` where `f = RF - quorum(RF)`.
///
/// This is the minimum number of unanimous PreAcceptOK responses needed
/// to commit on the fast path without an Accept round.
///
/// # Panics
///
/// Panics if `rf` is 0.
pub fn fast_quorum_size(rf: usize) -> usize {
    assert!(rf > 0, "replication factor must be positive");
    let q = slow_quorum_size(rf);
    let f = rf - q; // max failures tolerated
                    // Formula from Accord paper: floor((3f+1)/2) + 1
                    // Equivalent to ceil(3f/2) + 1, but kept explicit for traceability.
    #[allow(clippy::manual_div_ceil)]
    let result = (3 * f + 1) / 2 + 1;
    result
}

// ---------------------------------------------------------------------------
// PreAcceptResponse
// ---------------------------------------------------------------------------

/// A PreAcceptOK response from a single replica.
#[derive(Debug, Clone)]
pub struct PreAcceptResponse {
    /// The replica that sent this response.
    pub from: u64,
    /// The execution timestamp the replica proposed.
    pub t: Timestamp,
    /// The dependency set the replica computed.
    pub deps: Vec<TxnId>,
}

// ---------------------------------------------------------------------------
// AcceptResponse
// ---------------------------------------------------------------------------

/// An AcceptOK response from a single replica.
#[derive(Debug, Clone)]
pub struct AcceptResponse {
    /// The replica that sent this response.
    pub from: u64,
    /// The ballot the replica accepted.
    pub ballot: BallotNumber,
    /// The dependency set the replica accepted.
    pub deps: Vec<TxnId>,
}

// ---------------------------------------------------------------------------
// CoordinatorPhase
// ---------------------------------------------------------------------------

/// The current phase of the coordinator's protocol execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorPhase {
    /// Collecting PreAcceptOK responses.
    PreAccepting,
    /// Fast path succeeded — ready to commit (1 RTT).
    FastPathCommit,
    /// Collecting AcceptOK responses (slow path).
    Accepting,
    /// Slow path succeeded — ready to commit (2 RTT).
    SlowPathCommit,
    /// Transaction committed.
    Committed,
}

// ---------------------------------------------------------------------------
// CoordinatorDecision
// ---------------------------------------------------------------------------

/// The decision returned when enough responses have been collected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoordinatorDecision {
    /// Need more responses before deciding.
    Pending,
    /// Fast path: commit with `t == t0` and these deps. 1 RTT.
    FastPathCommit { t: Timestamp, deps: HashSet<TxnId> },
    /// Slow path needed: must run Accept phase with the merged timestamp/deps.
    NeedAccept { t: Timestamp, deps: HashSet<TxnId> },
    /// Slow path Accept complete: commit with these values. 2 RTT.
    SlowPathCommit { t: Timestamp, deps: HashSet<TxnId> },
}

// ---------------------------------------------------------------------------
// AccordCoordinator
// ---------------------------------------------------------------------------

/// Coordinator for a single Accord transaction.
///
/// Drives one transaction through PreAccept -> (fast commit | Accept -> commit).
pub struct AccordCoordinator {
    /// The transaction being coordinated.
    pub txn_id: TxnId,
    /// The coordinator's proposed timestamp.
    pub t0: Timestamp,
    /// The key(s) this transaction touches (simplified to single key).
    pub key: Vec<u8>,
    /// This coordinator's node ID.
    pub node_id: u64,
    /// Replication factor.
    pub rf: usize,
    /// Whether this coordinator is the leaseholder for the token range.
    pub is_leaseholder: bool,
    /// Current phase.
    pub phase: CoordinatorPhase,

    /// Collected PreAcceptOK responses.
    preaccept_responses: Vec<PreAcceptResponse>,
    /// Replica IDs whose PreAcceptOK has already been counted.
    preaccept_responders: HashSet<u64>,
    /// Collected AcceptOK responses.
    accept_responses: Vec<AcceptResponse>,
    /// Replica IDs whose AcceptOK has already been counted.
    accept_responders: HashSet<u64>,

    /// Merged execution timestamp (highest seen across all responses).
    merged_t: Timestamp,
    /// Merged dependency set (union of all response deps).
    merged_deps: HashSet<TxnId>,
    /// Number of RTTs completed (for test verification).
    rtt_count: u32,
}

impl AccordCoordinator {
    /// Create a new coordinator for a transaction.
    ///
    /// If `is_leaseholder` is true, the coordinator implicitly votes for
    /// `t0` in the PreAccept phase (counts as one response with `t == t0`
    /// and empty deps).
    pub fn new(
        txn_id: TxnId,
        t0: Timestamp,
        key: Vec<u8>,
        node_id: u64,
        rf: usize,
        is_leaseholder: bool,
    ) -> Self {
        let _span = tracing::info_span!(
            "accord.txn",
            txn_id = ?txn_id,
            t0 = ?t0,
            rf = rf,
            leaseholder = is_leaseholder,
        )
        .entered();

        assert!(rf > 0, "replication factor must be positive");

        let mut coord = Self {
            txn_id,
            t0,
            key,
            node_id,
            rf,
            is_leaseholder,
            phase: CoordinatorPhase::PreAccepting,
            preaccept_responses: Vec::new(),
            preaccept_responders: HashSet::new(),
            accept_responses: Vec::new(),
            accept_responders: HashSet::new(),
            merged_t: t0,
            merged_deps: HashSet::new(),
            rtt_count: 0,
        };

        // Leaseholder optimization: the coordinator itself implicitly votes
        // for t0 with empty deps (it owns the range, no conflicts seen locally).
        if is_leaseholder {
            coord.preaccept_responders.insert(node_id);
            coord.preaccept_responses.push(PreAcceptResponse {
                from: node_id,
                t: t0,
                deps: vec![],
            });
        }

        coord
    }

    /// Process a PreAcceptOK response.
    ///
    /// Returns a decision once enough responses have been collected:
    /// - `FastPathCommit` if a fast quorum unanimously agrees on `t0`.
    /// - `NeedAccept` if we have a slow quorum but not unanimous fast quorum.
    /// - `Pending` if more responses are needed.
    pub fn handle_preaccept_ok(&mut self, response: PreAcceptResponse) -> CoordinatorDecision {
        let _span = tracing::info_span!("accord.preaccept", from = response.from,).entered();

        // A retry can arrive after this phase has already completed. Treat it
        // as an idempotent duplicate before enforcing the phase transition.
        if self.preaccept_responders.contains(&response.from) {
            return CoordinatorDecision::Pending;
        }

        // The round has already left PreAccepting. That happens when a slow
        // quorum answered and `finalize_preaccept` advanced to Accepting while a
        // third replica's PreAcceptOK was still in flight — a replica can answer
        // late under load or retries. Such a vote may no longer influence this
        // round's decision, so it is IGNORED rather than panicked on. Panicking
        // here killed the writer task, which surfaced as `Accord apply quorum
        // unavailable` and a lost PostgreSQL connection on a healthy cluster.
        if self.phase != CoordinatorPhase::PreAccepting {
            tracing::debug!(
                from = response.from,
                phase = ?self.phase,
                "accord: ignoring a late PreAcceptOK after the round left PreAccepting"
            );
            return CoordinatorDecision::Pending;
        }

        // Networks and transports may retry a response. A replica can only
        // contribute one vote to this phase, and retries must not influence
        // the timestamp or dependency union.
        self.preaccept_responders.insert(response.from);

        self.preaccept_responses.push(response.clone());

        // Update merged state.
        if response.t > self.merged_t {
            self.merged_t = response.t;
        }
        for dep in &response.deps {
            self.merged_deps.insert(*dep);
        }

        let total = self.preaccept_responses.len();
        let fq = fast_quorum_size(self.rf);
        let sq = slow_quorum_size(self.rf);

        // Check if we have a fast quorum with unanimous agreement.
        if total >= fq {
            let all_agree = self
                .preaccept_responses
                .iter()
                .all(|r| r.t == self.t0 && self.deps_match_t0(&r.deps));

            if all_agree {
                self.phase = CoordinatorPhase::FastPathCommit;
                self.rtt_count = 1;
                return CoordinatorDecision::FastPathCommit {
                    t: self.t0,
                    deps: self.merged_deps.clone(),
                };
            }
        }

        // Check if we have enough responses to know we cannot achieve fast path.
        // If we have a slow quorum and at least one disagreement, go to Accept.
        if total >= sq {
            let has_disagreement = self
                .preaccept_responses
                .iter()
                .any(|r| r.t != self.t0 || !self.deps_match_t0(&r.deps));

            if has_disagreement {
                self.phase = CoordinatorPhase::Accepting;
                self.rtt_count = 1;
                return CoordinatorDecision::NeedAccept {
                    t: self.merged_t,
                    deps: self.merged_deps.clone(),
                };
            }
        }

        CoordinatorDecision::Pending
    }

    /// Conclude the PreAccept phase when no further response can arrive.
    ///
    /// `handle_preaccept_ok` deliberately stays `Pending` while a fast quorum
    /// is still reachable: with RF=3 the fast path needs all three replicas,
    /// so two agreeing votes must keep waiting rather than spend a second RTT
    /// on the Accept phase. That is correct *while responses are outstanding*.
    ///
    /// Once the fan-out is exhausted the fast path is provably unreachable.
    /// If a slow quorum answered, the round can and must commit through the
    /// Accept phase. Without this the coordinator sat at `Pending` forever and
    /// the caller reported "Accord quorum unavailable" on a fully healthy
    /// cluster — every LWT on a non-leaseholder RF=3 coordinator that lost a
    /// single vote failed, even though two replicas had agreed.
    ///
    /// Returns `Pending` when fewer than a slow quorum responded (the round is
    /// genuinely unavailable and the caller must fail loud) or when a decision
    /// was already reached, in which case this is a no-op.
    pub fn finalize_preaccept(&mut self) -> CoordinatorDecision {
        if self.phase != CoordinatorPhase::PreAccepting {
            return CoordinatorDecision::Pending;
        }

        if self.preaccept_responses.len() < slow_quorum_size(self.rf) {
            return CoordinatorDecision::Pending;
        }

        self.phase = CoordinatorPhase::Accepting;
        self.rtt_count = 1;
        CoordinatorDecision::NeedAccept {
            t: self.merged_t,
            deps: self.merged_deps.clone(),
        }
    }

    /// Process an AcceptOK response (slow path).
    ///
    /// Returns `SlowPathCommit` once a slow quorum of AcceptOK responses
    /// have been collected, or `Pending` if more are needed.
    pub fn handle_accept_ok(&mut self, response: AcceptResponse) -> CoordinatorDecision {
        let _span = tracing::info_span!("accord.commit", from = response.from,).entered();

        // Ignore a retry even when the original reply already completed the
        // slow path and moved the coordinator out of Accepting.
        if self.accept_responders.contains(&response.from) {
            return CoordinatorDecision::Pending;
        }

        assert_eq!(
            self.phase,
            CoordinatorPhase::Accepting,
            "handle_accept_ok called in wrong phase: {:?}",
            self.phase
        );

        // Count quorum members, not packets: duplicate AcceptOK deliveries are
        // common under retries but cannot stand in for another replica.
        self.accept_responders.insert(response.from);

        self.accept_responses.push(response.clone());

        // Accept may discover conflicts that were absent from the PreAccept
        // responses (for example, a delayed concurrent PreAccept). Preserve
        // those dependencies through the slow-path decision.
        self.merged_deps.extend(response.deps);

        let sq = slow_quorum_size(self.rf);

        if self.accept_responses.len() >= sq {
            self.phase = CoordinatorPhase::SlowPathCommit;
            self.rtt_count = 2;
            return CoordinatorDecision::SlowPathCommit {
                t: self.merged_t,
                deps: self.merged_deps.clone(),
            };
        }

        CoordinatorDecision::Pending
    }

    /// Number of round-trips completed to reach the current decision.
    pub fn rtt_count(&self) -> u32 {
        self.rtt_count
    }

    /// Number of PreAcceptOK responses collected so far.
    pub fn preaccept_response_count(&self) -> usize {
        self.preaccept_responses.len()
    }

    /// Number of AcceptOK responses collected so far.
    pub fn accept_response_count(&self) -> usize {
        self.accept_responses.len()
    }

    /// Check if a response's deps match the "no conflict" baseline.
    /// For the fast path, all deps should be empty (no conflicts with t0).
    fn deps_match_t0(&self, deps: &[TxnId]) -> bool {
        // For fast path unanimity check: the response deps should match
        // what we expect. In the simplest case (no prior transactions),
        // all deps should be empty. In general, all responses must have
        // the same deps set.
        if self.preaccept_responses.is_empty() {
            return deps.is_empty();
        }
        // Compare against the first response's deps (all must match for fast path).
        let first_deps: HashSet<TxnId> = self.preaccept_responses[0].deps.iter().copied().collect();
        let this_deps: HashSet<TxnId> = deps.iter().copied().collect();
        first_deps == this_deps
    }
}

// ===========================================================================
// AccordCoordinatorDriver — network-aware wrapper for AccordCoordinator
// ===========================================================================

/// The row a refused condition was decided on.
#[derive(Debug)]
pub struct CurrentRow {
    /// The serialized row; empty when the row is absent.
    pub row: Vec<u8>,
    /// The columns `row` is numbered by, when the read-vote named them.
    pub columns: Option<Arc<ferrosa_storage::column_layout::ColumnLayout>>,
}

/// Error from `AccordCoordinatorDriver::run_transaction`.
#[derive(Debug)]
pub enum AccordDriverError {
    /// Too few replicas responded to reach a quorum.
    QuorumUnavailable,
    /// Network I/O error communicating with a replica.
    Network(String),
    /// Serialization/deserialization failure.
    Codec(String),
    /// The IF condition did not hold (F+1 replicas voted against apply).
    ///
    /// The LWT response to the client must carry `[applied]=false` plus
    /// the current row value(s) returned by the read-vote phase (Gap 4).
    ConditionNotMet {
        /// The row the condition was decided on.
        current: Box<CurrentRow>,
    },
    /// The write's deadline passed before a quorum had durably committed it, or
    /// its execution time would not be before the deadline. Definite: no Apply
    /// was sent and none ever will be, so nothing was or will be written.
    DeadlineExceeded,
    /// A replica runs a build that cannot honour a write deadline. Refused
    /// before any replica was asked to vote.
    DeadlineUnsupported {
        /// The replica that lacks the capability.
        replica: uuid::Uuid,
    },
    /// A PostgreSQL transaction's Accord replicas have observed a newer
    /// conflicting marker timestamp than its captured MVCC snapshot.
    SnapshotStale,
    /// The transaction exceeded the operator-configured dependency-wait bound
    /// and was **abandoned**: it was never applied (rolled back) and was finalized
    /// so it no longer blocks later transactions on its keys. The transaction is
    /// NOT committed — the client is told so explicitly and may safely retry.
    ///
    /// # Atomicity of the abandon
    ///
    /// Because the client is told the transaction did not commit and may retry,
    /// an abandon must leave **no committed row readable on any replica**. The
    /// abandon is therefore reserved for the case where **no replica acked the
    /// Apply**: the coordinator's own-shard write is deferred until the remote
    /// Apply quorum is secured, and a replica writes its rows durably *before* it
    /// acks, so zero verified `ApplyOK`s means no replica is known to have applied
    /// and the "NOT committed" report is the truth. If **any** replica acked, the
    /// transaction is committed on that replica (its apply fan-out's durable
    /// write-before-ack ordering) and MUST NOT be abandoned — the coordinator
    /// fails loud with a non-retryable [`Self::Network`] instead, because "safe to
    /// retry" would invite a double-apply. The same non-retryable error covers the
    /// case where the Apply quorum *is* secured but the coordinator's own replica
    /// then fails to converge.
    ///
    /// This subsumes the former `ApplyQuorumUnavailable`: when the apply quorum
    /// could not be reached within the bound, the transaction is now abandoned
    /// rather than left as a permanently blocking `Committed` entry.
    TxnAbandoned {
        /// The bound that expired.
        timeout: std::time::Duration,
    },
}

impl std::fmt::Display for AccordDriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QuorumUnavailable => write!(f, "Accord quorum unavailable"),
            Self::Network(e) => write!(f, "Accord network error: {e}"),
            Self::Codec(e) => write!(f, "Accord codec error: {e}"),
            Self::ConditionNotMet { .. } => write!(f, "Accord LWT condition not met"),
            Self::SnapshotStale => write!(f, "PostgreSQL MVCC snapshot is stale"),
            Self::DeadlineExceeded => write!(f, "write deadline exceeded; nothing was written"),
            Self::DeadlineUnsupported { replica } => write!(
                f,
                "replica {replica} runs a build that cannot honour a write deadline"
            ),
            // The `abandoned:` prefix is load-bearing. The committer erases this
            // typed error to a `reason: String` before it reaches the PostgreSQL
            // front end, which classifies it by prefix — the same convention
            // `is_backpressure()` uses for `overloaded:`. It is what turns an
            // abandoned transaction into a RETRYABLE 40001 (serialization
            // failure) instead of an opaque 58000 fault, so keep it stable.
            Self::TxnAbandoned { timeout } => write!(
                f,
                "abandoned: transaction exceeded the {}s dependency-wait bound and was \
                 rolled back (NOT committed); safe to retry",
                timeout.as_secs_f64()
            ),
        }
    }
}

impl std::error::Error for AccordDriverError {}

/// Generic-`IF` condition gate: given the F+1-agreed row bytes at `t`
/// (`None` if the row was absent), returns `true` iff the IF predicate holds
/// (the write should apply). The second argument is the columns the row is
/// numbered by: the gate's schema can be one `ALTER` away from them, so it
/// decodes by name. They are passed beside the row because appending them
/// would copy it. Injected by the CQL router; see
/// [`AccordCoordinatorDriver::with_condition_gate`].
pub type ConditionGate = Box<
    dyn Fn(Option<&[u8]>, Option<&Arc<ferrosa_storage::column_layout::ColumnLayout>>) -> bool
        + Send
        + Sync,
>;

/// What the Apply fan-out observed — the evidence the abandon decision turns on.
///
/// A replica writes its rows durably *before* it acknowledges the Apply, so a
/// verified `ApplyOK` is proof the sender applied. The two facts are kept apart
/// because they answer two different questions at the instant the coordinator
/// decides the transaction's fate:
///
/// * `quorum_reached` — every shard met its slow quorum: the transaction is
///   committed and durably applied on a quorum.
/// * `peer_acks` — distinct remote replicas that returned a verified `ApplyOK`.
///   This deliberately EXCLUDES the coordinator's own implicit self-ack: the
///   coordinator defers its own-shard write until the remote quorum is secured
///   (see the ordering note in `apply_phase_within`), so its self-ack is not
///   evidence of a durable apply.
///
/// `!quorum_reached && peer_acks == 0` — no replica is known to have applied, so
/// the retryable abandon is truthful. `!quorum_reached && peer_acks > 0` — a
/// PARTIAL apply: the transaction is committed on those replicas, so it must NOT
/// be reported as an abandon; a retry would double-apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ApplyFanout {
    /// Every shard reached its slow quorum.
    pub(crate) quorum_reached: bool,
    /// Distinct remote replicas that acknowledged a durable apply.
    pub(crate) peer_acks: usize,
}

/// A driver that connects the pure `AccordCoordinator` state machine to real
/// network I/O via `PeerManager`.
///
/// # Protocol
///
/// 1. **PreAccept** — fanout to all `replica_ids`, collect `PreAcceptOK`.
/// 2. Decision: fast path (`FastPathCommit`) or slow path (`NeedAccept`).
/// 3. **Accept** (slow path only) — fanout to all `replica_ids`, collect `AcceptOK`.
/// 4. **Commit** — fire-and-forget to all `replica_ids`.
///
/// The driver is single-use: one instance per transaction.
pub struct AccordCoordinatorDriver {
    coordinator: AccordCoordinator,
    /// Maximum wait for a possible final fast-path PreAccept vote.
    preaccept_fast_path_timeout: std::time::Duration,
    /// Network seam: `PeerManager` in production, a mock in tests.
    peers: Arc<dyn AccordTransport>,
    /// IDs of the replicas for this transaction's token range.
    replica_ids: Vec<uuid::Uuid>,
    /// Optional PostgreSQL MVCC timestamp checked by replicas during V2
    /// PreAccept. CQL callers leave this unset.
    snapshot_ts: Option<Timestamp>,
    /// UUID of this coordinator node (used to identify self-sends).
    ///
    /// When `PeerManager::send` is called with this ID, the send will fail
    /// because the node is not registered in its own peer map. We treat the
    /// coordinator itself as an implicit ack for Commit and Apply (the
    /// coordinator drove the protocol and counts as one replica).
    self_id: uuid::Uuid,
    /// Encoded mutation to apply on commit: a self-describing commit-log
    /// `Mutation` (keyspace/table, `DecoratedKey`, rows, timestamp).
    ///
    /// This is what each replica decodes and writes to storage in the Apply
    /// phase — it is carried as the Apply payload's `result_data`. It is
    /// distinct from `coordinator.key` (the raw partition-key bytes used only
    /// for Accord conflict ordering). An empty vector means "no mutation"
    /// (read-only / protocol-only transactions).
    mutation: Vec<u8>,
    /// The transaction's full write-set: one `(key, mutation)` entry per
    /// partition written. A single-key transaction (the [`Self::new`] path) has
    /// exactly one entry whose `mutation` equals [`Self::mutation`] above; a
    /// multi-key transaction ([`Self::new_multi`]) has several. The Apply phase
    /// fans a per-replica [`Message::AccordApplyV2`](ferrosa_net::Message) (scoped
    /// to each replica's owned keys via [`Self::with_per_key_replicas`]) over this
    /// set, and the coordinator's own-replica Apply persists the keys it owns.
    write_set: Arc<[crate::accord::wire::WriteSetEntry]>,
    /// How replicas should answer the Gap-4 read-vote: existence semantics for
    /// `INSERT IF NOT EXISTS` (the default) or a generic read-row-at-`t` whose
    /// IF predicate this coordinator evaluates after collecting F+1 agreed rows.
    read_predicate: crate::accord::wire::ReadPredicate,
    /// For a generic `IF` read-vote: the row bytes that F+1 replicas agreed on at
    /// `t`, captured during the read phase so the router can decode and evaluate
    /// the predicate. `None` when the read-vote returned no row (row absent at
    /// `t`) or for the existence path. Read via [`Self::last_read_row`].
    last_read_row: Option<Vec<u8>>,
    /// Optional reader for the coordinator's OWN replica, used by the generic
    /// `IF` read-vote so the coordinator's local read-at-`t` counts toward F+1
    /// agreement (its self-send is not reachable over the network). Set via
    /// [`Self::with_local_reader`]; `None` falls back to remote votes only.
    local_reader: Option<Arc<dyn crate::accord::apply::StorageReader>>,
    /// Optional applier for the coordinator's OWN replica. The coordinator's
    /// self-send Apply RPC is unreachable, so without this its own node never
    /// persists the mutations it coordinates (a silent data-loss / read-skew
    /// hazard, and it makes the coordinator's local generic-`IF` read disagree
    /// with the replicas that did apply). When set, the coordinator applies the
    /// committed mutation locally during the Apply phase. Set via
    /// [`Self::with_local_applier`].
    local_applier: Option<Arc<dyn crate::accord::apply::StorageApplier>>,
    /// Optional handle to the coordinator's OWN replica state machine.
    ///
    /// The coordinator's self-send is unreachable over the network, so its local
    /// read-vote cannot go through the inbound `AccordRead` handler. When this is
    /// wired, the coordinator's local generic-`IF` read-at-`t` performs the SAME
    /// dependency-wait the remote handler does — blocking until every conflicting
    /// transaction `t0 < t` known to the local state machine has reached
    /// `Applied` — so a genuinely concurrent contender's write is observed before
    /// the read. Without it, two concurrent `INSERT IF NOT EXISTS` could each read
    /// the key as absent before either applies and BOTH apply (a double-apply /
    /// lost update). `None` keeps the bare-reader behavior (no local dep-wait).
    local_accord_state: Option<crate::accord::handlers::AccordState>,
    /// For the generic-`IF` path: evaluates the IF predicate against the
    /// F+1-agreed row bytes at `t`. Returns `true` iff the write should apply.
    ///
    /// The CQL operators (`IfCondition`/`CqlValue`) live in `ferrosa-cql`, which
    /// depends on this crate, so the coordinator cannot evaluate them directly.
    /// The router injects this closure (wrapping the canonical
    /// `eval_if_conditions`); the coordinator calls it in the read-vote phase and
    /// ABORTS with [`AccordDriverError::ConditionNotMet`] BEFORE the Apply phase
    /// when it returns `false`. This is what GATES the write on the condition —
    /// without it the generic path would apply unconditionally (a lost-update /
    /// wrong-`[applied]` bug). `None` keeps a permissive default (apply) for
    /// callers that have no generic predicate. Set via
    /// [`Self::with_condition_gate`].
    condition_gate: Option<ConditionGate>,
    /// Per-key replica resolver for multi-shard fan-out (ADR-021). Given a
    /// partition key's raw bytes, returns the replica host-ids that own it.
    ///
    /// When set, the apply phase builds the participant set via
    /// [`ParticipantSet::from_per_key`](crate::accord::shard_quorum::ParticipantSet::from_per_key)
    /// and sends each replica a per-replica `AccordApplyV2` scoped to ONLY the
    /// keys it owns — so a replica never persists a key it is not a replica for.
    /// `None` keeps the single-shard default (every replica owns every key →
    /// each gets the full write-set), preserving the pre-multi-shard behavior
    /// exactly. Production wires the ring resolver
    /// (`WritePath::replicas_for_key`) here; set via
    /// [`Self::with_per_key_replicas`].
    #[allow(clippy::type_complexity)]
    per_key_replicas: Option<Arc<dyn Fn(&[u8]) -> Vec<uuid::Uuid> + Send + Sync>>,
    /// Per-write-set-entry replica sets, ALIGNED BY POSITION with [`Self::write_set`].
    ///
    /// This is the per-entry resolver the Apply phase AND the local apply fan-out use. It
    /// carries exactly the information [`Self::per_key_replicas`] returns for an entry's key,
    /// but keyed by POSITION instead of by the key BYTES — so the driver never holds a second
    /// owned copy of an immutable, write-once conflict key. This is the
    /// "nothing owns an immutable key" change (`refactor/borrow-the-commit-keys`).
    ///
    /// Set by [`Self::with_per_key_replicas`] (materialized eagerly, by position, from the
    /// byte-keyed closure) and directly by
    /// [`Self::with_per_key_replica_sets_by_position`] (the PostgreSQL commit path, which
    /// already resolves each key during its single walk and so never builds a keyed index).
    /// `None` keeps the single-shard default — every replica owns every key.
    write_set_participants: Option<Arc<[Vec<uuid::Uuid>]>>,
    /// Optional local staging of this transaction's write-set mutation payloads.
    ///
    /// When a write-set is large enough to be the commit's memory problem, its
    /// encoded payloads are staged in a local temp file (see
    /// [`ferrosa_storage::write_set_spill`]) and each [`WriteSetEntry::mutation`] is
    /// left EMPTY; the Apply phase reads the bytes back by write-set index. The KEYS
    /// stay resident — Accord's conflict ordering and the per-shard participant set
    /// require them — so what moves to disk is the payload bulk, not the routing
    /// index. `None` keeps every payload resident: the small-write-set path, byte for
    /// byte what it was before.
    write_blobs: Option<Arc<ferrosa_storage::write_set_spill::WriteSetSpill>>,
    /// How many of the LEADING write-set entries are backed by [`Self::write_blobs`].
    ///
    /// A committer that appends protocol markers (barrier/marker keys) AFTER the staged
    /// payloads makes the staged region an exact PREFIX of `write_set`; entry `i <
    /// staged_prefix` reads its payload from the spill, and entry `i >= staged_prefix`
    /// carries its (empty) payload in `write_set[i].mutation`. `None` means "every entry is
    /// staged" — the shape [`Self::with_spilled_write_set`] alone produces.
    staged_prefix: Option<usize>,
    /// The instant this write must execute before, and the clock this
    /// coordinator judges it by. Set via [`Self::with_deadline`].
    deadline: Option<(WriteDeadline, DeadlineClock)>,
    /// `true` for the placeholder [`Self::run_transaction`] leaves behind while the
    /// protocol runs detached from its caller. A placeholder has no protocol state
    /// worth running (its transaction is owned by the detached task), so running it
    /// is refused loudly instead of starting a second protocol run for the same
    /// `TxnId`.
    detached_placeholder: bool,
}

/// Return the row bytes that at least `quorum` of `reads` agree on, if any.
///
/// All collected reads must be the SAME bytes for the read to be linearizable:
/// any divergence means replicas disagree on the row state at `t`, which is a
/// correctness failure. Returns `Some(bytes)` only when `reads.len() >= quorum`
/// and every read is identical; `None` otherwise (caller aborts).
/// Why a PreAccept fanout produced no vote from a replica.
///
/// The replica encodes every non-OK outcome as an EMPTY `AccordPreAcceptOK`:
/// a `Nack`, a state machine that could not persist, and any unexpected
/// response all arrive looking identical. The coordinator used to skip them
/// with a bare `Ok(_) => {}`, so a transaction that failed for want of votes
/// reported "quorum unavailable" and nothing else — which is how the 2026-06
/// FileSyncWriter failure (PreAccept could not persist, so no replica voted)
/// stayed undiagnosed.
///
/// Naming the outcomes does not make an empty response informative on its own,
/// but it makes the count visible: how many peers answered, how many voted,
/// and how many returned nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreAcceptOutcome {
    /// A real vote carrying the replica's `t` and deps.
    Vote,
    /// The peer answered, but not with a usable vote (empty or unexpected).
    NoVote,
    /// The RPC itself failed — the peer never answered.
    RpcFailed,
}

/// Classify one PreAccept fanout result.
///
/// Pure so the counting is testable without a cluster: the fanout itself is an
/// inline async block over live peers and cannot be unit tested directly.
pub fn classify_preaccept_response(result: Result<&Message, ()>) -> PreAcceptOutcome {
    match result {
        Ok(Message::AccordPreAcceptOK(b)) if !b.is_empty() => PreAcceptOutcome::Vote,
        Ok(_) => PreAcceptOutcome::NoVote,
        Err(()) => PreAcceptOutcome::RpcFailed,
    }
}

/// The rows replicas voted in one generic-`IF` read, counted per distinct row.
///
/// A vote is taken by value and put in canonical form once, when it arrives.
/// Only distinct rows are held, so agreeing replicas cost one copy of the row
/// however many answer.
///
/// F+1 votes for the same row decide, not unanimity: asking that every read be
/// equal let a single lagging replica veto a genuine 2-of-3 majority, and every
/// generic-IF LWT was refused as non-linearizable (observed live 2026-08-22).
/// At most one row can reach a majority quorum, so the first one to do so is
/// the only one.
///
/// Votes are compared in canonical form (t_b986c335): the same row can be
/// encoded differently by replicas on different builds (an old one sends its
/// stored nanosecond stamps, an upgraded one the same stamps normalised to
/// microseconds, t_cf637b6e), and byte equality would fail F+1 on every LWT
/// touching a legacy row until the roll completes.
#[derive(Default)]
struct RowVotes {
    /// Each distinct canonical row with the number of votes for it.
    tally: Vec<(Vec<u8>, usize)>,
    received: usize,
}

impl RowVotes {
    /// Count one replica's vote. An empty vote (row absent) is a value too.
    fn push(&mut self, vote: Vec<u8>) {
        let vote = canonical_read_vote(vote);
        self.received += 1;
        match self.tally.iter_mut().find(|(seen, _)| *seen == vote) {
            Some((_, votes)) => *votes += 1,
            None => self.tally.push((vote, 1)),
        }
    }

    /// Whether some row has `quorum` votes.
    fn is_decided(&self, quorum: usize) -> bool {
        quorum > 0 && self.tally.iter().any(|(_, votes)| *votes >= quorum)
    }

    /// The row `quorum` replicas agree on, or `None` when none has that many.
    fn into_agreed(self, quorum: usize) -> Option<Vec<u8>> {
        if quorum == 0 {
            return None;
        }
        self.tally
            .into_iter()
            .find_map(|(agreed, votes)| (votes >= quorum).then_some(agreed))
    }
}

/// The canonical encoding of one read vote: decoded as a
/// [`ferrosa_storage::Mutation`] (which normalises legacy nanosecond
/// timestamps) and re-encoded into the same buffer. An empty vote (row absent)
/// stays empty. Bytes that do not decode are compared as they are: the
/// coordinator decodes the agreed row again before evaluating the condition and
/// fails loud there, so a corrupt vote is never silently treated as agreement.
fn canonical_read_vote(mut vote: Vec<u8>) -> Vec<u8> {
    if vote.is_empty() {
        return vote;
    }
    match ferrosa_storage::Mutation::deserialize_from(&vote) {
        Ok(m) => {
            vote.clear();
            vote.resize(m.serialized_size(), 0);
            m.serialize_into(&mut vote);
        }
        Err(e) => {
            tracing::debug!(%e, bytes = vote.len(), "read vote does not decode; compared raw");
        }
    }
    vote
}

async fn collect_until_decided<Fut, Response>(
    responses: impl IntoIterator<Item = Fut>,
    mut is_decided: impl FnMut(&Response) -> bool,
) where
    Fut: std::future::Future<Output = Response>,
{
    use futures::StreamExt;

    let mut pending = futures::stream::FuturesUnordered::from_iter(responses);
    while let Some(response) = pending.next().await {
        if is_decided(&response) {
            break;
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExistenceVoteDecision {
    Apply,
    ConditionNotMet,
    QuorumUnavailable,
}

/// Decide an `INSERT IF NOT EXISTS` read-vote from explicit replica votes.
///
fn decide_existence_votes(
    votes_true: usize,
    votes_false: usize,
    quorum: usize,
) -> ExistenceVoteDecision {
    if votes_false >= quorum {
        ExistenceVoteDecision::ConditionNotMet
    } else if votes_true >= quorum {
        ExistenceVoteDecision::Apply
    } else {
        ExistenceVoteDecision::QuorumUnavailable
    }
}

impl AccordCoordinatorDriver {
    /// Build a driver for a new transaction.
    ///
    /// # Parameters
    ///
    /// - `node_id`: this coordinator's node ID.
    /// - `replica_ids`: UUIDs of all replicas (including self if leaseholder).
    /// - `peers`: the peer connection manager for RPC fanout.
    /// - `is_leaseholder`: whether this node is the token-range leaseholder.
    /// - `clock`: HLC for generating the coordinator timestamp `t0`.
    /// - `key`: raw partition key bytes (used for Accord conflict ordering).
    /// - `mutation`: encoded commit-log `Mutation` to apply on commit, carried
    ///   as the Apply payload's `result_data`. Empty for read-only txns.
    pub fn new(
        node_id: u64,
        replica_ids: Vec<uuid::Uuid>,
        peers: Arc<PeerManager>,
        is_leaseholder: bool,
        clock: &HybridLogicalClock,
        key: Vec<u8>,
        mutation: Vec<u8>,
    ) -> Self {
        // A single-key transaction is the degenerate one-entry write-set.
        Self::new_multi(
            node_id,
            replica_ids,
            peers,
            is_leaseholder,
            clock,
            vec![(key, mutation)],
        )
    }

    /// Build a driver for a multi-key (multi-partition) transaction.
    ///
    /// `write_set` is one `(partition_key, encoded_mutation)` per key the
    /// transaction writes; it must be non-empty. Conflict ordering unions
    /// dependencies across ALL keys via `AccordPreAcceptV2` (t_276e12); the first
    /// key is kept only as the representative for the single-key ReadVote and the
    /// v1 wire path. The Apply phase builds a
    /// per-shard participant ([`Self::with_per_key_replicas`]) and fans a
    /// per-replica `AccordApplyV2` (scoped to each replica's owned keys) out under
    /// per-shard quorum; the coordinator applies the keys it owns locally as one
    /// atomic write-set. Without a resolver this collapses to the single-shard
    /// case (every replica owns every key), so an RF=1 / coordinator-is-sole-
    /// replica multi-key transaction commits all keys atomically.
    pub fn new_multi(
        node_id: u64,
        replica_ids: Vec<uuid::Uuid>,
        peers: Arc<PeerManager>,
        is_leaseholder: bool,
        clock: &HybridLogicalClock,
        write_set: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Self {
        // Coerce the concrete PeerManager into the transport seam; all driver
        // logic is shared with the test-injectable `new_multi_with_transport`.
        let transport: Arc<dyn AccordTransport> = peers;
        Self::new_multi_with_transport(
            node_id,
            replica_ids,
            transport,
            is_leaseholder,
            clock,
            write_set,
        )
    }

    /// Like [`Self::new_multi`] but takes the [`AccordTransport`] seam directly,
    /// so tests can inject a mock that returns controllable per-node responses
    /// (exercising the multi-node Commit/Apply quorum logic without a network).
    #[doc(hidden)]
    pub fn new_multi_with_transport(
        node_id: u64,
        replica_ids: Vec<uuid::Uuid>,
        peers: Arc<dyn AccordTransport>,
        is_leaseholder: bool,
        clock: &HybridLogicalClock,
        write_set: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Self {
        let rf = replica_ids.len();
        assert!(rf > 0, "replica_ids must be non-empty");
        assert!(!write_set.is_empty(), "write_set must be non-empty");

        let t0 = clock.now();
        let txn_id = TxnId::new(node_id, t0);

        // Representative key for conflict ordering (the inner coordinator is
        // single-key for now); the per-key union is Phase 2.
        let key = write_set[0].0.clone();
        // Keep `mutation` = the first entry so the single-key wire path (PreAccept
        // key, v1 Apply payload) is byte-identical for a one-entry write-set.
        let mutation = write_set[0].1.clone();
        let write_set: Arc<[crate::accord::wire::WriteSetEntry]> = write_set
            .into_iter()
            .map(|(key, mutation)| crate::accord::wire::WriteSetEntry { key, mutation })
            .collect::<Vec<_>>()
            .into();

        let coordinator = AccordCoordinator::new(txn_id, t0, key, node_id, rf, is_leaseholder);

        // Identify this coordinator's own UUID from the replica list by matching
        // the node_id (derived from first 8 bytes of UUID, big-endian).
        let self_id = replica_ids
            .iter()
            .find(|id| {
                let bytes = id.as_bytes();
                u64::from_be_bytes(bytes[..8].try_into().expect("uuid is 16 bytes")) == node_id
            })
            .copied()
            // If node_id is not in replica_ids, use a nil UUID (will never match
            // any peer lookup — all sends go to the network).
            .unwrap_or(uuid::Uuid::nil());

        Self {
            coordinator,
            preaccept_fast_path_timeout: configured_preaccept_fast_path_timeout(),
            peers,
            replica_ids,
            snapshot_ts: None,
            self_id,
            mutation,
            write_set,
            read_predicate: crate::accord::wire::ReadPredicate::NotExists,
            last_read_row: None,
            local_reader: None,
            local_applier: None,
            local_accord_state: None,
            condition_gate: None,
            per_key_replicas: None,
            write_set_participants: None,
            write_blobs: None,
            staged_prefix: None,
            deadline: None,
            detached_placeholder: false,
        }
    }

    /// Supply an applier for the coordinator's own replica so it persists the
    /// mutations it coordinates (its self-send Apply RPC is unreachable).
    ///
    /// Without this the coordinator node silently lacks its own LWT writes; with
    /// it, the coordinator's storage matches the replicas' and its local
    /// generic-`IF` read agrees with them. Production wires the same
    /// engine-backed applier the replicas use.
    pub fn with_local_applier(
        mut self,
        applier: Arc<dyn crate::accord::apply::StorageApplier>,
    ) -> Self {
        self.local_applier = Some(applier);
        self
    }

    /// Override the wait for a possible fast-path PreAccept response.
    ///
    /// Production defaults to `FERROSA_ACCORD_PREACCEPT_FAST_PATH_TIMEOUT_MS`
    /// (1000 ms). Expiry never counts as a vote: the driver enters Accept only
    /// after the coordinator has already collected a valid slow quorum.
    pub fn with_preaccept_fast_path_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.preaccept_fast_path_timeout = timeout;
        self
    }

    /// Supply a reader for the coordinator's own replica (generic-`IF` path).
    ///
    /// The coordinator's self-send is unreachable over the network, so without a
    /// local reader its own replica cannot contribute to the F+1 read agreement.
    /// Production wires the same engine-backed [`StorageReader`] the replicas use.
    ///
    /// [`StorageReader`]: crate::accord::apply::StorageReader
    pub fn with_local_reader(
        mut self,
        reader: Arc<dyn crate::accord::apply::StorageReader>,
    ) -> Self {
        self.local_reader = Some(reader);
        self
    }

    /// Supply the coordinator's OWN replica state machine so its local generic-`IF`
    /// read-vote performs the same dependency-wait the remote `AccordRead` handler
    /// does (block until every conflicting `t0 < t` has `Applied` locally).
    ///
    /// The coordinator's self-send is unreachable over the network, so without this
    /// the coordinator's local read-at-`t` would skip the dep-wait and could observe
    /// a key as absent while a genuinely concurrent contender (with a smaller `t`)
    /// is still mid-apply — the concurrent `INSERT IF NOT EXISTS` double-apply.
    /// Production wires the same [`AccordState`](crate::accord::handlers::AccordState)
    /// the node's inbound handlers use, backed by the same engine as the local
    /// reader.
    pub fn with_local_accord_state(mut self, state: crate::accord::handlers::AccordState) -> Self {
        self.local_accord_state = Some(state);
        self
    }

    /// The row bytes F+1 replicas agreed on during the generic-`IF` read-vote.
    ///
    /// `Some(serialized_mutation)` when the row existed at `t`; `None` when the
    /// row was absent at `t` or for the existence path. Valid only after a
    /// successful [`Self::run_transaction`].
    pub fn last_read_row(&self) -> Option<&[u8]> {
        self.last_read_row.as_deref()
    }

    /// Set the read-vote predicate for this transaction.
    ///
    /// Defaults to [`ReadPredicate::NotExists`](crate::accord::wire::ReadPredicate)
    /// (`INSERT IF NOT EXISTS`). For a generic `IF col=val`, the router supplies
    /// [`ReadPredicate::ReadRow`](crate::accord::wire::ReadPredicate) carrying the
    /// `keyspace`/`table` so replicas read the row at `t` and return its bytes.
    pub fn with_read_predicate(mut self, predicate: crate::accord::wire::ReadPredicate) -> Self {
        self.read_predicate = predicate;
        self
    }

    /// Attach a PostgreSQL snapshot timestamp for replica-side stale-snapshot
    /// validation. This is specific to PostgreSQL; CQL transactions leave it unset.
    pub fn with_postgres_snapshot(mut self, snapshot_ts: Timestamp) -> Self {
        self.snapshot_ts = Some(snapshot_ts);
        self
    }

    /// Supply the generic-`IF` condition gate.
    ///
    /// `gate(Some(row_bytes))` / `gate(None)` is called in the read-vote phase
    /// with the F+1-agreed row at `t` (or `None` if absent). It must return
    /// `true` iff the IF predicate holds (the write should apply). When it
    /// returns `false`, [`Self::run_transaction`] aborts with
    /// [`AccordDriverError::ConditionNotMet`] carrying the agreed row bytes —
    /// BEFORE the Apply phase — so a failing `IF col=val` never persists its
    /// mutation. This is the linearizable-LWT gate; see the field docs on
    /// `condition_gate`.
    ///
    /// The router wraps the canonical `ferrosa-cql` `eval_if_conditions` here so
    /// there is no forked evaluator.
    pub fn with_condition_gate(mut self, gate: ConditionGate) -> Self {
        self.condition_gate = Some(gate);
        self
    }

    /// Apply this write only if it executes, and is durably committed on a
    /// quorum, before `deadline` (see [`crate::accord::deadline`]). `clock` is
    /// the coordinator's own; every replica judges by its own.
    ///
    /// Only a single-key write can carry a deadline: a multi-key one is refused
    /// by [`Self::run_transaction`].
    pub fn with_deadline(mut self, deadline: WriteDeadline, clock: DeadlineClock) -> Self {
        self.deadline = Some((deadline, clock));
        self
    }

    /// Refuse the transaction when `t` is not before its deadline or this
    /// coordinator's clock has reached it.
    fn check_deadline(&self, t: &Timestamp) -> Result<(), AccordDriverError> {
        match &self.deadline {
            Some((deadline, clock)) if !clock.allows(*deadline, t) => {
                Err(AccordDriverError::DeadlineExceeded)
            }
            _ => Ok(()),
        }
    }

    /// Wait for the answers to a voting step, but not past the deadline.
    ///
    /// Once this coordinator's clock has reached the deadline, the check that
    /// follows the step refuses the write whatever else is answered, and only
    /// this coordinator could send its Apply. So the write is missed already,
    /// and waiting on, for a replica that is silent, would hold its key until
    /// the RPC times out. The steps in flight are refused where they arrive.
    async fn before_deadline<T>(
        &self,
        answers: impl std::future::Future<Output = T>,
    ) -> Result<T, AccordDriverError> {
        let Some((deadline, clock)) = &self.deadline else {
            return Ok(answers.await);
        };
        tokio::select! {
            biased;
            answers = answers => Ok(answers),
            () = clock.wait_until_reached(*deadline) => Err(AccordDriverError::DeadlineExceeded),
        }
    }

    /// Refuse a deadline this transaction or one of its replicas cannot honour.
    ///
    /// A replica whose capabilities are unknown has never connected here. It
    /// cannot vote until it does, and the first frame it could not read would
    /// drop the connection instead of being voted on, so it is not a reason to
    /// refuse while a quorum of capable replicas is up.
    async fn check_deadline_support(&self) -> Result<(), AccordDriverError> {
        if self.deadline.is_none() {
            return Ok(());
        }
        if self.write_set.len() != 1 || self.snapshot_ts.is_some() {
            return Err(AccordDriverError::Codec(
                "a write deadline covers exactly one partition".into(),
            ));
        }
        for &replica in self.replica_ids.iter().filter(|&&id| id != self.self_id) {
            if self.peers.supports_accord_deadline(replica).await == Some(false) {
                return Err(AccordDriverError::DeadlineUnsupported { replica });
            }
        }
        Ok(())
    }

    /// Encode one voting step, inside a deadline frame when this write has one.
    fn step_message<P: serde::Serialize>(
        &self,
        payload: P,
        plain: impl FnOnce(Bytes) -> Message,
        with_deadline: impl FnOnce(P) -> DeadlineStep,
    ) -> Result<Message, AccordDriverError> {
        let codec = |e: bincode::Error| AccordDriverError::Codec(e.to_string());
        match &self.deadline {
            None => Ok(plain(Bytes::from(
                bincode::serialize(&payload).map_err(codec)?,
            ))),
            Some((deadline, _)) => {
                let framed = DeadlinePayload {
                    deadline: *deadline,
                    key: self.coordinator.key.clone(),
                    step: with_deadline(payload),
                };
                Ok(Message::AccordDeadline(Bytes::from(
                    bincode::serialize(&framed).map_err(codec)?,
                )))
            }
        }
    }

    /// Supply the per-key replica resolver for multi-shard fan-out (ADR-021).
    ///
    /// `resolve(key)` returns the replica host-ids that own `key`. With it set,
    /// the apply phase builds a multi-shard participant
    /// ([`ParticipantSet::from_per_key`](crate::accord::shard_quorum::ParticipantSet::from_per_key))
    /// and scopes each replica's `AccordApplyV2` to only the keys it owns.
    /// Production wires `WritePath::replicas_for_key`; `None` keeps the
    /// single-shard default. See the field docs on `per_key_replicas`.
    #[allow(clippy::type_complexity)]
    pub fn with_per_key_replicas(
        mut self,
        resolve: Arc<dyn Fn(&[u8]) -> Vec<uuid::Uuid> + Send + Sync>,
    ) -> Self {
        // Materialize the per-entry sets NOW, by POSITION, so the driver's per-entry lookups
        // never need the key bytes again. Behaviour is unchanged: for every write-set entry
        // this is exactly `resolve(entry.key)`. The byte-keyed closure is retained only for
        // the single marker-key lookup in `snapshot_marker_replicas`, whose key is a
        // `&'static` const — not a per-key copy.
        self.write_set_participants = Some(
            self.write_set
                .iter()
                .map(|e| resolve(&e.key))
                .collect::<Vec<_>>()
                .into(),
        );
        self.per_key_replicas = Some(resolve);
        self
    }

    /// Set the per-write-set-entry replica sets DIRECTLY, by POSITION.
    ///
    /// The counterpart of [`Self::with_per_key_replicas`] for a caller that has ALREADY
    /// resolved each entry: the PostgreSQL commit path resolves every conflict key during its
    /// single walk (`resolve_driven_key`), so it hands the sets in aligned with the write-set
    /// and never builds a keyed index at all — no conflict key is stored a second time.
    ///
    /// `sets` MUST hold one entry per write-set entry, in write-set order; a misaligned call
    /// is refused loudly rather than scoping an Apply frame to the wrong keys.
    ///
    /// # Panics
    ///
    /// Panics if `sets.len() != self.write_set.len()` (a caller bug, never a runtime input).
    pub fn with_per_key_replica_sets_by_position(mut self, sets: Vec<Vec<uuid::Uuid>>) -> Self {
        assert_eq!(
            sets.len(),
            self.write_set.len(),
            "per-key replica sets must be one per write-set entry, in write-set order \
             ({} sets for {} entries)",
            sets.len(),
            self.write_set.len()
        );
        self.write_set_participants = Some(sets.into());
        self
    }

    /// Stage this transaction's write-set mutation payloads locally and read them
    /// back on demand, instead of holding them all resident through the commit.
    ///
    /// The driver already stores EMPTY payloads in `write_set` when the caller
    /// staged the bytes (see `drive_accord`); this wires the staging file the Apply
    /// phase reads them from. Keys are unaffected — they are the routing index and
    /// stay in memory.
    pub fn with_spilled_write_set(
        mut self,
        blobs: Arc<ferrosa_storage::write_set_spill::WriteSetSpill>,
    ) -> Self {
        self.write_blobs = Some(blobs);
        self.staged_prefix = None;
        self
    }

    /// Mark only the LEADING `staged_prefix` write-set entries as staged in the spill set by
    /// [`Self::with_spilled_write_set`], leaving entries at/after it to carry their (empty)
    /// resident payload. Used by `commit_postgres`, which appends the barrier/marker protocol
    /// keys AFTER the staged payloads, so the two markers are never read back from the spill.
    pub fn with_staged_prefix(mut self, staged_prefix: usize) -> Self {
        self.staged_prefix = Some(staged_prefix);
        self
    }

    /// The payload for write-set entry `index`: a slice of the spill's memory map for a
    /// STAGED entry (`index < staged_prefix`), else the entry's resident bytes.
    ///
    /// A staged index that is out of range FAILS LOUD; a resident entry at/after the staged
    /// prefix (a protocol marker, empty by construction) reads its own field. Never a silent
    /// empty read for a payload that SHOULD have been staged.
    fn write_set_payload(&self, index: usize) -> Result<&[u8], AccordDriverError> {
        if let Some(blobs) = &self.write_blobs {
            if index < self.staged_prefix.unwrap_or(usize::MAX) {
                return blobs
                    .entry(index)
                    .map_err(|e| AccordDriverError::Codec(e.to_string()));
            }
        }
        self.write_set
            .get(index)
            .map(|entry| entry.mutation.as_slice())
            .ok_or_else(|| {
                AccordDriverError::Codec(format!(
                    "write-set index {index} is out of range ({} entries)",
                    self.write_set.len()
                ))
            })
    }

    /// The encoded mutation payload for write-set entry `index`, as an **owned** copy.
    ///
    /// Reads the staged bytes when the write-set is spilled, else clones the resident
    /// entry. This is the owned accessor, kept for the two paths that still need owned
    /// bytes: a RESIDENT write-set (small; the bytes are already in RAM) and the
    /// no-state-machine applier fallback, which persists but cannot borrow. The
    /// production local apply of a STAGED write-set does NOT use it — see below.
    ///
    /// # Why the local apply can borrow — a superseded claim
    ///
    /// A previous revision recorded the owned read-back as *structurally required*,
    /// because `crate::accord::handlers::on_state_machine` demands
    /// `F: FnOnce(&mut AccordStateMachine) -> R + Send + 'static`. That claim was wrong
    /// (commit 30a776eb, superseded here). The `'static` bound constrains the closure's
    /// **captures**, not the payload representation, and an `Arc<WriteSetSpill>` IS
    /// `'static`: a closure can OWN the `Arc` and borrow the mapping INSIDE its body.
    /// That is compile-verified by `apply.rs`'s
    /// `an_arc_owned_by_the_static_closure_lets_the_mapping_be_borrowed_inside`, against
    /// the very bound `on_state_machine` imposes.
    ///
    /// So `apply_phase_within` hands the `Arc<WriteSetSpill>` into the closure and
    /// borrows the mapping inside, applying through
    /// `AccordStateMachine::handle_apply_writeset_borrowed` — the same borrow the
    /// per-peer fan-out already takes via [`Self::borrowed_write_set_entries`]. No owned
    /// `Vec<u8>` is materialized per entry on that path.
    fn entry_mutation(&self, index: usize) -> Result<Vec<u8>, AccordDriverError> {
        Ok(self.write_set_payload(index)?.to_vec())
    }

    /// The representative (first) write-set entry's payload, for the single-key v1
    /// Apply wire. `self.mutation` is the resident representative; when the write-set
    /// is staged it is EMPTY, so read entry 0 back from local temp storage instead.
    fn representative_mutation(&self) -> Result<Vec<u8>, AccordDriverError> {
        match &self.write_blobs {
            Some(_) => Ok(self.write_set_payload(0)?.to_vec()),
            None => Ok(self.mutation.clone()),
        }
    }

    /// Whether `replica` owns the write-set entry at `index`, under the current resolver.
    ///
    /// Keyed by POSITION, not by the key BYTES: the per-entry replica sets are aligned with
    /// [`Self::write_set`] (see [`Self::write_set_participants`]), so an immutable conflict key
    /// is never stored a second time just to answer this. With no resolver this is the
    /// single-shard default — every replica owns every key (returns `true`).
    fn replica_owns_index(&self, replica: uuid::Uuid, index: usize) -> bool {
        match &self.write_set_participants {
            Some(sets) => sets.get(index).is_some_and(|s| s.contains(&replica)),
            None => true,
        }
    }

    /// Borrow the `(key, mutation)` bytes of every write-set entry for which `own` (called
    /// with the entry's POSITION) returns true, in write-set order.
    ///
    /// The keys are already resident, and a STAGED payload resolves to a slice of the
    /// spill's memory map ([`ferrosa_storage::write_set_spill::WriteSetSpill::entry`]),
    /// so the returned vector copies NOTHING: it holds borrows into `self` and the
    /// caller writes each entry's bytes into the wire frame exactly once. The old
    /// shape resolved every entry to an owned `Vec<u8>` first (one allocation and one
    /// copy per entry) and THEN serialized, paying the per-entry payload copy twice.
    ///
    /// Fails loud on a staged index that is out of range: a missing payload must never
    /// be silently skipped out of the frame.
    fn borrowed_write_set_entries<F>(
        &self,
        own: F,
    ) -> Result<BorrowedWriteSetEntries<'_>, AccordDriverError>
    where
        F: Fn(usize) -> bool,
    {
        self.write_set
            .iter()
            .enumerate()
            .filter(|(index, _)| own(*index))
            .map(|(index, e)| {
                let mutation: &[u8] = self.write_set_payload(index)?;
                Ok((e.key.as_slice(), mutation))
            })
            .collect()
    }

    /// Whether every replica this fan-out contacts owns EVERY key in the
    /// write-set, so the per-peer `AccordApplyV2` payload is provably IDENTICAL
    /// for every peer and can be built, serialized and shared ONCE.
    ///
    /// With no per-key resolver this is the single-shard default — every replica
    /// owns every key. With a resolver it holds when every key resolves to the
    /// SAME replica set and that set contains every replica the fan-out dials.
    /// Callers must NOT assume it in general: a token-aware ring with `RF < node
    /// count` resolves different keys to different replica sets, and then each
    /// peer's payload is genuinely its own scope, which is why the fan-out keeps
    /// the per-peer build when this returns false.
    fn apply_payload_is_uniform(&self) -> bool {
        let Some(sets) = &self.write_set_participants else {
            return true;
        };
        let mut reference: Option<&Vec<uuid::Uuid>> = None;
        for set in sets.iter() {
            match &reference {
                None => reference = Some(set),
                Some(first) => {
                    // Set equality, order-independent: the resolver returns host ids
                    // in ring order, which need not be stable across keys.
                    if set.len() != first.len() || !set.iter().all(|id| first.contains(id)) {
                        return false;
                    }
                }
            }
        }
        match reference {
            Some(first) => self.replica_ids.iter().all(|id| first.contains(id)),
            // Empty write-set: nothing to scope, so the (empty) payload is uniform.
            None => true,
        }
    }

    /// Build the participant set for this transaction's write-set: per-key
    /// replica sets via the resolver (genuine multi-shard) when present, else the
    /// single-shard default (every key → the full replica list).
    fn participant_set(&self) -> crate::accord::shard_quorum::ParticipantSet {
        match &self.write_set_participants {
            Some(sets) => crate::accord::shard_quorum::ParticipantSet::from_per_key(sets),
            None => self.single_shard_participant(),
        }
    }

    /// Build the per-replica `AccordApplyV2` messages for the Apply fan-out: each
    /// replica's payload carries ONLY the write-set entries for keys it owns
    /// (the coordinator scopes; the replica trusts and applies what it received).
    /// Keyed by replica host-id, covering every id in `replica_ids`.
    // Superseded in production by `apply_fanout_bounded` (one replica's payload
    // resident at a time); retained for the wire-scoping tests.
    #[cfg(test)]
    fn apply_v2_messages(
        &self,
    ) -> Result<std::collections::HashMap<uuid::Uuid, Message>, AccordDriverError> {
        let txn_id = self.coordinator.txn_id;
        let mut out = std::collections::HashMap::with_capacity(self.replica_ids.len());
        for &peer in &self.replica_ids {
            let writes: Vec<crate::accord::wire::WriteSetEntry> = self
                .write_set
                .iter()
                .enumerate()
                .filter(|(index, _)| self.replica_owns_index(peer, *index))
                .map(|(_, e)| e)
                .cloned()
                .collect();
            let payload = crate::accord::wire::ApplyV2Payload { txn_id, writes };
            let bytes = bincode::serialize(&payload)
                .map_err(|e| AccordDriverError::Codec(e.to_string()))?;
            out.insert(peer, Message::AccordApplyV2(Bytes::from(bytes)));
        }
        Ok(out)
    }

    /// Build the Apply-phase payload bytes for this transaction.
    ///
    /// The payload carries the encoded **mutation** as `result_data` — NOT the
    /// Accord partition key. Each replica decodes `result_data` as a commit-log
    /// `Mutation` and writes it to local storage; passing the key here would be
    /// a phantom write (storage applier would fail to decode, or worse, persist
    /// nothing). See `state_machine::handle_apply` for the consuming side.
    fn apply_payload_bytes(&self) -> Result<Vec<u8>, AccordDriverError> {
        use crate::accord::wire::ApplyPayload;
        let apply_payload = ApplyPayload {
            txn_id: self.coordinator.txn_id,
            // The single-key path is the one-entry degenerate case; the representative
            // mutation is read through the same staged/resident split the multi-key
            // Apply uses, so a staged write-set is served identically.
            result_data: self.representative_mutation()?,
        };
        bincode::serialize(&apply_payload).map_err(|e| AccordDriverError::Codec(e.to_string()))
    }

    /// The multi-key Apply payload for this transaction: the full write-set the
    /// coordinator (and, once Phase 2 wires fan-out, each replica) applies. The
    /// coordinator's own-replica Apply iterates `writes`; the single-key path is
    /// the degenerate one-entry case. This is the canonical in-memory form that
    /// Phase 2 will serialize onto [`Message::AccordApplyV2`](ferrosa_net::Message).
    ///
    /// The production fan-out now builds per-replica payloads via
    /// [`Self::apply_v2_messages`]; this whole-write-set form is retained for
    /// tests asserting the degenerate single-key shape.
    #[cfg(test)]
    fn apply_v2_payload(&self) -> crate::accord::wire::ApplyV2Payload {
        crate::accord::wire::ApplyV2Payload {
            txn_id: self.coordinator.txn_id,
            writes: self.write_set.to_vec(),
        }
    }

    /// Finalize this transaction as a *no-write* commit across the cluster after
    /// the IF condition was found NOT to hold.
    ///
    /// A failed-IF LWT still committed (Accord ordered it), so on every replica
    /// it sits in `Committed` with a pending mutation it will never apply. Left
    /// there, it is a phantom dependency: a *later* transaction reading the same
    /// key at `t' > t` would dep-wait on it until timeout. We therefore broadcast
    /// an `Apply` carrying an EMPTY payload, which `handle_apply` treats as a
    /// no-write finalize — it advances the txn to `Applied`, wakes dep-waiters,
    /// and GCs the conflict index WITHOUT writing any row.
    ///
    /// Not a correctness gate for THIS txn (which is already aborting), so the
    /// caller does not wait for the remote half: the local replica is finalized
    /// before returning, and the remote fan-out runs detached, retrying each
    /// replica until it acks (see [`deliver_no_write_finalize`]).
    async fn finalize_no_write(&self) {
        self.finalize_no_write_locally().await;
        tokio::spawn(self.no_write_fanout());
    }

    /// Finalize the coordinator's own replica state machine as a no-write (its
    /// self-send is unreachable). Empty payload => no-write finalize.
    ///
    /// Routed through [`crate::accord::handlers::on_state_machine`] like every
    /// other state-machine access from async code: `handle_apply` fsyncs the
    /// protocol log while holding the state machine's mutex, which must not
    /// happen on an async worker.
    async fn finalize_no_write_locally(&self) {
        if let Some(local_sm) = &self.local_accord_state {
            let txn_id = self.coordinator.txn_id;
            crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                sm.handle_apply(txn_id, Vec::new())
            })
            .await;
        }
    }

    /// The remote half of [`Self::finalize_no_write`]: an empty-payload `Apply`
    /// to every remote replica. Owns everything it needs, so a caller that must
    /// not wait on it (see [`Self::run_transaction`]) can spawn it.
    fn no_write_fanout(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        use crate::accord::wire::ApplyPayload;
        let txn_id = self.coordinator.txn_id;
        let peers = Arc::clone(&self.peers);
        let remotes: Vec<uuid::Uuid> = self
            .replica_ids
            .iter()
            .copied()
            .filter(|&id| id != self.self_id)
            .collect();

        async move {
            let payload = ApplyPayload {
                txn_id,
                result_data: Vec::new(),
            };
            let bytes = match bincode::serialize(&payload) {
                Ok(b) => b,
                Err(e) => {
                    tracing::error!(txn_id = ?txn_id, error = %e, "accord: encode no-write finalize failed");
                    return;
                }
            };
            let msg = Message::AccordApply(Bytes::from(bytes));
            let undelivered =
                deliver_no_write_finalize(&peers, remotes, &msg, txn_id, NO_WRITE_FINALIZE_RETRY)
                    .await;
            if !undelivered.is_empty() {
                tracing::error!(
                    txn_id = ?txn_id,
                    replicas = ?undelivered,
                    attempts = NO_WRITE_FINALIZE_RETRY.attempts,
                    "accord: no-write finalize never reached these replicas; each keeps the \
                     transaction as a pending conflict, so reads and snapshot barriers on its \
                     keys there will dep-wait and abstain until it is recovered"
                );
            }
        }
    }

    /// Run the full Accord protocol for this transaction.
    ///
    /// Returns the committed `(t, deps)` on success.
    ///
    /// # Phase 1 — PreAccept
    ///
    /// Send `PreAccept` to all remote replicas in parallel, collect responses,
    /// feed each to `AccordCoordinator::handle_preaccept_ok`.  Stop as soon as
    /// a quorum decision (`FastPathCommit` or `NeedAccept`) is reached.
    ///
    /// # Phase 2 — Accept (slow path only)
    ///
    /// If phase 1 decides `NeedAccept`, send `Accept` to all remote replicas,
    /// collect `AcceptOK` responses, stop on `SlowPathCommit`.
    ///
    /// # Phase 3 — Commit
    ///
    /// Broadcast `Commit` to all replicas and wait for F+1 `CommitOK` responses.
    ///
    /// # Phase 4 — Read-vote (Gap 4: linearizable IF-condition read)
    ///
    /// Send `ReadVote` to all replicas. Each replica reads the current row value
    /// within the agreed epoch (at timestamp `t`, after all deps have applied)
    /// and votes whether the IF condition holds. The coordinator collects F+1
    /// matching votes to determine `[applied]`.
    ///
    /// # Phase 5 — Apply (Gap 5: dep-wait + storage write)
    ///
    /// Broadcast `Apply` to all replicas (carrying the mutation). Wait for F+1
    /// `ApplyOK` responses before returning the LWT outcome to the caller.
    ///
    /// # Failing before Apply
    ///
    /// A transaction that fails in phases 1-4 is finalized as a no-write on
    /// every replica: locally before the error is returned, and on the remote
    /// replicas by a spawned fan-out. By then it may be
    /// `PreAccepted`, `Accepted` or `Committed` on any replica, and no other
    /// node will ever finish it, so left alone it would sit in the conflict
    /// index for good: every later read-vote on its keys would dep-wait on it,
    /// time out and abstain. Nothing has been written yet (the mutation travels
    /// only in the Apply phase), so a no-write finalize is the true outcome.
    ///
    /// # Cancellation safety (t_7f4b2649)
    ///
    /// The protocol runs on its own task, NOT inside the caller's future. A caller
    /// may stop waiting at any time -- a `tokio::time::timeout`, a dropped client
    /// connection, the PostgreSQL advisory-lock renewal giving up at its fence
    /// deadline -- and once this coordinator has committed locally, nobody else can
    /// finish the transaction: the mutation exists only here, and no recovery path
    /// drives a dependency whose coordinator went silent. If dropping the caller's
    /// future also dropped the protocol, the in-flight Commit/Apply sends were
    /// cancelled with it and the transaction was stranded `Committed` on this node
    /// and `Accepted` on its peers; every later read on its keys then dep-waited on
    /// it and abstained, forever. Detached, the protocol always reaches its outcome
    /// (Apply, or the no-write finalize of a failure) on every replica it can reach;
    /// a caller that stops waiting only loses the reply.
    ///
    /// When the run completes, the driver (with its [`Self::last_read_row`]) is
    /// restored into `self`. If the caller stopped waiting, `self` holds an inert
    /// placeholder that refuses to run.
    pub async fn run_transaction(
        &mut self,
    ) -> Result<(Timestamp, HashSet<TxnId>), AccordDriverError> {
        self.run_journaled(None).await
    }

    pub(crate) async fn run_journaled(
        &mut self,
        journal: Option<
            Arc<dyn ferrosa_storage::accord::transaction_committer::PrivateCreateJournal>,
        >,
    ) -> Result<(Timestamp, HashSet<TxnId>), AccordDriverError> {
        use tracing::Instrument;
        if self.detached_placeholder {
            return Err(AccordDriverError::Network(format!(
                "accord: transaction {:?} is already running detached from an earlier caller \
                 that stopped waiting; this placeholder cannot run it again",
                self.coordinator.txn_id
            )));
        }
        let placeholder = self.placeholder_for_detached_run();
        let mut driver = std::mem::replace(self, placeholder);
        let protocol = tokio::spawn(
            async move {
                let outcome = driver.run_transaction_to_outcome(journal.as_deref()).await;
                (driver, outcome)
            }
            .instrument(tracing::Span::current()),
        );
        match protocol.await {
            Ok((driver, outcome)) => {
                *self = driver;
                outcome
            }
            Err(join_error) if join_error.is_panic() => {
                std::panic::resume_unwind(join_error.into_panic())
            }
            Err(join_error) => Err(AccordDriverError::Network(format!(
                "accord: transaction {:?} coordinator task was cancelled (runtime shutting \
                 down?): {join_error}",
                self.coordinator.txn_id
            ))),
        }
    }

    /// The inert stand-in [`Self::run_transaction`] leaves in the caller's driver
    /// while the real one runs detached. It names the same transaction (so
    /// [`Self::txn_id`] still answers) and shares only reference-counted handles.
    fn placeholder_for_detached_run(&self) -> Self {
        let inner = &self.coordinator;
        Self {
            coordinator: AccordCoordinator::new(
                inner.txn_id,
                inner.t0,
                inner.key.clone(),
                inner.node_id,
                inner.rf,
                false,
            ),
            preaccept_fast_path_timeout: self.preaccept_fast_path_timeout,
            peers: Arc::clone(&self.peers),
            replica_ids: self.replica_ids.clone(),
            snapshot_ts: self.snapshot_ts,
            self_id: self.self_id,
            mutation: Vec::new(),
            write_set: Arc::clone(&self.write_set),
            read_predicate: self.read_predicate.clone(),
            last_read_row: None,
            local_reader: None,
            local_applier: None,
            local_accord_state: None,
            condition_gate: None,
            per_key_replicas: None,
            write_set_participants: None,
            write_blobs: None,
            staged_prefix: None,
            deadline: None,
            detached_placeholder: true,
        }
    }

    /// The body of [`Self::run_transaction`], run on the detached task.
    async fn run_transaction_to_outcome(
        &mut self,
        journal: Option<&dyn ferrosa_storage::accord::transaction_committer::PrivateCreateJournal>,
    ) -> Result<(Timestamp, HashSet<TxnId>), AccordDriverError> {
        let profile = std::env::var_os("FERROSA_PG_COMMIT_PROFILE").is_some();
        let write_set_len = self.write_set.len();
        // Nothing is registered anywhere yet, so there is nothing to finalize.
        self.check_deadline_support().await?;
        self.check_deadline(&self.coordinator.t0)?;
        let t_order = profile.then(std::time::Instant::now);
        let identity = if let Some(j) = journal {
            let data = bincode::serialize(&(
                self.coordinator.txn_id,
                self.coordinator.t0,
                &self.replica_ids,
            ))
            .map_err(|e| AccordDriverError::Codec(e.to_string()))?;
            j.bind(&data).await.map_err(AccordDriverError::Network)?;
            data
        } else {
            Vec::new()
        };
        let (commit_t, commit_deps) = match self.order_and_gate(journal).await {
            Ok(ordered) => ordered,
            Err(e) => {
                // ConditionNotMet has already been finalized where it was decided.
                if !matches!(e, AccordDriverError::ConditionNotMet { .. }) {
                    // A missed deadline is an answer the client asked for, not
                    // a fault, so it must not fill the log.
                    if !matches!(e, AccordDriverError::DeadlineExceeded) {
                        tracing::warn!(
                            txn_id = ?self.coordinator.txn_id,
                            error = %e,
                            "accord: transaction failed before Apply; finalizing it as a \
                             no-write so it cannot block later reads on its keys"
                        );
                    }
                    // The local replica is finalized before we return. The remote
                    // fan-out is not awaited: a replica holds its reply until the
                    // txn is Applied or its own bounded wait expires, and on this
                    // path the cluster is already slow or failing, so waiting
                    // would add that bound to every failed transaction's latency.
                    // Each remote failure is logged by the fan-out itself.
                    self.finalize_no_write_locally().await;
                    tokio::spawn(self.no_write_fanout());
                }
                return Err(e);
            }
        };
        let order_ns = t_order.map(|t| t.elapsed().as_nanos() as u64);
        let t_apply = profile.then(std::time::Instant::now);
        if let Some(j) = journal {
            // Ordering alone cannot authorize an Apply. Raft fences the exact
            // post-validation payload against a concurrent recovery abort.
            let frozen = self.freeze_private_create(commit_t, &commit_deps)?;
            j.seal(&identity, &frozen)
                .await
                .map_err(AccordDriverError::Network)?;
            return Ok((commit_t, commit_deps));
        }
        let apply_result = self.apply_phase(commit_t, commit_deps).await;
        if let (Some(t_apply), Some(order_ns)) = (t_apply, order_ns) {
            tracing::info!(
                keys = write_set_len,
                order_ms = order_ns as f64 / 1_000_000.0,
                apply_ms = t_apply.elapsed().as_millis() as u64,
                "run_transaction attribution"
            );
        }
        apply_result
    }

    /// Bounded record of one private CREATE. Borrow staged frames from
    /// their mapping and encode them once, with the original replica assignments.
    fn freeze_private_create(
        &self,
        t: Timestamp,
        deps: &HashSet<TxnId>,
    ) -> Result<Vec<u8>, AccordDriverError> {
        use crate::accord::wire::CommitPayload;
        use bincode::Options;
        let commit = CommitPayload {
            txn_id: self.coordinator.txn_id,
            t0: self.coordinator.t0,
            t,
            deps: deps.iter().copied().collect(),
        };
        let mut buf = Vec::new();
        let encode_error = |e: bincode::Error| AccordDriverError::Codec(e.to_string());
        let limit = crate::accord::transaction_commit::CREATE_LIMIT;
        let options = || {
            bincode::DefaultOptions::new()
                .with_fixint_encoding()
                .with_limit(limit)
        };
        options()
            .serialize_into(&mut buf, &commit)
            .map_err(encode_error)?;
        for (i, entry) in self.write_set.iter().enumerate() {
            let owners: Vec<_> = self
                .replica_ids
                .iter()
                .copied()
                .filter(|p| self.replica_owns_index(*p, i))
                .collect();
            let payload = self.write_set_payload(i)?;
            let row = (owners, entry.key.as_slice(), payload);
            let size = options().serialized_size(&row).map_err(encode_error)?;
            if size + buf.len() as u64 > limit {
                return Err(AccordDriverError::Codec(
                    "private CREATE exceeds the recovery record budget".into(),
                ));
            }
            options()
                .serialize_into(&mut buf, &row)
                .map_err(encode_error)?;
        }
        Ok(buf)
    }

    /// Phases 1-4 of [`Self::run_transaction`]: order the transaction
    /// (PreAccept, Accept, Commit) and gate it on its IF condition (read-vote).
    /// Returns the committed `(t, deps)` once the transaction may apply.
    async fn order_and_gate(
        &mut self,
        journal: Option<&dyn ferrosa_storage::accord::transaction_committer::PrivateCreateJournal>,
    ) -> Result<(Timestamp, HashSet<TxnId>), AccordDriverError> {
        use crate::accord::wire::{
            AcceptOkPayload, AcceptPayload, CommitOkPayload, CommitPayload, LegacyAcceptOkPayload,
            PreAcceptOkPayload, PreAcceptPayload, PreAcceptV2PayloadBorrowed, ReadVoteOkPayload,
            ReadVotePayload,
        };

        // Residency attribution (see `FERROSA_PG_COMMIT_PROFILE`): a live-heap probe
        // at each ordering phase boundary, so the bytes that appear between the
        // driver's `drive.write_set_built` and `apply_phase.entry` are attributed to
        // the phase that caused them — the PreAccept key clone + local conflict-index
        // registration, the per-phase wire payloads, the Accept/Commit fan-out —
        // rather than guessed at. `apply_phase.entry` (Phase 5) is the next boundary.
        let residency_profile = txn_profile_enabled() && ferrosa_common::mem_probe::installed();
        macro_rules! residency {
            ($phase:expr) => {
                if residency_profile {
                    tracing::info!(
                        phase = $phase,
                        keys = self.write_set.len(),
                        live_mib = ferrosa_common::mem_probe::live_mib(),
                        "accord order residency"
                    );
                }
            };
        }
        residency!("order.entry");

        // Multi-key execution is wired end to end: PreAccept fans `AccordPreAcceptV2`
        // (all keys) so each replica unions dependencies across the whole write-set
        // (t_276e12), and the Apply phase fans a per-replica `AccordApplyV2` (scoped
        // to each replica's owned keys) under a per-shard participant, each replica
        // applying its whole write-set atomically. The representative `key` below is
        // used only for the single-key ReadVote (LWT IF-read) and v1 wire paths.
        let txn_id = self.coordinator.txn_id;
        let t0 = self.coordinator.t0;
        let key = self.coordinator.key.clone();
        let _rf = self.coordinator.rf; // available for future quorum checks

        // ------------------------------------------------------------------
        // Phase 1: PreAccept fanout
        // ------------------------------------------------------------------

        // Single-key keeps the v1 `AccordPreAccept` wire (byte-identical). Multi-key
        // sends `AccordPreAcceptV2` carrying every key, so each replica registers
        // the txn under all of them and returns the UNION of dependencies across
        // keys — serializing transactions that overlap on a non-first key (t_276e12).
        let pa_msg = if self.write_set.len() == 1 && self.snapshot_ts.is_none() {
            let pa_payload = PreAcceptPayload {
                txn_id,
                t0,
                key: key.clone(),
                ballot: BallotNumber(0),
                epoch: 0,
            };
            self.step_message(
                pa_payload,
                Message::AccordPreAccept,
                DeadlineStep::PreAccept,
            )?
        } else {
            // The PreAcceptV2 key list BORROWS the driver's write-set keys: a key is
            // immutable, write-once bytes that are only read here and written to the wire,
            // so nothing owns a second copy of it. `keys` is one small slice-of-slices
            // buffer; `PreAcceptV2PayloadBorrowed` serializes BYTE-IDENTICALLY to the owned
            // `PreAcceptV2Payload` the replica decodes (see
            // `wire::tests::borrowed_preaccept_v2_keys_serialize_byte_identically`), so the
            // wire format does not move. The owned form cloned one key buffer per conflict
            // key — the `order.preaccept_v2_keys` attribution site.
            let site = ferrosa_common::mem_probe::enter_site(
                ferrosa_common::mem_probe::SITE_ORDER_PREACCEPT_KEYS,
            );
            let keys: Vec<&[u8]> = self.write_set.iter().map(|w| w.key.as_slice()).collect();
            ferrosa_common::mem_probe::exit_site(site);
            let pa_payload = PreAcceptV2PayloadBorrowed {
                txn_id,
                t0,
                keys: &keys,
                ballot: BallotNumber(0),
                epoch: 0,
                snapshot_ts: self.snapshot_ts,
            };
            let pa_bytes = bincode::serialize(&pa_payload)
                .map_err(|e| AccordDriverError::Codec(e.to_string()))?;
            Message::AccordPreAcceptV2(Bytes::from(pa_bytes))
        };

        let mut decision = CoordinatorDecision::Pending;

        // The coordinator is itself a replica for these keys in the common case
        // (the node serving the request is a replica). It must process its OWN
        // PreAccept LOCALLY — registering the txn under every key and computing
        // real deps, exactly as a remote replica's handler does — and MUST NOT
        // send PreAccept to itself: a node is never in its own peer map, so the
        // self-send fails "unknown peer" and (at RF=1) loses the only vote,
        // stalling the fast-path at `Pending` → "Accord quorum unavailable". This
        // mirrors the self-handling the Commit/Apply phases already do
        // (`record_node_ack(self_id)` + filtering self from the fan-out).
        let self_is_replica =
            self.self_id != uuid::Uuid::nil() && self.replica_ids.contains(&self.self_id);
        let has_remote_replica = self.replica_ids.iter().any(|&p| p != self.self_id);
        // Process our OWN PreAccept locally when we are a replica — a node is never
        // in its own peer map, so a self-send fails "unknown peer" and loses the
        // coordinator's vote. The coordinator is a replica in the common case (the
        // node serving the request), so this is the norm, not an edge case.
        //
        // The self-vote is required for LIVENESS whenever `fast_quorum_size(rf)`
        // equals the full replica count (RF≥3): the coordinator gathers only the
        // RF-1 REMOTE votes, so if they all AGREE the driver can neither fast-commit
        // (needs all RF, i.e. the coordinator's own vote too) nor slow-path (no
        // disagreement) — it stalls at `Pending` → "Accord quorum unavailable". The
        // self-vote supplies the missing RF-th vote.
        //
        // The one case we must NOT self-vote is when it would SHORT-CIRCUIT the
        // remote fan-out: at RF=2, `fast_quorum_size(2) == 1`, so a lone local vote
        // fast-paths and skips telling the remote replica — which breaks the LWT
        // ReadVote dep-wait serialization (the remote must register the txn to
        // serialize concurrent INSERT IF NOT EXISTS). RF=1 has no remote to skip, so
        // the sole-replica self-vote is always correct. Hence: self-vote when we are
        // the sole replica OR when `fast_quorum_size(rf) > 1` (RF≥3), where the
        // self-vote can never reach quorum alone and the fan-out always runs.
        let self_vote_cannot_short_circuit =
            !has_remote_replica || fast_quorum_size(self.coordinator.rf) > 1;
        let postgres_snapshot_transaction = self.snapshot_ts.is_some()
            || matches!(
                self.read_predicate,
                crate::accord::wire::ReadPredicate::SnapshotBarrier
            );
        // Snapshot freshness is checked against the PostgreSQL marker key.
        // Multi-key transactions may span a union of replica sets, so the
        // transaction-wide quorum alone need not intersect the marker key's
        // committed quorum. Keep the fast path open until marker replicas have
        // also supplied a real slow quorum. With no per-key resolver (test and
        // legacy constructors), conservatively use the full transaction set.
        let snapshot_marker_replicas = self.snapshot_ts.map(|_| {
            let marker_key =
                ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_MARKER_KEY;
            // Prefer the byte-keyed resolver when one is set (unchanged behaviour for the
            // test/legacy builder); otherwise resolve the marker by its POSITION — the commit
            // path appends the marker, so it always has a write-set position and no separate
            // keyed index is needed.
            self.per_key_replicas
                .as_ref()
                .map(|resolve| resolve(marker_key))
                .filter(|replicas| !replicas.is_empty())
                .or_else(|| {
                    self.write_set
                        .iter()
                        .position(|e| e.key == marker_key)
                        .and_then(|index| self.write_set_participants.as_ref()?.get(index).cloned())
                        .filter(|replicas| !replicas.is_empty())
                })
                .unwrap_or_else(|| self.replica_ids.clone())
        });
        let snapshot_marker_quorum = snapshot_marker_replicas
            .as_ref()
            .map_or(0, |replicas| slow_quorum_size(replicas.len()));
        let mut snapshot_marker_votes = 0usize;
        if self_is_replica
            && !self.coordinator.is_leaseholder
            && (self_vote_cannot_short_circuit || postgres_snapshot_transaction)
        {
            if let Some(local_sm) = &self.local_accord_state {
                // The self-vote's keys are the driver's OWN write-set keys, so the key
                // list is built INSIDE the closure out of an `Arc` the closure owns: the
                // vote costs ONE borrowed-slice buffer rather than one owned key buffer
                // per conflict key. `on_state_machine`'s `F: ... + 'static` bound
                // constrains the closure's CAPTURES, not the payload representation — an
                // `Arc<[WriteSetEntry]>` is `'static` and the keys are borrowed from it in
                // the body. That is the same correction `entry_mutation`'s docs record
                // against the older "structurally required owned copy" claim.
                let write_set = Arc::clone(&self.write_set);
                let snapshot_ts = self.snapshot_ts;
                let deadline = self.deadline.as_ref().map(|(deadline, _)| *deadline);
                let resp = crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                    // `check_deadline_support` proved there is exactly one key.
                    if let Some(deadline) = deadline {
                        return sm.handle_preaccept_with_deadline(
                            txn_id,
                            t0,
                            &write_set[0].key,
                            BallotNumber(0),
                            deadline,
                        );
                    }
                    let site = ferrosa_common::mem_probe::enter_site(
                        ferrosa_common::mem_probe::SITE_ORDER_SELF_VOTE_KEYS,
                    );
                    let keys: Vec<&[u8]> = write_set.iter().map(|w| w.key.as_slice()).collect();
                    ferrosa_common::mem_probe::exit_site(site);
                    sm.handle_preaccept_multi_with_snapshot(
                        txn_id,
                        t0,
                        &keys,
                        BallotNumber(0),
                        0,
                        snapshot_ts,
                    )
                })
                .await;
                if matches!(
                    resp.as_ref(),
                    Some(crate::accord::state_machine::SmResponse::SnapshotStale)
                ) {
                    return Err(AccordDriverError::SnapshotStale);
                }
                if matches!(
                    resp.as_ref(),
                    Some(crate::accord::state_machine::SmResponse::DeadlineExceeded)
                ) {
                    return Err(AccordDriverError::DeadlineExceeded);
                }
                if let Some(crate::accord::state_machine::SmResponse::PreAcceptOK {
                    t, deps, ..
                }) = resp
                {
                    if snapshot_marker_replicas
                        .as_ref()
                        .is_some_and(|replicas| replicas.contains(&self.self_id))
                    {
                        snapshot_marker_votes += 1;
                    }
                    // At RF=2 the local vote would reach the fast quorum alone and
                    // suppress the remote PreAccept. PostgreSQL still registers the
                    // local conflict entry so COMMIT can validate the same snapshot
                    // marker on every replica, but it counts only the remote vote.
                    if self_vote_cannot_short_circuit {
                        decision = self.coordinator.handle_preaccept_ok(PreAcceptResponse {
                            from: self.coordinator.node_id,
                            t,
                            deps,
                        });
                    }
                } else {
                    // The local replica did not vote. Dropping this silently
                    // costs the round a vote it was counting on and makes the
                    // failure indistinguishable from a remote timeout: an
                    // RF=3 non-leaseholder then holds only its two peer votes,
                    // short of the 3-vote fast quorum. Say so.
                    tracing::warn!(
                        txn_id = ?txn_id,
                        response = ?resp,
                        "accord: local PreAccept self-vote was not PreAcceptOK; \
                         this round proceeds without the coordinator's own vote"
                    );
                }
            }
        }

        // Fanout to the REMOTE replicas only (self is handled locally above / by
        // the leaseholder implicit vote); a self-send would hit "unknown peer".
        if decision == CoordinatorDecision::Pending {
            use futures::StreamExt;

            let mut pending = futures::stream::FuturesUnordered::new();
            for &peer_id in self
                .replica_ids
                .iter()
                .filter(|&&peer_id| peer_id != self.self_id)
            {
                let peers = Arc::clone(&self.peers);
                let msg = pa_msg.clone();
                pending.push(async move {
                    let result = peers.send(peer_id, msg, Lane::Data).await;
                    if let Err(error) = &result {
                        tracing::warn!(
                            txn_id = ?txn_id,
                            error = %error,
                            peer = ?peer_id,
                            "accord: PreAccept RPC failed (non-fatal, continuing)"
                        );
                    }
                    (peer_id, result)
                });
            }
            let (response_tx, mut response_rx) =
                tokio::sync::mpsc::channel(self.replica_ids.len().max(1));
            tokio::spawn(async move {
                while let Some(response) = pending.next().await {
                    // A closed receiver means the coordinator already decided.
                    // Keep polling so every already-enqueued peer send is driven
                    // and its result can be observed/logged.
                    let _ = response_tx.send(response).await;
                }
            });

            // Count the outcomes so a failed round says WHY, not just that it
            // failed. An empty AccordPreAcceptOK is the replica's encoding for
            // a Nack, a persist failure, and an unexpected state alike, so
            // without this a quorum failure is indistinguishable from silence.
            let mut votes = 0usize;
            let mut no_votes = 0usize;
            let mut rpc_failures = 0usize;
            let mut response_count = 0usize;
            let mut phase_error = None;
            let preaccept_deadline = tokio::time::Instant::now() + self.preaccept_fast_path_timeout;
            let mut fast_path_deadline_elapsed = false;

            loop {
                let result = if fast_path_deadline_elapsed {
                    response_rx.recv().await
                } else {
                    match tokio::time::timeout_at(preaccept_deadline, response_rx.recv()).await {
                        Ok(result) => result,
                        Err(_) => {
                            fast_path_deadline_elapsed = true;
                            // A timeout is never a vote. It only closes the fast
                            // path window; ballot-1 Accept is safe once the normal
                            // slow quorum has supplied actual PreAccept votes.
                            if phase_error.is_none()
                                && self.coordinator.preaccept_response_count()
                                    >= slow_quorum_size(self.coordinator.rf)
                                && snapshot_marker_votes >= snapshot_marker_quorum
                            {
                                decision = self.coordinator.finalize_preaccept();
                                if matches!(decision, CoordinatorDecision::NeedAccept { .. }) {
                                    tracing::debug!(
                                        txn_id = ?txn_id,
                                        votes,
                                        timeout_ms = self.preaccept_fast_path_timeout.as_millis(),
                                        "accord: PreAccept fast-path window expired with a \
                                         slow quorum; falling back to Accept"
                                    );
                                    break;
                                }
                            }
                            continue;
                        }
                    }
                };
                let Some(result) = result else { break };
                response_count += 1;
                match result {
                    (_peer_id, Ok(Message::AccordPreAcceptOK(b))) if !b.is_empty() => {
                        let ok: PreAcceptOkPayload = match bincode::deserialize(&b) {
                            Ok(ok) => ok,
                            Err(error) => {
                                phase_error = Some(AccordDriverError::Codec(error.to_string()));
                                break;
                            }
                        };
                        if ok.snapshot_stale {
                            // The round is doomed. Stop here rather than wait on
                            // the rest of the fan-out: a paused replica would
                            // hold this dead txn registered on the live ones for
                            // its whole RPC timeout (see below).
                            phase_error = Some(AccordDriverError::SnapshotStale);
                            break;
                        }
                        if snapshot_marker_replicas
                            .as_ref()
                            .is_some_and(|replicas| replicas.contains(&_peer_id))
                        {
                            snapshot_marker_votes += 1;
                        }
                        votes += 1;
                        let resp = PreAcceptResponse {
                            from: ok.from,
                            t: ok.t,
                            deps: ok.deps,
                        };
                        let response_decision = self.coordinator.handle_preaccept_ok(resp);
                        if response_decision != CoordinatorDecision::Pending {
                            decision = response_decision;
                        }
                    }
                    (_peer_id, Ok(Message::AccordDeadline(_))) => {
                        // One replica's clock has reached the deadline. That
                        // decides the transaction, as a stale snapshot does.
                        phase_error = Some(AccordDriverError::DeadlineExceeded);
                        break;
                    }
                    (peer_id, Ok(_)) => {
                        // The peer answered without a usable vote. The wire
                        // shape cannot say whether that was a Nack, a persist
                        // failure, or an unexpected state — so record it and
                        // let the round summary carry the count.
                        no_votes += 1;
                        tracing::debug!(
                            txn_id = ?txn_id,
                            peer = ?peer_id,
                            "accord: PreAccept returned no vote (empty or unexpected response)"
                        );
                    }
                    (_peer_id, Err(_)) => {
                        rpc_failures += 1;
                    }
                }

                let snapshot_marker_quorum_reached =
                    snapshot_marker_votes >= snapshot_marker_quorum;
                if decision != CoordinatorDecision::Pending && snapshot_marker_quorum_reached {
                    // The coordinator has enough votes to decide this phase.
                    // The fanout task continues best-effort sends without
                    // keeping the transaction caller behind a slow minority.
                    break;
                }

                // If the window expired before enough valid votes arrived, keep
                // collecting. The first real response that completes the slow
                // quorum may enter Accept; a timeout never supplies that vote.
                if fast_path_deadline_elapsed
                    && phase_error.is_none()
                    && self.coordinator.preaccept_response_count()
                        >= slow_quorum_size(self.coordinator.rf)
                    && snapshot_marker_quorum_reached
                {
                    if decision == CoordinatorDecision::Pending {
                        decision = self.coordinator.finalize_preaccept();
                    }
                    if matches!(decision, CoordinatorDecision::NeedAccept { .. }) {
                        tracing::debug!(
                            txn_id = ?txn_id,
                            votes,
                            timeout_ms = self.preaccept_fast_path_timeout.as_millis(),
                            "accord: PreAccept slow quorum arrived after fast-path window; \
                             falling back to Accept"
                        );
                        break;
                    }
                    if decision != CoordinatorDecision::Pending {
                        break;
                    }
                }
            }

            if let Some(error) = phase_error {
                // Return now; the caller finalizes this txn as a no-write on
                // every replica at once. This used to drain every outstanding
                // PreAccept first, so that no late registration could race the
                // cleanup — and a paused replica made that drain last its full
                // 10 s RPC timeout, keeping the dead txn registered on the live
                // replicas. PostgreSQL snapshot barriers on its keys dep-waited
                // 5 s and failed (Jepsen fault schedule, 2026-09-29). The drain
                // now runs in the background instead, and finalizes each replica
                // whose PreAccept lands after this return.
                tokio::spawn(finalize_late_preaccept_registrations(
                    response_rx,
                    Arc::clone(&self.peers),
                    txn_id,
                ));
                return Err(error);
            }

            let snapshot_marker_quorum_reached = snapshot_marker_votes >= snapshot_marker_quorum;
            if snapshot_marker_replicas.is_some() && !snapshot_marker_quorum_reached {
                // A transaction-wide decision is insufficient if the marker-key
                // replica group did not supply its own slow quorum. In particular,
                // a small fast quorum for the union of keys must not bypass the
                // snapshot freshness check.
                tracing::warn!(
                    txn_id = ?txn_id,
                    marker_votes = snapshot_marker_votes,
                    marker_quorum = snapshot_marker_quorum,
                    "accord: snapshot PreAccept lacked a marker-key quorum"
                );
                decision = CoordinatorDecision::Pending;
            }

            // Every response that will ever arrive has arrived, so a fast
            // quorum is now provably unreachable. If a slow quorum voted, the
            // round commits through the Accept phase instead of stalling.
            if decision == CoordinatorDecision::Pending && snapshot_marker_quorum_reached {
                decision = self.coordinator.finalize_preaccept();
                if let CoordinatorDecision::NeedAccept { .. } = decision {
                    tracing::debug!(
                        txn_id = ?txn_id,
                        votes,
                        "accord: fan-out exhausted short of a fast quorum; \
                         falling back to the Accept phase"
                    );
                }
            }

            if decision == CoordinatorDecision::Pending {
                tracing::warn!(
                    txn_id = ?txn_id,
                    peers = response_count,
                    votes,
                    no_votes,
                    rpc_failures,
                    slow_quorum = slow_quorum_size(self.coordinator.rf),
                    "accord: PreAccept round reached no decision; a replica that \
                     answers without voting reports the same empty payload whether \
                     it rejected the txn or failed to persist it"
                );
            }
        }

        residency!("order.preaccept_decided");

        // ------------------------------------------------------------------
        if let Some(j) = journal {
            j.checkpoint("agreement").await;
        }
        // Phase 2: Accept fanout (slow path only)
        // ------------------------------------------------------------------

        let (commit_t, commit_deps) = match decision {
            CoordinatorDecision::FastPathCommit { t, ref deps } => (t, deps.clone()),
            CoordinatorDecision::NeedAccept { t, ref deps } => {
                self.check_deadline(&t)?;
                // Run the Accept phase with the merged (t, deps).
                let accept_payload = AcceptPayload {
                    txn_id,
                    t0,
                    t,
                    deps: deps.iter().copied().collect(),
                    ballot: BallotNumber(1),
                };
                let ac_msg =
                    self.step_message(accept_payload, Message::AccordAccept, DeadlineStep::Accept)?;
                let mut deadline_refusals = 0usize;
                let accept_deps: Vec<TxnId> = deps.iter().copied().collect();

                let mut ac_decision = CoordinatorDecision::Pending;

                // The coordinator processes its OWN Accept LOCALLY and fans out to
                // the REMOTE replicas only. A node is never in its own peer map, so
                // an Accept self-send fails "unknown peer" and loses the
                // coordinator's own vote — the slow path then needs EVERY remote
                // replica, so under concurrency (which is what pushes a txn onto
                // the slow path in the first place) many transactions fail "Accord
                // quorum unavailable". This mirrors the PreAccept self-vote.
                let self_is_replica =
                    self.self_id != uuid::Uuid::nil() && self.replica_ids.contains(&self.self_id);
                if self_is_replica {
                    if let Some(local_sm) = &self.local_accord_state {
                        let deps = accept_deps.clone();
                        let deadline = self.deadline.as_ref().map(|(deadline, _)| *deadline);
                        let ballot = BallotNumber(1);
                        let resp = crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                            match deadline {
                                None => sm.handle_accept(txn_id, t0, t, deps, ballot),
                                Some(deadline) => sm.handle_accept_with_deadline(
                                    txn_id, t0, t, deps, ballot, deadline,
                                ),
                            }
                        })
                        .await;
                        if matches!(
                            resp,
                            Some(crate::accord::state_machine::SmResponse::DeadlineExceeded)
                        ) {
                            deadline_refusals += 1;
                        }
                        if let Some(crate::accord::state_machine::SmResponse::AcceptOK {
                            deps: effective_deps,
                            ..
                        }) = resp
                        {
                            ac_decision = self.coordinator.handle_accept_ok(AcceptResponse {
                                from: self.coordinator.node_id,
                                ballot: BallotNumber(1),
                                deps: effective_deps,
                            });
                        }
                    }
                }

                if ac_decision == CoordinatorDecision::Pending {
                    use futures::StreamExt;

                    let mut ac_pending = futures::stream::FuturesUnordered::new();
                    for &peer_id in self
                        .replica_ids
                        .iter()
                        .filter(|&&peer_id| peer_id != self.self_id)
                    {
                        let peers = Arc::clone(&self.peers);
                        let msg = ac_msg.clone();
                        ac_pending.push(async move {
                            let result = peers.send(peer_id, msg, Lane::Data).await;
                            if let Err(error) = &result {
                                tracing::warn!(
                                    txn_id = ?txn_id,
                                    error = %error,
                                    peer = ?peer_id,
                                    "accord: Accept RPC failed"
                                );
                            }
                            (peer_id, result)
                        });
                    }
                    let (accept_tx, mut accept_rx) =
                        tokio::sync::mpsc::channel(self.replica_ids.len().max(1));
                    tokio::spawn(async move {
                        while let Some(response) = ac_pending.next().await {
                            let _ = accept_tx.send(response).await;
                        }
                    });

                    let mut accept_error = None;
                    while let Some((peer_id, result)) =
                        self.before_deadline(accept_rx.recv()).await?
                    {
                        if accept_error.is_some() {
                            continue;
                        }
                        match result {
                            Ok(Message::AccordAcceptOK(b)) if !b.is_empty() => {
                                let ok: AcceptOkPayload = match bincode::deserialize(&b) {
                                    Ok(ok) => ok,
                                    Err(_) => {
                                        // Older replicas only echo txn_id. Their Accept
                                        // request carried this coordinator's dependency
                                        // set, so retain that as the compatibility value.
                                        let legacy: LegacyAcceptOkPayload =
                                            match bincode::deserialize(&b) {
                                                Ok(legacy) => legacy,
                                                Err(error) => {
                                                    accept_error = Some(AccordDriverError::Codec(
                                                        error.to_string(),
                                                    ));
                                                    continue;
                                                }
                                            };
                                        AcceptOkPayload {
                                            txn_id: legacy.txn_id,
                                            deps: accept_deps.clone(),
                                        }
                                    }
                                };
                                let resp = AcceptResponse {
                                    // Use the RPC peer identity as the voter. The
                                    // transaction ID's node field identifies its
                                    // coordinator and is shared by every AcceptOK.
                                    from: u64::from_be_bytes(
                                        peer_id.as_bytes()[..8]
                                            .try_into()
                                            .expect("UUID has 16 bytes"),
                                    ),
                                    ballot: BallotNumber(1),
                                    deps: ok.deps,
                                };
                                ac_decision = self.coordinator.handle_accept_ok(resp);
                            }
                            Ok(Message::AccordDeadline(_)) => deadline_refusals += 1,
                            Ok(_) => {}
                            Err(_) => {}
                        }
                        if ac_decision != CoordinatorDecision::Pending {
                            // The fanout task continues best-effort sends after
                            // this slow quorum is sufficient for Accept.
                            break;
                        }
                    }
                    if let Some(error) = accept_error {
                        // Drain already-sent Accepts before no-write
                        // finalization to avoid racing a late accepted state.
                        return Err(error);
                    }
                }

                match ac_decision {
                    CoordinatorDecision::SlowPathCommit { t: ct, deps: cd } => (ct, cd),
                    // A refusal cost the quorum a vote. Definite either way:
                    // without a quorum there is no Commit and no Apply.
                    _ if deadline_refusals > 0 => {
                        return Err(AccordDriverError::DeadlineExceeded);
                    }
                    _ => {
                        // Could not reach Accept quorum.
                        return Err(AccordDriverError::QuorumUnavailable);
                    }
                }
            }
            _ => {
                // Phase 1 never reached a decision — quorum unavailable.
                return Err(AccordDriverError::QuorumUnavailable);
            }
        };

        residency!("order.accept_done");

        // The agreed execution time decides; a conflict may have moved it.
        self.check_deadline(&commit_t)?;

        // ------------------------------------------------------------------
        // Phase 3: Commit broadcast (wait for F+1 CommitOK)
        //
        // The coordinator counts itself as an implicit ack — it has already
        // committed the transaction locally by driving the PreAccept/Accept
        // phases. Remote replicas are contacted via `send()`.
        // ------------------------------------------------------------------

        let sq = slow_quorum_size(self.coordinator.rf);
        let self_id = self.self_id;

        let commit_payload = CommitPayload {
            txn_id,
            t0,
            t: commit_t,
            deps: commit_deps.iter().copied().collect(),
        };
        let commit_msg =
            self.step_message(commit_payload, Message::AccordCommit, DeadlineStep::Commit)?;

        // The coordinator drove the protocol, so it is an implicit ack for both
        // Commit and Apply; `self_is_replica` is also consumed by the local-apply
        // below.
        let self_is_replica = self.replica_ids.contains(&self_id) && self_id != uuid::Uuid::nil();

        // A coordinator that is itself a replica must durably process its own
        // Commit before it may count itself toward the commit quorum or serve
        // the following read-vote. Treating self as an implicit ack without
        // updating the local state leaves one replica blind to its own txn; two
        // concurrent IF NOT EXISTS coordinators can then each see only one false
        // vote and both apply. An unpublished state is therefore a hard wiring
        // error, and a local fsync failure is a failed commit vote.
        if self_is_replica {
            let local_sm = self.local_accord_state.as_ref().ok_or_else(|| {
                AccordDriverError::Network(
                    "coordinator is a replica but its local Accord state is unpublished".into(),
                )
            })?;
            let deps: Vec<TxnId> = commit_deps.iter().copied().collect();
            // Register the coordinator's OWN txn under its own write-set keys in
            // its OWN conflict index. This is idempotent: a replica whose PreAccept
            // self-vote already indexed the txn (RF>=3) is left untouched, while at
            // RF=2 (where the self-vote is deliberately skipped so it cannot
            // short-circuit the remote fan-out) the txn is indexed HERE. Without it
            // the read-vote this replica serves at a later `t` resolves NO
            // dependency on the key and reads this not-yet-locally-applied (the
            // local apply is deferred until the remote Apply quorum) write as
            // absent, so the F+1 read votes disagree and the LWT is refused as
            // non-linearizable instead of returning ConditionNotMet.
            let write_set = Arc::clone(&self.write_set);
            let deadline = self.deadline.as_ref().map(|(deadline, _)| *deadline);
            let locally_committed =
                crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                    if let Some(deadline) = deadline {
                        let key = &write_set[0].key;
                        return match sm
                            .handle_commit_with_deadline(txn_id, t0, commit_t, deps, key, deadline)
                        {
                            crate::accord::state_machine::SmResponse::DeadlineExceeded => None,
                            response => Some(matches!(
                                response,
                                crate::accord::state_machine::SmResponse::CommitOK { .. }
                            )),
                        };
                    }
                    sm.handle_commit(txn_id, t0, commit_t, deps);
                    let keys: Vec<&[u8]> = write_set.iter().map(|w| w.key.as_slice()).collect();
                    sm.register_committed_conflicts(txn_id, t0, &keys, commit_t);
                    Some(
                        sm.get_state(&txn_id)
                            .map(|state| {
                                matches!(state.phase, TxnPhase::Committed | TxnPhase::Applied)
                            })
                            .unwrap_or(false),
                    )
                })
                .await
                .unwrap_or(Some(false))
                .ok_or(AccordDriverError::DeadlineExceeded)?;
            if !locally_committed {
                return Err(AccordDriverError::Network(
                    "coordinator local Accord commit was not durably recorded".into(),
                ));
            }
        }

        // Per-shard quorum: every shard the write-set touches must independently
        // reach its slow quorum. A single global counter would let one shard
        // commit while another is a minority — the cross-shard non-atomicity
        // Accord exists to prevent. `participant_set` resolves per-key replica
        // sets when a multi-shard resolver is wired, else collapses to one shard
        // (the behavior-preserving single-key / single-replica-set default).
        let participant = self.participant_set();
        let commit_txn = txn_id;
        let refused_late = std::sync::atomic::AtomicBool::new(false);
        let is_commit_ok = |r: &ferrosa_net::error::Result<Message>| {
            if matches!(r, Ok(Message::AccordDeadline(_))) {
                refused_late.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            matches!(r, Ok(Message::AccordCommit(b))
                if bincode::deserialize::<CommitOkPayload>(b)
                    .map(|ok| ok.txn_id == commit_txn)
                    .unwrap_or(false))
        };
        let committed = self.quorum_broadcast(commit_msg, &participant, is_commit_ok);
        if !self.before_deadline(committed).await? {
            // No Apply follows a commit without a quorum, so this is definite.
            if refused_late.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(AccordDriverError::DeadlineExceeded);
            }
            return Err(AccordDriverError::QuorumUnavailable);
        }
        // A late acknowledgement from one replica with a slow clock must not
        // complete a quorum whose other votes were cast in time.
        self.check_deadline(&commit_t)?;

        // debug!, not info!: this fires once per transaction. At INFO it was 70%
        // of a 1.6 GB unrotated log, and those writes saturated the disk the CQL
        // runtime needs -- which is what stopped this same code answering read
        // votes. Guarded by tests/consensus_logging_is_bounded.rs.
        tracing::debug!(
            txn_id = ?txn_id,
            t = ?commit_t,
            deps = ?commit_deps.len(),
            rtt = self.coordinator.rtt_count(),
            "accord: transaction committed"
        );

        residency!("order.commit_done");

        // ------------------------------------------------------------------
        // Phase 4: Read-vote fanout (Gap 4 — linearizable IF-condition read)
        //
        // Each replica reads the current row at timestamp `commit_t` (after
        // all deps have applied) and votes whether the IF condition holds.
        // Collect F+1 matching votes to determine [applied] true/false.
        //
        // Self-send: the coordinator's local state machine has no dedicated
        // self-loopback, so we also count any self-send failure as
        // "condition holds" (optimistic default for the coordinator's own
        // replica state — the coordinator sees no prior applied writes for
        // a fresh INSERT IF NOT EXISTS).
        // ------------------------------------------------------------------

        // The read-vote phase is the LWT IF-condition gate. An unconditional
        // transaction (`ReadPredicate::Always`) has no IF, so skip the whole
        // phase and apply directly — otherwise the existence/row read-vote would
        // wrongly gate an UPDATE to an existing row.
        if !matches!(
            self.read_predicate,
            crate::accord::wire::ReadPredicate::Always
        ) {
            let read_payload = ReadVotePayload {
                txn_id,
                t: commit_t,
                key: key.clone(),
                predicate: self.read_predicate.clone(),
            };
            let mut read_bytes = bincode::serialize(&read_payload)
                .map_err(|e| AccordDriverError::Codec(e.to_string()))?;
            // Every replica, this node included, answers in these columns: the
            // votes are compared byte for byte, and the gate decodes the result
            // with this node's schema.
            let layout = self.read_vote_layout().await?;
            if let Some(layout) = &layout {
                read_bytes.extend_from_slice(layout.encoded());
            }
            let read_msg = Message::AccordRead(Bytes::from(read_bytes));

            let mut votes_true = 0usize;
            let mut votes_false = 0usize;
            let mut local_snapshot_vote = false;
            let mut dissenting_row: Vec<u8> = Vec::new();
            // For the generic ReadRow predicate: collect each replica's row-at-`t`
            // bytes so we can require F+1 *agreement* on the row state before the
            // coordinator evaluates the IF predicate. Disagreement is a correctness
            // failure (non-linearizable read) and must abort, never silently pick one.
            let mut row_votes = RowVotes::default();
            let is_generic = self.read_predicate.row_read().is_some();
            let is_snapshot_barrier = matches!(
                self.read_predicate,
                crate::accord::wire::ReadPredicate::SnapshotBarrier
            );

            // The coordinator's own replica is not reachable over the network
            // (self-send fails). For the generic path it must contribute its local
            // read-at-`t` so that, with RF=2 (sq=2), F+1 agreement is achievable and
            // the result is deterministic across all replicas. The applier already
            // persisted earlier conflicting txns locally before this read (dep-wait).
            // Only a replica of the key may vote on its row. A coordinator that
            // does not own the key (RF below the cluster size) holds no copy of
            // it, so its local read is always "absent" -- and at RF=1 that one
            // empty read WAS the F+1 agreement: a conditional UPDATE never saw a
            // row the replica held, and INSERT IF NOT EXISTS applied over it
            // (t_0bcd56f7). The same `self_is_replica` gate the PreAccept phase
            // uses.
            let self_is_replica =
                self_id != uuid::Uuid::nil() && self.replica_ids.contains(&self_id);
            if is_snapshot_barrier {
                if let Some(local_sm) = &self.local_accord_state {
                    if crate::accord::handlers::await_conflicting_deps_applied(
                        local_sm, &key, commit_t,
                    )
                    .await
                    {
                        votes_true += 1;
                        local_snapshot_vote = true;
                    } else {
                        tracing::error!(
                            txn_id = ?txn_id,
                            "accord: coordinator local snapshot barrier timed out — abstaining"
                        );
                    }
                }
            } else if is_generic && self_is_replica {
                if let Some(read) = self.read_predicate.row_read() {
                    // Prefer the local state machine when wired: it performs the SAME
                    // dep-wait the remote handler does (block until every conflicting
                    // `t0 < t` has Applied locally) before reading at `t`. This is what
                    // serializes a genuinely concurrent contender's write ahead of this
                    // read — without it the coordinator's own replica could read the key
                    // as absent while a smaller-`t` contender is mid-apply (the
                    // concurrent INSERT IF NOT EXISTS double-apply). On dep-wait timeout
                    // we ABSTAIN (push no row) so F+1 agreement fails loud rather than
                    // reading stale.
                    if let Some(local_sm) = &self.local_accord_state {
                        if crate::accord::handlers::await_conflicting_deps_applied(
                            local_sm, &key, commit_t,
                        )
                        .await
                        {
                            let predicate = self.read_predicate.clone();
                            let k = key.clone();
                            let layout = layout.clone();
                            let row =
                                crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                                    let read = predicate
                                        .row_read()
                                        .expect("a row-reading predicate names its row")
                                        .in_layout(layout.as_deref());
                                    sm.read_row_bytes_at(read, &k, commit_t)
                                })
                                .await;
                            // A cancelled or failed read (both logged): abstain.
                            if let Some(Ok(row)) = row {
                                row_votes.push(row.unwrap_or_default());
                            }
                        } else {
                            tracing::error!(
                                txn_id = ?txn_id,
                                "accord: coordinator local read-vote dep-wait timed out — abstaining"
                            );
                            // Abstain: contribute no local read. F+1 agreement then
                            // fails loud below rather than treating a stale read as truth.
                        }
                    } else if let Some(reader) = &self.local_reader {
                        match reader.read_for(read.in_layout(layout.as_deref()), &key, commit_t) {
                            Ok(bytes) => row_votes.push(bytes.unwrap_or_default()),
                            Err(e) => {
                                return Err(AccordDriverError::Network(format!(
                                    "coordinator local read-at-t failed: {e}"
                                )));
                            }
                        }
                    }
                }
            } else if !is_generic {
                // `NotExists`: no table or clustering to read, and the replicas
                // refuse it too (t_fe2426bb). The local replica abstains, so the
                // vote cannot reach F+1 and the transaction fails loud.
                tracing::error!(
                    txn_id = ?txn_id,
                    "accord: NotExists read predicate has no row to read — the coordinator \
                     must send ReadRow; abstaining"
                );
            }

            let remote_read_futs: Vec<_> = if is_snapshot_barrier {
                // Commit already proves the slow quorum for a snapshot barrier.
                // The local dep-wait below proves this engine has applied prior
                // conflicts; waiting on remote ReadVotes would make an unavailable
                // minority delay PostgreSQL snapshot creation.
                Vec::new()
            } else {
                self.replica_ids
                    .iter()
                    .filter(|&&id| id != self_id)
                    .map(|&peer_id| {
                        let peers = Arc::clone(&self.peers);
                        let msg = read_msg.clone();
                        async move { peers.send(peer_id, msg, Lane::Data).await }
                    })
                    .collect()
            };
            collect_until_decided(remote_read_futs, |result| {
                match result {
                    Ok(Message::AccordReadOK(b)) if !b.is_empty() => {
                        match bincode::deserialize::<ReadVoteOkPayload>(b) {
                            Ok(vote) => {
                                if is_generic {
                                    // Generic IF: collect row bytes until F+1 matching
                                    // reads decide the result. A lagging minority must
                                    // not hold the read open after agreement is reached.
                                    row_votes.push(vote.current_row);
                                } else if vote.condition_holds {
                                    votes_true += 1;
                                } else {
                                    votes_false += 1;
                                    if dissenting_row.is_empty() {
                                        dissenting_row = vote.current_row;
                                    }
                                }
                            }
                            Err(error) => {
                                tracing::warn!(
                                    txn_id = ?txn_id,
                                    error = %error,
                                    "accord: could not decode ReadVote response; skipping malformed vote"
                                );
                            }
                        }
                    }
                    Ok(response) => {
                        tracing::warn!(
                            txn_id = ?txn_id,
                            response_type = ?response.msg_type(),
                            "accord: unexpected ReadVote response; skipping it"
                        );
                    }
                    Err(e) => {
                        // No response or network error — skip (don't count as false).
                        tracing::warn!(
                            txn_id = ?txn_id,
                            error = %e,
                            "accord: ReadVote RPC failed (non-fatal)"
                        );
                    }
                }

                if is_generic {
                    row_votes.is_decided(sq)
                } else {
                    decide_existence_votes(votes_true, votes_false, sq)
                        != ExistenceVoteDecision::QuorumUnavailable
                }
            })
            .await;

            // A successful Commit phase already proves the Accord slow quorum.
            // This local dep-wait is the remaining snapshot condition: the node
            // serving this session must not expose an older engine view. Remote
            // ReadVotes are still collected for the shared read path, but their
            // availability cannot block a snapshot on this coordinator.
            if is_snapshot_barrier && !local_snapshot_vote {
                return Err(AccordDriverError::Network(
                    "PostgreSQL snapshot barrier dependencies were not applied locally".into(),
                ));
            }

            if is_generic {
                // Require F+1 replicas to agree on the SAME row bytes at `t`. This is
                // the linearizable read: a divergent read is non-linearizable and must
                // abort (fail loud) rather than have the coordinator guess.
                let received = row_votes.received;
                let agreed_row = row_votes.into_agreed(sq).ok_or_else(|| {
                    AccordDriverError::Network(format!(
                        "generic IF read-vote lacked F+1 ({sq}) agreement on the row at t \
                         (got {received} reads) — refusing a non-linearizable LWT"
                    ))
                })?;

                // GATE THE WRITE on the IF condition. The coordinator owns the table
                // schema (via the injected gate, which wraps the canonical
                // eval_if_conditions); it evaluates the predicate against the
                // F+1-agreed, linearizable row-at-`t` and ABORTS before the Apply
                // phase when the condition does not hold. Without this the generic
                // path would persist its mutation unconditionally and still report
                // [applied]=false — a lost-update / wrong-[applied] data-loss bug.
                //
                // Determinism: every replica sees the same `t` and the same agreed
                // row bytes, so the gate's verdict is identical everywhere.
                if let Some(gate) = &self.condition_gate {
                    let current = (!agreed_row.is_empty()).then_some(agreed_row.as_slice());
                    if !gate(current, layout.as_ref()) {
                        tracing::debug!(
                            txn_id = ?txn_id,
                            "accord: generic IF condition not met — [applied]=false, no Apply"
                        );
                        // Finalize this committed-but-not-applied txn as a no-write
                        // across replicas so it does not linger as a phantom dep that
                        // would stall later reads' dep-wait on this key.
                        self.finalize_no_write().await;
                        return Err(AccordDriverError::ConditionNotMet {
                            current: Box::new(CurrentRow {
                                row: agreed_row,
                                columns: layout,
                            }),
                        });
                    }
                }
                self.last_read_row = (!agreed_row.is_empty()).then_some(agreed_row);
            } else if !is_snapshot_barrier {
                // F+1 matching votes decide BOTH outcomes. The legacy path only
                // required a false quorum and treated every other shape — even
                // zero replies — as permission to apply.
                match decide_existence_votes(votes_true, votes_false, sq) {
                    ExistenceVoteDecision::Apply => {}
                    ExistenceVoteDecision::ConditionNotMet => {
                        tracing::debug!(
                            txn_id = ?txn_id,
                            votes_false,
                            sq,
                            "accord: IF condition not met — [applied]=false"
                        );
                        // Finalize this committed-but-not-applied txn as a no-write
                        // across replicas so it does not linger as a phantom dep that
                        // would stall later reads' dep-wait on this key.
                        self.finalize_no_write().await;
                        return Err(AccordDriverError::ConditionNotMet {
                            current: Box::new(CurrentRow {
                                row: dissenting_row,
                                columns: None,
                            }),
                        });
                    }
                    ExistenceVoteDecision::QuorumUnavailable => {
                        tracing::error!(
                            txn_id = ?txn_id,
                            votes_true,
                            votes_false,
                            required = sq,
                            "accord: existence read-vote lacked an explicit F+1 decision"
                        );
                        return Err(AccordDriverError::QuorumUnavailable);
                    }
                }
            }
        } // end read-vote phase (skipped for ReadPredicate::Always)

        residency!("order.readvote_done");

        Ok((commit_t, commit_deps))
    }

    /// The columns a row-reading read-vote asks its replicas to answer in: this
    /// node's. `None` when the vote reads no row, or without storage (tests).
    async fn read_vote_layout(
        &self,
    ) -> Result<Option<Arc<ferrosa_storage::column_layout::ColumnLayout>>, AccordDriverError> {
        let Some(read) = self.read_predicate.row_read() else {
            return Ok(None);
        };
        let layout = if let Some(local_sm) = &self.local_accord_state {
            let (keyspace, table) = (read.keyspace.to_owned(), read.table.to_owned());
            crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                sm.column_layout(&keyspace, &table)
            })
            .await
            .ok_or_else(|| AccordDriverError::Network("the node is shutting down".into()))?
        } else if let Some(reader) = &self.local_reader {
            reader.column_layout(read.keyspace, read.table)
        } else {
            Ok(None)
        };
        layout.map_err(|e| AccordDriverError::Network(e.to_string()))
    }

    /// Phase 5 of [`Self::run_transaction`]: apply the committed transaction
    /// locally and on the remote replicas, and wait for the Apply quorum.
    /// Apply phase with the operator-tunable bound (see [`configured_txn_timeout`]).
    async fn apply_phase(
        &mut self,
        commit_t: Timestamp,
        commit_deps: HashSet<TxnId>,
    ) -> Result<(Timestamp, HashSet<TxnId>), AccordDriverError> {
        self.apply_phase_within(
            commit_t,
            commit_deps,
            crate::accord::state_machine::configured_txn_timeout(),
        )
        .await
    }

    /// Apply phase with an explicit dependency-wait bound.
    ///
    /// The bound is a parameter so the abandon path is testable:
    /// `configured_txn_timeout` resolves the environment once and caches it
    /// process-wide, so a test cannot move the production 10 s bound.
    async fn apply_phase_within(
        &mut self,
        commit_t: Timestamp,
        commit_deps: HashSet<TxnId>,
        bound: std::time::Duration,
    ) -> Result<(Timestamp, HashSet<TxnId>), AccordDriverError> {
        use crate::accord::wire::ApplyOkPayload;

        let txn_id = self.coordinator.txn_id;
        let self_id = self.self_id;
        let self_is_replica = self.replica_ids.contains(&self_id) && self_id != uuid::Uuid::nil();
        let participant = self.participant_set();
        let residency_profile = txn_profile_enabled() && ferrosa_common::mem_probe::installed();
        if residency_profile {
            tracing::info!(
                phase = "apply_phase.entry",
                keys = self.write_set.len(),
                live_mib = ferrosa_common::mem_probe::live_mib(),
                "accord apply residency"
            );
        }

        // ------------------------------------------------------------------
        // Phase 5: Apply broadcast (Gap 5 — dep-wait + storage write)
        //
        // Broadcast Apply to all remote replicas with the mutation payload.
        // Count the coordinator itself as an implicit apply (it drove the
        // protocol and already processed the commit). Wait for remote ApplyOK
        // to reach F+1 total before returning the LWT result.
        // ------------------------------------------------------------------

        // Coordinator's OWN replica Commit + Apply. A node is never in its own
        // peer map, so its self-addressed Commit/Apply RPCs are unreachable — it
        // must drive its OWN state machine through the same Commit → Apply path a
        // remote replica takes on receiving `AccordCommit` + `AccordApply`. Doing
        // so (a) persists the mutation via the dep-ordered apply engine and, just
        // as importantly, (b) advances the SM to `Applied` and fires the
        // applied-notify. Without (b) a later linearizable read served by THIS node
        // dep-waits forever on a conflict that is durably written but never marked
        // Applied in the SM (the read-visibility bug: committed writes invisible to
        // a subsequent SERIAL read on the coordinator).
        //
        // When the SM is present (production cluster) it is the single apply path —
        // its apply engine is idempotent on `(txn_id, key, t)`, so there is no
        // double-apply. The bare `local_applier` fallback is for tests / no-SM
        // setups that persist but have no state machine to advance.
        //
        // The coordinator's OWN replica apply is DEFERRED until the remote Apply
        // quorum is secured (see the ordering note below the fan-out). It must not
        // write a shard before the transaction's fate is decided: the abandon path
        // tells the client "NOT committed; safe to retry", and if this shard were
        // already durable the report would be a lie and a retry could double-apply.
        // The apply engine is idempotent on `(txn_id, key, t)`, so running it after
        // the fan-out is safe.
        let local_apply = async {
            if !self_is_replica {
                return Ok::<(), AccordDriverError>(());
            }
            let t_local_apply = txn_profile_enabled().then(std::time::Instant::now);
            // The write-set entries THIS replica owns, in write-set order. A staged
            // entry's stored `mutation` is EMPTY, so the payload is always resolved
            // through the staging file, never read from the stored field.
            let owned_indices: Vec<usize> = self
                .write_set
                .iter()
                .enumerate()
                .filter(|(index, _)| self.replica_owns_index(self_id, *index))
                .map(|(index, _)| index)
                .collect();
            if txn_profile_enabled() && ferrosa_common::mem_probe::installed() {
                tracing::info!(
                    phase = "apply.local_owned_resolved",
                    owned_entries = owned_indices.len(),
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    "accord apply residency"
                );
            }
            if let Some(local_sm) = &self.local_accord_state {
                match &self.write_blobs {
                    // STAGED write-set: hand the `Arc<WriteSetSpill>` INTO the `'static`
                    // closure and borrow its memory map INSIDE the body. The Arc IS
                    // `'static`, so the bound `on_state_machine` imposes is satisfied by
                    // owning the Arc, not the bytes — no owned `Vec<u8>` per entry. A
                    // read-back that cannot be resolved fails loud below (it must never
                    // become an empty write that applies nothing).
                    Some(blobs) => {
                        let blobs = std::sync::Arc::clone(blobs);
                        // Entries at/after the staged prefix are the committer's protocol
                        // markers (barrier/marker keys): resident, empty by construction, and
                        // never staged — so they must NOT be read back from the spill.
                        let staged_prefix = self.staged_prefix.unwrap_or(usize::MAX);
                        crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                            let mut writes: Vec<&[u8]> = Vec::with_capacity(owned_indices.len());
                            for &index in &owned_indices {
                                if index >= staged_prefix {
                                    writes.push(&[]);
                                    continue;
                                }
                                match blobs.entry(index) {
                                    Ok(bytes) => writes.push(bytes),
                                    Err(err) => {
                                        tracing::error!(
                                            error = %err,
                                            index,
                                            "accord apply: staged write-set read-back failed on the \
                                             coordinator's own apply — not applying (fail loud)"
                                        );
                                        return crate::accord::state_machine::SmResponse::None;
                                    }
                                }
                            }
                            sm.handle_apply_writeset_borrowed(txn_id, &writes)
                        })
                        .await;
                    }
                    // RESIDENT write-set (below the staging floor): the legacy owned
                    // path. The bytes are already in RAM, so a disk round-trip would
                    // cost more than it saves.
                    None => {
                        let owned_writes: Vec<Vec<u8>> = owned_indices
                            .iter()
                            .map(|&index| self.entry_mutation(index))
                            .collect::<Result<Vec<_>, _>>()?;
                        crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                            sm.handle_apply_writeset(txn_id, owned_writes)
                        })
                        .await;
                    }
                }
            } else if !owned_indices.is_empty() {
                if let Some(applier) = &self.local_applier {
                    // No state machine to advance (tests / no-SM setups): the bare
                    // applier persists the write-set but cannot borrow it, so the
                    // payloads are resolved here.
                    let deps: Vec<TxnId> = commit_deps.iter().copied().collect();
                    let owned: Vec<crate::accord::apply::ApplyMutation> = owned_indices
                        .iter()
                        .map(|&index| self.entry_mutation(index))
                        .collect::<Result<Vec<_>, _>>()?
                        .into_iter()
                        .filter(|data| !data.is_empty())
                        .map(|data| crate::accord::apply::ApplyMutation {
                            data,
                            t: commit_t,
                            deps: deps.clone(),
                        })
                        .collect();
                    applier.apply_writeset(txn_id, owned).map_err(|e| {
                        AccordDriverError::Network(format!("coordinator local apply failed: {e}"))
                    })?;
                }
            }
            if let Some(started) = t_local_apply {
                tracing::info!(
                    local_apply_ms = started.elapsed().as_millis() as u64,
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    "accord apply_phase: coordinator's own apply (concurrent with the remote fan-out)"
                );
            }
            Ok(())
        };

        // Apply quorum: the SAME per-shard rule as Commit (reusing the
        // `participant` built above). An Apply ack is an `AccordApplyOK` whose
        // payload's `txn_id` matches THIS transaction. An empty body or an
        // unparseable payload is NOT an ack: a bare ApplyOK proves nothing about
        // which transaction (if any) the peer applied, so it must never count
        // toward the quorum. This is a safety check, not an affordance — the
        // only senders that ever emitted a bare ApplyOK were test doubles.
        let local_state = if self_is_replica {
            self.local_accord_state.clone()
        } else {
            None
        };
        let local_apply_wait = async move {
            match local_state {
                Some(state) => {
                    crate::accord::handlers::await_txn_applied_within(&state, txn_id, bound).await
                }
                None => true,
            }
        };

        // Single-key keeps the v1 `AccordApply` wire (byte-identical). Multi-key
        // sends each replica a per-replica `AccordApplyV2` scoped to the keys it
        // owns, so a replica never persists a key it is not a replica for. Fanout
        // runs alongside the local dependency wait: a parked coordinator replica
        // must not suppress Apply propagation to the other replicas.
        let remote_apply = async {
            let apply_txn = txn_id;
            let is_apply_ok = move |r: &ferrosa_net::error::Result<Message>| {
                matches!(r, Ok(Message::AccordApplyOK(b))
                    if bincode::deserialize::<ApplyOkPayload>(b)
                        .map(|ok| ok.txn_id == apply_txn)
                        .unwrap_or(false))
            };
            if self.write_set.len() == 1 {
                let apply_bytes = self.apply_payload_bytes()?;
                let apply_msg = Message::AccordApply(Bytes::from(apply_bytes));
                Ok::<ApplyFanout, AccordDriverError>(
                    self.quorum_broadcast_within(apply_msg, &participant, is_apply_ok, bound)
                        .await,
                )
            } else {
                // Bound the fan-out: one replica's payload resident at a time,
                // not every replica's at once (see `apply_fanout_bounded`).
                self.apply_fanout_bounded_within(&participant, is_apply_ok, bound)
                    .await
            }
        };
        // ------------------------------------------------------------------
        // SECURE THE APPLY QUORUM BEFORE THE COORDINATOR WRITES ITS OWN SHARD.
        //
        // `local_apply` above writes the coordinator's OWN ~1/N of the write-set.
        // It used to be joined with the remote fan-out, so when the fan-out then
        // failed the coordinator had ALREADY durably applied its shard — and the
        // abandon path told the client the transaction was "NOT committed; safe to
        // retry" while that shard stayed committed and readable. A retry could then
        // double-apply, and every replica could observe rows from a transaction it
        // was told never happened. That is the one-third-of-rows-after-an-abandon
        // defect this ordering exists to prevent.
        //
        // The apply quorum (which counts the coordinator itself) being met is the
        // point of no return: before it, NO replica has applied, so an abandon is
        // truthful and leaves nothing behind; after it, the transaction is committed
        // and durably applied on a quorum, so it must NOT be reported as abandoned.
        // ------------------------------------------------------------------
        let fanout = remote_apply.await?;
        let apply_ok = fanout.quorum_reached;
        if residency_profile {
            tracing::info!(
                phase = "apply_phase.remote_decided",
                apply_ok,
                live_mib = ferrosa_common::mem_probe::live_mib(),
                peak_mib = ferrosa_common::mem_probe::peak_mib(),
                "accord apply residency"
            );
        }

        if !apply_ok {
            if fanout.peer_acks == 0 {
                // ZERO verified acks: no replica is known to have applied. The
                // coordinator has not written yet, and the apply quorum (self + the
                // remotes) was not met with a single ack, so nothing durable exists.
                // Rolling the transaction back is the true outcome, and finalizing it
                // as a no-write releases any successor parked behind it, so one slow
                // apply can never poison the key. The client is told it did not
                // commit and may retry.
                let timeout = bound;
                tracing::error!(
                    txn_id = ?txn_id,
                    unmet = ?participant.shards.len(),
                    ?timeout,
                    "accord: Apply quorum not reached within the dependency-wait bound with \
                     zero verified acks — abandoning the transaction (NOT committed; safe \
                     to retry)"
                );
                self.finalize_no_write().await;
                return Err(AccordDriverError::TxnAbandoned { timeout });
            }
            // PARTIAL APPLY: at least one replica returned a verified ApplyOK, and a
            // replica writes its rows durably BEFORE it acks. The transaction is
            // therefore COMMITTED and durably applied on those replicas even though
            // the Apply quorum was not reached inside the bound. This must NOT be
            // reported as an abandon: "NOT committed; safe to retry" would invite a
            // retry that double-applies the rows the acked replicas already hold.
            // Fail loud with a non-retryable error; the replicas that did not ack
            // converge on the committed transaction through recovery. NOTE:
            // `finalize_no_write` is deliberately NOT called here — rolling back a
            // committed transaction would be a second lie.
            //
            // The coordinator's OWN shard is converged HERE, before the error is
            // returned. The transaction is COMMITTED, so leaving its own shard
            // unwritten would strand it as a permanent dependency on the
            // coordinator's own keys: every later read or snapshot barrier there
            // dep-waits on it and abstains ("PostgreSQL snapshot barrier
            // dependencies were not applied locally") until a restart — the wedge
            // this branch must not create. Deferring the own-shard apply to the
            // quorum exists to keep the ABANDON truthful; this branch never
            // abandons, so converging here cannot make any client-visible report
            // false. It is the same progress recovery would make, not deferred to
            // it.
            let (local_apply_result, local_applied) = tokio::join!(local_apply, local_apply_wait);
            if let Err(error) = local_apply_result {
                tracing::error!(
                    txn_id = ?txn_id,
                    %error,
                    "accord: coordinator's own-shard apply failed on the committed-but-not-\
                     quorum path; its replica converges via recovery"
                );
            }
            if !local_applied {
                tracing::error!(
                    txn_id = ?txn_id,
                    ?bound,
                    "accord: coordinator's own shard did not reach Applied on the \
                     committed-but-not-quorum path; its replica converges via recovery"
                );
            }
            tracing::error!(
                txn_id = ?txn_id,
                acked = fanout.peer_acks,
                shards = participant.shards.len(),
                ?bound,
                "accord: Apply reached a verified replica but not the quorum within the \
                 dependency-wait bound — the transaction is COMMITTED and durably applied \
                 on those replicas (NOT an abandon; a retry would double-apply)"
            );
            return Err(AccordDriverError::Network(format!(
                "accord: Apply quorum not reached within {bound:?}, but {} replica(s) durably \
                 applied this transaction — it IS committed and will converge (NOT an \
                 abandon; do NOT retry, a retry would double-apply)",
                fanout.peer_acks
            )));
        }

        // The Apply quorum is secured. Only NOW does the coordinator persist its own
        // shard and wait for it to reach `Applied`. Because the write follows the
        // decision, a failure here can never be reported as the retryable
        // "abandoned" outcome — the transaction is committed and a quorum already
        // holds it.
        let (local_apply_result, local_applied) = tokio::join!(local_apply, local_apply_wait);
        local_apply_result?;
        if !local_applied {
            let state = if let Some(local_sm) = &self.local_accord_state {
                crate::accord::handlers::on_state_machine(local_sm, move |sm| {
                    sm.get_state(&txn_id).map(|txn| {
                        let dependencies = txn
                            .deps
                            .iter()
                            .map(|dependency| {
                                (
                                    *dependency,
                                    sm.get_state(dependency).map(|state| state.phase),
                                )
                            })
                            .collect::<Vec<_>>();
                        (
                            txn.phase,
                            dependencies,
                            txn.result.as_ref().map_or(0, Vec::len),
                        )
                    })
                })
                .await
            } else {
                None
            };
            tracing::error!(
                txn_id = ?txn_id,
                ?state,
                owned_write_count = self.write_set.iter().enumerate().filter(|(index, _)| self.replica_owns_index(self_id, *index)).count(),
                ?bound,
                "accord: coordinator local Apply did not reach Applied within the \
                 dependency-wait bound after the Apply quorum was secured"
            );
            // The transaction is COMMITTED (a Commit quorum succeeded) and DURABLY
            // APPLIED on an Apply quorum, so it must NOT be reported as an abandon:
            // remotes already hold its rows, and "safe to retry" would invite a
            // double-apply. This is a local-replica durability/latency fault; the
            // coordinator's own copy converges via recovery, and its read path
            // dep-waits on the still-pending entry until it lands. Fail loud with a
            // non-retryable error rather than lying about the transaction's fate.
            return Err(AccordDriverError::Network(format!(
                "coordinator local Apply did not reach Applied within {bound:?} after the \
                 Apply quorum was secured; the transaction is committed and durably applied \
                 on a quorum — its local replica will converge (NOT an abandon)"
            )));
        }

        tracing::debug!(
            txn_id = ?txn_id,
            "accord: Apply phase complete — [applied]=true"
        );

        Ok((commit_t, commit_deps))
    }

    /// Build the single-shard participant set for the current write-set: every
    /// key maps to the full `replica_ids`, i.e. one shard. This is the
    /// behavior-preserving default (per-shard quorum over one shard ==
    /// `slow_quorum_size(rf)`); the per-key `ring.replicas(token, rf)` fan-out
    /// that produces multiple shards is a follow-up increment.
    fn single_shard_participant(&self) -> crate::accord::shard_quorum::ParticipantSet {
        let keys: Vec<Vec<u8>> = self.write_set.iter().map(|e| e.key.clone()).collect();
        let replica_ids = self.replica_ids.clone();
        crate::accord::shard_quorum::ParticipantSet::build(&keys, |_| replica_ids.clone())
    }

    /// Fan `msg` out to the replica set and decide success by **per-shard** slow
    /// quorum: every shard in `participant` must independently reach
    /// `slow_quorum_size(shard_rf)`. The coordinator's own replica is an implicit
    /// ack (it drove the protocol and its self-send is unreachable). `is_ack`
    /// decides whether a peer's response counts. Returns true iff every shard
    /// reached quorum.
    pub(crate) async fn quorum_broadcast(
        &self,
        msg: Message,
        participant: &crate::accord::shard_quorum::ParticipantSet,
        is_ack: impl Fn(&ferrosa_net::error::Result<Message>) -> bool,
    ) -> bool {
        // Same message to every peer — the degenerate case of the per-peer
        // fan-out (used by PreAccept/Commit/Read and single-key Apply, whose
        // payload is key-independent or the same for all replicas). The lane's
        // default timeout bounds the RPC; an APPLY that must be bounded by the
        // operator-tunable transaction bound uses `quorum_broadcast_within`.
        self.quorum_broadcast_per_peer(participant, |_| msg.clone(), is_ack, Lane::Data.timeout())
            .await
    }

    /// Like [`Self::quorum_broadcast`] but bounds every peer RPC by `timeout` instead of
    /// the lane's fixed default.
    ///
    /// This is what lets `FERROSA_ACCORD_TXN_TIMEOUT_SECS` govern the bound the abandon
    /// message NAMES: the Apply fan-out's per-peer RPC is bounded by the configured
    /// transaction bound rather than the hard-coded [`Lane::Data`] constant, so tuning the
    /// knob really does move the wait that decides an abandon.
    pub(crate) async fn quorum_broadcast_within(
        &self,
        msg: Message,
        participant: &crate::accord::shard_quorum::ParticipantSet,
        is_ack: impl Fn(&ferrosa_net::error::Result<Message>) -> bool,
        timeout: std::time::Duration,
    ) -> ApplyFanout {
        // Count the acks the predicate certifies: a verified ApplyOK is a remote
        // replica that wrote its rows durably before answering. This is the
        // single-key apply path's only source of partial-apply evidence, and it
        // never counts the coordinator's own implicit self-ack (the per-peer
        // fan-out skips `self_id`), which is not evidence of a durable apply.
        let peer_acks = std::sync::atomic::AtomicUsize::new(0);
        let quorum_reached = self
            .quorum_broadcast_per_peer(
                participant,
                |_| msg.clone(),
                |r| {
                    let ack = is_ack(r);
                    if ack {
                        peer_acks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    ack
                },
                timeout,
            )
            .await;
        ApplyFanout {
            quorum_reached,
            peer_acks: peer_acks.load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// Apply fan-out that keeps AT MOST `APPLY_FANOUT_WINDOW` replica payloads
    /// resident at a time, and lets the sends OVERLAP.
    ///
    /// `apply_v2_messages` builds and serializes every replica's payload up front
    /// and holds them all simultaneously. For a large multi-key transaction (a
    /// transactional `COPY`) that is one full copy of the write-set PER REPLICA
    /// resident at once — the largest coordinator-only allocation on the commit's
    /// peak (measured: the coordinator peaked ~1.5 GB above the replicas it
    /// coordinates).
    ///
    /// Both axes matter and getting one right is a trap this has already fallen
    /// into once: bounding memory by sending SEQUENTIALLY made the coordinator pay
    /// the SUM of replica apply latencies instead of the MAX, measured as 57% of a
    /// large commit (peer acks were a staircase — 2.36 s, 4.84 s, 7.17 s — while
    /// each replica's own apply took under 0.5 s). Hence a window rather than
    /// strict serialization. Success is decided by the SAME per-shard quorum
    /// accounting `quorum_broadcast_per_peer` uses, including the coordinator's
    /// implicit self-ack.
    ///
    /// The per-peer payload is built ONCE and shared when the write-set is the
    /// same for every peer — see [`Self::apply_payload_is_uniform`]. A single
    /// `bincode` frame is serialized (borrowing the write-set, so not even one
    /// clone of it is materialized) and handed to each peer by refcount, instead
    /// of copying the write-set, reading each staged payload back from disk and
    /// re-serializing the whole frame once PER PEER.
    ///
    /// Retained for the wire-scoping tests only; production calls
    /// [`Self::apply_fanout_bounded_within`] directly with the configured bound.
    #[cfg(test)]
    async fn apply_fanout_bounded(
        &self,
        participant: &crate::accord::shard_quorum::ParticipantSet,
        is_ack: impl Fn(&ferrosa_net::error::Result<Message>) -> bool,
    ) -> Result<bool, AccordDriverError> {
        self.apply_fanout_bounded_within(participant, is_ack, Lane::Data.timeout())
            .await
            .map(|outcome| outcome.quorum_reached)
    }

    /// [`Self::apply_fanout_bounded`] with an explicit per-peer RPC timeout, so the Apply
    /// fan-out is bounded by the operator-tunable transaction bound rather than the
    /// hard-coded [`Lane::Data`] constant.
    async fn apply_fanout_bounded_within(
        &self,
        participant: &crate::accord::shard_quorum::ParticipantSet,
        is_ack: impl Fn(&ferrosa_net::error::Result<Message>) -> bool,
        timeout: std::time::Duration,
    ) -> Result<ApplyFanout, AccordDriverError> {
        use crate::accord::wire::{ApplyV2Payload, WriteSetEntry};
        use futures::StreamExt;
        let txn_id = self.coordinator.txn_id;
        let self_id = self.self_id;
        let mut quorum = participant.quorum();
        if self.replica_ids.contains(&self_id) && self_id != uuid::Uuid::nil() {
            quorum.record_node_ack(self_id);
        }
        if quorum.all_reached() {
            // The coordinator's own implicit self-ack alone satisfied every shard
            // (it is the only replica of its shards). No peer is due an ack, but no
            // peer can have applied either; the quorum is reached and the
            // coordinator's own write follows in `apply_phase_within`.
            return Ok(ApplyFanout {
                quorum_reached: true,
                peer_acks: 0,
            });
        }
        // Send to every replica CONCURRENTLY, up to a small in-flight window.
        //
        // This loop used to `send(..).await` one peer at a time: peer 2's payload
        // was not even BUILT until peer 1 had finished applying and replied. With
        // a 3-node RF=1 cluster each replica owns ~1/N of the write-set, so a
        // 1.1M-row commit serialized N replica applies and paid the sum instead of
        // the max — the Apply phase (≈57% of COMMIT) was latency-bound on the
        // replica count, not on any single replica's work (each replica's own
        // `apply_batch` is a small fraction of its apply latency). The window keeps
        // resident bytes bounded the same way the old code did — only the
        // serialized frame of an in-flight send is held, and at most
        // `APPLY_FANOUT_WINDOW` of them — while removing the N-fold serialization.
        // Distinct remote replicas that acknowledged a durable apply. This is the
        // partial-apply evidence the abandon decision reads: a replica writes its
        // rows durably before it acks, so ANY verified ack here means this
        // transaction is committed on that replica.
        let mut peer_acks = 0usize;
        // Replicas whose ack is verified. They are NOT re-sent to: a re-sent
        // Apply is a durable no-op there, and re-dialling them would hold the
        // round on replicas that have already answered.
        let mut acked: std::collections::HashSet<uuid::Uuid> = std::collections::HashSet::new();
        let profile = txn_profile_enabled();
        let t_fanout = profile.then(std::time::Instant::now);
        let mut serialize_ns = 0u64;
        let mut ack_ms: Vec<u64> = Vec::new();
        let log_fanout = |serialize_ns: u64, ack_ms: &[u64], frame_bytes: usize, shared: bool| {
            if let Some(started) = t_fanout {
                // debug!, not info!: this fires once per transaction (behind
                // `FERROSA_PG_COMMIT_PROFILE`) and carries a `txn_id`. The
                // `consensus_logging_is_bounded` guard forbids a per-transaction
                // log at INFO because such lines saturated the disk the CQL
                // runtime needs and stopped consensus answering read votes.
                // Profile-gating alone is not sufficient — the guard is about the
                // level, not how often the profile is enabled.
                tracing::debug!(
                    txn_id = ?txn_id,
                    peers = ack_ms.len(),
                    fanout_ms = started.elapsed().as_millis() as u64,
                    serialize_ms = serialize_ns as f64 / 1_000_000.0,
                    // The largest per-peer frame put on the wire, and whether one
                    // frame was shared by every peer (uniform write-set) or each
                    // peer got its own scoped frame. This is the number the
                    // Data-lane wait bound is actually spent on.
                    frame_bytes = frame_bytes,
                    shared_frame = shared,
                    max_ack_ms = ack_ms.iter().copied().max().unwrap_or(0),
                    sum_ack_ms = ack_ms.iter().sum::<u64>(),
                    live_mib = ferrosa_common::mem_probe::live_mib(),
                    "accord apply_fanout attribution"
                );
            }
        };
        // Cap'n Proto is used only when EVERY peer we dial decodes it. During a rolling
        // upgrade (a mixed cluster) this is false for at least one peer, and the whole
        // fan-out falls back to the bincode `AccordApplyV2` frame rather than sending one
        // peer a type byte it would reject and drop the connection on. This is the
        // `CAP_ACCORD_CAPNP` version-skew contract: an un-upgraded peer always receives a
        // frame it can decode. The region-REFERENCE form is preferred when EVERY dialed
        // peer advertises `CAP_ACCORD_APPLY_REGION`: it carries the same header plus ONE
        // bulk region instead of a capnp struct per entry.
        let mut capnp = true;
        let mut region = true;
        let mut compressed_region = true;
        let mut any_remote = false;
        for &peer in self.replica_ids.iter().filter(|&&id| id != self_id) {
            any_remote = true;
            if !self.peers.supports_accord_capnp(peer).await {
                capnp = false;
                region = false;
                break;
            }
            if !self.peers.supports_accord_apply_region(peer).await {
                region = false;
            }
            if !self
                .peers
                .supports_accord_apply_region_compressed(peer)
                .await
            {
                compressed_region = false;
            }
        }
        let capnp = capnp && any_remote;
        let region = region && any_remote;
        // Compression is opt-in (`FERROSA_ACCORD_COMPRESSION*`, default `none` — see
        // `accord/compression.rs`) AND requires EVERY peer to advertise
        // `CAP_ACCORD_APPLY_REGION_COMPRESSED`. Gated separately on purpose: a peer that
        // decodes the uncompressed region form must never be handed a compressed body, so
        // turning the tunable on cannot by itself widen what we send.
        let region_compression = crate::accord::compression::configured_region_compression();
        let compress_region = region && compressed_region && !region_compression.is_none();
        // The capnp body's total-order stamp, mirrored from the driver's transaction id.
        let accord_txn_id = ferrosa_net::protocol::AccordTxnId {
            epoch: txn_id.0.epoch,
            time: txn_id.0.time,
            seq: txn_id.0.seq,
            node: txn_id.0.node,
        };
        // Build one wire frame for a set of BORROWED entries. The region form (when every
        // peer advertises `CAP_ACCORD_APPLY_REGION`) writes the mutation bytes into ONE
        // contiguous region right after a small index header — no per-entry capnp struct,
        // and the partition keys are not carried (the frame is already scoped). The
        // capnp-inline form writes each entry's bytes straight into the arena (one copy);
        // the legacy bincode twin (a peer that did not advertise the capability) keeps the
        // exact bytes that path always shipped.
        let encode_frame = |entries: &[(&[u8], &[u8])]| -> Result<Bytes, AccordDriverError> {
            if region {
                let mutations = entries.iter().map(|(_, mutation)| *mutation);
                let encoded = if compress_region {
                    ferrosa_net::protocol::encode_accord_apply_v2_region_with_compression(
                        accord_txn_id,
                        mutations,
                        region_compression,
                    )
                } else {
                    ferrosa_net::protocol::encode_accord_apply_v2_region(accord_txn_id, mutations)
                };
                encoded
                    .map(Bytes::from)
                    .map_err(|e| AccordDriverError::Codec(e.to_string()))
            } else if capnp {
                ferrosa_net::protocol::encode_accord_apply_v2(
                    accord_txn_id,
                    entries.iter().copied(),
                )
                .map(Bytes::from)
                .map_err(|e| AccordDriverError::Codec(e.to_string()))
            } else {
                let writes: Vec<WriteSetEntry> = entries
                    .iter()
                    .map(|(key, mutation)| WriteSetEntry {
                        key: key.to_vec(),
                        mutation: mutation.to_vec(),
                    })
                    .collect();
                let payload = ApplyV2Payload { txn_id, writes };
                bincode::serialize(&payload)
                    .map(Bytes::from)
                    .map_err(|e| AccordDriverError::Codec(e.to_string()))
            }
        };
        // When every peer owns every key, the per-peer payload is IDENTICAL: build
        // and serialize it ONCE, borrowing the write-set, and share the frame by
        // refcount. This is where the fan-out's cost collapses — the old code
        // copied the whole write-set, read every staged payload back from disk and
        // re-serialized the frame once PER PEER (measured 1321 ms of a 3030 ms
        // fan-out at N=100k, and N-1 redundant write-set copies resident at peak).
        // Each staged payload is read from local temp storage exactly once here,
        // not once per peer.
        let shared: Option<Bytes> = if self.apply_payload_is_uniform() {
            let t_build = profile.then(std::time::Instant::now);
            let entries = self.borrowed_write_set_entries(|_| true)?;
            let bytes = encode_frame(&entries)?;
            if let Some(started) = t_build {
                serialize_ns += u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            }
            // The borrows are dropped here; only the shared frame stays resident, and
            // every peer's send borrows it by refcount.
            drop(entries);
            Some(bytes)
        } else {
            None
        };
        let send = move |transport: Arc<dyn AccordTransport>, peer_id, bytes| {
            let pushed = std::time::Instant::now();
            async move {
                let msg = if region {
                    Message::AccordApplyV2Region(bytes)
                } else if capnp {
                    Message::AccordApplyV2Capnp(bytes)
                } else {
                    Message::AccordApplyV2(bytes)
                };
                let result = transport
                    .send_with_timeout(peer_id, msg, Lane::Data, timeout)
                    .await;
                if let Err(error) = &result {
                    tracing::warn!(
                        txn_id = ?txn_id,
                        error = %error,
                        peer = ?peer_id,
                        "accord: quorum broadcast RPC failed"
                    );
                }
                (peer_id, result, pushed)
            }
        };
        let mut frame_bytes: usize = 0;
        loop {
            // ONE bounded round over the replicas whose shard ack is still
            // missing. A round that adds NO verified ack is the signature of a
            // genuinely unreachable shard, and that is when the fan-out stops. A
            // round that MOVED a shard means at least one replica was merely
            // slower than one RPC deadline, so the replicas that did not answer
            // get a RE-SENT Apply: the bound is a detector over the whole phase,
            // never a per-peer verdict, and one slow peer's ack must not decide a
            // transaction's fate while a quorum of replicas is up (CL-71). The
            // re-send is safe — the Apply carries the SAME `txn_id`, so the
            // replica's idempotency record makes it a durable no-op, and a
            // replica that already applied answers at once.
            let evidence_before = peer_acks;
            let mut inflight = futures::stream::FuturesUnordered::new();
            // Collected (not a filtered iterator): the round mutates `acked` as
            // acks land, and the peer set must be fixed for the whole round.
            let peers: Vec<uuid::Uuid> = self
                .replica_ids
                .iter()
                .copied()
                .filter(|&id| id != self_id && !acked.contains(&id))
                .collect();
            let mut peers = peers.into_iter();
            loop {
                while inflight.len() < APPLY_FANOUT_WINDOW {
                    let Some(peer_id) = peers.next() else { break };
                    let bytes: Bytes = match &shared {
                        // ONE allocation, refcounted to each in-flight peer.
                        Some(frame) => frame.clone(),
                        None => {
                            let t_build = profile.then(std::time::Instant::now);
                            // Borrow each owned entry (a staged payload is a slice of the
                            // spill's mapping, never a clone from a resident copy — for a
                            // staged write-set the stored `mutation` is EMPTY, so the old
                            // clone would have shipped empty writes), then write the frame
                            // straight from those borrows.
                            let entries = self.borrowed_write_set_entries(|index| {
                                self.replica_owns_index(peer_id, index)
                            })?;
                            let bytes = encode_frame(&entries)?;
                            if let Some(started) = t_build {
                                serialize_ns +=
                                    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
                            }
                            // Free the borrows before the RPC: only the frame is resident
                            // while the send is in flight.
                            drop(entries);
                            bytes
                        }
                    };
                    frame_bytes = frame_bytes.max(bytes.len());
                    if profile && ferrosa_common::mem_probe::installed() {
                        tracing::info!(
                            phase = "apply.frame_built",
                            frame_bytes = bytes.len(),
                            inflight = inflight.len() + 1,
                            live_mib = ferrosa_common::mem_probe::live_mib(),
                            "accord apply residency"
                        );
                    }
                    inflight.push(send(Arc::clone(&self.peers), peer_id, bytes));
                }
                let Some((peer_id, result, pushed)) = inflight.next().await else {
                    break;
                };
                if profile {
                    ack_ms.push(pushed.elapsed().as_millis() as u64);
                }
                if is_ack(&result) {
                    peer_acks += 1;
                    acked.insert(peer_id);
                    quorum.record_node_ack(peer_id);
                    if quorum.all_reached() {
                        log_fanout(serialize_ns, &ack_ms, frame_bytes, shared.is_some());
                        // Commit already reached these replicas. Dropping an Apply
                        // leaves later snapshots waiting for a payload that never
                        // arrives. Finish outstanding sends and feed the remaining
                        // uniform replicas from the same refcounted frame.
                        if !inflight.is_empty() || (shared.is_some() && peers.len() > 0) {
                            let transport = Arc::clone(&self.peers);
                            tokio::spawn(async move {
                                if let Some(frame) = shared {
                                    for peer in peers {
                                        if inflight.len() == APPLY_FANOUT_WINDOW {
                                            inflight.next().await;
                                        }
                                        inflight.push(send(
                                            Arc::clone(&transport),
                                            peer,
                                            frame.slice(..),
                                        ));
                                    }
                                }
                                while inflight.next().await.is_some() {}
                            });
                        }
                        return Ok(ApplyFanout {
                            quorum_reached: true,
                            peer_acks,
                        });
                    }
                }
            }
            if peer_acks == evidence_before {
                break;
            }
        }
        log_fanout(serialize_ns, &ack_ms, frame_bytes, shared.is_some());
        Ok(ApplyFanout {
            quorum_reached: quorum.all_reached(),
            peer_acks,
        })
    }

    /// Like [`quorum_broadcast`](Self::quorum_broadcast) but builds a **distinct
    /// message per peer** via `build_msg(peer_id)`. This is what lets the
    /// multi-key Apply send each replica an `AccordApplyV2` scoped to only the
    /// keys it owns, while still deciding success by the same per-shard quorum.
    pub(crate) async fn quorum_broadcast_per_peer(
        &self,
        participant: &crate::accord::shard_quorum::ParticipantSet,
        build_msg: impl Fn(uuid::Uuid) -> Message,
        is_ack: impl Fn(&ferrosa_net::error::Result<Message>) -> bool,
        timeout: std::time::Duration,
    ) -> bool {
        use futures::StreamExt;

        let self_id = self.self_id;
        let mut quorum = participant.quorum();
        if self.replica_ids.contains(&self_id) && self_id != uuid::Uuid::nil() {
            quorum.record_node_ack(self_id);
        }

        let txn_id = self.coordinator.txn_id;
        if quorum.all_reached() {
            return true;
        }
        let mut pending = futures::stream::FuturesUnordered::new();
        for &peer_id in self.replica_ids.iter().filter(|&&id| id != self_id) {
            let peers = Arc::clone(&self.peers);
            let msg = build_msg(peer_id);
            pending.push(async move {
                let result = peers
                    .send_with_timeout(peer_id, msg, Lane::Data, timeout)
                    .await;
                if let Err(error) = &result {
                    tracing::warn!(
                        txn_id = ?txn_id,
                        error = %error,
                        peer = ?peer_id,
                        "accord: quorum broadcast RPC failed"
                    );
                }
                (peer_id, result)
            });
        }
        let (response_tx, mut response_rx) =
            tokio::sync::mpsc::channel(self.replica_ids.len().max(1));
        tokio::spawn(async move {
            while let Some(response) = pending.next().await {
                let _ = response_tx.send(response).await;
            }
        });

        while let Some((peer_id, result)) = response_rx.recv().await {
            if is_ack(&result) {
                quorum.record_node_ack(peer_id);
                if quorum.all_reached() {
                    // A quorum makes this phase durable. The fanout task keeps
                    // sending to remaining peers without holding the PostgreSQL
                    // session on a slow or unavailable minority replica.
                    return true;
                }
            }
        }
        quorum.all_reached()
    }

    /// The transaction ID assigned to this coordinator's transaction.
    pub fn txn_id(&self) -> TxnId {
        self.coordinator.txn_id
    }

    /// Number of round-trips completed (1 for fast path, 2 for slow path).
    pub fn rtt_count(&self) -> u32 {
        self.coordinator.rtt_count()
    }
}

// ===========================================================================
// Tests
// ===========================================================================

/// Drain the PreAccept fan-out of a transaction that already failed and
/// no-write-finalize every replica whose PreAccept registered it late.
///
/// The coordinator returns as soon as the round is doomed, and its caller
/// finalizes every replica at once. A PreAccept still in flight can land on a
/// slow replica AFTER that finalize and register the txn there again, which
/// would leave it a pending conflict forever (FMEA CL-20). Each such late
/// registration answers here, so it gets its own finalize.
async fn finalize_late_preaccept_registrations(
    mut responses: tokio::sync::mpsc::Receiver<(uuid::Uuid, ferrosa_net::error::Result<Message>)>,
    peers: Arc<dyn crate::accord::transport::AccordTransport>,
    txn_id: TxnId,
) {
    use crate::accord::wire::ApplyPayload;
    let payload = ApplyPayload {
        txn_id,
        result_data: Vec::new(),
    };
    let msg = match bincode::serialize(&payload) {
        Ok(bytes) => Message::AccordApply(Bytes::from(bytes)),
        Err(e) => {
            tracing::error!(txn_id = ?txn_id, error = %e, "accord: encode late no-write finalize failed");
            return;
        }
    };
    while let Some((peer, result)) = responses.recv().await {
        let registered = matches!(&result, Ok(Message::AccordPreAcceptOK(b)) if !b.is_empty());
        if !registered {
            continue;
        }
        let undelivered =
            deliver_no_write_finalize(&peers, vec![peer], &msg, txn_id, NO_WRITE_FINALIZE_RETRY)
                .await;
        if !undelivered.is_empty() {
            tracing::error!(
                txn_id = ?txn_id,
                peer = %peer,
                "accord: a late PreAccept registered a failed transaction and its no-write \
                 finalize never reached the replica; reads and snapshot barriers on its keys \
                 there will dep-wait and abstain until it is recovered"
            );
        }
    }
}

/// How hard the no-write finalize tries to reach each replica.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FinalizeRetry {
    pub(crate) attempts: u32,
    pub(crate) first_backoff: std::time::Duration,
    pub(crate) max_backoff: std::time::Duration,
}

/// About 25 s in total: long enough to ride out a paused or overloaded
/// replica, bounded so a dead one does not hold the task forever.
pub(crate) const NO_WRITE_FINALIZE_RETRY: FinalizeRetry = FinalizeRetry {
    attempts: 8,
    first_backoff: std::time::Duration::from_millis(200),
    max_backoff: std::time::Duration::from_secs(5),
};

/// Send the no-write finalize to every replica in `remotes`, retrying each
/// one with capped exponential backoff until it acks or `retry.attempts` run
/// out. Returns the replicas that never acked.
///
/// A replica that misses the finalize keeps the failed transaction as a
/// pending conflict on its keys; every later read or snapshot barrier there
/// dep-waits on it and abstains. It was sent once; on 2026-09-28 a timed-out
/// send left a live replica blocked and failed a Jepsen snapshot barrier.
///
/// Logs the edges per replica: the first failure (with the peer) and a later
/// recovery, not every attempt.
pub(crate) async fn deliver_no_write_finalize(
    peers: &Arc<dyn crate::accord::transport::AccordTransport>,
    remotes: Vec<uuid::Uuid>,
    msg: &Message,
    txn_id: TxnId,
    retry: FinalizeRetry,
) -> Vec<uuid::Uuid> {
    let per_replica = remotes.into_iter().map(|peer_id| {
        let peers = Arc::clone(peers);
        let msg = msg.clone();
        async move {
            let mut backoff = retry.first_backoff;
            for attempt in 1..=retry.attempts {
                match peers.send(peer_id, msg.clone(), Lane::Data).await {
                    Ok(_) => {
                        if attempt > 1 {
                            // debug: per-transaction, and the hot-path log rule
                            // (tests/consensus_logging_is_bounded.rs) forbids
                            // INFO with a txn_id here.
                            tracing::debug!(
                                txn_id = ?txn_id, peer = %peer_id, attempt,
                                "accord: no-write finalize reached the replica after retrying"
                            );
                        }
                        return None;
                    }
                    Err(e) => {
                        if attempt == 1 {
                            tracing::warn!(
                                txn_id = ?txn_id, peer = %peer_id, error = %e,
                                "accord: no-write finalize RPC failed; retrying with backoff"
                            );
                        }
                        if attempt < retry.attempts {
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(retry.max_backoff);
                        }
                    }
                }
            }
            Some(peer_id)
        }
    });
    futures::future::join_all(per_replica)
        .await
        .into_iter()
        .flatten()
        .collect()
}

#[cfg(test)]
mod tests {

    /// The abandoned-transaction error must be distinguishable BY THE CLIENT.
    ///
    /// The committer erases this typed error to a `reason: String` before the
    /// PostgreSQL front end sees it, so the front end classifies by prefix. If the
    /// prefix drifts, an abandoned (retryable) transaction is reported as an
    /// opaque 58000 fault and a client cannot tell "retry me" from "broken".
    #[test]
    fn an_abandoned_transaction_carries_the_client_signal() {
        let rendered = AccordDriverError::TxnAbandoned {
            timeout: std::time::Duration::from_secs(5),
        }
        .to_string();
        assert!(
            rendered.starts_with("abandoned:"),
            "the `abandoned:` prefix is the client contract; got {rendered:?}"
        );
        assert!(
            rendered.contains("NOT committed"),
            "the client must be told the transaction did not commit; got {rendered:?}"
        );
    }

    /// Control: no OTHER apply failure may carry the retryable prefix, or every
    /// quorum error would be reported to the client as safe to retry — the exact
    /// opposite of telling it the truth.
    #[test]
    fn other_driver_errors_do_not_carry_the_abandoned_prefix() {
        for error in [
            AccordDriverError::QuorumUnavailable,
            AccordDriverError::SnapshotStale,
        ] {
            assert!(
                !error.to_string().starts_with("abandoned:"),
                "{error} must not be advertised as retryable"
            );
        }
    }

    /// A replica that answers without voting must be counted, not skipped.
    ///
    /// The replica encodes a `Nack`, a state machine that could not persist,
    /// and any unexpected response all as an EMPTY `AccordPreAcceptOK`. The
    /// coordinator skipped every one with a bare `Ok(_) => {}`, so a round that
    /// collected no votes reported "quorum unavailable" and nothing more.
    ///
    /// That is how the 2026-06 FileSyncWriter failure hid: PreAccept could not
    /// persist, so no replica voted, and the only symptom was an unexplained
    /// quorum error. Counting the outcomes does not make an empty payload
    /// informative by itself, but it distinguishes "nobody answered" from
    /// "everybody answered and nobody voted" -- which are different bugs.
    #[test]
    fn a_reply_without_a_vote_is_counted_separately_from_a_failed_rpc() {
        let voted = Message::AccordPreAcceptOK(bytes::Bytes::from_static(b"payload"));
        let empty = Message::AccordPreAcceptOK(bytes::Bytes::new());

        assert_eq!(
            classify_preaccept_response(Ok(&voted)),
            PreAcceptOutcome::Vote
        );
        assert_eq!(
            classify_preaccept_response(Ok(&empty)),
            PreAcceptOutcome::NoVote,
            "an empty payload is an answer, not a missing one"
        );
        assert_eq!(
            classify_preaccept_response(Err(())),
            PreAcceptOutcome::RpcFailed,
            "a peer that never answered is a different failure from one that \
             answered without voting"
        );
    }

    /// An unexpected message type is a non-vote, not a vote.
    ///
    /// Worth pinning: the vote arm matches a NON-EMPTY AccordPreAcceptOK
    /// specifically, so a differently-shaped reply must not be mistaken for
    /// agreement.
    #[test]
    fn an_unexpected_message_is_not_a_vote() {
        let other = Message::AccordAcceptOK(bytes::Bytes::from_static(b"not-preaccept"));
        assert_eq!(
            classify_preaccept_response(Ok(&other)),
            PreAcceptOutcome::NoVote
        );
    }

    /// The row `quorum` of `reads` agree on, counted as the coordinator does.
    fn agreed_row(reads: &[Vec<u8>], quorum: usize) -> Option<Vec<u8>> {
        let mut votes = RowVotes::default();
        for read in reads {
            votes.push(read.to_vec());
        }
        assert_eq!(votes.received, reads.len());
        let decided = votes.is_decided(quorum);
        let agreed = votes.into_agreed(quorum);
        assert_eq!(decided, agreed.is_some(), "both must see the same quorum");
        agreed
    }

    /// F+1 agreement means a MAJORITY agrees, not that every replica does.
    ///
    /// `agreed_row` documented "Require F+1 replicas to agree on the SAME row
    /// bytes at `t`", and the error it feeds says "lacked F+1 (2) agreement".
    /// The implementation asked a different question:
    ///
    /// ```text
    /// let first = &reads[0];
    /// if reads.iter().all(|r| r == first) { ... }
    /// ```
    ///
    /// That is unanimity. On RF=3 a single lagging or slow replica outvoted a
    /// genuine 2-of-3 majority, so every generic-IF LWT was refused as
    /// non-linearizable when it was in fact perfectly decidable.
    ///
    /// Observed live on 2026-08-22 against the three-node cluster:
    ///
    /// ```text
    /// generic IF read-vote lacked F+1 (2) agreement on the row at t
    /// (got 3 reads) — refusing a non-linearizable LWT
    /// ```
    ///
    /// Three reads returned, F+1 was 2, and it still refused.
    #[test]
    fn a_majority_agreeing_is_enough_even_when_one_replica_differs() {
        let a = b"row-at-t".to_vec();
        let stale = b"stale-row".to_vec();

        let agreed = agreed_row(&[a.clone(), a.clone(), stale], 2);

        assert_eq!(
            agreed,
            Some(a),
            "two of three replicas agreed and F+1 is two; a third disagreeing \
             read must not veto a decidable quorum"
        );
    }

    /// Unanimity still agrees — the common case must not regress.
    #[test]
    fn unanimous_reads_agree() {
        let a = b"row".to_vec();
        assert_eq!(agreed_row(&[a.clone(), a.clone(), a.clone()], 2), Some(a));
    }

    /// No value reaching F+1 is genuinely undecidable, and must stay refused.
    /// This is the case the unanimity check was conflating with the one above.
    #[test]
    fn no_value_reaching_the_quorum_is_refused() {
        assert_eq!(
            agreed_row(&[b"x".to_vec(), b"y".to_vec(), b"z".to_vec()], 2),
            None,
            "three different reads means no value has two votes"
        );
    }

    /// A split with no majority is refused even though a value repeats.
    #[test]
    fn a_tie_below_the_quorum_is_refused() {
        assert_eq!(
            agreed_row(
                &[b"x".to_vec(), b"x".to_vec(), b"y".to_vec(), b"y".to_vec()],
                3
            ),
            None,
            "2 and 2 with a quorum of 3 leaves the row undecided"
        );
    }

    /// Too few reads to decide at all.
    #[test]
    fn fewer_reads_than_the_quorum_is_refused() {
        let a = b"row".to_vec();
        assert_eq!(agreed_row(std::slice::from_ref(&a), 2), None);
        assert_eq!(agreed_row(&[], 1), None);
    }

    /// t_b986c335: during a rolling upgrade an old replica votes the row with
    /// its stored nanosecond stamps and an upgraded one with the same stamps
    /// normalised to microseconds. Same row, different bytes: agreement must
    /// compare the decoded row, not the encoding, or every LWT on a legacy row
    /// fails F+1 until the roll finishes.
    #[test]
    fn two_encodings_of_the_same_row_agree() {
        use ferrosa_common::{CellValue, DecoratedKey, PartitionKey};
        use ferrosa_sstable::types::{DeletionTime, LivenessInfo, Row};
        use ferrosa_storage::Mutation;

        let vote = |cell_ts: i64, mutation_ts: i64| {
            let m = Mutation {
                layout: None,
                mutation_id: [0u8; 16],
                keyspace: "ks".into(),
                table: "t".into(),
                key: DecoratedKey::new(PartitionKey::new(b"k".to_vec())),
                rows: smallvec::smallvec![Arc::new(Row {
                    clustering: vec![],
                    cells: vec![(0, CellValue::live(b"v".to_vec(), cell_ts))],
                    deletion: DeletionTime::LIVE,
                    primary_key_liveness: LivenessInfo::with_timestamp(cell_ts),
                })],
                timestamp: mutation_ts,
            };
            let mut buf = vec![0u8; m.serialized_size()];
            m.serialize_into(&mut buf);
            buf
        };
        let (cell_us, t_ns) = (1_791_437_153_001_234_i64, 1_791_437_160_000_000_456_i64);
        let old_replica = vote(cell_us * 1_000 + 789, t_ns);
        let new_replica = vote(cell_us, t_ns / 1_000);
        assert_ne!(old_replica, new_replica, "the encodings differ");

        let agreed = agreed_row(&[old_replica, new_replica.clone()], 2)
            .expect("the same row from both replicas is F+1 agreement");
        let m = Mutation::deserialize_from(&agreed).unwrap();
        assert_eq!(m.rows[0].cells[0].1.timestamp, cell_us);
        assert_eq!(
            agreed, new_replica,
            "the agreed row is the canonical encoding"
        );
    }

    /// An empty row (the key does not exist) is a legitimate agreed VALUE, not
    /// an absence of agreement. `IF v = ...` against a missing row must be able
    /// to decide "condition not met" rather than fail the transaction.
    #[test]
    fn agreement_on_an_empty_row_is_still_agreement() {
        assert_eq!(
            agreed_row(&[Vec::new(), Vec::new(), b"other".to_vec()], 2),
            Some(Vec::new()),
            "two replicas agreeing the row is absent is a decided read"
        );
    }

    /// One affirmative vote at RF=3 is not F+1. A timeout or abstention from the
    /// other replicas must fail closed, never turn "unknown" into permission to
    /// apply a conditional write.
    #[test]
    fn existence_vote_without_true_quorum_is_unavailable() {
        assert_eq!(
            decide_existence_votes(1, 0, 2),
            ExistenceVoteDecision::QuorumUnavailable
        );
        assert_eq!(
            decide_existence_votes(0, 1, 2),
            ExistenceVoteDecision::QuorumUnavailable
        );
        assert_eq!(
            decide_existence_votes(0, 0, 2),
            ExistenceVoteDecision::QuorumUnavailable
        );
    }

    #[test]
    fn existence_vote_requires_an_explicit_quorum_decision() {
        assert_eq!(
            decide_existence_votes(2, 0, 2),
            ExistenceVoteDecision::Apply
        );
        assert_eq!(
            decide_existence_votes(1, 2, 2),
            ExistenceVoteDecision::ConditionNotMet
        );
    }
    use super::*;

    #[tokio::test]
    async fn read_vote_collection_stops_after_quorum_without_waiting_for_slow_replica() {
        use std::future::Future;
        use std::pin::Pin;

        let responses: Vec<Pin<Box<dyn Future<Output = bool>>>> = vec![
            Box::pin(async { true }),
            Box::pin(async { true }),
            Box::pin(std::future::pending()),
        ];
        let mut votes = 0;

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            collect_until_decided(responses, |vote| {
                votes += usize::from(*vote);
                votes >= 2
            }),
        )
        .await;

        assert!(
            result.is_ok(),
            "a slow minority replica must not delay quorum"
        );
        assert_eq!(votes, 2);
    }
    use ferrosa_common::accord::{BallotNumber, Timestamp, TxnId};

    // -----------------------------------------------------------------------
    // Quorum formula tests
    // -----------------------------------------------------------------------

    #[test]
    fn fast_quorum_size_formula() {
        // RF=3: quorum=2, f=1, fast_q = floor((3*1+1)/2)+1 = floor(4/2)+1 = 2+1 = 3
        assert_eq!(fast_quorum_size(3), 3);

        // RF=5: quorum=3, f=2, fast_q = floor((3*2+1)/2)+1 = floor(7/2)+1 = 3+1 = 4
        assert_eq!(fast_quorum_size(5), 4);

        // RF=7: quorum=4, f=3, fast_q = floor((3*3+1)/2)+1 = floor(10/2)+1 = 5+1 = 6
        assert_eq!(fast_quorum_size(7), 6);
    }

    #[test]
    fn fast_quorum_size_rf3_f0() {
        // RF=3 allows f=1 failures. Fast quorum requires 3 (all replicas).
        // This means RF=3 fast path needs all replicas to agree — any
        // single disagreement forces the slow path.
        let fq = fast_quorum_size(3);
        assert_eq!(fq, 3);
        assert_eq!(fq, 3); // == RF, so all must agree
    }

    #[test]
    fn fast_quorum_size_rf5_f1() {
        // RF=5: fast quorum = 4. Can tolerate 1 non-responding replica
        // and still take the fast path.
        let fq = fast_quorum_size(5);
        assert_eq!(fq, 4);
        // Can tolerate 1 missing and still fast-path
        assert_eq!(5 - fq, 1);
    }

    #[test]
    fn fast_quorum_size_rf3_f1() {
        // RF=3: f=1, fast quorum=3. Cannot tolerate any failure on fast path.
        // If even one replica is slow, must fall back to slow path.
        let fq = fast_quorum_size(3);
        let sq = super::slow_quorum_size(3);
        assert_eq!(fq, 3); // All must agree for fast path
        assert_eq!(sq, 2); // Only majority needed for slow path
        assert!(fq > sq); // Fast path is strictly harder
    }

    #[test]
    fn fast_quorum_size_rf1() {
        // RF=1: quorum=1, f=0, fast_q = floor((0+1)/2)+1 = 0+1 = 1
        let fq = fast_quorum_size(1);
        assert_eq!(fq, 1);
    }

    #[test]
    fn slow_quorum_size_formula() {
        assert_eq!(super::slow_quorum_size(1), 1);
        assert_eq!(super::slow_quorum_size(2), 2);
        assert_eq!(super::slow_quorum_size(3), 2);
        assert_eq!(super::slow_quorum_size(5), 3);
        assert_eq!(super::slow_quorum_size(7), 4);
        assert_eq!(super::slow_quorum_size(9), 5);
    }

    // -----------------------------------------------------------------------
    // Fast path / slow path RTT tests
    // -----------------------------------------------------------------------

    fn make_ts(micros: u64) -> Timestamp {
        Timestamp::synthetic(micros)
    }

    fn make_txn_id(node: u64, micros: u64) -> TxnId {
        TxnId::new(node, make_ts(micros))
    }

    #[test]
    fn coordinator_fast_path_1rtt() {
        // RF=3, coordinator is node 1, not leaseholder.
        // All 3 replicas agree on t0 with empty deps -> fast path, 1 RTT.
        let t0 = make_ts(1000);
        let txn_id = make_txn_id(1, 1000);

        let mut coord = AccordCoordinator::new(txn_id, t0, b"key1".to_vec(), 1, 3, false);

        // Response from replica 1: agrees with t0.
        let r1 = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 1,
            t: t0,
            deps: vec![],
        });
        assert_eq!(r1, CoordinatorDecision::Pending);

        // Response from replica 2: agrees with t0.
        let r2 = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 2,
            t: t0,
            deps: vec![],
        });
        assert_eq!(r2, CoordinatorDecision::Pending);

        // Response from replica 3: agrees with t0 -> fast quorum reached.
        let r3 = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 3,
            t: t0,
            deps: vec![],
        });
        assert_eq!(
            r3,
            CoordinatorDecision::FastPathCommit {
                t: t0,
                deps: HashSet::new(),
            }
        );
        assert_eq!(coord.rtt_count(), 1);
        assert_eq!(coord.phase, CoordinatorPhase::FastPathCommit);
    }

    #[test]
    fn late_preaccept_ok_after_the_round_left_preaccepting_is_ignored_not_panicked() {
        // RF=3, coordinator node 1, non-leaseholder. Two replicas answer (a slow
        // quorum), both agreeing on t0, so the round cannot complete on the fast
        // path and `finalize_preaccept` moves it to Accepting.
        let t0 = make_ts(1000);
        let txn_id = make_txn_id(1, 1000);
        let mut coord = AccordCoordinator::new(txn_id, t0, b"key1".to_vec(), 1, 3, false);

        assert_eq!(
            coord.handle_preaccept_ok(PreAcceptResponse {
                from: 1,
                t: t0,
                deps: vec![]
            }),
            CoordinatorDecision::Pending
        );
        assert_eq!(
            coord.handle_preaccept_ok(PreAcceptResponse {
                from: 2,
                t: t0,
                deps: vec![]
            }),
            CoordinatorDecision::Pending
        );
        assert!(matches!(
            coord.finalize_preaccept(),
            CoordinatorDecision::NeedAccept { .. }
        ));
        assert_eq!(coord.phase, CoordinatorPhase::Accepting);

        // A late PreAcceptOK now arrives from a replica that had not voted. The
        // round has left PreAccepting, so this vote may no longer influence the
        // decision. It must be IGNORED, not panic the coordinator thread — the
        // panic (`handle_preaccept_ok called in wrong phase`) killed the writer
        // task, which surfaced as `Accord apply quorum unavailable` and a lost
        // PostgreSQL connection.
        assert_eq!(
            coord.handle_preaccept_ok(PreAcceptResponse {
                from: 3,
                t: t0,
                deps: vec![]
            }),
            CoordinatorDecision::Pending
        );
        assert_eq!(coord.phase, CoordinatorPhase::Accepting);
    }

    #[test]
    fn finalize_preaccept_takes_slow_path_when_fanout_exhausts_with_slow_quorum() {
        // RF=3, non-leaseholder. Only two replicas ever answer (the third is
        // down, or the local self-vote was lost). Both AGREE with t0, so
        // `handle_preaccept_ok` correctly stays Pending — a third agreeing
        // vote would still unlock the 1-RTT fast path.
        //
        // But once the fan-out is exhausted no further response can arrive.
        // A slow quorum (2 of 3) is present and sufficient to commit via the
        // Accept phase, so the round MUST fall back to the slow path. Before
        // this existed the coordinator sat at Pending forever and the caller
        // reported "Accord quorum unavailable" on a healthy cluster.
        let t0 = make_ts(1000);
        let txn_id = make_txn_id(1, 1000);
        let mut coord = AccordCoordinator::new(txn_id, t0, b"key1".to_vec(), 1, 3, false);

        for from in [1, 2] {
            assert_eq!(
                coord.handle_preaccept_ok(PreAcceptResponse {
                    from,
                    t: t0,
                    deps: vec![],
                }),
                CoordinatorDecision::Pending,
                "must keep waiting for a possible fast quorum"
            );
        }

        assert_eq!(
            coord.finalize_preaccept(),
            CoordinatorDecision::NeedAccept {
                t: t0,
                deps: HashSet::new(),
            }
        );
        assert_eq!(coord.phase, CoordinatorPhase::Accepting);
        assert_eq!(coord.rtt_count(), 1);
    }

    #[test]
    fn finalize_preaccept_stays_pending_below_slow_quorum() {
        // One vote out of RF=3 is not enough to commit by any path. Finalizing
        // must NOT invent a decision — the caller has to report the round as
        // genuinely quorum-unavailable.
        let t0 = make_ts(1000);
        let txn_id = make_txn_id(1, 1000);
        let mut coord = AccordCoordinator::new(txn_id, t0, b"key1".to_vec(), 1, 3, false);

        coord.handle_preaccept_ok(PreAcceptResponse {
            from: 1,
            t: t0,
            deps: vec![],
        });

        assert_eq!(coord.finalize_preaccept(), CoordinatorDecision::Pending);
        assert_eq!(coord.phase, CoordinatorPhase::PreAccepting);
    }

    #[test]
    fn disagreement_at_slow_quorum_decides_without_waiting_for_finalize() {
        // A response that proposes a different timestamp (or carries deps)
        // makes the fast path unreachable immediately, so the EXISTING slow-
        // quorum branch decides on the spot and `finalize_preaccept` never
        // sees the round. This pins that split: `finalize_preaccept` is only
        // ever reached in the all-agree case, which is why it can safely
        // forward the merged state.
        let t0 = make_ts(1000);
        let later = make_ts(5000);
        let dep = make_txn_id(9, 400);
        let txn_id = make_txn_id(1, 1000);
        let mut coord = AccordCoordinator::new(txn_id, t0, b"key1".to_vec(), 1, 3, false);

        coord.handle_preaccept_ok(PreAcceptResponse {
            from: 1,
            t: t0,
            deps: vec![],
        });
        let decided = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 2,
            t: later,
            deps: vec![dep],
        });

        let mut expected = HashSet::new();
        expected.insert(dep);
        assert_eq!(
            decided,
            CoordinatorDecision::NeedAccept {
                t: later,
                deps: expected,
            },
            "a disagreeing vote at slow quorum must decide immediately"
        );

        // Already decided -> finalizing is a no-op and must not re-enter the
        // phase transition or double-count the RTT.
        assert_eq!(coord.finalize_preaccept(), CoordinatorDecision::Pending);
        assert_eq!(coord.phase, CoordinatorPhase::Accepting);
        assert_eq!(coord.rtt_count(), 1);
    }

    #[test]
    fn finalize_preaccept_is_a_noop_once_a_decision_was_reached() {
        // RF=1: the single response decides immediately. Finalizing after a
        // decision must not re-run the phase transition or double-count an RTT.
        let t0 = make_ts(1000);
        let txn_id = make_txn_id(1, 1000);
        let mut coord = AccordCoordinator::new(txn_id, t0, b"key1".to_vec(), 1, 1, false);

        let decided = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 1,
            t: t0,
            deps: vec![],
        });
        assert!(matches!(
            decided,
            CoordinatorDecision::FastPathCommit { .. }
        ));

        assert_eq!(coord.finalize_preaccept(), CoordinatorDecision::Pending);
        assert_eq!(coord.phase, CoordinatorPhase::FastPathCommit);
        assert_eq!(coord.rtt_count(), 1);
    }

    #[test]
    fn coordinator_slow_path_2rtt() {
        // RF=3, coordinator is node 1. Replica 2 proposes a different timestamp
        // (conflict detected) -> slow path, 2 RTT.
        let t0 = make_ts(1000);
        let txn_id = make_txn_id(1, 1000);
        let t_conflict = make_ts(2000); // Higher timestamp from conflict

        let mut coord = AccordCoordinator::new(txn_id, t0, b"key1".to_vec(), 1, 3, false);

        // Replica 1 agrees.
        let r1 = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 1,
            t: t0,
            deps: vec![],
        });
        assert_eq!(r1, CoordinatorDecision::Pending);

        // Replica 2 has a conflict: proposes higher timestamp.
        let other_txn = make_txn_id(2, 500);
        let r2 = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 2,
            t: t_conflict,
            deps: vec![other_txn],
        });
        // With 2 responses (slow quorum for RF=3) and disagreement -> NeedAccept
        assert!(matches!(r2, CoordinatorDecision::NeedAccept { .. }));
        assert_eq!(coord.rtt_count(), 1); // First RTT done

        // Now run the Accept phase (second RTT).
        match r2 {
            CoordinatorDecision::NeedAccept { t, ref deps } => {
                assert_eq!(t, t_conflict); // Highest timestamp wins
                assert!(deps.contains(&other_txn));
            }
            _ => unreachable!(),
        }

        // Collect AcceptOK from slow quorum (2 for RF=3).
        // A replica may have discovered an additional conflict after PreAccept.
        // The accepted quorum must carry that dependency forward to Commit.
        let accept_only_dep = make_txn_id(3, 750);
        let a1 = coord.handle_accept_ok(AcceptResponse {
            from: 1,
            ballot: BallotNumber(1),
            deps: vec![other_txn],
        });
        assert_eq!(a1, CoordinatorDecision::Pending);

        let a2 = coord.handle_accept_ok(AcceptResponse {
            from: 2,
            ballot: BallotNumber(1),
            deps: vec![other_txn, accept_only_dep],
        });
        match a2 {
            CoordinatorDecision::SlowPathCommit { deps, .. } => {
                assert!(deps.contains(&other_txn));
                assert!(
                    deps.contains(&accept_only_dep),
                    "Accept quorum dependency was lost"
                );
            }
            other => panic!("expected SlowPathCommit, got {other:?}"),
        }
        assert_eq!(coord.rtt_count(), 2); // Two RTTs total
        assert_eq!(coord.phase, CoordinatorPhase::SlowPathCommit);
    }

    // -----------------------------------------------------------------------
    // Scenario tests (using TestCluster)
    // -----------------------------------------------------------------------

    use crate::accord::test_cluster::{TestCluster, TestMessage, TestMessagePayload};

    #[test]
    fn scenario_fast_path_no_conflict() {
        // 3-node cluster, transaction on key "x", no conflicts.
        // Coordinator is node 1, sends PreAccept to nodes 2 and 3.
        // Both agree on t0 -> fast path commit.
        let mut cluster = TestCluster::new(3);
        let t0 = Timestamp::synthetic(1000);
        let txn_id = TxnId::new(1, t0);

        // Coordinator (node 1) creates the coordinator state.
        // It is the leaseholder, so it implicitly votes for t0.
        let mut coord = AccordCoordinator::new(txn_id, t0, b"x".to_vec(), 1, 3, true);

        // Send PreAccept to nodes 2 and 3.
        for dst in [2, 3] {
            cluster.send(TestMessage {
                src: 1,
                dst,
                payload: TestMessagePayload::PreAccept {
                    txn_id,
                    t0,
                    key: b"x".to_vec(),
                },
            });
        }

        // Deliver PreAccept to node 2 -> get PreAcceptOK.
        let responses = cluster.deliver_next();
        assert_eq!(responses.len(), 1);
        match &responses[0].payload {
            TestMessagePayload::PreAcceptOK { t, deps, .. } => {
                let decision = coord.handle_preaccept_ok(PreAcceptResponse {
                    from: 2,
                    t: *t,
                    deps: deps.clone(),
                });
                assert_eq!(decision, CoordinatorDecision::Pending);
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }

        // Deliver PreAccept to node 3 -> get PreAcceptOK.
        let responses = cluster.deliver_next();
        assert_eq!(responses.len(), 1);
        match &responses[0].payload {
            TestMessagePayload::PreAcceptOK { t, deps, .. } => {
                let decision = coord.handle_preaccept_ok(PreAcceptResponse {
                    from: 3,
                    t: *t,
                    deps: deps.clone(),
                });
                // With leaseholder (1 implicit) + 2 explicit = 3 = fast quorum for RF=3
                assert_eq!(
                    decision,
                    CoordinatorDecision::FastPathCommit {
                        t: t0,
                        deps: HashSet::new(),
                    }
                );
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }

        assert_eq!(coord.rtt_count(), 1);

        // Broadcast Commit.
        for dst in 1..=3 {
            cluster.send(TestMessage {
                src: 1,
                dst,
                payload: TestMessagePayload::Commit {
                    txn_id,
                    t0,
                    t: t0,
                    deps: vec![],
                },
            });
        }
        cluster.drain();
        cluster.assert_consistent(&txn_id);
    }

    #[test]
    fn scenario_fast_path_with_leaseholder() {
        // Leaseholder optimization: coordinator is node 1 and owns the range.
        // For RF=3, fast quorum = 3. Leaseholder gives 1 implicit vote,
        // so only 2 remote PreAcceptOK needed (instead of 3).
        let t0 = Timestamp::synthetic(500);
        let txn_id = TxnId::new(1, t0);

        let mut coord = AccordCoordinator::new(txn_id, t0, b"y".to_vec(), 1, 3, true);

        // Leaseholder already contributed 1 vote. Need 2 more for fast quorum of 3.
        assert_eq!(coord.preaccept_response_count(), 1); // Implicit leaseholder vote

        let r1 = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 2,
            t: t0,
            deps: vec![],
        });
        assert_eq!(r1, CoordinatorDecision::Pending);
        assert_eq!(coord.preaccept_response_count(), 2);

        let r2 = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 3,
            t: t0,
            deps: vec![],
        });
        // 1 (leaseholder) + 2 (remote) = 3 = fast quorum for RF=3
        assert_eq!(
            r2,
            CoordinatorDecision::FastPathCommit {
                t: t0,
                deps: HashSet::new(),
            }
        );
        assert_eq!(coord.rtt_count(), 1);
    }

    #[test]
    fn scenario_slow_path_conflict() {
        // 3-node cluster. Two transactions touch the same key.
        // First transaction is already registered on node 2.
        // When the second transaction's PreAccept arrives at node 2,
        // node 2 reports a conflict -> slow path for the second transaction.
        let mut cluster = TestCluster::new(3);
        let t0_first = Timestamp::synthetic(500);
        let txn_first = TxnId::new(1, t0_first);

        // Register the first transaction on node 2 by sending it a PreAccept.
        cluster.send(TestMessage {
            src: 1,
            dst: 2,
            payload: TestMessagePayload::PreAccept {
                txn_id: txn_first,
                t0: t0_first,
                key: b"conflict_key".to_vec(),
            },
        });
        cluster.deliver_next(); // Node 2 processes it and records the conflict.
                                // Drain the PreAcceptOK response (goes back to node 1, no further output).
        cluster.drain();

        // Now the second transaction arrives.
        let t0_second = Timestamp::synthetic(1000);
        let txn_second = TxnId::new(2, t0_second);

        let mut coord =
            AccordCoordinator::new(txn_second, t0_second, b"conflict_key".to_vec(), 2, 3, false);

        // Send PreAccept to all 3 nodes.
        for dst in 1..=3 {
            cluster.send(TestMessage {
                src: 2,
                dst,
                payload: TestMessagePayload::PreAccept {
                    txn_id: txn_second,
                    t0: t0_second,
                    key: b"conflict_key".to_vec(),
                },
            });
        }

        // Deliver to node 1 (no conflict — hasn't seen txn_first).
        let resp1 = cluster.deliver_next();
        assert_eq!(resp1.len(), 1);
        match &resp1[0].payload {
            TestMessagePayload::PreAcceptOK { t, deps, .. } => {
                let decision = coord.handle_preaccept_ok(PreAcceptResponse {
                    from: 1,
                    t: *t,
                    deps: deps.clone(),
                });
                assert_eq!(decision, CoordinatorDecision::Pending);
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }

        // Deliver to node 2 (HAS conflict with txn_first).
        let resp2 = cluster.deliver_next();
        assert_eq!(resp2.len(), 1);
        match &resp2[0].payload {
            TestMessagePayload::PreAcceptOK { t, deps, .. } => {
                // Node 2 should report txn_first as a dependency.
                assert!(
                    deps.contains(&txn_first),
                    "node 2 should report dependency on first transaction"
                );

                let decision = coord.handle_preaccept_ok(PreAcceptResponse {
                    from: 2,
                    t: *t,
                    deps: deps.clone(),
                });
                // With 2 responses and disagreement -> NeedAccept (slow path).
                assert!(
                    matches!(decision, CoordinatorDecision::NeedAccept { .. }),
                    "expected NeedAccept, got {:?}",
                    decision
                );
            }
            other => panic!("expected PreAcceptOK, got {:?}", other),
        }

        assert_eq!(coord.rtt_count(), 1); // First RTT done

        // Run Accept phase (second RTT).
        let a1 = coord.handle_accept_ok(AcceptResponse {
            from: 1,
            ballot: BallotNumber(1),
            deps: vec![txn_first],
        });
        assert_eq!(a1, CoordinatorDecision::Pending);

        let a2 = coord.handle_accept_ok(AcceptResponse {
            from: 2,
            ballot: BallotNumber(1),
            deps: vec![txn_first],
        });
        assert!(matches!(a2, CoordinatorDecision::SlowPathCommit { .. }));
        assert_eq!(coord.rtt_count(), 2); // Two RTTs total
    }

    #[test]
    fn scenario_two_concurrent_no_conflict() {
        // Two transactions on DIFFERENT keys — both should fast-path.
        let mut cluster = TestCluster::new(3);

        let t0_a = Timestamp::synthetic(1000);
        let txn_a = TxnId::new(1, t0_a);
        let t0_b = Timestamp::synthetic(2000);
        let txn_b = TxnId::new(2, t0_b);

        let mut coord_a = AccordCoordinator::new(txn_a, t0_a, b"key_a".to_vec(), 1, 3, true);
        let mut coord_b = AccordCoordinator::new(txn_b, t0_b, b"key_b".to_vec(), 2, 3, true);

        // Send PreAccepts for both transactions to the non-coordinator replicas.
        // Txn A: node 1 is coordinator, send to 2 and 3.
        for dst in [2, 3] {
            cluster.send(TestMessage {
                src: 1,
                dst,
                payload: TestMessagePayload::PreAccept {
                    txn_id: txn_a,
                    t0: t0_a,
                    key: b"key_a".to_vec(),
                },
            });
        }
        // Txn B: node 2 is coordinator, send to 1 and 3.
        for dst in [1, 3] {
            cluster.send(TestMessage {
                src: 2,
                dst,
                payload: TestMessagePayload::PreAccept {
                    txn_id: txn_b,
                    t0: t0_b,
                    key: b"key_b".to_vec(),
                },
            });
        }

        // Deliver all 4 PreAccepts and collect responses.
        // Message order: A->2, A->3, B->1, B->3
        let mut a_responses = Vec::new();
        let mut b_responses = Vec::new();

        for _ in 0..4 {
            let responses = cluster.deliver_next();
            for resp in &responses {
                if let TestMessagePayload::PreAcceptOK { txn_id, t, deps } = &resp.payload {
                    if *txn_id == txn_a {
                        a_responses.push(PreAcceptResponse {
                            from: resp.src,
                            t: *t,
                            deps: deps.clone(),
                        });
                    } else if *txn_id == txn_b {
                        b_responses.push(PreAcceptResponse {
                            from: resp.src,
                            t: *t,
                            deps: deps.clone(),
                        });
                    }
                }
            }
        }

        // Both should have 2 responses (from remote replicas).
        assert_eq!(a_responses.len(), 2);
        assert_eq!(b_responses.len(), 2);

        // Feed responses to coordinators. Both should fast-path.
        for resp in a_responses {
            let decision = coord_a.handle_preaccept_ok(resp);
            // Second response should trigger fast path (1 leaseholder + 2 remote = 3 = fast quorum).
            if coord_a.preaccept_response_count() == 3 {
                assert_eq!(
                    decision,
                    CoordinatorDecision::FastPathCommit {
                        t: t0_a,
                        deps: HashSet::new(),
                    }
                );
            }
        }

        for resp in b_responses {
            let decision = coord_b.handle_preaccept_ok(resp);
            if coord_b.preaccept_response_count() == 3 {
                assert_eq!(
                    decision,
                    CoordinatorDecision::FastPathCommit {
                        t: t0_b,
                        deps: HashSet::new(),
                    }
                );
            }
        }

        assert_eq!(coord_a.rtt_count(), 1);
        assert_eq!(coord_b.rtt_count(), 1);
    }

    #[test]
    fn scenario_two_concurrent_same_key() {
        // Two transactions on the SAME key — at least one must slow-path.
        // Node 1 coordinates txn_a, node 2 coordinates txn_b.
        let mut cluster = TestCluster::new(3);

        let t0_a = Timestamp::synthetic(1000);
        let txn_a = TxnId::new(1, t0_a);
        let t0_b = Timestamp::synthetic(2000);
        let txn_b = TxnId::new(2, t0_b);

        let mut coord_a = AccordCoordinator::new(txn_a, t0_a, b"shared_key".to_vec(), 1, 3, false);
        let mut coord_b = AccordCoordinator::new(txn_b, t0_b, b"shared_key".to_vec(), 2, 3, false);

        // Send all PreAccepts. Interleave them so conflicts are detected.
        // Txn A -> all 3 nodes.
        for dst in 1..=3 {
            cluster.send(TestMessage {
                src: 1,
                dst,
                payload: TestMessagePayload::PreAccept {
                    txn_id: txn_a,
                    t0: t0_a,
                    key: b"shared_key".to_vec(),
                },
            });
        }
        // Txn B -> all 3 nodes.
        for dst in 1..=3 {
            cluster.send(TestMessage {
                src: 2,
                dst,
                payload: TestMessagePayload::PreAccept {
                    txn_id: txn_b,
                    t0: t0_b,
                    key: b"shared_key".to_vec(),
                },
            });
        }

        // Deliver all PreAccepts for txn_a first (messages 0-2).
        let mut a_responses = Vec::new();
        for _ in 0..3 {
            let responses = cluster.deliver_next();
            for resp in &responses {
                if let TestMessagePayload::PreAcceptOK { txn_id, t, deps } = &resp.payload {
                    if *txn_id == txn_a {
                        a_responses.push(PreAcceptResponse {
                            from: resp.src,
                            t: *t,
                            deps: deps.clone(),
                        });
                    }
                }
            }
        }

        // Txn A arrives first on all nodes — no conflict, all agree on t0_a.
        assert_eq!(a_responses.len(), 3);
        let mut a_decision = CoordinatorDecision::Pending;
        for resp in a_responses {
            a_decision = coord_a.handle_preaccept_ok(resp);
        }
        // Txn A should fast-path since it arrived first everywhere.
        assert_eq!(
            a_decision,
            CoordinatorDecision::FastPathCommit {
                t: t0_a,
                deps: HashSet::new(),
            }
        );

        // Now deliver all PreAccepts for txn_b (messages 3-5).
        // Nodes already have txn_a registered as a conflict.
        let mut b_responses = Vec::new();
        for _ in 0..3 {
            let responses = cluster.deliver_next();
            for resp in &responses {
                if let TestMessagePayload::PreAcceptOK { txn_id, t, deps } = &resp.payload {
                    if *txn_id == txn_b {
                        b_responses.push(PreAcceptResponse {
                            from: resp.src,
                            t: *t,
                            deps: deps.clone(),
                        });
                    }
                }
            }
        }

        // Txn B should see txn_a as a dependency on all nodes.
        assert_eq!(b_responses.len(), 3);
        let mut b_decision = CoordinatorDecision::Pending;
        for resp in b_responses {
            // All responses should list txn_a as a dependency.
            assert!(
                resp.deps.contains(&txn_a),
                "txn_b response from node {} should have txn_a as dep, got deps: {:?}",
                resp.from,
                resp.deps
            );
            b_decision = coord_b.handle_preaccept_ok(resp);
        }

        // Txn B: all replicas agree on deps (all have txn_a) and on timestamp.
        // If all 3 agree on the same t and same deps, it could still be fast-path
        // even with deps, as long as all replicas agree.
        // The key question: does `t == t0` for all? Since txn_a has t0=1000 and
        // txn_b has t0=2000, and t0_b > t0_a, the conflict doesn't bump the
        // timestamp. So all replicas should return t == t0_b with deps=[txn_a].
        // That means all agree, and we need to check our fast-path logic.
        //
        // Actually: t == t0 means fast path is possible. Even though there are
        // deps, if t wasn't bumped and all deps match, that's fast-path eligible.
        // BUT our deps_match_t0 checks that all responses have the same deps.
        // All 3 responses have deps=[txn_a], so they match. Fast path!
        //
        // This is correct Accord behavior: if all replicas agree on the same
        // (t, deps), the fast path works even with non-empty deps.
        match b_decision {
            CoordinatorDecision::FastPathCommit { t, deps } => {
                assert_eq!(t, t0_b);
                assert!(deps.contains(&txn_a));
            }
            CoordinatorDecision::NeedAccept { .. } => {
                // Also acceptable if implementation is stricter
            }
            other => panic!(
                "expected FastPathCommit or NeedAccept for txn_b, got {:?}",
                other
            ),
        }
    }

    #[test]
    fn accord_coordinator_creates_spans() {
        let spans = crate::test_tracing::SpanNames::default();
        let _guard = crate::test_tracing::set_default(spans.clone());

        let t0 = Timestamp {
            epoch: 1,
            time: 1000,
            seq: 1,
            node: 1,
        };
        let txn_id = TxnId::new(1, t0);

        let mut coord = AccordCoordinator::new(txn_id, t0, vec![1, 2, 3], 1, 3, true);

        // Send preaccept responses to trigger the preaccept span.
        let _ = coord.handle_preaccept_ok(PreAcceptResponse {
            from: 2,
            t: t0,
            deps: vec![],
        });

        let recorded = spans.recorded();
        let has_accord_span = recorded.iter().any(|n| n.starts_with("accord."));
        assert!(
            has_accord_span,
            "expected at least one 'accord.*' span, got: {recorded:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Apply payload carries the real MUTATION, not the partition key.
    //
    // Increment 3 of the LWT data path: the coordinator's Apply phase must hand
    // each replica the encoded commit-log `Mutation` (`result_data`), which the
    // storage applier decodes and writes. Carrying the raw partition key here is
    // the phantom-write bug — the applier cannot decode a bare key as a
    // `Mutation`, so nothing durable is written even though `[applied]=true` is
    // returned. This test pins `result_data == mutation` (and `!= key`).
    // -----------------------------------------------------------------------
    #[test]
    fn apply_payload_carries_mutation_not_key() {
        use crate::accord::wire::ApplyPayload;
        use ferrosa_common::accord::HybridLogicalClock;
        use ferrosa_net::config::NetConfig;
        use ferrosa_net::peer::{PeerEventListener, PeerManager};
        use std::sync::Arc;

        struct NoopListener;
        impl PeerEventListener for NoopListener {
            fn on_peer_connected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
            fn on_peer_disconnected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
            fn on_peer_suspected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
            fn on_peer_recovered(&self, _: uuid::Uuid) {}
            fn on_peer_failed(&self, _: uuid::Uuid) {}
        }

        let self_uuid = uuid::Uuid::new_v4();
        let node_id =
            u64::from_be_bytes(self_uuid.as_bytes()[..8].try_into().expect("uuid 16 bytes"));
        let peers = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            self_uuid,
            Arc::new(NoopListener),
        ));
        let clock = HybridLogicalClock::new(node_id, 0);

        // A partition key distinct from the encoded mutation bytes.
        let key = b"pk-bytes".to_vec();
        let mutation = b"ENCODED-MUTATION-BYTES".to_vec();

        let driver = AccordCoordinatorDriver::new(
            node_id,
            vec![self_uuid],
            peers,
            true,
            &clock,
            key.clone(),
            mutation.clone(),
        );

        let bytes = driver
            .apply_payload_bytes()
            .expect("apply payload must serialize");
        let decoded: ApplyPayload =
            bincode::deserialize(&bytes).expect("apply payload must round-trip");

        assert_eq!(
            decoded.result_data, mutation,
            "Apply result_data MUST be the encoded mutation (not the partition key) — \
             a replica decodes result_data as a commit-log Mutation and writes it"
        );
        assert_ne!(
            decoded.result_data, key,
            "Apply result_data must NOT be the raw partition key — that is the \
             phantom-write bug this increment closes"
        );
    }

    // -----------------------------------------------------------------------
    // Phase 1 (multi-key Accord): the additive `new_multi` API + V2 wire.
    // -----------------------------------------------------------------------

    struct NoopListener;
    impl ferrosa_net::peer::PeerEventListener for NoopListener {
        fn on_peer_connected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_disconnected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_suspected(&self, _: ferrosa_net::rpc::handler::PeerId) {}
        fn on_peer_recovered(&self, _: uuid::Uuid) {}
        fn on_peer_failed(&self, _: uuid::Uuid) {}
    }

    /// Build (node_id, self_uuid, peers) for a single-node driver test.
    fn single_node_peers() -> (
        u64,
        uuid::Uuid,
        std::sync::Arc<ferrosa_net::peer::PeerManager>,
    ) {
        use ferrosa_net::config::NetConfig;
        use ferrosa_net::peer::PeerManager;
        use std::sync::Arc;
        let self_uuid = uuid::Uuid::new_v4();
        let node_id =
            u64::from_be_bytes(self_uuid.as_bytes()[..8].try_into().expect("uuid 16 bytes"));
        let peers = Arc::new(PeerManager::new(
            Arc::new(NetConfig::default()),
            self_uuid,
            Arc::new(NoopListener),
        ));
        (node_id, self_uuid, peers)
    }

    /// A single-key transaction is the degenerate one-entry write-set: `new`
    /// delegates to `new_multi`, the V2 Apply payload has exactly one write, and
    /// the v1 Apply wire bytes still carry that single mutation unchanged.
    #[test]
    fn new_multi_single_entry_is_degenerate_single_key() {
        use crate::accord::wire::ApplyPayload;
        use ferrosa_common::accord::HybridLogicalClock;

        let (node_id, self_uuid, peers) = single_node_peers();
        let clock = HybridLogicalClock::new(node_id, 0);
        let key = b"pk-bytes".to_vec();
        let mutation = b"ENCODED-MUTATION".to_vec();

        let via_new = AccordCoordinatorDriver::new(
            node_id,
            vec![self_uuid],
            peers.clone(),
            true,
            &clock,
            key.clone(),
            mutation.clone(),
        );
        let via_multi = AccordCoordinatorDriver::new_multi(
            node_id,
            vec![self_uuid],
            peers,
            true,
            &clock,
            vec![(key.clone(), mutation.clone())],
        );

        for driver in [&via_new, &via_multi] {
            let v2 = driver.apply_v2_payload();
            assert_eq!(
                v2.writes.len(),
                1,
                "single-key txn has a one-entry write-set"
            );
            assert_eq!(v2.writes[0].key, key);
            assert_eq!(v2.writes[0].mutation, mutation);

            // v1 Apply wire bytes are byte-identical in shape: result_data == mutation.
            let bytes = driver
                .apply_payload_bytes()
                .expect("apply payload serializes");
            let decoded: ApplyPayload =
                bincode::deserialize(&bytes).expect("apply payload round-trips");
            assert_eq!(decoded.result_data, mutation);
        }
    }

    /// A genuine multi-key transaction is now WIRED for execution (the
    /// `MultiKeyNotYetExecutable` guard is gone): its driver builds a per-replica
    /// Apply fan-out covering EVERY key, and (on a single-node RF=1 cluster) the
    /// coordinator owns and would apply both. The full multi-node commit→apply
    /// round-trip is the CI-gated cross-shard e2e; here we assert the wiring is
    /// in place and no key is dropped from the fan-out.
    #[test]
    fn multi_key_driver_fans_out_every_key_no_guard() {
        use ferrosa_common::accord::HybridLogicalClock;

        let (node_id, self_uuid, peers) = single_node_peers();
        let clock = HybridLogicalClock::new(node_id, 0);

        let driver = AccordCoordinatorDriver::new_multi(
            node_id,
            vec![self_uuid],
            peers,
            true,
            &clock,
            vec![
                (b"key-1".to_vec(), b"mutation-1".to_vec()),
                (b"key-2".to_vec(), b"mutation-2".to_vec()),
            ],
        );

        // Single shard (no resolver) → the coordinator's own replica owns BOTH
        // keys, so its Apply payload carries the full write-set — nothing dropped.
        let msgs = driver.apply_v2_messages().expect("per-peer apply messages");
        let mine = decode_v2(msgs.get(&self_uuid).expect("coordinator has a payload"));
        assert_eq!(
            mine.writes.len(),
            2,
            "the multi-key write-set fans out every key (no MultiKeyNotYetExecutable guard)"
        );
        let keys: Vec<&[u8]> = mine.writes.iter().map(|w| w.key.as_slice()).collect();
        assert!(keys.contains(&b"key-1".as_slice()) && keys.contains(&b"key-2".as_slice()));
    }

    /// The apply fan-out must bound the coordinator's commit memory: at most ONE
    /// replica's `AccordApplyV2` payload resident at a time, never every replica's
    /// at once. The old `apply_v2_messages` materialized and serialized all of them
    /// up front, so a transactional `COPY` of a whole table held one full copy of
    /// the write-set PER REPLICA simultaneously — measured (RSS, 3-node local,
    /// 1.1M-key COPY) as the largest coordinator-only term on a ~4.5 GB commit
    /// peak, ~1.5 GB above the replicas the coordinator coordinates. This asserts
    /// the bound DIRECTLY, by observing how many sends overlap, rather than only
    /// that a small-N commit eventually succeeds (an outcome test cannot see it).
    #[tokio::test]
    async fn apply_fanout_overlaps_replicas_within_a_bounded_window() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Mutex;

        /// Records the peak number of simultaneous in-flight sends.
        struct ConcurrencyProbe {
            in_flight: AtomicUsize,
            max_in_flight: AtomicUsize,
            sent: Mutex<Vec<uuid::Uuid>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for ConcurrencyProbe {
            async fn send(
                &self,
                host: uuid::Uuid,
                _msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_in_flight.fetch_max(now, Ordering::SeqCst);
                // Hold the send open long enough that a concurrent fan-out would
                // overlap measurably.
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                self.sent.lock().expect("probe mutex").push(host);
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(Message::AccordApplyOK(Bytes::new()))
            }
        }

        let replicas = [1, 2, 3, 4, 5, 6].map(uuid::Uuid::from_u128);
        let probe = Arc::new(ConcurrencyProbe {
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            sent: Mutex::new(Vec::new()),
        });
        // External coordinator (its id is in no replica set), so all six peers
        // are remote sends.
        let clock = HybridLogicalClock::new(999_999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            replicas.to_vec(),
            probe.clone(),
            false,
            &clock,
            vec![
                (b"key-1".to_vec(), b"mutation-1".to_vec()),
                (b"key-2".to_vec(), b"mutation-2".to_vec()),
            ],
        )
        .with_per_key_replicas(Arc::new(move |_key: &[u8]| replicas.to_vec()));
        let participant = driver.participant_set();

        let ok = driver
            .apply_fanout_bounded(&participant, |r| r.is_ok())
            .await
            .expect("bounded fan-out runs");

        assert!(ok, "the per-shard quorum is reached");
        // Quorum fits in the first window. The remaining replicas still need
        // Apply or their next snapshot waits on a committed dependency.
        drop(driver);
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while probe.sent.lock().expect("probe mutex").len() < replicas.len() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("Apply must continue after the coordinator returns");
        let peak = probe.max_in_flight.load(Ordering::SeqCst);
        // Assert BOTH axes. Pinning only one is exactly how this regressed: the
        // memory bound was asserted while the fan-out silently became sequential,
        // which measured 57% of a large commit paying the SUM of replica apply
        // latencies instead of the MAX.
        assert!(
            peak > 1,
            "replica payloads must OVERLAP; a sequential fan-out pays the sum of \
             replica apply latencies, not the max"
        );
        assert!(
            peak <= APPLY_FANOUT_WINDOW,
            "the bounded window must still cap how many replica payloads are resident at once"
        );
        let mut sent = probe.sent.lock().expect("probe mutex");
        sent.sort_unstable();
        assert_eq!(sent.as_slice(), replicas);
    }

    /// A STAGED (spilled) write-set must still fan out the REAL payloads, never the
    /// empty placeholders the driver stores when the payloads live on disk.
    ///
    /// This is the guard for the write-set spill: the fan-out resolves each entry
    /// through the staging file, so a regression that shipped the empty stored field
    /// would be caught here and nowhere else — the empty entries look like valid
    /// "no mutation" writes to the wire.
    #[tokio::test]
    async fn a_spilled_write_set_fans_out_the_staged_payloads() {
        use ferrosa_common::accord::HybridLogicalClock;
        use std::sync::Mutex;

        struct CapturingTransport {
            delivered: Mutex<Vec<(uuid::Uuid, crate::accord::wire::ApplyV2Payload)>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for CapturingTransport {
            async fn send(
                &self,
                host: uuid::Uuid,
                msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                if let Message::AccordApplyV2(bytes) = msg {
                    let payload: crate::accord::wire::ApplyV2Payload =
                        bincode::deserialize(&bytes).expect("apply payload decodes");
                    self.delivered.lock().expect("mutex").push((host, payload));
                }
                Ok(Message::AccordApplyOK(Bytes::new()))
            }
        }

        let a = uuid::Uuid::from_u128(0xA);
        let b = uuid::Uuid::from_u128(0xB);
        let transport = Arc::new(CapturingTransport {
            delivered: Mutex::new(Vec::new()),
        });
        let clock = HybridLogicalClock::new(999_999, 0);

        // Stage two payloads and hand the driver a write-set whose stored mutations are
        // EMPTY — exactly the shape `drive_accord` builds when it spills.
        let mut blobs = vec![b"mutation-1".to_vec(), b"mutation-2".to_vec()];
        let reservation =
            ferrosa_storage::write_set_spill::reserve_write_set_stage().expect("stage dir");
        let spill = ferrosa_storage::write_set_spill::WriteSetSpill::stage(reservation, &mut blobs)
            .expect("stage payloads");
        assert!(
            blobs.iter().all(|b| b.is_empty()),
            "staging must drain the resident copies"
        );

        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            vec![a, b],
            transport.clone(),
            false,
            &clock,
            vec![
                (b"key-1".to_vec(), Vec::new()),
                (b"key-2".to_vec(), Vec::new()),
            ],
        )
        .with_per_key_replicas(Arc::new(move |_key: &[u8]| vec![a, b]))
        .with_spilled_write_set(Arc::new(spill));
        let participant = driver.participant_set();

        let ok = driver
            .apply_fanout_bounded(&participant, |r| r.is_ok())
            .await
            .expect("bounded fan-out runs");
        assert!(ok, "both replicas acked");

        let delivered = transport.delivered.lock().expect("mutex").clone();
        assert_eq!(delivered.len(), 2, "both replicas received a payload");
        for (_host, payload) in delivered {
            assert_eq!(payload.writes.len(), 2);
            assert_eq!(payload.writes[0].key, b"key-1");
            assert_eq!(
                payload.writes[0].mutation, b"mutation-1",
                "the staged payload must be read back from local temp storage, never \
                 the EMPTY stored entry"
            );
            assert_eq!(payload.writes[1].mutation, b"mutation-2");
        }
    }

    /// The apply fan-out must build and `bincode`-serialize the per-peer payload
    /// ONCE when the write-set is identical for every peer, and share the frame by
    /// refcount — instead of copying the whole write-set and re-serializing it once
    /// PER PEER.
    ///
    /// The observable is the frame's ALLOCATION: every peer's `AccordApplyV2` must
    /// share ONE data pointer. The per-peer build allocated a fresh `Vec` per peer,
    /// and the probe holds every peer's frame alive at once, so the old shape had
    /// distinct pointers. Byte-identity and correctness are asserted at the same
    /// time: sharing a frame that one peer needed different bytes for would fail
    /// the decode assertions below.
    ///
    /// Both production-relevant uniform shapes are covered: no resolver (the
    /// single-shard default) and a per-key resolver whose every key resolves to the
    /// same replica set (a ring with `RF == node count`).
    #[tokio::test]
    async fn apply_fanout_serializes_a_uniform_payload_once_and_shares_it() {
        use std::sync::Mutex;

        struct FrameProbe {
            frames: Mutex<Vec<(uuid::Uuid, Bytes)>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for FrameProbe {
            async fn send(
                &self,
                host: uuid::Uuid,
                msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                if let Message::AccordApplyV2(bytes) = &msg {
                    self.frames
                        .lock()
                        .expect("probe mutex")
                        .push((host, bytes.clone()));
                }
                Ok(Message::AccordApplyOK(Bytes::new()))
            }
        }

        let a = uuid::Uuid::from_u128(0xA);
        let b = uuid::Uuid::from_u128(0xB);
        let c = uuid::Uuid::from_u128(0xC);
        let clock = HybridLogicalClock::new(999_999, 0);
        let write_set = vec![
            (b"key-1".to_vec(), vec![0x11u8; 512]),
            (b"key-2".to_vec(), vec![0x22u8; 1024]),
            (b"key-3".to_vec(), vec![0x33u8; 256]),
        ];

        let probe_single = Arc::new(FrameProbe {
            frames: Mutex::new(Vec::new()),
        });
        let single_shard = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            vec![a, b, c],
            probe_single.clone(),
            false,
            &clock,
            write_set.clone(),
        );
        let probe_const = Arc::new(FrameProbe {
            frames: Mutex::new(Vec::new()),
        });
        let constant_resolver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            vec![a, b, c],
            probe_const.clone(),
            false,
            &clock,
            write_set,
        )
        .with_per_key_replicas(Arc::new(move |_key: &[u8]| vec![a, b, c]));

        let cases: Vec<(&str, Arc<FrameProbe>, AccordCoordinatorDriver)> = vec![
            ("single-shard (no resolver)", probe_single, single_shard),
            (
                "RF == node count (constant resolver)",
                probe_const,
                constant_resolver,
            ),
        ];

        for (label, probe, driver) in cases {
            let participant = driver.participant_set();
            let ok = driver
                .apply_fanout_bounded(&participant, |r| r.is_ok())
                .await
                .expect("bounded fan-out runs");
            assert!(ok, "{label}: every replica acked and quorum was reached");

            let frames = probe.frames.lock().expect("probe mutex");
            // The fan-out returns as soon as the per-shard quorum is reached, so it
            // need not dial every replica; it must reach a quorum.
            assert!(
                frames.len() >= 2,
                "{label}: the fan-out must reach a quorum of peers, got {}",
                frames.len()
            );

            let mut pointers = Vec::new();
            for (host, frame) in frames.iter() {
                let payload: crate::accord::wire::ApplyV2Payload =
                    bincode::deserialize(frame).expect("the shared frame decodes");
                assert_eq!(
                    payload.writes.len(),
                    3,
                    "{label}: a uniform write-set fans out EVERY key to a peer that owns it all"
                );
                assert_eq!(payload.writes[0].key, b"key-1");
                assert_eq!(payload.writes[2].mutation, vec![0x33u8; 256]);
                pointers.push((*host, frame.as_ptr() as usize));
            }
            let first = pointers[0].1;
            assert!(
                pointers.iter().all(|(_, ptr)| *ptr == first),
                "{label}: a uniform write-set must serialize ONCE; every peer's frame \
                 must share one allocation, got pointers {pointers:?}"
            );
        }
    }

    /// VERSION-SKEW: the coordinator must send the Cap'n Proto `AccordApplyV2Capnp`
    /// frame ONLY to a peer that advertised `CAP_ACCORD_CAPNP`. A peer that did not (an
    /// un-upgraded node during a rolling upgrade) must still receive the bincode
    /// `AccordApplyV2` it can decode — never a type byte it would reject and drop the
    /// whole connection on. Both frames must carry the SAME write-set, and a uniform
    /// write-set must still be encoded ONCE and shared byte-for-byte to every peer.
    #[tokio::test]
    async fn apply_fanout_uses_capnp_only_for_a_peer_that_advertised_it() {
        use std::sync::Mutex;

        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        enum Enc {
            Legacy,
            Capnp,
            Region,
        }

        struct CapProbe {
            capnp: bool,
            region: bool,
            frames: Mutex<Vec<(uuid::Uuid, Enc, Bytes)>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for CapProbe {
            async fn send(
                &self,
                host: uuid::Uuid,
                msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                match &msg {
                    Message::AccordApplyV2(bytes) => self
                        .frames
                        .lock()
                        .expect("probe mutex")
                        .push((host, Enc::Legacy, bytes.clone())),
                    Message::AccordApplyV2Capnp(bytes) => self
                        .frames
                        .lock()
                        .expect("probe mutex")
                        .push((host, Enc::Capnp, bytes.clone())),
                    Message::AccordApplyV2Region(bytes) => self
                        .frames
                        .lock()
                        .expect("probe mutex")
                        .push((host, Enc::Region, bytes.clone())),
                    _ => {}
                }
                Ok(Message::AccordApplyOK(Bytes::new()))
            }

            async fn supports_accord_capnp(&self, _host: uuid::Uuid) -> bool {
                self.capnp
            }

            async fn supports_accord_apply_region(&self, _host: uuid::Uuid) -> bool {
                self.region
            }
        }

        let a = uuid::Uuid::from_u128(0xA);
        let b = uuid::Uuid::from_u128(0xB);
        let c = uuid::Uuid::from_u128(0xC);
        let clock = HybridLogicalClock::new(777_777, 0);
        let write_set = vec![
            (b"key-1".to_vec(), vec![0x11u8; 64]),
            (b"key-2".to_vec(), vec![0x22u8; 64]),
        ];

        for (label, capnp, region, expected) in [
            ("skewed peer (no capability)", false, false, Enc::Legacy),
            (
                "capnp-only peer (CAP_ACCORD_CAPNP)",
                true,
                false,
                Enc::Capnp,
            ),
            (
                "region peer (CAP_ACCORD_APPLY_REGION)",
                true,
                true,
                Enc::Region,
            ),
        ] {
            let probe = Arc::new(CapProbe {
                capnp,
                region,
                frames: Mutex::new(Vec::new()),
            });
            let driver = AccordCoordinatorDriver::new_multi_with_transport(
                777_777,
                vec![a, b, c],
                probe.clone(),
                false,
                &clock,
                write_set.clone(),
            );
            let participant = driver.participant_set();
            let ok = driver
                .apply_fanout_bounded(&participant, |r| r.is_ok())
                .await
                .expect("bounded fan-out runs");
            assert!(ok, "{label}: every replica acked and quorum was reached");

            let frames = probe.frames.lock().expect("probe mutex");
            assert!(
                frames.len() >= 2,
                "{label}: the fan-out must reach a quorum"
            );
            let mut pointers = Vec::new();
            for (host, enc, bytes) in frames.iter() {
                assert_eq!(
                    *enc, expected,
                    "{label}: peer {host:?} got the wrong wire type — a version-skewed \
                     peer must NEVER be sent a frame it cannot decode"
                );
                let writes: Vec<crate::accord::wire::WriteSetEntry> = match enc {
                    Enc::Legacy => {
                        let payload: crate::accord::wire::ApplyV2Payload =
                            bincode::deserialize(bytes).expect("legacy frame decodes");
                        payload.writes
                    }
                    Enc::Capnp => {
                        use ferrosa_net::protocol::{decode_accord_apply_v2, AccordControlMessage};
                        match decode_accord_apply_v2(bytes).expect("capnp frame decodes") {
                            AccordControlMessage::ApplyV2 { writes, .. } => writes
                                .into_iter()
                                .map(|w| crate::accord::wire::WriteSetEntry {
                                    key: w.key,
                                    mutation: w.mutation,
                                })
                                .collect(),
                            other => panic!("expected an ApplyV2 payload, got {other:?}"),
                        }
                    }
                    Enc::Region => {
                        use ferrosa_net::protocol::decode_accord_apply_v2_region;
                        let view =
                            decode_accord_apply_v2_region(bytes).expect("region frame decodes");
                        view.mutations()
                            .map(|entry| crate::accord::wire::WriteSetEntry {
                                // The region form does not carry keys (scoped already).
                                key: Vec::new(),
                                mutation: entry.expect("entry in bounds").to_vec(),
                            })
                            .collect()
                    }
                };
                // No resolver: every replica owns every key, so a uniform write-set
                // fans out EVERY key — no peer is sent a key it does not own.
                assert_eq!(writes.len(), 2, "{label}: the full write-set is delivered");
                if *enc != Enc::Region {
                    assert_eq!(writes[0].key, b"key-1");
                }
                assert_eq!(writes[1].mutation, vec![0x22u8; 64]);
                pointers.push(bytes.as_ptr() as usize);
            }
            let first = pointers[0];
            assert!(
                pointers.iter().all(|ptr| *ptr == first),
                "{label}: a uniform write-set must be encoded ONCE and shared, got {pointers:?}"
            );
        }
    }

    /// The serialize-once fast path must NOT swallow a genuinely per-peer write-set:
    /// a per-key resolver that spreads keys over two DISJOINT replica sets must
    /// still deliver each peer ONLY the keys it owns, over its OWN frame. This is
    /// the guard against "share the frame" silently sending a peer keys it is not a
    /// replica for (a data-placement violation the replica cannot detect — it trusts
    /// the coordinator's scope).
    #[tokio::test]
    async fn apply_fanout_keeps_per_peer_scoping_when_the_write_sets_differ() {
        use std::sync::Mutex;

        struct ScopedProbe {
            frames: Mutex<Vec<(uuid::Uuid, Bytes)>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for ScopedProbe {
            async fn send(
                &self,
                host: uuid::Uuid,
                msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                if let Message::AccordApplyV2(bytes) = &msg {
                    self.frames
                        .lock()
                        .expect("probe mutex")
                        .push((host, bytes.clone()));
                }
                Ok(Message::AccordApplyOK(Bytes::new()))
            }
        }

        let n = six_nodes();
        let probe = Arc::new(ScopedProbe {
            frames: Mutex::new(Vec::new()),
        });
        let clock = HybridLogicalClock::new(999_999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            n.clone(),
            probe.clone(),
            false,
            &clock,
            vec![
                (b"ka".to_vec(), b"mutation-for-ka".to_vec()),
                (b"kb".to_vec(), b"mutation-for-kb".to_vec()),
            ],
        )
        .with_per_key_replicas(per_key_resolver(n.clone()));
        let participant = driver.participant_set();

        let ok = driver
            .apply_fanout_bounded(&participant, |r| r.is_ok())
            .await
            .expect("bounded fan-out runs");
        assert!(ok, "every shard acked");

        let frames = probe.frames.lock().expect("probe mutex");
        // Each shard needs a quorum of its own replicas to ack, and only a contact-
        // ed peer can ack, so both shards are represented (and the earlier `ok`
        // assert already proves quorum was reached).
        assert!(
            frames.len() >= 4,
            "both shards must reach quorum, so at least two peers of each were contacted, got {}",
            frames.len()
        );
        let mut saw_shard_a = false;
        let mut saw_shard_b = false;
        for (host, frame) in frames.iter() {
            let payload: crate::accord::wire::ApplyV2Payload =
                bincode::deserialize(frame).expect("each scoped frame decodes");
            let shard_a = n[0..3].contains(host);
            assert_eq!(
                payload.writes.len(),
                1,
                "a peer gets only its OWN shard's key, never the other shard's"
            );
            if shard_a {
                assert_eq!(payload.writes[0].key, b"ka");
                assert_eq!(payload.writes[0].mutation, b"mutation-for-ka");
                saw_shard_a = true;
            } else {
                assert_eq!(payload.writes[0].key, b"kb");
                assert_eq!(payload.writes[0].mutation, b"mutation-for-kb");
                saw_shard_b = true;
            }
        }
        assert!(
            saw_shard_a && saw_shard_b,
            "both shards must be represented among the frames sent"
        );
        // The two shards' frames carry different write-sets, so they cannot be one
        // shared allocation: a frame shared across shards would put a key on a peer
        // that does not own it.
        let shard_a_ptr = frames
            .iter()
            .find(|(host, _)| n[0..3].contains(host))
            .map(|(_, f)| f.as_ptr() as usize)
            .expect("a shard-A peer sent");
        let shard_b_ptr = frames
            .iter()
            .find(|(host, _)| !n[0..3].contains(host))
            .map(|(_, f)| f.as_ptr() as usize)
            .expect("a shard-B peer sent");
        assert_ne!(
            shard_a_ptr, shard_b_ptr,
            "two different scoped write-sets must not be served by one shared frame"
        );
    }

    /// SHARD SCOPE ON THE REGION WIRE: when every peer advertises
    /// `CAP_ACCORD_APPLY_REGION`, a per-key resolver that spreads keys over two
    /// DISJOINT replica sets must still deliver each peer ONLY the keys it owns —
    /// the region carries no key at all, so the scope lives entirely in the
    /// coordinator's selection. A peer must NEVER receive an entry outside its shard
    /// scope (a data-placement violation the replica cannot detect — it trusts the
    /// coordinator).
    /// The coordinator must actually APPLY the shipped compression codec to the Apply
    /// region it puts on the wire — not merely negotiate it.
    ///
    /// The compression tunable once shipped "negotiated but never applied": the capability
    /// gate passed and the config was non-`none`, yet the region still went out raw. This
    /// drives the REAL fan-out with peers that advertise every capability and asserts on the
    /// DECODED frame that (a) the region reports the configured codec and (b) the frame is
    /// strictly smaller than the raw write-set it replaces.
    #[tokio::test]
    async fn region_fanout_actually_applies_the_configured_compression_codec() {
        use std::sync::Mutex;

        struct CompressionProbe {
            frames: Mutex<Vec<Bytes>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for CompressionProbe {
            async fn send(
                &self,
                _host: uuid::Uuid,
                msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                if let Message::AccordApplyV2Region(bytes) = &msg {
                    self.frames.lock().expect("probe mutex").push(bytes.clone());
                }
                Ok(Message::AccordApplyOK(Bytes::new()))
            }
            async fn supports_accord_capnp(&self, _host: uuid::Uuid) -> bool {
                true
            }
            async fn supports_accord_apply_region(&self, _host: uuid::Uuid) -> bool {
                true
            }
            async fn supports_accord_apply_region_compressed(&self, _host: uuid::Uuid) -> bool {
                true
            }
        }

        // A write-set well above the 64 KiB compression minimum, with a repetitive body (real
        // pgbench rows compress; a random body would legitimately fall back to raw).
        let mutation_a: Vec<u8> = std::iter::repeat_n(b'a', 40_000).collect();
        let mutation_b: Vec<u8> = std::iter::repeat_n(b'b', 40_000).collect();
        let raw_region_len = mutation_a.len() + mutation_b.len();

        let a = uuid::Uuid::from_u128(0xA);
        let b = uuid::Uuid::from_u128(0xB);
        let c = uuid::Uuid::from_u128(0xC);
        let probe = Arc::new(CompressionProbe {
            frames: Mutex::new(Vec::new()),
        });
        let clock = HybridLogicalClock::new(999_999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            vec![a, b, c],
            probe.clone(),
            false,
            &clock,
            vec![
                (b"key-1".to_vec(), mutation_a.clone()),
                (b"key-2".to_vec(), mutation_b.clone()),
            ],
        )
        .with_per_key_replicas(Arc::new(move |_key: &[u8]| vec![a, b, c]));
        let participant = driver.participant_set();

        let ok = driver
            .apply_fanout_bounded(&participant, |r| r.is_ok())
            .await
            .expect("bounded fan-out runs");
        assert!(ok, "every replica acked");

        let frames = probe.frames.lock().expect("probe mutex");
        assert!(!frames.is_empty(), "the region wire must have been used");
        for frame in frames.iter() {
            use ferrosa_net::protocol::decode_accord_apply_v2_region;
            let view = decode_accord_apply_v2_region(frame).expect("region frame decodes");
            assert_eq!(
                view.compression(),
                ferrosa_net::protocol::RegionCodec::Zstd,
                "the coordinator must APPLY the configured codec, not merely negotiate it"
            );
            assert!(
                frame.len() < raw_region_len,
                "the compressed frame ({} B) must be smaller than the raw region ({} B): \
                 the bytes on the wire really shrank",
                frame.len(),
                raw_region_len
            );
            assert_eq!(view.entry(0).expect("entry"), mutation_a.as_slice());
            assert_eq!(view.entry(1).expect("entry"), mutation_b.as_slice());
        }
    }

    #[tokio::test]
    async fn region_fanout_never_sends_a_peer_an_entry_outside_its_shard_scope() {
        use std::sync::Mutex;

        struct RegionProbe {
            frames: Mutex<Vec<(uuid::Uuid, Bytes)>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for RegionProbe {
            async fn send(
                &self,
                host: uuid::Uuid,
                msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                if let Message::AccordApplyV2Region(bytes) = &msg {
                    self.frames
                        .lock()
                        .expect("probe mutex")
                        .push((host, bytes.clone()));
                }
                Ok(Message::AccordApplyOK(Bytes::new()))
            }

            async fn supports_accord_capnp(&self, _host: uuid::Uuid) -> bool {
                true
            }

            async fn supports_accord_apply_region(&self, _host: uuid::Uuid) -> bool {
                true
            }
        }

        let n = six_nodes();
        let probe = Arc::new(RegionProbe {
            frames: Mutex::new(Vec::new()),
        });
        let clock = HybridLogicalClock::new(999_999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            n.clone(),
            probe.clone(),
            false,
            &clock,
            vec![
                (b"ka".to_vec(), b"mutation-for-ka".to_vec()),
                (b"kb".to_vec(), b"mutation-for-kb".to_vec()),
            ],
        )
        .with_per_key_replicas(per_key_resolver(n.clone()));
        let participant = driver.participant_set();

        let ok = driver
            .apply_fanout_bounded(&participant, |r| r.is_ok())
            .await
            .expect("bounded fan-out runs");
        assert!(ok, "every shard acked");

        let frames = probe.frames.lock().expect("probe mutex");
        assert!(
            frames.len() >= 4,
            "both shards must reach quorum over the region wire, got {}",
            frames.len()
        );
        let mut saw_shard_a = false;
        let mut saw_shard_b = false;
        for (host, frame) in frames.iter() {
            use ferrosa_net::protocol::decode_accord_apply_v2_region;
            let view = decode_accord_apply_v2_region(frame).expect("each scoped region decodes");
            assert_eq!(
                view.len(),
                1,
                "a peer's region carries only its OWN shard's single mutation"
            );
            let mutation = view.entry(0).expect("entry in bounds");
            if n[0..3].contains(host) {
                assert_eq!(
                    mutation, b"mutation-for-ka",
                    "a shard-A peer must never receive shard B's payload"
                );
                saw_shard_a = true;
            } else {
                assert_eq!(
                    mutation, b"mutation-for-kb",
                    "a shard-B peer must never receive shard A's payload"
                );
                saw_shard_b = true;
            }
        }
        assert!(
            saw_shard_a && saw_shard_b,
            "both shards must be represented among the region frames sent"
        );
    }

    // -----------------------------------------------------------------------
    // Phase 2: per-shard quorum, exercised through the real `quorum_broadcast`
    // + the transport seam with a mock that returns controllable per-node acks.
    // -----------------------------------------------------------------------

    use crate::accord::shard_quorum::ParticipantSet;
    use crate::accord::transport::AccordTransport;

    /// A mock transport: each peer either acks (canned `Ok` response) or fails
    /// (`Err`), per a configured map. Routes nothing — it only decides ack/fail.
    struct MockTransport {
        behavior: std::collections::HashMap<uuid::Uuid, bool>,
        slow: std::collections::HashSet<uuid::Uuid>,
        ok: Message,
    }

    #[async_trait::async_trait]
    impl AccordTransport for MockTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            _msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            if self.slow.contains(&host_id) {
                std::future::pending::<()>().await;
            }
            if *self.behavior.get(&host_id).unwrap_or(&false) {
                Ok(self.ok.clone())
            } else {
                Err(ferrosa_net::error::NetError::Timeout(
                    "mock node down".into(),
                ))
            }
        }
    }

    /// Fails the first `fail_first[peer]` sends to each peer, then acks.
    /// Counts every send per peer.
    struct FlakyTransport {
        fail_first: std::collections::HashMap<uuid::Uuid, usize>,
        sends: std::sync::Mutex<std::collections::HashMap<uuid::Uuid, usize>>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for FlakyTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            _msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            let attempt = {
                let mut sends = self.sends.lock().unwrap();
                let n = sends.entry(host_id).or_insert(0);
                *n += 1;
                *n
            };
            if attempt <= *self.fail_first.get(&host_id).unwrap_or(&0) {
                Err(ferrosa_net::error::NetError::Timeout("flaky".into()))
            } else {
                Ok(Message::AccordApply(Bytes::new()))
            }
        }
    }

    fn flaky(fail_first: &[(u128, usize)]) -> Arc<FlakyTransport> {
        Arc::new(FlakyTransport {
            fail_first: fail_first
                .iter()
                .map(|&(p, n)| (uuid::Uuid::from_u128(p), n))
                .collect(),
            sends: std::sync::Mutex::new(std::collections::HashMap::new()),
        })
    }

    /// 2026-09-28 Jepsen: a failed transaction's no-write finalize was sent
    /// once; the send to a live replica timed out, and that replica kept the
    /// transaction as a pending conflict until a later snapshot barrier on the
    /// key waited 5 s and failed. A replica that fails is retried until it acks.
    #[tokio::test(start_paused = true)]
    async fn no_write_finalize_retries_a_replica_until_it_acks() {
        let transport = flaky(&[(2, 3), (3, 0)]);
        let peers: Arc<dyn AccordTransport> = transport.clone();
        let undelivered = deliver_no_write_finalize(
            &peers,
            vec![uuid::Uuid::from_u128(2), uuid::Uuid::from_u128(3)],
            &Message::AccordApply(Bytes::new()),
            TxnId::new(1, make_ts(1)),
            NO_WRITE_FINALIZE_RETRY,
        )
        .await;
        assert!(
            undelivered.is_empty(),
            "every replica acked: {undelivered:?}"
        );
        let sends = transport.sends.lock().unwrap();
        assert_eq!(
            sends[&uuid::Uuid::from_u128(2)],
            4,
            "three failures, then the ack"
        );
        assert_eq!(
            sends[&uuid::Uuid::from_u128(3)],
            1,
            "a healthy replica is sent once"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_write_finalize_gives_up_after_bounded_attempts_and_names_the_replica() {
        let transport = flaky(&[(2, usize::MAX)]);
        let peers: Arc<dyn AccordTransport> = transport.clone();
        let undelivered = deliver_no_write_finalize(
            &peers,
            vec![uuid::Uuid::from_u128(2)],
            &Message::AccordApply(Bytes::new()),
            TxnId::new(1, make_ts(1)),
            NO_WRITE_FINALIZE_RETRY,
        )
        .await;
        assert_eq!(undelivered, vec![uuid::Uuid::from_u128(2)]);
        assert_eq!(
            transport.sends.lock().unwrap()[&uuid::Uuid::from_u128(2)],
            NO_WRITE_FINALIZE_RETRY.attempts as usize,
            "attempts are bounded"
        );
    }

    /// Driver whose coordinator is NOT one of the replicas (node_id 999 matches
    /// no `from_u128(small)` replica), so the quorum is decided purely by the
    /// mock's per-node responses — no implicit self-ack to muddy the assertion.
    fn driver_with(
        transport: Arc<dyn AccordTransport>,
        replica_ids: Vec<uuid::Uuid>,
    ) -> AccordCoordinatorDriver {
        let clock = HybridLogicalClock::new(999, 0);
        AccordCoordinatorDriver::new_multi_with_transport(
            999,
            replica_ids,
            transport,
            false,
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
    }

    /// INVERSE of the retired `an_oversized_write_set_is_refused_by_name_*` test.
    /// There is no longer any capacity guard: the coordinator must NOT refuse a
    /// write-set for its size before the protocol runs — the consensus layer GROWS
    /// to hold it. (The retired test asserted the defect: that a 2-key write-set
    /// was rejected locally when the node was "configured for one".)
    #[tokio::test]
    async fn a_large_write_set_is_not_refused_before_the_protocol_runs() {
        // Every peer acks: a size guard would fire before a single RPC is sent.
        let transport = flaky(&[]);
        let clock = HybridLogicalClock::new(1, 0);
        let write_set = vec![
            (b"k1".to_vec(), b"m1".to_vec()),
            (b"k2".to_vec(), b"m2".to_vec()),
        ];
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            1,
            vec![
                uuid::Uuid::from_u128(1),
                uuid::Uuid::from_u128(2),
                uuid::Uuid::from_u128(3),
            ],
            transport.clone(),
            false,
            &clock,
            write_set,
        );

        // Bounded: the point is that the protocol STARTS, not that the mock's
        // canned ack lets it finish. A size guard would return before any RPC.
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(5), driver.run_transaction()).await;

        assert!(
            !transport.sends.lock().unwrap().is_empty(),
            "no capacity guard may refuse the write-set before the protocol runs — \
             the PreAccept must be fanned out"
        );
    }

    /// All protocol phases succeed, but only one RF=3 replica returns an
    /// existence read-vote. Network failures and unexpected replies must not be
    /// promoted into implicit positive votes.
    struct OneReadVoteTransport {
        sole_reader: uuid::Uuid,
    }

    #[async_trait::async_trait]
    impl AccordTransport for OneReadVoteTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{
                PreAcceptOkPayload, PreAcceptPayload, ReadVoteOkPayload, ReadVotePayload,
            };

            match msg {
                Message::AccordPreAccept(bytes) => {
                    let request: PreAcceptPayload = bincode::deserialize(&bytes).unwrap();
                    let response = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t: request.t0,
                        deps: Vec::new(),
                        snapshot_stale: false,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&response).unwrap(),
                    )))
                }
                commit @ Message::AccordCommit(_) => {
                    Ok(structured_commit_ack(commit, node_id_of(host_id)))
                }
                Message::AccordRead(bytes) if host_id == self.sole_reader => {
                    let request: ReadVotePayload = bincode::deserialize(&bytes).unwrap();
                    let response = ReadVoteOkPayload {
                        txn_id: request.txn_id,
                        from: node_id_of(host_id),
                        condition_holds: true,
                        current_row: Vec::new(),
                    };
                    Ok(Message::AccordReadOK(Bytes::from(
                        bincode::serialize(&response).unwrap(),
                    )))
                }
                Message::AccordRead(_) => Err(ferrosa_net::error::NetError::Timeout(
                    "read-vote replica unavailable".into(),
                )),
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                other => panic!("unexpected Accord test message: {other:?}"),
            }
        }
    }

    struct ApplyObservedTransport {
        apply_sent: tokio::sync::mpsc::UnboundedSender<()>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for ApplyObservedTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            assert!(matches!(msg, Message::AccordApply(_)));
            let _ = self.apply_sent.send(());
            Ok(structured_apply_ack(msg, node_id_of(host_id)))
        }
    }

    #[tokio::test]
    async fn apply_fans_out_while_local_dependency_is_parked() {
        let self_id = uuid::Uuid::from_u128(1u128 << 64);
        let remote_id = uuid::Uuid::from_u128(2u128 << 64);
        let (apply_sent, mut apply_received) = tokio::sync::mpsc::unbounded_channel();
        let transport = Arc::new(ApplyObservedTransport { apply_sent });
        let clock = HybridLogicalClock::new(1, 0);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            crate::accord::state_machine::AccordStateMachine::new(
                1,
                Arc::new(ferrosa_storage::accord::sync_writer::MockSyncWriter::new()),
            ),
        ));
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            1,
            vec![self_id, remote_id],
            transport,
            false,
            &clock,
            vec![(b"key".to_vec(), b"mutation".to_vec())],
        )
        .with_local_accord_state(local_state.clone());

        let txn_id = driver.txn_id();
        let dependency = TxnId::new(3, Timestamp::synthetic(1));
        let commit_t = Timestamp::synthetic(2);
        crate::accord::handlers::on_state_machine(&local_state, move |sm| {
            // Register the dependency: a transaction this replica holds no state
            // for can never be applied here, so it would not create a park at all.
            sm.handle_preaccept(dependency, dependency.0, b"key", BallotNumber(0), 0);
            sm.handle_preaccept(txn_id, txn_id.0, b"key", BallotNumber(0), 0);
            sm.handle_commit(txn_id, txn_id.0, commit_t, vec![dependency]);
        })
        .await;

        let apply_task = tokio::spawn(async move {
            driver
                .apply_phase(commit_t, std::collections::HashSet::from([dependency]))
                .await
        });

        // A remote replica must hear the committed txn even while this node is
        // parked on its own dependency. Leave margin before the production
        // dependency-wait deadline so a slow CI host cannot turn this into a
        // timeout-sensitive correctness test.
        let remote_apply =
            tokio::time::timeout(std::time::Duration::from_secs(4), apply_received.recv())
                .await
                .expect("remote Apply must be sent before the local dependency wait expires");
        assert_eq!(remote_apply, Some(()));
        let local_phase = crate::accord::handlers::on_state_machine(&local_state, move |sm| {
            sm.get_state(&txn_id).expect("local txn exists").phase
        })
        .await
        .expect("state machine lock available");
        assert_eq!(local_phase, TxnPhase::Committed);
        assert!(
            !apply_task.is_finished(),
            "must not report success before local Applied"
        );

        crate::accord::handlers::on_state_machine(&local_state, move |sm| {
            sm.handle_apply_writeset(dependency, Vec::new());
        })
        .await;
        assert!(apply_task.await.unwrap().is_ok());
        let local_phase = crate::accord::handlers::on_state_machine(&local_state, move |sm| {
            sm.get_state(&txn_id).expect("local txn exists").phase
        })
        .await
        .expect("state machine lock available");
        assert_eq!(local_phase, TxnPhase::Applied);
    }

    /// A local Apply that cannot resolve its dependencies inside the bound, **after
    /// the remote Apply quorum already succeeded**, must NOT be reported as the
    /// retryable "abandoned" outcome.
    ///
    /// The transaction is committed (its Commit quorum succeeded) and durably
    /// applied on the remote replicas, so "NOT committed; safe to retry" would be a
    /// lie and a retry could double-apply. The coordinator's own replica is the one
    /// that could not converge, which is a local durability/latency fault: it fails
    /// loud with a non-retryable network error and leaves the committed rows on the
    /// remotes intact.
    ///
    /// The abandon (`TxnAbandoned`, retryable 40001) is reserved for the case where
    /// NO replica applied, which the ordering guarantees is decided before the
    /// coordinator writes anything.
    ///
    /// The bound is passed explicitly: `configured_txn_timeout` caches the
    /// environment once per process, so the production bound is out of reach here.
    #[tokio::test]
    async fn a_local_apply_that_never_resolves_after_the_quorum_is_not_an_abandon() {
        let self_id = uuid::Uuid::from_u128(1u128 << 64);
        let remote_id = uuid::Uuid::from_u128(2u128 << 64);
        let (apply_sent, mut apply_received) = tokio::sync::mpsc::unbounded_channel();
        let transport = Arc::new(ApplyObservedTransport { apply_sent });
        let clock = HybridLogicalClock::new(1, 0);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            crate::accord::state_machine::AccordStateMachine::new(
                1,
                Arc::new(ferrosa_storage::accord::sync_writer::MockSyncWriter::new()),
            ),
        ));
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            1,
            vec![self_id, remote_id],
            transport,
            false,
            &clock,
            vec![(b"key".to_vec(), b"mutation".to_vec())],
        )
        .with_local_accord_state(local_state.clone());

        let txn_id = driver.txn_id();
        let dependency = TxnId::new(3, Timestamp::synthetic(1));
        let commit_t = Timestamp::synthetic(2);
        crate::accord::handlers::on_state_machine(&local_state, move |sm| {
            // Register the dependency: a transaction this replica holds no state
            // for can never be applied here, so it would not create a park at all.
            sm.handle_preaccept(dependency, dependency.0, b"key", BallotNumber(0), 0);
            sm.handle_preaccept(txn_id, txn_id.0, b"key", BallotNumber(0), 0);
            sm.handle_commit(txn_id, txn_id.0, commit_t, vec![dependency]);
        })
        .await;

        // The dependency is never resolved, so the local wait must expire.
        let result = driver
            .apply_phase_within(
                commit_t,
                std::collections::HashSet::from([dependency]),
                std::time::Duration::from_millis(200),
            )
            .await;

        assert_eq!(
            apply_received.try_recv(),
            Ok(()),
            "the local wait must not suppress Apply propagation to the other replicas"
        );
        assert!(
            !matches!(result, Err(AccordDriverError::TxnAbandoned { .. })),
            "the remote Apply quorum succeeded, so the transaction is committed and durably \
             applied on a quorum — the local replica failing to converge must NOT be reported \
             as the retryable 'abandoned' outcome (a retry could double-apply); got {result:?}"
        );
        assert!(
            matches!(result, Err(AccordDriverError::Network(_))),
            "the local replica's failure to converge must surface as a non-retryable \
             durability error, not an abandon; got {result:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Regression: an Apply ack must PROVE it applied THIS transaction.
    //
    // The Apply quorum predicate used to accept an `AccordApplyOK` with an EMPTY
    // body (`b.is_empty() || ...`), so a peer that answered with a bare ApplyOK
    // was counted toward the quorum for WHATEVER txn the coordinator awaited —
    // its `txn_id` was never checked. No production sender emits a bare ApplyOK
    // (`handlers::on_message` always serialises an `ApplyOkPayload`); every
    // empty-body sender lived in this test module. The arm was a test-only
    // affordance that weakened a production safety check the moment any peer was
    // version-skewed (e.g. mid rolling-upgrade) and replied with a bare ApplyOK.
    // -----------------------------------------------------------------------

    /// How a replica answers a single-key `AccordApply` under test.
    #[derive(Clone, Copy)]
    enum ApplyAck {
        /// Pre-fix wire: a bare `AccordApplyOK` carrying no body.
        Empty,
        /// A structured ack for a DIFFERENT transaction than the one awaited.
        MismatchedTxn,
        /// A structured ack echoing the awaited transaction's id.
        MatchingTxn,
    }

    /// A replica that acks every single-key `AccordApply` per `mode`.
    struct ApplyAckTransport {
        mode: ApplyAck,
    }

    #[async_trait::async_trait]
    impl AccordTransport for ApplyAckTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            match msg {
                Message::AccordApply(bytes) => {
                    use crate::accord::wire::{ApplyOkPayload, ApplyPayload};
                    let payload: ApplyPayload = bincode::deserialize(&bytes).unwrap();
                    let txn_id = match self.mode {
                        ApplyAck::Empty => return Ok(Message::AccordApplyOK(Bytes::new())),
                        ApplyAck::MismatchedTxn => TxnId(Timestamp {
                            node: payload.txn_id.0.node.wrapping_add(1),
                            ..payload.txn_id.0
                        }),
                        ApplyAck::MatchingTxn => payload.txn_id,
                    };
                    let ack = ApplyOkPayload {
                        txn_id,
                        from: node_id_of(host_id),
                    };
                    Ok(Message::AccordApplyOK(Bytes::from(
                        bincode::serialize(&ack).unwrap(),
                    )))
                }
                other => panic!("unexpected Apply-phase test message: {other:?}"),
            }
        }
    }

    /// An empty-body `AccordApplyOK` must NOT reach the Apply quorum: it carries
    /// no `txn_id`, so it cannot prove the sender applied THIS transaction. Fails
    /// while the `b.is_empty() ||` arm is present (the bare acks then count) and
    /// passes once the arm is removed.
    #[tokio::test]
    async fn apply_quorum_rejects_empty_body_apply_ok() {
        let replicas = vec![
            uuid::Uuid::from_u128(1),
            uuid::Uuid::from_u128(2),
            uuid::Uuid::from_u128(3),
        ];
        let transport = Arc::new(ApplyAckTransport {
            mode: ApplyAck::Empty,
        });
        let mut driver = driver_with(transport, replicas);

        let result = driver
            .apply_phase_within(
                make_ts(2000),
                std::collections::HashSet::new(),
                std::time::Duration::from_millis(200),
            )
            .await;

        assert!(
            matches!(result, Err(AccordDriverError::TxnAbandoned { .. })),
            "an empty-body ApplyOK proves nothing about this txn and must not satisfy the \
             Apply quorum (RF=3, coordinator is not a replica → 0 verified acks of the 2 \
             required); got {result:?}"
        );
    }

    /// A structured ack whose `txn_id` is a DIFFERENT transaction than the one
    /// awaited must not count toward the quorum either.
    #[tokio::test]
    async fn apply_quorum_rejects_mismatched_txn_apply_ok() {
        let replicas = vec![
            uuid::Uuid::from_u128(1),
            uuid::Uuid::from_u128(2),
            uuid::Uuid::from_u128(3),
        ];
        let transport = Arc::new(ApplyAckTransport {
            mode: ApplyAck::MismatchedTxn,
        });
        let mut driver = driver_with(transport, replicas);

        let result = driver
            .apply_phase_within(
                make_ts(2000),
                std::collections::HashSet::new(),
                std::time::Duration::from_millis(200),
            )
            .await;

        assert!(
            matches!(result, Err(AccordDriverError::TxnAbandoned { .. })),
            "an ApplyOK for a different txn_id does not prove THIS txn applied; got {result:?}"
        );
    }

    /// Positive control: a structured ack echoing THIS transaction's id DOES reach
    /// the quorum (2 of 3 replicas acked with the awaited `txn_id`).
    #[tokio::test]
    async fn apply_quorum_accepts_structured_matching_apply_ok() {
        let replicas = vec![
            uuid::Uuid::from_u128(1),
            uuid::Uuid::from_u128(2),
            uuid::Uuid::from_u128(3),
        ];
        let transport = Arc::new(ApplyAckTransport {
            mode: ApplyAck::MatchingTxn,
        });
        let mut driver = driver_with(transport, replicas);

        let result = driver
            .apply_phase_within(
                make_ts(2000),
                std::collections::HashSet::new(),
                std::time::Duration::from_millis(200),
            )
            .await;

        assert!(
            result.is_ok(),
            "a structured ApplyOK carrying the awaited txn_id must satisfy the Apply quorum; \
             got {result:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Regression: the abandon decision must be EVIDENCE-based. A replica writes
    // its rows durably BEFORE it acks, so a verified ApplyOK proves the sender
    // applied — and a partial apply below quorum (some acks, not enough) is a
    // COMMITTED transaction, never the retryable "NOT committed; safe to retry"
    // abandon. Only ZERO acks keep the truthful abandon.
    // -----------------------------------------------------------------------

    /// Acks the Apply only for the replicas in `acking`; every other peer's ack is
    /// LOST inside the bound (an RPC error, which `is_ack` rejects — an error is not
    /// a verified ApplyOK). Models the measured reproducer: a remote replica writes
    /// its rows durably and then its ack does not make it back inside the bound.
    struct PartialApplyAckTransport {
        acking: Vec<uuid::Uuid>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for PartialApplyAckTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            match msg {
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    if self.acking.contains(&host_id) {
                        Ok(structured_apply_ack(apply, node_id_of(host_id)))
                    } else {
                        Err(ferrosa_net::error::NetError::Timeout(
                            "apply ack lost inside the bound".into(),
                        ))
                    }
                }
                other => panic!("unexpected Apply-phase test message: {other:?}"),
            }
        }
    }

    /// A PARTIAL apply — one replica durably applied and acked, the rest lost their
    /// acks inside the bound — must NOT be reported as the retryable abandon.
    ///
    /// A replica writes its rows durably BEFORE it acks, so that single verified
    /// `ApplyOK` is proof the transaction is committed on that replica; a retry
    /// would double-apply. The outcome must be non-retryable, never "NOT committed;
    /// safe to retry". (Red first: the pre-fix driver returns `TxnAbandoned` here.)
    #[tokio::test]
    async fn a_partial_apply_below_quorum_is_not_reported_as_a_retryable_abandon() {
        let replicas = vec![
            uuid::Uuid::from_u128(1),
            uuid::Uuid::from_u128(2),
            uuid::Uuid::from_u128(3),
        ];
        // RF=3, coordinator is not a replica → slow quorum is 2. Only replica 1's
        // verified ApplyOK arrives (1 < 2, so the quorum is NOT reached), but
        // replica 1 wrote its rows durably before acking.
        let transport = Arc::new(PartialApplyAckTransport {
            acking: vec![replicas[0]],
        });
        let mut driver = driver_with(transport, replicas);

        let result = driver
            .apply_phase_within(
                make_ts(2000),
                std::collections::HashSet::new(),
                std::time::Duration::from_millis(200),
            )
            .await;

        assert!(
            !matches!(result, Err(AccordDriverError::TxnAbandoned { .. })),
            "one replica durably applied and acked, so a retryable abandon would tell the \
             client to retry a committed transaction and double-apply; got {result:?}"
        );
        assert!(
            matches!(result, Err(AccordDriverError::Network(_))),
            "the partial apply must surface as a non-retryable durability/convergence error \
             (the transaction is committed and will converge), never the retryable abandon; \
             got {result:?}"
        );
        let rendered = result
            .expect_err("a partial apply is not a success")
            .to_string();
        assert!(
            !rendered.contains("safe to retry"),
            "a committed partial apply must never be advertised as safe to retry; got {rendered:?}"
        );
        assert!(
            rendered.contains("committed"),
            "the non-retryable outcome must name the commit so the client knows not to retry; \
             got {rendered:?}"
        );
    }

    /// The multi-key Apply fan-out reports the SAME partial-apply evidence the
    /// single-key path does: with one of three replicas acking (RF=3, quorum 2) the
    /// outcome carries `peer_acks == 1` and `!quorum_reached`, which is what makes
    /// `apply_phase_within` refuse the retryable abandon. Pins the evidence at the
    /// fan-out itself, not only at the decision that consumes it.
    #[tokio::test]
    async fn the_multi_key_apply_fan_out_reports_the_partial_apply_evidence() {
        let a = uuid::Uuid::from_u128(0xA);
        let b = uuid::Uuid::from_u128(0xB);
        let c = uuid::Uuid::from_u128(0xC);
        let transport = Arc::new(PartialApplyAckTransport { acking: vec![a] });
        let clock = HybridLogicalClock::new(999_999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            vec![a, b, c],
            transport,
            false,
            &clock,
            vec![
                (b"key-1".to_vec(), b"mutation-1".to_vec()),
                (b"key-2".to_vec(), b"mutation-2".to_vec()),
            ],
        )
        .with_per_key_replicas(Arc::new(move |_key: &[u8]| vec![a, b, c]));
        let participant = driver.participant_set();

        let outcome = driver
            .apply_fanout_bounded_within(
                &participant,
                |r| r.is_ok(),
                std::time::Duration::from_millis(200),
            )
            .await
            .expect("bounded fan-out runs");

        assert!(
            !outcome.quorum_reached && outcome.peer_acks == 1,
            "one replica acked of the two required: the fan-out must report the partial apply \
             as peer_acks=1 with the quorum not reached; got {outcome:?}"
        );
    }

    /// Control for the split: with ZERO verified Apply acks no replica is known to
    /// have applied, so the retryable abandon stays truthful and is preserved.
    /// Without this, "any ack ⇒ committed" could be implemented by abandoning
    /// nothing at all.
    #[tokio::test]
    async fn zero_apply_acks_still_abandon_truthfully() {
        let replicas = vec![
            uuid::Uuid::from_u128(1),
            uuid::Uuid::from_u128(2),
            uuid::Uuid::from_u128(3),
        ];
        let transport = Arc::new(PartialApplyAckTransport { acking: vec![] });
        let mut driver = driver_with(transport, replicas);

        let result = driver
            .apply_phase_within(
                make_ts(2000),
                std::collections::HashSet::new(),
                std::time::Duration::from_millis(200),
            )
            .await;

        assert!(
            matches!(result, Err(AccordDriverError::TxnAbandoned { .. })),
            "no replica acked, so nothing is known to have applied and the abandon is \
             truthful; got {result:?}"
        );
    }

    // -----------------------------------------------------------------------
    // Regression: a Commit ack must PROVE it processed THIS transaction.
    //
    // The Commit quorum predicate was `|r| r.is_ok()`, so it accepted ANY `Ok`
    // reply — no variant check, no transaction check. The replica's commit reply
    // was an EMPTY `AccordCommit(Bytes::new())`, so a peer that answered proved
    // nothing about WHICH transaction (if any) it committed, yet counted toward
    // the quorum for whatever txn the coordinator awaited. `handlers::on_message`
    // already had `payload.txn_id` in hand, so echoing it costs nothing. The fix
    // mirrors the Apply ack exactly: a structured `CommitOkPayload { txn_id, from }`
    // that the coordinator deserialises and verifies.
    // -----------------------------------------------------------------------

    /// How a replica answers an `AccordCommit` under test.
    #[derive(Clone, Copy)]
    enum CommitAck {
        /// Pre-fix wire: a bare `AccordCommit` carrying no body.
        Empty,
        /// A structured ack for a DIFFERENT transaction than the one awaited.
        MismatchedTxn,
        /// A structured ack echoing the awaited transaction's id.
        MatchingTxn,
    }

    /// A replica that agrees on the PreAccept (so the coordinator takes the fast
    /// path straight to Commit) and on the Read, acks every Apply structurally,
    /// and answers every Commit per `mode`.
    struct CommitAckTransport {
        mode: CommitAck,
    }

    #[async_trait::async_trait]
    impl AccordTransport for CommitAckTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{
                CommitOkPayload, CommitPayload, PreAcceptOkPayload, PreAcceptPayload,
                ReadVoteOkPayload, ReadVotePayload,
            };
            match msg {
                Message::AccordPreAccept(bytes) => {
                    let request: PreAcceptPayload = bincode::deserialize(&bytes).unwrap();
                    let response = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t: request.t0,
                        deps: Vec::new(),
                        snapshot_stale: false,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&response).unwrap(),
                    )))
                }
                Message::AccordRead(bytes) => {
                    let request: ReadVotePayload = bincode::deserialize(&bytes).unwrap();
                    let response = ReadVoteOkPayload {
                        txn_id: request.txn_id,
                        from: node_id_of(host_id),
                        condition_holds: true,
                        current_row: Vec::new(),
                    };
                    Ok(Message::AccordReadOK(Bytes::from(
                        bincode::serialize(&response).unwrap(),
                    )))
                }
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                Message::AccordCommit(bytes) => {
                    let request: CommitPayload = bincode::deserialize(&bytes).unwrap();
                    let txn_id = match self.mode {
                        CommitAck::Empty => return Ok(Message::AccordCommit(Bytes::new())),
                        CommitAck::MismatchedTxn => TxnId(Timestamp {
                            node: request.txn_id.0.node.wrapping_add(1),
                            ..request.txn_id.0
                        }),
                        CommitAck::MatchingTxn => request.txn_id,
                    };
                    let ack = CommitOkPayload {
                        txn_id,
                        from: node_id_of(host_id),
                    };
                    Ok(Message::AccordCommit(Bytes::from(
                        bincode::serialize(&ack).unwrap(),
                    )))
                }
                other => panic!("unexpected commit-phase test message: {other:?}"),
            }
        }
    }

    /// An RF=3 driver whose coordinator is itself a replica (1 implicit self ack
    /// of the 2 required) and whose two remotes answer Commit per `mode`.
    fn commit_ack_driver(mode: CommitAck) -> AccordCoordinatorDriver {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);

        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(self_node, Arc::new(MockSyncWriter::new())),
        ));
        let transport = Arc::new(CommitAckTransport { mode });
        let clock = HybridLogicalClock::new(self_node, 0);
        AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2],
            transport,
            false,
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
    }

    /// An empty-body `AccordCommit` must NOT reach the commit quorum: it carries
    /// no `txn_id`, so it cannot prove the sender processed THIS transaction. Fails
    /// while the predicate is `|r| r.is_ok()` (the bare acks then count) and passes
    /// once the predicate verifies the payload's `txn_id`.
    #[tokio::test]
    async fn commit_quorum_rejects_empty_body_commit_ack() {
        let mut driver = commit_ack_driver(CommitAck::Empty);

        let result = driver.run_transaction().await;

        assert!(
            matches!(result, Err(AccordDriverError::QuorumUnavailable)),
            "an empty-body Commit ack proves nothing about this txn and must not satisfy the \
             commit quorum (RF=3, coordinator is a replica → 1 implicit self ack of the 2 \
             required); got {result:?}"
        );
    }

    /// A structured ack whose `txn_id` is a DIFFERENT transaction than the one
    /// awaited must not count toward the commit quorum either.
    #[tokio::test]
    async fn commit_quorum_rejects_mismatched_txn_commit_ack() {
        let mut driver = commit_ack_driver(CommitAck::MismatchedTxn);

        let result = driver.run_transaction().await;

        assert!(
            matches!(result, Err(AccordDriverError::QuorumUnavailable)),
            "a Commit ack for a different txn_id does not prove THIS txn committed; got {result:?}"
        );
    }

    /// Positive control: a structured ack echoing THIS transaction's id DOES reach
    /// the commit quorum (the coordinator's implicit self ack + one matching remote
    /// = 2 of 3).
    #[tokio::test]
    async fn commit_quorum_accepts_structured_matching_commit_ack() {
        let mut driver = commit_ack_driver(CommitAck::MatchingTxn);

        let result = driver.run_transaction().await;

        assert!(
            result.is_ok(),
            "a structured Commit ack carrying the awaited txn_id must satisfy the commit quorum; \
             got {result:?}"
        );
    }

    #[tokio::test]
    async fn one_true_existence_vote_plus_two_failures_does_not_apply_rf3() {
        let replicas = vec![
            uuid::Uuid::from_u128(1),
            uuid::Uuid::from_u128(2),
            uuid::Uuid::from_u128(3),
        ];
        let transport = Arc::new(OneReadVoteTransport {
            sole_reader: replicas[0],
        });
        let mut driver = driver_with(transport, replicas);

        let result = driver.run_transaction().await;

        assert!(
            matches!(result, Err(AccordDriverError::QuorumUnavailable)),
            "one explicit true vote is below F+1 at RF=3; got {result:?}"
        );
    }

    /// Regression for the deployed-Accord failure: the coordinator is itself the
    /// SOLE replica (RF=1) — the normal production case where the node serving the
    /// request is a replica for the key. It must process its OWN PreAccept locally
    /// (via its Accord state machine) and MUST NOT send PreAccept to itself: a node
    /// is never in its own peer map, so a self-send fails "unknown peer" and, at
    /// RF=1, loses the only vote — which is why every deployed transaction failed
    /// "Accord quorum unavailable".
    #[tokio::test]
    async fn preaccept_self_is_processed_locally_never_sent_rf1() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let host = uuid::Uuid::from_u128(0xC0DE);
        let node_id = u64::from_be_bytes(host.as_bytes()[..8].try_into().unwrap());

        // The coordinator's own Accord state machine (its local replica).
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(node_id, Arc::new(MockSyncWriter::new())),
        ));

        // A transport that records every send and never contains self — exactly
        // like the production PeerManager, which has no entry for the node's own id.
        let transport = Arc::new(CapturingTransport {
            sent: parking_lot::Mutex::new(std::collections::HashMap::new()),
        });
        let clock = HybridLogicalClock::new(node_id, 0);

        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            node_id,
            vec![host], // RF=1: self is the ONLY replica
            transport.clone(),
            false, // not leaseholder — mirrors the production committer's flag
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_read_predicate(crate::accord::wire::ReadPredicate::Always);

        let result = driver.run_transaction().await;
        assert!(
            result.is_ok(),
            "RF=1 sole-replica transaction must commit via a local self-vote; got {result:?}"
        );
        assert!(
            !transport.sent.lock().contains_key(&host),
            "coordinator must never send PreAccept to itself (its id is not in the peer map)"
        );
    }

    /// A transport that drives a coordinator-is-a-replica transaction onto the
    /// slow (Accept) path and then makes ONE remote replica time out during
    /// Accept. It records every peer that received an `AccordAccept`.
    ///
    /// - PreAccept: `remote2` proposes a higher timestamp + a dependency, so the
    ///   local vote plus that remote vote prove a fast quorum is impossible and
    ///   the coordinator must move to Accept without waiting for `remote1`.
    /// - Accept: `remote1` votes; `remote2` never replies. Slow quorum (RF=3) is
    ///   2, so the local Accept vote plus `remote1` must complete the phase.
    ///   Waiting for every remote response would make this transaction hang.
    /// - Commit/Apply: every remote acks, so only the Accept phase is stressed.
    struct SlowPathSelfVoteTransport {
        remote1: uuid::Uuid,
        remote2: uuid::Uuid,
        t0: Timestamp,
        conflict_t: Timestamp,
        accept_targets: parking_lot::Mutex<Vec<uuid::Uuid>>,
        accept_delay_hits: std::sync::atomic::AtomicUsize,
    }

    fn node_id_of(host: uuid::Uuid) -> u64 {
        u64::from_be_bytes(host.as_bytes()[..8].try_into().unwrap())
    }

    /// Decode the `txn_id` from an inbound Apply request — the v1 single-key
    /// `AccordApply` or the multi-key `AccordApplyV2` — and serialise the
    /// structured `AccordApplyOK` a production replica replies with. Every test
    /// double that answers an Apply MUST use this: an empty-body ack carries no
    /// `txn_id` and is NOT counted toward the Apply quorum (it cannot prove which
    /// transaction, if any, the peer applied).
    fn structured_apply_ack(msg: Message, from: u64) -> Message {
        use crate::accord::wire::{ApplyOkPayload, ApplyPayload, ApplyV2Payload};
        let txn_id = match msg {
            Message::AccordApply(b) => {
                bincode::deserialize::<ApplyPayload>(&b)
                    .expect("v1 Apply payload decodes")
                    .txn_id
            }
            Message::AccordApplyV2(b) => {
                bincode::deserialize::<ApplyV2Payload>(&b)
                    .expect("v2 Apply payload decodes")
                    .txn_id
            }
            other => panic!("expected an Apply request, got {other:?}"),
        };
        let ack = ApplyOkPayload { txn_id, from };
        Message::AccordApplyOK(Bytes::from(bincode::serialize(&ack).unwrap()))
    }

    /// Decode the `txn_id` from an inbound `AccordCommit` request and serialise
    /// the structured `AccordCommit` a production replica replies with. Every
    /// test double that answers a Commit MUST use this: an empty-body reply
    /// carries no `txn_id` and is NOT counted toward the commit quorum (it cannot
    /// prove which transaction, if any, the peer committed).
    fn structured_commit_ack(msg: Message, from: u64) -> Message {
        use crate::accord::wire::{CommitOkPayload, CommitPayload};
        let txn_id = match msg {
            Message::AccordCommit(b) => {
                bincode::deserialize::<CommitPayload>(&b)
                    .expect("Commit payload decodes")
                    .txn_id
            }
            other => panic!("expected a Commit request, got {other:?}"),
        };
        let ack = CommitOkPayload { txn_id, from };
        Message::AccordCommit(Bytes::from(bincode::serialize(&ack).unwrap()))
    }

    #[async_trait::async_trait]
    impl AccordTransport for SlowPathSelfVoteTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{
                AcceptOkPayload, AcceptPayload, PreAcceptOkPayload, ReadVoteOkPayload,
                ReadVotePayload,
            };
            match msg {
                Message::AccordPreAccept(_) | Message::AccordPreAcceptV2(_) => {
                    if host_id == self.remote1 {
                        std::future::pending::<()>().await;
                        unreachable!("the unanswered PreAccept replica must stay pending");
                    }
                    let (t, deps) = if host_id == self.remote1 {
                        (self.t0, vec![])
                    } else if host_id == self.remote2 {
                        (self.conflict_t, Vec::new())
                    } else {
                        panic!("PreAccept to an unexpected host {host_id} (self must be local)");
                    };
                    let payload = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t,
                        deps,
                        snapshot_stale: false,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&payload).unwrap(),
                    )))
                }
                Message::AccordAccept(b) => {
                    self.accept_targets.lock().push(host_id);
                    if host_id == self.remote1 {
                        self.accept_delay_hits
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        let ap: AcceptPayload = bincode::deserialize(&b).unwrap();
                        let ok = AcceptOkPayload {
                            txn_id: ap.txn_id,
                            deps: ap.deps,
                        };
                        Ok(Message::AccordAcceptOK(Bytes::from(
                            bincode::serialize(&ok).unwrap(),
                        )))
                    } else if host_id == self.remote2 {
                        // This replica stays silent in both phases. Its PreAccept
                        // must not block the proven NeedAccept decision; its Accept
                        // must not block the local + remote slow quorum.
                        std::future::pending::<()>().await;
                        unreachable!("the unanswered Accept replica must stay pending");
                    } else {
                        // A self-send would land here under the pre-fix code — the
                        // recorded target is what the test's assertion catches.
                        Err(ferrosa_net::error::NetError::Timeout(
                            "unexpected Accept target (self must be local)".into(),
                        ))
                    }
                }
                Message::AccordRead(bytes) => {
                    let read: ReadVotePayload = bincode::deserialize(&bytes).unwrap();
                    let payload = ReadVoteOkPayload {
                        txn_id: read.txn_id,
                        from: node_id_of(host_id),
                        condition_holds: true,
                        current_row: Vec::new(),
                    };
                    Ok(Message::AccordReadOK(Bytes::from(
                        bincode::serialize(&payload).unwrap(),
                    )))
                }
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                // Anything else: ack so only Accept is stressed.
                commit @ Message::AccordCommit(_) => {
                    Ok(structured_commit_ack(commit, node_id_of(host_id)))
                }
                _ => Ok(Message::AccordCommit(Bytes::new())),
            }
        }
    }

    /// Regression for the Accept-phase self-send bug (sibling of the PreAccept
    /// fix). When the coordinator is itself a replica (RF=3), the slow path must
    /// process its OWN Accept LOCALLY and fan `AccordAccept` out to the REMOTE
    /// replicas only. A node is never in its own peer map, so an Accept self-send
    /// fails "unknown peer" and loses the coordinator's vote — and because a
    /// transaction only reaches the slow path under contention (exactly when a
    /// remote is likely slow), losing that vote made ~61% of concurrent
    /// transactions fail "Accord quorum unavailable" in the live Elle run.
    #[tokio::test]
    async fn accept_self_is_processed_locally_never_sent_rf3() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);

        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(self_node, Arc::new(MockSyncWriter::new())),
        ));

        let t0 = make_ts(1000);
        let transport = Arc::new(SlowPathSelfVoteTransport {
            remote1,
            remote2,
            t0,
            conflict_t: make_ts(2000),
            accept_targets: parking_lot::Mutex::new(Vec::new()),
            accept_delay_hits: std::sync::atomic::AtomicUsize::new(0),
        });
        let clock = HybridLogicalClock::new(self_node, 0);

        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2], // RF=3, coordinator is a replica
            transport.clone(),
            false, // not leaseholder
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()));

        let completed =
            tokio::time::timeout(std::time::Duration::from_secs(1), driver.run_transaction()).await;
        assert!(
            completed.is_ok(),
            "PreAccept and Accept must complete without their silent minority replies; \
             Accept targets before timeout: {:?}",
            transport.accept_targets.lock()
        );
        let result = completed.expect("completion was checked above");
        assert!(
            result.is_ok(),
            "slow-path transaction must commit via the coordinator's LOCAL Accept \
             vote when one remote is slow (self + remote1 = slow quorum 2); got {result:?}"
        );

        let targets = transport.accept_targets.lock();
        assert!(
            !targets.contains(&self_host),
            "coordinator must never send AccordAccept to itself (its id is not in \
             the peer map); sent to {targets:?}"
        );
        assert!(
            targets.contains(&remote1) && targets.contains(&remote2),
            "coordinator must fan Accept out to BOTH remote replicas; sent to {targets:?}"
        );
        assert_eq!(
            transport
                .accept_delay_hits
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the responsive remote Accept reply must be processed exactly once"
        );
    }

    #[tokio::test]
    async fn preaccept_deadline_uses_slow_quorum_without_waiting_for_silent_peer() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(self_node, Arc::new(MockSyncWriter::new())),
        ));
        let t0 = make_ts(1000);
        let transport = Arc::new(SlowPathSelfVoteTransport {
            remote1,
            remote2,
            t0,
            conflict_t: t0,
            accept_targets: parking_lot::Mutex::new(Vec::new()),
            accept_delay_hits: std::sync::atomic::AtomicUsize::new(0),
        });
        let clock = HybridLogicalClock::new(self_node, 0);
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2],
            transport.clone(),
            false,
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_preaccept_fast_path_timeout(std::time::Duration::from_millis(10));

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            driver.run_transaction(),
        )
        .await;
        assert!(
            result.is_ok(),
            "a valid slow PreAccept quorum must enter Accept after the configured \
             fast-path window instead of waiting for the silent replica"
        );
        assert!(
            result.unwrap().is_ok(),
            "the local vote plus one remote vote still must satisfy the RF=3 slow quorum"
        );
        assert_eq!(
            transport
                .accept_delay_hits
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
            "the slow path must send Accept while the other PreAccept remains pending"
        );
    }

    #[test]
    fn preaccept_fast_path_timeout_defaults_and_rejects_bad_values() {
        assert_eq!(
            parse_preaccept_fast_path_timeout(None),
            Ok(std::time::Duration::from_millis(
                DEFAULT_PREACCEPT_FAST_PATH_TIMEOUT_MS
            ))
        );
        assert_eq!(
            parse_preaccept_fast_path_timeout(Some("25")),
            Ok(std::time::Duration::from_millis(25))
        );
        assert!(parse_preaccept_fast_path_timeout(Some("0")).is_err());
        assert!(parse_preaccept_fast_path_timeout(Some("fast")).is_err());
    }

    #[tokio::test]
    async fn preaccept_timeout_does_not_count_as_a_slow_quorum_vote() {
        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);
        let t0 = make_ts(1000);
        let transport = Arc::new(SlowPathSelfVoteTransport {
            remote1,
            remote2,
            t0,
            conflict_t: t0,
            accept_targets: parking_lot::Mutex::new(Vec::new()),
            accept_delay_hits: std::sync::atomic::AtomicUsize::new(0),
        });
        let clock = HybridLogicalClock::new(self_node, 0);
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2],
            transport.clone(),
            false,
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_preaccept_fast_path_timeout(std::time::Duration::from_millis(10));

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            driver.run_transaction(),
        )
        .await;
        assert!(result.is_err(), "one remote vote is below RF=3 slow quorum");
        assert!(
            transport.accept_targets.lock().is_empty(),
            "an elapsed timer must never cause Accept without an actual slow quorum"
        );
    }

    #[tokio::test]
    async fn snapshot_preaccept_timeout_requires_marker_key_quorum() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(self_node, Arc::new(MockSyncWriter::new())),
        ));
        let t0 = make_ts(1000);
        let transport = Arc::new(SlowPathSelfVoteTransport {
            remote1,
            remote2,
            t0,
            conflict_t: t0,
            accept_targets: parking_lot::Mutex::new(Vec::new()),
            accept_delay_hits: std::sync::atomic::AtomicUsize::new(0),
        });
        let clock = HybridLogicalClock::new(self_node, 0);
        let marker_key = ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_MARKER_KEY;
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2],
            transport.clone(),
            false,
            &clock,
            vec![
                (b"k".to_vec(), b"m".to_vec()),
                (marker_key.to_vec(), b"marker".to_vec()),
            ],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_preaccept_fast_path_timeout(std::time::Duration::from_millis(10))
        .with_postgres_snapshot(make_ts(500))
        .with_per_key_replicas(Arc::new(move |key| {
            if key == marker_key {
                vec![self_host, remote2]
            } else {
                vec![self_host, remote1, remote2]
            }
        }));

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(250),
            driver.run_transaction(),
        )
        .await;
        assert!(
            result.is_ok() && result.unwrap().is_ok(),
            "marker replicas supplied a slow quorum, so the silent data-only \
             replica must not block the slow path"
        );
    }

    #[tokio::test]
    async fn snapshot_preaccept_timeout_waits_when_marker_quorum_is_missing() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(self_node, Arc::new(MockSyncWriter::new())),
        ));
        let t0 = make_ts(1000);
        let transport = Arc::new(SlowPathSelfVoteTransport {
            remote1,
            remote2,
            t0,
            conflict_t: t0,
            accept_targets: parking_lot::Mutex::new(Vec::new()),
            accept_delay_hits: std::sync::atomic::AtomicUsize::new(0),
        });
        let clock = HybridLogicalClock::new(self_node, 0);
        let marker_key = ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_MARKER_KEY;
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2],
            transport.clone(),
            false,
            &clock,
            vec![
                (b"k".to_vec(), b"m".to_vec()),
                (marker_key.to_vec(), b"marker".to_vec()),
            ],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_preaccept_fast_path_timeout(std::time::Duration::from_millis(10))
        .with_postgres_snapshot(make_ts(500))
        .with_per_key_replicas(Arc::new(move |key| {
            if key == marker_key {
                vec![self_host, remote1]
            } else {
                vec![self_host, remote1, remote2]
            }
        }));

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            driver.run_transaction(),
        )
        .await;
        assert!(
            result.is_err(),
            "the marker slow quorum is still incomplete"
        );
        assert!(
            transport.accept_targets.lock().is_empty(),
            "the transaction-wide slow quorum cannot stand in for the marker-key quorum"
        );
    }

    struct LateStaleMarkerTransport {
        remote1: uuid::Uuid,
        accept_targets: parking_lot::Mutex<Vec<uuid::Uuid>>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for LateStaleMarkerTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{
                AcceptOkPayload, AcceptPayload, PreAcceptOkPayload, PreAcceptV2Payload,
            };
            match msg {
                Message::AccordPreAcceptV2(bytes) => {
                    let payload: PreAcceptV2Payload = bincode::deserialize(&bytes).unwrap();
                    if host_id == self.remote1 {
                        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                    }
                    let response = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t: payload.t0,
                        deps: Vec::new(),
                        snapshot_stale: host_id == self.remote1,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&response).unwrap(),
                    )))
                }
                Message::AccordAccept(bytes) => {
                    self.accept_targets.lock().push(host_id);
                    let payload: AcceptPayload = bincode::deserialize(&bytes).unwrap();
                    Ok(Message::AccordAcceptOK(Bytes::from(
                        bincode::serialize(&AcceptOkPayload {
                            txn_id: payload.txn_id,
                            deps: payload.deps,
                        })
                        .unwrap(),
                    )))
                }
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                commit @ Message::AccordCommit(_) => {
                    Ok(structured_commit_ack(commit, node_id_of(host_id)))
                }
                _ => Ok(Message::AccordCommit(Bytes::new())),
            }
        }
    }

    #[tokio::test]
    async fn late_snapshot_stale_from_marker_replica_still_aborts_before_accept() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(self_node, Arc::new(MockSyncWriter::new())),
        ));
        let transport = Arc::new(LateStaleMarkerTransport {
            remote1,
            accept_targets: parking_lot::Mutex::new(Vec::new()),
        });
        let clock = HybridLogicalClock::new(self_node, 0);
        let marker_key = ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_MARKER_KEY;
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2],
            transport.clone(),
            false,
            &clock,
            vec![
                (b"k".to_vec(), b"m".to_vec()),
                (marker_key.to_vec(), b"marker".to_vec()),
            ],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_preaccept_fast_path_timeout(std::time::Duration::from_millis(10))
        .with_postgres_snapshot(make_ts(500))
        .with_per_key_replicas(Arc::new(move |key| {
            if key == marker_key {
                vec![remote1, remote2]
            } else {
                vec![self_host, remote1, remote2]
            }
        }));

        let result = driver.run_transaction().await;
        assert!(
            matches!(result, Err(AccordDriverError::SnapshotStale)),
            "the marker replica's late stale vote must veto this snapshot: {result:?}"
        );
        assert!(
            transport.accept_targets.lock().is_empty(),
            "the driver must keep collecting marker votes after the deadline"
        );
    }

    /// `stale_peer` vetoes the PostgreSQL snapshot at once; `slow_peer` answers
    /// PreAcceptOK only after `slow_delay` (a paused node). Records when each
    /// replica's PreAccept answered and when each received an Apply.
    struct PausedPeerTransport {
        stale_peer: uuid::Uuid,
        slow_peer: uuid::Uuid,
        slow_delay: std::time::Duration,
        events: parking_lot::Mutex<Vec<(&'static str, uuid::Uuid, std::time::Instant)>>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for PausedPeerTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{PreAcceptOkPayload, PreAcceptV2Payload};
            match msg {
                Message::AccordPreAcceptV2(bytes) => {
                    let payload: PreAcceptV2Payload = bincode::deserialize(&bytes).unwrap();
                    if host_id == self.slow_peer {
                        tokio::time::sleep(self.slow_delay).await;
                    }
                    self.events
                        .lock()
                        .push(("preaccept_ok", host_id, std::time::Instant::now()));
                    let response = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t: payload.t0,
                        deps: Vec::new(),
                        snapshot_stale: host_id == self.stale_peer,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&response).unwrap(),
                    )))
                }
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    self.events
                        .lock()
                        .push(("apply", host_id, std::time::Instant::now()));
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                commit @ Message::AccordCommit(_) => {
                    Ok(structured_commit_ack(commit, node_id_of(host_id)))
                }
                _ => Ok(Message::AccordCommit(Bytes::new())),
            }
        }
    }

    fn paused_peer_driver(
        transport: Arc<PausedPeerTransport>,
        local_state: crate::accord::handlers::AccordState,
        self_host: uuid::Uuid,
    ) -> AccordCoordinatorDriver {
        let clock = HybridLogicalClock::new(node_id_of(self_host), 0);
        let marker_key = ferrosa_storage::accord::conflict_index::POSTGRES_TRANSACTION_MARKER_KEY;
        AccordCoordinatorDriver::new_multi_with_transport(
            node_id_of(self_host),
            vec![self_host, transport.stale_peer, transport.slow_peer],
            transport.clone(),
            false,
            &clock,
            vec![
                (b"k".to_vec(), b"m".to_vec()),
                (marker_key.to_vec(), b"marker".to_vec()),
            ],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_preaccept_fast_path_timeout(std::time::Duration::from_millis(10))
        .with_postgres_snapshot(make_ts(500))
    }

    /// The PostgreSQL Jepsen fault schedule failure (2026-09-29).
    ///
    /// With node 3 paused, a transaction whose snapshot one live replica had
    /// already rejected as stale was doomed at once, but its coordinator kept
    /// draining PreAccept responses until node 3's RPC timed out 10 s later.
    /// All that time the dead transaction stayed registered as a conflict, so
    /// every PostgreSQL snapshot barrier on its keys dep-waited 5 s and failed
    /// "dependencies were not applied locally". A doomed transaction must fail
    /// and release its keys at once, not wait on a paused replica.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_doomed_transaction_releases_its_keys_without_waiting_on_a_paused_replica() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let transport = Arc::new(PausedPeerTransport {
            stale_peer: uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111),
            slow_peer: uuid::Uuid::from_u128((0x3333_u128 << 64) | 0x3333),
            slow_delay: std::time::Duration::from_secs(3),
            events: parking_lot::Mutex::new(Vec::new()),
        });
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(node_id_of(self_host), Arc::new(MockSyncWriter::new())),
        ));
        let mut driver = paused_peer_driver(transport.clone(), local_state.clone(), self_host);

        let result = tokio::time::timeout(
            std::time::Duration::from_millis(1500),
            driver.run_transaction(),
        )
        .await
        .expect("a doomed transaction must not wait for the paused replica's RPC to time out");

        assert!(
            matches!(result, Err(AccordDriverError::SnapshotStale)),
            "{result:?}"
        );
        assert!(
            local_state
                .lock()
                .unapplied_conflicts_before(b"k", &make_ts(u64::MAX / 2))
                .is_empty(),
            "the failed transaction must no longer block conflicting barriers here"
        );
    }

    /// The guard the old drain provided, kept after returning early: a slow
    /// replica that registers the doomed transaction AFTER the coordinator
    /// gave up still receives a no-write finalize, so the late registration
    /// cannot poison its keys (FMEA CL-20).
    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_preaccept_registration_is_finalized_after_an_early_abort() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let slow_peer = uuid::Uuid::from_u128((0x3333_u128 << 64) | 0x3333);
        let transport = Arc::new(PausedPeerTransport {
            stale_peer: uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111),
            slow_peer,
            slow_delay: std::time::Duration::from_millis(300),
            events: parking_lot::Mutex::new(Vec::new()),
        });
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(node_id_of(self_host), Arc::new(MockSyncWriter::new())),
        ));
        let mut driver = paused_peer_driver(transport.clone(), local_state, self_host);

        let result = driver.run_transaction().await;
        assert!(
            matches!(result, Err(AccordDriverError::SnapshotStale)),
            "{result:?}"
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let finalized_after_late_registration = loop {
            let events = transport.events.lock().clone();
            let late_ok = events
                .iter()
                .find(|(kind, peer, _)| *kind == "preaccept_ok" && *peer == slow_peer)
                .map(|(_, _, at)| *at);
            let found = late_ok.is_some_and(|registered| {
                events.iter().any(|(kind, peer, at)| {
                    *kind == "apply" && *peer == slow_peer && *at >= registered
                })
            });
            if found || std::time::Instant::now() >= deadline {
                break found;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        assert!(
            finalized_after_late_registration,
            "the slow replica registered the txn late and must be finalized after that"
        );
    }

    /// A transport whose remote replicas AGREE with the coordinator: each echoes
    /// back the coordinator's proposed `t0` with no dependencies, so the fast path
    /// hinges entirely on whether the coordinator counts its OWN vote. Records
    /// every peer that received a PreAccept.
    struct AgreeingPreAcceptTransport {
        preaccept_targets: parking_lot::Mutex<Vec<uuid::Uuid>>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for AgreeingPreAcceptTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{
                PreAcceptOkPayload, PreAcceptPayload, ReadVoteOkPayload, ReadVotePayload,
            };
            match msg {
                Message::AccordPreAccept(b) => {
                    self.preaccept_targets.lock().push(host_id);
                    // Echo the coordinator's own t0 so this replica genuinely agrees.
                    let pa: PreAcceptPayload = bincode::deserialize(&b).unwrap();
                    let payload = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t: pa.t0,
                        deps: vec![],
                        snapshot_stale: false,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&payload).unwrap(),
                    )))
                }
                Message::AccordRead(bytes) => {
                    let read: ReadVotePayload = bincode::deserialize(&bytes).unwrap();
                    let payload = ReadVoteOkPayload {
                        txn_id: read.txn_id,
                        from: node_id_of(host_id),
                        condition_holds: true,
                        current_row: Vec::new(),
                    };
                    Ok(Message::AccordReadOK(Bytes::from(
                        bincode::serialize(&payload).unwrap(),
                    )))
                }
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                // Anything else: ack.
                commit @ Message::AccordCommit(_) => {
                    Ok(structured_commit_ack(commit, node_id_of(host_id)))
                }
                _ => Ok(Message::AccordCommit(Bytes::new())),
            }
        }
    }

    /// Regression for the RF≥3 stall: when the coordinator is a replica and every
    /// REMOTE replica agrees on the PreAccept, the driver reaches `fast_quorum` (=RF)
    /// only if the coordinator counts its OWN PreAccept vote. Without it the RF-1
    /// remote votes can neither fast-commit (need all RF) nor slow-path (no
    /// disagreement), so the driver stalls at `Pending` → QuorumUnavailable. This is
    /// the exact live failure: `decision=Pending pa_votes=2 rf=3` on every commit.
    #[tokio::test]
    async fn preaccept_self_vote_reaches_fast_quorum_rf3() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        let self_host = uuid::Uuid::from_u128((0xC0DE_u128 << 64) | 0xC0DE);
        let remote1 = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let remote2 = uuid::Uuid::from_u128((0x2222_u128 << 64) | 0x2222);
        let self_node = node_id_of(self_host);

        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(self_node, Arc::new(MockSyncWriter::new())),
        ));

        let transport = Arc::new(AgreeingPreAcceptTransport {
            preaccept_targets: parking_lot::Mutex::new(Vec::new()),
        });
        let clock = HybridLogicalClock::new(self_node, 0);

        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            self_node,
            vec![self_host, remote1, remote2], // RF=3, coordinator is a replica
            transport.clone(),
            false, // not leaseholder
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()));

        let result = driver.run_transaction().await;
        assert!(
            result.is_ok(),
            "RF=3 coordinator-is-replica txn with all remotes AGREEING must fast-commit \
             via the coordinator's OWN PreAccept vote (fast_quorum=3), not stall at \
             Pending; got {result:?}"
        );

        let targets = transport.preaccept_targets.lock();
        assert!(
            !targets.contains(&self_host),
            "coordinator must never send PreAccept to itself; sent to {targets:?}"
        );
    }

    /// A replica that holds `row` for every key: answers every read-vote with
    /// those row bytes, and with `condition_holds = row.is_empty()` for the
    /// existence predicate (the row is absent only when `row` is empty).
    struct RowHoldingReplicaTransport {
        row: Vec<u8>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for RowHoldingReplicaTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{
                PreAcceptOkPayload, PreAcceptPayload, ReadVoteOkPayload, ReadVotePayload,
            };
            match msg {
                Message::AccordPreAccept(b) => {
                    let pa: PreAcceptPayload = bincode::deserialize(&b).unwrap();
                    let payload = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t: pa.t0,
                        deps: vec![],
                        snapshot_stale: false,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&payload).unwrap(),
                    )))
                }
                Message::AccordRead(bytes) => {
                    let read: ReadVotePayload = bincode::deserialize(&bytes).unwrap();
                    let payload = ReadVoteOkPayload {
                        txn_id: read.txn_id,
                        from: node_id_of(host_id),
                        condition_holds: self.row.is_empty(),
                        current_row: self.row.clone(),
                    };
                    Ok(Message::AccordReadOK(Bytes::from(
                        bincode::serialize(&payload).unwrap(),
                    )))
                }
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                commit @ Message::AccordCommit(_) => {
                    Ok(structured_commit_ack(commit, node_id_of(host_id)))
                }
                _ => Ok(Message::AccordCommit(Bytes::new())),
            }
        }
    }

    /// The coordinator's own engine does not hold the key: its local
    /// read-at-`t` finds nothing.
    struct AbsentLocalReader;

    impl crate::accord::apply::StorageReader for AbsentLocalReader {
        fn read_row_at(
            &self,
            _keyspace: &str,
            _table: &str,
            _key: &[u8],
            _t: Timestamp,
        ) -> Result<Option<Vec<u8>>, crate::accord::apply::RowReadError> {
            Ok(None)
        }
    }

    /// t_0bcd56f7: the coordinator is NOT a replica of the key (RF=1 on a
    /// 3-node cluster, the key owned by another node). The one replica holds
    /// the row, so a conditional UPDATE whose condition the row satisfies must
    /// apply. The coordinator's own engine has no copy of the key, and its empty
    /// local read must not be counted as a replica's vote -- at RF=1 it alone
    /// was the F+1 "agreement" that the row is absent.
    #[tokio::test]
    async fn a_non_replica_coordinator_does_not_vote_on_a_generic_if() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        // Distinct in both halves: node ids come from the high 64 bits.
        let coordinator_host = uuid::Uuid::from_u128((0x3333_u128 << 64) | 0x3333);
        let replica = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let coordinator_node = node_id_of(coordinator_host);
        let clock = HybridLogicalClock::new(coordinator_node, 0);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(coordinator_node, Arc::new(MockSyncWriter::new())),
        ));

        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            coordinator_node,
            vec![replica], // RF=1, and the coordinator is not the replica
            Arc::new(RowHoldingReplicaTransport {
                row: b"row-with-phase-offered".to_vec(),
            }),
            false,
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_accord_state(local_state)
        .with_local_reader(Arc::new(AbsentLocalReader))
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_read_predicate(crate::accord::wire::ReadPredicate::ReadRow {
            keyspace: "ks".into(),
            table: "t".into(),
        })
        .with_condition_gate(Box::new(|row, _| row.is_some_and(|r| !r.is_empty())));

        let result = driver.run_transaction().await;
        assert!(
            result.is_ok(),
            "the only replica holds the row, so the condition holds: {result:?}"
        );
        assert_eq!(driver.last_read_row(), Some(&b"row-with-phase-offered"[..]));
    }

    /// Knows this node's columns and holds no row.
    struct ColumnsOnlyReader(Arc<ferrosa_storage::column_layout::ColumnLayout>);

    impl crate::accord::apply::StorageReader for ColumnsOnlyReader {
        fn read_row_at(
            &self,
            _keyspace: &str,
            _table: &str,
            _key: &[u8],
            _t: Timestamp,
        ) -> Result<Option<Vec<u8>>, crate::accord::apply::RowReadError> {
            Ok(None)
        }

        fn column_layout(
            &self,
            _keyspace: &str,
            _table: &str,
        ) -> Result<
            Option<Arc<ferrosa_storage::column_layout::ColumnLayout>>,
            crate::accord::apply::RowReadError,
        > {
            Ok(Some(Arc::clone(&self.0)))
        }
    }

    /// The gate decodes the agreed row with the schema registry, which an
    /// ALTER changes before storage. So the row comes with the columns the
    /// replicas were asked to answer in.
    #[tokio::test]
    async fn the_agreed_row_names_the_columns_it_was_voted_in() {
        let coordinator_host = uuid::Uuid::from_u128((0x3333_u128 << 64) | 0x3333);
        let replica = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let coordinator_node = node_id_of(coordinator_host);
        let clock = HybridLogicalClock::new(coordinator_node, 0);
        let columns = Arc::new(crate::partition_state_fixture::layout());

        let partition = crate::partition_state_fixture::source_partition();
        let row = crate::accord::apply::encode_partition_at(
            "ks",
            "t",
            partition.key.clone(),
            partition,
            None,
            None,
            Timestamp {
                time: u64::MAX / 2,
                ..clock.now()
            },
        )
        .expect("the partition has a live row");

        let (seen, at_gate) = std::sync::mpsc::channel();
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            coordinator_node,
            vec![replica],
            Arc::new(RowHoldingReplicaTransport { row }),
            false,
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_reader(Arc::new(ColumnsOnlyReader(Arc::clone(&columns))))
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()))
        .with_read_predicate(crate::accord::wire::ReadPredicate::ReadRow {
            keyspace: "ks".into(),
            table: "t".into(),
        })
        .with_condition_gate(Box::new(move |row, columns| {
            assert!(row.is_some(), "the row exists");
            seen.send(columns.cloned()).expect("the test waits");
            true
        }));

        driver.run_transaction().await.expect("the gate holds");
        assert_eq!(at_gate.recv().unwrap(), Some(columns));
    }

    /// The same for `INSERT IF NOT EXISTS`: a non-replica coordinator's local
    /// "absent" must not outvote the replica that holds the row.
    #[tokio::test]
    async fn a_non_replica_coordinator_does_not_vote_on_if_not_exists() {
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;

        // Distinct in both halves: node ids come from the high 64 bits.
        let coordinator_host = uuid::Uuid::from_u128((0x3333_u128 << 64) | 0x3333);
        let replica = uuid::Uuid::from_u128((0x1111_u128 << 64) | 0x1111);
        let coordinator_node = node_id_of(coordinator_host);
        let clock = HybridLogicalClock::new(coordinator_node, 0);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            AccordStateMachine::new(coordinator_node, Arc::new(MockSyncWriter::new())),
        ));

        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            coordinator_node,
            vec![replica],
            Arc::new(RowHoldingReplicaTransport {
                row: b"existing-row".to_vec(),
            }),
            false,
            &clock,
            vec![(b"k".to_vec(), b"m".to_vec())],
        )
        .with_local_accord_state(local_state)
        .with_local_applier(Arc::new(crate::accord::apply::NoopStorageApplier::new()));

        let result = driver.run_transaction().await;
        assert!(
            matches!(result, Err(AccordDriverError::ConditionNotMet { .. })),
            "the replica holds the row, so IF NOT EXISTS must not apply: {result:?}"
        );
    }

    /// Two RF=3 shards: A = n[0..3], B = n[3..6].
    fn two_shards(n: &[uuid::Uuid]) -> ParticipantSet {
        ParticipantSet::build(&[b"ka".to_vec(), b"kb".to_vec()], |k| {
            if k == b"ka" {
                vec![n[0], n[1], n[2]]
            } else {
                vec![n[3], n[4], n[5]]
            }
        })
    }

    fn six_nodes() -> Vec<uuid::Uuid> {
        (1u128..=6).map(uuid::Uuid::from_u128).collect()
    }

    /// A capturing transport: records the exact `Message` sent to each peer, and
    /// acks every send. Lets a test assert the per-replica `AccordApplyV2`
    /// fan-out scoped each replica to only the keys it owns.
    struct CapturingTransport {
        sent: parking_lot::Mutex<std::collections::HashMap<uuid::Uuid, Message>>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for CapturingTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            let reply = match &msg {
                Message::AccordApply(_) | Message::AccordApplyV2(_) => {
                    structured_apply_ack(msg.clone(), node_id_of(host_id))
                }
                Message::AccordCommit(_) => structured_commit_ack(msg.clone(), node_id_of(host_id)),
                _ => Message::AccordCommit(Bytes::new()),
            };
            self.sent.lock().insert(host_id, msg);
            Ok(reply)
        }
    }

    type KeyResolver = Arc<dyn Fn(&[u8]) -> Vec<uuid::Uuid> + Send + Sync>;

    fn per_key_resolver(n: Vec<uuid::Uuid>) -> KeyResolver {
        Arc::new(move |key: &[u8]| {
            if key == b"ka" {
                vec![n[0], n[1], n[2]]
            } else {
                vec![n[3], n[4], n[5]]
            }
        })
    }

    fn decode_v2(m: &Message) -> crate::accord::wire::ApplyV2Payload {
        match m {
            Message::AccordApplyV2(b) => bincode::deserialize(b).expect("v2 decodes"),
            other => panic!("expected AccordApplyV2, got {other:?}"),
        }
    }

    #[test]
    fn apply_v2_messages_scope_each_replica_to_its_owned_keys() {
        let n = six_nodes();
        let clock = HybridLogicalClock::new(999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999,
            n.clone(),
            Arc::new(CapturingTransport {
                sent: parking_lot::Mutex::new(std::collections::HashMap::new()),
            }),
            false,
            &clock,
            vec![
                (b"ka".to_vec(), b"mut-a".to_vec()),
                (b"kb".to_vec(), b"mut-b".to_vec()),
            ],
        )
        .with_per_key_replicas(per_key_resolver(n.clone()));

        let msgs = driver.apply_v2_messages().expect("build per-peer messages");

        // Shard-A replicas get only ka; shard-B replicas get only kb.
        for id in &n[0..3] {
            let p = decode_v2(msgs.get(id).expect("shard-A replica has a message"));
            assert_eq!(p.writes.len(), 1, "shard-A replica gets only its owned key");
            assert_eq!(p.writes[0].key, b"ka");
            assert_eq!(p.writes[0].mutation, b"mut-a");
        }
        for id in &n[3..6] {
            let p = decode_v2(msgs.get(id).expect("shard-B replica has a message"));
            assert_eq!(p.writes.len(), 1, "shard-B replica gets only its owned key");
            assert_eq!(p.writes[0].key, b"kb");
            assert_eq!(p.writes[0].mutation, b"mut-b");
        }
    }

    #[test]
    fn apply_v2_messages_without_resolver_send_full_writeset_to_every_replica() {
        // No resolver → single shard → every replica owns every key.
        let n = six_nodes();
        let clock = HybridLogicalClock::new(999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999,
            n.clone(),
            Arc::new(CapturingTransport {
                sent: parking_lot::Mutex::new(std::collections::HashMap::new()),
            }),
            false,
            &clock,
            vec![
                (b"ka".to_vec(), b"mut-a".to_vec()),
                (b"kb".to_vec(), b"mut-b".to_vec()),
            ],
        );

        let msgs = driver.apply_v2_messages().expect("build per-peer messages");
        for id in &n {
            assert_eq!(
                decode_v2(msgs.get(id).unwrap()).writes.len(),
                2,
                "single-shard: every replica receives the full write-set"
            );
        }
    }

    /// The apply fan-out must be bounded by the OPERATOR-TUNABLE transaction bound, not
    /// the hard-coded [`Lane::Data`] timeout.
    ///
    /// This closes the silent fork: `FERROSA_ACCORD_TXN_TIMEOUT_SECS` and the abandon
    /// message both claimed to govern "the dependency-wait bound", but the fan-out's RPC
    /// timeout was the fixed `Lane::Data` constant, so tuning the knob could not move the
    /// wait that decides an abandon — and the message named a bound that never expired.
    /// The double injects a bound that DIFFERS from `Lane::Data.timeout()`, so the
    /// assertion cannot pass by the accident of the two defaults being equal; and its
    /// `send` arm PANICS, so a regression back to the lane default fails loudly.
    #[tokio::test]
    async fn apply_fanout_is_bounded_by_the_configured_bound_not_the_lane_default() {
        use std::sync::Mutex;

        #[derive(Default)]
        struct RecordingTimeout {
            seen: Mutex<Vec<std::time::Duration>>,
        }
        #[async_trait::async_trait]
        impl AccordTransport for RecordingTimeout {
            async fn send(
                &self,
                _host: uuid::Uuid,
                _msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                panic!(
                    "the apply fan-out must send WITH an explicit timeout, never the lane default"
                );
            }
            async fn send_with_timeout(
                &self,
                _host: uuid::Uuid,
                _msg: Message,
                _lane: Lane,
                timeout: std::time::Duration,
            ) -> ferrosa_net::error::Result<Message> {
                self.seen.lock().expect("record mutex").push(timeout);
                Ok(Message::AccordApplyOK(Bytes::new()))
            }
        }

        let a = uuid::Uuid::from_u128(0xA);
        let b = uuid::Uuid::from_u128(0xB);
        let c = uuid::Uuid::from_u128(0xC);
        let recorder = Arc::new(RecordingTimeout::default());
        let clock = HybridLogicalClock::new(999_999, 0);
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999_999,
            vec![a, b, c],
            recorder.clone(),
            false,
            &clock,
            vec![
                (b"key-1".to_vec(), b"mutation-1".to_vec()),
                (b"key-2".to_vec(), b"mutation-2".to_vec()),
            ],
        )
        .with_per_key_replicas(Arc::new(move |_key: &[u8]| vec![a, b, c]));
        let participant = driver.participant_set();

        // A bound that CANNOT be confused with the 10 s `Lane::Data` default.
        let configured = std::time::Duration::from_secs(7);
        assert_ne!(
            configured,
            Lane::Data.timeout(),
            "the test must use a bound distinct from the lane default, or it proves nothing"
        );
        let outcome = driver
            .apply_fanout_bounded_within(&participant, |r| r.is_ok(), configured)
            .await
            .expect("bounded fan-out runs");
        assert!(
            outcome.quorum_reached,
            "every replica acked; the per-shard quorum is reached"
        );

        let seen = recorder.seen.lock().expect("record mutex").clone();
        assert!(
            !seen.is_empty(),
            "the fan-out must have sent to at least one remote peer"
        );
        for timeout in &seen {
            assert_eq!(
                *timeout, configured,
                "the apply RPC must be bounded by the configured bound, not Lane::Data.timeout()"
            );
        }
    }

    #[tokio::test]
    async fn quorum_broadcast_per_peer_delivers_scoped_message_to_each_replica() {
        let n = six_nodes();
        let clock = HybridLogicalClock::new(999, 0);
        let transport = Arc::new(CapturingTransport {
            sent: parking_lot::Mutex::new(std::collections::HashMap::new()),
        });
        let driver = AccordCoordinatorDriver::new_multi_with_transport(
            999,
            n.clone(),
            transport.clone(),
            false,
            &clock,
            vec![
                (b"ka".to_vec(), b"mut-a".to_vec()),
                (b"kb".to_vec(), b"mut-b".to_vec()),
            ],
        )
        .with_per_key_replicas(per_key_resolver(n.clone()));

        let per_peer = driver.apply_v2_messages().unwrap();
        let reached = driver
            .quorum_broadcast_per_peer(
                &driver.participant_set(),
                |peer| per_peer.get(&peer).cloned().unwrap(),
                |r| r.is_ok(),
                Lane::Data.timeout(),
            )
            .await;
        assert!(reached, "every shard acked → quorum reached");

        // Each replica actually received ITS scoped payload over the wire.
        let sent = transport.sent.lock();
        assert_eq!(decode_v2(sent.get(&n[0]).unwrap()).writes[0].key, b"ka");
        assert_eq!(decode_v2(sent.get(&n[4]).unwrap()).writes[0].key, b"kb");
    }

    #[tokio::test]
    async fn quorum_broadcast_blocks_when_one_shard_is_a_minority() {
        let n = six_nodes();
        // Shard A all ack; shard B: only n[3] acks (1/3 < quorum 2).
        let behavior = [
            (n[0], true),
            (n[1], true),
            (n[2], true),
            (n[3], true),
            (n[4], false),
            (n[5], false),
        ]
        .into_iter()
        .collect();
        let mock = Arc::new(MockTransport {
            behavior,
            slow: std::collections::HashSet::new(),
            ok: Message::AccordApplyOK(Bytes::new()),
        });
        let driver = driver_with(mock, n.clone());

        let reached = driver
            .quorum_broadcast(Message::AccordCommit(Bytes::new()), &two_shards(&n), |r| {
                r.is_ok()
            })
            .await;
        assert!(
            !reached,
            "shard B is a minority (1/3) — a global counter (4/6 acks) would wrongly pass"
        );
    }

    #[tokio::test]
    async fn quorum_broadcast_succeeds_when_every_shard_has_quorum() {
        let n = six_nodes();
        // Each shard at 2/3 → quorum in both.
        let behavior = [
            (n[0], true),
            (n[1], true),
            (n[2], false),
            (n[3], true),
            (n[4], true),
            (n[5], false),
        ]
        .into_iter()
        .collect();
        let mock = Arc::new(MockTransport {
            behavior,
            slow: std::collections::HashSet::new(),
            ok: Message::AccordApplyOK(Bytes::new()),
        });
        let driver = driver_with(mock, n.clone());

        let reached = driver
            .quorum_broadcast(Message::AccordCommit(Bytes::new()), &two_shards(&n), |r| {
                r.is_ok()
            })
            .await;
        assert!(reached, "both shards at 2/3 → quorum in each");
    }

    #[tokio::test]
    async fn quorum_broadcast_returns_without_waiting_for_slow_minority_peers() {
        let n = six_nodes();
        let behavior = [(n[0], true), (n[1], true), (n[3], true), (n[4], true)]
            .into_iter()
            .collect();
        let slow = [n[2], n[5]].into_iter().collect();
        let mock = Arc::new(MockTransport {
            behavior,
            slow,
            ok: Message::AccordApplyOK(Bytes::new()),
        });
        let driver = driver_with(mock, n.clone());

        let reached = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            driver.quorum_broadcast(Message::AccordCommit(Bytes::new()), &two_shards(&n), |r| {
                r.is_ok()
            }),
        )
        .await
        .expect("quorum must not wait for unanswered minority replicas");

        assert!(reached, "both shards have enough responsive replicas");
    }

    /// END-TO-END: the coordinator's OWN local apply BORROWS a staged write-set.
    ///
    /// The applier-seam guard
    /// (`apply::tests::staged_writeset_apply_hands_the_applier_the_spill_mapping_not_a_copy`)
    /// proves `DepWaitApplier` forwards the spill mapping rather than a copy; THIS test
    /// proves the WIRING ABOVE it — `apply_phase_within`'s self-apply — does the
    /// borrowing. A staged write-set is driven through the REAL coordinator driver
    /// (`run_transaction`), and the applier records the ADDRESS of every payload it is
    /// handed. The addresses must be `WriteSetSpill::entry`'s, entry for entry.
    ///
    /// Pointer identity is the only honest observable: the owned path produces
    /// byte-identical VALUES, so no value assertion can tell the two apart (which is
    /// exactly why this is not a value check). The NEGATIVE CONTROL is a second driver
    /// with the SAME keys and the SAME payload bytes but a RESIDENT write-set (no spill
    /// wired): the coordinator then takes the OWNED read-back branch (`entry_mutation`),
    /// so the addresses it hands the applier are heap copies, NOT the mapping. Without
    /// that control the assertion could pass vacuously.
    ///
    /// NOTE: both coordinator branches funnel into
    /// `StorageApplier::apply_writeset_borrowed` — `AccordStateMachine::handle_apply_writeset`
    /// merely borrows the owned `Vec`s and forwards to the borrowed entry point — so the
    /// branch that ran is observable ONLY through the addresses, never through which
    /// applier method was called.
    #[tokio::test]
    async fn coordinator_local_apply_borrows_the_staged_write_set_not_a_copy() {
        use crate::accord::apply::{ApplyError, ApplyMutation, MutationView, StorageApplier};
        use crate::accord::handlers::AccordState;
        use crate::accord::state_machine::AccordStateMachine;
        use ferrosa_storage::accord::sync_writer::MockSyncWriter;
        use std::sync::Mutex;

        /// Records the ADDRESS of every payload slice the applier is handed.
        struct AddressProbe {
            seen: Mutex<Vec<usize>>,
        }
        impl AddressProbe {
            fn new() -> Self {
                Self {
                    seen: Mutex::new(Vec::new()),
                }
            }
            fn addresses(&self) -> Vec<usize> {
                self.seen.lock().expect("probe mutex").clone()
            }
        }
        impl StorageApplier for AddressProbe {
            fn apply(&self, _txn_id: TxnId, _mutation: ApplyMutation) -> Result<(), ApplyError> {
                unreachable!("write-sets go through the batch entry points")
            }
            fn apply_writeset(
                &self,
                _txn_id: TxnId,
                mutations: Vec<ApplyMutation>,
            ) -> Result<(), ApplyError> {
                let mut seen = self.seen.lock().expect("probe mutex");
                for mutation in &mutations {
                    seen.push(mutation.data.as_ptr() as usize);
                }
                Ok(())
            }
            fn apply_writeset_borrowed(
                &self,
                _txn_id: TxnId,
                mutations: &[MutationView<'_>],
            ) -> Result<(), ApplyError> {
                let mut seen = self.seen.lock().expect("probe mutex");
                for mutation in mutations {
                    seen.push(mutation.data.as_ptr() as usize);
                }
                Ok(())
            }
        }

        /// No reachable peers: for a sole-replica coordinator the self-send is never made
        /// (a node is not in its own peer map), so this is never called.
        struct NoPeers;
        #[async_trait::async_trait]
        impl AccordTransport for NoPeers {
            async fn send(
                &self,
                _host: uuid::Uuid,
                _msg: Message,
                _lane: Lane,
            ) -> ferrosa_net::error::Result<Message> {
                Err(ferrosa_net::error::NetError::Timeout("no peers".into()))
            }
        }

        // The payload bytes are the SAME in both arms, so the only difference the probe
        // can see is WHERE they live — the mapping (staged) vs a heap copy (resident).
        let payloads = vec![vec![0xA1u8; 512], vec![0xB2u8; 512]];

        // ---- ARM 1: STAGED write-set -> the coordinator's own apply must BORROW ----
        let mut blobs = payloads.clone();
        let reservation =
            ferrosa_storage::write_set_spill::reserve_write_set_stage().expect("stage dir");
        let spill = ferrosa_storage::write_set_spill::WriteSetSpill::stage(reservation, &mut blobs)
            .expect("stage payloads");
        assert!(
            blobs.iter().all(|b| b.is_empty()),
            "staging must drain the resident copies"
        );
        let staged: Vec<usize> = (0..2)
            .map(|index| spill.entry(index).expect("staged entry").as_ptr() as usize)
            .collect();

        let host = uuid::Uuid::from_u128(0xB0);
        let node_id = u64::from_be_bytes(host.as_bytes()[..8].try_into().expect("uuid 16 bytes"));
        let clock = HybridLogicalClock::new(node_id, 0);
        let probe = Arc::new(AddressProbe::new());
        let local_state: AccordState =
            Arc::new(parking_lot::Mutex::new(AccordStateMachine::with_applier(
                node_id,
                Arc::new(MockSyncWriter::new()),
                probe.clone(),
            )));
        // Stored mutations are EMPTY — the exact shape `drive_accord` builds once it has
        // staged the payloads and handed the driver `with_spilled_write_set`.
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            node_id,
            vec![host],
            Arc::new(NoPeers),
            false,
            &clock,
            vec![
                (b"key-1".to_vec(), Vec::new()),
                (b"key-2".to_vec(), Vec::new()),
            ],
        )
        .with_local_accord_state(local_state)
        .with_spilled_write_set(Arc::new(spill))
        .with_read_predicate(crate::accord::wire::ReadPredicate::Always);

        driver
            .run_transaction()
            .await
            .expect("staged sole-replica commit must succeed");

        assert_eq!(
            probe.addresses(),
            staged,
            "the coordinator's OWN local apply must hand the applier the spill's own \
             mapping, entry for entry — not an owned copy"
        );

        // ---- ARM 2 (NEGATIVE CONTROL): RESIDENT write-set -> owned read-back ----
        let control_host = uuid::Uuid::from_u128(0xB1);
        let control_node = u64::from_be_bytes(
            control_host.as_bytes()[..8]
                .try_into()
                .expect("uuid 16 bytes"),
        );
        let control_clock = HybridLogicalClock::new(control_node, 0);
        let control_probe = Arc::new(AddressProbe::new());
        let control_state: AccordState =
            Arc::new(parking_lot::Mutex::new(AccordStateMachine::with_applier(
                control_node,
                Arc::new(MockSyncWriter::new()),
                control_probe.clone(),
            )));
        // SAME keys, SAME bytes, but NO spill wired -> the coordinator's resident branch
        // reads each entry back into an owned `Vec<u8>` (`entry_mutation`) before applying.
        let mut control_driver = AccordCoordinatorDriver::new_multi_with_transport(
            control_node,
            vec![control_host],
            Arc::new(NoPeers),
            false,
            &control_clock,
            vec![
                (b"key-1".to_vec(), payloads[0].clone()),
                (b"key-2".to_vec(), payloads[1].clone()),
            ],
        )
        .with_local_accord_state(control_state)
        .with_read_predicate(crate::accord::wire::ReadPredicate::Always);

        control_driver
            .run_transaction()
            .await
            .expect("resident sole-replica commit must succeed");

        let control_seen = control_probe.addresses();
        assert_eq!(
            control_seen.len(),
            2,
            "control: the resident path still applies every entry (it is correct, merely a \
             copy)"
        );
        assert_eq!(
            control_seen
                .iter()
                .filter(|addr| staged.contains(addr))
                .count(),
            0,
            "control: the OWNED read-back must hand over COPIES, never the staged mapping — \
             this is what makes the identity assertion above non-vacuous"
        );
    }

    /// A transport whose replicas ack every phase, but whose `Commit` deliveries
    /// are held at a gate the test opens: the window in which the coordinator has
    /// committed LOCALLY and its peers have not heard the Commit yet.
    struct GatedCommitTransport {
        /// Fires once per `Commit` send that reached the gate.
        commit_reached: tokio::sync::mpsc::UnboundedSender<()>,
        /// Commit deliveries wait until this becomes `true`.
        commit_gate: tokio::sync::watch::Receiver<bool>,
        /// Every remote that acknowledged an Apply (the txn's final outcome).
        applied_on: std::sync::Mutex<Vec<uuid::Uuid>>,
    }

    #[async_trait::async_trait]
    impl AccordTransport for GatedCommitTransport {
        async fn send(
            &self,
            host_id: uuid::Uuid,
            msg: Message,
            _lane: ferrosa_net::codec::Lane,
        ) -> ferrosa_net::error::Result<Message> {
            use crate::accord::wire::{PreAcceptOkPayload, PreAcceptPayload};
            match msg {
                Message::AccordPreAccept(bytes) => {
                    let request: PreAcceptPayload = bincode::deserialize(&bytes).unwrap();
                    let response = PreAcceptOkPayload {
                        from: node_id_of(host_id),
                        t: request.t0,
                        deps: Vec::new(),
                        snapshot_stale: false,
                    };
                    Ok(Message::AccordPreAcceptOK(Bytes::from(
                        bincode::serialize(&response).unwrap(),
                    )))
                }
                commit @ Message::AccordCommit(_) => {
                    let _ = self.commit_reached.send(());
                    let mut gate = self.commit_gate.clone();
                    gate.wait_for(|open| *open)
                        .await
                        .expect("the test keeps the commit gate's sender alive");
                    Ok(structured_commit_ack(commit, node_id_of(host_id)))
                }
                apply @ (Message::AccordApply(_) | Message::AccordApplyV2(_)) => {
                    self.applied_on.lock().unwrap().push(host_id);
                    Ok(structured_apply_ack(apply, node_id_of(host_id)))
                }
                other => panic!("unexpected Accord test message: {other:?}"),
            }
        }
    }

    /// t_7f4b2649: the caller of `run_transaction` gives up (drops the future, as
    /// the PostgreSQL advisory-lock renewal does with `timeout_at` at its fence
    /// deadline) AFTER the coordinator committed locally but BEFORE its peers
    /// heard the Commit. The transaction must still be driven to its outcome on
    /// every replica.
    ///
    /// Before the fix the protocol ran inside the caller's future, so dropping it
    /// cancelled the in-flight Commit sends: the coordinator's own replica stayed
    /// `Committed` and the peers `Accepted`/`PreAccepted` forever, nothing ever
    /// finished it, and every later read on the key dep-waited, stalled and
    /// abstained ("ReadVote dep-wait stalled ... abstaining (fail-loud)") — the
    /// live cluster's pinned `ferrosa_pg_advisory.liveness` row.
    #[tokio::test]
    async fn a_caller_that_drops_run_transaction_after_the_local_commit_does_not_strand_the_txn() {
        let self_id = uuid::Uuid::from_u128(1u128 << 64);
        let remotes = [
            uuid::Uuid::from_u128(2u128 << 64),
            uuid::Uuid::from_u128(3u128 << 64),
        ];
        let (commit_reached, mut commit_reached_rx) = tokio::sync::mpsc::unbounded_channel();
        let (open_commit_gate, commit_gate) = tokio::sync::watch::channel(false);
        let transport = Arc::new(GatedCommitTransport {
            commit_reached,
            commit_gate,
            applied_on: std::sync::Mutex::new(Vec::new()),
        });
        let clock = HybridLogicalClock::new(1, 0);
        let local_state: crate::accord::handlers::AccordState = Arc::new(parking_lot::Mutex::new(
            crate::accord::state_machine::AccordStateMachine::new(
                1,
                Arc::new(ferrosa_storage::accord::sync_writer::MockSyncWriter::new()),
            ),
        ));
        let mut driver = AccordCoordinatorDriver::new_multi_with_transport(
            1,
            vec![self_id, remotes[0], remotes[1]],
            transport.clone(),
            false,
            &clock,
            vec![(b"liveness-key".to_vec(), b"mutation".to_vec())],
        )
        .with_local_accord_state(local_state.clone())
        .with_read_predicate(crate::accord::wire::ReadPredicate::Always);
        let txn_id = driver.txn_id();

        // Drive the protocol until a Commit is in flight, then drop the caller's
        // future -- exactly what `tokio::time::timeout_at` does to a renewal that
        // misses its fence deadline.
        {
            let run = driver.run_transaction();
            tokio::pin!(run);
            tokio::select! {
                outcome = &mut run => panic!(
                    "the transaction cannot finish while every Commit is held: {outcome:?}"
                ),
                reached = commit_reached_rx.recv() => {
                    assert_eq!(reached, Some(()), "a Commit must reach the gate");
                }
            }
        }
        let phase_at_cancel = crate::accord::handlers::on_state_machine(&local_state, move |sm| {
            sm.get_state(&txn_id).map(|state| state.phase)
        })
        .await
        .expect("state machine reachable");
        assert_eq!(
            phase_at_cancel,
            Some(TxnPhase::Committed),
            "precondition: the coordinator committed locally before its peers heard the Commit"
        );

        // The network recovers: held Commits may now be delivered.
        open_commit_gate.send(true).expect("gate receivers alive");

        // The transaction must reach its outcome on the coordinator's replica...
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let final_phase = loop {
            let phase = crate::accord::handlers::on_state_machine(&local_state, move |sm| {
                sm.get_state(&txn_id).map(|state| state.phase)
            })
            .await
            .expect("state machine reachable");
            if phase == Some(TxnPhase::Applied) || tokio::time::Instant::now() >= deadline {
                break phase;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        };
        assert_eq!(
            final_phase,
            Some(TxnPhase::Applied),
            "a transaction whose caller gave up after the local commit was stranded in \
             {final_phase:?}: nothing drives it to its outcome, so it pins its key forever"
        );
        // ...and on the peers, which were left at Accepted/PreAccepted.
        let mut applied_on = transport.applied_on.lock().unwrap().clone();
        applied_on.sort();
        assert_eq!(
            applied_on,
            remotes.to_vec(),
            "every remote replica must receive the transaction's Apply"
        );

        // A later transaction on the same key reads at a later `t`: its dep-wait
        // must now resolve instead of stalling and abstaining.
        let later_t = clock.now();
        assert!(
            crate::accord::handlers::await_conflicting_deps_applied_within(
                &local_state,
                b"liveness-key",
                later_t,
                std::time::Duration::from_millis(200),
            )
            .await,
            "a later read on the key must not dep-wait on the cancelled transaction"
        );
    }
}
